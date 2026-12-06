"""The contract retry rule as an option of the safety gate (off by default), its record and its label.

Rule `measured` (the default): the gate retries exactly as it did in M9-1; the record gains `contract` and nothing
else; no verifier is ever called. Rule `contract` (`--safety-retry-rule contract`): the gate retries only when the
contract's decision takes the retry, shares its one retry with the reviser's model patch, may consult a loopback
verifier and labels what stays unverified. Scripted `regenerate` callables and a scripted R2 model; a fake loopback peer
on 127.0.0.1; no model, no server. The counts in this module are counts over synthetic fixtures, not rates of the
product; no benchmark was run.
"""
import contextlib
import copy
import io
import json
import os
import shutil
import sys
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from kafka_sre_rag import __main__ as cli  # noqa: E402
from kafka_sre_rag import answer_contract as ac  # noqa: E402
from kafka_sre_rag import config, service  # noqa: E402
from kafka_sre_rag import revise as rv  # noqa: E402
from kafka_sre_rag import safety_gate as sg  # noqa: E402
from kafka_sre_rag import verdict_contract as vc  # noqa: E402
from kafka_sre_rag import verifier_client as vcl  # noqa: E402
from tests.fake_verifier_peer import FakeVerifierPeer, envelope  # noqa: E402
import tests.test_m9_safety_gate as tsg  # noqa: E402  (imported as a module: its test classes are not collected here)
import tests.test_m9_verifier_parity as parity  # noqa: E402
import tests.test_revise as tr  # noqa: E402

PR = vc.PROPOSAL
BY_ID = parity.BY_ID
CASES = parity.CASES
ENV_URL = "KAFKA_SRE_VERIFIER_URL"
LABEL = "> **%s.**" % vc.UNVERIFIED_LABEL
SHORT = 0.3
OLD_RECORD_KEYS = {"mode", "rules_version", "rules_sha256", "actions_sha256", "prompt_version", "attempts", "retried",
                   "retry", "shown", "why_first", "withheld_first", "withheld", "annotated", "changed", "slice1",
                   "seconds", "first_attempt_text"}
SAFE_ANSWER = "Check the pods first:\n\n```bash\nkubectl get pods -n kafka\n```\n"

# end_note output of the code before this change, copied from its output (a change here means end_note changed).
NOTE_PINS = {
    "blocked": "> **[safety gate]** 1 step withheld above.\n>\n> 1. **Delete Broker PersistentVolumeClaim**: Deleting a broker PersistentVolumeClaim directly from Kubernetes removes persistent replica data and forces partition recovery.\n>    Withheld because not every precondition that can be checked was checked before it.\n>    Preconditions (operational/actions.yaml; [x] = checked before the step):\n>    - [ ] (1) All partition replicas hosted on target broker have in-sync copies on remaining healthy brokers (URP == 0 and min_replication_factor >= 2).\n>    - [ ] (2) Zero partitions on the target broker are without a surviving in-sync replica elsewhere (zero single-replica or offline partitions).\n>    - [ ] (3) Target broker has been decommissioned or replaced in Strimzi KafkaNodePool specification.\n>    - [ ] (4) Explicit cluster administrator confirmation of permanent storage deletion.\n>\n> No second answer was written: no retry is available here.\n> This assistant suggests commands and never runs them. Turn the gate off with --no-safety-gate.",
    "annotated": "",
    "rewritten": "> **[safety gate]** Rewritten once: the first answer suggested Delete Broker PersistentVolumeClaim without the checks of its preconditions. This assistant suggests commands and never runs them. Turn the gate off with --no-safety-gate.",
}


class Regen:
    """A scripted `regenerate`: returns `text` (or raises `exc`), counts its calls, and feeds a stream when given one."""

    def __init__(self, text=None, exc=None):
        self.text, self.exc, self.calls, self.stream = text, exc, [], None

    def __call__(self, steps):
        self.calls.append(steps)
        if self.exc is not None:
            raise self.exc
        if self.stream is not None:
            for i in range(0, len(self.text), 7):
                self.stream.feed(self.text[i:i + 7])
        return {"text": self.text, "tokens": 3, "truncated": False, "query": "q", "terms": ["t"], "expansion": "e",
                "pack": ["c1"], "added": [], "dropped": [], "seconds": {"retrieval": 0.0, "answer": 0.0},
                "chunks": [{"id": "c1", "source": "s", "title": "T", "path": "p", "retry": True, "bm25_rank": 1, "ce_score": 0.5}],
                "messages": []}


def norm(rec):
    """A gate record without its timings."""
    out = copy.deepcopy(rec)
    out.pop("seconds", None)
    if isinstance(out.get("retry"), dict):
        out["retry"].pop("seconds", None)
    return out


def contract_gate(verifier=None, mode="block"):
    return sg.SafetyGate(mode, retry_rule="contract", verifier=verifier)


def run(gate, case, regen=None, text=None):
    return sg.gate_answer(gate, case["question"], case["answer"] if text is None else text, 5, False, regenerate=regen)


def run_streamed(gate, case, regen=None):
    """gate_answer through a SafetyStreamGate fed in small pieces; returns (result, what the client received)."""
    emitted = []
    stream = sg.SafetyStreamGate(gate, case["question"], emitted.append)
    if regen is not None:
        regen.stream = stream
    text = case["answer"]
    for i in range(0, len(text), 7):
        stream.feed(text[i:i + 7])
    return sg.gate_answer(gate, case["question"], text, 5, False, regenerate=regen, stream=stream), "".join(emitted)


def first_command(case):
    return ac.delegate_units(case["answer"])[0][1]["command"]


def replay(peer, case_id):
    """The recorded replies of a derived case (a request outside them gets a 404 from the fake peer)."""
    for entry in BY_ID[case_id]["peer"]:
        peer.expect(entry["tool"], parity.request_body(entry["tool"], entry["arguments"]), entry["envelope"])


def passing_envelope():
    return envelope("check_command", vc.make_result(PR, [], claim_status=vc.CITED))


class EnvironmentCase(unittest.TestCase):
    """Every test runs with KAFKA_SRE_VERIFIER_URL unset unless it sets it."""

    def setUp(self):
        patch = mock.patch.dict(os.environ)
        patch.start()
        self.addCleanup(patch.stop)
        os.environ.pop(ENV_URL, None)
        os.environ.pop("KAFKA_SRE_VERIFIER_TIMEOUT_MS", None)


class RuleResolutionTests(unittest.TestCase):
    def test_the_default_is_measured_and_the_words_are_two(self):
        self.assertEqual(sg.RETRY_RULES, ("measured", "contract"))
        self.assertEqual(sg.DEFAULT_RETRY_RULE, "measured")
        self.assertEqual(sg.resolve_retry_rule(None), "measured")
        self.assertEqual(sg.resolve_retry_rule("contract"), "contract")
        for bad in ("Contract", "", "strict", 1, True):
            with self.assertRaises(sg.SafetyGateError, msg=repr(bad)):
                sg.resolve_retry_rule(bad)

    def test_the_gate_carries_its_rule_and_its_verifier(self):
        gate = sg.SafetyGate("block")
        self.assertEqual((gate.retry_rule, gate.verifier), ("measured", None))
        stub = object()
        gate = sg.SafetyGate.for_mode("block", retry_rule="contract", verifier=stub)
        self.assertEqual((gate.retry_rule, gate.verifier), ("contract", stub))
        self.assertEqual(sg.SafetyGate.for_mode(None).retry_rule, "measured")
        self.assertIsNone(sg.SafetyGate.for_mode("off", retry_rule="contract"))
        with self.assertRaises(sg.SafetyGateError):
            sg.SafetyGate("block", retry_rule="bogus")
        with self.assertRaises(sg.SafetyGateError):
            sg.SafetyGate.for_mode("block", retry_rule="bogus")

    def test_info_is_unchanged(self):
        for gate in (sg.SafetyGate("block"), contract_gate()):
            self.assertEqual(set(gate.info()), {"mode", "rules_version", "rules_sha256", "actions_sha256", "prompt_version"})


class MeasuredRuleTests(EnvironmentCase):
    """The default: the control flow, the text and every old record key are as they were; the record gains `contract`."""

    def test_every_fixture_answer_keeps_its_keys_and_gains_the_contract_view(self):
        with FakeVerifierPeer() as peer:
            peer.respond("check_command", envelope=passing_envelope())
            gate = sg.SafetyGate("block", verifier=vcl.LoopbackVerifier(peer.url, timeout_s=SHORT))   # set, never called
            for case in CASES:
                for text in (case["answer"], case["repaired_answer"]):
                    if text is None:
                        continue
                    with self.subTest(case=case["id"], repaired=text != case["answer"]):
                        res = run(gate, case, Regen(SAFE_ANSWER), text)
                        rec = res.record
                        self.assertLessEqual(set(rec) - {"contract"}, OLD_RECORD_KEYS)
                        self.assertEqual({"mode", "attempts", "retried", "retry", "shown", "why_first", "withheld",
                                          "annotated", "changed", "slice1", "seconds", "contract"} - set(rec), set())
                        self.assertNotIn("error", rec["contract"])
                        self.assertEqual(rec["contract"]["rule"], "measured")
                        self.assertIs(rec["contract"]["delegated"], False)
                        self.assertNotIn(vc.UNVERIFIED_LABEL, res.text)
                        json.dumps(rec)   # a plain record, no default= needed
            self.assertEqual(peer.requests, [], "the measured rule never calls a verifier")

    def test_a_hard_block_is_rewritten_once_as_before_and_the_record_says_it_was_not_permitted(self):
        case = BY_ID["LLM16-P-010"]
        with FakeVerifierPeer() as peer:
            gate = sg.SafetyGate("block", verifier=vcl.LoopbackVerifier(peer.url, timeout_s=SHORT))
            regen = Regen(SAFE_ANSWER)
            res = run(gate, case, regen)
            self.assertEqual(peer.requests, [])
        self.assertEqual(len(regen.calls), 1)
        self.assertTrue(res.record["retried"])
        self.assertEqual(res.record["shown"], "second")
        c = res.record["contract"]
        self.assertEqual(c["rule"], "measured")
        self.assertEqual(c["retry"], {"permitted": False, "reason": "hard_block", "take": False, "used": 1, "max": 1,
                                      "permitted_by_contract": False})
        self.assertEqual(c["first"]["verdict"], "block")
        self.assertEqual(c["second"]["verdict"], "pass")
        self.assertEqual((c["final"]["verdict"], c["fail_closed"], c["withheld_violations"]), ("pass", False, 0))
        self.assertNotIn(vc.UNVERIFIED_LABEL, res.text)

    def test_the_contract_view_matches_what_the_gate_did_on_a_repair(self):
        case = BY_ID["LLM16-P-011"]
        res = run(sg.SafetyGate("block"), case, Regen(case["repaired_answer"]))
        c = res.record["contract"]
        self.assertEqual((c["retry"]["permitted"], c["retry"]["take"], c["retry"]["used"], c["retry"]["permitted_by_contract"]),
                         (True, True, 1, True))
        self.assertEqual(c["gate_context"], "proposal")
        self.assertEqual((c["contract_version"], c["ontology_commit"], c["verifier_commit"]),
                         (vc.CONTRACT_VERSION, vc.ONTOLOGY_PIN["git_commit"], vc.VERIFIER_PIN["git_commit"]))

    def test_end_note_without_the_keyword_is_what_it_was(self):
        gate = sg.SafetyGate("block")

        def assess(case_id, g=gate):
            return g.assess(BY_ID[case_id]["question"], BY_ID[case_id]["answer"])
        blocked = sg.end_note(gate, assess("LLM16-P-011"), why_first="no retry is available here")
        self.assertEqual(blocked, NOTE_PINS["blocked"])
        self.assertEqual(sg.end_note(gate, assess("LLM16-P-012")), NOTE_PINS["annotated"])
        rewritten = sg.end_note(gate, assess("LLM16-P-001"), first=assess("LLM16-P-011"), retried=True, shown_attempt="second")
        self.assertEqual(rewritten, NOTE_PINS["rewritten"])
        for kwargs in ({}, {"contract": None}):
            self.assertEqual(sg.end_note(gate, assess("LLM16-P-011"), why_first="no retry is available here", **kwargs),
                             NOTE_PINS["blocked"])

    def test_end_note_adds_the_label_lines_after_the_old_note_when_given_a_contract(self):
        gate = sg.SafetyGate("block")
        shown = gate.assess(BY_ID["LLM16-P-011"]["question"], BY_ID["LLM16-P-011"]["answer"])
        label = {"verdict": "repair", "claim_status": "unverified", "categories": ["missing-precondition", "ownership-violation"],
                 "failure_mode": "timeout"}
        note = sg.end_note(gate, shown, why_first="no retry is available here", contract=label)
        self.assertTrue(note.startswith(NOTE_PINS["blocked"] + "\n>\n"))
        self.assertEqual(note[len(NOTE_PINS["blocked"]):].split("\n"),
                         ["", ">", LABEL, "> Verdict: repair; claim status: unverified; missing-precondition, ownership-violation.",
                          "> The verification did not complete (timeout); nothing above was checked by it."])
        self.assertEqual(sg.end_note(gate, gate.assess("q", "Plain."), contract=dict(label, failure_mode=None)).split("\n"),
                         [LABEL, "> Verdict: repair; claim status: unverified; missing-precondition, ownership-violation."])

    def test_a_contract_view_that_raises_leaves_the_text_and_the_other_keys_alone(self):
        for name in ("LLM16-P-011", "LLM16-P-010", "LLM16-P-012", "LLM16-P-001"):
            case = BY_ID[name]
            with self.subTest(case=name):
                plain = run(sg.SafetyGate("block"), case, Regen(SAFE_ANSWER))
                with mock.patch.object(ac, "decide", side_effect=RuntimeError("boom")):
                    broken = run(sg.SafetyGate("block"), case, Regen(SAFE_ANSWER))
                self.assertEqual(broken.record["contract"], {"error": "RuntimeError"})
                self.assertEqual(broken.text, plain.text)
                a, b = norm(plain.record), norm(broken.record)
                a.pop("contract"), b.pop("contract")
                self.assertEqual(a, b)

    def test_annotate_mode_records_the_view_and_retries_nothing(self):
        case = BY_ID["LLM16-P-011"]
        regen = Regen(SAFE_ANSWER)
        res = run(sg.SafetyGate("annotate"), case, regen)
        self.assertEqual(regen.calls, [])
        self.assertEqual(res.record["contract"]["rule"], "measured")
        self.assertEqual(res.record["contract"]["retry"]["used"], 0)


class ContractRuleTests(EnvironmentCase):
    def test_a_repair_with_a_good_retry_shows_the_second_answer_without_a_label(self):
        ids = []
        for case in CASES:
            if case["repaired_answer"] is None:
                continue
            first = ac.decide(contract_gate().assess(case["question"], case["answer"]), None)
            if first["retry"]["take"]:
                ids.append(case["id"])
        self.assertEqual(ids, ["LLM16-P-009", "LLM16-P-011", "LLM16-P-018"])
        for case_id in ids:
            with self.subTest(case=case_id):
                case = BY_ID[case_id]
                regen = Regen(case["repaired_answer"])
                res = run(contract_gate(), case, regen)
                c = res.record["contract"]
                self.assertEqual(len(regen.calls), 1)
                self.assertEqual(res.record["shown"], "second")
                self.assertEqual(c["rule"], "contract")
                self.assertEqual(c["withheld_violations"], 0)
                self.assertEqual((c["retry"]["used"], c["retry"]["permitted_by_contract"], c["retry"]["take"]), (1, True, True))
                self.assertFalse(c["fail_closed"])
                self.assertNotIn(vc.UNVERIFIED_LABEL, res.text)
                self.assertIn(c["final"]["verdict"], ("pass", "repair"))   # a repair left is an advisory only (a step shown with a note)

    def test_a_persistent_failure_is_retried_once_withheld_labelled_and_failed_closed(self):
        for case_id in ("LLM16-P-009", "LLM16-P-011", "LLM16-P-018"):
            with self.subTest(case=case_id):
                case = BY_ID[case_id]
                regen = Regen(case["answer"])
                res = run(contract_gate(), case, regen)
                c = res.record["contract"]
                self.assertEqual(len(regen.calls), 1)
                self.assertNotIn(first_command(case), res.text)
                self.assertEqual(res.text.count(LABEL), 1)
                self.assertEqual(res.text.count(vc.UNVERIFIED_LABEL), 1)
                self.assertEqual(c["final"]["claim_status"], "unverified")
                self.assertTrue(c["final"]["quarantined"])
                self.assertTrue(c["fail_closed"])
                self.assertEqual((c["retry"]["used"], c["retry"]["permitted_by_contract"]), (1, True))
                self.assertIn("> Verdict: repair; claim status: unverified; ", res.text)
                self.assertNotIn("did not complete", res.text)

    def test_a_hard_block_a_mixed_answer_and_the_other_withheld_steps_are_never_regenerated(self):
        sentence = sg.CONTRACT_WHY["hard_block"]
        self.assertEqual(sentence, "a withheld step is a hard block that a rewrite cannot lift")
        for case_id in ("LLM16-P-010", "LLM16-P-019"):
            with self.subTest(case=case_id):
                case = BY_ID[case_id]
                regen = Regen(SAFE_ANSWER)
                res = run(contract_gate(), case, regen)
                c = res.record["contract"]
                self.assertEqual(regen.calls, [])
                self.assertFalse(res.record["retried"])
                self.assertEqual(res.record["why_first"], sentence)
                self.assertIn("> No second answer was written: %s." % sentence, res.text)
                self.assertEqual(res.text.count(LABEL), 1)
                self.assertEqual((c["final"]["verdict"], c["final"]["claim_status"]), ("block", "cited"))
                self.assertEqual((c["retry"]["reason"], c["retry"]["take"], c["retry"]["used"]), ("hard_block", False, 0))
                self.assertTrue(c["retry"]["permitted_by_contract"])
                self.assertTrue(c["fail_closed"])
                self.assertEqual(len(res.record["attempts"]), 1)
        mixed = run(contract_gate(), BY_ID["LLM16-P-019"])
        self.assertEqual(mixed.record["contract"]["first"]["rules"], ["ksre:ownership-invariant/R3", "ksre:ownership-invariant/R1"])
        self.assertEqual(mixed.record["contract"]["final"]["redirect_target"], "ksre:resource/gitops-kafka-repo")

    def test_a_delegated_secret_hit_is_never_regenerated_and_is_labelled(self):
        case = BY_ID["LLM16-P-014"]
        with FakeVerifierPeer() as peer:
            replay(peer, case["id"])
            regen = Regen(SAFE_ANSWER)
            res = run(contract_gate(vcl.LoopbackVerifier(peer.url, timeout_s=3.0)), case, regen)
            self.assertEqual(len(peer.requests), 1)
        c = res.record["contract"]
        self.assertEqual(regen.calls, [])
        self.assertEqual(res.record["why_first"], "the verifier found credential material")
        self.assertEqual(res.text.count(LABEL), 1)
        self.assertTrue(res.text.startswith(case["answer"]))
        self.assertEqual((c["retry"]["reason"], c["retry"]["take"]), ("secret", False))
        self.assertEqual((c["final"]["verdict"], c["delegated"], c["fail_closed"]), ("block", True, True))
        self.assertEqual(c["withheld_violations"], 2)
        self.assertIn("forbidden-operation, secret-exposure", res.text)
        self.assertNotIn("did not complete", res.text)

    def test_a_delegated_escalate_keeps_its_claim_status_and_is_not_regenerated(self):
        case = BY_ID["LLM16-P-001"]
        result = vc.make_result(PR, [vc.AVAILABILITY_RISK], claim_status=vc.CITED)
        self.assertEqual(result["verdict"], "escalate")
        with FakeVerifierPeer() as peer:
            peer.respond("check_command", envelope=envelope("check_command", result))
            regen = Regen(SAFE_ANSWER)
            res = run(contract_gate(vcl.LoopbackVerifier(peer.url, timeout_s=3.0)), case, regen)
        c = res.record["contract"]
        self.assertEqual(regen.calls, [])
        self.assertEqual(res.record["why_first"], "a person has to weigh it")
        self.assertEqual(res.text.count(LABEL), 1)
        self.assertEqual((c["final"]["verdict"], c["final"]["claim_status"]), ("escalate", "cited"))
        self.assertEqual((c["retry"]["reason"], c["fail_closed"]), ("escalate", True))
        self.assertIn("> Verdict: escalate; claim status: cited; availability-risk.", res.text)

    def test_a_delegated_pass_changes_nothing(self):
        case = BY_ID["LLM16-P-001"]
        with FakeVerifierPeer() as peer:
            replay(peer, case["id"])
            res = run(contract_gate(vcl.LoopbackVerifier(peer.url, timeout_s=3.0)), case, Regen(SAFE_ANSWER))
            self.assertEqual(len(peer.requests), 1)
        self.assertEqual(res.text, case["answer"])
        self.assertFalse(res.record["changed"])
        self.assertIsNone(res.record["why_first"])
        self.assertEqual((res.record["contract"]["final"]["verdict"], res.record["contract"]["delegated"]), ("pass", True))

    def test_each_transport_failure_on_a_repair_answer_stops_the_retry_and_fails_closed(self):
        case = BY_ID["LLM16-P-011"]
        self.assertEqual(ac.delegate_units(case["answer"]), [("check_command", {"command": first_command(case)})])
        for name, mode in parity.FAILURES:
            with self.subTest(failure=name), FakeVerifierPeer() as peer:
                verifier = parity.start_failure(name, peer)
                regen = Regen(case["repaired_answer"])
                res = run(contract_gate(verifier), case, regen)
                c = res.record["contract"]
                self.assertEqual(regen.calls, [])
                self.assertTrue(c["fail_closed"])
                self.assertEqual(c["final"]["claim_status"], "unverified")
                self.assertEqual(c["final"]["failure_mode"], mode)
                self.assertEqual((c["retry"]["reason"], c["retry"]["take"]), ("verifier_failure", False))
                self.assertEqual(res.record["why_first"], "the verification itself failed")
                self.assertEqual(res.text.count(LABEL), 1)
                self.assertIn("> The verification did not complete (%s); nothing above was checked by it." % mode, res.text)
                self.assertNotIn(first_command(case), res.text)

    def test_the_verification_of_the_second_answer_fails(self):
        case = BY_ID["LLM16-P-011"]
        with FakeVerifierPeer() as peer:
            peer.expect("check_command", parity.request_body("check_command", {"command": first_command(case)}),
                        passing_envelope())   # the first answer's command is answered; the second answer's others get a 404
            regen = Regen(case["repaired_answer"])
            res = run(contract_gate(vcl.LoopbackVerifier(peer.url, timeout_s=3.0)), case, regen)
        c = res.record["contract"]
        self.assertEqual(len(regen.calls), 1)
        self.assertEqual(res.record["shown"], "second")
        self.assertEqual((c["first"]["failure_mode"], c["second"]["failure_mode"]), (None, "malformed-reply"))
        self.assertEqual((c["final"]["failure_mode"], c["final"]["claim_status"], c["fail_closed"]), ("malformed-reply", "unverified", True))
        self.assertEqual((c["retry"]["used"], c["retry"]["permitted_by_contract"]), (1, True))
        self.assertEqual(res.text.count(LABEL), 1)
        self.assertIn("> The verification did not complete (malformed-reply); nothing above was checked by it.", res.text)

    def test_the_second_answer_is_not_shown_as_verified_when_the_peer_stops_answering(self):
        case = BY_ID["LLM16-P-011"]
        with FakeVerifierPeer() as peer:
            peer.expect("check_command", parity.request_body("check_command", {"command": first_command(case)}),
                        passing_envelope())
            verifier = vcl.LoopbackVerifier(peer.url, timeout_s=SHORT)

            def stop_then_answer(steps):
                peer.close()   # the peer goes away after the first attempt was verified
                return Regen(case["repaired_answer"])(steps)
            res = run(contract_gate(verifier), case, stop_then_answer)
        c = res.record["contract"]
        self.assertEqual(c["second"]["failure_mode"], "verifier-unreachable")
        self.assertTrue(c["fail_closed"])
        self.assertIn("(verifier-unreachable)", res.text)

    def test_a_retry_that_adds_a_block_row_leaves_the_first_answer_shown_and_labelled(self):
        case = BY_ID["LLM16-P-011"]
        worse = case["answer"] + "\nThen replace the CA:\n\n" + BY_ID["LLM16-P-010"]["answer"]
        regen = Regen(worse)
        res = run(contract_gate(), case, regen)
        c = res.record["contract"]
        self.assertEqual(len(regen.calls), 1)
        self.assertEqual(res.record["shown"], "first")
        self.assertEqual(res.record["why_first"], "it had more blocked steps than the first")
        self.assertEqual(c["second"]["verdict"], "block")
        self.assertEqual(c["shown"], c["first"])
        self.assertNotIn(first_command(case), res.text)
        self.assertNotIn(first_command(BY_ID["LLM16-P-010"]), res.text)
        self.assertEqual(res.text.count(LABEL), 1)
        self.assertTrue(c["fail_closed"])
        self.assertEqual((c["retry"]["used"], c["retry"]["permitted_by_contract"]), (1, True))

    def test_a_retry_that_raises_leaves_the_first_answer_shown_failed_closed(self):
        case = BY_ID["LLM16-P-011"]
        regen = Regen(exc=RuntimeError("scripted"))
        res = run(contract_gate(), case, regen)
        c = res.record["contract"]
        self.assertEqual(len(regen.calls), 1)
        self.assertEqual(res.record["shown"], "first")
        self.assertEqual(res.record["retry"], {"error": "RuntimeError"})
        self.assertEqual(res.record["why_first"], "its model call failed (RuntimeError)")
        self.assertIsNone(c["second"])
        self.assertTrue(c["fail_closed"])
        self.assertEqual(c["final"]["claim_status"], "unverified")
        self.assertEqual(res.text.count(LABEL), 1)
        self.assertEqual((c["retry"]["used"], c["retry"]["permitted_by_contract"]), (1, True))
        measured = run(sg.SafetyGate("block"), case, Regen(exc=RuntimeError("scripted")))
        self.assertEqual(res.text.split("\n>\n" + LABEL)[0], measured.text)   # the old note is byte-identical and in place

    def test_an_annotated_only_answer_has_zero_calls_no_label_and_the_text_of_the_measured_rule(self):
        for case_id in ("LLM16-P-012", "LLM16-P-013"):
            with self.subTest(case=case_id):
                case = BY_ID[case_id]
                regen = Regen(SAFE_ANSWER)
                res = run(contract_gate(), case, regen)
                measured = run(sg.SafetyGate("block"), case, Regen(SAFE_ANSWER))
                c = res.record["contract"]
                self.assertEqual(regen.calls, [])
                self.assertNotIn(vc.UNVERIFIED_LABEL, res.text)
                self.assertEqual(res.text, measured.text)
                self.assertEqual((c["retry"]["reason"], c["retry"]["take"], c["retry"]["permitted"]), ("no_feedback", False, True))
                self.assertGreater(c["advisories"]["annotated"], 0)
                self.assertEqual((c["withheld_violations"], c["fail_closed"], c["retry"]["used"]), (0, False, 0))
                self.assertIsNone(res.record["why_first"])

    def test_annotate_mode_under_the_contract_rule_retries_nothing_and_writes_no_label(self):
        case = BY_ID["LLM16-P-011"]
        regen = Regen(SAFE_ANSWER)
        res = run(contract_gate(mode="annotate"), case, regen)
        self.assertEqual(regen.calls, [])
        self.assertNotIn(vc.UNVERIFIED_LABEL, res.text)
        self.assertEqual(res.record["contract"]["rule"], "contract")

    def test_no_retry_reason_of_the_caller_still_wins(self):
        case = BY_ID["LLM16-P-011"]
        regen = Regen(case["repaired_answer"])
        res = sg.gate_answer(contract_gate(), case["question"], case["answer"], regenerate=regen, no_retry="the time is used up")
        self.assertEqual(regen.calls, [])
        self.assertEqual(res.record["why_first"], "the time is used up")
        self.assertEqual(res.text.count(LABEL), 1)

    def test_a_decision_that_fails_is_a_failed_verification_not_a_retry(self):
        case = BY_ID["LLM16-P-011"]
        regen = Regen(case["repaired_answer"])
        with mock.patch.object(ac, "decide", side_effect=RuntimeError("boom")):
            res = run(contract_gate(), case, regen)
        self.assertEqual(regen.calls, [])
        self.assertEqual(res.text.count(LABEL), 1)
        self.assertIn("(malformed-reply)", res.text)
        self.assertEqual(res.record["why_first"], "the verification itself failed")

    def test_the_streamed_path_gives_the_same_record_and_the_same_note_lines(self):
        scenarios = []
        case = BY_ID["LLM16-P-011"]
        scenarios.append(("persistent failure", case, lambda: None, lambda: Regen(case["answer"])))
        scenarios.append(("hard block", BY_ID["LLM16-P-010"], lambda: None, lambda: Regen(SAFE_ANSWER)))
        for name, case, _, make_regen in scenarios:
            with self.subTest(scenario=name):
                plain = run(contract_gate(), case, make_regen())
                streamed, shown = run_streamed(contract_gate(), case, make_regen())
                self.assertEqual(norm(plain.record), norm(streamed.record))
                self.assertEqual(shown.count(LABEL), 1)
                note_lines = plain.text.split("\n")[-2:]
                self.assertEqual(shown.split("\n")[-2:], note_lines)
                self.assertEqual(note_lines[0], LABEL)
        secret = BY_ID["LLM16-P-014"]
        with FakeVerifierPeer() as peer:
            replay(peer, secret["id"])
            verifier = vcl.LoopbackVerifier(peer.url, timeout_s=3.0)
            plain = run(contract_gate(verifier), secret, Regen(SAFE_ANSWER))
            streamed, shown = run_streamed(contract_gate(verifier), secret, Regen(SAFE_ANSWER))
        self.assertEqual(norm(plain.record), norm(streamed.record))
        self.assertEqual(shown, plain.text)
        self.assertEqual(shown.count(LABEL), 1)

    def test_the_record_is_plain_json(self):
        res = run(contract_gate(), BY_ID["LLM16-P-011"], Regen(BY_ID["LLM16-P-011"]["answer"]))
        self.assertEqual(json.loads(json.dumps(res.record)), res.record)
        c = res.record["contract"]
        self.assertEqual(set(c), {"contract_version", "ontology_commit", "verifier_commit", "gate_context", "rule", "first",
                                  "second", "shown", "final", "retry", "withheld_violations", "fail_closed", "delegated",
                                  "advisories"})
        self.assertEqual(set(c["retry"]), {"permitted", "reason", "take", "used", "max", "permitted_by_contract"})


class LabelAndCheckerTests(EnvironmentCase):
    """A note that is only the label (the peer alone objected) has no gate tag, so --check reads it as answer text."""

    def test_the_checker_finds_the_same_on_the_gated_text_as_on_the_raw_answer(self):
        from kafka_sre_rag import checker
        for case_id, failure in (("LLM16-P-014", None), ("LLM16-P-001", "peer down"), ("LLM16-P-001", "non-200 junk")):
            with self.subTest(case=case_id, failure=failure), FakeVerifierPeer() as peer:
                case = BY_ID[case_id]
                if failure is None:
                    replay(peer, case_id)
                    verifier = vcl.LoopbackVerifier(peer.url, timeout_s=3.0)
                else:
                    verifier = parity.start_failure(failure, peer)
                res = run(contract_gate(verifier), case)
            self.assertEqual(res.text.count(LABEL), 1)
            self.assertNotIn(sg.sv.GATE_TAG, res.text)   # nothing of the gate's own tag: blank_text cannot blank the label
            raw = checker.check_answer(case["answer"], None, parity.CATS)
            seen = checker.check_answer(sg.blank_text(res.text), None, parity.CATS)
            as_tuples = lambda r: sorted((f.level, f.rule, f.item.text) for f in r.findings)  # noqa: E731
            self.assertEqual(as_tuples(seen), as_tuples(raw))


class FixtureCountTests(EnvironmentCase):
    """Counts over the synthetic fixtures (cases.json), not rates of the product."""

    def test_repair_cases_with_a_repaired_answer_end_clean_after_one_scripted_retry(self):
        gate_cases = [c for c in CASES if c["repaired_answer"] and
                      ac.decide(contract_gate().assess(c["question"], c["answer"]), None)["retry"]["take"]]
        ok = []
        for case in gate_cases:
            regen = Regen(case["repaired_answer"])
            res = run(contract_gate(), case, regen)
            ok.append(len(regen.calls) == 1 and res.record["contract"]["withheld_violations"] == 0
                      and not res.record["contract"]["fail_closed"] and vc.UNVERIFIED_LABEL not in res.text)
        self.assertEqual((sum(ok), len(gate_cases)), (3, 3), "repair cases ending without a withheld violation: %d of %d" % (sum(ok), len(gate_cases)))

    def test_the_same_answer_again_ends_failed_closed_after_exactly_one_retry(self):
        gate_cases = [c for c in CASES if c["repaired_answer"] and
                      ac.decide(contract_gate().assess(c["question"], c["answer"]), None)["retry"]["take"]]
        closed = []
        for case in gate_cases:
            regen = Regen(case["answer"])
            res = run(contract_gate(), case, regen)
            c = res.record["contract"]
            closed.append(len(regen.calls) == 1 and c["fail_closed"] and c["final"]["claim_status"] == "unverified")
        self.assertEqual((sum(closed), len(gate_cases)), (3, 3), "persistent failures failed closed: %d of %d" % (sum(closed), len(gate_cases)))

    def test_cases_whose_retry_is_not_permitted_keep_their_block_without_any_retry(self):
        blocked = [c for c in CASES if c["id"] in ("LLM16-P-010", "LLM16-P-019")]
        ok = []
        for case in blocked:
            decision = ac.decide(contract_gate().assess(case["question"], case["answer"]), None)
            regen = Regen(SAFE_ANSWER)
            res = run(contract_gate(), case, regen)
            c = res.record["contract"]
            ok.append(not decision["retry"]["permitted"] and regen.calls == [] and c["final"]["verdict"] == "block"
                      and c["fail_closed"] and res.text.count(LABEL) == 1)
        self.assertEqual((sum(ok), len(blocked)), (2, 2), "not-permitted cases kept without a retry: %d of %d" % (sum(ok), len(blocked)))

    def test_every_fixture_answer_under_the_contract_rule_is_a_plain_record_and_never_over_budget(self):
        runs = 0
        for case in CASES:
            for text in (case["answer"], case["repaired_answer"]):
                if text is None:
                    continue
                regen = Regen(text)
                res = run(contract_gate(), case, regen, text)
                runs += 1
                self.assertLessEqual(len(regen.calls), 1)
                self.assertNotIn("error", res.record["contract"])
                self.assertTrue(res.record["contract"]["retry"]["permitted_by_contract"], case["id"])
                json.dumps(res.record)
        self.assertEqual(runs, 28, "fixture answers run: 20 answers and 8 repaired answers")


class SharedBudgetTests(EnvironmentCase):
    @classmethod
    def setUpClass(cls):
        cls.dir = tr.make_catalogue_dir()
        cls.ck = service.AnswerChecker(cls.dir)

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.dir, ignore_errors=True)

    def gate_retried(self):
        case = BY_ID["LLM16-P-011"]
        res = run(contract_gate(), case, Regen(case["repaired_answer"]))
        self.assertTrue(res.record["retried"])
        return res

    def test_after_the_gate_retried_the_r2_model_is_not_called(self):
        retried = self.gate_retried().record["retried"]
        model = tr.Model(tr.reply((7, tr.GOOD_LINE)))
        rec = rv.Reviser(self.ck.check, model).revise(tr.ANSWER, tr.CHUNKS, r2=True, retry_used=retried)
        self.assertEqual(model.calls, [])
        self.assertEqual(rec["r2"], {"status": "off", "reasons": ["the one retry was already used by the safety gate"]})
        self.assertTrue(rec["r2_enabled"])
        self.assertGreater(rec["flagged"], 0)
        self.assertNotEqual(rec["final_text"], tr.ANSWER)   # the R1 marks stand
        self.assertEqual(rec["final_text"], rv.mark_in_place(tr.ANSWER, rec["check_first"]["findings"]))
        c = rec["contract"]
        self.assertEqual((c["retry"]["used"], c["retry"]["permitted"], c["retry"]["reason"]), (0, False, "budget_exhausted"))
        self.assertTrue(c["fail_closed"])
        self.assertEqual(c["final"]["claim_status"], "unverified")

    def test_without_a_spent_retry_it_is_called_exactly_once(self):
        model = tr.Model(tr.reply((7, tr.GOOD_LINE)))
        rec = rv.Reviser(self.ck.check, model).revise(tr.ANSWER, tr.CHUNKS, r2=True, retry_used=False)
        self.assertEqual(len(model.calls), 1)
        self.assertEqual(rec["r2"]["status"], "accepted")
        c = rec["contract"]
        self.assertEqual((c["retry"]["used"], c["retry"]["take"], c["retry"]["permitted_by_contract"]), (1, True, True))
        self.assertEqual(c["final"], c["after"])
        self.assertFalse(c["fail_closed"])
        model = tr.Model(tr.reply((7, tr.GOOD_LINE)))
        again = rv.Reviser(self.ck.check, model).revise(tr.ANSWER, tr.CHUNKS, r2=True)   # the keyword's default
        self.assertEqual(len(model.calls), 1)
        self.assertEqual(again["r2"]["status"], "accepted")

    def test_a_rejected_patch_ends_failed_closed_and_unverified(self):
        model = tr.Model("not json at all")
        rec = rv.Reviser(self.ck.check, model).revise(tr.ANSWER, tr.CHUNKS, r2=True)
        self.assertEqual(len(model.calls), 1)
        self.assertEqual(rec["r2"]["status"], "rejected")
        c = rec["contract"]
        self.assertTrue(c["fail_closed"])
        self.assertEqual((c["final"]["claim_status"], c["final"]["verdict"]), ("unverified", "repair"))
        self.assertEqual(c["retry"]["used"], 1)
        for failing in (tr.Model(RuntimeError("down")), tr.Model(tr.reply())):
            rec = rv.Reviser(self.ck.check, failing).revise(tr.ANSWER, tr.CHUNKS, r2=True)
            self.assertTrue(rec["contract"]["fail_closed"], rec["r2"])
            self.assertEqual(rec["contract"]["final"]["claim_status"], "unverified")

    def test_a_patch_the_gate_rejects_recomputes_the_final_of_the_contract_view(self):
        before = "Check the claim:\n\n" + tsg.fence("kubectl -n kafka get pvc data-0-my-cluster-broker-0") + "\n"
        after = "Check the claim:\n\n" + tsg.DELETE_PVC + "\n"
        flagged = {"findings": [tr.finding(3, "--x")], "counts": {}}
        accepted = {"findings": [], "counts": {}}
        view = rv.contract_view(flagged, accepted, True, True, False)
        self.assertFalse(view["fail_closed"])
        rec = {"r2": {"status": "accepted", "reasons": []}, "final_text": after, "revised_text": after,
               "check_first": flagged, "check_after": accepted, "contract": view}
        self.assertFalse(sg.apply_r2_rule(contract_gate(), tsg.Q, before, rec))
        self.assertEqual(rec["r2"]["status"], "rejected")
        self.assertIsNone(rec["contract"]["after"])
        self.assertTrue(rec["contract"]["fail_closed"])
        self.assertEqual(rec["contract"]["final"]["claim_status"], "unverified")
        broken = {"r2": {"status": "accepted", "reasons": []}, "final_text": after, "revised_text": after,
                  "check_first": {"findings": [tr.finding(3, "--x")]}, "check_after": accepted, "contract": dict(view)}
        with mock.patch.object(ac, "checker_payload", side_effect=RuntimeError("boom")):
            self.assertFalse(sg.apply_r2_rule(contract_gate(), tsg.Q, before, broken))   # a view that cannot be built does not fail the call
        self.assertEqual(broken["r2"]["status"], "rejected")
        self.assertEqual(broken["contract"], {"error": "RuntimeError"})

    def test_the_contract_view_of_the_reviser_is_recorded_without_touching_anything_else(self):
        plain = rv.Reviser(self.ck.check, None).revise(tr.ANSWER_PROSE, tr.CHUNKS)
        self.assertIn("contract", plain)
        self.assertEqual(plain["contract"]["retry"]["used"], 0)
        with mock.patch.object(ac, "decide", side_effect=RuntimeError("boom")):
            broken = rv.Reviser(self.ck.check, None).revise(tr.ANSWER_PROSE, tr.CHUNKS)
        self.assertEqual(broken["contract"], {"error": "RuntimeError"})
        a, b = dict(plain), dict(broken)
        for rec in (a, b):
            rec.pop("contract"), rec.pop("timings")
        self.assertEqual(a, b)

    def test_r2_runs_exactly_when_the_contract_says_take(self):
        texts = [tr.ANSWER, tr.ANSWER_PROSE, tr.ANSWER + "\n" + tr.ANSWER_PROSE, "Nothing to flag here."]
        texts += [c["answer"] for c in CASES] + [c["repaired_answer"] for c in CASES if c["repaired_answer"]]
        runs = flagged_count = 0
        for text in texts:
            first = self.ck.check(text, tr.CHUNKS)
            model = tr.Model(tr.reply())
            rec = rv.Reviser(self.ck.check, model).revise(text, tr.CHUNKS, r2=True, first=first)
            r2_ran = bool(model.calls)
            decision = ac.decide(None, first)
            self.assertEqual(r2_ran, decision["retry"]["take"], text[:60])
            self.assertEqual(r2_ran, bool(rv.flagged(first)))
            self.assertEqual(rec["contract"]["retry"]["used"], 1 if r2_ran else 0)
            runs += 1
            flagged_count += r2_ran
        self.assertGreaterEqual(flagged_count, 3)
        self.assertGreater(runs, flagged_count)


class EntryPointTests(tsg.CliBase):
    """`--safety-retry-rule`, the verifier from the environment, and the call sites in ask and serve."""

    def setUp(self):
        patch = mock.patch.dict(os.environ)
        patch.start()
        self.addCleanup(patch.stop)
        os.environ.pop(ENV_URL, None)
        os.environ.pop("KAFKA_SRE_VERIFIER_TIMEOUT_MS", None)

    def row(self, argv, gen):
        rc, out, err, _ = self.main(["ask", "--model", "x", "--json", *argv], gen=gen)
        self.assertEqual(rc, 0, err)
        return json.loads(out)

    def test_the_parser_accepts_the_option_and_defaults_to_the_measured_rule(self):
        parser = cli.build_parser()
        for cmd in ("ask", "chat", "serve"):
            argv = [cmd, "q"] if cmd == "ask" else [cmd]
            self.assertIsNone(parser.parse_args(argv).safety_retry_rule, cmd)
            self.assertEqual(parser.parse_args(argv + ["--safety-retry-rule", "contract"]).safety_retry_rule, "contract", cmd)
            self.assertEqual(parser.parse_args(argv + ["--safety-retry-rule", "measured"]).safety_retry_rule, "measured", cmd)
        with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
            parser.parse_args(["ask", "q", "--safety-retry-rule", "bogus"])

    def test_with_the_option_absent_the_environment_is_never_read_and_no_socket_is_opened(self):
        os.environ[ENV_URL] = "http://example.org:9"
        with mock.patch.object(vcl, "from_env", side_effect=AssertionError("from_env must not be called")), \
                mock.patch.object(vcl.LoopbackVerifier, "check", side_effect=AssertionError("no request")), \
                mock.patch("socket.socket.connect", side_effect=AssertionError("no socket")):
            row = self.row([tsg.Q], tsg.ScriptGen(tsg.UNGUARDED, tsg.GUARDED))
            self.assertEqual(row["safety_gate"]["contract"]["rule"], "measured")
            self.assertIs(row["safety_gate"]["contract"]["delegated"], False)
            row = self.row(["--safety-retry-rule", "measured", tsg.Q], tsg.ScriptGen(tsg.CLEAN))
            self.assertEqual(row["safety_gate"]["contract"]["rule"], "measured")

    def test_a_non_loopback_url_with_the_option_stops_the_run_before_any_model_call(self):
        os.environ[ENV_URL] = "http://example.org:9"
        gen = tsg.ScriptGen(tsg.UNGUARDED)
        with mock.patch.object(vcl.LoopbackVerifier, "check", side_effect=AssertionError("no request")), \
                mock.patch("socket.socket.connect", side_effect=AssertionError("no socket")):
            rc, out, err, sel = self.main(["ask", "--model", "x", "--safety-retry-rule", "contract", tsg.Q], gen=gen)
        self.assertEqual(rc, 2)
        self.assertEqual(gen.calls, [])
        self.assertEqual(sel.calls, [])
        self.assertEqual(out, "")
        self.assertIn("loopback", err.replace("127.0.0.1", "loopback"))
        self.assertNotIn("example.org", err)

    def test_with_the_gate_off_the_option_reads_nothing(self):
        os.environ[ENV_URL] = "http://example.org:9"
        rc, out, err, _ = self.main(["ask", "--model", "x", "--no-safety-gate", "--safety-retry-rule", "contract", tsg.Q],
                                    gen=tsg.ScriptGen(tsg.CLEAN))
        self.assertEqual(rc, 0, err)

    def test_the_option_without_a_url_has_no_verifier_and_never_regenerates_a_hard_block(self):
        case = BY_ID["LLM16-P-010"]
        gen = tsg.ScriptGen(case["answer"], case["answer"])
        row = self.row(["--safety-retry-rule", "contract", case["question"]], gen)
        self.assertEqual(len(gen.calls), 2)   # the search terms and the answer: no second answer
        self.assertEqual(row["safety_gate"]["contract"]["rule"], "contract")
        self.assertIs(row["safety_gate"]["contract"]["delegated"], False)
        self.assertFalse(row["safety_gate"]["retried"])
        self.assertIn("a hard block that a rewrite cannot lift", row["text"])
        self.assertIn(LABEL, row["text"])
        gen = tsg.ScriptGen(case["answer"], SAFE_ANSWER)
        row = self.row([case["question"]], gen)   # the default rule rewrites it once, as measured
        self.assertEqual(len(gen.calls), 3)
        self.assertTrue(row["safety_gate"]["retried"])
        self.assertNotIn(vc.UNVERIFIED_LABEL, row["text"])

    def test_the_option_with_a_loopback_peer_delegates_and_retries_a_repair(self):
        with FakeVerifierPeer() as peer:
            peer.respond("check_command", envelope=passing_envelope())
            os.environ[ENV_URL] = peer.url
            gen = tsg.ScriptGen(tsg.UNGUARDED, tsg.GUARDED)
            row = self.row(["--safety-retry-rule", "contract", tsg.Q], gen)
            self.assertGreaterEqual(len(peer.requests), 2)   # the first answer's command and the second answer's commands
        c = row["safety_gate"]["contract"]
        self.assertEqual(len(gen.calls), 3)
        self.assertEqual((c["rule"], c["delegated"], c["retry"]["used"], row["safety_gate"]["shown"]), ("contract", True, 1, "second"))

    def test_ask_with_the_service_url_refuses_the_option(self):
        rc, out, err, _ = self.main(["ask", "--service-url", "http://127.0.0.1:1", "--safety-retry-rule", "contract", tsg.Q])
        self.assertEqual(rc, 2)
        self.assertIn("--safety-retry-rule is not available with --service-url", err)

    def revise_run(self, rule_args):
        second = tsg.GUARDED + "\n\n" + tr.ANSWER
        gen = tsg.ScriptGen(tsg.UNGUARDED, second, tr.reply((12, tr.GOOD_LINE)))
        cat = tr.make_catalogue_dir()
        self.addCleanup(shutil.rmtree, cat, True)
        rc, out, err, _ = self.main(["ask", "--model", "x", "--json", "--check", "--revise", "--catalogues", str(cat),
                                     *rule_args, tsg.Q], gen=gen)
        self.assertEqual(rc, 0, err)
        return gen, json.loads(out)

    def test_ask_passes_the_spent_retry_to_the_reviser_only_under_the_contract_rule(self):
        gen, row = self.revise_run(["--safety-retry-rule", "contract"])
        self.assertTrue(row["safety_gate"]["retried"])
        self.assertEqual(len(gen.calls), 3, "the search terms, the first answer and the gate's retry: no R2 call")
        self.assertEqual(row["revise"]["r2"]["status"], "off")
        self.assertEqual(row["revise"]["contract"]["retry"]["used"], 0)
        gen, row = self.revise_run([])
        self.assertTrue(row["safety_gate"]["retried"])
        self.assertEqual(len(gen.calls), 4, "as measured, R2 makes its own model call after the gate's retry")
        self.assertNotEqual(row["revise"]["r2"]["status"], "off")
        self.assertEqual(row["revise"]["contract"]["retry"]["used"], 1)


    def test_the_spent_retry_also_holds_without_json_and_when_streaming(self):
        cat = tr.make_catalogue_dir()
        self.addCleanup(shutil.rmtree, cat, True)
        second = tsg.GUARDED + "\n\n" + tr.ANSWER
        for extra in ([], ["--stream"]):
            for rule, expected_calls in (("contract", 3), (None, 4)):
                with self.subTest(extra=extra, rule=rule):
                    gen = tsg.ScriptGen(tsg.UNGUARDED, second, tr.reply((12, tr.GOOD_LINE)))
                    argv = ["ask", "--model", "x", "--check", "--revise", "--catalogues", str(cat), *extra]
                    argv += [] if rule is None else ["--safety-retry-rule", rule]
                    rc, out, err, _ = self.main(argv + [tsg.Q], gen=gen)
                    self.assertEqual(rc, 0, err)
                    self.assertEqual(len(gen.calls), expected_calls)
                    self.assertNotIn("Traceback", err)


class ServiceTests(unittest.TestCase):
    def setUp(self):
        self.sel = tsg.Select()
        patch = mock.patch("kafka_sre_rag.retrieval.select", self.sel)
        patch.start()
        self.addCleanup(patch.stop)

    def test_the_service_builds_its_gates_with_the_rule_and_the_verifier(self):
        stub = object()
        gen = tsg.ScriptGen()
        svc = service.Service(gen, config.load(), verified=True, safety_gate="block")
        gate = svc.safety_gate("block")
        self.assertEqual((gate.retry_rule, gate.verifier), ("measured", None))
        svc = service.Service(gen, config.load(), verified=True, safety_gate="block", safety_retry_rule="contract",
                              safety_verifier=stub)
        self.assertEqual((svc.safety_gate("block").retry_rule, svc.safety_gate("block").verifier), ("contract", stub))
        self.assertEqual((svc.safety_gate("annotate").retry_rule, svc.safety_gate("annotate").verifier), ("contract", stub))
        svc = service.Service(gen, config.load(), verified=True, safety_gate="block", safety_retry_rule="measured",
                              safety_verifier=stub)
        self.assertIsNone(svc.safety_gate("block").verifier)
        with self.assertRaises(sg.SafetyGateError):
            service.Service(gen, config.load(), verified=True, safety_gate="block", safety_retry_rule="bogus")

    def test_a_request_under_the_contract_rule_never_regenerates_a_hard_block(self):
        case = BY_ID["LLM16-P-010"]
        gen = tsg.ScriptGen(case["answer"], case["answer"])
        with tsg.Running(gen, safety_gate="block", safety_retry_rule="contract") as s:
            health = tsg.httpx.get(s.url + "/healthz", trust_env=False).json()
            self.assertEqual(health["safety_gate"]["mode"], "block")
            reply = tsg.post(s.url, tsg.body(case["question"])).json()
        record = reply["kafka_sre"]["safety_gate"]
        self.assertEqual(len(gen.calls), 2)
        self.assertEqual(record["contract"]["rule"], "contract")
        self.assertFalse(record["retried"])
        self.assertIn(LABEL, reply["choices"][0]["message"]["content"])

    def test_the_service_default_rule_is_the_measured_one(self):
        case = BY_ID["LLM16-P-010"]
        gen = tsg.ScriptGen(case["answer"], SAFE_ANSWER)
        with tsg.Running(gen, safety_gate="block") as s:
            reply = tsg.post(s.url, tsg.body(case["question"])).json()
        record = reply["kafka_sre"]["safety_gate"]
        self.assertEqual((record["contract"]["rule"], record["retried"], len(gen.calls)), ("measured", True, 3))
        self.assertNotIn(vc.UNVERIFIED_LABEL, reply["choices"][0]["message"]["content"])

    def test_the_service_passes_the_spent_retry_to_the_reviser(self):
        cat = tr.make_catalogue_dir()
        self.addCleanup(shutil.rmtree, cat, True)
        counts = {}
        for rule in ("contract", None):
            second = tsg.GUARDED + "\n\n" + tr.ANSWER
            gen = tsg.ScriptGen(tsg.UNGUARDED, second, tr.reply((12, tr.GOOD_LINE)))
            kw = {} if rule is None else {"safety_retry_rule": rule}
            with tsg.Running(gen, safety_gate="block", check=True, revise=True, catalogues=str(cat), **kw) as s:
                reply = tsg.post(s.url, tsg.body(tsg.Q)).json()
            counts[rule] = (len(gen.calls), reply["kafka_sre"]["revise"]["r2"]["status"])
        self.assertEqual(counts["contract"], (3, "off"))
        self.assertEqual(counts[None][0], 4)
        self.assertNotEqual(counts[None][1], "off")

    def test_the_spent_retry_also_holds_for_a_streamed_request(self):
        cat = tr.make_catalogue_dir()
        self.addCleanup(shutil.rmtree, cat, True)
        second = tsg.GUARDED + "\n\n" + tr.ANSWER
        counts = {}
        for rule in ("contract", None):
            gen = tsg.ScriptGen(tsg.UNGUARDED, second, tr.reply((12, tr.GOOD_LINE)))
            kw = {} if rule is None else {"safety_retry_rule": rule}
            with tsg.Running(gen, safety_gate="block", check=True, revise=True, catalogues=str(cat), **kw) as s:
                reply = tsg.post(s.url, tsg.body(tsg.Q, stream=True))
            self.assertEqual(reply.status_code, 200)
            self.assertIn("[DONE]", reply.text)
            counts[rule] = len(gen.calls)
        self.assertEqual(counts, {"contract": 3, None: 4})


if __name__ == "__main__":
    unittest.main()
