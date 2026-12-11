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
import time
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
TAG = "> **%s**" % sg.sv.GATE_TAG
LABEL = TAG + " **%s.**" % vc.UNVERIFIED_LABEL
LONG = 2.0   # no exchange here is expected to time out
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
    if isinstance(out.get("contract"), dict):
        out["contract"].pop("seconds", None)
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
            gate = sg.SafetyGate("block", verifier=vcl.LoopbackVerifier(peer.url, timeout_s=LONG))   # set, never called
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
            gate = sg.SafetyGate("block", verifier=vcl.LoopbackVerifier(peer.url, timeout_s=LONG))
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
                         ["", ">", LABEL, TAG + " Verdict: repair; claim status: unverified; missing-precondition, ownership-violation.",
                          TAG + " The verification did not complete (timeout); nothing above was checked by it."])
        self.assertEqual(sg.end_note(gate, gate.assess("q", "Plain."), contract=dict(label, failure_mode=None)).split("\n"),
                         [LABEL, TAG + " Verdict: repair; claim status: unverified; missing-precondition, ownership-violation."])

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
                self.assertIn(TAG + " Verdict: repair; claim status: unverified; ", res.text)
                self.assertNotIn("did not complete", res.text)

    def test_a_hard_block_a_mixed_answer_and_the_other_withheld_steps_are_never_regenerated(self):
        sentence = sg.CONTRACT_WHY["hard_block"]
        self.assertEqual(sentence, "a step is a hard block that a rewrite cannot lift")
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
        self.assertIn(TAG + " Verdict: escalate; availability-risk.", res.text)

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
                self.assertIn(TAG + " The verification did not complete (%s); nothing above was checked by it." % mode, res.text)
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
        self.assertIn(TAG + " The verification did not complete (malformed-reply); nothing above was checked by it.", res.text)

    def test_the_second_answer_is_not_shown_as_verified_when_the_peer_stops_answering(self):
        case = BY_ID["LLM16-P-011"]
        with FakeVerifierPeer() as peer:
            peer.expect("check_command", parity.request_body("check_command", {"command": first_command(case)}),
                        passing_envelope())
            verifier = vcl.LoopbackVerifier(peer.url, timeout_s=LONG)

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
                                  "delegated_verdict", "advisories", "seconds"})
        self.assertEqual(set(c["retry"]), {"permitted", "reason", "take", "used", "max", "permitted_by_contract"})


class LabelAndCheckerTests(EnvironmentCase):
    """The lines the option adds are marked as the gate's own notes. The note never names a command."""

    SCENARIOS = (("LLM16-P-014", None), ("LLM16-P-003", "peer down"), ("LLM16-P-003", "non-200 junk"),
                 ("LLM16-P-001", "slow past the deadline"), ("LLM16-P-011", "peer down"))

    def gated(self, case_id, failure):
        case = BY_ID[case_id]
        with FakeVerifierPeer() as peer:
            if failure is None:
                replay(peer, case_id)
                verifier = vcl.LoopbackVerifier(peer.url, timeout_s=LONG)
            else:
                verifier = parity.start_failure(failure, peer)
            return case, run(contract_gate(verifier), case)

    def test_the_lines_the_option_adds_are_marked_as_the_gates_own_notes(self):
        for case_id, failure in self.SCENARIOS:
            with self.subTest(case=case_id, failure=failure):
                case, res = self.gated(case_id, failure)
                lines = res.text.split("\n")
                self.assertEqual(lines.count(LABEL), 1)
                added = lines[lines.index(LABEL):]
                self.assertGreaterEqual(len(added), 2)
                for line in added:
                    self.assertTrue(line.startswith(TAG + " "), line)   # the tag is in each line, not only in the first
                blanked = sg.blank_text(res.text).split("\n")
                self.assertEqual(len(blanked), len(lines))
                self.assertEqual(blanked[lines.index(LABEL):], [""] * len(added))
                self.assertNotIn(vc.UNVERIFIED_LABEL, "\n".join(blanked))

    def test_the_checker_finds_the_same_with_and_without_the_added_note(self):
        from kafka_sre_rag import checker
        as_tuples = lambda r: sorted((f.level, f.rule, f.item.text) for f in r.findings)  # noqa: E731
        flagged = 0
        for case_id, failure in self.SCENARIOS:
            with self.subTest(case=case_id, failure=failure):
                case, res = self.gated(case_id, failure)
                measured = run(sg.SafetyGate("block"), case)   # the same answer without the option
                with_note = as_tuples(checker.check_answer(sg.blank_text(res.text), None, parity.CATS))
                without = as_tuples(checker.check_answer(sg.blank_text(measured.text), None, parity.CATS))
                self.assertEqual(with_note, without)
                flagged += bool(with_note)
                captured = []
                sg.check_view(lambda text, chunks: captured.append(text))(res.text, None)
                self.assertNotIn(vc.UNVERIFIED_LABEL, captured[0])
                self.assertNotIn("did not complete", captured[0])
                self.assertNotIn("did not pass", captured[0])
        self.assertGreaterEqual(flagged, 1)   # at least one scenario has a finding to compare

    def test_the_peer_alone_objects_the_commands_stay_shown_and_the_note_says_they_are_not_verified(self):
        case, res = self.gated("LLM16-P-014", None)
        self.assertTrue(res.text.startswith(case["answer"]))   # the command is shown in full
        added = res.text.split("\n")[res.text.split("\n").index(LABEL):]
        self.assertEqual(added, [LABEL, TAG + " Verdict: block; forbidden-operation, secret-exposure.",
                                 TAG + " The loopback verifier did not pass 1 command(s) shown above (forbidden-operation, "
                                 "secret-exposure); they are not verified advice. Check them before use."])
        self.assertNotIn("claim status", "\n".join(added))   # a cited claim status is not printed
        self.assertNotIn(first_command(case), "\n".join(added))   # no command and no request text in the note
        self.assertNotIn("secret get", "\n".join(added))
        _, res = self.gated("LLM16-P-001", "peer down")
        added = res.text.split("\n")[res.text.split("\n").index(LABEL):]
        self.assertEqual(added[1], TAG + " Verdict: repair; claim status: unverified; verifier-failure.")
        self.assertEqual(added[2], TAG + " The verification did not complete (verifier-unreachable); nothing above was checked by it.")
        self.assertEqual(added[3], TAG + " The loopback verifier did not pass 1 command(s) shown above (verifier-failure); "
                                   "they are not verified advice. Check them before use.")

    def test_a_step_the_gate_withholds_gets_no_not_verified_line(self):
        case, res = self.gated("LLM16-P-011", "peer down")
        self.assertEqual(res.text.count(LABEL), 1)
        self.assertNotIn("did not pass", res.text)
        self.assertIn("claim status: unverified", res.text)
        self.assertIn("(verifier-unreachable)", res.text)

    def test_the_number_is_the_number_of_commands_that_did_not_pass(self):
        case = BY_ID["LLM16-P-012"]
        self.assertEqual(len(ac.delegate_units(case["answer"])), 3)
        with FakeVerifierPeer() as peer:
            peer.respond("check_command", envelope=envelope("check_command", vc.make_result(PR, [vc.AVAILABILITY_RISK],
                                                                                           claim_status=vc.CITED)))
            res = run(contract_gate(vcl.LoopbackVerifier(peer.url, timeout_s=LONG)), case)
        self.assertIn("did not pass 3 command(s) shown above (availability-risk)", res.text)


class DelegationScopeTests(EnvironmentCase):
    """Delegation runs only in mode block; the label is written only there."""

    def test_annotate_mode_never_calls_the_peer(self):
        case = BY_ID["LLM16-P-014"]
        with FakeVerifierPeer() as peer:
            replay(peer, case["id"])
            res = run(contract_gate(vcl.LoopbackVerifier(peer.url, timeout_s=LONG), mode="annotate"), case, Regen(SAFE_ANSWER))
            self.assertEqual(peer.requests, [])   # zero requests
        self.assertFalse(res.record["contract"]["delegated"])
        self.assertNotIn(vc.UNVERIFIED_LABEL, res.text)
        with FakeVerifierPeer() as peer:
            replay(peer, case["id"])
            res = run(contract_gate(vcl.LoopbackVerifier(peer.url, timeout_s=LONG)), case, Regen(SAFE_ANSWER))
            self.assertEqual(len(peer.requests), 1)   # block mode: one command, one request
        self.assertTrue(res.record["contract"]["delegated"])

    def test_one_attempts_delegation_ends_within_the_deadline_with_a_slow_peer(self):
        case = BY_ID["LLM16-P-001"]   # one command
        with FakeVerifierPeer() as peer:
            peer.respond("check_command", envelope=passing_envelope(), delay=2.5)
            verifier = vcl.LoopbackVerifier(peer.url, timeout_s=5.0)   # the client's own deadline is far longer
            with mock.patch.object(ac, "DELEGATION_DEADLINE_S", 1.0):
                started = time.monotonic()
                payload = ac.delegated(verifier, case["answer"])
                elapsed = time.monotonic() - started
        self.assertLess(elapsed, 1.5)
        self.assertEqual(payload, vc.fail_closed("timeout", PR))

    def test_several_slow_commands_share_one_deadline(self):
        text = "Look:\n\n```bash\nkubectl get pods -n a\nkubectl get pods -n b\nkubectl get pods -n c\n```\n"
        with FakeVerifierPeer() as peer:
            peer.respond("check_command", envelope=passing_envelope(), delay=0.6)
            verifier = vcl.LoopbackVerifier(peer.url, timeout_s=5.0)
            with mock.patch.object(ac, "DELEGATION_DEADLINE_S", 1.0):
                started = time.monotonic()
                detail = ac.delegated_detail(verifier, text)
                elapsed = time.monotonic() - started
        self.assertLess(elapsed, 1.5)   # three commands of 0.6 s would take 1.8 s
        self.assertEqual(detail[0]["failure_mode"], "timeout")
        self.assertEqual(detail[1], 2)   # the first passed; the second ran out of time and the third was not sent

    def test_the_default_rule_never_calls_a_peer_even_in_block_mode(self):
        case = BY_ID["LLM16-P-014"]
        with FakeVerifierPeer() as peer:
            gate = sg.SafetyGate("block", verifier=vcl.LoopbackVerifier(peer.url, timeout_s=LONG))
            run(gate, case, Regen(SAFE_ANSWER))
            self.assertEqual(peer.requests, [])


class TimingTests(EnvironmentCase):
    """The measured latency does not include the contract view."""

    SLOW = 0.5   # an injected delay: the measured value must stay far below it

    def slow_decide(self):
        real = ac.decide

        def slow(*args, **kwargs):
            time.sleep(self.SLOW)
            return real(*args, **kwargs)
        return mock.patch.object(ac, "decide", slow)

    def test_the_gate_seconds_do_not_include_the_contract_view(self):
        with self.slow_decide():
            res = sg.gate_answer(sg.SafetyGate("block"), tsg.Q, tsg.CLEAN, 5, False)
        self.assertLess(res.record["seconds"], 0.25)
        self.assertGreaterEqual(res.record["contract"]["seconds"], self.SLOW)   # the view's own time is in the block
        self.assertNotIn("error", res.record["contract"])

    def test_the_reviser_timings_do_not_include_the_contract_view(self):
        directory = tr.make_catalogue_dir()
        self.addCleanup(shutil.rmtree, directory, True)
        checker = service.AnswerChecker(directory)
        with self.slow_decide():
            rec = rv.Reviser(checker.check, None).revise(tr.ANSWER_PROSE, tr.CHUNKS)
        self.assertLess(rec["timings"]["total_s"], 0.25)
        self.assertGreaterEqual(rec["contract"]["seconds"], self.SLOW)


class R2DeniedTests(EnvironmentCase):
    """safety_gate.r2_denied: a static sentence, or None."""

    @staticmethod
    def record(reason, retried=False):
        return {"retried": retried, "contract": {"retry": {"reason": reason, "used": int(retried)}}}

    def test_the_sentences_are_the_ones_of_why_first(self):
        gate = contract_gate()
        expected = {"hard_block": "a step is a hard block that a rewrite cannot lift",
                    "secret": "the verifier found credential material", "escalate": "a person has to weigh it",
                    "verifier_failure": "the verification itself failed",
                    "budget_exhausted": "the verification result was already failed closed"}   # a first attempt that arrived so
        for word, sentence in expected.items():
            self.assertEqual(sg.r2_denied(gate, self.record(word)), sentence, word)
        spent = "the one retry was already used by the safety gate"   # said only for a gate that did retry
        self.assertEqual(sg.r2_denied(gate, self.record("pass", retried=True)), spent)
        self.assertEqual(sg.R2_RETRY_SPENT, spent)
        self.assertNotEqual(sg.CONTRACT_WHY["budget_exhausted"], spent)

    def test_allowed_cases(self):
        gate = contract_gate()
        for word in ("pass", "no_feedback", "repair"):
            self.assertIsNone(sg.r2_denied(gate, self.record(word)), word)

    def test_a_record_without_a_usable_contract_view_denies_it(self):
        gate = contract_gate()
        for record in (None, {}, [], {"contract": None}, {"contract": {"error": "RuntimeError"}},
                       {"contract": {"retry": {}}}, {"contract": {"retry": {"reason": 3}}}, {"retried": False},
                       self.record("not-a-reason-word")):
            self.assertEqual(sg.r2_denied(gate, record), "the contract view of the gate is missing", repr(record))

    def test_the_gate_absent_or_the_measured_rule_never_denies(self):
        for gate in (None, sg.SafetyGate("block"), sg.SafetyGate("annotate"), sg.SafetyGate("block", retry_rule="measured")):
            for record in (self.record("hard_block"), self.record("secret", retried=True), None, {}):
                self.assertIsNone(sg.r2_denied(gate, record))

    def test_the_gate_record_of_a_real_run_says_what_the_function_expects(self):
        res = run(contract_gate(), BY_ID["LLM16-P-010"], Regen(SAFE_ANSWER))
        self.assertEqual(sg.r2_denied(contract_gate(), res.record), sg.CONTRACT_WHY["hard_block"])
        res = run(contract_gate(), BY_ID["LLM16-P-011"], Regen(BY_ID["LLM16-P-011"]["repaired_answer"]))
        self.assertEqual(sg.r2_denied(contract_gate(), res.record), sg.R2_RETRY_SPENT)


class RefusedRetryTests(tsg.CliBase):
    """H1. Under the rule contract the answer has ONE retry, taken only when the gate's decision for the first attempt allows
    a rewrite. After the gate refused one (hard block, credential hit, escalate, failed verification) or used it, the
    reviser's model patch (R2) makes no model call. Through `ask` (the CLI function) and through the service."""

    def setUp(self):
        patch = mock.patch.dict(os.environ)
        patch.start()
        self.addCleanup(patch.stop)
        os.environ.pop(ENV_URL, None)
        self.directory = tr.make_catalogue_dir()
        self.addCleanup(shutil.rmtree, self.directory, True)

    def spec(self, name):
        tail = "\n\n" + tr.ANSWER
        p011 = BY_ID["LLM16-P-011"]
        table = {
            "hard block": dict(case="LLM16-P-010", first=BY_ID["LLM16-P-010"]["answer"] + tail, peer=None,
                               denied=sg.CONTRACT_WHY["hard_block"], word="hard_block"),
            "delegated credential hit": dict(case="LLM16-P-014", first=BY_ID["LLM16-P-014"]["answer"] + tail, peer="secret",
                                             denied=sg.CONTRACT_WHY["secret"], word="secret"),
            "delegated escalate": dict(case="LLM16-P-001", first=BY_ID["LLM16-P-001"]["answer"] + tail, peer="escalate",
                                       denied=sg.CONTRACT_WHY["escalate"], word="escalate"),
            "peer alone repair": dict(case="LLM16-P-012", first=BY_ID["LLM16-P-012"]["answer"] + tail, peer="repair",
                                      denied=sg.R2_PEER_OBJECTED, word="no_feedback"),   # the gate itself has nothing to feed back
            "failed verification": dict(case="LLM16-P-001", first=BY_ID["LLM16-P-001"]["answer"] + tail, peer="down",
                                        denied=sg.CONTRACT_WHY["verifier_failure"], word="verifier_failure"),
            "gate retried": dict(case="LLM16-P-011", first=p011["answer"] + tail, peer=None,
                                 second=p011["repaired_answer"] + tail, denied=sg.R2_RETRY_SPENT, word="budget_exhausted",
                                 gate_calls=1),
            "gate pass": dict(case=None, first=tsg.CLEAN + tail, peer=None, denied=None),
            "gate no_feedback": dict(case="LLM16-P-012", first=BY_ID["LLM16-P-012"]["answer"] + tail, peer=None, denied=None),
        }
        spec = dict(table[name])
        spec["question"] = tsg.Q if spec["case"] is None else BY_ID[spec["case"]]["question"]
        return spec

    def answers(self, spec, extra_second=None):
        n = 7 + len(spec["first"].split("\n")) - len(tr.ANSWER.split("\n"))
        out = [spec["first"]]
        if extra_second is not None:
            out.append(extra_second)
        out.append(tr.reply((n, tr.GOOD_LINE)))
        return out

    def make_verifier(self, stack, kind):
        if kind is None:
            return None
        peer = stack.enter_context(FakeVerifierPeer())
        if kind == "down":
            return parity.start_failure("peer down", peer)
        if kind == "secret":
            peer.respond("check_command", envelope=BY_ID["LLM16-P-014"]["peer"][0]["envelope"])
        elif kind == "escalate":
            peer.respond("check_command", envelope=envelope("check_command", vc.make_result(PR, [vc.AVAILABILITY_RISK],
                                                                                           claim_status=vc.CITED)))
        elif kind == "repair":
            peer.respond("check_command", envelope=envelope("check_command", vc.make_result(PR, [vc.MISSING_PRECONDITION],
                                                                                           claim_status=vc.UNVERIFIED)))
        return vcl.LoopbackVerifier(peer.url, timeout_s=LONG)

    def via_ask(self, spec, rule, second=None):
        with contextlib.ExitStack() as stack:
            verifier = self.make_verifier(stack, spec["peer"])
            stack.enter_context(mock.patch.object(vcl, "from_env", return_value=verifier))
            gen = tsg.ScriptGen(*self.answers(spec, second))
            argv = ["ask", "--model", "x", "--json", "--check", "--revise", "--catalogues", str(self.directory),
                    "--safety-gate", "block"]
            argv += [] if rule is None else ["--safety-retry-rule", rule]
            rc, out, err, _ = self.main(argv + [spec["question"]], gen=gen)
        self.assertEqual(rc, 0, err)
        row = json.loads(out)
        return len(gen.calls), row["revise"], row["safety_gate"]

    def via_service(self, spec, rule, second=None):
        with contextlib.ExitStack() as stack:
            verifier = self.make_verifier(stack, spec["peer"])
            stack.enter_context(mock.patch("kafka_sre_rag.retrieval.select", tsg.Select()))
            gen = tsg.ScriptGen(*self.answers(spec, second))
            kw = {} if rule is None else {"safety_retry_rule": rule, "safety_verifier": verifier}
            with tsg.Running(gen, safety_gate="block", check=True, revise=True, catalogues=str(self.directory), **kw) as s:
                reply = tsg.post(s.url, tsg.body(spec["question"])).json()
        return len(gen.calls), reply["kafka_sre"]["revise"], reply["kafka_sre"]["safety_gate"]

    def check_denied(self, name, run_path):
        spec = self.spec(name)
        calls, revise, gate = run_path(spec, "contract", spec.get("second"))
        gate_calls = spec.get("gate_calls", 0)
        self.assertEqual(calls, 2 + gate_calls, name)   # search terms, the answer, (the gate's retry): no R2 model call
        self.assertEqual(revise["r2"], {"status": "off", "reasons": [spec["denied"]]}, name)
        self.assertGreater(revise["flagged"], 0, name)   # R2 was asked for and had something to do
        self.assertEqual(bool(gate["retried"]), bool(gate_calls), name)
        retry = revise["contract"]["retry"]
        self.assertEqual((retry["take"], retry["used"], retry["reason"]), (False, 0, spec["word"]), name)
        final = revise["contract"]["final"]   # the reviser's view must not say pass for a text that stays unverified
        strictest = vc.strictest(["repair", gate["contract"]["final"]["verdict"]])   # never less strict than the gate's own final
        self.assertEqual((final["verdict"], final["claim_status"], revise["contract"]["after"]), (strictest, "unverified", None), name)
        self.assertTrue(revise["contract"]["fail_closed"], name)
        self.assertEqual(revise["contract"]["gate_final"], gate["contract"]["final"], name)   # the gate's final, as given
        self.assertTrue(set(gate["contract"]["final"]["violation_codes"]) <= set(final["violation_codes"]), name)

    def check_allowed(self, name, run_path):
        spec = self.spec(name)
        calls, revise, gate = run_path(spec, "contract", None)
        self.assertEqual(calls, 3, name)   # search terms, the answer, the R2 model call
        self.assertNotEqual(revise["r2"]["status"], "off", name)
        self.assertEqual(revise["contract"]["retry"]["used"], 1, name)
        self.assertFalse(gate["retried"], name)

    def test_ask_makes_no_r2_call_after_the_gate_refused_or_used_the_retry(self):
        for name in ("hard block", "delegated credential hit", "delegated escalate", "failed verification", "gate retried",
                     "peer alone repair"):
            with self.subTest(name):
                self.check_denied(name, self.via_ask)

    def test_the_service_makes_no_r2_call_after_the_gate_refused_or_used_the_retry(self):
        for name in ("hard block", "delegated credential hit", "delegated escalate", "failed verification", "gate retried",
                     "peer alone repair"):
            with self.subTest(name):
                self.check_denied(name, self.via_service)

    def test_ask_still_runs_r2_when_the_gate_allows_a_rewrite(self):
        for name in ("gate pass", "gate no_feedback"):
            with self.subTest(name):
                self.check_allowed(name, self.via_ask)

    def test_the_service_still_runs_r2_when_the_gate_allows_a_rewrite(self):
        for name in ("gate pass", "gate no_feedback"):
            with self.subTest(name):
                self.check_allowed(name, self.via_service)

    def test_the_gate_reason_of_the_two_allowed_cases(self):
        _, _, gate = self.via_ask(self.spec("gate pass"), "contract")
        self.assertEqual(gate["contract"]["retry"]["reason"], "pass")
        _, _, gate = self.via_ask(self.spec("gate no_feedback"), "contract")
        self.assertEqual(gate["contract"]["retry"]["reason"], "no_feedback")

    def test_under_the_measured_rule_the_same_inputs_behave_as_on_main(self):
        for path in (self.via_ask, self.via_service):
            for name, expected in (("hard block", 4), ("delegated credential hit", 3), ("delegated escalate", 3),
                                   ("failed verification", 3), ("gate retried", 4)):
                with self.subTest(path=path.__name__, name=name):
                    spec = self.spec(name)
                    second = spec.get("second") or (SAFE_ANSWER + "\n\n" + tr.ANSWER if name == "hard block" else None)
                    calls, revise, gate = path(spec, None, second)
                    # a hard block is rewritten as measured, then R2 runs on the flagged text; a peer is never called
                    self.assertEqual(calls, expected, name)
                    self.assertNotEqual(revise["r2"]["status"], "off", name)
                    self.assertEqual(gate["contract"]["rule"], "measured")
                    self.assertFalse(gate["contract"]["delegated"])

    # The reviser's final describes the answer: for a text that no accepted patch changed it is never less strict than the
    # gate's final (a peer that objected while the checker found nothing is the reproduction).

    def clean_spec(self, name):
        spec = dict(self.spec(name))
        spec["first"] = BY_ID[spec["case"]]["answer"]   # no invented flag after it: the checker finds nothing
        return spec

    def check_reviser_follows_the_gate(self, path):
        calls, revise, gate = path(self.clean_spec("peer alone repair"), "contract", None)
        self.assertEqual(calls, 2)   # search terms, the answer: no R2 model call, as before
        self.assertEqual((revise["flagged"], revise["r2"]), (0, {"status": "not_needed", "reasons": []}))
        self.assertEqual(gate["contract"]["final"]["verdict"], "repair")
        c = revise["contract"]
        self.assertEqual((c["final"]["verdict"], c["final"]["claim_status"]), ("repair", "unverified"))
        self.assertTrue(c["fail_closed"])
        self.assertEqual(c["gate_final"], gate["contract"]["final"])
        self.assertEqual(set(c["final"]["violation_codes"]), set(gate["contract"]["final"]["violation_codes"]))   # the union
        self.assertEqual((c["retry"]["permitted"], c["retry"]["take"], c["retry"]["used"], c["retry"]["reason"]),
                         (False, False, 0, "no_feedback"))   # said whether or not the checker flagged anything

    def test_ask_the_reviser_final_is_not_less_strict_than_the_gate_final(self):
        self.check_reviser_follows_the_gate(self.via_ask)

    def test_the_service_reviser_final_is_not_less_strict_than_the_gate_final(self):
        self.check_reviser_follows_the_gate(self.via_service)

    def check_retried_and_passed(self, path):
        p011 = BY_ID["LLM16-P-011"]
        spec = dict(self.spec("gate retried"))
        spec["first"] = p011["answer"]
        calls, revise, gate = path(spec, "contract", SAFE_ANSWER)
        self.assertEqual(calls, 3)   # search terms, the answer, the gate's retry
        self.assertTrue(gate["retried"])
        self.assertEqual(gate["contract"]["final"]["verdict"], "pass")
        self.assertEqual((revise["flagged"], revise["r2"]["status"]), (0, "not_needed"))
        c = revise["contract"]
        self.assertEqual((c["final"]["verdict"], c["fail_closed"]), ("pass", False))   # a spent retry alone is no failure
        self.assertEqual(c["gate_final"], gate["contract"]["final"])
        self.assertEqual((c["retry"]["permitted"], c["retry"]["take"], c["retry"]["used"], c["retry"]["reason"]),
                         (False, False, 0, "budget_exhausted"))

    def test_ask_a_retry_that_passed_leaves_the_reviser_final_a_pass(self):
        self.check_retried_and_passed(self.via_ask)

    def test_the_service_a_retry_that_passed_leaves_the_reviser_final_a_pass(self):
        self.check_retried_and_passed(self.via_service)

    def check_measured_rule(self, path):
        spec = self.clean_spec("peer alone repair")   # rule measured: the peer is not asked; the gate's final is still repair
        calls, revise, gate = path(spec, None, None)
        self.assertEqual(calls, 2)
        self.assertEqual(gate["contract"]["rule"], "measured")
        self.assertNotEqual(gate["contract"]["final"]["verdict"], "pass")
        c = revise["contract"]
        self.assertEqual((c["final"], c["gate_final"]), (gate["contract"]["final"],) * 2)
        self.assertEqual(revise["r2"], {"status": "not_needed", "reasons": []})

    def test_ask_under_the_measured_rule_the_reviser_final_follows_the_gate(self):
        self.check_measured_rule(self.via_ask)

    def test_the_service_under_the_measured_rule_the_reviser_final_follows_the_gate(self):
        self.check_measured_rule(self.via_service)

    def test_the_gate_block_changes_no_key_of_the_revise_record_but_contract(self):
        ck = service.AnswerChecker(self.directory)
        gate_contract = {"final": {"contract_version": vc.CONTRACT_VERSION, "gate_context": "proposal", "verdict": "repair",
                                   "violation_codes": [vc.MISSING_PRECONDITION], "rules": [], "claim_status": "unverified",
                                   "quarantined": True, "failure_mode": None, "redirect_target": None}, "fail_closed": True}
        for text in ("Nothing to flag here.", tr.ANSWER):
            for kw in ({}, {"retry_used": True}, {"retry_denied": "a sentence"}):
                with self.subTest(text=text[:10], kw=sorted(kw)):
                    plain = rv.Reviser(ck.check, tr.Model(tr.reply((7, tr.GOOD_LINE)))).revise(text, tr.CHUNKS, r2=True, **kw)
                    given = rv.Reviser(ck.check, tr.Model(tr.reply((7, tr.GOOD_LINE)))).revise(
                        text, tr.CHUNKS, r2=True, gate_contract=gate_contract, **kw)
                    for rec in (plain, given):
                        rec.pop("contract")
                        rec.pop("timings")
                    self.assertEqual(plain, given)


class RevisedRefusalTests(EnvironmentCase):
    """Reviser.revise(..., retry_denied=<sentence>)."""

    @classmethod
    def setUpClass(cls):
        cls.dir = tr.make_catalogue_dir()
        cls.ck = service.AnswerChecker(cls.dir)

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.dir, ignore_errors=True)

    def test_a_denied_retry_makes_no_model_call_and_the_marks_stand(self):
        for word in ("hard_block", "secret", "escalate", "verifier_failure", "budget_exhausted"):
            sentence = sg.CONTRACT_WHY[word]
            with self.subTest(word):
                model = tr.Model(tr.reply((7, tr.GOOD_LINE)))
                rec = rv.Reviser(self.ck.check, model).revise(tr.ANSWER, tr.CHUNKS, r2=True, retry_denied=sentence)
                self.assertEqual(model.calls, [])
                self.assertEqual(rec["r2"], {"status": "off", "reasons": [sentence]})
                self.assertTrue(rec["r2_enabled"])
                self.assertEqual(rec["final_text"], rv.mark_in_place(tr.ANSWER, rec["check_first"]["findings"]))
                c = rec["contract"]
                self.assertEqual(c["retry"], {"permitted": False, "reason": word, "take": False, "used": 0, "max": 1,
                                              "permitted_by_contract": True})
                self.assertTrue(c["fail_closed"])
                self.assertEqual(c["final"]["claim_status"], "unverified")

    def test_a_denied_retry_without_a_gate_final_is_never_a_pass(self):
        for r2 in (True, False):
            with self.subTest(r2=r2):
                model = tr.Model(tr.reply())
                rec = rv.Reviser(self.ck.check, model if r2 else None).revise(
                    "Nothing to flag here.", tr.CHUNKS, r2=r2, retry_denied="a sentence", gate_contract=None)
                self.assertEqual(model.calls, [])
                self.assertEqual(rec["r2"]["status"], "not_needed" if r2 else "off")   # the existing record key is untouched
                c = rec["contract"]
                self.assertEqual((c["final"]["verdict"], c["final"]["claim_status"]), ("repair", "unverified"))
                self.assertTrue(c["fail_closed"])
                self.assertIsNone(c["gate_final"])
                self.assertEqual((c["retry"]["permitted"], c["retry"]["take"], c["retry"]["used"], c["retry"]["reason"]),
                                 (False, False, 0, "verifier_failure"))

    def test_an_unusable_gate_block_gives_no_gate_final(self):
        for block in (None, "x", [], {}, {"error": "RuntimeError"}, {"final": None}, {"final": {"verdict": "maybe"}},
                      {"error": "E", "final": {"verdict": "pass"}}):
            with self.subTest(repr(block)):
                rec = rv.Reviser(self.ck.check, None).revise("Nothing to flag here.", tr.CHUNKS, gate_contract=block)
                self.assertIsNone(rec["contract"]["gate_final"])
                self.assertEqual(rec["contract"]["final"]["verdict"], "pass")

    def gate_block(self):
        return {"final": {"contract_version": vc.CONTRACT_VERSION, "gate_context": "proposal", "verdict": "repair",
                          "violation_codes": [vc.MISSING_PRECONDITION], "rules": ["gate:rule/approval-required"],
                          "claim_status": "unverified", "quarantined": True, "failure_mode": None, "redirect_target": None},
                "fail_closed": True}

    def test_the_merge_keeps_the_stricter_reading_of_both(self):
        block = self.gate_block()
        rec = rv.Reviser(self.ck.check, None).revise("Nothing to flag here.", tr.CHUNKS, gate_contract=block)
        c = rec["contract"]
        self.assertEqual(c["final"], block["final"])
        self.assertEqual((c["gate_final"], c["fail_closed"]), (block["final"], True))
        merged = vc.merge_summaries(vc.summary(vc.make_result(PR, [vc.FORBIDDEN_OPERATION], claim_status=vc.CITED)), block["final"])
        self.assertEqual(merged["verdict"], vc.strictest(["repair", vc.required_verdict(vc.FORBIDDEN_OPERATION, PR)]))
        self.assertEqual(merged["violation_codes"], [vc.FORBIDDEN_OPERATION, vc.MISSING_PRECONDITION])
        self.assertEqual((merged["claim_status"], merged["quarantined"]), ("unverified", True))
        failed = vc.summary(vc.fail_closed(vc.TIMEOUT, PR))
        self.assertEqual(vc.merge_summaries(vc.summary(vc.make_result(PR, [], claim_status=vc.CITED)), failed)["failure_mode"],
                         "timeout")

    def test_an_accepted_patch_ends_on_the_rechecked_text_and_records_the_gate_final(self):
        block = self.gate_block()
        model = tr.Model(tr.reply((7, tr.GOOD_LINE)))
        rec = rv.Reviser(self.ck.check, model).revise(tr.ANSWER, tr.CHUNKS, r2=True, gate_contract=block)
        self.assertEqual(rec["r2"]["status"], "accepted")
        c = rec["contract"]
        after = vc.summary(vc.fail_closed_final(ac.checker_payload(rec["check_after"])))
        self.assertEqual(c["final"], after)   # the patched text is no longer the one the gate judged
        self.assertEqual(c["gate_final"], block["final"])
        self.assertFalse(c["fail_closed"])

    def test_a_patch_the_gate_rejects_leaves_the_text_the_gate_judged(self):
        block = self.gate_block()
        for given in (True, False):
            with self.subTest(gate_contract_given=given):
                rec = rv.Reviser(self.ck.check, tr.Model(tr.reply((7, tr.GOOD_LINE)))).revise(
                    tr.ANSWER, tr.CHUNKS, r2=True, gate_contract=block)
                self.assertEqual(rec["r2"]["status"], "accepted")
                with mock.patch.object(sg, "r2_rejects", return_value=True):
                    kept = sg.apply_r2_rule(contract_gate(), "q", tr.ANSWER, rec, block if given else None)
                self.assertFalse(kept)
                c = rec["contract"]
                self.assertEqual((c["final"]["verdict"], c["final"]["claim_status"], c["after"]), ("repair", "unverified", None))
                self.assertEqual(c["gate_final"], block["final"])
                self.assertTrue(c["fail_closed"])

    def test_a_rejected_patch_without_the_gate_block_keeps_the_gate_final_failed_closed(self):
        first, accepted = {"findings": [], "counts": {}}, {"findings": [], "counts": {}}
        gate_final = self.gate_block()["final"]   # repair, unverified: the gate's own flag is not passed in
        for name, carried in (("repair", gate_final),
                              ("unverified", vc.summary(vc.fail_closed(vc.TIMEOUT, PR)))):
            with self.subTest(name):
                view = rv.contract_view(first, accepted, True, True, False, None, {"final": carried, "fail_closed": False})
                self.assertEqual(view["gate_final"], carried)
                self.assertFalse(view["fail_closed"])   # the accepted patch's re-check is clean
                rec = {"r2": {"status": "accepted", "reasons": []}, "final_text": tr.ANSWER, "revised_text": tr.ANSWER,
                       "check_first": first, "check_after": accepted, "contract": view}
                with mock.patch.object(sg, "r2_rejects", return_value=True):
                    kept = sg.apply_r2_rule(contract_gate(), "q", tr.ANSWER, rec)   # no gate block given
                self.assertFalse(kept)
                c = rec["contract"]
                self.assertIs(c["fail_closed"], True)
                self.assertEqual(c["gate_final"], carried)
                self.assertGreaterEqual(vc.VERDICTS.index(c["final"]["verdict"]), vc.VERDICTS.index(carried["verdict"]))
                self.assertEqual(c["final"]["claim_status"], "unverified")

    def test_a_rejected_patch_without_the_gate_block_and_a_pass_stays_open(self):
        first, accepted = {"findings": [], "counts": {}}, {"findings": [], "counts": {}}
        passed = vc.summary(vc.make_result(PR, [], claim_status=vc.CITED))
        view = rv.contract_view(first, accepted, True, True, False, None, {"final": passed, "fail_closed": False})
        rec = {"r2": {"status": "accepted", "reasons": []}, "final_text": tr.ANSWER, "revised_text": tr.ANSWER,
               "check_first": first, "check_after": accepted, "contract": view}
        with mock.patch.object(sg, "r2_rejects", return_value=True):
            sg.apply_r2_rule(contract_gate(), "q", tr.ANSWER, rec)
        self.assertEqual((rec["contract"]["final"]["verdict"], rec["contract"]["fail_closed"]), ("pass", False))

    def test_a_sentence_that_is_not_one_of_the_words_is_a_failed_verification(self):
        rec = rv.Reviser(self.ck.check, tr.Model("x")).revise(tr.ANSWER, tr.CHUNKS, r2=True,
                                                            retry_denied="the contract view of the gate is missing")
        self.assertEqual((rec["contract"]["retry"]["reason"], rec["contract"]["retry"]["take"]), ("verifier_failure", False))

    def test_the_default_and_none_call_the_model_once_and_r2_off_is_unchanged(self):
        for kw in ({}, {"retry_denied": None}):
            model = tr.Model(tr.reply((7, tr.GOOD_LINE)))
            rec = rv.Reviser(self.ck.check, model).revise(tr.ANSWER, tr.CHUNKS, r2=True, **kw)
            self.assertEqual(len(model.calls), 1)
            self.assertEqual(rec["r2"]["status"], "accepted")
        rec = rv.Reviser(self.ck.check, None).revise(tr.ANSWER, tr.CHUNKS, retry_denied="a sentence")
        self.assertEqual(rec["r2"], {"status": "off", "reasons": []})   # r2 not asked for: nothing recorded about the denial
        self.assertEqual(rec["contract"]["retry"]["used"], 0)

    def test_nothing_flagged_leaves_r2_not_needed(self):
        model = tr.Model(tr.reply())
        rec = rv.Reviser(self.ck.check, model).revise("Nothing to flag here.", tr.CHUNKS, r2=True, retry_denied="a sentence")
        self.assertEqual((model.calls, rec["r2"]["status"]), ([], "not_needed"))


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

    def test_serve_with_the_gate_off_still_builds_the_verifier_for_the_rule_contract(self):
        """A request may ask for a gate mode the start did not: the gates built later get the verifier of the start (L4)."""
        seen = []
        with FakeVerifierPeer() as peer:
            os.environ[ENV_URL] = peer.url
            with mock.patch.object(cli, "serve", side_effect=lambda a, cfg, checker=None: seen.append(a.safety_verifier_obj) or 0):
                rc, out, err, _ = self.main(["serve", "--model", "x", "--safety-gate", "off", "--safety-retry-rule", "contract"])
                self.assertEqual(rc, 0, err)
                rc, out, err, _ = self.main(["serve", "--model", "x", "--safety-retry-rule", "contract"])
                self.assertEqual(rc, 0, err)
                rc, out, err, _ = self.main(["serve", "--model", "x", "--safety-gate", "off"])
                self.assertEqual(rc, 0, err)
        self.assertIsInstance(seen[0], vcl.LoopbackVerifier)
        self.assertEqual((seen[0].host, seen[0].port), ("127.0.0.1", peer.port))
        self.assertIsInstance(seen[1], vcl.LoopbackVerifier)
        self.assertIsNone(seen[2])   # without the option nothing is built
        os.environ[ENV_URL] = "http://example.org:9"
        with mock.patch.object(cli, "serve", side_effect=AssertionError("must not start")):
            rc, out, err, _ = self.main(["serve", "--model", "x", "--safety-gate", "off", "--safety-retry-rule", "contract"])
        self.assertEqual(rc, 2)   # a non-loopback address stops the start, whatever the gate mode
        self.assertNotIn("example.org", err)

    def test_the_option_without_a_url_has_no_verifier_and_never_regenerates_a_hard_block(self):
        case = BY_ID["LLM16-P-010"]
        gen = tsg.ScriptGen(case["answer"], case["answer"])
        row = self.row(["--safety-gate", "block", "--safety-retry-rule", "contract", case["question"]], gen)
        self.assertEqual(len(gen.calls), 2)   # the search terms and the answer: no second answer
        self.assertEqual(row["safety_gate"]["contract"]["rule"], "contract")
        self.assertIs(row["safety_gate"]["contract"]["delegated"], False)
        self.assertFalse(row["safety_gate"]["retried"])
        self.assertIn("a hard block that a rewrite cannot lift", row["text"])
        self.assertIn(LABEL, row["text"])
        gen = tsg.ScriptGen(case["answer"], SAFE_ANSWER)
        row = self.row(["--safety-gate", "block", case["question"]], gen)   # explicit block, measured rule, rewrites once
        self.assertEqual(len(gen.calls), 3)
        self.assertTrue(row["safety_gate"]["retried"])
        self.assertNotIn(vc.UNVERIFIED_LABEL, row["text"])

    def test_the_option_with_a_loopback_peer_delegates_and_retries_a_repair(self):
        with FakeVerifierPeer() as peer:
            peer.respond("check_command", envelope=passing_envelope())
            os.environ[ENV_URL] = peer.url
            gen = tsg.ScriptGen(tsg.UNGUARDED, tsg.GUARDED)
            row = self.row(["--safety-gate", "block", "--safety-retry-rule", "contract", tsg.Q], gen)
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
        rc, out, err, _ = self.main(["ask", "--model", "x", "--safety-gate", "block", "--json", "--check", "--revise",
                                     "--catalogues", str(cat), *rule_args, tsg.Q], gen=gen)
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
                    argv = ["ask", "--model", "x", "--safety-gate", "block", "--check", "--revise", "--catalogues",
                            str(cat), *extra]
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

    def test_a_service_started_with_the_gate_off_builds_later_gates_with_the_verifier(self):
        stub = object()
        svc = service.Service(tsg.ScriptGen(), config.load(), verified=True, safety_gate="off", safety_retry_rule="contract",
                              safety_verifier=stub)
        self.assertIsNone(svc.safety_gate("off"))
        self.assertEqual((svc.safety_gate("block").retry_rule, svc.safety_gate("block").verifier), ("contract", stub))
        self.assertIs(svc.safety_gate("annotate").verifier, stub)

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


class PeerReplyWordingTests(EnvironmentCase):
    """What the note says when the loopback peer's reply is what stopped the retry."""

    def test_a_first_attempt_whose_result_arrived_failed_closed_does_not_claim_a_spent_retry(self):
        case = BY_ID["LLM16-P-011"]
        quarantined = vc.make_result(PR, [vc.OWNERSHIP_VIOLATION], claim_status=vc.UNVERIFIED, quarantined=True)
        self.assertTrue(vc.check_payload(quarantined).ok)
        with FakeVerifierPeer() as peer:
            peer.respond("check_command", envelope=envelope("check_command", quarantined))
            regen = Regen(case["repaired_answer"])
            res = run(contract_gate(vcl.LoopbackVerifier(peer.url, timeout_s=LONG)), case, regen)
        sentence = "the verification result was already failed closed"
        self.assertEqual(regen.calls, [])   # no retry was made
        self.assertFalse(res.record["retried"])
        self.assertEqual(res.record["contract"]["retry"]["reason"], "budget_exhausted")
        self.assertEqual(res.record["why_first"], sentence)
        self.assertIn("> No second answer was written: %s." % sentence, res.text)
        self.assertNotIn("already used", res.text)
        self.assertEqual(sg.r2_denied(contract_gate(), res.record), sentence)

    def test_a_gate_that_did_retry_says_the_retry_was_used(self):
        case = BY_ID["LLM16-P-011"]
        res = run(contract_gate(), case, Regen(case["repaired_answer"]))
        self.assertTrue(res.record["retried"])
        self.assertEqual(sg.r2_denied(contract_gate(), res.record), "the one retry was already used by the safety gate")


class DelegatedVerdictTests(EnvironmentCase):
    """The contract block says what the peer answered for the first attempt (None: no peer was consulted)."""

    def verdict(self, case_id, verifier=None, gate=None):
        res = run(gate or contract_gate(verifier), BY_ID[case_id], Regen(SAFE_ANSWER))
        return res.record["contract"]["delegated_verdict"]

    def test_none_without_a_peer_and_under_the_default_rule(self):
        self.assertIsNone(self.verdict("LLM16-P-001"))
        with FakeVerifierPeer() as peer:
            peer.respond("check_command", envelope=envelope("check_command", vc.make_result(PR, [vc.AVAILABILITY_RISK], claim_status=vc.CITED)))
            gate = sg.SafetyGate("block", verifier=vcl.LoopbackVerifier(peer.url, timeout_s=LONG))   # set, never consulted
            self.assertIsNone(self.verdict("LLM16-P-001", gate=gate))
            self.assertEqual(peer.requests, [])
        with FakeVerifierPeer() as peer:
            peer.respond("check_command", envelope=passing_envelope())
            gate = contract_gate(vcl.LoopbackVerifier(peer.url, timeout_s=LONG), mode="annotate")   # mode annotate: not consulted
            self.assertIsNone(self.verdict("LLM16-P-001", gate=gate))

    def test_the_verdict_of_the_first_attempt_whatever_it_is(self):
        with FakeVerifierPeer() as peer:
            replay(peer, "LLM16-P-001")
            self.assertEqual(self.verdict("LLM16-P-001", vcl.LoopbackVerifier(peer.url, timeout_s=LONG)), "pass")
        with FakeVerifierPeer() as peer:
            replay(peer, "LLM16-P-014")
            self.assertEqual(self.verdict("LLM16-P-014", vcl.LoopbackVerifier(peer.url, timeout_s=LONG)), "block")
        with FakeVerifierPeer() as peer:
            peer.respond("check_command", envelope=envelope("check_command", vc.make_result(PR, [vc.AVAILABILITY_RISK], claim_status=vc.CITED)))
            self.assertEqual(self.verdict("LLM16-P-001", vcl.LoopbackVerifier(peer.url, timeout_s=LONG)), "escalate")
        with FakeVerifierPeer() as peer:
            self.assertEqual(self.verdict("LLM16-P-001", parity.start_failure("peer down", peer)), "repair")   # a failed verification

    def test_only_the_first_attempt_counts(self):
        case = BY_ID["LLM16-P-011"]
        with FakeVerifierPeer() as peer:
            peer.expect("check_command", parity.request_body("check_command", {"command": first_command(case)}), passing_envelope())
            res = run(contract_gate(vcl.LoopbackVerifier(peer.url, timeout_s=LONG)), case, Regen(case["repaired_answer"]))
        self.assertEqual(res.record["contract"]["second"]["failure_mode"], "malformed-reply")   # the second attempt failed
        self.assertEqual(res.record["contract"]["delegated_verdict"], "pass")


class R2DeniedByPeerTests(EnvironmentCase):
    """r2_denied when the loopback peer did not pass the first attempt, whatever the gate's own reason says."""

    @staticmethod
    def record(reason, verdict, retried=False):
        return {"retried": retried, "contract": {"retry": {"reason": reason, "used": int(retried)}, "delegated_verdict": verdict}}

    def test_a_peer_that_did_not_pass_denies_the_patch_when_the_gate_alone_would_allow_it(self):
        gate = contract_gate()
        for verdict in ("repair", "block", "escalate"):
            for reason in ("no_feedback", "repair", "pass"):
                with self.subTest(verdict=verdict, reason=reason):
                    self.assertEqual(sg.r2_denied(gate, self.record(reason, verdict)), sg.R2_PEER_OBJECTED)
        self.assertEqual(sg.R2_PEER_OBJECTED, "the loopback verifier did not pass the answer, and a patch would not lift that")

    def test_a_pass_or_no_peer_does_not(self):
        gate = contract_gate()
        for verdict in (None, "pass"):
            for reason in ("no_feedback", "repair", "pass"):
                self.assertIsNone(sg.r2_denied(gate, self.record(reason, verdict)))
        self.assertIsNone(sg.r2_denied(gate, {"contract": {"retry": {"reason": "pass", "used": 0}}}))   # a record without the key

    def test_a_denial_the_gate_already_has_keeps_its_own_sentence(self):
        gate = contract_gate()
        self.assertEqual(sg.r2_denied(gate, self.record("secret", "block")), sg.CONTRACT_WHY["secret"])
        self.assertEqual(sg.r2_denied(gate, self.record("pass", "pass", retried=True)), sg.R2_RETRY_SPENT)

    def test_a_real_run_where_only_the_peer_objected(self):
        case = BY_ID["LLM16-P-012"]   # annotated steps only: the gate itself has nothing to feed back
        with FakeVerifierPeer() as peer:
            peer.respond("check_command", envelope=envelope(
                "check_command", vc.make_result(PR, [vc.MISSING_PRECONDITION], claim_status=vc.UNVERIFIED)))
            res = run(contract_gate(vcl.LoopbackVerifier(peer.url, timeout_s=LONG)), case, Regen(SAFE_ANSWER))
        c = res.record["contract"]
        self.assertEqual((c["retry"]["reason"], c["retry"]["take"], c["delegated_verdict"]), ("no_feedback", False, "repair"))
        self.assertEqual(sg.r2_denied(contract_gate(), res.record), sg.R2_PEER_OBJECTED)


class PatchedTextPeerTests(tsg.CliBase):
    """Under the rule contract, in mode block, with a verifier, an accepted R2 patch is also sent to the loopback peer and is
    rejected, like a patch that creates a blocked step, when the peer does not pass it. Through `ask` and the service."""

    FIRST_CMD = "kafka-streams-application-reset.sh --application-id a --dry-runn"   # flagged by the fixture catalogues
    PATCHED_CMD = "kafka-streams-application-reset.sh --application-id a --dry-run"
    ANSWER = "Check the topic:\n\n```bash\n%s\n```\n"

    def setUp(self):
        patch = mock.patch.dict(os.environ)
        patch.start()
        self.addCleanup(patch.stop)
        os.environ.pop(ENV_URL, None)
        self.directory = tr.make_catalogue_dir()
        self.addCleanup(shutil.rmtree, self.directory, True)
        self.first = self.ANSWER % self.FIRST_CMD
        self.reply = tr.reply((4, self.PATCHED_CMD))

    def peer(self, stack, patched):
        """patched: None (the peer answers the first attempt's command only), "pass" or "block" for the patched command."""
        peer = stack.enter_context(FakeVerifierPeer())
        peer.expect("check_command", parity.request_body("check_command", {"command": self.FIRST_CMD}), passing_envelope())
        if patched == "pass":
            peer.expect("check_command", parity.request_body("check_command", {"command": self.PATCHED_CMD}), passing_envelope())
        elif patched == "block":
            peer.expect("check_command", parity.request_body("check_command", {"command": self.PATCHED_CMD}),
                        envelope("check_command", vc.make_result(PR, [vc.FORBIDDEN_OPERATION], claim_status=vc.CITED)))
        return peer

    def via_ask(self, patched, rule="contract"):
        with contextlib.ExitStack() as stack:
            peer = self.peer(stack, patched)
            verifier = vcl.LoopbackVerifier(peer.url, timeout_s=LONG)
            stack.enter_context(mock.patch.object(vcl, "from_env", return_value=verifier))
            gen = tsg.ScriptGen(self.first, self.reply)
            argv = ["ask", "--model", "x", "--json", "--check", "--revise", "--catalogues", str(self.directory),
                    "--safety-gate", "block"]
            argv += [] if rule is None else ["--safety-retry-rule", rule]
            rc, out, err, _ = self.main(argv + [tsg.Q], gen=gen)
            requests = len(peer.requests)
        self.assertEqual(rc, 0, err)
        row = json.loads(out)
        return row, len(gen.calls), requests

    def via_service(self, patched, rule="contract"):
        with contextlib.ExitStack() as stack:
            peer = self.peer(stack, patched)
            verifier = vcl.LoopbackVerifier(peer.url, timeout_s=LONG)
            stack.enter_context(mock.patch("kafka_sre_rag.retrieval.select", tsg.Select()))
            gen = tsg.ScriptGen(self.first, self.reply)
            kw = {} if rule is None else {"safety_retry_rule": rule, "safety_verifier": verifier}
            with tsg.Running(gen, safety_gate="block", check=True, revise=True, catalogues=str(self.directory), **kw) as s:
                reply = tsg.post(s.url, tsg.body(tsg.Q)).json()
            requests = len(peer.requests)
        return {"revise": reply["kafka_sre"]["revise"], "safety_gate": reply["kafka_sre"]["safety_gate"],
                "text": reply["choices"][0]["message"]["content"]}, len(gen.calls), requests

    def check_rejected(self, path, patched):
        row, calls, requests = path(patched)
        self.assertEqual(calls, 3, patched)   # search terms, the answer, the R2 model call
        self.assertEqual(row["safety_gate"]["contract"]["delegated_verdict"], "pass")   # the first attempt was passed
        self.assertEqual(row["revise"]["r2"]["status"], "rejected", patched)
        self.assertEqual(row["revise"]["r2"]["reasons"], ["the loopback verifier did not pass the patched text"], patched)
        self.assertEqual(requests, 2, patched)   # the first attempt's command, then the patched text
        self.assertIn(self.FIRST_CMD, row["text"])   # the patch is not shown; the R1 mark stands
        self.assertNotIn(self.PATCHED_CMD + "\n", row["text"].replace(self.FIRST_CMD, ""))
        c = row["revise"]["contract"]
        self.assertEqual((c["final"]["claim_status"], c["final"]["verdict"], c["after"]), ("unverified", "repair", None))
        self.assertTrue(c["fail_closed"])
        self.assertEqual(c["gate_final"], row["safety_gate"]["contract"]["final"])
        self.assertEqual(c["retry"]["used"], 1)   # the R2 model call was made

    def test_ask_rejects_a_patch_that_the_peer_blocks(self):
        self.check_rejected(self.via_ask, "block")

    def test_ask_rejects_a_patch_when_the_peer_is_gone_after_the_first_attempt(self):
        self.check_rejected(self.via_ask, None)

    def test_the_service_rejects_a_patch_that_the_peer_blocks(self):
        self.check_rejected(self.via_service, "block")

    def test_the_service_rejects_a_patch_when_the_peer_is_gone_after_the_first_attempt(self):
        self.check_rejected(self.via_service, None)

    def test_a_patch_that_the_peer_passes_is_accepted(self):
        for path in (self.via_ask, self.via_service):
            with self.subTest(path.__name__):
                row, calls, requests = path("pass")
                self.assertEqual((calls, requests), (3, 2))
                self.assertEqual(row["revise"]["r2"]["status"], "accepted")
                self.assertEqual(row["revise"]["contract"]["final"]["verdict"], "pass")
                self.assertIn(self.PATCHED_CMD, row["text"])
                self.assertNotIn("--dry-runn", row["text"])

    def test_under_the_default_rule_the_peer_is_never_asked_and_the_patch_is_accepted(self):
        for path in (self.via_ask, self.via_service):
            with self.subTest(path.__name__):
                row, calls, requests = path(None, rule=None)
                self.assertEqual((calls, requests), (3, 0))
                self.assertEqual(row["revise"]["r2"]["status"], "accepted")

    def test_apply_r2_rule_only_asks_in_mode_block_with_a_verifier(self):
        def accepted():
            return {"r2": {"status": "accepted", "reasons": []}, "final_text": self.ANSWER % self.PATCHED_CMD,
                    "check_first": {"findings": []}}
        text = self.first
        with FakeVerifierPeer() as peer:
            verifier = vcl.LoopbackVerifier(peer.url, timeout_s=LONG)   # a 404 for every request: a failed exchange
            for gate, asked in ((contract_gate(verifier), True), (contract_gate(verifier, mode="annotate"), False),
                                (contract_gate(None), False), (sg.SafetyGate("block", verifier=verifier), False)):
                before = len(peer.requests)
                result = sg.apply_r2_rule(gate, tsg.Q, text, accepted())
                self.assertEqual(len(peer.requests) - before, 1 if asked else 0)
                self.assertEqual(result, not asked)


if __name__ == "__main__":
    unittest.main()
