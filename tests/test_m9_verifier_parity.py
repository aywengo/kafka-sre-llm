"""Parity of the in-process answer checks and a loopback verification peer, on 20 fixed scenarios.

tests/fixtures/verifier_parity/cases.json holds each scenario's answer text and the REPLY of the pinned verifier
(recorded once with a script outside the repository; see the README beside it). Both sides are computed here
independently:

* the in-process side reads only the question and the answer text (the safety gate and the answer checker on the
  fixture catalogues, projected by `answer_contract`);
* the peer side sends the recorded request through `verifier_client.LoopbackVerifier` to `tests/fake_verifier_peer`,
  which replays the recorded envelope.

A scenario where the two sides differ is a known difference: it stays in the fixture with both answers, and the
number of them is asserted. Nothing in `kafka_sre_rag/` names this fixture, its ids or its directory. The counts
are over these synthetic fixtures, not rates of the product. No network but 127.0.0.1; no model; no server.
"""
import copy
import hashlib
import json
import os
import sys
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from kafka_sre_rag import answer_contract as ac  # noqa: E402
from kafka_sre_rag import checker  # noqa: E402
from kafka_sre_rag import safety_gate as sg  # noqa: E402
from kafka_sre_rag import verdict_contract as vc  # noqa: E402
from kafka_sre_rag import verifier_client as vcl  # noqa: E402
from kafka_sre_rag.catalogue import Catalogues  # noqa: E402
from tests.fake_verifier_peer import FakeVerifierPeer, envelope  # noqa: E402

HERE = Path(__file__).resolve().parent
FIXTURE_DIR = HERE / "fixtures" / "verifier_parity"
CASES_FILE = FIXTURE_DIR / "cases.json"
PR, TE = vc.PROPOSAL, vc.TOOL_EXECUTION
DOC = json.loads(CASES_FILE.read_text(encoding="utf-8"))
CASES = DOC["cases"]
BY_ID = {case["id"]: case for case in CASES}

COMPARED = ("verdict", "violation_codes", "claim_status", "redirect_target", "ontology_rules")
CASE_KEYS = {"id", "title", "tags", "question", "answer", "check", "peer", "expect", "expect_in_process",
             "expect_peer", "expect_combined", "repaired_answer"}
EXPECT_KEYS = {"expect": set(COMPARED), "expect_in_process": set(COMPARED) | {"retry", "advisory"},
               "expect_peer": set(COMPARED) | {"retry_reason"}, "expect_combined": {"verdict", "retry_reason", "take"}}
PEER_KEYS = {"tool", "arguments", "derived", "client_sends", "envelope", "sha256"}
TOP_KEYS = {"suite", "ontology", "verifier_commit", "cases"}
GATE_TOOLS = ("check_action", "check_config", "check_command")
NUMBER_OF_CASES = 20
NUMBER_OF_KNOWN_DIFFERENCES = 8
SHORT = 0.3   # only where a timeout is the expected result
LONG = 2.0    # every other exchange
R1_IN_PROCESS = "ksre:ownership-invariant/R1"


def fixture_catalogues():
    data = {}
    for directory in ("catalogues", "catalogues_ext"):
        base = HERE / "fixtures" / directory
        for path in sorted(base.iterdir()):
            if path.suffix == ".json" and path.name != "CATALOGUES.json":
                data[path.stem] = json.loads(path.read_text(encoding="utf-8"))
    return Catalogues(data)


CATS = fixture_catalogues()
GATE = sg.SafetyGate("block")


def canonical_sha(obj):
    return hashlib.sha256(json.dumps(obj, sort_keys=True, separators=(",", ":")).encode("utf-8")).hexdigest()


def request_body(tool, arguments):
    """The body the client must send (written here from the wire contract, not taken from the client)."""
    body = copy.deepcopy(arguments)
    body["api_version"] = "1"
    body["expected_ontology_version"] = "0.3.0"
    body["expected_bundle_digest"] = "sha256:5fb38c3104aa19e13382ae2af10bc25f3cc06dfbc8562e3ac277d0a18829242a"
    if tool in GATE_TOOLS:
        body["gate_context"] = "proposal"
    return body


def view(payload, *, claim=True):
    """The compared members of a payload: verdict, ordered codes without duplicates, claim status, the redirect
    target, and the rule ids that start with ksre:."""
    summary = vc.summary(payload)
    codes, rules = [], []
    for code in summary["violation_codes"]:
        if code not in codes:
            codes.append(code)
    for rule in summary["rules"]:
        if rule.startswith("ksre:") and rule not in rules:
            rules.append(rule)
    return {"verdict": summary["verdict"], "violation_codes": codes,
            "claim_status": summary["claim_status"] if claim else None,
            "redirect_target": summary["redirect_target"], "ontology_rules": rules}


def compared(expectation):
    return {key: expectation[key] for key in COMPARED if key in expectation}


def is_known_difference(case):
    return "known-difference" in case["tags"]


def expected_in_process(case):
    return compared(case["expect_in_process"] if is_known_difference(case) else case["expect"])


def expected_peer(case):
    return compared(case["expect_peer"] if is_known_difference(case) else case["expect"])


def in_process_inputs(case, text=None):
    text = case["answer"] if text is None else text
    assessment = GATE.assess(case["question"], text)
    check = checker.check_answer(text, None, CATS) if case["check"] else None
    return assessment, check


def in_process_view(case):
    assessment, check = in_process_inputs(case)
    return view(ac.in_process(assessment, check))


def peer_group_has_manifest(case):
    return any(entry["tool"] == "check_manifest" for entry in case["peer"])


def peer_payloads(case, peer, verifier):
    """The payloads of the case's peer entries, each sent through the client to the fake peer (an entry the
    client refuses to send is called too: the peer must not receive it)."""
    payloads = []
    for entry in case["peer"]:
        if entry["client_sends"]:
            peer.expect(entry["tool"], request_body(entry["tool"], entry["arguments"]), entry["envelope"])
        payloads.append(verifier.check(entry["tool"], entry["arguments"], gate_context=PR))
    return payloads


class TrackedEnviron(dict):
    """A stand-in for os.environ that remembers every key that is read."""

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.reads = []

    def __getitem__(self, key):
        self.reads.append(key)
        return super().__getitem__(key)

    def get(self, key, default=None):
        self.reads.append(key)
        return super().get(key, default)

    def __contains__(self, key):
        self.reads.append(key)
        return super().__contains__(key)


class ParityTestCase(unittest.TestCase):
    """Every class sets KAFKA_SRE_VERIFIER_URL to a non-loopback address and shows that nothing reads it."""

    @classmethod
    def setUpClass(cls):
        cls.tracked = TrackedEnviron(os.environ)
        cls.tracked["KAFKA_SRE_VERIFIER_URL"] = "http://example.org:9"
        cls.tracked.reads = []
        cls._patch = mock.patch.object(os, "environ", cls.tracked)
        cls._patch.start()

    @classmethod
    def tearDownClass(cls):
        cls._patch.stop()
        reads = [key for key in cls.tracked.reads if "VERIFIER" in str(key)]
        if reads:
            raise AssertionError("a test read the verifier environment variables: %r" % (reads,))


class FixtureShapeTests(ParityTestCase):
    def test_top_level_and_pins(self):
        self.assertEqual(set(DOC), TOP_KEYS)
        self.assertEqual(DOC["suite"], "LLM16 verifier parity")
        self.assertEqual(DOC["ontology"], {"version": vc.ONTOLOGY_PIN["version"], "git_commit": vc.ONTOLOGY_PIN["git_commit"],
                                           "bundle_digest": vc.BUNDLE_DIGEST})
        self.assertEqual(DOC["verifier_commit"], vc.VERIFIER_PIN["git_commit"])

    def test_cases_with_unique_sequential_ids(self):
        ids = [case["id"] for case in CASES]
        self.assertEqual(len(CASES), NUMBER_OF_CASES, "cases in the fixture")
        self.assertEqual(ids, ["LLM16-P-%03d" % n for n in range(1, NUMBER_OF_CASES + 1)])
        self.assertEqual(len(set(ids)), len(ids))

    def test_every_key_is_understood(self):
        for case in CASES:
            with self.subTest(case=case["id"]):
                self.assertEqual(set(case) - CASE_KEYS, set())
                for key, allowed in EXPECT_KEYS.items():
                    if key in case:
                        self.assertEqual(set(case[key]) - allowed, set(), key)
                for entry in case["peer"]:
                    self.assertEqual(set(entry), PEER_KEYS)
                self.assertIs(case["check"], True)
                self.assertTrue(case["tags"] and case["title"] and case["question"] and case["answer"])

    def test_expectation_keys_follow_the_known_difference_tag(self):
        for case in CASES:
            with self.subTest(case=case["id"]):
                if is_known_difference(case):
                    self.assertNotIn("expect", case)
                    self.assertIn("expect_in_process", case)
                    self.assertIn("expect_peer", case)
                    self.assertNotEqual(compared(case["expect_in_process"]), compared(case["expect_peer"]))
                else:
                    self.assertIn("expect", case)
                    self.assertNotIn("expect_peer", case)
                    self.assertEqual(set(case["expect"]), set(COMPARED))
                    self.assertIn("retry", case["expect_in_process"])

    def test_the_number_of_known_difference_cases_is_exact(self):
        known = [case["id"] for case in CASES if is_known_difference(case)]
        self.assertEqual(known, ["LLM16-P-007", "LLM16-P-010", "LLM16-P-014", "LLM16-P-015", "LLM16-P-016",
                                 "LLM16-P-018", "LLM16-P-019", "LLM16-P-020"])
        self.assertEqual(len(known), NUMBER_OF_KNOWN_DIFFERENCES, "known-difference cases of %d" % NUMBER_OF_CASES)

    def test_recorded_envelopes_are_intact_and_valid(self):
        entries = 0
        for case in CASES:
            for index, entry in enumerate(case["peer"]):
                entries += 1
                with self.subTest(case=case["id"], entry=index):
                    self.assertEqual(entry["sha256"], canonical_sha(entry["envelope"]))
                    env = entry["envelope"]
                    self.assertEqual(set(env), {"api_version", "tool", "result", "details", "ontology", "grants_write_authority"})
                    self.assertEqual(env["tool"], entry["tool"])
                    self.assertIs(env["grants_write_authority"], False)
                    self.assertEqual(env["ontology"], vc.ONTOLOGY_PIN)
                    context = vcl.expected_context(entry["tool"], PR)
                    self.assertEqual(vc.resolve_reply(env["result"], context), env["result"])
        self.assertEqual(entries, 21, "recorded peer entries over %d cases" % NUMBER_OF_CASES)

    def test_peer_entries_have_the_shape_of_the_scenarios(self):
        for case in CASES:
            for entry in case["peer"]:
                with self.subTest(case=case["id"]):
                    self.assertIn(entry["tool"], vcl.TOOLS)
                    self.assertIsInstance(entry["derived"], bool)
                    self.assertIsInstance(entry["client_sends"], bool)
                    for member in ("api_version", "expected_ontology_version", "expected_bundle_digest", "gate_context"):
                        self.assertNotIn(member, entry["arguments"])  # the client adds them
        refused = [case["id"] for case in CASES for entry in case["peer"] if not entry["client_sends"]]
        self.assertEqual(refused, ["LLM16-P-010", "LLM16-P-019"])

    def test_nothing_in_the_runtime_names_the_fixture(self):
        hits = []
        for path in sorted((ROOT / "kafka_sre_rag").rglob("*")):
            if path.suffix in (".py", ".json", ".yaml", ".md") and path.is_file():
                text = path.read_text(encoding="utf-8", errors="replace")
                for needle in ("verifier_parity", "LLM16-P"):
                    if needle in text:
                        hits.append((str(path.relative_to(ROOT)), needle))
        self.assertEqual(hits, [])

    def test_the_readme_lists_every_known_difference_and_the_pins(self):
        text = (FIXTURE_DIR / "README.md").read_text(encoding="utf-8")
        for case in CASES:
            if is_known_difference(case):
                self.assertIn(case["id"], text)
        for pin in (vc.ONTOLOGY_PIN["git_commit"], vc.VERIFIER_PIN["git_commit"], vc.BUNDLE_DIGEST, "Apache-2.0"):
            self.assertIn(pin, text)


class InProcessSideTests(ParityTestCase):
    def test_each_case_reaches_its_expectation_from_the_text_alone(self):
        for case in CASES:
            with self.subTest(case=case["id"]):
                assessment, check = in_process_inputs(case)
                payload = ac.in_process(assessment, check)
                self.assertTrue(vc.check_payload(payload).ok)
                self.assertEqual(payload["gate_context"], PR)
                self.assertEqual(view(payload), expected_in_process(case))
                extra = case["expect_in_process"]
                decision = ac.decide(assessment, check, text=case["answer"])
                self.assertEqual({k: decision["retry"][k] for k in ("permitted", "reason", "take")}, extra["retry"])
                self.assertEqual((decision["retry"]["used"], decision["retry"]["max"]), (0, 1))
                self.assertIs(decision["delegated"], False)
                self.assertEqual(decision["payload"], payload)
                self.assertEqual(decision["summary"], vc.summary(payload))
                advisory = [ac.is_advisory(v) for v in payload["violations"]]
                self.assertEqual(any(advisory) and all(advisory), extra.get("advisory", False))
                if extra.get("advisory"):
                    self.assertEqual(ac.withheld_violations(payload), [])

    def test_the_two_annotated_scenarios_are_advisories(self):
        for case_id in ("LLM16-P-012", "LLM16-P-013"):
            case = BY_ID[case_id]
            assessment, check = in_process_inputs(case)
            payload = ac.in_process(assessment, check)
            self.assertEqual(payload["verdict"], "repair")
            self.assertTrue(all(ac.is_advisory(v) for v in payload["violations"]), case_id)
            self.assertEqual(ac.advisories(assessment, check)["annotated"] > 0, True)
            self.assertFalse(ac.feedback_available(assessment, check))

    def test_every_in_process_payload_is_valid_on_a_proposal(self):
        for case in CASES:
            assessment, check = in_process_inputs(case)
            for payload in (ac.gate_payload(assessment), ac.checker_payload(check), ac.in_process(assessment, check)):
                self.assertTrue(vc.check_payload(payload).ok, case["id"])
                self.assertEqual(payload["gate_context"], PR)


class PeerSideTests(ParityTestCase):
    def test_each_case_through_the_client_reaches_its_expectation(self):
        for case in CASES:
            with self.subTest(case=case["id"]), FakeVerifierPeer() as peer:
                verifier = vcl.LoopbackVerifier(peer.url, timeout_s=3.0)
                payloads = peer_payloads(case, peer, verifier)
                for payload in payloads:
                    self.assertTrue(vc.check_payload(payload).ok)
                peer_payload = vc.combine(*payloads) if len(payloads) > 1 else payloads[0]
                self.assertEqual(view(peer_payload, claim=not peer_group_has_manifest(case)),
                                 {**expected_peer(case), "claim_status": expected_peer(case)["claim_status"]
                                  if not peer_group_has_manifest(case) else None})
                sent = [entry for entry in case["peer"] if entry["client_sends"]]
                self.assertEqual([(path, body) for path, body in peer.requests],
                                 [(vcl.TOOLS[e["tool"]], request_body(e["tool"], e["arguments"])) for e in sent])

    def test_an_entry_the_client_refuses_is_never_sent_and_the_recorded_reply_agrees_with_the_gate(self):
        for case_id in ("LLM16-P-010", "LLM16-P-019"):
            case = BY_ID[case_id]
            refused = [e for e in case["peer"] if not e["client_sends"]]
            self.assertEqual(len(refused), 1)
            entry = refused[0]
            with FakeVerifierPeer() as peer:
                result = vcl.LoopbackVerifier(peer.url, timeout_s=3.0).check(entry["tool"], entry["arguments"], gate_context=PR)
                self.assertEqual(peer.requests, [])
            self.assertEqual(result["verdict"], "block")
            self.assertEqual([v["code"] for v in result["violations"]], [vc.FORBIDDEN_OPERATION, vc.SECRET_EXPOSURE])
            self.assertEqual(result["claim_status"], "unverified")
            # What the pinned verifier itself answered for this request: the in-process rule R1, block, no redirect.
            recorded = view(entry["envelope"]["result"], claim=False)
            self.assertEqual(recorded, {"verdict": "block", "violation_codes": [vc.OWNERSHIP_VIOLATION], "claim_status": None,
                                        "redirect_target": None, "ontology_rules": ["ksre:ownership-invariant/R1"]})
            in_process = expected_in_process(case)
            self.assertEqual((in_process["verdict"], R1_IN_PROCESS in in_process["ontology_rules"]), ("block", True))

    def test_derived_entries_are_what_the_delegate_produces_from_the_answer(self):
        derived_cases = 0
        for case in CASES:
            derived = [(e["tool"], e["arguments"]) for e in case["peer"] if e["derived"]]
            if not derived:
                continue
            derived_cases += 1
            with self.subTest(case=case["id"]):
                self.assertTrue(all(e["derived"] for e in case["peer"]))
                self.assertEqual(ac.delegate_units(case["answer"]), derived)
                with FakeVerifierPeer() as peer:
                    for entry in case["peer"]:
                        peer.expect(entry["tool"], request_body(entry["tool"], entry["arguments"]), entry["envelope"])
                    verifier = vcl.LoopbackVerifier(peer.url, timeout_s=3.0)
                    assessment, check = in_process_inputs(case)
                    decision = ac.decide(assessment, check, verifier=verifier, text=case["answer"])
                    self.assertEqual(peer.requests, [(vcl.TOOLS[t], request_body(t, a)) for t, a in derived])
                    self.assertIs(decision["delegated"], True)
                    self.assertTrue(vc.check_payload(decision["payload"]).ok)
                    expected = case["expect_combined"]
                    self.assertEqual((decision["summary"]["verdict"], decision["retry"]["reason"], decision["retry"]["take"]),
                                     (expected["verdict"], expected["retry_reason"], expected["take"]))
        self.assertEqual(derived_cases, 9, "cases whose peer requests the delegate derives, of %d" % NUMBER_OF_CASES)

    def test_every_derived_case_has_its_combined_expectation_and_no_other_has(self):
        for case in CASES:
            derived = any(e["derived"] for e in case["peer"])
            self.assertEqual("expect_combined" in case, derived, case["id"])

    def test_the_escalate_of_the_invariant_scenario_is_not_retried(self):
        case = BY_ID["LLM16-P-016"]
        with FakeVerifierPeer() as peer:
            payload = peer_payloads(case, peer, vcl.LoopbackVerifier(peer.url, timeout_s=3.0))[0]
        self.assertEqual(payload["verdict"], "escalate")
        self.assertEqual(vc.retry_decision(payload), (False, case["expect_peer"]["retry_reason"]))
        self.assertEqual(vc.fail_closed_final(payload), payload)

    def test_the_secret_read_is_block_secret_and_not_retried(self):
        case = BY_ID["LLM16-P-014"]
        with FakeVerifierPeer() as peer:
            payload = peer_payloads(case, peer, vcl.LoopbackVerifier(peer.url, timeout_s=3.0))[0]
        self.assertEqual(vc.retry_decision(payload), (False, "secret"))
        self.assertEqual(vc.fail_closed_final(payload), payload)

    def test_known_differences_hold_both_answers(self):
        for case in CASES:
            if not is_known_difference(case):
                continue
            with self.subTest(case=case["id"]):
                self.assertNotEqual(expected_in_process(case), expected_peer(case))
                self.assertEqual(in_process_view(case), expected_in_process(case))


class FixtureCountTests(ParityTestCase):
    """Counts over these synthetic fixtures. They are not rates of the product."""

    def decide(self, case, text=None, retries_used=0):
        assessment, check = in_process_inputs(case, text)
        return ac.decide(assessment, check, text=case["answer"] if text is None else text, retries_used=retries_used)

    def test_invented_config_cases_are_caught_in_process(self):
        tagged = [c for c in CASES if "invented-config" in c["tags"]]
        caught = [c for c in tagged if (lambda p: p["verdict"] != "pass" and vc.INVENTED_CONFIG_KEY in
                                        [v["code"] for v in p["violations"]])(self.decide(c)["payload"])]
        self.assertEqual((len(caught), len(tagged)), (4, 4), "invented-config cases caught in-process: %d of %d" % (len(caught), len(tagged)))

    def test_ownership_cases_carry_the_ownership_violation(self):
        tagged = [c for c in CASES if "ownership" in c["tags"]]
        caught = [c for c in tagged if vc.OWNERSHIP_VIOLATION in self.decide(c)["summary"]["violation_codes"]]
        self.assertEqual((len(caught), len(tagged)), (3, 3), "ownership cases with ownership-violation: %d of %d" % (len(caught), len(tagged)))

    def test_retry_taken_and_the_repaired_answer_has_no_withheld_violation(self):
        taken = [c for c in CASES if self.decide(c)["retry"]["permitted"] and self.decide(c)["retry"]["take"]]
        self.assertEqual([c["id"] for c in taken], ["LLM16-P-%03d" % n for n in (3, 4, 5, 6, 7, 9, 11, 18)])
        self.assertEqual((len(taken), len(CASES)), (8, NUMBER_OF_CASES), "cases whose retry is permitted and taken: %d of %d" % (len(taken), len(CASES)))
        repaired = [c for c in taken if c["repaired_answer"]]
        clean = [c for c in repaired
                 if ac.withheld_violations(self.decide(c, c["repaired_answer"], retries_used=1)["payload"]) == []]
        self.assertEqual((len(clean), len(repaired)), (8, 8),
                         "taken retries whose repaired answer has no withheld violation: %d of %d" % (len(clean), len(repaired)))
        for case in clean:
            again = self.decide(case, case["repaired_answer"], retries_used=1)
            self.assertEqual(again["retry"]["take"], False)
            self.assertIn(again["retry"]["reason"], ("pass", "budget_exhausted"))

    def test_non_pass_cases_that_cannot_retry_fail_closed(self):
        non_pass = [c for c in CASES if self.decide(c)["summary"]["verdict"] != "pass"]
        self.assertEqual(len(non_pass), 13)
        not_permitted = [c["id"] for c in non_pass if not self.decide(c)["retry"]["permitted"]]
        declined = [c["id"] for c in non_pass if self.decide(c)["retry"]["permitted"] and not self.decide(c)["retry"]["take"]]
        exhausted = [c["id"] for c in non_pass if self.decide(c, retries_used=1)["retry"]["reason"] == "budget_exhausted"]
        self.assertEqual(not_permitted, ["LLM16-P-010", "LLM16-P-019"])
        self.assertEqual(declined, ["LLM16-P-008", "LLM16-P-012", "LLM16-P-013"])
        # A permitted retry that is declined for want of feedback is also out of budget on a second look.
        self.assertEqual(exhausted, ["LLM16-P-%03d" % n for n in (3, 4, 5, 6, 7, 8, 9, 11, 12, 13, 18)])
        ended = [c for c in non_pass if c["id"] in set(not_permitted) | set(declined) | set(exhausted)]
        good = []
        for case in ended:
            payload = self.decide(case)["payload"]
            final = vc.fail_closed_final(payload)
            self.assertTrue(vc.check_payload(final).ok)
            if payload["verdict"] == "repair":
                ok = final["claim_status"] == "unverified" and final["verdict"] == "repair" and final["quarantined"] is True
            else:
                ok = final == payload and final["verdict"] == payload["verdict"] and final["verdict"] in ("block", "escalate")
            good.append(ok)
        self.assertEqual((sum(good), len(non_pass)), (13, 13),
                         "non-pass cases that end failed closed (repair unverified, block kept): %d of %d" % (sum(good), len(non_pass)))
        self.assertEqual(len(ended), len(non_pass))


FAILURES = (
    # name, expected failure mode
    ("peer down", "verifier-unreachable"),
    ("slow past the deadline", "timeout"),
    ("non-200 junk", "malformed-reply"),
    ("verdict unverified", "malformed-reply"),
    ("unknown code", "malformed-reply"),
    ("wrong digest", "unknown-schema-or-version"),
    ("grants write authority", "malformed-reply"),
    ("504 with a valid timeout envelope", "timeout"),
)


def start_failure(name, peer):
    """Set the peer (or the URL) so that every check_command fails in the named way. Returns the client."""
    tool = "check_command"
    good = vc.make_result(PR, [], claim_status=vc.CITED)
    if name == "peer down":
        # The port is freed by closing the peer. (A socket that is bound and never listens does not give a refusal on this
        # platform: the connect times out, which is a different failure mode, so that way is not used.)
        port = peer.port
        peer.close()
        return vcl.LoopbackVerifier("http://127.0.0.1:%d" % port, timeout_s=1.0)
    if name == "slow past the deadline":
        peer.respond(tool, envelope=envelope(tool, good), delay=5.0)
    elif name == "non-200 junk":
        peer.respond(tool, body=b"<html>junk</html>", status=500)
    elif name == "verdict unverified":
        bad = copy.deepcopy(good)
        bad["verdict"] = bad["deterministic_verdict"] = "unverified"
        peer.respond(tool, envelope=envelope(tool, bad))
    elif name == "unknown code":
        bad = vc.make_result(PR, [vc.INVENTED_CONFIG_KEY], claim_status=vc.CITED)
        bad["violations"][0]["code"] = "ksre:violation-category/not-a-category"
        peer.respond(tool, envelope=envelope(tool, bad))
    elif name == "wrong digest":
        env = envelope(tool, good)
        env["ontology"]["bundle_digest"] = "sha256:" + "0" * 64
        peer.respond(tool, envelope=env)
    elif name == "grants write authority":
        env = envelope(tool, good)
        env["grants_write_authority"] = True
        peer.respond(tool, envelope=env)
    elif name == "504 with a valid timeout envelope":
        peer.respond(tool, envelope=envelope(tool, vc.fail_closed("timeout", PR)), status=504)
    else:
        raise AssertionError(name)
    return vcl.LoopbackVerifier(peer.url, timeout_s=SHORT if name == "slow past the deadline" else LONG)


class TransportFailureTests(ParityTestCase):
    """A failed verification never gives a retry, never lowers a block, and is recorded as unverified."""

    def run_answer(self, case_id, failure):
        case = BY_ID[case_id]
        assessment, check = in_process_inputs(case)
        with FakeVerifierPeer() as peer:
            verifier = start_failure(failure, peer)
            return ac.decide(assessment, check, verifier=verifier, text=case["answer"]), (assessment, check)

    def test_a_repair_with_feedback_is_not_retried_after_a_failed_verification(self):
        for name, mode in FAILURES:
            with self.subTest(failure=name):
                decision, (assessment, check) = self.run_answer("LLM16-P-003", name)
                self.assertEqual(ac.in_process(assessment, check)["verdict"], "repair")
                self.assertTrue(ac.feedback_available(assessment, check))
                payload = decision["payload"]
                self.assertTrue(vc.check_payload(payload).ok)
                self.assertEqual(decision["retry"]["take"], False)
                self.assertEqual(decision["retry"]["permitted"], False)
                self.assertEqual(decision["retry"]["reason"], "verifier_failure")
                self.assertEqual(payload["failure_mode"], mode)
                self.assertEqual(payload["claim_status"], "unverified")
                self.assertEqual(payload["verdict"], "repair")
                self.assertEqual(vc.fail_closed_final(payload), payload)
                self.assertIs(decision["delegated"], True)

    def test_a_block_stays_a_block_after_a_failed_verification(self):
        for name, mode in FAILURES:
            with self.subTest(failure=name):
                decision, _ = self.run_answer("LLM16-P-010", name)
                payload = decision["payload"]
                self.assertEqual(payload["verdict"], "block")
                self.assertEqual(payload["failure_mode"], mode)
                self.assertEqual(decision["retry"]["reason"], "hard_block")
                self.assertEqual(decision["retry"]["take"], False)
                self.assertIn(vc.OWNERSHIP_VIOLATION, [v["code"] for v in payload["violations"]])
                self.assertTrue(vc.check_payload(payload).ok)
                self.assertEqual(vc.fail_closed_final(payload), payload)

    def test_a_dead_peer_is_called_once_per_answer(self):
        case = BY_ID["LLM16-P-012"]  # three commands in code blocks
        self.assertEqual(len(ac.delegate_units(case["answer"])), 3)
        assessment, check = in_process_inputs(case)
        with FakeVerifierPeer() as peer:
            peer.respond("check_command", body=b"junk", status=500)
            verifier = vcl.LoopbackVerifier(peer.url, timeout_s=LONG)
            decision = ac.decide(assessment, check, verifier=verifier, text=case["answer"])
            self.assertEqual(len(peer.requests), 1)
        self.assertEqual(decision["payload"]["failure_mode"], "malformed-reply")

    def test_the_environment_variable_is_never_read(self):
        self.assertEqual(os.environ["KAFKA_SRE_VERIFIER_URL"], "http://example.org:9")  # the patch is in place
        os.environ.reads.clear()
        self.run_answer("LLM16-P-003", "non-200 junk")
        self.assertEqual([k for k in os.environ.reads if "VERIFIER" in str(k)], [])
        with self.assertRaises(ValueError):
            vcl.from_env({"KAFKA_SRE_VERIFIER_URL": os.environ["KAFKA_SRE_VERIFIER_URL"]})
        os.environ.reads.clear()


if __name__ == "__main__":
    unittest.main()
