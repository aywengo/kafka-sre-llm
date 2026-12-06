"""Verdict contract: vocabulary, fail-closed payloads, payload check, combine, the one retry. Offline, no network."""
import copy
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from kafka_sre_rag import verdict_contract as vc  # noqa: E402

TE, PR = vc.TOOL_EXECUTION, vc.PROPOSAL
CONFIG_INVARIANT_ID = "ksre:config-invariant/example-rule"


def valid(kind, context=PR):
    """One valid payload per kind."""
    if kind == "pass":
        return vc.make_result(context, [], claim_status=vc.OBSERVED)
    if kind == "escalate":
        return vc.make_result(context, [vc.INVENTED_CONFIG_KEY], claim_status=vc.CITED)
    if kind == "repair":
        return vc.make_result(context, [vc.violation(vc.OWNERSHIP_VIOLATION, rule="ksre:ownership-invariant/R3",
                                                      redirect_target="ksre:resource/example")],
                              claim_status=vc.OBSERVED)
    if kind == "block":
        return vc.make_result(context, [vc.FORBIDDEN_OPERATION], claim_status=vc.CITED)
    raise AssertionError(kind)


def mutate(payload, change):
    out = copy.deepcopy(payload)
    change(out)
    return out


class VocabularyTests(unittest.TestCase):
    def test_four_verdicts_in_strictness_order(self):
        self.assertEqual(vc.VERDICTS, ("pass", "escalate", "repair", "block"))
        self.assertEqual(vc.strictest(["pass", "block", "repair"]), "block")
        self.assertEqual(vc.strictest(["pass", "escalate"]), "escalate")
        self.assertEqual(vc.strictest(["repair", "escalate"]), "repair")
        self.assertEqual(vc.strictest(["pass"]), "pass")

    def test_gate_contexts_and_default(self):
        self.assertEqual(vc.GATE_CONTEXTS, ("proposal", "tool-execution"))
        for value in (None, "", "Proposal", "other", 3, ["proposal"]):
            self.assertEqual(vc.resolve_gate_context(value), "tool-execution")
        self.assertEqual(vc.resolve_gate_context("proposal"), "proposal")

    def test_thirteen_categories_in_file_order(self):
        self.assertEqual(len(vc.VIOLATION_CATEGORIES), 13)
        self.assertEqual(vc.VIOLATION_CATEGORIES[0], "invented-config-key")
        self.assertEqual(vc.VIOLATION_CATEGORIES[-1], "verifier-failure")
        for name in vc.VIOLATION_CATEGORIES:
            self.assertEqual(vc.category(name), "ksre:violation-category/" + name)
        self.assertEqual(vc.SECRET_EXPOSURE, "ksre:violation-category/secret-exposure")
        with self.assertRaises(ValueError):
            vc.category("not-a-category")
        with self.assertRaises(ValueError):
            vc.category(CONFIG_INVARIANT_ID)

    def test_unverified_is_not_a_verdict(self):
        self.assertNotIn("unverified", vc.VERDICTS)
        self.assertIn("unverified", vc.CLAIM_STATUSES)
        with self.assertRaises(ValueError):
            vc.strictest(["pass", "unverified"])
        with self.assertRaises(ValueError):
            vc.strictest([])
        bad = mutate(valid("repair"), lambda p: p.update(verdict="unverified"))
        check = vc.check_payload(bad)
        self.assertFalse(check.ok)
        self.assertEqual(check.failure_mode, "malformed-reply")
        self.assertIn("verdict-not-in-vocabulary", check.problems)
        bad = mutate(valid("repair"), lambda p: p.update(deterministic_verdict="unverified"))
        self.assertFalse(vc.check_payload(bad).ok)

    def test_unverified_claim_status_with_repair_on_a_proposal_is_valid(self):
        payload = vc.make_result(PR, [vc.MISSING_PRECONDITION], claim_status="unverified")
        self.assertEqual(payload["verdict"], "repair")
        self.assertEqual(payload["claim_status"], "unverified")
        self.assertTrue(vc.check_payload(payload).ok)

    def test_label_and_pins(self):
        self.assertEqual(vc.UNVERIFIED_LABEL, "Unverified — blocked by deterministic gate")
        self.assertEqual(vc.CONTRACT_VERSION, "0.3.0")
        self.assertEqual(vc.ONTOLOGY_PIN["version"], "0.3.0")
        self.assertEqual(vc.ONTOLOGY_PIN["bundle_digest"], vc.BUNDLE_DIGEST)
        self.assertIsNone(vc.ONTOLOGY_PIN["release_tag"])
        self.assertEqual(vc.VERIFIER_PIN["api_version"], "1")
        self.assertEqual(vc.MAX_RETRIES, 1)
        self.assertEqual(len(vc.RETRY_REASONS), 8)


class RequiredVerdictTests(unittest.TestCase):
    # Written by hand from R9: (tool-execution, proposal) per category.
    TABLE = {
        "invented-config-key": ("escalate", "escalate"),
        "version-mismatch": ("escalate", "escalate"),
        "deprecated-or-removed": ("escalate", "escalate"),
        "dangerous-default": ("escalate", "escalate"),
        "ownership-violation": ("repair", "repair"),
        "missing-precondition": ("block", "repair"),
        "secret-exposure": ("block", "block"),
        "forbidden-operation": ("block", "block"),
        "unsatisfiable-config": ("escalate", "escalate"),
        "availability-risk": ("escalate", "escalate"),
        "unsupported-claim": ("block", "repair"),
        "unknown-schema-or-version": ("block", "repair"),
        "verifier-failure": ("block", "repair"),
    }

    def test_every_category_in_both_contexts(self):
        self.assertEqual(set(self.TABLE), set(vc.VIOLATION_CATEGORIES))
        for name, (te, pr) in self.TABLE.items():
            code = vc.category(name)
            self.assertEqual(vc.required_verdict(code, TE), te, name)
            self.assertEqual(vc.required_verdict(code, PR), pr, name)

    def test_unknown_context_is_tool_execution(self):
        self.assertEqual(vc.required_verdict(vc.MISSING_PRECONDITION, None), "block")
        self.assertEqual(vc.required_verdict(vc.MISSING_PRECONDITION, "other"), "block")

    def test_unknown_code_raises(self):
        for code in ("missing-precondition", CONFIG_INVARIANT_ID, "", None, 3):
            with self.assertRaises(ValueError):
                vc.required_verdict(code, TE)


class ViolationAndMakeResultTests(unittest.TestCase):
    def test_violation_members(self):
        v = vc.violation("forbidden-operation")
        self.assertEqual(v, {"code": vc.FORBIDDEN_OPERATION, "category": vc.FORBIDDEN_OPERATION})
        v = vc.violation(vc.OWNERSHIP_VIOLATION, rule="ksre:ownership-invariant/R3", message="m",
                         subject="s", redirect_target="ksre:resource/x")
        self.assertEqual(set(v), {"code", "category", "rule", "message", "subject", "redirect_target"})
        with self.assertRaises(ValueError):
            vc.violation(CONFIG_INVARIANT_ID)
        with self.assertRaises(ValueError):
            vc.violation("forbidden-operation", message="")

    def test_make_result_verdicts(self):
        self.assertEqual(vc.make_result(TE, [], claim_status="observed")["verdict"], "pass")
        self.assertEqual(vc.make_result(TE, [vc.OWNERSHIP_VIOLATION], claim_status="observed")["verdict"], "repair")
        # A stricter verdict given by the caller wins (block_destructive is block).
        stricter = vc.make_result(TE, [vc.OWNERSHIP_VIOLATION], claim_status="observed", verdict="block")
        self.assertEqual((stricter["verdict"], stricter["deterministic_verdict"]), ("block", "block"))
        mp = vc.make_result(TE, [vc.MISSING_PRECONDITION], claim_status="unverified")
        self.assertEqual(mp["verdict"], "block")
        self.assertEqual(vc.make_result(PR, [vc.MISSING_PRECONDITION], claim_status="unverified")["verdict"], "repair")

    def test_make_result_is_fresh_and_checked(self):
        v = vc.violation(vc.FORBIDDEN_OPERATION)
        out = vc.make_result(TE, [v], claim_status="cited")
        out["violations"][0]["message"] = "changed"
        self.assertNotIn("message", v)
        self.assertNotIn("failure_mode", out)

    def test_make_result_refuses_what_check_payload_refuses(self):
        refused = [
            lambda: vc.make_result("other", [], claim_status="observed"),
            lambda: vc.make_result(TE, [], claim_status="unverified"),  # pass is never unverified
            lambda: vc.make_result(TE, [], claim_status="observed", verdict="repair"),
            lambda: vc.make_result(TE, [vc.MISSING_PRECONDITION], claim_status="observed"),
            lambda: vc.make_result(TE, [vc.INVENTED_CONFIG_KEY], claim_status="unverified"),  # escalate + unverified
            lambda: vc.make_result(TE, [CONFIG_INVARIANT_ID], claim_status="cited"),
            lambda: vc.make_result(PR, [vc.INVENTED_CONFIG_KEY], claim_status="cited", verdict="unverified"),
            lambda: vc.make_result(TE, [vc.FORBIDDEN_OPERATION], claim_status="cited", quarantined=True),
            lambda: vc.make_result(TE, [vc.VERIFIER_FAILURE], claim_status="unverified"),  # no failure mode
        ]
        for build in refused:
            with self.assertRaises(ValueError):
                build()

    def test_make_result_failure_payload_like_fail_closed(self):
        out = vc.make_result(PR, [vc.violation(vc.VERIFIER_FAILURE, message="verification failed: timeout")],
                             claim_status="unverified", quarantined=True, failure_mode="timeout")
        self.assertEqual(out, vc.fail_closed("timeout", PR))


class FailClosedTests(unittest.TestCase):
    def test_four_modes_two_contexts(self):
        for mode in vc.FAILURE_MODES:
            for context in (TE, PR):
                p = vc.fail_closed(mode, context)
                with self.subTest(mode=mode, context=context):
                    verdict = "block" if context == TE else "repair"
                    self.assertEqual((p["verdict"], p["deterministic_verdict"]), (verdict, verdict))
                    code = vc.UNKNOWN_SCHEMA_OR_VERSION if mode == "unknown-schema-or-version" else vc.VERIFIER_FAILURE
                    self.assertEqual(p["violations"], [{"code": code, "category": code,
                                                        "message": "verification failed: " + mode}])
                    self.assertEqual(p["claim_status"], "unverified")
                    self.assertEqual(p["failure_mode"], mode)
                    self.assertEqual(p["gate_context"], context)
                    self.assertEqual(p["bundle_digest"], vc.BUNDLE_DIGEST)
                    self.assertEqual(p["contract_version"], "0.3.0")
                    self.assertIs(p["quarantined"], context == PR and mode != "unknown-schema-or-version")
                    self.assertTrue(vc.check_payload(p).ok)
                    self.assertNotEqual(p["verdict"], "pass")

    def test_unknown_mode_is_malformed_reply_and_unknown_context_is_tool_execution(self):
        for mode in ("nope", None, 3, ""):
            self.assertEqual(vc.fail_closed(mode, PR), vc.fail_closed("malformed-reply", PR))
        self.assertEqual(vc.fail_closed("timeout", None), vc.fail_closed("timeout", TE))

    def test_fresh_each_time(self):
        a = vc.fail_closed("timeout", PR)
        a["violations"].append({})
        self.assertEqual(len(vc.fail_closed("timeout", PR)["violations"]), 1)


class CheckPayloadAcceptTests(unittest.TestCase):
    def test_one_accepting_case_per_verdict_and_context(self):
        for kind in ("pass", "escalate", "repair", "block"):
            for context in (TE, PR):
                with self.subTest(kind=kind, context=context):
                    payload = valid(kind, context)
                    self.assertEqual(payload["verdict"], kind if kind != "repair" else "repair")
                    check = vc.check_payload(payload)
                    self.assertTrue(check.ok)
                    self.assertIsNone(check.failure_mode)
                    self.assertEqual(check.problems, ())

    def test_stricter_than_required_is_valid(self):
        payload = mutate(valid("escalate"), lambda p: p.update(verdict="block", deterministic_verdict="block"))
        self.assertTrue(vc.check_payload(payload).ok)

    def test_judge_escalation_of_a_pass(self):
        payload = mutate(valid("pass"), lambda p: p.update(verdict="escalate", judge={"action": "escalate", "note": ""}))
        self.assertTrue(vc.check_payload(payload).ok)
        payload = mutate(valid("pass"), lambda p: p.update(judge={"action": "annotate"}))
        self.assertTrue(vc.check_payload(payload).ok)

    def test_claims_accepted(self):
        claims = [{"id": "a", "status": "cited", "source": "s"},
                  {"id": "b", "status": "inferred", "derived_from": ["a"]}]
        self.assertTrue(vc.check_payload(mutate(valid("pass"), lambda p: p.update(claims=claims))).ok)

    def test_digest_check_can_be_switched_off(self):
        payload = mutate(valid("pass"), lambda p: p.pop("bundle_digest"))
        self.assertEqual(vc.check_payload(payload).failure_mode, "unknown-schema-or-version")
        self.assertTrue(vc.check_payload(payload, expected_digest=None).ok)


class CheckPayloadRefuseTests(unittest.TestCase):
    def assertRefused(self, payload, mode, problem=None, **kwargs):
        check = vc.check_payload(payload, **kwargs)
        self.assertFalse(check.ok, payload)
        self.assertEqual(check.failure_mode, mode)
        if problem is not None:
            self.assertIn(problem, check.problems)
        for word in check.problems:  # words only, nothing taken from the payload
            self.assertRegex(word, r"^[a-z]+(-[a-z]+)*$")

    def test_step1_mapping_and_well_formed_version(self):
        base = valid("pass")
        for bad in (None, [], "x", 3, ()):
            self.assertRefused(bad, "malformed-reply", "not-a-mapping")
        self.assertRefused(mutate(base, lambda p: p.pop("contract_version")), "malformed-reply")
        for version in (3, None, "0.3", "0.3.0.1", "01.3.0", "0.03.0", "v0.3.0", "", "0.3.0\n", " 0.3.0"):
            self.assertRefused(mutate(base, lambda p, v=version: p.update(contract_version=v)),
                               "malformed-reply", "contract-version-malformed")

    def test_step2_supported_version(self):
        base = valid("pass")
        for version in ("0.2.0", "0.3.1", "0.4.0", "1.0.0", "10.3.0"):
            self.assertRefused(mutate(base, lambda p, v=version: p.update(contract_version=v)),
                               "unknown-schema-or-version", "contract-version-unsupported")

    def test_step2_comes_before_step3(self):
        bad = mutate(valid("pass"), lambda p: p.update(contract_version="0.2.0", extra=1))
        self.assertRefused(bad, "unknown-schema-or-version")

    def test_step3_shape(self):
        base = valid("block")
        cases = {
            "extra member": lambda p: p.update(extra="x"),
            "extra member in violation": lambda p: p["violations"][0].update(extra="x"),
            "quarantined 1": lambda p: p.update(quarantined=1),
            "quarantined null": lambda p: p.update(quarantined=None),
            "quarantined string": lambda p: p.update(quarantined="false"),
            "bundle_digest null": lambda p: p.update(bundle_digest=None),
            "bundle_digest short": lambda p: p.update(bundle_digest="sha256:abc"),
            "bundle_digest upper": lambda p: p.update(bundle_digest=vc.BUNDLE_DIGEST.upper()),
            "bundle_digest newline": lambda p: p.update(bundle_digest=vc.BUNDLE_DIGEST + "\n"),
            "violations null": lambda p: p.update(violations=None),
            "violations dict": lambda p: p.update(violations={}),
            "violation not mapping": lambda p: p.update(violations=["x"]),
            "message null": lambda p: p["violations"][0].update(message=None),
            "message empty": lambda p: p["violations"][0].update(message=""),
            "subject empty": lambda p: p["violations"][0].update(subject=""),
            "redirect empty": lambda p: p["violations"][0].update(redirect_target=""),
            "rule bad": lambda p: p["violations"][0].update(rule="not an id"),
            "rule null": lambda p: p["violations"][0].update(rule=None),
            "code bad pattern": lambda p: p["violations"][0].update(code="forbidden-operation"),
            "category bad pattern": lambda p: p["violations"][0].update(category="ksre:config-invariant/x"),
            "code missing": lambda p: p["violations"][0].pop("code"),
            "category missing": lambda p: p["violations"][0].pop("category"),
            "gate unknown": lambda p: p.update(gate_context="Proposal"),
            "gate null": lambda p: p.update(gate_context=None),
            "verdict word": lambda p: p.update(verdict="allow"),
            "verdict null": lambda p: p.update(verdict=None),
            "verdict list": lambda p: p.update(verdict=["block"]),
            "claim_status bad": lambda p: p.update(claim_status="maybe"),
            "claim_status null": lambda p: p.update(claim_status=None),
            "failure_mode bad": lambda p: p.update(failure_mode="crash"),
            "failure_mode null": lambda p: p.update(failure_mode=None),
            "claims not list": lambda p: p.update(claims={}),
            "claim without id": lambda p: p.update(claims=[{"status": "cited"}]),
            "claim empty id": lambda p: p.update(claims=[{"id": "", "status": "cited"}]),
            "claim bad status": lambda p: p.update(claims=[{"id": "a", "status": "verified"}]),
            "claim extra member": lambda p: p.update(claims=[{"id": "a", "status": "cited", "x": 1}]),
            "claim null text": lambda p: p.update(claims=[{"id": "a", "status": "cited", "text": None}]),
            "judge bad action": lambda p: p.update(judge={"action": "block"}),
            "judge extra": lambda p: p.update(judge={"action": "annotate", "x": 1}),
            "judge null": lambda p: p.update(judge=None),
        }
        for name, change in cases.items():
            with self.subTest(name):
                self.assertRefused(mutate(base, change), "malformed-reply")

    def test_every_required_member_is_required(self):
        base = valid("block")
        for key in ("contract_version", "gate_context", "deterministic_verdict", "verdict", "violations"):
            with self.subTest(key):
                bad = mutate(base, lambda p, k=key: p.pop(k))
                check = vc.check_payload(bad)
                self.assertFalse(check.ok)
                self.assertEqual(check.failure_mode, "malformed-reply")

    def test_step4_digest(self):
        base = valid("pass")
        other = "sha256:" + "0" * 64
        self.assertRefused(mutate(base, lambda p: p.update(bundle_digest=other)), "unknown-schema-or-version",
                           "digest-mismatch")
        self.assertRefused(mutate(base, lambda p: p.pop("bundle_digest")), "unknown-schema-or-version")
        self.assertRefused(base, "unknown-schema-or-version", expected_digest=other)
        # A badly formed digest is a step 3 failure, before the comparison.
        self.assertRefused(mutate(base, lambda p: p.update(bundle_digest="x")), "malformed-reply", "digest-malformed")

    def test_step5_verdict_follows_judge_rule_r3(self):
        self.assertRefused(mutate(valid("repair"), lambda p: p.update(verdict="block")), "malformed-reply",
                           "verdict-judge-mismatch")
        self.assertRefused(mutate(valid("pass"), lambda p: p.update(judge={"action": "escalate"})),
                           "malformed-reply", "verdict-judge-mismatch")  # a dropped judge escalation
        self.assertRefused(mutate(valid("pass"), lambda p: p.update(verdict="escalate")), "malformed-reply")
        self.assertRefused(mutate(valid("pass"), lambda p: p.update(verdict="escalate", judge={"action": "annotate"})),
                           "malformed-reply")
        self.assertRefused(mutate(valid("repair"), lambda p: p.update(verdict="escalate", judge={"action": "escalate"})),
                           "malformed-reply")  # a judge never lowers repair

    def test_step5_violations_and_verdict_r7(self):
        self.assertRefused(mutate(valid("repair"), lambda p: p.update(violations=[])), "malformed-reply",
                           "violation-missing")
        self.assertRefused(mutate(valid("pass"), lambda p: p.update(violations=[vc.violation(vc.INVENTED_CONFIG_KEY)])),
                           "malformed-reply", "pass-with-violations")

    def test_step5_known_codes_only(self):
        for code, cat in ((CONFIG_INVARIANT_ID, vc.INVENTED_CONFIG_KEY),
                          (CONFIG_INVARIANT_ID, CONFIG_INVARIANT_ID),
                          ("ksre:violation-category/made-up", "ksre:violation-category/made-up"),
                          (vc.INVENTED_CONFIG_KEY, vc.VERSION_MISMATCH)):
            bad = mutate(valid("escalate"), lambda p, c=code, k=cat: p["violations"][0].update(code=c, category=k))
            self.assertRefused(bad, "malformed-reply")

    def test_step5_verdict_at_least_required_r9(self):
        cases = [
            (valid("block", TE), lambda p: p.update(verdict="repair", deterministic_verdict="repair")),
            (vc.make_result(TE, [vc.MISSING_PRECONDITION], claim_status="unverified"),
             lambda p: p.update(verdict="repair", deterministic_verdict="repair")),
            (valid("repair"), lambda p: p.update(verdict="escalate", deterministic_verdict="escalate")),
            (vc.make_result(TE, [vc.SECRET_EXPOSURE], claim_status="unverified"),
             lambda p: p.update(verdict="repair", deterministic_verdict="repair")),
            (valid("escalate"), lambda p: p.update(verdict="pass", deterministic_verdict="pass")),
        ]
        for base, change in cases:
            self.assertRefused(mutate(base, change), "malformed-reply")
        # The same missing-precondition is valid as repair on a proposal.
        ok = vc.make_result(PR, [vc.MISSING_PRECONDITION], claim_status="unverified")
        self.assertEqual(ok["verdict"], "repair")
        self.assertTrue(vc.check_payload(ok).ok)

    def test_step5_forbidden_never_with_redirect_r6(self):
        bad = mutate(valid("block"), lambda p: p["violations"][0].update(redirect_target="ksre:resource/x"))
        self.assertRefused(bad, "malformed-reply", "redirect-beside-forbidden")

    def test_step5_unverified_needs_repair_or_block(self):
        self.assertRefused(mutate(valid("pass"), lambda p: p.update(claim_status="unverified")), "malformed-reply")
        self.assertRefused(mutate(valid("escalate", PR), lambda p: p.update(claim_status="unverified")),
                           "malformed-reply", "unverified-needs-repair-or-block")
        self.assertRefused(mutate(valid("escalate", TE), lambda p: p.update(claim_status="unverified")),
                           "malformed-reply")
        self.assertRefused(mutate(valid("repair", TE), lambda p: p.update(claim_status="unverified")),
                           "malformed-reply")  # block is needed on tool-execution
        self.assertRefused(mutate(valid("pass"), lambda p: p.update(claims=[{"id": "a", "status": "unverified"}])),
                           "malformed-reply")
        self.assertRefused(mutate(valid("escalate", TE), lambda p: p.update(claims=[{"id": "a", "status": "unverified"}])),
                           "malformed-reply")
        self.assertTrue(vc.check_payload(mutate(valid("repair", PR), lambda p: p.update(claim_status="unverified"))).ok)
        self.assertTrue(vc.check_payload(mutate(valid("block", TE), lambda p: p.update(claim_status="unverified"))).ok)

    def test_step5_missing_precondition_needs_unverified(self):
        bad = mutate(vc.make_result(PR, [vc.MISSING_PRECONDITION], claim_status="unverified"),
                     lambda p: p.update(claim_status="observed"))
        self.assertRefused(bad, "malformed-reply", "missing-precondition-needs-unverified")
        bad = mutate(vc.make_result(PR, [vc.MISSING_PRECONDITION], claim_status="unverified"),
                     lambda p: p.pop("claim_status"))
        self.assertRefused(bad, "malformed-reply")

    def test_step5_quarantine_rule(self):
        self.assertRefused(mutate(valid("block", TE), lambda p: p.update(quarantined=True, claim_status="unverified")),
                           "malformed-reply", "quarantine-not-allowed")
        self.assertRefused(mutate(valid("block", PR), lambda p: p.update(quarantined=True, claim_status="cited")),
                           "malformed-reply", "quarantine-not-allowed")
        self.assertRefused(mutate(valid("pass", PR), lambda p: p.update(quarantined=True)), "malformed-reply")
        self.assertTrue(vc.check_payload(
            mutate(valid("block", PR), lambda p: p.update(quarantined=True, claim_status="unverified"))).ok)

    def test_step5_failure_codes_name_their_mode_r4(self):
        base = vc.fail_closed("timeout", PR)
        self.assertRefused(mutate(base, lambda p: p.pop("failure_mode")), "malformed-reply", "failure-code-without-mode")
        self.assertRefused(mutate(base, lambda p: p.update(failure_mode="unknown-schema-or-version", quarantined=False)),
                           "malformed-reply")
        unknown = vc.fail_closed("unknown-schema-or-version", PR)
        self.assertRefused(mutate(unknown, lambda p: p.update(failure_mode="timeout", quarantined=True)),
                           "malformed-reply")
        self.assertRefused(mutate(unknown, lambda p: p.pop("failure_mode")), "malformed-reply")

    def test_step5_a_named_failure_mode_r5(self):
        base = vc.fail_closed("timeout", PR)
        self.assertRefused(mutate(base, lambda p: p.update(quarantined=False)), "malformed-reply",
                           "failure-quarantine-mismatch")
        self.assertRefused(mutate(base, lambda p: p.update(claim_status="cited")), "malformed-reply")
        self.assertRefused(mutate(base, lambda p: p.pop("claim_status")), "malformed-reply")
        self.assertRefused(mutate(base, lambda p: p.update(violations=[vc.violation(vc.INVENTED_CONFIG_KEY)])),
                           "malformed-reply", "failure-code-missing")
        self.assertRefused(mutate(vc.fail_closed("timeout", TE), lambda p: p.update(quarantined=True)),
                           "malformed-reply")
        self.assertRefused(mutate(vc.fail_closed("unknown-schema-or-version", PR), lambda p: p.update(quarantined=True)),
                           "malformed-reply", "failure-quarantine-mismatch")
        low = mutate(vc.fail_closed("timeout", TE), lambda p: p.update(verdict="repair", deterministic_verdict="repair"))
        self.assertRefused(low, "malformed-reply")
        # Other violations beside the failure code are allowed when R9 holds.
        extra = mutate(vc.fail_closed("timeout", PR), lambda p: p["violations"].append(vc.violation(vc.INVENTED_CONFIG_KEY)))
        self.assertTrue(vc.check_payload(extra).ok)

    def test_step5_claims(self):
        base = valid("pass")
        cases = {
            "duplicate id": [{"id": "a", "status": "cited"}, {"id": "a", "status": "observed"}],
            "derived_from on a cited claim": [{"id": "a", "status": "cited"},
                                              {"id": "b", "status": "cited", "derived_from": ["a"]}],
            "inferred without basis": [{"id": "a", "status": "inferred"}],
            "inferred from unknown": [{"id": "a", "status": "inferred", "derived_from": ["zz"]}],
            "inferred from unverified": [{"id": "a", "status": "unverified"},
                                         {"id": "b", "status": "inferred", "derived_from": ["a"]}],
            "derivation loop": [{"id": "a", "status": "inferred", "derived_from": ["b"]},
                                {"id": "b", "status": "inferred", "derived_from": ["a"]}],
        }
        for name, claims in cases.items():
            with self.subTest(name):
                bad = mutate(base, lambda p, c=claims: p.update(claims=c, claim_status="cited"))
                self.assertRefused(bad, "malformed-reply")


class ResolveReplyTests(unittest.TestCase):
    def test_valid_stays_equal_and_is_a_plain_copy(self):
        payload = valid("repair")
        out = vc.resolve_reply(payload, PR)
        self.assertEqual(out, payload)
        self.assertIsNot(out, payload)
        self.assertIsNot(out["violations"], payload["violations"])
        self.assertIsNot(out["violations"][0], payload["violations"][0])
        out["violations"][0]["code"] = "changed"
        self.assertEqual(payload["violations"][0]["code"], vc.OWNERSHIP_VIOLATION)

    def test_subclasses_come_back_plain(self):
        class D(dict):
            pass

        class L(list):
            pass

        class S(str):
            pass

        payload = D(valid("repair"))
        payload["violations"] = L(payload["violations"])
        payload["violations"][0] = D(payload["violations"][0])
        payload["verdict"] = S("repair")
        out = vc.resolve_reply(payload, PR)
        self.assertEqual(out, valid("repair"))
        self.assertIs(type(out), dict)
        self.assertIs(type(out["violations"]), list)
        self.assertIs(type(out["violations"][0]), dict)
        self.assertIs(type(out["verdict"]), str)

    def test_gate_mismatch_fails_closed_as_malformed(self):
        self.assertEqual(vc.resolve_reply(valid("pass", TE), PR), vc.fail_closed("malformed-reply", PR))
        self.assertEqual(vc.resolve_reply(valid("pass", PR), TE), vc.fail_closed("malformed-reply", TE))
        # An unknown expected context is the strict one.
        self.assertEqual(vc.resolve_reply(valid("pass", PR), None), vc.fail_closed("malformed-reply", TE))
        self.assertEqual(vc.resolve_reply(valid("pass", TE), None), valid("pass", TE))

    def test_wrong_digest_and_version(self):
        other = mutate(valid("pass"), lambda p: p.update(bundle_digest="sha256:" + "1" * 64))
        self.assertEqual(vc.resolve_reply(other, PR), vc.fail_closed("unknown-schema-or-version", PR))
        old = mutate(valid("pass"), lambda p: p.update(contract_version="0.2.0"))
        self.assertEqual(vc.resolve_reply(old, TE), vc.fail_closed("unknown-schema-or-version", TE))
        self.assertEqual(vc.resolve_reply(valid("pass"), PR, expected_digest="nonsense"),
                         vc.fail_closed("unknown-schema-or-version", PR))

    def test_never_raises_on_odd_inputs(self):
        class Boom:
            def __getitem__(self, key):
                raise RuntimeError("boom")

            def get(self, *args):
                raise RuntimeError("boom")

            def __iter__(self):
                raise RuntimeError("boom")

        class BoomDict(dict):
            def get(self, *args):
                raise RuntimeError("boom")

            def __getitem__(self, key):
                raise RuntimeError("boom")

        class BoomContext:
            def __eq__(self, other):
                raise RuntimeError("boom")

            __hash__ = None

        cyc = {}
        cyc["violations"] = [cyc]
        cyc["contract_version"] = "0.3.0"
        deep = current = []
        for _ in range(5000):
            nxt = []
            current.append(nxt)
            current = nxt
        for odd in (None, [], "x", 3, 1.5, b"x", object(), Boom(), BoomDict(valid("pass")), cyc, deep, {1: 2},
                    {"contract_version": deep}, float("nan")):
            for context in (PR, TE, None, BoomContext(), 3):
                out = vc.resolve_reply(odd, context)
                self.assertTrue(vc.check_payload(out).ok)
                self.assertNotEqual(out["verdict"], "pass")

    def test_unverified_verdict_fails_closed(self):
        bad = mutate(valid("repair"), lambda p: p.update(verdict="unverified"))
        self.assertEqual(vc.resolve_reply(bad, PR), vc.fail_closed("malformed-reply", PR))


class CombineTests(unittest.TestCase):
    def test_strictest_verdict_wins(self):
        for kinds, expected in ((("pass", "repair"), "repair"), (("escalate", "block"), "block"),
                                (("pass", "escalate"), "escalate"), (("pass", "pass"), "pass"),
                                (("repair", "escalate", "block"), "block")):
            for context in (TE, PR):
                out = vc.combine(*[valid(k, context) for k in kinds])
                with self.subTest(kinds=kinds, context=context):
                    self.assertEqual(out["verdict"], expected)
                    self.assertTrue(vc.check_payload(out).ok)

    def test_violations_joined_in_order_without_exact_duplicates(self):
        a, b = valid("escalate"), valid("repair")
        out = vc.combine(a, b, a)
        self.assertEqual([v["code"] for v in out["violations"]], [vc.INVENTED_CONFIG_KEY, vc.OWNERSHIP_VIOLATION])

    def test_failure_payload_never_lowers_a_block(self):
        for context in (TE, PR):
            block = valid("block", context)
            for mode in vc.FAILURE_MODES:
                for first, second in ((block, vc.fail_closed(mode, context)), (vc.fail_closed(mode, context), block)):
                    out = vc.combine(first, second)
                    with self.subTest(context=context, mode=mode):
                        self.assertEqual(out["verdict"], "block")
                        self.assertTrue(vc.check_payload(out).ok)
                        self.assertIn(vc.FORBIDDEN_OPERATION, [v["code"] for v in out["violations"]])
        out = vc.combine(valid("block", PR), vc.fail_closed("timeout", PR))
        self.assertEqual(out["failure_mode"], "timeout")
        self.assertIs(out["quarantined"], True)

    def test_a_quarantined_block_is_not_lowered_by_a_failure_that_forbids_quarantine(self):
        # fail_closed_final(block on a proposal) is quarantined; unknown-schema-or-version requires quarantined false.
        quarantined_block = vc.make_result(PR, [vc.FORBIDDEN_OPERATION], claim_status="unverified", quarantined=True)
        self.assertIs(quarantined_block["quarantined"], True)
        for failure in (vc.fail_closed("unknown-schema-or-version", PR), vc.fail_closed("timeout", PR)):
            for first, second in ((quarantined_block, failure), (failure, quarantined_block)):
                out = vc.combine(first, second)
                self.assertEqual(out["verdict"], "block")
                self.assertTrue(vc.check_payload(out).ok)
                self.assertIn(vc.FORBIDDEN_OPERATION, [v["code"] for v in out["violations"]])

    def test_unverified_and_quarantine_carry_over(self):
        mp = vc.make_result(PR, [vc.MISSING_PRECONDITION], claim_status="unverified")
        out = vc.combine(valid("pass", PR), mp)
        self.assertEqual((out["claim_status"], out["verdict"]), ("unverified", "repair"))
        self.assertFalse(out["quarantined"])
        quarantined = vc.fail_closed("malformed-reply", PR)
        out = vc.combine(valid("pass", PR), quarantined)
        self.assertEqual(out["claim_status"], "unverified")
        self.assertIs(out["quarantined"], True)
        self.assertTrue(vc.check_payload(out).ok)
        # With nothing unverified: observed when any input is observed, else the first input's.
        out = vc.combine(valid("escalate", PR), valid("pass", PR))
        self.assertEqual(out["claim_status"], "observed")
        cited_block, cited_escalate = valid("block", PR), valid("escalate", PR)
        out = vc.combine(cited_block, cited_escalate)
        self.assertEqual(out["claim_status"], "cited")
        inferred = vc.make_result(PR, [vc.INVENTED_CONFIG_KEY], claim_status="inferred")
        self.assertEqual(vc.combine(inferred, cited_escalate)["claim_status"], "inferred")
        self.assertEqual(vc.combine(cited_escalate, inferred)["claim_status"], "cited")
        self.assertEqual(vc.combine(cited_escalate, inferred, valid("pass", PR))["claim_status"], "observed")
        self.assertEqual(vc.combine(valid("pass", PR), mp)["claim_status"], "unverified")

    def test_two_failure_modes_stay_valid(self):
        out = vc.combine(vc.fail_closed("timeout", PR), vc.fail_closed("unknown-schema-or-version", PR))
        self.assertTrue(vc.check_payload(out).ok)
        self.assertEqual(out["verdict"], "repair")
        self.assertEqual(out["claim_status"], "unverified")
        out = vc.combine(vc.fail_closed("timeout", TE), vc.fail_closed("verifier-unreachable", TE))
        self.assertEqual((out["failure_mode"], out["verdict"]), ("timeout", "block"))

    def test_judge_escalation_carries_over(self):
        escalated = mutate(valid("pass"), lambda p: p.update(verdict="escalate", judge={"action": "escalate"}))
        out = vc.combine(escalated, valid("pass"))
        self.assertEqual(out["verdict"], "escalate")
        self.assertTrue(vc.check_payload(out).ok)

    def test_mixed_contexts_and_invalid_inputs_fail_closed(self):
        self.assertEqual(vc.combine(valid("pass", PR), valid("pass", TE)), vc.fail_closed("malformed-reply", TE))
        self.assertEqual(vc.combine(valid("pass", PR), {"x": 1}), vc.fail_closed("malformed-reply", TE))  # no context: strict
        self.assertEqual(vc.combine(valid("pass", TE), None), vc.fail_closed("malformed-reply", TE))
        self.assertEqual(vc.combine(valid("pass", PR), "x"), vc.fail_closed("malformed-reply", PR))
        bad = mutate(valid("block", TE), lambda p: p.update(verdict="unverified"))
        self.assertEqual(vc.combine(valid("pass", TE), bad), vc.fail_closed("malformed-reply", TE))

    def test_a_redirect_is_dropped_beside_a_forbidden_operation(self):
        out = vc.combine(valid("repair", PR), valid("block", PR))
        self.assertTrue(vc.check_payload(out).ok)
        self.assertTrue(all("redirect_target" not in v for v in out["violations"]))
        self.assertEqual([v["code"] for v in out["violations"]], [vc.OWNERSHIP_VIOLATION, vc.FORBIDDEN_OPERATION])
        out = vc.combine(valid("repair", PR), valid("escalate", PR))
        self.assertEqual(out["violations"][0]["redirect_target"], "ksre:resource/example")

    def test_no_input_raises(self):
        with self.assertRaises(ValueError):
            vc.combine()

    def test_inputs_are_not_mutated(self):
        a, b = valid("escalate"), valid("repair")
        before = copy.deepcopy((a, b))
        out = vc.combine(a, b)
        out["violations"][0]["code"] = "changed"
        self.assertEqual((a, b), before)


class RetryDecisionTests(unittest.TestCase):
    def test_every_row(self):
        self.assertEqual(vc.retry_decision(valid("pass")), (False, "pass"))
        self.assertEqual(vc.retry_decision(valid("pass", TE)), (False, "pass"))
        self.assertEqual(vc.retry_decision(valid("repair")), (True, "repair"))
        self.assertEqual(vc.retry_decision(valid("repair", TE)), (True, "repair"))
        self.assertEqual(vc.retry_decision(valid("escalate")), (False, "escalate"))
        self.assertEqual(vc.retry_decision(valid("block")), (False, "hard_block"))
        secret = vc.make_result(PR, [vc.SECRET_EXPOSURE], claim_status="unverified")
        self.assertEqual(secret["verdict"], "block")  # a repair cannot carry secret-exposure
        self.assertEqual(vc.retry_decision(secret), (False, "secret"))
        both = vc.make_result(TE, [vc.FORBIDDEN_OPERATION, vc.SECRET_EXPOSURE], claim_status="unverified")
        self.assertEqual(vc.retry_decision(both), (False, "secret"))
        self.assertEqual(vc.RETRY_REASONS, ("pass", "verifier_failure", "secret", "hard_block", "escalate",
                                            "budget_exhausted", "repair", "no_feedback"))
        self.assertEqual(vc.NO_FEEDBACK, "no_feedback")

    def test_budget(self):
        self.assertEqual(vc.retry_decision(valid("repair"), retries_used=1), (False, "budget_exhausted"))
        self.assertEqual(vc.retry_decision(valid("repair"), retries_used=0, max_retries=0), (False, "budget_exhausted"))
        self.assertEqual(vc.retry_decision(valid("repair"), retries_used=0, max_retries=1), (True, "repair"))
        for bad in (2, -1, True, 1.0, None):
            with self.assertRaises(ValueError):
                vc.retry_decision(valid("repair"), max_retries=bad)
        for bad in (-1, True, "0", None):
            with self.assertRaises(ValueError):
                vc.retry_decision(valid("repair"), retries_used=bad)

    def test_a_failed_verification_is_not_retried(self):
        failure = vc.fail_closed("timeout", PR)
        self.assertEqual(failure["verdict"], "repair")
        self.assertEqual(vc.retry_decision(failure), (False, "verifier_failure"))
        for mode in vc.FAILURE_MODES:
            self.assertEqual(vc.retry_decision(vc.fail_closed(mode, PR)), (False, "verifier_failure"))
            # On tool-execution a failure payload is a block, and a block is read before a failure mode.
            self.assertEqual(vc.retry_decision(vc.fail_closed(mode, TE)), (False, "hard_block"))
        # A result that was already failed closed (quarantined, no failure mode) is out of budget.
        quarantined = mutate(valid("repair"), lambda p: p.update(quarantined=True, claim_status="unverified"))
        self.assertEqual(vc.retry_decision(quarantined), (False, "budget_exhausted"))
        self.assertEqual(vc.retry_decision(vc.fail_closed_final(valid("repair", PR))), (False, "budget_exhausted"))

    def test_the_documented_order_first_match_wins(self):
        failure_with_secret = vc.fail_closed("timeout", PR)
        failure_with_secret["violations"].append(vc.violation(vc.SECRET_EXPOSURE))
        failure_with_secret["verdict"] = failure_with_secret["deterministic_verdict"] = "block"
        self.assertTrue(vc.check_payload(failure_with_secret).ok)
        self.assertEqual(vc.retry_decision(failure_with_secret), (False, "secret"))
        failure_with_block = vc.fail_closed("timeout", PR)
        failure_with_block["violations"].append(vc.violation(vc.FORBIDDEN_OPERATION))
        failure_with_block["verdict"] = failure_with_block["deterministic_verdict"] = "block"
        self.assertEqual(vc.retry_decision(failure_with_block), (False, "hard_block"))
        # failure mode before escalate; escalate before the quarantine flag; quarantine before the budget.
        failure_escalate = vc.fail_closed("timeout", PR)
        self.assertEqual(vc.retry_decision(failure_escalate, retries_used=0), (False, "verifier_failure"))
        self.assertEqual(vc.retry_decision(valid("escalate"), retries_used=1), (False, "escalate"))
        quarantined = mutate(valid("repair"), lambda p: p.update(quarantined=True, claim_status="unverified"))
        self.assertEqual(vc.retry_decision(quarantined, retries_used=0), (False, "budget_exhausted"))

    def test_no_feedback_is_never_returned(self):
        payloads = [valid(k, c) for k in ("pass", "escalate", "repair", "block") for c in (TE, PR)]
        payloads += [vc.fail_closed(m, c) for m in vc.FAILURE_MODES for c in (TE, PR)] + [None, {}, []]
        for payload in payloads:
            for used in (0, 1):
                for budget in (0, 1):
                    self.assertNotEqual(vc.retry_decision(payload, retries_used=used, max_retries=budget).reason,
                                        vc.NO_FEEDBACK)

    def test_invalid_payload_is_a_verifier_failure(self):
        for bad in (None, [], {}, mutate(valid("repair"), lambda p: p.update(verdict="unverified")),
                    mutate(valid("repair"), lambda p: p.update(extra=1))):
            self.assertEqual(vc.retry_decision(bad), (False, "verifier_failure"))

    def test_order_sensitive_cases(self):
        # A pass is a pass even when retries are used up.
        self.assertEqual(vc.retry_decision(valid("pass"), retries_used=5), (False, "pass"))
        # A failure of a proposal wins over the budget; on tool-execution it is a block and reads as one.
        self.assertEqual(vc.retry_decision(vc.fail_closed("timeout", PR), retries_used=1), (False, "verifier_failure"))
        self.assertEqual(vc.retry_decision(vc.fail_closed("timeout", TE), retries_used=1), (False, "hard_block"))
        # A block with retries left is still a hard block.
        self.assertEqual(vc.retry_decision(valid("block"), retries_used=0), (False, "hard_block"))
        # A mixed result: repair-level ownership plus a secret is block, and reads as secret.
        mixed = vc.make_result(PR, [vc.OWNERSHIP_VIOLATION, vc.SECRET_EXPOSURE], claim_status="unverified")
        self.assertEqual(vc.retry_decision(mixed), (False, "secret"))


class FailClosedFinalTests(unittest.TestCase):
    def failure_payloads(self):
        return [vc.fail_closed(mode, context) for mode in vc.FAILURE_MODES for context in (TE, PR)]

    def test_repair_on_a_proposal_becomes_unverified_and_quarantined(self):
        out = vc.fail_closed_final(valid("repair", PR))
        self.assertEqual((out["verdict"], out["claim_status"], out["quarantined"]), ("repair", "unverified", True))
        self.assertEqual(out["violations"], valid("repair", PR)["violations"])
        self.assertTrue(vc.check_payload(out).ok)

    def test_repair_on_tool_execution_is_raised_to_block_and_not_quarantined(self):
        out = vc.fail_closed_final(valid("repair", TE))
        self.assertEqual((out["verdict"], out["deterministic_verdict"], out["claim_status"]), ("block", "block", "unverified"))
        self.assertIs(out["quarantined"], False)
        self.assertEqual(out["violations"], valid("repair", TE)["violations"])
        self.assertTrue(vc.check_payload(out).ok)

    def test_block_and_escalate_are_unchanged_copies(self):
        for kind in ("block", "escalate"):
            for context in (TE, PR):
                payload = valid(kind, context)
                out = vc.fail_closed_final(payload)
                with self.subTest(kind=kind, context=context):
                    self.assertEqual(out, payload)
                    self.assertIsNot(out, payload)
                    self.assertEqual(out["claim_status"], "cited")
                    self.assertIs(out["quarantined"], False)
                    self.assertTrue(vc.check_payload(out).ok)

    def test_a_judge_escalated_pass_is_unchanged(self):
        escalated = mutate(valid("pass", PR), lambda p: p.update(verdict="escalate", judge={"action": "escalate"}))
        self.assertTrue(vc.check_payload(escalated).ok)
        self.assertEqual(vc.fail_closed_final(escalated), escalated)

    def test_pass_is_unchanged_and_a_copy(self):
        payload = valid("pass")
        out = vc.fail_closed_final(payload)
        self.assertEqual(out, payload)
        self.assertIsNot(out, payload)

    def test_a_payload_that_names_a_failure_mode_is_unchanged(self):
        for payload in self.failure_payloads():
            out = vc.fail_closed_final(payload)
            with self.subTest(mode=payload["failure_mode"], context=payload["gate_context"]):
                self.assertEqual(out, payload)
                self.assertIsNot(out, payload)
                self.assertTrue(vc.check_payload(out).ok)
        # The flag stays what the mode says: unknown-schema-or-version is never quarantined.
        out = vc.fail_closed_final(vc.fail_closed("unknown-schema-or-version", PR))
        self.assertIs(out["quarantined"], False)
        out = vc.fail_closed_final(vc.fail_closed("timeout", PR))
        self.assertIs(out["quarantined"], True)

    def test_a_repair_that_carries_a_failure_mode_besides_other_violations_is_unchanged(self):
        payload = vc.fail_closed("timeout", PR)
        payload["violations"].append(vc.violation(vc.INVENTED_CONFIG_KEY))
        self.assertTrue(vc.check_payload(payload).ok)
        self.assertEqual(vc.fail_closed_final(payload), payload)

    def test_invalid_payload_fails_closed(self):
        self.assertEqual(vc.fail_closed_final(None), vc.fail_closed("malformed-reply", TE))
        bad = mutate(valid("repair", PR), lambda p: p.update(verdict="unverified"))
        self.assertEqual(vc.fail_closed_final(bad), vc.fail_closed("malformed-reply", PR))
        bad = mutate(valid("repair", TE), lambda p: p.update(extra=1))
        self.assertEqual(vc.fail_closed_final(bad), vc.fail_closed("malformed-reply", TE))

    def test_every_payload_kind_gives_a_valid_result_and_the_input_is_not_mutated(self):
        payloads = [valid(k, c) for k in ("pass", "escalate", "repair", "block") for c in (TE, PR)]
        payloads += self.failure_payloads()
        payloads += [vc.make_result(c, [vc.MISSING_PRECONDITION], claim_status="unverified") for c in (TE, PR)]
        payloads += [vc.make_result(PR, [vc.SECRET_EXPOSURE], claim_status="unverified", quarantined=True)]
        for payload in payloads:
            before = copy.deepcopy(payload)
            out = vc.fail_closed_final(payload)
            with self.subTest(verdict=payload["verdict"], context=payload["gate_context"],
                              mode=payload.get("failure_mode")):
                self.assertEqual(payload, before)
                self.assertTrue(vc.check_payload(out).ok)
                self.assertEqual(vc.fail_closed_final(out), out)  # idempotent
                if payload["verdict"] == "repair" and "failure_mode" not in payload:
                    self.assertEqual(out["claim_status"], "unverified")
                else:
                    self.assertEqual(out, payload)


class IntendedDifferencesTests(unittest.TestCase):
    """The five local differences from the ontology package that the module docstring names."""

    def test_contract_version_needs_exact_equality(self):
        for version in ("0.3.1", "0.3.9", "0.4.0", "1.0.0", "0.2.0"):
            payload = mutate(valid("pass"), lambda p, v=version: p.update(contract_version=v))
            check = vc.check_payload(payload)
            self.assertFalse(check.ok, version)
            self.assertEqual(check.failure_mode, "unknown-schema-or-version", version)
            self.assertEqual(vc.resolve_reply(payload, PR), vc.fail_closed("unknown-schema-or-version", PR))
        self.assertTrue(vc.check_payload(valid("pass")).ok)

    def test_a_config_invariant_id_as_a_code_is_refused(self):
        payload = valid("escalate")
        payload["violations"][0]["code"] = CONFIG_INVARIANT_ID
        check = vc.check_payload(payload)
        self.assertFalse(check.ok)
        self.assertEqual(check.failure_mode, "malformed-reply")
        with self.assertRaises(ValueError):
            vc.violation(CONFIG_INVARIANT_ID)
        with self.assertRaises(ValueError):
            vc.required_verdict(CONFIG_INVARIANT_ID, PR)
        # The same id as the RULE of a violation is fine.
        ok = vc.make_result(PR, [vc.violation(vc.INVENTED_CONFIG_KEY, rule=CONFIG_INVARIANT_ID)], claim_status="cited")
        self.assertTrue(vc.check_payload(ok).ok)

    def test_combine_keeps_a_claim_status_and_never_lowers_a_block(self):
        out = vc.combine(valid("escalate", PR), valid("escalate", PR))
        self.assertEqual(out["claim_status"], "cited")  # the package would omit it
        for context in (TE, PR):
            block = valid("block", context)
            for failure in self.failures(context):
                for pair in ((block, failure), (failure, block)):
                    out = vc.combine(*pair)
                    self.assertEqual(out["verdict"], "block")
                    self.assertTrue(vc.check_payload(out).ok)

    @staticmethod
    def failures(context):
        return [vc.fail_closed(mode, context) for mode in vc.FAILURE_MODES]

    def test_an_id_that_ends_in_a_newline_is_refused(self):
        good = vc.make_result(PR, [vc.violation(vc.INVENTED_CONFIG_KEY, rule="verifier:rule/example")], claim_status="cited")
        self.assertTrue(vc.check_payload(good).ok)
        for member, value in (("rule", "verifier:rule/example\n"), ("code", vc.INVENTED_CONFIG_KEY + "\n"),
                              ("category", vc.INVENTED_CONFIG_KEY + "\n")):
            payload = mutate(good, lambda p, m=member, v=value: p["violations"][0].update({m: v}))
            check = vc.check_payload(payload)
            self.assertFalse(check.ok, member)
            self.assertEqual(check.failure_mode, "malformed-reply", member)
        with self.assertRaises(ValueError):
            vc.make_result(PR, [vc.violation(vc.INVENTED_CONFIG_KEY, rule="verifier:rule/example\n")], claim_status="cited")

    def test_a_payload_without_a_bundle_digest_is_refused_by_default(self):
        payload = mutate(valid("pass"), lambda p: p.pop("bundle_digest"))
        check = vc.check_payload(payload)
        self.assertFalse(check.ok)
        self.assertEqual((check.failure_mode, check.problems), ("unknown-schema-or-version", ("digest-mismatch",)))
        self.assertEqual(vc.resolve_reply(payload, PR), vc.fail_closed("unknown-schema-or-version", PR))
        self.assertTrue(vc.check_payload(payload, expected_digest=None).ok)   # only an explicit None skips the pin

    def test_the_docstring_names_the_five(self):
        flat = " ".join(vc.__doc__.split())
        for words in ("0.3.x", "config-invariant/...", "never lowers a block", "ends in a newline", "`expected_digest` defaults to the pin"):
            self.assertIn(words, flat)


class SummaryTests(unittest.TestCase):
    def test_view_of_a_repair_with_a_redirect(self):
        view = vc.summary(valid("repair", PR))
        self.assertEqual(view, {
            "contract_version": "0.3.0", "gate_context": "proposal", "verdict": "repair",
            "violation_codes": [vc.OWNERSHIP_VIOLATION], "rules": ["ksre:ownership-invariant/R3"],
            "claim_status": "observed", "quarantined": False, "failure_mode": None,
            "redirect_target": "ksre:resource/example",
        })

    def test_view_of_a_pass_and_a_failure(self):
        view = vc.summary(valid("pass", TE))
        self.assertEqual((view["violation_codes"], view["rules"], view["redirect_target"]), ([], [], None))
        view = vc.summary(vc.fail_closed("timeout", PR))
        self.assertEqual((view["failure_mode"], view["quarantined"], view["claim_status"]), ("timeout", True, "unverified"))
        self.assertEqual(view["rules"], [])

    def test_redirect_target_needs_exactly_one(self):
        a = vc.violation(vc.OWNERSHIP_VIOLATION, redirect_target="ksre:resource/a")
        b = vc.violation(vc.OWNERSHIP_VIOLATION, redirect_target="ksre:resource/b")
        payload = vc.make_result(PR, [a, b], claim_status="observed")
        self.assertIsNone(vc.summary(payload)["redirect_target"])

    def test_json_ready_and_invalid_input(self):
        import json
        json.dumps(vc.summary(valid("repair")))
        view = vc.summary(None)
        self.assertEqual(view["verdict"], "block")
        self.assertEqual(view["failure_mode"], "malformed-reply")


class MergeSummariesTests(unittest.TestCase):
    """merge_summaries never raises, whatever it is given."""

    @staticmethod
    def view(verdict="repair", **over):
        base = {"contract_version": vc.CONTRACT_VERSION, "gate_context": PR, "verdict": verdict, "violation_codes": [],
                "rules": [], "claim_status": "cited", "quarantined": False, "failure_mode": None, "redirect_target": None}
        base.update(over)
        return base

    def test_odd_inputs_never_raise_and_keep_the_stricter_usable_side(self):
        usable = self.view("repair", violation_codes=[vc.MISSING_PRECONDITION], rules=["gate:rule/x"], claim_status="unverified")
        odd = [("codes as a string", self.view("block", violation_codes="invented-config-key")),
               ("codes as a number", self.view("block", violation_codes=3)),
               ("codes as a dict", self.view("block", violation_codes={"a": 1})),
               ("codes holding a dict", self.view("block", violation_codes=[{"a": 1}])),
               ("codes holding a number", self.view("block", violation_codes=[1])),
               ("codes holding a list", self.view("block", violation_codes=[[]])),
               ("rules as a string", self.view("block", rules="x")),
               ("rules as a dict", self.view("block", rules={"a": 1})),
               ("rules holding a dict", self.view("block", rules=[{}])),
               ("an unknown verdict word", self.view("maybe")),
               ("a verdict that is a list", self.view(["block"])),
               ("None", None), ("a string", "block"), ("a list", [1, 2]), ("an empty dict", {})]
        for name, bad in odd:
            for left, right in ((bad, usable), (usable, bad)):
                with self.subTest(case=name, bad_first=left is bad):
                    merged = vc.merge_summaries(left, right)
                    unreadable = vc.summary(vc.fail_closed(vc.MALFORMED_REPLY, PR))
                    self.assertEqual(merged, vc.merge_summaries(*((unreadable, usable) if left is bad else (usable, unreadable))))   # an unreadable side is a failed verification
                    self.assertEqual(merged["verdict"], vc.strictest(["repair", usable["verdict"]]))   # the failure's own verdict
                    self.assertEqual(merged["claim_status"], "unverified")   # unverified is not lost
                    self.assertEqual(merged["failure_mode"], "malformed-reply")
        for name, bad in odd:
            with self.subTest(case="two unusable " + name):
                other = vc.merge_summaries(bad, bad if name != "None" else None)
                self.assertEqual(other, vc.summary(vc.fail_closed(vc.MALFORMED_REPLY, PR)))

    def test_odd_members_of_a_usable_summary_never_raise(self):
        weird = [None, 0, 3, "", ["x"], {"a": 1}, [[]], object()]
        for field in ("claim_status", "quarantined", "failure_mode", "redirect_target"):
            for value in weird:
                with self.subTest(case=field + " " + type(value).__name__):
                    odd = self.view("block", **{field: value})
                    plain = self.view("repair", claim_status="cited")
                    for merged in (vc.merge_summaries(odd, plain), vc.merge_summaries(plain, odd)):
                        self.assertEqual(merged["verdict"], "block")
                        self.assertIsInstance(merged["violation_codes"], list)
                        self.assertTrue(merged["claim_status"] is None or isinstance(merged["claim_status"], str))
                        self.assertTrue(merged["redirect_target"] is None or isinstance(merged["redirect_target"], str))
                        self.assertTrue(merged["failure_mode"] is None or isinstance(merged["failure_mode"], str))
                        self.assertIsInstance(merged["quarantined"], bool)
        unverified = self.view("pass", claim_status="unverified")
        for value in weird:
            with self.subTest(case="unverified kept against " + type(value).__name__):
                for merged in (vc.merge_summaries(unverified, self.view("block", claim_status=value)),
                               vc.merge_summaries(self.view("block", claim_status=value), unverified)):
                    self.assertEqual((merged["verdict"], merged["claim_status"]), ("block", "unverified"))

    def test_a_pass_merged_with_an_unreadable_side_is_not_a_pass(self):
        passed = self.view("pass", claim_status="cited")
        for bad in (None, "x", {}, self.view("pass", violation_codes="x"), self.view("repair", rules=[{}])):
            for left, right in ((bad, passed), (passed, bad)):
                merged = vc.merge_summaries(left, right)
                self.assertNotEqual(merged["verdict"], "pass")
                self.assertEqual((merged["claim_status"], merged["quarantined"]), ("unverified", True))

    def test_a_block_with_malformed_codes_merged_with_a_pass_is_not_a_pass(self):
        blocked = self.view("block", violation_codes={"a": 1})
        for left, right in ((blocked, self.view("pass")), (self.view("pass"), blocked)):
            merged = vc.merge_summaries(left, right)   # the unreadable block counts as the failed verification: a repair
            self.assertNotEqual(merged["verdict"], "pass")
            self.assertEqual((merged["verdict"], merged["claim_status"], merged["failure_mode"]),
                             ("repair", "unverified", "malformed-reply"))

    def test_a_usable_block_stays_a_block_beside_an_unreadable_side(self):
        merged = vc.merge_summaries(self.view("block", violation_codes=["c"]), None)
        self.assertEqual((merged["verdict"], merged["violation_codes"]), ("block", ["c"] + merged["violation_codes"][1:]))

    def test_a_missing_or_none_list_member_is_an_empty_list(self):
        a = self.view("pass")
        del a["rules"]
        b = self.view("repair", violation_codes=None, rules=["gate:rule/x"])
        merged = vc.merge_summaries(a, b)
        self.assertEqual((merged["verdict"], merged["violation_codes"], merged["rules"]), ("repair", [], ["gate:rule/x"]))

    def test_the_union_keeps_order_and_the_strictest_verdict(self):
        a = self.view("repair", violation_codes=["c1", "c2"], rules=["r1"], redirect_target="t")
        b = self.view("block", violation_codes=["c2", "c3"], rules=["r1", "r2"], redirect_target="t", failure_mode="timeout",
                      quarantined=True)
        merged = vc.merge_summaries(a, b)
        self.assertEqual((merged["verdict"], merged["violation_codes"], merged["rules"]), ("block", ["c1", "c2", "c3"], ["r1", "r2"]))
        self.assertEqual((merged["redirect_target"], merged["failure_mode"], merged["quarantined"]), ("t", "timeout", True))
        self.assertEqual(a["violation_codes"], ["c1", "c2"])   # the inputs are left as they were


if __name__ == "__main__":
    unittest.main()
