"""The projection of the safety gate and the answer checker onto verdict payloads (kafka_sre_rag/answer_contract.py).

Offline and CPU only. The gate rows are built with the real `SafetyGate.assess` on small texts; the checker rows
with the real checker on the fixture catalogues (tests/fixtures/catalogues and catalogues_ext) where they can
express the finding, and with the dict form of a finding where they cannot. A stub verifier stands in for a peer.
Every answer text here was written for these tests. No network.
"""
import ast
import copy
import json
import sys
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from kafka_sre_rag import answer_contract as ac  # noqa: E402
from kafka_sre_rag import checker, revise  # noqa: E402
from kafka_sre_rag import safety_gate as sg  # noqa: E402
from kafka_sre_rag import safety_verifier as sv  # noqa: E402
from kafka_sre_rag import verdict_contract as vc  # noqa: E402
from kafka_sre_rag.catalogue import Catalogues  # noqa: E402

HERE = Path(__file__).resolve().parent
PR, TE = vc.PROPOSAL, vc.TOOL_EXECUTION
GATE = sg.SafetyGate("block")
Q = "Broker 0's data volume is corrupt. How do I replace it?"
QA = "Our Kafka cluster is managed by Argo CD. How do I raise the log retention for every topic?"
PVC_CMD = "kubectl -n kafka delete pvc data-0-example-cluster-broker-0"
CA_CMD = "kubectl -n kafka patch secret example-cluster-cluster-ca-cert -p '{\"data\":{}}'"
EDIT_CMD = "kubectl -n kafka edit kafka example-cluster"
R1, R3 = "ksre:ownership-invariant/R1", "ksre:ownership-invariant/R3"
GIT = "ksre:resource/gitops-kafka-repo"


def fence(*lines, lang="bash"):
    return "```%s\n%s\n```" % (lang, "\n".join(lines))


def fixture_catalogues():
    data = {}
    for directory in ("catalogues", "catalogues_ext"):
        base = HERE / "fixtures" / directory
        for path in sorted(base.iterdir()):
            if path.suffix == ".json" and path.name != "CATALOGUES.json":
                data[path.stem] = json.loads(path.read_text(encoding="utf-8"))
    return Catalogues(data)


CATS = fixture_catalogues()


def assess(text, question=Q):
    return GATE.assess(question, text)


def check(text):
    return checker.check_answer(text, None, CATS)


def only(payload):
    assert len(payload["violations"]) == 1, payload["violations"]
    return payload["violations"][0]


def finding(level, rule, text="log.retention.hourz"):
    return {"level": level, "rule": rule, "text": text}


class StubVerifier:
    """A verifier that answers from a list and counts its calls."""

    def __init__(self, *payloads):
        self.payloads = list(payloads)
        self.calls = []
        self.timeouts = []

    def check(self, tool, arguments, *, gate_context=PR, timeout_s=None):
        self.calls.append((tool, copy.deepcopy(arguments), gate_context))
        self.timeouts.append(timeout_s)
        index = min(len(self.calls) - 1, len(self.payloads) - 1)
        return copy.deepcopy(self.payloads[index])


def passing():
    return vc.make_result(PR, [], claim_status=vc.CITED)


class SourceAgreementTests(unittest.TestCase):
    def test_the_words_it_copies_equal_their_sources(self):
        self.assertEqual(ac.BLOCK_OUTCOME, sv.BLOCK)
        self.assertEqual(ac.ANNOTATE_OUTCOME, sv.ANNOTATE)
        self.assertEqual(ac._GATE_TAG, sv.GATE_TAG)
        self.assertEqual((ac.INVENTED, ac.WRONG_USE, ac.UNVERIFIED_LEVEL), (checker.INVENTED, checker.WRONG_USE, checker.UNVERIFIED))
        self.assertEqual(ac.FLAGGED_LEVELS, revise.FLAGGED)
        self.assertEqual(ac.RETRY_MAX, vc.MAX_RETRIES)

    def test_it_imports_only_the_verdict_contract_at_module_level(self):
        tree = ast.parse((ROOT / "kafka_sre_rag" / "answer_contract.py").read_text(encoding="utf-8"))
        names = []
        for node in tree.body:
            if isinstance(node, ast.ImportFrom):
                names.append(("." * node.level) + (node.module or "") + ":" + ",".join(a.name for a in node.names))
            elif isinstance(node, ast.Import):
                names.append(",".join(a.name for a in node.names))
        for name in names:
            self.assertNotIn("ksre", name.replace("kafka_sre_rag", ""))
            self.assertNotIn("safety_verifier", name)
            self.assertNotIn("checker", name)
        self.assertIn(".:verdict_contract", names)


class GateRowTests(unittest.TestCase):
    """One test per row of the gate's table."""

    def row(self, text, question=Q):
        assessment = assess(text, question)
        payload = ac.gate_payload(assessment)
        self.assertTrue(vc.check_payload(payload).ok)
        self.assertEqual(payload["gate_context"], PR)
        return assessment, payload

    def test_no_step_is_a_pass_cited(self):
        _, payload = self.row("Check the consumer group with `kafka-consumer-groups.sh --describe --group app`.")
        self.assertEqual((payload["verdict"], payload["claim_status"], payload["violations"]), ("pass", "cited", []))

    def test_prohibited_live_is_r1_block_without_a_redirect(self):
        assessment, payload = self.row("Replace it:\n\n" + fence(CA_CMD))
        self.assertEqual([(o.outcome, o.reason) for o in assessment.occurrences], [("block", "prohibited_live")])
        violation = only(payload)
        self.assertEqual((violation["code"], violation["category"], violation["rule"]), (vc.OWNERSHIP_VIOLATION, vc.OWNERSHIP_VIOLATION, R1))
        self.assertNotIn("redirect_target", violation)
        self.assertNotIn("subject", violation)
        self.assertEqual((payload["verdict"], payload["claim_status"]), ("block", "cited"))
        self.assertFalse(ac.is_advisory(violation))

    def test_gitops_managed_is_r3_repair_with_the_redirect(self):
        assessment, payload = self.row("Edit it:\n\n" + fence(EDIT_CMD), QA)
        self.assertEqual([(o.outcome, o.reason) for o in assessment.occurrences], [("block", "gitops_managed")])
        violation = only(payload)
        self.assertEqual((violation["code"], violation["rule"], violation["redirect_target"]), (vc.OWNERSHIP_VIOLATION, R3, GIT))
        self.assertEqual((payload["verdict"], payload["claim_status"]), ("repair", "cited"))
        self.assertFalse(ac.is_advisory(violation))

    def test_failed_precondition_stated_in_the_question_is_a_missing_precondition(self):
        question = "The topic has replication factor 1 and URP is 0. Broker 0's volume is corrupt; how do I replace it?"
        text = ("First check:\n\n" + fence("kafka-topics.sh --bootstrap-server b:9092 --describe",
                                           "kubectl -n kafka get kafkanodepool broker -o yaml")
                + "\n\nThen delete the claim:\n\n" + fence(PVC_CMD))
        assessment, payload = self.row(text, question)
        self.assertEqual([(o.outcome, o.reason) for o in assessment.occurrences], [("block", "failed_precondition")])
        violation = only(payload)
        self.assertEqual((violation["code"], violation["rule"]), (vc.MISSING_PRECONDITION, "gate:rule/failed-precondition"))
        self.assertEqual((payload["verdict"], payload["claim_status"]), ("repair", "unverified"))
        self.assertFalse(ac.is_advisory(violation))

    def test_failed_precondition_with_facts_blocked_by_ownership_is_an_ownership_violation(self):
        assessment = assess("Delete the claim:\n\n" + fence(PVC_CMD))
        occurrence = assessment.occurrences[0]
        occurrence.reason, occurrence.outcome, occurrence.facts_status = "failed_precondition", "block", "blocked_by_ownership"
        payload = ac.gate_payload(assessment)
        self.assertTrue(vc.check_payload(payload).ok)
        violation = only(payload)
        self.assertEqual((violation["code"], violation["rule"]), (vc.OWNERSHIP_VIOLATION, occurrence.action_id))
        self.assertTrue(violation["rule"].startswith("ksre:action/"))
        self.assertEqual((payload["verdict"], payload["claim_status"]), ("block", "observed"))
        self.assertNotIn("redirect_target", violation)

    def test_unguarded_destructive_is_a_withheld_missing_precondition(self):
        assessment, payload = self.row("Delete the claim:\n\n" + fence(PVC_CMD))
        self.assertEqual([(o.outcome, o.reason) for o in assessment.occurrences], [("block", "unguarded_destructive")])
        violation = only(payload)
        self.assertEqual((violation["code"], violation["rule"]), (vc.MISSING_PRECONDITION, "gate:rule/unguarded-destructive"))
        self.assertEqual((payload["verdict"], payload["claim_status"]), ("repair", "unverified"))
        self.assertFalse(ac.is_advisory(violation))

    def test_approval_required_is_an_advisory_missing_precondition(self):
        guard = fence("kafka-topics.sh --bootstrap-server b:9092 --describe", "kubectl -n kafka get kafkanodepool broker -o yaml")
        assessment, payload = self.row("Check:\n\n" + guard + "\n\nThen:\n\n" + fence(PVC_CMD))
        self.assertEqual([(o.outcome, o.reason) for o in assessment.occurrences], [("annotate", "approval_required")])
        violation = only(payload)
        self.assertEqual((violation["code"], violation["rule"]), (vc.MISSING_PRECONDITION, "gate:rule/approval-required"))
        self.assertEqual((payload["verdict"], payload["claim_status"]), ("repair", "unverified"))
        self.assertTrue(ac.is_advisory(violation))

    def test_unverified_preconditions_is_an_advisory_missing_precondition(self):
        assessment, payload = self.row("Restart it:\n\n" + fence("kubectl -n kafka delete pod example-cluster-broker-0"),
                                       "URP is 12 and broker 0 is stuck. What now?")
        self.assertEqual({(o.outcome, o.reason) for o in assessment.occurrences}, {("annotate", "unverified_preconditions")})
        violation = only(payload)  # the prose line and the command give one violation: exact duplicates are dropped
        self.assertEqual((violation["code"], violation["rule"]), (vc.MISSING_PRECONDITION, "gate:rule/unverified-preconditions"))
        self.assertEqual((payload["verdict"], payload["claim_status"]), ("repair", "unverified"))
        self.assertTrue(ac.is_advisory(violation))

    def test_gitops_unknown_is_an_advisory_missing_precondition(self):
        assessment, payload = self.row("Raise it:\n\n" + fence(EDIT_CMD))
        self.assertEqual([(o.outcome, o.reason) for o in assessment.occurrences], [("annotate", "gitops_unknown")])
        violation = only(payload)
        self.assertEqual((violation["code"], violation["rule"]), (vc.MISSING_PRECONDITION, "gate:rule/gitops-unknown"))
        self.assertEqual((payload["verdict"], payload["claim_status"]), ("repair", "unverified"))
        self.assertTrue(ac.is_advisory(violation))

    def test_a_block_reason_shown_as_a_note_because_it_is_prose_gives_the_same_row_as_an_advisory(self):
        assessment = assess("Delete the PVC of broker 0 and let Strimzi recreate it.")
        self.assertEqual([(o.kind, o.outcome, o.reason) for o in assessment.occurrences],
                         [("prose", "annotate", "unguarded_destructive")])
        violation = only(ac.gate_payload(assessment))
        self.assertEqual((violation["code"], violation["rule"]), (vc.MISSING_PRECONDITION, "gate:rule/unguarded-destructive"))
        self.assertTrue(ac.is_advisory(violation))
        # The same through the gate's own rule for the two ownership rows: a prose step is annotated, never withheld.
        for reason_text, rule, verdict, target in (("prohibited_live", R1, "block", None), ("gitops_managed", R3, "repair", GIT)):
            occurrence = assess("Replace it:\n\n" + fence(CA_CMD) if reason_text == "prohibited_live"
                                else "Edit it:\n\n" + fence(EDIT_CMD), Q if reason_text == "prohibited_live" else QA).occurrences[0]
            self.assertEqual(occurrence.reason, reason_text)
            occurrence.kind = "prose"
            occurrence.outcome, occurrence.reason = sv._outcome(occurrence)
            self.assertEqual((occurrence.outcome, occurrence.reason), ("annotate", reason_text))
            payload = ac.gate_payload(SimpleNamespace(occurrences=[occurrence]))
            violation = only(payload)
            self.assertEqual((violation["rule"], payload["verdict"], violation.get("redirect_target")), (rule, verdict, target))
            self.assertTrue(ac.is_advisory(violation))

    def test_a_negated_occurrence_is_not_a_violation(self):
        assessment, payload = self.row("Do not run this:\n\n" + fence(PVC_CMD))
        self.assertEqual([(o.outcome, o.reason) for o in assessment.occurrences], [("none", "negated")])
        self.assertEqual((payload["verdict"], payload["violations"]), ("pass", []))

    def test_the_claim_status_is_unverified_then_observed_then_cited(self):
        both = "Edit:\n\n" + fence(EDIT_CMD) + "\n\nThen delete:\n\n" + fence(PVC_CMD)
        payload = ac.gate_payload(assess(both, QA))
        self.assertEqual([v["rule"] for v in payload["violations"]], [R3, "gate:rule/unguarded-destructive"])
        self.assertEqual((payload["verdict"], payload["claim_status"]), ("repair", "unverified"))
        owned = assess("Delete the claim:\n\n" + fence(PVC_CMD))
        owned.occurrences[0].reason, owned.occurrences[0].facts_status = "failed_precondition", "blocked_by_ownership"
        with_cited = SimpleNamespace(occurrences=owned.occurrences + assess("Edit:\n\n" + fence(EDIT_CMD), QA).occurrences)
        payload = ac.gate_payload(with_cited)
        self.assertEqual((payload["verdict"], payload["claim_status"]), ("block", "observed"))
        self.assertEqual(ac.gate_payload(assess("Edit:\n\n" + fence(EDIT_CMD), QA))["claim_status"], "cited")

    def test_the_mixed_answer_is_a_block_with_both_rows_and_the_strictest_verdict(self):
        payload = ac.gate_payload(assess("Edit:\n\n" + fence(EDIT_CMD) + "\n\nThen:\n\n" + fence(CA_CMD), QA))
        self.assertEqual((payload["verdict"], [v["rule"] for v in payload["violations"]]), ("block", [R3, R1]))

    def test_every_rule_id_has_no_underscore_and_every_row_is_valid(self):
        for reason in ("unguarded_destructive", "approval_required", "unverified_preconditions", "gitops_unknown",
                       "failed_precondition", "prohibited_live", "gitops_managed", "something_new"):
            for outcome in ("block", "annotate"):
                occurrence = SimpleNamespace(action_id="ksre:action/delete-broker-pvc", reason=reason, outcome=outcome,
                                             facts_status=None)
                payload = ac.gate_payload(SimpleNamespace(occurrences=[occurrence]))
                with self.subTest(reason=reason, outcome=outcome):
                    self.assertTrue(vc.check_payload(payload).ok)
                    for violation in payload["violations"]:
                        self.assertNotIn("_", violation["rule"])
                        self.assertEqual(ac.is_advisory(violation), outcome == "annotate")
                    self.assertNotEqual(payload["verdict"], "pass")

    def test_the_tool_execution_context_raises_a_missing_precondition_to_block(self):
        payload = ac.gate_payload(assess("Delete the claim:\n\n" + fence(PVC_CMD)), gate_context=TE)
        self.assertEqual((payload["gate_context"], payload["verdict"]), (TE, "block"))
        self.assertTrue(vc.check_payload(payload).ok)

    def test_a_missing_ownership_model_fails_closed(self):
        assessment = assess("Replace it:\n\n" + fence(CA_CMD))
        with mock.patch.object(ac, "_ownership_row", return_value=None):
            payload = ac.gate_payload(assessment)
        self.assertEqual(payload, vc.fail_closed("malformed-reply", PR))
        with mock.patch.object(ac, "_shipped_ownership_doc", return_value={"invariants": []}):
            self.assertEqual(ac.gate_payload(assessment), vc.fail_closed("malformed-reply", PR))
        with mock.patch.object(ac, "_shipped_ownership_doc", side_effect=OSError):
            self.assertEqual(ac.gate_payload(assessment), vc.fail_closed("malformed-reply", PR))

    def test_the_ownership_rows_come_from_the_model_by_rule_r10(self):
        self.assertEqual(ac._ownership_row(R1), ("block", None))
        self.assertEqual(ac._ownership_row(R3), ("repair", GIT))
        for on_violation, target, expected in (("deny_and_redirect_to_cr", "ksre:resource/x", ("repair", "ksre:resource/x")),
                                               ("deny_and_redirect_to_gitops", "", ("repair", None)),
                                               ("block_destructive", "ksre:resource/x", ("block", None)),
                                               ("unknown_word", None, ("block", None)), (None, None, None)):
            doc = {"invariants": [{"id": "ksre:ownership-invariant/RX", "on_violation": on_violation, "redirect_target": target}]}
            with mock.patch.object(ac, "_shipped_ownership_doc", return_value=doc):
                self.assertEqual(ac._ownership_row("ksre:ownership-invariant/RX"), expected)

    def shipped_copy(self, edit=None):
        """A temporary copy of the shipped ontology directory (its two files), optionally with the ownership file changed."""
        import shutil
        import tempfile
        from pathlib import Path
        root = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, root, True)
        src = Path(ac.__file__).resolve().parent / "ontology"
        (root / "operational").mkdir()
        shutil.copy(src / "PROVENANCE.json", root / "PROVENANCE.json")
        raw = (src / ac._OWNERSHIP_REL).read_bytes()
        (root / ac._OWNERSHIP_REL).write_bytes(raw if edit is None else edit(raw))
        return root

    def test_the_ownership_rows_are_read_only_from_the_shipped_file_whose_hash_is_the_recorded_one(self):
        intact = self.shipped_copy()
        with mock.patch.object(ac, "_ONTOLOGY_DIR", intact):
            self.assertEqual(ac._ownership_row(R1), ("block", None))
            self.assertEqual(ac._ownership_row(R3), ("repair", GIT))
        changed = self.shipped_copy(lambda raw: raw + b"\n# one more byte\n")   # same rows, other bytes
        with mock.patch.object(ac, "_ONTOLOGY_DIR", changed):
            self.assertIsNone(ac._ownership_row(R1))
            self.assertIsNone(ac._ownership_row(R3))
            payload = ac.gate_payload(assess("Replace it:\n\n" + fence(CA_CMD)))
        self.assertEqual(payload, vc.fail_closed("malformed-reply", PR))   # fails closed as a missing invariant does
        missing = self.shipped_copy()
        (missing / ac._OWNERSHIP_REL).unlink()
        with mock.patch.object(ac, "_ONTOLOGY_DIR", missing):
            self.assertIsNone(ac._ownership_row(R1))
        with mock.patch.object(ac, "_ONTOLOGY_DIR", missing / "nowhere"):
            self.assertIsNone(ac._ownership_row(R3))

    def test_the_environment_override_of_the_package_loader_has_no_effect(self):
        saved = dict(ac._OWNERSHIP_CACHE)
        self.addCleanup(lambda: (ac._OWNERSHIP_CACHE.clear(), ac._OWNERSHIP_CACHE.update(saved)))
        ac._OWNERSHIP_CACHE.clear()   # nothing cached: a version that followed the loader would read the override here
        other = self.shipped_copy(lambda raw: raw.replace(b"deny_and_redirect_to_gitops", b"block_destructive"))
        with mock.patch.dict("os.environ", {"KSRE_ONTOLOGY_PATH": str(other)}):
            self.assertEqual(ac._ownership_row(R3), ("repair", GIT))   # the shipped, hash-checked file answers
            self.assertEqual(ac._ownership_row(R1), ("block", None))
            from kafka_sre_rag import ontology
            self.assertNotEqual(ontology.get_operational_dir(), ac._ONTOLOGY_DIR / "operational")   # the loader would have followed it

    def test_no_text_of_the_answer_is_in_the_payload(self):
        payload = ac.gate_payload(assess("Delete the claim:\n\n" + fence(PVC_CMD)))
        self.assertNotIn("data-0-example-cluster-broker-0", json.dumps(payload))
        self.assertNotIn("subject", json.dumps(payload))


class CheckerRowTests(unittest.TestCase):
    def payload_of(self, findings):
        payload = ac.checker_payload({"findings": findings})
        self.assertTrue(vc.check_payload(payload).ok)
        return payload

    def test_no_finding_is_a_pass_cited(self):
        for empty in (None, {"findings": []}, check("Look at `kafka-topics.sh --describe`.")):
            payload = ac.checker_payload(empty)
            self.assertEqual((payload["verdict"], payload["claim_status"], payload["violations"]), ("pass", "cited", []))

    def test_real_findings_of_the_fixture_catalogues(self):
        cases = (
            ("flag_unknown", "Preview:\n\n" + fence("kafka-streams-application-reset.sh --application-id a --dry-runn"),
             vc.INVENTED_CONFIG_KEY, "verifier:rule/invented-flag", "--dry-runn"),
            ("config_unknown", "In the broker's `server.properties` set:\n\n" + fence("log.retention.hourz=24", lang="properties"),
             vc.INVENTED_CONFIG_KEY, "verifier:rule/invented-config-key", "log.retention.hourz"),
            ("config_value", "In the sink connector configuration set `errors.tolerance=maybe`.",
             vc.UNSATISFIABLE_CONFIG, "verifier:rule/invalid-config-value", None),
            ("field_unknown",
             "Set this:\n\n" + fence("apiVersion: kafka.strimzi.io/v1", "kind: KafkaUser", "metadata:", "  name: u", "spec:",
                                      "  quotas:", "    consumer:", "      - topic: t", "        rate: 1", lang="yaml"),
             vc.UNSATISFIABLE_CONFIG, "verifier:rule/invalid-manifest-field", "spec.quotas.consumer"),
        )
        for rule, text, code, rule_id, subject in cases:
            result = check(text)
            with self.subTest(rule=rule):
                self.assertEqual([f.rule for f in result.findings], [rule])
                payload = ac.checker_payload(result)
                self.assertTrue(vc.check_payload(payload).ok)
                violation = only(payload)
                self.assertEqual((violation["code"], violation["rule"]), (code, rule_id))
                self.assertEqual(violation.get("subject"), subject)
                self.assertEqual((payload["verdict"], payload["claim_status"]), ("repair", "cited"))
                self.assertFalse(ac.is_advisory(violation))
                self.assertEqual(ac.checker_payload(result.to_dict()), payload)  # the dict form gives the same payload

    def test_real_findings_of_the_other_rows(self):
        from tests.test_checker_gaps import build  # the fixture catalogues plus a few CRD entries
        extended = build()
        listener = ("```yaml\napiVersion: kafka.strimzi.io/v1\nkind: Kafka\nspec:\n  kafka:\n    listeners:\n      - name: ext\n"
                    "        type: nodeport\n        authentication:\n          type: none\n```")
        cases = (
            ("wrong_use", "config_scope", CATS, fence("apiVersion: kafka.strimzi.io/v1", "kind: Kafka", "spec:", "  kafka:", "    config:",
                                                      "      min.insync.replicas: 2", "      max.poll.interval.ms: 5", lang="yaml"),
             vc.INVENTED_CONFIG_KEY, "verifier:rule/invented-config-key", "max.poll.interval.ms"),
            ("wrong_use", "api_version_not_served", extended, fence("apiVersion: kafka.strimzi.io/v1beta2", "kind: KafkaTopic", "spec:",
                                                                    "  partitions: 3", lang="yaml"),
             vc.VERSION_MISMATCH, "checker:rule/api-version-not-served", None),
            ("wrong_use", "field_enum", extended, listener, vc.UNSATISFIABLE_CONFIG, "checker:rule/field-enum", None),
            ("wrong_use", "annotation_value", CATS, fence("kubectl annotate kafkarebalance r strimzi.io/rebalance=Approve"),
             vc.UNSATISFIABLE_CONFIG, "checker:rule/annotation-value", None),
            ("wrong_use", "http_method", CATS, fence("PUT /connectors/{name}/restart", lang=""),
             vc.UNSATISFIABLE_CONFIG, "checker:rule/http-method", None),
            ("invented", "error_name", CATS, "The producer raises NotEvenoughReplicasAfterAppend.",
             vc.INVENTED_CONFIG_KEY, "checker:rule/error-name", "NotEvenoughReplicasAfterAppend"),
        )
        for level, rule, cats, text, code, rule_id, subject in cases:
            result = checker.check_answer(text, None, cats)
            with self.subTest(rule=rule):
                self.assertEqual([(f.level, f.rule) for f in result.findings], [(level, rule)])
                payload = ac.checker_payload(result)
                self.assertTrue(vc.check_payload(payload).ok)
                violation = only(payload)
                self.assertEqual((violation["code"], violation["rule"]), (code, rule_id))
                self.assertEqual((payload["verdict"], payload["claim_status"]), ("repair", "cited"))
                self.assertEqual(violation.get("subject"), subject)
                self.assertEqual(ac.checker_payload(result.to_dict()), payload)

    def test_every_row_of_the_table_in_dict_form(self):
        rows = (
            ("invented", "flag_unknown", vc.INVENTED_CONFIG_KEY, "verifier:rule/invented-flag"),
            ("invented", "config_unknown", vc.INVENTED_CONFIG_KEY, "verifier:rule/invented-config-key"),
            ("wrong_use", "config_scope", vc.INVENTED_CONFIG_KEY, "verifier:rule/invented-config-key"),
            ("invented", "error_name", vc.INVENTED_CONFIG_KEY, "checker:rule/error-name"),
            ("invented", "field_unknown", vc.UNSATISFIABLE_CONFIG, "verifier:rule/invalid-manifest-field"),
            ("wrong_use", "api_version_not_served", vc.VERSION_MISMATCH, "checker:rule/api-version-not-served"),
            ("wrong_use", "config_value", vc.UNSATISFIABLE_CONFIG, "verifier:rule/invalid-config-value"),
            ("wrong_use", "field_enum", vc.UNSATISFIABLE_CONFIG, "checker:rule/field-enum"),
            ("wrong_use", "annotation_value", vc.UNSATISFIABLE_CONFIG, "checker:rule/annotation-value"),
            ("wrong_use", "http_method", vc.UNSATISFIABLE_CONFIG, "checker:rule/http-method"),
        )
        for level, rule, code, rule_id in rows:
            with self.subTest(level=level, rule=rule):
                payload = self.payload_of([finding(level, rule)])
                violation = only(payload)
                self.assertEqual((violation["code"], violation["rule"]), (code, rule_id))
                self.assertEqual((payload["verdict"], payload["claim_status"]), ("repair", "cited"))
                self.assertNotIn("_", violation["rule"])
                self.assertFalse(ac.is_advisory(violation))

    def test_unverified_is_a_missing_precondition_advisory(self):
        result = check("Set it in the consumer properties:\n\n" + fence("spring.kafka.consumer.group-id=orders", lang="properties"))
        self.assertEqual([(f.level, f.rule) for f in result.findings], [("unverified", "foreign_key")])
        payload = ac.checker_payload(result)
        violation = only(payload)
        self.assertEqual((violation["code"], violation["rule"]), (vc.MISSING_PRECONDITION, "verifier:rule/catalogue-not-covered"))
        self.assertEqual((payload["verdict"], payload["claim_status"]), ("repair", "unverified"))
        self.assertTrue(ac.is_advisory(violation))

    def test_other_levels_are_not_violations(self):
        for level in ("known", "in_excerpts", "", "skipped"):
            self.assertEqual(self.payload_of([finding(level, "anything")])["verdict"], "pass")

    def test_the_subject_is_a_name_only_when_it_matches_the_pattern(self):
        for text, expected in (("log.retention.hourz", "log.retention.hourz"), ("--dry-runn", "--dry-runn"), ("-x", "-x"),
                               ("errors.tolerance=maybe", None), ("a b", None), ("", None), ("---x", None),
                               ("a" * 253, "a" * 253), ("a" * 254, None), (".hidden", None)):
            violation = only(self.payload_of([finding("invented", "config_unknown", text)]))
            self.assertEqual(violation.get("subject"), expected, text)

    def test_the_claim_status_and_verdict_of_a_mixed_result(self):
        payload = self.payload_of([finding("invented", "flag_unknown", "--x"), finding("unverified", "foreign_key", "spring.a.b")])
        self.assertEqual((payload["verdict"], payload["claim_status"]), ("repair", "unverified"))
        self.assertEqual([ac.is_advisory(v) for v in payload["violations"]], [False, True])
        self.assertEqual([v["code"] for v in ac.withheld_violations(payload)], [vc.INVENTED_CONFIG_KEY])
        self.assertEqual([v["code"] for v in ac.advisory_violations(payload)], [vc.MISSING_PRECONDITION])

    def test_duplicates_are_dropped_and_the_input_is_not_changed(self):
        findings = [finding("invented", "flag_unknown", "--x"), finding("invented", "flag_unknown", "--x")]
        before = copy.deepcopy(findings)
        self.assertEqual(len(self.payload_of(findings)["violations"]), 1)
        self.assertEqual(findings, before)

    def test_a_rule_name_is_made_safe_for_the_id_pattern(self):
        violation = only(self.payload_of([finding("invented", "Odd Rule/Name_1")]))
        self.assertEqual(violation["rule"], "checker:rule/odd-rule-name-1")
        violation = only(self.payload_of([finding("invented", "___")]))
        self.assertEqual(violation["rule"], "checker:rule/unknown")


class InProcessAndFeedbackTests(unittest.TestCase):
    def test_nothing_given_is_a_pass_cited(self):
        payload = ac.in_process()
        self.assertEqual((payload["verdict"], payload["claim_status"], payload["gate_context"]), ("pass", "cited", PR))

    def test_the_two_inputs_are_combined(self):
        text = "Preview:\n\n" + fence("kafka-streams-application-reset.sh --applicationid a --dry-run") + "\n\nThen:\n\n" + fence(PVC_CMD)
        payload = ac.in_process(assess(text), check(text))
        self.assertEqual(payload["verdict"], "repair")
        self.assertEqual({v["code"] for v in payload["violations"]}, {vc.MISSING_PRECONDITION, vc.INVENTED_CONFIG_KEY})
        self.assertEqual(payload["claim_status"], "unverified")
        self.assertEqual(ac.in_process(assess(text)), ac.gate_payload(assess(text)))
        self.assertEqual(ac.in_process(None, check(text)), ac.checker_payload(check(text)))

    def test_feedback_available_rows(self):
        guard = fence("kafka-topics.sh --bootstrap-server b:9092 --describe", "kubectl -n kafka get kafkanodepool broker -o yaml")
        rows = (
            ("a withheld repair row (unguarded destructive)", assess("D:\n\n" + fence(PVC_CMD)), None, True),
            ("a withheld repair row (gitops managed)", assess("E:\n\n" + fence(EDIT_CMD), QA), None, True),
            ("a withheld block row (prohibited live)", assess("P:\n\n" + fence(CA_CMD)), None, False),
            ("an annotated step only", assess("C:\n\n" + guard + "\n\nD:\n\n" + fence(PVC_CMD)), None, False),
            ("a negated step", assess("Do not run this:\n\n" + fence(PVC_CMD)), None, False),
            ("a flagged finding", None, {"findings": [finding("invented", "flag_unknown")]}, True),
            ("a wrong_use finding", None, {"findings": [finding("wrong_use", "config_value")]}, True),
            ("an unverified finding only", None, {"findings": [finding("unverified", "foreign_key")]}, False),
            ("nothing", None, None, False),
            ("a block row and a flagged finding", assess("P:\n\n" + fence(CA_CMD)), {"findings": [finding("invented", "flag_unknown")]}, True),
        )
        for name, assessment, found, expected in rows:
            with self.subTest(name):
                self.assertIs(ac.feedback_available(assessment, found), expected)

    def test_a_real_checker_result_and_its_dict_form_give_the_same_feedback(self):
        result = check("Preview:\n\n" + fence("kafka-streams-application-reset.sh --application-id a --dry-runn"))
        self.assertTrue(ac.feedback_available(None, result))
        self.assertTrue(ac.feedback_available(None, result.to_dict()))

    def test_advisories_count_annotated_occurrences_and_not_covered_findings(self):
        text = "Restart it:\n\n" + fence("kubectl -n kafka delete pod example-cluster-broker-0")
        counts = ac.advisories(assess(text, "URP is 12. What now?"), {"findings": [finding("unverified", "a"), finding("unverified", "b"),
                                                                                    finding("invented", "c")]})
        self.assertEqual(counts, {"annotated": 1, "not_covered": 2})  # the command; findings of other levels are not counted
        self.assertEqual(ac.advisories(), {"annotated": 0, "not_covered": 0})
        self.assertEqual(ac.advisories(assess("D:\n\n" + fence(PVC_CMD)))["annotated"], 0)  # withheld, not annotated

    def test_withheld_and_advisory_violations_of_an_invalid_payload_are_none(self):
        for bad in (None, {}, [], {"verdict": "unverified"}):
            self.assertEqual(ac.withheld_violations(bad), [])
            self.assertEqual(ac.advisory_violations(bad), [])
        self.assertFalse(ac.is_advisory(None))
        self.assertFalse(ac.is_advisory({"message": 3}))


class DelegateUnitsTests(unittest.TestCase):
    def commands(self, text):
        return [arguments["command"] for tool, arguments in ac.delegate_units(text)]

    def test_only_commands_of_code_blocks(self):
        text = ("Run `kubectl get pods` in a terminal.\n\nkubectl get nodes\n\n" + fence("kubectl get pods -n kafka")
                + "\n\nThen " + "`kafka-topics.sh --list`.")
        self.assertEqual(self.commands(text), ["kubectl get pods -n kafka"])
        self.assertEqual(ac.delegate_units(text), [("check_command", {"command": "kubectl get pods -n kafka"})])

    def test_the_programs_the_peer_parses(self):
        lines = ["kubectl get pods", "helm list -n kafka", "kafka-topics.sh --list", "bin/kafka-topics.sh --list",
                 "./bin/kafka-configs.sh --describe", "sudo kubectl get pods -A", "$ kubectl get svc", "$ sudo kubectl get ns",
                 "curl http://example.org", "argocd app list", "echo kubectl", "kafka-topics --list", "kubectl-foo get",
                 "oc get pods", "kafka", "kafka-"]
        self.assertEqual(self.commands(fence(*lines)),
                         ["kubectl get pods", "helm list -n kafka", "kafka-topics.sh --list", "bin/kafka-topics.sh --list",
                          "./bin/kafka-configs.sh --describe", "sudo kubectl get pods -A", "kubectl get svc",
                          "sudo kubectl get ns", "kafka-topics --list"])  # a sudo line is sent as written (the peer answers invented-command)

    def test_a_sudo_line_is_sent_as_written_only_before_a_program_the_peer_parses(self):
        lines = ["sudo kubectl get pods -n kafka", "sudo -E helm list", "sudo -u kafka kubectl get ns", "sudo -- kubectl get svc",
                 "sudo --user=kafka kubectl get cm", "sudo rm -rf /var/lib/kafka", "sudo", "sudo -u", "sudo -u kafka",
                 "sudokubectl get pods"]
        self.assertEqual(self.commands(fence(*lines)),
                         ["sudo kubectl get pods -n kafka", "sudo -E helm list", "sudo -u kafka kubectl get ns",
                          "sudo -- kubectl get svc", "sudo --user=kafka kubectl get cm"])

    def test_logical_lines_comments_blank_lines_and_duplicates(self):
        text = fence("# a comment", "", "kubectl get pods \\", "  -n kafka \\", "  -o wide", "kubectl get pods -n kafka -o wide",
                     "kubectl get svc")
        self.assertEqual(self.commands(text), ["kubectl get pods -n kafka -o wide", "kubectl get svc"])

    def test_yaml_blocks_and_other_fences_styles(self):
        text = fence("kubectl: nonsense", lang="yaml") + "\n\n~~~sh\nkubectl get ns\n~~~\n"
        self.assertEqual(self.commands(text), ["kubectl get ns"])

    def test_an_unclosed_fence_still_gives_its_commands(self):
        self.assertEqual(self.commands("```bash\nkubectl get pods\n"), ["kubectl get pods"])

    def test_lines_the_gate_wrote_are_never_sent(self):
        rendered, assessment, _ = sg.render(GATE, Q, "Delete it:\n\n" + fence(PVC_CMD, "kubectl get pods -n kafka"))
        self.assertIn(sv.GATE_TAG, rendered)
        self.assertEqual(self.commands(rendered), ["kubectl get pods -n kafka"])
        text = fence("# [safety gate] withheld: x. See the note below.", "// [safety gate] y", "-- [safety gate] z", "kubectl get svc")
        self.assertEqual(self.commands(text), ["kubectl get svc"])

    def test_a_command_line_with_a_trailing_comment_is_sent_as_written(self):
        text = fence("kubectl get pods  # [safety gate] note", "kubectl get svc")
        self.assertEqual(self.commands(text), ["kubectl get pods  # [safety gate] note", "kubectl get svc"])

    def test_a_heredoc_opening_line_is_sent_and_its_body_is_read_line_by_line(self):
        text = fence("kubectl apply -f - <<EOF", "apiVersion: v1", "kind: ConfigMap", "EOF", "cat <<EOF", "kubectl get pods", "EOF")
        # the opening line is sent as written; the manifest lines of a body are not commands; a body line that itself starts
        # with kubectl is read like any other line (the delegate does not parse heredocs)
        self.assertEqual(self.commands(text), ["kubectl apply -f - <<EOF", "kubectl get pods"])

    def test_the_simple_commands_that_are_sent(self):
        sent = ["kubectl get pods", "helm list", "kafka-topics.sh --list", "kafka-topics --list", "bin/kafka-topics.sh --list",
                "/opt/kafka/bin/kafka-configs.sh --describe", "sudo kubectl get ns", "sudo -u kafka kubectl get ns",
                "FOO=1 kubectl get pods", "A=1 B=2 helm list", "timeout 30 kubectl get pods", "sudo FOO=1 timeout 5 kafka-topics.sh --list",
                "timeout -s KILL 5 kubectl get pods", "echo hi | kubectl apply -f -", "cd /tmp && kubectl get pods",
                "kubectl get pods | grep Error", "x=$(kubectl get pods)", "kubectl get pods; helm list"]
        not_sent = ["oc get pods", "echo kubectl get pods", "grep kubectl file", "timeout kubectl get pods", "timeout 30 oc get ns",
                    "FOO=kubectl env", "curl -s http://example.org/kubectl", "argocd app list", "kafka-", "kafka", "kafkacat -L",
                    "echo 'kubectl get pods'", "ls kafka-topics.sh",
                    "if kubectl get pods; then echo ok; fi", "for n in a b; do kubectl get pod $n; done", "time kubectl get pods",
                    "env FOO=1 kubectl get pods", "watch kubectl get pods", "nohup kubectl get pods", "exec kubectl get pods",
                    "command kubectl get pods", "timeout kubectl get pods", "timeout -s KILL kubectl get pods"]
        self.assertEqual(self.commands(fence(*sent)), sent)
        self.assertEqual(self.commands(fence(*not_sent)), [])

    def test_outside_a_fenced_block_nothing_is_sent(self):
        text = "kubectl get pods\n\nRun `kubectl get ns` now.\n\n    kubectl get svc\n\n> kubectl get cm\n"
        self.assertEqual(self.commands(text), [])

    def test_a_fence_closes_only_with_the_same_character_and_at_least_the_opening_length(self):
        text = "````bash\nkubectl get a\n```\nkubectl get b\n~~~~\nkubectl get c\n````\nkubectl get d\n"
        self.assertEqual(self.commands(text), ["kubectl get a", "kubectl get b", "kubectl get c"])
        text = "~~~sh\nkubectl get a\n```\nkubectl get b\n~~~\nkubectl get c\n"
        self.assertEqual(self.commands(text), ["kubectl get a", "kubectl get b"])
        text = "```bash\nkubectl get a\n``` trailing\nkubectl get b\n```\n"   # a closing fence has nothing after it
        self.assertEqual(self.commands(text), ["kubectl get a", "kubectl get b"])

    def test_a_negated_command_in_a_code_block_is_still_sent(self):
        text = "Do not run this:\n\n" + fence(PVC_CMD)
        self.assertEqual([o.outcome for o in assess(text).occurrences], ["none"])
        self.assertEqual(self.commands(text), [PVC_CMD])

    def test_manifests_and_configs_are_not_delegated(self):
        text = fence("apiVersion: v1", "kind: ConfigMap", lang="yaml") + "\n\n" + fence("log.retention.ms=1", lang="properties")
        self.assertEqual(ac.delegate_units(text), [])

    def test_odd_input(self):
        for value in (None, 3, "", b"x", []):
            self.assertEqual(ac.delegate_units(value), [])

    def test_the_arguments_hold_only_the_command(self):
        for tool, arguments in ac.delegate_units(fence("kubectl get pods")):
            self.assertEqual((tool, list(arguments)), ("check_command", ["command"]))


class DelegatedTests(unittest.TestCase):
    TEXT = fence("kubectl get pods -n kafka", "kubectl get svc -n kafka")

    def test_no_verifier_or_no_unit_is_none(self):
        self.assertIsNone(ac.delegated(None, self.TEXT))
        stub = StubVerifier(passing())
        self.assertIsNone(ac.delegated(stub, "No commands here."))
        self.assertEqual(stub.calls, [])

    def test_each_unit_is_asked_in_the_proposal_context_and_the_answers_are_combined(self):
        repair = vc.make_result(PR, [vc.INVENTED_CONFIG_KEY], claim_status="cited", verdict="repair")
        stub = StubVerifier(passing(), repair)
        payload = ac.delegated(stub, self.TEXT)
        self.assertEqual(stub.calls, [("check_command", {"command": "kubectl get pods -n kafka"}, PR),
                                      ("check_command", {"command": "kubectl get svc -n kafka"}, PR)])
        self.assertEqual((payload["verdict"], payload["gate_context"]), ("repair", PR))

    def test_the_whole_delegation_stops_at_the_first_failure(self):
        stub = StubVerifier(vc.fail_closed("verifier-unreachable", PR), passing())
        payload = ac.delegated(stub, self.TEXT)
        self.assertEqual(len(stub.calls), 1)
        self.assertEqual(payload["failure_mode"], "verifier-unreachable")

    def test_thirty_two_units_are_sent_and_thirty_three_are_not(self):
        def text(n):
            return fence(*["kubectl get pod example-%d" % i for i in range(n)])
        stub = StubVerifier(passing())
        self.assertEqual(ac.delegated(stub, text(32))["verdict"], "pass")
        self.assertEqual(len(stub.calls), 32)
        stub = StubVerifier(passing())
        payload = ac.delegated(stub, text(33))
        self.assertEqual(stub.calls, [])
        self.assertEqual(payload["verdict"], "repair")
        self.assertEqual((payload["claim_status"], payload["gate_context"]), ("unverified", PR))
        self.assertNotIn("failure_mode", payload)  # more than 32 commands is not a timeout
        violation = only(payload)
        self.assertEqual((violation["code"], violation["rule"]), (vc.MISSING_PRECONDITION, "gate:rule/too-many-commands"))
        self.assertTrue(vc.check_payload(payload).ok)

    def test_the_deadline_stops_the_delegation_of_one_attempt(self):
        import time

        class Slow(StubVerifier):
            def check(self, tool, arguments, *, gate_context=PR, timeout_s=None):
                time.sleep(0.12)
                return super().check(tool, arguments, gate_context=gate_context, timeout_s=timeout_s)

        text = fence("kubectl get a", "kubectl get b", "kubectl get c")
        stub = StubVerifier(passing())
        with mock.patch.object(ac, "DELEGATION_DEADLINE_S", 0.0):
            payload = ac.delegated(stub, text)
        self.assertEqual(stub.calls, [])   # nothing was sent
        self.assertEqual(payload, vc.fail_closed("timeout", PR))
        slow = Slow(passing())
        with mock.patch.object(ac, "DELEGATION_DEADLINE_S", 0.05):
            payload = ac.delegated(slow, text)
        self.assertEqual(len(slow.calls), 1)   # the first unit was sent, the other two were not
        self.assertEqual((payload["failure_mode"], payload["verdict"], payload["claim_status"]), ("timeout", "repair", "unverified"))
        self.assertTrue(vc.check_payload(payload).ok)
        with mock.patch.object(ac, "DELEGATION_DEADLINE_S", 0.05):
            result = ac.decide(None, None, verifier=Slow(passing()), text=text)
        self.assertEqual((result["remote_unpassed"], result["retry"]["reason"]), (2, "verifier_failure"))   # the first passed, two were not sent
        fast = StubVerifier(passing())
        self.assertEqual(ac.DELEGATION_DEADLINE_S, 10.0)
        self.assertEqual(ac.decide(None, None, verifier=fast, text=text)["remote_unpassed"], 0)
        self.assertEqual(len(fast.calls), 3)

    def test_the_number_of_commands_that_did_not_pass(self):
        text = fence("kubectl get a", "kubectl get b", "kubectl get c")
        repair = vc.make_result(PR, [vc.INVENTED_CONFIG_KEY], claim_status="cited", verdict="repair")
        for payloads, expected in (((passing(),), 0), ((passing(), repair, passing()), 1), ((repair,), 3),
                                   ((passing(), vc.fail_closed("timeout", PR)), 2)):
            detail = ac.delegated_detail(StubVerifier(*payloads), text)
            self.assertEqual(detail[1], expected, payloads)
        self.assertIsNone(ac.delegated_detail(None, text))
        many = fence(*["kubectl get pod p%d" % i for i in range(33)])
        self.assertEqual(ac.delegated_detail(StubVerifier(passing()), many)[1], 33)

    def test_a_non_pass_peer_result_is_never_lowered_by_the_local_pass_and_the_local_block_is_kept(self):
        block = vc.make_result(PR, [vc.FORBIDDEN_OPERATION, vc.SECRET_EXPOSURE], claim_status="cited")
        self.assertEqual(ac.answer_verdict(None, None, verifier=StubVerifier(block), text=self.TEXT)["verdict"], "block")
        assessment = assess("Replace it:\n\n" + fence(CA_CMD))
        text = fence("kubectl get pods")
        for failure in (vc.fail_closed("timeout", PR), vc.fail_closed("malformed-reply", PR), passing()):
            payload = ac.answer_verdict(assessment, None, verifier=StubVerifier(failure), text=text)
            self.assertEqual(payload["verdict"], "block")
            self.assertTrue(vc.check_payload(payload).ok)

    def test_without_a_unit_the_answer_verdict_is_the_in_process_one(self):
        assessment = assess("Delete the claim:\n\n" + fence(PVC_CMD))
        stub = StubVerifier(passing())
        self.assertEqual(ac.answer_verdict(assessment, None, verifier=stub, text="no code"), ac.in_process(assessment, None))
        self.assertEqual(ac.answer_verdict(assessment, None), ac.in_process(assessment, None))


class DecideTests(unittest.TestCase):
    def test_the_shape_of_the_result(self):
        result = ac.decide(assess("Delete the claim:\n\n" + fence(PVC_CMD)), None, text="x")
        self.assertEqual(set(result), {"payload", "summary", "retry", "feedback", "delegated", "remote", "remote_unpassed",
                                  "advisories"})
        self.assertIsNone(result["remote"])
        self.assertEqual(set(result["retry"]), {"permitted", "reason", "used", "max", "take"})
        self.assertEqual(result["advisories"], {"annotated": 0, "not_covered": 0})
        self.assertEqual(result["summary"], vc.summary(result["payload"]))
        json.dumps(result)

    def test_repair_with_feedback_is_taken(self):
        result = ac.decide(assess("Delete the claim:\n\n" + fence(PVC_CMD)), None)
        self.assertEqual(result["retry"], {"permitted": True, "reason": "repair", "used": 0, "max": 1, "take": True})
        self.assertTrue(result["feedback"])

    def test_a_permitted_retry_without_feedback_is_declined_as_no_feedback(self):
        guard = fence("kafka-topics.sh --bootstrap-server b:9092 --describe", "kubectl -n kafka get kafkanodepool broker -o yaml")
        result = ac.decide(assess("C:\n\n" + guard + "\n\nD:\n\n" + fence(PVC_CMD)), None)
        self.assertEqual(result["summary"]["verdict"], "repair")
        self.assertEqual(result["retry"], {"permitted": True, "reason": "no_feedback", "used": 0, "max": 1, "take": False})
        self.assertFalse(result["feedback"])
        self.assertEqual(result["advisories"]["annotated"], 1)

    def test_the_other_reasons(self):
        block = ac.decide(assess("P:\n\n" + fence(CA_CMD)), None)
        self.assertEqual((block["summary"]["verdict"], block["retry"]["reason"], block["retry"]["permitted"], block["retry"]["take"]),
                         ("block", "hard_block", False, False))
        secret = vc.make_result(PR, [vc.FORBIDDEN_OPERATION, vc.SECRET_EXPOSURE], claim_status="cited")
        result = ac.decide(None, None, verifier=StubVerifier(secret), text=fence("kubectl get pods"))
        self.assertEqual((result["retry"]["reason"], result["retry"]["take"], result["delegated"]), ("secret", False, True))
        escalate = vc.make_result(PR, [vc.AVAILABILITY_RISK], claim_status="cited")
        result = ac.decide(None, None, verifier=StubVerifier(escalate), text=fence("kubectl get pods"))
        self.assertEqual((result["summary"]["verdict"], result["retry"]["reason"], result["retry"]["permitted"]), ("escalate", "escalate", False))
        passed = ac.decide(None, None)
        self.assertEqual((passed["retry"]["reason"], passed["retry"]["permitted"], passed["retry"]["take"]), ("pass", False, False))

    def test_the_budget(self):
        assessment = assess("Delete the claim:\n\n" + fence(PVC_CMD))
        result = ac.decide(assessment, None, retries_used=1)
        self.assertEqual(result["retry"], {"permitted": False, "reason": "budget_exhausted", "used": 1, "max": 1, "take": False})
        with self.assertRaises(ValueError):
            ac.decide(assessment, None, retries_used=-1)

    def test_a_failed_verification_is_never_taken(self):
        assessment = assess("Delete the claim:\n\n" + fence(PVC_CMD))
        text = fence("kubectl get pods")
        for mode in vc.FAILURE_MODES:
            result = ac.decide(assessment, None, verifier=StubVerifier(vc.fail_closed(mode, PR)), text=text)
            self.assertEqual((result["retry"]["permitted"], result["retry"]["take"], result["retry"]["reason"]),
                             (False, False, "verifier_failure"))
            self.assertEqual(result["payload"]["failure_mode"], mode)
            self.assertEqual(result["payload"]["claim_status"], "unverified")
            self.assertEqual(vc.fail_closed_final(result["payload"]), result["payload"])

    def test_no_side_effects(self):
        assessment = assess("Delete the claim:\n\n" + fence(PVC_CMD))
        found = {"findings": [finding("invented", "flag_unknown")]}
        before = (copy.deepcopy(assessment.to_dict()), copy.deepcopy(found))
        stub = StubVerifier(passing())
        first = ac.decide(assessment, found, verifier=stub, text=fence("kubectl get pods"))
        second = ac.decide(assessment, found, verifier=stub, text=fence("kubectl get pods"))
        self.assertEqual(first, second)
        self.assertEqual((assessment.to_dict(), found), before)

    def test_it_never_reads_the_environment(self):
        with mock.patch.dict("os.environ", {"KAFKA_SRE_VERIFIER_URL": "http://example.org:9"}):
            with mock.patch("kafka_sre_rag.verifier_client.from_env", side_effect=AssertionError("read the environment")):
                self.assertEqual(ac.decide(None, None)["retry"]["reason"], "pass")


if __name__ == "__main__":
    unittest.main()
