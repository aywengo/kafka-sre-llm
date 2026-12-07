"""Causal planner. Fixtures are the cases in kafka-sre-ontology tests/test_causal.py at a21afac5cf4261274500fb6f5e83b0b5f7709aea.

Upstream returned an empty plan for an unknown symptom. This package raises UnknownSymptomError.
A cycle raises CausalCycleError. Upstream did not test cycles.
"""
import hashlib
import json
import tempfile
import unittest
from pathlib import Path

import yaml

from kafka_sre_rag import causal_plan as cp

FIXTURE = Path(__file__).resolve().parent / "fixtures" / "causal" / "upstream_a21afac5.json"
CAUSAL = Path(__file__).resolve().parent.parent / "kafka_sre_rag" / "ontology" / "operational" / "causal.yaml"
UPSTREAM = "a21afac5cf4261274500fb6f5e83b0b5f7709aea"


class UpstreamFixtureTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.fixture = json.loads(FIXTURE.read_text(encoding="utf-8"))

    def test_fixture_cites_the_upstream_commit(self):
        self.assertEqual(self.fixture["upstream_commit"], UPSTREAM)
        self.assertEqual(cp.UPSTREAM_COMMIT, UPSTREAM)
        self.assertIn("src/ksre/causal.py", self.fixture["upstream_paths"])
        self.assertIn("tests/test_causal.py", self.fixture["upstream_paths"])

    def test_vendored_symptoms_match_upstream(self):
        doc = cp.load_pinned_doc()
        for case in self.fixture["vendored"]:
            got = cp.plan_diagnostic_investigation(doc, case["symptom_id"])
            again = cp.plan_diagnostic_investigation(doc, case["symptom_id"])
            self.assertEqual(got.upstream_dict(), case["expect"])
            self.assertEqual(got.nodes, case["nodes"])
            self.assertEqual(again.ordered_investigation_steps, got.ordered_investigation_steps)
            self.assertIs(got.grants_write_authority, False)
            self.assertEqual(cp.plan(case["symptom_id"]), case["nodes"])

    def test_urp_node_order_is_the_lexicographic_kahn_order(self):
        self.assertEqual(cp.plan("ksre:symptom/urp-spike"), [
            "ksre:root-cause/cfs-quota-too-low",
            "ksre:root-cause/disk-iops-exhausted",
            "ksre:state/cfs-cpu-throttling",
            "ksre:state/disk-io-bottleneck",
            "ksre:state/follower-fetch-timeout",
            "ksre:symptom/urp-spike",
        ])

    def test_synthetic_graphs_match_upstream_and_keep_precedence(self):
        by_name = {case["name"]: case for case in self.fixture["synthetic"]}
        multi = by_name["multi_length_paths"]
        got = cp.plan_diagnostic_investigation(multi["doc"], multi["symptom_id"])
        self.assertEqual(got.upstream_dict(), multi["expect"])
        self.assertEqual(got.nodes, multi["nodes"])
        pairs = [(step["from"], step["to"]) for step in got.ordered_investigation_steps]
        self.assertLess(pairs.index(("rc:A", "st:B")), pairs.index(("st:B", "st:C")))
        self.assertLess(pairs.index(("st:B", "st:C")), pairs.index(("st:C", "sym:D")))
        self.assertLess(pairs.index(("rc:A", "st:B")), pairs.index(("st:C", "sym:D")))
        self.assertIs(got.grants_write_authority, False)

        diamond = by_name["asymmetric_diamond"]
        got = cp.plan_diagnostic_investigation(diamond["doc"], diamond["symptom_id"])
        self.assertEqual(got.upstream_dict(), diamond["expect"])
        self.assertEqual(got.nodes, diamond["nodes"])
        pairs = [(step["from"], step["to"]) for step in got.ordered_investigation_steps]
        self.assertLess(pairs.index(("rc:S", "st:A")), pairs.index(("st:A", "st:C")))
        self.assertLess(pairs.index(("st:A", "st:C")), pairs.index(("st:C", "sym:terminal")))
        self.assertLess(pairs.index(("rc:S", "st:B")), pairs.index(("st:B", "sym:terminal")))
        self.assertIs(got.grants_write_authority, False)

    def test_duplicate_node_id_is_rejected(self):
        case = self.fixture["duplicate"]
        with self.assertRaisesRegex(ValueError, "Duplicate causal node id"):
            cp.plan_diagnostic_investigation(case["doc"], case["symptom_id"])

    def test_unknown_symptom_raises(self):
        doc = cp.load_pinned_doc()
        with self.assertRaisesRegex(cp.UnknownSymptomError, "unknown symptom"):
            cp.plan_diagnostic_investigation(doc, "ksre:symptom/unknown")
        self.assertEqual(self.fixture["unknown_upstream"]["verification_collectors"], [])
        self.assertIn("not found", self.fixture["unknown_upstream"]["explanation"])

    def test_none_document_loads_the_pinned_file(self):
        pinned = cp.plan_diagnostic_investigation(None, "ksre:symptom/urp-spike")
        explicit = cp.plan_diagnostic_investigation(cp.load_pinned_doc(), "ksre:symptom/urp-spike")
        self.assertEqual(pinned.upstream_dict(), explicit.upstream_dict())
        self.assertIn("ksre:root-cause/cfs-quota-too-low", pinned.candidate_root_causes)
        self.assertIn("ksre:collector/inspect-cfs-cpu-throttling", pinned.verification_collectors)

    def test_cycle_raises(self):
        doc = {
            "symptoms": [{"id": "s", "label": "S", "description": "d"}],
            "intermediate_states": [
                {"id": "a", "label": "A", "description": "d"},
                {"id": "b", "label": "B", "description": "d"},
            ],
            "root_causes": [],
            "edges": [
                {"from": "a", "to": "b", "condition": "1", "verification_collector": "c1"},
                {"from": "b", "to": "a", "condition": "2", "verification_collector": "c2"},
                {"from": "a", "to": "s", "condition": "3", "verification_collector": "c3"},
            ],
        }
        with self.assertRaisesRegex(cp.CausalCycleError, "causal cycle") as caught:
            cp.plan("s", doc)
        self.assertIn("a", str(caught.exception))
        self.assertIn("b", str(caught.exception))

    def test_tie_break_is_lexicographic_not_file_order(self):
        doc = {
            "symptoms": [{"id": "sym:z", "label": "Z", "description": "z"}],
            "intermediate_states": [],
            "root_causes": [
                {"id": "rc:m", "label": "M", "description": "m"},
                {"id": "rc:a", "label": "A", "description": "a"},
            ],
            "edges": [
                {"from": "rc:m", "to": "sym:z", "condition": "m", "verification_collector": "c:m"},
                {"from": "rc:a", "to": "sym:z", "condition": "a", "verification_collector": "c:a"},
            ],
        }
        self.assertEqual(cp.plan("sym:z", doc), ["rc:a", "rc:m", "sym:z"])
        steps = cp.plan_diagnostic_investigation(doc, "sym:z").ordered_investigation_steps
        self.assertEqual([(s["from"], s["to"]) for s in steps], [("rc:a", "sym:z"), ("rc:m", "sym:z")])


class PinTests(unittest.TestCase):
    def test_pinned_file_loads_and_a_changed_byte_does_not_parse(self):
        doc = cp.load_pinned_doc()
        self.assertIn("symptoms", doc)
        raw = CAUSAL.read_bytes()
        with tempfile.TemporaryDirectory() as tmp:
            good = Path(tmp) / "causal.yaml"
            good.write_bytes(raw)
            self.assertEqual(cp.load_pinned_doc(good)["namespace"], doc["namespace"])
            bad = Path(tmp) / "tampered.yaml"
            bad.write_bytes(raw[:-1] + bytes([raw[-1] ^ 0x01]))
            with self.assertRaises(cp.CausalPinError) as caught:
                cp.load_pinned_doc(bad)
            self.assertIn("does not match", str(caught.exception))
            garbage = Path(tmp) / "garbage.yaml"
            garbage.write_bytes(b"::: not yaml [[[")
            with self.assertRaises(cp.CausalPinError):
                cp.load_pinned_doc(garbage)
            missing = Path(tmp) / "missing.yaml"
            with self.assertRaises(cp.CausalPinError):
                cp.load_pinned_doc(missing)

    def test_provenance_hash_is_the_file(self):
        prov = json.loads((CAUSAL.parent.parent / "PROVENANCE.json").read_text(encoding="utf-8"))
        self.assertEqual(hashlib.sha256(CAUSAL.read_bytes()).hexdigest(), prov["files"]["operational/causal.yaml"])
        self.assertEqual(prov["source_commit"], UPSTREAM)


class SymptomDetectionTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.doc = yaml.safe_load(CAUSAL.read_text(encoding="utf-8"))
        cls.by_id = {s["id"]: s for s in cls.doc["symptoms"]}

    def test_keyword_table_names_each_symptom_and_no_other(self):
        self.assertEqual(set(cp.SYMPTOM_KEYWORDS), set(self.by_id))

    def test_positive_keyword_label_and_description(self):
        self.assertEqual(cp.detect_symptoms("Seeing URP this morning"), ["ksre:symptom/urp-spike"])
        self.assertEqual(cp.detect_symptoms("consumer lag is climbing"), ["ksre:symptom/consumer-lag-spike"])
        self.assertEqual(cp.detect_symptoms("CrashLoopBackOff on the kafka broker"),
                         ["ksre:symptom/broker-crashloop"])
        self.assertEqual(cp.detect_symptoms("SSLHandshakeException during connect"),
                         ["ksre:symptom/tls-handshake-failure"])
        self.assertEqual(cp.detect_symptoms("schema registry rejected the record"),
                         ["ksre:symptom/producer-serialization-error"])
        self.assertEqual(cp.detect_symptoms(self.by_id["ksre:symptom/urp-spike"]["label"]),
                         ["ksre:symptom/urp-spike"])
        # This description contains none of the keyword phrases, so the match is the yaml description.
        description = self.by_id["ksre:symptom/consumer-lag-spike"]["description"]
        hay = cp._norm(description)
        for phrase in cp.SYMPTOM_KEYWORDS["ksre:symptom/consumer-lag-spike"]:
            self.assertNotIn(cp._norm(phrase), hay)
        self.assertEqual(cp.detect_symptoms(description), ["ksre:symptom/consumer-lag-spike"])
        urp_description = self.by_id["ksre:symptom/urp-spike"]["description"]
        self.assertEqual(cp.detect_symptoms(urp_description), ["ksre:symptom/urp-spike"])

    def test_several_symptoms_keep_yaml_order(self):
        self.assertEqual(
            cp.detect_symptoms("under-replicated partitions and consumer lag"),
            ["ksre:symptom/urp-spike", "ksre:symptom/consumer-lag-spike"],
        )

    def test_negative_and_empty(self):
        for text in (
            "How many partitions should a topic have?",
            "What is the replication factor?",
            "The broker pod is running",
            "TLS is enabled on the listener",
            "How do I register a schema?",
            "",
            "   ",
        ):
            self.assertEqual(cp.detect_symptoms(text), [], text)

    def test_non_string_raises(self):
        with self.assertRaises(TypeError):
            cp.detect_symptoms(None)

    def test_expansion_queries_follow_node_order_and_skip_repeats(self):
        symptoms = ["ksre:symptom/urp-spike", "ksre:symptom/consumer-lag-spike"]
        queries = cp.expansion_queries(symptoms)
        nodes = []
        for sid in symptoms:
            for nid in cp.plan(sid):
                if nid not in nodes:
                    nodes.append(nid)
        doc = cp.load_pinned_doc()
        by_id = {}
        for key in ("symptoms", "intermediate_states", "root_causes"):
            for node in doc[key]:
                by_id[node["id"]] = node
        expect = []
        for nid in nodes:
            for text in (by_id[nid]["label"], by_id[nid]["description"]):
                expect.append(" ".join(text.split()))
        self.assertEqual(queries, expect)
        self.assertEqual(queries[0], "Container CFS CPU Quota Constrained")
        self.assertEqual(cp.expansion_queries([]), [])


if __name__ == "__main__":
    unittest.main()
