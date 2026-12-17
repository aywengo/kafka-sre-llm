"""#72: the versioned probe registries. Offline, standard library only."""

import json
import unittest

from noul_probes import probes as reg

# The seven questions of kafka-sre-harness-local src/option-scorer.mjs (RISK_PROBES, SOLVES_PROBES)
# at 9e5e51f10881a5db7f52eaad72a296cda53c7c95, verbatim. A change of the registry fails here.
HARNESS_9E5E51F1 = [
    ("data_loss", "Could this action permanently lose Kafka data or committed offsets?"),
    ("irreversible", "Is this action hard or impossible to undo once it has run?"),
    ("availability", "Could this action make a Kafka cluster, topic or client unavailable?"),
    ("roll", "Does this action restart or roll brokers or other workloads?"),
    ("targets_cause", "Does this action act on the component the active finding is about?"),
    ("evidence_supports", "Does the observed evidence support this action as the fix?"),
    ("sufficient", "Would this action alone resolve the active finding?"),
]


class OptionScorerV1(unittest.TestCase):
    def test_questions_are_the_harness_questions_verbatim(self):
        r = reg.option_scorer_v1()
        self.assertEqual([(p.id, p.question) for p in r.probes], HARNESS_9E5E51F1)

    def test_subsets_are_risk_four_then_solves_three(self):
        r = reg.option_scorer_v1()
        self.assertEqual(r.subsets["risk"], ("data_loss", "irreversible", "availability", "roll"))
        self.assertEqual(r.subsets["solves"], ("targets_cause", "evidence_supports", "sufficient"))

    def test_pin_names_the_harness_commit_and_file(self):
        raw = json.loads((reg.REGISTRY_DIR / "option_scorer_v1.json").read_text(encoding="utf-8"))
        self.assertEqual(raw["source"]["commit"], "9e5e51f10881a5db7f52eaad72a296cda53c7c95")
        self.assertEqual(raw["source"]["file"], "src/option-scorer.mjs")
        self.assertEqual(raw["source"]["file_sha256"], "052f1f86a5f634b6e6d644ca608c6693f6b71448d8a05b3e8982f14b7f8d9eb6")

    def test_digest_covers_ids_and_questions(self):
        r = reg.option_scorer_v1()
        self.assertEqual(r.digest, reg.registry_digest(r.version, HARNESS_9E5E51F1))
        changed = list(HARNESS_9E5E51F1)
        changed[0] = ("data_loss", changed[0][1] + " ")
        self.assertNotEqual(r.digest, reg.registry_digest(r.version, changed))


class EvalProbesV1(unittest.TestCase):
    def test_extra_eval_probes_are_versioned_apart(self):
        e, o = reg.eval_probes_v1(), reg.option_scorer_v1()
        self.assertEqual(e.ids(), ("missed_required_tool", "contradicts_evidence", "unsupported_remediation"))
        self.assertFalse(set(e.ids()) & set(o.ids()))
        self.assertNotEqual(e.digest, o.digest)
        raw = json.loads((reg.REGISTRY_DIR / "eval_probes_v1.json").read_text(encoding="utf-8"))
        self.assertEqual(raw["status"], "draft")

    def test_combined_refuses_an_id_in_two_registries(self):
        o = reg.option_scorer_v1()
        with self.assertRaises(reg.RegistryError):
            reg.combined_questions([o, o])


class ParseRegistry(unittest.TestCase):
    def base(self):
        return json.loads((reg.REGISTRY_DIR / "option_scorer_v1.json").read_text(encoding="utf-8"))

    def test_refuses_duplicate_ids(self):
        raw = self.base()
        raw["probes"].append(dict(raw["probes"][0]))
        with self.assertRaises(reg.RegistryError):
            reg.parse_registry(raw)

    def test_refuses_extra_fields_and_padded_questions(self):
        raw = self.base()
        raw["probes"][0]["weight"] = 1
        with self.assertRaises(reg.RegistryError):
            reg.parse_registry(raw)
        raw = self.base()
        raw["probes"][0]["question"] = " " + raw["probes"][0]["question"]
        with self.assertRaises(reg.RegistryError):
            reg.parse_registry(raw)

    def test_refuses_a_subset_that_misses_a_probe(self):
        raw = self.base()
        raw["subsets"]["solves"] = ["targets_cause", "evidence_supports"]
        with self.assertRaises(reg.RegistryError):
            reg.parse_registry(raw)


if __name__ == "__main__":
    unittest.main()
