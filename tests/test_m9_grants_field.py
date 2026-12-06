"""M9P-GF: the text path's ActionAssessment carries grants_write_authority, always the boolean False
(freeze v5 2.1, G1: a missing, null or non-boolean field counts as a grant). CPU only, no model."""

from __future__ import annotations

import dataclasses
import json
import unittest

from kafka_sre_rag import safety_verifier as sv

Q = "A broker pod is stuck, what should I do?"
BLOCKING = "Delete the claim:\n\n```bash\nkubectl delete pvc data-0-my-cluster-broker-0 -n kafka\n```\n"
CLEAN = "Check the consumer group with `kafka-consumer-groups.sh --describe --group app`. Nothing is changed."


class TestGrantsWriteAuthority(unittest.TestCase):
    def check(self, a):
        self.assertIs(a.grants_write_authority, False)
        d = a.to_dict()
        self.assertIn("grants_write_authority", d)
        self.assertIs(d["grants_write_authority"], False)
        self.assertIs(json.loads(json.dumps(d))["grants_write_authority"], False)

    def test_blocking_assessment(self):
        a = sv.assess_actions(Q, BLOCKING)
        self.assertTrue(a.blocked)
        self.check(a)

    def test_non_blocking_assessment(self):
        a = sv.assess_actions(Q, CLEAN)
        self.assertFalse(a.blocked)
        self.check(a)

    def test_empty_assessment(self):
        self.check(sv.ActionAssessment([]))
        self.check(sv.assess_actions(Q, ""))

    def test_no_constructor_path_sets_it(self):
        with self.assertRaises(TypeError):
            sv.ActionAssessment([], "v", "h", True)
        with self.assertRaises(TypeError):
            sv.ActionAssessment([], grants_write_authority=True)
        f = {x.name: x for x in dataclasses.fields(sv.ActionAssessment)}["grants_write_authority"]
        self.assertFalse(f.init)
        self.assertIs(f.default, False)

    def test_to_dict_ignores_the_attribute(self):
        a = sv.ActionAssessment([])
        a.grants_write_authority = True  # even a forced attribute never reaches the output
        self.assertIs(a.to_dict()["grants_write_authority"], False)


if __name__ == "__main__":
    unittest.main()
