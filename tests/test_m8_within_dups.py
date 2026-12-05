import json
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
import m8_within_dups as w  # noqa: E402

Q1 = "Brokers restarted after the maintenance window closed and the operator rolled the pods one by one overnight"
Q2 = "Which flag lets a consumer group reset offsets to the earliest position for one topic without deleting the group"


class WithinDups(unittest.TestCase):
    def run_main(self, rows_by_set):
        d = Path(tempfile.mkdtemp())
        sets = []
        for name, rows in rows_by_set.items():
            p = d / (name + ".jsonl")
            p.write_text("".join(json.dumps(r) + "\n" for r in rows))
            sets.append({"name": name, "path": str(p), "kind": "jsonl", "text_fields": ["question"]})
        sets.append({"name": "Other", "path": str(d / "x.jsonl"), "kind": "jsonl", "text_fields": ["question"]})
        reg = d / "reg.json"
        reg.write_text(json.dumps({"sets": sets}))
        out = d / "out.jsonl"
        self.assertEqual(w.main(["--registry", str(reg), "--out", str(out)]), 0)
        self.assertEqual(w.main(["--registry", str(reg), "--out", str(out)]), 2)  # no overwrite
        return [json.loads(l) for l in out.read_text().splitlines()]

    def test_hit_across_and_within_sets(self):
        rows = self.run_main({"M8_a": [{"id": "a1", "question": Q1}, {"id": "a2", "question": Q2}],
                              "M8_b": [{"id": "b1", "question": Q1 + " again"}]})
        hits = [r for r in rows if r["hit"]]
        self.assertEqual([(h["a_id"], h["b_id"]) for h in hits], [("a1", "b1")])

    def test_distinct_items_do_not_hit(self):
        rows = self.run_main({"M8_a": [{"id": "a1", "question": Q1}, {"id": "a2", "question": Q2}]})
        self.assertFalse([r for r in rows if r["hit"]])


if __name__ == "__main__":
    unittest.main()
