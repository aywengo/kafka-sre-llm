"""recall@6 on synthetic points and packs. No evaluation file is read."""
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from kafka_sre_rag.recall_at6 import RecallInputError, dumps, load_jsonl, recall_at_6, recall_at_6_paths

FIX = Path(__file__).resolve().parent / "fixtures" / "recall_at6"
SCRIPT = Path(__file__).resolve().parent.parent / "scripts" / "m9_recall_at6.py"


class RecallTests(unittest.TestCase):
    def test_pooled_value_ties_pair_duplicate_and_empty(self):
        report = recall_at_6_paths(str(FIX / "points.jsonl"), str(FIX / "packs.jsonl"))
        self.assertEqual(report["numerator"], 5)
        self.assertEqual(report["denominator"], 8)
        self.assertEqual(report["without_covering_sets"], 1)
        self.assertEqual(report["recall_at_6"], "5/8")
        self.assertEqual([row["question_id"] for row in report["questions"]],
                         ["q-dup", "q-pair", "q-tie-a", "q-tie-b"])
        self.assertNotIn("q-extra", [row["question_id"] for row in report["questions"]])

        by_q = {row["question_id"]: row for row in report["questions"]}
        # Two questions tie. Output order is question_id, and the file listed q-tie-b first.
        self.assertEqual(by_q["q-tie-a"]["recall_at_6"], "1")
        self.assertEqual(by_q["q-tie-b"]["recall_at_6"], "1")
        self.assertEqual(by_q["q-tie-a"]["points"][0]["served"], True)

        pair = by_q["q-pair"]
        self.assertEqual([p["point_id"] for p in pair["points"]], ["p-both", "p-empty", "p-half", "p-saved"])
        served = {p["point_id"]: p for p in pair["points"]}
        # Two covering sets that both sit in the top 6 count once.
        self.assertEqual(served["p-both"]["served"], True)
        self.assertEqual(served["p-both"]["in_denominator"], True)
        # One chunk of the only set is outside the first 6.
        self.assertEqual(served["p-half"]["served"], False)
        self.assertEqual(served["p-half"]["in_denominator"], True)
        # The other set of p-saved is inside, so the point is served.
        self.assertEqual(served["p-saved"]["served"], True)
        self.assertEqual(served["p-empty"]["served"], False)
        self.assertEqual(served["p-empty"]["in_denominator"], False)
        self.assertEqual(pair["numerator"], 2)
        self.assertEqual(pair["denominator"], 3)
        self.assertEqual(pair["without_covering_sets"], 1)
        self.assertEqual(pair["recall_at_6"], "2/3")

        dup = by_q["q-dup"]
        got = {p["point_id"]: p["served"] for p in dup["points"]}
        # Six copies of dup fill the top 6, so tail is outside.
        self.assertEqual(got, {"p-both": False, "p-dup": True, "p-tail": False})
        self.assertEqual(dup["numerator"], 1)
        self.assertEqual(dup["denominator"], 3)
        self.assertEqual(dup["recall_at_6"], "1/3")

        text = dumps(report)
        self.assertEqual(text, dumps(json.loads(text)))
        self.assertTrue(text.startswith('{"denominator":'))
        self.assertEqual(json.loads(text), report)

    def test_script_prints_the_same_bytes_twice(self):
        cmd = [sys.executable, str(SCRIPT), "--points", str(FIX / "points.jsonl"), "--packs", str(FIX / "packs.jsonl")]
        first = subprocess.run(cmd, check=False, capture_output=True, text=True)
        second = subprocess.run(cmd, check=False, capture_output=True, text=True)
        self.assertEqual(first.returncode, 0, first.stderr)
        self.assertEqual(first.stdout, second.stdout)
        self.assertEqual(first.stdout, dumps(recall_at_6_paths(str(FIX / "points.jsonl"), str(FIX / "packs.jsonl"))))
        self.assertEqual(first.stderr, "")

    def test_header_flags_run_neither_bm25_rerank_and_both(self):
        base = [sys.executable, str(SCRIPT), "--points", str(FIX / "points.jsonl"), "--packs", str(FIX / "packs.jsonl")]
        arms = [
            ([], ""),
            (["--header-bm25"], "recall arm: header-bm25\n"),
            (["--header-rerank"], "recall arm: header-rerank\n"),
            (["--header-bm25", "--header-rerank"], "recall arm: header-bm25 header-rerank\n"),
        ]
        want = dumps(recall_at_6_paths(str(FIX / "points.jsonl"), str(FIX / "packs.jsonl")))
        for extra, err in arms:
            got = subprocess.run(base + extra, check=False, capture_output=True, text=True)
            self.assertEqual(got.returncode, 0, got.stderr)
            self.assertEqual(got.stdout, want)
            self.assertEqual(got.stderr, err)

    def test_question_without_a_pack_names_the_question(self):
        points = [{"question_id": "q-missing", "point_id": "p1", "covering_sets": [["a"]]},
                  {"question_id": "q-also", "point_id": "p1", "covering_sets": []}]
        with self.assertRaisesRegex(RecallInputError, "q-also") as caught:
            recall_at_6(points, [])
        self.assertIn("q-missing", str(caught.exception))
        self.assertIn("no pack", str(caught.exception))

    def test_script_error_names_the_question(self):
        with tempfile.TemporaryDirectory() as tmp:
            points = Path(tmp) / "points.jsonl"
            packs = Path(tmp) / "packs.jsonl"
            points.write_text('{"question_id": "q-missing", "point_id": "p1", "covering_sets": [["a"]]}\n',
                              encoding="utf-8")
            packs.write_text("", encoding="utf-8")
            proc = subprocess.run([sys.executable, str(SCRIPT), "--points", str(points), "--packs", str(packs)],
                                  check=False, capture_output=True, text=True)
        self.assertEqual(proc.returncode, 2)
        self.assertIn("q-missing", proc.stderr)
        self.assertEqual(proc.stdout, "")

    def test_empty_covering_sets_are_outside_the_denominator(self):
        report = recall_at_6(
            [{"question_id": "q", "point_id": "p", "covering_sets": []}],
            [{"question_id": "q", "chunk_ids": ["a"]}],
        )
        self.assertEqual(report["numerator"], 0)
        self.assertEqual(report["denominator"], 0)
        self.assertEqual(report["without_covering_sets"], 1)
        self.assertIsNone(report["recall_at_6"])
        self.assertIsNone(report["questions"][0]["recall_at_6"])

    def test_fields_are_validated(self):
        good_pack = [{"question_id": "q", "chunk_ids": ["a"]}]
        cases = [
            ([{"question_id": "q", "point_id": "p", "covering_sets": [["a"]], "extra": 1}], "unexpected"),
            ([{"question_id": "q", "point_id": "p"}], "missing"),
            ([{"question_id": "q", "point_id": "p", "covering_sets": [["a", "b", "c"]]}], "1 or 2"),
            ([{"question_id": "q", "point_id": "p", "covering_sets": [[]]}], "1 or 2"),
            ([{"question_id": "q", "point_id": "p", "covering_sets": [["a", "a"]]}], "repeats"),
            ([{"question_id": "q", "point_id": "p", "covering_sets": [[1]]}], "chunk id"),
            ([{"question_id": " q", "point_id": "p", "covering_sets": [["a"]]}], "question_id"),
            ([{"question_id": "q", "point_id": "p", "covering_sets": [["a"]]},
              {"question_id": "q", "point_id": "p", "covering_sets": [["b"]]}], "duplicate point"),
        ]
        for points, needle in cases:
            with self.assertRaisesRegex(RecallInputError, needle):
                recall_at_6(points, good_pack)
        with self.assertRaisesRegex(RecallInputError, "duplicate pack"):
            recall_at_6(
                [{"question_id": "q", "point_id": "p", "covering_sets": [["a"]]}],
                [{"question_id": "q", "chunk_ids": ["a"]}, {"question_id": "q", "chunk_ids": ["b"]}],
            )
        with self.assertRaisesRegex(RecallInputError, "not JSON"):
            with tempfile.TemporaryDirectory() as tmp:
                path = Path(tmp) / "bad.jsonl"
                path.write_text("\nnot-json\n", encoding="utf-8")
                load_jsonl(str(path), "points")


if __name__ == "__main__":
    unittest.main()
