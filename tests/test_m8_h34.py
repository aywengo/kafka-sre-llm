"""B212, H-34: m8_blind.py convert, offline, on synthetic rows only (no file of work/m8 is read)."""
import json
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
sys.path.insert(0, str(ROOT))

import m8_blind as B  # noqa: E402
import eval2_idcheck as IDC  # noqa: E402
import invention_count as IC  # noqa: E402
from kafka_sre_rag import prompts as P  # noqa: E402

EVIDENCE = "\n\nEvidence:\n$ kubectl get pods"
IDS = ["c1", "c2", "c3", "c4", "c5"]       # c1 normal, c2 empty, c3 truncated, c4 missing, c5 errored


def wr(path, rows):
    Path(path).write_text("".join(json.dumps(r, ensure_ascii=False) + "\n" for r in rows), encoding="utf-8")


def rows_of(path):
    return [json.loads(l) for l in Path(path).read_text(encoding="utf-8").splitlines() if l.strip()]


class Fx:
    def __init__(self, tmp):
        self.tmp = Path(tmp)
        self.q = {i: f"Why does {i} fail?" for i in IDS}
        self.mat = {i: f"apache-kafka — T {i}\nSet `max.poll.interval.ms` and use kafka-topics.sh --bootstrap-server x \n" for i in IDS}
        wr(self.tmp / "items.jsonl", [{"id": i, "question": self.q[i], "kind": "k", "evidence": "$ kubectl get pods"} for i in IDS])
        wr(self.tmp / "prompts.jsonl", [{"id": i, "messages": [
            {"role": "system", "content": P.SYSTEM_PROMPT},
            {"role": "user", "content": P.INSTRUCTION + "\n\n" + self.mat[i] + "\n\nQuestion: " + self.q[i] + EVIDENCE}]} for i in IDS])
        base = {"prompt_tokens": 10, "gen_tokens": 5, "secs": 1.0, "model": "m"}
        wr(self.tmp / "ans.jsonl", [
            {"id": "c1", "answer": "Set `max.poll.interval.ms` higher and run kafka-topics.sh --bootstrap-server x.", "truncated": False, "empty": False, **base},
            {"id": "c2", "answer": "", "truncated": False, "empty": True, **base},
            {"id": "c3", "answer": "Raise `max.poll.interval.ms`, then", "truncated": True, "empty": False, **base},
            {"id": "c5", "answer": "partial", "error": "boom", "truncated": False, "empty": False, **base},
            {"id": "zz", "answer": "not in the items", "truncated": False, "empty": False, **base},
        ])

    def run(self, out="conv.jsonl", extra=()):
        return B.main(["convert", "--items", str(self.tmp / "items.jsonl"), "--answers", str(self.tmp / "ans.jsonl"),
                       "--prompts", str(self.tmp / "prompts.jsonl"), "--out", str(self.tmp / out)] + list(extra))


class Convert(unittest.TestCase):
    def setUp(self):
        self._d = tempfile.TemporaryDirectory()
        self.f = Fx(self._d.name)
        self.assertEqual(self.f.run(), 0)
        self.rows = {r["id"]: r for r in rows_of(self.f.tmp / "conv.jsonl")}

    def tearDown(self):
        self._d.cleanup()

    def test_one_row_per_item_in_order(self):
        self.assertEqual([r["id"] for r in rows_of(self.f.tmp / "conv.jsonl")], IDS)

    def test_normal_row_has_text_question_and_material_byte_for_byte(self):
        r = self.rows["c1"]
        self.assertTrue(r["text"].startswith("Set `max.poll"))
        self.assertEqual((r["empty"], r["truncated"], r["missing"]), (False, False, False))
        self.assertEqual(r["material"], self.f.mat["c1"])
        self.assertTrue(r["question"].startswith(self.f.q["c1"]) and "Evidence" in r["question"])

    def test_empty_truncated_errored_stay_with_flags(self):
        self.assertTrue(self.rows["c2"]["empty"] and self.rows["c2"]["text"] == "")
        self.assertTrue(self.rows["c3"]["truncated"] and self.rows["c3"]["text"])
        self.assertEqual(self.rows["c5"]["error"], "boom")

    def test_missing_id_kept_and_counted(self):
        r = self.rows["c4"]
        self.assertTrue(r["missing"] and r["empty"] and r["text"] == "")
        meta = json.loads((self.f.tmp / "conv.jsonl.meta.json").read_text())
        self.assertEqual((meta["items"], meta["missing"], meta["missing_ids"], meta["empty"], meta["truncated"], meta["errored"]),
                         (5, 1, ["c4"], 1, 1, 1))
        self.assertEqual(meta["extra_answer_ids_ignored"], ["zz"])

    def test_source_sha256_in_rows_and_meta(self):
        import hashlib
        sha = hashlib.sha256((self.f.tmp / "ans.jsonl").read_bytes()).hexdigest()
        self.assertTrue(all(r["source_sha256"] == sha for r in self.rows.values()))
        self.assertEqual(json.loads((self.f.tmp / "conv.jsonl.meta.json").read_text())["source_sha256"], sha)

    def test_refuses_to_overwrite_and_duplicate_ids(self):
        with self.assertRaises(SystemExit):
            self.f.run()
        wr(self.f.tmp / "ans.jsonl", [{"id": "c1", "answer": "a"}, {"id": "c1", "answer": "b"}])
        with self.assertRaises(SystemExit):
            self.f.run("conv2.jsonl")

    def test_prompt_row_missing_is_refused(self):
        wr(self.f.tmp / "prompts.jsonl", rows_of(self.f.tmp / "prompts.jsonl")[:2])
        with self.assertRaises(SystemExit):
            self.f.run("conv3.jsonl")


class Readers(unittest.TestCase):
    """eval2_idcheck and invention_count accept the converted rows."""

    def setUp(self):
        self._d = tempfile.TemporaryDirectory()
        self.f = Fx(self._d.name)
        self.assertEqual(self.f.run(), 0)
        self.rows = rows_of(self.f.tmp / "conv.jsonl")

    def tearDown(self):
        self._d.cleanup()

    def test_eval2_idcheck_reads_usable_rows_and_skips_only_empty_missing_errored(self):
        try:
            ctx = IDC.Ctx(IDC.Catalogues.load(IDC.default_dir()))
        except Exception as e:      # the catalogues are generated files (work/m4/catalogues)
            self.skipTest(f"no catalogues: {e}")
        res = dict(IDC.check_rows(self.rows, ctx))
        self.assertIsNotNone(res["c1"])
        self.assertIsNotNone(res["c3"])
        self.assertEqual([i for i, r in res.items() if r is None], ["c2", "c4", "c5"])

    def test_idcheck_cli_runs_on_the_file(self):
        try:
            IDC.Catalogues.load(IDC.default_dir())
        except Exception as e:
            self.skipTest(f"no catalogues: {e}")
        import io
        out = io.StringIO()
        self.assertEqual(IDC.main(["--answers", str(self.f.tmp / "conv.jsonl"), "--totals-only"], out=out), 0)
        self.assertIn("answers 5  checked 2  skipped (error or no text) 3", out.getvalue())

    def test_invention_count_check_answer_and_run_accept_the_rows(self):
        r = next(x for x in self.rows if x["id"] == "c1")
        got = IC.check_answer(r["text"], r["material"].lower(), r["material"].lower())
        self.assertTrue(got and all(g["in_pack"] for g in got), got)
        usable = [x for x in self.rows if x["text"].strip() and not x.get("error")]
        chunks = {x["id"]: x["material"].lower() for x in usable}
        packs = {x["question"].strip(): [x["id"]] for x in usable}
        results, missing = IC.run(usable, packs, chunks, "\n".join(chunks.values()))
        self.assertEqual((len(results), missing), (2, 0))
        self.assertTrue(all(not x["absent_pack"] for x in results), results)


if __name__ == "__main__":
    unittest.main()
