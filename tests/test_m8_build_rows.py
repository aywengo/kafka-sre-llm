"""B97: the M8 row builder against `ask --dry-run` with RE's flags (needs the index, entries, catalogues and the CPU
reranker; no model server, no language-model weights). The search terms are the dry run's fixed DRY_EXPANSION on both sides:
`ask --dry-run` never calls the server, its stub returns that string for the search-terms call, and the builder is given
the same string as the recorded terms."""
import json
import random
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
sys.path.insert(0, str(ROOT))

import m8_build_rows as mb  # noqa: E402
from kafka_sre_rag.__main__ import DRY_EXPANSION  # noqa: E402

RE_FLAGS = ["--backend", "openai", "--model", "gemma-4-31b-it-4bit", "--extra-body",
            '{"chat_template_kwargs": {"enable_thinking": false}}', "--lookup-cards", "--kb-entries"]


def bank_sample(n=20):
    rows = [json.loads(line) for line in (ROOT / "work/v3/questions.jsonl").read_text(encoding="utf-8").splitlines() if line.strip()]
    return random.Random(97).sample(rows, n)


def dry_run_out(question):
    p = subprocess.run([str(ROOT / ".venv/bin/python"), "-m", "kafka_sre_rag", "ask", "--dry-run"] + RE_FLAGS + [question],
                       cwd=ROOT, capture_output=True, text=True, check=True)
    return p.stdout


class ByteEqual(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.builder = mb.RowBuilder()

    def test_20_bank_questions_byte_equal_to_dry_run(self):
        qs = bank_sample(20)
        self.assertEqual(len({q["id"] for q in qs}), 20)
        for q in qs:
            with self.subTest(id=q["id"]):
                system, user = self.builder.messages(q["question"], DRY_EXPANSION)
                self.assertEqual((system["role"], user["role"]), ("system", "user"))
                out = dry_run_out(q["question"])
                head = out[out.index("===== ANSWER REQUEST"):]
                head = head[head.index("\n") + 1:]  # drop the label line
                # the stub prints "--- role ---\n<content>\n" per message: compare the whole printed block, byte for byte
                expected = f"--- system ---\n{system['content']}\n--- user ---\n{user['content']}\n"
                self.assertTrue(head.startswith(expected), "builder messages differ from the messages ask --dry-run prints")
                rest = head[len(expected):]
                self.assertTrue(rest.startswith("[dry run: no model was called]"), "user message ends elsewhere")


class Behaviour(unittest.TestCase):
    def test_open_eval_question_dropped_and_others_written(self):
        class FakeBuilder:
            def messages(self, question, terms):
                return [{"role": "system", "content": "s"}, {"role": "user", "content": question + "|" + terms}]
        open_q = json.loads((ROOT / "eval/questions.jsonl").read_text(encoding="utf-8").splitlines()[0])["question"]
        with tempfile.TemporaryDirectory() as d:
            d = Path(d)
            qf, af = d / "q.jsonl", d / "a.jsonl"
            qf.write_text(json.dumps({"id": "open1", "question": "  " + open_q.upper() + "!! "}) + "\n"
                          + json.dumps({"id": "b1", "question": "A totally different question about nothing"}) + "\n")
            af.write_text(json.dumps({"id": "open1", "answer": "x"}) + "\n" + json.dumps({"id": "b1", "answer": "y"}) + "\n")
            args = mb.argparse.Namespace(questions=str(qf), answers_file=str(af), terms_file=None, no_terms=True,
                                         prompts_only=False, out=None)
            rows, ids, stats = mb.build(args, builder=FakeBuilder())
        self.assertEqual(stats["dropped_open_eval"], ["open1"])
        self.assertEqual(ids, [{"id": "b1"}])
        self.assertEqual([m["role"] for m in rows[0]["messages"]], ["system", "user", "assistant"])
        self.assertEqual(rows[0]["messages"][1]["content"], "A totally different question about nothing|")

    def test_no_row_without_answer_or_terms(self):
        class FakeBuilder:
            def messages(self, question, terms):
                return [{"role": "system", "content": "s"}, {"role": "user", "content": terms}]
        with tempfile.TemporaryDirectory() as d:
            d = Path(d)
            qf, af, tf = d / "q.jsonl", d / "a.jsonl", d / "t.jsonl"
            qf.write_text("".join(json.dumps({"id": i, "question": f"question number {i} zzz"}) + "\n" for i in "abc"))
            af.write_text(json.dumps({"id": "a", "answer": "x"}) + "\n" + json.dumps({"id": "b", "answer": "x"}) + "\n")
            tf.write_text(json.dumps({"id": "a", "terms": "T-a"}) + "\n" + json.dumps({"id": "c", "terms": "T-c"}) + "\n")
            args = mb.argparse.Namespace(questions=str(qf), answers_file=str(af), terms_file=str(tf), no_terms=False,
                                         prompts_only=False, out=None)
            rows, ids, stats = mb.build(args, builder=FakeBuilder())
        self.assertEqual(ids, [{"id": "a"}])
        self.assertEqual(rows[0]["messages"][1]["content"], "T-a")
        self.assertEqual((stats["no_terms"], stats["no_answer"]), (1, 1))  # b has no terms; c has no answer

    def test_forbidden_paths_refused(self):
        with self.assertRaises(ValueError):
            mb.load_open_questions(files=["eval/hidden/x.jsonl"])
        with self.assertRaises(ValueError):
            mb.load_open_questions(files=["eval/m6/h6/items.jsonl"])


class Withhold(unittest.TestCase):
    """H-24: --withhold removes the seed chunk and the entries that quote it; the normal path is untouched."""

    @classmethod
    def setUpClass(cls):
        cls.builder = mb.RowBuilder()

    def test_filtered_entries_drop_entries_that_quote_a_banned_chunk(self):
        kb = self.builder.kb_entries
        e = next(r for r in kb.rows if r["sources"])
        banned = e["sources"][0]["id"]
        base = kb.ranked(e["title"], None, rerank=False)
        self.assertIn(e["id"], base)
        f = mb.FilteredEntries(kb, {banned})
        ranked = f.ranked(e["title"], None, rerank=False)
        self.assertNotIn(e["id"], ranked)
        self.assertIn(e["id"], f.dropped)
        for eid in ranked:
            self.assertNotIn(banned, [s["id"] for s in kb.byid[eid]["sources"]])
        # an unrelated ban changes nothing
        self.assertEqual(mb.FilteredEntries(kb, {"no-such-chunk"}).ranked(e["title"], None, rerank=False), base)

    def test_seed_chunk_and_quoting_entries_are_out_of_the_user_message(self):
        import build_packs_v3 as BP  # noqa: F401  (plan_pack is what the builder reuses)
        from kafka_sre_rag import config
        import retrieve as RT
        chunks = {c["id"]: c for c in RT.index(str(config.index_file(config.load())))[0]}
        found = 0
        for q in bank_sample(40):
            seed = q["seed_chunk_id"]
            normal = self.builder.messages(q["question"], DRY_EXPANSION)[1]["content"]
            probe = chunks[seed]["text"][:300]
            if probe not in normal:
                continue
            msgs, rec = self.builder.messages_withheld(q["question"], DRY_EXPANSION, seed)
            user = msgs[1]["content"]
            with self.subTest(id=q["id"]):
                self.assertEqual(msgs[0]["content"], self.builder.messages(q["question"], DRY_EXPANSION)[0]["content"])
                self.assertTrue(rec["seed_in_pack"])
                self.assertTrue(rec["applied"])
                self.assertEqual(rec["chunks"][0], seed)
                self.assertNotIn(probe, user)
                for cid in rec["chunks"]:
                    self.assertNotIn(chunks[cid]["text"][:300], user)
                self.assertNotEqual(user, normal)
                self.assertTrue(rec["backfill_ranks"])
                for eid in self.builder.kb_entries.byid:
                    if any(s["id"] in rec["chunks"] for s in self.builder.kb_entries.byid[eid]["sources"]):
                        self.assertNotIn(self.builder.kb_entries.byid[eid]["rendered"][:200], user)
            found += 1
            if found == 3:
                break
        self.assertEqual(found, 3, "needed 3 bank questions whose seed chunk is in the normal pack")

    def test_withhold_leaves_normal_messages_alone(self):
        q = bank_sample(20)[0]
        before = self.builder.messages(q["question"], DRY_EXPANSION)
        self.builder.messages_withheld(q["question"], DRY_EXPANSION, q["seed_chunk_id"])
        from kafka_sre_rag import retrieval
        self.assertEqual(retrieval.select.__module__, "kafka_sre_rag.retrieval")   # the patch is gone
        self.assertEqual(self.builder.messages(q["question"], DRY_EXPANSION), before)

    def test_unknown_seed_changes_nothing_in_the_pack(self):
        q = bank_sample(20)[1]
        msgs, rec = self.builder.messages_withheld(q["question"], DRY_EXPANSION, "no-such-chunk")
        self.assertEqual(msgs, self.builder.messages(q["question"], DRY_EXPANSION))
        self.assertFalse(rec["applied"])
        self.assertEqual(rec["chunks"], [])


class WithholdBuild(unittest.TestCase):
    def test_rows_record_the_withheld_and_normal_ids_lines_stay_plain(self):
        class FakeBuilder:
            def messages(self, question, terms):
                return [{"role": "system", "content": "s"}, {"role": "user", "content": "normal " + question}]

            def messages_withheld(self, question, terms, seed):
                return ([{"role": "system", "content": "s"}, {"role": "user", "content": "withheld " + question}],
                        {"seed_chunk_id": seed, "seed_in_pack": True, "chunks": [seed], "backfill_ranks": [7],
                         "entries_dropped": ["e1"], "applied": True})
        with tempfile.TemporaryDirectory() as d:
            d = Path(d)
            qf = d / "q.jsonl"
            qf.write_text(json.dumps({"id": "a", "question": "question a zzz", "seed_chunk_id": "c1"}) + "\n"
                          + json.dumps({"id": "b", "question": "question b zzz"}) + "\n")
            for withhold in (False, True):
                args = mb.argparse.Namespace(questions=str(qf), answers_file=None, terms_file=None, no_terms=True,
                                             prompts_only=True, out=None, withhold=withhold)
                rows, ids, stats = mb.build(args, builder=FakeBuilder())
                if withhold:
                    self.assertEqual([r["messages"][1]["content"] for r in rows], ["withheld question a zzz"])
                    self.assertEqual(ids[0]["withheld"]["chunks"], ["c1"])
                    self.assertEqual(stats["no_seed"], ["b"])
                    self.assertEqual(stats["withheld_applied"], 1)
                else:
                    self.assertEqual(ids, [{"id": "a"}, {"id": "b"}])   # byte-identical ids lines without --withhold
                    self.assertEqual(rows[0]["messages"][1]["content"], "normal question a zzz")
                    self.assertNotIn("withheld_applied", stats)


class B124aHardening(unittest.TestCase):
    """B124a F11, F14, F15 (fake builders: no retrieval, no model)."""

    class Fake:
        def __init__(self, in_pack=None):
            self.in_pack, self.seen = in_pack or {}, []

        def messages(self, question, terms):
            self.seen.append(question)
            return [{"role": "system", "content": "s"}, {"role": "user", "content": question + "|" + terms}]

        def messages_withheld(self, question, terms, seed):
            self.seen.append(question)
            inp = self.in_pack.get(seed, True)
            return ([{"role": "system", "content": "s"}, {"role": "user", "content": "w " + question}],
                    {"seed_chunk_id": seed, "seed_in_pack": inp, "chunks": [seed] if inp else [], "backfill_ranks": [],
                     "entries_dropped": ["e1"], "applied": True})

    def args(self, d, questions, withhold=False, terms=None, **kw):
        qf = Path(d) / "q.jsonl"
        qf.write_text("".join(json.dumps(q) + "\n" for q in questions))
        return mb.argparse.Namespace(questions=str(qf), answers_file=None, terms_file=terms, no_terms=terms is None,
                                     prompts_only=True, out=kw.get("out"), withhold=withhold,
                                     allow_missing_terms=kw.get("allow", False))

    def test_f11_evidence_is_part_of_the_question_and_items_without_it_are_unchanged(self):
        qs = [{"id": "a", "question": "How do I zz1?"}, {"id": "b", "question": "Why zz2?", "evidence": "Error: boom"},
              {"id": "c", "question": "Same zz3?", "evidence": ""}]
        with tempfile.TemporaryDirectory() as d:
            fb = self.Fake()
            rows, ids, stats = mb.build(self.args(d, qs), builder=fb)
        self.assertEqual(fb.seen, ["How do I zz1?", "Why zz2?\n\nEvidence:\nError: boom", "Same zz3?"])
        self.assertEqual([r["messages"][1]["content"] for r in rows],
                         ["How do I zz1?|", "Why zz2?\n\nEvidence:\nError: boom|", "Same zz3?|"])
        self.assertEqual(ids, [{"id": "a"}, {"id": "b"}, {"id": "c"}])

    def test_f11_withheld_rows_use_the_evidence_too(self):
        qs = [{"id": "b", "question": "Why zz2?", "evidence": "Error: boom", "seed_chunk_id": "c1"}]
        with tempfile.TemporaryDirectory() as d:
            fb = self.Fake()
            mb.build(self.args(d, qs, withhold=True), builder=fb)
        self.assertEqual(fb.seen, ["Why zz2?\n\nEvidence:\nError: boom"])

    def test_f14_the_ids_without_terms_are_listed(self):
        qs = [{"id": i, "question": f"question {i} zz"} for i in "abc"]
        with tempfile.TemporaryDirectory() as d:
            tf = Path(d) / "t.jsonl"
            tf.write_text(json.dumps({"id": "a", "terms": "T"}) + "\n")
            rows, ids, stats = mb.build(self.args(d, qs, terms=str(tf)), builder=self.Fake())
        self.assertEqual((stats["no_terms"], stats["no_terms_ids"]), (2, ["b", "c"]))

    def test_f14_the_terms_run_must_be_complete_unless_allowed(self):
        qs = [{"id": i, "question": f"question {i} zz"} for i in "ab"]
        with tempfile.TemporaryDirectory() as d:
            d = Path(d)
            tf = d / "t.jsonl"
            tf.write_text("".join(json.dumps({"id": i, "terms": "T"}) + "\n" for i in "ab"))
            with self.assertRaises(mb.TermsRefused):                     # no .done
                mb.check_terms_done(qs, tf)
            Path(str(tf) + ".done").write_text(json.dumps({"mode": "terms", "items": 1}))
            with self.assertRaises(mb.TermsRefused) as cm:               # fewer items than questions
                mb.check_terms_done(qs, tf)
            self.assertIn("1", str(cm.exception))
            mb.check_terms_done(qs, tf, allow_missing=True)
            Path(str(tf) + ".done").write_text(json.dumps({"mode": "terms", "items": 2}))
            mb.check_terms_done(qs, tf)
            Path(str(tf) + ".done").write_text(json.dumps({"mode": "terms", "items": 685}))   # one run serves several subsets
            mb.check_terms_done(qs, tf)
            # the command line: refused with exit 2, nothing written
            Path(str(tf) + ".done").unlink()
            out = d / "rows.jsonl"
            qf = d / "q.jsonl"
            qf.write_text("".join(json.dumps(q) + "\n" for q in qs))
            import contextlib
            import io
            err = io.StringIO()
            with contextlib.redirect_stderr(err):
                rc = mb.main(["--questions", str(qf), "--terms-file", str(tf), "--prompts-only", "--out", str(out)])
            self.assertEqual(rc, 2)
            self.assertIn("does not exist", err.getvalue())
            self.assertFalse(out.exists())

    def test_f14_the_real_terms_marker_of_night_2_passes_by_reading_only(self):
        tf = ROOT / "work/m8/night2/terms.jsonl"
        qf = ROOT / "work/m8/night2/draw/sft_questions.jsonl"
        if not (tf.is_file() and qf.is_file()):
            self.skipTest("night 2's files are not there")
        before = Path(str(tf) + ".done").read_bytes()
        mb.check_terms_done(mb.read_jsonl(qf), tf)
        mb.check_terms_done(mb.read_jsonl(ROOT / "work/m8/night2/draw/terms_questions.jsonl"), tf)
        self.assertEqual(Path(str(tf) + ".done").read_bytes(), before)

    def test_f15_only_withheld_rows_with_the_seed_in_the_pack_are_built_and_the_skips_are_counted(self):
        qs = [{"id": "a", "question": "qa zz", "seed_chunk_id": "c-in"}, {"id": "b", "question": "qb zz", "seed_chunk_id": "c-out"},
              {"id": "c", "question": "qc zz", "seed_chunk_id": "c-none"}]
        with tempfile.TemporaryDirectory() as d:
            fb = self.Fake({"c-in": True, "c-out": False, "c-none": None})
            rows, ids, stats = mb.build(self.args(d, qs, withhold=True), builder=fb)
        self.assertEqual([i["id"] for i in ids], ["a"])
        self.assertEqual((stats["withheld_skipped"], stats["withheld_skipped_ids"]), (2, ["b", "c"]))
        self.assertEqual(stats["withheld_applied"], 1)
        self.assertEqual(stats["written"], 1)


if __name__ == "__main__":
    unittest.main()
