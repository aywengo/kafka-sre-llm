"""B103: scripts/m8_gen.py, the local batched generator. Offline, CPU only, no real weights: a tiny random gemma4_text
model (hidden 64, 6 layers) with the real tokenizer files of the RE model folder (tokenizer only).

Everything that needs mlx runs in a subprocess of work/m8/venv/bin/python with --device cpu. The reply-parsing check runs
in .venv/bin/python, which has httpx and so can import kafka_sre_rag.generators (the m8 venv cannot).
Run:  work/m8/venv/bin/python -m unittest tests.test_m8_gen -v
"""
import importlib.util
import json
import os
import subprocess
import sys
import tempfile
import textwrap
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
VENV_PY = ROOT / "work" / "m8" / "venv" / "bin" / "python"
RE_PY = ROOT / ".venv" / "bin" / "python"
TOKDIR = Path(os.environ.get("M8_TEST_TOKENIZER_DIR", os.path.expanduser("~/.omlx/models/mlx-community/gemma-4-31b-it-4bit")))
HAVE = VENV_PY.exists() and (TOKDIR / "tokenizer.json").exists()
MAKE_TINY = None
if HAVE:   # B101's tiny-model builder text, read from its module (the test classes there are not collected from here)
    _spec = importlib.util.spec_from_file_location("b101_tiny", ROOT / "tests" / "test_m8_train.py")
    _mod = importlib.util.module_from_spec(_spec)
    _spec.loader.exec_module(_mod)
    MAKE_TINY = _mod.MAKE_TINY

QUESTIONS = [
    {"id": f"q{i}", "question": "How do I check the ISR of a topic in Strimzi? " + "Details about replication. " * (i * 3)}
    for i in range(5)
]


def run(py, args, **kw):
    return subprocess.run([str(py), "-I", *map(str, args)], capture_output=True, text=True, cwd=str(ROOT), **kw)


def jl(path):
    return [json.loads(l) for l in Path(path).read_text().splitlines() if l.strip()]


@unittest.skipUnless(HAVE, "needs work/m8/venv and the RE tokenizer files")
class Gen(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.TemporaryDirectory(prefix="b103_")
        cls.root = Path(cls.tmp.name)
        (cls.root / "make_tiny.py").write_text(MAKE_TINY)
        cls.model = cls.root / "tiny"
        r = run(VENV_PY, [cls.root / "make_tiny.py", "gemma4_text", cls.model, TOKDIR])
        assert r.returncode == 0, r.stderr[-2000:]
        cls.qfile = cls.root / "q.jsonl"
        cls.qfile.write_text("".join(json.dumps(q) + "\n" for q in QUESTIONS))

    @classmethod
    def tearDownClass(cls):
        cls.tmp.cleanup()

    def gen(self, mode, inp, out, *extra, model=None):
        return run(VENV_PY, [ROOT / "scripts" / "m8_gen.py", mode, "--model", model or self.model, "--base-tokenizer", TOKDIR,
                             "--input", inp, "--out", out, "--device", "cpu", "--max-tokens", "10", *extra])

    def driver(self, body):
        code = ("import sys, json\nsys.path.insert(0, %r)\nimport mlx.core as mx\nmx.set_default_device(mx.cpu)\n"
                "import m8_gen as G, m8_train as T\n" % str(ROOT / "scripts")) + textwrap.dedent(body)
        return run(VENV_PY, ["-c", code])

    def test_terms_prompt_is_the_served_render_byte_for_byte(self):
        r = self.driver(f'''
            from transformers import AutoTokenizer
            from kafka_sre_rag import prompts
            tok = AutoTokenizer.from_pretrained({str(self.model)!r})
            for q in {[x["question"] for x in QUESTIONS]!r}:
                msgs = prompts.expand_messages(q)
                mine = G.render(tok, msgs)
                served = tok.apply_chat_template(msgs, tokenize=False, add_generation_prompt=True, enable_thinking=False)
                assert mine == served == T.render_prompt(tok, msgs + [G.STUB]), "render differs"
                assert mine.encode() == served.encode() and mine.endswith("<|turn>model\\n<|channel>thought\\n<channel|>"), repr(mine[-50:])
                assert q.strip() in mine and msgs[0]["content"].strip() in mine
            items = G.load_items("terms", {str(self.qfile)!r})
            assert [i for i, _ in items] == {[q["id"] for q in QUESTIONS]!r}
            assert items[0][1] == prompts.expand_messages({QUESTIONS[0]["question"]!r})
            print("RENDER OK")
        ''')
        self.assertEqual(r.returncode, 0, r.stderr[-2500:])
        self.assertIn("RENDER OK", r.stdout)

    def test_reply_parsing_equals_re(self):
        replies = ["kafka isr min.insync.replicas", "  <think>plan the terms</think>\n kafka isr\n ", "<think>a</think>x<think>b</think> y ",
                   "<think>unclosed reasoning", "terms </think> stray", "\n\n", "a\n<think>\nmulti\nline\n</think>\nb"]
        code = ("import sys, json\nsys.path.insert(0, %r)\nsys.path.insert(0, %r)\n"
                "from kafka_sre_rag import generators as R\nimport m8_gen as G\n"
                "for t in json.loads(%r):\n    assert G.strip_think(t) == R.strip_think(t), t\n"
                "cfg = G.re_settings()\nprint('PARSE OK', cfg)\n") % (str(ROOT), str(ROOT / "scripts"), json.dumps(replies))
        r = run(RE_PY, ["-c", code])
        self.assertEqual(r.returncode, 0, r.stderr[-2500:])
        self.assertIn("PARSE OK", r.stdout)
        self.assertIn("'terms': {'max_tokens': 300, 'temperature': 0}", r.stdout)
        self.assertIn("'answer': {'max_tokens': 2048, 'temperature': 0}", r.stdout)

    def test_greedy_batch1_equals_batch4(self):
        r = self.driver(f'''
            from transformers import AutoTokenizer
            from mlx_lm import load
            model, tok = load({str(self.model)!r})
            items = G.load_items("terms", {str(self.qfile)!r})[:4]
            enc = [tok.encode(G.render(tok, m), add_special_tokens=False) for _, m in items]
            assert len({{len(e) for e in enc}}) > 1, "the test needs prompts of different lengths (padding)"
            one = [G.run_batch(model, tok, [e], 12)[1][0] for e in enc]
            four = G.run_batch(model, tok, enc, 12)[1]
            same = [a == b for a, b in zip(one, four)]
            print("SAME", same, [len(x) for x in one], [len(x) for x in four])
            assert all(same), (one, four)
            print("GREEDY OK")
        ''')
        self.assertEqual(r.returncode, 0, r.stdout[-1500:] + r.stderr[-2500:])
        self.assertIn("GREEDY OK", r.stdout)

    def test_keys_equal_input_ids_in_any_batch_order_and_resume_skips_done(self):
        out = self.root / "t_resume.jsonl"
        r1 = self.gen("terms", self.qfile, out, "--batch", "2", "--limit", "2")
        self.assertEqual(r1.returncode, 0, r1.stdout[-1500:] + r1.stderr[-2500:])
        first = out.read_bytes()
        self.assertEqual({x["id"] for x in jl(out)}, {"q0", "q1"})
        self.assertTrue(Path(str(out) + ".done").exists())
        out.with_name(out.name + ".done").unlink()
        with open(out, "ab") as f:
            f.write(b'{"id": "q2", "ter')   # a stop in the middle of a write
        r2 = self.gen("terms", self.qfile, out, "--batch", "3")
        self.assertEqual(r2.returncode, 0, r2.stdout[-1500:] + r2.stderr[-2500:])
        self.assertIn("2 done, 3 to do", r2.stdout)
        self.assertTrue(out.read_bytes().startswith(first), "done rows were rewritten")
        rows = jl(out)
        self.assertEqual(sorted(x["id"] for x in rows), sorted(q["id"] for q in QUESTIONS))
        self.assertEqual(len(rows), len(QUESTIONS))
        for x in rows:
            self.assertEqual(set(x) >= {"id", "terms", "raw", "prompt_tokens", "gen_tokens", "secs"}, True)
        done = json.loads(Path(str(out) + ".done").read_text())
        self.assertEqual(done["items"], 5)
        self.assertGreater(done["prompt_tokens"], 0)
        self.assertIn("peak_mem_gb", done)
        self.assertEqual(sum(1 for l in r2.stdout.splitlines() if l.startswith("item ")), 3)
        self.assertTrue(any(l.startswith("batch ") for l in r2.stdout.splitlines()))
        r3 = self.gen("terms", self.qfile, out, "--batch", "3")
        self.assertIn("nothing to do", r3.stdout)
        # the same questions in batches of 1 and 5 give the same keys and, greedy, the same text
        o1, o5 = self.root / "t_b1.jsonl", self.root / "t_b5.jsonl"
        self.assertEqual(self.gen("terms", self.qfile, o1, "--batch", "1").returncode, 0)
        self.assertEqual(self.gen("terms", self.qfile, o5, "--batch", "5").returncode, 0)
        k = lambda p: {x["id"]: x["raw"] for x in jl(p)}
        self.assertEqual(set(k(o1)), set(k(o5)))
        self.assertEqual(set(k(o1)), {q["id"] for q in QUESTIONS})
        print("batch 1 vs 5 raw equal:", k(o1) == k(o5))

    def test_answer_mode_reads_prompt_rows_with_sibling_ids(self):
        rows = self.root / "rows.jsonl"
        msgs = [{"messages": [{"role": "system", "content": "You are an SRE assistant."},
                              {"role": "user", "content": f"Question {i}. " + "context " * (5 * i)}]} for i in range(3)]
        rows.write_text("".join(json.dumps(m) + "\n" for m in msgs))
        rows.with_suffix(".ids.jsonl").write_text("".join(json.dumps({"id": f"a{i}"}) + "\n" for i in (2, 0, 1)))
        out = self.root / "ans.jsonl"
        r = self.gen("answer", rows, out, "--batch", "2")
        self.assertEqual(r.returncode, 0, r.stdout[-1500:] + r.stderr[-2500:])
        got = jl(out)
        self.assertEqual(sorted(x["id"] for x in got), ["a0", "a1", "a2"])
        self.assertTrue(all({"answer", "prompt_tokens", "gen_tokens", "secs"} <= set(x) for x in got))

    def test_a_model_folder_with_another_template_is_refused(self):
        bad = self.root / "bad_template"
        bad.mkdir()
        for f in self.model.iterdir():
            if f.name != "chat_template.jinja":
                (bad / f.name).symlink_to(f.resolve())
        (bad / "chat_template.jinja").write_text((TOKDIR / "chat_template.jinja").read_text() + "CHANGED")
        r = self.gen("terms", self.qfile, self.root / "bad.jsonl", model=bad)
        self.assertEqual(r.returncode, 3, r.stdout[-800:] + r.stderr[-800:])
        self.assertIn("differently from the base", r.stderr)
        self.assertFalse((self.root / "bad.jsonl").exists())

    # ---------------------------------------------------------------- B124a: F10, F11, F18
    def test_b124a_f10_settings_file_model_in_rows_and_no_home_path_in_the_marker(self):
        out = self.root / "f10_a.jsonl"
        r = self.gen("terms", self.qfile, out, "--limit", "2")
        self.assertEqual(r.returncode, 0, r.stdout[-800:] + r.stderr[-1500:])
        st = json.loads(Path(str(out) + ".settings.json").read_text())
        self.assertEqual(set(st), {"mode", "model", "adapter", "max_tokens", "temp", "seed", "input_sha256"})
        self.assertEqual((st["mode"], st["max_tokens"], st["temp"], st["seed"]), ("terms", 10, 0.0, 0))
        import hashlib
        self.assertEqual(st["input_sha256"], hashlib.sha256(self.qfile.read_bytes()).hexdigest())
        self.assertTrue(all(x.get("model") == "tiny" for x in jl(out)), jl(out)[0])
        done = Path(str(out) + ".done").read_text()
        self.assertEqual(json.loads(done)["model"], "tiny")
        self.assertNotIn(os.path.expanduser("~"), done + Path(str(out) + ".settings.json").read_text())

    def test_b124a_f10_a_resume_with_other_settings_is_refused_and_names_the_field(self):
        out = self.root / "f10_b.jsonl"
        self.assertEqual(self.gen("terms", self.qfile, out, "--limit", "2").returncode, 0)
        before = out.read_bytes()
        r = self.gen("terms", self.qfile, out, "--max-tokens", "11")
        self.assertEqual(r.returncode, 3, r.stdout[-500:] + r.stderr[-800:])
        self.assertIn("max_tokens", r.stderr)
        r = self.gen("terms", self.qfile, out, "--seed", "5")
        self.assertEqual(r.returncode, 3)
        self.assertIn("seed", r.stderr)
        other = self.root / "q_other.jsonl"
        other.write_text(self.qfile.read_text() + json.dumps({"id": "q9", "question": "more"}) + "\n")
        r = self.gen("terms", other, out)
        self.assertEqual(r.returncode, 3)
        self.assertIn("input_sha256", r.stderr)
        self.assertEqual(out.read_bytes(), before)

    def test_b124a_f10_a_resume_without_a_settings_file_is_refused_unless_adopted(self):
        out = self.root / "f10_c.jsonl"
        out.write_text(json.dumps({"id": "q0", "terms": "x", "raw": "x", "prompt_tokens": 1, "gen_tokens": 1, "secs": 1.0,
                                   "truncated": False, "empty": False}) + "\n")
        before = out.read_bytes()
        r = self.gen("terms", self.qfile, out)
        self.assertEqual(r.returncode, 3, r.stdout[-500:] + r.stderr[-800:])
        self.assertIn("--adopt-settings", r.stderr)
        self.assertEqual(out.read_bytes(), before)
        self.assertFalse(Path(str(out) + ".settings.json").exists())
        r = self.gen("terms", self.qfile, out, "--adopt-settings", "--limit", "2")
        self.assertEqual(r.returncode, 0, r.stdout[-800:] + r.stderr[-1500:])
        self.assertTrue(Path(str(out) + ".settings.json").exists())
        self.assertTrue(out.read_bytes().startswith(before))

    def test_b124a_f11_evidence_is_part_of_the_question_and_other_items_are_unchanged(self):
        r = self.driver(f'''
            from kafka_sre_rag import prompts
            plain = {{"id": "p", "question": "How do I check the ISR?"}}
            ev = {{"id": "e", "question": "Why is it failing?", "evidence": "Error: NotEnoughReplicas"}}
            empty = {{"id": "z", "question": "Same question", "evidence": ""}}
            f = G.Path({str(self.root / "f11.jsonl")!r})
            f.write_text("".join(json.dumps(x) + "\\n" for x in (plain, ev, empty)))
            items = dict(G.load_items("terms", f))
            assert items["p"] == prompts.expand_messages(plain["question"]), "plain item changed"
            assert items["z"] == prompts.expand_messages(empty["question"]), "empty evidence changed the item"
            assert items["e"] == prompts.expand_messages("Why is it failing?\\n\\nEvidence:\\nError: NotEnoughReplicas"), items["e"]
            assert "Error: NotEnoughReplicas" in items["e"][-1]["content"]
            print("ok")
        ''')
        self.assertEqual(r.returncode, 0, r.stdout[-500:] + r.stderr[-1500:])

    def test_b124a_f18_stop_token_must_be_an_eos_id_and_the_base_snapshot_is_the_frozen_one(self):
        r = self.driver(f'''
            class Tok:
                def __init__(self, eos): self.eos_token_ids = eos
                def convert_tokens_to_ids(self, t): return 106
            G.check_stop_token(Tok({{1, 106, 50}}))
            for bad in (set(), {{1, 50}}):
                try:
                    G.check_stop_token(Tok(bad))
                except G.GenRefused as e:
                    assert "<turn|>" in str(e)
                else:
                    raise SystemExit("not refused")
            root = G.Path({str(self.root / "snaps")!r})
            for n in ("aaa1111", "842da37abc", "zzz9999"):
                (root / n).mkdir(parents=True)
            assert G.default_base_tokenizer(root).name == "842da37abc", G.default_base_tokenizer(root)
            assert G.default_base_tokenizer(root / "nowhere") is None
            (root / "842da37abc").rmdir()
            assert G.default_base_tokenizer(root) is None, "fell back to another snapshot"
            print("ok")
        ''')
        self.assertEqual(r.returncode, 0, r.stdout[-500:] + r.stderr[-1500:])


if __name__ == "__main__":
    unittest.main()
