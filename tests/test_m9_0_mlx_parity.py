"""Offline tests of scripts/m9_0_mlx_parity.py (M9-0's Studio side of the parity run). CPU only: no mlx, no model.

The module's tables (the prompts' sha256, Appendix B's message hashes, Appendix C's shard hashes and blob ids) are patched to
small synthetic ones, so that the tests need no real prompts and no real model folder."""
import contextlib
import hashlib
import io
import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
import m9_0_mlx_parity as M  # noqa: E402

N = 5


def sha(b):
    return hashlib.sha256(b).hexdigest()


def make_prompts(d, n=N, break_msg=None, break_ids=None):
    rows = []
    for i in range(1, n + 1):
        ids = [2] + [100 + i * 7 + j for j in range(30 + i)]
        rows.append({"id": f"d7-{i:02d}", "messages_sha256": sha(f"m{i}".encode()), "prompt_sha256": sha(b"p"),
                     "prompt_ids": ids, "ids_sha256": M.ids_sha(ids), "n_prompt_tokens": len(ids)})
    msgs = {r["id"]: r["messages_sha256"] for r in rows}
    if break_msg:
        rows[break_msg]["messages_sha256"] = sha(b"wrong")
    if break_ids:
        rows[break_ids]["ids_sha256"] = sha(b"wrong")
    p = Path(d) / "parity_prompts.jsonl"
    p.write_text("".join(json.dumps(r) + "\n" for r in rows), encoding="utf-8")
    return p, msgs


def make_model(d, shard_bad=False, blob_bad=False):
    """A synthetic folder and the tables that describe it."""
    m = Path(d) / "model"
    m.mkdir()
    shards = {"model-00001-of-00002.safetensors": b"alpha" * 10, "model-00002-of-00002.safetensors": b"beta" * 10,
              "tokenizer.json": b"{}"}
    for k, v in shards.items():
        (m / k).write_bytes(v)
    (m / "config.json").write_bytes(b'{"a": 1}\n')
    (m / "extra.txt").write_bytes(b"not in appendix C\n")
    shard_tab = {k: sha(v) for k, v in shards.items()}
    blob_tab = {"config.json": hashlib.sha1(b"blob 9\0" + b'{"a": 1}\n').hexdigest()}
    if shard_bad:
        (m / "model-00002-of-00002.safetensors").write_bytes(b"tampered")
    if blob_bad:
        (m / "config.json").write_bytes(b'{"a": 2}\n')
    return m, shard_tab, blob_tab


class Base(unittest.TestCase):
    def setUp(self):
        self.td = tempfile.TemporaryDirectory()
        self.d = Path(self.td.name)
        self.addCleanup(self.td.cleanup)
        self.out = self.d / "out"

    def patched(self, prompts, msgs, model=None, n_rows=N):
        ps = [mock.patch.object(M, "N_ROWS", n_rows), mock.patch.object(M, "PROMPTS_SHA256", M.sha_file(prompts)),
              mock.patch.object(M, "MESSAGES_SHA256", msgs)]
        if model:
            ps += [mock.patch.object(M, "SHARD_SHA256", model[1]), mock.patch.object(M, "BLOB_IDS", model[2])]
        # no real engine may ever be built in these tests
        ps.append(mock.patch.object(M, "MLXEngine", side_effect=AssertionError("a model was loaded")))
        return ps

    def run_main(self, argv, prompts, msgs, model=None, n_rows=N):
        buf = io.StringIO()
        with contextlib.ExitStack() as st:
            for p in self.patched(prompts, msgs, model, n_rows):
                st.enter_context(p)
            with contextlib.redirect_stdout(buf):
                code = M.main(argv)
        return code, buf.getvalue()

    def argv(self, prompts, extra=()):
        return ["--prompts", str(prompts), "--out", str(self.out), *extra]


class TestTables(unittest.TestCase):
    def test_real_tables_have_the_appendix_sizes(self):
        self.assertEqual(len(M.MESSAGES_SHA256), 40)
        self.assertEqual(sorted(M.MESSAGES_SHA256), [f"d7-{i:02d}" for i in range(1, 41)])
        self.assertEqual(len(M.SHARD_SHA256), 14)  # 13 shards and tokenizer.json
        self.assertEqual(len(M.BLOB_IDS), 8)
        for v in list(M.MESSAGES_SHA256.values()) + list(M.SHARD_SHA256.values()):
            self.assertRegex(v, r"^[0-9a-f]{64}$")
        self.assertEqual(M.PROMPTS_SHA256, "23167f38cb1a08f87592a268fdca195ced836be63d4b2445f7045ef74238228b")
        self.assertEqual(M.EOS_IDS, (1, 106, 50))


class TestPromptChecks(Base):
    def test_wrong_prompts_sha256_exits_6_before_anything(self):
        prompts, msgs = make_prompts(self.d)
        with mock.patch.object(M, "MLXEngine", side_effect=AssertionError("loaded")):
            with contextlib.redirect_stdout(io.StringIO()) as buf:
                code = M.main(self.argv(prompts, ["--stub"]))  # the real PROMPTS_SHA256: the synthetic file cannot match
        self.assertEqual(code, 6)
        self.assertIn("prompts file sha256", buf.getvalue())
        self.assertFalse(self.out.exists())

    def test_wrong_messages_sha256_exits_6(self):
        prompts, msgs = make_prompts(self.d, break_msg=2)
        code, out = self.run_main(self.argv(prompts, ["--stub"]), prompts, msgs)
        self.assertEqual(code, 6)
        self.assertIn("d7-03: messages_sha256", out)
        self.assertFalse(self.out.exists())

    def test_wrong_row_count_exits_6(self):
        prompts, msgs = make_prompts(self.d)
        code, out = self.run_main(self.argv(prompts, ["--stub"]), prompts, msgs, n_rows=N + 1)
        self.assertEqual(code, 6)
        self.assertIn(f"{N} rows, expected {N + 1}", out)

    def test_ids_sha256_that_does_not_match_its_ids_exits_6(self):
        prompts, msgs = make_prompts(self.d, break_ids=1)
        code, out = self.run_main(self.argv(prompts, ["--stub"]), prompts, msgs)
        self.assertEqual(code, 6)
        self.assertIn("ids_sha256", out)


class TestModelChecks(Base):
    def test_shard_mismatch_exits_6_before_any_load(self):
        prompts, msgs = make_prompts(self.d)
        model = make_model(self.d, shard_bad=True)
        for extra in (["--stub"], []):  # with and without the stub: MLXEngine is patched to fail if reached
            code, out = self.run_main(self.argv(prompts, ["--model", str(model[0]), *extra]), prompts, msgs, model)
            self.assertEqual(code, 6, out)
            self.assertIn("model-00002-of-00002.safetensors", out)
        self.assertFalse(self.out.exists())

    def test_missing_shard_exits_6(self):
        prompts, msgs = make_prompts(self.d)
        model = make_model(self.d)
        (model[0] / "model-00001-of-00002.safetensors").unlink()
        code, out = self.run_main(self.argv(prompts, ["--model", str(model[0]), "--stub"]), prompts, msgs, model)
        self.assertEqual(code, 6)
        self.assertIn("missing", out)

    def test_blob_mismatch_exits_6_unless_that_file_is_waived(self):
        prompts, msgs = make_prompts(self.d)
        model = make_model(self.d, blob_bad=True)
        base = ["--model", str(model[0]), "--check-only"]
        code, out = self.run_main(self.argv(prompts, base), prompts, msgs, model)
        self.assertEqual(code, 6)
        self.assertIn("blob id mismatch: config.json", out)
        code, out = self.run_main(self.argv(prompts, base + ["--allow-blob-mismatch", "config.json"]), prompts, msgs, model)
        self.assertEqual(code, 0, out)
        self.assertIn("blob WAIVED config.json", out)
        # a shard can never be waived
        code, out = self.run_main(self.argv(prompts, base + ["--allow-blob-mismatch", "tokenizer.json"]), prompts, msgs, model)
        self.assertEqual(code, 6)
        # a shard, a name that is not exact, and a name that is not in Appendix C are refused too
        for bad in ("model-00001-of-00002.safetensors", "config.json,tokenizer.json", "*.json", "extra.txt"):
            code, out = self.run_main(self.argv(prompts, base + ["--allow-blob-mismatch", bad]), prompts, msgs, model)
            self.assertEqual(code, 6, bad)
            self.assertIn("can be waived", out)

    def test_waiver_records_both_blob_ids(self):
        prompts, msgs = make_prompts(self.d)
        model = make_model(self.d, blob_bad=True)
        code, out = self.run_main(self.argv(prompts, ["--model", str(model[0]), "--stub", "--allow-blob-mismatch",
                                                      "config.json"]), prompts, msgs, model)
        self.assertEqual(code, 0, out)
        w = json.loads((self.out / "parity.done").read_text())["model_check"]["blobs_waived"]
        self.assertEqual([x["file"] for x in w], ["config.json"])
        self.assertEqual(w[0]["want"], model[2]["config.json"])
        self.assertEqual(w[0]["got"], M.blob_id(model[0] / "config.json"))
        self.assertNotEqual(w[0]["got"], w[0]["want"])

    def licensed_model(self):
        """The synthetic folder with LICENSE and NOTICE pinned in the table (and README.md unpinned), then removed."""
        model = make_model(self.d)
        tab = dict(model[2])
        for n in ("LICENSE", "NOTICE"):
            (model[0] / n).write_bytes(n.encode())
            tab[n] = hashlib.sha1(b"blob %d\0" % len(n) + n.encode()).hexdigest()
        return model[0], model[1], tab

    def check(self, model, *waive, prompts_msgs=None):
        prompts, msgs = make_prompts(self.d)
        extra = [x for w in waive for x in ("--allow-blob-mismatch", w)]
        return self.run_main(self.argv(prompts, ["--model", str(model[0]), "--check-only", *extra]), prompts, msgs, model)

    def test_missing_license_notice_readme_are_waivable_and_recorded(self):
        model = self.licensed_model()
        (model[0] / "LICENSE").unlink()
        (model[0] / "NOTICE").unlink()
        code, out = self.check(model, "LICENSE", "NOTICE", "README.md")
        self.assertEqual(code, 0, out)
        self.assertEqual(out.count("blob WAIVED"), 3)
        prompts, msgs = make_prompts(self.d)
        with contextlib.ExitStack() as st:
            for p in self.patched(prompts, msgs, model):
                st.enter_context(p)
            with contextlib.redirect_stdout(io.StringIO()):
                rec = M.check_model_folder(model[0], ("LICENSE", "NOTICE", "README.md"))
        self.assertEqual(sorted((w["name"], w["got"], w["reason"]) for w in rec["blobs_waived"]),
                         [("LICENSE", None, "missing"), ("NOTICE", None, "missing"), ("README.md", None, "missing")])
        self.assertEqual({w["name"]: w["want"] for w in rec["blobs_waived"]}["LICENSE"], model[2]["LICENSE"])
        self.assertIsNone({w["name"]: w["want"] for w in rec["blobs_waived"]}["README.md"])

    def test_a_missing_file_that_is_not_waived_is_refused(self):
        model = self.licensed_model()
        (model[0] / "LICENSE").unlink()
        code, out = self.check(model, "NOTICE")
        self.assertEqual(code, 6)
        self.assertIn("Appendix C file missing: LICENSE", out)

    def test_a_present_waived_file_that_matches_is_not_recorded(self):
        model = self.licensed_model()
        (model[0] / "README.md").write_text("readme\n")
        code, out = self.check(model, "LICENSE", "README.md")
        self.assertEqual(code, 0, out)
        self.assertNotIn("WAIVED", out)

    def test_missing_tokenizer_config_is_refused_even_when_waived(self):
        model = make_model(self.d)
        tab = dict(model[2], **{"tokenizer_config.json": "0" * 40})
        model = (model[0], model[1], tab)
        code, out = self.check(model, "tokenizer_config.json")
        self.assertEqual(code, 6)
        self.assertIn("Appendix C file missing: tokenizer_config.json", out)
        (model[0] / "tokenizer_config.json").write_bytes(b"{}")  # present and different: the mismatch can be waived
        self.assertEqual(self.check(model, "tokenizer_config.json")[0], 0)

    def test_missing_shard_is_refused_even_when_waived(self):
        model = make_model(self.d)
        (model[0] / "model-00001-of-00002.safetensors").unlink()
        for name in ("model-00001-of-00002.safetensors", "tokenizer.json"):
            code, out = self.check(model, name)
            self.assertEqual(code, 6, name)
            self.assertIn("can be waived", out)

    def test_check_only_passes_prints_the_tree_hash_and_writes_nothing(self):
        prompts, msgs = make_prompts(self.d)
        model = make_model(self.d)
        code, out = self.run_main(self.argv(prompts, ["--model", str(model[0]), "--check-only"]), prompts, msgs, model)
        self.assertEqual(code, 0, out)
        want = sha("".join(f"{k} {sha(v)}\n" for k, v in sorted(
            (p.name, p.read_bytes()) for p in model[0].iterdir())).encode())
        self.assertIn(f"tree_hash={want}", out)
        self.assertIn("files=5", out)
        self.assertFalse(self.out.exists())

    def test_blob_id_equals_git_hash_object(self):
        f = self.d / "x.txt"
        f.write_bytes(b"some bytes\n")
        git = subprocess.run(["git", "hash-object", str(f)], capture_output=True, text=True, check=True).stdout.strip()
        self.assertEqual(M.blob_id(f), git)

    def test_symbolic_link_in_the_folder_is_refused(self):
        prompts, msgs = make_prompts(self.d)
        model = make_model(self.d)
        os.symlink(model[0] / "extra.txt", model[0] / "link.txt")
        code, out = self.run_main(self.argv(prompts, ["--model", str(model[0]), "--check-only"]), prompts, msgs, model)
        self.assertEqual(code, 6)
        self.assertIn("symbolic link", out)


class TestRun(Base):
    def setUp(self):
        super().setUp()
        self.prompts, self.msgs = make_prompts(self.d)
        self.model = make_model(self.d)

    def run_stub(self, *extra, with_model=True):
        argv = self.argv(self.prompts, ["--stub", *extra])
        if with_model:
            argv += ["--model", str(self.model[0])]
        return self.run_main(argv, self.prompts, self.msgs, self.model if with_model else None)

    def rows(self, name):
        return [json.loads(x) for x in (self.out / name).read_text(encoding="utf-8").splitlines()]

    def test_output_fields_and_markers(self):
        code, out = self.run_stub()
        self.assertEqual(code, 0, out)
        rows = self.rows("parity_answers.jsonl")
        self.assertEqual([r["id"] for r in rows], [f"d7-{i:02d}" for i in range(1, N + 1)])
        want = {"id", "engine", "ids_sha256", "n_prompt_tokens", "output_ids", "n_output_tokens", "finish", "wall_s", "text"}
        for r in rows:
            self.assertEqual(set(r), want)
            self.assertEqual(r["engine"], "mlx_bf16")
            self.assertEqual(r["n_output_tokens"], len(r["output_ids"]))
            self.assertIn(r["finish"], ("stop", "length"))
            if r["finish"] == "stop":
                self.assertEqual(r["output_ids"][-1], 106)
            else:
                self.assertEqual(len(r["output_ids"]), 2048)
            self.assertIsInstance(r["text"], str)
        rep = self.rows("self_repeat.jsonl")
        self.assertEqual([r["id"] for r in rep], ["d7-01", "d7-02", "d7-03"])
        for r in rep:
            self.assertEqual(set(r), {"id", "engine", "ids_sha256", "same_first_256", "first_divergence", "wall_s"})
            self.assertTrue(r["same_first_256"])
            self.assertIsNone(r["first_divergence"])
        done = json.loads((self.out / "parity.done").read_text())
        self.assertEqual((done["n_answers"], done["n_self_repeat"], done["n_self_repeat_same"]), (N, 3, 3))
        for k in ("versions", "tree_hash", "hours", "n_truncated"):
            self.assertIn(k, done)
        self.assertEqual(set(done["versions"]), {"mlx", "mlx_lm", "python"})
        self.assertEqual(done["tree_hash"], done["model_check"]["tree_hash"])
        self.assertEqual(out.count("PARITY ITEM "), N)  # one line per prompt
        self.assertNotIn("output_ids", out)
        lc = self.rows("load_check.jsonl")
        self.assertEqual(len(lc), 1)
        self.assertTrue(lc[0]["ok"])
        self.assertEqual(lc[0]["mode"], "text")
        self.assertFalse((self.out / "parity.partial.json").exists())

    def test_second_run_is_a_no_op(self):
        self.run_stub()
        files = {p.name: (p.read_bytes(), p.stat().st_mtime_ns) for p in self.out.iterdir()}
        code, out = self.run_stub()
        self.assertEqual(code, 0)
        self.assertIn("nothing to do", out)
        self.assertEqual(files, {p.name: (p.read_bytes(), p.stat().st_mtime_ns) for p in self.out.iterdir()})

    def test_resume_after_a_hard_stop_equals_one_full_run(self):
        code, out = self.run_stub("--stub-step-s", "0.05", "--hard-stop-h", "0.00004")  # about 0.14 s
        self.assertEqual(code, 5, out)
        part = json.loads((self.out / "parity.partial.json").read_text())
        n1 = len(self.rows("parity_answers.jsonl"))
        self.assertTrue(0 < n1 < N, n1)
        self.assertEqual(part["n_answers"], n1)
        self.assertEqual(part["phase"], "answers")
        self.assertEqual(part["of"], N)
        self.assertFalse((self.out / "parity.done").exists())
        for r in self.rows("parity_answers.jsonl"):  # complete rows only
            self.assertEqual(r["n_output_tokens"], len(r["output_ids"]))
        code, out = self.run_stub()
        self.assertEqual(code, 0, out)
        self.assertEqual(out.count("PARITY ITEM "), N - n1)  # only the missing ones
        self.assertTrue((self.out / "parity.done").exists())
        self.assertFalse((self.out / "parity.partial.json").exists())
        resumed = {r["id"]: (r["output_ids"], r["text"], r["finish"]) for r in self.rows("parity_answers.jsonl")}
        full = Path(self.td.name) / "full"
        code, _ = self.run_main(["--prompts", str(self.prompts), "--out", str(full), "--stub"], self.prompts, self.msgs)
        self.assertEqual(code, 0)
        again = {json.loads(x)["id"]: (json.loads(x)["output_ids"], json.loads(x)["text"], json.loads(x)["finish"])
                 for x in (full / "parity_answers.jsonl").read_text().splitlines()}
        self.assertEqual(resumed, again)

    def test_hard_stop_before_the_first_prompt(self):
        code, out = self.run_stub("--hard-stop-h", "0")
        self.assertEqual(code, 5)
        self.assertEqual(json.loads((self.out / "parity.partial.json").read_text())["n_answers"], 0)
        self.assertFalse((self.out / "parity_answers.jsonl").exists())

    def test_hard_stop_in_the_self_repeat_phase(self):
        code, _ = self.run_stub()
        self.assertEqual(code, 0)
        (self.out / "parity.done").unlink()
        (self.out / "self_repeat.jsonl").unlink()
        code, out = self.run_stub("--hard-stop-h", "0")
        self.assertEqual(code, 5)
        self.assertEqual(json.loads((self.out / "parity.partial.json").read_text())["phase"], "self_repeat")

    def test_load_failure_stops_with_3_and_no_fallback(self):
        code, out = self.run_stub("--stub-load-fail")
        self.assertEqual(code, 3, out)
        self.assertIn("LOAD CHECK FAILED", out)
        self.assertIn("no fallback", out)
        lc = self.rows("load_check.jsonl")
        self.assertFalse(lc[0]["ok"])
        self.assertEqual(lc[0]["error_type"], "RuntimeError")
        self.assertFalse((self.out / "parity_answers.jsonl").exists())
        self.assertFalse((self.out / "parity.done").exists())

    def test_rows_of_another_prompt_set_are_refused(self):
        self.run_stub()
        rows = self.rows("parity_answers.jsonl")
        rows[0]["ids_sha256"] = sha(b"other")
        (self.out / "parity_answers.jsonl").write_text("".join(json.dumps(r) + "\n" for r in rows))
        (self.out / "parity.done").unlink()
        code, out = self.run_stub()
        self.assertEqual(code, 6)
        self.assertIn("does not belong", out)

    def test_greedy_stub_is_deterministic_and_respects_max_tokens(self):
        e = M.StubEngine()
        ids = [2, 5, 6, 7]
        self.assertEqual(e.generate(ids, 2048), e.generate(ids, 2048))
        short = e.generate(ids, 3)[0]
        self.assertEqual(len(short), 3)
        self.assertEqual(e.generate(ids, 3)[2], "length")


class TestNoMlx(unittest.TestCase):
    def test_no_mlx_module_is_imported_in_stub_mode(self):
        code = f"""
import sys, tempfile, json, contextlib, io
from pathlib import Path
from unittest import mock
sys.path.insert(0, {str(ROOT / 'tests')!r}); sys.path.insert(0, {str(ROOT / 'scripts')!r})
import test_m9_0_mlx_parity as T
import m9_0_mlx_parity as M
with tempfile.TemporaryDirectory() as d:
    prompts, msgs = T.make_prompts(d)
    with mock.patch.object(M, 'N_ROWS', T.N), mock.patch.object(M, 'PROMPTS_SHA256', M.sha_file(prompts)), \\
         mock.patch.object(M, 'MESSAGES_SHA256', msgs):
        with contextlib.redirect_stdout(io.StringIO()):
            rc = M.main(['--prompts', str(prompts), '--out', str(Path(d) / 'o'), '--stub'])
bad = sorted(m for m in sys.modules if m == 'mlx' or m.startswith('mlx.') or m.startswith('mlx_'))
print(json.dumps({{'rc': rc, 'mlx_modules': bad}}))
"""
        r = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True)
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertEqual(json.loads(r.stdout.strip().splitlines()[-1]), {"rc": 0, "mlx_modules": []})


if __name__ == "__main__":
    unittest.main()
