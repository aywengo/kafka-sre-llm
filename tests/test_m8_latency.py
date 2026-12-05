"""B250 (M8 / KAF-5): scripts/m8_latency.py, P-29's latency runner and its prompt draw (C10; B247's contract, section 2.7).

  - Pure: the draw (the rule, determinism, written once, refusals), the prompts check, the median and p90 arithmetic, the
    message hash, the process-tree resident memory (a child that holds 300 MB is counted) and the guard as the tree's root.
  - Stub: `run --stub` in a subprocess whose `mlx` is a stand-in that fails on import: one line per prompt, the record, resume
    by id after a SIGTERM and after --until, a failure that fires once, refusals; no text in any line.
  - Through ask: synthetic development rows built by scripts/m8_build_rows.py --prompts-only (B211's builder, a code path
    independent of this script) from synthetic questions and terms; `run --stub-generator` answers 10 drawn prompts at batch 1
    through kafka_sre_rag.pipeline.ask with RE's options and a stand-in model, after checking each id's messages against its
    frozen row by sha256; changed terms for one id make the messages differ, which is refused (6), and --on-mismatch frozen
    (the fallback) records it. Needs the reranker in the local cache, the catalogues and the entries record (it skips without).

  .venv/bin/python -m unittest tests.test_m8_latency -v
"""
import json
import os
import random
import re
import shutil
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
import m8_latency as L  # noqa: E402

SCRIPT = ROOT / "scripts" / "m8_latency.py"
PY = str(ROOT / ".venv" / "bin" / "python") if (ROOT / ".venv" / "bin" / "python").exists() else sys.executable
GUARD = ROOT / "scripts" / "run_guarded.py"
FAKE_MLX = 'raise ImportError("B250 test: this path must not import mlx")\n'
HAVE_ASK = (Path(os.path.expanduser("~/.cache/huggingface/hub/models--BAAI--bge-reranker-v2-m3")).is_dir()
            and (ROOT / "work" / "m4" / "catalogues" / "CATALOGUES.json").exists()
            and (ROOT / "kafka_sre_rag" / "kb_entries.json").exists())
LINE_OK = re.compile(r"^(LAT|DRAW) [A-Z]+( [a-z_0-9]+=[^\s=]+)*( \(.*\))?$")

QUESTIONS = [
    "How do I find under-replicated partitions in a Kafka cluster?",
    "A Strimzi Kafka pod is in CrashLoopBackOff. What should I check first?",
    "How do I see the consumer lag of a consumer group?",
    "What does min.insync.replicas do when a broker goes down?",
    "An Argo CD application stays OutOfSync after a sync. Why?",
    "How do I restart a Kafka broker managed by Strimzi safely?",
    "Why does a KafkaTopic resource show NotReady in Strimzi?",
    "How do I check which broker is the active controller in KRaft mode?",
    "A Kubernetes pod is Pending with insufficient memory. What now?",
    "How do I increase the partition count of a Kafka topic?",
    "What is unclean leader election and when is it enabled?",
    "How do I roll back an Argo CD application to an earlier revision?",
]
TERMS = ["kafka under-replicated partitions isr", "strimzi crashloopbackoff kafka pod logs", "consumer group lag offsets",
         "min.insync.replicas acks broker failure", "argocd outofsync sync diff", "strimzi rolling restart broker annotation",
         "kafkatopic notready topic operator", "kraft active controller quorum", "pending pod insufficient memory requests",
         "kafka topic partitions alter", "unclean.leader.election.enable data loss", "argocd rollback history revision"]


def run(cmd, timeout=900, env=None, **kw):
    e = dict(os.environ)
    e.update(env or {})
    return subprocess.run(cmd, capture_output=True, text=True, cwd=str(ROOT), timeout=timeout, env=e, **kw)


def rows_and_ids(d, n=40):
    d = Path(d)
    d.mkdir(parents=True, exist_ok=True)
    rows, ids = d / "dev_rows.jsonl", d / "dev_rows.ids.jsonl"
    rows.write_text("".join(json.dumps({"messages": [{"role": "system", "content": "s"},
                                                     {"role": "user", "content": f"u{i}"}]}) + "\n" for i in range(n)))
    ids.write_text("".join(json.dumps({"id": f"dev-{i:02d}"}) + "\n" for i in range(n)))
    return rows


class Pure(unittest.TestCase):
    def test_median_and_p90(self):
        xs = [5.0, 1.0, 9.0, 3.0, 7.0, 2.0, 10.0, 4.0, 8.0, 6.0]
        self.assertEqual(L.median(xs), 5.5)
        self.assertEqual(L.p90(xs), 10.0)                 # n = 10: index min(9, 9) of the sorted values
        self.assertEqual(L.p90(list(range(1, 21))), 19)   # n = 20: index 18
        self.assertEqual(L.p90([3.0]), 3.0)
        self.assertIsNone(L.p90([]))

    def test_message_hash_is_canonical(self):
        a = [{"role": "system", "content": "x"}, {"role": "user", "content": "y"}]
        b = [{"content": "x", "role": "system"}, {"content": "y", "role": "user"}]
        self.assertEqual(L.msg_sha(a), L.msg_sha(b))
        self.assertNotEqual(L.msg_sha(a), L.msg_sha(a[:1]))

    def test_draw_rule_determinism_and_written_once(self):
        with tempfile.TemporaryDirectory() as t:
            rows = rows_and_ids(t)
            r1, r2 = L.draw_record(rows, 0, 10), L.draw_record(rows, 0, 10)
            self.assertEqual(r1, r2)
            ids = [f"dev-{i:02d}" for i in range(40)]
            self.assertEqual(r1["ids"], sorted(random.Random(0).sample(sorted(ids), 10)))
            self.assertEqual(r1["ids_sha256"], L.sha_json(r1["ids"]))
            self.assertNotEqual(L.draw_record(rows, 1, 10)["ids"], r1["ids"])
            out = Path(t) / "line_n" / "p.json"
            p = run([PY, str(SCRIPT), "draw", "--rows", str(rows), "--out", str(out)])
            self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
            self.assertFalse(out.exists())                   # without --write
            self.assertRegex(p.stdout, r"DRAW latency n=10 sha256=[0-9a-f]{12}")
            for _ in range(2):                               # written once; the same bytes again are a no-op
                p = run([PY, str(SCRIPT), "draw", "--rows", str(rows), "--out", str(out), "--write"])
                self.assertEqual(p.returncode, 0, p.stdout)
            self.assertEqual(json.loads(out.read_text())["ids"], r1["ids"])
            p = run([PY, str(SCRIPT), "draw", "--rows", str(rows), "--out", str(out), "--write", "--seed", "1"])
            self.assertEqual(p.returncode, 6, p.stdout)
            rec, _ = L.check_prompts(out)
            self.assertEqual(rec["ids"], r1["ids"])
            bad = json.loads(out.read_text())
            bad["ids"][0] = "dev-99"
            (Path(t) / "bad.json").write_text(json.dumps(bad))
            with self.assertRaises(L.Refused):
                L.check_prompts(Path(t) / "bad.json")
            with open(rows, "a") as f:                       # the source changed after the draw
                f.write(json.dumps({"messages": []}) + "\n")
            with self.assertRaises(L.Refused):
                L.check_prompts(out)

    def test_tree_rss_counts_a_child(self):
        before = L.tree_rss_kb(os.getpid())
        child = subprocess.Popen([sys.executable, "-c", "import sys, time\nb = bytearray(300 * 2**20)\nfor i in range(0, len(b), 4096):"
                                  "\n    b[i] = 1\nprint('ready', flush=True)\ntime.sleep(60)"], stdout=subprocess.PIPE, text=True)
        try:
            self.assertEqual(child.stdout.readline().strip(), "ready")
            after = L.tree_rss_kb(os.getpid())
            self.assertGreater(after - before, 250 * 1024)
        finally:
            child.kill()
            child.wait()
            child.stdout.close()

    def test_the_guard_is_the_root(self):
        with tempfile.TemporaryDirectory() as t:
            log = Path(t) / "g.log"
            code = "import sys; sys.path.insert(0, 'scripts'); import m8_latency as L; print('ROOT', L.guard_root()[1])"
            p = run([sys.executable, str(GUARD), "--log", str(log), "--max-restarts", "0", "--", PY, "-c", code])
            self.assertEqual(p.returncode, 0, log.read_text() if log.exists() else p.stderr)
            self.assertIn("ROOT guard", log.read_text())
        self.assertEqual(L.guard_root()[1] in ("guard", "self"), True)


class Stub(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = Path(tempfile.mkdtemp(prefix="b250_lat_stub_"))
        fake = cls.tmp / "fake" / "mlx"
        fake.mkdir(parents=True)
        (fake / "__init__.py").write_text(FAKE_MLX)
        cls.env = {"PYTHONPATH": str(cls.tmp / "fake")}

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.tmp, ignore_errors=True)

    def lat(self, out, *extra):
        return run([PY, str(SCRIPT), "run", "--build", "N2stub", "--model", str(self.tmp / "model"), "--prompts",
                    str(self.tmp / "none.json"), "--out", str(out), "--stub", *extra], env=self.env, timeout=300)

    def check_lines(self, text):
        for l in text.splitlines():       # stop and refusal lines carry a fixed reason after rc= or REFUSED
            if (l.startswith("LAT ") or l.startswith("DRAW ")) and not any(x in l for x in (" rc=", "REFUSED", "WATCHDOG")):
                self.assertRegex(l, LINE_OK)

    def test_stub_run_record_and_lines(self):
        out = self.tmp / "a.jsonl"
        p = self.lat(out)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        items = [l for l in p.stdout.splitlines() if l.startswith("LAT ITEM")]
        self.assertEqual(len(items), 10)
        self.assertRegex(items[0], r"^LAT ITEM build=N2stub i=1/10 id=stub-01 s=\S+ ctx_tok=\d+ ans_tok=\d+ rss_gb=\S+ mx_peak_gb=\S+$")
        self.assertRegex(p.stdout, r"LAT END build=N2stub median_s=\S+ p90_s=\S+")
        self.check_lines(p.stdout)
        d = json.loads(Path(str(out) + ".done").read_text())
        for k in ("build", "model", "model_tree_hash", "n", "median_s", "p90_s", "ctx_tok_median", "rss_peak_gb", "mx_peak_gb",
                  "load_s", "prompts_ids_sha256", "script_sha256"):
            self.assertIn(k, d)
        self.assertEqual(d["n"], 10)
        self.assertEqual(d["ctx_tok_median"], 1005.5)
        self.assertGreater(d["rss_peak_gb"], 0.0)
        p = self.lat(out)
        self.assertEqual(p.returncode, 0)
        self.assertIn("already done", p.stdout)

    def test_resume_by_id_after_sigterm_and_until(self):
        out = self.tmp / "b.jsonl"
        p = self.lat(out, "--stub-sigterm-at", "4")
        self.assertEqual(p.returncode, 143, p.stdout)
        self.assertEqual(len(L.read_items(out)), 4)
        p = self.lat(out, "--stub-step-s", "0.2", "--until", "2026-12-04T00:00", "--fake-now", "2026-12-03T23:59:59",
                     "--clock-speed", "1")
        self.assertEqual(p.returncode, 5, p.stdout)
        n_mid = len(L.read_items(out))
        self.assertTrue(4 < n_mid < 10, n_mid)
        p = self.lat(out, "--stub-fail", f"item:{n_mid + 1}")
        self.assertEqual(p.returncode, 1, p.stdout)
        p = self.lat(out, "--stub-fail", f"item:{n_mid + 1}")
        self.assertEqual(p.returncode, 0, p.stdout)          # fires once
        items = L.read_items(out)
        self.assertEqual([it["id"] for it in items], [f"stub-{i:02d}" for i in range(1, 11)])
        d = json.loads(Path(str(out) + ".done").read_text())
        self.assertEqual(d["n"], 10)
        self.assertEqual(d["median_s"], round(L.median([it["s"] for it in items]), 3))
        self.assertEqual(d["p90_s"], round(L.p90([it["s"] for it in items]), 3))
        self.check_lines(p.stdout)

    def test_stub_draw_and_fails_twice(self):
        prompts = self.tmp / "line_n" / "latency_prompts.json"
        p = run([PY, str(SCRIPT), "draw", "--stub", "--out", str(prompts), "--write"], env=self.env)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        rec = json.loads(prompts.read_text())
        self.assertTrue(rec["stub"])
        self.assertEqual(rec["ids"], [f"stub-{i:02d}" for i in range(1, 11)])
        for k in ("seed", "source", "source_sha256", "source_ids_sha256", "ids", "ids_sha256"):
            self.assertIn(k, rec)
        out = self.tmp / "e.jsonl"
        base = [PY, str(SCRIPT), "run", "--build", "N2stub", "--model", str(self.tmp / "model"), "--prompts", str(prompts),
                "--out", str(out), "--stub"]
        for rc in (1, 1, 0):                                 # --stub-fail-times 2: a run that fails twice
            p = run(base + ["--stub-fail", "item:3", "--stub-fail-times", "2"], env=self.env)
            self.assertEqual(p.returncode, rc, p.stdout)
        self.assertEqual(json.loads(Path(str(out) + ".done").read_text())["prompts_ids_sha256"], rec["ids_sha256"])
        out2 = self.tmp / "f.jsonl"
        for rc in (9, 9, 0):                                 # the same through M8_STUB_FAIL_TIMES
            p = run(base[:-2] + [str(out2), "--stub", "--stub-watchdog", "load"], env={**self.env, "M8_STUB_FAIL_TIMES": "2"})
            self.assertEqual(p.returncode, rc, p.stdout)
        p = run([PY, str(SCRIPT), "run", "--build", "N2bf16", "--model", str(self.tmp / "model"), "--prompts", str(prompts),
                 "--out", str(self.tmp / "g.jsonl"), "--dry-run"], env=self.env)
        self.assertEqual(p.returncode, 6, p.stdout)          # a real run refuses a stub draw
        self.assertIn("stub draw", p.stdout)

    def test_refusals(self):
        out = self.tmp / "c.jsonl"
        out.write_text(json.dumps({"id": "stub-01", "build": "N2other", "s": 1.0}) + "\n")
        p = self.lat(out)
        self.assertEqual(p.returncode, 6, p.stdout)
        p = run([PY, str(SCRIPT), "run", "--build", "x", "--model", "m", "--prompts", str(self.tmp / "missing.json"), "--out",
                 str(self.tmp / "d.jsonl"), "--dry-run"])
        self.assertEqual(p.returncode, 6, p.stdout)
        self.assertFalse((self.tmp / "d.jsonl").exists())
        p = run([PY, str(SCRIPT), "run", "--build", "x"])
        self.assertEqual(p.returncode, 6)


@unittest.skipUnless(HAVE_ASK, "needs the reranker in the local cache, the catalogues and the entries record")
class ThroughAsk(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = Path(tempfile.mkdtemp(prefix="b250_lat_ask_"))
        q = cls.tmp / "items.jsonl"
        q.write_text("".join(json.dumps({"id": f"syn-{i:02d}", "question": x}) + "\n" for i, x in enumerate(QUESTIONS)))
        t = cls.tmp / "terms.jsonl"
        t.write_text("".join(json.dumps({"id": f"syn-{i:02d}", "terms": x}) + "\n" for i, x in enumerate(TERMS)))
        cls.rows = cls.tmp / "dev" / "dev_rows.jsonl"
        cls.rows.parent.mkdir()
        p = run([PY, str(ROOT / "scripts" / "m8_build_rows.py"), "--questions", str(q), "--terms-file", str(t), "--prompts-only",
                 "--allow-missing-terms", "--out", str(cls.rows)], timeout=900, env={"HF_HUB_OFFLINE": "1", "TRANSFORMERS_OFFLINE": "1"})
        assert p.returncode == 0, p.stdout[-2000:] + p.stderr[-3000:]
        cls.q, cls.t = q, t
        cls.prompts = cls.tmp / "line_n" / "latency_prompts.json"
        p = run([PY, str(SCRIPT), "draw", "--rows", str(cls.rows), "--out", str(cls.prompts), "--write"])
        assert p.returncode == 0, p.stdout + p.stderr
        cls.ids = json.loads(cls.prompts.read_text())["ids"]

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.tmp, ignore_errors=True)

    def lat(self, out, *extra, terms=None):
        return run([PY, str(SCRIPT), "run", "--build", "N2stand", "--model", str(self.tmp / "model"), "--prompts",
                    str(self.prompts), "--out", str(out), "--questions", str(self.q), "--terms", str(terms or self.t),
                    "--stub-generator", *extra], timeout=1200)

    def test_1_ten_prompts_through_ask_with_the_messages_check(self):
        out = self.tmp / "ask.jsonl"
        p = self.lat(out)
        self.assertEqual(p.returncode, 0, p.stdout[-3000:] + p.stderr[-3000:])
        checks = [l for l in p.stdout.splitlines() if l.startswith("LAT CHECK i=")]
        self.assertEqual(len(checks), 10)
        self.assertTrue(all(l.endswith("messages_match=1") for l in checks))
        items = L.read_items(out)
        self.assertEqual([it["id"] for it in items], self.ids)
        for it in items:
            self.assertTrue(it["messages_match"])
            self.assertEqual(it["ans_tok"], 3)
            self.assertGreater(it["ctx_tok"], 100)
            self.assertGreater(it["retrieve_s"], 0.0)
            self.assertGreater(it["rss_gb"], 0.1)
            self.assertGreaterEqual(it["s"], it["retrieve_s"])
        d = json.loads(Path(str(out) + ".done").read_text())
        self.assertEqual((d["n"], d["messages_match"], d["batch"]), (10, 10, 1))
        for l in p.stdout.splitlines():                     # no question, term or row text in any line
            for x in QUESTIONS + TERMS:
                self.assertNotIn(x[:25], l)
            if l.startswith("LAT ") and not any(x in l for x in (" rc=", "REFUSED", "WATCHDOG")):
                self.assertRegex(l, LINE_OK)

    def test_2_a_messages_mismatch_is_refused_and_the_fallback_records_it(self):
        terms = [json.loads(l) for l in self.t.read_text().splitlines()]
        victim = self.ids[0]
        for r in terms:
            if r["id"] == victim:
                r["terms"] = "zookeeper ensemble quorum leader"
        bad = self.tmp / "terms_changed.jsonl"
        bad.write_text("".join(json.dumps(r) + "\n" for r in terms))
        out = self.tmp / "mismatch.jsonl"
        p = self.lat(out, terms=bad)
        self.assertEqual(p.returncode, 6, p.stdout[-3000:])
        self.assertIn(f"{victim}: the messages ask() builds are not the frozen row's", p.stdout)
        self.assertEqual(L.read_items(out), [])
        p = self.lat(out, "--on-mismatch", "frozen", terms=bad)
        self.assertEqual(p.returncode, 0, p.stdout[-3000:])
        d = json.loads(Path(str(out) + ".done").read_text())
        self.assertEqual(d["messages_match"], 9)
        self.assertEqual(d["on_mismatch"], "frozen")


if __name__ == "__main__":
    unittest.main()
