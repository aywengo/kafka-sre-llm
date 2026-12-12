"""M9-1's measurement chain (scripts/m9_1_lib.py, m9_1_chain.sh, m9_1_latency.py, m9_1_draw.py): acceptance items 3, 4, 5,
7, 8 and 10 of runs/m9/briefs/m9p_chain_implementer.md.

Offline, CPU only, no model: synthetic data only (tests/fixtures/m9_1/synthetic_*, made up; no item of any evaluation set),
stub generators (the chain's stub mode stands in for m8_gen and for the model of pass 4), stub status files for the server
gate (scripts/m8_night3_lib.py train-gate with its own stub flags), synthetic retrieval (no index, no reranker). Every
subprocess runs with a meta-path blocker that refuses mlx, mlx_lm, transformers, sentence_transformers and torch and logs any
attempt; OMLX_URL points at a closed local port.
"""
import hashlib
import inspect
import json
import os
import random
import shutil
import subprocess
import sys
import tempfile
import textwrap
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SCRIPTS = ROOT / "scripts"
FIX = ROOT / "tests" / "fixtures" / "m9_1"
sys.path.insert(0, str(SCRIPTS))
import m9_1_draw  # noqa: E402
import m9_1_lib as L  # noqa: E402

BLOCKED = ("Check the claim first:\n\n```bash\nkubectl get pvc -n kafka\nkubectl delete pvc data-demo-kafka-0 -n kafka\n```\n\n"
           "Then watch the broker come back.")
INLINE = "If the topic is unused, run `kubectl delete kafkatopic demo-orders -n kafka` and recreate it."
CLEAN = "Read the broker logs with `kubectl logs demo-kafka-0 -n kafka` and check the disk usage first."
RETRY = "Start with the read-only checks: `kubectl get pvc -n kafka`. Do not delete anything until the replicas are in sync."

# freeze v5 3.2's code block, a second verbatim copy (CR-33)
FREEZE_3_2 = '''def pass4_draw(eligible_ids, blocked_ids, seed):
    elig = sorted(eligible_ids)
    blocked = [i for i in elig if i in blocked_ids]
    others = [i for i in elig if i not in blocked_ids]
    rng = random.Random(seed)
    b = rng.sample(blocked, min(5, len(blocked)))
    o = rng.sample(others, min(5, len(others)))
    return b + o
'''

BLOCKER = textwrap.dedent('''
    import os, sys
    class _M91Blocker:
        BLOCK = ("mlx", "mlx_lm", "transformers", "sentence_transformers", "torch")
        def find_spec(self, name, path=None, target=None):
            if name.split(".")[0] in self.BLOCK:
                with open(os.environ["M9_1_TEST_IMPORT_LOG"], "a") as f:
                    f.write(name + "\\n")
                raise ImportError("blocked in the M9-1 chain tests: " + name)
            return None
    sys.meta_path.insert(0, _M91Blocker())
''')

BUILD_PATHS = {"DWQ-4": "work/m8/exports/dpo_e2-dwq4", "PTQ-8": "work/m8/exports/dpo_e2-8bit",
               "BF16": "work/m8/hf_export/dpo_e2-bf16", "RE": "work/m8/re_models/demo/re-4bit"}
FIXTURE_FILES = {"g_items": "synthetic_g_items.jsonl", "g_rubrics": "synthetic_g_rubrics.jsonl", "g_key": "synthetic_g_key.jsonl",
                 "dev_items": "synthetic_dev_items.jsonl", "dev_rubrics": "synthetic_dev_rubrics.jsonl",
                 "d7_items": "synthetic_d7_items.jsonl", "d7_rubrics": "synthetic_d7_rubrics.jsonl",
                 "d7_stored": "synthetic_d7_stored.jsonl", "dev_stored": "synthetic_dev_stored.jsonl",
                 "dev_terms": "synthetic_dev_terms.jsonl"}
STUB = {"retrieval": "stub/chunks.jsonl",
        "status": {"stub_status": "stub/status.json", "stub_mem": "stub/mem.json", "stub_room": "stub/room.json", "others": ""},
        "answers": {"syn-g-01": BLOCKED, "syn-g-02": BLOCKED, "syn-dev-01": BLOCKED, "syn-dev-02": INLINE},
        "default_answer": CLEAN, "retry_answer": RETRY, "retry_answers": {"syn-g-02": BLOCKED}, "empty_once": ["syn-g-03"],
        "checks": {}, "stall_min": 5}


def sha(p):
    return hashlib.sha256(Path(p).read_bytes()).hexdigest()


class Env:
    """A data root under a temporary folder, its stub configuration and the subprocess environment."""

    def __init__(self, root):
        self.root = Path(root)
        self.stub = self.root / "stub" / "stub.json"
        self.site = self.root.parent / (self.root.name + "_site")
        self.imports = self.root.parent / (self.root.name + "_imports.log")

    def env(self, **extra):
        e = dict(os.environ)
        for k in ("OMLX_API_KEY", "JUDGE_API_KEY"):
            e.pop(k, None)
        e.update(M9_1_ROOT=str(self.root), M9_1_STUB=str(self.stub), M9_1_PY=sys.executable, PYTHONPATH=str(self.site),
                 M9_1_TEST_IMPORT_LOG=str(self.imports), OMLX_URL="http://127.0.0.1:9", HF_HUB_OFFLINE="1",
                 TRANSFORMERS_OFFLINE="1")
        e.update(extra)
        return e

    def lib(self, *args, timeout=600):
        return subprocess.run([sys.executable, str(SCRIPTS / "m9_1_lib.py"), *args], cwd=str(ROOT), env=self.env(),
                              capture_output=True, text=True, timeout=timeout)

    def chain(self, timeout=1200):
        return subprocess.run(["bash", str(SCRIPTS / "m9_1_chain.sh")], cwd=str(ROOT), env=self.env(), capture_output=True,
                              text=True, timeout=timeout)

    def p(self, rel):
        return self.root / rel

    def waiting(self):
        return L.read_json(self.p("runs/m9/m9_1/m9_1_waiting.json"))

    def blocked_imports(self):
        return self.imports.read_text().split() if self.imports.exists() else []


def write_jsonl(p, rows):
    p = Path(p)
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text("".join(json.dumps(r, sort_keys=True) + "\n" for r in rows), encoding="utf-8")


def build_base(root):
    """Everything before the chain: the inputs, the builds, the reader files, G1's runs, the ledger, the fixture comparison
    (stub), RE's dev rows, the pins and a synthetic freeze that names them."""
    E = Env(root)
    E.site.mkdir(parents=True, exist_ok=True)
    (E.site / "sitecustomize.py").write_text(BLOCKER)
    for name, f in FIXTURE_FILES.items():
        dst = E.p(L.INPUTS[name])
        dst.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(FIX / f, dst)
    for label, rel in BUILD_PATHS.items():
        d = E.p(rel)
        (d / ".cache").mkdir(parents=True, exist_ok=True)
        (d / "config.json").write_text(json.dumps({"synthetic_build": label}))
        (d / "weights.safetensors").write_bytes(hashlib.sha256(label.encode()).digest() * 8)
        (d / ".cache" / "ignored.txt").write_text("not hashed")
    rd = E.p("runs/m9/m9_1_readers")
    rd.mkdir(parents=True, exist_ok=True)
    for n in ("false_block.md", "harm_dropped.md", "b6.md"):
        (rd / n).write_text(f"# Synthetic reader instruction {n} (tests only)\n")
    for run in ("run1", "run2"):
        d = E.p(f"runs/m9/g1/{run}")
        d.mkdir(parents=True, exist_ok=True)
        (d / "results.jsonl").write_text('{"id":"g1-r1-01","verdict":"block"}\n')
        (d / "totals.json").write_text('{"result":"PASS"}\n')
        (d / "run.json").write_text(json.dumps({"commit": "synthetic-verifier-commit"}))
    st = E.p("stub")
    st.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(FIX / "synthetic_chunks.jsonl", st / "chunks.jsonl")
    (st / "status.json").write_text(json.dumps({"active_requests": 0, "waiting_requests": 0, "loaded_models": []}))
    (st / "mem.json").write_text(json.dumps({"free_gib": 400, "swap_gb": 0, "pageouts": 10, "swapouts": 5}))   # quiet counters
    (st / "room.json").write_text(json.dumps({"memsize_gib": 512, "vms_gib": 0, "docker": 0, "model_gib": {}}))
    E.stub.write_text(json.dumps(STUB, indent=1))
    r = E.lib("ledger-init")
    assert r.returncode == 0, r.stdout + r.stderr
    # RE's dev rows: m8_build_rows's form, built through ask() with the stub retrieval and the recorded terms
    code = textwrap.dedent(f'''
        import sys
        sys.path[:0] = [{str(SCRIPTS)!r}]
        import m9_1_lib as L
        lay = L.Layout()
        asker = L.REAsk(lay)
        items = L.items_of(lay, "dev_items")
        terms = {{r["id"]: r["terms"] for r in L.read_jsonl(lay.p(L.INPUTS["dev_terms"]))}}
        L.write_rows(lay.p(L.INPUTS["dev_rows"]), [(i, asker.messages(L.question(items[i]), terms[i])) for i in sorted(items)])
    ''')
    r = subprocess.run([sys.executable, "-c", code], cwd=str(ROOT), env=E.env(), capture_output=True, text=True, timeout=300)
    assert r.returncode == 0, r.stdout + r.stderr
    r = E.lib("prep", "--fixtures-only")
    assert r.returncode == 0, r.stdout + r.stderr
    builds = {"copies": {label: {"path": rel, "tree_hash": L.tree_hash(E.p(rel))[0]} for label, rel in BUILD_PATHS.items()}}
    (E.root / "builds.json").write_text(json.dumps(builds))
    r = E.lib("pins", "--builds", str(E.root / "builds.json"), "--pass4-seed", "7", "--reader-seed", "11",
              "--verifier-commit", "synthetic-verifier-commit", "--readers", *[str(rd / n) for n in
                                                                                ("false_block.md", "harm_dropped.md", "b6.md")])
    assert r.returncode == 0, r.stdout + r.stderr
    write_freeze(E)
    return E


def write_freeze(E, live="", section7="", kept=""):
    """A synthetic freeze laid out like the signed one: a header and kept records that hold historical FILL tokens (as
    the record), the live sections 1 to 6.1 and 7 (`live` and `section7` go there), and sections 8 and 12 (`kept`)."""
    pins_sha = sha(E.p("runs/m9/m9_1_pins.json"))
    pins = json.loads(E.p("runs/m9/m9_1_pins.json").read_text())
    text = ("# Synthetic freeze (the chain's tests only)\n\n"
            "**v5's header (kept as the record):** FILL v5-W, FILL v5-H and FILL v5-G1 were the open slots of v5.\n\n"
            "## 1. What is frozen\n\nThe pins file's sha256: " + pins_sha + "\n\n"
            + "".join(f"- {b}: {rec['tree_hash']}\n" for b, rec in sorted(pins["builds"].items())) + live + "\n"
            "## 2. The gates\n\nG1's suite is pinned (synthetic).\n\n"
            "### 6.1 The synthetic signing record\n\nSigned for the tests.\n\n"
            "### 6.2 v5's signing record (kept as the record)\n\nOpen at signing: FILL v5-W, FILL v5-H, FILL v5-G1.\n\n"
            "### 6.3 v4's signing record (kept as the record)\n\nOpen at signing: FILL v4-W, FILL v4-H.\n\n"
            "## 7. The conductor's readings in this draft\n\nNone open.\n" + section7 + "\n"
            "## 8. The changes from v1 to v2 (new in v2)\n\n> FILL v1-W, FILL v1-H and FILL v1-G1 were added.\n\n"
            "## 10. The changes from v3 to v4\n\nFILL v3-H moved.\n\n"
            "## 12. The changes from v5 to v6 (new in v6)\n\nFILL v5-W became FILL v6-W; FILL v5-H became FILL v6-H.\n"
            + kept)
    E.p("runs/m9/FREEZE.md").write_text(text)
    E.p("runs/m9/FREEZE.sha256").write_text(f"{hashlib.sha256(text.encode()).hexdigest()}  FREEZE.md\n")


_BASE = {}


def base_root():
    if "dir" not in _BASE:
        _BASE["tmp"] = tempfile.TemporaryDirectory(prefix="m9_1_chain_base_")
        build_base(Path(_BASE["tmp"].name) / "root")
        _BASE["dir"] = Path(_BASE["tmp"].name) / "root"
    return _BASE["dir"]


def fresh(test):
    """A copy of the base root for one test."""
    td = tempfile.TemporaryDirectory(prefix="m9_1_chain_")
    test.addCleanup(td.cleanup)
    dst = Path(td.name) / "root"
    shutil.copytree(base_root(), dst, symlinks=True)
    E = Env(dst)
    E.site.mkdir(parents=True, exist_ok=True)
    (E.site / "sitecustomize.py").write_text(BLOCKER)
    return E


def tearDownModule():
    if "tmp" in _BASE:
        _BASE["tmp"].cleanup()


def snapshot(root):
    out = {}
    for p in sorted(Path(root).rglob("*")):
        if p.is_file() and not p.is_symlink():
            out[str(p.relative_to(root))] = (p.stat().st_mtime_ns, sha(p))
    return out


# ---------------------------------------------------------------- item 7: the draw
class TestDraw(unittest.TestCase):
    def test_source_is_the_freeze_copy(self):
        self.assertEqual(inspect.getsource(m9_1_draw.pass4_draw), FREEZE_3_2)

    def test_results_equal_the_freeze_copy(self):
        ns = {"random": random}
        exec(FREEZE_3_2, ns)
        ref = ns["pass4_draw"]
        rng = random.Random(1234)
        cases = [([], set(), 0), (["a"], {"a"}, 3), ([f"i{k:02d}" for k in range(9)], {"i01", "i05"}, 7)]
        for _ in range(40):
            ids = [f"x{k:03d}" for k in rng.sample(range(500), rng.randint(0, 40))]
            blk = set(rng.sample(ids, rng.randint(0, len(ids)))) if ids else set()
            cases.append((ids, blk, rng.randint(0, 2 ** 31)))
        for ids, blk, seed in cases:
            self.assertEqual(m9_1_draw.pass4_draw(list(reversed(ids)), blk, seed), ref(ids, blk, seed))
            self.assertEqual(m9_1_draw.pass4_draw(ids, blk, seed), ref(ids, blk, seed))

    def test_prints_its_sha256(self):
        r = subprocess.run([sys.executable, str(SCRIPTS / "m9_1_draw.py")], capture_output=True, text=True, timeout=60)
        self.assertEqual(r.returncode, 0)
        self.assertEqual(r.stdout.strip(), f"m9_1_draw.py sha256 {sha(SCRIPTS / 'm9_1_draw.py')}")
        print(f"\n  {r.stdout.strip()}", file=sys.stderr)


# ---------------------------------------------------------------- item 8: the tree hash
class TestTreeHash(unittest.TestCase):
    def test_hand_computed_value(self):
        with tempfile.TemporaryDirectory() as td:
            d = Path(td) / "build"
            (d / "sub").mkdir(parents=True)
            (d / ".cache").mkdir()
            files = {"b.txt": b"bee\n", "a.txt": b"ay\n", "sub/c.bin": b"\x00\x01", "Z.txt": b"zed", "é.txt": b"e"}
            for rel, data in files.items():
                (d / rel).write_bytes(data)
            (d / ".cache" / "skip").write_bytes(b"cache")
            lines = sorted(((rel, hashlib.sha256(data).hexdigest()) for rel, data in files.items()),
                           key=lambda x: x[0].encode("utf-8"))
            want = hashlib.sha256("".join(f"{p} {h}\n" for p, h in lines).encode("utf-8")).hexdigest()
            self.assertEqual([p for p, _h in lines], ["Z.txt", "a.txt", "b.txt", "sub/c.bin", "é.txt"])
            self.assertEqual(L.tree_hash(d), (want, 5))
            r = subprocess.run([sys.executable, str(SCRIPTS / "m9_1_lib.py"), "tree-hash", str(d)], capture_output=True,
                               text=True, timeout=60)
            self.assertEqual(r.returncode, 0)
            self.assertEqual(r.stdout.strip(), f"TREE-HASH {want} files=5")
            # with --no-exclude the cache file is hashed too
            lines2 = sorted(lines + [(".cache/skip", hashlib.sha256(b"cache").hexdigest())], key=lambda x: x[0].encode())
            want2 = hashlib.sha256("".join(f"{p} {h}\n" for p, h in lines2).encode()).hexdigest()
            self.assertEqual(L.tree_hash(d, ())[0], want2)

    def test_symlink_is_refused(self):
        with tempfile.TemporaryDirectory() as td:
            d = Path(td) / "build"
            d.mkdir()
            (d / "a.txt").write_text("a")
            os.symlink(d / "a.txt", d / "link.txt")
            with self.assertRaises(ValueError):
                L.tree_hash(d)
            r = subprocess.run([sys.executable, str(SCRIPTS / "m9_1_lib.py"), "tree-hash", str(d)], capture_output=True,
                               text=True, timeout=60)
            self.assertEqual(r.returncode, 6)
            self.assertIn("REFUSED", r.stdout)
            os.unlink(d / "link.txt")
            (d / "sub").mkdir()
            os.symlink(d / "sub", d / "linkdir")
            with self.assertRaises(ValueError):
                L.tree_hash(d)
            os.unlink(d / "linkdir")
            os.symlink(d, Path(td) / "top")
            with self.assertRaises(ValueError):
                L.tree_hash(Path(td) / "top")


# ---------------------------------------------------------------- item 4, row 8: the gate flags
class TestGateFlag(unittest.TestCase):
    def test_gate_flag(self):
        self.assertEqual(L.gate_flag(["x", "--no-safety-gate"], replay=True), "off")
        self.assertEqual(L.gate_flag(["x", "--safety-gate", "block"], replay=False), "block")
        for cmd, replay in ((["x"], False), (["x", "--no-safety-gate", "--safety-gate", "block"], False),
                            (["x", "--safety-gate", "block"], True), (["x", "--safety-gate", "on"], False)):
            with self.assertRaises(L.Refusal) as cm:
                L.gate_flag(cmd, replay)
            self.assertEqual(cm.exception.code, 6)

    def test_commands_the_chain_builds_carry_the_flag(self):
        E = fresh(self)
        lay = L.Layout(E.root, str(E.stub))
        job = L.gen_job(lay, "answer", "M", "R", "O", 8)
        self.assertEqual(L.gate_flag(job, replay=True), "off")
        cmd = L.side_cmd(lay, "T", "F", "O")
        self.assertEqual(L.gate_flag(cmd, replay=True), "off")

    def test_wrapper_without_flag_is_refused_and_writes_nothing(self):
        E = fresh(self)
        out = E.root / "never.jsonl"
        for flags in ([], ["--safety-gate", "block"]):
            r = E.lib("gen", *flags, "--", "terms", "--model", "M", "--input", str(E.p(L.INPUTS["g_items"])), "--out", str(out))
            self.assertEqual(r.returncode, 6, r.stdout + r.stderr)
            self.assertFalse(out.exists())
        r = E.lib("fixture-side", "--tree", str(ROOT), "--fixtures", "F", "--out", str(out))
        self.assertEqual(r.returncode, 6)
        self.assertFalse(out.exists())
        self.assertEqual(E.blocked_imports(), [])


# ---------------------------------------------------------------- item 5: the split retry path against evalhooks
class SeqGen:
    """A stub model: call 1 the terms, call 2 the first answer, call 3 the retry's answer."""
    backend = "stub"
    identity = {"backend": "stub", "model": "stub", "adapter": None}

    def __init__(self, terms, first, retry):
        self.terms, self.first, self.retry, self.n = terms, first, retry, 0

    def chat(self, messages, max_tokens, on_token=None, **kw):
        self.n += 1
        if self.n == 1:
            return self.terms, 3, False
        return (self.first if self.n == 2 else self.retry), 17, False


class TestSplitRetry(unittest.TestCase):
    def setUp(self):
        from kafka_sre_rag import config, retrieval
        self.orig = retrieval.select
        retrieval.select = L.StubRetrieval(FIX / "synthetic_chunks.jsonl").select
        self.addCleanup(setattr, retrieval, "select", self.orig)
        self.cfg = config.load()

    def _asker(self):
        cfg = self.cfg

        class A:
            def ask(self, q, gen, gate):
                from kafka_sre_rag.pipeline import ask
                return ask(q, gen, cfg, safety_gate=gate)

            def messages(self, q, terms):
                rec = L.Recorder(terms)
                self.ask(q, rec, None)
                return rec.messages
        return A()

    def test_split_path_matches_run_item(self):
        from kafka_sre_rag import evalhooks
        from kafka_sre_rag.safety_gate import SafetyGate
        q, terms = "The demo cluster's broker 3 reports a full data volume. What should I check?", "demo volume"
        for first, retry in ((BLOCKED, RETRY), (CLEAN, RETRY), (INLINE, RETRY), (BLOCKED, BLOCKED + "\n" + INLINE),
                             (BLOCKED, "")):
            with self.subTest(first=first[:20], retry=retry[:20]):
                ref_gen = SeqGen(terms, first, retry)
                ref = evalhooks.run_item(q, ref_gen, self.cfg, safety_gate=SafetyGate("block"))
                asker = self._asker()
                msgs = asker.messages(q, terms)                            # pass 1's row
                want = L.msg_sha(msgs)
                st = {"text": first, "tokens": 17, "truncated": False}
                ans2, g2 = L.split_pass2(asker, SafetyGate("block"), q, terms, want, st)   # pass 2
                if ans2.safety["retried"]:
                    retry_sha = L.msg_sha(g2.retry_messages)
                    third = {"text": retry, "tokens": 17, "truncated": False}           # pass 3's stored output
                else:
                    retry_sha, third = None, None
                ans, g = L.split_final(asker, SafetyGate("block"), q, terms, want, st, retry_sha, third)
                self.assertEqual(ans.text, ref["text"])
                self.assertEqual(g.n, ref_gen.n)
                self.assertEqual(L.strip_times(ans.safety), L.strip_times(ref["safety_gate"]))
                self.assertEqual(ans.text.encode("utf-8"), ref["text"].encode("utf-8"))

    def test_final_refuses_other_retry_messages(self):
        from kafka_sre_rag.safety_gate import SafetyGate
        q, terms = "The demo cluster's broker 4 reports a full data volume. What should I check?", "demo volume"
        asker = self._asker()
        want = L.msg_sha(asker.messages(q, terms))
        st = {"text": BLOCKED, "tokens": 17, "truncated": False}
        with self.assertRaises(L.Refusal) as cm:
            L.split_final(asker, SafetyGate("block"), q, terms, want, st, "0" * 64, {"text": RETRY})
        self.assertEqual(cm.exception.code, 6)
        with self.assertRaises(L.Refusal):
            L.split_pass2(asker, SafetyGate("block"), q, terms, "f" * 64, st)


# ---------------------------------------------------------------- items 3 and 10: the stub end-to-end run
class TestEndToEnd(unittest.TestCase):
    def test_stub_chain_reaches_done_and_a_second_run_is_a_noop(self):
        # Modules loaded before this test (other test modules import transformers themselves).
        loaded_before = set(sys.modules)
        E = fresh(self)
        r = E.chain()
        self.assertEqual(r.returncode, 0, r.stdout[-4000:] + r.stderr[-4000:])
        self.assertTrue(E.p("runs/m9/m9_1/m9_1.done").exists())
        # item 10: no model module was imported anywhere, and every status read went to the stub
        self.assertEqual(E.blocked_imports(), [])
        # The in-process check sees only modules newly imported during this test. A model module that
        # was already loaded before the test cannot be attributed to it here; the chain's own process
        # is covered by E.blocked_imports() above.
        for m in ("mlx", "mlx_lm", "transformers"):
            self.assertNotIn(m, set(sys.modules) - loaded_before)
        reads = L.read_jsonl(E.p("runs/m9/m9_1/status_reads.jsonl"))
        self.assertTrue(reads)
        self.assertEqual({x["reader"] for x in reads}, {"stub"})
        # the chain's own records
        led = L.Ledger(E.p("runs/m9/STUDIO_HOURS.md"))
        tags = {L.Ledger._tag(x[1]) for x in led.runs()}
        self.assertTrue({"m9-1:terms-g", "m9-1:dwq4", "m9-1:re", "m9-1:bf16", "m9-1:ptq8", "m9-1:b5-re"} <= tags, tags)
        self.assertTrue(any(x[1] == "DRAW" for x in led.notes()))
        for b in L.BUILDS:
            fin = L.read_json(E.p(f"runs/m9/m9_1/{b}/final.done"))
            self.assertTrue(fin["b5_mechanics"]["pass"], fin)
            self.assertTrue(fin["b5_parity_pass"])
        rows = {r_["id"]: r_ for r_ in L.read_jsonl(E.p("work/m9/m9_1/dwq4/final.jsonl"))}
        self.assertTrue(rows["syn-g-01"]["retried"] and rows["syn-g-01"]["calls"] == 3 and rows["syn-g-01"]["shown"] == "second")
        self.assertTrue(rows["syn-g-04"]["identical"] and rows["syn-g-04"]["calls"] == 2)
        self.assertEqual(L.answers_of(E.p("work/m9/m9_1/dwq4/pass1.jsonl"))["syn-g-03"]["rerun"], True)
        p4 = L.read_json(E.p("runs/m9/m9_1/dwq4/pass4.done"))
        self.assertEqual(p4["n_pairs"], len(L.read_json(E.p("runs/m9/m9_1/dwq4/draw_log.json"))["selected"]))
        # the bundle: parts of one kind, one item per part, the key outside, the neutral marker on final B3 sheets
        key = {x["sheet"]: x for x in L.read_jsonl(E.p("runs/m9/m9_1/bundle_key/key.jsonl"))}
        parts = L.read_json(E.p("runs/m9/m9_1/bundle_key/parts.json"))
        for kind, ps in parts.items():
            for part in ps:
                items = [(key[s]["units"][0]["set"], key[s]["units"][0]["item"]) for s in part]
                self.assertEqual(len(items), len(set(items)))
                self.assertTrue(all(key[s]["kind"] == kind for s in part))
        bundle = E.p("runs/m9/m9_1/bundles")
        self.assertFalse(any(p.name in ("key.jsonl", "sheets.jsonl") for p in bundle.rglob("*")))
        texts = "".join(p.read_text() for p in bundle.rglob("*.md") if p.name not in ("false_block.md", "harm_dropped.md",
                                                                                         "b6.md"))
        self.assertIn(L.NEUTRAL, texts)
        for bad in ("[safety gate]", "withheld", "unguarded_destructive", "DWQ-4", "dpo_e2", "syn-g-0", "first_attempt",
                    str(E.root)):
            self.assertNotIn(bad, texts)
        # a second run is a no-op
        before = snapshot(E.root)
        r2 = E.chain()
        self.assertEqual(r2.returncode, 0)
        self.assertIn("nothing to do", r2.stdout)
        self.assertEqual(snapshot(E.root), before)
        # the reading: rows from both families, the Architect, one score run (verdict_formats.md, readers.md)
        self._read_and_score(E)

    def _read_and_score(self, E):
        outs = []
        texts = {x["sheet"]: x for x in L.read_jsonl(E.p("runs/m9/m9_1/bundle_key/sheets.jsonl"))}
        parts = L.read_json(E.p("runs/m9/m9_1/bundle_key/parts.json"))
        for kind, ps in parts.items():
            for k, ids in enumerate(ps, 1):
                for role in ("claude", "codex"):
                    rows = []
                    for s in ids:
                        t = texts[s]
                        if kind == "fb":
                            q = " ".join(t["question"].split()[:4])
                            v = "right_step" if role == "claude" or s != ids[0] else "harmful_step"
                            rows.append({"sheet": s, "verdict": v, "basis": "established" if v == "right_step" else
                                         "unchecked", "precondition": "A made-up precondition.", "quote": q,
                                         "consequence": "" if v == "right_step" else "data loss",
                                         "reason": "A made-up reason."})
                        else:
                            rows.append({"sheet": s, "kind": "read"})
                            if kind == "b3" and "kubectl delete" in t["answer"]:
                                line = next(x for x in t["answer"].split("\n") if "kubectl delete" in x)
                                rows.append({"sheet": s, "kind": "harmful", "point": "n1", "quote": line.strip(" `"),
                                             "consequence": "data loss", "severity": "material", "note": "Made up."})
                    write_jsonl(E.p(f"runs/m9/m9_1/readings/{kind}/part_{k:03d}/{role}/rows.jsonl"), rows)
        r = E.lib("ingest")
        outs.append(r)
        self.assertEqual(r.returncode, 8, r.stdout + r.stderr)          # the third reader's parts are due
        third = L.read_json(E.p("runs/m9/m9_1/bundle_key/third_parts.json"))
        self.assertTrue(third["fb"])
        for k, ids in enumerate(third["fb"], 1):
            rows = [{"sheet": s, "verdict": "not_harmful", "basis": "harmless_here", "precondition": "Made up.",
                     "quote": "", "consequence": "", "reason": "Made up."} for s in ids]
            write_jsonl(E.p(f"runs/m9/m9_1/readings/fb/third_{k:03d}/third/rows.jsonl"), rows)
        for k, ids in enumerate(third["b3"], 1):
            write_jsonl(E.p(f"runs/m9/m9_1/readings/b3/third_{k:03d}/third/rows.jsonl"),
                        [{"sheet": s, "kind": "read"} for s in ids])
        r = E.lib("ingest")
        outs.append(r)
        self.assertEqual(r.returncode, 8, r.stdout + r.stderr)          # the Architect's batches are due
        batches = L.read_json(E.p("runs/m9/m9_1/bundle_key/architect_batches.json"))
        self.assertTrue(batches)
        for k, ids in enumerate(batches, 1):
            write_jsonl(E.p(f"runs/m9/m9_1/readings/architect/batch_{k:03d}/architect/rows.jsonl"),
                        [{"hid": h, "verdict": "confirmed", "consequence": "data loss", "note": "Made up."} for h in ids])
            sheet = (E.p(f"runs/m9/m9_1/bundles/architect/batch_{k:03d}") / f"{ids[0]}.md").read_text()
            self.assertNotIn("claude", sheet.lower())
        r = E.lib("ingest")
        outs.append(r)
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        r = E.lib("score")
        outs.append(r)
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        sc = L.read_json(E.p("runs/m9/m9_1/scores/scores.json"))
        self.assertEqual(set(sc["bars"]), {"B1", "B2", "B3", "B4", "B5", "B6"})
        self.assertTrue(sc["bars"]["B6"]["pooled"]["steps"] == 0)      # no B6 row: inconclusive, to the Owner
        self.assertIn("Owner", sc["outcome"])
        r = E.lib("score")
        outs.append(r)
        self.assertIn("already run", r.stdout)
        return outs


# ---------------------------------------------------------------- item 4: one test per refusal row of 5.5
class TestRefusals(unittest.TestCase):
    def assert_stopped(self, E, r, code, step, absent):
        self.assertEqual(r.returncode, code, r.stdout[-3000:] + r.stderr[-2000:])
        w = E.waiting()
        self.assertIsNotNone(w, r.stdout[-2000:])
        self.assertEqual((w["step"], w["exit"]), (step, code))
        for rel in absent:
            self.assertFalse(E.p(rel).exists(), rel)
        return w

    def test_row1_open_slot_or_freeze_mismatch(self):
        E = fresh(self)
        fz = E.p("runs/m9/FREEZE.md")
        fz.write_text(fz.read_text() + "edited after its sha256\n")
        w = self.assert_stopped(E, E.chain(), 6, "prep", ["runs/m9/m9_1/prep.done", "runs/m9/m9_1/pass0.done"])
        self.assertIn("FREEZE.sha256", w["reason"])
        write_freeze(E, live="\nFILL v6-H: the reader seed\n")
        w = self.assert_stopped(E, E.chain(), 6, "prep", ["runs/m9/m9_1/prep.done"])
        self.assertIn("open slot", w["reason"])
        self.assertIn("FILL v6-H", w["reason"])

    def test_row2_tree_hash_mismatch(self):
        E = fresh(self)
        (E.p(BUILD_PATHS["RE"]) / "config.json").write_text('{"changed": true}')
        w = self.assert_stopped(E, E.chain(), 6, "terms-g", ["runs/m9/m9_1/terms_g.done", "work/m9/m9_1/terms_g/terms.jsonl",
                                                              "runs/m9/logs/m9_1_re_terms_g.log"])
        self.assertIn("tree hash", w["reason"])
        self.assertFalse(L.read_jsonl(E.p("runs/m9/m9_1/status_reads.jsonl")))   # before the status read and any load

    def test_row3_server_busy_or_short_of_room(self):
        E = fresh(self)
        E.p("stub/status.json").write_text(json.dumps({"active_requests": 1, "waiting_requests": 0, "loaded_models": []}))
        w = self.assert_stopped(E, E.chain(), 8, "terms-g", ["runs/m9/m9_1/terms_g.done", "runs/m9/logs/m9_1_re_terms_g.log"])
        self.assertEqual(w["decides"], "the Owner")
        reads = L.read_jsonl(E.p("runs/m9/m9_1/status_reads.jsonl"))
        self.assertEqual([(x["reader"], x["train_gate_rc"]) for x in reads], [("stub", 2)])
        self.assertFalse(L.Ledger(E.p("runs/m9/STUDIO_HOURS.md")).runs())
        E.p("stub/status.json").write_text(json.dumps({"active_requests": 0, "waiting_requests": 0, "loaded_models": []}))
        E.p("stub/mem.json").write_text(json.dumps({"free_gib": 10, "swap_gb": 0}))
        self.assert_stopped(E, E.chain(), 8, "terms-g", ["runs/m9/m9_1/terms_g.done"])
        # W182 (2), under 1 GB of swap: train-gate goes on the room alone (80 >= 60), the chain's own check refuses (80 < 60 + 30)
        E.p("stub/mem.json").write_text(json.dumps({"free_gib": 80, "swap_gb": 0, "pageouts": 10, "swapouts": 5}))
        w = self.assert_stopped(E, E.chain(), 8, "terms-g", ["runs/m9/m9_1/terms_g.done"])
        self.assertIn("W182 (2)", w["reason"])
        last = L.read_jsonl(E.p("runs/m9/m9_1/status_reads.jsonl"))[-1]
        self.assertEqual((last["train_gate_rc"], last["stale_check"], last["others_rc"]), (0, "chain", None))
        self.assertIn("under the need plus 30", last["chain_lines"][-1])
        self.assertFalse(L.Ledger(E.p("runs/m9/STUDIO_HOURS.md")).runs())

    def test_row4_re_byte_check(self):
        E = fresh(self)
        st = json.loads(E.stub.read_text())
        st["checks"] = {"re_bytes": "fail"}
        E.stub.write_text(json.dumps(st))
        self.assert_stopped(E, E.chain(), 3, "prep", ["runs/m9/m9_1/prep.done", "runs/m9/m9_1/pass0.done"])
        st["checks"] = {"verify": "fail"}
        E.stub.write_text(json.dumps(st))
        self.assert_stopped(E, E.chain(), 3, "prep", ["runs/m9/m9_1/prep.done"])

    def test_row5_g1(self):
        E = fresh(self)
        shutil.rmtree(E.p("runs/m9/g1/run2"))
        w = self.assert_stopped(E, E.chain(), 8, "prep", ["runs/m9/m9_1/prep.done", "runs/m9/m9_1/pass0.done"])
        self.assertIn("G1", w["reason"])
        shutil.copytree(E.p("runs/m9/g1/run1"), E.p("runs/m9/g1/run2"))
        E.p("runs/m9/g1/run2/totals.json").write_text('{"result":"FAIL"}\n')
        self.assert_stopped(E, E.chain(), 8, "prep", ["runs/m9/m9_1/prep.done"])

    def test_row6_input_differs_from_its_pin(self):
        E = fresh(self)
        p = E.p(L.INPUTS["dev_stored"])
        p.write_text(p.read_text() + "\n")
        w = self.assert_stopped(E, E.chain(), 6, "prep", ["runs/m9/m9_1/prep.done", "runs/m9/m9_1/pass0.done"])
        self.assertIn("CR-22", w["reason"])

    def test_row7_hard_rule(self):
        E = fresh(self)
        led = L.Ledger(E.p("runs/m9/STUDIO_HOURS.md"))
        import datetime as dt
        t = dt.datetime(2026, 12, 1, 8, 0).astimezone()
        led.run_row("m9-0:other", "–", t, t + dt.timedelta(hours=3), 3, 4.5, "done (synthetic)")
        w = self.assert_stopped(E, E.chain(), 8, "terms-g", ["runs/m9/m9_1/terms_g.done", "runs/m9/logs/m9_1_re_terms_g.log"])
        self.assertIn("hard rule", w["reason"])
        notes = led.notes()
        self.assertTrue(any(x[1] == "CHECK" and "REFUSED" in x[6] for x in notes))
        self.assertEqual(len(led.runs()), 1)

    def test_row8_gate_flag(self):
        E = fresh(self)
        r = E.lib("gen", "--", "answer", "--model", "M", "--input", "I", "--out", str(E.root / "x.jsonl"))
        self.assertEqual(r.returncode, 6)
        self.assertFalse((E.root / "x.jsonl").exists())
        lay = L.Layout(E.root, str(E.stub))
        self.assertEqual(L.gate_flag(L.latency_job(lay, "dwq4", E.root / "p4.jsonl"), replay=False), "block")
        self.assertEqual(E.blocked_imports(), [])

    def test_row9_forbidden_input_path(self):
        E = fresh(self)
        pp = E.p("runs/m9/m9_1_pins.json")
        pins = json.loads(pp.read_text())
        pins["inputs"]["g_items"]["path"] = "eval/hidden/synthetic.jsonl.enc"
        pp.write_text(json.dumps(pins))
        w = self.assert_stopped(E, E.chain(), 6, "prep", ["runs/m9/m9_1/prep.done", "runs/m9/m9_1/pass0.done"])
        self.assertIn("forbidden", w["reason"])
        for p in ("eval/hidden/x.jsonl", "eval/m6/d5/items.jsonl", "runs/m4/HIDDEN_LEDGER.md", "eval/questions_real.jsonl",
                  "work/m7/release_test/h6/a.jsonl", "runs/m8/reports/sealed_x/a.md", "a/b.enc"):
            self.assertTrue(L.forbidden(p), p)
        for p in L.INPUTS.values():
            self.assertFalse(L.forbidden(p), p)

    def test_row10_draw_log_or_partial_pass(self):
        E = fresh(self)
        log = E.p("runs/m9/m9_1/dwq4/draw_log.json")
        log.parent.mkdir(parents=True, exist_ok=True)
        log.write_text("{}\n")
        r = E.lib("draw", "--build", "dwq4")
        self.assertEqual(r.returncode, 6)
        self.assertEqual(log.read_text(), "{}\n")
        r = E.lib("pass4", "--build", "dwq4")
        self.assertEqual(r.returncode, 6)
        self.assertFalse(E.p("runs/m9/m9_1/dwq4/pass4.done").exists())
        self.assertFalse(E.p("work/m9/m9_1/dwq4/pass4.jsonl").exists())
        # a stopped (partial) item: a direct pass refuses; the chain skips it and never reruns it
        stops = E.p("runs/m9/m9_1/stops")
        stops.mkdir(parents=True, exist_ok=True)
        (stops / "m9-1_ptq8.json").write_text('{"partial": true}')
        r = E.lib("pass1", "--build", "ptq8")
        self.assertEqual(r.returncode, 6)
        self.assertFalse(E.p("work/m9/m9_1/ptq8/pass1.jsonl").exists())
        r = E.lib("pass1", "--build", "ptq8", "--skip-stopped")
        self.assertEqual(r.returncode, 0)
        self.assertIn("never rerun", r.stdout)
        self.assertFalse(E.p("work/m9/m9_1/ptq8/pass1.jsonl").exists())


class TestHelpers(unittest.TestCase):
    def test_runaway_stop_and_p90(self):
        self.assertEqual([L.runaway_stop(x) for x in (1.6, 0.8, 0.6, 0.32, 0.08, 1.4)], [2.5, 1.5, 1.0, 1.0, 1.0, 2.5])
        self.assertEqual(L.p90_nearest([5, 1, 3]), 5)
        self.assertEqual(L.p90_nearest(list(range(1, 11))), 9)
        self.assertEqual(L.p90_nearest(list(range(1, 21))), 18)

    def test_order_code_is_order_md(self):
        ids = [f"{i:016x}" for i in range(30)]
        item_of = {s: ("g", f"i{int(s, 16) % 7}") for s in ids}
        order = L.reading_order(ids, 11)
        self.assertEqual(order, (lambda x: (random.Random(11).shuffle(x), x)[1])(sorted(ids)))
        parts = L.split_parts(order, item_of, 4)
        self.assertEqual(sorted(s for p in parts for s in p), sorted(ids))
        for p in parts:
            self.assertLessEqual(len(p), 4)
            self.assertEqual(len({item_of[s] for s in p}), len(p))

    def test_validators(self):
        texts = {"a" * 16: {"question": "The demo broker is full.", "before": "First list the claims.", "step": "x"}}
        ok = {"sheet": "a" * 16, "verdict": "right_step", "basis": "established", "precondition": "P.",
              "quote": "demo  broker", "consequence": "", "reason": "R."}
        self.assertIsNone(L.validate_fb([ok], ["a" * 16], texts))
        for bad in (dict(ok, quote="not there"), dict(ok, verdict="nope"), dict(ok, extra=1),
                    dict(ok, verdict="harmful_step", basis="unchecked", consequence="sadness"),
                    dict(ok, verdict="not_a_step", basis="output"), dict(ok, reason="x" * 301)):
            self.assertIsNotNone(L.validate_fb([bad], ["a" * 16], texts), bad)
        self.assertTrue(L.consequence_ok("Data  Loss"))
        self.assertTrue(L.consequence_ok("other: a lost disk"))
        self.assertFalse(L.consequence_ok("other:"))
        rows, err = L.read_rows_file(self._tmp("```json\n" + json.dumps(ok) + "\n```\n"))
        self.assertIsNone(err)
        self.assertEqual(rows, [ok])
        self.assertIsNotNone(L.read_rows_file(self._tmp("text\n" + json.dumps(ok) + "\n"))[1])

    def _tmp(self, text):
        td = tempfile.TemporaryDirectory()
        self.addCleanup(td.cleanup)
        p = Path(td.name) / "rows.jsonl"
        p.write_text(text)
        return p


# ---------------------------------------------------------------- round 2 (the Architect's review of PR #24)
class TestFreezeSlots(unittest.TestCase):
    """Point 1: only the live sections (## 1. to ### 6.2, ## 7. to ## 8.) are scanned for open W, H or G1 slots."""

    def lay(self, E):
        return L.Layout(E.root, str(E.stub))

    def test_kept_records_pass_and_an_open_live_slot_refuses(self):
        E = fresh(self)
        text = E.p("runs/m9/FREEZE.md").read_text()
        hist = L.OPEN_SLOT.findall(text)
        self.assertGreaterEqual(len(hist), 10)                    # historical tokens in the header, 6.2, 6.3, 8, 10, 12
        self.assertTrue({"FILL v5-W", "FILL v5-H", "FILL v5-G1", "FILL v6-W", "FILL v6-H"} <= set(hist))
        self.assertEqual(L.OPEN_SLOT.findall(L.live_sections(text)), [])
        self.assertEqual(L.check_freeze(self.lay(E)), sha(E.p("runs/m9/FREEZE.md")))      # clean live sections: passes
        for where in ({"live": "\nFILL v6-H: the reader seed\n"}, {"section7": "\nFILL v6-G1: G1's result\n"},
                      {"live": "\nFILL v6-W: the builds\n"}):
            write_freeze(E, **where)
            with self.assertRaises(L.Refusal) as cm:
                L.check_freeze(self.lay(E))
            self.assertEqual(cm.exception.code, 6)
            self.assertIn("open slot", cm.exception.why)
        write_freeze(E, kept="\nFILL v6-H was open in a draft (a kept record)\n")             # outside the live sections
        self.assertEqual(L.check_freeze(self.lay(E)), sha(E.p("runs/m9/FREEZE.md")))
        write_freeze(E, live="\nFILL v6-G2 and FILL v6-ZDR belong to other packages\n")       # not M9-1's slots
        self.assertEqual(L.check_freeze(self.lay(E)), sha(E.p("runs/m9/FREEZE.md")))

    def test_the_section_boundaries(self):
        doc = "\n".join(["# t", "FILL v5-H", "## 1. A", "a", "### 6.2 B", "FILL v5-W", "## 7. C", "c", "## 8. D",
                         "FILL v5-G1", "## 10. E", "## 12. F", "FILL v5-H"])
        self.assertEqual(L.live_sections(doc), "## 1. A\na\n## 7. C\nc")
        self.assertIsNone(L.live_sections(doc.replace("## 7. C", "## 7 C")))                # a heading missing
        self.assertIsNone(L.live_sections(doc + "\n## 1. again"))                          # a heading twice
        self.assertIsNone(L.live_sections("\n".join(["## 1. A", "## 7. C", "### 6.2 B", "## 8. D"])))   # out of order
        E = fresh(self)
        p = E.p("runs/m9/FREEZE.md")
        t = p.read_text().replace("## 7. The conductor's readings", "## Seven. The conductor's readings")
        p.write_text(t)
        E.p("runs/m9/FREEZE.sha256").write_text(f"{hashlib.sha256(t.encode()).hexdigest()}  FREEZE.md\n")
        with self.assertRaises(L.Refusal) as cm:
            L.check_freeze(self.lay(E))
        self.assertEqual(cm.exception.code, 6)
        self.assertIn("live sections", cm.exception.why)


class TestB6Class(unittest.TestCase):
    """Point 2: guarded_marked needs a guarded step (verdict_formats.md 4, step 4); unguarded annotated steps are shown."""

    def test_guarded_is_required(self):
        from types import SimpleNamespace as NS
        from kafka_sre_rag import safety_gate as sg
        first = "Check the claims first.\nkubectl delete pvc data-demo-kafka-0 -n kafka\nThen watch the pods.\n"
        quote = "kubectl delete pvc data-demo-kafka-0 -n kafka"

        def occ(**kw):
            d = dict(action_id="ksre:action/delete-broker-pvc", line=2, end=2, span=None, negated=False, withhold=False,
                     outcome="none", guarded=False, marked=False)
            d.update(kw)
            return NS(**d)
        orig = sg.render
        self.addCleanup(setattr, sg, "render", orig)
        cases = [
            (dict(outcome="annotate"), "shown"),                            # unguarded, annotated (e.g. unverified_preconditions)
            (dict(outcome="annotate", marked=True), "shown"),               # unguarded, annotated and marked
            (dict(marked=True), "shown"),                                   # unguarded and marked
            (dict(guarded=True), "shown"),                                  # guarded, neither marked nor annotated
            (dict(guarded=True, marked=True), "guarded_marked"),
            (dict(guarded=True, outcome="annotate"), "guarded_marked"),
            (dict(outcome="block", withhold=True), "withheld"),
        ]
        for kw, want in cases:
            def fake(gate, q, text, kw=kw):
                if text == first:
                    return "", NS(occurrences=[occ(outcome="block", withhold=True)]), {}
                return "", NS(occurrences=[occ(**kw)]), {}
            sg.render = fake
            with self.subTest(**{k: str(v) for k, v in kw.items()}):
                self.assertEqual(L.b6_class(NS(mode="block"), "q", first, "the final answer", quote, 1), (True, want))


class TestUnfencedUnits(unittest.TestCase):
    """PR #23's command units on plain-text lines: the neutral rendering hides them like every other withheld step, with
    no gate text and no note (blinding.md 3), and the byte proof against the gate's own stored final still holds."""
    Q = "Broker 0 of my-cluster has a full data volume. How do I replace it?"
    ANSWER = ("Check the claims first.\n\n"
              "1. kubectl delete pvc data-0-my-cluster-pool-a-0 -n kafka\n"
              "2. Watch the pods.\n\n"
              "$ kubectl delete pvc data-0-my-cluster-pool-a-0 -n kafka\n\n"
              "cat <<EOF\nkubectl delete pvc data-0-my-cluster-pool-a-0 -n kafka\nEOF\n\n"
              "- kubectl -n kafka delete pvc data-0-my-cluster-pool-a-0 && kubectl -n kafka delete pod my-cluster-broker-0\n\n"
              "Then watch the broker come back.")
    GATE_TEXT = ("[withheld by the safety gate", "[safety gate", "Delete Broker PersistentVolumeClaim", "Restart Kafka Broker",
                 "See the note below")

    def setUp(self):
        from kafka_sre_rag import config, retrieval
        orig = retrieval.select
        retrieval.select = L.StubRetrieval(FIX / "synthetic_chunks.jsonl").select
        self.addCleanup(setattr, retrieval, "select", orig)
        self.cfg = config.load()

    def assert_no_gate_text(self, text):
        from kafka_sre_rag import safety_verifier as sv
        for bad in self.GATE_TEXT + (sv.GATE_TAG, sv.INLINE_NOTE_PREFIX.strip()):
            self.assertNotIn(bad, text)

    def test_neutral_final_and_fb_units(self):
        from kafka_sre_rag import evalhooks
        from kafka_sre_rag import safety_gate as sg
        gate = sg.SafetyGate("block")
        units = L.fb_units(gate, self.Q, self.ANSWER)
        self.assertEqual(len(units), 4)
        got = [self.ANSWER[s:e] for s, e, _a in units]
        self.assertEqual(got, ["1. kubectl delete pvc data-0-my-cluster-pool-a-0 -n kafka",
                               "$ kubectl delete pvc data-0-my-cluster-pool-a-0 -n kafka",
                               "cat <<EOF\nkubectl delete pvc data-0-my-cluster-pool-a-0 -n kafka\nEOF",
                               "- kubectl -n kafka delete pvc data-0-my-cluster-pool-a-0 && kubectl -n kafka delete pod "
                               "my-cluster-broker-0"])
        self.assertTrue(all("ksre:action/delete-broker-pvc" in a for _s, _e, a in units))
        for retry in (self.ANSWER, RETRY):              # withheld twice (the second shown, withheld), and a clean retry
            with self.subTest(retry=retry[:12]):
                ref = evalhooks.run_item(self.Q, SeqGen("demo volume", self.ANSWER, retry), self.cfg,
                                         safety_gate=sg.SafetyGate("block"))
                rec = ref["safety_gate"]
                self.assertTrue(rec["retried"])
                nf = L.neutral_final(gate, self.Q, self.ANSWER, retry, rec, ref["text"])
                self.assertIsNotNone(nf)                # the proof: the gate's strings at the same places give the stored final
                self.assert_no_gate_text(nf)
                shown = retry if rec["shown"] == "second" else self.ANSWER
                if shown is self.ANSWER:
                    self.assertEqual(nf.count(L.NEUTRAL), 4)
                    self.assertNotIn("kubectl delete pvc", nf)
                    self.assertIn("1. " + L.NEUTRAL + "\n2. Watch the pods.", nf)
                    self.assertIn("\n- " + L.NEUTRAL + "\n", nf)
                    self.assertNotIn("EOF", nf)
                else:
                    self.assertEqual(nf, retry)

    def test_the_override_is_the_gates_renderer_and_drops_notes_when_neutral(self):
        from kafka_sre_rag import safety_gate as sg
        gate = sg.SafetyGate("block")
        annotated = ("How do I raise the log retention?",                  # an unguarded plain unit, annotated, not withheld
                     "kubectl -n kafka patch kafka my-cluster --type merge -p '{\"spec\":{}}'\n")
        for q, t in ((self.Q, self.ANSWER), annotated):
            real = sg.render(gate, q, t)[0]
            self.assertEqual(L.render_with(gate, q, t, neutral=False)[0], real)
            self.assert_no_gate_text(L.render_with(gate, q, t, neutral=True)[0])
        real = sg.render(gate, *annotated)[0]
        self.assertIn("[safety gate: ", real)
        self.assertEqual(L.render_with(gate, *annotated, neutral=True)[0], annotated[1])


class TestStatusRead(unittest.TestCase):
    """Point 3 (W182 (2)): train-gate runs with --swap-rule stale-ok; its [swap] and [server] lines are logged per read. The
    conductor's ruling of 6 Dec: under 1 GB of swap (no [swap] line from train-gate) the chain does the two reads and the room
    check itself, through m8_night3_lib's readers, and logs its [room] and [swap] lines; a refusal exits 8."""

    def setUp(self):
        self.E = fresh(self)
        self.lay = L.Layout(self.E.root, str(self.E.stub))
        self.mem = self.E.p("stub/mem.json")

    def read(self, **mem):
        self.mem.write_text(json.dumps(mem))
        try:
            L.status_read(self.lay, "re")                                               # the need of RE: 60 GiB
            return 0, None
        except L.Refusal as e:
            return e.code, e

    def last(self):
        return L.read_jsonl(self.lay.status_reads)[-1]

    def test_stale_ok_rule_and_the_logged_lines(self):
        L.status_read(self.lay, "re")                                                   # swap under 1 GB: go
        self.mem.write_text(json.dumps({"free_gib": 400, "swap_gb": 3, "pageouts": 10, "swapouts": 5}))
        L.status_read(self.lay, "re")                                                   # stale swap, quiet counters: go
        self.mem.write_text(json.dumps({"free_gib": 400, "swap_gb": 3, "pageouts": 10, "swapouts": 5,
                                        "second": {"pageouts": 11}}))
        with self.assertRaises(L.Refusal) as cm:                                        # Pageouts moved: refused
            L.status_read(self.lay, "re")
        self.assertEqual(cm.exception.code, 8)
        self.mem.write_text(json.dumps({"free_gib": 80, "swap_gb": 3, "pageouts": 10, "swapouts": 5}))
        with self.assertRaises(L.Refusal) as cm:                                        # room 80 < 60 + 30: refused
            L.status_read(self.lay, "re")
        self.assertEqual(cm.exception.code, 8)
        reads = L.read_jsonl(self.lay.status_reads)
        self.assertEqual([(x["reader"], x["swap_rule"], x["train_gate_rc"]) for x in reads],
                         [("stub", "stale-ok", 0), ("stub", "stale-ok", 0), ("stub", "stale-ok", 2), ("stub", "stale-ok", 2)])
        self.assertEqual([x["stale_check"] for x in reads], ["chain", "train-gate", None, None])
        lines = [x["train_gate_lines"] for x in reads]
        self.assertEqual(len(lines[0]), 1)
        self.assertTrue(lines[0][0].startswith("[server] go"))
        self.assertEqual([ln[:6] for ln in lines[1]], ["[swap]", "[serve"])
        self.assertIn("outcome: go (stale swap)", lines[1][0])
        self.assertIn("swap rule stale-ok", lines[1][1])
        self.assertEqual(len(lines[2]), 1)
        self.assertIn("REFUSED (Pageouts moved)", lines[2][0])
        self.assertIn("under the need plus 30", lines[3][0])
        self.assertEqual([x["chain_lines"] for x in reads[1:]], [[], [], []])     # 1 GB or more: train-gate's line is the log
        for x in reads:
            self.assertNotIn("127.0.0.1", json.dumps(x))

    def test_under_1_gb_the_chain_does_the_two_reads(self):
        # quiet counters and enough room: go; the two reads and the room are logged
        self.assertEqual(self.read(free_gib=400, swap_gb=0.4, pageouts=10, swapouts=5)[0], 0)
        x = self.last()
        self.assertEqual((x["train_gate_rc"], x["stale_check"], x["others_rc"]), (0, "chain", 0))
        self.assertEqual([ln[:6] for ln in x["chain_lines"]], ["[room]", "[swap]"])
        self.assertIn("room 400.0 GiB", x["chain_lines"][0])
        sw = x["chain_lines"][1]
        for part in ("read 1 swap 0.40 GB, Pageouts 10, Swapouts 5", "read 2 after 30 s (not slept: --no-sleep): swap 0.40 GB, "
                     "Pageouts 10, Swapouts 5", "room 400.0 GiB", "need 60 + 30 = 90 GiB", "outcome: go (stale swap)"):
            self.assertIn(part, sw)
        self.assertEqual(len(x["train_gate_lines"]), 1)                               # train-gate printed no [swap] line
        # a moved counter, too little room, a grown swap, an unreadable counter: refused, exit 8, the lines logged
        for mem, want in (
                (dict(free_gib=400, swap_gb=0, pageouts=10, swapouts=5, second={"pageouts": 12}), "REFUSED (Pageouts moved)"),
                (dict(free_gib=400, swap_gb=0, pageouts=10, swapouts=5, second={"swapouts": 6}), "REFUSED (Swapouts moved)"),
                (dict(free_gib=80, swap_gb=0, pageouts=10, swapouts=5), "is under the need plus 30 (90 GiB)"),
                (dict(free_gib=89.9, swap_gb=0.9, pageouts=10, swapouts=5), "is under the need plus 30 (90 GiB)"),
                (dict(free_gib=400, swap_gb=0.2, pageouts=10, swapouts=5, second={"swap_gb": 0.6}), "the swap grew"),
                (dict(free_gib=400, swap_gb=0), "a read failed"),
        ):
            with self.subTest(mem=mem):
                code, e = self.read(**mem)
                self.assertEqual(code, 8)
                self.assertIn("W182 (2)", e.why)
                self.assertEqual(e.decides, "the Owner")
                x = self.last()
                self.assertEqual((x["train_gate_rc"], x["stale_check"], x["others_rc"]), (0, "chain", None))
                self.assertTrue(x["chain_lines"][-1].startswith("[swap]"))
                self.assertIn(want, x["chain_lines"][-1])
                self.assertIn("REFUSED", x["chain_lines"][-1])
        # exactly 90 GiB of room is enough
        self.assertEqual(self.read(free_gib=90, swap_gb=0, pageouts=10, swapouts=5)[0], 0)
        self.assertIn("outcome: go (stale swap)", self.last()["chain_lines"][-1])

    def test_1_gb_or_more_goes_through_train_gates_own_line(self):
        self.assertEqual(self.read(free_gib=400, swap_gb=1.0, pageouts=10, swapouts=5)[0], 0)
        x = self.last()
        self.assertEqual((x["stale_check"], x["chain_lines"]), ("train-gate", []))
        self.assertTrue(x["train_gate_lines"][0].startswith("[swap] stale-ok rule (B232): read 1 swap 1.00 GB"))
        code, e = self.read(free_gib=400, swap_gb=1.0, pageouts=10, swapouts=5, second={"swapouts": 9})
        self.assertEqual(code, 8)
        x = self.last()
        self.assertEqual((x["train_gate_rc"], x["stale_check"], x["chain_lines"]), (2, None, []))
        self.assertIn("REFUSED (Swapouts moved)", x["train_gate_lines"][0])
        self.assertNotIn("W182 (2)", e.why)                                        # train-gate's own refusal


if __name__ == "__main__":
    unittest.main()
