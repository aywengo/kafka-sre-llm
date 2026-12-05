"""B218: scripts/m8_night4b.sh (night 4's follow-on: F2, G1, G2, G3) and scripts/m8_parity.py, rehearsed with a stub job and a stub
server status; and the follow-on launcher (--dry) and end notice in work/m8/night4/ (git-ignored: those tests are skipped where the
files are not). No model, no GPU, no server request: HOME is a temporary folder and OMLX_* is unset. The real scripts/run_guarded.py runs
the stub, so the SIGTERM-to-the-guard path of the 07:00 rule is the real one. Every rehearsal writes only under its own temporary
folder."""
import hashlib
import json
import os
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SCRIPT = ROOT / "scripts" / "m8_night4b.sh"
PARITY = ROOT / "scripts" / "m8_parity.py"
PY = ROOT / ".venv" / "bin" / "python"
BASH = "/bin/bash" if Path("/bin/bash").exists() else "bash"
NEEDED = (PY, SCRIPT, PARITY, ROOT / "scripts" / "run_guarded.py", ROOT / "scripts" / "m8_night3_lib.py",
          ROOT / "scripts" / "m8_night2_lib.py", ROOT / "scripts" / "m8_teacher.py")
LAUNCHER = ROOT / "work" / "m8" / "night4" / "followon.sh"
NOTIFY = ROOT / "work" / "m8" / "night4" / "followon_notify.sh"
NOTICE = ROOT / "work" / "m8" / "night4" / "followon_notice.py"
sys.path.insert(0, str(ROOT / "scripts"))

# The stub of the three jobs, called with the real jobs' arguments: `answer` (scripts/m8_gen.py answer), `parity-gen answer`
# (scripts/m8_parity.py gen answer: also <out>.tokens.jsonl) and `fuse` (python -m mlx_lm fuse). Resumable like m8_gen; a line per item;
# .done with m8_gen's fields. Every call is recorded in STUB_CALLS.
STUB = r'''
import hashlib, json, os, sys, time
from pathlib import Path
args = sys.argv[1:]
with open(os.environ["STUB_CALLS"], "a") as f:
    f.write(json.dumps(args) + "\n")
def opt(k, d=None):
    return args[args.index(k) + 1] if k in args else d
if args[0] == "fuse":
    p = Path(opt("--save-path")); p.mkdir(parents=True, exist_ok=True)
    print("Loading pretrained model", flush=True)
    time.sleep(float(os.environ.get("STUB_FUSE_SECS", "0")))
    (p / "config.json").write_text("{}"); (p / "tokenizer.json").write_text("{}"); (p / "model.safetensors").write_bytes(b"w" * 64)
    sys.exit(0)
parity = args[0] == "parity-gen"
a = args[2:] if parity else args[1:]
inp, out = Path(opt("--input")), Path(opt("--out"))
rows = [json.loads(l) for l in inp.read_text().splitlines() if l.strip()]
side = inp.with_suffix(".ids.jsonl")
ids = [r["id"] for r in rows] if all("id" in r for r in rows) else [json.loads(l)["id"] for l in side.read_text().splitlines() if l.strip()]
done = {json.loads(l)["id"] for l in out.read_text().splitlines() if l.strip()} if out.exists() else set()
todo = [i for i in ids if i not in done]
print(f"gen answer: {len(ids)} rows, {len(done)} done, {len(todo)} to do", flush=True)
fail = os.environ.get("STUB_FAIL_ONCE", "")
flag = Path(os.environ["STUB_CALLS"] + ".failed_" + out.name)
diff = os.environ.get("STUB_PARITY_DIFF", "")          # "adapter:K:POS": the K-th id of the adapter side differs at POS
for n, rid in enumerate(todo):
    time.sleep(float(os.environ.get("STUB_ITEM_SECS", "0")))
    if fail and fail in out.name and n == 1 and not flag.exists():
        flag.write_text("1"); print("RuntimeError: stub failure", flush=True); sys.exit(1)
    if parity:
        toks = list(range(100))
        if diff:
            s, k, pos = diff.split(":")
            if s in out.name and ids.index(rid) == int(k):
                toks[int(pos)] = 9999
        with open(str(out) + ".tokens.jsonl", "a") as f:
            f.write(json.dumps({"id": rid, "tokens": toks}) + "\n")
    with open(out, "a") as f:
        f.write(json.dumps({"id": rid, "answer": "stub", "prompt_tokens": 10, "gen_tokens": 5, "truncated": n == 0,
                            "empty": False}) + "\n")
    print(f"item {rid}: prompt_tokens 10 gen_tokens 5 secs 0.0 truncated {n == 0} empty False", flush=True)
got = [json.loads(l) for l in out.read_text().splitlines() if l.strip()]
ad = opt("--adapter")
Path(str(out) + ".done").write_text(json.dumps({"mode": "answer", "items": len(got), "wall_s": 1.0, "prompt_tokens": 10,
    "gen_tokens": 5, "peak_mem_gb": 1.0, "batch": int(opt("--batch", "8")), "max_tokens": 2048, "temp": float(opt("--temp", "0")),
    "seed": int(opt("--seed", "0")), "model": Path(opt("--model")).name, "adapter": Path(ad).name if ad else None,
    "input_sha256": hashlib.sha256(inp.read_bytes()).hexdigest(), "empty": 0, "truncated": sum(1 for r in got if r["truncated"])}) + "\n")
print("gen done", flush=True)
'''


def sha(p):
    return hashlib.sha256(Path(p).read_bytes()).hexdigest()


def jl(path, rows):
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    Path(path).write_text("".join(json.dumps(r) + "\n" for r in rows))


def msgs(i):
    return [{"role": "system", "content": "sys"}, {"role": "user", "content": f"user {i}"}]


def make_work(d, night4=True, train_done=True):
    """A rehearsal folder: night 4's outputs, the base, the dev rows, the 16 prompts, the pair files, the stub."""
    w = Path(d)
    rd = w / "sft" / "runs" / "lora"
    (rd / "adapter").mkdir(parents=True)
    (rd / "adapter" / "adapters.safetensors").write_bytes(b"final")
    (rd / "adapter" / "adapter_config.json").write_text("{}")
    td = {"steps": 27, "config_sha": "c" * 64}
    if train_done:
        (rd / "train.done").write_text(json.dumps(td))
    if night4:
        m = {"done": True, "arm": "lora", "config_sha": "c" * 64, "finished": "2026-12-02T19:45:00+01:00"}
        if train_done:
            m["train_done_sha256"] = sha(rd / "train.done")
        (w / "sft" / "night4_lora.done").write_text(json.dumps(m))
    (w / "base").mkdir()
    (w / "base_download.done").write_text(f"repo: stub\nrevision: abc\nmodel.safetensors sha256=00 bytes=1000\nsnapshot: {w / 'base'}\n")
    jl(w / "dev_rows.jsonl", [{"messages": msgs(i)} for i in range(40)])
    jl(w / "dev_rows.ids.jsonl", [{"id": f"m8d-{i:02d}"} for i in range(40)])
    jl(w / "gen16.jsonl", [{"messages": msgs(i)} for i in range(16)])
    jl(w / "gen16.ids.jsonl", [{"id": f"p{i:02d}"} for i in range(16)])
    pids = [f"q{i}" for i in range(6)]
    keep = []
    for i, q in enumerate(pids):
        m = msgs(q)
        keep.append({"id": q, "answer": "chosen text", "system_sha256": hashlib.sha256(m[0]["content"].encode()).hexdigest(),
                     "user_sha256": hashlib.sha256(m[1]["content"].encode()).hexdigest(), "d1": {"keep": True}})
    jl(w / "pair" / "keep.jsonl", keep)
    jl(w / "pair" / "rows_pair_final.jsonl", [{"messages": msgs(q)} for q in pids + ["q9"]])
    jl(w / "pair" / "rows_pair_final.ids.jsonl", [{"id": q} for q in pids + ["q9"]])
    jl(w / "pair" / "rows_withheld_final.ids.jsonl", [{"id": "q0", "withheld": {"seed_in_pack": True}},
                                                      {"id": "q1", "withheld": {"seed_in_pack": False}}])
    (w / "stub.py").write_text(STUB)
    return w


RULING_LINE = "P-12 RULING: proceed for G3 and DPO; exports wait"     # B225


def ruling_file(path, text=None):
    """A conductor's ruling file (B225) -> (path, sha256)."""
    Path(path).write_text(text if text is not None else f"# P-12 ruling (test)\n\nThe margins are near-ties.\n\n{RULING_LINE}\n")
    return Path(path), sha(path)


def parity_state(w):
    """The parity folder's names and sha256: a ruling changes nothing there."""
    return {p.name: sha(p) for p in sorted((Path(w) / "parity").iterdir())}


def env(home, w, **extra):
    e = {k: v for k, v in os.environ.items() if not k.startswith("OMLX") and k != "JUDGE_API_KEY"}
    e.update({"HOME": str(home), "STUB_CALLS": str(w / "calls.jsonl")})
    e.update({k: str(v) for k, v in extra.items()})
    return e


def calls(w):
    p = w / "calls.jsonl"
    return [json.loads(l) for l in p.read_text().splitlines()] if p.exists() else []


@unittest.skipUnless(all(p.exists() for p in NEEDED), "the chain's inputs are not here")
class Chain(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.home = Path(self.tmp.name) / "home"
        self.home.mkdir()

    def tearDown(self):
        self.tmp.cleanup()

    def work(self, **kw):
        return make_work(Path(self.tmp.name) / "w", **kw)

    def run_chain(self, w, *extra, clock="2026-12-02T21:30:00+01:00", night_start="21:00", timeout=240, **envx):
        cmd = [BASH, str(SCRIPT), "--night-start", night_start, "--rehearse", "--work", str(w), "--stub-bin", str(w / "stub.py"),
               "--plant-clock", clock, *extra]
        return subprocess.run(cmd, cwd=ROOT, env=env(self.home, w, **envx), capture_output=True, text=True, timeout=timeout)

    def steps(self, w):
        p = w / "night4b_steps.jsonl"
        return [json.loads(l) for l in p.read_text().splitlines()] if p.exists() else []

    def test_full_rehearsal_runs_every_step_with_the_real_arguments(self):
        w = self.work()
        r = self.run_chain(w)
        self.assertEqual(r.returncode, 0, r.stdout[-3000:] + r.stderr[-2000:])
        self.assertTrue((w / "night4b.done").exists())
        c = calls(w)
        self.assertEqual([x[0] for x in c], ["answer", "fuse", "parity-gen", "parity-gen", "answer"])
        ad, base = str(w / "sft/runs/lora/adapter"), str(w / "base")
        f2 = c[0]
        self.assertEqual(f2[f2.index("--adapter") + 1], ad)
        self.assertEqual(f2[f2.index("--model") + 1], base)
        self.assertEqual(f2[f2.index("--batch") + 1], "8")
        self.assertEqual(f2[f2.index("--out") + 1], str(w / "dev_answers/sft_final.jsonl"))
        self.assertNotIn("--temp", f2)
        fu = c[1]
        self.assertEqual(fu[fu.index("--save-path") + 1], str(w / "fused/sft_lora.partial"))
        self.assertNotIn("--dequantize", fu)
        gf, ga = c[2], c[3]
        self.assertEqual(gf[gf.index("--model") + 1], str(w / "fused/sft_lora"))
        self.assertNotIn("--adapter", gf)
        self.assertEqual(ga[ga.index("--adapter") + 1], ad)
        self.assertEqual((gf[gf.index("--batch") + 1], ga[ga.index("--batch") + 1]), ("1", "1"))
        g3 = c[4]
        self.assertEqual(g3[g3.index("--model") + 1], str(w / "fused/sft_lora"))
        self.assertEqual([g3[g3.index(k) + 1] for k in ("--batch", "--temp", "--seed")], ["16", "0.8", "92"])
        # the candidates: q0 is a valid abstention prompt (left out), q1 has no valid seed (O11: content); 5 x 2 rows
        cand = [json.loads(l)["id"] for l in (w / "onpolicy/candidates.jsonl").read_text().splitlines()]
        self.assertEqual(cand, [f"q{i}.s{s}" for i in range(1, 6) for s in (1, 2)])
        g3d = json.loads((w / "onpolicy/g3.done").read_text())
        self.assertEqual((g3d["candidates"], g3d["samples"]), (5, 10))
        self.assertEqual(g3d["candidate_ids_sha256"], hashlib.sha256("".join(f"q{i}\n" for i in range(1, 6)).encode()).hexdigest())
        fd = json.loads((w / "fused/sft_lora.done").read_text())
        self.assertIn("model.safetensors", fd["weights_sha256"])
        self.assertFalse((w / "fused/sft_lora.partial").exists())
        st = {s["step"]: s for s in self.steps(w)}
        self.assertEqual({k: v["state"] for k, v in st.items()}, {"F2": "done", "G1": "done", "G2": "done", "G3": "done"})
        self.assertEqual((st["F2"]["n"], st["F2"]["errored"], st["F2"]["truncated"]), (40, 0, 1))    # the stub truncates its first item
        res = json.loads((w / "parity/p12_result.json").read_text())
        self.assertTrue(res["pass"])
        self.assertEqual(res["identical"], 16)
        ledger = (w / "STUDIO_HOURS.md").read_text()
        for k in ("night 4b F2", "night 4b G1", "night 4b G2 P-12 merge parity, fused", "night 4b G2 P-12 merge parity, base",
                  "night 4b G3"):
            self.assertIn(k, ledger)
        self.assertEqual(ledger.count("(B218, rc 0)"), 5)
        self.assertEqual(json.loads((w / "status.json").read_text())["state"], "DONE")
        hb = (w / "HEARTBEAT.md").read_text()
        self.assertIn("m8_night4b: started", hb)
        self.assertIn("m8_night4b: done", hb)
        self.assertFalse((w / "night4b.lock").exists())
        # a rerun: every step's done file exists, so every step is skipped and nothing runs
        (w / "night4b.done").unlink()
        r = self.run_chain(w)
        self.assertEqual(r.returncode, 0, r.stdout[-2000:] + r.stderr[-2000:])
        self.assertEqual(len(calls(w)), 5)
        log = (w / "logs/m8_night4b.log").read_text()
        for k in ("F2: sft_final.jsonl.done exists: skipped", "G1: sft_lora.done exists: skipped", "G2: p12.done exists: skipped",
                  "G3: g3.done exists: skipped"):
            self.assertIn(k, log)
        # a dry run after every step (the launcher's step 0 on a re-arm): rc 0, and G1's precheck is not run on the finished fuse
        r = subprocess.run([BASH, str(SCRIPT), "--dry-run", "--night-start", "21:00", "--rehearse", "--work", str(w), "--stub-bin",
                            str(w / "stub.py")], cwd=ROOT, env=env(self.home, w), capture_output=True, text=True, timeout=60)
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertIn("sft_lora.done exists now: G1 is skipped", r.stdout)
        self.assertNotIn("REFUSED", r.stdout)
        # the end notice from the rehearsal's records
        if NOTICE.exists():
            n = subprocess.run([str(PY), "-I", str(NOTICE), "--root", str(w)], cwd=ROOT, capture_output=True, text=True, timeout=60)
            self.assertEqual(n.returncode, 0, n.stderr)
            for k in ("exit 0, marker", "16 of 16 identical", "PASS", "on-policy samples: 10 for 5 prompts", "of the 64 h cap",
                      "F2 (the SFT final's 40 dev answers): skipped"):
                self.assertIn(k, n.stdout)

    def test_each_step_is_skipped_when_its_done_file_exists(self):
        w = self.work()
        self.assertEqual(self.run_chain(w).returncode, 0)
        n0 = len(calls(w))
        # remove the marker and G3's done file only: F2, G1 and G2 are skipped, G3's run is skipped too (its output's .done
        # exists) and g3.done is written again
        (w / "night4b.done").unlink()
        (w / "onpolicy/g3.done").unlink()
        r = self.run_chain(w)
        self.assertEqual(r.returncode, 0, r.stdout[-2000:] + r.stderr[-2000:])
        self.assertEqual(len(calls(w)), n0)
        self.assertIn("sft_samples.jsonl.done exists: the run is skipped", (w / "logs/m8_night4b.log").read_text())
        self.assertTrue((w / "onpolicy/g3.done").exists())
        # remove G2's pass marker and the fused side's outputs: only the fused side runs again
        (w / "night4b.done").unlink()
        (w / "parity/p12.done").unlink()
        for s in ("", ".done", ".tokens.jsonl", ".settings.json"):
            p = w / f"parity/p12_fused.jsonl{s}"
            if p.exists():
                p.unlink()
        r = self.run_chain(w)
        self.assertEqual(r.returncode, 0, r.stdout[-2000:] + r.stderr[-2000:])
        c = calls(w)
        self.assertEqual(len(c), n0 + 1)
        self.assertEqual(c[-1][0], "parity-gen")
        self.assertIn(str(w / "fused/sft_lora"), c[-1])

    def test_start_refused_when_night4_marker_or_train_done_is_missing(self):
        for kw in ({"night4": False}, {"train_done": False}):
            with self.subTest(**kw):
                w = make_work(Path(tempfile.mkdtemp(dir=self.tmp.name)) / "w", **kw)
                r = self.run_chain(w)
                self.assertEqual(r.returncode, 4, r.stdout[-2000:] + r.stderr[-2000:])
                self.assertIn("not started: night 4 did not finish", r.stdout)
                self.assertEqual(calls(w), [])
                self.assertFalse((w / "night4b.lock").exists())
                self.assertFalse((w / "status.json").exists())
                self.assertIn("not started: night 4 did not finish", (w / "HEARTBEAT.md").read_text())
                # --check-start says the same
                c = subprocess.run([BASH, str(SCRIPT), "--check-start", "--rehearse", "--work", str(w), "--stub-bin",
                                    str(w / "stub.py")], cwd=ROOT, env=env(self.home, w), capture_output=True, text=True, timeout=60)
                self.assertEqual(c.returncode, 4)

    def test_gates_refuse_before_any_run(self):
        cases = {
            "other job": ({"extra": ["--plant-other-job"]}, 2, "another job runs"),
            "server busy": ({"busy": True}, 2, "the server or the memory is not free"),
            "memory short": ({"mem": {"free_gib": 100, "swap_gb": 0.2}}, 2, "the server or the memory is not free"),
            "cutoff": ({"clock": "2026-12-02T12:00:00+01:00"}, 5, "cutoff"),
            "lock": ({"lock": True}, 2, "another night 4b chain runs"),
        }
        for name, (k, code, text) in cases.items():
            with self.subTest(name):
                w = make_work(Path(tempfile.mkdtemp(dir=self.tmp.name)) / "w")
                if k.get("busy"):
                    subprocess.run([str(PY), "scripts/m8_night2_lib.py", "stub-status", "init", "--file", str(w / "stub_status.json"),
                                    "--busy", "100"], cwd=ROOT, check=True, capture_output=True)
                if "mem" in k:
                    (w / "stub_mem.json").write_text(json.dumps(k["mem"]))
                if k.get("lock"):
                    (w / "night4b.lock").write_text(f"{os.getpid()} now\n")
                r = self.run_chain(w, *k.get("extra", []), clock=k.get("clock", "2026-12-02T21:30:00+01:00"))
                self.assertEqual(r.returncode, code, r.stdout[-2000:] + r.stderr[-2000:])
                self.assertIn(text, r.stdout + r.stderr)
                self.assertEqual(calls(w), [])
                if code == 2 and name != "lock":
                    st = json.loads((w / "status.json").read_text())
                    self.assertEqual((st["state"], st["needs_human"]), ("WAITING", False))

    def test_parity_failure_stops_the_chain_with_exit_3(self):
        w = self.work()
        r = self.run_chain(w, STUB_PARITY_DIFF="adapter:3:10")
        self.assertEqual(r.returncode, 3, r.stdout[-2000:] + r.stderr[-2000:])
        self.assertTrue((w / "parity/p12.failed").exists())
        self.assertFalse((w / "parity/p12.done").exists())
        res = json.loads((w / "parity/p12_result.json").read_text())
        self.assertEqual((res["identical"], res["earliest_divergence"], res["pass"]), (15, 10, False))
        self.assertEqual([x[0] for x in calls(w)], ["answer", "fuse", "parity-gen", "parity-gen"])     # no G3
        self.assertFalse((w / "onpolicy/candidates.jsonl").exists())
        st = json.loads((w / "status.json").read_text())
        self.assertEqual((st["state"], st["needs_human"]), ("STOPPED", True))
        self.assertIn("P-12's merge parity FAILED", (w / "HEARTBEAT.md").read_text())
        r = self.run_chain(w)                      # a rerun stops at once on the recorded failure
        self.assertEqual(r.returncode, 3)
        self.assertIn("FAILED earlier", r.stdout)
        self.assertEqual(len(calls(w)), 4)

    def failed_parity(self):
        """A rehearsal folder after a failed P-12 (exit 3), as the real tree after night 4b's G2: p12.failed, no p12.done."""
        w = self.work()
        r = self.run_chain(w, STUB_PARITY_DIFF="adapter:3:10")
        self.assertEqual(r.returncode, 3, r.stdout[-2000:] + r.stderr[-2000:])
        self.assertTrue((w / "parity/p12.failed").exists())
        self.assertFalse((w / "parity/p12.done").exists())
        return w

    def dry(self, w, *extra):
        return subprocess.run([BASH, str(SCRIPT), "--dry-run", "--night-start", "21:00", "--rehearse", "--work", str(w), "--stub-bin",
                               str(w / "stub.py"), *extra], cwd=ROOT, env=env(self.home, w), capture_output=True, text=True, timeout=60)

    def test_p12_ruling_runs_g3_and_writes_the_ruling_everywhere(self):
        w = self.failed_parity()
        before = parity_state(w)
        rf, rs = ruling_file(Path(self.tmp.name) / "p12_ruling.md")
        rul = ["--p12-ruling", str(rf), "--p12-ruling-sha256", rs]
        r = self.run_chain(w, *rul)
        self.assertEqual(r.returncode, 0, r.stdout[-3000:] + r.stderr[-2000:])
        c = calls(w)
        self.assertEqual([x[0] for x in c], ["answer", "fuse", "parity-gen", "parity-gen", "answer"])     # G2 not rerun; G3 ran
        g3 = c[4]
        self.assertEqual(g3[g3.index("--model") + 1], str(w / "fused/sft_lora"))
        self.assertEqual([g3[g3.index(k) + 1] for k in ("--batch", "--temp", "--seed")], ["16", "0.8", "92"])
        self.assertEqual(parity_state(w), before)                    # p12.failed kept, no p12.done, nothing else written there
        phrase = f"P-12 failed; G3 ran under ruling {rs}"
        st = {s["step"]: s for s in self.steps(w)}
        self.assertEqual((st["G2"]["state"], st["G2"]["rc"]), ("failed, overridden by ruling", 3))
        self.assertEqual((st["G2"]["p12_ruling"], st["G2"]["p12_ruling_sha256"], st["G2"]["p12_failed_sha256"]),
                         ("p12_ruling.md", rs, before["p12.failed"]))
        self.assertIn(rs, st["G2"]["note"])
        self.assertEqual(st["G3"]["state"], f"done ({phrase})")
        self.assertEqual(st["G3"]["note"], phrase)
        mk = json.loads((w / "night4b.done").read_text())
        self.assertEqual((mk["p12"], mk["p12_ruling"]), (phrase, {"path": "p12_ruling.md", "sha256": rs}))
        log = (w / "logs/m8_night4b.log").read_text()
        self.assertIn(f"failed, overridden by ruling {str(rf)} (sha256 {rs})", log)
        self.assertIn("[p12] the P-12 ruling is accepted", log)
        hb = (w / "HEARTBEAT.md").read_text()
        self.assertIn(f"overridden by the conductor's ruling {str(rf)} (sha256 {rs})", hb)
        self.assertIn(f"m8_night4b: done: F2, G1, G2 ({phrase}; the exports wait for the Owner), G3", hb)
        self.assertNotIn("parity passed", hb)
        stt = json.loads((w / "status.json").read_text())
        self.assertEqual(stt["state"], "DONE")
        self.assertIn(phrase, stt["note"])
        self.assertIn("night 4b G3", (w / "STUDIO_HOURS.md").read_text())
        # the end notice (work/m8/night4/followon_notice.py, unchanged) prints G3's record state
        if NOTICE.exists():
            n = subprocess.run([str(PY), "-I", str(NOTICE), "--root", str(w)], cwd=ROOT, capture_output=True, text=True, timeout=60)
            self.assertEqual(n.returncode, 0, n.stderr)
            for k in (phrase, "G2 (P-12's merge parity): failed, overridden by ruling", "15 of 16 identical", "FAILED",
                      "on-policy samples: 10 for 5 prompts", "exit 0, marker"):
                self.assertIn(k, n.stdout)
        # a rerun under the same ruling: every step is skipped, nothing runs, the parity folder is untouched
        (w / "night4b.done").unlink()
        r = self.run_chain(w, *rul)
        self.assertEqual(r.returncode, 0, r.stdout[-2000:] + r.stderr[-2000:])
        self.assertEqual(len(calls(w)), 5)
        self.assertEqual(parity_state(w), before)
        self.assertEqual(json.loads((w / "night4b.done").read_text())["p12"], phrase)

    def test_p12_ruling_refused_keeps_exit_3(self):
        w = self.failed_parity()
        before = parity_state(w)
        good, gs = ruling_file(Path(self.tmp.name) / "ok.md")
        noline, ns = ruling_file(Path(self.tmp.name) / "noline.md", f"# a draft\n\n{RULING_LINE[:-13]}\n- {RULING_LINE}.\n")
        cases = {
            "no option": [],
            "wrong sha256": ["--p12-ruling", str(good), "--p12-ruling-sha256", "0" * 64],
            "malformed sha256": ["--p12-ruling", str(good), "--p12-ruling-sha256", gs[:12]],
            "missing ruling line": ["--p12-ruling", str(noline), "--p12-ruling-sha256", ns],
            "missing file": ["--p12-ruling", str(Path(self.tmp.name) / "none.md"), "--p12-ruling-sha256", gs],
        }
        for name, extra in cases.items():
            with self.subTest(name):
                r = self.run_chain(w, *extra)
                self.assertEqual(r.returncode, 3, r.stdout[-2000:] + r.stderr[-2000:])
                self.assertIn("P-12's merge parity FAILED earlier", r.stdout)
                self.assertIn("G3 and the exports wait for the conductor", r.stdout)
                self.assertEqual(len(calls(w)), 4)                              # no G3
                self.assertFalse((w / "onpolicy/candidates.jsonl").exists())
                self.assertFalse((w / "night4b.done").exists())
                self.assertEqual(parity_state(w), before)
                st = json.loads((w / "status.json").read_text())
                self.assertEqual((st["state"], st["needs_human"]), ("STOPPED", True))
                self.assertEqual(self.steps(w)[-1]["state"], "stopped")
                if extra:
                    self.assertIn("the P-12 ruling given is NOT accepted", r.stdout)
                else:
                    self.assertNotIn("ruling", r.stdout)
        # only one of the two options: refused at the arguments (exit 6), nothing started
        for extra in (["--p12-ruling", str(good)], ["--p12-ruling-sha256", gs]):
            r = self.run_chain(w, *extra)
            self.assertEqual(r.returncode, 6, r.stdout + r.stderr)
            self.assertIn("go together", r.stderr)
        self.assertEqual(len(calls(w)), 4)
        # a ruling given in advance does not cover a parity that fails in the same run
        w2 = make_work(Path(tempfile.mkdtemp(dir=self.tmp.name)) / "w")
        r = self.run_chain(w2, "--p12-ruling", str(good), "--p12-ruling-sha256", gs, STUB_PARITY_DIFF="adapter:3:10")
        self.assertEqual(r.returncode, 3, r.stdout[-2000:] + r.stderr[-2000:])
        self.assertEqual([x[0] for x in calls(w2)], ["answer", "fuse", "parity-gen", "parity-gen"])
        self.assertTrue((w2 / "parity/p12.failed").exists())

    def test_p12_ruling_dry_run_shows_g3_next_and_touches_nothing(self):
        w = self.failed_parity()
        before = parity_state(w)
        steps0 = (w / "night4b_steps.jsonl").read_text()
        rf, rs = ruling_file(Path(self.tmp.name) / "p12_ruling.md")
        r = self.dry(w, "--p12-ruling", str(rf), "--p12-ruling-sha256", rs)
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        stub, fused = str(w / "stub.py"), str(w / "fused/sft_lora")
        g3cmd = (f"-- {PY.relative_to(ROOT)} {stub} answer --model {fused} --base-tokenizer {w / 'base'} --input {w / 'onpolicy/candidates.jsonl'} "
                 f"--out {w / 'onpolicy/sft_samples.jsonl'} --batch 16 --temp 0.8 --seed 92")
        self.assertIn("[plan] now: the steps that would run: G3; every other step is skipped (G2: failed, overridden by ruling " + rs, r.stdout)
        nxt = [l for l in r.stdout.splitlines() if l.startswith("[plan] next step: ")]
        self.assertEqual(len(nxt), 1, r.stdout)
        self.assertTrue(nxt[0].startswith("[plan] next step: G3: "), nxt[0])
        self.assertIn("--name m8_night4b_g3", nxt[0])
        self.assertTrue(nxt[0].endswith(g3cmd), (nxt[0], g3cmd))
        self.assertIn(f"then: the marker {w / 'night4b.done'} and the end notice say 'P-12 failed; G3 ran under ruling {rs}'", r.stdout)
        for other in (f"{stub} fuse", f"{stub} parity-gen", f"{stub} answer --model {w / 'base'}"):    # no other step's command
            self.assertNotIn(other, r.stdout)
        self.assertIn("sft_lora.done exists now: G1 is skipped", r.stdout)
        self.assertIn("F2 is skipped", r.stdout)
        self.assertEqual(parity_state(w), before)
        self.assertEqual((w / "night4b_steps.jsonl").read_text(), steps0)
        self.assertFalse((w / "onpolicy/candidates.jsonl").exists())
        self.assertEqual(len(calls(w)), 4)
        # without a ruling, or with one that is not accepted: the dry run says the chain stops at G2 (exit 3) and nothing runs
        for extra in ([], ["--p12-ruling", str(rf), "--p12-ruling-sha256", "1" * 64]):
            r = self.dry(w, *extra)
            self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
            self.assertIn("[plan] now: the chain would stop at G2 (exit 3: P-12 failed", r.stdout)
            self.assertIn("no step would run", r.stdout)
            self.assertNotIn("next step", r.stdout)
            self.assertNotIn(f"{stub} answer --model {fused}", r.stdout)
            self.assertEqual("NOT accepted" in r.stdout, bool(extra))
        self.assertEqual(parity_state(w), before)

    def test_parity_passes_with_one_late_divergence(self):
        w = self.work()
        r = self.run_chain(w, STUB_PARITY_DIFF="adapter:3:50")
        self.assertEqual(r.returncode, 0, r.stdout[-2000:] + r.stderr[-2000:])
        res = json.loads((w / "parity/p12_result.json").read_text())
        self.assertEqual((res["identical"], res["earliest_divergence"], res["pass"]), (15, 50, True))

    def test_a_failed_run_is_tried_once_more_and_resumes(self):
        w = self.work()
        r = self.run_chain(w, STUB_FAIL_ONCE="sft_final")
        self.assertEqual(r.returncode, 0, r.stdout[-2000:] + r.stderr[-2000:])
        c = [x for x in calls(w) if x[0] == "answer"]
        self.assertEqual(len(c), 3)                  # F2 twice (the retry resumes), G3 once
        self.assertIn("tried once more", (w / "logs/m8_night4b.log").read_text())
        self.assertEqual(len((w / "dev_answers/sft_final.jsonl").read_text().splitlines()), 40)

    def test_0700_rule_at_the_gate(self):
        w = self.work()
        r = self.run_chain(w, "--plant-est-s", str(4 * 3600), clock="2026-12-02T07:10:00+01:00")
        self.assertEqual(r.returncode, 5, r.stdout[-2000:] + r.stderr[-2000:])
        self.assertIn("after 07:00 (W105)", r.stdout)
        self.assertEqual(calls(w), [])
        st = json.loads((w / "status.json").read_text())
        self.assertEqual((st["state"], st["needs_human"]), ("STOPPED", False))
        w2 = make_work(Path(tempfile.mkdtemp(dir=self.tmp.name)) / "w")
        r = self.run_chain(w2, "--plant-est-s", "600", clock="2026-12-02T07:10:00+01:00")
        self.assertEqual(r.returncode, 0, r.stdout[-2000:] + r.stderr[-2000:])       # each run ends by 10:00: they start

    def test_0700_rule_sigterm_to_the_guard_when_the_estimate_ends_after_10(self):
        w = self.work()
        r = self.run_chain(w, "--plant-est-s", str(4 * 3600), clock="2026-12-02T06:59:58+01:00", STUB_ITEM_SECS="0.5")
        self.assertEqual(r.returncode, 5, r.stdout[-3000:] + r.stderr[-2000:])
        log = (w / "logs/m8_night4b.log").read_text()
        self.assertIn("the 07:00 rule (W105", log)
        self.assertIn("SIGTERM to the guard", log)
        self.assertLess(len((w / "dev_answers/sft_final.jsonl").read_text().splitlines()), 40)
        self.assertFalse((w / "dev_answers/sft_final.jsonl.done").exists())
        self.assertIn("night 4b F2", (w / "STUDIO_HOURS.md").read_text())

    def test_0700_rule_continues_by_10_then_sigterm_at_10(self):
        w = self.work()
        # the clock starts at 06:59:59 and runs 60 times faster in the watch: 07:00 comes after about 1 s; the estimate (20 min)
        # ends by 10:00, so the run continues; 10:00 comes after about 3 min of fake time... too long; so the second case below
        r = self.run_chain(w, "--plant-est-s", "1200", "--clock-speed", "60", clock="2026-12-02T06:59:59+01:00", STUB_ITEM_SECS="0.05")
        self.assertEqual(r.returncode, 0, r.stdout[-3000:] + r.stderr[-2000:])
        self.assertIn("by 10:00: it continues", (w / "logs/m8_night4b.log").read_text())
        w2 = make_work(Path(tempfile.mkdtemp(dir=self.tmp.name)) / "w")
        # started at 07:30 (allowed: its estimate ends 07:40), the clock 3600 times faster: 10:00 comes after 2.5 s
        r = self.run_chain(w2, "--plant-est-s", "600", "--clock-speed", "3600", clock="2026-12-02T07:30:00+01:00", STUB_ITEM_SECS="0.5")
        self.assertEqual(r.returncode, 5, r.stdout[-3000:] + r.stderr[-2000:])
        self.assertIn("10:00 (W105: the run was allowed past 07:00 until 10:00)", (w2 / "logs/m8_night4b.log").read_text())

    def test_dry_run_and_arguments(self):
        w = self.work()
        r = subprocess.run([BASH, str(SCRIPT), "--dry-run", "--night-start", "21:00", "--rehearse", "--work", str(w), "--stub-bin",
                            str(w / "stub.py")], cwd=ROOT, env=env(self.home, w), capture_output=True, text=True, timeout=60)
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        for k in ("F2 (planned", "G1 (planned", "G2 (planned", "G3 (planned", "--batch 16 --temp 0.8 --seed 92",
                  "--stall-min 40 --max-restarts 1 --other-retries 0 --name m8_night4b_g3",
                  "--stall-min 20 --max-restarts 1 --other-retries 0 --name m8_night4b_f2",
                  "SFT exports (8, 4, 2 bit): not in this chain"):
            self.assertIn(k, r.stdout)
        self.assertFalse((w / "night4b_steps.jsonl").exists())
        self.assertEqual(calls(w), [])
        for bad in (["--night-start", "07:30"], [], ["--night-start", "21:00", "--wait-pid", "x1"],
                    ["--night-start", "21:00", "--plant-clock", "2026-12-02T21:00:00+01:00"]):
            r = subprocess.run([BASH, str(SCRIPT), *bad], cwd=ROOT, env=env(self.home, w), capture_output=True, text=True, timeout=30)
            self.assertEqual(r.returncode, 6, (bad, r.stderr))


@unittest.skipUnless(PY.exists(), "no venv")
class Helpers(unittest.TestCase):
    """The helpers inside the chain, run as `.venv/bin/python - SUBCOMMAND` with their text on stdin."""

    @classmethod
    def setUpClass(cls):
        t = SCRIPT.read_text()
        cls.code = t.split("<<'PYEOF'\n", 1)[1].split("\nPYEOF\n", 1)[0]

    def h(self, *args):
        return subprocess.run([str(PY), "-", *args], input=self.code, cwd=ROOT, capture_output=True, text=True, timeout=60)

    def test_clock_gate(self):
        cases = [("06:30", "21:00", 99999, 0), ("07:10", "21:00", 3600, 0), ("07:10", "21:00", 4 * 3600, 5),
                 ("22:00", "21:00", 99999, 0), ("12:00", "13:00", 60, 5), ("12:30", "12:00", 99999, 0), ("09:59", "21:00", 30, 0),
                 ("09:59", "21:00", 120, 5)]
        for now, ns, est, code in cases:
            with self.subTest(now=now, ns=ns, est=est):
                r = self.h("clock-gate", "--night-start", ns, "--est-s", str(est), "--fake-now", f"2026-12-03T{now}:00+01:00")
                self.assertEqual(r.returncode, code, r.stdout + r.stderr)

    def test_g3_build_pins_and_count_on_the_real_files(self):
        real = [ROOT / "work/m8/d1/night2_pair/keep.jsonl", ROOT / "work/m8/night2/rows_pair_final.jsonl",
                ROOT / "work/m8/night2/rows_withheld_final.ids.jsonl"]
        if not all(p.exists() for p in real):
            self.skipTest("the pair files are not here")
        with tempfile.TemporaryDirectory() as d:
            r = self.h("g3-build", "--keep", str(real[0]), "--rows", str(real[1]), "--withheld", str(real[2]), "--out",
                       f"{d}/c.jsonl", "--record", f"{d}/r.json", "--temp", "0.8", "--seed", "92", "--batch", "16")
            self.assertEqual(r.returncode, 0, r.stderr)
            rec = json.loads(Path(d, "r.json").read_text())
            self.assertEqual((rec["candidates"], rec["rows"]), (99, 198))
            self.assertNotIn("answer", Path(d, "c.jsonl").read_text().split("\n", 1)[0][:20])

    def test_g3_build_refuses_a_changed_input(self):
        with tempfile.TemporaryDirectory() as d:
            w = make_work(Path(d) / "w")
            args = ["g3-build", "--keep", str(w / "pair/keep.jsonl"), "--rows", str(w / "pair/rows_pair_final.jsonl"), "--withheld",
                    str(w / "pair/rows_withheld_final.ids.jsonl"), "--out", f"{d}/c.jsonl", "--record", f"{d}/r.json", "--temp", "0.8",
                    "--seed", "92", "--batch", "16"]
            self.assertEqual(self.h(*args).returncode, 6)            # pinned: the stub files are not the real ones
            self.assertEqual(self.h(*args, "--no-pin").returncode, 0)
            self.assertEqual(self.h(*args[:-6], "--temp", "1.0", "--seed", "92", "--batch", "16", "--no-pin").returncode, 6)


class Parity(unittest.TestCase):
    def setUp(self):
        import m8_parity
        self.P = m8_parity
        self.tmp = tempfile.TemporaryDirectory()
        self.d = Path(self.tmp.name)

    def tearDown(self):
        self.tmp.cleanup()

    def files(self, fused, adapter, n=16):
        ids = [f"p{i:02d}" for i in range(n)]
        jl(self.d / "ids.jsonl", [{"id": i} for i in ids])
        jl(self.d / "f.tok", [{"id": i, "tokens": fused.get(i, list(range(100)))} for i in ids if i not in fused or fused[i] is not None])
        jl(self.d / "a.tok", [{"id": i, "tokens": adapter.get(i, list(range(100)))} for i in ids])

    def compare(self):
        return self.P.main(["compare", "--fused", str(self.d / "f.tok"), "--adapter", str(self.d / "a.tok"), "--ids",
                            str(self.d / "ids.jsonl"), "--out", str(self.d / "res.json")])

    def test_first_div(self):
        f = self.P.first_div
        self.assertIsNone(f([1, 2, 3], [1, 2, 3]))
        self.assertEqual(f([1, 2, 3], [1, 9, 3]), 1)
        self.assertEqual(f([1, 2], [1, 2, 3]), 2)
        self.assertEqual(f([], [5]), 0)

    def test_the_token_50_edge(self):
        late = list(range(100))
        late[50] = -1
        early = list(range(100))
        early[49] = -1
        self.files({}, {"p03": late})
        self.assertEqual(self.compare(), 0)                  # 15 of 16, first divergence at index 50: pass
        self.files({}, {"p03": early})
        self.assertEqual(self.compare(), 3)                  # index 49: before token 50: fail
        res = json.loads((self.d / "res.json").read_text())
        self.assertEqual((res["identical"], res["earliest_divergence"], res["early_divergence_ids"]), (15, 49, ["p03"]))

    def test_two_late_divergences_fail_and_a_missing_id_is_incomplete(self):
        late = list(range(100))
        late[80] = -1
        self.files({}, {"p01": late, "p02": late})
        self.assertEqual(self.compare(), 3)                  # 14 of 16
        self.files({"p05": None}, {})
        self.assertEqual(self.compare(), 4)
        self.assertEqual(json.loads((self.d / "res.json").read_text())["missing"], ["p05"])

    def test_the_result_holds_no_text(self):
        self.files({}, {})
        self.assertEqual(self.compare(), 0)
        res = json.loads((self.d / "res.json").read_text())
        self.assertEqual(set(res["per_prompt"][0]), {"id", "identical", "first_divergence", "len_fused", "len_adapter"})

    def test_gen_wrapper_writes_the_token_ids_before_the_row(self):
        order = []

        class FakeGen:
            @staticmethod
            def run_batch(model, tok, token_lists, *a, **k):
                return ["t"] * len(token_lists), [[7, 8, 9] for _ in token_lists], None

            @staticmethod
            def append(out, row):
                order.append(("row", Path(str(out) + ".tokens.jsonl").exists()))
                with open(out, "a") as f:
                    f.write(json.dumps(row) + "\n")

            @staticmethod
            def main(argv):
                out = argv[argv.index("--out") + 1]
                _, tids, _ = FakeGen.run_batch(None, None, [[1]])
                FakeGen.append(out, {"id": "p00", "answer": "x"})
                return 0
        out = self.d / "o.jsonl"
        self.assertEqual(self.P.run_gen(["answer", "--out", str(out)], gen_module=FakeGen), 0)
        self.assertEqual(order, [("row", True)])
        self.assertEqual(json.loads((self.d / "o.jsonl.tokens.jsonl").read_text()), {"id": "p00", "tokens": [7, 8, 9]})

    def test_check_prompts_pins_the_real_16(self):
        real = ROOT / self.P.PROMPTS_REL
        if not real.exists():
            self.skipTest("probe 2's prompts are not here")
        r = subprocess.run([str(PY), str(PARITY), "check-prompts"], cwd=ROOT, capture_output=True, text=True, timeout=60)
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertIn("16 rows in file order", r.stdout)
        self.files({}, {})
        jl(self.d / "x.jsonl", [{"messages": msgs(i)} for i in range(16)])
        (self.d / "x.ids.jsonl").write_text((self.d / "ids.jsonl").read_text())
        r = subprocess.run([str(PY), str(PARITY), "check-prompts", "--input", str(self.d / "x.jsonl")], cwd=ROOT, capture_output=True,
                           text=True, timeout=60)
        self.assertEqual(r.returncode, 2)


@unittest.skipUnless(LAUNCHER.exists() and all(p.exists() for p in NEEDED), "the follow-on launcher is not here (git-ignored)")
class Launcher(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.d = Path(self.tmp.name)
        self.home = self.d / "home"
        self.home.mkdir()
        self.out = self.d / "out"
        self.out.mkdir()
        subprocess.run([str(PY), "scripts/m8_night2_lib.py", "stub-status", "init", "--file", str(self.out / "stub.json")], cwd=ROOT,
                       check=True, capture_output=True)

    def tearDown(self):
        self.tmp.cleanup()

    def launch(self, pid, w, now="21:00", extra=()):
        return subprocess.run([BASH, str(LAUNCHER), str(pid), "--dry", "--stub-status", str(self.out / "stub.json"), "--hb",
                               str(self.out / "HB.md"), "--work", str(w), "--stub-bin", str(w / "stub.py"), "--now", now, *extra],
                              cwd=ROOT, env=env(self.home, w), capture_output=True, text=True, timeout=120)

    def test_dry_passes_the_p12_ruling_to_the_chain(self):
        w = make_work(self.d / "w")
        r = subprocess.run([BASH, str(SCRIPT), "--night-start", "21:00", "--rehearse", "--work", str(w), "--stub-bin", str(w / "stub.py"),
                            "--plant-clock", "2026-12-02T21:30:00+01:00"], cwd=ROOT, env=env(self.home, w, STUB_PARITY_DIFF="adapter:3:10"),
                           capture_output=True, text=True, timeout=240)
        self.assertEqual(r.returncode, 3, r.stdout[-2000:] + r.stderr[-2000:])        # P-12 failed: p12.failed
        before = parity_state(w)
        rf, rs = ruling_file(self.d / "p12_ruling.md")
        p = subprocess.Popen(["true"])
        p.wait()
        r = self.launch(p.pid, w, extra=["--p12-ruling", str(rf), "--p12-ruling-sha256", rs])
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertIn("step 0: the chain's dry run passed", r.stdout)
        self.assertIn("[plan] next step: G3: ", r.stdout)
        self.assertIn(f"DRY: scripts/m8_night4b.sh --night-start 21:00 --start-at 21:00 --p12-ruling {rf} --p12-ruling-sha256 {rs}", r.stdout)
        self.assertEqual(parity_state(w), before)
        self.assertEqual(len(calls(w)), 4)
        # without the ruling the plan says the chain stops at G2; one option alone is refused (exit 2)
        r = self.launch(p.pid, w)
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertIn("the chain would stop at G2 (exit 3", r.stdout)
        r = self.launch(p.pid, w, extra=["--p12-ruling", str(rf)])
        self.assertEqual(r.returncode, 2, r.stdout + r.stderr)
        self.assertIn("go together", r.stderr)

    def test_dry_waits_for_night4_then_prints_the_plan(self):
        w = make_work(self.d / "w")
        stub = subprocess.Popen(["bash", "-c", "exec -a m8_night4_stub sleep 2"])
        t0 = time.monotonic()
        r = self.launch(stub.pid, w)
        stub.wait()
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertGreater(time.monotonic() - t0, 1.0)
        for k in ("step 1: waiting for night 4", "step 2: [start] night 4 finished", "step 3: night start 21:00",
                  "G2 (planned", "--batch 16 --temp 0.8 --seed 92", "DRY: scripts/m8_night4b.sh --night-start 21:00 --start-at 21:00"):
            self.assertIn(k, r.stdout)
        self.assertEqual(calls(w), [])
        self.assertTrue((self.out / "HB.md").exists())
        self.assertFalse((w / "night4b_steps.jsonl").exists())

    def test_dry_with_the_pid_gone_starts_at_once_and_22_before_0756(self):
        w = make_work(self.d / "w")
        p = subprocess.Popen(["true"])
        p.wait()
        r = self.launch(p.pid, w, now="03:10")
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertIn("is not running: night 4 has ended; no wait", r.stdout)
        self.assertIn("night start 22:00", r.stdout)

    def test_dry_refuses_without_night4s_outputs_and_a_foreign_pid(self):
        w = make_work(self.d / "w", night4=False)
        p = subprocess.Popen(["true"])
        p.wait()
        r = self.launch(p.pid, w)
        self.assertEqual(r.returncode, 4, r.stdout + r.stderr)
        self.assertIn("not started: night 4 did not finish", r.stdout)
        self.assertIn("not started: night 4 did not finish", (self.out / "HB.md").read_text())
        w2 = make_work(self.d / "w2")
        s = subprocess.Popen(["sleep", "5"])
        try:
            r = self.launch(s.pid, w2)
        finally:
            s.terminate()
            s.wait()
        self.assertEqual(r.returncode, 2, r.stdout + r.stderr)
        self.assertIn("not night 4's launcher or chain", r.stdout)

    def test_test_flags_need_dry(self):
        r = subprocess.run([BASH, str(LAUNCHER), "1", "--hb", "x"], cwd=ROOT, capture_output=True, text=True, timeout=30)
        self.assertEqual(r.returncode, 2)

    @unittest.skipUnless(NOTIFY.exists() and NOTICE.exists(), "the notifier is not here")
    def test_notify_dry_prints_the_send_line_and_builds_the_notice(self):
        w = make_work(self.d / "w")
        p = subprocess.Popen(["true"])
        p.wait()
        r = subprocess.run([BASH, str(NOTIFY), str(p.pid), "--dry", str(w)], cwd=ROOT, env=env(self.home, w), capture_output=True,
                           text=True, timeout=60)
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertIn("DRY: /Applications/Orca.app/Contents/Resources/bin/orca orchestration send", r.stdout)
        self.assertIn("--body-file " + str(w / "followon_notice.md"), r.stdout)
        body = (w / "followon_notice.md").read_text()
        self.assertIn("STOPPED without the marker", body)
        self.assertIn("F2 (the SFT final's 40 dev answers): not reached", body)


if __name__ == "__main__":
    unittest.main()
