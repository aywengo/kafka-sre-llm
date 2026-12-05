"""B223: scripts/m8_night5.sh (night 5, the fit plan's line H: H1 DPO and H2 its matched control) and scripts/m8_night5_lib.py,
rehearsed with a stub trainer and a stub server status; and the launcher (--dry) and end notice in work/m8/night5/ (git-ignored: those
tests are skipped where the files are not). No model, no GPU, no server request: HOME is a temporary folder and OMLX_* is unset. The
real scripts/run_guarded.py runs the stub, so the SIGTERM-to-the-guard paths (the 07:00 rule, a wrong trainable count) are the real
ones. Every rehearsal writes only under its own temporary folder. The start adapters are sparse files with the real adapter's header
(240 tensors, rank 16, 28,672,000 F32 elements), so the header checks are the real ones."""
import hashlib
import json
import math
import os
import shutil
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SCRIPT = ROOT / "scripts" / "m8_night5.sh"
LIBF = ROOT / "scripts" / "m8_night5_lib.py"
PY = ROOT / ".venv" / "bin" / "python"
BASH = "/bin/bash" if Path("/bin/bash").exists() else "bash"
NEEDED = (PY, SCRIPT, LIBF, ROOT / "scripts" / "run_guarded.py", ROOT / "scripts" / "m8_night3_lib.py",
          ROOT / "scripts" / "m8_night2_lib.py", ROOT / "scripts" / "m8_teacher.py", ROOT / "scripts" / "m8_pref_ckpt.py")
FORK_TRAIN = ROOT / "work" / "m8" / "mlx-lm-lora" / "mlx_lm_lora" / "train.py"
LAUNCHER = ROOT / "work" / "m8" / "night5" / "launch.sh"
NOTIFY = ROOT / "work" / "m8" / "night5" / "notify.sh"
sys.path.insert(0, str(ROOT / "scripts"))

# The adapter writer, shared by the fixtures and the stub trainer: the real LoRA adapter's header (q_proj and o_proj of 60 blocks,
# rank 16; every 6th block global with q out 16384, the others 8192; hidden 5376), F32, the data as a sparse hole.
ADAPTER_CODE = r'''
import json as _json, struct as _struct
def write_adapter(path, bad_rank=False, drop=0):
    names = []
    for i in range(60):
        q = 16384 if i % 6 == 5 else 8192
        for proj, din, dout in (("q_proj", 5376, q), ("o_proj", q, 5376)):
            r = 8 if (bad_rank and i == 0) else 16
            names.append((f"language_model.model.layers.{i}.self_attn.{proj}.lora_a", [din, r]))
            names.append((f"language_model.model.layers.{i}.self_attn.{proj}.lora_b", [r, dout]))
    names = names[: len(names) - drop]
    head, off = {}, 0
    for k, shape in names:
        size = 4 * shape[0] * shape[1]
        head[k] = {"dtype": "F32", "shape": shape, "data_offsets": [off, off + size]}
        off += size
    hb = _json.dumps(head).encode()
    with open(path, "wb") as f:
        f.write(_struct.pack("<Q", len(hb)) + hb)
        f.truncate(8 + len(hb) + off)
'''
_ns = {}
exec(ADAPTER_CODE, _ns)
write_adapter = _ns["write_adapter"]

# The stub trainer, called as `.venv/bin/python STUB -c YAML [--resume-checkpoint DIR]` (the fork's arguments): it reads the YAML
# like the fork (data folder, adapter_path, iters, accumulation, save_every, schedule, mode), prints the fork's lines (the trainable
# count, one report line per iteration in the mode's format, the saves), writes adapter_config.json, the numbered checkpoints that
# m8_pref_ckpt accepts, and the final checkpoint and adapter. Every call is recorded in STUB_CALLS.
STUB = ADAPTER_CODE + r'''
import json, math, os, struct, sys, time
from pathlib import Path
import yaml
args = sys.argv[1:]
with open(os.environ["STUB_CALLS"], "a") as f:
    f.write(json.dumps(args) + "\n")
cfg = yaml.safe_load(open(args[args.index("-c") + 1]))
resume = args[args.index("--resume-checkpoint") + 1] if "--resume-checkpoint" in args else None
if resume and cfg.get("resume_adapter_file"):
    print("ValueError: resume_adapter_file and resume_checkpoint together", flush=True)
    sys.exit(1)
ap = Path(cfg["adapter_path"])
ap.mkdir(parents=True, exist_ok=True)
(ap / "adapter_config.json").write_text(json.dumps({"fine_tune_type": cfg["train_type"], "num_layers": cfg["num_layers"],
                                                    "lora_parameters": cfg["lora_parameters"]}))
print("Loading pretrained model", flush=True)
print(f"Trainable parameters: 0.093% ({os.environ.get('STUB_TRAINABLE', '28.672')}M/30697.345M)", flush=True)
rows = [json.loads(l) for l in (Path(cfg["data"]) / "train.jsonl").read_text().splitlines()]
n, accum, dpo = cfg["iters"], cfg["gradient_accumulation_steps"], cfg["train_mode"] == "dpo"
start, tokens = 0, 0
if resume:
    st = json.loads((Path(resume) / "state.json").read_text())
    start, tokens = st["iteration"], st["trained_tokens"]
s = cfg["lr_schedule"]
peak, cos, end = s["arguments"]
w, w0 = s["warmup"], s["warmup_init"]
def lr(step):
    if step < w + 1:
        return min(step, w) * ((peak - w0) / w) + w0
    k = min(step - (w + 1), cos)
    return end + 0.5 * (1.0 + math.cos(math.pi / cos * k)) * (peak - end)
def whole(p):
    p.write_bytes(struct.pack("<Q", 2) + b"{}")
def save(it, final=False):
    write_adapter(ap / "adapters.safetensors")
    d = ap / ("final_training_checkpoint" if final else f"{it:07d}_training_checkpoint")
    if not final:
        write_adapter(ap / f"{it:07d}_adapters.safetensors")
    d.mkdir(parents=True, exist_ok=True)
    for f in ("model.safetensors", "optimizer.safetensors", "rank_00000.safetensors"):
        whole(d / f)
    (d / "rank_00000.json").write_text("{}")
    (d / "state.json").write_text(json.dumps({"version": 1, "world_size": 1, "iteration": it, "optimizer_step": it // accum,
                                              "trained_tokens": tokens, "sampler": {}}))
    print(f"\nSaved {'final weights' if final else f'Iter {it}: weights'} to {ap / 'adapters.safetensors'}, {d}.", flush=True)
fail = os.environ.get("STUB_FAIL_ONCE", "")
flag = Path(os.environ["STUB_CALLS"] + ".failed_" + ap.name)
for it in range(start + 1, n + 1):
    time.sleep(float(os.environ.get("STUB_ITEM_SECS", "0")))
    if fail == ap.name and it == 20 and not flag.exists():
        flag.write_text("1")
        print("RuntimeError: stub failure", flush=True)
        sys.exit(1)
    r = rows[(it - 1) % len(rows)]
    tokens += (len(r["chosen_ids"]) - r["prompt_length"]) + ((len(r["rejected_ids"]) - r["prompt_length"]) if dpo else 0)
    cur = lr(max(it // accum - 1, 0))
    loss = "nan" if str(it) == os.environ.get("STUB_NAN") else f"{0.693 - 0.001 * it:.3f}"
    if dpo:
        print(f"\nIter {it}: loss {loss}, chosen_r 0.010, rejected_r -0.010, acc 0.500, margin 0.020, lr {cur:.3e}, it/s 0.008, "
              f"tok/s 100.000, peak_mem 172.100GB", flush=True)
    else:
        print(f"\nIter {it}: loss {loss}, lr {cur:.3e}, it/s 0.020, tok/s 100.000, trained_tok {tokens}, peak_mem 96.900GB", flush=True)
    if it % cfg["save_every"] == 0:
        save(it)
save(n, final=True)
'''


def sha(p):
    return hashlib.sha256(Path(p).read_bytes()).hexdigest()


def jl(path, rows):
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    Path(path).write_text("".join(json.dumps(r) + "\n" for r in rows))


def pair_rows(n):
    """kaf5_prerendered_v1 rows (m8_pref_render's fields), a shared 3-id prompt, distinct sides."""
    out = []
    for i in range(n):
        p = f"<prompt {i}>"
        out.append({"format": "kaf5_prerendered_v1", "id": f"c{i:03d}", "prompt_text": p, "chosen_text": p + " good",
                    "rejected_text": p + " bad", "prompt_length": 3, "chosen_ids": [1, 2, 3, 100 + i, 7, 8],
                    "rejected_ids": [1, 2, 3, 200 + i, 9], "chosen_answer_tokens": 3, "rejected_answer_tokens": 2})
    return out


def write_h18(w, n=32, rows=None, manifest_n=None):
    """B222's assemble folder: dpo/train.jsonl, control/train.jsonl (the same bytes), control/sft_rows.jsonl, MANIFEST.json."""
    d = Path(w) / "h18"
    rows = pair_rows(n) if rows is None else rows
    jl(d / "dpo" / "train.jsonl", rows)
    (d / "control").mkdir(parents=True, exist_ok=True)
    shutil.copyfile(d / "dpo" / "train.jsonl", d / "control" / "train.jsonl")
    jl(d / "control" / "sft_rows.jsonl", [{"id": r["id"], "messages": [{"role": "user", "content": "q"},
                                                                       {"role": "assistant", "content": "a"}], "d1": {"keep": True}}
                                          for r in rows])
    s = sha(d / "dpo" / "train.jsonl")
    m = manifest_n if manifest_n is not None else len(rows)
    man = {"counts": {"dpo_pairs": m, "iters": m, "trimmed": 0, "remainder_left_to_trainer": m % 8},
           "outputs_sha256": {"dpo/train.jsonl": s, "control/train.jsonl": s, "control/sft_rows.jsonl": sha(d / "control/sft_rows.jsonl")},
           "dpo": {"file": "dpo/train.jsonl", "rows": m}, "pair_ids": [r["id"] for r in rows]}
    (d / "MANIFEST.json").write_text(json.dumps(man, indent=1))
    return d, s


def make_work(d, n=32, fused=True, parity=True):
    """A rehearsal folder: LoRA's final adapter and train.done, the base, G1's fused checkpoint and its record, P-12's pass, B222's
    assemble folder, the stub trainer."""
    import m8_night5_lib as L
    w = Path(d)
    rd = w / "sft" / "runs" / "lora"
    (rd / "adapter").mkdir(parents=True)
    write_adapter(rd / "adapter" / "adapters.safetensors")
    (rd / "adapter" / "adapter_config.json").write_text(json.dumps(
        {"fine_tune_type": "lora", "num_layers": -1, "lora_parameters": {"rank": 16, "scale": 2.0, "dropout": 0.0,
                                                                         "keys": ["self_attn.q_proj", "self_attn.o_proj"]}}))
    (rd / "train.done").write_text(json.dumps({"steps": 27, "config_sha": L.LORA_CONFIG_SHA,
                                               "weights_sha256": sha(rd / "adapter" / "adapters.safetensors")}))
    (w / "base").mkdir()
    (w / "base_download.done").write_text(f"repo: stub\nrevision: abc123\nsnapshot: {w / 'base'}\n")
    if fused:
        fd = w / "fused" / "sft_lora"
        fd.mkdir(parents=True)
        (fd / "config.json").write_text("{}")
        (fd / "model.safetensors").write_bytes(b"w" * 64)
        th, nf = L.tree_hash(fd)
        (w / "fused" / "sft_lora.done").write_text(json.dumps(
            {"tree_hash": th, "files": nf, "adapter_sha256": sha(rd / "adapter" / "adapters.safetensors"),
             "adapter_config_sha256": sha(rd / "adapter" / "adapter_config.json"), "train_done_sha256": sha(rd / "train.done"),
             "base_revision": "abc123"}))
    if parity:
        (w / "parity").mkdir()
        (w / "parity" / "p12.done").write_text(json.dumps({"pass": True, "identical": 16}))
    write_h18(w, n)
    (w / "stub.py").write_text(STUB)
    return w


def inputs(w, dsha=None, csha=None, msha=None, control=None):
    d = w / "h18"
    s = sha(d / "dpo" / "train.jsonl")
    a = ["--dpo", str(d / "dpo" / "train.jsonl"), "--dpo-sha256", dsha or s, "--control", str(control or d / "control" / "train.jsonl"),
         "--control-sha256", csha or s, "--manifest", str(d / "MANIFEST.json")]
    return a + (["--manifest-sha256", msha] if msha else [])


RULING_LINE = "P-12 RULING: proceed for G3 and DPO; exports wait"     # B225


def ruling_file(path, text=None):
    """A conductor's ruling file (B225) -> (path, sha256)."""
    Path(path).write_text(text if text is not None else f"# P-12 ruling (test)\n\n{RULING_LINE}\n")
    return Path(path), sha(path)


def failed_parity(w):
    """The real tree after night 4b's G2: p12.failed, no p12.done."""
    (Path(w) / "parity").mkdir(exist_ok=True)
    (Path(w) / "parity" / "p12.failed").write_text(json.dumps({"pass": False, "identical": 0, "n": 16}))
    return {p.name: sha(p) for p in sorted((Path(w) / "parity").iterdir())}


def env(home, w, **extra):
    e = {k: v for k, v in os.environ.items() if not k.startswith("OMLX") and k != "JUDGE_API_KEY"}
    e.update({"HOME": str(home), "STUB_CALLS": str(w / "calls.jsonl")})
    e.update({k: str(v) for k, v in extra.items()})
    return e


def calls(w):
    p = w / "calls.jsonl"
    return [json.loads(l) for l in p.read_text().splitlines()] if p.exists() else []


@unittest.skipUnless(PY.exists(), "no venv")
class Derived(unittest.TestCase):
    """The values every YAML takes from n, and the YAML text."""

    @classmethod
    def setUpClass(cls):
        import m8_night5_lib as L
        cls.L = L

    def test_n32_and_n72(self):
        L = self.L
        want = {32: (4, [2.0e-5, 3, 2.0e-6], [16, 32], [1.0e-5, 2.0e-5, 2.0e-5, 1.55e-5]),
                72: (9, [2.0e-5, 8, 2.0e-6], [16, 32, 48, 64], None)}
        for n, (steps, args, saves, lrs) in want.items():
            with self.subTest(n=n):
                d = L.derive(n)
                self.assertEqual((d["iters"], d["epochs"], d["optimizer_steps"]), (n, 1, steps))
                self.assertEqual(d["lr_schedule"], {"name": "cosine_decay", "arguments": args, "warmup": 1, "warmup_init": 1.0e-5})
                self.assertEqual((d["learning_rate"], d["save_every"], d["steps_per_report"], d["saves_at"]), (2.0e-5, 16, 1, saves))
                self.assertEqual(d["save_every"] % d["steps_per_report"], 0)          # P-55's constraint
                plr = L.planned_lr(d)
                self.assertEqual(len(plr), steps)
                if lrs:
                    for a, b in zip(plr, lrs):
                        self.assertAlmostEqual(a, b, places=12)
                self.assertAlmostEqual(plr[-1], 2.0e-6 + 0.5 * (1 + math.cos(math.pi * (steps - 3) / (steps - 1))) * 1.8e-5, places=12)
                lay = L.Layout("/tmp/w")
                for resume in (False, True):
                    dv, cv = (L.yaml_values(s, d, lay, "/b", resume) for s in ("H1", "H2"))
                    for v in (dv, cv):
                        self.assertEqual((v["iters"], v["epochs"], v["batch_size"], v["gradient_accumulation_steps"]), (n, 1, 1, 8))
                        self.assertEqual((v["max_seq_length"], v["grad_checkpoint"], v["seed"], v["save_training_state"]),
                                         (8192, True, 0, True))
                        self.assertEqual((v["optimizer"], v["optimizer_config"]),
                                         ("adam", {"adam": {"betas": [0.9, 0.999], "eps": 1.0e-8, "bias_correction": False}}))
                        self.assertEqual(v["lora_parameters"], {"rank": 16, "scale": 2.0, "dropout": 0.0,
                                                                "keys": ["self_attn.q_proj", "self_attn.o_proj"]})
                        self.assertEqual((v["num_layers"], v["fuse"], v["sample_without_replacement"]), (-1, False, True))
                        self.assertEqual("resume_adapter_file" in v, not resume)
                    self.assertEqual((dv["train_mode"], dv["dpo_cpo_loss_type"], dv["beta"]), ("dpo", "sigmoid", 0.1))
                    self.assertEqual(dv["reference_model_path"], "/tmp/w/fused/sft_lora")
                    self.assertEqual((cv["train_mode"], cv["sft_loss_type"], cv["mask_prompt"]), ("sft", "nll", True))
                    self.assertFalse({"reference_model_path", "beta", "dpo_cpo_loss_type"} & set(cv))
                    shared = (set(dv) & set(cv)) - {"train_mode", "data", "adapter_path"}
                    self.assertEqual({k: dv[k] for k in shared}, {k: cv[k] for k in shared})     # the matched control
                    import yaml
                    for s, v in (("H1", dv), ("H2", cv)):
                        self.assertEqual(yaml.safe_load(L.yaml_text(s, d, lay, "/b", {"dpo_sha256": "0" * 64}, resume)), v)

    def test_n_refused(self):
        for n in (33, 39, 8, 0, -8):
            with self.subTest(n=n):
                with self.assertRaises(self.L.Refused):
                    self.L.derive(n)

    @unittest.skipUnless(FORK_TRAIN.exists(), "the fork is not here")
    def test_fork_keys(self):
        L = self.L
        d = L.derive(32)
        lay = L.Layout(None)
        for s in L.STEPS:
            self.assertGreater(L.check_fork_keys(L.yaml_values(s, d, lay, "/b"), lay.fork), 30)
        v = L.yaml_values("H1", d, lay, "/b")
        v["gradient_accumulation"] = 8                                   # a misspelt key: the fork would ignore it
        with self.assertRaises(L.Refused):
            L.check_fork_keys(v, lay.fork)

    def test_clock_gate(self):
        import datetime as dt
        L = self.L
        tz = L.MT.TZ
        cases = [("06:30", 99999, True), ("07:10", 3600, True), ("07:10", 4 * 3600, False), ("22:00", 99999, True), ("09:59", 30, True),
                 ("09:59", 120, False)]
        for hm, e, ok in cases:
            h, m = map(int, hm.split(":"))
            now = dt.datetime(2026, 12, 3, h, m, tzinfo=tz)
            self.assertEqual(L.clock_gate(now, "21:00", e)[0], ok, (hm, e))

    def test_preflight_rows(self):
        class Tok:
            def encode(self, t, add_special_tokens=False):
                return [ord(c) for c in t]
        rows = []
        for i, ans in enumerate(("xy", "z")):
            p = f"P{i}:"
            rows.append({"id": f"r{i}", "prompt_text": p, "chosen_text": p + ans, "rejected_text": p + "q",
                         "prompt_length": len(p), "chosen_ids": [ord(c) for c in p + ans], "rejected_ids": [ord(c) for c in p + "q"]})
        self.assertEqual(self.L.preflight_rows(Tok(), rows), [])
        rows[1]["chosen_ids"] = rows[1]["chosen_ids"] + [1]
        rows[0]["prompt_length"] = 2
        bad = self.L.preflight_rows(Tok(), rows)
        self.assertEqual(len(bad), 2)
        self.assertIn("r0: prompt_text has 3 ids", bad[0])


VENV_PY = ROOT / "work" / "m8" / "venv" / "bin" / "python"
BASE_DONE = ROOT / "work" / "m8" / "setup" / "base_download.done"


def base_snapshot():
    if not BASE_DONE.exists():
        return None
    for line in BASE_DONE.read_text().splitlines():
        if line.startswith("snapshot:"):
            p = Path(os.path.expanduser(line.split(":", 1)[1].strip()))
            return p if (p / "tokenizer.json").exists() or (p / "tokenizer_config.json").exists() else None
    return None


ENCODE = r'''
import json, sys
from transformers import AutoTokenizer
tok = AutoTokenizer.from_pretrained(sys.argv[1], local_files_only=True)
rows = []
for i in range(3):
    p = f"Question {i}: which Kafka setting bounds the replica lag?\n"
    c, j = p + "replica.lag.time.max.ms, read from the docs.", p + "an invented setting."
    e = lambda t: list(tok.encode(t, add_special_tokens=False))
    rows.append({"format": "kaf5_prerendered_v1", "id": f"t{i}", "prompt_text": p, "chosen_text": c, "rejected_text": j,
                 "prompt_length": len(e(p)), "chosen_ids": e(c), "rejected_ids": e(j)})
print(json.dumps(rows))
'''


@unittest.skipUnless(VENV_PY.exists() and base_snapshot() is not None, "needs work/m8/venv and the base tokenizer files")
class Preflight(unittest.TestCase):
    """The real run's preflight: the fork's row check with the base tokenizer, under the trainer's venv (work/m8/venv has no httpx, so
    the lib's other subcommands refuse there and `preflight` still runs). Tokenizer files only; no model."""

    def test_preflight_in_the_trainer_venv(self):
        with tempfile.TemporaryDirectory() as d:
            w = Path(d)
            r = subprocess.run([str(VENV_PY), "-I", "-c", ENCODE, str(base_snapshot())], capture_output=True, text=True, timeout=300)
            self.assertEqual(r.returncode, 0, r.stderr[-2000:])
            rows = json.loads(r.stdout)
            f = w / "night5" / "data" / "dpo" / "train.jsonl"
            jl(f, rows)
            cmd = [str(VENV_PY), str(LIBF), "preflight", "--step", "H1", "--tokenizer", str(base_snapshot()), "--work", str(w)]
            r = subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True, timeout=300)
            self.assertEqual(r.returncode, 0, r.stdout + r.stderr[-2000:])
            self.assertIn("3 rows", r.stdout)
            rows[1]["chosen_ids"] = rows[1]["chosen_ids"][:-1] + [rows[1]["chosen_ids"][-1] + 1]
            jl(f, rows)
            r = subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True, timeout=300)
            self.assertEqual(r.returncode, 6, r.stdout + r.stderr[-2000:])
            self.assertIn("t1: chosen_ids are not the tokenizer's ids of chosen_text", r.stderr)
            # the other subcommands need m8_teacher's imports: refused where they are missing (work/m8/venv has no httpx today)
            has = subprocess.run([str(VENV_PY), "-I", "-c", "import httpx"], capture_output=True, timeout=60).returncode == 0
            r = subprocess.run([str(VENV_PY), str(LIBF), "guard-args", "--step", "H1", "--log", "x", "--heartbeat", "y"], cwd=ROOT,
                               capture_output=True, text=True, timeout=60)
            self.assertEqual(r.returncode, 0 if has else 6, r.stdout + r.stderr)


@unittest.skipUnless(all(p.exists() for p in NEEDED), "the chain's inputs are not here")
class Chain(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.home = Path(self.tmp.name) / "home"
        self.home.mkdir()

    def tearDown(self):
        self.tmp.cleanup()

    def work(self, **kw):
        return make_work(Path(tempfile.mkdtemp(dir=self.tmp.name)) / "w", **kw)

    def run_chain(self, w, *extra, inp=None, clock="2026-12-03T21:30:00+01:00", night_start="21:00", timeout=240, **envx):
        cmd = [BASH, str(SCRIPT), *(inp or inputs(w)), "--night-start", night_start, "--rehearse", "--work", str(w), "--stub-bin",
               str(w / "stub.py"), "--plant-clock", clock, *extra]
        return subprocess.run(cmd, cwd=ROOT, env=env(self.home, w, **envx), capture_output=True, text=True, timeout=timeout)

    def mode(self, w, flag, inp=None):
        return subprocess.run([BASH, str(SCRIPT), *(inp or inputs(w)), flag, "--night-start", "21:00", "--rehearse", "--work", str(w),
                               "--stub-bin", str(w / "stub.py")], cwd=ROOT, env=env(self.home, w), capture_output=True, text=True,
                              timeout=120)

    def steps(self, w):
        p = w / "night5" / "steps.jsonl"
        return [json.loads(l) for l in p.read_text().splitlines()] if p.exists() else []

    def test_full_rehearsal_runs_both_arms_and_records_them(self):
        w = self.work()
        r = self.run_chain(w)
        self.assertEqual(r.returncode, 0, r.stdout[-3000:] + r.stderr[-2000:])
        self.assertTrue((w / "night5.done").exists())
        c = calls(w)
        self.assertEqual(c, [["-c", str(w / "night5" / "h1_dpo.yaml")], ["-c", str(w / "night5" / "h2_ctl.yaml")]])
        import yaml
        y1, y2 = (yaml.safe_load((w / "night5" / f).read_text()) for f in ("h1_dpo.yaml", "h2_ctl.yaml"))
        self.assertEqual((y1["iters"], y1["lr_schedule"]["arguments"], y1["data"]), (32, [2.0e-5, 3, 2.0e-6], str(w / "night5/data/dpo")))
        self.assertEqual(y1["resume_adapter_file"], str(w / "sft/runs/lora/adapter/adapters.safetensors"))
        self.assertEqual(y1["reference_model_path"], str(w / "fused/sft_lora"))
        self.assertEqual(y1["model"], str(w / "base"))
        self.assertEqual((y2["train_mode"], y2["data"]), ("sft", str(w / "night5/data/ctl")))
        self.assertEqual(sha(w / "night5/data/dpo/train.jsonl"), sha(w / "h18/dpo/train.jsonl"))
        log = (w / "logs" / "m8_night5.log").read_text()
        for f in ("h1_dpo.yaml", "h1_dpo_resume.yaml", "h2_ctl.yaml", "h2_ctl_resume.yaml"):
            self.assertIn(f"{f} sha256 {sha(w / 'night5' / f)}", log)
        rows = pair_rows(32)
        dpo_tok = sum(len(x["chosen_ids"]) + len(x["rejected_ids"]) - 6 for x in rows)
        ctl_tok = sum(len(x["chosen_ids"]) - 3 for x in rows)
        h1, h2 = (json.loads((w / "night5" / f).read_text()) for f in ("h1.done", "h2.done"))
        self.assertEqual((h1["n"], h1["optimizer_steps"], h1["tokens"]["trained_tokens"], h1["tokens"]["answer_tokens"]), (32, 4, dpo_tok, dpo_tok))
        self.assertEqual((h2["n"], h2["tokens"]["trained_tokens"], h2["tokens"]["answer_tokens"]), (32, ctl_tok, ctl_tok))
        self.assertEqual((h1["peak_mem_gb"], h2["peak_mem_gb"], h1["sessions"], h2["sessions"]), (172.1, 96.9, 1, 1))
        self.assertGreater(h1["wall_s"], 0)
        for a, b in zip(h1["lr_by_optimizer_step"], h1["planned_lr"]):
            self.assertAlmostEqual(a, b, delta=1e-8)
        self.assertEqual(h1["first_report"]["loss"], 0.692)
        st = {s["step"]: s for s in self.steps(w)}
        self.assertEqual({k: v["state"] for k, v in st.items()}, {"H1": "done", "H2": "done"})
        ledger = (w / "STUDIO_HOURS.md").read_text()
        self.assertIn("night 5 H1 DPO", ledger)
        self.assertIn("night 5 H2 the matched control", ledger)
        self.assertEqual(ledger.count("(B223, rc 0)"), 2)
        self.assertEqual(json.loads((w / "status.json").read_text())["state"], "DONE")
        hb = (w / "HEARTBEAT.md").read_text()
        self.assertIn("m8_night5: started", hb)
        self.assertIn("m8_night5: done", hb)
        self.assertFalse((w / "night5" / "night5.lock").exists())
        mk = json.loads((w / "night5.done").read_text())
        self.assertEqual((mk["n"], sorted(mk["steps"])), (32, ["H1", "H2"]))
        # a rerun: both done files exist, so both steps are skipped and nothing runs
        (w / "night5.done").unlink()
        r = self.run_chain(w)
        self.assertEqual(r.returncode, 0, r.stdout[-2000:] + r.stderr[-2000:])
        self.assertEqual(len(calls(w)), 2)
        log = (w / "logs" / "m8_night5.log").read_text()
        self.assertIn("H1: h1.done exists: skipped", log)
        self.assertIn("H2: h2.done exists: skipped", log)
        # the dry run after both steps (the launcher's step 0 on a re-arm): rc 0, nothing refused
        r = self.mode(w, "--dry-run")
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertIn("equals the first start's", r.stdout)
        # the end notice from the rehearsal's records
        n = subprocess.run([str(PY), str(LIBF), "notice", "--root", str(w)], cwd=ROOT, env=env(self.home, w), capture_output=True,
                           text=True, timeout=60)
        self.assertEqual(n.returncode, 0, n.stderr)
        for k in ("exit 0, marker night5.done written", "n 32 pairs (4 optimiser steps)", "H1 (DPO): skipped", "peak 172.1 GB",
                  "of the 64 h cap", "first loss 0.692"):
            self.assertIn(k, n.stdout)

    def test_each_step_is_skipped_when_its_done_file_exists(self):
        w = self.work()
        self.assertEqual(self.run_chain(w).returncode, 0)
        (w / "night5.done").unlink()
        (w / "night5" / "h2.done").unlink()
        shutil.rmtree(w / "night5" / "runs" / "ctl")
        r = self.run_chain(w)
        self.assertEqual(r.returncode, 0, r.stdout[-2000:] + r.stderr[-2000:])
        c = calls(w)
        self.assertEqual(len(c), 3)                                      # H1 skipped, H2 run again
        self.assertEqual(c[2], ["-c", str(w / "night5" / "h2_ctl.yaml")])
        # a done file that does not match the record is not a skip: exit 3
        (w / "night5.done").unlink()
        d = json.loads((w / "night5" / "h1.done").read_text())
        d["n"] = 24
        (w / "night5" / "h1.done").write_text(json.dumps(d))
        r = self.run_chain(w)
        self.assertEqual(r.returncode, 3, r.stdout[-2000:] + r.stderr[-2000:])
        self.assertEqual(len(calls(w)), 3)

    def test_refusals_before_any_load(self):
        cases = {
            "dpo pin": (lambda w: None, {"dsha": "0" * 64}, 6, "is not the sha256 the assembly manifest records"),
            "control pin": (lambda w: None, {"csha": "1" * 64}, 6, "is not the sha256 the assembly manifest records"),
            "manifest pin": (lambda w: None, {"msha": "2" * 64}, 6, "the assembly manifest has sha256"),
            "dpo file changed": (lambda w: (w / "h18/dpo/train.jsonl").write_text((w / "h18/dpo/train.jsonl").read_text()[:-1] + " \n"),
                                 {"dsha": "ORIG", "csha": "ORIG"}, 6, "the pin and the manifest's dpo/train.jsonl are"),
            "control = sft_rows": (lambda w: None, {"control": "sft_rows"}, 6, "is not the sha256 the assembly manifest records"),
            "manifest n differs": (lambda w: write_h18(w, 32, manifest_n=40), {}, 6, "counts.dpo_pairs is 40"),
            "n 33": (lambda w: write_h18(w, 33), {}, 6, "not a multiple of 8"),
            "n 39 (B222's remainder)": (lambda w: write_h18(w, 39), {}, 6, "not a multiple of 8"),
            "n 8": (lambda w: write_h18(w, 8), {}, 6, "P-52's schedule needs at least 2"),
            "bad row": (lambda w: write_h18(w, rows=[dict(r, rejected_ids=r["chosen_ids"], rejected_text=r["chosen_text"])
                                                     for r in pair_rows(16)]), {}, 6, "the same"),
            "missing reference": (lambda w: shutil.rmtree(w / "fused/sft_lora"), {}, 4, "not started"),
            "missing reference record": (lambda w: (w / "fused/sft_lora.done").unlink(), {}, 4, "sft_lora.done"),
            "reference changed": (lambda w: (w / "fused/sft_lora/config.json").write_text('{"x": 1}'), {}, 6,
                                  "the fused folder's tree hash"),
            "parity failed": (lambda w: (w / "parity/p12.failed").write_text("{}"), {}, 6, "merge parity"),
            "parity missing": (lambda w: (w / "parity/p12.done").unlink(), {}, 4, "p12.done"),
            "start adapter steps": (lambda w: (w / "sft/runs/lora/train.done").write_text(json.dumps(
                dict(json.loads((w / "sft/runs/lora/train.done").read_text()), steps=13))), {}, 6, "not 27"),
            "start adapter shape": (lambda w: write_adapter(w / "sft/runs/lora/adapter/adapters.safetensors", bad_rank=True), {}, 6,
                                    "weights_sha256"),
            "yaml exists and differs": (lambda w: ((w / "night5").mkdir(), (w / "night5/h1_dpo.yaml").write_text("x: 1\n")), {}, 6,
                                        "differs from the YAML generated now"),
        }
        for name, (f, kw, code, text) in cases.items():
            with self.subTest(name):
                w = self.work()
                orig = sha(w / "h18/dpo/train.jsonl")
                f(w)
                kw = {k: (orig if v == "ORIG" else v) for k, v in kw.items()}
                if kw.get("control") == "sft_rows":
                    kw["control"] = w / "h18/control/sft_rows.jsonl"
                    kw["csha"] = sha(kw["control"])
                r = self.run_chain(w, inp=inputs(w, **kw))
                self.assertEqual(r.returncode, code, r.stdout[-2000:] + r.stderr[-2000:])
                self.assertIn(text, r.stdout + r.stderr + (w / "logs/m8_night5.log").read_text())
                self.assertEqual(calls(w), [])
                self.assertFalse((w / "night5" / "runs").exists())
                c = self.mode(w, "--check-start", inp=inputs(w, **kw))
                self.assertEqual(c.returncode, code, c.stdout + c.stderr)
        w = self.work()
        self.assertEqual(self.mode(w, "--check-start").returncode, 0)

    def test_p12_ruling_accepts_the_fused_reference(self):
        w = self.work(parity=False)
        before = failed_parity(w)
        rf, rs = ruling_file(w.parent / "p12_ruling.md")
        rul = inputs(w) + ["--p12-ruling", str(rf), "--p12-ruling-sha256", rs]
        # the start check and the dry run pass under the ruling, without p12.done
        c = self.mode(w, "--check-start", inp=rul)
        self.assertEqual(c.returncode, 0, c.stdout + c.stderr)
        self.assertIn(f"[prep] P-12: FAILED (p12.failed sha256 {before['p12.failed']}, kept; no p12.done); the fused reference is "
                      f"accepted under the conductor's ruling {rf} sha256 {rs}", c.stdout)
        d = self.mode(w, "--dry-run", inp=rul)
        self.assertEqual(d.returncode, 0, d.stdout + d.stderr)
        self.assertIn("[prep] P-12: FAILED", d.stdout)
        self.assertFalse((w / "night5").exists())
        # the chain runs both arms on the fused reference
        r = self.run_chain(w, inp=rul)
        self.assertEqual(r.returncode, 0, r.stdout[-3000:] + r.stderr[-2000:])
        self.assertEqual(calls(w), [["-c", str(w / "night5" / "h1_dpo.yaml")], ["-c", str(w / "night5" / "h2_ctl.yaml")]])
        import yaml
        self.assertEqual(yaml.safe_load((w / "night5/h1_dpo.yaml").read_text())["reference_model_path"], str(w / "fused/sft_lora"))
        self.assertEqual({p.name: sha(p) for p in sorted((w / "parity").iterdir())}, before)      # no p12.done; p12.failed kept
        e = json.loads((w / "night5/record.json").read_text())["earlier"]
        self.assertEqual((e["p12"], e["p12_ruling"], e["p12_ruling_sha256"], e["p12_failed_sha256"]),
                         ("failed, overridden by ruling", str(rf), rs, before["p12.failed"]))
        note = f"P-12 failed; the fused reference accepted under ruling {rs} ({rf})"
        st = {s["step"]: s for s in self.steps(w)}
        self.assertEqual({k: (v["state"], v["note"]) for k, v in st.items()}, {"H1": ("done", note), "H2": ("done", note)})
        log = (w / "logs/m8_night5.log").read_text()
        self.assertIn(f"accepted under the conductor's ruling {rf} (sha256 {rs})", log)
        hb = (w / "HEARTBEAT.md").read_text()
        self.assertIn(f"DPO's reference (the fused checkpoint) is accepted under the conductor's ruling {rf} (sha256 {rs})", hb)
        self.assertIn(f"P-12 failed; DPO ran under ruling {rs}; the exports wait for the Owner", hb)
        mk = json.loads((w / "night5.done").read_text())
        self.assertEqual((mk["p12"], mk["p12_ruling"]), (f"P-12 failed; DPO ran under ruling {rs}", {"path": str(rf), "sha256": rs}))
        self.assertIn(rs, json.loads((w / "status.json").read_text())["note"])
        n = subprocess.run([str(PY), str(LIBF), "notice", "--root", str(w)], cwd=ROOT, env=env(self.home, w), capture_output=True,
                           text=True, timeout=60)
        self.assertEqual(n.returncode, 0, n.stderr)
        self.assertIn(f"P-12 failed; the fused reference was accepted under ruling {rs}; the exports wait for the Owner", n.stdout)

    def test_p12_ruling_refused_as_before(self):
        w = self.work(parity=False)
        before = failed_parity(w)
        good, gs = ruling_file(w.parent / "ok.md")
        noline, ns = ruling_file(w.parent / "noline.md", f"# a draft\n- {RULING_LINE}.\n")
        cases = {
            "no option": [],
            "wrong sha256": ["--p12-ruling", str(good), "--p12-ruling-sha256", "0" * 64],
            "missing ruling line": ["--p12-ruling", str(noline), "--p12-ruling-sha256", ns],
        }
        for name, extra in cases.items():
            with self.subTest(name):
                inp = inputs(w) + extra
                c = self.mode(w, "--check-start", inp=inp)
                self.assertEqual(c.returncode, 6, c.stdout + c.stderr)
                self.assertIn("P-12's merge parity of the fused checkpoint FAILED", c.stderr)
                self.assertEqual("the P-12 ruling given is not accepted" in c.stderr, bool(extra))
                d = self.mode(w, "--dry-run", inp=inp)
                self.assertEqual(d.returncode, 6, d.stdout + d.stderr)
                r = self.run_chain(w, inp=inp)
                self.assertEqual(r.returncode, 6, r.stdout[-2000:] + r.stderr[-2000:])
                self.assertIn("merge parity", r.stdout + r.stderr)
                self.assertEqual(calls(w), [])
                self.assertFalse((w / "night5" / "runs").exists())
                self.assertFalse((w / "night5" / "record.json").exists())
        for extra in (["--p12-ruling", str(good)], ["--p12-ruling-sha256", gs]):       # one option alone: refused (exit 6)
            c = self.mode(w, "--check-start", inp=inputs(w) + extra)
            self.assertEqual(c.returncode, 6, c.stdout + c.stderr)
            self.assertIn("go together", c.stderr)
        self.assertEqual({p.name: sha(p) for p in sorted((w / "parity").iterdir())}, before)
        # with P-12 passed, a ruling given is not used and changes nothing in the record
        w2 = self.work()
        c = self.mode(w2, "--check-start", inp=inputs(w2) + ["--p12-ruling", str(good), "--p12-ruling-sha256", gs])
        self.assertEqual(c.returncode, 0, c.stdout + c.stderr)
        self.assertIn("[prep] P-12: passed (p12.done); the P-12 ruling given is not used", c.stdout)

    def test_the_wrong_adapter_size_is_refused_with_matching_records(self):
        w = self.work()
        ad = w / "sft/runs/lora/adapter/adapters.safetensors"
        write_adapter(ad, drop=4)
        td = json.loads((w / "sft/runs/lora/train.done").read_text())
        td["weights_sha256"] = sha(ad)
        (w / "sft/runs/lora/train.done").write_text(json.dumps(td))
        r = self.run_chain(w)
        self.assertEqual(r.returncode, 6, r.stdout[-2000:] + r.stderr[-2000:])
        self.assertIn("has 236 tensors", r.stdout + r.stderr)
        self.assertEqual(calls(w), [])

    def test_gates_refuse_before_any_run(self):
        cases = {
            "other job": ({"extra": ["--plant-other-job"]}, 2, "another job runs"),
            "server busy": ({"busy": True}, 2, "the server or the memory is not free"),
            "memory short of DPO's bar": ({"mem": {"free_gib": 200, "swap_gb": 0.2}}, 2, "room 220 GiB"),
            "cutoff": ({"clock": "2026-12-03T12:00:00+01:00"}, 5, "cutoff"),
            "lock": ({"lock": True}, 2, "another night 5 chain runs"),
        }
        for name, (k, code, text) in cases.items():
            with self.subTest(name):
                w = self.work()
                if k.get("busy"):
                    subprocess.run([str(PY), "scripts/m8_night2_lib.py", "stub-status", "init", "--file", str(w / "stub_status.json"),
                                    "--busy", "100"], cwd=ROOT, check=True, capture_output=True)
                if "mem" in k:
                    (w / "stub_mem.json").write_text(json.dumps(k["mem"]))
                if k.get("lock"):
                    (w / "night5").mkdir()
                    (w / "night5" / "night5.lock").write_text(f"{os.getpid()} now\n")
                r = self.run_chain(w, *k.get("extra", []), clock=k.get("clock", "2026-12-03T21:30:00+01:00"))
                self.assertEqual(r.returncode, code, r.stdout[-2000:] + r.stderr[-2000:])
                self.assertIn(text, r.stdout + r.stderr)
                self.assertEqual(calls(w), [])
                if code == 2 and name != "lock":
                    st = json.loads((w / "status.json").read_text())
                    self.assertEqual((st["state"], st["needs_human"]), ("WAITING", False))
        # 200 GiB is enough for the control's ruled 150 GiB: with H1 done, H2 runs
        w = self.work()
        self.assertEqual(self.run_chain(w).returncode, 0)
        for f in ("night5.done", "night5/h2.done"):
            (w / f).unlink()
        shutil.rmtree(w / "night5/runs/ctl")
        (w / "stub_mem.json").write_text(json.dumps({"free_gib": 200, "swap_gb": 0.2}))
        r = self.run_chain(w)
        self.assertEqual(r.returncode, 0, r.stdout[-2000:] + r.stderr[-2000:])
        self.assertEqual(len(calls(w)), 3)

    def test_a_failed_run_is_tried_once_more_and_resumes_from_its_checkpoint(self):
        w = self.work()
        r = self.run_chain(w, STUB_FAIL_ONCE="dpo")
        self.assertEqual(r.returncode, 0, r.stdout[-2000:] + r.stderr[-2000:])
        c = calls(w)
        self.assertEqual(len(c), 3)
        self.assertEqual(c[1], ["-c", str(w / "night5/h1_dpo_resume.yaml"), "--resume-checkpoint",
                                str(w / "night5/runs/dpo/0000016_training_checkpoint")])
        self.assertIn("tried once more", (w / "logs/m8_night5.log").read_text())
        h1 = json.loads((w / "night5/h1.done").read_text())
        self.assertEqual((h1["sessions"], h1["session_rcs"], h1["final_state"]["iteration"]), (2, [1, 0], 32))
        rows = pair_rows(32)
        self.assertEqual(h1["tokens"]["trained_tokens"], sum(len(x["chosen_ids"]) + len(x["rejected_ids"]) - 6 for x in rows))
        ledger = (w / "STUDIO_HOURS.md").read_text()
        self.assertEqual((ledger.count("night 5 H1"), ledger.count("(B223, rc 1)")), (2, 1))

    def test_a_second_failure_stops_with_exit_1(self):
        w2 = self.work()
        (w2 / "stub.py").write_text("import sys, json, os\nopen(os.environ['STUB_CALLS'], 'a').write(json.dumps(sys.argv[1:]) + '\\n')\n"
                                    "print('Trainable parameters: 0.093% (28.672M/30697.345M)', flush=True)\nsys.exit(1)\n")
        r = self.run_chain(w2)
        self.assertEqual(r.returncode, 1, r.stdout[-2000:] + r.stderr[-2000:])
        self.assertEqual(len(calls(w2)), 2)
        self.assertIn("H1 failed twice", r.stdout)

    def test_a_wrong_trainable_count_stops_with_exit_3(self):
        w = self.work()
        r = self.run_chain(w, STUB_TRAINABLE="27.000", STUB_ITEM_SECS="0.3")
        self.assertEqual(r.returncode, 3, r.stdout[-2000:] + r.stderr[-2000:])
        log = (w / "logs/m8_night5.log").read_text()
        self.assertIn("the trainable count is 27.000M, not 28.672M", log)
        self.assertIn("SIGTERM to the guard", log)
        self.assertFalse((w / "night5/h1.done").exists())
        self.assertEqual(len(calls(w)), 1)
        st = json.loads((w / "status.json").read_text())
        self.assertEqual((st["state"], st["needs_human"]), ("STOPPED", True))

    def test_a_non_finite_loss_fails_the_check_after_the_run(self):
        w = self.work()
        r = self.run_chain(w, STUB_NAN="5")
        self.assertEqual(r.returncode, 3, r.stdout[-2000:] + r.stderr[-2000:])
        self.assertIn("non-finite loss at iteration(s) [5]", r.stdout + r.stderr)
        self.assertFalse((w / "night5/h1.done").exists())

    def test_0700_rule_at_the_gate(self):
        w = self.work()
        r = self.run_chain(w, "--plant-est-s", str(4 * 3600), clock="2026-12-04T07:10:00+01:00")
        self.assertEqual(r.returncode, 5, r.stdout[-2000:] + r.stderr[-2000:])
        self.assertIn("after 07:00 (W105)", r.stdout)
        self.assertEqual(calls(w), [])
        st = json.loads((w / "status.json").read_text())
        self.assertEqual((st["state"], st["needs_human"]), ("STOPPED", False))
        w2 = self.work()
        r = self.run_chain(w2, "--plant-est-s", "600", clock="2026-12-04T07:10:00+01:00")
        self.assertEqual(r.returncode, 0, r.stdout[-2000:] + r.stderr[-2000:])     # each run ends by 10:00: they start

    def test_0700_rule_sigterm_to_the_guard_when_the_estimate_ends_after_10(self):
        w = self.work()
        r = self.run_chain(w, "--plant-est-s", str(4 * 3600), clock="2026-12-04T06:59:58+01:00", STUB_ITEM_SECS="0.5")
        self.assertEqual(r.returncode, 5, r.stdout[-3000:] + r.stderr[-2000:])
        log = (w / "logs/m8_night5.log").read_text()
        self.assertIn("the 07:00 rule (W105", log)
        self.assertIn("SIGTERM to the guard", log)
        self.assertFalse((w / "night5/h1.done").exists())
        self.assertFalse((w / "night5/runs/dpo/final_training_checkpoint").exists())
        self.assertIn("night 5 H1", (w / "STUDIO_HOURS.md").read_text())

    def test_0700_rule_continues_by_10_then_sigterm_at_10(self):
        w = self.work()
        r = self.run_chain(w, "--plant-est-s", "1200", "--clock-speed", "60", clock="2026-12-04T06:59:59+01:00", STUB_ITEM_SECS="0.05")
        self.assertEqual(r.returncode, 0, r.stdout[-3000:] + r.stderr[-2000:])
        self.assertIn("by 10:00: it continues", (w / "logs/m8_night5.log").read_text())
        w2 = self.work()
        r = self.run_chain(w2, "--plant-est-s", "600", "--clock-speed", "3600", clock="2026-12-04T07:30:00+01:00", STUB_ITEM_SECS="0.5")
        self.assertEqual(r.returncode, 5, r.stdout[-3000:] + r.stderr[-2000:])
        self.assertIn("10:00 (W105: the run was allowed past 07:00 until 10:00)", (w2 / "logs/m8_night5.log").read_text())

    def test_dry_run_and_arguments(self):
        w = self.work()
        r = self.mode(w, "--dry-run")
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        for k in ("derived from n = 32: iters 32, 4 optimiser steps at accumulation 8", "1.000e-05, 2.000e-05, 2.000e-05, 1.550e-05",
                  "--stall-min 20 --max-restarts 0 --other-retries 0", "H3: not in this chain", "train_mode: dpo", "train_mode: sft",
                  "lr_schedule: {name: cosine_decay, arguments: [2.0e-5, 3, 2.0e-6], warmup: 1, warmup_init: 1.0e-5}",
                  "optimizer_config: {adam: {betas: [0.9, 0.999], eps: 1.0e-8, bias_correction: false}}", "H1 220 GiB",
                  "--resume-checkpoint", "checked in memory, not written"):
            self.assertIn(k, r.stdout)
        self.assertFalse((w / "night5").exists())
        self.assertEqual(calls(w), [])
        good = inputs(w)
        for bad in ([*good, "--night-start", "07:30"], [*good], ["--night-start", "21:00"],
                    [*good, "--night-start", "21:00", "--plant-clock", "2026-12-03T21:00:00+01:00"],
                    [*good[:3], "x" * 63, *good[4:], "--night-start", "21:00"]):
            r = subprocess.run([BASH, str(SCRIPT), *bad], cwd=ROOT, env=env(self.home, w), capture_output=True, text=True, timeout=30)
            self.assertEqual(r.returncode, 6, (bad, r.stderr))


@unittest.skipUnless(LAUNCHER.exists() and all(p.exists() for p in NEEDED), "the launcher is not here")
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

    def launch(self, w, pid=None, now="21:00", inp=None):
        cmd = [BASH, str(LAUNCHER), *(inp or inputs(w)), "--dry", "--stub-status", str(self.out / "stub.json"), "--hb",
               str(self.out / "HB.md"), "--work", str(w), "--stub-bin", str(w / "stub.py"), "--now", now]
        if pid is not None:
            cmd += ["--wait-pid", str(pid)]
        return subprocess.run(cmd, cwd=ROOT, env=env(self.home, w), capture_output=True, text=True, timeout=120)

    def test_dry_waits_for_the_followon_then_prints_the_plan(self):
        w = make_work(self.d / "w")
        stub = subprocess.Popen(["bash", "-c", "exec -a m8_night4b_stub sleep 2"])
        t0 = time.monotonic()
        r = self.launch(w, pid=stub.pid)
        stub.wait()
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertGreater(time.monotonic() - t0, 1.0)
        for k in ("step 0: the chain's dry run passed", "step 1: waiting for pid", "step 2: the pins and the earlier steps",
                  "step 3: night start 21:00", "derived from n = 32", "train_mode: dpo",
                  "DRY: scripts/m8_night5.sh --dpo", "--night-start 21:00 --start-at 21:00"):
            self.assertIn(k, r.stdout)
        self.assertEqual(calls(w), [])
        self.assertTrue((self.out / "HB.md").exists())
        self.assertFalse((w / "night5").exists())

    def test_dry_without_a_pid_starts_at_once_and_22_before_0756(self):
        w = make_work(self.d / "w")
        r = self.launch(w, now="03:10")
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertIn("no pid to wait for", r.stdout)
        self.assertIn("night start 22:00", r.stdout)

    def test_dry_refusals(self):
        w = make_work(self.d / "w", fused=False)
        r = self.launch(w)
        self.assertEqual(r.returncode, 4, r.stdout + r.stderr)                   # no pid: a missing reference stops at step 0
        p = subprocess.Popen(["true"])
        p.wait()
        r = self.launch(w, pid=p.pid)                                             # with a pid that ended: step 2 decides
        self.assertEqual(r.returncode, 4, r.stdout + r.stderr)
        self.assertIn("not started", (self.out / "HB.md").read_text())
        w2 = make_work(self.d / "w2")
        s = subprocess.Popen(["sleep", "5"])
        try:
            r = self.launch(w2, pid=s.pid)
        finally:
            s.terminate()
            s.wait()
        self.assertEqual(r.returncode, 2, r.stdout + r.stderr)
        self.assertIn("not night 4's follow-on", r.stdout)
        r = self.launch(w2, inp=inputs(w2, dsha="0" * 64))
        self.assertEqual(r.returncode, 6, r.stdout + r.stderr)
        self.assertIn("REFUSED", r.stdout)

    def test_dry_passes_the_p12_ruling_to_the_chain(self):
        w = make_work(self.d / "w", parity=False)
        failed_parity(w)
        rf, rs = ruling_file(self.d / "p12_ruling.md")
        r = self.launch(w)                                                        # without the ruling: step 0 refuses (exit 6)
        self.assertEqual(r.returncode, 6, r.stdout + r.stderr)
        r = self.launch(w, inp=inputs(w) + ["--p12-ruling", str(rf), "--p12-ruling-sha256", rs])
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        for k in ("step 0: the chain's dry run passed", "step 2: the pins and the earlier steps", "[prep] P-12: FAILED",
                  f"--p12-ruling {rf} --p12-ruling-sha256 {rs} --night-start 21:00 --start-at 21:00"):
            self.assertIn(k, r.stdout)
        self.assertEqual(calls(w), [])
        self.assertFalse((w / "night5").exists())
        r = self.launch(w, inp=inputs(w) + ["--p12-ruling-sha256", rs])
        self.assertEqual(r.returncode, 2, r.stdout + r.stderr)
        self.assertIn("go together", r.stderr)

    def test_test_flags_need_dry(self):
        w = make_work(self.d / "w")
        r = subprocess.run([BASH, str(LAUNCHER), *inputs(w), "--hb", "x"], cwd=ROOT, capture_output=True, text=True, timeout=30)
        self.assertEqual(r.returncode, 2)
        r = subprocess.run([BASH, str(LAUNCHER), "--wait-pid", "1"], cwd=ROOT, capture_output=True, text=True, timeout=30)
        self.assertEqual(r.returncode, 2)

    @unittest.skipUnless(NOTIFY.exists(), "the notifier is not here")
    def test_notify_dry_prints_the_send_line_and_builds_the_notice(self):
        w = make_work(self.d / "w")
        p = subprocess.Popen(["true"])
        p.wait()
        r = subprocess.run([BASH, str(NOTIFY), str(p.pid), "--dry", str(w)], cwd=ROOT, env=env(self.home, w), capture_output=True,
                           text=True, timeout=60)
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertIn("DRY: /Applications/Orca.app/Contents/Resources/bin/orca orchestration send", r.stdout)
        self.assertIn('M8 night 5: line H', r.stdout)
        self.assertIn("--body-file " + str(w / "night5_notice.md"), r.stdout)
        body = (w / "night5_notice.md").read_text()
        self.assertIn("STOPPED without the marker", body)
        self.assertIn("H1 (DPO): not reached", body)
        self.assertIn("of the 64 h cap", body)


if __name__ == "__main__":
    unittest.main()
