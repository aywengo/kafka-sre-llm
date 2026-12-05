"""B230: scripts/m8_line_i.sh (line I: the fuses and 4-bit exports of night 6's DPO and control) and scripts/m8_line_i_lib.py,
rehearsed with stub fuse, convert and generation commands on a tiny synthetic model, and a stub server status; and the launcher
(--dry) and end notice in work/m8/line_i/ (git-ignored: those tests are skipped where the files are not). No model, no GPU, no mlx,
no server request: HOME is a temporary folder and OMLX_* is unset. The real scripts/run_guarded.py runs the stubs. Every rehearsal
writes only under its own temporary folder. The W114 (1) checker is tested on a synthetic model, with a pass and planted failures."""
import hashlib
import json
import os
import shutil
import subprocess
import sys
import tempfile
import types
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parent.parent
SCRIPT = ROOT / "scripts" / "m8_line_i.sh"
LIBF = ROOT / "scripts" / "m8_line_i_lib.py"
PY = ROOT / ".venv" / "bin" / "python"
BASH = "/bin/bash" if Path("/bin/bash").exists() else "bash"
LAUNCHER = ROOT / "work" / "m8" / "line_i" / "launch.sh"
NOTIFY = ROOT / "work" / "m8" / "line_i" / "notify.sh"
sys.path.insert(0, str(ROOT / "scripts"))

# The synthetic model, shared by the fixtures and the stubs: safetensors written with numpy (BF16 as the upper 16 bits, rounded to
# nearest even), the base's names (model.language_model. ...), the fused names (language_model.model. ...), 2 vision tensors that
# the fuse drops, and an adapter of rank 16 on q_proj and o_proj of 2 layers (2 keys x 2 layers = 4 adapted matrices).
MODEL_CODE = r'''
import json as _json, struct as _struct, os as _os
import numpy as _np
def _rd(p):
    with open(p) as f:
        return f.read()
def _wr(p, text):
    with open(p, "w") as f:
        f.write(text)
FK, BK = "language_model.model.", "model.language_model."
VISION = ("model.vision_tower.", "model.embed_vision.")
def rne(x):
    u = _np.ascontiguousarray(x, dtype=_np.float32).view(_np.uint32)
    r = (u + (((u >> 16) & 1) + _np.uint32(0x7FFF))) >> 16
    return (r.astype(_np.uint32) << 16).view(_np.float32)
def to_bf16_bytes(x):
    return (rne(x).view(_np.uint32) >> 16).astype(_np.uint16)
def from_raw(dt, shape, raw):
    if dt == "BF16":
        return (_np.frombuffer(raw, dtype=_np.uint16).astype(_np.uint32) << 16).view(_np.float32).reshape(shape)
    if dt == "F32":
        return _np.frombuffer(raw, dtype=_np.float32).reshape(shape).copy()
    return _np.frombuffer(raw, dtype=_np.uint8).copy()
def write_st(path, tensors):
    """tensors: {name: (dtype, shape, raw bytes)}"""
    head, off, blobs = {}, 0, []
    for k in sorted(tensors):
        dt, shape, raw = tensors[k]
        head[k] = {"dtype": dt, "shape": list(shape), "data_offsets": [off, off + len(raw)]}
        off += len(raw); blobs.append(raw)
    hb = _json.dumps(head).encode()
    hb += b" " * ((8 - len(hb) % 8) % 8)
    with open(path, "wb") as f:
        f.write(_struct.pack("<Q", len(hb))); f.write(hb)
        for b in blobs:
            f.write(b)
def read_st(path):
    with open(path, "rb") as f:
        n = _struct.unpack("<Q", f.read(8))[0]
        head = _json.loads(f.read(n)); data = f.read()
    head.pop("__metadata__", None)
    return {k: (v["dtype"], v["shape"], data[v["data_offsets"][0]:v["data_offsets"][1]]) for k, v in head.items()}
def read_model(d):
    idx = _os.path.join(d, "model.safetensors.index.json")
    wm = _json.loads(_rd(idx))["weight_map"]
    out = {}
    for f in sorted(set(wm.values())):
        out.update(read_st(_os.path.join(d, f)))
    return out
def write_model(d, tensors, shards=2):
    _os.makedirs(d, exist_ok=True)
    keys = sorted(tensors); wm = {}
    for i in range(shards):
        part = keys[i::shards]
        name = f"model-{i + 1:05d}-of-{shards:05d}.safetensors"
        write_st(_os.path.join(d, name), {k: tensors[k] for k in part})
        wm.update({k: name for k in part})
    _wr(_os.path.join(d, "model.safetensors.index.json"), _json.dumps({"metadata": {}, "weight_map": wm}))
SIDE = {"config.json": '{"model_type": "gemma4", "text_config": {"dtype": "bfloat16"}}', "tokenizer.json": '{"tok": 1}',
        "tokenizer_config.json": '{"cfg": 1}', "chat_template.jinja": "{{ messages }}", "generation_config.json": '{"eos": [1]}'}
def bf(shape, rng, s=1.0):
    a = (rng.standard_normal(shape) * s).astype(_np.float32)
    return ("BF16", shape, to_bf16_bytes(a).tobytes())
def base_tensors(seed=0):
    rng = _np.random.default_rng(seed)
    t = {BK + "embed_tokens.weight": bf((16, 8), rng)}
    for L in range(2):
        p = BK + f"layers.{L}."
        t[p + "self_attn.q_proj.weight"] = bf((12, 8), rng)
        t[p + "self_attn.o_proj.weight"] = bf((8, 12), rng)
        t[p + "mlp.down_proj.weight"] = bf((8, 16), rng)
        t[p + "input_layernorm.weight"] = bf((8,), rng)
    t["model.vision_tower.encoder.layers.0.mlp.weight"] = bf((4, 4), rng)
    t["model.embed_vision.embedding_projection.weight"] = bf((4, 8), rng)
    return t
def adapter_tensors(seed=1, scale_b=0.5):
    rng = _np.random.default_rng(seed)
    t = {}
    for L in range(2):
        for proj, din, dout in (("q_proj", 8, 12), ("o_proj", 12, 8)):
            p = FK + f"layers.{L}.self_attn.{proj}."
            t[p + "lora_a"] = ("F32", (din, 16), (rng.standard_normal((din, 16)) * 0.3).astype(_np.float32).tobytes())
            t[p + "lora_b"] = ("F32", (16, dout), (rng.standard_normal((16, dout)) * scale_b).astype(_np.float32).tobytes())
    return t
ADAPTER_CONFIG = {"lora_parameters": {"rank": 16, "dropout": 0.0, "scale": 2.0, "use_dora": False, "num_layers": -1,
                                      "keys": ["self_attn.q_proj", "self_attn.o_proj"]}, "num_layers": -1}
def fuse(base_dir, adapter_dir, out_dir, skip_one=False):
    """mlx_lm fuse's arithmetic: bf16(W + bf16(scale * lora_b^T @ lora_a^T)); vision dropped; names renamed."""
    base = read_model(base_dir)
    ad = read_st(_os.path.join(adapter_dir, "adapters.safetensors"))
    scale = _json.loads(_rd(_os.path.join(adapter_dir, "adapter_config.json")))["lora_parameters"]["scale"]
    out, skipped = {}, False
    for k, (dt, shape, raw) in base.items():
        if k.startswith(VISION):
            continue
        fk = FK + k[len(BK):]
        pre = fk[:-len(".weight")]
        if pre + ".lora_a" in ad and not (skip_one and not skipped):
            W = from_raw(dt, shape, raw)
            la = from_raw(*ad[pre + ".lora_a"]); lb = from_raw(*ad[pre + ".lora_b"])
            d = (_np.float32(scale) * lb.T) @ la.T
            out[fk] = ("BF16", shape, to_bf16_bytes(rne(W + rne(d))).tobytes())
        else:
            if pre + ".lora_a" in ad:
                skipped = True
            out[fk] = (dt, shape, raw)
    write_model(out_dir, out, shards=3)
    for name, text in SIDE.items():
        _wr(_os.path.join(out_dir, name), text)
def quantized_names(fused_tensors):
    return sorted(k[:-len(".weight")] for k, v in fused_tensors.items() if k.endswith(".weight") and len(v[1]) == 2)
'''
_ns = {}
exec(MODEL_CODE, _ns)
M = types.SimpleNamespace(**_ns)

# The stub, called as `.venv/bin/python STUB fuse|convert|answer ARGS` in place of `python -m mlx_lm fuse|convert` and
# `scripts/m8_gen.py answer`: fuse does mlx_lm's arithmetic on the tiny model (STUB_BAD_FUSE=ARM leaves one adapted matrix of that
# arm unfused); convert writes a quantized folder (U32 weights, BF16 scales and biases, the quantization block, the tokenizer files)
# and the two lines of macOS /usr/bin/time -l; answer writes m8_gen's rows and its .done totals (2 items, token counts only).
STUB = MODEL_CODE + r'''
import json, os, sys
from pathlib import Path
args = sys.argv[1:]
with open(os.environ["STUB_CALLS"], "a") as f:
    f.write(json.dumps(args) + "\n")
def arg(k):
    return args[args.index(k) + 1]
mode = args[0]
if mode == "fuse":
    print("Loading pretrained model", flush=True)
    bad = os.environ.get("STUB_BAD_FUSE", "")
    ad = arg("--adapter-path")
    fuse(arg("--model"), ad, arg("--save-path"), skip_one=bool(bad) and ("/" + bad) in ad)
elif mode == "convert":
    print("[INFO] Loading", flush=True)
    src, out = arg("--hf-path"), arg("--mlx-path")
    if os.path.exists(out):
        print(f"ValueError: Cannot save to the path {out} as it already exists.", flush=True); sys.exit(1)
    if os.environ.get("STUB_BAD_CONVERT", "") and ("/" + os.environ["STUB_BAD_CONVERT"]) in src:
        os.makedirs(out); print("[METAL] stub failure", flush=True); sys.exit(1)
    print("[INFO] Quantizing", flush=True)
    t = read_model(src)
    q = set(quantized_names(t))
    out_t = {}
    for k, (dt, shape, raw) in t.items():
        m = k[:-len(".weight")]
        if m in q:
            o, i = shape
            out_t[k] = ("U32", (o, max(1, i * 4 // 32)), bytes(4 * o * max(1, i * 4 // 32)))
            out_t[m + ".scales"] = ("BF16", (o, 1), bytes(2 * o))
            out_t[m + ".biases"] = ("BF16", (o, 1), bytes(2 * o))
        else:
            out_t[k] = (dt, shape, raw)
    write_model(out, out_t, shards=2)
    cfg = json.loads(_rd(os.path.join(src, "config.json")))
    cfg["quantization"] = {"group_size": int(arg("--q-group-size")), "bits": int(arg("--q-bits")), "mode": arg("--q-mode")}
    cfg["quantization_config"] = dict(cfg["quantization"])
    _wr(os.path.join(out, "config.json"), json.dumps(cfg))
    for name in ("tokenizer.json", "tokenizer_config.json", "chat_template.jinja", "generation_config.json"):
        Path(out, name).write_bytes(Path(src, name).read_bytes())
    print("         123456789  maximum resident set size", file=sys.stderr, flush=True)
    print("        2345678901  peak memory footprint", file=sys.stderr, flush=True)
elif mode == "answer":
    out = Path(arg("--out")); out.parent.mkdir(parents=True, exist_ok=True)
    model = arg("--model")
    if os.environ.get("STUB_BAD_GEN", "") and ("/" + os.environ["STUB_BAD_GEN"]) in model:
        print("refused: stub template check", file=sys.stderr); sys.exit(3)
    n = int(arg("--limit")); mt = int(arg("--max-tokens"))
    print(f"gen answer: {n} rows, 0 done, {n} to do, batch {arg('--batch')}, max_tokens {mt}, temp 0.0, seed 0", flush=True)
    with open(out, "w") as f:
        for i in range(n):
            f.write(json.dumps({"id": f"r{i}", "answer": "x", "prompt_tokens": 100, "gen_tokens": mt, "secs": 0.1,
                                "truncated": True, "empty": False}) + "\n")
            print(f"item r{i}: prompt_tokens 100 gen_tokens {mt} secs 0.1 truncated True empty False", flush=True)
    tot = {"mode": "answer", "items": n, "wall_s": 0.2, "prompt_tokens": 100 * n, "gen_tokens": mt * n, "peak_mem_gb": 0.1,
           "batch": int(arg("--batch")), "max_tokens": mt, "temp": 0.0, "seed": 0, "model": os.path.basename(model.rstrip("/")),
           "adapter": None, "input_sha256": "0" * 64, "empty": 0, "truncated": n}
    Path(str(out) + ".done").write_text(json.dumps(tot) + "\n")
    print("gen done " + json.dumps(tot), flush=True)
else:
    sys.exit(2)
'''


def sha(p):
    return hashlib.sha256(Path(p).read_bytes()).hexdigest()


def make_world(w, epochs=2):
    """A rehearsal folder: the base snapshot, its base_download.done, night 6's adapters, h1.done / h2.done and night6.done,
    P-12's prompt file stand-in, and the reference PTQ-4 index (the module names the stub convert quantizes)."""
    w = Path(w)
    snap = w / "base_snap"
    M.write_model(str(snap), M.base_tensors(), shards=2)
    for name, text in M.SIDE.items():
        (snap / name).write_text(text)
    lines = ["repo: google/gemma-4-31B-it", "revision: 842da3794eaa0b77d5f08bae87a17459d91ff475"]
    for f in sorted(snap.glob("model-*.safetensors")):
        lines.append(f"{f.name} sha256={sha(f)} bytes={f.stat().st_size}")
    lines.append(f"snapshot: {snap}")
    (w / "base_download.done").write_text("\n".join(lines) + "\n")
    steps = {}
    for arm, step, seed in (("dpo", "H1", 1), ("ctl", "H2", 2)):
        ad = w / "night6" / "runs" / arm
        ad.mkdir(parents=True)
        M.write_st(str(ad / "adapters.safetensors"), M.adapter_tensors(seed))
        (ad / "adapter_config.json").write_text(json.dumps(M.ADAPTER_CONFIG))
        d = {"done": True, "step": step, "label": f"{step}e{epochs}", "epochs": epochs,
             "adapter_sha256": sha(ad / "adapters.safetensors"), "adapter_config_sha256": sha(ad / "adapter_config.json")}
        (w / "night6" / f"{step.lower()}.done").write_text(json.dumps(d))
        steps[f"{step}e{epochs}"] = {"adapter_sha256": d["adapter_sha256"], "n": 40}
    (w / "night6.done").write_text(json.dumps({"done": True, "night": 6, "epochs": epochs, "n": 40, "steps": steps}))
    (w / "gen16.jsonl").write_text("\n".join(json.dumps({"messages": [{"role": "system", "content": "s"},
                                                                       {"role": "user", "content": f"q{i}"}]}) for i in range(3)) + "\n")
    (w / "gen16.ids.jsonl").write_text("\n".join(json.dumps({"id": f"r{i}"}) for i in range(3)) + "\n")
    # the reference PTQ-4: the names the stub quantizes, from a fuse of the base (any adapter: the names do not depend on it)
    tmp = w / "_ref_fused"
    M.fuse(str(snap), str(w / "night6" / "runs" / "dpo"), str(tmp))
    names = M.quantized_names(M.read_model(str(tmp)))
    shutil.rmtree(tmp)
    ref = w / "models" / "base-4bit"
    ref.mkdir(parents=True)
    (ref / "model.safetensors.index.json").write_text(json.dumps({"weight_map": {n + s: "m.safetensors" for n in names
                                                                                  for s in (".weight", ".scales", ".biases")}}))
    return w


def env(home, w, **extra):
    e = {k: v for k, v in os.environ.items() if not k.startswith("OMLX") and k != "JUDGE_API_KEY"}
    e.update({"HOME": str(home), "STUB_CALLS": str(Path(w) / "calls.jsonl")})
    e.update({k: str(v) for k, v in extra.items()})
    return e


def calls(w):
    p = Path(w) / "calls.jsonl"
    return [json.loads(l) for l in p.read_text().splitlines()] if p.exists() else []


def steps_of(w):
    p = Path(w) / "line_i" / "steps.jsonl"
    return [json.loads(l) for l in p.read_text().splitlines()] if p.exists() else []


@unittest.skipUnless(PY.exists(), "no venv")
class W114Checker(unittest.TestCase):
    """W114 (1)'s CPU check on a synthetic model: a pass, and planted failures."""

    def setUp(self):
        import m8_line_i_lib as L
        self.L = L
        self.t = Path(tempfile.mkdtemp(prefix="b230_w114_"))
        self.addCleanup(shutil.rmtree, self.t, True)
        make_world(self.t)
        self.base = self.t / "base_snap"
        self.ad = self.t / "night6" / "runs" / "dpo"

    def check(self, fused):
        return self.L.w114_check(self.base, self.ad, fused, None, say=lambda s: None)

    def test_pass(self):
        f = self.t / "fused_ok"
        M.fuse(str(self.base), str(self.ad), str(f))
        r = self.check(f)
        self.assertTrue(r["pass"], r["failures"])
        self.assertEqual((r["keys_x_layers"], r["adapted_checked"], r["layers"]), (4, 4, 2))
        self.assertEqual(r["other_identical"], 5)          # embed_tokens and per layer down_proj and input_layernorm
        self.assertEqual(r["n_other_differs"], 0)
        self.assertEqual(r["base_dropped"], 2)             # the two vision tensors
        self.assertEqual(r["mismatch_vs_mlx_emulation_total"], 0)
        self.assertTrue(all(row["elements_over_tolerance"] == 0 for row in r["rows"]))

    def test_planted_unfused_matrix_fails(self):
        f = self.t / "fused_bad"
        M.fuse(str(self.base), str(self.ad), str(f), skip_one=True)
        r = self.check(f)
        self.assertFalse(r["pass"])
        self.assertEqual(len(r["adapted_failed"]), 1)
        self.assertIn("outside the fuse formula", " ".join(r["failures"]))

    def test_planted_wrong_scale_fails(self):
        f = self.t / "fused_half"
        cfg = json.loads((self.ad / "adapter_config.json").read_text())
        half = self.t / "ad_half"
        shutil.copytree(self.ad, half)
        cfg["lora_parameters"]["scale"] = 1.0
        (half / "adapter_config.json").write_text(json.dumps(cfg))
        M.fuse(str(self.base), str(half), str(f))           # fused at scale 1.0, checked against the adapter's 2.0
        self.assertFalse(self.check(f)["pass"])

    def test_planted_changed_other_tensor_fails(self):
        f = self.t / "fused_other"
        M.fuse(str(self.base), str(self.ad), str(f))
        t = M.read_model(str(f))
        k = M.FK + "layers.1.mlp.down_proj.weight"
        dt_, shape, raw = t[k]
        raw = bytearray(raw)
        raw[0] ^= 1
        t[k] = (dt_, shape, bytes(raw))
        shutil.rmtree(f)
        M.write_model(str(f), t, shards=3)
        r = self.check(f)
        self.assertFalse(r["pass"])
        self.assertEqual(r["other_differs"], [k])

    def test_keys_x_layers_mismatch_fails(self):
        f = self.t / "fused_ok2"
        M.fuse(str(self.base), str(self.ad), str(f))
        cfg = json.loads((self.ad / "adapter_config.json").read_text())
        ad3 = self.t / "ad3"
        shutil.copytree(self.ad, ad3)
        cfg["lora_parameters"]["keys"] = ["self_attn.q_proj", "self_attn.o_proj", "self_attn.k_proj"]
        (ad3 / "adapter_config.json").write_text(json.dumps(cfg))
        r = self.L.w114_check(self.base, ad3, f, None, say=lambda s: None)
        self.assertFalse(r["pass"])
        self.assertIn("keys x layers", " ".join(r["failures"]))

    def test_expect_adapted_120(self):
        f = self.t / "fused_ok3"
        M.fuse(str(self.base), str(self.ad), str(f))
        r = self.L.w114_check(self.base, self.ad, f, 120, say=lambda s: None)
        self.assertFalse(r["pass"])                           # the real run requires 2 keys x 60 blocks

    def test_bf16_step(self):
        import numpy as np
        x = np.array([1.0, 1.5, 2.0, 0.0, -3.0], dtype=np.float32)
        self.assertEqual(self.L.bf16_step(x).tolist()[:3], [2.0 ** -7, 2.0 ** -7, 2.0 ** -6])
        self.assertEqual(self.L.bf16_step(x)[4], 2.0 ** -6)
        self.assertLess(self.L.bf16_step(x)[3], 1e-30)


@unittest.skipUnless(PY.exists(), "no venv")
class Chain(unittest.TestCase):
    """The chain, rehearsed end to end with the stubs (the real run_guarded.py and night 3's train-gate on stub files)."""

    def setUp(self):
        self.t = Path(tempfile.mkdtemp(prefix="b230_chain_"))
        self.addCleanup(shutil.rmtree, self.t, True)
        self.home = self.t / "home"
        self.home.mkdir()
        self.w = make_world(self.t / "w")
        self.stub = self.t / "stub.py"
        self.stub.write_text(STUB)

    def run_chain(self, *extra, clock="2026-12-03T02:00:00+01:00", night_start="22:00", epochs="2", timeout=240, **envx):
        cmd = [BASH, str(SCRIPT), "--epochs", epochs, "--night-start", night_start, "--rehearse", "--work", str(self.w),
               "--stub-bin", str(self.stub), "--plant-clock", clock] + list(extra)
        return subprocess.run(cmd, cwd=ROOT, env=env(self.home, self.w, **envx), capture_output=True, text=True, timeout=timeout)

    def marker(self):
        return json.loads((self.w / "line_i_e2.done").read_text())

    def test_order_records_and_marker(self):
        r = self.run_chain()
        self.assertEqual(r.returncode, 0, r.stdout[-3000:] + r.stderr[-2000:])
        got = [(s["step"], s["state"]) for s in steps_of(self.w)]
        self.assertEqual(got, [("I1 dpo", "done"), ("I2 ctl", "done"), ("I3 dpo", "done"), ("I3 ctl", "done"), ("I4 dpo", "done"),
                               ("I5 ctl", "done"), ("I6 dpo", "done"), ("I6 ctl", "done")])
        modes = [c[0] for c in calls(self.w)]
        self.assertEqual(modes, ["fuse", "fuse", "convert", "convert", "answer", "answer"])
        c = calls(self.w)
        self.assertIn("night6/runs/dpo", c[0][c[0].index("--adapter-path") + 1])
        self.assertTrue(c[0][c[0].index("--save-path") + 1].endswith("fused/dpo_e2.partial"))
        self.assertEqual(c[2][c[2].index("--q-bits") + 1:], ["4", "--q-group-size", "64", "--q-mode", "affine"])
        mk = self.marker()
        self.assertEqual(mk["line_j_arms"], {"DPO-BF16": True, "control-BF16": True, "DPO-4": True, "control-4": True})
        for arm in ("dpo", "ctl"):
            fd = json.loads((self.w / "fused" / f"{arm}_e2.done").read_text())
            self.assertEqual(fd["adapter_sha256"], sha(self.w / "night6" / "runs" / arm / "adapters.safetensors"))
            xd = json.loads((self.w / "exports" / f"{arm}_e2-4bit.done").read_text())
            self.assertEqual(xd["source"]["tree_hash"], fd["tree_hash"])
            self.assertEqual(xd["source"]["weights_sha256"], fd["weights_sha256"])
            self.assertEqual(xd["peak_memory_footprint_gb"], 2.35)
            self.assertEqual(xd["quantization"], {"group_size": 64, "bits": 4, "mode": "affine"})
            self.assertIn("--q-mode affine", xd["command"])
            h = json.loads((self.w / "line_i" / f"h09_{arm}_e2.done").read_text())
            self.assertTrue(h["pass"])
            self.assertTrue((self.w / "line_i" / f"w114_{arm}_e2.done").exists())
        led = (self.w / "STUDIO_HOURS.md").read_text()
        self.assertEqual(led.count("line I e2 "), 6)       # one row per guarded run: I1, I2, I4, I5, I6 x 2 (I3 is CPU)
        hb = (self.w / "HEARTBEAT.md").read_text()
        self.assertIn("m8_line_i: started", hb)
        self.assertIn("all four arms ready", hb)
        self.assertEqual(json.loads((self.w / "status.json").read_text())["state"], "DONE")
        self.assertFalse((self.w / "line_i" / "line_i.lock").exists())
        r2 = self.run_chain()
        self.assertEqual(r2.returncode, 0)
        self.assertIn("nothing to do", r2.stdout)

    def test_resume_skips_what_is_done(self):
        r = self.run_chain()
        self.assertEqual(r.returncode, 0, r.stdout[-2000:])
        n0 = len(calls(self.w))
        li = self.w / "line_i"
        for p in (self.w / "line_i_e2.done", li / "h09_ctl_e2.done", li / "h09_ctl_e2.json", li / "h09" / "ctl_e2_gen.jsonl",
                  li / "h09" / "ctl_e2_gen.jsonl.done"):
            p.unlink()
        r = self.run_chain()
        self.assertEqual(r.returncode, 0, r.stdout[-2000:])
        new = calls(self.w)[n0:]
        self.assertEqual([c[0] for c in new], ["answer"])             # only the control's H-09 generation runs again
        st = [(s["step"], s["state"]) for s in steps_of(self.w)][8:]
        self.assertEqual(st[:6], [("I1 dpo", "skipped"), ("I2 ctl", "skipped"), ("I3 dpo", "skipped"), ("I3 ctl", "skipped"),
                                  ("I4 dpo", "skipped"), ("I5 ctl", "skipped")])
        self.assertEqual(st[6:], [("I6 dpo", "skipped"), ("I6 ctl", "done")])

    def test_one_arm_fails_other_goes_on(self):
        r = self.run_chain(STUB_BAD_FUSE="ctl")
        self.assertEqual(r.returncode, 3, r.stdout[-3000:])
        f = json.loads((self.w / "line_i" / "ctl_e2.failed").read_text())
        self.assertEqual(f["step"], "I3")
        w = json.loads((self.w / "line_i" / "w114_ctl_e2.json").read_text())
        self.assertFalse(w["pass"])
        self.assertFalse((self.w / "line_i" / "w114_ctl_e2.done").exists())
        self.assertFalse((self.w / "exports" / "ctl_e2-4bit").exists())
        modes = [c[0] for c in calls(self.w)]
        self.assertEqual(modes, ["fuse", "fuse", "convert", "answer"])
        self.assertEqual(self.marker()["line_j_arms"], {"DPO-BF16": True, "control-BF16": False, "DPO-4": True, "control-4": False})
        st = {s["step"]: s["state"] for s in steps_of(self.w)}
        self.assertEqual((st["I3 ctl"], st["I5 ctl"], st["I6 ctl"]), ("failed", "blocked", "blocked"))
        self.assertIn("ctl arm STOPPED", (self.w / "HEARTBEAT.md").read_text())

    def test_failed_convert_leaves_partial_and_other_arm_goes_on(self):
        r = self.run_chain(STUB_BAD_CONVERT="dpo")
        self.assertEqual(r.returncode, 3, r.stdout[-3000:])
        self.assertEqual(json.loads((self.w / "line_i" / "dpo_e2.failed").read_text())["step"], "I4")
        self.assertTrue((self.w / "exports" / "dpo_e2-4bit.partial").exists())
        self.assertEqual(self.marker()["line_j_arms"], {"DPO-BF16": True, "control-BF16": True, "DPO-4": False, "control-4": True})
        # a rerun does not refuse because of the failed arm's .partial: that arm is not continued
        (self.w / "line_i_e2.done").unlink()
        r = self.run_chain()
        self.assertEqual(r.returncode, 3, r.stdout[-2000:] + r.stderr[-1000:])
        self.assertIn("stopped earlier", (self.w / "logs" / "m8_line_i_e2.log").read_text())

    def test_refused_missing_night6_marker(self):
        (self.w / "night6.done").unlink()
        r = self.run_chain()
        self.assertEqual(r.returncode, 4, r.stdout + r.stderr)
        self.assertIn("night 6 did not finish", r.stdout)
        self.assertEqual(calls(self.w), [])
        r = subprocess.run([BASH, str(SCRIPT), "--epochs", "2", "--check-start", "--rehearse", "--work", str(self.w),
                            "--stub-bin", str(self.stub)], cwd=ROOT, env=env(self.home, self.w), capture_output=True, text=True)
        self.assertEqual(r.returncode, 4)

    def test_refused_pin_mismatch(self):
        mk = json.loads((self.w / "night6.done").read_text())
        mk["steps"]["H1e2"]["adapter_sha256"] = "0" * 64
        (self.w / "night6.done").write_text(json.dumps(mk))
        r = self.run_chain()
        self.assertEqual(r.returncode, 6, r.stdout + r.stderr)
        self.assertIn("pin mismatch", r.stdout + r.stderr)
        self.assertEqual(calls(self.w), [])

    def test_refused_pin_option_and_epochs(self):
        r = self.run_chain("--dpo-adapter-sha256", "1" * 64)
        self.assertEqual(r.returncode, 6)
        self.assertIn("pin mismatch", r.stdout + r.stderr)
        r = self.run_chain(epochs="3")                         # night6.done records E = 2
        self.assertEqual(r.returncode, 6)
        self.assertIn("epochs", r.stdout + r.stderr)
        r = self.run_chain(epochs="1")
        self.assertEqual(r.returncode, 6)
        self.assertEqual(calls(self.w), [])

    def test_refused_existing_output_without_marker(self):
        (self.w / "fused" / "dpo_e2").mkdir(parents=True)
        r = self.run_chain()
        self.assertEqual(r.returncode, 6, r.stdout + r.stderr)
        self.assertIn("without its record", r.stdout + r.stderr)
        shutil.rmtree(self.w / "fused" / "dpo_e2")
        (self.w / "exports" / "ctl_e2-4bit.partial").mkdir(parents=True)
        r = self.run_chain()
        self.assertEqual(r.returncode, 6)
        self.assertIn("partial export folder", r.stdout + r.stderr)
        self.assertEqual(calls(self.w), [])

    def test_refused_disk(self):
        import m8_line_i_lib as L
        a = types.SimpleNamespace(work=str(self.w), epochs=2, dpo_adapter=None, ctl_adapter=None, hash_base=True,
                                  dpo_adapter_sha256=None, ctl_adapter_sha256=None)
        L.prep(a)                                              # passes with the real free space
        fake = types.SimpleNamespace(total=10 ** 12, used=10 ** 12, free=1000)
        with mock.patch.object(L.shutil, "disk_usage", return_value=fake):
            with self.assertRaises(L.Refused) as cm:
                L.prep(a)
        self.assertIn("disk", str(cm.exception))
        with mock.patch.object(L.shutil, "disk_usage", return_value=types.SimpleNamespace(total=0, used=0, free=10 ** 13)):
            lines, facts = L.prep(a)
        self.assertTrue(any("disk:" in l for l in lines))

    def test_cutoff_and_0700_rule(self):
        r = self.run_chain(clock="2026-12-03T08:10:00+01:00")       # 07:55 to the night's start: closed
        self.assertEqual(r.returncode, 5, r.stdout + r.stderr)
        self.assertEqual(calls(self.w), [])
        r = self.run_chain("--plant-est-s", "10000", clock="2026-12-03T07:30:00+01:00")   # ends 10:16: not started
        self.assertEqual(r.returncode, 5, r.stdout + r.stderr)
        self.assertIn("07:00", r.stdout)
        self.assertEqual(calls(self.w), [])
        r = self.run_chain(clock="2026-12-03T07:30:00+01:00")       # 10 min planned: ends by 10:00, it runs
        self.assertEqual(r.returncode, 0, r.stdout[-2000:])

    STALE = {"free_gib": 486, "swap_gb": 6.83, "pageouts": 47304, "swapouts": 2125219}     # B232

    def test_swap_rule_stale_ok_is_passed_to_every_gate_and_recorded(self):
        (self.w / "stub_mem.json").write_text(json.dumps(self.STALE))
        r = self.run_chain("--swap-rule", "stale-ok")
        self.assertEqual(r.returncode, 0, r.stdout[-3000:] + r.stderr[-2000:])
        log = (self.w / "logs" / "m8_line_i_e2.log").read_text()
        n = log.count("[swap] stale-ok rule (B232): read 1 swap 6.83 GB, Pageouts 47304, Swapouts 2125219")
        self.assertEqual(n, 6, log[-3000:])                                         # one per guarded run: I1, I2, I4, I5, I6 x 2
        self.assertEqual(log.count("need 150 + 30 = 180 GiB; outcome: go (stale swap)"), 6)
        start = [l for l in (self.w / "HEARTBEAT.md").read_text().splitlines() if "m8_line_i: started" in l]
        self.assertEqual(len(start), 1)
        self.assertIn("swap rule stale-ok (B232)", start[0])
        st = steps_of(self.w)
        self.assertEqual(len(st), 8)
        for s in st:
            self.assertIn("swap rule stale-ok (B232)", s["note"])

    def test_without_the_swap_rule_the_old_refusal_stands(self):
        (self.w / "stub_mem.json").write_text(json.dumps(self.STALE))
        r = self.run_chain()
        self.assertEqual(r.returncode, 2, r.stdout + r.stderr)
        self.assertIn("REFUSED: swap used 6.83 GB, at least 1 GB; nothing was started", r.stdout + r.stderr)
        self.assertNotIn("[swap]", r.stdout + r.stderr)
        self.assertEqual(calls(self.w), [])
        self.assertNotIn("swap rule", (self.w / "HEARTBEAT.md").read_text())
        r = self.run_chain("--swap-rule", "loose")
        self.assertEqual(r.returncode, 6, r.stdout + r.stderr)
        self.assertIn("--swap-rule is strict or stale-ok", r.stderr)

    def test_gate_refusal_other_job(self):
        r = self.run_chain("--plant-other-job")
        self.assertEqual(r.returncode, 2, r.stdout + r.stderr)
        self.assertEqual(calls(self.w), [])
        self.assertEqual(json.loads((self.w / "status.json").read_text())["state"], "WAITING")

    def test_dry_run_prints_every_command(self):
        r = subprocess.run([BASH, str(SCRIPT), "--epochs", "2", "--dry-run", "--night-start", "22:00", "--rehearse", "--work",
                            str(self.w), "--stub-bin", str(self.stub)], cwd=ROOT, env=env(self.home, self.w), capture_output=True,
                           text=True)
        self.assertEqual(r.returncode, 0, r.stderr)
        for s in ("I1", "I2", "I3", "I4", "I5", "I6"):
            self.assertIn(f"[plan] {s} ", r.stdout)
        self.assertIn("--q-bits 4 --q-group-size 64 --q-mode affine", r.stdout)
        self.assertIn("scripts/run_guarded.py", r.stdout)
        self.assertFalse((self.w / "line_i").exists())
        self.assertEqual(calls(self.w), [])

    def test_notice(self):
        r = self.run_chain(STUB_BAD_FUSE="ctl")
        self.assertEqual(r.returncode, 3)
        n = subprocess.run([str(PY), str(LIBF), "notice", "--epochs", "2", "--root", str(self.w)], cwd=ROOT,
                           env=env(self.home, self.w), capture_output=True, text=True)
        self.assertEqual(n.returncode, 0, n.stderr)
        body = n.stdout
        self.assertIn("M8 line I, E = 2", body)
        self.assertIn("dpo: BF16 ready", body)
        self.assertIn("ctl: BF16 NOT ready", body)
        self.assertIn("FAILED at I3", body)
        self.assertIn("of the 64 h cap", body)
        s = subprocess.run([str(PY), str(LIBF), "notice", "--epochs", "2", "--subject"], cwd=ROOT, capture_output=True, text=True)
        self.assertEqual(s.stdout.strip(), "M8 line I, E = 2: fuses and 4-bit exports of DPO and the control exited")

    @unittest.skipUnless(NOTIFY.exists(), "work/m8/line_i/notify.sh is not here (git-ignored)")
    def test_notify_dry(self):
        r = self.run_chain()
        self.assertEqual(r.returncode, 0)
        p = subprocess.Popen(["sleep", "0.1"])
        p.wait()                                            # an ended (reaped) launcher pid: the notice is built at once
        n = subprocess.run([BASH, str(NOTIFY), str(p.pid), "2", "--dry", str(self.w)], cwd=ROOT, env=env(self.home, self.w),
                           capture_output=True, text=True, timeout=60)
        self.assertEqual(n.returncode, 0, n.stderr)
        self.assertIn("--body-file", n.stdout)
        self.assertIn("DRY:", n.stdout)
        self.assertIn("M8 line I, E = 2", (self.w / "line_i_notice.md").read_text())

    @unittest.skipUnless(LAUNCHER.exists(), "work/m8/line_i/launch.sh is not here (git-ignored)")
    def test_launcher_dry(self):
        stub_status = self.w / "stub_status.json"
        subprocess.run([str(PY), str(ROOT / "scripts" / "m8_night2_lib.py"), "stub-status", "init", "--file", str(stub_status)],
                       cwd=ROOT, env=env(self.home, self.w), check=True, capture_output=True)
        hbf = self.t / "hb" / "HEARTBEAT.md"
        hbf.parent.mkdir()
        hbf.write_text("")
        r = subprocess.run([BASH, str(LAUNCHER), "--epochs", "2", "--dry", "--stub-status", str(stub_status), "--hb", str(hbf),
                            "--work", str(self.w), "--stub-bin", str(self.stub), "--now", "22:10"], cwd=ROOT,
                           env=env(self.home, self.w), capture_output=True, text=True, timeout=120)
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertIn("step 0: the chain's dry run passed", r.stdout)
        self.assertIn("step 2: the pins and the earlier steps' outputs are there and match", r.stdout)
        self.assertIn("DRY: scripts/m8_line_i.sh --epochs 2", r.stdout)
        self.assertNotIn("swap rule", r.stdout)
        self.assertEqual(calls(self.w), [])
        r = subprocess.run([BASH, str(LAUNCHER), "--epochs", "2", "--swap-rule", "stale-ok", "--dry", "--stub-status", str(stub_status),
                            "--hb", str(hbf), "--work", str(self.w), "--stub-bin", str(self.stub), "--now", "22:10"], cwd=ROOT,
                           env=env(self.home, self.w), capture_output=True, text=True, timeout=120)
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertIn("DRY: scripts/m8_line_i.sh --epochs 2 --swap-rule stale-ok --night-start 22:10", r.stdout)
        self.assertIn("    [plan] swap rule stale-ok (B232): every train-gate call gets --swap-rule stale-ok", r.stdout)
        self.assertIn("swap rule stale-ok (B232)", hbf.read_text())
        self.assertEqual(calls(self.w), [])
        r = subprocess.run([BASH, str(LAUNCHER), "--epochs", "2", "--wait-pid", str(os.getpid()), "--dry", "--stub-status",
                            str(stub_status), "--hb", str(hbf), "--work", str(self.w), "--stub-bin", str(self.stub)], cwd=ROOT,
                           env=env(self.home, self.w), capture_output=True, text=True, timeout=60)
        self.assertEqual(r.returncode, 2, r.stdout + r.stderr)  # this pid is not night 6's launcher or chain: refused
        self.assertIn("not night 6's", r.stdout)
        r = subprocess.run([BASH, str(LAUNCHER), "--epochs", "4"], cwd=ROOT, env=env(self.home, self.w), capture_output=True,
                           text=True, timeout=60)
        self.assertEqual(r.returncode, 2)


if __name__ == "__main__":
    unittest.main()
