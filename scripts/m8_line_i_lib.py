#!/usr/bin/env python3
"""M8 (KAF-5) B230: the helpers of scripts/m8_line_i.sh, line I: the fuses and 4-bit exports of night 6's DPO adapter and its
matched control (freeze 1.2: "the 4-bit exports of each fused checkpoint, with the group-64 affine PTQ recipe of section 3").
Run with .venv/bin/python from the repository root. CPU only here: numpy on the safetensors files; no model load, no mlx, no
server request (the server and memory gate is night 3's `train-gate`, which the chain calls). scripts/m8_night3_lib.py,
m8_night2_lib.py and m8_teacher.py are imported unchanged; scripts/m8_night5_lib.py (B229's, being edited) is NOT imported: the few
helpers this chain shares with night 5 (the 07:00 rule, our own jobs, the lock, the status, the step records) are copied here.

The conductor's rulings for line I (B230 brief, recorded here and in the chain's header):
  1 the fuses: each adapter into the BF16 base snapshot 842da37, exactly as G1 (night 4b): `work/m8/venv/bin/python -m mlx_lm fuse
    --model BASE --adapter-path ADAPTER --save-path OUT.partial`, without --dequantize; outputs work/m8/fused/dpo_e<E>/ and
    work/m8/fused/ctl_e<E>/; work/m8/fused/sft_lora/ is never written.
  2 P-12 is not rerun on the GPU for these fuses (P-12, freeze 1.1 (b), is defined on the SFT fuse). Each new fuse gets W114 (1)'s CPU
    check (`w114`, B224's method): every adapted tensor equals the fuse formula within BF16 rounding, every other tensor is
    byte-identical to the base, and the number of adapted tensors equals the adapter's keys x layers. A failure stops that arm's
    export, writes the arm's .failed marker and leaves the other arm to go on.
  3 PTQ-4 of each fuse by P-36: `work/m8/venv/bin/python -m mlx_lm convert --hf-path FUSED --mlx-path OUT.partial -q --q-bits 4
    --q-group-size 64 --q-mode affine`; outputs work/m8/exports/dpo_e<E>-4bit/ and ctl_e<E>-4bit/; each export records its source
    fuse's tree hash and sha256s, the command, the mlx and mlx_lm versions, the wall time and the peak memory.
  4 H-09's checks on each export that need no server request and run in minutes: the config's quantization block (bits 4, group 64,
    mode affine); the tokenizer files byte-identical to the fused checkpoint's; the conversion (the quantized module set equals our
    PTQ-4 of the base's, 411; every other tensor at the fused checkpoint's dtype, P-36); a load in work/m8/venv's mlx_lm and a short
    greedy generation of 2 fixed RE prompts through scripts/m8_gen.py answer (RE's template check against the base tokenizer, the
    stop token, thinking off, greedy), token counts only.
  5 no 8-bit or 2-bit exports in line I (they belong to the final checkpoint, freeze 1.4).

Subcommands (exit 0 ok, 2 refused at a gate, 3 a check failed, 4 an earlier step's output is missing, 5 the clock, 6 inputs):
  prep        --epochs E [--work DIR] [--dpo-adapter D] [--ctl-adapter D] [--write] [--hash-base] [--pending-ok]   the start check
  arm-state   --arm A ...                  ok | failed STEP
  arm-fail    --arm A --step S --reason T  the arm's .failed marker (written once; the first failure is kept)
  step-state  --step I1..I6 ...            what the step would do now (one word per arm)
  command     --step I1|I2|I4|I5|I6 --arm A [--gpy PY] [--stub-bin F]   the exact command (one line)
  est         --step S                     the planned seconds (inferred)
  fuse-finish --arm A --start ISO --end ISO          rename .partial, the fuse's record (exit 3)
  w114        --arm A                      W114 (1)'s check on the fuse (exit 3 on a failure; writes the result and .done)
  ptq-finish  --arm A --start ISO --end ISO --log F --log-offset N   rename .partial, the export's record (exit 3)
  h09-static  --arm A                      the export's config, tokenizer and conversion checks (exit 3)
  h09-finish  --arm A                      static + the generation's totals -> h09_<arm>_e<E>.done or the arm's .failed (exit 3)
  clock-gate  --night-start HH:MM --est-s S [--fake-now ISO]     W105's 07:00 rule before a run (exit 5)
  others      [--wait-min N] [--stub-others 'a;b']               no other guarded job, trainer, teacher or generation job (exit 2)
  lock        acquire|release --file F --pid P
  watch       --step S --log F --chain-log F --night-start HH:MM --est-s S --max-s S [--poll S] -- GUARD CMD
  step-record --file F --step S --state S --start ISO --end ISO --rc N [--counts JSON] [--note T]
  status      --file F --state S --needs-human yes|no --note T --epochs E
  marker      (the chain's end: both arms' states and readiness for line J)
  plan        the dry run: every gate, path, estimate and exact command; nothing written
  notice      [--root DIR] [--launch-log F] [--subject]   the end notice for LLM PM (totals only)
Every subcommand that reads the layout takes --epochs E (2 or 3) and, in a rehearsal, --work DIR.
No answer text is read or printed: the generation is read through its .done totals (token counts) only.
"""
import argparse
import datetime as dt
import hashlib
import json
import os
import re
import shutil
import signal
import struct
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
for _p in (str(ROOT), str(ROOT / "scripts")):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import numpy as np              # noqa: E402

try:
    import m8_night3_lib as N3  # noqa: E402  the other-job pattern, unchanged
    import m8_teacher as MT     # noqa: E402  Cutoff, parse_hhmm and TZ only
    IMPORT_ERROR = None
except ImportError as _e:       # pragma: no cover
    N3 = MT = None
    IMPORT_ERROR = _e

NAME = "m8_line_i"
EXIT_FAILED, EXIT_REFUSED, EXIT_SANITY, EXIT_NOT_STARTED, EXIT_CUTOFF, EXIT_INPUTS = 1, 2, 3, 4, 5, 6
EPOCHS_ALLOWED = (2, 3)
ARMS = ("dpo", "ctl")
N6_STEP = {"dpo": "H1", "ctl": "H2"}
WHAT = {"dpo": "DPO", "ctl": "the matched control"}
STEPS = ("I1", "I2", "I3", "I4", "I5", "I6")
STEP_ARM = {"I1": "dpo", "I2": "ctl", "I4": "dpo", "I5": "ctl"}

# ---- the pins (freeze section 3)
BASE_REV = "842da3794eaa0b77d5f08bae87a17459d91ff475"
BASE_SHARDS = {"model-00001-of-00002.safetensors": ("eeef8791537bc04f110967c513149e037d2a9ae97d49add7291ebfa62806bbfa", 49784788364),
               "model-00002-of-00002.safetensors": ("018912220f559f7025d60333e0996183cd538aa77ad6f4988a89ce47be681f10", 12761549884)}
LORA = {"rank": 16, "scale": 2.0, "keys": ["self_attn.q_proj", "self_attn.o_proj"]}      # P-48 (B95); night 5 and 6 keep it
ADAPTER_TENSORS, ADAPTER_ELEMENTS, N_BLOCKS = 240, 28_672_000, 60
QBITS, QGROUP, QMODE = 4, 64, "affine"                                                   # P-36, FIXED in kind (KAF-5)
QUANT_BLOCK = {"group_size": QGROUP, "bits": QBITS, "mode": QMODE}
QUANT_MODULES = 411            # B104, B107: our PTQ-4 of the base (work/m8/models/base-4bit) has 411 quantized modules
GEN16_SHA256 = "61ca897f39892d64ad9cf33ec9778ce7e749080532767662c3bb403e0a2aaebb"   # scripts/m8_parity.py's pins (P-12's prompts)
GEN16_IDS_SHA256 = "cdfd57394e2a68429136ad32234ba34638f89cd5bfdf55f2bf1ce62c92d2454d"
H09_PROMPTS, H09_MAX_TOKENS, H09_BATCH = 2, 64, 1
TOKENIZER_FILES = ("tokenizer.json", "tokenizer_config.json", "chat_template.jinja", "generation_config.json")
DROPPED_OK = ("model.vision_tower.", "model.embed_vision.", "model.audio_tower.", "model.embed_audio.")   # B224: vision dropped
FUSED_KEY, BASE_KEY = "language_model.model.", "model.language_model."
EXPORT_BYTES_EST = 17.3e9      # B106's PTQ-4 of the base: 17.27 GB (the four shards and the tokenizer)
DISK_MARGIN = 1.10

# ---- the estimates (inferred from measured runs) and the gates
EST = {"I1": 600.0, "I2": 600.0, "I3": 900.0, "I4": 600.0, "I5": 600.0, "I6": 600.0}
# I1/I2: G1's fuse took 15 s (14:02:19 to 14:02:34, warm cache); 10 min planned. I3: this checker on the SFT fuse (B224's case,
# 120 matrices and 712 byte comparisons) took 279 s on the CPU (B230, 2 Dec, beside a test run); 15 min for both arms planned. I4/I5:
# B106's PTQ-4 of the base took about 1 min; 10 min planned. I6: a 17 GB load and 2 prompts of 64 tokens an arm; 5 min an arm planned.
MAX_S = {"I1": 3600.0, "I2": 3600.0, "I4": 3600.0, "I5": 3600.0, "I6": 1800.0}   # the hang cap of one guarded run (SIGTERM to it)
ROOM_GIB = 150.0               # freeze 7.1 (ruled, 1 Dec): the room before every local load, as night 4b's fuse and generations
STALL_MIN_GEN = 20             # m8_gen prints a line per item; the fuse and convert print almost nothing (G1: no stall limit)
TEN = (10, 0)
CAP = 64.0                     # W113: the M8 ledger cap


class Refused(Exception):
    pass


class Pending(Exception):
    pass


# ---------------------------------------------------------------- small helpers
def tilde(s):
    return str(s).replace(os.path.expanduser("~"), "~")


def portable(path):
    """scripts/m8_gen.py's rule for the paths in its records: relative to the repository when inside it, else the folder name."""
    ap = Path(os.path.abspath(os.path.expanduser(str(path))))
    try:
        return str(ap.relative_to(ROOT))
    except ValueError:
        return ap.name


def rel(p):
    p = Path(p)
    try:
        return str(p.resolve().relative_to(ROOT))
    except ValueError:
        return tilde(p)


def iso():
    return dt.datetime.now().astimezone().isoformat(timespec="seconds")


def sha_file(p, chunk=1 << 24):
    h = hashlib.sha256()
    with open(p, "rb") as f:
        while True:
            b = f.read(chunk)
            if not b:
                break
            h.update(b)
    return h.hexdigest()


def read_json(p):
    try:
        return json.loads(Path(p).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None


def atomic_json(path, obj):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name("." + path.name + ".tmp")
    tmp.write_text(json.dumps(obj, indent=1, sort_keys=True) + "\n", encoding="utf-8")
    os.replace(tmp, path)


def tree_hash(d):
    """night 2's `tree-hash` (m8_night2_lib.cmd_tree_hash), as G1's record: names, sizes and modification times under the folder."""
    h, n = hashlib.sha256(), 0
    for p in sorted(Path(d).rglob("*")):
        if p.is_file():
            s = p.stat()
            h.update(f"{p.relative_to(d)}\0{s.st_size}\0{s.st_mtime_ns}\n".encode())
            n += 1
    return h.hexdigest(), n


def weights_sha(d):
    return {w.name: sha_file(w) for w in sorted(Path(d).glob("*.safetensors"))}


def venv_versions(venv):
    """mlx, mlx-metal and mlx-lm of the venv that ran the step, from its dist-info folder names (no import)."""
    out = {}
    for sp in sorted(Path(venv).glob("lib/python*/site-packages")):
        for d in sp.glob("*.dist-info"):
            m = re.fullmatch(r"(mlx|mlx_metal|mlx_lm)-([0-9][^-]*)\.dist-info", d.name)
            if m:
                out[m.group(1).replace("_", "-")] = m.group(2)
    return out


# ---------------------------------------------------------------- the layout
class Layout:
    def __init__(self, work=None, epochs=2, dpo_adapter=None, ctl_adapter=None):
        if epochs not in EPOCHS_ALLOWED:
            raise Refused(f"--epochs is 2 or 3 (night 6's E), not {epochs!r}")
        self.epochs, self.rehearsal = epochs, work is not None
        w = Path(work) if work else None
        r = (lambda s: w / s) if w else (lambda s: Path(s))
        self.n6 = r("night6") if w else Path("work/m8/night6")
        self.n6_marker = r("night6.done") if w else Path("work/m8/night6.done")
        self.base_done = r("base_download.done") if w else Path("work/m8/setup/base_download.done")
        self.froot = r("fused") if w else Path("work/m8/fused")
        self.xroot = r("exports") if w else Path("work/m8/exports")
        self.li = r("line_i") if w else Path("work/m8/line_i")
        self.marker = (w / f"line_i_e{epochs}.done") if w else Path(f"work/m8/line_i_e{epochs}.done")
        self.ref4 = r("models/base-4bit") if w else Path("work/m8/models/base-4bit")
        self.gen16 = r("gen16.jsonl") if w else Path("work/m8/probe2/data/gen16.jsonl")
        if w:
            self.logs, self.hb, self.status, self.ledger = w / "logs", w / "HEARTBEAT.md", w / "status.json", w / "STUDIO_HOURS.md"
        else:
            self.logs, self.hb = Path("runs/m8/logs"), Path("runs/v3/HEARTBEAT.md")
            self.status, self.ledger = Path("runs/v3/status.json"), Path("runs/m8/STUDIO_HOURS.md")
        self.adapters = {"dpo": Path(dpo_adapter) if dpo_adapter else self.n6 / "runs" / "dpo",
                         "ctl": Path(ctl_adapter) if ctl_adapter else self.n6 / "runs" / "ctl"}
        self.record = self.li / "record.json"
        self.steps_file, self.lock = self.li / "steps.jsonl", self.li / "line_i.lock"
        self.sft_lora = (w / "fused" / "sft_lora") if w else Path("work/m8/fused/sft_lora")

    def tag(self, arm):
        return f"{arm}_e{self.epochs}"

    def n6_done(self, arm):
        return self.n6 / f"{N6_STEP[arm].lower()}.done"

    def n6_label(self, arm):
        return f"{N6_STEP[arm]}e{self.epochs}"

    def fused(self, arm):
        return self.froot / self.tag(arm)

    def fused_part(self, arm):
        return self.froot / (self.tag(arm) + ".partial")

    def fused_done(self, arm):
        return self.froot / (self.tag(arm) + ".done")

    def export(self, arm):
        return self.xroot / f"{self.tag(arm)}-4bit"

    def export_part(self, arm):
        return self.xroot / f"{self.tag(arm)}-4bit.partial"

    def export_done(self, arm):
        return self.xroot / f"{self.tag(arm)}-4bit.done"

    def w114(self, arm):
        return self.li / f"w114_{self.tag(arm)}.json"

    def w114_done(self, arm):
        return self.li / f"w114_{self.tag(arm)}.done"

    def h09(self, arm):
        return self.li / f"h09_{self.tag(arm)}.json"

    def h09_done(self, arm):
        return self.li / f"h09_{self.tag(arm)}.done"

    def gen_out(self, arm):
        return self.li / "h09" / f"{self.tag(arm)}_gen.jsonl"

    def failed(self, arm):
        return self.li / f"{self.tag(arm)}.failed"

    def log(self, step, arm=None):
        return self.logs / (f"{NAME}_e{self.epochs}_{step.lower()}" + (f"_{arm}" if arm else "") + ".log")


def lay_of(a):
    return Layout(getattr(a, "work", None), a.epochs, getattr(a, "dpo_adapter", None), getattr(a, "ctl_adapter", None))


# ---------------------------------------------------------------- safetensors, read without a model (B224's reader)
def st_header(path):
    with open(path, "rb") as f:
        n = struct.unpack("<Q", f.read(8))[0]
        h = json.loads(f.read(n))
    h.pop("__metadata__", None)
    return n, h


def st_weight_map(d):
    """{tensor name: file name} of a model folder (the index, or a single model.safetensors)."""
    d = Path(d)
    idx = d / "model.safetensors.index.json"
    if idx.exists():
        return json.loads(idx.read_text())["weight_map"]
    one = d / "model.safetensors"
    if one.exists():
        return {k: one.name for k in st_header(one)[1]}
    raise Refused(f"{tilde(d)} has no model.safetensors.index.json and no model.safetensors")


class Reader:
    """Tensors of one model folder by name: headers cached, data memory-mapped."""

    def __init__(self, d):
        self.d, self.wm, self.h = Path(d), st_weight_map(d), {}

    def meta(self, key):
        f = self.d / self.wm[key]
        if f not in self.h:
            self.h[f] = st_header(f)
        n, h = self.h[f]
        return f, n, h[key]

    def info(self, key):
        _, _, m = self.meta(key)
        return m["dtype"], list(m["shape"])

    def raw(self, key):
        f, n, m = self.meta(key)
        a, b = m["data_offsets"]
        return np.memmap(f, dtype=np.uint8, mode="r", offset=8 + n + a, shape=(b - a,)) if b > a else np.zeros(0, np.uint8)

    def f32(self, key):
        dtype, shape = self.info(key)
        mm = self.raw(key)
        if dtype == "BF16":
            return (np.frombuffer(mm, dtype=np.uint16).astype(np.uint32) << 16).view(np.float32).reshape(shape)
        if dtype == "F32":
            return np.frombuffer(mm, dtype=np.float32).reshape(shape).copy()
        if dtype == "F16":
            return np.frombuffer(mm, dtype=np.float16).astype(np.float32).reshape(shape)
        raise Refused(f"{key}: dtype {dtype} is not BF16, F16 or F32")


def same_bytes(ra, ka, rb, kb, chunk=1 << 26):
    a, b = ra.raw(ka), rb.raw(kb)
    if a.size != b.size:
        return False
    for i in range(0, a.size, chunk):
        if not np.array_equal(a[i:i + chunk], b[i:i + chunk]):
            return False
    return True


def adapter_facts(adir):
    """-> (config dict, header dict, prefixes, layers, elements). lora_a/lora_b pairs, by the adapter's own names."""
    adir = Path(adir)
    cfg = json.loads((adir / "adapter_config.json").read_text())
    _, h = st_header(adir / "adapters.safetensors")
    pre = sorted({k[:-len(".lora_a")] for k in h if k.endswith(".lora_a")})
    preb = sorted({k[:-len(".lora_b")] for k in h if k.endswith(".lora_b")})
    if pre != preb:
        raise Refused(f"{tilde(adir)}: lora_a and lora_b names differ")
    layers = sorted({int(m.group(1)) for p in pre for m in [re.search(r"\.layers\.(\d+)\.", p)] if m})
    elements = sum(int(np.prod(v["shape"])) for v in h.values())
    return cfg, h, pre, layers, elements


# ---------------------------------------------------------------- W114 (1): the fuse against the fuse formula (B224's method)
def rne_bf16(x):
    """float32 -> the nearest bf16 (ties to even), returned as float32: mlx's astype(bfloat16) on finite values."""
    u = np.ascontiguousarray(x, dtype=np.float32).view(np.uint32)
    r = (u + (((u >> 16) & 1) + np.uint32(0x7FFF))) >> 16
    return (r.astype(np.uint32) << 16).view(np.float32)


def bf16_step(x):
    """The spacing of bf16 at |x| (8 significant bits: 2^(e - 7)); the smallest normal's spacing at 0 and below it."""
    ax = np.abs(x).astype(np.float32)
    _, e = np.frexp(ax)                                 # |x| = m * 2^e, 0.5 <= m < 1 (e = 0 at x = 0)
    return np.where(ax > 0, np.ldexp(np.float32(1.0), np.maximum(e - 8, -133)), np.float32(2.0 ** -133)).astype(np.float32)


def w114_check(base, adapter, fused, expect_adapted=None, say=print):
    """W114 (1) on one fuse. Every adapted matrix: W_f against W + scale * (lora_b^T @ lora_a^T) (float32, the orientation of
    mlx_lm's LoRALinear.fuse), element by element within the BF16 rounding of the fuse (one bf16 step of the sum plus half a bf16
    step of the delta: bf16(W + bf16(delta)) loses at most half a step of each, and a step of the sum covers a binade crossing),
    with B224's measures recorded (the bit mismatches against the
    emulation bf16(W + bf16(delta)), 0 in B224; the relative error against the delta's norm). Every other tensor of the fused folder:
    dtype, shape and bytes equal to the base's (the names map model.language_model. <-> language_model.model.). The base tensors
    the fuse drops must all be vision or audio ones (B224: 355 vision_tower + embed_vision). The adapted count must equal the
    adapter config's keys x the adapter's layers, and equal the fused tensors that differ from the base. -> result dict."""
    cfg, ah, pre, layers, _ = adapter_facts(adapter)
    lp = cfg.get("lora_parameters") or {}
    scale, keys = float(lp.get("scale")), list(lp.get("keys") or [])
    rb, rf = Reader(base), Reader(fused)
    ar = Reader.__new__(Reader)
    ar.d, ar.wm, ar.h = Path(adapter), {k: "adapters.safetensors" for k in ah}, {}
    bad = []
    expect = len(keys) * len(layers)
    if len(pre) != expect:
        bad.append(f"the adapter has {len(pre)} lora pairs, not keys x layers = {len(keys)} x {len(layers)} = {expect}")
    if expect_adapted is not None and expect != expect_adapted:
        bad.append(f"keys x layers is {expect}, not the {expect_adapted} expected (2 keys x 60 blocks)")
    adapted = {p + ".weight" for p in pre}
    missing = sorted(k for k in adapted if k not in rf.wm)
    if missing:
        bad.append(f"{len(missing)} adapted weights are not in the fused folder (first {missing[0]})")
    fkeys = sorted(rf.wm)
    tobase = {k: (BASE_KEY + k[len(FUSED_KEY):] if k.startswith(FUSED_KEY) else k) for k in fkeys}
    unknown = sorted(k for k in fkeys if tobase[k] not in rb.wm)
    if unknown:
        bad.append(f"{len(unknown)} fused tensors have no base tensor (first {unknown[0]})")
    dropped = sorted(set(rb.wm) - set(tobase.values()))
    dropped_bad = [k for k in dropped if not k.startswith(DROPPED_OK)]
    if dropped_bad:
        bad.append(f"{len(dropped_bad)} base tensors are dropped that are not vision or audio (first {dropped_bad[0]})")
    rows, other_same, other_diff, adapted_fail = [], 0, [], []
    n = len(fkeys)
    for i, k in enumerate(fkeys):
        if k in unknown:
            continue
        bk = tobase[k]
        if k in adapted:
            r = {"key": k}
            dtb, shb = rb.info(bk)
            dtf, shf = rf.info(k)
            W, Wf = rb.f32(bk), rf.f32(k)
            la, lb = ar.f32(k[:-len(".weight")] + ".lora_a"), ar.f32(k[:-len(".weight")] + ".lora_b")
            d = (np.float32(scale) * lb.T) @ la.T
            ok = dtb == dtf == "BF16" and shb == shf and list(d.shape) == shf
            if ok:
                exact = W + d
                emu = rne_bf16(W + rne_bf16(d))
                err = np.abs(Wf - exact)
                tol = (bf16_step(exact) + np.float32(0.5) * bf16_step(d)) * np.float32(1.0 + 2.0 ** -10)
                over = int(np.count_nonzero(err > tol))
                nd = float(np.linalg.norm(d))
                r.update({"shape": shf, "elements_over_tolerance": over,
                          "max_err_over_bf16_step": float(np.max(err / np.maximum(bf16_step(exact), np.float32(1e-38)))),
                          "mismatch_vs_mlx_emulation": int(np.count_nonzero(emu != Wf)),
                          "rel_err_vs_delta": float(np.linalg.norm(Wf - exact) / nd) if nd else None,
                          "rel_rounding_alone": float(np.linalg.norm(rne_bf16(exact) - exact) / nd) if nd else None,
                          "unchanged_share": float(np.count_nonzero(Wf == W) / W.size)})
                ok = over == 0
                del W, Wf, d, exact, emu, err, tol
            else:
                r.update({"dtype_base": dtb, "dtype_fused": dtf, "shape_base": shb, "shape_fused": shf})
            r["ok"] = ok
            rows.append(r)
            if not ok:
                adapted_fail.append(k)
            say(f"item {i + 1}/{n} adapted {k}: {'ok' if ok else 'FAILED'} (over tolerance "
                f"{r.get('elements_over_tolerance')}, mlx-emulation mismatches {r.get('mismatch_vs_mlx_emulation')})")
        else:
            same = rb.info(bk) == rf.info(k) and same_bytes(rb, bk, rf, k)
            if same:
                other_same += 1
            else:
                other_diff.append(k)
            if not same or i % 50 == 0:
                say(f"item {i + 1}/{n} other {k}: {'identical' if same else 'DIFFERS from the base'}")
    if adapted_fail:
        bad.append(f"{len(adapted_fail)} adapted tensors are outside the fuse formula's BF16 rounding (first {adapted_fail[0]})")
    if other_diff:
        bad.append(f"{len(other_diff)} non-adapted tensors differ from the base (first {other_diff[0]})")
    vals = [r["rel_err_vs_delta"] for r in rows if r.get("rel_err_vs_delta") is not None]
    res = {"pass": not bad, "failures": bad, "scale": scale, "keys": keys, "layers": len(layers), "keys_x_layers": expect,
           "adapted_checked": len(rows), "adapted_failed": adapted_fail[:20], "other_identical": other_same,
           "other_differs": other_diff[:20], "n_other_differs": len(other_diff), "fused_tensors": n,
           "base_dropped": len(dropped), "base_dropped_unexpected": dropped_bad[:20],
           "mismatch_vs_mlx_emulation_total": sum(r.get("mismatch_vs_mlx_emulation") or 0 for r in rows),
           "rel_err_vs_delta": {"min": min(vals), "median": float(np.median(vals)), "max": max(vals)} if vals else None,
           "rows": rows}
    return res


# ---------------------------------------------------------------- prep: the start check
def read_base_done(p):
    txt = Path(p).read_text(encoding="utf-8")
    rev = re.search(r"^revision:\s*(\S+)", txt, re.M)
    snap = re.search(r"^snapshot:\s*(\S+)", txt, re.M)
    shards = {m.group(1): (m.group(2), int(m.group(3)))
              for m in re.finditer(r"^(\S+\.safetensors) sha256=([0-9a-f]{64}) bytes=(\d+)", txt, re.M)}
    if not rev or not snap or not shards:
        raise Refused(f"{tilde(p)} lacks its revision, snapshot or shard lines")
    return rev.group(1), Path(os.path.expanduser(snap.group(1))), shards


def prep(a, write=False):
    """The start check. -> (lines, facts). Raises Pending (exit 4) when night 6 has not finished, Refused (exit 6) otherwise."""
    lay = lay_of(a)
    lines = []

    def p(s):
        lines.append("[prep] " + s)
    E = lay.epochs
    if not lay.n6_marker.exists():
        raise Pending(f"not started: night 6 did not finish ({rel(lay.n6_marker)} is missing)")
    mk = read_json(lay.n6_marker)
    if not isinstance(mk, dict):
        raise Refused(f"{rel(lay.n6_marker)} is not JSON")
    if mk.get("epochs") != E:
        raise Refused(f"{rel(lay.n6_marker)} records epochs {mk.get('epochs')!r}, not --epochs {E}")
    mk_sha = sha_file(lay.n6_marker)
    p(f"night 6: {rel(lay.n6_marker)} (sha256 {mk_sha}), E = {E}, n {mk.get('n')}")
    if mk.get("p12"):
        p(f"night 6's marker: {mk['p12']}")
    adapters = {}
    for arm in ARMS:
        ad, lab = lay.adapters[arm], lay.n6_label(arm)
        st = (mk.get("steps") or {}).get(lab) or {}
        dn = read_json(lay.n6_done(arm))
        if not st.get("adapter_sha256"):
            raise Refused(f"{rel(lay.n6_marker)} has no steps.{lab}.adapter_sha256")
        if not isinstance(dn, dict):
            raise Refused(f"{rel(lay.n6_done(arm))} is missing or not JSON")
        for f in ("adapters.safetensors", "adapter_config.json"):
            if not (ad / f).is_file():
                raise Refused(f"{rel(ad / f)} is missing (night 6's marker exists)")
        sha, csha = sha_file(ad / "adapters.safetensors"), sha_file(ad / "adapter_config.json")
        pins = {"night6.done": st.get("adapter_sha256"), dn.get("step", lay.n6_done(arm).name): dn.get("adapter_sha256")}
        pin = getattr(a, f"{arm}_adapter_sha256", None)
        if pin:
            pins["--" + arm + "-adapter-sha256"] = pin
        diff = [f"{k} {v}" for k, v in pins.items() if v != sha]
        if diff:
            raise Refused(f"pin mismatch: {rel(ad / 'adapters.safetensors')} has sha256 {sha}; " + "; ".join(diff))
        if dn.get("adapter_config_sha256") and dn["adapter_config_sha256"] != csha:
            raise Refused(f"pin mismatch: {rel(ad / 'adapter_config.json')} has sha256 {csha}, {rel(lay.n6_done(arm))} "
                          f"{dn['adapter_config_sha256']}")
        if dn.get("epochs") not in (None, E):
            raise Refused(f"{rel(lay.n6_done(arm))} records epochs {dn.get('epochs')}, not {E}")
        cfg, h, pre, layers, el = adapter_facts(ad)
        lp = cfg.get("lora_parameters") or {}
        if (lp.get("rank"), float(lp.get("scale", 0)), list(lp.get("keys") or []), bool(lp.get("use_dora", False))) != \
                (LORA["rank"], LORA["scale"], LORA["keys"], False):
            raise Refused(f"{rel(ad / 'adapter_config.json')}: lora_parameters {lp} are not P-48's (rank 16, scale 2.0, q/o, no DoRA)")
        if not lay.rehearsal and (len(h) != ADAPTER_TENSORS or el != ADAPTER_ELEMENTS or len(layers) != N_BLOCKS):
            raise Refused(f"{rel(ad / 'adapters.safetensors')}: {len(h)} tensors, {el:,} elements, {len(layers)} layers; expected "
                          f"{ADAPTER_TENSORS}, {ADAPTER_ELEMENTS:,}, {N_BLOCKS}")
        adapters[arm] = {"path": rel(ad), "sha256": sha, "config_sha256": csha, "tensors": len(h), "elements": el,
                         "layers": len(layers), "keys_x_layers": len(LORA["keys"]) * len(layers), "night6_step": lab}
        p(f"{arm} adapter ({WHAT[arm]}, night 6 {lab}): {rel(ad)} sha256 {sha} (= night6.done and {lay.n6_done(arm).name}); "
          f"{len(h)} tensors, {el:,} elements, {len(layers)} layers")
    if not lay.base_done.exists():
        raise Pending(f"not started: {rel(lay.base_done)} is missing")
    rev, snap, shards = read_base_done(lay.base_done)
    if rev != BASE_REV:
        raise Refused(f"the base revision {rev} is not the freeze's {BASE_REV}")
    if not lay.rehearsal and shards != BASE_SHARDS:
        raise Refused(f"{rel(lay.base_done)}'s shard pins are not the freeze's (section 3)")
    if not snap.is_dir():
        raise Refused(f"the base snapshot {tilde(snap)} is missing")
    base_bytes = 0
    for name, (sha, size) in shards.items():
        f = snap / name
        if not f.is_file() or f.stat().st_size != size:
            raise Refused(f"the base shard {tilde(f)} is missing or not {size} bytes")
        base_bytes += size
        if getattr(a, "hash_base", False):
            got = sha_file(f)
            if got != sha:
                raise Refused(f"the base shard {name} has sha256 {got}, pinned {sha}")
    p(f"base: {tilde(snap)} (revision {rev}), {len(shards)} shards, {base_bytes:,} bytes; " +
      ("shard sha256 recomputed and equal to the freeze's" if getattr(a, "hash_base", False) else
       "sizes checked (the sha256 are recomputed at the real start)"))
    # the outputs: a folder without its record is never adopted; a .partial is never removed by this chain
    todo_bytes = 0.0
    ex = EXPORT_BYTES_EST
    if lay.ref4.is_dir():
        ex = float(sum(f.stat().st_size for f in lay.ref4.rglob("*") if f.is_file()))
    for arm in ARMS:
        if lay.failed(arm).exists():            # a stopped arm is not continued; its .partial stays for the conductor
            p(f"{arm}: stopped earlier ({rel(lay.failed(arm))}, at {arm_failed(lay, arm)}): not continued")
            continue
        for d, part, done, what in ((lay.fused(arm), lay.fused_part(arm), lay.fused_done(arm), "fuse"),
                                    (lay.export(arm), lay.export_part(arm), lay.export_done(arm), "export")):
            if part.exists():
                raise Refused(f"a partial {what} folder {rel(part)} exists (an earlier attempt stopped); this chain deletes nothing; "
                              "the conductor removes it, then a rerun redoes the step")
            if d.exists() and not done.exists():
                raise Refused(f"{rel(d)} exists without its record {done.name}: it is never adopted or overwritten")
            if done.exists() and not d.is_dir():
                raise Refused(f"{rel(done)} exists but {rel(d)} does not")
            if not done.exists():
                todo_bytes += base_bytes if what == "fuse" else ex
        fd = read_json(lay.fused_done(arm))
        if fd and fd.get("adapter_sha256") != adapters[arm]["sha256"]:
            raise Refused(f"{rel(lay.fused_done(arm))} was fused from adapter {fd.get('adapter_sha256')}, not night 6's "
                          f"{adapters[arm]['sha256']}")
    if lay.fused(ARMS[0]) == lay.sft_lora or lay.fused(ARMS[1]) == lay.sft_lora:      # never (the names differ); kept as a guard
        raise Refused("an output would be work/m8/fused/sft_lora")
    root = lay.froot if lay.froot.exists() else lay.froot.parent
    free = shutil.disk_usage(root).free
    need = todo_bytes * DISK_MARGIN
    if free < need:
        raise Refused(f"disk: {free / 1e9:.1f} GB free under {rel(root)}, {need / 1e9:.1f} GB needed (the fuses and 4-bit exports "
                      f"still to write, {todo_bytes / 1e9:.1f} GB, plus 10 %)")
    p(f"disk: {free / 1e9:.0f} GB free, {need / 1e9:.1f} GB needed (the outputs still to write: 2 BF16 fuses of "
      f"{base_bytes / 1e9:.1f} GB and 2 exports of about {ex / 1e9:.1f} GB at the start, plus 10 %)")
    for f, pin in ((lay.gen16, GEN16_SHA256), (lay.gen16.with_suffix(".ids.jsonl"), GEN16_IDS_SHA256)):
        if not f.is_file():
            raise Refused(f"H-09's prompt file {rel(f)} is missing")
        if not lay.rehearsal and sha_file(f) != pin:
            raise Refused(f"{rel(f)} is not the pinned file (scripts/m8_parity.py's sha256)")
    p(f"H-09 prompts: the first {H09_PROMPTS} rows of {rel(lay.gen16)} (P-12's pinned RE prompts), {H09_MAX_TOKENS} tokens, greedy")
    facts = {"epochs": E, "night6_marker": rel(lay.n6_marker), "night6_marker_sha256": mk_sha, "adapters": adapters,
             "base": {"revision": rev, "snapshot": tilde(snap), "shards": {k: v[0] for k, v in shards.items()},
                      "bytes": base_bytes, "sha256_recomputed": bool(getattr(a, "hash_base", False))},
             "snap": str(snap), "p12": mk.get("p12")}
    if write:
        rec = {k: v for k, v in facts.items() if k != "snap"}
        old = read_json(lay.record)
        if old is not None:
            keep = ("epochs", "night6_marker_sha256", "adapters")
            diff = [k for k in keep if old.get(k) != rec.get(k)]
            if diff or (old.get("base") or {}).get("revision") != rev:
                raise Refused(f"{rel(lay.record)} exists from an earlier start with other pins ({', '.join(diff) or 'base'}); it is "
                              "not overwritten")
            p(f"record: {rel(lay.record)} exists and its pins equal these")
        else:
            rec["recorded"] = iso()
            atomic_json(lay.record, rec)
            p(f"record: {rel(lay.record)} written (sha256 {sha_file(lay.record)})")
    return lines, facts


def cmd_prep(a):
    try:
        lines, facts = prep(a, write=a.write)
    except Pending as e:
        print(f"[prep] {e}", flush=True)
        return 0 if a.pending_ok else EXIT_NOT_STARTED
    except (Refused, OSError, ValueError, KeyError) as e:
        print(f"REFUSED: {tilde(e)}", file=sys.stderr, flush=True)
        return EXIT_INPUTS
    for l in lines:
        print(l, flush=True)
    if a.print_base:
        print(facts["snap"])
    return 0


# ---------------------------------------------------------------- the arms' states
def arm_failed(lay, arm):
    f = read_json(lay.failed(arm))
    return (f or {}).get("step") if lay.failed(arm).exists() else None


def cmd_arm_state(a):
    lay = lay_of(a)
    s = arm_failed(lay, a.arm)
    print("ok" if s is None else f"failed {s}")
    return 0


def cmd_arm_fail(a):
    lay = lay_of(a)
    if lay.failed(a.arm).exists():
        print(f"[arm] {a.arm}: {lay.failed(a.arm).name} exists already (the first failure is kept)")
        return 0
    atomic_json(lay.failed(a.arm), {"arm": a.arm, "epochs": lay.epochs, "step": a.step, "reason": a.reason, "time": iso(),
                                    "note": "this arm stopped; the other arm went on (B230 ruling 2)"})
    print(f"[arm] {a.arm}: FAILED at {a.step}: {a.reason}; {rel(lay.failed(a.arm))} written; the other arm goes on")
    return 0


def step_state(lay, step, arm):
    """skip (its record exists) | run | blocked (the arm failed, or an earlier output of this arm is missing)."""
    if arm_failed(lay, arm) and not {"I1": lay.fused_done(arm), "I2": lay.fused_done(arm), "I3": lay.w114_done(arm),
                                     "I4": lay.export_done(arm), "I5": lay.export_done(arm), "I6": lay.h09_done(arm)}[step].exists():
        return "blocked"
    if step in ("I1", "I2"):
        return "skip" if lay.fused_done(arm).exists() else "run"
    if step == "I3":
        if lay.w114_done(arm).exists():
            return "skip"
        return "run" if lay.fused_done(arm).exists() else "blocked"
    if step in ("I4", "I5"):
        if lay.export_done(arm).exists():
            return "skip"
        return "run" if lay.w114_done(arm).exists() else "blocked"
    if lay.h09_done(arm).exists():
        return "skip"
    return "run" if lay.export_done(arm).exists() else "blocked"


def cmd_step_state(a):
    lay = lay_of(a)
    arms = [STEP_ARM[a.step]] if a.step in STEP_ARM else list(ARMS)
    print(" ".join(f"{arm}={step_state(lay, a.step, arm)}" for arm in arms))
    return 0


# ---------------------------------------------------------------- the exact commands (one source for the chain and the plan)
def command(lay, step, arm, gpy, base, stub=None):
    if step in ("I1", "I2"):
        tool = [gpy, stub, "fuse"] if stub else [gpy, "-m", "mlx_lm", "fuse"]
        return tool + ["--model", str(base), "--adapter-path", rel(lay.adapters[arm]), "--save-path", rel(lay.fused_part(arm))]
    if step in ("I4", "I5"):
        tool = [gpy, stub, "convert"] if stub else ["/usr/bin/time", "-l", gpy, "-m", "mlx_lm", "convert"]
        return tool + ["--hf-path", rel(lay.fused(arm)), "--mlx-path", rel(lay.export_part(arm)), "-q", "--q-bits", str(QBITS),
                       "--q-group-size", str(QGROUP), "--q-mode", QMODE]
    if step == "I6":
        tool = [gpy, stub, "answer"] if stub else [gpy, "scripts/m8_gen.py", "answer"]
        return tool + ["--model", rel(lay.export(arm)), "--base-tokenizer", str(base), "--input", rel(lay.gen16), "--out",
                       rel(lay.gen_out(arm)), "--limit", str(H09_PROMPTS), "--max-tokens", str(H09_MAX_TOKENS), "--batch",
                       str(H09_BATCH)]
    raise Refused(f"{step} runs no command")


def guard_args(lay, step, arm, hb):
    stall = ["--stall-min", str(STALL_MIN_GEN)] if step == "I6" else []        # G1's fuse ran with no stall limit
    return ["--log", rel(lay.log(step, arm)), "--heartbeat", rel(hb)] + stall + \
        ["--max-restarts", "0", "--other-retries", "0", "--name", f"{NAME}_e{lay.epochs}_{step.lower()}_{arm}"]


def cmd_command(a):
    lay = lay_of(a)
    try:
        base = a.base or read_base_done(lay.base_done)[1]
        c = command(lay, a.step, a.arm, a.gpy, base, a.stub_bin)
    except (Refused, OSError) as e:
        print(f"REFUSED: {e}", file=sys.stderr)
        return EXIT_INPUTS
    if a.guarded:
        c = [a.gpy, "scripts/run_guarded.py"] + guard_args(lay, a.step, a.arm, lay.hb) + ["--"] + c
    print(" ".join(c))
    return 0


def cmd_est(a):
    print(int(EST[a.step]))
    return 0


# ---------------------------------------------------------------- I1, I2: the fuse's record
def cmd_fuse_finish(a):
    lay = lay_of(a)
    arm = a.arm
    fused, part = lay.fused(arm), lay.fused_part(arm)
    if fused.exists() or not part.is_dir():
        print(f"SANITY FAILED: {rel(part)} is not a folder or {rel(fused)} exists", file=sys.stderr)
        return EXIT_SANITY
    try:
        st_weight_map(part)
    except (Refused, OSError, ValueError) as e:
        print(f"SANITY FAILED: the fused folder has no weights ({e})", file=sys.stderr)
        return EXIT_SANITY
    missing = [f for f in ("config.json", "tokenizer.json") if not (part / f).is_file()]
    if missing:
        print(f"SANITY FAILED: the fused folder lacks {', '.join(missing)}", file=sys.stderr)
        return EXIT_SANITY
    rec = read_json(lay.record) or {}
    ad = (rec.get("adapters") or {}).get(arm) or {}
    if not ad or sha_file(lay.adapters[arm] / "adapters.safetensors") != ad.get("sha256"):
        print(f"SANITY FAILED: the adapter {rel(lay.adapters[arm])} is not the one recorded at the start", file=sys.stderr)
        return EXIT_SANITY
    os.rename(part, fused)
    shas = weights_sha(fused)
    for k, v in shas.items():
        print(f"[fuse] {arm}: sha256 {k} {v}", flush=True)
    th, nf = tree_hash(fused)
    try:
        s0, s1 = dt.datetime.fromisoformat(a.start), dt.datetime.fromisoformat(a.end)
        wall = round((s1 - s0).total_seconds(), 1)
    except ValueError:
        wall = None
    out = {"done": True, "finished": iso(), "arm": arm, "what": WHAT[arm], "epochs": lay.epochs, "fused": rel(fused),
           "tree_hash": th, "files": nf, "bytes": sum(p.stat().st_size for p in fused.rglob("*") if p.is_file()),
           "weights_sha256": shas, "adapter": ad.get("path"), "adapter_sha256": ad.get("sha256"),
           "adapter_config_sha256": ad.get("config_sha256"), "night6_marker_sha256": rec.get("night6_marker_sha256"),
           "night6_step": ad.get("night6_step"), "base_revision": (rec.get("base") or {}).get("revision"),
           "base_shards_sha256": (rec.get("base") or {}).get("shards"), "wall_s": wall,
           "tool": "python -m mlx_lm fuse (work/m8/venv), no --dequantize (P-36), G1's command and flags",
           "versions": venv_versions(a.venv), "rehearsal": lay.rehearsal, "line": "I (B230)"}
    atomic_json(lay.fused_done(arm), out)
    print(f"[fuse] {arm}: {rel(fused)}: tree hash {th} ({nf} files), {len(shas)} weight files; record {rel(lay.fused_done(arm))}",
          flush=True)
    return 0


# ---------------------------------------------------------------- I3: W114 (1)
def cmd_w114(a):
    lay = lay_of(a)
    arm = a.arm
    if not lay.fused_done(arm).exists():
        print(f"SANITY FAILED: {rel(lay.fused_done(arm))} is missing", file=sys.stderr)
        return EXIT_SANITY
    fd = read_json(lay.fused_done(arm))
    th, _ = tree_hash(lay.fused(arm))
    if th != fd.get("tree_hash"):
        print(f"SANITY FAILED: {rel(lay.fused(arm))}'s tree hash {th} is not its record's {fd.get('tree_hash')}", file=sys.stderr)
        return EXIT_SANITY
    base = read_base_done(lay.base_done)[1]
    t0 = time.time()

    def say(s):
        print(f"[w114] {arm}: {s}", flush=True)
    try:
        res = w114_check(base, lay.adapters[arm], lay.fused(arm), None if lay.rehearsal else len(LORA["keys"]) * N_BLOCKS, say)
    except (Refused, OSError, ValueError, KeyError) as e:
        res = {"pass": False, "failures": [f"the check could not run: {type(e).__name__}: {e}"]}
    res.update({"arm": arm, "epochs": lay.epochs, "fused": rel(lay.fused(arm)), "fused_tree_hash": th,
                "adapter_sha256": fd.get("adapter_sha256"), "base_revision": BASE_REV if not lay.rehearsal else "rehearsal",
                "rule": "W114 (1): the fuse equals the fuse formula on all adapted tensors (within BF16 rounding, B224's method); all "
                        "other tensors byte-identical to the base; adapted count = keys x layers",
                "wall_s": round(time.time() - t0, 1), "finished": iso()})
    atomic_json(lay.w114(arm), res)
    summ = (f"adapted {res.get('adapted_checked')} of keys x layers {res.get('keys_x_layers')}, other identical "
            f"{res.get('other_identical')}, other differing {res.get('n_other_differs')}, dropped {res.get('base_dropped')}, "
            f"mlx-emulation mismatches {res.get('mismatch_vs_mlx_emulation_total')}, rel. error vs delta {res.get('rel_err_vs_delta')}")
    if res["pass"]:
        atomic_json(lay.w114_done(arm), {k: v for k, v in res.items() if k != "rows"})
        say(f"PASS: {summ}; {rel(lay.w114_done(arm))}")
        return 0
    say(f"FAILED: {'; '.join(res['failures'])}; {summ}; result {rel(lay.w114(arm))}")
    return EXIT_SANITY


# ---------------------------------------------------------------- I4, I5: the export's record
PEAK = re.compile(r"^\s*(\d+)\s+peak memory footprint\s*$")
MAXRSS = re.compile(r"^\s*(\d+)\s+maximum resident set size\s*$")


def peak_from_log(log, offset):
    """macOS /usr/bin/time -l's lines in the guard log after `offset`: (peak footprint GB, max RSS GB) of the convert process."""
    try:
        with open(log, "rb") as f:
            f.seek(int(offset))
            text = f.read().decode("utf-8", "replace")
    except (OSError, ValueError):
        return None, None
    pk = [int(m.group(1)) for l in text.splitlines() for m in [PEAK.match(l)] if m]
    rs = [int(m.group(1)) for l in text.splitlines() for m in [MAXRSS.match(l)] if m]
    return (round(pk[-1] / 1e9, 2) if pk else None), (round(rs[-1] / 1e9, 2) if rs else None)


def cmd_ptq_finish(a):
    lay = lay_of(a)
    arm = a.arm
    x, part = lay.export(arm), lay.export_part(arm)
    if x.exists() or not part.is_dir():
        print(f"SANITY FAILED: {rel(part)} is not a folder or {rel(x)} exists", file=sys.stderr)
        return EXIT_SANITY
    fd = read_json(lay.fused_done(arm)) or {}
    th, _ = tree_hash(lay.fused(arm))
    if th != fd.get("tree_hash"):
        print(f"SANITY FAILED: the source fuse's tree hash {th} is not its record's {fd.get('tree_hash')}", file=sys.stderr)
        return EXIT_SANITY
    try:
        st_weight_map(part)
        cfg = json.loads((part / "config.json").read_text())
    except (Refused, OSError, ValueError) as e:
        print(f"SANITY FAILED: the export has no weights or config ({e})", file=sys.stderr)
        return EXIT_SANITY
    os.rename(part, x)
    shas = weights_sha(x)
    xth, nf = tree_hash(x)
    pk, rss = peak_from_log(a.log, a.log_offset)
    try:
        wall = round((dt.datetime.fromisoformat(a.end) - dt.datetime.fromisoformat(a.start)).total_seconds(), 1)
    except ValueError:
        wall = None
    base = read_base_done(lay.base_done)[1]
    cmdline = " ".join(command(lay, "I4" if arm == "dpo" else "I5", arm, a.gpy, tilde(base), a.stub_bin))
    out = {"done": True, "finished": iso(), "arm": arm, "what": WHAT[arm], "epochs": lay.epochs, "export": rel(x),
           "tree_hash": xth, "files": nf, "bytes": sum(p.stat().st_size for p in x.rglob("*") if p.is_file()),
           "weights_sha256": shas, "quantization": cfg.get("quantization"),
           "source": {"fused": rel(lay.fused(arm)), "tree_hash": th, "weights_sha256": fd.get("weights_sha256"),
                      "record": rel(lay.fused_done(arm)), "record_sha256": sha_file(lay.fused_done(arm)),
                      "adapter_sha256": fd.get("adapter_sha256")},
           "w114": rel(lay.w114_done(arm)), "command": cmdline,
           "recipe": "P-36: mlx_lm convert -q --q-bits 4 --q-group-size 64 --q-mode affine on the fused BF16 checkpoint",
           "versions": venv_versions(a.venv), "wall_s": wall, "peak_memory_footprint_gb": pk, "max_rss_gb": rss,
           "peak_note": "macOS /usr/bin/time -l of the convert process (peak memory footprint; it counts the process's Metal "
                        "buffers, inferred)", "rehearsal": lay.rehearsal, "line": "I (B230)"}
    atomic_json(lay.export_done(arm), out)
    print(f"[ptq] {arm}: {rel(x)}: tree hash {xth} ({nf} files), {len(shas)} weight files, quantization {cfg.get('quantization')}, "
          f"wall {wall} s, peak footprint {pk} GB; record {rel(lay.export_done(arm))}", flush=True)
    return 0


# ---------------------------------------------------------------- I6: H-09
def h09_static(lay, arm):
    """-> (checks list of (name, ok, detail))."""
    x, f = lay.export(arm), lay.fused(arm)
    out = []
    try:
        cfg = json.loads((x / "config.json").read_text())
    except (OSError, ValueError) as e:
        return [("config", False, f"config.json unreadable ({e})")]
    q, qc = cfg.get("quantization"), cfg.get("quantization_config")
    out.append(("quantization block", q == QUANT_BLOCK and qc in (None, QUANT_BLOCK),
                f"quantization {q}, quantization_config {qc}; expected {QUANT_BLOCK}"))
    tok = []
    for name in sorted(set(TOKENIZER_FILES) | {p.name for p in f.iterdir() if p.name.startswith(("tokenizer", "special_tokens",
                                                                                                  "chat_template"))}):
        a, b = f / name, x / name
        ok = a.is_file() and b.is_file() and a.read_bytes() == b.read_bytes()
        tok.append((name, ok))
    out.append(("tokenizer files byte-identical to the fused checkpoint's", all(ok for _, ok in tok),
                ", ".join(f"{n} {'same' if ok else 'DIFFERS or missing'}" for n, ok in tok)))
    try:
        xw, fw = st_weight_map(x), st_weight_map(f)
        rx, rf = Reader(x), Reader(f)
        qmods = sorted(k[:-len(".scales")] for k in xw if k.endswith(".scales"))
        if lay.ref4.is_dir():
            ref = sorted(k[:-len(".scales")] for k in st_weight_map(lay.ref4) if k.endswith(".scales"))
            ref_name = rel(lay.ref4)
        else:
            ref, ref_name = None, f"the constant {QUANT_MODULES}"
        same_set = (qmods == ref) if ref is not None else (len(qmods) == QUANT_MODULES)
        if not lay.rehearsal and len(qmods) != QUANT_MODULES:
            same_set = False
        out.append(("quantized modules", same_set and bool(qmods),
                    f"{len(qmods)} quantized modules; the reference ({ref_name}) has {len(ref) if ref is not None else QUANT_MODULES}"
                    + ("" if ref is None else (", the same names" if qmods == ref else ", OTHER names"))))
        bad_q = [m for m in qmods if m + ".biases" not in xw or m + ".weight" not in xw or rx.info(m + ".weight")[0] != "U32"]
        out.append(("quantized triples", not bad_q, f"{len(bad_q)} modules lack weight (U32), scales or biases"
                    + (f" (first {bad_q[0]})" if bad_q else "")))
        plain = [k for k in xw if not k.endswith((".scales", ".biases")) and k[:-len(".weight")] not in set(qmods)]
        names_ok = set(k for k in xw if not k.endswith((".scales", ".biases"))) == set(fw)
        dt_bad = [k for k in plain if k not in fw or rx.info(k)[0] != rf.info(k)[0]]
        out.append(("tensor names", names_ok, "the export's weight names equal the fused checkpoint's" if names_ok else
                    "the export's weight names differ from the fused checkpoint's"))
        out.append(("non-quantized dtype (P-36: the fused checkpoint's)", not dt_bad,
                    f"{len(plain)} non-quantized tensors, {len(dt_bad)} at another dtype" + (f" (first {dt_bad[0]})" if dt_bad else "")))
    except (Refused, OSError, ValueError, KeyError) as e:
        out.append(("conversion", False, f"unreadable ({type(e).__name__}: {e})"))
    xd = read_json(lay.export_done(arm)) or {}
    fd = read_json(lay.fused_done(arm)) or {}
    out.append(("source pin", (xd.get("source") or {}).get("tree_hash") == fd.get("tree_hash") == tree_hash(f)[0],
                f"the export's source tree hash {(xd.get('source') or {}).get('tree_hash')}, the fuse's record {fd.get('tree_hash')}"))
    return out


def gen_totals(lay, arm):
    """The generation's .done totals (token counts only; the answer text is never read)."""
    d = read_json(str(lay.gen_out(arm)) + ".done")
    if not isinstance(d, dict):
        return False, "the generation's .done is missing", None
    ok = (d.get("items") == H09_PROMPTS and (d.get("gen_tokens") or 0) > 0 and d.get("empty") == 0 and d.get("temp") == 0
          and d.get("max_tokens") == H09_MAX_TOKENS and d.get("model") == portable(lay.export(arm)) and d.get("adapter") is None)
    det = (f"items {d.get('items')} of {H09_PROMPTS}, prompt tokens {d.get('prompt_tokens')}, generated tokens {d.get('gen_tokens')}, "
           f"empty {d.get('empty')}, truncated {d.get('truncated')} (at {d.get('max_tokens')}), temp {d.get('temp')}, batch "
           f"{d.get('batch')}, peak {d.get('peak_mem_gb')} GB, wall {d.get('wall_s')} s")
    return ok, det, d


def cmd_h09_static(a):
    lay = lay_of(a)
    checks = h09_static(lay, a.arm)
    for n, ok, det in checks:
        print(f"[h09] {a.arm}: {n}: {'ok' if ok else 'FAILED'}: {det}", flush=True)
    return 0 if all(ok for _, ok, _ in checks) else EXIT_SANITY


def cmd_h09_finish(a):
    lay = lay_of(a)
    arm = a.arm
    checks = h09_static(lay, arm)
    gok, gdet, g = gen_totals(lay, arm)
    checks.append(("load and a short greedy generation (scripts/m8_gen.py answer: RE's template against the base tokenizer, the "
                   "stop token, thinking off, greedy)", gok, gdet))
    res = {"pass": all(ok for _, ok, _ in checks), "arm": arm, "epochs": lay.epochs, "export": rel(lay.export(arm)),
           "export_record_sha256": sha_file(lay.export_done(arm)) if lay.export_done(arm).exists() else None,
           "checks": [{"check": n, "ok": ok, "detail": d} for n, ok, d in checks], "generation": g,
           "not_checked": ["RE's full max_tokens (2,048): the smoke generation stops at 64 tokens; serving at 2,048 is line J's",
                           "the server path (oMLX): no request is sent in line I",
                           "H-11 / P-22 (fake quantization of the fused weight against the export): before QAT, on the final "
                           "checkpoint; not in line I",
                           "8-bit and 2-bit exports: the final checkpoint's (freeze 1.4)"],
           "finished": iso()}
    atomic_json(lay.h09(arm), res)
    for c in res["checks"]:
        print(f"[h09] {arm}: {c['check'][:60]}: {'ok' if c['ok'] else 'FAILED'}: {c['detail']}", flush=True)
    if res["pass"]:
        atomic_json(lay.h09_done(arm), res)
        print(f"[h09] {arm}: PASS; {rel(lay.h09_done(arm))}", flush=True)
        return 0
    print(f"[h09] {arm}: FAILED; result {rel(lay.h09(arm))}", flush=True)
    return EXIT_SANITY


# ---------------------------------------------------------------- the clock (W105), our own jobs, the lock (copied from night 5)
class Clock:
    def __init__(self, fake=None, speed=1.0):
        self.fake = dt.datetime.fromisoformat(fake).astimezone(MT.TZ) if fake else None
        self.speed, self.m0 = float(speed), time.monotonic()

    def now(self):
        if self.fake is None:
            return dt.datetime.now(MT.TZ)
        return self.fake + dt.timedelta(seconds=(time.monotonic() - self.m0) * self.speed)


def morning(night_start):
    return MT.Cutoff((7, 0), MT.parse_hhmm(night_start))


def at(t, hm):
    return t.replace(hour=hm[0], minute=hm[1], second=0, microsecond=0)


def clock_gate(now, night_start, est_s):
    if not morning(night_start).blocked(now):
        return True, f"[07:00] {now:%H:%M} Europe/Berlin: outside 07:00 to {night_start}; the run may start"
    end = now + dt.timedelta(seconds=est_s)
    if end <= at(now, TEN):
        return True, (f"[07:00] {now:%H:%M}: after 07:00, but the run's estimate ({est_s / 60:.0f} min) ends {end:%H:%M}, by 10:00 "
                      "(W105): it may start; SIGTERM to its guard at 10:00 if it still runs")
    return False, (f"STOP (exit 5): it is {now:%H:%M} Europe/Berlin, after 07:00 (W105), and the run's estimate ({est_s / 60:.0f} min) "
                   f"ends {end:%H:%M}, after 10:00; nothing new is started; a rerun resumes")


def cmd_clock_gate(a):
    ok, line = clock_gate(Clock(a.fake_now).now(), a.night_start, a.est_s)
    print(line, flush=True)
    return 0 if ok else EXIT_CUTOFF


def other_jobs(a):
    if a.stub_others is not None:
        return [l for l in a.stub_others.split(";") if l]
    r = subprocess.run(["pgrep", "-fl", N3.OTHER_JOB_PATTERN], capture_output=True, text=True, timeout=30)
    mine = {str(os.getpid()), str(os.getppid())}
    return [tilde(l)[:120] for l in r.stdout.splitlines() if l.split(None, 1)[0] not in mine]


def cmd_others(a):
    waited = 0
    while True:
        jobs = other_jobs(a)
        if not jobs:
            print("[jobs] no other guarded job, trainer, teacher or generation job runs", flush=True)
            return 0
        if waited >= a.wait_min:
            print(f"REFUSED: another job still runs after {a.wait_min:g} min ({jobs[0]}); this chain does not start next to it",
                  file=sys.stderr, flush=True)
            return EXIT_REFUSED
        print(f"[jobs] another job runs ({jobs[0]}): waiting, minute {waited + 1} of {a.wait_min:g}", flush=True)
        waited += 1
        if not a.no_sleep:
            time.sleep(60)


def cmd_lock(a):
    f = Path(a.file)
    if a.action == "acquire":
        f.parent.mkdir(parents=True, exist_ok=True)
        for _ in range(2):
            try:
                fd = os.open(f, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
            except FileExistsError:
                try:
                    old = int(f.read_text().split()[0])
                    os.kill(old, 0)
                    alive = True
                except (ValueError, IndexError, OSError):
                    alive = False
                if alive:
                    print(f"REFUSED: another line I chain runs (pid {old}, lock {tilde(f)}); nothing started", file=sys.stderr)
                    return EXIT_REFUSED
                f.unlink()
                print(f"[lock] a stale lock of a finished chain was removed ({tilde(f)})")
                continue
            with os.fdopen(fd, "w") as fh:
                fh.write(f"{a.pid} {iso()}\n")
            print(f"[lock] taken by pid {a.pid}: {tilde(f)}")
            return 0
        return EXIT_REFUSED
    try:
        if f.exists() and f.read_text().split()[0] == str(a.pid):
            f.unlink()
    except OSError:
        pass
    return 0


def cmd_watch(a):
    """Runs the guard (the command after `--`) as a child; repeats its item, GUARD and error lines in --chain-log. W105: at 07:00
    (07:00 to --night-start) the run continues if its planned end is by 10:00, else SIGTERM to the GUARD; a run that continues, or
    one that started after 07:00, gets SIGTERM at 10:00. A run past --max-s (the hang cap: the fuse and convert print almost
    nothing, so the guard has no stall limit for them, as G1) gets SIGTERM. Never SIGKILL, never the job itself.
    Exit: the guard's code; 5 when the clock stopped it; 1 at the hang cap; 143 when this process was signalled."""
    cmd = a.cmd[1:] if a.cmd[:1] == ["--"] else a.cmd
    if not cmd:
        print("watch: no command", file=sys.stderr)
        return EXIT_REFUSED
    clock = Clock(a.fake_now, a.clock_speed)
    win = morning(a.night_start)
    chain_log = Path(a.chain_log)
    state = {"signalled": False}

    def say(msg):
        line = f"[{NAME} {dt.datetime.now():%H:%M:%S}] {a.step}: {msg}"
        print(line, flush=True)
        with chain_log.open("a") as fh:
            fh.write(line + "\n")
    log = Path(a.log)
    log.parent.mkdir(parents=True, exist_ok=True)
    pos = log.stat().st_size if log.exists() else 0
    t0 = clock.now()
    m0 = time.monotonic()
    child = subprocess.Popen(cmd)
    say(f"guard pid {child.pid} started (log {tilde(log)}; planned {a.est_s / 60:.0f} min; hang cap {a.max_s / 60:.0f} min)")

    def on_signal(signum, _f):
        state["signalled"] = True
    signal.signal(signal.SIGTERM, on_signal)
    signal.signal(signal.SIGINT, on_signal)
    show = ("item ", "batch ", "gen ", "GUARD:", "refused", "REFUSED", "nothing to do", "Loading", "[INFO]", "error", "Error",
            "Traceback")

    def drain():
        nonlocal pos
        if not log.exists():
            return
        with log.open("rb") as fh:
            fh.seek(pos)
            chunk = fh.read()
        cut = chunk.rfind(b"\n") + 1
        pos += cut
        for line in chunk[:cut].decode("utf-8", "replace").splitlines():
            s = line.split("\r")[-1].lstrip()
            if s.startswith(show):
                say(tilde(s)[:300])
    deadline, decided = None, False
    if win.blocked(t0):
        deadline, decided = at(t0, TEN), True
    sent, code = None, None
    while child.poll() is None:
        drain()
        n = clock.now()
        reason = None
        if state["signalled"]:
            reason = "this chain was signalled"
        elif (time.monotonic() - m0) * a.clock_speed > a.max_s:
            reason, code = f"the hang cap ({a.max_s / 60:.0f} min; planned {a.est_s / 60:.0f} min)", EXIT_FAILED
        elif not decided and win.blocked(n):
            decided = True
            end = t0 + dt.timedelta(seconds=a.est_s)
            if end <= at(n, TEN):
                deadline = at(n, TEN)
                say(f"07:00 (W105): the run's planned end {end:%H:%M} is by 10:00: it continues; SIGTERM to its guard at 10:00")
            else:
                reason = f"the 07:00 rule (W105: its planned end {end:%Y-%m-%d %H:%M} is after 10:00)"
        elif deadline is not None and n >= deadline:
            reason = "10:00 (W105: the run was allowed past 07:00 until 10:00)"
        if reason and sent is None:
            sent = reason
            say(f"{reason}: SIGTERM to the guard (pid {child.pid}); the job is not signalled by this chain")
            child.send_signal(signal.SIGTERM)
        time.sleep(a.poll)
    rc = child.wait()
    drain()
    say(f"guard exited {rc}")
    if state["signalled"]:
        return 143
    if code is not None:
        return code
    if sent:
        return EXIT_CUTOFF
    return rc


# ---------------------------------------------------------------- records
def cmd_step_record(a):
    rec = {"step": a.step, "state": a.state, "start": a.start, "end": a.end, "rc": a.rc, "note": a.note}
    if a.counts:
        rec.update(json.loads(a.counts))
    f = Path(a.file)
    f.parent.mkdir(parents=True, exist_ok=True)
    with f.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(rec, sort_keys=True) + "\n")
    return 0


def cmd_status(a):
    atomic_json(a.file, {"ts": iso(), "phase": f"M8 line I: the fuses and 4-bit exports of night 6's DPO and control (E = "
                                                f"{a.epochs}; scripts/m8_line_i.sh, B230)", "kind": "job", "state": a.state,
                         "needs_human": a.needs_human == "yes", "note": a.note})
    return 0


def arms_summary(lay):
    out = {}
    for arm in ARMS:
        bf = lay.fused_done(arm).exists() and lay.w114_done(arm).exists()
        q4 = lay.export_done(arm).exists() and lay.h09_done(arm).exists()
        fl = read_json(lay.failed(arm)) if lay.failed(arm).exists() else None
        out[arm] = {"what": WHAT[arm],
                    "bf16": {"path": rel(lay.fused(arm)), "record": rel(lay.fused_done(arm)), "w114": rel(lay.w114_done(arm)),
                             "record_sha256": sha_file(lay.fused_done(arm)) if lay.fused_done(arm).exists() else None,
                             "ready": bf},
                    "q4": {"path": rel(lay.export(arm)), "record": rel(lay.export_done(arm)), "h09": rel(lay.h09_done(arm)),
                           "record_sha256": sha_file(lay.export_done(arm)) if lay.export_done(arm).exists() else None,
                           "ready": q4},
                    "failed": fl}
    return out


def cmd_marker(a):
    lay = lay_of(a)
    rec = read_json(lay.record) or {}
    arms = arms_summary(lay)
    mk = {"done": True, "finished": iso(), "epochs": lay.epochs, "rehearsal": lay.rehearsal,
          "record_sha256": sha_file(lay.record) if lay.record.exists() else None,
          "night6_marker_sha256": rec.get("night6_marker_sha256"), "arms": arms,
          "line_j_arms": {"DPO-BF16": arms["dpo"]["bf16"]["ready"], "control-BF16": arms["ctl"]["bf16"]["ready"],
                          "DPO-4": arms["dpo"]["q4"]["ready"], "control-4": arms["ctl"]["q4"]["ready"]},
          "rule": "an arm is ready for line J when its record and its check marker both exist: BF16 = fused/<arm>_e<E>.done and "
                  "line_i/w114_<arm>_e<E>.done; 4-bit = exports/<arm>_e<E>-4bit.done and line_i/h09_<arm>_e<E>.done",
          "p12": "P-12 is not rerun for these fuses (B230 ruling 2); W114 (1)'s CPU check replaces it here"}
    atomic_json(lay.marker, mk)
    print(f"[marker] {rel(lay.marker)}: " + ", ".join(f"{k} {'ready' if v else 'NOT ready'}" for k, v in mk["line_j_arms"].items()))
    return 0 if all(mk["line_j_arms"].values()) else EXIT_SANITY


# ---------------------------------------------------------------- the plan (the dry run)
def cmd_plan(a):
    lay = lay_of(a)

    def p(s):
        print("[plan] " + s, flush=True)
    E = lay.epochs
    p(f"M8 line I (B230), E = {E}: I1 fuse DPO, I2 fuse the control, I3 W114 (1) on both, I4 PTQ-4 DPO, I5 PTQ-4 the control, I6 "
      "H-09 on both; nothing is run and nothing is written")
    p(f"night start {a.night_start} (fixed for the night; W106); the Studio until 07:00 (W105), a step that cannot end by 10:00 does "
      "not start after 07:00; the cutoff (night 2's cutoff-check) closes 07:55 to the night's start")
    pending = None
    try:
        lines, facts = prep(a, write=False)
        for l in lines:
            print(l, flush=True)
        base = tilde(facts["snap"])
    except Pending as e:
        pending = e
        p(f"{e}; the real start exits 4 until it is there; the commands below use the paths it will check")
        try:
            base = tilde(read_base_done(lay.base_done)[1])
        except (OSError, Refused):
            base = f"<the base snapshot of {rel(lay.base_done)}>"
    except (Refused, OSError, ValueError, KeyError) as e:
        print(f"REFUSED: {tilde(e)}", file=sys.stderr, flush=True)
        return EXIT_INPUTS
    p(f"gates before every guarded run: 1 cutoff; 2 the 07:00 rule; 3 our own jobs (none; waits {a.others_wait_min:g} min, then exit "
      f"2); 4 .venv/bin/python scripts/m8_night3_lib.py train-gate --need-free-gib {ROOM_GIB:.0f} (W2: no active or waiting request, "
      "waits 10 min, then exit 2; room = memory_pressure free minus every loaded model >= 150 GiB, freeze 7.1; swap < 1 GB); the "
      "chain loads and unloads nothing on the server and sends it no request (W84's pre-step is the launcher's)")
    stub = a.stub_bin
    tot = 0
    for step in STEPS:
        arms = [STEP_ARM[step]] if step in STEP_ARM else list(ARMS)
        e = EST[step]
        tot += e
        p(f"{step} (planned {e / 60:.0f} min; inferred): " + ", ".join(f"{arm} {step_state(lay, step, arm)}" for arm in arms))
        for arm in arms:
            if step == "I3":
                p(f"   {arm}: .venv/bin/python scripts/m8_line_i_lib.py w114 --arm {arm} --epochs {E} (CPU, numpy; no guard, no "
                  f"model) -> {rel(lay.w114(arm))}; pass: {rel(lay.w114_done(arm))}; fail: {rel(lay.failed(arm))}, the other arm "
                  "goes on")
                continue
            c = command(lay, step, arm, a.gpy, base, stub)
            g = guard_args(lay, step, arm, lay.hb)
            if step == "I6":
                p(f"   {arm}: .venv/bin/python scripts/m8_line_i_lib.py h09-static --arm {arm} --epochs {E} (CPU), then")
            p(f"   {arm}: {a.gpy} scripts/run_guarded.py {' '.join(g)} -- {' '.join(c)}")
            if step in ("I1", "I2"):
                p(f"   then: fuse-finish: rename {rel(lay.fused_part(arm))} -> {rel(lay.fused(arm))}; record {rel(lay.fused_done(arm))} "
                  "(tree hash, weight sha256, the adapter's and night 6's sha256)")
            elif step in ("I4", "I5"):
                p(f"   then: ptq-finish: rename {rel(lay.export_part(arm))} -> {rel(lay.export(arm))}; record {rel(lay.export_done(arm))} "
                  "(the source fuse's tree hash and sha256, the command, mlx and mlx-lm versions, wall time, peak memory)")
            else:
                p(f"   then: h09-finish -> {rel(lay.h09(arm))}; pass: {rel(lay.h09_done(arm))}")
    p(f"planned total {tot / 60:.0f} min (inferred; measured: G1's fuse 15 s, B106's PTQ-4 about 1 min)")
    p(f"marker {rel(lay.marker)} (both arms' states and line J's four arms); steps {rel(lay.steps_file)}; lock {rel(lay.lock)}; "
      f"ledger {rel(lay.ledger)} (one row per guarded run); HEARTBEAT {rel(lay.hb)}; status {rel(lay.status)}")
    if pending is not None:
        return 0 if a.pending_ok else EXIT_NOT_STARTED
    return 0


# ---------------------------------------------------------------- the end notice (totals only)
def notice_subject(epochs):
    return f"M8 line I, E = {epochs}: fuses and 4-bit exports of DPO and the control exited"


def cmd_notice(a):
    if a.subject:
        print(notice_subject(a.epochs))
        return 0
    lay = Layout(a.root, a.epochs)
    launch_log = Path(a.launch_log) if a.launch_log else (Path(a.root) / "line_i_launch.log" if a.root else
                                                          Path("runs/m8/logs/m8_line_i_launch.log"))
    steps = []
    if lay.steps_file.exists():
        steps = [json.loads(l) for l in lay.steps_file.read_text().splitlines() if l.strip()]
    hours, total = 0.0, 0.0
    if lay.ledger.exists():
        for l in lay.ledger.read_text().splitlines():
            c = [x.strip() for x in l.strip().strip("|").split("|")]
            if len(c) >= 6 and re.fullmatch(r"\d{4}-\d\d-\d\d", c[0]):
                try:
                    h = float(c[3])
                except ValueError:
                    continue
                total += h
                if c[4].startswith(f"line I e{lay.epochs} "):
                    hours += h
    parts = []
    last = {}
    for s in steps:
        last[s["step"]] = s
    for st in STEPS:
        s = last.get(st)
        parts.append(f"{st}: " + (f"{s.get('state')} at {str(s.get('end', ''))[11:16]} (rc {s.get('rc')})" +
                                  (f"; {str(s.get('note'))[:120]}" if s.get("note") else "") if s else "not reached"))
    arms = arms_summary(lay)
    for arm in ARMS:
        v = arms[arm]
        w = read_json(lay.w114(arm)) or {}
        x = read_json(lay.export_done(arm)) or {}
        h = read_json(lay.h09(arm)) or {}
        g = h.get("generation") or {}
        parts.append(f"{arm}: BF16 {'ready' if v['bf16']['ready'] else 'NOT ready'} (W114 (1) "
                     f"{'pass' if w.get('pass') else ('FAILED' if w else 'not run')}"
                     + (f", adapted {w.get('adapted_checked')}, other identical {w.get('other_identical')}" if w else "") + "); "
                     f"4-bit {'ready' if v['q4']['ready'] else 'NOT ready'} (H-09 "
                     f"{'pass' if h.get('pass') else ('FAILED' if h else 'not run')}"
                     + (f", generated tokens {g.get('gen_tokens')}" if g else "")
                     + (f"; export wall {x.get('wall_s')} s, peak {x.get('peak_memory_footprint_gb')} GB" if x else "") + ")"
                     + (f"; FAILED at {v['failed'].get('step')}: {str(v['failed'].get('reason'))[:120]}" if v["failed"] else ""))
    stt = read_json(lay.status) or {}
    if lay.marker.exists():
        state = f"marker {lay.marker.name} written"
    else:
        ll = ""
        if launch_log.exists():
            lines = [l for l in launch_log.read_text(errors="replace").splitlines() if l.strip()]
            ll = lines[-1][:200] if lines else ""
        state = (f"STOPPED without the marker: status {stt.get('state', '?')}, needs_human {stt.get('needs_human', '?')}: "
                 f"{str(stt.get('note', ''))[:200]}" + (f"; launcher: {ll}" if ll else ""))
    print(f"M8 line I, E = {lay.epochs} (B230: the fuses and 4-bit exports of night 6's DPO and control) exited ({state}). "
          + "; ".join(parts) + f". Line I: {hours:.2f} Studio h; M8 ledger total {total:.2f} h of the {CAP:.0f} h cap. Automatic "
          "notice from the chain's own records (token counts only); the conductor's checked report follows.")
    return 0


# ---------------------------------------------------------------- the command line
def build_parser():
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    sub = ap.add_subparsers(dest="cmd", required=True)

    def add(name, fn, layout=True):
        p = sub.add_parser(name)
        p.set_defaults(fn=fn)
        if layout:
            p.add_argument("--epochs", type=int, required=True)
            p.add_argument("--work", default=None)
            p.add_argument("--dpo-adapter", default=None)
            p.add_argument("--ctl-adapter", default=None)
        return p
    p = add("prep", cmd_prep)
    p.add_argument("--write", action="store_true")
    p.add_argument("--hash-base", action="store_true")
    p.add_argument("--pending-ok", action="store_true")
    p.add_argument("--print-base", action="store_true")
    p.add_argument("--dpo-adapter-sha256", default=None)
    p.add_argument("--ctl-adapter-sha256", default=None)
    p = add("arm-state", cmd_arm_state)
    p.add_argument("--arm", required=True, choices=ARMS)
    p = add("arm-fail", cmd_arm_fail)
    p.add_argument("--arm", required=True, choices=ARMS)
    p.add_argument("--step", required=True)
    p.add_argument("--reason", required=True)
    p = add("step-state", cmd_step_state)
    p.add_argument("--step", required=True, choices=STEPS)
    p = add("command", cmd_command)
    p.add_argument("--step", required=True, choices=("I1", "I2", "I4", "I5", "I6"))
    p.add_argument("--arm", required=True, choices=ARMS)
    p.add_argument("--gpy", default="work/m8/venv/bin/python")
    p.add_argument("--stub-bin", default=None)
    p.add_argument("--base", default=None)
    p.add_argument("--guarded", action="store_true")
    p = add("est", cmd_est, layout=False)
    p.add_argument("--step", required=True, choices=STEPS)
    for name, fn in (("fuse-finish", cmd_fuse_finish), ("ptq-finish", cmd_ptq_finish)):
        p = add(name, fn)
        p.add_argument("--arm", required=True, choices=ARMS)
        p.add_argument("--start", required=True)
        p.add_argument("--end", required=True)
        p.add_argument("--venv", default="work/m8/venv")
        if name == "ptq-finish":
            p.add_argument("--log", required=True)
            p.add_argument("--log-offset", type=int, default=0)
            p.add_argument("--gpy", default="work/m8/venv/bin/python")
            p.add_argument("--stub-bin", default=None)
    for name, fn in (("w114", cmd_w114), ("h09-static", cmd_h09_static), ("h09-finish", cmd_h09_finish)):
        p = add(name, fn)
        p.add_argument("--arm", required=True, choices=ARMS)
    p = add("clock-gate", cmd_clock_gate, layout=False)
    p.add_argument("--night-start", required=True)
    p.add_argument("--est-s", type=float, required=True)
    p.add_argument("--fake-now", default=None)
    p = add("others", cmd_others, layout=False)
    p.add_argument("--wait-min", type=float, default=60.0)
    p.add_argument("--stub-others", default=None)
    p.add_argument("--no-sleep", action="store_true")
    p = add("lock", cmd_lock, layout=False)
    p.add_argument("action", choices=("acquire", "release"))
    p.add_argument("--file", required=True)
    p.add_argument("--pid", type=int, required=True)
    p = add("watch", cmd_watch, layout=False)
    p.add_argument("--step", required=True)
    p.add_argument("--log", required=True)
    p.add_argument("--chain-log", required=True)
    p.add_argument("--night-start", required=True)
    p.add_argument("--est-s", type=float, required=True)
    p.add_argument("--max-s", type=float, required=True)
    p.add_argument("--poll", type=float, default=10.0)
    p.add_argument("--fake-now", default=None)
    p.add_argument("--clock-speed", type=float, default=1.0)
    p.add_argument("cmd", nargs=argparse.REMAINDER)
    p = add("step-record", cmd_step_record, layout=False)
    for k in ("--file", "--step", "--state", "--start", "--end"):
        p.add_argument(k, required=True)
    p.add_argument("--rc", type=int, required=True)
    p.add_argument("--counts", default=None)
    p.add_argument("--note", default="")
    p = add("status", cmd_status, layout=False)
    p.add_argument("--file", required=True)
    p.add_argument("--state", required=True)
    p.add_argument("--needs-human", default="no")
    p.add_argument("--note", required=True)
    p.add_argument("--epochs", type=int, required=True)
    p = add("marker", cmd_marker)
    p = add("plan", cmd_plan)
    p.add_argument("--night-start", required=True)
    p.add_argument("--others-wait-min", type=float, default=60.0)
    p.add_argument("--gpy", default="work/m8/venv/bin/python")
    p.add_argument("--stub-bin", default=None)
    p.add_argument("--pending-ok", action="store_true")
    p.add_argument("--hash-base", action="store_true")
    p.add_argument("--dpo-adapter-sha256", default=None)
    p.add_argument("--ctl-adapter-sha256", default=None)
    p = add("notice", cmd_notice, layout=False)
    p.add_argument("--epochs", type=int, required=True)
    p.add_argument("--root", default=None)
    p.add_argument("--launch-log", default=None)
    p.add_argument("--subject", action="store_true")
    return ap


def main(argv=None):
    a = build_parser().parse_args(argv)
    if IMPORT_ERROR is not None:
        print(f"REFUSED: {IMPORT_ERROR}: run with .venv/bin/python", file=sys.stderr)
        return EXIT_INPUTS
    try:
        return a.fn(a)
    except Refused as e:
        print(f"REFUSED: {tilde(e)}", file=sys.stderr)
        return EXIT_INPUTS


if __name__ == "__main__":
    sys.exit(main())
