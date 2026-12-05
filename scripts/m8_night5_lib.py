#!/usr/bin/env python3
"""M8 (KAF-5) B223: the helpers of scripts/m8_night5.sh, night 5's chain for the fit plan's line H: DPO (H1) and its matched control
(H2), both from LoRA's final SFT adapter, in the pinned mlx-lm-lora fork (work/m8/mlx-lm-lora at 9959098). CPU only: no model, no mlx,
no server request (the server and memory gate is night 3's `train-gate`, which the chain calls itself). scripts/m8_night3_lib.py,
m8_night2_lib.py, m8_teacher.py and m8_pref_ckpt.py are imported unchanged; nothing here writes outside the chain's own folder.

The inputs are arguments, each pinned (exit 6 when a pin differs or a row is wrong; exit 4 when an earlier step's output is missing):
  the DPO file (kaf5_prerendered_v1, scripts/m8_pref_render.py's format) and its sha256; the control rows file (the same format, the same
  ids in the same order, the same prompt and chosen sequence per row: the control trains on exactly the DPO pairs' chosen answers,
  RULINGS 13; B222's control/train.jsonl, read by the fork's train_mode sft, never control/sft_rows.jsonl: the conductor's ruling)
  and its sha256; B222's MANIFEST.json (its own sha256 optional): n is its counts.dpo_pairs, equal to the DPO file's line count, and
  both pins must be the sha256 its outputs_sha256 records for dpo/train.jsonl and control/train.jsonl (the conductor's ruling, 2 Dec).
  The DPO and control files of B222's assemble are byte-identical, so both pins are the same value.
  From earlier steps: LoRA's final adapter work/m8/sft/runs/lora/adapter/ with train.done (steps 27, LoRA's config hash, the adapter's
  sha256), its 240 tensors and 28,672,000 elements read from the safetensors header; G1's fused checkpoint work/m8/fused/sft_lora with
  sft_lora.done (its tree hash recomputed; the adapter, adapter config and train.done sha256 it records equal the start adapter's;
  the base revision base_download.done's) and P-12's merge parity passed (work/m8/parity/p12.done; p12.failed refuses).
  B225, the ruled path past a failed P-12: with --p12-ruling F --p12-ruling-sha256 S, when p12.failed exists, F's sha256 is S and one
  of F's lines (stripped) is exactly `P-12 RULING: proceed for G3 and DPO; exports wait`, the fused reference is accepted without
  p12.done; the ruling (path, sha256, p12.failed's sha256) goes into record.json's `earlier`, the prep lines, the marker and the notice.
  Nothing here writes p12.done or removes p12.failed. Without both options, with another sha256 or without the line: refused, as
  before. Any export stays blocked: none exists in this chain (line I's fuses and exports are later work).
Everything else is derived from the DPO file: n (a multiple of 8, at least 16), iters n, n / 8 optimiser steps, the schedule (P-52),
save_every and steps_per_report (P-55's constraint), and the four YAMLs (start and resume, DPO and control).

B229, night 6 (the Owner's item 63): --epochs E (1, 2 or 3; default 1) on every subcommand that takes --work. E = 1 is night 5
exactly (the same YAML bytes, paths, records and texts). E = 2 or 3 reruns DPO and its matched control from LoRA's final SFT adapter
(a fresh run, not a continuation of night 5) over the same pinned pairs with E passes: iters E x n, S = E x n / 8 updates, P-52's
form over S (warmup 1 from 1e-5, cosine from 2e-5 over S - 1 to 2e-6), save_every 8 (every update), everything else as night 5.
Everything of E > 1 is under work/m8/night6/ (YAMLs, data copies, runs, record, steps, sessions, lock night6.lock), the marker
work/m8/night6.done, the logs runs/m8/logs/m8_night6*; the step labels carry E (H1e3, H2e3). The row order of every update is
computed with the fork's own EpochSampler (sampling.py at 9959098, loaded from its source with mlx stubbed; numpy only) and checked
(each epoch covers every row once, no row twice in an update, the order is a function of seed, row count and batch only, so DPO and
the control draw the same rows; epoch 1 is night 5's order); it goes into record.json. An existing night6.done is refused (exit 6).

Subcommands (exit 0 ok, 2 refused at a gate, 3 a sanity check failed, 4 an earlier step's output is missing, 5 the clock, 6 inputs):
  prep        --dpo F --dpo-sha256 S --control F --control-sha256 S --manifest F [--manifest-sha256 S] [--work DIR] [--write]
              [--pending-ok] [--no-fork-pin] [--show-yaml]   the pins, the derived values, the YAMLs and data copies (written with --write)
  state       --step H1|H2 [--work DIR]                  trained | resume DIR IT | start
  est         --step H1|H2 [--from-it K] [--work DIR]    the planned seconds (measured rates; inferred)
  clock-gate  --night-start HH:MM --est-s S [--fake-now ISO]   W105's 07:00 rule before a run (exit 5 = closed)
  others      [--wait-min N] [--stub-others 'a;b']       no other guarded job, trainer, teacher or generation job (exit 2)
  lock        acquire|release --file F --pid P
  watch       --step S --log F --chain-log F --night-start HH:MM --est-s S --total N --start-it K ... -- GUARD CMD
  guard-args  --step S --log F --heartbeat F
  preflight   --step H1|H2 --tokenizer DIR [--work DIR]  the fork's own row check with the base tokenizer, before any load (exit 6)
  check       --step S [--work DIR]                       the sanity checks after a run (exit 3)
  finish-step --step S [--work DIR] [--rehearsal yes|no]  the step's .done with tokens, wall time and peak memory
  session     --step S --start ISO --end ISO --rc N [--work DIR]   one guarded session (wall time)
  step-record --file F --step S --state S --start ISO --end ISO --rc N [--counts JSON] [--note T]
  status      --file F --state S --needs-human yes|no --note T
  marker      --file F [--work DIR] [--rehearsal yes|no]
  plan        (prep's arguments) --night-start HH:MM ...  the dry run: every command, gate, estimate and path; nothing written
  notice      [--root DIR] [--launch-log F] [--subject]   the end notice for LLM PM (totals only); --subject: its subject only
Every subcommand takes --epochs E (B229; 1 by default: night 5).
"""
import argparse
import ast
import datetime as dt
import hashlib
import json
import math
import os
import re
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

import m8_pref_ckpt as PC       # noqa: E402  the newest complete fork checkpoint (H-30), unchanged; stdlib only
import yaml                     # noqa: E402
try:
    import m8_night3_lib as N3  # noqa: E402  night 3's helpers (train-gate, guard flags, other-job pattern), unchanged
    import m8_night2_lib as N2  # noqa: E402  the ledger, the cutoff, tree-hash's rule, unchanged
    import m8_teacher as MT     # noqa: E402  Cutoff, parse_hhmm and TZ only
    IMPORT_ERROR = None
except ImportError as _e:       # the trainer's venv (work/m8/venv) has no httpx, which m8_teacher's imports need: only `preflight`
    N3 = N2 = MT = None         # runs there (main() refuses every other subcommand)
    IMPORT_ERROR = _e

NAME = "m8_night5"
EXIT_FAILED, EXIT_REFUSED, EXIT_SANITY, EXIT_NOT_STARTED, EXIT_CUTOFF, EXIT_INPUTS = 1, 2, 3, 4, 5, 6
FORMAT = "kaf5_prerendered_v1"
THINK = "<|think|>"

# ---- freeze 4.2 (FIXED or as written; the optimiser row R7 is OPEN: the freeze's proposal is written, for the conductor's ruling)
FORK_COMMIT = "9959098"                     # P-47: the fork at 9959098 (B125b)
ACCUM, MICROBATCH, MAX_SEQ, SEED = 8, 1, 8192, 0
BETA, LOSS_TYPE = 0.1, "sigmoid"            # P-51, the pin's CONFIG_DEFAULTS written explicitly
DELTA, RECURRENCE_CHUNK = 50.0, 64          # the fork's values, written so that no default is relied on (unused by these modes)
PEAK_LR, WARMUP_STEPS, WARMUP_INIT = 2.0e-5, 1, 1.0e-5      # P-52
END_LR = 2.0e-6                             # 10 % of the peak, written as a literal (2e-5 * 0.1 is 2.0000000000000003e-06)
SAVE_EVERY = 16                             # P-55: 16 iters = 2 optimiser steps
REPORT_EVERY = 1                            # a report line per pair; P-55's constraint: save_every is a multiple of it
OPTIMIZER = "adam"
OPTIMIZER_CONFIG = {"adam": {"betas": [0.9, 0.999], "eps": 1.0e-8, "bias_correction": False}}   # R7, the freeze's proposal
LORA = {"rank": 16, "scale": 2.0, "dropout": 0.0, "keys": ["self_attn.q_proj", "self_attn.o_proj"]}   # P-48, repeated (B95)
NUM_LAYERS, N_BLOCKS = -1, 60
TRAINABLE = 28_672_000                      # B100; 240 tensors, rank 16, q_proj and o_proj in 60 blocks
SFT_STEPS = 27                              # H-28: LoRA's final adapter is step 27
LORA_CONFIG_SHA = "131fc8c8f00754543fa085a67e335f112207f02899a2f490ece284c899e23d5f"   # night 3's record, arm lora (W102)
MIN_PAIRS = 16                              # 2 optimiser steps: 1 warmup + at least 1 cosine step (cosine_decay refuses 0 steps)

# ---- rates (inferred estimates from measured rates) and the gates
RATE = {"H1": 126.0, "H2": 60.0}            # DPO 126 s a pair (probe 2, B107); the control 50 to 60 s (freeze 4.2's figure, the top)
RATE_LOW = {"H1": 126.0, "H2": 50.0}
LOAD_S = {"H1": 120.0, "H2": 60.0}          # the loads and setup, a margin: B107's DPO step took 525 s for 4 pairs at 126.4 s, about
                                            # 20 s of loading two BF16 copies (warm cache); the control loads one (inferred)
# PROPOSED, NEEDS THE CONDUCTOR'S RULING: DPO's measured peak 172.1 GB (B107, mlx peak, decimal) = 160.3 GiB, plus about 35 % (the
# rule behind the ruled 150 GiB: DoRA's 111.3 GiB plus about 35 %) = 216 GiB, rounded up to 220. The control keeps the ruled 150 GiB
# (freeze 7.1): its measured peak in this fork, SFT mode at 8k with checkpointing, is 96.9 GB = 90.2 GiB (B121, sft8k_ctl).
ROOM_GIB = {"H1": 220.0, "H2": 150.0}
DPO_PEAK_GB = 172.1
# The guard's stall limit: one report line per pair (steps_per_report 1) at 126 s a pair (measured); the longest silent stretch is the
# start: two BF16 loads and the first pair (about 5 min, inferred), so 20 min is about 9 pairs of silence.
STALL_MIN = 20
TEN = (10, 0)

# ---- B229, night 6: E passes over the same pairs (the Owner's item 63; E confirmed by the Owner at the corrected cost)
EPOCHS_ALLOWED = (1, 2, 3)
RATE_N6 = {"H1": 2.18 * 60, "H2": 0.82 * 60}    # night 5's measured rates (2 Dec): DPO 2.18 min, the control 0.82 min an iteration
LOAD_N6 = {"H1": 120.0, "H2": 120.0}           # about 2 min a load (the brief's figure)
SAVE_EVERY_N6 = 8                              # every optimiser update (accumulation 8), so a resume continues from any update


def night_of(epochs):
    return 5 if epochs == 1 else 6


def chain_name(epochs):
    return NAME if epochs == 1 else "m8_night6"


def label(step, epochs):
    """H1 / H2 at E = 1 (night 5's names); H1e3 / H2e3 (the step with its epochs) at E > 1."""
    return step if epochs == 1 else f"{step}e{epochs}"


def check_epochs(epochs):
    if not isinstance(epochs, int) or isinstance(epochs, bool) or epochs not in EPOCHS_ALLOWED:
        raise Refused(f"--epochs is 1, 2 or 3 (B229), not {epochs!r}")
    return epochs

STEPS = ("H1", "H2")
MODE = {"H1": "dpo", "H2": "sft"}
SUB = {"H1": "dpo", "H2": "ctl"}
WHAT = {"H1": "DPO", "H2": "the matched control (SFT on the chosen answers)"}

ITER = re.compile(r"(?:^|\r)Iter (\d+): loss ([^,\s]+),")
PEAK = re.compile(r"peak_mem ([0-9.]+)GB")
TRAINABLE_LINE = re.compile(r"Trainable parameters: [0-9.]+% \(([0-9.]+)M/[0-9.]+M\)")
REWARDS = re.compile(r"chosen_r ([^,\s]+), rejected_r ([^,\s]+)")
LR = re.compile(r"\blr ([0-9.eE+-]+),")
SAVED_FINAL = "Saved final weights to"
SHOW = ("Iter ", "Trainable parameters", "Saved ", "GUARD:", "REFUSED", "Traceback", "Loading", "ValueError", "RuntimeError",
        "[ERROR]", "Error")


class Refused(Exception):
    """An input or a pin is wrong (exit 6)."""


class Pending(Exception):
    """An earlier step's output is not there yet (exit 4)."""


class Sanity(Exception):
    """A check after a run failed (exit 3)."""


# ---------------------------------------------------------------- small helpers
def tilde(s):
    return str(s).replace(os.path.expanduser("~"), "~")


def rel(p):
    """Relative to the repository when inside it (the YAMLs and records), else as given."""
    ap = Path(os.path.abspath(str(p)))
    try:
        return str(ap.relative_to(ROOT))
    except ValueError:
        return str(p)


def sha_file(p):
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for b in iter(lambda: f.read(1 << 24), b""):
            h.update(b)
    return h.hexdigest()


def read_json(p):
    try:
        return json.loads(Path(p).read_text())
    except (OSError, ValueError):
        return None


def atomic_write(path, text):
    f = Path(path)
    f.parent.mkdir(parents=True, exist_ok=True)
    tmp = f.with_name("." + f.name + ".tmp")
    tmp.write_text(text, encoding="utf-8")
    os.rename(tmp, f)


def atomic_json(path, obj):
    atomic_write(path, json.dumps(obj, indent=1, sort_keys=True) + "\n")


def iso():
    return dt.datetime.now().astimezone().isoformat(timespec="seconds")


def tree_hash(d):
    """night 2's `tree-hash` (m8_night2_lib.cmd_tree_hash) and G1's record: names, sizes and modification times under the folder."""
    h, n = hashlib.sha256(), 0
    for p in sorted(Path(d).rglob("*")):
        if p.is_file():
            s = p.stat()
            h.update(f"{p.relative_to(d)}\0{s.st_size}\0{s.st_mtime_ns}\n".encode())
            n += 1
    return h.hexdigest(), n


def safetensors_header(p):
    with open(p, "rb") as f:
        (n,) = struct.unpack("<Q", f.read(8))
        h = json.loads(f.read(n))
    h.pop("__metadata__", None)
    return h


# ---------------------------------------------------------------- the layout (the real paths, or a rehearsal's under DIR)
class Layout:
    def __init__(self, work=None, epochs=1):
        self.rehearsal = work is not None
        self.epochs = check_epochs(epochs)
        nt = f"night{night_of(epochs)}"          # night5 at E = 1; night6 at E > 1 (B229: night 5's outputs are never written)
        self.name = chain_name(epochs)
        if work is None:
            sft_run, fused_root, n5 = Path("work/m8/sft/runs/lora"), Path("work/m8/fused"), Path("work/m8") / nt
            self.base_done = Path("work/m8/setup/base_download.done")
            self.marker = Path("work/m8") / f"{nt}.done"
            self.parity = Path("work/m8/parity")
            self.logs, self.hb = Path("runs/m8/logs"), Path("runs/v3/HEARTBEAT.md")
            self.status, self.ledger = Path("runs/v3/status.json"), Path("runs/m8/STUDIO_HOURS.md")
        else:
            w = Path(work)
            sft_run, fused_root, n5 = w / "sft" / "runs" / "lora", w / "fused", w / nt
            self.base_done = w / "base_download.done"
            self.marker = w / f"{nt}.done"
            self.parity = w / "parity"
            self.logs, self.hb, self.status, self.ledger = w / "logs", w / "HEARTBEAT.md", w / "status.json", w / "STUDIO_HOURS.md"
        self.fork = ROOT / "work" / "m8" / "mlx-lm-lora"
        self.sft_run, self.adapter, self.train_done = sft_run, sft_run / "adapter", sft_run / "train.done"
        self.fused, self.fused_done = fused_root / "sft_lora", fused_root / "sft_lora.done"
        self.n5 = n5
        self.record = n5 / "record.json"
        self.steps_file, self.sessions, self.lock = n5 / "steps.jsonl", n5 / "sessions.jsonl", n5 / f"{nt}.lock"

    def yaml(self, step, resume=False):
        return self.n5 / f"{step.lower()}_{SUB[step]}{'_resume' if resume else ''}.yaml"

    def data_dir(self, step):
        return self.n5 / "data" / SUB[step]

    def run_dir(self, step):
        return self.n5 / "runs" / SUB[step]

    def done(self, step):
        return self.n5 / f"{step.lower()}.done"

    def log(self, step):
        return self.logs / f"{self.name}_{label(step, self.epochs).lower()}.log"


# ---------------------------------------------------------------- the derived values (from n alone)
def derive(n, epochs=1):
    """-> the values every YAML takes from the pair count n (and B229's epochs E: iters E x n, E x n / 8 updates, the same schedule
    form over them, save_every 8 at E > 1). Refused: n not a multiple of 8, or under 16 (the schedule's cosine needs a step after the
    warmup; mlx's cosine_decay refuses 0 decay steps); E outside 1, 2, 3. At E = 1 the values are night 5's."""
    check_epochs(epochs)
    if not isinstance(n, int) or isinstance(n, bool) or n <= 0:
        raise Refused(f"the pair count {n!r} is not a positive whole number")
    if n % ACCUM:
        raise Refused(f"the pair count {n} is not a multiple of {ACCUM}: the fork never applies the last partial accumulation "
                      "(freeze 4.2, B125b); the trim rule (RULINGS 13) cuts to a multiple of 8 before assembly")
    if n < MIN_PAIRS:
        raise Refused(f"the pair count {n} gives {n // ACCUM} optimiser step(s); P-52's schedule needs at least 2 (1 warmup step, then "
                      "the cosine; mlx's cosine_decay refuses 0 decay steps)")
    iters = n * epochs
    steps = iters // ACCUM
    cos = steps - WARMUP_STEPS
    save_every = SAVE_EVERY if epochs == 1 else SAVE_EVERY_N6
    if save_every % REPORT_EVERY or save_every % ACCUM or save_every > iters:
        raise Refused(f"save_every {save_every} must be a multiple of steps_per_report {REPORT_EVERY} and of {ACCUM}, and at most "
                      f"{iters}")
    return {"n": n, "iters": iters, "epochs": epochs, "optimizer_steps": steps, "cosine_steps": cos,
            "lr_schedule": {"name": "cosine_decay", "arguments": [PEAK_LR, cos, END_LR], "warmup": WARMUP_STEPS,
                            "warmup_init": WARMUP_INIT},
            "learning_rate": PEAK_LR, "save_every": save_every, "steps_per_report": REPORT_EVERY,
            "saves_at": list(range(save_every, iters + 1, save_every))}


# ---------------------------------------------------------------- B229: the row order of every update (the fork's own sampler)
def fork_sampler_module(fork):
    """The fork's mlx_lm_lora/trainer/sampling.py (EpochSampler, sampled_batches), compiled from its source with mlx stubbed: the
    sampler touches mlx only for the world size (mx.distributed.init().size(), 1 here) and `shard` (world 1: the batch itself). No
    mlx import, no bytecode written into the fork, nothing changed there; the stubs are removed from sys.modules afterwards."""
    import types
    src_path = Path(fork) / "mlx_lm_lora" / "trainer" / "sampling.py"
    src = src_path.read_text(encoding="utf-8")
    pkg = "_kaf5_fork_trainer"

    class _World:
        def size(self):
            return 1

        def rank(self):
            return 0

    mx = types.SimpleNamespace(distributed=types.SimpleNamespace(init=lambda: _World()))
    mlx = types.ModuleType("mlx")
    mlx.core = mx
    dist = types.ModuleType(pkg + ".distributed")
    dist.shard = lambda batch, rank=None, size=None: list(batch[0::1])
    pk = types.ModuleType(pkg)
    pk.__path__ = []
    saved = {k: sys.modules.get(k) for k in ("mlx", "mlx.core", pkg, pkg + ".distributed")}
    sys.modules.update({"mlx": mlx, "mlx.core": mx, pkg: pk, pkg + ".distributed": dist})
    try:
        mod = types.ModuleType(pkg + ".sampling")
        mod.__package__, mod.__file__ = pkg, str(src_path)
        exec(compile(src, str(src_path), "exec"), mod.__dict__)
    finally:
        for k, v in saved.items():
            if v is None:
                sys.modules.pop(k, None)
            else:
                sys.modules[k] = v
    return mod


def row_order(fork, n, d, seed=SEED, batch=MICROBATCH):
    """-> {'per_update': [[row indices of update 1], ...], 'per_epoch': [[...], ...], checks}. Drawn with the fork's own sampler, one
    batch per iteration through its sampled_batches (what iterate_dpo_batches and iterate_prerendered_batches take when training
    without replacement; the length sort is not used on that path), then checked against numpy's RandomState([seed, epoch]) directly.
    The draw depends on (seed, rows, batch, draws so far) only: the DPO file and the control file have the same rows, ids and order
    (check_inputs), and both YAMLs give the same seed and batch, so both arms draw the same rows. Refused when a check fails."""
    import numpy as np
    S = fork_sampler_module(fork)
    sm = S.EpochSampler(n, batch, seed)
    gen = S.sampled_batches(sm, n, batch)
    draws = [next(gen) for _ in range(d["iters"])]
    flat = [i for b in draws for i in b]
    per_epoch = [flat[e * n:(e + 1) * n] for e in range(d["epochs"])]
    per_update = [flat[u * ACCUM * batch:(u + 1) * ACCUM * batch] for u in range(d["optimizer_steps"])]
    bad = []
    direct = [np.random.RandomState([seed, e]).permutation(n).tolist() for e in range(d["epochs"])]
    if per_epoch != direct:
        bad.append("the fork's sampler differs from RandomState([seed, epoch]).permutation(n)")
    for e, o in enumerate(per_epoch):
        if sorted(o) != list(range(n)):
            bad.append(f"epoch {e + 1} does not cover the {n} rows once")
    for u, rows in enumerate(per_update):
        if len(set(rows)) != len(rows):
            bad.append(f"update {u + 1} draws a row twice")
        its = range(u * ACCUM + 1, (u + 1) * ACCUM + 1)
        if len({(it - 1) // n for it in its}) != 1:
            bad.append(f"update {u + 1} spans two epochs")
    if sm.drawn != d["iters"]:
        bad.append(f"the sampler drew {sm.drawn} batches, not {d['iters']}")
    if bad:
        raise Refused("the row order: " + "; ".join(bad))
    return {"source": "the fork's EpochSampler (mlx_lm_lora/trainer/sampling.py at " + FORK_COMMIT + ", scheme "
                      + str(getattr(S, "SAMPLER_SCHEME", "?")) + f"), seed {seed}, {n} rows, batch {batch}",
            "per_update": per_update, "per_epoch": per_epoch,
            "checks": {"each_epoch_covers_every_row_once": True, "no_row_twice_in_an_update": True, "update_within_one_epoch": True,
                       "epoch_1_is_night_5_order": per_epoch[0] == np.random.RandomState([seed, 0]).permutation(n).tolist(),
                       "same_for_dpo_and_control": "the same rows, ids, order, seed and batch (a function of these only)"}}


def planned_lr(d):
    """The learning rate of each optimiser update, by mlx's formulas (mlx_lm.tuner.utils.build_schedule: linear_schedule(warmup_init,
    peak, warmup) joined to cosine_decay(peak, cos, end) at warmup + 1; the optimiser evaluates the schedule at its step count before
    it adds 1). Read from the source, computed here in plain Python; not run in mlx."""
    s = d["lr_schedule"]
    peak, cos, end = s["arguments"]
    w, w0 = s["warmup"], s["warmup_init"]
    out = []
    for step in range(d["optimizer_steps"]):
        if step < w + 1:
            v = min(step, w) * ((peak - w0) / w) + w0
        else:
            k = min(step - (w + 1), cos)
            v = end + 0.5 * (1.0 + math.cos(math.pi / cos * k)) * (peak - end)
        out.append(v)
    return out


def ystr(v):
    """A YAML scalar as written in the configs (floats in exponent form, so the fork's and PyYAML's loaders read a float)."""
    if isinstance(v, bool):
        return "true" if v else "false"
    if isinstance(v, float):
        if v != 0 and (abs(v) < 1e-3 or abs(v) >= 1e4):
            m, e = f"{v:.6e}".split("e")
            m = m.rstrip("0")
            m = m + "0" if m.endswith(".") else m
            return f"{m}e{int(e):+03d}".replace("e+", "e+").replace("e-0", "e-").replace("e+0", "e+")
        return repr(v)
    if isinstance(v, list):
        return "[" + ", ".join(ystr(x) for x in v) + "]"
    if isinstance(v, dict):
        return "{" + ", ".join(f"{k}: {ystr(x)}" for k, x in v.items()) + "}"
    if isinstance(v, str):
        return json.dumps(v) if (not v or re.search(r"[:#\[\]{},\s]|^[-?!&*|>'\"%@`]", v)) else v
    return str(v)


def yaml_values(step, d, lay, base, resume=False):
    """The run's keys in order (every value explicit; freeze 4: no defaults). The control matches DPO in every value it shares."""
    v = {"model": str(base), "train": True, "train_mode": MODE[step], "train_type": "lora", "lora_parameters": dict(LORA),
         "num_layers": NUM_LAYERS}
    if not resume:
        v["resume_adapter_file"] = rel(lay.adapter / "adapters.safetensors")
    if step == "H1":
        v["reference_model_path"] = rel(lay.fused)
    v.update({"data": rel(lay.data_dir(step)), "adapter_path": rel(lay.run_dir(step)), "batch_size": MICROBATCH,
              "gradient_accumulation_steps": ACCUM, "iters": d["iters"], "epochs": d["epochs"], "sample_without_replacement": True,
              "max_seq_length": MAX_SEQ, "grad_checkpoint": True, "seed": SEED, "optimizer": OPTIMIZER,
              "optimizer_config": json.loads(json.dumps(OPTIMIZER_CONFIG)), "learning_rate": d["learning_rate"],
              "lr_schedule": d["lr_schedule"]})
    if step == "H1":
        v.update({"dpo_cpo_loss_type": LOSS_TYPE, "beta": BETA, "delta": DELTA})
    else:
        v.update({"sft_loss_type": "nll", "mask_prompt": True})
    v.update({"steps_per_report": d["steps_per_report"], "steps_per_eval": 1000, "val_batches": 1, "save_every": d["save_every"],
              "save_training_state": True, "fuse": False, "test": False, "qat_enable": False, "load_in_4bits": False,
              "load_in_6bits": False, "load_in_8bits": False, "load_in_mxfp4": False, "efficient_long_context": False,
              "recurrence_chunk_size": RECURRENCE_CHUNK})
    return v


def yaml_text(step, d, lay, base, pins, resume=False):
    v = yaml_values(step, d, lay, base, resume)
    if d["epochs"] != 1:               # B229, night 6; the E = 1 header below is night 5's, byte for byte
        e = d["epochs"]
        head = [
            f"# M8 (KAF-5) B229, night 6, step {label(step, e)}: {WHAT[step]} (freeze 1.2 and 4.2), rerun at {e} epochs over the same "
            "pairs (the Owner's item 63), written by scripts/m8_night5.sh --epochs; never edited.",
            f"# Pair file sha256 {pins['dpo_sha256']}: n = {d['n']} pairs, {e} epochs, iters {d['iters']}, {d['optimizer_steps']} "
            f"optimiser steps at accumulation {ACCUM}; a fresh run from LoRA's final SFT adapter, not a continuation of night 5.",
            f"# P-52's form over {d['optimizer_steps']} steps: peak {PEAK_LR:g}, warmup {WARMUP_STEPS} step from warmup_init "
            f"{WARMUP_INIT:g}, cosine to 10 % over the remaining {d['cosine_steps']} steps. save_every {d['save_every']} (every "
            f"optimiser step), steps_per_report {d['steps_per_report']}.",
            "# R7 (ruled for night 5, work/m8/night5/rulings.md 1): adam, mlx's defaults written out; the same here.",
            "# P-48: LoRA's final adapter " + ("through resume_adapter_file" if not resume else
                                              "is in the checkpoint: this resume YAML leaves resume_adapter_file out (H-30)")
            + "; keys, rank, scale, dropout and num_layers repeated." + (" Reference: G1's fused checkpoint." if step == "H1" else ""),
        ]
        return "\n".join(head + [f"{k}: {ystr(x)}" for k, x in v.items()]) + "\n"
    head = [
        f"# M8 (KAF-5) B223, night 5, step {step}: {WHAT[step]} (freeze 1.2 and 4.2), written by scripts/m8_night5.sh; never edited.",
        f"# Pair file sha256 {pins['dpo_sha256']}: n = {d['n']} pairs, iters {d['iters']}, {d['optimizer_steps']} optimiser steps at "
        f"accumulation {ACCUM}, one epoch.",
        f"# P-52: peak {PEAK_LR:g}, warmup {WARMUP_STEPS} step from warmup_init {WARMUP_INIT:g}, cosine to 10 % over the remaining "
        f"{d['cosine_steps']} steps. P-55: save_every {d['save_every']}, steps_per_report {d['steps_per_report']}.",
        "# R7 (OPEN for this stage): the optimiser is the freeze's proposal (adam, mlx's defaults written out), for the conductor's ruling.",
        "# P-48: LoRA's final adapter " + ("through resume_adapter_file" if not resume else
                                          "is in the checkpoint: this resume YAML leaves resume_adapter_file out (H-30)")
        + "; keys, rank, scale, dropout and num_layers repeated." + (" Reference: G1's fused checkpoint." if step == "H1" else ""),
    ]
    body = [f"{k}: {ystr(x)}" for k, x in v.items()]
    return "\n".join(head + body) + "\n"


# ---------------------------------------------------------------- the fork: every YAML key is the fork's and takes effect
def fork_keys(fork):
    """-> (CONFIG_DEFAULTS' keys, {dest: argparse default}) read from the fork's train.py by its syntax tree (no import, no mlx). The
    fork's main() copies a YAML value only where the parsed argument is None, so a key whose flag has another default would be ignored;
    and it accepts any key, so a misspelt key would be ignored too."""
    tree = ast.parse((Path(fork) / "mlx_lm_lora" / "train.py").read_text(encoding="utf-8"))
    keys, parser = None, {}
    for node in ast.walk(tree):
        if isinstance(node, ast.Assign) and any(isinstance(t, ast.Name) and t.id == "CONFIG_DEFAULTS" for t in node.targets):
            keys = {k.value for k in node.value.keys if isinstance(k, ast.Constant)}
        if isinstance(node, ast.Call) and getattr(node.func, "attr", "") == "add_argument":
            flags = [a.value for a in node.args if isinstance(a, ast.Constant) and isinstance(a.value, str)]
            if not flags:
                continue
            kw = {k.arg: k.value for k in node.keywords}
            longs = [f for f in flags if f.startswith("--")]
            dest = kw["dest"].value if "dest" in kw else (longs[0] if longs else flags[0]).lstrip("-").replace("-", "_")
            if "default" in kw:
                try:
                    default = ast.literal_eval(kw["default"])
                except ValueError:
                    default = "<an expression>"
            else:
                act = kw.get("action")
                act = act.value if isinstance(act, ast.Constant) else None
                default = False if act == "store_true" else True if act == "store_false" else None
            parser[dest] = default
    if keys is None:
        raise Refused("the fork's train.py has no CONFIG_DEFAULTS")
    return keys, parser


def check_fork_keys(values, fork):
    keys, parser = fork_keys(fork)
    unknown = sorted(k for k in values if k not in keys)
    shadowed = sorted(k for k in values if parser.get(k) is not None)
    if unknown or shadowed:
        raise Refused(f"YAML keys the fork would ignore: not in its CONFIG_DEFAULTS {unknown}; a non-None argparse default {shadowed}")
    return len(values)


def fork_pin(fork):
    """The fork's HEAD is 9959098 and no tracked file differs from it (read-only git)."""
    r = subprocess.run(["git", "-C", str(fork), "rev-parse", "HEAD"], capture_output=True, text=True, timeout=30)
    head = r.stdout.strip()
    if r.returncode != 0 or not head.startswith(FORK_COMMIT):
        raise Refused(f"the fork's HEAD is {head[:12] or '?'}, not {FORK_COMMIT} (P-47)")
    d = subprocess.run(["git", "-C", str(fork), "diff", "--quiet", "HEAD", "--"], capture_output=True, timeout=60)
    if d.returncode != 0:
        raise Refused(f"the fork's tracked files differ from {FORK_COMMIT} (git diff HEAD)")
    return head


# ---------------------------------------------------------------- the pair files
PAIR_FIELDS = ("id", "prompt_text", "chosen_text", "rejected_text", "prompt_length", "chosen_ids", "rejected_ids")


def read_rows(path, what):
    """-> the rows of a JSONL file; every line must be one JSON object (the fork's loader reads every line, a blank one included)."""
    rows = []
    try:
        lines = Path(path).read_text(encoding="utf-8").split("\n")
    except (OSError, UnicodeDecodeError) as e:
        raise Refused(f"the {what} {tilde(path)} cannot be read ({type(e).__name__})")
    if lines and lines[-1] == "":
        lines.pop()
    for i, line in enumerate(lines, 1):
        try:
            r = json.loads(line)
        except ValueError:
            raise Refused(f"the {what}'s line {i} is not JSON (blank lines are refused: the fork's loader reads every line)")
        if not isinstance(r, dict):
            raise Refused(f"the {what}'s line {i} is not a JSON object")
        rows.append(r)
    if not rows:
        raise Refused(f"the {what} has no rows")
    return rows


def check_pair_rows(rows, what):
    """The fork's own refusals (_prerendered_rows), without a tokenizer: the format, the fields, a proper shared prompt prefix, no empty
    answer, no sequence over 8,192; and m8_pref_render's: distinct sides, no <|think|>. Every bad row is listed."""
    bad, seen = [], set()
    for i, r in enumerate(rows, 1):
        rid = r.get("id")
        if r.get("format") != FORMAT:
            bad.append(f"row {i} ({rid}): format {r.get('format')!r}, not {FORMAT!r}")
            continue
        miss = [k for k in PAIR_FIELDS if k not in r]
        if miss:
            bad.append(f"row {i} ({rid}): missing {miss}")
            continue
        if rid in seen:
            bad.append(f"row {i}: duplicate id {rid}")
            continue
        seen.add(rid)
        pl, c, j = r["prompt_length"], r["chosen_ids"], r["rejected_ids"]
        if not (isinstance(pl, int) and isinstance(c, list) and isinstance(j, list) and 0 < pl < len(c) and pl < len(j)):
            bad.append(f"{rid}: prompt_length and the ids do not fit (an empty answer?)")
            continue
        if c[:pl] != j[:pl]:
            bad.append(f"{rid}: the chosen and rejected ids do not share the prompt")
            continue
        if not (r["chosen_text"].startswith(r["prompt_text"]) and r["rejected_text"].startswith(r["prompt_text"])):
            bad.append(f"{rid}: an answer text does not start with prompt_text")
            continue
        if c == j:
            bad.append(f"{rid}: the chosen and rejected sequences are the same")
            continue
        over = [f"{s} {len(x)}" for s, x in (("chosen", c), ("rejected", j)) if len(x) > MAX_SEQ]
        if over:
            bad.append(f"{rid}: longer than max_seq_length {MAX_SEQ} ({', '.join(over)}); never truncated")
            continue
        if any(THINK in r[k] for k in ("prompt_text", "chosen_text", "rejected_text")):
            bad.append(f"{rid}: {THINK} in a text")
    if bad:
        raise Refused(f"the {what} has {len(bad)} bad row(s): " + "; ".join(bad[:8]) + (" ..." if len(bad) > 8 else ""))


def sequence_tokens(rows, step):
    """Tokens one epoch processes, from the file: the sequences the policy trains on (DPO: chosen and rejected; the control: chosen),
    in all (prompt + answer + closure) and the answer part (the masked targets)."""
    sides = ("chosen", "rejected") if step == "H1" else ("chosen",)
    seq = sum(len(r[f"{s}_ids"]) for r in rows for s in sides)
    ans = sum(len(r[f"{s}_ids"]) - r["prompt_length"] for r in rows for s in sides)
    return {"sequence_tokens": seq, "answer_tokens": ans, "sequences": len(rows) * len(sides)}


MANIFEST_DPO, MANIFEST_CTL = "dpo/train.jsonl", "control/train.jsonl"     # B222's outputs_sha256 keys (its report, section 1)


def read_manifest(a):
    """B222's MANIFEST.json (written last by `m8_pairs_assemble.py assemble`): -> (manifest, its sha256, n). The conductor's ruling (2 Dec,
    for B223): n is MANIFEST's counts.dpo_pairs, checked against the DPO file's line count; both files are pinned by the sha256 that
    MANIFEST's outputs_sha256 records ("dpo/train.jsonl"; "control/train.jsonl", the control's data: the fork's train_mode sft reads its
    chosen side; never control/sft_rows.jsonl)."""
    if not Path(a.manifest).is_file():
        raise Refused(f"the assembly manifest {tilde(a.manifest)} is missing")
    ms = sha_file(a.manifest)
    if a.manifest_sha256 and ms != a.manifest_sha256:
        raise Refused(f"the assembly manifest has sha256 {ms}, the pin is {a.manifest_sha256}")
    try:
        man = json.loads(Path(a.manifest).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        raise Refused(f"the assembly manifest {tilde(a.manifest)} is not JSON")
    if not isinstance(man, dict):
        raise Refused("the assembly manifest is not a JSON object")
    counts, outs = man.get("counts"), man.get("outputs_sha256")
    if not isinstance(counts, dict) or not isinstance(counts.get("dpo_pairs"), int) or isinstance(counts.get("dpo_pairs"), bool):
        raise Refused("the assembly manifest has no counts.dpo_pairs (n is taken from it)")
    if not isinstance(outs, dict) or not all(re.fullmatch(r"[0-9a-f]{64}", str(outs.get(k, ""))) for k in (MANIFEST_DPO, MANIFEST_CTL)):
        raise Refused(f"the assembly manifest's outputs_sha256 does not record {MANIFEST_DPO!r} and {MANIFEST_CTL!r}")
    n = counts["dpo_pairs"]
    other = {k: v for k, v in (("counts.iters", counts.get("iters")), ("dpo.rows", (man.get("dpo") or {}).get("rows")))
             if v is not None and v != n}
    if other:
        raise Refused(f"the assembly manifest's counts.dpo_pairs is {n}, but {other}")
    return man, ms, n


def check_inputs(a):
    """The three pinned inputs. -> (dpo rows, control rows, the pins). Every pin first (no row is parsed before the files are known)."""
    man, ms, n = read_manifest(a)
    outs = man["outputs_sha256"]
    for what, p, want, key in (("DPO file", a.dpo, a.dpo_sha256, MANIFEST_DPO), ("control rows file", a.control, a.control_sha256,
                                                                                    MANIFEST_CTL)):
        if not Path(p).is_file():
            raise Refused(f"the {what} {tilde(p)} is missing")
        if not re.fullmatch(r"[0-9a-f]{64}", want or ""):
            raise Refused(f"the {what}'s pin {want!r} is not a sha256")
        if want != outs[key]:
            raise Refused(f"the {what}'s pin {want} is not the sha256 the assembly manifest records for {key} ({outs[key]})")
        s = sha_file(p)
        if s != want:
            raise Refused(f"the {what} {tilde(p)} has sha256 {s}; the pin and the manifest's {key} are {want}")
    pins = {"dpo": rel(a.dpo), "dpo_sha256": a.dpo_sha256, "control": rel(a.control), "control_sha256": a.control_sha256,
            "manifest": rel(a.manifest), "manifest_sha256": ms, "manifest_dpo_pairs": n,
            "manifest_trimmed": (man.get("counts") or {}).get("trimmed"),
            "manifest_remainder": (man.get("counts") or {}).get("remainder_left_to_trainer")}
    lines = Path(a.dpo).read_bytes().count(b"\n")
    if lines != n:
        raise Refused(f"the assembly manifest's counts.dpo_pairs is {n}, the DPO file has {lines} lines")
    dpo = read_rows(a.dpo, "DPO file")
    if len(dpo) != n:
        raise Refused(f"the assembly manifest's counts.dpo_pairs is {n}, the DPO file has {len(dpo)} rows")
    check_pair_rows(dpo, "DPO file")
    ctl = read_rows(a.control, "control rows file")
    check_pair_rows(ctl, "control rows file")
    if [r["id"] for r in ctl] != [r["id"] for r in dpo]:
        raise Refused(f"the control rows are not the DPO pairs' ids in the same order ({len(ctl)} rows against {len(dpo)}; the "
                      "sampler's order follows the row position, so a matched control needs the same sequence)")
    diff = [r["id"] for r, c in zip(dpo, ctl) if any(r[k] != c[k] for k in ("prompt_text", "chosen_text", "prompt_length", "chosen_ids"))]
    if diff:
        raise Refused(f"{len(diff)} control row(s) differ from the DPO pair's prompt or chosen sequence: {diff[:5]}")
    if isinstance(man.get("pair_ids"), list) and man["pair_ids"] != [r["id"] for r in dpo]:
        raise Refused("the DPO file's ids are not the assembly manifest's pair_ids in the same order")
    return dpo, ctl, pins


# ---------------------------------------------------------------- the earlier steps: the start adapter and the reference
def expected_adapter_names():
    return {f"language_model.model.layers.{i}.self_attn.{p}.lora_{x}" for i in range(N_BLOCKS) for p in ("q_proj", "o_proj")
            for x in ("a", "b")}


def check_adapter_file(p):
    """-> the element count. The header only (names, shapes); the file must be whole (m8_pref_ckpt's rule)."""
    why = PC.safetensors_whole(Path(p))
    if why:
        raise Refused(f"{tilde(p)}: {why}")
    h = safetensors_header(p)
    names = set(h)
    want = expected_adapter_names()
    if names != want:
        raise Refused(f"{tilde(p)} has {len(names)} tensors; the q_proj/o_proj LoRA of {N_BLOCKS} blocks has {len(want)} "
                      f"(missing {sorted(want - names)[:2]}, extra {sorted(names - want)[:2]})")
    ranks = {h[k]["shape"][1] for k in names if k.endswith("lora_a")} | {h[k]["shape"][0] for k in names if k.endswith("lora_b")}
    if ranks != {LORA["rank"]}:
        raise Refused(f"{tilde(p)}: LoRA ranks {sorted(ranks)}, not {LORA['rank']}")
    total = sum(math.prod(h[k]["shape"]) for k in names)
    if total != TRAINABLE:
        raise Refused(f"{tilde(p)} holds {total:,} elements, the trainable count is {TRAINABLE:,} (B100)")
    return total


RULING_LINE = "P-12 RULING: proceed for G3 and DPO; exports wait"      # the same text in scripts/m8_night4b.sh


def p12_ruling(path, want_sha):
    """B225: -> (ok, why). Accepted only when the file's sha256 equals the pin and one of its lines, stripped, is exactly RULING_LINE.
    Reads the file; writes nothing (never p12.done, never p12.failed)."""
    if not path or not want_sha:
        return False, "--p12-ruling and --p12-ruling-sha256 go together"
    p = Path(path)
    if not p.is_file():
        return False, f"{tilde(p)} is not a file"
    data = p.read_bytes()
    got = hashlib.sha256(data).hexdigest()
    if got != want_sha:
        return False, f"{tilde(p)} has sha256 {got}, the pin is {want_sha}"
    try:
        lines = data.decode("utf-8").splitlines()
    except UnicodeDecodeError:
        return False, f"{tilde(p)} is not UTF-8 text"
    if not any(l.strip() == RULING_LINE for l in lines):
        return False, f"{tilde(p)} holds no line '{RULING_LINE}'"
    return True, f"{tilde(p)} sha256 {got}"


def check_earlier(lay, ruling=None, ruling_sha=None):
    """-> facts. Pending when a file is missing (exit 4), Refused when one differs (exit 6). A failed P-12 refuses unless the
    conductor's ruling is given and accepted (B225); then p12.done is not required and the facts carry the ruling."""
    ad, td_p = lay.adapter, lay.train_done
    failed, ruled = lay.parity / "p12.failed", None
    if failed.exists():
        ok, why = p12_ruling(ruling, ruling_sha) if (ruling or ruling_sha) else (False, None)
        if not ok:
            raise Refused(f"P-12's merge parity of the fused checkpoint FAILED ({tilde(failed)}): the reference waits for the conductor "
                          "(night 4b's rule)" + (f"; the P-12 ruling given is not accepted: {why}" if why else ""))
        ruled = {"p12": "failed, overridden by ruling", "p12_ruling": tilde(rel(ruling)), "p12_ruling_sha256": ruling_sha,
                 "p12_failed_sha256": sha_file(failed)}
    need = [td_p, ad / "adapters.safetensors", ad / "adapter_config.json", lay.fused_done, lay.base_done]
    if ruled is None:
        need.append(lay.parity / "p12.done")
    missing = [p for p in need if not Path(p).is_file()]
    if not Path(lay.fused).is_dir():
        missing.append(lay.fused)
    if missing:
        raise Pending("missing: " + ", ".join(tilde(m) for m in missing))
    td = read_json(td_p)
    if not isinstance(td, dict):
        raise Refused(f"{tilde(td_p)} is not JSON")
    ad_sha = sha_file(ad / "adapters.safetensors")
    bad = []
    if td.get("steps") != SFT_STEPS:
        bad.append(f"train.done says steps {td.get('steps')}, not {SFT_STEPS}")
    if td.get("config_sha") != LORA_CONFIG_SHA:
        bad.append(f"train.done's config hash {td.get('config_sha')} is not LoRA's {LORA_CONFIG_SHA[:16]}... (night 3's record)")
    if td.get("weights_sha256") != ad_sha:
        bad.append("train.done's weights_sha256 is not adapter/adapters.safetensors' sha256")
    ac = read_json(ad / "adapter_config.json") or {}
    lp = ac.get("lora_parameters") or {}
    if (ac.get("fine_tune_type"), ac.get("num_layers")) != ("lora", NUM_LAYERS) or \
            {k: lp.get(k) for k in ("rank", "scale", "dropout", "keys")} != LORA:
        bad.append(f"adapter_config.json is not rank {LORA['rank']}, scale {LORA['scale']}, dropout {LORA['dropout']}, keys "
                   f"{LORA['keys']}, num_layers {NUM_LAYERS}, lora (it says {lp}, num_layers {ac.get('num_layers')}, "
                   f"{ac.get('fine_tune_type')})")
    if bad:
        raise Refused("the start adapter: " + "; ".join(bad))
    elements = check_adapter_file(ad / "adapters.safetensors")
    fd = read_json(lay.fused_done)
    if not isinstance(fd, dict):
        raise Refused(f"{tilde(lay.fused_done)} is not JSON")
    th, nf = tree_hash(lay.fused)
    base = N2_base(lay.base_done)
    checks = [("tree_hash", th, "the fused folder's tree hash"), ("adapter_sha256", ad_sha, "the start adapter's sha256"),
              ("adapter_config_sha256", sha_file(ad / "adapter_config.json"), "the start adapter config's sha256"),
              ("train_done_sha256", sha_file(td_p), "train.done's sha256"), ("base_revision", base["revision"], "the base's revision")]
    bad = [f"{what}: {fd.get(k)} recorded, {v} now" for k, v, what in checks if fd.get(k) != v]
    if bad:
        raise Refused("the reference (G1's fused checkpoint) does not match its record or the start adapter: " + "; ".join(bad))
    if not base["path"] or not Path(base["path"]).is_dir():
        raise Refused(f"the base snapshot named in {tilde(lay.base_done)} is not a folder")
    facts = {"adapter": rel(ad), "adapter_sha256": ad_sha, "adapter_elements": elements, "train_done_sha256": sha_file(td_p),
             "reference": rel(lay.fused), "reference_tree_hash": th, "reference_files": nf, "base_revision": base["revision"],
             "base": base["path"]}
    if ruled is not None:              # only under a ruling: record.json keeps its earlier keys otherwise
        facts.update(ruled)
    return facts


def N2_base(p):
    """work/m8/setup/base_download.done: `snapshot: ~/...` and `revision: ...` (B218's reading)."""
    info = {"path": None, "revision": None}
    for line in Path(p).read_text(encoding="utf-8").splitlines():
        if line.startswith("snapshot:"):
            info["path"] = os.path.expanduser(line.split(":", 1)[1].strip())
        elif line.startswith("revision:"):
            info["revision"] = line.split(":", 1)[1].strip()
    return info


# ---------------------------------------------------------------- prep: the pins, the derived values, the files (written once)
def prep(a, write=False):
    """-> (lines, facts). Every check runs before anything is written; files are written only with write=True and only when missing
    (an existing one must equal what is generated now)."""
    ep = getattr(a, "epochs", 1)
    lay = Layout(a.work, ep)
    if ep != 1 and lay.marker.exists():     # B229: night 6 is run once; its marker is never overwritten
        raise Refused(f"{tilde(lay.marker)} exists: night 6 (E = {ep}) is done; nothing is started or overwritten (a new run needs "
                      "the conductor's new folder)")
    dpo, ctl, pins = check_inputs(a)
    d = derive(pins["manifest_dpo_pairs"], ep)   # n from MANIFEST.json (the conductor's ruling), equal to the file's lines
    order = None
    if ep != 1:                         # B229: the fork's own sampler gives the order of every update; checked, then recorded
        if not (lay.fork / "mlx_lm_lora" / "trainer" / "sampling.py").is_file():
            raise Refused("the fork's sampler (mlx_lm_lora/trainer/sampling.py) is not there: the row order cannot be checked")
        order = row_order(lay.fork, d["n"], d)
    fork_head = None
    if not a.no_fork_pin:
        fork_head = fork_pin(lay.fork)
    nkeys = None
    if a.no_fork_pin and not (lay.fork / "mlx_lm_lora" / "train.py").is_file():
        pass                            # a rehearsal on a machine without the fork: the keys are not checked (said in the output)
    else:
        for step in STEPS:              # the keys first (they do not depend on the base's path), before the earlier steps' check
            for resume in (False, True):
                nkeys = check_fork_keys(yaml_values(step, d, lay, "BASE", resume), lay.fork)
    early = check_earlier(lay, getattr(a, "p12_ruling", None), getattr(a, "p12_ruling_sha256", None))
    texts = {}
    for step in STEPS:
        for resume in (False, True):
            p = lay.yaml(step, resume)
            texts[p] = yaml_text(step, d, lay, early["base"], pins, resume)
            vals = yaml.safe_load(texts[p])
            if vals != yaml_values(step, d, lay, early["base"], resume):
                raise Refused(f"{p.name}: the YAML text does not load back to its values")
    datas = {lay.data_dir("H1") / "train.jsonl": (a.dpo, a.dpo_sha256), lay.data_dir("H2") / "train.jsonl": (a.control, a.control_sha256)}
    for p, (src, want) in datas.items():
        if p.exists() and sha_file(p) != want:
            raise Refused(f"{tilde(p)} exists with another sha256 than the pin; it is not overwritten")
        extra = [x.name for x in p.parent.iterdir() if x.name != "train.jsonl"] if p.parent.exists() else []
        if extra:
            raise Refused(f"{tilde(p.parent)} holds other files {extra} (a valid.jsonl would add a validation pass)")
    for p, t in texts.items():
        if p.exists() and p.read_text(encoding="utf-8") != t:
            raise Refused(f"{tilde(p)} exists and differs from the YAML generated now; it is not overwritten")
    rec = {"pins": pins, "n": d["n"], "derived": d, "yaml_sha256": {p.name: hashlib.sha256(t.encode()).hexdigest() for p, t in texts.items()},
           "earlier": {k: v for k, v in early.items() if k != "base"}, "fork_head": fork_head,
           "tokens": {"H1": sequence_tokens(dpo, "H1"), "H2": sequence_tokens(ctl, "H2")}}
    if order is not None:               # B229: night 6's record only (night 5's record keeps its keys)
        rec["row_order"] = {**order, "ids_sha256": hashlib.sha256(json.dumps([r["id"] for r in dpo]).encode()).hexdigest(),
                            "note": "0-based row positions in data/dpo/train.jsonl and data/ctl/train.jsonl (the same ids in the "
                                    "same order); one row an iteration, 8 iterations an optimiser update"}
    old = read_json(lay.record)
    if old is not None:
        cmp = {k: old.get(k) for k in rec}
        if cmp != json.loads(json.dumps(rec)):
            diff = sorted(k for k in rec if old.get(k) != json.loads(json.dumps(rec[k])))
            raise Refused(f"{tilde(lay.record)} was written at the first start with other values ({diff}); the inputs or the "
                          "earlier steps changed since; nothing is overwritten")
    if write:
        for p, (src, want) in datas.items():
            if not p.exists():
                p.parent.mkdir(parents=True, exist_ok=True)
                tmp = p.with_name("." + p.name + ".tmp")
                tmp.write_bytes(Path(src).read_bytes())
                if sha_file(tmp) != want:
                    tmp.unlink()
                    raise Refused(f"the copy to {tilde(p)} does not have the pinned sha256")
                os.rename(tmp, p)
        for p, t in texts.items():
            if not p.exists():
                atomic_write(p, t)
        if old is None:
            atomic_json(lay.record, {"recorded": iso(), **rec})
    plr = planned_lr(d)
    how = "written or equal" if write else "checked in memory, not written"
    lines = [
        f"[prep] DPO file {tilde(a.dpo)} sha256 {a.dpo_sha256} (pinned); {d['n']} pairs, kaf5_prerendered_v1, every row checked",
        f"[prep] control rows {tilde(a.control)} sha256 {a.control_sha256} (pinned); the same {d['n']} ids in the same order, the same "
        "prompt and chosen sequence per row",
        f"[prep] manifest {tilde(a.manifest)} sha256 {pins['manifest_sha256']}" + (" (pinned)" if a.manifest_sha256 else "")
        + f": n = counts.dpo_pairs {pins['manifest_dpo_pairs']} = the DPO file's line count; outputs_sha256 records both pins "
        f"({MANIFEST_DPO}, {MANIFEST_CTL}); trimmed {pins['manifest_trimmed']}, remainder left to the trainer "
        f"{pins['manifest_remainder']}",
        (f"[prep] derived from n = {d['n']}: iters {d['iters']}, {d['optimizer_steps']} optimiser steps at accumulation {ACCUM}, epochs 1; "
         if ep == 1 else
         f"[prep] derived from n = {d['n']} and E = {ep} (B229, night 6): iters {d['iters']} ({ep} x {d['n']}), {d['optimizer_steps']} "
         f"optimiser steps at accumulation {ACCUM}, epochs {ep}; ")
        + f"lr_schedule {json.dumps(d['lr_schedule'])}; learning_rate {d['learning_rate']:g} (= the peak); save_every {d['save_every']} "
        f"(saves at {d['saves_at']}), steps_per_report {d['steps_per_report']}",
        "[prep] planned learning rate per optimiser update (mlx's formulas; inferred): " + ", ".join(f"{x:.3e}" for x in plr),
        "[prep] fork: " + (f"HEAD {fork_head[:12]} ({FORK_COMMIT}), no tracked change" if fork_head else "not pinned (a rehearsal)")
        + (f"; every YAML key (up to {nkeys}) is in its CONFIG_DEFAULTS with a None argparse default (the YAML value takes effect)"
           if nkeys else "; the YAML keys were not checked (no fork here)"),
        f"[prep] start adapter {early['adapter']}: sha256 {early['adapter_sha256'][:16]}..., {early['adapter_elements']:,} elements "
        f"(240 tensors, rank 16; the trainable count {TRAINABLE:,}); train.done steps {SFT_STEPS}, LoRA's config hash, the same sha256",
        f"[prep] reference {early['reference']}: tree hash {early['reference_tree_hash']} ({early['reference_files']} files) equals "
        "sft_lora.done's; its adapter, adapter config and train.done sha256 are the start adapter's; base revision "
        f"{early['base_revision']}",
    ]
    if early.get("p12_ruling_sha256"):
        lines.append(f"[prep] P-12: FAILED (p12.failed sha256 {early['p12_failed_sha256']}, kept; no p12.done); the fused reference is "
                     f"accepted under the conductor's ruling {early['p12_ruling']} sha256 {early['p12_ruling_sha256']} (the line "
                     f"'{RULING_LINE}'); the exports wait for the Owner (none in this chain)")
    elif getattr(a, "p12_ruling", None):
        lines.append("[prep] P-12: passed (p12.done); the P-12 ruling given is not used")
    if ep != 1:
        w114 = Path("work/m8/night4/p12_w114/RESULT.md") if a.work is None else Path(a.work) / "p12_w114" / "RESULT.md"
        lines.append("[prep] P-12 under W114's numeric bar: " + (f"{tilde(w114)} sha256 {sha_file(w114)} (logged for information; the "
                     "gate is the one above, as night 5's)" if w114.is_file() else f"{tilde(w114)} is not there (information only)"))
        lines.append(f"[prep] row order (B229): {order['source']}; checked: every epoch covers the {d['n']} rows once, no row twice "
                     f"in an update, each update within one epoch, epoch 1 = night 5's order "
                     f"({order['checks']['epoch_1_is_night_5_order']}), DPO and the control the same (same rows, ids, seed and batch)")
        for u, rows in enumerate(order["per_update"], 1):
            lines.append(f"[prep] row order: update {u} (iterations {(u - 1) * ACCUM + 1} to {u * ACCUM}, epoch "
                         f"{(u - 1) * ACCUM // d['n'] + 1}): rows {rows}")
    for p, t in texts.items():
        lines.append(f"[prep] {tilde(p)} sha256 {hashlib.sha256(t.encode()).hexdigest()} ({how})")
    for p in datas:
        lines.append(f"[prep] {tilde(p)}: the pinned file's copy ({how})")
    lines.append(f"[prep] record {tilde(lay.record)}: " + ("equals the first start's" if old is not None else
                                                           ("written" if write else "not written (a dry run)")))
    if getattr(a, "show_yaml", False):
        for p, t in texts.items():
            lines.append(f"----- {tilde(p)}")
            lines += [tilde(x) for x in t.splitlines()]
    return lines, {"n": d["n"], "derived": d, "early": early}


def cmd_base(a):
    lay = Layout(a.work, a.epochs)
    try:
        b = N2_base(lay.base_done)["path"]
    except OSError as e:
        print(f"REFUSED: {tilde(lay.base_done)} cannot be read ({type(e).__name__})", file=sys.stderr)
        return EXIT_NOT_STARTED
    if not b or not Path(b).is_dir() or re.search(r"\s", b):
        print(f"REFUSED: the base snapshot in {tilde(lay.base_done)} is missing, not a folder or has white space", file=sys.stderr)
        return EXIT_INPUTS
    print(b)
    return 0


def add_input_args(p):
    p.add_argument("--dpo", required=True)
    p.add_argument("--dpo-sha256", required=True)
    p.add_argument("--control", required=True)
    p.add_argument("--control-sha256", required=True)
    p.add_argument("--manifest", required=True)
    p.add_argument("--manifest-sha256", default=None)
    p.add_argument("--work", default=None)
    p.add_argument("--no-fork-pin", action="store_true")
    p.add_argument("--show-yaml", action="store_true")
    p.add_argument("--p12-ruling", default=None)            # B225: the conductor's ruling past a failed P-12 (with its sha256)
    p.add_argument("--p12-ruling-sha256", default=None)


def cmd_prep(a):
    try:
        lines, facts = prep(a, write=a.write)
    except Pending as e:
        print(f"not started: an earlier step's output is not there ({e}); exit 4", flush=True)
        return 0 if a.pending_ok else EXIT_NOT_STARTED
    except (Refused, yaml.YAMLError, OSError) as e:
        print(f"REFUSED: {tilde(e)}", file=sys.stderr, flush=True)
        return EXIT_INPUTS
    for l in lines:
        print(l, flush=True)
    return 0


def record(lay):
    r = read_json(lay.record)
    if not isinstance(r, dict):
        raise Refused(f"{tilde(lay.record)} is missing: run prep --write first")
    return r


# ---------------------------------------------------------------- the step state and the estimate
def step_state(lay, step, n):
    """-> ('trained', state) | ('resume', dir, iteration) | ('start',)."""
    rd = lay.run_dir(step)
    final = rd / "final_training_checkpoint" / "state.json"
    if final.is_file():
        return ("trained", read_json(final) or {})
    if rd.is_dir():
        p, _ = PC.latest(rd)
        if p is not None:
            it, _ = PC.check(p)
            return ("resume", p, it)
    return ("start",)


def cmd_state(a):
    lay = Layout(a.work, a.epochs)
    try:
        n = record(lay)["n"]
    except Refused as e:
        print(f"REFUSED: {e}", file=sys.stderr)
        return EXIT_INPUTS
    s = step_state(lay, a.step, n)
    print(" ".join(str(x) if not isinstance(x, dict) else "" for x in s).strip())
    return 0


def est(step, remaining, epochs=1):
    """Planned seconds for `remaining` iterations. E = 1: night 5's figures. E > 1 (B229): night 5's measured rates (DPO 2.18 min,
    the control 0.82 min an iteration) and about 2 min a load."""
    if epochs != 1:
        return LOAD_N6[step] + RATE_N6[step] * max(remaining, 0)
    return LOAD_S[step] + RATE[step] * max(remaining, 0)


def cmd_est(a):
    lay = Layout(a.work, a.epochs)
    n = a.n if a.n else (record(lay).get("derived") or {}).get("iters", record(lay)["n"])     # the run's iterations (E x n)
    print(int(round(est(a.step, n - a.from_it, a.epochs))))
    return 0


# ---------------------------------------------------------------- the clock and W105's 07:00 rule (night 4b's, B218)
class Clock:
    """The real clock (Europe/Berlin), or a rehearsal's planted one that runs `speed` times faster from its start."""

    def __init__(self, fake=None, speed=1.0):
        self.fake = dt.datetime.fromisoformat(fake).astimezone(MT.TZ) if fake else None
        self.speed, self.m0 = float(speed), time.monotonic()

    def now(self):
        if self.fake is None:
            return dt.datetime.now(MT.TZ)
        return self.fake + dt.timedelta(seconds=(time.monotonic() - self.m0) * self.speed)


def morning(night_start):
    """W105: closed for new work from 07:00 to the night's start (m8_teacher.Cutoff with a 07:00 stop)."""
    return MT.Cutoff((7, 0), MT.parse_hhmm(night_start))


def at(t, hm):
    return t.replace(hour=hm[0], minute=hm[1], second=0, microsecond=0)


def clock_gate(now, night_start, est_s):
    """-> (ok, line). Before 07:00 (or from the night's start) any run starts; from 07:00 a run starts only if now + est_s <= 10:00."""
    if not morning(night_start).blocked(now):
        return True, f"[07:00] {now:%H:%M} Europe/Berlin: outside 07:00 to {night_start}; the run may start"
    end = now + dt.timedelta(seconds=est_s)
    if end <= at(now, TEN):
        return True, (f"[07:00] {now:%H:%M}: after 07:00, but the run's estimate ({est_s / 60:.0f} min) ends {end:%H:%M}, by 10:00 "
                      "(W105): it may start; SIGTERM to its guard at 10:00 if it still runs")
    return False, (f"STOP (exit 5): it is {now:%H:%M} Europe/Berlin, after 07:00 (W105), and the run's estimate ({est_s / 60:.0f} min) "
                   f"ends {end:%H:%M}, after 10:00; nothing new is started; a rerun resumes from its checkpoint")


def cmd_clock_gate(a):
    ok, line = clock_gate(Clock(a.fake_now).now(), a.night_start, a.est_s)
    print(line, flush=True)
    return 0 if ok else EXIT_CUTOFF


# ---------------------------------------------------------------- our own jobs, the lock
def other_jobs(a):
    """Every guarded job, trainer, teacher or generation job (night 3's pattern), except this process and its parent: an orphan of an
    earlier session of this chain counts too (no chain process of ours matches the pattern when this gate runs)."""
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
                    print(f"REFUSED: another night {night_of(a.epochs)} chain runs (pid {old}, lock {tilde(f)}); nothing started", file=sys.stderr)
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


def guard_args(step, log, hb, epochs=1):
    """The guard's flags (the one source for the chain and the plan): --max-restarts 0 and --other-retries 0, so a death returns to the
    chain, which reruns its gates and resumes from the newest checkpoint (once); --stall-min from the measured rate (STALL_MIN)."""
    return ["--stall-min", str(STALL_MIN), "--max-restarts", "0", "--other-retries", "0", "--heartbeat", str(hb), "--name",
            f"{chain_name(epochs)}_{label(step, epochs).lower()}", "--log", str(log)]


def cmd_guard_args(a):
    print(" ".join(guard_args(a.step, a.log, a.heartbeat, a.epochs)))
    return 0


# ---------------------------------------------------------------- the run (the guard as a child), the 07:00 rule, the trainable count
def trainable_ok(m_str, expect=TRAINABLE):
    """The fork prints the count in millions with 3 decimals (mlx_lm.tuner.utils.print_trainable_parameters)."""
    return m_str == f"{expect / 1e6:.3f}"


def cmd_watch(a):
    """Runs the guard (the command after `--`) as a child. The trainer's report lines (`Iter N: loss ...`, one per pair), the
    trainable-parameter line and the saves are repeated in --chain-log. The trainable count must be 28,672,000: another count sends
    SIGTERM to the GUARD and exits 3. W105: at 07:00 (07:00 to --night-start) the run continues if its own estimate (the later of its
    planned end and the projection from the iterations done in this session) ends by 10:00, else SIGTERM to the GUARD; a run that
    continues, or one that started after 07:00, gets SIGTERM at 10:00 if it still runs. Never SIGKILL, never the trainer itself.
    Exit: the guard's code; 3 for a wrong trainable count; 5 when the clock stopped it; 143 when this process was signalled."""
    cmd = a.cmd[1:] if a.cmd[:1] == ["--"] else a.cmd
    if not cmd:
        print("watch: no command", file=sys.stderr)
        return EXIT_REFUSED
    clock = Clock(a.fake_now, a.clock_speed)
    win = morning(a.night_start)
    chain_log = Path(a.chain_log)
    state = {"signalled": False}

    def say(msg):
        line = f"[{chain_name(a.epochs)} {dt.datetime.now():%H:%M:%S}] {label(a.step, a.epochs)}: {msg}"
        print(line, flush=True)
        with chain_log.open("a") as fh:
            fh.write(line + "\n")

    log = Path(a.log)
    log.parent.mkdir(parents=True, exist_ok=True)
    pos = log.stat().st_size if log.exists() else 0
    t0 = clock.now()
    child = subprocess.Popen(cmd)
    say(f"guard pid {child.pid} started (log {tilde(log)}; planned {a.est_s / 60:.0f} min; iterations {a.start_it + 1} to {a.total})")

    def on_signal(signum, _f):
        state["signalled"] = True

    signal.signal(signal.SIGTERM, on_signal)
    signal.signal(signal.SIGINT, on_signal)
    prog = {"it": a.start_it, "trainable": None}

    def drain():
        nonlocal pos
        if not log.exists():
            return
        with log.open("rb") as fh:
            fh.seek(pos)
            chunk = fh.read()
        if not chunk:
            return
        cut = chunk.rfind(b"\n") + 1
        pos += cut
        for line in chunk[:cut].decode("utf-8", "replace").splitlines():
            m = ITER.search(line)
            if m:
                prog["it"] = max(prog["it"], int(m.group(1)))
            t = TRAINABLE_LINE.search(line)
            if t and prog["trainable"] is None:
                prog["trainable"] = t.group(1)
            s = line.split("\r")[-1].lstrip()
            if s.startswith(SHOW):
                say(tilde(s)[:300])

    def estimate_end(n):
        end = t0 + dt.timedelta(seconds=a.est_s)
        done = prog["it"] - a.start_it
        if a.total and done > 0:
            rate = (n - t0).total_seconds() / done
            end = max(end, n + dt.timedelta(seconds=rate * max(a.total - prog["it"], 0)))
        return end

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
        elif prog["trainable"] is not None and not trainable_ok(prog["trainable"], a.expect_trainable) and code is None:
            reason = (f"the trainable count is {prog['trainable']}M, not {a.expect_trainable / 1e6:.3f}M (the start adapter's LoRA, "
                      "B100)")
            code = EXIT_SANITY
        elif not decided and win.blocked(n):
            decided = True
            end = estimate_end(n)
            if end <= at(n, TEN):
                deadline = at(n, TEN)
                say(f"07:00 (W105): the run's own estimate ends {end:%H:%M}, by 10:00: it continues (iteration {prog['it']} of "
                    f"{a.total}); SIGTERM to its guard at 10:00 if it still runs")
            else:
                reason = f"the 07:00 rule (W105: its own estimate ends {end:%Y-%m-%d %H:%M}, after 10:00)"
        elif deadline is not None and n >= deadline:
            reason = "10:00 (W105: the run was allowed past 07:00 until 10:00)"
        if reason and sent is None:
            sent = reason
            say(f"{reason}: SIGTERM to the guard (pid {child.pid}); the trainer is not signalled by this chain; iteration "
                f"{prog['it']} of {a.total}")
            child.send_signal(signal.SIGTERM)
        time.sleep(a.poll)
    rc = child.wait()
    drain()
    if prog["trainable"] is not None and not trainable_ok(prog["trainable"], a.expect_trainable):
        code = EXIT_SANITY
    say(f"guard exited {rc}; iteration {prog['it']} of {a.total}" + (f"; trainable {prog['trainable']}M" if prog["trainable"] else ""))
    if state["signalled"]:
        return 143
    if code is not None:
        return code
    if sent:
        return EXIT_CUTOFF
    return rc


# ---------------------------------------------------------------- the preflight: the fork's row check with the real tokenizer
def preflight_rows(tok, rows, max_seq=MAX_SEQ):
    """The fork's _prerendered_rows (mlx_lm_lora/trainer/datasets.py) without mlx: each row's ids are the tokenizer's ids of its texts
    (add_special_tokens False), the prompt ids are a proper prefix of both sides, no side is over max_seq. -> the list of bad rows."""
    bad = []

    def enc(t):
        return list(tok.encode(t, add_special_tokens=False))

    for r in rows:
        pid = enc(r["prompt_text"])
        if len(pid) != r["prompt_length"]:
            bad.append(f"{r['id']}: prompt_text has {len(pid)} ids, prompt_length {r['prompt_length']}")
            continue
        for s in ("chosen", "rejected"):
            ids = r[f"{s}_ids"]
            if enc(r[f"{s}_text"]) != ids:
                bad.append(f"{r['id']}: {s}_ids are not the tokenizer's ids of {s}_text")
            elif ids[:r["prompt_length"]] != pid or len(ids) <= r["prompt_length"] or len(ids) > max_seq:
                bad.append(f"{r['id']}: {s} prompt prefix or length")
    return bad


def cmd_preflight(a):
    lay = Layout(a.work, a.epochs)
    data = lay.data_dir(a.step) / "train.jsonl"
    try:
        rows = read_rows(data, f"{a.step} data")
    except Refused as e:
        print(f"REFUSED: {e}", file=sys.stderr)
        return EXIT_INPUTS
    from transformers import AutoTokenizer      # the class m8_pref_render renders with; tokenizer files only, no model
    tok = AutoTokenizer.from_pretrained(str(a.tokenizer), local_files_only=True)
    bad = preflight_rows(tok, rows)
    if bad:
        print(f"REFUSED: {len(bad)} row(s) of {tilde(data)} fail the fork's check with the base tokenizer: " + "; ".join(bad[:5]),
              file=sys.stderr)
        return EXIT_INPUTS
    print(f"[preflight] {a.step}: {len(rows)} rows of {tilde(data)}: every id list is the base tokenizer's encoding of its text, the "
          f"prompt a proper prefix, no side over {MAX_SEQ} (the fork's own check, before any load)", flush=True)
    return 0


# ---------------------------------------------------------------- the sanity checks after a run, and the step's record
def log_facts(log):
    """-> per iteration the last (loss, line), the trainable counts, the peak, the first and last report, whether the final save
    was logged. Every session of the step is in the same log."""
    its, trainable, peak, final = {}, [], 0.0, False
    text = Path(log).read_text(encoding="utf-8", errors="replace") if Path(log).is_file() else ""
    for line in text.splitlines():
        for part in line.split("\r"):
            m = ITER.search(part)
            if m:
                its[int(m.group(1))] = (m.group(2), part)
                p = PEAK.search(part)
                if p:
                    peak = max(peak, float(p.group(1)))
            t = TRAINABLE_LINE.search(part)
            if t:
                trainable.append(t.group(1))
            if SAVED_FINAL in part:
                final = True
    return {"its": its, "trainable": trainable, "peak_gb": peak, "final_saved": final, "present": bool(text)}


def check_step(lay, step):
    """-> facts; raises Sanity with every failure."""
    rec = record(lay)
    n, steps = rec["n"], rec["derived"]["optimizer_steps"]
    iters = rec["derived"].get("iters", n)          # E x n (B229); n at E = 1
    rd = lay.run_dir(step)
    bad = []
    st = read_json(rd / "final_training_checkpoint" / "state.json")
    if not isinstance(st, dict):
        bad.append("final_training_checkpoint/state.json is missing or not JSON")
        st = {}
    else:
        if st.get("iteration") != iters:
            bad.append(f"the final state's iteration is {st.get('iteration')}, not {iters}")
        if st.get("optimizer_step") != steps:
            bad.append(f"the final state's optimizer_step is {st.get('optimizer_step')}, not {steps}")
        if not isinstance(st.get("trained_tokens"), int) or st["trained_tokens"] <= 0:
            bad.append(f"the final state's trained_tokens is {st.get('trained_tokens')}")
    ad = rd / "adapters.safetensors"
    if not ad.is_file():
        bad.append("adapters.safetensors (the final adapter) is missing")
    else:
        try:
            check_adapter_file(ad)
        except Refused as e:
            bad.append(f"the final adapter: {e}")
    ac = read_json(rd / "adapter_config.json") or {}
    if {k: (ac.get("lora_parameters") or {}).get(k) for k in ("rank", "scale", "dropout", "keys")} != LORA or \
            ac.get("num_layers") != NUM_LAYERS:
        bad.append("adapter_config.json is missing or not the repeated LoRA parameters")
    f = log_facts(lay.log(step))
    if not f["present"]:
        bad.append(f"the run's log {tilde(lay.log(step))} is missing")
    if not f["trainable"]:
        bad.append("no 'Trainable parameters' line in the log")
    elif any(not trainable_ok(x) for x in f["trainable"]):
        bad.append(f"a trainable count other than {TRAINABLE / 1e6:.3f}M: {sorted(set(f['trainable']))}")
    its = f["its"]
    missing = sorted(set(range(1, iters + 1)) - set(its))
    if missing:
        bad.append(f"no report line for iteration(s) {missing[:5]}" + (" ..." if len(missing) > 5 else ""))
    nonfinite = []
    for i, (v, _) in sorted(its.items()):
        try:
            ok = math.isfinite(float(v))
        except ValueError:
            ok = False
        if not ok:
            nonfinite.append(i)
    if nonfinite:
        bad.append(f"non-finite loss at iteration(s) {nonfinite[:5]}")
    if its and max(its) != iters:
        bad.append(f"the last report line is iteration {max(its)}, not {iters}")
    if not f["final_saved"]:
        bad.append("the log has no 'Saved final weights' line")
    if step == "H1" and its and not all(REWARDS.search(line) for _, line in its.values()):
        bad.append("a DPO report line has no chosen_r / rejected_r (another trainer mode?)")
    if bad:
        raise Sanity("; ".join(bad))
    return {"n": n, "iters": iters, "state": st, "log": f}


def cmd_check(a):
    lay = Layout(a.work, a.epochs)
    try:
        c = check_step(lay, a.step)
    except (Sanity, Refused) as e:
        print(f"SANITY FAILED: {a.step}: {tilde(e)}", file=sys.stderr, flush=True)
        return EXIT_SANITY
    f = c["log"]
    last = f["its"][max(f["its"])]
    print(f"[sanity] {label(a.step, a.epochs)}: final state iteration {c['iters']}, optimizer_step {c['state']['optimizer_step']}, trained_tokens "
          f"{c['state']['trained_tokens']}; adapters.safetensors {TRAINABLE:,} elements; trainable {f['trainable'][-1]}M in "
          f"{len(f['trainable'])} session(s); report lines 1 to {c['iters']}, every loss finite, last loss {last[0]}; peak "
          f"{f['peak_gb']:.1f} GB", flush=True)
    return 0


def report_values(line):
    out = {}
    m = ITER.search(line)
    if m:
        out["it"], out["loss"] = int(m.group(1)), float(m.group(2))
    r = REWARDS.search(line)
    if r:
        out["chosen_r"], out["rejected_r"] = float(r.group(1)), float(r.group(2))
    lr = LR.search(line)
    if lr:
        out["lr"] = float(lr.group(1))
    return out


def sessions_of(lay, step):
    if not lay.sessions.exists():
        return []
    return [s for s in (json.loads(l) for l in lay.sessions.read_text().splitlines() if l.strip()) if s.get("step") == step]


def cmd_session(a):
    lay = Layout(a.work, a.epochs)
    s, e = dt.datetime.fromisoformat(a.start), dt.datetime.fromisoformat(a.end)
    lay.sessions.parent.mkdir(parents=True, exist_ok=True)
    with lay.sessions.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps({"step": a.step, "start": a.start, "end": a.end, "rc": a.rc,
                             "wall_s": round(max((e - s).total_seconds(), 0.0), 1)}, sort_keys=True) + "\n")
    return 0


def cmd_finish_step(a):
    lay = Layout(a.work, a.epochs)
    try:
        c = check_step(lay, a.step)
    except (Sanity, Refused) as e:
        print(f"SANITY FAILED: {a.step}: {tilde(e)}", file=sys.stderr)
        return EXIT_SANITY
    rec = record(lay)
    rd, f = lay.run_dir(a.step), c["log"]
    its = f["its"]
    ses = sessions_of(lay, a.step)
    first = report_values(its[1][1])
    lr_steps = [report_values(its[i][1]).get("lr") for i in range(ACCUM, c["iters"] + 1, ACCUM)]
    done = {"done": True, "step": a.step, "mode": MODE[a.step], "what": WHAT[a.step], "finished": iso(),
            "rehearsal": a.rehearsal == "yes", "n": c["n"], "iters": c["iters"], "optimizer_steps": rec["derived"]["optimizer_steps"],
            "epochs": rec["derived"].get("epochs", 1), "yaml": rel(lay.yaml(a.step)), "yaml_sha256": sha_file(lay.yaml(a.step)),
            "resume_yaml_sha256": sha_file(lay.yaml(a.step, True)), "data_sha256": sha_file(lay.data_dir(a.step) / "train.jsonl"),
            "start_adapter_sha256": rec["earlier"]["adapter_sha256"], "reference_tree_hash": rec["earlier"]["reference_tree_hash"]
            if a.step == "H1" else None,
            "adapter_sha256": sha_file(rd / "adapters.safetensors"), "adapter_config_sha256": sha_file(rd / "adapter_config.json"),
            "final_state": c["state"],
            "tokens": {"trained_tokens": c["state"].get("trained_tokens"), **rec["tokens"][a.step],
                       "note": "trained_tokens is the fork's count (the answer and closure tokens it trained on, both sides for DPO); "
                               "sequence_tokens and answer_tokens are counted from the data file for one epoch"},
            "wall_s": round(sum(s.get("wall_s", 0.0) for s in ses), 1), "sessions": len(ses),
            "session_rcs": [s.get("rc") for s in ses], "peak_mem_gb": round(f["peak_gb"], 3),
            "first_report": first, "last_report": report_values(its[c["iters"]][1]),
            "lr_by_optimizer_step": lr_steps, "planned_lr": [float(f"{x:.6e}") for x in planned_lr(rec["derived"])]}
    if a.epochs != 1:                   # B229: the label and the passes (night 5's done files keep their keys)
        done["label"] = label(a.step, a.epochs)
        done["tokens"]["note"] += f"; this run makes {a.epochs} passes over the file (E = {a.epochs})"
    if a.step == "H1":
        done["first_report"]["note"] = ("before the first update the policy (base + the start adapter) and the reference (the fused "
                                        f"start checkpoint) agree, so the loss is near ln 2 = {math.log(2):.3f} with rewards near 0; a "
                                        "diagnostic, not a gate")
    atomic_json(lay.done(a.step), done)
    print(f"[done] {label(a.step, a.epochs)}: {tilde(lay.done(a.step))}: n {c['n']}, iters {c['iters']}, trained_tokens {done['tokens']['trained_tokens']}, sequence "
          f"tokens {done['tokens']['sequence_tokens']}, wall {done['wall_s'] / 3600:.2f} h over {done['sessions']} session(s), peak "
          f"{done['peak_mem_gb']:.1f} GB; first report loss {first.get('loss')}", flush=True)
    return 0


def cmd_check_done(a):
    """A step whose .done exists is skipped: its record must name the run's n and the current YAML and data."""
    lay = Layout(a.work, a.epochs)
    d = read_json(lay.done(a.step))
    try:
        rec = record(lay)
    except Refused as e:
        print(f"SANITY FAILED: {e}", file=sys.stderr)
        return EXIT_SANITY
    bad = []
    if not isinstance(d, dict) or d.get("done") is not True:
        bad.append(f"{lay.done(a.step).name} is not a done record")
    else:
        if d.get("n") != rec["n"]:
            bad.append(f"it says n {d.get('n')}, the record {rec['n']}")
        if d.get("iters") != (rec.get("derived") or {}).get("iters", rec["n"]):
            bad.append(f"it says iters {d.get('iters')}, the record {(rec.get('derived') or {}).get('iters')}")
        if d.get("yaml_sha256") != sha_file(lay.yaml(a.step)):
            bad.append("its YAML sha256 is not the YAML's")
        if d.get("data_sha256") != sha_file(lay.data_dir(a.step) / "train.jsonl"):
            bad.append("its data sha256 is not the data's")
    if bad:
        print(f"SANITY FAILED: {a.step}: " + "; ".join(bad), file=sys.stderr)
        return EXIT_SANITY
    print(json.dumps({k: d.get(k) for k in ("n", "wall_s", "peak_mem_gb", "sessions")} | {"trained_tokens": d["tokens"]["trained_tokens"]},
                     sort_keys=True))
    return 0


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
    phase = ("M8 night 5: line H, DPO and its matched control (scripts/m8_night5.sh)" if a.epochs == 1 else
             f"M8 night 6: line H rerun at {a.epochs} epochs, H1e{a.epochs} DPO and H2e{a.epochs} its matched control "
             f"(scripts/m8_night5.sh --epochs {a.epochs}, B229)")
    atomic_json(a.file, {"ts": iso(), "phase": phase,
                         "kind": "job", "state": a.state, "needs_human": a.needs_human == "yes", "note": a.note})
    return 0


def cmd_marker(a):
    lay = Layout(a.work, a.epochs)
    rec = record(lay)
    steps = {s: read_json(lay.done(s)) for s in STEPS}
    mk = {"done": True, "finished": iso(), "rehearsal": a.rehearsal == "yes", "n": rec["n"],
          "record_sha256": sha_file(lay.record), "pins": rec["pins"],
          "steps": {label(s, a.epochs): {k: (v or {}).get(k) for k in ("n", "wall_s", "sessions", "peak_mem_gb", "tokens",
                                                                        "adapter_sha256", "yaml_sha256")} for s, v in steps.items()}}
    if a.epochs != 1:                   # B229: night 6's marker names its passes (night 5's keeps its keys)
        d = rec["derived"]
        mk.update({"night": 6, "epochs": a.epochs, "iters": d["iters"], "optimizer_steps": d["optimizer_steps"],
                   "row_order_per_update": (rec.get("row_order") or {}).get("per_update")})
        for s, v in steps.items():
            mk["steps"][label(s, a.epochs)]["iters"] = (v or {}).get("iters")
    early = rec.get("earlier") or {}
    if early.get("p12_ruling_sha256"):  # B225
        mk.update({"p12": f"P-12 failed; DPO ran under ruling {early['p12_ruling_sha256']}",
                   "p12_ruling": {"path": early.get("p12_ruling"), "sha256": early["p12_ruling_sha256"]},
                   "exports": "wait for the Owner (P-12 failed, freeze 1.1 (b)); no export step exists in this chain"})
    atomic_json(lay.marker, mk)
    print(f"[marker] {tilde(lay.marker)}")
    return 0


# ---------------------------------------------------------------- the plan (the dry run)
def cmd_plan(a):
    lay = Layout(a.work, a.epochs)

    def p(s):
        print("[plan] " + s, flush=True)
    ep = a.epochs
    if ep == 1:
        p(f"M8 night 5 (B223): fit plan line H: H1 DPO, then H2 the matched control; nothing is run and nothing is written")
    else:
        p(f"M8 night 6 (B229, the Owner's item 63): line H rerun at E = {ep} epochs over the same pairs: H1e{ep} DPO, then H2e{ep} the "
          "matched control, each a fresh run from LoRA's final SFT adapter; nothing is run and nothing is written")
    p(f"night start {a.night_start} (--night-start; W106: the time the chain starts, 22:00 before 07:56; fixed for the night)")
    try:
        lines, facts = prep(a, write=False)
    except Pending as e:
        p(f"not started: an earlier step's output is not there ({e}); the real start exits 4 until it is")
        return 0 if a.pending_ok else EXIT_NOT_STARTED
    except (Refused, yaml.YAMLError, OSError) as e:
        print(f"REFUSED: {tilde(e)}", file=sys.stderr, flush=True)
        return EXIT_INPUTS
    for l in lines:
        print(l, flush=True)
    n = facts["n"]
    it_n = facts["derived"]["iters"]                # E x n (B229); n at E = 1
    base = tilde(facts["early"]["base"])
    py, tpy, train = ".venv/bin/python", a.tpy, a.train
    p("gates before every guarded run, in this order: 1 cutoff (night 2's cutoff-check --night-start; 07:55 to the night's start "
      "closed; exit 5); 2 the 07:00 rule (W105: from 07:00 a run starts only if its estimate ends by 10:00; exit 5); 3 our own jobs (no "
      f"guarded job, trainer, teacher or generation job; waits {a.others_wait_min:g} min, then exit 2); 4 {py} "
      "scripts/m8_night3_lib.py train-gate --need-free-gib N (W2: no active or waiting request, waits 10 min, then exit 2; room = "
      "memory_pressure free minus the size of every loaded model >= N GiB; swap < 1 GB)")
    if ep == 1:
        p(f"memory bars (PROPOSED for H1, for the conductor's ruling): H1 {ROOM_GIB['H1']:.0f} GiB (DPO's measured peak {DPO_PEAK_GB} GB "
          f"= {DPO_PEAK_GB * 1e9 / 2**30:.1f} GiB, plus about 35 %); H2 {ROOM_GIB['H2']:.0f} GiB (ruled in freeze 7.1; the fork's SFT "
          "peak at 8k was 96.9 GB, B121)")
    else:
        p(f"memory bars as night 5's: {label('H1', ep)} {ROOM_GIB['H1']:.0f} GiB (ruled, work/m8/night5/rulings.md 2), "
          f"{label('H2', ep)} {ROOM_GIB['H2']:.0f} GiB (freeze 7.1); night 5's measured peaks (its done files): DPO 205.1 GB = 191.0 "
          "GiB, the control 94.2 GB; the same rows each epoch, so no higher peak is expected (inferred)")
    p("during a run: at 07:00 it continues if its own estimate ends by 10:00, else SIGTERM to its guard; SIGTERM at 10:00 to a run "
      f"allowed past 07:00; never SIGKILL; a stop loses at most the iterations since the last save (save_every {facts['derived']['save_every']})")
    p(f"the chain loads and unloads no model on the server and sends it no request; W84's DeepSeek pre-step is the launcher's")
    p(f"lock {tilde(lay.lock)}; marker {tilde(lay.marker)}; steps {tilde(lay.steps_file)}; sessions {tilde(lay.sessions)}; ledger "
      f"{tilde(lay.ledger)}; HEARTBEAT {tilde(lay.hb)}; status {tilde(lay.status)}; chain log {tilde(lay.logs / (lay.name + '.log'))}")
    for step in STEPS:
        e = int(est(step, it_n, ep))
        lo = int(LOAD_S[step] + RATE_LOW[step] * n)
        if ep == 1:
            p(f"{step} {WHAT[step]} (planned {e / 60:.0f} min" + (f", {lo / 60:.0f} at 50 s a row" if step == "H2" else "")
              + f"; inferred): skip when {tilde(lay.done(step))} exists (its n, YAML and data checked)")
        else:
            p(f"{label(step, ep)} {WHAT[step]}: {it_n} iterations ({ep} x {n}), {it_n // ACCUM} optimiser steps (planned {e / 60:.0f} "
              f"min = {LOAD_N6[step] / 60:.0f} min load + {it_n} x {RATE_N6[step] / 60:.2f} min, night 5's measured rate; inferred): "
              f"skip when {tilde(lay.done(step))} exists (its n, iters, YAML and data checked)")
        p(f"   preflight (a real run only; tokenizer files only): work/m8/venv/bin/python scripts/m8_night5_lib.py preflight --step "
          f"{step} --tokenizer {base}" + ("" if ep == 1 else f" --epochs {ep}"))
        g = " ".join(guard_args(step, tilde(lay.log(step)), tilde(lay.hb), ep))
        p(f"   start:  {tpy} scripts/run_guarded.py {g} -- {tpy} {tilde(train)} -c {tilde(lay.yaml(step))}")
        p(f"   resume: {tpy} scripts/run_guarded.py {g} -- {tpy} {tilde(train)} -c {tilde(lay.yaml(step, True))} --resume-checkpoint "
          f"<the newest complete NNNNNNN_training_checkpoint of {tilde(lay.run_dir(step))} (scripts/m8_pref_ckpt.py latest)>")
        p(f"   gate room {ROOM_GIB[step]:.0f} GiB; after it (exit 3): the final state (iteration {it_n}, optimizer_step {it_n // ACCUM}), the "
          f"adapter's {TRAINABLE:,} elements, the trainable line {TRAINABLE / 1e6:.3f}M, report lines 1 to {it_n} all finite, the final "
          f"save; then {tilde(lay.done(step))} (tokens, wall time, peak memory)")
    p("H3: not in this chain. The freeze places no DPO or control development answers in line H (fit plan line H is DPO and the "
      "control only; P-18's 40 development answers are line L's, at 4-bit, for GRPO). Later work: line I (the fuses and the 4-bit "
      "exports of each arm), then line J (Q4's answers, BF16 and 4-bit, and the baseline)")
    if ep == 1:
        tot = int(est("H1", n) + est("H2", n))
        p(f"planned total {tot / 3600:.2f} h at n = {n} (inferred from 126 s a pair and 60 s a control row; {int(est('H1', n) + LOAD_S['H2'] + RATE_LOW['H2'] * n) / 3600:.2f} h at 50 s)")
        return 0
    e1, e2 = est("H1", it_n, ep), est("H2", it_n, ep)
    tot = int(e1 + e2)
    p(f"planned total {tot / 3600:.2f} h ({tot / 60:.0f} min) at n = {n}, E = {ep}: {it_n} iterations an arm (inferred from night 5's "
      f"measured 2.18 and 0.82 min an iteration and about 2 min a load)")
    for line in night_plan(a.night_start, e1, e2, ep):
        p(line)
    return 0


def night_plan(night_start, e1, e2, ep):
    """B229: the planned clock of a start at the night's start: each run's start and end, the 07:00 rule (W105) at each start, and the
    slack to 07:00 (inferred from the estimates; the gates decide at run time)."""
    hm = MT.parse_hhmm(night_start)
    t0 = dt.datetime.now(MT.TZ).replace(hour=hm[0], minute=hm[1], second=0, microsecond=0)
    t1 = t0 + dt.timedelta(seconds=e1)
    t2 = t1 + dt.timedelta(seconds=e2)
    seven = at(t0 + dt.timedelta(days=1), (7, 0)) if hm >= (7, 0) else at(t0, (7, 0))
    out = []
    for s, a0, est_s in (("H1", t0, e1), ("H2", t1, e2)):
        ok, line = clock_gate(a0, night_start, est_s)
        out.append(f"clock: {label(s, ep)} starts {a0:%H:%M}, ends {a0 + dt.timedelta(seconds=est_s):%H:%M} (planned); the 07:00 rule "
                   f"at its start: {'open' if ok else 'CLOSED'}")
    slack = (seven - t2).total_seconds() / 3600
    out.append(f"clock: a start at {night_start} ends {t2:%H:%M} (planned), {'before' if slack >= 0 else 'AFTER'} 07:00 (W105) with "
               f"{slack:.1f} h slack; the cutoff (night 2's cutoff-check) is open from {night_start} to 07:55")
    return out


# ---------------------------------------------------------------- the end notice (totals only)
CAP = 64.0


def notice_subject(epochs):
    """The end notice's subject (the notifier's --subject); B229: night 6's says night 6 and E."""
    if epochs == 1:
        return "M8 night 5: line H (H1 DPO, H2 the matched control) exited"
    return f"M8 night 6, E = {epochs}: line H rerun (H1e{epochs} DPO, H2e{epochs} the matched control) exited"


def cmd_notice(a):
    if a.subject:
        print(notice_subject(a.epochs))
        return 0
    ep = a.epochs
    nt = night_of(ep)
    lay = Layout(a.root, ep)
    launch_log = Path(a.launch_log) if a.launch_log else (Path(a.root) / f"night{nt}_launch.log" if a.root else
                                                          Path(f"runs/m8/logs/m8_night{nt}_launch.log"))
    steps = {}
    if lay.steps_file.exists():
        for l in lay.steps_file.read_text().splitlines():
            if l.strip():
                s = json.loads(l)
                steps[s["step"]] = s
    hours, total = {s: 0.0 for s in STEPS}, 0.0
    if lay.ledger.exists():
        for l in lay.ledger.read_text().splitlines():
            c = [x.strip() for x in l.strip().strip("|").split("|")]
            if len(c) >= 6 and re.fullmatch(r"\d{4}-\d\d-\d\d", c[0]):
                try:
                    h = float(c[3])
                except ValueError:
                    continue
                total += h
                m = re.match(rf"night {nt} ({label('H1', ep)}|{label('H2', ep)}) ", c[4])
                if m:
                    hours[m.group(1)[:2]] += h
    rec = read_json(lay.record) or {}
    parts = [f"n {rec.get('n', '?')} pairs" + (f" ({rec['derived']['optimizer_steps']} optimiser steps)" if rec.get("derived") else "")]
    if ep != 1:
        parts[0] = (f"n {rec.get('n', '?')} pairs x E = {ep} epochs" + (f" = {rec['derived']['iters']} iterations "
                    f"({rec['derived']['optimizer_steps']} optimiser steps) an arm" if rec.get("derived") else ""))
    rs = (rec.get("earlier") or {}).get("p12_ruling_sha256")
    if rs:                              # B225
        parts.append(f"P-12 failed; the fused reference was accepted under ruling {rs}; the exports wait for the Owner")
    for st in STEPS:
        s, d = steps.get(label(st, ep)), read_json(lay.done(st))
        name = f"{label(st, ep)} ({WHAT[st]})"
        if s is None and d is None:
            parts.append(f"{name}: not reached")
            continue
        what = f"{name}: {(s or {}).get('state', 'done')} at {hhmm((s or {}).get('end'))} (rc {(s or {}).get('rc')})"
        if d:
            t = d.get("tokens") or {}
            what += (f"; n {d.get('n')}" + ("" if ep == 1 else f", iters {d.get('iters')}") +
                     f"; trained tokens {t.get('trained_tokens')}, sequence tokens {t.get('sequence_tokens')}; wall "
                     f"{(d.get('wall_s') or 0) / 3600:.2f} h over {d.get('sessions')} session(s); peak {d.get('peak_mem_gb')} GB")
            if st == "H1" and d.get("first_report", {}).get("loss") is not None:
                what += f"; first loss {d['first_report']['loss']} (ln 2 = 0.693)"
        elif s and s.get("note"):
            what += f"; {str(s['note'])[:160]}"
        parts.append(what + f"; {hours[st]:.2f} Studio h")
    stt = read_json(lay.status) or {}
    if lay.marker.exists():
        state = f"exit 0, marker {lay.marker.name} written"
    else:
        last = ""
        if launch_log.exists():
            ll = [l for l in launch_log.read_text(errors="replace").splitlines() if l.strip()]
            last = ll[-1][:200] if ll else ""
        state = (f"STOPPED without the marker: status {stt.get('state', '?')}, needs_human {stt.get('needs_human', '?')}: "
                 f"{str(stt.get('note', ''))[:200]}" + (f"; launcher: {last}" if last else ""))
    head = ("M8 night 5 (B223: line H, DPO and its matched control)" if ep == 1 else
            f"M8 night 6, E = {ep} (B229: line H rerun at {ep} epochs, DPO and its matched control)")
    print(f"{head} exited ({state}). " + "; ".join(parts) +
          f". Night {nt}: {sum(hours.values()):.2f} Studio h; M8 ledger total {total:.2f} h of the {CAP:.0f} h cap (W100). Automatic notice "
          "from the chain's own records; the conductor's checked report follows.")
    return 0


def hhmm(s):
    try:
        return dt.datetime.fromisoformat(s).strftime("%H:%M")
    except (TypeError, ValueError):
        return "?"


# ---------------------------------------------------------------- the parser
def build_parser():
    ap = argparse.ArgumentParser(prog="m8_night5_lib", description="M8 night 5's helpers (B223)")
    sub = ap.add_subparsers(dest="cmd", required=True)

    def add(name, fn):
        p = sub.add_parser(name)
        p.set_defaults(fn=fn)
        p.add_argument("--epochs", type=int, default=1)     # B229: 1 (night 5, the default), 2 or 3 (night 6)
        return p

    p = add("prep", cmd_prep)
    add_input_args(p)
    p.add_argument("--write", action="store_true")
    p.add_argument("--pending-ok", action="store_true")
    p = add("plan", cmd_plan)
    add_input_args(p)
    p.add_argument("--night-start", required=True)
    p.add_argument("--others-wait-min", type=float, default=60.0)
    p.add_argument("--pending-ok", action="store_true")
    p.add_argument("--tpy", default="work/m8/venv/bin/python")
    p.add_argument("--train", default="-m mlx_lm_lora.train")
    p = add("base", cmd_base)
    p.add_argument("--work", default=None)
    for name, fn in (("state", cmd_state), ("check", cmd_check), ("check-done", cmd_check_done)):
        p = add(name, fn)
        p.add_argument("--step", required=True, choices=STEPS)
        p.add_argument("--work", default=None)
    p = add("est", cmd_est)
    p.add_argument("--step", required=True, choices=STEPS)
    p.add_argument("--from-it", type=int, default=0)
    p.add_argument("--n", type=int, default=0)
    p.add_argument("--work", default=None)
    p = add("clock-gate", cmd_clock_gate)
    p.add_argument("--night-start", required=True)
    p.add_argument("--est-s", type=float, required=True)
    p.add_argument("--fake-now", default=None)
    p = add("others", cmd_others)
    p.add_argument("--wait-min", type=float, default=60.0)
    p.add_argument("--stub-others", default=None)
    p.add_argument("--no-sleep", action="store_true")
    p = add("lock", cmd_lock)
    p.add_argument("action", choices=("acquire", "release"))
    p.add_argument("--file", required=True)
    p.add_argument("--pid", type=int, required=True)
    p = add("guard-args", cmd_guard_args)
    p.add_argument("--step", required=True, choices=STEPS)
    p.add_argument("--log", required=True)
    p.add_argument("--heartbeat", required=True)
    p = add("watch", cmd_watch)
    p.add_argument("--step", required=True, choices=STEPS)
    p.add_argument("--log", required=True)
    p.add_argument("--chain-log", required=True)
    p.add_argument("--night-start", required=True)
    p.add_argument("--est-s", type=float, required=True)
    p.add_argument("--total", type=int, default=0)
    p.add_argument("--start-it", type=int, default=0)
    p.add_argument("--expect-trainable", type=int, default=TRAINABLE)
    p.add_argument("--poll", type=float, default=10.0)
    p.add_argument("--fake-now", default=None)
    p.add_argument("--clock-speed", type=float, default=1.0)
    p.add_argument("cmd", nargs=argparse.REMAINDER)
    p = add("preflight", cmd_preflight)
    p.add_argument("--step", required=True, choices=STEPS)
    p.add_argument("--tokenizer", required=True)
    p.add_argument("--work", default=None)
    p = add("finish-step", cmd_finish_step)
    p.add_argument("--step", required=True, choices=STEPS)
    p.add_argument("--work", default=None)
    p.add_argument("--rehearsal", default="no", choices=("yes", "no"))
    p = add("session", cmd_session)
    p.add_argument("--step", required=True, choices=STEPS)
    p.add_argument("--start", required=True)
    p.add_argument("--end", required=True)
    p.add_argument("--rc", type=int, required=True)
    p.add_argument("--work", default=None)
    p = add("step-record", cmd_step_record)
    for k in ("--file", "--step", "--state", "--start", "--end"):
        p.add_argument(k, required=True)
    p.add_argument("--rc", type=int, default=0)
    p.add_argument("--counts", default=None)
    p.add_argument("--note", default="")
    p = add("status", cmd_status)
    p.add_argument("--file", required=True)
    p.add_argument("--state", required=True)
    p.add_argument("--needs-human", default="no")
    p.add_argument("--note", required=True)
    p = add("marker", cmd_marker)
    p.add_argument("--work", default=None)
    p.add_argument("--rehearsal", default="no", choices=("yes", "no"))
    p = add("notice", cmd_notice)
    p.add_argument("--root", default=None)
    p.add_argument("--launch-log", default=None)
    p.add_argument("--subject", action="store_true")           # B229: print the notice's subject only
    return ap


def main(argv=None):
    a = build_parser().parse_args(argv)
    if a.epochs not in EPOCHS_ALLOWED:
        print(f"REFUSED: --epochs is 1, 2 or 3 (B229), not {a.epochs}; nothing started", file=sys.stderr)
        return EXIT_INPUTS
    if IMPORT_ERROR is not None and a.cmd != "preflight":
        print(f"REFUSED: {a.cmd} needs scripts/m8_teacher.py's imports ({IMPORT_ERROR}); run it with .venv/bin/python", file=sys.stderr)
        return EXIT_INPUTS
    return a.fn(a)


if __name__ == "__main__":
    sys.exit(main())
