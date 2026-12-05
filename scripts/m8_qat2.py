#!/usr/bin/env python
"""M8 (KAF-5) B250: QAT-2, line M (2) — SFT-mode QAT at 2 bits for one epoch on the final checkpoint (freeze v8 4.4, W129 (2);
the interface is B247's contract, runs/m8/reports/b247_line_mn_contract.md, section 2.5).

  work/m8/venv/bin/python scripts/m8_qat2.py data   --rows work/m8/sft/rows_h17.jsonl --out DIR [--order-seed 1] [--tokenizer DIR]
  work/m8/venv/bin/python scripts/m8_qat2.py config --model DIR --data DIR --run DIR --out FILE [--write]
  work/m8/venv/bin/python scripts/m8_qat2.py train  --config FILE [--until YYYY-MM-DDTHH:MM] [--cap-gb 250]
  common: [--stub [--stub-n N --stub-step-s X --stub-fail PHASE --stub-watchdog PHASE --stub-fail-times N --stub-sigterm-at K]]
          [--dry-run]
          [--fake-now ISO --clock-speed X]

data (CPU, no mlx). The 219 H-17 rows (sha256 pinned, refused otherwise), each rendered by scripts/m8_train.py's own row builder
(build_example with template_traits: the prompt as RE serves it, ending with the empty thought channel, then the answer and the
template's closure; the loss mask is the prompt length), as the fork's pre-rendered rows (format kaf5_prerendered_v1, read by
mlx_lm_lora.trainer.datasets in sft mode; the chosen side is the trained sequence, and the rejected side repeats it because the
loader checks both sides and the SFT dataset reads only the chosen one). The rows are permuted by numpy
default_rng(--order-seed).permutation and written to DIR/train.jsonl in that order. The order the fork's sampler will read at
seed 0 with sample_without_replacement (mlx_lm_lora/trainer/sampling.py: RandomState([seed, epoch]).permutation, batch 1) is
predicted with the fork's own EpochSampler (its source compiled with mlx stubbed, as night 5 and 6 did) and checked against numpy;
DIR/order.json records {order_seed, sampler_seed, rows_sha256, file_order_sha256 (the fork's rows fingerprint: sha256 of the ids
in file order), read_order_ids (the first 216), read_order_sha256, dropped_ids (3), ...}. A rerun that would write the same bytes
is a no-op; different bytes are refused (6). --tokenizer: the frozen base snapshot by default (m8_gen.default_base_tokenizer).

config (CPU). Writes the fork's YAML once (refuses to overwrite a different one: 6). Every value is fixed and refused if changed:
the contract's keys, plus `train: true` (the fork trains only with it) and the defaults night 6 wrote out (sft_loss_type,
val_batches, load_in_*, efficient_long_context, recurrence_chunk_size). The start check the fork lacks: learning_rate equals
lr_schedule.arguments[0], qat_bits is written as 2, qat_start_step is 1 (B242: at 2 or more a trace made before the hooks is
replayed and QAT is silently skipped). Every key must be one of the fork's CONFIG_DEFAULTS and none may be shadowed by a non-None
argparse default (read from the fork's train.py by its syntax tree). The model's tokenizer.json and chat_template.jinja must be
the bytes the rows were rendered with.

train. Runs the fork in process: mlx_lm_lora.train.main() with the YAML, its run() given a TrainingCallback, as
`mlx_lm_lora.train -c FILE` runs (the fork at 017ba2f, clean). One line per iteration (steps_per_report 1):
  QAT2 ITER it=<k>/216 step=<j>/27 qat=<0|1> loss=<x> lr=<x> tok_s=<x> peak_gb=<x>
and QAT2 SAVE it=<k>, QAT2 RESUME from=<dir>, QAT2 MEM ... (every 60 s), QAT2 END rc=<n>. No row text is printed.
Checks while it runs (a failed check ends the run with exit 1 and no record):
  - every row read is order.json's prediction at its iteration (the first 8 are logged as such);
  - qat is 0 in update 1 and 1 from update 2 on (the hooks go in after the first optimiser step at qat_start_step 1); qat is
    read from the fork's _ACTIVE_QAT before each step;
  - the fake quantiser is traced (probe 2's PROBE2_QAT_COUNT method: a counter on sft_trainer._affine_fake_quantize_tensor)
    in every QAT iteration whose compiled-step key (sequence length, first microbatch of an update, update) is new in the
    process since the hooks went in. Python calls happen only while mx.compile traces, so a QAT iteration that replays a QAT
    trace of the same key adds none; a new key that adds none would be a replayed trace without QAT (B242's finding).
At the end RUN/qat2.done: {done, run_dir, adapter_file, adapter_sha256, iters, steps, qat_steps, yaml_sha256, order_read_sha256,
source{dir, tree_hash}, trained_tokens, final_loss, peak_gb, resumed_from, script_sha256, finished, ...}. The per-iteration
records (ids, losses, counts; no text) are in RUN/qat2_log.jsonl.

Resume: the same command finds the newest complete training-state checkpoint in RUN (state.json present, its iteration equal to
the folder's number) and passes it as --resume-checkpoint; the YAML is unchanged. The fork reinstalls the hooks
(sft_trainer.py: progress.optimizer_step >= qat_start_step) and continues its sampler at the checkpoint's position. Saves every
16 iterations, so a stop loses at most 16.
Stops: SIGTERM ends the process with 143 at once (outside a save) or right after the save in progress; the resume point is the
fork's last save. --until: nothing starts at or after it; while the run is in progress it stops with 5 at the first save at or
after it (the fork reports an iteration, then saves it; the stop comes after save_checkpoint has returned, so the save is on disk).
The 250 GB watchdog (a thread on mx.get_active_memory) ends the process with 9.
Exit codes (contract 1.1): 0 done, 1 failed, 5 --until, 6 refused (arguments or inputs; nothing written), 9 watchdog, 143 SIGTERM.

--stub: no mlx import; data, config and train write files of the real names and shape (small) and print the same lines; train
stub runs --stub-n iterations (216) of --stub-step-s seconds, saves every 16, honours --until and resumes from its own saves.
Its adapter is a real one for the YAML's model (B250, for the chain's rehearsal: M2b fuses it and W114 (1) checks it): the fork's
adapter_config.json, and adapters.safetensors (plus NNNNNNN_adapters.safetensors at each periodic save) with an F32 lora_a [in, r]
and lora_b [r, out] pair for every module of the 7 keys in every layer of the model folder, named as the fork names them; the
values are seeded by the iteration, so a resumed stub run ends with the straight one's adapter. Without a model folder (the
pure stub tests) it is a small adapter of two synthetic layers. No mlx: the safetensors are written with numpy.
--stub-fail PHASE (exit 1), --stub-watchdog PHASE (exit 9) and --stub-sigterm-at K (SIGTERM to itself after iteration K) fire
once per output folder (a counter file records it), so the chain's retry with the same command goes on from the save.
--stub-fail-times N (default: the environment's M8_STUB_FAIL_TIMES, else 1): --stub-fail and --stub-watchdog fire on the first N
runs of the folder instead, e.g. 2 for a run that fails twice (the chain's "fails twice" rule). SIGTERM stays once.
PHASE: load, train (after the middle iteration), end (before the record), or it:K.
--dry-run prints the command, inputs, outputs and planned seconds, and writes nothing (no model is loaded).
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
import subprocess
import sys
import threading
import time
import types
from pathlib import Path
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[1]
for _p in (str(ROOT), str(ROOT / "scripts")):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import m8_line_i_lib as LI  # noqa: E402  atomic_json and tree_hash (contract 1.3); numpy, no mlx

NAME = "m8_qat2"
TZ = ZoneInfo("Europe/Berlin")
EXIT_DONE, EXIT_FAILED, EXIT_UNTIL, EXIT_INPUTS, EXIT_WATCHDOG, EXIT_SIGTERM = 0, 1, 5, 6, 9, 143

H17_SHA256 = "a6c1c2b094b1a9533854ebb93434ac9452fb295a97ab2d69265bd450eacca6a1"   # freeze v8 H-17 (B194), 219 rows
N_ROWS = 219
ITERS, ACCUM, STEPS, QAT_STEPS, SAVE_EVERY = 216, 8, 27, 26, 16
ORDER_SEED, SAMPLER_SEED, BATCH = 1, 0, 1
MAX_SEQ = 8192
FORMAT = "kaf5_prerendered_v1"
THINK = "<|think|>"
EMPTY_THOUGHT = "<|channel>thought\n<channel|>"
FORK = ROOT / "work" / "m8" / "mlx-lm-lora"
FORK_COMMIT = "017ba2f"          # B242's fix (freeze v8 1.4); the fork's tracked files must equal it
KEYS = ["self_attn.q_proj", "self_attn.k_proj", "self_attn.v_proj", "self_attn.o_proj", "mlp.gate_proj", "mlp.up_proj",
        "mlp.down_proj"]
TOKENIZER_CHECKED = ("tokenizer.json", "chat_template.jinja")      # what the rendering depends on (mlx_lm fuse rewrites the config)
TOKENIZER_RECORDED = ("tokenizer.json", "tokenizer_config.json", "chat_template.jinja")
PLAN_H = (4.2, 5.075, 5.95)       # freeze v8, line M (2) QAT-2: low / middle / top
CAP_GB = 250.0
LOG_NAME, DONE_NAME = "qat2_log.jsonl", "qat2.done"
FINAL_CKPT = "final_training_checkpoint"


class Refused(Exception):
    pass


class StopRun(Exception):
    def __init__(self, code, why=""):
        super().__init__(why)
        self.code, self.why = code, why


# ---------------------------------------------------------------- small helpers
def say(s):
    sys.stdout.write(s + "\n")
    sys.stdout.flush()


def sha_file(p):
    return LI.sha_file(p)


def sha_text(s):
    return hashlib.sha256(s.encode("utf-8")).hexdigest()


def ids_sha(ids):
    """The fork's rows fingerprint (sampling.rows_fingerprint): sha256 of json.dumps(list(ids))."""
    return hashlib.sha256(json.dumps(list(ids)).encode("utf-8")).hexdigest()


def rel(p):
    """Repository-relative when inside it, else the absolute path (never a home path written in the repository's files)."""
    ap = Path(os.path.abspath(os.path.expanduser(str(p))))
    try:
        return str(ap.relative_to(ROOT))
    except ValueError:
        return str(ap)


def script_sha():
    return sha_file(Path(__file__).resolve())


def iso():
    return dt.datetime.now(TZ).isoformat(timespec="seconds")


def read_jsonl(p):
    out = []
    with open(p, encoding="utf-8") as f:
        for line in f:
            if line.strip():
                out.append(json.loads(line))
    return out


def read_log(p):
    """The run log's events; a partial last line (a stop while it was written) is ignored."""
    out = []
    if not Path(p).exists():
        return out
    with open(p, encoding="utf-8") as f:
        for line in f:
            try:
                out.append(json.loads(line))
            except ValueError:
                continue
    return out


def append_log(p, obj):
    """One JSON line, fsynced. A line cut by a stop (no newline at the end of the file) is closed first, so it never joins the
    next line; read_log skips it."""
    line = json.dumps(obj, sort_keys=True) + "\n"
    with open(p, "a+b") as f:
        f.seek(0, os.SEEK_END)
        if f.tell() > 0:
            f.seek(-1, os.SEEK_END)
            if f.read(1) != b"\n":
                line = "\n" + line
        f.write(line.encode("utf-8"))
        f.flush()
        os.fsync(f.fileno())


def write_text_atomic(path, text):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name("." + path.name + ".tmp")
    tmp.write_text(text, encoding="utf-8")
    os.replace(tmp, path)


class Clock:
    """Europe/Berlin; --fake-now and --clock-speed are for rehearsals only (as line K's)."""

    def __init__(self, fake=None, speed=1.0):
        self.fake = None
        if fake:
            f = dt.datetime.fromisoformat(fake)
            self.fake = f.replace(tzinfo=TZ) if f.tzinfo is None else f.astimezone(TZ)
        self.speed, self.m0 = float(speed or 1.0), time.monotonic()

    def now(self):
        if self.fake is None:
            return dt.datetime.now(TZ)
        return self.fake + dt.timedelta(seconds=(time.monotonic() - self.m0) * self.speed)


def parse_until(s):
    if not s:
        return None
    try:
        return dt.datetime.strptime(s, "%Y-%m-%dT%H:%M").replace(tzinfo=TZ)
    except ValueError:
        raise Refused(f"--until {s!r} is not YYYY-MM-DDTHH:MM (Europe/Berlin)")


# ---------------------------------------------------------------- the fork's sampler and keys, read without mlx
def fork_sampler_module(fork=FORK):
    """The fork's mlx_lm_lora/trainer/sampling.py compiled from its source with mlx stubbed (copied from night 5's lib, B229): the
    sampler touches mlx only for the world size (1 here) and `shard` (world 1: the batch itself). Nothing is written into the fork,
    and the stubs leave sys.modules afterwards."""
    src_path = Path(fork) / "mlx_lm_lora" / "trainer" / "sampling.py"
    if not src_path.exists():
        raise Refused(f"the fork's sampler {rel(src_path)} is not there: the read order cannot be predicted")
    src = src_path.read_text(encoding="utf-8")
    pkg = "_kaf5_fork_trainer_qat2"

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


def predict_order(file_ids, iters=ITERS, seed=SAMPLER_SEED, batch=BATCH, fork=FORK):
    """-> (read_ids, dropped_ids, checks): the ids the fork's sampler reads at iterations 1..iters (one batch per iteration), with
    its own EpochSampler, checked against numpy's RandomState([seed, 0]).permutation(n)."""
    import numpy as np
    n = len(file_ids)
    if iters > math.ceil(n / batch):
        raise Refused(f"{iters} iterations need more than one epoch of {n} rows at batch {batch}")
    S = fork_sampler_module(fork)
    sm = S.EpochSampler(n, batch, seed, rows_sha256=ids_sha(file_ids))
    gen = S.sampled_batches(sm, n, batch)
    draws = [next(gen) for _ in range(iters)]
    flat = [i for b in draws for i in b]
    direct = np.random.RandomState([seed, 0]).permutation(n).tolist()
    bad = []
    if flat != direct[:iters * batch]:
        bad.append("the fork's sampler differs from RandomState([seed, 0]).permutation(n)")
    if len(set(flat)) != len(flat):
        bad.append("a row is read twice in the epoch")
    if sm.drawn != iters:
        bad.append(f"the sampler drew {sm.drawn} batches, not {iters}")
    if bad:
        raise Refused("the read order: " + "; ".join(bad))
    read = [file_ids[i] for i in flat]
    dropped = [file_ids[i] for i in direct[iters * batch:]]
    return read, dropped, {"sampler_scheme": getattr(S, "SAMPLER_SCHEME", "?"), "fork_sampler_equals_numpy": True,
                           "each_row_at_most_once": True, "rows_fingerprint": sm.rows_sha256}


def fork_keys(fork=FORK):
    """-> (CONFIG_DEFAULTS' keys, {dest: argparse default}) from the fork's train.py syntax tree (night 5's check, copied): the fork
    copies a YAML value only where the parsed argument is None, and it accepts any key, so a misspelt or shadowed key is ignored."""
    tree = ast.parse((Path(fork) / "mlx_lm_lora" / "train.py").read_text(encoding="utf-8"))
    keys, parser = None, {}
    for node in ast.walk(tree):
        if isinstance(node, ast.Assign) and any(isinstance(t, ast.Name) and t.id == "CONFIG_DEFAULTS" for t in node.targets):
            keys = {k.value for k in node.value.keys if isinstance(k, ast.Constant)}
        if isinstance(node, ast.Call) and getattr(node.func, "attr", "") == "add_argument":
            flags = [x.value for x in node.args if isinstance(x, ast.Constant) and isinstance(x.value, str)]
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


def check_fork_keys(values, fork=FORK):
    keys, parser = fork_keys(fork)
    unknown = sorted(k for k in values if k not in keys)
    shadowed = sorted(k for k in values if parser.get(k) is not None)
    out = []
    if unknown:
        out.append(f"keys the fork would ignore (not in its CONFIG_DEFAULTS): {unknown}")
    if shadowed:
        out.append(f"keys shadowed by a non-None argparse default: {shadowed}")
    return out


def fork_state(fork=FORK):
    """-> (HEAD, clean) of the fork's git tree (read only)."""
    r = subprocess.run(["git", "-C", str(fork), "rev-parse", "HEAD"], capture_output=True, text=True, timeout=30)
    head = r.stdout.strip() if r.returncode == 0 else ""
    d = subprocess.run(["git", "-C", str(fork), "diff", "--quiet", "HEAD", "--"], capture_output=True, timeout=60)
    return head, d.returncode == 0


# ---------------------------------------------------------------- the YAML
def _yaml_loader():
    """The fork's YAML reading (train.py: SafeLoader with its float resolver), on a subclass so SafeLoader is left alone."""
    import yaml

    class L(yaml.SafeLoader):
        pass
    L.yaml_implicit_resolvers = {k: list(v) for k, v in yaml.SafeLoader.yaml_implicit_resolvers.items()}
    L.add_implicit_resolver(
        "tag:yaml.org,2002:float",
        re.compile("""^(?:
         [-+]?(?:[0-9][0-9_]*)\\.[0-9_]*(?:[eE][-+]?[0-9]+)?
        |[-+]?(?:[0-9][0-9_]*)(?:[eE][-+]?[0-9]+)
        |\\.[0-9_]+(?:[eE][-+][0-9]+)?
        |[-+]?[0-9][0-9_]*(?::[0-5]?[0-9])+\\.[0-9_]*
        |[-+]?\\.(?:inf|Inf|INF)
        |\\.(?:nan|NaN|NAN))$""", re.X),
        list("-+0123456789."))
    return L


def load_yaml_text(text):
    import yaml
    return yaml.load(text, Loader=_yaml_loader())


# (key, YAML text of the value, the parsed value it must have); model, data and adapter_path are filled per run
FIXED = [
    ("train", "true", True),
    ("train_mode", "sft", "sft"),
    ("train_type", "lora", "lora"),
    ("lora_parameters", "{rank: 16, scale: 2.0, dropout: 0.0, keys: [" + ", ".join(KEYS) + "]}",
     {"rank": 16, "scale": 2.0, "dropout": 0.0, "keys": KEYS}),
    ("num_layers", "-1", -1),
    ("batch_size", "1", 1),
    ("gradient_accumulation_steps", "8", 8),
    ("iters", "216", 216),
    ("epochs", "1", 1),
    ("sample_without_replacement", "true", True),
    ("max_seq_length", "8192", 8192),
    ("grad_checkpoint", "true", True),
    ("mask_prompt", "true", True),
    ("seed", "0", 0),
    ("optimizer", "adam", "adam"),
    ("optimizer_config", "{adam: {betas: [0.9, 0.999], eps: 1.0e-8, bias_correction: false}}",
     {"adam": {"betas": [0.9, 0.999], "eps": 1.0e-8, "bias_correction": False}}),
    ("learning_rate", "1.0e-4", 1.0e-4),
    ("lr_schedule", "{name: cosine_decay, arguments: [1.0e-4, 25, 1.0e-5], warmup: 2, warmup_init: 3.3333e-5}",
     {"name": "cosine_decay", "arguments": [1.0e-4, 25, 1.0e-5], "warmup": 2, "warmup_init": 3.3333e-5}),
    ("qat_enable", "true", True),
    ("qat_bits", "2", 2),
    ("qat_group_size", "64", 64),
    ("qat_mode", "affine", "affine"),
    ("qat_start_step", "1", 1),
    ("qat_interval", "1", 1),
    ("save_every", "16", 16),
    ("save_training_state", "true", True),
    ("steps_per_report", "1", 1),
    ("steps_per_eval", "1000", 1000),
    ("fuse", "false", False),
    ("test", "false", False),
    # the defaults night 6's YAMLs wrote out (no trainer default decides the run); not in the contract's list, same values
    ("sft_loss_type", "nll", "nll"),
    ("val_batches", "1", 1),
    ("load_in_4bits", "false", False),
    ("load_in_6bits", "false", False),
    ("load_in_8bits", "false", False),
    ("load_in_mxfp4", "false", False),
    ("efficient_long_context", "false", False),
    ("recurrence_chunk_size", "64", 64),
]
PATH_KEYS = ("model", "data", "adapter_path")


def yaml_text(model, data, run):
    lines = ["# M8 (KAF-5) QAT-2, line M (2): SFT-mode QAT at 2 bits, one epoch (freeze v8 4.4; B247 contract 2.5). Written by",
             "# scripts/m8_qat2.py config; never edited. Optimiser: Adam, mlx's defaults written out, no bias correction (C2).",
             "# seed 0 with the rows pre-permuted by seed 1 (C9; the order is in the data folder's order.json). 216 iterations x",
             "# batch 1 = 27 updates at accumulation 8; the QAT hooks go in after update 1 (qat_start_step 1, B242), so 26 run QAT.",
             f"model: {rel(model)}", f"data: {rel(data)}", f"adapter_path: {rel(run)}"]
    lines += [f"{k}: {t}" for k, t, _ in FIXED]
    return "\n".join(lines) + "\n"


def _same(a, b):
    """Equal values and equal types (2 is not 2.0, True is not 1), through dicts and lists."""
    if isinstance(b, dict):
        return isinstance(a, dict) and set(a) == set(b) and all(_same(a[k], b[k]) for k in b)
    if isinstance(b, list):
        return isinstance(a, list) and len(a) == len(b) and all(_same(x, y) for x, y in zip(a, b))
    if isinstance(b, bool) or isinstance(a, bool):
        return type(a) is type(b) and a == b
    if isinstance(b, float):
        return isinstance(a, float) and a == b
    if isinstance(b, int):
        return type(a) is int and a == b
    return a == b


def check_values(y):
    """-> the list of problems of a parsed YAML (empty when it is the fixed one). The start check the fork lacks is part of it."""
    if not isinstance(y, dict):
        return ["the YAML is not a mapping"]
    out = []
    want = {k: v for k, _, v in FIXED}
    for k in PATH_KEYS:
        if not isinstance(y.get(k), str) or not y.get(k):
            out.append(f"{k} is missing or not a path")
    for k, v in want.items():
        if k not in y:
            out.append(f"{k} is missing")
        elif not _same(y[k], v):
            out.append(f"{k} is {y[k]!r}, the fixed value is {v!r}")
    extra = sorted(set(y) - set(want) - set(PATH_KEYS))
    if extra:
        out.append(f"keys not in the fixed list: {extra}")
    sch = y.get("lr_schedule") if isinstance(y.get("lr_schedule"), dict) else {}
    args = sch.get("arguments") if isinstance(sch.get("arguments"), list) else []
    lr = y.get("learning_rate")
    if not args or not isinstance(lr, (int, float)) or isinstance(lr, bool) or float(lr) != float(args[0]):
        out.append(f"start check: learning_rate {lr!r} is not the schedule's first argument {args[:1]!r} (the fork has no such check)")
    if y.get("qat_bits") != 2 or isinstance(y.get("qat_bits"), bool):
        out.append(f"start check: qat_bits must be written as 2 (the fork's default is 8), not {y.get('qat_bits')!r}")
    if y.get("qat_start_step") != 1 or isinstance(y.get("qat_start_step"), bool):
        out.append(f"start check: qat_start_step must be 1 (B242), not {y.get('qat_start_step')!r}")
    return out


def resolve(p):
    p = Path(p)
    return p if p.is_absolute() else ROOT / p


# ---------------------------------------------------------------- data
def check_rows(rows, n_rows):
    bad = []
    if len(rows) != n_rows:
        bad.append(f"{len(rows)} rows, not {n_rows}")
    seen = set()
    for i, r in enumerate(rows):
        rid = r.get("id")
        if rid is None or not isinstance(r.get("messages"), list):
            bad.append(f"row {i + 1}: needs id and messages")
            continue
        if rid in seen:
            bad.append(f"{rid}: duplicate id")
        seen.add(rid)
        if r.get("kept") is False or not isinstance(r.get("d1"), dict) or r["d1"].get("keep") is not True:
            bad.append(f"{rid}: not d1.keep true (m8_train's SFT rule, B175 ruling 2)")
    return bad


def render_rows(tok, rows):
    import m8_train
    traits = m8_train.template_traits(tok)
    tid = tok.convert_tokens_to_ids(THINK)
    tid = None if tid is None or tid == tok.unk_token_id else tid
    out, bad = [], []
    for r in rows:
        try:
            e = m8_train.build_example(tok, {"id": r["id"], "messages": r["messages"]}, traits)
        except m8_train.RowsRefused as ex:
            bad.append(f"{r['id']}: {ex}")
            continue
        if not e["prompt"].endswith(EMPTY_THOUGHT):
            bad.append(f"{r['id']}: the rendered prompt does not end with the empty thought channel")
            continue
        if THINK in e["text"] or (tid is not None and tid in e["ids"]):
            bad.append(f"{r['id']}: {THINK} in the rendered text or ids")
            continue
        if len(e["ids"]) > MAX_SEQ:
            bad.append(f"{r['id']}: {len(e['ids'])} tokens, more than {MAX_SEQ} (never truncated)")
            continue
        p = e["offset"]
        out.append({"format": FORMAT, "id": r["id"], "prompt_text": e["prompt"], "chosen_text": e["text"],
                    "rejected_text": e["text"], "prompt_length": p, "chosen_ids": e["ids"], "rejected_ids": e["ids"],
                    "chosen_answer_tokens": len(e["ids"]) - p, "rejected_answer_tokens": len(e["ids"]) - p})
    if bad:
        raise Refused(f"{len(bad)} rows refused, nothing written: " + "; ".join(bad[:20]))
    return out


def stub_rows(n):
    return [{"format": FORMAT, "id": f"stub-{i:03d}", "prompt_text": "p", "chosen_text": "pa", "rejected_text": "pa",
             "prompt_length": 1, "chosen_ids": [1, 2 + (i % 7)], "rejected_ids": [1, 2 + (i % 7)], "chosen_answer_tokens": 1,
             "rejected_answer_tokens": 1, "stub": True} for i in range(n)]


def build_data(rendered, order_seed, rows_meta, tok_meta, stub=False):
    """-> (train.jsonl text, order.json object)."""
    import numpy as np
    perm = np.random.default_rng(order_seed).permutation(len(rendered)).tolist()
    file_rows = [rendered[i] for i in perm]
    file_ids = [r["id"] for r in file_rows]
    text = "".join(json.dumps(r, ensure_ascii=False) + "\n" for r in file_rows)
    read, dropped, checks = predict_order(file_ids)
    by_id = {r["id"]: r for r in file_rows}
    lens = sorted(len(by_id[i]["chosen_ids"]) for i in read)
    order = {"order_seed": order_seed, "order_rule": "numpy default_rng(order_seed).permutation(n): file row j = input row perm[j]",
             "sampler_seed": SAMPLER_SEED, "batch_size": BATCH, "iters": ITERS,
             "sampler": f"the fork's EpochSampler (mlx_lm_lora/trainer/sampling.py, {checks['sampler_scheme']}), seed 0, batch 1, "
                        "epoch 0 = RandomState([0, 0]).permutation(n)",
             "rows": rows_meta["rows"], "rows_sha256": rows_meta["rows_sha256"], "n_rows": len(file_rows),
             "file_order_sha256": ids_sha(file_ids), "file_order_rule": "sha256 of json.dumps(ids in file order) = the fork's "
                                                                          "sampling.rows_fingerprint",
             "train_jsonl_sha256": sha_text(text), "read_order_ids": read, "read_order_sha256": ids_sha(read),
             "dropped_ids": dropped, "checks": checks,
             "read_tokens": {"sequence_total": sum(lens), "trained_total": sum(by_id[i]["chosen_answer_tokens"] for i in read),
                             "min": lens[0], "median": lens[len(lens) // 2], "max": lens[-1]},
             "tokenizer": tok_meta, "format": FORMAT, "max_seq_length": MAX_SEQ, "script_sha256": script_sha()}
    if stub:
        order["stub"] = True
    return text, order


def write_once(path, text):
    """Write `text`, or leave an identical file; a different existing file is refused."""
    path = Path(path)
    if path.exists():
        if path.read_text(encoding="utf-8") == text:
            return "same"
        raise Refused(f"{rel(path)} exists with other content; not overwritten (the conductor decides)")
    write_text_atomic(path, text)
    return "written"


def cmd_data(a):
    out = Path(a.out)
    rows_path = Path(a.rows)
    say(f"QAT2 DATA rows={rel(rows_path)} out={rel(out)} order_seed={a.order_seed} stub={int(a.stub)}")
    if a.stub:
        rendered = stub_rows(a.stub_rows)
        rows_meta = {"rows": rel(rows_path), "rows_sha256": sha_file(rows_path) if rows_path.is_file() else "stub"}
        tok_meta = {"dir": "stub", "files_sha256": {}}
    else:
        if not rows_path.is_file():
            raise Refused(f"{rel(rows_path)} is not there")
        got = sha_file(rows_path)
        if got != a.rows_sha256:
            raise Refused(f"{rel(rows_path)} has sha256 {got[:12]}..., not the pin {a.rows_sha256[:12]}... (H-17)")
        rows = read_jsonl(rows_path)
        bad = check_rows(rows, a.n_rows)
        if bad:
            raise Refused(f"{len(bad)} problems in the rows: " + "; ".join(bad[:20]))
        tdir = Path(a.tokenizer) if a.tokenizer else None
        if tdir is None:
            import m8_gen
            tdir = m8_gen.default_base_tokenizer()
        if tdir is None or not (Path(tdir) / "tokenizer.json").exists():
            raise Refused("no tokenizer folder (pass --tokenizer; the default is the frozen base snapshot 842da37...)")
        rows_meta = {"rows": rel(rows_path), "rows_sha256": got}
        tok_meta = {"dir": LI.tilde(rel(tdir)), "files_sha256": {f: sha_file(Path(tdir) / f) for f in TOKENIZER_RECORDED
                                                                 if (Path(tdir) / f).exists()}}
        if a.dry_run:
            say(f"QAT2 DRY data: {len(rows)} rows (sha256 {got[:12]}... = H-17's pin), tokenizer {tok_meta['dir']}; would write "
                f"{rel(out / 'train.jsonl')} and {rel(out / 'order.json')}; planned 30 to 120 s on the CPU; nothing written")
            return EXIT_DONE
        from transformers import AutoTokenizer
        tok = AutoTokenizer.from_pretrained(str(tdir), local_files_only=True)
        rendered = render_rows(tok, rows)
    if a.dry_run:
        say(f"QAT2 DRY data (stub): {len(rendered)} rows; would write {rel(out / 'train.jsonl')} and {rel(out / 'order.json')}")
        return EXIT_DONE
    text, order = build_data(rendered, a.order_seed, rows_meta, tok_meta, stub=a.stub)
    otext = json.dumps(order, indent=1, sort_keys=True) + "\n"
    for p in (out / "train.jsonl", out / "order.json"):     # refuse before anything is written
        if p.exists() and p.read_text(encoding="utf-8") != (text if p.name == "train.jsonl" else otext):
            raise Refused(f"{rel(p)} exists with other content; not overwritten (the conductor decides)")
    s1 = write_once(out / "train.jsonl", text)
    s2 = write_once(out / "order.json", otext)
    say(f"DRAW qat2-order n={len(order['read_order_ids'])} sha256={order['read_order_sha256'][:12]}")
    say(f"QAT2 DATA done rows={order['n_rows']} train_jsonl_sha256={order['train_jsonl_sha256'][:12]} "
        f"file_order_sha256={order['file_order_sha256'][:12]} read={len(order['read_order_ids'])} dropped={len(order['dropped_ids'])} "
        f"({s1}, {s2})")
    return EXIT_DONE


# ---------------------------------------------------------------- config
def read_order(data):
    p = Path(data) / "order.json"
    t = Path(data) / "train.jsonl"
    if not p.is_file() or not t.is_file():
        raise Refused(f"{rel(data)} has no order.json and train.jsonl (run `data` first)")
    order = json.loads(p.read_text(encoding="utf-8"))
    return order, t


def check_data(data, order, train_jsonl, full=True):
    """The data folder is the one order.json describes: train.jsonl's sha256, its ids in file order, the read order's hash."""
    bad = []
    if full and sha_file(train_jsonl) != order.get("train_jsonl_sha256"):
        bad.append("train.jsonl's sha256 is not order.json's train_jsonl_sha256")
    if full:
        ids = [r["id"] for r in read_jsonl(train_jsonl)]
        if ids_sha(ids) != order.get("file_order_sha256"):
            bad.append("train.jsonl's ids in file order are not order.json's file_order_sha256")
    if ids_sha(order.get("read_order_ids", [])) != order.get("read_order_sha256") or len(order.get("read_order_ids", [])) != ITERS:
        bad.append(f"order.json's read_order_ids are not {ITERS} ids with its read_order_sha256")
    extra = sorted(p.name for p in Path(data).iterdir() if p.name not in ("train.jsonl", "order.json")) if Path(data).is_dir() else []
    if extra:
        bad.append(f"the data folder holds other files the fork would read or that do not belong: {extra}")
    return bad


def check_tokenizer(model, order):
    want = (order.get("tokenizer") or {}).get("files_sha256") or {}
    bad = []
    for f in TOKENIZER_CHECKED:
        p = Path(model) / f
        if not p.exists():
            bad.append(f"the model folder has no {f}")
        elif want.get(f) and sha_file(p) != want[f]:
            bad.append(f"the model's {f} is not the file the rows were rendered with")
    return bad


def cmd_config(a):
    model, data, run, out = Path(a.model), Path(a.data), Path(a.run), Path(a.out)
    text = yaml_text(model, data, run)
    y = load_yaml_text(text)
    bad = check_values(y) + check_fork_keys(y)
    if bad:      # the writer's own values: a code error, not an input
        raise Refused("the written YAML fails its own check: " + "; ".join(bad))
    if not a.stub:
        if not (model / "config.json").is_file():
            raise Refused(f"{rel(model)} has no config.json (the start checkpoint's fused folder)")
        order, tj = read_order(data)
        bad = check_data(data, order, tj) + check_tokenizer(model, order)
        if bad:
            raise Refused("; ".join(bad))
    say(f"QAT2 CONFIG model={rel(model)} data={rel(data)} run={rel(run)} out={rel(out)} yaml_sha256={sha_text(text)[:12]} "
        f"keys={len(y)} start_check=ok (lr = schedule[0], qat_bits 2, qat_start_step 1) fork_keys=ok")
    if not a.write or a.dry_run:
        for line in text.splitlines():
            say("  " + line)
        say(f"QAT2 DRY config: would write {rel(out)}; nothing written")
        return EXIT_DONE
    state = write_once(out, text)
    say(f"QAT2 CONFIG {state} {rel(out)}")
    return EXIT_DONE


# ---------------------------------------------------------------- the run folder
def checkpoints(run):
    """[(iteration, dir)] of complete training-state checkpoints (state.json present, iteration = the folder's number), newest
    last; the final one counts when its iteration is ITERS."""
    out = []
    run = Path(run)
    if not run.is_dir():
        return out
    for d in run.iterdir():
        st = d / "state.json"
        if not d.is_dir() or not st.is_file():
            continue
        try:
            meta = json.loads(st.read_text(encoding="utf-8"))
        except ValueError:
            continue
        m = re.fullmatch(r"(\d{7})_training_checkpoint", d.name)
        it = meta.get("iteration")
        if m and int(m.group(1)) == it:
            out.append((it, d))
        elif d.name == FINAL_CKPT and isinstance(it, int):
            out.append((it, d))
    out.sort(key=lambda x: (x[0], x[1].name == FINAL_CKPT))
    return out


def summarize(run, order, stub=False, iters=ITERS):
    """Per-iteration records from the log (the latest process's line for each iteration); -> (records by it, problems, events)."""
    ev = read_log(Path(run) / LOG_NAME)
    by_it = {}
    starts = []
    for e in ev:
        if e.get("event") == "start":
            starts.append(e)
        elif e.get("event") == "iter":
            by_it[e["it"]] = e
    bad = []
    missing = [i for i in range(1, iters + 1) if i not in by_it]
    if missing:
        bad.append(f"{len(missing)} iterations have no record (first {missing[:5]})")
    if not stub:
        reads = [by_it[i].get("row_id") for i in range(1, iters + 1) if i in by_it]
        want = order["read_order_ids"][:iters]
        if not missing and reads != want:
            bad.append("the rows read are not order.json's read order")
        for i, r in by_it.items():
            if r.get("qat") != (1 if i > ACCUM else 0):
                bad.append(f"iteration {i}: qat {r.get('qat')}")
                break
    return by_it, bad, starts


def write_done(run, cfg_path, y, order, by_it, starts, stub=False, device=None, iters=ITERS, extra=None):
    run = Path(run)
    adapter = run / "adapters.safetensors"
    steps = iters // ACCUM
    qat_steps = sum(1 for j in range(1, steps + 1) if all(by_it[i].get("qat") == 1 for i in range((j - 1) * ACCUM + 1, j * ACCUM + 1)))
    model = resolve(y["model"])
    th = LI.tree_hash(model)[0] if model.is_dir() else "stub"
    last = by_it[iters]
    rec = {"done": True, "run_dir": rel(run), "adapter_file": rel(adapter), "adapter_sha256": sha_file(adapter),
           "iters": iters, "steps": steps, "qat_steps": qat_steps, "yaml": rel(cfg_path), "yaml_sha256": sha_file(cfg_path),
           "order_read_sha256": ids_sha([by_it[i].get("row_id") for i in range(1, iters + 1)]),
           "order_predicted_sha256": order.get("read_order_sha256"),
           "source": {"dir": rel(model), "tree_hash": th},
           "trained_tokens": last.get("trained_tokens"), "final_loss": last.get("loss"),
           "peak_gb": round(max(float(r.get("peak_gb") or 0) for r in by_it.values()), 3),
           "resumed_from": [s["resume_from"] for s in starts if s.get("resume_from")],
           "processes": len(starts), "quantiser_traced_iterations": sum(1 for r in by_it.values() if r.get("traced")),
           "fork": FORK_COMMIT, "device": device, "script_sha256": script_sha(), "finished": iso(),
           "data": {"dir": rel(resolve(y["data"])), "train_jsonl_sha256": order.get("train_jsonl_sha256"),
                    "file_order_sha256": order.get("file_order_sha256"), "rows_sha256": order.get("rows_sha256")},
           "line": "M (2) QAT-2 (B250)"}
    if stub:
        rec["stub"] = True
    if extra:
        rec.update(extra)
    LI.atomic_json(run / DONE_NAME, rec)
    return rec


def done_ok(run):
    d = LI.read_json(Path(run) / DONE_NAME)
    return bool(d and d.get("done"))


# ---------------------------------------------------------------- stub faults
def fire_once(run, what, times=1):
    """A stub fault fires on the first `times` runs that reach it in an output folder (a counter file); False afterwards."""
    m = Path(run) / f".stub_fired_{re.sub(r'[^A-Za-z0-9]+', '_', what)}"
    try:
        n = int(m.read_text().split()[0]) if m.exists() else 0
    except (ValueError, IndexError):
        n = 1
    if n >= times:
        return False
    Path(run).mkdir(parents=True, exist_ok=True)
    m.write_text(f"{n + 1} {iso()}\n")
    return True


def fail_times(a):
    """--stub-fail-times, else the environment's M8_STUB_FAIL_TIMES, else 1."""
    t = getattr(a, "stub_fail_times", None)
    if t is None:
        try:
            t = int(os.environ.get("M8_STUB_FAIL_TIMES", "1"))
        except ValueError:
            t = 1
    return max(1, t)


def phase_at(phase, n):
    """-> the iteration a stub phase stands for (None for load and end)."""
    if phase is None:
        return None
    if phase == "train":
        return max(1, (n + 1) // 2)
    m = re.fullmatch(r"it:(\d+)", phase)
    return int(m.group(1)) if m else None


def stub_fault(a, run, phase, it=None):
    """Exit as the stub knobs ask at this point (load, train/it:K, end)."""
    for knob, code in (("stub_fail", EXIT_FAILED), ("stub_watchdog", EXIT_WATCHDOG)):
        p = getattr(a, knob, None)
        if not p:
            continue
        hit = (p == phase) if it is None else (phase_at(p, a.stub_n) == it)
        if hit and fire_once(run, f"{knob}_{p}", fail_times(a)):
            if code == EXIT_WATCHDOG:
                say(f"QAT2 WATCHDOG (stub) active above the cap of {a.cap_gb:g} GB; the process ends here, exit 9")
            raise StopRun(code, f"stub {knob} at {p}")


# ---------------------------------------------------------------- train
def until_reached(clock, until):
    return until is not None and clock.now() >= until


def prepare_train(a):
    """-> (cfg_path, y, order, train_jsonl, run) after every input check (Refused -> 6)."""
    cfg_path = Path(a.config)
    if not cfg_path.is_file():
        raise Refused(f"{rel(cfg_path)} is not there (run `config --write` first)")
    y = load_yaml_text(cfg_path.read_text(encoding="utf-8"))
    bad = check_values(y)
    if not a.stub:
        bad += check_fork_keys(y if isinstance(y, dict) else {})
    if bad:
        raise Refused("the YAML: " + "; ".join(bad))
    data, run, model = resolve(y["data"]), resolve(y["adapter_path"]), resolve(y["model"])
    order, tj = read_order(data)
    bad = check_data(data, order, tj, full=not a.stub)
    if not a.stub:
        if not (model / "config.json").is_file():
            bad.append(f"{rel(model)} has no config.json")
        else:
            bad += check_tokenizer(model, order)
        head, clean = fork_state()
        if not head.startswith(FORK_COMMIT) or not clean:
            bad.append(f"the fork is at {head[:12] or '?'}{'' if clean else ' with local changes'}, not {FORK_COMMIT} clean")
    if bad:
        raise Refused("; ".join(bad))
    return cfg_path, y, order, tj, run


def cmd_train(a):
    clock = Clock(a.fake_now, a.clock_speed)
    until = parse_until(a.until)
    cfg_path, y, order, tj, run = prepare_train(a)
    iters = a.stub_n if a.stub else ITERS
    if a.stub and (iters < 1 or iters > len(order.get("read_order_ids", [])) or iters % ACCUM):
        raise Refused(f"--stub-n {iters} must be a multiple of {ACCUM} between {ACCUM} and {ITERS}")
    if done_ok(run):
        say(f"QAT2 END rc=0 already done ({rel(run / DONE_NAME)})")
        return EXIT_DONE
    ck = checkpoints(run)
    resume = ck[-1] if ck else None
    if a.dry_run:
        lo, mid, top = PLAN_H
        rt = order.get("read_tokens") or {}
        say(f"QAT2 DRY train: command work/m8/venv/bin/python scripts/m8_qat2.py train --config {rel(cfg_path)}"
            + (f" --until {a.until}" if a.until else "") + f" --cap-gb {a.cap_gb:g}")
        say(f"QAT2 DRY inputs: model {y['model']} (config.json present), data {y['data']} (train.jsonl {order.get('train_jsonl_sha256', '')[:12]}..., "
            f"read order {order.get('read_order_sha256', '')[:12]}..., {rt.get('sequence_total', '?')} sequence tokens read), "
            f"fork {FORK_COMMIT} clean")
        say(f"QAT2 DRY outputs: {y['adapter_path']}/adapters.safetensors, NNNNNNN_training_checkpoint/ every {SAVE_EVERY} iterations, "
            f"{LOG_NAME}, {DONE_NAME}; resume from {rel(resume[1]) + ' (iteration ' + str(resume[0]) + ')' if resume else 'nothing (a fresh run)'}")
        say(f"QAT2 DRY planned: {ITERS} iterations, {STEPS} updates ({QAT_STEPS} with QAT); {lo:g} / {mid:g} / {top:g} h "
            f"({lo * 3600:.0f} / {mid * 3600:.0f} / {top * 3600:.0f} s; freeze v8 line M (2)); nothing written, no model loaded")
        return EXIT_DONE
    if until_reached(clock, until):
        say(f"QAT2 END rc=5 the clock ({clock.now():%Y-%m-%d %H:%M}) is at or after --until {a.until}; nothing started")
        return EXIT_UNTIL
    run.mkdir(parents=True, exist_ok=True)
    if resume and resume[0] >= iters:
        return finish(a, run, cfg_path, y, order, iters, note="the final checkpoint was already saved")
    try:
        if a.stub:
            rc = stub_train(a, clock, until, run, order, iters, resume)
        else:
            rc = real_train(a, clock, until, cfg_path, run, order, resume)
    except StopRun as e:
        say(f"QAT2 END rc={e.code} {e.why}")
        return e.code
    if rc != EXIT_DONE:
        return rc
    return finish(a, run, cfg_path, y, order, iters)


def finish(a, run, cfg_path, y, order, iters, note=None):
    by_it, bad, starts = summarize(run, order, stub=a.stub, iters=iters)
    ck = checkpoints(run)
    if not ck or ck[-1][0] < iters:
        bad.append(f"no complete checkpoint at iteration {iters}")
    if not (Path(run) / "adapters.safetensors").exists():
        bad.append("no adapters.safetensors")
    if not bad:
        steps = iters // ACCUM
        q = sum(1 for j in range(1, steps + 1) if all(by_it[i].get("qat") == 1 for i in range((j - 1) * ACCUM + 1, j * ACCUM + 1)))
        if not a.stub and q != QAT_STEPS:
            bad.append(f"{q} updates ran QAT, not {QAT_STEPS}")
    if bad:
        say("QAT2 END rc=1 " + "; ".join(bad))
        return EXIT_FAILED
    try:
        if a.stub:
            stub_fault(a, run, "end")
    except StopRun as e:
        say(f"QAT2 END rc={e.code} {e.why}")
        return e.code
    rec = write_done(run, cfg_path, y, order, by_it, starts, stub=a.stub, device=getattr(a, "device", None), iters=iters,
                     extra={"note": note} if note else None)
    say(f"QAT2 END rc=0 iters={rec['iters']} steps={rec['steps']} qat_steps={rec['qat_steps']} "
        f"adapter_sha256={rec['adapter_sha256'][:12]} order_read_sha256={rec['order_read_sha256'][:12]} final_loss={rec['final_loss']}")
    return EXIT_DONE


def install_sigterm(state):
    def on_term(signum, frame):
        state["term"] = True
        if not state.get("in_save"):
            raise StopRun(EXIT_SIGTERM, "SIGTERM: stopped; the resume point is the fork's last save")
    signal.signal(signal.SIGTERM, on_term)


def write_safetensors(path, tensors):
    """{name: numpy float32 array} -> a safetensors file (F32, the header padded to 8 bytes, metadata format mlx), atomically;
    numpy only."""
    import numpy as np
    header, off, blobs = {}, 0, []
    for k in sorted(tensors):
        b = np.ascontiguousarray(tensors[k], dtype="<f4").tobytes()
        header[k] = {"dtype": "F32", "shape": list(tensors[k].shape), "data_offsets": [off, off + len(b)]}
        off += len(b)
        blobs.append(b)
    header["__metadata__"] = {"format": "mlx"}
    h = json.dumps(header, separators=(",", ":")).encode("utf-8")
    h += b" " * (-len(h) % 8)
    path = Path(path)
    tmp = path.with_name("." + path.name + ".tmp")
    with open(tmp, "wb") as f:
        f.write(len(h).to_bytes(8, "little"))
        f.write(h)
        for b in blobs:
            f.write(b)
    os.replace(tmp, path)


def key_modules(model):
    """{module name: (out, in)} of the 7 keys' modules in every layer of a bf16 model folder (from its safetensors headers), or {}
    when the folder has no weights."""
    try:
        wm = LI.st_weight_map(model)
    except (LI.Refused, OSError, ValueError, KeyError):
        return {}
    r, out = LI.Reader(model), {}
    for k in wm:
        if not k.endswith(".weight") or k.endswith(".scales"):
            continue
        base = k[: -len(".weight")]
        if re.search(r"\.layers\.\d+\.", base) and any(base.endswith("." + key) for key in KEYS):
            shape = r.info(k)[1]
            if len(shape) == 2:
                out[base] = (shape[0], shape[1])
    return out


def stub_adapter(model, it, rank=16):
    """The stub's LoRA adapter at iteration `it` (see the module docstring): {name.lora_a: [in, r], name.lora_b: [r, out]}."""
    import numpy as np
    mods = key_modules(model) if model is not None else {}
    if not mods:
        mods = {f"language_model.model.layers.{i}.{k}": (64, 64) for i in range(2) for k in KEYS}
    rng = np.random.RandomState(it)
    out = {}
    for name in sorted(mods):
        o, i = mods[name]
        out[name + ".lora_a"] = rng.uniform(-1 / math.sqrt(i), 1 / math.sqrt(i), size=(i, rank)).astype(np.float32)
        out[name + ".lora_b"] = (rng.standard_normal(size=(rank, o)) * 0.01).astype(np.float32)
    return out


ADAPTER_CONFIG = {"lora_parameters": {"rank": 16, "dropout": 0.0, "scale": 2.0, "use_dora": False, "num_layers": -1, "keys": KEYS},
                  "num_layers": -1}


def stub_train(a, clock, until, run, order, iters, resume):
    state = {"term": False, "in_save": False}
    install_sigterm(state)
    y = load_yaml_text(Path(a.config).read_text(encoding="utf-8"))
    model_dir = resolve(y["model"])
    if not (Path(run) / "adapter_config.json").exists():
        write_text_atomic(Path(run) / "adapter_config.json", json.dumps(ADAPTER_CONFIG, indent=4) + "\n")
    start = resume[0] if resume else 0
    log = Path(run) / LOG_NAME
    append_log(log, {"event": "start", "t": iso(), "resume_from": rel(resume[1]) if resume else None, "pid": os.getpid(), "stub": True})
    if resume:
        say(f"QAT2 RESUME from={rel(resume[1])}")
    stub_fault(a, run, "load")
    trained = 0
    for e in read_log(log):
        if e.get("event") == "iter" and e["it"] <= start:
            trained = max(trained, e.get("trained_tokens") or 0)
    last_mem = time.monotonic()
    for it in range(start + 1, iters + 1):
        time.sleep(a.stub_step_s)
        step = (it - 1) // ACCUM + 1
        qat = 1 if step >= 2 else 0
        loss = round(2.0 / (1 + 0.05 * it), 4)
        trained += 100
        append_log(log, {"event": "iter", "it": it, "step": step, "qat": qat, "loss": loss, "lr": 1e-4, "row_id":
                         order["read_order_ids"][it - 1], "seq_len": 101, "traced": 1, "calls": it, "trained_tokens": trained,
                         "peak_gb": 1.0, "t": iso()})
        say(f"QAT2 ITER it={it}/{iters} step={step}/{iters // ACCUM} qat={qat} loss={loss:.4f} lr=1.000e-04 tok_s=100.0 peak_gb=1.000")
        if time.monotonic() - last_mem >= a.mem_every_s:
            last_mem = time.monotonic()
            say("QAT2 MEM active_gb=1.00 peak_gb=1.00 cache_gb=0.00 (stub)")
        stub_fault(a, run, "train", it)
        if a.stub_sigterm_at and it == a.stub_sigterm_at and fire_once(run, f"sigterm_{it}"):
            os.kill(os.getpid(), signal.SIGTERM)
            time.sleep(0.2)
        if it % SAVE_EVERY == 0 or it == iters:
            final = it == iters
            state["in_save"] = True
            d = Path(run) / (FINAL_CKPT if final else f"{it:07d}_training_checkpoint")
            d.mkdir(parents=True, exist_ok=True)
            (d / "state.json").unlink(missing_ok=True)
            tensors = stub_adapter(model_dir, it)
            write_safetensors(Path(run) / "adapters.safetensors", tensors)
            if not final:
                write_safetensors(Path(run) / f"{it:07d}_adapters.safetensors", tensors)
            LI.atomic_json(d / "state.json", {"iteration": it, "stub": True})
            state["in_save"] = False
            append_log(log, {"event": "save", "it": it, "final": final, "t": iso()})
            say(f"QAT2 SAVE it={it}" + (" final=1" if final else ""))
            if state["term"]:
                raise StopRun(EXIT_SIGTERM, "SIGTERM: stopped after the save")
            if not final and until_reached(clock, until):
                raise StopRun(EXIT_UNTIL, f"--until {a.until} reached; stopped after the save of iteration {it}")
    return EXIT_DONE


def real_train(a, clock, until, cfg_path, run, order, resume):
    """The fork in process, with the checks of the module docstring."""
    os.environ.update({"HF_HUB_OFFLINE": "1", "TRANSFORMERS_OFFLINE": "1", "HF_DATASETS_OFFLINE": "1",
                       "HF_DATASETS_CACHE": str(Path(run) / ".hf_datasets_cache")})
    os.chdir(ROOT)
    state = {"term": False, "in_save": False}
    install_sigterm(state)
    import mlx.core as mx
    if a.device == "cpu":      # tests: the CPU device has no working-set size, which the trainer reads
        mx.set_default_device(mx.cpu)
        _info = mx.device_info
        mx.device_info = lambda *x, **k: {"max_recommended_working_set_size": 1 << 30, **_info(*x, **k)}
    start_watchdog(mx, a.cap_gb, a.mem_every_s, "QAT2")
    import mlx_lm_lora.train as T
    import mlx_lm_lora.trainer.sampling as SM
    import mlx_lm_lora.trainer.sft_trainer as S
    TrainingCallback = S.TrainingCallback
    if not str(Path(T.__file__).resolve()).startswith(str(FORK.resolve())):
        raise Refused(f"mlx_lm_lora resolves to {T.__file__}, not the fork {rel(FORK)}")
    file_rows = read_jsonl(resolve(load_yaml_text(Path(cfg_path).read_text())["data"]) / "train.jsonl")
    file_ids = [r["id"] for r in file_rows]
    seq_of = {r["id"]: len(r["chosen_ids"]) for r in file_rows}
    del file_rows
    want = order["read_order_ids"]
    log = Path(run) / LOG_NAME
    start_it = resume[0] if resume else 0
    append_log(log, {"event": "start", "t": iso(), "resume_from": rel(resume[1]) if resume else None, "pid": os.getpid(),
                     "device": a.device})
    if resume:
        say(f"QAT2 RESUME from={rel(resume[1])}")

    calls = [0]
    _fq = S._affine_fake_quantize_tensor

    def counted(*x, **k):
        calls[0] += 1
        return _fq(*x, **k)
    S._affine_fake_quantize_tensor = counted

    pend = {}
    _next_rows = SM.EpochSampler.next_rows

    def next_rows(self):
        rows = _next_rows(self)
        pend.update(rows=list(rows), drawn=self.drawn, fingerprint=self.rows_sha256)
        return rows
    SM.EpochSampler.next_rows = next_rows

    _iter = T.iterate_prerendered_batches

    def iterate(dataset, batch_size, max_seq_length, train=False, sampler=None):
        for b in _iter(dataset, batch_size, max_seq_length, train=train, sampler=sampler):
            if train:
                pend.update(seq_len=int(b[0].shape[1]), qat_on=bool(S._ACTIVE_QAT), calls0=calls[0])
            yield b
    T.iterate_prerendered_batches = iterate

    seen = {"keys": set(), "first8": []}

    class Callback(TrainingCallback):
        def on_train_loss_report(self, info):
            it = int(info["iteration"])
            if pend.get("drawn") != it or "rows" not in pend:
                raise StopRun(EXIT_FAILED, f"iteration {it}: the sampler drew {pend.get('drawn')} batches (not one per iteration)")
            if pend.get("fingerprint") != order["file_order_sha256"]:
                raise StopRun(EXIT_FAILED, "the fork's dataset ids are not train.jsonl's file order (rows fingerprint)")
            rid = file_ids[pend["rows"][0]]
            if rid != want[it - 1]:
                raise StopRun(EXIT_FAILED, f"iteration {it}: the row read is not order.json's prediction")
            if pend.get("seq_len") != seq_of[rid]:
                raise StopRun(EXIT_FAILED, f"iteration {it}: the batch has {pend.get('seq_len')} tokens, the predicted row "
                                           f"{seq_of[rid]}")
            if it <= ACCUM:
                seen["first8"].append(rid)
            step = (it - 1) // ACCUM + 1
            qat = 1 if pend.get("qat_on") else 0
            traced = 1 if calls[0] > pend.get("calls0", calls[0]) else 0
            if qat != (1 if step >= 2 else 0):
                raise StopRun(EXIT_FAILED, f"iteration {it} (update {step}): qat={qat}; QAT must run from update 2 on")
            key = (pend.get("seq_len"), (it - 1) % ACCUM == 0, it % ACCUM == 0)
            if qat and key not in seen["keys"] and not traced:
                raise StopRun(EXIT_FAILED, f"iteration {it}: a new compiled-step key without a quantiser trace (a replayed trace "
                                           "without QAT)")
            if qat:
                seen["keys"].add(key)
            loss, lr = float(info["train_loss"]), float(info["learning_rate"])
            rec = {"event": "iter", "it": it, "step": step, "qat": qat, "traced": traced, "calls": calls[0], "loss": loss,
                   "lr": lr, "row_id": rid, "seq_len": pend.get("seq_len"), "tok_s": float(info["tokens_per_second"]),
                   "trained_tokens": int(info["trained_tokens"]), "peak_gb": float(info["peak_memory"]), "t": iso()}
            append_log(log, rec)
            say(f"QAT2 ITER it={it}/{ITERS} step={step}/{STEPS} qat={qat} loss={loss:.6f} lr={lr:.4e} "
                f"tok_s={rec['tok_s']:.1f} peak_gb={rec['peak_gb']:.3f}")
            if it == ACCUM:
                ok = seen["first8"] == want[start_it:start_it + len(seen["first8"])] if start_it < ACCUM else True
                say(f"QAT2 ORDER first {len(seen['first8'])} rows read = order.json's prediction: {'yes' if ok else 'NO'}")
            pend.clear()
            if a.test_pause_after_it == it and it % SAVE_EVERY != 0 and it != ITERS and first_attempt():
                time.sleep(3600)
            if state["term"] and it % SAVE_EVERY != 0 and it != ITERS:
                raise StopRun(EXIT_SIGTERM, "SIGTERM: stopped; the resume point is the fork's last save")

        def on_val_loss_report(self, info):
            pass

    _save = S.save_checkpoint

    def save(args, iteration, **kw):
        state["in_save"] = True
        try:
            _save(args, iteration, **kw)
        finally:
            state["in_save"] = False
        final = bool(kw.get("final"))
        append_log(log, {"event": "save", "it": int(iteration), "final": final, "t": iso()})
        say(f"QAT2 SAVE it={iteration}" + (" final=1" if final else ""))
        if a.test_pause_after_it == iteration and first_attempt():
            time.sleep(3600)
        if state["term"]:
            raise StopRun(EXIT_SIGTERM, "SIGTERM: stopped after the save in progress")
        if not final and until_reached(clock, until):
            raise StopRun(EXIT_UNTIL, f"--until {a.until} reached; stopped after the save of iteration {iteration}")
    S.save_checkpoint = save

    cb = Callback()
    _run = T.run
    T.run = lambda args, training_callback=None: _run(args, cb)
    sys.argv = ["mlx_lm_lora.train", "-c", str(Path(cfg_path).resolve())]
    if resume:
        sys.argv += ["--resume-checkpoint", str(resume[1].resolve())]
    T.main()
    return EXIT_DONE


def first_attempt():
    """Tests only: the pause of --test-pause-after-it applies to the guard's first attempt (GUARD_ATTEMPT 1 or unset)."""
    return os.environ.get("GUARD_ATTEMPT", "1") == "1"


def start_watchdog(mx, cap_gb, mem_every_s, tag):
    """The 250 GB in-process watchdog (probe 2's guard.py logic, exit 9 here) and a MEM line every mem_every_s seconds. The line at
    the cap avoids the words scripts/run_guarded.py reads as a GPU or memory failure."""
    cap = int(cap_gb * 1e9)

    def watch():
        last = time.monotonic()
        while True:
            act = mx.get_active_memory()
            if act > cap:
                say(f"{tag} WATCHDOG active_gb={act / 1e9:.2f} is above the cap of {cap_gb:g} GB "
                    f"(peak_gb={mx.get_peak_memory() / 1e9:.2f}); the process ends here on purpose, exit 9")
                say(f"{tag} END rc=9")
                os._exit(EXIT_WATCHDOG)
            if time.monotonic() - last >= mem_every_s:
                last = time.monotonic()
                say(f"{tag} MEM active_gb={act / 1e9:.2f} peak_gb={mx.get_peak_memory() / 1e9:.2f} "
                    f"cache_gb={mx.get_cache_memory() / 1e9:.2f}")
            time.sleep(0.1)
    th = threading.Thread(target=watch, name=f"{tag.lower()}-watchdog", daemon=True)
    th.start()
    return th


# ---------------------------------------------------------------- the command line
class Parser(argparse.ArgumentParser):
    """Argument errors exit 6 (contract 1.1: refused, nothing written), not argparse's 2 (2 is a gate refusal in the chain)."""

    def error(self, message):
        self.print_usage(sys.stderr)
        sys.stderr.write(f"{self.prog}: error: {message} (exit 6)\n")
        sys.exit(6)


def build_parser():
    ap = Parser(description=__doc__.split("\n\n")[0], formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)

    def common(p):
        p.add_argument("--stub", action="store_true", help="no mlx: small files of the real names and shape (rehearsals)")
        p.add_argument("--stub-n", type=int, default=ITERS, help="stub iterations (a multiple of 8; default 216)")
        p.add_argument("--stub-step-s", type=float, default=0.0)
        p.add_argument("--stub-fail", default=None, help="load | train | end | it:K: exit 1 there, once per output folder")
        p.add_argument("--stub-watchdog", default=None, help="load | train | end | it:K: exit 9 there, once per output folder")
        p.add_argument("--stub-sigterm-at", type=int, default=None, help="SIGTERM to itself after iteration K, once")
        p.add_argument("--stub-fail-times", type=int, default=None,
                       help="--stub-fail and --stub-watchdog fire on the first N runs (default: M8_STUB_FAIL_TIMES, else 1)")
        p.add_argument("--stub-rows", type=int, default=N_ROWS, help=argparse.SUPPRESS)
        p.add_argument("--dry-run", action="store_true")
        p.add_argument("--fake-now", default=None)
        p.add_argument("--clock-speed", type=float, default=1.0)

    d = sub.add_parser("data")
    d.add_argument("--rows", required=True)
    d.add_argument("--out", required=True)
    d.add_argument("--order-seed", type=int, default=ORDER_SEED)
    d.add_argument("--tokenizer", default=None, help="tokenizer folder (default: the frozen base snapshot)")
    d.add_argument("--rows-sha256", default=H17_SHA256, help=argparse.SUPPRESS)    # tests: synthetic rows
    d.add_argument("--n-rows", type=int, default=N_ROWS, help=argparse.SUPPRESS)
    common(d)
    c = sub.add_parser("config")
    c.add_argument("--model", required=True)
    c.add_argument("--data", required=True)
    c.add_argument("--run", required=True)
    c.add_argument("--out", required=True)
    c.add_argument("--write", action="store_true")
    common(c)
    t = sub.add_parser("train")
    t.add_argument("--config", required=True)
    t.add_argument("--until", default=None, help="YYYY-MM-DDTHH:MM, Europe/Berlin")
    t.add_argument("--cap-gb", type=float, default=CAP_GB)
    t.add_argument("--device", choices=("gpu", "cpu"), default="gpu", help=argparse.SUPPRESS)       # tests: cpu
    t.add_argument("--mem-every-s", type=float, default=60.0, help=argparse.SUPPRESS)
    t.add_argument("--test-pause-after-it", type=int, default=None, help=argparse.SUPPRESS)        # tests: a stall at K
    common(t)
    return ap


def main(argv=None):
    a = build_parser().parse_args(argv)
    if not hasattr(a, "cap_gb"):
        a.cap_gb = CAP_GB
    if not hasattr(a, "mem_every_s"):
        a.mem_every_s = 60.0
    try:
        if a.cmd == "data":
            return cmd_data(a)
        if a.cmd == "config":
            return cmd_config(a)
        return cmd_train(a)
    except Refused as e:
        say(f"QAT2 REFUSED (exit 6): {e}")
        if a.cmd == "train":
            say("QAT2 END rc=6")
        return EXIT_INPUTS
    except StopRun as e:
        say(f"QAT2 END rc={e.code} {e.why}")
        return e.code


if __name__ == "__main__":
    sys.exit(main())
