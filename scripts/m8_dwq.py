#!/usr/bin/env python
"""M8 (KAF-5) B249, line M (1): DWQ-4 and DWQ-2 of the final checkpoint with mlx-lm 0.32.2's DWQ (mlx_lm/quant/dwq.py), run
in-process with a step-level resume (W80). Built from B236's probe kit (work/m8/dwq_probe/dwq_launch.py, build_data.py and guard.py;
copied, not imported: nothing committed imports work/). Contract: runs/m8/reports/b247_line_mn_contract.md, section 2.3.

    work/m8/venv/bin/python scripts/m8_dwq.py data     --rows work/m8/sft/rows_h17.jsonl --out DIR [--target-tokens 300000]
                                                       [--num-valid 32] [--seed 0] [--max-seq-length 8192] [--tokenizer DIR]
    work/m8/venv/bin/python scripts/m8_dwq.py targets  --model DIR --data DIR --out DIR [--until ISO] [--cap-gb 250]
    work/m8/venv/bin/python scripts/m8_dwq.py distill  --model DIR --data DIR --targets DIR --bits 4|2 --run DIR --export DIR
                                                       [--save-every 8] [--keep-last 2] [--until ISO] [--cap-gb 250]
    common: [--stub [--stub-n N] [--stub-step-s X] [--stub-fail PHASE[:K]] [--stub-watchdog PHASE[:K]] [--stub-times N]
            [--stub-sigterm-at K]] [--dry-run] [--fake-now ISO --clock-speed X]

THE FIXED VALUES (written explicitly; another value is refused, exit 6): --batch-size 1, --group-size 64, --learning-rate 1e-6
(Adam with bias_correction true, as dwq.main builds it), --seed 0, --max-seq-length 8192, --grad-checkpoint, mode affine, dwq's
temperature 2.0 and its bfloat16 working dtype. --quantized-model, --pipeline, --trust-remote-code and --targets-only are refused.
OFFLINE: HF_HUB_OFFLINE, HF_DATASETS_OFFLINE and TRANSFORMERS_OFFLINE are 1; HF_DATASETS_CACHE is a folder inside the step's own
output (data: DIR/hf_cache, targets: OUT/hf_cache, distill: RUN/hf_cache); every socket connect other than AF_UNIX and the Hub's
download functions raise (B236's guards). --model must be a local folder with config.json, *.safetensors and the tokenizer files.

data (CPU, tokenizer only): renders all H-17 rows (sha256 pinned; another file is refused) with m8_train.build_example, the empty
thought channel kept (B236's checks: the prompt ends with it, and dwq's TextDataset ids equal build_example's ids plus the one eos it
appends), into DIR/hf/train.jsonl ({"text"} only; nothing else in hf/). It predicts dwq's seed-0 permutation (np.random.seed(seed);
np.random.permutation(n), as dwq.main and load_data run it), sets num_samples to the smallest N whose first N rows hold at least
--target-tokens dwq-counted tokens (length - 1 per row after the cut: the positions dwq's loss counts), and the validation set to the
next --num-valid rows. It then calls dwq's own load_data and refuses (exit 1) unless the rows it returns are the predicted ones.
DIR/manifest.json: rows_sha256, train_jsonl_sha256, num_samples, num_valid, train_ids, valid_ids, train_tokens, valid_tokens (both
dwq-counted), train_rows_sha256 / valid_rows_sha256 (the sha256 of each row's token ids, in dwq's order), eos_appended true, seed,
max_seq_length, the tokenizer files' sha256. A second run with the manifest present checks it and writes nothing.

targets: loads the master (lazy, as dwq.main) and computes dwq's targets (the top-1024 logits and their indices of each batch; valid
first, then train) into OUT/{valid,train}/<i:010d>.safetensors, one file per batch: written under a temporary name, synced and renamed,
then one line {split, i, sha256, tok, s} is appended to OUT/targets_manifest.jsonl. OUT/targets_meta.json (written when the folder is
made) names the data manifest and the master's tree hash. RESUME: a rerun computes only the indices without a manifest line; a target
file without its manifest line (and any temporary file) is deleted first: the only delete, and only in a folder whose targets_meta.json
is this run's. A torn last manifest line (no newline after it and not valid JSON: a write cut by a SIGKILL) is moved aside to
OUT/targets_manifest.jsonl.torn.<UTC> and its target is computed again; any other line that is not a manifest line is refused. When the file counts equal the batch counts, OUT/targets.done: {done, n_train, n_valid, manifest_sha256 (the sha256 of
the manifest's lines sorted by split and index, without the seconds, so a resumed pass and a straight pass hash alike), source{dir,
tree_hash}, data_manifest_sha256, seconds, peak_gb, ...}. dwq's own has_targets test is never used: it calls a folder with any single
train and valid file complete (dwq.py:321-325).

distill: refuses without targets.done, when the targets' source tree hash is not --model's, when their data manifest is not --data's,
or when the target files, their count or their sha256 differ from the manifest. It builds the student as dwq.main does (a deep copy of
the lazily loaded master, quantize_model(group_size 64, bits B, mode affine), the master deleted, the wired limit set, Adam(1e-6,
bias_correction=True)) and runs its own copy of dwq_quantize's loop (model.train(), scales and biases unfrozen, gradient checkpointing
on the first layer's class, float32 accumulation, the same loss, step and validation). The initial validation, then the steps; every
--save-every steps RUN/ckpt/step_<k>/: params.safetensors (the float32 scales and biases), optimizer.safetensors (Adam's state with
its step), meta.json last (the sha256 of both files, step, the loss sums, valid_loss_initial, data_manifest_sha256,
targets_manifest_sha256, bits, script_sha256, ...). Written into ckpt/.tmp_* and renamed; the last --keep-last are kept. The last step
is always saved before the final validation. Then EXPORT.partial (dwq's save), its config.json checked to read bits / 64 / affine,
renamed to EXPORT, and EXPORT.done: line I's export fields (done, export, bytes, files, tree_hash, quantization, source{dir,
tree_hash}, command, finished, line) and script_sha256, data, targets_manifest_sha256, steps, valid_loss_initial, valid_loss_final,
valid_worse (dwq's warning as a bool), resumed_from, peak_gb, wall_s. dwq's validation every 200 steps is never reached (num_samples is
about 62) and is not copied.
RESUME: the same command restarts from the newest valid ckpt/step_<k>: the student is rebuilt from the master, the params and Adam's
state are loaded, and the first k batches of dwq's seeded order are skipped. RUN/valid_initial.json keeps the initial validation, so a
stop before the first save does not redo it. A checkpoint whose meta differs (data, targets, bits, script, source) is refused (6); so
are step folders none of which is valid and an EXPORT without its .done (the conductor decides). An EXPORT.partial from an earlier run
(an export cut by a kill) is moved aside to EXPORT.partial.<UTC> (nothing deleted) and the export is made again.
SIGTERM: the handler sets a flag. A batch-1 step is one MLX eval, which cannot be interrupted, so the flag is read at the next step
boundary (and between validation batches): the step that was computing completes and is the last whole step; no new step starts; the
last whole step is saved if it is not saved yet, and the exit is 143. (Under run_guarded.py the SIGKILL follows 30 s after the SIGTERM;
on the 31B a step at 8k takes about 2 minutes, so a SIGTERM inside a step usually ends as that SIGKILL, and the resume falls back to
the last save: at most --save-every steps are lost.) --until: no new step, target file or pass starts at or after it; the last whole
step is saved and the exit is 5.

LINES (one per item; ids, counts, seconds, losses and sha256 prefixes only, never row text):
  DWQ STEP phase=<targets-valid|targets-train|distill|valid-initial|valid-final> i=<k>/<n> tok=<int> s=<sec> [loss=<x>] peak_gb=<x>
  DWQ SAVE step=<k> s=<sec>     DWQ RESUME from=<k>     DWQ VALID when=<initial|final> loss=<x> tok=<int>
  DWQ MEM ... every --mem-report-s (60) seconds from the 250 GB watchdog thread (exit 9 above --cap-gb)
  DWQ START / DATA / PLAN / REFUSED / ERROR / UNTIL / SIGTERM lines, and DWQ END rc=<n> cmd=.. phase=.. wall_s=.. peak_gb=..
EXIT: 0 done; 1 failed (an error; the record is not written); 5 stopped at --until after a save; 6 refused (arguments or inputs;
nothing written); 9 the in-process watchdog fired; 143 SIGTERM (after a save where one is due).
--stub: no training and no targets computed; the same folders, files (small, with the real names), records and lines, the same
resume, --until and SIGTERM handling. data and targets import no mlx. distill's export is real: --model is quantized with mlx_lm
(dwq's own load, quantize_model at --bits / 64 / affine, and save), so the stub's export is a quantized model mlx_lm loads (the PTQ
of --model, not distilled; EXPORT.done's stub_export says so) and --model must then be a loadable (tiny) model; mlx_lm is imported
for that export only. --stub-n sets the data's sizes (num_samples N, num_valid min(--num-valid, N)); targets and distill take their
counts from the data manifest. --stub-fail / --stub-watchdog PHASE[:K] exit 1 / 9 before item K (default: the first item that runs) of
that phase, on the first --stub-times runs (default 1) in the same output folder (a marker file counts them), so a planted failure
can fail N attempts of the same command and the next attempt goes on; --stub-sigterm-at K sends SIGTERM to this process after item K
(targets: the K-th file in valid-then-train order; distill: step K), once per folder (a resumed run starts past item K, so it is
not reached again). In stub mode a rows file other than H-17's is noted, not refused. --dry-run prints the resolved command, the inputs and their state, the
outputs and the planned seconds, imports no mlx, loads no model and writes nothing.
Tests only (help hidden): --mem-report-s S; --test-pause-after PHASE:K (after item K, print one line and wait, silent, up to 120 s
for a SIGTERM: the guard's stall timer or a SIGTERM to the guard then lands at a known point); distill --stub-fake-export (with
--stub: a small fake export, no mlx import, for the fast stub tests on a fake --model).
"""
import argparse
import copy
import datetime as dt
import hashlib
import json
import os
import re
import shutil
import signal
import socket
import sys
import threading
import time
from pathlib import Path
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT / "scripts") not in sys.path:
    sys.path.insert(0, str(ROOT / "scripts"))

import m8_line_i_lib as LI  # noqa: E402  atomic_json, tree_hash, sha_file, portable, tilde, iso, weights_sha, venv_versions

TZ = ZoneInfo("Europe/Berlin")
EXIT_OK, EXIT_FAILED, EXIT_UNTIL, EXIT_REFUSED, EXIT_WATCHDOG, EXIT_SIGTERM = 0, 1, 5, 6, 9, 143
ROWS_SHA = "a6c1c2b094b1a9533854ebb93434ac9452fb295a97ab2d69265bd450eacca6a1"   # H-17 (B194), as scripts/m8_night3_lib.py pins it
TOKENIZER_DEFAULT = "work/m8/fused/dpo_e2"     # the tokenizer files of every M8 fuse are the base snapshot's (B236; checked per run)
TOKENIZER_FILES = ("tokenizer.json", "tokenizer_config.json", "chat_template.jinja")
FIXED = {"batch_size": 1, "group_size": 64, "learning_rate": 1e-6, "seed": 0, "max_seq_length": 8192}
MODE, TEMPERATURE, DTYPE, TOPK = "affine", 2.0, "bfloat16", 1024    # dwq.py: mode, dwq_quantize's temperature and dtype, the top-k
BITS_ALLOWED = (4, 2)
REFUSED_FLAGS = ("--quantized-model", "--pipeline", "--trust-remote-code", "--targets-only")
OFFLINE_ENV = {"HF_HUB_OFFLINE": "1", "HF_DATASETS_OFFLINE": "1", "TRANSFORMERS_OFFLINE": "1"}
THOUGHT = "<|channel>thought\n<channel|>"
PHASES = ("data", "targets-valid", "targets-train", "valid-initial", "distill", "valid-final", "export")
TARGET_RE = re.compile(r"^(\d{10})\.safetensors$")
STEP_RE = re.compile(r"^step_(\d+)$")
LINE = "M (1) DWQ (B249)"
# B236's measured rates (work/m8/dwq_probe/runs/20261203_125856/summary.txt), tokens per second, (slow, fast)
RATES = {"targets": (269.7, 307.2), "train": (65.5, 76.1), "valid": (285.4, 324.2)}
DEFAULT_TOK = {"train": 300000, "valid": 155273}   # B210 Q3's 0.3M; B236's n_valid 32 at the mean row
FIXED_S = {"load": (60, 180), "export": (60, 240), "ckpt": (10, 40), "data": (60, 180)}
CKPT_FILES = ("params.safetensors", "optimizer.safetensors")
META_MATCH = ("data_manifest_sha256", "targets_manifest_sha256", "bits", "script_sha256", "source_tree_hash", "group_size",
              "learning_rate", "seed", "max_seq_length", "num_samples")


class Refusal(Exception):
    pass


class Failed(Exception):
    pass


class Stop(Exception):
    def __init__(self, code, why):
        super().__init__(why)
        self.code, self.why = code, why


def say(s):
    sys.stdout.write(s + "\n")
    sys.stdout.flush()


def script_sha():
    return LI.sha_file(Path(__file__).resolve())


def sha_bytes(b):
    return hashlib.sha256(b).hexdigest()


def ids_sha(ids):
    return sha_bytes(json.dumps([int(x) for x in ids]).encode())


def p(path):
    """A path for a record or a line: relative to the repository when inside it, else with ~ for the home folder."""
    ap = Path(os.path.abspath(os.path.expanduser(str(path))))
    try:
        return str(ap.relative_to(ROOT))
    except ValueError:
        return LI.tilde(ap)


def fsync_file(path):
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def read_json(path):
    try:
        return json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None


# ---------------------------------------------------------------- arguments
class Parser(argparse.ArgumentParser):
    def error(self, message):
        raise Refusal(f"arguments: {message}")


def build_parser():
    ap = Parser(prog="m8_dwq.py", description=__doc__.split("\n\n")[0])
    sub = ap.add_subparsers(dest="cmd", required=True, parser_class=Parser)

    def common(q):
        q.add_argument("--stub", action="store_true")
        q.add_argument("--stub-n", type=int, default=3)
        q.add_argument("--stub-step-s", type=float, default=0.0)
        q.add_argument("--stub-fail", default=None)
        q.add_argument("--stub-watchdog", default=None)
        q.add_argument("--stub-sigterm-at", type=int, default=None)
        q.add_argument("--stub-times", type=int, default=1)
        q.add_argument("--dry-run", action="store_true")
        q.add_argument("--fake-now", default=None)
        q.add_argument("--clock-speed", type=float, default=1.0)
        q.add_argument("--mem-report-s", type=float, default=60.0, help=argparse.SUPPRESS)
        q.add_argument("--test-pause-after", default=None, help=argparse.SUPPRESS)
        q.add_argument("--seed", type=int, default=FIXED["seed"])
        q.add_argument("--max-seq-length", type=int, default=FIXED["max_seq_length"])

    d = sub.add_parser("data")
    d.add_argument("--rows", required=True)
    d.add_argument("--out", required=True)
    d.add_argument("--target-tokens", type=int, default=300000)
    d.add_argument("--num-valid", type=int, default=32)
    d.add_argument("--tokenizer", default=TOKENIZER_DEFAULT)
    common(d)

    t = sub.add_parser("targets")
    t.add_argument("--model", required=True)
    t.add_argument("--data", required=True)
    t.add_argument("--out", required=True)
    t.add_argument("--until", default=None)
    t.add_argument("--cap-gb", type=float, default=250.0)
    t.add_argument("--batch-size", type=int, default=FIXED["batch_size"])
    common(t)

    x = sub.add_parser("distill")
    x.add_argument("--model", required=True)
    x.add_argument("--data", required=True)
    x.add_argument("--targets", required=True)
    x.add_argument("--bits", type=int, required=True)
    x.add_argument("--run", required=True)
    x.add_argument("--export", required=True)
    x.add_argument("--save-every", type=int, default=8)
    x.add_argument("--keep-last", type=int, default=2)
    x.add_argument("--until", default=None)
    x.add_argument("--cap-gb", type=float, default=250.0)
    x.add_argument("--batch-size", type=int, default=FIXED["batch_size"])
    x.add_argument("--group-size", type=int, default=FIXED["group_size"])
    x.add_argument("--learning-rate", type=float, default=FIXED["learning_rate"])
    x.add_argument("--grad-checkpoint", action="store_true", help="always on (fixed); accepted for an explicit command line")
    x.add_argument("--stub-fake-export", action="store_true", help=argparse.SUPPRESS)
    common(x)
    return ap


def parse_when(s):
    t = dt.datetime.fromisoformat(s)
    return t.replace(tzinfo=TZ) if t.tzinfo is None else t.astimezone(TZ)


def phase_spec(spec):
    if spec is None:
        return None
    ph, _, k = spec.partition(":")
    if ph not in PHASES or (k and not k.isdigit()):
        raise Refusal(f"arguments: {spec!r} is not PHASE[:K] with PHASE one of {', '.join(PHASES)}")
    return ph, (int(k) if k else None)


def check_args(a):
    bad = []
    for k, v in FIXED.items():
        if hasattr(a, k) and getattr(a, k) != v:
            bad.append(f"--{k.replace('_', '-')} {getattr(a, k)} (fixed: {v})")
    if a.cmd == "distill":
        if a.bits not in BITS_ALLOWED:
            bad.append(f"--bits {a.bits} (4 or 2)")
        if a.save_every < 1:
            bad.append(f"--save-every {a.save_every} (at least 1)")
        if a.keep_last < 2:
            bad.append(f"--keep-last {a.keep_last} (at least 2)")
    if a.cmd == "data":
        if a.num_valid < 1:
            bad.append(f"--num-valid {a.num_valid} (at least 1)")
        if a.target_tokens < 1:
            bad.append(f"--target-tokens {a.target_tokens} (at least 1)")
    if a.stub_n < 1:
        bad.append(f"--stub-n {a.stub_n} (at least 1)")
    if a.stub_times < 1:
        bad.append(f"--stub-times {a.stub_times} (at least 1)")
    if getattr(a, "stub_fake_export", False) and not a.stub:
        bad.append("--stub-fake-export without --stub")
    if a.clock_speed <= 0:
        bad.append(f"--clock-speed {a.clock_speed} (above 0)")
    for name in ("until", "fake_now"):
        v = getattr(a, name, None)
        if v:
            try:
                parse_when(v)
            except ValueError:
                bad.append(f"--{name.replace('_', '-')} {v!r} is not an ISO time")
    if getattr(a, "cap_gb", 1.0) <= 0:
        bad.append(f"--cap-gb {a.cap_gb} (above 0)")
    a.stub_fail_spec = phase_spec(a.stub_fail)
    a.stub_watchdog_spec = phase_spec(a.stub_watchdog)
    a.pause_spec = phase_spec(a.test_pause_after)
    if a.pause_spec is not None and a.pause_spec[1] is None:
        bad.append("--test-pause-after needs PHASE:K")
    if bad:
        raise Refusal("the fixed values or arguments: " + "; ".join(bad))


# ---------------------------------------------------------------- the clock, the stop flag, the stub knobs
class Clock:
    def __init__(self, fake=None, speed=1.0):
        self.fake = parse_when(fake) if fake else None
        self.speed, self.m0 = float(speed), time.monotonic()

    def now(self):
        if self.fake is None:
            return dt.datetime.now(TZ)
        return (self.fake + dt.timedelta(seconds=(time.monotonic() - self.m0) * self.speed)).astimezone(TZ)


class Ctl:
    def __init__(self, a):
        self.a = a
        self.clock = Clock(a.fake_now, a.clock_speed)
        self.until = parse_when(a.until) if getattr(a, "until", None) else None
        self.stop = False
        self.t0 = time.time()
        self.phase = "start"
        self.peak = 0.0
        self.peak_fn = lambda: 0.0

    def install_sigterm(self):
        def on_term(*_):
            self.stop = True
        signal.signal(signal.SIGTERM, on_term)

    def peak_gb(self):
        try:
            self.peak = max(self.peak, float(self.peak_fn()))
        except Exception:       # noqa: BLE001 (a reading, never fatal)
            pass
        return self.peak

    def boundary(self, where):
        """Before a new step, file or pass: SIGTERM -> Stop(143); --until passed -> Stop(5)."""
        if self.stop:
            raise Stop(EXIT_SIGTERM, f"SIGTERM before {where}")
        if self.until is not None and self.clock.now() >= self.until:
            raise Stop(EXIT_UNTIL, f"--until {self.until:%Y-%m-%dT%H:%M} reached (now {self.clock.now():%Y-%m-%dT%H:%M:%S}) "
                                   f"before {where}")

    def sigterm_only(self, where):
        if self.stop:
            raise Stop(EXIT_SIGTERM, f"SIGTERM in {where}")

    def fire(self, folder, phase, k):
        """--stub-fail / --stub-watchdog: exit 1 / 9 before item k of the phase, on the first --stub-times runs in the output
        folder (the marker file holds one line per firing)."""
        if not self.a.stub:
            return
        for kind, spec, code in (("fail", self.a.stub_fail_spec, EXIT_FAILED), ("watchdog", self.a.stub_watchdog_spec, EXIT_WATCHDOG)):
            if spec is None or spec[0] != phase or (spec[1] is not None and spec[1] != k):
                continue
            marker = Path(folder) / f".stub_{kind}_{phase}.fired"
            fired = len(marker.read_text().splitlines()) if marker.exists() else 0
            if fired >= self.a.stub_times:
                continue
            Path(folder).mkdir(parents=True, exist_ok=True)
            with open(marker, "a") as f:
                f.write(LI.iso() + "\n")
            n = f"{fired + 1}/{self.a.stub_times}"
            if kind == "watchdog":
                say(f"DWQ WATCHDOG fired (stub) phase={phase} i={k} active_gb=0.00 cap_gb={getattr(self.a, 'cap_gb', 0):g} exit={code} "
                    f"run={n}")
            else:
                say(f"DWQ ERROR stub failure phase={phase} i={k} (--stub-fail) run={n}")
            raise Stop(code, f"stub {kind} at {phase} {k}")

    def after_item(self, folder, phase, k, ordinal):
        """--stub-sigterm-at (stub, once per folder) and --test-pause-after (tests, real path)."""
        a = self.a
        if a.stub and a.stub_sigterm_at is not None and ordinal == a.stub_sigterm_at:
            marker = Path(folder) / f".stub_sigterm_{ordinal}.fired"
            if not marker.exists():
                marker.write_text(LI.iso() + "\n")
                say(f"DWQ STUB sigterm after item {ordinal}")
                os.kill(os.getpid(), signal.SIGTERM)
        if a.pause_spec is not None and a.pause_spec == (phase, k):
            say(f"DWQ TEST pause after phase={phase} i={k} (waiting for a SIGTERM, up to 120 s)")
            end = time.time() + 120
            while not self.stop and time.time() < end:
                time.sleep(0.05)


# ---------------------------------------------------------------- offline guards (B236's dwq_launch.py)
class DownloadRefused(OSError):
    pass


def set_offline(cache):
    os.environ.update(OFFLINE_ENV)
    Path(cache).mkdir(parents=True, exist_ok=True)
    os.environ["HF_DATASETS_CACHE"] = str(Path(cache).resolve())


def block_network():
    orig_connect, orig_connect_ex = socket.socket.connect, socket.socket.connect_ex

    def guard(sock):
        if getattr(socket, "AF_UNIX", None) is not None and sock.family == socket.AF_UNIX:
            return
        raise DownloadRefused(f"network access refused in m8_dwq (a connect to a {sock.family.name} address); the run is offline")

    def connect(self, addr):
        guard(self)
        return orig_connect(self, addr)

    def connect_ex(self, addr):
        guard(self)
        return orig_connect_ex(self, addr)

    def create_connection(*a, **k):
        raise DownloadRefused("network access refused in m8_dwq (socket.create_connection); the run is offline")
    socket.socket.connect = connect
    socket.socket.connect_ex = connect_ex
    socket.create_connection = create_connection


def block_hub(modules):
    def refuse(*a, **k):
        raise DownloadRefused(f"a Hugging Face Hub download was asked for ({a[0] if a else k.get('repo_id')!r}); the run is offline")
    for mod in modules:
        for name in ("snapshot_download", "hf_hub_download"):
            if hasattr(mod, name):
                setattr(mod, name, refuse)


def import_dwq():
    """mlx and dwq, after the network block; the Hub's download functions refused."""
    block_network()
    import mlx.core as mx
    import huggingface_hub
    import mlx_lm.utils as mu
    import mlx_lm.quant.dwq as dwq
    mods = [huggingface_hub, mu, dwq]
    for name in ("huggingface_hub._snapshot_download", "huggingface_hub.file_download"):
        if name in sys.modules:
            mods.append(sys.modules[name])
    block_hub(mods)
    return mx, dwq


# ---------------------------------------------------------------- the watchdog (B236's guard.py, exit 9)
def install_watchdog(mx, cap_gb, report_s, poll_s=0.1):
    cap = int(cap_gb * 1e9)
    state = {"max_active": 0}
    say(f"DWQ GUARD cap_gb={cap_gb:g} poll_s={poll_s:g} report_s={report_s:g} (the watchdog ends the process above the cap, "
        f"exit {EXIT_WATCHDOG})")

    def watch():
        last = 0.0
        while True:
            act = mx.get_active_memory()
            state["max_active"] = max(state["max_active"], act)
            if act > cap:
                say(f"DWQ WATCHDOG fired: active {act / 1e9:.2f} GB is above the cap of {cap_gb:g} GB (peak "
                    f"{mx.get_peak_memory() / 1e9:.2f} GB); the process ends here on purpose, exit {EXIT_WATCHDOG}")
                say(f"DWQ END rc={EXIT_WATCHDOG} phase=watchdog")
                os._exit(EXIT_WATCHDOG)
            now = time.time()
            if now - last >= report_s:
                last = now
                say(f"DWQ MEM active_gb={act / 1e9:.2f} peak_gb={mx.get_peak_memory() / 1e9:.2f} "
                    f"cache_gb={mx.get_cache_memory() / 1e9:.2f} max_active_gb={state['max_active'] / 1e9:.2f}")
            time.sleep(poll_s)
    threading.Thread(target=watch, name="m8-dwq-watchdog", daemon=True).start()


def install_stub_mem(report_s):
    def watch():
        while True:
            say("DWQ MEM active_gb=0.00 peak_gb=0.00 cache_gb=0.00 max_active_gb=0.00 stub=1")
            time.sleep(report_s)
    threading.Thread(target=watch, name="m8-dwq-stub-mem", daemon=True).start()


# ---------------------------------------------------------------- inputs shared by targets and distill
def check_model(model, stub):
    m = Path(model)
    if not m.is_dir():
        raise Refusal(f"--model {model} is not a local folder (loading it would download from the Hugging Face Hub)")
    if stub:
        return
    miss = [f for f in ("config.json",) + TOKENIZER_FILES[:2] if not (m / f).exists()]
    if not list(m.glob("*.safetensors")):
        miss.append("*.safetensors")
    if miss:
        raise Refusal(f"--model {p(m)} lacks {', '.join(miss)}: mlx_lm would fetch them (a download)")


def tokenizer_shas(folder):
    return {f: (LI.sha_file(Path(folder) / f) if (Path(folder) / f).exists() else None) for f in TOKENIZER_FILES}


def read_data(data, stub):
    """-> (manifest, its sha256). Refuses a missing, foreign or changed data folder."""
    d = Path(data)
    mp = d / "manifest.json"
    if not mp.is_file():
        raise Refusal(f"--data {p(d)} has no manifest.json (the data step has not run)")
    man = read_json(mp)
    if not isinstance(man, dict) or man.get("task") != "B249 m8_dwq data":
        raise Refusal(f"{p(mp)} is not a manifest of m8_dwq.py data")
    if bool(man.get("stub")) != bool(stub):
        raise Refusal(f"{p(mp)} was written {'with' if man.get('stub') else 'without'} --stub; this run is "
                      f"{'' if stub else 'not '}a stub")
    if man.get("rows_sha256") != ROWS_SHA and not stub:
        raise Refusal(f"{p(mp)}: rows_sha256 {str(man.get('rows_sha256'))[:12]}... is not H-17's {ROWS_SHA[:12]}...")
    tj = d / "hf" / "train.jsonl"
    if not tj.is_file() or LI.sha_file(tj) != man.get("train_jsonl_sha256"):
        raise Refusal(f"{p(tj)} is missing or is not the manifest's train.jsonl")
    names = sorted(x.name for x in (d / "hf").iterdir())
    if names != ["train.jsonl"]:
        raise Refusal(f"{p(d / 'hf')} must hold train.jsonl and nothing else (holds {names}): another file would be read as data")
    for k, v in FIXED.items():
        if k in man and man[k] != v:
            raise Refusal(f"{p(mp)}: {k} {man[k]} is not the fixed {v}")
    return man, LI.sha_file(mp)


def check_tokenizer(model, man, stub):
    if stub:
        return
    want = (man.get("tokenizer") or {}).get("files_sha256")
    got = tokenizer_shas(model)
    if want != got:
        raise Refusal(f"--model {p(model)}'s tokenizer files differ from the ones the data was rendered with "
                      f"({p((man.get('tokenizer') or {}).get('dir', '?'))})")


def load_split(dwq, np, mx, tokenizer, hf_dir, man):
    """dwq's own load_data with dwq.main's seeding; refuses unless it returns the manifest's rows in the manifest's order."""
    np.random.seed(man["seed"])
    mx.random.seed(man["seed"])
    train, valid = dwq.load_data(tokenizer, str(hf_dir), man["num_samples"], man["max_seq_length"],
                                 num_valid_samples=man["num_valid"])
    got_t, got_v = [ids_sha(t) for t, _ in train], [ids_sha(t) for t, _ in valid]
    if got_t != man["train_rows_sha256"] or got_v != man["valid_rows_sha256"]:
        raise Refusal("dwq's load_data does not return the rows the data manifest recorded (train "
                      f"{sum(a == b for a, b in zip(got_t, man['train_rows_sha256']))}/{len(man['train_rows_sha256'])}, valid "
                      f"{sum(a == b for a, b in zip(got_v, man['valid_rows_sha256']))}/{len(man['valid_rows_sha256'])} equal)")
    return train, valid


# ---------------------------------------------------------------- data
def render_all(rows, tok_hf, wtok):
    """B236's render_all (build_data.py), the master's tokenizer only. -> [{"id", "text", "dwq_ids"}]; raises Refusal."""
    import m8_train as TR
    from mlx_lm.tuner.datasets import TextDataset
    traits = TR.template_traits(tok_hf)
    eos = wtok.eos_token_id
    out, bad = [], []
    for j, r in enumerate(rows):
        if not isinstance(r.get("d1"), dict) or r["d1"].get("keep") is not True:
            bad.append(f"{r.get('id')}: d1.keep is not true (not a trained row)")
            continue
        e = TR.build_example(tok_hf, r, traits)
        if not e["prompt"].endswith(THOUGHT):
            bad.append(f"{r['id']}: the prompt does not end with RE's empty thought channel")
        d, off = TextDataset([{"text": e["text"]}], wtok).process({"text": e["text"]})
        want = list(e["ids"]) + ([] if e["ids"][-1] == eos else [eos])
        if list(d) != want or off != 0:
            bad.append(f"{r['id']}: dwq's TextDataset ids differ from build_example's ids + eos")
        out.append({"id": str(r["id"]), "text": e["text"], "dwq_ids": list(d)})
        if (j + 1) % 20 == 0 or j + 1 == len(rows):
            say(f"DWQ DATA rendered={j + 1}/{len(rows)}")
    if bad:
        raise Refusal(f"{len(bad)} rendering check(s) failed: " + "; ".join(bad[:10]) + (" ..." if len(bad) > 10 else ""))
    return out, eos


def predict(n, seed, cut_tok, target_tokens, num_valid):
    """dwq.main's np.random.seed(seed), then load_data's np.random.permutation(n). -> (perm, N) or Refusal."""
    import numpy as np
    np.random.seed(seed)
    perm = np.random.permutation(n).tolist()
    acc, N = 0, None
    for j, q in enumerate(perm):
        acc += cut_tok[q]
        if acc >= target_tokens:
            N = j + 1
            break
    if N is None or N + num_valid > n:
        raise Refusal(f"{n} rows cannot give {target_tokens} training tokens and {num_valid} validation rows")
    return perm, N


def data_manifest(a, rows_sha, ids, cut, perm, N, nv, tok_dir, body_sha, check, stub):
    tp, vp = perm[:N], perm[N:N + nv]
    ntok = [max(len(c) - 1, 0) for c in cut]
    return {
        "task": "B249 m8_dwq data", "stub": bool(stub), "created": LI.iso(), "script_sha256": script_sha(),
        "rows": p(a.rows), "rows_sha256": rows_sha, "rows_n": len(ids), "rows_pin": ROWS_SHA,
        "train_jsonl_sha256": body_sha, "num_samples": N, "num_valid": nv,
        "train_ids": [ids[q] for q in tp], "valid_ids": [ids[q] for q in vp],
        "train_tokens": sum(ntok[q] for q in tp), "valid_tokens": sum(ntok[q] for q in vp),
        "train_rows_tokens": sum(len(cut[q]) for q in tp), "valid_rows_tokens": sum(len(cut[q]) for q in vp),
        "token_rule": "train_tokens / valid_tokens: dwq-counted tokens, length - 1 per row after the --max-seq-length cut (the "
                      "positions dwq's loss masks in); *_rows_tokens: the rows' lengths",
        "train_rows_sha256": [ids_sha(cut[q]) for q in tp], "valid_rows_sha256": [ids_sha(cut[q]) for q in vp],
        "ids_in_file_order": ids, "rows_tokens": [len(c) for c in cut], "perm": [int(q) for q in perm],
        "perm_sha256": ids_sha(perm), "split_rule": f"np.random.seed({a.seed}); np.random.permutation({len(ids)}) as dwq.main and "
                                                     f"load_data; num_samples = the smallest N reaching {a.target_tokens} tokens",
        "target_tokens": a.target_tokens, "eos_appended": True, "seed": a.seed, "max_seq_length": a.max_seq_length,
        "batch_size": FIXED["batch_size"],
        "longest_row_tokens": max(len(c) for c in cut) if cut else 0, "rows_cut": sum(1 for c in cut if len(c) >= a.max_seq_length),
        "tokenizer": {"dir": p(tok_dir), "files_sha256": tokenizer_shas(tok_dir) if not stub else {}},
        "dwq_load_data_check": check,
        "deviation": "dwq's TextDataset appends one eos token after each row's closure; RE's served text has no such token (B236; "
                     "accepted, disclosed: one token a row)",
    }


def cmd_data(a, ctl):
    out = Path(a.out)
    hf, mp = out / "hf", out / "manifest.json"
    rows_p = Path(a.rows)
    if not rows_p.is_file():
        raise Refusal(f"--rows {a.rows} is not a file")
    rows_sha = LI.sha_file(rows_p)
    if rows_sha != ROWS_SHA:
        if a.stub:
            say(f"DWQ STUB rows_sha256 {rows_sha[:12]}... is not H-17's {ROWS_SHA[:12]}... (noted; a stub does not refuse it)")
        else:
            raise Refusal(f"--rows {p(rows_p)}: sha256 {rows_sha[:12]}... is not H-17's pin {ROWS_SHA[:12]}...")
    tok_dir = Path(a.tokenizer)
    if not a.stub:
        miss = [f for f in TOKENIZER_FILES if not (tok_dir / f).exists()]
        if miss:
            raise Refusal(f"--tokenizer {p(tok_dir)} lacks {', '.join(miss)}")
    if a.dry_run:
        n = sum(1 for _ in open(rows_p, encoding="utf-8"))
        say(f"DWQ PLAN cmd=data rows={p(rows_p)} n={n} sha256={rows_sha[:12]} pin={'ok' if rows_sha == ROWS_SHA else 'DIFFERS'}")
        say(f"DWQ PLAN input tokenizer={p(tok_dir)} files={'present' if all((tok_dir / f).exists() for f in TOKENIZER_FILES) else 'MISSING'}")
        say(f"DWQ PLAN output {p(hf / 'train.jsonl')} {p(mp)} state={'built' if mp.exists() else 'to write'}")
        say(f"DWQ PLAN settings target_tokens={a.target_tokens} num_valid={a.num_valid} seed={a.seed} "
            f"max_seq_length={a.max_seq_length} (CPU, tokenizer only)")
        say(f"DWQ PLAN planned_s={sum(FIXED_S['data']) // 2} (low {FIXED_S['data'][0]}, high {FIXED_S['data'][1]})")
        say("DWQ PLAN dry run: nothing written, no model loaded")
        return EXIT_OK
    if mp.exists():
        man = read_json(mp) or {}
        tj = hf / "train.jsonl"
        same = (man.get("task") == "B249 m8_dwq data" and man.get("rows_sha256") == rows_sha and bool(man.get("stub")) == a.stub
                and man.get("target_tokens") == a.target_tokens and man.get("seed") == a.seed
                and man.get("max_seq_length") == a.max_seq_length and tj.is_file() and LI.sha_file(tj) == man.get("train_jsonl_sha256")
                and (a.stub or man.get("num_valid") == a.num_valid))
        if not same:
            raise Refusal(f"{p(mp)} exists and does not match this command (another rows file, settings or train.jsonl); the "
                          "conductor decides")
        say(f"DWQ DATA already built: num_samples={man['num_samples']} num_valid={man['num_valid']} "
            f"train_tokens={man['train_tokens']} manifest_sha256={LI.sha_file(mp)[:12]}")
        return EXIT_OK
    rows = [json.loads(line) for line in open(rows_p, encoding="utf-8") if line.strip()]
    ids = [str(r.get("id")) for r in rows]
    if len(set(ids)) != len(ids):
        raise Refusal(f"--rows {p(rows_p)}: the ids are not unique")
    ctl.fire(out, "data", 1)
    if a.stub:
        if len(rows) < 2:
            raise Refusal(f"--rows {p(rows_p)} holds {len(rows)} rows; a stub needs at least 2")
        texts = [f"stub row {k}" for k in range(len(rows))]
        cut = [[k + 2] * 50 for k in range(len(rows))]
        N = min(a.stub_n, len(rows) - 1)
        nv = max(1, min(a.num_valid, a.stub_n, len(rows) - N))
        perm = list(range(len(rows)))
        check = "stub: not run"
    else:
        set_offline(out / "hf_cache")
        mx, dwq = import_dwq()
        mx.set_default_device(mx.cpu)
        import numpy as np
        from transformers import AutoTokenizer
        tok_hf = AutoTokenizer.from_pretrained(str(tok_dir))
        wtok = dwq.load_tokenizer(str(tok_dir))
        rendered, eos = render_all(rows, tok_hf, wtok)
        texts = [x["text"] for x in rendered]
        cut = [x["dwq_ids"][:a.max_seq_length] for x in rendered]
        perm, N = predict(len(rows), a.seed, [max(len(c) - 1, 0) for c in cut], a.target_tokens, a.num_valid)
        nv = a.num_valid
        check = None
    body = "".join(json.dumps({"text": t}, ensure_ascii=False) + "\n" for t in texts).encode("utf-8")
    hf.mkdir(parents=True, exist_ok=True)
    tj = hf / "train.jsonl"
    if tj.exists():
        if tj.read_bytes() != body:
            raise Refusal(f"{p(tj)} exists without a manifest and differs from this rendering; the conductor decides")
    else:
        tmp = out / ".train.jsonl.tmp"
        tmp.write_bytes(body)
        fsync_file(tmp)
        os.replace(tmp, tj)
    if not a.stub:
        np.random.seed(a.seed)
        mx.random.seed(a.seed)
        train, valid = dwq.load_data(wtok, str(hf), N, a.max_seq_length, num_valid_samples=a.num_valid)
        tp, vp = perm[:N], perm[N:N + a.num_valid]
        same = ([ids_sha(t) for t, _ in train] == [ids_sha(cut[q]) for q in tp]
                and [ids_sha(t) for t, _ in valid] == [ids_sha(cut[q]) for q in vp])
        if not same:
            raise Failed("dwq's own load_data returned other rows than the predicted seed-0 split")
        check = "dwq's load_data (np.random.seed(seed) first) returned the predicted train and valid rows in order"
    man = data_manifest(a, rows_sha, ids, cut, perm, N, nv, tok_dir, sha_bytes(body), check, a.stub)
    LI.atomic_json(mp, man)
    say(f"DWQ DATA rows={len(rows)} rows_sha256={rows_sha[:12]} num_samples={man['num_samples']} num_valid={man['num_valid']} "
        f"train_tokens={man['train_tokens']} valid_tokens={man['valid_tokens']} longest={man['longest_row_tokens']} "
        f"train_ids_sha256={sha_bytes(json.dumps(man['train_ids']).encode())[:12]} perm_sha256={man['perm_sha256'][:12]} "
        f"manifest_sha256={LI.sha_file(mp)[:12]}")
    return EXIT_OK


# ---------------------------------------------------------------- targets: the folder and its manifest
def canon_sha(lines):
    order = {"valid": 0, "train": 1}
    rows = sorted(({"split": x["split"], "i": int(x["i"]), "sha256": x["sha256"], "tok": int(x["tok"])} for x in lines),
                  key=lambda x: (order[x["split"]], x["i"]))
    return sha_bytes("".join(json.dumps(x, sort_keys=True) + "\n" for x in rows).encode())


def utc_stamp():
    return dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")


def torn_tail(f):
    """-> the manifest's last line when it is torn (no newline after it and not valid JSON: a write cut by a SIGKILL), else None.
    A whole JSON line without its newline is not torn."""
    b = Path(f).read_bytes() if Path(f).exists() else b""
    if not b or b.endswith(b"\n"):
        return None
    tail = b[b.rfind(b"\n") + 1:]
    try:
        json.loads(tail.decode("utf-8"))
        return None
    except (ValueError, UnicodeDecodeError):
        return tail


def repair_manifest(out):
    """The targets' resume only: a torn last line is moved aside to targets_manifest.jsonl.torn.<UTC> (nothing deleted) and cut
    from the manifest, so its target is computed again (its file, now unlisted, is cleaned as any unlisted file); a whole last
    line without its newline gets the newline, so the next line is not glued to it. -> the torn line's byte count, or 0."""
    f = Path(out) / "targets_manifest.jsonl"
    tail = torn_tail(f)
    if tail is not None:
        aside = Path(out) / f"targets_manifest.jsonl.torn.{utc_stamp()}"
        aside.write_bytes(tail)
        fsync_file(aside)
        with open(f, "r+b") as fh:
            fh.truncate(f.stat().st_size - len(tail))
            fh.flush()
            os.fsync(fh.fileno())
        say(f"DWQ TORN the manifest's last line ({len(tail)} bytes, no newline, not JSON) is moved aside to {p(aside)}; "
            "its target is computed again")
        return len(tail)
    if f.exists() and f.stat().st_size and not f.read_bytes().endswith(b"\n"):
        with open(f, "a", encoding="utf-8") as fh:
            fh.write("\n")
            fh.flush()
            os.fsync(fh.fileno())
    return 0


def read_manifest_lines(out):
    """Strict: every non-empty line must be a manifest line (the targets' resume calls repair_manifest first)."""
    f = Path(out) / "targets_manifest.jsonl"
    lines = []
    if f.exists():
        for k, raw in enumerate(f.read_text(encoding="utf-8").splitlines()):
            if not raw.strip():
                continue
            try:
                x = json.loads(raw)
                if x["split"] not in ("valid", "train"):
                    raise ValueError
                lines.append(x)
            except (ValueError, KeyError, TypeError):
                raise Refusal(f"{p(f)} line {k + 1} is not a manifest line; the conductor decides")
    return lines


def target_file(out, split, i):
    return Path(out) / split / f"{int(i):010d}.safetensors"


def verify_listed(out, lines, hash_files=True):
    """Every listed file exists with its sha256 (hash_files) or at least exists; a split index listed twice is refused."""
    seen = set()
    for x in lines:
        key = (x["split"], int(x["i"]))
        if key in seen:
            raise Refusal(f"{p(out)}: {key[0]} {key[1]} is listed twice in the manifest; the conductor decides")
        seen.add(key)
        f = target_file(out, *key)
        if not f.is_file() or (hash_files and LI.sha_file(f) != x["sha256"]):
            raise Refusal(f"{p(f)} is listed in the manifest but is missing or differs from its sha256; the conductor decides")
    return seen


def targets_meta(man_sha, src_dir, src_th):
    return {"task": "B249 m8_dwq targets", "data_manifest_sha256": man_sha, "source": {"dir": p(src_dir), "tree_hash": src_th},
            "seed": FIXED["seed"], "max_seq_length": FIXED["max_seq_length"], "batch_size": FIXED["batch_size"], "topk": TOPK}


def targets_state(out, man, man_sha, src_dir, src_th):
    """-> 'done' | 'fresh' | 'resume'. Refuses a foreign or stale folder (exit 6)."""
    out = Path(out)
    done = out / "targets.done"
    if done.exists():
        rec = read_json(done) or {}
        lines = read_manifest_lines(out)
        why = []
        if rec.get("data_manifest_sha256") != man_sha:
            why.append("its data manifest is not --data's")
        if (rec.get("source") or {}).get("tree_hash") != src_th:
            why.append("its source tree hash is not --model's")
        if rec.get("n_train") != man["num_samples"] or rec.get("n_valid") != man["num_valid"]:
            why.append("its counts are not the data's")
        if canon_sha(lines) != rec.get("manifest_sha256"):
            why.append("its manifest does not hash to the record's")
        if why:
            raise Refusal(f"{p(out)}: stale or foreign targets ({'; '.join(why)}); the conductor decides")
        return "done"
    if not out.exists() or not any(out.iterdir()):
        return "fresh"
    meta = read_json(out / "targets_meta.json")
    if not isinstance(meta, dict) or meta.get("task") != "B249 m8_dwq targets":
        raise Refusal(f"{p(out)} is not empty and holds no targets_meta.json of this runner: a foreign folder (dwq's has_targets would "
                      "take any file for complete targets); the conductor decides")
    want = targets_meta(man_sha, src_dir, src_th)
    bad = [k for k in ("data_manifest_sha256", "seed", "max_seq_length", "batch_size", "topk") if meta.get(k) != want[k]]
    if (meta.get("source") or {}).get("tree_hash") != src_th:
        bad.append("source tree hash")
    if bad:
        raise Refusal(f"{p(out)}: stale targets (made for another {', '.join(bad)}); the conductor decides")
    return "resume"


def clean_unlisted(out, listed):
    """In this runner's own folder only: a target file without its manifest line, and temporary files, are deleted."""
    gone = 0
    for split in ("valid", "train"):
        d = Path(out) / split
        if not d.is_dir():
            continue
        for f in sorted(d.iterdir()):
            m = TARGET_RE.match(f.name)
            if f.is_file() and (m is None or (split, int(m.group(1))) not in listed):
                f.unlink()
                gone += 1
    return gone


def append_line(out, obj):
    f = Path(out) / "targets_manifest.jsonl"
    with open(f, "a", encoding="utf-8") as fh:
        fh.write(json.dumps(obj, sort_keys=True) + "\n")
        fh.flush()
        os.fsync(fh.fileno())


class StubTargets:
    def __init__(self, a, man, model):
        self.a, self.man, self.model = a, man, model

    def load(self, ctl):
        pass

    def batches(self, split):
        n = self.man["num_valid"] if split == "valid" else self.man["num_samples"]
        for i in range(n):
            yield i, None

    def compute(self, split, i, _bl, path):
        time.sleep(self.a.stub_step_s)
        Path(path).write_bytes(json.dumps({"stub": True, "split": split, "i": i}, sort_keys=True).encode())
        return 100


class RealTargets:
    def __init__(self, a, man, model):
        self.a, self.man, self.model = a, man, model

    def load(self, ctl):
        mx, dwq = import_dwq()
        import numpy as np
        self.mx, self.dwq = mx, dwq
        ctl.peak_fn = lambda: mx.get_peak_memory() / 1e9
        install_watchdog(mx, self.a.cap_gb, self.a.mem_report_s)
        tokenizer = dwq.load_tokenizer(str(self.model))
        self.train, self.valid = load_split(dwq, np, mx, tokenizer, Path(self.a.data) / "hf", self.man)
        self.net, _, _ = dwq.load(str(self.model), return_config=True, lazy=True)

    def batches(self, split):
        data = self.valid if split == "valid" else self.train
        yield from enumerate(self.dwq.iterate_batches(data, FIXED["batch_size"], FIXED["max_seq_length"], seed=FIXED["seed"]))

    def compute(self, split, i, bl, path):
        mx = self.mx
        batch, lengths = bl
        batch = batch[:, :-1]
        logits = self.net(batch)
        logits = mx.stop_gradient(logits, stream=mx.cpu)      # dwq: the last op pre-evaluated on the CPU
        mx.eval(logits)
        idx = mx.argpartition(logits, kth=-TOPK, axis=-1)[..., -TOPK:]
        logits = mx.take_along_axis(logits, idx, axis=-1)
        mx.save_safetensors(str(path), {"logits": logits, "indices": idx})
        return int(lengths[:, 1].sum().item()) - int(lengths.shape[0])


def cmd_targets(a, ctl):
    model, data, out = Path(a.model), Path(a.data), Path(a.out)
    check_model(model, a.stub)
    if a.dry_run and not (data / "manifest.json").exists():
        return plan_targets(a, None, None, None, "the data step has not run")
    man, man_sha = read_data(data, a.stub)
    check_tokenizer(model, man, a.stub)
    src_th, _ = LI.tree_hash(model)
    state = targets_state(out, man, man_sha, model, src_th)
    if a.dry_run:
        return plan_targets(a, man, man_sha, src_th, state)
    if state == "done":
        rec = read_json(out / "targets.done")
        say(f"DWQ TARGETS already complete: n_valid={rec['n_valid']} n_train={rec['n_train']} manifest_sha256={rec['manifest_sha256'][:12]}")
        return EXIT_OK
    out.mkdir(parents=True, exist_ok=True)
    if state == "fresh":
        LI.atomic_json(out / "targets_meta.json", {**targets_meta(man_sha, model, src_th), "created": LI.iso(),
                                                   "script_sha256": script_sha(), "stub": a.stub})
    repair_manifest(out)
    lines = read_manifest_lines(out)
    listed = verify_listed(out, lines)
    gone = clean_unlisted(out, listed)
    nv, nt = man["num_valid"], man["num_samples"]
    say(f"DWQ START cmd=targets stub={int(a.stub)} model={p(model)} tree_hash={src_th[:12]} data_manifest={man_sha[:12]} "
        f"n_valid={nv} n_train={nt} listed={len(listed)} deleted_unlisted={gone} until={a.until or '-'} "
        f"offline={','.join(f'{k}={v}' for k, v in OFFLINE_ENV.items())}")
    if a.stub:
        install_stub_mem(a.mem_report_s)
    else:
        set_offline(out / "hf_cache")
    eng = (StubTargets if a.stub else RealTargets)(a, man, model)
    eng.load(ctl)
    ordinal = 0
    for split, n in (("valid", nv), ("train", nt)):
        ph = f"targets-{split}"
        count = 0
        for i, bl in eng.batches(split):
            count += 1
            ordinal += 1
            if (split, i) in listed:
                continue
            ctl.phase = ph
            try:
                ctl.boundary(f"{ph} {i + 1}/{n}")
            except Stop as e:
                say(f"DWQ {'SIGTERM' if e.code == EXIT_SIGTERM else 'UNTIL'} {e.why}; {len(listed)} target files are complete; "
                    "rerun the same command to resume")
                raise
            ctl.fire(out, ph, i + 1)
            (out / split).mkdir(parents=True, exist_ok=True)
            tmp = out / split / f"tmp_{i:010d}_{os.getpid()}.safetensors"
            t = time.time()
            tok = eng.compute(split, i, bl, tmp)
            fsync_file(tmp)
            final = target_file(out, split, i)
            os.replace(tmp, final)
            s = time.time() - t
            sha = LI.sha_file(final)
            append_line(out, {"split": split, "i": i, "sha256": sha, "tok": tok, "s": round(s, 3)})
            listed.add((split, i))
            say(f"DWQ STEP phase={ph} i={i + 1}/{n} tok={tok} s={s:.2f} peak_gb={ctl.peak_gb():.3f}")
            ctl.after_item(out, ph, i + 1, ordinal)
        if count != n:
            raise Failed(f"dwq's iterate_batches gave {count} {split} batches, the data has {n}")
    lines = read_manifest_lines(out)
    verify_listed(out, lines)
    files = {s: sorted(f.name for f in (out / s).iterdir() if TARGET_RE.match(f.name)) for s in ("valid", "train")}
    if len(files["valid"]) != nv or len(files["train"]) != nt or len(lines) != nv + nt:
        raise Failed(f"the target files ({len(files['valid'])} valid, {len(files['train'])} train, {len(lines)} manifest lines) do not "
                     f"equal the batch counts ({nv}, {nt})")
    rec = {"done": True, "n_train": nt, "n_valid": nv, "manifest_sha256": canon_sha(lines),
           "manifest_rule": "sha256 of the manifest lines {split, i, sha256, tok} sorted by split (valid, train) and index",
           "source": {"dir": p(model), "tree_hash": src_th}, "data": p(data), "data_manifest_sha256": man_sha,
           "seconds": round(sum(float(x.get("s", 0)) for x in lines), 2), "wall_s_last_run": round(time.time() - ctl.t0, 2),
           "peak_gb": round(ctl.peak_gb(), 3), "tokens": {"valid": sum(int(x["tok"]) for x in lines if x["split"] == "valid"),
                                                          "train": sum(int(x["tok"]) for x in lines if x["split"] == "train")},
           "bytes": sum(target_file(out, x["split"], x["i"]).stat().st_size for x in lines), "topk": TOPK,
           "settings": {**FIXED, "mode": MODE}, "script_sha256": script_sha(), "finished": LI.iso(), "stub": a.stub, "line": LINE,
           "command": command_line(a)}
    LI.atomic_json(out / "targets.done", rec)
    say(f"DWQ TARGETS done n_valid={nv} n_train={nt} manifest_sha256={rec['manifest_sha256'][:12]} seconds={rec['seconds']}")
    return EXIT_OK


# ---------------------------------------------------------------- distill: checkpoints
def list_ckpts(ckpt):
    out = []
    if Path(ckpt).is_dir():
        for d in Path(ckpt).iterdir():
            m = STEP_RE.match(d.name)
            if m and d.is_dir():
                out.append((int(m.group(1)), d))
    return sorted(out)


def valid_ckpt(d):
    meta = read_json(Path(d) / "meta.json")
    try:
        for name, sha in meta["files"].items():
            if LI.sha_file(Path(d) / name) != sha:
                return None
        return meta
    except (OSError, KeyError, TypeError, AttributeError):
        return None


def find_resume(ckpt):
    for _, d in reversed(list_ckpts(ckpt)):
        meta = valid_ckpt(d)
        if meta is not None:
            return d, meta
        say(f"DWQ NOTE checkpoint {d.name} is not valid, trying the previous one")
    found = list_ckpts(ckpt)
    if found:
        raise Refusal(f"{p(ckpt)} has {len(found)} step folders and none is valid: refusing to start from step 0; the conductor decides")
    return None, None


def prune(ckpt, current, keep_last):
    """m8_train's rule: an invalid folder above `current` goes; of the older ones the newest keep_last - 1 stay."""
    for s, d in list_ckpts(ckpt):
        if s > current and valid_ckpt(d) is None:
            shutil.rmtree(d, ignore_errors=True)
    older = [(s, d) for s, d in list_ckpts(ckpt) if s < current]
    for _, d in older[:max(len(older) - (keep_last - 1), 0)]:
        shutil.rmtree(d, ignore_errors=True)


def clean_tmp_ckpts(ckpt):
    if Path(ckpt).is_dir():
        for d in Path(ckpt).iterdir():
            if d.name.startswith(".tmp_"):
                shutil.rmtree(d, ignore_errors=True)


def run_keys(a, man_sha, tdone, src_th):
    return {"data_manifest_sha256": man_sha, "targets_manifest_sha256": tdone["manifest_sha256"], "bits": a.bits,
            "script_sha256": script_sha(), "source_tree_hash": src_th, "group_size": FIXED["group_size"],
            "learning_rate": FIXED["learning_rate"], "seed": FIXED["seed"], "max_seq_length": FIXED["max_seq_length"],
            "num_samples": tdone["n_train"]}


def meta_differs(meta, keys):
    return [k for k in META_MATCH if meta.get(k) != keys[k]]


def check_targets(targets, man, man_sha, src_th, stub, hash_files=True):
    t = Path(targets)
    rec = read_json(t / "targets.done")
    if not isinstance(rec, dict) or rec.get("done") is not True:
        raise Refusal(f"--targets {p(t)} has no targets.done: the targets are not complete (a partial set is never used)")
    why = []
    if (rec.get("source") or {}).get("tree_hash") != src_th:
        why.append("the targets' source tree hash is not --model's")
    if rec.get("data_manifest_sha256") != man_sha:
        why.append("the targets were made from another data manifest")
    if bool(rec.get("stub")) != bool(stub):
        why.append("stub and real outputs are not mixed")
    if rec.get("n_train") != man["num_samples"] or rec.get("n_valid") != man["num_valid"]:
        why.append("the targets' counts are not the data's")
    lines = read_manifest_lines(t)
    if canon_sha(lines) != rec.get("manifest_sha256"):
        why.append("the manifest does not hash to targets.done's")
    if why:
        raise Refusal(f"--targets {p(t)}: {'; '.join(why)}; the conductor decides")
    verify_listed(t, lines, hash_files=hash_files)
    files = {s: sorted(f.name for f in (t / s).iterdir() if TARGET_RE.match(f.name)) if (t / s).is_dir() else []
             for s in ("valid", "train")}
    if len(files["valid"]) != rec["n_valid"] or len(files["train"]) != rec["n_train"] or len(lines) != rec["n_valid"] + rec["n_train"]:
        raise Refusal(f"--targets {p(t)}: the files ({len(files['valid'])} valid, {len(files['train'])} train) are not targets.done's "
                      f"counts; the conductor decides")
    return rec


def export_state(export, bits):
    """-> ('done' | 'todo', whether an EXPORT.partial exists). Refuses an EXPORT without its .done, or a .done that does not
    describe it. An EXPORT.partial (an export cut by a kill) is never reused: the run moves it aside (move_partial) before it
    exports again; a done export leaves it as it is."""
    x = Path(export)
    part, done = Path(f"{x}.partial"), Path(f"{x}.done")
    has_part = part.exists()
    if done.exists():
        rec = read_json(done) or {}
        if x.is_dir() and rec.get("done") is True and (rec.get("quantization") or {}).get("bits") == bits \
                and LI.tree_hash(x)[0] == rec.get("tree_hash"):
            return "done", has_part
        raise Refusal(f"{p(done)} exists and does not describe {p(x)} at {bits} bits; the conductor decides")
    if x.exists():
        raise Refusal(f"{p(x)} exists without {p(done)}; the conductor decides")
    return "todo", has_part


def move_partial(export):
    """EXPORT.partial -> EXPORT.partial.<UTC time>: kept, never deleted or reused."""
    part = Path(f"{export}.partial")
    aside = Path(f"{part}.{utc_stamp()}")
    k = 1
    while aside.exists():
        aside, k = Path(f"{part}.{utc_stamp()}.{k}"), k + 1
    os.rename(part, aside)
    say(f"DWQ PARTIAL {p(part)} (an export cut short) is moved aside to {p(aside)}; nothing is deleted; the export is made again")
    return aside


class StubDistill:
    def __init__(self, a, man, targets, model):
        self.a, self.man, self.model_dir = a, man, Path(model)
        self.w, self.opt_step = 0.0, 0

    def load(self, ctl):
        pass

    def train_batches(self):
        for i in range(self.man["num_samples"]):
            yield i, None

    def valid_batches(self):
        for i in range(self.man["num_valid"]):
            yield i, None

    def valid_item(self, i, _bl):
        time.sleep(self.a.stub_step_s)
        return 1.0 / (1.0 + abs(self.w) + 0.01 * i), 100

    def step(self, it, _bl):
        time.sleep(self.a.stub_step_s)
        self.w = self.w * 0.5 + (it + 1)
        self.opt_step += 1
        return 1.0 / (1.0 + self.w), 100

    def save_state(self, d):
        (Path(d) / "params.safetensors").write_bytes(json.dumps({"w": self.w}).encode())
        (Path(d) / "optimizer.safetensors").write_bytes(json.dumps({"step": self.opt_step}).encode())

    def restore(self, d):
        self.w = json.loads((Path(d) / "params.safetensors").read_text())["w"]
        self.opt_step = json.loads((Path(d) / "optimizer.safetensors").read_text())["step"]

    def export(self, dst):
        if not self.a.stub_fake_export:
            self.export_real(dst)
            return
        dst = Path(dst)
        dst.mkdir(parents=True)
        q = {"group_size": FIXED["group_size"], "bits": self.a.bits, "mode": MODE}
        (dst / "config.json").write_text(json.dumps({"model_type": "stub", "quantization": q, "quantization_config": q}))
        (dst / "model.safetensors").write_bytes(json.dumps({"stub": True, "w": self.w}).encode())
        (dst / "model.safetensors.index.json").write_text(json.dumps({"metadata": {}, "weight_map": {"w": "model.safetensors"}}))
        for f in ("tokenizer.json", "tokenizer_config.json"):
            (dst / f).write_text("{}")

    def export_real(self, dst):
        """A real quantized export of --model, made the way dwq.main makes its student and saves it (load lazily, quantize_model
        at --bits / 64 / affine, dwq's save with the tokenizer), without the distillation: the PTQ of --model."""
        os.environ.update(OFFLINE_ENV)
        _mx, dwq = import_dwq()
        say(f"DWQ STUB export: the real quantization of {p(self.model_dir)} at bits={self.a.bits} group_size={FIXED['group_size']} "
            f"mode={MODE} (no distillation)")
        tokenizer = dwq.load_tokenizer(str(self.model_dir))
        model, _, config = dwq.load(str(self.model_dir), return_config=True, lazy=True)
        _, config = dwq.quantize_model(model, config, group_size=FIXED["group_size"], bits=self.a.bits, mode=MODE)
        dwq.save(str(dst), str(self.model_dir), model, tokenizer, config)


class RealDistill:
    """dwq.main's student and dwq_quantize's loop (mlx-lm 0.32.2), copied; the loop is driven step by step from outside."""

    def __init__(self, a, man, targets, model):
        self.a, self.man, self.targets, self.model_dir = a, man, Path(targets), Path(model)

    def load(self, ctl):
        mx, dwq = import_dwq()
        import mlx.nn as nn
        import mlx.optimizers as optimizers
        import numpy as np
        from mlx.utils import tree_flatten, tree_map, tree_map_with_path
        self.mx, self.dwq, self.nn = mx, dwq, nn
        self.tree_flatten, self.tree_map, self.tree_map_with_path = tree_flatten, tree_map, tree_map_with_path
        ctl.peak_fn = lambda: mx.get_peak_memory() / 1e9
        install_watchdog(mx, self.a.cap_gb, self.a.mem_report_s)
        self.tokenizer = dwq.load_tokenizer(str(self.model_dir))
        self.train, self.valid = load_split(dwq, np, mx, self.tokenizer, Path(self.a.data) / "hf", self.man)
        model, _, config = dwq.load(str(self.model_dir), return_config=True, lazy=True)
        q_model = copy.deepcopy(model)
        _, self.config = dwq.quantize_model(q_model, config, group_size=FIXED["group_size"], bits=self.a.bits, mode=MODE)
        del model                                           # dwq.main: the master is not needed once the targets exist
        dwq.maybe_set_recommended_wired_limit()
        self.opt = optimizers.Adam(learning_rate=FIXED["learning_rate"], bias_correction=True)
        self.dtype = getattr(mx, DTYPE)
        group = mx.distributed.init()
        self.world_size = group.size()

        def unfreeze(_, m):
            if hasattr(m, "bits") and hasattr(m, "group_size") and m.mode == "affine" and m.bits < 8:
                m.unfreeze(keys=["scales", "biases"], recurse=False)

        q_model.train()
        q_model.apply_to_modules(unfreeze)
        dwq.print_trainable_parameters(q_model)
        dwq.grad_checkpoint(q_model.layers[0])              # --grad-checkpoint (fixed)
        self.q_model = q_model
        scale = 1 / TEMPERATURE
        kl_div_loss = dwq.kl_div_loss

        def loss_fn(params, x, targets, lengths):
            q_model.update(tree_map(lambda v: v.astype(self.dtype), params))
            logits = q_model(x)
            if isinstance(targets, tuple):
                targets, ids = targets
                logits = mx.take_along_axis(logits, ids, axis=-1)
            losses = kl_div_loss(scale * logits, scale * targets)
            mask = mx.arange(1, 1 + targets.shape[1]) < lengths[:, 1:]
            ntoks = mask.sum()
            loss = (mask * losses).sum() / ntoks
            return loss, ntoks

        def step(inputs, targets, lengths, params):
            (loss, ntoks), grads = mx.value_and_grad(loss_fn)(params, inputs, targets, lengths)
            grads = nn.average_gradients(grads)
            params = self.opt.apply_gradients(grads, params)
            return loss, ntoks, params

        self.loss_fn, self._step = loss_fn, step
        self.params = tree_map(lambda v: v.astype(mx.float32), q_model.trainable_parameters())

    def target_fn(self, idx, split):
        t = self.mx.load(str(self.targets / split / f"{idx:010d}.safetensors"))
        return t["logits"], t["indices"]

    def _batches(self, data):
        return enumerate(self.dwq.iterate_batches(data, FIXED["batch_size"], FIXED["max_seq_length"], seed=FIXED["seed"]))

    def train_batches(self):
        return self._batches(self.train)

    def valid_batches(self):
        return self._batches(self.valid)

    def _all(self, loss, ntoks):
        mx = self.mx
        loss = mx.distributed.all_sum(loss, stream=mx.cpu).item() / self.world_size
        ntoks = mx.distributed.all_sum(ntoks, stream=mx.cpu).item()
        return loss, int(ntoks)

    def valid_item(self, i, bl):
        mx = self.mx
        batch, lengths = bl
        batch = batch[:, :-1]
        targets = self.target_fn(i, "valid")
        mx.eval(targets)
        loss, ntoks = self.loss_fn(self.params, batch, targets, lengths)
        mx.eval(loss, ntoks)
        return self._all(loss, ntoks)

    def step(self, it, bl):
        mx = self.mx
        batch, lengths = bl
        batch = batch[:, :-1]
        targets = self.target_fn(it, "train")
        mx.eval(targets)
        loss, ntoks, self.params = self._step(batch, targets, lengths, self.params)
        mx.eval(loss, self.params, self.opt.state)
        return self._all(loss, ntoks)

    def save_state(self, d):
        mx = self.mx
        mx.save_safetensors(str(Path(d) / "params.safetensors"), dict(self.tree_flatten(self.params)))
        mx.save_safetensors(str(Path(d) / "optimizer.safetensors"), dict(self.tree_flatten(self.opt.state)))

    def _fill(self, template, loaded, what):
        flat = dict(self.tree_flatten(template))
        if set(flat) != set(loaded):
            raise Refusal(f"the checkpoint's {what} keys differ from the student's ({len(set(flat) ^ set(loaded))} differ)")
        for k, v in flat.items():
            if tuple(v.shape) != tuple(loaded[k].shape) or v.dtype != loaded[k].dtype:
                raise Refusal(f"the checkpoint's {what} {k} has shape {tuple(loaded[k].shape)} {loaded[k].dtype}, the student's "
                              f"{tuple(v.shape)} {v.dtype}")
        return self.tree_map_with_path(lambda path, _v: loaded[path], template)

    def restore(self, d):
        mx = self.mx
        self.params = self._fill(self.params, mx.load(str(Path(d) / "params.safetensors")), "params")
        self.opt.init(self.params)
        self.opt.state = self._fill(self.opt.state, mx.load(str(Path(d) / "optimizer.safetensors")), "optimizer state")
        mx.eval(self.params, self.opt.state)

    def export(self, dst):
        self.q_model.update(self.tree_map(lambda v: v.astype(self.dtype), self.params))
        self.dwq.save(str(dst), str(self.model_dir), self.q_model, self.tokenizer, self.config)


def save_ckpt(run, k, eng, base_meta, keep_last):
    ckpt = Path(run) / "ckpt"
    ckpt.mkdir(parents=True, exist_ok=True)
    final = ckpt / f"step_{k}"
    t = time.time()
    if final.exists() and valid_ckpt(final):
        return final, 0.0
    tmp = ckpt / f".tmp_step_{k}_{os.getpid()}"
    if tmp.exists():
        shutil.rmtree(tmp)
    tmp.mkdir()
    eng.save_state(tmp)
    files = {n: LI.sha_file(tmp / n) for n in CKPT_FILES}
    for n in files:
        fsync_file(tmp / n)
    with open(tmp / "meta.json", "w", encoding="utf-8") as f:
        json.dump({**base_meta, "step": k, "files": files, "saved": LI.iso()}, f, indent=1, sort_keys=True)
        f.flush()
        os.fsync(f.fileno())
    if final.exists():
        shutil.rmtree(final)
    os.replace(tmp, final)
    prune(ckpt, k, keep_last)
    return final, time.time() - t


def read_export_config(dst):
    cfg = read_json(Path(dst) / "config.json") or {}
    q = cfg.get("quantization") or {}
    return {k: q.get(k) for k in ("bits", "group_size", "mode")}


def cmd_distill(a, ctl):
    model, data, targets, run, export = Path(a.model), Path(a.data), Path(a.targets), Path(a.run), Path(a.export)
    check_model(model, a.stub and a.stub_fake_export)       # the stub's real export loads --model: the same files are needed
    if a.dry_run and not (data / "manifest.json").exists():
        return plan_distill(a, None, None, None, None, None, "the data step has not run")
    man, man_sha = read_data(data, a.stub)
    check_tokenizer(model, man, a.stub)
    src_th, _ = LI.tree_hash(model)
    if a.dry_run and not (targets / "targets.done").exists():
        return plan_distill(a, man, man_sha, src_th, None, None, "the targets step has not finished")
    tdone = check_targets(targets, man, man_sha, src_th, a.stub, hash_files=not a.dry_run)
    xstate, has_part = export_state(export, a.bits)
    keys = run_keys(a, man_sha, tdone, src_th)
    ckpt = run / "ckpt"
    cdir, cmeta = find_resume(ckpt)
    if cmeta is not None:
        bad = meta_differs(cmeta, keys)
        if bad:
            raise Refusal(f"{p(cdir)}: the checkpoint's meta differs from this run ({', '.join(bad)}); the conductor decides")
    if a.dry_run:
        return plan_distill(a, man, man_sha, src_th, tdone, cmeta,
                            xstate + (" (an EXPORT.partial is there: moved aside to .partial.<UTC> first)" if has_part else ""))
    if xstate == "done":
        rec = read_json(Path(f"{export}.done"))
        say(f"DWQ EXPORT already done: {p(export)} bits={a.bits} tree_hash={rec['tree_hash'][:12]}")
        return EXIT_OK
    if has_part:
        move_partial(export)
    clean_tmp_ckpts(ckpt)
    run.mkdir(parents=True, exist_ok=True)
    if a.stub:
        install_stub_mem(a.mem_report_s)
    else:
        set_offline(run / "hf_cache")
    n = man["num_samples"]
    say(f"DWQ START cmd=distill stub={int(a.stub)} bits={a.bits} model={p(model)} tree_hash={src_th[:12]} data_manifest={man_sha[:12]} "
        f"targets_manifest={tdone['manifest_sha256'][:12]} steps={n} save_every={a.save_every} keep_last={a.keep_last} "
        f"resume={cmeta['step'] if cmeta else 0} until={a.until or '-'} "
        f"offline={','.join(f'{k}={v}' for k, v in OFFLINE_ENV.items())}")
    eng = (StubDistill if a.stub else RealDistill)(a, man, targets, model)
    eng.load(ctl)
    st = {"k0": 0, "last": 0, "saved": None, "loss_sum": 0.0, "tok_sum": 0, "train_s": 0.0, "resumed_from": [], "vinit": None,
          "vinit_tok": None, "peak": 0.0}
    if cmeta is not None:
        eng.restore(cdir)
        k0 = int(cmeta["step"])
        st.update(k0=k0, last=k0, saved=k0, loss_sum=float(cmeta["loss_sum"]), tok_sum=int(cmeta["tok_sum"]),
                  train_s=float(cmeta.get("train_s", 0.0)), resumed_from=list(cmeta.get("resumed_from", [])) + [k0],
                  vinit=cmeta["valid_loss_initial"], vinit_tok=cmeta.get("valid_tokens"), peak=float(cmeta.get("peak_gb", 0.0)))
        say(f"DWQ RESUME from={k0}")
    else:
        vi = read_json(run / "valid_initial.json")
        if isinstance(vi, dict) and not meta_differs(vi, keys):
            st.update(vinit=vi["valid_loss_initial"], vinit_tok=vi["valid_tokens"])
            say(f"DWQ VALID when=initial loss={st['vinit']:.6f} tok={st['vinit_tok']} (kept from {p(run / 'valid_initial.json')})")

    def base_meta():
        return {**keys, "loss_sum": st["loss_sum"], "tok_sum": st["tok_sum"], "train_s": round(st["train_s"], 3),
                "valid_loss_initial": st["vinit"], "valid_tokens": st["vinit_tok"], "resumed_from": st["resumed_from"],
                "peak_gb": round(max(st["peak"], ctl.peak_gb()), 3), "stub": a.stub, "save_every": a.save_every}

    def save(k):
        _, s = save_ckpt(run, k, eng, base_meta(), a.keep_last)
        st["saved"] = k
        say(f"DWQ SAVE step={k} s={s:.2f}")

    def validate(when):
        ph = f"valid-{when}"
        ctl.phase = ph
        ctl.boundary(ph)
        nv = man["num_valid"]
        v_loss, v_tok = 0.0, 0
        for i, bl in eng.valid_batches():
            ctl.sigterm_only(f"{ph} {i + 1}/{nv}")
            ctl.fire(run, ph, i + 1)
            t = time.time()
            loss, ntoks = eng.valid_item(i, bl)
            v_tok += ntoks
            v_loss += loss * ntoks
            say(f"DWQ STEP phase={ph} i={i + 1}/{nv} tok={ntoks} s={time.time() - t:.2f} loss={loss:.6f} peak_gb={ctl.peak_gb():.3f}")
        loss = v_loss / v_tok
        say(f"DWQ VALID when={when} loss={loss:.6f} tok={v_tok}")
        return loss, v_tok

    try:
        if st["vinit"] is None:
            st["vinit"], st["vinit_tok"] = validate("initial")
            LI.atomic_json(run / "valid_initial.json", {**keys, "valid_loss_initial": st["vinit"], "valid_tokens": st["vinit_tok"],
                                                       "written": LI.iso()})
        count = 0
        for it, bl in eng.train_batches():
            count += 1
            k = it + 1
            if k <= st["k0"]:
                continue
            ctl.phase = "distill"
            ctl.boundary(f"distill {k}/{n}")
            ctl.fire(run, "distill", k)
            t = time.time()
            loss, ntoks = eng.step(it, bl)
            s = time.time() - t
            st.update(last=k, loss_sum=st["loss_sum"] + loss * ntoks, tok_sum=st["tok_sum"] + ntoks, train_s=st["train_s"] + s)
            say(f"DWQ STEP phase=distill i={k}/{n} tok={ntoks} s={s:.2f} loss={loss:.6f} peak_gb={ctl.peak_gb():.3f}")
            if k % a.save_every == 0:
                save(k)
            ctl.after_item(run, "distill", k, k)
        if count != n:
            raise Failed(f"dwq's iterate_batches gave {count} train batches, the data has {n}")
        if st["saved"] != st["last"]:
            save(st["last"])
        vfin, vfin_tok = validate("final")
        ctl.phase = "export"
        ctl.boundary("export")
        ctl.fire(run, "export", 1)
    except Stop as e:
        if e.code in (EXIT_SIGTERM, EXIT_UNTIL):     # a stub failure or watchdog saves nothing, as the real ones cannot
            if st["last"] > 0 and st["saved"] != st["last"]:
                save(st["last"])
            say(f"DWQ {'SIGTERM' if e.code == EXIT_SIGTERM else 'UNTIL'} {e.why}; last whole step {st['last']} is saved; "
                "rerun the same command to resume")
        raise
    part = Path(f"{export}.partial")
    t = time.time()
    eng.export(part)
    q = read_export_config(part)
    if q != {"bits": a.bits, "group_size": FIXED["group_size"], "mode": MODE}:
        raise Failed(f"{p(part)}/config.json reads {q}, not bits {a.bits} / {FIXED['group_size']} / {MODE}; {p(part)} is left (a rerun "
                     "moves it aside to .partial.<UTC>)")
    os.replace(part, export)
    xth, nf = LI.tree_hash(export)
    rec = {"done": True, "export": p(export), "bytes": sum(f.stat().st_size for f in export.rglob("*") if f.is_file()), "files": nf,
           "tree_hash": xth, "weights_sha256": LI.weights_sha(export), "quantization": q,
           "source": {"dir": p(model), "tree_hash": src_th}, "command": command_line(a), "finished": LI.iso(), "line": LINE,
           "script_sha256": script_sha(), "bits": a.bits,
           "data": {"dir": p(data), "manifest_sha256": man_sha, "train_jsonl_sha256": man["train_jsonl_sha256"],
                    "num_samples": man["num_samples"], "num_valid": man["num_valid"], "train_tokens": man["train_tokens"],
                    "valid_tokens": man["valid_tokens"]},
           "targets": p(targets), "targets_manifest_sha256": tdone["manifest_sha256"], "run": p(run), "steps": st["last"],
           "valid_loss_initial": st["vinit"], "valid_loss_final": vfin, "valid_worse": bool(st["vinit"] < vfin),
           "valid_tokens": vfin_tok, "train_loss_mean": (st["loss_sum"] / st["tok_sum"]) if st["tok_sum"] else None,
           "train_tokens": st["tok_sum"], "train_s": round(st["train_s"], 2), "export_s": round(time.time() - t, 2),
           "resumed_from": st["resumed_from"], "peak_gb": round(max(st["peak"], ctl.peak_gb()), 3),
           "wall_s": round(time.time() - ctl.t0, 2), "wall_note": "wall_s is the last run's (a resumed run's own wall time)",
           "settings": {**FIXED, "mode": MODE, "adam_bias_correction": True, "grad_checkpoint": True, "temperature": TEMPERATURE,
                        "dtype": DTYPE, "save_every": a.save_every, "keep_last": a.keep_last},
           "versions": {} if a.stub else LI.venv_versions(sys.prefix), "stub": a.stub,
           "stub_export": (None if not a.stub else "fake (tests only)" if a.stub_fake_export else
                           f"the PTQ of --model at bits {a.bits} / {FIXED['group_size']} / {MODE} (dwq's load, quantize_model and save; "
                           "no distillation)")}
    LI.atomic_json(Path(f"{export}.done"), rec)
    if rec["valid_worse"]:
        say(f"DWQ WARNING the final validation loss {vfin:.6f} is worse than the initial {st['vinit']:.6f} (dwq's warning; reported, "
            "no bar)")
    say(f"DWQ EXPORT done {p(export)} bits={a.bits} tree_hash={xth[:12]} files={nf} bytes={rec['bytes']} "
        f"valid_initial={st['vinit']:.6f} valid_final={vfin:.6f} steps={st['last']}")
    return EXIT_OK


# ---------------------------------------------------------------- the plan (--dry-run): no mlx, nothing written
def command_line(a):
    return " ".join(["work/m8/venv/bin/python", "scripts/m8_dwq.py"] + [LI.tilde(x) for x in a.argv])


def secs(tokens, rate):
    return tokens / rate


def plan_common(a, kind, planned, basis):
    lo, hi = planned
    say(f"DWQ PLAN settings batch_size={FIXED['batch_size']} group_size={FIXED['group_size']} learning_rate={FIXED['learning_rate']:g} "
        f"adam_bias_correction=true seed={FIXED['seed']} max_seq_length={FIXED['max_seq_length']} grad_checkpoint=true mode={MODE} "
        f"temperature={TEMPERATURE:g} dtype={DTYPE} topk={TOPK}")
    say(f"DWQ PLAN planned_s={int((lo + hi) / 2)} (low {int(lo)}, high {int(hi)}) basis={basis}")
    say(f"DWQ PLAN command={command_line(a).replace(' --dry-run', '')}")
    say(f"DWQ PLAN dry run: nothing written, no model loaded (cmd={kind})")
    return EXIT_OK


def plan_tokens(man):
    if man is None:
        return DEFAULT_TOK["train"], DEFAULT_TOK["valid"], "defaults (train 300000, valid 155273 dwq-counted tokens; B236's rates)"
    return man["train_tokens"], man["valid_tokens"], f"the data manifest (train {man['train_tokens']}, valid {man['valid_tokens']} tokens; B236's rates)"


def plan_targets(a, man, man_sha, src_th, state):
    th, nth = LI.tree_hash(a.model) if Path(a.model).is_dir() else ("-", 0)
    say(f"DWQ PLAN cmd=targets model={p(a.model)} tree_hash={th[:12]} files={nth}")
    say(f"DWQ PLAN input data={p(a.data)} manifest={'sha256 ' + man_sha[:12] if man_sha else 'missing'}"
        + (f" num_samples={man['num_samples']} num_valid={man['num_valid']}" if man else ""))
    say(f"DWQ PLAN output {p(a.out)} state={state} cap_gb={a.cap_gb:g} until={a.until or '-'}")
    tr, va, basis = plan_tokens(man)
    lo = secs(tr + va, RATES["targets"][1]) + FIXED_S["load"][0]
    hi = secs(tr + va, RATES["targets"][0]) + FIXED_S["load"][1]
    return plan_common(a, "targets", (lo, hi), basis)


def plan_distill(a, man, man_sha, src_th, tdone, cmeta, state):
    th, nth = LI.tree_hash(a.model) if Path(a.model).is_dir() else ("-", 0)
    say(f"DWQ PLAN cmd=distill bits={a.bits} model={p(a.model)} tree_hash={th[:12]} files={nth}")
    say(f"DWQ PLAN input data={p(a.data)} manifest={'sha256 ' + man_sha[:12] if man_sha else 'missing'}"
        + (f" num_samples={man['num_samples']} num_valid={man['num_valid']}" if man else ""))
    say(f"DWQ PLAN input targets={p(a.targets)} targets.done={'manifest ' + tdone['manifest_sha256'][:12] if tdone else 'missing'}")
    say(f"DWQ PLAN output run={p(a.run)} export={p(a.export)} export_state={state} "
        f"resume={'step ' + str(cmeta['step']) if cmeta else 'none'} save_every={a.save_every} keep_last={a.keep_last} "
        f"cap_gb={a.cap_gb:g} until={a.until or '-'}")
    tr, va, basis = plan_tokens(man)
    n = man["num_samples"] if man else 62
    done = cmeta["step"] if cmeta else 0
    left = (n - done) / n if n else 1.0
    nsave = (n - done) // a.save_every + 1
    lo = (secs(tr, RATES["train"][1]) * left + secs(va, RATES["valid"][1]) * (1 if cmeta else 2) + FIXED_S["load"][0]
          + FIXED_S["export"][0] + nsave * FIXED_S["ckpt"][0])
    hi = (secs(tr, RATES["train"][0]) * left + secs(va, RATES["valid"][0]) * (1 if cmeta else 2) + FIXED_S["load"][1]
          + FIXED_S["export"][1] + nsave * FIXED_S["ckpt"][1])
    return plan_common(a, "distill", (lo, hi), basis)


# ---------------------------------------------------------------- main
def main(argv=None):
    argv = list(sys.argv[1:] if argv is None else argv)
    t0 = time.time()
    a = None
    ctl = None
    try:
        for bad in REFUSED_FLAGS:
            if any(x == bad or x.startswith(bad + "=") for x in argv):
                raise Refusal(f"{bad} is not part of this runner (refused)")
        a = build_parser().parse_args(argv)
        a.argv = argv
        check_args(a)
        ctl = Ctl(a)
        if not a.dry_run:
            ctl.install_sigterm()
        rc = {"data": cmd_data, "targets": cmd_targets, "distill": cmd_distill}[a.cmd](a, ctl)
    except Refusal as e:
        say(f"DWQ REFUSED: {e}")
        rc = EXIT_REFUSED
    except Stop as e:
        rc = e.code
    except Failed as e:
        say(f"DWQ ERROR {e}")
        rc = EXIT_FAILED
    except DownloadRefused as e:
        say(f"DWQ REFUSED: {e}")
        rc = EXIT_REFUSED
    except SystemExit:
        raise
    except BaseException as e:  # noqa: BLE001 (the error is the answer; the traceback goes to the log)
        import traceback
        traceback.print_exc()
        sys.stderr.flush()
        say(f"DWQ ERROR {type(e).__name__}: {' '.join(str(e).split())[:300]} (phase {ctl.phase if ctl else 'start'})")
        rc = EXIT_FAILED
    if a is None or not a.dry_run:
        say(f"DWQ END rc={rc} cmd={getattr(a, 'cmd', '-')} phase={ctl.phase if ctl else 'start'} wall_s={time.time() - t0:.2f} "
            f"peak_gb={ctl.peak_gb() if ctl else 0.0:.3f}")
    return rc


if __name__ == "__main__":
    try:    # mlx_lm's own print lines reach the guard's log as they are printed, not when the block buffer fills
        sys.stdout.reconfigure(line_buffering=True)
    except (AttributeError, ValueError):
        pass
    sys.exit(main())
