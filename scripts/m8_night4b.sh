#!/bin/bash
# M8 (KAF-5) B218: night 4's follow-on chain (W105: the Studio is used until 07:00; W106: night 4 starts as soon as the gates allow).
# After night 4's SFT continuation (scripts/m8_night4.sh lora, step 13 to 27) it runs the next steps of the signed freeze that need no
# new decision, in this order, each resumable and each with its own done file:
#   F2  line F part 2: the SFT final's 40 dev answers. scripts/m8_gen.py answer exactly as B211's lora run (its guard line too:
#       --stall-min 20 --max-restarts 1), with the step-27 adapter work/m8/sft/runs/lora/adapter instead of adapter_step_13. Batch 8,
#       greedy, RE's max_tokens. Output work/m8/dev_answers/sft_final.jsonl and its .done (m8_gen's own).
#   G1  line G: the fuse. The base BF16 snapshot (work/m8/setup/base_download.done) plus LoRA's final adapter, by P-36's tool,
#       `python -m mlx_lm fuse` of work/m8/venv (mlx-lm 0.32.2) without --dequantize; the adapters are in mlx_lm's layout
#       (scripts/m8_train.py, OUTPUT). The fork work/m8/mlx-lm-lora has no fuse command of its own. Into
#       work/m8/fused/sft_lora.partial, renamed to work/m8/fused/sft_lora on success; record work/m8/fused/sft_lora.done (night 2's
#       tree hash, each weight file's sha256, the adapter's and train.done's sha256). Disk: free >= 2 x the base's weight bytes.
#   G2  P-12's merge parity (freeze 1.1 (b)): scripts/m8_parity.py: the 16 prompts of work/m8/probe2/data/gen16.jsonl (pinned; the
#       rule is in m8_parity.py), greedy, batch 1, RE's max_tokens, once on the fused checkpoint and once on base + adapter (token ids
#       kept), then `compare`: >= 15 of 16 identical and no first divergence before token index 50. Result
#       work/m8/parity/p12_result.json; p12.done on a pass. A FAILED PARITY STOPS THE CHAIN (exit 3, work/m8/parity/p12.failed); G3
#       and any export wait for the conductor.
#       B225, the ruled path past a failed P-12: with --p12-ruling FILE --p12-ruling-sha256 SHA, when p12.failed exists at G2's start,
#       FILE's sha256 equals SHA and one of FILE's lines (stripped) is exactly `P-12 RULING: proceed for G3 and DPO; exports wait`,
#       G2 counts as "failed, overridden by ruling" (it is not rerun) and the chain goes on to G3 on the fused checkpoint; the ruling
#       (path, sha256) goes into the chain log, HEARTBEAT and the step records, and the marker and G3's record say "P-12 failed; G3 ran
#       under ruling <sha256>". The ruling never writes p12.done and never removes p12.failed. Without both options, with another
#       sha256 or without that line: exactly as before (exit 3 at G2). A parity that fails in the same run still stops (exit 3): a
#       ruling covers only a failure the conductor has seen. Only one of the two options: refused (exit 6).
#   G3  the on-policy samples (freeze 6.5, B92's frozen procedure; G-1): from the fused checkpoint, 2 samples per prompt, for every
#       content pair prompt whose chosen answer is kept: the ids of work/m8/d1/night2_pair/keep.jsonl less the 9 valid abstention
#       prompts (rows_withheld_final.ids.jsonl, seed_in_pack true) = 97 + O11's 2 = 99 (P-89); messages from
#       work/m8/night2/rows_pair_final.jsonl (checked against the keep rows' system and user sha256). Every input is pinned.
#       One m8_gen run on work/m8/onpolicy/candidates.jsonl (ids <id>.s1 and <id>.s2), batch 16 (P-84: G's samples stay at b16),
#       --temp ONPOLICY_TEMP (default 0.8, below), --seed 92, RE's max_tokens. Output work/m8/onpolicy/sft_samples.jsonl (+ .done) and
#       work/m8/onpolicy/g3.done with the candidate list's sha256. Which prompts use an on-policy rejected answer is fixed later by
#       P-89's assembly (the conductor's ruling): the extra samples are unused, not selected among.
#   SFT exports (8, 4, 2 bit): not here. The freeze places line I (fuses and exports) after line H (DPO), and the BF16 master and its
#       builds come from the final checkpoint (KAF-5's order); nothing places an SFT export before DPO. Any export stays blocked by a
#       failed P-12 (freeze 1.1 (b)): a P-12 ruling covers G3 and DPO only, and no export step exists in this chain for it to open.
# No answer or sample text is read or printed by this chain: it reads the .done totals, ids and token ids only.
#
#   scripts/m8_night4b.sh --night-start HH:MM [--start-at HH:MM] [--wait-pid PID] [--onpolicy-temp T]
#                         [--p12-ruling FILE --p12-ruling-sha256 SHA] [--dry-run | --check-start]
#
# Start (step 1 of B218): with --wait-pid, wait for that pid (night 4's launcher or chain) to end. Then work/m8/sft/night4_lora.done
# and work/m8/sft/runs/lora/train.done (steps 27) with adapter/{adapters.safetensors,adapter_config.json} must exist and agree;
# otherwise "not started: night 4 did not finish", exit 4, nothing else (night 4 is never retried or resumed here).
# Gates before every guarded run (W106: --night-start is the time the follow-on started, 22:00 before 07:56; fixed for the night):
#   cutoff    night 2's cutoff-check with --night-start (closed from 07:55 to the night's start; exit 5)
#   07:00     W105: from 07:00 to the night's start a run starts only if its own estimate ends by 10:00 (exit 5 otherwise)
#   others    no other guarded job, trainer, teacher or generation job (waits 60 min, then exit 2)
#   server    night 3's train-gate, unchanged (W2: no active or waiting request, waits 10 min; room >= 150 GiB, ruled in freeze 7.1;
#             swap < 1 GB). This chain loads and unloads nothing on the server and sends it no request.
#   lock      work/m8/night4b.lock, taken at the start (a live holder: exit 2)
# During a run, W105's 07:00 rule replaces the 07:55 cutoff: at 07:00 the run continues if its own estimate (the later of its start
# plus its planned duration and the projection from the items done) ends by 10:00, else SIGTERM goes to its GUARD at 07:00 (never the
# job, never SIGKILL); a run that continues, or one that started after 07:00 under the rule, gets SIGTERM at 10:00 if it still runs.
# Exit codes: 0 done (work/m8/night4b.done)   1 a run failed (twice where it resumes)   2 refused at a gate (another job, the server,
#   the memory, the lock): nothing new started; work/m8/night4/followon.sh retries in 10 minutes   3 parity failed, or a check after a
#   run failed   4 not started: night 4 did not finish   5 the cutoff or the 07:00 rule (a rerun resumes)   6 refused: arguments or
#   inputs (pins, disk, a partial fuse folder; not retried)   143 signalled
# Records: one runs/m8/STUDIO_HOURS.md row per guarded run (night 2's `ledger`; "night 4b <step> ..., line F|G (B218)"); HEARTBEAT
# lines at the start, at each step and at every stop; runs/v3/status.json as night 4 writes it; work/m8/night4b_steps.jsonl (one line
# per step end, read by the end notice); the marker work/m8/night4b.done.
# --dry-run prints every gate, estimate and path, and the command of each step that would run now (a step whose done file exists, or
# G2 with p12.failed, prints its state instead), then the next step with its exact command; it checks the inputs and the P-12 ruling
# in memory (writes nothing). --check-start runs the start
# check only. Rehearsal (tests): --rehearse --work DIR --stub-bin FILE, every path under DIR (see `paths` below), stub server status,
# memory and room in DIR/stub_*.json; plants: --plant-other-job, --plant-clock ISO (the clock at the start), --clock-speed X (the
# clock runs X times faster inside a run's watch), --plant-est-s S (every run's planned duration).
set -u
cd "$(dirname "$0")/.." || exit 6
USAGE="usage: scripts/m8_night4b.sh --night-start HH:MM [--start-at HH:MM] [--wait-pid PID] [--onpolicy-temp T] [--p12-ruling FILE --p12-ruling-sha256 SHA] [--dry-run | --check-start] [--rehearse --work DIR --stub-bin FILE [plants]] (see the header)"
refuse() { echo "REFUSED: $1; nothing started" >&2; exit 6; }
DRYRUN=no; CHECKONLY=no; REH=no; W=; STUBB=; STARTAT=; NIGHTSTART=; WAITPID=; TEMP=0.8; P_OTHER=no; P_CLOCK=; P_SPEED=1; P_EST=
RUL=; RSHA=
val() { [ -n "${2:-}" ] || refuse "$1 needs a value"; }
while [ $# -gt 0 ]; do case $1 in
  --dry-run) DRYRUN=yes;; --check-start) CHECKONLY=yes;; --rehearse) REH=yes;;
  --work) val "$1" "${2:-}"; W=$2; shift;; --stub-bin) val "$1" "${2:-}"; STUBB=$2; shift;;
  --start-at) val "$1" "${2:-}"; STARTAT=$2; shift;; --night-start) val "$1" "${2:-}"; NIGHTSTART=$2; shift;;
  --wait-pid) val "$1" "${2:-}"; WAITPID=$2; shift;; --onpolicy-temp) val "$1" "${2:-}"; TEMP=$2; shift;;
  --p12-ruling) val "$1" "${2:-}"; RUL=$2; shift;; --p12-ruling-sha256) val "$1" "${2:-}"; RSHA=$2; shift;;
  --plant-other-job) P_OTHER=yes;; --plant-clock) val "$1" "${2:-}"; P_CLOCK=$2; shift;;
  --clock-speed) val "$1" "${2:-}"; P_SPEED=$2; shift;; --plant-est-s) val "$1" "${2:-}"; P_EST=$2; shift;;
  *) echo "$USAGE" >&2; refuse "unknown argument '$1'";;
esac; shift; done
hhmm() { case "$1" in [01][0-9]:[0-5][0-9]|2[0-3]:[0-5][0-9]) return 0;; *) return 1;; esac; }
if [ -z "$NIGHTSTART" ]; then
  [ $DRYRUN = yes ] || [ $CHECKONLY = yes ] || { echo "$USAGE" >&2; refuse "--night-start is required (W106: the time the follow-on starts, 22:00 before 07:56)"; }
  NIGHTSTART=$(date +%H:%M); [ "$(date +%H%M)" -gt 0755 ] || NIGHTSTART=22:00
fi
hhmm "$NIGHTSTART" || refuse "--night-start is HH:MM"
[[ "${NIGHTSTART/:/}" > 0755 ]] || refuse "--night-start must be later than 07:55"
[ -z "$STARTAT" ] || hhmm "$STARTAT" || refuse "--start-at is HH:MM"
case "$WAITPID" in ''|*[!0-9]*) [ -z "$WAITPID" ] || refuse "--wait-pid is a pid";; esac
case "$TEMP" in [0-9]*) ;; *) refuse "--onpolicy-temp is a number";; esac
[ $DRYRUN = no ] || [ $CHECKONLY = no ] || refuse "--dry-run and --check-start do not go together"
case "$W$STUBB$RUL$RSHA" in *[[:space:]]*) refuse "paths take no white space";; esac
[ "${RUL:+x}" = "${RSHA:+x}" ] || refuse "--p12-ruling and --p12-ruling-sha256 go together"
if [ $REH = no ]; then
  [ -z "$W$STUBB$P_CLOCK$P_EST" ] && [ $P_OTHER = no ] && [ "$P_SPEED" = 1 ] || refuse "--work, --stub-bin, --clock-speed and --plant-* are for rehearsals only (--rehearse)"
else
  [ -n "$W" ] && [ -n "$STUBB" ] || refuse "a rehearsal needs --work DIR and --stub-bin FILE"
  [ -d "$W" ] || refuse "the rehearsal folder $W does not exist"
  case "$(cd "$W" && pwd -P)/" in "$(pwd -P)/"*) refuse "a rehearsal's --work folder is outside the repository";; esac
  [ -f "$STUBB" ] || refuse "the stub $STUBB does not exist"
fi
export PYTHONUNBUFFERED=1
N=m8_night4b; LIB3=scripts/m8_night3_lib.py; LIB2=scripts/m8_night2_lib.py; PY=.venv/bin/python
SEED=92; OBATCH=16; FBATCH=8
if [ $REH = no ]; then
  SFT=work/m8/sft; BASEDONE=work/m8/setup/base_download.done; DEV=work/m8/dev_answers/dev_rows.jsonl; F2OUT=work/m8/dev_answers/sft_final.jsonl
  FROOT=work/m8/fused; PDIR=work/m8/parity; P12IN=work/m8/probe2/data/gen16.jsonl; ODIR=work/m8/onpolicy
  KEEP=work/m8/d1/night2_pair/keep.jsonl; PROWS=work/m8/night2/rows_pair_final.jsonl; WHIDS=work/m8/night2/rows_withheld_final.ids.jsonl
  MARK=work/m8/night4b.done; LOCKF=work/m8/night4b.lock; STEPSF=work/m8/night4b_steps.jsonl
  HB=runs/v3/HEARTBEAT.md; STATUSF=runs/v3/status.json; LEDGER=runs/m8/STUDIO_HOURS.md; LOGS=runs/m8/logs
  GPY=work/m8/venv/bin/python; GEN="scripts/m8_gen.py answer"; PGEN="scripts/m8_parity.py gen"; FUSE="-m mlx_lm fuse"
  PIN=; OTHERWAIT=60; POLL=10; WAITPOLL=30; CLK=; WCLK=
else
  SFT=$W/sft; BASEDONE=$W/base_download.done; DEV=$W/dev_rows.jsonl; F2OUT=$W/dev_answers/sft_final.jsonl
  FROOT=$W/fused; PDIR=$W/parity; P12IN=$W/gen16.jsonl; ODIR=$W/onpolicy
  KEEP=$W/pair/keep.jsonl; PROWS=$W/pair/rows_pair_final.jsonl; WHIDS=$W/pair/rows_withheld_final.ids.jsonl
  MARK=$W/night4b.done; LOCKF=$W/night4b.lock; STEPSF=$W/night4b_steps.jsonl
  HB=$W/HEARTBEAT.md; STATUSF=$W/status.json; LEDGER=$W/STUDIO_HOURS.md; LOGS=$W/logs
  GPY=$PY; GEN="$STUBB answer"; PGEN="$STUBB parity-gen"; FUSE="$STUBB fuse"
  PIN=--no-pin; OTHERWAIT=0; POLL=0.2; WAITPOLL=0.2
  STUB=$W/stub_status.json; MEMF=$W/stub_mem.json; ROOMF=$W/stub_room.json
  CLOCK=${P_CLOCK:-2026-12-02T21:30:00+01:00}; CLK="--fake-now $CLOCK"; WCLK="--fake-now $CLOCK --clock-speed $P_SPEED"
fi
RUN=$SFT/runs/lora; ADAPTER=$RUN/adapter; N4MARK=$SFT/night4_lora.done
FUSED=$FROOT/sft_lora; FPART=$FROOT/sft_lora.partial; FDONE=$FROOT/sft_lora.done
PF=$PDIR/p12_fused.jsonl; PA=$PDIR/p12_adapter.jsonl; PRES=$PDIR/p12_result.json; PDONE=$PDIR/p12.done; PFAIL=$PDIR/p12.failed
OIN=$ODIR/candidates.jsonl; OREC=$ODIR/candidates_record.json; OOUT=$ODIR/sft_samples.jsonl; ODONE=$ODIR/g3.done
CLOG=$LOGS/$N.log

# ------------------------------------------------------------------------ the helpers (Python, run as `$PY - SUBCOMMAND ...`)
IFS= read -r -d '' N4BPY <<'PYEOF'
"""M8 B218: the helpers of scripts/m8_night4b.sh, kept inside it and run as `.venv/bin/python - SUBCOMMAND ...` from the repository
root with this text on stdin. CPU only; no model, no server request (the server gate is night 3's `train-gate`, which the chain calls).
scripts/m8_night3_lib.py, m8_night2_lib.py and m8_teacher.py are imported unchanged. No answer or sample text is printed: the keep file
is read for ids and message hashes, the outputs through their .done totals.

  start-check  --sft D --arm lora                 night 4's outputs (exit 4 = not started)
  base         --base-done F [--field path|bytes|revision]
  clock-gate   --night-start HH:MM --est-s S       W105's 07:00 rule before a run (exit 5 = closed)
  others       [--wait-min N]                       no other guarded job, trainer, teacher or generation job (exit 2)
  lock         acquire|release --file F --pid P
  watch        --step S --log F --chain-log F --night-start HH:MM --est-s S --total N ... -- GUARD CMD
  gen-check    --out F --input F --expect N --adapter A|none --temp T --batch B [--seed S]   an m8_gen .done (exit 3 = wrong)
  g1-prep      --fused D --partial D --base-done F  the disk and the folders before the fuse (exit 6)
  g1-finish    --fused D --partial D --record F --adapter D --train-done F --base-done F   the rename and the record (exit 3)
  g3-build     --keep F --rows F --withheld F --out F --record F --temp T --seed S [--no-pin]   the candidates, written once (exit 6)
  pins         --dev F [--no-pin]                   the dev rows' sha256 (exit 6)
  step-record  --file F --step S --state S --start ISO --end ISO --rc N [--counts JSON] [--note T]
  status       --file F --state S --needs-human yes|no --note T
  marker       --file F --steps F --rehearsal yes|no [--p12-ruling F --p12-ruling-sha256 S]
  est          --step F2|G1|G2F|G2A|G3 --remaining N   the planned seconds (the measured rates; inferred)
  p12-ruling   --file F --sha256 S [--failed F] [--json]   B225: the conductor's ruling past a failed P-12 (exit 3 = not accepted)
"""
import argparse
import datetime as dt
import hashlib
import json
import os
import re
import signal
import subprocess
import sys
import time
from pathlib import Path

sys.path.insert(0, os.path.join(os.getcwd(), "scripts"))
import m8_night3_lib as N3      # noqa: E402  night 3's helpers, unchanged
import m8_night2_lib as N2      # noqa: E402
import m8_teacher as MT         # noqa: E402  Cutoff and parse_hhmm only

ROOT = Path(os.getcwd())
NAME = "m8_night4b"
STEPS27 = 27
EXIT_FAILED, EXIT_REFUSED, EXIT_SANITY, EXIT_NOT_STARTED, EXIT_CUTOFF, EXIT_INPUTS = 1, 2, 3, 4, 5, 6
# The rates (inferred estimates from measured rates): B211's 40.7 s per LoRA answer at batch 8; BF16 at batch 1 74.3 s per answer
# (B107, 709-token cap), with the adapter 40.7 / 28.7 slower (B211's lora against base_bf16 at batch 8); G-1's 23.4 s per BF16 sample
# at batch 16 (freeze 7, measured at a 709-token cap: a floor); the fuse 540 s (fit plan line G 0.5-0.55 h less 60 x 23.4 s); a load
# 60 s per run.
RATE = {"F2": 40.7, "G2F": 74.3, "G2A": 74.3 * 40.7 / 28.7, "G3": 23.4}
FUSE_S, LOAD_S = 540.0, 60.0
DEV_SHA = "6c8b845d97f0ad360a723776d80989bfb99f285935250c38a83eca509321daac"            # B211's dev rows
PIN_KEEP = "53426003a936e08cabc95c2852dd5b398aef6edc3323f12b89ccdb565a7a5e70"           # B194, freeze 6.4
PIN_ROWS = "e3ab745af663d0c6fee31c7a500ba267e15c016baa88e74ab20c0a13cbfe32a5"           # rows_pair_final.jsonl (B218, 2 Dec)
PIN_ROWS_IDS = "1b3881059bd492b07fa9407509dd3c9767f8b6adf08e86f1ca786c74f2f640dc"       # its .ids.jsonl
PIN_WITHHELD = "def3ff1496fcedb7fce4f727abf1b901879d4901950c0a87a434260d9c2c87c3"       # B194
N_CANDIDATES = 99                                                                        # 97 + O11's 2 (P-89; B194)
TEN = (10, 0)


class Refused(Exception):
    pass


def tilde(s):
    return str(s).replace(os.path.expanduser("~"), "~")


def sha_file(p):
    return hashlib.sha256(Path(p).read_bytes()).hexdigest()


def read_json(p):
    try:
        return json.loads(Path(p).read_text())
    except (OSError, ValueError):
        return None


def atomic_json(path, obj):
    f = Path(path)
    f.parent.mkdir(parents=True, exist_ok=True)
    tmp = f.with_name("." + f.name + ".tmp")
    tmp.write_text(json.dumps(obj, indent=1, sort_keys=True) + "\n")
    os.rename(tmp, f)


def portable(path):
    """m8_gen.portable: relative to the repository when inside it, else the folder name."""
    if path in (None, "none"):
        return None
    ap = Path(os.path.abspath(os.path.expanduser(str(path))))
    try:
        return str(ap.relative_to(ROOT))
    except ValueError:
        return ap.name


def rows_n(p):
    return sum(1 for l in Path(p).read_text(encoding="utf-8").splitlines() if l.strip())


# ---------------------------------------------------------------- the start (step 1)
def start_check(sft, arm="lora"):
    sft = Path(sft)
    mark, rd = sft / f"night4_{arm}.done", sft / "runs" / arm
    td_p, ad = rd / "train.done", rd / "adapter"
    missing = [str(p) for p in (mark, td_p) if not p.is_file()]
    missing += [str(ad / f) for f in ("adapters.safetensors", "adapter_config.json") if not (ad / f).is_file()]
    if missing:
        raise Refused("missing: " + ", ".join(tilde(m) for m in missing))
    m, td = read_json(mark), read_json(td_p)
    if not isinstance(m, dict) or not isinstance(td, dict):
        raise Refused(f"{mark.name} or train.done is not JSON")
    bad = []
    if m.get("arm") != arm or m.get("done") is not True:
        bad.append(f"{mark.name} says arm {m.get('arm')!r}, done {m.get('done')!r}")
    if td.get("steps") != STEPS27:
        bad.append(f"train.done says steps {td.get('steps')}, not {STEPS27}")
    if m.get("train_done_sha256") and m["train_done_sha256"] != sha_file(td_p):
        bad.append("night4_lora.done's train_done_sha256 is not train.done's sha256")
    if m.get("config_sha") and td.get("config_sha") and m["config_sha"] != td["config_sha"]:
        bad.append("night4_lora.done's config hash is not train.done's")
    if bad:
        raise Refused("; ".join(bad))
    return (f"[start] night 4 finished: {mark.name} ({m.get('finished')}), train.done steps {td.get('steps')} (sha256 "
            f"{sha_file(td_p)[:16]}...), adapter/ has adapters.safetensors (sha256 {sha_file(ad / 'adapters.safetensors')[:16]}...) "
            "and adapter_config.json")


def cmd_start_check(a):
    try:
        print(start_check(a.sft, a.arm), flush=True)
    except Refused as e:
        print(f"not started: night 4 did not finish ({e}); exit 4", flush=True)
        return EXIT_NOT_STARTED
    return 0


def base_info(p):
    """work/m8/setup/base_download.done: `snapshot: ~/...`, `revision: ...` and `<shard> sha256=... bytes=N` lines."""
    info = {"bytes": 0, "path": None, "revision": None}
    for line in Path(p).read_text(encoding="utf-8").splitlines():
        if line.startswith("snapshot:"):
            info["path"] = os.path.expanduser(line.split(":", 1)[1].strip())
        elif line.startswith("revision:"):
            info["revision"] = line.split(":", 1)[1].strip()
        m = re.search(r"\bbytes=(\d+)", line)
        if m:
            info["bytes"] += int(m.group(1))
    return info


def cmd_base(a):
    try:
        b = base_info(a.base_done)
    except OSError as e:
        print(f"REFUSED: {tilde(a.base_done)} cannot be read ({type(e).__name__})", file=sys.stderr)
        return EXIT_INPUTS
    v = b.get(a.field)
    if not v or (a.field == "path" and (not Path(v).is_dir() or re.search(r"\s", v))):
        print(f"REFUSED: the base's {a.field} in {tilde(a.base_done)} is missing, not a folder or has white space", file=sys.stderr)
        return EXIT_INPUTS
    print(v)
    return 0


# ---------------------------------------------------------------- the clock and W105's 07:00 rule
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
                   f"ends {end:%H:%M}, after 10:00; nothing new is started; a rerun resumes")


def cmd_clock_gate(a):
    ok, line = clock_gate(Clock(a.fake_now).now(), a.night_start, a.est_s)
    print(line, flush=True)
    return 0 if ok else EXIT_CUTOFF


# ---------------------------------------------------------------- our own jobs, the lock
def other_jobs(a):
    if a.stub_others is not None:
        return [l for l in a.stub_others.split(";") if l]
    r = subprocess.run(["pgrep", "-fl", N3.OTHER_JOB_PATTERN], capture_output=True, text=True, timeout=30)
    mine = {str(os.getpid()), str(os.getppid())}
    return [tilde(l)[:120] for l in r.stdout.splitlines() if l.split(None, 1)[0] not in mine and NAME not in l]


def cmd_others(a):
    waited = 0
    while True:
        jobs = other_jobs(a)
        if not jobs:
            print("[jobs] no other guarded job, trainer, teacher or generation job runs", flush=True)
            return 0
        if waited >= a.wait_min:
            print(f"REFUSED: another job still runs after {a.wait_min:g} min ({jobs[0]}); this chain does not start next to it",
                  file=sys.stderr)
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
                    print(f"REFUSED: another night 4b chain runs (pid {old}, lock {tilde(f)}); nothing started", file=sys.stderr)
                    return EXIT_REFUSED
                f.unlink()          # a stale lock of a chain that is gone
                print(f"[lock] a stale lock of a finished chain was removed ({tilde(f)})")
                continue
            with os.fdopen(fd, "w") as fh:
                fh.write(f"{a.pid} {N3.iso()}\n")
            print(f"[lock] taken by pid {a.pid}: {tilde(f)}")
            return 0
        return EXIT_REFUSED
    try:
        if f.exists() and f.read_text().split()[0] == str(a.pid):
            f.unlink()
    except OSError:
        pass
    return 0


# ---------------------------------------------------------------- the run (a guard as a child) and the 07:00 rule
ITEM = re.compile(r"^item \S+: ")
SHOW = ("item ", "batch ", "gen ", "GUARD:", "refused", "REFUSED", "nothing to do", "Loading", "error", "Traceback", "[p12]")


def cmd_watch(a):
    """Runs the guard (the command after `--`) as a child. Lines of the run's log that start with SHOW are repeated in --chain-log
    (one line per item or batch: ids and counts, never text). W105: at 07:00 (the night's morning, 07:00 to --night-start) the run
    continues if its own estimate ends by 10:00, else SIGTERM goes to the GUARD; a run that continues, or one that started after
    07:00, gets SIGTERM at 10:00 if it still runs. A SIGTERM or SIGINT to this process is forwarded the same way. Never SIGKILL.
    Exit: the guard's code, 5 when the rule stopped it, 143 when this process was signalled."""
    cmd = a.cmd[1:] if a.cmd[:1] == ["--"] else a.cmd
    if not cmd:
        print("watch: no command", file=sys.stderr)
        return EXIT_REFUSED
    clock = Clock(a.fake_now, a.clock_speed)
    win = morning(a.night_start)
    chain_log = Path(a.chain_log)
    state = {"signalled": False}

    def say(msg):
        line = f"[{NAME} {dt.datetime.now():%H:%M:%S}] {a.step}: {msg}"      # the real clock, also in a rehearsal
        print(line, flush=True)
        with chain_log.open("a") as fh:
            fh.write(line + "\n")

    log = Path(a.log)
    log.parent.mkdir(parents=True, exist_ok=True)
    pos = log.stat().st_size if log.exists() else 0
    t0 = clock.now()
    child = subprocess.Popen(cmd)
    say(f"guard pid {child.pid} started (log {tilde(log)}; planned {a.est_s / 60:.0f} min, {a.total} items)")

    def on_signal(signum, _f):
        state["signalled"] = True

    signal.signal(signal.SIGTERM, on_signal)
    signal.signal(signal.SIGINT, on_signal)
    done = {"n": 0}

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
            if ITEM.match(line):
                done["n"] += 1
            if line.startswith(SHOW):
                say(tilde(line)[:300])

    def estimate_end(n):
        end = t0 + dt.timedelta(seconds=a.est_s)
        if a.total and done["n"]:
            rate = (n - t0).total_seconds() / done["n"]
            end = max(end, n + dt.timedelta(seconds=rate * max(a.total - done["n"], 0)))
        return end

    deadline, decided = None, False
    if win.blocked(t0):                     # started after 07:00 under the rule (the gate checked its estimate)
        deadline, decided = at(t0, TEN), True
    sent = None
    while child.poll() is None:
        drain()
        n = clock.now()
        reason = None
        if state["signalled"]:
            reason = "this chain was signalled"
        elif not decided and win.blocked(n):
            decided = True
            end = estimate_end(n)
            if end <= at(n, TEN):
                deadline = at(n, TEN)
                say(f"07:00 (W105): the run's own estimate ends {end:%H:%M}, by 10:00: it continues ({done['n']} of {a.total} items "
                    "done); SIGTERM to its guard at 10:00 if it still runs")
            else:
                reason = f"the 07:00 rule (W105: its own estimate ends {end:%Y-%m-%d %H:%M}, after 10:00)"
        elif deadline is not None and n >= deadline:
            reason = "10:00 (W105: the run was allowed past 07:00 until 10:00)"
        if reason and sent is None:
            sent = reason
            say(f"{reason}: SIGTERM to the guard (pid {child.pid}); the job is not signalled by this chain; {done['n']} of "
                f"{a.total} items done")
            child.send_signal(signal.SIGTERM)
        time.sleep(a.poll)
    rc = child.wait()
    drain()
    say(f"guard exited {rc}; {done['n']} items done in this run")
    if state["signalled"]:
        return 143
    if sent:
        return EXIT_CUTOFF
    return rc


# ---------------------------------------------------------------- the checks of an m8_gen output (its .done totals only)
def gen_check(out, inp, expect, adapter, temp, batch, seed=None):
    d = read_json(str(out) + ".done")
    if not isinstance(d, dict):
        raise Refused(f"{tilde(out)}.done is missing or not JSON")
    bad = []
    want = {"mode": "answer", "items": expect, "adapter": portable(adapter), "temp": float(temp), "batch": batch,
            "input_sha256": sha_file(inp)}
    if seed is not None:
        want["seed"] = seed
    for k, v in want.items():
        if d.get(k) != v:
            bad.append(f"{k} {d.get(k)!r}, not {v!r}")
    if bad:
        raise Refused(f"{Path(out).name}.done: " + "; ".join(bad))
    n_in = rows_n(inp)
    return {"n": d["items"], "empty": d.get("empty"), "truncated": d.get("truncated"), "errored": n_in - d["items"],
            "wall_s": d.get("wall_s"), "peak_mem_gb": d.get("peak_mem_gb"), "gen_tokens": d.get("gen_tokens")}


def cmd_gen_check(a):
    try:
        c = gen_check(a.out, a.input, a.expect, a.adapter, a.temp, a.batch, a.seed)
    except (Refused, OSError) as e:
        print(f"SANITY FAILED: {e}", file=sys.stderr)
        return EXIT_SANITY
    print(json.dumps(c, sort_keys=True))
    return 0


# ---------------------------------------------------------------- G1: the fuse
def cmd_g1_prep(a):
    fused, part = Path(a.fused), Path(a.partial)
    if fused.exists():
        print(f"REFUSED: {tilde(fused)} exists without its record {Path(a.fused).name}.done: a finished fuse is never redone or "
              "overwritten; the conductor checks it", file=sys.stderr)
        return EXIT_INPUTS
    if part.exists():
        print(f"REFUSED: a partial fuse folder {tilde(part)} exists (an earlier attempt stopped); this chain deletes nothing; the "
              "conductor removes it, then a rerun fuses again", file=sys.stderr)
        return EXIT_INPUTS
    need = 2 * base_info(a.base_done)["bytes"]
    anc = part.parent
    while not anc.exists():             # nothing is created here: a dry run calls this too
        anc = anc.parent
    st = os.statvfs(anc)
    free = st.f_bavail * st.f_frsize
    if free < need:
        print(f"REFUSED: {free / 1e9:.1f} GB free under {tilde(part.parent)}, {need / 1e9:.1f} GB needed (2 x the base's weight bytes)",
              file=sys.stderr)
        return EXIT_INPUTS
    print(f"[g1] disk: {free / 1e9:.0f} GB free under {tilde(part.parent)}, need {need / 1e9:.1f} GB (2 x the base's weights); "
          f"{tilde(part)} and {tilde(fused)} do not exist", flush=True)
    return 0


def tree_hash(d):
    """night 2's `tree-hash` (m8_night2_lib.cmd_tree_hash): names, sizes and modification times under the folder."""
    h, n = hashlib.sha256(), 0
    for p in sorted(Path(d).rglob("*")):
        if p.is_file():
            s = p.stat()
            h.update(f"{p.relative_to(d)}\0{s.st_size}\0{s.st_mtime_ns}\n".encode())
            n += 1
    return h.hexdigest(), n


def cmd_g1_finish(a):
    fused, part = Path(a.fused), Path(a.partial)
    if fused.exists() or not part.is_dir():
        print(f"SANITY FAILED: {tilde(part)} is not a folder or {tilde(fused)} exists", file=sys.stderr)
        return EXIT_SANITY
    weights = sorted(part.glob("*.safetensors"))
    missing = [f for f in ("config.json",) if not (part / f).is_file()]
    if not any((part / f).is_file() for f in ("tokenizer.json", "tokenizer_config.json")):
        missing.append("tokenizer.json or tokenizer_config.json")
    if not weights:
        missing.append("*.safetensors")
    if missing:
        print(f"SANITY FAILED: the fused folder lacks {', '.join(missing)}", file=sys.stderr)
        return EXIT_SANITY
    os.rename(part, fused)
    shas = {}
    for w in sorted(fused.glob("*.safetensors")):
        h = hashlib.sha256()
        with w.open("rb") as fh:
            for chunk in iter(lambda: fh.read(1 << 24), b""):
                h.update(chunk)
        shas[w.name] = h.hexdigest()
        print(f"[g1] sha256 {w.name} {shas[w.name]}", flush=True)
    th, nf = tree_hash(fused)
    b = base_info(a.base_done)
    rec = {"done": True, "finished": N3.iso(), "fused": portable(fused), "tree_hash": th, "files": nf,
           "bytes": sum(p.stat().st_size for p in fused.rglob("*") if p.is_file()), "weights_sha256": shas,
           "base_revision": b["revision"], "adapter": portable(a.adapter),
           "adapter_sha256": sha_file(Path(a.adapter) / "adapters.safetensors"),
           "adapter_config_sha256": sha_file(Path(a.adapter) / "adapter_config.json"), "train_done_sha256": sha_file(a.train_done),
           "tool": "python -m mlx_lm fuse (work/m8/venv, mlx-lm 0.32.2), no --dequantize (P-36)"}
    atomic_json(a.record, rec)
    print(f"[g1] fused {tilde(fused)}: tree hash {th} ({nf} files), {len(shas)} weight files; record {tilde(a.record)}", flush=True)
    return 0


# ---------------------------------------------------------------- G3: the candidates (written once)
def g3_build(keep, rows, withheld, pin=True):
    """-> (candidate ids, the rows text, the inputs' sha256)."""
    shas = {"keep": sha_file(keep), "rows": sha_file(rows), "rows_ids": sha_file(Path(rows).with_suffix(".ids.jsonl")),
            "withheld_ids": sha_file(withheld)}
    if pin:
        want = {"keep": PIN_KEEP, "rows": PIN_ROWS, "rows_ids": PIN_ROWS_IDS, "withheld_ids": PIN_WITHHELD}
        bad = [k for k in want if shas[k] != want[k]]
        if bad:
            raise Refused(f"an input's sha256 is not the pinned one: {', '.join(bad)}")
    valid = set()
    for l in Path(withheld).read_text(encoding="utf-8").splitlines():
        if l.strip():
            r = json.loads(l)
            if (r.get("withheld") or {}).get("seed_in_pack"):
                valid.add(r["id"])
    keep_rows = []
    for l in Path(keep).read_text(encoding="utf-8").splitlines():
        if l.strip():
            r = json.loads(l)
            keep_rows.append((r["id"], r.get("system_sha256"), r.get("user_sha256"), (r.get("d1") or {}).get("keep")))
    if any(k is not True for *_, k in keep_rows):
        raise Refused("a keep row has d1.keep other than true")
    ids = [l for l in Path(rows).with_suffix(".ids.jsonl").read_text(encoding="utf-8").splitlines() if l.strip()]
    ids = [json.loads(l)["id"] for l in ids]
    msgs = [json.loads(l)["messages"] for l in Path(rows).read_text(encoding="utf-8").splitlines() if l.strip()]
    if len(ids) != len(msgs):
        raise Refused(f"{Path(rows).name} has {len(msgs)} rows for {len(ids)} ids")
    by_id = dict(zip(ids, msgs))
    cand, out = [], []
    for rid, ssha, usha, _ in keep_rows:
        if rid in valid:
            continue
        m = by_id.get(rid)
        if m is None:
            raise Refused(f"candidate {rid} has no row in {Path(rows).name}")
        if [x.get("role") for x in m] != ["system", "user"]:
            raise Refused(f"candidate {rid}: messages are not [system, user]")
        if (hashlib.sha256(m[0]["content"].encode()).hexdigest(), hashlib.sha256(m[1]["content"].encode()).hexdigest()) != (ssha, usha):
            raise Refused(f"candidate {rid}: the row's system or user message is not the one the chosen answer was written for")
        cand.append(rid)
        for s in (1, 2):
            out.append(json.dumps({"id": f"{rid}.s{s}", "messages": m}, ensure_ascii=False) + "\n")
    if pin and len(cand) != N_CANDIDATES:
        raise Refused(f"{len(cand)} candidates, not {N_CANDIDATES} (97 + O11's 2, P-89)")
    return cand, "".join(out), shas


def cmd_g3_build(a):
    try:
        cand, text, shas = g3_build(a.keep, a.rows, a.withheld, pin=not a.no_pin)
    except (Refused, OSError, KeyError, ValueError) as e:
        print(f"REFUSED: G3's candidates: {e}", file=sys.stderr)
        return EXIT_INPUTS
    out = Path(a.out)
    if out.exists() and out.read_text(encoding="utf-8") != text:
        print(f"REFUSED: {tilde(out)} exists and differs from the candidates built now; it is not overwritten", file=sys.stderr)
        return EXIT_INPUTS
    cand_sha = hashlib.sha256("".join(c + "\n" for c in cand).encode()).hexdigest()
    rec = {"candidates": len(cand), "candidate_ids_sha256": cand_sha, "samples_per_prompt": 2, "rows": len(cand) * 2,
           "inputs_sha256": shas, "temp": float(a.temp), "seed": a.seed, "batch": a.batch,
           "rule": "the ids of the pair keep (d1.keep true) less the 9 valid abstention prompts (seed_in_pack true): 97 content + "
                   "O11's 2 (P-89); messages from rows_pair_final.jsonl, checked against the keep rows' system and user sha256; "
                   "ids <id>.s1 and <id>.s2"}
    old = read_json(a.record)
    if old is not None and {k: old.get(k) for k in rec} != rec:
        print(f"REFUSED: {tilde(a.record)} exists and differs (temp, seed or inputs changed?); it is not overwritten", file=sys.stderr)
        return EXIT_INPUTS
    if not out.exists():
        out.parent.mkdir(parents=True, exist_ok=True)
        tmp = out.with_name("." + out.name + ".tmp")
        tmp.write_text(text, encoding="utf-8")
        os.rename(tmp, out)
    if old is None:
        rec["rows_sha256"] = sha_file(out)
        atomic_json(a.record, rec)
    print(f"[g3] {len(cand)} candidates x 2 = {len(cand) * 2} rows in {tilde(out)}; candidate list sha256 {cand_sha}", flush=True)
    return 0


def cmd_pins(a):
    if a.no_pin:
        print("[pins] not pinned (a rehearsal)")
        return 0
    s = sha_file(a.dev)
    if s != DEV_SHA:
        print(f"REFUSED: {tilde(a.dev)} has sha256 {s}, B211's dev rows {DEV_SHA}", file=sys.stderr)
        return EXIT_INPUTS
    print(f"[pins] dev rows sha256 {s} (B211's)")
    return 0


# ---------------------------------------------------------------- the records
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
    atomic_json(a.file, {"ts": N3.iso(), "phase": "M8 night 4b: line F part 2 and line G after night 4 (scripts/m8_night4b.sh)",
                         "kind": "job", "state": a.state, "needs_human": a.needs_human == "yes", "note": a.note})
    return 0


def cmd_marker(a):
    steps = [json.loads(l) for l in Path(a.steps).read_text().splitlines() if l.strip()] if Path(a.steps).exists() else []
    last = {}
    for s in steps:
        last[s["step"]] = s
    rec = {"done": True, "finished": N3.iso(), "rehearsal": a.rehearsal, "steps": last}
    if a.p12_ruling:
        rec.update({"p12": f"P-12 failed; G3 ran under ruling {a.p12_ruling_sha256}",
                    "p12_ruling": {"path": portable(a.p12_ruling), "sha256": a.p12_ruling_sha256},
                    "exports": "wait for the Owner (P-12 failed, freeze 1.1 (b)); no export step exists in this chain"})
    atomic_json(a.file, rec)
    print(f"[marker] {tilde(a.file)}")
    return 0


# ---------------------------------------------------------------- B225: the conductor's ruling past a failed P-12
RULING_LINE = "P-12 RULING: proceed for G3 and DPO; exports wait"      # the same text in scripts/m8_night5_lib.py


def p12_ruling(path, want_sha):
    """-> (ok, why). Accepted only when the file's sha256 equals the pin and one of its lines, stripped, is exactly RULING_LINE.
    Reads the file; writes nothing (never p12.done, never p12.failed)."""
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


def cmd_p12_ruling(a):
    ok, why = p12_ruling(a.file, a.sha256)
    if not ok:
        print(f"[p12] the P-12 ruling given is NOT accepted: {why}", flush=True)
        return EXIT_SANITY
    failed = Path(a.failed) if a.failed else None
    fsha = sha_file(failed) if failed is not None and failed.is_file() else None
    if a.json:
        print(json.dumps({"p12_ruling": portable(a.file), "p12_ruling_sha256": a.sha256, "p12_failed_sha256": fsha}, sort_keys=True))
    else:
        print(f"[p12] the P-12 ruling is accepted: {why}, with the line '{RULING_LINE}'"
              + (f"; p12.failed sha256 {fsha} (kept)" if fsha else ""), flush=True)
    return 0


def est(step, remaining):
    if step == "G1":
        return FUSE_S
    return LOAD_S + RATE[step] * remaining


def cmd_est(a):
    print(int(round(est(a.step, a.remaining))))
    return 0


def build_parser():
    ap = argparse.ArgumentParser(prog="m8_night4b helpers")
    sub = ap.add_subparsers(dest="cmd", required=True)

    def add(name, fn):
        p = sub.add_parser(name)
        p.set_defaults(fn=fn)
        return p

    p = add("start-check", cmd_start_check)
    p.add_argument("--sft", required=True)
    p.add_argument("--arm", default="lora")
    p = add("base", cmd_base)
    p.add_argument("--base-done", required=True)
    p.add_argument("--field", default="path", choices=("path", "bytes", "revision"))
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
    p = add("watch", cmd_watch)
    p.add_argument("--step", required=True)
    p.add_argument("--log", required=True)
    p.add_argument("--chain-log", required=True)
    p.add_argument("--night-start", required=True)
    p.add_argument("--est-s", type=float, required=True)
    p.add_argument("--total", type=int, default=0)
    p.add_argument("--poll", type=float, default=10.0)
    p.add_argument("--fake-now", default=None)
    p.add_argument("--clock-speed", type=float, default=1.0)
    p.add_argument("cmd", nargs=argparse.REMAINDER)
    p = add("gen-check", cmd_gen_check)
    p.add_argument("--out", required=True)
    p.add_argument("--input", required=True)
    p.add_argument("--expect", type=int, required=True)
    p.add_argument("--adapter", required=True)
    p.add_argument("--temp", type=float, required=True)
    p.add_argument("--batch", type=int, required=True)
    p.add_argument("--seed", type=int, default=None)
    p = add("g1-prep", cmd_g1_prep)
    p.add_argument("--fused", required=True)
    p.add_argument("--partial", required=True)
    p.add_argument("--base-done", required=True)
    p = add("g1-finish", cmd_g1_finish)
    for k in ("--fused", "--partial", "--record", "--adapter", "--train-done", "--base-done"):
        p.add_argument(k, required=True)
    p = add("g3-build", cmd_g3_build)
    for k in ("--keep", "--rows", "--withheld", "--out", "--record"):
        p.add_argument(k, required=True)
    p.add_argument("--temp", type=float, required=True)
    p.add_argument("--seed", type=int, required=True)
    p.add_argument("--batch", type=int, required=True)
    p.add_argument("--no-pin", action="store_true")
    p = add("pins", cmd_pins)
    p.add_argument("--dev", required=True)
    p.add_argument("--no-pin", action="store_true")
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
    p.add_argument("--file", required=True)
    p.add_argument("--steps", required=True)
    p.add_argument("--rehearsal", required=True, choices=("yes", "no"))
    p.add_argument("--p12-ruling", default=None)
    p.add_argument("--p12-ruling-sha256", default=None)
    p = add("est", cmd_est)
    p.add_argument("--step", required=True, choices=("F2", "G1", "G2F", "G2A", "G3"))
    p.add_argument("--remaining", type=int, default=0)
    p = add("p12-ruling", cmd_p12_ruling)
    p.add_argument("--file", required=True)
    p.add_argument("--sha256", required=True)
    p.add_argument("--failed", default=None)
    p.add_argument("--json", action="store_true")
    return ap


if __name__ == "__main__":
    args = build_parser().parse_args(sys.argv[1:])
    sys.exit(args.fn(args))
PYEOF
n4b() { $PY - "$@" <<<"$N4BPY"; }
tilde() { printf '%s' "${1//$HOME/~}"; }
iso() { date +%Y-%m-%dT%H:%M:%S%z; }
mkdir -p "$LOGS"
say() { echo "[$N $(date +%H:%M:%S)] $*" | tee -a "$CLOG"; }
hb() { mkdir -p "$(dirname "$HB")"; printf '\n### %s — %s\nneeds_human: %s\n' "$(iso)" "$1" "${2:-no}" >> "$HB"; }

# ------------------------------------------------------------------------ the start condition (step 1)
wait_pid() { # PID: wait while it runs with the same command line (night 4's launcher or chain)
  local pid=$1 c0 c
  c0=$(ps -o command= -p "$pid" 2>/dev/null) || { say "pid $pid is not running: no wait"; return 0; }
  case "$c0" in *m8_night4*|*launch_asap*|*launch_1800*|*launch_2000*) ;;
    *) refuse "pid $pid is not night 4's launcher or chain ($(tilde "$c0" | cut -c1-80))";; esac
  say "waiting for night 4 (pid $pid: $(tilde "$c0" | cut -c1-80)) to end"
  while c=$(ps -o command= -p "$pid" 2>/dev/null) && [ "$c" = "$c0" ]; do sleep $WAITPOLL; done
  say "pid $pid ended"; }
[ -z "$WAITPID" ] || wait_pid "$WAITPID"
if [ $CHECKONLY = yes ]; then n4b start-check --sft $SFT --arm lora; exit $?; fi

# ------------------------------------------------------------------------ the plan (--dry-run): every command, nothing written
EST_F2=$(n4b est --step F2 --remaining 40); EST_G1=$(n4b est --step G1); EST_G2F=$(n4b est --step G2F --remaining 16)
EST_G2A=$(n4b est --step G2A --remaining 16); EST_G3=$(n4b est --step G3 --remaining 198)
[ -n "$P_EST" ] && { EST_F2=$P_EST; EST_G1=$P_EST; EST_G2F=$P_EST; EST_G2A=$P_EST; EST_G3=$P_EST; }
gargs() { # NAME STALL(0 = none) RESTARTS
  local s=; [ "$2" = 0 ] || s="--stall-min $2"
  echo "--log $LOGS/${N}_$1.log --heartbeat $HB $s --max-restarts $3 --other-retries 0 --name ${N}_$1"; }
P12RULED=no
if [ $DRYRUN = yes ]; then
  BASE=$(n4b base --base-done $BASEDONE 2>/dev/null || echo "<the base snapshot of $BASEDONE>")
  p() { echo "[plan] $*"; }
  WOULD=; NEXT=; STOPAT=
  would() { WOULD="$WOULD $1"; [ -n "$NEXT" ] || NEXT="$1: $2"; }     # STEP COMMAND: a step that would run now (from the done files)
  halt() { [ -n "$STOPAT" ] || STOPAT=$1; }                          # WHERE: the chain would stop there
  p "M8 night 4b (B218): F2, G1, G2, G3 after night 4; nothing is run and nothing is written"
  p "night start $NIGHTSTART (--night-start; W106: the time the follow-on starts, 22:00 before 07:56; fixed for the night)"
  p "start: $(n4b start-check --sft $SFT --arm lora | head -1) (the real start refuses with exit 4 until night 4 has finished)"
  p "gates before every guarded run: 1 $PY $LIB2 cutoff-check --night-start $NIGHTSTART (07:55 to $NIGHTSTART closed; exit 5); 2 the 07:00 rule (W105: from 07:00 a run starts only if its estimate ends by 10:00; exit 5); 3 our own jobs ($PY - others --wait-min $OTHERWAIT; exit 2); 4 $PY $LIB3 train-gate (W2, room >= 150 GiB, swap < 1 GB; exit 2)"
  p "during a run: at 07:00 it continues if its own estimate ends by 10:00, else SIGTERM to its guard; SIGTERM at 10:00 if a continued run still runs; never SIGKILL"
  p "lock $LOCKF; marker $MARK; steps $STEPSF; chain log $CLOG; ledger $LEDGER; HEARTBEAT $HB; status $STATUSF"
  if [ -n "$RUL" ]; then
    p "P-12 ruling given (B225): $(tilde "$RUL") sha256 $RSHA; used only when $PFAIL exists at G2's start: G2 then counts as failed, overridden by ruling (not rerun) and G3 runs; p12.done is never written, p12.failed never removed"
  else
    p "P-12 ruling: none given (B225: --p12-ruling FILE --p12-ruling-sha256 SHA; without it a failed P-12 stops the chain at G2, exit 3)"
  fi
  # ---- F2
  C_F2="$GPY scripts/run_guarded.py $(gargs f2 20 1) -- $GPY $GEN --model $(tilde "$BASE") --adapter $ADAPTER --base-tokenizer $(tilde "$BASE") --input $DEV --out $F2OUT --batch $FBATCH"
  if [ -f $F2OUT.done ]; then
    if C=$(n4b gen-check --out $F2OUT --input $DEV --expect 40 --adapter $ADAPTER --temp 0 --batch $FBATCH 2>&1); then F2NOW="it exists now and its totals pass: F2 is skipped ($C)"
    else F2NOW="it exists now but its totals fail ($C): the chain would stop at F2 (exit 3)"; halt "F2 (exit 3)"; fi
    p "F2 (planned $((EST_F2 / 60)) min): skip when $F2OUT.done exists: $F2NOW; pins: $(n4b pins --dev $DEV $PIN 2>&1)"
  else
    p "F2 (planned $((EST_F2 / 60)) min): skip when $F2OUT.done exists (its totals are checked); pins: $(n4b pins --dev $DEV $PIN 2>&1)"
    p "   $C_F2"; would F2 "$C_F2"
  fi
  # ---- G1
  C_G1="$GPY scripts/run_guarded.py $(gargs g1 0 0) -- $GPY $FUSE --model $(tilde "$BASE") --adapter-path $ADAPTER --save-path $FPART"
  if [ -n "$STOPAT" ]; then p "G1 (planned $((EST_G1 / 60)) min): not reached (the chain would stop at $STOPAT)"
  elif [ -f $FDONE ]; then
    if [ -d $FUSED ]; then p "G1 (planned $((EST_G1 / 60)) min): skip when $FDONE exists; before it: $FDONE exists now: G1 is skipped"
    else p "G1 (planned $((EST_G1 / 60)) min): $FDONE exists but $FUSED does not: the chain would stop at G1 (exit 3)"; halt "G1 (exit 3)"; fi
  else
    G1PRE=$(n4b g1-prep --fused $FUSED --partial $FPART --base-done $BASEDONE 2>&1 | head -1)
    p "G1 (planned $((EST_G1 / 60)) min): skip when $FDONE exists; before it: $G1PRE"
    p "   $C_G1"
    p "   then: rename $FPART -> $FUSED, night 2's tree hash and each weight file's sha256 into $FDONE"
    would G1 "$C_G1"
  fi
  # ---- G2 (P-12)
  G2H="G2 (planned $((EST_G2F / 60)) + $((EST_G2A / 60)) min)"
  if [ -n "$STOPAT" ]; then p "$G2H: not reached (the chain would stop at $STOPAT)"
  elif [ -f $PDONE ]; then p "$G2H: skip when $PDONE exists: it exists now: G2 is skipped (P-12 passed)"
  elif [ -f $PFAIL ]; then
    RL=; RLRC=1; if [ -n "$RUL" ]; then RL=$(n4b p12-ruling --file "$RUL" --sha256 "$RSHA" --failed $PFAIL 2>&1); RLRC=$?; fi
    if [ $RLRC = 0 ]; then
      P12RULED=yes
      p "$G2H: $PFAIL exists (P-12 FAILED earlier, $PRES): failed, overridden by ruling $RSHA: G2 is not rerun; $PFAIL stays and no $PDONE is written; G3 runs on the fused checkpoint; the exports wait for the Owner"
      p "   ${RL#"[p12] "}"
    else
      p "$G2H: $PFAIL exists (P-12 FAILED earlier, $PRES): the chain would stop at G2 (exit 3); G3 and the exports wait for the conductor${RL:+; ${RL#"[p12] "}}"
      halt "G2 (exit 3: P-12 failed, $([ -n "$RUL" ] && echo 'the ruling given is not accepted' || echo 'no ruling given'))"
    fi
  else
    C_G2F="$GPY scripts/run_guarded.py $(gargs g2_fused 20 1) -- $GPY $PGEN answer --model $FUSED --base-tokenizer $(tilde "$BASE") --input $P12IN --out $PF --batch 1"
    p "$G2H: skip when $PDONE exists; stop (exit 3) when $PFAIL exists; prompts: $($PY scripts/m8_parity.py check-prompts --input $P12IN $PIN 2>&1)"
    p "   fused:   $C_G2F"
    p "   adapter: $GPY scripts/run_guarded.py $(gargs g2_adapter 20 1) -- $GPY $PGEN answer --model $(tilde "$BASE") --adapter $ADAPTER --base-tokenizer $(tilde "$BASE") --input $P12IN --out $PA --batch 1"
    p "   compare: $PY scripts/m8_parity.py compare --fused $PF.tokens.jsonl --adapter $PA.tokens.jsonl --ids ${P12IN%.jsonl}.ids.jsonl --prompts $P12IN --out $PRES   (0 pass -> $PDONE; 3 fail -> $PFAIL, the chain stops, exit 3)"
    would G2 "$C_G2F (then the adapter side and the comparison, as above)"
  fi
  # ---- G3
  C_G3="$GPY scripts/run_guarded.py $(gargs g3 40 1) -- $GPY $GEN --model $FUSED --base-tokenizer $(tilde "$BASE") --input $OIN --out $OOUT --batch $OBATCH --temp $TEMP --seed $SEED"
  if [ -n "$STOPAT" ]; then G3NOW="not reached (the chain would stop at $STOPAT)"
  elif [ -f $ODONE ]; then G3NOW="$ODONE exists now: G3 is skipped"
  elif [ -f $OOUT.done ]; then G3NOW="$OOUT.done exists now: the run is skipped; the totals are checked and $ODONE is written"
  else G3NOW=; fi
  p "G3 (planned $((EST_G3 / 60)) min): skip when $ODONE exists${G3NOW:+: $G3NOW}; the candidates (in memory now):"
  T=$(mktemp -d); n4b g3-build --keep $KEEP --rows $PROWS --withheld $WHIDS --out $T/c.jsonl --record $T/r.json --temp $TEMP --seed $SEED --batch $OBATCH $PIN 2>&1 | sed 's/^/[plan]    /'; G3RC=${PIPESTATUS[0]}; rm -rf "$T"
  if [ -z "$G3NOW" ]; then
    p "   before it: the candidates are written once to $OIN and $OREC (g3-build, as checked above)"
    p "   $C_G3"; would G3 "$C_G3"
  fi
  p "SFT exports (8, 4, 2 bit): not in this chain (line I comes after line H, DPO; the builds come from the final checkpoint); no export step exists here, so a P-12 ruling opens none: the exports wait"
  p "planned total $(( (EST_F2 + EST_G1 + EST_G2F + EST_G2A + EST_G3) / 60 )) min (inferred from measured rates; G3's rate is a floor)"
  # ---- now, from the done files: what a start would do
  if [ -n "$STOPAT" ]; then
    p "now: the chain would stop at $STOPAT;$([ -n "$WOULD" ] && echo " before that it would run:$WOULD" || echo " no step would run")"
  elif [ -n "$WOULD" ]; then
    p "now: the steps that would run:$WOULD; every other step is skipped$([ $P12RULED = yes ] && echo " (G2: failed, overridden by ruling $RSHA)")"
    p "next step: $NEXT"
    [ $P12RULED = no ] || p "then: the marker $MARK and the end notice say 'P-12 failed; G3 ran under ruling $RSHA'"
  else
    p "now: every step's done file exists: no step would run; the marker $MARK is written"
  fi
  [ "$G3RC" = 0 ] || exit 6
  n4b pins --dev $DEV $PIN > /dev/null || exit 6
  exit 0
fi

# ------------------------------------------------------------------------ the chain
SIGNALED=no; HAVELOCK=no; WPID=; LP_WHAT=; LP_T0=
if ! n4b start-check --sft $SFT --arm lora > $LOGS/${N}_start.out 2>&1; then
  say "$(cat $LOGS/${N}_start.out)"; hb "$N: $(cat $LOGS/${N}_start.out)" yes; exit 4
fi
say "$(cat $LOGS/${N}_start.out)"
n4b lock acquire --file $LOCKF --pid $$ || exit 2
HAVELOCK=yes
status() { n4b status --file $STATUSF --state "$1" --needs-human "$2" --note "$3"; }
ledger_begin() { LP_WHAT=$1; LP_T0=$(iso); }
ledger_end() { [ -n "$LP_WHAT" ] || return 0; local w=$LP_WHAT; LP_WHAT=; $PY $LIB2 ledger --file $LEDGER --what "$w$1" --start "$LP_T0" --end "$(iso)" >> $CLOG 2>&1 || true; }
on_exit() { rc=$?; trap - EXIT
  [ -z "$LP_WHAT" ] || ledger_end " (B218: the run did not finish, chain exit $rc)"
  [ $SIGNALED = no ] || hb "$N: stopped by a signal (exit $rc)" yes
  [ $HAVELOCK = no ] || n4b lock release --file $LOCKF --pid $$
  exit $rc; }
trap on_exit EXIT
trap 'SIGNALED=yes; if [ -n "$WPID" ]; then kill -TERM $WPID 2>/dev/null; else exit 143; fi' TERM
trap 'SIGNALED=yes; if [ -n "$WPID" ]; then kill -TERM $WPID 2>/dev/null; else exit 130; fi' INT
CUR=; CUR_T0=
rec() { # STEP STATE RC [COUNTS-JSON] [NOTE]
  n4b step-record --file $STEPSF --step "$1" --state "$2" --start "${CUR_T0:-$(iso)}" --end "$(iso)" --rc "$3" ${4:+--counts "$4"} --note "${5:-}"; }
stop() { # CODE MESSAGE
  local nh=yes; case $1 in 2|5) nh=no;; esac
  say "$2"; hb "$N: $2" $nh
  [ -z "$CUR" ] || rec "$CUR" stopped "$1" "" "$2"
  if [ "$1" = 2 ]; then status WAITING no "$N: $2 (work/m8/night4/followon.sh retries in 10 minutes)"
  else status STOPPED $nh "$N: $2"; fi
  exit $1; }

if [ $REH = yes ]; then
  [ -e $STUB ] || $PY $LIB2 stub-status init --file $STUB
  [ -e $ROOMF ] || echo '{"memsize_gib": 512, "cap_gib": 432.3, "model_gib": {}}' > $ROOMF
  [ -e $MEMF ] || echo '{"free_gib": 480, "swap_gb": 0.2}' > $MEMF
fi
if [ -f $MARK ]; then say "night4b.done exists: nothing to do"; exit 0; fi
for f in $PY $GPY scripts/run_guarded.py $LIB3 $LIB2 scripts/m8_teacher.py scripts/m8_parity.py $BASEDONE $DEV $P12IN $KEEP $PROWS $WHIDS; do
  [ -s "$f" ] || stop 6 "input $f is missing or empty"; done
[ $REH = yes ] || [ -s scripts/m8_gen.py ] || stop 6 "scripts/m8_gen.py is missing"
BASE=$(n4b base --base-done $BASEDONE) || stop 6 "the base snapshot in $BASEDONE is missing"
n4b pins --dev $DEV $PIN >> $CLOG 2>&1 || stop 6 "the dev rows are not B211's (see $CLOG)"
if [ -n "$STARTAT" ]; then
  if [ $REH = yes ]; then $PY $LIB2 start-at --at "$STARTAT" $CLK --no-sleep || stop 6 "--start-at"
  else $PY $LIB2 start-at --at "$STARTAT" || stop 6 "--start-at is HH:MM"; fi
fi
status RUNNING no "$N running: F2, G1, G2, G3 after night 4 (night start $NIGHTSTART); marker $MARK"
hb "$N: started (F2, G1, G2, G3 after night 4; night start $NIGHTSTART; on-policy temp $TEMP$([ $REH = yes ] && echo ', REHEARSAL'))"

simopt() { [ $REH = yes ] && echo "--stub-status $STUB --stub-mem $MEMF --stub-room $ROOMF --no-sleep" || true; }
gates() { # EST_SECONDS: before every guarded run
  $PY $LIB2 cutoff-check --night-start $NIGHTSTART $CLK > $LOGS/${N}_cutoff.out 2>&1; c=$?
  [ $c = 0 ] || stop $([ $c = 5 ] && echo 5 || echo 6) "cutoff: $(cat $LOGS/${N}_cutoff.out)"
  n4b clock-gate --night-start $NIGHTSTART --est-s "$1" $CLK > $LOGS/${N}_0700.out 2>&1; c=$?
  cat $LOGS/${N}_0700.out >> $CLOG
  [ $c = 0 ] || stop 5 "$(cat $LOGS/${N}_0700.out)"
  if [ $REH = yes ]; then so=; [ $P_OTHER = no ] || so="planted guarded job"; n4b others --wait-min 0 --no-sleep --stub-others "$so"
  else n4b others --wait-min $OTHERWAIT; fi | tee -a $CLOG; [ ${PIPESTATUS[0]} = 0 ] \
    || stop 2 "another job runs (see above): nothing new was started"
  $PY $LIB3 train-gate $(simopt) 2>&1 | tee -a $CLOG; [ ${PIPESTATUS[0]} = 0 ] \
    || stop 2 "the server or the memory is not free (see above; W2; room 150 GiB, freeze 7.1): nothing new was started"; }
run_g() { # LABEL EST TOTAL WHAT GARGS -- CMD...   one guarded run under the watch; returns its code
  local label=$1 est=$2 total=$3 what=$4 ga=$5; shift 6
  hb "$N: $label starting: $what"
  ledger_begin "$what"
  ( exec $PY - watch --step $label --log $LOGS/${N}_$label.log --chain-log $CLOG --night-start $NIGHTSTART --est-s $est \
      --total $total --poll $POLL $WCLK -- $GPY scripts/run_guarded.py $ga -- "$@" <<<"$N4BPY" ) &
  WPID=$!; wait $WPID; local rc=$?
  while [ $rc -gt 128 ] && kill -0 $WPID 2>/dev/null; do wait $WPID; rc=$?; done
  WPID=
  ledger_end " (B218, rc $rc)"
  hb "$N: $label ended, rc $rc"
  return $rc; }
resumable() { # LABEL EST TOTAL WHAT GARGS -- CMD...   gates, the run, one more try (after its gates) for a failure that resumes
  local attempt=1 rc
  while :; do
    gates "$2"
    run_g "$@"; rc=$?
    case $rc in
      0) return 0;;
      5) stop 5 "STOPPED at the 07:00 rule during $1 (W105); a rerun resumes from its output";;
      143) exit 143;;
      130) stop 1 "$1: the guard was stopped by a signal from outside; a rerun resumes";;
      3) stop 6 "$1: the job refused its inputs (exit 3: m8_gen's template or settings check; see $LOGS/${N}_$1.log)";;
      *) if [ $attempt = 1 ] && [ "${NORETRY:-no}" = no ]; then
           say "$1: exit $rc: tried once more after its gates (it resumes from its output)"; attempt=2; continue; fi
         stop 1 "$1 failed (exit $rc; see $LOGS/${N}_$1.log)";;
    esac
  done; }
cnt() { n4b gen-check "$@" 2>>$CLOG; }
rem() { if [ -f "$1" ]; then grep -c . "$1"; else echo 0; fi; }   # rows written so far (a line count; no text is read)
mkdir -p $PDIR $ODIR "$(dirname "$F2OUT")"

# ---- F2: the SFT final's 40 dev answers (line F part 2)
CUR=F2; CUR_T0=$(iso)
if [ -f $F2OUT.done ]; then
  C=$(cnt --out $F2OUT --input $DEV --expect 40 --adapter $ADAPTER --temp 0 --batch $FBATCH) || stop 3 "F2: $F2OUT.done exists but its totals are wrong (see $CLOG)"
  say "F2: $(basename $F2OUT).done exists: skipped ($C)"; rec F2 skipped 0 "$C"
else
  R=$((40 - $(rem $F2OUT))); EF2=$(n4b est --step F2 --remaining $R); [ -z "$P_EST" ] || EF2=$P_EST
  say "F2: starting ($R of 40 to do, planned $((EF2 / 60)) min)"
  resumable f2 $EF2 $R "night 4b F2 SFT final (LoRA step 27) dev answers, 40, batch 8, line F part 2 (B218)" "$(gargs f2 20 1)" -- \
    $GPY $GEN --model $BASE --adapter $ADAPTER --base-tokenizer $BASE --input $DEV --out $F2OUT --batch $FBATCH
  C=$(cnt --out $F2OUT --input $DEV --expect 40 --adapter $ADAPTER --temp 0 --batch $FBATCH) || stop 3 "F2: the output's totals are wrong (see $CLOG)"
  say "F2: done ($C)"; rec F2 done 0 "$C"
fi

# ---- G1: the fuse (line G)
CUR=G1; CUR_T0=$(iso)
if [ -f $FDONE ]; then
  [ -d $FUSED ] || stop 3 "G1: $FDONE exists but $FUSED does not"
  say "G1: $(basename $FDONE) exists: skipped"; rec G1 skipped 0 '{"n": 1}'
else
  n4b g1-prep --fused $FUSED --partial $FPART --base-done $BASEDONE 2>&1 | tee -a $CLOG; [ ${PIPESTATUS[0]} = 0 ] || stop 6 "G1: refused before the fuse (see above)"
  say "G1: starting (planned $((EST_G1 / 60)) min)"
  mkdir -p $FROOT; NORETRY=yes
  resumable g1 $EST_G1 0 "night 4b G1 fuse of the SFT LoRA final into BF16, line G (B218)" "$(gargs g1 0 0)" -- \
    $GPY $FUSE --model $BASE --adapter-path $ADAPTER --save-path $FPART
  NORETRY=no
  n4b g1-finish --fused $FUSED --partial $FPART --record $FDONE --adapter $ADAPTER --train-done $RUN/train.done --base-done $BASEDONE 2>&1 | tee -a $CLOG
  [ ${PIPESTATUS[0]} = 0 ] || stop 3 "G1: the fused folder failed its checks (see above)"
  rec G1 done 0 '{"n": 1}'
fi

# ---- G2: P-12's merge parity
CUR=G2; CUR_T0=$(iso)
if [ -f $PDONE ]; then
  say "G2: $(basename $PDONE) exists: skipped ($(head -c 300 $PDONE))"; rec G2 skipped 0
  [ -z "$RUL" ] || say "G2: the P-12 ruling given is not used: P-12 passed"
elif [ -f $PFAIL ]; then
  # B225: the conductor's ruling past a failed P-12 (G3 and DPO only). It is checked here, at G2's start, against the failure the
  # conductor has seen; it never writes $PDONE and never removes $PFAIL. Any export stays blocked: none exists in this chain.
  RJ=
  if [ -n "$RUL" ]; then
    n4b p12-ruling --file "$RUL" --sha256 "$RSHA" --failed $PFAIL > $LOGS/${N}_p12_ruling.out 2>&1; c=$?
    say "G2: $(cat $LOGS/${N}_p12_ruling.out)"
    [ $c != 0 ] || RJ=$(n4b p12-ruling --file "$RUL" --sha256 "$RSHA" --failed $PFAIL --json) || RJ=
  fi
  if [ -z "$RJ" ]; then
    stop 3 "G2: P-12's merge parity FAILED earlier ($PRES); the chain stops here; G3 and the exports wait for the conductor$([ -z "$RUL" ] || echo "; the P-12 ruling given ($(tilde "$RUL")) is not accepted (see $CLOG)")"
  fi
  P12RULED=yes
  say "G2: P-12's merge parity FAILED earlier ($PRES): failed, overridden by ruling $(tilde "$RUL") (sha256 $RSHA); G2 is not rerun; $PFAIL stays and no $PDONE is written; G3 runs on the fused checkpoint; the exports wait for the Owner"
  hb "$N: G2: P-12 failed; overridden by the conductor's ruling $(tilde "$RUL") (sha256 $RSHA): G3 runs on the fused checkpoint; the exports wait for the Owner"
  rec G2 "failed, overridden by ruling" 3 "$RJ" "P-12 failed ($PRES); G3 and DPO proceed under ruling $(tilde "$RUL") (sha256 $RSHA); exports wait"
else
  $PY scripts/m8_parity.py check-prompts --input $P12IN $PIN 2>&1 | tee -a $CLOG; [ ${PIPESTATUS[0]} = 0 ] || stop 6 "G2: P-12's prompts are refused (see above)"
  if [ -f $PF.done ]; then say "G2: the fused side's .done exists: skipped"
  else R=$((16 - $(rem $PF))); E=$(n4b est --step G2F --remaining $R); [ -z "$P_EST" ] || E=$P_EST
       resumable g2_fused $E $R "night 4b G2 P-12 merge parity, fused side (16 prompts, batch 1), line G (B218)" "$(gargs g2_fused 20 1)" -- \
         $GPY $PGEN answer --model $FUSED --base-tokenizer $BASE --input $P12IN --out $PF --batch 1; fi
  cnt --out $PF --input $P12IN --expect 16 --adapter none --temp 0 --batch 1 > /dev/null || stop 3 "G2: the fused side's totals are wrong (see $CLOG)"
  if [ -f $PA.done ]; then say "G2: the adapter side's .done exists: skipped"
  else R=$((16 - $(rem $PA))); E=$(n4b est --step G2A --remaining $R); [ -z "$P_EST" ] || E=$P_EST
       resumable g2_adapter $E $R "night 4b G2 P-12 merge parity, base + adapter side (16 prompts, batch 1), line G (B218)" "$(gargs g2_adapter 20 1)" -- \
         $GPY $PGEN answer --model $BASE --adapter $ADAPTER --base-tokenizer $BASE --input $P12IN --out $PA --batch 1; fi
  cnt --out $PA --input $P12IN --expect 16 --adapter $ADAPTER --temp 0 --batch 1 > /dev/null || stop 3 "G2: the adapter side's totals are wrong (see $CLOG)"
  $PY scripts/m8_parity.py compare --fused $PF.tokens.jsonl --adapter $PA.tokens.jsonl --ids ${P12IN%.jsonl}.ids.jsonl --prompts $P12IN --out $PRES 2>&1 | tee -a $CLOG
  c=${PIPESTATUS[0]}
  case $c in
    0) cp $PRES $PDONE; rec G2 done 0 "$($PY -c 'import json,sys; r=json.load(open(sys.argv[1])); print(json.dumps({"n": r["n"], "identical": r["identical"], "earliest_divergence": r["earliest_divergence"]}))' $PRES)"
       hb "$N: G2: P-12's merge parity passed ($(tail -n 1 $CLOG | cut -c1-200))";;
    3) cp $PRES $PFAIL
       stop 3 "G2: P-12's merge parity FAILED ($PRES); the chain stops here; G3 and the exports wait for the conductor";;
    4) stop 1 "G2: the parity outputs are incomplete ($PRES); the conductor looks";;
    *) stop 6 "G2: the comparison was refused (exit $c)";;
  esac
fi

# ---- G3: the on-policy samples
CUR=G3; CUR_T0=$(iso)
P12TXT=; [ $P12RULED = no ] || P12TXT="P-12 failed; G3 ran under ruling $RSHA"      # in G3's record state: the end notice prints it
if [ -f $ODONE ]; then
  say "G3: $(basename $ODONE) exists: skipped"; rec G3 "skipped${P12TXT:+ ($P12TXT)}" 0 "" "$P12TXT"
else
  n4b g3-build --keep $KEEP --rows $PROWS --withheld $WHIDS --out $OIN --record $OREC --temp $TEMP --seed $SEED --batch $OBATCH $PIN 2>&1 | tee -a $CLOG
  [ ${PIPESTATUS[0]} = 0 ] || stop 6 "G3: the candidates are refused (see above)"
  NR=$(grep -c . $OIN)
  if [ -f $OOUT.done ]; then say "G3: $(basename $OOUT).done exists: the run is skipped"
  else
    R=$((NR - $(rem $OOUT))); EG3=$(n4b est --step G3 --remaining $R); [ -z "$P_EST" ] || EG3=$P_EST
    say "G3: starting ($R of $NR rows to do, planned $((EG3 / 60)) min)"
    resumable g3 $EG3 $R "night 4b G3 on-policy samples, $((NR / 2)) prompts x 2, batch $OBATCH, temp $TEMP, line G (B218)" "$(gargs g3 40 1)" -- \
      $GPY $GEN --model $FUSED --base-tokenizer $BASE --input $OIN --out $OOUT --batch $OBATCH --temp $TEMP --seed $SEED
  fi
  C=$(cnt --out $OOUT --input $OIN --expect $NR --adapter none --temp $TEMP --batch $OBATCH --seed $SEED) || stop 3 "G3: the samples' totals are wrong (see $CLOG)"
  $PY -c 'import json,sys; r=json.load(open(sys.argv[1])); c=json.loads(sys.argv[2]); r.update({"done": True, "samples": c["n"], "samples_sha256": __import__("hashlib").sha256(open(sys.argv[3],"rb").read()).hexdigest(), "counts": c}); json.dump(r, open(sys.argv[4], "w"), indent=1, sort_keys=True)' $OREC "$C" $OOUT $ODONE \
    || stop 3 "G3: $ODONE could not be written"
  say "G3: done ($C)${P12TXT:+; $P12TXT}"; rec G3 "done${P12TXT:+ ($P12TXT)}" 0 "$C" "$P12TXT"
fi

CUR=
MRULO=; [ $P12RULED = no ] || MRULO="--p12-ruling $RUL --p12-ruling-sha256 $RSHA"
n4b marker --file $MARK --steps $STEPSF --rehearsal $REH $MRULO >> $CLOG 2>&1 || stop 3 "the marker $MARK could not be written"
G2END="G2 (parity passed)"; [ $P12RULED = no ] || G2END="G2 ($P12TXT; the exports wait for the Owner)"
hb "$N: done: F2, G1, $G2END, G3$([ $REH = yes ] && echo ', REHEARSAL'); marker $MARK"
status DONE no "$N done: F2, G1, G2, G3${P12TXT:+ ($P12TXT)}; marker $MARK"
say "done: F2, G1, G2, G3${P12TXT:+ ($P12TXT)}; ledger rows in $(tilde $LEDGER); marker $MARK"
exit 0
