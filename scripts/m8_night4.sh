#!/bin/bash
# M8 (KAF-5) B216: night 4's chain: ONE SFT arm, continued from night 3's half-way stop (step 13) to the end of the epoch (step 27).
# Freeze 4.1: H-28 (steps 27, stop_after_steps 13), P-40, P-41 ("the same config without the key resumes to `steps` with the same
# hash"), P-86 option A (W91 (1): "the winner continues to the end of the epoch"). The arm is the Owner's choice (LoRA unless a
# challenger wins, freeze 1.1), so it is a required first argument with no default. Built and rehearsed with stubs (B216); nothing
# here starts by itself. The launch is the conductor's, through work/m8/night4/launch_2000.sh <arm>.
#
#   scripts/m8_night4.sh <lora|dora|top8> [--start-at HH:MM] [--night-start HH:MM] [--dry-run | --prepare]
#
# The config: work/m8/sft/cfg_<arm>_full.yaml, night 3's cfg_<arm>.yaml without its `stop_after_steps: 13` line (under a three-line
# comment header); the same run_dir. It is written once (by --prepare or at the first start) and never overwritten: an existing file
# that differs from that text is refused. The trainer's own resume does the rest:
#   work/m8/venv/bin/python scripts/m8_train.py --config work/m8/sft/cfg_<arm>_full.yaml
# finds the newest valid checkpoint in run_dir/ckpt (step 13) and runs steps 14 to 27 on the same schedule, data order and seed,
# then writes run_dir/adapter/ and run_dir/train.done. It runs under scripts/run_guarded.py, never with --allow-sparse-saves.
#
# Before the start (exit 2 when one fails; nothing is started):
#   arm         lora, dora or top8, the first argument (missing or unknown: exit 2)
#   config      m8_train.config_sha of the continuation config equals the arm's hash in work/m8/sft/night3_record.json and in
#               run_dir/stop_after.done; night 3's config file still has the sha256 the record holds; stop_after_steps is not set,
#               the run_dir is night 3's, steps 27, save_every_steps 1, and no other value differs from night 3's config; the rows
#               file has the record's sha256 (and H-17's in a real run)
#   inputs      run_dir/stop_after.done and run_dir/adapter_step_13/adapters.safetensors exist, train.done does not, and the newest
#               checkpoint is step 13 or later (the trainer resumes from ckpt/, not from adapter_step_13/; keep_last 2 prunes
#               ckpt/step_13 after step 15, so a rerun after a cutoff passes with any newest step from 13 on)
#               when train.done exists already: the run is skipped and only the sanity checks run
#   cutoff      07:55 up to --night-start (default 20:00, W98) is closed (night 2's cutoff-check; exit 5 here)
#   others      no other guarded job, trainer, teacher or generation job runs (waits 60 min, then refuses; night 3's rule)
#   train-gate  night 3's, unchanged: no active or waiting request on the model server (waits 10 min, then refuses; W2);
#               memory_pressure free minus the size of every loaded model at least 150 GiB (ruled, freeze 7.1; night 3's lib still
#               prints its stale word PROPOSED); swap under 1 GB. This chain loads and unloads no model and sends no oMLX request.
#   lock        work/m8/sft/night4.lock: one night-4 chain at a time, whatever the arm (a stale lock of a dead pid is replaced)
# After the run (exit 3 when one fails): train.done and run_dir/adapter/{adapters.safetensors,adapter_config.json} exist; every loss
# in the arm's log is finite, steps 14 to 27 are each logged and the last step line is 27; the config hash still equals the record's,
# stop_after.done's and train.done's.
#
# Cutoff during the run: at 07:55 SIGTERM goes to the running GUARD (never the trainer, never kill -9); the chain logs the step
# reached (the newest checkpoint) and exits 5; a rerun resumes. The guard's own SIGKILL follows 30 s after its SIGTERM: at most the
# step in progress is lost (save_every_steps 1).
#
# Exit codes: 0 done (marker work/m8/sft/night4_<arm>.done)   1 the run failed twice, or the guard was stopped from outside
#   2 refused (arguments, config, inputs, a gate, the lock, a trainer refusal): nothing was started   3 a sanity check failed
#   5 the 07:55 cutoff; rerun to resume   143 the chain was signalled
#
# Records: one runs/m8/STUDIO_HOURS.md row per session, in night 3's format (night 2's `ledger`):
#   "night 4 SFT arm <arm> continuation to step 27, line E (B216) (B216, rc N)"; HEARTBEAT lines at the start, at the run's start,
#   at every stop and at the end; runs/v3/status.json as night 3 writes it (RUNNING, STOPPED, DONE); the marker. STATE.md is not
#   written (freeze 7.1, ruling 4).
#
# Launch (the conductor; W98: the night starts at 20:00): through the launcher, which execs, from the repository root,
#   scripts/m8_night4.sh <arm> --night-start 20:00 --start-at 20:00 >> runs/m8/logs/m8_night4.out 2>&1
# Without --start-at, a start before 20:00 exits 5 at the first gate's cutoff check (night 3's header says the same).
# --dry-run prints the plan and runs the config and inputs checks in memory: it reads the configs, night 3's record, the rows and the
#   run dir, and writes nothing. --prepare runs the same checks and writes cfg_<arm>_full.yaml if it is missing; nothing else.
# Rehearsal (tests): --rehearse --work DIR --stub-trainer FILE. DIR is an existing folder outside the repository; the configs, the
#   record and the run dirs are under it (DIR/sft/cfg_<arm>.yaml, DIR/sft/night3_record.json), the stub server status, memory and
#   room are DIR/stub_*.json, and every output is under DIR. Plants as night 3: --plant-other-job, --plant-clock ISO (a frozen
#   clock, default inside the night), --plant-cutoff-after S (the cutoff S seconds into the run).
# The helpers are Python inside this file (below), run as `.venv/bin/python - SUBCOMMAND ...` with their text on stdin; they import
# scripts/m8_night3_lib.py unchanged. The server address and key are read by night 2's lib from OMLX_URL / OMLX_API_KEY or
# ~/.config/kafka-sre-llm/, and never printed.
set -u
cd "$(dirname "$0")/.." || exit 2
USAGE="usage: scripts/m8_night4.sh <lora|dora|top8> [--start-at HH:MM] [--night-start HH:MM] [--dry-run | --prepare] [--rehearse --work DIR --stub-trainer FILE [plants]] (see the header)"
refuse() { echo "REFUSED: $1; nothing started" >&2; exit 2; }
ARM=${1:-}
case "$ARM" in
  lora|dora|top8) shift;;
  '') echo "$USAGE" >&2; refuse "the arm is required (lora, dora or top8; there is no default)";;
  *) echo "$USAGE" >&2; refuse "unknown arm '$ARM': the first argument is the arm, one of lora, dora, top8";;
esac
DRYRUN=no; PREP=no; REH=no; W=; STUBT=; STARTAT=; NIGHTSTART=20:00; P_OTHER=no; P_CLOCK=; P_CUTAFTER=
val() { [ -n "${2:-}" ] || refuse "$1 needs a value"; }
while [ $# -gt 0 ]; do case $1 in
  --dry-run) DRYRUN=yes;; --prepare) PREP=yes;; --rehearse) REH=yes;;
  --work) val "$1" "${2:-}"; W=$2; shift;; --stub-trainer) val "$1" "${2:-}"; STUBT=$2; shift;;
  --start-at) val "$1" "${2:-}"; STARTAT=$2; shift;; --night-start) val "$1" "${2:-}"; NIGHTSTART=$2; shift;;
  --plant-other-job) P_OTHER=yes;; --plant-clock) val "$1" "${2:-}"; P_CLOCK=$2; shift;;
  --plant-cutoff-after) val "$1" "${2:-}"; P_CUTAFTER=$2; shift;;
  --allow-sparse-saves|--allow-sparse-saves=*) refuse "--allow-sparse-saves is never passed by this chain (the guard SIGKILLs 30 s after SIGTERM; save_every_steps stays 1)";;
  lora|dora|top8) refuse "one arm per run (the first argument)";;
  *) echo "$USAGE" >&2; refuse "unknown argument '$1'";;
esac; shift; done
hhmm() { case "$1" in [01][0-9]:[0-5][0-9]|2[0-3]:[0-5][0-9]) return 0;; *) return 1;; esac; }
hhmm "$NIGHTSTART" || refuse "--night-start is HH:MM"
[[ "${NIGHTSTART/:/}" > 0755 ]] || refuse "--night-start must be later than 07:55"
[ -z "$STARTAT" ] || hhmm "$STARTAT" || refuse "--start-at is HH:MM"
[ $DRYRUN = no ] || [ $PREP = no ] || refuse "--dry-run and --prepare do not go together"
case "$W$STUBT" in *[[:space:]]*) refuse "paths take no white space";; esac
if [ $REH = no ]; then
  [ -z "$W$STUBT$P_CLOCK$P_CUTAFTER" ] && [ $P_OTHER = no ] || refuse "--work, --stub-trainer and --plant-* are for rehearsals only (--rehearse)"
else
  [ -n "$W" ] && [ -n "$STUBT" ] || refuse "a rehearsal needs --work DIR and --stub-trainer FILE"
  [ -d "$W" ] || refuse "the rehearsal folder $W does not exist"
  case "$(cd "$W" && pwd -P)/" in "$(pwd -P)/"*) refuse "a rehearsal's --work folder is outside the repository";; esac
  [ -f "$STUBT" ] || refuse "the stub trainer $STUBT does not exist"
fi
export PYTHONUNBUFFERED=1   # the trainer's lines are plain prints: block-buffered into the guard's log they would not appear, and the
                            # guard's --stall-min 30 would kill the run (B197; freeze 7.1, ruling 5). Set for the guard and its child.
N=m8_night4; LIB3=scripts/m8_night3_lib.py; LIB2=scripts/m8_night2_lib.py; PY=.venv/bin/python
STOP_STEP=13; STEPS=27
if [ $REH = no ]; then
  SFT=work/m8/sft; HB=runs/v3/HEARTBEAT.md; STATUSF=runs/v3/status.json; LEDGER=runs/m8/STUDIO_HOURS.md; LOGS=runs/m8/logs
  TRAINPY=work/m8/venv/bin/python; TRAINER=scripts/m8_train.py; EXPECT=--expect-h17-rows; OTHERWAIT=60; GWAIT=; POLL=10
else
  SFT=$W/sft; HB=$W/HEARTBEAT.md; STATUSF=$W/status.json; LEDGER=$W/STUDIO_HOURS.md; LOGS=$W/logs
  TRAINPY=$PY; TRAINER=$STUBT; EXPECT=; OTHERWAIT=0; GWAIT="--wait-min 0"; POLL=0.2
  STUB=$W/stub_status.json; MEMF=$W/stub_mem.json; ROOMF=$W/stub_room.json
  CLOCK=${P_CLOCK:-2026-12-02T21:30:00+01:00}
fi
SRC=$SFT/cfg_$ARM.yaml; CFG=$SFT/cfg_${ARM}_full.yaml; REC=$SFT/night3_record.json
MARK=$SFT/night4_$ARM.done; LOCKF=$SFT/night4.lock; ALOG=$LOGS/${N}_$ARM.log

# ------------------------------------------------------------------------ the helpers (Python, run as `$PY - SUBCOMMAND ...`)
IFS= read -r -d '' N4PY <<'PYEOF'
"""M8 night 4 (B216): the helpers of scripts/m8_night4.sh, kept inside it (the brief allows no new library file) and run as
`.venv/bin/python - SUBCOMMAND ...` from the repository root with this text on stdin. CPU only: no model, no server request (the
server and memory gate is night 3's `train-gate`, which the chain calls itself). scripts/m8_night3_lib.py is imported unchanged; it
brings night 2's lib and the trainer's own config loader and hash (stdlib and yaml, no mlx).

  prep        --arm A --src F --cfg F --record F [--write] [--expect-h17-rows]   the continuation config and the inputs (2 = refused)
  state       --cfg F                         train-done, or `continue N` (N = the newest checkpoint step)
  info        --cfg F --field run_dir|config_sha
  guard-args  --arm A --log F --heartbeat F [--wait-min N]    night 3's guard flags, named m8_night4_<arm>
  others      [--wait-min N]                  no other guarded job, trainer, teacher or generation job (2 = one runs)
  lock        acquire|release --file F --pid P
  watch       --arm A --log F --chain-log F --run-dir D ... -- GUARD CMD   night 3's watch, its lines labelled m8_night4
  check       --arm A --cfg F --log F --record F   the sanity checks after the run (3 = failed)
  marker      --file F --arm A --cfg F --rehearsal yes|no
  status      --file F --arm A --state S --needs-human yes|no --note T
  plan        --arm A --sft-dir D ...         the dry run: the commands, the gates and the paths, then `prep` without --write
"""
import argparse
import datetime as dt
import hashlib
import json
import math
import os
import re
import signal
import subprocess
import sys
import time
from pathlib import Path

sys.path.insert(0, os.path.join(os.getcwd(), "scripts"))
import m8_night3_lib as N3      # noqa: E402  night 3's helpers, unchanged
import yaml                     # noqa: E402

TR = N3.TR                      # scripts/m8_train.py: load_config, config_sha, list_checkpoints
EXIT_REFUSED, EXIT_SANITY, EXIT_CUTOFF = 2, 3, 5
ARMS, STEPS, STOP = N3.ARMS, N3.STEPS, N3.STOP_AFTER       # 27 steps; night 3 stopped each arm after step 13 (H-28)
NAME = "m8_night4"
STOP_LINE = re.compile(r"stop_after_steps\s*:\s*(\S+)\s*(#.*)?")


class Refused(Exception):
    pass


def tilde(s):
    return N3.tilde(s)


def full_text(src_text, arm, src_sha):
    """Night 3's config text without its one top-level `stop_after_steps: 13` line, under a three-line header. Nothing else changes."""
    lines = src_text.splitlines(keepends=True)
    hits = [i for i, l in enumerate(lines) if l.startswith("stop_after_steps")]
    if len(hits) != 1:
        raise Refused(f"cfg_{arm}.yaml has {len(hits)} top-level stop_after_steps lines, not 1")
    m = STOP_LINE.fullmatch(lines[hits[0]].rstrip("\r\n"))
    if not m or m.group(1) != str(STOP):
        raise Refused(f"cfg_{arm}.yaml's line {lines[hits[0]].strip()!r} is not `stop_after_steps: {STOP}`")
    del lines[hits[0]]
    head = (f"# B216 (night 4): written by scripts/m8_night4.sh from cfg_{arm}.yaml (file sha256 {src_sha}); its\n"
            f"# `stop_after_steps: {STOP}` line is the only line left out. stop_after_steps is outside the config hash (P-41), so the hash is\n"
            f"# night 3's; the run_dir is the same; the trainer resumes from its newest checkpoint and runs to step {STEPS} (train.done).\n")
    return head + "".join(lines)


def read_json(p):
    try:
        return json.loads(Path(p).read_text())
    except (OSError, ValueError):
        return None


# ---------------------------------------------------------------- the continuation config and the inputs
def prep(arm, src, dst, recp, write=False, expect_h17=False):
    """-> (lines, state). Every check runs before anything is written; the file is written only with write=True and only when it
    is missing (an existing one must equal the generated text)."""
    src, dst, recp = Path(src), Path(dst), Path(recp)
    try:
        raw = src.read_bytes()
    except OSError as e:
        raise Refused(f"night 3's config {tilde(src)} cannot be read ({type(e).__name__})")
    src_sha = hashlib.sha256(raw).hexdigest()
    rec = read_json(recp)
    r = ((rec or {}).get("arms") or {}).get(arm)
    if not isinstance(r, dict):
        raise Refused(f"night 3's record {tilde(recp)} is missing or has no entry for arm {arm}")
    if r.get("config_file_sha256") != src_sha:
        raise Refused(f"{src.name} has file sha256 {src_sha}, night 3's record {r.get('config_file_sha256')}: night 3's config "
                      "changed after night 3")
    c3 = TR.load_config(str(src))
    if (c3["steps"], c3["stop_after_steps"]) != (STEPS, STOP):
        raise Refused(f"{src.name} has steps {c3['steps']} and stop_after_steps {c3['stop_after_steps']}, not {STEPS} and {STOP} (H-28)")
    text = full_text(raw.decode("utf-8"), arm, src_sha)
    if dst.exists():
        if dst.read_text(encoding="utf-8") != text:
            raise Refused(f"{tilde(dst)} exists and differs from {src.name} without its stop_after_steps line; it is not overwritten")
        how = "exists and equals"
    else:
        how = "written as" if write else "not written (a dry run checks it in memory):"
    c4 = TR.load_config(yaml.safe_load(text))
    if c4["stop_after_steps"] is not None:
        raise Refused("the continuation config sets stop_after_steps")
    if c4["run_dir"] != c3["run_dir"]:
        raise Refused(f"the continuation config's run_dir {c4['run_dir']} is not night 3's {c3['run_dir']}")
    if c4["steps"] != STEPS:
        raise Refused(f"steps is {c4['steps']}, not {STEPS}")
    if c4["save_every_steps"] != 1:
        raise Refused(f"save_every_steps is {c4['save_every_steps']}: the chain never passes --allow-sparse-saves")
    diff = sorted(k for k in set(c3) | set(c4) if k != "stop_after_steps" and c3.get(k) != c4.get(k))
    if diff:
        raise Refused(f"the continuation config differs from {src.name} in {diff}")
    csha = TR.config_sha(c4)
    if csha != r.get("config_sha"):
        raise Refused(f"the config hash {csha} differs from night 3's record ({r.get('config_sha')})")
    rd = Path(c4["run_dir"])
    sa_p = rd / "stop_after.done"
    sa = read_json(sa_p) if sa_p.exists() else None
    if sa_p.exists():
        if sa is None:
            raise Refused(f"{tilde(sa_p)} is not JSON")
        if sa.get("config_sha") != csha:
            raise Refused(f"stop_after.done holds config hash {sa.get('config_sha')}, the continuation config's is {csha}")
        if sa.get("stop_after_steps") != STOP:
            raise Refused(f"stop_after.done says step {sa.get('stop_after_steps')}, not {STOP}")
    try:
        rows_sha = N3.sha_file(c4["data"])
    except OSError as e:
        raise Refused(f"the rows file {tilde(c4['data'])} cannot be read ({type(e).__name__})")
    if rows_sha != (rec or {}).get("rows_sha256"):
        raise Refused(f"the rows file has sha256 {rows_sha}, night 3's record {(rec or {}).get('rows_sha256')}")
    if expect_h17 and rows_sha != N3.ROWS_SHA:
        raise Refused(f"the rows file has sha256 {rows_sha}, H-17's is {N3.ROWS_SHA}")
    if (rd / "train.done").exists():
        state = "train-done"
        inputs = "train.done exists: the run is skipped and only the sanity checks run"
    else:
        if sa is None:
            raise Refused(f"{tilde(sa_p)} is missing: night 3 did not stop this arm at step {STOP}")
        if not (rd / f"adapter_step_{STOP}" / "adapters.safetensors").is_file():
            raise Refused(f"{tilde(rd / f'adapter_step_{STOP}' / 'adapters.safetensors')} is missing")
        n = N3.newest_step(rd)
        if n < STOP:
            raise Refused(f"the newest checkpoint in {tilde(rd / 'ckpt')} is step {n}, before step {STOP}: the trainer would not "
                          "resume from night 3's stop")
        state = f"continue {n}"
        inputs = (f"stop_after.done and adapter_step_{STOP}/ exist, no train.done; the newest checkpoint is step {n}: the trainer "
                  f"resumes there and runs to step {STEPS}")
    if write and not dst.exists():
        tmp = dst.with_name("." + dst.name + ".tmp")
        tmp.write_text(text, encoding="utf-8")
        os.rename(tmp, dst)
    sa_word = " and stop_after.done's" if sa is not None else ""
    lines = [
        f"[prep] arm {arm}: {tilde(dst)} {how} {src.name} (file sha256 {src_sha}, as night 3's record) without its "
        "stop_after_steps line; no other value differs",
        f"[prep] config hash {csha} equals night3_record.json's{sa_word}; steps {STEPS}, save_every_steps 1, stop_after_steps "
        f"not set, run_dir {tilde(rd)} (night 3's)",
        f"[prep] rows {tilde(c4['data'])} sha256 {rows_sha} equals the record's" + (" and H-17's" if expect_h17 else ""),
        f"[prep] inputs: {inputs}",
    ]
    return lines, state


def cmd_prep(a):
    try:
        lines, _ = prep(a.arm, a.src, a.cfg, a.record, a.write, a.expect_h17_rows)
    except (Refused, TR.ConfigError, yaml.YAMLError, UnicodeDecodeError) as e:
        print(f"REFUSED: arm {a.arm}: {tilde(e)}", file=sys.stderr)
        return EXIT_REFUSED
    for l in lines:
        print(l, flush=True)
    return 0


def cmd_state(a):
    rd = Path(TR.load_config(a.cfg)["run_dir"])
    print("train-done" if (rd / "train.done").exists() else f"continue {N3.newest_step(rd)}")
    return 0


def cmd_info(a):
    try:
        cfg = TR.load_config(a.cfg)
    except (TR.ConfigError, OSError) as e:
        print(f"REFUSED: {tilde(e)}", file=sys.stderr)
        return EXIT_REFUSED
    print(cfg["run_dir"] if a.field == "run_dir" else TR.config_sha(cfg))
    return 0


# ---------------------------------------------------------------- the guard's flags, our own jobs, the lock
def guard_args(arm, log, hb, wait_min=None):
    """Night 3's flags (one source: m8_night3_lib.guard_args), with the guard named m8_night4_<arm>."""
    g = N3.guard_args(arm, log, hb, wait_min)
    g[g.index("--name") + 1] = f"{NAME}_{arm}"
    return g


def cmd_guard_args(a):
    print(" ".join(guard_args(a.arm, a.log, a.heartbeat, a.wait_min)))
    return 0


def other_jobs(a):
    if a.stub_others is not None:
        return [l for l in a.stub_others.split(";") if l]
    r = subprocess.run(["pgrep", "-fl", N3.OTHER_JOB_PATTERN], capture_output=True, text=True, timeout=30)
    mine = {str(os.getpid()), str(os.getppid())}
    return [tilde(l)[:120] for l in r.stdout.splitlines() if l.split(None, 1)[0] not in mine and NAME not in l]


def cmd_others(a):
    """Night 3's rule: no guarded job, trainer, teacher or generation job beside the run; waits --wait-min (a line per minute), then
    refuses. A stub (--stub-others 'a;b') plants the list."""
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
                    print(f"REFUSED: another night 4 chain runs (pid {old}, lock {tilde(f)}); nothing started", file=sys.stderr)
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


# ---------------------------------------------------------------- the run (night 3's watch, its lines labelled m8_night4)
def cmd_watch(a):
    """Runs the guard (the command after `--`) as a child; every `step N/M loss` and `checkpoint saved` line the trainer writes in
    --log is repeated in --chain-log with the arm's name. At the cutoff (the clock, or --plant-cutoff-after S in a rehearsal) SIGTERM
    goes to the GUARD, never the trainer, and never SIGKILL. The step reached is read from the newest checkpoint. A SIGTERM or SIGINT
    to this process is forwarded the same way. Exit: the guard's code, 5 when the cutoff stopped it, 143 when this was signalled.
    The logic is m8_night3_lib.cmd_watch's; only the label differs."""
    N3.FAKE_NOW = a.fake_now
    cmd = a.cmd[1:] if a.cmd[:1] == ["--"] else a.cmd
    if not cmd:
        print("watch: no command", file=sys.stderr)
        return EXIT_REFUSED
    chain_log = Path(a.chain_log)
    state = {"signalled": False}

    def say(msg):
        line = f"[{NAME} {dt.datetime.now():%H:%M:%S}] arm {a.arm}: {msg}"      # the real clock, also in a rehearsal
        print(line, flush=True)
        with chain_log.open("a") as fh:
            fh.write(line + "\n")

    log = Path(a.log)
    log.parent.mkdir(parents=True, exist_ok=True)
    pos = log.stat().st_size if log.exists() else 0       # an earlier session's lines are not repeated
    child = subprocess.Popen(cmd)
    say(f"guard pid {child.pid} started (log {tilde(log)})")

    def on_signal(signum, _f):
        state["signalled"] = True

    signal.signal(signal.SIGTERM, on_signal)
    signal.signal(signal.SIGINT, on_signal)

    def drain():
        nonlocal pos
        if not log.exists():
            return
        with log.open("rb") as fh:
            fh.seek(pos)
            chunk = fh.read()
        if not chunk:
            return
        cut = chunk.rfind(b"\n") + 1            # whole lines only
        pos += cut
        for line in chunk[:cut].decode("utf-8", "replace").splitlines():
            if N3.ARM_LOG_STEP.match(line) or line.startswith(("checkpoint saved", "resumed from", "SIGTERM", "stopped after",
                                                              "REFUSED", "GUARD:", "done:")):
                say(line.replace(os.path.expanduser("~"), "~")[:300])

    t0 = time.monotonic()
    sent = None
    while child.poll() is None:
        drain()
        reason = None
        if state["signalled"]:
            reason = "this chain was signalled"
        elif a.plant_cutoff_after is not None:
            if time.monotonic() - t0 >= a.plant_cutoff_after:
                reason = "the planted cutoff"
        elif N3.blocked(N3.now(), a.night_start):
            reason = "the 07:55 cutoff"
        if reason and sent is None:
            sent = reason
            say(f"{reason}: SIGTERM to the guard (pid {child.pid}); the trainer is not signalled by this chain; step reached so far: "
                f"{N3.newest_step(a.run_dir)}")
            child.send_signal(signal.SIGTERM)
        time.sleep(a.poll)
    rc = child.wait()
    drain()
    say(f"guard exited {rc}; newest checkpoint: step {N3.newest_step(a.run_dir)}")
    if state["signalled"]:
        return 143
    if sent:
        return EXIT_CUTOFF
    return rc


# ---------------------------------------------------------------- the sanity checks after the run
def check(arm, cfg_path, log, record):
    """-> (failures, the last step line, train.done). Empty failures = sane."""
    bad = []
    cfg = TR.load_config(cfg_path)
    if cfg["stop_after_steps"] is not None:
        bad.append("the config sets stop_after_steps")
    rd = Path(cfg["run_dir"])
    csha = TR.config_sha(cfg)
    rsha = (((read_json(record) or {}).get("arms") or {}).get(arm) or {}).get("config_sha")
    if rsha != csha:
        bad.append(f"the config hash {csha} differs from night 3's record ({rsha})")
    sa = read_json(rd / "stop_after.done")
    if sa is None:
        bad.append("stop_after.done is missing or not JSON")
    elif sa.get("config_sha") != csha:
        bad.append(f"stop_after.done holds config hash {sa.get('config_sha')}, the config's is {csha}")
    td = read_json(rd / "train.done")
    if td is None:
        bad.append("train.done is missing or not JSON")
    else:
        if td.get("config_sha") != csha:
            bad.append(f"train.done holds config hash {td.get('config_sha')}, the config's is {csha}")
        if td.get("steps") != STEPS:
            bad.append(f"train.done says steps {td.get('steps')}, not {STEPS}")
    for f in ("adapters.safetensors", "adapter_config.json"):
        if not (rd / "adapter" / f).is_file():
            bad.append(f"adapter/{f} (the final adapter) is missing")
    last = None
    if not Path(log).is_file():
        bad.append(f"the run's log {tilde(log)} is missing, so its losses cannot be checked")
    else:
        ls = N3.last_losses(log)
        if not ls:
            bad.append("the log has no step line")
        else:
            nonfinite = []
            for s, v in ls:
                try:
                    ok = math.isfinite(float(v))
                except ValueError:
                    ok = False
                if not ok:
                    nonfinite.append(s)
            if nonfinite:
                bad.append(f"non-finite loss at step(s) {', '.join(str(s) for s in nonfinite[:5])}")
            missing = sorted(set(range(STOP + 1, STEPS + 1)) - {s for s, _ in ls})
            if missing:
                bad.append(f"no step line for step(s) {', '.join(str(s) for s in missing[:5])}")
            if ls[-1][0] != STEPS:
                bad.append(f"the log's last step line is step {ls[-1][0]}, not {STEPS}")
            last = ls[-1]
    return bad, last, td


def cmd_check(a):
    try:
        bad, last, td = check(a.arm, a.cfg, a.log, a.record)
    except (TR.ConfigError, OSError, ValueError) as e:
        print(f"SANITY FAILED: {tilde(e)}", file=sys.stderr)
        return EXIT_SANITY
    if bad:
        print("SANITY FAILED: " + "; ".join(bad), file=sys.stderr)
        return EXIT_SANITY
    print(f"[sanity] train.done and adapter/ exist; steps {STOP + 1} to {STEPS} logged, every loss finite, step {last[0]} loss "
          f"{last[1]}; the config hash equals night 3's record, stop_after.done and train.done; train.done peak_mem_gb "
          f"{td.get('peak_mem_gb')} over {td.get('sessions')} session(s)", flush=True)
    return 0


# ---------------------------------------------------------------- the marker and status.json
def atomic_json(path, obj):
    f = Path(path)
    f.parent.mkdir(parents=True, exist_ok=True)
    tmp = f.with_name("." + f.name + ".tmp")
    tmp.write_text(json.dumps(obj, indent=1, sort_keys=True))
    os.rename(tmp, f)


def cmd_marker(a):
    cfg = TR.load_config(a.cfg)
    rd = Path(cfg["run_dir"])
    td = read_json(rd / "train.done") or {}
    atomic_json(a.file, {"done": True, "finished": N3.iso(), "arm": a.arm, "rehearsal": a.rehearsal, "config": a.cfg,
                         "config_sha": TR.config_sha(cfg), "steps": td.get("steps"), "weights_sha256": td.get("weights_sha256"),
                         "train_done_sha256": N3.sha_file(rd / "train.done")})
    print(f"[marker] {tilde(a.file)}")
    return 0


def cmd_status(a):
    atomic_json(a.file, {"ts": N3.iso(), "phase": f"M8 night 4: SFT arm {a.arm} continued to step {STEPS} (scripts/m8_night4.sh)",
                         "kind": "job", "state": a.state, "needs_human": a.needs_human == "yes", "note": a.note})
    return 0


# ---------------------------------------------------------------- the plan (the dry run)
def cmd_plan(a):
    sft, arm = Path(a.sft_dir), a.arm
    src, cfg, rec = sft / f"cfg_{arm}.yaml", sft / f"cfg_{arm}_full.yaml", sft / "night3_record.json"
    logs, hb, st, led = "runs/m8/logs", "runs/v3/HEARTBEAT.md", "runs/v3/status.json", "runs/m8/STUDIO_HOURS.md"
    py, tpy = ".venv/bin/python", "work/m8/venv/bin/python"
    alog = f"{logs}/{NAME}_{arm}.log"
    try:
        rd = TR.load_config(str(src))["run_dir"]
    except (TR.ConfigError, OSError):
        rd = "<run_dir of cfg_%s.yaml>" % arm

    def p(s):
        print("[plan] " + s)
    p(f"M8 night 4: SFT arm {arm} continued from night 3's stop at step {STOP} to step {STEPS} (nothing is run and nothing is "
      "written; the configs, night 3's record, the rows and the run dir are read)")
    p("environment: PYTHONUNBUFFERED=1 is exported by the chain (the trainer's step lines are plain prints; without it the log would "
      f"not grow and the guard's --stall-min {N3.STALL_MIN} would kill the run)")
    p(f"window: from {a.night_start} (--night-start) to the 07:55 cutoff; at the cutoff SIGTERM goes to the running guard, never the "
      "trainer, never SIGKILL; chain exit 5; a rerun resumes from the newest checkpoint")
    p("start: " + (f"--start-at {a.start_at} waits for {a.start_at} (night 2's rule: within 10 h after it, it starts at once)"
                   if a.start_at else f"no --start-at: a start before {a.night_start} exits 5 at the first gate's cutoff check"))
    p(f"lock: {sft / 'night4.lock'} (one night-4 chain at a time, whatever the arm); marker: {sft / f'night4_{arm}.done'} (when it "
      "exists the chain does nothing)")
    p(f"config: {cfg} = {src.name} without its stop_after_steps line (written once, at the first start or by --prepare; never "
      "overwritten; an existing file that differs is refused)")
    p(f"before the start (exit 2): the config hash equals {rec.name}'s and stop_after.done's; {src.name}'s sha256 equals the record's; "
      f"stop_after_steps not set, the same run_dir, steps {STEPS}, save_every_steps 1; the rows sha256 equals the record's; "
      f"stop_after.done and adapter_step_{STOP}/ exist, no train.done, the newest checkpoint is step {STOP} or later "
      "(train.done: the run is skipped, the sanity checks run)")
    p(f"preflight, real run only (tokenizer only): {tpy} scripts/m8_train.py --config {cfg} --rows-only")
    p("gates before the run (and again before the one retry), in this order:")
    p(f"  1 cutoff: {py} scripts/m8_night2_lib.py cutoff-check --night-start {a.night_start}   (exit 5 when closed)")
    p(f"  2 our own jobs: {py} - others --wait-min {a.others_wait_min:g}   (no guarded job, trainer, teacher or generation job; waits, "
      "then exit 2)")
    p(f"  3 server and memory: {py} scripts/m8_night3_lib.py train-gate   (no active or waiting request: polls 20 x 30 s, then exit "
      f"2; room = memory_pressure free - sizes of ALL loaded models >= {N3.TRAIN_NEED_FREE_GIB:.0f} GiB, ruled in freeze 7.1 (night "
      "3's lib still prints its stale word PROPOSED); swap < 1 GB; an unknown size or unreadable figure: exit 2)")
    p("the chain loads and unloads no model on the server and sends no request to it")
    p(f"command: {py} - watch --arm {arm} --log {alog} --chain-log {logs}/{NAME}.log --run-dir {rd} --night-start {a.night_start} "
      f"-- {py} scripts/run_guarded.py {' '.join(guard_args(arm, alog, hb))} -- {' '.join(N3.trainer_cmd(tpy, 'scripts/m8_train.py', cfg))}")
    p(f"after it (exit 3): train.done and adapter/ exist; every loss in {alog} finite, steps {STOP + 1} to {STEPS} logged, the last "
      f"{STEPS}; the config hash equals the record's, stop_after.done's and train.done's; then {sft / f'night4_{arm}.done'}, a "
      f"HEARTBEAT line ({hb}) and {st} DONE")
    p(f"ledger: one row per session in {led}: 'night 4 SFT arm {arm} continuation to step {STEPS}, line E (B216) (B216, rc N)'")
    p(f"logs: chain {logs}/{NAME}.log, run {alog}, cutoff note {logs}/{NAME}_cutoff.out, rows check {logs}/{NAME}_rows_{arm}.log")
    p("a failure (exit 1 or 75) is tried once more after its gates (it resumes from its checkpoint); trainer exit 2 is not retried")
    p("the chain never passes --allow-sparse-saves, and refuses it as an argument")
    p("the checks, now, in memory:")
    try:
        lines, _ = prep(arm, src, cfg, rec, write=False, expect_h17=a.expect_h17_rows)
    except (Refused, TR.ConfigError, yaml.YAMLError, UnicodeDecodeError) as e:
        print(f"REFUSED: arm {arm}: {tilde(e)}", file=sys.stderr)
        return EXIT_REFUSED
    for l in lines:
        print(l)
    return 0


# ---------------------------------------------------------------- the parser
def build_parser():
    ap = argparse.ArgumentParser(prog="m8_night4 helpers", description="M8 night 4's helpers (B216)")
    sub = ap.add_subparsers(dest="cmd", required=True)

    def add(name, fn):
        p = sub.add_parser(name)
        p.set_defaults(fn=fn)
        return p

    p = add("prep", cmd_prep)
    p.add_argument("--arm", required=True, choices=ARMS)
    p.add_argument("--src", required=True)
    p.add_argument("--cfg", required=True)
    p.add_argument("--record", required=True)
    p.add_argument("--write", action="store_true")
    p.add_argument("--expect-h17-rows", action="store_true")
    p = add("state", cmd_state)
    p.add_argument("--cfg", required=True)
    p = add("info", cmd_info)
    p.add_argument("--cfg", required=True)
    p.add_argument("--field", required=True, choices=("run_dir", "config_sha"))
    p = add("guard-args", cmd_guard_args)
    p.add_argument("--arm", required=True, choices=ARMS)
    p.add_argument("--log", required=True)
    p.add_argument("--heartbeat", required=True)
    p.add_argument("--wait-min", type=float, default=None)
    p = add("others", cmd_others)
    p.add_argument("--wait-min", type=float, default=60.0)
    p.add_argument("--stub-others", default=None)
    p.add_argument("--no-sleep", action="store_true")
    p = add("lock", cmd_lock)
    p.add_argument("action", choices=("acquire", "release"))
    p.add_argument("--file", required=True)
    p.add_argument("--pid", type=int, required=True)
    p = add("watch", cmd_watch)
    p.add_argument("--arm", required=True, choices=ARMS)
    p.add_argument("--log", required=True)
    p.add_argument("--chain-log", required=True)
    p.add_argument("--run-dir", required=True)
    p.add_argument("--night-start", default="20:00")
    p.add_argument("--poll", type=float, default=10.0)
    p.add_argument("--plant-cutoff-after", type=float, default=None)
    p.add_argument("--fake-now", default=None)
    p.add_argument("cmd", nargs=argparse.REMAINDER)
    p = add("check", cmd_check)
    p.add_argument("--arm", required=True, choices=ARMS)
    p.add_argument("--cfg", required=True)
    p.add_argument("--log", required=True)
    p.add_argument("--record", required=True)
    p = add("marker", cmd_marker)
    p.add_argument("--file", required=True)
    p.add_argument("--arm", required=True, choices=ARMS)
    p.add_argument("--cfg", required=True)
    p.add_argument("--rehearsal", required=True, choices=("yes", "no"))
    p = add("status", cmd_status)
    p.add_argument("--file", required=True)
    p.add_argument("--arm", required=True, choices=ARMS)
    p.add_argument("--state", required=True)
    p.add_argument("--needs-human", default="no")
    p.add_argument("--note", required=True)
    p = add("plan", cmd_plan)
    p.add_argument("--arm", required=True, choices=ARMS)
    p.add_argument("--sft-dir", default="work/m8/sft")
    p.add_argument("--night-start", default="20:00")
    p.add_argument("--start-at", default="")
    p.add_argument("--others-wait-min", type=float, default=60.0)
    p.add_argument("--expect-h17-rows", action="store_true")
    return ap


if __name__ == "__main__":
    args = build_parser().parse_args(sys.argv[1:])
    sys.exit(args.fn(args))
PYEOF
n4() { $PY - "$@" <<<"$N4PY"; }

# ------------------------------------------------------------------------ the dry run and --prepare: nothing else runs
if [ $DRYRUN = yes ]; then
  n4 plan --arm $ARM --sft-dir $SFT --night-start $NIGHTSTART --start-at "$STARTAT" --others-wait-min $OTHERWAIT $EXPECT; exit $?
fi
if [ $PREP = yes ]; then
  n4 prep --arm $ARM --src $SRC --cfg $CFG --record $REC --write $EXPECT; exit $?
fi

# ------------------------------------------------------------------------ the chain
tilde() { printf '%s' "${1//$HOME/~}"; }
simopt() { [ $REH = yes ] && echo "--stub-status $STUB --stub-mem $MEMF --stub-room $ROOMF --no-sleep" || true; }
hb() { mkdir -p "$(dirname "$HB")"; printf '\n### %s — %s\nneeds_human: %s\n' "$(date +%Y-%m-%dT%H:%M:%S%z)" "$1" "${2:-no}" >> "$HB"; }
status() { n4 status --file $STATUSF --arm $ARM --state "$1" --needs-human "$2" --note "$3"; }   # STATE NEEDS_HUMAN NOTE
iso() { date +%Y-%m-%dT%H:%M:%S%z; }
say() { echo "[$N $(date +%H:%M:%S)] $*" | tee -a $LOGS/$N.log; }
for f in $PY $TRAINPY $TRAINER scripts/run_guarded.py $LIB3 $LIB2 scripts/m8_train.py $SRC $REC; do
  [ -s "$f" ] || refuse "input $f is missing or empty"; done
mkdir -p $LOGS
HAVELOCK=no; LP_WHAT=; LP_T0=; WPID=; SIGNALED=no
n4 lock acquire --file $LOCKF --pid $$ || exit 2
HAVELOCK=yes
ledger_begin() { LP_WHAT=$1; LP_T0=$(iso); }
ledger_end() { [ -n "$LP_WHAT" ] || return 0; w=$LP_WHAT; LP_WHAT=; $PY $LIB2 ledger --file $LEDGER --what "$w$1" --start "$LP_T0" --end "$(iso)" >> $LOGS/$N.log 2>&1 || true; }
on_exit() { rc=$?; trap - EXIT
  [ -z "$LP_WHAT" ] || ledger_end " (B216: the session did not finish, chain exit $rc)"
  [ $SIGNALED = no ] || hb "$N: stopped by a signal (exit $rc)"
  [ $HAVELOCK = no ] || n4 lock release --file $LOCKF --pid $$
  exit $rc; }
trap on_exit EXIT
trap 'SIGNALED=yes; if [ -n "$WPID" ]; then kill -TERM $WPID 2>/dev/null; else exit 143; fi' TERM
trap 'SIGNALED=yes; if [ -n "$WPID" ]; then kill -TERM $WPID 2>/dev/null; else exit 130; fi' INT
stop() { # CODE MESSAGE
  say "$2"; hb "$N: $2" $([ "$1" = 5 ] && echo no || echo yes)
  status STOPPED $([ "$1" = 5 ] && echo no || echo yes) "$N: $2"
  echo "$2" >> $LOGS/$N.failed; exit $1; }

if [ $REH = yes ]; then   # stub server status, memory and room, unless the test wrote them
  [ -e $STUB ] || $PY $LIB2 stub-status init --file $STUB
  [ -e $ROOMF ] || echo '{"memsize_gib": 512, "cap_gib": 432.3, "model_gib": {}}' > $ROOMF
  [ -e $MEMF ] || echo '{"free_gib": 480, "swap_gb": 0.2}' > $MEMF
fi
if [ -f $LOGS/$N.failed ]; then echo "rerun after a stop; the earlier stop was: $(tail -n 1 $LOGS/$N.failed)"; rm -f $LOGS/$N.failed; fi
if [ -f $MARK ]; then say "night4_$ARM.done exists: nothing to do"; exit 0; fi
n4 prep --arm $ARM --src $SRC --cfg $CFG --record $REC --write $EXPECT | tee -a $LOGS/$N.log; rc=${PIPESTATUS[0]}
[ $rc = 0 ] || stop 2 "arm $ARM: the continuation config or night 3's outputs are refused (see above); nothing was started"
if [ -n "$STARTAT" ]; then
  if [ $REH = yes ]; then $PY $LIB2 start-at --at "$STARTAT" --fake-now "$CLOCK" --no-sleep || refuse "--start-at"
  else $PY $LIB2 start-at --at "$STARTAT" || refuse "--start-at is HH:MM"; fi
fi
status RUNNING no "$N running: arm $ARM to step $STEPS; marker $MARK"
hb "$N: started (SFT arm $ARM continued from step $STOP_STEP to step $STEPS$([ $REH = yes ] && echo ', REHEARSAL'))"
if [ $REH = no ]; then   # the rows and the config through the trainer's own loader, tokenizer only (a few seconds)
  $TRAINPY $TRAINER --config $CFG --rows-only > $LOGS/${N}_rows_$ARM.log 2>&1 \
    || { tail -3 $LOGS/${N}_rows_$ARM.log; stop 2 "the trainer's --rows-only check of $(basename $CFG) failed (see $LOGS/${N}_rows_$ARM.log)"; }
  say "rows check $ARM: $(grep '^rows ok' $LOGS/${N}_rows_$ARM.log | head -1)"
fi
RD=$(n4 info --cfg $CFG --field run_dir) || stop 2 "$(basename $CFG) is refused by the trainer's loader"
CSHA=$(n4 info --cfg $CFG --field config_sha) || stop 2 "$(basename $CFG) is refused by the trainer's loader"
GARGS=$(n4 guard-args --arm $ARM --log $ALOG --heartbeat $HB $GWAIT) || stop 2 "the guard's flags could not be built"

cutoff() { # exit 5 here when new work is not allowed now
  if [ $REH = yes ]; then $PY $LIB2 cutoff-check --night-start $NIGHTSTART --fake-now "$CLOCK" > $LOGS/${N}_cutoff.out 2>&1
  else $PY $LIB2 cutoff-check --night-start $NIGHTSTART > $LOGS/${N}_cutoff.out 2>&1; fi
  c=$?; [ $c = 0 ] || stop $([ $c = 5 ] && echo 5 || echo 1) "cutoff: $(cat $LOGS/${N}_cutoff.out)"; }
others_check() {   # a rehearsal plants the list of other jobs (--plant-other-job); the real check reads the process table
  if [ $REH = yes ]; then so=; [ $P_OTHER = no ] || so="planted guarded job"; n4 others --wait-min 0 --no-sleep --stub-others "$so"
  else n4 others --wait-min $OTHERWAIT; fi; }
gates() { # before the run, and before the one retry
  cutoff
  others_check | tee -a $LOGS/$N.log; [ ${PIPESTATUS[0]} = 0 ] \
    || stop 2 "another job runs (see above): this chain does not start next to it; nothing was started"
  $PY $LIB3 train-gate $(simopt) | tee -a $LOGS/$N.log; [ ${PIPESTATUS[0]} = 0 ] \
    || stop 2 "the server or the memory is not free for training (see above; the room figure is 150 GiB, ruled in freeze 7.1); nothing was started"; }
sanity() {
  n4 check --arm $ARM --cfg $CFG --log $ALOG --record $REC | tee -a $LOGS/$N.log
  [ ${PIPESTATUS[0]} = 0 ] || stop 3 "arm $ARM: a sanity check failed (see above); the chain stops, the Owner decides"; }
finish() {
  n4 marker --file $MARK --arm $ARM --cfg $CFG --rehearsal $REH >> $LOGS/$N.log 2>&1 || stop 3 "the marker $MARK could not be written"
  hb "$N: done: arm $ARM has train.done and adapter/ at step $STEPS (sanity checks passed)$([ $REH = yes ] && echo ', REHEARSAL'); marker $MARK"
  status DONE no "$N done: arm $ARM to step $STEPS; marker $MARK"
  say "done: arm $ARM continued to step $STEPS; train.done and adapter/ in $(tilde $RD); one ledger row per session in $(tilde $LEDGER) (line E)"
  exit 0; }

st=$(n4 state --cfg $CFG) || stop 2 "$(basename $CFG): state unreadable"
if [ "$st" = train-done ]; then say "arm $ARM: train.done exists: the run is skipped; its sanity checks run"; sanity; finish; fi
attempt=1
while :; do
  gates
  say "arm $ARM: starting ($st; attempt $attempt)"
  hb "$N: arm $ARM starting ($st, attempt $attempt; to step $STEPS; config hash $CSHA)"
  ledger_begin "night 4 SFT arm $ARM continuation to step $STEPS, line E (B216)"
  WCLK=; [ $REH = no ] || WCLK="--fake-now $CLOCK$([ -n "$P_CUTAFTER" ] && echo " --plant-cutoff-after $P_CUTAFTER")"
  ( exec $PY - watch --arm $ARM --log $ALOG --chain-log $LOGS/$N.log --run-dir $RD --night-start $NIGHTSTART --poll $POLL $WCLK \
      -- $PY scripts/run_guarded.py $GARGS -- $TRAINPY $TRAINER --config $CFG <<<"$N4PY" ) &
  WPID=$!; wait $WPID; rc=$?
  while [ $rc -gt 128 ] && kill -0 $WPID 2>/dev/null; do wait $WPID; rc=$?; done
  WPID=
  reached=$(n4 state --cfg $CFG 2>/dev/null || echo "?"); reached=${reached#continue }
  case $rc in
    0) ledger_end " (B216, rc 0)"; sanity; say "arm $ARM done"; finish;;
    5) ledger_end " (B216, rc 5: the 07:55 cutoff)"
       stop 5 "STOPPED at the 07:55 cutoff during arm $ARM: SIGTERM went to the guard, step reached: $reached; the next run resumes";;
    143) ledger_end " (B216, stopped by a signal)"; exit 143;;
    2) ledger_end " (B216, rc 2)"; stop 2 "arm $ARM: the trainer refused its config or rows (exit 2; see $ALOG)";;
    130) ledger_end " (B216, rc 130)"; stop 1 "arm $ARM: the guard was stopped by a signal from outside (step reached: $reached; a rerun resumes)";;
    *) ledger_end " (B216, rc $rc)"
       if [ $attempt = 1 ]; then
         say "arm $ARM: exit $rc (log $ALOG; step reached: $reached): the run is tried once more after its gates; it resumes from its checkpoint"
         attempt=2; st=$(n4 state --cfg $CFG); continue
       fi
       stop 1 "arm $ARM failed twice (exit $rc; see $ALOG; step reached: $reached); a rerun resumes";;
  esac
done
