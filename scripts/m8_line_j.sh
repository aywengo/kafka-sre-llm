#!/bin/bash
# M8 (KAF-5) B231: line J's chain, Q4's answers (freeze 1.0, 1.2, 5, 6.1; fit plan line J: 500 BF16, 500 4-bit and 100 baseline
# answers). Every arm is one scripts/m8_gen.py answer run (unchanged), resumable by id, with its own done file:
#   JR  the rows (CPU; no ledger row, D2): scripts/m8_build_rows.py --prompts-only --terms-file work/m8/terms_eval/terms.jsonl (H-32,
#       pinned) on eval/m8/judged/items.jsonl (pinned), once, into work/m8/line_j/rows/ (judged_rows.jsonl, baseline_rows.jsonl with
#       the 100 rows of eval/m8/judged/baseline_ids.txt byte for byte, rows.json); a later night checks them and never rebuilds them.
#   J0  baseline   RE's served 4-bit build (P-11: mlx-community/gemma-4-31b-it-4bit at 696d436c, read only from the model server's
#                  folder; tree hash 6e2d641e..., B199 and B211), the 100 baseline cases (H-05). Needs nothing of line I.
#   J1  dpo_bf16   line I's fused DPO checkpoint      work/m8/fused/dpo_e<E>        (marker work/m8/fused/dpo_e<E>.done)
#   J2  ctl_bf16   line I's fused matched control     work/m8/fused/ctl_e<E>        (marker .../ctl_e<E>.done)
#   J3  dpo_4bit   line I's PTQ-4 export of DPO       work/m8/exports/dpo_e<E>-4bit (marker .../dpo_e<E>-4bit.done)
#   J4  ctl_4bit   line I's PTQ-4 export of control   work/m8/exports/ctl_e<E>-4bit (marker .../ctl_e<E>-4bit.done)
#   The order is J0 to J4: sections 5 and 6.1 fix the batch, backend and precision path within a pair (P-71, P-84), not interleaving.
#   Each model is pinned by night 2's tree hash: --pin STEP=HASH (B230's report), else the `tree_hash` of line I's marker; the live
#   folder must match before and after every run. A missing marker or folder: "not started", exit 4 (J0 runs first anyway); a pin
#   that differs: refused, exit 6. --model STEP=DIR and --marker STEP=FILE replace line I's default names.
#   B232: J1 to J4 also need line I's work/m8/line_i_e<E>.done, whose line_j_arms must name the arm as ready (DPO-BF16, control-BF16,
#   DPO-4, control-4). Without that file: "not started", exit 4, as for a missing marker (J0 runs first anyway). An arm it does not
#   name as ready is skipped, not refused: the next arm goes on, and the skip is recorded as "not ready in line I" in steps.jsonl,
#   HEARTBEAT and the notice. When an arm was skipped, line_j.done is not written and the chain ends with exit 4 (the conductor
#   decides). The --marker and --pin overrides still apply on top.
# Settings (section 5, the same for every arm): batch 8 (P-84), greedy, RE's max_tokens 2048, thinking off, RE's strip_think, seed 0
# (recorded; greedy uses none). Recorded once per arm in work/m8/line_j/answers/<arm>.meta.json with the model's tree hash, the rows'
# and the case list's sha256 and the code's; a resume with other settings is refused (exit 6), the fields named.
#
#   scripts/m8_line_j.sh --night-start HH:MM [--epochs E] [--pin STEP=HASH ...] [--model STEP=DIR ...] [--marker STEP=FILE ...]
#                        [--cutoff HH:MM] [--start-at HH:MM] [--dry-run | --check-start | --prep-rows]
#
# The cutoff (W105, B231): no new item starts after --cutoff (default 08:30; closed from the cutoff to the night start). Before a run
# the gate exits 5; during a run the watch lets the batch that began before the cutoff finish and then sends SIGTERM to the GUARD
# (never m8_gen, never SIGKILL); the arm's rows stay and the chain exits 5, "resume next night": the same command the next night
# continues the arm by id, with the same settings; rows already written are never regenerated. (This replaces night 5's 07:00 rule
# for this chain: the brief's 08:30 is the bar.)
# Gates before every guarded run (W106: --night-start is the time the chain starts, fixed for the night):
#   cutoff    above (exit 5)
#   others    no other guarded job, trainer, teacher or generation job (waits 60 min, then exit 2)
#   server    night 3's train-gate, unchanged: W2 (another client's active or waiting request is waited out 10 min, then exit 2; no
#             model of another client is ever unloaded by this chain); the memory room before each load (freeze 7.1: every loaded
#             model counts) >= 150 GiB (the ruled figure; the answers peaked at 95.8 GB BF16 and 51.7 GB 4-bit in line F); swap < 1 GB.
#             W84 (another client's idle DeepSeek-V4.1-Flash only, after 10 idle minutes, logged) is the launcher's pre-step.
#             B232, opt-in: --swap-rule stale-ok is passed to every train-gate call (swap of 1 GB or more passes only on two quiet
#             vm_stat reads 30 s apart: Pageouts and Swapouts unchanged, the swap not grown, room >= 150 + 30 GiB); the rule goes
#             into the HEARTBEAT start line and the step records. Without the option (or with strict) the gate is today's.
#   lock      work/m8/line_j/line_j.lock, taken at the start (a live holder: exit 2)
# Each run: scripts/run_guarded.py --stall-min 20 --max-restarts 0 --other-retries 0 (m8_gen prints a line per batch and per item)
# around work/m8/venv/bin/python scripts/m8_gen.py answer --model DIR --base-tokenizer <842da37 snapshot> --input ROWS --out
# work/m8/line_j/answers/<arm>.jsonl --batch 8; a failed run is tried once more after its gates (it resumes by id).
# Exit codes: 0 done (work/m8/line_j/line_j.done)   1 a run failed twice   2 refused at a gate (another job, the server, the memory,
#   the lock): nothing new started; work/m8/line_j/launch.sh retries in 10 minutes   3 a check after a run failed (the model folder
#   changed, repeated or foreign ids)   4 not started: line I's output (or the rows' inputs) missing   5 the cutoff: resume next night
#   6 refused: arguments or inputs (a pin, the rows, the settings on resume; not retried)   143 signalled
# Records: one runs/m8/STUDIO_HOURS.md row per guarded run (night 2's `ledger`; "line J <step> <arm> ... (B231 ...)"); HEARTBEAT lines
# at the start, at each run and at every stop; runs/v3/status.json; work/m8/line_j/steps.jsonl (one line per step end) and
# sessions.jsonl (one line per guarded run); per arm answers/<arm>.meta.json and answers/<arm>.done; the marker line_j.done.
# --dry-run and --check-start print every input, pin, gate, the exact command of each arm and the planned minutes (they write nothing;
# exit 0, or 4 / 6 when J0 or a pin is refused). --prep-rows runs JR only (CPU). Rehearsal (tests): --rehearse --work DIR --stub-bin
# FILE --stub-rows FILE, every path under DIR (scripts/m8_line_j_lib.py Layout), stub server status, memory and room in
# DIR/stub_*.json; plants: --plant-other-job, --plant-clock ISO (the clock at the start), --clock-speed X (the watch's clock runs X
# times faster).
set -u
cd "$(dirname "$0")/.." || exit 6
USAGE="usage: scripts/m8_line_j.sh --night-start HH:MM [--epochs E] [--pin STEP=HASH ...] [--model STEP=DIR ...] [--marker STEP=FILE ...] [--cutoff HH:MM] [--start-at HH:MM] [--swap-rule strict|stale-ok] [--dry-run | --check-start | --prep-rows] [--rehearse --work DIR --stub-bin FILE --stub-rows FILE [plants]] (see the header)"
refuse() { echo "REFUSED: $1; nothing started" >&2; exit 6; }
DRYRUN=no; CHECKONLY=no; PREPONLY=no; REH=no; W=; STUBB=; STUBR=; STARTAT=; NIGHTSTART=; CUT=08:30; EPO=; XARGS=; SWR=
P_OTHER=no; P_CLOCK=; P_SPEED=1
val() { [ -n "${2:-}" ] || refuse "$1 needs a value"; }
while [ $# -gt 0 ]; do case $1 in
  --dry-run) DRYRUN=yes;; --check-start) CHECKONLY=yes;; --prep-rows) PREPONLY=yes;; --rehearse) REH=yes;;
  --work) val "$1" "${2:-}"; W=$2; shift;; --stub-bin) val "$1" "${2:-}"; STUBB=$2; shift;;
  --stub-rows) val "$1" "${2:-}"; STUBR=$2; shift;;
  --epochs) val "$1" "${2:-}"; EPO=$2; shift;; --cutoff) val "$1" "${2:-}"; CUT=$2; shift;;
  --swap-rule) val "$1" "${2:-}"; SWR=$2; shift;;
  --pin|--model|--marker) val "$1" "${2:-}"; XARGS="$XARGS $1 $2"; shift;;
  --start-at) val "$1" "${2:-}"; STARTAT=$2; shift;; --night-start) val "$1" "${2:-}"; NIGHTSTART=$2; shift;;
  --plant-other-job) P_OTHER=yes;; --plant-clock) val "$1" "${2:-}"; P_CLOCK=$2; shift;;
  --clock-speed) val "$1" "${2:-}"; P_SPEED=$2; shift;;
  *) echo "$USAGE" >&2; refuse "unknown argument '$1'";;
esac; shift; done
hhmm() { case "$1" in [01][0-9]:[0-5][0-9]|2[0-3]:[0-5][0-9]) return 0;; *) return 1;; esac; }
hhmm "$CUT" || refuse "--cutoff is HH:MM"
case "$SWR" in ''|strict|stale-ok) ;; *) refuse "--swap-rule is strict or stale-ok (B232), not '$SWR'";; esac
SWA=${SWR:+--swap-rule $SWR}; SWNOTE=${SWR:+swap rule $SWR (B232)}     # B232: nothing added without --swap-rule
if [ -z "$NIGHTSTART" ]; then
  [ $DRYRUN = yes ] || [ $CHECKONLY = yes ] || [ $PREPONLY = yes ] || { echo "$USAGE" >&2; refuse "--night-start is required (W106: the time the chain starts; 22:00 before the cutoff)"; }
  NIGHTSTART=$(date +%H:%M); [ "$(date +%H%M)" -gt "${CUT/:/}" ] || NIGHTSTART=22:00
fi
hhmm "$NIGHTSTART" || refuse "--night-start is HH:MM"
[[ "${NIGHTSTART/:/}" > "${CUT/:/}" ]] || refuse "--night-start ($NIGHTSTART) must be later in the day than the cutoff ($CUT)"
[ -z "$STARTAT" ] || hhmm "$STARTAT" || refuse "--start-at is HH:MM"
[ -z "$EPO" ] || [[ "$EPO" =~ ^[0-9]+$ ]] || refuse "--epochs is a whole number"
n=0; for f in $DRYRUN $CHECKONLY $PREPONLY; do [ $f = yes ] && n=$((n + 1)); done
[ $n -le 1 ] || refuse "--dry-run, --check-start and --prep-rows do not go together"
case "$W$STUBB$STUBR" in *[[:space:]]*) refuse "paths take no white space";; esac
if [ $REH = no ]; then
  [ -z "$W$STUBB$STUBR$P_CLOCK" ] && [ $P_OTHER = no ] && [ "$P_SPEED" = 1 ] || refuse "--work, --stub-bin, --stub-rows, --clock-speed and --plant-* are for rehearsals only (--rehearse)"
else
  [ -n "$W" ] && [ -n "$STUBB" ] && [ -n "$STUBR" ] || refuse "a rehearsal needs --work DIR, --stub-bin FILE and --stub-rows FILE"
  [ -d "$W" ] || refuse "the rehearsal folder $W does not exist"
  case "$(cd "$W" && pwd -P)/" in "$(pwd -P)/"*) refuse "a rehearsal's --work folder must lie outside the repository";; esac
  [ -f "$STUBB" ] && [ -f "$STUBR" ] || refuse "the stubs $STUBB and $STUBR must exist"
fi
export PYTHONUNBUFFERED=1 HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1
N=m8_line_j; LIB=scripts/m8_line_j_lib.py; LIB3=scripts/m8_night3_lib.py; LIB2=scripts/m8_night2_lib.py; PY=.venv/bin/python
if [ $REH = no ]; then
  LJ=work/m8/line_j; HB=runs/v3/HEARTBEAT.md; STATUSF=runs/v3/status.json; LEDGER=runs/m8/STUDIO_HOURS.md; LOGS=runs/m8/logs
  GPY=work/m8/venv/bin/python; GEN=scripts/m8_gen.py; WK=; RS=; OTHERWAIT=60; POLL=2; CLK=; WCLK=; GW=
else
  LJ=$W/line_j; HB=$W/HEARTBEAT.md; STATUSF=$W/status.json; LEDGER=$W/STUDIO_HOURS.md; LOGS=$W/logs
  GPY=$PY; GEN=$STUBB; WK="--work $W"; RS="--stub-rows $STUBR"; OTHERWAIT=0; POLL=0.05; GW="--wait-min 0.01"
  STUB=$W/stub_status.json; MEMF=$W/stub_mem.json; ROOMF=$W/stub_room.json
  CLOCK=${P_CLOCK:-2026-12-03T23:30:00+01:00}; CLK="--fake-now $CLOCK"; WCLK="--fake-now $CLOCK --clock-speed $P_SPEED"
fi
CTX="$WK${EPO:+ --epochs $EPO}$XARGS"
LOCKF=$LJ/line_j.lock; STEPSF=$LJ/steps.jsonl; SESSF=$LJ/sessions.jsonl; MARK=$LJ/line_j.done; CLOG=$LOGS/$N.log
lib() { $PY $LIB "$@"; }
tilde() { printf '%s' "${1//$HOME/~}"; }
iso() { date +%Y-%m-%dT%H:%M:%S%z; }
lower() { echo "$1" | tr 'A-Z' 'a-z'; }
arm() { case $1 in J0) echo baseline;; J1) echo dpo_bf16;; J2) echo ctl_bf16;; J3) echo dpo_4bit;; J4) echo ctl_4bit;; esac; }

if [ $DRYRUN = yes ] || [ $CHECKONLY = yes ]; then
  lib plan $CTX $RS --night-start $NIGHTSTART --cutoff $CUT --others-wait-min $OTHERWAIT --gen $GEN --gpy $GPY; c=$?
  [ -z "$SWR" ] || echo "[plan] $SWNOTE: every train-gate call gets $SWA"
  exit $c
fi
if [ $PREPONLY = yes ]; then
  mkdir -p "$LOGS"; lib rows --write $CTX $RS; exit $?
fi

# ------------------------------------------------------------------------ the chain
mkdir -p "$LOGS" "$LJ"
say() { echo "[$N $(date +%H:%M:%S)] $*" | tee -a "$CLOG"; }
hb() { mkdir -p "$(dirname "$HB")"; printf '\n### %s — %s\nneeds_human: %s\n' "$(iso)" "$1" "${2:-no}" >> "$HB"; }
SIGNALED=no; HAVELOCK=no; WPID=; LP_WHAT=; LP_T0=
lib lock acquire --file $LOCKF --pid $$ || exit 2
HAVELOCK=yes
status() { lib status --file $STATUSF --state "$1" --needs-human "$2" --note "$3"; }
ledger_begin() { LP_WHAT=$1; LP_T0=$(iso); }
ledger_end() { [ -n "$LP_WHAT" ] || return 0; local w=$LP_WHAT; LP_WHAT=; $PY $LIB2 ledger --file $LEDGER --what "$w$1" --start "$LP_T0" --end "$(iso)" >> $CLOG 2>&1 || true; }
on_exit() { rc=$?; trap - EXIT
  [ -z "$LP_WHAT" ] || ledger_end " (B231: the run did not finish, chain exit $rc)"
  [ $SIGNALED = no ] || hb "$N: stopped by a signal (exit $rc)" yes
  [ $HAVELOCK = no ] || lib lock release --file $LOCKF --pid $$
  exit $rc; }
trap on_exit EXIT
trap 'SIGNALED=yes; if [ -n "$WPID" ]; then kill -TERM $WPID 2>/dev/null; else exit 143; fi' TERM
trap 'SIGNALED=yes; if [ -n "$WPID" ]; then kill -TERM $WPID 2>/dev/null; else exit 130; fi' INT
CUR=; CUR_T0=
rnote() { local n=${1:-}; [ -z "$SWNOTE" ] || n="${n:+$n; }$SWNOTE"; printf '%s' "$n"; }    # B232: the rule in every step record
rec() { # STEP STATE RC [SUMMARY] [NOTE]
  lib step-record --file $STEPSF --step "$1" --state "$2" --start "${CUR_T0:-$(iso)}" --end "$(iso)" --rc "$3" --summary "${4:-}" --note "$(rnote "${5:-}")"; }
stop() { # CODE MESSAGE
  local nh=yes; case $1 in 2|5) nh=no;; esac
  say "$2"; hb "$N: $2" $nh
  [ -z "$CUR" ] || rec "$CUR" stopped "$1" "" "$2"
  if [ "$1" = 2 ]; then status WAITING no "$N: $2 (work/m8/line_j/launch.sh retries in 10 minutes)"
  elif [ "$1" = 5 ]; then status WAITING no "$N: $2"
  else status STOPPED $nh "$N: $2"; fi
  exit $1; }

if [ $REH = yes ]; then
  [ -e $STUB ] || $PY $LIB2 stub-status init --file $STUB
  [ -e $ROOMF ] || echo '{"memsize_gib": 512, "cap_gib": 432.3, "model_gib": {}}' > $ROOMF
  [ -e $MEMF ] || echo '{"free_gib": 480, "swap_gb": 0.2}' > $MEMF
fi
if [ -f $MARK ]; then say "line_j.done exists: nothing to do"; exit 0; fi
for f in $PY $GPY scripts/run_guarded.py $LIB $LIB3 $LIB2 $GEN scripts/m8_build_rows.py; do
  [ -s "$f" ] || stop 6 "input $f is missing or empty"; done
# JR: the rows (CPU), built once, checked on every later start
CUR=JR; CUR_T0=$(iso)
lib rows --write $CTX $RS > $LOGS/${N}_rows.out 2>&1; c=$?
cat $LOGS/${N}_rows.out >> $CLOG
case $c in
  0) say "JR: $(grep -m1 '^\[rows\] \(built\|rows.json\)' $LOGS/${N}_rows.out | cut -c1-300)";;
  4) stop 4 "not started: $(grep -m1 'not started' $LOGS/${N}_rows.out | cut -c1-300)";;
  3) stop 3 "JR: the rows failed a check: $(tail -n 1 $LOGS/${N}_rows.out | cut -c1-300)";;
  *) stop 6 "JR: the rows are refused: $(grep -m1 'REFUSED' $LOGS/${N}_rows.out | cut -c1-300)";;
esac
CUR=
if [ -n "$STARTAT" ]; then
  if [ $REH = yes ]; then $PY $LIB2 start-at --at "$STARTAT" $CLK --no-sleep || stop 6 "--start-at"
  else $PY $LIB2 start-at --at "$STARTAT" || stop 6 "--start-at is HH:MM"; fi
fi
status RUNNING no "$N running: line J, J0 baseline then J1 to J4 (night start $NIGHTSTART, cutoff $CUT); marker $MARK"
hb "$N: started (line J, Q4's answers: J0 baseline, J1 DPO-BF16, J2 control-BF16, J3 DPO-4, J4 control-4; night start $NIGHTSTART, no new item after $CUT${SWNOTE:+; $SWNOTE}$([ $REH = yes ] && echo ', REHEARSAL'))"

simopt() { [ $REH = yes ] && echo "--stub-status $STUB --stub-mem $MEMF --stub-room $ROOMF --no-sleep" || true; }
gates() { # before every guarded run
  lib cutoff-check --cutoff $CUT --night-start $NIGHTSTART $CLK > $LOGS/${N}_cutoff.out 2>&1; c=$?
  [ $c = 0 ] || stop $([ $c = 5 ] && echo 5 || echo 6) "cutoff: $(cat $LOGS/${N}_cutoff.out); resume next night"
  if [ $REH = yes ]; then so=; [ $P_OTHER = no ] || so="planted guarded job"; lib others --wait-min 0 --no-sleep --stub-others "$so"
  else lib others --wait-min $OTHERWAIT; fi 2>&1 | tee -a $CLOG; [ ${PIPESTATUS[0]} = 0 ] \
    || stop 2 "another job runs (see above): nothing new was started"
  $PY $LIB3 train-gate --need-free-gib 150 $SWA $(simopt) 2>&1 | tee -a $CLOG; [ ${PIPESTATUS[0]} = 0 ] \
    || stop 2 "the server or the memory is not free (see above; W2; room 150 GiB): nothing new was started"; }
run_g() { # STEP WHAT -- CMD...   one guarded run under the watch; returns its code
  local s=$1 what=$2 l t0 rc; shift 3
  l=$(lower $s); t0=$(iso)
  hb "$N: $s starting: $what"
  ledger_begin "$what"
  ( exec $PY $LIB watch --step $s --log $LOGS/${N}_$l.log --chain-log $CLOG --sessions $SESSF --cutoff $CUT --night-start $NIGHTSTART \
      --poll $POLL $WCLK -- $GPY scripts/run_guarded.py $(lib guard-args --step $s $CTX) $GW -- "$@" > /dev/null ) &
  WPID=$!; wait $WPID; rc=$?
  while [ $rc -gt 128 ] && kill -0 $WPID 2>/dev/null; do wait $WPID; rc=$?; done
  WPID=
  ledger_end " (B231, rc $rc)"
  hb "$N: $s ended, rc $rc"
  return $rc; }
run_arm() { # STEP: skip on its done file; else the run (start or resume by id), once more on a failure
  local s=$1 a attempt=1 rc fc C G e
  a=$(arm $s); CUR=$s; CUR_T0=$(iso)
  C=$(lib check-done --step $s $CTX 2>>$CLOG); c=$?
  case $c in
    0) say "$s: answers/$a.done exists: skipped ($C)"; rec $s skipped 0 "$C"; return 0;;
    1) ;;
    *) stop 3 "$s: answers/$a.done exists but does not match its rows (see $CLOG)";;
  esac
  lib check-arm --step $s $CTX > $LOGS/${N}_check.out 2>&1; c=$?
  cat $LOGS/${N}_check.out >> $CLOG
  case $c in
    0) ;;
    4) stop 4 "$(head -n 1 $LOGS/${N}_check.out | cut -c1-300)";;
    7) C=$(head -n 1 $LOGS/${N}_check.out | cut -c1-300)        # B232: not ready in line I: skipped, the next arm goes on
       say "$s $a: skipped, not ready in line I ($C)"; hb "$N: $s $a skipped: not ready in line I ($C)"
       rec $s skipped 0 "not ready in line I" "$C"; NOTREADY="$NOTREADY $s"; return 0;;
    *) stop 6 "$s: $(head -n 1 $LOGS/${N}_check.out | cut -c1-300)";;
  esac
  lib settings --step $s $CTX 2>&1 | tee -a $CLOG; [ ${PIPESTATUS[0]} = 0 ] || stop 6 "$s: the settings are refused (see above)"
  G=$(lib gen-cmd --step $s $CTX --gen $GEN --gpy $GPY) || stop 6 "$s: the command cannot be built"
  while :; do
    e=$(lib est --step $s $CTX)
    say "$s $a: planned $((e / 60)) min; $(tilde "$G")"
    gates
    lib check-arm --step $s $CTX >> $CLOG 2>&1 || stop 6 "$s: the model folder no longer matches its pin (see $CLOG)"
    run_g $s "line J $s $a, Q4's answers, batch 8" -- $G; rc=$?
    lib finish --step $s $CTX 2>&1 | tee -a $CLOG; fc=${PIPESTATUS[0]}
    [ $fc != 3 ] || stop 3 "$s: the checks after the run failed (see above)"
    case $rc in
      0) [ $fc = 0 ] && break
         if [ $attempt = 1 ]; then say "$s: m8_gen exited 0 but the arm is not complete: tried once more"; attempt=2; continue; fi
         stop 1 "$s: not complete after two runs (see $CLOG; the missing cases are counted in answers/$a.meta.json)";;
      5) stop 5 "STOPPED at the cutoff $CUT during $s: $(lib progress --step $s $CTX); resume next night (the same command continues by id, same settings)";;
      3) stop 6 "$s: m8_gen refused (settings, template or stop token; see $LOGS/${N}_$(lower $s).log)";;
      143) exit 143;;
      130) stop 1 "$s: the guard was stopped by a signal from outside; a rerun resumes";;
      *) if [ $attempt = 1 ]; then say "$s: exit $rc: tried once more after its gates (it resumes by id)"; attempt=2; continue; fi
         stop 1 "$s failed twice (exit $rc; see $LOGS/${N}_$(lower $s).log)";;
    esac
  done
  C=$(lib check-done --step $s $CTX 2>>$CLOG) || stop 3 "$s: its done file does not read back"
  hb "$N: $s $a done ($C)"
  rec $s done 0 "$C"; }

NOTREADY=
for S in J0 J1 J2 J3 J4; do run_arm $S; done
CUR=
if [ -n "$NOTREADY" ]; then      # B232: line_j.done means all five arms; a skipped arm leaves it unwritten
  CUR=end; CUR_T0=$(iso)
  stop 4 "ended without line_j.done: skipped, not ready in line I:$NOTREADY (line I's line_i_e<E>.done, line_j_arms); every other arm is done; the conductor decides"
fi
lib marker $CTX >> $CLOG 2>&1 || stop 3 "the marker $MARK could not be written"
hb "$N: done: J0 to J4$([ $REH = yes ] && echo ', REHEARSAL'); marker $MARK"
status DONE no "$N done: J0 to J4; marker $MARK"
say "done: J0 to J4; ledger rows in $(tilde $LEDGER); marker $MARK"
exit 0
