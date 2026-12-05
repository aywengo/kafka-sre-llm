#!/bin/bash
# M8 (KAF-5) B197: night 3's chain, the three SFT arms to the half-way stop (freeze draft v4 section 4.1, 7.1 and 10 step 7; H-28,
# P-86 option A, W91 (1)). Built and rehearsed with stubs; the launch at 22:00 is the job-operator's, after the freeze is signed.
# Nothing here starts by itself, nothing trains until it is launched.
#
# Arms, in this order: lora, dora, top8. Each runs  work/m8/venv/bin/python scripts/m8_train.py --config work/m8/sft/cfg_<arm>.yaml
# under scripts/run_guarded.py to its stop_after.done (27 steps on the schedule, stopped after step 13: 513,975 processed tokens each).
# The chain never passes --allow-sparse-saves, and refuses it as an argument. An arm whose stop_after.done exists is skipped (its
# sanity checks still run); a half-done arm resumes from its newest checkpoint, as the trainer does.
#
# Before each arm (exit 2 when one fails; nothing is started):
#   cutoff        the night's window: 07:55 up to --night-start (default 22:00) is closed (night 2's lib; exit 5 here)
#   others        no other guarded job, trainer, teacher or generation job runs (waits 60 min, then refuses, as night 2)
#   train-gate    no active or waiting request on the model server (waits 10 min, then refuses; W2); memory_pressure free minus the
#                 size of EVERY loaded model (DeepSeek too: this chain cannot unload it) at least 150 GiB (PROPOSED by B197, needs the
#                 conductor's ruling; freeze 7.1 has no training figure); swap under 1 GB. The chain loads and unloads no model.
#   lock          work/m8/sft/night3.lock: two chains cannot run (a stale lock of a dead pid is replaced)
# After each arm: stop_after.done and adapter_step_13/ exist, no train.done, every logged loss finite, the config hash equals the
# one in work/m8/sft/night3_record.json (written once at the first start, never overwritten) and the one in stop_after.done.
#
# Cutoff during an arm: at 07:55 SIGTERM goes to the running GUARD (never the trainer, never kill -9); the chain logs the step
# reached (the newest checkpoint) and exits 5; the next night's run resumes. The guard's own SIGKILL follows 30 s after its SIGTERM:
# at most the step in progress is lost (save_every_steps 1).
#
# Exit codes: 0 all three arms done (marker work/m8/sft/night3.done)   1 an arm failed (tried twice) or the guard was stopped
#   2 refused (gate, lock, inputs, a trainer config refusal): nothing was started or the arm was not run   3 a sanity check failed
#   5 the 07:55 cutoff was reached; rerun to resume
#
# Launch (the job-operator; freeze 10 step 7 puts the launch work 15 to 30 minutes before 22:00): from the repository root, nothing else
# on the GPU or the server. Without --start-at the first gate's cutoff check exits 5 before 22:00:
#   nohup scripts/m8_night3.sh --start-at 22:00 > runs/m8/logs/m8_night3.out 2>&1 &
# PYTHONUNBUFFERED=1 is exported (the trainer logs with plain prints; see the comment at the export).
# --dry-run prints every command, gate and path and runs nothing, writes nothing, reads nothing.
# --start-at HH:MM waits for that time (night 2's rule). --night-start HH:MM (default 22:00, later than 07:55).
# Rehearsal (tests): --rehearse --work DIR --stub-trainer FILE; configs are DIR/sft/cfg_<arm>.yaml, stub server status, memory and room
#   files DIR/stub_*.json, every output (HEARTBEAT, status.json, ledger, logs, lock, marker) under DIR. Plants: --plant-other-job,
#   --plant-clock ISO (frozen clock, default inside the night), --plant-cutoff-after S (the cutoff S seconds into an arm).
# The server address and key are read by the helpers from OMLX_URL / OMLX_API_KEY or ~/.config/kafka-sre-llm/; never printed.
set -u
cd "$(dirname "$0")/.." || exit 2
DRYRUN=no; REH=no; W=; STUBT=; STARTAT=; NIGHTSTART=22:00; P_OTHER=no; P_CLOCK=; P_CUTAFTER=
while [ $# -gt 0 ]; do case $1 in
  --dry-run) DRYRUN=yes;; --rehearse) REH=yes;; --work) W=${2:?}; shift;; --stub-trainer) STUBT=${2:?}; shift;;
  --start-at) STARTAT=${2:?}; shift;; --night-start) NIGHTSTART=${2:?}; shift;;
  --plant-other-job) P_OTHER=yes;; --plant-clock) P_CLOCK=${2:?}; shift;; --plant-cutoff-after) P_CUTAFTER=${2:?}; shift;;
  --allow-sparse-saves|--allow-sparse-saves=*) echo "REFUSED: --allow-sparse-saves is never passed by this chain (the guard SIGKILLs 30 s after SIGTERM; save_every_steps stays 1); nothing started" >&2; exit 2;;
  *) echo "usage: scripts/m8_night3.sh [--dry-run] [--start-at HH:MM] [--night-start HH:MM] [--rehearse --work DIR --stub-trainer FILE [plants]] (see the header)" >&2; exit 2;;
esac; shift; done
refuse() { echo "REFUSED: $1; nothing started" >&2; exit 2; }
case "$NIGHTSTART" in [01][0-9]:[0-5][0-9]|2[0-3]:[0-5][0-9]) ;; *) refuse "--night-start is HH:MM";; esac
[[ "${NIGHTSTART/:/}" > 0755 ]] || refuse "--night-start must be later than 07:55"
case "$W$STUBT" in *[[:space:]]*) refuse "paths take no white space";; esac
if [ $REH = no ]; then
  [ -z "$W$STUBT$P_CLOCK$P_CUTAFTER" ] && [ $P_OTHER = no ] || refuse "--work, --stub-trainer and --plant-* are for rehearsals only (--rehearse)"
else
  [ -n "$W" ] && [ -n "$STUBT" ] || refuse "a rehearsal needs --work DIR and --stub-trainer FILE"
  case "$W" in work/m8/sft|work/m8/sft/*|*/work/m8/sft|*/work/m8/sft/*|runs|runs/*|*/runs/v3|*/runs/v3/*|*/runs/m8|*/runs/m8/*) refuse "a rehearsal never uses a real folder";; esac
  [ -f "$STUBT" ] || refuse "the stub trainer $STUBT does not exist"
fi
export PYTHONUNBUFFERED=1   # the trainer's lines are plain prints: block-buffered into the guard's log file they would not appear for
                            # the whole arm, and the guard's --stall-min 30 would kill it (B197). Set for the guard and its child.
N=m8_night3; LIB=scripts/m8_night3_lib.py; LIB2=scripts/m8_night2_lib.py; PY=.venv/bin/python
ROWS_SHA=a6c1c2b094b1a9533854ebb93434ac9452fb295a97ab2d69265bd450eacca6a1
ARMS="lora dora top8"; STOP_STEP=13
if [ $REH = no ]; then
  SFT=work/m8/sft; HB=runs/v3/HEARTBEAT.md; STATUSF=runs/v3/status.json; LEDGER=runs/m8/STUDIO_HOURS.md; LOGS=runs/m8/logs
  TRAINPY=work/m8/venv/bin/python; TRAINER=scripts/m8_train.py; EXPECT="--expect-rows-sha $ROWS_SHA"; OTHERWAIT=60
  GWAIT=; POLL=10
else
  SFT=$W/sft; HB=$W/HEARTBEAT.md; STATUSF=$W/status.json; LEDGER=$W/STUDIO_HOURS.md; LOGS=$W/logs
  TRAINPY=$PY; TRAINER=$STUBT; EXPECT=""; OTHERWAIT=0
  GWAIT="--wait-min 0"; POLL=0.2
  STUB=$W/stub_status.json; MEMF=$W/stub_mem.json; ROOMF=$W/stub_room.json
  CLOCK=${P_CLOCK:-2026-12-01T23:30:00+01:00}
fi
if [ $DRYRUN = yes ]; then
  $PY $LIB plan --sft-dir $SFT --night-start $NIGHTSTART --others-wait-min 60; exit $?
fi
tilde() { printf '%s' "${1//$HOME/~}"; }
simopt() { [ $REH = yes ] && echo "--stub-status $STUB --stub-mem $MEMF --stub-room $ROOMF --no-sleep" || true; }
hb() { mkdir -p "$(dirname "$HB")"; printf '\n### %s — %s\nneeds_human: %s\n' "$(date +%Y-%m-%dT%H:%M:%S%z)" "$1" "${2:-no}" >> "$HB"; }
status() { $PY $LIB status --file $STATUSF --state "$1" --needs-human "$2" --note "$3"; }   # STATE NEEDS_HUMAN NOTE
iso() { date +%Y-%m-%dT%H:%M:%S%z; }
say() { echo "[$N $(date +%H:%M:%S)] $*" | tee -a $LOGS/$N.log; }
for f in $PY $TRAINPY $TRAINER scripts/run_guarded.py $LIB $LIB2 scripts/m8_train.py $SFT/cfg_lora.yaml $SFT/cfg_dora.yaml $SFT/cfg_top8.yaml; do
  [ -s "$f" ] || refuse "input $f is missing or empty"; done
mkdir -p $LOGS $SFT
LOCKF=$SFT/night3.lock; HAVELOCK=no; LP_WHAT=; LP_T0=; WPID=; SIGNALED=no
$PY $LIB lock acquire --file $LOCKF --pid $$ || exit 2
HAVELOCK=yes
ledger_begin() { LP_WHAT=$1; LP_T0=$(iso); }
ledger_end() { [ -n "$LP_WHAT" ] || return 0; w=$LP_WHAT; LP_WHAT=; $PY $LIB2 ledger --file $LEDGER --what "$w$1" --start "$LP_T0" --end "$(iso)" >> $LOGS/$N.log 2>&1 || true; }
on_exit() { rc=$?; trap - EXIT
  [ -z "$LP_WHAT" ] || ledger_end " (B197: the session did not finish, chain exit $rc)"
  [ $SIGNALED = no ] || hb "$N: stopped by a signal (exit $rc)"
  [ $HAVELOCK = no ] || $PY $LIB lock release --file $LOCKF --pid $$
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
if [ -f $SFT/night3.done ]; then say "night3.done exists: nothing to do"; exit 0; fi
if [ -n "$STARTAT" ]; then
  if [ $REH = yes ]; then $PY $LIB2 start-at --at "$STARTAT" --fake-now "$CLOCK" --no-sleep || refuse "--start-at"
  else $PY $LIB2 start-at --at "$STARTAT" || refuse "--start-at is HH:MM"; fi
fi
$PY $LIB record --sft-dir $SFT $EXPECT | tee -a $LOGS/$N.log; rc=${PIPESTATUS[0]}
[ $rc = 0 ] || stop $rc "the hash record is refused or does not match (see above); nothing was started"
status RUNNING no "$N running; marker $SFT/night3.done"
hb "$N: started (SFT arms lora, dora, top8 to step $STOP_STEP$([ $REH = yes ] && echo ', REHEARSAL'))"
if [ $REH = no ]; then   # the rows and the configs through the trainer's own loader, tokenizer only (a few seconds each)
  for arm in $ARMS; do
    $TRAINPY $TRAINER --config $SFT/cfg_$arm.yaml --rows-only > $LOGS/${N}_rows_$arm.log 2>&1 \
      || { tail -3 $LOGS/${N}_rows_$arm.log; stop 2 "the trainer's --rows-only check of cfg_$arm.yaml failed (see $LOGS/${N}_rows_$arm.log)"; }
    say "rows check $arm: $(grep '^rows ok' $LOGS/${N}_rows_$arm.log | head -1)"
  done
fi

cutoff() { # exit 5 here when new work is not allowed now
  if [ $REH = yes ]; then $PY $LIB2 cutoff-check --night-start $NIGHTSTART --fake-now "$CLOCK" > $LOGS/${N}_cutoff.out 2>&1
  else $PY $LIB2 cutoff-check --night-start $NIGHTSTART > $LOGS/${N}_cutoff.out 2>&1; fi
  c=$?; [ $c = 0 ] || stop $([ $c = 5 ] && echo 5 || echo 1) "cutoff: $(cat $LOGS/${N}_cutoff.out)"; }
others_check() {   # a rehearsal plants the list of other jobs (--plant-other-job); the real check reads the process table
  if [ $REH = yes ]; then so=; [ $P_OTHER = no ] || so="planted guarded job"; $PY $LIB others --wait-min 0 --no-sleep --stub-others "$so"
  else $PY $LIB others --wait-min $OTHERWAIT; fi; }
gates() { # before an arm
  cutoff
  others_check | tee -a $LOGS/$N.log; [ ${PIPESTATUS[0]} = 0 ] \
    || stop 2 "another job runs (see above): this chain does not start next to it; nothing was started"
  $PY $LIB train-gate $(simopt) | tee -a $LOGS/$N.log; [ ${PIPESTATUS[0]} = 0 ] \
    || stop 2 "the server or the memory is not free for training (see above; the room figure is PROPOSED, B197); nothing was started"; }
sanity() { # ARM
  $PY $LIB check-arm --config $SFT/cfg_$1.yaml --log $LOGS/${N}_$1.log --record $SFT/night3_record.json | tee -a $LOGS/$N.log
  [ ${PIPESTATUS[0]} = 0 ] || stop 3 "arm $1: a sanity check failed (see above); the chain stops, the Owner decides"; }

run_arm() { # ARM
  arm=$1; cfg=$SFT/cfg_$arm.yaml; alog=$LOGS/${N}_$arm.log
  rd=$($PY $LIB arm-info --config $cfg --field run_dir) || stop 2 "cfg_$arm.yaml is refused by the trainer's loader or by this chain"
  st=$($PY $LIB state --config $cfg) || stop 2 "cfg_$arm.yaml: state unreadable"
  case $st in
    train-done) stop 3 "arm $arm: train.done exists in $(tilde $rd): the arm ran past its half-way stop";;
    done) say "arm $arm: stop_after.done exists: skipped; its sanity checks run"; sanity $arm; return 0;;
  esac
  attempt=1
  while :; do
    gates
    say "arm $arm: starting ($st; attempt $attempt)"
    hb "$N: arm $arm starting ($st, attempt $attempt; config hash $($PY $LIB arm-info --config $cfg --field config_sha))"
    ledger_begin "night 3 SFT arm $arm to step $STOP_STEP, line E (B197)"
    WCLK=; [ $REH = no ] || WCLK="--fake-now $CLOCK$([ -n "$P_CUTAFTER" ] && echo " --plant-cutoff-after $P_CUTAFTER")"
    $PY $LIB watch --arm $arm --log $alog --chain-log $LOGS/$N.log --run-dir $rd --night-start $NIGHTSTART --poll $POLL $WCLK \
      -- $PY scripts/run_guarded.py $($PY $LIB guard-args --arm $arm --log $alog --heartbeat $HB $GWAIT) \
      -- $TRAINPY $TRAINER --config $cfg &
    WPID=$!; wait $WPID; rc=$?
    while [ $rc -gt 128 ] && kill -0 $WPID 2>/dev/null; do wait $WPID; rc=$?; done
    WPID=
    reached=$($PY $LIB state --config $cfg 2>/dev/null || echo "?"); reached=${reached#resume }
    case $rc in
      0) ledger_end " (B197, rc 0)"; sanity $arm
         hb "$N: arm $arm done: stop_after.done and adapter_step_$STOP_STEP/ exist (sanity checks passed)"; say "arm $arm done"; return 0;;
      5) ledger_end " (B197, rc 5: the 07:55 cutoff)"
         stop 5 "STOPPED at the 07:55 cutoff during arm $arm: SIGTERM went to the guard, step reached: $reached; the next run resumes";;
      143) ledger_end " (B197, stopped by a signal)"; exit 143;;
      2) ledger_end " (B197, rc 2)"; stop 2 "arm $arm: the trainer refused its config or rows (exit 2; see $alog)";;
      130) ledger_end " (B197, rc 130)"; stop 1 "arm $arm: the guard was stopped by a signal from outside (step reached: $reached; a rerun resumes)";;
      *) ledger_end " (B197, rc $rc)"
         if [ $attempt = 1 ]; then
           say "arm $arm: exit $rc (log $alog; step reached: $reached): the arm is tried once more after its gates; it resumes from its checkpoint"
           attempt=2; st=$($PY $LIB state --config $cfg); continue
         fi
         stop 1 "arm $arm failed twice (exit $rc; see $alog; step reached: $reached); a rerun resumes";;
    esac
  done; }

for arm in $ARMS; do run_arm $arm; done
echo "{\"done\": true, \"finished\": \"$(iso)\", \"rehearsal\": \"$REH\"}" > $SFT/night3.done
hb "$N: done (all three arms have stop_after.done)$([ $REH = yes ] && echo ', REHEARSAL'); marker $SFT/night3.done"
status DONE no "$N done; marker $SFT/night3.done"
say "done: lora, dora and top8 each stopped after step $STOP_STEP; one ledger row per arm session in $(tilde $LEDGER) (line E)"
exit 0
