#!/bin/bash
# M8 (KAF-5) B230: line I, the fuses and 4-bit exports of night 6's DPO adapter and its matched control (freeze 1.2: "the 4-bit
# exports of each fused checkpoint, with the group-64 affine PTQ recipe of section 3"), run straight after night 6 on its two final
# adapters (work/m8/night6/runs/dpo and runs/ctl, pinned by work/m8/night6.done and night 6's h1.done / h2.done). Line J (Q4) then
# answers with four arms: DPO-BF16, control-BF16, DPO-4 and control-4.
#
# The conductor's rulings for line I (B230; also in scripts/m8_line_i_lib.py's header):
#   1 The fuses: each adapter into the BF16 base snapshot 842da37 exactly as G1 (night 4b): `work/m8/venv/bin/python -m mlx_lm fuse
#     --model BASE --adapter-path ADAPTER --save-path OUT.partial`, without --dequantize, G1's flags; outputs work/m8/fused/dpo_e<E>/
#     and work/m8/fused/ctl_e<E>/ (renamed from .partial on success). work/m8/fused/sft_lora/ is never written.
#   2 P-12 is not rerun on the GPU for these fuses (P-12, freeze 1.1 (b), is defined on the SFT fuse). Each new fuse gets W114 (1)'s
#     CPU check instead (B224's method): every adapted tensor equals the fuse formula within BF16 rounding; every other tensor is
#     byte-identical to the base; the number of adapted tensors equals the adapter's keys x layers. A failure stops that arm's
#     export, writes the arm's .failed marker and leaves the other arm to go on.
#   3 PTQ-4 of each fuse by P-36: `work/m8/venv/bin/python -m mlx_lm convert --hf-path FUSED --mlx-path OUT.partial -q --q-bits 4
#     --q-group-size 64 --q-mode affine` (run under macOS /usr/bin/time -l for the peak memory); outputs work/m8/exports/dpo_e<E>-4bit/
#     and ctl_e<E>-4bit/; each export records its source fuse's tree hash and sha256s, the command, mlx and mlx-lm versions, the wall
#     time and the peak memory.
#   4 H-09's checks on each export, without a server request, in minutes: the quantization block (bits 4, group 64, mode affine); the
#     tokenizer files byte-identical to the fused checkpoint's; the conversion (the quantized module set equals our PTQ-4 of the
#     base's, 411; other tensors at the fused dtype); a load in work/m8/venv's mlx_lm and a greedy generation of the first 2 of P-12's
#     pinned RE prompts, 64 tokens, through scripts/m8_gen.py answer (RE's template against the base tokenizer, the stop token,
#     thinking off); token counts only.
#   5 No 8-bit or 2-bit exports in line I (the final checkpoint's, freeze 1.4).
# Steps, each resumable by its markers (a step whose record exists is skipped; an arm with a .failed marker is not continued):
#   I1 fuse DPO   I2 fuse the control   I3 W114 (1) on both (CPU)   I4 PTQ-4 DPO   I5 PTQ-4 the control   I6 H-09 on both
# Outputs and markers (B231's line J reads them):
#   work/m8/fused/<arm>_e<E>/ + .done           the fused BF16 checkpoint and its record (I1, I2)
#   work/m8/line_i/w114_<arm>_e<E>.done         W114 (1) passed (I3); the full result in w114_<arm>_e<E>.json
#   work/m8/exports/<arm>_e<E>-4bit/ + .done    the 4-bit export and its record (I4, I5)
#   work/m8/line_i/h09_<arm>_e<E>.done          H-09 passed (I6); the full result in h09_<arm>_e<E>.json
#   work/m8/line_i/<arm>_e<E>.failed            the arm stopped (the step and the reason); the other arm went on
#   work/m8/line_i_e<E>.done                    the chain's end: both arms' states and line J's four arms (ready or not)
#   (<arm> is dpo or ctl.) BF16 arm ready = its fused .done and w114 .done; 4-bit arm ready = its export .done and h09 .done.
#
#   scripts/m8_line_i.sh --epochs E --night-start HH:MM [--start-at HH:MM] [--dpo-adapter D --ctl-adapter D]
#                        [--dpo-adapter-sha256 S] [--ctl-adapter-sha256 S] [--dry-run | --check-start]
#
# Refused at once (exit 6): E not 2 or 3; night 6's marker with another E; an adapter whose sha256 is not night6.done's and its
# hN.done's (and the optional pins'); an adapter config other than P-48's; the base revision or shard pins not the freeze's (the
# shard sha256 are recomputed at the real start); an output folder without its record, a .partial folder (this chain deletes
# nothing); too little disk for the outputs still to write (2 BF16 fuses of about 62 GB, 2 exports of about 17 GB, plus 10 %); the
# H-09 prompt file not pinned. Night 6's marker missing: "not started", exit 4.
# Gates before every guarded run (W106: --night-start is the time the chain starts, 22:00 before 07:56; fixed for the night):
#   cutoff    night 2's cutoff-check with --night-start (closed from 07:55 to the night's start; exit 5)
#   07:00     W105: from 07:00 to the night's start a run starts only if its planned end is by 10:00 (exit 5 otherwise)
#   others    no other guarded job, trainer, teacher or generation job (waits 60 min, then exit 2)
#   server    night 3's train-gate (W2: no active or waiting request, waits 10 min; room >= 150 GiB, ruled in freeze 7.1; swap < 1 GB).
#             This chain loads and unloads nothing on the server and sends it no request (W84's pre-step is the launcher's).
#             B232, opt-in: --swap-rule stale-ok is passed to every train-gate call (swap of 1 GB or more passes only on two quiet
#             vm_stat reads 30 s apart: Pageouts and Swapouts unchanged, the swap not grown, room >= 150 + 30 GiB); the rule goes
#             into the HEARTBEAT start line and the step records. Without the option (or with strict) the gate is today's.
#   lock      work/m8/line_i/line_i.lock, taken at the start (a live holder: exit 2)
# I3 is CPU only (numpy on the files, no model): the cutoff and the 07:00 rule apply; no guard, no ledger row.
# Each GPU run: scripts/run_guarded.py --max-restarts 0 --other-retries 0 (--stall-min 20 for I6's generation, which prints a line
# per item; none for the fuse and convert, as G1) under the lib's watch: the 07:00 rule during the run (W105: at 07:00 the run
# continues if its planned end is by 10:00, else SIGTERM to its guard; SIGTERM at 10:00), a hang cap (60 min for a fuse or convert,
# 30 for I6), never SIGKILL, never the job. A failed fuse or convert is not retried (its .partial stays for the conductor; G1's rule):
# the arm stops and the other goes on. I6's generation is tried once more after its gates (m8_gen resumes).
# Exit codes: 0 done, all four arms ready (work/m8/line_i_e<E>.done)   2 refused at a gate (another job, the server, the memory, the
#   lock): nothing new started; work/m8/line_i/launch.sh retries in 10 minutes   3 an arm stopped (its .failed marker; the marker
#   names what is ready) or a record does not read back   4 not started: night 6 did not finish   5 the cutoff or the 07:00 rule (a
#   rerun resumes)   6 refused: arguments or inputs (not retried)   143 signalled
# Records: one runs/m8/STUDIO_HOURS.md row per guarded run (night 2's `ledger`; "line I e<E> I1 ..., (B230)"); HEARTBEAT lines at
# the start, at each run and at every stop; runs/v3/status.json; work/m8/line_i/steps.jsonl (one line per step and arm, read by the
# end notice); the marker work/m8/line_i_e<E>.done.
# --dry-run prints every gate, estimate, path and exact command and checks the inputs in memory (writes nothing). --check-start runs
# the start check only (0, 4 or 6). Rehearsal (tests): --rehearse --work DIR --stub-bin FILE, every path under DIR
# (scripts/m8_line_i_lib.py Layout), stub server status, memory and room in DIR/stub_*.json, the stub run as `.venv/bin/python FILE
# fuse|convert|answer ...`; plants: --plant-other-job, --plant-clock ISO (the clock at the start), --clock-speed X, --plant-est-s S.
set -u
cd "$(dirname "$0")/.." || exit 6
USAGE="usage: scripts/m8_line_i.sh --epochs E --night-start HH:MM [--start-at HH:MM] [--dpo-adapter D --ctl-adapter D] [--dpo-adapter-sha256 S] [--ctl-adapter-sha256 S] [--swap-rule strict|stale-ok] [--dry-run | --check-start] [--rehearse --work DIR --stub-bin FILE [plants]] (see the header)"
refuse() { echo "REFUSED: $1; nothing started" >&2; exit 6; }
DRYRUN=no; CHECKONLY=no; REH=no; W=; STUBB=; STARTAT=; NIGHTSTART=; EP=; DA=; CA=; DSHA=; CSHA=; SWR=
P_OTHER=no; P_CLOCK=; P_SPEED=1; P_EST=
val() { [ -n "${2:-}" ] || refuse "$1 needs a value"; }
while [ $# -gt 0 ]; do case $1 in
  --dry-run) DRYRUN=yes;; --check-start) CHECKONLY=yes;; --rehearse) REH=yes;;
  --epochs) val "$1" "${2:-}"; EP=$2; shift;; --swap-rule) val "$1" "${2:-}"; SWR=$2; shift;;
  --dpo-adapter) val "$1" "${2:-}"; DA=$2; shift;; --ctl-adapter) val "$1" "${2:-}"; CA=$2; shift;;
  --dpo-adapter-sha256) val "$1" "${2:-}"; DSHA=$2; shift;; --ctl-adapter-sha256) val "$1" "${2:-}"; CSHA=$2; shift;;
  --work) val "$1" "${2:-}"; W=$2; shift;; --stub-bin) val "$1" "${2:-}"; STUBB=$2; shift;;
  --start-at) val "$1" "${2:-}"; STARTAT=$2; shift;; --night-start) val "$1" "${2:-}"; NIGHTSTART=$2; shift;;
  --plant-other-job) P_OTHER=yes;; --plant-clock) val "$1" "${2:-}"; P_CLOCK=$2; shift;;
  --clock-speed) val "$1" "${2:-}"; P_SPEED=$2; shift;; --plant-est-s) val "$1" "${2:-}"; P_EST=$2; shift;;
  *) echo "$USAGE" >&2; refuse "unknown argument '$1'";;
esac; shift; done
hhmm() { case "$1" in [01][0-9]:[0-5][0-9]|2[0-3]:[0-5][0-9]) return 0;; *) return 1;; esac; }
case "$EP" in 2|3) ;; *) echo "$USAGE" >&2; refuse "--epochs is 2 or 3 (night 6's E)";; esac
case "$SWR" in ''|strict|stale-ok) ;; *) refuse "--swap-rule is strict or stale-ok (B232), not '$SWR'";; esac
SWA=${SWR:+--swap-rule $SWR}; SWNOTE=${SWR:+swap rule $SWR (B232)}     # B232: nothing added without --swap-rule
for s in $DSHA $CSHA; do [[ "$s" =~ ^[0-9a-f]{64}$ ]] || refuse "a sha256 pin is 64 lower-case hex characters ('$s')"; done
if [ -z "$NIGHTSTART" ]; then
  [ $DRYRUN = yes ] || [ $CHECKONLY = yes ] || { echo "$USAGE" >&2; refuse "--night-start is required (W106: the time the chain starts, 22:00 before 07:56)"; }
  NIGHTSTART=$(date +%H:%M); [ "$(date +%H%M)" -gt 0755 ] || NIGHTSTART=22:00
fi
hhmm "$NIGHTSTART" || refuse "--night-start is HH:MM"
[[ "${NIGHTSTART/:/}" > 0755 ]] || refuse "--night-start must be later than 07:55"
[ -z "$STARTAT" ] || hhmm "$STARTAT" || refuse "--start-at is HH:MM"
[ $DRYRUN = no ] || [ $CHECKONLY = no ] || refuse "--dry-run and --check-start do not go together"
case "$W$STUBB$DA$CA" in *[[:space:]]*) refuse "paths take no white space";; esac
[ "${DA:+x}" = "${CA:+x}" ] || refuse "--dpo-adapter and --ctl-adapter go together"
if [ $REH = no ]; then
  [ -z "$W$STUBB$P_CLOCK$P_EST" ] && [ $P_OTHER = no ] && [ "$P_SPEED" = 1 ] || refuse "--work, --stub-bin, --clock-speed and --plant-* are for rehearsals only (--rehearse)"
else
  [ -n "$W" ] && [ -n "$STUBB" ] || refuse "a rehearsal needs --work DIR and --stub-bin FILE"
  [ -d "$W" ] || refuse "the rehearsal folder $W does not exist"
  case "$(cd "$W" && pwd -P)/" in "$(pwd -P)/"*) refuse "a rehearsal's --work folder is outside the repository";; esac
  [ -f "$STUBB" ] || refuse "the stub $STUBB does not exist"
fi
export PYTHONUNBUFFERED=1 HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1
N=m8_line_i; LIB=scripts/m8_line_i_lib.py; LIB3=scripts/m8_night3_lib.py; LIB2=scripts/m8_night2_lib.py; PY=.venv/bin/python
if [ $REH = no ]; then
  LI=work/m8/line_i; MARK=work/m8/line_i_e$EP.done
  HB=runs/v3/HEARTBEAT.md; STATUSF=runs/v3/status.json; LEDGER=runs/m8/STUDIO_HOURS.md; LOGS=runs/m8/logs
  GPY=work/m8/venv/bin/python; WK=; SB=; HASHB=--hash-base; OTHERWAIT=60; POLL=10; CLK=; WCLK=
else
  LI=$W/line_i; MARK=$W/line_i_e$EP.done
  HB=$W/HEARTBEAT.md; STATUSF=$W/status.json; LEDGER=$W/STUDIO_HOURS.md; LOGS=$W/logs
  GPY=$PY; WK="--work $W"; SB="--stub-bin $STUBB"; HASHB=--hash-base; OTHERWAIT=0; POLL=0.2
  STUB=$W/stub_status.json; MEMF=$W/stub_mem.json; ROOMF=$W/stub_room.json
  CLOCK=${P_CLOCK:-2026-12-03T02:00:00+01:00}; CLK="--fake-now $CLOCK"; WCLK="--fake-now $CLOCK --clock-speed $P_SPEED"
fi
LOCKF=$LI/line_i.lock; STEPSF=$LI/steps.jsonl; CLOG=$LOGS/${N}_e$EP.log
LA="--epochs $EP $WK${DA:+ --dpo-adapter $DA --ctl-adapter $CA}"
PINS="${DSHA:+--dpo-adapter-sha256 $DSHA }${CSHA:+--ctl-adapter-sha256 $CSHA}"
lib() { $PY $LIB "$@"; }
tilde() { printf '%s' "${1//$HOME/~}"; }
iso() { date +%Y-%m-%dT%H:%M:%S%z; }

if [ $CHECKONLY = yes ]; then lib prep $LA $PINS; exit $?; fi

# ------------------------------------------------------------------------ the plan (--dry-run): every command, nothing written
if [ $DRYRUN = yes ]; then
  lib plan $LA $PINS --night-start $NIGHTSTART --others-wait-min $OTHERWAIT --gpy $GPY $SB; c=$?
  [ -z "$SWR" ] || echo "[plan] $SWNOTE: every train-gate call gets $SWA"
  exit $c
fi

# ------------------------------------------------------------------------ the chain
mkdir -p "$LOGS" "$LI" "$LI/h09"     # scripts/m8_gen.py writes its settings file beside --out and makes no folder
say() { echo "[$N $(date +%H:%M:%S)] $*" | tee -a "$CLOG"; }
hb() { mkdir -p "$(dirname "$HB")"; printf '\n### %s — %s\nneeds_human: %s\n' "$(iso)" "$1" "${2:-no}" >> "$HB"; }
SIGNALED=no; HAVELOCK=no; WPID=; LP_WHAT=; LP_T0=
lib lock acquire --file $LOCKF --pid $$ || exit 2
HAVELOCK=yes
status() { lib status --file $STATUSF --state "$1" --needs-human "$2" --note "$3" --epochs $EP; }
ledger_begin() { LP_WHAT=$1; LP_T0=$(iso); }
ledger_end() { [ -n "$LP_WHAT" ] || return 0; local w=$LP_WHAT; LP_WHAT=; $PY $LIB2 ledger --file $LEDGER --what "$w$1" --start "$LP_T0" --end "$(iso)" >> $CLOG 2>&1 || true; }
on_exit() { rc=$?; trap - EXIT
  [ -z "$LP_WHAT" ] || ledger_end " (B230: the run did not finish, chain exit $rc)"
  [ $SIGNALED = no ] || hb "$N: stopped by a signal (exit $rc)" yes
  [ $HAVELOCK = no ] || lib lock release --file $LOCKF --pid $$
  exit $rc; }
trap on_exit EXIT
trap 'SIGNALED=yes; if [ -n "$WPID" ]; then kill -TERM $WPID 2>/dev/null; else exit 143; fi' TERM
trap 'SIGNALED=yes; if [ -n "$WPID" ]; then kill -TERM $WPID 2>/dev/null; else exit 130; fi' INT
CUR=; CUR_T0=
rnote() { local n=${1:-}; [ -z "$SWNOTE" ] || n="${n:+$n; }$SWNOTE"; printf '%s' "$n"; }    # B232: the rule in every step record
rec() { # STEP STATE RC [NOTE]
  lib step-record --file $STEPSF --step "$1" --state "$2" --start "${CUR_T0:-$(iso)}" --end "$(iso)" --rc "$3" --note "$(rnote "${4:-}")"; }
stop() { # CODE MESSAGE
  local nh=yes; case $1 in 2|5) nh=no;; esac
  say "$2"; hb "$N: $2" $nh
  [ -z "$CUR" ] || rec "$CUR" stopped "$1" "$2"
  if [ "$1" = 2 ]; then status WAITING no "$N: $2 (work/m8/line_i/launch.sh retries in 10 minutes)"
  else status STOPPED $nh "$N: $2"; fi
  exit $1; }

if [ $REH = yes ]; then
  [ -e $STUB ] || $PY $LIB2 stub-status init --file $STUB
  [ -e $ROOMF ] || echo '{"memsize_gib": 512, "cap_gib": 432.3, "model_gib": {}}' > $ROOMF
  [ -e $MEMF ] || echo '{"free_gib": 480, "swap_gb": 0.2}' > $MEMF
fi
if [ -f $MARK ]; then say "$(basename $MARK) exists: nothing to do"; exit 0; fi
for f in $PY $GPY scripts/run_guarded.py $LIB $LIB3 $LIB2 scripts/m8_teacher.py scripts/m8_gen.py; do
  [ -s "$f" ] || stop 6 "input $f is missing or empty"; done
lib prep $LA $PINS --write $HASHB --print-base > $LOGS/${N}_e${EP}_prep.out 2>&1; c=$?
grep -v '^/' $LOGS/${N}_e${EP}_prep.out >> $CLOG
case $c in
  0) grep '^\[prep\]' $LOGS/${N}_e${EP}_prep.out | sed "s/^/[$N] /";;
  4) stop 4 "$(grep -m1 'not started' $LOGS/${N}_e${EP}_prep.out | cut -c1-400)";;
  *) stop 6 "the inputs are refused: $(grep -m1 'REFUSED' $LOGS/${N}_e${EP}_prep.out | cut -c1-400)";;
esac
BASE=$(tail -n 1 $LOGS/${N}_e${EP}_prep.out)
[ -d "$BASE" ] || stop 6 "the base snapshot could not be read from the start check"
if [ -n "$STARTAT" ]; then
  if [ $REH = yes ]; then $PY $LIB2 start-at --at "$STARTAT" $CLK --no-sleep || stop 6 "--start-at"
  else $PY $LIB2 start-at --at "$STARTAT" || stop 6 "--start-at is HH:MM"; fi
fi
status RUNNING no "$N running: line I (E = $EP): I1 fuse DPO, I2 fuse the control, I3 W114 (1), I4/I5 PTQ-4, I6 H-09 (night start $NIGHTSTART); marker $MARK"
hb "$N: started (line I, E = $EP: the fuses and 4-bit exports of night 6's DPO and control; night start $NIGHTSTART${SWNOTE:+; $SWNOTE}$([ $REH = yes ] && echo ', REHEARSAL'))"

simopt() { [ $REH = yes ] && echo "--stub-status $STUB --stub-mem $MEMF --stub-room $ROOMF --no-sleep" || true; }
clockgates() { # EST_SECONDS: the cutoff and W105's 07:00 rule
  $PY $LIB2 cutoff-check --night-start $NIGHTSTART $CLK > $LOGS/${N}_cutoff.out 2>&1; c=$?
  [ $c = 0 ] || stop $([ $c = 5 ] && echo 5 || echo 6) "cutoff: $(cat $LOGS/${N}_cutoff.out)"
  lib clock-gate --night-start $NIGHTSTART --est-s "$1" $CLK > $LOGS/${N}_0700.out 2>&1; c=$?
  cat $LOGS/${N}_0700.out >> $CLOG
  [ $c = 0 ] || stop 5 "$(cat $LOGS/${N}_0700.out)"; }
gates() { # EST_SECONDS: before every guarded run
  clockgates "$1"
  if [ $REH = yes ]; then so=; [ $P_OTHER = no ] || so="planted guarded job"; lib others --wait-min 0 --no-sleep --stub-others "$so"
  else lib others --wait-min $OTHERWAIT; fi 2>&1 | tee -a $CLOG; [ ${PIPESTATUS[0]} = 0 ] \
    || stop 2 "another job runs (see above): nothing new was started"
  $PY $LIB3 train-gate --need-free-gib 150 $SWA $(simopt) 2>&1 | tee -a $CLOG; [ ${PIPESTATUS[0]} = 0 ] \
    || stop 2 "the server or the memory is not free (see above; W2; room 150 GiB, freeze 7.1): nothing new was started"; }
est() { if [ -n "$P_EST" ]; then echo $P_EST; else lib est --step $1; fi; }
maxs() { case $1 in I6) echo 1800;; *) echo 3600;; esac; }
run_g() { # STEP ARM EST WHAT -- CMD...   one guarded run under the watch; returns its code
  local s=$1 arm=$2 e=$3 what=$4 rc; shift 5
  hb "$N: $s ($arm) starting: $what"
  ledger_begin "$what"
  ( exec $PY $LIB watch --step "$s $arm" --log $LOGS/${N}_e${EP}_$(echo $s | tr 'A-Z' 'a-z')_$arm.log --chain-log $CLOG \
      --night-start $NIGHTSTART --est-s $e --max-s $(maxs $s) --poll $POLL $WCLK -- "$@" ) &
  WPID=$!; wait $WPID; rc=$?
  while [ $rc -gt 128 ] && kill -0 $WPID 2>/dev/null; do wait $WPID; rc=$?; done
  WPID=
  ledger_end " (B230, rc $rc)"
  hb "$N: $s ($arm) ended, rc $rc"
  return $rc; }
state_of() { lib step-state --step $1 $LA | tr ' ' '\n' | sed -n "s/^$2=//p"; }
armfail() { # ARM STEP REASON
  lib arm-fail --arm $1 --step $2 --reason "$3" $LA 2>&1 | tee -a $CLOG
  hb "$N: $2: the $1 arm STOPPED: $3; the other arm goes on" yes; }
common_rc() { # STEP ARM RC: the stops every run shares (the clock, a signal)
  case $3 in
    5) stop 5 "STOPPED at the 07:00 rule during $1 ($2) (W105); a rerun resumes";;
    143) exit 143;;
    130) stop 1 "$1 ($2): the guard was stopped by a signal from outside; a rerun resumes";;
  esac; }

fuse_step() { # STEP ARM
  local s=$1 arm=$2 st e C t0 rc
  CUR="$s $arm"; CUR_T0=$(iso); st=$(state_of $s $arm)
  case $st in
    skip) say "$s: the $arm fuse's record exists: skipped"; rec "$s $arm" skipped 0; return 0;;
    blocked) say "$s: the $arm arm stopped earlier ($(lib arm-state --arm $arm $LA)): not run"; rec "$s $arm" blocked 0; return 0;;
  esac
  e=$(est $s)
  say "$s: fuse of the $arm adapter into the BF16 base (planned $((e / 60)) min)"
  gates $e
  C=$(lib command --step $s --arm $arm --gpy $GPY $SB --base $BASE --guarded $LA) || stop 6 "$s: the command could not be built"
  say "$s: $C"
  t0=$(iso)
  run_g $s $arm $e "line I e$EP $s fuse of night 6's $arm adapter into BF16 (mlx_lm fuse, no --dequantize, G1's command) (B230)" -- $C; rc=$?
  common_rc $s $arm $rc
  if [ $rc != 0 ]; then
    armfail $arm $s "the fuse exited $rc (see $LOGS/${N}_e${EP}_$(echo $s | tr 'A-Z' 'a-z')_$arm.log); a .partial folder may remain for the conductor (this chain deletes nothing)"
    rec "$s $arm" failed $rc; return 0
  fi
  lib fuse-finish --arm $arm --start $t0 --end $(iso) $LA 2>&1 | tee -a $CLOG; rc=${PIPESTATUS[0]}
  if [ $rc != 0 ]; then armfail $arm $s "the fused folder failed its checks after the fuse"; rec "$s $arm" failed $rc; return 0; fi
  hb "$N: $s ($arm) done: $(lib arm-state --arm $arm $LA); record $(dirname $LI)/fused/${arm}_e$EP.done"
  rec "$s $arm" done 0; }

w114_step() { # ARM
  local arm=$1 st rc
  CUR="I3 $arm"; CUR_T0=$(iso); st=$(state_of I3 $arm)
  case $st in
    skip) say "I3: W114 (1) on the $arm fuse passed earlier: skipped"; rec "I3 $arm" skipped 0; return 0;;
    blocked) say "I3: the $arm arm has no fuse or stopped earlier ($(lib arm-state --arm $arm $LA)): not run"; rec "I3 $arm" blocked 0; return 0;;
  esac
  clockgates $(est I3)
  say "I3: W114 (1) on the $arm fuse (CPU, numpy; a line per tensor in $LOGS/${N}_e${EP}_i3_$arm.log)"
  lib w114 --arm $arm $LA > $LOGS/${N}_e${EP}_i3_$arm.log 2>&1; rc=$?
  grep -E 'PASS|FAILED|could not' $LOGS/${N}_e${EP}_i3_$arm.log | tail -n 5 | cut -c1-600 | while read -r l; do say "$l"; done
  if [ $rc = 0 ]; then hb "$N: I3 ($arm): W114 (1) passed"; rec "I3 $arm" done 0; return 0; fi
  armfail $arm I3 "W114 (1) failed (exit $rc; $(basename $LI)/w114_${arm}_e$EP.json): the export of this arm is not made"
  rec "I3 $arm" failed $rc; }

ptq_step() { # STEP ARM
  local s=$1 arm=$2 st e C t0 rc lg off
  CUR="$s $arm"; CUR_T0=$(iso); st=$(state_of $s $arm)
  case $st in
    skip) say "$s: the $arm export's record exists: skipped"; rec "$s $arm" skipped 0; return 0;;
    blocked) say "$s: the $arm arm has not passed W114 (1) or stopped earlier ($(lib arm-state --arm $arm $LA)): no export"; rec "$s $arm" blocked 0; return 0;;
  esac
  e=$(est $s)
  say "$s: PTQ-4 of the $arm fuse (P-36, group-64 affine; planned $((e / 60)) min)"
  gates $e
  C=$(lib command --step $s --arm $arm --gpy $GPY $SB --base $BASE --guarded $LA) || stop 6 "$s: the command could not be built"
  say "$s: $C"
  lg=$LOGS/${N}_e${EP}_$(echo $s | tr 'A-Z' 'a-z')_$arm.log; off=$(stat -f %z $lg 2>/dev/null || echo 0)
  t0=$(iso)
  run_g $s $arm $e "line I e$EP $s PTQ-4 of the $arm fuse (mlx_lm convert -q 4 bits, group 64, affine; P-36) (B230)" -- $C; rc=$?
  common_rc $s $arm $rc
  if [ $rc != 0 ]; then
    armfail $arm $s "the convert exited $rc (see $lg); a .partial folder may remain for the conductor (this chain deletes nothing)"
    rec "$s $arm" failed $rc; return 0
  fi
  lib ptq-finish --arm $arm --start $t0 --end $(iso) --log $lg --log-offset $off --gpy $GPY $SB $LA 2>&1 | tee -a $CLOG; rc=${PIPESTATUS[0]}
  if [ $rc != 0 ]; then armfail $arm $s "the export failed its checks after the convert"; rec "$s $arm" failed $rc; return 0; fi
  hb "$N: $s ($arm) done; record $(dirname $LI)/exports/${arm}_e$EP-4bit.done"
  rec "$s $arm" done 0; }

h09_step() { # ARM
  local arm=$1 st e C rc attempt=1
  CUR="I6 $arm"; CUR_T0=$(iso); st=$(state_of I6 $arm)
  case $st in
    skip) say "I6: H-09 on the $arm export passed earlier: skipped"; rec "I6 $arm" skipped 0; return 0;;
    blocked) say "I6: the $arm arm has no export or stopped earlier ($(lib arm-state --arm $arm $LA)): not run"; rec "I6 $arm" blocked 0; return 0;;
  esac
  lib h09-static --arm $arm $LA 2>&1 | tee -a $CLOG; rc=${PIPESTATUS[0]}
  if [ $rc != 0 ]; then
    lib h09-finish --arm $arm $LA >> $CLOG 2>&1
    armfail $arm I6 "H-09's static checks failed (config, tokenizer or conversion; see $CLOG): no load"; rec "I6 $arm" failed $rc; return 0
  fi
  e=$(est I6)
  C=$(lib command --step I6 --arm $arm --gpy $GPY $SB --base $BASE --guarded $LA) || stop 6 "I6: the command could not be built"
  while :; do
    say "I6: H-09's load and greedy generation on the $arm export (planned $((e / 60)) min): $C"
    gates $e
    run_g I6 $arm $e "line I e$EP I6 H-09 load and a 2-prompt greedy generation (64 tokens) on the $arm 4-bit export (B230)" -- $C; rc=$?
    common_rc I6 $arm $rc
    case $rc in
      0) break;;
      3) armfail $arm I6 "m8_gen refused the export (exit 3: the template, settings or stop-token check; see its log)"; rec "I6 $arm" failed 3; return 0;;
      *) if [ $attempt = 1 ]; then say "I6 ($arm): exit $rc: tried once more after its gates (m8_gen resumes)"; attempt=2; continue; fi
         armfail $arm I6 "the generation failed twice (exit $rc)"; rec "I6 $arm" failed $rc; return 0;;
    esac
  done
  lib h09-finish --arm $arm $LA 2>&1 | tee -a $CLOG; rc=${PIPESTATUS[0]}
  if [ $rc != 0 ]; then armfail $arm I6 "H-09 failed (see $(basename $LI)/h09_${arm}_e$EP.json)"; rec "I6 $arm" failed $rc; return 0; fi
  hb "$N: I6 ($arm): H-09 passed"
  rec "I6 $arm" done 0; }

fuse_step I1 dpo
fuse_step I2 ctl
w114_step dpo
w114_step ctl
ptq_step I4 dpo
ptq_step I5 ctl
h09_step dpo
h09_step ctl
CUR=
lib marker $LA > $LOGS/${N}_e${EP}_marker.out 2>&1; mrc=$?
cat $LOGS/${N}_e${EP}_marker.out >> $CLOG
[ -f $MARK ] || stop 3 "the marker $MARK could not be written"
READY=$(sed -n 's/^\[marker\] [^:]*: //p' $LOGS/${N}_e${EP}_marker.out)
if [ $mrc = 0 ]; then
  hb "$N: done: I1 to I6, E = $EP, all four arms ready for line J ($READY)$([ $REH = yes ] && echo ', REHEARSAL'); marker $MARK"
  status DONE no "$N done (E = $EP): $READY; marker $MARK"
  say "done: $READY; ledger rows in $(tilde $LEDGER); marker $MARK"
  exit 0
fi
hb "$N: ended with an arm stopped (E = $EP): $READY; marker $MARK; see the .failed markers in $LI" yes
status STOPPED yes "$N ended with an arm stopped (E = $EP): $READY; marker $MARK"
say "ended with an arm stopped: $READY; marker $MARK (exit 3)"
exit 3
