#!/bin/bash
# M8 (KAF-5) B223: night 5's chain, the fit plan's line H (freeze 1.2 and 4.2): DPO and its matched control, both from LoRA's final SFT
# adapter (P-48), in the pinned mlx-lm-lora fork (work/m8/mlx-lm-lora at 9959098), each resumable and each with its own done file:
#   H1  DPO: train_mode dpo, sigmoid, beta 0.1, the reference G1's fused checkpoint work/m8/fused/sft_lora (P-12 passed, or a failed
#       P-12 overridden by the conductor's ruling, B225: below), on every pair of the DPO file (H-18, scripts/m8_pairs_assemble.py
#       assemble: dpo/train.jsonl, kaf5_prerendered_v1).
#   H2  the matched control: train_mode sft on the control rows (the chosen sequences of exactly the DPO pairs, the same ids in the
#       same order; B222's control/train.jsonl), with the same start, schedule, trainer and settings (KAF-5's matching sentence, 1.2).
#   H3  none: the freeze places no development answers of the DPO and control models in line H; they are later work (line I: the
#       fuses and 4-bit exports of each arm; line J: Q4's answers; line L: P-18's 40 development answers at 4-bit).
# Everything is derived from the DPO file (scripts/m8_night5_lib.py prep): n (a multiple of 8, at least 16), iters n, n / 8 optimiser
# steps, P-52's schedule, P-55's save_every and steps_per_report; the four YAMLs (start and resume, per arm) are written once into
# work/m8/night5/ with their sha256 in the log, and the data copies into work/m8/night5/data/{dpo,ctl}/train.jsonl.
# The optimiser (R7) is OPEN for this stage: the YAMLs carry the freeze's proposal (adam, betas 0.9/0.999, eps 1e-8, no bias
# correction) for the conductor's ruling.
#
#   scripts/m8_night5.sh --dpo F --dpo-sha256 S --control F --control-sha256 S --manifest F [--manifest-sha256 S]
#                        [--p12-ruling FILE --p12-ruling-sha256 SHA] [--epochs E] --night-start HH:MM [--start-at HH:MM]
#                        [--dry-run | --check-start]
#
# B229, night 6 (the Owner's item 63): --epochs E, 1 (the default: night 5 exactly, the same YAML bytes, paths and records), 2 or 3
# (anything else: exit 6). E > 1 reruns H1 and H2 from LoRA's final SFT adapter (a fresh run, not a continuation of night 5) over the
# same pinned pairs: iters E x n, S = E x n / 8 updates, the schedule's form over S (warmup 1 from 1e-5, cosine from 2e-5 over S - 1 to
# 2e-6), save_every 8 (a checkpoint at every update), every other value as night 5's. Its files are night 6's own: work/m8/night6/
# (YAMLs, data copies, runs, record.json with the row order of every update, steps, sessions, the lock night6.lock), the marker
# work/m8/night6.done (an existing one is refused, exit 6), the logs runs/m8/logs/m8_night6*; the step labels H1eE and H2eE in
# HEARTBEAT, status.json, the ledger rows ("night 6 H1e3 ...", B229) and the end notice. Night 5's outputs are never written. Its
# launcher and notifier: work/m8/night6/launch.sh and notify.sh. The estimates use night 5's measured rates (DPO 2.18 min, the control
# 0.82 min an iteration, about 2 min a load).
#
# B225, the ruled path past a failed P-12: when work/m8/parity/p12.failed exists, the start check refuses (exit 6) unless both
# --p12-ruling FILE and --p12-ruling-sha256 SHA are given, FILE's sha256 is SHA and one of FILE's lines (stripped) is exactly
# `P-12 RULING: proceed for G3 and DPO; exports wait`; then the fused reference is accepted without p12.done, and the ruling (path,
# sha256) goes into the chain log, HEARTBEAT, the step records, record.json, the marker and the end notice. The ruling never writes
# p12.done and never removes p12.failed. Only one of the two options: refused (exit 6). Any export stays blocked: no export step
# exists in this chain (line I's fuses and exports are later work).
#
# Refused at once, before any load (exit 6): a pin that differs, a bad row, n not a multiple of 8 or under 16, the control not the DPO
# pairs' chosen sequences, the manifest without both sha256, the fork not at 9959098 or changed, a YAML key the fork would ignore, a
# start adapter or reference that does not match its record (train.done: steps 27, LoRA's config hash, the adapter's sha256; 240
# tensors, 28,672,000 elements; sft_lora.done's tree hash recomputed, its adapter, adapter config and train.done sha256 the start
# adapter's; the base revision); an earlier step's output missing (the start adapter, train.done, the fused folder, sft_lora.done,
# P-12's p12.done): "not started", exit 4. A real run also re-encodes every row with the base tokenizer before its first load (the
# fork's own row check; tokenizer files only).
# Gates before every guarded run (W106: --night-start is the time the chain starts, 22:00 before 07:56; fixed for the night):
#   cutoff    night 2's cutoff-check with --night-start (closed from 07:55 to the night's start; exit 5)
#   07:00     W105: from 07:00 to the night's start a run starts only if its own estimate ends by 10:00 (exit 5 otherwise)
#   others    no other guarded job, trainer, teacher or generation job (waits 60 min, then exit 2)
#   server    night 3's train-gate, unchanged (W2: no active or waiting request, waits 10 min), with this step's memory bar: H1 220 GiB
#             (PROPOSED: DPO's measured 172.1 GB = 160.3 GiB peak, B107, plus about 35 %), H2 150 GiB (ruled, freeze 7.1); swap < 1 GB.
#             This chain loads and unloads nothing on the server and sends it no request (W84's pre-step is the launcher's).
#             B232, opt-in: --swap-rule stale-ok is passed to every train-gate call (swap of 1 GB or more passes only on two quiet
#             vm_stat reads 30 s apart: Pageouts and Swapouts unchanged, the swap not grown, room >= the bar + 30 GiB); the rule goes
#             into the HEARTBEAT start line and the step records. Without the option (or with strict) the gate is today's.
#   lock      work/m8/night5/night5.lock, taken at the start (a live holder: exit 2)
# Each run: scripts/run_guarded.py --stall-min 20 --max-restarts 0 --other-retries 0 (one report line per pair at 126 s a pair; the
# longest silence is the two loads and the first pair) around `work/m8/venv/bin/python -m mlx_lm_lora.train -c YAML`, or the resume
# YAML with --resume-checkpoint <the newest complete checkpoint> (scripts/m8_pref_ckpt.py); a failed run is tried once more after its
# gates, and resumes. The watch repeats the report lines in the chain log, checks the trainable count (28.672M; another count: SIGTERM
# to the guard, exit 3) and applies W105's 07:00 rule (at 07:00 the run continues if its own estimate ends by 10:00, else SIGTERM to its
# GUARD; SIGTERM at 10:00 to a run allowed past 07:00; never SIGKILL, never the trainer).
# After each run (exit 3 on a failure): the final state (iteration n, optimizer_step n / 8, trained_tokens > 0), the final adapter's
# 240 tensors and 28,672,000 elements, adapter_config.json, the trainable line in every session, report lines 1 to n all finite, the
# final save; then hN.done with the tokens (the fork's trained_tokens and the file's sequence and answer tokens), the wall time over its
# sessions and the peak memory (FIXED records).
# Exit codes: 0 done (work/m8/night5.done)   1 a run failed twice   2 refused at a gate (another job, the server, the memory, the lock):
#   nothing new started; work/m8/night5/launch.sh retries in 10 minutes   3 a check after a run failed, a wrong trainable count, or a
#   done file that does not match   4 not started: an earlier step's output is missing   5 the cutoff or the 07:00 rule (a rerun
#   resumes)   6 refused: arguments or inputs (not retried)   143 signalled
# Records: one runs/m8/STUDIO_HOURS.md row per guarded run (night 2's `ledger`; "night 5 H1|H2 ..., line H (B223)"); HEARTBEAT lines at
# the start, at each run and at every stop; runs/v3/status.json; work/m8/night5/steps.jsonl (one line per step end, read by the end
# notice) and sessions.jsonl (one line per guarded run); the marker work/m8/night5.done.
# --dry-run prints every command, gate, estimate, path and YAML value and checks the inputs in memory (writes nothing). --check-start
# runs the input and earlier-step checks only (0, 4 or 6). Rehearsal (tests): --rehearse --work DIR --stub-bin FILE, every path under
# DIR (scripts/m8_night5_lib.py Layout), stub server status, memory and room in DIR/stub_*.json, the stub trainer run as
# `.venv/bin/python FILE -c YAML ...`; plants: --plant-other-job, --plant-clock ISO (the clock at the start), --clock-speed X (the clock
# runs X times faster inside a run's watch), --plant-est-s S (every run's planned duration).
set -u
cd "$(dirname "$0")/.." || exit 6
USAGE="usage: scripts/m8_night5.sh --dpo F --dpo-sha256 S --control F --control-sha256 S --manifest F [--manifest-sha256 S] [--p12-ruling FILE --p12-ruling-sha256 SHA] [--epochs 1|2|3] [--swap-rule strict|stale-ok] --night-start HH:MM [--start-at HH:MM] [--dry-run | --check-start] [--rehearse --work DIR --stub-bin FILE [plants]] (see the header)"
refuse() { echo "REFUSED: $1; nothing started" >&2; exit 6; }
DRYRUN=no; CHECKONLY=no; REH=no; W=; STUBB=; STARTAT=; NIGHTSTART=; P_OTHER=no; P_CLOCK=; P_SPEED=1; P_EST=
DPO=; DSHA=; CTL=; CSHA=; MAN=; MSHA=; RUL=; RSHA=; EPOCHS=1; SWR=
val() { [ -n "${2:-}" ] || refuse "$1 needs a value"; }
while [ $# -gt 0 ]; do case $1 in
  --dry-run) DRYRUN=yes;; --check-start) CHECKONLY=yes;; --rehearse) REH=yes;;
  --dpo) val "$1" "${2:-}"; DPO=$2; shift;; --dpo-sha256) val "$1" "${2:-}"; DSHA=$2; shift;;
  --control) val "$1" "${2:-}"; CTL=$2; shift;; --control-sha256) val "$1" "${2:-}"; CSHA=$2; shift;;
  --manifest) val "$1" "${2:-}"; MAN=$2; shift;; --manifest-sha256) val "$1" "${2:-}"; MSHA=$2; shift;;
  --p12-ruling) val "$1" "${2:-}"; RUL=$2; shift;; --p12-ruling-sha256) val "$1" "${2:-}"; RSHA=$2; shift;;
  --epochs) val "$1" "${2:-}"; EPOCHS=$2; shift;; --swap-rule) val "$1" "${2:-}"; SWR=$2; shift;;
  --work) val "$1" "${2:-}"; W=$2; shift;; --stub-bin) val "$1" "${2:-}"; STUBB=$2; shift;;
  --start-at) val "$1" "${2:-}"; STARTAT=$2; shift;; --night-start) val "$1" "${2:-}"; NIGHTSTART=$2; shift;;
  --plant-other-job) P_OTHER=yes;; --plant-clock) val "$1" "${2:-}"; P_CLOCK=$2; shift;;
  --clock-speed) val "$1" "${2:-}"; P_SPEED=$2; shift;; --plant-est-s) val "$1" "${2:-}"; P_EST=$2; shift;;
  *) echo "$USAGE" >&2; refuse "unknown argument '$1'";;
esac; shift; done
hhmm() { case "$1" in [01][0-9]:[0-5][0-9]|2[0-3]:[0-5][0-9]) return 0;; *) return 1;; esac; }
case "$EPOCHS" in 1|2|3) ;; *) refuse "--epochs is 1, 2 or 3 (B229), not '$EPOCHS'";; esac
case "$SWR" in ''|strict|stale-ok) ;; *) refuse "--swap-rule is strict or stale-ok (B232), not '$SWR'";; esac
SWA=${SWR:+--swap-rule $SWR}; SWNOTE=${SWR:+swap rule $SWR (B232)}     # B232: nothing added without --swap-rule
[ -n "$DPO" ] && [ -n "$DSHA" ] && [ -n "$CTL" ] && [ -n "$CSHA" ] && [ -n "$MAN" ] \
  || { echo "$USAGE" >&2; refuse "--dpo, --dpo-sha256, --control, --control-sha256 and --manifest are required (each input is pinned)"; }
for s in "$DSHA" "$CSHA" "${MSHA:-0000000000000000000000000000000000000000000000000000000000000000}"; do
  [[ "$s" =~ ^[0-9a-f]{64}$ ]] || refuse "a sha256 pin is 64 lower-case hex characters ('$s')"; done
if [ -z "$NIGHTSTART" ]; then
  [ $DRYRUN = yes ] || [ $CHECKONLY = yes ] || { echo "$USAGE" >&2; refuse "--night-start is required (W106: the time the chain starts, 22:00 before 07:56)"; }
  NIGHTSTART=$(date +%H:%M); [ "$(date +%H%M)" -gt 0755 ] || NIGHTSTART=22:00
fi
hhmm "$NIGHTSTART" || refuse "--night-start is HH:MM"
[[ "${NIGHTSTART/:/}" > 0755 ]] || refuse "--night-start must be later than 07:55"
[ -z "$STARTAT" ] || hhmm "$STARTAT" || refuse "--start-at is HH:MM"
[ $DRYRUN = no ] || [ $CHECKONLY = no ] || refuse "--dry-run and --check-start do not go together"
case "$W$STUBB$DPO$CTL$MAN$RUL$RSHA" in *[[:space:]]*) refuse "paths take no white space";; esac
[ "${RUL:+x}" = "${RSHA:+x}" ] || refuse "--p12-ruling and --p12-ruling-sha256 go together"
if [ $REH = no ]; then
  [ -z "$W$STUBB$P_CLOCK$P_EST" ] && [ $P_OTHER = no ] && [ "$P_SPEED" = 1 ] || refuse "--work, --stub-bin, --clock-speed and --plant-* are for rehearsals only (--rehearse)"
else
  [ -n "$W" ] && [ -n "$STUBB" ] || refuse "a rehearsal needs --work DIR and --stub-bin FILE"
  [ -d "$W" ] || refuse "the rehearsal folder $W does not exist"
  case "$(cd "$W" && pwd -P)/" in "$(pwd -P)/"*) refuse "a rehearsal's --work folder is outside the repository";; esac
  [ -f "$STUBB" ] || refuse "the stub $STUBB does not exist"
fi
export PYTHONUNBUFFERED=1 HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1
# B229: E = 1 is night 5 (every name and path as before); E > 1 is night 6 (its own folder, marker, lock, logs and labels)
if [ "$EPOCHS" = 1 ]; then NT=5; BR=B223; EPA=; else NT=6; BR=B229; EPA="--epochs $EPOCHS"; fi
N=m8_night$NT; LIB=scripts/m8_night5_lib.py; LIB3=scripts/m8_night3_lib.py; LIB2=scripts/m8_night2_lib.py; PY=.venv/bin/python
if [ $REH = no ]; then
  N5=work/m8/night$NT; MARK=work/m8/night$NT.done
  HB=runs/v3/HEARTBEAT.md; STATUSF=runs/v3/status.json; LEDGER=runs/m8/STUDIO_HOURS.md; LOGS=runs/m8/logs
  TPY=work/m8/venv/bin/python; TRAIN="-m mlx_lm_lora.train"; WK=; FORKPIN=; OTHERWAIT=60; POLL=10; CLK=; WCLK=
else
  N5=$W/night$NT; MARK=$W/night$NT.done
  HB=$W/HEARTBEAT.md; STATUSF=$W/status.json; LEDGER=$W/STUDIO_HOURS.md; LOGS=$W/logs
  TPY=$PY; TRAIN=$STUBB; WK="--work $W"; FORKPIN=--no-fork-pin; OTHERWAIT=0; POLL=0.2
  STUB=$W/stub_status.json; MEMF=$W/stub_mem.json; ROOMF=$W/stub_room.json
  CLOCK=${P_CLOCK:-2026-12-03T21:30:00+01:00}; CLK="--fake-now $CLOCK"; WCLK="--fake-now $CLOCK --clock-speed $P_SPEED"
fi
LOCKF=$N5/night$NT.lock; STEPSF=$N5/steps.jsonl; CLOG=$LOGS/$N.log
INPUTS="--dpo $DPO --dpo-sha256 $DSHA --control $CTL --control-sha256 $CSHA --manifest $MAN${MSHA:+ --manifest-sha256 $MSHA}${RUL:+ --p12-ruling $RUL --p12-ruling-sha256 $RSHA} $WK $FORKPIN $EPA"
WK="$WK $EPA"      # every lib call that takes --work takes the epochs too (nothing added at E = 1)
lib() { $PY $LIB "$@"; }
lab() { if [ "$EPOCHS" = 1 ]; then echo "$1"; else echo "${1}e$EPOCHS"; fi; }     # H1, H2 / H1e3, H2e3
tilde() { printf '%s' "${1//$HOME/~}"; }
iso() { date +%Y-%m-%dT%H:%M:%S%z; }
lower() { echo "$1" | tr 'A-Z' 'a-z'; }
sub() { case $1 in H1) echo dpo;; H2) echo ctl;; esac; }
room() { case $1 in H1) echo 220;; H2) echo 150;; esac; }    # GiB; H1 PROPOSED for the conductor's ruling, H2 ruled (freeze 7.1)
what() { case $1 in H1) echo "DPO (sigmoid, beta 0.1, reference the fused SFT)";; H2) echo "the matched control (SFT on the DPO pairs' chosen answers)";; esac; }
yamlf() { if [ "${2:-}" = resume ]; then echo "$N5/$(lower $1)_$(sub $1)_resume.yaml"; else echo "$N5/$(lower $1)_$(sub $1).yaml"; fi; }
slog() { echo "$LOGS/${N}_$(lower $(lab $1)).log"; }
gargs() { lib guard-args --step $1 --log $(slog $1) --heartbeat $HB $EPA; }

if [ $CHECKONLY = yes ]; then lib prep $INPUTS; exit $?; fi

# ------------------------------------------------------------------------ the plan (--dry-run): every command, nothing written
if [ $DRYRUN = yes ]; then
  lib plan $INPUTS --night-start $NIGHTSTART --others-wait-min $OTHERWAIT --show-yaml --tpy $TPY --train "$TRAIN"; c=$?
  [ -z "$SWR" ] || echo "[plan] $SWNOTE: every train-gate call gets $SWA"
  exit $c
fi

# ------------------------------------------------------------------------ the chain
mkdir -p "$LOGS" "$N5"
say() { echo "[$N $(date +%H:%M:%S)] $*" | tee -a "$CLOG"; }
hb() { mkdir -p "$(dirname "$HB")"; printf '\n### %s — %s\nneeds_human: %s\n' "$(iso)" "$1" "${2:-no}" >> "$HB"; }
SIGNALED=no; HAVELOCK=no; WPID=; LP_WHAT=; LP_T0=
lib lock acquire --file $LOCKF --pid $$ $EPA || exit 2
HAVELOCK=yes
status() { lib status --file $STATUSF --state "$1" --needs-human "$2" --note "$3" $EPA; }
ledger_begin() { LP_WHAT=$1; LP_T0=$(iso); }
ledger_end() { [ -n "$LP_WHAT" ] || return 0; local w=$LP_WHAT; LP_WHAT=; $PY $LIB2 ledger --file $LEDGER --what "$w$1" --start "$LP_T0" --end "$(iso)" >> $CLOG 2>&1 || true; }
on_exit() { rc=$?; trap - EXIT
  [ -z "$LP_WHAT" ] || ledger_end " ($BR: the run did not finish, chain exit $rc)"
  [ $SIGNALED = no ] || hb "$N: stopped by a signal (exit $rc)" yes
  [ $HAVELOCK = no ] || lib lock release --file $LOCKF --pid $$ $EPA
  exit $rc; }
trap on_exit EXIT
trap 'SIGNALED=yes; if [ -n "$WPID" ]; then kill -TERM $WPID 2>/dev/null; else exit 143; fi' TERM
trap 'SIGNALED=yes; if [ -n "$WPID" ]; then kill -TERM $WPID 2>/dev/null; else exit 130; fi' INT
CUR=; CUR_T0=
rnote() { local n=${1:-}; [ -z "$SWNOTE" ] || n="${n:+$n; }$SWNOTE"; printf '%s' "$n"; }    # B232: the rule in every step record
rec() { # STEP STATE RC [COUNTS-JSON] [NOTE]
  lib step-record --file $STEPSF --step "$1" --state "$2" --start "${CUR_T0:-$(iso)}" --end "$(iso)" --rc "$3" ${4:+--counts "$4"} --note "$(rnote "${5:-}")"; }
stop() { # CODE MESSAGE
  local nh=yes; case $1 in 2|5) nh=no;; esac
  say "$2"; hb "$N: $2" $nh
  [ -z "$CUR" ] || rec "$CUR" stopped "$1" "" "$2"
  if [ "$1" = 2 ]; then status WAITING no "$N: $2 (work/m8/night$NT/launch.sh retries in 10 minutes)"
  else status STOPPED $nh "$N: $2"; fi
  exit $1; }

if [ $REH = yes ]; then
  [ -e $STUB ] || $PY $LIB2 stub-status init --file $STUB
  [ -e $ROOMF ] || echo '{"memsize_gib": 512, "cap_gib": 432.3, "model_gib": {}}' > $ROOMF
  [ -e $MEMF ] || echo '{"free_gib": 480, "swap_gb": 0.2}' > $MEMF
fi
if [ -f $MARK ]; then
  [ "$EPOCHS" = 1 ] || stop 6 "REFUSED: $(basename $MARK) exists: night 6 (E = $EPOCHS) is done; nothing is started or overwritten"
  say "night5.done exists: nothing to do"; exit 0; fi
for f in $PY $TPY scripts/run_guarded.py $LIB $LIB3 $LIB2 scripts/m8_teacher.py scripts/m8_pref_ckpt.py $DPO $CTL $MAN; do
  [ -s "$f" ] || stop 6 "input $f is missing or empty"; done
[ $REH = yes ] || [ -s work/m8/mlx-lm-lora/mlx_lm_lora/train.py ] || stop 6 "the fork work/m8/mlx-lm-lora is missing"
lib prep $INPUTS --write > $LOGS/${N}_prep.out 2>&1; c=$?
cat $LOGS/${N}_prep.out >> $CLOG
case $c in
  0) grep -E '^\[prep\] (derived|planned|DPO file|control rows|reference|start adapter|P-12)|\.yaml sha256' $LOGS/${N}_prep.out | sed "s/^/[$N] /";;
  4) stop 4 "$(grep -m1 'not started' $LOGS/${N}_prep.out | cut -c1-400)";;
  *) stop 6 "the inputs are refused: $(grep -m1 'REFUSED' $LOGS/${N}_prep.out | cut -c1-400)";;
esac
NPAIRS=$($PY -c 'import json,sys; print(json.load(open(sys.argv[1]))["n"])' $N5/record.json) || stop 6 "$N5/record.json cannot be read"
NITERS=$($PY -c 'import json,sys; r=json.load(open(sys.argv[1])); print(r["derived"]["iters"])' $N5/record.json) || stop 6 "$N5/record.json cannot be read"
NSTEPS=$((NITERS / 8))
# B225: a failed P-12 passes prep only under the conductor's accepted ruling (record.json's earlier.p12_ruling_sha256). The ruling
# covers DPO's reference only; it never writes p12.done or removes p12.failed. Any export stays blocked: none exists in this chain.
P12R=$($PY -c 'import json,sys; print((json.load(open(sys.argv[1])).get("earlier") or {}).get("p12_ruling_sha256") or "")' $N5/record.json) \
  || stop 6 "$N5/record.json cannot be read"
P12NOTE=
if [ -n "$P12R" ]; then
  P12NOTE="P-12 failed; the fused reference accepted under ruling $P12R ($(tilde "$RUL"))"
  say "P-12: FAILED (p12.failed kept, no p12.done); the fused reference is accepted under the conductor's ruling $(tilde "$RUL") (sha256 $P12R); the exports wait for the Owner (none in this chain)"
  hb "$N: P-12 failed; DPO's reference (the fused checkpoint) is accepted under the conductor's ruling $(tilde "$RUL") (sha256 $P12R); the exports wait for the Owner"
fi
BASE=$(lib base $WK) || stop 4 "the base snapshot named in base_download.done is missing"
if [ -n "$STARTAT" ]; then
  if [ $REH = yes ]; then $PY $LIB2 start-at --at "$STARTAT" $CLK --no-sleep || stop 6 "--start-at"
  else $PY $LIB2 start-at --at "$STARTAT" || stop 6 "--start-at is HH:MM"; fi
fi
if [ "$EPOCHS" = 1 ]; then
  status RUNNING no "$N running: line H, H1 DPO then H2 the matched control, $NPAIRS pairs (night start $NIGHTSTART); marker $MARK"
  hb "$N: started (line H: H1 DPO, then H2 the matched control; $NPAIRS pairs, $((NPAIRS / 8)) optimiser steps each; night start $NIGHTSTART${SWNOTE:+; $SWNOTE}$([ $REH = yes ] && echo ', REHEARSAL'))"
else
  status RUNNING no "$N running: line H rerun at E = $EPOCHS, $(lab H1) DPO then $(lab H2) the matched control, $NPAIRS pairs x $EPOCHS epochs = $NITERS iterations (night start $NIGHTSTART); marker $MARK"
  hb "$N: started (B229, line H rerun at E = $EPOCHS epochs: $(lab H1) DPO, then $(lab H2) the matched control, each a fresh run from LoRA's final SFT adapter; $NPAIRS pairs x $EPOCHS = $NITERS iterations, $NSTEPS optimiser steps each; night start $NIGHTSTART${SWNOTE:+; $SWNOTE}$([ $REH = yes ] && echo ', REHEARSAL'))"
fi

simopt() { [ $REH = yes ] && echo "--stub-status $STUB --stub-mem $MEMF --stub-room $ROOMF --no-sleep" || true; }
gates() { # EST_SECONDS ROOM_GIB: before every guarded run
  $PY $LIB2 cutoff-check --night-start $NIGHTSTART $CLK > $LOGS/${N}_cutoff.out 2>&1; c=$?
  [ $c = 0 ] || stop $([ $c = 5 ] && echo 5 || echo 6) "cutoff: $(cat $LOGS/${N}_cutoff.out)"
  lib clock-gate --night-start $NIGHTSTART --est-s "$1" $CLK > $LOGS/${N}_0700.out 2>&1; c=$?
  cat $LOGS/${N}_0700.out >> $CLOG
  [ $c = 0 ] || stop 5 "$(cat $LOGS/${N}_0700.out)"
  if [ $REH = yes ]; then so=; [ $P_OTHER = no ] || so="planted guarded job"; lib others --wait-min 0 --no-sleep --stub-others "$so"
  else lib others --wait-min $OTHERWAIT; fi 2>&1 | tee -a $CLOG; [ ${PIPESTATUS[0]} = 0 ] \
    || stop 2 "another job runs (see above): nothing new was started"
  $PY $LIB3 train-gate --need-free-gib $2 $SWA $(simopt) 2>&1 | tee -a $CLOG; [ ${PIPESTATUS[0]} = 0 ] \
    || stop 2 "the server or the memory is not free (see above; W2; room $2 GiB): nothing new was started"; }
run_g() { # STEP EST START_IT WHAT -- CMD...   one guarded run under the watch; returns its code
  local s=$1 est=$2 it=$3 what=$4 l t0 rc; shift 5
  l=$(lower $s); t0=$(iso)
  hb "$N: $(lab $s) starting at iteration $((it + 1)) of $NITERS: $what"
  ledger_begin "$what"
  ( exec $PY $LIB watch --step $s --log $(slog $s) --chain-log $CLOG --night-start $NIGHTSTART --est-s $est \
      --total $NITERS --start-it $it --poll $POLL $WCLK $EPA -- $TPY scripts/run_guarded.py $(gargs $s) -- "$@" ) &
  WPID=$!; wait $WPID; rc=$?
  while [ $rc -gt 128 ] && kill -0 $WPID 2>/dev/null; do wait $WPID; rc=$?; done
  WPID=
  ledger_end " ($BR, rc $rc)"
  lib session --step $s --start "$t0" --end "$(iso)" --rc $rc $WK
  hb "$N: $(lab $s) ended, rc $rc"
  return $rc; }
run_step() { # STEP: skip on its done file; else the run (start, or resume from the newest checkpoint), once more on a failure
  local s=$1 attempt=1 st dir it e y ra rc C
  CUR=$s; CUR_T0=$(iso)
  if [ -f $N5/$(lower $s).done ]; then
    C=$(lib check-done --step $s $WK 2>>$CLOG) || stop 3 "$(lab $s): $(lower $s).done exists but does not match the record, the YAML or the data (see $CLOG)"
    say "$(lab $s): $(lower $s).done exists: skipped ($C)"; rec $(lab $s) skipped 0 "$C" "$P12NOTE"; return 0
  fi
  if [ $REH = no ]; then
    $TPY $LIB preflight --step $s --tokenizer $BASE $EPA 2>&1 | tee -a $CLOG; [ ${PIPESTATUS[0]} = 0 ] || stop 6 "$(lab $s): the rows fail the fork's check with the base tokenizer (see above)"
  fi
  while :; do
    read -r st dir it <<<"$(lib state --step $s $WK)"
    case $st in
      trained) say "$(lab $s): the final checkpoint exists: no run"; break;;
      resume) y=$(yamlf $s resume); ra="--resume-checkpoint $dir"; say "$(lab $s): resumes from $(tilde $dir) (iteration $it of $NITERS)";;
      start) y=$(yamlf $s); ra=; it=0;;
      *) stop 3 "$(lab $s): the run's state cannot be read ('$st')";;
    esac
    e=$(lib est --step $s --from-it $it $WK); [ -z "$P_EST" ] || e=$P_EST
    say "$(lab $s): $(what $s): iterations $((it + 1)) to $NITERS, planned $((e / 60)) min; YAML $(tilde $y)"
    gates $e $(room $s)
    if [ "$EPOCHS" = 1 ]; then LW="night 5 $s $(what $s), $NPAIRS pairs, $((NPAIRS / 8)) optimiser steps, line H"
    else LW="night 6 $(lab $s) $(what $s), $NPAIRS pairs x $EPOCHS epochs = $NITERS iterations, $NSTEPS optimiser steps, line H"; fi
    run_g $s $e $it "$LW" -- $TPY $TRAIN -c $y $ra; rc=$?
    case $rc in
      0) ;;
      5) stop 5 "STOPPED at the 07:00 rule during $(lab $s) (W105); a rerun resumes from its newest checkpoint";;
      3) stop 3 "$(lab $s): the trainable count is not 28,672,000 (see $CLOG); SIGTERM went to the guard";;
      143) exit 143;;
      130) stop 1 "$(lab $s): the guard was stopped by a signal from outside; a rerun resumes";;
      *) if [ $attempt = 1 ]; then say "$(lab $s): exit $rc: tried once more after its gates (it resumes from its newest checkpoint)"; attempt=2; continue; fi
         stop 1 "$(lab $s) failed twice (exit $rc; see $(slog $s))";;
    esac
    read -r st dir it <<<"$(lib state --step $s $WK)"
    [ "$st" = trained ] && break
    stop 3 "$(lab $s): the trainer exited 0 without its final checkpoint (state '$st')"
  done
  lib finish-step --step $s --rehearsal $REH $WK 2>&1 | tee -a $CLOG; [ ${PIPESTATUS[0]} = 0 ] || stop 3 "$(lab $s): the checks after the run failed (see above)"
  C=$(lib check-done --step $s $WK 2>>$CLOG) || stop 3 "$(lab $s): its done file does not read back"
  hb "$N: $(lab $s) done ($C)"
  rec $(lab $s) done 0 "$C" "$P12NOTE"; }

run_step H1
run_step H2
CUR=
lib marker --rehearsal $REH $WK >> $CLOG 2>&1 || stop 3 "the marker $MARK could not be written"
P12END=; [ -z "$P12R" ] || P12END="; P-12 failed; DPO ran under ruling $P12R; the exports wait for the Owner"
if [ "$EPOCHS" = 1 ]; then
  hb "$N: done: H1 DPO and H2 the matched control, $NPAIRS pairs each$P12END$([ $REH = yes ] && echo ', REHEARSAL'); marker $MARK"
  status DONE no "$N done: H1 DPO and H2 the control$P12END; marker $MARK"
else
  hb "$N: done: $(lab H1) DPO and $(lab H2) the matched control, $NPAIRS pairs x $EPOCHS epochs = $NITERS iterations each$P12END$([ $REH = yes ] && echo ', REHEARSAL'); marker $MARK"
  status DONE no "$N done: $(lab H1) DPO and $(lab H2) the control (E = $EPOCHS)$P12END; marker $MARK"
fi
say "done: $(lab H1), $(lab H2)$P12END; ledger rows in $(tilde $LEDGER); marker $MARK"
exit 0
