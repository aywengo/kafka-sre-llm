#!/bin/bash
# M8 (KAF-5) B117: night 2's chain, the teacher block (W78, W80, W81, W82; runs/m8/FREEZE_draft.md sections 2, 6.4, 6.5, 11).
# Built and rehearsed (--dry) with stub models; the real run is the conductor's go. Nothing here starts by itself.
#
# Stages (each has a marker $W/stage_NAME.done; a rerun skips finished stages and resumes the others; one log line per item):
#   0 gate (CPU)      inputs, kafka_sre_rag verify, the night's time (07:55 to the night's start, --night-start, default 22:00, is
#                     closed to new requests)
#   1 overlap (CPU)   m8_overlap.py --drop of the kept bank against every set of scripts/m8_eval_sets.json, at the chain's start
#   2 draw (CPU)      470 SFT prompts (seed 117) and 215 pair prompts (seed 118, disjoint), without the pilot's 40, stratified by the
#                     bank's type shares; the first 15 pair prompts (by seed) with a seed chunk are the abstention prompts (P-31)
#   3 terms (GPU)     m8_gen.py terms, RE's served 4-bit build read-only from the server's model folder (W82 P-11), the base tokenizer;
#                     at least 200 GiB free, the server idle, swap under 1 GB; the folder's file list is hashed before and after
#   4 rows (CPU)      m8_build_rows.py --prompts-only (SFT, pair) and --withhold (the 15)
#   5 teacher (server) m8_teacher.py --verify none on the SFT rows, the pair rows, the 15 withheld rows; DeepSeek loaded by this
#                     chain (marker), 415 GiB free, swap under 1 GB, no active or waiting request; another client's idle models are
#                     left alone (W2); another client active: exit 2. The teacher's own W80 gate handles the windows.
#   6 perturb (server) 60 of the pair rows that are pending_read (not the abstention prompts), 20 of each defect type (seed 119)
#   7 unload          DeepSeek, ours only, with the marker; HEARTBEAT lines on load and unload; one STUDIO_HOURS.md row per stage
# No new request after 07:55 (the teacher's --no-request-after; the chain also checks at each stage's start). Exit codes:
#   0 all done (marker $W/night2.done)   1 a stage failed, or the cutoff was reached: rerun resumes   2 refused (server or
#   memory not free, another client active, bad inputs): nothing was started, wait for the Owner
# Ownership (the rule of scripts/m7_kb2_rule.py server-gate): a loaded DeepSeek is ours only with this chain's marker AND a server last access
#   (the admin model list) not later than the marker's time; the marker is touched after every job. Anything else loaded with that id is
#   another client's: exit 2, never used, never unloaded. Before the load the chain waits out a W80 window that the first request would
#   reach (the teacher's own gate needs the model loaded after a wait, and ours loads on its first request).
# DeepSeek is unloaded when the chain stops after loading it (cutoff or failure) unless --keep-loaded-on-stop is given.
#
# Launch (the conductor's go): from the repository root, with OMLX_URL and OMLX_API_KEY set or in ~/.config/kafka-sre-llm/:
#   nohup scripts/m8_night2.sh --start-at 22:00 > runs/m8/logs/m8_night2.out 2>&1 &
# --start-at HH:MM waits (one line every 10 minutes) and starts at that time. A launch made up to 10 h after the latest occurrence of
#   that time (22:00 -> up to 08:00) starts at once; a later one waits for the next evening. A launch tonight between 21:00 and 21:55
#   waits until 22:00.
# Dry: scripts/m8_night2.sh --dry --work DIR [plants]; stub models and stub server status, nothing outside DIR is written, no
#   request, no GPU. Plants (dry only): --plant-busy N (the server is busy for N polls, then idle: goes on), --plant-foreign-active
#   (another client stays active: exit 2), --plant-free-gib X, --plant-swap-gb X, --plant-foreign-model ID (idle, left alone),
#   --plant-deepseek-foreign (a copy without our marker: exit 2), --plant-stale-marker (our old marker, DeepSeek loaded and used by
#   another client since: exit 2, not used, not unloaded), --plant-other-job (a guarded job runs: exit 2), --plant-clock ISO
#   (the fake clock of the teacher stage: 22:58 crosses the 23:00 window, 07:54:30 meets the 07:55 cutoff),
#   --plant-foreign-after NAME (a model of another client appears after the teacher run NAME: exit 2 before the next run),
#   --plant-foreign-leaves N (a --plant-foreign-model leaves after N status reads), --plant-server-down N (the server does not answer
#   the first N status reads),
#   --plant-docker down|fail|GIB (Docker's VM: not running = 0, a failure = room unknown, or its memory),
#   --plant-foreign-gib N (the foreign model's size; default 40), --plant-foreign-size-unknown (no size known: exit 2),
#   --plant-perturb-rc RC[,RC...] (the same for the attempts of the perturbation stage),
#   --plant-teacher-rc RC[,RC...] (the exit codes of the successive attempts of the sft run: 1,1 = fails twice; 4 = model gone).
# --foreign-wait-min N (default 0 = refuse at once): another client's non-DeepSeek model is waited out for at most N minutes (a poll and a
#   line per minute, nothing unloaded; FOREIGN-WAIT-START/END in HEARTBEAT). Ledger: a wait before a model of ours is loaded counts in no
#   row; a wait before a teacher run, or inside the perturbation stage, happens with the stage's row open and stays in it.
#   A server that does not answer is waited for up to 10 minutes (a line per minute) before the check.
# W2 (B124h, the Owner's reading): another client's IDLE model other than DeepSeek stays loaded beside ours when (i) the computed room
#   (physical memory - the sizes of all loaded models - the running VMs' and Docker's VM memory) is at least the need (415 GiB, 200 for the terms) and
#   (ii) the memory_pressure gate passes; every number is logged. A size that cannot be found (the server's report, else the weight files
#   in its model folder) = exit 2. It is never unloaded or asked anything. Checked before any load and before each teacher run.
# A failed teacher run (exit 1) is rerun once; a model gone after a wait (exit 4) is loaded again once (all checks), then the run is rerun.
# SIGTERM and SIGINT unload our DeepSeek (marker needed) unless --keep-loaded-on-stop is given.
# Options: --work DIR (default work/m8/night2), --keep-loaded-on-stop, --model-dir DIR (the served 4-bit folder), --base-tokenizer DIR.
# --night-start HH:MM (B189; default 22:00, later than 07:55): the night's start, from which new requests run until 07:55; given to
#   every cutoff check and as --night-start to the teacher and perturbation runs. --start-at is separate and unchanged.
# The server address and key come from OMLX_URL / OMLX_API_KEY or ~/.config/kafka-sre-llm/ (read inside the Python helpers); they are
# never printed or written. Home paths are printed as ~.
set -u
cd "$(dirname "$0")/.." || exit 2
DRY=no; W=; WSET=no; STARTAT=; KEEP=no; MODELDIR=; BASETOK=; NIGHTSTART=22:00
P_BUSY=0; P_FOREIGN=no; P_FREE=; P_SWAP=; P_FMODEL=; P_DSFOREIGN=no; P_OTHER=no; P_CLOCK=; P_STALE=no; P_PFAIL=0; P_OVHIT=no; UNTIL=; P_DSAT=-1; P_DSEVERY=0; P_TRUNC=0; P_FAFTER=; P_TRC=; P_PRC=; P_FLEAVE=0; P_DOWN=0; FWAIT=0; P_FGIB=; P_FUNK=no; P_DOCKER=
while [ $# -gt 0 ]; do case $1 in
  --dry) DRY=yes;; --work) W=${2:?}; WSET=yes; shift;; --start-at) STARTAT=${2:?}; shift;; --keep-loaded-on-stop) KEEP=yes;;
  --night-start) NIGHTSTART=${2:?}; shift;;
  --model-dir) MODELDIR=${2:?}; shift;; --base-tokenizer) BASETOK=${2:?}; shift;;
  --plant-busy) P_BUSY=${2:?}; shift;; --plant-foreign-active) P_FOREIGN=yes;; --plant-free-gib) P_FREE=${2:?}; shift;;
  --plant-swap-gb) P_SWAP=${2:?}; shift;; --plant-foreign-model) P_FMODEL=${2:?}; shift;; --plant-deepseek-foreign) P_DSFOREIGN=yes;;
  --plant-other-job) P_OTHER=yes;; --plant-stale-marker) P_STALE=yes;; --plant-perturb-fail) P_PFAIL=${2:?}; shift;; --plant-overlap-hit) P_OVHIT=yes;; --plant-terms-truncated) P_TRUNC=${2:?}; shift;; --plant-ds-active-at) P_DSAT=${2:?}; P_DSFOREIGN=yes; shift;; --plant-ds-busy-every) P_DSEVERY=${2:?}; P_DSFOREIGN=yes; shift;; --plant-foreign-after) P_FAFTER=${2:?}; shift;; --plant-teacher-rc) P_TRC=${2:?}; shift;; --plant-perturb-rc) P_PRC=${2:?}; shift;; --plant-foreign-leaves) P_FLEAVE=${2:?}; shift;; --plant-server-down) P_DOWN=${2:?}; shift;; --plant-foreign-gib) P_FGIB=${2:?}; shift;; --plant-docker) P_DOCKER=${2:?}; shift;; --plant-foreign-size-unknown) P_FUNK=yes;; --foreign-wait-min) FWAIT=${2:?}; shift;; --until) UNTIL=${2:?}; shift;; --plant-clock) P_CLOCK=${2:?}; shift;;
  *) echo "usage: scripts/m8_night2.sh [--until draw|terms|rows] [--start-at HH:MM] [--night-start HH:MM] [--work DIR] [--keep-loaded-on-stop] [--model-dir DIR] [--base-tokenizer DIR] [--dry --work DIR plants] (see the header)" >&2; exit 2;;
esac; shift; done
case "$FWAIT" in ''|*[!0-9.]*|.|*.*.*) echo "REFUSED: --foreign-wait-min is a number of minutes; nothing started" >&2; exit 2;; esac
case "$UNTIL" in ""|draw|terms|rows) ;; *) echo "REFUSED: --until is draw, terms or rows; nothing started" >&2; exit 2;; esac
case "$NIGHTSTART" in [01][0-9]:[0-5][0-9]|2[0-3]:[0-5][0-9]) ;; *) echo "REFUSED: --night-start is HH:MM; nothing started" >&2; exit 2;; esac
[[ "${NIGHTSTART/:/}" > 0755 ]] || { echo "REFUSED: --night-start must be later than 07:55; nothing started" >&2; exit 2; }
N=m8_night2; LIB=scripts/m8_night2_lib.py; PY=.venv/bin/python; GPY=work/m8/venv/bin/python
DS=DeepSeek-V4.1-Flash-1017-oQ4e-mtp
SERVED_NAME=gemma-4-31b-it-4bit; BASE_REV=842da3794eaa0b77d5f08bae87a17459d91ff475
tilde() { printf '%s' "${1//$HOME/~}"; }
refuse() { echo "REFUSED: $1; nothing started" >&2; exit 2; }
case "$W$MODELDIR$BASETOK" in *[[:space:]]*) refuse "paths take no white space";; esac
if [ $DRY = no ]; then
  [ -z "$P_FREE$P_SWAP$P_FMODEL$P_CLOCK" ] && [ "$P_BUSY" = 0 ] && [ $P_FOREIGN = no ] && [ $P_DSFOREIGN = no ] && [ $P_OTHER = no ] && [ $P_STALE = no ] && [ "$P_PFAIL" = 0 ] && [ $P_OVHIT = no ] && [ "$P_DSAT" = -1 ] && [ "$P_DSEVERY" = 0 ] && [ "$P_TRUNC" = 0 ] && [ -z "$P_FAFTER$P_TRC$P_PRC" ] && [ "$P_FLEAVE" = 0 ] && [ "$P_DOWN" = 0 ] && [ -z "$P_FGIB$P_DOCKER" ] && [ $P_FUNK = no ] || refuse "--plant-* are for dry runs only"
  [ -n "$W" ] || W=work/m8/night2
  HBFILE=runs/v3/HEARTBEAT.md; LEDGER=runs/m8/STUDIO_HOURS.md; LOGS=runs/m8/logs
  [ -n "$MODELDIR" ] || MODELDIR=${OMLX_MODELS_DIR:-$HOME/.omlx/models}/mlx-community/$SERVED_NAME
  [ -n "$BASETOK" ] || BASETOK=$HOME/.cache/huggingface/hub/models--google--gemma-4-31B-it/snapshots/$BASE_REV
  N_SFT=470; N_PAIR=215; N_WH=15; N_PERT=60; SLEEP=30
else
  [ $WSET = yes ] || refuse "a dry run needs --work DIR (a folder of its own)"
  case "$W" in work/m8/night2|work/m8/night2/*|*/work/m8/night2|*/work/m8/night2/*|work/m8/teacher|work/m8/teacher/*) refuse "a dry run never uses a real work folder";; esac
  HBFILE=$W/HEARTBEAT.md; LEDGER=$W/STUDIO_HOURS.md; LOGS=$W/logs
  MODELDIR=$W/stub_model; BASETOK=words
  N_SFT=4; N_PAIR=7; N_WH=2; N_PERT=3; SLEEP=0
  DRYCLOCK=${P_CLOCK:-2026-11-30T22:10:00+01:00}
fi
BANK=work/m8/teacher/bank_kept.jsonl; PILOT=work/m8/teacher/pilot_questions.jsonl; SETS=scripts/m8_eval_sets.json
D=$W/draw; MARK=$W/loaded_deepseek; STUB=$W/stub_status.json; MEMF=$W/stub_mem.json; ROOMF=$W/stub_room.json
# paths handed to the guard and to m8_gen are relative to the repository (no home path in a log or a guard JSON)
rel() { $PY -c 'import os, sys; print(os.path.relpath(sys.argv[1]))' "$1"; }
MODELDIR=$(rel "$MODELDIR"); [ "$BASETOK" = words ] || BASETOK=$(rel "$BASETOK")
SAFE_MODEL=$MODELDIR

hb() { mkdir -p "$(dirname "$HBFILE")"; printf '\n### %s — %s\nneeds_human: %s\n' "$(date +%Y-%m-%dT%H:%M:%S%z)" "$1" "${2:-no}" >> "$HBFILE"; }
status() { [ $DRY = yes ] && return 0   # STATE NEEDS_HUMAN NOTE
  $PY - "$1" "$2" "$3" <<'PY'
import json, sys, datetime
json.dump({"ts": datetime.datetime.now().astimezone().isoformat(timespec="seconds"),
           "phase": "M8 night 2: the teacher block (scripts/m8_night2.sh)", "kind": "job", "state": sys.argv[1],
           "needs_human": sys.argv[2] == "yes", "note": sys.argv[3]}, open("runs/v3/status.json", "w"), indent=2)
PY
}
iso() { date +%Y-%m-%dT%H:%M:%S%z; }
lib() { $PY $LIB "$@"; }
simopt() { [ $DRY = yes ] && echo "--stub-status $STUB --stub-mem $MEMF --stub-room $ROOMF --no-sleep" || true; }
LP_WHAT=; LP_T0=
ledger_begin() { LP_WHAT=$1; LP_T0=$(iso); }   # a stage that holds the GPU or the server: its row is written on every exit (on_exit)
ledger() { LP_WHAT=; lib ledger --file $LEDGER --what "$1" --start "$2" --end "$(iso)" >> $LOGS/$N.log 2>&1 || true; }   # NAME START
SIGNALED=no
on_exit() { rc=$?; trap - EXIT   # the Studio row of a stage that was cut short: a failure, a refusal, SIGTERM or SIGINT
  if [ -n "$LP_WHAT" ]; then w=$LP_WHAT; LP_WHAT=; ledger "$w (B117d: the stage did not finish, chain exit $rc)" "$LP_T0"; fi
  if [ $SIGNALED = yes ]; then   # B124k: on a signal our DeepSeek is unloaded only when it is shown to be ours (our marker, and the server's last access not later than it)
    hb "$N: stopped by a signal (exit $rc)"
    if [ $KEEP = no ] && [ -n "${MARK:-}" ] && [ -e "$MARK" ]; then
      uout=$(lib unload --model $DS --marker $MARK $(simopt) 2>&1); urc=$?; echo "$uout" >> $LOGS/$N.log
      if [ $urc = 0 ]; then hb "$N: unloaded $DS (this chain's copy, shown by our marker and the server's last access; marker removed)"
      else hb "$N: $DS left loaded after the signal: $(echo "$uout" | tail -n 1 | cut -c1-200); it is not shown to be ours, so it is treated as another client's: the chain's next start applies the W84 rule (10 minutes with no active and no waiting request)" yes; fi
    fi
  fi
  exit $rc; }
trap on_exit EXIT; trap 'SIGNALED=yes; exit 143' TERM; trap 'SIGNALED=yes; exit 130' INT
say() { echo "[$N $(date +%H:%M:%S)] $*" | tee -a $LOGS/$N.log; }

finish_unload() { # unload our DeepSeek (marker needed); logged
  [ -e $MARK ] || return 0
  lib unload --model $DS --marker $MARK $(simopt) >> $LOGS/$N.log 2>&1 && hb "$N: unloaded $DS (this chain's copy; marker removed)" \
    || hb "$N: could not unload $DS (see $LOGS/$N.log); the marker stays" yes; }
stop() { # CODE MESSAGE: log, unload our model unless asked to keep it, exit
  say "$2"; hb "$N: $2" $([ "$1" = 2 ] && echo yes || echo no)
  [ $KEEP = yes ] || finish_unload
  status STOPPED $([ "$1" = 2 ] && echo yes || echo no) "$N: $2"
  echo "$2" >> $LOGS/$N.failed; exit $1; }

# ---------------------------------------------------------------- stage 0: the gate (CPU; nothing is written before it passes except the log folder)
for f in $BANK $PILOT $SETS scripts/m8_teacher.py scripts/m8_build_rows.py scripts/m8_overlap.py scripts/m8_gen.py scripts/run_guarded.py \
         $LIB kafka_sre_rag/frozen.json work/v3/chunks.jsonl $PY $GPY; do [ -s "$f" ] || refuse "input $f is missing or empty"; done
VOUT=$(mktemp "${TMPDIR:-/tmp}/m8_night2_verify.XXXXXX")
$PY -m kafka_sre_rag verify > $VOUT 2>&1 || { cat $VOUT >&2; rm -f $VOUT; refuse "kafka_sre_rag verify failed (frozen index, prompts, reranker revision or catalogues)"; }
rm -f $VOUT
if [ $DRY = no ]; then
  [ -d "$MODELDIR" ] || refuse "the served model folder $SAFE_MODEL does not exist"
  [ -d "$BASETOK" ] || refuse "the base tokenizer folder $(tilde "$BASETOK") does not exist"
  [ -n "${OMLX_URL:-}" ] && [ -n "${OMLX_API_KEY:-}" ] || true     # the helpers read ~/.config/kafka-sre-llm/ themselves when unset
fi
mkdir -p $W $LOGS $D
if [ $DRY = yes ]; then
  mkdir -p $MODELDIR
  [ -e $STUB ] || { lib stub-status init --file $STUB --loaded "$P_FMODEL$([ $P_DSFOREIGN = yes ] && echo ",$DS")$([ $P_STALE = yes ] && echo ",$DS")" \
      --busy $P_BUSY $([ $P_FOREIGN = yes ] && echo --foreign-active) $([ $P_STALE = yes ] && echo "--last-access-offset 100") --w84-busy-at $P_DSAT --w84-busy-every $P_DSEVERY --down-polls $P_DOWN --leave-after $P_FLEAVE; }
  if [ $P_STALE = yes ]; then touch $MARK; touch -t 202611010000 $MARK; fi
  [ -e $ROOMF ] || { dk=; case "$P_DOCKER" in "") ;; down|fail) dk=", \"docker\": \"$P_DOCKER\"";; *) dk=", \"docker_gib\": $P_DOCKER";; esac; fm=; { [ -z "$P_FMODEL" ] || [ $P_FUNK = yes ]; } || fm="\"$P_FMODEL\": ${P_FGIB:-40}"
    echo "{\"memsize_gib\": 512, \"cap_gib\": 432.3, \"ds_mmap_gib\": 300, \"ds_gib\": 300, \"model_gib\": {$fm}$dk}" > $ROOMF; }
  [ -e $MEMF ] || echo "{\"free_gib\": ${P_FREE:-480}, \"swap_gb\": ${P_SWAP:-0.2}}" > $MEMF
fi
if [ -f $LOGS/$N.failed ]; then echo "rerun after a stop; the earlier stop was: $(tail -n 1 $LOGS/$N.failed)"; rm -f $LOGS/$N.failed; fi
[ ! -f $W/night2.done ] || { say "night2.done exists: nothing to do"; exit 0; }
status RUNNING no "$N running; marker $W/night2.done"

# ---------------------------------------------------------------- start time
if [ -n "$STARTAT" ]; then
  if [ $DRY = yes ]; then lib start-at --at "${STARTAT}" --fake-now "$DRYCLOCK" --no-sleep || refuse "--start-at"
  else lib start-at --at "$STARTAT" || refuse "--start-at is HH:MM"; fi
fi
T_START=$(iso)
hb "$N: started (the teacher block of night 2$([ $DRY = yes ] && echo ', DRY RUN'))"
cutoff() { # the night's end (a stage that holds the GPU or the server calls it; CPU stages run at any time) for new requests; exit 1 with a line when closed
  if [ $DRY = yes ]; then lib cutoff-check --night-start $NIGHTSTART --fake-now "$DRYCLOCK" > $W/cutoff.out 2>&1
  else lib cutoff-check --night-start $NIGHTSTART > $W/cutoff.out 2>&1; fi
  rc=$?; if [ $rc = 5 ]; then stop 1 "$(cat $W/cutoff.out)"; fi; [ $rc = 0 ] || stop 1 "cutoff check failed: $(cat $W/cutoff.out)"; }
stage_done() { [ -f $W/stage_$1.done ]; }
until_stop() { # STAGE: --until STAGE stops cleanly here, with the stage marker and without night2.done
  [ "$UNTIL" = "$1" ] || return 0
  hb "$N: stopped after the stage $1 (--until $1); a later run continues"; status DONE no "$N stopped after $1 (--until)"
  say "stopped after the stage $1 (--until $1): no night2.done; the same command without --until continues"; exit 0; }
mark() { echo "{\"stage\": \"$1\", \"finished\": \"$(iso)\"}" > $W/stage_$1.done; say "stage $1 done"; }
others() { if [ $DRY = yes ]; then [ $P_OTHER = yes ] && echo "planted guarded job"; else pgrep -fl 'run_guarded\.py' | grep -v "$N" || true; fi; }
wait_others() { [ -z "$(others)" ] && return 0
  say "another guarded job runs ($(others | head -1 | cut -c1-80)): waiting up to 60 min"
  n=0; until [ -z "$(others)" ]; do [ $DRY = no ] || stop 2 "another guarded job runs (planted): this chain does not start next to it"
    sleep 60; n=$((n+1)); [ $n -lt 60 ] || stop 2 "another guarded job still runs after 60 min: this chain does not start next to it"; done; }
G="$PY scripts/run_guarded.py"; GFLAGS="--heartbeat $HBFILE"
if [ $DRY = yes ]; then GFLAGS="--other-retries 0 --max-restarts 0 --wait-min 0"; fi

# ---------------------------------------------------------------- stage 1: the overlap check against every set, at the chain's start
if ! stage_done overlap; then
  say "overlap: m8_overlap.py --drop of $BANK against every set of $SETS"
  [ ! -e $W/bank_kept_night2.jsonl ] || stop 2 "$W/bank_kept_night2.jsonl exists without its stage marker; move it away first (never overwritten)"
  $PY scripts/m8_overlap.py $BANK --hits $W/overlap_hits.jsonl --drop $W/bank_kept_night2.jsonl > $LOGS/${N}_overlap.log 2>&1 \
    || { tail -5 $LOGS/${N}_overlap.log; stop 1 "m8_overlap.py failed (see $LOGS/${N}_overlap.log)"; }
  lib overlap-record --log $LOGS/${N}_overlap.log --source $BANK --out $W/overlap_record.json | tee -a $LOGS/$N.log
  [ ${PIPESTATUS[0]} = 0 ] || stop 1 "the overlap record could not be made"
  mark overlap
fi

# ---------------------------------------------------------------- stage 2: the draw
if ! stage_done draw; then
  lib draw --bank $W/bank_kept_night2.jsonl --pilot $PILOT --out-dir $D --n-sft $N_SFT --n-pair $N_PAIR --n-withheld $N_WH \
    | tee -a $LOGS/$N.log; [ ${PIPESTATUS[0]} = 0 ] || stop 2 "the draw was refused (see above)"
  mark draw
fi
until_stop draw
NWH=$(grep -c . $D/withheld_questions.jsonl | tr -d ' ')

# ---------------------------------------------------------------- stage 3: the search terms (GPU, RE's served 4-bit build, read-only)
if ! stage_done terms; then
  if lib terms-complete --input $D/terms_questions.jsonl --terms $W/terms.jsonl | tee -a $LOGS/$N.log; [ ${PIPESTATUS[0]} = 0 ]; then
    say "terms: $W/terms.jsonl is complete for this input: no m8_gen, no GPU, the file is not touched; only the check runs"
  else
    cutoff; wait_others
    lib server-check --purpose terms --need-free-gib 200 $(simopt) | tee -a $LOGS/$N.log; [ ${PIPESTATUS[0]} = 0 ] \
      || stop 2 "the server or the memory is not free for the terms job (see above); nothing was started"
    T0=$(iso)
    ledger_begin "night 2 search terms, $(wc -l < $D/terms_questions.jsonl | tr -d ' ') rows, RE's served 4-bit build, read-only (B117)"
    H0=$(lib tree-hash --dir "$MODELDIR")
    say "terms: $(wc -l < $D/terms_questions.jsonl | tr -d ' ') questions with the model folder $SAFE_MODEL (read-only; its file list hash $H0) and the base tokenizer"
    if [ $DRY = yes ]; then
      sleep ${M8_NIGHT2_TEST_SLEEP_IN_TERMS:-0}   # a test's way to hold the stage open (dry runs only)
      lib stub-terms --truncated-fraction $P_TRUNC --input $D/terms_questions.jsonl --out $W/terms.jsonl > $LOGS/${N}_terms.log 2>&1; rc=$?
    else
      $G --stall-min 20 --max-restarts 1 $GFLAGS --log $LOGS/${N}_terms.log -- $GPY scripts/m8_gen.py terms --model "$MODELDIR" \
        --base-tokenizer "$BASETOK" --input $D/terms_questions.jsonl --out $W/terms.jsonl --batch 8; rc=$?
    fi
    [ $rc != 3 ] || stop 2 "the served build's chat template renders differently from the base tokenizer's (m8_gen exit 3, see $LOGS/${N}_terms.log): the Owner decides"
    [ $rc = 0 ] || stop 1 "the terms job failed with exit $rc (see $LOGS/${N}_terms.log; a rerun resumes)"
    H1=$(lib tree-hash --dir "$MODELDIR")
    [ "$H0" = "$H1" ] || stop 2 "the served model folder changed during the terms job ($H0 against $H1): it must stay read-only; the Owner decides"
  fi
  lib terms-check --input $D/terms_questions.jsonl --terms $W/terms.jsonl --record $W/terms_check.json | tee -a $LOGS/$N.log; [ ${PIPESTATUS[0]} = 0 ] \
    || stop 1 "the terms are not usable (see above)"
  [ -z "$LP_WHAT" ] || ledger "$LP_WHAT, rc 0" "$LP_T0"
  echo "{\"stage\": \"terms\", \"finished\": \"$(iso)\", \"terms_check\": $(tr -d '\n' < $W/terms_check.json)}" > $W/stage_terms.done; say "stage terms done"
fi
until_stop terms

# ---------------------------------------------------------------- stage 4: the rows (CPU)
build_rows() { # NAME QUESTIONS EXPECT [--withhold]: an existing file is checked again against its log, never trusted
  if [ ! -e $W/rows_$1.jsonl ]; then
    $G --stall-min 30 $GFLAGS --log $LOGS/${N}_rows_$1.log -- $PY scripts/m8_build_rows.py --questions $2 --terms-file $W/terms.jsonl \
      --prompts-only ${4:-} --out $W/rows_$1.jsonl; rc=$?
    [ $rc = 0 ] || { rm -f $W/rows_$1.jsonl $W/rows_$1.ids.jsonl; stop 1 "the row builder failed for $1 with exit $rc (see $LOGS/${N}_rows_$1.log)"; }
  fi
  lib rows-check --log $LOGS/${N}_rows_$1.log --expect $3 ${5:-} | tee -a $LOGS/$N.log
  [ ${PIPESTATUS[0]} = 0 ] || { rm -f $W/rows_$1.jsonl $W/rows_$1.ids.jsonl; stop 1 "the rows of $1 do not match the draw (see above; the files were removed, a rerun builds them again)"; }; }
if ! stage_done rows; then
  say "rows: m8_build_rows.py --prompts-only for the SFT and pair prompts, --withhold for the first $NWH pair prompts"
  build_rows sft $D/sft_questions.jsonl $N_SFT ""
  build_rows pair $D/pair_questions.jsonl $N_PAIR ""
  build_rows withheld $D/withheld_questions.jsonl $NWH --withhold "--record $W/withheld_record.json"
  mark rows
fi
until_stop rows

# ---------------------------------------------------------------- stage 5: the teacher (server)
teacher_args() { if [ $DRY = yes ]; then echo "--backend stub --dry-clock $DRYCLOCK"; fi; }
refresh_marker() { [ ! -e $MARK ] || touch $MARK; }   # after every job: a later last access of the model is then another client's
window_wait() { # before DeepSeek is loaded: the teacher's own gate needs the model loaded after a wait, and it loads on the first request
  if [ $DRY = yes ]; then
    out=$(lib window-wait --fake-now "$DRYCLOCK" --no-sleep) || stop 1 "window-wait failed"
    echo "$out" | grep '^\[W80\]' | tee -a $LOGS/$N.log; c=$(echo "$out" | sed -n 's/^clock=//p'); [ -z "$c" ] || DRYCLOCK=$c
  else lib window-wait | tee -a $LOGS/$N.log; [ ${PIPESTATUS[0]} = 0 ] || stop 1 "window-wait failed"; fi; }
foreign_check() { # B124f 1 (W2, literally): before any load and before each teacher run; the memory gate cannot see these models
  lib foreign-check --foreign-wait-min $FWAIT --need-free-gib 415 --own-model $DS $(simopt) | tee -a $LOGS/$N.log | tee $W/foreign.out; fc=${PIPESTATUS[0]}
  grep -E '^FOREIGN-WAIT-(START|END)' $W/foreign.out | while IFS= read -r line; do hb "$N: ${line}"; done
  [ $fc = 0 ] \
    || stop 2 "another client has a model other than DeepSeek-V4.1-Flash loaded (W2; see above): nothing was started or loaded; the Owner decides"; }
load_deepseek() {
  cutoff; foreign_check; window_wait; cutoff; wait_others; foreign_check
  # W84 (W16 extended to M8): another client's DeepSeek-V4.1-Flash may be unloaded after 10 continuous idle minutes (30 min at most);
  # any other model of another client is never unloaded (it stops the chain with exit 2 when it blocks the load, below)
  lib w84-foreign --own-model $DS --marker $MARK $(simopt) 2> $W/w84.err | tee -a $LOGS/$N.log | tee $W/w84.out   # one line per poll (30 s)
  rc=${PIPESTATUS[0]}; cat $W/w84.err >&2
  [ $rc = 0 ] || stop 2 "another client's DeepSeek was not idle long enough for the W84 unload, or the check failed (see above); nothing was unloaded"
  grep '^W84-UNLOADED' $W/w84.out | while IFS= read -r line; do id=${line#W84-UNLOADED }; id=${id%% | *}
    hb "$N: unloaded $id — another client's, W84; ${line#* | }"; done
  cutoff
  lib server-check --purpose teacher --need-free-gib 415 --model $DS --marker $MARK $(simopt) | tee -a $LOGS/$N.log; [ ${PIPESTATUS[0]} = 0 ] \
    || stop 2 "the server is not free for the teacher (see above); nothing was loaded"
  if [ ! -e $MARK ]; then
    touch $MARK
    hb "$N: loading $DS (the teacher stage; marker $MARK; it loads on the first request; the server had no active or waiting request, memory and swap were checked)"
  fi
  [ $DRY = no ] || lib stub-status load --file $STUB --model $DS; }
stopline() { grep -h 'STOP (exit' "$1" | tail -1 | cut -c1-260 | tee -a $LOGS/$N.log; }   # the teacher's own stop line
teacher_attempt() { # NAME LOG EXTRA...: one guarded teacher run; its exit code is left in $rc
  name=$1; tlog=$2; shift 2
  if [ $DRY = yes ] && [ "$name" = sft ] && [ -n "$P_TRC" ]; then   # a planted exit code of this attempt (dry only): nothing is run
    rc=${P_TRC%%,*}; case $P_TRC in *,*) P_TRC=${P_TRC#*,};; *) P_TRC=;; esac
    echo "[planted] the teacher $name run ends with exit $rc" > $tlog
    [ $rc != 4 ] || lib unload --model $DS --marker $MARK $(simopt) >> $LOGS/$N.log 2>&1 || true    # exit 4 = the model is gone
    return 0
  fi
  [ $DRY = no ] || sleep ${M8_NIGHT2_TEST_SLEEP_IN_TEACHER:-0}   # a test's way to hold the stage open (dry runs only)
  $G --stall-min 30 --max-restarts 0 --other-retries 0 $GFLAGS --log $tlog -- $PY scripts/m8_teacher.py \
    "$@" --out $W/teacher_$name.jsonl --bundle-dir $W/bundles_$name --no-request-after 07:55 --night-start $NIGHTSTART $(teacher_args); rc=$?
  if [ $DRY = yes ] && [ "$P_FAFTER" = "$name" ]; then lib stub-status load --file $STUB --model PLANTED-OTHER-CLIENT-MODEL; fi; }
run_teacher() { # NAME EXTRA...: a teacher run; maps the exit code. B124f 2: exit 1 is rerun once; 3: exit 4 loads again once, then reruns
  name=$1; shift
  [ ! -f $W/teacher_$name.jsonl.done ] || return 0
  cutoff
  T0=$(iso); ledger_begin "night 2 teacher $name, DeepSeek on the server (B117)"
  foreign_check     # a wait here is inside this run's row (our model may be loaded); the wait in load_deepseek is before any load
  attempt=1; reloaded=no; TLOG=$LOGS/${N}_teacher_$name.log
  while :; do
    say "teacher $name: m8_teacher.py --verify none (log $TLOG$([ $attempt = 2 ] && echo ', rerun'))"
    teacher_attempt $name $TLOG "$@"
    refresh_marker
    tail -2 $TLOG | cut -c1-200 | tee -a $LOGS/$N.log
    case $rc in
      0) ledger "night 2 teacher $name, DeepSeek on the server (B117, rc 0)" $T0; return 0;;
      5) ledger "night 2 teacher $name, DeepSeek on the server (B117, rc 5: the 07:55 cutoff)" $T0; stopline $TLOG
         stop 1 "STOPPED at the 07:55 cutoff during the teacher $name run: no new request was sent; a rerun resumes (the output files keep what is done)";;
      1) if [ $attempt = 1 ]; then
           say "teacher $name: exit 1 (an item failed all its attempts; log $TLOG): the run is rerun once, it resumes by its output"
           attempt=2; TLOG=$LOGS/${N}_teacher_${name}_rerun.log; cutoff; foreign_check; continue
         fi
         ledger "night 2 teacher $name (B117, rc 1 twice)" $T0
         stop 1 "the teacher $name run did not finish: it failed twice, the rerun too (logs $LOGS/${N}_teacher_$name.log and $TLOG; a rerun of the chain retries)";;
      2) stop 2 "the teacher $name run refused its inputs (exit 2; see $TLOG)";;
      4) stopline $TLOG
         if [ $reloaded = no ]; then
           say "teacher $name: exit 4 (the model is gone from the server after a wait): loading it again with all the checks, then the run is rerun once"
           reloaded=yes; TLOG=$LOGS/${N}_teacher_${name}_reload.log; load_deepseek; continue
         fi
         stop 2 "the teacher $name run found its model gone from the server again after loading it again (exit 4: another client changed the server); the Owner decides";;
      *) stop 1 "the teacher $name run ended with exit $rc (see $TLOG)";;
    esac
  done; }
if ! stage_done preoverlap; then
  cutoff
  SETSARG=
  if [ $DRY = yes ]; then
    cp $SETS $W/sets_now.json; SETSARG="--sets $W/sets_now.json"
    if [ $P_OVHIT = yes ]; then
      head -1 $D/sft_questions.jsonl > $W/planted_set.jsonl
      $PY scripts/m8_overlap.py --register PLANTED_NEW_SET --path $W/planted_set.jsonl --sets $W/sets_now.json > /dev/null || stop 1 "the planted set could not be registered"
    fi
  fi
  say "overlap again before the teacher: the drawn prompts against the sets of this moment (never redrawn; hits are left out of the rows)"
  $PY scripts/m8_overlap.py $D/terms_questions.jsonl $SETSARG --bank $BANK --hits $W/overlap_pre_hits.jsonl --drop $W/kept_preteacher.jsonl > $LOGS/${N}_overlap_pre.log 2>&1 \
    || { tail -5 $LOGS/${N}_overlap_pre.log; stop 1 "the overlap re-check failed (see $LOGS/${N}_overlap_pre.log)"; }
  lib overlap-record --log $LOGS/${N}_overlap_pre.log --source $D/terms_questions.jsonl --out $W/overlap_record_preteacher.json | tee -a $LOGS/$N.log
  [ ${PIPESTATUS[0]} = 0 ] || stop 1 "the pre-teacher overlap record could not be made"
  for x in sft pair withheld; do
    lib exclude-rows --rows $W/rows_$x.jsonl --kept $W/kept_preteacher.jsonl --out $W/rows_${x}_final.jsonl | tee -a $LOGS/$N.log
    [ ${PIPESTATUS[0]} = 0 ] || stop 1 "the exclusion of the overlap hits from the $x rows failed (see above)"
  done
  NS=$(grep -c . $W/rows_sft_final.jsonl | tr -d ' '); NP=$(grep -c . $W/rows_pair_final.jsonl | tr -d ' ')
  [ "$NS" = "$N_SFT" ] && [ "$NP" = "$N_PAIR" ] || say "NOTE: the teacher now gets $NS SFT rows (of $N_SFT) and $NP pair rows (of $N_PAIR): the sets changed since the draw; not redrawn"
  mark preoverlap
fi
if ! stage_done teacher; then
  load_deepseek
  run_teacher sft --rows $W/rows_sft_final.jsonl --questions $D/sft_questions.jsonl --verify none
  run_teacher pair --rows $W/rows_pair_final.jsonl --questions $D/pair_questions.jsonl --verify none
  run_teacher withheld --rows $W/rows_withheld_final.jsonl --questions $D/withheld_questions.jsonl --verify none
  mark teacher
fi

# ---------------------------------------------------------------- stage 6: the perturbations (server)
if ! stage_done perturb; then
  lib perturb-select --pair-teacher $W/teacher_pair.jsonl --withheld $D/withheld_questions.jsonl --out-dir $W/perturb --n $N_PERT \
    | tee -a $LOGS/$N.log; [ ${PIPESTATUS[0]} = 0 ] || stop 2 "the perturbation draw was refused (see above)"
  load_deepseek
  cutoff
  T0=$(iso); ledger_begin "night 2 perturbations, DeepSeek on the server (B117)"; round=0; CAPPED=no; PRELOADED=no
  while :; do
    round=$((round+1)); foreign_check
    say "perturb round $round: m8_teacher.py --mode perturb (log $LOGS/${N}_perturb_r$round.log; at most 90 requests in all, retries included)"
    PF=; [ $round = 1 ] && [ "$P_PFAIL" != 0 ] && PF="--stub-fail-requests $P_PFAIL"
    if [ $DRY = yes ] && [ -n "$P_PRC" ]; then   # a planted exit code of this attempt (dry only): nothing is run
      rc=${P_PRC%%,*}; case $P_PRC in *,*) P_PRC=${P_PRC#*,};; *) P_PRC=;; esac
      echo "[planted] the perturbation run ends with exit $rc" > $LOGS/${N}_perturb_r$round.log
      [ $rc != 4 ] || lib unload --model $DS --marker $MARK $(simopt) >> $LOGS/$N.log 2>&1 || true
    else
    $G --stall-min 30 --max-restarts 0 --other-retries 0 $GFLAGS --log $LOGS/${N}_perturb_r$round.log -- $PY scripts/m8_teacher.py --mode perturb \
      --rows $W/perturb/perturb_input.jsonl --out $W/perturb/perturb.jsonl --tokenizer "$BASETOK" --bundle-dir $W/perturb/bundles \
      --done $W/perturb/round$round.done --max-requests 90 --no-request-after 07:55 --night-start $NIGHTSTART $(teacher_args) $PF; rc=$?
    fi
    refresh_marker
    tail -2 $LOGS/${N}_perturb_r$round.log | cut -c1-200 | tee -a $LOGS/$N.log
    case $rc in
      0|6) [ $rc = 0 ] || { CAPPED=yes; say "the perturbation request cap (90) is reached"; };;
      5) ledger "night 2 perturbations (B117, rc 5: the 07:55 cutoff)" $T0; stopline $LOGS/${N}_perturb_r$round.log; stop 1 "STOPPED at the 07:55 cutoff during the perturbations: a rerun resumes";;
      1) ledger "night 2 perturbations (B117, rc 1)" $T0; stop 1 "the perturbation run did not finish (a rerun retries)";;
      4) stopline $LOGS/${N}_perturb_r$round.log
         # B124g: a lost model (a W80 window at 06:45 or 07:00) is loaded again once with all the checks; the next round resumes by the
         # output and the 90-request cap counts the whole output file, so it holds across the reload; load_deepseek checks the 07:55 cutoff
         if [ $PRELOADED = no ]; then
           PRELOADED=yes; say "perturbation round $round: exit 4 (the model is gone from the server): loading it again with all the checks, then the run is rerun once"
           load_deepseek; continue
         fi
         stop 2 "the perturbation run lost its model again after loading it again (exit 4; see $LOGS/${N}_perturb_r$round.log); the Owner decides";;
      2) stop 2 "the perturbation run was refused (exit 2; see $LOGS/${N}_perturb_r$round.log)";;
      *) stop 1 "the perturbation run ended with exit $rc";;
    esac
    lib perturb-replace --pair-teacher $W/teacher_pair.jsonl --out-dir $W/perturb | tee -a $LOGS/$N.log > $W/perturb_replace.out
    [ ${PIPESTATUS[0]} = 0 ] || stop 1 "perturb-replace failed"
    [ $CAPPED = no ] && ! grep -q 'added 0' $W/perturb_replace.out || break
    [ $round -lt 6 ] || break
  done
  ledger "night 2 perturbations, DeepSeek on the server ($round round(s); B117, rc 0)" $T0
  mark perturb
fi

# ---------------------------------------------------------------- stage 7: unload (ours only) and the done marker
finish_unload
[ ! -e $MARK ] || stop 2 "DeepSeek could not be unloaded (see $LOGS/$N.log); the marker stays; the Owner decides"
echo "{\"done\": true, \"started\": \"$T_START\", \"finished\": \"$(iso)\", \"dry\": \"$DRY\"}" > $W/night2.done
hb "$N: done (teacher block of night 2$([ $DRY = yes ] && echo ', DRY RUN')); marker $W/night2.done"
status DONE no "$N done; marker $W/night2.done"
say "done"
exit 0
