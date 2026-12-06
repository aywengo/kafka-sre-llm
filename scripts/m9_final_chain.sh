#!/usr/bin/env bash
# M9's final-measurement chain: G2's answers, G3's comparator and G4's runs (brief M9-F; freeze 1.1 to 1.4, 2.2 to 2.4, 5).
# Runs scripts/m9_final_lib.py's steps in order and stops at the first step that does not end with 0; each step is resumable
# by its done marker, so a rerun after the cause is fixed goes on where it stopped, and a rerun after the run folder's
# final.done is a no-op.
#
#   scripts/m9_final_chain.sh [--pins FILE] [--until ISO]     the measured run (default pins: runs/m9/m9_final_pins.json)
#   scripts/m9_final_chain.sh --dry-run [--until ISO]          the real dry run on open data (eval/m8/dev/): it writes
#                                                              runs/m9/m9_final_dry_pins.json from the measured pins when
#                                                              that file is absent (`m9_final_lib.py dry-pins`), then runs
#                                                              the same chain with it (run folder runs/m9/final_dry)
#
# Order: ledger-init, pins-check, prep; G2 then G3 per build in the pins' g2.builds order (one job at a time); the reading
# bundles; G4 then its scoring per build in the pins' g4.builds order (PTQ-8 only if admitted); finish.
# Environment: M9_FINAL_ROOT (the data root, default the repository), M9_FINAL_STUB (tests: a stub configuration),
# M9_FINAL_PY (the interpreter, default .venv/bin/python). The model server's address and key are read only by the scripts
# that read them. Exit codes: the failing step's (0 done, 1 failed, 3 a check failed, 5 --until, 6 refused, 8 waiting for
# the Owner or the conductor, 143 SIGTERM).
set -u
HERE="$(cd "$(dirname "$0")/.." && pwd)"
PY="${M9_FINAL_PY:-$HERE/.venv/bin/python}"
LIB="$HERE/scripts/m9_final_lib.py"
PINS=""
DRY=0
UNTIL=()
while [ $# -gt 0 ]; do
  case "$1" in
    --pins) PINS="${2:-}"; shift 2 ;;
    --until) UNTIL=(--until "${2:-}"); shift 2 ;;
    --dry-run) DRY=1; shift ;;
    *) echo "M9 final chain: unknown argument $1 (exit 6)"; exit 6 ;;
  esac
done
if [ "$DRY" = 1 ]; then
  if [ -n "$PINS" ]; then echo "M9 final chain: --dry-run writes and uses its own pins file (exit 6)"; exit 6; fi
  PINS="runs/m9/m9_final_dry_pins.json"
fi
G=()
if [ -n "$PINS" ]; then G=(--pins "$PINS"); fi

lib() {
  "$PY" "$LIB" ${G[@]+"${G[@]}"} ${UNTIL[@]+"${UNTIL[@]}"} "$@"
}

step() {
  echo "M9 final chain: step $*"
  lib "$@"
  rc=$?
  if [ "$rc" -ne 0 ]; then
    echo "M9 final chain: step $* ended rc=$rc; the chain stops"
    lib status || true
    exit "$rc"
  fi
}

if [ "$DRY" = 1 ]; then
  ROOT_DIR="${M9_FINAL_ROOT:-$HERE}"
  if [ ! -f "$ROOT_DIR/$PINS" ]; then
    echo "M9 final chain: step dry-pins"
    "$PY" "$LIB" dry-pins --from runs/m9/m9_final_pins.json --out "$PINS" --run-dir runs/m9/final_dry || exit $?
  fi
fi

if lib is-done; then
  echo "M9 final chain: the run folder's final.done exists; nothing to do"
  exit 0
fi

step ledger-init
step pins-check
step prep
BUILDS_G2="$(lib builds --pass g2)" || { echo "M9 final chain: the pins name no G2 builds"; exit 6; }
for b in $BUILDS_G2; do
  step g2 --build "$b" --skip-stopped
  step g3 --build "$b" --skip-stopped
done
step bundles
BUILDS_G4="$(lib builds --pass g4)" || { echo "M9 final chain: the pins name no G4 builds"; exit 6; }
for b in $BUILDS_G4; do
  step g4 --build "$b" --skip-stopped
  step g4-score --build "$b"
done
step finish
lib status
echo "M9 final chain: done"
exit 0
