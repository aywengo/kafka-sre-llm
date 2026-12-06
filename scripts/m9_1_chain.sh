#!/usr/bin/env bash
# M9-1's measurement chain (runs/m9/M9_1_PREP.md section 5). Runs scripts/m9_1_lib.py's steps in order and stops at the
# first step that does not end with 0; each step is resumable by its done marker, so a rerun after the cause is fixed goes
# on where it stopped, and a rerun after runs/m9/m9_1/m9_1.done is a no-op.
#
#   scripts/m9_1_chain.sh [--until ISO]
#
# Before it: the pins (runs/m9/m9_1_pins.json, `m9_1_lib.py pins`), the freeze with FILL W and FILL H, and G1's two runs.
# After it (not run here): the readers' parts are staged by the conductor; `m9_1_lib.py ingest` collects the rows step by
# step and `m9_1_lib.py score` computes the bars once (order.md section 6).
# Environment: M9_1_ROOT (the data root, default the repository), M9_1_STUB (tests: a stub configuration), M9_1_PY (the
# interpreter, default .venv/bin/python). The model server's address and key are read only by the scripts that read them.
# Exit codes: the failing step's (0 done, 1 failed, 3 a check failed, 5 --until, 6 refused, 8 waiting for the Owner,
# 143 SIGTERM).
set -u
HERE="$(cd "$(dirname "$0")/.." && pwd)"
PY="${M9_1_PY:-$HERE/.venv/bin/python}"
LIB="$HERE/scripts/m9_1_lib.py"
ROOT_DIR="${M9_1_ROOT:-$HERE}"
UNTIL=()
if [ "${1:-}" = "--until" ] && [ -n "${2:-}" ]; then
  UNTIL=(--until "$2")
fi

if [ -f "$ROOT_DIR/runs/m9/m9_1/m9_1.done" ]; then
  echo "M9-1 chain: m9_1.done exists; nothing to do"
  exit 0
fi

step() {
  echo "M9-1 chain: step $*"
  "$PY" "$LIB" ${UNTIL[@]+"${UNTIL[@]}"} "$@"
  rc=$?
  if [ "$rc" -ne 0 ]; then
    echo "M9-1 chain: step $* ended rc=$rc; the chain stops"
    "$PY" "$LIB" status || true
    exit "$rc"
  fi
}

step ledger-init
step prep
step pass0
step terms-g
for b in dwq4 re bf16 ptq8; do
  step pass1 --build "$b" --skip-stopped
  step b5 --build "$b" --skip-stopped
  step pass2 --build "$b"
  step pass3 --build "$b" --skip-stopped
  step final --build "$b"
  case "$b" in
    dwq4|re)
      step draw --build "$b"
      step pass4 --build "$b" --skip-stopped
      ;;
  esac
done
step bundles
step finish
"$PY" "$LIB" status
echo "M9-1 chain: done"
exit 0
