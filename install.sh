#!/bin/sh
# Installer A for v4.0.0: fetch and verify every asset of the release (see README, "One-command install").
#   ./install.sh [--dry-run] [--repair] [--mirror DIR] [check | launch]
# Needs OMLX_URL (and OMLX_API_KEY if your oMLX asks for one) in the environment. Network is used only here.
set -eu
cd "$(dirname "$0")"
if [ -x .venv/bin/python ]; then PY=.venv/bin/python; else PY=${PYTHON:-python3}; fi
exec "$PY" -m installer "$@"
