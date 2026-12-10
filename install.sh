#!/bin/sh
# Installer B. The default manifest is v4.1.0 (schema 1). --manifest selects another file; a schema-2
# manifest installs configuration M9 (the M9 index is derived here, never downloaded). RE's model is
# installed only with --with-re-model, or by a second run with --manifest installer/manifest_v4.1.0.json.
# The Python packages come from the hash lock requirements.lock (Python 3.12 or 3.13, macOS 14 or newer;
# see README, "One-command install").
#   ./install.sh [--dry-run] [--repair] [--mirror DIR] [--manifest PATH] [--with-re-model] [check | launch]
# Needs OMLX_URL (and OMLX_API_KEY if your oMLX asks for one) in the environment. Network is used only here.
set -eu
cd "$(dirname "$0")"
if [ -x .venv/bin/python ]; then PY=.venv/bin/python; else PY=${PYTHON:-python3}; fi
exec "$PY" -m installer "$@"
