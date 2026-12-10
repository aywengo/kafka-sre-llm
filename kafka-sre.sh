#!/bin/sh
# Launcher: offline guard on, then the offline asset check, then `chat`.
# check and launch read the manifest work/INSTALLED.json names (v4.1.0 when it names none).
# The argv and env come from that manifest: configuration RE for v4.1.0, configuration M9 for a schema-2 install.
# Nothing is answered unless the checked assets match that manifest. A set KSRE_ONTOLOGY_PATH
# refuses the launch under configuration M9.
set -eu
cd "$(dirname "$0")"
HF_HUB_OFFLINE=1
TRANSFORMERS_OFFLINE=1
export HF_HUB_OFFLINE TRANSFORMERS_OFFLINE
exec .venv/bin/python -m installer launch "$@"
