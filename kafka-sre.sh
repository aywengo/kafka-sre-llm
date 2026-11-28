#!/bin/sh
# Launcher: offline guard on, then the offline asset check, then `chat` with the flags of configuration R.
# Nothing is answered unless the index, reranker, catalogues and model files all match the release manifest.
set -eu
cd "$(dirname "$0")"
HF_HUB_OFFLINE=1
TRANSFORMERS_OFFLINE=1
export HF_HUB_OFFLINE TRANSFORMERS_OFFLINE
exec .venv/bin/python -m installer launch "$@"
