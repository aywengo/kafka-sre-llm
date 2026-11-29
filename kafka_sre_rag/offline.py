"""The offline guard of the runtime. Stdlib only, and it imports nothing of the runtime.

`python -m kafka_sre_rag ask|chat|serve` calls `apply()` first in main(), before huggingface_hub, transformers or
sentence-transformers is imported: huggingface_hub reads HF_HUB_OFFLINE (and TRANSFORMERS_OFFLINE) once, at import. With both
set, the reranker is read from the local cache and nothing is fetched from the Hub, whatever the caller exported. It is called
from main(), not from the package, because the installer and the scripts import the package and download with it.

A variable the caller set on purpose to a false value (0, false, no, off) is kept, with one warning line on stderr."""
import os
import sys

VARIABLES = ("HF_HUB_OFFLINE", "TRANSFORMERS_OFFLINE")
FALSE_VALUES = ("0", "false", "no", "off")


def apply(environ=None, err=None):
    """Set each variable to 1 when it is unset or empty. Returns the names the caller had set to a false value."""
    environ = os.environ if environ is None else environ
    err = sys.stderr if err is None else err
    kept = []
    for name in VARIABLES:
        value = environ.get(name)
        if value is None or not value.strip():
            environ[name] = "1"
        elif value.strip().lower() in FALSE_VALUES:
            kept.append(name)
    if kept:
        print("warning: %s=%s is set: this run may contact huggingface.co (the release runs offline by default)."
              % (kept[0], environ[kept[0]]), file=err, flush=True)
    return kept
