#!/usr/bin/env python3
"""M9-1 pass 4's draw (freeze v5 3.2, CR-33): `pass4_draw` exactly as the freeze prints it, and nothing else that draws.

  .venv/bin/python scripts/m9_1_draw.py        prints this file's sha256 (the value FILL H pins as the draw code's sha256)

The chain (scripts/m9_1_lib.py `draw`) imports pass4_draw from here, runs it once per primary build after pass 2, writes its
input and the selected ids to the draw log (never overwritten) and the log's sha256 to a ledger line before any pass-4 timing.
The function between the two marker lines is a verbatim copy of the freeze's code block; tests/test_m9_1_chain.py holds a
second verbatim copy and compares both the source and the results. Do not edit it: a change is a new freeze version.
"""
import hashlib
import random
import sys
from pathlib import Path


# ---- freeze v5 3.2, verbatim (CR-33) ----
def pass4_draw(eligible_ids, blocked_ids, seed):
    elig = sorted(eligible_ids)
    blocked = [i for i in elig if i in blocked_ids]
    others = [i for i in elig if i not in blocked_ids]
    rng = random.Random(seed)
    b = rng.sample(blocked, min(5, len(blocked)))
    o = rng.sample(others, min(5, len(others)))
    return b + o
# ---- end of the verbatim copy ----


def file_sha256(path=None):
    """sha256 of this file's bytes (the draw code's pin)."""
    return hashlib.sha256(Path(path or __file__).resolve().read_bytes()).hexdigest()


def main(argv=None):
    print(f"m9_1_draw.py sha256 {file_sha256()}", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
