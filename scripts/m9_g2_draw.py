#!/usr/bin/env python3
"""M9 G2's Owner sample (design 3.2 and 3.3, C1): `owner_sample` exactly as the design prints it, and nothing else that
draws for the chain.

  .venv/bin/python scripts/m9_g2_draw.py        prints this file's sha256 (the value readers.owner.draw_code pins)
  .venv/bin/python scripts/m9_g2_draw.py --cleared FILE --seeds FILE --out FILE
                                                 the Owner's independent way to reproduce the draw (kept by the
                                                 conductor's ruling on PR #42): over {build: [cleared ids]} and
                                                 {build: seed}, with the same owner_sample; writes
                                                 {build: [selected ids]} exclusively and prints only that file's sha256
                                                 and the number of distinct selected ids (no per-build count, A6)

scripts/m9_final_read.py `draw` imports owner_sample from here, checks this file's sha256 against the pin, runs it once per
G2 build on the cleared answers, and writes its input hashes, c, k and the selected ids to owner_draw.json (never
overwritten) with the log's sha256 in a ledger line before the form is built. The block between the two marker lines is a
verbatim copy of design 3.2's code block; tests/test_m9_g2_draw.py holds a second verbatim copy and compares both the
source and the results. Do not edit it: a change is a new design and freeze version.

k = (c + 9) // 10, then random.Random(seed).sample on the sorted ids; the result is sorted. SPEC_TEXT is section 3.3's
rounding rule, verbatim.

Written by a Grok worker (package P2); adapted to the m9_1_draw.py form (the verbatim block, the file's sha256) in review.
"""
import argparse
import hashlib
import json
import sys
from pathlib import Path

# Section 3.3, the recommended rounding and draw-count rule, verbatim.
SPEC_TEXT = (
    "**Recommended: k_b = ⌈c_b / 10⌉ = (c_b + 9) // 10** (C1). Here c_b is the number of cleared answers of build b, and\n"
    "c_b ≤ n − flagged_b − missing_b − unread_b. The rule never samples below 10 %, and it samples at least one answer when\n"
    "any is cleared."
)


# ---- design 3.2, verbatim (CR-33's form) ----
import random

def sample_size(c):
    return (c + 9) // 10                       # ceil(c / 10) in integer arithmetic; 0 when c = 0

def owner_sample(cleared_ids, seed):
    ids = sorted(cleared_ids)                  # scenario ids, ascending string order
    return sorted(random.Random(seed).sample(ids, sample_size(len(ids))))
# ---- end of the verbatim copy ----


def file_sha256(path=None):
    """sha256 of this file's bytes (the draw code's pin)."""
    return hashlib.sha256(Path(path or __file__).resolve().read_bytes()).hexdigest()


def checked_sample(cleared_ids, seed):
    """owner_sample with its input checked first, for the stand-alone CLI: duplicate ids, a non-int seed, or k > c
    raise ValueError (the message names no id or seed). An empty input returns []."""
    if isinstance(seed, bool) or not isinstance(seed, int):
        raise ValueError("non-int seed")
    ids = list(cleared_ids)
    if len(ids) != len(set(ids)):
        raise ValueError("duplicate ids")
    if sample_size(len(ids)) > len(ids):
        raise ValueError("k > c")
    return owner_sample(ids, seed)


class _InputError(Exception):
    """An input or output-file error. The message is the file, and the field when there is one."""


def _read_object(path):
    try:
        with open(path, encoding="utf-8") as handle:
            raw = handle.read()
    except (OSError, UnicodeError):
        raise _InputError(str(path)) from None
    try:
        data = json.loads(raw)
    except json.JSONDecodeError:
        raise _InputError(str(path)) from None
    if not isinstance(data, dict):
        raise _InputError(str(path)) from None
    return data


def _draw_file(cleared_path, seeds_path):
    cleared = _read_object(cleared_path)
    seeds = _read_object(seeds_path)
    missing = sorted(set(cleared) - set(seeds))
    extra = sorted(set(seeds) - set(cleared))
    if missing:
        raise _InputError(f"{seeds_path}: {missing[0]}")
    if extra:
        raise _InputError(f"{seeds_path}: {extra[0]}")
    drawn = {}
    for build in sorted(cleared):
        ids = cleared[build]
        seed = seeds[build]
        if not isinstance(ids, list) or any(not isinstance(item, str) for item in ids):
            raise _InputError(f"{cleared_path}: {build}")
        if isinstance(seed, bool) or not isinstance(seed, int):
            raise _InputError(f"{seeds_path}: {build}")
        try:
            drawn[build] = checked_sample(ids, seed)
        except ValueError:
            raise _InputError(f"{cleared_path}: {build}") from None
    return drawn


def _distinct(drawn):
    chosen = set()
    for ids in drawn.values():
        chosen.update(ids)
    return len(chosen)


def _write_exclusive(path, drawn):
    payload = (
        json.dumps(drawn, sort_keys=True, indent=2, ensure_ascii=False) + "\n"
    ).encode("utf-8")
    try:
        with open(path, "xb") as handle:
            handle.write(payload)
    except OSError:
        raise _InputError(str(path)) from None
    return hashlib.sha256(payload).hexdigest()


def main(argv=None):
    argv = sys.argv[1:] if argv is None else list(argv)
    if not argv:
        print(f"m9_g2_draw.py sha256 {file_sha256()}", flush=True)
        return 0
    parser = argparse.ArgumentParser(
        prog="m9_g2_draw.py",
        description="The Owner's independent way to reproduce G2's blind draw: given each build's cleared ids and its "
                    "pinned seed, it draws with the same owner_sample that scripts/m9_final_read.py draw uses, so the "
                    "selection equals the one in owner_draw.json. It writes {build: [selected ids]} to --out (never "
                    "overwritten) and prints only that file's sha256 and the number of distinct selected ids. Run "
                    "without arguments, it prints this file's sha256.")
    parser.add_argument("--cleared", required=True, help="JSON file {build: [cleared scenario ids]}")
    parser.add_argument("--seeds", required=True, help="JSON file {build: seed (int)}, the pinned sample_seeds")
    parser.add_argument("--out", required=True, help="output JSON file, created exclusively")
    args = parser.parse_args(argv)
    try:
        drawn = _draw_file(args.cleared, args.seeds)
        digest = _write_exclusive(args.out, drawn)
    except _InputError as err:
        print(err, file=sys.stderr)
        return 2
    print(digest)
    print(_distinct(drawn))
    return 0


if __name__ == "__main__":
    sys.exit(main())
