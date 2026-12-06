#!/usr/bin/env python3
"""M9-2a: G5's draw (freeze 2.5, CR-18, CR-35) as code. Draws the reproducible audit sample of the shipped fact frames.

    python scripts/g5_draw.py --frames FRAMES.jsonl --out SAMPLE.jsonl [--n 200]
    python scripts/g5_draw.py --frames FRAMES.jsonl --out SAMPLE2.jsonl --reaudit SAMPLE.jsonl [--n 200]

Frames are opaque JSON objects (one per line, UTF-8); the draw never reads their fields. A frame's identity is its canonical
JSON, json.dumps(frame, sort_keys=True, separators=(",", ":"), ensure_ascii=False) in UTF-8 (kb_frames.canonical), and the
sha256 of it. The first draw sorts the frames by that sha256 (ascending hex) and takes random.Random(0).sample(sorted, n).
The re-audit draw first checks that the given first sample is exactly the first draw of its size from the same frames, then
takes random.Random(1).sample of the sorted frames whose sha256 is not in the first sample.

The sample file holds one canonical line per frame in draw order; it is never overwritten (written to a temporary file in
the same folder, then moved into place). Only counts and sha256 values are printed, never frame content. Exit codes: 0
written, 2 refused (bad input, duplicate frames, n out of range, an existing --out, a first sample that is not the first
draw). Standard library only.

Not run on the real frames in M9-2a: the conductor runs it once the frame set is pinned (FILL v6-G5). Drafted by a Grok
worker (.claude/cursor-worker.sh) from a written spec; reviewed and tested here (tests/test_g5_draw.py).
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import random
import sys
import tempfile
from pathlib import Path

SEED_FIRST = 0
SEED_REAUDIT = 1
DEFAULT_N = 200


class DrawError(Exception):
    """The draw was refused. The message names no frame content."""


def canonical_json(frame) -> str:
    return json.dumps(
        frame, sort_keys=True, separators=(",", ":"), ensure_ascii=False
    )


def frame_sha256(frame) -> str:
    return hashlib.sha256(canonical_json(frame).encode("utf-8")).hexdigest()


def _record_lines(text: str) -> list:
    """Split JSONL on LF only.

    A terminating LF does not create a record. One further empty (or
    whitespace-only) final line is ignored. Any other empty line is left in
    the list so the caller can refuse it. str.splitlines() is not used: with
    ensure_ascii=False a frame may contain U+2028 or U+2029.
    """
    parts = text.split("\n")
    if parts and parts[-1] == "":
        parts.pop()
    lines = [part[:-1] if part.endswith("\r") else part for part in parts]
    if lines and lines[-1].strip() == "":
        lines.pop()
    return lines


def _has_nonfinite(value) -> bool:
    """True for NaN/Infinity, including numbers that overflowed to a non-finite float."""
    if isinstance(value, float):
        return value != value or value == float("inf") or value == float("-inf")
    if isinstance(value, dict):
        return any(_has_nonfinite(item) for item in value.values())
    if isinstance(value, list):
        return any(_has_nonfinite(item) for item in value)
    return False


def _parse_frames(data: bytes, file_path: Path) -> list:
    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise DrawError(f"not valid UTF-8: {file_path}") from exc

    def parse_constant(_token: str) -> None:
        raise DrawError(f"non-finite JSON constant in {file_path}")

    frames = []
    for line in _record_lines(text):
        if line.strip() == "":
            raise DrawError(f"empty line in {file_path}")
        try:
            obj = json.loads(line, parse_constant=parse_constant)
        except DrawError:
            raise
        except json.JSONDecodeError as exc:
            raise DrawError(f"invalid JSON in {file_path}") from exc
        if not isinstance(obj, dict):
            raise DrawError(f"not a JSON object in {file_path}")
        if _has_nonfinite(obj):
            raise DrawError(f"non-finite JSON constant in {file_path}")
        frames.append(obj)
    return frames


def _load(path) -> tuple:
    file_path = Path(path)
    try:
        data = file_path.read_bytes()
    except OSError as exc:
        raise DrawError(f"cannot read file: {file_path}") from exc
    return _parse_frames(data, file_path), data


def read_frames(path) -> list:
    frames, _data = _load(path)
    return frames


def sort_frames(frames) -> list:
    seen = set()
    decorated = []
    for frame in frames:
        canon = canonical_json(frame)
        if canon in seen:
            raise DrawError("duplicate frame")
        seen.add(canon)
        decorated.append((frame_sha256(frame), frame))
    decorated.sort(key=lambda item: item[0])
    return [frame for _digest, frame in decorated]


def _require_n(n, population: int) -> None:
    if isinstance(n, bool) or not isinstance(n, int) or n < 1 or n > population:
        raise DrawError("n is out of range")


def draw_first(frames, n: int = DEFAULT_N) -> list:
    sorted_frames = sort_frames(frames)
    _require_n(n, len(sorted_frames))
    return random.Random(SEED_FIRST).sample(sorted_frames, n)


def draw_reaudit(frames, first, n: int = DEFAULT_N) -> list:
    """Draw a sample disjoint from ``first``.

    ``first`` must be exactly the first draw of ``len(first)`` frames, in that
    order. ``len(first)`` is the number of frame lines in the first sample
    (a single empty final line is not a frame). Comparison is the sequence of
    canonical lines, so key order inside an object does not matter.
    """
    sorted_frames = sort_frames(frames)
    n_first = len(first)
    if n_first < 1 or n_first > len(sorted_frames):
        raise DrawError("first sample does not match recomputed first draw")
    expected = random.Random(SEED_FIRST).sample(sorted_frames, n_first)
    got_lines = [canonical_json(frame) for frame in first]
    expected_lines = [canonical_json(frame) for frame in expected]
    if got_lines != expected_lines:
        raise DrawError("first sample does not match recomputed first draw")
    excluded = {frame_sha256(frame) for frame in first}
    remaining = [frame for frame in sorted_frames if frame_sha256(frame) not in excluded]
    _require_n(n, len(remaining))
    return random.Random(SEED_REAUDIT).sample(remaining, n)


def write_sample(path, frames) -> str:
    dest = Path(path)
    if dest.exists():
        raise DrawError("output file already exists")
    parent = dest.parent
    if str(parent) == "":
        parent = Path(".")
    if not parent.is_dir():
        raise DrawError("output directory is missing")

    fd, tmp_name = tempfile.mkstemp(prefix=".g5_draw_", suffix=".tmp", dir=str(parent))
    tmp_path = Path(tmp_name)
    replaced = False
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as handle:
            for frame in frames:
                handle.write(canonical_json(frame))
                handle.write("\n")
        if dest.exists():
            raise DrawError("output file already exists")
        os.replace(tmp_path, dest)
        replaced = True
    except DrawError:
        raise
    except OSError as exc:
        raise DrawError(f"cannot write output file: {dest}") from exc
    finally:
        if not replaced and tmp_path.exists():
            try:
                tmp_path.unlink()
            except OSError:
                pass
    return hashlib.sha256(dest.read_bytes()).hexdigest()


def _emit(pairs) -> None:
    for key, value in pairs:
        print(f"{key}: {value}")


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(prog="g5_draw.py")
    parser.add_argument("--frames", required=True)
    parser.add_argument("--out", required=True)
    parser.add_argument("--reaudit", default=None)
    parser.add_argument("--n", type=int, default=DEFAULT_N)
    if argv is None:
        argv = sys.argv[1:]
    try:
        args = parser.parse_args(argv)
    except SystemExit as exc:
        code = exc.code
        if code is None:
            return 0
        try:
            return int(code)
        except (TypeError, ValueError):
            return 2

    try:
        frames, frames_bytes = _load(args.frames)
        frames_sha = hashlib.sha256(frames_bytes).hexdigest()
        if args.reaudit is None:
            sample = draw_first(frames, args.n)
            pairs = [
                ("mode", "first"),
                ("seed", SEED_FIRST),
                ("frames", len(frames)),
                ("frames_sha256", frames_sha),
                ("population", len(frames)),
                ("sample", len(sample)),
            ]
        else:
            try:
                first, first_bytes = _load(args.reaudit)
            except DrawError as exc:
                raise DrawError(f"first sample: {exc}") from exc
            sample = draw_reaudit(frames, first, args.n)
            excluded = {frame_sha256(frame) for frame in first}
            population = sum(
                1 for frame in frames if frame_sha256(frame) not in excluded
            )
            pairs = [
                ("mode", "reaudit"),
                ("seed", SEED_REAUDIT),
                ("frames", len(frames)),
                ("frames_sha256", frames_sha),
                ("excluded", len(first)),
                ("first_sha256", hashlib.sha256(first_bytes).hexdigest()),
                ("population", population),
                ("sample", len(sample)),
            ]
        pairs.append(("sample_sha256", write_sample(args.out, sample)))
        _emit(pairs)
        return 0
    except DrawError as exc:
        message = " ".join(str(exc).split()) or "draw refused"
        print(message, file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
