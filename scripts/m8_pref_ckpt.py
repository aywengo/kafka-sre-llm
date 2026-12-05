#!/usr/bin/env python
"""M8 (KAF-5) H-30: find the newest complete mlx-lm-lora training checkpoint, for a resume.

    python scripts/m8_pref_ckpt.py latest ADAPTER_PATH     prints the newest complete NNNNNNN_training_checkpoint dir
    python scripts/m8_pref_ckpt.py check CHECKPOINT_DIR    exit 0 if the directory is a complete checkpoint

Resume with the run's own YAML plus `--resume-checkpoint "$(python scripts/m8_pref_ckpt.py latest ADAPTER_PATH)"`.
The trainer refuses `resume_adapter_file` together with `resume_checkpoint`, so a run that started from an adapter
(P-48) resumes with a YAML that leaves `resume_adapter_file` out; the checkpoint holds the adapter weights.

A directory is complete when state.json (the trainer writes it last) parses with version 1, its iteration equals the
number in the directory name, and model.safetensors, optimizer.safetensors and every rank's rank_NNNNN.safetensors and
rank_NNNNN.json are present and whole (each safetensors header parses and the data ends exactly at the end of the
file). final_training_checkpoint is not a resume point and is not listed. Stdlib only; no mlx.
Exit codes: 0 found / complete, 1 none found / incomplete (the reason is printed on stderr), 2 usage.
"""
import json
import re
import struct
import sys
from pathlib import Path

NAME = re.compile(r"^(\d{7})_training_checkpoint$")


def safetensors_whole(path):
    """-> None if whole, else the reason."""
    try:
        size = path.stat().st_size
        with open(path, "rb") as f:
            head = f.read(8)
            if len(head) < 8:
                return "shorter than its header length"
            (n,) = struct.unpack("<Q", head)
            if 8 + n > size:
                return "header runs past the end of the file"
            header = json.loads(f.read(n))
    except (OSError, ValueError) as e:
        return f"unreadable ({e})"
    end = 0
    for k, v in header.items():
        if k == "__metadata__":
            continue
        a, b = v["data_offsets"]
        if not 0 <= a <= b:
            return f"bad offsets for {k}"
        end = max(end, b)
    if 8 + n + end != size:
        return f"data ends at {8 + n + end} bytes, the file has {size}"
    return None


def check(d):
    """-> (iteration, None) if complete, else (None, reason)."""
    d = Path(d)
    m = NAME.match(d.name)
    if not m:
        return None, f"{d.name} is not an NNNNNNN_training_checkpoint directory"
    try:
        st = json.loads((d / "state.json").read_text(encoding="utf-8"))
    except FileNotFoundError:
        return None, "no state.json (the save did not finish)"
    except (OSError, ValueError) as e:
        return None, f"state.json unreadable ({e})"
    if st.get("version") != 1:
        return None, f"state.json version {st.get('version')!r}, expected 1"
    if st.get("iteration") != int(m.group(1)):
        return None, f"state.json iteration {st.get('iteration')!r} differs from the directory name"
    ws = st.get("world_size")
    if not isinstance(ws, int) or ws < 1:
        return None, f"state.json world_size {ws!r}"
    files = ["model.safetensors", "optimizer.safetensors"]
    files += [f"rank_{r:05d}.safetensors" for r in range(ws)]
    for f in files:
        if not (d / f).exists():
            return None, f"{f} missing"
        why = safetensors_whole(d / f)
        if why:
            return None, f"{f}: {why}"
    for r in range(ws):
        try:
            json.loads((d / f"rank_{r:05d}.json").read_text(encoding="utf-8"))
        except (OSError, ValueError) as e:
            return None, f"rank_{r:05d}.json unreadable ({e})"
    return st["iteration"], None


def latest(adapter_path):
    """-> (dir, None) for the newest complete checkpoint, else (None, the reasons)."""
    cands = sorted((p for p in Path(adapter_path).iterdir() if p.is_dir() and NAME.match(p.name)), reverse=True)
    reasons = []
    for p in cands:
        it, why = check(p)
        if it is not None:
            return p, None
        reasons.append(f"{p.name}: {why}")
    return None, "; ".join(reasons) or "no NNNNNNN_training_checkpoint directories"


def main(argv=None):
    argv = sys.argv[1:] if argv is None else argv
    if len(argv) != 2 or argv[0] not in ("latest", "check"):
        print(__doc__, file=sys.stderr)
        return 2
    if argv[0] == "latest":
        p, why = latest(argv[1])
        if p is None:
            print(f"no complete checkpoint in {argv[1]}: {why}", file=sys.stderr)
            return 1
        print(p)
        return 0
    it, why = check(argv[1])
    if it is None:
        print(f"incomplete: {why}", file=sys.stderr)
        return 1
    print(f"complete: iteration {it}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
