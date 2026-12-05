#!/usr/bin/env python3
"""Inputs of the strict blind covering-set readers of M8 (B127, PLAN 3.1 step 4). CPU only.

Builds, from rubrics, the inputs D7's strict readers got (scratchpad d7/setcheck/strict/in_T*.jsonl): one line per
set of a point: {"id", "point", "point_text", "set": [chunk ids], "chunks": [{"id", "as_received"}]}. "as_received" is
the chunk the way the model receives it (kafka_sre_rag.prompts.pack_text: "<source> - <title line>\\n<text>", the
chunk text from the frozen chunk file). The rubric's set_evidence, source and chunks are never copied.
Points that are not indexed (no chunk_sets) have no set and are left out.

Default: count only (points and sets per part). Nothing is written unless --write DIR is given, and DIR must be
new or empty.
  --parts NAME=RUBRICS ...   (default: the six M8 judged parts from scripts/m8_eval_sets.json)
  --write DIR                writes in_B01.jsonl, in_B02.jsonl, ... (about --batch sets each, default 100) and
                             in_control.jsonl (--control sets, default 40, random.Random(--seed), seed 127;
                             the lines are copies of lines also in the batches, for a second strict reader).
"""
import argparse
import hashlib
import json
import random
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
from kafka_sre_rag.prompts import pack_text  # noqa: E402

CHUNKS = ROOT / "work" / "v3" / "chunks_s1.jsonl"
DEFAULT_PARTS = {"dev40": "M8_dev40", "J1": "M8_J1", "J2": "M8_J2", "J3": "M8_J3", "J4": "M8_J4", "J5": "M8_J5"}


def load_chunks(path=CHUNKS):
    out = {}
    for line in Path(path).read_text(encoding="utf-8").splitlines():
        if line.strip():
            c = json.loads(line)
            out[c["id"]] = c
    return out


def set_lines(rubrics, chunks):
    """-> (lines, n_points, n_points_with_sets, n_not_indexed). Sets of one point are listed once each, in order."""
    lines, pts, with_sets, not_idx = [], 0, 0, 0
    for r in rubrics:
        for m in r.get("must") or []:
            pts += 1
            sets, seen = m.get("chunk_sets") or [], set()
            if not sets:
                not_idx += 1
                continue
            with_sets += 1
            for s in sets:
                key = tuple(s)
                if key in seen:
                    continue
                seen.add(key)
                lines.append({"id": r["id"], "point": m["id"], "point_text": m["text"], "set": list(s),
                              "chunks": [{"id": c, "as_received": pack_text([chunks[c]])} for c in s]})
    return lines, pts, with_sets, not_idx


def read_jsonl(p):
    return [json.loads(l) for l in Path(p).read_text(encoding="utf-8").splitlines() if l.strip()]


def batches(lines, size):
    n = max(1, round(len(lines) / size))
    k = -(-len(lines) // n)
    return [lines[i:i + k] for i in range(0, len(lines), k)]


def control_sample(lines, n, seed):
    idx = sorted(random.Random(seed).sample(range(len(lines)), min(n, len(lines))))
    return [lines[i] for i in idx]


ALLOWED_KEYS = {"id", "point", "point_text", "set", "chunks"}
FORBIDDEN_WORDS = ("grok", "codex", "gpt", "set_evidence", "must_not", "correct_alternative", "weights_status")


def verify_dir(d):
    """Blindness check: structure and words that can only come from a rubric or a writer log."""
    bad, n = [], 0
    for f in sorted(d.glob("in_*.jsonl")):
        for k, line in enumerate(f.read_text(encoding="utf-8").splitlines(), 1):
            r = json.loads(line)
            n += 1
            if set(r) != ALLOWED_KEYS:
                bad.append("%s:%d keys %s" % (f.name, k, sorted(r)))
            if any(set(c) != {"id", "as_received"} for c in r["chunks"]):
                bad.append("%s:%d chunk keys" % (f.name, k))
            low = line.lower()
            for w in FORBIDDEN_WORDS:
                if w in low:
                    bad.append("%s:%d contains %r" % (f.name, k, w))
    print("verify: %d lines, %d problems" % (n, len(bad)))
    for b in bad[:20]:
        print("  " + b)
    return 1 if bad else 0


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--parts", nargs="*", default=None, help="NAME=RUBRICS.jsonl (default: the M8 judged parts)")
    ap.add_argument("--chunks", default=str(CHUNKS))
    ap.add_argument("--batch", type=int, default=100)
    ap.add_argument("--control", type=int, default=40)
    ap.add_argument("--seed", type=int, default=127)
    ap.add_argument("--write", default=None)
    ap.add_argument("--exclude", nargs="*", default=[], help="item ids left out (they go to a repair round)")
    ap.add_argument("--mix", action="store_true", help="shuffle the sets (seed) before batching, so batches mix parts")
    ap.add_argument("--manifest", action="store_true", help="with --write: MANIFEST.json (batch, set ids, points, parts, sha256)")
    ap.add_argument("--verify", default=None, metavar="DIR", help="check the in_*.jsonl of DIR for blindness and exit")
    a = ap.parse_args(argv)
    if a.verify:
        return verify_dir(Path(a.verify))
    if a.parts:
        parts = dict(p.split("=", 1) for p in a.parts)
    else:
        reg = {s["name"]: s for s in json.loads((ROOT / "scripts" / "m8_eval_sets.json").read_text())["sets"]}
        parts = {k: str(ROOT / reg[v]["rubrics"]) for k, v in DEFAULT_PARTS.items()}
    chunks = load_chunks(a.chunks)
    allines, partof = [], {}
    print("%-8s %7s %10s %12s %6s" % ("part", "points", "indexed", "not_indexed", "sets"))
    for name, path in parts.items():
        rub = [r for r in read_jsonl(path) if r["id"] not in a.exclude]
        ls, pts, ws, ni = set_lines(rub, chunks)
        for x in ls:
            partof[id(x)] = name
        print("%-8s %7d %10d %12d %6d" % (name, pts, ws, ni, len(ls)))
        allines += ls
    print("total sets %d (left out items: %s)" % (len(allines), " ".join(a.exclude) or "none"))
    if a.mix:
        random.Random(a.seed).shuffle(allines)
    if a.write:
        d = Path(a.write)
        if d.exists() and any(d.iterdir()):
            print("refusing: %s is not empty" % d, file=sys.stderr)
            return 2
        d.mkdir(parents=True, exist_ok=True)
        bs = batches(allines, a.batch)
        for i, b in enumerate(bs, 1):
            (d / ("in_B%02d.jsonl" % i)).write_text("".join(json.dumps(x, ensure_ascii=False) + "\n" for x in b), encoding="utf-8")
        cs = control_sample(allines, a.control, a.seed)
        (d / "in_control.jsonl").write_text("".join(json.dumps(x, ensure_ascii=False) + "\n" for x in cs), encoding="utf-8")
        if a.manifest:
            man = {"note": "readers never see this file", "seed": a.seed, "excluded_items": a.exclude, "batches": {},
                   "control": {}}
            def entry(fn, rows):
                sid = ["%s/%s/%s" % (x["id"], x["point"], "+".join(x["set"])) for x in rows]
                return {"file": fn, "sets": len(rows), "set_ids": sid,
                        "points": sorted({"%s/%s" % (x["id"], x["point"]) for x in rows}),
                        "parts": {p: sum(1 for x in rows if partof[id(x)] == p) for p in dict.fromkeys(partof[id(x)] for x in rows)},
                        "sha256": hashlib.sha256((d / fn).read_bytes()).hexdigest()}
            for i, b in enumerate(bs, 1):
                man["batches"]["B%02d" % i] = entry("in_B%02d.jsonl" % i, b)
            man["control"] = entry("in_control.jsonl", cs)
            (d / "MANIFEST.json").write_text(json.dumps(man, indent=1), encoding="utf-8")
        print("wrote %d batches (%s sets) and a control sample of %d to %s" % (len(bs), [len(b) for b in bs], len(cs), d))
    return 0


if __name__ == "__main__":
    sys.exit(main())
