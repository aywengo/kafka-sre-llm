#!/usr/bin/env python3
"""Near-duplicates inside M8 (B127, PLAN 3.1 step 7). CPU only, no model, no server.

Compares the text of every item of the registered M8 sets (dev40, J1 to J5, M8_mech100 when registered, the GRPO
symptoms; every entry of scripts/m8_eval_sets.json whose name starts with "M8_") with the A1 measure of D7's
assembler: `tokens` of scripts/eval2_items_a1.py, Jaccard >= 0.5 or containment >= 0.8 (containment only when
the shorter side has MIN_TOKENS tokens). Pairs inside one set count too.

Usage: .venv/bin/python scripts/m8_within_dups.py [--registry scripts/m8_eval_sets.json]
           [--out work/m8/checks/within_dups.jsonl] [--top 20]
Writes a new file (refuses to overwrite). Rows: the hits, then the nearest non-hits up to --top rows in all,
each with "hit": true/false. Exit 0 whatever the number of hits; the totals are printed.
"""
import argparse
import glob
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
from eval2_items_a1 import CONTAIN_T, JACCARD_T, MIN_TOKENS, tokens  # noqa: E402


def load_set(entry, root=ROOT):
    """-> list of (set name, item id, token set). Only jsonl entries are read."""
    out = []
    if entry.get("kind") != "jsonl":
        return out
    fields = entry.get("text_fields") or ["question"]
    idf = entry.get("id_field") or "id"
    for p in sorted(glob.glob(str(root / entry["path"]))):
        for n, line in enumerate(Path(p).read_text(encoding="utf-8").splitlines(), 1):
            if not line.strip():
                continue
            r = json.loads(line)
            text = " ".join(str(r.get(f) or "") for f in fields)
            out.append((entry["name"], str(r.get(idf) or "%s#%d" % (Path(p).name, n)), tokens(text)))
    return out


def score(a, b):
    inter = len(a & b)
    if not inter:
        return 0.0, 0.0
    j = inter / len(a | b)
    c = inter / min(len(a), len(b)) if min(len(a), len(b)) >= MIN_TOKENS else 0.0
    return j, c


def pairs_of(items):
    """All pairs (x < y) with a non-zero overlap -> list of dicts, best first."""
    res = []
    for x in range(len(items)):
        for y in range(x + 1, len(items)):
            j, c = score(items[x][2], items[y][2])
            if j == 0 and c == 0:
                continue
            res.append({"a_set": items[x][0], "a_id": items[x][1], "b_set": items[y][0], "b_id": items[y][1],
                        "jaccard": round(j, 3), "containment": round(c, 3),
                        "hit": j >= JACCARD_T or c >= CONTAIN_T})
    res.sort(key=lambda p: (-max(p["jaccard"], p["containment"]), p["a_id"], p["b_id"]))
    return res


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--registry", default=str(ROOT / "scripts" / "m8_eval_sets.json"))
    ap.add_argument("--out", default=str(ROOT / "work" / "m8" / "checks" / "within_dups.jsonl"))
    ap.add_argument("--top", type=int, default=20)
    ap.add_argument("--prefix", default="M8_")
    a = ap.parse_args(argv)
    reg = json.loads(Path(a.registry).read_text(encoding="utf-8"))["sets"]
    items, names = [], []
    for e in reg:
        if e["name"].startswith(a.prefix):
            got = load_set(e)
            names.append((e["name"], len(got)))
            items += got
    out = Path(a.out)
    if out.exists():
        print("refusing to overwrite %s" % out, file=sys.stderr)
        return 2
    ps = pairs_of(items)
    hits = [p for p in ps if p["hit"]]
    rows = hits + [p for p in ps if not p["hit"]][:max(0, a.top - len(hits))]
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text("".join(json.dumps(r) + "\n" for r in rows), encoding="utf-8")
    print("sets: " + ", ".join("%s %d" % n for n in names))
    print("items %d, pairs with overlap %d, thresholds J %.2f C %.2f, hits %d" % (
        len(items), len(ps), JACCARD_T, CONTAIN_T, len(hits)))
    for p in rows[:10]:
        print("  %s/%s  %s/%s  j %.3f c %.3f%s" % (p["a_set"], p["a_id"], p["b_set"], p["b_id"], p["jaccard"],
                                                   p["containment"], "  HIT" if p["hit"] else ""))
    return 0


if __name__ == "__main__":
    sys.exit(main())
