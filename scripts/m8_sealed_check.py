#!/usr/bin/env python3
"""M8 sealed totals-only keep-out check (H-16, the Owner's ruling Q6). The Owner runs it; nobody else does.

It takes a candidate file (training prompts or scenarios) and the sealed .enc files the Owner names on the command
line, decrypts each one IN MEMORY (eval2.decrypt_bytes; key from EVAL_HIDDEN_KEY or the default key file, or --key-file),
and runs the checks of scripts/m8_overlap.py against the decrypted items: exact, span8, bm25, near_dup, family, kind,
objects (and seed_covering, for sealed rubrics given with --sealed-rubrics: P-30).

It prints TOTALS ONLY: the number of candidates with any hit, the number per check, and the number per sealed file.
No id, no text, no list; it writes no file (not even a log); the plaintext never touches the disk. A file that cannot be
decrypted or read is reported by its number and the kind of failure, never by content.

Usage:
  EVAL_HIDDEN_KEY=... .venv/bin/python scripts/m8_sealed_check.py CANDIDATES.jsonl [--scenarios FILE]
      --sealed A.jsonl.enc B.jsonl.enc ... [--sealed-rubrics R.jsonl.enc ...] [--text-fields question]
      [--chunks work/v3/chunks.jsonl] [--bank work/v3/questions.jsonl] [--min-names 2] [--key-file PATH]
Sealed item files: JSON Lines with the fields the open sets have (`question` or the --text-fields, `family`, `kind`).
"""
import argparse
import json
import sys
from collections import defaultdict
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import m8_overlap as mo  # noqa: E402
import eval2  # noqa: E402


def decrypt_rows(path, key_file=None):
    """The JSON rows of one sealed file, decrypted in memory. Raises ValueError with a content-free reason."""
    p = Path(path)
    if not p.is_file():
        raise ValueError("file not found")
    try:
        data = eval2.decrypt_bytes(p.read_bytes(), key_file)
    except eval2.EvalError as e:
        raise ValueError(f"decryption failed ({e})") from None
    except Exception as e:  # noqa: BLE001 -- never show anything the exception might carry
        raise ValueError(f"decryption failed ({type(e).__name__})") from None
    try:
        return [json.loads(l) for l in data.decode("utf-8").splitlines() if l.strip()]
    except Exception as e:  # noqa: BLE001
        raise ValueError(f"not JSON Lines ({type(e).__name__})") from None


def items_of(rows, text_fields, id_field="id", family_field="family", kind_field="kind"):
    out = []
    for n, r in enumerate(rows, 1):
        texts = [r[k] for k in text_fields if isinstance(r.get(k), str)]
        out.append({"id": str(r.get(id_field) or f"row{n}"), "texts": texts, "family": r.get(family_field),
                    "kind": r.get(kind_field)})
    return out


def sealed_check(cands, files, rubric_files, chunks, text_fields, key_file=None, min_names=mo.MIN_NAMES, bank_seeds=None):
    """-> (totals dict, failures list). totals: any, by_check {check: n candidates}, by_file [{label, items, candidates,
    by_check}]. Only counts leave this function."""
    ck = mo.Checker({"sets": []}, chunks, min_names)
    labels, failures = [], []
    for i, f in enumerate(files, 1):
        label = f"sealed file {i} ({Path(f).name})"
        try:
            rows = decrypt_rows(f, key_file)
        except ValueError as e:
            failures.append(f"{label}: {e}")
            continue
        spec = {"name": label, "path": "", "kind": "jsonl", "text_fields": list(text_fields), "kind_specific": False}
        ck.sets.append(ck.prepare_items(spec, items_of(rows, text_fields)))
        labels.append(label)
        del rows
    hits = mo.run(cands, ck)
    n_items = {P["spec"]["name"]: P["n"] for P in ck.sets}
    cover = {}
    for i, f in enumerate(rubric_files, 1):
        label = f"sealed rubrics {i} ({Path(f).name})"
        try:
            cover[label] = mo.covering_map(decrypt_rows(f, key_file))
        except ValueError as e:
            failures.append(f"{label}: {e}")
    if cover:
        hits += mo.seed_hits(cands, cover, bank_seeds)
        n_items.update({k: len({i for v in m.values() for i in v}) for k, m in cover.items()})
    by_check = defaultdict(set)
    by_file = defaultdict(lambda: defaultdict(set))
    for h in hits:
        by_check[h["check"]].add(h["candidate_id"])
        by_file[h["set"]][h["check"]].add(h["candidate_id"])
    totals = {"candidates": len(cands),
              "any": len({h["candidate_id"] for h in hits}),
              "by_check": {k: len(v) for k, v in sorted(by_check.items())},
              "by_file": [{"label": n, "items": n_items[n],
                           "candidates": len({c for v in by_file[n].values() for c in v}),
                           "by_check": {k: len(v) for k, v in sorted(by_file[n].items())}} for n in n_items]}
    return totals, failures


def render(totals, failures):
    lines = [f"candidates: {totals['candidates']}; candidates with any hit: {totals['any']}",
             "per check (candidates): " + (", ".join(f"{k} {v}" for k, v in totals["by_check"].items()) or "-")]
    for f in totals["by_file"]:
        lines.append(f"  {f['label']:56s} items {f['items']:4d}  candidates hit {f['candidates']:4d}  "
                     + (", ".join(f"{k} {v}" for k, v in f["by_check"].items()) or "-"))
    lines += [f"FAILED {m}" for m in failures]
    return "\n".join(lines)


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("candidates")
    ap.add_argument("--scenarios")
    ap.add_argument("--sealed", nargs="+", default=[], help="sealed item files (.enc)")
    ap.add_argument("--sealed-rubrics", nargs="+", default=[], help="sealed rubrics files (.enc): seed-covering check")
    ap.add_argument("--text-fields", nargs="+", default=["question"])
    ap.add_argument("--chunks", default=str(mo.ROOT / "work/v3/chunks.jsonl"))
    ap.add_argument("--bank", default=str(mo.ROOT / "work/v3/questions.jsonl"))
    ap.add_argument("--min-names", type=int, default=mo.MIN_NAMES)
    ap.add_argument("--key-file", help="key file path (default: EVAL_HIDDEN_KEY or eval2's default location)")
    a = ap.parse_args(argv)
    if not (a.sealed or a.sealed_rubrics):
        ap.error("name at least one sealed file")
    mo.refuse_sealed(a.candidates)   # the candidate side is never a sealed path
    if a.scenarios:
        mo.refuse_sealed(a.scenarios)
    cands = mo.load_candidates(a.candidates, a.scenarios)
    bank_seeds = {}
    if a.sealed_rubrics and any(not c["row"].get("seed_chunk_id") for c in cands) and Path(a.bank).is_file():
        for l in Path(a.bank).read_text().splitlines():
            if l.strip():
                r = json.loads(l)
                if r.get("seed_chunk_id"):
                    bank_seeds[str(r.get("id"))] = r["seed_chunk_id"]
    totals, failures = sealed_check(cands, a.sealed, a.sealed_rubrics, a.chunks, a.text_fields, a.key_file,
                                    a.min_names, bank_seeds)
    print(render(totals, failures))
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
