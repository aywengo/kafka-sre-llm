#!/usr/bin/env python
"""M8 (KAF-5) B218: P-12's merge parity (freeze 1.1 (b), H-04): "on 16 fixed RE prompts, greedy, the fused BF16 checkpoint and base +
adapter give identical tokens on at least 15 of 16, and no first divergence comes before token 50. Any other result stops the exports
for the conductor."

  m8_parity.py check-prompts --input ROWS [--no-pin]
  m8_parity.py gen ANSWER-ARGS...          (work/m8/venv/bin/python; = scripts/m8_gen.py ANSWER-ARGS, plus <out>.tokens.jsonl)
  m8_parity.py compare --fused TOK --adapter TOK --ids IDS --out RESULT.json [--prompts ROWS]

The 16 prompts (the freeze does not list them; B218 fixed the rule before any run): all 16 rows of
work/m8/probe2/data/gen16.jsonl, in file order, ids from gen16.ids.jsonl. They are probe 2's 16 RE prompts (B104: bank questions with no
hit in any open set by scripts/m8_overlap.py, messages by scripts/m8_build_rows.py --prompts-only --no-terms), the set behind P-72's and
H-33's "of 16"; not an evaluation file. Both files are pinned by sha256 below; `check-prompts` refuses any other content.

gen: imports scripts/m8_gen.py unchanged, wraps its run_batch and append (as probe 2's launch.py did, B104 item 5) and runs
m8_gen.main(ARGS): the answer file, its .settings.json and .done are m8_gen's own; the generated token ids of each item go to
<out>.tokens.jsonl as {"id", "tokens"}, written before the item's answer row (a stop between the two makes the resume generate that item
again, and the last tokens row of an id counts). The chain runs it at batch 1 on both sides (one prompt per batch: no batch-mate's length
can change another prompt's batch shape; P-71: the same batch size, backend and precision path on both sides), greedy, RE's max_tokens.

compare (stdlib only; reads token ids and ids, never text): per prompt, identical or the 0-based index of the first differing token
(when one sequence is a prefix of the other, the shorter length). "No first divergence before token 50" is read as: every first
divergence has index >= 50, i.e. the first 50 generated tokens are equal on both sides. Pass = identical on >= 15 of 16 AND no divergence
index < 50. The result file holds counts, ids, indices, lengths and sha256s only.
Exit codes: 0 pass; 3 parity failed (the chain stops; any export waits for the conductor); 4 could not compare (a missing id or file);
2 refused (arguments, pins).
"""
import argparse
import hashlib
import json
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PROMPTS_REL = "work/m8/probe2/data/gen16.jsonl"
PROMPTS_SHA256 = "61ca897f39892d64ad9cf33ec9778ce7e749080532767662c3bb403e0a2aaebb"
IDS_SHA256 = "cdfd57394e2a68429136ad32234ba34638f89cd5bfdf55f2bf1ce62c92d2454d"
N_PROMPTS = 16
MIN_IDENTICAL = 15
MIN_FIRST_DIVERGENCE = 50       # 0-based index: tokens 0..49 must be equal
EXIT_PASS, EXIT_REFUSED, EXIT_FAIL, EXIT_INCOMPLETE = 0, 2, 3, 4
RULE = (f"P-12: identical tokens on at least {MIN_IDENTICAL} of {N_PROMPTS}, and every first divergence at 0-based index >= "
        f"{MIN_FIRST_DIVERGENCE} (the first {MIN_FIRST_DIVERGENCE} generated tokens equal); greedy, batch 1 on both sides")


def sha_file(p):
    return hashlib.sha256(Path(p).read_bytes()).hexdigest()


def ids_path(rows):
    return Path(rows).with_suffix(".ids.jsonl")


def read_ids(p):
    return [json.loads(l)["id"] for l in Path(p).read_text(encoding="utf-8").splitlines() if l.strip()]


def check_prompts(rows, pin=True):
    """-> (ids, rows_sha, ids_sha). Raises ValueError with the reason."""
    rows, side = Path(rows), ids_path(rows)
    if not rows.is_file() or not side.is_file():
        raise ValueError(f"{rows} or its {side.name} is missing")
    rs, isha = sha_file(rows), sha_file(side)
    if pin and (rs, isha) != (PROMPTS_SHA256, IDS_SHA256):
        raise ValueError(f"the prompts' sha256 ({rs[:12]}..., ids {isha[:12]}...) are not the pinned ones ({PROMPTS_SHA256[:12]}..., "
                         f"{IDS_SHA256[:12]}...)")
    n = sum(1 for l in rows.read_text(encoding="utf-8").splitlines() if l.strip())
    ids = read_ids(side)
    if n != N_PROMPTS or len(ids) != N_PROMPTS or len(set(ids)) != N_PROMPTS:
        raise ValueError(f"{n} rows and {len(ids)} ids ({len(set(ids))} distinct), not {N_PROMPTS}")
    return ids, rs, isha


def cmd_check_prompts(a):
    try:
        ids, rs, isha = check_prompts(a.input, pin=not a.no_pin)
    except (ValueError, OSError, KeyError, json.JSONDecodeError) as e:
        print(f"REFUSED: P-12's prompts: {e}", file=sys.stderr)
        return EXIT_REFUSED
    print(f"[p12] prompts: {len(ids)} rows in file order, sha256 {rs}, ids sha256 {isha}" + (" (pinned)" if not a.no_pin else
                                                                                             " (NOT pinned: a rehearsal)"))
    return 0


# ---------------------------------------------------------------- gen: m8_gen.main with the token ids kept
def run_gen(argv, gen_module=None):
    """Runs scripts/m8_gen.py's main(argv) with run_batch and append wrapped; returns its exit code."""
    if gen_module is None:
        sys.path.insert(0, str(ROOT / "scripts"))
        import m8_gen as gen_module
    G = gen_module
    queue = []
    o_run, o_append = G.run_batch, G.append

    def run_batch(model, tokenizer, token_lists, *a, **k):
        texts, tids, st = o_run(model, tokenizer, token_lists, *a, **k)
        queue[:] = [[int(x) for x in t] for t in tids]
        return texts, tids, st

    def append(out, row):
        if queue:
            toks = queue.pop(0)
            with open(str(out) + ".tokens.jsonl", "a", encoding="utf-8") as f:
                f.write(json.dumps({"id": row["id"], "tokens": toks}) + "\n")
                f.flush()
                os.fsync(f.fileno())
        o_append(out, row)

    G.run_batch, G.append = run_batch, append
    try:
        return G.main(argv)
    finally:
        G.run_batch, G.append = o_run, o_append


# ---------------------------------------------------------------- compare
def load_tokens(p):
    out = {}
    for l in Path(p).read_text(encoding="utf-8").splitlines():
        if l.strip():
            r = json.loads(l)
            out[r["id"]] = [int(x) for x in r["tokens"]]          # the last row of an id counts (a resumed item)
    return out


def first_div(a, b):
    """None when identical, else the 0-based index of the first differing token (the shorter length for a strict prefix)."""
    for i, (x, y) in enumerate(zip(a, b)):
        if x != y:
            return i
    return None if len(a) == len(b) else min(len(a), len(b))


def compare(fused, adapter, ids):
    """-> the result dict (pass, counts, per-id indices)."""
    per, missing = [], []
    for pid in ids:
        if pid not in fused or pid not in adapter:
            missing.append(pid)
            continue
        i = first_div(fused[pid], adapter[pid])
        per.append({"id": pid, "identical": i is None, "first_divergence": i, "len_fused": len(fused[pid]),
                    "len_adapter": len(adapter[pid])})
    k = sum(1 for p in per if p["identical"])
    divs = [p["first_divergence"] for p in per if not p["identical"]]
    early = [p["id"] for p in per if not p["identical"] and p["first_divergence"] < MIN_FIRST_DIVERGENCE]
    ok = not missing and len(per) == len(ids) and k >= MIN_IDENTICAL and not early
    return {"rule": RULE, "n": len(ids), "compared": len(per), "missing": missing, "identical": k,
            "earliest_divergence": min(divs) if divs else None, "early_divergence_ids": early, "pass": ok, "per_prompt": per,
            "min_identical": MIN_IDENTICAL, "min_first_divergence_index": MIN_FIRST_DIVERGENCE}


def cmd_compare(a):
    try:
        ids = read_ids(a.ids)
        if len(ids) != N_PROMPTS and not a.any_n:
            raise ValueError(f"{len(ids)} ids, not {N_PROMPTS}")
    except (ValueError, OSError, KeyError, json.JSONDecodeError) as e:
        print(f"REFUSED: {e}", file=sys.stderr)
        return EXIT_REFUSED
    try:
        fused, adapter = load_tokens(a.fused), load_tokens(a.adapter)
    except (OSError, KeyError, ValueError) as e:
        print(f"PARITY INCOMPLETE: a token file cannot be read ({type(e).__name__}: {e}); nothing compared", file=sys.stderr)
        return EXIT_INCOMPLETE
    res = compare(fused, adapter, ids)
    res.update({"fused_tokens": os.path.relpath(a.fused, ROOT) if Path(a.fused).is_absolute() else a.fused,
                "adapter_tokens": os.path.relpath(a.adapter, ROOT) if Path(a.adapter).is_absolute() else a.adapter,
                "fused_tokens_sha256": sha_file(a.fused), "adapter_tokens_sha256": sha_file(a.adapter),
                "ids_sha256": sha_file(a.ids)})
    if a.prompts:
        res["prompts_sha256"] = sha_file(a.prompts)
    out = Path(a.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    tmp = out.with_name("." + out.name + ".tmp")
    tmp.write_text(json.dumps(res, indent=1, sort_keys=True) + "\n", encoding="utf-8")
    os.rename(tmp, out)
    if res["missing"]:
        print(f"PARITY INCOMPLETE: {len(res['missing'])} of {res['n']} prompts have no tokens on one side "
              f"({', '.join(res['missing'][:4])}); result {a.out}", file=sys.stderr)
        return EXIT_INCOMPLETE
    ed = res["earliest_divergence"]
    line = (f"[p12] parity: {res['identical']} of {res['n']} identical; earliest first divergence "
            f"{'none' if ed is None else f'at token index {ed}'}; "
            f"{len(res['early_divergence_ids'])} before index {MIN_FIRST_DIVERGENCE}; ")
    if res["pass"]:
        print(line + f"PASS ({RULE}); result {a.out}", flush=True)
        return EXIT_PASS
    print(line + f"FAILED ({RULE}); result {a.out}; the exports wait for the conductor", flush=True)
    return EXIT_FAIL


def build_parser():
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("check-prompts")
    p.add_argument("--input", default=str(ROOT / PROMPTS_REL))
    p.add_argument("--no-pin", action="store_true", help="rehearsals only: skip the sha256 pins")
    p.set_defaults(fn=cmd_check_prompts)
    p = sub.add_parser("compare")
    p.add_argument("--fused", required=True)
    p.add_argument("--adapter", required=True)
    p.add_argument("--ids", required=True)
    p.add_argument("--out", required=True)
    p.add_argument("--prompts", default=None)
    p.add_argument("--any-n", action="store_true", help="tests only: accept another number of ids")
    p.set_defaults(fn=cmd_compare)
    return ap


def main(argv=None):
    argv = sys.argv[1:] if argv is None else argv
    if argv[:1] == ["gen"]:
        return run_gen(argv[1:])
    a = build_parser().parse_args(argv)
    return a.fn(a)


if __name__ == "__main__":
    sys.exit(main())
