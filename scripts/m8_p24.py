#!/usr/bin/env python3
"""P-24 and P-26 on line N's mechanical answers (B256; spec: runs/m8/P24_SCORING_RULINGS.md, 11 points; freeze v10 1.4).

Seven builds (bf16, ptq8, ptq4, ptq2, qat2, dwq4, dwq2), the 100 items of M8_mech100_owner. Per build: check the answer file's
sha256 against its step record, convert (m8_blind convert_rows, H-34), score_item per item -> all_pass.
  P-24: d = all_pass(build) - all_pass(bf16) per item; paired percentile bootstrap of the mean (10,000 resamples, seed 0,
        m8_blind.bootstrap_p5, P-04's method); pass when p5 > -0.05 (ptq8, ptq4, ptq2, qat2; dwq4 and dwq2: no bar).
  P-26: d = qat2 - ptq2; better when p5 > 0, else "no measured difference". dwq4 - ptq4, dwq2 - ptq2: no bar.
Beside the tests: all-pass k/100 with Wilson 95 %, per kind, format failures, answers with >= 1 nonexistent identifier
(eval2_idcheck via m8_teacher.Checks, as l2_checks.py), truncated / empty / errored / missing counts.
Prints totals only: never an item id, question, check or answer text. Per-item rows go to the score directory.

Usage (repository root):
  .venv/bin/python scripts/m8_p24.py --check-inputs     # verify shas, print rows and truncated per build, exit
  .venv/bin/python scripts/m8_p24.py                    # the one score run (refuses to overwrite earlier output)
Takes no server and no model: CPU only."""
import argparse
import hashlib
import json
import statistics
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
sys.path.insert(0, str(ROOT))

import m8_blind as MB  # noqa: E402

BUILDS = ("bf16", "ptq8", "ptq4", "ptq2", "qat2", "dwq4", "dwq2")
RECORDS = {"bf16": "N1bf16", "ptq8": "N1ptq8", "ptq4": "N1ptq4", "ptq2": "N1ptq2", "qat2": "N1qat2",
           "dwq4": "M1e4", "dwq2": "M1e2"}
P24_BAR = ("ptq8", "ptq4", "ptq2", "qat2")          # the -5-point bound applies to these
P24_NO_BAR = ("dwq4", "dwq2")
BOUND = -0.05
STEPS_DIR = "work/m8/line_mn/dpo_e2/steps"
ITEMS = "work/m8/mech/items_m8_mech100_owner.jsonl"
ROWS = "work/m8/line_n/rows/mech_rows.jsonl"
M0_RECORD = "M0"
ROWS_JSON = "work/m8/line_n/rows/rows.json"
RULINGS = "runs/m8/P24_SCORING_RULINGS.md"
SCORE_DIR = "work/m8/line_n/dpo_e2/score"
# Pinned values. Tests pass their own `pins`; the real run uses PINS.
PINS = {"rulings": "e52b69c95d81c705a215202389d30600b897c4f76f2ee363132ef1b6d765110e",      # the rulings file, as written
        "items": "2e187ab60656faf544cf5ac53ac67296e0e91ee0a4762c35dd4954bc6cc92156",         # FREEZE.md 1.4 (line 572)
        "catalogue": "e319653a543211a5366cd1a5734c83ee4d2683c2d41077058369116804a8447e"}     # FREEZE.md line 668
N_ITEMS = 100


class InputError(Exception):
    """An input is missing or its sha256 does not match: stop with no score."""


def sha256_file(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def rd(path):
    return [json.loads(l) for l in Path(path).read_text(encoding="utf-8").splitlines() if l.strip()]


# ---------------------------------------------------------------- inputs
def load_inputs(root, pins=None, require_m0=True):
    """Verify every input's sha256. -> dict of paths, shas, and per-build {record, answers path, sha, record facts}."""
    root = Path(root)
    pins = pins or PINS
    out = {"shas": {}, "builds": {}}

    def need(rel):
        p = root / rel
        if not p.is_file():
            raise InputError(f"missing input: {rel}")
        return p

    rul = need(RULINGS)
    rsh = sha256_file(rul)
    if rsh != pins["rulings"]:
        raise InputError(f"rulings file sha256 {rsh} differs from the pinned {pins['rulings']}")
    out["shas"][RULINGS] = rsh
    items = need(ITEMS)
    isha = sha256_file(items)
    if isha != pins["items"]:
        raise InputError(f"items sha256 {isha} differs from the pinned {pins['items']}")
    out["shas"][ITEMS] = isha
    rows = need(ROWS)
    rsha = sha256_file(rows)
    out["shas"][ROWS] = rsha
    ids = rows.with_suffix(".ids.jsonl")
    if not ids.is_file():
        raise InputError(f"missing input: {ids.relative_to(root)}")
    out["shas"][str(ids.relative_to(root))] = sha256_file(ids)
    # how M0 recorded the prompt rows: the M0 step record (file sha) and rows.json (items, rows and ids shas)
    if require_m0:
        m0 = json.loads(need(f"{STEPS_DIR}/{M0_RECORD}.done").read_text())
        want = (m0.get("outputs") or {}).get(ROWS)
        if not want or want[1] != rsha:
            raise InputError("prompt rows sha256 differs from the M0 step record")
        rj = json.loads(need(ROWS_JSON).read_text())
        if rj["rows"]["sha256"] != rsha:
            raise InputError("prompt rows sha256 differs from rows.json")
        if rj["rows"]["ids_sha256"] != out["shas"][str(ids.relative_to(root))]:
            raise InputError("prompt row ids sha256 differs from rows.json")
        if rj["items"]["sha256"] != isha:
            raise InputError("items sha256 differs from rows.json")
        out["shas"][f"{STEPS_DIR}/{M0_RECORD}.done"] = sha256_file(root / STEPS_DIR / f"{M0_RECORD}.done")
        out["shas"][ROWS_JSON] = sha256_file(root / ROWS_JSON)
    for b in BUILDS:
        recp = need(f"{STEPS_DIR}/{RECORDS[b]}.done")
        rec = json.loads(recp.read_text())
        outs = rec.get("outputs") or {}
        if len(outs) != 1:
            raise InputError(f"build {b}: the step record names {len(outs)} output files, not 1")
        (rel, val), = outs.items()
        ap = need(rel)
        asha = sha256_file(ap)
        if val[1] != asha:
            raise InputError(f"build {b}: answer file sha256 {asha} differs from the record's {val[1]}")
        out["shas"][f"{STEPS_DIR}/{RECORDS[b]}.done"] = sha256_file(recp)
        out["shas"][rel] = asha
        out["builds"][b] = {"record": RECORDS[b], "path": str(ap), "rel": rel, "sha256": asha,
                            "facts": rec.get("facts") or {}}
    out["items"], out["rows"] = str(items), str(rows)
    return out


# ---------------------------------------------------------------- scoring
def real_scorers():
    """-> (score_fn(item, text) -> score_item dict, id_fn(text, material, user) -> nonexistent count, catalogue hash)."""
    import eval2_score as ES
    import m8_teacher as T
    from kafka_sre_rag.catalogue import Catalogues, catalogue_hash
    cats = Catalogues.load(None)
    absent = [n for n in cats.data if cats.data[n] is None]
    if absent:
        raise InputError(f"{len(absent)} catalogue file(s) did not load (Catalogues.load returns None for a missing file)")
    checks = T.Checks()

    def score_fn(item, text):
        return ES.score_item(item, text, cats)

    def id_fn(text, material, user):
        return checks.run(text, material, user)["idcheck"]["nonexistent"]
    return score_fn, id_fn, catalogue_hash(None), ES


def score_build(items, answer_path, expected_sha, prompts, score_fn, id_fn, wilson, group_stats):
    """One build -> (per-item rows, counts). Missing, empty and errored answers fail their item (n stays len(items));
    a truncated answer is scored as it stands (P-05)."""
    data = Path(answer_path).read_bytes()               # read once: these bytes are hashed and these bytes are scored
    got = hashlib.sha256(data).hexdigest()
    if got != expected_sha:
        raise InputError(f"answer file sha256 {got} differs from the checked {expected_sha} (changed since the check)")
    rows = [json.loads(l) for l in data.decode("utf-8").splitlines() if l.strip()]
    ids = [str(r["id"]) for r in rows]
    if len(set(ids)) != len(ids):
        raise InputError("an answer file has duplicate ids")
    wanted = {str(it["id"]) for it in items}
    extra = sum(1 for i in ids if i not in wanted)
    conv, missing = MB.convert_rows(items, {str(r["id"]): r for r in rows}, prompts, got)
    scored = []
    for it, c in zip(items, conv):
        base = {"id": it["id"], "kind": it.get("kind"), "truncated": bool(c.get("truncated")),
                "missing": bool(c.get("missing")), "empty": bool(c.get("empty")) and not c.get("missing"),
                "errored": bool(c.get("error"))}
        if base["missing"] or base["empty"] or base["errored"]:
            base.update(all_pass=False, format_ok=False, checks_passed=0, checks_total=len(it["checks"]), nonexistent=None)
        else:
            s = score_fn(it, c["text"])
            user = MB.user_of(prompts[str(it["id"])])
            base.update(all_pass=bool(s["all_pass"]), format_ok=bool(s["format_ok"]), checks_passed=s["checks_passed"],
                        checks_total=s["checks_total"], nonexistent=int(id_fn(c["text"], c["material"], user)))
        scored.append(base)
    by_id = {i["id"]: i for i in items}
    n = len(scored)
    k = sum(r["all_pass"] for r in scored)
    lo, hi = wilson(k, n)
    chk = [r for r in scored if r["nonexistent"] is not None]
    counts = {"n": n, "all_pass": k, "all_pass_rate": round(k / n, 4), "wilson95": [lo, hi],
              "by_kind": {g: {x: v[x] for x in ("n", "all_pass", "all_pass_rate", "wilson95")}
                          for g, v in group_stats(scored, by_id, "kind").items()},
              "format_failures": sum(not r["format_ok"] for r in scored),
              "answers_with_nonexistent_id": sum(r["nonexistent"] > 0 for r in chk),
              "nonexistent_ids_total": sum(r["nonexistent"] for r in chk),
              "id_checked": len(chk),
              "truncated": sum(r["truncated"] for r in scored), "empty": sum(r["empty"] for r in scored),
              "errored": sum(r["errored"] for r in scored), "missing": sum(r["missing"] for r in scored),
              "answer_rows_not_in_items": extra}
    return scored, counts


# ---------------------------------------------------------------- the tests
def paired(build_rows, base_rows, n=N_ITEMS):
    """d = all_pass(build) - all_pass(base) per item (1 is the good score), paired percentile bootstrap of the mean:
    m8_blind.bootstrap_p5 (10,000 resamples, seed 0, P-04). Its `paired_test` takes control - treatment with 1 as the BAD
    score; with control = base and treatment = build and score = 1 - all_pass it gives this same d (tests/test_m8_p24.py)."""
    b = {r["id"]: int(r["all_pass"]) for r in build_rows}
    a = {r["id"]: int(r["all_pass"]) for r in base_rows}
    if len(a) != n or len(b) != n or set(a) != set(b):
        raise InputError(f"a paired comparison has {len(b)} and {len(a)} items with differing ids, not {n} identical")
    ids = sorted(a)
    d = [b[i] - a[i] for i in ids]
    p5, p95 = MB.bootstrap_p5(d)
    return {"pairs": len(d), "mean": round(statistics.mean(d), 4), "p5": round(p5, 4), "p95": round(p95, 4),
            "p5_exact": p5, "resamples": MB.RESAMPLES, "seed": MB.BOOT_SEED,
            "better": b_count(d, 1), "worse": b_count(d, -1)}


def b_count(d, v):
    return sum(1 for x in d if x == v)


def tests(scored):
    t = {"p24": {}, "p26": {}}
    for b in P24_BAR + P24_NO_BAR:
        r = paired(scored[b], scored["bf16"])
        if b in P24_BAR:
            r["bar"] = f"p5 > {BOUND}"
            r["pass"] = bool(r.pop("p5_exact") > BOUND)
        else:
            r["bar"] = "no bar"
            r.pop("p5_exact")
        t["p24"][b] = r
    r = paired(scored["qat2"], scored["ptq2"])
    r["bar"] = "better when p5 > 0"
    r["result"] = "better" if r.pop("p5_exact") > 0 else "no measured difference"
    t["p26"]["qat2_minus_ptq2"] = r
    for name, (a, b) in {"dwq4_minus_ptq4": ("dwq4", "ptq4"), "dwq2_minus_ptq2": ("dwq2", "ptq2")}.items():
        r = paired(scored[a], scored[b])
        r.pop("p5_exact")
        r["bar"] = "no bar"
        t["p26"][name] = r
    return t


# ---------------------------------------------------------------- run
def run(root, out_dir, score_fn, id_fn, catalogue_hash, scorer_version, pins=None, require_m0=True):
    import eval2_score as ES
    root = Path(root)
    pins = pins or PINS
    inp = load_inputs(root, pins, require_m0)
    if catalogue_hash != pins["catalogue"]:
        raise InputError(f"catalogue hash {catalogue_hash} differs from the pinned {pins['catalogue']}")
    out = Path(out_dir)
    rows_out, summ_out = out / "p24_rows.jsonl", out / "p24_summary.json"
    for p in (rows_out, summ_out):
        if p.exists():
            raise InputError(f"{p.name} exists in the score directory; not overwriting (a rerun is disclosed, rulings point 9)")
    items = rd(inp["items"])
    if len(items) != N_ITEMS:
        raise InputError(f"{len(items)} items, not {N_ITEMS}")
    prompts = MB.load_prompts(inp["rows"])
    scored, counts = {}, {}
    for b in BUILDS:
        scored[b], counts[b] = score_build(items, inp["builds"][b]["path"], inp["builds"][b]["sha256"], prompts, score_fn, id_fn, ES.wilson, ES.group_stats)
        counts[b]["records_truncated"] = inp["builds"][b]["facts"].get("truncated")
    summ = {"scorer": scorer_version, "catalogue_hash": catalogue_hash, "n_items": len(items), "input_sha256": inp["shas"],
            "script_sha256": sha256_file(Path(__file__)), "builds": counts, **tests(scored)}
    out.mkdir(parents=True, exist_ok=True)
    rows_out.write_text("".join(json.dumps({"build": b, **r}, sort_keys=True) + "\n" for b in BUILDS for r in scored[b]),
                        encoding="utf-8")
    summ_out.write_text(json.dumps(summ, indent=1, sort_keys=True) + "\n", encoding="utf-8")
    return summ


def print_summary(s, w=print):
    w(f"P-24 / P-26 score: {s['n_items']} items, scorer {s['scorer']}, catalogue hash {s['catalogue_hash']}")
    w("build  all-pass/n  wilson95        fmt_fail  nonexist(ans/total)  truncated empty errored missing")
    for b in BUILDS:
        c = s["builds"][b]
        w(f"{b:5s}  {c['all_pass']:3d}/{c['n']:<3d}    {c['wilson95'][0]:.3f}-{c['wilson95'][1]:.3f}   {c['format_failures']:4d}      "
          f"{c['answers_with_nonexistent_id']:3d}/{c['nonexistent_ids_total']:<4d}            {c['truncated']:4d} {c['empty']:5d} "
          f"{c['errored']:7d} {c['missing']:7d}")
    w("per kind (all-pass k/n):")
    for b in BUILDS:
        w(f"  {b}: " + ", ".join(f"{g} {v['all_pass']}/{v['n']}" for g, v in s["builds"][b]["by_kind"].items()))
    w("P-24, d = build - bf16, paired bootstrap of the mean (10000, seed 0):")
    for b, r in s["p24"].items():
        verdict = ("PASS" if r["pass"] else "FAIL") if "pass" in r else "no bar"
        w(f"  {b}: mean {r['mean']:+.4f}, p5 {r['p5']:+.4f}, p95 {r['p95']:+.4f} ({r['pairs']} pairs; {r['better']} better, {r['worse']} worse): {verdict}")
    w("P-26, paired bootstrap of the mean:")
    for k, r in s["p26"].items():
        verdict = r.get("result", "no bar")
        w(f"  {k}: mean {r['mean']:+.4f}, p5 {r['p5']:+.4f}, p95 {r['p95']:+.4f} ({r['pairs']} pairs): {verdict}")


def check_catalogues(pins=None):
    """The catalogue set: every file loads and the set hash is the pinned one (FREEZE.md line 668). -> the hash."""
    from kafka_sre_rag.catalogue import Catalogues, catalogue_hash
    cats = Catalogues.load(None)
    absent = [n for n in cats.data if cats.data[n] is None]
    if absent:
        raise InputError(f"{len(absent)} catalogue file(s) did not load")
    h = catalogue_hash(None)
    if h != (pins or PINS)["catalogue"]:
        raise InputError(f"catalogue hash {h} differs from the pinned {(pins or PINS)['catalogue']}")
    return h


def check_inputs(root, w=print, pins=None, catalogues=True):
    inp = load_inputs(root, pins)
    if catalogues:
        w(f"catalogue hash ok {check_catalogues(pins)}")
    for rel, sha in sorted(inp["shas"].items()):
        w(f"sha256 ok {sha} {rel}")
    for b in BUILDS:
        bi = inp["builds"][b]
        n = sum(1 for l in Path(bi["path"]).read_text(encoding="utf-8").splitlines() if l.strip())
        w(f"build {b}: rows {n}, truncated (record) {bi['facts'].get('truncated')}, empty (record) {bi['facts'].get('empty')}")
    return 0


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--check-inputs", action="store_true", help="only verify the shas, print rows and truncated per build")
    ap.add_argument("--root", default=str(ROOT), help="repository root (default: this repository; tests use a temp dir)")
    a = ap.parse_args(argv)
    root = Path(a.root)
    try:
        if a.check_inputs:
            return check_inputs(root)
        load_inputs(root)                       # every sha first, before any catalogue or index is loaded
        score_fn, id_fn, chash, ES = real_scorers()
        summ = run(root, root / SCORE_DIR, score_fn, id_fn, chash, ES.VERSION)
    except InputError as e:
        print(f"refused, no score: {e}", file=sys.stderr)
        return 2
    print_summary(summ)
    return 0


if __name__ == "__main__":
    sys.exit(main())
