#!/usr/bin/env python3
"""Count and apply the strict covering-set check of M8 (B131, PLAN 3.1 step 4). CPU only, no model, no server.

Inputs (read only):
  work/m8/checks/setcheck/in_B*.jsonl, out_B*.jsonl, in_control.jsonl, out_control.jsonl, MANIFEST.json
  work/m8/checks/second_review/<part>/rubrics_<part>_rev.jsonl   (parts dev40, J1..J5)
  work/v3/chunks_s1.jsonl

The rule (eval/m7/d7/CHUNK_CHECK.json): a set is recorded only if every strict reading of it says ok (the control
sets have two readings: the batch reader's and the control reader's); a found set counts only if the reader who
found it rated it ok; a point is served when one recorded set is whole; a point with no recorded set becomes
no_covering_set and leaves the denominator; bar: at least 95 % of the indexed points have a recorded set.

Output (new files only, under --out, default work/m8/assembly):
  rubrics_<part>.jsonl, CHUNK_CHECK_dev.json, CHUNK_CHECK_judged.json, SETCHECK_COUNTS.json
Items named in --repair keep their rows exactly as in the revised file plus "repair_pending": true; they were not
read by the set check and are not in the counts.
"""
import argparse
import hashlib
import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
PARTS = ["dev40", "J1", "J2", "J3", "J4", "J5"]
RUBRIC_PATTERN = "{part}/rubrics_{part}_rev.jsonl"
REPAIR = ["m8j-008", "m8j-199", "m8j-209", "m8j-229"]
EXPECTED_FIRST = {"sets": 1069, "ok": 985, "partial": 82, "wrong": 2}
EXPECTED_NO_SET = ["m8j-156/m2", "m8j-191/m1", "m8j-191/m2", "m8j-224/m3", "m8d-13/m1", "m8j-126/m1"]
RULE = ("a set is recorded only if every strict reading of it says ok (the 40 control sets have two readings, the "
        "batch reader's and the control reader's); a found set counts only if the reader who found it rated it ok "
        "and it has one or two chunks; a point is served when one recorded set is whole; a point with no recorded "
        "set becomes no_covering_set and leaves the denominator; bar: at least 95 % of the indexed points have a "
        "recorded set after one repair (rule of eval/m7/d7/CHUNK_CHECK.json)")
WS = re.compile(r"\s+")


def norm(s):
    return WS.sub(" ", s or "").strip()


def read_jsonl(p):
    return [json.loads(l) for l in Path(p).read_text(encoding="utf-8").splitlines() if l.strip()]


def write_jsonl(p, rows):
    Path(p).write_text("".join(json.dumps(r, ensure_ascii=False) + "\n" for r in rows), encoding="utf-8")


def sha(p):
    return hashlib.sha256(Path(p).read_bytes()).hexdigest()


def skey(item, point, chunks):
    return (item, point, frozenset(chunks))


# ---------------------------------------------------------------- readings
def load_readings(setcheck, in_name, out_name, label, exclude=(), dropped=None):
    """-> list of readings {key, set, rating, missing, found:[(set, rating)], reader}. Checks in/out alignment.
    Lines of items in exclude are dropped (after the alignment check); dropped[in_name] = [input lines, output lines]."""
    ins, outs = read_jsonl(Path(setcheck) / in_name), read_jsonl(Path(setcheck) / out_name)
    if len(ins) != len(outs):
        raise ValueError("%s: %d input lines, %d output lines" % (out_name, len(ins), len(outs)))
    res = []
    for k, (i, o) in enumerate(zip(ins, outs), 1):
        if (i["id"], i["point"], i["set"]) != (o["item"], o["point"], o["set"]):
            raise ValueError("%s line %d does not match its input line" % (out_name, k))
        if i["id"] in exclude:
            if dropped is not None:
                dropped.setdefault(in_name, [0, 0])
                dropped[in_name][0] += 1
                dropped[in_name][1] += 1
            continue
        if o["rating"] not in ("ok", "partial", "wrong"):
            raise ValueError("%s line %d: rating %r" % (out_name, k, o["rating"]))
        if len(o.get("found") or []) != len(o.get("found_rating") or []):
            raise ValueError("%s line %d: found and found_rating differ in length" % (out_name, k))
        res.append({"key": skey(o["item"], o["point"], o["set"]), "set": list(o["set"]), "rating": o["rating"],
                    "missing": o.get("missing", ""), "reader": label,
                    "found": [(list(f), r) for f, r in zip(o.get("found") or [], o.get("found_rating") or [])]})
    return res


# ---------------------------------------------------------------- quotes for found sets
def sentences(text):
    out = []
    for block in re.split(r"\n+", text):
        for s in re.split(r"(?<=[.!?:])\s+", block):
            s = norm(s)
            if s:
                out.append(s)
    return out


def pick_quote(chunk, point_text, limit=200):
    """A verbatim sentence of the chunk (title line + text) that shares most words with the point; at most limit chars."""
    full = norm((chunk.get("title") or "") + "\n" + (chunk.get("text") or ""))
    words = {w for w in re.findall(r"[a-z0-9_.\-]{4,}", point_text.lower())}
    best, best_score = None, -1
    for s in sentences((chunk.get("title") or "") + "\n" + (chunk.get("text") or "")):
        score = len(words & set(re.findall(r"[a-z0-9_.\-]{4,}", s.lower())))
        if score > best_score:
            best, best_score = s, score
    if best is None:
        best = full
    if len(best) > limit:
        best = best[:limit].rsplit(" ", 1)[0]
    assert best in full
    return best


# ---------------------------------------------------------------- decision per point
def decide_point(item, mp, readings_by_key, found_by_point):
    """-> dict: recorded (list of sets, originals first), orig_status, found_used, found_dropped, no_covering."""
    pid = mp["id"]
    recorded, status = [], []
    for s in mp.get("chunk_sets") or []:
        rs = readings_by_key.get(skey(item, pid, s), [])
        ratings = [r["rating"] for r in rs]
        ok = bool(rs) and all(x == "ok" for x in ratings)
        status.append({"set": list(s), "ratings": ratings, "recorded": ok})
        if ok:
            recorded.append(list(s))
    used, dropped = [], []
    for f in found_by_point.get((item, pid), []):
        fs = f["set"]
        key = frozenset(fs)
        if f["rating"] != "ok":
            dropped.append({**f, "why": "found set not rated ok by its reader"})
        elif not 1 <= len(fs) <= 2 or len(set(fs)) != len(fs):
            dropped.append({**f, "why": "%d chunks (sets have one or two)" % len(fs)})
        elif any(key == frozenset(o["set"]) for o in status):
            dropped.append({**f, "why": "same chunks as an original set (rated by its readers)"})
        elif any(key == frozenset(u["set"]) for u in used):
            dropped.append({**f, "why": "duplicate of a found set already used"})
        else:
            used.append(f)
    # redundant supersets: a set containing another recorded set adds nothing to serving
    allsets = [{"set": s, "found": None} for s in recorded] + [dict(u, found=True) for u in used]
    keep = []
    for a in allsets:
        sa = frozenset(a["set"])
        if any(frozenset(b["set"]) < sa for b in allsets):
            if a["found"]:
                dropped.append({**a, "why": "contains another recorded set (redundant superset)"})
                continue
            # an original ok set that contains a found set: keep the original (it was rated ok on its own)
        keep.append(a)
    # an original superset of a found set: drop the found one is wrong; drop the larger original instead
    final = []
    for a in keep:
        sa = frozenset(a["set"])
        if a["found"] is None and any(b["found"] and frozenset(b["set"]) < sa for b in keep):
            dropped.append({"set": a["set"], "why": "original contains a found set (redundant superset)"})
            continue
        final.append(a)
    return {"id": pid, "status": status, "recorded": [a["set"] for a in final if a["found"] is None],
            "found_used": [a for a in final if a["found"]], "found_dropped": dropped, "no_covering": not final}


# ---------------------------------------------------------------- rubric rewrite
MUST_FLAGS = ("not_indexed", "not_indexed_note", "no_covering_set", "no_covering_set_note", "set_evidence_note")


def rewrite_point(item, mp, dec, chunks):
    """Returns a new must dict (the input is not changed) and a list of notes about quotes."""
    m = dict(mp)
    orig_sets = [list(s) for s in mp.get("chunk_sets") or []]
    orig_ev = mp.get("set_evidence") or []
    new_sets, new_ev, quotes = [], [], []
    for s in dec["recorded"]:
        i = next(k for k, o in enumerate(orig_sets) if o == s)
        new_sets.append(list(s))
        new_ev.append(list(orig_ev[i]))
    reuse = {}
    for o, ev in zip(orig_sets, orig_ev):
        for c, q in zip(o, ev):
            reuse.setdefault(c, q)
    for f in dec["found_used"]:
        ev = []
        for c in f["set"]:
            if c in reuse:
                ev.append(reuse[c])
                quotes.append((item, mp["id"], c, "reused from an original set of the point"))
            else:
                ev.append(pick_quote(chunks[c], mp["text"]))
                quotes.append((item, mp["id"], c, "picked by the apply script"))
        new_sets.append(list(f["set"]))
        new_ev.append(ev)
    m["chunk_sets"], m["set_evidence"] = new_sets, new_ev
    union = []
    for s in new_sets:
        for c in s:
            if c not in union:
                union.append(c)
    m["chunks"] = union
    if dec["found_used"]:
        labels = sorted({f["reader"] for f in dec["found_used"]})
        m["set_evidence_note"] = ("found by strict reader " + ", ".join(labels) +
                                  "; quotes of found sets: a quote reused from an original set of the point, or a "
                                  "sentence picked by the apply script, not by the reader")
    if not new_sets:
        m["no_covering_set"] = True
        m.pop("not_indexed", None)
        m.pop("not_indexed_note", None)
        why = "; ".join("%s %s" % ("+".join(x["set"]), "/".join(x["ratings"]) or "unread") for x in dec["status"])
        m["no_covering_set_note"] = "no set passed the strict reading (B130, applied by B131): " + why
    return m, quotes


def rewrite_rubric(row, decs, chunks, repair):
    if row["id"] in repair:
        out = dict(row)
        out["repair_pending"] = True
        return out, []
    out, quotes, union = dict(row), [], []
    musts = []
    for mp in row["must"]:
        d = decs.get(mp["id"])
        if d is None:  # not indexed: not in the check, unchanged
            m = dict(mp)
        else:
            m, q = rewrite_point(row["id"], mp, d, chunks)
            quotes += q
        musts.append(m)
        for c in m.get("chunks") or []:
            if c not in union:
                union.append(c)
    out["must"] = musts
    out["covered_chunks"] = union
    out["weights_status"] = "reviewed"
    return out, quotes


# ---------------------------------------------------------------- main computation
def compute(setcheck, second_review, chunks_path, repair, parts=PARTS, rubric_pattern=RUBRIC_PATTERN, exclude=()):
    """rubric_pattern: path under second_review, with {part}. exclude: item ids whose lines and rows are left out."""
    exclude = set(exclude)
    chunks = {c["id"]: c for c in read_jsonl(chunks_path)}
    man = json.loads((Path(setcheck) / "MANIFEST.json").read_text(encoding="utf-8"))
    batches = sorted(man["batches"])
    rubrics = {p: [r for r in read_jsonl(Path(second_review) / rubric_pattern.format(part=p)) if r["id"] not in exclude]
               for p in parts}
    part_of = {r["id"]: p for p, rows in rubrics.items() for r in rows}
    dropped = {}
    batch_readings = {b: load_readings(setcheck, "in_%s.jsonl" % b, "out_%s.jsonl" % b, "B130-" + b, exclude, dropped)
                      for b in batches}
    control = load_readings(setcheck, "in_control.jsonl", "out_control.jsonl", "B130-control", exclude, dropped)
    by_key, found_by_point = {}, {}
    for b in batches:
        for r in batch_readings[b]:
            by_key.setdefault(r["key"], []).append(r)
    for r in control:
        by_key.setdefault(r["key"], []).append(r)
    for r in [x for b in batches for x in batch_readings[b]] + control:
        item, point, _ = r["key"]
        for fs, fr in r["found"]:
            found_by_point.setdefault((item, point), []).append({"set": fs, "rating": fr, "reader": r["reader"]})
    return {"chunks": chunks, "man": man, "batches": batches, "rubrics": rubrics, "part_of": part_of,
            "batch_readings": batch_readings, "control": control, "by_key": by_key, "found": found_by_point,
            "repair": set(repair), "exclude": sorted(exclude),
            "dropped_lines": {k.replace("in_", "").replace(".jsonl", ""): v[0] for k, v in sorted(dropped.items())}}


def first_count(c):
    """Ratings of the batch readers: per batch and per part."""
    per_batch, per_part = {}, {}
    for b in c["batches"]:
        for r in c["batch_readings"][b]:
            p = c["part_of"][r["key"][0]]
            for tbl, k in ((per_batch, b), (per_part, p)):
                t = tbl.setdefault(k, {"sets": 0, "ok": 0, "partial": 0, "wrong": 0})
                t["sets"] += 1
                t[r["rating"]] += 1
    tot = {"sets": 0, "ok": 0, "partial": 0, "wrong": 0}
    for t in per_batch.values():
        for k in tot:
            tot[k] += t[k]
    return {"per_batch": per_batch, "per_part": per_part, "total": tot}


def control_agreement(c):
    batch_of = {}
    for b in c["batches"]:
        for r in c["batch_readings"][b]:
            batch_of[r["key"]] = r
    n, same, dis, missing = 0, 0, [], []
    for r in c["control"]:
        br = batch_of.get(r["key"])
        if br is None:
            missing.append(r["key"])
            continue
        n += 1
        if br["rating"] == r["rating"]:
            same += 1
        else:
            dis.append({"id": r["key"][0], "point": r["key"][1], "set": r["set"], "part": c["part_of"][r["key"][0]],
                        "batch_reader": br["rating"], "batch_missing": br["missing"],
                        "control_reader": r["rating"], "control_missing": r["missing"]})
    both_ok = sum(1 for r in c["control"] if r["key"] in batch_of and r["rating"] == "ok" == batch_of[r["key"]]["rating"])
    return {"sets": n, "same_rating": same, "agreement": "%d/%d" % (same, n), "rate": round(same / n, 3) if n else None,
            "both_ok": both_ok, "disagreements": dis, "control_sets_not_in_batches": ["%s/%s" % k[:2] for k in missing]}


def decide_all(c):
    decs = {}  # part -> item -> point -> decision
    for p, rows in c["rubrics"].items():
        for row in rows:
            if row["id"] in c["repair"]:
                continue
            for mp in row["must"]:
                if not mp.get("chunk_sets"):
                    continue
                d = decide_point(row["id"], mp, c["by_key"], c["found"])
                decs.setdefault(p, {}).setdefault(row["id"], {})[mp["id"]] = d
    return decs


def build_outputs(c, decs):
    out, quotes = {}, []
    for p, rows in c["rubrics"].items():
        new = []
        for row in rows:
            r, q = rewrite_rubric(row, decs.get(p, {}).get(row["id"], {}), c["chunks"], c["repair"])
            new.append(r)
            quotes += q
        out[p] = new
    return out, quotes


def coverage(c, decs):
    cov = {}
    for p in c["rubrics"]:
        pts = with_set = 0
        for it in decs.get(p, {}).values():
            for d in it.values():
                pts += 1
                with_set += 0 if d["no_covering"] else 1
        cov[p] = {"indexed_points": pts, "points_with_recorded_set": with_set,
                  "rate": round(with_set / pts, 4) if pts else None}
    tp = sum(v["indexed_points"] for v in cov.values())
    tw = sum(v["points_with_recorded_set"] for v in cov.values())
    cov["total"] = {"indexed_points": tp, "points_with_recorded_set": tw, "rate": round(tw / tp, 4) if tp else None,
                    "bar": 0.95, "met": bool(tp) and tw / tp >= 0.95}
    return cov


def point_lists(c, decs):
    nocov, first_fail, unread = [], [], []
    for p, items in decs.items():
        for iid, pts in items.items():
            for pid, d in pts.items():
                if d["no_covering"]:
                    nocov.append("%s/%s" % (iid, pid))
                if not any(s["recorded"] for s in d["status"]):
                    first_fail.append("%s/%s" % (iid, pid))
                unread += ["%s/%s %s" % (iid, pid, "+".join(s["set"])) for s in d["status"] if not s["ratings"]]
    return sorted(nocov), sorted(first_fail), unread


def found_summary(decs):
    used, dropped = [], []
    for p, items in decs.items():
        for iid, pts in items.items():
            for pid, d in pts.items():
                for f in d["found_used"]:
                    used.append({"id": iid, "point": pid, "set": f["set"], "reader": f["reader"], "part": p})
                for f in d["found_dropped"]:
                    dropped.append({"id": iid, "point": pid, "set": f["set"], "reader": f.get("reader"),
                                    "rating": f.get("rating"), "why": f["why"], "part": p})
    return used, dropped


def tally_found(c):
    """All found lines of the readers: how many, how many rated ok."""
    n = ok = 0
    for rs in c["by_key"].values():
        for r in rs:
            for _, fr in r["found"]:
                n += 1
                ok += fr == "ok"
    return {"found_lines": n, "found_rated_ok": ok}


def part_slice(first, parts):
    return {k: first["per_part"][k] for k in parts if k in first["per_part"]}


def run(a):
    c = compute(a.setcheck, a.second_review, a.chunks, a.repair, parts=a.parts, rubric_pattern=a.rubric_pattern,
                exclude=a.exclude)
    decs = decide_all(c)
    first = first_count(c)
    ctrl = control_agreement(c)
    cov = coverage(c, decs)
    nocov, first_fail, unread = point_lists(c, decs)
    used, dropped = found_summary(decs)
    rubs, quotes = build_outputs(c, decs)
    changed_sets = []  # originals not recorded
    for p, items in decs.items():
        for iid, pts in items.items():
            for pid, d in pts.items():
                for s in d["status"]:
                    if not s["recorded"]:
                        changed_sets.append({"id": iid, "point": pid, "set": s["set"], "ratings": s["ratings"], "part": p})
    out = Path(a.out)
    if out.exists() and any(out.iterdir()):
        print("refusing: %s is not empty" % out, file=sys.stderr)
        return 2
    out.mkdir(parents=True, exist_ok=True)
    hashes = {}
    for p in a.parts:
        f = out / a.out_pattern.format(part=p)
        write_jsonl(f, rubs[p])
        hashes[p] = sha(f)
    exp_first_vals = EXPECTED_FIRST if a.expected else None
    exp_no_set = EXPECTED_NO_SET if a.expected else None
    exp_first = {k: first["total"][k] == v for k, v in exp_first_vals.items()} if exp_first_vals else None
    summary = {
        "first_count": first, "expected_first_count": exp_first_vals, "first_count_matches_expected": exp_first,
        "control": ctrl, "found_all_lines": tally_found(c), "found_sets_passing": used, "found_sets_dropped": dropped,
        "coverage": cov, "no_covering_set": nocov, "points_without_a_set_passing_the_first_count": first_fail,
        "expected_points_without_passing_set": exp_no_set,
        "expected_not_in_computed": sorted(set(exp_no_set) - set(nocov)) if exp_no_set else None,
        "computed_not_in_expected": sorted(set(nocov) - set(exp_no_set)) if exp_no_set else None,
        "original_sets_not_recorded": changed_sets, "sets_without_any_reading": unread,
        "quotes_for_found_sets": [{"id": i, "point": p, "chunk": ch, "how": h} for i, p, ch, h in quotes],
        "repair_items_untouched": sorted(c["repair"]), "sha256": hashes}
    if c["exclude"]:
        summary["excluded_items"] = c["exclude"]
        summary["dropped_lines_per_batch"] = c["dropped_lines"]
    (out / "SETCHECK_COUNTS.json").write_text(json.dumps(summary, indent=1, ensure_ascii=False), encoding="utf-8")
    groups = {"dev": ["dev40"], "judged": ["J1", "J2", "J3", "J4", "J5"]}
    groups = {g: [p for p in ps if p in a.parts] for g, ps in groups.items()}
    groups = {g: ps for g, ps in groups.items() if ps}
    names = {g: "CHUNK_CHECK_%s.json" % g for g in groups}
    if a.record_name:  # one record over all parts
        groups, names = {"all": list(a.parts)}, {"all": a.record_name}
    for g, ps in groups.items():
        cc = {
            "date": a.date,
            "rule": RULE,
            "scope": "parts " + ", ".join(ps) + ("; items " + ", ".join(sorted(c["repair"])) + " were not read and are repair items"
                                                  if c["repair"] else "") +
                     ("; items " + ", ".join(c["exclude"]) + " are left out (their lines were dropped before counting)"
                      if c["exclude"] else ""),
            "first_independent_count": {
                "readers": "B130 strict blind readers, 11 batches (the batches mix the parts); counts below are this group's share",
                "per_part": part_slice(first, ps), "all_parts_total": first["total"],
                "all_parts_per_batch": first["per_batch"],
                "points_without_any_passing_set": sorted(x for x in first_fail if c["part_of"][x.split("/")[0]] in ps)},
            "control_sample": {"rater": "one strict blind control reader, 40 sets drawn from the batches (seed %s)" % c["man"]["seed"],
                               "all_parts": {k: ctrl[k] for k in ("sets", "same_rating", "agreement", "rate", "both_ok")},
                               "disagreements": [d for d in ctrl["disagreements"] if d["part"] in ps]},
            "second_pass": {"found_lines_all_parts": summary["found_all_lines"],
                            "found_sets_recorded": [u for u in used if u["part"] in ps],
                            "found_sets_not_recorded": [d for d in dropped if d["part"] in ps],
                            "quotes_note": "the validator requires one verbatim quote per chunk of a set; a quote of a found set is reused from an original set of the point when the chunk is in one, else a sentence picked by the apply script (B131), not by the reader"},
            "rubric_fixes": {"original_sets_not_recorded": [x for x in changed_sets if x["part"] in ps],
                             "points_turned_no_covering_set": [x for x in nocov if c["part_of"][x.split("/")[0]] in ps],
                             "weights_status": "reviewed on every row except the repair items, which keep the revised row and carry repair_pending",
                             "repair_items": [i for i in sorted(c["repair"]) if c["part_of"][i] in ps]},
            "final": {"coverage": {p: cov[p] for p in ps}, "bar": 0.95,
                      "bar_met_for_this_group": (lambda tp, tw: bool(tp) and tw / tp >= 0.95)(
                          sum(cov[p]["indexed_points"] for p in ps), sum(cov[p]["points_with_recorded_set"] for p in ps)),
                      "bar_met_all_parts": cov["total"]["met"], "all_parts_total": cov["total"]},
            "sha256": {a.out_pattern.format(part=p): hashes[p] for p in ps}}
        (out / names[g]).write_text(json.dumps(cc, indent=1, ensure_ascii=False), encoding="utf-8")
    print(json.dumps({"first_total": first["total"], "matches": exp_first, "control": ctrl["agreement"],
                      "coverage": cov, "no_covering_set": nocov, "found_recorded": len(used)}, indent=1))
    return 0


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--setcheck", default=str(ROOT / "work/m8/checks/setcheck"))
    ap.add_argument("--second-review", default=str(ROOT / "work/m8/checks/second_review"))
    ap.add_argument("--chunks", default=str(ROOT / "work/v3/chunks_s1.jsonl"))
    ap.add_argument("--out", default=str(ROOT / "work/m8/assembly"))
    ap.add_argument("--repair", nargs="*", default=REPAIR)
    ap.add_argument("--parts", nargs="*", default=PARTS, help="blocks to read (default dev40 J1..J5)")
    ap.add_argument("--rubric-pattern", default=RUBRIC_PATTERN,
                    help="revised rubric file per part, under --second-review, with {part}")
    ap.add_argument("--out-pattern", default="rubrics_{part}.jsonl", help="output rubric file per part, with {part}")
    ap.add_argument("--exclude", nargs="*", default=[], help="items whose input/output lines and rows are left out")
    ap.add_argument("--no-expected", dest="expected", action="store_false",
                    help="do not compare with the round-0 expected counts")
    ap.add_argument("--record-name", default=None, help="write one record with this name over all parts "
                    "(default: CHUNK_CHECK_dev.json and CHUNK_CHECK_judged.json)")
    ap.add_argument("--date", default="2026-11-30")
    return run(ap.parse_args(argv))


if __name__ == "__main__":
    sys.exit(main())
