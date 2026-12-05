#!/usr/bin/env python3
"""M8 keep-out check: find candidate training questions that overlap an OPEN evaluation set.

CPU only, no model, no network. The sealed sets are out of scope and are never opened: the checker
exits with an error when any input or output path is under eval/hidden, eval/m6/h6,
work/m7/release_test/h6 or runs/m4, or ends in .enc (the Owner's ruling Q6).

Checks per candidate, against every set named in scripts/m8_eval_sets.json:
  exact      equal after normalisation (build_dataset.norm)
  span8      shares 8 consecutive normalised words (gen_questions.word_spans, SPAN_WORDS = 8)
  bm25       normalised BM25 >= 0.6 (the bank filter's formula and constants: gen_questions.LEAK_SIM,
             retrieve.K1/B/tokens; the IDF comes from the chunk file, as in gen_questions)
  near_dup   Jaccard >= 0.5 or containment >= 0.8 (eval2_items_a1.near_duplicate)
  family     scenario candidates: the same `family` as an eval item
  kind       scenario candidates: the same `kind`, only against sets marked kind_specific (the four
             generic question kinds of B/D/T would match everything)
  objects    scenario candidates: at least --min-names shared object names (dotted keys, dashed or
             underscored names, CamelCase resources)
  seed_covering  (P-30) the candidate's bank seed chunk (`seed_chunk_id` of the row, else of the --bank record with
             the same id) is a covering chunk (`chunks` or `chunk_sets` of a must point) of an item of a rubrics file
             given with --covering, or named by the `rubrics` field of a set in the sets file
Runbook texts ("text" sets) get exact and span8 only: they are documents, so BM25 and Jaccard do not
compare. Sets without text (B4) are checked on family only, as the plan says.

Usage:
  .venv/bin/python scripts/m8_overlap.py CANDIDATES.jsonl [--scenarios FILE] [--hits OUT.jsonl]
        [--drop OUT.jsonl] [--examples 5] [--chunks work/v3/chunks.jsonl] [--sets scripts/m8_eval_sets.json]
        [--covering RUBRICS.jsonl ...] [--bank work/v3/questions.jsonl]
  .venv/bin/python scripts/m8_overlap.py --check-sets      # recount items against m8_eval_sets.json
  .venv/bin/python scripts/m8_overlap.py --register NAME --path 'eval/m8/dev/items.jsonl' [--text-fields question]
        [--id-field id] [--family-field family] [--kind-field kind] [--kind-specific] [--rubrics PATH] [--note TEXT]
        [--sets scripts/m8_eval_sets.json]        # H-15: adds an open set with its counted n_items; refuses a name in use
Output files are never overwritten.
"""
import argparse
import glob
import json
import math
import os
import re
import sys
from collections import Counter, defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(Path(__file__).resolve().parent))
sys.path.insert(0, str(ROOT))

SEALED = ("eval/hidden", "eval/m6/h6", "work/m7/release_test/h6", "runs/m4")
SETS_FILE = ROOT / "scripts" / "m8_eval_sets.json"
BM25_T = 0.6          # = gen_questions.LEAK_SIM (asserted below once imported)
MIN_NAMES = 2


class Sealed(SystemExit):
    pass


def refuse_sealed(path):
    """Exit with an error if `path` is a sealed location or an .enc file. Looks at the name only."""
    p = Path(path)
    full = p if p.is_absolute() else Path.cwd() / p
    full = Path(str(full.resolve()))
    if full.name.endswith(".enc") or ".enc" in {s for s in full.suffixes}:
        raise Sealed(f"m8_overlap: refusing {path!r}: .enc files are sealed")
    for s in SEALED:
        sp = (ROOT / s).resolve()
        if full == sp or sp in full.parents:
            raise Sealed(f"m8_overlap: refusing {path!r}: under the sealed folder {s}")
    return full


def load_sets(sets_path):
    refuse_sealed(sets_path)
    spec = json.loads(Path(sets_path).read_text())
    for s in spec["sets"]:
        refuse_sealed(ROOT / s["path"])
    return spec


def expand(path):
    files = sorted(glob.glob(str(ROOT / path)))
    for f in files:
        refuse_sealed(f)
    return files


def read_set(s):
    """-> items [{id, texts [str], family, kind}] for one set entry of the sets file."""
    items = []
    for f in expand(s["path"]):
        stem = Path(f).stem
        if s["kind"] == "text":
            items.append({"id": str(Path(f).relative_to(ROOT)), "texts": [Path(f).read_text(errors="replace")],
                          "family": None, "kind": None})
            continue
        for ln, line in enumerate(Path(f).read_text().splitlines(), 1):
            if not line.strip():
                continue
            r = json.loads(line)
            texts = [r[k] for k in s.get("text_fields", []) if isinstance(r.get(k), str)]
            items.append({"id": str(r.get(s.get("id_field") or "id") or f"{stem}:{ln}"), "texts": texts,
                          "family": r.get(s.get("family_field")) if s.get("family_field") else None,
                          "kind": r.get(s.get("kind_field")) if s.get("kind_field") else None})
    return items


NAME_RE = re.compile(r"[A-Za-z][A-Za-z0-9]*(?:[._-][A-Za-z0-9]+)+|[A-Z][a-z0-9]+(?:[A-Z][A-Za-z0-9]*)+")


def names(text):
    return {m.lower() for m in NAME_RE.findall(text or "") if len(m) > 3}


def candidate_text(r):
    if isinstance(r.get("question"), str):
        return r["question"]
    users = [m.get("content") for m in r.get("messages") or [] if isinstance(m, dict) and m.get("role") == "user"]
    users = [u for u in users if isinstance(u, str)]
    return users[-1] if users else ""


def load_candidates(path, scen_path=None):
    refuse_sealed(path)
    rows = [json.loads(l) for l in Path(path).read_text().splitlines() if l.strip()]
    cands = []
    for i, r in enumerate(rows):
        if not (r.get("id") or r.get("candidate_id")):     # B124a F13: no positional ids
            raise SystemExit(f"m8_overlap: line {i + 1} of {path} has no `id` (or `candidate_id`). Row files from m8_build_rows "
                             f"carry none (their ids are in <stem>.ids.jsonl); give the question file {{id, question}} instead")
        cands.append({"id": str(r.get("id") or r.get("candidate_id")), "row": r,
                      "text": candidate_text(r), "family": None, "kind": None, "objects": set()})
    if scen_path:
        refuse_sealed(scen_path)
        sc = {}
        for l in Path(scen_path).read_text().splitlines():
            if l.strip():
                r = json.loads(l)
                sc[str(r.get("id"))] = r
        for c in cands:
            r = sc.get(c["id"]) or {}
            if not r and ("family" in c["row"] or "kind" in c["row"]):
                r = c["row"]
            c["family"], c["kind"] = r.get("family"), r.get("kind")
            c["objects"] = set(r.get("objects") or []) | names(c["text"])
    return cands


class Checker:
    def __init__(self, spec, chunks_path, min_names=MIN_NAMES):
        import gen_questions as gq
        import eval2_items_a1 as a1
        from retrieve import index
        assert gq.LEAK_SIM == BM25_T and gq.SPAN_WORDS == 8
        self.gq, self.a1, self.min_names = gq, a1, min_names
        self.norm = gq.norm
        chunks, _docs, idf, *_rest = index(str(chunks_path))
        self.idf = idf
        self.idf_unseen = math.log(1 + (len(chunks) + 0.5) / 0.5)
        self.sets = []
        for s in spec["sets"]:
            self.sets.append(self.prepare(s))

    def prepare(self, s):
        return self.prepare_items(s, read_set(s))

    def prepare_items(self, s, items):
        """The same preparation for items that are already in memory (the sealed totals-only script decrypts in memory)."""
        gq = self.gq
        texts = [(it["id"], t) for it in items for t in it["texts"]]
        P = {"spec": s, "n": len(items), "exact": {}, "spans": {}, "corpus": [], "inv": defaultdict(list),
             "own": {}, "fam": defaultdict(list), "kind": defaultdict(list), "names": []}
        for it in items:
            if it["family"]:
                P["fam"][self.norm(str(it["family"]))].append(it["id"])
            if it["kind"] and s.get("kind_specific"):
                P["kind"][self.norm(str(it["kind"]))].append(it["id"])
        for iid, t in texts:
            P["exact"].setdefault(self.norm(t), iid)
            for g in gq.word_spans(t):
                P["spans"].setdefault(g, iid)
            if s["kind"] == "text":
                continue
            P["corpus"].append((iid, self.a1.tokens(t)))
            P["names"].append((iid, names(t)))
        if s["kind"] != "text" and texts:
            avg = sum(len(gq.tokens(t)) for _, t in texts) / len(texts)
            for k, (iid, t) in enumerate(texts):
                tf = Counter(gq.tokens(t))
                n = sum(tf.values())
                w = {x: self.idf.get(x, self.idf_unseen) * c * (gq.K1 + 1) / (c + gq.K1 * (1 - gq.B + gq.B * n / avg))
                     for x, c in tf.items()}
                if w:
                    P["own"][k] = (iid, sum(w.values()))
                    for x, v in w.items():
                        P["inv"][x].append((k, v))
        return P

    def bm25(self, P, text):
        acc = defaultdict(float)
        for x in set(self.gq.tokens(text)):
            for k, v in P["inv"].get(x, ()):
                acc[k] += v
        best = (0.0, None)
        for k, v in acc.items():
            iid, own = P["own"][k]
            if own and v / own > best[0]:
                best = (v / own, iid)
        return best

    def check(self, c):
        hits = []
        for P in self.sets:
            s = P["spec"]
            name, hit = s["name"], lambda chk, eid, score: hits.append(
                {"candidate_id": c["id"], "set": name, "eval_id": eid, "check": chk, "score": round(float(score), 3)})
            text = c["text"]
            if text and (s.get("text_fields") or s["kind"] == "text"):
                nt = self.norm(text)
                if nt in P["exact"] and nt:
                    hit("exact", P["exact"][nt], 1.0)
                sp = next((P["spans"][g] for g in self.gq.word_spans(text) if g in P["spans"]), None)
                if sp:
                    hit("span8", sp, 1.0)
                if s["kind"] != "text":
                    sim, eid = self.bm25(P, text)
                    if sim >= BM25_T:
                        hit("bm25", eid, sim)
                    ok, info = self.a1.near_duplicate(text, P["corpus"])
                    if ok:
                        hit("near_dup", info["nearest"], max(info["max_jaccard"], info["max_containment"]))
            if c["family"] is not None and self.norm(str(c["family"])) in P["fam"]:
                hit("family", P["fam"][self.norm(str(c["family"]))][0], 1.0)
            if c["kind"] is not None and self.norm(str(c["kind"])) in P["kind"]:
                hit("kind", P["kind"][self.norm(str(c["kind"]))][0], 1.0)
            if c["objects"] and P["names"]:
                best = max(((len(c["objects"] & ns), iid) for iid, ns in P["names"]), default=(0, None))
                if best[0] >= self.min_names:
                    hit("objects", best[1], best[0])
        return hits


def covering_map(rows):
    """{chunk id: [item id]} from rubric rows: every id in `chunks` or `chunk_sets` of a `must` point (P-30)."""
    out = defaultdict(list)
    for r in rows:
        for pt in r.get("must") or []:
            if not isinstance(pt, dict):
                continue
            ids = list(pt.get("chunks") or [])
            for st in pt.get("chunk_sets") or []:
                ids += list(st or [])
            for cid in ids:
                if str(r.get("id")) not in out[str(cid)]:
                    out[str(cid)].append(str(r.get("id")))
    return dict(out)


def load_covering(path):
    refuse_sealed(path)
    return covering_map([json.loads(l) for l in Path(path).read_text().splitlines() if l.strip()])


def seed_of(c, bank_seeds=None):
    return c["row"].get("seed_chunk_id") or (bank_seeds or {}).get(c["id"])


def without_seed(cands, bank_seeds=None):
    """The candidates whose seed chunk cannot be found (not in the row, not in the bank): the seed check skips them."""
    return [c for c in cands if not seed_of(c, bank_seeds)]


def seed_hits(cands, covering, bank_seeds=None):
    """covering: {set name: {chunk id: [item id]}}. One hit per candidate and set whose seed chunk is a covering chunk."""
    hits = []
    for c in cands:
        seed = seed_of(c, bank_seeds)
        if not seed:
            continue
        for name, cmap in covering.items():
            if str(seed) in cmap:
                hits.append({"candidate_id": c["id"], "set": name, "eval_id": cmap[str(seed)][0],
                             "check": "seed_covering", "score": 1.0})
    return hits


def needs_rubrics(path):
    """True for a set under eval/m8/ (a path relative to the repository, or an absolute one inside it)."""
    p = Path(path)
    if p.is_absolute():
        try:
            p = p.relative_to(ROOT)
        except ValueError:
            return False
    return os.path.normpath(str(p)).replace(os.sep, "/").startswith("eval/m8/")


def register_set(sets_path, name, path, *, text_fields=("question",), id_field="id", family_field=None,
                 kind_field=None, kind_specific=False, rubrics=None, note="", kind="jsonl"):
    """H-15: add an open evaluation set to the sets file, with its counted n_items. Refuses a name already in use, a sealed
    path, and a path that matches no file or no item. Writes the sets file (the one named) and nothing else."""
    sp = refuse_sealed(sets_path)
    refuse_sealed(ROOT / path.replace("*", "x"))
    if needs_rubrics(path) and not rubrics:     # B124a F12
        raise SystemExit(f"m8_overlap: a set under eval/m8/ ({path}) is registered with --rubrics, or its seed check "
                         f"(P-30) would silently not run; nothing registered")
    if rubrics:
        refuse_sealed(ROOT / rubrics)
    spec = json.loads(sp.read_text())
    if any(s["name"] == name for s in spec["sets"]):
        raise SystemExit(f"m8_overlap: a set named {name!r} is already in {sets_path}")
    entry = {"name": name, "path": path, "kind": kind}
    if kind == "jsonl":
        entry["text_fields"] = list(text_fields)
        entry["id_field"] = id_field
        if family_field:
            entry["family_field"] = family_field
        if kind_field:
            entry["kind_field"] = kind_field
        if kind_specific:
            entry["kind_specific"] = True
    if rubrics:
        entry["rubrics"] = rubrics
        if not Path(ROOT / rubrics).is_file():
            raise SystemExit(f"m8_overlap: rubrics file {rubrics} not found")
    entry["note"] = note
    n = len(read_set(entry))
    if not n:
        raise SystemExit(f"m8_overlap: {path} matches no item; nothing registered")
    entry["n_items"] = n
    spec["sets"].append(entry)
    sp.write_text(json.dumps(spec, indent=1, ensure_ascii=False) + "\n")
    return entry


def run(cands, checker):
    hits = []
    for c in cands:
        hits += checker.check(c)
    return hits


def summarise(hits, checker, n_cands):
    per_set = defaultdict(Counter)
    cand_sets = defaultdict(set)
    for h in hits:
        per_set[h["set"]][h["check"]] += 1
        cand_sets[h["set"]].add(h["candidate_id"])
    return per_set, cand_sets


def check_sets(spec):
    bad = 0
    for s in spec["sets"]:
        n = len(read_set(s))
        flag = "ok" if n == s["n_items"] else f"MISMATCH (file says {s['n_items']})"
        bad += n != s["n_items"]
        print(f"{s['name']:34s} {n:5d}  {flag}")
    for nf in spec.get("not_found", []):
        print(f"NOT FOUND: {nf['name']}: {nf['note']}")
    return 1 if bad else 0


def write_new(path, lines):
    refuse_sealed(path)
    if Path(path).exists():
        raise SystemExit(f"m8_overlap: {path} exists; outputs are never overwritten")
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    Path(path).write_text("".join(lines))


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("candidates", nargs="?")
    ap.add_argument("--scenarios")
    ap.add_argument("--sets", default=str(SETS_FILE))
    ap.add_argument("--chunks", default=str(ROOT / "work/v3/chunks.jsonl"))
    ap.add_argument("--hits")
    ap.add_argument("--drop")
    ap.add_argument("--examples", type=int, default=0)
    ap.add_argument("--min-names", type=int, default=MIN_NAMES)
    ap.add_argument("--check-sets", action="store_true")
    ap.add_argument("--covering", action="append", default=[],
                    help="rubrics JSONL of an open set: its covering chunks are checked against the seed chunks (P-30)")
    ap.add_argument("--bank", default=str(ROOT / "work/v3/questions.jsonl"),
                    help="bank JSONL {id, seed_chunk_id}: the seed of a candidate whose row carries none")
    ap.add_argument("--register", metavar="NAME", help="H-15: add an open set to the sets file (needs --path)")
    ap.add_argument("--path")
    ap.add_argument("--text-fields", nargs="+", default=["question"])
    ap.add_argument("--id-field", default="id")
    ap.add_argument("--family-field")
    ap.add_argument("--kind-field")
    ap.add_argument("--kind-specific", action="store_true")
    ap.add_argument("--rubrics")
    ap.add_argument("--note", default="")
    a = ap.parse_args(argv)
    if a.register:
        if not a.path:
            ap.error("--register needs --path")
        e = register_set(a.sets, a.register, a.path, text_fields=a.text_fields, id_field=a.id_field,
                         family_field=a.family_field, kind_field=a.kind_field, kind_specific=a.kind_specific,
                         rubrics=a.rubrics, note=a.note)
        print(f"registered {e['name']}: {e['n_items']} items in {a.sets}")
        return 0
    spec = load_sets(a.sets)
    if a.check_sets:
        return check_sets(spec)
    if not a.candidates:
        ap.error("a candidates file is required")
    for p in (a.candidates, a.scenarios, a.hits, a.drop):
        if p:
            refuse_sealed(p)
    for p in (a.hits, a.drop):
        if p and Path(p).exists():
            raise SystemExit(f"m8_overlap: {p} exists; outputs are never overwritten")
    cands = load_candidates(a.candidates, a.scenarios)
    ck = Checker(spec, a.chunks, a.min_names)
    hits = run(cands, ck)
    cover, n_items = {}, {P["spec"]["name"]: P["n"] for P in ck.sets}
    for s in spec["sets"]:
        if s.get("rubrics"):
            cover[s["name"]] = load_covering(ROOT / s["rubrics"])
    for i, f in enumerate(a.covering):
        cover[f"covering:{Path(f).parent.name or i}"] = load_covering(f)
    if cover:
        bank_seeds = {}
        if any(not c["row"].get("seed_chunk_id") for c in cands) and Path(a.bank).is_file():
            refuse_sealed(a.bank)
            for l in Path(a.bank).read_text().splitlines():
                if l.strip():
                    r = json.loads(l)
                    if r.get("seed_chunk_id"):
                        bank_seeds[str(r.get("id"))] = r["seed_chunk_id"]
        hits += seed_hits(cands, cover, bank_seeds)
        print(f"seed_covering: run against {len(cover)} sets; {len(without_seed(cands, bank_seeds))} candidates without a seed "
              f"(not checked)")
        n_items.update({k: len({i for v in m.values() for i in v}) for k, m in cover.items()})
    if not cover:
        print("seed_covering: not run (no rubrics)")
    per_set, cand_sets = summarise(hits, ck, len(cands))
    print(f"candidates: {len(cands)}; hits: {len(hits)}; candidates with a hit: {len({h['candidate_id'] for h in hits})}")
    for n in n_items:
        print(f"  {n:34s} items {n_items[n]:4d}  candidates hit {len(cand_sets[n]):4d}  " +
              (", ".join(f"{k} {v}" for k, v in sorted(per_set[n].items())) or "-"))
    if a.examples:
        byid = {c["id"]: c for c in cands}
        for n in n_items:
            ex = [h for h in hits if h["set"] == n][:a.examples]
            for h in ex:
                print(f"  [{n}] {h['candidate_id']} ~ {h['eval_id']} {h['check']} {h['score']}: "
                      f"{byid[h['candidate_id']]['text'][:110]!r}")
    if a.hits:
        write_new(a.hits, [json.dumps(h) + "\n" for h in hits])
    if a.drop:
        bad = {h["candidate_id"] for h in hits}
        keep = [json.dumps(c["row"], ensure_ascii=False) + "\n" for c in cands if c["id"] not in bad]
        write_new(a.drop, keep)
        print(f"--drop: wrote {len(keep)} of {len(cands)} candidates to {a.drop}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
