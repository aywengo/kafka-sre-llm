#!/usr/bin/env python3
"""G2 disjointness check: G2 drafts against earlier sets and against each other (freeze 2.2).

Rule: each question's normalised token 5-grams against every question of those sets, by Jaccard similarity,
and each must point against those sets' must points. The threshold, 0.30, is fixed (THRESHOLD, not an option).
The halves are also checked against each other: questions against questions, must points against must points.

Usage:
  g2_disjoint.py CONFIG.json     run the check
  g2_disjoint.py --fields FILE   print only the schema of a .jsonl or .enc file (keys, types, row count)

Config (JSON):
  candidates: [{name, items, rubrics}]   halves; files follow sealed_io's "item" and "rubric" schemas,
                                         plain .jsonl or sealed .enc. Question = item.question plus item.evidence
                                         when that is a non-empty string; must points = rubric.must[].text
                                         (the must id is rubric.must[].id).
  references: [{name, items, question_field, rubrics, must_field, must_text_key, skip_missing, evidence_field}]
                                         evidence_field (optional dotted path, default null): when it resolves to a
                                         non-empty string, "\\n" + it is appended to the reference's question text,
                                         as for candidates; a non-string, non-null value is an input error
                                         question_field, must_field and must_text_key may be dotted paths
                                         (input.question) walking nested objects; a missing key or a non-object on
                                         the way is absent. skip_missing (optional, default false): a row whose
                                         question path is absent or null is skipped and counted on that reference's
                                         question count line ("rows without the field: n"); otherwise absent is an
                                         input error. Candidates keep their fixed fields.
                                         rubrics, must_field, must_text_key may be null. A field value may be a
                                         string, a list of strings, or a list of objects (must_text_key names the
                                         text). Rows are matched to rubric rows by id. With rubrics null, must_field
                                         is read from the item rows themselves.

Normalisation: NFKC, then lowercase; tokens are runs of letters and digits, with an internal '.', '-', '_' or
'/' kept inside a token; grams are 5 consecutive tokens; a text with fewer than 5 tokens is one gram of all its
tokens; an empty text (no tokens) has no grams, is never compared and never flagged. A pair is flagged when
Jaccard >= 0.30 (computed in integers, so exactly 0.30 flags). "pairs" counts compared pairs of non-empty texts.

Output (stdout only): a counts line per candidate half, other set and kind (question or must), then one line per
flagged draft: its id, "question" or "must <its own must id>", and the name of the set. No text, reference id or
similarity is printed. Exit 0 nothing flagged, 1 something flagged, 2 input error (the message names only the
file, the line number and the field). Plain text of .enc inputs lives in memory only.
"""
import json
import re
import sys
import unicodedata
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

THRESHOLD_NUM, THRESHOLD_DEN = 3, 10  # 0.30
THRESHOLD = THRESHOLD_NUM / THRESHOLD_DEN
N = 5
_TOKEN = re.compile(r"[^\W_]+(?:[._/\-][^\W_]+)*")


class InputError(Exception):
    def __init__(self, file, line, field):
        self.file, self.line, self.field = file, line, field
        super().__init__()

    def message(self):
        parts = [str(self.file)]
        if self.line is not None:
            parts.append(f"line {self.line}")
        if self.field:
            parts.append(f"field {self.field}")
        return "error: " + ": ".join(parts)


def tokens(text):
    return _TOKEN.findall(unicodedata.normalize("NFKC", text).lower())


def grams(text):
    t = tokens(text)
    if not t:
        return frozenset()
    if len(t) < N:
        return frozenset([tuple(t)])
    return frozenset(tuple(t[i:i + N]) for i in range(len(t) - N + 1))


def similar(a, b):
    """Jaccard >= 0.30 on two gram sets; empty sets never match."""
    if not a or not b:
        return False
    inter = len(a & b)
    union = len(a) + len(b) - inter
    return inter * THRESHOLD_DEN >= THRESHOLD_NUM * union


# ------------------------------------------------------------------ reading

def read_rows(path):
    path = str(path)
    if path.endswith(".enc"):
        import sealed_io
        try:
            return sealed_io.load(path)
        except FileNotFoundError:
            raise InputError(path, None, "file") from None
        except sealed_io.SealedError as e:
            m = re.match(r"line (\d+):", str(e))
            raise InputError(path, int(m.group(1)) if m else None, "id" if "'id'" in str(e) else "row") from None
        except Exception:
            raise InputError(path, None, "decrypt") from None
    try:
        text = Path(path).read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError):
        raise InputError(path, None, "file") from None
    rows = []
    for n, line in enumerate(text.splitlines(), 1):
        if not line.strip():
            continue
        try:
            row = json.loads(line)
        except ValueError:
            raise InputError(path, n, "json") from None
        if not isinstance(row, dict):
            raise InputError(path, n, "row") from None
        rows.append((n, row))
    return rows


def numbered(path):
    """[(line, row)] for either format; for .enc the line is the row's position among rows."""
    rows = read_rows(path)
    if rows and not isinstance(rows[0], tuple):
        rows = list(enumerate(rows, 1))
    return rows


def get_path(row, path):
    """Walk a dotted path through nested objects -> (found, value). A missing key or a non-object on the way is absent."""
    cur = row
    for part in path.split("."):
        if not isinstance(cur, dict) or part not in cur:
            return False, None
        cur = cur[part]
    return True, cur


def texts_of(value, key, path, line, field):
    """A string, a list of strings, or a list of objects (text under key) -> list of strings."""
    if value is None:
        return []
    if isinstance(value, str):
        return [value]
    if not isinstance(value, list):
        raise InputError(path, line, field)
    out = []
    for el in value:
        if isinstance(el, str):
            out.append(el)
        elif isinstance(el, dict) and key and isinstance(get_path(el, key)[1], str):
            out.append(get_path(el, key)[1])
        elif isinstance(el, dict) and key and get_path(el, key)[1] is None:
            continue
        else:
            raise InputError(path, line, field)
    return out


def load_set(spec, candidate, cfg):
    """-> (questions {id: grams}, musts {id: [(must_id, grams)]}, rows skipped for a missing question field)."""
    where = f"{'candidates' if candidate else 'references'}[{spec['_i']}]"
    for k in ("name", "items"):
        if not isinstance(spec.get(k), str) or not spec[k]:
            raise InputError(cfg, None, f"{where}.{k}")
    items_path = spec["items"]
    items = numbered(items_path)
    questions, skipped = [], 0
    skip_missing = False
    if not candidate:
        skip_missing = spec.get("skip_missing", False)
        if not isinstance(skip_missing, bool):
            raise InputError(cfg, None, f"{where}.skip_missing")
    seen_ids = set()
    efield = spec.get("evidence_field")
    if not candidate and efield is not None and (not isinstance(efield, str) or not efield):
        raise InputError(cfg, None, f"{where}.evidence_field")
    for n, row in items:
        rid = row.get("id")
        if not isinstance(rid, str) or not rid:
            raise InputError(items_path, n, "id")
        if candidate:
            if rid in seen_ids:
                raise InputError(items_path, n, "id")
            seen_ids.add(rid)
            q = row.get("question")
            if not isinstance(q, str):
                raise InputError(items_path, n, "question")
            ev = row.get("evidence")
            if ev is not None and not isinstance(ev, str):
                raise InputError(items_path, n, "evidence")
            if ev:
                q = q + "\n" + ev
            texts = [q]
        else:
            field = spec.get("question_field")
            if not isinstance(field, str) or not field:
                raise InputError(cfg, None, f"{where}.question_field")
            found, val = get_path(row, field)
            if not found or val is None:
                if skip_missing:
                    skipped += 1
                    continue
                raise InputError(items_path, n, field)
            texts = texts_of(val, spec.get("must_text_key"), items_path, n, field)
            if efield:
                efound, ev = get_path(row, efield)
                if efound and ev is not None:
                    if not isinstance(ev, str):
                        raise InputError(items_path, n, efield)
                    if ev:
                        texts = [t + "\n" + ev for t in texts]
        questions.append((rid, texts))
    musts = {}
    rpath = spec.get("rubrics")
    if candidate:
        if not isinstance(rpath, str) or not rpath:
            raise InputError(cfg, None, f"{where}.rubrics")
        mfield, mkey = "must", "text"
    else:
        mfield, mkey = spec.get("must_field"), spec.get("must_text_key")
        if rpath is not None and not isinstance(rpath, str):
            raise InputError(cfg, None, f"{where}.rubrics")
        if mfield is not None and not isinstance(mfield, str):
            raise InputError(cfg, None, f"{where}.must_field")
    if mfield is not None:
        if rpath:
            src, srcpath = numbered(rpath), rpath
        else:
            src, srcpath = items, items_path
        ids = {rid for rid, _ in questions}
        seen_rub = set()
        for n, row in src:
            rid = row.get("id")
            if not isinstance(rid, str) or not rid:
                raise InputError(srcpath, n, "id")
            if candidate:
                if rid not in ids or rid in seen_rub:
                    raise InputError(srcpath, n, "id")
                seen_rub.add(rid)
            raw = row.get(mfield) if candidate else get_path(row, mfield)[1]
            if raw is None and not candidate:
                continue
            if not isinstance(raw, list):
                raise InputError(srcpath, n, mfield)
            lst = []
            for i, el in enumerate(raw):
                if isinstance(el, dict):
                    t = (el.get(mkey) if candidate else get_path(el, mkey)[1]) if mkey else None
                    if not isinstance(t, str):
                        raise InputError(srcpath, n, mfield)
                    mid = el.get("id") if isinstance(el.get("id"), str) and el.get("id") else f"#{i + 1}"
                elif isinstance(el, str) and not candidate:
                    t, mid = el, f"#{i + 1}"
                else:
                    raise InputError(srcpath, n, mfield)
                lst.append((mid, grams(t)))
            musts.setdefault(rid, []).extend(lst)
        if candidate:
            missing = ids - set(musts)
            if missing:
                raise InputError(srcpath, None, "id")
    q = {}
    for rid, texts in questions:
        q.setdefault(rid, []).extend(grams(t) for t in texts)
    return q, musts, skipped


def check_list(cfg, cfgpath, key):
    v = cfg.get(key)
    if not isinstance(v, list) or (key == "candidates" and not v):
        raise InputError(cfgpath, None, key)
    names = set()
    for i, s in enumerate(v):
        if not isinstance(s, dict):
            raise InputError(cfgpath, None, f"{key}[{i}]")
        s["_i"] = i
    return v


# ------------------------------------------------------------------ comparison

def compare(cand, other):
    """cand, other: (questions, musts). -> counts and flags for the two kinds."""
    res = {}
    cq, cm = cand
    oq, om = other
    ogq = [g for gl in oq.values() for g in gl if g]
    pairs, flagged = 0, []
    for rid, gl in cq.items():
        hit = False
        for g in gl:
            if not g:
                continue
            pairs += len(ogq)
            hit = hit or any(similar(g, o) for o in ogq)
        if hit:
            flagged.append((rid, "question"))
    res["question"] = (pairs, flagged)
    ogm = [g for lst in om.values() for _, g in lst if g]
    pairs, flagged = 0, []
    for rid, lst in cm.items():
        for mid, g in lst:
            if not g:
                continue
            pairs += len(ogm)
            if any(similar(g, o) for o in ogm):
                flagged.append((rid, f"must {mid}"))
    res["must"] = (pairs, flagged)
    return res


def run(cfgpath, out):
    try:
        cfg = json.loads(Path(cfgpath).read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError):
        raise InputError(cfgpath, None, "file") from None
    except ValueError:
        raise InputError(cfgpath, None, "json") from None
    if not isinstance(cfg, dict):
        raise InputError(cfgpath, None, "config")
    cands = check_list(cfg, cfgpath, "candidates")
    refs = check_list(cfg, cfgpath, "references") if "references" in cfg else []
    names = []
    for s in cands + refs:
        names.append(s.get("name"))
    if not all(isinstance(x, str) for x in names) or len(set(names)) != len(names):
        raise InputError(cfgpath, None, "name")
    loaded_c, loaded_r, extra = [], [], {}
    for s in cands:
        loaded_c.append((s["name"], load_set(s, True, cfgpath)[:2]))
    for s in refs:
        q, m, skipped = load_set(s, False, cfgpath)
        loaded_r.append((s["name"], (q, m)))
        if s.get("skip_missing") is True:
            extra[s["name"]] = skipped
    anyflag = False
    lines, flags = [], []
    for cname, cdata in loaded_c:
        others = loaded_r + [(n, d) for n, d in loaded_c if n != cname]
        for oname, odata in others:
            res = compare(cdata, odata)
            for kind in ("question", "must"):
                pairs, fl = res[kind]
                tail = f" rows without the field: {extra[oname]}" if kind == "question" and oname in extra else ""
                lines.append(f"counts {cname} vs {oname} {kind}: pairs={pairs} flagged={len(fl)}{tail}")
                for rid, what in fl:
                    flags.append(f"flag {rid} {what} {oname}")
                    anyflag = True
    for line in lines + flags:
        print(line, file=out)
    return 1 if anyflag else 0


# ------------------------------------------------------------------ --fields

def tname(v):
    if v is None:
        return "null"
    if isinstance(v, bool):
        return "bool"
    if isinstance(v, int):
        return "int"
    if isinstance(v, float):
        return "float"
    if isinstance(v, str):
        return "str"
    if isinstance(v, list):
        return "list"
    return "object"


FIELDS_DEPTH = 3


def fields(path, out):
    rows = [r for _, r in numbered(path)]
    keys = {}

    def walk(path_, v, depth):
        e = keys.setdefault(path_, {"types": set(), "elems": set(), "okeys": {}})
        e["types"].add(tname(v))
        if isinstance(v, list):
            for el in v:
                e["elems"].add(tname(el))
                if isinstance(el, dict):
                    for ok, ov in el.items():
                        e["okeys"].setdefault(ok, set()).add(tname(ov))
        elif isinstance(v, dict) and depth < FIELDS_DEPTH:
            for k, sub in v.items():
                walk(f"{path_}.{k}", sub, depth + 1)

    for r in rows:
        for k, v in r.items():
            walk(k, v, 1)
    print(f"rows {len(rows)}", file=out)
    for k in sorted(keys):
        e = keys[k]
        print(f"key {k}: {'|'.join(sorted(e['types']))}", file=out)
        if e["elems"]:
            print(f"  elements: {'|'.join(sorted(e['elems']))}", file=out)
        for ok in sorted(e["okeys"]):
            print(f"  element key {ok}: {'|'.join(sorted(e['okeys'][ok]))}", file=out)
    return 0


def main(argv=None, out=None):
    argv = sys.argv[1:] if argv is None else argv
    out = out or sys.stdout
    try:
        if len(argv) == 2 and argv[0] == "--fields":
            return fields(argv[1], out)
        if len(argv) == 1 and not argv[0].startswith("-"):
            return run(argv[0], out)
        print("error: usage: g2_disjoint.py CONFIG.json | --fields FILE", file=sys.stderr)
        return 2
    except InputError as e:
        print(e.message(), file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
