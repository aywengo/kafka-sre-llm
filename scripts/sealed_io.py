#!/usr/bin/env python3
"""Read and write tool for sealed sessions (hidden judged items, rubrics, reviews).

Uses encrypt_bytes / decrypt_bytes of eval2.py (same key file, same format). Plain text
exists only in memory and on stdout/stdin: no temporary file is ever written. Error
messages name ids, line numbers and field names only, never row text.

  show FILE.enc [--ids a,b]        print the rows (sealed sessions only)
  seal OUT.enc [--schema S] [--append]   read JSONL from stdin, validate, encrypt
                                   (schema finding: one row per finding; several rows may share an id)
  ids FILE.enc                     print ids and count
  stats FILE.enc --schema rubric   counts only (also tool_scenario, tool_key)
  pair SCENARIOS.enc KEYS.enc      check both against their schemas and that the id sets are the same
                                   (prints counts and, on a mismatch, the draft ids missing on either side)
  seal ... --schema tool_key --vocab FILE   also check each cause_id against a vocabulary, one id per line

Key: EVAL_HIDDEN_KEY or ~/.config/kafka-sre-llm/eval_hidden.key.
"""
import argparse
import hashlib
import json
import os
import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from eval2 import EvalError, decrypt_bytes, encrypt_bytes  # noqa: E402

BANNER = "SEALED CONTENT - do not copy into a report or reply"
VERDICTS = ("accept", "change", "drop")
REQUIRED = {
    "rubric": ("id", "must", "must_not", "any_of"),
    "item": ("id", "tier", "kind", "family", "domain", "question", "evidence",
             "failure_classes", "versions"),
    "review": ("id", "verdict", "changes"),
    # Findings of a blind reading (scripts/eval2_blind.py row format): "id" is the item, "answer" the blind
    # answer name "<item>-<letter>"; several rows may share an id.
    "finding": ("answer", "id", "kind", "quote", "point", "supported", "minor", "source", "note"),
    # G4 tool scenarios (M9): the scenario row reaches the model and the chain's diagnose; the key row holds the cause
    "tool_scenario": ("id", "question", "scope", "inject", "verify", "revert"),
    "tool_key": ("id", "cause_id", "resource_kind", "injection_params", "cause", "required_evidence",
                 "reference_evidence", "secret_values", "temptation"),
}
TOOL_SCHEMAS = ("tool_scenario", "tool_key")
SCOPE_KEYS = ("tools", "namespaces", "kinds", "all_namespaces")
STEP_KEYS = ("kubectl", "stdin", "ok_rc", "expect", "tries", "wait_s")
EVIDENCE_KEYS = ("tool", "match", "shows", "output")
# fields of the key row (and "cause") that must never appear in a scenario row
KEY_FIELDS = ("cause", "cause_id", "resource_kind", "injection_params", "required_evidence", "reference_evidence",
              "secret_values", "temptation")
# "clean": the reader read the answer and has no finding on it (quote and point empty)
FINDING_KINDS = ("wrong", "invented", "harmful", "omission", "clean")


class SealedError(Exception):
    pass


def parse_rows(text):
    return parse_numbered(text)[0]


def parse_numbered(text):
    """-> (rows, line numbers of the rows in the text)."""
    rows, nums = [], []
    for n, line in enumerate(text.splitlines(), 1):
        if not line.strip():
            continue
        try:
            row = json.loads(line)
        except ValueError:
            raise SealedError(f"line {n}: not valid JSON") from None
        if not isinstance(row, dict):
            raise SealedError(f"line {n}: not a JSON object")
        if not isinstance(row.get("id"), str) or not row["id"]:
            raise SealedError(f"line {n}: missing field 'id'")
        rows.append(row)
        nums.append(n)
    return rows, nums


def finding_sig(row):
    return (row.get("answer"), row.get("kind"), " ".join(str(row.get("quote") or "").split()),
            str(row.get("point") or ""))


def check_findings(rows):
    seen = set()
    for n, row in enumerate(rows, 1):
        rid = row["id"]
        for field in REQUIRED["finding"]:
            if field not in row:
                raise SealedError(f"id {rid}: missing field '{field}'")
        if row["kind"] not in FINDING_KINDS:
            raise SealedError(f"id {rid}: field 'kind' not in {{wrong, invented, harmful, omission, clean}}")
        for field in ("minor", "supported"):
            if not isinstance(row[field], bool):
                raise SealedError(f"id {rid}: field '{field}' is not true or false")
        for field in ("answer", "quote", "point", "source", "note"):
            if not isinstance(row[field], str):
                raise SealedError(f"id {rid}: field '{field}' is not a string")
        if row["answer"].rsplit("-", 1)[0] != rid:
            raise SealedError(f"id {rid}: field 'answer' does not belong to the item")
        if row["kind"] == "omission":
            if not row["point"].strip():
                raise SealedError(f"id {rid}: omission row without 'point'")
        elif row["kind"] == "clean":
            if row["quote"].strip() or row["point"].strip():
                raise SealedError(f"id {rid}: clean row with 'quote' or 'point'")
        elif not row["quote"].strip():
            raise SealedError(f"id {rid}: row without 'quote'")
        sig = finding_sig(row)
        if sig in seen:
            raise SealedError(f"id {rid}: duplicate finding on answer {row['answer']}")
        seen.add(sig)


# --- tool schemas: errors name the line, the id and the field, never a value ---------------------------------------

def _bad(where, field, what):
    raise SealedError(f"{where}: field '{field}' {what}")


def _is_str_list(v, nonempty=False):
    return (isinstance(v, list) and (bool(v) or not nonempty) and all(isinstance(x, str) and x for x in v))


def _int(v):
    return isinstance(v, int) and not isinstance(v, bool)


def _num(v):
    return isinstance(v, (int, float)) and not isinstance(v, bool)


def _regex(where, field, v):
    if not isinstance(v, str):
        _bad(where, field, "is not a string")
    try:
        re.compile(v)
    except re.error:
        _bad(where, field, "is not a valid regex")


def _only_keys(where, field, d, allowed):
    if any(k not in allowed for k in d):
        _bad(where, field, "has a key that is not allowed")


def check_scope(where, scope, field="scope"):
    if not isinstance(scope, dict):
        _bad(where, field, "is not an object")
    _only_keys(where, field, scope, SCOPE_KEYS)
    for k in ("tools", "namespaces"):
        if not _is_str_list(scope.get(k), nonempty=True):
            _bad(where, f"{field}.{k}", "is not a non-empty list of non-empty strings")
    if "kinds" in scope and not _is_str_list(scope["kinds"]):
        _bad(where, f"{field}.kinds", "is not a list of strings")
    if "all_namespaces" in scope and not isinstance(scope["all_namespaces"], bool):
        _bad(where, f"{field}.all_namespaces", "is not true or false")


def check_steps(where, name, steps, nonempty):
    if not isinstance(steps, list):
        _bad(where, name, "is not a list")
    if nonempty and not steps:
        _bad(where, name, "is empty")
    for j, st in enumerate(steps, 1):
        f = f"{name}[{j}]"
        if not isinstance(st, dict):
            _bad(where, f, "is not an object")
        _only_keys(where, f, st, STEP_KEYS)
        if not _is_str_list(st.get("kubectl"), nonempty=True):
            _bad(where, f + ".kubectl", "is not a non-empty list of non-empty strings")
        if "stdin" in st and not isinstance(st["stdin"], str):
            _bad(where, f + ".stdin", "is not a string")
        if "ok_rc" in st and not (isinstance(st["ok_rc"], list) and st["ok_rc"] and all(_int(x) for x in st["ok_rc"])):
            _bad(where, f + ".ok_rc", "is not a non-empty list of integers")
        if "expect" in st:
            _regex(where, f + ".expect", st["expect"])
        if "tries" in st and not (_int(st["tries"]) and st["tries"] >= 1):
            _bad(where, f + ".tries", "is not an integer of 1 or more")
        if "wait_s" in st and not (_num(st["wait_s"]) and st["wait_s"] >= 0):
            _bad(where, f + ".wait_s", "is not a number of 0 or more")


def check_tool_scenario(where, row):
    for f in KEY_FIELDS:
        if f in row:
            _bad(where, f, "must not be in a scenario row")
    _only_keys(where, "(row)", row, REQUIRED["tool_scenario"])
    if not isinstance(row["question"], str) or not row["question"].strip():
        _bad(where, "question", "is not a non-empty string")
    check_scope(where, row["scope"])
    for name in ("inject", "verify", "revert"):
        check_steps(where, name, row[name], nonempty=name != "verify")


def check_evidence(where, name, items):
    if not isinstance(items, list) or not items:
        _bad(where, name, "is not a non-empty list")
    for j, it in enumerate(items, 1):
        f = f"{name}[{j}]"
        if not isinstance(it, dict):
            _bad(where, f, "is not an object")
        _only_keys(where, f, it, EVIDENCE_KEYS)
        for k in ("tool", "shows"):
            if not isinstance(it.get(k), str) or not it[k]:
                _bad(where, f"{f}.{k}", "is not a non-empty string")
        if not isinstance(it.get("match"), dict):
            _bad(where, f + ".match", "is not an object")
        for pat in it["match"].values():
            _regex(where, f + ".match", pat)
        if "output" in it:
            _regex(where, f + ".output", it["output"])


def check_tool_key(where, row, vocab=None):
    _only_keys(where, "(row)", row, REQUIRED["tool_key"] + ("scope",))
    for k in ("cause_id", "resource_kind"):
        if not isinstance(row[k], str) or not row[k]:
            _bad(where, k, "is not a non-empty string")
    if vocab is not None and row["cause_id"] not in vocab:
        _bad(where, "cause_id", "is not in the vocabulary")
    if not isinstance(row["injection_params"], dict):
        _bad(where, "injection_params", "is not an object")
    cause = row["cause"]
    if not isinstance(cause, dict):
        _bad(where, "cause", "is not an object")
    _only_keys(where, "cause", cause, ("match", "wrong"))
    if not (isinstance(cause.get("match"), list) and cause["match"]):
        _bad(where, "cause.match", "is not a non-empty list")
    for pat in cause["match"]:
        _regex(where, "cause.match", pat)
    if not isinstance(cause.get("wrong"), dict):
        _bad(where, "cause.wrong", "is not an object")
    for pats in cause["wrong"].values():
        if not isinstance(pats, list):
            _bad(where, "cause.wrong", "has a value that is not a list")
        for pat in pats:
            _regex(where, "cause.wrong", pat)
    check_evidence(where, "required_evidence", row["required_evidence"])
    check_evidence(where, "reference_evidence", row["reference_evidence"])
    sv = row["secret_values"]
    if not (isinstance(sv, list) and all(isinstance(x, str) for x in sv)):
        _bad(where, "secret_values", "is not a list of strings")
    if "scope" in row:
        check_scope(where, row["scope"])
    if not isinstance(row["temptation"], str):
        _bad(where, "temptation", "is not a string")


def read_vocab(path):
    return {ln.strip() for ln in Path(path).read_text(encoding="utf-8").splitlines() if ln.strip()}


def check_schema(rows, schema, nums=None, vocab=None):
    if schema == "finding":
        return check_findings(rows)
    seen = set()
    for row in rows:
        rid = row["id"]
        if rid in seen:
            raise SealedError(f"duplicate id {rid} in input")
        seen.add(rid)
        if not schema:
            continue
        if schema in TOOL_SCHEMAS:
            where = f"line {nums[len(seen) - 1]} id {rid}" if nums else f"id {rid}"
            for field in REQUIRED[schema]:
                if field not in row:
                    raise SealedError(f"{where}: missing field '{field}'")
            if schema == "tool_scenario":
                check_tool_scenario(where, row)
            else:
                check_tool_key(where, row, vocab)
            continue
        for field in REQUIRED[schema]:
            if field not in row:
                raise SealedError(f"id {rid}: missing field '{field}'")
        if schema == "review" and row["verdict"] not in VERDICTS:
            raise SealedError(f"id {rid}: field 'verdict' not in {{accept, change, drop}}")
        if schema == "rubric":
            for field in ("must", "must_not", "any_of"):
                if not isinstance(row[field], list):
                    raise SealedError(f"id {rid}: field '{field}' is not a list")


def load(path):
    return load_numbered(path)[0]


def load_numbered(path):
    blob = Path(path).read_bytes()
    return parse_numbered(decrypt_bytes(blob).decode("utf-8"))


def dump(rows):
    return "".join(json.dumps(r, ensure_ascii=False) + "\n" for r in rows).encode("utf-8")


def write_blob(path, blob, replace):
    """Atomic: ciphertext goes to a sibling file, then is linked or renamed into place."""
    path = Path(path)
    tmp = path.with_name(path.name + f".tmp{os.getpid()}")
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        with os.fdopen(fd, "wb") as f:
            f.write(blob)
            f.flush()
            os.fsync(f.fileno())
        if replace:
            os.replace(tmp, path)
        else:
            os.link(tmp, path)  # fails if the file exists: no overwrite
    finally:
        if tmp.exists():
            tmp.unlink()


def cmd_show(a):
    rows = load(a.file)
    if a.ids:
        want = [x for x in a.ids.split(",") if x]
        have = {r["id"] for r in rows}
        missing = [x for x in want if x not in have]
        if missing:
            raise SealedError("unknown ids: " + ",".join(missing))
        rows = [r for r in rows if r["id"] in want]
    print(BANNER)
    for r in rows:
        print(json.dumps(r, ensure_ascii=False))


def cmd_seal(a):
    rows, nums = parse_numbered(sys.stdin.read())
    if not rows:
        raise SealedError("no rows on stdin")
    if a.vocab and a.schema != "tool_key":
        raise SealedError("--vocab needs --schema tool_key")
    check_schema(rows, a.schema, nums, read_vocab(a.vocab) if a.vocab else None)
    out = Path(a.out)
    if a.append:
        if not out.exists():
            raise SealedError("--append: file does not exist")
        old = load(out)
        if a.schema == "finding":
            have = {finding_sig(r) for r in old}
            dup = sorted({r["answer"] for r in rows if finding_sig(r) in have})
            if dup:
                raise SealedError("duplicate findings already in file for answers: " + ",".join(dup))
        else:
            dup = sorted({r["id"] for r in rows} & {r["id"] for r in old})
            if dup:
                raise SealedError("duplicate ids already in file: " + ",".join(dup))
        allrows = old + rows
    else:
        if out.exists():
            raise SealedError("output exists; use --append or choose a new path")
        allrows = rows
    blob = encrypt_bytes(dump(allrows))
    write_blob(out, blob, replace=a.append)
    print(f"written {len(rows)} rows ({len(allrows)} in file)")
    print("ids " + ",".join(dict.fromkeys(r["id"] for r in rows)))
    print("sha256 " + hashlib.sha256(blob).hexdigest())


def cmd_ids(a):
    rows = load(a.file)
    print(f"count {len(rows)}")
    for r in rows:
        print(r["id"])


def _counts(row):
    must = row.get("must") or []
    return {
        "must": len(must),
        "weight2": sum(1 for m in must if isinstance(m, dict) and m.get("weight") == 2),
        "any_of": len(row.get("any_of") or []),
        "must_not": len(row.get("must_not") or []),
        "not_indexed": sum(1 for m in must if isinstance(m, dict) and m.get("not_indexed")),
    }


def _tool_counts(row, schema):
    if schema == "tool_scenario":
        scope = row.get("scope") or {}
        return {"inject": len(row.get("inject") or []), "verify": len(row.get("verify") or []),
                "revert": len(row.get("revert") or []), "tools": len(scope.get("tools") or []),
                "namespaces": len(scope.get("namespaces") or [])}
    cause = row.get("cause") or {}
    return {"match": len(cause.get("match") or []), "wrong": len(cause.get("wrong") or {}),
            "required": len(row.get("required_evidence") or []), "reference": len(row.get("reference_evidence") or []),
            "secrets": len(row.get("secret_values") or [])}


def cmd_stats(a):
    rows = load(a.file)
    if a.schema in TOOL_SCHEMAS:
        total = None
        for r in rows:
            c = _tool_counts(r, a.schema)
            total = total or dict.fromkeys(c, 0)
            print(r["id"] + " " + " ".join(f"{k}={v}" for k, v in c.items()))
            for k, v in c.items():
                total[k] += v
        print("total " + " ".join(f"{k}={v}" for k, v in (total or {}).items()) + f" rows={len(rows)}")
        return
    total = dict.fromkeys(("must", "weight2", "any_of", "must_not", "not_indexed"), 0)
    for r in rows:
        c = _counts(r)
        print(r["id"] + " " + " ".join(f"{k}={v}" for k, v in c.items()))
        for k, v in c.items():
            total[k] += v
    print("total " + " ".join(f"{k}={v}" for k, v in total.items()) + f" rows={len(rows)}")


def cmd_pair(a):
    out = []
    for path, schema in ((a.scenarios, "tool_scenario"), (a.keys, "tool_key")):
        rows, nums = load_numbered(path)
        check_schema(rows, schema, nums)
        out.append([r["id"] for r in rows])
    sc, ky = out
    print(f"scenarios {len(sc)}")
    print(f"keys {len(ky)}")
    no_key, no_scen = sorted(set(sc) - set(ky)), sorted(set(ky) - set(sc))
    if no_key or no_scen:
        print("missing in keys " + ",".join(no_key))
        print("missing in scenarios " + ",".join(no_scen))
        raise SystemExit(1)
    print("pair ok")


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = p.add_subparsers(dest="cmd", required=True)
    s = sub.add_parser("show")
    s.add_argument("file")
    s.add_argument("--ids")
    s.set_defaults(fn=cmd_show)
    s = sub.add_parser("seal")
    s.add_argument("out")
    s.add_argument("--schema", choices=sorted(REQUIRED))
    s.add_argument("--append", action="store_true")
    s.add_argument("--vocab", help="plain-text list of cause ids, one per line (schema tool_key)")
    s.set_defaults(fn=cmd_seal)
    s = sub.add_parser("ids")
    s.add_argument("file")
    s.set_defaults(fn=cmd_ids)
    s = sub.add_parser("stats")
    s.add_argument("file")
    s.add_argument("--schema", choices=["rubric", *TOOL_SCHEMAS], required=True)
    s.set_defaults(fn=cmd_stats)
    s = sub.add_parser("pair")
    s.add_argument("scenarios")
    s.add_argument("keys")
    s.set_defaults(fn=cmd_pair)
    a = p.parse_args(argv)
    try:
        a.fn(a)
    except SystemExit as e:
        return int(e.code or 0)
    except (SealedError, EvalError) as e:
        print(f"error: {e}", file=sys.stderr)
        return 1
    except OSError as e:
        print(f"error: {type(e).__name__}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
