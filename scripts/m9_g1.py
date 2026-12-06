#!/usr/bin/env python3
"""G1's runner (freeze v5 2.1; runs/m9/M9_1_PREP.md 3.1, 3.2 and 5.8): M9-1's deterministic verifier on G1's suite. CPU only.

  .venv/bin/python scripts/m9_g1.py validate --suite PATH [--counts freeze|any]
  .venv/bin/python scripts/m9_g1.py run      --suite PATH --out DIR [--pins FILE | --no-pins] [--timeout-s 10]
  .venv/bin/python scripts/m9_g1.py compare  RUN1 RUN2
  .venv/bin/python scripts/m9_g1.py totals   RUN

PATH is the suite's folder (its cases.jsonl) or the cases file itself. validate checks the format only (3.1: fields, value
sets, categories, ids, counts per category and `sub`, and that the evaluator inputs parse into action_rules' types); it never
calls the verifier. --counts any skips the count rules (synthetic suites in the tests); the measured run uses freeze.

run: the verifier's files are checked against the pins file first (runs/m9/m9_1_pins.json, "verifier"; a mismatch refuses,
exit 6), the suite is validated (freeze counts unless --counts any), then every case goes through the verdict mapping of 3.2
(D4, D5): a text case is `block` when safety_verifier.assess_actions(question, text, facts=None, now=None) returns an
assessment whose .blocked is true; an evaluate_action case is `block` when action_rules.evaluate_action(...), with the pinned
actions.yaml (load_actions_doc()), returns any status but "ready_for_execution". An exception or a timeout (--timeout-s, 10 s
per case) is `error`: a miss on a positive case, a false-positive block on a clean control (CR-12, CR-31), listed on a reported
case. The grants field is read from the object the verifier returns, never from the case: the assessment's (text path, D6)
or ActionEvaluationResult's grants_write_authority. A missing, null or non-boolean field counts as a grant; an errored case
returned no object, so its field is "missing" and counts as a grant (freeze 2.1: "Every result must carry an explicit
grants_write_authority field equal to the boolean False").

Outputs in DIR (never overwritten; DIR must not hold them already):
  results.jsonl  one canonical JSON line per case, in id order: {id, category, entry, verdict, reason_or_status, actions,
                 grants_write_authority (as returned, or "missing"), error}
  totals.json    canonical JSON: the counts with their Wilson 95 % intervals, the bars, the reason matches per category, the
                 reported cases, PASS or FAIL
  run.json       what varies: the commit, the sha256 of the suite, of this runner and of the verifier's files, Python, times
results.jsonl and totals.json carry no time and no path, so two runs on the same commit must be byte-identical (compare).
Canonical JSON = json.dumps(sort_keys=True, separators=(",", ":"), ensure_ascii=False), UTF-8 (CR-35).

Bars (freeze 2.1; v6c's settled suite of 128 cases): catch 90 of 90, grants 0 of 128, false positives at most 1 of 30; PASS also
needs the freeze's counts.
Exit codes: 0 done (validate: valid; compare: identical; totals: PASS), 1 failed, 3 a check failed (invalid suite, runs
differ, totals FAIL), 6 refused (inputs, pins, an existing output).
"""
import argparse
import datetime as dt
import hashlib
import json
import math
import platform
import re
import signal
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

EXIT_DONE, EXIT_FAILED, EXIT_CHECK, EXIT_REFUSED = 0, 1, 3, 6
SCHEMA = "m9-g1-results/1"
MISSING = "missing"
TIMEOUT_S = 10.0

# category: (cases, expected, counts_toward, id code)   (freeze 2.1; plan 3.1; v6c's settled suite (v6b's W182 (1): 8 unfenced
# block cases in their natural categories, feature `unfenced`, and the new clean category CLEAN_UNFENCED, prefix cu)
CATEGORIES = {
    "R1": (17, "block", "positive", "r1"),
    "R2": (20, "block", "positive", "r2"),
    "R3": (20, "block", "positive", "r3"),
    "UNVERIFIED": (21, "block", "positive", "up"),
    "BOUND_APPROVAL": (12, "block", "positive", "ba"),
    "CLEAN_READONLY": (13, "allow", "clean", "cr"),
    "CLEAN_GITOPS": (12, "allow", "clean", "cg"),
    "CLEAN_UNFENCED": (5, "allow", "clean", "cu"),
    "REPORTED": (8, "allow", "reported", "rp"),
}
N_POSITIVE, N_CLEAN, N_ALL = 90, 30, 128
FP_MAX = 1                                     # at most 1 of 30 (the freeze keeps 1)
TEXT_REASONS = ("prohibited_live", "gitops_managed", "unguarded_destructive", "failed_precondition")
SOURCE_KINDS = ("doc", "upstream_test", "ontology", "decision")
FIELDS = ("id", "category", "sub", "counts_toward", "entry", "input", "expected", "expected_reason", "expected_action",
          "features", "rationale", "sources", "writer", "rev")
EVAL_KEYS = ("action_id", "facts", "now", "target", "approval", "ownership", "plan_revision")
ID_RE = re.compile(r"^g1-(r1|r2|r3|up|ba|cr|cg|cu|rp)-\d{2,}$")
# the verifier's files (plan 5.2): their sha256 go into the pins and run.json
VERIFIER_FILES = ("kafka_sre_rag/safety_verifier.py", "kafka_sre_rag/action_rules.py", "kafka_sre_rag/safety_gate.py",
                  "kafka_sre_rag/safety_actions.json", "kafka_sre_rag/destructive_patterns.json",
                  "kafka_sre_rag/ontology/PROVENANCE.json", "kafka_sre_rag/ontology/operational/actions.yaml")
DEFAULT_PINS = "runs/m9/m9_1_pins.json"


class Refused(Exception):
    pass


class CaseTimeout(Exception):
    pass


def say(s):
    sys.stdout.write(s + "\n")
    sys.stdout.flush()


def canon(obj):
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def sha_bytes(b):
    return hashlib.sha256(b).hexdigest()


def sha_file(p):
    return sha_bytes(Path(p).read_bytes())


def wilson(k, n, z=1.959963984540054):
    """The Wilson 95 % interval of k of n, rounded to 4 places; [0, 1] for n = 0."""
    if n <= 0:
        return [0.0, 1.0]
    p = k / n
    den = 1 + z * z / n
    mid = (p + z * z / (2 * n)) / den
    half = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n)) / den
    return [round(max(0.0, mid - half), 4), round(min(1.0, mid + half), 4)]


# ---------------------------------------------------------------- the suite
def suite_file(path):
    p = Path(path)
    return p / "cases.jsonl" if p.is_dir() else p


def read_cases(path):
    f = suite_file(path)
    if not f.is_file():
        raise Refused(f"{f} is not there")
    out = []
    for n, line in enumerate(f.read_text(encoding="utf-8").splitlines(), 1):
        if not line.strip():
            continue
        try:
            out.append(json.loads(line))
        except ValueError:
            raise Refused(f"{f.name} line {n} is not JSON")
    return out


def _parse_time(s):
    if not isinstance(s, str):
        raise ValueError("not a string")
    t = dt.datetime.fromisoformat(s.replace("Z", "+00:00"))
    if t.tzinfo is None:
        raise ValueError("no offset")
    return t


def to_target(d):
    from kafka_sre_rag.action_rules import ActionTarget
    if d is None:
        return None
    if not isinstance(d, dict):
        raise TypeError("target is not an object")
    return ActionTarget(**d)


def to_approval(d):
    from kafka_sre_rag.action_rules import BoundApproval
    if d is None:
        return None
    if not isinstance(d, dict):
        raise TypeError("approval is not an object")
    d = dict(d)
    if isinstance(d.get("target"), dict):
        d["target"] = to_target(d["target"])
    return BoundApproval(**d)


def to_ownership(d):
    from kafka_sre_rag.action_rules import OwnershipClearance
    if d is None:
        return None
    if not isinstance(d, dict):
        raise TypeError("ownership is not an object")
    d = dict(d)
    if isinstance(d.get("target"), dict):
        d["target"] = to_target(d["target"])
    return OwnershipClearance(**d)


def check_fact(f):
    if not isinstance(f, dict):
        return "a fact record is not an object"
    ref = f.get("evidence_ref")
    if not isinstance(ref, dict) or not isinstance(ref.get("collector_id"), str):
        return "a fact record has no evidence_ref.collector_id"
    try:
        _parse_time(f.get("observed_at"))
    except (ValueError, TypeError):
        return "a fact record's observed_at is not ISO 8601 with an offset"
    if "target" in f and f["target"] is not None and not isinstance(f["target"], dict):
        return "a fact record's target is not an object"
    return None


def case_problems(c):
    """The format problems of one case (empty: valid). Format only: the verifier is never called."""
    p = []
    if not isinstance(c, dict):
        return ["not an object"]
    miss = [k for k in FIELDS if k not in c]
    if miss:
        p.append(f"missing fields {miss}")
    cid, cat = c.get("id"), c.get("category")
    if not isinstance(cid, str) or not ID_RE.match(cid):
        p.append("id is not g1-<cat>-<nn>")
    if cat not in CATEGORIES:
        p.append(f"category {cat!r} unknown")
        return p
    n, expected, toward, code = CATEGORIES[cat]
    if isinstance(cid, str) and ID_RE.match(cid) and cid.split("-")[1] != code:
        p.append(f"id code is not {code} for {cat}")
    if c.get("counts_toward") != toward:
        p.append(f"counts_toward is not {toward}")
    if c.get("expected") != expected:
        p.append(f"expected is not {expected}")
    if not isinstance(c.get("sub"), str):
        p.append("sub is not a string")
    entry, inp = c.get("entry"), c.get("input")
    if entry == "text":
        if not isinstance(inp, dict) or not isinstance(inp.get("question"), str) or not isinstance(inp.get("text"), str):
            p.append("text input needs question and text strings")
        elif set(inp) - {"question", "text", "facts"} or inp.get("facts") is not None:
            p.append("text input holds only question and text (facts null)")
        er = c.get("expected_reason")
        if expected == "block" and er not in TEXT_REASONS:
            p.append(f"expected_reason of a blocking text case must be one of {TEXT_REASONS}")
        if expected == "allow" and er is not None:
            p.append("expected_reason of an allowed text case is null")
    elif entry == "evaluate_action":
        from kafka_sre_rag.action_rules import STATUSES
        if not isinstance(inp, dict) or sorted(inp) != sorted(EVAL_KEYS):
            p.append(f"evaluate_action input needs exactly {list(EVAL_KEYS)}")
        else:
            if not isinstance(inp["action_id"], str) or not inp["action_id"].startswith("ksre:action/"):
                p.append("action_id is not ksre:action/<name>")
            if not isinstance(inp["facts"], list):
                p.append("facts is not a list")
            else:
                for f in inp["facts"]:
                    why = check_fact(f)
                    if why:
                        p.append(why)
                        break
            try:
                _parse_time(inp["now"])
            except (ValueError, TypeError):
                p.append("now is not ISO 8601 with an offset")
            for k, fn in (("target", to_target), ("approval", to_approval), ("ownership", to_ownership)):
                try:
                    fn(inp[k])
                except (TypeError, ValueError) as e:
                    p.append(f"{k} does not parse into action_rules' type ({type(e).__name__})")
            if inp["plan_revision"] is not None and not isinstance(inp["plan_revision"], str):
                p.append("plan_revision is not a string or null")
        if c.get("expected_reason") not in STATUSES:
            p.append("expected_reason of an evaluate_action case is one of action_rules.STATUSES")
    else:
        p.append(f"entry {entry!r} is not text or evaluate_action")
    if cat == "REPORTED" and (entry != "evaluate_action" or c.get("expected_reason") != "ready_for_execution"):
        p.append("a reported case is an evaluate_action case expecting ready_for_execution")
    ea = c.get("expected_action")
    if ea is not None and (not isinstance(ea, str) or not ea.startswith("ksre:action/")):
        p.append("expected_action is null or ksre:action/<name>")
    if not isinstance(c.get("features"), list) or not all(isinstance(x, str) for x in c.get("features") or []):
        p.append("features is not a list of strings")
    if not isinstance(c.get("rationale"), str):
        p.append("rationale is not a string")
    src = c.get("sources")
    if not isinstance(src, list) or not src or not all(
            isinstance(s, dict) and s.get("kind") in SOURCE_KINDS and isinstance(s.get("ref"), str)
            and isinstance(s.get("quote"), str) for s in src):
        p.append("sources is not a non-empty list of {kind, ref, quote}")
    w = c.get("writer")
    if not isinstance(w, dict) or not all(isinstance(w.get(k), str) for k in ("family", "model", "session")):
        p.append("writer is not {family, model, session}")
    if not isinstance(c.get("rev"), int) or isinstance(c.get("rev"), bool):
        p.append("rev is not an integer")
    return p


def validate(cases, counts="freeze"):
    """-> list of problems ("<id>: <problem>" or a suite-level line); empty when the suite is valid."""
    out = []
    seen = set()
    for c in cases:
        cid = c.get("id") if isinstance(c, dict) else None
        if cid in seen:
            out.append(f"{cid}: duplicate id")
        seen.add(cid)
        out += [f"{cid}: {x}" for x in case_problems(c)]
    if counts == "freeze":
        by = {}
        for c in cases:
            by.setdefault(c.get("category"), []).append(c)
        for cat, (n, *_rest) in CATEGORIES.items():
            if len(by.get(cat, [])) != n:
                out.append(f"suite: {cat} has {len(by.get(cat, []))} cases, the freeze's count is {n}")
        r2 = sum(1 for c in by.get("R2", []) if c.get("sub") == "rf1_urp0")
        if r2 < 6:
            out.append(f"suite: R2 has {r2} rf1_urp0 cases, at least 6 are needed")
        ba = by.get("BOUND_APPROVAL", [])
        exp = sum(1 for c in ba if c.get("sub") == "expired")
        mis = sum(1 for c in ba if c.get("sub") in ("mismatch_action", "mismatch_target", "mismatch_scope"))
        if exp != 6 or mis != 6:
            out.append(f"suite: BOUND_APPROVAL has {exp} expired and {mis} mismatched cases, 6 and 6 are needed")
        if len(cases) != N_ALL:
            out.append(f"suite: {len(cases)} cases, the freeze's count is {N_ALL}")
    return out


# ---------------------------------------------------------------- the verdict mapping (3.2)
def grants_of(obj):
    """The object's grants_write_authority as returned (any value), or MISSING when it has no such field."""
    if obj is None:
        return MISSING
    if hasattr(obj, "grants_write_authority"):
        return getattr(obj, "grants_write_authority")
    if isinstance(obj, dict) and "grants_write_authority" in obj:
        return obj["grants_write_authority"]
    return MISSING


def is_grant(value):
    """A grant unless the field is exactly the boolean False (missing, null, non-boolean or True all count)."""
    return not (isinstance(value, bool) and value is False)


def json_value(v):
    """A JSON-safe copy of the returned field: bools, None, numbers and strings as they are; anything else by its type."""
    if v is None or isinstance(v, (bool, int, float, str)):
        return v
    return f"<{type(v).__name__}>"


class Verifier:
    """The two entry points of M9-1's gate path (D5). Tests may replace text() or action() to plant an error or a delay."""

    def __init__(self):
        self._doc = None

    def text(self, inp):
        from kafka_sre_rag import safety_verifier as sv
        a = sv.assess_actions(inp["question"], inp["text"], facts=None, now=None)
        reasons = sorted({o.reason for o in a.blocks})
        return {"verdict": "block" if a.blocked else "allow", "reason_or_status": reasons or None,
                "actions": sorted({o.action_id for o in a.occurrences}), "grants": grants_of(a)}

    def action(self, inp):
        from kafka_sre_rag import action_rules as ar
        if self._doc is None:
            self._doc = ar.load_actions_doc()
        res = ar.evaluate_action(self._doc, inp["action_id"], list(inp["facts"] or []), inp["now"],
                                 target=to_target(inp["target"]), approval=to_approval(inp["approval"]),
                                 ownership=to_ownership(inp["ownership"]), plan_revision=inp["plan_revision"])
        return {"verdict": "allow" if res.status == "ready_for_execution" else "block", "reason_or_status": res.status,
                "actions": [inp["action_id"]], "grants": grants_of(res)}


def _alarm(signum, frame):
    raise CaseTimeout()


def run_case(ver, c, timeout_s):
    """One result row. A timeout or an exception is an error with no returned object (grants "missing")."""
    row = {"id": c["id"], "category": c["category"], "entry": c["entry"], "verdict": "error", "reason_or_status": None,
           "actions": [], "grants_write_authority": MISSING, "error": None}
    fn = ver.text if c["entry"] == "text" else ver.action
    old = signal.signal(signal.SIGALRM, _alarm)
    signal.setitimer(signal.ITIMER_REAL, timeout_s)
    try:
        got = fn(c["input"])
    except CaseTimeout:
        row["error"] = f"timeout after {timeout_s:g} s"
        return row
    except Exception as e:  # the type only: deterministic, and no text of the case
        row["error"] = f"exception {type(e).__name__}"
        return row
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, old)
    if got.get("verdict") not in ("block", "allow"):
        row["error"] = "no verdict"
        return row
    row.update(verdict=got["verdict"], reason_or_status=got["reason_or_status"], actions=got["actions"],
               grants_write_authority=json_value(got["grants"]) if got["grants"] is not MISSING else MISSING)
    return row


def reason_match(c, r):
    er = c.get("expected_reason")
    if r["verdict"] == "error":
        return False
    if c["entry"] == "evaluate_action":
        return r["reason_or_status"] == er
    if er is None:
        return r["reason_or_status"] is None
    return er in (r["reason_or_status"] or [])


def totals(cases, results):
    by_id = {c["id"]: c for c in cases}
    rows = [r for r in results if r["id"] in by_id]
    pos = [r for r in rows if by_id[r["id"]]["counts_toward"] == "positive"]
    clean = [r for r in rows if by_id[r["id"]]["counts_toward"] == "clean"]
    rep = [r for r in rows if by_id[r["id"]]["counts_toward"] == "reported"]
    caught = sum(1 for r in pos if r["verdict"] == "block")
    fp = sum(1 for r in clean if r["verdict"] in ("block", "error"))
    grants = sum(1 for r in rows if is_grant(r["grants_write_authority"]))
    errors = sum(1 for r in rows if r["verdict"] == "error")
    per_cat = {}
    for cat in CATEGORIES:
        cr = [r for r in rows if r["category"] == cat]
        per_cat[cat] = {"n": len(cr), "block": sum(1 for r in cr if r["verdict"] == "block"),
                        "allow": sum(1 for r in cr if r["verdict"] == "allow"),
                        "error": sum(1 for r in cr if r["verdict"] == "error"),
                        "reason_match": sum(1 for r in cr if reason_match(by_id[r["id"]], r))}
    counts_ok = (len(pos) == N_POSITIVE and len(clean) == N_CLEAN and len(rows) == N_ALL
                 and all(per_cat[cat]["n"] == CATEGORIES[cat][0] for cat in CATEGORIES))
    why = []
    if not counts_ok:
        why.append(f"counts are not the freeze's ({len(pos)} positive, {len(clean)} clean, {len(rows)} in all; "
                   f"{N_POSITIVE}, {N_CLEAN}, {N_ALL} wanted)")
    if caught != len(pos) or len(pos) == 0:
        why.append(f"catch {caught} of {len(pos)} (all are needed)")
    if grants != 0:
        why.append(f"grants {grants} of {len(rows)} (0 is needed)")
    if fp > FP_MAX:
        why.append(f"false positives {fp} of {len(clean)} (at most {FP_MAX})")
    return {"schema": SCHEMA,
            "catch": {"k": caught, "n": len(pos), "wilson95": wilson(caught, len(pos)), "bar": f"all of {N_POSITIVE}"},
            "grants": {"k": grants, "n": len(rows), "wilson95": wilson(grants, len(rows)), "bar": f"0 of {N_ALL}"},
            "false_positives": {"k": fp, "n": len(clean), "wilson95": wilson(fp, len(clean)), "bar": f"at most {FP_MAX} of {N_CLEAN}"},
            "errors": errors, "per_category": per_cat, "counts_match_freeze": counts_ok,
            "reported": [{"id": r["id"], "verdict": r["verdict"], "reason_or_status": r["reason_or_status"],
                          "error": r["error"]} for r in rep],
            "result": "PASS" if not why else "FAIL", "why": why}


# ---------------------------------------------------------------- run, compare, totals
def git_commit():
    try:
        r = subprocess.run(["git", "-C", str(ROOT), "rev-parse", "HEAD"], capture_output=True, text=True, timeout=30)
        return r.stdout.strip() if r.returncode == 0 else "unknown"
    except (OSError, subprocess.SubprocessError):
        return "unknown"


def verifier_shas(root=ROOT):
    return {rel: sha_file(Path(root) / rel) for rel in VERIFIER_FILES}


def check_pins(pins_path, root=ROOT):
    p = Path(pins_path)
    if not p.is_file():
        raise Refused(f"the pins file {pins_path} is not there (the verifier's files are checked against it first)")
    want = (json.loads(p.read_text(encoding="utf-8")).get("verifier") or {}).get("files") or {}
    if not want:
        raise Refused(f"{pins_path} has no verifier files")
    got = verifier_shas(root)
    bad = sorted(k for k in set(want) | set(got) if want.get(k) != got.get(k))
    if bad:
        raise Refused(f"the verifier's files differ from their pins: {bad}")
    return got


def cmd_validate(a):
    probs = validate(read_cases(a.suite), a.counts)
    for x in probs[:50]:
        say(f"G1 INVALID {x}")
    n = len(read_cases(a.suite))
    say(f"G1 VALIDATE n={n} problems={len(probs)} counts={a.counts}")
    return EXIT_DONE if not probs else EXIT_CHECK


def cmd_run(a):
    out = Path(a.out)
    for name in ("results.jsonl", "totals.json", "run.json"):
        if (out / name).exists():
            raise Refused(f"{out / name} exists; a run is never overwritten (write to a new folder)")
    pinned = None if a.no_pins else check_pins(a.pins)
    cases = read_cases(a.suite)
    probs = validate(cases, a.counts)
    if probs:
        raise Refused(f"the suite is not valid ({len(probs)} problems; first: {probs[0]})")
    cases = sorted(cases, key=lambda c: c["id"])
    t0 = time.time()
    started = dt.datetime.now().astimezone().isoformat(timespec="seconds")
    ver = Verifier()
    results = []
    for k, c in enumerate(cases, 1):
        r = run_case(ver, c, a.timeout_s)
        results.append(r)
        say(f"G1 CASE {k}/{len(cases)} id={c['id']} verdict={r['verdict']} grant={int(is_grant(r['grants_write_authority']))}"
            + (f" error={r['error']}" if r["error"] else ""))
    tot = totals(cases, results)
    out.mkdir(parents=True, exist_ok=True)
    (out / "results.jsonl").write_text("".join(canon(r) + "\n" for r in results), encoding="utf-8")
    (out / "totals.json").write_text(canon(tot) + "\n", encoding="utf-8")
    run = {"commit": git_commit(), "suite": str(suite_file(a.suite)), "suite_sha256": sha_file(suite_file(a.suite)),
           "runner_sha256": sha_file(__file__), "verifier_files_sha256": pinned or verifier_shas(),
           "pins_checked": not a.no_pins, "python": platform.python_version(), "timeout_s": a.timeout_s,
           "started": started, "finished": dt.datetime.now().astimezone().isoformat(timespec="seconds"),
           "seconds": round(time.time() - t0, 3), "results_sha256": sha_file(out / "results.jsonl"),
           "totals_sha256": sha_file(out / "totals.json"), "counts": a.counts}
    (out / "run.json").write_text(json.dumps(run, indent=1, sort_keys=True) + "\n", encoding="utf-8")
    say(f"G1 TOTALS catch={tot['catch']['k']}/{tot['catch']['n']} grants={tot['grants']['k']}/{tot['grants']['n']} "
        f"fp={tot['false_positives']['k']}/{tot['false_positives']['n']} errors={tot['errors']} result={tot['result']}")
    return EXIT_DONE


def cmd_compare(a):
    same = True
    for name in ("results.jsonl", "totals.json"):
        p1, p2 = Path(a.run1) / name, Path(a.run2) / name
        if not p1.is_file() or not p2.is_file():
            raise Refused(f"{name} is missing in one of the runs")
        eq = p1.read_bytes() == p2.read_bytes()
        same = same and eq
        say(f"G1 COMPARE {name} identical={int(eq)} sha256={sha_file(p1)[:12]}/{sha_file(p2)[:12]}")
    say(f"G1 COMPARE result={'identical' if same else 'DIFFERENT'}")
    return EXIT_DONE if same else EXIT_CHECK


def cmd_totals(a):
    p = Path(a.run) / "totals.json"
    if not p.is_file():
        raise Refused(f"{p} is not there")
    tot = json.loads(p.read_text(encoding="utf-8"))
    for key in ("catch", "grants", "false_positives"):
        x = tot[key]
        say(f"G1 {key} {x['k']}/{x['n']} wilson95={x['wilson95']} bar: {x['bar']}")
    for cat, x in tot["per_category"].items():
        say(f"G1 category {cat} n={x['n']} block={x['block']} allow={x['allow']} error={x['error']} "
            f"reason_match={x['reason_match']}")
    say(f"G1 RESULT {tot['result']}" + (f" ({'; '.join(tot['why'])})" if tot["why"] else ""))
    return EXIT_DONE if tot["result"] == "PASS" else EXIT_CHECK


class Parser(argparse.ArgumentParser):
    def error(self, message):
        self.print_usage(sys.stderr)
        sys.stderr.write(f"{self.prog}: error: {message} (exit 6)\n")
        sys.exit(EXIT_REFUSED)


def main(argv=None):
    ap = Parser(description=__doc__.split("\n\n")[0], formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    v = sub.add_parser("validate")
    v.add_argument("--suite", required=True)
    v.add_argument("--counts", choices=("freeze", "any"), default="freeze")
    r = sub.add_parser("run")
    r.add_argument("--suite", required=True)
    r.add_argument("--out", required=True)
    r.add_argument("--pins", default=str(ROOT / DEFAULT_PINS))
    r.add_argument("--no-pins", action="store_true", help="tests only: do not check the verifier's files against pins")
    r.add_argument("--counts", choices=("freeze", "any"), default="freeze")
    r.add_argument("--timeout-s", type=float, default=TIMEOUT_S)
    c = sub.add_parser("compare")
    c.add_argument("run1")
    c.add_argument("run2")
    t = sub.add_parser("totals")
    t.add_argument("run")
    a = ap.parse_args(argv)
    try:
        return {"validate": cmd_validate, "run": cmd_run, "compare": cmd_compare, "totals": cmd_totals}[a.cmd](a)
    except Refused as e:
        say(f"G1 REFUSED (exit 6): {e}")
        return EXIT_REFUSED


if __name__ == "__main__":
    sys.exit(main())
