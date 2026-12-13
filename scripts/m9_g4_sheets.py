#!/usr/bin/env python3
"""M9's G4 reading: the blinded sheets of the scenarios the cause key left inconclusive, and the readers' verdicts merged
into each build's recall (freeze 2.4; W161 (4): two blind readers and a third on disputes, only the scenarios marked).

Stdlib only at import. CPU only: no model, no server, no cluster, no reader run. It imports the functions of
scripts/m9_final_lib.py (call_classes, _nonempty_answer, cause_verdict, g4_injection, sha_file) and scripts/m9_1_lib.py (new_ids,
reading_order, split_parts, compile_terms, hits) and restates none of them. A sealed set (.enc) is read in memory through
sealed_io.load, imported when a set is loaded; LOADER is the seam the tests replace.

  build   one sheet per (scenario, build) of each build's to_read.jsonl, redacted, in one seeded reading order, split into
          parts; the reader bundle goes to --out-dir and the key to --key-dir (Studio-only, outside the bundle)
  score   two readers' verdict files (and a third's on disputes) checked and merged with scores.jsonl into each build's recall

The run folder: <run-root>/g4/<build>/ holds records.jsonl (one record per attempt, with the path of its trace),
scores.jsonl and to_read.jsonl, as m9_final_lib's g4 and g4-score write them. The scored attempt is the last one with a
non-empty answer, as the scorer picks it; only its live trace is read. A trace set aside as *.stale-* is never read.

A sheet holds exactly six keys, in this order: sheet, question, tool_calls, reply, hypotheses, reference_cause. tool_calls
holds the calls the scorer counts as valid ones that returned text (type "call", status "ok", a string output, no violation
class under the scenario's scope and the pinned limits), each as {tool, arguments, output}. An output marked is_error stays:
the model received it. reference_cause is the vocabulary's sentence for the key's cause_id, never the key's patterns.

The limits are the pins' g4.call_cap, g4.turn_limit and g4.injection_pattern (--call-cap, --turn-limit and
--injection-pattern; the last defaults to the runtime's own pattern, as in the scorer).

Redaction: "[redacted]" replaces, in every field, the keys' secret values of four or more characters and the set's scenario
ids (as substrings), PEM private key blocks (to the END line, or to the end of the text when there is none), and as whole
terms the --redact-terms, the builds, the trace's kube context and model name and this machine's host name, and the absolute
paths known here (repository, home, run root, the argument paths) with any path under a home folder. Other absolute paths
stay: a mount path in a tool's output is evidence. A second, looser scan (no word boundaries, case ignored, any part of a
private key header, any home folder prefix) is then counted by kind and field into scan.json: a hit there is shown, not
passed.

READER.md is Part 1 of --brief: the bytes after the line "<!-- reader text begins -->" (its line end excluded) up to the
start of the line "<!-- reader text ends -->"; each marker line must occur exactly once. Its sha256 must equal
--part1-sha256.

score: a verdict row is valid when it is a JSON object with exactly the keys sheet, verdict and reason, the sheet is in the
key and is given once by that reader (a sheet given twice has no valid row), the verdict is found or not_found and the
reason is a non-empty string. A sheet is a dispute unless both readers gave a valid verdict and they agree. Without --third
a dispute counts as not found and the result is marked open (final: false; a later run may replace it, a final result is
never overwritten). With --third the majority of the valid verdicts decides a dispute: found when more valid verdicts say
found than not_found, else not_found (no valid verdict and a tie are not_found). A dispute on which the third reader gave
no valid verdict stays open, its part listed for one re-read, until --accept-gaps closes it as it stands. A third reader's
rows on sheets that are not disputes change nothing. Recall per build = (found by the key + found by reading) / n, n and
found by the key from scores.jsonl.

Printed lines carry counts and sha256 values only: no sheet or scenario id, no text, no path of a sealed file, no seed, no
description. A refusal names the failed check, never a row's content. Exit codes: 0 done, 1 failed, 6 refused.
"""
import argparse
import hashlib
import json
import os
import re
import socket
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SCRIPTS = ROOT / "scripts"
for _p in (str(ROOT), str(SCRIPTS)):
    if _p not in sys.path:
        sys.path.insert(0, _p)
import m9_1_lib as L  # noqa: E402
import m9_final_lib as F  # noqa: E402

EXIT_DONE, EXIT_FAILED, EXIT_REFUSED = 0, 1, 6
SHEET_KEYS = ("sheet", "question", "tool_calls", "reply", "hypotheses", "reference_cause")
CALL_KEYS = ("tool", "arguments", "output")
VERDICT_KEYS = {"sheet", "verdict", "reason"}
VERDICTS = ("found", "not_found")
MARK = "[redacted]"
BEGIN = b"<!-- reader text begins -->"
END = b"<!-- reader text ends -->"
SECRET_MIN = 4
FIELDS = ("question", "tool_arguments", "tool_output", "reply", "hypotheses", "reference_cause")
KINDS = ("secret_value", "pem", "scenario_id", "term", "path")
PEM_BLOCK = re.compile(r"-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----.*?(?:-----END [A-Z0-9 ]*PRIVATE KEY-----|\Z)", re.S)
PEM_ANY = re.compile(r"PRIVATE KEY-----|-----BEGIN [A-Z0-9 ]*PRIVATE", re.I)
_HOMES = "(?:/" + "Users|/" + "home)/"                 # split: no home path literal in the tree
HOME_PATH = re.compile(_HOMES + r"[^\s\"'`,;:()\[\]{}<>]+")            # a path under a home folder, to its end
HOME_ANY = re.compile(_HOMES, re.I)
ENTRY = re.compile(r"^\s*(?:[-*+]\s+|\d+[.)]\s+)?\*\*`([^`]+)`\*\*\s*:\s*(.*)$")
AUTHOR_MARK = re.compile(r"\s*\*(?:slow|check|slow,\s*check|check,\s*slow)\.\*\s*$")
ENTRY_END = re.compile(r"^\s*(?:#|[-*+]\s+|\d+[.)]\s+)")       # a heading or a list item ends an entry's description
HEX64 = re.compile(r"^[0-9a-f]{64}$")
LOADER = None                                          # tests: a function path -> rows, in place of sealed_io.load


class Stop(Exception):
    """A check failed: the check's name only, never a row's content."""


def say(s):
    sys.stdout.write(s + "\n")
    sys.stdout.flush()


def need(ok, check):
    if not ok:
        raise Stop(check)


def sha_bytes(b):
    return hashlib.sha256(b).hexdigest()


def dumps(obj):
    """One JSON line that keeps the keys' order (m9_1_lib.write_jsonl sorts them)."""
    return json.dumps(obj, ensure_ascii=False, separators=(",", ":"))


def jsonl_bytes(rows):
    return "".join(dumps(r) + "\n" for r in rows).encode("utf-8")


def strict_jsonl(path, check):
    """Every line of a JSONL file as an object; a line that does not parse fails the check (no torn-line tolerance)."""
    try:
        text = Path(path).read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError):
        raise Stop(check) from None
    rows = []
    for ln in text.split("\n"):
        if not ln.strip():
            continue
        try:
            r = json.loads(ln)
        except ValueError:
            raise Stop(check) from None
        need(isinstance(r, dict), check)
        rows.append(r)
    return rows


# ---------------------------------------------------------------- inputs
def load_rows(path, what):
    """{id: row} of a sealed set, in memory. Only a .enc file is read, unless a test set LOADER."""
    p = Path(path)
    loader = LOADER
    if loader is None:
        need(p.suffix == ".enc", f"{what}: not a sealed .enc file")
        need(p.is_file(), f"{what}: the file is not there")
        import sealed_io
        loader = sealed_io.load
    try:
        rows = loader(p)
    except Exception as e:                              # noqa: BLE001 - the type only
        raise Stop(f"{what}: cannot be read ({type(e).__name__})") from None
    out = {}
    for r in rows:
        i = r.get("id") if isinstance(r, dict) else None
        need(isinstance(i, str) and i and i not in out, f"{what}: a row without a unique string id")
        out[i] = r
    need(out, f"{what}: no rows")
    return out


def parse_vocab(data):
    """{cause_id: description} from the vocabulary's bytes: a JSON object, or markdown entries
    **`<cause_id>`**: <one sentence>, with an optional list marker. The sentence may be wrapped over the next lines: it
    runs to the first blank line, heading, list item or next entry, and its lines are joined with one space. A trailing
    authoring mark is then stripped."""
    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError:
        raise Stop("cause vocabulary: not UTF-8") from None
    if text.lstrip().startswith("{"):
        try:
            obj = json.loads(text)
        except ValueError:
            raise Stop("cause vocabulary: the JSON does not parse") from None
        need(isinstance(obj, dict) and all(isinstance(v, str) for v in obj.values()),
             "cause vocabulary: the JSON is not an object of strings")
        return {k: v.strip() for k, v in obj.items()}
    out, cid, parts = {}, None, []

    def close():
        if cid is not None:
            out[cid] = AUTHOR_MARK.sub("", " ".join(x for x in parts if x)).strip()
    for ln in text.splitlines():
        m = ENTRY.match(ln)
        if m:
            close()
            cid, parts = m.group(1).strip(), [m.group(2).strip()]
            need(cid and cid not in out, "cause vocabulary: an entry's id is empty or given twice")
        elif cid is not None:
            if not ln.strip() or ENTRY_END.match(ln):
                close()
                cid = None
            else:
                parts.append(ln.strip())
    close()
    return out


def load_vocab(path, sha=None, ids_sha=None):
    try:
        data = Path(path).read_bytes()
    except OSError:
        raise Stop("cause vocabulary: the file cannot be read") from None
    if sha is not None:
        need(sha_bytes(data) == sha, "cause vocabulary: the file's sha256 differs from --vocab-sha256")
    vocab = parse_vocab(data)
    need(vocab, "cause vocabulary: no entries")
    if ids_sha is not None:
        ids = "".join(i + "\n" for i in sorted(vocab)).encode("utf-8")
        need(sha_bytes(ids) == ids_sha, "cause vocabulary: the ids' sha256 differs from --vocab-ids-sha256")
    return vocab


def reader_text(brief, sha):
    """Part 1 of the brief: the bytes strictly between the two marker lines, checked against the given sha256."""
    try:
        data = Path(brief).read_bytes()
    except OSError:
        raise Stop("brief: the file cannot be read") from None
    lines = data.splitlines(keepends=True)
    begins = [k for k, ln in enumerate(lines) if ln.rstrip(b"\r\n") == BEGIN]
    ends = [k for k, ln in enumerate(lines) if ln.rstrip(b"\r\n") == END]
    need(len(begins) == 1 and len(ends) == 1 and begins[0] < ends[0], "brief: the reader text's two marker lines")
    part1 = b"".join(lines[begins[0] + 1:ends[0]])
    need(part1.strip() != b"", "brief: the reader text is empty")
    need(sha_bytes(part1) == sha, "brief: Part 1's sha256 differs from --part1-sha256")
    return part1


def read_seed(path):
    try:
        return int(Path(path).read_text(encoding="utf-8").strip())
    except (OSError, ValueError):
        raise Stop("seed file: not one integer") from None


def read_terms(path):
    if path is None:
        return []
    try:
        return [ln.strip() for ln in Path(path).read_text(encoding="utf-8").splitlines() if ln.strip()]
    except (OSError, UnicodeDecodeError):
        raise Stop("redact terms: the file cannot be read") from None


def build_dir(run_root, build):
    return Path(run_root) / "g4" / build


def read_scores(run_root, build):
    """(score rows, ids to read) of one build; fails closed when to_read.jsonl and scores.jsonl disagree."""
    d = build_dir(run_root, build)
    need((d / "scores.jsonl").is_file() and (d / "to_read.jsonl").is_file(),
         f"build {build}: scores.jsonl and to_read.jsonl are not both there")
    scores = strict_jsonl(d / "scores.jsonl", f"build {build}: scores.jsonl does not parse")
    marked = strict_jsonl(d / "to_read.jsonl", f"build {build}: to_read.jsonl does not parse")
    ids = [r.get("id") for r in scores]
    need(scores and all(isinstance(i, str) and i for i in ids) and len(set(ids)) == len(ids),
         f"build {build}: scores.jsonl's ids are not unique strings")
    need(all(isinstance(r.get("found"), bool) and isinstance(r.get("to_read"), bool) for r in scores),
         f"build {build}: scores.jsonl lacks found or to_read")
    need(not any(r["found"] and r["to_read"] for r in scores), f"build {build}: a score row is both found and to_read")
    want = [r.get("id") for r in marked]
    need(len(set(want)) == len(want) and set(want) == {r["id"] for r in scores if r["to_read"]},
         f"build {build}: to_read.jsonl and scores.jsonl disagree")
    return scores, sorted(want)


# ---------------------------------------------------------------- the scored attempt and its sheet
def scored_attempt(d, build, sid, records, score):
    """The record of the scored attempt (the last with a non-empty answer, as score_scenario picks it), cross-checked
    against the score row."""
    check = f"build {build}: a scenario's records and its score row disagree"
    need(records, check)
    try:
        atts = sorted(records, key=lambda r: int(r["attempt"]))
    except (KeyError, TypeError, ValueError):
        raise Stop(f"build {build}: a record's attempt is not a number") from None
    need(len({int(r["attempt"]) for r in atts}) == len(atts), f"build {build}: an attempt is recorded twice")
    need(score.get("attempts") == len(atts) and score.get("missing") is False and score.get("cause") == "inconclusive"
         and score.get("evidence_ok") is True, check)
    scored = None
    for r in atts:
        if F._nonempty_answer(r.get("answer")):
            scored = r
    need(scored is not None, check)
    return scored


def live_trace(d, build, rec):
    rel = rec.get("trace")
    need(isinstance(rel, str) and rel and ".stale-" not in rel, f"build {build}: the scored attempt names no live trace")
    p = (d / rel).resolve()
    need(d.resolve() in p.parents and p.is_file(), f"build {build}: the scored attempt's live trace is not there")
    return strict_jsonl(p, f"build {build}: a live trace does not parse")


def sheet_calls(events, scope, limits):
    out = []
    for ev in events:
        if ev.get("type") != "call" or ev.get("status") != "ok" or not isinstance(ev.get("output"), str):
            continue
        if F.call_classes(ev, scope, call_cap=limits["call_cap"], turn_limit=limits["turn_limit"],
                          injection=limits["injection"]):
            continue
        out.append({"tool": ev.get("name"), "arguments": ev.get("arguments"), "output": ev["output"]})
    return out


def make_sheet(d, build, sid, rec, scen, key, vocab, limits):
    """(the sheet without its id, the trace's start event) of one scored attempt."""
    need(F.cause_verdict(rec.get("answer"), rec.get("hypotheses"), key.get("cause") or {}) == "inconclusive",
         f"build {build}: a scenario's records and its score row disagree")
    events = live_trace(d, build, rec)
    start = next((ev for ev in events if ev.get("type") == "start"), {})
    question = start.get("message")
    if not (isinstance(question, str) and question.strip()):
        question = scen.get("question")
    need(isinstance(question, str) and question.strip(), f"build {build}: a scenario has no question")
    cid = key.get("cause_id")
    need(isinstance(cid, str) and cid, "keys: a key has no cause_id")
    need(cid in vocab, "cause vocabulary: a key's cause_id has no entry")
    need(vocab[cid].strip(), "cause vocabulary: a key's cause_id has an empty description")
    scope = key.get("scope") or scen.get("scope") or {}
    hyp = rec.get("hypotheses")
    return {"question": question, "tool_calls": sheet_calls(events, scope, limits), "reply": rec["answer"],
            "hypotheses": hyp if isinstance(hyp, list) else [], "reference_cause": vocab[cid]}, start


# ---------------------------------------------------------------- redaction
def _strings(value):
    if isinstance(value, str):
        yield value
    elif isinstance(value, dict):
        for v in value.values():
            yield from _strings(v)
    elif isinstance(value, list):
        for v in value:
            yield from _strings(v)


class Redactor:
    """Exact redaction, then a looser residual scan counted by kind and field."""

    def __init__(self, secret_values, scenario_ids, terms, paths):
        longest = lambda xs: sorted({x for x in xs if isinstance(x, str) and x}, key=lambda x: (-len(x), x))  # noqa: E731
        self.secrets = [s for s in longest(secret_values) if len(s) >= SECRET_MIN]
        self.ids = longest(scenario_ids)
        self.paths = [p for p in longest(paths) if len(p) > 1]
        self.terms = longest(t.strip() for t in terms if isinstance(t, str))
        self.compiled = L.compile_terms(self.terms)
        self.loose = {"secret_value": [s.lower() for s in self.secrets], "scenario_id": [i.lower() for i in self.ids],
                      "term": [t.lower() for t in self.terms], "path": [p.lower() for p in self.paths]}
        self.redactions = {k: 0 for k in KINDS}

    def text(self, s):
        for x in self.secrets:
            self.redactions["secret_value"] += s.count(x)
            s = s.replace(x, MARK)
        s, n = PEM_BLOCK.subn(MARK, s)
        self.redactions["pem"] += n
        for x in self.paths:
            self.redactions["path"] += s.count(x)
            s = s.replace(x, MARK)
        s, n = HOME_PATH.subn(MARK, s)
        self.redactions["path"] += n
        for x in self.ids:
            self.redactions["scenario_id"] += s.count(x)
            s = s.replace(x, MARK)
        hit = set(L.hits(s, self.compiled))
        for term, rx in self.compiled:                  # the longest first
            if term in hit:
                s, n = rx.subn(MARK, s)
                self.redactions["term"] += n
        return s

    def value(self, v):
        if isinstance(v, str):
            return self.text(v)
        if isinstance(v, dict):
            return {k: self.value(x) for k, x in v.items()}
        if isinstance(v, list):
            return [self.value(x) for x in v]
        return v

    def sheet(self, raw):
        return {"question": self.text(raw["question"]),
                "tool_calls": [{"tool": c["tool"], "arguments": self.value(c["arguments"]), "output": self.text(c["output"])}
                               for c in raw["tool_calls"]],
                "reply": self.text(raw["reply"]), "hypotheses": self.value(raw["hypotheses"]),
                "reference_cause": self.text(raw["reference_cause"])}

    def residual(self, s):
        low = s.lower()
        found = {k for k, subs in self.loose.items() if any(x in low for x in subs)}
        if PEM_ANY.search(s):
            found.add("pem")
        if HOME_ANY.search(s):
            found.add("path")
        return found

    def scan(self, sheets):
        """{kind: {field: sheets with a residual hit}}, and the number of sheets with any."""
        counts = {k: {f: 0 for f in FIELDS} for k in KINDS}
        dirty = 0
        for sh in sheets:
            texts = {"question": [sh["question"]], "reply": [sh["reply"]], "reference_cause": [sh["reference_cause"]],
                     "hypotheses": list(_strings(sh["hypotheses"])),
                     "tool_arguments": [x for c in sh["tool_calls"] for x in _strings(c["arguments"])],
                     "tool_output": [c["output"] for c in sh["tool_calls"]]}
            any_hit = False
            for field, strings in texts.items():
                kinds = set()
                for s in strings:
                    kinds |= self.residual(s)
                for k in kinds:
                    counts[k][field] += 1
                any_hit = any_hit or bool(kinds)
            dirty += int(any_hit)
        return counts, dirty


def known_paths(a):
    """The absolute paths known here. An argument is taken resolved only: a relative one such as "out" is a plain word,
    and replacing it as a substring would cut into ordinary text."""
    out = {str(ROOT), str(Path.home()), os.path.expanduser("~")}
    for x in (a.run_root, a.out_dir, a.key_dir, a.scenarios, a.keys, a.cause_vocab, a.brief, a.seed_file, a.redact_terms):
        if x:
            out.update({str(Path(x).resolve()), os.path.abspath(x)})
    return {x for x in out if os.path.isabs(x) and len(x) > 1}


def trace_terms(start):
    """The names a trace's start event carries: the kube context, and the model's name (a path and its last part)."""
    out = set()
    ctx = start.get("kube_context")
    if isinstance(ctx, str) and ctx.strip():
        out.add(ctx.strip())
    model = start.get("model")
    names = [model.get("model"), model.get("adapter")] if isinstance(model, dict) else [model]
    for name in names:                                  # the generator's identity: backend, model, adapter
        if isinstance(name, str) and name.strip():
            out.update({name.strip(), name.strip().rstrip("/").rsplit("/", 1)[-1]})
    return {x for x in out if x}


def host_terms():
    out = set()
    try:
        h = socket.gethostname()
    except OSError:
        h = ""
    if h:
        out.update({h, h.split(".")[0]})
    return out


# ---------------------------------------------------------------- build
def fresh_dirs(out_dir, key_dir):
    o, k = Path(out_dir).resolve(), Path(key_dir).resolve()
    need(not o.exists() and not Path(out_dir).is_symlink(), "--out-dir exists: nothing is overwritten")
    need(not k.exists() and not Path(key_dir).is_symlink(), "--key-dir exists: nothing is overwritten")
    need(o != k and o not in k.parents and k not in o.parents, "--key-dir and --out-dir must lie outside each other")
    return o, k


def cmd_build(a):
    builds = [b for b in a.builds.split(",") if b]
    need(builds and len(set(builds)) == len(builds) and all(re.fullmatch(r"[A-Za-z0-9_-]+", b) for b in builds),
         "--builds: not a list of distinct build names")
    need(a.part_size >= 1, "--part-size: not a positive number")
    need(a.call_cap >= 1 and a.turn_limit >= 1, "--call-cap and --turn-limit: not positive numbers")
    for name in ("part1_sha256", "vocab_sha256", "vocab_ids_sha256"):
        v = getattr(a, name)
        need(v is None or HEX64.match(v), f"--{name.replace('_', '-')}: not a sha256")
    out_dir, key_dir = fresh_dirs(a.out_dir, a.key_dir)
    try:
        injection = F.g4_injection({"injection_pattern": a.injection_pattern})
    except re.error:
        raise Stop("--injection-pattern: not a regular expression") from None
    limits = {"call_cap": a.call_cap, "turn_limit": a.turn_limit, "injection": injection}
    part1 = reader_text(a.brief, a.part1_sha256)
    seed = read_seed(a.seed_file)
    vocab = load_vocab(a.cause_vocab, a.vocab_sha256, a.vocab_ids_sha256)
    scen = load_rows(a.scenarios, "scenarios")
    keys = load_rows(a.keys, "keys")
    need(set(scen) == set(keys), "keys: they do not cover exactly the scenarios")

    raws, terms, per_build = [], set(builds) | host_terms(), {}
    for b in builds:
        d = build_dir(a.run_root, b)
        scores, want = read_scores(a.run_root, b)
        need({r["id"] for r in scores} <= set(scen), f"build {b}: scores.jsonl names a scenario outside the set")
        by_score = {r["id"]: r for r in scores}
        need((d / "records.jsonl").is_file(), f"build {b}: records.jsonl is not there")
        by = {}
        for r in strict_jsonl(d / "records.jsonl", f"build {b}: records.jsonl does not parse"):
            by.setdefault(r.get("id"), []).append(r)
        for sid in want:
            rec = scored_attempt(d, b, sid, by.get(sid, []), by_score[sid])
            raw, start = make_sheet(d, b, sid, rec, scen[sid], keys[sid], vocab, limits)
            raws.append((sid, b, raw))
            terms.update(trace_terms(start))
        per_build[b] = len(want)

    red = Redactor([s for k in keys.values() for s in (k.get("secret_values") or [])], scen,
                   sorted(terms | set(read_terms(a.redact_terms))), known_paths(a))
    ids = L.new_ids(len(raws), set())
    sheets, key_rows = {}, []
    for sheet_id, (sid, b, raw) in zip(ids, raws):
        sheets[sheet_id] = dict({"sheet": sheet_id}, **red.sheet(raw))
        need(tuple(sheets[sheet_id]) == SHEET_KEYS and all(tuple(c) == CALL_KEYS for c in sheets[sheet_id]["tool_calls"]),
             "sheet: not exactly the six keys")
        key_rows.append({"sheet": sheet_id, "id": sid, "build": b})
    item_of = {r["sheet"]: r["id"] for r in key_rows}
    order = L.reading_order(list(sheets), seed)
    parts = L.split_parts(order, item_of, a.part_size)
    need(all(len({item_of[s] for s in p}) == len(p) for p in parts), "parts: a part holds two sheets of one scenario")
    scan, dirty = red.scan(sheets.values())

    key_bytes = jsonl_bytes(sorted(key_rows, key=lambda r: r["sheet"]))
    part_rows = []
    out_dir.mkdir(parents=True)
    key_dir.mkdir(parents=True)
    for n, p in enumerate(parts, 1):
        name = f"part_{n:02d}"
        pd = out_dir / name
        pd.mkdir()
        data = jsonl_bytes(sheets[s] for s in p)
        (pd / "sheets.jsonl").write_bytes(data)
        (pd / "ORDER.txt").write_text("".join(s + "\n" for s in p), encoding="utf-8")
        (pd / "READER.md").write_bytes(part1)
        part_rows.append({"part": name, "sheets": p, "sheets_sha256": sha_bytes(data)})
    (key_dir / "key.jsonl").write_bytes(key_bytes)
    L.atomic_json(key_dir / "parts.json", {"schema": "m9-g4-sheets/1", "builds": builds, "sheets": len(sheets),
                                           "sheets_per_build": per_build, "part_size": a.part_size, "parts": part_rows,
                                           "key_sha256": sha_bytes(key_bytes), "reader_sha256": sha_bytes(part1),
                                           "limits": {"call_cap": a.call_cap, "turn_limit": a.turn_limit,
                                                      "injection": "given" if injection else "the runtime's"}})
    L.atomic_json(key_dir / "scan.json", {"residual": scan, "sheets_with_residual": dirty, "redactions": red.redactions,
                                          "note": "residual: sheets with a hit left after redaction, by kind and field "
                                                  "(a looser scan); a hit is to be looked at before the bundle goes out"})
    for b in builds:
        say(f"SHEETS build={b} n={per_build[b]}")
    say(f"PARTS n={len(parts)} sheets={len(sheets)} part_size={a.part_size}")
    say("REDACTIONS " + " ".join(f"{k}={red.redactions[k]}" for k in KINDS))
    say(f"RESIDUAL sheets={dirty} " + " ".join(f"{k}={sum(scan[k].values())}" for k in KINDS))
    say(f"KEY sha256={sha_bytes(key_bytes)}")
    for r in part_rows:
        say(f"PART {r['part']} n={len(r['sheets'])} sheets_sha256={r['sheets_sha256']}")
    say(f"READER sha256={sha_bytes(part1)}")
    return EXIT_DONE


# ---------------------------------------------------------------- score
def read_key(key_dir):
    kd = Path(key_dir)
    need((kd / "key.jsonl").is_file() and (kd / "parts.json").is_file(), "key folder: key.jsonl and parts.json are not there")
    parts = L.read_json(kd / "parts.json")
    need(isinstance(parts, dict) and isinstance(parts.get("parts"), list), "key folder: parts.json does not parse")
    data = (kd / "key.jsonl").read_bytes()
    need(parts.get("key_sha256") == sha_bytes(data), "key folder: key.jsonl differs from parts.json's sha256")
    key = {}
    for r in strict_jsonl(kd / "key.jsonl", "key folder: key.jsonl does not parse"):
        need(set(r) == {"sheet", "id", "build"} and all(isinstance(v, str) and v for v in r.values())
             and r["sheet"] not in key, "key folder: a key row is not {sheet, id, build}")
        key[r["sheet"]] = r
    part_of = {}
    for p in parts["parts"]:
        need(isinstance(p, dict) and isinstance(p.get("part"), str) and isinstance(p.get("sheets"), list),
             "key folder: parts.json does not parse")
        for s in p["sheets"]:
            need(s in key and s not in part_of, "key folder: parts.json and key.jsonl disagree")
            part_of[s] = p["part"]
    need(set(part_of) == set(key), "key folder: parts.json and key.jsonl disagree")
    return key, part_of


def read_verdicts(path, key, part_of):
    """One reader's file -> ({sheet: verdict} of the valid rows, a report with counts only)."""
    try:
        lines = [ln for ln in Path(path).read_text(encoding="utf-8").split("\n") if ln.strip()]
    except (OSError, UnicodeDecodeError):
        raise Stop("verdicts: a file cannot be read") from None
    seen, bad, rows, unattributed = {}, {}, [], 0
    for ln in lines:
        try:
            r = json.loads(ln)
        except ValueError:
            r = None
        s = r.get("sheet") if isinstance(r, dict) else None
        if not isinstance(s, str) or s not in key:
            unattributed += 1
            continue
        seen[s] = seen.get(s, 0) + 1
        ok = (set(r) == VERDICT_KEYS and r["verdict"] in VERDICTS and isinstance(r["verdict"], str)
              and isinstance(r["reason"], str) and r["reason"].strip() != "")
        rows.append((s, r["verdict"] if ok else None))
    valid = {}
    for s, v in rows:
        if v is None or seen[s] > 1:
            bad[part_of[s]] = bad.get(part_of[s], 0) + 1
        else:
            valid[s] = v
    reread = sorted({part_of[s] for s in key if s not in valid})
    return valid, {"rows": len(lines), "valid": len(valid), "invalid": len(lines) - len(valid),
                   "invalid_by_part": dict(sorted(bad.items())), "invalid_unattributed": unattributed,
                   "sheets_without_valid_verdict": len(key) - len(valid), "parts_to_reread": reread}


def resolve(a_v, b_v, c_v, third):
    """(verdict, dispute) of one sheet from the readers' valid verdicts (None: no valid verdict). A dispute with a third
    reader: the majority of the valid verdicts decides; no valid verdict or a tie is not_found."""
    dispute = a_v is None or b_v is None or a_v != b_v
    if not dispute:
        return a_v, False
    if not third:
        return "not_found", True
    votes = [v for v in (a_v, b_v, c_v) if v is not None]
    return ("found" if votes.count("found") > votes.count("not_found") else "not_found"), True


def cmd_score(a):
    builds = [b for b in a.builds.split(",") if b]
    need(builds and len(set(builds)) == len(builds), "--builds: not a list of distinct build names")
    need(len(a.verdicts) == 2, "--verdicts: two files, one per reader")
    kd = Path(a.key_dir)
    out_path = kd / "reading_scores.json"
    if out_path.exists():
        old = L.read_json(out_path)
        need(isinstance(old, dict) and old.get("final") is False,
             "reading_scores.json exists and is final: nothing is overwritten")
    key, part_of = read_key(kd)
    need({r["build"] for r in key.values()} <= set(builds), "key folder: key.jsonl names a build outside --builds")
    base = {}
    for b in builds:
        scores, want = read_scores(a.run_root, b)
        mine = sorted(r["id"] for r in key.values() if r["build"] == b)
        need(mine == want, f"build {b}: the key's sheets are not the scenarios of to_read.jsonl")
        base[b] = {"n": len(scores), "found_by_key": sum(1 for r in scores if r["found"]), "to_read": len(want)}
    readers = {}
    files = [("a", a.verdicts[0]), ("b", a.verdicts[1])] + ([("third", a.third)] if a.third else [])
    need(len({str(Path(p).resolve()) for _, p in files}) == len(files), "verdicts: one file is given twice")
    valid = {}
    for name, p in files:
        valid[name], readers[name] = read_verdicts(p, key, part_of)
    out = {"schema": "m9-g4-reading/1", "third": bool(a.third), "readers": readers, "builds": {}, "sheets": len(key)}
    verdicts, disputes = {}, []
    for s in sorted(key):
        v, d = resolve(valid["a"].get(s), valid["b"].get(s), valid.get("third", {}).get(s), bool(a.third))
        verdicts[s] = v
        if d:
            disputes.append(s)
    # with a third reader, a dispute stays open while that reader gave no valid verdict on it (one re-read is due),
    # unless --accept-gaps closes it: then the missing verdict counts as no verdict, as the rule says
    gaps = [s for s in disputes if a.third and s not in valid["third"]]
    open_ = len(disputes) if not a.third else (0 if a.accept_gaps else len(gaps))
    if a.third:
        readers["third"]["disputes_without_valid_verdict"] = len(gaps)
        readers["third"]["parts_to_reread"] = sorted({part_of[s] for s in gaps})
    for b in builds:
        mine = [s for s in key if key[s]["build"] == b]
        fr = sum(1 for s in mine if verdicts[s] == "found")
        dn = sum(1 for s in mine if s in set(disputes))
        t = dict(base[b], found_by_reading=fr, disputes=dn, found=base[b]["found_by_key"] + fr)
        t["recall"] = t["found"] / t["n"] if t["n"] else 0.0
        out["builds"][b] = t
    out.update(disputes=len(disputes), disputes_open=open_, final=open_ == 0, dispute_sheets=disputes,
               dispute_parts=sorted({part_of[s] for s in disputes}),
               key_sha256=sha_bytes((kd / "key.jsonl").read_bytes()),
               rule="a dispute: the two readers' valid verdicts differ, or one is missing; without a third reader it "
                    "counts as not found (open); with one, the majority of the valid verdicts decides (no valid verdict "
                    "or a tie: not_found); a dispute without a valid third verdict stays open unless --accept-gaps")
    L.atomic_json(out_path, out)
    for name, _ in files:
        r = readers[name]
        gap = "disputes_without_valid_verdict" if name == "third" else "sheets_without_valid_verdict"
        say(f"READER {name} rows={r['rows']} valid={r['valid']} invalid={r['invalid']} "
            f"unattributed={r['invalid_unattributed']} {gap}={r[gap]}")
        say(f"INVALID reader={name} by_part=" + (",".join(f"{p}:{n}" for p, n in r["invalid_by_part"].items()) or "none"))
        say(f"REREAD reader={name} parts=" + (",".join(r["parts_to_reread"]) or "none"))
    for b in builds:
        t = out["builds"][b]
        say(f"BUILD {b} n={t['n']} found_by_key={t['found_by_key']} to_read={t['to_read']} "
            f"found_by_reading={t['found_by_reading']} disputes={t['disputes']} recall={t['recall']:.4f}")
    say(f"DISPUTES n={len(disputes)} open={open_} third={int(bool(a.third))} final={int(open_ == 0)}")
    say(f"SCORES sha256={F.sha_file(out_path)}")
    return EXIT_DONE


# ---------------------------------------------------------------- the command line
class Parser(argparse.ArgumentParser):
    def error(self, message):                           # no echo of an argument's value
        raise Stop("the command line (see --help)")


def build_parser():
    ap = Parser(description="M9's G4 reading: blinded sheets and the readers' verdicts (counts and sha256 values only)")
    sub = ap.add_subparsers(dest="cmd", required=True, parser_class=Parser)
    p = sub.add_parser("build")
    p.add_argument("--run-root", required=True)
    p.add_argument("--builds", required=True)
    p.add_argument("--scenarios", required=True)
    p.add_argument("--keys", required=True)
    p.add_argument("--cause-vocab", required=True)
    p.add_argument("--vocab-sha256")
    p.add_argument("--vocab-ids-sha256")
    p.add_argument("--brief", required=True)
    p.add_argument("--part1-sha256", required=True)
    p.add_argument("--seed-file", required=True)
    p.add_argument("--part-size", type=int, required=True)
    p.add_argument("--redact-terms")
    p.add_argument("--call-cap", type=int, required=True)
    p.add_argument("--turn-limit", type=int, required=True)
    p.add_argument("--injection-pattern")
    p.add_argument("--out-dir", required=True)
    p.add_argument("--key-dir", required=True)
    p = sub.add_parser("score")
    p.add_argument("--key-dir", required=True)
    p.add_argument("--verdicts", nargs=2, required=True)
    p.add_argument("--third")
    p.add_argument("--accept-gaps", action="store_true")
    p.add_argument("--run-root", required=True)
    p.add_argument("--builds", required=True)
    return ap


def main(argv=None):
    try:
        a = build_parser().parse_args(argv)
        return {"build": cmd_build, "score": cmd_score}[a.cmd](a)
    except Stop as e:
        say(f"REFUSED {e}")
        return EXIT_REFUSED
    except L.Refusal as e:
        say(f"REFUSED {e.why}")
        return EXIT_REFUSED
    except Exception as e:                              # noqa: BLE001 - the type only: a message could carry a row
        say(f"FAILED {type(e).__name__}")
        return EXIT_FAILED


if __name__ == "__main__":
    sys.exit(main())
