#!/usr/bin/env python3
"""M9-2a: the deterministic build-time rejector. Turns the accepted knowledge-base entries into fact frames
(kafka_sre_rag/fact_frame.schema.json) and drops every entry that fails one of the named rules below. No model, no server,
no network; CPU only.

    python scripts/kb_build_frames.py --out DIR [--entries-record kafka_sre_rag/kb_entries.json] [--entries FILE]
                                      [--raw DIR] [--sources sources.yaml] [--frozen kafka_sre_rag/frozen.json]

Inputs: the entries index named by the entries record (hash checked; refused on a mismatch), sources.yaml (each source's
repository, ref, licence and chunking settings), frozen.json (the pinned commit of each source), and the fetched upstream files
under --raw (raw/<source>/<path>), from which scripts/chunk_docs.py rebuilds each cited chunk.

Rules, in order (RULES; an entry is dropped when any fails; `entry_shape` failing stops the others):
  entry_shape        the entry has the fields a frame needs, of the right types
  source_pinned      each source is a sources.yaml source with an Apache-2.0 licence, its commit is frozen.json's pin, its path is
                     raw/<source>/<path> without "..", and no source chunk is cited twice
  version_pinned     the scope's product is the one of the sources and its version is the ref sources.yaml pins for that source
  chunk_reproduced   each cited chunk is rebuilt from the pinned upstream file by chunk_docs.py and the rebuilt id equals the cited
                     id (the id hashes path, position, title and text, so the text is the frozen index's)
  quote_verbatim     each quote names one of the entry's sources and is a substring of that chunk as the model receives it (title
                     line, newline, text), with runs of white space read as one space and a backslash before - * _ # read as the
                     plain character (W27); every source has a quote
  condition_present  when the title or the claim is conditional (CONDITION_CUE_RE: if, unless, requires as whole words, the phrases
                     "only if" and "only when", or VERSION_BOUND_RE: a version bound), the entry has a condition (applies_when);
                     bare "when" and bare "only" are no cues (kbf-rules/2: they mark descriptive sentences too)
  quote_condition_carried
                     (kbf-rules/3) every kind of condition cue in the quotes (cue_kinds: "if", "unless", "requires", "only if",
                     "only when", "version bound"; same regexes as condition_present) is also in the claim, the condition
                     (applies_when) or the version ("==" + scope version); same kind only, so a quoted "if" is not carried by
                     an "only if" of the claim, nor an "only if" by an "if"
  no_new_identifier  every number, CLI flag and config key (dotted, or a camelCase name; IDENTIFIER_RES) of the claim, the title and the
                     condition occurs, as a whole token, in the entry's quotes or in its code-made fields (heading trail, lead-in,
                     admonition, version); backticks and emphasis underscores are ignored (kb_entry.unmark)
  frame_schema       the frame built from the entry passes kb_frames.frame_problems (the schema and its cross-field rules)
  render_roundtrip   the frame renders (kb_frames.entry_view, kb_entry.render_text) to exactly the entry's stored item

Output, in --out (refused unless it is new or empty; nothing is overwritten):
  frames.jsonl   the shipped frames, canonical JSON lines (kb_frames.canonical) sorted by id
  drops.jsonl    one line per dropped entry: its id, the rules it fails, and the first reasons of each
  RECORD.json    the frames file's sha256 and count, the drops per rule, the pass rate, the inputs' hashes; the runtime record
                 that `--kb-frames RECORD.json` loads
The pass rate (shipped / entries) is a build metric with no bar. Exit codes: 0 written, 2 refused (bad input, nothing written).
"""
import argparse
import datetime
import hashlib
import json
import os
import re
import subprocess
import sys
from collections import OrderedDict
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))
from kafka_sre_rag import kb_entries, kb_entry, kb_frames, prompts  # noqa: E402

RULES_VERSION = "kbf-rules/3"
ALLOWED_LICENCE = "Apache-2.0"
ENTRY_ID_RE = re.compile(r"^kbe-[0-9a-f]{16}$")
CHUNK_ID_RE = re.compile(r"^[0-9a-f]{16}$")
REASONS_KEPT = 3

# condition_present (kbf-rules/2, the conductor's ruling on M9-2a): "if", "unless", "requires" as whole words and the phrases
# "only if", "only when", in any case; a version bound. Bare "when" and bare "only" (kbf-rules/1) are no cues: they also mark
# descriptive sentences ("when a broker starts", "the only way") that lose no condition.
CONDITION_CUE_RE = re.compile(r"\b(?:only\s+(?:if|when)|if|unless|requires)\b", re.IGNORECASE)
VERSION_BOUND_RE = re.compile(
    r"\b(?:since|before|after|prior to|from|until|starting (?:with|from|in)|up to|as of)\s+(?:version\s+|v)?"
    r"(?:(?:apache\s+)?kafka\s+|strimzi\s+)?\d+\.\d+(?:\.\d+)?\b"
    r"|\b\d+\.\d+(?:\.\d+)?(?:\.x)?\s*(?:or|and)\s+(?:later|earlier|newer|older|above|below|higher|lower)\b"
    r"|[<>]=?\s*\d+\.\d+", re.IGNORECASE)

# no_new_identifier: (kind, the token in a model-written field, the whole-token pattern it must match in the support text)
NUMBER_RE = re.compile(r"(?<![A-Za-z0-9_.])\d+(?:\.\d+)*")
FLAG_RE = re.compile(r"(?<![\w-])--[A-Za-z0-9][\w.-]*|(?<![\w-])-[A-Za-z](?![\w-])")
KEY_RE = re.compile(r"(?<![\w.-])[A-Za-z][\w-]*(?:\.[\w-]+)+")                 # dotted: log.retention.ms, spec.kafka.config
CAMEL_RE = re.compile(r"(?<![\w.-])[a-z][a-z0-9]*[A-Z][A-Za-z0-9]*(?![\w-])")   # camelCase: reconciliationIntervalMs
IDENTIFIER_RES = (("number", NUMBER_RE), ("flag", FLAG_RE), ("key", KEY_RE), ("name", CAMEL_RE))
_WHOLE = {   # a camelCase name may stand inside a dotted path of the quote (certManager in spec.certManager.issuerRef)
    "number": (r"(?<![A-Za-z0-9_.])", r"(?!\d|\.\d)"),
    "flag": (r"(?<![\w-])", r"(?![\w-])"),
    "key": (r"(?<![\w.-])", r"(?![\w-]|\.[\w-])"),
    "name": (r"(?<![\w-])", r"(?![\w-])"),
}


class Refused(Exception):
    """Bad input: nothing is written (exit 2)."""


# ---------------------------------------------------------------- inputs
def sha256_bytes(b):
    return hashlib.sha256(b).hexdigest()


def load_sources(path):
    import yaml  # the repository's chunker needs PyYAML as well
    try:
        cfg = yaml.safe_load(Path(path).read_text(encoding="utf-8"))
        return {s["name"]: s for s in cfg["sources"]}
    except (OSError, ValueError, KeyError, TypeError) as e:
        raise Refused(f"cannot read the sources list {Path(path).name}: {e}")


def load_pins(path):
    try:
        return dict(json.loads(Path(path).read_text(encoding="utf-8"))["index"]["source_commits"])
    except (OSError, ValueError, KeyError, TypeError) as e:
        raise Refused(f"cannot read the pinned commits from {Path(path).name}: {e}")


class RawChunks:
    """The chunks of the frozen index, rebuilt from the fetched upstream files exactly as scripts/chunk_docs.py builds them
    (same cleaner, attribute files, chunk size, id). Only the files the entries cite are read. Records each file's sha256."""

    def __init__(self, raw_root, sources):
        import chunk_docs as CD
        self.CD, self.raw_root, self.sources = CD, Path(raw_root), sources
        self._files, self._attrs, self.file_sha256 = {}, {}, {}

    def _source_attrs(self, name):
        if name not in self._attrs:
            attrs = {}
            for rel in self.sources[name].get("attribute_files", []):
                p = self.raw_root / name / rel
                self.file_sha256[f"raw/{name}/{rel}"] = sha256_bytes(p.read_bytes())
                self.CD.parse_adoc_attributes(p, attrs)
            self._attrs[name] = attrs
        return self._attrs[name]

    def chunks_of(self, path):
        """{chunk id: chunk} of the cited file `path` (raw/<source>/<rel>), or None when the file cannot be read."""
        if path in self._files:
            return self._files[path]
        CD, out = self.CD, None
        parts = path.split("/")
        ok = len(parts) > 2 and parts[0] == "raw" and not any(p in ("", ".", "..") for p in parts)
        name = parts[1] if ok else None
        src = self.sources.get(name)
        f = self.raw_root.joinpath(*parts[1:]) if name else None
        suffix = Path(path).suffix
        if src is not None and f.is_file() and (suffix == ".adoc" or suffix in CD.CLEANERS):
            data = f.read_bytes()
            self.file_sha256[path] = sha256_bytes(data)
            raw_text = data.decode("utf-8", errors="ignore")   # as chunk_docs: read_text(errors="ignore")
            keep = set(src.get("keep_placeholders", []))
            text = CD.clean_adoc(raw_text, self._source_attrs(name), keep) if suffix == ".adoc" else CD.CLEANERS[suffix](raw_text)
            out = {}
            for i, (title, body) in enumerate(CD.chunk_text(text, src.get("max_chars", CD.MAX_CHARS))):
                cid = hashlib.sha1(f"{path}:{i}:{title}:{body}".encode()).hexdigest()[:16]
                out[cid] = {"id": cid, "source": name, "path": path, "title": title, "text": body}
        self._files[path] = out
        return out

    def get(self, source_ref):
        chunks = self.chunks_of(source_ref["path"])
        return None if chunks is None else chunks.get(source_ref["id"])

    def raw_digest(self):
        """One sha256 over the sorted (path, sha256) lines of every upstream file read."""
        blob = "".join(f"{p} {h}\n" for p, h in sorted(self.file_sha256.items()))
        return sha256_bytes(blob.encode("utf-8"))


class DictChunks:
    """Chunks given as {id: chunk dict} (tests, or a chunks file): get() looks the cited id up and checks its path."""

    def __init__(self, chunks):
        self.chunks = dict(chunks)
        self.file_sha256 = {}

    def get(self, source_ref):
        c = self.chunks.get(source_ref["id"])
        return c if c is not None and c.get("path") == source_ref["path"] else None

    def raw_digest(self):
        return None


class Context:
    def __init__(self, sources, pins, chunks):
        self.sources, self.pins, self.chunks = sources, pins, chunks
        self.repos = {n: s.get("repo") for n, s in sources.items() if s.get("repo")}


# ---------------------------------------------------------------- the rules: each returns a list of reasons ([] = passes)
def _str(v):
    return isinstance(v, str) and bool(v.strip())


def rule_entry_shape(e, ctx):
    if not isinstance(e, dict):
        return ["the entry is not an object"]
    bad = []
    if not (isinstance(e.get("id"), str) and ENTRY_ID_RE.match(e["id"])):
        bad.append("id is not kbe-<16 hex>")
    if e.get("kind") not in kb_entry.KINDS:
        bad.append(f"kind is not one of {', '.join(kb_entry.KINDS)}")
    for k in ("title", "statement", "prompt_version", "writer", "rendered"):
        if not _str(e.get(k)):
            bad.append(f"{k} is missing or empty")
    for k in ("applies_when", "heading_trail", "lead_in", "admonition"):
        if k in e and not isinstance(e[k], str):
            bad.append(f"{k} is not a string")
    sc = e.get("scope")
    if not (isinstance(sc, dict) and _str(sc.get("product")) and _str(sc.get("version"))):
        bad.append("scope is not {product, version}")
    srcs = e.get("sources")
    if not (isinstance(srcs, list) and 1 <= len(srcs) <= kb_frames.SOURCES_MAX):
        bad.append(f"sources is not a list of 1 to {kb_frames.SOURCES_MAX}")
    else:
        for s in srcs:
            if not (isinstance(s, dict) and all(_str(s.get(k)) for k in ("id", "source", "path", "commit"))):
                bad.append("a source is not {id, source, path, commit}")
            elif not CHUNK_ID_RE.match(s["id"]):
                bad.append(f"source id {s['id']!r} is not 16 hex characters")
    qs = e.get("quotes")
    if not (isinstance(qs, list) and 1 <= len(qs) <= kb_frames.EVIDENCE_MAX):
        bad.append(f"quotes is not a list of 1 to {kb_frames.EVIDENCE_MAX}")
    elif not all(isinstance(q, dict) and isinstance(q.get("chunk"), str) and _str(q.get("text")) for q in qs):
        bad.append("a quote is not {chunk, text}")
    return bad


def rule_source_pinned(e, ctx):
    bad, seen = [], set()
    for s in e["sources"]:
        name, src = s["source"], ctx.sources.get(s["source"])
        if src is None:
            bad.append(f"source {name!r} is not in sources.yaml")
            continue
        if src.get("license") != ALLOWED_LICENCE:
            bad.append(f"source {name!r} has licence {src.get('license')!r}, not {ALLOWED_LICENCE}")
        if not src.get("repo"):
            bad.append(f"source {name!r} has no repository in sources.yaml")
        if ctx.pins.get(name) != s["commit"]:
            bad.append(f"source {name!r} commit {s['commit']!r} is not the pinned {ctx.pins.get(name)!r}")
        prefix = f"raw/{name}/"
        rest = s["path"][len(prefix):] if s["path"].startswith(prefix) else ""
        if not rest or ".." in rest.split("/") or rest.startswith("/"):
            bad.append(f"source path {s['path']!r} is not raw/{name}/<path> without '..'")
        if s["id"] in seen:
            bad.append(f"source chunk {s['id']} is cited twice")
        seen.add(s["id"])
    return bad


def rule_version_pinned(e, ctx):
    product, version = e["scope"]["product"], e["scope"]["version"]
    comp = kb_frames.PRODUCT_COMPONENT.get(product)
    if comp is None:
        return [f"product {product!r} is not one of {', '.join(kb_frames.PRODUCT_COMPONENT)}"]
    name = kb_frames.COMPONENTS[comp]["source"]
    bad = []
    if any(s["source"] != name for s in e["sources"]):
        bad.append(f"a source is not {name!r}, the source of product {product!r}")
    ref = (ctx.sources.get(name) or {}).get("ref")
    if str(ref) != version:
        bad.append(f"version {version!r} is not the pinned {name} ref {ref!r}")
    scope = kb_entry.SCOPE.get(name)
    if scope != {"product": product, "version": version}:
        bad.append(f"scope {product} {version} is not the entries' scope {scope}")
    return bad


def rule_chunk_reproduced(e, ctx):
    return [f"chunk {s['id']} is not rebuilt from {s['path']} at the pinned commit"
            for s in e["sources"] if ctx.chunks.get(s) is None]


def rule_quote_verbatim(e, ctx):
    bad = []
    srcs = {s["id"]: s for s in e["sources"]}
    for q in e["quotes"]:
        cid = q["chunk"]
        if cid not in srcs:
            bad.append(f"quote of {cid}: not one of the sources")
            continue
        chunk = ctx.chunks.get(srcs[cid])
        if chunk is None:          # reported by chunk_reproduced
            continue
        view = kb_entry.norm_ws(prompts.pack_text([chunk]))
        text = kb_entry.norm_ws(q["text"])
        if text not in view and kb_entry.unescape(text) not in kb_entry.unescape(view):
            bad.append(f"quote of {cid} is not in the chunk: {text[:80]!r}")
    quoted = {q["chunk"] for q in e["quotes"]}
    bad += [f"source {s} has no quote" for s in srcs if s not in quoted]
    return bad


def is_conditional(text):
    """The cue of condition_present in `text`, or None."""
    m = CONDITION_CUE_RE.search(text or "") or VERSION_BOUND_RE.search(text or "")
    return m.group(0) if m else None


def cue_kinds(text):
    """The kinds of condition cue in `text` (quote_condition_carried): each CONDITION_CUE_RE match in lower case with its
    white space read as one space ("if", "unless", "requires", "only if", "only when"; the "if" of "only if" is not also
    an "if"), and "version bound" when VERSION_BOUND_RE matches. Whole words, any case, on the raw text."""
    kinds = {re.sub(r"\s+", " ", m.group(0).lower()) for m in CONDITION_CUE_RE.finditer(text or "")}
    if VERSION_BOUND_RE.search(text or ""):
        kinds.add("version bound")
    return kinds


CUE_KINDS = ("if", "unless", "requires", "only if", "only when", "version bound")


def rule_condition_present(e, ctx):
    if _str(e.get("applies_when")):
        return []
    for field, text in (("title", e["title"]), ("claim", e["statement"])):
        cue = is_conditional(text)
        if cue:
            return [f"the {field} is conditional ({cue!r}) and the entry has no condition"]
    return []


def rule_quote_condition_carried(e, ctx):
    """kbf-rules/3: a condition the quotes state is carried by the frame's claim, condition or version, cue kind by kind.
    The texts are the frame's own: evidence = the quotes, claim = the statement, preconditions = applies_when,
    applies_when = "==" + the scope's version (kb_frames.frame_from_entry)."""
    quoted = set()
    for q in e["quotes"]:
        quoted |= cue_kinds(q["text"])
    carried = cue_kinds(e["statement"]) | cue_kinds("==" + e["scope"]["version"])
    if _str(e.get("applies_when")):
        carried |= cue_kinds(e["applies_when"])
    return [f"a quote's condition cue {kind!r} is in neither the claim nor the condition"
            for kind in CUE_KINDS if kind in quoted - carried]


def identifiers(text):
    """[(kind, token)] of the numbers, CLI flags and config keys (dotted or camelCase) of a text (a sentence's final dot is not part of a token;
    the prose abbreviations of kb_entry.ABBREVIATIONS are not keys)."""
    out = []
    for kind, rx in IDENTIFIER_RES:
        for m in rx.finditer(text or ""):
            tok = m.group(0).rstrip(".")
            if rx is KEY_RE and ("." not in tok or tok.lower() in kb_entry.ABBREVIATIONS):
                continue
            if tok:
                out.append((kind, tok))
    return out


def occurs(kind, token, text):
    before, after = _WHOLE[kind]
    return re.search(before + re.escape(token) + after, text) is not None


def support_text(e):
    """The text a name of a model-written field must occur in: the quotes and the code-made fields, with backticks and emphasis
    underscores removed (kb_entry.unmark, as the write-time gate) and W27 escapes read as plain characters."""
    parts = [q["text"] for q in e["quotes"]] + [e.get(k) or "" for k in kb_frames.CONTEXT_KEYS] + [e["scope"]["version"]]
    return kb_entry.unmark(kb_entry.unescape("\n".join(parts)))


def rule_no_new_identifier(e, ctx):
    sup, bad = support_text(e), []
    for field, text in (("claim", e["statement"]), ("title", e["title"]), ("condition", e.get("applies_when") or "")):
        for kind, tok in identifiers(kb_entry.unmark(kb_entry.unescape(text))):
            if not occurs(kind, tok, sup):
                bad.append(f"the {field}'s {kind} {tok!r} is in no quote")
    return bad


def rule_frame_schema(e, ctx, frame):
    if isinstance(frame, Exception):
        return [f"the entry cannot be mapped to a frame: {frame}"]
    return kb_frames.frame_problems(frame)


def rule_render_roundtrip(e, ctx, frame):
    if isinstance(frame, Exception) or kb_frames.frame_problems(frame):
        return ["no valid frame to render"]
    if kb_frames.entry_view(frame)["rendered"] != e["rendered"]:
        return ["the frame does not render to the entry's stored item"]
    return []


ENTRY_RULES = OrderedDict([
    ("entry_shape", rule_entry_shape),
    ("source_pinned", rule_source_pinned),
    ("version_pinned", rule_version_pinned),
    ("chunk_reproduced", rule_chunk_reproduced),
    ("quote_verbatim", rule_quote_verbatim),
    ("condition_present", rule_condition_present),
    ("quote_condition_carried", rule_quote_condition_carried),
    ("no_new_identifier", rule_no_new_identifier),
])
FRAME_RULES = OrderedDict([
    ("frame_schema", rule_frame_schema),
    ("render_roundtrip", rule_render_roundtrip),
])
RULES = tuple(ENTRY_RULES) + tuple(FRAME_RULES)


def judge(entry, ctx):
    """(frame or None, {rule: [reasons]} of the rules that fail, in RULES order)."""
    fails = OrderedDict()
    bad = rule_entry_shape(entry, ctx)
    if bad:
        return None, OrderedDict([("entry_shape", bad)])
    for name, fn in list(ENTRY_RULES.items())[1:]:
        bad = fn(entry, ctx)
        if bad:
            fails[name] = bad
    try:
        frame = kb_frames.frame_from_entry(entry, ctx.repos)
    except (ValueError, KeyError, TypeError) as exc:
        frame = ValueError(str(exc))
    for name, fn in FRAME_RULES.items():
        bad = fn(entry, ctx, frame)
        if bad:
            fails[name] = bad
    return (None if fails else frame), fails


def build(entries, ctx, progress=None):
    """Judge every entry. Returns (frames sorted by id, drops sorted by id, counts)."""
    frames, drops = [], []
    failing = OrderedDict((r, 0) for r in RULES)
    first = OrderedDict((r, 0) for r in RULES)
    for n, e in enumerate(entries, 1):
        frame, fails = judge(e, ctx)
        if fails:
            for r in fails:
                failing[r] += 1
            first[next(iter(fails))] += 1
            drops.append({"id": e.get("id") if isinstance(e, dict) else None, "rules": list(fails),
                          "reasons": {r: v[:REASONS_KEPT] for r, v in fails.items()}})
        else:
            frames.append(frame)
        if progress and (n % 1000 == 0 or n == len(entries)):
            progress(f"judged {n} of {len(entries)}: {len(frames)} shipped, {len(drops)} dropped")
    ids = [f["id"] for f in frames]
    if len(set(ids)) != len(ids):
        raise Refused("two shipped frames have the same id")
    frames.sort(key=lambda f: f["id"])
    drops.sort(key=lambda d: str(d["id"]))
    counts = {"entries": len(entries), "shipped": len(frames), "dropped": len(drops),
              "dropped_by_first_failing_rule": dict(first), "failing_per_rule": dict(failing),
              "pass_rate": round(len(frames) / len(entries), 4) if entries else None}
    return frames, drops, counts


def frames_text(frames):
    return "".join(kb_frames.canonical(f) + "\n" for f in frames)


def git_head():
    try:
        return subprocess.run(["git", "rev-parse", "--short", "HEAD"], cwd=ROOT, capture_output=True, text=True,
                              check=True).stdout.strip() or None
    except (OSError, subprocess.CalledProcessError):
        return None


def rel_name(p):
    """A path for the record: relative to the repository when it is inside it, else the file name only (no home paths)."""
    p = Path(p).resolve()
    try:
        return p.relative_to(ROOT.resolve()).as_posix()
    except ValueError:
        return p.name


def write_outputs(out, frames, drops, counts, inputs, created):
    out = Path(out)
    if out.exists() and (not out.is_dir() or any(out.iterdir())):
        raise Refused(f"{out.name} exists and is not an empty directory: nothing is overwritten")
    out.mkdir(parents=True, exist_ok=True)
    ftext = frames_text(frames).encode("utf-8")
    (out / "frames.jsonl").write_bytes(ftext)
    (out / "drops.jsonl").write_text("".join(json.dumps(d, ensure_ascii=False, sort_keys=True) + "\n" for d in drops),
                                     encoding="utf-8")
    rec = {"schema": kb_frames.RECORD_SCHEMA, "format": kb_frames.RECORD_FORMAT, "file": "frames.jsonl",
           "sha256": sha256_bytes(ftext), "frames": len(frames),
           "frame_schema_sha256": kb_entries.sha256_file(kb_frames.SCHEMA_FILE),
           "rules_version": RULES_VERSION, "rules": list(RULES), **counts, "inputs": inputs,
           "created": created, "git_head": git_head()}
    (out / "RECORD.json").write_text(json.dumps(rec, indent=1, ensure_ascii=False, sort_keys=True) + "\n", encoding="utf-8")
    return rec


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--out", required=True, help="a new or empty directory for frames.jsonl, drops.jsonl and RECORD.json")
    ap.add_argument("--entries-record", default=str(kb_entries.RECORD), help="the entries record (default kafka_sre_rag/kb_entries.json)")
    ap.add_argument("--entries", default=None, help="the entries index (default: the file the record names)")
    ap.add_argument("--raw", default=str(ROOT / "raw"), help="the fetched upstream files (default raw/)")
    ap.add_argument("--sources", default=str(ROOT / "sources.yaml"))
    ap.add_argument("--frozen", default=str(ROOT / "kafka_sre_rag" / "frozen.json"))
    ap.add_argument("--created", default=None, help="the record's created time (default: now, UTC)")
    a = ap.parse_args(argv)
    try:
        rec = kb_entries.read_record(a.entries_record)
        index = Path(a.entries) if a.entries else kb_entries._index_path(rec, a.entries_record)
        kb_entries.verify_index(rec, index)
        entries = kb_entries.rows_of(index)
        if len(entries) != rec["entries"]:
            raise Refused(f"the entries index has {len(entries)} entries, the record says {rec['entries']}")
        sources, pins = load_sources(a.sources), load_pins(a.frozen)
        if not Path(a.raw).is_dir():
            raise Refused(f"no directory {Path(a.raw).name} of fetched upstream files")
        chunks = RawChunks(a.raw, sources)
        ctx = Context(sources, pins, chunks)
        frames, drops, counts = build(entries, ctx, progress=lambda s: print(s, flush=True))
        inputs = {"entries_record": rel_name(a.entries_record),
                  "entries_record_sha256": kb_entries.sha256_file(a.entries_record),
                  "entries_file": rec["file"], "entries_sha256": rec["sha256"],
                  "sources_yaml_sha256": kb_entries.sha256_file(a.sources),
                  "frozen_json_sha256": kb_entries.sha256_file(a.frozen),
                  "chunk_docs_sha256": kb_entries.sha256_file(ROOT / "scripts" / "chunk_docs.py"),
                  "raw_files": len(chunks.file_sha256), "raw_files_sha256": chunks.raw_digest()}
        created = a.created or datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        out = write_outputs(a.out, frames, drops, counts, inputs, created)
    except (Refused, kb_entries.KbEntriesError) as e:
        print(f"refused: {e}", file=sys.stderr)
        return 2
    print(f"entries {counts['entries']}  shipped {counts['shipped']}  dropped {counts['dropped']}  "
          f"pass rate {counts['pass_rate']}")
    print("dropped, by the first failing rule: " + ", ".join(f"{r} {n}" for r, n in counts["dropped_by_first_failing_rule"].items()))
    print("failing, per rule (an entry can fail several): " + ", ".join(f"{r} {n}" for r, n in counts["failing_per_rule"].items()))
    print(f"frames.jsonl sha256 {out['sha256']} ({out['frames']} frames)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
