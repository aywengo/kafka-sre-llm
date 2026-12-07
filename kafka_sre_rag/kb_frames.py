"""M9-2a (EXPERIMENTAL, UNMEASURED, off by default): fact frames, and the runtime option `--kb-frames`.

A fact frame (kafka_sre_rag/fact_frame.schema.json) is an accepted knowledge-base entry in the shape of the ontology's
conditional fact: the claim, the documented version in applies_when, the condition text in preconditions, the verbatim
quotes as evidence, the pinned sources. scripts/kb_build_frames.py builds the frames from the entries with a deterministic
rejector and writes a record; nothing here is imported unless the option is on, so the frozen path, RE and the entries
option stay byte for byte as they were.

  frame_problems(frame)          the schema of fact_frame.schema.json in plain Python, plus its cross-field rules ([] = valid)
  frame_from_entry(entry, repos) an entry (kb_entry.finish_entry row) as a frame; raises ValueError when it cannot be mapped
  entry_view(frame)              the frame as the entry-shaped row kb_entry.render takes (the item is the entry's item)
  canonical(frame)               the canonical JSON line of a frame (sorted keys, no spaces, UTF-8 characters kept)
  KbFrames.load(record)          the frames of a build record, after hash, count, order and schema checks; refuses otherwise
                                 (KbEntriesError). The search and the merge are those of kb_entries.KbEntries.

No model is called here. A frame renders to exactly the item of the entry it was built from (the build checks it), so the
option adds no prompt text; it changes which entries can be in a pack (only the frames that passed the rejector).
"""
import hashlib
import json
import re
from pathlib import Path

from . import config, kb_entry
from .kb_entries import KbEntries, KbEntriesError, rows_of, sha256_file

SCHEMA_FILE = config.PKG / "fact_frame.schema.json"
RECORD_SCHEMA = 1
RECORD_FORMAT = "kafka-sre/fact-frames/1"
RECORD_FIELDS = ("schema", "format", "file", "sha256", "frames", "frame_schema_sha256", "rules_version")
ID_PREFIX = "kafka-sre-kb:fact/"
PACK_PREFIX = "kbf:"                     # a frame in a stored pack: PACK_PREFIX + the entry id (kb_entries uses "kbe:")
UNMEASURED_REASON = ("knowledge-base fact frames (EXPERIMENTAL, off by default: the entries that passed the deterministic "
                     "rejector of scripts/kb_build_frames.py follow the frozen excerpts, rendered as the entries are, within "
                     "the same 10 items and 24,000 characters; unmeasured, and not part of any measured configuration)")

# component -> the entry's product, the documentation source, the applies_when key (kb_entry.SCOPE holds product and version)
COMPONENTS = {
    "kafka": {"product": "Apache Kafka", "source": "apache-kafka", "range_key": "kafka_version_range"},
    "strimzi": {"product": "Strimzi", "source": "strimzi", "range_key": "strimzi_version_range"},
}
PRODUCT_COMPONENT = {v["product"]: k for k, v in COMPONENTS.items()}

REQUIRED = ("id", "kind", "component", "title", "claim", "applies_when", "preconditions", "evidence", "sources",
            "grants_write_authority", "provenance")
OPTIONAL = ("context",)
EVIDENCE_KEYS, EVIDENCE_REQUIRED, EVIDENCE_LINES = ("chunk", "text", "line"), ("chunk", "text"), ("title", "heading")
CONTEXT_KEYS = ("heading_trail", "lead_in", "admonition")
SOURCE_KEYS = ("chunk", "source", "path", "commit", "repo")
PROVENANCE_KEYS = ("prompt_version", "writer")
EVIDENCE_MAX, SOURCES_MAX, PRECONDITIONS_MAX = 8, 3, 1

ID_RE = re.compile(r"^kafka-sre-kb:fact/kbe-[0-9a-f]{16}$")
CHUNK_RE = re.compile(r"^[0-9a-f]{16}$")
COMMIT_RE = re.compile(r"^[0-9a-f]{40}$")
RANGE_RE = re.compile(r"^==[0-9]+\.[0-9]+\.[0-9]+$")
PATH_RE = re.compile(r"^(?!/)(?!raw/)(?!.*(^|/)\.\.(/|$)).+$")


def canonical(frame):
    """The canonical JSON of a frame, as G5's draw hashes it (no newline)."""
    return json.dumps(frame, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def frame_sha256(frame):
    return hashlib.sha256(canonical(frame).encode("utf-8")).hexdigest()


def _text(v):
    return isinstance(v, str) and bool(v.strip())


def _members(obj, required, allowed, where, out):
    for k in required:
        if k not in obj:
            out.append(f"{where}: {k} is missing")
    for k in obj:
        if k not in allowed:
            out.append(f"{where}: unknown field {k!r}")


def frame_problems(frame):
    """The reasons `frame` does not satisfy fact_frame.schema.json and its cross-field rules; [] when it does."""
    if not isinstance(frame, dict):
        return ["the frame is not an object"]
    out = []
    _members(frame, REQUIRED, REQUIRED + OPTIONAL, "frame", out)
    if "id" in frame and not (isinstance(frame["id"], str) and ID_RE.match(frame["id"])):
        out.append("id does not match kafka-sre-kb:fact/kbe-<16 hex>")
    if "kind" in frame and frame["kind"] not in kb_entry.KINDS:
        out.append(f"kind is not one of {', '.join(kb_entry.KINDS)}")
    comp = frame.get("component")
    if "component" in frame and comp not in COMPONENTS:
        out.append(f"component is not one of {', '.join(COMPONENTS)}")
    for k in ("title", "claim"):
        if k in frame and not _text(frame[k]):
            out.append(f"{k} is not a non-empty string")
    aw = frame.get("applies_when")
    if "applies_when" in frame:
        keys = [v["range_key"] for v in COMPONENTS.values()]
        if not isinstance(aw, dict) or len(aw) != 1:
            out.append("applies_when is not an object with exactly one version range")
        else:
            (k, v), = aw.items()
            if k not in keys:
                out.append(f"applies_when has the unknown field {k!r}")
            elif not (isinstance(v, str) and RANGE_RE.match(v)):
                out.append(f"applies_when.{k} is not ==X.Y.Z")
            elif comp in COMPONENTS and k != COMPONENTS[comp]["range_key"]:
                out.append(f"applies_when.{k} does not belong to component {comp}")
    pre = frame.get("preconditions")
    if "preconditions" in frame:
        if not isinstance(pre, list) or len(pre) > PRECONDITIONS_MAX or not all(_text(p) for p in pre):
            out.append(f"preconditions is not a list of at most {PRECONDITIONS_MAX} non-empty strings")
    if "grants_write_authority" in frame and frame["grants_write_authority"] is not False:
        out.append("grants_write_authority is not false")
    prov = frame.get("provenance")
    if "provenance" in frame:
        if not isinstance(prov, dict):
            out.append("provenance is not an object")
        else:
            _members(prov, PROVENANCE_KEYS, PROVENANCE_KEYS, "provenance", out)
            for k in PROVENANCE_KEYS:
                if k in prov and not (isinstance(prov[k], str) and prov[k]):
                    out.append(f"provenance.{k} is not a non-empty string")
    if "context" in frame:
        ctx = frame["context"]
        if not isinstance(ctx, dict) or not ctx:
            out.append("context is not a non-empty object")
        else:
            _members(ctx, (), CONTEXT_KEYS, "context", out)
            for k in CONTEXT_KEYS:
                if k in ctx and not _text(ctx[k]):
                    out.append(f"context.{k} is not a non-empty string")
    src_ids = []
    srcs = frame.get("sources")
    if "sources" in frame:
        if not isinstance(srcs, list) or not 1 <= len(srcs) <= SOURCES_MAX:
            out.append(f"sources is not a list of 1 to {SOURCES_MAX} items")
        else:
            for n, s in enumerate(srcs):
                where = f"sources[{n}]"
                if not isinstance(s, dict):
                    out.append(f"{where} is not an object")
                    continue
                _members(s, SOURCE_KEYS, SOURCE_KEYS, where, out)
                if "chunk" in s:
                    if isinstance(s["chunk"], str) and CHUNK_RE.match(s["chunk"]):
                        src_ids.append(s["chunk"])
                    else:
                        out.append(f"{where}.chunk is not 16 hex characters")
                if "source" in s:
                    allowed = [v["source"] for v in COMPONENTS.values()]
                    if s["source"] not in allowed:
                        out.append(f"{where}.source is not one of {', '.join(allowed)}")
                    elif comp in COMPONENTS and s["source"] != COMPONENTS[comp]["source"]:
                        out.append(f"{where}.source is not the documentation source of component {comp}")
                if "path" in s and not (isinstance(s["path"], str) and PATH_RE.match(s["path"])):
                    out.append(f"{where}.path is not a relative upstream path (no leading /, no raw/ prefix, no ..)")
                if "commit" in s and not (isinstance(s["commit"], str) and COMMIT_RE.match(s["commit"])):
                    out.append(f"{where}.commit is not 40 hex characters")
                if "repo" in s and not (isinstance(s["repo"], str) and s["repo"]):
                    out.append(f"{where}.repo is not a non-empty string")
            if len(set(src_ids)) != len(src_ids):
                out.append("a source chunk is repeated")
    ev = frame.get("evidence")
    quoted = set()
    if "evidence" in frame:
        if not isinstance(ev, list) or not 1 <= len(ev) <= EVIDENCE_MAX:
            out.append(f"evidence is not a list of 1 to {EVIDENCE_MAX} items")
        else:
            for n, q in enumerate(ev):
                where = f"evidence[{n}]"
                if not isinstance(q, dict):
                    out.append(f"{where} is not an object")
                    continue
                _members(q, EVIDENCE_REQUIRED, EVIDENCE_KEYS, where, out)
                if "chunk" in q:
                    if not (isinstance(q["chunk"], str) and CHUNK_RE.match(q["chunk"])):
                        out.append(f"{where}.chunk is not 16 hex characters")
                    elif src_ids and q["chunk"] not in src_ids:
                        out.append(f"{where}.chunk is not one of the sources")
                    else:
                        quoted.add(q["chunk"])
                if "text" in q and not _text(q["text"]):
                    out.append(f"{where}.text is not a non-empty string")
                if "line" in q and q["line"] not in EVIDENCE_LINES:
                    out.append(f"{where}.line is not one of {', '.join(EVIDENCE_LINES)}")
            for s in src_ids:
                if s not in quoted:
                    out.append(f"source {s} has no evidence")
    return out


# ---------------------------------------------------------------- entry <-> frame
def frame_from_entry(entry, repos):
    """entry: a row of the entries index (kb_entry.finish_entry fields). repos: {source name: upstream repository}.
    The frame keeps the entry's words verbatim; raises ValueError when a field cannot be mapped (the caller reports it)."""
    scope = entry["scope"]
    comp = PRODUCT_COMPONENT.get(scope["product"])
    if comp is None:
        raise ValueError(f"unknown product {scope['product']!r}")
    sources = []
    for s in entry["sources"]:
        prefix = f"raw/{s['source']}/"
        if not (s["path"].startswith(prefix) and len(s["path"]) > len(prefix)):
            raise ValueError(f"source path {s['path']!r} does not start with {prefix!r}")
        if s["source"] not in repos:
            raise ValueError(f"source {s['source']!r} has no repository")
        sources.append({"chunk": s["id"], "source": s["source"], "path": s["path"][len(prefix):], "commit": s["commit"],
                        "repo": repos[s["source"]]})
    evidence = []
    for q in entry["quotes"]:
        item = {"chunk": q["chunk"], "text": q["text"]}
        if q.get("title_line"):
            item["line"] = "title"
        elif q.get("heading_line"):
            item["line"] = "heading"
        evidence.append(item)
    frame = {
        "id": ID_PREFIX + entry["id"], "kind": entry["kind"], "component": comp, "title": entry["title"],
        "claim": entry["statement"], "applies_when": {COMPONENTS[comp]["range_key"]: "==" + scope["version"]},
        "preconditions": [entry["applies_when"]] if _text(entry.get("applies_when")) else [],
        "evidence": evidence, "sources": sources, "grants_write_authority": False,
        "provenance": {"prompt_version": entry["prompt_version"], "writer": entry["writer"]},
    }
    ctx = {k: entry[k] for k in CONTEXT_KEYS if _text(entry.get(k))}
    if ctx:
        frame["context"] = ctx
    return frame


def entry_id(frame):
    return frame["id"][len(ID_PREFIX):]


def entry_view(frame):
    """The entry-shaped row of a frame (the fields kb_entry.render and kb_entries.KbEntries read), with `rendered`."""
    comp = COMPONENTS[frame["component"]]
    (version_range,) = frame["applies_when"].values()
    view = {"id": entry_id(frame), "kind": frame["kind"], "title": frame["title"], "statement": frame["claim"],
            "scope": {"product": comp["product"], "version": version_range[2:]},
            "sources": [{"id": s["chunk"], "source": s["source"], "path": f"raw/{s['source']}/{s['path']}", "commit": s["commit"]}
                        for s in frame["sources"]],
            "quotes": [{"chunk": q["chunk"], "text": q["text"]} for q in frame["evidence"]]}
    if frame["preconditions"]:
        view["applies_when"] = frame["preconditions"][0]
    view.update(frame.get("context") or {})
    view["rendered"] = kb_entry.render_text(view)
    return view


# ---------------------------------------------------------------- the record and the runtime object
def read_record(path):
    p = Path(path)
    try:
        rec = json.loads(p.read_text(encoding="utf-8"))
    except FileNotFoundError:
        raise KbEntriesError(f"no frames record at {p.name}: build one with scripts/kb_build_frames.py")
    except ValueError as e:
        raise KbEntriesError(f"the frames record {p.name} is not valid JSON: {e}")
    if not isinstance(rec, dict):
        raise KbEntriesError(f"the frames record {p.name} is not an object")
    missing = [k for k in RECORD_FIELDS if rec.get(k) in (None, "")]
    if missing:
        raise KbEntriesError(f"the frames record {p.name} is incomplete (missing: {', '.join(missing)})")
    if rec["schema"] != RECORD_SCHEMA or rec["format"] != RECORD_FORMAT:
        raise KbEntriesError(f"the frames record {p.name} has schema {rec['schema']} / format {rec['format']!r}, "
                             f"expected {RECORD_SCHEMA} / {RECORD_FORMAT!r}")
    return rec


def frames_path(rec, record_path):
    """The frames file of a record: a plain file name or relative path below the record's folder."""
    rel = Path(rec["file"])
    if rel.is_absolute() or ".." in rel.parts:
        raise KbEntriesError(f"the frames record names {rec['file']!r}: only a path below the record's folder is accepted")
    return Path(record_path).resolve().parent / rel


def check_frames(rows):
    """Each frame valid, ids unique, lines sorted by id. Raises KbEntriesError."""
    ids = []
    for f in rows:
        bad = frame_problems(f)
        if bad:
            raise KbEntriesError(f"frame {f.get('id') if isinstance(f, dict) else '?'}: {bad[0]}")
        ids.append(f["id"])
    if len(set(ids)) != len(ids):
        raise KbEntriesError("the frames file has a repeated id")
    if ids != sorted(ids):
        raise KbEntriesError("the frames file is not sorted by id")


class KbFrames(KbEntries):
    """The entries search and merge (kb_entries.KbEntries) over the frames of a record; the pack item of a frame is the item
    of its entry, listed as PACK_PREFIX + the entry id. `record` is the frames record (never the entries record, so the
    measured configuration RE is never matched)."""

    unmeasured_reason = UNMEASURED_REASON

    def __init__(self, frames, *, record=None, reranker=None):
        self.frames = list(frames)
        super().__init__([entry_view(f) for f in self.frames], record=record, reranker=reranker)

    @classmethod
    def load(cls, record_path, *, reranker=None):
        rec = read_record(record_path)
        if rec["frame_schema_sha256"] != sha256_file(SCHEMA_FILE):
            raise KbEntriesError("the frames were built against another fact_frame.schema.json: rebuild them "
                                 "(scripts/kb_build_frames.py)")
        path = frames_path(rec, record_path)
        if not path.is_file():
            raise KbEntriesError(f"the frames file {rec['file']} is missing")
        got = sha256_file(path)
        if got != rec["sha256"]:
            raise KbEntriesError(f"the frames file {rec['file']} does not match the record: sha256 {got}, record {rec['sha256']}")
        lines = [l for l in path.read_text(encoding="utf-8").split("\n") if l]
        rows = rows_of(path)
        if len(rows) != rec["frames"]:
            raise KbEntriesError(f"the frames file has {len(rows)} frames, the record says {rec['frames']}")
        check_frames(rows)
        if any(canonical(f) != l for f, l in zip(rows, lines)):
            raise KbEntriesError("the frames file is not in canonical JSON lines")
        return cls(rows, record=rec, reranker=reranker)

    def item(self, entry_id, bm25_rank=None, ce_score=None):
        it = super().item(entry_id, bm25_rank, ce_score)
        it["id"] = PACK_PREFIX + entry_id
        it["frame"] = True
        return it

    def merge(self, frozen, question, expansion=None, rerank=True, **kw):
        out, info = super().merge(frozen, question, expansion, rerank, **kw)
        info["frames"] = {"file_sha256": (self.record or {}).get("sha256"), "count": len(self.frames)}
        return out, info
