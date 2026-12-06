"""Synthetic fixtures for the tests of M9-2a (kafka_sre_rag/kb_frames.py, scripts/kb_build_frames.py, scripts/g5_draw.py).

Everything is invented ("Widget operator" pages, example.invalid repositories, made-up commits); no real entry, chunk or
evaluation text is used. The shapes are those of the real files: chunks of the frozen index (id, source, path, title, text),
entries as kb_entry.finish_entry writes them plus `rendered`, an entries record as kb_entries.read_record reads it.
"""
import copy
import hashlib
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))
from kafka_sre_rag import kb_entry as K  # noqa: E402

PIN = {"strimzi": "a" * 40, "apache-kafka": "b" * 40}
SOURCES = {
    "strimzi": {"name": "strimzi", "repo": "https://example.invalid/strimzi.git", "ref": "1.3.1", "license": "Apache-2.0"},
    "apache-kafka": {"name": "apache-kafka", "repo": "https://example.invalid/kafka.git", "ref": "4.3.2", "license": "Apache-2.0"},
}
PROMPT_VERSION, WRITER = "kbe/5", "writer-model-x"


def cid(name):
    return hashlib.sha1(name.encode("utf-8")).hexdigest()[:16]


PAGES = [   # (key, source, page, title, text)
    ("interval", "strimzi", "fx-a.adoc", "Widget operator guide > Reconcile interval",
     "The `spec.reconcileIntervalSeconds` property sets how often the Widget operator reconciles a Widget. "
     "The default is 120 seconds."),
    ("pool", "strimzi", "fx-b.adoc", "Widget operator guide > Pool drain",
     "When the pool is enabled, the Widget operator drains a pool pod before it removes the pod. "
     "Draining waits at most 60 seconds."),
    ("annotations", "strimzi", "fx-c.adoc", "Widget operator guide > Widget annotations",
     "The Widget operator never copies annotations of the Widget resource to its pods."),
    ("upgrade", "strimzi", "fx-d.adoc", "Widget operator guide > Widget upgrade",
     "To upgrade the Widget operator, first stop every Widget reconcile, then apply the new operator bundle."),
    ("rollback", "strimzi", "fx-d.adoc", "Widget operator guide > Widget rollback",
     "A rollback of the Widget operator needs the previous bundle and a restart of the operator pod."),
    ("tool", "apache-kafka", "docs/fx-tool.md", "Gadget tool > Options",
     "Run `gadget-tool.sh --describe` to list the gadgets. The `gadget.retention.ms` setting keeps a gadget for "
     "604800000 ms by default. Use \\--dry-run to print the plan without a change."),
]
CHUNKS = []
for key, source, page, title, text in PAGES:
    prefix = "documentation/modules/" if source == "strimzi" else ""
    CHUNKS.append({"id": cid(key), "source": source, "path": f"raw/{source}/{prefix}{page}", "title": title, "text": text})
CH = {c["id"]: c for c in CHUNKS}
BY = {key: cid(key) for key, *_ in PAGES}

# (key, target, extra sources, kind, title, statement, applies_when, quotes [(chunk key, text)])
SPECS = [
    ("good_interval", "interval", [], "value", "Reconcile interval default",
     "`spec.reconcileIntervalSeconds` sets how often the Widget operator reconciles a Widget; the default is 120 seconds.", None,
     [("interval", "The `spec.reconcileIntervalSeconds` property sets how often the Widget operator reconciles a Widget."),
      ("interval", "The default is 120 seconds.")]),
    ("good_pool", "pool", [], "warning", "Pool drain wait",
     "If the pool is enabled, the Widget operator drains a pool pod for at most 60 seconds before it removes it.",
     "the pool is enabled",
     [("pool", "When the pool is enabled, the Widget operator drains a pool pod before it removes the pod."),
      ("pool", "Draining waits at most 60 seconds.")]),
    ("good_annotations", "annotations", [], "fact", "Annotations are not copied",
     "The Widget operator never copies annotations of the Widget resource to its pods.", None,
     [("annotations", "The Widget operator never copies annotations of the Widget resource to its pods.")]),
    ("good_cross", "upgrade", ["rollback"], "cross", "Upgrade and rollback",
     "To upgrade the Widget operator stop every Widget reconcile and apply the new bundle; a rollback needs the previous bundle.",
     None,
     [("upgrade", "To upgrade the Widget operator, first stop every Widget reconcile, then apply the new operator bundle."),
      ("rollback", "A rollback of the Widget operator needs the previous bundle and a restart of the operator pod.")]),
    ("good_tool", "tool", [], "value", "Gadget retention",
     "`gadget.retention.ms` keeps a gadget for 604800000 ms by default; `gadget-tool.sh --describe` lists the gadgets and "
     "--dry-run prints the plan without a change.", None,
     [("tool", "The `gadget.retention.ms` setting keeps a gadget for 604800000 ms by default."),
      ("tool", "Run `gadget-tool.sh --describe` to list the gadgets."),
      ("tool", "Use \\--dry-run to print the plan without a change.")]),
    ("bad_condition", "pool", [], "fact", "Pool drain",
     "When the pool is enabled, the Widget operator drains a pool pod before it removes the pod.", None,
     [("pool", "When the pool is enabled, the Widget operator drains a pool pod before it removes the pod.")]),
    ("bad_identifier", "interval", [], "value", "Reconcile interval",
     "`spec.reconcileIntervalSeconds` sets the reconcile interval; set it to 300 with --force.", None,
     [("interval", "The `spec.reconcileIntervalSeconds` property sets how often the Widget operator reconciles a Widget.")]),
]


def entry(key):
    """The entry of SPECS[key] as kb_entry.finish_entry writes it, plus `rendered`."""
    spec = next(s for s in SPECS if s[0] == key)
    _, target, extra, kind, title, statement, applies, quotes = spec
    srcs = [BY[target]] + [BY[x] for x in extra]
    e = {"kind": kind, "title": title, "statement": statement, "sources": srcs,
         "quotes": [{"chunk": BY[k], "text": t} for k, t in quotes]}
    if applies:
        e["applies_when"] = applies
    win = [CH[c] for c in srcs]
    row = K.finish_entry(e, win, BY[target], prompt_version=PROMPT_VERSION, writer=WRITER, created="2026-12-01T00:00:00Z",
                         commits=PIN)
    row["rendered"] = K.render_text(row)
    return row


def entries():
    return sorted((entry(s[0]) for s in SPECS), key=lambda r: r["id"])


GOOD = [s[0] for s in SPECS if s[0].startswith("good_")]


def write_entries(d, rows=None):
    """The entries index and its record (absolute file name) in d; returns (record path, index path)."""
    d = Path(d)
    d.mkdir(parents=True, exist_ok=True)
    rows = entries() if rows is None else rows
    index = d / "entries_index.jsonl"
    index.write_text("".join(K.dumps(r) + "\n" for r in rows), encoding="utf-8")
    rec = {"schema": 1, "file": str(index), "sha256": hashlib.sha256(index.read_bytes()).hexdigest(), "entries": len(rows),
           "slice_sha256": "c" * 64, "writer": {"model": WRITER, "prompt_version": PROMPT_VERSION},
           "checker": {"model": "checker-model-y", "prompt_version": "kbc/4"}, "created": "2026-12-01T00:00:00Z"}
    record = d / "kb_entries.json"
    record.write_text(json.dumps(rec), encoding="utf-8")
    return record, index


def synthetic_frames(n, seed_text="Synthetic claim"):
    """n distinct frame-like objects for the draw tests (not valid runtime frames; the draw never reads fields)."""
    return [{"id": "synthetic:fact/f%04d" % i, "claim": f"{seed_text} {i}", "n": i, "tags": ["a", "b"], "note": "größe ü"}
            for i in range(n)]


def deep(x):
    return copy.deepcopy(x)
