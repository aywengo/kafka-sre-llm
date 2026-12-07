"""Contextual chunk headers for the M9 index (M9-2b).

A source's version is its ``ref`` in sources.yaml, verbatim, only when that ref is a release tag.
A full 40-hex commit hash is not a version, and neither is a missing ref. The format name is
``prompts.M9_HEADER_FORMAT``; this module imports it and does not define a second copy.

Standard library only, so the index builder stays deterministic on Python 3.9 through 3.13.
"""
from __future__ import annotations

import re
from pathlib import Path, PurePosixPath

from kafka_sre_rag.prompts import M9_HEADER_FORMAT  # noqa: F401  (re-export; one definition)

_COMMIT = re.compile(r"^[0-9a-fA-F]{40}$")
_GENERIC = frozenset(("index", "_index", "readme"))


def _strip_comment(line):
    """Drop an unquoted ``#`` comment. Quotes are the simple YAML single or double quotes."""
    out = []
    quote = None
    for ch in line:
        if quote:
            out.append(ch)
            if ch == quote:
                quote = None
            continue
        if ch in "\"'":
            quote = ch
            out.append(ch)
            continue
        if ch == "#":
            break
        out.append(ch)
    return "".join(out).rstrip()


def _scalar(raw):
    s = raw.strip()
    if len(s) >= 2 and s[0] == s[-1] and s[0] in "\"'":
        return s[1:-1]
    return s


def versions(sources_yaml):
    """``{source: release tag or None}`` for every source in the file, in file order.

    ``sources_yaml`` is a path. A ref is a release tag when it is present and is not a full
    40-hex commit hash (the same split ``scripts/fetch_sources.py`` uses). The tag is kept
    verbatim, including a leading ``v``.
    """
    text = Path(sources_yaml).read_text(encoding="utf-8")
    out = {}
    current = None
    for raw in text.splitlines():
        line = _strip_comment(raw).strip()
        if not line:
            continue
        if line.startswith("- "):
            rest = line[2:].strip()
            if rest.startswith("name:"):
                name = _scalar(rest[len("name:"):])
                current = name
                out[name] = None
            continue
        if current is None or not line.startswith("ref:"):
            continue
        ref = _scalar(line[len("ref:"):])
        if ref and _COMMIT.fullmatch(ref) is None:
            out[current] = ref
        else:
            out[current] = None
    return out


def _document(path):
    """File name without its extension. Generic stems use ``<parent folder>/<stem>``."""
    p = PurePosixPath(str(path or "").replace("\\", "/"))
    stem = p.stem
    if stem.lower() in _GENERIC:
        parent = p.parent.name
        if parent:
            return parent + "/" + stem
        return stem
    return stem


def header(row, versions):
    """``<source> <version> | <document> | <section path>``.

    No version: the version and its space are left out, so there is no double space.
    An empty or missing title leaves out the trailing `` | <section path>``. The section
    path is the row's title, verbatim. ``versions`` maps a source to a tag or None.
    """
    source = row.get("source") or ""
    ver = versions.get(source) if versions else None
    doc = _document(row.get("path") or "")
    if ver:
        left = "%s %s | %s" % (source, ver, doc)
    else:
        left = "%s | %s" % (source, doc)
    title = row.get("title")
    if title is None or title == "":
        return left
    return "%s | %s" % (left, title)
