"""A strict reader for the small YAML subset of the vendored kafka-sre-ontology files.

The #72 modules are standard library only, so PyYAML is not used. This reader accepts block
mappings, block sequences, plain scalars, booleans, null, integers, the empty flow
collections {} and [], and full-line comments. Anything else (anchors, aliases, tags, block
scalars, flow collections with content, quoted strings, documents, tabs) is refused, so a
file it cannot read exactly is an error rather than a silent misreading.

tests/test_noul_probe_dataset.py pins the canonical digest of what this reader returns for
each ontology file; that digest was taken from PyYAML's safe_load of the same bytes.
"""

from __future__ import annotations

import re
from typing import Any, List, Tuple

_INT = re.compile(r"-?(0|[1-9][0-9]*)\Z")
_FORBIDDEN_START = ("&", "*", "!", "|", ">", "{", "[", "'", '"', "%", "@", "`")


class MiniYamlError(ValueError):
    pass


def _lines(text: str) -> List[Tuple[int, str]]:
    out = []
    for raw in text.split("\n"):
        if "\t" in raw:
            raise MiniYamlError("tab character")
        line = raw.rstrip(" \r")
        stripped = line.lstrip(" ")
        if not stripped or stripped.startswith("#"):
            continue
        if stripped in ("---", "..."):
            raise MiniYamlError("document marker")
        if " #" in stripped:
            raise MiniYamlError("inline comment")
        out.append((len(line) - len(stripped), stripped))
    return out


def _scalar(text: str) -> Any:
    if text == "{}":
        return {}
    if text == "[]":
        return []
    if text in ("true", "True", "TRUE"):
        return True
    if text in ("false", "False", "FALSE"):
        return False
    if text in ("null", "Null", "NULL", "~"):
        return None
    if _INT.match(text):
        return int(text)
    if text.startswith(_FORBIDDEN_START) or text.startswith("- ") or text.endswith(":") or ": " in text:
        raise MiniYamlError("unsupported scalar")
    if re.match(r"[-+]?(\.[0-9]+|[0-9]+\.[0-9]*)([eE][-+]?[0-9]+)?\Z", text) or text.lower() in (".inf", "-.inf", ".nan"):
        raise MiniYamlError("floats are not part of the subset")
    if text in ("yes", "no", "on", "off", "Yes", "No", "On", "Off", "y", "n"):
        raise MiniYamlError("ambiguous boolean word")
    return text


def _split_key(text: str) -> Tuple[str, str]:
    if text.endswith(":") and ": " not in text:
        key, rest = text[:-1], ""
    elif ": " in text:
        key, rest = text.split(": ", 1)
    else:
        raise MiniYamlError("expected a key")
    if not key or key.startswith(_FORBIDDEN_START) or key.startswith("- ") or key != key.strip():
        raise MiniYamlError("unsupported key")
    return key, rest.strip()


class _Reader:
    def __init__(self, lines: List[Tuple[int, str]]):
        self.lines = lines

    def block(self, i: int, indent: int) -> Tuple[Any, int]:
        if i >= len(self.lines) or self.lines[i][0] != indent:
            raise MiniYamlError("bad indentation")
        text = self.lines[i][1]
        if text == "-" or text.startswith("- "):
            return self.sequence(i, indent)
        return self.mapping(i, indent)

    def value_after_key(self, i: int, indent: int) -> Tuple[Any, int]:
        """The block value of a key whose line ended in ':' (line i is the next line)."""
        if i < len(self.lines):
            nxt_indent, nxt_text = self.lines[i]
            if nxt_indent > indent:
                return self.block(i, nxt_indent)
            if nxt_indent == indent and (nxt_text == "-" or nxt_text.startswith("- ")):
                return self.sequence(i, indent)
        return None, i

    def mapping(self, i: int, indent: int, first: Tuple[int, str] = None) -> Tuple[dict, int]:
        out: dict = {}
        pending = first
        while True:
            if pending is not None:
                text, pending = pending[1], None
            elif i < len(self.lines) and self.lines[i][0] == indent and not (self.lines[i][1] == "-" or self.lines[i][1].startswith("- ")):
                text = self.lines[i][1]
                i += 1
            else:
                break
            key, rest = _split_key(text)
            if key in out:
                raise MiniYamlError("duplicate key")
            if rest:
                out[key] = _scalar(rest)
            else:
                out[key], i = self.value_after_key(i, indent)
        if i < len(self.lines) and self.lines[i][0] > indent:
            raise MiniYamlError("bad indentation")
        return out, i

    def sequence(self, i: int, indent: int) -> Tuple[list, int]:
        out: list = []
        while i < len(self.lines) and self.lines[i][0] == indent and (self.lines[i][1] == "-" or self.lines[i][1].startswith("- ")):
            rest = self.lines[i][1][2:].strip() if self.lines[i][1] != "-" else ""
            i += 1
            if not rest:
                if i < len(self.lines) and self.lines[i][0] > indent:
                    value, i = self.block(i, self.lines[i][0])
                else:
                    value = None
            elif rest.startswith("- "):
                raise MiniYamlError("nested inline sequence")
            elif rest.endswith(":") or ": " in rest:
                value, i = self.mapping(i, indent + 2, first=(indent + 2, rest))
            else:
                value = _scalar(rest)
            out.append(value)
        return out, i


def loads(text: str) -> Any:
    lines = _lines(text)
    if not lines:
        return None
    reader = _Reader(lines)
    value, i = reader.block(0, lines[0][0])
    if i != len(lines):
        raise MiniYamlError("trailing content")
    return value
