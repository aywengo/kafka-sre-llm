#!/usr/bin/env python3
"""Build the M9 index: the frozen index plus a ``header`` key on every row (M9-2b).

The installer calls :func:`build_index`. Standard library only. The output bytes are
the same on Python 3.9 through 3.13: each output line is the input line with
``, "header": <json string>`` inserted before its final ``}``, newline line endings,
and ``json.dumps`` of the header called with fixed arguments.

Writes ``work/m9/index/chunks_m9.jsonl`` and ``work/m9/index/INDEX_M9.json`` unless
``--out`` and ``--pin`` name other paths. The pin's ``input_name`` is the input
file's own name. The pin is one flat JSON object, ``sort_keys=True``, ``indent=2``,
UTF-8, trailing newline. A sha256 mismatch or a failed check writes nothing.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
from pathlib import Path

_ROOT = Path(__file__).resolve().parent.parent
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

from kafka_sre_rag.chunk_header import header, versions  # noqa: E402
from kafka_sre_rag.prompts import M9_HEADER_FORMAT  # noqa: E402

# The names in kafka_sre_rag/label_m9.json. The pin's input_name stays the input file's name.
DEFAULT_OUT_REL = "work/m9/index/chunks_m9.jsonl"
DEFAULT_PIN_REL = "work/m9/index/INDEX_M9.json"


class BuildError(Exception):
    """The build failed closed. Nothing was written."""


def _sha256(data):
    return hashlib.sha256(data).hexdigest()


def _dumps_header(value):
    """Fixed arguments so the header's JSON is the same on Python 3.9 through 3.13."""
    return json.dumps(value, ensure_ascii=False, separators=(", ", ": "), sort_keys=True)


def _split_lines(raw):
    """UTF-8 text split on ``\\n``, and whether the file ended with a newline."""
    if b"\r" in raw:
        raise BuildError("input must use newline line endings")
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise BuildError("input is not UTF-8") from exc
    if text == "":
        return [], False
    if text.endswith("\n"):
        return text[:-1].split("\n"), True
    return text.split("\n"), False


def _write(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    try:
        tmp.write_bytes(data)
        os.replace(tmp, path)
    except Exception:
        if tmp.exists():
            tmp.unlink()
        raise


def _output_paths(out_dir, out_path, pin_path):
    """``out_dir`` writes the record's two file names in that folder. Otherwise ``--out`` and ``--pin``."""
    if out_dir is not None and out_path is None and pin_path is None:
        folder = Path(out_dir)
        return folder / "chunks_m9.jsonl", folder / "INDEX_M9.json"
    if out_path is None:
        out_path = _ROOT / DEFAULT_OUT_REL
    if pin_path is None:
        pin_path = _ROOT / DEFAULT_PIN_REL
    return Path(out_path), Path(pin_path)


def build_index(index_path, expected_sha256, sources_yaml, out_dir=None, out_path=None, pin_path=None):
    """Write the M9 index and its pin. Returns the pin object.

    Checks the input sha256 first and raises :class:`BuildError` before writing anything
    when it does not match, or when the round trip fails. ``round_trip`` is written only
    after that check has passed. Default paths are the label record's
    ``chunks_m9.jsonl`` and ``INDEX_M9.json``.
    """
    index_path = Path(index_path)
    raw = index_path.read_bytes()
    digest = _sha256(raw)
    if digest != str(expected_sha256).strip().lower():
        raise BuildError("input sha256 mismatch")

    vers = versions(sources_yaml)
    lines, trailing = _split_lines(raw)
    new_lines = []
    restored = []
    rows = 0
    for line in lines:
        if line == "":
            raise BuildError("empty row")
        pos = line.rfind("}")
        if pos < 0:
            raise BuildError("row has no closing brace")
        try:
            row = json.loads(line)
        except ValueError as exc:
            raise BuildError("row is not JSON") from exc
        if not isinstance(row, dict):
            raise BuildError("row is not a JSON object")
        h = header(row, vers)
        suffix = ', "header": ' + _dumps_header(h)
        new_line = line[:pos] + suffix + line[pos:]
        if new_line[pos:pos + len(suffix)] != suffix:
            raise BuildError("round trip failed")
        stripped = new_line[:pos] + new_line[pos + len(suffix):]
        if stripped != line:
            raise BuildError("round trip failed")
        try:
            loaded = json.loads(new_line)
        except ValueError as exc:
            raise BuildError("output row is not JSON") from exc
        expect = dict(row)
        expect["header"] = h
        if list(loaded.keys())[-1] != "header" or list(loaded.keys())[:-1] != list(row.keys()):
            raise BuildError("header is not the last key")
        if loaded != expect:
            raise BuildError("output row does not match the input row plus header")
        new_lines.append(new_line)
        restored.append(stripped)
        rows += 1
        if rows % 1000 == 0:
            print("m9 index: %d rows" % rows, flush=True)

    if trailing:
        restored_text = "\n".join(restored) + "\n"
        out_text = "\n".join(new_lines) + "\n"
    else:
        restored_text = "\n".join(restored)
        out_text = "\n".join(new_lines)
    if restored_text.encode("utf-8") != raw:
        raise BuildError("round trip failed")
    if _sha256(restored_text.encode("utf-8")) != digest or len(restored) != rows:
        raise BuildError("round trip failed")

    out_bytes = out_text.encode("utf-8")
    pin = {
        "input_name": index_path.name,
        "input_sha256": digest,
        "output_sha256": _sha256(out_bytes),
        "rows": rows,
        "versions": vers,
        "round_trip": True,
        "header_format": M9_HEADER_FORMAT,
    }
    pin_text = json.dumps(pin, sort_keys=True, indent=2, ensure_ascii=False) + "\n"
    index_out, pin_out = _output_paths(out_dir, out_path, pin_path)
    try:
        _write(index_out, out_bytes)
        _write(pin_out, pin_text.encode("utf-8"))
    except Exception:
        if index_out.exists():
            index_out.unlink()
        if pin_out.exists():
            pin_out.unlink()
        raise
    print("m9 index: %d rows, round_trip ok" % rows, flush=True)
    return pin


def main(argv=None):
    p = argparse.ArgumentParser(description="Stamp contextual headers onto a frozen index.")
    p.add_argument("--index", required=True, help="frozen index jsonl")
    p.add_argument("--sha256", required=True, help="sha256 the index file must have")
    p.add_argument("--sources", required=True, help="sources.yaml")
    p.add_argument("--out", default=str(_ROOT / DEFAULT_OUT_REL),
                   help="output index path (default: work/m9/index/chunks_m9.jsonl)")
    p.add_argument("--pin", default=str(_ROOT / DEFAULT_PIN_REL),
                   help="pin path (default: work/m9/index/INDEX_M9.json)")
    a = p.parse_args(argv)
    try:
        build_index(a.index, a.sha256, a.sources, out_path=a.out, pin_path=a.pin)
    except BuildError as exc:
        print("error: %s" % exc, file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
