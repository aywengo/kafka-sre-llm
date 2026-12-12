#!/usr/bin/env python3
"""Build the packs JSONL for one arm of the M9-2 dev check.

Reads a questions JSONL, an expansions JSONL and an index. Does not call a model.
The question text is passed through as written. An expansion row carries either
expansion or search_terms, one string. For each question, in input order, calls
the frozen k6 select. --arm none leaves both header switches off (the plain
frozen select). b sets header_bm25, c sets
header_rerank, and bc sets both. bc+causal is bc and passes causal=True.
The earlier arms do not pass causal. Other select arguments stay at their defaults.

Writes one JSON object per question, question_id and chunk_ids in pack order.
--out is created exclusively; an existing file is refused. Stderr is one line per
question, "<n>/<total> ok", and carries no question text. The summary line on
stdout is the arm, the count and the sha256 of the output file. The same inputs
and arm write the same bytes.
"""

from __future__ import annotations

import argparse
import gc
import hashlib
import json
import os
import sys
import warnings
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from kafka_sre_rag.retrieval import select  # noqa: E402


class PackInputError(ValueError):
    """A questions or expansions record failed validation, or --out already exists."""


# (header_bm25, header_rerank, causal). none is both header switches off: the
# plain frozen select. causal is passed to select only when it is true, and
# only bc+causal sets it. The earlier arms omit the argument.
_ARMS = {
    "none": (False, False, False),
    "b": (True, False, False),
    "c": (False, True, False),
    "bc": (True, True, False),
    "bc+causal": (True, True, True),
}


def read_jsonl(path: str, kind: str) -> list[dict]:
    """Objects from a JSONL file. Blank lines are skipped. The path is not repeated in the error."""
    try:
        text = Path(path).read_text(encoding="utf-8")
    except OSError:
        raise PackInputError(f"cannot read {kind} file") from None
    rows = []
    for n, line in enumerate(text.splitlines(), start=1):
        if not line.strip():
            continue
        try:
            obj = json.loads(line)
        except json.JSONDecodeError:
            raise PackInputError(f"{kind} line {n}: not JSON") from None
        if not isinstance(obj, dict):
            raise PackInputError(f"{kind} line {n}: expected an object")
        rows.append(obj)
    return rows


def _question_id(value: object, where: str) -> str:
    if not isinstance(value, str) or value == "" or value != value.strip():
        raise PackInputError(f"{where} question_id must be a non-empty string with no surrounding space")
    return value


def _expansion_text(obj: dict, qid: str) -> str:
    """The query expansion string. Exactly one of expansion or search_terms."""
    has_expansion = "expansion" in obj
    has_terms = "search_terms" in obj
    if has_expansion and has_terms:
        raise PackInputError(f"question {qid!r} has both expansion and search_terms")
    if not has_expansion and not has_terms:
        raise PackInputError(f"question {qid!r} has neither expansion nor search_terms")
    value = obj["expansion"] if has_expansion else obj["search_terms"]
    if not isinstance(value, str):
        raise PackInputError(f"question {qid!r} expansion must be a string")
    return value


def pair(questions: list[dict], expansions: list[dict]) -> list[tuple[str, str, str]]:
    """(question_id, question, expansion) in question order.

    A question with no expansion row, and an expansion row with no question, are
    errors and name that question. A row with both expansion and search_terms, or
    with neither, is an error and names that question. The question text is kept
    as given.
    """
    ordered: list[tuple[str, str]] = []
    seen: set[str] = set()
    for n, obj in enumerate(questions, start=1):
        where = f"questions record {n}"
        if "question_id" not in obj or "question" not in obj:
            raise PackInputError(f"{where} is missing question_id or question")
        qid = _question_id(obj["question_id"], where)
        question = obj["question"]
        if not isinstance(question, str):
            raise PackInputError(f"question {qid!r} question must be a string")
        if qid in seen:
            raise PackInputError(f"duplicate question {qid!r}")
        seen.add(qid)
        ordered.append((qid, question))

    by_id: dict[str, str] = {}
    extra: list[str] = []
    for n, obj in enumerate(expansions, start=1):
        where = f"expansions record {n}"
        if "question_id" not in obj:
            raise PackInputError(f"{where} has no question")
        qid = _question_id(obj["question_id"], where)
        expansion = _expansion_text(obj, qid)
        if qid not in seen:
            if qid not in extra:
                extra.append(qid)
            continue
        if qid in by_id:
            raise PackInputError(f"duplicate expansion for question {qid!r}")
        by_id[qid] = expansion

    missing = [qid for qid, _question in ordered if qid not in by_id]
    if missing or extra:
        parts = []
        if missing:
            parts.append("question has no expansion: " + ", ".join(repr(qid) for qid in missing))
        if extra:
            parts.append("expansion has no question: " + ", ".join(repr(qid) for qid in extra))
        raise PackInputError("; ".join(parts))
    return [(qid, question, by_id[qid]) for qid, question in ordered]


def build(rows: list[tuple[str, str, str]], index_path: str, arm: str) -> str:
    """One packs line per question. Stderr grows by one flushed line per question."""
    header_bm25, header_rerank, causal = _ARMS[arm]
    total = len(rows)
    lines = []
    # retrieve.index does not close its file. The resulting ResourceWarning
    # prints the index path on stderr, so ignore it and collect before the
    # filter ends. Stderr stays the progress lines.
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", ResourceWarning)
        for n, (qid, question, expansion) in enumerate(rows, start=1):
            if causal:
                pack = select(
                    question,
                    expansion,
                    k="k6",
                    index_path=index_path,
                    rerank=True,
                    header_bm25=header_bm25,
                    header_rerank=header_rerank,
                    causal=True,
                )
            else:
                pack = select(
                    question,
                    expansion,
                    k="k6",
                    index_path=index_path,
                    rerank=True,
                    header_bm25=header_bm25,
                    header_rerank=header_rerank,
                )
            chunk_ids = [chunk["id"] for chunk in pack]
            lines.append(json.dumps({"question_id": qid, "chunk_ids": chunk_ids}, sort_keys=True))
            print(f"{n}/{total} ok", file=sys.stderr, flush=True)
        gc.collect()
    return "".join(line + "\n" for line in lines)


def write_exclusive(path: str, text: str) -> str:
    """Create path with text. Refuses when the file exists. Returns the file's sha256."""
    target = Path(path)
    if target.exists() or target.is_symlink():
        raise PackInputError("output file already exists")
    data = text.encode("utf-8")
    try:
        with open(target, "xb") as handle:
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
    except FileExistsError:
        raise PackInputError("output file already exists") from None
    except OSError:
        raise PackInputError("cannot create output file") from None
    return hashlib.sha256(target.read_bytes()).hexdigest()


def assemble(questions_path: str, expansions_path: str, index_path: str, arm: str, out_path: str) -> tuple[str, int]:
    if Path(out_path).exists() or Path(out_path).is_symlink():
        raise PackInputError("output file already exists")
    rows = pair(read_jsonl(questions_path, "questions"), read_jsonl(expansions_path, "expansions"))
    return build(rows, index_path, arm), len(rows)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Build packs JSONL for one M9-2 retrieval arm. Does not call a model."
    )
    parser.add_argument("--questions", required=True, help="JSONL with question_id and question")
    parser.add_argument("--expansions", required=True,
                        help="JSONL with question_id and either expansion or search_terms")
    parser.add_argument("--index", required=True, help="index file passed to retrieval.select")
    parser.add_argument("--arm", required=True, choices=tuple(_ARMS),
                        help="none (both switches off), b (header_bm25), c (header_rerank), bc (both), or bc+causal (both and causal)")
    parser.add_argument("--out", required=True, help="packs JSONL, created exclusively")
    args = parser.parse_args(argv)
    try:
        text, count = assemble(args.questions, args.expansions, args.index, args.arm, args.out)
        digest = write_exclusive(args.out, text)
    except PackInputError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    print(f"arm {args.arm} count {count} sha256 {digest}", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
