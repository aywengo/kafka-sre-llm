"""Pooled recall@6 for covering sets against a retrieval pack.

A point is served when every chunk id of at least one of its covering sets is
among the first 6 chunk ids of that question's pack. recall@6 is served points
divided by points that have at least one covering set. Points with an empty
covering-set list are counted aside and are not in the denominator.

Inputs are JSON objects the caller supplies. This module opens no evaluation set.
"""

from __future__ import annotations

import argparse
import json
import sys
from fractions import Fraction
from pathlib import Path
from typing import Any, Optional

TOP = 6
_POINT_KEYS = frozenset({"question_id", "point_id", "covering_sets"})
_PACK_KEYS = frozenset({"question_id", "chunk_ids"})


class RecallInputError(ValueError):
    """A points or packs record failed validation, or a question has points and no pack."""


def _recall(numerator: int, denominator: int) -> Optional[str]:
    """The exact reduced ratio, or None when there is nothing to divide."""
    if denominator == 0:
        return None
    frac = Fraction(numerator, denominator)
    if frac.denominator == 1:
        return str(frac.numerator)
    return f"{frac.numerator}/{frac.denominator}"


def _require_id(value: Any, where: str) -> str:
    if not isinstance(value, str) or value == "" or value != value.strip():
        raise RecallInputError(f"{where} must be a non-empty string with no surrounding space")
    return value


def _check_keys(obj: dict, allowed: frozenset, where: str) -> None:
    missing = sorted(allowed - set(obj))
    extra = sorted(set(obj) - allowed)
    if missing:
        raise RecallInputError(f"{where} is missing {', '.join(missing)}")
    if extra:
        raise RecallInputError(f"{where} has unexpected field {', '.join(extra)}")


def _covering_sets(value: Any, where: str) -> list[list[str]]:
    if not isinstance(value, list):
        raise RecallInputError(f"{where} covering_sets must be a list")
    sets: list[list[str]] = []
    for i, item in enumerate(value):
        spot = f"{where} covering_sets[{i}]"
        if not isinstance(item, list) or len(item) not in (1, 2):
            raise RecallInputError(f"{spot} must be a list of 1 or 2 chunk ids")
        ids = [_require_id(chunk, f"{spot} chunk id") for chunk in item]
        if len(set(ids)) != len(ids):
            raise RecallInputError(f"{spot} repeats a chunk id")
        sets.append(ids)
    return sets


def _chunk_ids(value: Any, where: str) -> list[str]:
    if not isinstance(value, list):
        raise RecallInputError(f"{where} chunk_ids must be a list")
    return [_require_id(chunk, f"{where} chunk id") for chunk in value]


def parse_points(rows: list[dict]) -> dict[str, list[dict]]:
    """question_id -> point records in input order. Validates every field."""
    by_q: dict[str, list[dict]] = {}
    seen: set[tuple[str, str]] = set()
    for n, obj in enumerate(rows):
        where = f"points record {n + 1}"
        if not isinstance(obj, dict):
            raise RecallInputError(f"{where} must be an object")
        _check_keys(obj, _POINT_KEYS, where)
        qid = _require_id(obj["question_id"], f"{where} question_id")
        pid = _require_id(obj["point_id"], f"{where} point_id")
        if (qid, pid) in seen:
            raise RecallInputError(f"duplicate point {pid!r} for question {qid!r}")
        seen.add((qid, pid))
        sets = _covering_sets(obj["covering_sets"], where)
        by_q.setdefault(qid, []).append({"point_id": pid, "covering_sets": sets})
    return by_q


def parse_packs(rows: list[dict]) -> dict[str, list[str]]:
    """question_id -> chunk ids in pack order. One pack per question."""
    packs: dict[str, list[str]] = {}
    for n, obj in enumerate(rows):
        where = f"packs record {n + 1}"
        if not isinstance(obj, dict):
            raise RecallInputError(f"{where} must be an object")
        _check_keys(obj, _PACK_KEYS, where)
        qid = _require_id(obj["question_id"], f"{where} question_id")
        if qid in packs:
            raise RecallInputError(f"duplicate pack for question {qid!r}")
        packs[qid] = _chunk_ids(obj["chunk_ids"], where)
    return packs


def _served(sets: list[list[str]], top: set[str]) -> bool:
    return any(all(chunk in top for chunk in one) for one in sets)


def _row(question_id: str, points: list[dict], chunk_ids: list[str]) -> dict[str, Any]:
    top = set(chunk_ids[:TOP])
    details = []
    numerator = 0
    denominator = 0
    without = 0
    for point in sorted(points, key=lambda item: item["point_id"]):
        has_set = bool(point["covering_sets"])
        served = _served(point["covering_sets"], top) if has_set else False
        if has_set:
            denominator += 1
            numerator += int(served)
        else:
            without += 1
        details.append({
            "in_denominator": has_set,
            "point_id": point["point_id"],
            "served": served,
        })
    return {
        "denominator": denominator,
        "numerator": numerator,
        "points": details,
        "question_id": question_id,
        "recall_at_6": _recall(numerator, denominator),
        "without_covering_sets": without,
    }


def recall_at_6(points: list[dict], packs: list[dict]) -> dict[str, Any]:
    """The pooled report. Questions are sorted by question_id. A question with points and no pack raises."""
    by_q = parse_points(points)
    by_pack = parse_packs(packs)
    missing = sorted(qid for qid in by_q if qid not in by_pack)
    if missing:
        names = ", ".join(repr(qid) for qid in missing)
        raise RecallInputError(f"question has points but no pack: {names}")
    rows = [_row(qid, by_q[qid], by_pack[qid]) for qid in sorted(by_q)]
    numerator = sum(row["numerator"] for row in rows)
    denominator = sum(row["denominator"] for row in rows)
    without = sum(row["without_covering_sets"] for row in rows)
    return {
        "denominator": denominator,
        "numerator": numerator,
        "questions": rows,
        "recall_at_6": _recall(numerator, denominator),
        "without_covering_sets": without,
    }


def load_jsonl(path: str, kind: str) -> list[dict]:
    """Objects from a JSONL file. Blank lines are skipped. The path is not repeated in the error."""
    try:
        text = Path(path).read_text(encoding="utf-8")
    except OSError:
        raise RecallInputError(f"cannot read {kind} file") from None
    rows = []
    for n, line in enumerate(text.splitlines(), start=1):
        if not line.strip():
            continue
        try:
            obj = json.loads(line)
        except json.JSONDecodeError:
            raise RecallInputError(f"{kind} line {n}: not JSON") from None
        if not isinstance(obj, dict):
            raise RecallInputError(f"{kind} line {n}: expected an object")
        rows.append(obj)
    return rows


def recall_at_6_paths(points_path: str, packs_path: str) -> dict[str, Any]:
    return recall_at_6(load_jsonl(points_path, "points"), load_jsonl(packs_path, "packs"))


def dumps(report: dict[str, Any]) -> str:
    """Deterministic JSON: sorted keys, no extra space, one trailing newline."""
    return json.dumps(report, sort_keys=True, separators=(",", ":")) + "\n"


def main(argv: Optional[list[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        description="Pooled recall@6 from a points JSONL file and a packs JSONL file. "
                    "Reads only those two files."
    )
    parser.add_argument("--points", required=True, help="JSONL of question_id, point_id, covering_sets")
    parser.add_argument("--packs", required=True, help="JSONL of question_id, chunk_ids in pack order")
    parser.add_argument("--header-bm25", action="store_true",
                        help="off by default (M9-2b option b): the packs were built with the header's tokens in each "
                             "BM25 document. The score is of the packs given; this does not retrieve")
    parser.add_argument("--header-rerank", action="store_true",
                        help="off by default (M9-2b option c): the packs were built with the reranker scoring the "
                             "header and the text. The score is of the packs given; this does not retrieve")
    args = parser.parse_args(argv)
    # The four arms (neither, b, c, both). Scoring stays a function of the two files; the arm is named on stderr.
    arm = [name for name, on in (("header-bm25", args.header_bm25), ("header-rerank", args.header_rerank)) if on]
    if arm:
        print("recall arm: " + " ".join(arm), file=sys.stderr)
    try:
        report = recall_at_6_paths(args.points, args.packs)
    except RecallInputError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    sys.stdout.write(dumps(report))
    return 0
