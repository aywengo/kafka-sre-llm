"""M9 serve byte check (scripts/m9_bytecheck_serve.py). Offline: synthetic packs, no server, no model.

The RE serve check (scripts/b42_bytecheck_serve.py) is not modified. Its tests live in test_b45_serve_check.py.
"""
import contextlib
import hashlib
import io
import json
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))
import m9_bytecheck_serve as M  # noqa: E402
from kafka_sre_rag import prompts as P  # noqa: E402

G = M.load_generator()


def _chunk(cid, text, n):
    return {"id": cid, "source": "apache-kafka", "title": "T%d" % n, "path": "raw/a/%d.md" % n,
            "text": text, "header": "apache-kafka | doc | T%d" % n}


def _write_fixture(tmp, *, mutate=None, bad_skip=False):
    """40 pack rows, a matching index and a golden file. ``mutate`` is (row index, extra byte) applied to the
    index after the golden hashes are computed. ``bad_skip`` records row 40 as skipped while its ids are present."""
    tmp = Path(tmp)
    chunks = []
    rows = []
    for i in range(1, 41):
        ids = ["c%d-%d" % (i, j) for j in (1, 2)]
        for j, cid in enumerate(ids, 1):
            chunks.append(_chunk(cid, "synthetic excerpt %d.%d" % (i, j), i * 10 + j))
        rows.append({"k6": ids, "question": "synthetic question %d" % i})
    if bad_skip:
        rows[39] = {"k6": ["missing-a", "missing-b"], "question": "synthetic question 40"}
    index = tmp / "index.jsonl"
    index.write_text("".join(json.dumps(c, sort_keys=True) + "\n" for c in chunks), encoding="utf-8")
    questions = {}
    by_id = {c["id"]: c for c in chunks}
    for i, row in enumerate(rows, 1):
        missing = G.k6_missing(by_id, row["k6"])
        if missing:
            questions[str(i)] = {"skipped": "k6 ids not in this index", "missing": missing}
        else:
            questions[str(i)] = G.question_record(row["question"], G.chunks_for(by_id, row["k6"]))
    if bad_skip:
        questions["40"] = {"skipped": "k6 ids not in this index", "missing": 2}
        rows[39] = {"k6": ["c40-1", "c40-2"], "question": "synthetic question 40"}
    if mutate is not None:
        n, extra = mutate
        chunks[n]["text"] += extra
        index.write_text("".join(json.dumps(c, sort_keys=True) + "\n" for c in chunks), encoding="utf-8")
    golden = {
        "_note": "test fixture",
        "constants": {"SYSTEM_PROMPT": {"sha256": G.h(P.SYSTEM_PROMPT)["sha256"], "len": len(P.SYSTEM_PROMPT)}},
        "index": {"sha256": G.file_sha256(index), "rows": len(chunks)},
        "questions": questions,
    }
    golden_path = tmp / "prompts_m9.json"
    packs_path = tmp / "packs.json"
    golden_path.write_text(json.dumps(golden), encoding="utf-8")
    packs_path.write_text(json.dumps({"rows": rows}), encoding="utf-8")
    return golden_path, packs_path, index, packs_path


def _run(tmp, **kw):
    golden, packs, index, questions = _write_fixture(tmp, **kw)
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        code = M.main(["--golden", str(golden), "--packs", str(packs), "--index", str(index),
                       "--questions", str(questions)])
    return code, buf.getvalue()


class Compare(unittest.TestCase):
    def test_one_byte_in_the_answer_body_names_the_row_and_the_field(self):
        body = b'{"messages":[{"role":"system","content":"s"},{"role":"user","content":"u"}]}'
        flipped = bytearray(body)
        flipped[10] ^= 0x01
        self.assertEqual(len(flipped), len(body))
        self.assertNotEqual(bytes(flipped), body)
        ask = {m: [b"expand", body] for m in ("plain", "stream")}
        serve = {m: [b"expand", body] for m in ("plain", "stream")}
        serve["plain"][1] = bytes(flipped)
        user = {"sha256": hashlib.sha256(b"u").hexdigest(), "len": 1}
        system = hashlib.sha256(b"s").hexdigest()
        fields = M.row_fields(ask, serve, user, system)
        self.assertEqual(fields, ["plain.answer"])
        line = "7 %s" % fields[0]
        self.assertEqual(line, "7 plain.answer")
        self.assertNotIn(b"u".decode(), line)

    def test_forty_rows_ask_equals_serve_and_the_golden_prompt(self):
        before = M.heavy_loaded()
        with tempfile.TemporaryDirectory() as tmp:
            code, out = _run(tmp)
        self.assertEqual(code, 0, out)
        lines = out.splitlines()
        self.assertEqual(lines[-1], M.pass_line(40, 40, 40))
        self.assertEqual(lines[:-1], ["%d ok" % i for i in range(1, 41)])
        self.assertNotIn("synthetic question 1", out)
        self.assertEqual(M.heavy_loaded(before), [])
        self.assertFalse(any(line.startswith("heavy ") for line in lines))
        from kafka_sre_rag import config
        chunk = _chunk("only", "synthetic excerpt", 1)
        for stream in (False, True):
            for kind in ("ask", "serve"):
                bodies, mode = M.capture(kind, "synthetic question", [chunk], config.load(), stream)
                self.assertEqual(mode, "annotate")
                self.assertEqual(len(bodies), 2, (kind, stream))

    def test_a_one_byte_change_in_the_recorded_pack_fails_the_golden_anchor(self):
        with tempfile.TemporaryDirectory() as tmp:
            code, out = _run(tmp, mutate=(0, "x"))
        self.assertEqual(code, 1)
        self.assertIn("1 plain.golden.user_k6", out.splitlines())
        self.assertIn("1 stream.golden.user_k6", out.splitlines())
        self.assertNotIn("synthetic question", out)
        self.assertNotIn("synthetic excerpt", out)
        self.assertFalse(out.splitlines()[-1].startswith("M9 serve bytecheck:"))

    def test_a_skip_record_that_does_not_match_the_index_names_the_field(self):
        with tempfile.TemporaryDirectory() as tmp:
            code, out = _run(tmp, bad_skip=True)
        self.assertEqual(code, 1)
        self.assertIn("40 golden.skipped", out.splitlines())
        self.assertNotIn("synthetic question", out)


class Absent(unittest.TestCase):
    def test_a_missing_index_exits_1_without_a_home_path(self):
        with tempfile.TemporaryDirectory() as tmp:
            missing = Path(tmp) / "no-index.jsonl"
            buf = io.StringIO()
            with contextlib.redirect_stdout(buf):
                code = M.main(["--golden", str(ROOT / "tests/golden/prompts_m9.json"),
                               "--index", str(missing)])
        self.assertEqual(code, 1)
        text = buf.getvalue()
        self.assertEqual(text.strip(), "M9 serve bytecheck: no-index.jsonl absent")
        self.assertNotIn("/Users/", text)
