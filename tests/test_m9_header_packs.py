"""Packs for the M9-2 arms. Synthetic indexes only. The reranker is mocked and never loaded."""
import hashlib
import json
import sys
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from io import StringIO
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))
import m9_header_packs as HP  # noqa: E402
import retrieve as RT  # noqa: E402
from kafka_sre_rag import m9_retrieve, retrieval  # noqa: E402
from kafka_sre_rag.recall_at6 import load_jsonl, recall_at_6_paths  # noqa: E402


ROWS = [
    {"id": "a", "source": "apache-kafka", "title": "Alpha", "path": "docs/alpha.md",
     "text": "alpha alpha alpha term"},
    {"id": "b", "source": "strimzi", "title": "Beta", "path": "docs/beta.md",
     "text": "beta only here"},
    {"id": "c", "source": "kubernetes", "title": "Gamma", "path": "docs/gamma.md",
     "text": "gamma gamma term"},
]
QUESTIONS = [
    {"question_id": "q-b", "question": "why alpha"},
    {"question_id": "q-a", "question": "where is gamma"},
]
EXPANSIONS = [
    {"question_id": "q-a", "expansion": "term"},
    {"question_id": "q-b", "expansion": ""},
]
# Arm none on ROWS, QUESTIONS and EXPANSIONS with the position scorer.
# Pinned so an earlier arm stays byte-identical when an arm is added.
NONE_FIXTURE_SHA256 = "3e824e7ca0c7892c0b89bb29c8a85e4dca41c9f850dd496b0c8fbf957ec8e6a0"


class Recorder:
    """Same stand-in as the header retrieval tests: scores by position, no model."""

    def __init__(self):
        self.calls = []

    def predict(self, pairs, batch_size=8):
        self.calls.append([tuple(pair) for pair in pairs])
        return [float(len(pairs) - i) for i in range(len(pairs))]


def write_index(directory, rows):
    path = Path(directory) / "chunks.jsonl"
    path.write_text("".join(json.dumps(row) + "\n" for row in rows), encoding="utf-8")
    RT.index.cache_clear()
    m9_retrieve._indexed.cache_clear()
    return path


def write_jsonl(path, rows, blanks=False):
    body = "".join(json.dumps(row, sort_keys=True) + "\n" for row in rows)
    if blanks:
        body = "\n" + body + "\n"
    Path(path).write_text(body, encoding="utf-8")


def run_driver(questions, expansions, index, arm, out):
    stdout, stderr = StringIO(), StringIO()
    with redirect_stdout(stdout), redirect_stderr(stderr):
        code = HP.main([
            "--questions", str(questions),
            "--expansions", str(expansions),
            "--index", str(index),
            "--arm", arm,
            "--out", str(out),
        ])
    return code, stdout.getvalue(), stderr.getvalue()


class ArmSwitchTests(unittest.TestCase):
    def test_each_arm_passes_the_right_switches(self):
        expected = {
            "none": {"header_bm25": False, "header_rerank": False},
            "b": {"header_bm25": True, "header_rerank": False},
            "c": {"header_bm25": False, "header_rerank": True},
            "bc": {"header_bm25": True, "header_rerank": True},
            "bc+causal": {"header_bm25": True, "header_rerank": True, "causal": True},
        }
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            questions = root / "questions.jsonl"
            expansions = root / "expansions.jsonl"
            write_jsonl(questions, QUESTIONS, blanks=True)
            write_jsonl(expansions, EXPANSIONS, blanks=True)
            index = "index.jsonl"
            for arm, flags in expected.items():
                with self.subTest(arm=arm):
                    seen = []

                    def spy(question, expansion, **kwargs):
                        seen.append((question, expansion, kwargs))
                        return [{"id": "c0"}, {"id": "c1"}]

                    out = root / f"packs-{arm}.jsonl"
                    with mock.patch("m9_header_packs.select", side_effect=spy):
                        code, stdout, stderr = run_driver(questions, expansions, index, arm, out)
                    self.assertEqual(code, 0, stderr)
                    self.assertEqual([(q, e) for q, e, _kw in seen], [
                        ("why alpha", ""),
                        ("where is gamma", "term"),
                    ])
                    for _question, _expansion, kwargs in seen:
                        self.assertEqual(kwargs, {
                            "k": "k6",
                            "index_path": index,
                            "rerank": True,
                            **flags,
                        })
                    text = out.read_text(encoding="utf-8")
                    self.assertEqual(text, (
                        '{"chunk_ids": ["c0", "c1"], "question_id": "q-b"}\n'
                        '{"chunk_ids": ["c0", "c1"], "question_id": "q-a"}\n'
                    ))
                    digest = hashlib.sha256(out.read_bytes()).hexdigest()
                    self.assertEqual(stdout, f"arm {arm} count 2 sha256 {digest}\n")
                    self.assertEqual(stderr, "1/2 ok\n2/2 ok\n")
                    self.assertNotIn("why alpha", stderr)
                    self.assertNotIn("where is gamma", stderr)


class PlainSelectTests(unittest.TestCase):
    def test_arm_none_ids_equal_plain_select(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            index = write_index(root, ROWS)
            questions = root / "questions.jsonl"
            expansions = root / "expansions.jsonl"
            write_jsonl(questions, QUESTIONS)
            write_jsonl(expansions, EXPANSIONS)
            out = root / "packs.jsonl"
            recorder = Recorder()
            with mock.patch("retrieve.reranker", return_value=recorder):
                code, stdout, stderr = run_driver(questions, expansions, index, "none", out)
                direct = {
                    "q-b": [c["id"] for c in retrieval.select("why alpha", "", index_path=str(index))],
                    "q-a": [c["id"] for c in retrieval.select("where is gamma", "term", index_path=str(index))],
                }
            self.assertEqual(code, 0, stderr)
            self.assertTrue(recorder.calls)
            self.assertEqual(stderr, "1/2 ok\n2/2 ok\n")
            rows = [json.loads(line) for line in out.read_text(encoding="utf-8").splitlines()]
            self.assertEqual([row["question_id"] for row in rows], ["q-b", "q-a"])
            for row in rows:
                self.assertEqual(row["chunk_ids"], direct[row["question_id"]])
                self.assertTrue(row["chunk_ids"])
            digest = hashlib.sha256(out.read_bytes()).hexdigest()
            self.assertEqual(stdout, f"arm none count 2 sha256 {digest}\n")

    def test_same_inputs_and_arm_are_byte_identical(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            index = write_index(root, ROWS)
            questions = root / "questions.jsonl"
            expansions = root / "expansions.jsonl"
            write_jsonl(questions, QUESTIONS)
            write_jsonl(expansions, EXPANSIONS)
            first = root / "first.jsonl"
            second = root / "second.jsonl"
            with mock.patch("retrieve.reranker", return_value=Recorder()):
                code_a, out_a, err_a = run_driver(questions, expansions, index, "none", first)
                code_b, out_b, err_b = run_driver(questions, expansions, index, "none", second)
            self.assertEqual(code_a, 0, err_a)
            self.assertEqual(code_b, 0, err_b)
            self.assertEqual(first.read_bytes(), second.read_bytes())
            self.assertEqual(out_a, out_b)
            self.assertEqual(err_a, err_b)
            digest = hashlib.sha256(first.read_bytes()).hexdigest()
            self.assertIn(digest, out_a)
            self.assertEqual(digest, NONE_FIXTURE_SHA256)
            self.assertEqual(out_a, f"arm none count 2 sha256 {NONE_FIXTURE_SHA256}\n")
            self.assertEqual(err_a, "1/2 ok\n2/2 ok\n")


class PairingTests(unittest.TestCase):
    def test_missing_expansion_names_the_question(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            questions = root / "questions.jsonl"
            expansions = root / "expansions.jsonl"
            write_jsonl(questions, [
                {"question_id": "q-kept", "question": "zebra-quorum-wording"},
                {"question_id": "q-missing", "question": "zebra-quorum-wording"},
            ])
            write_jsonl(expansions, [{"question_id": "q-kept", "expansion": "kept-expansion"}])
            out = root / "packs.jsonl"

            def boom(*_args, **_kwargs):
                raise AssertionError("select must not run")

            with mock.patch("m9_header_packs.select", side_effect=boom):
                code, stdout, stderr = run_driver(questions, expansions, "index.jsonl", "none", out)
            self.assertEqual(code, 2)
            self.assertIn("q-missing", stderr)
            self.assertIn("no expansion", stderr)
            self.assertNotIn("q-kept", stderr)
            self.assertNotIn("zebra-quorum-wording", stderr)
            self.assertEqual(stdout, "")
            self.assertFalse(out.exists())

    def test_extra_expansion_names_the_question(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            questions = root / "questions.jsonl"
            expansions = root / "expansions.jsonl"
            write_jsonl(questions, [{"question_id": "q-kept", "question": "why alpha"}])
            write_jsonl(expansions, [
                {"question_id": "q-kept", "expansion": "kept-expansion"},
                {"question_id": "q-spare", "expansion": "yak-expansion-wording"},
            ])
            out = root / "packs.jsonl"

            def boom(*_args, **_kwargs):
                raise AssertionError("select must not run")

            with mock.patch("m9_header_packs.select", side_effect=boom):
                code, stdout, stderr = run_driver(questions, expansions, "index.jsonl", "b", out)
            self.assertEqual(code, 2)
            self.assertIn("q-spare", stderr)
            self.assertIn("no question", stderr)
            self.assertNotIn("q-kept", stderr)
            self.assertNotIn("yak-expansion-wording", stderr)
            self.assertEqual(stdout, "")
            self.assertFalse(out.exists())

    def test_search_terms_is_the_expansion_and_the_question_is_unchanged(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            questions = root / "questions.jsonl"
            expansions = root / "expansions.jsonl"
            write_jsonl(questions, [
                {"question_id": "q-terms", "question": "  why   alpha "},
                {"question_id": "q-exp", "question": "where is gamma"},
            ])
            write_jsonl(expansions, [
                {"question_id": "q-exp", "expansion": "term"},
                {"question_id": "q-terms", "search_terms": "  header terms "},
            ])
            seen = []

            def spy(question, expansion, **_kwargs):
                seen.append((question, expansion))
                return [{"id": "c0"}]

            out = root / "packs.jsonl"
            with mock.patch("m9_header_packs.select", side_effect=spy):
                code, stdout, stderr = run_driver(questions, expansions, "index.jsonl", "none", out)
            self.assertEqual(code, 0, stderr)
            self.assertEqual(seen, [
                ("  why   alpha ", "  header terms "),
                ("where is gamma", "term"),
            ])
            self.assertNotIn("why   alpha", stderr)
            self.assertEqual(stdout.startswith("arm none count 2 sha256 "), True)

    def test_both_fields_names_the_question(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            questions = root / "questions.jsonl"
            expansions = root / "expansions.jsonl"
            write_jsonl(questions, [{"question_id": "q-both", "question": "zebra-quorum-wording"}])
            write_jsonl(expansions, [{
                "question_id": "q-both",
                "expansion": "one-wording",
                "search_terms": "other-wording",
            }])
            out = root / "packs.jsonl"

            def boom(*_args, **_kwargs):
                raise AssertionError("select must not run")

            with mock.patch("m9_header_packs.select", side_effect=boom):
                code, stdout, stderr = run_driver(questions, expansions, "index.jsonl", "none", out)
            self.assertEqual(code, 2)
            self.assertIn("q-both", stderr)
            self.assertIn("both", stderr)
            self.assertNotIn("zebra-quorum-wording", stderr)
            self.assertNotIn("one-wording", stderr)
            self.assertNotIn("other-wording", stderr)
            self.assertEqual(stdout, "")
            self.assertFalse(out.exists())

    def test_neither_field_names_the_question(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            questions = root / "questions.jsonl"
            expansions = root / "expansions.jsonl"
            write_jsonl(questions, [{"question_id": "q-bare", "question": "zebra-quorum-wording"}])
            write_jsonl(expansions, [{"question_id": "q-bare"}])
            out = root / "packs.jsonl"

            def boom(*_args, **_kwargs):
                raise AssertionError("select must not run")

            with mock.patch("m9_header_packs.select", side_effect=boom):
                code, stdout, stderr = run_driver(questions, expansions, "index.jsonl", "c", out)
            self.assertEqual(code, 2)
            self.assertIn("q-bare", stderr)
            self.assertIn("neither", stderr)
            self.assertNotIn("zebra-quorum-wording", stderr)
            self.assertEqual(stdout, "")
            self.assertFalse(out.exists())


class ShapeTests(unittest.TestCase):
    def test_recall_at6_reads_the_pack_file(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            index = write_index(root, ROWS)
            questions = root / "questions.jsonl"
            expansions = root / "expansions.jsonl"
            write_jsonl(questions, QUESTIONS)
            write_jsonl(expansions, EXPANSIONS)
            packs = root / "packs.jsonl"
            with mock.patch("retrieve.reranker", return_value=Recorder()):
                code, _stdout, stderr = run_driver(questions, expansions, index, "none", packs)
            self.assertEqual(code, 0, stderr)
            rows = load_jsonl(str(packs), "packs")
            self.assertEqual([set(row) for row in rows], [{"chunk_ids", "question_id"}, {"chunk_ids", "question_id"}])
            by_q = {row["question_id"]: row["chunk_ids"] for row in rows}
            points = root / "points.jsonl"
            write_jsonl(points, [
                {"question_id": "q-b", "point_id": "hit", "covering_sets": [[by_q["q-b"][0]]]},
                {"question_id": "q-b", "point_id": "miss", "covering_sets": [["missing-chunk"]]},
                {"question_id": "q-a", "point_id": "hit", "covering_sets": [[by_q["q-a"][0]]]},
                {"question_id": "q-a", "point_id": "pair",
                 "covering_sets": [by_q["q-a"][:2] if len(by_q["q-a"]) >= 2 else [by_q["q-a"][0]]]},
            ])
            report = recall_at_6_paths(str(points), str(packs))
            self.assertEqual(report["numerator"], 3)
            self.assertEqual(report["denominator"], 4)
            served = {
                (row["question_id"], point["point_id"]): point["served"]
                for row in report["questions"]
                for point in row["points"]
            }
            self.assertEqual(served[("q-b", "hit")], True)
            self.assertEqual(served[("q-b", "miss")], False)
            self.assertEqual(served[("q-a", "hit")], True)
            self.assertEqual(served[("q-a", "pair")], True)


class ExclusiveOutputTests(unittest.TestCase):
    def test_refuses_an_existing_out(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            questions = root / "questions.jsonl"
            expansions = root / "expansions.jsonl"
            write_jsonl(questions, QUESTIONS)
            write_jsonl(expansions, EXPANSIONS)
            out = root / "packs.jsonl"
            out.write_bytes(b"keep\n")

            def boom(*_args, **_kwargs):
                raise AssertionError("select must not run when the output exists")

            with mock.patch("m9_header_packs.select", side_effect=boom):
                code, stdout, stderr = run_driver(questions, expansions, "index.jsonl", "bc", out)
            self.assertEqual(code, 2)
            self.assertIn("already exists", stderr)
            self.assertEqual(stdout, "")
            self.assertEqual(out.read_bytes(), b"keep\n")


if __name__ == "__main__":
    unittest.main()
