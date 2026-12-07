"""M9-2b: header options on a synthetic index. The reranker is mocked and never loaded."""
import json
import sys
import tempfile
import unittest
from collections import Counter
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))
import build_packs_v3 as BP  # noqa: E402
import retrieve as RT  # noqa: E402
from kafka_sre_rag import config, m9_retrieve, prompts, retrieval  # noqa: E402


def write_index(directory, rows):
    path = Path(directory) / "chunks.jsonl"
    path.write_text("".join(json.dumps(r) + "\n" for r in rows), encoding="utf-8")
    RT.index.cache_clear()
    m9_retrieve._indexed.cache_clear()
    return path


class Boom:
    def predict(self, *args, **kwargs):
        raise AssertionError("the reranker must not be called")


class Recorder:
    def __init__(self):
        self.calls = []

    def predict(self, pairs, batch_size=8):
        self.calls.append([tuple(p) for p in pairs])
        return [float(len(pairs) - i) for i in range(len(pairs))]


class OptionsOffTests(unittest.TestCase):
    def test_ranks_and_pack_text_equal_today(self):
        rows = [
            {"id": "a", "source": "apache-kafka", "title": "Alpha", "path": "docs/alpha.md",
             "text": "alpha alpha alpha term"},
            {"id": "b", "source": "strimzi", "title": "Beta", "path": "docs/beta.md",
             "text": "beta only here"},
            {"id": "c", "source": "kubernetes", "title": "", "path": "docs/gamma.md",
             "text": "gamma gamma"},
        ]
        with tempfile.TemporaryDirectory() as d:
            path = str(write_index(d, rows))
            rec = Recorder()
            with mock.patch("retrieve.reranker", return_value=rec):
                got = retrieval.select("why alpha", "", index_path=path, rerank=True)
                ranked = RT.rank("why alpha", "", index_path=path)
                got_off = retrieval.select("why alpha", "", index_path=path, rerank=True,
                                           header_prompt=False, header_bm25=False, header_rerank=False)
            self.assertGreaterEqual(len(rec.calls), 2)
            self.assertEqual(rec.calls[0], rec.calls[1])
            chunks = RT.index(path)[0]
            cfg = config.load()
            for (query, passage), i in zip(rec.calls[0], [i for i, _ in RT.scores("why alpha", path).most_common(
                    cfg["retrieval"]["pool"])]):
                c = chunks[i]
                self.assertEqual(passage, (c["title"] + "\n" + c["text"])[:1500])
                self.assertEqual(query, "why alpha")
            sel = BP.select(ranked, chunks, cfg["retrieval"]["k6"]["k"], cfg["retrieval"]["k6"]["max_chars"])
            self.assertEqual([c["id"] for c in got], [chunks[i]["id"] for i in sel])
            self.assertEqual([c["id"] for c in got_off], [c["id"] for c in got])
            self.assertEqual(prompts.pack_text(got), prompts.pack_text([chunks[i] for i in sel]))
            self.assertEqual(prompts.pack_text(got_off), prompts.pack_text(got))


class HeaderBm25Tests(unittest.TestCase):
    def test_header_tokens_are_added_once(self):
        rows = [
            {"id": "a", "source": "apache-kafka", "title": "Other", "path": "docs/a.md",
             "text": "alpha alpha alpha", "header": "alpha extra"},
            {"id": "b", "source": "strimzi", "title": "Other", "path": "docs/b.md",
             "text": "beta", "header": "alpha alpha alpha alpha"},
        ]
        with tempfile.TemporaryDirectory() as d:
            path = str(write_index(d, rows))
            chunks = RT.index(path)[0]
            for c in chunks:
                path_words = c["path"].rsplit("/", 2)[-2:] if c["path"] else []
                base = Counter(RT.tokens(c["text"]) + RT.tokens(c["title"]) * RT.TITLE_W
                               + RT.tokens(" ".join(path_words)))
                self.assertEqual(m9_retrieve.document(c), base + Counter(RT.tokens(c["header"])))
            with mock.patch("retrieve.reranker", return_value=Boom()):
                got = [c["id"] for c in retrieval.select("alpha", "", index_path=path, rerank=False,
                                                         header_bm25=True)]
            order = [chunks[i]["id"] for i, _ in m9_retrieve.scores("alpha", path).most_common()]
            plain = [chunks[i]["id"] for i, _ in RT.scores("alpha", path).most_common()]
            self.assertEqual(got, order)
            self.assertNotEqual(order, plain)
            self.assertIn("b", order)
            self.assertNotIn("b", plain)


class HeaderRerankTests(unittest.TestCase):
    def test_reranker_receives_header_newline_text_cut_at_chunk_chars(self):
        long_text = "word " * 400
        short = "short text"
        rows = [
            {"id": "long", "source": "apache-kafka", "title": "Title", "path": "docs/long.md",
             "text": long_text, "header": "HEAD " * 20},
            {"id": "short", "source": "strimzi", "title": "Other", "path": "docs/short.md",
             "text": short, "header": "tiny-header"},
        ]
        self.assertGreater(len(rows[0]["header"] + "\n" + long_text), 1500)
        with tempfile.TemporaryDirectory() as d:
            path = str(write_index(d, rows))
            rec = Recorder()
            with mock.patch("retrieve.reranker", return_value=rec):
                retrieval.select("word", "", index_path=path, rerank=True, header_rerank=True)
            chunks = RT.index(path)[0]
            cfg = config.load()
            cand = [i for i, _ in RT.scores("word", path).most_common(cfg["retrieval"]["pool"])]
            self.assertEqual(len(rec.calls), 1)
            self.assertEqual(len(rec.calls[0]), len(cand))
            for (query, passage), i in zip(rec.calls[0], cand):
                c = chunks[i]
                self.assertEqual(query, "word")
                self.assertEqual(passage, (c["header"] + "\n" + c["text"])[:1500])
                self.assertNotEqual(passage, (c["title"] + "\n" + c["text"])[:1500])
            long = chunks[0]
            long_passage = (long["header"] + "\n" + long["text"])[:1500]
            self.assertEqual(len(long_passage), 1500)
            self.assertIn(long_passage, [p for _, p in rec.calls[0]])


class MissingHeaderTests(unittest.TestCase):
    def test_each_option_names_itself(self):
        rows = [{"id": "a", "source": "apache-kafka", "title": "T", "path": "docs/a.md", "text": "alpha"}]
        with tempfile.TemporaryDirectory() as d:
            path = str(write_index(d, rows))
            for flag in ("header_prompt", "header_bm25", "header_rerank"):
                with mock.patch("retrieve.reranker", return_value=Boom()):
                    with self.assertRaisesRegex(RuntimeError, flag):
                        retrieval.select("alpha", "", index_path=path, rerank=True, **{flag: True})


if __name__ == "__main__":
    unittest.main()
