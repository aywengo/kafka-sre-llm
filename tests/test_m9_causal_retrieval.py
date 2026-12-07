"""Causal retrieval is off by default. Off, or with no symptom, the pack is the ordinary pack."""
import collections
import inspect
import json
import unittest
from unittest import mock

from kafka_sre_rag import causal_plan, retrieval


def _chunk(cid, text="x" * 100):
    return {"id": cid, "source": "docs", "title": cid, "path": "docs/" + cid + ".md", "text": text}


class MergeTests(unittest.TestCase):
    def test_two_new_chunks_take_the_tail_slots(self):
        ordinary = [_chunk(str(i)) for i in range(6)]
        hits = [_chunk("n1", "y"), _chunk("n2", "y"), _chunk("n3", "y")]
        got = retrieval.merge_k6(ordinary, hits)
        self.assertEqual([c["id"] for c in got], ["0", "1", "2", "3", "n1", "n2"])
        self.assertEqual([c["id"] for c in ordinary], [str(i) for i in range(6)])

    def test_one_new_chunk_gives_the_spare_slot_back(self):
        ordinary = [_chunk(str(i)) for i in range(6)]
        got = retrieval.merge_k6(ordinary, [_chunk("n1", "y")])
        self.assertEqual([c["id"] for c in got], ["0", "1", "2", "3", "n1", "4"])

    def test_a_hit_already_in_the_pack_does_not_move_it(self):
        ordinary = [_chunk(str(i)) for i in range(6)]
        self.assertIs(retrieval.merge_k6(ordinary, [_chunk("5", "other")]), ordinary)

    def test_no_room_keeps_the_ordinary_pack_object(self):
        ordinary = [_chunk(str(i), "z" * 3500) for i in range(4)]
        hits = [_chunk("n1", "y")]
        self.assertIs(retrieval.merge_k6(ordinary, hits, max_chars=14000), ordinary)

    def test_calls_agree(self):
        ordinary = [_chunk(str(i)) for i in range(6)]
        hits = [_chunk("n1", "y"), _chunk("n2", "y")]
        self.assertEqual(retrieval.merge_k6(ordinary, hits), retrieval.merge_k6(ordinary, hits))


class SelectTests(unittest.TestCase):
    def setUp(self):
        self.chunks = [_chunk(f"c{i}") for i in range(8)]
        self.question = "consumer lag is climbing"
        self.expansion = "max.poll.interval.ms"
        self.ordinary = self.question + " " + self.expansion
        self.neutral = "How many partitions should a topic have?"

    def scores(self, query, path):
        self.queries.append(query)
        if query in (self.ordinary, self.neutral, self.neutral + " consumer lag"):
            return collections.Counter({i: 100 - i for i in range(8)})
        queries = causal_plan.expansion_queries(causal_plan.detect_symptoms(self.question))
        if query == queries[0]:
            return collections.Counter({6: 10, 0: 1})
        if query == queries[1]:
            return collections.Counter({7: 10, 0: 1})
        return collections.Counter({0: 5})

    def run_select(self, question, expansion, **kw):
        self.queries = []
        with mock.patch("kafka_sre_rag.retrieval.RT.index", return_value=(self.chunks,)), \
                mock.patch("kafka_sre_rag.retrieval.RT.scores", side_effect=self.scores):
            return retrieval.select(question, expansion, rerank=False, index_path="unused", **kw)

    def test_causal_defaults_to_off(self):
        self.assertIs(inspect.signature(retrieval.select).parameters["causal"].default, False)

    def test_off_is_the_ordinary_pack_and_does_not_detect(self):
        with mock.patch("kafka_sre_rag.causal_plan.detect_symptoms", side_effect=AssertionError("detect")):
            off = self.run_select(self.question, self.expansion, causal=False)
            default = self.run_select(self.question, self.expansion)
        self.assertEqual([c["id"] for c in off], ["c0", "c1", "c2", "c3", "c4", "c5"])
        self.assertEqual(json.dumps(off, sort_keys=True), json.dumps(default, sort_keys=True))
        self.assertEqual(off, default)
        held = {}
        real = retrieval._select_pack

        def wrapped(*args, **kwargs):
            out = real(*args, **kwargs)
            held["pack"] = out
            return out

        with mock.patch("kafka_sre_rag.retrieval.RT.index", return_value=(self.chunks,)), \
                mock.patch("kafka_sre_rag.retrieval.RT.scores", side_effect=self.scores), \
                mock.patch("kafka_sre_rag.retrieval._select_pack", side_effect=wrapped):
            self.queries = []
            got = retrieval.select(self.question, self.expansion, rerank=False, index_path="unused", causal=False)
        self.assertIs(got, held["pack"])

    def test_no_match_is_byte_identical_and_the_same_object(self):
        off = self.run_select(self.neutral, "", causal=False)
        on = self.run_select(self.neutral, "", causal=True)
        self.assertEqual(json.dumps(on, sort_keys=True), json.dumps(off, sort_keys=True))
        self.assertEqual(len(self.queries), 1)
        held = {}
        real = retrieval._select_pack

        def wrapped(*args, **kwargs):
            out = real(*args, **kwargs)
            held["pack"] = out
            return out

        with mock.patch("kafka_sre_rag.retrieval.RT.index", return_value=(self.chunks,)), \
                mock.patch("kafka_sre_rag.retrieval.RT.scores", side_effect=self.scores), \
                mock.patch("kafka_sre_rag.retrieval._select_pack", side_effect=wrapped):
            self.queries = []
            got = retrieval.select(self.neutral, "", rerank=False, index_path="unused", causal=True)
        self.assertIs(got, held["pack"])

    def test_expansion_alone_does_not_turn_causal_on(self):
        off = self.run_select(self.neutral, "consumer lag", causal=False)
        on = self.run_select(self.neutral, "consumer lag", causal=True)
        self.assertEqual(json.dumps(on, sort_keys=True), json.dumps(off, sort_keys=True))
        self.assertEqual([c["id"] for c in on], ["c0", "c1", "c2", "c3", "c4", "c5"])

    def test_a_match_fills_two_tail_slots_from_the_plan(self):
        off = self.run_select(self.question, self.expansion, causal=False)
        on = self.run_select(self.question, self.expansion, causal=True)
        again = self.run_select(self.question, self.expansion, causal=True)
        self.assertEqual([c["id"] for c in off], ["c0", "c1", "c2", "c3", "c4", "c5"])
        self.assertEqual([c["id"] for c in on], ["c0", "c1", "c2", "c3", "c6", "c7"])
        self.assertEqual(on, again)
        self.assertEqual(on[4]["bm25_rank"], 1)
        self.assertIsNone(on[4]["ce_score"])
        self.assertNotEqual(json.dumps(on, sort_keys=True), json.dumps(off, sort_keys=True))

    def test_causal_refuses_a_candidate_profile_and_k3(self):
        with self.assertRaisesRegex(ValueError, "frozen profile"):
            retrieval.select("consumer lag", "", profile="r1", causal=True)
        with self.assertRaisesRegex(ValueError, "k6"):
            retrieval.select("consumer lag", "", k="k3", causal=True)


if __name__ == "__main__":
    unittest.main()
