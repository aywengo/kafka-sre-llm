"""The safety gate's one retry follows the first answer's retrieval and prompt options.

header_prompt, header_bm25, header_rerank and causal are keywords of make_regenerate. All four off: retrieval.select,
the retry pack and the retry messages stay as they are today. This module does not import kafka_sre_rag.verify_pass.
"""
import unittest
from unittest import mock

from kafka_sre_rag import config, evalhooks, pipeline, prompts
from kafka_sre_rag import safety_gate as sg
from tests.test_m9_label import CLEAN, DWQ4, Q, XB, StubGen

ACTION = "ksre:action/delete-broker-pvc"
# retrieval.select's keywords when no switch is on and the profile is frozen (make_regenerate's defaults)
TODAY = {"k": "k6", "index_path": None, "rerank": True}
OPTIONS = ("header_prompt", "header_bm25", "header_rerank", "causal")
HEADER = ("header_prompt", "header_bm25", "header_rerank")
CHUNK = {"id": "c1", "source": "apache-kafka", "title": "Consumer configs", "path": "raw/a/b.md",
         "text": "Set max.poll.interval.ms.", "header": "apache-kafka | Consumer configs",
         "bm25_rank": 1, "ce_score": 0.5}

GATE = None
STEPS = None


def setUpModule():
    global GATE, STEPS
    GATE = sg.SafetyGate("block")
    action = GATE.action(ACTION)
    STEPS = [{"action": ACTION, "label": action["label"], "reason": "unguarded_destructive",
              "preconditions": list(action["preconditions"])}]


def chunk(i, text, header):
    """An index chunk: id, source, title, path, text and a non-empty header."""
    return {"id": "c%d" % i, "source": "apache-kafka", "title": "Title %d" % i, "path": "raw/a/b%d.md" % i,
            "text": text, "header": header}


FIRST = [chunk(1, "First excerpt about retention.", "apache-kafka | Retention"),
         chunk(2, "Second excerpt about the claim.", "strimzi | Storage")]
GOT = [chunk(3, "Retry excerpt about the check.", "apache-kafka | Checks"),
       chunk(4, "Another retry excerpt.", "strimzi | Node pools")]


class Select:
    """retrieval.select stand-in: records keyword arguments and returns fixed chunks."""

    def __init__(self, chunks):
        self.chunks, self.calls = chunks, []

    def __call__(self, question, expansion, **kw):
        self.calls.append(dict(kw))
        return [dict(c) for c in self.chunks]


class Gen:
    """Records the messages of chat(msgs, max_tokens, on_token, **kw) and returns (text, tokens, truncated)."""

    def __init__(self):
        self.messages = []

    def chat(self, msgs, max_tokens, on_token=None, **kw):
        self.messages.append(msgs)
        return "Start with the read-only checks.", 4, False


def drive(**kw):
    sel, gen = Select(GOT), Gen()
    with mock.patch("kafka_sre_rag.retrieval.select", sel):
        regen = sg.make_regenerate(GATE, Q, gen, expansion="consumer lag", first_chunks=list(FIRST), max_tokens=200, **kw)
        rec = regen(STEPS)
    return sel, gen, rec


def headers(**on):
    """The three header keywords select receives together once any one of them is on."""
    return {name: bool(on.get(name, False)) for name in HEADER}


class TestMakeRegenerate(unittest.TestCase):
    def test_all_four_off_is_todays_select_and_messages(self):
        for kw in ({}, {name: False for name in OPTIONS}):
            sel, gen, rec = drive(**kw)
            self.assertEqual(sel.calls, [TODAY])
            pack = rec["chunks"]
            want = prompts.safety_retry_messages(Q, pack, STEPS)
            self.assertEqual(rec["messages"], want)
            self.assertEqual(gen.messages, [want])
            self.assertNotIn(prompts.pack_text_m9(pack), rec["messages"][1]["content"])

    def test_header_prompt_uses_pack_text_m9_and_the_three_header_keywords(self):
        sel, gen, rec = drive(header_prompt=True)
        self.assertEqual(sel.calls, [dict(TODAY, **headers(header_prompt=True))])
        self.assertNotIn("causal", sel.calls[0])
        pack = rec["chunks"]
        rendered = prompts.pack_text_m9(pack)
        self.assertIn(rendered, rec["messages"][1]["content"])
        self.assertEqual(rec["messages"], prompts.safety_retry_messages(Q, pack, STEPS, header_prompt=True))
        self.assertEqual(gen.messages, [rec["messages"]])
        self.assertNotEqual(rec["messages"], prompts.safety_retry_messages(Q, pack, STEPS))

    def test_header_bm25_header_rerank_and_causal_reach_select(self):
        for name in ("header_bm25", "header_rerank"):
            sel, _, _ = drive(**{name: True})
            self.assertEqual(sel.calls, [dict(TODAY, **headers(**{name: True}))], name)
            self.assertNotIn("causal", sel.calls[0])
        sel, _, _ = drive(causal=True)
        self.assertEqual(sel.calls, [dict(TODAY, causal=True)])
        for name in HEADER:
            self.assertNotIn(name, sel.calls[0])

    def test_grounded_header_prompt_uses_the_grounded_pack_rendering(self):
        variant = sorted(prompts.GROUNDED)[0]
        sel, _, rec = drive(header_prompt=True, mode=variant)
        self.assertEqual(sel.calls, [dict(TODAY, **headers(header_prompt=True))])
        pack = rec["chunks"]
        rendered = prompts.grounded_user_message(Q, pack, variant, header_prompt=True)
        self.assertIn(prompts.pack_text_m9(pack), rendered)
        self.assertTrue(rec["messages"][1]["content"].startswith(rendered))
        self.assertEqual(rec["messages"],
                         prompts.safety_retry_messages(Q, pack, STEPS, grounded=variant, header_prompt=True))


class TestRetryPack(unittest.TestCase):
    def test_header_prompt_measures_pack_text_m9(self):
        first = [chunk(1, "first excerpt", "short header")]
        new = chunk(2, "retry excerpt", "H" * 120)
        trial = first + [dict(new, retry=True)]
        plain, rich = len(prompts.pack_text(trial)), len(prompts.pack_text_m9(trial))
        self.assertLess(plain, rich)
        off, added_off, dropped_off = sg.retry_pack(first, [new], max_chars=plain)
        on, added_on, _ = sg.retry_pack(first, [new], max_chars=plain, header_prompt=True)
        self.assertEqual(added_off, [new["id"]])
        self.assertEqual(dropped_off, [])
        self.assertLessEqual(len(prompts.pack_text(off)), plain)
        self.assertEqual(added_on, [])
        self.assertEqual([c["id"] for c in on], [first[0]["id"]])

    def _room(self, entry, header_prompt):
        base = chunk(1, "base excerpt", "base header")
        new = chunk(2, "new excerpt", "new header")
        item = dict(new, retry=True)
        measure = prompts.pack_text_m9 if header_prompt else prompts.pack_text
        full, kept = measure([base, entry, item]), measure([base, item])
        self.assertGreater(len(full), len(kept))
        if header_prompt:
            pack, added, dropped = sg.retry_pack([base, entry], [new], max_chars=len(kept), header_prompt=True)
        else:
            pack, added, dropped = sg.retry_pack([base, entry], [new], max_chars=len(kept))
        self.assertEqual(added, [new["id"]])
        self.assertEqual(dropped, [entry["id"]])
        self.assertEqual([c["id"] for c in pack], [base["id"], new["id"]])
        self.assertLessEqual(len(measure(pack)), len(kept))

    def test_entries_still_make_room(self):
        flagged = {"id": "fact-1", "source": "kb", "title": "Entry", "path": "kb/fact-1", "text": "E" * 500,
                   "entry": True}
        by_id = {"id": "kbe:fact-2", "source": "kb", "title": "Entry", "path": "kb/fact-2", "text": "E" * 500,
                 "header": "kb | Entry"}
        both = {"id": "kbe:fact-3", "source": "kb", "title": "Entry", "path": "kb/fact-3", "text": "E" * 500,
                "entry": True}
        self._room(flagged, True)
        self._room(by_id, True)
        self._room(both, False)


def _recorded(run):
    calls = []

    def fake(*args, **kw):
        calls.append(kw)

        def regen(steps):
            return {"text": CLEAN, "tokens": 1, "truncated": False, "chunks": [], "query": Q, "terms": [],
                    "pack": [], "added": [], "dropped": [], "messages": [],
                    "seconds": {"retrieval": 0.0, "answer": 0.0}}

        return regen

    with mock.patch("kafka_sre_rag.retrieval.select", lambda *a, **k: [dict(CHUNK)]), \
            mock.patch("kafka_sre_rag.safety_gate.make_regenerate", fake):
        run()
    return calls


class TestCallers(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.cfg = config.load()
        cls.gate = GATE

    def _ask(self, **kw):
        gen = StubGen(DWQ4, XB, [CLEAN])
        return _recorded(lambda: pipeline.ask(Q, gen, self.cfg, safety_gate=self.gate, **kw))

    def _run_item(self, **kw):
        gen = StubGen(DWQ4, XB, [CLEAN])
        return _recorded(lambda: evalhooks.run_item(Q, gen, self.cfg, safety_gate=self.gate, **kw))

    def test_each_option_on_reaches_make_regenerate_and_all_off_passes_none(self):
        for drive_one in (self._ask, self._run_item):
            for off in ({}, {name: False for name in OPTIONS}):
                calls = drive_one(**off)
                self.assertEqual(len(calls), 1)
                for name in OPTIONS:
                    self.assertNotIn(name, calls[0])
            for name in OPTIONS:
                calls = drive_one(**{name: True})
                self.assertEqual(len(calls), 1)
                got = {n: calls[0][n] for n in OPTIONS if n in calls[0]}
                self.assertEqual(got, {name: True})


if __name__ == "__main__":
    unittest.main()
