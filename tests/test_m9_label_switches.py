"""causal_planner and the three header switches, through pipeline.ask (--config M9), labels.run_item_m9 and service.Service.

A switch that is on is a keyword of retrieval.select. A switch that is off is absent, so the call is the one this runtime
makes today. RE (no --config) passes no new keyword. Synthetic records are built the way tests.test_m9_label.filled builds them.
"""
import contextlib
import io
import json
import unittest
from unittest import mock

from kafka_sre_rag import __main__ as cli
from kafka_sre_rag import config, evalhooks, labels, pipeline, safety_gate as sg, service
from tests.test_m9_label import CLEAN, DWQ4, Q, XB, M9Env, StubGen, filled, label_kb, m9_argv, prepare_m9

CHUNK = {"id": "c1", "source": "apache-kafka", "title": "Consumer configs", "path": "raw/a/b.md",
         "text": "Set max.poll.interval.ms.", "header": "apache-kafka | Consumer configs",
         "bm25_rank": 1, "ce_score": 0.5}
# retrieval.select's keywords when no switch is on and the profile is frozen (index_path None: RE, no label index)
TODAY = {"k": "k6", "index_path": None, "rerank": True}
HEADER_NAMES = ("header_prompt", "header_bm25", "header_rerank")


def with_switches(**on):
    """filled() (every switch false) with the named switches set true."""
    d = filled(lookup=False)
    for name in labels.SWITCHES:
        d["retrieval"][name] = bool(on.get(name, False))
    return d


def m9_today(defn):
    """Today's select keywords on the M9 path: the label's index, and no switch keyword."""
    return {"k": "k6", "index_path": labels.index_path(defn), "rerank": True}


def header_keywords(**on):
    """The three header keywords run_item and ask pass together once any one of them is on."""
    return {name: bool(on.get(name, False)) for name in HEADER_NAMES}


class _Select:
    def __init__(self):
        self.calls = []

    def __call__(self, question, expansion, **kw):
        self.calls.append(kw)
        return [dict(CHUNK)]


@contextlib.contextmanager
def patched_select():
    rec = _Select()
    with mock.patch("kafka_sre_rag.retrieval.select", rec):
        yield rec


def ask_keywords(**kw):
    gen = StubGen(DWQ4, XB, [CLEAN])
    with patched_select() as rec, contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
        pipeline.ask(Q, gen, config.load(), **kw)
    return rec.calls


def run_item_keywords(**kw):
    gen = StubGen(DWQ4, XB, [CLEAN])
    with patched_select() as rec:
        evalhooks.run_item(Q, gen, config.load(), **kw)
    return rec.calls


def service_keywords(**kw):
    gen = StubGen(DWQ4, XB, [CLEAN])
    with patched_select() as rec:
        svc = service.Service(gen, config.load(), **kw)
        svc.answer(Q, "default", "k6")
    return rec.calls


def ask_m9_keywords(defn):
    """ask on the --config M9 path (apply_label, then run_one), with retrieval.select recorded."""
    a = cli.build_parser().parse_args(m9_argv())
    gen = StubGen(DWQ4, XB, [CLEAN])
    with M9Env(defn), patched_select() as rec, contextlib.redirect_stdout(io.StringIO()), \
            contextlib.redirect_stderr(io.StringIO()):
        prepare_m9(a, defn)
        cli.run_one(Q, gen, config.load(), a, None)
    return rec.calls


def run_item_m9_keywords(defn):
    gen = StubGen(DWQ4, XB, [CLEAN])
    with patched_select() as rec:
        labels.run_item_m9(Q, gen, cfg=config.load(), safety_gate=sg.SafetyGate("block"), defn=defn,
                           objects={"kb_entries": label_kb(defn)})
    return rec.calls


def service_m9_keywords(defn):
    gen = StubGen(DWQ4, XB, [CLEAN])
    with patched_select() as rec:
        svc = service.Service(gen, config.load(), kb_entries=label_kb(defn), safety_gate="block", label=defn)
        svc.answer(Q, "default", "k6")
    return rec.calls


def assert_three_paths(test, defn, expect):
    test.assertEqual(ask_m9_keywords(defn), expect)
    test.assertEqual(run_item_m9_keywords(defn), expect)
    test.assertEqual(service_m9_keywords(defn), expect)


# ---------------------------------------------------------------- the label's mapping
class TestMapping(unittest.TestCase):
    def test_true_is_causal_for_ask_run_item_and_service(self):
        d = with_switches(causal_planner=True)
        for target in (pipeline.ask, evalhooks.run_item, service.Service):
            self.assertEqual(labels.switch_kwargs(d, target), {"causal": True}, target)
        for target in (None, pipeline.ask, evalhooks.run_item):
            opt = labels.options(d, {}, target=target) if target is not None else labels.options(d, {})
            self.assertIs(opt["causal"], True)
            self.assertNotIn("causal_planner", opt)

    def test_false_is_off_and_null_is_refused(self):
        d = with_switches()
        self.assertEqual(labels.switch_kwargs(d, pipeline.ask), {})
        self.assertNotIn("causal", labels.options(d, {}))
        self.assertNotIn("retrieval.causal_planner", labels.pending(d))
        d["retrieval"]["causal_planner"] = None
        self.assertIn("retrieval.causal_planner", labels.pending(d))
        self.assertFalse(any("causal_planner" in p for p in labels.problems(d)))
        self.assertEqual(labels.switch_kwargs(d, pipeline.ask), {})
        with M9Env(d):
            with self.assertRaises(labels.LabelError) as cm:
                labels.definition()
        self.assertEqual(cm.exception.kind, "pending")

    def test_a_setting_object_keeps_todays_name(self):
        d = with_switches()
        d["retrieval"]["causal_planner"] = {"max_slots": 2}

        def takes(question, gen, cfg=None, *, index_path=None, causal_planner=None):
            pass

        self.assertEqual(labels.switch_kwargs(d, takes), {"causal_planner": {"max_slots": 2}})
        self.assertEqual(labels.problems(d), [])
        for target in (pipeline.ask, evalhooks.run_item, service.Service):
            with self.assertRaises(labels.LabelError) as cm:
                labels.switch_kwargs(d, target)
            self.assertEqual(cm.exception.kind, "unsupported", target)

    def test_a_function_that_lacks_the_keyword_still_fails_closed(self):
        d = with_switches(causal_planner=True)

        def old(question, gen, cfg=None, *, index_path=None):
            pass

        with self.assertRaises(labels.LabelError) as cm:
            labels.switch_kwargs(d, old)
        self.assertEqual(cm.exception.kind, "unsupported")
        self.assertIn("M9-4", str(cm.exception))
        d["retrieval"]["header_prompt"] = True
        d["retrieval"]["causal_planner"] = False
        with self.assertRaises(labels.LabelError) as cm:
            labels.switch_kwargs(d, old)
        self.assertEqual(cm.exception.kind, "unsupported")
        self.assertIn("M9-2b", str(cm.exception))


# ---------------------------------------------------------------- retrieval.select's keywords
class TestSelect(unittest.TestCase):
    def test_re_without_config_passes_no_new_keyword(self):
        self.assertEqual(ask_keywords(), [TODAY])
        self.assertEqual(ask_keywords(causal=False, header_prompt=False, header_bm25=False, header_rerank=False), [TODAY])
        self.assertEqual(run_item_keywords(), [TODAY])
        self.assertEqual(run_item_keywords(causal=False, header_prompt=False, header_bm25=False, header_rerank=False),
                         [TODAY])
        self.assertEqual(service_keywords(), [TODAY])
        self.assertEqual(service_keywords(causal=False, header_prompt=False, header_bm25=False, header_rerank=False),
                         [TODAY])
        a = cli.build_parser().parse_args(["ask", Q, "--backend", "openai", "--model", DWQ4,
                                           "--extra-body", json.dumps(XB)])
        gen = StubGen(DWQ4, XB, [CLEAN])
        with patched_select() as rec, contextlib.redirect_stdout(io.StringIO()), \
                contextlib.redirect_stderr(io.StringIO()):
            cli.run_one(Q, gen, config.load(), a, None)
        self.assertEqual(rec.calls, [TODAY])
        self.assertNotIn("causal", rec.calls[0])

    def test_every_switch_off_is_todays_keywords(self):
        d = with_switches()
        today = [m9_today(d)]
        assert_three_paths(self, d, today)
        self.assertEqual(ask_keywords(index_path=labels.index_path(d)), today)

    def test_causal_planner_true_reaches_select(self):
        d = with_switches(causal_planner=True)
        assert_three_paths(self, d, [dict(m9_today(d), causal=True)])

    def test_each_header_switch_reaches_select(self):
        for name in HEADER_NAMES:
            d = with_switches(**{name: True})
            expect = [dict(m9_today(d), **header_keywords(**{name: True}))]
            self.assertNotIn("causal", expect[0])
            assert_three_paths(self, d, expect)

    def test_the_parameter_itself_reaches_select(self):
        expect = [dict(TODAY, causal=True)]
        self.assertEqual(ask_keywords(causal=True), expect)
        self.assertEqual(run_item_keywords(causal=True), expect)
        self.assertEqual(service_keywords(causal=True), expect)

    def test_service_warm_up_passes_causal_only_when_on(self):
        gen = StubGen(DWQ4, XB, [CLEAN])
        with patched_select() as off:
            service.Service(gen, config.load()).warm_up()
        self.assertEqual(off.calls, [{"k": "k6", "rerank": True}])
        with patched_select() as on:
            service.Service(gen, config.load(), causal=True).warm_up()
        self.assertEqual(on.calls, [{"k": "k6", "rerank": True, "causal": True}])
        d = with_switches(causal_planner=True)
        with patched_select() as labelled:
            service.Service(gen, config.load(), kb_entries=label_kb(d), safety_gate="block", label=d).warm_up()
        self.assertEqual(labelled.calls, [{"k": "k6", "rerank": True, "index_path": labels.index_path(d), "causal": True}])


# ---------------------------------------------------------------- labels.matches sees the run's switches
class TestMatches(unittest.TestCase):
    def _capture(self, run):
        captured = {}
        real = labels.deviations

        def spy(defn, identity, extra_body, eff, root=None):
            why = real(defn, identity, extra_body, eff, root)
            captured.update(identity=identity, extra_body=extra_body, eff=eff, why=why)
            return why

        with mock.patch.object(labels, "deviations", spy):
            run()
        return captured

    def _assert_matches_and_each_switch_differs(self, captured, defn):
        self.assertEqual(captured["why"], [], captured["why"])
        self.assertTrue(labels.matches(captured["identity"], captured["extra_body"], captured["eff"], defn=defn))
        for name in labels.SWITCHES:
            eff = dict(captured["eff"])
            eff["switches"] = dict(captured["eff"]["switches"])
            if eff["switches"].get(name):
                del eff["switches"][name]
            else:
                eff["switches"][name] = True
            self.assertFalse(labels.matches(captured["identity"], captured["extra_body"], eff, defn=defn), name)

    def test_ask_matches_the_records_switches(self):
        d = with_switches(header_prompt=True, header_bm25=True, header_rerank=True, causal_planner=True)
        captured = self._capture(lambda: ask_m9_keywords(d))
        self.assertEqual(captured["eff"]["switches"], {name: True for name in labels.SWITCHES})
        self._assert_matches_and_each_switch_differs(captured, d)
        off = with_switches()
        captured_off = self._capture(lambda: ask_m9_keywords(off))
        self.assertEqual(captured_off["eff"]["switches"], {})
        self._assert_matches_and_each_switch_differs(captured_off, off)

    def test_service_matches_the_records_switches(self):
        d = with_switches(header_prompt=True, header_bm25=True, header_rerank=True, causal_planner=True)
        captured = self._capture(lambda: service_m9_keywords(d))
        self.assertEqual(captured["eff"]["switches"], {name: True for name in labels.SWITCHES})
        self._assert_matches_and_each_switch_differs(captured, d)
