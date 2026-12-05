"""B54 (W61): RE as a second named, measured configuration. Offline: stub generators, no model, no server, no index.
RE's values are read from eval/m7/release_test/configs.json, not copied here."""
import contextlib
import copy
import io
import json
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from kafka_sre_rag import __main__ as cli, config, measured_config as mc, pipeline, prompts  # noqa: E402
from kafka_sre_rag import safety_gate as sg  # noqa: E402

RE = json.loads((ROOT / "eval/m7/release_test/configs.json").read_text(encoding="utf-8"))["RE"]
Q = "What does min.insync.replicas do for a topic?"
CHUNKS = [{"id": "a", "source": "apache-kafka", "title": "T", "path": "raw/a/b.md", "text": "Set it.", "bm25_rank": 1, "ce_score": 0.9}]
RECORD = json.loads(mc.ENTRIES_RECORD.read_text(encoding="utf-8"))
LOOKUP_INFO = {"cards_found": 1, "cards": 1, "chars": 10, "seconds": 0.0,
               "catalogue_recorded_sha256": RE["lookup_cards"]["catalogue_recorded_sha256"]}


class Gen:
    """An openai-backend stand-in with RE's identity and extra_body unless told otherwise."""

    def __init__(self, model=None, extra_body=None, backend="openai"):
        self.identity = {"backend": backend, "model": model or RE["model"]["oMLX_model_id"], "adapter": None}
        self.extra_body = copy.deepcopy(RE["extra_body"] if extra_body is None else extra_body)
        self.calls = []

    def chat(self, messages, max_tokens, on_token=None, **kw):
        self.calls.append(messages)
        text = "terms, a" if len(self.calls) == 1 else "the answer"
        if on_token and len(self.calls) == 2:
            on_token(text)
        return text, 5, False


def entries(record=None):
    return SimpleNamespace(record=copy.deepcopy(RECORD if record is None else record),
                           merge=lambda chunks, q, e, rerank=True: (list(chunks), {"added": [], "skipped": {}}))


def run(gen=None, *, lookup=True, kb=True, lookup_info=None, record=None, **kw):
    """pipeline.ask with the retrieval and the lookup mocked; RE's flags unless switched off."""
    info = LOOKUP_INFO if lookup_info is None else lookup_info
    args = dict(kw)
    if lookup:
        args["lookup_cards"] = True
    if kb:
        args["kb_entries"] = entries(record)
    with mock.patch("kafka_sre_rag.retrieval.select", return_value=CHUNKS), \
            mock.patch("kafka_sre_rag.kb_lookup.answer_block", return_value=("", dict(info))):
        g = gen or Gen()
        return pipeline.ask(Q, g, config.load(), **args), g


class ReExact(unittest.TestCase):
    def assertRE(self, ans):
        self.assertTrue(ans.measured)
        self.assertEqual(ans.measured_as, "RE")
        self.assertEqual(ans.unmeasured_reasons, [])

    def test_non_streamed(self):
        ans, _ = run()
        self.assertRE(ans)
        self.assertEqual(ans.measured_line, mc.LINE)
        self.assertNotIn("streams", ans.measured_line)
        self.assertIn("B1", ans.measured_line)
        self.assertIn("B3", ans.measured_line)
        self.assertIn("release test", ans.measured_line)
        self.assertNotIn("UNMEASURED", ans.measured_line)

    def test_streamed(self):
        seen = []
        ans, _ = run(on_token=seen.append)
        self.assertEqual(seen, ["the answer"])
        self.assertRE(ans)
        self.assertEqual(ans.measured_line, mc.LINE + "; measured as single-turn, non-streamed `ask`; this run streams")

    def test_the_label_is_not_sent_and_the_prompt_is_the_same_as_without_the_label(self):
        ans, g = run()
        sent = json.dumps(g.calls)
        self.assertNotIn("MEASURED CONFIGURATION", sent)
        self.assertEqual(g.calls[1], ans.messages)
        with mock.patch.object(mc, "NAME", "ZZ"):  # no match possible: the same messages
            other, g2 = run()
        self.assertEqual(g2.calls, g.calls)

    def test_dry_run_declared_flags(self):
        decl = {"backend": "openai", "model": RE["model"]["oMLX_model_id"], "extra_body": RE["extra_body"]}
        stub = cli.StubGenerator(out=io.StringIO())
        ans, _ = run(stub, declared=decl)
        self.assertRE(ans)
        ans, _ = run(cli.StubGenerator(out=io.StringIO()))  # no declaration: a stub is never RE
        self.assertFalse(ans.measured)
        self.assertIn(pipeline.NOT_REFERENCE, ans.unmeasured_reasons)
        ans, _ = run(cli.StubGenerator(out=io.StringIO()), declared={**decl, "model": "other"})
        self.assertFalse(ans.measured)
        # a declaration never changes a real generator
        ans, _ = run(Gen(model="other"), declared=decl)
        self.assertFalse(ans.measured)


class ReMinusOne(unittest.TestCase):
    """Each departure keeps today's reasons, unchanged: no measured_as, no RE line."""

    def check(self, ans, expected):
        self.assertFalse(ans.measured)
        self.assertIsNone(ans.measured_as)
        self.assertEqual(ans.measured_line, "")
        self.assertEqual(ans.unmeasured_reasons, expected)

    def test_other_catalogue_hash(self):
        ans, _ = run(lookup_info={**LOOKUP_INFO, "catalogue_recorded_sha256": "0" * 64})
        self.check(ans, [pipeline.NOT_REFERENCE, pipeline.LOOKUP_REASON, pipeline.KB_ENTRIES_REASON])

    def test_other_entries_record(self):
        ans, _ = run(record={**RECORD, "entries": RECORD["entries"] + 1})
        self.check(ans, [pipeline.NOT_REFERENCE, pipeline.LOOKUP_REASON, pipeline.KB_ENTRIES_REASON])

    def test_entries_record_file_with_another_hash(self):
        with tempfile.TemporaryDirectory() as d:
            other = Path(d) / "kb_entries.json"
            other.write_text(json.dumps(RECORD, indent=1), encoding="utf-8")  # same content, other bytes
            self.assertFalse(mc.matches(Gen().identity, Gen().extra_body, LOOKUP_INFO, entries(), entries_record=other))

    def test_other_extra_body(self):
        for xb in ({"nothing": 1}, {"chat_template_kwargs": {"enable_thinking": True}}, {**RE["extra_body"], "x": 1}):
            ans, _ = run(Gen(extra_body=xb))
            self.check(ans, [pipeline.NOT_REFERENCE, pipeline.LOOKUP_REASON, pipeline.KB_ENTRIES_REASON])

    def test_no_extra_body_at_all(self):
        g = Gen()
        g.extra_body = {}
        ans, _ = run(g)
        self.check(ans, [pipeline.NOT_REFERENCE, pipeline.LOOKUP_REASON, pipeline.KB_ENTRIES_REASON])

    def test_cards_off(self):
        ans, _ = run(lookup=False)
        self.check(ans, [pipeline.NOT_REFERENCE, pipeline.KB_ENTRIES_REASON])

    def test_entries_off(self):
        ans, _ = run(kb=False)
        self.check(ans, [pipeline.NOT_REFERENCE, pipeline.LOOKUP_REASON])

    def test_other_model_and_backend_and_adapter(self):
        for g in (Gen(model="Qwen3.8-27B-4bit"), Gen(backend="mlx")):
            self.check(run(g)[0], [pipeline.NOT_REFERENCE, pipeline.LOOKUP_REASON, pipeline.KB_ENTRIES_REASON])
        g = Gen()
        g.identity["adapter"] = "ad"
        self.check(run(g)[0], [pipeline.NOT_REFERENCE, pipeline.LOOKUP_REASON, pipeline.KB_ENTRIES_REASON])

    def test_any_other_reason_keeps_all_reasons(self):
        for kw, extra in (({"k": "k3"}, "k k3"), ({"mode": "strict"}, "mode strict"), ({"rerank": False}, "no reranker"),
                          ({"max_tokens": 100}, "max_tokens override 100")):
            ans, _ = run(**kw)
            self.assertFalse(ans.measured, kw)
            self.assertIsNone(ans.measured_as, kw)
            self.assertIn(extra, ans.unmeasured_reasons)
            self.assertIn(pipeline.NOT_REFERENCE, ans.unmeasured_reasons)

    def test_a_missing_or_broken_configs_record_means_never_RE(self):
        with tempfile.TemporaryDirectory() as d:
            for text in (None, "not json", json.dumps({"RE": {}}), json.dumps({"R": RE})):
                p = Path(d) / "c.json"
                if text is not None:
                    p.write_text(text, encoding="utf-8")
                mc._re_entry.cache_clear()
                self.assertFalse(mc.matches(Gen().identity, Gen().extra_body, LOOKUP_INFO, entries(),
                                            configs=p if text is not None else Path(d) / "absent.json"))
        mc._re_entry.cache_clear()
        self.assertTrue(mc.matches(Gen().identity, Gen().extra_body, LOOKUP_INFO, entries()))


class V3ReferenceUnchanged(unittest.TestCase):
    def refgen(self):
        ref = config.load()["reference_generator"]
        g = Gen(backend="mlx")
        g.identity = {"backend": "mlx", "model": "/x/snapshots/" + ref["snapshot"], "adapter": None}
        g.extra_body = {}
        return g

    def test_reference_alone_is_measured_without_a_name(self):
        ans, _ = run(self.refgen(), lookup=False, kb=False)
        self.assertTrue(ans.measured)
        self.assertIsNone(ans.measured_as)
        self.assertEqual((ans.unmeasured_reasons, ans.measured_line), ([], ""))

    def test_reference_with_cards_or_entries_keeps_its_reasons(self):
        ans, _ = run(self.refgen(), kb=False)
        self.assertEqual(ans.unmeasured_reasons, [pipeline.LOOKUP_REASON])
        ans, _ = run(self.refgen())
        self.assertEqual(ans.unmeasured_reasons, [pipeline.LOOKUP_REASON, pipeline.KB_ENTRIES_REASON])
        self.assertIsNone(ans.measured_as)

    def test_banner_text_is_unchanged(self):
        self.assertEqual(config.unmeasured_banner([pipeline.NOT_REFERENCE]), "UNMEASURED CONFIGURATION: generator is not the reference model")
        self.assertEqual(pipeline.NOT_REFERENCE, "generator is not the reference model")


class CliFields(unittest.TestCase):
    def main(self, argv, gen=None):
        out, err = io.StringIO(), io.StringIO()
        with mock.patch("kafka_sre_rag.retrieval.select", return_value=CHUNKS), \
                mock.patch("kafka_sre_rag.kb_lookup.answer_block", return_value=("", dict(LOOKUP_INFO))), \
                mock.patch("kafka_sre_rag.service.AnswerChecker") as AC, \
                mock.patch("kafka_sre_rag.kb_lookup.KbLookup", return_value=object()), \
                mock.patch("kafka_sre_rag.kb_entries.KbEntries.load", return_value=entries()), \
                mock.patch.object(cli, "make_generator", return_value=gen or cli.StubGenerator(out=io.StringIO())), \
                mock.patch.object(config, "verify"), mock.patch("kafka_sre_rag.profiles.verify_index"), \
                mock.patch("kafka_sre_rag.assets.check_runtime"), \
                contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            AC.return_value.cats, AC.return_value.directory = object(), Path("x")
            AC.return_value.check = lambda text, chunks: {"note": "CHECK NOTE", "counts": {}, "findings": []}  # W66: nothing flagged
            rc = cli.main(argv)
        return rc, out.getvalue(), err.getvalue()

    RE_FLAGS = ["--backend", "openai", "--model", RE["model"]["oMLX_model_id"], "--extra-body", json.dumps(RE["extra_body"]),
                "--lookup-cards", "--kb-entries"]

    def test_json_fields_for_re(self):
        rc, out, err = self.main(["ask", "--dry-run", *self.RE_FLAGS, "--json", Q])
        self.assertEqual(rc, 0, err)
        row = json.loads(out.strip().splitlines()[-1])
        self.assertIs(row["measured"], True)
        self.assertEqual(row["measured_as"], "RE")
        self.assertEqual(row["unmeasured_reasons"], [])
        self.assertEqual(err, "")

    def test_json_without_re_has_no_new_field(self):
        flags = [f for f in self.RE_FLAGS if f != "--kb-entries"]
        rc, out, err = self.main(["ask", "--dry-run", *flags, "--json", Q])
        row = json.loads(out.strip().splitlines()[-1])
        self.assertIs(row["measured"], False)
        self.assertNotIn("measured_as", row)
        self.assertEqual(row["unmeasured_reasons"], [pipeline.NOT_REFERENCE, pipeline.LOOKUP_REASON])

    def test_text_line_for_re_and_for_a_departure(self):
        rc, out, err = self.main(["ask", "--dry-run", *self.RE_FLAGS, Q])
        self.assertEqual(rc, 0)
        self.assertIn(mc.LINE, err)
        self.assertNotIn("UNMEASURED", err)
        flags = list(self.RE_FLAGS)
        flags[flags.index("--model") + 1] = "other-model"
        rc, out, err = self.main(["ask", "--dry-run", *flags, Q])
        self.assertIn("UNMEASURED CONFIGURATION: generator is not the reference model", err)
        self.assertNotIn("MEASURED CONFIGURATION RE", err)

    def test_streamed_ask_prints_the_note(self):
        rc, out, err = self.main(["ask", *self.RE_FLAGS, Q], gen=Gen())  # a live ask streams its answer
        self.assertEqual(rc, 0, err)
        self.assertIn("this run streams", err)
        self.assertIn(mc.LINE, err)
        self.assertNotIn("UNMEASURED", err)

    def test_the_v3_reference_prints_nothing_through_the_cli(self):
        ref = config.load()["reference_generator"]
        g = Gen(backend="mlx")
        g.identity = {"backend": "mlx", "model": "/x/snapshots/" + ref["snapshot"], "adapter": None}
        rc, out, err = self.main(["ask", "--model", "x", Q], gen=g)
        self.assertEqual(rc, 0, err)
        self.assertNotIn("MEASURED CONFIGURATION", err)
        self.assertNotIn("UNMEASURED", err)

    # W66: the note for the post-answer options (--check, --revise, --mark-destructive) on RE's line
    NOTE = "; the answer shown was then changed by %s, which was not part of the measurement"
    # M9-1 (W66, the conductor's decision 3): the safety gate is on by default, so RE's line always ends with its note; with
    # --no-safety-gate the line is exactly the old one
    GATE = sg.RE_NOTE

    def re_line(self, extra, gen=None):
        rc, out, err = self.main(["ask", *(["--dry-run"] if gen is None else []), *self.RE_FLAGS, *extra, Q], gen=gen)
        self.assertEqual(rc, 0, err)
        self.assertNotIn("UNMEASURED", err)
        return [x for x in err.splitlines() if x.startswith("MEASURED CONFIGURATION RE")]

    def test_the_note_text_for_each_option_and_each_combination(self):
        pairs = {("--check",): "--check", ("--revise",): "--revise", ("--mark-destructive",): "--mark-destructive",
                 ("--check", "--revise"): "--check and --revise",
                 ("--check", "--mark-destructive"): "--check and --mark-destructive",
                 ("--revise", "--mark-destructive"): "--revise and --mark-destructive",
                 ("--check", "--revise", "--mark-destructive"): "--check, --revise and --mark-destructive"}
        for opts, names in pairs.items():
            self.assertEqual(mc.post_note(opts), self.NOTE % names, opts)
            self.assertEqual(mc.post_note(reversed(opts)), self.NOTE % names, opts)  # the order is fixed
        self.assertEqual(mc.post_note(()), "")
        self.assertEqual(mc.line(), mc.LINE)
        self.assertEqual(mc.line(streamed=True, options=("--check",)),
                         mc.LINE + "; " + mc.STREAM_NOTE + self.NOTE % "--check")

    def test_re_line_without_the_options_is_exactly_the_old_one(self):
        self.assertEqual(self.re_line(["--no-safety-gate"]), [mc.LINE])
        self.assertEqual(self.re_line([]), [mc.LINE + self.GATE])

    def test_re_line_with_each_option_alone_and_in_each_combination(self):
        # --revise needs --check, so it never stands alone on the command line
        cases = [(["--check"], "--check"), (["--mark-destructive"], "--mark-destructive"),
                 (["--check", "--revise"], "--check and --revise"),
                 (["--check", "--mark-destructive"], "--check and --mark-destructive"),
                 (["--check", "--revise", "--mark-destructive"], "--check, --revise and --mark-destructive")]
        for extra, names in cases:
            self.assertEqual(self.re_line(extra), [mc.LINE + self.NOTE % names + self.GATE], extra)
            self.assertEqual(self.re_line(extra + ["--no-safety-gate"]), [mc.LINE + self.NOTE % names], extra)

    def test_the_note_prints_even_when_the_step_changes_nothing(self):
        # the stub answer has no destructive step and the fake check flags nothing: the text is unchanged, the note is there
        rc, out, err = self.main(["ask", "--dry-run", *self.RE_FLAGS, "--check", "--revise", "--mark-destructive", Q])
        self.assertIn("(destructive-step marks written: 0; experimental)", out)
        self.assertIn(self.NOTE % "--check, --revise and --mark-destructive", err)

    def test_streamed_note_comes_first_then_the_option_note(self):
        for extra, names in ((["--check"], "--check"), (["--check", "--revise"], "--check and --revise")):
            self.assertEqual(self.re_line(extra, gen=Gen()),
                             [mc.LINE + "; " + mc.STREAM_NOTE + self.NOTE % names + self.GATE], extra)
        self.assertEqual(self.re_line([], gen=Gen()), [mc.LINE + "; " + mc.STREAM_NOTE + self.GATE])
        self.assertEqual(self.re_line(["--no-safety-gate"], gen=Gen()), [mc.LINE + "; " + mc.STREAM_NOTE])
        rc, out, err = self.main(["ask", *self.RE_FLAGS, "--mark-destructive", "--stream", Q], gen=Gen())
        self.assertEqual(rc, 2)  # --mark-destructive refuses --stream: the two notes never meet
        self.assertNotIn("MEASURED CONFIGURATION", err)

    def test_json_fields_are_unchanged_with_the_options(self):
        base = json.loads(self.main(["ask", "--dry-run", *self.RE_FLAGS, "--json", Q])[1].strip().splitlines()[-1])
        for extra in (["--check"], ["--check", "--revise"], ["--mark-destructive"],
                      ["--check", "--revise", "--mark-destructive"]):
            rc, out, err = self.main(["ask", "--dry-run", *self.RE_FLAGS, *extra, "--json", Q])
            self.assertEqual(rc, 0, err)
            row = json.loads(out.strip().splitlines()[-1])
            for k in ("measured", "measured_as", "unmeasured_reasons"):
                self.assertEqual(row[k], base[k], (k, extra))
            self.assertNotIn("MEASURED CONFIGURATION", out)  # the JSON carries no line, so no note either
            self.assertEqual(err, "")

    def test_the_v3_banner_and_a_non_re_configuration_are_unchanged_with_the_options(self):
        ref = config.load()["reference_generator"]
        g = Gen(backend="mlx")
        g.identity = {"backend": "mlx", "model": "/x/snapshots/" + ref["snapshot"], "adapter": None}
        for extra in (["--check"], ["--check", "--revise", "--mark-destructive"]):
            rc, out, err = self.main(["ask", "--model", "x", *extra, Q], gen=g)
            self.assertEqual(rc, 0, err)
            self.assertNotIn("MEASURED CONFIGURATION", err)  # the reference prints nothing, as before
            self.assertNotIn("UNMEASURED", err)
            self.assertNotIn("not part of the measurement", err)
        flags = [f for f in self.RE_FLAGS if f != "--kb-entries"]  # not RE: today's banner, with or without the options
        want = None
        for extra in ([], ["--check"], ["--check", "--revise", "--mark-destructive"]):
            rc, out, err = self.main(["ask", "--dry-run", *flags, *extra, Q])
            banner = [x for x in err.splitlines() if x.startswith("UNMEASURED")]
            self.assertEqual(len(banner), 1)
            want = want or banner
            self.assertEqual(banner, want)
            self.assertNotIn("not part of the measurement", err)
            self.assertNotIn("MEASURED CONFIGURATION RE", err)


if __name__ == "__main__":
    unittest.main()
