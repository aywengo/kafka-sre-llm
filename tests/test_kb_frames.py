"""M9-2a: the runtime fact-frame schema (kafka_sre_rag/fact_frame.schema.json, kb_frames.frame_problems), the mapping from an
entry, the frames record, and the runtime option --kb-frames (EXPERIMENTAL, off by default). Offline: synthetic fixtures
(tests/fixtures/kb_frames/kb_frames_fixtures.py), a stand-in reranker, a stub generator; no model, no server, the real reranker is never loaded."""
import contextlib
import copy
import hashlib
import io
import json
import shutil
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))
sys.path.insert(0, str(ROOT / "tests"))
sys.path.insert(0, str(ROOT / "tests" / "fixtures" / "kb_frames"))
import kb_frames_fixtures as F  # noqa: E402
import kb_build_frames as B  # noqa: E402
from kafka_sre_rag import __main__ as cli, config, evalhooks, kb_entries as KE, kb_entry as K, kb_frames as KF  # noqa: E402
from kafka_sre_rag import pipeline, prompts, service  # noqa: E402
from test_eval2 import Gen  # noqa: E402

Q = "How long does the Widget operator drain a pool pod, and how often does it reconcile?"
SCHEMA = json.loads(KF.SCHEMA_FILE.read_text(encoding="utf-8"))


class PosReranker:
    def __init__(self):
        self.calls = []

    def predict(self, pairs, batch_size=8):
        self.calls.append(list(pairs))
        return [float(i) for i in range(len(pairs))]


def good_frame(key="good_interval"):
    return KF.frame_from_entry(F.entry(key), {n: s["repo"] for n, s in F.SOURCES.items()})


class Schema(unittest.TestCase):
    """The plain-Python validator and the schema file say the same thing."""

    def test_the_schema_file_and_the_validator_agree(self):
        self.assertEqual(tuple(SCHEMA["required"]), KF.REQUIRED)
        self.assertEqual(set(SCHEMA["properties"]), set(KF.REQUIRED + KF.OPTIONAL))
        self.assertFalse(SCHEMA["additionalProperties"])
        P = SCHEMA["properties"]
        self.assertEqual(P["id"]["pattern"], KF.ID_RE.pattern)
        self.assertEqual(tuple(P["kind"]["enum"]), K.KINDS)
        self.assertEqual(P["component"]["enum"], list(KF.COMPONENTS))
        self.assertEqual(set(P["applies_when"]["properties"]), {v["range_key"] for v in KF.COMPONENTS.values()})
        for v in P["applies_when"]["properties"].values():
            self.assertEqual(v["pattern"], KF.RANGE_RE.pattern)
        self.assertEqual(P["preconditions"]["maxItems"], KF.PRECONDITIONS_MAX)
        ev = P["evidence"]
        self.assertEqual(ev["maxItems"], KF.EVIDENCE_MAX)
        self.assertEqual(tuple(ev["items"]["properties"]), KF.EVIDENCE_KEYS)
        self.assertEqual(tuple(ev["items"]["required"]), KF.EVIDENCE_REQUIRED)
        self.assertEqual(tuple(ev["items"]["properties"]["line"]["enum"]), KF.EVIDENCE_LINES)
        self.assertEqual(ev["items"]["properties"]["chunk"]["pattern"], KF.CHUNK_RE.pattern)
        self.assertEqual(tuple(P["context"]["properties"]), KF.CONTEXT_KEYS)
        src = P["sources"]
        self.assertEqual(src["maxItems"], KF.SOURCES_MAX)
        self.assertEqual(tuple(src["items"]["required"]), KF.SOURCE_KEYS)
        self.assertEqual(src["items"]["properties"]["path"]["pattern"], KF.PATH_RE.pattern)
        self.assertEqual(src["items"]["properties"]["commit"]["pattern"], KF.COMMIT_RE.pattern)
        self.assertEqual(src["items"]["properties"]["source"]["enum"], [v["source"] for v in KF.COMPONENTS.values()])
        self.assertEqual(tuple(P["provenance"]["required"]), KF.PROVENANCE_KEYS)
        self.assertEqual(P["grants_write_authority"], {"const": False, "description": P["grants_write_authority"]["description"]})

    def test_derived_from_the_conditional_fact_schema(self):
        cf = json.loads((ROOT / "kafka_sre_rag" / "ontology" / "schema" / "conditional-fact.schema.json").read_text())
        fact = cf["$defs"]["fact"]["properties"]
        for k in ("id", "claim", "applies_when", "preconditions", "grants_write_authority"):
            self.assertIn(k, fact, k)
            self.assertIn(k, SCHEMA["properties"], k)
        for k in SCHEMA["properties"]["applies_when"]["properties"]:
            self.assertIn(k, cf["$defs"]["applies_when"]["properties"])
        import re
        self.assertTrue(re.match(cf["$defs"]["fact_id"]["pattern"], good_frame()["id"]))

    def test_good_frames_are_valid(self):
        for key in F.GOOD:
            self.assertEqual(KF.frame_problems(good_frame(key)), [], key)

    def test_each_violation_is_named(self):
        cases = [
            (lambda f: f.pop("claim"), "claim is missing"),
            (lambda f: f.update(extra=1), "unknown field 'extra'"),
            (lambda f: f.update(id="kafka-sre-kb:fact/x"), "id does not match"),
            (lambda f: f.update(kind="rumour"), "kind is not one of"),
            (lambda f: f.update(component="zookeeper"), "component is not one of"),
            (lambda f: f.update(title="  "), "title is not a non-empty string"),
            (lambda f: f.update(applies_when={}), "exactly one version range"),
            (lambda f: f.update(applies_when={"strimzi_version_range": "1.3.1"}), "is not ==X.Y.Z"),
            (lambda f: f.update(applies_when={"kafka_version_range": "==4.3.2"}), "does not belong to component strimzi"),
            (lambda f: f.update(applies_when={"kraft_mode": "kraft"}), "unknown field 'kraft_mode'"),
            (lambda f: f.update(preconditions=["a", "b"]), "preconditions is not a list"),
            (lambda f: f.update(grants_write_authority=True), "grants_write_authority is not false"),
            (lambda f: f.update(provenance={"writer": "w"}), "provenance: prompt_version is missing"),
            (lambda f: f.update(context={}), "context is not a non-empty object"),
            (lambda f: f.update(context={"note": "x"}), "unknown field 'note'"),
            (lambda f: f["sources"][0].update(commit="abc"), "commit is not 40 hex"),
            (lambda f: f["sources"][0].update(path="raw/strimzi/x.adoc"), "not a relative upstream path"),
            (lambda f: f["sources"][0].update(path="a/../b.adoc"), "not a relative upstream path"),
            (lambda f: f["sources"][0].update(path="/etc/x"), "not a relative upstream path"),
            (lambda f: f["sources"][0].update(source="apache-kafka"), "not the documentation source of component strimzi"),
            (lambda f: f["sources"].append(dict(f["sources"][0])), "a source chunk is repeated"),
            (lambda f: f["evidence"][0].update(chunk="0" * 16), "not one of the sources"),
            (lambda f: f["evidence"][0].update(line="footer"), "line is not one of"),
            (lambda f: f.update(evidence=[]), "evidence is not a list of 1 to 8"),
            (lambda f: f.update(sources=f["sources"] * 4), "sources is not a list of 1 to 3"),
        ]
        for mut, text in cases:
            f = good_frame()
            mut(f)
            got = KF.frame_problems(f)
            self.assertTrue(any(text in g for g in got), (text, got))
        f = good_frame("good_cross")
        f["evidence"] = f["evidence"][:1]
        self.assertTrue(any("has no evidence" in g for g in KF.frame_problems(f)))
        self.assertEqual(KF.frame_problems([]), ["the frame is not an object"])


class Mapping(unittest.TestCase):
    def test_the_frame_keeps_the_entrys_words_and_renders_its_item(self):
        for key in F.GOOD:
            e = F.entry(key)
            f = good_frame(key)
            self.assertEqual(f["claim"], e["statement"])
            self.assertEqual(f["title"], e["title"])
            self.assertEqual(f["preconditions"], [e["applies_when"]] if e.get("applies_when") else [])
            self.assertEqual([q["text"] for q in f["evidence"]], [q["text"] for q in e["quotes"]])
            self.assertEqual(KF.entry_id(f), e["id"])
            v = KF.entry_view(f)
            self.assertEqual(v["rendered"], e["rendered"], key)
            self.assertEqual(K.render(v), K.render(e))
            self.assertEqual([s["path"] for s in v["sources"]], [s["path"] for s in e["sources"]])

    def test_the_component_and_version(self):
        f = good_frame("good_tool")
        self.assertEqual(f["component"], "kafka")
        self.assertEqual(f["applies_when"], {"kafka_version_range": "==4.3.2"})
        self.assertEqual(f["sources"][0]["path"], "docs/fx-tool.md")
        self.assertEqual(good_frame()["applies_when"], {"strimzi_version_range": "==1.3.1"})

    def test_a_title_line_quote_keeps_its_mark(self):
        e = F.entry("good_interval")
        e["quotes"].append({"chunk": e["sources"][0]["id"], "text": "strimzi — Widget operator guide", "title_line": True})
        f = KF.frame_from_entry(e, {"strimzi": "r"})
        self.assertEqual(f["evidence"][-1]["line"], "title")

    def test_unmappable_entries_raise(self):
        e = F.entry("good_interval")
        e["sources"][0]["path"] = "documentation/x.adoc"
        with self.assertRaises(ValueError):
            KF.frame_from_entry(e, {"strimzi": "r"})
        with self.assertRaises(ValueError):
            KF.frame_from_entry(F.entry("good_interval"), {})

    def test_canonical(self):
        f = {"b": "größe", "a": [1, {"d": 1, "c": 2}]}
        self.assertEqual(KF.canonical(f), '{"a":[1,{"c":2,"d":1}],"b":"größe"}')
        self.assertEqual(KF.frame_sha256(f), hashlib.sha256(KF.canonical(f).encode("utf-8")).hexdigest())


class Base(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.tmp, True)
        frames, drops, counts = B.build(F.entries(), B.Context(F.SOURCES, F.PIN, B.DictChunks(F.CH)))
        self.out = self.tmp / "run"
        B.write_outputs(self.out, frames, drops, counts, {}, "2026-12-01T00:00:00Z")
        self.record = self.out / "RECORD.json"
        p = mock.patch("retrieve.reranker", side_effect=AssertionError("the real reranker was loaded"))
        p.start()
        self.addCleanup(p.stop)

    def load(self):
        return KF.KbFrames.load(self.record, reranker=PosReranker())

    def frozen(self):
        return [dict(F.CH[F.BY["annotations"]], bm25_rank=1, ce_score=1.0)]

    def rewrite(self, **changes):
        rec = json.loads(self.record.read_text())
        rec.update(changes)
        self.record.write_text(json.dumps(rec))


class Load(Base):
    def test_loads_and_holds_only_the_shipped_frames(self):
        kb = self.load()
        self.assertEqual(sorted(kb.byid), sorted(F.entry(k)["id"] for k in F.GOOD))
        self.assertEqual(kb.record["frames"], len(F.GOOD))
        self.assertEqual(kb.unmeasured_reason, KF.UNMEASURED_REASON)
        self.assertFalse(hasattr(KE.KbEntries, "unmeasured_reason"), "the entries keep pipeline.KB_ENTRIES_REASON")

    def test_refusals(self):
        data = (self.out / "frames.jsonl").read_text()
        cases = [
            (lambda: (self.out / "frames.jsonl").write_text(data + "\n"), "does not match the record"),
            (lambda: self.rewrite(frames=99), "the record says 99"),
            (lambda: self.rewrite(frame_schema_sha256="0" * 64), "another fact_frame.schema.json"),
            (lambda: self.rewrite(file="/tmp/frames.jsonl"), "only a path below"),
            (lambda: self.rewrite(file="../run/frames.jsonl"), "only a path below"),
            (lambda: self.rewrite(format="other/1"), "expected 1"),
            (lambda: self.rewrite(sha256=""), "incomplete"),
            (lambda: self.record.write_text("{"), "not valid JSON"),
            (lambda: self.record.unlink(), "no frames record"),
        ]
        for mut, text in cases:
            self.setUp()
            mut()
            with self.assertRaises(KE.KbEntriesError) as cm:
                self.load()
            self.assertIn(text, str(cm.exception), text)

    def frames_with(self, lines):
        p = self.out / "frames.jsonl"
        p.write_text("".join(l + "\n" for l in lines))
        self.rewrite(sha256=hashlib.sha256(p.read_bytes()).hexdigest(), frames=len(lines))

    def test_order_canonical_form_and_validity_are_checked(self):
        frames = [json.loads(l) for l in (self.out / "frames.jsonl").read_text().splitlines()]
        self.frames_with([KF.canonical(f) for f in reversed(frames)])
        with self.assertRaisesRegex(KE.KbEntriesError, "not sorted by id"):
            self.load()
        self.frames_with([json.dumps(f, sort_keys=True) for f in frames])
        with self.assertRaisesRegex(KE.KbEntriesError, "canonical"):
            self.load()
        bad = copy.deepcopy(frames)
        bad[0]["grants_write_authority"] = True
        self.frames_with([KF.canonical(f) for f in bad])
        with self.assertRaisesRegex(KE.KbEntriesError, "grants_write_authority"):
            self.load()
        self.frames_with([KF.canonical(frames[0])] * 2)
        with self.assertRaisesRegex(KE.KbEntriesError, "repeated id"):
            self.load()


class OptionOn(Base):
    def test_merge_adds_frames_as_their_entries_items(self):
        kb = self.load()
        items, info = kb.merge(self.frozen(), Q, "pool drain reconcile interval")
        self.assertEqual(items[0], self.frozen()[0])
        added = items[1:]
        self.assertTrue(added)
        for it in added:
            self.assertTrue(it["id"].startswith(KF.PACK_PREFIX))
            eid = it["id"][len(KF.PACK_PREFIX):]
            self.assertEqual(prompts.pack_text([it]), F.entry(next(s[0] for s in F.SPECS if F.entry(s[0])["id"] == eid))["rendered"])
            self.assertTrue(it["frame"])
        self.assertEqual(info["frames"], {"file_sha256": kb.record["sha256"], "count": len(F.GOOD)})
        dropped = {F.entry("bad_condition")["id"], F.entry("bad_identifier")["id"]}
        self.assertFalse(dropped & set(info["added"]), "a dropped entry never reaches the pack")

    def test_ask_names_the_frames_and_is_never_re(self):
        kb = self.load()
        with mock.patch("kafka_sre_rag.retrieval.select", return_value=self.frozen()), \
                mock.patch("kafka_sre_rag.kb_lookup.answer_block", return_value=("", {"seconds": 0.0})), \
                mock.patch("kafka_sre_rag.measured_config.matches", side_effect=AssertionError("RE was consulted")):
            on = pipeline.ask(Q, Gen(), config.load(), kb_entries=kb, lookup_cards=True)
        self.assertIn(KF.UNMEASURED_REASON, on.unmeasured_reasons)
        self.assertNotIn(pipeline.KB_ENTRIES_REASON, on.unmeasured_reasons)
        self.assertIsNone(on.measured_as)
        self.assertFalse(on.measured)
        self.assertIn("Fact entry: ", on.messages[1]["content"])
        self.assertIn("frames", on.kb_entries)

    def test_service_with_frames(self):
        svc = service.Service(Gen(), config.load(), rerank=False, kb_entries=self.load())
        with mock.patch("kafka_sre_rag.retrieval.select", return_value=self.frozen()):
            text, extra = svc.answer(Q, "default", "k6")
        self.assertIn(KF.UNMEASURED_REASON, extra["unmeasured_reasons"])
        self.assertNotIn(pipeline.KB_ENTRIES_REASON, extra["unmeasured_reasons"])
        self.assertTrue(all(i.startswith(KF.PACK_PREFIX) for i in extra["chunk_ids"][1:]))
        self.assertEqual(len(extra["sources"]), len(extra["chunk_ids"]))

    @mock.patch("kafka_sre_rag.assets.check_runtime", new=mock.Mock(return_value=None))  # needs git-ignored inputs
    def test_cli_dry_run_with_the_option_and_the_refusals(self):
        with mock.patch("kafka_sre_rag.retrieval.select", return_value=self.frozen()):
            out, err, g = io.StringIO(), io.StringIO(), Gen()
            with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err), mock.patch.object(cli, "make_generator", return_value=g):
                rc = cli.main(["ask", "--dry-run", "--no-rerank-in-dry-run", "--kb-frames", str(self.record), Q])
            self.assertEqual(rc, 0, err.getvalue())
            self.assertIn("Fact entry: ", g.calls[1][0][1]["content"])
            self.assertIn("fact frames", err.getvalue())
            for argv, text in ((["--profile", "r4"], "frozen"), (["--service-url", "http://127.0.0.1:1"], "serve"),
                               (["--kb-entries"], "one of them")):
                err = io.StringIO()
                with contextlib.redirect_stderr(err):
                    rc = cli.main(["ask", "--dry-run", "--kb-frames", str(self.record), *argv, Q])
                self.assertEqual(rc, 2, argv)
                self.assertIn(text, err.getvalue())
            err = io.StringIO()
            with contextlib.redirect_stderr(err):
                rc = cli.main(["ask", "--dry-run", "--kb-frames", str(self.tmp / "missing.json"), Q])
            self.assertEqual(rc, 2)
            self.assertIn("no frames record", err.getvalue())


class OptionOffIsByteIdentical(Base):
    """With the option off nothing of the frames module is imported and every prompt and output is as it was."""

    def digest(self, msgs):
        return hashlib.sha256(json.dumps(msgs, sort_keys=True, ensure_ascii=False).encode("utf-8")).hexdigest()

    def test_phase0_hashes_unchanged(self):
        self.assertEqual(config.prompt_hashes(), {n: config.load()["prompts_sha256"][n] for n in config.PROMPT_NAMES})

    def test_the_flag_is_off_by_default_on_ask_chat_and_serve(self):
        p = cli.build_parser()
        for argv in (["ask", "q"], ["chat"], ["serve"]):
            self.assertIsNone(p.parse_args(argv).kb_frames, argv)
            self.assertEqual(p.parse_args(argv + ["--kb-frames", "R.json"]).kb_frames, "R.json", argv)

    def test_ask_evalhooks_and_service_off_do_not_touch_the_module(self):
        with mock.patch("kafka_sre_rag.retrieval.select", return_value=self.frozen()):
            base = pipeline.ask(Q, Gen(), config.load())
            with mock.patch.dict(sys.modules, {"kafka_sre_rag.kb_frames": None}):     # importing it would raise
                blocked = pipeline.ask(Q, Gen(), config.load())
                r = evalhooks.run_item(Q, Gen(), config.load())
                text, extra = service.Service(Gen(), config.load(), rerank=False).answer(Q, "default", "k6")
        self.assertEqual(self.digest(base.messages), self.digest(blocked.messages))
        self.assertEqual(base.unmeasured_reasons, blocked.unmeasured_reasons)
        self.assertNotIn("kb_entries", r)
        self.assertNotIn("fact frames", " ".join(extra["unmeasured_reasons"]))

    def test_the_entries_option_still_names_its_own_reason(self):
        kb = KE.KbEntries.load(*F.write_entries(self.tmp / "kb")[:1], reranker=PosReranker())
        with mock.patch("kafka_sre_rag.retrieval.select", return_value=self.frozen()), \
                mock.patch.dict(sys.modules, {"kafka_sre_rag.kb_frames": None}):
            on = pipeline.ask(Q, Gen(), config.load(), kb_entries=kb)
            text, extra = service.Service(Gen(), config.load(), rerank=False, kb_entries=kb).answer(Q, "default", "k6")
        self.assertIn(pipeline.KB_ENTRIES_REASON, on.unmeasured_reasons)
        self.assertIn(pipeline.KB_ENTRIES_REASON, extra["unmeasured_reasons"])

    @mock.patch("kafka_sre_rag.assets.check_runtime", new=mock.Mock(return_value=None))  # needs git-ignored inputs
    def test_cli_dry_run_off_is_identical_with_and_without_the_module(self):
        def run():
            out, g = io.StringIO(), Gen()
            with mock.patch("kafka_sre_rag.retrieval.select", return_value=self.frozen()), contextlib.redirect_stdout(out), \
                    contextlib.redirect_stderr(io.StringIO()), mock.patch.object(cli, "make_generator", return_value=g):
                rc = cli.main(["ask", "--dry-run", "--no-rerank-in-dry-run", Q])
            return rc, out.getvalue(), self.digest([m for call in g.calls for m in call[0]])
        base = run()
        with mock.patch.dict(sys.modules, {"kafka_sre_rag.kb_frames": None}):
            blocked = run()
        self.assertEqual(base, blocked)
        self.assertEqual(base[0], 0)


if __name__ == "__main__":
    unittest.main()
