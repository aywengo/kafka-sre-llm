"""M9-2a: the deterministic build-time rejector (scripts/kb_build_frames.py). Offline: synthetic fixtures
(tests/fixtures/kb_frames/kb_frames_fixtures.py), a synthetic upstream tree in a temporary folder; no model, no server, no real entry."""
import contextlib
import hashlib
import io
import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))
sys.path.insert(0, str(ROOT / "tests" / "fixtures" / "kb_frames"))
import kb_frames_fixtures as F  # noqa: E402
import kb_build_frames as B  # noqa: E402
from kafka_sre_rag import kb_entry as K, kb_frames as KF  # noqa: E402


def ctx(chunks=None, sources=None, pins=None):
    return B.Context(F.deep(sources or F.SOURCES), dict(pins or F.PIN), B.DictChunks(chunks or F.CH))


class Rules(unittest.TestCase):
    def judge(self, e, c=None):
        return B.judge(e, c or ctx())

    def fails(self, e, c=None):
        return dict(self.judge(e, c)[1])

    def test_the_good_entries_pass_every_rule(self):
        for key in F.GOOD:
            frame, fails = self.judge(F.entry(key))
            self.assertEqual(dict(fails), {}, key)
            self.assertEqual(KF.frame_problems(frame), [], key)

    def test_rules_are_named_and_in_order(self):
        self.assertEqual(B.RULES, ("entry_shape", "source_pinned", "version_pinned", "chunk_reproduced", "quote_verbatim",
                                   "condition_present", "quote_condition_carried", "no_new_identifier", "frame_schema",
                                   "render_roundtrip"))
        self.assertEqual(B.RULES_VERSION, "kbf-rules/3")

    def test_entry_shape_stops_the_other_rules(self):
        for mut in (lambda e: e.pop("statement"), lambda e: e.update(id="kbe-XYZ"), lambda e: e.update(kind="rumour"),
                    lambda e: e.update(quotes="text"), lambda e: e.update(sources=[]), lambda e: e.update(scope={"product": "Strimzi"}),
                    lambda e: e.update(applies_when=3), lambda e: e["sources"][0].update(id="c01")):
            e = F.entry("good_interval")
            mut(e)
            self.assertEqual(list(self.fails(e)), ["entry_shape"])
        self.assertEqual(list(self.fails("not an entry")), ["entry_shape"])

    def test_source_pinned(self):
        cases = [
            (lambda e: e["sources"][0].update(commit="f" * 40), "is not the pinned"),
            (lambda e: e["sources"][0].update(path="raw/strimzi/../secret.adoc"), "without '..'"),
            (lambda e: e["sources"][0].update(path="docs/fx-a.adoc"), "raw/strimzi/<path>"),
            (lambda e: e["sources"].append(dict(e["sources"][0])), "cited twice"),
        ]
        for mut, text in cases:
            e = F.entry("good_interval")
            mut(e)
            fails = self.fails(e)
            self.assertIn("source_pinned", fails, text)
            self.assertTrue(any(text in r for r in fails["source_pinned"]), (text, fails))
        srcs = F.deep(F.SOURCES)
        srcs["strimzi"]["license"] = "CC-BY-4.0"
        self.assertIn("source_pinned", self.fails(F.entry("good_interval"), ctx(sources=srcs)))
        srcs = F.deep(F.SOURCES)
        del srcs["strimzi"]
        self.assertIn("source_pinned", self.fails(F.entry("good_interval"), ctx(sources=srcs)))

    def test_version_pinned(self):
        e = F.entry("good_interval")
        e["scope"]["version"] = "1.3.0"
        self.assertIn("version_pinned", self.fails(e))
        e = F.entry("good_interval")
        e["scope"] = {"product": "Apache Kafka", "version": "4.3.2"}
        self.assertIn("version_pinned", self.fails(e))
        e = F.entry("good_interval")
        e["scope"]["product"] = "Gadget"
        self.assertIn("version_pinned", self.fails(e))
        srcs = F.deep(F.SOURCES)
        srcs["strimzi"]["ref"] = "1.4.0"
        self.assertIn("version_pinned", self.fails(F.entry("good_interval"), ctx(sources=srcs)))

    def test_chunk_reproduced(self):
        e = F.entry("good_interval")
        chunks = {k: v for k, v in F.CH.items() if k != F.BY["interval"]}
        fails = self.fails(e, ctx(chunks=chunks))
        self.assertIn("chunk_reproduced", fails)
        self.assertNotIn("quote_verbatim", fails, "a missing chunk is reported once, by chunk_reproduced")
        moved = dict(F.CH)
        moved[F.BY["interval"]] = dict(F.CH[F.BY["interval"]], path="raw/strimzi/documentation/modules/other.adoc")
        self.assertIn("chunk_reproduced", self.fails(e, ctx(chunks=moved)))

    def test_quote_verbatim(self):
        e = F.entry("good_interval")
        e["quotes"][1]["text"] = "The default is 180 seconds."
        self.assertIn("quote_verbatim", self.fails(e))
        e = F.entry("good_interval")
        e["quotes"][0]["text"] = "The `spec.reconcileIntervalSeconds`   property\nsets how often"   # white space only differs
        self.assertNotIn("quote_verbatim", self.fails(e))
        e = F.entry("good_interval")
        e["quotes"][0]["text"] = "The Widget operator reconciles"     # a substring, but not one in the chunk
        self.assertIn("quote_verbatim", self.fails(e))
        e = F.entry("good_cross")
        e["quotes"] = e["quotes"][:1]                                    # a source without a quote
        self.assertTrue(any("has no quote" in r for r in self.fails(e)["quote_verbatim"]))
        e = F.entry("good_interval")
        e["quotes"].append({"chunk": F.BY["annotations"], "text": "The Widget operator never copies annotations"})
        self.assertTrue(any("not one of the sources" in r for r in self.fails(e)["quote_verbatim"]))

    def test_quote_against_the_title_line_and_w27_escapes(self):
        e = F.entry("good_interval")
        e["quotes"].append({"chunk": F.BY["interval"], "text": "strimzi — Widget operator guide > Reconcile interval",
                            "title_line": True})
        e["rendered"] = K.render_text(e)
        self.assertEqual(self.fails(e), {})
        e = F.entry("good_tool")
        e["quotes"][2]["text"] = "Use --dry-run to print the plan"       # the chunk has \--dry-run
        self.assertNotIn("quote_verbatim", self.fails(e))

    def test_condition_present(self):
        self.assertEqual(list(self.fails(F.entry("bad_condition"))), ["condition_present"])
        e = F.entry("bad_condition")
        e["applies_when"] = "the pool is enabled"
        e["rendered"] = K.render_text(e)
        self.assertEqual(self.fails(e), {})
        for word in ("If", "UNLESS", "requires", "only if", "Only When", "only\nwhen"):
            e = F.entry("good_annotations")
            e["statement"] = f"{word} it is told so, the Widget operator never copies annotations of the Widget resource to its pods."
            e["rendered"] = K.render_text(e)
            self.assertIn("condition_present", self.fails(e), word)
        self.assertEqual(B.is_conditional("Only when it is told so"), "Only when")
        self.assertEqual(B.is_conditional("It runs only if it is told so"), "only if")
        for word in ("When", "when", "Only", "only", "WHEN", "ONLY"):     # kbf-rules/2: bare "when" and bare "only" are no cues
            e = F.entry("good_annotations")
            e["statement"] = f"{word} it is told so, the Widget operator never copies annotations of the Widget resource to its pods."
            e["rendered"] = K.render_text(e)
            self.assertNotIn("condition_present", self.fails(e), word)
            e = F.entry("good_annotations")
            e["title"] = f"Annotations are not copied {word.lower()} the pods start"
            self.assertNotIn("condition_present", self.fails(e), word)
        for text in ("When a broker starts, it registers with the controller", "The only way is a restart",
                     "Only the Widget operator writes the status", "It applies only to pods when they start",
                     "only, if not stated otherwise"):
            self.assertEqual(B.is_conditional(text), "if" if "if " in text else None, text)
        for bound in ("Widget 2.5 or later", "since 3.0", "before version 0.45", ">= 1.2"):
            e = F.entry("good_annotations")
            e["title"] = f"Annotations are not copied ({bound})"
            self.assertIn("condition_present", self.fails(e), bound)
        for text in ("Notification and whence are no cues", "The Widget operator lists the pods"):
            self.assertIsNone(B.is_conditional(text), text)

    def carried_case(self, quote, statement, applies=None):
        """good_pool with one quote `quote` (added to the pool chunk), the claim `statement` and the condition `applies`."""
        chunks = F.deep(F.CH)
        pool = F.BY["pool"]
        chunks[pool]["text"] += " " + quote
        e = F.entry("good_pool")
        e["quotes"] = [{"chunk": pool, "text": quote}]
        e["statement"] = statement
        e.pop("applies_when", None)
        if applies is not None:
            e["applies_when"] = applies
        e["rendered"] = K.render_text(e)
        return e, ctx(chunks)

    def test_cue_kinds(self):
        self.assertEqual(B.cue_kinds("Only if it is paused, if it is idle; it requires a lock since 3.0, unless told."),
                         {"only if", "if", "requires", "version bound", "unless"})
        self.assertEqual(B.cue_kinds("It runs ONLY\nWHEN it is idle"), {"only when"})
        self.assertEqual(B.cue_kinds("It runs only  if it is idle"), {"only if"})
        self.assertEqual(B.cue_kinds("2.5 or later"), {"version bound"})
        for text in ("When a broker starts, only the operator writes", "Notification and whence", "", None, "==1.3.1"):
            self.assertEqual(B.cue_kinds(text), set(), text)

    def test_quote_condition_carried(self):
        quote = "If the pool is paused, the Widget operator skips the drain."
        # kept: the claim carries the quote's "if"; or the condition does
        e, c = self.carried_case(quote, "If the pool is paused, the Widget operator skips the drain.",
                                 applies="the pool is paused")      # condition_present wants a condition for an "If" claim
        self.assertEqual(self.fails(e, c), {})
        e, c = self.carried_case("Unless the pool is paused, the Widget operator drains the pool pods.",
                                 "The Widget operator drains the pool pods.", applies="unless the pool is paused")
        self.assertEqual(self.fails(e, c), {})
        # dropped: the claim and the condition do not carry it (this rule only; condition_present does not see the quote)
        e, c = self.carried_case(quote, "The Widget operator skips the drain.")
        self.assertEqual(self.fails(e, c), {"quote_condition_carried": [
            "a quote's condition cue 'if' is in neither the claim nor the condition"]})
        frame, fails = self.judge(e, c)
        self.assertIsNone(frame)
        # dropped although a condition is there: the same-kind test reads cue words, not meaning
        e, c = self.carried_case(quote, "The Widget operator skips the drain.", applies="the pool is paused")
        self.assertEqual(list(self.fails(e, c)), ["quote_condition_carried"])
        for kind, q in (("requires", "The drain requires a paused pool."),
                        ("unless", "Unless the pool is paused, the Widget operator drains the pool pods."),
                        ("only when", "Only when the pool is paused, the Widget operator skips the drain."),
                        ("version bound", "Since 3.0 the Widget operator skips the drain.")):
            e, c = self.carried_case(q, "The Widget operator skips the drain.")
            self.assertEqual(self.fails(e, c), {"quote_condition_carried": [
                f"a quote's condition cue {kind!r} is in neither the claim nor the condition"]}, kind)

    def test_quote_condition_carried_is_same_kind_only(self):
        # a quote's "only if" is not carried by the claim's "if", nor a quote's "if" by the claim's "only if"
        e, c = self.carried_case("Only if the pool is paused, the Widget operator skips the drain.",
                                 "If the pool is paused, the Widget operator skips the drain.", applies="the pool is paused")
        self.assertEqual(self.fails(e, c), {"quote_condition_carried": [
            "a quote's condition cue 'only if' is in neither the claim nor the condition"]})
        e, c = self.carried_case("If the pool is paused, the Widget operator skips the drain.",
                                 "Only if the pool is paused, the Widget operator skips the drain.", applies="the pool is paused")
        self.assertEqual(self.fails(e, c), {"quote_condition_carried": [
            "a quote's condition cue 'if' is in neither the claim nor the condition"]})
        e, c = self.carried_case("Only if the pool is paused, the Widget operator skips the drain.",
                                 "Only if the pool is paused, the Widget operator skips the drain.", applies="the pool is paused")
        self.assertEqual(self.fails(e, c), {})
        # two kinds in the quote, one carried: the other is reported
        e, c = self.carried_case("If the pool is paused, the drain requires a lock.", "If the pool is paused, a lock is taken.",
                                 applies="the pool is paused")
        self.assertEqual(self.fails(e, c), {"quote_condition_carried": [
            "a quote's condition cue 'requires' is in neither the claim nor the condition"]})

    def test_quote_condition_carried_without_any_cue(self):
        # no cue in the quote: kept, whatever the claim says; bare "when" and "only" are no cues
        e, c = self.carried_case("The Widget operator drains the pool pods.", "The Widget operator drains the pool pods.")
        self.assertEqual(self.fails(e, c), {})
        e, c = self.carried_case("When the pool is enabled, only the Widget operator drains the pool pods.",
                                 "The Widget operator drains the pool pods.")
        self.assertEqual(self.fails(e, c), {})
        for key in F.GOOD:
            self.assertEqual(B.rule_quote_condition_carried(F.entry(key), None), [], key)

    def test_no_new_identifier(self):
        fails = self.fails(F.entry("bad_identifier"))
        self.assertEqual(list(fails), ["no_new_identifier"])
        self.assertEqual(sorted(fails["no_new_identifier"]),
                         sorted(["the claim's number '300' is in no quote", "the claim's flag '--force' is in no quote"]))
        cases = [("statement", "The default is 12 seconds.", True),           # 12 is not 120
                 ("statement", "The default is 120 seconds.", False),
                 ("statement", "spec.reconcileIntervalSecond sets it.", True),   # a shorter key is not the quoted one
                 ("statement", "_spec.reconcileIntervalSeconds_ sets it.", False),   # emphasis underscores are not part of it
                 ("title", "Interval 1.3.1", False),                             # the pinned version is the entry's own
                 ("title", "Interval -n", True),
                 ("title", "Interval reconcileIntervalSeconds", False),     # a camelCase name inside the quoted path
                 ("title", "Interval reconcileIntervalMinutes", True),
                 ("title", "Interval spec.reconcileIntervalSeconds", False),
                 ("applies_when", "the operator runs 2 replicas", True)]
        for field, text, fails_ in cases:
            e = F.entry("good_interval")
            e[field] = text
            e["rendered"] = K.render_text(e)
            got = self.fails(e)
            if field == "applies_when":
                got.pop("condition_present", None)
            self.assertEqual("no_new_identifier" in got, fails_, (field, text, got))

    def test_identifier_support_from_the_code_made_fields(self):
        e = F.entry("good_interval")
        e["statement"] = e["statement"] + " See section 7."
        e["rendered"] = K.render_text(e)
        self.assertIn("no_new_identifier", self.fails(e))
        e["heading_trail"] = "Widget operator guide > 7. Reconcile interval"
        e["rendered"] = K.render_text(e)
        self.assertNotIn("no_new_identifier", self.fails(e))

    def test_identifiers(self):
        got = B.identifiers("Set log.retention.ms to 604800000 with --bootstrap-server, -n 3, e.g. now; kafka-4.3.2.tgz.")
        self.assertIn(("key", "log.retention.ms"), got)
        self.assertIn(("number", "604800000"), got)
        self.assertIn(("flag", "--bootstrap-server"), got)
        self.assertIn(("flag", "-n"), got)
        self.assertIn(("number", "3"), got)
        self.assertNotIn(("key", "e.g"), got)
        self.assertIn(("key", "kafka-4.3.2.tgz"), got)
        self.assertIn(("name", "reconciliationIntervalMs"), B.identifiers("Set reconciliationIntervalMs in Kafka."))
        self.assertTrue(B.occurs("name", "certManager", "set spec.certManager.issuerRef"))
        self.assertFalse(B.occurs("name", "certManager", "set certManagerIssuer"))
        self.assertEqual(B.identifiers("Kafka KRaft mode uses JBOD"), [])
        self.assertTrue(B.occurs("number", "3", "use 3 brokers"))
        self.assertFalse(B.occurs("number", "3", "use 30 brokers or 1.3"))
        self.assertTrue(B.occurs("key", "a.b", "set `a.b`."))
        self.assertFalse(B.occurs("key", "a.b", "set a.b.c"))

    def test_frame_schema_and_render_roundtrip(self):
        e = F.entry("good_interval")
        e["rendered"] = e["rendered"] + " "
        self.assertEqual(list(self.fails(e)), ["render_roundtrip"])
        srcs = F.deep(F.SOURCES)
        del srcs["strimzi"]["repo"]
        fails = self.fails(F.entry("good_interval"), ctx(sources=srcs))
        self.assertIn("frame_schema", fails)
        self.assertIn("render_roundtrip", fails)
        e = F.entry("good_interval")
        e["quotes"] = e["quotes"] * 5                                    # 10 quotes: more evidence than a frame holds
        self.assertEqual(list(self.fails(e)), ["entry_shape"])


class Build(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.tmp, True)

    def test_build_counts_and_order(self):
        rows = F.entries()
        frames, drops, counts = B.build(rows, ctx())
        self.assertEqual(counts["entries"], len(F.SPECS))
        self.assertEqual(counts["shipped"], len(F.GOOD))
        self.assertEqual(counts["dropped"], 2)
        self.assertEqual(sum(counts["dropped_by_first_failing_rule"].values()), counts["dropped"])
        self.assertEqual(counts["dropped_by_first_failing_rule"]["condition_present"], 1)
        self.assertEqual(counts["dropped_by_first_failing_rule"]["no_new_identifier"], 1)
        self.assertEqual(list(counts["failing_per_rule"]), list(B.RULES))
        self.assertEqual(counts["pass_rate"], round(len(F.GOOD) / len(F.SPECS), 4))
        self.assertEqual([f["id"] for f in frames], sorted(f["id"] for f in frames))
        self.assertEqual([d["id"] for d in drops], sorted(d["id"] for d in drops))

    def test_outputs_are_canonical_sorted_and_never_overwritten(self):
        frames, drops, counts = B.build(F.entries(), ctx())
        out = self.tmp / "run"
        rec = B.write_outputs(out, frames, drops, counts, {"x": 1}, "2026-12-01T00:00:00Z")
        data = (out / "frames.jsonl").read_bytes()
        self.assertEqual(rec["sha256"], hashlib.sha256(data).hexdigest())
        lines = data.decode("utf-8").split("\n")
        self.assertEqual(lines[-1], "")
        self.assertEqual(lines[:-1], [KF.canonical(f) for f in frames])
        self.assertEqual(rec["frames"], len(frames))
        self.assertEqual(rec["rules"], list(B.RULES))
        on_disk = json.loads((out / "RECORD.json").read_text())
        self.assertEqual(on_disk, json.loads(json.dumps(rec)))
        self.assertEqual(len((out / "drops.jsonl").read_text().splitlines()), counts["dropped"])
        loaded = KF.KbFrames.load(out / "RECORD.json")
        self.assertEqual(len(loaded.rows), len(frames))
        with self.assertRaises(B.Refused):
            B.write_outputs(out, frames, drops, counts, {}, "x")
        self.assertEqual((out / "frames.jsonl").read_bytes(), data)

    def make_upstream(self):
        """A synthetic upstream tree (raw/<source>/...), its sources.yaml and frozen.json; chunk_docs.py's own output for it."""
        root = self.tmp / "up"
        adoc = root / "raw" / "strimzi" / "documentation" / "modules" / "fx-widget.adoc"
        adoc.parent.mkdir(parents=True)
        para = ("The Widget operator reconciles every {WidgetName} resource in the watched namespaces and records the "
                "result in the status of the resource. ")
        adoc.write_text(":WidgetName: Widget\n\n= Widget operator\n\n== Reconcile interval\n\n" + para * 3
                        + "The default interval is 120 seconds.\n\n== Pool drain\n\n" + para * 3
                        + "When the pool is enabled, draining waits at most 60 seconds.\n", encoding="utf-8")
        (root / "raw" / "strimzi" / "documentation" / "shared").mkdir(parents=True)
        (root / "raw" / "strimzi" / "documentation" / "shared" / "attributes.adoc").write_text(":ProductName: Widgets\n")
        md = root / "raw" / "apache-kafka" / "docs" / "fx-gadget.md"
        md.parent.mkdir(parents=True)
        md.write_text("# Gadgets\n\n## Retention\n\n" + "Gadgets are kept on disk until they expire. " * 10
                      + "The [`gadget.retention.ms`](config.html) setting keeps a gadget for 604800000 ms.\n", encoding="utf-8")
        sources = {"sources": [
            {"name": "strimzi", "repo": "https://example.invalid/strimzi.git", "ref": "1.3.1", "license": "Apache-2.0",
             "attribute_files": ["documentation/shared/attributes.adoc"], "paths": ["documentation"], "globs": ["**/*.adoc"]},
            {"name": "apache-kafka", "repo": "https://example.invalid/kafka.git", "ref": "4.3.2", "license": "Apache-2.0",
             "paths": ["docs"], "globs": ["**/*.md"]}]}
        (root / "sources.yaml").write_text(json.dumps(sources))      # JSON is YAML
        (root / "frozen.json").write_text(json.dumps({"index": {"source_commits": F.PIN}}))
        subprocess.run([sys.executable, str(ROOT / "scripts" / "chunk_docs.py"), "--config", "sources.yaml", "--raw", "raw",
                        "--out", "chunks.jsonl"], cwd=root, check=True, capture_output=True)
        chunks = [json.loads(l) for l in (root / "chunks.jsonl").read_text().splitlines()]
        return root, chunks

    def test_raw_chunks_rebuild_chunk_docs_output_exactly(self):
        root, chunks = self.make_upstream()
        self.assertGreaterEqual(len(chunks), 3)
        rc = B.RawChunks(root / "raw", B.load_sources(root / "sources.yaml"))
        for c in chunks:
            got = rc.get({"id": c["id"], "path": c["path"]})
            self.assertEqual(got, {k: c[k] for k in ("id", "source", "path", "title", "text")}, c["id"])
        self.assertIsNone(rc.get({"id": "0" * 16, "path": chunks[0]["path"]}))
        self.assertIsNone(rc.get({"id": chunks[0]["id"], "path": "raw/strimzi/documentation/missing.adoc"}))
        self.assertIsNone(rc.get({"id": chunks[0]["id"], "path": "raw/strimzi/../strimzi/documentation/modules/fx-widget.adoc"}))
        self.assertIn("raw/strimzi/documentation/shared/attributes.adoc", rc.file_sha256)
        self.assertRegex(rc.raw_digest(), r"^[0-9a-f]{64}$")

    def test_main_end_to_end_on_a_synthetic_upstream_tree(self):
        root, chunks = self.make_upstream()
        byid = {c["id"]: c for c in chunks}
        rows = []
        for q in ("The default interval is 120 seconds.", "The `gadget.retention.ms` setting keeps a gadget for 604800000 ms."):
            c = next(c for c in chunks if q in c["text"])
            e = {"kind": "value", "title": "Default", "statement": q, "sources": [c["id"]], "quotes": [{"chunk": c["id"], "text": q}]}
            row = K.finish_entry(e, [c], c["id"], prompt_version=F.PROMPT_VERSION, writer=F.WRITER,
                                 created="2026-12-01T00:00:00Z", commits=F.PIN)
            row["rendered"] = K.render_text(row)
            rows.append(row)
        self.assertEqual(len(rows), 2, [c["text"][-120:] for c in chunks])
        bad = F.deep(rows[0])
        bad["id"] = "kbe-" + "f" * 16
        bad["quotes"][0]["text"] = "A sentence that the page does not have."
        rows.append(bad)
        rows.sort(key=lambda r: r["id"])
        record, _ = F.write_entries(self.tmp / "kb", rows)
        out = self.tmp / "work" / "run1"
        argv = ["--out", str(out), "--entries-record", str(record), "--raw", str(root / "raw"),
                "--sources", str(root / "sources.yaml"), "--frozen", str(root / "frozen.json"), "--created", "2026-12-01T00:00:00Z"]
        so = io.StringIO()
        with contextlib.redirect_stdout(so):
            self.assertEqual(B.main(argv), 0)
        rec = json.loads((out / "RECORD.json").read_text())
        self.assertEqual((rec["entries"], rec["shipped"], rec["dropped"]), (3, 2, 1))
        self.assertEqual(rec["dropped_by_first_failing_rule"]["quote_verbatim"], 1)
        self.assertEqual(rec["inputs"]["entries_sha256"], hashlib.sha256((self.tmp / "kb" / "entries_index.jsonl").read_bytes()).hexdigest())
        self.assertNotIn(str(Path.home()), json.dumps(rec))
        self.assertIn("shipped 2", so.getvalue())
        self.assertEqual(len(KF.KbFrames.load(out / "RECORD.json").frames), 2)
        self.assertTrue(all(byid[f["sources"][0]["chunk"]] for f in KF.KbFrames.load(out / "RECORD.json").frames))
        err = io.StringIO()
        with contextlib.redirect_stderr(err), contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(B.main(argv), 2)                              # the folder is not empty: refused
        self.assertIn("nothing is overwritten", err.getvalue())

    def test_main_refuses_an_index_that_differs_from_its_record(self):
        record, index = F.write_entries(self.tmp / "kb")
        index.write_text(index.read_text() + "\n")
        err = io.StringIO()
        with contextlib.redirect_stderr(err):
            rc = B.main(["--out", str(self.tmp / "o"), "--entries-record", str(record), "--raw", str(self.tmp)])
        self.assertEqual(rc, 2)
        self.assertIn("does not match the record", err.getvalue())
        self.assertFalse((self.tmp / "o").exists())


if __name__ == "__main__":
    unittest.main()
