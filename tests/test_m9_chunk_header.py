"""M9-2b: versions(), header(), and pack_text_m9. Synthetic sources only, plus sources.yaml."""
import ast
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from kafka_sre_rag import config  # noqa: E402
from kafka_sre_rag import chunk_header as H  # noqa: E402
from kafka_sre_rag import prompts as P  # noqa: E402

SOURCES = """\
sources:
  - name: apache-kafka
    ref: 4.3.2
  - name: argo-cd
    ref: v3.6.1
  - name: cadvisor
    ref: v0.60.6
  - name: kubernetes
    ref: "18f8e9f6d2b0bc9d33e82ceac8abcfffdf8c1ca8"   # a commit, not a tag
  - name: quoted-tag
    ref: "1.2.3"
  - name: runbooks
    local: ./data/runbooks/runbooks
  - name: strimzi
    ref: 1.3.1
"""

# The real sources.yaml, read as the builder will read it. A ref is a version only when it is a release tag.
REAL = {
    "apache-kafka": "4.3.2",
    "apache-kafka-config": None,
    "apicurio-registry": "3.3.4",
    "karapace": "6.2.4",
    "strimzi": "1.3.1",
    "kubernetes": None,
    "argo-cd": "v3.6.1",
    "cadvisor": "v0.60.6",
    "prometheus-operator-runbooks": None,
    "runbooks": None,
    "own-runbooks": None,
}


class VersionsTests(unittest.TestCase):
    def test_release_tag_v_prefix_hash_and_missing_ref(self):
        path = self._write()
        got = H.versions(path)
        self.assertEqual(got["apache-kafka"], "4.3.2")
        self.assertEqual(got["strimzi"], "1.3.1")
        self.assertEqual(got["argo-cd"], "v3.6.1")
        self.assertEqual(got["cadvisor"], "v0.60.6")
        self.assertEqual(got["quoted-tag"], "1.2.3")
        self.assertIsNone(got["kubernetes"])
        self.assertIsNone(got["runbooks"])
        self.assertEqual(H.M9_HEADER_FORMAT, "m9-header/1")
        self.assertIs(H.M9_HEADER_FORMAT, P.M9_HEADER_FORMAT)
        self.assertNotIn("M9_HEADER_FORMAT", config.PROMPT_NAMES)
        src = (ROOT / "kafka_sre_rag" / "chunk_header.py").read_text(encoding="utf-8")
        self.assertNotIn("m9-header/1", src)

    def test_uppercase_hash_is_not_a_version(self):
        path = Path(self._dir()) / "s.yaml"
        path.write_text("sources:\n  - name: x\n    ref: " + ("A" * 40) + "\n", encoding="utf-8")
        self.assertIsNone(H.versions(path)["x"])

    def test_real_sources_yaml(self):
        self.assertEqual(H.versions(ROOT / "sources.yaml"), REAL)

    def _dir(self):
        import tempfile
        d = tempfile.mkdtemp()
        self.addCleanup(lambda: __import__("shutil").rmtree(d))
        return d

    def _write(self):
        path = Path(self._dir()) / "sources.yaml"
        path.write_text(SOURCES, encoding="utf-8")
        return path


class HeaderTests(unittest.TestCase):
    def setUp(self):
        self.versions = {
            "apache-kafka": "4.3.2",
            "argo-cd": "v3.6.1",
            "kubernetes": None,
            "runbooks": None,
            "strimzi": "1.3.1",
        }

    def test_release_tag_and_normal_stem(self):
        row = {"source": "apache-kafka", "path": "docs/ops/consumer.md", "title": "Poll loop"}
        self.assertEqual(H.header(row, self.versions), "apache-kafka 4.3.2 | consumer | Poll loop")

    def test_v_prefixed_tag(self):
        row = {"source": "argo-cd", "path": "website/docs/user-guide/sync.md", "title": "Sync"}
        self.assertEqual(H.header(row, self.versions), "argo-cd v3.6.1 | sync | Sync")

    def test_commit_hash_and_missing_ref_have_no_double_space(self):
        hashed = {"source": "kubernetes", "path": "content/page.md", "title": "Pods"}
        missing = {"source": "runbooks", "path": "kafka/lag.md", "title": "Lag"}
        self.assertEqual(H.header(hashed, self.versions), "kubernetes | page | Pods")
        self.assertEqual(H.header(missing, self.versions), "runbooks | lag | Lag")
        self.assertNotIn("  ", H.header(hashed, self.versions))
        self.assertNotIn("  ", H.header(missing, self.versions))

    def test_empty_and_missing_title(self):
        empty = {"source": "strimzi", "path": "documentation/ops/rolling.md", "title": ""}
        missing = {"source": "strimzi", "path": "documentation/ops/rolling.md"}
        self.assertEqual(H.header(empty, self.versions), "strimzi 1.3.1 | rolling")
        self.assertEqual(H.header(missing, self.versions), "strimzi 1.3.1 | rolling")

    def test_each_generic_stem_any_case(self):
        cases = [
            ("docs/guide/index.md", "guide/index"),
            ("docs/guide/_index.adoc", "guide/_index"),
            ("docs/guide/readme.rst", "guide/readme"),
            ("docs/guide/INDEX.html", "guide/INDEX"),
            ("docs/guide/ReadMe.md", "guide/ReadMe"),
            ("docs/guide/_INDEX.md", "guide/_INDEX"),
        ]
        for path, document in cases:
            row = {"source": "apache-kafka", "path": path, "title": "Section"}
            self.assertEqual(H.header(row, self.versions), "apache-kafka 4.3.2 | %s | Section" % document, path)

    def test_normal_stem_is_the_file_name_without_its_extension(self):
        row = {"source": "apache-kafka", "path": "a/b/consumer-config.md", "title": "Keys"}
        self.assertEqual(H.header(row, self.versions), "apache-kafka 4.3.2 | consumer-config | Keys")


class PackTextM9Tests(unittest.TestCase):
    def test_format(self):
        chunks = [
            {"source": "apache-kafka", "title": "Consumer configs", "path": "raw/a/b.md",
             "text": "Set max.poll.interval.ms.", "header": "apache-kafka 4.3.2 | b | Consumer configs"},
            {"source": "strimzi", "title": "", "path": "raw/strimzi/docs/rolling.md",
             "text": "Use maxUnavailable.", "header": "strimzi 1.3.1 | rolling"},
        ]
        got = P.pack_text_m9(chunks)
        self.assertEqual(got, chunks[0]["header"] + "\n" + P.pack_text([chunks[0]]) + "\n\n"
                         + chunks[1]["header"] + "\n" + P.pack_text([chunks[1]]))
        self.assertTrue(got.startswith("apache-kafka 4.3.2 | b | Consumer configs\n"
                                       "apache-kafka — Consumer configs\nSet max.poll.interval.ms."))
        self.assertIn("\n\nstrimzi 1.3.1 | rolling\nstrimzi — rolling.md\nUse maxUnavailable.", got)
        self.assertEqual(P.pack_text(chunks), P.pack_text([{k: c[k] for k in ("source", "title", "path", "text")}
                                                          for c in chunks]))
        self.assertEqual(P.user_message("q", chunks), P.user_message("q", chunks, header_prompt=False))
        with_header = P.user_message("q", chunks, header_prompt=True)
        self.assertIn(got, with_header)
        self.assertNotEqual(with_header, P.user_message("q", chunks))

    def test_header_prompt_without_the_field_names_the_option(self):
        chunks = [{"source": "apache-kafka", "title": "T", "path": "a/b.md", "text": "x"}]
        with self.assertRaisesRegex(RuntimeError, "header_prompt"):
            P.user_message("q", chunks, header_prompt=True)
        empty = {"source": "apache-kafka", "title": "T", "path": "a/b.md", "text": "x", "header": ""}
        entry = {"source": "kb", "title": "Fact", "path": "kb/entry.json", "text": "an entry", "entry": True}
        with self.assertRaisesRegex(RuntimeError, "header_prompt"):
            P.pack_text_m9([empty, entry])
        with self.assertRaisesRegex(RuntimeError, "header_prompt"):
            P.user_message("q", [chunks[0], entry], header_prompt=True)

    def test_header_prompt_renders_kb_items_without_a_header(self):
        chunk = {"source": "apache-kafka", "title": "Consumer configs", "path": "raw/a/b.md",
                 "text": "Set max.poll.interval.ms.", "header": "apache-kafka 4.3.2 | b | Consumer configs"}
        entry = {"source": "kb", "title": "Fact", "path": "kb/entry.json", "text": "an entry", "entry": True}
        frame = {"source": "kb", "title": "Frame", "path": "kb/frame.json", "text": "a frame", "frame": True}
        chunks = [chunk, entry, frame]
        got = P.pack_text_m9(chunks)
        self.assertEqual(got, chunk["header"] + "\n" + P.pack_text([chunk]) + "\n\n"
                         + P.pack_text([entry]) + "\n\n" + P.pack_text([frame]))
        message = P.user_message("q", chunks, header_prompt=True)
        self.assertIn(got, message)
        self.assertIn("an entry", message)
        self.assertIn("a frame", message)

    def test_prompts_module_stays_stdlib(self):
        tree = ast.parse((ROOT / "kafka_sre_rag" / "prompts.py").read_text(encoding="utf-8"))
        mods = set()
        for n in ast.walk(tree):
            if isinstance(n, ast.Import):
                mods |= {a.name.split(".")[0] for a in n.names}
            elif isinstance(n, ast.ImportFrom) and n.level == 0:
                mods.add((n.module or "").split(".")[0])
        names = getattr(sys, "stdlib_module_names", None)
        if names is None:
            self.skipTest("stdlib_module_names needs Python 3.10")
        self.assertLessEqual(mods, set(names))


if __name__ == "__main__":
    unittest.main()
