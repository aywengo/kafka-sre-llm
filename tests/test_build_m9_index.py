"""M9-2b: the index builder on a synthetic file. No real index."""
import hashlib
import importlib.util
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

# Unusual spacing on the first row. A JSON unicode escape on the second. Generic stems, an empty
# title, a release tag, a v-prefixed tag, a commit hash and a missing ref.
SOURCES = """\
sources:
  - name: apache-kafka
    ref: 4.3.2
  - name: argo-cd
    ref: v3.6.1
  - name: kubernetes
    ref: "0123456789abcdef0123456789abcdef01234567"
  - name: runbooks
    local: ./data/runbooks/runbooks
  - name: strimzi
    ref: 1.3.1
"""
INDEX = (
    '{ "source" : "apache-kafka" , "path" : "docs/ops/consumer.md" , "title" : "Poll loop" , '
    '"text" : "Set max.poll.interval.ms." }\n'
    '{"source":"strimzi","path":"documentation/ops/README.adoc","title":"","text":"caf\\u00e9 \\u2603"}\n'
    '{"source":"argo-cd","path":"website/docs/user-guide/index.md","title":"Sync","text":"sync the app"}\n'
    '{"source":"kubernetes","path":"content/en/docs/concepts/_index.md","title":"Concepts","text":"overview"}\n'
    '{"source":"runbooks","path":"kafka/readme.md","title":"Lag","text":"check lag"}\n'
)
# Pinned after the builder's own bytes. A change to the header format or the insertion changes this.
PINNED_OUTPUT_SHA256 = "7c75f9c125ff9c5859a2a42d97de137af4952cf11df9516dd6688f9b842aae63"

PIN_KEYS = {"input_name", "input_sha256", "output_sha256", "rows", "versions", "round_trip", "header_format"}


def load_builder():
    spec = importlib.util.spec_from_file_location("build_m9_index", ROOT / "scripts" / "build_m9_index.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class BuilderTests(unittest.TestCase):
    def setUp(self):
        self.mod = load_builder()
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.sources = self.root / "sources.yaml"
        self.sources.write_text(SOURCES, encoding="utf-8")
        self.index = self.root / "tiny.jsonl"
        self.index.write_bytes(INDEX.encode("utf-8"))
        self.out = self.root / "out"

    def test_sha256_mismatch_exits_nonzero_and_writes_nothing(self):
        self.assertFalse(self.out.exists())
        proc = subprocess.run(
            [sys.executable, str(ROOT / "scripts" / "build_m9_index.py"),
             "--index", str(self.index), "--sha256", "0" * 64,
             "--sources", str(self.sources),
             "--out", str(self.out / "chunks_m9.jsonl"),
             "--pin", str(self.out / "INDEX_M9.json")],
            capture_output=True, text=True)
        self.assertNotEqual(proc.returncode, 0)
        self.assertIn("sha256 mismatch", proc.stderr)
        self.assertFalse(self.out.exists())
        self.out.mkdir()
        (self.out / "keep").write_text("x", encoding="utf-8")
        with self.assertRaises(self.mod.BuildError):
            self.mod.build_index(self.index, "0" * 64, self.sources, self.out)
        self.assertEqual([p.name for p in self.out.iterdir()], ["keep"])

    def test_round_trip_header_order_counts_and_pin(self):
        pin = self.mod.build_index(self.index, hashlib.sha256(INDEX.encode("utf-8")).hexdigest(),
                                   self.sources, self.out)
        out_path = self.out / "chunks_m9.jsonl"
        pin_path = self.out / "INDEX_M9.json"
        out_bytes = out_path.read_bytes()
        self.assertEqual(hashlib.sha256(out_bytes).hexdigest(), pin["output_sha256"])
        stripped = []
        for inn, outt in zip(INDEX.encode("utf-8").split(b"\n")[:-1], out_bytes.split(b"\n")[:-1]):
            loaded_in = json.loads(inn)
            loaded = json.loads(outt)
            self.assertEqual(list(loaded.keys())[-1], "header")
            self.assertEqual(list(loaded.keys())[:-1], list(loaded_in.keys()))
            self.assertEqual({k: loaded[k] for k in loaded_in}, loaded_in)
            dumped = json.dumps(loaded["header"], ensure_ascii=False, separators=(", ", ": "), sort_keys=True)
            suffix = (", \"header\": " + dumped).encode("utf-8")
            self.assertEqual(outt.replace(suffix, b"", 1), inn)
            stripped.append(inn)
        self.assertEqual(b"\n".join(stripped) + b"\n", INDEX.encode("utf-8"))
        self.assertIn(b"\\u00e9", out_bytes)
        self.assertIn(b"\\u2603", out_bytes)
        rows = [json.loads(l) for l in out_bytes.decode("utf-8").splitlines()]
        self.assertEqual(len(rows), 5)
        self.assertEqual(pin["rows"], 5)
        self.assertIsInstance(pin["rows"], int)
        self.assertEqual(rows[0]["header"], "apache-kafka 4.3.2 | consumer | Poll loop")
        self.assertEqual(rows[1]["header"], "strimzi 1.3.1 | ops/README")
        self.assertEqual(rows[2]["header"], "argo-cd v3.6.1 | user-guide/index | Sync")
        self.assertEqual(rows[3]["header"], "kubernetes | concepts/_index | Concepts")
        self.assertEqual(rows[4]["header"], "runbooks | kafka/readme | Lag")
        text = pin_path.read_text(encoding="utf-8")
        self.assertTrue(text.endswith("\n") and not text.endswith("\n\n"))
        loaded_pin = json.loads(text)
        self.assertEqual(set(loaded_pin), PIN_KEYS)
        self.assertEqual(set(pin), PIN_KEYS)
        self.assertEqual(loaded_pin["input_name"], "tiny.jsonl")
        self.assertEqual(loaded_pin["input_sha256"], hashlib.sha256(INDEX.encode("utf-8")).hexdigest())
        self.assertEqual(loaded_pin["output_sha256"], hashlib.sha256(out_bytes).hexdigest())
        self.assertEqual(loaded_pin["rows"], 5)
        self.assertIs(loaded_pin["round_trip"], True)
        self.assertEqual(loaded_pin["header_format"], "m9-header/1")
        self.assertEqual(loaded_pin["versions"], {
            "apache-kafka": "4.3.2", "argo-cd": "v3.6.1", "kubernetes": None,
            "runbooks": None, "strimzi": "1.3.1"})
        self.assertTrue(text.startswith('{\n  "header_format"'))
        self.assertEqual(pin["output_sha256"], PINNED_OUTPUT_SHA256)
        self.assertTrue(out_bytes.split(b"\n", 1)[0].startswith(b'{ "source" : "apache-kafka"'))

    def test_default_names_pass_check_index_m9(self):
        """The label's two paths, on a synthetic input whose lines are ordinary json.dumps."""
        from kafka_sre_rag.assets import check_index_m9

        rows = [
            {"source": "apache-kafka", "path": "docs/ops/consumer.md", "title": "Poll loop",
             "text": "Set max.poll.interval.ms."},
            {"source": "strimzi", "path": "documentation/ops/rolling.md", "title": "Roll",
             "text": "Use maxUnavailable."},
        ]
        raw = "".join(json.dumps(row) + "\n" for row in rows).encode("utf-8")
        index = self.root / "chunks_s1.jsonl"
        index.write_bytes(raw)
        out_rel = "work/m9/index/chunks_m9.jsonl"
        pin_rel = "work/m9/index/INDEX_M9.json"
        pin = self.mod.build_index(index, hashlib.sha256(raw).hexdigest(), self.sources,
                                   out_path=self.root / out_rel, pin_path=self.root / pin_rel)
        self.assertEqual(pin["input_name"], "chunks_s1.jsonl")
        self.assertEqual(set(pin), PIN_KEYS)
        spec = {
            "path": out_rel,
            "sha256": pin["output_sha256"],
            "chunks": pin["rows"],
            "header_format": "m9-header/1",
            "pin_file": {"path": pin_rel, "sha256": hashlib.sha256((self.root / pin_rel).read_bytes()).hexdigest()},
            "base": {"path": "work/v3/chunks_s1.jsonl", "sha256": pin["input_sha256"]},
        }
        report = check_index_m9(self.root, spec)
        self.assertEqual(report["rows"], 2)
        self.assertTrue(report["header_on_every_row"])
        self.assertTrue(report["round_trip"])
        self.assertEqual(report["round_trip_sha256"], pin["input_sha256"])
        self.assertEqual(report["pin_file"], "INDEX_M9.json")
        self.assertFalse((self.root / "work/v3/chunks_s1.jsonl").exists())


if __name__ == "__main__":
    unittest.main()
