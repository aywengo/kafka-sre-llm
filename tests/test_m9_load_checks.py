"""M9 load checks (kafka_sre_rag/assets.py: check_index_m9, check_frames_pinned, check_ontology). Offline: synthetic
fixtures in temporary folders, no model, no server, no network. The exit codes of table 3.3 are wired and tested elsewhere
(verify, ask, chat and serve in P1; the installer in P4; the chain in P5)."""
import ast
import copy
import hashlib
import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))
sys.path.insert(0, str(ROOT / "tests" / "fixtures" / "kb_frames"))
import kb_frames_fixtures as F  # noqa: E402
import kb_build_frames as B  # noqa: E402
from kafka_sre_rag import assets  # noqa: E402
from kafka_sre_rag.assets import AssetError, check_frames_pinned, check_index_m9, check_ontology  # noqa: E402

ASSETS = ROOT / "kafka_sre_rag" / "assets.py"
SCHEMA_REL = "kafka_sre_rag/fact_frame.schema.json"


def sha(b):
    return hashlib.sha256(b).hexdigest()


def flip(path, at=10):
    b = bytearray(Path(path).read_bytes())
    b[at] ^= 0x01
    Path(path).write_bytes(bytes(b))


def tracked_differs(name, what):
    return (f"error: {name} does not match this release ({what}). "
            f"{name} is part of the repository and the installer does not overwrite it. "
            f"Restore it with git checkout -- {name}, or use a fresh clone of the release.")


def tracked_missing(name):
    return (f"error: {name} is missing. "
            f"{name} is part of the repository and the installer does not overwrite it. "
            f"Restore it with git checkout -- {name}, or use a fresh clone of the release.")


def assert_tracked(test, text, name):
    test.assertIn(name, text)
    test.assertIn("git checkout -- %s" % name, text)
    test.assertNotIn("--repair while online", text)
    test.assertNotIn("again while online", text)


class Tmp(unittest.TestCase):
    def setUp(self):
        self.root = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.root, True)

    def put(self, rel, data):
        p = self.root / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_bytes(data if isinstance(data, bytes) else data.encode("utf-8"))
        return p

    def fails(self, fn, *args, kind=None, text=None):
        with self.assertRaises(AssetError) as cm:
            fn(*args)
        if kind is not None:
            self.assertEqual(cm.exception.kind, kind)
        if text:
            self.assertIn(text, str(cm.exception))
        return str(cm.exception)


ROWS = [{"id": "aa", "text": "one\nline", "n": 1}, {"id": "bb", "text": "ünï \"q\"", "n": 2}, {"id": "cc", "text": "", "n": 3}]


class Index(Tmp):
    IDX, PIN, BASE = "work/m9/index/chunks_m9.jsonl", "work/m9/index/INDEX_M9.json", "work/v3/chunks_s1.jsonl"

    def setUp(self):
        super().setUp()
        self.build()

    def build(self, rows=ROWS, headers=("H one", "H two", "H three"), pin=None):
        base = "".join(json.dumps(r) + "\n" for r in rows).encode("utf-8")
        out = "".join(json.dumps(dict(r, header=h)) + "\n" for r, h in zip(rows, headers)).encode("utf-8")
        self.put(self.IDX, out)
        self.pin = {"input_name": "chunks_s1.jsonl", "input_sha256": sha(base), "output_sha256": sha(out), "rows": len(rows),
                    "versions": {"builder": "1"}, "round_trip": True, "header_format": "m9-header/1"}
        self.pin.update(pin or {})
        self.write_pin()
        self.base_sha = sha(base)

    def write_pin(self):
        self.put(self.PIN, json.dumps(self.pin, indent=1))

    def spec(self, **over):
        s = {"path": self.IDX, "sha256": sha((self.root / self.IDX).read_bytes()), "chunks": len(ROWS),
             "header_format": "m9-header/1",
             "pin_file": {"path": self.PIN, "sha256": sha((self.root / self.PIN).read_bytes())},
             "base": {"path": self.BASE, "sha256": self.base_sha}}
        s.update(over)
        return s

    def test_passes_without_the_base_file_and_returns_the_values(self):
        s = self.spec()
        r = check_index_m9(self.root, s)
        self.assertFalse((self.root / self.BASE).exists())
        self.assertEqual((r["sha256"], r["rows"], r["header_format"]), (s["sha256"], 3, "m9-header/1"))
        self.assertEqual((r["round_trip_sha256"], r["pin_sha256"], r["pin_file"]),
                         (self.base_sha, s["pin_file"]["sha256"], "INDEX_M9.json"))
        self.assertTrue(r["header_on_every_row"] and r["round_trip"])

    def test_a_flipped_byte_of_the_index(self):
        s = self.spec()
        want = s["sha256"]
        flip(self.root / self.IDX)
        got = sha((self.root / self.IDX).read_bytes())
        text = self.fails(check_index_m9, self.root, s, kind="differs", text="Run the installer with --repair")
        self.assertEqual(text, "error: %s does not match this release (sha256 %s instead of %s). "
                         "Run the installer with --repair while online." % (self.IDX, got[:12], want[:12]))

    def test_a_flipped_byte_of_the_pin_file_anywhere(self):
        s = self.spec()
        n = len((self.root / self.PIN).read_bytes())
        for at in (0, n // 2, n - 1):                  # the last byte is a newline or brace: still a failure
            with self.subTest(at=at):
                flip(self.root / self.PIN, at)
                self.fails(check_index_m9, self.root, s, kind="differs")
                flip(self.root / self.PIN, at)         # restore
        check_index_m9(self.root, s)

    def test_missing_files(self):
        s = self.spec()
        (self.root / self.IDX).unlink()
        self.fails(check_index_m9, self.root, s, kind="missing", text="Run the installer again while online")
        self.build()
        s = self.spec()
        (self.root / self.PIN).unlink()
        self.fails(check_index_m9, self.root, s, kind="missing")

    def with_pin(self, **changes):
        """A pin file that differs in one field, with the spec's pin sha256 recomputed (so only the field is wrong)."""
        for k, v in changes.items():
            if v is KeyError:
                del self.pin[k]
            else:
                self.pin[k] = v
        self.write_pin()
        return self.spec()

    def test_each_pin_field_that_disagrees(self):
        cases = {"input_sha256": "1" * 64, "input_name": "other.jsonl", "output_sha256": "2" * 64, "rows": 4,
                 "header_format": "m9-header/2", "round_trip": False}
        for key, bad in cases.items():
            with self.subTest(key=key):
                self.build()
                s = self.with_pin(**{key: bad})
                self.fails(check_index_m9, self.root, s, kind="differs", text=key)

    def test_round_trip_must_be_json_true(self):
        for bad in ("true", 1, None):
            self.build()
            self.fails(check_index_m9, self.root, self.with_pin(round_trip=bad), text="round_trip")

    def test_rows_is_not_a_boolean(self):
        self.build(rows=ROWS[:1], headers=("H",))
        s = self.with_pin(rows=True)
        self.fails(check_index_m9, self.root, self.spec(chunks=1, pin_file=s["pin_file"]), text="rows")

    def test_missing_or_extra_pin_key(self):
        for key in assets.M9_PIN_KEYS:
            with self.subTest(missing=key):
                self.build()
                self.fails(check_index_m9, self.root, self.with_pin(**{key: KeyError}), text="missing key " + key)
        for alias in ("HEADER_FORMAT", "M9_HEADER_FORMAT", "extra"):
            with self.subTest(extra=alias):
                self.build()
                self.fails(check_index_m9, self.root, self.with_pin(**{alias: "m9-header/1"}), text="unexpected key " + alias)

    def test_pin_file_not_an_object(self):
        self.put(self.PIN, "[1]")
        self.fails(check_index_m9, self.root, self.spec(), text="not a JSON object")
        self.put(self.PIN, "{")
        self.fails(check_index_m9, self.root, self.spec(), text="not valid JSON")

    def rebuild_with(self, mutate):
        out = "".join(mutate(i, dict(r, header="H%d" % i)) for i, r in enumerate(ROWS)).encode("utf-8")
        self.put(self.IDX, out)
        self.pin["output_sha256"] = sha(out)
        self.write_pin()
        return self.spec()

    def test_a_row_without_header_names_the_row(self):
        def mutate(i, r):
            if i == 1:
                del r["header"]
            return json.dumps(r) + "\n"
        text = self.fails(check_index_m9, self.root, self.rebuild_with(mutate), kind="differs", text="row 2")
        self.assertNotIn("ünï", text)

    def test_an_empty_or_non_string_header(self):
        for bad in ("", None, 5, ["x"]):
            with self.subTest(header=bad):
                def mutate(i, r, bad=bad):
                    if i == 2:
                        r["header"] = bad
                    return json.dumps(r) + "\n"
                self.fails(check_index_m9, self.root, self.rebuild_with(mutate), text="row 3")

    def test_a_row_that_is_not_json(self):
        self.fails(check_index_m9, self.root, self.rebuild_with(lambda i, r: "{bad\n" if i == 0 else json.dumps(r) + "\n"),
                   text="row 1")

    def test_the_first_failing_row_is_the_one_named(self):
        self.fails(check_index_m9, self.root,
                   self.rebuild_with(lambda i, r: json.dumps({k: v for k, v in r.items() if k != "header"} if i else r) + "\n"),
                   text="row 2")

    def test_the_round_trip_catches_a_changed_row_with_a_matching_pin(self):
        """Rows and headers are fine and the pin file agrees with the index, but a value differs from the base."""
        s = self.rebuild_with(lambda i, r: json.dumps(dict(r, n=99) if i == 0 else r) + "\n")
        self.fails(check_index_m9, self.root, s, kind="differs", text="without its headers")

    def test_a_row_count_that_disagrees_with_the_pin(self):
        s = self.spec(chunks=2)
        self.fails(check_index_m9, self.root, s, text="rows")        # the pin says 3 rows: the pin disagrees first

    def test_a_spec_that_is_not_filled_in(self):
        for bad in (None, {}, "x"):
            self.fails(check_index_m9, self.root, bad, kind="", text="not filled in")
        for key in ("path", "sha256", "chunks", "header_format", "pin_file", "base"):
            s = self.spec()
            del s[key]
            self.fails(check_index_m9, self.root, s, kind="", text="not filled in")
        s = self.spec()
        s["base"] = {"path": self.BASE, "sha256": None}
        self.fails(check_index_m9, self.root, s, text="not filled in")
        self.fails(check_index_m9, self.root, self.spec(path="/etc/passwd"), text="not filled in")
        self.fails(check_index_m9, self.root, self.spec(path="../x"), text="not filled in")


class Frames(Tmp):
    REC = "work/m9/frames/RECORD.json"

    def setUp(self):
        super().setUp()
        self.put(SCHEMA_REL, (ROOT / SCHEMA_REL).read_bytes())
        frames, drops, counts = B.build(F.entries(), B.Context(F.SOURCES, F.PIN, B.DictChunks(F.CH)))
        out = self.root / "work/m9/frames"
        B.write_outputs(out, frames, drops, counts, {}, "2026-12-01T00:00:00Z")
        p = mock.patch("retrieve.reranker", side_effect=AssertionError("the real reranker was loaded"))
        p.start()
        self.addCleanup(p.stop)

    def rec(self):
        return json.loads((self.root / self.REC).read_text())

    def spec(self, **over):
        rec = self.rec()
        s = {"enabled": True, "record": self.REC, "record_sha256": sha((self.root / self.REC).read_bytes()),
             "file_sha256": rec["sha256"], "count": rec["frames"], "rules_version": rec["rules_version"],
             "schema_sha256": sha((self.root / SCHEMA_REL).read_bytes())}
        s.update(over)
        return s

    def test_passes_and_runs_kbframes_load(self):
        s = self.spec()
        with mock.patch("kafka_sre_rag.kb_frames.KbFrames.load", wraps=__import__("kafka_sre_rag.kb_frames", fromlist=["x"]).KbFrames.load) as ld:
            r = check_frames_pinned(self.root, s)
        ld.assert_called_once()
        self.assertEqual(r, {"enabled": True, "sha256": s["file_sha256"], "count": s["count"], "rules_version": s["rules_version"],
                             "record_sha256": s["record_sha256"], "schema_sha256": s["schema_sha256"], "loaded": True})

    def test_wrong_pins(self):
        for key, bad in (("record_sha256", "3" * 64), ("file_sha256", "4" * 64), ("count", 99), ("rules_version", "kbf-rules/2"),
                         ("schema_sha256", "5" * 64)):
            with self.subTest(key=key):
                self.fails(check_frames_pinned, self.root, self.spec(**{key: bad}), kind="differs")

    def test_a_flipped_byte_of_the_frames_file_and_the_record(self):
        s = self.spec()
        frames = self.root / "work/m9/frames" / self.rec()["file"]
        want = s["file_sha256"]
        flip(frames, 5)
        got = sha(frames.read_bytes())
        frames_name = str(Path(self.REC).parent / self.rec()["file"])
        text = self.fails(check_frames_pinned, self.root, s, kind="differs")
        self.assertEqual(text, "error: %s does not match this release (sha256 %s instead of %s). "
                         "Run the installer with --repair while online." % (frames_name, got[:12], want[:12]))
        flip(frames, 5)
        check_frames_pinned(self.root, s)
        flip(self.root / self.REC, 3)
        self.fails(check_frames_pinned, self.root, s, kind="differs")

    def test_a_changed_schema_file(self):
        s = self.spec()
        path = self.root / SCHEMA_REL
        want = sha(path.read_bytes())
        flip(path, 20)
        got = sha(path.read_bytes())
        text = self.fails(check_frames_pinned, self.root, s, kind="differs", text="fact_frame.schema.json")
        self.assertEqual(text, tracked_differs(SCHEMA_REL, "sha256 %s instead of %s" % (got[:12], want[:12])))
        assert_tracked(self, text, SCHEMA_REL)

    def test_a_missing_schema_file(self):
        s = self.spec()
        (self.root / SCHEMA_REL).unlink()
        text = self.fails(check_frames_pinned, self.root, s, kind="missing", text=SCHEMA_REL)
        self.assertEqual(text, tracked_missing(SCHEMA_REL))
        assert_tracked(self, text, SCHEMA_REL)

    def test_the_record_that_disagrees_with_the_pins(self):
        for key, bad, shown in (("frames", 99, "frames"), ("rules_version", "kbf-rules/2", "rules_version"),
                                ("frame_schema_sha256", "6" * 64, "frame_schema_sha256")):
            with self.subTest(key=key):
                s = self.spec()
                rec = self.rec()
                rec[key] = bad
                self.put(self.REC, json.dumps(rec))
                s["record_sha256"] = sha((self.root / self.REC).read_bytes())
                self.fails(check_frames_pinned, self.root, s, kind="differs", text=shown)
                self.setUp()

    def test_kbframes_load_failure_becomes_asset_error(self):
        """The pins all agree, but the frames are not canonical JSON lines: only load()'s own checks catch it."""
        rec = self.rec()
        frames = self.root / "work/m9/frames" / rec["file"]
        rows = [json.loads(l) for l in frames.read_text().split("\n") if l]
        body = "".join(json.dumps(r, indent=1).replace("\n", "") + "\n" for r in rows).encode()
        frames.write_bytes(body)
        rec["sha256"] = sha(body)
        self.put(self.REC, json.dumps(rec))
        s = self.spec()
        self.fails(check_frames_pinned, self.root, s, kind="differs", text="KbFrames.load refused it")

    def test_missing_record_and_frames_file(self):
        s = self.spec()
        frames = self.root / "work/m9/frames" / self.rec()["file"]
        frames.unlink()
        self.fails(check_frames_pinned, self.root, s, kind="missing", text="Run the installer again while online")
        (self.root / self.REC).unlink()
        self.fails(check_frames_pinned, self.root, s, kind="missing")

    def test_null_absent_and_malformed_blocks_are_not_filled_in(self):
        for bad in (None, {}, {"reason": "x"}, {"enabled": None}, {"enabled": 1}, {"enabled": "false"}, {"enabled": 0}, "off", []):
            with self.subTest(block=bad):
                self.fails(check_frames_pinned, self.root, bad, kind="", text="the release manifest is not filled in")

    def test_enabled_false_passes_and_reads_nothing(self):
        empty = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, empty, True)
        self.assertEqual(check_frames_pinned(empty, {"enabled": False}), {"enabled": False, "reason": None})
        self.assertEqual(check_frames_pinned(empty, {"enabled": False, "reason": "W191 (4) P4"}),
                         {"enabled": False, "reason": "W191 (4) P4"})

    def test_an_enabled_block_with_a_field_missing(self):
        for key in ("record", "record_sha256", "file_sha256", "count", "rules_version", "schema_sha256"):
            s = self.spec()
            del s[key]
            self.fails(check_frames_pinned, self.root, s, kind="", text="not filled in")
        self.fails(check_frames_pinned, self.root, self.spec(count=True), text="not filled in")
        self.fails(check_frames_pinned, self.root, self.spec(record="../x"), text="not filled in")


class Ontology(Tmp):
    ONTO = "kafka_sre_rag/ontology"
    FILES = {"operational/ownership.yaml": "a: 1\n", "operational/collectors.yaml": "b: 2\n", "schema/x.schema.json": "{}\n"}

    def setUp(self):
        super().setUp()
        for rel, text in self.FILES.items():
            self.put(self.ONTO + "/" + rel, text)
        self.write_prov({r: sha(t.encode()) for r, t in self.FILES.items()})
        os.environ.pop("KSRE_ONTOLOGY_PATH", None)
        self.addCleanup(os.environ.pop, "KSRE_ONTOLOGY_PATH", None)

    def write_prov(self, files):
        self.put(self.ONTO + "/PROVENANCE.json", json.dumps({"version": "0", "files": files}, indent=2))
        self.prov = sha((self.root / self.ONTO / "PROVENANCE.json").read_bytes())

    def test_passes(self):
        r = check_ontology(self.root, self.prov)
        self.assertEqual(r, {"files": 3, "provenance_sha256": self.prov, "ksre_ontology_path_set": False})

    def test_a_byte_of_each_kind_of_file(self):
        for rel in self.FILES:
            with self.subTest(rel=rel):
                path = self.root / self.ONTO / rel
                want = sha(path.read_bytes())
                flip(path, 1)
                got = sha(path.read_bytes())
                name = self.ONTO + "/" + rel
                text = self.fails(check_ontology, self.root, self.prov, kind="differs", text=rel)
                self.assertEqual(text, tracked_differs(name, "sha256 %s instead of %s" % (got[:12], want[:12])))
                assert_tracked(self, text, name)
                flip(path, 1)
        check_ontology(self.root, self.prov)

    def test_the_first_mismatching_file_is_named(self):
        flip(self.root / self.ONTO / "schema/x.schema.json", 0)
        flip(self.root / self.ONTO / "operational/collectors.yaml", 0)
        self.fails(check_ontology, self.root, self.prov, text="operational/collectors.yaml")

    def test_a_byte_of_provenance(self):
        path = self.root / self.ONTO / "PROVENANCE.json"
        want = self.prov
        flip(path, 4)
        got = sha(path.read_bytes())
        name = self.ONTO + "/PROVENANCE.json"
        text = self.fails(check_ontology, self.root, self.prov, kind="differs", text="PROVENANCE.json")
        self.assertEqual(text, tracked_differs(name, "sha256 %s instead of %s" % (got[:12], want[:12])))
        assert_tracked(self, text, name)

    def test_a_missing_file_and_a_missing_provenance(self):
        (self.root / self.ONTO / "operational/actions.yaml").write_text("")        # unlisted: ignored
        name = self.ONTO + "/operational/ownership.yaml"
        (self.root / self.ONTO / "operational/ownership.yaml").unlink()
        text = self.fails(check_ontology, self.root, self.prov, kind="missing", text=name)
        self.assertEqual(text, tracked_missing(name))
        assert_tracked(self, text, name)
        prov = self.ONTO + "/PROVENANCE.json"
        (self.root / self.ONTO / "PROVENANCE.json").unlink()
        text = self.fails(check_ontology, self.root, self.prov, kind="missing", text=prov)
        self.assertEqual(text, tracked_missing(prov))
        assert_tracked(self, text, prov)

    def test_ksre_ontology_path_is_reported_not_refused(self):
        with mock.patch.dict(os.environ, {"KSRE_ONTOLOGY_PATH": "/somewhere/else"}):
            r = check_ontology(self.root, self.prov)
        self.assertTrue(r["ksre_ontology_path_set"])
        self.assertFalse(check_ontology(self.root, self.prov)["ksre_ontology_path_set"])

    def test_bad_arguments_and_entries(self):
        for bad in (None, "abc", "G" * 64):
            self.fails(check_ontology, self.root, bad, kind="", text="not filled in")
        name = self.ONTO + "/PROVENANCE.json"
        self.write_prov({"../x": "0" * 64})
        text = self.fails(check_ontology, self.root, self.prov, text="malformed")
        self.assertEqual(text, tracked_differs(name, "a listed file entry is malformed"))
        assert_tracked(self, text, name)
        self.write_prov({})
        text = self.fails(check_ontology, self.root, self.prov, text="lists no files")
        self.assertEqual(text, tracked_differs(name, "it lists no files"))
        assert_tracked(self, text, name)

    def test_the_repos_own_vendored_files_pass_with_the_hash_read_from_the_file(self):
        want = sha((ROOT / "kafka_sre_rag/ontology/PROVENANCE.json").read_bytes())
        self.assertTrue(want.startswith("ba6f8117"), "PROVENANCE.json changed: update the pin in the release record, then here")
        r = check_ontology(ROOT, want)
        self.assertEqual((r["files"], r["provenance_sha256"]), (11, want))


class Python39(unittest.TestCase):
    def test_assets_is_valid_python_39_and_standard_library_at_import(self):
        src = ASSETS.read_text(encoding="utf-8")
        ast.parse(src, filename="assets.py", feature_version=(3, 9))
        exe = shutil.which("python3.9")
        if exe:
            r = subprocess.run([exe, "-c", "import ast,sys;compile(open(sys.argv[1]).read(),'assets.py','exec')", str(ASSETS)],
                               capture_output=True, text=True)
            self.assertEqual(r.returncode, 0, r.stderr)
        top = [n for n in ast.parse(src).body if isinstance(n, (ast.Import, ast.ImportFrom))]
        names = {n.module.split(".")[0] if isinstance(n, ast.ImportFrom) else a.name.split(".")[0]
                 for n in top for a in (n.names if isinstance(n, ast.Import) else [None])}
        self.assertEqual(names, {"hashlib", "json", "os", "sys", "urllib", "pathlib"})
        self.assertNotIn("kafka_sre_rag", names)

    def test_no_alias_for_the_header_format_and_no_prompts_import(self):
        src = ASSETS.read_text(encoding="utf-8")
        self.assertNotIn("M9_HEADER_FORMAT", src)
        self.assertNotIn("import prompts", src)
        self.assertNotIn("from kafka_sre_rag import prompts", src)


if __name__ == "__main__":
    unittest.main()
