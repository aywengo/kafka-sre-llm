"""M7 B21: the v4.0.0 byte check (scripts/m7_v4_bytecheck.py) on synthetic data: no D7 text, no server, no model."""
import copy
import json
import sys
import tempfile
import types
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))
import m7_v4_bytecheck as B  # noqa: E402
from kafka_sre_rag import generators  # noqa: E402


def side(ids, **over):
    items = {}
    for i in ids:
        bodies = {n: {"plain": "p" + i + n, "stream": "s" + i + n, "keys_plain": ["messages", "model"],
                      "keys_stream": ["messages", "model", "stream"]} for n in ("expand", "answer")}
        items[i] = {"id": i, "expand_sha": "e" + i, "answer_sha": "a" + i, "bodies": bodies, "pack_chars": 100, "n_pack": 2,
                    "cards": {"cards_found": 1, "cards": 1, "chars": 50}, "sources": [["s", "t", "p"], ["s2", "t2", "p2"]]}
    return {"package": "/x", "constants": dict(B.EXPECTED), "items": items, "tools_imported": False, **over}


def rows(ids):
    return [{"id": i, "pack": ["a", "b"], "kb_entries": {"pack_chars": 100}, "lookup": {"cards_found": 1, "cards": 1, "chars": 50},
             "sources": [{"source": "s", "title": "t", "path": "p"}, {"source": "s2", "title": "t2", "path": "p2"}]} for i in ids]


class Compare(unittest.TestCase):
    ids = ["d-1", "d-2", "d-3"]

    def test_identical(self):
        lines, total, ok = B.compare(side(self.ids), side(self.ids), rows(self.ids))
        self.assertTrue(ok)
        self.assertEqual(total, "3/3 identical")
        self.assertEqual(len(lines), 3)

    def test_changed_messages_name_the_item(self):
        new = side(self.ids)
        new["items"]["d-2"]["answer_sha"] = "other"
        lines, total, ok = B.compare(side(self.ids), new, rows(self.ids))
        self.assertFalse(ok)
        self.assertEqual(total, "2/3 identical; differing: d-2")
        self.assertIn("d-2 DIFFERENT: answer messages differ", lines[1])

    def test_changed_request_body(self):
        new = side(self.ids)
        new["items"]["d-3"]["bodies"]["answer"]["plain"] = "other"
        _, total, ok = B.compare(side(self.ids), new, rows(self.ids))
        self.assertFalse(ok)
        self.assertIn("differing: d-3", total)

    def test_both_sides_wrong_the_same_way_is_caught_by_the_recorded_row(self):
        bad = side(self.ids)
        bad["items"]["d-1"]["pack_chars"] = 99
        _, total, ok = B.compare(bad, copy.deepcopy(bad), rows(self.ids))
        self.assertFalse(ok)
        self.assertIn("differing: d-1", total)

    def test_error_in_a_child_is_a_difference(self):
        new = side(self.ids)
        new["items"]["d-1"] = {"id": "d-1", "error": "KeyError: x"}
        _, total, ok = B.compare(side(self.ids), new, rows(self.ids))
        self.assertFalse(ok)
        self.assertIn("d-1", total)

    def test_payload_report(self):
        _, ok = B.payload_report(side(self.ids), side(self.ids))
        self.assertTrue(ok)
        new = side(self.ids)
        new["items"]["d-1"]["bodies"]["answer"]["keys_plain"] = ["messages", "model", "tools"]
        lines, ok = B.payload_report(side(self.ids), new)
        self.assertFalse(ok)
        self.assertTrue(any("tools" in l and "FAIL" in l for l in lines))
        _, ok = B.payload_report(side(self.ids), side(self.ids, tools_imported=True))
        self.assertFalse(ok)

    def test_constants_report(self):
        _, ok = B.constants_report(side(self.ids), side(self.ids))
        self.assertTrue(ok)
        new = side(self.ids)
        new["constants"]["INSTRUCTION"] = "0" * 64
        lines, ok = B.constants_report(side(self.ids), new)
        self.assertFalse(ok)
        self.assertTrue(any("INSTRUCTION" in l and "DIFFERENT" in l for l in lines))

    def test_constants_of_a_changed_prompt(self):
        mod = types.SimpleNamespace(SYSTEM_PROMPT="s", INSTRUCTION="i", EXPAND_SYSTEM="e")
        self.assertNotEqual(B.constants_of(mod), B.EXPECTED)

    def test_full_question(self):
        self.assertEqual(B.full_question({"question": "q"}), "q")
        self.assertEqual(B.full_question({"question": "q", "evidence": "e"}), "q\n\nEvidence:\ne")


class Bodies(unittest.TestCase):
    def test_stub_transport_no_tools_key_and_stable_bytes(self):
        msgs = {"answer": [{"role": "system", "content": "s"}, {"role": "user", "content": "u"}]}
        a = B.capture_bodies(generators, msgs, {"answer": 5})
        b = B.capture_bodies(generators, msgs, {"answer": 5})
        self.assertEqual(a, b)
        self.assertEqual(a["answer"]["keys_plain"], ["chat_template_kwargs", "max_tokens", "messages", "model", "temperature"])
        self.assertNotIn("tools", a["answer"]["keys_stream"])
        c = B.capture_bodies(generators, {"answer": [{"role": "user", "content": "other"}]}, {"answer": 5})
        self.assertNotEqual(a["answer"]["plain"], c["answer"]["plain"])


class Cli(unittest.TestCase):
    def test_check_exit_code_follows_the_result(self):
        with tempfile.TemporaryDirectory() as d:
            ans, items = Path(d) / "a.jsonl", Path(d) / "i.jsonl"
            ans.write_text(json.dumps(rows(["d-1"])[0]) + "\n")
            items.write_text(json.dumps({"id": "d-1", "question": "q"}) + "\n")
            outs = [side(["d-1"], package="/old"), side(["d-1"], package="/new")]
            orig = B.run_emit
            B.run_emit = lambda tree, answers, items: outs.pop(0)
            try:
                import contextlib
                import io
                buf = io.StringIO()
                with contextlib.redirect_stdout(buf):
                    rc = B.main(["check", "--old", "o", "--new", "n", "--answers", str(ans), "--items", str(items)])
                self.assertEqual(rc, 0)
                self.assertIn("(a) 1/1 identical", buf.getvalue())
                outs[:] = [side(["d-1"], package="/old"), side(["d-1"], package="/new")]
                outs[1]["items"]["d-1"]["expand_sha"] = "x"
                buf = io.StringIO()
                with contextlib.redirect_stdout(buf):
                    rc = B.main(["check", "--old", "o", "--new", "n", "--answers", str(ans), "--items", str(items)])
                self.assertEqual(rc, 1)
                self.assertIn("differing: d-1", buf.getvalue())
            finally:
                B.run_emit = orig


def sha256(data):
    import hashlib
    return hashlib.sha256(data).hexdigest()


class Record(unittest.TestCase):
    """preview.3 route (a): write_record also hashes the runtime files that differ between --old and --new. Tiny made-up trees."""
    PINS = ("kafka_sre_rag/prompts.py", "kafka_sre_rag/pipeline.py")
    OLD = "9" * 40
    NEW = "a" * 40

    def make(self, d, old_files, new_files, pins=PINS):
        trees = {}
        for name, files in (("old", old_files), ("new", new_files)):
            root = Path(d) / name
            conf = {"RE": {"runtime_files_sha256": {rel: "0" * 64 for rel in pins}}}
            files = {"eval/m7/release_test/configs.json": json.dumps(conf).encode(), **files}
            for rel, data in files.items():
                p = root / rel
                p.parent.mkdir(parents=True, exist_ok=True)
                p.write_bytes(data)
            trees[name] = root
        return trees["old"], trees["new"]

    def base(self):
        return {"kafka_sre_rag/prompts.py": b"P = 1\n", "kafka_sre_rag/pipeline.py": b"x = 1\n",
                "kafka_sre_rag/tools/diagnose.py": b"d = 1\n", "kafka_sre_rag/tools/k8s_server.py": b"k = 1\n",
                "scripts/retrieve.py": b"r = 1\n", "scripts/build_m9_index.py": b"b = 1\n", "scripts/other.py": b"o = 1\n"}

    def record(self, old_files, new_files, pins=PINS):
        import contextlib
        import io
        with tempfile.TemporaryDirectory() as d:
            old, new = self.make(d, old_files, new_files, pins)
            out = Path(d) / "rec.json"
            args = types.SimpleNamespace(old=str(old), new=str(new), old_commit=self.OLD, new_commit=self.NEW, record_out=str(out))
            buf = io.StringIO()
            with contextlib.redirect_stdout(buf):
                B.write_record(args, "TOTAL PASS: (a) 1/1 identical; (b) ok; (c) ok")
            raw = out.read_text(encoding="utf-8")
        return json.loads(raw), raw, buf.getvalue()

    def test_a_differing_runtime_file_is_recorded_with_the_new_sha256(self):
        new = {**self.base(), "kafka_sre_rag/tools/k8s_server.py": b"k = 2\n"}
        rec, _, out = self.record(self.base(), new)
        self.assertEqual(rec["files"]["kafka_sre_rag/tools/k8s_server.py"], sha256(b"k = 2\n"))
        self.assertIn("differs between the trees, recorded: kafka_sre_rag/tools/k8s_server.py", out)

    def test_an_identical_file_is_not_recorded_beyond_the_pins(self):
        new = {**self.base(), "kafka_sre_rag/tools/k8s_server.py": b"k = 2\n"}
        rec, _, _ = self.record(self.base(), new)
        self.assertNotIn("kafka_sre_rag/tools/diagnose.py", rec["files"])
        self.assertEqual(set(rec["files"]), set(self.PINS) | {"kafka_sre_rag/tools/k8s_server.py"})

    def test_pycache_and_pyc_files_are_never_recorded(self):
        old = {**self.base(), "kafka_sre_rag/__pycache__/prompts.cpython-312.pyc": b"old",
               "kafka_sre_rag/tools/stray.pyc": b"old"}
        new = {**self.base(), "kafka_sre_rag/__pycache__/prompts.cpython-312.pyc": b"new",
               "kafka_sre_rag/tools/stray.pyc": b"new", "kafka_sre_rag/tools/__pycache__/k8s_server.cpython-312.pyc": b"only new",
               "kafka_sre_rag/tools/__pycache__/notes.txt": b"only new", "kafka_sre_rag/only_new.pyc": b"only new"}
        rec, _, out = self.record(old, new)
        self.assertEqual(set(rec["files"]), set(self.PINS))
        self.assertNotIn("pycache", out)
        self.assertNotIn(".pyc", out)

    def test_a_differing_file_outside_the_runtime_paths_is_not_recorded(self):
        new = {**self.base(), "scripts/other.py": b"o = 2\n", "installer/manifest.py": b"m = 2\n", "tests/test_x.py": b"t\n",
               "kafka_sre_rag2/x.py": b"not the package\n", "README.md": b"changed\n"}
        old = {**self.base(), "installer/manifest.py": b"m = 1\n", "kafka_sre_rag2/x.py": b"old\n", "README.md": b"old\n"}
        rec, _, out = self.record(old, new)
        self.assertEqual(set(rec["files"]), set(self.PINS))
        self.assertNotIn("recorded", out.replace("record written", ""))

    def test_retrieve_py_and_build_m9_index_py_are_recorded_when_they_differ(self):
        new = {**self.base(), "scripts/retrieve.py": b"r = 2\n", "scripts/build_m9_index.py": b"b = 2\n"}
        rec, _, _ = self.record(self.base(), new)
        self.assertEqual(rec["files"]["scripts/retrieve.py"], sha256(b"r = 2\n"))
        self.assertEqual(rec["files"]["scripts/build_m9_index.py"], sha256(b"b = 2\n"))
        same, _, _ = self.record(self.base(), self.base())
        self.assertNotIn("scripts/retrieve.py", same["files"])

    def test_the_re_pins_are_all_still_recorded_with_the_new_trees_sha256(self):
        new = {**self.base(), "kafka_sre_rag/prompts.py": b"P = 2\n", "kafka_sre_rag/tools/diagnose.py": b"d = 2\n"}
        rec, _, out = self.record(self.base(), new)
        self.assertEqual(rec["files"]["kafka_sre_rag/prompts.py"], sha256(b"P = 2\n"))
        self.assertEqual(rec["files"]["kafka_sre_rag/pipeline.py"], sha256(b"x = 1\n"))
        self.assertEqual(rec["files"]["kafka_sre_rag/tools/diagnose.py"], sha256(b"d = 2\n"))
        self.assertTrue(set(self.PINS) <= set(rec["files"]))
        self.assertNotIn("recorded: kafka_sre_rag/prompts.py", out)

    def test_the_other_keys_are_unchanged_and_with_no_difference_the_record_is_the_old_form(self):
        rec, raw, _ = self.record(self.base(), self.base())
        self.assertEqual(list(rec), ["result", "old_commit", "new_commit", "files"])
        self.assertEqual(rec["result"], "TOTAL PASS: (a) 1/1 identical; (b) ok; (c) ok")
        self.assertEqual((rec["old_commit"], rec["new_commit"]), (self.OLD, self.NEW))
        old_form = {"result": rec["result"], "old_commit": self.OLD, "new_commit": self.NEW,
                    "files": {rel: sha256(self.base()[rel]) for rel in sorted(self.PINS)}}
        self.assertEqual(raw, json.dumps(old_form, indent=1) + "\n")

    def test_a_file_in_only_one_tree_is_named_and_recorded_only_from_the_new_tree(self):
        old = {**self.base(), "kafka_sre_rag/gone.py": b"g\n"}
        new = {**self.base(), "kafka_sre_rag/tools/added.py": b"a\n"}
        rec, _, out = self.record(old, new)
        self.assertEqual(rec["files"]["kafka_sre_rag/tools/added.py"], sha256(b"a\n"))
        self.assertNotIn("kafka_sre_rag/gone.py", rec["files"])
        self.assertIn("only in the new tree, recorded: kafka_sre_rag/tools/added.py", out)
        self.assertIn("only in the old tree, not recorded: kafka_sre_rag/gone.py", out)

    def test_without_an_old_tree_only_the_re_pins_are_recorded(self):
        import contextlib
        import io
        with tempfile.TemporaryDirectory() as d:
            _, new = self.make(d, self.base(), {**self.base(), "kafka_sre_rag/tools/k8s_server.py": b"k = 2\n"})
            for i, extra in enumerate(({}, {"old": None})):  # no `old` attribute at all (test_b45_serve_check's form), old None
                out = Path(d) / f"rec{i}.json"
                args = type("A", (), dict(new=str(new), record_out=str(out), old_commit=self.OLD, new_commit=self.NEW, **extra))
                with contextlib.redirect_stdout(io.StringIO()):
                    B.write_record(args, "TOTAL PASS: (a) 1/1 identical; (b) ok; (c) ok")
                rec = json.loads(out.read_text(encoding="utf-8"))
                self.assertEqual(list(rec), ["result", "old_commit", "new_commit", "files"])
                self.assertEqual(rec["files"], {rel: sha256(self.base()[rel]) for rel in sorted(self.PINS)})

    def test_check_passes_both_trees_to_the_record(self):
        import contextlib
        import io
        with tempfile.TemporaryDirectory() as d:
            old, new = self.make(d, self.base(), {**self.base(), "kafka_sre_rag/tools/diagnose.py": b"d = 2\n"})
            ans, items, out = Path(d) / "a.jsonl", Path(d) / "i.jsonl", Path(d) / "rec.json"
            ans.write_text(json.dumps(rows(["d-1"])[0]) + "\n")
            items.write_text(json.dumps({"id": "d-1", "question": "q"}) + "\n")
            outs = [side(["d-1"], package="/old"), side(["d-1"], package="/new")]
            orig = B.run_emit
            B.run_emit = lambda tree, answers, items: outs.pop(0)
            try:
                with contextlib.redirect_stdout(io.StringIO()):
                    rc = B.main(["check", "--old", str(old), "--new", str(new), "--answers", str(ans), "--items", str(items),
                                 "--old-commit", self.OLD, "--new-commit", self.NEW, "--record-out", str(out)])
            finally:
                B.run_emit = orig
            rec = json.loads(out.read_text(encoding="utf-8"))
        self.assertEqual(rc, 0)
        self.assertTrue(rec["result"].startswith("TOTAL PASS:"))
        self.assertEqual(set(rec["files"]), set(self.PINS) | {"kafka_sre_rag/tools/diagnose.py"})

    def test_runtime_extra_equals_the_installer_generators(self):
        from installer import manifest
        self.assertEqual(B.RUNTIME_EXTRA, manifest.RUNTIME_EXTRA)
        self.assertEqual(B.RUNTIME_PACKAGE, "kafka_sre_rag")


if __name__ == "__main__":
    unittest.main()
