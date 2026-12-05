"""scripts/m8_sealed_check.py (H-16) on SYNTHETIC encrypted files only: made here in a temporary folder with eval2's own
encrypt function and a throwaway key. The real .enc files are never named, opened or decrypted by this test."""
import contextlib
import io
import json
import os
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
import eval2  # noqa: E402
import m8_sealed_check as sc  # noqa: E402

ITEMS = [{"id": "SECRET-ID-1", "question": "How do I rotate the zzsecretword certificate authority of a strimzi cluster safely "
                                           "without restarting every broker twice", "family": "fam-secret", "kind": "kind-secret"},
         {"id": "SECRET-ID-2", "question": "Why does the qqotherword consumer group keep rebalancing after a rolling update of "
                                           "the connect workers in the staging namespace", "family": "fam-two", "kind": "kind-two"}]
RUBRICS = [{"id": "SECRET-ID-1", "must": [{"id": "m1", "chunks": ["cov-1"], "chunk_sets": [["cov-1"], ["cov-2", "cov-3"]]}]}]


class Synthetic(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.TemporaryDirectory()
        d = cls.d = Path(cls.tmp.name)
        cls.key = d / "key"
        eval2.keygen(cls.key)
        os.chmod(cls.key, 0o600)
        cls.items = d / "items.jsonl.enc"
        cls.items.write_bytes(eval2.encrypt_bytes("".join(json.dumps(r) + "\n" for r in ITEMS).encode(), cls.key))
        cls.rubrics = d / "rubrics.jsonl.enc"
        cls.rubrics.write_bytes(eval2.encrypt_bytes("".join(json.dumps(r) + "\n" for r in RUBRICS).encode(), cls.key))
        cls.chunks = d / "chunks.jsonl"
        cls.chunks.write_text(json.dumps({"path": "p/q.md", "title": "", "text": "some text about brokers"}) + "\n")
        rows = [{"id": "a", "question": ITEMS[0]["question"], "seed_chunk_id": "none"},                      # exact
                {"id": "b", "question": "prefix words here " + " ".join(ITEMS[1]["question"].split()[2:12]) + " tail words"},  # span8
                {"id": "c", "question": "something completely different about log compaction", "seed_chunk_id": "cov-3"},   # seed
                {"id": "d", "question": "another unrelated matter regarding tls", "seed_chunk_id": "elsewhere"}]
        cls.cands = d / "cands.jsonl"
        cls.cands.write_text("".join(json.dumps(r) + "\n" for r in rows))

    @classmethod
    def tearDownClass(cls):
        cls.tmp.cleanup()

    def run_main(self, *extra):
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            rc = sc.main([str(self.cands), "--chunks", str(self.chunks), "--key-file", str(self.key), *extra])
        return rc, buf.getvalue()

    def test_totals_only_and_correct(self):
        rc, out = self.run_main("--sealed", str(self.items), "--sealed-rubrics", str(self.rubrics))
        self.assertEqual(rc, 0)
        self.assertIn("candidates: 4; candidates with any hit: 3", out)
        self.assertIn("exact 1", out)
        self.assertIn("span8 2", out)   # a is an exact copy, so it shares spans too
        self.assertIn("seed_covering 1", out)
        self.assertIn("sealed file 1 (items.jsonl.enc)", out)
        for secret in ("SECRET-ID", "zzsecretword", "qqotherword", "fam-secret", "kind-secret", "cov-1", "cov-3"):
            self.assertNotIn(secret, out)
        for cid in ("a", "b", "c", "d"):      # no candidate id either: the lines are counts
            self.assertNotRegex(out, r"\b%s ~" % cid)

    def test_per_file_counts(self):
        other = self.d / "other.jsonl.enc"
        other.write_bytes(eval2.encrypt_bytes((json.dumps({"id": "z", "question": "nothing alike here at all in this file"}) + "\n").encode(),
                                              self.key))
        rc, out = self.run_main("--sealed", str(self.items), str(other))
        lines = {l.strip()[:30]: l for l in out.splitlines() if l.startswith("  sealed file")}
        self.assertEqual(len(lines), 2)
        self.assertRegex([v for k, v in lines.items() if "items.jsonl.enc" in k][0], r"items\s+2\s+candidates hit\s+2")
        self.assertRegex([v for k, v in lines.items() if "other.jsonl.enc" in k][0], r"items\s+1\s+candidates hit\s+0")

    def test_writes_no_file(self):
        before = sorted(p.name for p in self.d.iterdir())
        cwd_before = sorted(p.name for p in ROOT.iterdir())
        self.run_main("--sealed", str(self.items))
        self.assertEqual(sorted(p.name for p in self.d.iterdir()), before)
        self.assertEqual(sorted(p.name for p in ROOT.iterdir()), cwd_before)

    def test_wrong_key_and_bad_file_report_without_content(self):
        bad_key = self.d / "key2"
        eval2.keygen(bad_key)
        os.chmod(bad_key, 0o600)
        junk = self.d / "junk.enc"
        junk.write_bytes(b"not an encrypted file")
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            rc = sc.main([str(self.cands), "--chunks", str(self.chunks), "--key-file", str(bad_key),
                          "--sealed", str(self.items), str(junk)])
        out = buf.getvalue()
        self.assertEqual(rc, 1)
        self.assertEqual(out.count("FAILED"), 2)
        self.assertNotIn("zzsecretword", out)
        self.assertIn("candidates with any hit: 0", out)

    def test_candidates_under_a_sealed_folder_are_refused(self):
        with self.assertRaises(SystemExit):
            sc.main(["eval/hidden/x.jsonl", "--sealed", str(self.items)])
        with self.assertRaises(SystemExit):
            sc.main(["x.jsonl.enc", "--sealed", str(self.items)])

    def test_needs_a_sealed_file(self):
        with self.assertRaises(SystemExit):
            sc.main([str(self.cands)])


if __name__ == "__main__":
    unittest.main()
