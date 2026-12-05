import json
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
import m8_setcheck_inputs as s  # noqa: E402

CH = {c: {"id": c, "source": "src", "title": "T " + c, "path": "a/b.md", "text": "text of " + c} for c in "wxyz"}
RUB = [{"id": "x-1", "must": [
    {"id": "m1", "text": "fact one", "chunk_sets": [["w"], ["x", "y"]], "set_evidence": [["SECRET1"], ["SECRET2"]],
     "source": "raw/secret.adoc:1-2", "chunks": ["w", "x", "y"]},
    {"id": "m2", "text": "fact two", "chunk_sets": [["z"], ["z"]], "set_evidence": [["SECRET3"]]},
    {"id": "m3", "text": "not indexed", "not_indexed": True, "chunk_sets": []}]}]


class SetCheck(unittest.TestCase):
    def test_lines_and_blindness(self):
        lines, pts, ws, ni = s.set_lines(RUB, CH)
        self.assertEqual((pts, ws, ni, len(lines)), (3, 2, 1, 3))  # duplicate set of m2 is listed once
        self.assertEqual(set(lines[0]), {"id", "point", "point_text", "set", "chunks"})
        self.assertEqual(lines[0]["chunks"][0]["as_received"], "src — T w\ntext of w")
        blob = json.dumps(lines)
        for bad in ("SECRET", "raw/secret", "set_evidence"):
            self.assertNotIn(bad, blob)

    def test_batches_control_and_write(self):
        lines = [{"i": i} for i in range(230)]
        self.assertEqual([len(b) for b in s.batches(lines, 100)], [115, 115])
        c1, c2 = s.control_sample(lines, 40, 127), s.control_sample(lines, 40, 127)
        self.assertEqual(c1, c2)
        self.assertEqual(len(c1), 40)
        d = Path(tempfile.mkdtemp())
        (d / "chunks.jsonl").write_text("".join(json.dumps(c) + "\n" for c in CH.values()))
        (d / "r.jsonl").write_text(json.dumps(RUB[0]) + "\n")
        out = d / "out"
        self.assertEqual(s.main(["--parts", "p=%s" % (d / "r.jsonl"), "--chunks", str(d / "chunks.jsonl"),
                                 "--write", str(out), "--control", "2"]), 0)
        self.assertEqual(sorted(p.name for p in out.iterdir()), ["control_sample.jsonl", "in_B01.jsonl"])
        self.assertEqual(s.main(["--parts", "p=%s" % (d / "r.jsonl"), "--chunks", str(d / "chunks.jsonl"),
                                 "--write", str(out)]), 2)


if __name__ == "__main__":
    unittest.main()
