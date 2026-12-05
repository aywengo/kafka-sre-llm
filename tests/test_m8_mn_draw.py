"""B249: scripts/m8_mn_draw.py (H-12's draw, Q6b's reordered copy, S7's 150 rows). CPU, stdlib, in-process on synthetic files;
the pins are patched to the fixtures' sha256 for the draws, and checked read-only against the real files (sha256 only: no row of
an item or rows file is printed or kept). The real draws are never run here.
Run:  .venv/bin/python -m unittest tests.test_m8_mn_draw -v
"""
import contextlib
import hashlib
import io
import json
import random
import re
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
import m8_mn_draw as M  # noqa: E402

SECRET = "ROWTEXT-MUST-NOT-LEAK"
DRAW_LINE = re.compile(r"^DRAW (h12|q6b-copy|s7-rows) n=\d+ sha256=[0-9a-f]{12} written=\S+$")


def sha(p):
    return hashlib.sha256(Path(p).read_bytes()).hexdigest()


class Pins:
    """Patch the module's pins for the duration of a test."""
    def __init__(self, **kw):
        self.kw, self.old = kw, {}

    def __enter__(self):
        for k, v in self.kw.items():
            self.old[k] = getattr(M, k)
            setattr(M, k, v)

    def __exit__(self, *exc):
        for k, v in self.old.items():
            setattr(M, k, v)


def run(argv):
    out, err = io.StringIO(), io.StringIO()
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        rc = M.main(argv)
    return rc, out.getvalue(), err.getvalue()


class Base(unittest.TestCase):
    def setUp(self):
        self._td = tempfile.TemporaryDirectory(prefix="m8_mn_draw_")
        self.tmp = Path(self._td.name)

    def tearDown(self):
        self._td.cleanup()

    def items(self, n=100, dup=False, name="items.jsonl"):
        ids = [f"mo-{k:03d}" for k in range(n)]
        if dup:
            ids[1] = ids[0]
        f = self.tmp / name
        f.write_text("".join(json.dumps({"id": i, "kind": "name_setting", "question": f"{SECRET} q{k}", "answer": f"{SECRET} a"})
                             + "\n" for k, i in enumerate(ids)))
        return f, ids

    def rows(self, ids, name, extra_ids=None):
        f = self.tmp / name
        f.write_text("".join(json.dumps({"messages": [{"role": "system", "content": "s"},
                                                      {"role": "user", "content": f"{SECRET} {i} " + "x" * (k % 7)}]}) + "\n"
                             for k, i in enumerate(ids)))
        M.ids_path(f).write_text("".join(json.dumps({"id": i}) + "\n" for i in (extra_ids if extra_ids is not None else ids)))
        return f

    def assert_clean(self, *texts):
        for t in texts:
            self.assertNotIn(SECRET, t)

    def assert_one_draw_line(self, out):
        lines = [l for l in out.splitlines() if l.strip()]
        self.assertEqual(len(lines), 1, out)
        self.assertRegex(lines[0], DRAW_LINE)


# ---------------------------------------------------------------- h12
class H12(Base):
    def test_draw_is_deterministic_sorted_and_by_the_rule(self):
        items, ids = self.items()
        out = self.tmp / "h12_ids.json"
        with Pins(ITEMS_SHA=sha(items)):
            rc1, o1, e1 = run(["h12", "--items", str(items), "--out", str(out)])
            self.assertFalse(out.exists())                    # no --write: nothing written
            rc2, o2, e2 = run(["h12", "--items", str(items), "--out", str(out), "--write"])
        self.assertEqual((rc1, rc2), (0, 0), e1 + e2)
        self.assertIn("written=no", o1)
        self.assertEqual(o1.split("sha256=")[1][:12], o2.split("sha256=")[1][:12])
        rec = json.loads(out.read_text())
        want = sorted(random.Random(0).sample(sorted(ids), 50))
        self.assertEqual(rec["ids"], want)
        self.assertEqual(len(set(rec["ids"])), 50)
        self.assertTrue(set(rec["ids"]) <= set(ids))
        self.assertEqual(rec["ids_sha256"], hashlib.sha256(json.dumps(want).encode()).hexdigest())
        for k in ("seed", "source", "source_sha256", "n_source", "ids", "ids_sha256", "drawn"):
            self.assertIn(k, rec)
        self.assertEqual((rec["seed"], rec["n_source"], rec["source_sha256"]), (0, 100, sha(items)))
        self.assertEqual(o2.split("sha256=")[1][:12], rec["ids_sha256"][:12])
        self.assert_one_draw_line(o1)
        self.assert_one_draw_line(o2)
        self.assert_clean(o1, o2, e1, e2, out.read_text())
        # another seed draws another set; the same seed again the same set
        with Pins(ITEMS_SHA=sha(items)):
            self.assertEqual(M.draw_h12(items, 0, 50)["ids"], want)
            self.assertNotEqual(M.draw_h12(items, 7, 50)["ids"], want)

    def test_refusals(self):
        items, _ = self.items()
        out = self.tmp / "h12_ids.json"
        rc, o, e = run(["h12", "--items", str(items), "--out", str(out), "--write"])        # the real pin: a fixture is refused
        self.assertEqual(rc, 6)
        self.assertIn("is not freeze 1.4's", e)
        short, _ = self.items(99, name="short.jsonl")
        with Pins(ITEMS_SHA=sha(short)):
            rc, o, e = run(["h12", "--items", str(short), "--out", str(out), "--write"])
        self.assertEqual(rc, 6)
        self.assertIn("100 expected", e)
        dup, _ = self.items(100, dup=True, name="dup.jsonl")
        with Pins(ITEMS_SHA=sha(dup)):
            rc, o, e = run(["h12", "--items", str(dup), "--out", str(out), "--write"])
        self.assertEqual(rc, 6)
        self.assertIn("duplicate", e)
        out.write_text("{}\n")
        with Pins(ITEMS_SHA=sha(items)):
            rc, o, e = run(["h12", "--items", str(items), "--out", str(out), "--write"])
        self.assertEqual(rc, 6)
        self.assertIn("never overwritten", e)
        self.assertEqual(out.read_text(), "{}\n")
        rc, o, e = run(["h12", "--items", str(items)])                                         # arguments: 6, not argparse's 2
        self.assertEqual(rc, 6)
        self.assert_clean(o, e)


# ---------------------------------------------------------------- q6b-copy
class Q6b(Base):
    def test_copy_is_a_seeded_byte_copy_with_its_ids(self):
        ids = [f"mo-{k:03d}" for k in range(100)]
        src = self.rows(ids, "mech_rows.jsonl")
        out = self.tmp / "mech_rows_q6b.jsonl"
        rc, o, e = run(["q6b-copy", "--rows", str(src), "--out", str(out), "--write"])
        self.assertEqual(rc, 0, e)
        order = random.Random(1).sample(range(100), 100)
        src_lines = src.read_bytes().split(b"\n")[:-1]
        out_lines = out.read_bytes().split(b"\n")[:-1]
        self.assertEqual(out_lines, [src_lines[j] for j in order])
        out_ids = [json.loads(l)["id"] for l in M.ids_path(out).read_text().splitlines()]
        self.assertEqual(out_ids, [ids[j] for j in order])
        self.assertNotEqual(out_ids, ids)
        self.assertEqual(sorted(out_lines), sorted(src_lines))
        rec = json.loads(M.record_path(out).read_text())
        for k in ("seed", "source_sha256", "source_ids_sha256", "out_sha256", "out_ids_sha256"):
            self.assertIn(k, rec)
        self.assertEqual((rec["seed"], rec["n"]), (1, 100))
        self.assertEqual(rec["out_sha256"], sha(out))
        self.assertEqual(rec["out_ids_sha256"], sha(M.ids_path(out)))
        self.assertEqual(rec["source_sha256"], sha(src))
        self.assertEqual(rec["source_ids_sha256"], sha(M.ids_path(src)))
        self.assert_one_draw_line(o)
        self.assert_clean(o, e, M.record_path(out).read_text(), M.ids_path(out).read_text())
        # deterministic: a second copy elsewhere is byte-identical
        out2 = self.tmp / "again" / "mech_rows_q6b.jsonl"
        self.assertEqual(run(["q6b-copy", "--rows", str(src), "--out", str(out2), "--write"])[0], 0)
        self.assertEqual(out2.read_bytes(), out.read_bytes())
        self.assertEqual(M.ids_path(out2).read_bytes(), M.ids_path(out).read_bytes())
        # no --write: nothing written
        out3 = self.tmp / "dry" / "x.jsonl"
        rc, o, e = run(["q6b-copy", "--rows", str(src), "--out", str(out3)])
        self.assertEqual(rc, 0)
        self.assertFalse(out3.parent.exists())
        self.assertIn("written=no", o)

    def test_refusals(self):
        ids = [f"mo-{k:03d}" for k in range(100)]
        out = self.tmp / "o.jsonl"
        short = self.rows(ids[:99], "short.jsonl")
        self.assertEqual(run(["q6b-copy", "--rows", str(short), "--out", str(out), "--write"])[0], 6)
        mism = self.rows(ids, "mism.jsonl", extra_ids=ids[:98])
        rc, o, e = run(["q6b-copy", "--rows", str(mism), "--out", str(out), "--write"])
        self.assertEqual(rc, 6)
        self.assertIn("100 rows, 98 ids", e)
        dup = self.rows(ids, "dup.jsonl", extra_ids=[ids[0]] + ids[1:99] + [ids[0]])
        self.assertEqual(run(["q6b-copy", "--rows", str(dup), "--out", str(out), "--write"])[0], 6)
        good = self.rows(ids, "good.jsonl")
        M.ids_path(out).write_text("")           # one of the three outputs exists
        rc, o, e = run(["q6b-copy", "--rows", str(good), "--out", str(out), "--write"])
        self.assertEqual(rc, 6)
        self.assertFalse(out.exists())
        self.assertEqual(run(["q6b-copy", "--rows", str(self.tmp / "none.jsonl"), "--out", str(self.tmp / "p.jsonl")])[0], 6)
        self.assert_clean(o, e)


# ---------------------------------------------------------------- s7-rows
class S7(Base):
    def fixture(self):
        ids = [f"m8j-{k:03d}" for k in range(1, 251)]
        src = self.rows(ids, "judged_rows.jsonl")
        base_ids = sorted(random.Random(5).sample(ids, 100))
        base = self.tmp / "baseline_ids.txt"
        base.write_text("".join(i + "\n" for i in base_ids))
        return ids, src, base_ids, base

    def pins(self, src, base):
        return Pins(BASELINE_SHA=sha(base), JUDGED_ROWS_SHA=sha(src), JUDGED_IDS_SHA=sha(M.ids_path(src)))

    def test_s7_is_the_150_outside_the_baseline_in_file_order(self):
        ids, src, base_ids, base = self.fixture()
        out = self.tmp / "s7_rows.jsonl"
        with self.pins(src, base):
            rc, o, e = run(["s7-rows", "--rows", str(src), "--baseline-ids", str(base), "--out", str(out), "--write"])
        self.assertEqual(rc, 0, e)
        s7 = [json.loads(l)["id"] for l in M.ids_path(out).read_text().splitlines()]
        self.assertEqual(len(s7), 150)
        self.assertEqual(set(s7) & set(base_ids), set())
        self.assertEqual(set(s7) | set(base_ids), set(ids))
        self.assertEqual(s7, [i for i in ids if i not in set(base_ids)])          # file order kept
        src_lines = src.read_bytes().split(b"\n")[:-1]
        self.assertEqual(out.read_bytes().split(b"\n")[:-1], [src_lines[ids.index(i)] for i in s7])
        rec = json.loads(M.record_path(out).read_text())
        for k in ("n", "source_sha256", "source_ids_sha256", "baseline_ids_sha256", "out_sha256", "ids_sha256"):
            self.assertIn(k, rec)
        self.assertEqual(rec["n"], 150)
        self.assertEqual(rec["out_sha256"], sha(out))
        self.assertEqual(rec["ids_sha256"], sha(M.ids_path(out)))
        self.assert_one_draw_line(o)
        self.assert_clean(o, e, M.record_path(out).read_text(), M.ids_path(out).read_text())

    def test_refusals(self):
        ids, src, base_ids, base = self.fixture()
        out = self.tmp / "s7.jsonl"
        a = ["s7-rows", "--rows", str(src), "--baseline-ids", str(base), "--out", str(out), "--write"]
        rc, o, e = run(a)                                                   # the real pins: fixtures refused
        self.assertEqual(rc, 6)
        self.assertIn("line J's pin", e)
        with Pins(BASELINE_SHA=sha(base)):
            rc, o, e = run(a)
        self.assertEqual(rc, 6)
        self.assertIn("is not line J's", e)
        stray = self.tmp / "stray_baseline.txt"
        stray.write_text("".join(i + "\n" for i in base_ids[:99] + ["m8j-999"]))
        with Pins(BASELINE_SHA=sha(stray), JUDGED_ROWS_SHA=sha(src), JUDGED_IDS_SHA=sha(M.ids_path(src))):
            rc, o, e = run(["s7-rows", "--rows", str(src), "--baseline-ids", str(stray), "--out", str(out), "--write"])
        self.assertEqual(rc, 6)
        self.assertIn("not among the judged rows", e)
        out.write_text("")
        with self.pins(src, base):
            rc, o, e = run(a)
        self.assertEqual(rc, 6)
        self.assertIn("never overwritten", e)
        self.assertFalse(M.ids_path(out).exists())
        self.assert_clean(o, e)


# ---------------------------------------------------------------- the pins against the real files (sha256 only)
class RealPins(unittest.TestCase):
    def test_pins_equal_the_real_files(self):
        checks = {ROOT / "work/m8/mech/items_m8_mech100_owner.jsonl": M.ITEMS_SHA,
                  ROOT / "eval/m8/judged/baseline_ids.txt": M.BASELINE_SHA,
                  ROOT / "work/m8/line_j/rows/judged_rows.jsonl": M.JUDGED_ROWS_SHA,
                  ROOT / "work/m8/line_j/rows/judged_rows.ids.jsonl": M.JUDGED_IDS_SHA}
        present = {f: v for f, v in checks.items() if f.exists()}
        if not present:
            self.skipTest("the real input files are not present")
        for f, v in present.items():
            self.assertEqual(sha(f), v, f.name)
        rows_json = ROOT / "work/m8/line_j/rows/rows.json"
        if rows_json.exists():
            r = json.loads(rows_json.read_text())
            self.assertEqual((r["rows"]["sha256"], r["rows"]["ids_sha256"], r["baseline_ids"]["sha256"]),
                             (M.JUDGED_ROWS_SHA, M.JUDGED_IDS_SHA, M.BASELINE_SHA))
        self.assertEqual(M.ITEMS_SHA[:8], "2e187ab6")
        self.assertEqual(M.BASELINE_SHA[:8], "85fc4096")


if __name__ == "__main__":
    unittest.main()
