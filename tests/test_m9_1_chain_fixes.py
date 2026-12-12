"""M9-1 chain fixes (freeze v6d): skip names under Python 3.12 and 3.13, prep's unittest counts, and no seed or item id in a step's output.

The fixture ids and the seeds are read from the stub fixtures and the pins file at run time. They are not written here.
"""
import datetime as dt
import io
import json
import os
import re
import signal
import sys
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
sys.path.insert(0, str(ROOT / "tests"))
import m9_1_lib as L  # noqa: E402
import test_m9_1_chain as T  # noqa: E402

KEEP = "pkg.mod.Case.test_keep"
OTHER = "pkg.mod.Case.test_other"


def _summary(lines, *, skipped=0, failures=0, errors=0, ran=None, rc=0):
    ran = len(lines) if ran is None else ran
    parts = []
    if failures:
        parts.append(f"failures={failures}")
    if errors:
        parts.append(f"errors={errors}")
    if skipped:
        parts.append(f"skipped={skipped}")
    status = "FAILED" if failures or errors else "OK"
    tail = f"{status} ({', '.join(parts)})" if parts else status
    return "\n".join([*lines, "", f"Ran {ran} test{'' if ran == 1 else 's'} in 0.01s", "", tail, ""]), rc


class _Proc:
    def __init__(self, out, rc):
        self.returncode = rc
        self.stdout = out
        self.stderr = ""


class _Lay:
    def __init__(self, allowed):
        self.pins = {"tests_1_2c": {"modules": ["m"], "allowed_skips": list(allowed), "env": {}}}

    def py(self):
        return sys.executable


def _run_set(out, rc, allowed):
    buf = io.StringIO()
    with mock.patch.object(L.subprocess, "run", return_value=_Proc(out, rc)):
        with redirect_stdout(buf):
            bad = L.run_test_set(_Lay(allowed))
    return bad, buf.getvalue()


class SkipNames(unittest.TestCase):
    def test_both_formats_parse_to_module_class_name(self):
        forms = (
            f"test_keep (pkg.mod.Case) ... skipped 'reviewed'",                 # Python 3.12
            f"test_keep (pkg.mod.Case.test_keep) ... skipped 'reviewed'",       # Python 3.13
            "test_keep (pkg.mod.Case)\nThe docstring's first line. ... skipped 'reviewed'",
            "test_keep (pkg.mod.Case.test_keep)\nThe docstring's first line. ... skipped 'reviewed'",
        )
        for line in forms:
            out, _rc = _summary([line], skipped=1)
            names, n = L.skipped_tests(out)
            self.assertEqual(names, [KEEP], line)
            self.assertEqual(n, 1)
            self.assertNotIn(KEEP + ".test_keep", names)

    def test_reviewed_skip_is_accepted_and_another_is_refused(self):
        for line in (f"test_keep (pkg.mod.Case) ... skipped 'reviewed'",
                     f"test_keep (pkg.mod.Case.test_keep) ... skipped 'reviewed'"):
            out, rc = _summary([line], skipped=1)
            bad, text = _run_set(out, rc, [KEEP])
            self.assertEqual(bad, [], text)
            self.assertIn("PREP tests run=1 failures=0 errors=0 skips=1", text)
        for line in (f"test_other (pkg.mod.Case) ... skipped 'not reviewed'",
                     f"test_other (pkg.mod.Case.test_other) ... skipped 'not reviewed'"):
            out, rc = _summary([line], skipped=1)
            bad, _text = _run_set(out, rc, [KEEP])
            self.assertTrue(any("not on the reviewed list" in x for x in bad), bad)
            self.assertTrue(any(OTHER in x for x in bad))
            self.assertFalse(any(OTHER + ".test_other" in x for x in bad))


class PrepCounts(unittest.TestCase):
    def test_line_from_a_captured_summary(self):
        failed, _rc = _summary([
            "test_a (pkg.mod.Case) ... ok",
            "test_b (pkg.mod.Case) ... FAIL",
            "test_c (pkg.mod.Case) ... ERROR",
            "test_d (pkg.mod.Case) ... skipped 'x'",
        ], skipped=1, failures=1, errors=1, rc=1)
        self.assertEqual(L.prep_counts_line(failed), "PREP tests run=4 failures=1 errors=1 skips=1")
        _bad, text = _run_set(failed, 1, [])
        self.assertIn("PREP tests run=4 failures=1 errors=1 skips=1", text)
        ok, _rc = _summary(["test_a (pkg.mod.Case) ... ok"], ran=1)
        self.assertEqual(L.prep_counts_line(ok), "PREP tests run=1 failures=0 errors=0 skips=0")
        expected = "Ran 3 tests in 0.01s\n\nOK (expected failures=1, skipped=2)\n"
        self.assertEqual(L.prep_counts_line(expected), "PREP tests run=3 failures=0 errors=0 skips=2")


def fixture_ids():
    found = set()
    for path in (ROOT / "tests" / "fixtures" / "m9_1").glob("*.jsonl"):
        for line in path.read_text(encoding="utf-8").splitlines():
            if not line.strip():
                continue
            row = json.loads(line)
            for key in ("id", "draft_id"):
                if row.get(key):
                    found.add(str(row[key]))
    return found


def sheet_ids(root):
    key = Path(root) / "runs/m9/m9_1/bundle_key/key.jsonl"
    if not key.is_file():
        return set()
    return {str(r["sheet"]) for r in L.read_jsonl(key) if r.get("sheet")}


def seed_values(pins):
    vals = {str(pins["b5"]["seed"]), str(pins["readers"]["order_seed"])}
    for rec in pins["pass4"].values():
        vals.add(str(rec["seed"]))
    return {v for v in vals if v not in ("", "None")}


def hits(text, needles):
    return sorted(n for n in needles if n and n in text)


def seed_hits(text, seeds):
    """A seed printed as a seed. A count that happens to equal a short seed is not one.
    Digits inside a sha256 are the pins hash, which a step may print."""
    found = []
    for line in text.splitlines():
        if re.search(r"seed[= ]\d", line):
            found.append(line)
            continue
        if "seed" not in line and "PINS pass4" not in line:
            continue
        bare = re.sub(r"\b[0-9a-fA-F]{12,}\b", "", line)
        for s in seeds:
            if s != "0" and re.search(rf"(?<!\d){re.escape(s)}(?!\d)", bare):
                found.append(s)
    return sorted(set(found))


class StepOutput(unittest.TestCase):
    def test_steps_do_not_print_seeds_or_ids(self):
        E = T.fresh(self)
        pins_path = E.p("runs/m9/m9_1_pins.json")
        pins = json.loads(pins_path.read_text(encoding="utf-8"))
        seeds = seed_values(pins)
        ids = fixture_ids()
        pins_path.unlink()
        readers = E.p("runs/m9/m9_1_readers")
        r = E.lib("pins", "--builds", str(E.root / "builds.json"),
                  "--pass4-seed", str(pins["pass4"]["dwq4"]["seed"]),
                  "--reader-seed", str(pins["readers"]["order_seed"]),
                  "--verifier-commit", pins["verifier"]["commit"],
                  "--readers", *[str(readers / n) for n in ("false_block.md", "harm_dropped.md", "b6.md")])
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertIn("seed=drawn", r.stdout)
        self.assertIn(L.sha_file(pins_path), r.stdout)
        chain = E.chain()
        self.assertEqual(chain.returncode, 0, chain.stdout[-4000:] + chain.stderr[-4000:])
        outs = T.TestEndToEnd()._read_and_score(E)
        chunks = [r.stdout, r.stderr, chain.stdout, chain.stderr]
        chunks += [p.stdout + p.stderr for p in outs]
        log_dir = E.p("runs/m9/logs")
        if log_dir.is_dir():
            for path in log_dir.rglob("*"):
                if path.is_file():
                    chunks.append(path.read_text(encoding="utf-8", errors="replace"))
        hb = E.p("runs/v3/HEARTBEAT.md")
        if hb.is_file():
            chunks.append(hb.read_text(encoding="utf-8", errors="replace"))
        text = "\n".join(chunks)
        sheets = sheet_ids(E.root)
        self.assertEqual(hits(text, ids), [], "a fixture item id was printed")
        self.assertEqual(hits(text, sheets), [], "a sheet id was printed")
        self.assertEqual(seed_hits(text, seeds), [], "a seed value was printed")
        stored = json.dumps(L.read_json(E.p("runs/m9/m9_1/scores/scores.json")))
        self.assertTrue(any(i in stored for i in ids), "the score file dropped its id lists")


class OpaqueCounters(unittest.TestCase):
    def test_a_real_item_id_is_redacted_and_a_counter_stays(self):
        self.assertEqual(L.redact_progress("item row-9: the fact"), "item: the fact")
        self.assertNotIn("row-9", L.redact_progress("item row-9: the fact"))
        self.assertEqual(L.redact_progress("item c0001: the fact"), "item c0001: the fact")
        self.assertEqual(L.redact_progress("item c0001: seed=7"), "item c0001: seed=drawn")


class AtomicLog(unittest.TestCase):
    def test_redact_log_replaces_a_sibling_temp(self):
        with tempfile.TemporaryDirectory() as td:
            log = Path(td) / "job.log"
            original = "item row-9: hello\n"
            log.write_text(original, encoding="utf-8")
            real_write = Path.write_text
            real_replace = os.replace

            def crash(self, data, *a, **k):
                if Path(self) == log:
                    real_write(self, "", *a, **k)
                    raise RuntimeError("interrupted")
                raise RuntimeError("temp interrupted")

            with mock.patch.object(Path, "write_text", crash):
                with self.assertRaises(RuntimeError):
                    L.redact_log(log)
            self.assertEqual(log.read_text(encoding="utf-8"), original)

            written = []

            def guard(self, data, *a, **k):
                if Path(self) == log:
                    raise AssertionError("wrote the log in place")
                written.append(Path(self))
                return real_write(self, data, *a, **k)

            replaced = []

            def spy(src, dst):
                replaced.append((Path(src), Path(dst)))
                return real_replace(src, dst)

            with mock.patch.object(Path, "write_text", guard), mock.patch.object(os, "replace", spy):
                L.redact_log(log)
            self.assertEqual(log.read_text(encoding="utf-8"), "item: hello\n")
            self.assertEqual(len(replaced), 1)
            src, dst = replaced[0]
            self.assertEqual(written, [src])
            self.assertEqual(dst, log)
            self.assertEqual(src.parent, log.parent)
            self.assertNotEqual(src, log)
            self.assertFalse(src.exists())
            self.assertTrue(src.name.startswith("."))


# The job's lines are the log run_watched reads. Stdout goes to the guard file, which the watch does not read.
_HOLD = (
    "import sys, time\n"
    "path, *lines = sys.argv[1:]\n"
    "f = open(path, 'a', encoding='utf-8')\n"
    "for line in lines:\n"
    "    f.write(line + '\\n')\n"
    "    f.flush()\n"
    "f.close()\n"
    "time.sleep(30)\n"
)


class BatchBoundary(unittest.TestCase):
    def test_run_watched_stops_at_the_batch_boundary(self):
        forms = (
            ["batch 1/2: n=2", "item:", "item:"],
            ["batch 1/2: ids a,b", "item a:", "item b:"],
        )
        for lines in forms:
            with self.subTest(batch=lines[0]):
                self._one(lines)

    def _one(self, lines):
        seen, reports, kills = [], [], []

        def on_line(line):
            seen.append(line)

        def fake_report(lay, tag, hours_now):
            reports.append(list(seen))

        real_kill = os.kill

        def fake_kill(pid, sig):
            kills.append((list(seen), sig))
            return real_kill(pid, sig)

        with tempfile.TemporaryDirectory() as td:
            log = Path(td) / "job.log"
            cmd = [sys.executable, "-c", _HOLD, str(log), *lines]
            deadline = L.now() - dt.timedelta(seconds=1)
            with mock.patch.object(L, "report_125", fake_report), mock.patch.object(os, "kill", fake_kill):
                _rc, sent = L.run_watched(object(), cmd, log, tag="probe", deadline=deadline,
                                          hours_before=0, on_line=on_line)
        self.assertTrue(sent)
        self.assertEqual(reports, [lines], "report_125 fired before the second item line")
        self.assertEqual(kills, [(lines, signal.SIGTERM)])


if __name__ == "__main__":
    unittest.main()
