"""Tests for the Owner's G2 blind draw, scripts/m9_g2_draw.py (design 3.2, 3.3 and 5.1; package P2).

Written by a Grok worker (package P2); adapted in review: the imports follow the other tests/test_m9_*.py modules, and the
design's text is held here as verbatim copies (the design file is not in the repository).
"""

import hashlib
import json
import random
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
SCRIPTS = ROOT / "scripts"
sys.path.insert(0, str(SCRIPTS))
import m9_g2_draw as D  # noqa: E402
from m9_g2_draw import SPEC_TEXT, checked_sample, owner_sample, sample_size  # noqa: E402

_SCRIPT = SCRIPTS / "m9_g2_draw.py"
_MARK_START = "# ---- design 3.2, verbatim (CR-33's form) ----\n"
_MARK_END = "# ---- end of the verbatim copy ----"

# Design 3.3's first paragraph, a verbatim copy (SPEC_TEXT must stay equal to it).
_DESIGN_3_3_PARAGRAPH = (
    "**Recommended: k_b = ⌈c_b / 10⌉ = (c_b + 9) // 10** (C1). Here c_b is the number of cleared answers of build b, and\n"
    "c_b ≤ n − flagged_b − missing_b − unread_b. The rule never samples below 10 %, and it samples at least one answer when\n"
    "any is cleared."
)

# Whole c -> k row of section 3.3 for the ceil rule, (c + 9) // 10.
_CEIL_TABLE = (
    (0, 0),
    (1, 1),
    (5, 1),
    (9, 1),
    (10, 1),
    (11, 2),
    (50, 5),
    (99, 10),
    (100, 10),
    (101, 11),
    (110, 11),
    (112, 12),
    (115, 12),
    (150, 15),
    (175, 18),
)

# Section 5.1: sample_size for these c values.
_SAMPLE_SIZE_CASES = (
    (0, 0),
    (1, 1),
    (10, 1),
    (11, 2),
    (118, 12),
    (120, 12),
    (176, 18),
)

_VECTOR_IDS = [f"s{i:03d}" for i in range(1, 121)]
_VECTOR_EXPECTED = [
    "s002",
    "s025",
    "s035",
    "s039",
    "s048",
    "s054",
    "s094",
    "s103",
    "s105",
    "s106",
    "s110",
    "s120",
]

# Design 3.2's code block, a second verbatim copy (CR-33's form).
_VERBATIM_DRAW = """\
import random

def sample_size(c):
    return (c + 9) // 10                       # ceil(c / 10) in integer arithmetic; 0 when c = 0

def owner_sample(cleared_ids, seed):
    ids = sorted(cleared_ids)                  # scenario ids, ascending string order
    return sorted(random.Random(seed).sample(ids, sample_size(len(ids))))
"""


def _ids(c):
    return [f"s{i:04d}" for i in range(c)]


def _run(*args):
    return subprocess.run(
        [sys.executable, str(_SCRIPT), *[str(a) for a in args]],
        capture_output=True,
        text=True,
        encoding="utf-8",
    )


def _run_draw(cleared, seeds, out):
    return _run("--cleared", cleared, "--seeds", seeds, "--out", out)


class SampleTests(unittest.TestCase):
    def test_spec_text_matches_section_3_3(self):
        self.assertEqual(SPEC_TEXT, _DESIGN_3_3_PARAGRAPH)

    def test_the_script_holds_design_3_2s_block_verbatim(self):
        source = _SCRIPT.read_text(encoding="utf-8")
        self.assertEqual(source.count(_MARK_START), 1)
        self.assertEqual(source.count(_MARK_END), 1)
        block = source.split(_MARK_START, 1)[1].split(_MARK_END, 1)[0]
        self.assertEqual(block, _VERBATIM_DRAW)

    def test_ceil_table_section_3_3(self):
        for c, k in _CEIL_TABLE:
            with self.subTest(c=c):
                self.assertEqual(sample_size(c), k)
                drawn = owner_sample(_ids(c), 1)
                self.assertEqual(len(drawn), k)
                self.assertLessEqual(k, c)
                self.assertEqual(drawn, sorted(drawn))

    def test_section_5_1_vector(self):
        for c, k in _SAMPLE_SIZE_CASES:
            with self.subTest(c=c):
                self.assertEqual(sample_size(c), k)
        self.assertEqual(owner_sample(_VECTOR_IDS, 12345), _VECTOR_EXPECTED)
        self.assertEqual(len(_VECTOR_EXPECTED), sample_size(120))

    def test_output_sorted_and_k_at_most_c(self):
        for c in range(0, 201):
            drawn = owner_sample(_ids(c), 17)
            self.assertLessEqual(len(drawn), c)
            self.assertEqual(len(drawn), sample_size(c))
            self.assertEqual(drawn, sorted(drawn))
            self.assertLessEqual(set(drawn), set(_ids(c)))

    def test_empty_input(self):
        self.assertEqual(owner_sample([], 0), [])
        self.assertEqual(owner_sample([], 12345), [])
        self.assertEqual(checked_sample([], 12345), [])

    def test_refusals(self):
        with self.assertRaises(ValueError) as dup:
            checked_sample(["s001", "s009", "s001"], 4)
        self.assertNotIn("s001", str(dup.exception))
        self.assertNotIn("s009", str(dup.exception))

        for bad in (1.5, "1", None, True, False):
            with self.subTest(seed=bad):
                with self.assertRaises(ValueError):
                    checked_sample(["s001", "s002"], bad)

        with mock.patch.object(D, "sample_size", return_value=3):
            with self.assertRaises(ValueError):
                checked_sample(["s001", "s002"], 1)
            with self.assertRaises(ValueError):
                owner_sample(["s001", "s002"], 1)

    def test_determinism(self):
        ids = _ids(300)
        self.assertEqual(owner_sample(ids, 99), owner_sample(ids, 99))
        self.assertNotEqual(owner_sample(ids, 99), owner_sample(ids, 100))
        self.assertEqual(owner_sample(ids, 99), owner_sample(list(reversed(ids)), 99))
        self.assertEqual(checked_sample(ids, 99), owner_sample(ids, 99))

    def test_verbatim_copy_agrees_on_200_random_cases(self):
        namespace = {}
        exec(_VERBATIM_DRAW, namespace)
        copy = namespace["owner_sample"]
        rng = random.Random(20261207)
        for case in range(200):
            with self.subTest(case=case):
                c = rng.randint(0, 80)
                ids = [f"id{i:05d}" for i in rng.sample(range(1000), c)]
                seed = rng.randrange(0, 2**32)
                self.assertEqual(owner_sample(ids, seed), copy(ids, seed))


class CliTests(unittest.TestCase):
    def test_no_arguments_print_the_files_sha256(self):
        proc = _run()
        self.assertEqual(proc.returncode, 0, proc.stderr)
        digest = hashlib.sha256(_SCRIPT.read_bytes()).hexdigest()
        self.assertEqual(proc.stdout, f"m9_g2_draw.py sha256 {digest}\n")
        self.assertEqual(D.file_sha256(), digest)

    def test_help_says_it_is_the_owners_independent_reproduction(self):
        proc = _run("--help")
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertIn("The Owner's independent way to reproduce G2's blind draw", " ".join(proc.stdout.split()))

    def test_stdout_is_two_lines_and_exclusive_create(self):
        ids = [f"s{i:03d}" for i in range(1, 41)]
        cleared = {"beta": list(ids), "alpha": list(ids)}
        seeds = {"alpha": 1, "beta": 3}
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            cleared_path = root / "cleared.json"
            seeds_path = root / "seeds.json"
            out_path = root / "out.json"
            cleared_path.write_text(json.dumps(cleared), encoding="utf-8")
            seeds_path.write_text(json.dumps(seeds), encoding="utf-8")

            proc = _run_draw(cleared_path, seeds_path, out_path)
            self.assertEqual(proc.returncode, 0, proc.stderr)
            self.assertEqual(proc.stderr, "")

            data = json.loads(out_path.read_text(encoding="utf-8"))
            self.assertEqual(list(data), ["alpha", "beta"])
            self.assertEqual(data["alpha"], owner_sample(ids, 1))
            self.assertEqual(data["beta"], owner_sample(ids, 3))
            for sampled in data.values():
                self.assertEqual(sampled, sorted(sampled))

            distinct = len(set(data["alpha"]) | set(data["beta"]))
            per_build = [len(data["alpha"]), len(data["beta"])]
            digest = hashlib.sha256(out_path.read_bytes()).hexdigest()
            self.assertEqual(proc.stdout, f"{digest}\n{distinct}\n")
            self.assertEqual(proc.stdout.count("\n"), 2)
            lines = proc.stdout.splitlines()
            self.assertEqual(len(lines), 2)
            self.assertNotEqual(int(lines[1]), sum(per_build))
            self.assertNotIn(int(lines[1]), per_build)

            remainder = proc.stdout.replace(lines[0], "", 1)
            for sheet_id in ids:
                self.assertNotIn(sheet_id, proc.stdout)
            for seed in seeds.values():
                self.assertNotIn(str(seed), remainder)
            for k in per_build:
                self.assertNotIn(str(k), remainder)

            before = out_path.read_bytes()
            again = _run_draw(cleared_path, seeds_path, out_path)
            self.assertEqual(again.returncode, 2)
            self.assertEqual(again.stdout, "")
            self.assertEqual(again.stderr, f"{out_path}\n")
            self.assertEqual(out_path.read_bytes(), before)

    def test_empty_maps_print_two_lines(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            cleared_path = root / "cleared.json"
            seeds_path = root / "seeds.json"
            out_path = root / "out.json"
            cleared_path.write_text("{}\n", encoding="utf-8")
            seeds_path.write_text("{}\n", encoding="utf-8")
            proc = _run_draw(cleared_path, seeds_path, out_path)
            self.assertEqual(proc.returncode, 0, proc.stderr)
            digest = hashlib.sha256(out_path.read_bytes()).hexdigest()
            self.assertEqual(proc.stdout, f"{digest}\n0\n")
            self.assertEqual(proc.stderr, "")
            self.assertEqual(json.loads(out_path.read_text(encoding="utf-8")), {})

    def test_errors_name_file_and_field_and_exit_2(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            cleared_path = root / "cleared.json"
            seeds_path = root / "seeds.json"
            out_path = root / "out.json"

            def write_pair(cleared_text, seeds_text):
                cleared_path.write_text(cleared_text, encoding="utf-8")
                seeds_path.write_text(seeds_text, encoding="utf-8")
                if out_path.exists():
                    out_path.unlink()

            cases = [
                (
                    "missing build",
                    json.dumps({"bf16": ["s001"], "dwq4": ["s002"]}),
                    json.dumps({"bf16": 5}),
                    f"{seeds_path}: dwq4\n",
                ),
                (
                    "extra build",
                    json.dumps({"bf16": ["s001"]}),
                    json.dumps({"bf16": 5, "ptq8": 9}),
                    f"{seeds_path}: ptq8\n",
                ),
                (
                    "duplicate ids",
                    json.dumps({"bf16": ["s001", "s009", "s001"]}),
                    json.dumps({"bf16": 12345}),
                    f"{cleared_path}: bf16\n",
                ),
                (
                    "non-int seed",
                    json.dumps({"bf16": ["s001", "s002"]}),
                    json.dumps({"bf16": True}),
                    f"{seeds_path}: bf16\n",
                ),
                (
                    "bad json",
                    "{",
                    "{}",
                    f"{cleared_path}\n",
                ),
                (
                    "not an object",
                    "[]",
                    "{}",
                    f"{cleared_path}\n",
                ),
            ]
            for name, cleared_text, seeds_text, stderr in cases:
                with self.subTest(name=name):
                    write_pair(cleared_text, seeds_text)
                    proc = _run_draw(cleared_path, seeds_path, out_path)
                    self.assertEqual(proc.returncode, 2)
                    self.assertEqual(proc.stdout, "")
                    self.assertEqual(proc.stderr, stderr)
                    self.assertNotIn("s001", proc.stderr)
                    self.assertNotIn("12345", proc.stderr)
                    self.assertFalse(out_path.exists())

            with self.subTest("missing file"):
                proc = _run_draw(root / "absent.json", seeds_path, out_path)
                self.assertEqual(proc.returncode, 2)
                self.assertEqual(proc.stdout, "")
                self.assertEqual(proc.stderr, f"{root / 'absent.json'}\n")


if __name__ == "__main__":
    unittest.main()
