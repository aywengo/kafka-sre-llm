"""M9-2a: G5's draw (scripts/g5_draw.py) on synthetic frames only; the expected samples are recomputed in this file.
Drafted by a Grok worker with the script; reviewed and extended (class WithRuntimeFrames). Fix round 1 of PR #32: the
re-audit runs on a rebuilt frame set (a repaired or dropped frame), provenance only through --first-frames."""

import contextlib
import hashlib
import io
import json
import random
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))
sys.path.insert(0, str(ROOT / "tests" / "fixtures" / "kb_frames"))
import g5_draw  # noqa: E402

FIRST_KEYS = [
    "mode",
    "seed",
    "frames",
    "frames_sha256",
    "population",
    "sample",
    "sample_sha256",
]
REAUDIT_KEYS = [
    "mode",
    "seed",
    "frames",
    "frames_sha256",
    "first_sample",
    "excluded",
    "first_sha256",
    "population",
    "sample",
    "sample_sha256",
]
REAUDIT_FF_KEYS = REAUDIT_KEYS[:7] + ["first_frames", "first_frames_sha256"] + REAUDIT_KEYS[7:]
MARKERS = ("Synthetic claim", "synthetic:fact", "größe")


def canonical(frame) -> str:
    """Spec canonical form, independent of g5_draw."""
    return json.dumps(frame, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def sha(frame) -> str:
    return hashlib.sha256(canonical(frame).encode("utf-8")).hexdigest()


def make_frames(count=500):
    frames = []
    for i in range(count):
        frames.append(
            {
                "id": "synthetic:fact/f%04d" % i,
                "claim": "Synthetic claim %d" % i,
                "n": i,
                "tags": ["a", "b"],
                "note": "größe ü",
            }
        )
    return frames


def reorder_keys(value):
    if isinstance(value, dict):
        return {key: reorder_keys(value[key]) for key in reversed(tuple(value))}
    if isinstance(value, list):
        return [reorder_keys(item) for item in value]
    return value


def independent_first(frames, n):
    ordered = sorted(frames, key=sha)
    return random.Random(0).sample(ordered, n)


def independent_reaudit(frames, n_first, n):
    ordered = sorted(frames, key=sha)
    first = random.Random(0).sample(ordered, n_first)
    banned = {sha(frame) for frame in first}
    remaining = [frame for frame in ordered if sha(frame) not in banned]
    return first, random.Random(1).sample(remaining, n)


def independent_reaudit_from(rebuilt, first, n):
    """The re-audit draw of a rebuilt set: every frame whose sha256 is not a first-sample frame's sha256 is eligible."""
    banned = {sha(frame) for frame in first}
    remaining = [frame for frame in sorted(rebuilt, key=sha) if sha(frame) not in banned]
    return random.Random(1).sample(remaining, n)


def sample_bytes(frames) -> bytes:
    return "".join(canonical(frame) + "\n" for frame in frames).encode("utf-8")


def ids(frames):
    return [frame["id"] for frame in frames]


class G5DrawTests(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name)

    def write_jsonl(
        self,
        name,
        frames,
        *,
        ascii_escapes=False,
        reverse_keys=False,
        reverse_lines=False,
        extra_blank=False,
    ):
        path = self.root / name
        items = [reorder_keys(frame) if reverse_keys else frame for frame in frames]
        if reverse_lines:
            items = list(reversed(items))
        lines = [
            json.dumps(frame, ensure_ascii=ascii_escapes, separators=(", ", ": "))
            for frame in items
        ]
        text = "\n".join(lines) + "\n"
        if extra_blank:
            text += "\n"
        path.write_bytes(text.encode("utf-8"))
        return path

    def write_raw(self, name, data):
        path = self.root / name
        if isinstance(data, str):
            data = data.encode("utf-8")
        path.write_bytes(data)
        return path

    def run_main(self, args):
        stdout = io.StringIO()
        stderr = io.StringIO()
        with contextlib.redirect_stdout(stdout), contextlib.redirect_stderr(stderr):
            code = g5_draw.main(args)
        return code, stdout.getvalue(), stderr.getvalue()

    def assert_report(self, text, keys):
        self.assertTrue(text.endswith("\n"), text)
        self.assertEqual(text, "\n".join(text.splitlines()) + "\n")
        lines = text.splitlines()
        self.assertEqual(len(lines), len(keys))
        report = {}
        for line, expected_key in zip(lines, keys):
            self.assertEqual(line.split(": ", 1)[0], expected_key)
            key, value = line.split(": ", 1)
            self.assertEqual(line, "%s: %s" % (key, value))
            self.assertFalse(value.startswith(" ") or value.endswith(" "))
            if key == "mode":
                self.assertIn(value, ("first", "reaudit"))
            elif key.endswith("sha256"):
                self.assertRegex(value, r"^[0-9a-f]{64}$")
            else:
                self.assertRegex(value, r"^(0|[1-9][0-9]*)$")
            report[key] = value
        for fragment in ("Synthetic claim", "synthetic:fact"):
            self.assertNotIn(fragment, text)
        self.assertNotIn("größe", text)
        return report

    def assert_refused(self, args, out_path, *, contains=None, preserved=None, label=""):
        code, stdout, stderr = self.run_main(args)
        self.assertEqual(code, 2, "%s code=%s stderr=%r" % (label, code, stderr))
        self.assertEqual(stdout, "")
        self.assertGreaterEqual(stderr.count("\n"), 1)
        self.assertEqual(stderr, stderr.splitlines()[0] + "\n")
        self.assertNotEqual(stderr.strip(), "")
        for fragment in MARKERS:
            self.assertNotIn(fragment, stderr)
        if contains is not None:
            self.assertIn(contains, stderr)
        out_path = Path(out_path)
        if preserved is None:
            self.assertFalse(out_path.exists())
        else:
            self.assertEqual(out_path.read_bytes(), preserved)
        leftovers = [p.name for p in self.root.iterdir() if p.name.startswith(".g5_draw_")]
        self.assertEqual(leftovers, [])
        return stderr

    def test_constants_and_canonical_form(self):
        self.assertEqual(g5_draw.SEED_FIRST, 0)
        self.assertEqual(g5_draw.SEED_REAUDIT, 1)
        self.assertEqual(g5_draw.DEFAULT_N, 200)
        self.assertTrue(issubclass(g5_draw.DrawError, Exception))
        frame = {"b": 1, "a": "größe ü", "n": 0}
        literal = '{"a":"größe ü","b":1,"n":0}'
        self.assertEqual(g5_draw.canonical_json(frame), literal)
        self.assertEqual(canonical(frame), literal)
        digest = hashlib.sha256(literal.encode("utf-8")).hexdigest()
        self.assertEqual(g5_draw.frame_sha256(frame), digest)
        self.assertEqual(g5_draw.frame_sha256(reorder_keys(frame)), digest)
        nested = {"z": [1, {"b": 2, "a": "x"}], "m": 1}
        self.assertEqual(g5_draw.canonical_json(nested), '{"m":1,"z":[1,{"a":"x","b":2}]}')

    def test_sort_rejects_canonical_duplicates_not_int_float(self):
        frames = make_frames(6)
        self.assertEqual(
            [sha(frame) for frame in g5_draw.sort_frames(frames)],
            sorted(sha(frame) for frame in frames),
        )
        before = ids(frames)
        g5_draw.sort_frames(frames)
        self.assertEqual(ids(frames), before)
        twin = reorder_keys(frames[2])
        with self.assertRaises(g5_draw.DrawError):
            g5_draw.sort_frames([frames[0], frames[2], twin])
        self.assertEqual(len(g5_draw.sort_frames([{"n": 1}, {"n": 1.0}])), 2)

    def test_draw_first_matches_independent_sample_and_ignores_order(self):
        frames = make_frames(500)
        for frame in frames:
            self.assertEqual(g5_draw.canonical_json(frame), canonical(frame))
            self.assertEqual(g5_draw.frame_sha256(frame), sha(frame))
        expected = independent_first(frames, 200)
        state = random.getstate()
        got = g5_draw.draw_first(frames, 200)
        self.assertEqual(random.getstate(), state)
        self.assertEqual(ids(got), ids(expected))
        self.assertEqual([canonical(frame) for frame in got], [canonical(frame) for frame in expected])
        self.assertEqual(ids(g5_draw.draw_first(frames)), ids(expected))

        shuffled = list(frames)
        random.Random(12345).shuffle(shuffled)
        rekeyed = [reorder_keys(frame) for frame in shuffled]
        order_before = ids(shuffled)
        self.assertEqual(ids(g5_draw.draw_first(rekeyed, 200)), ids(expected))
        self.assertEqual(ids(g5_draw.draw_first(list(reversed(frames)), 200)), ids(expected))
        self.assertEqual(ids(shuffled), order_before)

    def test_reaudit_matches_independent_sample_and_is_disjoint(self):
        frames = make_frames(500)
        first, second = independent_reaudit(frames, 200, 200)
        state = random.getstate()
        got = g5_draw.draw_reaudit(frames, [reorder_keys(frame) for frame in first], 200)
        self.assertEqual(random.getstate(), state)
        self.assertEqual(ids(got), ids(second))
        self.assertEqual([canonical(frame) for frame in got], [canonical(frame) for frame in second])
        self.assertTrue(set(ids(got)).isdisjoint(ids(first)))
        self.assertEqual(len(set(ids(first) + ids(got))), 400)
        swapped = list(first)
        swapped[0], swapped[1] = swapped[1], swapped[0]
        # Without provenance only the set of first-sample frames counts, not its order.
        self.assertEqual(ids(g5_draw.draw_reaudit(frames, swapped, 200)), ids(second))
        self.assertEqual(ids(g5_draw.draw_reaudit(frames, first, 200, original=frames)), ids(second))
        with self.assertRaises(g5_draw.DrawError):
            g5_draw.draw_reaudit(frames, swapped, 50, original=frames)

    def test_n_equal_to_population_is_allowed(self):
        frames = make_frames(12)
        got = g5_draw.draw_first(frames, 12)
        self.assertEqual(ids(got), ids(independent_first(frames, 12)))
        self.assertEqual(sorted(ids(got)), sorted(ids(frames)))
        first = g5_draw.draw_first(frames, 5)
        second = g5_draw.draw_reaudit(frames, first, 7)
        _first, expected = independent_reaudit(frames, 5, 7)
        self.assertEqual(ids(second), ids(expected))
        self.assertTrue(set(ids(second)).isdisjoint(ids(first)))
        with self.assertRaises(g5_draw.DrawError):
            g5_draw.draw_first(frames, 13)
        with self.assertRaises(g5_draw.DrawError):
            g5_draw.draw_first(frames, 0)
        with self.assertRaises(g5_draw.DrawError):
            g5_draw.draw_reaudit(frames, first, 8)

    def test_read_frames_lines_utf8_and_separators(self):
        frame = make_frames(1)[0]
        other = make_frames(2)[1]
        path = self.root / "frames.jsonl"
        path.write_bytes(canonical(frame).encode("utf-8"))
        self.assertEqual(g5_draw.read_frames(path), [frame])
        path.write_bytes((canonical(frame) + "\n").encode("utf-8"))
        self.assertEqual(len(g5_draw.read_frames(path)), 1)
        path.write_bytes((canonical(frame) + "\n\n").encode("utf-8"))
        self.assertEqual(len(g5_draw.read_frames(path)), 1)
        path.write_bytes((canonical(frame) + "\n\n\n").encode("utf-8"))
        with self.assertRaises(g5_draw.DrawError):
            g5_draw.read_frames(path)
        path.write_bytes((canonical(frame) + "\n\n" + canonical(other) + "\n").encode("utf-8"))
        with self.assertRaises(g5_draw.DrawError):
            g5_draw.read_frames(path)
        path.write_bytes((canonical(frame) + "\n   \n" + canonical(other) + "\n").encode("utf-8"))
        with self.assertRaises(g5_draw.DrawError):
            g5_draw.read_frames(path)
        path.write_bytes(canonical(frame).encode("utf-8") + b"\r\n" + canonical(other).encode("utf-8") + b"\r\n")
        self.assertEqual(ids(g5_draw.read_frames(path)), ids([frame, other]))

        embedded = {
            "id": "synthetic:fact/f0000",
            "claim": "Synthetic claim \u2028 still one",
            "n": 0,
            "tags": ["a", "b"],
            "note": "größe ü",
        }
        path.write_bytes((canonical(embedded) + "\n").encode("utf-8"))
        loaded = g5_draw.read_frames(path)
        self.assertEqual(len(loaded), 1)
        self.assertEqual(loaded[0]["claim"], "Synthetic claim \u2028 still one")
        self.assertIn("\u2028".encode("utf-8"), path.read_bytes())

    def test_main_first_draw_report_hashes_and_input_order(self):
        frames = make_frames(500)
        expected = independent_first(frames, 200)
        expected_bytes = sample_bytes(expected)
        variants = [
            ("frames-a.jsonl", True, True, False),
            ("frames-b.jsonl", False, False, True),
        ]
        previous = None
        for name, reverse_keys, reverse_lines, ascii_escapes in variants:
            frames_path = self.write_jsonl(
                name,
                frames,
                reverse_keys=reverse_keys,
                reverse_lines=reverse_lines,
                ascii_escapes=ascii_escapes,
            )
            self.assertIn(b": ", frames_path.read_bytes())
            out_path = self.root / (name + ".sample")
            code, stdout, stderr = self.run_main(
                ["--frames", str(frames_path), "--out", str(out_path)]
            )
            self.assertEqual(code, 0, stderr)
            self.assertEqual(stderr, "")
            report = self.assert_report(stdout, FIRST_KEYS)
            self.assertEqual(report["mode"], "first")
            self.assertEqual(report["seed"], "0")
            self.assertEqual(report["frames"], "500")
            self.assertEqual(report["population"], "500")
            self.assertEqual(report["sample"], "200")
            raw = frames_path.read_bytes()
            self.assertEqual(report["frames_sha256"], hashlib.sha256(raw).hexdigest())
            written = out_path.read_bytes()
            self.assertEqual(written, expected_bytes)
            self.assertEqual(report["sample_sha256"], hashlib.sha256(written).hexdigest())
            self.assertEqual(written.count(b"\n"), 200)
            self.assertFalse(written.endswith(b"\n\n"))
            self.assertNotIn(b"\r", written)
            self.assertNotIn(b"\\u00f6", written)
            self.assertNotIn(b": ", written)
            self.assertNotIn(b", ", written)
            self.assertIn("größe ü".encode("utf-8"), written)
            self.assertIn(b"Synthetic claim", written)
            self.assertIn(b"synthetic:fact", written)
            for line in written.decode("utf-8").splitlines():
                self.assertEqual(line, canonical(json.loads(line)))
            leftovers = [p.name for p in self.root.iterdir() if p.name.startswith(".g5_draw_")]
            self.assertEqual(leftovers, [])
            if previous is not None:
                self.assertEqual(written, previous)
            previous = written

    def test_main_reaudit_report_and_edited_first_file(self):
        frames = make_frames(500)
        frames_path = self.write_jsonl(
            "frames.jsonl", frames, reverse_keys=True, reverse_lines=True
        )
        first_path = self.root / "first.jsonl"
        code, stdout, stderr = self.run_main(
            ["--frames", str(frames_path), "--out", str(first_path), "--n", "200"]
        )
        self.assertEqual(code, 0, stderr)
        first, second = independent_reaudit(frames, 200, 200)
        self.assertEqual(first_path.read_bytes(), sample_bytes(first))

        out_path = self.root / "second.jsonl"
        code, stdout, stderr = self.run_main(
            [
                "--frames",
                str(frames_path),
                "--out",
                str(out_path),
                "--reaudit",
                str(first_path),
            ]
        )
        self.assertEqual(code, 0, stderr)
        self.assertEqual(stderr, "")
        report = self.assert_report(stdout, REAUDIT_KEYS)
        self.assertEqual(report["mode"], "reaudit")
        self.assertEqual(report["seed"], "1")
        self.assertEqual(report["frames"], "500")
        self.assertEqual(report["first_sample"], "200")
        self.assertEqual(report["excluded"], "200")
        self.assertEqual(report["population"], "300")
        self.assertEqual(report["sample"], "200")
        self.assertEqual(
            int(report["frames"]),
            int(report["excluded"]) + int(report["population"]),
        )
        self.assertEqual(
            report["frames_sha256"], hashlib.sha256(frames_path.read_bytes()).hexdigest()
        )
        self.assertEqual(
            report["first_sha256"], hashlib.sha256(first_path.read_bytes()).hexdigest()
        )
        written = out_path.read_bytes()
        self.assertEqual(written, sample_bytes(second))
        self.assertEqual(report["sample_sha256"], hashlib.sha256(written).hexdigest())
        got_ids = [json.loads(line)["id"] for line in written.decode("utf-8").splitlines()]
        self.assertEqual(got_ids, ids(second))
        self.assertTrue(set(got_ids).isdisjoint(ids(first)))
        self.assertIn("größe ü".encode("utf-8"), written)

        lines = first_path.read_text(encoding="utf-8").splitlines()
        swapped = list(lines)
        swapped[0], swapped[1] = swapped[1], swapped[0]
        rotated = lines[1:] + lines[:1]
        # With --first-frames (provenance against the original set), a shorter
        # file is refused when its lines are not the recomputed first draw of
        # that length. Dropping the head or an interior frame does that.
        # Dropping only the final frame is sample(200)[:-1], which equals
        # sample(199) on CPython 3.11+ and is then a valid shorter draw.
        truncated_head = lines[1:]
        truncated_middle = lines[:10] + lines[11:]
        emptied = []
        replaced = list(lines)
        outsider = next(frame for frame in frames if frame["id"] not in set(ids(first)))
        replaced[4] = canonical(outsider)
        edits = {
            "swapped": swapped,
            "reordered": rotated,
            "truncated-head": truncated_head,
            "truncated-middle": truncated_middle,
            "emptied": emptied,
            "replaced": replaced,
        }
        for name, edited in edits.items():
            bad = self.write_raw("first-%s.jsonl" % name, "\n".join(edited) + ("\n" if edited else ""))
            refused_out = self.root / ("out-%s.jsonl" % name)
            self.assert_refused(
                [
                    "--frames",
                    str(frames_path),
                    "--out",
                    str(refused_out),
                    "--reaudit",
                    str(bad),
                    "--first-frames",
                    str(frames_path),
                    "--n",
                    "200",
                ],
                refused_out,
                contains="does not match" if edited else "first sample is empty",
                label=name,
            )
            # Without --first-frames the first sample is never compared with a draw: its frames are excluded as given.
            free_out = self.root / ("free-%s.jsonl" % name)
            free_args = ["--frames", str(frames_path), "--out", str(free_out), "--reaudit", str(bad), "--n", "200"]
            if not edited:
                self.assert_refused(free_args, free_out, contains="first sample is empty", label=name)
                continue
            code, stdout, stderr = self.run_main(free_args)
            self.assertEqual(code, 0, "%s %s" % (name, stderr))
            report = self.assert_report(stdout, REAUDIT_KEYS)
            given = [json.loads(line) for line in edited]
            self.assertEqual(report["first_sample"], str(len(edited)), name)
            self.assertEqual(report["excluded"], str(len(edited)), name)
            self.assertEqual(report["population"], str(500 - len(edited)), name)
            self.assertEqual(free_out.read_bytes(), sample_bytes(independent_reaudit_from(frames, given, 200)), name)
        # A cut through the last line is malformed, not a shorter draw.
        chopped = first_path.read_bytes()[:-8]
        chopped_path = self.write_raw("first-chopped.jsonl", chopped)
        self.assert_refused(
            [
                "--frames",
                str(frames_path),
                "--out",
                str(self.root / "out-chopped.jsonl"),
                "--reaudit",
                str(chopped_path),
                "--n",
                "200",
            ],
            self.root / "out-chopped.jsonl",
            contains="invalid JSON",
            label="chopped",
        )
        # Dropping the final complete frame leaves sample(200)[:-1]. On CPython
        # 3.11+ that prefix is exactly sample(199); on 3.9 it is not. Accept the
        # file only when it is the recomputed shorter draw.
        prefix_lines = lines[:-1]
        prefix_path = self.write_raw("first-prefix.jsonl", "\n".join(prefix_lines) + "\n")
        prefix_out = self.root / "out-prefix.jsonl"
        prefix_args = [
            "--frames",
            str(frames_path),
            "--out",
            str(prefix_out),
            "--reaudit",
            str(prefix_path),
            "--first-frames",
            str(frames_path),
            "--n",
            "50",
        ]
        expected_prefix = [canonical(frame) for frame in independent_first(frames, len(prefix_lines))]
        if prefix_lines == expected_prefix:
            code, stdout, stderr = self.run_main(prefix_args)
            self.assertEqual(code, 0, stderr)
            _prefix, prefix_second = independent_reaudit(frames, len(prefix_lines), 50)
            self.assertEqual(prefix_out.read_bytes(), sample_bytes(prefix_second))
            report = self.assert_report(stdout, REAUDIT_FF_KEYS)
            self.assertEqual(report["excluded"], str(len(prefix_lines)))
            self.assertEqual(report["population"], str(500 - len(prefix_lines)))
        else:
            self.assert_refused(prefix_args, prefix_out, contains="does not match", label="prefix")

    def test_reaudit_accepts_rekeyed_whitespace_and_hashes_raw_first_file(self):
        frames = make_frames(30)
        first, second = independent_reaudit(frames, 10, 8)
        frames_path = self.write_jsonl("frames.jsonl", frames, reverse_lines=True, reverse_keys=True)
        first_path = self.write_jsonl("first.jsonl", first, reverse_keys=True)
        self.assertIn(b": ", first_path.read_bytes())
        self.assertNotEqual(first_path.read_bytes(), sample_bytes(first))
        out_path = self.root / "second.jsonl"
        code, stdout, stderr = self.run_main(
            [
                "--frames",
                str(frames_path),
                "--out",
                str(out_path),
                "--reaudit",
                str(first_path),
                "--n",
                "8",
            ]
        )
        self.assertEqual(code, 0, stderr)
        report = self.assert_report(stdout, REAUDIT_KEYS)
        self.assertEqual(report["mode"], "reaudit")
        self.assertEqual(report["seed"], "1")
        self.assertEqual(report["frames"], "30")
        self.assertEqual(report["first_sample"], "10")
        self.assertEqual(report["excluded"], "10")
        self.assertEqual(report["population"], "20")
        self.assertEqual(report["sample"], "8")
        self.assertEqual(report["frames_sha256"], hashlib.sha256(frames_path.read_bytes()).hexdigest())
        self.assertEqual(report["first_sha256"], hashlib.sha256(first_path.read_bytes()).hexdigest())
        self.assertEqual(out_path.read_bytes(), sample_bytes(second))
        self.assertTrue(set(ids(second)).isdisjoint(ids(first)))

        spaced = self.root / "first-spaced.jsonl"
        spaced_lines = []
        for frame in first:
            spaced_lines.append(json.dumps(reorder_keys(frame), ensure_ascii=False) + "  ")
        spaced.write_bytes(("\n".join(spaced_lines) + "\n").encode("utf-8"))
        out_spaced = self.root / "second-spaced.jsonl"
        code, stdout, stderr = self.run_main(
            [
                "--frames",
                str(frames_path),
                "--out",
                str(out_spaced),
                "--reaudit",
                str(spaced),
                "--n",
                "8",
            ]
        )
        self.assertEqual(code, 0, stderr)
        self.assertEqual(out_spaced.read_bytes(), sample_bytes(second))
        report = self.assert_report(stdout, REAUDIT_KEYS)
        self.assertEqual(report["first_sha256"], hashlib.sha256(spaced.read_bytes()).hexdigest())

    def test_reaudit_population_is_the_remainder(self):
        frames = make_frames(10)
        frames_path = self.write_jsonl("frames.jsonl", frames)
        first_path = self.root / "first.jsonl"
        code, _stdout, stderr = self.run_main(
            ["--frames", str(frames_path), "--out", str(first_path), "--n", "6"]
        )
        self.assertEqual(code, 0, stderr)
        out_path = self.root / "second.jsonl"
        code, stdout, stderr = self.run_main(
            [
                "--frames",
                str(frames_path),
                "--out",
                str(out_path),
                "--reaudit",
                str(first_path),
                "--n",
                "4",
            ]
        )
        self.assertEqual(code, 0, stderr)
        report = self.assert_report(stdout, REAUDIT_KEYS)
        self.assertEqual(report["excluded"], "6")
        self.assertEqual(report["population"], "4")
        self.assertEqual(report["sample"], "4")
        _first, second = independent_reaudit(frames, 6, 4)
        self.assertEqual(out_path.read_bytes(), sample_bytes(second))
        self.assert_refused(
            [
                "--frames",
                str(frames_path),
                "--out",
                str(self.root / "too-big.jsonl"),
                "--reaudit",
                str(first_path),
                "--n",
                "5",
            ],
            self.root / "too-big.jsonl",
            contains="n is out of range",
        )

    def test_main_refuses_n_existing_out_duplicates_and_bad_frames(self):
        frames = make_frames(8)
        frames_path = self.write_jsonl("frames.jsonl", frames)
        out_path = self.root / "sample.jsonl"

        self.assert_refused(
            ["--frames", str(frames_path), "--out", str(out_path), "--n", "0"],
            out_path,
            contains="n is out of range",
        )
        self.assert_refused(
            ["--frames", str(frames_path), "--out", str(out_path), "--n", "-3"],
            out_path,
            contains="n is out of range",
        )
        self.assert_refused(
            ["--frames", str(frames_path), "--out", str(out_path), "--n", "9"],
            out_path,
            contains="n is out of range",
        )
        self.assert_refused(
            ["--frames", str(frames_path), "--out", str(out_path)],
            out_path,
            contains="n is out of range",
        )

        sentinel = b"do-not-overwrite\n"
        out_path.write_bytes(sentinel)
        self.assert_refused(
            ["--frames", str(frames_path), "--out", str(out_path), "--n", "3"],
            out_path,
            contains="output file already exists",
            preserved=sentinel,
        )
        out_path.unlink()
        code, stdout, stderr = self.run_main(
            ["--frames", str(frames_path), "--out", str(out_path), "--n", "3"]
        )
        self.assertEqual(code, 0, stderr)
        self.assert_report(stdout, FIRST_KEYS)
        kept = out_path.read_bytes()
        self.assert_refused(
            ["--frames", str(frames_path), "--out", str(out_path), "--n", "3"],
            out_path,
            contains="output file already exists",
            preserved=kept,
        )

        dup_frames = frames[:4] + [reorder_keys(frames[1])]
        dup_path = self.write_jsonl("dup.jsonl", dup_frames)
        dup_out = self.root / "dup-out.jsonl"
        self.assert_refused(
            ["--frames", str(dup_path), "--out", str(dup_out), "--n", "1"],
            dup_out,
            contains="duplicate frame",
        )

        good = canonical(frames[0])
        cases = [
            ("array", good + "\n" + '["synthetic:fact/f0000", "Synthetic claim"]' + "\n", "not a JSON object"),
            ("number", good + "\n0\n", "not a JSON object"),
            ("string", '"synthetic:fact/f0000 Synthetic claim"\n', "not a JSON object"),
            ("null", good + "\nnull\n", "not a JSON object"),
            ("true", good + "\ntrue\n", "not a JSON object"),
            ("invalid", good + '\n{"claim": "Synthetic claim 1", "id": "synthetic:fact/f0001"\n', "invalid JSON"),
            ("nan", '{"id":"synthetic:fact/f0000","claim":"Synthetic claim 0","v":NaN}\n', "non-finite"),
            ("infinity", '{"id":"synthetic:fact/f0001","claim":"Synthetic claim 1","v":Infinity}\n', "non-finite"),
            ("neg-infinity", '{"note":"größe ü","v":-Infinity}\n', "non-finite"),
            ("overflow", '{"id":"synthetic:fact/f0002","claim":"Synthetic claim 2","v":1e309}\n', "non-finite"),
            ("nested-overflow", '{"id":"synthetic:fact/f0003","v":[1, 1e309]}\n', "non-finite"),
            ("empty-middle", good + "\n\n" + canonical(frames[1]) + "\n", "empty line"),
        ]
        for name, text, needle in cases:
            bad = self.write_raw("bad-%s.jsonl" % name, text)
            bad_out = self.root / ("bad-%s-out.jsonl" % name)
            self.assert_refused(
                ["--frames", str(bad), "--out", str(bad_out), "--n", "1"],
                bad_out,
                contains=needle,
            )

        missing_out = self.root / "missing-out.jsonl"
        self.assert_refused(
            ["--frames", str(self.root / "no-such.jsonl"), "--out", str(missing_out), "--n", "1"],
            missing_out,
            contains="cannot read file",
        )
        binary = self.write_raw("binary.jsonl", b'{"id":"synthetic:fact/f0000"}\xff\n')
        self.assert_refused(
            ["--frames", str(binary), "--out", str(self.root / "binary-out.jsonl"), "--n", "1"],
            self.root / "binary-out.jsonl",
            contains="not valid UTF-8",
        )
        directory = self.root / "adir"
        directory.mkdir()
        self.assert_refused(
            ["--frames", str(directory), "--out", str(self.root / "dir-out.jsonl"), "--n", "1"],
            self.root / "dir-out.jsonl",
            contains="cannot read file",
        )
        self.assert_refused(
            [
                "--frames",
                str(frames_path),
                "--out",
                str(self.root / "no-dir" / "sample.jsonl"),
                "--n",
                "1",
            ],
            self.root / "no-dir" / "sample.jsonl",
            contains="output directory is missing",
        )
        self.assertFalse((self.root / "no-dir").exists())

        first_path = self.root / "first.jsonl"
        code, _stdout, stderr = self.run_main(
            ["--frames", str(frames_path), "--out", str(first_path), "--n", "3"]
        )
        self.assertEqual(code, 0, stderr)
        self.assert_refused(
            [
                "--frames",
                str(frames_path),
                "--out",
                str(self.root / "re-missing.jsonl"),
                "--reaudit",
                str(self.root / "absent.jsonl"),
                "--n",
                "1",
            ],
            self.root / "re-missing.jsonl",
            contains="first sample",
        )
        bad_first = self.write_raw(
            "bad-first.jsonl",
            canonical(frames[0]) + '\n{"claim": "Synthetic claim broken"\n',
        )
        self.assert_refused(
            [
                "--frames",
                str(frames_path),
                "--out",
                str(self.root / "re-bad.jsonl"),
                "--reaudit",
                str(bad_first),
                "--n",
                "1",
            ],
            self.root / "re-bad.jsonl",
            contains="invalid JSON",
        )

    def reaudit_cli(self, frames_path, first_path, out_name, n, first_frames=None):
        out_path = self.root / out_name
        args = ["--frames", str(frames_path), "--out", str(out_path), "--reaudit", str(first_path), "--n", str(n)]
        if first_frames is not None:
            args += ["--first-frames", str(first_frames)]
        code, stdout, stderr = self.run_main(args)
        self.assertEqual(code, 0, stderr)
        self.assertEqual(stderr, "")
        report = self.assert_report(stdout, REAUDIT_KEYS if first_frames is None else REAUDIT_FF_KEYS)
        self.assertEqual(report["sample_sha256"], hashlib.sha256(out_path.read_bytes()).hexdigest())
        self.assertEqual(int(report["frames"]), int(report["excluded"]) + int(report["population"]))
        return report, out_path.read_bytes()

    def first_draw_file(self, frames_path, n):
        first_path = self.root / "first.jsonl"
        code, _stdout, stderr = self.run_main(["--frames", str(frames_path), "--out", str(first_path), "--n", str(n)])
        self.assertEqual(code, 0, stderr)
        return first_path

    def test_reaudit_on_a_rebuilt_set_with_a_repaired_frame(self):
        """Freeze 2.5 "On a miss" (CR-18): a first-sample frame repaired after the first audit stays eligible."""
        frames = make_frames(10)
        first = g5_draw.draw_first(frames, 4)
        repaired = dict(first[0], claim="Synthetic claim repaired")
        rebuilt = [repaired if frame["id"] == first[0]["id"] else frame for frame in frames]
        self.assertNotEqual(sha(repaired), sha(first[0]))
        self.assertIn(sha(repaired), [sha(frame) for frame in g5_draw.reaudit_population(rebuilt, first)])
        got = g5_draw.draw_reaudit(rebuilt, first, 7)          # 10 rebuilt frames, 3 excluded: all 7 eligible ones
        self.assertIn(canonical(repaired), [canonical(frame) for frame in got])
        self.assertEqual([canonical(f) for f in got], [canonical(f) for f in independent_reaudit_from(rebuilt, first, 7)])
        self.assertTrue(set(ids(got)).isdisjoint(ids(first[1:])))
        with self.assertRaises(g5_draw.DrawError):
            g5_draw.draw_reaudit(rebuilt, first, 8)
        self.assertEqual(ids(g5_draw.draw_reaudit(rebuilt, first, 7, original=frames)), ids(got))
        with self.assertRaises(g5_draw.DrawError):                  # provenance is never checked against the rebuilt set
            g5_draw.draw_reaudit(rebuilt, first, 7, original=rebuilt)

        frames_path = self.write_jsonl("frames.jsonl", frames)
        rebuilt_path = self.write_jsonl("rebuilt.jsonl", rebuilt, reverse_lines=True)
        first_path = self.first_draw_file(frames_path, 4)
        self.assertEqual(first_path.read_bytes(), sample_bytes(first))
        report, written = self.reaudit_cli(rebuilt_path, first_path, "second.jsonl", 7)
        self.assertEqual(written, sample_bytes(got))
        self.assertEqual((report["frames"], report["first_sample"], report["excluded"], report["population"], report["sample"]),
                         ("10", "4", "3", "7", "7"))
        self.assertEqual(report["frames_sha256"], hashlib.sha256(rebuilt_path.read_bytes()).hexdigest())
        report, written = self.reaudit_cli(rebuilt_path, first_path, "second-ff.jsonl", 7, first_frames=frames_path)
        self.assertEqual(written, sample_bytes(got))
        self.assertEqual(report["first_frames"], "10")
        self.assertEqual(report["first_frames_sha256"], hashlib.sha256(frames_path.read_bytes()).hexdigest())
        self.assert_refused(
            ["--frames", str(rebuilt_path), "--out", str(self.root / "ff-rebuilt.jsonl"), "--reaudit", str(first_path),
             "--first-frames", str(rebuilt_path), "--n", "7"],
            self.root / "ff-rebuilt.jsonl", contains="does not match")

        big = make_frames(500)                                    # the same at G5's size: the repaired frame is eligible
        big_first = g5_draw.draw_first(big, 200)
        fixed = dict(big_first[7], claim="Synthetic claim fixed")
        big_rebuilt = [fixed if frame["id"] == big_first[7]["id"] else frame for frame in big]
        population = g5_draw.reaudit_population(big_rebuilt, big_first)
        self.assertEqual(len(population), 301)
        self.assertIn(sha(fixed), [sha(frame) for frame in population])
        self.assertEqual(ids(g5_draw.draw_reaudit(big_rebuilt, big_first, 200)),
                         ids(independent_reaudit_from(big_rebuilt, big_first, 200)))

    def test_reaudit_on_a_rebuilt_set_with_a_dropped_frame(self):
        """A frame dropped by a stricter rejector changes the set size; the re-audit draws from what is left."""
        frames = make_frames(500)
        frames_path = self.write_jsonl("frames.jsonl", frames)
        first_path = self.first_draw_file(frames_path, 200)
        first = g5_draw.draw_first(frames, 200)
        first_ids = set(ids(first))
        outside = next(frame for frame in sorted(frames, key=sha) if frame["id"] not in first_ids)
        cases = {   # name: (rebuilt set, frames, excluded, population)
            "outside": ([frame for frame in frames if frame["id"] != outside["id"]], "499", "200", "299"),
            "inside": ([frame for frame in frames if frame["id"] != first[0]["id"]], "499", "199", "300"),
        }
        for name, (rebuilt, n_frames, n_excluded, n_population) in cases.items():
            got = g5_draw.draw_reaudit(rebuilt, first, 200)
            expected = independent_reaudit_from(rebuilt, first, 200)
            self.assertEqual(ids(got), ids(expected), name)
            self.assertTrue(set(ids(got)).isdisjoint(first_ids), name)
            rebuilt_path = self.write_jsonl("rebuilt-%s.jsonl" % name, rebuilt)
            report, written = self.reaudit_cli(rebuilt_path, first_path, "second-%s.jsonl" % name, 200)
            self.assertEqual(written, sample_bytes(expected), name)
            self.assertEqual((report["frames"], report["first_sample"], report["excluded"], report["population"]),
                             (n_frames, "200", n_excluded, n_population), name)
            report, written = self.reaudit_cli(rebuilt_path, first_path, "second-ff-%s.jsonl" % name, 200,
                                               first_frames=frames_path)
            self.assertEqual(written, sample_bytes(expected), name)
            self.assertEqual(report["first_frames"], "500", name)
        self.assert_refused(
            ["--frames", str(self.root / "rebuilt-inside.jsonl"), "--out", str(self.root / "ff-inside.jsonl"),
             "--reaudit", str(first_path), "--first-frames", str(self.root / "rebuilt-inside.jsonl")],
            self.root / "ff-inside.jsonl", contains="does not match")

    def test_first_frames_and_first_sample_refusals(self):
        frames = make_frames(20)
        frames_path = self.write_jsonl("frames.jsonl", frames)
        first_path = self.first_draw_file(frames_path, 5)
        out = self.root / "out.jsonl"
        self.assert_refused(["--frames", str(frames_path), "--out", str(out), "--first-frames", str(frames_path), "--n", "3"],
                            out, contains="--first-frames needs --reaudit")
        self.assert_refused(["--frames", str(frames_path), "--out", str(out), "--reaudit", str(first_path),
                             "--first-frames", str(self.root / "absent.jsonl"), "--n", "3"],
                            out, contains="first frames: cannot read file")
        short = self.write_jsonl("short.jsonl", frames[:3])
        self.assert_refused(["--frames", str(frames_path), "--out", str(out), "--reaudit", str(first_path),
                             "--first-frames", str(short), "--n", "3"], out, contains="does not match")
        lines = first_path.read_text(encoding="utf-8").splitlines()
        doubled = self.write_raw("first-doubled.jsonl", "\n".join(lines + lines[:1]) + "\n")
        for extra in ([], ["--first-frames", str(frames_path)]):
            self.assert_refused(["--frames", str(frames_path), "--out", str(out), "--reaudit", str(doubled), "--n", "3"] + extra,
                                out, contains="duplicate frame in first sample")
        empty = self.write_raw("first-empty.jsonl", "")
        self.assert_refused(["--frames", str(frames_path), "--out", str(out), "--reaudit", str(empty), "--n", "3"],
                            out, contains="first sample is empty")
        with self.assertRaises(g5_draw.DrawError):
            g5_draw.draw_reaudit(frames, [], 3)
        with self.assertRaises(g5_draw.DrawError):
            g5_draw.draw_reaudit(frames, [frames[0], reorder_keys(frames[0])], 3)

    def test_extra_blank_line_does_not_change_the_draw_or_raw_hash(self):
        frames = make_frames(15)
        frames_path = self.write_jsonl("frames.jsonl", frames, extra_blank=True, reverse_lines=True)
        self.assertEqual(len(g5_draw.read_frames(frames_path)), 15)
        out_path = self.root / "sample.jsonl"
        code, stdout, stderr = self.run_main(
            ["--frames", str(frames_path), "--out", str(out_path), "--n", "5"]
        )
        self.assertEqual(code, 0, stderr)
        report = self.assert_report(stdout, FIRST_KEYS)
        self.assertEqual(report["frames"], "15")
        self.assertEqual(report["frames_sha256"], hashlib.sha256(frames_path.read_bytes()).hexdigest())
        self.assertEqual(out_path.read_bytes(), sample_bytes(independent_first(frames, 5)))
        self.assertTrue(frames_path.read_bytes().endswith(b"\n\n"))


class WithRuntimeFrames(unittest.TestCase):
    """The draw on a frames file as scripts/kb_build_frames.py writes it (synthetic entries)."""

    def test_the_draw_hashes_the_frames_files_own_lines(self):
        import kb_frames_fixtures as F
        import kb_build_frames as B
        from kafka_sre_rag import kb_frames as KF
        frames, drops, counts = B.build(F.entries(), B.Context(F.SOURCES, F.PIN, B.DictChunks(F.CH)))
        with tempfile.TemporaryDirectory() as d:
            out = Path(d) / "run"
            B.write_outputs(out, frames, drops, counts, {}, "2026-12-01T00:00:00Z")
            lines = (out / "frames.jsonl").read_text(encoding="utf-8").splitlines()
            read = g5_draw.read_frames(out / "frames.jsonl")
            self.assertEqual([g5_draw.canonical_json(f) for f in read], lines)
            self.assertEqual([g5_draw.frame_sha256(f) for f in read], [KF.frame_sha256(f) for f in frames])
            so = io.StringIO()
            with contextlib.redirect_stdout(so), contextlib.redirect_stderr(io.StringIO()):
                rc = g5_draw.main(["--frames", str(out / "frames.jsonl"), "--out", str(Path(d) / "s.jsonl"), "--n", "3"])
            self.assertEqual(rc, 0)
            want = random.Random(0).sample(sorted(lines, key=lambda l: hashlib.sha256(l.encode("utf-8")).hexdigest()), 3)
            self.assertEqual((Path(d) / "s.jsonl").read_text(encoding="utf-8").splitlines(), want)
            self.assertNotIn("Widget", so.getvalue())
            self.assertIn("frames_sha256: " + json.loads((out / "RECORD.json").read_text())["sha256"], so.getvalue())


if __name__ == "__main__":
    unittest.main()
