"""#72: Layer-1 overlap gate logic and its open-only sets file. Standard library only.

The real scripts/m8_overlap.py imports httpx, so it is not run here (the #72 unit suite is
standard library only); its run, with and without the injected canary, is in the evidence packet.
Here the gate's own logic runs against a stand-in for that subprocess.
"""

import hashlib
import json
import subprocess
import tempfile
import unittest
from pathlib import Path

from noul_probes import dataset as ds
from noul_probes import overlap_gate as og

ROOT = Path(__file__).resolve().parent.parent


def fake_runner(stdout, hits, returncode=0):
    def run(cmd):
        hits_path = Path(cmd[cmd.index("--hits") + 1])
        cands = [json.loads(l) for l in Path(cmd[2]).read_text(encoding="utf-8").splitlines()]
        run.candidates = cands
        if returncode == 0:
            hits_path.write_text("".join(json.dumps(h) + "\n" for h in hits(cands)), encoding="utf-8")
        return subprocess.CompletedProcess(cmd, returncode, stdout=stdout, stderr="")
    return run


class Gate(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.TemporaryDirectory()
        cls.dataset = Path(cls.tmp.name) / "ds"
        ds.build(cls.dataset, log=lambda *a, **k: None)
        cls.spec = json.loads(og.LAYER1_SETS.read_text(encoding="utf-8"))
        cls.all_read = "".join(f"  {s['name']:34s} items {s['n_items']:4d}  candidates hit    0  -\n" for s in cls.spec["sets"])

    @classmethod
    def tearDownClass(cls):
        cls.tmp.cleanup()

    def test_passes_with_every_set_read_and_no_hit(self):
        r = og.run_gate(self.dataset, runner=fake_runner(self.all_read, lambda c: []))
        self.assertTrue(r.ok, r.problems)
        self.assertEqual(sum(r.items_per_set.values()), sum(s["n_items"] for s in self.spec["sets"]))

    def test_any_hit_fails(self):
        hit = lambda c: [{"candidate_id": c[0]["id"], "set": "questions", "eval_id": "q:1", "check": "bm25", "score": 0.7}]
        r = og.run_gate(self.dataset, runner=fake_runner(self.all_read, hit))
        self.assertFalse(r.ok)
        self.assertIn("1 overlap hits", r.problems)

    def test_an_unread_set_fails_so_zero_hits_is_never_vacuous(self):
        lines = self.all_read.splitlines()[1:]
        r = og.run_gate(self.dataset, runner=fake_runner("\n".join(lines), lambda c: []))
        self.assertFalse(r.ok)
        self.assertTrue(any("was not read" in p for p in r.problems))

    def test_a_set_read_short_fails(self):
        first = self.spec["sets"][0]
        short = self.all_read.replace(f"items {first['n_items']:4d}", f"items {first['n_items'] - 1:4d}", 1)
        r = og.run_gate(self.dataset, runner=fake_runner(short, lambda c: []))
        self.assertFalse(r.ok)
        self.assertTrue(any("the sets file says" in p for p in r.problems), r.problems)

    def test_a_failed_checker_fails(self):
        r = og.run_gate(self.dataset, runner=fake_runner(self.all_read, lambda c: [], returncode=1))
        self.assertFalse(r.ok)

    def test_canary_is_copied_from_an_open_set_and_must_be_caught(self):
        canary = og.canary_text(self.spec)
        runner = fake_runner(self.all_read, lambda c: [{"candidate_id": x["id"], "set": "questions", "eval_id": "q:1",
                                                         "check": "exact", "score": 1.0} for x in c if x["question"] == canary])
        r = og.run_gate(self.dataset, inject_canary=True, runner=runner)
        self.assertFalse(r.ok)
        self.assertEqual([h["candidate_id"] for h in r.hits], [og.CANARY_ID])
        self.assertEqual(runner.candidates[-1], {"id": og.CANARY_ID, "question": canary})

    def test_exclusions_are_never_written_from_a_canary_run(self):
        r = og.GateResult(ok=False, candidates=1, hits=[], items_per_set={}, deferred=[], canary=True)
        with self.assertRaises(og.GateError):
            og.write_exclusions(r, self.dataset, og.LAYER1_SETS, og.DEFAULT_CHUNKS, Path(self.tmp.name) / "x.json")


class SetsFile(unittest.TestCase):
    def setUp(self):
        self.spec = json.loads(og.LAYER1_SETS.read_text(encoding="utf-8"))

    def test_no_keep_out_path_is_named(self):
        og.check_sets_spec(self.spec)
        for s in self.spec["sets"]:
            for bad in ("eval/m6", "eval/hidden", "eval/m9", "runs/", "work/", "heldout", "held_out", ".enc"):
                self.assertNotIn(bad, s["path"])
        for path in ("eval/m6/d5/items.jsonl", "work/m8/x.jsonl", "eval/hidden/a.jsonl.enc", "x/grpo_heldout/y.jsonl"):
            with self.assertRaises(og.GateError):
                og.check_sets_spec({"sets": [{"path": path}]})

    def test_it_is_derived_from_the_unchanged_m8_sets_file(self):
        src = ROOT / self.spec["derived_from"]["path"]
        self.assertEqual(hashlib.sha256(src.read_bytes()).hexdigest(), self.spec["derived_from"]["sha256"])
        m8 = json.loads(src.read_text(encoding="utf-8"))
        names = {s["name"] for s in m8["sets"]}
        mine = {s["name"] for s in self.spec["sets"]} | {d["name"] for d in self.spec["deferred_to_layer2"]}
        self.assertEqual(names, mine)
        for d in self.spec["deferred_to_layer2"]:
            self.assertTrue(d["reason"])
        self.assertTrue({"D5", "T", "M8_grpo_heldout"} <= {d["name"] for d in self.spec["deferred_to_layer2"]})

    def test_every_open_set_exists_in_the_tree(self):
        for s in self.spec["sets"]:
            self.assertTrue(sorted(ROOT.glob(s["path"])), s["name"])

    def test_exclusions_file_is_tied_to_this_sets_file_and_chunks(self):
        exc = json.loads((ROOT / "configs/noul_probes/overlap_exclusions_layer1.json").read_text(encoding="utf-8"))
        self.assertEqual(exc["sets_sha256"], hashlib.sha256(og.LAYER1_SETS.read_bytes()).hexdigest())
        self.assertEqual(exc["chunks_sha256"], hashlib.sha256(og.DEFAULT_CHUNKS.read_bytes()).hexdigest())
        self.assertEqual(exc["overlap_script_sha256"], hashlib.sha256(og.OVERLAP_SCRIPT.read_bytes()).hexdigest())


if __name__ == "__main__":
    unittest.main()
