"""#72: Layer-1 overlap gate logic and its open-only sets file. Standard library only.

The real scripts/m8_overlap.py imports httpx (through gen_questions, inside Checker), so its full
run is not done here (the #72 unit suite is standard library only); its run, with and without the
injected canaries, is in the evidence packet. Here the gate's own logic runs against a stand-in for
that subprocess. The family stand-in reads the gate's files with the real checker's own
load_candidates and read_set (they need no httpx), so a family that never reaches the checker
gives no family hit here either.
"""

import hashlib
import importlib.util
import json
import re
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from noul_probes import dataset as ds
from noul_probes import overlap_gate as og

ROOT = Path(__file__).resolve().parent.parent


def load_m8_overlap():
    """scripts/m8_overlap.py as a module; its import touches only the standard library and sys.path."""
    saved = list(sys.path)
    try:
        spec = importlib.util.spec_from_file_location("noul_test_m8_overlap", og.OVERLAP_SCRIPT)
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        return mod
    finally:
        sys.path[:] = saved


def checker_norm(s):
    # = build_dataset.norm, which the checker uses for families (gen_questions imports it)
    return re.sub(r"[^a-z0-9]+", " ", s.lower()).strip()


def real_family_runner(stdout, m8, spec):
    """Family hits as scripts/m8_overlap.py gives them, from the gate's real command line: the
    candidates and --scenarios are read by the checker's own load_candidates, the sets by its read_set."""
    def run(cmd):
        run.cmd = list(cmd)
        scen = cmd[cmd.index("--scenarios") + 1] if "--scenarios" in cmd else None
        cands = m8.load_candidates(cmd[2], scen)
        run.families = {c["id"]: c["family"] for c in cands}
        hits = []
        for s in spec["sets"]:
            if not s.get("family_field"):
                continue
            fam = {}
            for it in m8.read_set(s):
                if it["family"]:
                    fam.setdefault(checker_norm(str(it["family"])), it["id"])
            for c in cands:
                if c["family"] is not None and checker_norm(str(c["family"])) in fam:
                    hits.append({"candidate_id": c["id"], "set": s["name"], "eval_id": fam[checker_norm(str(c["family"]))],
                                 "check": "family", "score": 1.0})
        Path(cmd[cmd.index("--hits") + 1]).write_text("".join(json.dumps(h) + "\n" for h in hits), encoding="utf-8")
        return subprocess.CompletedProcess(cmd, 0, stdout=stdout, stderr="")
    return run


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

    def test_every_candidate_family_reaches_the_real_checker_through_scenarios(self):
        runner = real_family_runner(self.all_read, load_m8_overlap(), self.spec)
        r = og.run_gate(self.dataset, runner=runner)
        self.assertIn("--scenarios", runner.cmd)
        rows = {}
        for split in og.SPLITS:
            for line in (self.dataset / f"{split}.jsonl").read_text(encoding="utf-8").splitlines():
                rows[json.loads(line)["id"]] = json.loads(line)["family"]
        self.assertEqual(runner.families, rows)
        self.assertTrue(all(runner.families.values()))
        self.assertTrue(r.ok, r.problems)   # no #72 family equals an open-set family

    def test_b4_family_canary_with_unrelated_text_must_fail_on_a_family_hit(self):
        family = og.family_canary_family(self.spec)
        b4 = next(s for s in self.spec["sets"] if s["name"] == "B4")
        m8 = load_m8_overlap()
        self.assertIn(family, {it["family"] for it in m8.read_set(b4)})
        runner = real_family_runner(self.all_read, m8, self.spec)
        r = og.run_gate(self.dataset, inject_family_canary=True, runner=runner)
        self.assertFalse(r.ok)
        self.assertTrue(r.hits)
        self.assertEqual({(h["candidate_id"], h["check"]) for h in r.hits}, {(og.FAMILY_CANARY_ID, "family")})
        self.assertIn("B4", {h["set"] for h in r.hits})
        self.assertEqual(runner.families[og.FAMILY_CANARY_ID], family)
        # The canary text shares nothing with the eval sets: no topic word, number or object name.
        self.assertEqual(m8.names(og.FAMILY_CANARY_TEXT), set())
        self.assertFalse(re.search(r"[0-9]|kafka|broker|topic|partition|consumer|lag|strimzi|argo", og.FAMILY_CANARY_TEXT,
                                   re.I))

    def test_a_row_without_a_family_is_refused(self):
        with tempfile.TemporaryDirectory() as tmp:
            for split in og.SPLITS:
                src = (self.dataset / f"{split}.jsonl").read_text(encoding="utf-8")
                if split == "train":
                    first, rest = src.split("\n", 1)
                    row = json.loads(first)
                    row.pop("family")
                    src = json.dumps(row) + "\n" + rest
                (Path(tmp) / f"{split}.jsonl").write_text(src, encoding="utf-8")
            with self.assertRaises(og.GateError):
                og.load_candidates(Path(tmp))

    def test_exclusions_are_never_written_from_a_canary_run(self):
        for text, family in ((True, False), (False, True)):
            r = og.GateResult(ok=False, candidates=1, hits=[], items_per_set={}, deferred=[], canary=text,
                              family_canary=family)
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
