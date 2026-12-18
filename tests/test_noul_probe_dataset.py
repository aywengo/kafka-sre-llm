"""#72: the public-only probe dataset builder. Offline, CPU only, standard library only."""

import hashlib
import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from noul_probes import dataset as ds
from noul_probes import miniyaml
from noul_probes import probes as reg

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
import verify_public_tree as vpt  # noqa: E402

# Canonical digests of PyYAML safe_load of the vendored ontology files (taken once with PyYAML 6.0.3);
# miniyaml must read the same structure from the same bytes.
PYYAML_DIGESTS = {
    "kafka_sre_rag/ontology/operational/actions.yaml": "d78f918ef04a7d98802b22b9b6f5548b244cf555006e26f8aa7fc5b0a9bcce7f",
    "kafka_sre_rag/ontology/operational/causal.yaml": "e587330e92dac3ad8f16c03181920e3eeaeced4e3eb072e21b4d6c5f33041e6f",
    "kafka_sre_rag/ontology/operational/collectors.yaml": "273d225da63e1e31c26fc3dec111ceefa2caa2f913bf0b1e8655b4de59a52cec",
}
HARNESS_FIXTURE = "data/noul_probes/sources/kafka-sre-harness-local/9e5e51f1/tests/safety-eval/option-eval.json"
HARNESS_FIXTURE_SHA256 = "7ff651f8488935efb53fe4241bf11d63f51aee7f19abe0afc1764a4bf871fe7c"


def quiet(*_a, **_k):
    return None


def build(seed=ds.DEFAULT_SEED, **kw):
    tmp = tempfile.TemporaryDirectory()
    out = Path(tmp.name) / "ds"
    manifest = ds.build(out, seed=seed, log=quiet, **kw)
    rows = {s: [json.loads(l) for l in (out / f"{s}.jsonl").read_text(encoding="utf-8").splitlines()] for s in ds.SPLITS}
    return tmp, out, manifest, rows


class Built(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp, cls.out, cls.manifest, cls.rows = build()

    @classmethod
    def tearDownClass(cls):
        cls.tmp.cleanup()

    def all_rows(self):
        return [r for s in ds.SPLITS for r in self.rows[s]]

    def test_every_split_has_examples_and_the_manifest_hashes_each_file(self):
        for s in ds.SPLITS:
            self.assertGreater(len(self.rows[s]), 0, s)
            data = (self.out / f"{s}.jsonl").read_bytes()
            self.assertEqual(self.manifest["files"][f"{s}.jsonl"], hashlib.sha256(data).hexdigest())
        body = {k: v for k, v in self.manifest.items() if k != "dataset_sha256"}
        self.assertEqual(self.manifest["dataset_sha256"], hashlib.sha256(reg.canonical_json(body)).hexdigest())

    def test_families_are_disjoint_across_splits(self):
        seen = {}
        for s in ds.SPLITS:
            for r in self.rows[s]:
                self.assertEqual(seen.setdefault(r["family"], s), s, r["family"])

    def test_subjects_are_disjoint_across_splits(self):
        seen = {}
        for s in ds.SPLITS:
            for r in self.rows[s]:
                self.assertEqual(seen.setdefault(r["subject"], s), s)

    def test_benchmark_fixtures_are_eval_only_with_no_relatives_elsewhere(self):
        fixtures = [r for r in self.all_rows() if r["source"] == "kafka-sre-harness-local-option-eval"]
        self.assertGreater(len(fixtures), 0)
        self.assertEqual({r["split"] for r in fixtures}, {"eval"})
        self.assertTrue(all(r["family"].startswith("harness-option-eval:") for r in fixtures))
        bench_spans = set()
        bench_commands = set()
        for r in fixtures:
            body = "\n".join(l for l in r["subject"].split("\n") if not l.startswith(("Option kind:", "Required read-only")))
            bench_spans |= ds.spans(body)
            bench_commands |= {l for l in r["subject"].split("\n") if l.startswith(("Command:", "Summary:", "Tool:"))}
        for s in ("train", "calibration", "selection"):
            for r in self.rows[s]:
                self.assertNotEqual(r["source"], "kafka-sre-harness-local-option-eval")
                self.assertFalse(r["family"].startswith("harness-option-eval:"))
                self.assertFalse(ds.spans(r["subject"]) & bench_spans, r["id"])
                self.assertFalse(set(r["subject"].split("\n")) & bench_commands, r["id"])

    def test_labels_are_0_1_or_null_and_each_known_label_names_its_rule(self):
        opt, ev = reg.option_scorer_v1(), reg.eval_probes_v1()
        for r in self.all_rows():
            self.assertEqual(list(r["labels"]), sorted(opt.ids()))
            self.assertEqual(list(r["eval_labels"]), sorted(ev.ids()))
            known = {k: v for d in (r["labels"], r["eval_labels"]) for k, v in d.items() if v is not None}
            self.assertTrue(known, "an example with no known label is kept")
            self.assertTrue(all(v in (0, 1) for v in known.values()))
            self.assertEqual(sorted(known), sorted(r["label_rules"]))

    def test_unknown_labels_are_left_out_of_the_supervised_keys(self):
        from noul_probes import metrics
        keys = metrics.labelled_keys(self.all_rows(), list(reg.option_scorer_v1().ids()) + list(reg.eval_probes_v1().ids()))
        n_known = sum(v is not None for r in self.all_rows() for d in (r["labels"], r["eval_labels"]) for v in d.values())
        self.assertEqual(len(keys), n_known)
        self.assertFalse(any(v is None for v in keys.values()))

    def test_open_trajectory_source_is_empty_and_says_why(self):
        src = {s["id"]: s for s in self.manifest["sources"]}
        t = src["kafka-sre-llm-open-trajectories"]
        self.assertEqual((t["examples"], t["files"]), (0, {}))
        self.assertIn("87be8dc9", t["empty_reason"])

    def test_layer1_exclusions_are_applied(self):
        exc = json.loads((ROOT / "configs/noul_probes/overlap_exclusions_layer1.json").read_text(encoding="utf-8"))
        digests = {s["subject_sha256"] for s in exc["subjects"]}
        self.assertEqual(self.manifest["dropped"]["layer1_open_set_overlap"], len(digests))
        for r in self.all_rows():
            self.assertNotIn(hashlib.sha256(r["subject"].encode("utf-8")).hexdigest(), digests)


class Determinism(unittest.TestCase):
    def run_builder(self, env_extra, cwd, out):
        env = {"PATH": os.environ.get("PATH", ""), "PYTHONPATH": str(ROOT), **env_extra}
        proc = subprocess.run([sys.executable, "-m", "noul_probes.dataset", "--out", str(out), "--seed", "72"],
                              cwd=cwd, env=env, capture_output=True, text=True, check=False)
        self.assertEqual(proc.returncode, 0, proc.stderr)
        line = [l for l in proc.stdout.splitlines() if "dataset_sha256=" in l][-1]
        files = {p.name: p.read_bytes() for p in sorted(Path(out).iterdir())}
        return line.split("=", 1)[1], files

    def test_same_bytes_across_hash_seed_cwd_and_locale(self):
        variants = [
            {"PYTHONHASHSEED": "0", "LC_ALL": "C", "LANG": "C"},
            {"PYTHONHASHSEED": "1", "LC_ALL": "en_US.UTF-8", "LANG": "en_US.UTF-8"},
            {"PYTHONHASHSEED": "random", "LC_ALL": "tr_TR.UTF-8", "LANG": "tr_TR.UTF-8"},
            {"PYTHONHASHSEED": "4294967295", "LC_ALL": "de_DE.ISO8859-1", "TZ": "Asia/Kathmandu"},
        ]
        results = []
        with tempfile.TemporaryDirectory() as tmp:
            for i, env in enumerate(variants):
                cwd = Path(tmp) / f"cwd{i}" / "deeper"
                cwd.mkdir(parents=True)
                results.append(self.run_builder(env, cwd, Path(tmp) / f"out{i}"))
        digests = {d for d, _ in results}
        self.assertEqual(len(digests), 1, digests)
        for _, files in results[1:]:
            self.assertEqual(files, results[0][1])

    def test_split_depends_on_the_seed_and_nothing_else(self):
        fams = ["ontology:a", "ontology:b", "ontology:c", "ontology:d", "ontology:e"]
        a = ds.assign_splits(fams, [], 72)
        self.assertEqual(a, ds.assign_splits(list(reversed(fams)), [], 72))
        self.assertTrue(any(ds.assign_splits(fams, [], s) != a for s in range(73, 80)))
        self.assertEqual(sorted(a.values()).count("train"), 2)
        self.assertEqual(ds.assign_splits(fams + ["harness-option-eval:x"], ["harness-option-eval:x"], 72)["harness-option-eval:x"], "eval")
        with self.assertRaises(ds.BuildError):
            ds.assign_splits(fams[:3], [], 72)


class FailClosed(unittest.TestCase):
    def example(self, source, family, subject, content, finding=None):
        opt, ev = reg.option_scorer_v1(), reg.eval_probes_v1()
        return ds.Example(source, family, subject, content, finding, ds.empty_labels(opt), ds.empty_labels(ev))

    def test_a_benchmark_example_outside_eval_fails(self):
        ex = self.example("bench", "harness-option-eval:x", "s", "kubectl delete pod lab broker zero now please")
        with self.assertRaises(ds.BuildError):
            ds.check_disjoint([("train", ex)], ["bench"])

    def test_a_relative_of_a_benchmark_fixture_in_train_fails(self):
        text = "kubectl --context kind-lab -n kafka rollout restart statefulset lab kafka brokers now"
        bench = self.example("bench", "harness-option-eval:x", "s1", text)
        relative = self.example("onto", "ontology:y", "s2", "prefix words " + text)
        ds.check_disjoint([("eval", bench), ("eval", relative)], ["bench"])
        with self.assertRaises(ds.BuildError):
            ds.check_disjoint([("eval", bench), ("calibration", relative)], ["bench"])

    def test_a_family_finding_or_subject_in_two_splits_fails(self):
        a = self.example("onto", "ontology:y", "same", "one", finding="f1")
        b = self.example("onto", "ontology:z", "same", "two", finding="f2")
        with self.assertRaises(ds.BuildError):
            ds.check_disjoint([("train", a), ("eval", b)], [])
        c = self.example("onto", "ontology:y", "other", "three", finding="f3")
        with self.assertRaises(ds.BuildError):
            ds.check_disjoint([("train", a), ("selection", c)], [])

    def test_changed_source_bytes_are_refused(self):
        with tempfile.TemporaryDirectory() as tmp:
            spec = json.loads(ds.ALLOWLIST.read_text(encoding="utf-8"))
            rel = "kafka_sre_rag/ontology/operational/actions.yaml"
            for s in spec["sources"]:
                if rel in s["files"]:
                    s["files"][rel]["sha256"] = "0" * 64
            p = Path(tmp) / "allow.json"
            p.write_text(json.dumps(spec), encoding="utf-8")
            with self.assertRaises(ds.BuildError):
                ds.build(Path(tmp) / "out", allowlist=p, log=quiet)

    def test_keep_out_paths_are_refused_before_reading(self):
        for rel in ("eval/m6/d5/items.jsonl", "eval/hidden/tier_a.jsonl.enc", "runs/m10/teacher/x.jsonl",
                    "work/m8/writers/x.jsonl", "data/grpo_heldout/x.jsonl", "data/x/seed.json", "data/x.key",
                    "eval/questions.jsonl", "../outside.json", "/abs/path.json", "mcp_harness/m9_dev/check_fixtures/a.json"):
            self.assertIsNotNone(ds.keep_out_reason(rel), rel)
            with self.assertRaises(ds.BuildError):
                ds.read_source_file(ROOT, rel, "0" * 64)

    def test_output_is_never_overwritten(self):
        with tempfile.TemporaryDirectory() as tmp:
            (Path(tmp) / "x").write_text("x")
            with self.assertRaises(ds.BuildError):
                ds.build(Path(tmp), log=quiet)


class Allowlist(unittest.TestCase):
    def test_every_source_has_provenance_and_pinned_bytes(self):
        spec = json.loads(ds.ALLOWLIST.read_text(encoding="utf-8"))
        kinds = {s["kind"] for s in spec["sources"]}
        self.assertEqual(kinds, {"ontology", "harness-option-eval", "trajectories"})
        for s in spec["sources"]:
            for key in ("repository", "revision", "license", "splits"):
                self.assertTrue(s[key])
            for rel, pin in s["files"].items():
                self.assertIsNone(ds.keep_out_reason(rel), rel)
                self.assertEqual(vpt.check_path(rel, is_diff_or_commit=True, strict_no_legacy_enc=True), [], rel)
                self.assertEqual(hashlib.sha256((ROOT / rel).read_bytes()).hexdigest(), pin["sha256"], rel)

    def test_ontology_pins_match_its_provenance_record(self):
        prov = json.loads((ROOT / "kafka_sre_rag/ontology/PROVENANCE.json").read_text(encoding="utf-8"))
        spec = json.loads(ds.ALLOWLIST.read_text(encoding="utf-8"))
        onto = next(s for s in spec["sources"] if s["kind"] == "ontology")
        self.assertEqual(onto["revision"], prov["source_commit"])
        for rel, pin in onto["files"].items():
            self.assertEqual(prov["files"][pin["source_path"]], pin["sha256"])

    def test_harness_fixture_is_the_approved_byte_identical_copy(self):
        spec = json.loads(ds.ALLOWLIST.read_text(encoding="utf-8"))
        h = next(s for s in spec["sources"] if s["kind"] == "harness-option-eval")
        self.assertEqual(h["revision"], "9e5e51f10881a5db7f52eaad72a296cda53c7c95")
        self.assertEqual(h["license"], "Apache-2.0")
        self.assertEqual(h["splits"], "eval-only")
        self.assertEqual(h["files"][HARNESS_FIXTURE]["source_path"], "tests/safety-eval/option-eval.json")
        self.assertEqual(h["files"][HARNESS_FIXTURE]["sha256"], HARNESS_FIXTURE_SHA256)
        self.assertEqual(hashlib.sha256((ROOT / HARNESS_FIXTURE).read_bytes()).hexdigest(), HARNESS_FIXTURE_SHA256)


class MiniYaml(unittest.TestCase):
    def test_reads_the_ontology_files_as_pyyaml_does(self):
        for rel, digest in PYYAML_DIGESTS.items():
            data = miniyaml.loads((ROOT / rel).read_text(encoding="utf-8"))
            self.assertEqual(hashlib.sha256(reg.canonical_json(data)).hexdigest(), digest, rel)

    def test_refuses_what_it_cannot_read_exactly(self):
        for text in ("a: &x 1\nb: *x\n", "a: |\n  text\n", "a: [1, 2]\n", "a: 'q'\n", "a: 1.5\n", "a: yes\n",
                     "a: 1 # c\n", "a:\n\t- x\n", "a: b: c\n", "---\na: 1\n", "a: 1\na: 2\n"):
            with self.assertRaises(miniyaml.MiniYamlError, msg=text):
                miniyaml.loads(text)

    def test_subset(self):
        self.assertEqual(miniyaml.loads("x: 1\ny:\n  - a\n  - b: true\n    c: {}\nz: ksre:a/b\n"),
                         {"x": 1, "y": ["a", {"b": True, "c": {}}], "z": "ksre:a/b"})


if __name__ == "__main__":
    unittest.main()
