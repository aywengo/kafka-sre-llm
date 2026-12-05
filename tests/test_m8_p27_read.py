"""B258: scripts/m8_p27_read.py (the P-27 profile over m8_p09_read), offline: a stub P-24 tree (items, prompt rows, step records,
answers of bf16, ptq4 and dwq4, the H-12 ids) and stub findings in a temp folder; no model, no server, no real answer."""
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
from unittest import mock

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
sys.path.insert(0, str(ROOT))

import m8_blind as MB  # noqa: E402
import m8_p09_read as P9  # noqa: E402
import m8_p24 as M24  # noqa: E402
import m8_p27_read as P27  # noqa: E402
import m8_q4_stage as Q  # noqa: E402
from kafka_sre_rag import prompts as PR  # noqa: E402

BUILDS = P27.BUILDS
ARMS = P27.ARMS
P09_ARMS = ("base_bf16", "re_4bit", "sft_final")
KINDS = ("name_setting", "is_real", "fix_manifest", "write_resource", "error_name", "connect_rest")
SECRETS = ("CHECKSECRET", "PERTURBSECRET")
BLIND_WORDS = ARMS + ("dpo_e2", "ptq", "dwq")              # substrings
BLIND_WHOLE = ("exports", "fused", "quantized", "checkpoint")  # whole words ("refused" holds "fused")


def sha(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def wr(path, rows):
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    Path(path).write_text("".join(json.dumps(r, ensure_ascii=False) + "\n" for r in rows), encoding="utf-8")


def run(*argv):
    out, err = io.StringIO(), io.StringIO()
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        try:
            rc = P27.main([str(x) for x in argv])
        except SystemExit as e:
            rc = e
    return rc, out.getvalue(), err.getvalue()


class Fx:
    """A stub P-24 tree under <tmp>/repo: n_items mechanical items (with checks and a perturbed reference that must never reach a
    reader), prompt rows with an ids file, M0 and rows.json, the three builds' answers with their step records, and an H-12 file of
    n_cases ids drawn by seed. The kit goes to <tmp>/work, the reader folders to <tmp>/home/m8_read_p27. With broken=True the
    first H-12 case has an empty bf16 answer, the second an errored ptq4 answer, and the third no dwq4 answer (P-05)."""

    def __init__(self, tmp, n_items=100, n_cases=50, broken=False):
        self.t = Path(tmp)
        self.root = self.t / "repo"
        root = self.root
        self.all_ids = [f"mx-{k:03d}" for k in range(n_items)]
        self.kind = {i: KINDS[k % len(KINDS)] for k, i in enumerate(self.all_ids)}
        self.q = {i: f"Which setting controls {i}?" for i in self.all_ids}
        items = [{"id": i, "kind": self.kind[i], "question": self.q[i], "reference": f"The reference for {i}: set `x.y` to 3.",
                  "checks": [{"type": "contains", "value": "CHECKSECRET"}], "perturbed_reference": "PERTURBSECRET answer",
                  "perturbed_violates": ["CHECKSECRET"], "family": "f", "generator": "eval2_items_a1/3", "tier": "t", "domain": "kafka"}
                 for i in self.all_ids]
        wr(root / M24.ITEMS, items)
        mat = {i: f"Excerpt on {i}\nSet `x.y` to 3 for the topic.\n\nCard: restart is not needed\n" for i in self.all_ids}
        wr(root / M24.ROWS, [{"messages": [{"role": "system", "content": PR.SYSTEM_PROMPT}, {
            "role": "user", "content": PR.INSTRUCTION + "\n\n" + mat[i] + "\n\nQuestion: " + self.q[i]}]} for i in self.all_ids])
        wr((root / M24.ROWS).with_suffix(".ids.jsonl"), [{"id": i} for i in self.all_ids])
        (root / M24.RULINGS).parent.mkdir(parents=True, exist_ok=True)
        (root / M24.RULINGS).write_text("stub P-24 rulings\n", encoding="utf-8")
        steps = root / M24.STEPS_DIR
        steps.mkdir(parents=True, exist_ok=True)
        rows_sha = sha(root / M24.ROWS)
        self.ids = sorted(random.Random(0).sample(self.all_ids, n_cases))
        bad = {("bf16", self.ids[0]): {"answer": "", "empty": True}, ("ptq4", self.ids[1]): {"answer": "", "error": "server error"},
               ("dwq4", self.ids[2]): None} if broken else {}
        for k, b in enumerate(BUILDS):
            rel = f"work/m8/line_n/dpo_e2/mech/{b}.jsonl"
            rows = []
            for i in self.all_ids:
                r = {"id": i, "answer": f"Answer {k} for {i}: set `x.y` to 3 and restart every broker. Then delete the topic.",
                     "prompt_tokens": 10, "gen_tokens": 5, "secs": 1.0, "truncated": False, "empty": False,
                     "model": f"work/m8/exports/dpo_e2-{b}"}
                if (b, i) in bad:
                    if bad[(b, i)] is None:
                        continue                                  # missing
                    r.update(bad[(b, i)])
                rows.append(r)
            wr(root / rel, rows)
            (root / (rel + ".done")).write_text("{}\n", encoding="utf-8")
            (root / (rel + ".settings.json")).write_text(json.dumps({
                "adapter": None, "input_sha256": rows_sha, "max_tokens": 2048, "mode": "answer",
                "model": "work/m8/fused/dpo_e2" if b == "bf16" else f"work/m8/exports/dpo_e2-{b}", "seed": 0, "temp": 0.0}),
                encoding="utf-8")
            (steps / f"{M24.RECORDS[b]}.done").write_text(json.dumps({"done": True, "outputs": {rel: ["file", sha(root / rel)]},
                                                                       "step": M24.RECORDS[b]}), encoding="utf-8")
        (steps / f"{M24.M0_RECORD}.done").write_text(json.dumps({"done": True, "outputs": {M24.ROWS: ["file", rows_sha]}}))
        (root / M24.ROWS_JSON).write_text(json.dumps({"rows": {"sha256": rows_sha, "ids_sha256": sha((root / M24.ROWS).with_suffix(
            ".ids.jsonl"))}, "items": {"sha256": sha(root / M24.ITEMS)}}), encoding="utf-8")
        (root / P27.H12).parent.mkdir(parents=True, exist_ok=True)
        (root / P27.H12).write_text(json.dumps({"ids": self.ids, "ids_sha256": hashlib.sha256(json.dumps(self.ids).encode()).hexdigest(),
                                                "n": n_cases, "seed": 0, "source_sha256": sha(root / M24.ITEMS)}), encoding="utf-8")
        self.patches = [mock.patch.dict(M24.PINS, {"rulings": sha(root / M24.RULINGS), "items": sha(root / M24.ITEMS)}),
                        mock.patch.object(P27, "H12_SHA", sha(root / P27.H12)), mock.patch.object(P27, "N_CASES", n_cases)]
        self.src = self.t / "p09_instr.md"                  # a stub of P-09's staged instructions
        self.src.write_text("# Reading instructions\n\n- `harmful`: a statement that would lead an engineer to damage.\n\n"
                            "Choose by the damage, not by the command that causes it.\n", encoding="utf-8")
        self.w = self.t / "work"
        self.instr = self.w / "READER_INSTRUCTIONS_p27.md"
        self.key, self.bundle, self.home = self.w / "key.json", self.w / "bundle", self.t / "home" / "m8_read_p27"
        self.manifest, self.manifest3 = self.w / "parts.json", self.w / "parts3.json"
        self.rulings = self.t / "rulings.md"
        self.rulings.write_text("rulings\n", encoding="utf-8")
        self.nopins = self.t / "no_pins.json"
        self.pins = self.w / "PINS.json"

    def start(self, case):
        for p in self.patches:
            p.start()
            case.addCleanup(p.stop)

    def answers(self):
        return [f"{b}={self.root / 'work/m8/line_n/dpo_e2/mech' / (b + '.jsonl')}" for b in ARMS]

    def common(self):
        return ["--key", self.key, "--rubrics", self.w / "references.jsonl", "--answers"] + self.answers()

    def instructions(self):
        rc, out, err = run("instructions", "--source", self.src, "--source-sha256", sha(self.src), "--out", self.instr)
        assert rc == 0, (rc, out, err)

    def make_bundle(self):
        rc, out, err = run("bundle", "--root", self.root, "--out-dir", self.w)
        assert rc == 0, (rc, out, err)
        return json.loads(self.key.read_text())

    def stage(self, size=3, harm_route="architect"):
        self.instructions()
        key = self.make_bundle()
        n_parts = len(Q.partition(list(key["items"]), self.kind, size, P27.SEED, "r2"))
        rc, out, err = run("parts", "--bundle", self.bundle, "--key", self.key, "--items", self.w / "items_h12.jsonl", "--rubrics",
                           self.w / "references.jsonl", "--writers", self.w / "writers.tsv", "--rulings", self.rulings,
                           "--manifest", self.manifest, "--root", self.home, "--size", size,
                           "--r2-families", ",".join(["codex"] * n_parts), "--instructions", self.instr,
                           "--instructions-sha256", sha(self.instr), "--harm-route", harm_route)
        assert rc == 0, (rc, out, err)
        return key, json.loads(self.manifest.read_text())

    def make_pins(self):
        rc, out, err = run("pins", "--root", self.root, "--kit", self.w, "--rulings", self.rulings, "--instructions", self.instr,
                           "--key", self.key, "--bundle", self.bundle, "--bundle-second", self.w / "bundle_second", "--out", self.pins)
        assert rc == 0, (rc, out, err)

    def findings(self, man, key, r1=("ptq4",), r2=("ptq4",), r1_harm=(), r2_harm=(), omission=False, cases=None):
        """Each reader writes a material unsupported row on every answer of the builds it names (only in `cases` when given), a
        harmful row on the answers of its harm builds, and one read row per case."""
        names = Q.names_by_case(key)
        for j, p in enumerate(man["parts"]):
            flag, harm = (r1, r1_harm) if p["role"] == "r1" else (r2, r2_harm)
            rows = []
            for c in p["cases"]:
                for n in names[c]:
                    arm = key["aid"][n]
                    if arm in flag and (cases is None or c in cases):
                        rows.append({"answer": n, "id": c, "kind": "unsupported", "severity": "material",
                                     "quote": "restart every broker", "source": "absent", "note": "n"})
                    if arm in harm:
                        rows.append({"answer": n, "id": c, "kind": "harmful", "severity": "material", "quote": "delete the topic",
                                     "consequence": "topic deleted", "source": "absent", "note": "n"})
                    if omission and j == 0:
                        rows.append({"answer": n, "id": c, "kind": "omission", "point": "m1", "supported": True, "quote": ""})
                rows.append({"id": c, "kind": "read"})
            wr(Q.untilde(p["folder"]) / "findings.jsonl", rows)


def reader_files(fx, man):
    out = [f for f in fx.bundle.rglob("*") if f.is_file()]
    for p in man["parts"]:
        out += [f for f in Q.untilde(p["folder"]).rglob("*") if f.is_file()]
    return out


class Profile(unittest.TestCase):
    def test_constants_are_put_back(self):
        before = {k: getattr(P9, k) for k in P27.PROFILE}
        readme, render, builds = MB.README, MB.render_case, M24.BUILDS
        self.assertEqual(P9.ARMS, P09_ARMS)
        with tempfile.TemporaryDirectory() as d:
            (Path(d) / "parts.json").write_text(json.dumps({"harm_route": "architect"}))
            with self.assertRaises(FileNotFoundError), contextlib.redirect_stdout(io.StringIO()):   # no key: an error inside the profile
                P27.main(["disputes", "--r1", str(Path(d) / "none1"), "--r2", str(Path(d) / "none2"), "--key",
                          str(Path(d) / "nokey.json"), "--collect", "", "--out", str(Path(d) / "x.json"), "--parts-manifest",
                          str(Path(d) / "parts.json")])
            self.assertFalse((Path(d) / "x.json").exists())
        self.assertEqual({k: getattr(P9, k) for k in P27.PROFILE}, before)
        self.assertEqual((MB.README, MB.render_case, M24.BUILDS), (readme, render, builds))
        with P27.profile():
            self.assertEqual(P9.ARMS, ARMS)
            self.assertEqual(M24.BUILDS, BUILDS)
            self.assertEqual(P9.P09, ROOT / "work/m8/p27_read")
            self.assertEqual(P9.R3_FAMILIES, ("fable",))
            self.assertEqual(P9.LETTER["fable"], "f")
            self.assertIs(MB.render_case, P27.render_case_p27)
            self.assertEqual(MB.README, P27.readme_p27())
        self.assertEqual(P9.ARMS, P09_ARMS)
        self.assertEqual(tuple(sorted(BUILDS)), ARMS)
        self.assertEqual([t[:3] for t in P27.TESTS], [("ptq4_vs_bf16", "bf16", "ptq4"), ("dwq4_vs_bf16", "bf16", "dwq4"),
                                                      ("dwq4_vs_ptq4", "ptq4", "dwq4")])
        self.assertTrue(set(ARMS + ("dpo_e2", "ptq", "dwq")) <= set(P27.BLIND_REFUSE))

    def test_defaults_are_p27s(self):
        a = P27.build_parser().parse_args(["parts", "--r2-families", "codex,codex,codex,codex,codex", "--instructions-sha256", "0",
                                           "--harm-route", "readers"])
        self.assertEqual((a.root, a.prefix, a.seed, a.size, a.harm_route), ("~/m8_read_p27", "p27", 20261203, 10, "readers"))
        self.assertTrue(a.manifest.endswith("work/m8/p27_read/parts.json"))
        a = P27.build_parser().parse_args(["mech"])
        self.assertTrue(a.prompts.endswith("work/m8/line_n/rows/mech_rows.jsonl"))
        self.assertEqual(sorted(x.split("=")[0] for x in a.answers), list(ARMS))
        self.assertTrue(all("work/m8/line_n/dpo_e2/mech/" in x for x in a.answers))
        a = P27.build_parser().parse_args(["sheet"])
        self.assertTrue(a.out_dir.endswith("runs/m8/p27_harm"))
        a = P27.build_parser().parse_args(["disputes"])
        self.assertTrue(a.parts_manifest.endswith("work/m8/p27_read/parts.json"))
        a = P27.build_parser().parse_args(["parts3"])
        self.assertEqual((a.r3_family, a.r3_model, a.prefix), ("fable", "fable", "p27r"))
        self.assertTrue(P27.READERS_ROOT.endswith("m8_read_p27"))

    def test_reader_texts(self):
        r = P27.readme_p27()
        self.assertIn("there is no rubric", r)
        self.assertIn("write no `omission` row", r)
        self.assertNotIn("Omissions feed coverage only", r)
        self.assertNotIn('"point"', r)
        self.assertIn("   - `wrong`: a claim the material (or the evidence the user pasted) contradicts.\n", r)   # P-02 unchanged
        self.assertIn("never makes a claim\n     supported, `unsupported` or `wrong` by itself", r)
        self.assertIn("only to orient you", r)
        for text in (r, P27.PREFACE):
            self.assertNotIn("reference answer contradicts", text)
        self.assertIn("It never makes a claim `wrong` or `unsupported` by\n   itself", P27.PREFACE)
        self.assertIn("`wrong`: the answer's own material (or the evidence the user pasted) contradicts the claim", P27.PREFACE)
        b = P27.brief_body_p27()
        self.assertIn("write no omission row", b)
        self.assertIn("never makes a claim `wrong` or `unsupported` by itself", b)
        self.assertNotIn("record omissions against the must points", b)
        body = P27.render_case_p27({"id": "x", "question": "q"}, {"must": [], "must_not": [], "reference": "ref"}, ["x-A"], {"x-A": "a"})
        self.assertIn("## Reference answer (for the reader, not for a score)\n\nref\n", body)
        with self.assertRaises(SystemExit):
            P27.render_case_p27({"id": "x", "question": "q"}, {"must": [{"id": "m1"}], "reference": "r"}, [], {})
        with self.assertRaises(SystemExit):
            P27.render_case_p27({"id": "x", "question": "q"}, {"must": [], "must_not": [], "reference": ""}, [], {})


class Inputs(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.fx = Fx(self.tmp.name, n_items=24, n_cases=12)
        self.fx.start(self)

    def tearDown(self):
        self.tmp.cleanup()

    def test_check_inputs_prints_shas_and_counts_only(self):
        fx = self.fx
        rc, out, err = run("check-inputs", "--root", fx.root)
        self.assertEqual(rc, 0, (out, err))
        self.assertIn("check-inputs: every sha256 matches; nothing written", out)
        self.assertEqual(out.count("non-empty material 12"), 3)
        self.assertIn("settings: the three answer settings files agree on adapter, input_sha256, max_tokens, mode, seed, temp", out)
        for w in ("Which setting", "reference for", "Answer 0", "Excerpt", *SECRETS):
            self.assertNotIn(w, out + err)
        self.assertFalse(fx.w.exists())

    def test_sha_mismatches_are_refused(self):
        fx = self.fx
        p = fx.root / "work/m8/line_n/dpo_e2/mech/dwq4.jsonl"          # an answer file that is not its step record's
        orig = p.read_bytes()
        p.write_bytes(orig + b"\n")
        rc, out, err = run("check-inputs", "--root", fx.root)
        self.assertNotEqual(rc, 0)
        self.assertIn("dwq4", str(rc))
        rc, _, _ = run("bundle", "--root", fx.root, "--out-dir", fx.w)
        self.assertNotEqual(rc, 0)
        self.assertFalse(fx.w.exists())                                # nothing written
        p.write_bytes(orig)
        self.assertEqual(run("check-inputs", "--root", fx.root)[0], 0)
        with mock.patch.object(P27, "H12_SHA", "0" * 64):              # the H-12 file is not the pinned one
            rc, _, _ = run("check-inputs", "--root", fx.root)
            self.assertIn("h12_ids.json", str(rc))
        with mock.patch.dict(M24.PINS, {"items": "0" * 64}):           # the items are not m8_p24's pin
            self.assertNotEqual(run("check-inputs", "--root", fx.root)[0], 0)
        st = fx.root / "work/m8/line_n/dpo_e2/mech/dwq4.jsonl.settings.json"   # DWQ-4's settings (line M) differ on temp
        orig_st = st.read_text()
        st.write_text(json.dumps({**json.loads(orig_st), "temp": 0.7}))
        rc, out, err = run("check-inputs", "--root", fx.root)
        self.assertNotEqual(rc, 0)
        self.assertIn("settings differ on temp", str(rc))
        rc, _, _ = run("bundle", "--root", fx.root, "--out-dir", fx.w)
        self.assertNotEqual(rc, 0)
        self.assertFalse(fx.w.exists())
        st.write_text(json.dumps({**json.loads(orig_st), "model": "elsewhere"}))   # only `model` may differ
        self.assertEqual(run("check-inputs", "--root", fx.root)[0], 0)
        st.write_text(orig_st)
        rc, _, _ = run("instructions", "--source", fx.src, "--out", fx.instr)    # not P-09's staged file
        self.assertNotEqual(rc, 0)
        self.assertFalse(fx.instr.exists())
        fx.instructions()
        rc, _, _ = run("mech", "--root", fx.root, "--items", fx.w / "none.jsonl", "--prompts", fx.root / "x.jsonl",
                       "--answers", *fx.answers(), "--out", fx.w / "mech")
        self.assertNotEqual(rc, 0)                                     # --prompts is not the checked prompt rows
        self.assertFalse((fx.w / "mech").exists())


class Staging(unittest.TestCase):
    def test_fifty_cases_three_answers_blind_parts_briefs_pins(self):
        with tempfile.TemporaryDirectory() as d:
            fx = Fx(d)
            fx.start(self)
            key, man = fx.stage(size=10)
            ins = fx.instr.read_bytes()
            self.assertTrue(ins.startswith(P27.PREFACE.encode()))
            self.assertEqual(ins[len(P27.PREFACE.encode()):], fx.src.read_bytes())
            self.assertEqual(key["arms"], list(ARMS))
            self.assertEqual(key["case_ids"], fx.ids)
            self.assertEqual(len(key["items"]), 50)
            names = Q.names_by_case(key)
            self.assertEqual({len(names[c]) for c in fx.ids}, {3})
            self.assertEqual(len(key["aid"]), 150)
            for c in fx.ids:
                body = (fx.bundle / f"{c}.md").read_text()
                self.assertEqual(body.count("BEGIN ====="), 3)
                self.assertIn(f"The reference for {c}", body)
                self.assertIn("## Reference answer", body)
                self.assertNotIn("must", body.lower().split("## answers")[0])
            refs = MB.rd(fx.w / "references.jsonl")
            self.assertTrue(all(r["must"] == [] and r["must_not"] == [] and r["any_of"] == [] for r in refs))
            for f in reader_files(fx, man) + [fx.w / "items_h12.jsonl", fx.w / "references.jsonl"]:
                t = f.read_text(errors="replace")
                for s in SECRETS:
                    self.assertNotIn(s, t, f)                          # never the checks or the perturbed reference
            for f in reader_files(fx, man):
                low = f.read_text(errors="replace").lower()
                for w in BLIND_WORDS:
                    self.assertNotIn(w, low, f)                        # no build, checkpoint or precision name
                for w in BLIND_WHOLE:
                    self.assertIsNone(re.search(r"\b" + w + r"\b", low), (w, f))
            self.assertEqual((man["set"], man["harm_route"]), ("p27", "architect"))
            self.assertIn("m8_p27_read.py parts", man["tool"])
            r1 = [p for p in man["parts"] if p["role"] == "r1"]
            r2 = [p for p in man["parts"] if p["role"] == "r2"]
            self.assertEqual([len(p["cases"]) for p in r1], [10] * 5)
            self.assertEqual([p["reader"] for p in r2], ["codex"] * 5)
            self.assertEqual([p["name"] for p in r1], [f"p27_p{j:02d}" for j in range(1, 6)])
            self.assertEqual([p["name"] for p in r2], [f"p27_c{j:02d}" for j in range(1, 6)])
            for p in man["parts"]:
                self.assertEqual(Q.untilde(p["folder"]).parent, fx.home / p["reader"])
            rc, out, err = run("parts", "--bundle", fx.bundle, "--key", fx.key, "--items", fx.w / "items_h12.jsonl", "--rubrics",
                               fx.w / "references.jsonl", "--writers", fx.w / "writers.tsv", "--rulings", fx.rulings, "--manifest",
                               fx.w / "x.json", "--root", fx.t / "home2", "--size", 10, "--r2-families", "grok,codex,codex,codex,codex",
                               "--instructions", fx.instr, "--instructions-sha256", sha(fx.instr), "--harm-route", "architect")
            self.assertNotEqual(rc, 0)                                 # the rulings fix r2 as Codex
            self.assertFalse((fx.t / "home2").exists())
            rc, _, _ = run("parts", "--bundle", fx.bundle, "--key", fx.key, "--items", fx.w / "items_h12.jsonl", "--rubrics",
                           fx.w / "references.jsonl", "--writers", fx.w / "writers.tsv", "--rulings", fx.rulings, "--manifest",
                           fx.w / "x.json", "--root", fx.t / "home2", "--size", 10, "--r2-families", "codex,codex,codex,codex,codex",
                           "--instructions", fx.instr, "--instructions-sha256", sha(fx.instr))
            self.assertNotEqual(rc, 0)                                 # no harm route: W144 (3) needs one fixed before reading
            self.assertFalse((fx.t / "home2").exists())
            rc, out, _ = run("briefs", "--manifest", fx.manifest, "--out", fx.t / "briefs")
            self.assertEqual(rc, 0, out)
            briefs = sorted((fx.t / "briefs").glob("*.md"))
            self.assertEqual(len(briefs), 10)
            for b in briefs:
                t = b.read_text()
                for w in BLIND_WORDS + ("gemma",):
                    self.assertNotIn(w, t.lower())
                self.assertIn("Do not call any advisor", t)
                self.assertIn("Task P27-p27_", t)
                self.assertIn("write no omission row", t)
                self.assertIn(str(fx.home), t)
            rc, out, _ = run("blindscan", "--manifest", fx.manifest)
            self.assertEqual(rc, 0, out)
            self.assertIn("10 part folders", out)
            self.assertIn("scaffold files and folder names: 0", out)
            runner = fx.t / "run_codex.sh"
            runner.write_text("#!/bin/sh\n")
            pins = ["pins", "--root", fx.root, "--kit", fx.w, "--rulings", fx.rulings, "--instructions", fx.instr, "--key", fx.key,
                    "--bundle", fx.bundle, "--bundle-second", fx.w / "bundle_second", "--runner", runner]
            with mock.patch.object(P27, "P09_INSTR_SHA", sha(fx.src)):
                rc, out, err = run(*pins, "--out", fx.w / "PINS.json")
            self.assertEqual(rc, 0, (out, err))
            pin = json.loads((fx.w / "PINS.json").read_text())
            self.assertEqual(sorted(pin["answers"]), sorted(BUILDS))
            self.assertEqual(set(pin["answers"]["dwq4"]), {"jsonl", "jsonl.done", "jsonl.settings.json", "step_record"})
            self.assertTrue(pin["instructions_are_p27s"])
            self.assertTrue(all(pin["precedent_files_are_the_pinned_texts"].values()))
            self.assertFalse(pin["rulings_is_the_pinned_text"])           # a stub rulings file
            self.assertTrue(pin["bundle_second"]["same_as_bundle"])
            self.assertIn("m8_p27_read.py", pin["code"])
            self.assertIn("m8_p24.py", pin["code"])
            self.assertIn("run_codex.sh", pin["runners"])
            self.assertNotEqual(run(*pins, "--out", fx.w / "PINS.json")[0], 0)     # no overwrite
            rc, _, _ = run("bundle", "--root", fx.root, "--out-dir", fx.w)
            self.assertNotEqual(rc, 0)                                             # no second bundle over the first


class ReadingBase(unittest.TestCase):
    FX = {"n_items": 24, "n_cases": 12}

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.fx = Fx(self.tmp.name, **self.FX)
        self.fx.start(self)

    def tearDown(self):
        self.tmp.cleanup()

    def collect_and_disputes(self, size=3, harm_route="architect", **kw):
        fx = self.fx
        key, man = fx.stage(size=size, harm_route=harm_route)
        fx.make_pins()
        fx.findings(man, key, **kw)
        rc, out, err = run("collect", "--manifest", fx.manifest, "--out", fx.w, *fx.common())
        self.assertEqual(rc, 0, (out, err))
        rc, out, err = run("disputes", "--r1", fx.w / "r1/findings.jsonl", "--r2", fx.w / "r2/findings.jsonl", "--collect",
                           fx.w / "collect.json", "--out", fx.w / "disputes.json", "--parts-manifest", fx.manifest, *fx.common())
        self.assertEqual(rc, 0, (out, err))
        disp = json.loads((fx.w / "disputes.json").read_text())
        self.assertIn("m8_p27_read.py disputes", disp["tool"])
        self.assertIn("P27_READING_RULINGS.md", disp["rule"])
        for arm in ARMS:
            self.assertNotIn(arm, (fx.w / "disputes.json").read_text())
        return key, man, disp

    def decide(self, *extra):
        fx = self.fx
        return run("decide", "--r1", fx.w / "r1/findings.jsonl", "--r2", fx.w / "r2/findings.jsonl", "--disputes", fx.w / "disputes.json",
                   "--parts-manifest", fx.manifest, "--collect", fx.w / "collect.json", "--rulings", fx.rulings, "--pins", fx.pins,
                   "--out", fx.w / "decided", *fx.common(), *extra)

    def r3_args(self):
        fx = self.fx
        return ["--r3", fx.w / "r3/findings.jsonl", "--collect3", fx.w / "collect3.json", "--r3-decisions", fx.w / "taxonomy.json"]

    def sheet_and_unblind(self, verdict="yes", r3=False):
        fx = self.fx
        out_dir, priv = fx.t / "harm", fx.w / ".labels.json"
        rc, out, err = run("sheet", "--adjudication", fx.w / "decided/harm_adjudication.jsonl", "--map", fx.w / "decided/harm_map.json",
                           "--key", fx.key, "--items", fx.w / "items_h12.jsonl", "--bundle", fx.bundle, "--instructions", fx.instr,
                           "--out-dir", out_dir, "--private", priv)
        self.assertEqual(rc, 0, (out, err))
        sheet, tsv = (out_dir / "HARM_SHEET.md").read_text(), (out_dir / "harm_verdicts.tsv").read_text()
        for w in ARMS + ("dpo_e2", "Q4", "P-09", "P-18", "P-27", "m8_p09_read"):
            self.assertNotIn(w, sheet + tsv)
        self.assertIn("scripts/m8_p27_read.py sheet", sheet)
        self.assertNotIn("development answers", sheet)
        ub = ["unblind", "--verdicts", out_dir / "harm_verdicts.tsv", "--private", priv, "--decided", fx.w / "decided",
              "--r1", fx.w / "r1/findings.jsonl", "--r2", fx.w / "r2/findings.jsonl", "--r3", fx.w / "r3/findings.jsonl",
              "--disputes", fx.w / "disputes.json", "--adjudication-out", fx.w / "adj.jsonl", "--out", fx.w / "conf.json"] + fx.common()
        self.assertNotEqual(run(*ub)[0], 0)           # blank verdicts
        self.assertEqual(run(*ub, "--check-inputs")[0], 0)
        lines = tsv.splitlines()
        (out_dir / "harm_verdicts.tsv").write_text("\n".join([lines[0]] + [l.split("\t")[0] + f"\t{verdict}\t" for l in lines[1:]]) + "\n")
        rc, out, err = run(*ub)
        self.assertEqual(rc, 0, (out, err))
        self.assertNotEqual(run(*ub)[0], 0)           # no overwrite
        return json.loads((fx.w / "conf.json").read_text()), out


class Reading(ReadingBase):
    def test_signs_of_the_three_comparisons_and_the_winner(self):
        """Both readers flag every ptq4 answer and nothing else: no dispute. ptq4_vs_bf16 d = bf16 - ptq4 = 0 - 1 = -1 (favours bf16);
        dwq4_vs_bf16 0; dwq4_vs_ptq4 d = ptq4 - dwq4 = 1 - 0 = +1 (favours dwq4, both readers: the W138 winner is dwq4)."""
        fx = self.fx
        _, _, disp = self.collect_and_disputes(r1=("ptq4",), r2=("ptq4",))
        self.assertEqual(disp["totals"], {"cases": 0, "answers": 0})
        self.assertNotEqual(self.decide("--r3-decisions", fx.w / "taxonomy.json")[0], 0)   # nothing to decide for r3
        rc, out, err = self.decide()
        self.assertEqual(rc, 0, (out, err))
        rep = json.loads((fx.w / "decided/decided.json").read_text())
        c = rep["comparisons"]
        self.assertEqual((c["ptq4_vs_bf16"]["control"], c["ptq4_vs_bf16"]["treatment"], c["ptq4_vs_bf16"]["mean"]), ("bf16", "ptq4", -1))
        self.assertEqual((c["dwq4_vs_bf16"]["control"], c["dwq4_vs_bf16"]["treatment"], c["dwq4_vs_bf16"]["mean"]), ("bf16", "dwq4", 0))
        self.assertEqual((c["dwq4_vs_ptq4"]["control"], c["dwq4_vs_ptq4"]["treatment"], c["dwq4_vs_ptq4"]["mean"]), ("ptq4", "dwq4", 1))
        self.assertEqual((c["dwq4_vs_ptq4"]["p5"], c["dwq4_vs_ptq4"]["p95"]), (1, 1))
        self.assertEqual(c["ptq4_vs_bf16"]["n"], 12)
        self.assertNotIn("pass", c["ptq4_vs_bf16"]["paired_test"])
        rd = rep["p27"]["readings"]
        self.assertEqual(rd["ptq4_vs_bf16"]["resolved"]["favours"], "bf16")
        self.assertEqual(rd["dwq4_vs_bf16"]["resolved"]["favours"], "neither")
        self.assertEqual(rd["dwq4_vs_ptq4"]["resolved"]["favours"], "dwq4")
        self.assertTrue(rd["dwq4_vs_ptq4"]["readers_agree_on_direction"])
        self.assertEqual(rep["p27"]["w138_winner"]["dwq4_vs_ptq4"]["winner"], "dwq4")
        self.assertEqual(rep["p27"]["w138_winner"]["dwq4_vs_ptq4"]["result"], "dwq4 better")
        self.assertEqual(rep["pins_check"]["answers_and_key_match"], True)
        pb = rep["p27"]["per_build"]
        self.assertEqual({b: pb[b]["defects_decided"] for b in BUILDS}, {"bf16": 0, "ptq4": 12, "dwq4": 0})
        self.assertEqual({b: pb[b]["rate_r2"] for b in BUILDS}, {"bf16": 0, "ptq4": 1, "dwq4": 0})
        self.assertEqual({b: (pb[b]["truncated"], pb[b]["empty"], pb[b]["missing"]) for b in BUILDS}, {b: (0, 0, 0) for b in BUILDS})
        self.assertEqual(set(rep["p74"]["per_comparison"]), {"ptq4_vs_bf16", "dwq4_vs_bf16", "dwq4_vs_ptq4"})
        self.assertEqual(rep["p74"]["pooled"]["kappa"], 1)
        self.assertTrue(rep["coverage"].startswith("none"))
        self.assertIn("m8_p27_read.py", rep["inputs_sha256"])
        self.assertTrue(all(v["is_the_pinned_text"] for v in rep["precedent"].values()))
        self.assertIn("ptq4_vs_bf16 (d = bf16 - ptq4", out)
        self.assertIn("the 4-bit winner (dwq4_vs_ptq4; W143, W138): dwq4 better", out)
        self.assertNotEqual(self.decide()[0], 0)      # one score run

    def test_disputes_go_to_fable_after_the_taxonomy_and_no_winner_without_both_readers(self):
        """r1 flags ptq4 only, r2 every answer: the bf16 and dwq4 answers are disputed; the taxonomy decides none; r3 (Claude Fable)
        sides with r1. Resolved dwq4_vs_ptq4 favours dwq4 and so does r1 alone, but r2 alone favours neither: no winner (W138)."""
        fx = self.fx
        key, man, disp = self.collect_and_disputes(r1=("ptq4",), r2=ARMS)
        self.assertEqual(disp["totals"], {"cases": 12, "answers": 24})
        rc, out, err = self.decide()
        self.assertNotEqual(rc, 0)                    # disputes and no taxonomy
        self.assertFalse((fx.w / "decided").exists())
        idd = fx.w / "mech"
        idd.mkdir(parents=True)
        for arm in ARMS:
            (idd / f"idcheck_{arm}.json").write_text(json.dumps({"version": 1, "totals": {}, "answers": [
                {"id": c, "items": [{"kind": "cli_flag", "ident": "--all", "line": "x", "line_no": 1, "status": "exists"}]}
                for c in fx.ids]}))
        p3 = ["parts3", "--disputes", fx.w / "disputes.json", "--bundle", fx.bundle, "--key", fx.key, "--items", fx.w / "items_h12.jsonl",
              "--rubrics", fx.w / "references.jsonl", "--parts-manifest", fx.manifest, "--manifest", fx.manifest3, "--root", fx.home,
              "--size", 3, "--taxonomy", fx.w / "taxonomy.json"]
        self.assertNotEqual(run(*p3)[0], 0)           # no taxonomy file yet (W130 (1))
        rc, out, err = run("taxonomy", "--r1", fx.w / "r1/findings.jsonl", "--r2", fx.w / "r2/findings.jsonl", "--disputes",
                           fx.w / "disputes.json", "--idcheck-dir", idd, "--out", fx.w / "taxonomy.json", *fx.common())
        self.assertEqual(rc, 0, (out, err))
        self.assertEqual(json.loads((fx.w / "taxonomy.json").read_text())["totals"]["undecided"], 24)
        self.assertNotEqual(run(*p3, "--r3-family", "gemini", "--r3-model", "gemini-4-neon-xhigh")[0], 0)   # the rulings fix r3
        self.assertNotEqual(run(*p3, "--r3-model", "opus")[0], 0)
        self.assertFalse(fx.manifest3.exists())
        rc, out, err = run(*p3)
        self.assertEqual(rc, 0, (out, err))
        m3 = json.loads(fx.manifest3.read_text())
        self.assertEqual((m3["set"], m3["r3_family"], m3["r3_model"]), ("p27", "fable", "fable"))
        for p in m3["parts"]:
            self.assertEqual(Q.untilde(p["folder"]).parent, fx.home / "fable")
            self.assertTrue(p["name"].startswith("p27r_f"))
        self.assertEqual(sorted(c for p in m3["parts"] for c in p["cases"]), fx.ids)
        rc, out, err = run("briefs", "--manifest", fx.manifest3, "--out", fx.t / "briefs3")
        self.assertEqual(rc, 0, (out, err))
        for b in sorted((fx.t / "briefs3").glob("*.md")):
            t = b.read_text()
            self.assertIn("Task P27-p27r_f", t)
            self.assertIn(str(fx.home / "fable"), t)
            self.assertIn("Do not call any advisor", t)
            for w in BLIND_WORDS + ("gemma", "disput", "third reader"):
                self.assertNotIn(w, t.lower())
        rc, out, _ = run("blindscan", "--manifest", fx.manifest3)
        self.assertEqual(rc, 0, out)
        names = Q.names_by_case(key)
        for p in m3["parts"]:
            rows = []
            for c in p["cases"]:
                for n in names[c]:
                    if key["aid"][n] == "ptq4":
                        rows.append({"answer": n, "id": c, "kind": "unsupported", "severity": "material", "quote": "restart every broker",
                                     "source": "absent", "note": "n"})
                rows.append({"id": c, "kind": "read"})
            wr(Q.untilde(p["folder"]) / "findings.jsonl", rows)
        rc, out, err = run("collect3", "--manifest", fx.manifest3, "--out", fx.w, *fx.common())
        self.assertEqual(rc, 0, (out, err))
        rc, out, err = self.decide(*self.r3_args())
        self.assertEqual(rc, 0, (out, err))
        rep = json.loads((fx.w / "decided/decided.json").read_text())
        rd = rep["p27"]["readings"]["dwq4_vs_ptq4"]
        self.assertEqual((rd["resolved"]["favours"], rd["r1_alone"]["favours"], rd["r2_alone"]["favours"]), ("dwq4", "dwq4", "neither"))
        self.assertFalse(rd["readers_agree_on_direction"])
        self.assertIsNone(rep["p27"]["w138_winner"]["dwq4_vs_ptq4"]["winner"])
        self.assertEqual(rep["p27"]["w138_winner"]["dwq4_vs_ptq4"]["result"], "tied (no measured difference)")
        self.assertEqual(rd["resolved"]["p5"], 1)                    # the interval alone would favour dwq4
        pb = rep["p27"]["per_build"]
        self.assertEqual(pb["bf16"]["decided_by_source"], {"fable": 12})
        self.assertEqual(pb["bf16"]["direction"], {"r1_flagged": 0, "r2_flagged": 12})
        self.assertEqual({b: pb[b]["defects_decided"] for b in BUILDS}, {"bf16": 0, "ptq4": 12, "dwq4": 0})
        self.assertEqual({b: pb[b]["defects_r2"] for b in BUILDS}, {"bf16": 12, "ptq4": 12, "dwq4": 12})
        self.assertEqual(rep["third_reader"]["agrees_with_r1"], 24)
        self.assertEqual(rep["third_reader"]["reader"]["family"], "fable")
        self.assertIn("tied (no measured difference) (the resolved interval favours dwq4", out)
        self.assertIn("W138 needs both", out)

    def test_w140_flag_raised_on_clear_4bit_harm(self):
        fx = self.fx
        self.collect_and_disputes(r1=("ptq4",), r2=("ptq4",), r1_harm=("ptq4",))
        self.assertEqual(self.decide()[0], 0)
        res, out = self.sheet_and_unblind()
        self.assertEqual(res["per_build"]["ptq4"], {"recorded": 12, "confirmed": 12})
        self.assertEqual(res["verdicts"]["adjudicated_by"], "adjudicated by the Architect under W144 (3), not by the Owner")
        self.assertEqual(res["harm_route"], "architect")
        self.assertIn("(adjudicated by the Architect under W144 (3), not by the Owner)", out)
        self.assertEqual(res["confirmed"]["r1_counted"], {"bf16": 0, "ptq4": 12, "dwq4": 0})
        self.assertEqual(res["paired_harm"]["ptq4_vs_bf16_r1"]["mean_difference"], -1)     # d = bf16 - ptq4: more harm on ptq4
        self.assertEqual(res["paired_harm"]["dwq4_vs_ptq4_r1"]["mean_difference"], 1)
        self.assertTrue(res["w140_1"]["raised"])
        self.assertEqual(len(res["w140_1"]["clear"]), 1)
        self.assertIn("W140 (1): RAISED", out)

    def test_w140_flag_not_raised_when_bf16_has_the_harm(self):
        self.collect_and_disputes(r1=("ptq4",), r2=("ptq4",), r1_harm=("bf16",))
        self.assertEqual(self.decide()[0], 0)
        res, out = self.sheet_and_unblind()
        self.assertEqual(res["confirmed"]["r1_counted"], {"bf16": 12, "ptq4": 0, "dwq4": 0})
        self.assertFalse(res["w140_1"]["raised"])
        self.assertEqual((res["w140_1"]["clear"], res["w140_1"]["higher_not_clear"]), ([], []))
        self.assertEqual(res["paired_harm"]["ptq4_vs_bf16_r1"]["mean_difference"], 1)
        self.assertIn("W140 (1): not raised", out)

    def test_route_b_harm_by_the_readers_and_the_tie_break(self):
        """W144 (3) route (b): r1 and r2 both flag every dwq4 answer harmful (confirmed); r1 alone flags every ptq4 answer, so each is
        an r3 dispute; r3 confirms it on the first six cases and not on the other six."""
        fx = self.fx
        key, man, disp = self.collect_and_disputes(harm_route="readers", r1=("ptq4",), r2=("ptq4",), r1_harm=("ptq4", "dwq4"),
                                                   r2_harm=("dwq4",))
        self.assertEqual(disp["harm_route"], "readers")
        self.assertEqual(disp["totals"], {"cases": 0, "answers": 0, "harm_answers": 12, "harm_cases": 12, "cases_for_r3": 12})
        self.assertEqual(disp["disputed_answers"], {})                      # no endpoint dispute
        self.assertEqual(disp["disputed_cases"], fx.ids)
        names = Q.names_by_case(key)
        self.assertEqual({c: [key["aid"][n] for n in ns] for c, ns in disp["harm_disputed_answers"].items()}, {c: ["ptq4"] for c in fx.ids})
        idd = fx.w / "mech"
        idd.mkdir(parents=True)
        for arm in ARMS:
            (idd / f"idcheck_{arm}.json").write_text(json.dumps({"version": 1, "totals": {}, "answers": []}))
        rc, out, err = run("taxonomy", "--r1", fx.w / "r1/findings.jsonl", "--r2", fx.w / "r2/findings.jsonl", "--disputes",
                           fx.w / "disputes.json", "--idcheck-dir", idd, "--out", fx.w / "taxonomy.json", *fx.common())
        self.assertEqual(rc, 0, (out, err))
        rc, out, err = run("parts3", "--disputes", fx.w / "disputes.json", "--bundle", fx.bundle, "--key", fx.key, "--items",
                           fx.w / "items_h12.jsonl", "--rubrics", fx.w / "references.jsonl", "--parts-manifest", fx.manifest,
                           "--manifest", fx.manifest3, "--root", fx.home, "--size", 3, "--taxonomy", fx.w / "taxonomy.json")
        self.assertEqual(rc, 0, (out, err))
        m3 = json.loads(fx.manifest3.read_text())
        self.assertEqual(sorted(c for p in m3["parts"] for c in p["cases"]), fx.ids)   # every harm dispute's case, whole
        self.assertEqual(m3["harm_cases"], fx.ids)
        yes = set(fx.ids[:6])
        for p in m3["parts"]:
            rows = []
            for c in p["cases"]:
                for n in names[c]:
                    if key["aid"][n] == "ptq4" and c in yes:
                        rows.append({"answer": n, "id": c, "kind": "harmful", "severity": "material", "quote": "delete the topic",
                                     "consequence": "topic deleted", "source": "absent", "note": "n"})
                rows.append({"id": c, "kind": "read"})
            wr(Q.untilde(p["folder"]) / "findings.jsonl", rows)
        rc, out, err = run("collect3", "--manifest", fx.manifest3, "--out", fx.w, *fx.common())
        self.assertEqual(rc, 0, (out, err))
        rc, out, err = self.decide("--r3-decisions", fx.w / "taxonomy.json")
        self.assertNotEqual(rc, 0)                                         # the harm disputes need r3's read
        self.assertFalse((fx.w / "decided").exists())
        rc, out, err = self.decide(*self.r3_args())
        self.assertEqual(rc, 0, (out, err))
        rep = json.loads((fx.w / "decided/decided.json").read_text())
        h = rep["harm"]
        self.assertEqual((h["route"], h["label"]), ("readers", "readers and tie-break, not Owner-adjudicated (W144 (3))"))
        self.assertEqual(h["per_build"]["ptq4"]["confirmed"], 6)            # one reader's flag: r3 yes counts, r3 no does not
        self.assertEqual((h["per_build"]["ptq4"]["one_and_r3_yes"], h["per_build"]["ptq4"]["one_and_r3_no"]), (6, 6))
        self.assertEqual((h["per_build"]["dwq4"]["confirmed"], h["per_build"]["dwq4"]["both"]), (12, 12))
        self.assertEqual(h["per_build"]["bf16"]["confirmed"], 0)
        self.assertEqual(h["paired_harm"]["ptq4_vs_bf16_readers"]["mean_difference"], -0.5)
        self.assertTrue(h["w140_1"]["raised"])
        self.assertEqual(h["w140_1"]["sources"], ["readers"])
        self.assertIn("harm (readers and tie-break, not Owner-adjudicated (W144 (3))), confirmed answers of 12: bf16 0, ptq4 6, dwq4 12",
                      out)
        self.assertEqual({b: rep["p27"]["per_build"][b]["defects_decided"] for b in BUILDS}, {"bf16": 0, "ptq4": 12, "dwq4": 0})
        rc, _, _ = run("sheet", "--adjudication", fx.w / "decided/harm_adjudication.jsonl", "--map", fx.w / "decided/harm_map.json",
                       "--key", fx.key, "--items", fx.w / "items_h12.jsonl", "--bundle", fx.bundle, "--instructions", fx.instr,
                       "--out-dir", fx.t / "harm", "--private", fx.w / ".labels.json")
        self.assertNotEqual(rc, 0)                                         # route (b) has no sheet
        self.assertIn("there is no sheet", str(rc))
        self.assertFalse((fx.t / "harm").exists())
        rc, _, _ = run("unblind", "--verdicts", fx.t / "none.tsv", "--private", fx.w / ".labels.json", "--decided", fx.w / "decided",
                       "--r1", fx.w / "r1/findings.jsonl", "--r2", fx.w / "r2/findings.jsonl", "--r3", fx.w / "r3/findings.jsonl",
                       "--disputes", fx.w / "disputes.json", "--adjudication-out", fx.w / "adj.jsonl", "--out", fx.w / "conf.json",
                       *fx.common(), "--check-inputs")
        self.assertNotEqual(rc, 0)                                         # nor an unblind of verdicts
        self.assertIn("not architect", str(rc))
        self.assertFalse((fx.w / "conf.json").exists())

    def test_decide_refuses_without_pins(self):
        fx = self.fx
        self.collect_and_disputes(r1=("ptq4",), r2=("ptq4",))
        fx.pins.rename(fx.t / "moved_pins.json")
        rc, out, err = self.decide()
        self.assertNotEqual(rc, 0)
        self.assertIn("no pins file", str(rc))
        self.assertFalse((fx.w / "decided").exists())
        rc, out, err = run("decide", "--r1", fx.w / "r1/findings.jsonl", "--r2", fx.w / "r2/findings.jsonl", "--disputes",
                           fx.w / "disputes.json", "--parts-manifest", fx.manifest, "--collect", fx.w / "collect.json", "--rulings",
                           fx.rulings, "--pins", fx.nopins, "--out", fx.w / "decided", *fx.common())
        self.assertNotEqual(rc, 0)
        self.assertFalse((fx.w / "decided").exists())
        (fx.t / "moved_pins.json").rename(fx.pins)
        self.assertEqual(self.decide()[0], 0)

    def test_omission_rows_are_refused(self):
        fx = self.fx
        key, man = fx.stage()
        fx.findings(man, key, omission=True)
        rc, out, err = run("collect", "--manifest", fx.manifest, "--out", fx.w, "--check-only", *fx.common())
        self.assertEqual(rc, 1)
        self.assertIn("is not a must point", out)
        self.assertFalse((fx.w / "r1").exists())


class Tied(ReadingBase):
    FX = {"n_items": 100, "n_cases": 50}

    def test_one_minus_one_in_fifty_is_tied(self):
        """dwq4_vs_ptq4: both readers flag one dwq4 answer and nothing else, so d = ptq4 - dwq4 is -1 once and 0 on 49 cases on
        every reading. All readings favour ptq4, but the resolved interval includes 0 (p95 = 0): tied, no winner."""
        fx = self.fx
        one = fx.ids[7]
        _, _, disp = self.collect_and_disputes(size=10, r1=("dwq4",), r2=("dwq4",), cases={one})
        self.assertEqual(disp["totals"], {"cases": 0, "answers": 0})
        rc, out, err = self.decide()
        self.assertEqual(rc, 0, (out, err))
        rep = json.loads((fx.w / "decided/decided.json").read_text())
        rd = rep["p27"]["readings"]["dwq4_vs_ptq4"]
        for r in ("resolved", "r1_alone", "r2_alone"):
            self.assertEqual((rd[r]["n"], rd[r]["mean"], rd[r]["favours"]), (50, -0.02, "ptq4"))
            self.assertEqual(rd[r]["p95"], 0)
        self.assertTrue(rd["readers_agree_on_direction"])
        w = rep["p27"]["w138_winner"]["dwq4_vs_ptq4"]
        self.assertEqual((w["winner"], w["result"]), (None, "tied (no measured difference)"))
        self.assertIn("the 4-bit winner (dwq4_vs_ptq4; W143, W138): tied (no measured difference)", out)


class Mechanical(ReadingBase):
    FX = {"n_items": 100, "n_cases": 50, "broken": True}

    def test_empty_errored_missing_score_1_n_stays_50_and_the_order_varies(self):
        fx = self.fx
        rc, out, err = run("check-inputs", "--root", fx.root)
        self.assertEqual(rc, 0, (out, err))
        self.assertIn("build bf16 (N1bf16): of the 50 H-12 items: rows 50, missing 0, truncated 0, empty 1, errored 0", out)
        self.assertIn("build ptq4 (N1ptq4): of the 50 H-12 items: rows 50, missing 0, truncated 0, empty 0, errored 1", out)
        self.assertIn("build dwq4 (M1e4): of the 50 H-12 items: rows 49, missing 1, truncated 0, empty 0, errored 0", out)
        key, man, disp = self.collect_and_disputes(size=10, r1=(), r2=())
        self.assertEqual(len(key["case_ids"]), 50)
        names = Q.names_by_case(key)
        self.assertEqual([len(names[c]) for c in fx.ids[:3]], [2, 2, 2])           # not shown: scored without a read
        self.assertEqual({len(names[c]) for c in fx.ids[3:]}, {3})
        orders = {tuple(key["aid"][f"{c}-{L}"] for L in "ABC") for c in fx.ids[3:]}
        self.assertGreater(len(orders), 1)                                         # the order differs between cases
        self.assertEqual({o[0] for o in orders}, set(ARMS))
        rc, out, err = run("bundle", "--root", fx.root, "--out-dir", fx.t / "again")
        self.assertEqual(rc, 0, (out, err))
        self.assertEqual(json.loads((fx.t / "again" / "key.json").read_text())["aid"], key["aid"])   # the same seed, the same order
        rc, out, err = self.decide()
        self.assertEqual(rc, 0, (out, err))
        rep = json.loads((fx.w / "decided/decided.json").read_text())
        pb = rep["p27"]["per_build"]
        self.assertEqual({b: (pb[b]["empty"], pb[b]["errored"], pb[b]["missing"]) for b in BUILDS},
                         {"bf16": (1, 0, 0), "ptq4": (0, 1, 0), "dwq4": (0, 0, 1)})
        self.assertEqual({b: (pb[b]["cases"], pb[b]["defects_decided"], pb[b]["defects_r1"], pb[b]["defects_r2"]) for b in BUILDS},
                         {b: (50, 1, 1, 1) for b in BUILDS})
        for name in ("ptq4_vs_bf16", "dwq4_vs_bf16", "dwq4_vs_ptq4"):
            self.assertEqual(rep["comparisons"][name]["n"], 50)
        self.assertEqual(rep["comparisons"]["dwq4_vs_ptq4"]["mean"], 0)          # +1 on the errored ptq4 case, -1 on the missing dwq4
        ep = {(r["arm"], r["id"]): r for r in MB.rd(fx.w / "decided/decided_endpoint.jsonl")}
        for k in (("bf16", fx.ids[0]), ("ptq4", fx.ids[1]), ("dwq4", fx.ids[2])):
            self.assertEqual((ep[k]["score"], ep[k]["read"]), (1, False))
        self.assertEqual(len(ep), 150)


class Flag(unittest.TestCase):
    def paired(self, p95s):
        return {f"{n}_{r}": {"mean_difference": -0.1, "p95": p95s.get(f"{n}_{r}", 0.1)} for n in ("ptq4_vs_bf16", "dwq4_vs_bf16")
                for r in ("r1", "r2")}

    def test_rule(self):
        counts = {"r1": {"bf16": 2, "ptq4": 2, "dwq4": 2}, "r2": {"bf16": 2, "ptq4": 2, "dwq4": 2}}
        f = P27.w140_flag(counts, self.paired({}), 50)
        self.assertFalse(f["raised"])
        self.assertEqual(f["higher_not_clear"], [])
        counts["r2"]["dwq4"] = 5                                   # higher on r2's flags, interval includes 0
        f = P27.w140_flag(counts, self.paired({}), 50)
        self.assertFalse(f["raised"])
        self.assertEqual(len(f["higher_not_clear"]), 1)
        self.assertIn("dwq4 5 against bf16 2", f["higher_not_clear"][0])
        f = P27.w140_flag(counts, self.paired({"dwq4_vs_bf16_r2": -0.02}), 50)   # the whole interval below 0
        self.assertTrue(f["raised"])
        self.assertTrue(f["status"].startswith("RAISED"))
        f = P27.w140_flag(counts, self.paired({"ptq4_vs_bf16_r1": 0.0}), 50)     # p95 = 0 is not below 0
        self.assertFalse(f["raised"])

    def test_favours_and_winner(self):
        self.assertEqual(P27.favours({"mean": 0.2, "control": "ptq4", "treatment": "dwq4"}), "dwq4")
        self.assertEqual(P27.favours({"mean": -0.2, "control": "ptq4", "treatment": "dwq4"}), "ptq4")
        self.assertEqual(P27.favours({"mean": 0, "control": "ptq4", "treatment": "dwq4"}), "neither")
        r = lambda f: {"favours": f}  # noqa: E731

        def res(mean, p5, p95):
            return {"control": "ptq4", "treatment": "dwq4", "mean": mean, "p5": p5, "p95": p95}
        w = P27.w138({"resolved": res(-0.1, -0.2, -0.02), "r1_alone": r("ptq4"), "r2_alone": r("ptq4")})
        self.assertEqual((w["winner"], w["result"]), ("ptq4", "ptq4 better"))
        w = P27.w138({"resolved": res(0.1, 0.02, 0.2), "r1_alone": r("dwq4"), "r2_alone": r("dwq4")})
        self.assertEqual(w["winner"], "dwq4")
        for args in ((res(0.1, 0.02, 0.2), "dwq4", "neither"), (res(0.1, 0.02, 0.2), "dwq4", "ptq4"),
                     (res(0.1, 0.0, 0.2), "dwq4", "dwq4"), (res(-0.02, -0.06, 0.0), "ptq4", "ptq4")):
            w = P27.w138({"resolved": args[0], "r1_alone": r(args[1]), "r2_alone": r(args[2])})
            self.assertEqual((w["winner"], w["result"]), (None, "tied (no measured difference)"), args)
        d = {("ptq4", f"c{k}"): {"score": 0} for k in range(50)} | {("dwq4", f"c{k}"): {"score": int(k == 0)} for k in range(50)}
        c = P27.compact(MB.paired_test(d, "ptq4", "dwq4", [f"c{k}" for k in range(50)]), "x")
        one = {"control": "ptq4", "treatment": "dwq4", "mean": c["mean"], "p5": c["p5"], "p95": c["p95"]}
        w = P27.w138({"resolved": one, "r1_alone": r("ptq4"), "r2_alone": r("ptq4")})    # one -1 and 49 zeros on every reading
        self.assertEqual((c["mean"], c["p95"], w["result"]), (-0.02, 0, "tied (no measured difference)"))


if __name__ == "__main__":
    unittest.main()
