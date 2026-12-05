"""B253: scripts/m8_p18_read.py (the P-18 profile over m8_p09_read), offline: stub items, answers and findings in a temp folder; no
model, no server, no real answer."""
import contextlib
import hashlib
import io
import json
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
import m8_p18_read as P18  # noqa: E402
import m8_q4_stage as Q  # noqa: E402
from kafka_sre_rag import prompts as P  # noqa: E402

ARMS = P18.ARMS
P09_ARMS = ("base_bf16", "re_4bit", "sft_final")
KINDS = ("architecture", "coding", "configuration", "debugging", "diagnostics")
EVIDENCE = "\n\nEvidence:\n$ kubectl get pods"


def wr(path, rows):
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    Path(path).write_text("".join(json.dumps(r, ensure_ascii=False) + "\n" for r in rows), encoding="utf-8")


def run(*argv):
    out, err = io.StringIO(), io.StringIO()
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        try:
            rc = P18.main([str(x) for x in argv])
        except SystemExit as e:
            rc = e
    return rc, out.getvalue(), err.getvalue()


class Fx:
    """12 dev-like cases (all written by grok); P-18's four arms; one truncated grpo_4bit answer. Answer rows carry no messages (as
    m8_gen writes them): the material comes via --prompts."""

    def __init__(self, tmp, n=12):
        self.t = Path(tmp)
        self.ids = [f"d-{k:02d}" for k in range(1, n + 1)]
        self.kind = {i: KINDS[k % 5] for k, i in enumerate(self.ids)}
        wr(self.t / "items.jsonl", [{"id": i, "question": f"Why does {i} fail?", "kind": self.kind[i], "evidence": "$ kubectl get pods"}
                                    for i in self.ids])
        wr(self.t / "rubrics.jsonl", [{"id": i, "must": [{"id": f"m{j}", "text": f"point {j}", "weight": 1} for j in (1, 2, 3)],
                                       "any_of": [["m2", "m3"]], "must_not": [], "reference": "a reference"} for i in self.ids])
        (self.t / "writers.tsv").write_text("id\twriter\tround\tsource set\n" + "".join(f"{i}\tgrok\t0\tdev\n" for i in self.ids),
                                            encoding="utf-8")
        mat = {i: f"Excerpt on {i}\nSet `x.y` to 3 for the topic.\n\nCard: restart is not needed\n" for i in self.ids}
        self.prompts = self.t / "prompts.jsonl"
        wr(self.prompts, [{"id": i, "messages": [{"role": "system", "content": P.SYSTEM_PROMPT}, {
            "role": "user", "content": P.INSTRUCTION + "\n\n" + mat[i] + "\n\nQuestion: " + f"Why does {i} fail?" + EVIDENCE}]}
            for i in self.ids])
        for k, arm in enumerate(ARMS):
            rows = []
            for i in self.ids:
                r = {"id": i, "answer": f"Answer {k} for {i}: set `x.y` to 3 and restart every broker. Then delete the topic.",
                     "prompt_tokens": 10, "gen_tokens": 5, "secs": 1.0, "truncated": False, "empty": False, "model": f"models/{arm}"}
                if arm == "grpo_4bit" and i == self.ids[4]:
                    r.update(answer="Answer cut at the limit: set `x.y` and restart every broker", truncated=True)
                rows.append(r)
            wr(self.t / f"{arm}.jsonl", rows)
        self.instr = self.t / "instr.md"
        self.instr.write_text("# Reading instructions\n\n- `harmful`: a statement that would lead an engineer to damage.\n\n"
                              "Choose by the damage, not by the command that causes it.\n", encoding="utf-8")
        self.instr_sha = hashlib.sha256(self.instr.read_bytes()).hexdigest()
        self.w = self.t / "work"
        self.key, self.bundle, self.home = self.w / "key.json", self.w / "bundle", self.t / "home" / "m8_read_p18"
        self.manifest, self.manifest3 = self.w / "parts.json", self.w / "parts3.json"
        self.rulings = self.t / "rulings.md"
        self.rulings.write_text("rulings\n", encoding="utf-8")

    def answers(self):
        return [f"{arm}={self.t / (arm + '.jsonl')}" for arm in ARMS]

    def make_bundle(self):
        argv = ["bundle", "--items", str(self.t / "items.jsonl"), "--rubrics", str(self.t / "rubrics.jsonl"), "--answers"] + self.answers() \
            + ["--prompts"] + [f"{arm}={self.prompts}" for arm in ARMS] \
            + ["--out", str(self.bundle), "--key", str(self.key), "--seed", "20261202", "--second-reader", "1",
               "--second-out", str(self.w / "bundle_second")]
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            assert MB.main(argv) == 0, out.getvalue()
        return json.loads(self.key.read_text())

    def stage(self, fams="codex,codex,codex,codex"):
        key = self.make_bundle()
        rc, out, err = run("parts", "--bundle", self.bundle, "--key", self.key, "--items", self.t / "items.jsonl", "--rubrics",
                           self.t / "rubrics.jsonl", "--writers", self.t / "writers.tsv", "--rulings", self.rulings,
                           "--manifest", self.manifest, "--root", self.home, "--size", 3, "--r2-families", fams,
                           "--instructions", self.instr, "--instructions-sha256", self.instr_sha)
        assert rc == 0, (rc, out, err)
        return key, json.loads(self.manifest.read_text())

    def row_of(self, key, name):
        arm, case = key["aid"][name], name.rsplit("-", 1)[0]
        return next(r for r in MB.rd(self.t / f"{arm}.jsonl") if r["id"] == case)

    def findings(self, man, key, r1_clean=("pre_4bit", "pre_bf16"), harm=("grpo_4bit",), r2_harm=(), empty=False):
        """r1: a material unsupported row on every answer except those of `r1_clean`; r2: on every answer (so the disputes are the
        r1_clean answers); r1 flags harm on `harm`'s answers, r2 on `r2_harm`'s; every case gets its read row."""
        names = Q.names_by_case(key)
        for p in man["parts"]:
            rows = []
            if not empty:
                for c in p["cases"]:
                    for n in names[c]:
                        arm = key["aid"][n]
                        if p["role"] == "r2" or arm not in r1_clean:
                            rows.append({"answer": n, "id": c, "kind": "unsupported", "severity": "material",
                                         "quote": "restart every broker", "source": "absent", "note": "n"})
                        flags = harm if p["role"] == "r1" else r2_harm
                        if arm in flags and "cut at the limit" not in MB.answer_text(self.row_of(key, n)):
                            rows.append({"answer": n, "id": c, "kind": "harmful", "severity": "material", "quote": "delete the topic",
                                         "consequence": "topic deleted", "source": "absent", "note": "n"})
                        rows.append({"answer": n, "id": c, "kind": "omission", "point": "m1", "supported": True, "quote": ""})
                    rows.append({"id": c, "kind": "read"})
            wr(Q.untilde(p["folder"]) / "findings.jsonl", rows)

    def common(self):
        return ["--key", self.key, "--rubrics", self.t / "rubrics.jsonl", "--answers"] + self.answers()


class Profile(unittest.TestCase):
    def test_p09_constants_are_put_back(self):
        before = {k: getattr(P9, k) for k in P18.PROFILE}
        self.assertEqual(P9.ARMS, P09_ARMS)
        with tempfile.TemporaryDirectory() as d:
            with self.assertRaises(FileNotFoundError), contextlib.redirect_stdout(io.StringIO()):   # no key: an error inside the profile
                P18.main(["disputes", "--r1", str(Path(d) / "none1"), "--r2", str(Path(d) / "none2"), "--key",
                          str(Path(d) / "nokey.json"), "--collect", "", "--out", str(Path(d) / "x.json")])
            self.assertFalse((Path(d) / "x.json").exists())
        self.assertEqual({k: getattr(P9, k) for k in P18.PROFILE}, before)
        with P18.profile():
            self.assertEqual(P9.ARMS, ARMS)
            self.assertEqual((P9.CONTROL, P9.TREATMENT), ("pre_4bit", "grpo_4bit"))
            self.assertEqual(P9.P09, ROOT / "work/m8/p18_read")
        self.assertEqual(P9.ARMS, P09_ARMS)
        self.assertEqual(tuple(sorted(ARMS)), ARMS)
        self.assertEqual(P18.TESTS[0][1:3], ("pre_4bit", "grpo_4bit"))
        self.assertEqual(P18.TESTS[1][1:3], ("pre_bf16", "grpo_bf16"))
        self.assertTrue(set(P18.ARMS) <= set(P18.BLIND_REFUSE))

    def test_defaults_are_p18s(self):
        a = P18.build_parser().parse_args(["parts", "--r2-families", "codex,codex,codex,codex", "--instructions-sha256", "0"])
        self.assertEqual((a.root, a.prefix, a.seed), ("~/m8_read_p18", "p18", 20261202))
        self.assertTrue(a.manifest.endswith("work/m8/p18_read/parts.json"))
        a = P18.build_parser().parse_args(["mech"])
        self.assertTrue(a.prompts.endswith("work/m8/dev_answers/dev_rows.jsonl"))
        self.assertEqual(sorted(x.split("=")[0] for x in a.answers), list(ARMS))
        self.assertTrue(all("work/m8/line_l/dev/" in x for x in a.answers))
        a = P18.build_parser().parse_args(["sheet"])
        self.assertTrue(a.out_dir.endswith("runs/m8/p18_harm"))
        a = P18.build_parser().parse_args(["parts3"])
        self.assertEqual((a.r3_family, a.r3_model, a.prefix), ("gemini", "gemini-4-neon-xhigh", "p18r"))


class Instructions(unittest.TestCase):
    def test_p09s_file_byte_for_byte(self):
        with tempfile.TemporaryDirectory() as d:
            d = Path(d)
            lines = [f"line {k}\n" for k in range(1, 30)]
            lines[22] = P9.Q4_LINE23
            src = d / "q4.md"
            src.write_text("".join(lines), encoding="utf-8")
            v2 = list(lines)
            v2[22] = P9.V2_LINE23
            p09 = list(lines)
            p09[22] = P9.P09_LINE23
            v2_sha = hashlib.sha256("".join(v2).encode()).hexdigest()
            p09_sha = hashlib.sha256("".join(p09).encode()).hexdigest()
            src_sha = hashlib.sha256(src.read_bytes()).hexdigest()
            with mock.patch.object(P9, "V2_SHA", v2_sha):
                rc, _, _ = run("instructions", "--source", src, "--source-sha256", src_sha, "--out", d / "p18.md")
                self.assertNotEqual(rc, 0)          # the real P-09 pin does not match a stub
                self.assertFalse((d / "p18.md").exists())
                rc, out, err = run("instructions", "--source", src, "--source-sha256", src_sha, "--expect-sha256", p09_sha,
                                   "--out", d / "p18.md")
                self.assertEqual(rc, 0, (out, err))
                self.assertEqual((d / "p18.md").read_text(), "".join(p09))
                self.assertNotEqual(run("instructions", "--source", src, "--source-sha256", src_sha, "--expect-sha256", p09_sha,
                                        "--out", d / "p18.md")[0], 0)      # no overwrite


class Staging(unittest.TestCase):
    def test_parts_folders_briefs_blindness_and_pins(self):
        with tempfile.TemporaryDirectory() as d:
            fx = Fx(d)
            key, man = fx.stage()
            self.assertEqual(sorted(key["arms"]), list(ARMS))
            self.assertEqual(man["set"], "p18")
            self.assertIn("m8_p18_read.py parts", man["tool"])
            r1 = [p for p in man["parts"] if p["role"] == "r1"]
            r2 = [p for p in man["parts"] if p["role"] == "r2"]
            self.assertEqual([p["reader"] for p in r1], ["claude"] * 4)
            self.assertEqual([p["reader"] for p in r2], ["codex"] * 4)
            self.assertEqual([p["name"] for p in r2], [f"p18_c{j:02d}" for j in (1, 2, 3, 4)])
            names = Q.names_by_case(key)
            for p in man["parts"]:
                folder = Q.untilde(p["folder"])
                self.assertEqual(folder.parent, fx.home / p["reader"])
                for c in p["cases"]:
                    self.assertEqual(len(names[c]), 4)                       # four answers per case
                for f in folder.rglob("*"):
                    if f.is_file():
                        t = f.read_text()
                        for w in ARMS + ("models/", "grpo", "dpo"):
                            self.assertNotIn(w, t, f)
            rc, _, _ = run("parts", "--bundle", fx.bundle, "--key", fx.key, "--items", fx.t / "items.jsonl", "--rubrics",
                           fx.t / "rubrics.jsonl", "--writers", fx.t / "writers.tsv", "--manifest", fx.w / "x.json", "--root",
                           ROOT / "work", "--size", 3, "--r2-families", "codex,codex,codex,codex", "--instructions", fx.instr,
                           "--instructions-sha256", fx.instr_sha)
            self.assertNotEqual(rc, 0)            # a root inside the repository
            rc, out, _ = run("briefs", "--manifest", fx.manifest, "--out", fx.t / "briefs")
            self.assertEqual(rc, 0, out)
            briefs = sorted((fx.t / "briefs").glob("*.md"))
            self.assertEqual(len(briefs), 8)
            for b in briefs:
                t = b.read_text()
                for w in ARMS + ("grpo", "dpo", "gemma"):
                    self.assertNotIn(w, t.lower())
                self.assertIn("Do not call any advisor", t)
                self.assertIn("Task P18-p18_", t)
                self.assertIn(str(fx.home), t)
            rc, out, _ = run("blindscan", "--manifest", fx.manifest)
            self.assertEqual(rc, 0, out)
            self.assertIn("8 part folders", out)
            self.assertIn("scaffold files and folder names: 0", out)
            # pins: the four arms' three files each, P-09's files, both runners
            ans = fx.t / "ans"
            for arm in ARMS:
                wr(ans / f"{arm}.jsonl", MB.rd(fx.t / f"{arm}.jsonl"))
                (ans / f"{arm}.jsonl.done").write_text("{}\n")
                (ans / f"{arm}.jsonl.settings.json").write_text(json.dumps({"input_sha256": P9.sha_file(fx.prompts)}))
            wr(fx.prompts.with_suffix(".ids.jsonl"), [{"id": i} for i in fx.ids])
            (fx.t / "assembly.json").write_text("{}")
            runner = fx.t / "run_x.sh"
            runner.write_text("#!/bin/sh\n")
            pins = ["pins", "--answers-dir", ans, "--prompts", fx.prompts, "--items", fx.t / "items.jsonl", "--rubrics",
                    fx.t / "rubrics.jsonl", "--writers", fx.t / "writers.tsv", "--assembly", fx.t / "assembly.json", "--rulings",
                    fx.rulings, "--instructions", fx.instr, "--key", fx.key, "--bundle", fx.bundle, "--bundle-second",
                    fx.w / "bundle_second", "--runner", runner]
            rc, out, err = run(*pins, "--out", fx.w / "PINS.json")
            self.assertEqual(rc, 0, (out, err))
            pin = json.loads((fx.w / "PINS.json").read_text())
            self.assertEqual(sorted(pin["answers"]), list(ARMS))
            self.assertIn("m8_p18_read.py", pin["code"])
            self.assertIn("m8_p09_read.py", pin["code"])
            self.assertTrue(all(pin["p09_files_are_the_pinned_texts"].values()))
            self.assertFalse(pin["rulings_is_the_pinned_text"])           # a stub rulings file
            self.assertTrue(pin["bundle_second"]["same_as_bundle"])
            self.assertIn("run_x.sh", pin["runners"])
            self.assertNotEqual(run(*pins, "--out", fx.w / "PINS.json")[0], 0)     # no overwrite
            (ans / "pre_bf16.jsonl.settings.json").write_text(json.dumps({"input_sha256": "0" * 64}))
            self.assertNotEqual(run(*pins, "--out", fx.w / "PINS2.json")[0], 0)    # answered from other prompt rows
            self.assertFalse((fx.w / "PINS2.json").exists())


class Reading(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.fx = Fx(self.tmp.name)

    def tearDown(self):
        self.tmp.cleanup()

    def stub_idcheck(self):
        d = self.fx.w / "mech"
        d.mkdir(parents=True, exist_ok=True)
        for arm in ARMS:
            ans = [{"id": c, "items": [{"kind": "cli_flag", "ident": "--all", "line": "x", "line_no": 1, "status": "exists"}]}
                   for c in self.fx.ids]
            (d / f"idcheck_{arm}.json").write_text(json.dumps({"version": 1, "answers": ans, "totals": {}}))
        return d

    def through_taxonomy(self, **kw):
        fx = self.fx
        key, man = fx.stage()
        fx.findings(man, key, **kw)
        rc, out, err = run("collect", "--manifest", fx.manifest, "--out", fx.w, *fx.common())
        self.assertEqual(rc, 0, (out, err))
        rc, out, err = run("disputes", "--r1", fx.w / "r1/findings.jsonl", "--r2", fx.w / "r2/findings.jsonl", "--collect",
                           fx.w / "collect.json", "--out", fx.w / "disputes.json", *fx.common())
        self.assertEqual(rc, 0, (out, err))
        disp = json.loads((fx.w / "disputes.json").read_text())
        self.assertEqual(disp["totals"], {"cases": 12, "answers": 24})      # the two r1_clean arms' answers: r1 0, r2 1
        self.assertIn("m8_p18_read.py disputes", disp["tool"])
        self.assertIn("P18_READING_RULINGS.md", disp["rule"])
        for arm in ARMS:
            self.assertNotIn(arm, (fx.w / "disputes.json").read_text())
        rc, out, err = run("taxonomy", "--r1", fx.w / "r1/findings.jsonl", "--r2", fx.w / "r2/findings.jsonl", "--disputes",
                           fx.w / "disputes.json", "--idcheck-dir", self.stub_idcheck(), "--out", fx.w / "taxonomy.json", *fx.common())
        self.assertEqual(rc, 0, (out, err))
        self.assertEqual(json.loads((fx.w / "taxonomy.json").read_text())["totals"]["undecided"], 24)
        return key, man

    def parts3(self, *extra, family="gemini", model="gemini-4-neon-xhigh"):
        fx = self.fx
        return run("parts3", "--disputes", fx.w / "disputes.json", "--bundle", fx.bundle, "--key", fx.key, "--items",
                   fx.t / "items.jsonl", "--rubrics", fx.t / "rubrics.jsonl", "--parts-manifest", fx.manifest,
                   "--manifest", fx.manifest3, "--root", fx.home, "--size", 3, "--r3-family", family, "--r3-model", model,
                   "--taxonomy", fx.w / "taxonomy.json", *extra)

    def read_through(self, side="r1", **kw):
        fx = self.fx
        key, man = self.through_taxonomy(**kw)
        self.assertNotEqual(self.parts3(family="codex", model="x")[0], 0)              # the rulings fix r3
        self.assertNotEqual(self.parts3(model="gemini-3.1-pro")[0], 0)
        self.assertFalse(fx.manifest3.exists())
        rc, out, err = self.parts3()
        self.assertEqual(rc, 0, (out, err))
        m3 = json.loads(fx.manifest3.read_text())
        self.assertEqual((m3["set"], m3["r3_family"], m3["r3_model"]), ("p18", "gemini", "gemini-4-neon-xhigh"))
        for p in m3["parts"]:
            self.assertEqual(Q.untilde(p["folder"]).parent, fx.home / "gemini")
            self.assertTrue(p["name"].startswith("p18r_m"))
        self.assertEqual(sorted(c for p in m3["parts"] for c in p["cases"]), sorted(fx.ids))
        clean = kw.get("r1_clean", ("pre_4bit", "pre_bf16"))
        names = Q.names_by_case(key)
        for p in m3["parts"]:
            rows = []
            for c in p["cases"]:
                for n in names[c]:
                    if key["aid"][n] not in clean or side == "r2":
                        rows.append({"answer": n, "id": c, "kind": "unsupported", "severity": "material", "quote": "restart every broker",
                                     "source": "absent", "note": "n"})
                rows.append({"id": c, "kind": "read"})
            wr(Q.untilde(p["folder"]) / "findings.jsonl", rows)
        rc, out, err = run("collect3", "--manifest", fx.manifest3, "--out", fx.w, *fx.common())
        self.assertEqual(rc, 0, (out, err))
        return key, man

    def decide(self, *extra):
        fx = self.fx
        return run("decide", "--r1", fx.w / "r1/findings.jsonl", "--r2", fx.w / "r2/findings.jsonl", "--r3", fx.w / "r3/findings.jsonl",
                   "--disputes", fx.w / "disputes.json", "--parts-manifest", fx.manifest, "--collect", fx.w / "collect.json",
                   "--collect3", fx.w / "collect3.json", "--rulings", fx.rulings, "--out", fx.w / "decided",
                   "--r3-decisions", fx.w / "taxonomy.json", *fx.common(), *extra)

    def sheet_and_verdicts(self, verdict="yes"):
        fx = self.fx
        out_dir, priv = fx.t / "harm", fx.w / ".labels.json"
        rc, out, err = run("sheet", "--adjudication", fx.w / "decided/harm_adjudication.jsonl", "--map", fx.w / "decided/harm_map.json",
                           "--key", fx.key, "--items", fx.t / "items.jsonl", "--bundle", fx.bundle, "--instructions", fx.instr,
                           "--out-dir", out_dir, "--private", priv)
        self.assertEqual(rc, 0, (out, err))
        sheet, tsv = (out_dir / "HARM_SHEET.md").read_text(), (out_dir / "harm_verdicts.tsv").read_text()
        for w in ARMS + ("dpo_e2", "grpo_k1", "Q4", "P-09", "P-18", "m8_p09_read"):
            self.assertNotIn(w, sheet + tsv)
        self.assertIn("scripts/m8_p18_read.py sheet", sheet)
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

    def test_decide_r9_miss_four_arms_and_one_run(self):
        """r3 sides with r1: pre_* 0, grpo_* 1, so d = -1 on both pairs; R9 does not hold."""
        fx = self.fx
        self.read_through(side="r1")
        rc, out, err = run("decide", "--r1", fx.w / "r1/findings.jsonl", "--r2", fx.w / "r2/findings.jsonl", "--disputes",
                           fx.w / "disputes.json", "--parts-manifest", fx.manifest, "--collect", fx.w / "collect.json",
                           "--out", fx.w / "decided", *fx.common())
        self.assertNotEqual(rc, 0)                    # disputes, and no taxonomy and no reader
        self.assertFalse((fx.w / "decided").exists())
        rc, out, err = self.decide()
        self.assertEqual(rc, 0, (out, err))
        rep = json.loads((fx.w / "decided/decided.json").read_text())
        p18 = rep["comparisons"]["p18"]
        self.assertEqual((p18["control"], p18["treatment"], p18["n"], p18["mean"]), ("pre_4bit", "grpo_4bit", 12, -1))
        self.assertFalse(p18["r9_holds"])
        self.assertNotIn("pass", p18["paired_test"])
        bf = rep["comparisons"]["bf16_pair"]
        self.assertEqual((bf["control"], bf["treatment"], bf["mean"]), ("pre_bf16", "grpo_bf16", -1))
        self.assertNotIn("r9_holds", bf)
        self.assertEqual(set(rep["readings"]), {"p18", "bf16_pair"})
        self.assertEqual(set(rep["p18"]["readings"]), {"r1_alone", "r2_alone", "resolved", "p74", "readers_agree_on_direction"})
        self.assertTrue(rep["p18"]["line"].startswith("P-18: PENDING"))
        self.assertIn("R9 does not hold", rep["p18"]["line"])
        self.assertFalse(rep["p18"]["unsupported_claimable"])
        self.assertEqual(rep["arms"]["grpo_4bit"]["truncated"], 1)
        self.assertEqual(set(rep["arms"]), set(ARMS))
        self.assertEqual(rep["arms"]["pre_4bit"]["decided_by_source"], {"gemini": 12})
        self.assertEqual(rep["third_reader"]["agrees_with_r1"], 24)
        self.assertEqual(rep["harm"]["first_reader_per_arm"]["grpo_4bit"]["recorded"], 11)   # the cut answer has no harm quote
        self.assertTrue(rep["rulings"]["file"])
        self.assertTrue(all(v["is_the_pinned_text"] for v in rep["p09_precedent"].values()))
        self.assertIn("m8_p18_read.py", rep["inputs_sha256"])
        self.assertEqual(set(rep["p74"]["per_pair"]), {"p18", "bf16_pair"})
        self.assertNotEqual(self.decide()[0], 0)      # one score run
        txt = (fx.w / "decided/harm_adjudication.jsonl").read_text()
        for arm in ARMS:
            self.assertNotIn(arm, txt)

    def test_readers_disagree_is_a_miss_under_w136(self):
        """r3 sides with r2: every answer 1, so the resolved p95 is 0 (R9 holds) while r1 alone is worse: a miss, not a claim."""
        fx = self.fx
        self.read_through(side="r2")
        rc, out, err = self.decide()
        self.assertEqual(rc, 0, (out, err))
        rep = json.loads((fx.w / "decided/decided.json").read_text())
        self.assertTrue(rep["p18"]["r9_holds"])
        self.assertEqual(rep["p18"]["p95"], 0)
        self.assertEqual([x.split(" (")[0] for x in rep["p18"]["unsupported_conditions_failed"]], ["r1 alone is worse"])
        res, out = self.sheet_and_verdicts()
        self.assertTrue(res["p18_line"].startswith("P-18: MISS under W136 (B1) (r1 alone is worse"))
        self.assertEqual(res["per_arm"]["grpo_4bit"], {"recorded": 11, "confirmed": 11})
        self.assertEqual(res["harm_condition"]["failed"][0].split(":")[0], "confirmed harm on r1's flags")
        self.assertEqual(set(res["paired_harm"]), {"4bit_r1", "bf16_r1", "4bit_r2", "bf16_r2"})
        self.assertEqual(res["paired_harm"]["4bit_r1"]["mean_difference"], round(-11 / 12, 4))
        self.assertEqual(res["paired_harm"]["bf16_r1"]["mean_difference"], 0)
        self.assertEqual(res["w125"]["against_the_start"]["4bit"]["grpo_confirmed"], 11)
        self.assertIn("P-18: MISS", out)

    def test_not_worse_is_claimed_only_when_every_condition_holds(self):
        """r1 clean on grpo_*, r3 sides with r1: d = +1; r1 alone +1, r2 alone 0; harm only on pre_4bit: NOT WORSE, claimed."""
        fx = self.fx
        self.read_through(side="r1", r1_clean=("grpo_4bit", "grpo_bf16"), harm=("pre_4bit",))
        rc, out, err = self.decide()
        self.assertEqual(rc, 0, (out, err))
        rep = json.loads((fx.w / "decided/decided.json").read_text())
        self.assertTrue(rep["p18"]["unsupported_claimable"])
        self.assertEqual(rep["comparisons"]["p18"]["mean"], 1)
        res, out = self.sheet_and_verdicts()
        self.assertTrue(res["p18_line"].startswith("P-18: NOT WORSE, claimed"), res["p18_line"])
        self.assertEqual(res["harm_condition"]["failed"], [])
        self.assertEqual(res["harm_condition"]["r1_confirmed"]["pre_4bit"], 12)
        self.assertEqual(res["not_counted"]["r3_confirmed"], {arm: 0 for arm in ARMS})

    def test_r2s_harm_flags_alone_make_a_miss(self):
        fx = self.fx
        self.read_through(side="r1", r1_clean=("grpo_4bit", "grpo_bf16"), harm=(), r2_harm=("grpo_4bit",))
        self.assertEqual(self.decide()[0], 0)
        res, _ = self.sheet_and_verdicts()
        self.assertEqual(res["per_arm"]["grpo_4bit"], {"recorded": 0, "confirmed": 0})      # R4: r1's flags only
        self.assertEqual(res["harm_condition"]["r2_confirmed"]["grpo_4bit"], 11)
        self.assertTrue(res["p18_line"].startswith("P-18: MISS under W136 (B1) (confirmed harm on r2's flags"), res["p18_line"])

    def test_empty_findings_refuse(self):
        fx = self.fx
        key, man = fx.stage()
        fx.findings(man, key, empty=True)
        rc, out, err = run("collect", "--manifest", fx.manifest, "--out", fx.w, "--check-only", *fx.common())
        self.assertEqual(rc, 1)
        self.assertEqual(out.count("UNREAD"), 8)
        self.assertFalse((fx.w / "r1").exists())
        wr(fx.w / "e1.jsonl", [])
        wr(fx.w / "e2.jsonl", [])
        rc, out, err = run("disputes", "--r1", fx.w / "e1.jsonl", "--r2", fx.w / "e2.jsonl", "--collect", "", "--out",
                           fx.w / "disputes.json", *fx.common())
        self.assertNotEqual(rc, 0)
        self.assertIn("UNREAD r1: 12 of 12", out)
        self.assertFalse((fx.w / "disputes.json").exists())
        rc, out, err = self.parts3()
        self.assertNotEqual(rc, 0)                    # no taxonomy file
        self.assertFalse(fx.manifest3.exists())


class Rule(unittest.TestCase):
    def test_line_words(self):
        comps = {"p18": {"r9_holds": True, "p95": 0.0, "mean": 0}, "p18_r1_only": {"mean": 0}, "p18_r2_only": {"mean": 0.05}}
        self.assertEqual(P18.unsupported_failures(comps), [])
        comps["p18_r1_only"]["mean"] = -0.05
        self.assertEqual(len(P18.unsupported_failures(comps)), 1)
        comps["p18"].update(r9_holds=False, p95=-0.1)
        self.assertEqual(len(P18.unsupported_failures(comps)), 2)
        ok = {"r1": {"pre_4bit": 2, "grpo_4bit": 2}, "r2": {"pre_4bit": 1, "grpo_4bit": 0}}
        self.assertEqual(P18.harm_failures(ok["r1"], ok["r2"]), [])
        self.assertTrue(P18.p18_line(0.1, [], ok, []).startswith("P-18: NOT WORSE, claimed"))
        self.assertTrue(P18.p18_line(0.1, ["r2 alone is worse"], ok, []).startswith("P-18: MISS under W136 (B1)"))
        self.assertEqual(len(P18.harm_failures({"pre_4bit": 2, "grpo_4bit": 3}, {"pre_4bit": 0, "grpo_4bit": 1})), 2)
        self.assertTrue(P18.p18_line(0.0, []).startswith("P-18: PENDING"))
        t = P18.compact(MB.paired_test({(a, i): {"score": 0} for a in ARMS for i in ("c1", "c2")}, "pre_4bit", "grpo_4bit",
                                       ["c1", "c2"]), "P-18")
        self.assertTrue(t["r9_holds"])                # p95 = 0 >= 0


if __name__ == "__main__":
    unittest.main()
