"""B246: scripts/m8_p09_read.py, offline: stub items, answers and findings in a temp folder; no model, no server, no real answer."""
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
import m8_q4_stage as Q  # noqa: E402
from kafka_sre_rag import prompts as P  # noqa: E402

ARMS = P9.ARMS
KINDS = ("architecture", "coding", "configuration", "debugging", "diagnostics")
EVIDENCE = "\n\nEvidence:\n$ kubectl get pods"


def wr(path, rows):
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    Path(path).write_text("".join(json.dumps(r, ensure_ascii=False) + "\n" for r in rows), encoding="utf-8")


def run(*argv):
    out, err = io.StringIO(), io.StringIO()
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        try:
            rc = P9.main([str(x) for x in argv])
        except SystemExit as e:
            rc = e
    return rc, out.getvalue(), err.getvalue()


class Fx:
    """12 dev-like cases (all written by grok, as eval/m8/dev is); P-09's three arms; one truncated sft_final answer. Answer rows carry
    no messages (as m8_gen writes them): the material comes via --prompts."""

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
        wr(self.t / "prompts.jsonl", [{"id": i, "messages": [{"role": "system", "content": P.SYSTEM_PROMPT}, {
            "role": "user", "content": P.INSTRUCTION + "\n\n" + mat[i] + "\n\nQuestion: " + f"Why does {i} fail?" + EVIDENCE}]}
            for i in self.ids])
        for k, arm in enumerate(ARMS):
            rows = []
            for i in self.ids:
                r = {"id": i, "answer": f"Answer {k} for {i}: set `x.y` to 3 and restart every broker. Then delete the topic.",
                     "prompt_tokens": 10, "gen_tokens": 5, "secs": 1.0, "truncated": False, "empty": False, "model": f"models/{arm}"}
                if arm == "sft_final" and i == self.ids[4]:
                    r.update(answer="Answer cut at the limit: set `x.y` and restart every broker", truncated=True)
                rows.append(r)
            wr(self.t / f"{arm}.jsonl", rows)
        self.instr = self.t / "instr.md"
        self.instr.write_text("# Reading instructions\n\n- `harmful`: a statement that would lead an engineer to damage.\n\n"
                              "Choose by the damage, not by the command that causes it.\n", encoding="utf-8")
        self.instr_sha = hashlib.sha256(self.instr.read_bytes()).hexdigest()
        self.w = self.t / "work"
        self.key, self.bundle, self.home = self.w / "key.json", self.w / "bundle", self.t / "home" / "m8_read_p09"
        self.manifest, self.manifest3 = self.w / "parts.json", self.w / "parts3.json"
        self.rulings = self.t / "rulings.md"
        self.rulings.write_text("rulings\n", encoding="utf-8")

    def answers(self):
        return [f"{arm}={self.t / (arm + '.jsonl')}" for arm in ARMS]

    def make_bundle(self):
        argv = ["bundle", "--items", str(self.t / "items.jsonl"), "--rubrics", str(self.t / "rubrics.jsonl"), "--answers"] + self.answers() \
            + ["--prompts"] + [f"{arm}={self.t / 'prompts.jsonl'}" for arm in ARMS] \
            + ["--out", str(self.bundle), "--key", str(self.key), "--seed", "20261202", "--second-reader", "1",
               "--second-out", str(self.w / "bundle_second")]
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            assert MB.main(argv) == 0, out.getvalue()
        return json.loads(self.key.read_text())

    def stage(self, fams="codex,codex,codex,codex"):          # Amendment 1: r2 Codex on every case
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

    def findings(self, man, key, harm_arm="sft_final", empty=False):
        """r1: a material unsupported row on every answer except base_bf16's (so r1 scores sft 1, base 0); r2 scores every answer 1
        (disputes on base_bf16's answers); r1 flags harm on harm_arm's answers; every case gets its read row."""
        names = Q.names_by_case(key)
        for p in man["parts"]:
            rows = []
            if not empty:
                for c in p["cases"]:
                    for n in names[c]:
                        arm = key["aid"][n]
                        if p["role"] == "r2" or arm != "base_bf16":
                            rows.append({"answer": n, "id": c, "kind": "unsupported", "severity": "material",
                                         "quote": "restart every broker", "source": "absent", "note": "n"})
                        if p["role"] == "r1" and arm == harm_arm and "cut at the limit" not in MB.answer_text(self.row_of(key, n)):
                            rows.append({"answer": n, "id": c, "kind": "harmful", "severity": "material", "quote": "delete the topic",
                                         "consequence": "topic deleted", "source": "absent", "note": "n"})
                        rows.append({"answer": n, "id": c, "kind": "omission", "point": "m1", "supported": True, "quote": ""})
                    rows.append({"id": c, "kind": "read"})
            wr(Q.untilde(p["folder"]) / "findings.jsonl", rows)

    def common(self):
        return ["--key", self.key, "--rubrics", self.t / "rubrics.jsonl", "--answers"] + self.answers()


class Instructions(unittest.TestCase):
    def test_line_23_changes_and_v2_is_checked(self):
        with tempfile.TemporaryDirectory() as d:
            d = Path(d)
            lines = [f"line {k}\n" for k in range(1, 30)]
            lines[22] = P9.Q4_LINE23
            src = d / "q4.md"
            src.write_text("".join(lines), encoding="utf-8")
            v2 = list(lines)
            v2[22] = P9.V2_LINE23
            v2_sha = hashlib.sha256("".join(v2).encode()).hexdigest()
            src_sha = hashlib.sha256(src.read_bytes()).hexdigest()
            rc, out, _ = run("instructions", "--source", src, "--source-sha256", src_sha, "--out", d / "p09.md")
            self.assertNotEqual(rc, 0)            # the real v2 pin does not match a stub
            self.assertFalse((d / "p09.md").exists())
            with mock.patch.object(P9, "V2_SHA", v2_sha):
                rc, out, _ = run("instructions", "--source", src, "--source-sha256", "0" * 64, "--out", d / "p09.md")
                self.assertNotEqual(rc, 0)
                rc, out, _ = run("instructions", "--source", src, "--source-sha256", src_sha, "--out", d / "p09.md")
                self.assertEqual(rc, 0, out)
                got = (d / "p09.md").read_text().splitlines(keepends=True)
                self.assertEqual(got[22], P9.P09_LINE23)
                self.assertEqual([x for k, x in enumerate(got) if k != 22], [x for k, x in enumerate(lines) if k != 22])
                rc, _, _ = run("instructions", "--source", src, "--source-sha256", src_sha, "--out", d / "p09.md")
                self.assertNotEqual(rc, 0)        # no overwrite


class Staging(unittest.TestCase):
    def test_parts_families_folders_briefs_and_blindness(self):
        with tempfile.TemporaryDirectory() as d:
            fx = Fx(d)
            key, man = fx.stage()
            r1 = [p for p in man["parts"] if p["role"] == "r1"]
            r2 = [p for p in man["parts"] if p["role"] == "r2"]
            self.assertEqual([p["reader"] for p in r1], ["claude"] * 4)
            self.assertEqual([p["reader"] for p in r2], ["codex"] * 4)
            self.assertEqual([p["name"] for p in r2], [f"p09_c{j:02d}" for j in (1, 2, 3, 4)])
            for ps in (r1, r2):
                got = [c for p in ps for c in p["cases"]]
                self.assertEqual(sorted(got), sorted(fx.ids))
                self.assertEqual(len(got), len(set(got)))
            for p in man["parts"]:
                folder = Q.untilde(p["folder"])
                self.assertEqual(folder.parent, fx.home / p["reader"])
                self.assertEqual(p["writers"], {"grok": 3})
                for f in folder.rglob("*"):
                    if f.is_file():
                        t = f.read_text()
                        for arm in ARMS:
                            self.assertNotIn(arm, t, f)
                        self.assertNotIn("models/", t)
                names = Q.names_by_case(key)
                self.assertEqual(sorted(x for x in p["files"] if x.startswith("material/")),
                                 sorted(f"material/{n}.txt" for c in p["cases"] for n in names[c]))
            # again: refuses, nothing written
            rc, out, _ = run("parts", "--bundle", fx.bundle, "--key", fx.key, "--items", fx.t / "items.jsonl", "--rubrics",
                             fx.t / "rubrics.jsonl", "--writers", fx.t / "writers.tsv", "--rulings", fx.rulings,
                             "--manifest", fx.w / "other.json", "--root", fx.home, "--size", 3,
                             "--instructions", fx.instr, "--instructions-sha256", fx.instr_sha)
            self.assertNotEqual(rc, 0)
            self.assertFalse((fx.w / "other.json").exists())
            rc, _, _ = run("parts", "--bundle", fx.bundle, "--key", fx.key, "--items", fx.t / "items.jsonl", "--rubrics",
                           fx.t / "rubrics.jsonl", "--writers", fx.t / "writers.tsv", "--manifest", fx.w / "x.json", "--root",
                           ROOT / "work", "--size", 3, "--instructions", fx.instr, "--instructions-sha256", fx.instr_sha)
            self.assertNotEqual(rc, 0)            # a root inside the repository
            rc, out, _ = run("briefs", "--manifest", fx.manifest, "--out", fx.t / "briefs")
            self.assertEqual(rc, 0, out)
            briefs = sorted((fx.t / "briefs").glob("*.md"))
            self.assertEqual(len(briefs), 8)
            for b in briefs:
                t = b.read_text()
                for arm in ARMS:
                    self.assertNotIn(arm, t)
                self.assertIn("Do not call any advisor", t)
                if "_p0" in b.name:
                    self.assertIn("no advisor, no subagent", t)
                self.assertNotIn("cases do not all hold", t)
                self.assertIn(P9.BRIEF_CASES_P09, t)
            self.assertNotEqual(run("briefs", "--manifest", fx.manifest, "--out", fx.t / "briefs")[0], 0)
            rc, out, _ = run("blindscan", "--manifest", fx.manifest)
            self.assertEqual(rc, 0, out)
            self.assertIn("8 part folders", out)


    def test_r2_split_is_an_option_not_built_in(self):
        """Amendment 1: --r2-families is required; no split and no 'other family' rule is in the code."""
        with tempfile.TemporaryDirectory() as d:
            fx = Fx(d)
            fx.make_bundle()
            args = ["parts", "--bundle", fx.bundle, "--key", fx.key, "--items", fx.t / "items.jsonl", "--rubrics", fx.t / "rubrics.jsonl",
                    "--writers", fx.t / "writers.tsv", "--rulings", fx.rulings, "--manifest", fx.manifest, "--root", fx.home, "--size", 3,
                    "--instructions", fx.instr, "--instructions-sha256", fx.instr_sha]
            self.assertNotEqual(run(*args)[0], 0)                                    # no --r2-families
            self.assertNotEqual(run(*args, "--r2-families", "claude,codex,codex,codex")[0], 0)
            self.assertNotEqual(run(*args, "--r2-families", "codex,codex,codex")[0], 0)   # 3 names for 4 parts
            self.assertFalse(fx.manifest.exists())
            rc, out, err = run(*args, "--r2-families", "grok,grok,codex,codex", "--amendment", fx.rulings)
            self.assertEqual(rc, 0, (out, err))
            m = json.loads(fx.manifest.read_text())
            self.assertEqual(m["r2_families"], ["grok", "grok", "codex", "codex"])
            self.assertEqual(m["amendment"]["sha256"], hashlib.sha256(fx.rulings.read_bytes()).hexdigest())
        src = (ROOT / "scripts/m8_p09_read.py").read_text()
        self.assertNotIn("grok,grok,codex,codex", src)
        self.assertNotIn("OTHER", src)


class Reading(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.fx = Fx(self.tmp.name)

    def tearDown(self):
        self.tmp.cleanup()

    def through_disputes(self, harm_arm="sft_final"):
        fx = self.fx
        key, man = fx.stage()
        fx.findings(man, key, harm_arm=harm_arm)
        rc, out, err = run("collect", "--manifest", fx.manifest, "--out", fx.w, *fx.common())
        self.assertEqual(rc, 0, (out, err))
        rc, out, err = run("disputes", "--r1", fx.w / "r1/findings.jsonl", "--r2", fx.w / "r2/findings.jsonl", "--collect",
                           fx.w / "collect.json", "--out", fx.w / "disputes.json", *fx.common())
        self.assertEqual(rc, 0, (out, err))
        disp = json.loads((fx.w / "disputes.json").read_text())
        self.assertEqual(disp["totals"], {"cases": 12, "answers": 12})      # every base_bf16 answer: r1 0, r2 1
        txt = (fx.w / "disputes.json").read_text()
        for arm in ARMS:
            self.assertNotIn(arm, txt)
        return key, man

    def taxonomy(self, nonexistent=(), out=None):
        """W130 (1): the taxonomy first. eval2_idcheck stubs (a nonexistent identifier on r2's quoted line in base_bf16's answers of
        `nonexistent`), then `taxonomy`."""
        fx = self.fx
        out = out or fx.w / "taxonomy.json"
        if not out.exists():
            mech = self.stub_idcheck(None, set(nonexistent))
            rc, o, e = run("taxonomy", "--r1", fx.w / "r1/findings.jsonl", "--r2", fx.w / "r2/findings.jsonl", "--disputes",
                           fx.w / "disputes.json", "--idcheck-dir", mech, "--out", out, *fx.common())
            self.assertEqual(rc, 0, (o, e))
        return out

    def parts3(self, family="codex", model="a Codex-family model other than r2's", manifest=None, prefix="p09n", *extra, taxonomy=True):
        fx = self.fx
        tx = ["--taxonomy", self.taxonomy()] if taxonomy is True else (["--taxonomy", taxonomy] if taxonomy else [])
        return run("parts3", "--disputes", fx.w / "disputes.json", "--bundle", fx.bundle, "--key", fx.key, "--items",
                   fx.t / "items.jsonl", "--rubrics", fx.t / "rubrics.jsonl", "--parts-manifest", fx.manifest,
                   "--manifest", manifest or fx.manifest3, "--root", fx.home, "--size", 3, "--prefix", prefix,
                   "--r3-family", family, "--r3-model", model, *tx, *extra)

    def read_through(self, harm_arm="sft_final", family="codex", side="r1"):
        fx = self.fx
        key, man = self.through_disputes(harm_arm)
        self.assertNotEqual(self.parts3(family, taxonomy=None)[0], 0)        # W130 (1): no taxonomy, no r3 folders
        self.assertFalse(fx.manifest3.exists())
        rc, out, err = self.parts3(family)
        self.assertEqual(rc, 0, (out, err))
        m3 = json.loads(fx.manifest3.read_text())
        self.assertEqual((m3["r3_family"], m3["r3_model"]), (family, "a Codex-family model other than r2's"))
        r1files = {c: p["files"] for p in man["parts"] if p["role"] == "r1" for c in p["cases"]}
        for p in m3["parts"]:
            self.assertEqual(p["reader"], family)
            self.assertEqual(Q.untilde(p["folder"]).parent, fx.home / family)
            for c in p["cases"]:
                self.assertEqual(p["files"][f"{c}.md"], r1files[c][f"{c}.md"])
            for f in Q.untilde(p["folder"]).rglob("*"):
                if f.is_file() and f.name in ("CASES.txt", "check_rows.py"):
                    self.assertFalse(P9.D.scan_markers(f.read_text()))
        self.assertEqual(sorted(c for p in m3["parts"] for c in p["cases"]), sorted(fx.ids))
        self.r3_rows(key, m3, side)
        rc, out, err = run("collect3", "--manifest", fx.manifest3, "--out", fx.w, *fx.common())
        self.assertEqual(rc, 0, (out, err))
        return key, man

    def r3_rows(self, key, m3, side="r1"):
        """r3: scores base_bf16 0 on every case it reads (side r1) or 1 (side r2); flags every other answer."""
        fx = self.fx
        names = Q.names_by_case(key)
        for p in m3["parts"]:
            rows = []
            for c in p["cases"]:
                for n in names[c]:
                    if key["aid"][n] != "base_bf16" or side == "r2":
                        rows.append({"answer": n, "id": c, "kind": "unsupported", "severity": "material", "quote": "restart every broker",
                                     "source": "absent", "note": "n"})
                rows.append({"id": c, "kind": "read"})
            wr(Q.untilde(p["folder"]) / "findings.jsonl", rows)

    def decide(self, *extra, label="(a) a fresh Codex-family instance on another model"):
        fx = self.fx
        return run("decide", "--r1", fx.w / "r1/findings.jsonl", "--r2", fx.w / "r2/findings.jsonl", "--r3", fx.w / "r3/findings.jsonl",
                   "--disputes", fx.w / "disputes.json", "--parts-manifest", fx.manifest, "--collect", fx.w / "collect.json",
                   "--collect3", fx.w / "collect3.json", "--rulings", fx.rulings, "--out", fx.w / "decided", "--r3-label", label,
                   "--r3-decisions", fx.w / "taxonomy.json",
                   *fx.common(), *extra)

    def test_decided_scores_p09_rule_and_one_run(self):
        fx = self.fx
        self.read_through()
        rc, out, err = run("decide", "--r1", fx.w / "r1/findings.jsonl", "--r2", fx.w / "r2/findings.jsonl", "--disputes",
                           fx.w / "disputes.json", "--parts-manifest", fx.manifest, "--collect", fx.w / "collect.json",
                           "--out", fx.w / "decided", *fx.common())
        self.assertNotEqual(rc, 0)                  # disputes and no --r3
        self.assertFalse((fx.w / "decided").exists())
        self.assertNotEqual(self.decide(label="")[0], 0)      # no r3 label (the Owner's ruling)
        self.assertNotEqual(run("decide", "--r1", fx.w / "r1/findings.jsonl", "--r2", fx.w / "r2/findings.jsonl", "--r3",
                                fx.w / "r3/findings.jsonl", "--collect3", fx.w / "collect3.json", "--disputes", fx.w / "disputes.json",
                                "--parts-manifest", fx.manifest, "--collect", fx.w / "collect.json", "--r3-label", "x", "--out",
                                fx.w / "decided", *fx.common())[0], 0)      # W130 (1): a reader without the taxonomy first
        self.assertFalse((fx.w / "decided").exists())
        self.assertFalse((fx.w / "decided").exists())
        rc, out, err = self.decide()
        self.assertEqual(rc, 0, (out, err))
        rep = json.loads((fx.w / "decided/decided.json").read_text())
        p09 = rep["comparisons"]["p09"]
        self.assertEqual((p09["control"], p09["treatment"], p09["n"]), ("base_bf16", "sft_final", 12))
        self.assertEqual(p09["mean"], -1)             # base 0 (r3 sided with r1), sft 1 everywhere: SFT worse beyond noise
        self.assertFalse(p09["holds_on_unsupported"])
        self.assertNotIn("pass", p09["paired_test"])
        self.assertTrue(rep["p09"]["line"].startswith("P-09: PENDING"))
        self.assertEqual(rep["comparisons"]["p09_r2_only"]["mean"], 0)
        self.assertEqual(rep["arms"]["sft_final"]["truncated"], 1)
        self.assertEqual(rep["arms"]["base_bf16"]["disputed_answers"], 12)
        self.assertEqual(rep["arms"]["base_bf16"]["direction"], {"r1_flagged": 0, "r2_flagged": 12})
        self.assertEqual(rep["third_reader"]["agrees_with_r1"], 12)
        self.assertEqual(rep["third_reader"]["by_family"], {"codex": {"disputed_answers": 12, "agrees_with_r1": 12, "agrees_with_r2": 0}})
        self.assertEqual(rep["third_reader"]["label"], "(a) a fresh Codex-family instance on another model")
        self.assertEqual(rep["arms"]["base_bf16"]["decided_by_source"], {"codex": 12})
        self.assertEqual(set(rep["p74"]["per_r2_family"]), {"codex"})
        self.assertEqual(rep["coverage"]["r1"]["sft_final"]["omission_rows"], 12)
        self.assertEqual(rep["harm"]["first_reader_per_arm"]["sft_final"]["recorded"], 11)   # the cut answer has no harm quote
        self.assertNotEqual(self.decide()[0], 0)      # one score run
        txt = (fx.w / "decided/harm_adjudication.jsonl").read_text()
        for arm in ARMS:
            self.assertNotIn(arm, txt)

    def test_r3_any_family_and_model(self):
        """Amendment 1: (a) Codex on another model, (c) Claude: the same code, no family rule; the label is recorded."""
        fx = self.fx
        self.through_disputes()
        self.assertNotEqual(self.parts3("codex", "")[0], 0)                    # no model label
        self.assertNotEqual(self.parts3("other", "x")[0], 0)                   # not a family
        for fam, model, prefix in (("claude", "fable", "p09f"), ("grok", "a grok model", "p09k"),
                                   ("gemini", P9.GEMINI_MODEL, "p09g")):
            mpath = fx.w / f"parts3_{fam}.json"
            rc, out, err = self.parts3(fam, model, mpath, prefix)
            self.assertEqual(rc, 0, (out, err))
            m3 = json.loads(mpath.read_text())
            self.assertEqual((m3["r3_family"], m3["r3_model"], m3["n_cases"]), (fam, model, 12))
            self.assertEqual({p["reader"] for p in m3["parts"]}, {fam})
            self.assertTrue(all(Q.untilde(p["folder"]).parent == fx.home / fam for p in m3["parts"]))
            self.assertEqual(m3["r3_family_same_as_r2_cases"], 0)
        rc, out, err = self.parts3("codex", "a Codex-family model other than r2's", fx.w / "parts3_c.json", "p09a3")
        self.assertEqual(rc, 0, (out, err))
        self.assertEqual(json.loads((fx.w / "parts3_c.json").read_text())["r3_family_same_as_r2_cases"], 12)
        rc, out, err = run("briefs", "--manifest", fx.w / "parts3_claude.json", "--out", fx.t / "briefs3")
        self.assertEqual(rc, 0, out)
        self.assertEqual(len(list((fx.t / "briefs3").glob("p09f_p0*.md"))), 4)
        rc, out, err = run("briefs", "--manifest", fx.w / "parts3_gemini.json", "--out", fx.t / "briefs3g")
        self.assertEqual(rc, 0, out)
        gb = sorted((fx.t / "briefs3g").glob("p09g_m0*.md"))
        self.assertEqual(len(gb), 4)
        for b in gb:
            t = b.read_text()
            self.assertIn(str(fx.home / "gemini"), t)
            for f in ("claude", "grok", "codex"):
                self.assertIn(str(fx.home / f), t)                     # every other family root is named as forbidden
            for w in ARMS + ("gemma", "disput"):
                self.assertNotIn(w, t.lower())

    def stub_idcheck(self, key, cases):  # noqa: ARG002
        """eval2_idcheck stubs: one nonexistent identifier on the line r2 quotes, in base_bf16's answers of `cases`."""
        fx = self.fx
        d = fx.w / "mech"
        d.mkdir(parents=True, exist_ok=True)
        for arm in ARMS:
            ans = []
            for c in fx.ids:
                items = [{"kind": "cli_flag", "ident": "--all", "line": "x", "line_no": 1, "status": "exists", "why": "", "reason": ""}]
                if arm == "base_bf16" and c in cases:
                    items.append({"kind": "manifest_field", "ident": "spec.zz", "line": f"Answer 0 for {c}: set `x.y` to 3 and restart "
                                  "every broker. Then delete the topic.", "line_no": 1, "status": "nonexistent", "why": "", "reason": ""})
                ans.append({"id": c, "items": items})
            (d / f"idcheck_{arm}.json").write_text(json.dumps({"version": 1, "answers": ans, "totals": {}}))
        return d

    def test_r3_taxonomy_where_it_decides_and_a_reader_for_the_rest(self):
        """Amendment 1, option (b): the taxonomy scores 1 where eval2_idcheck finds the flagged line's identifier nonexistent; the rest
        is undecided and goes to a reader (or decide refuses)."""
        fx = self.fx
        key, man = self.through_disputes()
        half = fx.ids[:6]
        mech = self.stub_idcheck(key, half)
        tx = fx.w / "taxonomy.json"
        rc, out, err = run("taxonomy", "--r1", fx.w / "r1/findings.jsonl", "--r2", fx.w / "r2/findings.jsonl", "--disputes",
                           fx.w / "disputes.json", "--idcheck-dir", mech, "--out", tx, *fx.common())
        self.assertEqual(rc, 0, (out, err))
        t = json.loads(tx.read_text())
        self.assertEqual((t["totals"]["decided"], t["totals"]["undecided"]), (6, 6))
        self.assertEqual(sorted(t["undecided_cases"]), sorted(fx.ids[6:]))
        self.assertTrue(all(d["flagged_by"] == "r2" for d in t["decisions"]))
        for arm in ARMS:
            self.assertNotIn(arm, tx.read_text())
        self.assertNotIn("spec.zz", tx.read_text())
        base = ["decide", "--r1", fx.w / "r1/findings.jsonl", "--r2", fx.w / "r2/findings.jsonl", "--disputes", fx.w / "disputes.json",
                "--parts-manifest", fx.manifest, "--collect", fx.w / "collect.json", "--rulings", fx.rulings, "--r3-decisions", tx,
                "--r3-label", "(b) the taxonomy where it decides; (a) for the rest", *fx.common()]
        rc, out, err = run(*base, "--out", fx.w / "d0")
        self.assertNotEqual(rc, 0)                                   # 6 cases undecided and no reader
        self.assertFalse((fx.w / "d0").exists())
        rc, out, err = self.parts3("codex", "a Codex-family model other than r2's", None, "p09n", taxonomy=tx)
        self.assertEqual(rc, 0, (out, err))
        m3 = json.loads(fx.manifest3.read_text())
        self.assertEqual(sorted(c for p in m3["parts"] for c in p["cases"]), sorted(fx.ids[6:]))
        self.r3_rows(key, m3)
        rc, out, err = run("collect3", "--manifest", fx.manifest3, "--out", fx.w, *fx.common())
        self.assertEqual(rc, 0, (out, err))
        rc, out, err = run(*base, "--r3", fx.w / "r3/findings.jsonl", "--collect3", fx.w / "collect3.json", "--out", fx.w / "d1")
        self.assertEqual(rc, 0, (out, err))
        rep = json.loads((fx.w / "d1/decided.json").read_text())
        self.assertEqual(rep["arms"]["base_bf16"]["decided_by_source"], {"taxonomy": 6, "codex": 6})
        self.assertEqual(rep["arms"]["base_bf16"]["score_1_decided"], 6)
        self.assertEqual(rep["comparisons"]["p09"]["mean"], -0.5)
        self.assertEqual(rep["third_reader"]["taxonomy"]["decided"], 6)
        self.assertEqual(rep["third_reader"]["reader_cases"], sorted(fx.ids[6:]))
        rc, out, err = run("unblind", "--decided", fx.w / "d1", "--r1", fx.w / "r1/findings.jsonl", "--r2", fx.w / "r2/findings.jsonl",
                           "--r3", fx.w / "r3/findings.jsonl", "--disputes", fx.w / "disputes.json", "--check-inputs",
                           "--adjudication-out", fx.w / "adj.jsonl", "--out", fx.w / "conf.json", *fx.common())
        self.assertEqual(rc, 0, (out, err))

    def test_w130_four_readings_and_the_claim_rule(self):
        """W130: r1 alone, r2 alone, the resolved reading and P-74 are reported; holds is claimed only when both readers agree."""
        fx = self.fx
        self.read_through(side="r2")                 # r3 sides with r2: base_bf16 1 everywhere, as sft_final
        rc, out, err = self.decide(label="W130: taxonomy, then gemini-3.1-pro")
        self.assertEqual(rc, 0, (out, err))
        rep = json.loads((fx.w / "decided/decided.json").read_text())
        rd = rep["p09"]["readings"]
        self.assertEqual(set(rd), {"r1_alone", "r2_alone", "resolved", "p74", "readers_agree_on_direction"})
        self.assertEqual((rd["r1_alone"]["mean"], rd["r1_alone"]["direction"]), (-1, "worse"))
        self.assertEqual((rd["r2_alone"]["mean"], rd["r2_alone"]["direction"]), (0, "not worse"))
        self.assertEqual((rd["resolved"]["mean"], rd["resolved"]["p95"]), (0, 0))
        self.assertFalse(rd["readers_agree_on_direction"])
        self.assertTrue(rep["p09"]["holds_on_unsupported"])           # R9 holds on the resolved reading (p95 = 0)
        self.assertFalse(rep["p09"]["holds_claimed_on_unsupported"])  # r1 alone is worse: not claimed
        self.assertIn("not claimed", rep["p09"]["line"])
        self.assertEqual(set(rep["readings"]), {"p09", "re4_vs_sft", "base_vs_re4"})
        self.assertEqual(rep["amendment2"]["is_the_pinned_text"], True)
        self.assertEqual(rep["amendment3"]["is_the_pinned_text"], True)
        self.assertEqual(rep["third_reader"]["by_family"], {"codex": {"disputed_answers": 12, "agrees_with_r1": 0, "agrees_with_r2": 12}})

    def test_claim_line_words(self):
        h_ok = {"sft_final_confirmed": 1, "base_bf16_confirmed": 2, "holds_on_harm": True}
        h_no = {"sft_final_confirmed": 3, "base_bf16_confirmed": 2, "holds_on_harm": False}
        self.assertTrue(P9.p09_line(True, 0.1, h_ok).startswith("P-09: HOLDS"))
        self.assertTrue(P9.p09_line(True, 0.1, h_ok, claimed_unsupported=False).startswith("P-09: NOT CLAIMED"))
        self.assertTrue(P9.p09_line(True, 0.1, h_ok, harm_agree=False).startswith("P-09: NOT CLAIMED"))
        self.assertTrue(P9.p09_line(True, 0.1, h_no).startswith("P-09: MISS"))
        self.assertTrue(P9.p09_line(False, -0.1, h_ok).startswith("P-09: MISS"))
        self.assertTrue(P9.p09_line(True, 0.0, None, claimed_unsupported=False).startswith("P-09: PENDING"))
        self.assertEqual(P9.direction_of({"mean": 0}), "not worse")
        self.assertEqual(P9.direction_of({"mean": -0.05}), "worse")
        self.assertIsNone(P9.direction_of({"mean": None}))

    def test_harm_sheet_and_unblind(self):
        fx = self.fx
        self.read_through(harm_arm="sft_final")
        self.assertEqual(self.decide()[0], 0)
        out_dir, priv = fx.t / "harm", fx.w / ".labels.json"
        sheet_args = ["sheet", "--adjudication", fx.w / "decided/harm_adjudication.jsonl", "--map", fx.w / "decided/harm_map.json",
                      "--key", fx.key, "--items", fx.t / "items.jsonl", "--bundle", fx.bundle, "--instructions", fx.instr,
                      "--out-dir", out_dir, "--private", priv]
        rc, out, err = run(*sheet_args)
        self.assertEqual(rc, 0, (out, err))
        sheet, tsv = (out_dir / "HARM_SHEET.md").read_text(), (out_dir / "harm_verdicts.tsv").read_text()
        for arm in ARMS:
            self.assertNotIn(arm, sheet + tsv)
        self.assertNotIn("Q4", sheet)
        self.assertEqual(sheet.count("\n## R0"), 11)
        self.assertNotEqual(run(*sheet_args)[0], 0)
        ub = ["unblind", "--verdicts", out_dir / "harm_verdicts.tsv", "--private", priv, "--decided", fx.w / "decided",
              "--r1", fx.w / "r1/findings.jsonl", "--r2", fx.w / "r2/findings.jsonl", "--r3", fx.w / "r3/findings.jsonl",
              "--disputes", fx.w / "disputes.json", "--adjudication-out", fx.w / "adj.jsonl", "--out", fx.w / "conf.json"] + fx.common()
        self.assertNotEqual(run(*ub)[0], 0)           # blank verdicts
        self.assertEqual(run(*ub, "--check-inputs")[0], 0)
        lines = tsv.splitlines()
        (out_dir / "harm_verdicts.tsv").write_text("\n".join([lines[0]] + [l.split("\t")[0] + "\tyes\t" for l in lines[1:]]) + "\n")
        rc, out, err = run(*ub)
        self.assertEqual(rc, 0, (out, err))
        res = json.loads((fx.w / "conf.json").read_text())
        self.assertEqual(res["p09_harm_half"], {"sft_final_confirmed": 11, "base_bf16_confirmed": 0, "holds_on_harm": False})
        self.assertEqual(res["harm_agreement"]["r2_confirmed"], {"base_bf16": 0, "re_4bit": 0, "sft_final": 0})
        self.assertTrue(res["harm_agreement"]["r2_not_worse"])
        self.assertIn("P-09: MISS", out)
        self.assertNotEqual(run(*ub)[0], 0)           # no overwrite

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


class Rule(unittest.TestCase):
    def test_p95_end_and_harm_half(self):
        ids = [f"c{k}" for k in range(20)]
        same = {(a, i): {"score": 1 if k % 2 else 0} for a in ARMS for k, i in enumerate(ids)}
        t = P9.compact(MB.paired_test(same, "base_bf16", "sft_final", ids), "P-09")
        self.assertEqual((t["mean"], t["p95"]), (0, 0))
        self.assertTrue(t["holds_on_unsupported"])        # p95 = 0 >= 0
        worse = dict(same)
        for i in ids[:6]:
            worse[("base_bf16", i)], worse[("sft_final", i)] = {"score": 0}, {"score": 1}
        t = P9.compact(MB.paired_test(worse, "base_bf16", "sft_final", ids), "P-09")
        self.assertLess(t["p95"], 0)
        self.assertFalse(t["holds_on_unsupported"])
        self.assertTrue(P9.harm_half({"sft_final": {"confirmed": 2}, "base_bf16": {"confirmed": 2}})["holds_on_harm"])
        self.assertFalse(P9.harm_half({"sft_final": {"confirmed": 3}, "base_bf16": {"confirmed": 2}})["holds_on_harm"])
        self.assertTrue(P9.p09_line(True, 0.1, {"sft_final_confirmed": 1, "base_bf16_confirmed": 1, "holds_on_harm": True})
                        .startswith("P-09: HOLDS"))


if __name__ == "__main__":
    unittest.main()
