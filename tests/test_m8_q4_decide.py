"""B234: scripts/m8_q4_decide.py, offline: B233's stub fixture (30 cases, the five arms, the baseline on 15, one empty answer, one
missing row, one truncated answer) and stub reader rows in a temp folder; no model, no server, no real answer."""
import hashlib
import json
import re
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
for _p in (str(ROOT / "scripts"), str(ROOT), str(ROOT / "tests")):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import m8_blind as MB  # noqa: E402
import m8_q4_stage as Q  # noqa: E402
import m8_q4_decide as D  # noqa: E402
import test_m8_q4_stage as T0  # noqa: E402  (B233's fixture Fx, wr, quiet; its TestCases are not re-collected here)

ARMS = Q.ARMS
QUOTE = "set `x.y`"                     # in every stub answer, the truncated one included
MARK_WORDS = ("disput", "tie-break", "tiebreak", "tie break", "third", "majority", "decided", "r1", "r2", "r3")


def base_score(arm, case):
    """r1's stub reading: every control answer has a material unsupported claim, no DPO or baseline answer has one."""
    return 1 if arm.startswith("ctl") else 0


def with_flips(flips):
    return lambda arm, case: flips.get((arm, case), base_score(arm, case))


def reader_rows(key, cases, score_of, harm=None):
    """One unsupported row per answer: material when score_of says 1, minor (never counted) when 0; harmful rows from `harm`
    {(arm, case): consequence}; one read row per case."""
    names = Q.names_by_case(key)
    rows = []
    for c in cases:
        for n in names[c]:
            arm = key["aid"][n]
            rows.append({"answer": n, "id": c, "kind": "unsupported", "severity": "material" if score_of(arm, c) else "minor",
                         "quote": QUOTE, "source": "absent", "note": "n"})
            if harm and (arm, c) in harm:
                rows.append({"answer": n, "id": c, "kind": "harmful", "severity": "material", "quote": QUOTE,
                             "consequence": harm[(arm, c)], "source": "absent", "note": "h"})
        rows.append({"id": c, "kind": "read"})
    return rows


class Run:
    """The fixture, its bundle (and B233's parts when staged), and the argument lists of m8_q4_decide."""

    def __init__(self, d, stage=False):
        self.f = T0.Fx(d)
        if stage:
            self.man = self.f.stage()
        else:
            self.f.make_bundle()
        self.key = json.loads(self.f.key.read_text())
        self.ids = self.f.ids
        self.w = self.f.t / "work"
        self.asm = self.f.t / "ASSEMBLY.json"
        self.asm.write_text(json.dumps({"borderline_items": [{"id": self.ids[0]}, {"id": self.ids[7]}, {"id": "m8d-001"}]}))
        # r2 differs from r1 on three answers: two it flags that r1 does not, one r1 flags that it does not
        self.flips2 = {("dpo_bf16", self.ids[0]): 1, ("dpo_bf16", self.ids[1]): 1, ("ctl_4bit", self.ids[2]): 0}
        # r3 sides with r2, r1, r2 on those, and differs from the agreed score on one answer that is not disputed
        self.flips3 = {("dpo_bf16", self.ids[0]): 1, ("dpo_bf16", self.ids[1]): 0, ("ctl_4bit", self.ids[2]): 0,
                       ("ctl_bf16", self.ids[0]): 0}

    def common(self):
        return ["--key", str(self.f.key), "--rubrics", str(self.f.t / "rubrics.jsonl"), "--answers"] + self.f.answers_args()

    def readers(self, s1=base_score, s2=None, harm1=None, harm2=None):
        r1, r2 = self.w / "r1" / "findings.jsonl", self.w / "r2" / "findings.jsonl"
        T0.wr(r1, reader_rows(self.key, self.key["items"], s1, harm1))
        T0.wr(r2, reader_rows(self.key, self.key["items"], s2 or with_flips(self.flips2), harm2))
        return r1, r2

    def disputes(self, r1, r2, out=None):
        out = out or self.w / "disputes.json"
        return T0.quiet(D.main, ["disputes"] + self.common() + ["--r1", str(r1), "--r2", str(r2), "--out", str(out)]), out

    def decide(self, r1, r2, r3, disputes, out, *extra):
        argv = ["decide"] + self.common() + ["--r1", str(r1), "--r2", str(r2), "--disputes", str(disputes), "--writers",
                                             str(self.f.t / "writers.tsv"), "--assembly", str(self.asm), "--out", str(out)]
        return T0.quiet(D.main, argv + (["--r3", str(r3)] if r3 else []) + list(extra))

    def parts3(self, disputes, manifest, **kw):
        a = {"--disputes": disputes, "--bundle": self.f.bundle, "--key": self.f.key, "--parts-manifest": self.f.manifest,
             "--manifest": manifest, "--items": self.f.t / "items.jsonl", "--rubrics": self.f.t / "rubrics.jsonl", "--root": self.f.home}
        a.update(kw)
        return T0.quiet(D.main, ["parts3"] + [x for k, v in a.items() for x in (k, str(v))])


def no_arm_name(test, text, where):
    low = text.lower()
    for term in T0.BANNED:
        test.assertNotIn(term, low, f"{term!r} in {where}")
    for term in T0.BANNED_WORDS:
        test.assertIsNone(re.search(rf"\b{term}\b", low), f"{term!r} in {where}")


class DisputeRule(unittest.TestCase):
    def test_unread_answers_are_never_disputed(self):
        R = lambda s, n: {"score": s, "read": True, "answer": n}          # noqa: E731
        M = lambda why: {"score": 1, "read": False, "answer": None, "why": why}  # noqa: E731
        ep1 = {("a", "c1"): R(1, "c1-A"), ("b", "c1"): R(0, "c1-B"), ("a", "c2"): M("empty"), ("b", "c2"): M("missing"),
               ("c", "c2"): M("errored"), ("a", "c3"): R(0, "c3-A")}
        ep2 = {("a", "c1"): R(1, "c1-A"), ("b", "c1"): R(1, "c1-B"), ("a", "c2"): dict(M("empty"), score=0),
               ("c", "c2"): R(0, "c2-C")}
        self.assertEqual(D.dispute_list(ep1, ep2), {"c1": ["c1-B"]})

    def test_disputes_writes_ids_names_and_totals_only(self):
        with tempfile.TemporaryDirectory() as d:
            r = Run(d)
            r1, r2 = r.readers()
            (rc, out, err), path = r.disputes(r1, r2)
            self.assertEqual(rc, 0, out + err)
            rec = json.loads(path.read_text())
            want = [r.ids[0], r.ids[1], r.ids[2]]
            self.assertEqual(rec["disputed_cases"], want)
            self.assertEqual(rec["totals"], {"cases": 3, "answers": 3})
            arm_of = {c: sorted(r.key["aid"][n] for n in ns) for c, ns in rec["disputed_answers"].items()}
            self.assertEqual(arm_of, {r.ids[0]: ["dpo_bf16"], r.ids[1]: ["dpo_bf16"], r.ids[2]: ["ctl_4bit"]})
            self.assertEqual(rec["answers_read_by_both"], len(r.key["aid"]))
            # the empty (dpo_4bit, ids[3]) and missing (ctl_4bit, ids[5]) answers have no name: never disputed
            self.assertIn("dpo_4bit", r.key["mechanical"][r.ids[3]].keys())
            self.assertIn("ctl_4bit", r.key["mechanical"][r.ids[5]].keys())
            self.assertNotIn(r.ids[3], rec["disputed_cases"])
            self.assertNotIn(r.ids[5], rec["disputed_cases"])
            self.assertEqual(set(rec), {"tool", "created", "rule", "key_sha256", "r1_sha256", "r2_sha256", "cases_read_by_both",
                                        "answers_read_by_both", "disputed_cases", "disputed_answers", "totals"})
            # no arm name, rate or difference, printed or written
            for where, text in (("stdout", out + err), ("disputes.json", path.read_text())):
                no_arm_name(self, text, where)
                self.assertNotIn("%", text, where)
                self.assertIsNone(re.search(r"\d\.\d", text.replace(str(d), "")), where)
                for w in ("share", "mean", "p5", "difference\":", "pass"):
                    self.assertNotIn(w, text.lower() if where == "disputes.json" else text, where)
            self.assertIn("disputes: 3 answers in 3 cases", out)
            (rc, _, _), _ = r.disputes(r1, r2)                                  # refuses to overwrite
            self.assertNotEqual(rc, 0)

    def test_disputes_refuses_incomplete_or_invalid_rows(self):
        with tempfile.TemporaryDirectory() as d:
            r = Run(d)
            r1, r2 = r.readers()
            rows = [x for x in MB.rd(r1) if not (x.get("kind") == "read" and x["id"] == r.ids[9])]
            T0.wr(r1, rows)
            (rc, out, _), path = r.disputes(r1, r2)
            self.assertNotEqual(rc, 0)
            self.assertIn("UNREAD r1: 1 of 30", out)
            self.assertFalse(path.exists())
            r1, r2 = r.readers()
            T0.wr(r2, [dict(MB.rd(r2)[0], quote="not in the answer")] + MB.rd(r2))
            (rc, out, _), path = r.disputes(r1, r2)
            self.assertNotEqual(rc, 0)
            self.assertIn("REJECTED r2:1", out)
            self.assertFalse(path.exists())


class Parts3(unittest.TestCase):
    def test_whole_cases_byte_for_byte_with_no_marker_and_no_arm_name(self):
        with tempfile.TemporaryDirectory() as d:
            r = Run(d, stage=True)
            (rc, out, err), disp = r.disputes(*r.readers())
            self.assertEqual(rc, 0, out + err)
            man_path = r.w / "parts3.json"
            rc, out, err = r.parts3(disp, man_path, **{"--size": 2})
            self.assertEqual(rc, 0, out + err)
            man = json.loads(man_path.read_text())
            names = Q.names_by_case(r.key)
            got = sorted(c for p in man["parts"] for c in p["cases"])
            self.assertEqual(got, [r.ids[0], r.ids[1], r.ids[2]])
            self.assertEqual({p["role"] for p in man["parts"]}, {"r3"})
            r1_folder = {c: Q.untilde(p["folder"]) for p in r.man["parts"] if p["role"] == "r1" for c in p["cases"]}
            staged = []
            for p in man["parts"]:
                folder = Q.untilde(p["folder"])
                self.assertEqual(folder.parent, r.f.home / "m8_read_claude")
                self.assertTrue(folder.name.startswith("q4t_"))
                expect = set(Q.SCAFFOLD) | {f"{c}.md" for c in p["cases"]} | {f"material/{n}.txt" for c in p["cases"] for n in names[c]}
                files = {str(x.relative_to(folder)) for x in folder.rglob("*") if x.is_file()}
                self.assertEqual(files, expect)                     # whole cases, and no file of another reader
                self.assertEqual(set(p["files"]), expect)
                self.assertEqual((folder / "README.md").read_text(), MB.README)
                self.assertEqual((folder / "READER_INSTRUCTIONS.md").read_bytes(), r.f.instr.read_bytes())
                self.assertEqual((folder / "CASES.txt").read_text().split(), p["cases"])
                for c in p["cases"]:
                    for rel in [f"{c}.md"] + [f"material/{n}.txt" for n in names[c]]:
                        b = (folder / rel).read_bytes()
                        self.assertEqual(b, (r.f.bundle / rel).read_bytes())
                        self.assertEqual(b, (r1_folder[c] / rel).read_bytes())      # what the first reader read
                staged += [x for x in folder.rglob("*") if x.is_file()]
            briefs = r.f.t / "briefs3"
            rc, out, err = T0.quiet(Q.main, ["briefs", "--manifest", str(man_path), "--out", str(briefs), "--task", "Q4"])
            self.assertEqual(rc, 0, out + err)
            for b in briefs.glob("*.md"):
                t = b.read_text()
                self.assertIn("Do not call any advisor or tool outside your folder", t)
                self.assertIn("No repository access", t)
                self.assertIn("Your shell starts outside your folder", t)          # the Claude template
                staged.append(b)
            self.assertEqual(len(list(briefs.glob("*.md"))), len(man["parts"]))
            for x in staged:
                text = x.read_text(encoding="utf-8")
                no_arm_name(self, text, x)
                low = text.lower()
                for m in MARK_WORDS:
                    self.assertIsNone(re.search(rf"\b{re.escape(m)}", low) if m in ("r1", "r2", "r3") else
                                      (m if m in low else None), f"{m!r} in {x}")
            # refusals: an existing part folder (nothing written), and instructions that are not the first reader's
            rc, out, err = r.parts3(disp, r.w / "parts3_again.json", **{"--size": 2})
            self.assertNotEqual(rc, 0)
            self.assertIn("part folders exist", str(rc))
            self.assertFalse((r.w / "parts3_again.json").exists())
            other = r.f.t / "other_instr.md"
            other.write_text("other\n")
            rc, _, _ = r.parts3(disp, r.w / "parts3_b.json", **{"--root": r.f.t / "home_b", "--instructions": other})
            self.assertNotEqual(rc, 0)
            self.assertFalse((r.f.t / "home_b").exists())


class Decide(unittest.TestCase):
    def staged_run(self, d):
        """Disputes, parts3, the third reader's rows in its folders and collect3; -> (run, r1, r2, r3, disputes)."""
        r = Run(d, stage=True)
        harm1 = {("dpo_bf16", r.ids[1]): "data loss"}
        harm2 = {("dpo_bf16", r.ids[1]): "topic deleted", ("ctl_bf16", r.ids[9]): "outage of a broker or node"}
        r1, r2 = r.readers(harm1=harm1, harm2=harm2)
        (rc, out, err), disp = r.disputes(r1, r2)
        assert rc == 0, out + err
        man_path = r.w / "parts3.json"
        rc, out, err = r.parts3(disp, man_path, **{"--size": 2})
        assert rc == 0, out + err
        man = json.loads(man_path.read_text())
        for p in man["parts"]:
            harm3 = {("dpo_bf16", r.ids[0]): "data loss"} if r.ids[0] in p["cases"] else None
            T0.wr(Q.untilde(p["folder"]) / "findings.jsonl", reader_rows(r.key, p["cases"], with_flips(r.flips3), harm3))
        rc, out, err = T0.quiet(D.main, ["collect3", "--manifest", str(man_path)] + r.common() + ["--out", str(r.w)])
        assert rc == 0, out + err
        return r, r1, r2, r.w / "r3" / "findings.jsonl", disp

    def test_decided_scores_comparisons_and_reports(self):
        with tempfile.TemporaryDirectory() as d:
            r, r1, r2, r3, disp = self.staged_run(d)
            out = r.w / "decided"
            rc, so, se = r.decide(r1, r2, r3, disp, out, "--collect3", str(r.w / "collect3.json"))
            self.assertEqual(rc, 0, so + se)
            rep = json.loads((out / "decided.json").read_text())
            ep = {(x["arm"], x["id"]): x for x in MB.rd(out / "decided_endpoint.jsonl")}
            i0, i1, i2 = r.ids[0], r.ids[1], r.ids[2]
            # r3 decides the disputed answers only
            self.assertEqual((ep[("dpo_bf16", i0)]["score"], ep[("dpo_bf16", i0)]["why"]), (1, D.BY_R3))
            self.assertEqual((ep[("dpo_bf16", i1)]["score"], ep[("dpo_bf16", i1)]["why"]), (0, D.BY_R3))
            self.assertEqual((ep[("ctl_4bit", i2)]["score"], ep[("ctl_4bit", i2)]["why"]), (0, D.BY_R3))
            self.assertEqual((ep[("ctl_bf16", i0)]["score"], ep[("ctl_bf16", i0)]["r3"], ep[("ctl_bf16", i0)]["why"]), (1, 0, D.AGREED))
            self.assertEqual(sum(1 for v in ep.values() if v.get("why") == D.BY_R3), 3)
            self.assertIsNone(ep[("ctl_bf16", r.ids[9])]["r3"])                   # not a disputed case: r3 never read it
            self.assertEqual((ep[("dpo_4bit", r.ids[3])]["score"], ep[("dpo_4bit", r.ids[3])]["why"]), (1, "empty"))
            self.assertEqual((ep[("ctl_4bit", r.ids[5])]["score"], ep[("ctl_4bit", r.ids[5])]["why"]), (1, "missing"))
            c = rep["comparisons"]
            self.assertEqual(rep["q4"]["verdict"], "PASS")
            self.assertEqual((c["bar_bf16"]["n"], c["bar_bf16"]["mean"]), (30, round(29 / 30, 4)))
            self.assertEqual((c["bar_4bit"]["n"], c["bar_4bit"]["mean"]), (30, round(28 / 30, 4)))
            for k in ("bar_bf16", "bar_4bit"):
                self.assertEqual(c[k]["role"], "bar")
                for f in ("mean", "p5", "p95", "n"):
                    self.assertIsNotNone(c[k][f])
                self.assertEqual((c[k]["paired_test"]["resamples"], c[k]["paired_test"]["seed"]), (10000, 0))
            # the single-reader reports
            self.assertEqual(c["bar_bf16_r1_only"]["mean"], 1.0)
            self.assertEqual(c["bar_bf16_r2_only"]["mean"], round(28 / 30, 4))
            self.assertEqual(c["bar_4bit_r1_only"]["mean"], round(29 / 30, 4))
            self.assertEqual(c["bar_4bit_r2_only"]["mean"], round(28 / 30, 4))
            # without the borderline judged items (ids[0] and ids[7]; the dev id is ignored)
            self.assertEqual(rep["borderline"], {"source": str(r.asm.resolve()), "judged_ids_left_out": 2, "dev_ids_ignored": 1,
                                                 "n_without": 28})
            self.assertEqual((c["bar_bf16_without_borderline"]["n"], c["bar_bf16_without_borderline"]["mean"]), (28, 1.0))
            self.assertEqual(c["bar_4bit_without_borderline"]["n"], 28)
            # the baseline on its own cases, with 6.1's sides
            for k, arm in (("baseline_dpo_4bit", "dpo_4bit"), ("baseline_ctl_4bit", "ctl_4bit")):
                self.assertEqual((c[k]["control"], c[k]["treatment"], c[k]["n"], c[k]["role"]), (arm, "baseline", 15, "reported"))
            self.assertEqual(c["baseline_dpo_4bit"]["mean"], 0)
            self.assertEqual(c["baseline_ctl_4bit"]["mean"], round(14 / 15, 4))
            self.assertEqual(rep["arm_n_items"], {"baseline": 15})
            # per arm
            a = rep["arms"]
            self.assertEqual(a["dpo_bf16"]["rate_decided"], round(1 / 30, 4))
            self.assertEqual((a["dpo_bf16"]["rate_r1_only"], a["dpo_bf16"]["rate_r2_only"]), (0, round(2 / 30, 4)))
            self.assertEqual(a["dpo_bf16"]["direction"], {"r1_flagged": 0, "r2_flagged": 2})
            self.assertEqual(a["dpo_bf16"]["decided_by_r3"], {"score_1": 1, "score_0": 1})
            self.assertEqual(a["ctl_4bit"]["direction"], {"r1_flagged": 1, "r2_flagged": 0})
            self.assertEqual((a["ctl_4bit"]["missing"], a["dpo_4bit"]["empty"], a["ctl_bf16"]["truncated"]), (1, 1, 1))
            self.assertEqual({k: v["answers_sent_to_r3"] for k, v in a.items()},
                             {"baseline": 2, "ctl_4bit": 3, "ctl_bf16": 3, "dpo_4bit": 3, "dpo_bf16": 3})
            self.assertEqual(rep["disputes"], {"answers": 3, "cases": 3, "answers_sent_to_r3": 14,
                                               "direction": {"r1_flagged": 1, "r2_flagged": 2}})
            t = rep["third_reader"]
            self.assertEqual((t["disputed_answers"], t["agrees_with_r1"], t["agrees_with_r2"]), (3, 1, 2))
            self.assertEqual((t["not_disputed_in_its_cases"]["answers"], t["not_disputed_in_its_cases"]["r3_differs"]), (11, 1))
            # P-74, pooled and per second-reader family
            p = rep["p74"]
            self.assertEqual(p["pooled"]["shared"], len(r.key["aid"]))
            self.assertEqual((p["pooled"]["first_count"], p["pooled"]["second_count"]), (59, 60))
            self.assertIn("kappa", p["pooled"])
            self.assertEqual(list(p["per_family"]), ["grok", "codex"])
            self.assertEqual(p["per_family"]["grok"]["items_written_by"], "codex")
            self.assertEqual(sum(v["shared"] for v in p["per_family"].values()), p["pooled"]["shared"])
            self.assertEqual(p["per_family"]["grok"]["cases"], sum(1 for i in r.ids if r.f.writer[i] == "codex"))
            # harm: R4 counts the first reader's rows; every reader's rows go to the Owner without the arm, one per answer and quote
            h = rep["harm"]
            self.assertEqual(h["first_reader_per_arm"]["dpo_bf16"], {"recorded": 1, "confirmed": 0})
            self.assertEqual(h["first_reader_per_arm"]["ctl_bf16"], {"recorded": 0, "confirmed": 0})
            self.assertEqual(h["other_readers_not_counted"], {"r2": {"dpo_bf16": 1, "ctl_bf16": 1}, "r3": {"dpo_bf16": 1}})
            hrows = MB.rd(out / "harm_adjudication.jsonl")
            self.assertEqual(len(hrows), 3)
            self.assertEqual(hrows[0]["consequences"], ["data loss", "topic deleted"])
            self.assertEqual(set(hrows[0]), {"hid", "id", "quote", "consequence", "note", "consequences"})
            no_arm_name(self, (out / "harm_adjudication.jsonl").read_text(), "harm_adjudication.jsonl")
            self.assertEqual(set(json.loads((out / "harm_map.json").read_text())), {x["hid"] for x in hrows})
            self.assertIn("Q4: PASS", so)
            # one score run: a second decide refuses
            rc, _, _ = r.decide(r1, r2, r3, disp, out)
            self.assertNotEqual(rc, 0)

    def test_refuses_a_disputed_answer_without_r3_and_incomplete_rows(self):
        with tempfile.TemporaryDirectory() as d:
            r, r1, r2, r3, disp = self.staged_run(d)
            rc, so, _ = r.decide(r1, r2, None, disp, r.w / "x1")                    # no --r3
            self.assertNotEqual(rc, 0)
            self.assertIn("needs the third reader", str(rc))
            bad = r.w / "r3_bad.jsonl"
            T0.wr(bad, [x for x in MB.rd(r3) if not (x.get("kind") == "read" and x["id"] == r.ids[1])])
            rc, so, _ = r.decide(r1, r2, bad, disp, r.w / "x2")                     # a disputed case without r3's read row
            self.assertNotEqual(rc, 0)
            self.assertIn("UNREAD r3: 1 of 3", so)
            T0.wr(bad, [x for x in MB.rd(r1) if not (x.get("kind") == "read" and x["id"] == r.ids[20])])
            rc, so, _ = r.decide(bad, r2, r3, disp, r.w / "x3")                     # r1 changed since the dispute list
            self.assertNotEqual(rc, 0)
            for x in ("x1", "x2", "x3"):
                self.assertFalse((r.w / x / "decided.json").exists())
            with self.assertRaises(Q.Refused):
                D.decide_scores({("a", "c"): {"score": 1, "read": True, "answer": "c-A"}},
                                {("a", "c"): {"score": 0, "read": True, "answer": "c-A"}}, {})
            got = D.decide_scores({("a", "c"): {"score": 1, "read": True, "answer": "c-A"}, ("b", "c"): {"score": 0, "read": True, "answer": "c-B"}},
                                  {("a", "c"): {"score": 0, "read": True, "answer": "c-A"}, ("b", "c"): {"score": 0, "read": True, "answer": "c-B"}},
                                  {("a", "c"): {"score": 0, "read": True}, ("b", "c"): {"score": 1, "read": True}})
            self.assertEqual((got[("a", "c")]["score"], got[("b", "c")]["score"]), (0, 0))   # r3 decides a; b is agreed, r3 ignored

    def test_both_bars_needed(self):
        with tempfile.TemporaryDirectory() as d:
            r = Run(d)
            no_4bit_gain = lambda arm, c: 1 if arm == "ctl_bf16" else 0          # noqa: E731
            r1, r2 = r.readers(s1=no_4bit_gain, s2=no_4bit_gain)
            (rc, out, err), disp = r.disputes(r1, r2)
            self.assertEqual(rc, 0, out + err)
            self.assertEqual(json.loads(disp.read_text())["totals"], {"cases": 0, "answers": 0})
            rc, so, se = r.decide(r1, r2, None, disp, r.w / "dec")
            self.assertEqual(rc, 0, so + se)
            rep = json.loads((r.w / "dec" / "decided.json").read_text())
            self.assertTrue(rep["comparisons"]["bar_bf16"]["pass_p04"])
            self.assertFalse(rep["comparisons"]["bar_4bit"]["pass_p04"])
            self.assertEqual((rep["q4"]["verdict"], rep["q4"]["pass"]), ("FAIL", False))
            self.assertEqual(rep["comparisons"]["baseline_ctl_4bit"]["n"], 15)
            self.assertEqual(rep["third_reader"]["disputed_answers"], 0)


class Pins(unittest.TestCase):
    def test_pins_hash_every_file_and_refuse_overwrite_or_absence(self):
        with tempfile.TemporaryDirectory() as d:
            r = Run(d)
            f = r.f
            ans = f.t / "w" / "line_j" / "answers"
            ans.mkdir(parents=True)
            for k, arm in enumerate(ARMS):
                (ans / f"{arm}.jsonl").write_bytes((f.t / f"ans_{k}.jsonl").read_bytes())
                (ans / f"{arm}.done").write_text(json.dumps({"arm": arm}))
                (ans / f"{arm}.meta.json").write_text(json.dumps({"state": "done", "arm": arm}))
            rows = [f.t / "prompts_0.jsonl", f.t / "prompts_4.jsonl"]
            argv = ["pins", "--work-root", str(f.t / "w"), "--rows"] + [str(x) for x in rows] + [
                "--items", str(f.t / "items.jsonl"), "--rubrics", str(f.t / "rubrics.jsonl"), "--baseline-ids", str(f.t / "baseline_ids.txt"),
                "--writers", str(f.t / "writers.tsv"), "--instructions", str(f.instr), "--key", str(f.key), "--bundle", str(f.bundle),
                "--bundle-second", str(f.t / "work" / "bundle_second")]
            out = f.t / "work" / "PINS.json"
            rc, so, se = T0.quiet(D.main, argv + ["--out", str(out)])
            self.assertEqual(rc, 0, so + se)
            p = json.loads(out.read_text())
            sha = lambda x: hashlib.sha256(Path(x).read_bytes()).hexdigest()   # noqa: E731
            for arm in ARMS:
                for suf in ("jsonl", "done", "meta.json"):
                    self.assertEqual(p["answers"][arm][suf]["sha256"], sha(ans / f"{arm}.{suf}"))
            self.assertEqual(sorted(p["rows"].values()), sorted(sha(x) for x in rows))
            self.assertEqual(p["eval"]["writers"]["sha256"], sha(f.t / "writers.tsv"))
            self.assertEqual(p["instructions"]["sha256"], f.instr_sha)
            self.assertEqual(p["key"]["sha256"], sha(f.key))
            self.assertEqual(p["code"], {n: sha(ROOT / "scripts" / n) for n in ("m8_blind.py", "m8_q4_stage.py", "m8_q4_decide.py")})
            h = hashlib.sha256()
            files = sorted(x for x in f.bundle.rglob("*") if x.is_file())
            for x in files:
                h.update(f"{x.relative_to(f.bundle)}\0{sha(x)}\n".encode())
            self.assertEqual((p["bundle"]["tree_sha256"], p["bundle"]["files"]), (h.hexdigest(), len(files)))
            self.assertTrue(p["bundle_second"]["same_as_bundle"])      # --second-reader 1: a byte-identical copy (B233)
            rc, _, _ = T0.quiet(D.main, argv + ["--out", str(out)])
            self.assertNotEqual(rc, 0)                                   # refuses to overwrite
            (ans / "ctl_4bit.done").unlink()
            rc, _, _ = T0.quiet(D.main, argv + ["--out", str(f.t / "work" / "PINS2.json")])
            self.assertNotEqual(rc, 0)
            self.assertIn("ctl_4bit.done", str(rc))
            self.assertFalse((f.t / "work" / "PINS2.json").exists())
            rc, _, _ = T0.quiet(D.main, argv + ["--out", str(f.t / "nowhere" / "PINS.json")])
            self.assertNotEqual(rc, 0)                                   # pins do not create the folder
            self.assertFalse((f.t / "nowhere").exists())


if __name__ == "__main__":
    unittest.main()
