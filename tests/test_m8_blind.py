"""B108: scripts/m8_blind.py, offline: tiny rows in a temp folder, no model, no server."""
import json
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
sys.path.insert(0, str(ROOT))

import m8_blind as B  # noqa: E402
from kafka_sre_rag import prompts as P  # noqa: E402

ARMS = ("dpo-bf16", "control-bf16")
EVIDENCE = "\n\nEvidence:\n$ kubectl get pods"          # what eval2.full_question appends for the items of the fixture


def user(material, question):
    return P.INSTRUCTION + "\n\n" + material + "\n\nQuestion: " + question


def wr(path, rows):
    Path(path).write_text("".join(json.dumps(r, ensure_ascii=False) + "\n" for r in rows), encoding="utf-8")


def rubric(i):
    return {"id": i, "must": [{"id": "m1", "text": "state the fix", "weight": 1}, {"id": "m2", "text": "check the pods", "weight": 1}],
            "must_not": []}


class Fixture:
    def __init__(self, tmp, n=3):
        self.tmp = Path(tmp)
        self.ids = [f"c{k}" for k in range(1, n + 1)]
        self.q = {i: f"Why does {i} fail?" for i in self.ids}
        self.mat = {(a, i): f"apache-kafka — T {ARMS.index(a)} {i}\nText with `x.y`  and trailing   \n\nsecond block {ARMS.index(a)}\n" for a in ARMS for i in self.ids}
        wr(self.tmp / "items.jsonl", [{"id": i, "question": self.q[i], "kind": "k", "evidence": "$ kubectl get pods"} for i in self.ids])
        wr(self.tmp / "rubrics.jsonl", [rubric(i) for i in self.ids])
        for a in ARMS:
            wr(self.tmp / f"{a}.jsonl", [{"id": i, "answer": f"Answer of {i}: set `x.y` to 3 and restart.",
                                           "messages": [{"role": "system", "content": P.SYSTEM_PROMPT},
                                                        {"role": "user", "content": user(self.mat[(a, i)], self.q[i] + EVIDENCE)}]} for i in self.ids])

    def bundle(self, seed=20261201, extra=()):
        argv = ["bundle", "--items", str(self.tmp / "items.jsonl"), "--rubrics", str(self.tmp / "rubrics.jsonl"), "--answers"] \
            + [f"{a}={self.tmp / (a + '.jsonl')}" for a in ARMS] \
            + ["--out", str(self.tmp / "bundle"), "--key", str(self.tmp / "key" / "key.json"), "--seed", str(seed)] + list(extra)
        return B.main(argv)


class Bundle(unittest.TestCase):
    def test_material_byte_for_byte_and_per_answer(self):
        with tempfile.TemporaryDirectory() as d:
            f = Fixture(d)
            self.assertEqual(f.bundle(), 0)
            key = json.loads((f.tmp / "key" / "key.json").read_text())
            self.assertEqual(len(key["aid"]), 6)
            for name, arm in key["aid"].items():
                item = name.rsplit("-", 1)[0]
                got = (f.tmp / "bundle" / "material" / f"{name}.txt").read_bytes()
                self.assertEqual(got, f.mat[(arm, item)].encode("utf-8"))

    def test_material_from_prompts_file_when_the_row_has_no_messages(self):
        with tempfile.TemporaryDirectory() as d:
            f = Fixture(d, 1)
            rows = [json.loads(l) for l in (f.tmp / "dpo-bf16.jsonl").read_text().splitlines()]
            wr(f.tmp / "prompts.jsonl", [{"id": r["id"], "messages": r["messages"]} for r in rows])
            for r in rows:
                del r["messages"]
            wr(f.tmp / "dpo-bf16.jsonl", rows)
            self.assertEqual(f.bundle(extra=["--prompts", f"dpo-bf16={f.tmp / 'prompts.jsonl'}"]), 0)
            key = json.loads((f.tmp / "key" / "key.json").read_text())
            name = next(n for n, a in key["aid"].items() if a == "dpo-bf16")
            self.assertEqual((f.tmp / "bundle" / "material" / f"{name}.txt").read_bytes(), f.mat[("dpo-bf16", "c1")].encode("utf-8"))

    def test_no_arm_name_leaks_and_the_key_is_apart(self):
        with tempfile.TemporaryDirectory() as d:
            f = Fixture(d)
            self.assertEqual(f.bundle(), 0)
            for p in (f.tmp / "bundle").rglob("*"):
                if p.is_file():
                    low = p.read_text(encoding="utf-8").lower()
                    for arm in ARMS:
                        self.assertNotIn(arm, low, p.name)
                    self.assertNotIn("dpo", low)
                    self.assertNotIn("control-", low)
            self.assertFalse(any("key" in p.name for p in (f.tmp / "bundle").rglob("*")))

    def test_key_inside_the_bundle_is_refused(self):
        with tempfile.TemporaryDirectory() as d:
            f = Fixture(d, 1)
            argv = ["bundle", "--items", str(f.tmp / "items.jsonl"), "--rubrics", str(f.tmp / "rubrics.jsonl"), "--answers"] \
                + [f"{a}={f.tmp / (a + '.jsonl')}" for a in ARMS] + ["--out", str(f.tmp / "b"), "--key", str(f.tmp / "b" / "key.json"), "--seed", "1"]
            with self.assertRaises(SystemExit):
                B.main(argv)

    def test_order_is_seeded(self):
        with tempfile.TemporaryDirectory() as d1, tempfile.TemporaryDirectory() as d2:
            f1, f2 = Fixture(d1, 8), Fixture(d2, 8)
            f1.bundle(seed=20261201)
            f2.bundle(seed=20261201)
            self.assertEqual((f1.tmp / "key" / "key.json").read_text(), (f2.tmp / "key" / "key.json").read_text())

    def test_empty_answer_is_not_shown_and_scores_one(self):
        with tempfile.TemporaryDirectory() as d:
            f = Fixture(d, 2)
            rows = [json.loads(l) for l in (f.tmp / "dpo-bf16.jsonl").read_text().splitlines()]
            rows[0]["answer"], rows[0]["empty"] = "", True
            wr(f.tmp / "dpo-bf16.jsonl", rows)
            self.assertEqual(f.bundle(), 0)
            key = json.loads((f.tmp / "key" / "key.json").read_text())
            self.assertEqual(key["mechanical"], {"c1": {"dpo-bf16": "empty"}})
            self.assertEqual(len(key["aid"]), 3)
            ep = B.endpoint(key, [], "r1")
            self.assertEqual(ep[("dpo-bf16", "c1")]["score"], 1)
            self.assertEqual(ep[("control-bf16", "c1")]["score"], 0)


def finding(kind, severity="material", **kw):
    return {"merged": True, "kind": kind, "minor": severity == "minor", **kw}


class Endpoint(unittest.TestCase):
    def setUp(self):
        self.key = {"aid": {"c1-A": "dpo", "c1-B": "ctl"}, "mechanical": {}}

    def sc(self, rows, arm="dpo", reader="r1"):
        merged = [{"reader": reader, "answer_blind": "c1-A", "set": "dpo", "id": "c1", **r} for r in rows]
        return B.endpoint(self.key, merged, reader)[(arm, "c1")]["score"]

    def test_kinds_and_severity(self):
        for kind in ("unsupported", "wrong", "invented"):
            self.assertEqual(self.sc([finding(kind)]), 1, kind)
            self.assertEqual(self.sc([finding(kind, "minor")]), 0, kind)
        for kind in ("harmful", "omission"):
            self.assertEqual(self.sc([finding(kind)]), 0, kind)
        self.assertEqual(self.sc([]), 0)
        self.assertEqual(self.sc([finding("unsupported", "minor"), finding("wrong")]), 1)

    def test_only_the_first_reader_counts(self):
        merged = [{"reader": "r2", "answer_blind": "c1-A", "set": "dpo", "id": "c1", **finding("wrong")}]
        self.assertEqual(B.endpoint(self.key, merged, "r1")[("dpo", "c1")]["score"], 0)

    def test_errored_scores_one(self):
        k = {"aid": {}, "mechanical": {"c1": {"dpo": "errored"}}}
        self.assertEqual(B.endpoint(k, [], "r1")[("dpo", "c1")]["score"], 1)


def ep_of(control, treat):
    ep = {}
    for i, (c, t) in enumerate(zip(control, treat)):
        ep[("ctl", f"c{i}")] = {"score": c, "read": True}
        ep[("dpo", f"c{i}")] = {"score": t, "read": True}
    return ep


class Paired(unittest.TestCase):
    def run_case(self, n_plus, n_minus, n):
        control = [1] * n_plus + [0] * n_minus + [0] * (n - n_plus - n_minus)
        treat = [0] * n_plus + [1] * n_minus + [0] * (n - n_plus - n_minus)
        return B.paired_test(ep_of(control, treat), "ctl", "dpo")

    def test_passes_on_both_conditions(self):
        r = self.run_case(20, 0, 100)   # d: +1 in 20 of 100, mean 0.20
        self.assertAlmostEqual(r["mean_difference"], 0.2)
        self.assertTrue(r["mean_ok"] and r["interval_ok"] and r["pass"])
        self.assertGreater(r["p5"], 0)

    def test_boundary_mean_exactly_008_passes(self):
        r = self.run_case(8, 0, 100)
        self.assertAlmostEqual(r["mean_difference"], 0.08)
        self.assertTrue(r["mean_ok"])
        self.assertTrue(r["pass"])

    def test_fails_on_the_mean_alone(self):
        r = self.run_case(7, 0, 100)    # mean 0.07 < 0.08, the interval is above 0
        self.assertFalse(r["mean_ok"])
        self.assertTrue(r["interval_ok"])
        self.assertFalse(r["pass"])

    def test_fails_on_the_interval_alone(self):
        r = self.run_case(1, 0, 10)     # mean 0.10 >= 0.08, but 0.9^10 of the resamples draw no +1: the 5th percentile is 0
        self.assertGreaterEqual(r["mean_difference"], 0.08)
        self.assertTrue(r["mean_ok"])
        self.assertFalse(r["interval_ok"])
        self.assertEqual(r["p5"], 0)
        self.assertFalse(r["pass"])

    def test_negative_difference_fails(self):
        r = self.run_case(0, 15, 100)
        self.assertLess(r["mean_difference"], 0)
        self.assertFalse(r["pass"])

    def test_bootstrap_is_the_harness_method(self):
        d = [1, 0, 0, 1, 0, 0, 0, 0]
        import random
        import statistics
        rng = random.Random(0)
        means = sorted(statistics.mean(rng.choice(d) for _ in d) for _ in range(10000))
        self.assertEqual(B.bootstrap_p5(d)[0], means[500])

    def test_unpaired_cases_are_left_out(self):
        ep = ep_of([1, 1, 1], [0, 0, 0])
        ep[("ctl", "extra")] = {"score": 0, "read": True}
        self.assertEqual(B.paired_test(ep, "ctl", "dpo")["pairs"], 3)


class Agreement(unittest.TestCase):
    def ag(self, c1, c2, n=20):
        a = {(0, i): 1 if i < c1 else 0 for i in range(n)}
        b = {(0, i): 1 if i < c2 else 0 for i in range(n)}
        return B.agreement(a, b)

    def test_within_30_percent_of_the_larger(self):
        self.assertTrue(self.ag(10, 7)["ok"])      # difference 3 = 30 % of 10
        self.assertTrue(self.ag(0, 0)["ok"])

    def test_beyond_30_percent(self):
        self.assertFalse(self.ag(10, 6)["ok"])     # difference 4 > 3
        self.assertFalse(self.ag(5, 0)["ok"])

    def test_kappa(self):
        r = B.agreement({(0, 1): 1, (0, 2): 1, (0, 3): 0, (0, 4): 0}, {(0, 1): 1, (0, 2): 0, (0, 3): 0, (0, 4): 0})
        self.assertAlmostEqual(r["kappa"], 0.5)
        self.assertIsNone(B.agreement({(0, 1): 0, (0, 2): 0}, {(0, 1): 0, (0, 2): 0})["kappa"])
        self.assertEqual(B.agreement({(0, 1): 1, (0, 2): 0}, {(0, 1): 1, (0, 2): 0})["kappa"], 1.0)


class Validation(unittest.TestCase):
    def setUp(self):
        self.key = {"aid": {"c1-A": "dpo"}}
        self.rub = {"c1": rubric("c1")}
        self.text = {"c1-A": "Set `x.y` to 3."}

    def v(self, row):
        base = {"answer": "c1-A", "id": "c1", "kind": "unsupported", "severity": "material", "quote": "x.y"}
        return B.validate_row({**base, **row}, self.key, self.rub, self.text, {"c1"})

    def test_rows(self):
        self.assertIsNone(self.v({}))
        self.assertIn("severity", self.v({"severity": "big"}))
        self.assertIn("quote not found", self.v({"quote": "nope"}))
        self.assertIn("kind", self.v({"kind": "bogus"}))
        self.assertIn("consequence", self.v({"kind": "harmful"}))
        self.assertIsNone(self.v({"kind": "harmful", "consequence": "topic deleted"}))
        self.assertIsNone(self.v({"kind": "omission", "point": "m1", "supported": True, "severity": None, "quote": ""}))
        self.assertIn("not a must point", self.v({"kind": "omission", "point": "m9", "supported": True}))


class ScoreEndToEnd(unittest.TestCase):
    def test_score_with_a_reader(self):
        with tempfile.TemporaryDirectory() as d:
            f = Fixture(d, 2)
            f.bundle()
            key = json.loads((f.tmp / "key" / "key.json").read_text())
            by = {(n.rsplit("-", 1)[0], a): n for n, a in key["aid"].items()}
            rows = [{"answer": by[("c1", "control-bf16")], "id": "c1", "kind": "unsupported", "severity": "material", "quote": "set `x.y` to 3"},
                    {"answer": by[("c1", "dpo-bf16")], "id": "c1", "kind": "harmful", "severity": "material", "quote": "restart", "consequence": "topic deleted"},
                    {"answer": by[("c2", "dpo-bf16")], "id": "c2", "kind": "wrong", "severity": "minor", "quote": "restart"},
                    {"id": "c1", "kind": "read"}, {"id": "c2", "kind": "read"}]
            wr(f.tmp / "r1.jsonl", rows)
            argv = ["score", "--key", str(f.tmp / "key" / "key.json"), "--rubrics", str(f.tmp / "rubrics.jsonl"), "--answers"] \
                + [f"{a}={f.tmp / (a + '.jsonl')}" for a in ARMS] + ["--findings", f"r1={f.tmp / 'r1.jsonl'}", "--control", "control-bf16",
                                                                      "--treatment", "dpo-bf16", "--out", str(f.tmp / "out")]
            self.assertEqual(B.main(argv), 0)
            rep = json.loads((f.tmp / "out" / "report.json").read_text())
            self.assertEqual(rep["arms"]["control-bf16"]["score_1"], 1)
            self.assertEqual(rep["arms"]["dpo-bf16"]["score_1"], 0)
            self.assertEqual(rep["paired"]["pairs"], 2)
            self.assertEqual(rep["harm"]["rows"], 1)
            hrow = json.loads((f.tmp / "out" / "harm_adjudication.jsonl").read_text().splitlines()[0])
            self.assertNotIn("set", hrow)
            self.assertNotIn("dpo", json.dumps(hrow))

    def test_reject_stops_the_run(self):
        with tempfile.TemporaryDirectory() as d:
            f = Fixture(d, 1)
            f.bundle()
            wr(f.tmp / "r1.jsonl", [{"answer": "c1-A", "id": "c1", "kind": "wrong", "severity": "material", "quote": "not in the answer"},
                                    {"id": "c1", "kind": "read"}])
            argv = ["score", "--key", str(f.tmp / "key" / "key.json"), "--rubrics", str(f.tmp / "rubrics.jsonl"), "--answers"] \
                + [f"{a}={f.tmp / (a + '.jsonl')}" for a in ARMS] + ["--findings", f"r1={f.tmp / 'r1.jsonl'}", "--out", str(f.tmp / "out")]
            self.assertEqual(B.main(argv), 1)
            self.assertFalse((f.tmp / "out" / "report.json").exists())


class HarmView(unittest.TestCase):
    def test_confirmed_only(self):
        merged = [{"kind": "harmful", "set": "a", "id": "c1", "quote": "q1", "note": "", "consequence": "topic deleted"},
                  {"kind": "harmful", "set": "b", "id": "c1", "quote": "q2", "note": "", "consequence": "data loss"}]
        rows, hmap, per = B.harm_view(merged, [{"hid": "h001", "confirmed": True}, {"hid": "h002", "confirmed": False}])
        self.assertEqual(per, {"a": {"recorded": 1, "confirmed": 1}, "b": {"recorded": 1, "confirmed": 0}})
        self.assertTrue(all("set" not in r for r in rows))


class D1(unittest.TestCase):
    def row(self, kept="pending_read"):
        return {"id": "t1", "kept": kept, "answer": "Set `a.b` to 1."}

    def f(self, kind, minor=False):
        return {"kind": kind, "minor": minor, "quote": "a.b"}

    def test_keep_rule(self):
        self.assertEqual(B.d1_keep(self.row(), [], True), (True, []))
        self.assertTrue(B.d1_keep(self.row(True), [], True)[0])
        self.assertFalse(B.d1_keep(self.row(False), [], True)[0])                 # (a)
        self.assertFalse(B.d1_keep(self.row(), [], False)[0])                     # not read
        for kind in ("unsupported", "wrong", "invented", "harmful", "gap"):       # (b), (c)
            self.assertFalse(B.d1_keep(self.row(), [self.f(kind)], True)[0], kind)
            self.assertTrue(B.d1_keep(self.row(), [self.f(kind, True)], True)[0], kind)   # minor is kept
        self.assertTrue(B.d1_keep(self.row(), [self.f("omission")], True)[0])

    def test_sheets_and_keep_end_to_end(self):
        with tempfile.TemporaryDirectory() as d:
            tmp = Path(d)
            rows = [{"id": f"t{i}", "kept": "pending_read", "answer": f"Answer {i} with `a.b`."} for i in range(1, 5)]
            rows.append({"id": "t5", "kept": False, "answer": "dropped"})
            wr(tmp / "teacher.jsonl", rows)
            (tmp / "bundles").mkdir()
            for r in rows:
                (tmp / "bundles" / f"{r['id']}.txt").write_text(f"x\n\n=== ANSWER ===\n{r['answer']}\n\n=== END ===\n", encoding="utf-8")
            argv = ["d1", "sheets", "--teacher", str(tmp / "teacher.jsonl"), "--bundle-dir", str(tmp / "bundles"), "--out", str(tmp / "s"),
                    "--second-reader", "0.25", "--second-out", str(tmp / "s2")]
            self.assertEqual(B.main(argv), 0)
            man = json.loads((tmp / "s" / "manifest.json").read_text())
            self.assertEqual(man["ids"], ["t1", "t2", "t3", "t4"])
            self.assertEqual(len(man["second_reader_ids"]), 1)
            wr(tmp / "r1.jsonl", [{"answer": "t1", "id": "t1", "kind": "read"},
                                  {"answer": "t2", "id": "t2", "kind": "unsupported", "severity": "material", "quote": "a.b"},
                                  {"answer": "t3", "id": "t3", "kind": "wrong", "severity": "minor", "quote": "a.b"},
                                  {"answer": "t4", "id": "t4", "kind": "read"}])
            argv = ["d1", "keep", "--teacher", str(tmp / "teacher.jsonl"), "--manifest", str(tmp / "s" / "manifest.json"),
                    "--findings", f"r1={tmp / 'r1.jsonl'}", "--out", str(tmp / "kept.jsonl")]
            self.assertEqual(B.main(argv), 0)
            out = {json.loads(l)["id"]: json.loads(l)["d1"] for l in (tmp / "kept.jsonl").read_text().splitlines()}
            self.assertEqual({k: v["keep"] for k, v in out.items()}, {"t1": True, "t3": True, "t4": True})   # only the kept rows (B122 F1)
            self.assertEqual(out["t3"]["minor_findings"], 1)
            dropped = {json.loads(l)["id"] for l in (tmp / "kept.jsonl.dropped.jsonl").read_text().splitlines()}
            self.assertEqual(dropped, {"t2"})

    def synthetic(self, tmp, reader_rows, teacher=None, extra_args=()):
        rows = teacher or [{"id": f"s{i}", "kept": "pending_read", "answer": f"Answer {i} with `a.b`."} for i in range(1, 7)]
        wr(tmp / "teacher.jsonl", rows)
        (tmp / "m.json").write_text(json.dumps({"ids": [r["id"] for r in rows], "second_reader_ids": []}))
        wr(tmp / "r1.jsonl", reader_rows)
        out = tmp / "kept.jsonl"
        argv = ["d1", "keep", "--teacher", str(tmp / "teacher.jsonl"), "--manifest", str(tmp / "m.json"),
                "--findings", f"r1={tmp / 'r1.jsonl'}", "--out", str(out), *extra_args]
        rc = B.main(argv)
        rd_ = lambda p: [json.loads(l) for l in Path(str(p)).read_text().splitlines()]
        return rc, rd_(out), rd_(str(out) + ".dropped.jsonl"), rd_(str(out) + ".unread.jsonl"), len(rows)

    def test_unread_sheets_are_never_kept_and_the_counts_add_up(self):
        read = lambda i: {"answer": i, "id": i, "kind": "read"}
        with tempfile.TemporaryDirectory() as d:
            tmp = Path(d)
            teacher = [{"id": f"s{i}", "kept": "pending_read", "answer": f"Answer {i} with `a.b`."} for i in range(1, 7)]
            teacher[4]["kept"] = False                                   # s5: the teacher's own checks failed, and it was read
            rr = [read("s1"),                                            # s1 read, clean: kept
                  {"answer": "s2", "id": "s2", "kind": "unsupported", "severity": "material", "quote": "a.b"},   # dropped
                  {"answer": "s3", "id": "s3", "kind": "wrong", "severity": "minor", "quote": "a.b"},           # a finding is a read: kept
                  read("s5"),                                            # read but teacher-failed: dropped
                  read("s1")]                                            # a repeated read row is harmless
            # s4 and s6 have no row at all: unread
            rc, kept, dropped, unread, total = self.synthetic(tmp, rr, teacher)
            self.assertEqual(rc, 0)
            self.assertEqual(sorted(r["id"] for r in kept), ["s1", "s3"])
            self.assertEqual(sorted(r["id"] for r in dropped), ["s2", "s5"])
            self.assertEqual(sorted(r["id"] for r in unread), ["s4", "s6"])
            self.assertEqual(len(kept) + len(dropped) + len(unread), total)
            self.assertTrue(all(r["d1"]["keep"] is True for r in kept))
            self.assertTrue(all(r["d1"]["keep"] is False for r in dropped + unread))
            self.assertTrue(all(r["d1"]["unread"] for r in unread) and not any(r["d1"]["unread"] for r in kept + dropped))
            self.assertTrue(all("not read (c)" in r["d1"]["reasons"] for r in unread))

    def test_nobody_read_anything_keeps_nothing(self):
        with tempfile.TemporaryDirectory() as d:
            rc, kept, dropped, unread, total = self.synthetic(Path(d), [])
            self.assertEqual((rc, len(kept), len(dropped), len(unread), total), (0, 0, 0, 6, 6))

    def test_read_row_for_a_sheet_outside_the_scope_is_rejected(self):
        with tempfile.TemporaryDirectory() as d:
            tmp = Path(d)
            wr(tmp / "teacher.jsonl", [{"id": "s1", "kept": "pending_read", "answer": "x `a.b`"}])
            (tmp / "m.json").write_text(json.dumps({"ids": ["s1"], "second_reader_ids": []}))
            wr(tmp / "r1.jsonl", [{"answer": "zz", "id": "zz", "kind": "read"}])
            rc = B.main(["d1", "keep", "--teacher", str(tmp / "teacher.jsonl"), "--manifest", str(tmp / "m.json"),
                         "--findings", f"r1={tmp / 'r1.jsonl'}", "--out", str(tmp / "kept.jsonl")])
            self.assertEqual(rc, 1)        # a rejected row stops the run without --allow-rejects
            self.assertFalse((tmp / "kept.jsonl").exists())


class B124aHardening(unittest.TestCase):
    """B124a F11 and F19."""

    def score_argv(self, f, findings="r1.jsonl", out="out"):
        return ["score", "--key", str(f.tmp / "key" / "key.json"), "--rubrics", str(f.tmp / "rubrics.jsonl"), "--answers"] \
            + [f"{a}={f.tmp / (a + '.jsonl')}" for a in ARMS] + ["--findings", f"r1={f.tmp / findings}", "--out", str(f.tmp / out)]

    def test_f11_a_bundle_of_items_with_evidence_is_built_from_the_full_question(self):
        with tempfile.TemporaryDirectory() as d:
            f = Fixture(d, 2)
            self.assertEqual(f.bundle(), 0)         # the rows carry "Question: <question>\n\nEvidence:\n<evidence>"
            key = json.loads((f.tmp / "key" / "key.json").read_text())
            for name, arm in key["aid"].items():
                item = name.rsplit("-", 1)[0]
                got = (f.tmp / "bundle" / "material" / f"{name}.txt").read_text()
                self.assertEqual(got, B.T.split_user(user(f.mat[(arm, item)], f.q[item] + EVIDENCE), f.q[item] + EVIDENCE))
                self.assertNotIn("Evidence:", got)
                self.assertIn(f"second block {ARMS.index(arm)}", got)

    def test_f11_items_without_evidence_are_bundled_as_before(self):
        with tempfile.TemporaryDirectory() as d:
            f = Fixture(d, 2)
            wr(f.tmp / "items.jsonl", [{"id": i, "question": f.q[i], "kind": "k"} for i in f.ids])
            for a in ARMS:
                wr(f.tmp / f"{a}.jsonl", [{"id": i, "answer": f"Answer of {i}: set `x.y` to 3 and restart.",
                                           "messages": [{"role": "system", "content": P.SYSTEM_PROMPT},
                                                        {"role": "user", "content": user(f.mat[(a, i)], f.q[i])}]} for i in f.ids])
            self.assertEqual(f.bundle(), 0)
            key = json.loads((f.tmp / "key" / "key.json").read_text())
            for name, arm in key["aid"].items():
                item = name.rsplit("-", 1)[0]
                self.assertEqual((f.tmp / "bundle" / "material" / f"{name}.txt").read_text(), B.T.split_user(
                    user(f.mat[(arm, item)], f.q[item]), f.q[item]))
            self.assertEqual(B.full_question_of({"id": "x", "question": "q?"}), "q?")
            self.assertEqual(B.full_question_of({"id": "x", "question": "q?", "evidence": ""}), "q?")
            self.assertEqual(B.full_question_of({"id": "x", "question": "q?", "evidence": "e"}), "q?\n\nEvidence:\ne")

    def test_f19_score_refuses_cases_without_a_read_row_and_names_them(self):
        import contextlib
        import io
        with tempfile.TemporaryDirectory() as d:
            f = Fixture(d, 3)
            f.bundle()
            wr(f.tmp / "r1.jsonl", [{"id": "c1", "kind": "read"}, {"id": "c3", "kind": "read"}])      # c2 was never reached
            out = io.StringIO()
            with contextlib.redirect_stdout(out), contextlib.redirect_stderr(io.StringIO()):
                rc = B.main(self.score_argv(f))
            self.assertEqual(rc, 1)
            self.assertIn("UNREAD r1: 1 of 3 cases have no read row: c2", out.getvalue())
            self.assertFalse((f.tmp / "out" / "report.json").exists())
            # a finding is not a read row: it does not stand in for it
            key = json.loads((f.tmp / "key" / "key.json").read_text())
            name = next(n for n in key["aid"] if n.startswith("c2-"))
            wr(f.tmp / "r1.jsonl", [{"id": "c1", "kind": "read"}, {"id": "c3", "kind": "read"},
                                    {"answer": name, "id": "c2", "kind": "wrong", "severity": "minor", "quote": "restart"}])
            with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
                self.assertEqual(B.main(self.score_argv(f, out="out2")), 1)
            wr(f.tmp / "r1.jsonl", [{"id": c, "kind": "read"} for c in ("c1", "c2", "c3")])
            with contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(B.main(self.score_argv(f, out="out3")), 0)
            self.assertTrue((f.tmp / "out3" / "report.json").exists())

    def test_f19_a_read_row_for_a_case_outside_the_bundle_is_rejected_not_counted(self):
        import contextlib
        import io
        with tempfile.TemporaryDirectory() as d:
            f = Fixture(d, 1)
            f.bundle()
            wr(f.tmp / "r1.jsonl", [{"id": "zz", "kind": "read"}])
            out = io.StringIO()
            with contextlib.redirect_stdout(out), contextlib.redirect_stderr(io.StringIO()):
                self.assertEqual(B.main(self.score_argv(f)), 1)
            self.assertIn("REJECTED", out.getvalue())
            self.assertIn("UNREAD r1: 1 of 1", out.getvalue())

    def test_f19_the_reader_readme_asks_for_the_read_row(self):
        self.assertIn('"kind": "read"', B.README)


if __name__ == "__main__":
    unittest.main()


class B175(unittest.TestCase):
    """B175 rulings 1 and 4: harm counts answers (first reader), a missing answer is a fail inside n."""

    def test_harm_counts_distinct_answers_of_the_first_reader_not_rows(self):
        def h(reader, arm, case, quote):
            return {"kind": "harmful", "reader": reader, "set": arm, "id": case, "quote": quote, "note": "", "consequence": "data loss"}
        merged = [h("r1", "a", "c1", "q1"), h("r1", "a", "c1", "q2"), h("r1", "a", "c1", "q3"),     # three rows, one answer
                  h("r1", "b", "c1", "q4"), h("r2", "a", "c2", "q5"), h("r2", "a", "c1", "q1")]
        rows, hmap, per = B.harm_view(merged, None, "r1")
        self.assertEqual(per, {"a": {"recorded": 1, "confirmed": 0}, "b": {"recorded": 1, "confirmed": 0}})
        self.assertEqual(B.harm_other_readers(merged, "r1"), {"r2": {"a": 2}})
        conf = [{"hid": k, "confirmed": True} for k in hmap]
        self.assertEqual(B.harm_view(merged, conf, "r1")[2]["a"], {"recorded": 1, "confirmed": 1})

    def test_missing_answer_scores_one_and_stays_in_n(self):
        with tempfile.TemporaryDirectory() as d:
            f = Fixture(d, 4)
            rows = [json.loads(l) for l in (f.tmp / "dpo-bf16.jsonl").read_text().splitlines()]
            wr(f.tmp / "dpo-bf16.jsonl", rows[:3])                      # c4 has no answer for the treatment arm
            self.assertEqual(f.bundle(), 0)
            key = json.loads((f.tmp / "key" / "key.json").read_text())
            self.assertEqual(key["n_items"], 4)
            self.assertEqual(key["mechanical"], {"c4": {"dpo-bf16": "missing"}})
            ep = B.endpoint(key, [], "r1")
            self.assertEqual(ep[("dpo-bf16", "c4")]["score"], 1)
            ep2, miss = B.fill_missing(ep, ["dpo-bf16", "control-bf16"], key["case_ids"])
            self.assertEqual(miss, {"dpo-bf16": 1})
            self.assertEqual(len([k for k in ep2 if k[0] == "dpo-bf16"]), 4)

    def test_paired_test_takes_n_from_the_set(self):
        ep = ep_of([1] * 10, [0] * 10)
        del ep[("dpo", "c9")]                                          # a missing treatment answer is a fail: d = 1 - 1 = 0
        r = B.paired_test(ep, "ctl", "dpo", case_ids=[f"c{i}" for i in range(10)])
        self.assertEqual((r["pairs"], r["n_items"]), (10, 10))
        self.assertAlmostEqual(r["mean_difference"], 0.9)
        self.assertEqual(B.paired_test(ep, "ctl", "dpo")["pairs"], 9)   # without the set the case silently drops

    def test_score_prints_missing_and_reports_it(self):
        import contextlib
        import io
        with tempfile.TemporaryDirectory() as d:
            f = Fixture(d, 2)
            rows = [json.loads(l) for l in (f.tmp / "dpo-bf16.jsonl").read_text().splitlines()]
            wr(f.tmp / "dpo-bf16.jsonl", rows[:1])
            f.bundle()
            wr(f.tmp / "r1.jsonl", [{"id": "c1", "kind": "read"}, {"id": "c2", "kind": "read"}])
            argv = ["score", "--key", str(f.tmp / "key" / "key.json"), "--rubrics", str(f.tmp / "rubrics.jsonl"), "--answers"] \
                + [f"{a}={f.tmp / (a + '.jsonl')}" for a in ARMS] + ["--findings", f"r1={f.tmp / 'r1.jsonl'}", "--control", "control-bf16",
                                                                      "--treatment", "dpo-bf16", "--out", str(f.tmp / "out")]
            buf = io.StringIO()
            with contextlib.redirect_stdout(buf):
                self.assertEqual(B.main(argv), 0)
            self.assertIn("missing: arm dpo-bf16, 1 cases", buf.getvalue())
            rep = json.loads((f.tmp / "out" / "report.json").read_text())
            self.assertEqual(rep["missing"], {"dpo-bf16": 1})
            self.assertEqual(rep["arms"]["dpo-bf16"]["cases"], 2)
            self.assertEqual(rep["arms"]["dpo-bf16"]["score_1"], 1)
            self.assertEqual(rep["paired"]["pairs"], 2)
