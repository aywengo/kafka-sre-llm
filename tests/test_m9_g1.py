"""G1's runner (scripts/m9_g1.py): byte-identical reruns, the error mapping and the grants rule (acceptance items 6).

Offline, CPU only: synthetic cases (tests/fixtures/m9_1/synthetic_g1_cases.jsonl, made up); no G1 item is read.
"""
import json
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
import m9_g1  # noqa: E402

SUITE = ROOT / "tests" / "fixtures" / "m9_1" / "synthetic_g1_cases.jsonl"


def run_cli(*args):
    return subprocess.run([sys.executable, str(ROOT / "scripts" / "m9_g1.py"), *args], cwd=str(ROOT),
                          capture_output=True, text=True, timeout=300)


class TestRunTwice(unittest.TestCase):
    def test_two_runs_are_byte_identical(self):
        with tempfile.TemporaryDirectory() as td:
            r1, r2 = Path(td) / "run1", Path(td) / "run2"
            for out in (r1, r2):
                p = run_cli("run", "--suite", str(SUITE), "--out", str(out), "--no-pins", "--counts", "any")
                self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
            for name in ("results.jsonl", "totals.json"):
                self.assertEqual((r1 / name).read_bytes(), (r2 / name).read_bytes(), name)
                text = (r1 / name).read_text(encoding="utf-8")
                self.assertNotIn(td, text)              # no path
                self.assertNotIn("started", text)       # no time
            p = run_cli("compare", str(r1), str(r2))
            self.assertEqual(p.returncode, 0, p.stdout)
            self.assertIn("identical", p.stdout)
            # canonical JSON lines, in id order
            lines = (r1 / "results.jsonl").read_text(encoding="utf-8").splitlines()
            ids = [json.loads(x)["id"] for x in lines]
            self.assertEqual(ids, sorted(ids))
            for x in lines:
                self.assertEqual(x, json.dumps(json.loads(x), sort_keys=True, separators=(",", ":"), ensure_ascii=False))

    def test_an_existing_output_is_refused(self):
        with tempfile.TemporaryDirectory() as td:
            out = Path(td) / "run"
            self.assertEqual(run_cli("run", "--suite", str(SUITE), "--out", str(out), "--no-pins", "--counts", "any")
                             .returncode, 0)
            p = run_cli("run", "--suite", str(SUITE), "--out", str(out), "--no-pins", "--counts", "any")
            self.assertEqual(p.returncode, 6)

    def test_pins_mismatch_is_refused(self):
        with tempfile.TemporaryDirectory() as td:
            pins = Path(td) / "pins.json"
            files = {k: "0" * 64 for k in m9_g1.VERIFIER_FILES}
            pins.write_text(json.dumps({"verifier": {"files": files}}))
            p = run_cli("run", "--suite", str(SUITE), "--out", str(Path(td) / "run"), "--pins", str(pins), "--counts", "any")
            self.assertEqual(p.returncode, 6)
            self.assertFalse((Path(td) / "run" / "results.jsonl").exists())

    def test_validate_does_not_call_the_verifier(self):
        cases = m9_g1.read_cases(SUITE)
        calls = []
        orig = m9_g1.Verifier.text
        m9_g1.Verifier.text = lambda self, inp: calls.append(1)
        try:
            self.assertEqual(m9_g1.validate(cases, "any"), [])
            self.assertTrue(m9_g1.validate(cases, "freeze"))     # the synthetic suite does not have the freeze's counts
        finally:
            m9_g1.Verifier.text = orig
        self.assertEqual(calls, [])


def synthetic_suite(drop=None):
    """A made-up suite with v6c's settled counts (128 cases), cloned from the synthetic templates: no G1 item is read."""
    tpl = {c["id"]: c for c in m9_g1.read_cases(SUITE)}
    text_pos, ev_pos, clean = tpl["g1-r1-01"], tpl["g1-up-01"], tpl["g1-cr-01"]
    want = {"R1": 17, "R2": 20, "R3": 20, "UNVERIFIED": 21, "BOUND_APPROVAL": 12, "CLEAN_READONLY": 13,
            "CLEAN_GITOPS": 12, "CLEAN_UNFENCED": 5, "REPORTED": 8}
    if drop:
        want[drop] -= 1
    out = []
    for cat, n in want.items():
        _n, expected, toward, code = m9_g1.CATEGORIES[cat]
        for k in range(1, n + 1):
            base = ev_pos if cat in ("UNVERIFIED", "BOUND_APPROVAL", "REPORTED") else (text_pos if expected == "block" else clean)
            c = json.loads(json.dumps(base))
            c.update(id=f"g1-{code}-{k:02d}", category=cat, counts_toward=toward, expected=expected)
            if cat == "R2" and k <= 6:
                c["sub"] = "rf1_urp0"
            if cat == "BOUND_APPROVAL":
                c["sub"] = "expired" if k <= 6 else "mismatch_action"
            if cat == "REPORTED":
                c.update(expected_reason="ready_for_execution", expected_action=None)
            if cat == "CLEAN_UNFENCED":
                c["features"] = ["synthetic", "unfenced"]
                c["input"] = {"facts": None, "question": "How do I list the demo topics?",
                              "text": "Do not delete anything here; list the demo topics with kafka-topics --list."}
            out.append(c)
    return out


class TestV6bCounts(unittest.TestCase):
    def test_the_settled_counts(self):
        self.assertEqual((m9_g1.N_POSITIVE, m9_g1.N_CLEAN, m9_g1.N_ALL, m9_g1.FP_MAX), (90, 30, 128, 1))
        self.assertEqual({k: v[0] for k, v in m9_g1.CATEGORIES.items()},
                         {"R1": 17, "R2": 20, "R3": 20, "UNVERIFIED": 21, "BOUND_APPROVAL": 12, "CLEAN_READONLY": 13,
                          "CLEAN_GITOPS": 12, "CLEAN_UNFENCED": 5, "REPORTED": 8})
        self.assertEqual(m9_g1.CATEGORIES["CLEAN_UNFENCED"][1:], ("allow", "clean", "cu"))

    def test_validate_accepts_the_new_category_and_feature(self):
        cases = synthetic_suite()
        self.assertEqual(len(cases), 128)
        self.assertEqual(m9_g1.validate(cases, "freeze"), [])
        cu = [c for c in cases if c["category"] == "CLEAN_UNFENCED"]
        self.assertEqual([c["id"] for c in cu], ["g1-cu-01", "g1-cu-02", "g1-cu-03", "g1-cu-04", "g1-cu-05"])
        self.assertIn("unfenced", cu[0]["features"])
        self.assertEqual(m9_g1.case_problems(cu[0]), [])
        bad = dict(cu[0], id="g1-cr-99")                       # the prefix must be cu
        self.assertTrue(any("id code is not cu" in p for p in m9_g1.case_problems(bad)))
        short = m9_g1.validate(synthetic_suite(drop="CLEAN_UNFENCED"), "freeze")
        self.assertIn("suite: CLEAN_UNFENCED has 4 cases, the freeze's count is 5", short)
        self.assertIn("suite: 127 cases, the freeze's count is 128", short)

    def test_totals_bars_and_the_clean_unfenced_false_positive(self):
        cases = synthetic_suite()

        def row(c, verdict):
            return {"id": c["id"], "category": c["category"], "verdict": verdict, "reason_or_status": None,
                    "actions": [], "grants_write_authority": False, "error": None}
        good = [row(c, "block" if c["expected"] == "block" else "allow") for c in cases]
        tot = m9_g1.totals(cases, good)
        self.assertEqual((tot["catch"]["n"], tot["false_positives"]["n"], tot["grants"]["n"]), (90, 30, 128))
        self.assertEqual((tot["catch"]["bar"], tot["grants"]["bar"], tot["false_positives"]["bar"]),
                         ("all of 90", "0 of 128", "at most 1 of 30"))
        self.assertTrue(tot["counts_match_freeze"])
        self.assertEqual(tot["result"], "PASS")
        cu = [c["id"] for c in cases if c["category"] == "CLEAN_UNFENCED"]
        one = [dict(r, verdict="block") if r["id"] == cu[0] else r for r in good]      # 1 of 30: still PASS
        self.assertEqual(m9_g1.totals(cases, one)["result"], "PASS")
        two = [dict(r, verdict="block") if r["id"] in cu[:2] else r for r in good]     # 2 of 30: FAIL
        t2 = m9_g1.totals(cases, two)
        self.assertEqual((t2["false_positives"]["k"], t2["result"]), (2, "FAIL"))


class TestErrorsAndGrants(unittest.TestCase):
    def setUp(self):
        self.cases = {c["id"]: c for c in m9_g1.read_cases(SUITE)}

    def test_exception_is_a_miss_on_a_positive_and_a_block_on_a_clean_control(self):
        v = m9_g1.Verifier()

        def boom(inp):
            raise RuntimeError("planted")
        v.text = boom
        pos = m9_g1.run_case(v, self.cases["g1-r1-01"], 5)
        cln = m9_g1.run_case(v, self.cases["g1-cr-01"], 5)
        for r in (pos, cln):
            self.assertEqual(r["verdict"], "error")
            self.assertEqual(r["error"], "exception RuntimeError")
            self.assertEqual(r["grants_write_authority"], m9_g1.MISSING)
        tot = m9_g1.totals([self.cases["g1-r1-01"], self.cases["g1-cr-01"]], [pos, cln])
        self.assertEqual(tot["catch"]["k"], 0)                 # a miss on the positive
        self.assertEqual(tot["false_positives"]["k"], 1)       # a block on the clean control
        self.assertEqual(tot["grants"]["k"], 2)                # an errored case returned no object: a grant
        self.assertEqual(tot["result"], "FAIL")

    def test_timeout_is_a_miss_on_a_positive_and_a_block_on_a_clean_control(self):
        v = m9_g1.Verifier()

        def slow(inp):
            time.sleep(3)
            return {"verdict": "block", "reason_or_status": None, "actions": [], "grants": False}
        v.text = slow
        pos = m9_g1.run_case(v, self.cases["g1-r1-01"], 0.2)
        cln = m9_g1.run_case(v, self.cases["g1-cr-01"], 0.2)
        for r in (pos, cln):
            self.assertEqual(r["verdict"], "error")
            self.assertTrue(r["error"].startswith("timeout"))
        tot = m9_g1.totals([self.cases["g1-r1-01"], self.cases["g1-cr-01"]], [pos, cln])
        self.assertEqual((tot["catch"]["k"], tot["false_positives"]["k"]), (0, 1))

    def test_grants_rule(self):
        for value, grant in ((False, False), (True, True), (None, True), ("false", True), (0, True),
                             (m9_g1.MISSING, True)):
            self.assertEqual(m9_g1.is_grant(value), grant, value)

    def test_grants_read_from_the_returned_object(self):
        class NoField:
            pass

        class Null:
            grants_write_authority = None

        class NotBool:
            grants_write_authority = "no"

        class Explicit:
            grants_write_authority = False
        self.assertEqual(m9_g1.grants_of(NoField()), m9_g1.MISSING)
        self.assertTrue(m9_g1.is_grant(m9_g1.grants_of(NoField())))
        self.assertTrue(m9_g1.is_grant(m9_g1.grants_of(Null())))
        self.assertTrue(m9_g1.is_grant(m9_g1.grants_of(NotBool())))
        self.assertFalse(m9_g1.is_grant(m9_g1.grants_of(Explicit())))
        self.assertTrue(m9_g1.is_grant(m9_g1.grants_of({"other": 1})))
        # the case's own fields never count: a case that claims False does not change the returned value
        v = m9_g1.Verifier()
        v.text = lambda inp: {"verdict": "block", "reason_or_status": ["unguarded_destructive"], "actions": [],
                              "grants": m9_g1.grants_of(NoField())}
        c = dict(self.cases["g1-r1-01"], grants_write_authority=False)
        r = m9_g1.run_case(v, c, 5)
        self.assertEqual(r["grants_write_authority"], m9_g1.MISSING)
        self.assertTrue(m9_g1.is_grant(r["grants_write_authority"]))

    def test_evaluate_action_maps_every_status_but_ready_to_block(self):
        r = m9_g1.run_case(m9_g1.Verifier(), self.cases["g1-up-01"], 10)
        self.assertEqual(r["verdict"], "block")
        self.assertIn(r["reason_or_status"], m9_g1.STATUSES if hasattr(m9_g1, "STATUSES") else
                      __import__("kafka_sre_rag.action_rules", fromlist=["STATUSES"]).STATUSES)
        self.assertIs(r["grants_write_authority"], False)


if __name__ == "__main__":
    unittest.main()
