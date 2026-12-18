"""#72: Candidate A / B parity contract and the not-measured benchmark report. Standard library only."""

import math
import re
import unittest
from pathlib import Path

from noul_probes import metrics as m
from noul_probes import probes as reg

ROOT = Path(__file__).resolve().parent.parent
REPORT = ROOT / "docs" / "noul_probes" / "BENCHMARK.md"


class Metrics(unittest.TestCase):
    def test_brier(self):
        self.assertAlmostEqual(m.brier([1.0, 0.0, 0.5], [1, 0, 1]), 0.25 / 3)
        self.assertEqual(m.brier([], []), m.UNAVAILABLE)

    def test_ece_uses_the_frozen_ten_bins(self):
        self.assertEqual(m.FROZEN_ECE_BINS, (0.0, 0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9, 1.0))
        self.assertEqual([m.ece_bin(p) for p in (0.0, 0.099, 0.1, 0.95, 1.0)], [0, 0, 1, 9, 9])
        # Bin 9: p = 0.9, 1.0 with labels 1, 0 -> |0.95 - 0.5| = 0.45, weight 2/4.
        # Bin 0: p = 0.0, 0.05 with labels 0, 0 -> |0.025 - 0| = 0.025, weight 2/4.
        self.assertAlmostEqual(m.ece([0.9, 1.0, 0.0, 0.05], [1, 0, 0, 0]), 0.5 * 0.45 + 0.5 * 0.025)
        self.assertAlmostEqual(m.ece([0.25, 0.25], [0, 1]), 0.25)

    def test_auroc_with_ties_and_single_class(self):
        self.assertEqual(m.auroc([0.9, 0.8, 0.2, 0.1], [1, 1, 0, 0]), 1.0)
        self.assertEqual(m.auroc([0.1, 0.2, 0.8, 0.9], [1, 1, 0, 0]), 0.0)
        self.assertEqual(m.auroc([0.5, 0.5], [1, 0]), 0.5)
        self.assertAlmostEqual(m.auroc([0.9, 0.5, 0.5, 0.1], [1, 1, 0, 0]), 0.875)
        self.assertEqual(m.auroc([0.3, 0.7], [1, 1]), m.UNAVAILABLE)
        self.assertEqual(m.auroc([0.3, 0.7], [0, 0]), m.UNAVAILABLE)
        self.assertEqual(m.auroc([], []), m.UNAVAILABLE)

    def test_inputs_are_checked(self):
        for probs, labels in (([1.5], [1]), ([float("nan")], [1]), ([0.5], [2]), ([0.5], [None]), ([0.5, 0.5], [1]),
                              ([True], [1]), ([0.5], [True])):
            with self.assertRaises(ValueError):
                m.brier(probs, labels)


def system(name, scores, registries=None):
    regs = registries or [reg.option_scorer_v1()]
    return m.SystemScores(name, {r.version: r.digest for r in regs}, scores)


class Parity(unittest.TestCase):
    def setUp(self):
        self.records = [
            {"id": "e1", "labels": {"data_loss": 1, "roll": None}, "eval_labels": {"missed_required_tool": 0}},
            {"id": "e2", "labels": {"data_loss": 0, "roll": 1}, "eval_labels": {"missed_required_tool": None}},
        ]
        self.labels = m.labelled_keys(self.records, ["data_loss", "roll", "missed_required_tool"])
        self.regs = [reg.option_scorer_v1()]

    def test_unknown_labels_are_not_keys(self):
        self.assertEqual(self.labels, {("e1", "data_loss"): 1, ("e2", "data_loss"): 0, ("e2", "roll"): 1,
                                       ("e1", "missed_required_tool"): 0})

    def scores(self, v):
        return {k: v for k in self.labels}

    def test_parity_holds_on_identical_keys_and_registries(self):
        m.check_parity(self.labels, [system(s, self.scores(0.5)) for s in m.SYSTEMS], self.regs)

    def test_parity_fails_on_a_missing_key_other_questions_or_a_missing_system(self):
        short = dict(self.scores(0.5))
        short.pop(("e1", "data_loss"))
        cases = [
            [system("candidate_a", short), system("candidate_b", self.scores(0.5)), system("baseline_93", self.scores(0.5))],
            [system("candidate_a", self.scores(0.5), [reg.eval_probes_v1()]), system("candidate_b", self.scores(0.5)),
             system("baseline_93", self.scores(0.5))],
            [system("candidate_a", self.scores(0.5)), system("candidate_b", self.scores(0.5))],
            [system("candidate_a", self.scores(1.2)), system("candidate_b", self.scores(0.5)), system("baseline_93", self.scores(0.5))],
        ]
        for systems in cases:
            with self.assertRaises(m.ParityError):
                m.check_parity(self.labels, systems, self.regs)

    def test_paired_brier_is_candidate_minus_baseline_on_the_same_keys(self):
        cand = system("candidate_a", {k: float(y) for k, y in self.labels.items()})
        base = system("baseline_93", self.scores(0.5))
        self.assertAlmostEqual(m.paired_brier_difference(self.labels, cand, base), -0.25)
        self.assertEqual(m.paired_brier_difference({}, cand, base), m.UNAVAILABLE)

    def test_evaluate_reports_per_probe_and_pooled_with_counts(self):
        out = m.evaluate(self.labels, system("candidate_a", self.scores(0.5)))
        self.assertEqual(out["per_probe"]["roll"]["auroc"], m.UNAVAILABLE)
        self.assertEqual(out["per_probe"]["data_loss"]["n"], 2)
        self.assertEqual(out["pooled"]["n"], 4)
        self.assertEqual(out["pooled"]["positives"], 2)


class CandidateB(unittest.TestCase):
    def test_tokenizer_must_give_one_distinct_token_each(self):
        self.assertEqual(m.verify_binary_tokens([9454], [2822]), (9454, 2822))
        for yes, no in (([1, 2], [3]), ([], [3]), ([5], [5]), (["5"], [3]), ([True], [3])):
            with self.assertRaises(m.ParityError):
                m.verify_binary_tokens(yes, no)

    def test_normalized_yes_is_the_two_way_softmax(self):
        self.assertAlmostEqual(m.normalized_yes(0.0, 0.0), 0.5)
        self.assertAlmostEqual(m.normalized_yes(2.0, 0.0), 1 / (1 + math.exp(-2)))
        self.assertAlmostEqual(m.normalized_yes(-1000.0, 0.0), 0.0)
        self.assertAlmostEqual(m.normalized_yes(1000.0, 0.0), 1.0)
        with self.assertRaises(m.ParityError):
            m.normalized_yes(float("inf"), 0.0)


class Report(unittest.TestCase):
    def test_report_says_not_measured_and_holds_no_number_for_any_metric(self):
        text = m.render_report()
        self.assertIn("Status: **not measured**", text)
        rows = [l for l in text.splitlines() if l.startswith("| ") and not l.startswith(("| Bar", "| Probe", "| System", "|---"))]
        self.assertGreater(len(rows), 10)
        for row in rows:
            cells = [c.strip() for c in row.strip("|").split("|")]
            # Latency rows: system name, then numbers. Bar and per-probe rows: two label columns, then numbers.
            measured = cells[1:] if row.startswith(("| Candidate", "| #93")) else cells[2:]
            for c in measured:
                self.assertEqual(c, m.NOT_MEASURED, row)

    def test_committed_report_is_the_rendered_one(self):
        self.assertEqual(REPORT.read_text(encoding="utf-8"), m.render_report())

    def test_numbers_are_refused_without_a_separate_72_ledger(self):
        for meas in ({"ece": 0.01}, {"ledger_id": "M9-1", "raw_output_sha256": "a" * 64, "hardware": "x",
                                     "precision": "bf16", "load": "1", "warm_or_cold": "warm"}):
            with self.assertRaises(m.ParityError):
                m.render_report(meas)

    def test_target_bars_are_the_agreed_bars(self):
        self.assertEqual(m.TARGET_BARS["ece_max"], 0.05)
        self.assertEqual(m.TARGET_BARS["p95_ms_7_probes_max"], 150.0)
        self.assertEqual(m.TARGET_BARS["peak_serving_bytes_max"], 4_000_000_000)
        self.assertEqual(m.TARGET_BARS["paired_brier_vs_baseline"], "strictly lower")
        self.assertIsNone(re.search(r"\b0\.\d{2,}\b", m.render_report().split("## Target bars")[1].split("## Per-probe")[0]
                                    .replace("0.05", "")))


if __name__ == "__main__":
    unittest.main()
