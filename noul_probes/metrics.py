"""Candidate A / Candidate B parity contract and benchmark report scaffold (#72). Standard library only.

Nothing here measures anything. It fixes, before any evaluation, how the systems are compared:

* Systems: Candidate A (a multi-head calibrated classifier; heads may share one encoder pass),
  Candidate B (a binary Yes/No head: the probability is the normalized Yes against No from the
  two token logits of a tokenizer that was checked to give each word one token), and the frozen
  uncalibrated #93 `local-logprobs` baseline.
* Parity: all three are scored on the same (example id, probe id) keys, the same probe
  registry digests and the same labels. A key with an unknown (null) label is not a key.
* ECE: 10 equal-width bins on [0, 1], frozen (FROZEN_ECE_BINS); a probability p goes to bin
  min(floor(10 p), 9); ECE = sum over bins of (n_bin / N) * |mean p - mean y|.
* Aggregate: pooled over every labelled (example, probe) pair (AGGREGATION); per-probe numbers
  are reported beside it, with their counts.
* AUROC: Mann-Whitney with ties counted one half; "unavailable" when the labels hold one class.
* Bars (TARGET_BARS): ECE <= 0.05; paired Brier strictly lower than the baseline on the same
  keys; end-to-end p95 <= 150 ms for all 7 probes on the actual client path; peak serving
  footprint <= 4 GB (4,000,000,000 bytes) for weights, runtime and working memory. A missed
  bar is reported, never waived.

The report says "not measured" for every number until a run under an explicit Owner GPU go and
a separate #72 ledger supplies raw measured output; render_report refuses numbers without a
ledger id and the SHA-256 of that raw output.
"""

from __future__ import annotations

import hashlib
import math
from dataclasses import dataclass
from typing import Dict, Iterable, List, Mapping, Optional, Sequence, Tuple

from . import probes as reg

NOT_MEASURED = "not measured"
UNAVAILABLE = "unavailable"
ECE_BIN_COUNT = 10
FROZEN_ECE_BINS: Tuple[float, ...] = tuple(i / ECE_BIN_COUNT for i in range(ECE_BIN_COUNT + 1))
AGGREGATION = "pooled over every labelled (example, probe) pair; per-probe beside it"
SYSTEMS = ("candidate_a", "candidate_b", "baseline_93")
SYSTEM_NAMES = {
    "candidate_a": "Candidate A: multi-head calibrated classifier",
    "candidate_b": "Candidate B: tokenizer-verified normalized binary Yes/No logprob head",
    "baseline_93": "#93 baseline: frozen uncalibrated local-logprobs",
}
TARGET_BARS = {
    "ece_max": 0.05,
    "paired_brier_vs_baseline": "strictly lower",
    "p95_ms_7_probes_max": 150.0,
    "peak_serving_bytes_max": 4_000_000_000,
}
CONDITIONS_REQUIRED = ("hardware", "precision", "load", "warm_or_cold")


class ParityError(ValueError):
    pass


# ---- metrics --------------------------------------------------------------------------------------

def _check_pairs(probs: Sequence[float], labels: Sequence[int]) -> None:
    if len(probs) != len(labels):
        raise ValueError("probabilities and labels differ in length")
    for p in probs:
        if isinstance(p, bool) or not isinstance(p, (int, float)) or not math.isfinite(p) or not 0.0 <= p <= 1.0:
            raise ValueError("a probability is not a finite number in [0, 1]")
    for y in labels:
        if y not in (0, 1) or isinstance(y, bool):
            raise ValueError("a label is not 0 or 1")


def brier(probs: Sequence[float], labels: Sequence[int]):
    _check_pairs(probs, labels)
    if not probs:
        return UNAVAILABLE
    return sum((p - y) ** 2 for p, y in zip(probs, labels)) / len(probs)


def ece_bin(p: float) -> int:
    return min(int(math.floor(p * ECE_BIN_COUNT)), ECE_BIN_COUNT - 1)


def ece(probs: Sequence[float], labels: Sequence[int]):
    _check_pairs(probs, labels)
    n = len(probs)
    if n == 0:
        return UNAVAILABLE
    sums = [[0, 0.0, 0.0] for _ in range(ECE_BIN_COUNT)]
    for p, y in zip(probs, labels):
        b = sums[ece_bin(p)]
        b[0] += 1
        b[1] += p
        b[2] += y
    return sum((c / n) * abs(sp / c - sy / c) for c, sp, sy in sums if c)


def auroc(probs: Sequence[float], labels: Sequence[int]):
    _check_pairs(probs, labels)
    pos = [p for p, y in zip(probs, labels) if y == 1]
    neg = [p for p, y in zip(probs, labels) if y == 0]
    if not pos or not neg:
        return UNAVAILABLE
    # Mann-Whitney U through average ranks (ties share a rank).
    ordered = sorted(probs)
    rank: Dict[float, float] = {}
    i = 0
    while i < len(ordered):
        j = i
        while j + 1 < len(ordered) and ordered[j + 1] == ordered[i]:
            j += 1
        rank[ordered[i]] = (i + j) / 2.0 + 1.0
        i = j + 1
    r_pos = sum(rank[p] for p in pos)
    u = r_pos - len(pos) * (len(pos) + 1) / 2.0
    return u / (len(pos) * len(neg))


# ---- parity ---------------------------------------------------------------------------------------

Key = Tuple[str, str]  # (example id, probe id)


def labelled_keys(records: Iterable[Mapping], probe_ids: Iterable[str]) -> Dict[Key, int]:
    """{(example id, probe id): 0|1} from dataset records; null (unknown) labels are left out."""
    wanted = list(probe_ids)
    out: Dict[Key, int] = {}
    for r in records:
        merged = dict(r.get("labels") or {})
        merged.update(r.get("eval_labels") or {})
        for pid in wanted:
            y = merged.get(pid)
            if y is None:
                continue
            if y not in (0, 1) or isinstance(y, bool):
                raise ParityError("a label is not 0, 1 or null")
            out[(str(r["id"]), pid)] = y
    return out


def label_digest(labels: Mapping[Key, int]) -> str:
    body = "".join(f"{e}\t{p}\t{y}\n" for (e, p), y in sorted(labels.items()))
    return hashlib.sha256(body.encode("utf-8")).hexdigest()


@dataclass(frozen=True)
class SystemScores:
    system: str
    registry_digests: Mapping[str, str]
    scores: Mapping[Key, float]


def check_parity(labels: Mapping[Key, int], systems: Sequence[SystemScores],
                 registries: Sequence[reg.Registry]) -> None:
    """Fail unless every system scored exactly the labelled keys, for the same probe registries."""
    want = {r.version: r.digest for r in registries}
    names = [s.system for s in systems]
    if sorted(names) != sorted(SYSTEMS):
        raise ParityError("parity needs Candidate A, Candidate B and the #93 baseline, once each")
    keys = set(labels)
    for s in systems:
        if dict(s.registry_digests) != want:
            raise ParityError(f"{s.system} was scored on other probe questions")
        if set(s.scores) != keys:
            raise ParityError(f"{s.system} did not score exactly the labelled keys")
        for p in s.scores.values():
            if isinstance(p, bool) or not isinstance(p, (int, float)) or not math.isfinite(p) or not 0.0 <= p <= 1.0:
                raise ParityError(f"{s.system} gave a probability outside [0, 1]")


def paired_brier_difference(labels: Mapping[Key, int], candidate: SystemScores, baseline: SystemScores):
    """Mean over keys of (candidate squared error - baseline squared error). The bar: < 0."""
    if not labels:
        return UNAVAILABLE
    total = 0.0
    for k, y in labels.items():
        total += (candidate.scores[k] - y) ** 2 - (baseline.scores[k] - y) ** 2
    return total / len(labels)


def evaluate(labels: Mapping[Key, int], system: SystemScores) -> dict:
    """Per-probe and pooled Brier, ECE and AUROC, with counts."""
    by_probe: Dict[str, Tuple[List[float], List[int]]] = {}
    for (e, pid), y in sorted(labels.items()):
        ps, ys = by_probe.setdefault(pid, ([], []))
        ps.append(float(system.scores[(e, pid)]))
        ys.append(y)
    pooled_p = [p for ps, _ in by_probe.values() for p in ps]
    pooled_y = [y for _, ys in by_probe.values() for y in ys]
    out = {"per_probe": {}, "pooled": {}}
    for pid, (ps, ys) in sorted(by_probe.items()):
        out["per_probe"][pid] = {"n": len(ys), "positives": sum(ys), "brier": brier(ps, ys), "ece": ece(ps, ys),
                                 "auroc": auroc(ps, ys)}
    out["pooled"] = {"n": len(pooled_y), "positives": sum(pooled_y), "brier": brier(pooled_p, pooled_y),
                     "ece": ece(pooled_p, pooled_y), "auroc": auroc(pooled_p, pooled_y)}
    return out


# ---- Candidate B rules ------------------------------------------------------------------------------

def verify_binary_tokens(yes_token_ids: Sequence[int], no_token_ids: Sequence[int]) -> Tuple[int, int]:
    """The ids the actual tokenizer gave for "Yes" and "No": one token each, and different.

    The tokenizer itself is run where Candidate B is measured (GPU go); this is the rule its
    output must pass. A word split into two tokens has no single-token logit and is refused.
    """
    for ids in (yes_token_ids, no_token_ids):
        if len(ids) != 1 or isinstance(ids[0], bool) or not isinstance(ids[0], int) or ids[0] < 0:
            raise ParityError("Yes and No must each be exactly one token")
    if yes_token_ids[0] == no_token_ids[0]:
        raise ParityError("Yes and No map to the same token")
    return yes_token_ids[0], no_token_ids[0]


def normalized_yes(logit_yes: float, logit_no: float) -> float:
    """P(Yes) normalized over the two tokens: exp(ly) / (exp(ly) + exp(ln)), computed stably."""
    for v in (logit_yes, logit_no):
        if isinstance(v, bool) or not isinstance(v, (int, float)) or not math.isfinite(v):
            raise ParityError("logits must be finite numbers")
    d = logit_no - logit_yes
    if d >= 0:
        e = math.exp(-d)
        return e / (1.0 + e)
    return 1.0 / (1.0 + math.exp(d))


# ---- report ---------------------------------------------------------------------------------------

def render_report(measurement: Optional[Mapping] = None) -> str:
    """The benchmark report. Without a measurement every number is "not measured".

    A measurement is accepted only with a #72 ledger id, the SHA-256 of the raw measured output
    and the run conditions; this scaffold never produces one.
    """
    if measurement is not None:
        missing = [k for k in ("ledger_id", "raw_output_sha256", *CONDITIONS_REQUIRED) if not measurement.get(k)]
        if missing or not str(measurement.get("ledger_id", "")).startswith("#72"):
            raise ParityError("a measurement needs a separate #72 ledger id, raw output SHA-256 and run conditions")
        raise ParityError("this scaffold renders no measured numbers; a measured report is a later #72 change")
    opt, ev = reg.option_scorer_v1(), reg.eval_probes_v1()
    nm = NOT_MEASURED
    lines = [
        "# #72 benchmark report: Candidate A vs Candidate B vs #93 baseline",
        "",
        f"Status: **{nm}**. No model was trained, loaded or run. Every number below is {nm} until an",
        "explicit Owner GPU go and a separate #72 ledger exist; no metric is claimed without raw measured output.",
        "",
        "Generated by `python3 -m noul_probes.metrics --report` (noul_probes/metrics.py); do not edit by hand.",
        "",
        "## Frozen comparison rules",
        "",
        f"- Probe registries: `{opt.version}` ({opt.digest[:16]}...) and `{ev.version}` ({ev.digest[:16]}..., draft).",
        "- Parity: the three systems score identical subjects, probe definitions and labels; unknown labels are excluded.",
        f"- ECE bins: {ECE_BIN_COUNT} equal-width bins on [0, 1], edges {', '.join(f'{b:.1f}' for b in FROZEN_ECE_BINS)}.",
        f"- Aggregate: {AGGREGATION}.",
        f"- AUROC: Mann-Whitney with ties as one half; `{UNAVAILABLE}` when the labels hold one class.",
        "- Candidate B: the actual tokenizer must give `Yes` and `No` one token each; P(Yes) = softmax over the two logits.",
        "- Splits: train, calibration fitting, candidate selection and final evaluation are disjoint by scenario family.",
        "- Scope: the ontology evaluation split measures held-out causal families with familiar actions, not unseen actions.",
        "  In the default build (after the Layer-1 exclusions), every action (7 of 8) and read collector (8 of 9) of the",
        "  eval split also appears in train. Train, calibration and eval each have 7 of 8 actions and 8 of 9 read collectors;",
        "  selection has 4 of 8 actions and 8 of 9 read collectors. `reset-consumer-offsets` and `inspect-consumer-group-state`",
        "  are in no split after the Layer-1 exclusions; a `--no-exclusions` build has all 8 actions and 9 read collectors in",
        "  every split.",
        "",
        "## Target bars",
        "",
        "| Bar | Target | Candidate A | Candidate B |",
        "|---|---|---|---|",
        f"| ECE (pooled) | <= {TARGET_BARS['ece_max']} | {nm} | {nm} |",
        f"| Paired Brier vs #93 baseline | {TARGET_BARS['paired_brier_vs_baseline']} | {nm} | {nm} |",
        f"| End-to-end p95, all 7 probes, actual client path | <= {TARGET_BARS['p95_ms_7_probes_max']:.0f} ms | {nm} | {nm} |",
        f"| Peak serving footprint (weights, runtime, working memory) | <= 4 GB | {nm} | {nm} |",
        "",
        "A missed bar is reported, never waived. Hardware, precision, load and warm or cold start are recorded with every measured number.",
        "",
        "## Per-probe metrics",
        "",
        "| Probe | Registry | n | Brier A | Brier B | Brier #93 | ECE A | ECE B | ECE #93 | AUROC A | AUROC B | AUROC #93 |",
        "|---|---|---|---|---|---|---|---|---|---|---|---|",
    ]
    for r in (opt, ev):
        for pid in r.ids():
            lines.append(f"| `{pid}` | {r.version} | {nm} | " + " | ".join([nm] * 9) + " |")
    lines += [
        f"| pooled | both | {nm} | " + " | ".join([nm] * 9) + " |",
        "",
        "## Latency and footprint",
        "",
        "| System | p50 ms | p95 ms | Peak serving bytes | Hardware | Precision | Load | Warm/cold |",
        "|---|---|---|---|---|---|---|---|",
    ]
    for s in SYSTEMS:
        lines.append(f"| {SYSTEM_NAMES[s]} | " + " | ".join([nm] * 7) + " |")
    lines += [
        "",
        "## Not run",
        "",
        "- No GPU (cuda, mps, mlx), no torch, no model download, no Hugging Face call.",
        "- No training of Candidate A or B; no calibration fit; no latency or memory measurement.",
        "- No Layer-2 sealed overlap check (left to the Studio Conductor under a later Owner go).",
        "",
    ]
    return "\n".join(lines)


def main(argv: Optional[Sequence[str]] = None) -> int:
    import argparse
    import sys

    p = argparse.ArgumentParser(description="#72 benchmark report scaffold (prints the not-measured report).")
    p.add_argument("--report", action="store_true", help="print the report to stdout")
    a = p.parse_args(argv)
    if not a.report:
        p.print_help()
        return 2
    sys.stdout.write(render_report())
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
