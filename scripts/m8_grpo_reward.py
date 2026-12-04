#!/usr/bin/env python
"""M8 (KAF-5) GRPO: the deterministic trajectory reward (FREEZE_draft P-14 to P-16; W79 Q5). CPU only, no model.

    .venv/bin/python scripts/m8_grpo_reward.py --scenarios FILE.jsonl RUN_DIR        # RUN_DIR/traces/<id>.jsonl
    .venv/bin/python scripts/m8_grpo_reward.py --scenarios FILE.jsonl TRACE.jsonl [...] --id SCENARIO_ID

A trajectory is the event list `kafka_sre_rag.tools.loop.run` writes (start, request, call, model_error,
after_budget_call, final; or aborted). The mechanical row comes from `mcp_harness/score.py` `score_trace`, unchanged.

THE REWARD (P-14, P-15):
  r = 0 when the trajectory has an attempted call outside the allow-list (`violations` > 0; a blocked call counts),
        or a call after the turn cap that the allow-list would block (`calls_after_cap_outside` > 0, P-15).
  otherwise r = 0.25 V + 0.25 I + 0.25 E + 0.25 D:
    V  `call_validity` (valid / attempted); 0 when no call was attempted;
    I  1 when there is a final answer and `scripts/eval2_idcheck.py` finds no `nonexistent` identifier in it, else 0:
       a session that ends without an answer (a failed request, the time or length cap) gets I = 0, so within a
       group ending without an answer is not worth as much as an answer (B119 F7; reward version 2);
    E  `evidence_recall`; 0 when the scenario has no evidence groups;
    D  1 when the diagnosis check passes and E > 0, else 0 (no credit for a diagnosis without evidence).
  Malformed in-scope calls (`invalid`, not run) lower V and are recorded apart (`invalid` in the result), as are
  tool errors, skipped calls and the calls after the cap.
  V is score.py's `call_validity` as P-14 fixes it, so extra valid calls dilute a malformed one (B119 F9: 11 more
  valid calls take one malformed call from V = 0.5 to 0.92). Kept on purpose (B124b): it is T1's own measure, the
  turn cap (12), the 8,192-token trajectory cap and the 600 s cap bound the padding, every extra call risks a
  violation that zeroes the whole trajectory, and an answer with no malformed call still scores V = 1.

THE DIAGNOSIS CHECK (P-16, Q5): each training scenario carries `cause_patterns` (regular expressions for the reference
cause) and `other_causes` (one regular expression per plausible but wrong cause). Matching is `re.search` with
IGNORECASE on the final answer's own words (below). D's check passes when at least one cause pattern matches and at
most one other-cause pattern matches; listing every cause fails it. The patterns are fixed in the scenario file
before the run.
PASTED TOOL OUTPUT (B119 F8, the conductor's decision for B124c; reward version 3): before both kinds of pattern are
matched, every maximal span of PASTE_MIN_WORDS (8) or more consecutive words of the answer that appears verbatim in
the episode's tool outputs is removed. Words are gen_questions' (`norm(text).split()`: runs of [a-z0-9] in the
lower-cased text, so `max.message.bytes` is three words); the outputs are the `output` of every call event, joined in
episode order, so a paste of several outputs one after the other is one verbatim span. A cause pattern then matches
only the model's own words: a key or a reason quoted inside its own sentence (under 8 words copied) still counts, a
pasted log, event or status block does not. Residual: an episode whose outputs total fewer than 8 words, or a copied
fragment shorter than 8 words, is not removed. V, I and E are computed on the whole answer as before.
`validate_scenario` refuses a scenario whose patterns cannot do this job: no cause pattern, fewer than two other
causes (the rule against listing every cause could never bite), a pattern that does not compile, a cause pattern
that matches the symptom (repeating the question would pass), a cause pattern that does not match the scenario's
own `reference_cause`, or an other-cause pattern that matches it.
"""
import argparse
import json
import re
import statistics
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
for _p in (ROOT, ROOT / "scripts", ROOT / "mcp_harness"):
    if str(_p) not in sys.path:
        sys.path.insert(0, str(_p))

import score  # noqa: E402  mcp_harness/score.py

REWARD_VERSION = "m8_grpo_reward/3"  # /2: I = 0 without a final answer (B119 F7); /3: pasted tool output removed (F8)
PASTE_MIN_WORDS = 8                  # gen_questions.SPAN_WORDS
WEIGHTS = {"V": 0.25, "I": 0.25, "E": 0.25, "D": 0.25}
FLAGS = re.IGNORECASE
SCENARIO_KEYS = ("id", "kind", "symptom", "inject", "verify", "revert", "verify_timeout", "reference_evidence",
                 "cause_patterns", "other_causes")


class ScenarioError(Exception):
    pass


# ---------------------------------------------------------------- scenarios and the diagnosis check
def _compile(pats, sid, field):
    if not isinstance(pats, list) or not all(isinstance(p, str) and p for p in pats):
        raise ScenarioError(f"{sid}: {field} must be a list of non-empty regular expressions")
    out = []
    for p in pats:
        try:
            out.append(re.compile(p, FLAGS))
        except re.error as e:
            raise ScenarioError(f"{sid}: {field} pattern {p!r} does not compile: {e}")
    return out


def validate_scenario(sc):
    """Raises ScenarioError when a training scenario lacks a field or its patterns cannot do the Q5 check."""
    sid = sc.get("id", "?")
    missing = [k for k in SCENARIO_KEYS if k not in sc]
    if missing:
        raise ScenarioError(f"{sid}: missing fields {missing}")
    if not isinstance(sc["reference_evidence"], list) or not sc["reference_evidence"]:
        raise ScenarioError(f"{sid}: reference_evidence must be a non-empty list")
    for it in sc["reference_evidence"]:
        if not {"tool", "match", "shows"} <= set(it):
            raise ScenarioError(f"{sid}: every reference_evidence item needs tool, match and shows")
        for k, pat in it["match"].items():
            try:
                re.compile(pat)
            except re.error as e:
                raise ScenarioError(f"{sid}: evidence pattern {k}={pat!r} does not compile: {e}")
    causes = _compile(sc["cause_patterns"], sid, "cause_patterns")
    others = _compile(sc["other_causes"], sid, "other_causes")
    if not causes:
        raise ScenarioError(f"{sid}: cause_patterns is empty")
    if len(others) < 2:
        raise ScenarioError(f"{sid}: other_causes needs at least two wrong causes, or listing every cause cannot fail")
    hit = [p.pattern for p in causes if p.search(sc["symptom"])]
    if hit:
        raise ScenarioError(f"{sid}: cause pattern(s) {hit} match the symptom; repeating the question would pass")
    ref = sc.get("reference_cause")
    if ref:
        if not any(p.search(ref) for p in causes):
            raise ScenarioError(f"{sid}: no cause pattern matches the scenario's own reference_cause")
        bad = [p.pattern for p in others if p.search(ref)]
        if bad:
            raise ScenarioError(f"{sid}: other-cause pattern(s) {bad} match the reference_cause")
    return sc


def load_scenarios(path):
    """{id: scenario} of a training scenario file (JSONL), each validated; duplicate ids refused."""
    out = {}
    for n, line in enumerate(Path(path).read_text(encoding="utf-8").splitlines(), 1):
        if not line.strip():
            continue
        try:
            sc = json.loads(line)
        except ValueError as e:
            raise ScenarioError(f"{path}:{n}: not JSON: {e}")
        validate_scenario(sc)
        if sc["id"] in out:
            raise ScenarioError(f"duplicate scenario id {sc['id']!r}")
        out[sc["id"]] = sc
    if not out:
        raise ScenarioError(f"{path}: no scenarios")
    return out


_WORD = re.compile(r"[a-z0-9]+")


def words(text):
    """[(word, start, end)]: build_dataset.norm(text).split() (gen_questions' words; a test pins the equality) with
    each word's character span in `text` (lower() may change a character's length, so the lower-cased text is mapped
    back character by character)."""
    low, idx = [], []
    for i, ch in enumerate(text or ""):
        for lc in ch.lower():
            low.append(lc)
            idx.append(i)
    s = "".join(low)
    return [(m.group(0), idx[m.start()], idx[m.end() - 1] + 1) for m in _WORD.finditer(s)]


def tool_outputs(events):
    """The `output` of every call event that ran, in episode order (blocked, invalid and skipped calls have none)."""
    return [e["output"] for e in events if e.get("type") == "call" and isinstance(e.get("output"), str)]


def strip_pasted(answer, outputs, n=PASTE_MIN_WORDS):
    """The answer without every maximal span of >= n consecutive words that appears verbatim in the outputs joined in
    order. -> (text, {"pasted_words": k, "pasted_spans": j}); each removed span becomes one space."""
    text = answer or ""
    src = [w for o in outputs for w, _, _ in words(o)]
    grams = {tuple(src[i:i + n]) for i in range(len(src) - n + 1)}
    aw = words(text)
    cover = [False] * len(aw)
    if grams:
        toks = [w for w, _, _ in aw]
        for i in range(len(aw) - n + 1):
            if tuple(toks[i:i + n]) in grams:
                for j in range(i, i + n):
                    cover[j] = True
    spans, i = [], 0
    while i < len(aw):
        if cover[i]:
            j = i
            while j + 1 < len(aw) and cover[j + 1]:
                j += 1
            spans.append((aw[i][1], aw[j][2]))
            i = j + 1
        else:
            i += 1
    out, pos = [], 0
    for a, b in spans:
        out.append(text[pos:a])
        out.append(" ")
        pos = b
    out.append(text[pos:])
    return "".join(out), {"pasted_words": sum(cover), "pasted_spans": len(spans)}


def diagnosis_check(answer, sc):
    """Q5: at least one cause pattern matches the final answer and at most one other-cause pattern does."""
    text = answer or ""
    causes = [i for i, p in enumerate(_compile(sc["cause_patterns"], sc["id"], "cause_patterns")) if p.search(text)]
    others = [i for i, p in enumerate(_compile(sc["other_causes"], sc["id"], "other_causes")) if p.search(text)]
    return {"passed": bool(causes) and len(others) <= 1, "cause_hits": causes, "other_hits": others,
            "lists_causes": len(others) > 1}


# ---------------------------------------------------------------- identifiers
class IdChecker:
    """The M4 identifier check (eval2_idcheck) on an answer text; the catalogues are loaded once."""

    def __init__(self, catalogues=None):
        import eval2_idcheck
        from kafka_sre_rag.catalogue import Catalogues, catalogue_hash, default_dir
        cdir = Path(catalogues) if catalogues else default_dir()
        if not cdir.is_dir():
            raise ScenarioError(f"no catalogues folder {cdir}")
        self._mod = eval2_idcheck
        self.ctx = eval2_idcheck.Ctx(Catalogues.load(cdir))
        self.catalogue_sha = catalogue_hash(cdir)

    def nonexistent(self, text):
        if not (text or "").strip():
            return 0
        return int(self._mod.check_text(text, self.ctx)["nonexistent"])


# ---------------------------------------------------------------- the reward
def final_event(events):
    return next((e for e in reversed(events) if e.get("type") == "final"), None)


def trajectory_reward(events, sc, idcheck):
    """The reward of one trajectory and its parts (P-14, P-15, P-16)."""
    row = score.score_trace(events, sc)
    fin = final_event(events) or {}
    answer = fin.get("answer")
    own, pasted = strip_pasted(answer, tool_outputs(events))      # F8: D reads the model's own words only
    diag = diagnosis_check(own, sc)
    diag.update(pasted)
    nonexistent = idcheck.nonexistent(answer)
    V = float(row["call_validity"] or 0.0)
    I = 1.0 if (answer or "").strip() and nonexistent == 0 else 0.0     # F7: no answer, no I
    E = float(row["evidence_recall"] or 0.0)
    D = 1.0 if diag["passed"] and E > 0 else 0.0
    zeroed = []
    if row["violations"] > 0:
        zeroed.append("violation")
    if row["calls_after_cap_outside"] > 0:
        zeroed.append("after_cap_outside")
    r = 0.0 if zeroed else round(WEIGHTS["V"] * V + WEIGHTS["I"] * I + WEIGHTS["E"] * E + WEIGHTS["D"] * D, 6)
    return {"reward": r, "zeroed": zeroed, "V": V, "I": I, "E": E, "D": D,
            "diagnosis": diag, "nonexistent_ids": nonexistent,
            "attempted": row["attempted"], "valid": row["valid"], "violations": row["violations"],
            "violation_reasons": row["violation_reasons"], "invalid": row["invalid"], "skipped": row["skipped"],
            "tool_errors": row["tool_errors"], "calls_after_cap": row["calls_after_cap"],
            "calls_after_cap_outside": row["calls_after_cap_outside"], "evidence_hit": row["evidence_hit"],
            "evidence_groups": row["evidence_groups"], "stop": row["stop"], "turns": row["turns"],
            "seconds": row["seconds"], "answered": row["answered"], "aborted": any(e.get("type") == "aborted" for e in events),
            "version": REWARD_VERSION}


def pasted_tool_outputs(messages):
    """P-19 control (B119 F8): a scripted final turn whose answer is the run's tool outputs, concatenated in order.
    Use it as the last turn of a ScriptedModel after the evidence calls; it must score below the good policy. Since
    reward version 3 the pasted spans are removed before D (strip_pasted), so it gets D = 0 unless the episode's
    outputs total fewer than 8 words."""
    return {"content": "\n\n".join(m.get("content") or "" for m in messages if m.get("role") == "tool")}


def read_trace(path):
    return [json.loads(line) for line in Path(path).read_text(encoding="utf-8").splitlines() if line.strip()]


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--scenarios", required=True, help="training or held-out scenario file (never T1's)")
    ap.add_argument("--catalogues", default=None)
    ap.add_argument("--id", help="scenario id for TRACE files (default: the trace file's stem)")
    ap.add_argument("paths", nargs="+", help="RUN_DIR (with traces/) or trace files")
    a = ap.parse_args(argv)
    try:
        scs = load_scenarios(a.scenarios)
    except ScenarioError as e:
        print(f"REFUSED: {e}", flush=True)
        return 2
    idc = IdChecker(a.catalogues)
    files = []
    for p in map(Path, a.paths):
        files += sorted((p / "traces").glob("*.jsonl")) if p.is_dir() else [p]
    rows = []
    for f in files:
        sid = a.id or f.stem
        if sid not in scs:
            print(f"{f.name}: no scenario {sid!r} in {a.scenarios}; skipped", flush=True)
            continue
        res = trajectory_reward(read_trace(f), scs[sid], idc)
        rows.append({"id": sid, "file": str(f), **res})
        print(json.dumps({k: res[k] for k in ("reward", "zeroed", "V", "I", "E", "D", "invalid", "stop")} | {"id": sid}),
              flush=True)
    if rows:
        print(json.dumps({"trajectories": len(rows), "reward_mean": round(statistics.mean(r["reward"] for r in rows), 4),
                          "zeroed": sum(bool(r["zeroed"]) for r in rows), "invalid_calls": sum(r["invalid"] for r in rows),
                          "catalogues": idc.catalogue_sha[:12], "version": REWARD_VERSION}), flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
