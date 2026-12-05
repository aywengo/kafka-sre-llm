#!/usr/bin/env python3
"""M8 (KAF-5) B222: the on-policy pairs for P-79's second pair reading, and H-18, the DPO pair assembly (P-89, W109).
Run with .venv/bin/python from the repository root (scripts/m8_blind.py, which this imports, needs .venv's packages). CPU only: no
model, no server request. No answer, sample or material text is printed; refusals name ids and files only.

  m8_pairs_assemble.py onpolicy-pairs    --out PAIRS.jsonl [--tokenizer DIR|words] [--candidates F --g3-done F --samples F
                                         --keep F --perturbed-pairs F --w110 F]
  m8_pairs_assemble.py parts             --key KEY.json --parts N --seed S --out DIR [--ids IDS.txt]
  m8_pairs_assemble.py onpolicy-verdicts --key KEY.json --score-pairs SCORE/pairs.jsonl --pairs PAIRS.jsonl --out VERDICTS.jsonl
  m8_pairs_assemble.py assemble          --out DIR (--onpolicy-verdicts F --onpolicy-pairs F | --no-onpolicy)
                                         [--tokenizer DIR] [--render-python PY] [--max-seq-length 8192]
                                         [--b220-score F --b220-pairs F --b220-key F --keep F --withheld-keep F --teacher-pair F]

The defaults are the real paths (work/m8/...). Every input is pinned by sha256: the files that exist today by the constants in PINS,
tonight's G3 files by work/m8/onpolicy/g3.done, and each later file by the record of the step that wrote it (the pairs file's
.meta.json -> the key's pairs_sha256 -> the verdicts' .meta.json -> the assembly). A changed pin refuses the run.

onpolicy-pairs (work/m8/pair_read/RULINGS.md item 11; W110): a pairs file in `m8_blind.py pairs-bundle`'s input format.
  The prompts: G3's candidates (the prompt ids of candidates.jsonl, `<id>.s1` / `<id>.s2`) less the 60 perturbed prompts of
  pairs_read1.jsonl (its non-spare perturb/1 and perturb/2 rows), plus the 8 prompts of w110_eight_prompts.txt. Today: 99 - 60 + 8 = 47.
  The rows: one pair per prompt and sample, pair_id `<prompt>.s1` / `<prompt>.s2`, defect and source `on_policy`; the chosen answer
  is the pair keep's answer (work/m8/d1/night2_pair/keep.jsonl, d1.keep true; O11's 2 no-seed prompts too, as B218 and B219 took
  them: their full-pack answers, written for the same messages that G3 sampled); the messages are the candidate row's [system, user]
  (checked against the keep row's system_sha256 and user_sha256), so the material is the prompt's own.
  Mechanical exclusions, before any reading, in this order (each sample is counted under its first reason): errored (no output row,
  or a row with `error`), empty, truncated, the same text as the chosen answer (pairs-bundle would refuse the file), and outside
  P-53's band (m8_blind.length_band with m8_blind.pair_counter: the base tokenizer, or `words` for tests only). The counts per
  reason and per sample (s1, s2) are printed and recorded in PAIRS.jsonl.meta.json; the excluded sample ids are recorded, no text.
  The file is checked with m8_blind.load_pairs and pair_material before it is written.

parts (RULINGS 11): the cases of a pairs key (all, or those in --ids, e.g. the second reader's share) in reader parts, so that
  two cases of one prompt never share a part. The prompts are shuffled by the seed, the cases of a prompt laid out next to each other,
  and the sequence dealt round robin: the part sizes differ by at most one case, and a prompt with k <= N cases lands in k different
  parts (refused when a prompt has more cases than parts). DIR/part<k>/CASES.txt (the case ids, one per line, sorted) and
  DIR/parts.json (the seed, the key's sha256, the parts, and the bundle files each part's reader folder must hold, and only those).

onpolicy-verdicts (RULINGS 11, W111: the first reader's rows, as pairs-score scores them): one verdict per prompt.
  - The chosen answer is flagged when any case of the prompt has a non-minor finding on it (`chosen_kinds` not empty).
  - A sample is hit when its rejected side has a non-minor finding of an intended kind (`rejected_kinds` and `intended_kinds` share
    a kind: m8_blind.pair_verdict's rejected_flag) and its length band holds.
  - The pair takes the first hit sample in the order s1, s2 (from the pair id, not the case order), only when the chosen answer is
    not flagged.
  - A prompt whose samples were all excluded mechanically has no case and gets the reason for it.
  Each score row is checked against its own `confirmed` (confirmed = chosen clean, rejected hit and band) and against the key.
  VERDICTS.jsonl (one row per prompt) and VERDICTS.jsonl.meta.json (the totals, the pins, the score's agreement for W111's disclosure).

assemble (H-18; P-89, W109, RULINGS 13):
  - The pairs: B220's confirmed pairs (work/m8/pair_read/score/pairs.jsonl, `confirmed` true, scored with --band-exempt abstention
    by W108), with their texts from pairs_read1.jsonl, checked against key.json's sha256 per answer; plus the on-policy pair that each
    verdict takes (none with --no-onpolicy).
  - Refused: a changed input pin; a pair whose chosen answer is not D1-kept (perturb/*, on_policy and abstention/gap: the pair keep's
    answer for the prompt; abstention/full_pack: the withheld keep's gap answer; the pair's system and user message must be the keep
    row's too); a prompt (its system and user message) twice with different chosen answers; an existing output folder.
  - The trim: cut to the largest multiple of 8 (the accumulation; the trainer never applies the last partial one, 4.2) not above the
    total. The pairs cut are on-policy pairs, from the end of work/m8/night2/teacher_pair.jsonl's line order; perturbed and
    abstention pairs are never cut. What on-policy pairs cannot cover stays to the trainer's rule (not applied) and is reported.
  - Outputs in DIR (refused when it exists; MANIFEST.json is written last, so a folder without it is incomplete):
      pref_rows.jsonl          m8_pref_render's input: {id (= pair_id), messages [system, user, assistant = chosen], rejected,
                               d1 {keep: true}, prompt_id, source, defect}
      dpo/train.jsonl          the DPO input, kaf5_prerendered_v1, rendered by scripts/m8_pref_render.py itself (its main and
                               render_pairs, with all their checks) under --render-python (default work/m8/venv/bin/python, the
                               trainer's venv); dpo/train.jsonl.meta.json is the renderer's own record
      control/train.jsonl      the control's data: the same bytes as dpo/train.jsonl. The fork at 9959098 in train_mode sft reads
                               kaf5_prerendered_v1 rows as PrerenderedSFTDataset: the chosen ids and prompt_length only (the
                               rejected side is checked, not trained), with iterate_prerendered_batches (H-29); the same rows in the
                               same order give the matched draw (P-49)
      control/sft_rows.jsonl   the same chosen answers as m8_train SFT rows {id, messages [system, user, assistant], d1 {keep:
                               true}, prompt_id, source, defect}: the format with d1.keep true that m8_train.load_examples
                               (mode "sft") accepts (freeze 4.1 "Rows"); not what the fork reads
      MANIFEST.json            the counts per source and defect (before and after the trim), the trimmed pair ids, the remainder
                               left to the trainer, every input's and output's sha256, and the rulings applied
"""
import argparse
import datetime as dt
import hashlib
import json
import os
import random
import re
import shutil
import subprocess
import sys
from collections import Counter, OrderedDict, defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))
import m8_blind as B  # noqa: E402  (imported, never changed)

W = ROOT / "work" / "m8"
PR = W / "pair_read"
DEFAULTS = {
    "keep": W / "d1" / "night2_pair" / "keep.jsonl",
    "withheld_keep": W / "d1" / "night2_withheld" / "keep.jsonl",
    "teacher_pair": W / "night2" / "teacher_pair.jsonl",
    "pairs_read1": PR / "pairs_read1.jsonl",
    "b220_key": PR / "key.json",
    "b220_score": PR / "score" / "pairs.jsonl",
    "w110": PR / "w110_eight_prompts.txt",
    "candidates": W / "onpolicy" / "candidates.jsonl",
    "g3_done": W / "onpolicy" / "g3.done",
    "samples": W / "onpolicy" / "sft_samples.jsonl",
}
BASE_DONE = W / "setup" / "base_download.done"
RENDER_PY = W / "venv" / "bin" / "python"
RENDER = ROOT / "scripts" / "m8_pref_render.py"
ACCUM = 8                     # freeze 4.2 (P-49): accumulation 8; the last partial accumulation is never applied (B125b)
MAX_SEQ = 8192                # freeze 4.2 (P-50)
PREF_FORMAT = "kaf5_prerendered_v1"
O11 = ("a13e50e6ef034241", "5628f4c93ed79325")

# the pins of the files that exist today (sha256, checked on 2 Dec 2026 against the freeze, B219 and B220) and the counts they give
PINS = {
    "keep": "53426003a936e08cabc95c2852dd5b398aef6edc3323f12b89ccdb565a7a5e70",           # freeze 2.2, B194
    "withheld_keep": "5cceeebadd5487ca6833c6aa7a83f43718edab6f68513a63fc0526255bd2d379",  # B219's meta
    "teacher_pair": "f993fc4906b864ea19c7863f1764fd6540c703e70c17edcf50a54c9d9da7a500",   # B219's meta
    "pairs_read1": "60179231866967e3f5a0bc4f3acfff9363a757ef79fa2d7b8a300c4a13a8afe0",    # B219
    "b220_key": "a4014c4f504c5c10c969362eebbe51006bf7ac47161f1e8ee2e2b35bc4a0b760",       # B219
    "b220_score": "983bb6d54326c67be89c38a15da27890762e2ff2e6d21a377bc555ce128d0656",     # B220's pairs-score output
    "w110": "4309b8f2a311c3252834416881ba63a93ea2a0b418f16954602be1a2a9ccb60a",           # MILESTONE.md W110
    "g3_candidate_ids": "5e03b5e733c47f1fbadd96798817fadc73013ab31386edc7b29083134dbad861",  # B218's G3 candidate list
    "n_candidates": 99, "n_perturbed": 60, "n_w110": 8,
}

RULINGS = OrderedDict([
    ("W108", "P-53's length band is not a condition for the 6 abstention pairs (B220 scored with --band-exempt abstention)"),
    ("W109", "DPO runs on every pair confirmed after the on-policy reading (a forced deviation from P-89's 104)"),
    ("W110", "the 8 prompts of w110_eight_prompts.txt take on-policy rejected answers, read in the same on-policy reading"),
    ("W111", "if P-74 fails on the on-policy reading, the first reader's verdicts are kept and disclosed; the on-policy pairs are "
             "still used (supersedes RULINGS 12's fallback)"),
    ("RULINGS 11", "on-policy cases per prompt and sample; empty, errored, truncated and out-of-band samples left out before any "
                   "reading; a prompt's two cases in different reader parts; the chosen answer flagged if either case flags it; "
                   "the pair takes the first confirmed sample in the order s1, s2"),
    ("RULINGS 12", "P-74 on the on-policy reading as in B220; its fallback is superseded by W111"),
    ("RULINGS 13", "the count cut to the largest multiple of 8 not above the confirmed total; on-policy pairs cut from the end of "
                   "teacher_pair.jsonl's line order; perturbed and abstention pairs never cut; a remainder no on-policy pair "
                   "covers is left to the trainer's rule (not applied) and reported; the control trains on the chosen answers "
                   "of exactly the DPO pairs"),
])


class Refused(Exception):
    pass


# ---------------------------------------------------------------- helpers

def sha_file(p):
    return B.sha256_file(p)


def sha_text(s):
    return B.sha_text(s)


def shown(p):
    """A path for records and prints: repository-relative, or with ~ for the home folder (no home path is written)."""
    p = Path(p).resolve()
    try:
        return str(p.relative_to(ROOT))
    except ValueError:
        home = Path.home().resolve()
        return "~/" + str(p.relative_to(home)) if p.is_relative_to(home) else str(p)


def rd(p):
    try:
        return B.rd(p)
    except (OSError, ValueError) as e:
        raise Refused(f"{shown(p)} cannot be read as JSON lines ({type(e).__name__})")


def read_json(p):
    try:
        return json.loads(Path(p).read_text(encoding="utf-8"))
    except (OSError, ValueError) as e:
        raise Refused(f"{shown(p)} cannot be read as JSON ({type(e).__name__})")


def blind(fn, *args):
    """m8_blind's loaders stop with SystemExit; here that is a refusal."""
    try:
        return fn(*args)
    except SystemExit as e:
        raise Refused(str(e))


def check_pins(files, pins):
    """files: {pin name: path}. -> {pin name: sha256}; refused listing every changed or missing pin."""
    shas, bad = {}, []
    for name, path in files.items():
        if not Path(path).is_file():
            bad.append(f"{name}: {shown(path)} is missing")
            continue
        shas[name] = sha_file(path)
        if shas[name] != pins[name]:
            bad.append(f"{name}: {shown(path)} has sha256 {shas[name]}, pinned {pins[name]}")
    if bad:
        raise Refused("a changed input pin:\n  " + "\n  ".join(bad))
    return shas


def msg_shas(messages):
    """-> (system sha256, user sha256) of a [system, user, ...] message list; refused otherwise."""
    roles = [m.get("role") for m in messages or []]
    if roles[:2] != ["system", "user"] or any(r not in ("system", "user", "assistant") for r in roles):
        raise Refused(f"messages are not [system, user] ({roles})")
    return sha_text(messages[0]["content"]), sha_text(messages[1]["content"])


def keep_rows(path):
    rows = OrderedDict()
    for r in rd(path):
        if r.get("id") in rows:
            raise Refused(f"{shown(path)}: id {r.get('id')} twice")
        rows[r["id"]] = r
    return rows


def default_tokenizer():
    """The base snapshot of work/m8/setup/base_download.done (`snapshot: ~/...`), or None."""
    try:
        for line in BASE_DONE.read_text(encoding="utf-8").splitlines():
            if line.startswith("snapshot:"):
                return os.path.expanduser(line.split(":", 1)[1].strip())
    except OSError:
        return None
    return None


def tokenizer_record(spec):
    if spec == "words":
        return {"spec": "words", "files_sha256": {}}
    p = Path(spec)
    return {"spec": shown(p), "files_sha256": {f: sha_file(p / f) for f in ("tokenizer.json", "tokenizer_config.json",
                                                                          "chat_template.jinja") if (p / f).is_file()}}


def write_jsonl_atomic(path, rows):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name("." + path.name + ".tmp")
    tmp.write_text("".join(json.dumps(r, ensure_ascii=False) + "\n" for r in rows), encoding="utf-8")
    os.replace(tmp, path)


def write_json(path, obj):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name("." + path.name + ".tmp")
    tmp.write_text(json.dumps(obj, indent=1, ensure_ascii=False) + "\n", encoding="utf-8")
    os.replace(tmp, path)


def now():
    return dt.datetime.now().astimezone().isoformat(timespec="seconds")


SAMPLE_ID = re.compile(r"^(?P<prompt>.+)\.s(?P<s>[12])$")


def split_sample(pair_id):
    m = SAMPLE_ID.match(pair_id or "")
    if not m:
        raise Refused(f"{pair_id!r} is not <prompt>.s1 or <prompt>.s2")
    return m.group("prompt"), int(m.group("s"))


# ---------------------------------------------------------------- onpolicy-pairs

EXCLUSIONS = ("errored", "empty", "truncated", "same_as_chosen", "band")


def sample_reason(row, chosen, count):
    """-> (reason or None, band record or None): RULINGS 11's mechanical exclusions, in order."""
    if row is None or row.get("error"):
        return "errored", None
    ans = row.get("answer")
    if row.get("empty") or not isinstance(ans, str) or not ans.strip():
        return "empty", None
    if row.get("truncated"):
        return "truncated", None
    if ans == chosen:
        return "same_as_chosen", None
    band = B.length_band(chosen, ans, count)
    return (None if band["ok"] else "band"), band


def build_onpolicy(a, pins):
    files = {"keep": a.keep, "pairs_read1": a.perturbed_pairs, "w110": a.w110}
    shas = check_pins(files, pins)
    g3 = read_json(a.g3_done)
    if g3.get("done") is not True:
        raise Refused(f"{shown(a.g3_done)} does not record a finished G3 (done true)")
    bad = []
    shas["candidates"] = sha_file(a.candidates)
    shas["samples"] = sha_file(a.samples)
    shas["g3_done"] = sha_file(a.g3_done)
    if shas["candidates"] != g3.get("rows_sha256"):
        bad.append(f"candidates: {shown(a.candidates)} has sha256 {shas['candidates']}, g3.done records {g3.get('rows_sha256')}")
    if shas["samples"] != g3.get("samples_sha256"):
        bad.append(f"samples: {shown(a.samples)} has sha256 {shas['samples']}, g3.done records {g3.get('samples_sha256')}")
    if (g3.get("inputs_sha256") or {}).get("keep") != pins["keep"]:
        bad.append(f"g3.done's keep sha256 {(g3.get('inputs_sha256') or {}).get('keep')} is not the pinned keep {pins['keep']}")
    gen_done_path = Path(str(a.samples) + ".done")
    gen_done = read_json(gen_done_path) if gen_done_path.is_file() else None
    if gen_done is None:
        bad.append(f"samples: {shown(gen_done_path)} (m8_gen's record) is missing")
    elif gen_done.get("input_sha256") != shas["candidates"] or gen_done.get("mode") != "answer":
        bad.append(f"samples: {shown(gen_done_path)} was not written for these candidates (mode {gen_done.get('mode')}, input "
                   f"sha256 {gen_done.get('input_sha256')})")
    if bad:
        raise Refused("a changed input pin:\n  " + "\n  ".join(bad))
    shas["samples_done"] = sha_file(gen_done_path)

    cand_rows = rd(a.candidates)
    cand, cmsg = [], {}
    for r in cand_rows:
        p, s = split_sample(r.get("id"))
        if s == 1:
            if p in cmsg:
                raise Refused(f"candidates: {p} twice")
            cand.append(p)
            cmsg[p] = r.get("messages")
        elif cmsg.get(p) != r.get("messages"):
            raise Refused(f"candidates: {p}.s2 does not follow {p}.s1 with the same messages")
    if len(cand_rows) != 2 * len(cand):
        raise Refused(f"candidates: {len(cand_rows)} rows for {len(cand)} prompts (two samples each)")
    cand_sha = hashlib.sha256("".join(c + "\n" for c in cand).encode()).hexdigest()
    if cand_sha != g3.get("candidate_ids_sha256") or cand_sha != pins["g3_candidate_ids"] or len(cand) != pins["n_candidates"]:
        raise Refused(f"a changed input pin: the candidate list ({len(cand)} prompts) has sha256 {cand_sha}; g3.done records "
                      f"{g3.get('candidate_ids_sha256')}, pinned {pins['g3_candidate_ids']} ({pins['n_candidates']} prompts)")

    keep = keep_rows(a.keep)
    if any((r.get("d1") or {}).get("keep") is not True for r in keep.values()):
        raise Refused(f"{shown(a.keep)}: a row with d1.keep other than true")
    pr1, _ = blind(B.load_pairs, str(a.perturbed_pairs))
    perturbed = OrderedDict((p["prompt_id"], None) for p in pr1 if p["source"].startswith("perturb/"))
    w110 = [l.strip() for l in Path(a.w110).read_text(encoding="utf-8").splitlines() if l.strip()]
    if len(perturbed) != pins["n_perturbed"] or len(w110) != pins["n_w110"] or len(set(w110)) != len(w110):
        raise Refused(f"{len(perturbed)} perturbed prompts and {len(w110)} W110 prompts, not {pins['n_perturbed']} and "
                      f"{pins['n_w110']}")
    stray = [p for p in w110 if p not in perturbed or p not in cmsg]
    if stray:
        raise Refused("W110 prompts that are not perturbed prompts among G3's candidates: " + ", ".join(stray))
    prompts = [p for p in cand if p not in perturbed or p in w110]

    samples = {}
    for r in rd(a.samples):
        if r.get("id") in samples:
            raise Refused(f"samples: id {r.get('id')} twice")
        samples[r.get("id")] = r
    unknown = sorted(str(i) for i in samples if i is None or split_sample(i)[0] not in cmsg)
    if unknown:
        raise Refused("samples without a candidate: " + ", ".join(map(str, unknown[:20])))

    count, unit = blind(B.pair_counter, a.tokenizer)
    if unit == "words":
        print("WARNING: the length band is counted in words (--tokenizer words, for tests), not in the base model's tokens")
    rows, excluded, ex_ids = [], Counter(), defaultdict(list)
    per_sample = {f"s{s}": Counter() for s in (1, 2)}
    w110_ex = Counter()
    for p in prompts:
        k = keep.get(p)
        if k is None:
            raise Refused(f"prompt {p} has no row in {shown(a.keep)}")
        msgs = cmsg[p]
        if msg_shas(msgs) != (k.get("system_sha256"), k.get("user_sha256")) or len(msgs) != 2:
            raise Refused(f"prompt {p}: the candidate's messages are not the ones its kept chosen answer was written for")
        for s in (1, 2):
            sid = f"{p}.s{s}"
            reason, band = sample_reason(samples.get(sid), k["answer"], count)
            if reason:
                excluded[reason] += 1
                per_sample[f"s{s}"][reason] += 1
                ex_ids[reason].append(sid)
                if p in w110:
                    w110_ex[reason] += 1
                continue
            r = samples[sid]
            rows.append({"pair_id": sid, "prompt_id": p, "question": k["question"], "defect": "on_policy", "source": "on_policy",
                         "messages": msgs, "chosen": k["answer"], "rejected": r["answer"],
                         "source_meta": {"sample": f"s{s}", "w110": p in w110, "o11": p in O11,
                                         "chosen_from": "work/m8/d1/night2_pair/keep.jsonl (d1.keep true)",
                                         "rejected_from": "work/m8/onpolicy/sft_samples.jsonl (G3)",
                                         "gen_tokens": r.get("gen_tokens"),
                                         "band": {key: band[key] for key in ("chosen", "rejected", "ratio")}, "band_unit": unit}})
    if not rows:
        raise Refused("every sample is excluded; there is no pair to read")
    for r in rows:
        blind(B.pair_material, r)
    by_prompt = Counter(r["prompt_id"] for r in rows)
    cases_per_prompt = Counter(by_prompt.get(p, 0) for p in prompts)
    meta = {"tool": "scripts/m8_pairs_assemble.py onpolicy-pairs (B222)", "built": now(), "tool_sha256": sha_file(__file__),
            "rule": "RULINGS 11 and W110: G3's candidates less the perturbed prompts of pairs_read1.jsonl, plus the W110 prompts; "
                    "one pair per prompt and sample; chosen = the pair keep's answer; exclusions before any reading: "
                    + ", ".join(EXCLUSIONS) + " (the first that applies)",
            "inputs": {"keep": shown(a.keep), "pairs_read1": shown(a.perturbed_pairs), "w110": shown(a.w110),
                       "candidates": shown(a.candidates), "g3_done": shown(a.g3_done), "samples": shown(a.samples),
                       "samples_done": shown(gen_done_path)},
            "inputs_sha256": shas,
            "g3": {k: g3.get(k) for k in ("candidates", "candidate_ids_sha256", "rows_sha256", "samples_sha256", "temp", "seed",
                                          "batch", "samples_per_prompt")},
            "samples_done": {k: gen_done.get(k) for k in ("items", "empty", "truncated", "temp", "seed", "batch", "max_tokens",
                                                          "model", "adapter", "input_sha256")},
            "tokenizer": tokenizer_record(a.tokenizer), "band_unit": unit, "length_band": B.T.LENGTH_BAND,
            "counts": {"candidates": len(cand), "perturbed_prompts": len(perturbed), "w110_prompts": len(w110),
                       "prompts": len(prompts), "samples": 2 * len(prompts), "excluded": sum(excluded.values()),
                       "excluded_by_reason": {r: excluded.get(r, 0) for r in EXCLUSIONS},
                       "excluded_by_sample": {s: {r: c.get(r, 0) for r in EXCLUSIONS} for s, c in per_sample.items()},
                       "w110_excluded_by_reason": {r: w110_ex.get(r, 0) for r in EXCLUSIONS},
                       "pairs": len(rows), "prompts_with_cases": {str(n): cases_per_prompt.get(n, 0) for n in (0, 1, 2)}},
            "excluded_sample_ids": {r: ex_ids.get(r, []) for r in EXCLUSIONS},
            "prompts": prompts, "w110": w110}
    return rows, meta


def cmd_onpolicy_pairs(a, pins):
    out = Path(a.out)
    meta_path = Path(str(out) + ".meta.json")
    for p in (out, meta_path):
        if p.exists():
            raise Refused(f"{shown(p)} exists; not overwritten")
    if a.tokenizer is None:
        raise Refused("no --tokenizer, and work/m8/setup/base_download.done names no snapshot")
    rows, meta = build_onpolicy(a, pins)
    out.parent.mkdir(parents=True, exist_ok=True)
    tmp = out.with_name("." + out.name + ".tmp")
    tmp.write_text("".join(json.dumps(r, ensure_ascii=False) + "\n" for r in rows), encoding="utf-8")
    try:                                         # pairs-bundle's own loader takes the file, or nothing is written
        loaded, spares = blind(B.load_pairs, str(tmp))
        if len(loaded) != len(rows) or spares:
            raise Refused(f"m8_blind.load_pairs read {len(loaded)} pairs and {len(spares)} spares, not {len(rows)} pairs")
    except Refused:
        tmp.unlink()                             # this run's own temporary file
        raise
    os.replace(tmp, out)
    meta["output"] = shown(out)
    meta["output_sha256"] = sha_file(out)
    write_json(meta_path, meta)
    c = meta["counts"]
    print(f"onpolicy-pairs {shown(out)}: {c['prompts']} prompts ({c['candidates']} candidates - {c['perturbed_prompts']} perturbed "
          f"+ {c['w110_prompts']} W110), {c['samples']} samples, {c['excluded']} excluded, {c['pairs']} pairs; sha256 "
          f"{meta['output_sha256']}")
    print("  excluded by reason: " + ", ".join(f"{r} {n}" for r, n in c["excluded_by_reason"].items()))
    for s, d in c["excluded_by_sample"].items():
        print(f"  excluded {s}: " + ", ".join(f"{r} {n}" for r, n in d.items()))
    print("  W110 prompts excluded by reason: " + ", ".join(f"{r} {n}" for r, n in c["w110_excluded_by_reason"].items()))
    print(f"  prompts with 0 / 1 / 2 cases: {c['prompts_with_cases']['0']} / {c['prompts_with_cases']['1']} / "
          f"{c['prompts_with_cases']['2']}; band unit {meta['band_unit']}")
    return 0


# ---------------------------------------------------------------- parts

def make_parts(key, n, seed, ids=None):
    """-> list of n sorted case lists; two cases of one prompt never share a part; sizes differ by at most one."""
    cases = key.get("cases") or {}
    sel = list(key.get("case_ids") or cases) if ids is None else list(ids)
    unknown = [c for c in sel if c not in cases]
    if unknown:
        raise Refused("case ids not in the key: " + ", ".join(unknown[:20]))
    if len(set(sel)) != len(sel):
        raise Refused("a case id twice in the selection")
    if n < 1 or n > len(sel):
        raise Refused(f"{n} parts for {len(sel)} cases")
    groups = defaultdict(list)
    for c in sel:
        groups[cases[c]["prompt_id"]].append(c)
    big = max(len(v) for v in groups.values())
    if big > n:
        raise Refused(f"a prompt has {big} cases and there are {n} parts: two of its cases would share a part")
    prompts = sorted(groups)
    random.Random(seed).shuffle(prompts)
    seq = [c for p in prompts for c in sorted(groups[p])]
    parts = [[] for _ in range(n)]
    for i, c in enumerate(seq):
        parts[i % n].append(c)
    for part in parts:
        ps = [cases[c]["prompt_id"] for c in part]
        assert len(ps) == len(set(ps)), "two cases of one prompt in a part"
    sizes = [len(p) for p in parts]
    assert max(sizes) - min(sizes) <= 1
    return [sorted(p) for p in parts]


def cmd_parts(a, pins=None):
    key = read_json(a.key)
    if key.get("mode") != "pairs":
        raise Refused("the key is not a pairs key (pairs-bundle writes one)")
    out = Path(a.out)
    if out.exists() and (not out.is_dir() or any(out.iterdir())):
        raise Refused(f"{shown(out)} exists and is not an empty folder; not overwritten")
    ids = None
    if a.ids:
        ids = [l.strip() for l in Path(a.ids).read_text(encoding="utf-8").splitlines() if l.strip()]
    parts = make_parts(key, a.parts, a.seed, ids)
    aid = key.get("aid") or {}
    rec = {"tool": "scripts/m8_pairs_assemble.py parts (B222)", "built": now(), "seed": a.seed, "n_parts": a.parts,
           "key": shown(a.key), "key_sha256": sha_file(a.key), "ids": shown(a.ids) if a.ids else None,
           "ids_sha256": sha_file(a.ids) if a.ids else None, "cases": sum(len(p) for p in parts),
           "rule": "RULINGS 11: two cases of one prompt never share a part; the prompts shuffled by the seed, a prompt's cases next "
                   "to each other, dealt round robin (the sizes differ by at most one case)",
           "no_prompt_twice_in_a_part": True, "sizes": [len(p) for p in parts], "parts": {}}
    for k, part in enumerate(parts, 1):
        name = f"part{k}"
        names = sorted(n for n in aid if n.rsplit("-", 1)[0] in set(part))
        rec["parts"][name] = {"cases": part, "files": [f"{c}.md" for c in part] + [f"material/{n}.txt" for n in names]
                              + ["README.md", "READER_INSTRUCTIONS.md"]}
        (out / name).mkdir(parents=True, exist_ok=True)
        (out / name / "CASES.txt").write_text("".join(c + "\n" for c in part), encoding="utf-8")
    write_json(out / "parts.json", rec)
    print(f"parts {shown(out)}: {rec['cases']} cases in {a.parts} parts of " + ", ".join(map(str, rec["sizes"]))
          + "; no prompt has two cases in one part; a reader folder holds only its part's files (parts.json)")
    return 0


# ---------------------------------------------------------------- onpolicy-verdicts

def sample_status(row):
    rk, want = set(row.get("rejected_kinds") or []), set(row.get("intended_kinds") or [])
    hit = sorted(rk & want)
    band_ok = bool((row.get("length") or {}).get("ok")) or bool(row.get("band_exempt"))
    if hit and band_ok:
        st = "hit"
    elif hit:
        st = "hit, outside the length band"
    elif rk:
        st = "non-minor findings of another kind only"
    else:
        st = "no non-minor finding"
    consistent = bool(row.get("confirmed")) == (not row.get("chosen_kinds") and bool(hit) and band_ok)
    return st, hit, consistent


def build_verdicts(a):
    key = read_json(a.key)
    if key.get("mode") != "pairs":
        raise Refused("the key is not a pairs key (pairs-bundle writes one)")
    shas = {"key": sha_file(a.key), "score_pairs": sha_file(a.score_pairs), "pairs": sha_file(a.pairs)}
    if shas["pairs"] != key.get("pairs_sha256"):
        raise Refused(f"a changed input pin: {shown(a.pairs)} has sha256 {shas['pairs']}, the key was bundled from "
                      f"{key.get('pairs_sha256')}")
    pmeta_path = Path(str(a.pairs) + ".meta.json")
    pmeta = read_json(pmeta_path)
    if pmeta.get("output_sha256") != shas["pairs"]:
        raise Refused(f"a changed input pin: {shown(pmeta_path)} records {pmeta.get('output_sha256')} for the pairs file")
    shas["pairs_meta"] = sha_file(pmeta_path)
    pairs, _ = blind(B.load_pairs, str(a.pairs))
    by_pid = {p["pair_id"]: p for p in pairs}
    score = rd(a.score_pairs)
    by_case = {}
    for r in score:
        if r.get("case") in by_case:
            raise Refused(f"score: case {r.get('case')} twice")
        by_case[r.get("case")] = r
    cases = key.get("cases") or {}
    if set(by_case) != set(cases):
        raise Refused(f"score and key differ in cases ({len(set(by_case) - set(cases))} only in the score, "
                      f"{len(set(cases) - set(by_case))} only in the key)")
    groups = defaultdict(dict)
    bad = []
    for c, info in cases.items():
        r = by_case[c]
        for f in ("pair_id", "prompt_id", "source", "defect"):
            if r.get(f) != info.get(f):
                bad.append(f"case {c}: {f} {r.get(f)!r} in the score, {info.get(f)!r} in the key")
        if info.get("source") != "on_policy" or info.get("defect") != "on_policy":
            bad.append(f"case {c}: not an on-policy case ({info.get('source')}, {info.get('defect')})")
        p = by_pid.get(info.get("pair_id"))
        if p is None or sha_text(p["chosen"]) != info.get("chosen_sha256") or sha_text(p["rejected"]) != info.get("rejected_sha256"):
            bad.append(f"case {c}: pair {info.get('pair_id')} differs from the bundled texts or is missing")
            continue
        prompt, s = split_sample(info["pair_id"])
        if prompt != info["prompt_id"]:
            bad.append(f"case {c}: pair id {info['pair_id']} does not belong to prompt {info['prompt_id']}")
        if s in groups[prompt]:
            bad.append(f"prompt {prompt}: sample s{s} twice")
        groups[prompt][s] = c
    if bad:
        raise Refused("the score does not match the key:\n  " + "\n  ".join(bad[:30]))
    prompts = list(pmeta.get("prompts") or [])
    extra = sorted(set(groups) - set(prompts))
    if extra:
        raise Refused("prompts in the key that the pairs file's record does not list: " + ", ".join(extra[:20]))
    w110 = set(pmeta.get("w110") or [])
    units = sorted({(r.get("length") or {}).get("unit") for r in score})
    verdicts, incons = [], []
    for p in prompts:
        g = groups.get(p, {})
        v = {"prompt_id": p, "w110": p in w110, "cases": {f"s{s}": g[s] for s in sorted(g)}, "chosen_flagged": False,
             "chosen_flagged_by": [], "samples": {}, "taken": None, "taken_case": None}
        if not g:
            v["reason"] = "no sample left after the mechanical exclusions (RULINGS 11); nothing read"
            verdicts.append(v)
            continue
        for s in sorted(g):
            r = by_case[g[s]]
            if r.get("chosen_kinds"):
                v["chosen_flagged"] = True
                v["chosen_flagged_by"].append({"sample": f"s{s}", "case": g[s], "kinds": r["chosen_kinds"]})
            st, hit, ok = sample_status(r)
            if not ok:
                incons.append(g[s])
            v["samples"][f"s{s}"] = {"case": g[s], "status": st, "rejected_kinds": r.get("rejected_kinds") or [],
                                     "rejected_hit_kinds": hit, "band_ok": bool((r.get("length") or {}).get("ok"))}
        if v["chosen_flagged"]:
            v["reason"] = "the chosen answer is flagged (a non-minor finding in " + ", ".join(
                f"{x['sample']} {x['case']}: {'/'.join(x['kinds'])}" for x in v["chosen_flagged_by"]) + "); no pair"
        else:
            first = next((s for s in sorted(g) if v["samples"][f"s{s}"]["status"] == "hit"), None)
            if first is None:
                v["reason"] = "no sample is hit (" + "; ".join(f"{k}: {x['status']}" for k, x in v["samples"].items()) + "); no pair"
            else:
                v["taken"] = f"{p}.s{first}"
                v["taken_case"] = g[first]
                skipped = [f"{k}: {x['status']}" for k, x in v["samples"].items() if int(k[1:]) < first]
                v["reason"] = f"taken s{first} (the first hit sample in the order s1, s2" + (
                    "; " + "; ".join(skipped) if skipped else "") + ")"
        verdicts.append(v)
    if incons:
        raise Refused("score rows whose `confirmed` disagrees with their own kinds and band: " + ", ".join(incons[:20]))
    tot = {"prompts": len(verdicts), "with_cases": sum(1 for v in verdicts if v["cases"]),
           "no_case": sum(1 for v in verdicts if not v["cases"]),
           "chosen_flagged": sum(v["chosen_flagged"] for v in verdicts),
           "taken": sum(1 for v in verdicts if v["taken"]),
           "taken_s1": sum(1 for v in verdicts if v["taken"] and v["taken"].endswith(".s1")),
           "taken_s2": sum(1 for v in verdicts if v["taken"] and v["taken"].endswith(".s2")),
           "no_hit": sum(1 for v in verdicts if v["cases"] and not v["chosen_flagged"] and not v["taken"]),
           "w110_prompts": sum(v["w110"] for v in verdicts), "w110_taken": sum(1 for v in verdicts if v["w110"] and v["taken"]),
           "w110_chosen_flagged": sum(1 for v in verdicts if v["w110"] and v["chosen_flagged"])}
    rep_path = Path(a.score_pairs).with_name("report.json")
    rep = read_json(rep_path) if rep_path.is_file() else None
    meta = {"tool": "scripts/m8_pairs_assemble.py onpolicy-verdicts (B222)", "built": now(), "tool_sha256": sha_file(__file__),
            "rule": "RULINGS 11 (W111: the first reader's rows as pairs-score scores them): the chosen answer is flagged when any "
                    "case of the prompt has a non-minor finding on it; otherwise the pair takes the first sample, s1 then s2, whose "
                    "rejected side has a non-minor finding of an intended kind and whose length band holds",
            "inputs": {"key": shown(a.key), "score_pairs": shown(a.score_pairs), "pairs": shown(a.pairs),
                       "pairs_meta": shown(pmeta_path)},
            "inputs_sha256": shas, "length_units": units, "totals": tot,
            "score_report": None if rep is None else {"sha256": sha_file(rep_path), "first_reader": rep.get("first_reader"),
                                                      "length_unit": rep.get("length_unit"), "agreement": rep.get("agreement")}}
    return verdicts, meta


def cmd_onpolicy_verdicts(a, pins=None):
    out = Path(a.out)
    meta_path = Path(str(out) + ".meta.json")
    for p in (out, meta_path):
        if p.exists():
            raise Refused(f"{shown(p)} exists; not overwritten")
    verdicts, meta = build_verdicts(a)
    if "words" in meta["length_units"]:
        print("WARNING: the score's length band was counted in words (a test score), not in the base model's tokens")
    write_jsonl_atomic(out, verdicts)
    meta["output"] = shown(out)
    meta["output_sha256"] = sha_file(out)
    write_json(meta_path, meta)
    t = meta["totals"]
    print(f"onpolicy-verdicts {shown(out)}: {t['prompts']} prompts ({t['no_case']} without a case); chosen flagged {t['chosen_flagged']}; "
          f"pairs taken {t['taken']} (s1 {t['taken_s1']}, s2 {t['taken_s2']}); no sample hit {t['no_hit']}; W110: "
          f"{t['w110_taken']} taken of {t['w110_prompts']} ({t['w110_chosen_flagged']} chosen flagged); sha256 {meta['output_sha256']}")
    return 0


# ---------------------------------------------------------------- assemble

def plan_trim(pairs, tp_order, accum=ACCUM):
    """RULINGS 13. pairs: [{pair_id, prompt_id, source}]. -> (target, [cut pair ids], remainder)."""
    total = len(pairs)
    target = total // accum * accum
    excess = total - target
    on = [p for p in pairs if p["source"] == "on_policy"]
    missing = sorted({p["prompt_id"] for p in on if p["prompt_id"] not in tp_order})
    if missing:
        raise Refused("on-policy prompts without a line in teacher_pair.jsonl: " + ", ".join(missing))
    order = sorted(on, key=lambda p: (tp_order[p["prompt_id"]], p["pair_id"]), reverse=True)
    cut = [p["pair_id"] for p in order[:min(excess, len(on))]]
    return target, cut, excess - len(cut)


def tally(pairs):
    t = Counter((p["source"], p["defect"]) for p in pairs)
    return {"by_source_defect": {f"{s} {d}": n for (s, d), n in sorted(t.items())},
            "by_source": dict(sorted(Counter(p["source"] for p in pairs).items())),
            "by_defect": dict(sorted(Counter(p["defect"] for p in pairs).items())), "all": len(pairs)}


def b220_pairs(a, key, pr1):
    """B220's confirmed pairs, in pairs_read1.jsonl's order, checked against the key."""
    cases = key.get("cases") or {}
    score = rd(a.b220_score)
    by_pid = {p["pair_id"]: p for p in pr1}
    bad, conf = [], {}
    for r in score:
        info = cases.get(r.get("case"))
        if info is None or any(r.get(f) != info.get(f) for f in ("pair_id", "prompt_id", "source", "defect")):
            bad.append(f"score case {r.get('case')}: not the key's case")
            continue
        if not r.get("confirmed"):
            continue
        p = by_pid.get(info["pair_id"])
        if p is None or sha_text(p["chosen"]) != info["chosen_sha256"] or sha_text(p["rejected"]) != info["rejected_sha256"]:
            bad.append(f"pair {info['pair_id']}: its texts in pairs_read1.jsonl differ from the bundled ones")
            continue
        _, hit, ok = sample_status(r)
        if not ok:
            bad.append(f"pair {info['pair_id']}: `confirmed` disagrees with its own kinds and band")
        if info["defect"] == "abstention" and not r.get("band_exempt"):
            bad.append(f"pair {info['pair_id']}: an abstention pair scored without W108's band exemption")
        conf[info["pair_id"]] = r["case"]
    if len(score) != len(cases):
        bad.append(f"the score has {len(score)} rows, the key {len(cases)} cases")
    if bad:
        raise Refused("B220's score does not match its key and pairs file:\n  " + "\n  ".join(bad[:30]))
    return [{**p, "origin": "b220", "case": conf[p["pair_id"]]} for p in pr1 if p["pair_id"] in conf]


def onpolicy_taken(a, pins):
    """The on-policy pairs the verdicts take, pinned through the verdicts' and the pairs file's records."""
    vmeta_path = Path(str(a.onpolicy_verdicts) + ".meta.json")
    vmeta = read_json(vmeta_path)
    pmeta_path = Path(str(a.onpolicy_pairs) + ".meta.json")
    pmeta = read_json(pmeta_path)
    shas = {"onpolicy_verdicts": sha_file(a.onpolicy_verdicts), "onpolicy_verdicts_meta": sha_file(vmeta_path),
            "onpolicy_pairs": sha_file(a.onpolicy_pairs), "onpolicy_pairs_meta": sha_file(pmeta_path)}
    bad = []
    if vmeta.get("output_sha256") != shas["onpolicy_verdicts"]:
        bad.append(f"{shown(a.onpolicy_verdicts)}: sha256 {shas['onpolicy_verdicts']}, its record says {vmeta.get('output_sha256')}")
    if (vmeta.get("inputs_sha256") or {}).get("pairs") != shas["onpolicy_pairs"]:
        bad.append(f"{shown(a.onpolicy_pairs)}: sha256 {shas['onpolicy_pairs']}, the verdicts were made from "
                   f"{(vmeta.get('inputs_sha256') or {}).get('pairs')}")
    if pmeta.get("output_sha256") != shas["onpolicy_pairs"]:
        bad.append(f"{shown(a.onpolicy_pairs)}: its record says {pmeta.get('output_sha256')}")
    if (pmeta.get("inputs_sha256") or {}).get("keep") != pins["keep"]:
        bad.append(f"the on-policy pairs were built from keep {(pmeta.get('inputs_sha256') or {}).get('keep')}, pinned {pins['keep']}")
    if bad:
        raise Refused("a changed input pin:\n  " + "\n  ".join(bad))
    pairs, _ = blind(B.load_pairs, str(a.onpolicy_pairs))
    by_pid = {p["pair_id"]: p for p in pairs}
    out, seen = [], set()
    for v in rd(a.onpolicy_verdicts):
        if v.get("prompt_id") in seen:
            raise Refused(f"verdicts: prompt {v.get('prompt_id')} twice")
        seen.add(v.get("prompt_id"))
        if not v.get("taken"):
            continue
        if v.get("chosen_flagged"):
            raise Refused(f"verdicts: prompt {v['prompt_id']} takes a pair with a flagged chosen answer")
        p = by_pid.get(v["taken"])
        if p is None or p["prompt_id"] != v["prompt_id"] or p["source"] != "on_policy" or p["defect"] != "on_policy":
            raise Refused(f"verdicts: prompt {v['prompt_id']} takes {v['taken']}, which is not its on-policy pair")
        out.append({**p, "origin": "onpolicy", "case": v.get("taken_case")})
    return out, shas, {"verdicts_totals": vmeta.get("totals"), "verdicts_inputs_sha256": vmeta.get("inputs_sha256"),
                       "score_report": vmeta.get("score_report"), "pairs_counts": pmeta.get("counts"),
                       "pairs_inputs_sha256": pmeta.get("inputs_sha256")}


def check_d1_and_duplicates(pairs, keep, wkeep):
    """-> (problems: D1, duplicates; prompts with more than one pair)."""
    d1_bad, seen, dup_bad = [], {}, []
    multi = defaultdict(list)
    for p in pairs:
        src = p["source"]
        rows, which = (wkeep, "withheld keep") if src == "abstention/full_pack" else (keep, "pair keep")
        k = rows.get(p["prompt_id"])
        try:
            ms = msg_shas(p.get("messages"))
        except Refused as e:
            d1_bad.append(f"{p['pair_id']}: {e}")
            continue
        if len(p["messages"]) != 2:
            d1_bad.append(f"{p['pair_id']}: messages are not exactly [system, user]")
            continue
        if k is None or (k.get("d1") or {}).get("keep") is not True:
            d1_bad.append(f"{p['pair_id']} ({src}): prompt {p['prompt_id']} has no d1.keep true row in the {which}")
        elif k.get("answer") != p["chosen"]:
            d1_bad.append(f"{p['pair_id']} ({src}): the chosen answer is not the {which}'s D1-kept answer for {p['prompt_id']}")
        elif ms != (k.get("system_sha256"), k.get("user_sha256")):
            d1_bad.append(f"{p['pair_id']} ({src}): the messages are not the ones the {which}'s answer was written for")
        first = seen.setdefault(ms, p)
        multi[ms].append(p["pair_id"])
        if first is not p and first["chosen"] != p["chosen"]:
            dup_bad.append(f"{first['pair_id']} and {p['pair_id']}: one prompt (system and user message) with different chosen answers")
    return d1_bad, dup_bad, [v for v in multi.values() if len(v) > 1]


def cmd_assemble(a, pins):
    out = Path(a.out)
    if out.exists():
        raise Refused(f"{shown(out)} exists; an assembly is written once, into a new folder")
    if a.no_onpolicy == bool(a.onpolicy_verdicts or a.onpolicy_pairs) or (not a.no_onpolicy and not (a.onpolicy_verdicts and a.onpolicy_pairs)):
        raise Refused("give --onpolicy-verdicts and --onpolicy-pairs, or --no-onpolicy alone")
    files = {"b220_score": a.b220_score, "pairs_read1": a.b220_pairs, "b220_key": a.b220_key, "keep": a.keep,
             "withheld_keep": a.withheld_keep, "teacher_pair": a.teacher_pair}
    shas = check_pins(files, pins)
    key = read_json(a.b220_key)
    if key.get("mode") != "pairs" or key.get("pairs_sha256") != shas["pairs_read1"]:
        raise Refused("a changed input pin: B220's key was not bundled from this pairs_read1.jsonl")
    pr1, _ = blind(B.load_pairs, str(a.b220_pairs))
    pairs = b220_pairs(a, key, pr1)
    n_b220 = len(pairs)
    op_record = None
    if not a.no_onpolicy:
        op, op_shas, op_record = onpolicy_taken(a, pins)
        shas.update(op_shas)
        pairs += op
    if not pairs:
        raise Refused("no confirmed pair")
    keep, wkeep = keep_rows(a.keep), keep_rows(a.withheld_keep)
    d1_bad, dup_bad, multi = check_d1_and_duplicates(pairs, keep, wkeep)
    ids = Counter(p["pair_id"] for p in pairs)
    id_bad = [f"pair id {i} twice" for i, n in ids.items() if n > 1]
    problems = (["a pair whose chosen answer is not D1-kept: " + x for x in d1_bad]
                + ["a duplicate prompt with a different chosen answer: " + x for x in dup_bad] + id_bad)
    if problems:
        raise Refused(f"{len(problems)} problems, nothing written:\n  " + "\n  ".join(problems[:40]))
    tp_order = {}
    for n, r in enumerate(rd(a.teacher_pair)):
        tp_order.setdefault(r.get("id"), n)
    target, cut, remainder = plan_trim(pairs, tp_order, ACCUM)
    final = [p for p in pairs if p["pair_id"] not in set(cut)]
    final = ([p for p in final if p["origin"] == "b220"]
             + sorted((p for p in final if p["origin"] == "onpolicy"), key=lambda p: (tp_order[p["prompt_id"]], p["pair_id"])))

    tok = a.tokenizer
    if tok is None or not Path(tok).is_dir():
        raise Refused("--tokenizer: the base model's tokenizer folder is needed (default: work/m8/setup/base_download.done)")
    if not Path(a.render_python).is_file():
        raise Refused(f"--render-python {shown(a.render_python)} is missing (the trainer's venv renders the DPO rows)")

    pref = [{"id": p["pair_id"], "messages": p["messages"] + [{"role": "assistant", "content": p["chosen"]}],
             "rejected": p["rejected"], "d1": {"keep": True}, "prompt_id": p["prompt_id"], "source": p["source"],
             "defect": p["defect"]} for p in final]
    sft = [{"id": r["id"], "messages": r["messages"], "d1": {"keep": True}, "prompt_id": r["prompt_id"], "source": r["source"],
            "defect": r["defect"]} for r in pref]
    out.mkdir(parents=True)
    write_jsonl_atomic(out / "pref_rows.jsonl", pref)
    dpo = out / "dpo" / "train.jsonl"
    dpo.parent.mkdir()
    cmd = [str(a.render_python), "-I", str(RENDER), "--pairs", str(out / "pref_rows.jsonl"), "--tokenizer", str(tok),
           "--out", str(dpo), "--max-seq-length", str(a.max_seq_length)]
    r = subprocess.run(cmd, cwd=str(ROOT), capture_output=True, text=True, timeout=1800)
    if r.returncode != 0 or not dpo.is_file():
        last = (r.stderr.strip().splitlines() or ["(no output)"])
        (out / "FAILED.txt").write_text(f"m8_pref_render exit {r.returncode}\n" + "\n".join(last[-40:]) + "\n", encoding="utf-8")
        raise Refused(f"m8_pref_render refused the rows (exit {r.returncode}); {shown(out)} is incomplete (no MANIFEST.json, see "
                      f"FAILED.txt) and is not removed here: " + last[0][:300])
    rendered = rd(dpo)
    if [x.get("id") for x in rendered] != [x["id"] for x in pref] or any(x.get("format") != PREF_FORMAT for x in rendered):
        (out / "FAILED.txt").write_text("the rendered rows do not follow pref_rows.jsonl\n", encoding="utf-8")
        raise Refused(f"the rendered rows do not follow pref_rows.jsonl; {shown(out)} is incomplete")
    (out / "control").mkdir()
    shutil.copyfile(dpo, out / "control" / "train.jsonl")
    write_jsonl_atomic(out / "control" / "sft_rows.jsonl", sft)

    outs = {"pref_rows.jsonl": out / "pref_rows.jsonl", "dpo/train.jsonl": dpo,
            "dpo/train.jsonl.meta.json": Path(str(dpo) + ".meta.json"), "control/train.jsonl": out / "control" / "train.jsonl",
            "control/sft_rows.jsonl": out / "control" / "sft_rows.jsonl"}
    out_shas = {k: sha_file(v) for k, v in outs.items()}
    if out_shas["control/train.jsonl"] != out_shas["dpo/train.jsonl"]:
        raise Refused("the control's copy differs from the DPO file")
    rmeta = read_json(outs["dpo/train.jsonl.meta.json"])
    n_on = sum(1 for p in pairs if p["origin"] == "onpolicy")
    applied = list(RULINGS)
    if a.no_onpolicy:
        applied = [x for x in applied if x not in ("W110", "RULINGS 11", "RULINGS 12", "W111")]
    man = {"format": "m8_dpo_assembly_v1", "tool": "scripts/m8_pairs_assemble.py assemble (B222, H-18)", "built": now(),
           "tool_sha256": sha_file(__file__),
           "options": {"no_onpolicy": bool(a.no_onpolicy), "max_seq_length": a.max_seq_length, "accumulation": ACCUM},
           "counts": {"b220_confirmed": n_b220, "onpolicy_taken": n_on, "confirmed_total": len(pairs), "target": target,
                      "trimmed": len(cut), "remainder_left_to_trainer": remainder, "dpo_pairs": len(final),
                      "optimizer_steps_applied": len(final) // ACCUM, "iters": len(final),
                      "before_trim": tally(pairs), "after_trim": tally(final)},
           "trim": {"rule": "RULINGS 13 / P-89: on-policy pairs from the end of work/m8/night2/teacher_pair.jsonl's line order; "
                            "perturbed and abstention pairs never cut; the remainder is left to the trainer's rule (the last "
                            "partial accumulation is never applied, freeze 4.2) and is not applied here",
                    "trimmed_pair_ids": cut, "remainder_left_to_trainer": remainder},
           "pair_ids": [p["pair_id"] for p in final],
           "prompts_with_more_than_one_pair": multi,
           "inputs": {k: shown(v) for k, v in files.items()} | ({} if a.no_onpolicy else {
               "onpolicy_verdicts": shown(a.onpolicy_verdicts), "onpolicy_pairs": shown(a.onpolicy_pairs)}),
           "inputs_sha256": shas, "onpolicy_record": op_record,
           "outputs": {k: shown(v) for k, v in outs.items()}, "outputs_sha256": out_shas,
           "dpo": {"file": "dpo/train.jsonl", "format": PREF_FORMAT, "rows": len(rendered), "renderer_meta": rmeta,
                   "renderer": "scripts/m8_pref_render.py (main, render_pairs) under " + shown(a.render_python),
                   "fields": ["format", "id", "prompt_text", "chosen_text", "rejected_text", "prompt_length", "chosen_ids",
                              "rejected_ids", "chosen_answer_tokens", "rejected_answer_tokens"]},
           "control": {"file": "control/train.jsonl", "same_bytes_as": "dpo/train.jsonl",
                       "reads": "the fork at 9959098, train_mode sft: PrerenderedSFTDataset (chosen_ids and prompt_length; the "
                                "rejected side is checked, not trained) with iterate_prerendered_batches (H-29)",
                       "sft_rows": "control/sft_rows.jsonl: the same chosen answers as m8_train rows with d1.keep true"},
           "tokenizer": tokenizer_record(tok),
           "rulings_applied": {k: RULINGS[k] for k in applied},
           "rulings_not_applied": {k: "--no-onpolicy: no on-policy pair" for k in RULINGS if k not in applied}}
    write_json(out / "MANIFEST.json", man)
    c = man["counts"]
    print(f"assemble {shown(out)}: B220 confirmed {n_b220}, on-policy taken {n_on}{' (--no-onpolicy)' if a.no_onpolicy else ''}, "
          f"total {len(pairs)}; target {target} (multiple of {ACCUM}); trimmed {len(cut)}; remainder left to the trainer "
          f"{remainder}; DPO pairs {len(final)} ({c['optimizer_steps_applied']} full accumulations)")
    for k, n in c["after_trim"]["by_source_defect"].items():
        print(f"  {k}: {n}")
    print(f"  dpo/train.jsonl {out_shas['dpo/train.jsonl']} ({PREF_FORMAT}, {len(rendered)} rows); control/train.jsonl the same bytes; "
          f"MANIFEST.json written")
    return 0


# ---------------------------------------------------------------- CLI

def build_parser():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    o = sub.add_parser("onpolicy-pairs")
    o.add_argument("--out", required=True)
    o.add_argument("--tokenizer", default=None, help="the base model's tokenizer folder (default: base_download.done's snapshot), "
                                                     "or `words` for tests")
    for name, k in (("--candidates", "candidates"), ("--g3-done", "g3_done"), ("--samples", "samples"), ("--keep", "keep"),
                    ("--perturbed-pairs", "pairs_read1"), ("--w110", "w110")):
        o.add_argument(name, default=str(DEFAULTS[k]))
    p = sub.add_parser("parts")
    p.add_argument("--key", required=True)
    p.add_argument("--parts", type=int, required=True)
    p.add_argument("--seed", type=int, required=True)
    p.add_argument("--out", required=True)
    p.add_argument("--ids", help="only these case ids (one per line), e.g. the second reader's share")
    v = sub.add_parser("onpolicy-verdicts")
    v.add_argument("--key", required=True)
    v.add_argument("--score-pairs", required=True, help="pairs-score's pairs.jsonl")
    v.add_argument("--pairs", required=True, help="the on-policy pairs file the key was bundled from")
    v.add_argument("--out", required=True)
    s = sub.add_parser("assemble")
    s.add_argument("--out", required=True)
    s.add_argument("--onpolicy-verdicts")
    s.add_argument("--onpolicy-pairs")
    s.add_argument("--no-onpolicy", action="store_true", help="DPO on B220's confirmed pairs only (an option for the conductor)")
    s.add_argument("--tokenizer", default=None)
    s.add_argument("--render-python", default=str(RENDER_PY))
    s.add_argument("--max-seq-length", type=int, default=MAX_SEQ)
    for name, k in (("--b220-score", "b220_score"), ("--b220-pairs", "pairs_read1"), ("--b220-key", "b220_key"),
                    ("--keep", "keep"), ("--withheld-keep", "withheld_keep"), ("--teacher-pair", "teacher_pair")):
        s.add_argument(name, default=str(DEFAULTS[k]))
    return ap


def main(argv=None, pins=None):
    """pins: the PINS constants unless a test passes its own (there is no command-line switch for them)."""
    a = build_parser().parse_args(argv)
    pins = PINS if pins is None else pins
    if getattr(a, "tokenizer", "x") is None and a.cmd in ("onpolicy-pairs", "assemble"):
        a.tokenizer = default_tokenizer()
    fn = {"onpolicy-pairs": cmd_onpolicy_pairs, "parts": cmd_parts, "onpolicy-verdicts": cmd_onpolicy_verdicts,
          "assemble": cmd_assemble}[a.cmd]
    try:
        return fn(a, pins)
    except Refused as e:
        print(f"REFUSED: {e}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
