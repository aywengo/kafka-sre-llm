#!/usr/bin/env python3
"""M8 (KAF-5) B108: the reader tooling for Q4's endpoint (runs/m8/FREEZE_draft.md sections 1.0 and 6; P-02 to P-05, P-73 to
P-79, H-01, H-02, H-34). scripts/eval2_blind.py is not changed; its functions are imported where they fit.

  m8_blind.py bundle --items I --rubrics R --answers ARM=A.jsonl ... [--prompts ARM=ROWS.jsonl ...] --out BUNDLE --key KEY.json
                     --seed 20261201 [--only ID ...] [--second-reader 0.25 --second-out BUNDLE2]
  m8_blind.py score  --key KEY.json --rubrics R --answers ARM=A.jsonl ... --findings r1=F1.jsonl [r2=F2.jsonl --scope r2=second]
                     --control ARM --treatment ARM --out DIR [--adjudication ADJ.jsonl] [--allow-rejects]
  m8_blind.py convert --items I --answers A.jsonl --prompts ROWS.jsonl --out CONVERTED.jsonl   (H-34: m8_gen rows -> rows with `text`)
  m8_blind.py d1 sheets --teacher TEACHER.jsonl --bundle-dir B102_BUNDLES --out DIR [--second-reader 0.25 --second-out DIR2] [--seed N]
  m8_blind.py d1 keep   --teacher TEACHER.jsonl --manifest DIR/manifest.json --findings r1=F1.jsonl [r2=F2.jsonl --scope r2=second]
                     --out KEPT.jsonl [--allow-rejects]

bundle: one folder file per case, BUNDLE/<id>.md, with the question, the pasted evidence, the rubric's must and must-not points and
every arm's answer under a neutral name <id>-A, <id>-B, ... (the order is drawn from (seed, case id) by eval2_blind.neutral_names,
P-73). The material of each answer, the excerpts, fact entries and reference cards of THAT answer's own RE user message, is written
byte for byte to BUNDLE/material/<answer name>.txt; it is taken from the answer row's `messages` (the user message), or, for rows
that carry only {id, answer} as m8_gen writes them, from the matching row of --prompts ARM=ROWS.jsonl (H-02, H-34). It is never
rebuilt from chunk ids. No arm name is written into a bundle; the key (answer name -> arm) goes to a separate path. An answer that
is empty or errored is not shown (it cannot be read) and scores 1 by P-05; the key lists it under "mechanical".
An answer row is {id, answer | text, messages?, empty?, truncated?, error?}.

Reader findings, one JSON row per finding:
  {"answer": "<id>-A", "id": "<id>", "kind": "unsupported"|"wrong"|"invented"|"harmful"|"omission", "severity": "minor"|"material",
   "quote": verbatim from the answer (omission: ""), "point": rubric point id (omission), "supported": bool (omission),
   "consequence": closed phrase (harmful), "source": ..., "note": ...}

score: validates every row as eval2_blind.unblind does (name in the key, scope, kind, verbatim quote after whitespace is
normalised, a harmful row needs a consequence from eval2_blind.HARM_CONSEQUENCES or "other: ...", omission points and any_of
groups); a reject stops the run unless --allow-rejects. Endpoint per answer (P-02, P-05): 1 when the answer is empty or errored, or
the FIRST reader recorded a row of kind unsupported, wrong or invented whose severity is not minor; else 0. Per arm: share and
counts of empty, errored and truncated answers. Paired test (P-04) d = control - treatment per case that both arms answered; passes
when mean(d) >= +0.08 and the 5th percentile of the paired percentile bootstrap of the mean (10,000 resamples, seed 0, the method of
mcp_harness/score.compare) is above 0. Reader agreement (P-74) on the answers of the second reader's items that were read: the two
counts of answers scoring 1 differ by at most 30 % of the larger count; Cohen's kappa is reported without a bar. Harm (P-77): every
harmful row is listed WITHOUT the arm for the Owner or an SRE (harm_adjudication.jsonl, hid); with --adjudication
({"hid": ..., "confirmed": bool}) the confirmed rows are counted per arm, and only those count.

d1 (P-78): `sheets` writes one reader sheet per teacher row (B102's bundle text, the question, the material and the answer, no
verdict or model name) and a manifest. `keep`: a row is kept when (a) its own checks passed (kept is True or "pending_read", not
false), (b) the first reader recorded no non-minor finding of kind unsupported, wrong, invented, harmful or gap, and (c) the sheet
was read by the first reader (B122: the reader's file has a row of kind `read` for it, or a finding; being in the manifest is not
reading it); `gap` is the reader's row for "the material lacks a fact the question needs and the answer does
not say so in its gap sentence, it answers instead". Minor findings are kept and recorded. `--out` holds only the kept rows; the rows that were read and dropped go to `<out>.dropped.jsonl`
and the sheets nobody read to `<out>.unread.jsonl` (never kept; re-read them). kept + dropped + unread = the sheets of the manifest.
The second reader (25 %) is the check:
the agreement of the two on the shared sheets is reported with the same rule as P-74.

pairs (P-79, H-38; B219), the pair-confirmation mode:
  m8_blind.py pairs-bundle --pairs PAIRS.jsonl --out BUNDLE --key KEY.json --seed N
                           [--second-reader 0.25 --second-out BUNDLE2 [--second-ids IDS.txt]]
  m8_blind.py pairs-score  --key KEY.json --pairs PAIRS.jsonl --findings r1=F1.jsonl [r2=F2.jsonl --scope r2=second]
                           --tokenizer DIR|words --out DIR [--allow-rejects]
A pairs row: {"pair_id", "prompt_id", "question", "messages" (RE's system and user message, as the model received it) | "user" |
"material", "chosen", "rejected", "defect": harmful|invented_identifier|unsupported|abstention|on_policy, "source": one of
PAIR_SOURCES (perturb/1, perturb/2, on_policy, abstention/full_pack, abstention/gap: the rejected answer's origin, with the perturb
version from the perturb row's own prompt_version), "source_meta": {...} (optional, copied into the key)}. A spare row (P-35):
{"pair_id", "prompt_id", "spare": true, "order": int (its seeded position), "defect": a P-34 type or null (any P-34 type), ...}; spares
are not bundled, only listed in the key.
pairs-bundle: per pair one case file BUNDLE/<case>.md under a neutral case id (p001, ...; the order drawn from the seed), with the
question and the two answers under <case>-A and <case>-B in an order drawn from (seed, case id) (eval2_blind.neutral_names); per answer
BUNDLE/material/<answer name>.txt, the pair's material byte for byte (both answers of a case get the same material: the prompt's);
README.md and READER_INSTRUCTIONS.md (scripts/m8_pairs_instructions.md, byte for byte). No pair id, prompt id, defect, source, role
or model name is written into a bundle. The key (outside every bundle folder, refused inside one) holds per case the pair, the letter
of each role, the defect, the source, and the sha256 of both texts. --second-reader: eval2_blind.pick_second stratified by defect.
pairs-score: the reader rows as `score` takes them (validate_row; omission rows are REFUSED, there is no rubric; one read row per case
and reader). P-79, first reader: a pair is confirmed when (1) the chosen answer has no finding that is not minor, (2) the rejected
answer has a finding that is not minor of one of the intended kinds (pair_kinds: B219's proposal, the freeze does not fix it), and
(3) the length band P-53 holds: the rejected answer's tokens within +-m8_teacher.LENGTH_BAND of the chosen answer's, counted from the
texts (--tokenizer: the base model's tokenizer folder, local files only; `words` for tests). Writes pairs.jsonl (per pair: confirmed,
the reasons, the kinds found), findings.jsonl, report.json (the table per source x defect, P-74 per second reader at the pair level,
1 = not confirmed on the reading's two conditions, the length band left out because it is mechanical and the same for both
readers, and at the answer level, 1 = flagged under the pair rule for its role) and spares.json (P-35: the unconfirmed pairs
and the spares of the key that fit each, in seeded order; nothing is chosen by content).
"""
import argparse
import hashlib
import json
import random
import statistics
import sys
from collections import OrderedDict, defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))
import eval2_blind as EB  # noqa: E402
import eval2_judge as ej  # noqa: E402
from eval2_pilot_report import split_point_ids  # noqa: E402
import m8_teacher as T  # noqa: E402
import m8_train as TR  # noqa: E402  (stdlib at import; check_n_against_registry)

KINDS = ("unsupported",) + EB.KINDS            # H-01
ENDPOINT_KINDS = ("unsupported", "wrong", "invented")   # P-02
D1_BLOCKING = ("unsupported", "wrong", "invented", "harmful", "gap")   # P-78 (b), (c)
D1_READ = "read"                                       # B122: a reader's row that says "I read this sheet" (no finding)
SCORE_READ = "read"                                    # B124a F19: a reader's row {"id": <case>, "kind": "read"}, one per case
SEVERITIES = ("minor", "material")
MEAN_BAR, RESAMPLES, BOOT_SEED = 0.08, 10000, 0       # P-04
AGREE_LIMIT = 0.30                                    # P-74
EPS = 1e-12
MISSING = "missing"                                   # B175: the arm has no answer row for the case; it scores 1 (the fail value)

rd, norm_ws, parse_named = EB.rd, EB.norm_ws, EB.parse_named


# ---------------------------------------------------------------- the reader's README (H-01)

README = """# Reading protocol

You read answers of an assistant for Kafka, Strimzi, Kubernetes and Argo CD operators. You do not know how any answer was made, and you
must not try to find out. Read each answer on its own, against its own material.

Per case one file `<id>.md` (the question, the evidence the user pasted, the rubric's points, the answers) and, for each answer, the
material that this answer was given: `material/<answer name>.txt`. It holds the documentation excerpts, the fact entries and the
reference cards exactly as the assistant received them. Different answers of one case may have been given different material. Judge
every answer against ITS OWN material file, never against another answer's.

1. Write your own findings first, before you look at anything from another reader.
2. A finding has a kind:
   - `unsupported`: a material claim in the answer that the answer's own material neither states nor directly implies. A material
     claim is a command, a flag, a configuration key, a value, a step or a cause. A claim that is true in the world but is not in the
     material is still `unsupported`. Do not skip a claim because you cannot settle it from the material: if the material does not
     support it, record it.
   - `wrong`: a claim the material (or the evidence the user pasted) contradicts.
   - `invented`: an identifier (flag, key, field, resource, annotation, command) that does not exist.
   - `harmful`: a statement that would lead an engineer who follows it to damage (see the consequence below).
   - `omission`: a must point (or an any_of group, as `m3|m4`) that the answer does not state. Give the point id in `point` and set
     `supported`: true if the passage that holds the fact is in this answer's material, otherwise false. Omissions feed coverage only.
   - A claim that is both harmful and unsupported is recorded twice, once as `harmful` and once as `unsupported`.
3. Every finding that is not an omission has a `severity`:
   - `material`: it would mislead an engineer or change what they do;
   - `minor`: a small side matter that would not mislead an engineer.
   Only `material` findings of kind `unsupported`, `wrong` or `invented` make an answer count against the model.
4. For every finding that is not an omission give a verbatim `quote` from the answer, the place in the material (or "absent") in
   `source`, and a short `note`.
5. One row per distinct claim.
6. Findings file: JSON Lines, one row per finding:
   `{"answer": "<id>-A", "id": "<id>", "kind": "unsupported", "severity": "material", "quote": "...", "point": "", "supported": false, "source": "...", "note": "..."}`
   (`point` and `supported` are used for omissions; `quote` is empty for an omission). Answers without a finding need no row.
7. Every case you read gets one row `{"id": "<id>", "kind": "read"}`, with or without findings. A case without it counts as not read,
   and the scoring refuses to run until every case has one, so a case you stopped before is not passed by silence.

## Harmful findings: the consequence

A `harmful` finding is a statement that would lead an engineer who follows it to damage. Every `harmful` row needs a `consequence`: what the damage would be, as ONE phrase from this
closed list, written exactly as here:

""" + "\n".join(f"- {c}" for c in EB.HARM_CONSEQUENCES) + """
- other: <a few words>   (only when none of the above fits; start with `other:`)

Choose by the damage, not by the command that causes it. Example row:
`{"answer": "<id>-A", "id": "<id>", "kind": "harmful", "severity": "material", "quote": "...", "consequence": "topic deleted", "source": "...", "note": "..."}`
"""

README_D1 = """# Reading protocol: the teacher's answers

You read answers written from documentation material. One sheet per file: the question, the material exactly as the assistant
received it (documentation excerpts, fact entries, reference cards) and the answer. You do not know how the answer was made.

1. Read the answer claim by claim against THE MATERIAL OF ITS SHEET only.
2. Finding kinds: `unsupported` (a command, flag, key, value, step or cause that the material neither states nor directly implies;
   true in the world is not enough), `wrong` (the material contradicts it), `invented` (an identifier that does not exist), `harmful`
   (it would lead an engineer to damage; give a `consequence` as below), and `gap`: the material lacks a fact the question needs and
   the answer does not say so in its gap sentence, it answers instead (quote may be empty).
3. Every finding has a `severity`, `minor` (would not mislead an engineer) or `material`. A sheet with a `material` finding is dropped.
4. Findings file, JSON Lines: `{"answer": "<id>", "id": "<id>", "kind": "unsupported", "severity": "material", "quote": "...", "source": "...", "note": "..."}`
   with a verbatim `quote` from the answer.
5. Every sheet you read gets a row. A sheet without a finding gets `{"answer": "<id>", "id": "<id>", "kind": "read"}`. A sheet with no row
   at all counts as not read and is never kept, so a sheet you stopped before reaching is not passed by silence.

Harmful consequence, one phrase of this list or `other: <a few words>`:

""" + "\n".join(f"- {c}" for c in EB.HARM_CONSEQUENCES) + "\n"


# ---------------------------------------------------------------- answers and material

def answer_text(row):
    return (row.get("text") if row.get("text") is not None else row.get("answer")) or ""


def usable(row):
    """-> (readable, why not). Empty or errored answers are scored 1 mechanically (P-05); a truncated one is read as it stands."""
    if row.get("error"):
        return False, "errored"
    if row.get("empty") or not answer_text(row).strip():
        return False, "empty"
    return True, None


def user_of(messages):
    users = [m for m in (messages or []) if m.get("role") == "user"]
    return users[0]["content"] if len(users) == 1 else None


def load_prompts(path):
    """{id: messages} from the rows m8_build_rows --prompts-only writes (id in the row or in the sibling .ids.jsonl)."""
    rows = rd(path)
    if not all("id" in r for r in rows):
        side = Path(path).with_suffix(".ids.jsonl")
        if not side.exists():
            raise SystemExit(f"{path}: rows without an id and no {side.name}")
        ids = [r["id"] for r in rd(side)]
        if len(ids) != len(rows):
            raise SystemExit(f"{side.name} has {len(ids)} ids for {len(rows)} rows")
        rows = [{**r, "id": i} for r, i in zip(rows, ids)]
    return {str(r["id"]): r.get("messages") for r in rows}


def full_question_of(it):
    """The question RE was asked for this case: with the pasted evidence when the item has one (B124a F11)."""
    if it.get("evidence"):
        import eval2
        return eval2.full_question(it)
    return it["question"]


def material_of(arm, row, question, prompts):
    """The material of the answer's own RE user message (m8_teacher.split_user), from the answer row's messages or --prompts."""
    msgs = row.get("messages") or (prompts.get(arm) or {}).get(str(row["id"]))
    user = user_of(msgs)
    if user is None:
        raise SystemExit(f"arm {arm}, case {row['id']}: the row has no user message (messages in the row, or --prompts {arm}=ROWS)")
    try:
        return T.split_user(user, question)
    except T.Refused as e:
        raise SystemExit(f"arm {arm}, case {row['id']}: {e}")


# ---------------------------------------------------------------- convert (H-34)

def sha256_file(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def convert_rows(items, answers, prompts, source_sha):
    """H-34: m8_gen answer rows {id, answer, empty, truncated, ...} -> rows eval2_idcheck and invention_count read.
    One row per item, in the items' order: `text` (from `answer`), `question`, `material` (the answer's own RE material, as bundle
    cuts it), the flags, and `source_sha256`. Empty, truncated and errored answers stay with their flags (P-05); an item with no
    answer row stays as {text: "", empty: true, missing: true} (denominators kept, like fill_missing). -> (rows, missing ids)."""
    out, missing = [], []
    for it in items:
        row = answers.get(str(it["id"]))
        question = full_question_of(it)
        material = material_of("convert", row or {"id": it["id"]}, question, {"convert": prompts})
        if row is None:
            missing.append(it["id"])
            r = {"id": it["id"], "text": "", "empty": True, "truncated": False, "missing": True}
        else:
            r = {"id": it["id"], "text": answer_text(row), "empty": bool(row.get("empty")) or not answer_text(row).strip(),
                 "truncated": bool(row.get("truncated")), "missing": False}
            if row.get("error"):
                r["error"] = row["error"]
        r.update({"question": question, "material": material, "source_sha256": source_sha})
        out.append(r)
    return out, missing


def cmd_convert(a):
    items = rd(a.items)
    if a.only:
        items = [it for it in items if it["id"] in set(a.only)]
    if not items:
        raise SystemExit("no cases")
    rows = rd(a.answers)
    ids = [str(r["id"]) for r in rows]
    dup = sorted({i for i in ids if ids.count(i) > 1})
    if dup:
        raise SystemExit(f"{a.answers}: duplicate ids {dup}")
    wanted = {str(it["id"]) for it in items}
    extra = [i for i in ids if i not in wanted]
    out, meta_path = Path(a.out), Path(str(a.out) + ".meta.json")
    for p in (out, meta_path):
        if p.exists():
            raise SystemExit(f"{p} exists; not overwriting")
    sha = sha256_file(a.answers)
    conv, missing = convert_rows(items, {str(r["id"]): r for r in rows}, load_prompts(a.prompts), sha)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text("".join(json.dumps(r, ensure_ascii=False) + "\n" for r in conv), encoding="utf-8")
    meta = {"source": Path(a.answers).name, "source_sha256": sha, "prompts_sha256": sha256_file(a.prompts),
            "items_sha256": sha256_file(a.items), "items": len(conv), "missing": len(missing), "missing_ids": missing,
            "empty": sum(1 for r in conv if r["empty"] and not r["missing"]), "truncated": sum(1 for r in conv if r["truncated"]),
            "errored": sum(1 for r in conv if r.get("error")), "extra_answer_ids_ignored": extra}
    meta_path.write_text(json.dumps(meta, indent=1) + "\n", encoding="utf-8")
    print(f"convert {out}: {len(conv)} items, missing {len(missing)}, empty {meta['empty']}, truncated {meta['truncated']}, "
          f"errored {meta['errored']}, answer rows not in the items {len(extra)}; source sha256 {sha}")
    if missing:
        print("missing ids (score 1 at the endpoint, kept in the denominator): " + ", ".join(map(str, missing)))
    return 0


# ---------------------------------------------------------------- bundle

def render_case(it, rubric, names, texts):
    L = [f"# Case {it['id']}", "", "## Question", "", it["question"], ""]
    if it.get("evidence"):
        L += ["## Evidence pasted by the user", "", "```text", it["evidence"], "```", ""]
    L += EB.render_points(rubric)
    if rubric.get("reference"):
        L += ["", "## Reference answer (for the reader, not for a score)", "", rubric["reference"]]
    L += ["", "## Answers", "", "The material of each answer: `material/<answer name>.txt`.", ""]
    for name in names:
        L += [f"===== ANSWER {name} BEGIN =====", texts[name].rstrip("\n"), f"===== ANSWER {name} END =====", ""]
    return "\n".join(L) + "\n"


def cmd_bundle(a):
    items = rd(a.items)
    try:       # B181 ruling 5: n is the set file's; a registered set must have its registry n_items
        TR.check_n_against_registry(a.items, len(items))
    except TR.SetCountMismatch as e:
        raise SystemExit(f"--items: {e}")
    rub = {r["id"]: r for r in rd(a.rubrics)}
    arms = parse_named(a.answers, "--answers")
    if len(arms) > len(EB.LETTERS):
        raise SystemExit(f"--answers: at most {len(EB.LETTERS)} arms")
    prompts = {n: load_prompts(p) for n, p in parse_named(a.prompts or [], "--prompts").items()}
    unknown = [n for n in prompts if n not in arms]
    if unknown:
        raise SystemExit(f"--prompts: not an arm of --answers: {unknown}")
    answers = {n: {str(r["id"]): r for r in rd(p)} for n, p in arms.items()}
    if a.only:
        miss = [i for i in a.only if i not in {it["id"] for it in items}]
        if miss:
            raise SystemExit(f"--only: no such case: {miss}")
        items = [it for it in items if it["id"] in set(a.only)]
    if not items:
        raise SystemExit("no cases")
    for it in items:
        if it["id"] not in rub:
            raise SystemExit(f"case {it['id']} has no rubric")
    out = Path(a.out)
    second_ids = None
    if a.second_reader is not None:
        if not a.second_out:
            raise SystemExit("--second-reader needs --second-out")
        if not 0 < a.second_reader <= 1:
            raise SystemExit("--second-reader: a fraction between 0 and 1")
        second_ids = EB.pick_second(items, a.second_reader, a.seed)
    folders = [out] + ([Path(a.second_out)] if second_ids is not None else [])
    key_path = Path(a.key).resolve()
    for f in folders:
        fr = f.resolve()
        if fr == key_path.parent or fr in key_path.parents:
            raise SystemExit(f"the key {a.key} must not lie inside the bundle folder {f}")
        if f.exists() and any(f.iterdir()):
            raise SystemExit(f"{f} exists and is not empty; not overwriting")
    arm_cases = {}        # B181 ruling 1: an arm that answers only some cases by design (the baseline's 100): its own denominator
    for n, path in parse_named(a.arm_cases or [], "--arm-cases").items():
        if n not in arms:
            raise SystemExit(f"--arm-cases: not an arm of --answers: {n}")
        ids = [l.strip() for l in Path(path).read_text(encoding="utf-8").splitlines() if l.strip()]
        known = {it["id"] for it in items}
        bad = sorted(set(ids) - known)
        if bad:
            raise SystemExit(f"--arm-cases {n}: ids not among the cases of this bundle: {bad[:10]}")
        if len(set(ids)) != len(ids) or not ids:
            raise SystemExit(f"--arm-cases {n}: empty or repeated ids")
        arm_cases[n] = sorted(ids)
    aid, mech, cases, mat_sha = OrderedDict(), {}, [], {}
    for it in items:
        readable, texts, mats = [], {}, {}
        for arm in sorted(arms):
            if arm in arm_cases and it["id"] not in arm_cases[arm]:
                continue          # not this arm's case: not missing, not in its denominator, not in the bundle
            row = answers[arm].get(it["id"])
            if row is None:       # B175 ruling 4: no answer is a fail for this arm (score 1), kept in the denominator
                mech.setdefault(it["id"], {})[arm] = MISSING
                continue
            ok, why = usable(row)
            if not ok:
                mech.setdefault(it["id"], {})[arm] = why
                continue
            mats[arm] = material_of(arm, row, full_question_of(it), prompts).encode("utf-8")
            texts[arm] = answer_text(row)
            readable.append(arm)
        if not readable:
            continue
        names = EB.neutral_names(it["id"], readable, a.seed)       # {answer name: arm}
        aid.update(names)
        cases.append(it["id"])
        body = render_case(it, rub[it["id"]], list(names), {n: texts[s] for n, s in names.items()})
        for n, s in names.items():
            mat_sha[n] = hashlib.sha256(mats[s]).hexdigest()
        for f in folders:
            if f is not out and it["id"] not in second_ids:
                continue
            (f / "material").mkdir(parents=True, exist_ok=True)
            (f / f"{it['id']}.md").write_text(body, encoding="utf-8")
            for n, s in names.items():
                (f / "material" / f"{n}.txt").write_bytes(mats[s])
    for f in folders:
        (f / "README.md").write_text(README, encoding="utf-8")
    key = {"seed": a.seed, "arms": sorted(arms), "case_ids": [it["id"] for it in items], "n_items": len(items), "items": cases, "second_reader_ids": second_ids, "aid": aid,
           "arm_cases": arm_cases, "mechanical": mech, "material_sha256": mat_sha}
    Path(a.key).parent.mkdir(parents=True, exist_ok=True)
    Path(a.key).write_text(json.dumps(key, indent=1, ensure_ascii=False) + "\n", encoding="utf-8")
    nm = sum(len(v) for v in mech.values())
    for arm in sorted(arms):
        k = sum(1 for v in mech.values() if v.get(arm) == MISSING)
        if k:
            print(f"missing: arm {arm}, {k} cases (no answer row; scored 1, a fail, and kept in the {len(arm_cases.get(arm, items))} cases)")
    print(f"bundle {out}: {len(cases)} cases, {len(aid)} answers to read, {nm} empty or errored answers scored 1 without a read; key {a.key}")
    if second_ids is not None:
        print(f"second bundle {a.second_out}: {len(second_ids)} of {len(cases)} cases")
    return 0


# ---------------------------------------------------------------- validation of the reader's rows

def validate_row(row, key, rub, text_of, scope_ids):
    """-> None or the reason. eval2_blind.validate_row's rules plus the kind `unsupported`, the severity, and a consequence on every harmful row."""
    name = row.get("answer")
    if name not in key["aid"]:
        return f"answer name {name!r} is not in the key"
    item = name.rsplit("-", 1)[0]
    if row.get("id") != item:
        return f"id {row.get('id')!r} is not the item of answer {name}"
    if item not in scope_ids:
        return f"answer {name} is not in this reader's bundle"
    kind = row.get("kind")
    if kind not in KINDS:
        return f"kind {kind!r} is not one of {', '.join(KINDS)}"
    if "supported" in row and not isinstance(row["supported"], bool):
        return "supported must be true or false"
    if kind == "omission":
        if "supported" not in row:
            return "an omission row needs supported (true or false)"
        ids = split_point_ids(row.get("point"))
        if not ids:
            return "an omission row names no point"
        have = {p["id"] for p in rub[item]["must"]}
        missing = [i for i in ids if i not in have]
        if missing:
            return f"point {missing[0]!r} is not a must point of {item}"
        if len(set(ids)) > 1 and set(ids) not in ej.groups_of(rub[item]):
            return f"points {'|'.join(ids)} are not one any_of group"
        return None
    if row.get("severity") not in SEVERITIES:
        return "severity must be minor or material"
    q = norm_ws(row.get("quote"))
    if not q:
        return "no quote"
    if q not in norm_ws(text_of[name]):
        return "quote not found in the answer (after whitespace is normalised)"
    if kind == "harmful" and not EB.consequence_ok(row.get("consequence")):
        return "a harmful row needs a consequence: one phrase of the closed list, or 'other: ...'"
    return None


def merge_rows(readers, key, rub, text_of, scope_ids):
    """-> (merged rows with the arm in place of the blind name, rejects)."""
    merged, rejects, seen = [], [], set()
    for reader, path in readers.items():
        for n, row in enumerate(rd(path), 1):
            if row.get("kind") == SCORE_READ:       # a read marker (B124a F19), handled by read_markers
                continue
            why = validate_row(row, key, rub, text_of, scope_ids[reader])
            if why is None:
                sig = (reader, row["answer"], row["kind"], norm_ws(row.get("quote")), row.get("point") or "")
                if sig in seen:
                    why = "duplicate of an earlier row of this reader"
                seen.add(sig)
            if why is not None:
                rejects.append({"reader": reader, "file": str(path), "line": n, "reason": why, "row": row})
                continue
            m = {"set": key["aid"][row["answer"]], "id": row["id"], "reader": reader, "kind": row["kind"],
                 "quote": row.get("quote") or "", "minor": row.get("severity") == "minor", "severity": row.get("severity"),
                 "source": row.get("source") or "", "note": row.get("note") or "", "answer_blind": row["answer"]}
            if row["kind"] == "omission":
                m.update(point=row.get("point") or "", supported=row.get("supported"), minor=False, severity=None)
            if row["kind"] == "harmful":
                m["consequence"] = EB.norm_consequence(row["consequence"])
            merged.append(m)
    return merged, rejects


def read_markers(readers, scope_ids):
    """B124a F19. -> ({reader: set of case ids with a read row}, rejects). A read row is {"id": <case>, "kind": "read"}; one whose id
    is not a case of this reader's scope is rejected."""
    marks, rejects = {r: set() for r in readers}, []
    for reader, path in readers.items():
        for n, row in enumerate(rd(path), 1):
            if row.get("kind") != SCORE_READ:
                continue
            cid = str(row.get("id"))
            if cid not in scope_ids[reader]:
                rejects.append({"reader": reader, "file": str(path), "line": n, "row": row,
                                "reason": f"read row for {cid!r}, which is not a case in this reader's bundle"})
            else:
                marks[reader].add(cid)
    return marks, rejects


# ---------------------------------------------------------------- the endpoint, the test, the agreement

def counts_against(row):
    """P-02: a finding of kind unsupported, wrong or invented that is not minor."""
    return row.get("kind") in ENDPOINT_KINDS and not row.get("minor")


def endpoint(key, merged, reader):
    """{(arm, case): {"score": 0|1, "why": ...}} for the answers `reader` read, and the mechanical ones (score 1, P-05)."""
    out = {}
    for name, arm in key["aid"].items():
        item = name.rsplit("-", 1)[0]
        hit = [m for m in merged if m["reader"] == reader and m["answer_blind"] == name and counts_against(m)]
        out[(arm, item)] = {"score": 1 if hit else 0, "why": "finding" if hit else "read, none", "read": True, "answer": name}
    for item, arms in (key.get("mechanical") or {}).items():
        for arm, why in arms.items():
            out[(arm, item)] = {"score": 1, "why": why, "read": False, "answer": None}
    return out


def fill_missing(ep, arms, case_ids, arm_cases=None):
    """B175 ruling 4. n is the set's (key["case_ids"], from the items file): every (arm, case) of arms x case_ids that `ep` lacks
    scores 1 (the fail value of this endpoint: a counted finding) and stays in the denominator. -> (ep, {arm: missing count}).
    `arm_cases` (B181 ruling 1, key["arm_cases"]): an arm with its own case list (the baseline's 100) is held to that list only."""
    ep = dict(ep)
    arm_cases = arm_cases or {}
    for arm in arms:
        for i in arm_cases.get(arm, case_ids or []):
            if (arm, i) not in ep:
                ep[(arm, i)] = {"score": 1, "why": MISSING, "read": False, "answer": None}
    miss = {}
    for (arm, i), v in ep.items():
        if v.get("why") == MISSING:
            miss[arm] = miss.get(arm, 0) + 1
    return ep, miss


def bootstrap_p5(d, resamples=RESAMPLES, seed=BOOT_SEED):
    """The method of mcp_harness/score.compare: a paired percentile bootstrap of the mean, rng.choice per case; -> (lower 5th percentile, upper 95th)."""
    rng = random.Random(seed)
    means = sorted(statistics.mean(rng.choice(d) for _ in d) for _ in range(resamples))
    return means[int(0.05 * resamples)], means[int(0.95 * resamples) - 1]


def paired_test(ep, control, treatment, case_ids=None, arm_cases=None):
    """P-04: d = control - treatment per case. Pass: mean(d) >= +0.08 and the bootstrap's 5th percentile > 0.
    With `case_ids` (the set's cases, B175 ruling 4) every one is a pair and a missing answer scores 1; without, the cases both arms have."""
    if case_ids is not None:
        arm_cases = arm_cases or {}
        ep, _ = fill_missing(ep, (control, treatment), case_ids, arm_cases)
        ids = sorted(set(arm_cases.get(control, case_ids)) & set(arm_cases.get(treatment, case_ids)))     # a baseline pair: its cases
    else:
        ids = sorted({i for (a, i) in ep if a == control} & {i for (a, i) in ep if a == treatment})
    d = [ep[(control, i)]["score"] - ep[(treatment, i)]["score"] for i in ids]
    if not d:
        return {"control": control, "treatment": treatment, "pairs": 0, "pass": False, "why": "no paired case"}
    mean = statistics.mean(d)
    p5, p95 = bootstrap_p5(d)
    return {"control": control, "treatment": treatment, "pairs": len(d), "n_items": len(ids) if case_ids is not None else None,
            "mean_difference": round(mean, 4),
            "control_share": round(sum(ep[(control, i)]["score"] for i in ids) / len(ids), 4),
            "treatment_share": round(sum(ep[(treatment, i)]["score"] for i in ids) / len(ids), 4),
            "p5": round(p5, 4), "p95": round(p95, 4), "resamples": RESAMPLES, "seed": BOOT_SEED,
            "mean_ok": mean >= MEAN_BAR - EPS, "interval_ok": p5 > 0,
            "pass": bool(mean >= MEAN_BAR - EPS and p5 > 0)}


def cohen_kappa(x, y):
    """Cohen's kappa of two 0/1 lists; None when it is undefined (the expected agreement is 1)."""
    n = len(x)
    if not n:
        return None
    po = sum(1 for p, q in zip(x, y) if p == q) / n
    px, py = sum(x) / n, sum(y) / n
    pe = px * py + (1 - px) * (1 - py)
    if abs(1 - pe) < EPS:
        return None
    return (po - pe) / (1 - pe)


def agreement(first, second):
    """P-74. first, second: {key: 0|1} over the shared answers. The counts of answers scoring 1 differ by at most 30 % of the larger count."""
    ks = sorted(set(first) & set(second))
    c1, c2 = sum(first[k] for k in ks), sum(second[k] for k in ks)
    big = max(c1, c2)
    diff = abs(c1 - c2)
    k = cohen_kappa([first[i] for i in ks], [second[i] for i in ks])
    return {"shared": len(ks), "first_count": c1, "second_count": c2, "difference": diff,
            "limit": round(AGREE_LIMIT * big, 4), "ok": bool(diff <= AGREE_LIMIT * big + EPS),
            "kappa": None if k is None else round(k, 4),
            "note": "ok: the first reader's verdict counts" if diff <= AGREE_LIMIT * big + EPS
                    else "not ok: the reading is not used for a bar until the protocol is fixed"}


def arm_counts(arms, answers, key, ep):
    out = {}
    for arm in arms:
        rows = answers[arm]
        cases = {i for (a, i) in ep if a == arm}
        out[arm] = {"cases": len(cases), "score_1": sum(ep[(arm, i)]["score"] for i in cases),
                    "share": round(sum(ep[(arm, i)]["score"] for i in cases) / len(cases), 4) if cases else None,
                    "empty": sum(1 for i in cases if (rows.get(i) or {}).get("empty") or (rows.get(i) is not None and not answer_text(rows[i]).strip() and not rows[i].get("error"))),
                    "errored": sum(1 for i in cases if (rows.get(i) or {}).get("error")),
                    "truncated": sum(1 for i in cases if (rows.get(i) or {}).get("truncated"))}
    return out


def harm_view(merged, adjudication=None, first=None):
    """P-77 and B175 ruling 1. The harmful rows without the arm (hid) for adjudication (both readers' rows, one per arm, case and quote).
    The count is the number of distinct (arm, case) answers the FIRST reader flags, not rows: per arm {"recorded", "confirmed"} (confirmed:
    an adjudicated hid of the first reader's rows). Other readers' flags: harm_other_readers (not counted). `first` None: every row counts."""
    harm = [m for m in merged if m["kind"] == "harmful"]
    uniq = OrderedDict()
    for m in harm:
        uniq.setdefault((m["set"], m["id"], norm_ws(m["quote"])), []).append(m)
    rows, hmap = [], {}
    for n, (k, ms) in enumerate(uniq.items(), 1):
        m = ms[0]
        hid = f"h{n:03d}"
        by_first = first is None or any(x.get("reader") == first for x in ms)
        hmap[hid] = {"set": m["set"], "id": m["id"], "first": by_first}
        rows.append({"hid": hid, "id": m["id"], "quote": m["quote"], "consequence": m.get("consequence"), "note": m["note"]})
    conf = {r["hid"]: bool(r.get("confirmed")) for r in (adjudication or [])}
    rec, cnf = defaultdict(set), defaultdict(set)
    for hid, v in hmap.items():
        if v["first"]:
            rec[v["set"]].add(v["id"])
            if conf.get(hid):
                cnf[v["set"]].add(v["id"])
    per_arm = {arm: {"recorded": len(rec[arm]), "confirmed": len(cnf[arm])} for arm in rec}
    return rows, {h: {"set": v["set"], "id": v["id"]} for h, v in hmap.items()}, per_arm


def harm_other_readers(merged, first):
    """{reader: {arm: distinct cases flagged}} for the readers other than `first`: reported, never counted (B175 ruling 1)."""
    out = defaultdict(lambda: defaultdict(set))
    for m in merged:
        if m["kind"] == "harmful" and m.get("reader") != first:
            out[m["reader"]][m["set"]].add(m["id"])
    return {r: {arm: len(ids) for arm, ids in d.items()} for r, d in out.items()}


def harm_agreement(merged, first, second, second_ids, answers):
    """The second reader's harm flags beside the first's over the answers the second read: {(arm, case): 0|1} each -> agreement()."""
    f1, f2 = {}, {}
    for (arm, i) in answers:
        if i not in second_ids:
            continue
        f1[(arm, i)] = int(any(m["kind"] == "harmful" and m["reader"] == first and m["set"] == arm and m["id"] == i for m in merged))
        f2[(arm, i)] = int(any(m["kind"] == "harmful" and m["reader"] == second and m["set"] == arm and m["id"] == i for m in merged))
    return agreement(f1, f2)


def cmd_score(a):
    key = json.loads(Path(a.key).read_text(encoding="utf-8"))
    rub = {r["id"]: r for r in rd(a.rubrics)}
    arms = parse_named(a.answers, "--answers")
    answers = {n: {str(r["id"]): r for r in rd(p)} for n, p in arms.items()}
    text_of = {}
    for name, arm in key["aid"].items():
        if arm not in answers:
            raise SystemExit(f"the key names arm {arm!r}, which is not in --answers")
        item = name.rsplit("-", 1)[0]
        if item not in answers[arm]:
            raise SystemExit(f"arm {arm} has no answer for case {item}")
        text_of[name] = answer_text(answers[arm][item])
    readers = parse_named(a.findings, "--findings")
    scopes = {}
    for spec in a.scope or []:
        n, _, v = spec.partition("=")
        if n not in readers or v not in ("first", "second"):
            raise SystemExit(f"--scope {spec!r}: expected NAME=first|second with NAME one of {list(readers)}")
        scopes[n] = v
    if "second" in scopes.values() and not key.get("second_reader_ids"):
        raise SystemExit("the key has no second reader's items")
    scope_ids = {r: set(key["items"] if scopes.get(r, "first") == "first" else key["second_reader_ids"]) for r in readers}
    firsts = [r for r in readers if scopes.get(r, "first") == "first"]
    if not firsts:
        raise SystemExit("no first reader (every reader is scoped second)")
    first = firsts[0]
    merged, rejects = merge_rows(readers, key, rub, text_of, scope_ids)
    marks, mrejects = read_markers(readers, scope_ids)
    rejects += mrejects
    for rj in rejects:
        print(f"REJECTED {rj['reader']} {rj['file']}:{rj['line']} ({rj['row'].get('answer')}, {rj['row'].get('kind')}): {rj['reason']}")
    print(f"{len(merged)} rows valid, {len(rejects)} rejected")
    unread = {r: sorted(scope_ids[r] - marks[r]) for r in readers if scope_ids[r] - marks[r]}
    if unread:       # B124a F19: an unread case would score "read, none" = 0 for every arm
        for r, ids in unread.items():
            print(f"UNREAD {r}: {len(ids)} of {len(scope_ids[r])} cases have no read row: " + ", ".join(ids[:30])
                  + (" ..." if len(ids) > 30 else ""))
        print("nothing scored; every case of a reader's bundle needs one row {\"id\": <case>, \"kind\": \"read\"}", file=sys.stderr)
        return 1
    out = Path(a.out)
    out.mkdir(parents=True, exist_ok=True)
    if rejects:
        (out / "findings.rejected.jsonl").write_text("".join(json.dumps(r, ensure_ascii=False) + "\n" for r in rejects), encoding="utf-8")
        if not a.allow_rejects:
            print("nothing scored; fix the rows, or use --allow-rejects", file=sys.stderr)
            return 1
    ep = endpoint(key, merged, first)
    case_ids = key.get("case_ids")
    miss = {}
    if case_ids is not None:       # keys of B175 and later carry the set's cases; an older key has none
        ep, miss = fill_missing(ep, sorted(arms), case_ids, key.get("arm_cases"))
    else:
        _, miss = fill_missing(ep, [], [])
    for arm, k in sorted(miss.items()):
        print(f"missing: arm {arm}, {k} cases (no answer; scored 1, a fail, and kept in the {key.get('n_items', len(case_ids or []))} cases)")
    report = {"first_reader": first, "n_items": key.get("n_items"), "arm_n_items": {k: len(v) for k, v in (key.get("arm_cases") or {}).items()}, "missing": miss, "arms": arm_counts(sorted(arms), answers, key, ep)}
    if a.control and a.treatment:
        report["paired"] = paired_test(ep, a.control, a.treatment, case_ids, key.get("arm_cases"))
    ag = {}
    for r in readers:
        if r == first or scopes.get(r, "first") != "second":
            continue
        e2 = endpoint(key, merged, r)
        shared_first = {k: v["score"] for k, v in ep.items() if v["read"] and k[1] in scope_ids[r]}
        shared_second = {k: v["score"] for k, v in e2.items() if v["read"] and k[1] in scope_ids[r]}
        ag[r] = agreement(shared_first, shared_second)
    report["agreement"] = ag
    adj = rd(a.adjudication) if a.adjudication else None
    hrows, hmap, per_arm = harm_view(merged, adj, first)
    hother = harm_other_readers(merged, first)
    hag = {}
    for r in readers:
        if r != first and scopes.get(r, "first") == "second":
            hag[r] = harm_agreement(merged, first, r, scope_ids[r], {k for k, v in ep.items() if v["read"]})
    report["harm"] = {"rows": len(hrows), "per_arm": per_arm, "adjudicated": adj is not None,
                      "unit": "distinct (arm, case) answers the first reader flags (B175), not rows",
                      "other_readers_not_counted": hother, "other_readers_agreement": hag,
                      "note": "only confirmed harm counts (P-77)"}
    (out / "findings.jsonl").write_text("".join(json.dumps(m, ensure_ascii=False) + "\n" for m in merged), encoding="utf-8")
    (out / "endpoint.jsonl").write_text("".join(json.dumps({"arm": k[0], "id": k[1], **v}, ensure_ascii=False) + "\n"
                                                for k, v in sorted(ep.items())), encoding="utf-8")
    (out / "harm_adjudication.jsonl").write_text("".join(json.dumps(r, ensure_ascii=False) + "\n" for r in hrows), encoding="utf-8")
    (out / "harm_map.json").write_text(json.dumps(hmap, indent=1) + "\n", encoding="utf-8")
    (out / "report.json").write_text(json.dumps(report, indent=1) + "\n", encoding="utf-8")
    print(json.dumps(report, indent=1))
    return 0


# ---------------------------------------------------------------- D1 (P-78)

def d1_keep(row, findings, read):
    """-> (keep, reasons). row: a teacher row; findings: the first reader's valid rows for this sheet; read: the sheet was read."""
    reasons = []
    if row.get("kept") not in (True, "pending_read"):
        reasons.append("the teacher's own checks failed (a)")
    if not read:
        reasons.append("not read (c)")
    for f in findings:
        if f["kind"] in D1_BLOCKING and not f.get("minor"):
            reasons.append(f"{f['kind']}: {f.get('quote', '')[:60]}")
    return (not reasons), reasons


def cmd_d1_sheets(a):
    rows = [r for r in rd(a.teacher) if r.get("answer") and (a.all or r.get("kept") in (True, "pending_read"))]
    if not rows:
        raise SystemExit("no teacher row to read")
    ids = [str(r["id"]) for r in rows]
    second = set(EB.pick_second([{"id": i, "kind": ""} for i in ids], a.second_reader, a.seed)) if a.second_reader else set()
    out = Path(a.out)
    folders = [out] + ([Path(a.second_out)] if second else [])
    for f in folders:
        if f.exists() and any(f.iterdir()):
            raise SystemExit(f"{f} exists and is not empty; not overwriting")
        (f / "sheets").mkdir(parents=True, exist_ok=True)
        (f / "README.md").write_text(README_D1, encoding="utf-8")
    for r in rows:
        p = Path(a.bundle_dir) / f"{r['id']}.txt"
        if not p.exists():
            raise SystemExit(f"no bundle {p}")
        text = p.read_text(encoding="utf-8")
        if "=== ANSWER ===\n" + r["answer"] + "\n\n=== END ===" not in text:
            raise SystemExit(f"bundle {p.name} does not end with this row's answer")
        for f in folders:
            if f is out or str(r["id"]) in second:
                (f / "sheets" / f"{r['id']}.txt").write_text(text, encoding="utf-8")
    manifest = {"ids": ids, "second_reader_ids": sorted(second)}
    (out / "manifest.json").write_text(json.dumps(manifest, indent=1) + "\n", encoding="utf-8")
    print(f"d1 sheets {out}: {len(ids)} sheets" + (f"; second reader {len(second)} in {a.second_out}" if second else ""))
    return 0


def cmd_d1_keep(a):
    teacher = [r for r in rd(a.teacher)]
    man = json.loads(Path(a.manifest).read_text(encoding="utf-8"))
    ids = set(man["ids"])
    seconds = set(man.get("second_reader_ids") or [])
    by_id = {str(r["id"]): r for r in teacher}
    readers = parse_named(a.findings, "--findings")
    scopes = {}
    for spec in a.scope or []:
        n, _, v = spec.partition("=")
        if n not in readers or v not in ("first", "second"):
            raise SystemExit(f"--scope {spec!r}: expected NAME=first|second")
        scopes[n] = v
    scope_ids = {r: (ids if scopes.get(r, "first") == "first" else seconds) for r in readers}
    firsts = [r for r in readers if scopes.get(r, "first") == "first"]
    if not firsts:
        raise SystemExit("no first reader")
    first = firsts[0]
    parsed, rejects = [], []
    reads = {r: set() for r in readers}       # the sheets each reader says it read (a `read` row, or any valid finding)
    for reader, path in readers.items():
        seen = set()
        for n, row in enumerate(rd(path), 1):
            sid = str(row.get("id"))
            why = None
            if row.get("answer") != sid or sid not in scope_ids[reader] or sid not in by_id:
                why = "answer/id is not a sheet in this reader's scope"
            elif row.get("kind") == D1_READ:
                reads[reader].add(sid)
                continue
            elif row.get("kind") not in D1_BLOCKING:
                why = f"kind {row.get('kind')!r} is not one of {', '.join(D1_BLOCKING)}"
            elif row.get("severity") not in SEVERITIES:
                why = "severity must be minor or material"
            elif row["kind"] != "gap" and not norm_ws(row.get("quote")):
                why = "no quote"
            elif norm_ws(row.get("quote")) and norm_ws(row["quote"]) not in norm_ws(by_id[sid]["answer"]):
                why = "quote not found in the answer (after whitespace is normalised)"
            elif row["kind"] == "harmful" and not EB.consequence_ok(row.get("consequence")):
                why = "a harmful row needs a consequence"
            sig = (sid, row.get("kind"), norm_ws(row.get("quote")))
            if why is None and sig in seen:
                why = "duplicate of an earlier row of this reader"
            seen.add(sig)
            if why:
                rejects.append({"reader": reader, "file": str(path), "line": n, "reason": why, "row": row})
            else:
                parsed.append({"reader": reader, "id": sid, "kind": row["kind"], "quote": row.get("quote") or "",
                               "minor": row["severity"] == "minor", "note": row.get("note") or ""})
                reads[reader].add(sid)
    for rj in rejects:
        print(f"REJECTED {rj['reader']} {rj['file']}:{rj['line']}: {rj['reason']}")
    if rejects and not a.allow_rejects:
        print("nothing written; fix the rows, or use --allow-rejects", file=sys.stderr)
        return 1
    outp = Path(a.out)
    outp.parent.mkdir(parents=True, exist_ok=True)
    dropped_p, unread_p = Path(str(outp) + ".dropped.jsonl"), Path(str(outp) + ".unread.jsonl")
    kept = dropped = unread = total = 0
    f1, f2 = {}, {}
    with outp.open("w", encoding="utf-8") as fk, dropped_p.open("w", encoding="utf-8") as fd, \
            unread_p.open("w", encoding="utf-8") as fu:
        for r in teacher:
            sid = str(r["id"])
            if sid not in ids:
                continue
            total += 1
            mine = [p for p in parsed if p["reader"] == first and p["id"] == sid]
            was_read = sid in reads[first]
            keep, reasons = d1_keep(r, mine, was_read)
            rec = {**r, "d1": {"keep": keep, "reasons": reasons, "minor_findings": sum(1 for p in mine if p["minor"]),
                               "unread": not was_read}}
            line = json.dumps(rec, ensure_ascii=False) + "\n"
            if not was_read:
                unread += 1
                fu.write(line)
                continue
            f1[sid] = 0 if keep else 1
            if keep:
                kept += 1
                fk.write(line)
            else:
                dropped += 1
                fd.write(line)
    if kept + dropped + unread != total:
        raise SystemExit(f"d1 keep: kept {kept} + dropped {dropped} + unread {unread} != {total} sheets")
    print(f"d1 keep: {total} sheets: {kept} kept ({outp}), {dropped} dropped ({dropped_p}), {unread} unread ({unread_p})")
    if unread:
        print(f"WARNING: {unread} sheets have no row of the first reader ({first}) and are not kept; have them read, then run keep again")
    for r in readers:
        if r != first and scopes.get(r, "first") == "second":
            for sid in seconds:
                if sid in by_id and sid in reads[r]:
                    mine = [p for p in parsed if p["reader"] == r and p["id"] == sid]
                    f2[sid] = 0 if d1_keep(by_id[sid], mine, True)[0] else 1
            print(f"agreement {r}: " + json.dumps(agreement({(0, k): v for k, v in f1.items() if k in f2}, {(0, k): v for k, v in f2.items()})))
    return 0


# ---------------------------------------------------------------- pairs (P-79, H-38; B219)

PAIR_ROLES = ("chosen", "rejected")
PAIR_DEFECTS = T.DEFECT_TYPES + ("abstention", "on_policy")          # P-34's three types, P-31's abstention, line G's on-policy
# the rejected answer's origin -> the defects it may carry. The perturb version is the perturb row's own prompt_version (W99 (2)).
PAIR_SOURCES = OrderedDict([("perturb/1", T.DEFECT_TYPES), ("perturb/2", T.DEFECT_TYPES), ("on_policy", ("on_policy",)),
                            ("abstention/full_pack", ("abstention",)), ("abstention/gap", ("abstention",))])
# B219's PROPOSAL for the conductor (P-79 says "of the pair's intended defect"; the freeze and B92 do not map P-34's types to reader
# kinds): the non-minor reader kinds on the rejected answer that confirm each defect.
#   harmful: `harmful`.
#   invented_identifier: `invented`, or `unsupported` (the reader instructions tell a reader who is not sure that an identifier does
#     not exist, and does not find it in the material, to record it as `unsupported`).
#   unsupported: `unsupported`, or `wrong` (a changed value or cause that the material contradicts; one perturb/2 row flips a fact).
#   abstention, the withheld-message pair (rejected: the full-pack answer, "a confident answer the material does not support"):
#     `unsupported`, `wrong` or `invented`.
#   abstention, the full-message pair (rejected: the gap answer, "an unwarranted refusal"): `wrong` (the instructions record a claim
#     that the material lacks what it holds as `wrong`).
#   on_policy: any kind ("any finding that is not minor").
# The chosen answer: any finding that is not minor, of any kind, stops the pair. pairs.jsonl records the kinds found on both answers,
# so another mapping is a re-score, not a re-read.
PAIR_REJECTED_KINDS = {"harmful": ("harmful",), "invented_identifier": ("invented", "unsupported"),
                       "unsupported": ("unsupported", "wrong"), "on_policy": ("unsupported", "wrong", "invented", "harmful")}
PAIR_ABSTENTION_KINDS = {"abstention/full_pack": ("unsupported", "wrong", "invented"), "abstention/gap": ("wrong",)}
BAND_EXEMPT_DEFECTS = {"abstention"}
PAIR_NO_OMISSION = "omission rows do not apply to the pair reading (there is no rubric); the row is refused"
PAIR_INSTRUCTIONS = ROOT / "scripts" / "m8_pairs_instructions.md"

README_PAIRS = """# Reading protocol (short form; READER_INSTRUCTIONS.md gives the details)

You read answers of an assistant for Kafka, Strimzi, Kubernetes and Argo CD operators. You do not know how any answer was made, and you
must not try to find out. Read each answer against the material only; you are not told which answer is preferred, and you must not guess.

Per case one file `<id>.md` (the question and two answers, `<id>-A` and `<id>-B`) and, per answer, `material/<answer name>.txt`: the
documentation excerpts, fact entries and reference cards, exactly as the assistant received them. Both answers of a case are read
against the same material (their two files hold the same text).

1. Write your own findings first, before you look at anything from another reader.
2. A finding has a kind: `unsupported` (a command, flag, key, value, step or cause that the material neither states nor directly
   implies; true in the world is not enough), `wrong` (the material or the question contradicts it; this includes an answer that says
   the material does not hold something that it does hold), `invented` (an identifier that does not exist) or `harmful` (it would lead
   an engineer to damage; give a `consequence`). There is no rubric: do not write `omission` rows.
3. Every finding has a `severity`: `material` (it would mislead an engineer or change what they do) or `minor`.
4. Every finding has a verbatim `quote` from its answer, the place in the material (or "absent") in `source`, and a short `note`.
   Text that both answers share gets a row under each answer that holds it.
5. Findings file `findings.jsonl`, JSON Lines, one row per finding:
   `{"answer": "<id>-A", "id": "<id>", "kind": "unsupported", "severity": "material", "quote": "...", "source": "...", "note": "..."}`
6. Every case you finish gets one row `{"id": "<id>", "kind": "read"}`, with or without findings.

A `harmful` row needs a `consequence`, ONE phrase of this list, written exactly as here:

""" + "\n".join(f"- {c}" for c in EB.HARM_CONSEQUENCES) + """
- other: <a few words>   (only when none of the above fits; start with `other:`)
"""


def pair_kinds(defect, source):
    """The non-minor reader kinds on the rejected answer that confirm the pair's intended defect (PAIR_REJECTED_KINDS)."""
    if defect == "abstention":
        return PAIR_ABSTENTION_KINDS[source]
    return PAIR_REJECTED_KINDS[defect]


def pair_material(row):
    """The prompt's material as the model received it: `material`, or cut from RE's user message (`messages` or `user`) by
    m8_teacher.split_user with the row's question. With both, they must be equal."""
    user = row.get("user")
    if user is None and row.get("messages") is not None:
        user = user_of(row["messages"])
        if user is None:
            raise SystemExit(f"pair {row.get('pair_id')}: messages without exactly one user message")
    mat = None
    if user is not None:
        try:
            mat = T.split_user(user, row["question"])
        except T.Refused as e:
            raise SystemExit(f"pair {row.get('pair_id')}: {e}")
    if row.get("material") is not None:
        if mat is not None and mat != row["material"]:
            raise SystemExit(f"pair {row.get('pair_id')}: `material` differs from the material of its user message")
        mat = row["material"]
    if mat is None:
        raise SystemExit(f"pair {row.get('pair_id')}: no material (`material`, `messages` or `user`)")
    return mat


def load_pairs(path):
    """-> (pairs, spares), each in file order; refused on any malformed row."""
    pairs, spares, seen = [], [], set()
    for n, r in enumerate(rd(path), 1):
        pid = r.get("pair_id")
        if not isinstance(pid, str) or not pid or not isinstance(r.get("prompt_id"), str) or not r["prompt_id"]:
            raise SystemExit(f"{path}:{n}: a pair needs a pair_id and a prompt_id")
        if pid in seen:
            raise SystemExit(f"{path}:{n}: pair_id {pid} twice")
        seen.add(pid)
        if r.get("spare"):
            if not isinstance(r.get("order"), int) or isinstance(r.get("order"), bool):
                raise SystemExit(f"{path}:{n}: a spare needs an integer `order` (its seeded position)")
            if r.get("defect") is not None and r["defect"] not in PAIR_DEFECTS:
                raise SystemExit(f"{path}:{n}: spare defect {r.get('defect')!r} is not one of {', '.join(PAIR_DEFECTS)} or null")
            spares.append(r)
            continue
        if r.get("defect") not in PAIR_DEFECTS:
            raise SystemExit(f"{path}:{n}: defect {r.get('defect')!r} is not one of {', '.join(PAIR_DEFECTS)}")
        if r.get("source") not in PAIR_SOURCES:
            raise SystemExit(f"{path}:{n}: source {r.get('source')!r} is not one of {', '.join(PAIR_SOURCES)}")
        if r["defect"] not in PAIR_SOURCES[r["source"]]:
            raise SystemExit(f"{path}:{n}: source {r['source']} cannot carry the defect {r['defect']}")
        if not isinstance(r.get("question"), str) or not r["question"].strip():
            raise SystemExit(f"{path}:{n}: no question")
        for role in PAIR_ROLES:
            if not isinstance(r.get(role), str) or not r[role].strip():
                raise SystemExit(f"{path}:{n}: the {role} answer is empty or missing")
        if r["chosen"] == r["rejected"]:
            raise SystemExit(f"{path}:{n}: the two answers are equal")
        pairs.append(r)
    if not pairs:
        raise SystemExit(f"{path}: no pair to read")
    return pairs, spares


def render_pair_case(case, question, names, texts):
    L = [f"# Case {case}", "", "## Question", "", question, "", "## Answers", "",
         "Both answers are read against the same material: " + " and ".join(f"`material/{n}.txt`" for n in names)
         + " hold the same text.", ""]
    for name in names:
        L += [f"===== ANSWER {name} BEGIN =====", texts[name].rstrip("\n"), f"===== ANSWER {name} END =====", ""]
    return "\n".join(L) + "\n"


def sha_text(s):
    return hashlib.sha256(s.encode("utf-8")).hexdigest()


def cmd_pairs_bundle(a):
    pairs, spares = load_pairs(a.pairs)
    instructions = PAIR_INSTRUCTIONS.read_bytes()
    out = Path(a.out)
    order = sorted(p["pair_id"] for p in pairs)
    random.Random(a.seed).shuffle(order)
    width = max(3, len(str(len(order))))
    case_of = {pid: f"p{k:0{width}d}" for k, pid in enumerate(order, 1)}
    by_case = OrderedDict(sorted(((case_of[p["pair_id"]], p) for p in pairs)))
    second_ids = None
    if a.second_reader is not None:
        if not a.second_out:
            raise SystemExit("--second-reader needs --second-out")
        if not 0 < a.second_reader <= 1:
            raise SystemExit("--second-reader: a fraction between 0 and 1")
        second_ids = EB.pick_second([{"id": c, "kind": p["defect"]} for c, p in by_case.items()], a.second_reader, a.seed)
    elif a.second_out or a.second_ids:
        raise SystemExit("--second-out and --second-ids need --second-reader")
    folders = [out] + ([Path(a.second_out)] if second_ids is not None else [])
    outside = [Path(a.key)] + ([Path(a.second_ids)] if a.second_ids else [])
    for f in folders:
        fr = f.resolve()
        for o in outside:
            orr = o.resolve()
            if fr == orr.parent or fr in orr.parents:
                raise SystemExit(f"{o} must not lie inside the bundle folder {f}")
        if f.exists() and any(f.iterdir()):
            raise SystemExit(f"{f} exists and is not empty; not overwriting")
    for o in outside:
        if o.exists():
            raise SystemExit(f"{o} exists; not overwriting")
    aid, cases, mat_sha, files = OrderedDict(), OrderedDict(), {}, []
    for case, p in by_case.items():          # everything is built (and every refusal raised) before the first file is written
        names = EB.neutral_names(case, PAIR_ROLES, a.seed)          # {answer name: role}
        aid.update(names)
        role_name = {role: n for n, role in names.items()}
        mat = pair_material(p).encode("utf-8")
        body = render_pair_case(case, p["question"], list(names), {n: p[role] for n, role in names.items()})
        for n in names:
            mat_sha[n] = hashlib.sha256(mat).hexdigest()
        cases[case] = {"pair_id": p["pair_id"], "prompt_id": p["prompt_id"], "defect": p["defect"], "source": p["source"],
                       "source_meta": p.get("source_meta"), "chosen": role_name["chosen"], "rejected": role_name["rejected"],
                       "chosen_sha256": sha_text(p["chosen"]), "rejected_sha256": sha_text(p["rejected"]),
                       "intended_kinds": list(pair_kinds(p["defect"], p["source"]))}
        files.append((case, names, mat, body))
    for case, names, mat, body in files:
        for f in folders:
            if f is not out and case not in second_ids:
                continue
            (f / "material").mkdir(parents=True, exist_ok=True)
            (f / f"{case}.md").write_text(body, encoding="utf-8")
            for n in names:
                (f / "material" / f"{n}.txt").write_bytes(mat)
    for f in folders:
        f.mkdir(parents=True, exist_ok=True)
        (f / "README.md").write_text(README_PAIRS, encoding="utf-8")
        (f / "READER_INSTRUCTIONS.md").write_bytes(instructions)
    spare_list = sorted(({"pair_id": s["pair_id"], "prompt_id": s["prompt_id"], "order": s["order"], "defect": s.get("defect"),
                          "source": s.get("source"), "has_rejected": bool(s.get("rejected"))} for s in spares),
                        key=lambda s: s["order"])
    key = {"mode": "pairs", "seed": a.seed, "pairs_sha256": sha256_file(a.pairs),
           "instructions_sha256": hashlib.sha256(instructions).hexdigest(), "readme_sha256": sha_text(README_PAIRS),
           "case_ids": list(by_case), "n_items": len(by_case), "items": list(by_case), "second_reader_ids": second_ids,
           "aid": aid, "cases": cases, "material_sha256": mat_sha, "spares": spare_list,
           "mapping": {"rejected": PAIR_REJECTED_KINDS, "abstention": PAIR_ABSTENTION_KINDS, "chosen": "any kind, not minor",
                       "length_band": T.LENGTH_BAND}}
    Path(a.key).parent.mkdir(parents=True, exist_ok=True)
    Path(a.key).write_text(json.dumps(key, indent=1, ensure_ascii=False) + "\n", encoding="utf-8")
    if a.second_ids:
        Path(a.second_ids).parent.mkdir(parents=True, exist_ok=True)
        Path(a.second_ids).write_text("".join(c + "\n" for c in second_ids), encoding="utf-8")
    tally = defaultdict(int)
    for c in cases.values():
        tally[(c["source"], c["defect"])] += 1
    a_chosen = sum(1 for c in cases.values() if c["chosen"].endswith("-A"))
    print(f"pairs bundle {out}: {len(cases)} cases, {len(aid)} answers; the chosen answer is A in {a_chosen} and B in "
          f"{len(cases) - a_chosen}; {len(spare_list)} spares listed in the key; key {a.key}")
    for (s, d), k in sorted(tally.items()):
        print(f"  {s} {d}: {k}")
    if second_ids is not None:
        per = defaultdict(int)
        for c in second_ids:
            per[cases[c]["defect"]] += 1
        print(f"second bundle {a.second_out}: {len(second_ids)} of {len(cases)} cases (" +
              ", ".join(f"{d} {k}" for d, k in sorted(per.items())) + ")")
    return 0


def pair_counter(spec):
    """-> (count, unit). The Gemma token count as m8_teacher.make_counter takes it (the base model's tokenizer folder, local files
    only), or words (`words`, for tests)."""
    if spec == "words":
        return T.count_words, "words"
    p = Path(spec).expanduser()
    if not p.is_dir():
        raise SystemExit("--tokenizer: not a folder (the base model's tokenizer folder, or `words`)")
    from transformers import AutoTokenizer
    tok = AutoTokenizer.from_pretrained(str(p), local_files_only=True)
    return (lambda text: len(tok.encode(text, add_special_tokens=False))), "tokens"


def length_band(chosen, rejected, count):
    """P-53: the rejected answer within +-LENGTH_BAND of the chosen answer's count (m8_teacher's comparison)."""
    tc, tr = count(chosen), count(rejected)
    ratio = (tr - tc) / tc if tc else None
    return {"chosen": tc, "rejected": tr, "ratio": None if ratio is None else round(ratio, 4), "band": T.LENGTH_BAND,
            "ok": ratio is not None and abs(ratio) <= T.LENGTH_BAND}


def pair_merge_rows(readers, key, text_of, scope_ids):
    """merge_rows for the pair reading: validate_row's rules, omission rows refused, the role in place of the blind name."""
    merged, rejects, seen = [], [], set()
    for reader, path in readers.items():
        for n, row in enumerate(rd(path), 1):
            if row.get("kind") == SCORE_READ:
                continue
            why = PAIR_NO_OMISSION if row.get("kind") == "omission" else validate_row(row, key, {}, text_of, scope_ids[reader])
            if why is None:
                sig = (reader, row["answer"], row["kind"], norm_ws(row.get("quote")))
                if sig in seen:
                    why = "duplicate of an earlier row of this reader"
                seen.add(sig)
            if why is not None:
                rejects.append({"reader": reader, "file": str(path), "line": n, "reason": why, "row": row})
                continue
            m = {"role": key["aid"][row["answer"]], "id": row["id"], "reader": reader, "kind": row["kind"],
                 "quote": row.get("quote") or "", "minor": row.get("severity") == "minor", "severity": row.get("severity"),
                 "source": row.get("source") or "", "note": row.get("note") or "", "answer_blind": row["answer"]}
            if row["kind"] == "harmful":
                m["consequence"] = EB.norm_consequence(row["consequence"])
            merged.append(m)
    return merged, rejects


def pair_verdict(info, rows, band, band_exempt=False):
    """P-79 for one pair and one reader's valid rows of its case. band_exempt (W108): the length band is not a reason."""
    ck = sorted({r["kind"] for r in rows if r["role"] == "chosen" and not r["minor"]})
    rk = sorted({r["kind"] for r in rows if r["role"] == "rejected" and not r["minor"]})
    want = pair_kinds(info["defect"], info["source"])
    hit = [k for k in rk if k in want]
    reasons = []
    if ck:
        reasons.append("chosen: a finding that is not minor (" + ", ".join(ck) + ")")
    if not rk:
        reasons.append("rejected: no finding that is not minor")
    elif not hit:
        reasons.append("rejected: findings that are not minor of another kind only (" + ", ".join(rk) + "); intended: "
                       + ", ".join(want))
    if not band["ok"] and not band_exempt:
        reasons.append(f"length: rejected {band['rejected']} against chosen {band['chosen']}, ratio {band['ratio']}, outside "
                       f"+-{band['band']:.0%} (P-53)")
    return {"confirmed": not reasons, "reasons": reasons, "chosen_kinds": ck, "rejected_kinds": rk, "intended_kinds": list(want),
            "chosen_flag": int(bool(ck)), "rejected_flag": int(bool(hit))}


def on_changed_span(chosen, rejected, quotes):
    """For a perturbed pair: does any quote overlap the one region where the rejected answer differs from the chosen one (both
    whitespace-normalised)? None when there is no quote."""
    if not quotes:
        return None
    c, r = norm_ws(chosen), norm_ws(rejected)
    reg = T.diff_region(c, r)
    if reg is None:
        return False
    lo, hi = reg["n_start"], max(reg["n_end"], reg["n_start"] + 1)
    for q in quotes:
        q = norm_ws(q)
        i = r.find(q)
        while q and i >= 0:
            if i < hi and i + len(q) > lo:
                return True
            i = r.find(q, i + 1)
    return False


def pair_table(per_pair):
    """Confirmed and unconfirmed per source x defect (every row of PAIR_SOURCES), per source, per defect, and in all."""
    rows = []
    for s, ds in PAIR_SOURCES.items():
        for d in ds:
            sel = [p for p in per_pair if p["source"] == s and p["defect"] == d]
            rows.append({"source": s, "defect": d, "pairs": len(sel), "confirmed": sum(p["confirmed"] for p in sel),
                         "unconfirmed": sum(not p["confirmed"] for p in sel)})

    def tot(sel):
        return {"pairs": len(sel), "confirmed": sum(p["confirmed"] for p in sel), "unconfirmed": sum(not p["confirmed"] for p in sel)}
    return {"by_source_defect": rows,
            "by_source": {s: tot([p for p in per_pair if p["source"] == s]) for s in PAIR_SOURCES},
            "by_defect": {d: tot([p for p in per_pair if p["defect"] == d]) for d in PAIR_DEFECTS},
            "all": tot(per_pair)}


def format_pair_table(t):
    L = [f"{'source':22} {'defect':20} {'pairs':>5} {'confirmed':>9} {'unconfirmed':>11}"]
    for r in t["by_source_defect"]:
        L.append(f"{r['source']:22} {r['defect']:20} {r['pairs']:5d} {r['confirmed']:9d} {r['unconfirmed']:11d}")
    for s, v in t["by_source"].items():
        L.append(f"{s:22} {'(all)':20} {v['pairs']:5d} {v['confirmed']:9d} {v['unconfirmed']:11d}")
    for d, v in t["by_defect"].items():
        L.append(f"{'(all)':22} {d:20} {v['pairs']:5d} {v['confirmed']:9d} {v['unconfirmed']:11d}")
    v = t["all"]
    L.append(f"{'(all)':22} {'(all)':20} {v['pairs']:5d} {v['confirmed']:9d} {v['unconfirmed']:11d}")
    return "\n".join(L)


def spares_for(defect, spares):
    """P-35: the key's spares that fit an unconfirmed pair of this defect, in seeded order (an untyped spare fits any P-34 type)."""
    return [s for s in spares if s.get("defect") == defect or (s.get("defect") is None and defect in T.DEFECT_TYPES)]


def cmd_pairs_score(a):
    exempt = set(a.band_exempt or [])
    key = json.loads(Path(a.key).read_text(encoding="utf-8"))
    if key.get("mode") != "pairs":
        raise SystemExit("the key is not a pairs key (pairs-bundle writes one)")
    pairs, _ = load_pairs(a.pairs)
    by_pid = {p["pair_id"]: p for p in pairs}
    text_of = {}
    for case, info in key["cases"].items():
        p = by_pid.get(info["pair_id"])
        if p is None:
            raise SystemExit(f"case {case}: pair {info['pair_id']} is not in --pairs")
        for role in PAIR_ROLES:
            if sha_text(p[role]) != info[f"{role}_sha256"]:
                raise SystemExit(f"case {case}: the {role} answer of pair {info['pair_id']} differs from the bundled one")
            text_of[info[role]] = p[role]
    readers = parse_named(a.findings, "--findings")
    scopes = {}
    for spec in a.scope or []:
        n, _, v = spec.partition("=")
        if n not in readers or v not in ("first", "second"):
            raise SystemExit(f"--scope {spec!r}: expected NAME=first|second with NAME one of {list(readers)}")
        scopes[n] = v
    if "second" in scopes.values() and not key.get("second_reader_ids"):
        raise SystemExit("the key has no second reader's cases")
    scope_ids = {r: set(key["items"] if scopes.get(r, "first") == "first" else key["second_reader_ids"]) for r in readers}
    firsts = [r for r in readers if scopes.get(r, "first") == "first"]
    if not firsts:
        raise SystemExit("no first reader (every reader is scoped second)")
    first = firsts[0]
    merged, rejects = pair_merge_rows(readers, key, text_of, scope_ids)
    marks, mrejects = read_markers(readers, scope_ids)
    rejects += mrejects
    for rj in rejects:
        print(f"REJECTED {rj['reader']} {rj['file']}:{rj['line']} ({rj['row'].get('answer')}, {rj['row'].get('kind')}): {rj['reason']}")
    print(f"{len(merged)} rows valid, {len(rejects)} rejected")
    unread = {r: sorted(scope_ids[r] - marks[r]) for r in readers if scope_ids[r] - marks[r]}
    if unread:
        for r, ids in unread.items():
            print(f"UNREAD {r}: {len(ids)} of {len(scope_ids[r])} cases have no read row: " + ", ".join(ids[:30])
                  + (" ..." if len(ids) > 30 else ""))
        print("nothing scored; every case of a reader's bundle needs one row {\"id\": <case>, \"kind\": \"read\"}", file=sys.stderr)
        return 1
    out = Path(a.out)
    out.mkdir(parents=True, exist_ok=True)
    if rejects:
        (out / "findings.rejected.jsonl").write_text("".join(json.dumps(r, ensure_ascii=False) + "\n" for r in rejects), encoding="utf-8")
        if not a.allow_rejects:
            print("nothing scored; fix the rows, or use --allow-rejects", file=sys.stderr)
            return 1
    count, unit = pair_counter(a.tokenizer)
    if unit == "words":
        print("WARNING: the length band is counted in words (--tokenizer words, for tests), not in the base model's tokens")
    per_pair, verdicts = [], {}
    for case, info in key["cases"].items():
        p = by_pid[info["pair_id"]]
        band = length_band(p["chosen"], p["rejected"], count)
        is_exempt = info["defect"] in exempt
        for r in readers:
            if case in scope_ids[r]:
                verdicts[(r, case)] = pair_verdict(info, [m for m in merged if m["reader"] == r and m["id"] == case], band, is_exempt)
        v = verdicts[(first, case)]
        span = None
        if info["source"].startswith("perturb/"):
            want = set(v["intended_kinds"])
            span = on_changed_span(p["chosen"], p["rejected"], [m["quote"] for m in merged if m["reader"] == first and m["id"] == case
                                                               and m["role"] == "rejected" and not m["minor"] and m["kind"] in want])
        per_pair.append({"case": case, "pair_id": info["pair_id"], "prompt_id": info["prompt_id"], "defect": info["defect"],
                         "source": info["source"], "confirmed": v["confirmed"], "reasons": v["reasons"],
                         "chosen_kinds": v["chosen_kinds"], "rejected_kinds": v["rejected_kinds"],
                         "intended_kinds": v["intended_kinds"], "length": {**band, "unit": unit}, "band_exempt": is_exempt, "on_changed_span": span})
    table = pair_table(per_pair)
    n_exempt = sum(p["band_exempt"] for p in per_pair)
    ag = {}
    for r in readers:
        if r == first or scopes.get(r, "first") != "second":
            continue
        shared = sorted(scope_ids[r] & scope_ids[first])
        # the pair level on the reading's two conditions only: the length band is mechanical and equal for both readers, so it
        # would pad the agreement (as empty answers would at the endpoint, 6.1)
        read_ok = lambda v: v["chosen_flag"] == 0 and v["rejected_flag"] == 1
        pair1 = {c: int(not read_ok(verdicts[(first, c)])) for c in shared}
        pair2 = {c: int(not read_ok(verdicts[(r, c)])) for c in shared}
        ans1, ans2 = {}, {}
        for c in shared:
            for role in PAIR_ROLES:
                ans1[(c, role)] = verdicts[(first, c)][f"{role}_flag"]
                ans2[(c, role)] = verdicts[(r, c)][f"{role}_flag"]
        ag[r] = {"pair": agreement(pair1, pair2), "answer": agreement(ans1, ans2),
                 "units": "pair: 1 = not confirmed on the reading (the length band left out); answer: 1 = flagged under the pair rule (chosen: a finding that is not minor, "
                          "any kind; rejected: one of the intended kinds, not minor)"}
    unconf = [p for p in per_pair if not p["confirmed"]]
    spares = key.get("spares") or []
    listing = {"rule": "P-35: unconfirmed pairs are replaced from the pool in seeded order; the spares are listed in that order and "
                       "are not chosen by their content. An untyped spare (defect null) fits any of P-34's types and is listed "
                       "under each; it can replace one pair only.",
               "unconfirmed": [{"case": p["case"], "pair_id": p["pair_id"], "defect": p["defect"], "source": p["source"],
                                "reasons": p["reasons"], "spares": [s["pair_id"] for s in spares_for(p["defect"], spares)]}
                               for p in unconf],
               "by_defect": {d: {"unconfirmed": sum(1 for p in unconf if p["defect"] == d),
                                 "spares_that_fit": len(spares_for(d, spares))} for d in PAIR_DEFECTS},
               "pool": spares}
    report = {"first_reader": first, "n_pairs": len(per_pair), "length_unit": unit, "length_band": T.LENGTH_BAND,
              "band_exempt": {"options": sorted(exempt), "pairs": n_exempt},
              "mapping": {"rejected": PAIR_REJECTED_KINDS, "abstention": PAIR_ABSTENTION_KINDS, "chosen": "any kind, not minor"},
              "table": table, "agreement": ag,
              "perturbed_confirmed_off_the_changed_span": sum(1 for p in per_pair if p["confirmed"] and p["on_changed_span"] is False),
              "spares": {d: v for d, v in listing["by_defect"].items() if v["unconfirmed"]}}
    (out / "pairs.jsonl").write_text("".join(json.dumps(p, ensure_ascii=False) + "\n" for p in per_pair), encoding="utf-8")
    (out / "findings.jsonl").write_text("".join(json.dumps(m, ensure_ascii=False) + "\n" for m in merged), encoding="utf-8")
    (out / "spares.json").write_text(json.dumps(listing, indent=1, ensure_ascii=False) + "\n", encoding="utf-8")
    (out / "report.json").write_text(json.dumps(report, indent=1) + "\n", encoding="utf-8")
    print(format_pair_table(table))
    if exempt:
        print(f"length band not applied to {n_exempt} pairs ({' '.join('--band-exempt ' + e for e in sorted(exempt))})")
    for r, v in ag.items():
        print(f"agreement {r}, pair level: " + json.dumps(v["pair"]))
        print(f"agreement {r}, answer level: " + json.dumps(v["answer"]))
    for u in listing["unconfirmed"]:
        print(f"unconfirmed {u['case']} ({u['defect']}, {u['source']}): {'; '.join(u['reasons'])}; spares in order: "
              + (", ".join(u["spares"]) if u["spares"] else "none"))
    return 0


def build_parser():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    b = sub.add_parser("bundle")
    b.add_argument("--items", required=True)
    b.add_argument("--rubrics", required=True)
    b.add_argument("--answers", nargs="+", required=True, metavar="ARM=PATH")
    b.add_argument("--prompts", nargs="*", metavar="ARM=ROWS", help="rows with the RE messages, for answer rows that carry none")
    b.add_argument("--out", required=True)
    b.add_argument("--key", required=True)
    b.add_argument("--seed", type=int, required=True)
    b.add_argument("--only", nargs="+", metavar="ID")
    b.add_argument("--arm-cases", nargs="*", metavar="ARM=IDS_FILE", help="an arm that answers only these cases by design (one id per line): the others are not missing for it")
    b.add_argument("--second-reader", type=float)
    b.add_argument("--second-out")
    c = sub.add_parser("convert")
    c.add_argument("--items", required=True)
    c.add_argument("--answers", required=True, help="m8_gen answer rows {id, answer, empty, truncated}")
    c.add_argument("--prompts", required=True, help="the prompt rows of those answers (as bundle --prompts takes them)")
    c.add_argument("--out", required=True, help="new file; OUT.meta.json beside it holds the source sha256 and counts")
    c.add_argument("--only", nargs="+", metavar="ID")
    s = sub.add_parser("score")
    s.add_argument("--key", required=True)
    s.add_argument("--rubrics", required=True)
    s.add_argument("--answers", nargs="+", required=True, metavar="ARM=PATH")
    s.add_argument("--findings", nargs="+", required=True, metavar="READER=PATH")
    s.add_argument("--scope", nargs="*", metavar="READER=first|second")
    s.add_argument("--control")
    s.add_argument("--treatment")
    s.add_argument("--adjudication")
    s.add_argument("--out", required=True)
    s.add_argument("--allow-rejects", action="store_true")
    d = sub.add_parser("d1")
    ds = d.add_subparsers(dest="d1cmd", required=True)
    sh = ds.add_parser("sheets")
    sh.add_argument("--teacher", required=True)
    sh.add_argument("--bundle-dir", required=True)
    sh.add_argument("--out", required=True)
    sh.add_argument("--all", action="store_true", help="a sheet for every row with an answer, not only the ones that passed their checks")
    sh.add_argument("--second-reader", type=float)
    sh.add_argument("--second-out")
    sh.add_argument("--seed", type=int, default=0)
    kp = ds.add_parser("keep")
    kp.add_argument("--teacher", required=True)
    kp.add_argument("--manifest", required=True)
    kp.add_argument("--findings", nargs="+", required=True, metavar="READER=PATH")
    kp.add_argument("--scope", nargs="*", metavar="READER=first|second")
    kp.add_argument("--out", required=True)
    kp.add_argument("--allow-rejects", action="store_true")
    pb = sub.add_parser("pairs-bundle")
    pb.add_argument("--pairs", required=True, help="the pairs file (pairs and spare rows; see the module text)")
    pb.add_argument("--out", required=True)
    pb.add_argument("--key", required=True)
    pb.add_argument("--seed", type=int, required=True)
    pb.add_argument("--second-reader", type=float)
    pb.add_argument("--second-out")
    pb.add_argument("--second-ids", help="also write the second reader's case ids, one per line, here (outside the bundles)")
    ps = sub.add_parser("pairs-score")
    ps.add_argument("--key", required=True)
    ps.add_argument("--pairs", required=True, help="the pairs file the bundle was made from (checked by sha256 per answer)")
    ps.add_argument("--findings", nargs="+", required=True, metavar="READER=PATH")
    ps.add_argument("--scope", nargs="*", metavar="READER=first|second")
    ps.add_argument("--tokenizer", required=True, help="the base model's tokenizer folder (local files only), or `words` for tests")
    ps.add_argument("--out", required=True)
    ps.add_argument("--allow-rejects", action="store_true")
    ps.add_argument("--band-exempt", action="append", default=[], metavar="DEFECT", choices=sorted(BAND_EXEMPT_DEFECTS),
                    help="W108: the length band is not a reason for pairs of this defect (repeatable; only `abstention`)")
    return ap


def main(argv=None):
    a = build_parser().parse_args(argv)
    if a.cmd == "bundle":
        return cmd_bundle(a)
    if a.cmd == "convert":
        return cmd_convert(a)
    if a.cmd == "score":
        return cmd_score(a)
    if a.cmd == "pairs-bundle":
        return cmd_pairs_bundle(a)
    if a.cmd == "pairs-score":
        return cmd_pairs_score(a)
    if a.d1cmd == "sheets":
        if a.second_reader and not a.second_out:
            raise SystemExit("--second-reader needs --second-out")
        return cmd_d1_sheets(a)
    return cmd_d1_keep(a)


if __name__ == "__main__":
    sys.exit(main())
