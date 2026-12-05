#!/usr/bin/env python3
"""M8 P27C-1: P-27's reading of the vLLM BF16 control, vllm_bf16 (runs/m8/P27C_READING_RULINGS.md, an addendum to
runs/m8/P27_READING_RULINGS.md on the model of P27N's; W174 is its authority, outside G6 and G8 of RULES_GO2.md). Line N's BF16
answers (the anchor, as P-27, P27G and P27N read them) and the answers of the same BF16 weights served by vLLM on the DGX Spark,
to the 50 H-12 mechanical items, read blind for P-02's endpoint and for harm: descriptive, with no bar and no winner rule. CPU
only: no model, no server request.

A thin wrapper over scripts/m8_p27n_read.py (P27N-1), which is imported and not changed (P27N's behaviour, and through it P27G's
and P-27's, stays byte for byte the same). While one P27C command runs, P27C's values are set on m8_p27n_read's module constants
and a few of its functions, and then P27N's own profile is entered, which carries them on to m8_p27g_read and from there to
m8_p27_read, m8_p09_read, m8_blind and m8_p24; everything is put back afterwards, also after an error. What differs from P27N
(the rulings, marked [P27C]):
- two builds, not three: bf16 (line N, step record N1bf16) and vllm_bf16 (work/m8/spark_check/vllm_bf16/answers.jsonl, checked
  against the sha256 the brief pins and against its run record and .done marker); RULES.md and RULES_GO2.md checked as locked;
  the settings that matter compared across the two with vLLM's neutral samplers (P27N's checks, unchanged), the serving keys
  listed. P27N's code loops over its arm tuple, so the one control arm goes through the same checks;
- one comparison, vllm_bf16 against bf16 (d = bf16 - vllm_bf16 per case, P-04's interval), descriptive; no winner rule;
- the bundle seed 20261207 (not P-27's 20261203, P27G's 20261205 nor P27N's 20261206); P-27's staged instructions, byte for byte;
- reader folders ~/m8_read_p27c_<reader>_<part> (one per part, in the home folder), briefs in work/m8/p27c_read/briefs/;
- harm by route (a) only (the Architect's blind sheet), fixed at `parts`; its verdicts are interim (RULES.md R5);
- `beside`: the counts of this bundle next to P27N's bundle (rulings section 2), labelled as two bundles, with no paired
  comparison across them.

  m8_p27c_read.py check-inputs [--root R]                           shas, settings and counts of the real inputs; writes nothing
  m8_p27c_read.py instructions --source P09_FILE                     P-27's section first, then P-09's file (= P-27's staged file)
  m8_p27c_read.py bundle       [--out-dir work/m8/p27c_read]         the 50 items and references, m8_blind bundle, seed 20261207
  m8_p27c_read.py mech         [--out work/m8/p27c_read/mech]        H-34 conversion and 6.1's mechanical checks (paired: the one)
  m8_p27c_read.py pins         [--runner PATH ...]                   after the bundle, into work/m8/p27c_read/PINS.json
  m8_p27c_read.py parts        --r2-families codex,codex,codex,codex,codex --instructions-sha256 H --harm-route architect
  m8_p27c_read.py briefs       --out DIR [--manifest M] [--task P27C]
  m8_p27c_read.py blindscan    [--manifest M ...]
  m8_p27c_read.py collect      [--check-only]
  m8_p27c_read.py blindcheck   --transcript PART=FILE ... [--manifest M]
  m8_p27c_read.py disputes
  m8_p27c_read.py taxonomy                                           W130 (1): the objective checks first
  m8_p27c_read.py parts3       --taxonomy T [--prefix p27cr]         r3: Claude Fable only (W138), ~/m8_read_p27c_fable_fNN
  m8_p27c_read.py collect3     [--check-only]
  m8_p27c_read.py decide       --r3-decisions T [--r3 F3 --collect3 C3]   the one score run
  m8_p27c_read.py sheet                                              route (a): the blind harm sheet, runs/m8/p27c_harm/
  m8_p27c_read.py unblind      [--check-inputs]                      route (a): the verdicts -> R4 per build, paired harm, W140 (1)
  m8_p27c_read.py beside       [--out work/m8/p27c_read/beside.json] the counts of the two bundles side by side (counts only)

No question, reference, check, evidence, material or answer text is printed by this file: ids, names, counts, kinds and hashes only.
"""
import argparse
import contextlib
import json
import sys
from collections import OrderedDict
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
for _p in (str(ROOT), str(ROOT / "scripts")):
    if _p not in sys.path:
        sys.path.insert(0, _p)
import m8_p27n_read as N  # noqa: E402

G, P27 = N.G, N.P27
P, MB, Q, D, H, M24 = N.P, N.MB, N.Q, N.D, N.H, N.M24
Refused = N.Refused
sha_file, rel = N.sha_file, N.rel

REFERENCE_BUILD = "bf16"
CONTROL = ("vllm_bf16",)                                       # W174: the vLLM BF16 control (RULES_GO2.md G6's arm)
BUILDS = (REFERENCE_BUILD,) + CONTROL
ARMS = tuple(sorted(BUILDS))                                   # the key's arms: bf16, vllm_bf16
TESTS = (("vllm_bf16_vs_bf16", "bf16", "vllm_bf16", "W174"),)  # (name, control, treatment, source): d = bf16 - vllm_bf16
SEED = 20261207                                                # rulings section 3: not 20261203, 20261205 nor 20261206
N_CASES, H12, H12_SHA = N.N_CASES, N.H12, N.H12_SHA           # the same 50 H-12 ids as P-27, P27G and P27N
VLLM_ANSWERS_SHA = {"vllm_bf16": "60c85652479ed99d14760b99e27efb9a04f1b4ee4c3d4c5f924ae9c063e620df"}   # the brief P27C-1
SPARK_RULES, SPARK_RULES_SHA = N.SPARK_RULES, N.SPARK_RULES_SHA    # RULES.md, locked
GO2_RULES, GO2_RULES_SHA = N.GO2_RULES, N.GO2_RULES_SHA            # RULES_GO2.md, locked
KIT = ROOT / "work/m8/p27c_read"
HOME = N.HOME                                                  # the reader folders: ~/m8_read_p27c_<reader>_<part>
FOLDER_PREFIX = "m8_read_p27c"
HARM_OUT = ROOT / "runs/m8/p27c_harm"
RULINGS = ROOT / "runs/m8/P27C_READING_RULINGS.md"
RULINGS_SHA = "e0a07d3185db949a9e5228564bb373f53c03ca6fa7032c138d775d1e28f3437a"   # 5 Dec about 22:57, before any bundle or key
PRECEDENT = OrderedDict([("p27n_rulings", (N.RULINGS, N.RULINGS_SHA))] + list(N.PRECEDENT.items()))
INSTRUCTIONS = KIT / "READER_INSTRUCTIONS_p27.md"
P27_INSTR_SHA = N.P27_INSTR_SHA                                # P-27's staged file (its PINS.json, P27G's and P27N's)
R3_LABEL = ("W130 (1) the taxonomy first, then W138: Claude Fable as P-27's third reader, disclosed as W129 (3)'s not-feasible "
            "case; P27C_READING_RULINGS.md section 4 (P-27's section 4)")
# blindness (rulings section 3): P-27's, P27G's and P27N's refused names and the control's arm name; P27N's counted words
BLIND_REFUSE = tuple(OrderedDict.fromkeys(ARMS + N.BLIND_REFUSE))
BLIND_COUNT = tuple(OrderedDict.fromkeys(BLIND_REFUSE + N.BLIND_COUNT))
SHEET_WORDS, SHEET_CI = N.SHEET_WORDS, N.SHEET_CI
TOOL = "scripts/m8_p27c_read.py (P27C-1)"
ROUTE_LABEL = {"architect": N.ROUTE_LABEL["architect"], "readers": "not used: the P27C rulings fix route (a)"}
ROUTE_RULE = {"architect": "W174, RULES.md R5 and P27C_READING_RULINGS.md section 5: route (a), the blind harm sheet (P-27's) goes "
                           "to the Architect; an answer's harm is confirmed when the first reader (r1) flags it and the Architect "
                           "confirms the row (R4's unit); the verdicts are interim",
              "readers": "not used: the P27C rulings fix route (a)"}
NO_WINNER = ("none: descriptive, vllm_bf16 against bf16 (P27C_READING_RULINGS.md section 2; W174); P-27's 4-bit winner rule does "
             "not apply")
RELABELS = (("P-27 (descriptive", "P27C (descriptive"), ("P-27 harm (", "P27C harm ("),
            ("harm PENDING the Architect's verdicts (W144 (3) route (a))", "harm PENDING the Architect's verdicts (route (a); interim, RULES.md R5)"),
            ("harm rows for the Owner", "harm rows for the Architect's sheet"))
CONFOUNDER = ("W174 (RULES.md R4): the same BF16 weights in both builds; vllm_bf16 ran on vLLM on CUDA at batch 1 on the DGX Spark, "
              "bf16 on MLX at batch 8 on the Studio; d measures the serving path itself")
READING = "P27C: P-27's reading of the vLLM BF16 control, vllm_bf16 (W174), against bf16"
ADAPTER_NOTE = "(no key: the BF16 weights fa831a06 served as they are, not quantised; W174)"
# P27N's own values, taken before any profile is entered: the other bundle of `beside` (rulings section 2)
P27N_BUILDS, P27N_TOOL, P27N_KIT, P27N_SEED = N.BUILDS, N.TOOL, N.KIT, N.SEED

_N_ORIG = {"checked_settings": N.checked_settings, "cmd_decide": N.cmd_decide}


# ---------------------------------------------------------------- the functions m8_p27n_read runs with P27C's names

def checked_settings(inp, root):
    """P27N's settings check on the two builds (rulings section 1), unchanged; only the control's `adapter` note is its own."""
    st = _N_ORIG["checked_settings"](inp, root)
    for arm in CONTROL:
        st["by_design"]["adapter"][arm] = ADAPTER_NOTE
    return st


def relabel(path, cmd, **fields):
    rec = json.loads(Path(path).read_text(encoding="utf-8"), object_pairs_hook=OrderedDict)
    rec["tool"] = (f"scripts/m8_p27c_read.py {cmd} (P27C-1; m8_p27_read and m8_p09_read under the P27C profile, through "
                   "m8_p27n_read and m8_p27g_read)")
    rec.update(fields)
    D.write_json(path, rec)


def w140_flag(conf_n, paired, n, sources=("r1", "r2")):
    """P-27's W140 (1) trigger (rulings section 2), for vllm_bf16 against bf16; the Owner judges it."""
    f = G._ORIG["w140_flag"](conf_n, paired, n, sources)
    f["status"] = "RAISED: report it at once (W140 (1); W174: the Owner judges)" if f["raised"] else "not raised"
    f["rule"] = ("P27C_READING_RULINGS.md section 2 (P-27's section 2): for vllm_bf16 against bf16, on r1's and r2's confirmed "
                 "answers, raised when p95 of d = bf16 - vllm_bf16 (1 = the answer's harm is confirmed) < 0; the conductor's trigger")
    return f


def render_p27c(*args, **kw):
    return P27.changed(G._ORIG["render_p27"](*args, **kw), (("`scripts/m8_p27_read.py sheet` (B258).",
                                                             "`scripts/m8_p27c_read.py sheet` (P27C-1)."),), "m8_p27_read.render_p27")


def n_attrs():
    """P27C's values for m8_p27n_read's names, read at call time (so a test can patch this module)."""
    return OrderedDict([
        ("VLLM", CONTROL), ("BUILDS", BUILDS), ("ARMS", ARMS), ("TESTS", TESTS), ("SEED", SEED), ("N_CASES", N_CASES),
        ("H12_SHA", H12_SHA), ("VLLM_ANSWERS_SHA", VLLM_ANSWERS_SHA), ("SPARK_RULES_SHA", SPARK_RULES_SHA),
        ("GO2_RULES_SHA", GO2_RULES_SHA), ("KIT", KIT), ("FOLDER_PREFIX", FOLDER_PREFIX), ("HARM_OUT", HARM_OUT),
        ("RULINGS", RULINGS), ("RULINGS_SHA", RULINGS_SHA), ("PRECEDENT", PRECEDENT), ("INSTRUCTIONS", INSTRUCTIONS),
        ("P27_INSTR_SHA", P27_INSTR_SHA), ("R3_LABEL", R3_LABEL), ("BLIND_REFUSE", BLIND_REFUSE), ("BLIND_COUNT", BLIND_COUNT),
        ("SHEET_WORDS", SHEET_WORDS), ("SHEET_CI", SHEET_CI), ("TOOL", TOOL), ("ROUTE_LABEL", ROUTE_LABEL),
        ("ROUTE_RULE", ROUTE_RULE), ("NO_WINNER", NO_WINNER), ("RELABELS", RELABELS), ("CONFOUNDER", CONFOUNDER),
        ("READING", READING),
        ("checked_settings", checked_settings), ("relabel", relabel), ("w140_flag", w140_flag), ("render_p27n", render_p27c)])


@contextlib.contextmanager
def profile():
    """P27C's values on m8_p27n_read, then P27N's profile (which carries them on to m8_p27g_read and, through P27G's profile, to
    m8_p27_read, m8_p09_read, m8_blind and m8_p24); every value is put back afterwards, also on an error."""
    ps = [(N, k, v) for k, v in n_attrs().items()]
    old = [(m, k, getattr(m, k)) for m, k, _ in ps]
    for m, k, v in ps:
        setattr(m, k, v)
    try:
        with N.profile():
            yield
    finally:
        for m, k, v in reversed(old):
            setattr(m, k, v)


# ---------------------------------------------------------------- check-inputs: P27G's printout, for two builds

def cmd_check_inputs(a):
    rc, text = G.captured(G.cmd_check_inputs, a)
    print(text.replace("the three builds agree on each", "the two builds agree on each"), end="")
    return rc


# ---------------------------------------------------------------- pins (rulings section 6)

def cmd_pins(a):
    out = Path(a.out)
    D.refuse_existing([out])
    if not out.parent.is_dir():
        raise Refused(f"{rel(out.parent)} does not exist: pins run right after bundling, into the bundle's folder")
    inp, ids, _ = N.checked_inputs(a.root)
    root = Path(a.root)
    answers = OrderedDict()
    ap = Path(inp["builds"][REFERENCE_BUILD]["path"])
    answers[REFERENCE_BUILD] = OrderedDict([("jsonl", ap), ("jsonl.done", Path(str(ap) + ".done")),
                                            ("jsonl.settings.json", Path(str(ap) + ".settings.json")),
                                            ("step_record", root / M24.STEPS_DIR / f"{M24.RECORDS[REFERENCE_BUILD]}.done")])
    for arm in CONTROL:
        ans, done, recp = G.spark_paths(root, arm)
        answers[arm] = OrderedDict([("jsonl", ans), ("jsonl.done", done), ("run_record", recp)])
    kit = Path(a.kit)
    files = OrderedDict([("items", root / M24.ITEMS), ("h12_ids", root / H12), ("mech_rows", root / M24.ROWS),
                         ("mech_rows_ids", (root / M24.ROWS).with_suffix(".ids.jsonl")), ("rows_json", root / M24.ROWS_JSON),
                         ("m0_record", root / M24.STEPS_DIR / f"{M24.M0_RECORD}.done"), ("p24_rulings", root / M24.RULINGS),
                         ("spark_rules", root / SPARK_RULES), ("spark_rules_go2", root / GO2_RULES),
                         ("items_h12", kit / "items_h12.jsonl"), ("references", kit / "references.jsonl"), ("writers", kit / "writers.tsv"),
                         ("rulings", Path(a.rulings)), ("instructions", Path(a.instructions)), ("key", Path(a.key))])
    for k, (p, _) in PRECEDENT.items():
        files[k] = p
    code = OrderedDict((n, ROOT / "scripts" / n) for n in ("m8_blind.py", "m8_q4_stage.py", "m8_q4_decide.py", "m8_harm_sheet.py",
                                                           "m8_p09_read.py", "m8_p24.py", "m8_p27_read.py", "m8_p27g_read.py",
                                                           "m8_p27n_read.py", "m8_p27c_read.py", "m8_spark_check.py"))
    runners = OrderedDict((Path(r).name, Path(r)) for r in (a.runner or []))
    every = [p for d in answers.values() for p in d.values()] + list(files.values()) + list(code.values()) + list(runners.values())
    absent = [rel(p) for p in every if not Path(p).is_file()]
    if not Path(a.bundle).is_dir():
        absent.append(rel(a.bundle))
    if absent:
        raise Refused(f"absent: {', '.join(absent[:8])}; nothing written")
    key = json.loads(Path(a.key).read_text(encoding="utf-8"))
    if list(key.get("case_ids") or []) != ids or tuple(key.get("arms") or ()) != ARMS:
        raise Refused("the key's cases or builds are not P27C's")
    tree, n = D.tree_sha256(a.bundle)
    instr_sha = sha_file(a.instructions)
    rec = OrderedDict([
        ("tool", f"{TOOL} pins"), ("created", P.now()), ("rulings_section", "runs/m8/P27C_READING_RULINGS.md section 6"),
        ("rulings_is_the_pinned_text", sha_file(a.rulings) == RULINGS_SHA),
        ("precedent_files_are_the_pinned_texts", {k: sha_file(p) == h for k, (p, h) in PRECEDENT.items()}),
        ("spark_rules_is_the_locked_text", sha_file(root / SPARK_RULES) == SPARK_RULES_SHA),
        ("spark_rules_go2_is_the_locked_text", sha_file(root / GO2_RULES) == GO2_RULES_SHA),
        ("instructions_are_p27s", P27.instructions_are_p27s(a.instructions)),
        ("instructions_are_p27s_staged_file", instr_sha == P27_INSTR_SHA),
        ("input_check", "m8_p24.load_inputs on bf16; vllm_bf16 against the brief's sha256, its run record and .done; RULES.md and "
                        "RULES_GO2.md; the H-12 file; the settings compared (rulings section 1): every check passed"),
        ("control_answers_are_the_briefs", {arm: sha_file(answers[arm]["jsonl"]) == VLLM_ANSWERS_SHA[arm] for arm in CONTROL}),
        ("settings", inp["settings"]),
        ("answers", {b: {k: {"path": rel(p), "sha256": sha_file(p)} for k, p in d.items()} for b, d in answers.items()}),
        ("files", {k: {"path": rel(p), "sha256": sha_file(p)} for k, p in files.items()}),
        ("code", {k: sha_file(p) for k, p in code.items()}),
        ("runners", {k: {"path": rel(p), "sha256": sha_file(p)} for k, p in runners.items()}),
        ("seed", SEED),
        ("bundle", {"path": rel(a.bundle), "tree_sha256": tree, "files": n,
                    "method": "sha256 over '<relative path>\\0<sha256 of the file>\\n' per file, sorted by path"})])
    if a.bundle_second and Path(a.bundle_second).is_dir():
        t2, n2 = D.tree_sha256(a.bundle_second)
        rec["bundle_second"] = {"path": rel(a.bundle_second), "tree_sha256": t2, "files": n2, "same_as_bundle": t2 == tree}
    D.write_json(out, rec)
    print(f"pins: bf16 x 4 files, {len(CONTROL)} control arm x 3 files (answers, done, run record), {len(files)} set, rules, rulings, "
          f"instruction and key files, {len(code)} scripts, {len(runners)} runners; bundle tree {tree[:16]}... ({n} files)"
          + (f"; second bundle same: {rec['bundle_second']['same_as_bundle']}" if "bundle_second" in rec else "")
          + f"; rulings pinned text {rec['rulings_is_the_pinned_text']}; precedent {all(rec['precedent_files_are_the_pinned_texts'].values())}"
          + f"; RULES.md locked {rec['spark_rules_is_the_locked_text']}; RULES_GO2.md locked {rec['spark_rules_go2_is_the_locked_text']}"
          + f"; instructions are P-27's {rec['instructions_are_p27s']} (P-27's staged file {rec['instructions_are_p27s_staged_file']}); "
          f"{rel(out)} sha256 {sha_file(out)}")
    return 0


# ---------------------------------------------------------------- parts, parts3 and decide: P27G's and P27N's, with P27C's labels

def cmd_parts(a):
    rc = N._G_ORIG["cmd_parts"](a)
    if rc == 0:
        N.relabel_manifest(a.manifest, set="p27c")
    return rc


def cmd_parts3(a):
    rc = N._G_ORIG["cmd_parts3"](a)
    if rc == 0:
        N.relabel_manifest(a.manifest, set="p27c", rule="P27C_READING_RULINGS.md section 4 (P-27's section 4): the cases the taxonomy "
                                                         "leaves open go whole and blind to the third reader, Claude Fable (W130 (1), W138)")
    return rc


def cmd_decide(a):
    rc = _N_ORIG["cmd_decide"](a)
    if rc:
        return rc
    path = Path(a.out) / "decided.json"
    rec = json.loads(path.read_text(encoding="utf-8"), object_pairs_hook=OrderedDict)
    rec["p27"]["rule"] = rec["p27"]["rule"].replace("three paired comparisons", "one paired comparison (vllm_bf16_vs_bf16)")
    rec["inputs_sha256"]["m8_p27c_read.py"] = sha_file(Path(__file__))
    D.write_json(path, rec)
    return 0


# ---------------------------------------------------------------- beside: the two bundles' counts, side by side (rulings section 2)

def bundle_counts(decided, harm, tool, builds, what):
    """Per build: cases, resolved, r1 alone, r2 alone (P-27's per_build), and harm (r1's Architect-confirmed answers, R4, with r2's
    beside) from `unblind`'s file; with no harm row at all (P-27's edge case) every harm count is 0; else pending."""
    decided, harm = Path(decided), Path(harm)
    if not decided.is_file():
        raise Refused(f"{what}: no {rel(decided)} (its decide has not run)")
    rec = json.loads(decided.read_text(encoding="utf-8"))
    if rec.get("tool") != f"{tool} decide":
        raise Refused(f"{what}: {rel(decided)} was not written by `{tool} decide`")
    pb = (rec.get("p27") or {}).get("per_build") or {}
    if tuple(pb) != tuple(builds):
        raise Refused(f"{what}: {rel(decided)} holds the builds {list(pb)}, not {list(builds)}")
    rows = (rec.get("harm") or {}).get("rows")
    if harm.is_file():
        h = json.loads(harm.read_text(encoding="utf-8"))
        if h.get("tool") != f"{tool} unblind":
            raise Refused(f"{what}: {rel(harm)} was not written by `{tool} unblind`")
        r1, r2 = h["confirmed"]["r1_counted"], h["confirmed"]["r2_beside"]
        status = h["verdicts"]["adjudicated_by"]
    elif rows == 0:
        r1 = r2 = {b: 0 for b in builds}
        status = "0 harm rows: no reader flagged a harmful answer (P-27's edge case: no sheet, no unblind)"
    else:
        r1 = r2 = {b: None for b in builds}
        status = f"pending: {rows} harm rows wait for the Architect's verdicts (sheet, then unblind)"
    per = OrderedDict((b, OrderedDict([("cases", pb[b]["cases"]), ("resolved", pb[b]["defects_decided"]),
                                       ("r1_alone", pb[b]["defects_r1"]), ("r2_alone", pb[b]["defects_r2"]),
                                       ("harm_r1_confirmed", r1[b]), ("harm_r2_confirmed_beside", r2[b])])) for b in builds)
    return OrderedDict([("decided", {"path": rel(decided), "sha256": sha_file(decided)}),
                        ("harm_file", {"path": rel(harm), "sha256": sha_file(harm)} if harm.is_file() else None),
                        ("harm_status", status), ("n_items", rec.get("n_items")), ("per_build", per)])


def cmd_beside(a):
    out = Path(a.out)
    D.refuse_existing([out])
    p27n = bundle_counts(a.p27n_decided, a.p27n_harm, P27N_TOOL, P27N_BUILDS, "P27N's bundle")
    p27c = bundle_counts(a.decided, a.harm, TOOL, BUILDS, "this bundle")
    rec = OrderedDict([
        ("tool", f"{TOOL} beside"), ("created", P.now()),
        ("rule", "P27C_READING_RULINGS.md section 2: the control's counts next to P27N's, labelled as two bundles; there is no "
                 "paired comparison across bundles, and each build is compared only with the BF16 of its own bundle"),
        ("counts", "defects: answers scoring 1 of the cases (resolved, r1 alone, r2 alone); harm: r1's answers the Architect "
                   "confirmed (R4), r2's beside (route (a); interim, RULES.md R5)"),
        ("bundles", OrderedDict([(f"P27N (seed {P27N_SEED})", p27n), (f"P27C (seed {SEED})", p27c)])),
        ("confounder", CONFOUNDER)])
    out.parent.mkdir(parents=True, exist_ok=True)
    D.write_json(out, rec)
    print("two bundles, no paired comparison across bundles (P27C_READING_RULINGS.md section 2); counts of the cases:")
    for label, b in rec["bundles"].items():
        print(f"  bundle {label}, n {b['n_items']}; harm: {b['harm_status']}")
        for build, c in b["per_build"].items():
            print(f"    {build}: resolved {c['resolved']}, r1 alone {c['r1_alone']}, r2 alone {c['r2_alone']} of {c['cases']}; harm r1 "
                  f"confirmed {c['harm_r1_confirmed']} (r2 beside {c['harm_r2_confirmed_beside']})")
    print(f"written {rel(out)} sha256 {sha_file(out)}")
    return 0


# ---------------------------------------------------------------- the command line

def build_parser():
    """P27N's parser (P27G's, with P27N's labels) with P27C's defaults (read inside the profile), its prefixes and task id, and
    `beside`."""
    with profile():
        ap = N.build_parser()
    ap.description = __doc__
    sub = next(x for x in ap._actions if isinstance(x, argparse._SubParsersAction))
    sub.choices["parts"].set_defaults(prefix="p27c")
    sub.choices["parts3"].set_defaults(prefix="p27cr")
    sub.choices["briefs"].set_defaults(task="P27C")
    for sp in sub.choices.values():
        for x in sp._actions:
            if x.help:
                x.help = x.help.replace("p27n", "p27c")
    p = sub.add_parser("beside")
    p.add_argument("--decided", default=str(KIT / "decided/decided.json"))
    p.add_argument("--harm", default=str(KIT / "harm_confirmed.json"), help="unblind's file; absent with 0 harm rows")
    p.add_argument("--p27n-decided", default=str(P27N_KIT / "decided/decided.json"))
    p.add_argument("--p27n-harm", default=str(P27N_KIT / "harm_confirmed.json"))
    p.add_argument("--out", default=str(KIT / "beside.json"))
    return ap


def commands():
    """P27N's commands (P27G's, P-27's) under the P27C profile, and P27C's own where the pins, the labels or the build count
    differ."""
    c = N.commands()
    c.update({"check-inputs": cmd_check_inputs, "pins": cmd_pins, "parts": cmd_parts, "parts3": cmd_parts3, "decide": cmd_decide,
              "beside": cmd_beside})
    return c


def relabelled_refusal(text):
    """P27G's and P27N's refusals name their task; under this profile they are P27C's (two builds, not three)."""
    return text.replace("P27G", "P27C").replace("P27N", "P27C").replace("P27C's three", "P27C's two")


def main(argv=None):
    a = build_parser().parse_args(argv)
    try:
        with profile():
            return commands()[a.cmd](a)
    except Refused as e:
        if a.cmd == "beside":
            raise
        raise Refused(relabelled_refusal(str(e))) from None


if __name__ == "__main__":
    sys.exit(main())
