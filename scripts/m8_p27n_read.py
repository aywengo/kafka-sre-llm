#!/usr/bin/env python3
"""M8 P27N-1: P-27's reading of the two go-2 arms of the Spark check, nvfp4_mse and fp8_dyn (runs/m8/P27N_READING_RULINGS.md, an
addendum to runs/m8/P27_READING_RULINGS.md on the model of P27G's; runs/m8/spark_check/RULES_GO2.md G8 and RULES.md R4, R5).
Line N's BF16 answers (the anchor, as P-27 and P27G read them) and the NVFP4 and FP8 answers served by vLLM on the DGX Spark, to
the 50 H-12 mechanical items, read blind for P-02's endpoint and for harm: descriptive, with no bar and no winner rule. CPU only:
no model, no server request.

A thin wrapper over scripts/m8_p27g_read.py (P27G-1), which is imported and not changed (P27G's behaviour, and through it
P-27's, stays byte for byte the same). While one P27N command runs, P27N's values are set on m8_p27g_read's module constants and
a few of its functions, and then P27G's own profile is entered, which carries them on to m8_p27_read, m8_p09_read, m8_blind and
m8_p24; everything is put back afterwards, also after an error. What differs from P27G (the rulings, marked [P27N]):
- the builds: bf16 (line N, step record N1bf16), nvfp4_mse and fp8_dyn (work/m8/spark_check/<arm>/answers.jsonl, each checked
  against the sha256 the brief pins and against its run record and .done marker); RULES_GO2.md checked beside RULES.md; the
  settings that matter compared across the three with vLLM's neutral samplers (max tokens, greedy, seed, prompt rows and
  per-row prompt tokens, mode, tokenizer and chat template, stop ids, thinking stripped), the serving keys listed;
- two comparisons, each arm against bf16 (d = bf16 - arm per case, P-04's interval), descriptive; no winner rule;
- the bundle seed 20261206 (not P-27's 20261203 nor P27G's 20261205); P-27's staged instructions, byte for byte;
- reader folders ~/m8_read_p27n_<reader>_<part> (one per part, in the home folder), briefs in work/m8/p27n_read/briefs/;
- harm by route (a) only (the Architect's blind sheet), fixed at `parts`; its verdicts are interim (RULES.md R5).

  m8_p27n_read.py check-inputs [--root R]                           shas, settings and counts of the real inputs; writes nothing
  m8_p27n_read.py instructions --source P09_FILE                     P-27's section first, then P-09's file (= P-27's staged file)
  m8_p27n_read.py bundle       [--out-dir work/m8/p27n_read]         the 50 items and references, m8_blind bundle, seed 20261206
  m8_p27n_read.py mech         [--out work/m8/p27n_read/mech]        H-34 conversion and 6.1's mechanical checks (paired: the two)
  m8_p27n_read.py pins         [--runner PATH ...]                   after the bundle, into work/m8/p27n_read/PINS.json
  m8_p27n_read.py parts        --r2-families codex,codex,codex,codex,codex --instructions-sha256 H --harm-route architect
  m8_p27n_read.py briefs       --out DIR [--manifest M] [--task P27N]
  m8_p27n_read.py blindscan    [--manifest M ...]
  m8_p27n_read.py collect      [--check-only]
  m8_p27n_read.py blindcheck   --transcript PART=FILE ... [--manifest M]
  m8_p27n_read.py disputes
  m8_p27n_read.py taxonomy                                           W130 (1): the objective checks first
  m8_p27n_read.py parts3       --taxonomy T [--prefix p27nr]         r3: Claude Fable only (W138), ~/m8_read_p27n_fable_fNN
  m8_p27n_read.py collect3     [--check-only]
  m8_p27n_read.py decide       --r3-decisions T [--r3 F3 --collect3 C3]   the one score run
  m8_p27n_read.py sheet                                              route (a): the blind harm sheet, runs/m8/p27n_harm/
  m8_p27n_read.py unblind      [--check-inputs]                      route (a): the verdicts -> R4 per build, paired harm, W140 (1)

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
import m8_p27g_read as G  # noqa: E402

P27 = G.P27
P, MB, Q, D, H, M24 = G.P, G.MB, G.Q, G.D, G.H, G.M24
Refused = G.Refused
sha_bytes, sha_file, tilde, untilde, inside, rel = G.sha_bytes, G.sha_file, G.tilde, G.untilde, G.inside, G.rel

REFERENCE_BUILD = "bf16"
VLLM = ("nvfp4_mse", "fp8_dyn")                                # RULES_GO2.md G1
BUILDS = (REFERENCE_BUILD,) + VLLM
ARMS = tuple(sorted(BUILDS))                                   # the key's arms: bf16, fp8_dyn, nvfp4_mse
TESTS = (("nvfp4_mse_vs_bf16", "bf16", "nvfp4_mse", "RULES_GO2.md G8 (RULES.md R5)"),   # (name, control, treatment, source)
         ("fp8_dyn_vs_bf16", "bf16", "fp8_dyn", "RULES_GO2.md G8 (RULES.md R5)"))       # d = bf16 - arm
SEED = 20261206                                                # rulings section 3: not P-27's 20261203 nor P27G's 20261205
SIZE = G.SIZE
N_CASES, H12, H12_SHA = G.N_CASES, G.H12, G.H12_SHA           # the same 50 H-12 ids as P-27 and P27G
SPARK, ANS, DONE, RECORD = G.SPARK, G.ANS, G.DONE, G.RECORD
VLLM_ANSWERS_SHA = {"nvfp4_mse": "440922a827ae45b9bca9642b3217c8c12cdea94082b7497f75450d1c58f546f4",    # the brief P27N-1
                    "fp8_dyn": "a87f71cb7502d3b8989e86d01d5b0d21b1e7a3918374402f131644a62811a667"}
SPARK_RULES, SPARK_RULES_SHA = G.SPARK_RULES, G.SPARK_RULES_SHA                        # RULES.md, locked
GO2_RULES = "runs/m8/spark_check/RULES_GO2.md"
GO2_RULES_SHA = "16b725edd67b8efd428189a5823deec0a42bdb9c240b651d4a23507890df27d2"     # locked before the first vLLM answer
KIT = ROOT / "work/m8/p27n_read"
BF16_ANSWERS = G.BF16_ANSWERS
HOME = G.HOME                                                  # the reader folders: ~/m8_read_p27n_<reader>_<part>
FOLDER_PREFIX = "m8_read_p27n"
HARM_OUT = ROOT / "runs/m8/p27n_harm"
RULINGS = ROOT / "runs/m8/P27N_READING_RULINGS.md"
RULINGS_SHA = "2a28aac7af7e42e26c8a3a37b63efcd20bd482674cdba66e8d720efd4b8f4dc9"   # 5 Dec about 19:46, before any bundle or key
PRECEDENT = OrderedDict([("p27g_rulings", (G.RULINGS, G.RULINGS_SHA))] + list(G.PRECEDENT.items()))
INSTRUCTIONS = KIT / "READER_INSTRUCTIONS_p27.md"
P27_INSTR_SHA = G.P27_INSTR_SHA                                # P-27's staged file (its PINS.json and P27G's)
R3_LABEL = ("W130 (1) the taxonomy first, then W138: Claude Fable as P-27's third reader, disclosed as W129 (3)'s not-feasible "
            "case; P27N_READING_RULINGS.md section 4 (P-27's section 4)")
# blindness (rulings section 3): P-27's and P27G's refused names, the arm names and the vLLM words; counted beside them
BLIND_REFUSE = tuple(OrderedDict.fromkeys(ARMS + tuple(t for t in G.BLIND_REFUSE if t not in G.ARMS) + ("nvfp4", "fp8", "vllm")))
BLIND_COUNT = tuple(OrderedDict.fromkeys(BLIND_REFUSE + tuple(t for t in G.BLIND_COUNT if t not in G.ARMS)
                                         + ("fp4", "mse", "nvidia", "triton", "compressor")))
SHEET_WORDS = OrderedDict(list(G.SHEET_WORDS.items()) + [("nvfp4", r"\bnvfp4"), ("fp8", r"\bfp8"), ("vllm", r"\bvllm")])
SHEET_CI = G.SHEET_CI + ("nvfp4", "fp8", "vllm")
TOOL = "scripts/m8_p27n_read.py (P27N-1)"
ROUTE_LABEL = {"architect": G.ROUTE_LABEL["architect"], "readers": "not used: the P27N rulings fix route (a)"}
ROUTE_RULE = {"architect": "RULES.md R5, RULES_GO2.md G8 and P27N_READING_RULINGS.md section 5: route (a), the blind harm sheet "
                           "(P-27's) goes to the Architect; an answer's harm is confirmed when the first reader (r1) flags it and the "
                           "Architect confirms the row (R4's unit); the verdicts are interim",
              "readers": "not used: the P27N rulings fix route (a)"}
NO_WINNER = ("none: descriptive, each arm against bf16 (P27N_READING_RULINGS.md section 2; RULES_GO2.md G8, RULES.md R5); P-27's "
             "4-bit winner rule does not apply")
RELABELS = (("P-27 (descriptive", "P27N (descriptive"), ("P-27 harm (", "P27N harm ("),
            ("harm PENDING the Architect's verdicts (W144 (3) route (a))", "harm PENDING the Architect's verdicts (route (a); interim, RULES.md R5)"),
            ("harm rows for the Owner", "harm rows for the Architect's sheet"))
CONFOUNDER = ("RULES.md R4 (RULES_GO2.md G6): the arms ran on vLLM on CUDA on the DGX Spark, bf16 on MLX on the Studio; a difference "
              "cannot be put on the quantisation alone")
READING = "P27N: P-27's reading of the two go-2 arms, nvfp4_mse and fp8_dyn (RULES_GO2.md G8, RULES.md R5), each arm against bf16"
# the settings that must agree for the three builds (rulings section 1); vLLM's neutral samplers (m8_spark_check VLLM_SAMPLING)
NEUTRAL = {"temperature": 0.0, "top_k": -1, "top_p": 1.0, "min_p": 0.0, "repetition_penalty": 1.0, "presence_penalty": 0.0,
           "frequency_penalty": 0.0, "n": 1}
TOKENIZER_FILES, SPARK_SCRIPTS = G.TOKENIZER_FILES, G.SPARK_SCRIPTS

_G_ORIG = {"checked_inputs": G.checked_inputs, "cmd_parts": G.cmd_parts, "cmd_parts3": G.cmd_parts3, "cmd_decide": G.cmd_decide}


# ---------------------------------------------------------------- the inputs (rulings section 1)

def checked_inputs(root):
    """RULES_GO2.md and each vLLM arm's answers against the brief's sha256 first, then P27G's checks with P27N's arms (m8_p24.load_inputs
    on bf16, RULES.md, each arm's run record and .done, the H-12 ids file) and P27N's settings. -> (the input record, the 50 ids,
    {id: item})."""
    root = Path(root)
    go2 = root / GO2_RULES
    if not go2.is_file() or sha_file(go2) != GO2_RULES_SHA:
        raise Refused(f"{GO2_RULES}: absent or not the locked text (sha256 {GO2_RULES_SHA[:16]}...); nothing written")
    for arm in VLLM:
        ans = G.spark_paths(root, arm)[0]
        if not ans.is_file():
            raise Refused(f"build {arm}: no {rel(ans)} (the arm's run is not complete); nothing written")
        s = sha_file(ans)
        if s != VLLM_ANSWERS_SHA[arm]:
            raise Refused(f"build {arm}: answers sha256 {s} differs from the pinned {VLLM_ANSWERS_SHA[arm]} (brief P27N-1); stop, "
                          "nothing written")
    inp, ids, items = _G_ORIG["checked_inputs"](root)
    inp["shas"][GO2_RULES] = GO2_RULES_SHA
    return inp, ids, items


def checked_settings(inp, root):
    """Rulings section 1: the settings that matter, per build, must agree (vLLM's neutral samplers for the arms); the serving keys
    are listed beside them. -> {"compared": {key: value}, "by_design": {key: {build: value}}}."""
    root = Path(root)
    bf = inp["builds"][REFERENCE_BUILD]
    stp = Path(bf["path"] + ".settings.json")
    if not stp.is_file():
        raise Refused(f"build {REFERENCE_BUILD}: no {stp.name}; nothing written")
    st = json.loads(stp.read_text(encoding="utf-8"))
    donep = Path(bf["path"] + ".done")
    bdone = json.loads(donep.read_text(encoding="utf-8")) if donep.is_file() else {}
    model_dir = str(st.get("model") or "")
    tok_now = {f: (sha_file(root / model_dir / f) if (root / model_dir / f).is_file() else None) for f in TOKENIZER_FILES}
    eos = None
    for f in (root / model_dir / "generation_config.json", root / model_dir / "config.json"):   # as mlx_lm.load (P27G)
        if f.is_file() and json.loads(f.read_text(encoding="utf-8")).get("eos_token_id") is not None:
            eos = json.loads(f.read_text(encoding="utf-8"))["eos_token_id"]
            break
    eos = sorted(set(eos if isinstance(eos, list) else [eos])) if eos is not None else None
    bf_rows = {str(r["id"]): r for r in MB.rd(bf["path"])}
    vals = OrderedDict()                       # key -> {build: value}
    vals["max_tokens"] = {REFERENCE_BUILD: st.get("max_tokens")}
    vals["greedy_temperature_0"] = {REFERENCE_BUILD: st.get("temp") == 0}
    vals["seed"] = {REFERENCE_BUILD: st.get("seed")}
    vals["prompt_rows_sha256"] = {REFERENCE_BUILD: st.get("input_sha256")}
    vals["mode"] = {REFERENCE_BUILD: st.get("mode")}
    vals["tokenizer_and_template_folder"] = {REFERENCE_BUILD: model_dir}
    vals["tokenizer_files_sha256"] = {REFERENCE_BUILD: tok_now}
    vals["stop_ids"] = {REFERENCE_BUILD: eos}
    vals["prompt_tokens_per_row_equal_to_bf16"] = {REFERENCE_BUILD: len(bf_rows)}
    vals["thinking_stripped"] = {REFERENCE_BUILD: "m8_gen.strip_think"}           # m8_gen.py answer
    by_design = OrderedDict((k, {REFERENCE_BUILD: v}) for k, v in (
        ("server", "mlx_lm batch_generate on the Studio (m8_gen.py answer)"), ("model", st.get("model")), ("vllm_build", None),
        ("n_ctx", None), ("url", None), ("sampler_fields", None), ("base_tokenizer", None), ("rows", bdone.get("items")),
        ("bos_fix_used", None), ("adapter", st.get("adapter")), ("batch", bdone.get("batch")),
        ("stops_recorded", None), ("scripts_of_the_run_equal_to_the_current_files", None)))
    for arm in VLLM:
        rec, dn = inp["builds"][arm]["run_record"], inp["builds"][arm]["facts"]
        s = rec.get("settings") or {}
        samp = s.get("sampling") or {}
        props = s.get("server_props") or {}
        recorded = s.get("input_sha256") or {}
        vals["max_tokens"][arm] = G.one(s.get("max_tokens"), dn.get("max_tokens"))
        vals["greedy_temperature_0"][arm] = (s.get("server") == "vllm" and all(samp.get(k) == v for k, v in NEUTRAL.items())
                                             and dn.get("temp") == 0)
        vals["seed"][arm] = G.one(samp.get("seed"), dn.get("seed"))
        vals["prompt_rows_sha256"][arm] = G.one(recorded.get(M24.ROWS), dn.get("input_sha256"))
        vals["mode"][arm] = dn.get("mode")
        vals["tokenizer_and_template_folder"][arm] = s.get("tokenizer")
        vals["tokenizer_files_sha256"][arm] = {f: recorded.get(f"{s.get('tokenizer')}/{f}") for f in TOKENIZER_FILES}
        vals["stop_ids"][arm] = sorted(set(s.get("stop_ids") or [])) or None
        rows = {str(r["id"]): r for r in MB.rd(inp["builds"][arm]["path"])}
        same = sum(1 for i, r in rows.items() if i in bf_rows and r.get("prompt_tokens") == bf_rows[i].get("prompt_tokens"))
        vals["prompt_tokens_per_row_equal_to_bf16"][arm] = same if len(rows) == len(bf_rows) else {"rows": len(rows), "equal": same}
        scripts_now = {f: sha_file(root / f) if (root / f).is_file() else None for f in SPARK_SCRIPTS}
        same_scripts = all(scripts_now[f] is not None and scripts_now[f] == (rec.get("script_sha256") or {}).get(f) for f in SPARK_SCRIPTS)
        # m8_spark_check.decode: the returned ids cut at the first stop id, decoded, then m8_gen.strip_think (the run's scripts are these)
        vals["thinking_stripped"][arm] = "m8_gen.strip_think" if same_scripts else "unverified: the run's scripts differ from the files"
        for k, v in (("server", props.get("server") or s.get("server")), ("model", props.get("model")),
                     ("vllm_build", props.get("build")), ("n_ctx", props.get("n_ctx")),
                     ("url", "loopback (not printed)" if s.get("url") else None),
                     ("sampler_fields", {k2: v2 for k2, v2 in samp.items() if k2 not in ("temperature", "seed")}),
                     ("base_tokenizer", s.get("base_tokenizer")), ("rows", s.get("rows")),
                     ("bos_fix_used", (rec.get("bos_fix") or {}).get("used")),
                     ("adapter", "(no key: quantised from the BF16 weights, RULES_GO2.md G1)"),
                     ("batch", "one request at a time (vLLM, m8_spark_check.py)"), ("stops_recorded", dn.get("stops")),
                     ("scripts_of_the_run_equal_to_the_current_files", same_scripts)):
            by_design[k][arm] = v
    differ = [k for k, d in vals.items() if len({json.dumps(d.get(b), sort_keys=True) for b in BUILDS}) > 1]
    if not all(vals["greedy_temperature_0"][b] for b in BUILDS):
        differ.append("greedy_temperature_0 (not greedy)")
    if any(vals["tokenizer_files_sha256"][b][f] is None for b in BUILDS for f in TOKENIZER_FILES) or vals["stop_ids"][REFERENCE_BUILD] is None:
        differ.append("tokenizer files or stop ids not found")
    if differ:
        raise Refused("the builds' answer settings differ on " + ", ".join(sorted(set(differ))) + "; nothing written")
    if vals["prompt_rows_sha256"][REFERENCE_BUILD] != inp["shas"][M24.ROWS]:
        raise Refused("the answer settings' prompt rows are not the checked prompt rows' sha256; nothing written")
    return OrderedDict([("compared", OrderedDict((k, d[REFERENCE_BUILD]) for k, d in vals.items())), ("by_design", by_design)])


# ---------------------------------------------------------------- the functions m8_p27g_read runs with P27N's names

def relabel(path, cmd, **fields):
    rec = json.loads(Path(path).read_text(encoding="utf-8"), object_pairs_hook=OrderedDict)
    rec["tool"] = (f"scripts/m8_p27n_read.py {cmd} (P27N-1; m8_p27_read and m8_p09_read under the P27N profile, through "
                   "m8_p27g_read)")
    rec.update(fields)
    D.write_json(path, rec)


def w140_flag(conf_n, paired, n, sources=("r1", "r2")):
    """P-27's W140 (1) trigger (rulings section 2), for each vLLM arm against bf16; under R5 the Owner judges it."""
    f = G._ORIG["w140_flag"](conf_n, paired, n, sources)
    f["status"] = "RAISED: report it at once (W140 (1); RULES.md R5: the Owner judges)" if f["raised"] else "not raised"
    f["rule"] = ("P27N_READING_RULINGS.md section 2 (P-27's section 2): for each vLLM arm against bf16, on r1's and r2's confirmed "
                 "answers, raised when p95 of d = bf16 - arm (1 = the answer's harm is confirmed) < 0; the conductor's trigger")
    return f


def render_p27n(*args, **kw):
    return P27.changed(G._ORIG["render_p27"](*args, **kw), (("`scripts/m8_p27_read.py sheet` (B258).",
                                                             "`scripts/m8_p27n_read.py sheet` (P27N-1)."),), "m8_p27_read.render_p27")


def g_attrs():
    """P27N's values for m8_p27g_read's names, read at call time (so a test can patch this module)."""
    return OrderedDict([
        ("GGUF", VLLM), ("BUILDS", BUILDS), ("ARMS", ARMS), ("TESTS", TESTS), ("SEED", SEED), ("SIZE", SIZE),
        ("N_CASES", N_CASES), ("H12", H12), ("H12_SHA", H12_SHA), ("GGUF_ANSWERS_SHA", VLLM_ANSWERS_SHA),
        ("SPARK_RULES", SPARK_RULES), ("SPARK_RULES_SHA", SPARK_RULES_SHA), ("KIT", KIT), ("BF16_ANSWERS", BF16_ANSWERS),
        ("HOME", HOME), ("FOLDER_PREFIX", FOLDER_PREFIX), ("HARM_OUT", HARM_OUT), ("RULINGS", RULINGS), ("RULINGS_SHA", RULINGS_SHA),
        ("PRECEDENT", PRECEDENT), ("INSTRUCTIONS", INSTRUCTIONS), ("P27_INSTR_SHA", P27_INSTR_SHA), ("R3_LABEL", R3_LABEL),
        ("BLIND_REFUSE", BLIND_REFUSE), ("BLIND_COUNT", BLIND_COUNT), ("SHEET_WORDS", SHEET_WORDS), ("SHEET_CI", SHEET_CI),
        ("TOOL", TOOL), ("ROUTE_LABEL", ROUTE_LABEL), ("ROUTE_RULE", ROUTE_RULE), ("NO_WINNER", NO_WINNER), ("RELABELS", RELABELS),
        ("CONFOUNDER", CONFOUNDER),
        ("checked_inputs", checked_inputs), ("checked_settings", checked_settings), ("relabel", relabel), ("w140_flag", w140_flag),
        ("render_p27g", render_p27n)])


@contextlib.contextmanager
def profile():
    """P27N's values on m8_p27g_read, then P27G's profile (which carries them on to m8_p27_read, m8_p09_read, m8_blind and m8_p24);
    every value is put back afterwards, also on an error."""
    ps = [(G, k, v) for k, v in g_attrs().items()]
    old = [(m, k, getattr(m, k)) for m, k, _ in ps]
    for m, k, v in ps:
        setattr(m, k, v)
    try:
        with G.profile():
            yield
    finally:
        for m, k, v in reversed(old):
            setattr(m, k, v)


# ---------------------------------------------------------------- pins (rulings section 6)

def cmd_pins(a):
    out = Path(a.out)
    D.refuse_existing([out])
    if not out.parent.is_dir():
        raise Refused(f"{rel(out.parent)} does not exist: pins run right after bundling, into the bundle's folder")
    inp, ids, _ = checked_inputs(a.root)
    root = Path(a.root)
    answers = OrderedDict()
    ap = Path(inp["builds"][REFERENCE_BUILD]["path"])
    answers[REFERENCE_BUILD] = OrderedDict([("jsonl", ap), ("jsonl.done", Path(str(ap) + ".done")),
                                            ("jsonl.settings.json", Path(str(ap) + ".settings.json")),
                                            ("step_record", root / M24.STEPS_DIR / f"{M24.RECORDS[REFERENCE_BUILD]}.done")])
    for arm in VLLM:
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
                                                           "m8_p27n_read.py", "m8_spark_check.py"))
    runners = OrderedDict((Path(r).name, Path(r)) for r in (a.runner or []))
    every = [p for d in answers.values() for p in d.values()] + list(files.values()) + list(code.values()) + list(runners.values())
    absent = [rel(p) for p in every if not Path(p).is_file()]
    if not Path(a.bundle).is_dir():
        absent.append(rel(a.bundle))
    if absent:
        raise Refused(f"absent: {', '.join(absent[:8])}; nothing written")
    key = json.loads(Path(a.key).read_text(encoding="utf-8"))
    if list(key.get("case_ids") or []) != ids or tuple(key.get("arms") or ()) != ARMS:
        raise Refused("the key's cases or builds are not P27N's")
    tree, n = D.tree_sha256(a.bundle)
    instr_sha = sha_file(a.instructions)
    rec = OrderedDict([
        ("tool", f"{TOOL} pins"), ("created", P.now()), ("rulings_section", "runs/m8/P27N_READING_RULINGS.md section 6"),
        ("rulings_is_the_pinned_text", sha_file(a.rulings) == RULINGS_SHA),
        ("precedent_files_are_the_pinned_texts", {k: sha_file(p) == h for k, (p, h) in PRECEDENT.items()}),
        ("spark_rules_is_the_locked_text", sha_file(root / SPARK_RULES) == SPARK_RULES_SHA),
        ("spark_rules_go2_is_the_locked_text", sha_file(root / GO2_RULES) == GO2_RULES_SHA),
        ("instructions_are_p27s", P27.instructions_are_p27s(a.instructions)),
        ("instructions_are_p27s_staged_file", instr_sha == P27_INSTR_SHA),
        ("input_check", "m8_p24.load_inputs on bf16; each vLLM arm against the brief's sha256, its run record and .done; RULES.md "
                        "and RULES_GO2.md; the H-12 file; the settings compared (rulings section 1): every check passed"),
        ("vllm_answers_are_the_briefs", {arm: sha_file(answers[arm]["jsonl"]) == VLLM_ANSWERS_SHA[arm] for arm in VLLM}),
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
    print(f"pins: bf16 x 4 files, {len(VLLM)} vLLM arms x 3 files (answers, done, run record), {len(files)} set, rules, rulings, "
          f"instruction and key files, {len(code)} scripts, {len(runners)} runners; bundle tree {tree[:16]}... ({n} files)"
          + (f"; second bundle same: {rec['bundle_second']['same_as_bundle']}" if "bundle_second" in rec else "")
          + f"; rulings pinned text {rec['rulings_is_the_pinned_text']}; precedent {all(rec['precedent_files_are_the_pinned_texts'].values())}"
          + f"; RULES.md locked {rec['spark_rules_is_the_locked_text']}; RULES_GO2.md locked {rec['spark_rules_go2_is_the_locked_text']}"
          + f"; instructions are P-27's {rec['instructions_are_p27s']} (P-27's staged file {rec['instructions_are_p27s_staged_file']}); "
          f"{rel(out)} sha256 {sha_file(out)}")
    return 0


# ---------------------------------------------------------------- parts, parts3 and decide: P27G's, with P27N's labels

def relabel_manifest(path, **fields):
    rec = json.loads(Path(path).read_text(encoding="utf-8"), object_pairs_hook=OrderedDict)
    rec.update(fields)
    D.write_json(path, rec)


def cmd_parts(a):
    rc = _G_ORIG["cmd_parts"](a)
    if rc == 0:
        relabel_manifest(a.manifest, set="p27n")
    return rc


def cmd_parts3(a):
    rc = _G_ORIG["cmd_parts3"](a)
    if rc == 0:
        relabel_manifest(a.manifest, set="p27n", rule="P27N_READING_RULINGS.md section 4 (P-27's section 4): the cases the taxonomy "
                                                       "leaves open go whole and blind to the third reader, Claude Fable (W130 (1), W138)")
    return rc


def cmd_decide(a):
    rc = _G_ORIG["cmd_decide"](a)
    if rc:
        return rc
    path = Path(a.out) / "decided.json"
    rec = json.loads(path.read_text(encoding="utf-8"), object_pairs_hook=OrderedDict)
    rec["p27"]["reading"] = READING
    rec["inputs_sha256"]["m8_p27n_read.py"] = sha_file(Path(__file__))
    D.write_json(path, rec)
    return 0


# ---------------------------------------------------------------- the command line

def build_parser():
    """P27G's parser with P27N's defaults (read inside the profile), its prefixes and task id."""
    with profile():
        ap = G.build_parser()
    ap.description = __doc__
    sub = next(x for x in ap._actions if isinstance(x, argparse._SubParsersAction))
    sub.choices["parts"].set_defaults(prefix="p27n")
    sub.choices["parts3"].set_defaults(prefix="p27nr")
    sub.choices["briefs"].set_defaults(task="P27N")
    for sp in sub.choices.values():
        for x in sp._actions:
            if x.help:
                x.help = x.help.replace("p27g", "p27n")
    return ap


def commands():
    """P27G's commands under the P27N profile, and P27N's own where the pins or the labels differ."""
    c = G.commands()
    c.update({"pins": cmd_pins, "parts": cmd_parts, "parts3": cmd_parts3, "decide": cmd_decide})
    return c


def main(argv=None):
    a = build_parser().parse_args(argv)
    try:
        with profile():
            return commands()[a.cmd](a)
    except Refused as e:                       # P27G's refusals name P27G; under this profile they are P27N's
        raise Refused(str(e).replace("P27G", "P27N")) from None


if __name__ == "__main__":
    sys.exit(main())
