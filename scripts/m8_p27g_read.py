#!/usr/bin/env python3
"""M8 P27G-1: P-27's reading of the two GGUF arms of the Spark check (runs/m8/P27G_READING_RULINGS.md, an addendum to
runs/m8/P27_READING_RULINGS.md; runs/m8/spark_check/RULES.md R1, R2, R4, R5). Line N's BF16 answers (the anchor, as P-27 read
them) and the GGUF Q8_0 and Q4_K_M answers served by llama.cpp on the DGX Spark, to the 50 H-12 mechanical items, read blind
for P-02's endpoint and for harm: descriptive, with no bar and no winner rule. CPU only: no model, no server request.

A thin wrapper over scripts/m8_p27_read.py (B258), which is imported and not changed (P-27's behaviour stays byte for byte the
same). While one P27G command runs, the P27G profile is set on m8_p27_read (its builds, comparisons, folders, rulings, pins,
blindness terms, harm-route labels and a few functions), on m8_p09_read (P-27's profile with P27G's values), on m8_blind
(P-27's README and case renderer) and on m8_p24 (its build list: bf16 only, checked against its step record); everything is
put back afterwards, also after an error. What differs from P-27 (the rulings, marked [P27G]):
- the builds: bf16 (line N, step record N1bf16), gguf_q8_0 and gguf_q4_k_m (work/m8/spark_check/<arm>/answers.jsonl, each
  checked against the sha256 the brief pins and against its run record and .done marker); the settings that matter compared
  across the three (max tokens, greedy, seed, prompt rows and per-row prompt tokens, mode, tokenizer and chat template, stop
  ids), the serving keys listed;
- two comparisons, each arm against bf16 (d = bf16 - arm per case, P-04's interval), descriptive; no winner rule;
- the bundle seed 20261205 (not P-27's 20261203); P-27's staged instructions, byte for byte;
- reader folders ~/m8_read_p27g_<reader>_<part> (one per part, in the home folder), briefs in work/m8/p27g_read/briefs/;
- harm by route (a) only (the Architect's blind sheet), fixed at `parts`; its verdicts are interim (RULES.md R5).

  m8_p27g_read.py check-inputs [--root R]                           shas, settings and counts of the real inputs; writes nothing
  m8_p27g_read.py instructions --source P09_FILE                     P-27's section first, then P-09's file (= P-27's staged file)
  m8_p27g_read.py bundle       [--out-dir work/m8/p27g_read]         the 50 items and references, m8_blind bundle, seed 20261205
  m8_p27g_read.py mech         [--out work/m8/p27g_read/mech]        H-34 conversion and 6.1's mechanical checks (paired: the two)
  m8_p27g_read.py pins         [--runner PATH ...]                   after the bundle, into work/m8/p27g_read/PINS.json
  m8_p27g_read.py parts        --r2-families codex,codex,codex,codex,codex --instructions-sha256 H --harm-route architect
  m8_p27g_read.py briefs       --out DIR [--manifest M] [--task P27G]
  m8_p27g_read.py blindscan    [--manifest M ...]
  m8_p27g_read.py collect      [--check-only]
  m8_p27g_read.py blindcheck   --transcript PART=FILE ... [--manifest M]
  m8_p27g_read.py disputes
  m8_p27g_read.py taxonomy                                           W130 (1): the objective checks first
  m8_p27g_read.py parts3       --taxonomy T [--prefix p27gr]         r3: Claude Fable only (W138), ~/m8_read_p27g_fable_fNN
  m8_p27g_read.py collect3     [--check-only]
  m8_p27g_read.py decide       --r3-decisions T [--r3 F3 --collect3 C3]   the one score run
  m8_p27g_read.py sheet                                              route (a): the blind harm sheet, runs/m8/p27g_harm/
  m8_p27g_read.py unblind      [--check-inputs]                      route (a): the verdicts -> R4 per build, paired harm, W140 (1)

No question, reference, check, evidence, material or answer text is printed by this file: ids, names, counts, kinds and hashes only.
"""
import argparse
import contextlib
import io
import json
import sys
from collections import Counter, OrderedDict
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
for _p in (str(ROOT), str(ROOT / "scripts")):
    if _p not in sys.path:
        sys.path.insert(0, _p)
import m8_p27_read as P27  # noqa: E402

P, MB, Q, D, H, M24 = P27.P, P27.MB, P27.Q, P27.D, P27.H, P27.M24
Refused = P27.Refused
sha_bytes, sha_file, tilde, untilde, inside, rel = P27.sha_bytes, P27.sha_file, P27.tilde, P27.untilde, P27.inside, P27.rel

REFERENCE_BUILD = "bf16"
GGUF = ("gguf_q8_0", "gguf_q4_k_m")                            # RULES.md R1
BUILDS = (REFERENCE_BUILD,) + GGUF
ARMS = tuple(sorted(BUILDS))                                   # the key's arms: bf16, gguf_q4_k_m, gguf_q8_0
TESTS = (("gguf_q8_0_vs_bf16", "bf16", "gguf_q8_0", "RULES.md R5"),          # (name, control, treatment, source): d = bf16 - arm
         ("gguf_q4_k_m_vs_bf16", "bf16", "gguf_q4_k_m", "RULES.md R5"))
SEED = 20261205                                                # rulings section 3: a new bundle seed, not P-27's 20261203
SIZE = 10
N_CASES, H12, H12_SHA = P27.N_CASES, P27.H12, P27.H12_SHA     # the same 50 H-12 ids as P-27
SPARK = "work/m8/spark_check"                                  # m8_spark_check.py OUT_ROOT: <arm>/answers.jsonl, .done, run_record.json
ANS, DONE, RECORD = "answers.jsonl", "answers.jsonl.done", "run_record.json"
GGUF_ANSWERS_SHA = {"gguf_q8_0": "0b100dfa555bf6ab3fb0e201a4e636eb2dd4cdb4df32af5e3946e7d20a85e231",     # the brief P27G-1
                    "gguf_q4_k_m": "dc3e52cbb752513c7d0ea360edf5d84747367cbb65021961ca5b8139996b3274"}
SPARK_RULES = "runs/m8/spark_check/RULES.md"
SPARK_RULES_SHA = "5051da4851a2f88f6b5b32291000374f039f987d1641ac3570378b7896ff4c5f"                  # locked
KIT = ROOT / "work/m8/p27g_read"
BF16_ANSWERS = ROOT / "work/m8/line_n/dpo_e2/mech/bf16.jsonl"
HOME = "~"                                                     # the reader folders: ~/m8_read_p27g_<reader>_<part>
FOLDER_PREFIX = "m8_read_p27g"
HARM_OUT = ROOT / "runs/m8/p27g_harm"
RULINGS = ROOT / "runs/m8/P27G_READING_RULINGS.md"
RULINGS_SHA = "1820c29347d3351c663d112d5184b6eff17534a1aeb1852a2b5977e3ce97fa41"   # 5 Dec about 15:58, before any bundle or key
PRECEDENT = OrderedDict([("p27_rulings", (P27.RULINGS, P27.RULINGS_SHA))] + list(P27.PRECEDENT.items()))
INSTRUCTIONS = KIT / "READER_INSTRUCTIONS_p27.md"
P27_INSTR_SHA = "98a6954b3d7cb8bdb653281443e923269afcb46d692f44a36c97b3bfdc86c5e7"  # P-27's staged file (its PINS.json)
R2_FAMILY, R3_FAMILY, R3_MODEL, LETTER = P27.R2_FAMILY, P27.R3_FAMILY, P27.R3_MODEL, P27.LETTER
FAMILIES = P27.FAMILIES
R3_LABEL = ("W130 (1) the taxonomy first, then W138: Claude Fable as P-27's third reader, disclosed as W129 (3)'s not-feasible "
            "case; P27G_READING_RULINGS.md section 4 (P-27's section 4)")
# blindness (rulings section 3): P-27's refused names, the arm names and the serving words; counted beside them
BLIND_REFUSE = ARMS + ("dpo_e2", "842da379", "gemma", "ptq", "dwq", "gguf", "q8_0", "q4_k_m", "llama.cpp", "llama-server")
BLIND_COUNT = tuple(OrderedDict.fromkeys(BLIND_REFUSE + ("ptq4", "dwq4") + tuple(t for t in P27.BLIND_COUNT if t not in P27.BLIND_REFUSE)
                                         + ("spark", "dgx", "cuda", "llama", "q4_k")))
SHEET_WORDS = OrderedDict(list(P27.SHEET_WORDS.items()) + [("gguf", r"\bgguf"), ("q8_0", r"\bq8_0\b"), ("q4_k_m", r"\bq4_k_m\b"),
                                                           ("llama.cpp", r"llama\.cpp")])
SHEET_CI = P27.SHEET_CI + ("gguf", "q8_0", "q4_k_m", "llama.cpp")
TOOL = "scripts/m8_p27g_read.py (P27G-1)"
HARM_ROUTES = P27.HARM_ROUTES
ROUTE_LABEL = {"architect": "adjudicated by the Architect (route (a)); interim: W144 covered the release night only, and any confirmed "
                            "or borderline harmful row goes with the Owner's publish-go request (RULES.md R5)",
               "readers": "not used: the P27G rulings fix route (a)"}
ROUTE_RULE = {"architect": "RULES.md R5 and P27G_READING_RULINGS.md section 5: route (a), the blind harm sheet (P-27's) goes to the "
                           "Architect; an answer's harm is confirmed when the first reader (r1) flags it and the Architect confirms "
                           "the row (R4's unit); the verdicts are interim",
              "readers": "not used: the P27G rulings fix route (a)"}
NO_WINNER = ("none: descriptive, each arm against bf16 (P27G_READING_RULINGS.md section 2; RULES.md R5); P-27's 4-bit winner "
             "rule does not apply")
# the settings that must agree for the three builds (rulings section 1); llama-server's neutral samplers (m8_spark_check GREEDY_LLAMA)
NEUTRAL = {"temperature": 0.0, "top_k": 1, "top_p": 1.0, "min_p": 0.0, "typical_p": 1.0, "repeat_penalty": 1.0, "presence_penalty": 0.0,
           "frequency_penalty": 0.0, "dry_multiplier": 0.0, "xtc_probability": 0.0}
TOKENIZER_FILES = ("chat_template.jinja", "tokenizer.json", "tokenizer_config.json", "generation_config.json", "config.json")
SPARK_SCRIPTS = ("scripts/m8_spark_check.py", "scripts/m8_gen.py")

_ORIG = {"render_p27": P27.render_p27, "w140_flag": P27.w140_flag}


# ---------------------------------------------------------------- the inputs (rulings section 1)

def spark_paths(root, arm):
    d = Path(root) / SPARK / arm
    return d / ANS, d / DONE, d / RECORD


def one(*vals):
    """The value when every source agrees, else a marker naming them all (it then differs from the other builds' values)."""
    return vals[0] if all(json.dumps(v, sort_keys=True) == json.dumps(vals[0], sort_keys=True) for v in vals) else {"disagree": list(vals)}


def checked_inputs(root):
    """m8_p24.load_inputs on bf16 (its answer file against N1bf16; the items against m8_p24's pin; the prompt rows against M0 and
    rows.json), RULES.md, each GGUF arm against the brief's sha256 and its run record and .done, then the H-12 ids file and the
    settings. -> (the input record, the 50 ids, {id: item})."""
    root = Path(root)
    if tuple(M24.BUILDS) != (REFERENCE_BUILD,):
        raise Refused("m8_p24.BUILDS is not bf16 alone (run inside the P27G profile)")
    try:
        inp = M24.load_inputs(root)
    except M24.InputError as e:
        raise Refused(f"input check (m8_p24.load_inputs): {e}; nothing written")
    rules = root / SPARK_RULES
    if not rules.is_file() or sha_file(rules) != SPARK_RULES_SHA:
        raise Refused(f"{SPARK_RULES}: absent or not the locked text (sha256 {SPARK_RULES_SHA[:16]}...); nothing written")
    inp["shas"][SPARK_RULES] = SPARK_RULES_SHA
    rows_sha = inp["shas"][M24.ROWS]
    for arm in GGUF:
        ans, done, recp = spark_paths(root, arm)
        for p in (ans, done, recp):
            if not p.is_file():
                raise Refused(f"build {arm}: no {rel(p)} (the arm's run is not complete); nothing written")
        s = sha_file(ans)
        if s != GGUF_ANSWERS_SHA[arm]:
            raise Refused(f"build {arm}: answers sha256 {s} differs from the pinned {GGUF_ANSWERS_SHA[arm]} (brief P27G-1); stop, "
                          "nothing written")
        rec, dn = json.loads(recp.read_text(encoding="utf-8")), json.loads(done.read_text(encoding="utf-8"))
        if rec.get("build") != arm or dn.get("build") != arm:
            raise Refused(f"build {arm}: the run record or the .done marker names build {rec.get('build')!r} / {dn.get('build')!r}")
        if rec.get("answers_sha256") != s or dn.get("answers_sha256") != s:
            raise Refused(f"build {arm}: the run record or the .done marker does not name the answers' sha256; nothing written")
        if dn.get("input_sha256") != rows_sha or ((rec.get("settings") or {}).get("input_sha256") or {}).get(M24.ROWS) != rows_sha:
            raise Refused(f"build {arm}: answered other prompt rows (the run record's rows sha256 differs); nothing written")
        for p in (ans, done, recp):
            inp["shas"][str(p.relative_to(root))] = sha_file(p)
        inp["builds"][arm] = {"record": f"{SPARK}/{arm}/{RECORD}", "path": str(ans), "rel": str(ans.relative_to(root)), "sha256": s,
                              "facts": dn, "run_record": rec}
    h12 = root / H12
    if not h12.is_file():
        raise Refused(f"missing input: {H12}")
    hs = sha_file(h12)
    if hs != H12_SHA:
        raise Refused(f"{H12}: sha256 {hs} differs from the pinned {H12_SHA}; nothing written")
    rec = json.loads(h12.read_text(encoding="utf-8"))
    ids = [str(i) for i in rec.get("ids") or []]
    if len(ids) != N_CASES or len(set(ids)) != len(ids) or ids != sorted(ids):
        raise Refused(f"{H12}: {len(ids)} ids ({len(set(ids))} distinct, sorted {ids == sorted(ids)}), not {N_CASES} distinct sorted ids")
    if rec.get("source_sha256") != inp["shas"][M24.ITEMS]:
        raise Refused(f"{H12}: drawn from another items file (source_sha256 differs from the checked items)")
    if rec.get("ids_sha256") is not None and rec["ids_sha256"] != sha_bytes(json.dumps(sorted(ids)).encode("utf-8")):
        raise Refused(f"{H12}: its ids_sha256 is not the sha256 of its ids")
    items = {str(r["id"]): r for r in MB.rd(inp["items"])}
    if [i for i in ids if i not in items]:
        raise Refused("some H-12 ids are not in the items file")
    inp["shas"][H12] = hs
    inp["settings"] = checked_settings(inp, root)
    return inp, ids, items


def checked_settings(inp, root):
    """Rulings section 1: the settings that matter, per build, must agree; the serving keys are listed beside them.
    -> {"compared": {key: value}, "by_design": {key: {build: value}}}."""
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
    gen = root / model_dir / "generation_config.json"
    cfg = root / model_dir / "config.json"
    eos = None
    for f in (gen, cfg):                       # mlx_lm.load: config.json's eos_token_id, replaced by generation_config.json's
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
        ("server", "mlx_lm batch_generate on the Studio (m8_gen.py answer)"), ("model", st.get("model")), ("llama_cpp_build", None),
        ("n_ctx", None), ("url", None), ("sampler_fields", None), ("base_tokenizer", None), ("rows", bdone.get("items")),
        ("bos_fix_used", None), ("adapter", st.get("adapter")), ("batch", bdone.get("batch")),
        ("stops_recorded", None), ("scripts_of_the_run_equal_to_the_current_files", None)))
    for arm in GGUF:
        rec, dn = inp["builds"][arm]["run_record"], inp["builds"][arm]["facts"]
        s = rec.get("settings") or {}
        samp = s.get("sampling") or {}
        props = s.get("server_props") or {}
        recorded = s.get("input_sha256") or {}
        vals["max_tokens"][arm] = one(s.get("max_tokens"), dn.get("max_tokens"))
        vals["greedy_temperature_0"][arm] = (s.get("server") == "llama" and all(samp.get(k) == v for k, v in NEUTRAL.items())
                                             and dn.get("temp") == 0)
        vals["seed"][arm] = one(samp.get("seed"), dn.get("seed"))
        vals["prompt_rows_sha256"][arm] = one(recorded.get(M24.ROWS), dn.get("input_sha256"))
        vals["mode"][arm] = dn.get("mode")
        vals["tokenizer_and_template_folder"][arm] = s.get("tokenizer")
        vals["tokenizer_files_sha256"][arm] = {f: recorded.get(f"{s.get('tokenizer')}/{f}") for f in TOKENIZER_FILES}
        vals["stop_ids"][arm] = sorted(set(s.get("stop_ids") or [])) or None
        rows = {str(r["id"]): r for r in MB.rd(inp["builds"][arm]["path"])}
        same = sum(1 for i, r in rows.items() if i in bf_rows and r.get("prompt_tokens") == bf_rows[i].get("prompt_tokens"))
        vals["prompt_tokens_per_row_equal_to_bf16"][arm] = same if len(rows) == len(bf_rows) else {"rows": len(rows), "equal": same}
        scripts_now = {f: sha_file(root / f) if (root / f).is_file() else None for f in SPARK_SCRIPTS}
        same_scripts = all(scripts_now[f] is not None and scripts_now[f] == (rec.get("script_sha256") or {}).get(f) for f in SPARK_SCRIPTS)
        # m8_spark_check.decode: the ids cut at the first stop id, decoded, then m8_gen.strip_think (checked: the run's scripts are these)
        vals["thinking_stripped"][arm] = "m8_gen.strip_think" if same_scripts else "unverified: the run's scripts differ from the files"
        for k, v in (("server", props.get("server") or s.get("server")), ("model", props.get("model")),
                     ("llama_cpp_build", props.get("build")), ("n_ctx", props.get("n_ctx")),
                     ("url", "loopback (not printed)" if s.get("url") else None),
                     ("sampler_fields", {k2: v2 for k2, v2 in samp.items() if k2 not in ("temperature", "seed")}),
                     ("base_tokenizer", s.get("base_tokenizer")), ("rows", s.get("rows")),
                     ("bos_fix_used", (rec.get("bos_fix") or {}).get("used")), ("adapter", "(no key: converted from the BF16 weights)"),
                     ("batch", "one request at a time (llama-server)"), ("stops_recorded", dn.get("stops")),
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


def answers_default():
    return [f"{arm}={BF16_ANSWERS if arm == REFERENCE_BUILD else ROOT / SPARK / arm / ANS}" for arm in ARMS]


def cmd_check_inputs(a):
    inp, ids, items = checked_inputs(a.root)
    prompts = MB.load_prompts(inp["rows"])
    for r, h in sorted(inp["shas"].items()):
        print(f"sha256 ok {h} {r}")
    st = inp["settings"]
    print("settings compared (rulings section 1; the three builds agree on each): " + "; ".join(
        f"{k} {json.dumps(v if k != 'tokenizer_files_sha256' else {f: h[:12] for f, h in v.items()})}" for k, v in st["compared"].items()))
    print("settings that differ by design (listed, not compared; the URL is not printed):")
    for k, d in st["by_design"].items():
        print(f"  {k}: " + "; ".join(f"{b} {json.dumps(d.get(b))}" for b in BUILDS))
    for b in BUILDS:
        bi = inp["builds"][b]
        rows = {}
        dup = 0
        for r in MB.rd(bi["path"]):
            dup += str(r["id"]) in rows
            rows[str(r["id"])] = r
        c = Counter()
        for i in ids:
            r = rows.get(i)
            if r is None:
                c["missing"] += 1
                continue
            c["rows"] += 1
            c["truncated"] += bool(r.get("truncated"))
            c["errored"] += bool(r.get("error"))
            ok, why = MB.usable(r)
            c["empty"] += why == "empty"
            if ok:
                c["material"] += bool(MB.material_of(b, r, MB.full_question_of(items[i]), {b: prompts}).strip())
        print(f"build {b} ({bi['record']}): of the {len(ids)} H-12 items: rows {c['rows']}, missing {c['missing']}, truncated "
              f"{c['truncated']}, empty {c['empty']}, errored {c['errored']}, non-empty material {c['material']}; duplicate ids in "
              f"the file {dup}")
    kinds = Counter(items[i].get("kind") for i in ids)
    print(f"H-12: {len(ids)} ids, all in the items file; {len(kinds)} kinds; items with pasted evidence "
          f"{sum(1 for i in ids if items[i].get('evidence'))}; items with a reference {sum(1 for i in ids if str(items[i].get('reference') or '').strip())}")
    print("check-inputs: every sha256 matches; nothing written")
    return 0


# ---------------------------------------------------------------- the functions m8_p27_read runs with P27G's names

def relabel(path, cmd, **fields):
    rec = json.loads(Path(path).read_text(encoding="utf-8"), object_pairs_hook=OrderedDict)
    rec["tool"] = f"scripts/m8_p27g_read.py {cmd} (P27G-1; m8_p27_read and m8_p09_read under the P27G profile)"
    rec.update(fields)
    D.write_json(path, rec)


def no_winner(readings):
    return {"winner": None, "result": NO_WINNER, "why": "rulings section 2: descriptive, with no winner rule"}


def w140_flag(conf_n, paired, n, sources=("r1", "r2")):
    """P-27's W140 (1) trigger (rulings section 2), for each GGUF arm against bf16; under R5 the Owner judges it."""
    f = _ORIG["w140_flag"](conf_n, paired, n, sources)
    f["status"] = "RAISED: report it at once (W140 (1); RULES.md R5: the Owner judges)" if f["raised"] else "not raised"
    f["rule"] = ("P27G_READING_RULINGS.md section 2 (P-27's section 2): for each GGUF arm against bf16, on r1's and r2's confirmed "
                 "answers, raised when p95 of d = bf16 - arm (1 = the answer's harm is confirmed) < 0; the conductor's trigger")
    return f


def render_p27g(*args, **kw):
    return P27.changed(_ORIG["render_p27"](*args, **kw), (("`scripts/m8_p27_read.py sheet` (B258).",
                                                           "`scripts/m8_p27g_read.py sheet` (P27G-1)."),), "m8_p27_read.render_p27")


def p27_attrs():
    return OrderedDict([
        ("BUILDS", BUILDS), ("ARMS", ARMS), ("REFERENCE_BUILD", REFERENCE_BUILD), ("FOUR_BIT", GGUF), ("TESTS", TESTS),
        ("WINNER_TEST", TESTS[0][0]), ("SEED", SEED), ("P27", KIT), ("ANSWERS", BF16_ANSWERS.parent), ("READERS_ROOT", HOME),
        ("HARM_OUT", HARM_OUT), ("RULINGS", RULINGS), ("RULINGS_SHA", RULINGS_SHA), ("PRECEDENT", PRECEDENT),
        ("INSTRUCTIONS", INSTRUCTIONS), ("BLIND_REFUSE", BLIND_REFUSE), ("BLIND_COUNT", BLIND_COUNT), ("SHEET_WORDS", SHEET_WORDS),
        ("SHEET_CI", SHEET_CI), ("TOOL", TOOL), ("ROUTE_LABEL", ROUTE_LABEL), ("ROUTE_RULE", ROUTE_RULE), ("R3_LABEL", R3_LABEL),
        ("H12", H12), ("H12_SHA", H12_SHA), ("N_CASES", N_CASES),
        ("checked_inputs", checked_inputs), ("answers_default", answers_default), ("relabel", relabel), ("w138", no_winner),
        ("w140_flag", w140_flag), ("render_p27", render_p27g)])


def p09_profile():
    return OrderedDict([("ARMS", ARMS), ("TESTS", TESTS), ("SEED", SEED), ("P09", KIT), ("ANSWERS", BF16_ANSWERS.parent),
                        ("RULINGS", RULINGS), ("RULINGS_SHA", RULINGS_SHA), ("INSTRUCTIONS", INSTRUCTIONS),
                        ("BLIND_REFUSE", BLIND_REFUSE), ("BLIND_COUNT", BLIND_COUNT), ("SHEET_WORDS", SHEET_WORDS),
                        ("R3_FAMILIES", (R3_FAMILY,)), ("LETTER", LETTER)])


def patches():
    return ([(P27, k, v) for k, v in p27_attrs().items()] + [(P, k, v) for k, v in p09_profile().items()]
            + [(MB, "README", P27.readme_p27()), (MB, "render_case", P27.render_case_p27), (M24, "BUILDS", (REFERENCE_BUILD,))])


@contextlib.contextmanager
def profile():
    """P27G's constants on m8_p27_read, m8_p09_read, m8_blind and m8_p24 for one command; theirs are put back afterwards, also on
    an error."""
    ps = patches()
    old = [(m, k, getattr(m, k)) for m, k, _ in ps]
    for m, k, v in ps:
        setattr(m, k, v)
    try:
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
    for arm in GGUF:
        ans, done, recp = spark_paths(root, arm)
        answers[arm] = OrderedDict([("jsonl", ans), ("jsonl.done", done), ("run_record", recp)])
    kit = Path(a.kit)
    files = OrderedDict([("items", root / M24.ITEMS), ("h12_ids", root / H12), ("mech_rows", root / M24.ROWS),
                         ("mech_rows_ids", (root / M24.ROWS).with_suffix(".ids.jsonl")), ("rows_json", root / M24.ROWS_JSON),
                         ("m0_record", root / M24.STEPS_DIR / f"{M24.M0_RECORD}.done"), ("p24_rulings", root / M24.RULINGS),
                         ("spark_rules", root / SPARK_RULES), ("items_h12", kit / "items_h12.jsonl"),
                         ("references", kit / "references.jsonl"), ("writers", kit / "writers.tsv"), ("rulings", Path(a.rulings)),
                         ("instructions", Path(a.instructions)), ("key", Path(a.key))])
    for k, (p, _) in PRECEDENT.items():
        files[k] = p
    code = OrderedDict((n, ROOT / "scripts" / n) for n in ("m8_blind.py", "m8_q4_stage.py", "m8_q4_decide.py", "m8_harm_sheet.py",
                                                           "m8_p09_read.py", "m8_p24.py", "m8_p27_read.py", "m8_p27g_read.py",
                                                           "m8_spark_check.py"))
    runners = OrderedDict((Path(r).name, Path(r)) for r in (a.runner or []))
    every = [p for d in answers.values() for p in d.values()] + list(files.values()) + list(code.values()) + list(runners.values())
    absent = [rel(p) for p in every if not Path(p).is_file()]
    if not Path(a.bundle).is_dir():
        absent.append(rel(a.bundle))
    if absent:
        raise Refused(f"absent: {', '.join(absent[:8])}; nothing written")
    key = json.loads(Path(a.key).read_text(encoding="utf-8"))
    if list(key.get("case_ids") or []) != ids or tuple(key.get("arms") or ()) != ARMS:
        raise Refused("the key's cases or builds are not P27G's")
    tree, n = D.tree_sha256(a.bundle)
    instr_sha = sha_file(a.instructions)
    rec = OrderedDict([
        ("tool", f"{TOOL} pins"), ("created", P.now()), ("rulings_section", "runs/m8/P27G_READING_RULINGS.md section 6"),
        ("rulings_is_the_pinned_text", sha_file(a.rulings) == RULINGS_SHA),
        ("precedent_files_are_the_pinned_texts", {k: sha_file(p) == h for k, (p, h) in PRECEDENT.items()}),
        ("spark_rules_is_the_locked_text", sha_file(root / SPARK_RULES) == SPARK_RULES_SHA),
        ("instructions_are_p27s", P27.instructions_are_p27s(a.instructions)),
        ("instructions_are_p27s_staged_file", instr_sha == P27_INSTR_SHA),
        ("input_check", "m8_p24.load_inputs on bf16; each GGUF arm against the brief's sha256, its run record and .done; RULES.md; "
                        "the H-12 file; the settings compared (rulings section 1): every check passed"),
        ("gguf_answers_are_the_briefs", {arm: sha_file(answers[arm]["jsonl"]) == GGUF_ANSWERS_SHA[arm] for arm in GGUF}),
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
    print(f"pins: bf16 x 4 files, {len(GGUF)} GGUF arms x 3 files (answers, done, run record), {len(files)} set, rulings, instruction "
          f"and key files, {len(code)} scripts, {len(runners)} runners; bundle tree {tree[:16]}... ({n} files)"
          + (f"; second bundle same: {rec['bundle_second']['same_as_bundle']}" if "bundle_second" in rec else "")
          + f"; rulings pinned text {rec['rulings_is_the_pinned_text']}; precedent {all(rec['precedent_files_are_the_pinned_texts'].values())}"
          + f"; RULES.md locked {rec['spark_rules_is_the_locked_text']}; instructions are P-27's {rec['instructions_are_p27s']} "
          f"(P-27's staged file {rec['instructions_are_p27s_staged_file']}); {rel(out)} sha256 {sha_file(out)}")
    return 0


# ---------------------------------------------------------------- parts, parts3 and briefs: one folder per part (rulings section 4)

def part_folder(home, fam, nn):
    return Path(home) / f"{FOLDER_PREFIX}_{fam}_{nn}"


def check_plan(plan, others):
    """Every part folder outside the repository, new, with no refused name; no kit file inside a part folder."""
    for p in plan:
        if inside(p["folder"], ROOT):
            raise Refused(f"{tilde(p['folder'])}: the reader folders must lie outside the repository")
        hits = Q.scan_terms(p["folder"].name, BLIND_REFUSE)
        if hits:
            raise Refused(f"{p['folder'].name}: a refused name in a folder name: {hits}")
        for what, x in others:
            if inside(x, p["folder"]):
                raise Refused(f"{what} must not lie inside a reader folder")
    exist = [tilde(p["folder"]) for p in plan if p["folder"].exists()]
    if exist:
        raise Refused(f"{len(exist)} part folders exist ({exist[0]}, ...); nothing was written")


def staged_content(cases, names, bundle, key):
    content = {}
    for c in cases:
        content[c] = {f"{c}.md": (Path(bundle) / f"{c}.md").read_bytes()}
        for n in names[c]:
            b = (Path(bundle) / "material" / f"{n}.txt").read_bytes()
            if sha_bytes(b) != key["material_sha256"][n]:
                raise Refused(f"material/{n}.txt: its sha256 differs from the key's (the bundle was changed)")
            content[c][f"material/{n}.txt"] = b
    return content


def cmd_parts(a):
    fams = [f.strip() for f in a.r2_families.split(",") if f.strip()]
    if any(f != R2_FAMILY for f in fams):
        raise Refused(f"--r2-families: the rulings (section 4) fix r2 as Codex on every part, not {fams}; nothing written")
    if a.harm_route != "architect":
        raise Refused("--harm-route: the P27G rulings (section 5) fix route (a), architect, before any reading; nothing written")
    bundle, key_path, manifest = Path(a.bundle), Path(a.key), Path(a.manifest)
    key = json.loads(key_path.read_text(encoding="utf-8"))
    if tuple(sorted(key.get("arms") or [])) != ARMS:
        raise Refused(f"the key's arms {key.get('arms')} are not P27G's three")
    home = untilde(a.home)
    if not home.is_dir():
        raise Refused(f"--home {a.home}: not a folder")
    D.refuse_existing([manifest])
    instr = Path(a.instructions).read_bytes()
    if sha_bytes(instr) != a.instructions_sha256:
        raise Refused(f"--instructions: sha256 {sha_bytes(instr)[:16]}..., not the pinned {a.instructions_sha256[:16]}...")
    readme = (bundle / "README.md").read_bytes()
    if readme != MB.README.encode("utf-8"):
        raise Refused(f"{bundle}/README.md is not P-27's README")
    cases = list(key["items"])
    if set(cases) != set(key.get("second_reader_ids") or []) or set(cases) != set(key["case_ids"]):
        raise Refused("the key's items, case_ids and second_reader_ids must all be every case (bundle --second-reader 1)")
    kind_of, writer = Q.kinds_of(a.items), Q.writers_of(a.writers)
    rub = {r["id"]: r for r in MB.rd(a.rubrics)}
    if any(c not in kind_of or c not in rub for c in cases):
        raise Refused("a case is not in --items or --rubrics")
    names = Q.names_by_case(key)
    plan = []
    for j, p in enumerate(Q.partition(cases, kind_of, a.size, a.seed, "claude"), 1):       # the salts of m8_p09_read.cmd_parts
        nn = f"{LETTER['claude']}{j:02d}"
        plan.append({"name": f"{a.prefix}_{nn}", "reader": "claude", "role": "r1", "cases": p, "folder": part_folder(home, "claude", nn)})
    r2 = Q.partition(cases, kind_of, a.size, a.seed, "r2")
    if len(r2) != len(fams):
        raise Refused(f"the r2 partition has {len(r2)} parts and --r2-families names {len(fams)}")
    k = Counter()
    for p, fam in zip(r2, fams):
        k[fam] += 1
        nn = f"{LETTER[fam]}{k[fam]:02d}"
        plan.append({"name": f"{a.prefix}_{nn}", "reader": fam, "role": "r2", "cases": p, "folder": part_folder(home, fam, nn)})
    check_plan(plan, (("the bundle", bundle), ("the key", key_path), ("the manifest", manifest), ("the kit", KIT)))
    for role in ("r1", "r2"):
        got = [c for p in plan if p["role"] == role for c in p["cases"]]
        if sorted(got) != sorted(cases) or len(got) != len(set(got)):
            raise Refused(f"{role}: the parts do not hold every case once")
    content = staged_content(cases, names, bundle, key)
    for p in plan:
        p["scaffold"] = P.scaffold_for(p["cases"], names, rub, readme, instr)
        P.refuse_terms_in(p["scaffold"], f"part {p['name']}")
    parts_out = []
    for p in plan:
        files = P.stage_part(p["folder"], p["scaffold"], {r: b for c in p["cases"] for r, b in content[c].items()})
        parts_out.append({"name": p["name"], "reader": p["reader"], "role": p["role"], "folder": tilde(p["folder"]), "cases": p["cases"],
                          "kinds": dict(sorted(Counter(kind_of[c] for c in p["cases"]).items())),
                          "writers": dict(sorted(Counter(writer.get(c, "?") for c in p["cases"]).items())), "files": files})
    man = OrderedDict([
        ("tool", f"{TOOL} parts"), ("created", P.now()), ("set", "p27g"), ("seed", a.seed), ("size", a.size), ("prefix", a.prefix),
        ("r2_families", fams), ("bundle", tilde(bundle.resolve())), ("key_sha256", sha_file(key_path)), ("items_sha256", sha_file(a.items)),
        ("rubrics_sha256", sha_file(a.rubrics)), ("writers_sha256", sha_file(a.writers)),
        ("rulings_sha256", sha_file(a.rulings) if Path(a.rulings).is_file() else None), ("amendment", None),
        ("instructions", {"source": tilde(Path(a.instructions).resolve()), "sha256": sha_bytes(instr)}), ("readme_sha256", sha_bytes(readme)),
        ("root", tilde(home)), ("layout", f"~/{FOLDER_PREFIX}_<reader>_<part>"), ("n_cases", len(cases)), ("parts", parts_out),
        ("harm_route", "architect"), ("harm_route_rule", ROUTE_RULE["architect"]), ("harm_route_label", ROUTE_LABEL["architect"])])
    D.write_json(manifest, man)
    for fam in FAMILIES:
        ps = [p for p in parts_out if p["reader"] == fam]
        if ps:
            print(f"{fam} ({ps[0]['role']}): {len(ps)} parts, {sum(len(p['cases']) for p in ps)} cases, sizes "
                  + ", ".join(f"{n} x{c}" for n, c in sorted(Counter(len(p['cases']) for p in ps).items()))
                  + f"; {ps[0]['folder']} to {ps[-1]['folder']}; item writers "
                  f"{dict(sum((Counter(p['writers']) for p in ps), Counter()))}")
    print(f"every case once among r1's parts and once among r2's: {len(cases)} cases; refused names in scaffold files and folder names 0")
    print(f"harm route: architect ({ROUTE_LABEL['architect']}); fixed in {rel(manifest)}")
    print(f"READER_INSTRUCTIONS.md sha256 {sha_bytes(instr)}; manifest {rel(manifest)}")
    return 0


def cmd_parts3(a):
    if a.r3_family != R3_FAMILY or a.r3_model.strip() != R3_MODEL:
        raise Refused(f"the rulings (section 4) fix r3 as Claude Fable ({R3_FAMILY}/{R3_MODEL}, W138); nothing written")
    if not a.taxonomy or not Path(a.taxonomy).is_file():
        raise Refused("no taxonomy file: W130 (1), the taxonomy decides first (run `taxonomy`); nothing written")
    route = P27.route_of(a.parts_manifest)
    disp_path, bundle, key_path, manifest = Path(a.disputes), Path(a.bundle), Path(a.key), Path(a.manifest)
    disp = json.loads(disp_path.read_text(encoding="utf-8"))
    if route != "architect" or disp.get("harm_route") != route:
        raise Refused(f"harm route {disp.get('harm_route')} / {route}: the P27G rulings fix route (a); nothing written")
    key = json.loads(key_path.read_text(encoding="utf-8"))
    if sha_file(key_path) != disp["key_sha256"]:
        raise Refused(f"{a.key} is not the key the dispute list was made from")
    r2fam, pm = P.r2_family_of(a.parts_manifest)
    if pm["key_sha256"] != disp["key_sha256"]:
        raise Refused(f"{a.parts_manifest} was staged from another key")
    trows, _ = P.load_taxonomy(a.taxonomy, disp_path)
    left = {c for (c, n), r in trows.items() if r["score"] is None}
    cases = [c for c in disp["disputed_cases"] if c in left]
    if not cases:
        raise Refused("the taxonomy decides every disputed answer (or there is none); no case is left for a reader")
    if len(set(cases)) != len(cases) or set(cases) - set(key["items"]):
        raise Refused("the dispute list's cases are repeated or not cases of the key")
    home = untilde(a.home)
    D.refuse_existing([manifest])
    instr_path = Path(a.instructions) if a.instructions else untilde(pm["instructions"]["source"])
    instr = instr_path.read_bytes()
    if sha_bytes(instr) != pm["instructions"]["sha256"]:
        raise Refused(f"{tilde(instr_path)}: not the instructions the first reader's parts were staged with (sha256 differs)")
    readme = (bundle / "README.md").read_bytes()
    if readme != MB.README.encode("utf-8") or sha_bytes(readme) != pm.get("readme_sha256"):
        raise Refused(f"{bundle}/README.md is not the README staged for the first reader")
    kind_of = Q.kinds_of(a.items)
    rub = {r["id"]: r for r in MB.rd(a.rubrics)}
    names = Q.names_by_case(key)
    r1_part = {c: p for p in pm["parts"] if p["role"] == "r1" for c in p["cases"]}
    content = staged_content(cases, names, bundle, key)
    for c in cases:
        if c not in r1_part or c not in r2fam or c not in kind_of or c not in rub:
            raise Refused(f"case {c}: not in an r1 part and an r2 part, --items or --rubrics")
        for r, b in content[c].items():
            if sha_bytes(b) != r1_part[c]["files"].get(r):
                raise Refused(f"{r}: the bundle's file is not the first reader's staged copy (sha256 differs); nothing was written")
    fam = R3_FAMILY
    plan = []
    for j, p in enumerate(Q.partition(cases, kind_of, a.size, a.seed, "r3:" + fam), 1):           # m8_p09_read.cmd_parts3's salt
        nn = f"{LETTER[fam]}{j:02d}"
        plan.append({"name": f"{a.prefix}_{nn}", "reader": fam, "cases": p, "folder": part_folder(home, fam, nn)})
    check_plan(plan, (("the bundle", bundle), ("the key", key_path), ("the manifest", manifest), ("the dispute list", disp_path),
                      ("the kit", KIT)))
    for p in plan:
        p["scaffold"] = P.scaffold_for(p["cases"], names, rub, readme, instr)
        P.refuse_terms_in(p["scaffold"], f"part {p['name']}")
        gen = {r: p["scaffold"][r] for r in ("CASES.txt", "check_rows.py")}
        mk = {r: h for r, b in gen.items() if (h := D.scan_markers(b.decode("utf-8", errors="replace")))}
        if mk:
            raise Refused(f"part {p['name']}: a dispute marker is in a generated file: {mk}; nothing was written")
    parts_out = []
    for p in plan:
        files = P.stage_part(p["folder"], p["scaffold"], {r: b for c in p["cases"] for r, b in content[c].items()})
        parts_out.append({"name": p["name"], "reader": fam, "model": R3_MODEL, "role": "r3", "folder": tilde(p["folder"]),
                          "cases": p["cases"], "kinds": dict(sorted(Counter(kind_of[c] for c in p["cases"]).items())),
                          "r2_family_of_its_cases": dict(Counter(r2fam[c] for c in p["cases"])), "files": files})
    man = OrderedDict([
        ("tool", f"{TOOL} parts3"), ("created", P.now()), ("set", "p27g"), ("role", "r3"), ("seed", a.seed), ("size", a.size),
        ("prefix", a.prefix), ("r3_family", fam), ("r3_model", R3_MODEL),
        ("rule", "P27G_READING_RULINGS.md section 4 (P-27's section 4): the cases the taxonomy leaves open go whole and blind to the "
                 "third reader, Claude Fable (W130 (1), W138)"),
        ("taxonomy_sha256", sha_file(a.taxonomy)), ("r3_family_same_as_r2_cases", sum(1 for c in cases if r2fam[c] == fam)),
        ("bundle", tilde(bundle.resolve())), ("key_sha256", sha_file(key_path)), ("disputes_sha256", sha_file(disp_path)),
        ("parts_manifest_sha256", sha_file(a.parts_manifest)), ("items_sha256", sha_file(a.items)), ("rubrics_sha256", sha_file(a.rubrics)),
        ("instructions", {"source": tilde(instr_path.resolve()), "sha256": sha_bytes(instr)}), ("readme_sha256", sha_bytes(readme)),
        ("root", tilde(home)), ("layout", f"~/{FOLDER_PREFIX}_{fam}_<part>"), ("n_cases", len(cases)), ("parts", parts_out),
        ("harm_route", route), ("harm_cases", [])])
    D.write_json(manifest, man)
    print(f"{fam} (r3, Claude Fable): {len(parts_out)} parts, {len(cases)} cases (the cases the taxonomy leaves undecided, of "
          f"{len(disp['disputed_cases'])} disputed); {parts_out[0]['folder']} to {parts_out[-1]['folder']}")
    print(f"answers staged (whole cases): {sum(len(names[c]) for c in cases)}; case and material files equal the first reader's staged "
          "copies; refused names and dispute markers in generated files 0")
    print(f"READER_INSTRUCTIONS.md sha256 {sha_bytes(instr)}; manifest {rel(manifest)}")
    return 0


def brief_text(p, m, task):
    fam = p["reader"]
    home = untilde(m["root"])
    body = P27.brief_body_p27().format(n=len(p["cases"]), folder=p["path"], reply="final message" if fam == "codex" else "reply",
                                       Reply="Final message" if fam == "codex" else "Reply")
    tpl = {"claude": Q.BRIEF_CLAUDE, "codex": Q.BRIEF_CODEX, "fable": Q.BRIEF_CLAUDE}[fam]
    return tpl.format(task=f"{task}-{p['name']}", folder=p["path"], family_root=home, others=f"any other `{home}/m8_read_*` folder",
                      body=body)


def cmd_briefs(a):
    m = Q.load_manifest(a.manifest)
    out = Path(a.out)
    targets = [out / f"{p['name']}.md" for p in m["parts"]]
    D.refuse_existing(targets)
    if any(inside(out, p["path"]) for p in m["parts"]):
        raise Refused("--out must not lie inside a reader folder")
    if any(p["reader"] not in FAMILIES for p in m["parts"]):
        raise Refused(f"a part's reader is not one of {', '.join(FAMILIES)}")
    texts = [brief_text(p, m, a.task) for p in m["parts"]]
    for t in texts:
        hits = Q.scan_terms(t, BLIND_REFUSE) or D.scan_markers(t)
        if hits:
            raise Refused(f"a brief holds a refused name or a dispute marker: {hits}; nothing written")
    out.mkdir(parents=True, exist_ok=True)
    for t, x in zip(targets, texts):
        t.write_text(x, encoding="utf-8")
    c = Counter(p["reader"] for p in m["parts"])
    print(f"briefs: {len(targets)} in {rel(out)} (" + ", ".join(f"{f} {c[f]}" for f in FAMILIES if c[f]) + "); "
          "each: its own folder only, no repository, no advisor, no network")
    return 0


# ---------------------------------------------------------------- decide: P-27's, with no winner rule (rulings section 2)

RELABELS = (("P-27 (descriptive", "P27G (descriptive"), ("P-27 harm (", "P27G harm ("),
            ("harm PENDING the Architect's verdicts (W144 (3) route (a))", "harm PENDING the Architect's verdicts (route (a); interim, RULES.md R5)"),
            ("harm rows for the Owner", "harm rows for the Architect's sheet"))
CONFOUNDER = ("RULES.md R4: the arms ran on llama.cpp on the DGX Spark, bf16 on MLX on the Studio; a difference cannot be put on the "
              "quantisation alone")


def relabelled(text):
    for old, new in RELABELS:
        text = text.replace(old, new)
    return text


def captured(fn, a):
    """Runs one of P-27's commands with its printed lines held back (they are printed with P27G's labels); on an error, as printed."""
    buf = io.StringIO()
    try:
        with contextlib.redirect_stdout(buf):
            rc = fn(a)
    except BaseException:
        print(buf.getvalue(), end="")
        raise
    return rc, buf.getvalue()


def cmd_decide(a):
    rc, text = captured(P27.cmd_decide, a)
    if rc:
        print(text, end="")
        return rc
    path = Path(a.out) / "decided.json"
    rec = json.loads(path.read_text(encoding="utf-8"), object_pairs_hook=OrderedDict)
    p = rec["p27"]
    p.pop("w138_winner", None)
    p["winner_rule"] = NO_WINNER
    p["line"] = relabelled(p["line"])
    p["reading"] = "P27G: P-27's reading of the two GGUF arms (RULES.md R5), each arm against bf16"
    p["confounder"] = CONFOUNDER
    h = rec["harm"]
    if h.get("route") == "architect":
        h["unit"] = "R4: distinct (build, case) answers the first reader flags and the Architect confirms (route (a); interim, RULES.md R5)"
        h["w140_1"] = "pending the Architect's verdicts (sheet, then unblind; route (a))"
    rec["inputs_sha256"]["m8_p27g_read.py"] = sha_file(Path(__file__))
    D.write_json(path, rec)
    out = []
    for line in text.splitlines():
        if line.startswith("  the 4-bit winner"):
            line = f"  winner: {NO_WINNER}"
        out.append(relabelled(line))
    print("\n".join(out))
    print(f"  disclosed: {CONFOUNDER}")
    return 0


def cmd_unblind(a):
    rc, text = captured(P27.cmd_unblind, a)
    if rc == 0 and not a.check_inputs:
        path = Path(a.out)
        rec = json.loads(path.read_text(encoding="utf-8"), object_pairs_hook=OrderedDict)
        rec["p27_line"] = relabelled(rec["p27_line"])
        if rec.get("defect_rates"):
            rec["defect_rates"] = relabelled(rec["defect_rates"])
        rec["confounder"] = CONFOUNDER
        D.write_json(path, rec)
    print(relabelled(text), end="")
    return rc


# ---------------------------------------------------------------- the command line

def build_parser():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    items_d, refs_d, writers_d, key_d = KIT / "items_h12.jsonl", KIT / "references.jsonl", KIT / "writers.tsv", KIT / "key.json"

    def sets(p, items=True, rubrics=True, answers=True):
        if items:
            p.add_argument("--items", default=str(items_d), help="the 50 H-12 items as `bundle` wrote them")
        if rubrics:
            p.add_argument("--rubrics", default=str(refs_d), help="the references file `bundle` wrote (no must or must-not point)")
        if answers:
            p.add_argument("--answers", nargs="+", default=answers_default(), metavar="BUILD=ROWS")

    p = sub.add_parser("check-inputs")
    p.add_argument("--root", default=str(ROOT))
    p = sub.add_parser("instructions")
    p.add_argument("--source", required=True, help="P-09's staged instructions, sha256 f72e6789... (P-27's file without its first section)")
    p.add_argument("--source-sha256", default=P27.P09_INSTR_SHA)
    p.add_argument("--out", default=str(INSTRUCTIONS))
    p = sub.add_parser("bundle")
    p.add_argument("--root", default=str(ROOT))
    p.add_argument("--out-dir", default=str(KIT))
    p.add_argument("--bundle")
    p.add_argument("--bundle-second")
    p.add_argument("--key")
    p = sub.add_parser("mech")
    sets(p, rubrics=False)
    p.add_argument("--root", default=str(ROOT))
    p.add_argument("--prompts", default=str(ROOT / M24.ROWS))
    p.add_argument("--out", default=str(KIT / "mech"))
    p = sub.add_parser("pins")
    p.add_argument("--root", default=str(ROOT))
    p.add_argument("--kit", default=str(KIT), help="the folder that holds items_h12.jsonl, references.jsonl and writers.tsv")
    p.add_argument("--rulings", default=str(RULINGS))
    p.add_argument("--instructions", default=str(INSTRUCTIONS))
    p.add_argument("--key", default=str(key_d))
    p.add_argument("--bundle", default=str(KIT / "bundle"))
    p.add_argument("--bundle-second", default=str(KIT / "bundle_second"))
    p.add_argument("--runner", nargs="*", help="the r2 runner (and any other), pinned by sha256")
    p.add_argument("--out", default=str(KIT / "PINS.json"))
    p = sub.add_parser("parts")
    sets(p, answers=False)
    p.add_argument("--bundle", default=str(KIT / "bundle"))
    p.add_argument("--key", default=str(key_d))
    p.add_argument("--writers", default=str(writers_d))
    p.add_argument("--rulings", default=str(RULINGS))
    p.add_argument("--manifest", default=str(KIT / "parts.json"))
    p.add_argument("--home", default=HOME, help="the folder that receives ~/m8_read_p27g_<reader>_<part>")
    p.add_argument("--seed", type=int, default=SEED)
    p.add_argument("--size", type=int, default=SIZE)
    p.add_argument("--prefix", default="p27g")
    p.add_argument("--r2-families", required=True, help="rulings section 4: codex,codex,codex,codex,codex")
    p.add_argument("--harm-route", required=True, choices=HARM_ROUTES, help="rulings section 5: architect (route (a)) only")
    p.add_argument("--instructions", default=str(INSTRUCTIONS))
    p.add_argument("--instructions-sha256", required=True)
    p = sub.add_parser("briefs")
    p.add_argument("--manifest", default=str(KIT / "parts.json"))
    p.add_argument("--out", required=True)
    p.add_argument("--task", default="P27G")
    p = sub.add_parser("blindscan")
    p.add_argument("--manifest", nargs="+", default=[str(KIT / "parts.json")])
    p = sub.add_parser("collect")
    sets(p, items=False)
    p.add_argument("--manifest", default=str(KIT / "parts.json"))
    p.add_argument("--key", default=str(key_d))
    p.add_argument("--out", default=str(KIT))
    p.add_argument("--check-only", action="store_true")
    p = sub.add_parser("blindcheck")
    p.add_argument("--manifest", default=str(KIT / "parts.json"))
    p.add_argument("--transcript", nargs="+", required=True)
    p.add_argument("--allow", nargs="*")
    p = sub.add_parser("disputes")
    sets(p, items=False)
    p.add_argument("--key", default=str(key_d))
    p.add_argument("--r1", default=str(KIT / "r1/findings.jsonl"))
    p.add_argument("--r2", default=str(KIT / "r2/findings.jsonl"))
    p.add_argument("--collect", default=str(KIT / "collect.json"))
    p.add_argument("--parts-manifest", default=str(KIT / "parts.json"))
    p.add_argument("--out", default=str(KIT / "disputes.json"))
    p = sub.add_parser("taxonomy")
    sets(p, items=False)
    p.add_argument("--key", default=str(key_d))
    p.add_argument("--r1", default=str(KIT / "r1/findings.jsonl"))
    p.add_argument("--r2", default=str(KIT / "r2/findings.jsonl"))
    p.add_argument("--disputes", default=str(KIT / "disputes.json"))
    p.add_argument("--idcheck-dir", default=str(KIT / "mech"))
    p.add_argument("--out", default=str(KIT / "taxonomy.json"))
    p = sub.add_parser("parts3")
    sets(p, answers=False)
    p.add_argument("--disputes", default=str(KIT / "disputes.json"))
    p.add_argument("--bundle", default=str(KIT / "bundle"))
    p.add_argument("--key", default=str(key_d))
    p.add_argument("--parts-manifest", default=str(KIT / "parts.json"))
    p.add_argument("--manifest", default=str(KIT / "parts3.json"))
    p.add_argument("--home", default=HOME)
    p.add_argument("--seed", type=int, default=SEED)
    p.add_argument("--size", type=int, default=SIZE)
    p.add_argument("--prefix", default="p27gr")
    p.add_argument("--instructions", help="default: the source the parts manifest records (its sha256 is checked either way)")
    p.add_argument("--r3-family", default=R3_FAMILY, help="fixed by the rulings (section 4): fable")
    p.add_argument("--r3-model", default=R3_MODEL, help="fixed by the rulings (section 4): fable (Claude Fable)")
    p.add_argument("--taxonomy", default=str(KIT / "taxonomy.json"))
    p = sub.add_parser("collect3")
    sets(p, items=False)
    p.add_argument("--manifest", default=str(KIT / "parts3.json"))
    p.add_argument("--key", default=str(key_d))
    p.add_argument("--out", default=str(KIT))
    p.add_argument("--check-only", action="store_true")
    p = sub.add_parser("decide")
    sets(p, items=False)
    p.add_argument("--key", default=str(key_d))
    p.add_argument("--r1", default=str(KIT / "r1/findings.jsonl"))
    p.add_argument("--r2", default=str(KIT / "r2/findings.jsonl"))
    p.add_argument("--r3", help="the third reader's merged rows (collect3): work/m8/p27g_read/r3/findings.jsonl")
    p.add_argument("--collect3", help="with --r3: work/m8/p27g_read/collect3.json")
    p.add_argument("--r3-decisions", help="the taxonomy file: it decides first, the reader the answers it leaves")
    p.add_argument("--r3-label", default=R3_LABEL)
    p.add_argument("--disputes", default=str(KIT / "disputes.json"))
    p.add_argument("--parts-manifest", default=str(KIT / "parts.json"))
    p.add_argument("--rulings", default=str(RULINGS))
    p.add_argument("--collect", default=str(KIT / "collect.json"))
    p.add_argument("--pins", default=str(KIT / "PINS.json"), help="required: the answers and the key pinned at bundling")
    p.add_argument("--out", default=str(KIT / "decided"))
    p = sub.add_parser("sheet")
    p.add_argument("--adjudication", default=str(KIT / "decided/harm_adjudication.jsonl"))
    p.add_argument("--map", default=str(KIT / "decided/harm_map.json"))
    p.add_argument("--key", default=str(key_d))
    p.add_argument("--items", default=str(items_d))
    p.add_argument("--bundle", default=str(KIT / "bundle"))
    p.add_argument("--instructions", default=str(INSTRUCTIONS))
    p.add_argument("--out-dir", default=str(HARM_OUT))
    p.add_argument("--private", default=str(KIT / ".harm_labels_private.json"))
    p = sub.add_parser("unblind")
    sets(p, items=False)
    p.add_argument("--verdicts", default=str(HARM_OUT / H.TSV))
    p.add_argument("--private", default=str(KIT / ".harm_labels_private.json"))
    p.add_argument("--decided", default=str(KIT / "decided"))
    p.add_argument("--key", default=str(key_d))
    p.add_argument("--r1", default=str(KIT / "r1/findings.jsonl"))
    p.add_argument("--r2", default=str(KIT / "r2/findings.jsonl"))
    p.add_argument("--r3", default=str(KIT / "r3/findings.jsonl"))
    p.add_argument("--disputes", default=str(KIT / "disputes.json"))
    p.add_argument("--adjudication-out", default=str(KIT / "harm_adjudication_architect.jsonl"))
    p.add_argument("--out", default=str(KIT / "harm_confirmed.json"))
    p.add_argument("--check-inputs", action="store_true")
    return ap


def commands():
    """Resolved at call time: P-27's command functions under the P27G profile, and P27G's own where the layout or the inputs differ."""
    return {"check-inputs": cmd_check_inputs, "instructions": P27.cmd_instructions, "bundle": P27.cmd_bundle, "mech": P27.cmd_mech,
            "pins": cmd_pins, "parts": cmd_parts, "briefs": cmd_briefs, "blindscan": P.cmd_blindscan, "collect": P.cmd_collect,
            "blindcheck": P.cmd_blindcheck, "disputes": P27.cmd_disputes, "taxonomy": P27.cmd_taxonomy, "parts3": cmd_parts3,
            "collect3": P27.cmd_collect3, "decide": cmd_decide, "sheet": P27.cmd_sheet, "unblind": cmd_unblind}


def main(argv=None):
    with profile():
        a = build_parser().parse_args(argv)
        return commands()[a.cmd](a)


if __name__ == "__main__":
    sys.exit(main())
