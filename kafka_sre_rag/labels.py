"""The label "M9" (runs/m9/reports/m9_rc_design.md, sections 1 to 3; the Architect's rulings A1, A2, A4, A5 and A9 of 7 Dec).

One definition, kafka_sre_rag/label_m9.json, and every reader reads it through this module:
  `--config M9` on ask, chat and serve (__main__, pipeline.ask, service.Service), `verify`'s M9 lines, and the chain's
  check_label (scripts/m9_final_lib.py compares its pins with pins_block(); the measured path is run_item_m9, A2).
configs.json (W56-frozen) is not read or touched, and RE keeps its own detection (measured_config): the M9 branch runs only
under --config M9, so RE's line, `--json` and `serve` output stay byte for byte as they were.

A null value in the record is not filled in yet (FILL v6-M9): --config M9 is refused (exit 2), the chain waits (exit 8) and
`verify` names what is open. A record that breaks a rule (A1's knowledge base: frames on and the flat entries off, or frames
{"enabled": false, "reason": ...} and the entries on; an unknown key; a wrong type) is refused by every reader.

Stubs, until their PRs are on origin/main:
  * M9-2b's header switches (header_prompt, header_bm25, header_rerank) and M9-4's planner (causal_planner) have the design's
    names here. A switch that is off is not passed at all, so the call stays as it was; a switch that is on is passed only to
    a function that takes the keyword, else LabelError ("unsupported"): the label fails closed. causal_planner true is the
    keyword causal; a setting object keeps the name causal_planner.
  * prompts.M9_HEADER_FORMAT (A4) is added by M9-2b's PR; it is read with getattr and a clear error.
  * P2's load checks (assets.check_index_m9, check_frames_pinned, check_ontology) are called through one hook, load_check(),
    which fails closed when the function is missing.

Stdlib only at import; the runtime modules it calls are imported where they are used (the closed chains pin the modules
their import trace reaches). The label is printed and recorded, never sent to the model. Python 3.9-valid.
"""
import copy
import json
import os
import re
from pathlib import Path

from . import config

NAME = "M9"
SCHEMA = 1
RECORD_REL = "kafka_sre_rag/label_m9.json"
RECORD = config.PKG / "label_m9.json"
ENTRY = "kafka_sre_rag.labels:run_item_m9"
HEADER_ATTR = "M9_HEADER_FORMAT"
SWITCHES = ("header_prompt", "header_bm25", "header_rerank", "causal_planner")
SWITCH_OWNER = {"header_prompt": "M9-2b's header option (a)", "header_bm25": "M9-2b's header option (b)",
                "header_rerank": "M9-2b's header option (c)", "causal_planner": "M9-4's causal planner"}
GATE_MODES = ("block", "annotate")
DEFAULT_RETRY_RULE = "measured"            # safety_gate.DEFAULT_RETRY_RULE (not imported here: stdlib at import)
# the words of the gate note (design 2.2); "off" is the wording of a retry-off setting (P3b), which the gate does not have:
# a record that names it passes this check and is then refused when the gate is built
RETRY_WORDS = {"measured": ", one retry", "contract": ", contract retry", "off": ", no retry"}
P2_CHECKS = ("check_index_m9", "check_frames_pinned", "check_ontology")

# the label line (design 2.2, the Architect's A9): line, streamed note, W66's note (measured_config.post_note), gate note
M9_LINE = "MEASURED CONFIGURATION M9 (<build>): the M9 release test; its results are in the model card, section M9"
M9_STREAM = "; measured as single-turn, non-streamed answers; this run streams"
M9_GATE = "; the safety gate (<mode><retry>) is part of this configuration"
M9_CHANGED = " and changed this answer (<words>)"

TOP_KEYS = ("schema", "name", "about", "index", "retrieval", "kb", "ontology", "gate", "prompts_sha256", "golden",
            "catalogue_hash", "backend", "extra_body", "answer", "builds", "line")
OPTIONAL_TOP = ("about",)
INDEX_KEYS = ("path", "sha256", "chunks", "header_format", "pin_file", "base")
RETRIEVAL_KEYS = ("profile", "k", "mode", "rerank") + SWITCHES + ("hybrid",)
FRAMES_ON_KEYS = ("enabled", "record", "record_sha256", "file", "file_sha256", "count", "rules_version", "schema_sha256")
FRAMES_OFF_KEYS = ("enabled", "reason")
ENTRIES_KEYS = ("enabled", "record", "record_sha256")
HEX = re.compile(r"^[0-9a-f]{64}$")
IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


class LabelError(config.ConfigError):
    """The label "M9" cannot be used. kind: 'missing' (no record), 'pending' (a value not filled in: FILL v6-M9), 'invalid'
    (the record breaks a rule, or the run's environment does), 'unsupported' (the record turns on something this runtime does
    not have yet: M9-2b, M9-4 or P2)."""

    def __init__(self, text, kind="invalid"):
        super().__init__(text)
        self.kind = kind


# ---------------------------------------------------------------- the record
def _rel(p):
    try:
        return str(Path(p).resolve().relative_to(config.ROOT))
    except ValueError:
        return Path(p).name


def _is_hex(v):
    return isinstance(v, str) and bool(HEX.match(v))


def _is_str(v):
    return isinstance(v, str) and v.strip() != ""


def _is_relpath(v):
    return _is_str(v) and not v.startswith("/") and ".." not in Path(v).parts


def _keys(obj, allowed, where, out, required=None):
    """True when obj is an object whose keys are `allowed` (all of `required`, default all of allowed, present)."""
    if not isinstance(obj, dict):
        out.append(f"{where} is not an object")
        return False
    unknown = sorted(set(obj) - set(allowed))
    absent = [k for k in (allowed if required is None else required) if k not in obj]
    if unknown:
        out.append(f"{where} has unknown keys {unknown}")
    if absent:
        out.append(f"{where} lacks {absent}")
    return not unknown and not absent


def _check(ok, msg, out):
    if not ok:
        out.append(msg)


def problems(defn):
    """The rules a record breaks ([] when none). A null value is not a problem here (pending() lists it)."""
    out = []
    if not _keys(defn, TOP_KEYS, "the record", out, [k for k in TOP_KEYS if k not in OPTIONAL_TOP]):
        return out
    _check(defn["schema"] == SCHEMA, f"schema is {defn['schema']!r}, not {SCHEMA}", out)
    _check(defn["name"] == NAME, f"name is {defn['name']!r}, not {NAME!r}", out)
    ix = defn["index"]
    if _keys(ix, INDEX_KEYS, "index", out):
        _check(_is_relpath(ix["path"]), "index.path is not a path below the repository", out)
        _check(ix["sha256"] is None or _is_hex(ix["sha256"]), "index.sha256 is not a sha256", out)
        _check(ix["chunks"] is None or (isinstance(ix["chunks"], int) and not isinstance(ix["chunks"], bool)
                                       and ix["chunks"] > 0), "index.chunks is not a positive count", out)
        _check(ix["header_format"] is None or _is_str(ix["header_format"]), "index.header_format is not a name", out)
        for name in ("pin_file", "base"):
            if _keys(ix[name], ("path", "sha256"), f"index.{name}", out):
                _check(_is_relpath(ix[name]["path"]), f"index.{name}.path is not a path below the repository", out)
                _check(ix[name]["sha256"] is None or _is_hex(ix[name]["sha256"]), f"index.{name}.sha256 is not a sha256", out)
        if isinstance(ix.get("base"), dict) and ix["sha256"] is not None and ix["sha256"] == ix["base"].get("sha256"):
            out.append("index.sha256 equals its base's: the M9 index is the v3 file, not its header build")
    r = defn["retrieval"]
    if _keys(r, RETRIEVAL_KEYS, "retrieval", out):
        # M9 keeps the frozen retrieval (frozen.json); an explicit option that differs runs unmeasured
        _check(r["profile"] == "frozen", "retrieval.profile must be frozen (the knowledge base composes with it only)", out)
        _check(r["k"] == "k6", "retrieval.k must be k6 (the frozen size)", out)
        _check(r["mode"] == "default", "retrieval.mode must be default (the measured prompt)", out)
        _check(r["rerank"] is True, "retrieval.rerank must be true (the frozen reranker)", out)
        for s in SWITCHES[:3]:
            _check(r[s] is None or isinstance(r[s], bool), f"retrieval.{s} is not true, false or null", out)
        cp = r["causal_planner"]
        _check(cp is None or isinstance(cp, bool) or (isinstance(cp, dict) and bool(cp)),
               "retrieval.causal_planner is not true, false, a setting object or null", out)
        _check(r["hybrid"] is False, "retrieval.hybrid must be false (hybrid retrieval is not in this runtime; G7 deferred)", out)
    kb = defn["kb"]
    if _keys(kb, ("lookup_cards", "frames", "entries"), "kb", out):
        _check(kb["lookup_cards"] is None or isinstance(kb["lookup_cards"], bool), "kb.lookup_cards is not true, false or null",
               out)
        _kb_problems(kb["frames"], kb["entries"], out)
    if _keys(defn["ontology"], ("provenance_sha256",), "ontology", out):
        v = defn["ontology"]["provenance_sha256"]
        _check(v is None or _is_hex(v), "ontology.provenance_sha256 is not a sha256", out)
    g = defn["gate"]
    if _keys(g, ("mode", "retry_rule"), "gate", out):
        _check(g["mode"] is None or g["mode"] in GATE_MODES, f"gate.mode must be one of {list(GATE_MODES)} (M9 runs with the "
                                                               "gate on)", out)
        _check(g["retry_rule"] is None or g["retry_rule"] in RETRY_WORDS,
               f"gate.retry_rule must be one of {sorted(RETRY_WORDS)}", out)
    ps = defn["prompts_sha256"]
    if not isinstance(ps, dict) or not ps:
        out.append("prompts_sha256 is not a non-empty object")
    else:
        for n, v in sorted(ps.items()):
            _check(bool(IDENT.match(n)), f"prompts_sha256 names {n!r}, not a constant of kafka_sre_rag.prompts", out)
            _check(v is None or _is_hex(v), f"prompts_sha256.{n} is not a sha256", out)
    gd = defn["golden"]
    if not isinstance(gd, dict) or not gd:
        out.append("golden is not a non-empty object")
    else:
        for n, v in sorted(gd.items()):
            _check(_is_relpath(n), f"golden names {n!r}, not a path below the repository", out)
            _check(v is None or _is_hex(v), f"golden.{n} is not a sha256", out)
    _check(defn["catalogue_hash"] is None or _is_hex(defn["catalogue_hash"]), "catalogue_hash is not a sha256", out)
    _check(_is_str(defn["backend"]), "backend is not a name", out)
    _check(isinstance(defn["extra_body"], dict), "extra_body is not an object", out)
    _answer_problems(defn["answer"], out)
    _builds_problems(defn["builds"], defn["line"], out)
    return out


def _kb_problems(fr, en, out):
    if not isinstance(fr, dict) or "enabled" not in fr:
        out.append('kb.frames must be an object with "enabled" (never null and never absent)')
        return
    if fr["enabled"] is False:
        if _keys(fr, FRAMES_OFF_KEYS, "kb.frames (off)", out):
            _check(_is_str(fr["reason"]), "kb.frames (off) needs its reason", out)
    elif fr["enabled"] in (True, None):
        if _keys(fr, FRAMES_ON_KEYS, "kb.frames", out):
            for k in ("record", "file"):
                _check(fr[k] is None or _is_relpath(fr[k]), f"kb.frames.{k} is not a path below the repository", out)
            for k in ("record_sha256", "file_sha256", "schema_sha256"):
                _check(fr[k] is None or _is_hex(fr[k]), f"kb.frames.{k} is not a sha256", out)
            _check(fr["count"] is None or (isinstance(fr["count"], int) and not isinstance(fr["count"], bool)
                                          and fr["count"] > 0), "kb.frames.count is not a positive count", out)
            _check(fr["rules_version"] is None or _is_str(fr["rules_version"]), "kb.frames.rules_version is not a name", out)
    else:
        out.append("kb.frames.enabled is not true, false or null")
        return
    if not isinstance(en, dict) or "enabled" not in en:
        out.append('kb.entries must be an object with "enabled"')
        return
    if _keys(en, ENTRIES_KEYS, "kb.entries", out, ["enabled"] + (["record", "record_sha256"] if en["enabled"] is True else [])):
        _check(en["enabled"] in (True, False, None), "kb.entries.enabled is not true, false or null", out)
        _check(en.get("record") is None or _is_relpath(en.get("record")), "kb.entries.record is not a path below the repository",
               out)
        _check(en.get("record_sha256") is None or _is_hex(en.get("record_sha256")), "kb.entries.record_sha256 is not a sha256",
               out)
    # A1 (C2): the frames and RE's flat entries are one or the other, filled in together
    fe, ee = fr["enabled"], en.get("enabled")
    if not ((fe is None and ee is None) or (fe is True and ee is False) or (fe is False and ee is True)):
        out.append('kb breaks A1: with frames on the flat entries are off; with frames {"enabled": false, ...} the flat '
                   'entries are on; while one is not filled in, neither is')


def _answer_problems(ans, out):
    cfg = config.load()
    want = {"max_tokens": cfg["answer"]["max_tokens"], "expansion_max_tokens": cfg["expansion"]["max_tokens"],
            "temperature": cfg["answer"]["temperature"], "thinking": cfg["answer"]["thinking"]}
    _check(ans == want, "answer differs from frozen.json's answer and expansion settings", out)


def _builds_problems(builds, line_block, out):
    if not isinstance(builds, dict) or not builds or not all(_is_str(k) and _is_str(v) for k, v in builds.items()):
        out.append("builds is not a non-empty map of served model ids to build names")
        return
    if not _keys(line_block, ("build_names",), "line", out):
        return
    names = line_block["build_names"]
    if not isinstance(names, dict) or not names or not all(_is_str(k) and _is_str(v) for k, v in names.items()):
        out.append("line.build_names is not a non-empty map of build names to their names on the line")
        return
    missing = sorted(set(builds.values()) - set(names))
    _check(not missing, f"line.build_names does not cover every build the record lists (A9): {missing}", out)


def pending(defn):
    """The dotted names of the values not filled in yet (null), in the record's order."""
    out = []

    def walk(v, where):
        if v is None:
            out.append(where)
        elif isinstance(v, dict):
            for k, x in v.items():
                walk(x, f"{where}.{k}" if where else k)
    walk(defn, "")
    return out


def load(path=None):
    """The record at `path` (default kafka_sre_rag/label_m9.json), checked against the rules; null values allowed. Raises
    LabelError: 'missing' or 'invalid'."""
    p = Path(path) if path is not None else RECORD
    try:
        raw = p.read_bytes()
    except FileNotFoundError:
        raise LabelError(f"the label M9 is not defined here: {_rel(p)} is missing", "missing") from None
    except OSError as e:
        raise LabelError(f"cannot read the label M9's definition {_rel(p)} ({type(e).__name__})", "missing") from None
    try:
        defn = json.loads(raw.decode("utf-8"))
    except ValueError as e:
        raise LabelError(f"the label M9's definition {_rel(p)} is not valid JSON ({e})") from None
    bad = problems(defn)
    if bad:
        raise LabelError(f"the label M9's definition {_rel(p)} is refused: " + "; ".join(bad))
    return defn


def definition(path=None):
    """load(), and every value filled in; raises LabelError 'pending' naming the open values (FILL v6-M9)."""
    defn = load(path)
    miss = pending(defn)
    if miss:
        raise LabelError("the label M9 is not filled in yet (FILL v6-M9): " + ", ".join(miss), "pending")
    return defn


def definition_sha256(path=None):
    return config.sha256_file(Path(path) if path is not None else RECORD)


# ---------------------------------------------------------------- the run options
def gate_setting(defn):
    """(mode, retry rule) of the label."""
    return defn["gate"]["mode"], defn["gate"]["retry_rule"]


def gate_words(defn):
    """"block, one retry", "block, contract retry", "annotate" (annotate never retries)."""
    mode, rule = gate_setting(defn)
    return mode + (RETRY_WORDS[rule] if mode == "block" else "")


def setting_words(mode, rule):
    """gate_words for a mode and a retry rule. A missing rule is the measured one."""
    if rule is None:
        rule = DEFAULT_RETRY_RULE
    try:
        return gate_words({"gate": {"mode": mode, "retry_rule": rule}})
    except (KeyError, TypeError):
        return "%s, %s" % (mode, rule)


# ---------------------------------------------------------------- the release setting (REL)
# The installed manifest's safety_gate, when this tree was installed. ask, chat, serve and verify all read it here.
REL_REFUSAL = ("error: the release manifest's gate setting differs from the label's and has no Owner decision")
REL_UNREADABLE = ("error: the release manifest has a gate setting, but the label M9 record cannot be read")


def _manifest(root=None):
    """The installed release manifest, or None when this tree was not installed."""
    from . import assets
    m = assets.installed_manifest(Path(root) if root is not None else config.ROOT)
    return m if isinstance(m, dict) else None


def release_block(root=None):
    """REL: the installed manifest's safety_gate object, or None when there is no release setting."""
    m = _manifest(root)
    block = m.get("safety_gate") if isinstance(m, dict) else None
    return block if isinstance(block, dict) else None


def _owner(block):
    decision = block.get("owner_decision") if isinstance(block, dict) else None
    return isinstance(decision, str) and decision.strip() != ""


def label_gate_pair(defn):
    """(mode, retry rule) of a label record, or (None, None) when it has no gate object."""
    if not isinstance(defn, dict) or not isinstance(defn.get("gate"), dict):
        return (None, None)
    return (defn["gate"].get("mode"), defn["gate"].get("retry_rule"))


def _read_label(root=None):
    """The label record (nulls kept), or None when it cannot be read."""
    path = RECORD if root is None else Path(root) / RECORD_REL
    try:
        return load(path)
    except LabelError:
        return None


def code_default_pair():
    """(mode, retry rule) of safety_gate's own defaults."""
    from . import safety_gate as sg
    return (sg.DEFAULT_MODE, sg.DEFAULT_RETRY_RULE)


def resolve_gate(explicit_mode=None, explicit_rule=None, *, m9=False, label=None, root=None):
    """The gate's effective mode and retry rule. One order, used by ask, chat, serve and verify:

    1. an explicit command-line flag, or the request field passed as `explicit_mode`;
    2. REL, the installed manifest's safety_gate, in a tree that was installed;
    3. under `--config M9` (`m9`), the label's gate;
    4. the code's defaults.

    Mode and retry rule fall through separately: a flag that sets only the mode leaves the rule to the next level.
    `label` is the definition already loaded for `--config M9` or for verify; when REL is present and `label` is
    omitted, the record on disk is read. Returns a dict. `refused` is true when REL differs from the label's gate
    and names no Owner decision (ask, chat and serve then exit 2; verify reports the line and exits 1).
    When that refusal is because the record on disk cannot be read, `label_unreadable` is true and the
    message is REL_UNREADABLE. `mode` / `retry_rule` are the concrete values, including the code
    default. They are never null when a level supplied them."""
    manifest = _manifest(root)
    block = manifest.get("safety_gate") if isinstance(manifest, dict) else None
    if not isinstance(block, dict):
        block = None
    defn = label
    label_unreadable = False
    if defn is None and block is not None:
        defn = _read_label(root)
        label_unreadable = defn is None
    lab = label_gate_pair(defn)
    rel = (block.get("mode"), block.get("retry_rule")) if block is not None else None
    code_mode, code_rule = code_default_pair()
    if explicit_mode is not None:
        mode, mode_source = explicit_mode, "explicit"
    elif rel is not None and rel[0] is not None:
        mode, mode_source = rel[0], "release"
    elif m9 and lab[0] is not None:
        mode, mode_source = lab[0], "label"
    else:
        mode, mode_source = code_mode, "code"
    if explicit_rule is not None:
        rule, rule_source = explicit_rule, "explicit"
    elif rel is not None and rel[1] is not None:
        rule, rule_source = rel[1], "release"
    elif m9 and lab[1] is not None:
        rule, rule_source = lab[1], "label"
    else:
        rule, rule_source = code_rule, "code"
    refused = bool(rel is not None and rel != lab and not _owner(block))
    return {"mode": mode, "retry_rule": rule, "mode_source": mode_source, "rule_source": rule_source,
            "refused": refused, "label_unreadable": label_unreadable,
            "release": None if rel is None else {"mode": rel[0], "retry_rule": rel[1]},
            "label_gate": None if defn is None else {"mode": lab[0], "retry_rule": lab[1]},
            "installed": manifest is not None, "manifest_config": manifest.get("config") if manifest else None}


def apply_resolved_gate(a, explicit_mode, explicit_rule, root=None):
    """ask, chat and serve: write the resolved gate onto the parsed arguments. An explicit flag is already there.
    REL overrides the label and the code default. When REL equals the code default and no label flag was set, the
    flag stays unset, so the run is the one the code already made. Raises assets.AssetError (exit 2) when REL
    differs from the label and has no Owner decision. When that refusal is because the label record cannot be
    read, the message is REL_UNREADABLE."""
    r = resolve_gate(explicit_mode, explicit_rule, m9=getattr(a, "config", None) == "M9",
                     label=getattr(a, "label_defn", None), root=root)
    if r["refused"]:
        from . import assets
        raise assets.AssetError(REL_UNREADABLE if r["label_unreadable"] else REL_REFUSAL)
    if r["mode_source"] == "release" and explicit_mode is None:
        code_mode, _ = code_default_pair()
        # no label flag and REL is the code default: leave the flag unset (byte-identical)
        if not (r["mode"] == code_mode and getattr(a, "label_defn", None) is None):
            a.safety_gate = r["mode"]
    if r["rule_source"] == "release" and explicit_rule is None:
        # "measured" is the unset option; a label that set "contract" is overridden back
        a.safety_retry_rule = None if r["retry_rule"] == DEFAULT_RETRY_RULE else r["retry_rule"]
    return r


def _effective_default(defn, manifest_config):
    """The gate the configuration being verified uses before a release override. M9: the label. Anything else,
    including a tree that was not installed: the code default."""
    if manifest_config == NAME:
        pair = label_gate_pair(defn)
        if pair[0] is not None and pair[1] is not None:
            return pair
    return code_default_pair()


def _base_gate_line(defn):
    """verify's safety-gate line when no release setting replaces it. The code default is safety_gate.DEFAULT_MODE
    (annotate; block and off are explicit options). Two spaces after "gate", as the line has always had."""
    code = setting_words(*code_default_pair())
    return f"safety gate  code default {code}; label M9 {gate_words(defn)} (applied under --config M9)"


def safety_gate_line(defn, root=None):
    """verify's one safety-gate line, in the position that line already had. Returns (line, failed).

    No install record: the existing line, and it does not fail. An installed manifest with a safety_gate block:
    that line replaced by the release comparison. It ends `differs` (and verify exits 1) when REL differs from the
    effective default of the configuration being verified, or from the label with no Owner decision. An installed
    manifest with no safety_gate block and config M9: the line says the setting is MISSING, and verify exits 1.
    Any other installed manifest with no block (one from before the release setting): the existing line."""
    from . import assets
    root_path = Path(root) if root is not None else config.ROOT
    manifest = assets.installed_manifest(root_path)
    if not isinstance(manifest, dict):
        return _base_gate_line(defn), False
    block = manifest.get("safety_gate")
    if not isinstance(block, dict):
        if manifest.get("config") == NAME:
            code = setting_words(*code_default_pair())
            label_w = setting_words(*label_gate_pair(defn))
            return ("safety gate  code default %s; label M9 %s; release setting MISSING in the installed manifest"
                    % (code, label_w)), True
        return _base_gate_line(defn), False
    info = resolve_gate(None, None, m9=False, label=defn, root=root)
    code = setting_words(*code_default_pair())
    label_w = setting_words(*label_gate_pair(defn))
    rel = info["release"]
    words = setting_words(rel["mode"], rel["retry_rule"])
    eff = _effective_default(defn, info["manifest_config"])
    differs = (rel["mode"], rel["retry_rule"]) != eff or info["refused"]
    return ("safety gate  code default %s; label M9 %s; release setting %s: %s"
            % (code, label_w, words, "differs" if differs else "match")), differs


def index_path(defn, root=None):
    return str(Path(root or config.ROOT) / defn["index"]["path"])


def frames_on(defn):
    return defn["kb"]["frames"]["enabled"] is True


def switch_kwargs(defn, target):
    """The header switches and the planner that are on, as keywords of `target` (pipeline.ask, evalhooks.run_item or
    service.Service). A switch that is off is not passed, so the call stays as it was. retrieval.causal_planner true is the
    keyword causal=True. A setting object keeps the name causal_planner. LabelError ('unsupported') when a switch is on and
    `target` does not take that keyword: the label fails closed."""
    import inspect
    params = inspect.signature(target).parameters
    out = {}
    for s in SWITCHES:
        v = defn["retrieval"][s]
        if v is None or v is False:
            continue
        # true is the parameter these functions pass to retrieval.select; a setting object keeps today's name
        key = "causal" if s == "causal_planner" and v is True else s
        if key not in params:
            raise LabelError(f"the label M9 turns on {s}, which this runtime does not have yet ({SWITCH_OWNER[s]}): "
                             "it fails closed", "unsupported")
        out[key] = v
    return out


def run_kwargs(defn, target, root=None):
    """The keywords --config M9 adds to `target` (pipeline.ask, evalhooks.run_item): the label's index and its switches that
    are on. k, mode, the reranker and the profile are the callers' defaults, which the record pins (k6, default, on, frozen)."""
    return dict(index_path=index_path(defn, root), **switch_kwargs(defn, target))


def load_objects(defn, root=None):
    """The label's lookup cards (a kb_lookup.KbLookup on the default catalogues, hash checked) and its knowledge base (the
    frames of its record, or RE's flat entries), loaded as `--lookup-cards`, `--kb-frames` and `--kb-entries` load them."""
    root = Path(root or config.ROOT)
    kb = defn["kb"]
    out = {"lookup_kb": None, "kb_entries": None}
    if kb["lookup_cards"]:
        from . import service
        from .kb_lookup import KbLookup
        ck = service.AnswerChecker(None)
        out["lookup_kb"] = KbLookup(ck.cats, ck.directory, verify=True)
    if frames_on(defn):
        from .kb_frames import KbFrames
        out["kb_entries"] = KbFrames.load(str(root / kb["frames"]["record"]))
    else:
        from .kb_entries import KbEntries
        out["kb_entries"] = KbEntries.load(str(root / kb["entries"]["record"]))
    return out


def options(defn, objects, *, target=None, root=None):
    """The run options of M9 as keywords of evalhooks.run_item (`target`): k, mode, reranker, the label's index, its switches
    that are on, and the loaded lookup cards and knowledge base (`objects`, from load_objects)."""
    if target is None:
        from . import evalhooks
        target = evalhooks.run_item
    r = defn["retrieval"]
    kw = {"k": r["k"], "mode": r["mode"], "rerank": r["rerank"], **run_kwargs(defn, target, root)}
    if objects.get("lookup_kb") is not None:
        kw["lookup_kb"] = objects["lookup_kb"]
    if objects.get("kb_entries") is not None:
        kw["kb_entries"] = objects["kb_entries"]
    return kw


_OBJECTS = {}


def run_item_m9(question, gen, *, cfg=None, safety_gate=None, label=None, defn=None, objects=None, root=None):
    """The chain's entry (A2: entry = "kafka_sre_rag.labels:run_item_m9", called as fn(question, gen, cfg=cfg,
    safety_gate=gate, label=label)): one answer under the label M9, as evalhooks.run_item with the label's options; returns
    run_item's dict. safety_gate: the gate the chain built from its pins; it must be on, in the label's mode and retry rule.
    label: the chain's label_m9 pins block, which check_label has compared with pins_block(); it is not read here.
    defn, objects, root: the chain's stub mode only (a synthetic record, its stand-ins for the cards and the knowledge base,
    the data root). By default: the committed record, its objects loaded once per process, the repository."""
    from . import evalhooks
    if defn is None:
        defn = definition()
    mode, rule = gate_setting(defn)
    if safety_gate is None or getattr(safety_gate, "mode", None) != mode \
            or getattr(safety_gate, "retry_rule", DEFAULT_RETRY_RULE) != rule:
        raise LabelError(f"the label M9 runs with the safety gate on, {gate_words(defn)}: the gate passed differs")
    if objects is None:
        key = (json.dumps(defn, sort_keys=True), str(root or config.ROOT))
        if key not in _OBJECTS:
            _OBJECTS[key] = load_objects(defn, root)
        objects = _OBJECTS[key]
    return evalhooks.run_item(question, gen, cfg, safety_gate=safety_gate, **options(defn, objects, root=root))


# ---------------------------------------------------------------- is a run M9?
def _kb_matches(defn, kb, root=None):
    if kb is None:
        return False
    rec = getattr(kb, "record", None)
    fr, en = defn["kb"]["frames"], defn["kb"]["entries"]
    if fr["enabled"]:
        return (isinstance(rec, dict) and rec.get("sha256") == fr["file_sha256"] and rec.get("frames") == fr["count"]
                and rec.get("rules_version") == fr["rules_version"] and rec.get("frame_schema_sha256") == fr["schema_sha256"])
    path = Path(root or config.ROOT) / en["record"]
    try:  # the loaded entries are the label's record, whose file hash is pinned (as RE's measured_config checks it)
        return config.sha256_file(path) == en["record_sha256"] and rec == json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return False


def deviations(defn, identity, extra_body, eff, root=None):
    """[] when a run is M9; else the reasons, each naming what M9 was measured with. `eff` holds the effective settings:
    gate_mode ("off" when the gate is off), retry_rule, mode, k, profile, rerank, max_tokens, thorough (bool), index_path,
    switches (name -> value passed; absent = off), lookup (the cards' info dict, None when off), kb (the knowledge-base
    object, None when off)."""
    why = []
    words = gate_words(defn)
    gm = eff.get("gate_mode") or "off"
    rr = eff.get("retry_rule") or DEFAULT_RETRY_RULE
    if gm != defn["gate"]["mode"]:
        why.append(f"safety gate {gm} (M9 was measured with {words})")
    elif rr != defn["gate"]["retry_rule"]:
        why.append(f"safety retry rule {rr} (M9 was measured with {words})")
    r = defn["retrieval"]
    if eff.get("mode", "default") != r["mode"]:
        why.append(f"mode {eff.get('mode')} (M9: {r['mode']})")
    if eff.get("k", "k6") != r["k"]:
        why.append(f"k {eff.get('k')} (M9: {r['k']})")
    if eff.get("profile", "frozen") != r["profile"]:
        why.append(f"retrieval profile {eff.get('profile')} (M9: {r['profile']})")
    if bool(eff.get("rerank", True)) != r["rerank"]:
        why.append("no reranker (M9: the frozen reranker)")
    if eff.get("max_tokens") is not None:
        why.append(f"max_tokens override {eff['max_tokens']}")
    if eff.get("thorough"):
        why.append("the thorough answer profile (M9: off)")
    if str(eff.get("index_path")) != index_path(defn, root):
        why.append("index override (M9: its own index)")
    sw = eff.get("switches") or {}
    for s in SWITCHES:
        want = r[s] if r[s] is not None else False
        if sw.get(s, False) != want:
            why.append(f"{s} {'on' if sw.get(s, False) else 'off'} (M9: {'on' if want else 'off'})")
    lk = eff.get("lookup")
    if defn["kb"]["lookup_cards"]:
        if not lk or lk.get("catalogue_recorded_sha256") != defn["catalogue_hash"]:
            why.append(f"lookup cards off or on other catalogues (M9: on, catalogues {defn['catalogue_hash'][:12]})")
    elif lk is not None:
        why.append("lookup cards on (M9: off)")
    if not _kb_matches(defn, eff.get("kb"), root):
        why.append("knowledge base other than the label's (M9: "
                   + ("its pinned frames)" if frames_on(defn) else "RE's flat entries)"))
    ident = identity or {}
    if ident.get("backend") != defn["backend"] or ident.get("adapter"):
        why.append(f"backend {ident.get('backend')} (M9: {defn['backend']}, no adapter)")
    elif ident.get("model") not in defn["builds"]:
        why.append("the served model is not one of M9's measured builds")
    if (extra_body or {}) != defn["extra_body"]:
        why.append("extra_body differs from M9's")
    return why


def matches(identity, extra_body, effective, defn=None, root=None):
    """True when the backend, the served model id (one of builds), extra_body, every effective option and the gate's mode
    and retry equal the record."""
    return not deviations(defn or definition(), identity, extra_body, effective, root)


# ---------------------------------------------------------------- the label line
def build_name(defn, model_id):
    """The build's name on the line (line.build_names of builds[model id]), e.g. DWQ-4."""
    return defn["line"]["build_names"][defn["builds"][model_id]]


def base_line(build, streamed=False):
    """The line and the streamed note (what pipeline.ask records as measured_line)."""
    return M9_LINE.replace("<build>", build) + (M9_STREAM if streamed else "")


def gate_note(defn, rec=None):
    """The gate's note, always last: its mode and retry, and "and changed this answer (...)" when it did (rec: the gate's
    record; its change words are safety_gate's)."""
    mode, rule = gate_setting(defn)
    s = M9_GATE.replace("<mode>", mode).replace("<retry>", RETRY_WORDS[rule] if mode == "block" else "")
    if rec and rec.get("changed"):
        from .safety_gate import _change_words
        s += M9_CHANGED.replace("<words>", _change_words(rec))
    return s


def line(build, streamed=False, options=(), rec=None, defn=None):
    """The label line: line, streamed note, W66's note for --check, --revise, --mark-destructive (measured_config.post_note,
    reused as is), the gate's note."""
    from . import measured_config
    defn = defn if defn is not None else definition()
    return base_line(build, streamed) + measured_config.post_note(options) + gate_note(defn, rec)


# ---------------------------------------------------------------- load checks (P2's functions through one hook)
def load_check(name):
    """The hook for package P2's load checks in assets.py: the function, or LabelError ('unsupported') when this runtime does
    not have it, so that every caller fails closed."""
    from . import assets
    fn = getattr(assets, name, None)
    if not callable(fn):
        raise LabelError(f"the load check assets.{name} is not in this runtime (package P2): the label M9 fails closed",
                         "unsupported")
    return fn


def run_check(name, *args):
    """load_check(name)(*args): assets.AssetError passes through (its message and exit 2); any other failure of the call is
    LabelError ('unsupported'), never a pass."""
    from . import assets
    fn = load_check(name)
    try:
        return fn(*args)
    except assets.AssetError:
        raise
    except Exception as e:
        raise LabelError(f"the load check assets.{name} could not run ({type(e).__name__}): the label M9 fails closed",
                         "unsupported") from None


def header_format_problem(defn):
    """None when prompts.M9_HEADER_FORMAT (A4, M9-2b's PR) exists and equals the index's header format; else the message."""
    from . import prompts
    got = getattr(prompts, HEADER_ATTR, None)
    if got is None:
        return (f"kafka_sre_rag.prompts has no {HEADER_ATTR} (M9-2b's PR adds it, A4): the M9 index's header format "
                f"{defn['index']['header_format']} cannot be checked")
    if got != defn["index"]["header_format"]:
        return f"prompts.{HEADER_ATTR} is {got!r}; the label's index is {defn['index']['header_format']!r}"
    return None


def prompt_report(defn):
    """[(name, sha256 or None, match)] for the label's prompt constants (attributes of kafka_sre_rag.prompts)."""
    import hashlib
    from . import prompts
    out = []
    for n, want in sorted(defn["prompts_sha256"].items()):
        v = getattr(prompts, n, None)
        got = hashlib.sha256(v.encode("utf-8")).hexdigest() if isinstance(v, str) else None
        out.append((n, got, got == want))
    return out


def _entries_problem(defn, root):
    en = defn["kb"]["entries"]
    p = Path(root) / en["record"]
    if not p.is_file():
        return f"the label's entries record {en['record']} is missing"
    got = config.sha256_file(p)
    if got != en["record_sha256"]:
        return f"the label's entries record {en['record']} does not match (sha256 {got[:12]} instead of {en['record_sha256'][:12]})"
    return None


def check_runtime(defn, root=None, environ=None):
    """--config M9's checks on ask, chat and serve, before anything slow (exit 2): KSRE_ONTOLOGY_PATH unset (A5), the header
    format constant, the prompt constants, then P2's load checks (check_index_m9(root, index block), check_frames_pinned(root,
    frames block, on or off), check_ontology(root, provenance sha256)), and RE's entries record when the frames are off.
    Raises LabelError or assets.AssetError."""
    root = Path(root or config.ROOT)
    env = os.environ if environ is None else environ
    if env.get("KSRE_ONTOLOGY_PATH"):
        raise LabelError("KSRE_ONTOLOGY_PATH is set: under --config M9 the ontology is the pinned copy in "
                         "kafka_sre_rag/ontology (A5); unset it")
    why = header_format_problem(defn)
    if why:
        raise LabelError(why, "unsupported")
    bad = [n for n, _, ok in prompt_report(defn) if not ok]
    if bad:
        raise LabelError(f"the prompt constants {bad} differ from the label M9's (or are missing)")
    run_check("check_index_m9", root, defn["index"])
    run_check("check_frames_pinned", root, defn["kb"]["frames"])  # P2 takes either form: on, or {"enabled": false, ...}
    if not frames_on(defn):
        why = _entries_problem(defn, root)
        if why:
            raise LabelError(why)
    run_check("check_ontology", root, defn["ontology"]["provenance_sha256"])


def _installed_config(root):
    from . import assets
    m = assets.installed_manifest(root)
    return m.get("config") if isinstance(m, dict) else None


def verify_report(root=None, environ=None, record=None):
    """`verify`'s M9 lines (design 3.4), printed after RE's unchanged lines; returns (lines, failed). A record that is
    missing or refused fails. One not filled in yet is reported and fails only in a tree installed as M9. A filled-in record:
    each check prints its line; a missing M9 file fails only in a tree installed as M9 (else `not installed`); anything that
    differs, or a load check this runtime does not have (P2), fails."""
    from . import assets
    root = Path(root or config.ROOT)
    env = os.environ if environ is None else environ
    rec_path = Path(record) if record is not None else root / RECORD_REL
    lines, failed = [], False
    if env.get("KSRE_ONTOLOGY_PATH"):
        lines.append("warning: KSRE_ONTOLOGY_PATH is set; ask, chat and serve refuse it under --config M9 (A5)")
    installed = _installed_config(root) == NAME
    try:
        defn = load(rec_path)
    except LabelError as e:
        lines.append(f"label        M9 definition {'MISSING' if e.kind == 'missing' else 'REFUSED'}: {e}")
        return lines, True
    sha = config.sha256_file(rec_path)
    miss = pending(defn)
    if miss:
        lines.append(f"label        M9 definition {sha}  not filled in (FILL v6-M9): {', '.join(miss)}"
                     + ("; this tree is installed as M9" if installed else ""))
        return lines, installed

    def asset_line(label, fn):
        nonlocal failed
        try:
            fn()
            return True
        except assets.AssetError as e:
            if e.kind == "missing" and not installed:
                lines.append(f"{label:<12} not installed ({e})")
            else:
                lines.append(f"{label:<12} MISMATCH  {e}")
                failed = True
        except LabelError as e:
            lines.append(f"{label:<12} NOT CHECKED  {e}")
            failed = True
        return False

    ix = defn["index"]
    if asset_line("m9 index", lambda: run_check("check_index_m9", root, ix)):
        lines.append(f"m9 index     match  {ix['sha256']}  {ix['chunks']} rows, header on every row, round trip to "
                     f"{ix['base']['sha256'][:8]}... ok; pin file {Path(ix['pin_file']['path']).name} match "
                     f"{ix['pin_file']['sha256']}")
    why = header_format_problem(defn)
    if why:
        lines.append(f"m9 header    MISSING  {why}")
        failed = True
    else:
        lines.append(f"m9 header    match  {ix['header_format']} (prompts.{HEADER_ATTR})")
    fr = defn["kb"]["frames"]
    if fr["enabled"] is False:
        if asset_line("m9 frames", lambda: run_check("check_frames_pinned", root, fr)):  # P2 checks the off form too
            lines.append(f"m9 frames    off (pinned off: {fr['reason']})")
        why = _entries_problem(defn, root)
        if why:
            lines.append(f"m9 entries   MISMATCH  {why}")
            failed = True
        else:
            lines.append(f"m9 entries   match  {defn['kb']['entries']['record_sha256']}  RE's flat entries "
                         f"({defn['kb']['entries']['record']})")
    elif asset_line("m9 frames", lambda: run_check("check_frames_pinned", root, fr)):
        lines.append(f"m9 frames    match  {fr['file_sha256']}  {fr['count']} frames, {fr['rules_version']}, record "
                     f"{fr['record_sha256']}")
    if asset_line("ontology", lambda: run_check("check_ontology", root, defn["ontology"]["provenance_sha256"])):
        lines.append(f"ontology     match  PROVENANCE.json {defn['ontology']['provenance_sha256']} and the files it lists")
    for n, got, ok in prompt_report(defn):
        lines.append(f"m9 prompt    {'match' if ok else ('MISSING' if got is None else 'MISMATCH')}  {n}  "
                     f"{got or defn['prompts_sha256'][n]}")
        failed = failed or not ok
    for rel, want in sorted(defn["golden"].items()):
        p = root / rel
        got = config.sha256_file(p) if p.is_file() else None
        lines.append(f"m9 golden    {'match' if got == want else ('MISSING' if got is None else 'MISMATCH')}  {rel}  "
                     f"{got or want}")
        failed = failed or got != want
    gate_line, gate_failed = safety_gate_line(defn, root)
    lines.append(gate_line)
    failed = failed or gate_failed
    lines.append(f"label        M9 definition {sha}  filled in; lookup cards {'on' if defn['kb']['lookup_cards'] else 'off'}; "
                 f"builds {', '.join(sorted(defn['line']['build_names'][b] for b in set(defn['builds'].values())))}")
    return lines, failed


def verify(root=None, manifest=None, environ=None):
    """verify_report() as the design names it: the lines, or config.ConfigError (exit 1) with them. `manifest` is accepted
    for the installer (P4) and not read here."""
    lines, failed = verify_report(root, environ)
    if failed:
        raise config.ConfigError("the label M9's checks FAILED:\n  " + "\n  ".join(lines))
    return lines


# ---------------------------------------------------------------- the chain's pins (A2)
def pins_block(root=None, record=None):
    """The chain's label_m9 block from the record (A2): every key of scripts/m9_final_lib.py's LABEL_REQUIRED except
    runtime_commit, plus `entry` and the record's own sha256. It reads the record only (check_label checks the files the pins
    name). New pins are written from it plus the runtime commit, never typed. Raises LabelError: 'missing', 'pending' (both:
    the chain waits, exit 8) or 'invalid'."""
    p = Path(record) if record is not None else Path(root or config.ROOT) / RECORD_REL
    defn = definition(p)
    kb, fr = defn["kb"], defn["kb"]["frames"]
    if fr["enabled"] is False:
        frames = {"enabled": False, "reason": fr["reason"]}
    else:
        frames = {"enabled": True, "path": fr["file"], "sha256": fr["file_sha256"], "count": fr["count"],
                  "record": fr["record"], "record_sha256": fr["record_sha256"], "rules_version": fr["rules_version"],
                  "schema_sha256": fr["schema_sha256"]}
    return {"definition_sha256": config.sha256_file(p),
            "index": copy.deepcopy(defn["index"]),
            "prompts_sha256": dict(defn["prompts_sha256"]),
            "retrieval": dict(copy.deepcopy(defn["retrieval"]), lookup_cards=kb["lookup_cards"],
                              kb_entries=copy.deepcopy(kb["entries"])),
            "fact_frames": frames,
            "provenance_sha256": defn["ontology"]["provenance_sha256"],
            "gate": dict(defn["gate"]),
            "catalogue_hash": defn["catalogue_hash"],
            "golden": dict(defn["golden"]),
            "entry": ENTRY}
