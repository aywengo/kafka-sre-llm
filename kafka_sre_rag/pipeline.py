"""ask(): expansion -> retrieval -> answer, with the measured flag."""
import time
from dataclasses import dataclass, field

from . import config, profiles, prompts

GROUNDED_MODES = tuple(prompts.GROUNDED)  # EXPERIMENTAL: grounded-g1, grounded-g2
LOOKUP_REASON = ("lookup cards (off by default; reference cards of the question's names follow the excerpts; measured in v4.0.0 only "
                 "inside the release configuration RE, Gemma 4 31B 4-bit: their check Z3 passed on that model and failed on "
                 "Qwen3.8-27B; every other combination is unmeasured)")
NOT_REFERENCE = "generator is not the reference model"
KB_ENTRIES_REASON = ("knowledge-base entries (off by default; whole fact entries follow the frozen excerpts while the pack stays "
                     "within 10 items and 24,000 characters; measured in v4.0.0 only inside the release configuration RE: "
                     "Gemma 4 31B 4-bit, lookup cards, entries; audited 178 of 200 ok, 22 partial, 0 wrong, admitted under an "
                     "80 % bar set after the audit; every other combination is unmeasured)")


@dataclass
class Answer:
    text: str
    sources: list
    expansion: str
    timings: dict
    measured: bool
    tokens: int = 0
    truncated: bool = False
    unmeasured_reasons: list = field(default_factory=list)
    messages: list = field(default_factory=list)
    profile_fields: dict = field(default_factory=dict)  # {} for frozen; retrieval_profile, settings hash, measured False
    thorough: dict = None  # EXPERIMENTAL answer profile only: first_pass_text, record, draft_info, seconds; else None
    lookup: dict = None  # EXPERIMENTAL lookup cards only: cards_found, cards, chars, seconds, catalogue_sha256; else None
    kb_entries: dict = None  # EXPERIMENTAL entries only: added ids, skipped counts, candidates, pack_chars, seconds; else None
    measured_as: str = None  # "RE" only for RE's exact settings (measured_config); the reasons are then empty; else None
    measured_line: str = ""  # the line printed for a named configuration; "" otherwise
    safety: dict = None  # M9-1 safety gate only: its record (safety_gate.gate_answer); None when the gate is off
    safety_pack: list = None  # M9-1: the retry pack (chunk dicts) when the shown answer is the retry's; else None


def is_reference(gen, cfg):
    ref = cfg["reference_generator"]
    ident = getattr(gen, "identity", None) or {}
    if ident.get("backend") != ref["backend"] or ident.get("adapter"):
        return False
    model = str(ident.get("model") or "")
    return ref["snapshot"] in model or model.rstrip("/").endswith(ref["local_wrapper"].rsplit("/", 1)[-1])


def ask(question, gen, cfg=None, *, k="k6", mode="default", index_path=None, on_token=None, rerank=True,
        max_tokens=None, profile="frozen", thorough=None, thorough_checker=None, kb=None, lookup_cards=False, lookup_kb=None,
        kb_entries=None, declared=None, safety_gate=None, safety_stream=None, label=None,
        header_prompt=False, header_bm25=False, header_rerank=False, causal=False):
    """lookup_cards: EXPERIMENTAL (M7 KA1), off by default: the reference cards of the names in the question and the search
    terms follow the excerpts in the prompt (lookup_kb: a kb_lookup.KbLookup, or None for the shared one).
    thorough: a verify_pass.Profile (EXPERIMENTAL answer profile, off by default) with thorough_checker a
    service.AnswerChecker; the answer is then not streamed (on_token must be None).
    kb_entries: EXPERIMENTAL (M7 I4), off by default: a kb_entries.KbEntries; up to 4 fact entries follow the frozen pack (frozen
    profile only). None: the pack and the prompt stay exactly as retrieval.select made them.
    declared: --dry-run only (the generator is then a stub): {backend, model, extra_body} as given on the command line, so that
    RE's flags are named as RE; ignored for any other generator. The label is never sent to the model.
    safety_gate: a safety_gate.SafetyGate (M9-1), or None (off: the call stays exactly as it was). It runs after the answer;
    in mode block a blocked step triggers one retry (a second retrieval and one more generation). The text returned is then
    the gated text, and Answer.safety holds the record; the reasons, the measured flag and RE's name are not changed by it.
    safety_stream: the safety_gate.SafetyStreamGate that on_token feeds (streamed runs with the gate on), else None.
    label: --config M9 only (the label's definition, kafka_sre_rag/labels.py), else None (nothing below changes). The run is
    named M9 when labels.deviations() finds nothing; otherwise its reasons come first in the unmeasured banner."""
    t_start = time.monotonic()
    if thorough is not None and (on_token is not None or thorough_checker is None):
        raise ValueError("the thorough answer profile needs an answer checker and is not streamed")
    cfg = cfg or config.load()
    profiles.check(profile)
    if mode not in ("default", "strict") + GROUNDED_MODES:
        raise ValueError(f"mode must be 'default', 'strict' or a grounded mode, got {mode!r}")
    from . import retrieval  # lazy: pulls in scripts/retrieve.py
    reasons = []
    if mode != "default":
        reasons.append(f"mode {mode}")
    if k != "k6":
        reasons.append(f"k {k}")
    if not is_reference(gen, cfg):
        reasons.append(NOT_REFERENCE)
    if profile != "frozen":
        reasons.append(profiles.unmeasured_reason(profile))
    if index_path and str(index_path) != str(profiles.index_file(profile, cfg)):
        reasons.append("index override")
    if not rerank:
        reasons.append("no reranker")
    if max_tokens is not None:  # command-line override; the default (frozen) limits stay otherwise
        reasons.append(f"max_tokens override {max_tokens}")
    if thorough is not None:
        reasons.append(thorough.unmeasured_reason())
    if lookup_cards:
        reasons.append(LOOKUP_REASON)
    if kb_entries is not None:
        if profile != "frozen":
            raise ValueError("the entries option composes with the frozen profile only (not measured with a candidate profile)")
        reasons.append(getattr(kb_entries, "unmeasured_reason", KB_ENTRIES_REASON))  # M9-2a: the frames name their own
    if header_prompt:
        reasons.append("m9 header prompt")
    if header_bm25:
        reasons.append("m9 header bm25")
    if header_rerank:
        reasons.append("m9 header rerank")
    if causal:
        reasons.append("m9 causal planner")
    t0 = time.monotonic()
    if thorough is None:
        exp, _, _ = gen.chat(prompts.expand_messages(question), max_tokens or cfg["expansion"]["max_tokens"])
    else:  # the search-terms call stays off thinking under the profile
        exp, _, _ = gen.chat(prompts.expand_messages(question), max_tokens or cfg["expansion"]["max_tokens"],
                             thinking=False)
    t1 = time.monotonic()
    sel_kw = {} if profile == "frozen" else {"profile": profile}  # frozen call stays exactly as it was
    if header_prompt or header_bm25 or header_rerank:  # off: the call stays exactly as it was
        sel_kw.update(header_prompt=header_prompt, header_bm25=header_bm25, header_rerank=header_rerank)
    if causal:  # off: the call stays exactly as it was
        sel_kw["causal"] = True
    chunks = retrieval.select(question, exp, k=k, index_path=index_path, rerank=rerank, **sel_kw)
    kb_info = None
    if kb_entries is not None:  # off: the pack stays exactly as the retrieval made it
        chunks, kb_info = kb_entries.merge(chunks, question, exp, rerank=rerank)
    t2 = time.monotonic()
    cards_text, lookup = None, None
    if lookup_cards:  # off: the prompt stays byte for byte as it was
        from . import kb_lookup
        cards_text, lookup = kb_lookup.answer_block(question, exp, kb=lookup_kb)
    if mode in GROUNDED_MODES:
        if header_prompt:
            msgs = prompts.grounded_answer_messages(question, chunks, mode, cards_text=cards_text or None,
                                                    header_prompt=True)
        else:
            msgs = prompts.grounded_answer_messages(question, chunks, mode, cards_text=cards_text or None)
    elif header_prompt:
        msgs = prompts.answer_messages(question, chunks, strict=(mode == "strict"), cards_text=cards_text or None,
                                       header_prompt=True)
    else:
        msgs = prompts.answer_messages(question, chunks, strict=(mode == "strict"), cards_text=cards_text or None)
    th = None
    if thorough is None:
        text, toks, trunc = gen.chat(msgs, max_tokens or cfg["answer"]["max_tokens"], on_token)
    else:  # EXPERIMENTAL: draft (thinking as the profile says), then the checking pass; nothing is streamed
        from . import verify_pass
        th = verify_pass.draft_and_check(question, msgs, chunks, gen, max_tokens or cfg["answer"]["max_tokens"],
                                         thorough, thorough_checker, kb=kb, t_start=t_start)
        text, toks, trunc = th["text"], th["tokens"], th["truncated"]
    t3 = time.monotonic()
    safety, safety_pack, retry_sources = None, None, []
    if safety_gate is not None:  # off: nothing runs and nothing changes
        from . import safety_gate as sg
        mt = max_tokens or cfg["answer"]["max_tokens"]
        # only a switch that is on; all off: the call stays exactly as it was
        sw = {}
        if header_prompt:
            sw["header_prompt"] = True
        if header_bm25:
            sw["header_bm25"] = True
        if header_rerank:
            sw["header_rerank"] = True
        if causal:
            sw["causal"] = True
        regen = sg.make_regenerate(safety_gate, question, gen, expansion=exp, first_chunks=chunks, max_tokens=mt, k=k,
                                   rerank=rerank, profile=profile, mode=mode, cards_text=cards_text, index_path=index_path,
                                   on_token=safety_stream.feed if safety_stream is not None else None, thorough=thorough,
                                   **sw)
        no_retry = None
        if thorough is not None:
            from . import verify_pass
            if time.monotonic() - t_start > verify_pass.TOTAL_S:
                no_retry = "the thorough profile's %d s were used up" % int(verify_pass.TOTAL_S)
        res = sg.gate_answer(safety_gate, question, text, toks, trunc, regenerate=regen, stream=safety_stream,
                             no_retry=no_retry)
        text, safety, safety_pack, retry_sources = res.text, res.record, res.chunks, res.retry_sources
        if safety["shown"] == "second":
            toks, trunc = safety["retry"]["tokens"], safety["retry"]["truncated"]
    named, named_line = None, ""
    if reasons == [NOT_REFERENCE, LOOKUP_REASON, KB_ENTRIES_REASON]:  # RE's flags; RE's exact settings replace the reasons
        from . import measured_config  # lazy: only RE's flags need it (the closed chains pin the modules they import)
        ident, xb = gen.identity, getattr(gen, "extra_body", None)
        if declared is not None and ident.get("backend") == "stub":
            ident, xb = declared, declared.get("extra_body")
        if measured_config.matches(ident, xb, lookup, kb_entries):
            named, named_line, reasons = measured_config.NAME, measured_config.line(streamed=on_token is not None), []
    if label is not None and named is None:  # --config M9 (labels.py); RE's branch above runs first and is unchanged
        from . import labels  # lazy: only --config M9 needs it
        ident, xb = gen.identity, getattr(gen, "extra_body", None)
        if declared is not None and ident.get("backend") == "stub":
            ident, xb = declared, declared.get("extra_body")
        why = labels.deviations(label, ident, xb, {
            "gate_mode": getattr(safety_gate, "mode", None), "retry_rule": getattr(safety_gate, "retry_rule", None),
            "mode": mode, "k": k, "profile": profile, "rerank": rerank, "max_tokens": max_tokens,
            # header switches are parameters of this function. causal_planner is the parameter causal.
            "thorough": thorough is not None, "index_path": index_path,
            "switches": {name: True for name, on in (("header_prompt", header_prompt), ("header_bm25", header_bm25),
                                                     ("header_rerank", header_rerank), ("causal_planner", causal)) if on},
            "lookup": lookup, "kb": kb_entries})
        if why:
            reasons = why + reasons
        else:
            named, reasons = labels.NAME, []
            named_line = labels.base_line(labels.build_name(label, ident.get("model")), streamed=on_token is not None)
    sources = [{"source": c["source"], "title": c["title"], "path": c["path"],
                "bm25_rank": c.get("bm25_rank"), "ce_score": c.get("ce_score")} for c in chunks] + retry_sources
    timings = {"expand_s": t1 - t0, "retrieve_s": t2 - t1, "answer_s": t3 - t2}
    if safety is not None:
        timings["safety_s"] = safety["seconds"]
    if lookup is not None:
        timings["lookup_s"] = lookup["seconds"]
    if th is not None:
        timings.update(draft_s=th["seconds"]["draft"], thinking_s=th["seconds"]["thinking"],
                       check_s=th["seconds"]["check"])
    return Answer(text, sources, exp, timings,
                  not reasons, toks, trunc, reasons, msgs, profiles.manifest_fields(profile), th, lookup, kb_info,
                  measured_as=named, measured_line=named_line, safety=safety, safety_pack=safety_pack)
