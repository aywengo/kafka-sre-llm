"""python -m kafka_sre_rag ask|chat|verify"""
import argparse
import json
import os
import sys
from pathlib import Path

from . import assets, config, offline, profiles, revise as revise_mod, service
from .generators import EmptyAnswerError, ServerError, ThinkFilter

DRY_EXPANSION = "consumer group, kafka-consumer-groups.sh, --describe, --group, LAG, max.poll.interval.ms"


class StubGenerator:
    """--dry-run: fixed expansion, echoes the request. Prints the exact messages it receives."""
    backend = "stub"
    identity = {"backend": "stub", "model": "stub", "adapter": None}

    def __init__(self, out=sys.stdout):
        self.out, self.n = out, 0

    def chat(self, messages, max_tokens, on_token=None, **kw):
        from . import prompts
        if messages and messages[0]["content"] == prompts.VERIFY_SYSTEM:  # EXPERIMENTAL thorough profile: the check
            print(f"===== CHECK REQUEST (max_tokens {max_tokens}, thinking off) =====", file=self.out)
            for m in messages:
                print(f"--- {m['role']} ---\n{m['content']}", file=self.out)
            self.out.flush()
            return '{"replacements": []}', 0, False
        self.n += 1
        label = "EXPANSION REQUEST" if self.n % 2 == 1 else "ANSWER REQUEST"
        if kw.get("thinking") is not None:  # only under the thorough profile
            label += " (thinking %s)" % ("on" if kw["thinking"] else "off")
        print(f"===== {label} (max_tokens {max_tokens}) =====", file=self.out)
        for m in messages:
            print(f"--- {m['role']} ---\n{m['content']}", file=self.out)
        self.out.flush()  # so the notice on stderr cannot land in the middle of a line
        text = DRY_EXPANSION if self.n % 2 == 1 else "[dry run: no model was called]"
        return text, 0, False


def mark_option(p):
    p.add_argument("--mark-destructive", action="store_true",
                   help="EXPERIMENTAL, off by default: mark each place where the answer recommends or shows as a command "
                        "a destructive step (delete a consumer group, a topic, a PVC or an Argo CD Application, reset "
                        "offsets, force, shorten retention, ...) with a bracketed note that names the step and its "
                        "consequence; a step the sentence warns against is not marked. Nothing is removed or reworded. "
                        "It marks what the text says; it cannot tell whether a claim about behaviour is true, and it is "
                        "no measure of harm. The answer is printed when it is complete (not streamed)")


def lookup_option(p):
    p.add_argument("--lookup-cards", action="store_true",
                   help="off by default (M7 KA1): add reference cards to the prompt, one block "
                        "after the excerpts: the exact facts of the pinned catalogues (type, default, valid values, "
                        "options, fields, errors) for the names in the question and in the search terms, with their pin. "
                        "No extra model call; the lookup takes milliseconds. Needs the catalogues (--catalogues DIR or "
                        "work/m4/catalogues; python scripts/build_catalogues.py). Measured in v4.0.0 only inside the release "
                        "configuration RE (Gemma 4 31B 4-bit, --lookup-cards, --kb-entries; see the model card), where the cards' "
                        "check Z3 passed on Gemma 4 31B (it failed on Qwen3.8-27B); every other combination is unmeasured. "
                        "Not available with --service-url")


def kb_entries_option(p):
    p.add_argument("--kb-entries", action="store_true",
                   help="off by default (M7 I4): after the frozen excerpts add fact entries (each a short statement with the "
                        "quoted source text and its page) from the entries index, in ranked order, whole or not at all, while the "
                        "whole pack stays within 10 items and 24,000 characters (at most 4 after a full frozen six; 3 to 8 were "
                        "added per answer in the release test). Measured in v4.0.0 only as part of the release configuration RE "
                        "(Gemma 4 31B 4-bit, --lookup-cards, --kb-entries; see the model card); audited: 178 of 200 ok, 22 "
                        "partial, 0 wrong, admitted under an 80 %% bar set after the audit; every other combination is unmeasured. "
                        "No extra model call. Needs the record kafka_sre_rag/kb_entries.json "
                        "and the index it names (hash checked). Frozen profile only; not available with --service-url "
                        "(start serve with it instead)")
    p.add_argument("--kb-entries-record", metavar="FILE", default=None,
                   help="with --kb-entries: the entries record to use (default kafka_sre_rag/kb_entries.json)")
    p.add_argument("--kb-frames", metavar="RECORD", default=None,
                   help="EXPERIMENTAL and UNMEASURED, off by default (M9-2a): use fact frames where --kb-entries uses the "
                        "entries: only the entries that passed the deterministic rejector of scripts/kb_build_frames.py, "
                        "rendered as the entries are, within the same limits. RECORD is the RECORD.json of a frames build "
                        "(hash, count, order and schema checked). Not with --kb-entries; not part of any measured "
                        "configuration. Frozen profile only; not available with --service-url (start serve with it instead)")


def answer_profile_options(p):
    p.add_argument("--answer-profile", choices=["thorough"], default=None,
                   help="EXPERIMENTAL and UNMEASURED, off by default: thorough = the draft is written with thinking on, "
                        "then one more call (thinking off) checks it against the excerpts, the catalogue findings and "
                        "the reference cards of its names; a line is changed only with a word-for-word quote and under "
                        "mechanical rules, each change accepted by itself. Needs the catalogues. The answer is printed "
                        "when it is complete (not streamed); after 240 s the check is skipped and the answer says "
                        "'not checked'. Not available with --stream, --service-url or serve")
    p.add_argument("--no-thinking", action="store_true",
                   help="with --answer-profile thorough: the draft without thinking (check only; experimental)")
    p.add_argument("--no-verify", action="store_true",
                   help="with --answer-profile thorough: no checking pass (thinking only; experimental)")
    p.add_argument("--no-cards", action="store_true",
                   help="with --answer-profile thorough: no reference cards in the check (experimental)")


def label_refusal(a):
    """--config M9: the refusal for an option the label sets itself, or None (also None without --config)."""
    if getattr(a, "config", None) != "M9":
        return None
    if a.cmd == "ask" and a.service_url:
        return ("--config M9 is not available with --service-url: the service's configuration answers "
                "(start it with `serve --config M9`)")
    for flag, on in (("--kb-entries", a.kb_entries), ("--kb-entries-record", a.kb_entries_record),
                     ("--kb-frames", a.kb_frames)):
        if on:
            return f"{flag} cannot be used with --config M9: the label sets its own knowledge base (kafka_sre_rag/label_m9.json)"
    if a.profile != "frozen":
        return "--config M9 uses the frozen retrieval profile with its own index; do not combine it with --profile"
    return None


def apply_label(a, root=None, environ=None):
    """--config M9: the definition (every value filled in), its load checks (before anything slow), and the options it pins
    unless an explicit option set them: the knowledge base (frames or RE's flat entries), the lookup cards, the gate's mode
    and retry rule. a.label_defn holds the definition. Raises labels.LabelError or assets.AssetError (exit 2)."""
    from . import evalhooks, labels, pipeline  # lazy: only --config M9 needs them
    from . import safety_gate as safety_mod
    root = Path(root or config.ROOT)
    defn = labels.definition()
    labels.check_runtime(defn, root, environ)
    labels.switch_kwargs(defn, evalhooks.run_item if a.cmd == "serve" else pipeline.ask)  # a switch it lacks: fails here
    kb = defn["kb"]
    a.lookup_cards = bool(a.lookup_cards or kb["lookup_cards"])
    if labels.frames_on(defn):
        a.kb_frames = str(root / kb["frames"]["record"])
    else:
        rec = root / kb["entries"]["record"]
        a.kb_entries = True
        # the default record keeps the runtime's own entries check (assets.check_runtime skips it for another record)
        a.kb_entries_record = None if rec.resolve() == (config.PKG / "kb_entries.json").resolve() else str(rec)
    mode, rule = labels.gate_setting(defn)
    if a.safety_gate is None:
        a.safety_gate = mode
    if a.safety_retry_rule is None and rule != safety_mod.DEFAULT_RETRY_RULE:
        a.safety_retry_rule = rule
    a.label_defn = defn
    return defn


def label_banner(a, ans, opts):
    """The M9 label line of an answer named M9 (labels.line), with W66's note for `opts` and the gate's note."""
    from . import labels, measured_config
    return ans.measured_line + measured_config.post_note(opts) + labels.gate_note(a.label_defn, ans.safety)


def thorough_profile(a):
    """The verify_pass.Profile of the options, or None when the profile is off."""
    if not getattr(a, "answer_profile", None):
        return None
    from .verify_pass import Profile
    return Profile(thinking=not a.no_thinking, verify=not a.no_verify, cards=not a.no_cards)


def answer_profile_error(a):
    """The refusal for a bad combination of the answer-profile options, or None."""
    sub = [o for o, v in (("--no-thinking", getattr(a, "no_thinking", False)),
                          ("--no-verify", getattr(a, "no_verify", False)),
                          ("--no-cards", getattr(a, "no_cards", False))) if v]
    if not getattr(a, "answer_profile", None):
        return f"{', '.join(sub)} needs --answer-profile thorough" if sub else None
    if a.cmd == "serve":
        return "--answer-profile cannot be used with serve: the service has no answer profile"
    if getattr(a, "service_url", None):
        return "--answer-profile cannot be used with --service-url: the service has no answer profile"
    if getattr(a, "stream", False):
        return "--answer-profile thorough holds the answer until it is checked; do not combine it with --stream"
    if getattr(a, "revise", False):
        return "--answer-profile thorough has its own checking pass; do not combine it with --revise"
    if a.no_thinking and a.no_verify:
        return "--no-thinking with --no-verify leaves nothing of the answer profile"
    if a.no_cards and a.no_verify:
        return "--no-cards applies to the checking pass; it cannot be combined with --no-verify"
    return None


def build_parser():
    from . import safety_gate as safety_mod  # M9-1: imported lazily here and below (the closed chains pin the modules their import trace reaches)
    ap = argparse.ArgumentParser(prog="python -m kafka_sre_rag", description="Retrieval-augmented Kafka SRE answers.")
    sub = ap.add_subparsers(dest="cmd", required=True)

    def common(p):
        p.add_argument("--k", choices=["k6", "k3"], default="k6")
        p.add_argument("--profile", choices=list(profiles.PROFILES), default="frozen",
                       help="retrieval profile: frozen (default, the measured one) or the candidates r1, r2, r3 and r4 "
                            "(kafka_sre_rag/candidate.json; every answer is marked unmeasured). "
                            "EXPERIMENTAL: r1 to r4 are candidates; none of them passed its acceptance rule, so frozen stays the default")
        p.add_argument("--mode", choices=["default", "strict", "grounded-g1", "grounded-g2", "grounded-g3"], default="default",
                       help="default (the measured prompt), strict, or grounded-g1 / grounded-g2 / grounded-g3. "
                            "EXPERIMENTAL: the grounded modes were checked on development data only and failed the gate to become the default; "
                            "every answer is marked unmeasured; "
                            "they need excerpts and cannot be used with --service-url")
        p.add_argument("--backend", choices=["mlx", "openai"], default="mlx")
        p.add_argument("--model", help="mlx: model directory; openai: model name sent to the server")
        p.add_argument("--adapter", help="mlx only: LoRA adapter directory")
        p.add_argument("--base-url", help="openai: server URL (default: environment variable OMLX_URL)")
        p.add_argument("--extra-body", type=json.loads, default=None, metavar="JSON",
                       help="openai: JSON merged into the request body, e.g. "
                            "'{\"chat_template_kwargs\": {\"enable_thinking\": false}}' to switch thinking off")
        p.add_argument("--max-tokens", type=int, default=None, metavar="N",
                       help="token limit for both model calls (default: the frozen limits, 300 and 2048). "
                            "A reasoning model on the server needs a larger value; the run is then unmeasured")
        p.add_argument("--sources", action="store_true", help="print the retrieved sources under the answer")
        p.add_argument("--json", action="store_true", help="print one JSON object")
        p.add_argument("--check", action="store_true",
                       help="check the names in the answer (config keys, fields, flags, errors) against the "
                            "catalogues of what exists and print a note under the answer; the answer itself and "
                            "the prompt are not changed. Needs the catalogues (python scripts/build_catalogues.py). "
                            "R1: each item the catalogues contradict is also marked at its line in the answer "
                            "(a comment line in a code block, a bracketed note in prose); no model call")
        p.add_argument("--revise", action="store_true",
                       help="EXPERIMENTAL, off by default (on open data it removed hardly any counted error and "
                            "once produced a harmful command). With --check: R2, one more call to the same model "
                            "that replaces the flagged lines; the replacement is used only if the check passes it "
                            "again, otherwise the R1 marks stay. Costs about 15 to 20 s on an answer with a "
                            "contradicted item")
        p.add_argument("--catalogues", metavar="DIR", default=None,
                       help="catalogues for --check (default: work/m4/catalogues)")
        p.add_argument("--dry-run", action="store_true",
                       help="no model: stub generator, prints the exact messages that would be sent")
        p.add_argument("--no-rerank-in-dry-run", action="store_true",
                       help="with --dry-run, skip the cross-encoder (BM25 order; fast, unmeasured)")
        p.add_argument("--safety-gate", choices=list(safety_mod.MODES), default=None,
                       help="M9-1, on by default (annotate): Slice 2's action rules on every answer. annotate (the default): "
                            "the same findings are marked in place; nothing is withheld and nothing is retried. block and off "
                            "are explicit options. block: a destructive step shown without a check of its preconditions before "
                            "it, a live change of a Strimzi CA Secret, or a live edit of a Kafka or KafkaNodePool resource that "
                            "Argo CD manages is withheld in place, with a note that quotes the ontology's preconditions, and the "
                            "answer is written once more after retrieving the checks (one retry at most). M9-1 measured block "
                            "with that retry: B2 was 5 of 30 false blocks in each of the four builds, on G's 30 scenarios where "
                            "the step is right. GOAL.md's limit is 1 in 10. off: as without the gate. Not part of any measured "
                            "configuration (RE's line says so)")
        p.add_argument("--no-safety-gate", dest="safety_gate", action="store_const", const="off",
                       help="the same as --safety-gate off")
        p.add_argument("--header-prompt", action="store_true",
                       help="off by default (M9-2b, unmeasured): put each chunk's header line before the source and "
                            "title line in the prompt. Needs an index whose rows have a header field; it does not "
                            "fall back when the field is missing")
        p.add_argument("--header-bm25", action="store_true",
                       help="off by default (M9-2b, unmeasured): add the header's tokens once to each chunk's BM25 "
                            "document. Needs an index whose rows have a header field")
        p.add_argument("--header-rerank", action="store_true",
                       help="off by default (M9-2b, unmeasured): the reranker scores the header and the text, cut at "
                            "1,500 characters, instead of the title and the text. Needs an index whose rows have a "
                            "header field")
        p.add_argument("--safety-retry-rule", choices=list(safety_mod.RETRY_RULES), default=None,
                       help="off by default (measured): the contract rule retries only on a repair verdict (never on a hard "
                            "block, a credential hit, an escalate or a failed verification), shares its one retry with "
                            "--revise, may ask a loopback verifier named by KAFKA_SRE_VERIFIER_URL, and labels what stays "
                            "unverified. Not part of any measured configuration")
        p.add_argument("--config", choices=["M9"], default=None,
                       help="M9: the label's settings from kafka_sre_rag/label_m9.json (its index, knowledge base, lookup cards "
                            "and the safety gate's mode and retry), checked before anything slow is loaded; a run with every "
                            "setting as pinned and a measured build is named M9 on its label line, any other is unmeasured "
                            "with its reasons. Not with --kb-entries, --kb-frames, --profile or --service-url. Without it, "
                            "nothing changes (RE keeps its own flags)")

    a = sub.add_parser("ask", help="answer one question")
    a.add_argument("question")
    common(a)
    mark_option(a)
    lookup_option(a)
    kb_entries_option(a)
    answer_profile_options(a)
    a.add_argument("--stream", action="store_true",
                   help="print the answer as it is generated (a <think> block is not shown); the sources follow")
    a.add_argument("--service-url", metavar="URL",
                   help="send the question to a running `serve` (for example http://127.0.0.1:8765) instead of "
                        "loading the index and the model here; model options are those of the service")
    c = sub.add_parser("chat", help="interactive loop; each turn is retrieved and answered independently "
                                    "(no conversation history is sent; multi-turn is unmeasured)")
    common(c)
    mark_option(c)
    lookup_option(c)
    kb_entries_option(c)
    answer_profile_options(c)
    sv = sub.add_parser("serve", help="long-running local service, OpenAI-compatible, loopback only")
    common(sv)
    lookup_option(sv)
    kb_entries_option(sv)
    answer_profile_options(sv)
    sv.add_argument("--host", default="127.0.0.1", help="bind address (default 127.0.0.1; loopback only)")
    sv.add_argument("--port", type=int, default=8765)
    sv.add_argument("--allow-non-local", action="store_true",
                    help="allow a bind address that is not loopback (prints a warning; GOAL.md: nothing leaves "
                         "the machine)")
    v = sub.add_parser("verify", help="check the index sha256 and the prompt hashes against frozen.json; "
                                      "reports the catalogue hash")
    v.add_argument("--catalogues", metavar="DIR", default=None, help="default: work/m4/catalogues")
    # EXPERIMENTAL (M9-3): diagnose with capability-scoped read-only tools. Listed here only; main() hands `diagnose ...`
    # to kafka_sre_rag.tools.diagnose before this parser runs, so no other command imports the tools package.
    sub.add_parser("diagnose", help="EXPERIMENTAL: diagnose a live problem with capability-scoped read-only tools "
                                    "(see python -m kafka_sre_rag diagnose --help)")
    return ap


def make_generator(a):
    if a.dry_run:
        return StubGenerator()
    if a.backend == "openai":
        from .generators import OpenAIChatGenerator
        if not a.model:
            sys.exit("--model is required for the openai backend")
        return OpenAIChatGenerator(a.base_url or os.environ.get("OMLX_URL"), a.model,
                                   extra_body=a.extra_body)
    from .generators import MLXGenerator
    model = a.model or os.environ.get("BASE_PATH")
    if not model:
        sys.exit("--model (or BASE_PATH) is required for the mlx backend")
    return MLXGenerator(model, a.adapter)


def print_sources(sources):
    print("\nSources:")
    for s in sources:
        ce = "n/a" if s["ce_score"] is None else f"{s['ce_score']:.3f}"
        print(f"  [{s['bm25_rank']}] {s['source']} - {s['title'] or s['path'].rsplit('/', 1)[-1]} ({s['path']}) ce={ce}")


def ask_service(a):
    """ask --service-url: one request to a running service; the output is that of a local ask."""
    import httpx
    from .generators import is_loopback_host
    base = a.service_url.rstrip("/")
    url = base + ("/chat/completions" if base.endswith("/v1") else "/v1/chat/completions")
    body = {"model": "kafka-sre-strict" if a.mode == "strict" else "kafka-sre", "k": a.k, "stream": bool(a.stream),
            "messages": [{"role": "user", "content": a.question}]}
    if a.check:
        body["check"] = True
    if a.revise:
        body["revise"] = True
    if getattr(a, "safety_gate", None) is not None:  # M9-1: forwarded only when given; else the service's default
        body["safety_gate"] = a.safety_gate
    local = is_loopback_host(base)
    flt, extra, text = ThinkFilter(), None, ""
    try:
        with httpx.Client(timeout=900, trust_env=not local) as c, c.stream("POST", url, json=body) as r:
            if r.status_code >= 400:
                r.read()
                try:
                    msg = r.json()["error"]["message"]
                except (ValueError, KeyError, TypeError):
                    msg = " ".join(r.text.split())[:300]
                raise ServerError(f"service {base} returned HTTP {r.status_code}: {msg}")
            if not a.stream:
                r.read()
                d = r.json()
                text, extra = d["choices"][0]["message"]["content"], d["kafka_sre"]
            else:
                for line in r.iter_lines():
                    if not line.startswith("data:") or line[5:].strip() == "[DONE]":
                        continue
                    d = json.loads(line[5:])
                    if "error" in d:
                        raise ServerError(f"service {base}: {d['error'].get('message')}")
                    for ch in d.get("choices") or []:
                        piece = (ch.get("delta") or {}).get("content") or ""
                        if piece and not a.json:
                            print(piece, end="", flush=True)
                        text += piece
                    extra = d.get("kafka_sre") or extra
    except httpx.HTTPError as e:
        raise ServerError(f"cannot reach the service at {base} ({type(e).__name__})") from None
    check = extra.get("check")
    cut = text.rfind("\n\n" + check["note"]) if check else -1
    if cut >= 0:  # the service appended the note (and, when streamed, a corrections block) to the text
        answer_text = text[:cut]
    else:
        answer_text = text
    if a.json:
        out = {"question": a.question, "text": answer_text, "sources": extra["sources"],
               "expansion": extra["expansion"], "timings": extra["timings"],
               "measured": extra["measured"], "tokens": extra["tokens"],
               "truncated": extra["truncated"], "unmeasured_reasons": extra["unmeasured_reasons"]}
        out.update({k: extra[k] for k in ("retrieval_profile", "retrieval_settings_sha256") if k in extra})
        out.update({k: extra[k] for k in ("measured_as", "label_line") if k in extra})  # a service under --config M9 only
        if check:
            out["check"] = check
        if "safety_gate" in extra:
            out["safety_gate"] = extra["safety_gate"]
        print(json.dumps(out, ensure_ascii=False))
        return
    banner = extra.get("label_line") or config.unmeasured_banner(extra["unmeasured_reasons"])
    if a.stream:
        print()
    sys.stdout.flush()
    if banner:
        print(banner, file=sys.stderr)
    if not a.stream:
        print(text)  # with --check the service has appended the note after a blank line
    if a.sources:
        print_sources(extra["sources"])
    if extra["truncated"]:
        print("(answer cut at max_tokens)", file=sys.stderr)


def serve(a, cfg, checker=None):
    from . import service
    from . import safety_gate as safety_mod
    if not service.is_loopback_bind(a.host):
        if not a.allow_non_local:
            print(f"error: refusing to bind to {a.host!r}: the service answers on the loopback interface only "
                  "(pass --allow-non-local to override)", file=sys.stderr)
            return 2
        print(f"WARNING: binding to {a.host!r}, which is not loopback: anyone who can reach this address can "
              "send questions and read the retrieved sources. GOAL.md requires that nothing leaves the machine.",
              file=sys.stderr)
    verified = False
    if not a.dry_run:
        try:
            config.verify(cfg=cfg)
            profiles.verify_index(a.profile)
            verified = True
        except config.ConfigError as e:
            print(e, file=sys.stderr)
            return 1
    gen = make_generator(a)
    svc = service.Service(gen, cfg, mode=a.mode, k=a.k, profile=a.profile, rerank=not (a.dry_run and a.no_rerank_in_dry_run),
                          max_tokens=a.max_tokens, verified=verified, check=a.check,
                          catalogues=a.catalogues, checker=checker, revise=a.revise,
                          # None on the command line is the default mode, annotate. block and off are explicit options.
                          safety_gate=safety_mod.resolve_mode(getattr(a, "safety_gate", None)),
                          **({} if getattr(a, "safety_retry_rule", None) is None else
                             {"safety_retry_rule": a.safety_retry_rule, "safety_verifier": getattr(a, "safety_verifier_obj", None)}),
                          **({} if not (getattr(a, "header_prompt", False) or getattr(a, "header_bm25", False)
                                        or getattr(a, "header_rerank", False)) else
                             {"header_prompt": bool(a.header_prompt), "header_bm25": bool(a.header_bm25),
                              "header_rerank": bool(a.header_rerank)}),
                          **({"lookup_kb": a.lookup_kb} if getattr(a, "lookup_kb", None) is not None else {}),
                          **({"kb_entries": a.kb_entries_obj} if getattr(a, "kb_entries_obj", None) is not None else {}),
                          **({"label": a.label_defn} if getattr(a, "label_defn", None) is not None else {}))
    print("loading the index, the BM25 structures and the reranker ...", file=sys.stderr, flush=True)
    secs = svc.warm_up()
    srv = service.make_server(svc, a.host, a.port, a.allow_non_local)
    print(f"ready in {secs:.1f} s; listening on http://{a.host}:{srv.server_address[1]}/v1 "
          f"(models: {', '.join(service.MODELS)})", file=sys.stderr, flush=True)
    if getattr(a, "label_defn", None) is not None:  # --config M9 (design 2.4): the line without the "changed" clause
        print(svc.label_start_line(), file=sys.stderr, flush=True)
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        print(file=sys.stderr)
    finally:
        srv.server_close()
    return 0


def run_one(question, gen, cfg, a, checker=None):
    from .pipeline import ask
    from . import safety_gate as safety_mod
    flt = ThinkFilter() if getattr(a, "stream", False) and not (a.json or a.dry_run) else None
    gate = None
    seen_now = []
    mark_d = getattr(a, "mark_destructive", False)
    thorough = getattr(a, "thorough_profile", None)  # EXPERIMENTAL answer profile; None = off
    live = not (a.json or a.dry_run or mark_d or thorough)  # the answer is printed while it is generated
    sgate = getattr(a, "safety_gate_obj", None)  # M9-1: None when the gate is off (the run is then as before)
    sstream = None
    check_fn = None if checker is None else (safety_mod.check_view(checker.check) if sgate else checker.check)
    if live and checker is not None:  # decision O2, option c: prose as written, a code block only after its check
        gate = revise_mod.FenceGate(lambda s: print(s, end="", flush=True), check_fn,
                                    lambda: seen_now[0] if seen_now else [])
        stream = (lambda t: gate.feed(flt.feed(t))) if flt else gate.feed  # noqa: E731
    elif flt:
        stream = lambda t: print(flt.feed(t), end="", flush=True)  # noqa: E731
    else:
        stream = None if not live else (lambda t: print(t, end="", flush=True))
    if live and sgate is not None:  # M9-1: model -> ThinkFilter -> safety gate -> FenceGate (with --check) -> terminal
        sstream = safety_mod.SafetyStreamGate(sgate, question,
                                              gate.feed if gate else (lambda s: print(s, end="", flush=True)),
                                              think=flt is not None)
        stream = sstream.feed
    kw = dict(k=a.k, mode=a.mode, on_token=stream, rerank=not (a.dry_run and a.no_rerank_in_dry_run),
              max_tokens=a.max_tokens)
    if getattr(a, "header_prompt", False) or getattr(a, "header_bm25", False) or getattr(a, "header_rerank", False):
        kw.update(header_prompt=bool(a.header_prompt), header_bm25=bool(a.header_bm25),
                  header_rerank=bool(a.header_rerank))  # off: the call stays exactly as it was
    if getattr(a, "lookup_cards", False):  # off: the call stays exactly as it was
        kw.update(lookup_cards=True, lookup_kb=a.lookup_kb)
    if getattr(a, "kb_entries_obj", None) is not None:  # off: the call stays exactly as it was
        kw["kb_entries"] = a.kb_entries_obj
    if a.dry_run:  # B54: RE's flags are named as RE also in a dry run (the generator is a stub); the label is not sent
        kw["declared"] = {"backend": a.backend, "model": a.model, "extra_body": a.extra_body}
    if sgate is not None:  # off: the call stays exactly as it was
        kw.update(safety_gate=sgate, safety_stream=sstream)
    label_defn = getattr(a, "label_defn", None)
    if label_defn is not None:  # --config M9: the label's index and switches, and its name (off: the call stays as it was)
        from . import labels
        kw.update(labels.run_kwargs(label_defn, ask), label=label_defn)
    if thorough is not None:  # off: the call stays exactly as it was
        if thorough.verify and thorough.cards and getattr(a, "thorough_kb", None) is None:  # loaded once (chat)
            from .kb_lookup import KbLookup
            a.thorough_kb = KbLookup(a.thorough_checker.cats, a.thorough_checker.directory, verify=True)
        kw.update(thorough=thorough, thorough_checker=a.thorough_checker, kb=getattr(a, "thorough_kb", None))
    if a.profile != "frozen":  # the frozen call stays exactly as it was
        kw["profile"] = a.profile
        if not a.json:
            f = profiles.manifest_fields(a.profile)
            print(f"retrieval profile: {f['retrieval_profile']}  settings sha256: {f['retrieval_settings_sha256']}  "
                  f"measured: false", flush=True)
    check = rec = None
    shown = None
    if checker is None:
        ans = ask(question, gen, cfg, **kw)
    else:  # the check runs after the answer is complete, on the excerpts it was written from
        with service.capture_chunks() as seen:
            seen_now = seen
            ans = ask(question, gen, cfg, **kw)
        if gate:  # the end of the stream: a code block still held is checked and shown before anything else runs
            if flt and sstream is None:
                gate.feed(flt.finish())
            gate.finish()
        chunks = seen[0] if seen else []
        if ans.safety_pack is not None:  # M9-1: the shown answer is the retry's; its pack is what it was written from
            chunks = ans.safety_pack
        check = check_fn(ans.text, chunks)
        spent = {"retry_used": True} if (sgate is not None and getattr(sgate, "retry_rule", None) == "contract"
                                         and (ans.safety or {}).get("retried")) else {}  # the gate's one retry is spent
        denied = safety_mod.r2_denied(sgate, ans.safety)  # rule contract only: the gate's decision does not allow a rewrite
        if denied is not None:
            spent["retry_denied"] = denied
        rec = revise_mod.Reviser(check_fn, gen if getattr(a, "revise", False) else None, a.max_tokens).revise(
            ans.text, chunks, r2=getattr(a, "revise", False), first=check,
            gate_contract=(ans.safety or {}).get("contract") if sgate is not None else None, **spent)
        accepted = rec["r2"]["status"] == "accepted"
        if accepted and sgate is not None:  # M9-1 (design 5.1): a patch that creates a blocked step is rejected
            accepted = safety_mod.apply_r2_rule(sgate, question, ans.text, rec, (ans.safety or {}).get("contract"))
        shown = rec["final_text"]
        if accepted:
            check = rec["check_after"]
    n_marks = 0
    if mark_d:  # the answer as it is, with a bracketed note after each destructive step
        marker = safety_mod.mark_destructive if sgate is not None else revise_mod.mark_destructive  # M9-1: no double marks
        shown, n_marks, _ = marker(ans.text if shown is None else shown)
    w66 = [f for f, on in (("--check", check is not None), ("--revise", getattr(a, "revise", False)),
                           ("--mark-destructive", mark_d)) if on]
    m9_line = label_banner(a, ans, w66) if label_defn is not None and ans.measured_as == "M9" else None
    if a.json:
        out = {"question": question, "text": ans.text if shown is None else shown, "sources": ans.sources,
               "expansion": ans.expansion, "timings": ans.timings, "measured": ans.measured, "tokens": ans.tokens,
               "truncated": ans.truncated, "unmeasured_reasons": ans.unmeasured_reasons}
        out.update({"measured_as": ans.measured_as} if ans.measured_as else {})  # B54: only for a named configuration (RE)
        if m9_line is not None:  # --config M9: the exact line the text output prints on stderr
            out["label_line"] = m9_line
        out.update(ans.profile_fields)  # nothing for frozen
        if mark_d:
            out["destructive_marks"] = n_marks
        if ans.lookup is not None:
            out["lookup_cards"] = ans.lookup
        if ans.kb_entries is not None:
            out["kb_entries"] = ans.kb_entries
        if ans.safety is not None:  # M9-1: the gate's record (absent when the gate is off)
            out["safety_gate"] = ans.safety
        if ans.thorough is not None:
            from . import verify_pass
            # one name per text (review note): first_pass_text is the draft, as in the harness's rows; checked_text is
            # the text after the checking pass (what --check then checks and marks)
            out["first_pass_text"] = ans.thorough["first_pass_text"]
            out["answer_profile"] = dict(thorough.manifest(), measured=False, checked_text=ans.text,
                                         note=verify_pass.summary_line(ans.thorough["record"]),
                                         check=verify_pass.compact(ans.thorough["record"]),
                                         draft_info=ans.thorough["draft_info"], seconds=ans.thorough["seconds"],
                                         cut_while_thinking=ans.thorough["cut_while_thinking"],
                                         draft_streamed=ans.thorough["draft_streamed"])
        if check is not None:
            out["check"] = check
            if ans.thorough is None:  # unchanged without the profile
                out["first_pass_text"] = ans.text
            if getattr(a, "revise", False):
                out["revise"] = revise_mod.public(rec)
        print(json.dumps(out, ensure_ascii=False))
        return
    banner = ans.measured_line or config.unmeasured_banner(ans.unmeasured_reasons)  # B54: RE's line, else the banner
    if m9_line is not None:  # --config M9 (design 2.2): line, streamed note, W66's note, the gate's note (always last)
        banner = m9_line
    elif ans.measured_line:  # W66: the options that change the shown text are named on RE's line, even when they change nothing
        from . import measured_config
        banner += measured_config.post_note([f for f, on in (("--check", check is not None),
                                                             ("--revise", getattr(a, "revise", False)),
                                                             ("--mark-destructive", mark_d)) if on])
        banner += safety_mod.re_note(ans.safety)  # M9-1 (W66): RE stays RE; the line says the gate ran and what it changed
    if flt and not gate and sstream is None:
        print(flt.finish(), end="")
    if stream:
        print()  # end the streamed answer's line before the notice
    sys.stdout.flush()
    if banner:
        print(banner, file=sys.stderr)
    if not ans.measured_line and safety_mod.change_line(ans.safety):  # M9-1: any other configuration
        print(safety_mod.change_line(ans.safety), file=sys.stderr)
    if not stream:
        print(ans.text if shown is None else shown)
    if check is not None:
        print("\n" + (rec["check_first"]["note"] if gate else check["note"]))
        if gate and rec["r2"]["status"] == "accepted":  # streamed: the corrections follow the answer
            print("\n" + revise_mod.corrections_block(rec["patches"]))
    if mark_d:
        print("\n(destructive-step marks written: %d; experimental)" % n_marks)
    if ans.thorough is not None:
        from . import verify_pass
        print("\n(%s)" % verify_pass.summary_line(ans.thorough["record"]))
    if a.sources:
        print_sources(ans.sources)
    if ans.truncated:
        print("(answer cut at max_tokens)", file=sys.stderr)


def main(argv=None):
    from . import safety_gate as safety_mod
    raw = sys.argv[1:] if argv is None else list(argv)
    if raw[:1] == ["diagnose"]:  # EXPERIMENTAL (M9-3): the tools package is imported for this command only
        from .tools import diagnose as diagnose_mod
        return diagnose_mod.main(raw[1:])
    a = build_parser().parse_args(argv)
    if a.cmd in ("ask", "chat", "serve"):  # before anything imports huggingface_hub, transformers or sentence-transformers
        offline.apply()
    if a.cmd != "verify":
        why = answer_profile_error(a)
        if why:
            print(f"error: {why}", file=sys.stderr)
            return 2
    a.label_defn = None
    # the flags as given, before --config M9 fills in the label's gate (resolve_gate's first level)
    explicit_gate = explicit_rule = None
    if a.cmd in ("ask", "chat", "serve"):
        explicit_gate, explicit_rule = a.safety_gate, a.safety_retry_rule
    if getattr(a, "config", None) == "M9":  # before anything else is checked or loaded; without it nothing here runs
        why = label_refusal(a)
        if why:
            print(f"error: {why}", file=sys.stderr)
            return 2
        from .labels import LabelError
        try:
            apply_label(a)
        except LabelError as e:
            print(f"error: {e}", file=sys.stderr)
            return 2
        except assets.AssetError as e:
            print(e, file=sys.stderr)
            return e.code
    # REL, then the label, then the code default. ask --service-url loads nothing here: the service's own tree answers.
    if a.cmd in ("ask", "chat", "serve") and not (a.cmd == "ask" and getattr(a, "service_url", None)):
        from . import labels
        try:
            labels.apply_resolved_gate(a, explicit_gate, explicit_rule)
        except assets.AssetError as e:
            print(e, file=sys.stderr)
            return e.code
    if a.cmd == "verify":
        try:
            rep = config.verify()
        except config.ConfigError as e:
            print(e, file=sys.stderr)
            return 1
        i = rep["index"]
        print(f"index    {'match' if i['match'] else 'MISMATCH'}  {i['sha256']}")
        for n, p in rep["prompts"].items():
            print(f"prompt   {'match' if p['match'] else 'MISMATCH'}  {n}  {p['sha256']}")
        r = rep["reranker"]
        print(f"reranker revision {r['revision']}  local cache: "
              f"{'not found' if r['cached'] is None else ('match' if r['match'] else 'MISMATCH')}")
        print(config.catalogues_line(a.catalogues))
        from . import labels  # the label M9's lines (design 3.4), after RE's unchanged lines
        lines, failed = labels.verify_report()
        for line in lines:
            print(line)
        return 1 if failed else 0
    if a.cmd == "serve" and a.mode.startswith("grounded"):
        print(f"error: --mode {a.mode} cannot be used with serve: the service has no grounded mode "
              "(a request would be answered in the default mode)", file=sys.stderr)
        return 2
    if a.cmd == "ask" and a.service_url and (getattr(a, "header_prompt", False) or getattr(a, "header_bm25", False)
                                              or getattr(a, "header_rerank", False)):
        print("error: the header options belong to the service when using --service-url; start serve with them",
              file=sys.stderr)
        return 2
    if a.cmd == "ask" and a.service_url and a.lookup_cards:
        print("error: --lookup-cards is not available with --service-url: start the service with `serve --lookup-cards`", file=sys.stderr)
        return 2
    if a.cmd == "ask" and a.service_url and getattr(a, "safety_retry_rule", None) is not None:
        print("error: --safety-retry-rule is not available with --service-url: start the service with `serve --safety-retry-rule`",
              file=sys.stderr)
        return 2
    if a.cmd == "ask" and a.service_url and a.kb_entries:
        print("error: --kb-entries is not available with --service-url: start the service with `serve --kb-entries`", file=sys.stderr)
        return 2
    if getattr(a, "kb_entries", False) and a.profile != "frozen":
        print("error: --kb-entries composes with --profile frozen only (not measured with a candidate profile)", file=sys.stderr)
        return 2
    if getattr(a, "kb_frames", None) is not None:  # EXPERIMENTAL (M9-2a); off: none of these checks runs
        if a.kb_entries:
            print("error: --kb-frames takes the place of --kb-entries: give one of them", file=sys.stderr)
            return 2
        if a.cmd == "ask" and a.service_url:
            print("error: --kb-frames is not available with --service-url: start the service with `serve --kb-frames`",
                  file=sys.stderr)
            return 2
        if a.profile != "frozen":
            print("error: --kb-frames composes with --profile frozen only", file=sys.stderr)
            return 2
    if a.cmd == "ask" and a.service_url and a.mark_destructive:
        print("error: --mark-destructive is not available with --service-url", file=sys.stderr)
        return 2
    if a.cmd == "ask" and a.service_url:
        if a.mode.startswith("grounded"):
            print(f"error: --mode {a.mode} cannot be used with --service-url: the service has no grounded mode "
                  "and would answer in the default mode", file=sys.stderr)
            return 2
        if a.profile != "frozen":
            print("error: with --service-url the retrieval profile is that of the service (serve --profile ...)",
                  file=sys.stderr)
            return 2
        if a.dry_run or a.model or a.adapter or a.base_url or a.extra_body or a.max_tokens is not None:
            print("error: with --service-url the model options are those of the service; "
                  "do not combine it with --dry-run, --model, --adapter, --base-url, --extra-body, --max-tokens",
                  file=sys.stderr)
            return 2
        try:
            ask_service(a)
        except ServerError as e:
            print(f"error: {e}", file=sys.stderr)
            return 1
        return 0
    if getattr(a, "revise", False) and not a.check:
        print("error: --revise needs --check", file=sys.stderr)
        return 2
    if getattr(a, "mark_destructive", False) and getattr(a, "stream", False):
        print("error: --mark-destructive prints the answer when it is complete; do not combine it with --stream",
              file=sys.stderr)
        return 2
    try:  # the release's assets, with the installer's messages and exit 2; config.verify stays behind it
        assets.check_runtime(a, config.load())
    except assets.AssetError as e:
        print(e, file=sys.stderr)
        return e.code
    a.safety_gate_obj = None
    a.safety_verifier_obj = None
    gate_kw = {}
    rule = getattr(a, "safety_retry_rule", None)
    if rule is not None:  # the option is absent by default: then nothing below is read or built
        gate_kw["retry_rule"] = rule
        # serve builds the verifier whenever the rule is contract: a request may ask for a gate mode the start did not (L4)
        if rule == "contract" and (a.cmd == "serve" or safety_mod.resolve_mode(getattr(a, "safety_gate", None)) != "off"):
            try:  # the only place that reads KAFKA_SRE_VERIFIER_URL; a non-loopback address stops the run before any model call
                from . import verifier_client
                a.safety_verifier_obj = verifier_client.from_env(os.environ)
            except ValueError as e:
                print(f"error: {e}", file=sys.stderr)
                return 2
            gate_kw["verifier"] = a.safety_verifier_obj
    try:  # M9-1: the gate fails closed on its own data, before anything slow is loaded
        # None is the default mode, annotate. block and off are explicit options.
        a.safety_gate_obj = safety_mod.SafetyGate.for_mode(getattr(a, "safety_gate", None), **gate_kw)
    except safety_mod.SafetyGateError as e:
        print(f"error: {e}", file=sys.stderr)
        return 2
    checker = None
    if a.check:  # before anything slow is loaded
        try:
            checker = service.AnswerChecker(a.catalogues)
        except service.CatalogueError as e:
            print(f"error: {e}", file=sys.stderr)
            return 2
    a.thorough_profile = thorough_profile(a)
    a.thorough_checker = None
    if a.thorough_profile is not None:  # EXPERIMENTAL: the checking pass needs the catalogues
        try:
            a.thorough_checker = checker or service.AnswerChecker(a.catalogues)
        except service.CatalogueError as e:
            print(f"error: {e}", file=sys.stderr)
            return 2
    a.lookup_kb = None
    if getattr(a, "lookup_cards", False):  # EXPERIMENTAL: the lookup needs the catalogues; loaded once (hash checked)
        try:
            from .kb_lookup import CatalogueHashError, KbLookup
            ck = checker or a.thorough_checker or service.AnswerChecker(a.catalogues)
            a.lookup_kb = KbLookup(ck.cats, ck.directory, verify=True)
        except (service.CatalogueError, CatalogueHashError) as e:
            print(f"error: {e}", file=sys.stderr)
            return 2
    a.kb_entries_obj = None
    if getattr(a, "kb_entries", False):  # EXPERIMENTAL: the entries index is loaded once, its hash checked against the record
        try:
            from .kb_entries import KbEntries, KbEntriesError
            a.kb_entries_obj = KbEntries.load(a.kb_entries_record)
        except KbEntriesError as e:
            print(f"error: {e}", file=sys.stderr)
            return 2
    if getattr(a, "kb_frames", None) is not None:  # EXPERIMENTAL (M9-2a): the frames take the entries' place; checked at load
        try:
            from .kb_entries import KbEntriesError
            from .kb_frames import KbFrames
            a.kb_entries_obj = KbFrames.load(a.kb_frames)
        except KbEntriesError as e:
            print(f"error: {e}", file=sys.stderr)
            return 2
    cfg = config.load()
    if a.cmd == "serve":
        return serve(a, cfg, checker)
    if not a.dry_run:  # a real run must be on the frozen index and prompts
        try:
            config.verify(cfg=cfg)
            profiles.verify_index(a.profile)
        except config.ConfigError as e:
            print(e, file=sys.stderr)
            return 1
    gen = make_generator(a)
    if a.cmd == "ask":
        try:
            run_one(a.question, gen, cfg, a, checker)
        except EmptyAnswerError as e:
            print(f"error: {e}", file=sys.stderr)
            return 2
        except ServerError as e:
            print(f"error: {e}", file=sys.stderr)
            return 1
        return 0
    try:  # chat
        while True:
            q = input("question> ").strip()
            if q in ("", "exit", "quit"):
                if q:
                    break
                continue
            try:
                run_one(q, gen, cfg, a, checker)
            except (EmptyAnswerError, ServerError) as e:
                print(f"error: {e}", file=sys.stderr)
    except (EOFError, KeyboardInterrupt):
        print()
    return 0


if __name__ == "__main__":
    sys.exit(main())
