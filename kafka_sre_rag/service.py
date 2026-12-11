"""python -m kafka_sre_rag serve: one process that keeps the index, the BM25 structures and the reranker loaded and
answers OpenAI-style chat requests on the loopback interface. Standard library only (http.server).

Every request is retrieved and answered on its own, as `chat` does: no conversation history is sent to the model.
The steps are those of evalhooks.run_item() (expansion -> retrieval -> answer); prompts and retrieval settings are
the frozen ones. One request at a time reaches the model (a lock); the others wait."""
import contextlib
import ipaddress
import json
import threading
import time
import uuid
from pathlib import Path
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from . import config, evalhooks, pipeline, profiles, revise as revise_mod
from .generators import EmptyAnswerError, ServerError, ThinkFilter

MODEL_DEFAULT = "kafka-sre"
MODEL_STRICT = "kafka-sre-strict"
MODELS = (MODEL_DEFAULT, MODEL_STRICT)
HISTORY_NOTE = "not sent: each request is retrieved and answered on its own (only the last user message is used)"


class CatalogueError(RuntimeError):
    """--check was asked for and the catalogues are not there (the message is one line)."""


def catalogue_error(directory):
    return CatalogueError(f"the answer check needs the catalogues in {directory} (CATALOGUES.json is missing); "
                          f"build them with: {config.BUILD_CATALOGUES_HINT}")


class AnswerChecker:
    """The answer checker (checker.py) with its catalogues loaded once. check() never touches the answer: it
    returns a separate note and the structured findings."""

    def __init__(self, directory=None):
        from . import catalogue
        from .checker import Checker
        self.directory = Path(directory) if directory else config.DEFAULT_CATALOGUES
        if not self.directory.is_dir() or not (self.directory / catalogue.MANIFEST_NAME).is_file():
            raise catalogue_error(self.directory)
        t = time.monotonic()
        self.cats = catalogue.Catalogues.load(self.directory)
        self.checker = Checker(self.cats)
        self.catalogue_hash = catalogue.manifest_for(self.directory)["catalogue_hash"]
        self.load_seconds = time.monotonic() - t

    def check(self, text, chunks):
        """chunks: the retrieved chunk dicts the answer was written from (their text is the excerpts)."""
        from . import checker as ck
        excerpts = [c["text"] for c in chunks if c.get("text")]
        self.checker._unchecked_now = {}
        res = self.checker.check(text, excerpts)
        res.unchecked_kinds = dict(self.checker._unchecked_now)
        res.catalogue_hash = self.catalogue_hash
        n = ck.checked_count(res)
        note = ck.render_note(res)
        if not note:
            note = (f"Names in the answer were confirmed against the catalogues ({n} checked, none contradicted)."
                    if n else "No names in the answer that the catalogues cover (0 checked).")
        d = res.to_dict()
        d.pop("items")
        d.update({"enabled": True, "checked": n, "excerpts": len(excerpts), "note": note})
        return d


@contextlib.contextmanager
def capture_chunks():
    """Collect the chunk dicts that retrieval.select() returns while the block runs (pipeline.ask() returns
    sources without text). Nothing is changed for the caller."""
    from . import retrieval
    seen, real = [], retrieval.select

    def capture(*a, **kw):
        chunks = real(*a, **kw)
        seen.append(chunks)
        return chunks
    retrieval.select = capture
    try:
        yield seen
    finally:
        retrieval.select = real


def is_loopback_bind(host):
    h = (host or "").strip("[]").lower()
    if h == "localhost":
        return True
    try:
        return ipaddress.ip_address(h).is_loopback
    except ValueError:
        return False


class BadRequest(ValueError):
    pass


def parse_request(body, default_mode):
    """-> (question, mode, k, stream). The question is the last user message."""
    if not isinstance(body, dict):
        raise BadRequest("the request body must be a JSON object")
    msgs = body.get("messages")
    if not isinstance(msgs, list) or not msgs:
        raise BadRequest("messages must be a non-empty list")
    question = None
    for m in reversed(msgs):
        if isinstance(m, dict) and m.get("role") == "user":
            c = m.get("content")
            if isinstance(c, list):  # content parts: join the text parts
                c = "".join(p.get("text", "") for p in c if isinstance(p, dict) and p.get("type") == "text")
            if isinstance(c, str) and c.strip():
                question = c.strip()
            break
    if not question:
        raise BadRequest("the last user message must contain text")
    mode = default_mode
    model = body.get("model")
    if isinstance(model, str) and model:
        mode = "strict" if model == MODEL_STRICT else ("default" if model == MODEL_DEFAULT else default_mode)
    if "mode" in body:
        mode = body["mode"]
        if mode not in ("default", "strict"):
            raise BadRequest("mode must be 'default' or 'strict'")
    k = body.get("k", "k6")
    if k not in ("k6", "k3"):
        raise BadRequest("k must be 'k6' or 'k3'")
    return question, mode, k, bool(body.get("stream"))


def parse_check(body, default):
    """The per-request switch: a boolean field `check` in the request body; absent = `default` (None: the service default)."""
    if "check" not in body:
        return default
    v = body["check"]
    if not isinstance(v, bool):
        raise BadRequest("check must be true or false")
    return v


def parse_revise(body, default):
    """The per-request switch `revise` (R1 marks plus the R2 patch); absent = `default`. It implies the check."""
    if "revise" not in body:
        return default
    v = body["revise"]
    if not isinstance(v, bool):
        raise BadRequest("revise must be true or false")
    if v and body.get("check") is False:
        raise BadRequest("revise needs the check (check must not be false)")
    return v


def parse_safety_gate(body, default):
    """M9-1: the per-request field `safety_gate`: "block", "annotate", "off", or false (off); absent = `default` (None: the
    service default)."""
    if "safety_gate" not in body:
        return default
    v = body["safety_gate"]
    if v is False:
        return "off"
    if isinstance(v, str) and v in ("block", "annotate", "off"):
        return v
    raise BadRequest('safety_gate must be "block", "annotate", "off" or false')


def note_chunks(note):
    """The note as the content pieces of a streamed answer: a blank line, then one piece per line."""
    lines = note.split("\n")
    return ["\n\n" + lines[0]] + ["\n" + l for l in lines[1:]]


class _Tee:
    """Wraps the generator for one request. evalhooks.run_item() calls chat() twice (search terms, answer) and
    passes no on_token; the second call gets the streaming callback here. Nothing else is changed. M9-1: with the safety
    gate on, a third call (the gate's one retry) is streamed the same way; without the gate there is no third call."""

    def __init__(self, gen, on_text):
        self.gen, self.on_text, self.n = gen, on_text, 0
        self.identity = getattr(gen, "identity", None)
        self.backend = getattr(gen, "backend", None)

    def chat(self, messages, max_tokens, on_token=None):
        self.n += 1
        if self.n >= 2 and self.on_text is not None:
            flt = ThinkFilter()
            res = self.gen.chat(messages, max_tokens, lambda p: self.on_text(flt.feed(p)))
            self.on_text(flt.finish())
            return res
        return self.gen.chat(messages, max_tokens, None)


class _Locked:
    """The model behind the service lock, for the revise call (it comes after the answer's own lock block)."""

    def __init__(self, gen, lock):
        self.gen, self.lock = gen, lock

    def chat(self, messages, max_tokens, on_token=None):
        with self.lock:
            return self.gen.chat(messages, max_tokens, on_token)


class Service:
    def __init__(self, gen, cfg=None, *, mode="default", k="k6", rerank=True, max_tokens=None, verified=None,
                 check=False, catalogues=None, checker=None, profile="frozen", revise=False, kb_entries=None,
                 lookup_kb=None, safety_gate=None, safety_retry_rule=None, safety_verifier=None, label=None,
                 header_prompt=False, header_bm25=False, header_rerank=False, causal=False):
        profiles.check(profile)
        # --config M9 (labels.py): the label's definition, or None (nothing below changes: no new key in any response)
        self.label, self.label_kw = label, {}
        if label is not None:
            from . import labels  # lazy: only --config M9 needs it
            self.label_kw = labels.run_kwargs(label, evalhooks.run_item)
        if kb_entries is not None and profile != "frozen":
            raise ValueError("the entries option composes with the frozen profile only (not measured with a candidate profile)")
        self.kb_entries = kb_entries  # EXPERIMENTAL (M7 I4): a kb_entries.KbEntries or None (the call stays as it was)
        self.lookup_kb = lookup_kb  # EXPERIMENTAL (M7 KA1): a kb_lookup.KbLookup or None (the call stays as it was)
        self.profile = profile
        self.gen, self.cfg = gen, cfg or config.load()
        self.revise_default = bool(revise)
        check = bool(check or revise)
        self.check_default, self.catalogues_dir, self._checker = bool(check), catalogues, checker
        if check:
            self.answer_checker()  # fail at start, not at the first request
        self.mode, self.k, self.rerank, self.max_tokens = mode, k, rerank, max_tokens
        self.header_prompt, self.header_bm25, self.header_rerank = bool(header_prompt), bool(header_bm25), bool(header_rerank)
        self.causal = bool(causal)
        self.verified = verified
        self.lock = threading.Lock()
        self.load_seconds = None
        # M9-1: the safety gate's default for requests that do not name one ("block", "annotate" or "off"; None = "off" for
        # this class, so that a direct caller is unchanged; `serve` passes the command line's mode, annotate by default)
        if safety_gate is None:
            self.safety_default = "off"
        else:
            from . import safety_gate as sg  # M9-1: imported lazily (the closed chains pin the modules their import trace reaches)
            self.safety_default = sg.resolve_mode(safety_gate)
        self._gates = {}
        self.safety_retry_rule, self.safety_verifier = None, None  # the contract retry rule is an option, off by default
        if safety_retry_rule is not None:
            from . import safety_gate as sg
            self.safety_retry_rule = sg.resolve_retry_rule(safety_retry_rule)
            self.safety_verifier = safety_verifier if self.safety_retry_rule == "contract" else None
        if self.safety_default != "off":
            self.safety_gate(self.safety_default)  # fail at start (SafetyGateError), not at the first request

    def safety_gate(self, mode):
        """The SafetyGate of a mode (loaded once), or None for off; raises safety_gate.SafetyGateError."""
        from . import safety_gate as sg
        mode = sg.resolve_mode(mode)
        if mode == "off":
            return None
        if mode not in self._gates:
            self._gates[mode] = sg.SafetyGate(mode) if self.safety_retry_rule is None else \
                sg.SafetyGate(mode, retry_rule=self.safety_retry_rule, verifier=self.safety_verifier)
        return self._gates[mode]

    def answer_checker(self):
        """The loaded AnswerChecker (loaded on first use); raises CatalogueError if the catalogues are missing."""
        if self._checker is None:
            self._checker = AnswerChecker(self.catalogues_dir)
        return self._checker

    def warm_up(self):
        """Load the index, the BM25 structures and the reranker (no model call). Returns the seconds taken."""
        from . import retrieval
        t = time.monotonic()
        warm = {} if self.profile == "frozen" else {"profile": self.profile}
        if self.label is not None:
            warm["index_path"] = self.label_kw["index_path"]
        # On switches only. A CLI flag that is off must not write False over a label switch that is on.
        warm.update(self._effective_switches())
        retrieval.select("warm up", "", k=self.k, rerank=self.rerank, **warm)
        self.load_seconds = time.monotonic() - t
        return self.load_seconds

    def health(self):
        ident = getattr(self.gen, "identity", None) or {}
        rr = self.cfg["retrieval"]["reranker"]
        extra = profiles.manifest_fields(self.profile)  # {} for frozen
        return {**extra, "status": "ok", "index_sha256": self.cfg["index"]["sha256"], "reranker_revision": rr["revision"],
                "backend": ident.get("backend"), "model": ident.get("model"), "adapter": ident.get("adapter"),
                "verify_passed": self.verified, "default_mode": self.mode,
                "load_seconds": self.load_seconds, "history": HISTORY_NOTE,
                "safety_gate": self._safety_gate_health(),
                **({} if self.label is None else {"label": self.label_health()})}

    def _safety_gate_health(self):
        """/healthz `safety_gate`. Always these keys: mode, retry_rule, actions_sha256, label, release, equals_release.
        mode and actions_sha256 are the values this object has always had. label is null when the service is not under
        --config M9. release is null when this tree was not installed, or the installed manifest has no safety_gate.
        equals_release is false when release is null."""
        from . import labels
        sha = (self._gates[self.safety_default].rules["actions_sha256"]
               if self.safety_default in self._gates else None)
        block = labels.release_block()
        rule = self.safety_retry_rule or labels.DEFAULT_RETRY_RULE
        if self.label is None:
            label = None
        else:
            mode, retry = labels.label_gate_pair(self.label)
            label = {"name": labels.NAME, "mode": mode, "retry_rule": retry}
        if block is None:
            release, equals = None, False
        else:
            release = {"mode": block.get("mode"), "retry_rule": block.get("retry_rule")}
            equals = (self.safety_default, rule) == (release["mode"], release["retry_rule"])
        return {"mode": self.safety_default, "retry_rule": rule, "actions_sha256": sha,
                "label": label, "release": release, "equals_release": equals}

    def _startup_lookup(self):
        """The catalogue hash the lookup object actually loaded, for labels.deviations at start.
        Lookup off: None, as before. A loaded catalogue carries catalogue_sha256; that value is what is compared
        with the label, so a different catalogue is a deviation. A stand-in with no such attribute keeps today's
        reading (the label's own hash)."""
        if self.lookup_kb is None:
            return None
        if hasattr(self.lookup_kb, "catalogue_sha256"):
            return {"catalogue_recorded_sha256": self.lookup_kb.catalogue_sha256}
        return {"catalogue_recorded_sha256": self.label["catalogue_hash"]}

    def _label_deviations(self, mode, k, safety_mode, lookup="start"):
        """labels.deviations for this service's settings and one request's mode, k and gate. lookup "start": the cards'
        catalogues are judged from the service's own lookup object (no answer yet)."""
        from . import labels
        if lookup == "start":
            lookup = self._startup_lookup()
        return labels.deviations(self.label, getattr(self.gen, "identity", None), getattr(self.gen, "extra_body", None), {
            "gate_mode": safety_mode, "retry_rule": self.safety_retry_rule, "mode": mode, "k": k, "profile": self.profile,
            "rerank": self.rerank, "max_tokens": self.max_tokens, "thorough": False,
            "index_path": self.label_kw.get("index_path"),
            "switches": self._label_switches(),
            "lookup": lookup, "kb": self.kb_entries})

    def _effective_switches(self):
        """Switches that are on, as keywords of retrieval.select. Off stays absent.
        The label's causal_planner true arrives as the keyword causal."""
        from . import labels
        switches = {s: v for s, v in self.label_kw.items() if s in labels.SWITCHES or s == "causal"}
        for name, on in (("header_prompt", self.header_prompt), ("header_bm25", self.header_bm25),
                         ("header_rerank", self.header_rerank), ("causal", self.causal)):
            if on:
                switches[name] = True
        return switches

    def _label_switches(self):
        """_effective_switches, with causal reported as causal_planner for labels.matches. Off stays absent."""
        sw = self._effective_switches()
        if "causal" not in sw:
            return sw
        return {("causal_planner" if k == "causal" else k): v for k, v in sw.items()}

    def _run_extra(self):
        """Keywords for run_item beyond the frozen call. Empty when no label and no header or causal option is on."""
        extra = {}
        if self.header_prompt or self.header_bm25 or self.header_rerank:
            extra.update(header_prompt=self.header_prompt, header_bm25=self.header_bm25,
                         header_rerank=self.header_rerank)
        if self.causal:  # off: the call stays exactly as it was
            extra["causal"] = True
        extra.update(self.label_kw)  # {} unless --config M9: the label's index and switches
        return extra

    def label_start_line(self):
        """--config M9, at start (design 2.4): "label: " and the line without the "changed" clause when the service's own
        settings are M9's, else the reasons."""
        from . import labels
        why = self._label_deviations(self.mode, self.k, self.safety_default)
        if why:
            return "label: not M9 (" + "; ".join(why) + ")"
        build = labels.build_name(self.label, (getattr(self.gen, "identity", None) or {}).get("model"))
        return "label: " + labels.line(build, defn=self.label)

    def label_health(self):
        """/healthz's `label` under --config M9: the name, the definition's sha256 and the line without "changed"; null when
        the service's own settings are not M9's."""
        from . import labels
        if self._label_deviations(self.mode, self.k, self.safety_default):
            return None
        build = labels.build_name(self.label, (getattr(self.gen, "identity", None) or {}).get("model"))
        return {"name": labels.NAME, "definition_sha256": labels.definition_sha256(),
                "line": labels.line(build, defn=self.label)}

    def answer(self, question, mode, k, on_text=None, check=None, revise=None, safety_gate=None):
        """Retrieve and answer one question, one at a time (the lock). Returns (text, extra) where extra is the
        dict that travels in the response's `kafka_sre` field. Without check, text is the model's answer, never
        changed. With check (R1) it is the answer with the evidence of each invented or wrong_use item written at its
        line, and extra["check"] holds the checker's findings and the note of the text shown (the caller decides where
        to show the note). With revise (R2, implies check) a patch that passed its re-check replaces the flagged lines;
        extra["revise"] is the record without its texts. With on_text and check the stream is gated (option c of
        decision O2): prose as it is written, each code fence held until its check and shown with its marks; text is
        then what was streamed, and extra["corrections"] is the block that follows the answer ("" if none).
        safety_gate (M9-1): "block", "annotate" or "off" for this request; None = the service default. With the gate on, the
        text is the gated text (safety_gate.py), the retry runs inside the same lock block, and extra["safety_gate"] holds
        the record; streamed, the gate sits between the model and FenceGate."""
        revise = self.revise_default if revise is None else revise
        check = (self.check_default if check is None else check) or revise
        checker = self.answer_checker() if check else None  # before the model is called
        sgate = self.safety_gate(self.safety_default if safety_gate is None else safety_gate)
        check_fn = None
        if checker is not None:
            from . import safety_gate as sg
            check_fn = sg.check_view(checker.check) if sgate is not None else checker.check
        from . import retrieval
        with self.lock:
            seen = []
            real_select = retrieval.select

            def capture(*a, **kw):  # run_item() returns only chunk ids; keep the chunks for the sources
                chunks = real_select(*a, **kw)
                seen.append(chunks)
                return chunks
            retrieval.select = capture
            gate = None
            if checker and on_text is not None:
                gate = revise_mod.FenceGate(on_text, check_fn, lambda: seen[0] if seen else [])
            sink = gate.feed if gate else on_text
            sstream = None
            if sgate is not None and on_text is not None:  # M9-1: model -> safety gate -> FenceGate -> client
                from . import safety_gate as sg
                sstream = sg.SafetyStreamGate(sgate, question, sink)
                sink = sstream.feed
            try:
                r = evalhooks.run_item(question, _Tee(self.gen, sink), self.cfg, k=k,
                                       mode=mode, rerank=self.rerank, max_tokens=self.max_tokens,
                                       profile=self.profile,
                                       **({} if self.lookup_kb is None else {"lookup_kb": self.lookup_kb}),
                                       **({} if self.kb_entries is None else {"kb_entries": self.kb_entries}),
                                       **({} if sgate is None else {"safety_gate": sgate, "safety_stream": sstream}),
                                       **self._run_extra())
            finally:
                retrieval.select = real_select
            if gate:
                gate.finish()
        chunks = seen[0] if seen else []
        if "kb_entries" in r:  # the entries that followed the frozen pack are sources (and checked) like the chunks
            chunks = list(chunks) + [self.kb_entries.item(i) for i in r["kb_entries"]["added"]]
        sources_extra = r.get("retry_sources") or []
        if "retry_chunks" in r:  # M9-1: the shown answer is the retry's; its pack is what it was written from
            check_chunks = r["retry_chunks"]
        else:
            check_chunks = chunks
        reasons = []
        if mode != "default":
            reasons.append(f"mode {mode}")
        if k != "k6":
            reasons.append(f"k {k}")
        if not pipeline.is_reference(self.gen, self.cfg):
            reasons.append("generator is not the reference model")
        if not self.rerank:
            reasons.append("no reranker")
        if self.profile != "frozen":
            reasons.append(profiles.unmeasured_reason(self.profile))
        if self.lookup_kb is not None:  # the order of pipeline.ask: the cards before the entries
            reasons.append(pipeline.LOOKUP_REASON)
        if self.kb_entries is not None:  # M9-2a: the frames (kb_frames.KbFrames) name their own reason
            reasons.append(getattr(self.kb_entries, "unmeasured_reason", pipeline.KB_ENTRIES_REASON))
        if self.header_prompt:
            reasons.append("m9 header prompt")
        if self.header_bm25:
            reasons.append("m9 header bm25")
        if self.header_rerank:
            reasons.append("m9 header rerank")
        if self.causal:
            reasons.append("m9 causal planner")
        if self.max_tokens is not None:
            reasons.append(f"max_tokens override {self.max_tokens}")
        sec = r["seconds"]
        extra = {"question": question, "mode": mode, "k": k, "history": HISTORY_NOTE,
                 "expansion": r["search_terms"], "chunk_ids": r["pack"],
                 "sources": [{"source": c["source"], "title": c["title"], "path": c["path"],
                              "bm25_rank": c.get("bm25_rank"), "ce_score": c.get("ce_score")} for c in chunks]
                 + sources_extra,
                 "timings": {"expand_s": sec["search_terms"], "retrieve_s": sec["retrieval"],
                             "answer_s": sec["answer"]},
                 "measured": not reasons, "unmeasured_reasons": reasons, "tokens": r["tokens"],
                 "truncated": r["truncated"]}
        extra.update(profiles.manifest_fields(self.profile))  # nothing added for frozen
        if "lookup" in r:
            extra["lookup_cards"] = r["lookup"]
        if "kb_entries" in r:
            extra["kb_entries"] = r["kb_entries"]
        if "safety_gate" in r:
            extra["safety_gate"] = r["safety_gate"]
            extra["timings"]["safety_s"] = sec.get("safety")
        if self.label is not None:  # --config M9: named M9 when nothing deviates; else its reasons come first
            from . import labels
            why = self._label_deviations(mode, k, sgate.mode if sgate is not None else "off", lookup=r.get("lookup"))
            if why:
                extra.update(measured=False, unmeasured_reasons=why + reasons)
            else:
                build = labels.build_name(self.label, (getattr(self.gen, "identity", None) or {}).get("model"))
                w66 = [f for f, on in (("--check", check), ("--revise", revise)) if on]
                extra.update(measured=True, unmeasured_reasons=[], measured_as=labels.NAME,
                             label_line=labels.line(build, streamed=on_text is not None, options=w66,
                                                    rec=r.get("safety_gate"), defn=self.label))
        if not checker:
            return r["text"], extra
        first = check_fn(r["text"], check_chunks)
        reviser = revise_mod.Reviser(check_fn, _Locked(self.gen, self.lock) if revise else None, self.max_tokens)
        spent = {"retry_used": True} if (sgate is not None and getattr(sgate, "retry_rule", None) == "contract"
                                         and (r.get("safety_gate") or {}).get("retried")) else {}  # the gate's one retry is spent
        if sgate is not None:  # rule contract only: the gate's decision may not allow a rewrite (None otherwise)
            from . import safety_gate as sg
            denied = sg.r2_denied(sgate, r.get("safety_gate"))
            if denied is not None:
                spent["retry_denied"] = denied
        rec = reviser.revise(r["text"], check_chunks, r2=revise, first=first,
                            gate_contract=(r.get("safety_gate") or {}).get("contract") if sgate is not None else None, **spent)
        accepted = rec["r2"]["status"] == "accepted"
        if accepted and sgate is not None:  # M9-1 (design 5.1): a patch that creates a blocked step is rejected
            from . import safety_gate as sg
            accepted = sg.apply_r2_rule(sgate, question, r["text"], rec, (r.get("safety_gate") or {}).get("contract"))
        extra["timings"]["revise_s"] = rec["timings"]["total_s"] - rec["timings"]["check_s"]
        if revise:
            extra["revise"] = revise_mod.public(rec)
        if gate:  # streamed: what the client got is prose as written and the fences with their marks
            extra["check"] = first
            extra["corrections"] = revise_mod.corrections_block(rec["patches"]) if accepted else ""
            return gate.text(), extra
        extra["check"] = rec["check_after"] if accepted else first
        return rec["final_text"], extra


def _error_body(message, kind):
    return {"error": {"message": message, "type": kind}}


def make_handler(svc, allow_non_local):
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"
        server_version = "kafka-sre-rag"

        def log_message(self, fmt, *args):  # one short line on stderr per request; never the question text
            import sys
            print(f"{self.address_string()} {fmt % args}", file=sys.stderr)

        def _host_ok(self):
            if allow_non_local:
                return True
            host = (self.headers.get("Host") or "").strip()
            host = host.rsplit("]", 1)[0].lstrip("[") if host.startswith("[") else host.rsplit(":", 1)[0]
            return is_loopback_bind(host)

        def _send_json(self, code, obj, extra_headers=None):
            data = json.dumps(obj, ensure_ascii=False).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.send_header("X-Kafka-Sre-History", "not-sent")
            for k, v in (extra_headers or {}).items():
                self.send_header(k, v)
            self.end_headers()
            self.wfile.write(data)

        def do_GET(self):
            if not self._host_ok():
                return self._send_json(403, _error_body("host not allowed", "forbidden"))
            if self.path == "/healthz":
                return self._send_json(200, svc.health())
            if self.path == "/v1/models":
                return self._send_json(200, {"object": "list", "data": [
                    {"id": m, "object": "model", "created": 0, "owned_by": "kafka-sre-rag"} for m in MODELS]})
            self._send_json(404, _error_body("not found", "not_found"))

        def do_POST(self):
            from .safety_gate import SafetyGateError  # M9-1: imported lazily, as above
            if not self._host_ok():
                return self._send_json(403, _error_body("host not allowed", "forbidden"))
            if self.path != "/v1/chat/completions":
                return self._send_json(404, _error_body("not found", "not_found"))
            try:
                n = int(self.headers.get("Content-Length") or 0)
                body = json.loads(self.rfile.read(n) or b"null")
                question, mode, k, stream = parse_request(body, svc.mode)
                check = parse_check(body, None)
                revise = parse_revise(body, None)
                sgate = parse_safety_gate(body, None)
            except (ValueError, UnicodeDecodeError) as e:  # BadRequest is a ValueError
                return self._send_json(400, _error_body(f"bad request: {e}", "invalid_request_error"))
            model = body.get("model") if isinstance(body.get("model"), str) and body.get("model") \
                else (MODEL_STRICT if mode == "strict" else MODEL_DEFAULT)
            rid, created = "chatcmpl-" + uuid.uuid4().hex[:24], int(time.time())
            if not stream:
                try:
                    text, extra = svc.answer(question, mode, k, check=check, revise=revise, safety_gate=sgate)
                except CatalogueError as e:
                    return self._send_json(400, _error_body(str(e), "catalogues_missing"))
                except SafetyGateError as e:
                    return self._send_json(500, _error_body(str(e), "safety_gate_unavailable"))
                except EmptyAnswerError as e:
                    return self._send_json(502, _error_body(str(e), "empty_answer"))
                except ServerError as e:
                    return self._send_json(502, _error_body(str(e), "model_server_error"))
                # the note is appended after a blank line, so a front end that knows nothing about it shows it
                shown = text + "\n\n" + extra["check"]["note"] if "check" in extra else text
                return self._send_json(200, {
                    "id": rid, "object": "chat.completion", "created": created, "model": model,
                    "choices": [{"index": 0, "message": {"role": "assistant", "content": shown},
                                 "finish_reason": "length" if extra["truncated"] else "stop"}],
                    "usage": {"completion_tokens": extra["tokens"]}, "kafka_sre": extra})
            self._stream(question, mode, k, model, rid, created, check, revise, sgate)

        def _chunk(self, rid, created, model, delta, finish=None, extra=None):
            d = {"id": rid, "object": "chat.completion.chunk", "created": created, "model": model,
                 "choices": [{"index": 0, "delta": delta, "finish_reason": finish}]}
            if extra is not None:
                d["kafka_sre"] = extra
            return d

        def _write_event(self, obj):
            data = obj if isinstance(obj, str) else json.dumps(obj, ensure_ascii=False)
            self.wfile.write(f"data: {data}\n\n".encode("utf-8"))
            self.wfile.flush()

        def _stream(self, question, mode, k, model, rid, created, check=None, revise=None, sgate=None):
            from .safety_gate import SafetyGateError  # M9-1: imported lazily, as above
            started = []

            def begin():  # headers go out with the first token, so an error before it is a plain HTTP error
                if started:
                    return
                started.append(1)
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.send_header("Cache-Control", "no-cache")
                self.send_header("X-Kafka-Sre-History", "not-sent")
                self.send_header("Connection", "close")
                self.end_headers()
                self.close_connection = True
                self._write_event(self._chunk(rid, created, model, {"role": "assistant", "content": ""}))

            def on_text(piece):
                if piece:
                    begin()
                    self._write_event(self._chunk(rid, created, model, {"content": piece}))
            try:
                text, extra = svc.answer(question, mode, k, on_text=on_text, check=check, revise=revise,
                                         safety_gate=sgate)
            except CatalogueError as e:  # raised before the model is called, so nothing was streamed
                return self._send_json(400, _error_body(str(e), "catalogues_missing"))
            except SafetyGateError as e:  # raised before the model is called, so nothing was streamed
                return self._send_json(500, _error_body(str(e), "safety_gate_unavailable"))
            except (EmptyAnswerError, ServerError) as e:
                kind = "empty_answer" if isinstance(e, EmptyAnswerError) else "model_server_error"
                if not started:
                    return self._send_json(502, _error_body(str(e), kind))
                self._write_event(_error_body(str(e), kind))
                return self._write_event("[DONE]")
            except (BrokenPipeError, ConnectionResetError):
                return
            try:
                begin()
                if "check" in extra:  # the last content chunks, before the end marker
                    for piece in note_chunks(extra["check"]["note"]) + (
                            note_chunks(extra["corrections"]) if extra.get("corrections") else []):
                        self._write_event(self._chunk(rid, created, model, {"content": piece}))
                self._write_event(self._chunk(rid, created, model, {},
                                              "length" if extra["truncated"] else "stop", extra))
                self._write_event("[DONE]")
            except (BrokenPipeError, ConnectionResetError):
                pass
    return Handler


def make_server(svc, host="127.0.0.1", port=8765, allow_non_local=False):
    """Bind the server. A non-loopback address is refused unless allow_non_local (nothing may leave the machine)."""
    if not is_loopback_bind(host):
        if not allow_non_local:
            raise ValueError(f"refusing to bind to {host!r}: the service answers on the loopback interface only. "
                             "Pass --allow-non-local to override (nothing is then protected by the machine boundary).")
    srv = ThreadingHTTPServer((host, port), make_handler(svc, allow_non_local))
    srv.daemon_threads = True
    return srv
