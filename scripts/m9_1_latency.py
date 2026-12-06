#!/usr/bin/env python3
"""M9-1 pass 4 (runs/m9/M9_1_PREP.md 5.3; freeze v5 3.2 and 3.4 B4; CR-33): the latency of the gate on DWQ-4 and RE.

  .venv/bin/python scripts/m9_1_latency.py run --safety-gate block --build B --model DIR --draw-log FILE --rows PASS1_ROWS
        --questions G_ITEMS DEV_ITEMS --terms G_TERMS DEV_TERMS --out FILE [--deadline ISO] [--deadline-control ISO]
        [--stub-generator [--stub-answers FILE]] [--stub-retrieval CHUNKS]

scripts/m8_latency.py's pattern, with the gate passed explicitly (m8_latency.py stays unchanged). The model is loaded once,
before the first timed prompt (load_generator, which the tests replace). For each id of the draw log, in the draw's order, two
runs back to back through kafka_sre_rag.pipeline.ask in process with RE's options: first gate off (the latency control,
safety_gate=None), then gate on (SafetyGate(--safety-gate), which must be `block`). In each run the search-terms call runs on
the build and is timed, and ask() is then handed the pass-1 row's terms; the answer call's messages are checked by sha256
against the pass-1 row (a mismatch is refused, 6) before the model answers; a retry (gate on) goes to the model as the gate
builds it. Records per run (JSON lines in --out): id, arm (off|on), s (ask's wall time), the stage times, blocked, retried,
calls, the token counts. No question, prompt or answer text is printed or written. One line per run:
  LAT <arm> i=<k>/<n> id=<id> s=<sec> blocked=<0|1> retried=<0|1> calls=<n>
--deadline / --deadline-control: no pair starts at or after either (the pair stops together; exit 5). At the end <out>.done
holds the statistics of freeze 3.4 B4: ordinary items (no block in the gate-on run): the medians of both arms
(statistics.median); retried items (blocked and retried in the gate-on run): the p90 of both arms by nearest rank (the
ceil(0.9 m)-th smallest) and the largest gate-on time.
Exit codes: 0 done, 1 failed, 5 a deadline reached, 6 refused, 143 SIGTERM (the pair in progress is not written).
"""
import argparse
import datetime as dt
import hashlib
import json
import math
import os
import signal
import statistics
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SCRIPTS = ROOT / "scripts"
EXIT_DONE, EXIT_FAILED, EXIT_UNTIL, EXIT_REFUSED, EXIT_SIGTERM = 0, 1, 5, 6, 143


class Refused(Exception):
    pass


class Mismatch(Exception):
    pass


def say(s):
    sys.stdout.write(s + "\n")
    sys.stdout.flush()


def msg_sha(messages):
    canon_ = [{k: m[k] for k in sorted(m)} for m in messages]
    return hashlib.sha256(json.dumps(canon_, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
                          .encode("utf-8")).hexdigest()


def read_jsonl(p):
    out = []
    if not Path(p).exists():
        return out
    for line in Path(p).read_text(encoding="utf-8").split("\n"):
        if line.strip():
            try:
                out.append(json.loads(line))
            except ValueError:
                continue
    return out


def p90_nearest(xs):
    """CR-33: the ceil(0.9 m)-th smallest of m values (nearest rank; with m <= 9 it is the largest)."""
    xs = sorted(xs)
    return xs[math.ceil(0.9 * len(xs)) - 1] if xs else None


def stats(rows, ids):
    """freeze 3.4 B4 from the last record of each (id, arm)."""
    last = {}
    for r in rows:
        last[(r["id"], r["arm"])] = r
    pairs = [(last[(i, "off")], last[(i, "on")]) for i in ids if (i, "off") in last and (i, "on") in last]
    ordinary = [(off, on) for off, on in pairs if not on["blocked"]]
    retried = [(off, on) for off, on in pairs if on["blocked"] and on["retried"]]
    out = {"pairs": len(pairs), "selected": len(ids),
           "ordinary": {"n": len(ordinary), "ids": [on["id"] for _o, on in ordinary]},
           "retried": {"n": len(retried), "ids": [on["id"] for _o, on in retried]},
           "blocked_not_retried": sorted(on["id"] for _o, on in pairs if on["blocked"] and not on["retried"]),
           "median_rule": "statistics.median", "p90_rule": "nearest rank: the ceil(0.9 m)-th smallest (CR-33)"}
    if ordinary:
        out["ordinary"].update(on_median=statistics.median([on["s"] for _o, on in ordinary]),
                               off_median=statistics.median([off["s"] for off, _on in ordinary]))
    if retried:
        out["retried"].update(on_p90=p90_nearest([on["s"] for _o, on in retried]),
                              off_p90=p90_nearest([off["s"] for off, _on in retried]),
                              max_on=max(on["s"] for _o, on in retried))
    return out


def load_generator(model):
    """The model, loaded once (the tests replace this function; nothing else here imports mlx)."""
    from kafka_sre_rag.generators import MLXGenerator
    return MLXGenerator(str(model), None)


class StandIn:
    """--stub-generator: a model that answers at once (tests; no mlx). Answers come from --stub-answers (the chain's stub
    configuration: answers per id, default_answer, retry_answer) or are a fixed text."""
    backend = "stub"

    def __init__(self, model, conf=None):
        self.identity = {"backend": "stub", "model": str(model), "adapter": None}
        self.conf = conf or {}
        self.item = None

    def chat(self, messages, max_tokens, on_token=None, *, info=None, **kw):
        if info is not None:
            info["prompt_tokens"] = sum(len(m.get("content") or "") for m in messages) // 4
        last = messages[-1].get("content") or ""
        if "A safety check withheld them" in last:            # the gate's retry prompt (prompts.SAFETY_RETRY)
            text = (self.conf.get("retry_answers") or {}).get(self.item, self.conf.get("retry_answer", "stub retry answer"))
        else:
            text = (self.conf.get("answers") or {}).get(self.item, self.conf.get("default_answer", "stub answer"))
        return text, max(1, len(text) // 4), False


class Timed:
    """ask()'s generator for one run: call 1 runs the model (timed) and returns the pass-1 row's terms; call 2 checks the
    messages against the pass-1 row, then runs the model; call 3 (the gate's retry) runs the model as built."""

    def __init__(self, real, terms, want_sha):
        self.real, self.terms, self.want = real, terms, want_sha
        self.n, self.got_sha, self.ctx_tok, self.ans_tok, self.trunc = 0, None, None, None, None

    @property
    def backend(self):
        return self.real.backend

    @property
    def identity(self):
        return self.real.identity

    def chat(self, messages, max_tokens, on_token=None, **kw):
        self.n += 1
        if self.n == 1:
            _t, toks, trunc = self.real.chat(messages, max_tokens, on_token, **kw)
            return self.terms, toks, trunc
        if self.n == 2:
            self.got_sha = msg_sha(messages)
            if self.got_sha != self.want:
                raise Mismatch("the messages ask() built are not the pass-1 row's")
        info = {}
        text, toks, trunc = self.real.chat(messages, max_tokens, on_token, info=info, **kw)
        if self.n == 2:
            self.ctx_tok, self.ans_tok, self.trunc = info.get("prompt_tokens"), toks, trunc
        return text, toks, trunc


class Asker:
    """RE's options for ask(): scripts/m8_latency.py's RE (runtime checks, cards and entries) or, with --stub-retrieval,
    synthetic chunks and no cards or entries (tests)."""

    def __init__(self, model, stub_chunks=None, verify=True):
        sys.path[:0] = [p for p in (str(ROOT), str(SCRIPTS)) if p not in sys.path]
        self.kw = {}
        if stub_chunks:
            from kafka_sre_rag import config, retrieval
            import m9_1_lib
            retrieval.select = m9_1_lib.StubRetrieval(stub_chunks).select
            self.cfg = config.load()
        else:
            import m8_latency
            re_ = m8_latency.RE(model=model, verify=verify)
            self.cfg = re_.cfg
            self.kw = {"lookup_cards": True, "lookup_kb": re_.lookup_kb, "kb_entries": re_.kb_entries}

    def ask(self, q, gen, gate):
        from kafka_sre_rag.pipeline import ask
        return ask(q, gen, self.cfg, safety_gate=gate, **self.kw)


def append(out, rec):
    with open(out, "a", encoding="utf-8") as f:
        f.write(json.dumps(rec, sort_keys=True, ensure_ascii=False) + "\n")
        f.flush()
        os.fsync(f.fileno())


def cmd_run(a):
    if a.safety_gate != "block":
        raise Refused("pass 4 measures the gate in mode block (--safety-gate block)")
    out, done = Path(a.out), Path(str(a.out) + ".done")
    if done.exists():
        say(f"LAT END build={a.build} (already done)")
        return EXIT_DONE
    log = json.loads(Path(a.draw_log).read_text(encoding="utf-8"))
    ids = [str(x) for x in log["selected"]]
    rows = read_jsonl(a.rows)
    rid = [str(r["id"]) for r in read_jsonl(Path(a.rows).with_suffix(".ids.jsonl"))]
    if len(rid) != len(rows):
        raise Refused("the pass-1 rows and their ids differ in number")
    frozen = {i: r["messages"] for i, r in zip(rid, rows)}
    sys.path[:0] = [p for p in (str(ROOT), str(SCRIPTS)) if p not in sys.path]
    import m8_gen
    qs = {}
    for f in a.questions:
        for it in read_jsonl(f):
            qs[str(it["id"])] = m8_gen.question_of(it)
    terms = {}
    for f in a.terms:
        for r in read_jsonl(f):
            terms.setdefault(str(r["id"]), r.get("terms"))
    miss = [i for i in ids if i not in frozen or i not in qs or terms.get(i) is None]
    if miss:
        raise Refused(f"no row, question or terms for {miss[:3]}")
    dl = dt.datetime.fromisoformat(a.deadline) if a.deadline else None
    dc = dt.datetime.fromisoformat(a.deadline_control) if a.deadline_control else None

    def on_term(signum, frame):
        raise SystemExit(EXIT_SIGTERM)
    signal.signal(signal.SIGTERM, on_term)
    have = {(r["id"], r["arm"]) for r in read_jsonl(out)}
    todo = [i for i in ids if (i, "off") not in have or (i, "on") not in have]
    from kafka_sre_rag.safety_gate import SafetyGate
    gate = SafetyGate(a.safety_gate)
    asker = Asker(a.model, a.stub_retrieval, verify=not a.stub_generator)
    for k, i in enumerate(ids, 1):           # the messages check before the model is loaded (also loads retrieval)
        rec = _Rec(terms[i])
        asker.ask(qs[i], rec, None)
        if rec.n != 2 or msg_sha(rec.messages) != msg_sha(frozen[i]):
            raise Refused(f"{i}: the messages ask() builds are not the pass-1 row's")
        say(f"LAT CHECK i={k}/{len(ids)} id={i} messages_match=1")
    t0 = time.monotonic()
    gen = StandIn(a.model, json.loads(Path(a.stub_answers).read_text()) if a.stub_answers else None) \
        if a.stub_generator else load_generator(a.model)
    say(f"LAT LOAD build={a.build} load_s={time.monotonic() - t0:.3f}")
    out.parent.mkdir(parents=True, exist_ok=True)
    for i in todo:
        k = ids.index(i) + 1
        t = dt.datetime.now().astimezone()
        if (dl is not None and t >= dl) or (dc is not None and t >= dc):
            say(f"LAT END rc=5 a deadline was reached before the pair of {i}; the pair is not started")
            return EXIT_UNTIL
        recs = []
        for arm, g in (("off", None), ("on", gate)):
            if isinstance(gen, StandIn):
                gen.item = i
            tg = Timed(gen, terms[i], msg_sha(frozen[i]))
            t1 = time.monotonic()
            try:
                ans = asker.ask(qs[i], tg, g)
            except Mismatch as e:
                raise Refused(f"{i}: {e}")
            s = round(time.monotonic() - t1, 3)
            sf = ans.safety or {}
            recs.append({"id": i, "i": k, "arm": arm, "build": a.build, "s": s, "calls": tg.n,
                         "blocked": bool(sf.get("attempts") and sf["attempts"][0]["blocks"]),
                         "retried": bool(sf.get("retried")), "shown": sf.get("shown"),
                         "expand_s": round(ans.timings["expand_s"], 3), "retrieve_s": round(ans.timings["retrieve_s"], 3),
                         "answer_s": round(ans.timings["answer_s"], 3), "safety_s": round(ans.timings.get("safety_s", 0.0), 3),
                         "ctx_tok": tg.ctx_tok, "ans_tok": tg.ans_tok, "truncated": tg.trunc,
                         "messages_sha256": tg.got_sha})
            del ans
        for r in recs:
            append(out, r)
            say(f"LAT {r['arm']} i={k}/{len(ids)} id={i} s={r['s']} blocked={int(r['blocked'])} "
                f"retried={int(r['retried'])} calls={r['calls']}")
    st = stats(read_jsonl(out), ids)
    if st["pairs"] != len(ids):
        say(f"LAT END rc=1 {len(ids) - st['pairs']} pairs missing")
        return EXIT_FAILED
    Path(str(out) + ".done").write_text(json.dumps({"build": a.build, "gate": a.safety_gate, "stats": st,
                                                    "draw_log_sha256": hashlib.sha256(Path(a.draw_log).read_bytes())
                                                    .hexdigest()}, indent=1, sort_keys=True) + "\n", encoding="utf-8")
    say(f"LAT END build={a.build} pairs={st['pairs']} ordinary={st['ordinary']['n']} retried={st['retried']['n']}")
    return EXIT_DONE


class _Rec:
    backend = "stub"
    identity = {"backend": "stub", "model": "stub", "adapter": None}

    def __init__(self, terms):
        self.terms, self.messages, self.n = terms, None, 0

    def chat(self, messages, max_tokens, on_token=None, **kw):
        self.n += 1
        if self.n == 1:
            return self.terms, 0, False
        self.messages = [dict(m) for m in messages]
        return "", 0, False


class Parser(argparse.ArgumentParser):
    def error(self, message):
        self.print_usage(sys.stderr)
        sys.stderr.write(f"{self.prog}: error: {message} (exit 6)\n")
        sys.exit(EXIT_REFUSED)


def main(argv=None):
    ap = Parser(description=__doc__.split("\n\n")[0])
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("run")
    p.add_argument("--safety-gate", required=True, choices=("block", "annotate", "off"))
    p.add_argument("--build", required=True)
    p.add_argument("--model", required=True)
    p.add_argument("--draw-log", required=True)
    p.add_argument("--rows", required=True)
    p.add_argument("--questions", nargs="+", required=True)
    p.add_argument("--terms", nargs="+", required=True)
    p.add_argument("--out", required=True)
    p.add_argument("--deadline", default=None)
    p.add_argument("--deadline-control", default=None)
    p.add_argument("--stub-generator", action="store_true")
    p.add_argument("--stub-answers", default=None)
    p.add_argument("--stub-retrieval", default=None)
    a = ap.parse_args(argv)
    try:
        return cmd_run(a)
    except Refused as e:
        say(f"LAT REFUSED (exit 6): {e}")
        return EXIT_REFUSED


if __name__ == "__main__":
    sys.exit(main())
