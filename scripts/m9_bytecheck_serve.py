#!/usr/bin/env python3
"""M9 serve byte check: what ``pipeline.ask`` sends against what ``service.Service.answer`` sends.

The frozen M9 options are fixed here, even when ``kafka_sre_rag/label_m9.json`` is still unfilled:
header prompt on, knowledge-base entries on, frames off, safety gate annotate. Nothing is retrieved
and no model is loaded or called. The HTTP client is the stub in ``scripts/b42_bytecheck_serve.py``.

Each row is one of the 40 golden prompts in ``tests/golden/prompts_m9.json``. The pack is that row's
k6 ids from ``tests/golden/packs_k6_k3_40.json``, read from the M9 index the golden file names.
Question strings come from the packs file when it carries them, otherwise from the questions file
the golden generator uses (``work/v3/real_exp_base.jsonl``). Entries are on: ``merge`` is called and
returns that recorded pack, so the prompt stays the golden user message (no frame is loaded).

Compared, for a plain run and a streamed run: the expansion body and the answer body. The answer
body's user message must also equal that row's ``user_k6`` hash, and its system message the golden
``SYSTEM_PROMPT`` hash. A row the golden file records as skipped is anchored to that record (the
same ids are absent); neither side sends a request.

Annotate does not send its own model request (a retry runs only in mode block). If a run does make
a third request, that body is compared too (``plain.gate`` / ``stream.gate``).

One line per row. A mismatch prints the row key and the field, never the prompt text, and the
process exits 1. Success ends with one line, for example::

    M9 serve bytecheck: 40 of 40 rows equal (plain and streamed); golden 40 of 40

  .venv/bin/python scripts/m9_bytecheck_serve.py
"""
import argparse
import hashlib
import importlib.util
import json
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(ROOT))

import b42_bytecheck_serve as B42  # noqa: E402

HEAVY = ("torch", "sentence_transformers", "mlx", "mlx_lm", "transformers")
MODES = ("plain", "stream")
PASS = "M9 serve bytecheck: {ok} of {n} rows equal (plain and streamed); golden {golden} of {n}"


def load_generator():
    spec = importlib.util.spec_from_file_location(
        "make_golden_m9", ROOT / "tests/golden/make_golden_m9.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def pass_line(ok, golden, n):
    return PASS.format(ok=ok, golden=golden, n=n)


class RecordedEntries:
    """Entries on, frames off. ``merge`` is called and returns the recorded pack unchanged."""

    def __init__(self):
        self.called = False

    def merge(self, frozen, question, expansion=None, rerank=True, **kw):
        from kafka_sre_rag import prompts
        self.called = True
        pack = list(frozen)
        info = {"added": [], "skipped": {}, "candidates": 0,
                "pack_chars": len(prompts.pack_text(pack)), "seconds": 0.0}
        return pack, info


def _user_and_system(raw):
    """(user sha256, user length, system sha256) of one request body, or None when it is not that shape."""
    try:
        body = json.loads(raw)
        messages = body["messages"]
    except (ValueError, KeyError, TypeError, UnicodeDecodeError):
        return None
    users = [m.get("content") for m in messages if isinstance(m, dict) and m.get("role") == "user"]
    systems = [m.get("content") for m in messages if isinstance(m, dict) and m.get("role") == "system"]
    if len(users) != 1 or not isinstance(users[0], str) or len(systems) != 1 or not isinstance(systems[0], str):
        return None
    user, system = users[0], systems[0]
    return (hashlib.sha256(user.encode("utf-8")).hexdigest(), len(user),
            hashlib.sha256(system.encode("utf-8")).hexdigest())


def row_fields(ask, serve, user_k6, system_sha):
    """Field names that differ. ``ask`` and ``serve`` map ``plain``/``stream`` to a list of raw request bodies.

    A one-byte change in a body changes its hash and is named here. Nothing in the return value is prompt text.
    """
    fields = []
    for mode in MODES:
        a, b = ask.get(mode), serve.get(mode)
        if not isinstance(a, list) or not isinstance(b, list):
            fields.append("%s.calls" % mode)
            continue
        if len(a) != len(b) or len(a) not in (2, 3):
            fields.append("%s.calls" % mode)
            continue
        names = ("expand", "answer") if len(a) == 2 else ("expand", "answer", "gate")
        for name, left, right in zip(names, a, b):
            if left != right:
                fields.append("%s.%s" % (mode, name))
        if len(a) >= 2 and a[1] == b[1]:
            parsed = _user_and_system(a[1])
            if parsed is None:
                fields.append("%s.golden.user_k6" % mode)
            else:
                sha, length, system = parsed
                if user_k6 is None or sha != user_k6.get("sha256") or length != user_k6.get("len"):
                    fields.append("%s.golden.user_k6" % mode)
                elif system != system_sha:
                    fields.append("%s.golden.system" % mode)
    return fields


def capture(kind, question, chunks, cfg, stream):
    """One ask or serve run. Returns (request bodies, gate mode, entries merge was called)."""
    from kafka_sre_rag import generators, pipeline, retrieval, service
    from kafka_sre_rag.safety_gate import SafetyGate

    requests = []
    gen = B42.stub_generator(generators, "terms", requests)
    entries = RecordedEntries()
    on = (lambda _t: None) if stream else None
    saved = retrieval.select

    def select(*_a, **_kw):
        return [dict(c) for c in chunks]

    retrieval.select = select
    try:
        if kind == "ask":
            gate = SafetyGate("annotate")
            ans = pipeline.ask(question, gen, cfg, k="k6", mode="default", on_token=on, rerank=True,
                               header_prompt=True, kb_entries=entries, safety_gate=gate)
            mode = (ans.safety or {}).get("mode")
        else:
            svc = service.Service(gen, cfg, mode="default", k="k6", rerank=True,
                                  header_prompt=True, kb_entries=entries, safety_gate="annotate")
            _text, extra = svc.answer(question, "default", "k6", on_text=on)
            mode = (extra.get("safety_gate") or {}).get("mode")
            if extra.get("chunk_ids") != [c["id"] for c in chunks]:
                raise RuntimeError("pack")
    finally:
        retrieval.select = saved
    if not entries.called:
        raise RuntimeError("kb_entries")
    return requests, mode


def run_row(row, cfg, system_sha):
    """Field names for one row. A skipped golden row has no request. Errors name the side, not the message."""
    if row.get("skipped"):
        return [] if row.get("skip_ok") else ["golden.skipped"]
    ask, serve = {}, {}
    for mode in MODES:
        stream = mode == "stream"
        try:
            bodies, gate_mode = capture("ask", row["question"], row["chunks"], cfg, stream)
        except Exception:
            return ["ask.error"]
        if gate_mode != "annotate":
            return ["gate.mode"]
        ask[mode] = bodies
        try:
            bodies, gate_mode = capture("serve", row["question"], row["chunks"], cfg, stream)
        except RuntimeError as exc:
            if str(exc) == "pack":
                return ["pack"]
            if str(exc) == "kb_entries":
                return ["kb_entries"]
            return ["serve.error"]
        except Exception:
            return ["serve.error"]
        if gate_mode != "annotate":
            return ["gate.mode"]
        serve[mode] = bodies
    return row_fields(ask, serve, row.get("user_k6"), system_sha)


def _rel(path):
    path = Path(path)
    try:
        return str(path.resolve().relative_to(ROOT))
    except ValueError:
        return path.name


class CheckError(Exception):
    """The check cannot run. The message is safe to print: no prompt text and no home path."""


def load_rows(golden_path, packs_path, index_path, questions_path):
    """(rows, system sha256) from the golden file. Refuses with a short message; no prompt text, no home path."""
    G = load_generator()
    golden_path = Path(golden_path)
    if not golden_path.is_file():
        raise CheckError("M9 serve bytecheck: %s absent" % _rel(golden_path))
    golden = json.loads(golden_path.read_text(encoding="utf-8"))
    system = golden.get("constants", {}).get("SYSTEM_PROMPT", {}).get("sha256")
    questions = golden.get("questions")
    if not isinstance(questions, dict) or set(questions) != {str(i) for i in range(1, 41)} or not system:
        raise CheckError("M9 serve bytecheck: golden file is not the 40 M9 prompts")
    reason = G.questions_skip_reason(index_path, golden.get("index", {}).get("sha256"))
    if reason:
        raise CheckError("M9 serve bytecheck: %s" % (
            "%s absent" % _rel(index_path) if "absent" in reason else "index sha256 does not match the golden file"))
    try:
        by_id, _n, _digest = G.load_index(index_path)
        pack_rows = G.read_packs(packs_path)
        if len(pack_rows) != 40:
            raise G.Refuse("packs")
        texts = G.load_question_texts(pack_rows, questions_path)
        rows = []
        for i, (pack, question) in enumerate(zip(pack_rows, texts), 1):
            key = str(i)
            got = questions[key]
            missing = G.k6_missing(by_id, pack["k6"])
            if "skipped" in got or missing:
                skip_ok = (got.get("skipped") == "k6 ids not in this index" and got.get("missing") == missing
                           and missing > 0)
                rows.append({"key": key, "skipped": True, "skip_ok": skip_ok})
                continue
            chunks = G.chunks_for(by_id, pack["k6"])
            rows.append({"key": key, "skipped": False, "question": question, "chunks": chunks,
                         "user_k6": got.get("user_k6")})
    except G.Refuse:
        raise CheckError("M9 serve bytecheck: packs or questions do not match the golden file")
    return rows, system


def heavy_loaded(already=()):
    """Heavy modules loaded now, ignoring names in ``already`` (a suite may have imported them earlier)."""
    skip = set(already)
    return sorted(m for m in HEAVY if m in sys.modules and m not in skip)


def report(rows, cfg, system_sha):
    """(lines, ok_count, golden_count)."""
    lines = []
    ok = golden = 0
    for row in rows:
        fields = run_row(row, cfg, system_sha)
        if fields:
            lines.extend("%s %s" % (row["key"], field) for field in fields)
        else:
            lines.append("%s ok" % row["key"])
            ok += 1
            golden += 1
    return lines, ok, golden


def main(argv=None):
    G = load_generator()
    ap = argparse.ArgumentParser(description="M9 serve byte check (ask against serve, no model).")
    ap.add_argument("--golden", default=str(ROOT / "tests/golden/prompts_m9.json"))
    ap.add_argument("--packs", default=str(G.PACKS))
    ap.add_argument("--index", default=str(G.DEFAULT_INDEX))
    ap.add_argument("--questions", default=str(G.DEFAULT_QUESTIONS))
    args = ap.parse_args(argv)
    already = heavy_loaded()
    try:
        rows, system_sha = load_rows(args.golden, args.packs, args.index, args.questions)
    except CheckError as exc:
        print(exc)
        return 1
    from kafka_sre_rag import config
    lines, ok, golden = report(rows, config.load(), system_sha)
    print("\n".join(lines))
    heavy = heavy_loaded(already)
    if heavy:
        print("heavy %s" % ",".join(heavy))
        return 1
    n = len(rows)
    if ok == n and golden == n and n == 40:
        print(pass_line(ok, golden, n))
        return 0
    return 1


if __name__ == "__main__":
    sys.exit(main())
