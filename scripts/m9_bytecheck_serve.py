#!/usr/bin/env python3
"""M9 serve byte check: what ``pipeline.ask`` sends against what ``service.Service.answer`` sends.

Retrieval, knowledge-base and gate settings come from ``kafka_sre_rag.labels.definition()`` (the filled label).
This check exercises header prompt on, lookup cards on, knowledge-base entries on, frames off, and the safety
gate annotate with the measured retry. Any other value of those fields exits 1 and names the field. Nothing is
retrieved and no model is loaded or called. The HTTP client is the stub in ``scripts/b42_bytecheck_serve.py``.

Each row is one of the 40 golden prompts in ``tests/golden/prompts_m9.json``. The pack is that row's k6 ids
from ``tests/golden/packs_k6_k3_40.json``, read from the M9 index the golden file names. Question strings come
from the packs file when it carries them, otherwise from the questions file the golden generator uses
(``work/v3/real_exp_base.jsonl``). Entries are on: ``merge`` is called and returns that recorded pack, so the
prompt stays the golden user message when lookup cards are off (no frame is loaded).

Compared, for a plain run and a streamed run, without cards: the expansion body and the answer body. The
answer body's user message must also equal that row's ``user_k6`` hash, and its system message the golden
``SYSTEM_PROMPT`` hash. A row the golden file records as skipped is anchored to that record (the same ids are
absent); neither side sends a request.

The same 40 rows are compared again with lookup cards, plain and streamed. Those rows have no golden hash.
Both sides receive one fixed recorded card per row, rendered by ``kb_lookup.answer_block`` as B42's (a2)
renders its recorded cards. The card is the anchor: ask and serve bytes are compared, and when those bytes
agree the answer must still carry that recorded block. Two wrong blocks that agree still fail.
``pipeline.ask`` takes ``lookup_cards`` and ``lookup_kb``. ``service.Service`` has no ``lookup_cards``
parameter; it takes the same object as ``lookup_kb``.

Annotate does not send its own model request (a retry runs only in mode block). If a run does make a third
request, that body is compared too (``plain.gate`` / ``stream.gate``).

Every captured request body, in every mode and row, with and without cards, must not contain a ``tools`` key.
A ``tools`` key fails with the row key and the field.

One line per row. A mismatch prints the row key and the field, never the prompt text, and the process exits
1. Success ends with one line::

    M9 serve bytecheck: 40 of 40 rows equal (plain and streamed); with cards 40 of 40; golden 40 of 40; tools key: none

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
# What this check can run and anchor. A label value outside this set is refused before any row.
EXERCISED = (
    ("retrieval.header_prompt", True),
    ("kb.lookup_cards", True),
    ("kb.entries.enabled", True),
    ("kb.frames.enabled", False),
    ("gate.mode", "annotate"),
    ("gate.retry_rule", "measured"),
)
PASS = ("M9 serve bytecheck: {ok} of {n} rows equal (plain and streamed); "
        "with cards {cards} of {n}; golden {golden} of {n}; tools key: none")
CARD_COUNTS = ("cards_found", "cards", "chars")


def load_generator():
    spec = importlib.util.spec_from_file_location(
        "make_golden_m9", ROOT / "tests/golden/make_golden_m9.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def pass_line(ok, cards, golden, n):
    return PASS.format(ok=ok, cards=cards, golden=golden, n=n)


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


class RecordedLookup:
    """One fixed card list, the stand-in for a KbLookup. ``cards`` ignores the question and the terms.

    ``kb_lookup.answer_block`` renders this list, as B42's (a2) renders the recorded cards. The check's
    recorded block is that rendering of ``recorded_card``, not whatever the two sides happened to send.
    """

    def __init__(self, cards):
        self._cards = list(cards)
        self.catalogue_sha256 = "0" * 64

    def cards(self, question, sources, terms=""):
        return list(self._cards)


def recorded_card(key, fact="aaaa"):
    """The recorded card for one row. ``fact`` is the anchor value; a different fact is a different card."""
    from kafka_sre_rag.kb_lookup import Card
    return Card(ident="bytecheck-%s" % key, kind="config_key", product="Kafka 4.3", pin="fixed",
                facts=(("anchor", fact),))


def render_recorded(key):
    """The block and the counts B42 anchors (cards_found, cards, chars) for this row's recorded card."""
    from kafka_sre_rag import kb_lookup
    text, info = kb_lookup.answer_block("recorded", "recorded", kb=RecordedLookup([recorded_card(key)]))
    return {"text": text, "cards_found": info["cards_found"], "cards": info["cards"], "chars": info["chars"]}


def _user_and_system(raw):
    """(user sha256, user length, system sha256) of one request body, or None when it is not that shape."""
    pair = _user_system_text(raw)
    if pair is None:
        return None
    user, system = pair
    return (hashlib.sha256(user.encode("utf-8")).hexdigest(), len(user),
            hashlib.sha256(system.encode("utf-8")).hexdigest())


def _user_system_text(raw):
    try:
        body = json.loads(raw)
        messages = body["messages"]
    except (ValueError, KeyError, TypeError, UnicodeDecodeError):
        return None
    users = [m.get("content") for m in messages if isinstance(m, dict) and m.get("role") == "user"]
    systems = [m.get("content") for m in messages if isinstance(m, dict) and m.get("role") == "system"]
    if len(users) != 1 or not isinstance(users[0], str) or len(systems) != 1 or not isinstance(systems[0], str):
        return None
    return users[0], systems[0]


def _has_tools(raw):
    try:
        body = json.loads(raw)
    except (ValueError, TypeError, UnicodeDecodeError):
        return False
    return isinstance(body, dict) and "tools" in body


def _call_names(n):
    if n == 2:
        return ("expand", "answer")
    if n == 3:
        return ("expand", "answer", "gate")
    return None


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
        names = _call_names(len(a))
        if len(a) != len(b) or names is None:
            fields.append("%s.calls" % mode)
            continue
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


def cards_fields(ask, serve, recorded, ask_info=None, serve_info=None):
    """With-cards differences. No golden hash: ask bytes against serve bytes, then the recorded block.

    When the answer bytes agree, the user message must still contain the recorded block and both sides'
    counts must be the recorded counts. Two wrong blocks that agree are ``cards.<mode>.anchor``.
    """
    fields = []
    marker = "\n\n" + recorded["text"] + "\n\nQuestion: "
    ask_info = ask_info or {}
    serve_info = serve_info or {}
    for mode in MODES:
        a, b = ask.get(mode), serve.get(mode)
        if not isinstance(a, list) or not isinstance(b, list):
            fields.append("cards.%s.calls" % mode)
            continue
        names = _call_names(len(a))
        if len(a) != len(b) or names is None:
            fields.append("cards.%s.calls" % mode)
            continue
        differ = False
        for name, left, right in zip(names, a, b):
            if left != right:
                fields.append("cards.%s.%s" % (mode, name))
                differ = True
        if differ or len(a) < 2:
            continue
        text = _user_system_text(a[1])
        counts_ok = _counts_match(ask_info.get(mode), recorded) and _counts_match(serve_info.get(mode), recorded)
        if text is None or marker not in text[0] or not counts_ok:
            fields.append("cards.%s.anchor" % mode)
    return fields


def _counts_match(info, recorded):
    return isinstance(info, dict) and all(info.get(k) == recorded[k] for k in CARD_COUNTS)


def tools_fields(bodies, prefix):
    """``tools`` keys in one side's bodies. ``prefix`` is ``""`` or ``"cards."``."""
    fields = []
    if not isinstance(bodies, dict):
        return fields
    for mode in MODES:
        raws = bodies.get(mode)
        if not isinstance(raws, list):
            continue
        names = _call_names(len(raws))
        if names is None:
            for i, raw in enumerate(raws):
                if _has_tools(raw):
                    fields.append("%s%s.%d.tools" % (prefix, mode, i))
            continue
        for name, raw in zip(names, raws):
            if _has_tools(raw):
                fields.append("%s%s.%s.tools" % (prefix, mode, name))
    return fields


def capture(kind, question, chunks, cfg, stream, lookup=None, opts=None):
    """One ask or serve run. Returns (request bodies, gate mode, lookup info or None).

    ``lookup`` None: no cards. Otherwise that object is the recorded cards. ask passes ``lookup_cards`` and
    ``lookup_kb``; serve passes ``lookup_kb`` only.
    """
    from kafka_sre_rag import generators, pipeline, retrieval, service
    from kafka_sre_rag.safety_gate import SafetyGate

    if opts is None:
        opts = require_options(load_definition(None))
    requests = []
    gen = B42.stub_generator(generators, "terms", requests)
    entries = RecordedEntries() if opts["kb.entries.enabled"] else None
    on = (lambda _t: None) if stream else None
    saved = retrieval.select

    def select(*_a, **_kw):
        return [dict(c) for c in chunks]

    retrieval.select = select
    try:
        if kind == "ask":
            gate = SafetyGate(opts["gate.mode"], retry_rule=opts["gate.retry_rule"])
            kw = dict(header_prompt=opts["retrieval.header_prompt"], safety_gate=gate)
            if entries is not None:
                kw["kb_entries"] = entries
            if lookup is not None:
                kw["lookup_cards"] = True
                kw["lookup_kb"] = lookup
            ans = pipeline.ask(question, gen, cfg, k="k6", mode="default", on_token=on, rerank=True, **kw)
            mode = (ans.safety or {}).get("mode")
            info = ans.lookup
        else:
            kw = dict(header_prompt=opts["retrieval.header_prompt"], safety_gate=opts["gate.mode"],
                      safety_retry_rule=opts["gate.retry_rule"])
            if entries is not None:
                kw["kb_entries"] = entries
            if lookup is not None:
                kw["lookup_kb"] = lookup
            svc = service.Service(gen, cfg, mode="default", k="k6", rerank=True, **kw)
            _text, extra = svc.answer(question, "default", "k6", on_text=on)
            mode = (extra.get("safety_gate") or {}).get("mode")
            info = extra.get("lookup_cards")
            if extra.get("chunk_ids") != [c["id"] for c in chunks]:
                raise RuntimeError("pack")
    finally:
        retrieval.select = saved
    if entries is not None and not entries.called:
        raise RuntimeError("kb_entries")
    return requests, mode, info


def _blank():
    return {"fields": [], "equal": True, "cards": True, "golden": True, "tools": True}


def _add(out, field, *cats):
    out["fields"].append(field)
    for cat in cats:
        out[cat] = False


def _capture_side(kind, question, chunks, cfg, stream, lookup, opts, out, cats):
    """(bodies, info) or None when the side failed. A failure is recorded on ``out``."""
    try:
        bodies, gate_mode, info = capture(kind, question, chunks, cfg, stream, lookup=lookup, opts=opts)
    except RuntimeError as exc:
        if kind == "serve" and str(exc) == "pack":
            _add(out, "pack", *cats)
        elif kind == "serve" and str(exc) == "kb_entries":
            _add(out, "kb_entries", *cats)
        else:
            _add(out, "%s.error" % kind, *cats)
        return None
    except Exception:
        _add(out, "%s.error" % kind, *cats)
        return None
    if gate_mode != opts["gate.mode"]:
        _add(out, "gate.mode", *cats)
        return None
    return bodies, info


def run_row(row, cfg, system_sha, opts, lookup_for=None):
    """One row: without cards (golden anchor), with the recorded card, and the tools key.

    ``lookup_for(kind, key)`` replaces the recorded lookup for the with-cards runs. The recorded block stays
    the recorded card, so a lookup both sides share that is not that card still fails.
    """
    out = _blank()
    if row.get("skipped"):
        if not row.get("skip_ok"):
            _add(out, "golden.skipped", "golden")
        return out
    recorded = render_recorded(row["key"])
    ask, serve = {}, {}
    ask_c, serve_c = {}, {}
    ask_info, serve_info = {}, {}
    for mode in MODES:
        stream = mode == "stream"
        got = _capture_side("ask", row["question"], row["chunks"], cfg, stream, None, opts, out,
                            ("equal", "cards", "golden"))
        if got is None:
            return _with_tools(out, ask, serve, ask_c, serve_c)
        ask[mode] = got[0]
        got = _capture_side("serve", row["question"], row["chunks"], cfg, stream, None, opts, out,
                            ("equal", "cards", "golden"))
        if got is None:
            return _with_tools(out, ask, serve, ask_c, serve_c)
        serve[mode] = got[0]
        for kind, dest, info_dest in (("ask", ask_c, ask_info), ("serve", serve_c, serve_info)):
            if lookup_for is None:
                lookup = RecordedLookup([recorded_card(row["key"])])
            else:
                lookup = lookup_for(kind, row["key"])
            got = _capture_side(kind, row["question"], row["chunks"], cfg, stream, lookup, opts, out, ("cards",))
            if got is None:
                dest[mode] = None
                break
            dest[mode] = got[0]
            info_dest[mode] = got[1]
    for field in row_fields(ask, serve, row.get("user_k6"), system_sha):
        _add(out, field, "golden" if "golden" in field else "equal")
    if all(isinstance(ask_c.get(m), list) and isinstance(serve_c.get(m), list) for m in MODES):
        for field in cards_fields(ask_c, serve_c, recorded, ask_info, serve_info):
            _add(out, field, "cards")
    return _with_tools(out, ask, serve, ask_c, serve_c)


def _with_tools(out, ask, serve, ask_c, serve_c):
    for prefix, sides in (("", (ask, serve)), ("cards.", (ask_c, serve_c))):
        for bodies in sides:
            for field in tools_fields(bodies, prefix):
                _add(out, field, "tools")
    return out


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


def load_definition(path):
    from kafka_sre_rag import labels
    try:
        return labels.definition(path)
    except labels.LabelError as exc:
        raise CheckError("M9 serve bytecheck: %s" % exc) from None


def label_values(defn):
    return {
        "retrieval.header_prompt": defn["retrieval"]["header_prompt"],
        "kb.lookup_cards": defn["kb"]["lookup_cards"],
        "kb.entries.enabled": defn["kb"]["entries"]["enabled"],
        "kb.frames.enabled": defn["kb"]["frames"]["enabled"],
        "gate.mode": defn["gate"]["mode"],
        "gate.retry_rule": defn["gate"]["retry_rule"],
    }


def option_problems(defn):
    """Dotted fields whose label value this check cannot exercise."""
    got = label_values(defn)
    return [name for name, want in EXERCISED if got[name] != want]


def require_options(defn):
    """The exercised settings, or CheckError naming each field that differs."""
    bad = option_problems(defn)
    if bad:
        word = "differs" if len(bad) == 1 else "differ"
        raise CheckError("M9 serve bytecheck: %s %s from what this check can exercise" % (", ".join(bad), word))
    return label_values(defn)


def heavy_loaded(already=()):
    """Heavy modules loaded now, ignoring names in ``already`` (a suite may have imported them earlier)."""
    skip = set(already)
    return sorted(m for m in HEAVY if m in sys.modules and m not in skip)


def report(rows, cfg, system_sha, opts, lookup_for=None):
    """(lines, equal count, cards count, golden count, tools clear)."""
    lines = []
    equal = cards = golden = 0
    tools_clear = True
    for row in rows:
        out = run_row(row, cfg, system_sha, opts, lookup_for=lookup_for)
        if out["fields"]:
            lines.extend("%s %s" % (row["key"], field) for field in out["fields"])
        else:
            lines.append("%s ok" % row["key"])
        if out["equal"]:
            equal += 1
        if out["cards"]:
            cards += 1
        if out["golden"]:
            golden += 1
        if not out["tools"]:
            tools_clear = False
    return lines, equal, cards, golden, tools_clear


def main(argv=None):
    G = load_generator()
    ap = argparse.ArgumentParser(description="M9 serve byte check (ask against serve, no model).")
    ap.add_argument("--golden", default=str(ROOT / "tests/golden/prompts_m9.json"))
    ap.add_argument("--packs", default=str(G.PACKS))
    ap.add_argument("--index", default=str(G.DEFAULT_INDEX))
    ap.add_argument("--questions", default=str(G.DEFAULT_QUESTIONS))
    ap.add_argument("--label", default=None, help="label record (default: the committed label M9)")
    args = ap.parse_args(argv)
    already = heavy_loaded()
    try:
        opts = require_options(load_definition(args.label))
        rows, system_sha = load_rows(args.golden, args.packs, args.index, args.questions)
    except CheckError as exc:
        print(exc)
        return 1
    from kafka_sre_rag import config
    lines, equal, cards, golden, tools_clear = report(rows, config.load(), system_sha, opts)
    print("\n".join(lines))
    heavy = heavy_loaded(already)
    if heavy:
        print("heavy %s" % ",".join(heavy))
        return 1
    n = len(rows)
    if equal == n and cards == n and golden == n and tools_clear and n == 40:
        print(pass_line(equal, cards, golden, n))
        return 0
    return 1


if __name__ == "__main__":
    sys.exit(main())
