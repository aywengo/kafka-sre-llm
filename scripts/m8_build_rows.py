#!/usr/bin/env python
"""M8 (KAF-5) training-row builder: rows whose system and user messages are exactly what RE sends.

RE = `ask --backend openai --model gemma-4-31b-it-4bit --extra-body '{"chat_template_kwargs": {"enable_thinking": false}}'
--lookup-cards --kb-entries` (eval/m7/release_test/configs.json, key RE).

How the messages are built: by calling kafka_sre_rag.pipeline.ask(), the function `ask` itself calls, with RE's options
(lookup_cards=True, lookup_kb as __main__ loads it, kb_entries=KbEntries.load(), frozen profile, k6, default mode, reranker
on). The generator handed to ask() is a recorder, not a model: its first chat() call (the search-terms call,
prompts.expand_messages) returns the recorded terms; its second call (the answer call) stores the messages ask() built
and returns an empty answer. So retrieval, pack, lookup cards and the entries merge are the runtime's own code and no
prompt text is copied here.

Search terms. In RE the terms come from pipeline.ask(): `exp, _, _ = gen.chat(prompts.expand_messages(question), ...)`,
a call to the answering model (Gemma). `ask --dry-run` does NOT call the server: its StubGenerator
(kafka_sre_rag/__main__.py) returns the fixed string DRY_EXPANSION for that call. This script never makes the call either:
  --terms-file FILE   JSONL {id, terms}: terms recorded per id (what the model's expansion call returned);
  --no-terms          empty terms (the expansion is "").
Exactly one of the two is needed. The reranker (BAAI/bge-reranker-v2-m3, CPU) is part of the retrieval path and is loaded
as `ask` loads it; no language-model weights and no server request are involved.

Output: {"messages": [system, user, assistant]} per row (the trainer's chat format), plus <out>.ids.jsonl ({id} per row).
Answers are kept apart: --answers-file JSONL {id, answer}. Without it, nothing is written unless --prompts-only, which writes
{"messages": [system, user]} rows.

Keep-out: a question whose normalised text equals a question of an open eval file is dropped (counted, id printed, never
written). Only the `question` key of the question files and items.jsonl of eval/ is read; eval/hidden, eval/m6/h6, *.enc,
rubrics, results and answers are never opened. The full overlap checker is B98's task; this is the simple check.

--withhold (H-24, the abstention pairs, B92 section 6): the user message is built without each question's seed chunk
(`seed_chunk_id` of the question record) and without the fact entries that quote it. The chunk goes out of the ranking as
build_packs_v3.plan_pack does it (with the near-duplicates of the seed chunk, Jaccard >= 0.7, and the same selection rule
re-applied, so the pack is backfilled from the following ranks); an entry whose `sources` include a withheld chunk is not
offered, in the pack or as a candidate, whether or not the seed chunk was in the k6 pack. Lookup cards are not changed (they
come from the catalogues, not from chunks). Each row's line in <out>.ids.jsonl then carries a `withheld` record: seed chunk id,
whether it was in the pack, the chunk ids removed (seed first, then near-duplicates), the backfill ranks, the entry ids dropped
from the ranking, and `applied` (false: nothing was removed, the row equals the normal one). Without --withhold the code path
is the one B97 tested and the rows and the ids file are byte-identical to before.

Usage:
  .venv/bin/python scripts/m8_build_rows.py --questions Q.jsonl (--terms-file T.jsonl | --no-terms)
      [--answers-file A.jsonl | --prompts-only] [--withhold] --out OUT.jsonl
"""
import argparse
import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
if str(ROOT / "scripts") not in sys.path:
    sys.path.insert(0, str(ROOT / "scripts"))

# open eval files that carry questions; only their `question` key is read
OPEN_QUESTION_FILES = [
    "eval/questions.jsonl", "eval/questions_real.jsonl", "eval/questions_feedback.jsonl",
    "eval/questions_runbooks_holdout.jsonl", "eval/questions_synthetic.jsonl", "eval/questions_synthetic_v2.jsonl",
    "eval/m4/open/tier_a.jsonl", "eval/m4/open/tier_a3.jsonl",
    "eval/m4/b1/items.jsonl", "eval/m4/b2/items.jsonl", "eval/m4/b4/items.jsonl", "eval/m4/pilot2/items.jsonl",
    "eval/m6/d5/items.jsonl", "eval/m6/t/items.jsonl", "eval/m7/d7/items.jsonl",
]
FORBIDDEN_PARTS = ("hidden", "h6")


def norm(text):
    return re.sub(r"[^a-z0-9]+", " ", str(text).lower()).strip()


def load_open_questions(root=ROOT, files=None):
    """normalised text -> source file, for the `question` key of the open question files."""
    out = {}
    for rel in (files if files is not None else OPEN_QUESTION_FILES):
        p = Path(root) / rel
        if any(part in FORBIDDEN_PARTS for part in p.parts) or p.suffix == ".enc":
            raise ValueError(f"refusing to read {rel}")
        if not p.is_file():
            continue
        for line in p.read_text(encoding="utf-8").splitlines():
            if line.strip():
                q = json.loads(line).get("question")
                if isinstance(q, str) and q.strip():
                    out.setdefault(norm(q), rel)
    return out


def question_of(q):
    """What RE is asked for an item: the question, plus the pasted evidence when the item has one (B124a F11)."""
    if q.get("evidence"):
        import eval2
        return eval2.full_question(q)
    return q["question"]


class TermsRefused(RuntimeError):
    pass


def check_terms_done(questions, terms_file, allow_missing=False):
    """B124a F14: the terms run must be complete. <terms>.done (m8_gen's marker) has to exist and count at least as many items as
    there are questions to build (the file may hold more: one terms run serves the SFT, pair and withheld subsets). Reads only."""
    if allow_missing:
        return
    done = Path(str(terms_file) + ".done")
    if not done.is_file():
        raise TermsRefused(f"{done} does not exist: the terms run is not complete (--allow-missing-terms builds anyway)")
    try:
        items = json.loads(done.read_text(encoding="utf-8")).get("items")
    except ValueError:
        raise TermsRefused(f"{done} is not JSON")
    if not isinstance(items, int) or items < len(questions):
        raise TermsRefused(f"{done} counts {items!r} items for {len(questions)} questions: the terms run is not complete "
                           f"(--allow-missing-terms builds anyway)")


def read_jsonl(path):
    with open(path, encoding="utf-8") as f:
        return [json.loads(line) for line in f if line.strip()]


class Recorder:
    """Stands in for the model inside pipeline.ask(): call 1 = search terms, call 2 = the answer request."""
    backend = "stub"
    identity = {"backend": "stub", "model": "stub", "adapter": None}

    def __init__(self):
        self.terms, self.messages, self.n = "", None, 0

    def chat(self, messages, max_tokens, on_token=None, **kw):
        self.n += 1
        if self.n == 1:
            return self.terms, 0, False
        self.messages = messages
        return "", 0, False


class RowBuilder:
    """RE's options, loaded the way kafka_sre_rag.__main__ loads them (catalogue hash checked, entries record checked)."""

    def __init__(self, catalogues=None, kb_entries_record=None):
        from kafka_sre_rag import config, service
        from kafka_sre_rag.kb_entries import KbEntries
        from kafka_sre_rag.kb_lookup import KbLookup
        ck = service.AnswerChecker(catalogues)
        self.lookup_kb = KbLookup(ck.cats, ck.directory, verify=True)
        self.kb_entries = KbEntries.load(kb_entries_record)
        self.cfg = config.load()

    def messages(self, question, terms):
        """[system, user] exactly as RE's ask() sends them, with `terms` as the model's search-terms reply."""
        from kafka_sre_rag.pipeline import ask
        rec = Recorder()
        rec.terms = terms
        ask(question, rec, self.cfg, lookup_cards=True, lookup_kb=self.lookup_kb, kb_entries=self.kb_entries)
        assert rec.n == 2 and rec.messages is not None, "ask() did not make the expected two calls"
        return [dict(m) for m in rec.messages]

    def messages_withheld(self, question, terms, seed_id):
        """[system, user] as messages() builds them, but without the seed chunk (and its near-duplicates) in the pack and without
        the entries that quote them. -> (messages, record); see the module docstring (H-24). messages() is not touched."""
        from kafka_sre_rag import retrieval
        from kafka_sre_rag.pipeline import ask
        record = {"seed_chunk_id": seed_id, "seed_in_pack": None, "chunks": [], "backfill_ranks": [], "entries_dropped": [],
                  "applied": False}
        rec = Recorder()
        rec.terms = terms
        entries = FilteredEntries(self.kb_entries, {seed_id})
        original = retrieval.select
        retrieval.select = withheld_select(seed_id, record, entries)
        try:
            ask(question, rec, self.cfg, lookup_cards=True, lookup_kb=self.lookup_kb, kb_entries=entries)
        finally:
            retrieval.select = original
        assert rec.n == 2 and rec.messages is not None, "ask() did not make the expected two calls"
        record["entries_dropped"] = list(entries.dropped)
        record["applied"] = bool(record["chunks"] or record["entries_dropped"])
        return [dict(m) for m in rec.messages], record


class FilteredEntries:
    """Wraps a KbEntries: entries whose sources include a banned chunk id are not offered (H-24). merge() is KbEntries.merge
    run on the wrapper, so its ranking, room rules and skip counts are the runtime's own; everything else is the wrapped object's."""

    def __init__(self, base, banned):
        self._base, self._banned = base, set(banned)
        self.dropped = []

    def __getattr__(self, name):
        return getattr(self._base, name)

    def quotes_banned(self, entry_id):
        return any(s["id"] in self._banned for s in self._base.byid[entry_id]["sources"])

    def ranked(self, question, expansion=None, rerank=True):
        ids = self._base.ranked(question, expansion, rerank)
        self.dropped = [i for i in ids if self.quotes_banned(i)]
        return [i for i in ids if not self.quotes_banned(i)]

    def merge(self, frozen, question, expansion=None, rerank=True, **kw):
        from kafka_sre_rag.kb_entries import KbEntries
        return KbEntries.merge(self, frozen, question, expansion, rerank, **kw)


def withheld_select(seed_id, record, entries):
    """A stand-in for kafka_sre_rag.retrieval.select (frozen profile, k6, reranker on) that withholds `seed_id`: the ranking and
    the pool are retrieval.select's own; the removal and the re-selection are build_packs_v3.plan_pack's. Fills `record`, and bans the removed chunks in `entries`."""
    from kafka_sre_rag import config, retrieval
    import build_packs_v3 as BP
    RT = retrieval.RT

    def select(question, expansion, *, k="k6", index_path=None, rerank=True, **kw):
        if k != "k6" or kw or not rerank:
            raise ValueError("--withhold builds RE's pack: frozen profile, k6, reranker on")
        cfg = config.load()
        path = str(index_path or config.index_file(cfg))
        chunks = RT.index(path)[0]
        idx = {c["id"]: i for i, c in enumerate(chunks)}
        exp = expansion or ""
        cand = [i for i, _ in RT.scores(question + " " + exp if exp else question, path).most_common(cfg["retrieval"]["pool"])]
        if not cand:
            return []
        last = retrieval._capture_ce()
        last.pop("ce", None)
        ranked = RT.rank(question, exp, index_path=path)
        ce = last.get("ce", [])
        if sorted(ranked) != sorted(cand) or len(ce) != len(cand):
            raise RuntimeError("retrieve.rank() no longer matches the candidate pool; retrieval changed")
        pos = {i: j for j, i in enumerate(cand)}
        seed = idx.get(seed_id, -1)
        seed_text = BP.chunk_text(chunks[seed]) if seed >= 0 else ""
        plan = BP.plan_pack(ranked, {i: len(chunks[i]["text"]) for i in ranked}, "withheld", seed,
                            lambda i: BP.jaccard(seed_text, BP.chunk_text(chunks[i])) >= BP.DUPE_JACCARD)
        record.update(seed_in_pack=plan["seed_in_pack"], chunks=[seed_id] + [chunks[i]["id"] for i in plan["dupes"]]
                      if plan["withheld"] else [], backfill_ranks=plan["backfill_ranks"])
        entries._banned = {seed_id, *record["chunks"]}
        return [{**chunks[i], "bm25_rank": pos[i] + 1, "ce_score": round(float(ce[pos[i]]), 6)} for i in plan["sel"]["k6"]]
    return select


def build(args, builder=None):
    questions = read_jsonl(args.questions)
    answers = {r["id"]: r["answer"] for r in read_jsonl(args.answers_file)} if args.answers_file else {}
    terms = {} if args.no_terms else {r["id"]: r["terms"] for r in read_jsonl(args.terms_file)}
    opened = load_open_questions()
    builder = builder or RowBuilder()
    withhold = getattr(args, "withhold", False)
    rows, ids, stats = [], [], {"questions": len(questions), "written": 0, "dropped_open_eval": [], "no_answer": 0,
                                "no_terms": 0, "no_terms_ids": []}
    if withhold:
        stats.update(withheld_applied=0, withheld_no_effect=0, no_seed=[], withheld_skipped=0, withheld_skipped_ids=[])
    for q in questions:
        if norm(q["question"]) in opened:
            stats["dropped_open_eval"].append(q["id"])
            continue
        if not args.no_terms and q["id"] not in terms:
            stats["no_terms"] += 1
            stats["no_terms_ids"].append(q["id"])
            continue
        if not args.prompts_only and q["id"] not in answers:
            stats["no_answer"] += 1
            continue
        t = "" if args.no_terms else terms[q["id"]]
        id_row = {"id": q["id"]}
        if withhold:
            if not q.get("seed_chunk_id"):
                stats["no_seed"].append(q["id"])
                continue
            msgs, rec = builder.messages_withheld(question_of(q), t, q["seed_chunk_id"])
            if rec.get("seed_in_pack") is not True:   # B124a F15: no abstention pair unless the seed was in the pack
                stats["withheld_skipped"] += 1
                stats["withheld_skipped_ids"].append(q["id"])
                continue
            id_row["withheld"] = rec
            stats["withheld_applied" if rec["applied"] else "withheld_no_effect"] += 1
        else:
            msgs = builder.messages(question_of(q), t)
        if not args.prompts_only:
            msgs = msgs + [{"role": "assistant", "content": answers[q["id"]]}]
        rows.append({"messages": msgs})
        ids.append(id_row)
        stats["written"] += 1
        print(f"row {stats['written']}: {q['id']}", flush=True)
    return rows, ids, stats


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--questions", required=True, help="JSONL of {id, question}")
    g = ap.add_mutually_exclusive_group(required=True)
    g.add_argument("--terms-file", help="JSONL of {id, terms}: the recorded search terms per id")
    g.add_argument("--no-terms", action="store_true", help="empty search terms (no model call, nothing recorded)")
    a = ap.add_mutually_exclusive_group(required=True)
    a.add_argument("--answers-file", help="JSONL of {id, answer}")
    a.add_argument("--prompts-only", action="store_true", help="write [system, user] rows, no answer")
    ap.add_argument("--withhold", action="store_true",
                    help="H-24: build each user message without the question's seed chunk and the entries that quote it; "
                         "needs seed_chunk_id in the questions; the withheld record goes into <out>.ids.jsonl")
    ap.add_argument("--allow-missing-terms", action="store_true",
                    help="build although <terms-file>.done is missing or counts fewer items than there are questions")
    ap.add_argument("--out", required=True, help="output JSONL (must not exist)")
    args = ap.parse_args(argv)
    out = Path(args.out)
    if out.exists():
        print(f"error: {out} exists; write to a new path", file=sys.stderr)
        return 2
    if args.terms_file:
        try:
            check_terms_done(read_jsonl(args.questions), args.terms_file, args.allow_missing_terms)
        except TermsRefused as e:
            print(f"error: {e}", file=sys.stderr)
            return 2
    rows, ids, stats = build(args)
    if stats["no_terms_ids"]:
        print(f"no terms for {len(stats['no_terms_ids'])} questions: " + ", ".join(map(str, stats["no_terms_ids"])), flush=True)
    if stats.get("withheld_skipped"):
        print(f"--withhold: {stats['withheld_skipped']} rows skipped, the seed chunk was not in the pack (no abstention pair): "
              + ", ".join(map(str, stats["withheld_skipped_ids"])), flush=True)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text("".join(json.dumps(r, ensure_ascii=False) + "\n" for r in rows), encoding="utf-8")
    out.with_suffix(".ids.jsonl").write_text("".join(json.dumps(r) + "\n" for r in ids), encoding="utf-8")
    extra = {"no_seed": len(stats["no_seed"]), "no_seed_ids": stats["no_seed"]} if args.withhold else {}
    print(json.dumps({**{k: v for k, v in stats.items() if k != "no_seed"}, "dropped_open_eval": len(stats["dropped_open_eval"]),
                      "dropped_open_eval_ids": stats["dropped_open_eval"], **extra}))
    return 0


if __name__ == "__main__":
    sys.exit(main())
