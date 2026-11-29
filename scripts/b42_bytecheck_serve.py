#!/usr/bin/env python
"""B45 (installer B, item 5): byte check of what `serve` sends to the model against what `ask` sends.

For the release configuration RE the measured tree is a9c0cc0 and `ask` is what was measured. This check runs each row of the D7 RE answer
file through the real code of two trees, each in its own process (so each imports its own kafka_sre_rag):

  ask   the old tree's pipeline.ask(), the function `ask` calls, with RE's options (frozen retrieval, --kb-entries, optionally --lookup-cards)
  serve the new tree's service.Service.answer(), the function every serve request calls

Nothing is retrieved and no model is loaded or called. The HTTP client of the generator gets a stub transport that answers the first call
of a run with the row's recorded search terms and every other call with a fixed text; retrieval.select returns the chunk part of the row's
recorded pack and the entries object's merge returns the whole recorded pack (the entries are rendered by the runtime's own kb.item).
Each side's raw request bytes (the exact POST bodies) are hashed:

  expansion body, plain run          answer body, plain run          expansion body, streamed run          answer body, streamed run

(in both ask and serve only the answer call is streamed; the expansion call is made the same way in a streamed run, and is compared as such).

Comparisons (old = measured tree's ask, new = this tree):
  (a) without lookup cards: old ask without --lookup-cards against new serve without lookup cards. Runs today.
  (a2) with lookup cards: old ask with --lookup-cards against new serve with them. serve has no lookup cards until installer B item 1 (the
       decision D6): while kafka_sre_rag.service.Service has no `lookup_kb` parameter this part is reported as "not yet supported by
       serve", not compared and not counted as passed. It runs by itself, with no change to this script, once Service takes lookup_kb.
  (a3) the rows whose recorded RE answer has no cards: there RE's body equals the body without cards, so old ask WITH cards must equal
       new serve without them (a real part of the RE comparison that does not need the cards).
  (a4) new ask against new serve, without cards (the new tree's own two paths).
  (b)  no `tools` key in any body, kafka_sre_rag.tools not imported, and no model library (torch, sentence_transformers, mlx) loaded.
Every run is anchored to the recorded row (pack, sources, cards, the search terms that reached the entries step), so that two wrong
values that agree would still fail.

Final line: `SERVE TOTAL PASS` (cards compared and identical), `SERVE PARTIAL PASS (cards not yet supported by serve)` (everything that
can run today is identical; exit 0, or 1 with --require-cards) or `SERVE TOTAL FAIL`.

  check --old TREE --new TREE [--answers FILE] [--items FILE] [--require-cards]
  emit  --tree TREE [--answers FILE] [--items FILE]        the child of check: one JSON line

The two trees need the git-ignored data under their own work/ and runs/v3 (symlinks are enough): work/v3/chunks_s1.jsonl, work/m7/kb,
work/m4/catalogues, runs/v3/INDEX_FROZEN.json. Pass --answers explicitly when the tree has no work/m7/release_test.
"""
import argparse
import hashlib
import inspect
import json
import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
sys.path.insert(0, str(HERE))
import m7_v4_bytecheck as B  # noqa: E402  (the helpers and RE's constants; its check output is not touched)

HEAVY = ("torch", "sentence_transformers", "mlx", "mlx_lm", "transformers")
NOT_YET = "not yet supported by serve"


def stub_generator(generators, search_terms, requests, model=B.RE_MODEL):
    """The runtime's own OpenAI generator over a stub transport. requests: a list that receives each POST's raw bytes."""
    import httpx

    def handler(request):
        if request.method == "GET":
            return httpx.Response(200, json={"data": [{"id": model}]})
        requests.append(request.content)
        text = search_terms if len(requests) == 1 else "x"        # the first call of a run is the expansion
        if json.loads(request.content).get("stream"):
            chunk = json.dumps({"model": model, "choices": [{"delta": {"content": text}, "finish_reason": "stop"}],
                                "usage": {"completion_tokens": 1}})
            return httpx.Response(200, headers={"content-type": "text/event-stream"},
                                  content=f"data: {chunk}\n\ndata: [DONE]\n\n".encode())
        return httpx.Response(200, json={"model": model, "choices": [{"message": {"content": text}, "finish_reason": "stop"}],
                                         "usage": {"completion_tokens": 1}})
    return generators.OpenAIChatGenerator(base_url=B.STUB_URL, model=model, extra_body=B.RE_EXTRA_BODY,
                                          transport=httpx.MockTransport(handler))


def body_record(requests):
    """requests: [expansion bytes, answer bytes] of the plain run and of the streamed run -> shas and key sets."""
    exp, ans = requests
    return {"expand": hashlib.sha256(exp).hexdigest(), "answer": hashlib.sha256(ans).hexdigest(),
            "keys": sorted(set(json.loads(exp)) | set(json.loads(ans)))}


def emit(tree, answers, items):
    tree = Path(tree).resolve()
    sys.path.insert(0, str(tree))
    import kafka_sre_rag
    where = Path(kafka_sre_rag.__file__).resolve()
    if tree not in where.parents:
        raise SystemExit(f"emit: kafka_sre_rag was imported from {where}, not from the tree {tree}")
    from kafka_sre_rag import config, generators, kb_lookup, pipeline, prompts, retrieval, service
    from kafka_sre_rag.kb_entries import KbEntries, resolve_pack
    cfg = config.load()
    by_id = {it["id"]: it for it in B.read_rows(items)}
    kb = KbEntries.load(None)
    ck = service.AnswerChecker(None)
    lookup_kb = kb_lookup.KbLookup(ck.cats, ck.directory, verify=True)
    serve_cards = "lookup_kb" in inspect.signature(service.Service.__init__).parameters
    out = {"tree": str(tree), "package": str(where), "serve_cards_supported": serve_cards, "constants": B.constants_of(prompts),
           "items": {}}
    real_select, real_merge = retrieval.select, kb.merge
    for row in B.read_rows(answers):
        rid = row["id"]
        res = {"id": rid}
        try:
            q = B.full_question(by_id[rid])
            terms = row.get("search_terms") or ""
            pack = resolve_pack(row["pack"], kb=kb)
            frozen = [c for c in pack if not c.get("entry")]
            seen = {}

            def select(question, exp, *a, **kw):
                seen["select_exp"] = exp
                return list(frozen)

            def merge(f, question, expansion=None, rerank=True, **kw):
                seen["merge_exp"], seen["merge_frozen"] = expansion, [c["id"] for c in f]
                return list(pack), {"added": [c["id"][len("kbe:"):] for c in pack if c.get("entry")], "skipped": {},
                                    "candidates": 0, "pack_chars": len(prompts.pack_text(pack)), "seconds": 0.0}
            retrieval.select, kb.merge = select, merge

            _, lk = kb_lookup.answer_block(q, terms, kb=lookup_kb)
            res["anchor"] = {"pack_chars": len(prompts.pack_text(pack)), "n_pack": len(pack), "cards": {
                "cards_found": lk["cards_found"], "cards": lk["cards"], "chars": lk["chars"]},
                "sources": [[c["source"], c["title"], c["path"]] for c in pack]}
            runs = {}
            for path in ("ask", "serve"):
                for variant in ("nocards", "cards"):
                    cards = variant == "cards"
                    if path == "serve" and cards and not serve_cards:
                        runs[f"{path}/{variant}"] = None                  # serve cannot do it yet: reported, never faked
                        continue
                    rec = {}
                    for mode in ("plain", "stream"):
                        requests = []
                        seen.clear()
                        gen = stub_generator(generators, terms, requests)
                        cb = (lambda t: None) if mode == "stream" else None
                        if path == "ask":
                            a = pipeline.ask(q, gen, cfg, k="k6", mode="default", on_token=cb, rerank=True, kb_entries=kb,
                                             **({"lookup_cards": True, "lookup_kb": lookup_kb} if cards else {}))
                            exp_seen = a.expansion
                        else:
                            svc = service.Service(gen, cfg, mode="default", k="k6", rerank=True, kb_entries=kb,
                                                  **({"lookup_kb": lookup_kb} if cards else {}))
                            _, extra = svc.answer(q, "default", "k6", on_text=cb)
                            exp_seen = extra["expansion"]
                            if extra["chunk_ids"] != row["pack"]:
                                raise RuntimeError("serve's pack differs from the recorded pack")
                        if len(requests) != 2:
                            raise RuntimeError(f"{path} made {len(requests)} model calls, not 2")
                        if exp_seen != terms or seen.get("merge_exp") != terms:
                            raise RuntimeError("the recorded search terms did not reach retrieval and entries")
                        if seen.get("merge_frozen") != [c["id"] for c in frozen]:
                            raise RuntimeError("the entries step did not get the recorded chunk pack")
                        rec[mode] = body_record(requests)
                    runs[f"{path}/{variant}"] = rec
            res["runs"] = runs
        except Exception as e:  # recorded, so that the parent names the item
            res["error"] = f"{type(e).__name__}: {e}"
        finally:
            retrieval.select, kb.merge = real_select, real_merge
        out["items"][rid] = res
    out["tools_imported"] = any(m == "kafka_sre_rag.tools" or m.startswith("kafka_sre_rag.tools.") for m in sys.modules)
    out["heavy_modules"] = sorted(m for m in HEAVY if m in sys.modules)
    print(json.dumps(out, sort_keys=True))


# ---------------------------------------------------------------- the parent

def same(a, b):
    """Two run records are identical when all four request bodies are (and none is missing)."""
    return a is not None and b is not None and all(a[m][k] == b[m][k] for m in ("plain", "stream") for k in ("expand", "answer"))


def part(rows, old, new, old_key, new_key, only=None):
    """[(id, why-or-None)] over the rows (only: a set of ids)."""
    out = []
    for row in rows:
        rid = row["id"]
        if only is not None and rid not in only:
            continue
        o, n = old["items"].get(rid, {}), new["items"].get(rid, {})
        if o.get("error") or n.get("error") or "runs" not in o or "runs" not in n:
            out.append((rid, f"error old={o.get('error', 'missing')} new={n.get('error', 'missing')}"))
            continue
        a, b = o["runs"][old_key], n["runs"][new_key]
        out.append((rid, None if same(a, b) else "request bodies differ" + (" (serve has no run)" if b is None else "")))
    return out


def anchors(rows, trees):
    bad = []
    for row in rows:
        for name, t in trees:
            it = t["items"].get(row["id"], {})
            if "anchor" in it:
                bad += [f"{row['id']} {name} anchor: {p}" for p in B.anchor_problems(it["anchor"], row)]
    return bad


def summarise(label, results):
    bad = [f"{rid}: {why}" for rid, why in results if why]
    return f"{label}: {len(results) - len(bad)}/{len(results)} identical" + (f"; differing: {'; '.join(bad)}" if bad else ""), not bad


def report(old, new, rows):
    """Returns (lines, verdict) with verdict in PASS, PARTIAL, FAIL."""
    lines, ok = [], True
    nocards = part(rows, old, new, "ask/nocards", "serve/nocards")
    text, good = summarise("(a) old ask without cards against new serve without cards (4 bodies each: expansion and answer, plain and streamed)",
                           nocards)
    lines.append(text)
    ok &= good
    none = {r["id"] for r in rows if (r.get("lookup") or {}).get("cards") == 0}
    if none:
        text, good = summarise(f"(a3) rows whose recorded RE answer has no cards ({len(none)}): old ask with cards against new serve without",
                               part(rows, old, new, "ask/cards", "serve/nocards", none))
    else:
        text, good = "(a3) no row of the recorded RE answers has zero cards; nothing to compare", True
    lines.append(text)
    ok &= good
    text, good = summarise("(a4) new ask without cards against new serve without cards", part(rows, old=new, new=new, old_key="ask/nocards", new_key="serve/nocards"))
    lines.append(text)
    ok &= good
    cards_ok = new.get("serve_cards_supported", False)
    if cards_ok:
        text, good = summarise("(a2) old ask with cards against new serve with cards", part(rows, old, new, "ask/cards", "serve/cards"))
        lines.append(text)
        ok &= good
    else:
        lines.append(f"(a2) lookup cards: {NOT_YET} (service.Service has no lookup_kb); 0/{len(rows)} compared, not counted as passed")
    bad = anchors(rows, (("old", old), ("new", new)))
    lines += [f"(anchor) {b}" for b in bad[:10]]
    if bad:
        lines.append(f"(anchor) FAIL: {len(bad)} anchor problems against the recorded rows")
        ok = False
    else:
        lines.append(f"(anchor) every run rebuilt the recorded pack, sources and cards counts ({len(rows)} rows, both trees)")
    keys = {k for t in (old, new) for it in t["items"].values() for r in (it.get("runs") or {}).values() if r
            for m in ("plain", "stream") for k in r[m]["keys"]}
    tool_keys = sorted(k for k in keys if k.startswith("tool"))
    heavy = sorted(set(old.get("heavy_modules", [])) | set(new.get("heavy_modules", [])))
    b_ok = not tool_keys and not old["tools_imported"] and not new["tools_imported"] and not heavy
    lines.append(f"(b) request body keys over all calls: {sorted(keys)}; tools key: {tool_keys or 'none'}; kafka_sre_rag.tools imported: "
                 f"{old['tools_imported'] or new['tools_imported']}; model libraries loaded: {heavy or 'none'} -> {'ok' if b_ok else 'FAIL'}")
    ok &= b_ok
    c = B.constants_report(old, new)
    lines += c[0]
    ok &= c[1]
    verdict = "FAIL" if not ok else "PASS" if cards_ok else "PARTIAL"
    return lines, verdict


def run_emit(tree, answers, items):
    p = subprocess.run([sys.executable, str(HERE / "b42_bytecheck_serve.py"), "emit", "--tree", str(tree), "--answers", str(answers),
                        "--items", str(items)], capture_output=True, text=True, cwd=str(tree))
    if p.returncode != 0:
        raise SystemExit(f"emit failed for {tree}:\n{p.stderr[-2000:]}")
    return json.loads(p.stdout.strip().splitlines()[-1])


def check(args):
    answers, items = Path(args.answers), Path(args.items)
    rows = B.read_rows(answers)
    old, new = run_emit(args.old, answers, items), run_emit(args.new, answers, items)
    if old["package"] == new["package"]:
        raise SystemExit("the two trees import the same package; nothing would be compared")
    lines, verdict = report(old, new, rows)
    print("\n".join(lines))
    n = len(rows)
    if verdict == "PASS":
        print(f"SERVE TOTAL PASS: {n}/{n} rows identical with lookup cards and without (serve against ask on the measured tree)")
        return 0
    if verdict == "PARTIAL":
        print(f"SERVE PARTIAL PASS (cards {NOT_YET}): {n}/{n} rows identical for everything that serve can send today "
              f"(RE without the lookup cards); the cards part is not compared")
        return 1 if args.require_cards else 0
    print("SERVE TOTAL FAIL")
    return 1


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    sub = ap.add_subparsers(dest="cmd", required=True)
    for name in ("check", "emit"):
        s = sub.add_parser(name)
        s.add_argument("--answers", default=str(ROOT / B.DEFAULT_ANSWERS))
        s.add_argument("--items", default=str(ROOT / B.DEFAULT_ITEMS))
        if name == "check":
            s.add_argument("--old", required=True, help="the measured tree (git archive of a9c0cc0)")
            s.add_argument("--new", default=str(ROOT), help="the tree with serve (default: this one)")
            s.add_argument("--require-cards", action="store_true", help="a cards part that serve cannot do yet is a failure (exit 1)")
        else:
            s.add_argument("--tree", required=True)
    a = ap.parse_args(argv)
    if a.cmd == "emit":
        emit(a.tree, a.answers, a.items)
        return 0
    return check(a)


if __name__ == "__main__":
    sys.exit(main())
