"""Thin layer over the frozen retrieval in scripts/retrieve.py (imported by path, logic not copied)."""
import sys

from . import config, profiles

_SCRIPTS = str(config.ROOT / "scripts")
if _SCRIPTS not in sys.path:
    sys.path.insert(0, _SCRIPTS)
import retrieve as RT  # noqa: E402
import build_packs_v3 as BP  # noqa: E402  (pure helper select_ranked only)

SIZES = {"k6": "k6", "k3": "k3"}


def _require_header(path, header_prompt, header_bm25, header_rerank):
    """When a header option is on, the loaded index must carry a header string on every row."""
    names = [n for n, on in (("header_prompt", header_prompt), ("header_bm25", header_bm25),
                             ("header_rerank", header_rerank)) if on]
    if not names:
        return
    chunks = RT.index(str(path))[0]
    if not chunks or any(not isinstance(c.get("header"), str) for c in chunks):
        raise RuntimeError("%s requires an index with a header field" % ", ".join(names))


def _scores(question, path, header_bm25):
    """``retrieve.scores`` unless header BM25 is on. Off: the same call as before."""
    if not header_bm25:
        return RT.scores(question, path)
    from . import m9_retrieve
    return m9_retrieve.scores(question, path)


def _rank(question, expansion, path, header_bm25, header_rerank, pool=None):
    """``retrieve.rank`` unless a header retrieval option is on. Off: the same call as before."""
    if not header_bm25 and not header_rerank:
        if pool is None:
            return RT.rank(question, expansion, index_path=path)
        return RT.rank(question, expansion, pool=pool, index_path=path)
    from . import m9_retrieve
    kw = {} if pool is None else {"pool": pool}
    return m9_retrieve.rank(question, expansion, index_path=path, header_bm25=header_bm25,
                            header_rerank=header_rerank, **kw)


def _capture_ce():
    """Make the cached reranker remember the scores of its latest predict() call (same trick as
    build_packs_v3.capture_ce, but applied once so repeated calls do not stack wrappers)."""
    model = RT.reranker()
    if not hasattr(model, "_last_ce"):
        predict = model.predict
        model._last_ce = {}

        def wrapped(*a, **kw):
            model._last_ce["ce"] = predict(*a, **kw)
            return model._last_ce["ce"]
        model.predict = wrapped
    return model._last_ce


_RERANKERS = {}


def _reranker_at(max_length):
    """The pinned reranker with a window of max_length tokens: the frozen instance (RT.reranker(), 512) or, for
    another length, a second cached CrossEncoder of the same pinned model and revision (CPU, offline)."""
    if max_length == config.load()["retrieval"]["reranker"]["max_length"]:
        return RT.reranker()
    if max_length not in _RERANKERS:
        from sentence_transformers import CrossEncoder
        _RERANKERS[max_length] = CrossEncoder(RT.RERANKER_MODEL, revision=RT.RERANKER_REVISION, device="cpu",
                                              max_length=max_length)
    return _RERANKERS[max_length]


def _select_candidate(question, expansion, profile, index_path, rerank, settings=None, *,
                      header_bm25=False, header_rerank=False):
    """Pack of a candidate profile (r1 to r4; candidate.json). Unmeasured. Chunk dicts as select() returns them;
    bm25_rank is the rank in the whole BM25 list (0: not in it, a lookup hit), ce_score only for r1's pool.
    settings: a dict replacing the profile's own settings (r4 grid settings r4g1 to r4g8)."""
    cfg = config.load()
    prof = profiles.load_candidate()["profiles"][profile]
    if settings is not None:
        prof = settings
    path = str(index_path or profiles.index_file(profile, cfg))
    if prof["order"] == "additive":
        return _select_additive(question, expansion, prof, path, rerank, cfg, header_bm25, header_rerank)
    if prof["order"] == "r4":
        return _select_r4(question, expansion, prof, path, rerank, cfg, header_bm25, header_rerank)
    chunks = RT.index(path)[0]
    ids = [c["id"] for c in chunks]
    byid = {c["id"]: c for c in chunks}
    exp = expansion or ""
    sc = _scores(question + " " + exp if exp else question, path, header_bm25)
    bm = [ids[i] for i, _ in sc.most_common()]
    score = {ids[i]: s for i, s in sc.items()}
    pool = [ids[i] for i, _ in sc.most_common(cfg["retrieval"]["pool"])]
    if not pool:
        return []
    terms = [t.strip() for t in exp.split(",") if t.strip()]
    term_lists = [[ids[i] for i, _ in _scores(t, path, header_bm25).most_common(prof["per_term_n"])]
                  for t in terms[:prof["max_terms"]]]
    frozen_list, ce_of = None, {}
    if "frozen" in prof["fuse"] and rerank:
        last = _capture_ce()
        last.pop("ce", None)
        ranked = _rank(question, exp, path, header_bm25, header_rerank, pool=cfg["retrieval"]["pool"])  # the frozen ordering
        ce = last.get("ce", [])
        if sorted(ranked) != sorted(i for i, _ in sc.most_common(cfg["retrieval"]["pool"])) or len(ce) != len(pool):
            raise RuntimeError("retrieve.rank() no longer matches the candidate pool; retrieval changed")
        frozen_list = [ids[i] for i in ranked]
        ce_of = {c: round(float(ce[j]), 6) for j, c in enumerate(pool)}
    lookup = _lookup(path)
    rk = profiles.order(prof, question, exp, bm=bm, score=score, term_lists=term_lists, frozen_list=frozen_list,
                        source_of={c["id"]: c["source"] for c in chunks}, lookup=lookup)
    sel = profiles.select_ranked(rk, {c: len(byid[c]["text"]) for c in rk[:prof["k"]]}, prof["k"], prof["max_chars"])
    rank = {c: r + 1 for r, c in enumerate(bm)}
    return [{**byid[c], "bm25_rank": rank.get(c, 0), "ce_score": ce_of.get(c)} for c in sel]


def _select_additive(question, expansion, prof, path, rerank, cfg, header_bm25=False, header_rerank=False):
    """Profile r3: the frozen pack exactly, then lookup hits and the rest of the frozen order (profiles.additive_pack).
    rerank=False: the pool in BM25 order stands in for the frozen ordering (unmeasured, already flagged)."""
    chunks = RT.index(path)[0]
    ids = [c["id"] for c in chunks]
    byid = {c["id"]: c for c in chunks}
    exp = expansion or ""
    sc = _scores(question + " " + exp if exp else question, path, header_bm25)
    bm = [ids[i] for i, _ in sc.most_common()]
    score = {ids[i]: s for i, s in sc.items()}
    pool = [ids[i] for i, _ in sc.most_common(cfg["retrieval"]["pool"])]
    if not pool:
        return []
    frozen_list, ce_of = list(pool), {}
    if rerank:
        last = _capture_ce()
        last.pop("ce", None)
        ranked = _rank(question, exp, path, header_bm25, header_rerank)  # the frozen ordering
        ce = last.get("ce", [])
        if sorted(ranked) != sorted(i for i, _ in sc.most_common(cfg["retrieval"]["pool"])) or len(ce) != len(pool):
            raise RuntimeError("retrieve.rank() no longer matches the candidate pool; retrieval changed")
        frozen_list = [ids[i] for i in ranked]
        ce_of = {c: round(float(ce[j]), 6) for j, c in enumerate(pool)}
    source_of = {c["id"]: c["source"] for c in chunks}
    lens = {c["id"]: len(c["text"]) for c in chunks}
    pack, _ = profiles.additive_pack(prof, question, exp, frozen_list=frozen_list, bm=bm, score=score,
                                     source_of=source_of, lens=lens, lookup=_lookup(path))
    rank = {c: r + 1 for r, c in enumerate(bm)}
    return [{**byid[c], "bm25_rank": rank.get(c, 0), "ce_score": ce_of.get(c)} for c in pack]


def _select_r4(question, expansion, prof, path, rerank, cfg, header_bm25=False, header_rerank=False):
    """Profile r4: the frozen pack exactly, then up to k - 6 chunks from a scored set (profiles.r4_rerank_set) ordered
    by ONE second reranker call (profiles.r4_query, profiles.r4_passage; window ce_max_length), appended by
    profiles.r4_pack. rerank=False: the fused order stands in for both reranker calls (unmeasured, already flagged).
    ce_score: the frozen call's score for frozen-pool chunks, the r4 call's score for the others."""
    chunks = RT.index(path)[0]
    ids = [c["id"] for c in chunks]
    byid = {c["id"]: c for c in chunks}
    exp = expansion or ""
    sc = _scores(question + " " + exp if exp else question, path, header_bm25)
    bm = [ids[i] for i, _ in sc.most_common()]
    score = {ids[i]: s for i, s in sc.items()}
    pool = [ids[i] for i, _ in sc.most_common(cfg["retrieval"]["pool"])]
    if not pool:
        return []
    frozen_list, ce_of = list(pool), {}
    if rerank:
        last = _capture_ce()
        last.pop("ce", None)
        ranked = _rank(question, exp, path, header_bm25, header_rerank)  # the frozen ordering
        ce = last.get("ce", [])
        if sorted(ranked) != sorted(i for i, _ in sc.most_common(cfg["retrieval"]["pool"])) or len(ce) != len(pool):
            raise RuntimeError("retrieve.rank() no longer matches the candidate pool; retrieval changed")
        frozen_list = [ids[i] for i in ranked]
        ce_of = {c: round(float(ce[j]), 6) for j, c in enumerate(pool)}
    source_of = {c["id"]: c["source"] for c in chunks}
    lens = {c["id"]: len(c["text"]) for c in chunks}
    frozen_pack = profiles.select_ranked(frozen_list, lens, prof["base_k"], prof["base_chars"])
    terms, _ = profiles.r4_terms(prof, question, exp)
    term_list = profiles.term_order([[ids[i] for i, _ in _scores(t, path, header_bm25).most_common(prof["per_term_n"])]
                                     for t in terms])
    rank = {c: r + 1 for r, c in enumerate(bm)}
    depth = prof["lookup_score_depth"]
    lk = _lookup(path).hits(question, "", prof["lookup"],
                            lambda c: score.get(c, 0.0) if rank.get(c, 10 ** 9) <= depth else 0.0,
                            prof["lookup_max_chunks"])
    r = profiles.r4_rerank_set(prof, bm=bm, term_list=term_list, frozen_list=frozen_list, lookup_hits=lk,
                               frozen_pack=frozen_pack)
    order_r = r
    if rerank and r:
        query = profiles.r4_query(prof, question, terms)
        if header_rerank:
            pairs = [(query, (byid[c]["header"] + "\n" + byid[c]["text"])[:prof["ce_chunk_chars"]]) for c in r]
        else:
            pairs = [(query, profiles.r4_passage(prof, byid[c])) for c in r]
        s4 = _reranker_at(prof["ce_max_length"]).predict(pairs, batch_size=prof["ce_batch_size"])   # one call
        order_r = [r[j] for j in sorted(range(len(r)), key=lambda j: -float(s4[j]))]   # ties: position in R
        for j, c in enumerate(r):
            ce_of.setdefault(c, round(float(s4[j]), 6))
    pack, _, _, _ = profiles.r4_pack(prof, frozen_list=frozen_list, order_r=order_r, source_of=source_of, lens=lens)
    return [{**byid[c], "bm25_rank": rank.get(c, 0), "ce_score": ce_of.get(c)} for c in pack]


_LOOKUPS = {}


def _lookup(path):
    if path not in _LOOKUPS:
        _LOOKUPS[path] = profiles.Lookup(RT.index(path)[0])
    return _LOOKUPS[path]


def _select_pack(question, expansion, *, k="k6", index_path=None, rerank=True, profile="frozen", settings=None,
                 header_prompt=False, header_bm25=False, header_rerank=False):
    """The pack select() has always built. Header options off: the same calls as before."""
    if profiles.check(profile) != profiles.FROZEN:
        if k != "k6":
            raise ValueError(f"profile {profile} sets its own pack size; k must be 'k6', got {k!r}")
        cfg = config.load()
        path = str(index_path or profiles.index_file(profile, cfg))
        _require_header(path, header_prompt, header_bm25, header_rerank)
        return _select_candidate(question, expansion, profile, index_path, rerank, settings,
                                 header_bm25=header_bm25, header_rerank=header_rerank)
    if settings is not None:
        raise ValueError("settings apply to candidate profiles only")
    cfg = config.load()
    if k not in ("k6", "k3"):
        raise ValueError(f"k must be 'k6' or 'k3', got {k!r}")
    size = cfg["retrieval"][k]
    path = str(index_path or config.index_file(cfg))
    _require_header(path, header_prompt, header_bm25, header_rerank)
    chunks = RT.index(path)[0]
    exp = expansion or ""
    cand = [i for i, _ in _scores(question + " " + exp if exp else question, path, header_bm25).most_common(cfg["retrieval"]["pool"])]
    if not cand:
        return []
    if not rerank:  # BM25 order only, no cross-encoder (dry runs and tests; not the measured retrieval)
        sel = BP.select(cand, chunks, size["k"], size["max_chars"])
        return [{**chunks[i], "bm25_rank": cand.index(i) + 1, "ce_score": None} for i in sel]
    last = _capture_ce()
    last.pop("ce", None)
    ranked = _rank(question, exp, path, header_bm25, header_rerank)
    ce = last.get("ce", [])
    if sorted(ranked) != sorted(cand) or len(ce) != len(cand):
        raise RuntimeError("retrieve.rank() no longer matches the candidate pool; retrieval changed")
    pos = {i: j for j, i in enumerate(cand)}
    sel = BP.select(ranked, chunks, size["k"], size["max_chars"])
    return [{**chunks[i], "bm25_rank": pos[i] + 1, "ce_score": round(float(ce[pos[i]]), 6)} for i in sel]


# Of the k6 slots, the first four stay the ordinary ranking. At most two slots are chunks that the
# ordinary pack did not already contain: the best BM25 hit of each investigation query (a node's label,
# then its description, in Kahn order), skipping a query whose best hit is already selected. Those new
# chunks sit immediately after the four-slot head. A causal slot that nothing fills is given back to the
# next ordinary chunk, so the pack does not shrink. The character budget is the same room rule as
# scripts/build_packs_v3.select_ranked (stop when fewer than 500 characters remain). Off, or with no
# symptom match, select() does not take this path.
CAUSAL_SLOTS = 2
_MIN_ROOM = 500


def merge_k6(ordinary, causal_hits, *, k=6, max_causal=CAUSAL_SLOTS, max_chars=14000):
    """Merge new causal chunks into a k6 pack. No new chunk placed: return ordinary itself."""
    if max_causal < 0 or max_causal > k:
        raise ValueError(f"max_causal must be between 0 and {k}, got {max_causal}")
    ordinary_ids = {c["id"] for c in ordinary}
    head = list(ordinary[: max(0, min(len(ordinary), k - max_causal))])
    placed = []
    chosen = list(head)
    for hit in causal_hits:
        if len(placed) >= max_causal:
            break
        if hit["id"] in ordinary_ids or hit["id"] in {c["id"] for c in placed}:
            continue
        trial = chosen + [hit]
        if not _within_budget(trial, max_chars):
            continue
        placed.append(hit)
        chosen.append(hit)
    if not placed:
        return ordinary
    have = {c["id"] for c in chosen}
    for chunk in ordinary:
        if len(chosen) >= k:
            break
        if chunk["id"] in have:
            continue
        trial = chosen + [chunk]
        if not _within_budget(trial, max_chars):
            continue
        chosen.append(chunk)
        have.add(chunk["id"])
    return chosen


def _within_budget(chunks, max_chars):
    used = 0
    for chunk in chunks:
        room = max_chars - used
        if room < _MIN_ROOM:
            return False
        used += min(len(chunk["text"]), room)
    return True


def _apply_causal(question, pack, index_path, header_bm25=False):
    """Extra BM25 queries from the plan. No symptom, or no new chunk that fits: pack, the same object.
    header_bm25 off: the same scores() call as before."""
    from . import causal_plan
    symptoms = causal_plan.detect_symptoms(question)
    if not symptoms:
        return pack
    queries = causal_plan.expansion_queries(symptoms)
    if not queries:
        return pack
    cfg = config.load()
    path = str(index_path or config.index_file(cfg))
    size = cfg["retrieval"]["k6"]
    chunks = RT.index(path)[0]
    seen = {c.get("id") for c in pack}
    hits = []
    for query in queries:
        ranked = _scores(query, path, header_bm25).most_common()
        if not ranked:
            continue
        chunk = chunks[ranked[0][0]]
        if chunk["id"] in seen:
            continue
        seen.add(chunk["id"])
        hits.append({**chunk, "bm25_rank": 1, "ce_score": None})
    return merge_k6(pack, hits, k=size["k"], max_causal=CAUSAL_SLOTS, max_chars=size["max_chars"])


def select(question, expansion, *, k="k6", index_path=None, rerank=True, profile="frozen", settings=None,
           causal=False, header_prompt=False, header_bm25=False, header_rerank=False):
    """profile r1 / r2 (candidate.json, unmeasured) take their own pack size; k must stay k6 then. rerank=False skips the cross-encoder (unmeasured). Chunk dicts with full text, best first; the ids are exactly those retrieve.retrieve() returns for k
    (k6 = 6 / 14,000 chars, k3 = 3 / 6,000). Each dict also has bm25_rank (1 = best) and ce_score.

    causal is off by default and is not part of any measured configuration. Off, the return value is the
    pack above, the same object. On, and only for the frozen profile and k6, a symptom match may replace
    up to CAUSAL_SLOTS tail slots with chunks from the plan's node labels and descriptions. No match leaves
    the pack unchanged."""
    if causal and profile != profiles.FROZEN:
        raise ValueError("causal retrieval composes with the frozen profile only")
    if causal and k != "k6":
        raise ValueError("causal retrieval merges into the k6 pack only")
    pack_kw = {}
    if header_prompt or header_bm25 or header_rerank:  # off: the call stays exactly as it was
        pack_kw.update(header_prompt=header_prompt, header_bm25=header_bm25, header_rerank=header_rerank)
    pack = _select_pack(question, expansion, k=k, index_path=index_path, rerank=rerank, profile=profile,
                        settings=settings, **pack_kw)
    if not causal:
        return pack
    return _apply_causal(question, pack, index_path, header_bm25=header_bm25)
