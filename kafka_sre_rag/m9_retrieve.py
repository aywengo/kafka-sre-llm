"""Header-aware BM25 documents and reranker passages (M9-2b).

``scripts/retrieve.py`` is unchanged. This module reuses its ``tokens``, ``K1``, ``B``,
``TITLE_W`` and ``reranker``. Callers use it only when a header option is on; with every
option off the runtime calls ``retrieve.scores`` and ``retrieve.rank`` directly.
"""
from __future__ import annotations

import math
import sys
from collections import Counter
from functools import lru_cache
from pathlib import Path

_SCRIPTS = str(Path(__file__).resolve().parent.parent / "scripts")
if _SCRIPTS not in sys.path:
    sys.path.insert(0, _SCRIPTS)
import retrieve as RT  # noqa: E402


def document(chunk):
    """The frozen BM25 bag plus ``tokens(header)`` once (not ``TITLE_W`` times)."""
    path_words = chunk["path"].rsplit("/", 2)[-2:] if chunk["path"] else []
    toks = (RT.tokens(chunk["text"]) + RT.tokens(chunk["title"]) * RT.TITLE_W
            + RT.tokens(" ".join(path_words)) + RT.tokens(chunk["header"]))
    return Counter(toks)


@lru_cache(maxsize=2)
def _indexed(path):
    chunks = RT.index(path)[0]
    docs = [document(c) for c in chunks]
    df = Counter(t for d in docs for t in d)
    n = len(docs)
    idf = {t: math.log(1 + (n - f + 0.5) / (f + 0.5)) for t, f in df.items()}
    lens = [sum(d.values()) for d in docs]
    inv = {}
    for i, d in enumerate(docs):
        for t in d:
            inv.setdefault(t, []).append(i)
    avg = (sum(lens) / n) if n else 0.0
    return chunks, docs, idf, lens, avg, inv


def scores(question, index_path):
    """BM25 scores over :func:`document` bags. Same formula as ``retrieve.scores``."""
    _chunks, docs, idf, lens, avg, inv = _indexed(index_path)
    s = Counter()
    for t in set(RT.tokens(question)):
        for i in inv.get(t, ()):
            tf = docs[i][t]
            s[i] += idf[t] * tf * (RT.K1 + 1) / (tf + RT.K1 * (1 - RT.B + RT.B * lens[i] / avg))
    return s


def rank(question, expansion=None, pool=40, rerank_query=None, chunk_chars=1500, rrf=True,
         index_path=None, *, header_bm25=False, header_rerank=False):
    """``retrieve.rank``, with the header options applied only where they are on.

    ``header_bm25`` uses :func:`scores`. ``header_rerank`` scores ``header + newline + text``
    in place of ``title + newline + text``, cut at ``chunk_chars`` (1,500 by default).
    """
    if index_path is None:
        index_path = RT.CHUNKS
    chunks = RT.index(index_path)[0]
    query = question + " " + expansion if expansion else question
    sc = scores(query, index_path) if header_bm25 else RT.scores(query, index_path)
    cand = [i for i, _ in sc.most_common(pool)]
    if rerank_query is None and not expansion:
        rerank_query = question
    rq = rerank_query or question
    pairs = []
    for i in cand:
        c = chunks[i]
        if header_rerank:
            passage = (c["header"] + "\n" + c["text"])[:chunk_chars]
        else:
            passage = (c["title"] + "\n" + c["text"])[:chunk_chars]
        pairs.append((rq, passage))
    ce = RT.reranker().predict(pairs, batch_size=8)
    order = sorted(range(len(cand)), key=lambda j: -ce[j])
    if rrf:
        pos = {j: r for r, j in enumerate(order)}
        order = sorted(range(len(cand)), key=lambda j: -(1 / (60 + j) + 1 / (60 + pos[j])))
    return [cand[j] for j in order]
