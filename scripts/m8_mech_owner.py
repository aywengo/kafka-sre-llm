#!/usr/bin/env python3
"""M8 mechanical set, the Owner's side (W88 (3), B177). The Owner runs it; nobody else does, and nobody runs it on a real
sealed file but the Owner.

It regenerates the 100-item mechanical set from a private random seed, leaving out every item whose question equals a
question of the hidden mechanical half. Everything about the hidden half and the seed stays in memory:

  * the seed comes from --seed-file (a file outside the repository, mode 600, 32 or more lower-case hex digits; the Owner
    makes it with `umask 077; openssl rand -hex 16 > ~/.config/kafka-sre-llm/m8_mech_seed`).
    The generator takes a seed as a string, so the file's text (stripped) is used as it is; nothing is converted.
    The seed is never printed, logged or written. The seed field of every output row is replaced by a constant, because
    the generator copies the seed into each item it builds;
  * the sealed item files (.enc) are decrypted in memory through m8_sealed_check.decrypt_rows (key: --key-file or
    EVAL_HIDDEN_KEY, as in m8_sealed_check.py); only the set of normalised questions is kept;
  * the pool is built in memory by eval2_items_a1.generate (it writes no file; nothing of the pool is written anywhere);
  * the only file written is --out (refused if it exists; written with exclusive create).

Exclusions (B126's, plus the sealed one): exposed items; items equal to an open tier-A / tier-A3 item (same JSON, or the
same question under B126's normalisation); items with the same (kind, key) as an open item; items whose question equals a
sealed question, under B126's normalisation AND under the one the sealed check's `exact` uses (build_dataset.norm); and
(B179, F1) every item whose question is in the old pool (seed 2026113001) or in the pools of two public throwaway seeds.
Why: an item that does not depend on the seed would otherwise be in the output unless it is hidden-equal, so a missing item,
or a rerun after a short quota, would name hidden-equal items. After this exclusion only items that depend on the private
seed remain. The quotas are constants, fixed from public data only (see QUOTAS). Items that hit a registered non-mechanical set
under m8_overlap's checks are dropped and refilled from the next items of the same kind (B126's procedure; a lazy scan
gives the same result). The order within a kind is shuffled by the seed (--selection id gives B126's id order; see select()).

It prints totals only: the pool size, the count per exclusion reason, the overlap drops, the count per kind against its
quota, and the output's sha256. Never an id, a question, a family or the seed. A quota that cannot be met: exit 2, nothing
written, the shortfall per kind as counts; NO rerun (lower quota or otherwise) without the Owner.

Usage:
  EVAL_HIDDEN_KEY=... .venv/bin/python scripts/m8_mech_owner.py --seed-file ~/.config/kafka-sre-llm/m8_mech_seed \\
      --sealed A.jsonl.enc B.jsonl.enc ... [--key-file PATH] [--out work/m8/mech/items_m8_mech100_owner.jsonl]
"""
import argparse
import collections
import contextlib
import hashlib
import io
import json
import os
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
import m8_overlap as mo  # noqa: E402
import m8_sealed_check as sc  # noqa: E402

DEFAULT_OUT = ROOT / "work/m8/mech/items_m8_mech100_owner.jsonl"
CATALOGUES = ROOT / "work/m4/catalogues"
OPEN_FILES = ("eval/m4/open/tier_a.jsonl", "eval/m4/open/tier_a3.jsonl")
# the registered sets that are NOT checked for overlap: the mechanical set being replaced and the two open tier-A halves
# (their hits are template wording: B126; nothing can be done about them with this generator)
UNCHECKED_SETS = {"M8_mech100", "tierA", "tierA3"}
OLD_SEED = "2026113001"                                  # the seed of the set being replaced (B126)
PUBLIC_SEEDS = ("m8-public-pool-a", "m8-public-pool-b")  # two throwaway seeds, public; their pools are excluded too
CATALOGUE_HASH = "e319653a543211a5366cd1a5734c83ee4d2683c2d41077058369116804a8447e"   # H-21 / B126
REQUIRED_CATALOGUES = ("kafka_config", "protocol_errors", "connect_rest", "argocd", "kafka_cli", "strimzi_annotations")
# Quotas: CONSTANTS, fixed before any run from public data only (B179; derivation in runs/m8/reports/b177_mech_owner_script.md).
# Per kind: the smaller of the eligible counts of the two public pools after excluding the old pool and the other public
# pool (open exclusions and the overlap scan applied), minus a margin of 3, capped at the old quota (B126: 40 13 9 9 8 7 6 5 3).
# The 20 slots that the four seed-independent kinds lose (write_command 7, argocd_command 6, connect_rest 4, version_trap 3)
# go round-robin, in this order, to fix_manifest, error_name, write_resource, is_real, each capped at its own bound.
# B180: write_resource 13 -> 11 (it kept only 1 spare item over 6 throwaway seeds), error_name 14 -> 15 (24 to 29 eligible),
# is_real 13 -> 14 (23 to 26 eligible).
# They do not depend on the sealed files or on the private seed. Total 100.
QUOTAS = collections.OrderedDict([("name_setting", 40), ("fix_manifest", 19), ("error_name", 15), ("write_resource", 11),
                                  ("is_real", 14), ("write_command", 0), ("argocd_command", 0), ("connect_rest", 1),
                                  ("version_trap", 0)])
SEED_PLACEHOLDER = "owner-private"
SEED_RE = re.compile(r"^[0-9a-f]{32,}$")


class OwnerError(Exception):
    """The only exception whose text is printed. Every message is a fixed string: never seed, file or item content."""


def fail(msg, code=1):
    print(f"m8_mech_owner: {msg}", file=sys.stderr)
    return code


def norm_b126(s):
    """B126's normalisation (mech_select.py)."""
    return re.sub(r"\W+", " ", s.lower()).strip()


def norm_check(s):
    """The sealed check's `exact` normalisation: m8_overlap.Checker.norm = gen_questions.norm = build_dataset.norm."""
    import build_dataset
    return build_dataset.norm(s)


def src_key(i):
    return tuple(sorted({(str(s.get("catalogue")), str(s.get("entry"))) for s in i.get("sources", [])}))


def read_seed(path):
    p = Path(path)
    full = Path(os.path.realpath(p))
    root = Path(os.path.realpath(ROOT))
    if full == root or root in full.parents:
        raise OwnerError("the seed file is inside the repository working tree; keep it outside")
    if not full.is_file():
        raise OwnerError("seed file not found")
    if full.stat().st_mode & 0o077:
        raise OwnerError("the seed file is readable by group or others; chmod 600 it")
    try:
        seed = full.read_bytes().decode("ascii").strip()
    except (UnicodeDecodeError, OSError):
        raise OwnerError("the seed file could not be read as ASCII text") from None
    if not SEED_RE.match(seed):
        raise OwnerError("the seed file must hold 32 or more lower-case hex digits (umask 077; openssl rand -hex 16 > file)")
    return seed


def build_pool(seed, catalogues=CATALOGUES):
    """The generator's whole pool, in memory, with the generator's own catalogue check. Its own prints (exposed items it
    leaves out, with ids) are swallowed."""
    import eval2_items_a1 as a1
    cats = a1.Catalogues.load(str(catalogues))
    if [n for n in REQUIRED_CATALOGUES if not cats.data[n]]:
        raise OwnerError("the catalogues are not built")
    chash = a1.catalogue_hash(str(catalogues))
    if chash != CATALOGUE_HASH:
        raise OwnerError("the catalogue hash differs from the one recorded in H-21")
    with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
        g = a1.generate(cats, seed, chash)
    return list(g.items)


def public_keys():
    """Both normalisations of every question of the old pool and of the two public pools (from public seeds only)."""
    keys = set()
    for sd in (OLD_SEED,) + PUBLIC_SEEDS:
        for i in build_pool(sd):
            keys.add(norm_b126(i["question"]))
            keys.add(norm_check(i["question"]))
    return keys


def load_open():
    rows = []
    for f in OPEN_FILES:
        p = ROOT / f
        if not p.is_file():
            raise OwnerError("an open tier-A file is missing")
        rows += [json.loads(l) for l in p.read_text().splitlines() if l.strip()]
    return rows


def sealed_questions(files, key_file):
    """-> set of questions of the decrypted sealed files. Fails closed on any unreadable file, or any file with no question
    (each file on its own)."""
    qs = set()
    for f in files:
        try:
            rows = sc.decrypt_rows(f, key_file)
        except Exception:  # noqa: BLE001 -- its text is not printed
            raise OwnerError("a sealed file could not be read") from None
        n = 0
        for r in rows:
            if isinstance(r, dict) and isinstance(r.get("question"), str):
                qs.add(r["question"])
                n += 1
        del rows
        if not n:
            raise OwnerError("a sealed file holds no question")
    return qs


def overlap_checker(sets_path, chunks):
    spec = mo.load_sets(sets_path)
    keep = [s for s in spec["sets"] if s["name"] not in UNCHECKED_SETS]
    ck = mo.Checker({"sets": keep}, chunks)
    for P in ck.sets:
        if P["n"] != P["spec"].get("n_items", P["n"]):
            raise OwnerError("a registered set does not have the item count the sets file says")
    return ck, len(keep)


def exclusions(pool, open_rows, sealed_qs, public=frozenset()):
    """-> (kept items in pool order, Counter of reasons; an item counts under each reason it meets). `public`: the
    questions (both normalisations) of the old pool and the public throwaway pools."""
    ojs = {json.dumps(i, sort_keys=True) for i in open_rows}
    oq = {norm_b126(i["question"]) for i in open_rows}
    okeys = {(i["kind"], src_key(i)) for i in open_rows}
    sq_b = {norm_b126(q) for q in sealed_qs}
    sq_c = {norm_check(q) for q in sealed_qs}
    reasons, kept = collections.Counter(), []
    for i in pool:
        r = []
        if i["exposed"]:
            r.append("exposed")
        if json.dumps(i, sort_keys=True) in ojs or norm_b126(i["question"]) in oq:
            r.append("equal_open")
        if (i["kind"], src_key(i)) in okeys:
            r.append("same_kind_key_open")
        hb, hc = norm_b126(i["question"]) in sq_b, norm_check(i["question"]) in sq_c
        if hb:
            r.append("equal_sealed_b126_norm")
        if hc:
            r.append("equal_sealed_check_norm")
        if hb or hc:
            r.append("equal_sealed_either")
        if norm_b126(i["question"]) in public or norm_check(i["question"]) in public:
            r.append("equal_public_pool")
        for x in r:
            reasons[x] += 1
        if not r:
            kept.append(i)
    reasons["excluded_total"] = len(pool) - len(kept)
    return kept, reasons


def select(kept, ck, seed=None, order="shuffle"):
    """Per kind, take an item unless the overlap checks hit it, until the quota in QUOTAS is met (B180 table: name_setting 40,
    fix_manifest 19, error_name 15, write_resource 11, is_real 14, connect_rest 1, the rest 0; total 100). order "id": in pool (id) order,
    as B126 did; "shuffle" (the default): in an order shuffled by the private seed. Why: about 145 of the ~497 pool items do
    not depend on the seed. With id order, an item of the old set that is missing from the new set could only have been
    excluded for being equal to a hidden question; the shuffle makes a missing item uninformative.
    -> (selected, per-kind overlap drops, per-kind shortfall)."""
    import random
    bykind = collections.defaultdict(list)
    for i in sorted(kept, key=lambda i: i["id"]):
        bykind[i["kind"]].append(i)
    if order == "shuffle":
        rng = random.Random("%s|select" % seed)
        for k in QUOTAS:
            rng.shuffle(bykind[k])
    sel, drops, short = [], collections.Counter(), {}
    for k, n in QUOTAS.items():
        got = 0
        for i in bykind.get(k, []):
            if got >= n:
                break
            c = {"id": i["id"], "row": i, "text": i["question"], "family": None, "kind": None, "objects": set()}
            if ck.check(c):
                drops[k] += 1
                continue
            sel.append(i)
            got += 1
        if got < n:
            short[k] = n - got
    return sel, drops, short


def render_rows(sel):
    rows = []
    for i in sorted(sel, key=lambda i: i["id"]):
        rows.append(dict(i, seed=SEED_PLACEHOLDER))
    return "".join(json.dumps(r, sort_keys=True, ensure_ascii=False) + "\n" for r in rows)


def run(a):
    seed = read_seed(a.seed_file)
    out = Path(a.out)
    mo.refuse_sealed(out)
    if out.exists():
        raise OwnerError("--out exists; outputs are never overwritten")
    sealed_qs = sealed_questions(a.sealed, a.key_file)
    ck, n_sets = overlap_checker(a.sets, a.chunks)
    pub = public_keys()
    pool = build_pool(seed)
    open_rows = load_open()
    kept, reasons = exclusions(pool, open_rows, sealed_qs, pub)
    n_sealed = len(sealed_qs)
    del sealed_qs
    sel, drops, short = select(kept, ck, seed, a.selection)
    print(f"pool {len(pool)}; sealed files {len(a.sealed)}, sealed questions {n_sealed}; overlap sets checked {n_sets}")
    print("exclusions (items meeting each reason; an item can meet several): "
          + ", ".join(f"{k} {reasons[k]}" for k in ("exposed", "equal_open", "same_kind_key_open", "equal_sealed_b126_norm",
                                                     "equal_sealed_check_norm", "equal_sealed_either", "equal_public_pool",
                                                     "excluded_total")))
    print(f"kept after exclusions {len(kept)}; overlap drops {sum(drops.values())} "
          f"({', '.join(f'{k} {v}' for k, v in sorted(drops.items())) or '-'})")
    counts = collections.Counter(i["kind"] for i in sel)
    for k, n in QUOTAS.items():
        print(f"  {k:16s} {counts[k]:3d} / {n:3d}  {'met' if counts[k] == n else 'SHORT by %d' % short.get(k, n - counts[k])}")
    if short:
        print("quota not met: nothing written. NO rerun, with a lower quota or otherwise, without the Owner.")
        return 2
    text = render_rows(sel)
    if seed in text:   # the generator copied the seed somewhere other than the seed field
        raise OwnerError("the seed occurs in the output rows; nothing written")
    out.parent.mkdir(parents=True, exist_ok=True)
    try:
        with open(out, "x", encoding="utf-8") as f:
            f.write(text)
    except BaseException:
        if out.exists():
            out.unlink()
        raise
    print(f"wrote 100 items; sha256 {hashlib.sha256(out.read_bytes()).hexdigest()}")
    return 0


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--seed-file", required=True, help="the Owner's private file with a random seed, outside the repository")
    ap.add_argument("--sealed", nargs="+", required=True, help="sealed item files (.enc), every one that has a question field; decrypted in memory")
    ap.add_argument("--key-file", help="key file path (default: EVAL_HIDDEN_KEY or eval2's default location)")
    ap.add_argument("--out", default=str(DEFAULT_OUT))
    ap.add_argument("--selection", choices=("shuffle", "id"), default="shuffle",
                    help="shuffle (default): the order within a kind is shuffled by the private seed; id: B126's id order")
    ap.add_argument("--sets", default=str(mo.SETS_FILE), help="registered sets file (default scripts/m8_eval_sets.json)")
    ap.add_argument("--chunks", default=str(ROOT / "work/v3/chunks.jsonl"))
    a = ap.parse_args(argv)
    try:
        return run(a)
    except OwnerError as e:
        return fail(str(e))
    except KeyboardInterrupt:
        return fail("interrupted; nothing written", 130)
    except mo.Sealed:
        return fail("--out names a sealed location or an .enc file; refused")
    except Exception as e:  # noqa: BLE001 -- the message could carry content: the type only
        return fail(f"failed ({type(e).__name__}); nothing written")


if __name__ == "__main__":
    sys.exit(main())
