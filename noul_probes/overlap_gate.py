"""Layer-1 overlap gate of the #72 probe dataset against the OPEN evaluation sets.

Runs the repository's own checker, scripts/m8_overlap.py (unchanged), as a subprocess on the
built dataset's subjects, with the Layer-1 open-only sets file
configs/noul_probes/overlap_sets_layer1.json and a chunks file for the BM25 IDF. Every
candidate's family goes to the checker through --scenarios, keyed by candidate id: without it
the checker sets every candidate family to None and no family check can fire. A row without a
family is refused. With --scenarios the checker also runs its objects check (shared object
names in the text). The gate passes only when the checker ran, every open set was read with
exactly its recorded number of items (never 0), and there is no hit. B4 has no text field, so at
Layer 1 only its family check can fire on it. m8_overlap.py itself exits 0 with hits; this gate
turns any hit into exit 1.

--inject-canary adds one synthetic candidate whose text is copied from the first item of the
first open set: the gate must then fail, which proves that an injected text overlap is caught.
--inject-family-canary adds one synthetic candidate with unrelated text and the family of the
first item of the first open set without text fields (B4): the gate must then fail on a family
hit, which proves that the family metadata reaches the checker.

Sealed sets are not Layer 1: the sets file holds no keep-out path (checked here before the run),
and the deferred sets are left to the Layer-2 counts-only run on the Studio.

scripts/m8_overlap.py imports httpx through scripts/generate_qa.py (unused by the checker).
This module never provides it; a run where httpx is absent needs a scratch PYTHONPATH with an
inert placeholder, set up by whoever runs the gate, outside the repository.
"""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
import tempfile
from dataclasses import dataclass, field
from pathlib import Path
from typing import Callable, Dict, List, Optional, Sequence

ROOT = Path(__file__).resolve().parent.parent
OVERLAP_SCRIPT = ROOT / "scripts" / "m8_overlap.py"
LAYER1_SETS = ROOT / "configs" / "noul_probes" / "overlap_sets_layer1.json"
DEFAULT_CHUNKS = ROOT / "tests" / "fixtures" / "adjudication" / "chunks.jsonl"
SPLITS = ("train", "calibration", "selection", "eval")
CANARY_ID = "noul-canary-0001"
CANARY_FAMILY = "noul-canary-text"
FAMILY_CANARY_ID = "noul-family-canary-0001"
# Plain prose with no topic word, no number and no dotted, dashed or CamelCase name, so that only
# the family check can match it.
FAMILY_CANARY_TEXT = "The keeper painted the garden fence green before the autumn rain came over the hills."
SET_LINE = re.compile(r"^\s+(\S+)\s+items\s+(\d+)\s+candidates hit\s+(\d+)")
SEALED_PREFIXES = ("eval/hidden", "eval/m6", "eval/m9", "runs/", "work/", "mcp_harness/heldout")
HELDOUT = re.compile(r"(?i)held[_-]?out|(^|[/_.-])h6([/_.-]|$)|\.enc$")


class GateError(ValueError):
    pass


@dataclass
class GateResult:
    ok: bool
    candidates: int
    hits: List[dict]
    items_per_set: Dict[str, int]
    deferred: List[dict]
    canary: bool
    problems: List[str] = field(default_factory=list)
    family_canary: bool = False


def check_sets_spec(spec: dict) -> None:
    for s in spec.get("sets") or []:
        p = str(s.get("path", ""))
        if p.startswith(SEALED_PREFIXES) or HELDOUT.search(p):
            raise GateError("the Layer-1 sets file names a keep-out path")


def write_exclusions(result: "GateResult", dataset_dir: Path, sets: Path, chunks: Path, out: Path) -> int:
    """Write the subjects that hit an open set, as SHA-256 digests, for the builder to leave out."""
    import hashlib

    if result.canary or result.family_canary:
        raise GateError("exclusions are never written from a canary run")
    subject_of = {}
    for split in SPLITS:
        for line in (Path(dataset_dir) / f"{split}.jsonl").read_text(encoding="utf-8").splitlines():
            if line.strip():
                r = json.loads(line)
                subject_of[r["id"]] = r["subject"]
    by_subject: Dict[str, List[dict]] = {}
    for h in result.hits:
        digest = hashlib.sha256(subject_of[h["candidate_id"]].encode("utf-8")).hexdigest()
        by_subject.setdefault(digest, []).append({"set": h["set"], "eval_id": h["eval_id"], "check": h["check"],
                                                  "score": h["score"]})
    sha = lambda f: hashlib.sha256(Path(f).read_bytes()).hexdigest()  # noqa: E731
    doc = {
        "format": "noul-layer1-overlap-exclusions/v1",
        "note": "Subjects of the #72 probe dataset that scripts/m8_overlap.py found to overlap an open evaluation set "
                "(Layer 1). The builder leaves every listed subject out of every split. Written by "
                "python3 -m noul_probes.overlap_gate DATASET --write-exclusions FILE; do not edit by hand.",
        "sets_sha256": sha(sets),
        "chunks_sha256": sha(chunks),
        "overlap_script_sha256": sha(OVERLAP_SCRIPT),
        "subjects": [{"subject_sha256": k, "hits": sorted(v, key=lambda x: (x["set"], str(x["eval_id"]), x["check"]))}
                     for k, v in sorted(by_subject.items())],
    }
    Path(out).write_text(json.dumps(doc, indent=1, sort_keys=True) + "\n", encoding="utf-8")
    return len(by_subject)


def load_candidates(dataset_dir: Path) -> List[dict]:
    out = []
    for split in SPLITS:
        f = Path(dataset_dir) / f"{split}.jsonl"
        if not f.is_file():
            raise GateError("dataset folder lacks a split file")
        for line in f.read_text(encoding="utf-8").splitlines():
            if line.strip():
                r = json.loads(line)
                fam = r.get("family")
                if not isinstance(fam, str) or not fam.strip():
                    raise GateError("a dataset row has no family; the family check would not run on it")
                out.append({"id": r["id"], "question": r["subject"], "family": fam})
    ids = [c["id"] for c in out]
    if len(set(ids)) != len(ids):
        raise GateError("a candidate id is used twice; the family metadata is keyed by id")
    return out


def canary_text(spec: dict) -> str:
    """The text of the first item of the first open set that has text fields."""
    for s in spec["sets"]:
        fields = s.get("text_fields") or []
        if s.get("kind") != "jsonl" or not fields:
            continue
        for f in sorted(ROOT.glob(s["path"])):
            for line in f.read_text(encoding="utf-8").splitlines():
                if line.strip():
                    r = json.loads(line)
                    for k in fields:
                        if isinstance(r.get(k), str) and r[k].strip():
                            return r[k]
    raise GateError("no open set item to copy for the canary")


def family_canary_family(spec: dict) -> str:
    """The family of the first item of the first open set that is checked on family only (B4)."""
    for s in spec["sets"]:
        if s.get("kind") != "jsonl" or s.get("text_fields") or not s.get("family_field"):
            continue
        for f in sorted(ROOT.glob(s["path"])):
            for line in f.read_text(encoding="utf-8").splitlines():
                if line.strip():
                    fam = json.loads(line).get(s["family_field"])
                    if isinstance(fam, str) and fam.strip():
                        return fam
    raise GateError("no family-only open set item to copy for the family canary")


def default_runner(cmd: Sequence[str]) -> subprocess.CompletedProcess:
    return subprocess.run(list(cmd), cwd=str(ROOT), capture_output=True, text=True, check=False)


def run_gate(dataset_dir: Path, *, sets: Path = LAYER1_SETS, chunks: Path = DEFAULT_CHUNKS, inject_canary: bool = False,
             inject_family_canary: bool = False,
             runner: Callable[[Sequence[str]], subprocess.CompletedProcess] = default_runner) -> GateResult:
    spec = json.loads(Path(sets).read_text(encoding="utf-8"))
    check_sets_spec(spec)
    cands = load_candidates(dataset_dir)
    if inject_canary:
        cands.append({"id": CANARY_ID, "question": canary_text(spec), "family": CANARY_FAMILY})
    if inject_family_canary:
        cands.append({"id": FAMILY_CANARY_ID, "question": FAMILY_CANARY_TEXT, "family": family_canary_family(spec)})
    with tempfile.TemporaryDirectory(prefix="noul-overlap-") as tmp:
        cpath = Path(tmp) / "candidates.jsonl"
        spath = Path(tmp) / "scenarios.jsonl"
        hpath = Path(tmp) / "hits.jsonl"
        cpath.write_text("".join(json.dumps({"id": c["id"], "question": c["question"]}, sort_keys=True) + "\n"
                                 for c in cands), encoding="utf-8")
        spath.write_text("".join(json.dumps({"id": c["id"], "family": c["family"]}, sort_keys=True) + "\n"
                                 for c in cands), encoding="utf-8")
        proc = runner([sys.executable, str(OVERLAP_SCRIPT), str(cpath), "--scenarios", str(spath), "--sets", str(sets),
                       "--chunks", str(chunks), "--hits", str(hpath)])
        problems: List[str] = []
        if proc.returncode != 0:
            problems.append(f"m8_overlap exited {proc.returncode}")
        hits = []
        if hpath.is_file():
            hits = [json.loads(l) for l in hpath.read_text(encoding="utf-8").splitlines() if l.strip()]
        elif proc.returncode == 0:
            problems.append("m8_overlap wrote no hits file")
    items = {}
    for line in (proc.stdout or "").splitlines():
        m = SET_LINE.match(line)
        if m:
            items[m.group(1)] = int(m.group(2))
    for s in spec["sets"]:
        got = items.get(s["name"], 0)
        if got < 1:
            problems.append(f"open set {s['name']} was not read (0 items)")
        elif got != s.get("n_items"):
            problems.append(f"open set {s['name']} read {got} items, the sets file says {s.get('n_items')}")
    if hits:
        problems.append(f"{len(hits)} overlap hits")
    return GateResult(ok=not problems, candidates=len(cands), hits=hits, items_per_set=items,
                      deferred=list(spec.get("deferred_to_layer2") or []), canary=inject_canary, problems=problems,
                      family_canary=inject_family_canary)


def main(argv: Optional[Sequence[str]] = None) -> int:
    p = argparse.ArgumentParser(description="Layer-1 open-set overlap gate of the #72 probe dataset.")
    p.add_argument("dataset_dir", type=Path)
    p.add_argument("--sets", type=Path, default=LAYER1_SETS)
    p.add_argument("--chunks", type=Path, default=DEFAULT_CHUNKS)
    p.add_argument("--inject-canary", action="store_true", help="add a copy of an open eval item; the gate must fail")
    p.add_argument("--inject-family-canary", action="store_true",
                   help="add unrelated text with a B4 family; the gate must fail on a family hit")
    p.add_argument("--write-exclusions", type=Path, default=None,
                   help="write the hit subjects (SHA-256) to this file for the builder to leave out")
    a = p.parse_args(argv)
    try:
        r = run_gate(a.dataset_dir, sets=a.sets, chunks=a.chunks, inject_canary=a.inject_canary,
                     inject_family_canary=a.inject_family_canary)
    except GateError as e:
        print(f"noul-overlap: refused: {e}", file=sys.stderr)
        return 2
    canaries = [n for n, on in (("text", r.canary), ("family", r.family_canary)) if on]
    print(f"noul-overlap: candidates {r.candidates} (canary {', '.join(canaries) or 'none'}; families sent with --scenarios)")
    for name in sorted(r.items_per_set):
        print(f"noul-overlap: open set {name}: items read {r.items_per_set[name]}")
    for d in r.deferred:
        print(f"noul-overlap: deferred to Layer 2: {d['name']} ({d['reason']})")
    for h in r.hits:
        print(f"noul-overlap: HIT {h['candidate_id']} ~ {h['set']}:{h['eval_id']} {h['check']} {h['score']}")
    print(f"noul-overlap: hits {len(r.hits)}; {'PASS' if r.ok else 'FAIL: ' + '; '.join(r.problems)}")
    if a.write_exclusions is not None:
        try:
            n = write_exclusions(r, a.dataset_dir, a.sets, a.chunks, a.write_exclusions)
        except GateError as e:
            print(f"noul-overlap: refused: {e}", file=sys.stderr)
            return 2
        print(f"noul-overlap: wrote {n} excluded subjects")
    return 0 if r.ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
