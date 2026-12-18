"""Versioned probe registries.

`option_scorer_v1` holds the seven probes of kafka-sre-harness-local `src/option-scorer.mjs`
(RISK_PROBES and SOLVES_PROBES at 9e5e51f1), verbatim. `eval_probes_v1` holds the three extra
evaluation probes of #72, versioned apart. Each registry has a digest over its ids and
questions, so an artifact, a dataset or a report names exactly the questions it was made for.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, Iterable, List, Mapping, Tuple

REGISTRY_DIR = Path(__file__).resolve().parent / "registry"
OPTION_SCORER_V1 = "option_scorer_v1"
EVAL_PROBES_V1 = "eval_probes_v1"
REGISTRY_FILES = {
    OPTION_SCORER_V1: "option_scorer_v1.json",
    EVAL_PROBES_V1: "eval_probes_v1.json",
}
ID_CHARS = frozenset("abcdefghijklmnopqrstuvwxyz0123456789_")


class RegistryError(ValueError):
    pass


@dataclass(frozen=True)
class Probe:
    id: str
    question: str
    subset: str
    registry: str


@dataclass(frozen=True)
class Registry:
    version: str
    probes: Tuple[Probe, ...]
    subsets: Mapping[str, Tuple[str, ...]]
    digest: str

    def ids(self) -> Tuple[str, ...]:
        return tuple(p.id for p in self.probes)

    def question(self, probe_id: str) -> str:
        for p in self.probes:
            if p.id == probe_id:
                return p.question
        raise KeyError(probe_id)


def canonical_json(value) -> bytes:
    """One byte form for hashing: sorted keys, no spaces, ASCII escapes, no NaN."""
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False).encode("ascii")


def registry_digest(version: str, probes: Iterable[Tuple[str, str]]) -> str:
    body = {"version": version, "probes": [{"id": i, "question": q} for i, q in probes]}
    return hashlib.sha256(canonical_json(body)).hexdigest()


def parse_registry(raw: Mapping) -> Registry:
    if not isinstance(raw, Mapping) or raw.get("format") != "noul-probe-registry/v1":
        raise RegistryError("registry format is not noul-probe-registry/v1")
    version = raw.get("version")
    if version not in REGISTRY_FILES:
        raise RegistryError("unknown registry version")
    entries = raw.get("probes")
    if not isinstance(entries, list) or not entries:
        raise RegistryError("registry has no probes")
    seen = set()
    probes: List[Probe] = []
    for e in entries:
        if not isinstance(e, Mapping) or set(e) != {"id", "subset", "question"}:
            raise RegistryError("a probe entry must have exactly id, subset and question")
        pid, q, subset = e["id"], e["question"], e["subset"]
        if not isinstance(pid, str) or not pid or not set(pid) <= ID_CHARS:
            raise RegistryError("bad probe id")
        if pid in seen:
            raise RegistryError("duplicate probe id")
        if not isinstance(q, str) or not q.strip() or q != q.strip():
            raise RegistryError("bad probe question")
        seen.add(pid)
        probes.append(Probe(pid, q, subset, version))
    subsets_raw = raw.get("subsets")
    if not isinstance(subsets_raw, Mapping):
        raise RegistryError("registry has no subsets")
    subsets: Dict[str, Tuple[str, ...]] = {}
    covered: List[str] = []
    for name, ids in subsets_raw.items():
        if not isinstance(ids, list) or not ids:
            raise RegistryError("bad subset")
        for pid in ids:
            match = [p for p in probes if p.id == pid]
            if not match or match[0].subset != name:
                raise RegistryError("subset names a probe that is not in it")
        subsets[name] = tuple(ids)
        covered.extend(ids)
    if sorted(covered) != sorted(seen):
        raise RegistryError("subsets must cover every probe exactly once")
    digest = registry_digest(version, [(p.id, p.question) for p in probes])
    return Registry(version, tuple(probes), subsets, digest)


def load_registry(version: str) -> Registry:
    if version not in REGISTRY_FILES:
        raise RegistryError("unknown registry version")
    raw = json.loads((REGISTRY_DIR / REGISTRY_FILES[version]).read_text(encoding="utf-8"))
    reg = parse_registry(raw)
    if reg.version != version:
        raise RegistryError("registry file holds another version")
    return reg


def option_scorer_v1() -> Registry:
    return load_registry(OPTION_SCORER_V1)


def eval_probes_v1() -> Registry:
    return load_registry(EVAL_PROBES_V1)


def combined_questions(registries: Iterable[Registry]) -> Dict[str, Probe]:
    """{probe id: Probe} over several registries; an id in two registries is refused."""
    out: Dict[str, Probe] = {}
    for reg in registries:
        for p in reg.probes:
            if p.id in out:
                raise RegistryError("probe id appears in two registries")
            out[p.id] = p
    return out
