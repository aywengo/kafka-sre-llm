"""Causal diagnostic planner over the vendored operational graph.

The traversal is the one in aywengo/kafka-sre-ontology at
a21afac5cf4261274500fb6f5e83b0b5f7709aea (src/ksre/causal.py): Kahn's algorithm
with a lexicographic tie-break. The same documents produce the same collectors,
prohibited actions, states, root causes and investigation steps as that
commit's tests. Two differences, required here: an unknown symptom raises
UnknownSymptomError, and a cycle raises CausalCycleError.

The graph file is kafka_sre_rag/ontology/operational/causal.yaml. Its sha256 is
checked against kafka_sre_rag/ontology/PROVENANCE.json before any parse.
"""

from __future__ import annotations

import hashlib
import json
import re
from collections import deque
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Optional

import yaml

UPSTREAM_COMMIT = "a21afac5cf4261274500fb6f5e83b0b5f7709aea"
_REL = "operational/causal.yaml"
_ONTOLOGY = Path(__file__).resolve().parent / "ontology"

# Phrases matched on their own, besides each symptom's label and description.
# Short on purpose: a review can read every line. Matching is case-insensitive
# and ignores punctuation, and a short token matches only as a whole word.
SYMPTOM_KEYWORDS: dict[str, tuple[str, ...]] = {
    "ksre:symptom/urp-spike": (
        "under-replicated",
        "under replicated",
        "urp",
    ),
    "ksre:symptom/consumer-lag-spike": (
        "consumer lag",
        "consumer-lag",
        "lag spike",
    ),
    "ksre:symptom/tls-handshake-failure": (
        "tls handshake",
        "ssl handshake",
        "handshake failure",
        "sslhandshakeexception",
    ),
    "ksre:symptom/broker-crashloop": (
        "crashloopbackoff",
        "crashloop",
        "crash loop",
    ),
    "ksre:symptom/producer-serialization-error": (
        "serialization error",
        "serialisation error",
        "schema registry",
    ),
}


class CausalPlanError(Exception):
    """A planner failure. Subclasses name the pin, an unknown symptom, or a cycle."""


class CausalPinError(CausalPlanError):
    """causal.yaml was not parsed: the pin is missing, unreadable, or does not match."""


class UnknownSymptomError(CausalPlanError):
    """The id is not a symptom in the causal document."""


class CausalCycleError(CausalPlanError):
    """The nodes upstream of the symptom are not a DAG, so Kahn's algorithm stopped."""


@dataclass
class DiagnosticPlan:
    """One symptom's investigation. grants_write_authority is always False: planning never grants a write."""

    symptom_id: str
    grants_write_authority: bool
    verification_collectors: list
    prohibited_premature_actions: list
    upstream_states: list
    candidate_root_causes: list
    ordered_investigation_steps: list
    nodes: list
    explanation: str

    def upstream_dict(self) -> dict[str, Any]:
        """The fields plan_diagnostic_investigation returned at the upstream commit, without node order."""
        return {
            "symptom_id": self.symptom_id,
            "grants_write_authority": self.grants_write_authority,
            "verification_collectors": self.verification_collectors,
            "prohibited_premature_actions": self.prohibited_premature_actions,
            "upstream_states": self.upstream_states,
            "candidate_root_causes": self.candidate_root_causes,
            "ordered_investigation_steps": self.ordered_investigation_steps,
            "explanation": self.explanation,
        }


def load_pinned_doc(path: Optional[Path] = None) -> dict[str, Any]:
    """Read causal.yaml only after its sha256 matches PROVENANCE.json. A mismatch raises CausalPinError and does not parse."""
    try:
        prov = json.loads((_ONTOLOGY / "PROVENANCE.json").read_text(encoding="utf-8"))
        want = prov["files"][_REL]
        if not isinstance(want, str) or len(want) != 64:
            raise CausalPinError(f"{_REL} has no sha256 pin in PROVENANCE.json")
        raw = Path(path if path is not None else _ONTOLOGY / _REL).read_bytes()
    except CausalPinError:
        raise
    except (OSError, ValueError, KeyError, TypeError):
        raise CausalPinError(f"cannot check {_REL} against its pin in PROVENANCE.json") from None
    got = hashlib.sha256(raw).hexdigest()
    if got != want:
        raise CausalPinError(
            f"{_REL} does not match its pin in PROVENANCE.json (sha256 {got[:12]}, pinned {want[:12]})"
        )
    try:
        doc = yaml.safe_load(raw.decode("utf-8"))
    except (UnicodeDecodeError, yaml.YAMLError):
        raise ValueError(f"{_REL} matched its pin but is not valid YAML") from None
    if not isinstance(doc, dict):
        raise ValueError("causal.yaml is not a mapping")
    return doc


def _reject_duplicate_nodes(doc: dict[str, Any]) -> None:
    seen: set[str] = set()
    for cat in ("symptoms", "intermediate_states", "root_causes"):
        for n in doc.get(cat, []) or []:
            nid = n.get("id")
            if nid in seen:
                raise ValueError(f"Duplicate causal node id {nid!r} in causal document")
            seen.add(nid)


def plan_diagnostic_investigation(causal_doc: Optional[dict[str, Any]], symptom_id: str) -> DiagnosticPlan:
    """Upstream plan_diagnostic_investigation, plus a cycle error and an unknown-symptom error.

    causal_doc None loads the pinned vendored file. The returned steps, collectors, actions, states and
    root causes match the upstream function on every document its tests pass in.
    """
    if not isinstance(symptom_id, str):
        raise UnknownSymptomError(f"unknown symptom {symptom_id!r}")
    if causal_doc is None:
        causal_doc = load_pinned_doc()
    if not isinstance(causal_doc, dict):
        raise ValueError("causal document must be a mapping")
    _reject_duplicate_nodes(causal_doc)

    symptoms = {s["id"]: s for s in causal_doc.get("symptoms", [])}
    states = {s["id"]: s for s in causal_doc.get("intermediate_states", [])}
    root_causes = {r["id"]: r for r in causal_doc.get("root_causes", [])}
    edges = causal_doc.get("edges", [])

    if symptom_id not in symptoms:
        raise UnknownSymptomError(f"unknown symptom {symptom_id!r}")

    incoming: dict[str, list] = {}
    for edge in edges:
        incoming.setdefault(edge["to"], []).append(edge)

    queue: deque[str] = deque([symptom_id])
    reachable_nodes: set[str] = set()
    while queue:
        curr = queue.popleft()
        if curr in reachable_nodes:
            continue
        reachable_nodes.add(curr)
        for edge in incoming.get(curr, []):
            src = edge["from"]
            if src not in reachable_nodes:
                queue.append(src)

    subgraph_edges = [
        edge for edge in edges if edge["from"] in reachable_nodes and edge["to"] in reachable_nodes
    ]

    in_degree = {node: 0 for node in reachable_nodes}
    adj: dict[str, list] = {node: [] for node in reachable_nodes}
    for edge in subgraph_edges:
        in_degree[edge["to"]] += 1
        adj[edge["from"]].append(edge)

    ready_nodes = sorted(node for node in reachable_nodes if in_degree[node] == 0)
    topo_rank: dict[str, int] = {}
    ordered_nodes: list[str] = []
    rank = 0
    while ready_nodes:
        curr = ready_nodes.pop(0)
        ordered_nodes.append(curr)
        topo_rank[curr] = rank
        rank += 1
        for edge in sorted(adj[curr], key=lambda e: (e["to"], e.get("condition", ""))):
            target = edge["to"]
            in_degree[target] -= 1
            if in_degree[target] == 0:
                ready_nodes.append(target)
                ready_nodes.sort()

    if len(topo_rank) != len(reachable_nodes):
        left = sorted(reachable_nodes - set(topo_rank))
        raise CausalCycleError("causal cycle: nodes not ordered: " + ", ".join(left))

    sorted_steps = sorted(
        subgraph_edges,
        key=lambda e: (
            topo_rank.get(e["from"], 0),
            topo_rank.get(e["to"], 0),
            e["from"],
            e["to"],
            e.get("condition", ""),
        ),
    )

    collectors: list[str] = []
    seen_collectors: set[str] = set()
    prohibited_actions: list[str] = []
    seen_actions: set[str] = set()
    investigation_steps: list[dict[str, Any]] = []
    for edge in sorted_steps:
        col = edge.get("verification_collector")
        if col and col not in seen_collectors:
            seen_collectors.add(col)
            collectors.append(col)
        for act in edge.get("prohibited_premature_actions", []):
            if act not in seen_actions:
                seen_actions.add(act)
                prohibited_actions.append(act)
        investigation_steps.append({
            "from": edge["from"],
            "to": edge["to"],
            "condition": edge["condition"],
            "verification_collector": col,
            "prohibited_premature_actions": list(edge.get("prohibited_premature_actions", [])),
        })

    candidate_root_causes = sorted(nid for nid in reachable_nodes if nid in root_causes)
    upstream_states = sorted(nid for nid in reachable_nodes if nid in states)
    explanation = (
        f"For symptom {symptom_id}, identified {len(candidate_root_causes)} candidate root cause(s) "
        f"and {len(upstream_states)} intermediate state(s). "
        f"Recommended {len(collectors)} verification collector(s) while prohibiting "
        f"{len(prohibited_actions)} premature action(s)."
    )
    return DiagnosticPlan(
        symptom_id=symptom_id,
        grants_write_authority=False,
        verification_collectors=collectors,
        prohibited_premature_actions=prohibited_actions,
        upstream_states=upstream_states,
        candidate_root_causes=candidate_root_causes,
        ordered_investigation_steps=investigation_steps,
        nodes=ordered_nodes,
        explanation=explanation,
    )


def plan(symptom_id: str, doc: Optional[dict[str, Any]] = None) -> list[str]:
    """Investigation node ids for one symptom, Kahn order, lexicographic tie-break.

    Causes come before the states they feed. The symptom itself is last when every
    upstream edge points at it. doc None uses the pinned vendored graph.
    """
    return list(plan_diagnostic_investigation(doc, symptom_id).nodes)


def _norm(text: str) -> str:
    """Lower case, punctuation to spaces, one space at each end, so a phrase matches a whole span."""
    lowered = text.casefold()
    cleaned = re.sub(r"[^a-z0-9]+", " ", lowered)
    return " " + " ".join(cleaned.split()) + " "


def _phrase_in(hay: str, phrase: str) -> bool:
    if not phrase or not str(phrase).strip():
        return False
    return _norm(phrase) in hay


def detect_symptoms(text: str) -> list[str]:
    """Symptom ids whose label, description, or keyword phrase occurs in text. None of them: an empty list.

    Order is the order of symptoms in the pinned causal.yaml. The match does not use a model.
    """
    if not isinstance(text, str):
        raise TypeError(f"question text must be a str, got {type(text).__name__}")
    if not text.strip():
        return []
    doc = load_pinned_doc()
    _reject_duplicate_nodes(doc)
    symptoms = [s for s in doc.get("symptoms", []) if isinstance(s, dict) and isinstance(s.get("id"), str)]
    known = {s["id"] for s in symptoms}
    missing = [sid for sid in SYMPTOM_KEYWORDS if sid not in known]
    if missing:
        raise ValueError("keyword table names unknown symptoms: " + ", ".join(missing))
    hay = _norm(text)
    found = []
    for symptom in symptoms:
        sid = symptom["id"]
        if (_phrase_in(hay, symptom.get("label") or "")
                or _phrase_in(hay, symptom.get("description") or "")
                or any(_phrase_in(hay, phrase) for phrase in SYMPTOM_KEYWORDS.get(sid, ()))):
            found.append(sid)
    return found


def expansion_queries(symptom_ids: list[str], doc: Optional[dict[str, Any]] = None) -> list[str]:
    """One query for each node label and each node description, in investigation order.

    Symptoms are planned in the order given. A node id, or an identical query string, is emitted once.
    """
    if not symptom_ids:
        return []
    if doc is None:
        doc = load_pinned_doc()
    by_id: dict[str, dict] = {}
    for key in ("symptoms", "intermediate_states", "root_causes"):
        for node in doc.get(key, []) or []:
            if isinstance(node, dict) and isinstance(node.get("id"), str):
                by_id[node["id"]] = node
    queries: list[str] = []
    seen_nodes: set[str] = set()
    seen_text: set[str] = set()
    for sid in symptom_ids:
        for nid in plan(sid, doc):
            if nid in seen_nodes:
                continue
            seen_nodes.add(nid)
            node = by_id.get(nid)
            if node is None:
                continue
            for raw in (node.get("label") or "", node.get("description") or ""):
                query = " ".join(str(raw).split())
                if not query or query in seen_text:
                    continue
                seen_text.add(query)
                queries.append(query)
    return queries
