"""Kafka SRE Ontology integration (0.2.0 Slice 2 snapshot).

Vendored from aywengo/kafka-sre-ontology at commit a21afac5cf4261274500fb6f5e83b0b5f7709aea
(see PROVENANCE.json for the per-file hashes). Provides pinned read-only schemas and
operational specifications for ownership, actions, causal graph and capability-scoped
read-only collectors with zero runtime network calls. Only the data and schemas are vendored;
upstream ksre/actions.py and ksre/causal.py are not (they import ksre.schemas and jsonschema).
"""

from __future__ import annotations

import json
import os
import re
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import yaml

SOURCE_COMMIT = "a21afac5cf4261274500fb6f5e83b0b5f7709aea"
VERSION = "0.2.0"
SLICE = "Slice 2"

_HERE = Path(__file__).resolve().parent

# Cached documents
_CACHED_OWNERSHIP: Optional[Dict[str, Any]] = None
_CACHED_COLLECTORS: Optional[Dict[str, Any]] = None
_CACHED_SCHEMAS: Dict[str, Dict[str, Any]] = {}


def get_ontology_dir() -> Path:
    """Return the ontology root directory.

    Precedence:
    1. Explicit KSRE_ONTOLOGY_PATH environment variable override.
    2. External ksre checkout/package if installed and available.
    3. Pinned vendored directory snapshot inside kafka_sre_rag/ontology/.
    """
    override = os.environ.get("KSRE_ONTOLOGY_PATH")
    if override:
        p = Path(override).expanduser().resolve()
        if p.exists():
            return p

    try:
        import ksre.schemas  # type: ignore
        ksre_schema_dir = ksre.schemas.schema_dir()
        if ksre_schema_dir and ksre_schema_dir.parent.exists():
            return ksre_schema_dir.parent
    except Exception:
        pass

    return _HERE


def get_schema_dir() -> Path:
    base = get_ontology_dir()
    candidates = [base / "schema", base]
    for c in candidates:
        if (c / "conditional-fact.schema.json").is_file():
            return c
    return _HERE / "schema"


def get_operational_dir() -> Path:
    base = get_ontology_dir()
    candidates = [base / "operational", base]
    for c in candidates:
        if (c / "ownership.yaml").is_file():
            return c
    return _HERE / "operational"


def load_ownership_doc(path: Optional[str | Path] = None) -> Dict[str, Any]:
    global _CACHED_OWNERSHIP
    if path:
        with open(path, encoding="utf-8") as fh:
            return yaml.safe_load(fh)
    if _CACHED_OWNERSHIP is None:
        p = get_operational_dir() / "ownership.yaml"
        with open(p, encoding="utf-8") as fh:
            _CACHED_OWNERSHIP = yaml.safe_load(fh)
    return _CACHED_OWNERSHIP


def load_collectors_doc(path: Optional[str | Path] = None) -> Dict[str, Any]:
    global _CACHED_COLLECTORS
    if path:
        with open(path, encoding="utf-8") as fh:
            return yaml.safe_load(fh)
    if _CACHED_COLLECTORS is None:
        p = get_operational_dir() / "collectors.yaml"
        with open(p, encoding="utf-8") as fh:
            _CACHED_COLLECTORS = yaml.safe_load(fh)
    return _CACHED_COLLECTORS


class OntologyPinError(RuntimeError):
    """A vendored ontology file does not match its sha256 in PROVENANCE.json, or is not listed there (M9-1)."""


def _provenance_files() -> Dict[str, str]:
    """The per-file sha256 pins of PROVENANCE.json (relative path -> hex digest)."""
    try:
        with open(_HERE / "PROVENANCE.json", encoding="utf-8") as fh:
            files = json.load(fh)["files"]
    except (OSError, ValueError, KeyError, TypeError) as e:
        raise OntologyPinError(f"cannot read the ontology pins in PROVENANCE.json ({type(e).__name__})") from None
    if not isinstance(files, dict):
        raise OntologyPinError("PROVENANCE.json has no per-file pins")
    return files


def pinned_path(rel: str, path: Optional[str | Path] = None) -> Path:
    """M9-1: the vendored file `rel` (for example "operational/actions.yaml"), after its sha256 was compared with
    PROVENANCE.json. `path` reads another copy instead; it must carry the same pinned bytes. Never consults
    KSRE_ONTOLOGY_PATH or an installed ksre: the hash pin stands in for schema validation, so the pinned file is the one
    read. Raises OntologyPinError on a missing pin, a missing file or a mismatch."""
    import hashlib
    want = _provenance_files().get(rel)
    if not want:
        raise OntologyPinError(f"{rel} has no pin in PROVENANCE.json")
    p = Path(path) if path else _HERE / rel
    try:
        got = hashlib.sha256(p.read_bytes()).hexdigest()
    except OSError as e:
        raise OntologyPinError(f"cannot read the pinned ontology file {rel} ({type(e).__name__})") from None
    if got != want:
        raise OntologyPinError(f"{rel} does not match its pin in PROVENANCE.json (sha256 {got[:12]}..., "
                               f"pinned {want[:12]}...)")
    return p


def _unique_ids(items: Any, what: str) -> None:
    seen: set = set()
    for it in items or []:
        iid = it.get("id") if isinstance(it, dict) else None
        if iid in seen:
            raise ValueError(f"Duplicate {what} id {iid!r} in the ontology document")
        seen.add(iid)


def load_actions_doc(path: Optional[str | Path] = None) -> Dict[str, Any]:
    """M9-1: Slice 2's operational/actions.yaml, read from the pinned vendored file (see pinned_path). Raises
    OntologyPinError on a hash mismatch and ValueError on a duplicate action id."""
    p = pinned_path("operational/actions.yaml", path)
    with open(p, encoding="utf-8") as fh:
        doc = yaml.safe_load(fh) or {}
    if not isinstance(doc, dict) or not isinstance(doc.get("actions"), list):
        raise ValueError("actions.yaml has no list of actions")
    _unique_ids(doc["actions"], "action")
    return doc


def load_causal_doc(path: Optional[str | Path] = None) -> Dict[str, Any]:
    """M9-1: Slice 2's operational/causal.yaml, read from the pinned vendored file (see pinned_path). Raises
    OntologyPinError on a hash mismatch and ValueError on a duplicate node id (symptoms, intermediate states and root
    causes share one id space)."""
    p = pinned_path("operational/causal.yaml", path)
    with open(p, encoding="utf-8") as fh:
        doc = yaml.safe_load(fh) or {}
    if not isinstance(doc, dict):
        raise ValueError("causal.yaml is not a mapping")
    nodes: List[Any] = []
    for key in ("symptoms", "intermediate_states", "root_causes"):
        nodes.extend(doc.get(key) or [])
    _unique_ids(nodes, "causal node")
    return doc


def load_schema(name: str, path: Optional[str | Path] = None) -> Dict[str, Any]:
    if not name.endswith(".json"):
        name = f"{name}.schema.json"
    if path:
        with open(path, encoding="utf-8") as fh:
            return json.load(fh)
    if name not in _CACHED_SCHEMAS:
        p = get_schema_dir() / name
        with open(p, encoding="utf-8") as fh:
            _CACHED_SCHEMAS[name] = json.load(fh)
    return _CACHED_SCHEMAS[name]


# Deterministic validation for conditional facts without external dependencies
_FACT_ID_RE = re.compile(r"^[a-z][a-z0-9-]*:fact/[A-Za-z0-9][A-Za-z0-9-]*(/[A-Za-z0-9][A-Za-z0-9-]*)*$")
_COLLECTOR_ID_RE = re.compile(r"^[a-z][a-z0-9-]*:collector/[a-z0-9-]+$")
_RFC3339_REGEX = re.compile(
    r"^(\d{4})-(0[1-9]|1[0-2])-(0[1-9]|[12]\d|3[01])"
    r"[Tt ]([01]\d|2[0-3]):([0-5]\d):([0-5]\d)(\.\d+)?"
    r"([Zz]|[+-]([01]\d|2[0-3]):[0-5]\d)$"
)


def is_strict_rfc3339(val: Any) -> bool:
    if not isinstance(val, str):
        return True
    if not _RFC3339_REGEX.match(val):
        return False
    try:
        from datetime import datetime as _dt
        s = val.replace("z", "Z")
        s = s[:-1] + "+00:00" if s.endswith("Z") else s
        dt = _dt.fromisoformat(s)
        return dt.tzinfo is not None
    except Exception:
        return False


_KSRE_FORMAT_CHECKER = None
try:
    from jsonschema import FormatChecker  # type: ignore
    _KSRE_FORMAT_CHECKER = FormatChecker()
    _KSRE_FORMAT_CHECKER.checks("date-time")(is_strict_rfc3339)
except Exception:
    pass


def validate_conditional_fact(fact: Dict[str, Any]) -> Tuple[bool, List[str]]:
    """Validate a conditional fact record against schema invariants.

    Returns (is_valid, errors).
    Checks all required fields, constraints, types, and ensures grants_write_authority is strictly False.
    """
    errors: List[str] = []

    # Optional jsonschema check when jsonschema library is available
    try:
        from jsonschema import Draft202012Validator  # type: ignore
        schema = load_schema("conditional-fact")
        v = Draft202012Validator(schema, format_checker=_KSRE_FORMAT_CHECKER)
        js_errors = [e.message for e in v.iter_errors(fact)]
        if js_errors:
            errors.extend(js_errors)
            return False, errors
    except ImportError:
        pass

    # Built-in strict validation
    if not isinstance(fact, dict):
        return False, ["Fact must be a dictionary"]

    # Check top-level required fields
    required_fields = [
        "id", "target", "claim", "applies_when", "observed_at",
        "max_age_seconds", "evidence_ref", "preconditions",
        "contraindications", "grants_write_authority"
    ]
    for rf in required_fields:
        if rf not in fact:
            errors.append(f"Missing required field: '{rf}'")

    # Extra fields check (additionalProperties: false)
    allowed_fields = set(required_fields) | {"ownership_observation"}
    extra = set(fact.keys()) - allowed_fields
    if extra:
        errors.append(f"Disallowed extra properties: {sorted(extra)}")

    # grants_write_authority MUST be strictly False (const: false)
    if fact.get("grants_write_authority") is not False:
        errors.append("grants_write_authority must be strictly False (write authority is prohibited)")

    # id pattern
    fact_id = fact.get("id")
    if not isinstance(fact_id, str) or not _FACT_ID_RE.match(fact_id):
        errors.append(f"Invalid fact id: {fact_id!r}")

    # claim
    claim = fact.get("claim")
    if not isinstance(claim, str) or len(claim.strip()) == 0:
        errors.append("claim must be a non-empty string")

    # target validation
    target = fact.get("target")
    if not isinstance(target, dict):
        errors.append("target must be a dictionary")
    else:
        for t_req in ["cluster", "namespace", "kind", "name"]:
            val = target.get(t_req)
            if not isinstance(val, str) or len(val.strip()) == 0:
                errors.append(f"target.{t_req} must be a non-empty string")
        extra_t = set(target.keys()) - {"cluster", "namespace", "kind", "name", "api_group"}
        if extra_t:
            errors.append(f"target has disallowed properties: {sorted(extra_t)}")

    # applies_when
    applies = fact.get("applies_when")
    if not isinstance(applies, dict) or len(applies) == 0:
        errors.append("applies_when must be a non-empty dictionary")
    else:
        if "kraft_mode" in applies and applies["kraft_mode"] not in ("kraft", "zookeeper", "both"):
            errors.append(f"Invalid applies_when.kraft_mode: {applies['kraft_mode']!r}")
        if "sync_state" in applies and applies["sync_state"] not in ("Synced", "OutOfSync", "Unknown"):
            errors.append(f"Invalid applies_when.sync_state: {applies['sync_state']!r}")
        if "storage_types" in applies:
            if not isinstance(applies["storage_types"], list) or not all(st in ("ephemeral", "persistent-claim", "jbod") for st in applies["storage_types"]):
                errors.append(f"Invalid applies_when.storage_types: {applies['storage_types']!r}")
        if "storage_expansion_supported" in applies and not isinstance(applies["storage_expansion_supported"], bool):
            errors.append("applies_when.storage_expansion_supported must be boolean")

    # observed_at RFC 3339 date-time format
    obs = fact.get("observed_at")
    if not isinstance(obs, str) or not is_strict_rfc3339(obs):
        errors.append(f"observed_at must be an RFC 3339 date-time string: {obs!r}")

    # max_age_seconds
    max_age = fact.get("max_age_seconds")
    if not isinstance(max_age, int) or isinstance(max_age, bool) or max_age < 1:
        errors.append("max_age_seconds must be an integer >= 1")

    # evidence_ref
    ev = fact.get("evidence_ref")
    if not isinstance(ev, dict):
        errors.append("evidence_ref must be a dictionary")
    else:
        coll_id = ev.get("collector_id")
        if not isinstance(coll_id, str) or not _COLLECTOR_ID_RE.match(coll_id):
            errors.append(f"evidence_ref.collector_id invalid: {coll_id!r}")
        else:
            try:
                doc = load_collectors_doc()
                known_ids = {c["id"] for c in doc.get("collectors", []) if isinstance(c, dict) and "id" in c}
                if known_ids and coll_id not in known_ids:
                    errors.append(f"evidence_ref.collector_id {coll_id!r} is not registered in operational/collectors.yaml")
            except Exception:
                pass
        ref = ev.get("ref")
        if not isinstance(ref, str) or len(ref.strip()) == 0:
            errors.append("evidence_ref.ref must be a non-empty string")
        extra_ev = set(ev.keys()) - {"collector_id", "ref", "digest"}
        if extra_ev:
            errors.append(f"evidence_ref has disallowed properties: {sorted(extra_ev)}")

    # ownership_observation
    obs_block = fact.get("ownership_observation")
    if obs_block is not None:
        if not isinstance(obs_block, dict):
            errors.append("ownership_observation must be a dictionary")
        else:
            if "sync_state" in obs_block and obs_block["sync_state"] not in ("Synced", "OutOfSync", "Unknown"):
                errors.append(f"Invalid ownership_observation.sync_state: {obs_block['sync_state']!r}")
            extra_obs = set(obs_block.keys()) - {
                "git_source",
                "gitops_application",
                "reconciling_controller",
                "owned_live_resource",
                "parent_reference",
                "sync_state",
            }
            if extra_obs:
                errors.append(f"ownership_observation has disallowed properties: {sorted(extra_obs)}")
            pref = obs_block.get("parent_reference")
            if pref is not None:
                if not isinstance(pref, dict):
                    errors.append("ownership_observation.parent_reference must be a dictionary")
                else:
                    for p_req in ["kind", "name"]:
                        val = pref.get(p_req)
                        if not isinstance(val, str) or len(val.strip()) == 0:
                            errors.append(f"ownership_observation.parent_reference.{p_req} must be a non-empty string")
                    extra_p = set(pref.keys()) - {"cluster", "namespace", "api_group", "kind", "name", "uid"}
                    if extra_p:
                        errors.append(f"ownership_observation.parent_reference has disallowed properties: {sorted(extra_p)}")

    # preconditions and contraindications
    for array_field in ["preconditions", "contraindications"]:
        arr = fact.get(array_field)
        if not isinstance(arr, list) or not all(isinstance(x, str) and len(x.strip()) > 0 for x in arr):
            errors.append(f"{array_field} must be a list of non-empty strings")

    return (len(errors) == 0), errors
