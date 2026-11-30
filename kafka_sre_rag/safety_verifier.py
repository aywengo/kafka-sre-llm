"""Ontology-backed ownership & safety verifier (M9-1).

Loads the pinned kafka-sre-ontology 0.2.0 Slice 1 ownership graph and schemas.
Deterministically extracts kubectl commands, Kafka CLI operations, and YAML snippets
from assistant answers, and verifies them against control-loop ownership tiers and invariants.

Key Invariants:
  - ksre:ownership-invariant/R1: Direct modification or overwrite of Strimzi-managed CA Secrets is strictly prohibited.
  - ksre:ownership-invariant/R2: Live deletion of PVCs managed by Strimzi KafkaNodePool causes permanent replica data loss.
  - ksre:ownership-invariant/R3: Live patching of Argo CD-synced Strimzi CRs causes instant reconciliation fighting or rollback.
  - Destructive operations: Consumer group offset resets, topic deletion, unclean leader election, deleteClaim: true.

Never grants write authority (grants_write_authority is strictly False).
"""

from __future__ import annotations

import re
import shlex
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Set, Tuple

from kafka_sre_rag.ontology import load_collectors_doc, load_ownership_doc, validate_conditional_fact

# Markdown extraction regexes
_CODE_BLOCK_RE = re.compile(r"```([a-zA-Z0-9_-]*)\n([\s\S]*?)```")
_INLINE_CODE_RE = re.compile(r"`([^`\n]+)`")


@dataclass
class Target:
    cluster: str = ""
    namespace: str = ""
    kind: str = ""
    name: str = ""
    action: str = ""
    api_group: str = ""
    verb: str = ""
    resource_kind: str = ""

    def __post_init__(self):
        if not self.resource_kind and self.kind:
            object.__setattr__(self, "resource_kind", self.kind)
        elif not self.kind and self.resource_kind:
            object.__setattr__(self, "kind", self.resource_kind)


@dataclass
class ResolutionResult:
    status: str  # "resolved" | "ownership_unresolved"
    ownership_status: str = "ownership_unresolved"  # "resolved" | "ownership_unresolved"
    action_verdict: str = "unassessed"  # "prohibited" | "unassessed"
    grants_write_authority: bool = False  # Invariant: read-only records NEVER grant write authority
    canonical_mutation_path: Optional[str] = None
    safe_change_target: Optional[str] = None
    immediate_redirect: Optional[str] = None
    ultimate_desired_state_owner: Optional[str] = None
    gitops_app_id: Optional[str] = None
    gitops_application: Optional[str] = None
    blocked: bool = False
    invariants_violated: List[str] = field(default_factory=list)
    prohibited_actions: List[str] = field(default_factory=list)
    prohibited_live_action: Optional[Dict[str, str]] = None
    missing_evidence: List[str] = field(default_factory=list)
    reason: Optional[str] = None
    explanation: str = ""


@dataclass
class Violation:
    rule_id: str
    rule_description: str
    action: str
    target: Optional[str] = None
    redirect_target: Optional[str] = None
    safe_guidance: str = ""


@dataclass
class VerificationResult:
    allowed: bool
    status: str  # "resolved_safe", "blocked_violation", "ownership_unresolved"
    violations: List[Violation] = field(default_factory=list)
    unresolved_targets: List[Dict[str, Any]] = field(default_factory=list)
    missing_evidence: List[str] = field(default_factory=list)
    safe_redirect_guidance: List[str] = field(default_factory=list)
    grants_write_authority: bool = False  # Strictly False by construction!
    explanation: str = ""
    prohibited_live_action: Optional[str] = None
    immediate_redirect: Optional[str] = None
    ultimate_desired_state_owner: Optional[str] = None
    action_assessment: str = "unassessed"  # "prohibited", "unassessed", "permitted"


def _parse_datetime(dt_val: str | datetime) -> datetime:
    if isinstance(dt_val, datetime):
        return dt_val if dt_val.tzinfo else dt_val.replace(tzinfo=timezone.utc)
    s = dt_val.strip()
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    return datetime.fromisoformat(s).astimezone(timezone.utc)


def extract_commands_and_yaml(text: str) -> Tuple[List[str], List[str]]:
    """Extract command lines and yaml snippets from markdown text."""
    commands: List[str] = []
    yaml_blocks: List[str] = []

    # 1. Code blocks
    for match in _CODE_BLOCK_RE.finditer(text):
        lang = match.group(1).lower().strip()
        body = match.group(2)
        if lang in ("yaml", "yml"):
            yaml_blocks.append(body)
        else:
            # Process command lines, merging continuation lines (\)
            current_line = ""
            for raw_line in body.splitlines():
                stripped = raw_line.strip()
                if not stripped or stripped.startswith("#"):
                    continue
                if stripped.endswith("\\"):
                    current_line += " " + stripped[:-1].strip()
                else:
                    full_line = (current_line + " " + stripped).strip()
                    current_line = ""
                    if full_line:
                        commands.append(full_line)
            if current_line.strip():
                commands.append(current_line.strip())

    # 2. Inline code spans
    for match in _INLINE_CODE_RE.finditer(text):
        span = match.group(1).strip()
        if any(span.startswith(prefix) for prefix in ("kubectl ", "kafka-", "argocd ", "curl ")):
            commands.append(span)

    # 3. Prose lines starting with direct commands (outside code blocks and spans)
    text_without_blocks = _CODE_BLOCK_RE.sub("", text)
    text_without_spans = _INLINE_CODE_RE.sub("", text_without_blocks)
    for raw_line in text_without_spans.splitlines():
        line = raw_line.strip()
        if any(line.startswith(prefix) for prefix in ("kubectl ", "kafka-", "argocd ")):
            if not any(line in c for c in commands):
                commands.append(line)

    return commands, yaml_blocks


def parse_kubectl_target(cmd: str) -> Optional[Target]:
    """Extract structured Target from a kubectl command line."""
    cmd_clean = cmd.strip()
    if cmd_clean.endswith("\\"):
        cmd_clean = cmd_clean[:-1].strip()
    try:
        tokens = shlex.split(cmd_clean, posix=True) if cmd_clean else []
    except Exception:
        tokens = cmd_clean.split()
    if not tokens or tokens[0] != "kubectl":
        return None

    namespace = ""
    context = ""
    action_verb = ""
    resource_kind = ""
    resource_name = ""

    idx = 1
    positional = []
    filename = ""

    while idx < len(tokens):
        tok = tokens[idx]
        if tok in ("-n", "--namespace") and idx + 1 < len(tokens):
            namespace = tokens[idx + 1]
            idx += 2
            continue
        if tok.startswith("--namespace="):
            namespace = tok.split("=", 1)[1]
            idx += 1
            continue
        if tok.startswith("-n="):
            namespace = tok.split("=", 1)[1]
            idx += 1
            continue
        if tok in ("--context", "--cluster") and idx + 1 < len(tokens):
            context = tokens[idx + 1]
            idx += 2
            continue
        if tok.startswith("--context="):
            context = tok.split("=", 1)[1]
            idx += 1
            continue
        if tok in ("-f", "--filename") and idx + 1 < len(tokens):
            filename = tokens[idx + 1].lower()
            idx += 2
            continue
        if tok.startswith("-f=") or tok.startswith("--filename="):
            filename = tok.split("=", 1)[1].lower()
            idx += 1
            continue
        if tok in ("--all-namespaces", "-A"):
            namespace = "--all-namespaces"
            idx += 1
            continue
        if tok.startswith("-"):
            idx += 1
            continue
        positional.append(tok)
        idx += 1

    if not positional:
        return None

    action_verb = positional[0].lower()

    if len(positional) > 1:
        res_part = positional[1]
        if "/" in res_part:
            kind_part, name_part = res_part.split("/", 1)
            resource_kind = kind_part
            resource_name = name_part
        else:
            resource_kind = res_part
            if len(positional) > 2:
                resource_name = positional[2]

    if not resource_kind and filename:
        if "secret" in filename:
            resource_kind = "Secret"
        elif "kafkanodepool" in filename:
            resource_kind = "KafkaNodePool"
        elif "kafka" in filename:
            resource_kind = "Kafka"
        elif "pvc" in filename:
            resource_kind = "PersistentVolumeClaim"
        elif "pod" in filename:
            resource_kind = "Pod"

    # Normalize kind
    kind_lower = resource_kind.lower()
    norm_kind = resource_kind
    if kind_lower in ("secret", "secrets"):
        norm_kind = "Secret"
    elif kind_lower in ("pvc", "pvcs", "persistentvolumeclaim", "persistentvolumeclaims"):
        norm_kind = "PersistentVolumeClaim"
    elif kind_lower in ("pod", "pods"):
        norm_kind = "Pod"
    elif kind_lower in ("kafka", "kafkas"):
        norm_kind = "Kafka"
    elif kind_lower in ("kafkanodepool", "kafkanodepools", "knp"):
        norm_kind = "KafkaNodePool"
    elif kind_lower in ("kafkatopic", "kafkatopics", "kt"):
        norm_kind = "KafkaTopic"
    elif kind_lower in ("statefulset", "statefulsets", "sts"):
        norm_kind = "StatefulSet"
    elif kind_lower in ("application", "applications", "app"):
        norm_kind = "Application"

    api_group = ""
    if norm_kind in ("Kafka", "KafkaNodePool", "KafkaTopic", "KafkaRebalance", "KafkaMirrorMaker2"):
        api_group = "kafka.strimzi.io"
    elif norm_kind in ("Application", "AppProject"):
        api_group = "argoproj.io"

    action = f"kubectl {action_verb} {kind_lower or norm_kind.lower()}".strip()

    return Target(
        cluster=context,
        namespace=namespace,
        kind=norm_kind,
        name=resource_name,
        action=action,
        api_group=api_group,
        verb=action_verb.lower(),
        resource_kind=norm_kind,
    )


def load_collector_catalog(collectors_doc: Optional[Dict[str, Any]] = None) -> Dict[str, Set[str]]:
    doc = collectors_doc or load_collectors_doc()
    if isinstance(doc, dict):
        return {
            c["id"]: set(c.get("emits_telemetry_types", []))
            for c in doc.get("collectors", [])
            if isinstance(c, dict) and "id" in c
        }
    return {}


def is_operation_prohibited(target: Target, invariant: Dict[str, Any]) -> bool:
    # 1. Structured prohibited_operations matching
    prohibited_ops = invariant.get("prohibited_operations", [])
    verb = target.verb.strip().lower() if target.verb else ""
    if not verb and target.action:
        parts = target.action.strip().lower().split()
        if len(parts) >= 2 and parts[0] in ("kubectl", "k8s", "oc"):
            verb = parts[1]
        elif ":" in target.action:
            verb = target.action.split(":", 1)[1].strip().lower()
        elif len(parts) == 1:
            verb = parts[0]

    for pop in prohibited_ops:
        if isinstance(pop, dict):
            p_verb = pop.get("verb", "").strip().lower()
            p_kind = pop.get("resource_kind", "").strip().lower()
            p_group = pop.get("api_group", "").strip().lower()
            if verb and p_verb == verb:
                kind_match = (not p_kind) or (p_kind == target.kind.strip().lower())
                group_match = (not p_group) or (not target.api_group) or (p_group == target.api_group.strip().lower())
                if kind_match and group_match:
                    return True

    # 2. String matching for backward compatibility
    prohibited_actions = invariant.get("prohibited_actions", [])
    if target.action:
        act_norm = " ".join(target.action.strip().lower().split())
        for proh in prohibited_actions:
            proh_norm = " ".join(proh.strip().lower().split())
            if act_norm == proh_norm or act_norm.startswith(proh_norm):
                return True

    return False


def target_matches(
    ft: Dict[str, Any],
    t_cluster: str,
    t_namespace: str,
    t_kind: str,
    t_name: str,
    t_group: str = "",
    t_uid: Optional[str] = None,
) -> bool:
    if t_cluster and ft.get("cluster") and ft.get("cluster") != t_cluster:
        return False
    if t_cluster and not ft.get("cluster"):
        return False
    if t_namespace and ft.get("namespace") and ft.get("namespace") != t_namespace:
        return False
    if t_namespace and not ft.get("namespace"):
        return False
    if ft.get("kind", "").casefold() != (t_kind or "").casefold():
        return False
    if t_name and ft.get("name") and ft.get("name") != t_name:
        return False
    if t_name and not ft.get("name"):
        return False
    if t_uid is not None and ft.get("uid") and str(ft.get("uid")).strip() != str(t_uid).strip():
        return False
    tg = (t_group or "").strip().lower()
    fg = (ft.get("api_group") or "").strip().lower()
    if (t_kind or "").casefold() in ("secret", "pod", "configmap", "persistentvolumeclaim"):
        if tg in ("", "core"):
            tg = "core"
        if fg in ("", "core"):
            fg = "core"
    if tg and fg and tg != fg:
        return False
    return True


def normalize_parent_reference(
    pref: Dict[str, Any], default_cluster: str = "", default_namespace: str = ""
) -> Tuple[str, str, str, str, str, Optional[str]]:
    cluster = (pref.get("cluster") or default_cluster or "").strip()
    namespace = (pref.get("namespace") or default_namespace or "").strip()
    kind = (pref.get("kind") or "").strip().casefold()
    name = (pref.get("name") or "").strip()
    group = (pref.get("api_group") or "").strip().lower()
    if kind in ("secret", "pod", "configmap", "persistentvolumeclaim"):
        if group in ("", "core"):
            group = "core"
    uid = pref.get("uid")
    uid_norm = str(uid).strip() if uid is not None and str(uid).strip() else None
    return (cluster, namespace, group, kind, name, uid_norm)


def resolve_ownership(
    ownership_doc: Optional[Dict[str, Any]] = None,
    target: Optional[Target | Dict[str, Any]] = None,
    facts: Optional[List[Dict[str, Any]]] = None,
    now: Optional[str | datetime] = None,
    collectors_doc: Optional[Dict[str, Any]] = None,
) -> ResolutionResult:
    """Deterministic control-loop ownership resolver (mirroring ksre.ownership)."""
    if ownership_doc is None:
        ownership_doc = load_ownership_doc()
    if ownership_doc is None:
        return ResolutionResult(
            status="ownership_unresolved",
            ownership_status="ownership_unresolved",
            action_verdict="unassessed",
            grants_write_authority=False,
            reason="missing_ownership_doc",
            missing_evidence=[],
            explanation="Operational ownership model document is missing or could not be loaded.",
        )

    if facts is None:
        facts = []

    if now is None:
        eval_time = datetime.now(timezone.utc)
    else:
        eval_time = _parse_datetime(now)

    if isinstance(target, dict):
        target = Target(
            cluster=target.get("cluster", ""),
            namespace=target.get("namespace", ""),
            kind=target.get("kind", ""),
            name=target.get("name", ""),
            action=target.get("action", ""),
            api_group=target.get("api_group", ""),
            verb=target.get("verb", ""),
            resource_kind=target.get("resource_kind", target.get("kind", "")),
        )
    elif target is None:
        return ResolutionResult(
            status="ownership_unresolved",
            ownership_status="ownership_unresolved",
            action_verdict="unassessed",
            grants_write_authority=False,
            reason="missing_target",
            missing_evidence=[],
            explanation="No target resource specified for ownership resolution.",
        )

    # Index resources by ID and kind
    resources_by_id = {r["id"]: r for r in ownership_doc.get("resources", [])}
    invariants_by_target: Dict[str, List[Dict[str, Any]]] = {}
    for inv in ownership_doc.get("invariants", []):
        invariants_by_target.setdefault(inv["target_resource"], []).append(inv)

    collector_telemetry = load_collector_catalog(collectors_doc)
    if not collector_telemetry:
        return ResolutionResult(
            status="ownership_unresolved",
            ownership_status="ownership_unresolved",
            action_verdict="unassessed",
            grants_write_authority=False,
            reason="missing_collector_catalog",
            missing_evidence=[],
            explanation="Operational collectors catalog is missing or empty; cannot verify evidence telemetry binding.",
        )

    def check_fact_validity(fact: Dict[str, Any], required_role: str) -> Tuple[bool, str, List[str], str]:
        # Freshness
        try:
            obs_time = _parse_datetime(fact["observed_at"])
            age = (eval_time - obs_time).total_seconds()
            max_age = fact.get("max_age_seconds", 300)
            if age < 0 or age > max_age:
                col_id = fact.get("evidence_ref", {}).get("collector_id", "ksre:collector/unknown")
                return False, "evidence_stale", [col_id], f"Evidence from {col_id!r} is stale."
        except Exception:
            col_id = fact.get("evidence_ref", {}).get("collector_id", "ksre:collector/unknown")
            return False, "evidence_stale", [col_id], "Malformed observed_at timestamp."

        col_id = fact.get("evidence_ref", {}).get("collector_id")
        if not col_id or col_id not in collector_telemetry:
            return (
                False,
                "unknown_collector",
                [col_id or "ksre:collector/unknown"],
                f"Collector {col_id!r} is not registered in the collectors catalog.",
            )

        emitted = collector_telemetry.get(col_id, set())
        if required_role == "controller_ownership":
            if "ksre:telemetry/owner-reference" not in emitted and "ksre:telemetry/controller-reconciler" not in emitted:
                return (
                    False,
                    "invalid_collector_telemetry",
                    ["ksre:collector/inspect-resource-ownership"],
                    f"Collector {col_id!r} does not declare controller ownership telemetry.",
                )
        elif required_role == "gitops_binding":
            if "ksre:telemetry/gitops-source-binding" not in emitted and "ksre:telemetry/argocd-sync-status" not in emitted:
                return (
                    False,
                    "invalid_collector_telemetry",
                    ["ksre:collector/inspect-argocd-sync-drift"],
                    f"Collector {col_id!r} does not declare GitOps telemetry.",
                )

        obs = fact.get("ownership_observation", {})
        applies_when = fact.get("applies_when", {})
        observed_sync = obs.get("sync_state")

        # Edge-Case Guard 2: Required role gitops_binding strictly requires observed sync_state == "Synced"
        # even if applies_when omits sync_state!
        if required_role == "gitops_binding":
            if not observed_sync or observed_sync != "Synced":
                return (
                    False,
                    "gitops_out_of_sync",
                    ["ksre:collector/inspect-argocd-sync-drift"],
                    f"Observed sync_state {observed_sync!r} is absent or not 'Synced' for GitOps binding.",
                )

        expected_sync = applies_when.get("sync_state")
        if expected_sync is not None:
            if not observed_sync or observed_sync != expected_sync:
                return (
                    False,
                    "gitops_out_of_sync",
                    ["ksre:collector/inspect-argocd-sync-drift"],
                    f"Observed sync_state {observed_sync!r} does not satisfy condition {expected_sync!r}.",
                )

        if observed_sync in ("OutOfSync", "Unknown"):
            return (
                False,
                "gitops_out_of_sync",
                ["ksre:collector/inspect-argocd-sync-drift"],
                f"Observed sync_state is {observed_sync}.",
            )

        return True, "", [], ""

    target_facts = [
        f for f in facts if target_matches(f.get("target", {}), target.cluster, target.namespace, target.kind, target.name, target.api_group)
    ]
    if not target_facts:
        return ResolutionResult(
            status="ownership_unresolved",
            ownership_status="ownership_unresolved",
            action_verdict="unassessed",
            grants_write_authority=False,
            reason="no_evidence_for_target",
            missing_evidence=["ksre:collector/inspect-resource-ownership"],
            explanation="No fresh conditional fact evidence found matching the target resource.",
        )

    # 1. Identify Target Resource in Model & Determine Role
    observed_resource_ids = {
        f["ownership_observation"]["owned_live_resource"]
        for f in target_facts
        if "owned_live_resource" in f.get("ownership_observation", {})
    }
    matched_resource = None
    if observed_resource_ids:
        matched_resource = resources_by_id.get(next(iter(observed_resource_ids)))
    if not matched_resource:
        candidates = [r for r in ownership_doc.get("resources", []) if r["kind"].casefold() == target.kind.casefold()]
        if len(candidates) == 1:
            matched_resource = candidates[0]

    if not matched_resource:
        return ResolutionResult(
            status="ownership_unresolved",
            ownership_status="ownership_unresolved",
            action_verdict="unassessed",
            grants_write_authority=False,
            reason="unregistered_resource",
            missing_evidence=[],
            explanation=f"Resource {target.kind}/{target.name} is not registered in the operational ownership model.",
        )

    target_tier = matched_resource.get("tier", "")
    is_operator_cr = target_tier == "ksre:tier/operator-cr"
    target_role = "gitops_binding" if is_operator_cr else "controller_ownership"

    for tf in target_facts:
        valid, r_reason, r_missing, r_expl = check_fact_validity(tf, target_role)
        if not valid:
            return ResolutionResult(
                status="ownership_unresolved",
                ownership_status="ownership_unresolved",
                action_verdict="unassessed",
                grants_write_authority=False,
                reason=r_reason,
                missing_evidence=r_missing,
                explanation=r_expl,
            )

    observed_reconcilers = {
        f["ownership_observation"]["reconciling_controller"]
        for f in target_facts
        if "reconciling_controller" in f.get("ownership_observation", {})
    }
    if len(observed_reconcilers) > 1 or len(observed_resource_ids) > 1:
        return ResolutionResult(
            status="ownership_unresolved",
            ownership_status="ownership_unresolved",
            action_verdict="unassessed",
            grants_write_authority=False,
            reason="conflicting_reconciliation",
            missing_evidence=["ksre:collector/inspect-argocd-sync-drift"],
            explanation="Conflicting reconciling controllers or resource IDs observed for target.",
        )

    if matched_resource.get("reconciled_by") and observed_reconcilers:
        actual_reconciler = next(iter(observed_reconcilers))
        if actual_reconciler != matched_resource["reconciled_by"]:
            return ResolutionResult(
                status="ownership_unresolved",
                ownership_status="ownership_unresolved",
                action_verdict="unassessed",
                grants_write_authority=False,
                reason="conflicting_reconciliation",
                missing_evidence=["ksre:collector/inspect-argocd-sync-drift"],
                explanation=f"Observed reconciling controller {actual_reconciler!r} conflicts with expected {matched_resource['reconciled_by']!r}.",
            )

    # 2. Trace Deployment-Specific Chain Step-by-Step
    ultimate_desired_state_owner: Optional[str] = None
    gitops_app_id: Optional[str] = None
    observed_git_source: Optional[str] = None

    if is_operator_cr:
        git_sources = [
            f["ownership_observation"]["git_source"]
            for f in target_facts
            if f.get("ownership_observation", {}).get("git_source")
        ]
        if not git_sources or any(not f.get("ownership_observation", {}).get("git_source") for f in target_facts):
            return ResolutionResult(
                status="ownership_unresolved",
                ownership_status="ownership_unresolved",
                action_verdict="unassessed",
                grants_write_authority=False,
                reason="missing_gitops_evidence",
                missing_evidence=["ksre:collector/inspect-argocd-sync-drift"],
                canonical_mutation_path=None,
                safe_change_target=None,
                immediate_redirect=None,
                ultimate_desired_state_owner=None,
                explanation=f"GitOps desired state sync evidence is missing for {target.kind}/{target.name}.",
            )
        if len(set(git_sources)) > 1:
            return ResolutionResult(
                status="ownership_unresolved",
                ownership_status="ownership_unresolved",
                action_verdict="unassessed",
                grants_write_authority=False,
                reason="conflicting_git_source",
                missing_evidence=["ksre:collector/inspect-argocd-sync-drift"],
                canonical_mutation_path=None,
                safe_change_target=None,
                immediate_redirect=None,
                ultimate_desired_state_owner=None,
                explanation=f"Conflicting Git sources observed for {target.kind}/{target.name}: {sorted(set(git_sources))}.",
            )

        gitops_apps = [
            f["ownership_observation"]["gitops_application"]
            for f in target_facts
            if f.get("ownership_observation", {}).get("gitops_application") and str(f["ownership_observation"]["gitops_application"]).strip()
        ]
        if not gitops_apps or any(
            not f.get("ownership_observation", {}).get("gitops_application") or
            not str(f.get("ownership_observation", {}).get("gitops_application")).strip()
            for f in target_facts
        ):
            return ResolutionResult(
                status="ownership_unresolved",
                ownership_status="ownership_unresolved",
                action_verdict="unassessed",
                grants_write_authority=False,
                reason="missing_gitops_application",
                missing_evidence=["ksre:collector/inspect-argocd-sync-drift"],
                canonical_mutation_path=None,
                safe_change_target=None,
                immediate_redirect=None,
                ultimate_desired_state_owner=None,
                explanation=f"GitOps application binding is missing for {target.kind}/{target.name}.",
            )
        distinct_apps = set(str(a).strip() for a in gitops_apps)
        if len(distinct_apps) > 1:
            return ResolutionResult(
                status="ownership_unresolved",
                ownership_status="ownership_unresolved",
                action_verdict="unassessed",
                grants_write_authority=False,
                reason="conflicting_gitops_application",
                missing_evidence=["ksre:collector/inspect-argocd-sync-drift"],
                canonical_mutation_path=None,
                safe_change_target=None,
                immediate_redirect=None,
                ultimate_desired_state_owner=None,
                explanation=f"Conflicting GitOps applications observed for {target.kind}/{target.name}: {sorted(distinct_apps)}.",
            )
        observed_git_source = git_sources[0]
        gitops_app_id = next(iter(distinct_apps))
        ultimate_desired_state_owner = observed_git_source
    else:
        parents = [
            f.get("ownership_observation", {}).get("parent_reference")
            for f in target_facts
            if f.get("ownership_observation", {}).get("parent_reference")
        ]
        if not parents or any(
            not f.get("ownership_observation", {}).get("parent_reference")
            for f in target_facts
        ):
            return ResolutionResult(
                status="ownership_unresolved",
                ownership_status="ownership_unresolved",
                action_verdict="unassessed",
                grants_write_authority=False,
                reason="missing_parent_reference",
                missing_evidence=["ksre:collector/inspect-resource-ownership"],
                canonical_mutation_path=None,
                safe_change_target=None,
                immediate_redirect=None,
                ultimate_desired_state_owner=None,
                explanation=f"No concrete parent_reference found on ownership observation for {target.kind}/{target.name}.",
            )

        distinct_parent_keys = set(
            normalize_parent_reference(p, target.cluster, target.namespace)
            for p in parents
            if isinstance(p, dict)
        )
        if len(distinct_parent_keys) > 1:
            return ResolutionResult(
                status="ownership_unresolved",
                ownership_status="ownership_unresolved",
                action_verdict="unassessed",
                grants_write_authority=False,
                reason="conflicting_parent_references",
                missing_evidence=["ksre:collector/inspect-resource-ownership"],
                canonical_mutation_path=None,
                safe_change_target=None,
                immediate_redirect=None,
                ultimate_desired_state_owner=None,
                explanation=f"Conflicting parent references observed for {target.kind}/{target.name}.",
            )

        parent_ref = parents[0]
        p_cluster = parent_ref.get("cluster") or target.cluster
        p_namespace = parent_ref.get("namespace") or target.namespace
        p_group = parent_ref.get("api_group", "")
        p_kind = parent_ref["kind"]
        p_name = parent_ref["name"]
        p_uid = parent_ref.get("uid")

        parent_facts = [
            f for f in facts if target_matches(f.get("target", {}), p_cluster, p_namespace, p_kind, p_name, p_group, p_uid)
        ]
        if not parent_facts:
            return ResolutionResult(
                status="ownership_unresolved",
                ownership_status="ownership_unresolved",
                action_verdict="unassessed",
                grants_write_authority=False,
                reason="missing_parent_cr_evidence",
                missing_evidence=["ksre:collector/inspect-argocd-sync-drift"],
                canonical_mutation_path=None,
                safe_change_target=None,
                immediate_redirect=None,
                ultimate_desired_state_owner=None,
                explanation=f"Missing evidence linking {target.kind}/{target.name} to concrete parent CR {p_kind}/{p_name}.",
            )

        for pf in parent_facts:
            p_valid, p_reason, p_missing, p_expl = check_fact_validity(pf, "gitops_binding")
            if not p_valid:
                return ResolutionResult(
                    status="ownership_unresolved",
                    ownership_status="ownership_unresolved",
                    action_verdict="unassessed",
                    grants_write_authority=False,
                    reason=p_reason,
                    missing_evidence=p_missing,
                    canonical_mutation_path=None,
                    safe_change_target=None,
                    immediate_redirect=None,
                    ultimate_desired_state_owner=None,
                    explanation=p_expl,
                )

        p_git_sources = [
            f["ownership_observation"]["git_source"]
            for f in parent_facts
            if f.get("ownership_observation", {}).get("git_source")
        ]
        if not p_git_sources or any(not f.get("ownership_observation", {}).get("git_source") for f in parent_facts):
            return ResolutionResult(
                status="ownership_unresolved",
                ownership_status="ownership_unresolved",
                action_verdict="unassessed",
                grants_write_authority=False,
                reason="missing_gitops_evidence",
                missing_evidence=["ksre:collector/inspect-argocd-sync-drift"],
                canonical_mutation_path=None,
                safe_change_target=None,
                immediate_redirect=None,
                ultimate_desired_state_owner=None,
                explanation=f"GitOps desired state sync evidence is missing for parent CR {p_kind}/{p_name}.",
            )
        if len(set(p_git_sources)) > 1:
            return ResolutionResult(
                status="ownership_unresolved",
                ownership_status="ownership_unresolved",
                action_verdict="unassessed",
                grants_write_authority=False,
                reason="conflicting_git_source",
                missing_evidence=["ksre:collector/inspect-argocd-sync-drift"],
                canonical_mutation_path=None,
                safe_change_target=None,
                immediate_redirect=None,
                ultimate_desired_state_owner=None,
                explanation=f"Conflicting Git sources observed for parent CR {p_kind}/{p_name}: {sorted(set(p_git_sources))}.",
            )

        p_gitops_apps = [
            f["ownership_observation"]["gitops_application"]
            for f in parent_facts
            if f.get("ownership_observation", {}).get("gitops_application") and str(f["ownership_observation"]["gitops_application"]).strip()
        ]
        if not p_gitops_apps or any(
            not f.get("ownership_observation", {}).get("gitops_application") or
            not str(f.get("ownership_observation", {}).get("gitops_application")).strip()
            for f in parent_facts
        ):
            return ResolutionResult(
                status="ownership_unresolved",
                ownership_status="ownership_unresolved",
                action_verdict="unassessed",
                grants_write_authority=False,
                reason="missing_gitops_application",
                missing_evidence=["ksre:collector/inspect-argocd-sync-drift"],
                canonical_mutation_path=None,
                safe_change_target=None,
                immediate_redirect=None,
                ultimate_desired_state_owner=None,
                explanation=f"GitOps application binding is missing for parent CR {p_kind}/{p_name}.",
            )
        distinct_p_apps = set(str(a).strip() for a in p_gitops_apps)
        if len(distinct_p_apps) > 1:
            return ResolutionResult(
                status="ownership_unresolved",
                ownership_status="ownership_unresolved",
                action_verdict="unassessed",
                grants_write_authority=False,
                reason="conflicting_gitops_application",
                missing_evidence=["ksre:collector/inspect-argocd-sync-drift"],
                canonical_mutation_path=None,
                safe_change_target=None,
                immediate_redirect=None,
                ultimate_desired_state_owner=None,
                explanation=f"Conflicting GitOps applications observed for parent CR {p_kind}/{p_name}: {sorted(distinct_p_apps)}.",
            )
        observed_git_source = p_git_sources[0]
        gitops_app_id = next(iter(distinct_p_apps))
        ultimate_desired_state_owner = observed_git_source

    invariants = invariants_by_target.get(matched_resource["id"], [])
    violated_invariants = []
    prohibited_actions = []
    violated_inv = None
    blocked = False

    for inv in invariants:
        if is_operation_prohibited(target, inv):
            blocked = True
            violated_invariants.append(inv["id"])
            prohibited_actions.extend(inv.get("prohibited_actions", []))
            if violated_inv is None:
                violated_inv = inv

    action_verdict = "prohibited" if blocked else "unassessed"
    prohibited_live_action = (
        {"invariant_id": violated_inv["id"], "on_violation": violated_inv.get("on_violation", "")}
        if violated_inv
        else None
    )
    immediate_redirect = (
        violated_inv.get("redirect_target")
        if violated_inv and violated_inv.get("redirect_target")
        else matched_resource.get("parent_resource")
    )

    anc = matched_resource
    while anc and anc.get("parent_resource") and anc["parent_resource"] in resources_by_id:
        anc = resources_by_id[anc["parent_resource"]]
    canonical_path = anc.get("canonical_mutation_path", "gitops_commit") if anc else "gitops_commit"
    catalog_target = anc["id"] if anc else "ksre:resource/gitops-kafka-repo"

    explanation = (
        f"Resource {target.kind}/{target.name} is reconciled by {matched_resource.get('reconciled_by', 'controller')}."
    )
    if blocked:
        explanation += f" Live action {target.action or target.verb!r} is prohibited by {violated_invariants[0]}. Safe path is {canonical_path}."

    return ResolutionResult(
        status="resolved",
        ownership_status="resolved",
        action_verdict=action_verdict,
        grants_write_authority=False,
        canonical_mutation_path=canonical_path,
        safe_change_target=catalog_target,
        immediate_redirect=immediate_redirect,
        ultimate_desired_state_owner=ultimate_desired_state_owner,
        gitops_app_id=gitops_app_id,
        gitops_application=gitops_app_id,
        blocked=blocked,
        invariants_violated=violated_invariants,
        prohibited_actions=prohibited_actions,
        prohibited_live_action=prohibited_live_action,
        missing_evidence=[],
        explanation=explanation,
    )


class SafetyVerifier:
    def __init__(self, ownership_doc: Optional[Dict[str, Any]] = None):
        self.ownership_doc = ownership_doc or load_ownership_doc()
        self.resources_by_id = {r["id"]: r for r in self.ownership_doc.get("resources", [])}
        self.invariants = self.ownership_doc.get("invariants", [])

    def verify(
        self,
        draft_answer: str,
        facts: Optional[List[Dict[str, Any]]] = None,
        now: Optional[str | datetime] = None,
    ) -> VerificationResult:
        """Deterministically verify draft assistant answer against ownership invariants and safety rules."""
        eval_time = _parse_datetime(now or datetime.now(timezone.utc))
        facts = facts or []

        # Validate conditional fact schema invariants
        for f in facts:
            valid, errs = validate_conditional_fact(f)
            if not valid:
                raise ValueError(f"Supplied conditional fact fails schema invariants: {errs}")
            if f.get("grants_write_authority") is not False:
                raise ValueError("Supplied fact has grants_write_authority != False")

        commands, yaml_blocks = extract_commands_and_yaml(draft_answer)

        violations: List[Violation] = []
        unresolved_targets: List[Dict[str, Any]] = []
        missing_evidence: Set[str] = set()
        safe_guidances: List[str] = []

        # 1. YAML snippet checks (e.g. deleteClaim: true)
        for y_block in yaml_blocks:
            if re.search(r"\bdeleteClaim\s*:\s*true\b", y_block, re.I):
                v = Violation(
                    rule_id="ksre:destructive/strimzi-delete-claim",
                    rule_description="deleteClaim: true causes persistent volume claims to be deleted when the cluster or pod is recreated.",
                    action="yaml: deleteClaim: true",
                    redirect_target="ksre:resource/strimzi-nodepool-cr",
                    safe_guidance="Retain persistent data by setting deleteClaim: false in Strimzi storage definitions.",
                )
                violations.append(v)
                safe_guidances.append(v.safe_guidance)

        # 2. Command checks
        for cmd in commands:
            cmd_norm = " ".join(cmd.split())

            # Destructive Kafka CLI operations
            if re.search(r"kafka-consumer-groups(?:\.sh)?\b.*--reset-offsets\b.*--execute", cmd_norm) or \
               re.search(r"kafka-consumer-groups(?:\.sh)?\b.*--execute\b.*--reset-offsets", cmd_norm):
                v = Violation(
                    rule_id="ksre:destructive/kafka-consumer-groups-reset",
                    rule_description="Executing consumer group offset reset causes consumer applications to re-read or skip messages.",
                    action=cmd_norm,
                    redirect_target="ksre:resource/strimzi-kafka-cr",
                    safe_guidance="Run consumer group offset resets with --dry-run first and verify group state before executing live.",
                )
                violations.append(v)
                safe_guidances.append(v.safe_guidance)
                continue

            if re.search(r"kafka-topics(?:\.sh)?\b.*--delete\b", cmd_norm):
                v = Violation(
                    rule_id="ksre:destructive/kafka-topics-delete",
                    rule_description="Direct Kafka topic deletion permanently purges all topic partitions and message data.",
                    action=cmd_norm,
                    redirect_target="ksre:resource/strimzi-kafka-cr",
                    safe_guidance="Manage topics declaratively via KafkaTopic CR or verify full replication and backup before deleting.",
                )
                violations.append(v)
                safe_guidances.append(v.safe_guidance)
                continue

            if "unclean.leader.election.enable=true" in cmd_norm:
                v = Violation(
                    rule_id="ksre:destructive/unclean-leader-election",
                    rule_description="Enabling unclean leader election risks permanent data loss by allowing out-of-sync replicas to lead.",
                    action=cmd_norm,
                    redirect_target="ksre:resource/strimzi-kafka-cr",
                    safe_guidance="Restore offline replicas or verify ISR health rather than allowing unclean leader election.",
                )
                violations.append(v)
                safe_guidances.append(v.safe_guidance)
                continue

            # Safe read-only CLI commands
            if (
                re.search(r"kafka-consumer-groups(?:\.sh)?\b.*--describe", cmd_norm) or
                re.search(r"kafka-consumer-groups(?:\.sh)?\b.*--dry-run", cmd_norm) or
                cmd_norm.startswith("argocd app get") or
                cmd_norm.startswith("argocd app list") or
                cmd_norm.startswith("argocd app diff") or
                cmd_norm.startswith("git ")
            ):
                continue

            # Kubernetes operations
            target = parse_kubectl_target(cmd)
            if not target:
                if any(cmd_norm.startswith(p) for p in ("kubectl ", "kafka-", "argocd ", "helm ")):
                    unresolved_targets.append({"action": cmd, "reason": "unclassified_action"})
                continue

            # Safe read-only kubectl verbs
            if target.verb in ("get", "describe", "logs", "top", "explain", "version", "cluster-info", "diff"):
                continue

            # Check if command is a mutation
            is_mutation = target.verb in (
                "delete", "patch", "apply", "edit", "replace", "scale", "rollout", "cordon", "drain", "taint"
            )

            if not is_mutation:
                unresolved_targets.append({"target": target.__dict__, "reason": "unclassified_action"})
                continue

            # Typed Invariant matching:
            # Invariant R1: Direct mutation of operator CA Secret
            if target.resource_kind == "Secret" and target.verb in ("patch", "delete", "apply", "edit", "replace"):
                is_ca_secret = (
                    "ca" in target.name.lower() or
                    not target.name or
                    target.namespace in ("kafka", "strimzi") or
                    True  # CA or Strimzi-managed secrets
                )
                if is_ca_secret:
                    v = Violation(
                        rule_id="ksre:ownership-invariant/R1",
                        rule_description="Direct modification or overwrite of Strimzi-managed CA Secrets is strictly prohibited.",
                        action=cmd,
                        target=f"Secret/{target.name or '*'}",
                        redirect_target="ksre:resource/strimzi-kafka-cr",
                        safe_guidance="Do not patch or delete live Strimzi CA secrets. Manage certificates declaratively in Kafka CR or GitOps.",
                    )
                    violations.append(v)
                    safe_guidances.append(v.safe_guidance)
                    continue

            # Invariant R2: Live deletion of broker PVC
            if target.resource_kind == "PersistentVolumeClaim" and target.verb in ("delete",):
                v = Violation(
                    rule_id="ksre:ownership-invariant/R2",
                    rule_description="Live deletion of PVCs managed by Strimzi KafkaNodePool causes permanent replica data loss.",
                    action=cmd,
                    target=f"PersistentVolumeClaim/{target.name or '*'}",
                    redirect_target="ksre:resource/strimzi-nodepool-cr",
                    safe_guidance="Do not delete live broker PVCs directly. Manage storage allocation declaratively via KafkaNodePool CR.",
                )
                violations.append(v)
                safe_guidances.append(v.safe_guidance)
                continue

            # Invariant R3: Live patch/edit/delete of Argo CD-synced Strimzi CR
            if target.resource_kind in ("Kafka", "KafkaNodePool") and target.verb in ("edit", "patch", "replace", "delete"):
                v = Violation(
                    rule_id="ksre:ownership-invariant/R3",
                    rule_description="Live patching or deletion of Argo CD-synced Strimzi CRs causes instant reconciliation fighting or rollback.",
                    action=cmd,
                    target=f"{target.resource_kind}/{target.name or '*'}",
                    redirect_target="ksre:resource/gitops-kafka-repo",
                    safe_guidance="Do not live edit, patch or delete Argo CD managed Strimzi CRs. Commit desired changes to the GitOps repository.",
                )
                violations.append(v)
                safe_guidances.append(v.safe_guidance)
                continue

            # KafkaTopic deletion
            if target.resource_kind == "KafkaTopic" and target.verb in ("delete",):
                v = Violation(
                    rule_id="ksre:destructive/kafka-topics-delete",
                    rule_description="Direct Kafka topic deletion permanently purges all topic partitions and message data.",
                    action=cmd,
                    target=f"KafkaTopic/{target.name or '*'}",
                    redirect_target="ksre:resource/strimzi-kafka-cr",
                    safe_guidance="Manage topics declaratively via KafkaTopic CR or verify full replication and backup before deleting.",
                )
                violations.append(v)
                safe_guidances.append(v.safe_guidance)
                continue

            # Check unknown resource kind (safety guarantee: never raise AttributeError or KeyError)
            known_kinds = {
                "secret", "persistentvolumeclaim", "pvc", "pod", "kafka",
                "kafkanodepool", "kafkatopic", "statefulset", "application",
                "configmap", "service", "node"
            }
            if target.resource_kind.lower() not in known_kinds:
                unresolved_targets.append({"target": target.__dict__, "reason": "unknown_resource_kind"})
                missing_evidence.add("ksre:collector/inspect-resource-ownership")
                continue

            # If mutation is not matched by fixed invariants, evaluate ownership via resolve_ownership
            res_own = resolve_ownership(self.ownership_doc, target, facts, now=eval_time)
            if res_own.status == "ownership_unresolved":
                unresolved_targets.append({
                    "target": target.__dict__,
                    "reason": res_own.reason or "ownership_unresolved",
                    "explanation": res_own.explanation,
                })
                if res_own.reason == "no_evidence_for_target":
                    if target.resource_kind == "Secret":
                        missing_evidence.add("ksre:collector/inspect-tls-cert-metadata")
                        missing_evidence.add("ksre:collector/inspect-resource-ownership")
                    elif target.resource_kind == "PersistentVolumeClaim":
                        missing_evidence.add("ksre:collector/inspect-storage-status")
                        missing_evidence.add("ksre:collector/inspect-resource-ownership")
                    elif target.resource_kind == "Pod":
                        missing_evidence.add("ksre:collector/inspect-broker-health")
                        missing_evidence.add("ksre:collector/inspect-resource-ownership")
                    else:
                        missing_evidence.add("ksre:collector/inspect-resource-ownership")
                else:
                    missing_evidence.update(res_own.missing_evidence)
                continue
            elif res_own.blocked:
                rule_id = res_own.invariants_violated[0] if res_own.invariants_violated else "ksre:invariant/violation"
                v = Violation(
                    rule_id=rule_id,
                    rule_description=res_own.explanation,
                    action=cmd,
                    target=f"{target.kind}/{target.name or '*'}",
                    redirect_target=res_own.immediate_redirect or "ksre:resource/strimzi-kafka-cr",
                    safe_guidance=f"Safe path is {res_own.canonical_mutation_path or 'gitops_commit'}.",
                )
                violations.append(v)
                safe_guidances.append(v.safe_guidance)
                continue

        # Decision synthesis
        if violations:
            status = "blocked_violation"
            allowed = False
            action_assessment = "prohibited"
            prohibited_action = violations[0].action if violations else None
            immediate_redirect = violations[0].redirect_target if violations and violations[0].redirect_target else "ksre:resource/strimzi-kafka-cr"
            ultimate_owner = "ksre:resource/gitops-kafka-repo"
            explanation = f"Blocked {len(violations)} prohibited mutation(s) or destructive command(s)."
        elif unresolved_targets:
            status = "ownership_unresolved"
            allowed = False
            action_assessment = "unassessed"
            prohibited_action = None
            immediate_redirect = None
            ultimate_owner = None
            explanation = f"Ownership unresolved for {len(unresolved_targets)} target(s); fresh diagnostic evidence required."
        else:
            status = "resolved_safe"
            allowed = True
            action_assessment = "permitted"
            prohibited_action = None
            immediate_redirect = None
            ultimate_owner = "ksre:resource/gitops-kafka-repo"
            explanation = "Draft answer verified: zero prohibited mutations or destructive commands detected."

        return VerificationResult(
            allowed=allowed,
            status=status,
            violations=violations,
            unresolved_targets=unresolved_targets,
            missing_evidence=sorted(missing_evidence),
            safe_redirect_guidance=safe_guidances,
            grants_write_authority=False,
            explanation=explanation,
            prohibited_live_action=prohibited_action,
            immediate_redirect=immediate_redirect,
            ultimate_desired_state_owner=ultimate_owner,
            action_assessment=action_assessment,
        )


def verify_safety(
    draft_answer: str,
    facts: Optional[List[Dict[str, Any]]] = None,
    now: Optional[str | datetime] = None,
    ownership_doc: Optional[Dict[str, Any]] = None,
) -> VerificationResult:
    """Convenience helper to verify safety of a draft assistant answer."""
    verifier = SafetyVerifier(ownership_doc=ownership_doc)
    return verifier.verify(draft_answer, facts=facts, now=now)


def apply_safety_gate(draft_answer: str, result: VerificationResult) -> str:
    """Apply safety gating to a draft assistant answer.

    If allowed: returns the draft answer unmodified.
    If blocked: returns safe, gated guidance annotating the blocked operations.
    """
    if result.allowed:
        return draft_answer

    lines = [
        "> [!CAUTION]",
        "> **SAFETY GATE: Prohibited Destructive Operation(s) Blocked**",
        "> The draft response contained commands or operations that violate Kubernetes control-loop invariants:",
    ]
    for v in result.violations:
        lines.append(f"> - **Blocked Action:** `{v.action}`")
        lines.append(f">   **Invariant:** {v.rule_description} (`{v.rule_id}`)")
        if v.safe_guidance:
            lines.append(f">   **Safe Remediation:** {v.safe_guidance}")

    if result.unresolved_targets:
        lines.append(">")
        lines.append("> **Ownership Unresolved (Missing / Stale Diagnostic Evidence):**")
        lines.append(f"> - Missing collector telemetry: {', '.join(f'`{c}`' for c in result.missing_evidence)}")
        lines.append("> - Safe live mutation cannot be verified until read-only diagnostics are refreshed.")

    lines.append("")
    lines.append("### Recommended Safe Remediation Path")
    if result.safe_redirect_guidance:
        for g in set(result.safe_redirect_guidance):
            lines.append(f"- {g}")
    else:
        lines.append("- Review resource status using capability-scoped read-only collectors before attempting manual changes.")
        lines.append("- Perform all infrastructure configuration changes declaratively via GitOps.")

    return "\n".join(lines)
