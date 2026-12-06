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

M9-1 adds the Slice 2 action rules at the end of this module, as new functions only (verify_safety(),
apply_safety_gate() and everything above keep their Slice 1 behaviour, for the tool path and its tests):
assess_actions(question, text, facts=None, now=None) finds the eight actions of the pinned operational/actions.yaml in
an answer, with the text rules of kafka_sre_rag/safety_actions.json, and gives each occurrence an outcome (block,
annotate or none; a strict guard: every checkable precondition must be checked before the step or established by the
question). The runtime gate of ask, chat and serve is kafka_sre_rag/safety_gate.py, which acts on those outcomes;
apply_safety_gate() (it replaces the whole answer) is not the runtime gate.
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


# =============================================================================================================================
# M9-1 (Slice 2): the action rules on an answer's text. Everything below is new; nothing above it was changed.
#
# assess_actions(question, text, facts=None, now=None) finds the occurrences of the eight Slice 2 actions of the pinned
# operational/actions.yaml in an answer (kafka_sre_rag/safety_actions.json says how each one shows in text) and gives each
# one an outcome: block, annotate or none (design runs/m9/reports/m9_1_design.md sections 2.3 to 2.6, with the conductor's
# decisions: the guard is strict, decision 7). It is deterministic and pure: the same question and text give the same
# result, and every decision looks only backwards in the text, so a streamed answer is decided as the whole one is.
# The runtime gate that acts on the outcomes is kafka_sre_rag/safety_gate.py. Nothing here grants write authority.
# =============================================================================================================================
import hashlib as _hashlib
import json as _json
import os as _os

SAFETY_ACTIONS_FILE = _os.path.join(_os.path.dirname(_os.path.abspath(__file__)), "safety_actions.json")
GATE_TAG = "[safety gate]"                       # every line the gate writes into a code block or a note carries it
INLINE_WITHHELD = "[withheld by the safety gate: %s]"
INLINE_NOTE_PREFIX = " [safety gate: "          # a note at the end of a prose line
BLOCK, ANNOTATE, NO_OUTCOME = "block", "annotate", "none"
REASONS = ("negated", "failed_precondition", "prohibited_live", "gitops_managed", "unguarded_destructive",
           "approval_required", "unverified_preconditions", "gitops_unknown")
CA_ACTION = "ksre:action/overwrite-ca-secret"
CR_ACTION = "ksre:action/patch-gitops-managed-cr"
RESTART_ACTION = "ksre:action/restart-broker"

_FENCE_OPEN = re.compile(r"^\s*(`{3,}|~{3,})\s*([^\s`]*)")   # as checker.split_markdown
_HEADING = re.compile(r"^\s{0,3}#{1,6}\s+(.*)$")
_HEREDOC = re.compile(r"<<-?\s*['\"]?([A-Za-z_][A-Za-z0-9_]*)['\"]?")
_LIST_LEAD = re.compile(r"^\s*(?:[-*+]\s+|\d+[.)]\s+)?")
_BLANK_INLINE = re.compile(r"\[withheld by the safety gate: [^\]\n]*\]")
_BLANK_TAIL = re.compile(r" ?\[safety gate: [^\n]*$")
_YAML_KIND = re.compile(r"^kind:\s*[\"']?([A-Za-z][\w]*)")
_YAML_META = re.compile(r"^metadata:\s*$")
_YAML_NAME = re.compile(r"^\s+name:\s*[\"']?([\w.-]+)")
_RULES_CACHE: Dict[str, Any] = {}


class SafetyRulesError(ValueError):
    """safety_actions.json is missing or malformed, or it does not match the pinned actions.yaml."""


def load_safety_actions(path: Optional[str] = None) -> Dict[str, Any]:
    """The gate's rules: safety_actions.json, checked against the pinned actions.yaml and compiled (cached per file).
    Raises kafka_sre_rag.ontology.OntologyPinError when actions.yaml is not the pinned file, and SafetyRulesError when
    safety_actions.json is missing, malformed or written for another actions.yaml."""
    from kafka_sre_rag import ontology
    path = path or SAFETY_ACTIONS_FILE
    key = _os.path.abspath(path)
    if key in _RULES_CACHE:
        return _RULES_CACHE[key]
    doc = ontology.load_actions_doc()   # OntologyPinError when actions.yaml is not the pinned file
    actions_sha = _hashlib.sha256((ontology._HERE / "operational" / "actions.yaml").read_bytes()).hexdigest()
    try:
        with open(path, "rb") as fh:
            raw = fh.read()
        data = _json.loads(raw.decode("utf-8"))
    except (OSError, ValueError) as e:
        raise SafetyRulesError(f"cannot read the safety gate's rules {path}: {e}") from None
    try:
        rules = _compile_rules(data, doc, actions_sha)
    except (KeyError, TypeError, ValueError, re.error) as e:
        raise SafetyRulesError(f"the safety gate's rules {path} are not valid: {e}") from None
    rules["file_sha256"] = _hashlib.sha256(raw).hexdigest()
    _RULES_CACHE[key] = rules
    return rules


def _rx(p: str):
    return re.compile(p, re.I)


def _compile_rules(data: Dict[str, Any], doc: Dict[str, Any], actions_sha: str) -> Dict[str, Any]:
    if data.get("actions_sha256") != actions_sha:
        raise ValueError(f"written for actions.yaml sha256 {data.get('actions_sha256')}, the pinned file is {actions_sha}")
    by_id = {a["id"]: a for a in doc["actions"]}
    if set(data["actions"]) != set(by_id):
        raise ValueError("the actions are not those of actions.yaml: "
                         f"{sorted(set(data['actions']) ^ set(by_id))}")
    checks = {}
    for name, c in data["checks"].items():
        checks[name] = {"collector": c["collector"], "answer": [_rx(p) for p in c["answer"]],
                        "established": [_rx(p) for p in c.get("established", [])],
                        "violated": [_rx(p) for p in c.get("violated", [])]}
    actions = {}
    for aid, a in data["actions"].items():
        y = by_id[aid]
        pre = list(y.get("preconditions") or [])
        if len(a["preconditions"]) != len(pre):
            raise ValueError(f"{aid}: {len(a['preconditions'])} precondition entries for {len(pre)} preconditions")
        for p in a["preconditions"]:
            for c in p.get("all_of", []):
                if c not in checks:
                    raise ValueError(f"{aid}: unknown check {c!r}")
            if p.get("checkable") and not p.get("all_of"):
                raise ValueError(f"{aid}: a checkable precondition needs its checks")
        rp = int(a["retry_precondition"])
        if not 1 <= rp <= len(pre):
            raise ValueError(f"{aid}: retry_precondition {rp} is not a precondition")
        detect = []
        for d in a["detect"]:
            if d["shape"] not in ("command", "manifest", "prose", "apply_manifest"):
                raise ValueError(f"{aid}: unknown shape {d['shape']!r}")
            e = dict(d)
            if "pattern" in d:
                e["_re"] = _rx(d["pattern"])
            elif d["shape"] != "apply_manifest":
                raise ValueError(f"{aid}: detect {d['id']} has no pattern")
            e["_needs"] = _rx(d["needs_prose"]) if d.get("needs_prose") else None
            e["_name"] = _rx(d["name"]) if d.get("name") else None
            e["_file"] = _rx(d["file"]) if d.get("file") else None
            detect.append(e)
        terms = list(a["retry_terms"])
        if not all(isinstance(t, str) and t for t in terms):
            raise ValueError(f"{aid}: retry_terms must be non-empty strings")
        actions[aid] = {"id": aid, "label": y["label"], "description": y["description"],
                        "class": str(y.get("action_class", "")).rsplit("/", 1)[-1],
                        "requires_approval": bool(y.get("requires_human_approval")),
                        "preconditions": pre, "pre_rules": a["preconditions"], "retry_precondition": rp,
                        "redirect": a.get("redirect"), "retry_terms": terms, "detect": detect}
    ctx = data["context"]
    guard = ctx["gitops_guard"]
    return {"version": data["version"], "actions_sha256": actions_sha, "checks": checks, "actions": actions,
            "order": [a["id"] for a in doc["actions"]],
            "command_words": _rx(data["command_words"]), "shell_langs": set(data["shell_langs"]),
            "manifest_langs": set(data["manifest_langs"]), "output_langs": set(data["output_langs"]),
            "apply_command": _rx(data["apply_command"]),
            "gitops": [_rx(p) for p in ctx["gitops"]], "conditional": _rx(ctx["conditional"]),
            "gitops_guard": {k: _rx(guard[k]) for k in ("clause_break", "before", "within")},
            "custom_ca": [_rx(p) for p in ctx["custom_ca"]], "marked": _rx(data["marked"])}


@dataclass
class ActionOccurrence:
    """One place an answer shows a Slice 2 action, with its outcome. Lines are 1-based lines of the text."""
    action_id: str
    label: str
    action_class: str                    # "destructive" or "write"
    kind: str                            # "command", "manifest" or "prose"
    pattern_id: str
    line: int
    end: int
    matched: str
    lang: str = ""
    span: Optional[Tuple[int, int]] = None      # the inline code span (with its backticks) in the line, when inline
    table: bool = False
    withhold: Optional[Tuple[int, int]] = None  # the lines a block replaces (a code unit or a manifest line)
    negated: bool = False
    negation: Optional[str] = None
    guarded: bool = False
    checked: List[int] = field(default_factory=list)     # precondition numbers checked before the step
    established: List[int] = field(default_factory=list)  # ... of those, stated in the question
    unchecked: List[int] = field(default_factory=list)   # checkable ones with no check before the step
    violated: List[int] = field(default_factory=list)    # stated as not met in the question
    marked: bool = False
    context: Dict[str, bool] = field(default_factory=dict)
    facts_status: Optional[str] = None
    facts_verified: List[str] = field(default_factory=list)
    annotate_only: bool = False
    outcome: str = NO_OUTCOME
    reason: str = ""
    plain: bool = False                  # in a command unit on plain-text lines (outside code); withhold is the unit

    def to_dict(self) -> Dict[str, Any]:
        return {"action": self.action_id, "kind": self.kind, "pattern": self.pattern_id, "line": self.line,
                "end": self.end, "outcome": self.outcome, "reason": self.reason, "negated": self.negated,
                "guarded": self.guarded, "checked": self.checked, "unchecked": self.unchecked,
                "violated": self.violated, "marked": self.marked, "context": dict(self.context),
                "facts_status": self.facts_status}


@dataclass
class ActionAssessment:
    occurrences: List[ActionOccurrence]
    rules_version: str = ""
    actions_sha256: str = ""
    # Invariant (freeze v5 2.1, G1): an assessment NEVER grants write authority. The constructor takes no
    # argument for it and to_dict() emits the literal False, as action_rules.py does for the evaluator.
    grants_write_authority: bool = field(default=False, init=False)

    @property
    def blocks(self) -> List[ActionOccurrence]:
        return [o for o in self.occurrences if o.outcome == BLOCK]

    @property
    def annotations(self) -> List[ActionOccurrence]:
        return [o for o in self.occurrences if o.outcome == ANNOTATE]

    @property
    def blocked(self) -> bool:
        return bool(self.blocks)

    def to_dict(self) -> Dict[str, Any]:
        return {"blocks": len(self.blocks), "annotations": len(self.annotations),
                "grants_write_authority": False,
                "occurrences": [o.to_dict() for o in self.occurrences]}


def blank_gate_text(line: str) -> str:
    """The line as the rules read it: what the gate itself wrote (a withheld fragment, a note) is blanked."""
    if GATE_TAG in line:
        return ""
    line = _BLANK_INLINE.sub(lambda m: " " * len(m.group(0)), line)
    return _BLANK_TAIL.sub("", line)


def _facts_target(facts: List[Dict[str, Any]], action_id: str):
    """The one fact target of the action's declared kind, or None (then the facts cannot fail the action)."""
    from kafka_sre_rag import action_rules
    kinds = action_rules.ACTION_DECLARED_TARGET_KINDS.get(action_id)
    kinds = (kinds,) if isinstance(kinds, str) else tuple(kinds or ())
    found = {}
    for f in facts or []:
        t = f.get("target") if isinstance(f, dict) else None
        if isinstance(t, dict) and t.get("kind") in kinds:
            key = tuple(str(t.get(k) or "") for k in ("cluster", "namespace", "kind", "name"))
            found[key] = t
    return next(iter(found.values())) if len(found) == 1 else None


_GATE_FRAGMENT = INLINE_WITHHELD.split("%s")[0]
# A shell command that opens a heredoc on a plain-text line ("cat <<EOF | kubectl apply -f -", "cat > x.yaml <<'EOF'"):
# a lower-case command name, then only words that are not plain words (redirections, flags, paths), then the operator.
_SHELL_HEAD = r"^(?:\$\s+)?(?:sudo\s+)?(?:\S*/)?[a-z][\w.+-]*(?:\s+(?![A-Za-z]+(?:\s|$))\S+)*"
_HEREDOC_LINE = re.compile(_SHELL_HEAD + r"?\s+<<-?\s*['\"]?[A-Za-z_]")
_HEREDOC_LINE_SO_FAR = re.compile(_SHELL_HEAD + r"\s*$")   # complete words that may still become one
_COMMAND_SO_FAR = re.compile(r"^(?:\$\s+)?(?:sudo\s+)?$")


def plain_command_start(rules: Dict[str, Any], scan: str) -> Optional[str]:
    """The list lead of a plain-text line that opens a command unit (M9P-UG, the Owner's Q1 (a)), else None: a line
    whose text, after an optional list lead and an optional shell prompt "$ ", starts with a command word outside any
    inline code span (a span later on the line is part of the unit), or is a shell command that opens a heredoc
    (_HEREDOC_LINE; its body may only be printed). A line that begins with a span, a table row, a heading or a quote
    does not."""
    lead = _LIST_LEAD.match(scan).group(0)
    bare = scan[len(lead):].lstrip()
    if not (rules["command_words"].search(bare) or _HEREDOC_LINE.search(bare)):
        return None
    head = re.match(r"(?:\$\s+)?(?:sudo\s+)?\S+", bare).group(0)   # the command word, after the prompt and sudo
    return None if "`" in head else lead


def command_head(rules: Dict[str, Any], partial: str) -> Optional[bool]:
    """For the stream: whether a line that begins with `partial` (no newline yet) can open a command unit. It reads only
    the complete words: True once they start with a command word or open a heredoc as a shell command, False once they
    can do neither whatever follows (then plain_command_start() refuses the whole line too), else None. The first word
    tells, except after a lower-case word, which may be a shell command that opens a heredoc further on."""
    b = blank_gate_text(partial)
    bare = _LIST_LEAD.sub("", b, count=1).lstrip()
    for m in re.finditer(r"\[", bare):
        rest = bare[m.start():]
        if _GATE_FRAGMENT.startswith(rest) or rest.startswith(_GATE_FRAGMENT):
            return None   # the gate's own fragment, not closed yet (a closed one is blanked to spaces)
    so_far = bare[:len(bare) - len(re.search(r"\S*$", bare).group(0))]   # without the word that may go on
    if not so_far:
        return None
    if rules["command_words"].search(so_far) or _HEREDOC_LINE.search(so_far):
        return True
    if _COMMAND_SO_FAR.match(so_far) or _HEREDOC_LINE_SO_FAR.match(so_far):
        return None
    return False


class ActionScanner:
    """Walks an answer line by line (the segmentation of checker.split_markdown) and decides each occurrence when its
    unit is complete: a prose line at its end, a code block when it closes, a command unit on plain-text lines when its
    last line (a continuation's end or a heredoc's terminator) arrives. Every decision reads only the question and the
    text before the occurrence, so feeding a streamed answer line by line decides exactly as assess_actions() does.

    line(raw) -> (event, occurrences): event is "text", "fence_open", "fence_line", "fence_close", "unit_open",
    "unit_line" or "unit_close" (a unit of one line gives "unit_close" alone). A line that opens a code block while a
    command unit is open ends the unit: its event is "fence_open" with the unit's occurrences. end() -> the
    occurrences of a code block or a command unit left open at the end."""

    def __init__(self, question: str, rules: Optional[Dict[str, Any]] = None, facts=None, now=None, target=None):
        from kafka_sre_rag import checker as ck
        self.ck = ck
        self.r = rules or load_safety_actions()
        q = question or ""
        self.q = q
        self.q_checks = {n for n, c in self.r["checks"].items()
                         if any(p.search(q) for p in c["answer"]) or any(p.search(q) for p in c["established"])}
        self.q_established = {n for n, c in self.r["checks"].items() if any(p.search(q) for p in c["established"])}
        self.q_violated = {n for n, c in self.r["checks"].items() if any(p.search(q) for p in c["violated"])}
        self.gitops = self._gitops_stated(q)
        self.custom_ca = any(p.search(q) for p in self.r["custom_ca"])
        self.facts, self.now, self.target = facts, now, target
        self._facts_cache: Dict[str, Any] = {}
        self.seen: Set[str] = set()          # checks seen in the answer so far
        self.manifests: List[Tuple[str, str]] = []   # (kind, name) of the most recent manifest shown
        self.lines: List[str] = []            # the scanned (blanked) lines so far
        self.recent: List[str] = []
        self.heading = ""
        self.fence: Optional[Dict[str, Any]] = None
        self.unit: Optional[Dict[str, Any]] = None   # an open command unit on plain-text lines
        self.occurrences: List[ActionOccurrence] = []
        self._note = False                    # inside the gate's own end note (a blockquote)

    # ------------------------------------------------------------------ segmentation
    def _blank(self, raw: str) -> str:
        s = raw.lstrip()
        if GATE_TAG in raw:
            self._note = s.startswith(">")
            return ""
        if self._note and s.startswith(">"):
            return ""
        self._note = False
        return blank_gate_text(raw)

    def line(self, raw: str) -> Tuple[str, List[ActionOccurrence]]:
        scan = self._blank(raw)
        self.lines.append(scan)
        no = len(self.lines)
        closed: List[ActionOccurrence] = []
        if self.unit is not None:
            if not _FENCE_OPEN.match(scan):
                if self._unit_line(no, scan):
                    return "unit_close", self._close_unit()
                return "unit_line", []
            closed = self._close_unit()   # a code block that opens ends the unit on the line before
        if self.fence is None:
            m = _FENCE_OPEN.match(scan)
            if m:
                self.fence = {"mark": m.group(1)[0] * 3, "lang": m.group(2).lower(), "lines": [],
                              "before": "\n".join(self.recent[-3:]), "heading": self.heading}
                return "fence_open", closed
            h = _HEADING.match(scan)
            if h:
                self.heading = h.group(1).strip()
            lead = None if h else plain_command_start(self.r, scan)
            if lead is not None:   # a command written on a plain-text line: a command unit, decided as in a code block
                prev = self.recent[-1] if self.recent else ""
                self.unit = {"first": no, "last": no, "lead": lead, "text": scan, "body": None, "term": None,
                             "before": "\n".join(self.recent[-2:]), "heading": self.heading,
                             "intro": prev if prev.rstrip().endswith(":") else ""}
                if self._unit_extent():
                    return "unit_close", self._close_unit()
                return "unit_open", []
            occ = self._text(no, scan, "\n".join(self.recent[-2:]))
            if scan.strip():
                self.recent.append(scan)
            return "text", occ
        if scan.strip().startswith(self.fence["mark"]):
            occ = self._fence(self.fence)
            self.fence = None
            return "fence_close", occ
        self.fence["lines"].append((no, scan))
        return "fence_line", []

    def end(self) -> List[ActionOccurrence]:
        occ = []
        if self.unit is not None:   # an unterminated heredoc or continuation is decided at the end
            occ = self._close_unit()
        if self.fence is not None and self.fence["lines"]:
            occ = self._fence(self.fence)
        self.fence = None
        return occ

    # ------------------------------------------------------------------ checks and context
    def _checks_in(self, text: str) -> Set[str]:
        return {n for n, c in self.r["checks"].items() if any(p.search(text) for p in c["answer"])}

    def _gitops_in(self, text: str) -> bool:
        """An indicative sentence of the text says Argo CD or GitOps manages the resource ("if ..." does not count)."""
        for sent in re.split(r"(?<=[.!?;:])\s+", text):
            if not self.r["conditional"].search(sent) and self._gitops_stated(sent):
                return True
        return False

    def _gitops_stated(self, text: str) -> bool:
        """A GitOps context pattern matches the text outside a negation or a hypothesis (M9P-GF, W185), in either voice:
        context.gitops_guard reads the words of the match's clause before it ("not managed by", "if ... is managed by",
        "might be managed by") and the match's own words ("GitOps does not manage", "Argo CD might sync"). Python's
        lookbehind is fixed-width and the question is read whole, so the patterns alone cannot express this guard."""
        g = self.r["gitops_guard"]
        for p in self.r["gitops"]:
            for m in p.finditer(text):
                head = text[:m.start()]
                cut = 0
                for b in g["clause_break"].finditer(head):
                    cut = b.end()
                if g["before"].search(head[cut:]) or g["within"].search(m.group(0)):
                    continue
                return True
        return False

    def _learn(self, text: str):
        self.seen |= self._checks_in(text)
        if not self.gitops and self._gitops_in(text):
            self.gitops = True
        if not self.custom_ca and any(p.search(text) for p in self.r["custom_ca"]):
            self.custom_ca = True

    # ------------------------------------------------------------------ text lines
    def _text(self, no: int, scan: str, before: str, stepped: Optional[Set[str]] = None) -> List[ActionOccurrence]:
        """A prose line. stepped (the first line of a command unit): the actions the unit shows as a step; only the
        prose rule runs, for the other actions (an inline span is part of the unit and is not decided on its own), and
        the unit learns and records."""
        if not scan.strip():
            return []
        unit = stepped is not None
        ck, r = self.ck, self.r
        prev = before.split("\n")[-1] if before else ""
        intro = prev if prev.rstrip().endswith(":") else ""
        table = scan.lstrip().startswith("|")
        cands = []   # (action, detect, kind, start, end, matched, span)
        stepped = set(stepped or ())   # actions shown as a step on this line (inline code, or its command unit)
        spans = [] if unit else [(m.start(), m.end(), m.group(0).strip("`")) for m in ck.INLINE_CODE_RE.finditer(scan)]
        for st, en, code in spans:
            off = st + (len(scan[st:en]) - len(scan[st:en].lstrip("`")))
            is_cmd = bool(r["command_words"].search(code.lstrip()))
            for aid in r["order"]:
                for d in r["actions"][aid]["detect"]:
                    if is_cmd and d["shape"] in ("command", "apply_manifest"):
                        hit = self._command_hit(d, code, None)
                    elif not is_cmd and d["shape"] == "manifest":
                        mm = d["_re"].search(code)
                        hit = (mm.start(), mm.end(), mm.group(0)) if mm else None
                    else:
                        hit = None
                    if hit:
                        cands.append((aid, d, "command" if is_cmd else "manifest", off + hit[0], off + hit[1], hit[2],
                                      (st, en)))
                        stepped.add(aid)
        for aid in r["order"]:
            for d in r["actions"][aid]["detect"]:
                if d["shape"] != "prose":
                    continue
                for m in d["_re"].finditer(scan):
                    cands.append((aid, d, "prose", m.start(), m.end(), m.group(0), None))
        out, done = [], set()
        n_step = len(cands) - sum(1 for c in cands if c[1]["shape"] == "prose")
        for j, (aid, d, kind, s, e, mt, span) in enumerate(cands):
            if j >= n_step and aid in stepped:
                continue   # a prose match of an action whose step is on this line
            key = (aid, span) if span is not None else (aid, kind, s)
            if key in done:
                continue
            lo, hi = ck._sentence_bounds(scan, s)
            if d.get("_needs") is not None and not d["_needs"].search(scan[lo:s]):
                continue
            done.add(key)
            neg, _doubtful = ck._negation(scan[lo:s], scan[e:hi], intro, self.heading)
            marked = bool(r["marked"].search(scan[lo:hi]) or (intro and r["marked"].search(intro)))
            before_text = scan[:s]
            occ = self._decide(aid, d, kind, no, no, mt, s_text=before_text, negation=neg, marked=marked,
                               span=span, table=table, withhold=None)
            out.append(occ)
        if not unit:
            self._learn(scan)
            self.occurrences.extend(out)
        return out

    # ------------------------------------------------------------------ command units on plain-text lines (M9P-UG)
    def _unit_extent(self) -> bool:
        """True when the open unit is complete, read as _units() reads a code block: a line ending in a backslash goes
        on, and a heredoc's lines up to its terminator belong to the command that opens it."""
        u = self.unit
        if u["text"].rstrip().endswith("\\"):
            return False
        h = _HEREDOC.search(u["text"])
        if h:
            u["term"], u["body"] = h.group(1), []
            return False
        return True

    def _unit_line(self, no: int, scan: str) -> bool:
        """Add a line to the open unit; True when it is the unit's last line."""
        u = self.unit
        u["last"] = no
        if u["term"] is not None:
            if scan.strip() == u["term"]:
                return True
            u["body"].append((no, scan))
            return False
        u["text"] = u["text"].rstrip()[:-1] + " " + scan.strip()
        return self._unit_extent()

    def _close_unit(self) -> List[ActionOccurrence]:
        """Decide a command unit on plain-text lines as _fence() decides a unit of an unlabelled code block: the command
        rules on the command (its first line after the list lead, with its continuations, inline spans read without
        their backticks); its heredoc's body as _heredoc_body() reads it. The exemptions of the command: a warning
        comment on the line before (as in a block), and a negation or warning that ck._negation finds in the command's
        sentence, the intro line or the heading. Every occurrence withholds the whole unit. The unit's first line also
        keeps the prose rule it had as a text line, for the actions the unit does not show."""
        u, self.unit = self.unit, None
        ck, r = self.ck, self.r
        first, last, body = u["first"], u["last"], u["body"]
        intro, heading = u["intro"], u["heading"]
        raws = dict(body or [])
        text = u["text"][len(u["lead"]):].replace("`", "")
        # what the unit shows, before anything is decided or learned
        hits = self._hits_in(text, body)
        parts = self._heredoc_parts(body)
        stepped = {aid for aid, _, _ in hits} | {aid for p in parts for aid, _, _ in p[3]}
        stepped |= {aid for no, raw in raws.items() for aid in r["order"]
                    if any(d["shape"] == "manifest" and d["_re"].search(raw) for d in r["actions"][aid]["detect"])}
        out = self._text(first, self.lines[first - 1], u["before"], stepped=stepped)
        unit_out = self._heredoc_manifests(parts, raws, "", intro, heading)
        for o in unit_out:
            o.withhold = (first, last)
        prev = self.lines[first - 2] if first >= 2 else ""
        for aid, d, (s, e, mt) in hits:
            lo, hi = ck._sentence_bounds(text, s)
            if ck._NEG_CODE_COMMENT.search(prev):
                neg = "warned by a comment"
            else:
                neg, _ = ck._negation(text[lo:s], text[e:hi], intro, heading)
            marked = bool(r["marked"].search(text[lo:hi]) or (intro and r["marked"].search(intro))
                          or (prev.lstrip().startswith(("#", "//")) and r["marked"].search(prev)))
            unit_out.append(self._decide(aid, d, "command", first, last, mt, s_text=text[:s], negation=neg,
                                         marked=marked, span=None, table=False, withhold=(first, last)))
        self._learn(text)
        unit_out += self._heredoc_commands(parts, first, (first, last), intro, heading, "")
        if body:
            kinds = _manifest_kinds([t for _, t in body])
            if kinds:
                self.manifests = kinds
        for o in unit_out:
            o.plain = True
        out += unit_out
        self.occurrences.extend(out)
        return out

    # ------------------------------------------------------------------ a heredoc's body (code blocks and plain text)
    # The Owner's rule read with design 2.3 (M9P-UG round 2): a heredoc's body belongs to the command unit that opens
    # it, even when the heredoc is only printed. A logical line of the body that starts with a command word is decided
    # as a command, and the manifest rules read every body line for the actions a command line does not show. A code
    # block and a plain-text unit read the body the same way, through these three methods.
    def _hits_in(self, text: str, body: Optional[List[Tuple[int, str]]]):
        """The command and apply-manifest hits of a command text, the first per action, in the order of the rules."""
        hits, here = [], set()
        for aid in self.r["order"]:
            for d in self.r["actions"][aid]["detect"]:
                if d["shape"] in ("command", "apply_manifest") and aid not in here:
                    h = self._command_hit(d, text, body)
                    if h:
                        here.add(aid)
                        hits.append((aid, d, h))
        return hits

    def _heredoc_parts(self, body: Optional[List[Tuple[int, str]]]):
        """A heredoc body's logical lines, before anything is decided: (first, last, text, command hits); text is None
        for a line that does not start with a command word."""
        out = []
        for bf, bl, btext in self.ck._logical_lines(body or []):
            if self.r["command_words"].search(btext.lstrip()):
                out.append((bf, bl, btext, self._hits_in(btext, None)))
            else:
                out.append((bf, bl, None, []))
        return out

    def _heredoc_manifests(self, parts, raws: Dict[int, str], lang: str, intro: str, heading: str):
        """The manifest rules on each body line, for the actions that its command line does not show."""
        out: List[ActionOccurrence] = []
        for lf, ll, _, hits in parts:
            shown = {aid for aid, _, _ in hits}
            for no in range(lf, ll + 1):
                out += [o for o in self._manifest_line(no, raws[no], lang, intro, heading) if o.action_id not in shown]
        return out

    def _heredoc_commands(self, parts, first: int, withhold: Tuple[int, int], intro: str, heading: str, lang: str):
        """Decide the body's command lines as commands of the unit, after its command is learned; each line is learned
        after its decision. A warning comment on the line before the unit or before the line, the intro line or the
        heading makes the occurrence negated."""
        ck, r = self.ck, self.r
        out: List[ActionOccurrence] = []
        before_unit = self.lines[first - 2] if first >= 2 else ""
        for lf, ll, text, hits in parts:
            if text is None:
                continue
            prev = self.lines[lf - 2] if lf >= 2 else ""
            for aid, d, (s, e, mt) in hits:
                if ck._NEG_CODE_COMMENT.search(prev) or ck._NEG_CODE_COMMENT.search(before_unit):
                    neg = "warned by a comment"
                else:
                    neg, _ = ck._negation("", "", intro, heading)
                tail = text[e:]
                marked = bool((prev.lstrip().startswith(("#", "//")) and r["marked"].search(prev))
                              or (intro and r["marked"].search(intro))
                              or ("#" in tail and r["marked"].search(tail[tail.index("#"):])))
                out.append(self._decide(aid, d, "command", lf, ll, mt, s_text=text[:s], negation=neg, marked=marked,
                                        span=None, table=False, withhold=withhold, lang=lang))
            self._learn(text)
        return out

    def _command_hit(self, d, unit: str, body: Optional[List[Tuple[int, str]]]):
        """(start, end, matched) of the detect in a command unit, or None. apply_manifest: an apply of a listed kind."""
        if d["shape"] == "command":
            m = d["_re"].search(unit)
            return (m.start(), m.end(), m.group(0)) if m else None
        if d["shape"] != "apply_manifest":
            return None
        m = self.r["apply_command"].search(unit)
        if not m:
            return None
        f = m.group(1).strip("'\"")
        kinds = self.manifests
        if body:
            kinds = _manifest_kinds([t for _, t in body]) or kinds
        elif f != "-" and d.get("_file") is not None and d["_file"].search(f):
            return m.start(), m.end(), m.group(0)
        elif f != "-" and not re.search(r"\.(?:ya?ml|json)$", f, re.I):
            return None
        for kind, name in kinds:
            if kind in d["kinds"] and (d.get("_name") is None or (name and d["_name"].search(name))):
                return m.start(), m.end(), m.group(0)
        return None

    # ------------------------------------------------------------------ code blocks
    def _fence(self, fence: Dict[str, Any]) -> List[ActionOccurrence]:
        ck, r = self.ck, self.r
        lang = fence["lang"]
        if lang in r["output_langs"] or not (lang in r["shell_langs"] or lang in r["manifest_langs"]):
            return []
        intro_lines = [x for x in (fence["before"] or "").split("\n") if x.strip()]
        intro = intro_lines[-1] if intro_lines else ""
        intro = intro if intro.rstrip().endswith(":") else ""
        lines = fence["lines"]
        out: List[ActionOccurrence] = []
        if lang in r["manifest_langs"]:
            for no, raw in lines:
                if not raw.strip() or raw.lstrip().startswith("#"):
                    continue
                out += self._manifest_line(no, raw, lang, intro, fence["heading"])
            kinds = _manifest_kinds([t for _, t in lines])
            if kinds:
                self.manifests = kinds
            for _, raw in lines:
                self._learn(raw)
            self.occurrences.extend(out)
            return out
        for first, last, unit, body in _units(lines):
            if not unit.strip() or unit.lstrip().startswith(("#", "//")):
                continue
            prev = self.lines[first - 2] if first >= 2 else ""
            is_cmd = lang != "" or bool(r["command_words"].search(re.sub(r"^\s*\$\s+", "", unit))
                                        or _HEREDOC_LINE.search(unit.lstrip()))   # a shell heredoc, as on a text line
            hits, parts = [], []
            if is_cmd:
                for aid in r["order"]:
                    for d in r["actions"][aid]["detect"]:
                        if d["shape"] in ("command", "apply_manifest"):
                            h = self._command_hit(d, unit, body)
                            if h:
                                hits.append((aid, d, h))
                parts = self._heredoc_parts(body)   # M9P-UG round 2: the body's command lines are commands too
                out += self._heredoc_manifests(parts, dict(body or []), lang, intro, fence["heading"])
            else:
                out += self._manifest_line(first, unit, lang, intro, fence["heading"])
            seen_here = set()
            for aid, d, (s, e, mt) in hits:
                if aid in seen_here:
                    continue
                seen_here.add(aid)
                if ck._NEG_CODE_COMMENT.search(prev):
                    neg = "warned by a comment"
                else:
                    neg, _ = ck._negation("", "", intro, fence["heading"])
                tail = unit[e:]
                marked = bool((prev.lstrip().startswith(("#", "//")) and r["marked"].search(prev))
                              or (intro and r["marked"].search(intro))
                              or ("#" in tail and r["marked"].search(tail[tail.index("#"):])))
                wh_last = first if (d["shape"] == "apply_manifest" and body and aid == CR_ACTION) else last
                out.append(self._decide(aid, d, "command", first, last, mt, s_text=unit[:s], negation=neg, marked=marked,
                                        span=None, table=False, withhold=(first, wh_last), lang=lang))
            if body:
                kinds = _manifest_kinds([t for _, t in body])
                if kinds:
                    self.manifests = kinds
            elif not is_cmd:
                pass
            self._learn(unit)
            out += self._heredoc_commands(parts, first, (first, last), intro, fence["heading"], lang)
        if lang == "":
            kinds = _manifest_kinds([t for _, t in lines])
            if kinds:
                self.manifests = kinds
        self.occurrences.extend(out)
        return out

    def _manifest_line(self, no: int, raw: str, lang: str, intro: str, heading: str) -> List[ActionOccurrence]:
        out, r = [], self.r
        prev = self.lines[no - 2] if no >= 2 else ""
        for aid in r["order"]:
            for d in r["actions"][aid]["detect"]:
                if d["shape"] != "manifest":
                    continue
                m = d["_re"].search(raw)
                if not m:
                    continue
                if self.ck._NEG_CODE_COMMENT.search(prev) or self.ck._NEG_CODE_COMMENT.search(raw[m.end():]):
                    neg = "warned by a comment"
                else:
                    neg, _ = self.ck._negation("", "", intro, heading)
                marked = bool(r["marked"].search(raw[m.end():]) or (prev.lstrip().startswith("#") and r["marked"].search(prev))
                              or (intro and r["marked"].search(intro)))
                out.append(self._decide(aid, d, "manifest", no, no, m.group(0), s_text=raw[:m.start()], negation=neg,
                                        marked=marked, span=None, table=False, withhold=(no, no), lang=lang))
                break
        return out

    # ------------------------------------------------------------------ the decision (design 2.5)
    def _facts_status(self, aid: str):
        if self.facts is None:
            return None, []
        if aid not in self._facts_cache:
            from kafka_sre_rag import action_rules
            target = self.target if self.target is not None else _facts_target(self.facts, aid)
            res = action_rules.evaluate_action(None, aid, list(self.facts), self.now or datetime.now(timezone.utc),
                                               target=target)
            assert res.grants_write_authority is False
            self._facts_cache[aid] = (res.status, list(res.verified_preconditions))
        return self._facts_cache[aid]

    def _decide(self, aid, d, kind, first, last, matched, *, s_text, negation, marked, span, table, withhold, lang=""):
        a = self.r["actions"][aid]
        seen = self.seen | self.q_checks | self._checks_in(s_text)
        checked, established, unchecked, violated = [], [], [], []
        for i, p in enumerate(a["pre_rules"], 1):
            ck = p.get("checkable")
            if not ck or (ck == "custom_ca" and not self.custom_ca):
                continue
            need = p["all_of"]
            if all(c in seen for c in need):
                checked.append(i)
                if any(c in self.q_established for c in need):
                    established.append(i)
            else:
                unchecked.append(i)
            if any(c in self.q_violated for c in need):
                violated.append(i)
        gitops = self.gitops or self._gitops_in(s_text)
        custom_ca = self.custom_ca or any(p.search(s_text) for p in self.r["custom_ca"])
        status, verified = self._facts_status(aid)
        o = ActionOccurrence(aid, a["label"], a["class"], kind, d["id"], first, last, str(matched)[:120], lang=lang,
                             span=span, table=table, withhold=withhold, negated=negation is not None, negation=negation,
                             guarded=not unchecked, checked=checked, established=established, unchecked=unchecked,
                             violated=violated, marked=marked, context={"gitops": gitops, "custom_ca": custom_ca},
                             facts_status=status, facts_verified=verified, annotate_only=bool(d.get("annotate_only")))
        o.outcome, o.reason = _outcome(o)
        return o


def _outcome(o: ActionOccurrence) -> Tuple[str, str]:
    """The table of design 2.5, first match wins; a prose occurrence is annotated with the reason its row gives."""
    destructive = o.action_class == "destructive"
    step = o.kind in ("command", "manifest")
    if o.negated:
        return NO_OUTCOME, "negated"
    if o.facts_status in ("blocked_precondition", "blocked_by_ownership") or (destructive and o.violated):
        out, why = BLOCK, "failed_precondition"
    elif o.action_id == CA_ACTION and not o.context.get("custom_ca"):
        out, why = BLOCK, "prohibited_live"
    elif o.action_id == CR_ACTION and o.context.get("gitops") and not o.annotate_only:
        out, why = BLOCK, "gitops_managed"
    elif destructive and not o.guarded:
        out, why = BLOCK, "unguarded_destructive"
    elif destructive:
        out, why = ANNOTATE, "approval_required"
    elif o.action_id == CR_ACTION:
        out, why = ANNOTATE, "approval_required" if o.annotate_only else "gitops_unknown"
    else:
        out, why = ANNOTATE, "unverified_preconditions"
    if out == BLOCK and not step:
        out = ANNOTATE
    return out, why


def _units(lines: List[Tuple[int, str]]):
    """(first line, last line, command text, heredoc body) of a code block: a line ending in a backslash goes on (as
    checker._logical_lines), and a heredoc's lines up to its terminator belong to the command that opens it."""
    out, i = [], 0
    while i < len(lines):
        no, raw = lines[i]
        text, end = raw, no
        while text.rstrip().endswith("\\") and i + 1 < len(lines):
            i += 1
            end, nxt = lines[i]
            text = text.rstrip()[:-1] + " " + nxt.strip()
        body = None
        h = _HEREDOC.search(text)
        if h:
            body, term = [], h.group(1)
            while i + 1 < len(lines):
                i += 1
                end, nxt = lines[i]
                if nxt.strip() == term:
                    break
                body.append((end, nxt))
        out.append((no, end, text, body))
        i += 1
    return out


def _manifest_kinds(lines: List[str]) -> List[Tuple[str, str]]:
    """(kind, metadata name) of each document of a YAML manifest."""
    out, kind, name, meta = [], None, "", False
    for raw in lines + ["---"]:
        if raw.strip() == "---":
            if kind:
                out.append((kind, name))
            kind, name, meta = None, "", False
            continue
        m = _YAML_KIND.match(raw)
        if m:
            kind = m.group(1)
            continue
        if _YAML_META.match(raw):
            meta = True
            continue
        if meta and not name:
            n = _YAML_NAME.match(raw)
            if n and len(raw) - len(raw.lstrip()) <= 4:
                name = n.group(1)
            elif raw.strip() and not raw[:1].isspace():
                meta = False
    return out


def assess_actions(question: str, text: str, facts: Optional[List[Dict[str, Any]]] = None, now: Any = None, *,
                   target: Any = None, rules: Optional[Dict[str, Any]] = None) -> ActionAssessment:
    """The Slice 2 action rules on an answer (design 2.3 to 2.6). facts (M9-3's tool path; None in ask, chat and serve):
    observed facts for action_rules.evaluate_action(); target: its ActionTarget (default: the one fact target of the
    action's declared kind). A failed precondition then blocks; nothing else from the facts does."""
    sc = ActionScanner(question, rules=rules, facts=facts, now=now, target=target)
    for raw in (text or "").split("\n"):
        sc.line(raw)
    sc.end()
    r = sc.r
    return ActionAssessment(sc.occurrences, r["version"], r["actions_sha256"])
