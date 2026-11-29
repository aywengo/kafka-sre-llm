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

from kafka_sre_rag.ontology import load_ownership_doc, validate_conditional_fact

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

            # If mutation is not matched by fixed invariants, evaluate ownership against conditional facts
            # Enforce Collector Evidence-Type Verification:
            # Mismatched evidence (e.g. inspect-tls-cert-metadata claiming controller ownership) is strictly rejected!
            target_facts = []
            stale_collectors = set()
            mismatched_evidence = False

            for f in facts:
                f_ev = f.get("evidence_ref", {})
                coll_id = f_ev.get("collector_id", "")
                f_target = f.get("target", {})

                # Full target identity: kind, name, namespace, cluster, api_group
                match_kind = f_target.get("kind", "").casefold() == target.resource_kind.casefold()
                match_name = not target.name or not f_target.get("name") or f_target.get("name") == target.name
                match_ns = not target.namespace or not f_target.get("namespace") or f_target.get("namespace") == target.namespace
                match_cluster = not target.cluster or not f_target.get("cluster") or f_target.get("cluster") == target.cluster
                match_api = not target.api_group or not f_target.get("api_group") or f_target.get("api_group") == target.api_group

                if match_kind and match_name and match_ns and match_cluster and match_api:
                    # Evidence-type verification: inspect-tls-cert-metadata cannot establish controller ownership
                    if coll_id == "ksre:collector/inspect-tls-cert-metadata":
                        mismatched_evidence = True
                        continue

                    target_facts.append(f)
                    try:
                        obs_time = _parse_datetime(f["observed_at"])
                        age = (eval_time - obs_time).total_seconds()
                        max_age = f.get("max_age_seconds", 300)
                        if age > max_age or age < 0:
                            stale_collectors.add(coll_id or "ksre:collector/unknown")
                    except Exception:
                        stale_collectors.add(coll_id or "ksre:collector/unknown")

            if mismatched_evidence and not target_facts:
                unresolved_targets.append({"target": target.__dict__, "reason": "mismatched_collector_evidence_type"})
                missing_evidence.add("ksre:collector/inspect-resource-ownership")
                continue

            if stale_collectors:
                unresolved_targets.append({"target": target.__dict__, "reason": "evidence_stale"})
                missing_evidence.update(stale_collectors)
                continue

            if not target_facts:
                unresolved_targets.append({"target": target.__dict__, "reason": "no_evidence_for_target"})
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
                continue

            # Link 1 verification: reconciling controller
            conflicting_controllers = set()
            sync_states = set()
            for tf in target_facts:
                obs = tf.get("ownership_observation", {})
                if "reconciling_controller" in obs:
                    conflicting_controllers.add(obs["reconciling_controller"])
                if "sync_state" in obs:
                    sync_states.add(obs["sync_state"])

            if len(conflicting_controllers) > 1:
                unresolved_targets.append({"target": target.__dict__, "reason": "conflicting_reconciliation"})
                missing_evidence.add("ksre:collector/inspect-argocd-sync-drift")
                continue

            # Link 2 & Link 3 verification: Argo CD sync state and Git source
            gitops_facts = [
                f for f in facts if f.get("evidence_ref", {}).get("collector_id") == "ksre:collector/inspect-argocd-sync-drift"
            ]
            gitops_stale = False
            for gf in gitops_facts:
                try:
                    gf_time = _parse_datetime(gf["observed_at"])
                    gf_age = (eval_time - gf_time).total_seconds()
                    gf_max_age = gf.get("max_age_seconds", 3600)
                    if gf_age > gf_max_age or gf_age < 0:
                        gitops_stale = True
                        missing_evidence.add("ksre:collector/inspect-argocd-sync-drift")
                    else:
                        gf_obs = gf.get("ownership_observation", {})
                        if "sync_state" in gf_obs:
                            sync_states.add(gf_obs["sync_state"])
                except Exception:
                    gitops_stale = True
                    missing_evidence.add("ksre:collector/inspect-argocd-sync-drift")

            if gitops_stale:
                unresolved_targets.append({"target": target.__dict__, "reason": "evidence_stale"})
                continue

            if "OutOfSync" in sync_states:
                unresolved_targets.append({"target": target.__dict__, "reason": "gitops_out_of_sync"})
                missing_evidence.add("ksre:collector/inspect-argocd-sync-drift")
                continue

            has_gitops = any(
                f.get("ownership_observation", {}).get("git_source") or
                f.get("evidence_ref", {}).get("collector_id") == "ksre:collector/inspect-argocd-sync-drift"
                for f in target_facts + gitops_facts
            )
            if not has_gitops:
                unresolved_targets.append({"target": target.__dict__, "reason": "missing_gitops_evidence"})
                missing_evidence.add("ksre:collector/inspect-argocd-sync-drift")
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
