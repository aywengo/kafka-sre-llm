"""M9-1: the evidence evaluator (kafka_sre_rag/action_rules.py), with upstream's tests ported as fixtures, and the pinned
loaders of kafka_sre_rag/ontology.

Class UpstreamActionTests holds the 37 tests of aywengo/kafka-sre-ontology tests/test_actions.py at commit 945567f (the tree
of the vendored a21afac5 snapshot), converted from pytest to unittest by a mechanical rewrite: each test function became a
method, the `actions_doc` fixture became self.actions_doc (the pinned vendored actions.yaml), `pytest.raises(..., match=)`
became assertRaisesRegex, and every fact, record and assertion is upstream's, word for word. Upstream's
`ksre.ownership.ResolutionResult` is the runtime's kafka_sre_rag.safety_verifier.ResolutionResult (the same fields).
The 13 delete-broker-pvc inventory tests are ported too (the conductor's decision 11 of M9-1: the inventory evaluator is
ported now). Every evaluation in this module also asserts grants_write_authority is False.

The other classes test what M9-1 adds: the pinned loaders (load_actions_doc, load_causal_doc, OntologyPinError), that
KSRE_ONTOLOGY_PATH does not change what is loaded, and validate_bound_approval / validate_ownership called directly.
CPU only, offline, no model.
"""

from __future__ import annotations

import json
import os
import shutil
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import yaml

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from kafka_sre_rag import action_rules, ontology  # noqa: E402
from kafka_sre_rag.action_rules import (  # noqa: E402
    ActionTarget,
    BoundApproval,
    OwnershipClearance,
    load_actions_doc,
)
from kafka_sre_rag.safety_verifier import ResolutionResult  # noqa: E402

VENDOR = ROOT / "kafka_sre_rag" / "ontology"
ACTIONS = VENDOR / "operational" / "actions.yaml"
CAUSAL = VENDOR / "operational" / "causal.yaml"


def evaluate_action_preconditions(*args, **kwargs):
    """Upstream's evaluator, checked on every call: no result may grant write authority."""
    res = action_rules.evaluate_action_preconditions(*args, **kwargs)
    assert res.grants_write_authority is False, res
    assert res.status in action_rules.STATUSES, res.status
    return res


class UpstreamActionTests(unittest.TestCase):
    """tests/test_actions.py at 945567f, 37 tests, ported unchanged in substance."""

    def setUp(self):
        with open(ACTIONS, encoding="utf-8") as f:
            self.actions_doc = yaml.safe_load(f)



    def test_action_preconditions_unmet_when_facts_missing(self):
        actions_doc = self.actions_doc
        result = evaluate_action_preconditions(
            actions_doc=actions_doc,
            action_id="ksre:action/delete-broker-pvc",
            observed_facts=[],
            now="2026-11-29T22:30:00Z",
        )
        assert result.status == "preconditions_unmet"
        assert result.grants_write_authority is False
        assert len(result.missing_preconditions) == 3
        assert "ksre:collector/inspect-storage-status" in result.required_collectors


    def test_facts_with_only_collector_ids_returns_pending_verification(self):
        actions_doc = self.actions_doc
        """Fresh schema-valid observations with only collector IDs / missing predicate values

        MUST NOT return ready_for_execution; must report evidence present + unverified checks.
        """
        target = ActionTarget(cluster="prod", namespace="kafka", kind="PersistentVolumeClaim", name="data-broker-0", broker_id=0)
        facts = [
            {
                "id": "ksre:fact/storage",
                "target": {"cluster": "prod", "namespace": "kafka", "kind": "PersistentVolumeClaim", "name": "data-broker-0"},
                "evidence_ref": {"collector_id": "ksre:collector/inspect-storage-status"},
                "observed_at": "2026-11-29T22:25:00Z",
                "max_age_seconds": 600,
            },
            {
                "id": "ksre:fact/isr",
                "target": {"cluster": "prod", "namespace": "kafka", "kind": "Kafka", "name": "kafka-cluster"},
                "evidence_ref": {"collector_id": "ksre:collector/inspect-isr-status"},
                "observed_at": "2026-11-29T22:25:00Z",
                "max_age_seconds": 600,
            },
            {
                "id": "ksre:fact/broker",
                "target": {"cluster": "prod", "namespace": "kafka", "kind": "Pod", "name": "broker-0"},
                "evidence_ref": {"collector_id": "ksre:collector/inspect-broker-health"},
                "observed_at": "2026-11-29T22:25:00Z",
                "max_age_seconds": 600,
            },
        ]
        result = evaluate_action_preconditions(
            actions_doc=actions_doc,
            action_id="ksre:action/delete-broker-pvc",
            observed_facts=facts,
            now="2026-11-29T22:30:00Z",
            target=target,
        )
        assert result.status == "pending_gateway_verification"
        assert result.grants_write_authority is False
        assert len(result.evidence_present) == 3
        assert len(result.unverified_checks) > 0
        assert result.failed_preconditions == []


    def test_cross_cluster_evidence_ignored(self):
        actions_doc = self.actions_doc
        """Evidence exclusively from cluster-b for a same-named pod MUST NOT verify

        any precondition for cluster-a (all stay unverified or missing).
        """
        target = ActionTarget(cluster="cluster-a", namespace="kafka", kind="Pod", name="broker-0")
        facts = [
            {
                "id": "ksre:fact/b-health",
                "target": {"cluster": "cluster-b", "namespace": "kafka", "kind": "Pod", "name": "broker-0"},
                "evidence_ref": {"collector_id": "ksre:collector/inspect-broker-health"},
                "observed_at": "2026-11-29T22:25:00Z",
                "max_age_seconds": 600,
                "phase": "Running",
                "containers_ready": True,
                "other_brokers_restarting": False,
                "cluster_brokers_healthy": True,
            },
            {
                "id": "ksre:fact/b-isr",
                "target": {"cluster": "cluster-b", "namespace": "kafka", "kind": "Kafka", "name": "kafka-cluster"},
                "evidence_ref": {"collector_id": "ksre:collector/inspect-isr-status"},
                "observed_at": "2026-11-29T22:25:00Z",
                "max_age_seconds": 600,
                "urp_count": 0,
            },
        ]
        result = evaluate_action_preconditions(
            actions_doc=actions_doc,
            action_id="ksre:action/restart-broker",
            observed_facts=facts,
            now="2026-11-29T22:30:00Z",
            target=target,
        )
        # Evidence from cluster-b is rejected; collectors for cluster-a are missing
        assert result.status == "preconditions_unmet"
        assert result.verified_preconditions == []
        assert len(result.evidence_present) == 0


    def test_pod_not_ready_must_not_mark_ready(self):
        actions_doc = self.actions_doc
        """Observation stating containers are not ready (containers_ready: False)

        MUST NOT mark pod ready and must block.
        """
        target = ActionTarget(cluster="prod", namespace="kafka", kind="Pod", name="broker-0")
        facts = [
            {
                "id": "ksre:fact/broker-health",
                "target": {"cluster": "prod", "namespace": "kafka", "kind": "Pod", "name": "broker-0"},
                "evidence_ref": {"collector_id": "ksre:collector/inspect-broker-health"},
                "observed_at": "2026-11-29T22:25:00Z",
                "max_age_seconds": 600,
                "phase": "Running",
                "containers_ready": False,  # Not ready!
                "other_brokers_restarting": False,
                "cluster_brokers_healthy": True,
                "claim": "Broker pod running but containers not ready",
            },
            {
                "id": "ksre:fact/isr-status",
                "target": {"cluster": "prod", "namespace": "kafka", "kind": "Kafka", "name": "kafka-cluster"},
                "evidence_ref": {"collector_id": "ksre:collector/inspect-isr-status"},
                "observed_at": "2026-11-29T22:25:00Z",
                "max_age_seconds": 600,
                "urp_count": 0,
            },
        ]
        result = evaluate_action_preconditions(
            actions_doc=actions_doc,
            action_id="ksre:action/restart-broker",
            observed_facts=facts,
            now="2026-11-29T22:30:00Z",
            target=target,
        )
        assert result.status == "blocked_precondition"
        assert any("containers are not ready" in f for f in result.failed_preconditions)
        assert "Broker pod is in Running phase with all containers ready." not in result.verified_preconditions


    def test_order_independent_contradictory_urp(self):
        actions_doc = self.actions_doc
        """Two equally fresh contradictory URP observations (0 and 3) evaluated in

        [obs_a, obs_b] and [obs_b, obs_a] MUST produce identical status and identical
        unresolved/conflicting check results (never flipping between pending and blocked).
        """
        target = ActionTarget(cluster="prod", namespace="kafka", kind="Pod", name="broker-0")
        health_fact = {
            "id": "ksre:fact/broker-health",
            "target": {"cluster": "prod", "namespace": "kafka", "kind": "Pod", "name": "broker-0"},
            "evidence_ref": {"collector_id": "ksre:collector/inspect-broker-health"},
            "observed_at": "2026-11-29T22:25:00Z",
            "max_age_seconds": 600,
            "phase": "Running",
            "containers_ready": True,
            "other_brokers_restarting": False,
            "cluster_brokers_healthy": True,
        }
        urp_0 = {
            "id": "ksre:fact/isr-0",
            "target": {"cluster": "prod", "namespace": "kafka", "kind": "Kafka", "name": "kafka-cluster"},
            "evidence_ref": {"collector_id": "ksre:collector/inspect-isr-status"},
            "observed_at": "2026-11-29T22:25:00Z",
            "max_age_seconds": 600,
            "urp_count": 0,
        }
        urp_3 = {
            "id": "ksre:fact/isr-3",
            "target": {"cluster": "prod", "namespace": "kafka", "kind": "Kafka", "name": "kafka-cluster"},
            "evidence_ref": {"collector_id": "ksre:collector/inspect-isr-status"},
            "observed_at": "2026-11-29T22:25:00Z",
            "max_age_seconds": 600,
            "urp_count": 3,
        }

        res_ab = evaluate_action_preconditions(
            actions_doc=actions_doc,
            action_id="ksre:action/restart-broker",
            observed_facts=[health_fact, urp_0, urp_3],
            now="2026-11-29T22:30:00Z",
            target=target,
        )
        res_ba = evaluate_action_preconditions(
            actions_doc=actions_doc,
            action_id="ksre:action/restart-broker",
            observed_facts=[health_fact, urp_3, urp_0],
            now="2026-11-29T22:30:00Z",
            target=target,
        )

        assert res_ab.status == res_ba.status == "pending_gateway_verification"
        assert res_ab.verified_preconditions == res_ba.verified_preconditions
        assert res_ab.failed_preconditions == res_ba.failed_preconditions
        assert res_ab.unverified_checks == res_ba.unverified_checks
        assert any("Contradictory observations for UnderReplicatedPartitions" in u for u in res_ab.unverified_checks)


    def test_restart_broker_architect_repro_blocked(self):
        actions_doc = self.actions_doc
        """Exact Architect repro: restart-broker with fresh observations reporting another

        broker restarting and 3 URPs MUST return a blocked verdict (NOT ready_for_execution)
        and MUST NOT state that preconditions passed.
        """
        facts = [
            {
                "id": "ksre:fact/broker-health",
                "target": {"cluster": "prod", "namespace": "kafka", "kind": "Pod", "name": "broker-0"},
                "evidence_ref": {"collector_id": "ksre:collector/inspect-broker-health"},
                "observed_at": "2026-11-29T22:25:00Z",
                "max_age_seconds": 600,
                "phase": "Running",
                "containers_ready": True,
                "other_brokers_restarting": True,
            },
            {
                "id": "ksre:fact/isr-status",
                "target": {"cluster": "prod", "namespace": "kafka", "kind": "Kafka", "name": "kafka-cluster"},
                "evidence_ref": {"collector_id": "ksre:collector/inspect-isr-status"},
                "observed_at": "2026-11-29T22:25:00Z",
                "max_age_seconds": 600,
                "urp_count": 3,
            },
        ]
        target = ActionTarget(cluster="prod", namespace="kafka", kind="Pod", name="broker-0")
        result = evaluate_action_preconditions(
            actions_doc=actions_doc,
            action_id="ksre:action/restart-broker",
            observed_facts=facts,
            now="2026-11-29T22:30:00Z",
            target=target,
        )
        assert result.status == "blocked_precondition"
        assert result.grants_write_authority is False
        assert len(result.failed_preconditions) >= 2
        assert any("UnderReplicatedPartitions" in p or "URP" in p for p in result.failed_preconditions)
        assert any("Another broker" in p for p in result.failed_preconditions)
        assert result.status != "ready_for_execution"


    def test_target_kind_validation_rejects_mismatched_kind(self):
        actions_doc = self.actions_doc
        """delete-broker-pvc naming a Pod instead of a PersistentVolumeClaim is rejected."""
        bad_target = ActionTarget(cluster="prod", namespace="kafka", kind="Pod", name="broker-0")
        result = evaluate_action_preconditions(
            actions_doc=actions_doc,
            action_id="ksre:action/delete-broker-pvc",
            observed_facts=[],
            now="2026-11-29T22:30:00Z",
            target=bad_target,
        )
        assert result.status == "blocked_precondition"
        assert any("requires target of kind 'PersistentVolumeClaim'" in f for f in result.failed_preconditions)


    def test_pvc_survival_aggregate_only_summary_leaves_unverified(self):
        actions_doc = self.actions_doc
        """Aggregate-only URP=0 + min_rf=3 summary (without per-partition survivor evidence)

        MUST leave the PVC survival check unverified.
        """
        target = ActionTarget(cluster="prod", namespace="kafka", kind="PersistentVolumeClaim", name="data-broker-0", broker_id=0)
        facts = [
            {
                "id": "ksre:fact/storage",
                "target": {"cluster": "prod", "namespace": "kafka", "kind": "PersistentVolumeClaim", "name": "data-broker-0"},
                "evidence_ref": {"collector_id": "ksre:collector/inspect-storage-status"},
                "observed_at": "2026-11-29T22:25:00Z",
                "max_age_seconds": 600,
            },
            {
                "id": "ksre:fact/isr",
                "target": {"cluster": "prod", "namespace": "kafka", "kind": "Kafka", "name": "kafka-cluster"},
                "evidence_ref": {"collector_id": "ksre:collector/inspect-isr-status"},
                "observed_at": "2026-11-29T22:25:00Z",
                "max_age_seconds": 600,
                "urp_count": 0,
                "min_replication_factor": 3,
            },
            {
                "id": "ksre:fact/broker",
                "target": {"cluster": "prod", "namespace": "kafka", "kind": "Pod", "name": "broker-0"},
                "evidence_ref": {"collector_id": "ksre:collector/inspect-broker-health"},
                "observed_at": "2026-11-29T22:25:00Z",
                "max_age_seconds": 600,
                "decommissioned": True,
            },
        ]
        result = evaluate_action_preconditions(
            actions_doc=actions_doc,
            action_id="ksre:action/delete-broker-pvc",
            observed_facts=facts,
            now="2026-11-29T22:30:00Z",
            target=target,
        )
        assert result.status == "pending_gateway_verification"
        assert any("Per-partition survivor inventory is unverified" in u for u in result.unverified_checks)
        assert "All partition replicas hosted on target broker have in-sync copies on remaining healthy brokers (URP == 0 and min_replication_factor >= 2)." not in result.verified_preconditions


    def test_delete_broker_pvc_rf1_partition_blocked(self):
        actions_doc = self.actions_doc
        """Per-partition evidence where one partition has RF == 1 (even with URP == 0) blocks."""
        target = ActionTarget(
            cluster="prod",
            namespace="kafka",
            kind="PersistentVolumeClaim",
            name="data-broker-0",
            broker_id=0,
            kafka_cluster="kafka-cluster",
        )
        facts = [
            {
                "id": "ksre:fact/storage",
                "target": {"cluster": "prod", "namespace": "kafka", "kind": "PersistentVolumeClaim", "name": "data-broker-0"},
                "evidence_ref": {"collector_id": "ksre:collector/inspect-storage-status"},
                "observed_at": "2026-11-29T22:25:00Z",
                "max_age_seconds": 600,
                "broker_id": 0,
                "kafka_cluster": "kafka-cluster",
            },
            {
                "id": "ksre:fact/isr",
                "target": {"cluster": "prod", "namespace": "kafka", "kind": "Kafka", "name": "kafka-cluster"},
                "evidence_ref": {"collector_id": "ksre:collector/inspect-isr-status"},
                "observed_at": "2026-11-29T22:25:00Z",
                "max_age_seconds": 600,
                "kafka_cluster": "kafka-cluster",
                "urp_count": 0,
                "complete_partition_inventory": True,
                "target_broker_id": 0,
                "hosted_partition_count": 2,
                "healthy_surviving_brokers": [1, 2],
                "partitions": [
                    {"topic": "topic-a", "partition": 0, "replicas": [0, 1], "isr": [0, 1], "offline": False},
                    {"topic": "topic-single", "partition": 0, "replicas": [0], "isr": [0], "offline": False},  # RF == 1!
                ],
            },
            {
                "id": "ksre:fact/broker",
                "target": {"cluster": "prod", "namespace": "kafka", "kind": "Pod", "name": "broker-0"},
                "evidence_ref": {"collector_id": "ksre:collector/inspect-broker-health"},
                "observed_at": "2026-11-29T22:25:00Z",
                "max_age_seconds": 600,
                "broker_id": 0,
                "kafka_cluster": "kafka-cluster",
                "decommissioned": True,
            },
        ]
        result = evaluate_action_preconditions(
            actions_doc=actions_doc,
            action_id="ksre:action/delete-broker-pvc",
            observed_facts=facts,
            now="2026-11-29T22:30:00Z",
            target=target,
        )
        assert result.status == "blocked_precondition"
        assert any("replication_factor < 2" in f for f in result.failed_preconditions)


    def test_delete_broker_pvc_no_surviving_healthy_isr_blocked(self):
        actions_doc = self.actions_doc
        """Per-partition evidence where the only other ISR replica is on an unhealthy/offline broker blocks."""
        target = ActionTarget(
            cluster="prod",
            namespace="kafka",
            kind="PersistentVolumeClaim",
            name="data-broker-0",
            broker_id=0,
            kafka_cluster="kafka-cluster",
        )
        facts = [
            {
                "id": "ksre:fact/storage",
                "target": {"cluster": "prod", "namespace": "kafka", "kind": "PersistentVolumeClaim", "name": "data-broker-0"},
                "evidence_ref": {"collector_id": "ksre:collector/inspect-storage-status"},
                "observed_at": "2026-11-29T22:25:00Z",
                "max_age_seconds": 600,
                "broker_id": 0,
                "kafka_cluster": "kafka-cluster",
            },
            {
                "id": "ksre:fact/isr",
                "target": {"cluster": "prod", "namespace": "kafka", "kind": "Kafka", "name": "kafka-cluster"},
                "evidence_ref": {"collector_id": "ksre:collector/inspect-isr-status"},
                "observed_at": "2026-11-29T22:25:00Z",
                "max_age_seconds": 600,
                "kafka_cluster": "kafka-cluster",
                "urp_count": 0,
                "complete_partition_inventory": True,
                "target_broker_id": 0,
                "hosted_partition_count": 1,
                "healthy_surviving_brokers": [1],  # broker 2 is degraded/offline
                "partitions": [
                    {"topic": "topic-a", "partition": 0, "replicas": [0, 2], "isr": [0, 2], "offline": False},  # broker 2 not in healthy_surviving_brokers
                ],
            },
            {
                "id": "ksre:fact/broker",
                "target": {"cluster": "prod", "namespace": "kafka", "kind": "Pod", "name": "broker-0"},
                "evidence_ref": {"collector_id": "ksre:collector/inspect-broker-health"},
                "observed_at": "2026-11-29T22:25:00Z",
                "max_age_seconds": 600,
                "broker_id": 0,
                "kafka_cluster": "kafka-cluster",
                "decommissioned": True,
            },
        ]
        result = evaluate_action_preconditions(
            actions_doc=actions_doc,
            action_id="ksre:action/delete-broker-pvc",
            observed_facts=facts,
            now="2026-11-29T22:30:00Z",
            target=target,
        )
        assert result.status == "blocked_precondition"
        assert any("no surviving in-sync replica on healthy surviving brokers" in f for f in result.failed_preconditions)


    def test_patch_gitops_managed_cr_blocked_under_r3(self):
        actions_doc = self.actions_doc
        """Live patch of GitOps-synced CR is blocked/redirected under R3."""
        facts = [
            {
                "id": "ksre:fact/drift",
                "target": {"cluster": "prod", "namespace": "kafka", "kind": "Kafka", "name": "my-cluster"},
                "evidence_ref": {"collector_id": "ksre:collector/inspect-argocd-sync-drift"},
                "observed_at": "2026-11-29T22:25:00Z",
                "max_age_seconds": 600,
                "gitops_managed": True,
                "argo_synced": True,
            },
            {
                "id": "ksre:fact/ownership",
                "target": {"cluster": "prod", "namespace": "kafka", "kind": "Kafka", "name": "my-cluster"},
                "evidence_ref": {"collector_id": "ksre:collector/inspect-resource-ownership"},
                "observed_at": "2026-11-29T22:25:00Z",
                "max_age_seconds": 600,
            },
        ]
        target = ActionTarget(cluster="prod", namespace="kafka", kind="Kafka", name="my-cluster")
        ownership_res = ResolutionResult(
            status="resolved",
            action_verdict="prohibited",
            blocked=True,
            safe_change_target="ksre:resource/gitops-kafka-repo",
            invariants_violated=["ksre:ownership-invariant/R3"],
        )
        result = evaluate_action_preconditions(
            actions_doc=actions_doc,
            action_id="ksre:action/patch-gitops-managed-cr",
            observed_facts=facts,
            now="2026-11-29T22:30:00Z",
            target=target,
            ownership_result=ownership_res,
        )
        assert result.status == "blocked_by_ownership"
        assert result.grants_write_authority is False


    def test_omitted_ownership_verdict_does_not_default_to_unblocked(self):
        actions_doc = self.actions_doc
        """Omitted ownership verdict MUST NOT default to unblocked."""
        facts = [
            {
                "id": "ksre:fact/broker-health",
                "target": {"cluster": "prod", "namespace": "kafka", "kind": "Pod", "name": "broker-0"},
                "evidence_ref": {"collector_id": "ksre:collector/inspect-broker-health"},
                "observed_at": "2026-11-29T22:25:00Z",
                "max_age_seconds": 600,
                "phase": "Running",
                "containers_ready": True,
                "other_brokers_restarting": False,
                "cluster_brokers_healthy": True,
            },
            {
                "id": "ksre:fact/isr-status",
                "target": {"cluster": "prod", "namespace": "kafka", "kind": "Kafka", "name": "kafka-cluster"},
                "evidence_ref": {"collector_id": "ksre:collector/inspect-isr-status"},
                "observed_at": "2026-11-29T22:25:00Z",
                "max_age_seconds": 600,
                "urp_count": 0,
            },
        ]
        target = ActionTarget(cluster="prod", namespace="kafka", kind="Pod", name="broker-0")
        result = evaluate_action_preconditions(
            actions_doc=actions_doc,
            action_id="ksre:action/restart-broker",
            observed_facts=facts,
            now="2026-11-29T22:30:00Z",
            target=target,
            plan_revision="rev-1",
        )
        assert result.status != "ready_for_execution"
        assert result.status == "pending_gateway_verification"
        assert any("ownership" in u.lower() for u in result.unverified_checks)


    def test_bare_boolean_ownership_clearance_rejected(self):
        actions_doc = self.actions_doc
        """Bare boolean ownership clearance is rejected."""
        facts = [
            {
                "id": "ksre:fact/broker-health",
                "target": {"cluster": "prod", "namespace": "kafka", "kind": "Pod", "name": "broker-0"},
                "evidence_ref": {"collector_id": "ksre:collector/inspect-broker-health"},
                "observed_at": "2026-11-29T22:25:00Z",
                "max_age_seconds": 600,
                "phase": "Running",
                "containers_ready": True,
                "other_brokers_restarting": False,
                "cluster_brokers_healthy": True,
            },
            {
                "id": "ksre:fact/isr-status",
                "target": {"cluster": "prod", "namespace": "kafka", "kind": "Kafka", "name": "kafka-cluster"},
                "evidence_ref": {"collector_id": "ksre:collector/inspect-isr-status"},
                "observed_at": "2026-11-29T22:25:00Z",
                "max_age_seconds": 600,
                "urp_count": 0,
            },
        ]
        target = ActionTarget(cluster="prod", namespace="kafka", kind="Pod", name="broker-0")
        result = evaluate_action_preconditions(
            actions_doc=actions_doc,
            action_id="ksre:action/restart-broker",
            observed_facts=facts,
            now="2026-11-29T22:30:00Z",
            target=target,
            ownership_cleared=True,  # Bare boolean!
            plan_revision="rev-1",
        )
        assert result.status == "pending_gateway_verification"
        assert any("Bare boolean ownership clearance is prohibited" in u or "omitted" in u for u in result.unverified_checks)


    def test_unattested_ownership_clearance_rejected(self):
        actions_doc = self.actions_doc
        """OwnershipClearance with verified_by_gateway=False does not grant readiness."""
        facts = [
            {
                "id": "ksre:fact/broker-health",
                "target": {"cluster": "prod", "namespace": "kafka", "kind": "Pod", "name": "broker-0"},
                "evidence_ref": {"collector_id": "ksre:collector/inspect-broker-health"},
                "observed_at": "2026-11-29T22:25:00Z",
                "max_age_seconds": 600,
                "phase": "Running",
                "containers_ready": True,
                "other_brokers_restarting": False,
                "cluster_brokers_healthy": True,
            },
            {
                "id": "ksre:fact/isr-status",
                "target": {"cluster": "prod", "namespace": "kafka", "kind": "Kafka", "name": "kafka-cluster"},
                "evidence_ref": {"collector_id": "ksre:collector/inspect-isr-status"},
                "observed_at": "2026-11-29T22:25:00Z",
                "max_age_seconds": 600,
                "urp_count": 0,
            },
        ]
        target = ActionTarget(cluster="prod", namespace="kafka", kind="Pod", name="broker-0")
        unattested_clearance = OwnershipClearance(
            action_id="ksre:action/restart-broker",
            target=target,
            plan_revision="rev-1",
            verdict="cleared",
            verified_by_gateway=False,  # Unattested!
        )
        result = evaluate_action_preconditions(
            actions_doc=actions_doc,
            action_id="ksre:action/restart-broker",
            observed_facts=facts,
            now="2026-11-29T22:30:00Z",
            target=target,
            ownership=unattested_clearance,
            plan_revision="rev-1",
        )
        assert result.status == "pending_gateway_verification"
        assert any("not attested by execution gateway" in u for u in result.unverified_checks)


    def test_bound_approval_validation_rejects_invalid(self):
        actions_doc = self.actions_doc
        """Bare boolean / mismatched target / mismatched revision / mismatched preconditions / expired approval / unattested

        MUST NOT satisfy approval.
        """
        target = ActionTarget(
            cluster="prod",
            namespace="kafka",
            kind="PersistentVolumeClaim",
            name="data-broker-0",
            broker_id=0,
            kafka_cluster="kafka-cluster",
        )
        facts = [
            {
                "id": "ksre:fact/storage",
                "target": {"cluster": "prod", "namespace": "kafka", "kind": "PersistentVolumeClaim", "name": "data-broker-0"},
                "evidence_ref": {"collector_id": "ksre:collector/inspect-storage-status"},
                "observed_at": "2026-11-29T22:25:00Z",
                "max_age_seconds": 600,
                "broker_id": 0,
                "kafka_cluster": "kafka-cluster",
            },
            {
                "id": "ksre:fact/isr",
                "target": {"cluster": "prod", "namespace": "kafka", "kind": "Kafka", "name": "kafka-cluster"},
                "evidence_ref": {"collector_id": "ksre:collector/inspect-isr-status"},
                "observed_at": "2026-11-29T22:25:00Z",
                "max_age_seconds": 600,
                "kafka_cluster": "kafka-cluster",
                "urp_count": 0,
                "complete_partition_inventory": True,
                "target_broker_id": 0,
                "hosted_partition_count": 1,
                "healthy_surviving_brokers": [1, 2],
                "partitions": [
                    {"topic": "topic-a", "partition": 0, "replicas": [0, 1, 2], "isr": [0, 1, 2], "offline": False},
                ],
            },
            {
                "id": "ksre:fact/broker",
                "target": {"cluster": "prod", "namespace": "kafka", "kind": "Pod", "name": "broker-0"},
                "evidence_ref": {"collector_id": "ksre:collector/inspect-broker-health"},
                "observed_at": "2026-11-29T22:25:00Z",
                "max_age_seconds": 600,
                "broker_id": 0,
                "kafka_cluster": "kafka-cluster",
                "decommissioned": True,
            },
        ]
        ownership_cleared = OwnershipClearance(
            action_id="ksre:action/delete-broker-pvc",
            target=target,
            plan_revision="rev-1",
            verdict="cleared",
            verified_by_gateway=True,
        )
        eval_time = "2026-11-29T22:30:00Z"

        # 1. Bare boolean approved_by_human=True rejected
        res1 = evaluate_action_preconditions(
            actions_doc=actions_doc,
            action_id="ksre:action/delete-broker-pvc",
            observed_facts=facts,
            now=eval_time,
            target=target,
            ownership=ownership_cleared,
            plan_revision="rev-1",
            approved_by_human=True,
        )
        assert res1.status == "requires_approval"

        # 2. Bare boolean approval=True rejected
        res2 = evaluate_action_preconditions(
            actions_doc=actions_doc,
            action_id="ksre:action/delete-broker-pvc",
            observed_facts=facts,
            now=eval_time,
            target=target,
            ownership=ownership_cleared,
            plan_revision="rev-1",
            approval=True,
        )
        assert res2.status == "requires_approval"

        verified = res1.verified_preconditions

        # 3. Mismatched target in BoundApproval (broker-99 instead of data-broker-0)
        bad_target_approval = BoundApproval(
            action_id="ksre:action/delete-broker-pvc",
            target={"cluster": "prod", "namespace": "kafka", "kind": "PersistentVolumeClaim", "name": "data-broker-99"},
            plan_revision="rev-1",
            preconditions=verified,
            expires_at="2026-11-29T23:00:00Z",
            approver="sre-commander",
            verified_by_gateway=True,
        )
        res3 = evaluate_action_preconditions(
            actions_doc=actions_doc,
            action_id="ksre:action/delete-broker-pvc",
            observed_facts=facts,
            now=eval_time,
            target=target,
            ownership=ownership_cleared,
            plan_revision="rev-1",
            approval=bad_target_approval,
        )
        assert res3.status == "approval_mismatch"

        # 4. Mismatched plan_revision
        bad_rev_approval = BoundApproval(
            action_id="ksre:action/delete-broker-pvc",
            target=target,
            plan_revision="rev-999",
            preconditions=verified,
            expires_at="2026-11-29T23:00:00Z",
            approver="sre-commander",
            verified_by_gateway=True,
        )
        res4 = evaluate_action_preconditions(
            actions_doc=actions_doc,
            action_id="ksre:action/delete-broker-pvc",
            observed_facts=facts,
            now=eval_time,
            target=target,
            ownership=ownership_cleared,
            plan_revision="rev-1",
            approval=bad_rev_approval,
        )
        assert res4.status == "approval_mismatch"

        # 5. Empty approver
        empty_approver = BoundApproval(
            action_id="ksre:action/delete-broker-pvc",
            target=target,
            plan_revision="rev-1",
            preconditions=verified,
            expires_at="2026-11-29T23:00:00Z",
            approver="",  # Empty!
            verified_by_gateway=True,
        )
        res5 = evaluate_action_preconditions(
            actions_doc=actions_doc,
            action_id="ksre:action/delete-broker-pvc",
            observed_facts=facts,
            now=eval_time,
            target=target,
            ownership=ownership_cleared,
            plan_revision="rev-1",
            approval=empty_approver,
        )
        assert res5.status == "approval_mismatch"

        # 6. Mismatched preconditions
        bad_precond_approval = BoundApproval(
            action_id="ksre:action/delete-broker-pvc",
            target=target,
            plan_revision="rev-1",
            preconditions=["unrelated precondition"],
            expires_at="2026-11-29T23:00:00Z",
            approver="sre-commander",
            verified_by_gateway=True,
        )
        res6 = evaluate_action_preconditions(
            actions_doc=actions_doc,
            action_id="ksre:action/delete-broker-pvc",
            observed_facts=facts,
            now=eval_time,
            target=target,
            ownership=ownership_cleared,
            plan_revision="rev-1",
            approval=bad_precond_approval,
        )
        assert res6.status == "approval_mismatch"

        # 7. Expired approval
        expired_approval = BoundApproval(
            action_id="ksre:action/delete-broker-pvc",
            target=target,
            plan_revision="rev-1",
            preconditions=verified,
            expires_at="2026-11-29T21:00:00Z",  # in the past
            approver="sre-commander",
            verified_by_gateway=True,
        )
        res7 = evaluate_action_preconditions(
            actions_doc=actions_doc,
            action_id="ksre:action/delete-broker-pvc",
            observed_facts=facts,
            now=eval_time,
            target=target,
            ownership=ownership_cleared,
            plan_revision="rev-1",
            approval=expired_approval,
        )
        assert res7.status == "approval_expired"

        # 8. Unattested approval (verified_by_gateway=False)
        unattested_app = BoundApproval(
            action_id="ksre:action/delete-broker-pvc",
            target=target,
            plan_revision="rev-1",
            preconditions=verified,
            expires_at="2026-11-29T23:00:00Z",
            approver="sre-commander",
            verified_by_gateway=False,  # Unattested!
        )
        res8 = evaluate_action_preconditions(
            actions_doc=actions_doc,
            action_id="ksre:action/delete-broker-pvc",
            observed_facts=facts,
            now=eval_time,
            target=target,
            ownership=ownership_cleared,
            plan_revision="rev-1",
            approval=unattested_app,
        )
        assert res8.status == "pending_gateway_verification"


    def test_positive_path_with_valid_bound_approval_ready(self):
        actions_doc = self.actions_doc
        """Positive PVC deletion path naming exact PersistentVolumeClaim target, complete per-partition

        survivor evidence, gateway-verified ownership clearance, and gateway-verified BoundApproval.
        """
        target = ActionTarget(
            cluster="prod",
            namespace="kafka",
            kind="PersistentVolumeClaim",
            name="data-broker-0",
            broker_id=0,
            kafka_cluster="kafka-cluster",
        )
        facts = [
            {
                "id": "ksre:fact/storage",
                "target": {"cluster": "prod", "namespace": "kafka", "kind": "PersistentVolumeClaim", "name": "data-broker-0"},
                "evidence_ref": {"collector_id": "ksre:collector/inspect-storage-status"},
                "observed_at": "2026-11-29T22:25:00Z",
                "max_age_seconds": 600,
                "broker_id": 0,
                "kafka_cluster": "kafka-cluster",
            },
            {
                "id": "ksre:fact/isr",
                "target": {"cluster": "prod", "namespace": "kafka", "kind": "Kafka", "name": "kafka-cluster"},
                "evidence_ref": {"collector_id": "ksre:collector/inspect-isr-status"},
                "observed_at": "2026-11-29T22:25:00Z",
                "max_age_seconds": 600,
                "kafka_cluster": "kafka-cluster",
                "urp_count": 0,
                "complete_partition_inventory": True,
                "target_broker_id": 0,
                "hosted_partition_count": 2,
                "healthy_surviving_brokers": [1, 2],
                "partitions": [
                    {"topic": "orders", "partition": 0, "replicas": [0, 1, 2], "isr": [0, 1, 2], "offline": False},
                    {"topic": "users", "partition": 0, "replicas": [0, 1], "isr": [0, 1], "offline": False},
                ],
            },
            {
                "id": "ksre:fact/broker",
                "target": {"cluster": "prod", "namespace": "kafka", "kind": "Pod", "name": "broker-0"},
                "evidence_ref": {"collector_id": "ksre:collector/inspect-broker-health"},
                "observed_at": "2026-11-29T22:25:00Z",
                "max_age_seconds": 600,
                "broker_id": 0,
                "kafka_cluster": "kafka-cluster",
                "decommissioned": True,
            },
        ]
        ownership_cleared = OwnershipClearance(
            action_id="ksre:action/delete-broker-pvc",
            target=target,
            plan_revision="rev-1",
            verdict="cleared",
            verified_by_gateway=True,
        )
        eval_time = "2026-11-29T22:30:00Z"

        # First evaluate without approval to inspect verified_preconditions
        pre_res = evaluate_action_preconditions(
            actions_doc=actions_doc,
            action_id="ksre:action/delete-broker-pvc",
            observed_facts=facts,
            now=eval_time,
            target=target,
            ownership=ownership_cleared,
            plan_revision="rev-1",
        )
        assert pre_res.status == "requires_approval"
        assert len(pre_res.verified_preconditions) >= 2

        # Provide valid gateway-attested bound approval
        valid_approval = BoundApproval(
            action_id="ksre:action/delete-broker-pvc",
            target=target,
            plan_revision="rev-1",
            preconditions=pre_res.verified_preconditions,
            expires_at="2026-11-29T23:00:00Z",
            approver="sre-commander",
            verified_by_gateway=True,
        )
        result = evaluate_action_preconditions(
            actions_doc=actions_doc,
            action_id="ksre:action/delete-broker-pvc",
            observed_facts=facts,
            now=eval_time,
            target=target,
            ownership=ownership_cleared,
            approval=valid_approval,
            plan_revision="rev-1",
        )
        assert result.status == "ready_for_execution"
        assert result.grants_write_authority is False


    def test_positive_path_lossless_action_ready_without_approval(self):
        actions_doc = self.actions_doc
        """Positive path for lossless action (restart-broker) with all passing predicates and gateway-attested ownership."""
        facts = [
            {
                "id": "ksre:fact/broker-health",
                "target": {"cluster": "prod", "namespace": "kafka", "kind": "Pod", "name": "broker-0"},
                "evidence_ref": {"collector_id": "ksre:collector/inspect-broker-health"},
                "observed_at": "2026-11-29T22:25:00Z",
                "max_age_seconds": 600,
                "phase": "Running",
                "containers_ready": True,
                "other_brokers_restarting": False,
                "cluster_brokers_healthy": True,
            },
            {
                "id": "ksre:fact/isr-status",
                "target": {"cluster": "prod", "namespace": "kafka", "kind": "Kafka", "name": "kafka-cluster"},
                "evidence_ref": {"collector_id": "ksre:collector/inspect-isr-status"},
                "observed_at": "2026-11-29T22:25:00Z",
                "max_age_seconds": 600,
                "urp_count": 0,
            },
        ]
        target = ActionTarget(cluster="prod", namespace="kafka", kind="Pod", name="broker-0")
        ownership_cleared = OwnershipClearance(
            action_id="ksre:action/restart-broker",
            target=target,
            plan_revision="rev-1",
            verdict="cleared",
            verified_by_gateway=True,
        )
        result = evaluate_action_preconditions(
            actions_doc=actions_doc,
            action_id="ksre:action/restart-broker",
            observed_facts=facts,
            now="2026-11-29T22:30:00Z",
            target=target,
            ownership=ownership_cleared,
            plan_revision="rev-1",
        )
        assert result.status == "ready_for_execution"
        assert result.grants_write_authority is False
        assert len(result.verified_preconditions) == 3


    def test_duplicate_action_id_raises_value_error(self):
        bad_doc = {
            "version": "0.2.0",
            "namespace": "ksre",
            "actions": [
                {"id": "ksre:action/restart-broker", "action_class": "ksre:action-class/write"},
                {"id": "ksre:action/restart-broker", "action_class": "ksre:action-class/destructive"},
            ],
        }
        with self.assertRaisesRegex(ValueError, "Duplicate action id"):
            evaluate_action_preconditions(
                actions_doc=bad_doc,
                action_id="ksre:action/restart-broker",
                observed_facts=[],
                now="2026-11-29T22:30:00Z",
            )


    def test_action_blocked_by_ownership(self):
        actions_doc = self.actions_doc
        result = evaluate_action_preconditions(
            actions_doc=actions_doc,
            action_id="ksre:action/overwrite-ca-secret",
            observed_facts=[],
            now="2026-11-29T22:30:00Z",
            ownership_blocked=True,
        )
        assert result.status == "blocked_by_ownership"
        assert result.grants_write_authority is False
        assert "ksre:ownership-invariant/R1" in result.related_ownership_invariants


    def test_stale_facts_fail_preconditions(self):
        actions_doc = self.actions_doc
        stale_facts = [
            {
                "id": "ksre:fact/cg",
                "evidence_ref": {"collector_id": "ksre:collector/inspect-consumer-group-state"},
                "observed_at": "2026-11-29T21:00:00Z",
                "max_age_seconds": 300,  # 1 hour old, max_age 5 min
            }
        ]
        result = evaluate_action_preconditions(
            actions_doc=actions_doc,
            action_id="ksre:action/reset-consumer-offsets",
            observed_facts=stale_facts,
            now="2026-11-29T22:30:00Z",
        )
        assert result.status == "preconditions_unmet"
        assert "ksre:collector/inspect-consumer-group-state" in result.stale_collectors


    def test_evaluate_action_with_bundled_model(self):
        result = evaluate_action_preconditions(
            actions_doc=None,
            action_id="ksre:action/restart-broker",
            observed_facts=[],
            now="2026-11-29T22:30:00Z",
        )
        assert result.action_id == "ksre:action/restart-broker"
        assert result.status == "preconditions_unmet"
        assert "ksre:collector/inspect-broker-health" in result.required_collectors


    def test_broker_9_decommissioned_pod_does_not_verify_broker_0_pvc(self):
        actions_doc = self.actions_doc
        """Broker 9's decommissioned pod in the same namespace does NOT verify decommissioning for broker 0's PVC."""
        target = ActionTarget(
            cluster="prod",
            namespace="kafka",
            kind="PersistentVolumeClaim",
            name="data-broker-0",
            broker_id=0,
            kafka_cluster="kafka-cluster",
        )
        facts = [
            {
                "id": "ksre:fact/storage",
                "target": {"cluster": "prod", "namespace": "kafka", "kind": "PersistentVolumeClaim", "name": "data-broker-0"},
                "evidence_ref": {"collector_id": "ksre:collector/inspect-storage-status"},
                "observed_at": "2026-11-29T22:25:00Z",
                "max_age_seconds": 600,
                "broker_id": 0,
                "kafka_cluster": "kafka-cluster",
            },
            {
                "id": "ksre:fact/isr",
                "target": {"cluster": "prod", "namespace": "kafka", "kind": "Kafka", "name": "kafka-cluster"},
                "evidence_ref": {"collector_id": "ksre:collector/inspect-isr-status"},
                "observed_at": "2026-11-29T22:25:00Z",
                "max_age_seconds": 600,
                "kafka_cluster": "kafka-cluster",
                "urp_count": 0,
                "complete_partition_inventory": True,
                "target_broker_id": 0,
                "hosted_partition_count": 1,
                "healthy_surviving_brokers": [1, 2],
                "partitions": [
                    {"topic": "topic-a", "partition": 0, "replicas": [0, 1], "isr": [0, 1], "offline": False},
                ],
            },
            {
                "id": "ksre:fact/broker-9",
                "target": {"cluster": "prod", "namespace": "kafka", "kind": "Pod", "name": "broker-9"},  # Broker 9, NOT broker 0!
                "evidence_ref": {"collector_id": "ksre:collector/inspect-broker-health"},
                "observed_at": "2026-11-29T22:25:00Z",
                "max_age_seconds": 600,
                "broker_id": 9,
                "kafka_cluster": "kafka-cluster",
                "decommissioned": True,
            },
        ]
        result = evaluate_action_preconditions(
            actions_doc=actions_doc,
            action_id="ksre:action/delete-broker-pvc",
            observed_facts=facts,
            now="2026-11-29T22:30:00Z",
            target=target,
        )
        assert result.status == "pending_gateway_verification"
        assert "Target broker has been decommissioned or replaced in Strimzi KafkaNodePool specification." not in result.verified_preconditions
        assert any("Broker decommissioned or replaced check unverified for target broker 0" in u for u in result.unverified_checks)


    def test_partition_inventory_cross_namespace_and_cross_kafka_cr_rejected(self):
        actions_doc = self.actions_doc
        """Partition inventory from a different Kafka CR in another namespace or same namespace does NOT verify PVC survival."""
        target = ActionTarget(
            cluster="prod",
            namespace="kafka",
            kind="PersistentVolumeClaim",
            name="data-broker-0",
            broker_id=0,
            kafka_cluster="kafka-cluster",
        )
        # 1. Cross-namespace Kafka CR
        facts_cross_ns = [
            {
                "id": "ksre:fact/storage",
                "target": {"cluster": "prod", "namespace": "kafka", "kind": "PersistentVolumeClaim", "name": "data-broker-0"},
                "evidence_ref": {"collector_id": "ksre:collector/inspect-storage-status"},
                "observed_at": "2026-11-29T22:25:00Z",
                "max_age_seconds": 600,
                "broker_id": 0,
                "kafka_cluster": "kafka-cluster",
            },
            {
                "id": "ksre:fact/isr-cross-ns",
                "target": {"cluster": "prod", "namespace": "other-ns", "kind": "Kafka", "name": "kafka-cluster"},  # other-ns!
                "evidence_ref": {"collector_id": "ksre:collector/inspect-isr-status"},
                "observed_at": "2026-11-29T22:25:00Z",
                "max_age_seconds": 600,
                "kafka_cluster": "kafka-cluster",
                "urp_count": 0,
                "complete_partition_inventory": True,
                "target_broker_id": 0,
                "hosted_partition_count": 1,
                "healthy_surviving_brokers": [1, 2],
                "partitions": [
                    {"topic": "topic-a", "partition": 0, "replicas": [0, 1], "isr": [0, 1], "offline": False},
                ],
            },
            {
                "id": "ksre:fact/broker",
                "target": {"cluster": "prod", "namespace": "kafka", "kind": "Pod", "name": "broker-0"},
                "evidence_ref": {"collector_id": "ksre:collector/inspect-broker-health"},
                "observed_at": "2026-11-29T22:25:00Z",
                "max_age_seconds": 600,
                "broker_id": 0,
                "kafka_cluster": "kafka-cluster",
                "decommissioned": True,
            },
        ]
        res1 = evaluate_action_preconditions(
            actions_doc=actions_doc,
            action_id="ksre:action/delete-broker-pvc",
            observed_facts=facts_cross_ns,
            now="2026-11-29T22:30:00Z",
            target=target,
        )
        # The cross-namespace collector evidence is rejected so collector is missing
        assert res1.status == "preconditions_unmet"
        assert "ksre:collector/inspect-isr-status" not in res1.evidence_present

        # 2. Same namespace but different Kafka CR
        facts_diff_cr = [
            {
                "id": "ksre:fact/storage",
                "target": {"cluster": "prod", "namespace": "kafka", "kind": "PersistentVolumeClaim", "name": "data-broker-0"},
                "evidence_ref": {"collector_id": "ksre:collector/inspect-storage-status"},
                "observed_at": "2026-11-29T22:25:00Z",
                "max_age_seconds": 600,
                "broker_id": 0,
                "kafka_cluster": "kafka-cluster",
            },
            {
                "id": "ksre:fact/isr-diff-cr",
                "target": {"cluster": "prod", "namespace": "kafka", "kind": "Kafka", "name": "different-kafka-cr"},  # different CR!
                "evidence_ref": {"collector_id": "ksre:collector/inspect-isr-status"},
                "observed_at": "2026-11-29T22:25:00Z",
                "max_age_seconds": 600,
                "kafka_cluster": "different-kafka-cr",
                "urp_count": 0,
                "complete_partition_inventory": True,
                "target_broker_id": 0,
                "hosted_partition_count": 1,
                "healthy_surviving_brokers": [1, 2],
                "partitions": [
                    {"topic": "topic-a", "partition": 0, "replicas": [0, 1], "isr": [0, 1], "offline": False},
                ],
            },
            {
                "id": "ksre:fact/broker",
                "target": {"cluster": "prod", "namespace": "kafka", "kind": "Pod", "name": "broker-0"},
                "evidence_ref": {"collector_id": "ksre:collector/inspect-broker-health"},
                "observed_at": "2026-11-29T22:25:00Z",
                "max_age_seconds": 600,
                "broker_id": 0,
                "kafka_cluster": "kafka-cluster",
                "decommissioned": True,
            },
        ]
        res2 = evaluate_action_preconditions(
            actions_doc=actions_doc,
            action_id="ksre:action/delete-broker-pvc",
            observed_facts=facts_diff_cr,
            now="2026-11-29T22:30:00Z",
            target=target,
        )
        assert res2.status == "preconditions_unmet"
        assert "ksre:collector/inspect-isr-status" not in res2.evidence_present


    def test_missing_pvc_broker_kafka_binding_leaves_unverified(self):
        actions_doc = self.actions_doc
        """Unresolved / missing PVC -> broker -> Kafka CR binding leaves decommissioning and PVC survival unverified."""
        # Target missing kafka_cluster and broker_id
        target_unbound = ActionTarget(
            cluster="prod",
            namespace="kafka",
            kind="PersistentVolumeClaim",
            name="data-broker-0",
        )
        facts = [
            {
                "id": "ksre:fact/storage",
                "target": {"cluster": "prod", "namespace": "kafka", "kind": "PersistentVolumeClaim", "name": "data-broker-0"},
                "evidence_ref": {"collector_id": "ksre:collector/inspect-storage-status"},
                "observed_at": "2026-11-29T22:25:00Z",
                "max_age_seconds": 600,
            },
            {
                "id": "ksre:fact/isr",
                "target": {"cluster": "prod", "namespace": "kafka", "kind": "Kafka", "name": "kafka-cluster"},
                "evidence_ref": {"collector_id": "ksre:collector/inspect-isr-status"},
                "observed_at": "2026-11-29T22:25:00Z",
                "max_age_seconds": 600,
                "urp_count": 0,
                "complete_partition_inventory": True,
                "target_broker_id": 0,
                "hosted_partition_count": 1,
                "healthy_surviving_brokers": [1, 2],
                "partitions": [
                    {"topic": "topic-a", "partition": 0, "replicas": [0, 1], "isr": [0, 1], "offline": False},
                ],
            },
            {
                "id": "ksre:fact/broker",
                "target": {"cluster": "prod", "namespace": "kafka", "kind": "Pod", "name": "broker-0"},
                "evidence_ref": {"collector_id": "ksre:collector/inspect-broker-health"},
                "observed_at": "2026-11-29T22:25:00Z",
                "max_age_seconds": 600,
                "decommissioned": True,
            },
        ]
        res = evaluate_action_preconditions(
            actions_doc=actions_doc,
            action_id="ksre:action/delete-broker-pvc",
            observed_facts=facts,
            now="2026-11-29T22:30:00Z",
            target=target_unbound,
        )
        assert res.status == "pending_gateway_verification"
        assert any("requires target with explicit non-empty kafka_cluster" in u for u in res.unverified_checks)
        assert "All partition replicas hosted on target broker have in-sync copies on remaining healthy brokers (URP == 0 and min_replication_factor >= 2)." not in res.verified_preconditions
        assert "Target broker has been decommissioned or replaced in Strimzi KafkaNodePool specification." not in res.verified_preconditions


    def test_order_independent_conflicting_peer_health_for_broker_restart(self):
        actions_doc = self.actions_doc
        """Two fresh observations disagreeing on cluster/peer health leave broker-restart peer health unverified in both orders."""
        target = ActionTarget(cluster="prod", namespace="kafka", kind="Pod", name="broker-0")
        base_facts = [
            {
                "id": "ksre:fact/pod",
                "target": {"cluster": "prod", "namespace": "kafka", "kind": "Pod", "name": "broker-0"},
                "evidence_ref": {"collector_id": "ksre:collector/inspect-broker-health"},
                "observed_at": "2026-11-29T22:25:00Z",
                "max_age_seconds": 600,
                "phase": "Running",
                "containers_ready": True,
            },
            {
                "id": "ksre:fact/isr",
                "target": {"cluster": "prod", "namespace": "kafka", "kind": "Kafka", "name": "kafka-cluster"},
                "evidence_ref": {"collector_id": "ksre:collector/inspect-isr-status"},
                "observed_at": "2026-11-29T22:25:00Z",
                "max_age_seconds": 600,
                "urp_count": 0,
            },
        ]
        obs_healthy = {
            "id": "ksre:fact/health-ok",
            "target": {"cluster": "prod", "namespace": "kafka", "kind": "Pod", "name": "broker-1"},
            "evidence_ref": {"collector_id": "ksre:collector/inspect-broker-health"},
            "observed_at": "2026-11-29T22:26:00Z",
            "max_age_seconds": 600,
            "cluster_brokers_healthy": True,
            "other_brokers_restarting": False,
        }
        obs_unhealthy = {
            "id": "ksre:fact/health-bad",
            "target": {"cluster": "prod", "namespace": "kafka", "kind": "Pod", "name": "broker-2"},
            "evidence_ref": {"collector_id": "ksre:collector/inspect-broker-health"},
            "observed_at": "2026-11-29T22:27:00Z",
            "max_age_seconds": 600,
            "cluster_brokers_healthy": False,
        }

        # Order 1: [obs_healthy, obs_unhealthy]
        res1 = evaluate_action_preconditions(
            actions_doc=actions_doc,
            action_id="ksre:action/restart-broker",
            observed_facts=base_facts + [obs_healthy, obs_unhealthy],
            now="2026-11-29T22:30:00Z",
            target=target,
        )
        # Order 2: [obs_unhealthy, obs_healthy]
        res2 = evaluate_action_preconditions(
            actions_doc=actions_doc,
            action_id="ksre:action/restart-broker",
            observed_facts=base_facts + [obs_unhealthy, obs_healthy],
            now="2026-11-29T22:30:00Z",
            target=target,
        )

        assert res1.status == "pending_gateway_verification"
        assert res2.status == "pending_gateway_verification"
        assert res1.verified_preconditions == res2.verified_preconditions
        assert res1.unverified_checks == res2.unverified_checks
        assert any("Contradictory observations for cluster broker health" in u for u in res1.unverified_checks)
        assert "No other broker in the cluster is restarting or in a degraded state." not in res1.verified_preconditions
        assert "No other broker in the cluster is restarting or in a degraded state." not in res2.verified_preconditions


    def test_pvc_survival_inventory_count_mismatch_unverified(self):
        actions_doc = self.actions_doc
        """hosted_partition_count == 2 with only 1 partition listed leaves survivor check unverified."""
        target = ActionTarget(
            cluster="prod",
            namespace="kafka",
            kind="PersistentVolumeClaim",
            name="data-broker-0",
            broker_id=0,
            kafka_cluster="kafka-cluster",
        )
        facts = [
            {
                "id": "ksre:fact/storage",
                "target": {"cluster": "prod", "namespace": "kafka", "kind": "PersistentVolumeClaim", "name": "data-broker-0"},
                "evidence_ref": {"collector_id": "ksre:collector/inspect-storage-status"},
                "observed_at": "2026-11-29T22:25:00Z",
                "max_age_seconds": 600,
                "broker_id": 0,
                "kafka_cluster": "kafka-cluster",
            },
            {
                "id": "ksre:fact/isr",
                "target": {"cluster": "prod", "namespace": "kafka", "kind": "Kafka", "name": "kafka-cluster"},
                "evidence_ref": {"collector_id": "ksre:collector/inspect-isr-status"},
                "observed_at": "2026-11-29T22:25:00Z",
                "max_age_seconds": 600,
                "kafka_cluster": "kafka-cluster",
                "urp_count": 0,
                "complete_partition_inventory": True,
                "target_broker_id": 0,
                "hosted_partition_count": 2,  # Declared 2, but only 1 listed!
                "healthy_surviving_brokers": [1, 2],
                "partitions": [
                    {"topic": "topic-a", "partition": 0, "replicas": [0, 1], "isr": [0, 1], "offline": False},
                ],
            },
            {
                "id": "ksre:fact/broker",
                "target": {"cluster": "prod", "namespace": "kafka", "kind": "Pod", "name": "broker-0"},
                "evidence_ref": {"collector_id": "ksre:collector/inspect-broker-health"},
                "observed_at": "2026-11-29T22:25:00Z",
                "max_age_seconds": 600,
                "broker_id": 0,
                "kafka_cluster": "kafka-cluster",
                "decommissioned": True,
            },
        ]
        result = evaluate_action_preconditions(
            actions_doc=actions_doc,
            action_id="ksre:action/delete-broker-pvc",
            observed_facts=facts,
            now="2026-11-29T22:30:00Z",
            target=target,
        )
        assert result.status == "pending_gateway_verification"
        assert any("count mismatch: declared hosted_partition_count is 2, but found 1" in u for u in result.unverified_checks)


    def test_pvc_survival_duplicate_partition_entries_unverified(self):
        actions_doc = self.actions_doc
        """hosted_partition_count == 2 with duplicate (topic, partition) entries leaves survivor check unverified."""
        target = ActionTarget(
            cluster="prod",
            namespace="kafka",
            kind="PersistentVolumeClaim",
            name="data-broker-0",
            broker_id=0,
            kafka_cluster="kafka-cluster",
        )
        facts = [
            {
                "id": "ksre:fact/storage",
                "target": {"cluster": "prod", "namespace": "kafka", "kind": "PersistentVolumeClaim", "name": "data-broker-0"},
                "evidence_ref": {"collector_id": "ksre:collector/inspect-storage-status"},
                "observed_at": "2026-11-29T22:25:00Z",
                "max_age_seconds": 600,
                "broker_id": 0,
                "kafka_cluster": "kafka-cluster",
            },
            {
                "id": "ksre:fact/isr",
                "target": {"cluster": "prod", "namespace": "kafka", "kind": "Kafka", "name": "kafka-cluster"},
                "evidence_ref": {"collector_id": "ksre:collector/inspect-isr-status"},
                "observed_at": "2026-11-29T22:25:00Z",
                "max_age_seconds": 600,
                "kafka_cluster": "kafka-cluster",
                "urp_count": 0,
                "complete_partition_inventory": True,
                "target_broker_id": 0,
                "hosted_partition_count": 2,
                "healthy_surviving_brokers": [1, 2],
                "partitions": [
                    {"topic": "topic-dup", "partition": 0, "replicas": [0, 1], "isr": [0, 1], "offline": False},
                    {"topic": "topic-dup", "partition": 0, "replicas": [0, 1], "isr": [0, 1], "offline": False},  # duplicate!
                ],
            },
            {
                "id": "ksre:fact/broker",
                "target": {"cluster": "prod", "namespace": "kafka", "kind": "Pod", "name": "broker-0"},
                "evidence_ref": {"collector_id": "ksre:collector/inspect-broker-health"},
                "observed_at": "2026-11-29T22:25:00Z",
                "max_age_seconds": 600,
                "broker_id": 0,
                "kafka_cluster": "kafka-cluster",
                "decommissioned": True,
            },
        ]
        result = evaluate_action_preconditions(
            actions_doc=actions_doc,
            action_id="ksre:action/delete-broker-pvc",
            observed_facts=facts,
            now="2026-11-29T22:30:00Z",
            target=target,
        )
        assert result.status == "pending_gateway_verification"
        assert any("Duplicate partition entry ('topic-dup', 0)" in u for u in result.unverified_checks)


    def test_pvc_survival_isr_absent_from_replicas_unverified(self):
        actions_doc = self.actions_doc
        """Proposed surviving ISR member absent from replicas assignment leaves survivor check unverified."""
        target = ActionTarget(
            cluster="prod",
            namespace="kafka",
            kind="PersistentVolumeClaim",
            name="data-broker-0",
            broker_id=0,
            kafka_cluster="kafka-cluster",
        )
        facts = [
            {
                "id": "ksre:fact/storage",
                "target": {"cluster": "prod", "namespace": "kafka", "kind": "PersistentVolumeClaim", "name": "data-broker-0"},
                "evidence_ref": {"collector_id": "ksre:collector/inspect-storage-status"},
                "observed_at": "2026-11-29T22:25:00Z",
                "max_age_seconds": 600,
                "broker_id": 0,
                "kafka_cluster": "kafka-cluster",
            },
            {
                "id": "ksre:fact/isr",
                "target": {"cluster": "prod", "namespace": "kafka", "kind": "Kafka", "name": "kafka-cluster"},
                "evidence_ref": {"collector_id": "ksre:collector/inspect-isr-status"},
                "observed_at": "2026-11-29T22:25:00Z",
                "max_age_seconds": 600,
                "kafka_cluster": "kafka-cluster",
                "urp_count": 0,
                "complete_partition_inventory": True,
                "target_broker_id": 0,
                "hosted_partition_count": 1,
                "healthy_surviving_brokers": [1, 2],
                "partitions": [
                    {"topic": "topic-inconsistent", "partition": 0, "replicas": [0], "isr": [0, 1], "offline": False},  # broker 1 in isr but not in replicas!
                ],
            },
            {
                "id": "ksre:fact/broker",
                "target": {"cluster": "prod", "namespace": "kafka", "kind": "Pod", "name": "broker-0"},
                "evidence_ref": {"collector_id": "ksre:collector/inspect-broker-health"},
                "observed_at": "2026-11-29T22:25:00Z",
                "max_age_seconds": 600,
                "broker_id": 0,
                "kafka_cluster": "kafka-cluster",
                "decommissioned": True,
            },
        ]
        result = evaluate_action_preconditions(
            actions_doc=actions_doc,
            action_id="ksre:action/delete-broker-pvc",
            observed_facts=facts,
            now="2026-11-29T22:30:00Z",
            target=target,
        )
        assert result.status == "pending_gateway_verification"
        assert any("ISR member(s) ['1'] not in replicas" in u for u in result.unverified_checks)


    def test_pvc_survival_omitted_target_broker_id_unverified(self):
        actions_doc = self.actions_doc
        """Partition inventory omitting target_broker_id leaves survivor check unverified."""
        target = ActionTarget(
            cluster="prod",
            namespace="kafka",
            kind="PersistentVolumeClaim",
            name="data-broker-0",
            broker_id=0,
            kafka_cluster="kafka-cluster",
        )
        facts = [
            {
                "id": "ksre:fact/storage",
                "target": {"cluster": "prod", "namespace": "kafka", "kind": "PersistentVolumeClaim", "name": "data-broker-0"},
                "evidence_ref": {"collector_id": "ksre:collector/inspect-storage-status"},
                "observed_at": "2026-11-29T22:25:00Z",
                "max_age_seconds": 600,
                "broker_id": 0,
                "kafka_cluster": "kafka-cluster",
            },
            {
                "id": "ksre:fact/isr",
                "target": {"cluster": "prod", "namespace": "kafka", "kind": "Kafka", "name": "kafka-cluster"},
                "evidence_ref": {"collector_id": "ksre:collector/inspect-isr-status"},
                "observed_at": "2026-11-29T22:25:00Z",
                "max_age_seconds": 600,
                "kafka_cluster": "kafka-cluster",
                "urp_count": 0,
                "complete_partition_inventory": True,
                # target_broker_id is OMITTED!
                "hosted_partition_count": 1,
                "healthy_surviving_brokers": [1, 2],
                "partitions": [
                    {"topic": "topic-a", "partition": 0, "replicas": [0, 1], "isr": [0, 1], "offline": False},
                ],
            },
            {
                "id": "ksre:fact/broker",
                "target": {"cluster": "prod", "namespace": "kafka", "kind": "Pod", "name": "broker-0"},
                "evidence_ref": {"collector_id": "ksre:collector/inspect-broker-health"},
                "observed_at": "2026-11-29T22:25:00Z",
                "max_age_seconds": 600,
                "broker_id": 0,
                "kafka_cluster": "kafka-cluster",
                "decommissioned": True,
            },
        ]
        result = evaluate_action_preconditions(
            actions_doc=actions_doc,
            action_id="ksre:action/delete-broker-pvc",
            observed_facts=facts,
            now="2026-11-29T22:30:00Z",
            target=target,
        )
        assert result.status == "pending_gateway_verification"
        assert any("Partition inventory for target broker 0 is missing" in u for u in result.unverified_checks)


    def test_approval_and_ownership_broker_identity_binding(self):
        actions_doc = self.actions_doc
        """Approval or ownership omitting/mismatching broker_id or kafka_cluster does NOT grant readiness."""
        target = ActionTarget(
            cluster="prod",
            namespace="kafka",
            kind="PersistentVolumeClaim",
            name="data-broker-0",
            broker_id=0,
            kafka_cluster="kafka-cluster",
        )
        facts = [
            {
                "id": "ksre:fact/storage",
                "target": {"cluster": "prod", "namespace": "kafka", "kind": "PersistentVolumeClaim", "name": "data-broker-0"},
                "evidence_ref": {"collector_id": "ksre:collector/inspect-storage-status"},
                "observed_at": "2026-11-29T22:25:00Z",
                "max_age_seconds": 600,
                "broker_id": 0,
                "kafka_cluster": "kafka-cluster",
            },
            {
                "id": "ksre:fact/isr",
                "target": {"cluster": "prod", "namespace": "kafka", "kind": "Kafka", "name": "kafka-cluster"},
                "evidence_ref": {"collector_id": "ksre:collector/inspect-isr-status"},
                "observed_at": "2026-11-29T22:25:00Z",
                "max_age_seconds": 600,
                "kafka_cluster": "kafka-cluster",
                "urp_count": 0,
                "complete_partition_inventory": True,
                "target_broker_id": 0,
                "hosted_partition_count": 1,
                "healthy_surviving_brokers": [1, 2],
                "partitions": [
                    {"topic": "topic-a", "partition": 0, "replicas": [0, 1], "isr": [0, 1], "offline": False},
                ],
            },
            {
                "id": "ksre:fact/broker",
                "target": {"cluster": "prod", "namespace": "kafka", "kind": "Pod", "name": "broker-0"},
                "evidence_ref": {"collector_id": "ksre:collector/inspect-broker-health"},
                "observed_at": "2026-11-29T22:25:00Z",
                "max_age_seconds": 600,
                "broker_id": 0,
                "kafka_cluster": "kafka-cluster",
                "decommissioned": True,
            },
        ]

        # 1. Ownership missing broker_id
        ownership_bad_bid = OwnershipClearance(
            action_id="ksre:action/delete-broker-pvc",
            target=ActionTarget(cluster="prod", namespace="kafka", kind="PersistentVolumeClaim", name="data-broker-0", kafka_cluster="kafka-cluster"),
            plan_revision="rev-1",
            verdict="cleared",
            verified_by_gateway=True,
        )
        res1 = evaluate_action_preconditions(
            actions_doc=actions_doc,
            action_id="ksre:action/delete-broker-pvc",
            observed_facts=facts,
            now="2026-11-29T22:30:00Z",
            target=target,
            ownership=ownership_bad_bid,
            plan_revision="rev-1",
        )
        assert res1.status == "pending_gateway_verification"
        assert any("Ownership clearance target mismatch on broker_id" in u for u in res1.unverified_checks)

        # 2. Ownership missing kafka_cluster
        ownership_bad_kc = OwnershipClearance(
            action_id="ksre:action/delete-broker-pvc",
            target=ActionTarget(cluster="prod", namespace="kafka", kind="PersistentVolumeClaim", name="data-broker-0", broker_id=0),
            plan_revision="rev-1",
            verdict="cleared",
            verified_by_gateway=True,
        )
        res2 = evaluate_action_preconditions(
            actions_doc=actions_doc,
            action_id="ksre:action/delete-broker-pvc",
            observed_facts=facts,
            now="2026-11-29T22:30:00Z",
            target=target,
            ownership=ownership_bad_kc,
            plan_revision="rev-1",
        )
        assert res2.status == "pending_gateway_verification"
        assert any("Ownership clearance target mismatch on kafka_cluster" in u for u in res2.unverified_checks)

        # 3. Approval mismatching broker_id
        valid_ownership = OwnershipClearance(
            action_id="ksre:action/delete-broker-pvc",
            target=target,
            plan_revision="rev-1",
            verdict="cleared",
            verified_by_gateway=True,
        )
        check_pre = evaluate_action_preconditions(
            actions_doc=actions_doc,
            action_id="ksre:action/delete-broker-pvc",
            observed_facts=facts,
            now="2026-11-29T22:30:00Z",
            target=target,
            ownership=valid_ownership,
            plan_revision="rev-1",
        )
        assert check_pre.status == "requires_approval"

        approval_bad_bid = BoundApproval(
            action_id="ksre:action/delete-broker-pvc",
            target=ActionTarget(cluster="prod", namespace="kafka", kind="PersistentVolumeClaim", name="data-broker-0", broker_id=9, kafka_cluster="kafka-cluster"),
            plan_revision="rev-1",
            preconditions=check_pre.verified_preconditions,
            expires_at="2026-11-29T23:00:00Z",
            approver="sre-commander",
            verified_by_gateway=True,
        )
        res3 = evaluate_action_preconditions(
            actions_doc=actions_doc,
            action_id="ksre:action/delete-broker-pvc",
            observed_facts=facts,
            now="2026-11-29T22:30:00Z",
            target=target,
            ownership=valid_ownership,
            plan_revision="rev-1",
            approval=approval_bad_bid,
        )
        assert res3.status == "approval_mismatch"


    def test_distinct_pod_without_kafka_cluster_leaves_decommissioning_unverified(self):
        actions_doc = self.actions_doc
        """Health observation for analytics-0 pod without kafka_cluster does not verify payments broker 0 decommissioning."""
        target = ActionTarget(
            cluster="prod",
            namespace="kafka",
            kind="PersistentVolumeClaim",
            name="data-broker-0",
            broker_id=0,
            kafka_cluster="payments",
        )
        facts = [
            {
                "id": "ksre:fact/storage",
                "target": {"cluster": "prod", "namespace": "kafka", "kind": "PersistentVolumeClaim", "name": "data-broker-0"},
                "evidence_ref": {"collector_id": "ksre:collector/inspect-storage-status"},
                "observed_at": "2026-11-29T22:25:00Z",
                "max_age_seconds": 600,
                "broker_id": 0,
                "kafka_cluster": "payments",
            },
            {
                "id": "ksre:fact/isr",
                "target": {"cluster": "prod", "namespace": "kafka", "kind": "Kafka", "name": "payments"},
                "evidence_ref": {"collector_id": "ksre:collector/inspect-isr-status"},
                "observed_at": "2026-11-29T22:25:00Z",
                "max_age_seconds": 600,
                "kafka_cluster": "payments",
                "urp_count": 0,
                "complete_partition_inventory": True,
                "target_broker_id": 0,
                "hosted_partition_count": 1,
                "healthy_surviving_brokers": [1, 2],
                "partitions": [
                    {"topic": "orders", "partition": 0, "replicas": [0, 1], "isr": [0, 1], "offline": False},
                ],
            },
            {
                # analytics-0 pod in same namespace with NO kafka_cluster
                "id": "ksre:fact/analytics-pod",
                "target": {"cluster": "prod", "namespace": "kafka", "kind": "Pod", "name": "analytics-0"},
                "evidence_ref": {"collector_id": "ksre:collector/inspect-broker-health"},
                "observed_at": "2026-11-29T22:25:00Z",
                "max_age_seconds": 600,
                "decommissioned": True,
            },
        ]
        res = evaluate_action_preconditions(
            actions_doc=actions_doc,
            action_id="ksre:action/delete-broker-pvc",
            observed_facts=facts,
            now="2026-11-29T22:30:00Z",
            target=target,
        )
        assert res.status == "pending_gateway_verification"
        assert "Target broker has been decommissioned or replaced in Strimzi KafkaNodePool specification." not in res.verified_preconditions
        assert any("Broker decommissioned or replaced check unverified for target broker 0" in u for u in res.unverified_checks)


    def test_conflicting_pvc_storage_bindings_unverified_in_both_orders(self):
        actions_doc = self.actions_doc
        """Two fresh storage observations assigning same PVC to brokers 0 and 9 leave both predicates unverified in both orders."""
        target = ActionTarget(
            cluster="prod",
            namespace="kafka",
            kind="PersistentVolumeClaim",
            name="data-broker-0",
            broker_id=0,
            kafka_cluster="payments",
        )
        storage_obs_0 = {
            "id": "ksre:fact/storage-0",
            "target": {"cluster": "prod", "namespace": "kafka", "kind": "PersistentVolumeClaim", "name": "data-broker-0"},
            "evidence_ref": {"collector_id": "ksre:collector/inspect-storage-status"},
            "observed_at": "2026-11-29T22:25:00Z",
            "max_age_seconds": 600,
            "broker_id": 0,
            "kafka_cluster": "payments",
        }
        storage_obs_9 = {
            "id": "ksre:fact/storage-9",
            "target": {"cluster": "prod", "namespace": "kafka", "kind": "PersistentVolumeClaim", "name": "data-broker-0"},
            "evidence_ref": {"collector_id": "ksre:collector/inspect-storage-status"},
            "observed_at": "2026-11-29T22:26:00Z",
            "max_age_seconds": 600,
            "broker_id": 9,
            "kafka_cluster": "payments",
        }
        isr_fact = {
            "id": "ksre:fact/isr",
            "target": {"cluster": "prod", "namespace": "kafka", "kind": "Kafka", "name": "payments"},
            "evidence_ref": {"collector_id": "ksre:collector/inspect-isr-status"},
            "observed_at": "2026-11-29T22:25:00Z",
            "max_age_seconds": 600,
            "kafka_cluster": "payments",
            "urp_count": 0,
            "complete_partition_inventory": True,
            "target_broker_id": 0,
            "hosted_partition_count": 1,
            "healthy_surviving_brokers": [1, 2],
            "partitions": [
                {"topic": "orders", "partition": 0, "replicas": [0, 1], "isr": [0, 1], "offline": False},
            ],
        }
        broker_fact = {
            "id": "ksre:fact/broker",
            "target": {"cluster": "prod", "namespace": "kafka", "kind": "Pod", "name": "broker-0"},
            "evidence_ref": {"collector_id": "ksre:collector/inspect-broker-health"},
            "observed_at": "2026-11-29T22:25:00Z",
            "max_age_seconds": 600,
            "broker_id": 0,
            "kafka_cluster": "payments",
            "decommissioned": True,
        }

        # Order 1: [storage_obs_0, storage_obs_9]
        res1 = evaluate_action_preconditions(
            actions_doc=actions_doc,
            action_id="ksre:action/delete-broker-pvc",
            observed_facts=[storage_obs_0, storage_obs_9, isr_fact, broker_fact],
            now="2026-11-29T22:30:00Z",
            target=target,
        )
        # Order 2: [storage_obs_9, storage_obs_0]
        res2 = evaluate_action_preconditions(
            actions_doc=actions_doc,
            action_id="ksre:action/delete-broker-pvc",
            observed_facts=[storage_obs_9, storage_obs_0, isr_fact, broker_fact],
            now="2026-11-29T22:30:00Z",
            target=target,
        )

        assert res1.status == res2.status == "pending_gateway_verification"
        assert res1.verified_preconditions == res2.verified_preconditions == []
        assert any("Conflicting PVC to broker bindings" in u for u in res1.unverified_checks)
        assert any("Conflicting PVC to broker bindings" in u for u in res2.unverified_checks)
        assert any("unresolved PVC-to-broker binding" in u for u in res1.unverified_checks)
        assert any("unresolved PVC-to-broker binding" in u for u in res2.unverified_checks)


    def test_inconsistent_kafka_cr_name_vs_label_rejected(self):
        actions_doc = self.actions_doc
        """Kafka CR observation where resource name (analytics) and kafka_cluster (payments) disagree is rejected."""
        target = ActionTarget(
            cluster="prod",
            namespace="kafka",
            kind="PersistentVolumeClaim",
            name="data-broker-0",
            broker_id=0,
            kafka_cluster="payments",
        )
        storage_fact = {
            "id": "ksre:fact/storage",
            "target": {"cluster": "prod", "namespace": "kafka", "kind": "PersistentVolumeClaim", "name": "data-broker-0"},
            "evidence_ref": {"collector_id": "ksre:collector/inspect-storage-status"},
            "observed_at": "2026-11-29T22:25:00Z",
            "max_age_seconds": 600,
            "broker_id": 0,
            "kafka_cluster": "payments",
        }
        inconsistent_isr = {
            "id": "ksre:fact/isr-inconsistent",
            # Resource name is analytics, but kafka_cluster field is payments!
            "target": {"cluster": "prod", "namespace": "kafka", "kind": "Kafka", "name": "analytics"},
            "evidence_ref": {"collector_id": "ksre:collector/inspect-isr-status"},
            "observed_at": "2026-11-29T22:25:00Z",
            "max_age_seconds": 600,
            "kafka_cluster": "payments",
            "urp_count": 0,
            "complete_partition_inventory": True,
            "target_broker_id": 0,
            "hosted_partition_count": 1,
            "healthy_surviving_brokers": [1, 2],
            "partitions": [
                {"topic": "orders", "partition": 0, "replicas": [0, 1], "isr": [0, 1], "offline": False},
            ],
        }
        broker_fact = {
            "id": "ksre:fact/broker",
            "target": {"cluster": "prod", "namespace": "kafka", "kind": "Pod", "name": "broker-0"},
            "evidence_ref": {"collector_id": "ksre:collector/inspect-broker-health"},
            "observed_at": "2026-11-29T22:25:00Z",
            "max_age_seconds": 600,
            "broker_id": 0,
            "kafka_cluster": "payments",
            "decommissioned": True,
        }

        res = evaluate_action_preconditions(
            actions_doc=actions_doc,
            action_id="ksre:action/delete-broker-pvc",
            observed_facts=[storage_fact, inconsistent_isr, broker_fact],
            now="2026-11-29T22:30:00Z",
            target=target,
        )
        # The inconsistent ISR telemetry is disqualified/filtered out, making inspect-isr-status missing
        assert res.status == "preconditions_unmet"
        assert "ksre:collector/inspect-isr-status" not in res.evidence_present
        assert any("inspect-isr-status" in m for m in res.missing_preconditions)


    def test_omitted_broker_id_on_action_target_leaves_unverified(self):
        actions_doc = self.actions_doc
        """Omitting broker_id from ActionTarget leaves both decommissioning and survivor predicates unverified."""
        # target names data-broker-0 (ends in -0) but broker_id is omitted (None)
        target = ActionTarget(
            cluster="prod",
            namespace="kafka",
            kind="PersistentVolumeClaim",
            name="data-broker-0",
            broker_id=None,
            kafka_cluster="payments",
        )
        facts = [
            {
                "id": "ksre:fact/storage",
                "target": {"cluster": "prod", "namespace": "kafka", "kind": "PersistentVolumeClaim", "name": "data-broker-0"},
                "evidence_ref": {"collector_id": "ksre:collector/inspect-storage-status"},
                "observed_at": "2026-11-29T22:25:00Z",
                "max_age_seconds": 600,
                "broker_id": 0,
                "kafka_cluster": "payments",
            },
            {
                "id": "ksre:fact/isr",
                "target": {"cluster": "prod", "namespace": "kafka", "kind": "Kafka", "name": "payments"},
                "evidence_ref": {"collector_id": "ksre:collector/inspect-isr-status"},
                "observed_at": "2026-11-29T22:25:00Z",
                "max_age_seconds": 600,
                "kafka_cluster": "payments",
                "urp_count": 0,
                "complete_partition_inventory": True,
                "target_broker_id": 0,
                "hosted_partition_count": 1,
                "healthy_surviving_brokers": [1, 2],
                "partitions": [
                    {"topic": "orders", "partition": 0, "replicas": [0, 1], "isr": [0, 1], "offline": False},
                ],
            },
            {
                "id": "ksre:fact/broker",
                "target": {"cluster": "prod", "namespace": "kafka", "kind": "Pod", "name": "broker-0"},
                "evidence_ref": {"collector_id": "ksre:collector/inspect-broker-health"},
                "observed_at": "2026-11-29T22:25:00Z",
                "max_age_seconds": 600,
                "broker_id": 0,
                "kafka_cluster": "payments",
                "decommissioned": True,
            },
        ]

        res = evaluate_action_preconditions(
            actions_doc=actions_doc,
            action_id="ksre:action/delete-broker-pvc",
            observed_facts=facts,
            now="2026-11-29T22:30:00Z",
            target=target,
        )
        assert res.status == "pending_gateway_verification"
        assert res.verified_preconditions == []
        assert any("Action delete-broker-pvc requires target with explicit non-null broker_id" in u for u in res.unverified_checks)


    def test_conflicting_kafka_deployments_on_same_pvc_both_orders(self):
        actions_doc = self.actions_doc
        """Two fresh storage records for exact same PVC and broker 0 naming payments vs analytics leave predicates unverified in both orders."""
        target = ActionTarget(
            cluster="prod",
            namespace="kafka",
            kind="PersistentVolumeClaim",
            name="data-broker-0",
            broker_id=0,
            kafka_cluster="payments",
        )
        storage_payments = {
            "id": "ksre:fact/storage-payments",
            "target": {"cluster": "prod", "namespace": "kafka", "kind": "PersistentVolumeClaim", "name": "data-broker-0"},
            "evidence_ref": {"collector_id": "ksre:collector/inspect-storage-status"},
            "observed_at": "2026-11-29T22:25:00Z",
            "max_age_seconds": 600,
            "broker_id": 0,
            "kafka_cluster": "payments",
        }
        storage_analytics = {
            "id": "ksre:fact/storage-analytics",
            "target": {"cluster": "prod", "namespace": "kafka", "kind": "PersistentVolumeClaim", "name": "data-broker-0"},
            "evidence_ref": {"collector_id": "ksre:collector/inspect-storage-status"},
            "observed_at": "2026-11-29T22:26:00Z",
            "max_age_seconds": 600,
            "broker_id": 0,
            "kafka_cluster": "analytics",
        }
        isr_fact = {
            "id": "ksre:fact/isr",
            "target": {"cluster": "prod", "namespace": "kafka", "kind": "Kafka", "name": "payments"},
            "evidence_ref": {"collector_id": "ksre:collector/inspect-isr-status"},
            "observed_at": "2026-11-29T22:25:00Z",
            "max_age_seconds": 600,
            "kafka_cluster": "payments",
            "urp_count": 0,
            "complete_partition_inventory": True,
            "target_broker_id": 0,
            "hosted_partition_count": 1,
            "healthy_surviving_brokers": [1, 2],
            "partitions": [
                {"topic": "orders", "partition": 0, "replicas": [0, 1], "isr": [0, 1], "offline": False},
            ],
        }
        broker_fact = {
            "id": "ksre:fact/broker",
            "target": {"cluster": "prod", "namespace": "kafka", "kind": "Pod", "name": "broker-0"},
            "evidence_ref": {"collector_id": "ksre:collector/inspect-broker-health"},
            "observed_at": "2026-11-29T22:25:00Z",
            "max_age_seconds": 600,
            "broker_id": 0,
            "kafka_cluster": "payments",
            "decommissioned": True,
        }

        # Order 1: [storage_payments, storage_analytics]
        res1 = evaluate_action_preconditions(
            actions_doc=actions_doc,
            action_id="ksre:action/delete-broker-pvc",
            observed_facts=[storage_payments, storage_analytics, isr_fact, broker_fact],
            now="2026-11-29T22:30:00Z",
            target=target,
        )
        # Order 2: [storage_analytics, storage_payments]
        res2 = evaluate_action_preconditions(
            actions_doc=actions_doc,
            action_id="ksre:action/delete-broker-pvc",
            observed_facts=[storage_analytics, storage_payments, isr_fact, broker_fact],
            now="2026-11-29T22:30:00Z",
            target=target,
        )

        assert res1.status == res2.status == "pending_gateway_verification"
        assert res1.verified_preconditions == res2.verified_preconditions == []
        assert any("Conflicting PVC to broker bindings" in u for u in res1.unverified_checks)
        assert any("Conflicting PVC to broker bindings" in u for u in res2.unverified_checks)
        assert any("unresolved PVC-to-broker binding" in u for u in res1.unverified_checks)
        assert any("unresolved PVC-to-broker binding" in u for u in res2.unverified_checks)


    def test_single_storage_record_with_internal_broker_id_conflict(self):
        actions_doc = self.actions_doc
        """Single storage record with internal broker_id conflict (top-level vs target) poisons binding."""
        target = ActionTarget(
            cluster="prod",
            namespace="kafka",
            kind="PersistentVolumeClaim",
            name="data-broker-0",
            broker_id=0,
            kafka_cluster="payments",
        )
        isr_fact = {
            "id": "ksre:fact/isr",
            "target": {"cluster": "prod", "namespace": "kafka", "kind": "Kafka", "name": "payments"},
            "evidence_ref": {"collector_id": "ksre:collector/inspect-isr-status"},
            "observed_at": "2026-11-29T22:25:00Z",
            "max_age_seconds": 600,
            "kafka_cluster": "payments",
            "urp_count": 0,
            "complete_partition_inventory": True,
            "target_broker_id": 0,
            "hosted_partition_count": 1,
            "healthy_surviving_brokers": [1, 2],
            "partitions": [
                {"topic": "orders", "partition": 0, "replicas": [0, 1], "isr": [0, 1], "offline": False},
            ],
        }
        broker_fact = {
            "id": "ksre:fact/broker",
            "target": {"cluster": "prod", "namespace": "kafka", "kind": "Pod", "name": "broker-0"},
            "evidence_ref": {"collector_id": "ksre:collector/inspect-broker-health"},
            "observed_at": "2026-11-29T22:25:00Z",
            "max_age_seconds": 600,
            "broker_id": 0,
            "kafka_cluster": "payments",
            "decommissioned": True,
        }

        # Case A: top-level broker_id=0 vs target.broker_id=9
        storage_conflict_a = {
            "id": "ksre:fact/storage-conflict-a",
            "target": {"cluster": "prod", "namespace": "kafka", "kind": "PersistentVolumeClaim", "name": "data-broker-0", "broker_id": 9},
            "evidence_ref": {"collector_id": "ksre:collector/inspect-storage-status"},
            "observed_at": "2026-11-29T22:25:00Z",
            "max_age_seconds": 600,
            "broker_id": 0,
            "kafka_cluster": "payments",
        }
        res_a = evaluate_action_preconditions(
            actions_doc=actions_doc,
            action_id="ksre:action/delete-broker-pvc",
            observed_facts=[storage_conflict_a, isr_fact, broker_fact],
            now="2026-11-29T22:30:00Z",
            target=target,
        )
        assert res_a.status == "pending_gateway_verification"
        assert res_a.verified_preconditions == []
        assert any("Internal broker_id contradiction" in u for u in res_a.unverified_checks)
        assert any("unresolved PVC-to-broker binding" in u for u in res_a.unverified_checks)

        # Case B: top-level broker_id=9 vs target.broker_id=0
        storage_conflict_b = {
            "id": "ksre:fact/storage-conflict-b",
            "target": {"cluster": "prod", "namespace": "kafka", "kind": "PersistentVolumeClaim", "name": "data-broker-0", "broker_id": 0},
            "evidence_ref": {"collector_id": "ksre:collector/inspect-storage-status"},
            "observed_at": "2026-11-29T22:25:00Z",
            "max_age_seconds": 600,
            "broker_id": 9,
            "kafka_cluster": "payments",
        }
        res_b = evaluate_action_preconditions(
            actions_doc=actions_doc,
            action_id="ksre:action/delete-broker-pvc",
            observed_facts=[storage_conflict_b, isr_fact, broker_fact],
            now="2026-11-29T22:30:00Z",
            target=target,
        )
        assert res_b.status == "pending_gateway_verification"
        assert res_b.verified_preconditions == []
        assert any("Internal broker_id contradiction" in u for u in res_b.unverified_checks)
        assert any("unresolved PVC-to-broker binding" in u for u in res_b.unverified_checks)

        # Case C: conflicting kafka_cluster at top-level vs target
        storage_conflict_kc = {
            "id": "ksre:fact/storage-conflict-kc",
            "target": {"cluster": "prod", "namespace": "kafka", "kind": "PersistentVolumeClaim", "name": "data-broker-0", "kafka_cluster": "analytics"},
            "evidence_ref": {"collector_id": "ksre:collector/inspect-storage-status"},
            "observed_at": "2026-11-29T22:25:00Z",
            "max_age_seconds": 600,
            "broker_id": 0,
            "kafka_cluster": "payments",
        }
        res_kc = evaluate_action_preconditions(
            actions_doc=actions_doc,
            action_id="ksre:action/delete-broker-pvc",
            observed_facts=[storage_conflict_kc, isr_fact, broker_fact],
            now="2026-11-29T22:30:00Z",
            target=target,
        )
        assert res_kc.status == "pending_gateway_verification"
        assert res_kc.verified_preconditions == []
        assert any("Internal kafka_cluster contradiction" in u for u in res_kc.unverified_checks)
        assert any("unresolved PVC-to-broker binding" in u for u in res_kc.unverified_checks)


    def test_unrelated_pvc_storage_record_does_not_break_positive_case(self):
        actions_doc = self.actions_doc
        """Adding a fresh storage record for a different PVC in the same namespace leaves the positive case passing."""
        target = ActionTarget(
            cluster="prod",
            namespace="kafka",
            kind="PersistentVolumeClaim",
            name="data-broker-0",
            broker_id=0,
            kafka_cluster="payments",
        )
        # Valid storage record for target PVC
        target_pvc_storage = {
            "id": "ksre:fact/storage-target",
            "target": {"cluster": "prod", "namespace": "kafka", "kind": "PersistentVolumeClaim", "name": "data-broker-0"},
            "evidence_ref": {"collector_id": "ksre:collector/inspect-storage-status"},
            "observed_at": "2026-11-29T22:25:00Z",
            "max_age_seconds": 600,
            "broker_id": 0,
            "kafka_cluster": "payments",
        }
        # Unrelated storage record for a different PVC in same namespace
        unrelated_pvc_storage = {
            "id": "ksre:fact/storage-unrelated",
            "target": {"cluster": "prod", "namespace": "kafka", "kind": "PersistentVolumeClaim", "name": "data-analytics-0"},
            "evidence_ref": {"collector_id": "ksre:collector/inspect-storage-status"},
            "observed_at": "2026-11-29T22:25:00Z",
            "max_age_seconds": 600,
            "broker_id": 0,
            "kafka_cluster": "analytics",
        }
        isr_fact = {
            "id": "ksre:fact/isr",
            "target": {"cluster": "prod", "namespace": "kafka", "kind": "Kafka", "name": "payments"},
            "evidence_ref": {"collector_id": "ksre:collector/inspect-isr-status"},
            "observed_at": "2026-11-29T22:25:00Z",
            "max_age_seconds": 600,
            "kafka_cluster": "payments",
            "urp_count": 0,
            "complete_partition_inventory": True,
            "target_broker_id": 0,
            "hosted_partition_count": 2,
            "healthy_surviving_brokers": [1, 2],
            "partitions": [
                {"topic": "orders", "partition": 0, "replicas": [0, 1, 2], "isr": [0, 1, 2], "offline": False},
                {"topic": "users", "partition": 0, "replicas": [0, 1], "isr": [0, 1], "offline": False},
            ],
        }
        broker_fact = {
            "id": "ksre:fact/broker",
            "target": {"cluster": "prod", "namespace": "kafka", "kind": "Pod", "name": "broker-0"},
            "evidence_ref": {"collector_id": "ksre:collector/inspect-broker-health"},
            "observed_at": "2026-11-29T22:25:00Z",
            "max_age_seconds": 600,
            "broker_id": 0,
            "kafka_cluster": "payments",
            "decommissioned": True,
        }
        ownership_cleared = OwnershipClearance(
            action_id="ksre:action/delete-broker-pvc",
            target=target,
            plan_revision="rev-1",
            verdict="cleared",
            verified_by_gateway=True,
        )

        all_facts = [target_pvc_storage, unrelated_pvc_storage, isr_fact, broker_fact]

        # Pre-check without approval
        res_pre = evaluate_action_preconditions(
            actions_doc=actions_doc,
            action_id="ksre:action/delete-broker-pvc",
            observed_facts=all_facts,
            now="2026-11-29T22:30:00Z",
            target=target,
            ownership=ownership_cleared,
            plan_revision="rev-1",
        )
        assert res_pre.status == "requires_approval"
        assert len(res_pre.verified_preconditions) >= 2
        assert "All partition replicas hosted on target broker have in-sync copies on remaining healthy brokers (URP == 0 and min_replication_factor >= 2)." in res_pre.verified_preconditions
        assert "Zero partitions on the target broker are without a surviving in-sync replica elsewhere (zero single-replica or offline partitions)." in res_pre.verified_preconditions
        assert "Target broker has been decommissioned or replaced in Strimzi KafkaNodePool specification." in res_pre.verified_preconditions

        # Positive check with valid BoundApproval
        approval = BoundApproval(
            action_id="ksre:action/delete-broker-pvc",
            target=target,
            plan_revision="rev-1",
            preconditions=res_pre.verified_preconditions,
            expires_at="2026-11-29T23:00:00Z",
            approver="sre-commander",
            verified_by_gateway=True,
        )
        res = evaluate_action_preconditions(
            actions_doc=actions_doc,
            action_id="ksre:action/delete-broker-pvc",
            observed_facts=all_facts,
            now="2026-11-29T22:30:00Z",
            target=target,
            ownership=ownership_cleared,
            approval=approval,
            plan_revision="rev-1",
        )
        assert res.status == "ready_for_execution"
        assert res.grants_write_authority is False


class PinnedLoaders(unittest.TestCase):
    """Design section 7, 'Loader and pins'."""

    def test_load_actions_doc_returns_the_eight_actions(self):
        doc = ontology.load_actions_doc()
        ids = [a["id"] for a in doc["actions"]]
        self.assertEqual(len(ids), 8)
        self.assertEqual(len(set(ids)), 8)
        self.assertIn("ksre:action/delete-broker-pvc", ids)
        self.assertEqual(doc, load_actions_doc())  # the evaluator's loader is the pinned one

    def test_changed_byte_is_a_pin_error(self):
        with tempfile.TemporaryDirectory() as d:
            p = Path(d) / "actions.yaml"
            data = bytearray(ACTIONS.read_bytes())
            i = data.index(b"Delete Broker")
            data[i] = ord("d")
            p.write_bytes(bytes(data))
            with self.assertRaises(ontology.OntologyPinError):
                ontology.load_actions_doc(p)
            with self.assertRaises(ontology.OntologyPinError):
                action_rules.load_actions_doc(p)

    def provenance(self, d, **pins):
        """A copy of PROVENANCE.json in d with some pins replaced (None: removed); ontology._HERE is patched to d."""
        prov = json.loads((VENDOR / "PROVENANCE.json").read_text(encoding="utf-8"))
        for rel, digest in pins.items():
            rel = "operational/" + rel.replace("_", ".")
            if digest is None:
                prov["files"].pop(rel)
            else:
                prov["files"][rel] = digest
        (Path(d) / "PROVENANCE.json").write_text(json.dumps(prov), encoding="utf-8")
        return mock.patch.object(ontology, "_HERE", Path(d))

    def test_missing_pin_and_missing_file_are_pin_errors(self):
        with tempfile.TemporaryDirectory() as d:
            with self.provenance(d, actions_yaml=None), self.assertRaises(ontology.OntologyPinError):
                ontology.load_actions_doc(ACTIONS)
            with self.provenance(d, causal_yaml=None), self.assertRaises(ontology.OntologyPinError):
                ontology.load_causal_doc(CAUSAL)
            with self.assertRaises(ontology.OntologyPinError):
                ontology.load_actions_doc(Path(d) / "absent.yaml")

    def test_duplicate_id_is_a_value_error(self):
        doc = yaml.safe_load(ACTIONS.read_text(encoding="utf-8"))
        doc["actions"].append(dict(doc["actions"][0]))
        with tempfile.TemporaryDirectory() as d:
            p = Path(d) / "actions.yaml"
            p.write_text(yaml.safe_dump(doc), encoding="utf-8")
            import hashlib
            with self.provenance(d, actions_yaml=hashlib.sha256(p.read_bytes()).hexdigest()):
                with self.assertRaisesRegex(ValueError, "Duplicate action id"):
                    ontology.load_actions_doc(p)

    def test_load_causal_doc_and_its_duplicate_node_rule(self):
        doc = ontology.load_causal_doc()
        self.assertTrue(doc["edges"])
        dup = yaml.safe_load(CAUSAL.read_text(encoding="utf-8"))
        dup["root_causes"].append(dict(dup["symptoms"][0]))
        with tempfile.TemporaryDirectory() as d:
            p = Path(d) / "causal.yaml"
            p.write_text(yaml.safe_dump(dup), encoding="utf-8")
            with self.assertRaises(ontology.OntologyPinError):
                ontology.load_causal_doc(p)
            import hashlib
            with self.provenance(d, causal_yaml=hashlib.sha256(p.read_bytes()).hexdigest()):
                with self.assertRaisesRegex(ValueError, "Duplicate causal node id"):
                    ontology.load_causal_doc(p)

    def test_ksre_ontology_path_does_not_change_what_is_loaded(self):
        want = ontology.load_actions_doc()
        with tempfile.TemporaryDirectory() as d:
            shutil.copytree(VENDOR / "operational", Path(d) / "operational")
            other = Path(d) / "operational" / "actions.yaml"
            other.write_text(other.read_text(encoding="utf-8").replace("Delete Broker", "Remove Broker"),
                             encoding="utf-8")
            with mock.patch.dict(os.environ, {"KSRE_ONTOLOGY_PATH": d}):
                self.assertEqual(ontology.get_ontology_dir(), Path(d).resolve())  # Slice 1's order is kept
                self.assertEqual(ontology.load_actions_doc(), want)
                self.assertEqual(load_actions_doc(), want)
                self.assertEqual(ontology.load_causal_doc(), yaml.safe_load(CAUSAL.read_text(encoding="utf-8")))


class DirectValidators(unittest.TestCase):
    """validate_bound_approval() and validate_ownership() as pure functions (design 2.2)."""

    T = ActionTarget(cluster="prod", namespace="kafka", kind="PersistentVolumeClaim", name="data-broker-0", broker_id=0,
                     kafka_cluster="kafka-cluster")
    NOW = action_rules._parse_time("2026-11-29T22:30:00Z")
    PRE = ["p1", "p2"]

    def approval(self, **kw):
        base = dict(action_id="ksre:action/delete-broker-pvc", target=self.T, plan_revision="rev-1", preconditions=self.PRE,
                    expires_at="2026-11-29T23:00:00Z", approver="sre-commander", verified_by_gateway=True)
        base.update(kw)
        return BoundApproval(**base)

    def check(self, approval, rev="rev-1"):
        return action_rules.validate_bound_approval(approval, "ksre:action/delete-broker-pvc", self.T, rev, self.PRE,
                                                    self.NOW)

    def test_valid_record_is_accepted(self):
        self.assertEqual(self.check(self.approval()), (True, "", ""))
        self.assertEqual(self.check(self.approval(preconditions=list(reversed(self.PRE))))[0], True)

    def test_each_invalid_record_is_rejected_with_its_status(self):
        cases = [
            (True, "requires_approval"), (None, "requires_approval"), ("yes", "requires_approval"),
            (self.approval(action_id="ksre:action/delete-topic"), "approval_mismatch"),
            (self.approval(target={"cluster": "prod", "namespace": "kafka", "kind": "PersistentVolumeClaim",
                                   "name": "data-broker-99"}), "approval_mismatch"),
            (self.approval(target=ActionTarget(cluster="prod", namespace="kafka", kind="PersistentVolumeClaim",
                                               name="data-broker-0", broker_id=9, kafka_cluster="kafka-cluster")),
             "approval_mismatch"),
            (self.approval(plan_revision="rev-2"), "approval_mismatch"),
            (self.approval(approver=" "), "approval_mismatch"),
            (self.approval(preconditions=["p1"]), "approval_mismatch"),
            (self.approval(expires_at="2026-11-29T22:00:00Z"), "approval_expired"),
            (self.approval(expires_at="not a time"), "approval_mismatch"),
            (self.approval(verified_by_gateway=False), "pending_gateway_verification"),
        ]
        for rec, status in cases:
            ok, why, got = self.check(rec)
            self.assertFalse(ok, rec)
            self.assertEqual(got, status, (rec, why))
        ok, why, got = self.check(self.approval(), rev=None)
        self.assertEqual((ok, got), (False, "approval_mismatch"))

    def test_ownership_validation(self):
        aid = "ksre:action/delete-broker-pvc"
        cleared = OwnershipClearance(action_id=aid, target=self.T, plan_revision="rev-1", verdict="cleared",
                                     verified_by_gateway=True)
        self.assertEqual(action_rules.validate_ownership(cleared, aid, self.T, "rev-1"), ("cleared", ""))
        self.assertEqual(action_rules.validate_ownership(None, aid, self.T, "rev-1")[0], "pending")
        self.assertEqual(action_rules.validate_ownership(True, aid, self.T, "rev-1")[0], "pending")
        self.assertEqual(action_rules.validate_ownership({"blocked": True}, aid, self.T, "rev-1")[0], "blocked")
        r3 = ResolutionResult(status="resolved", invariants_violated=["ksre:ownership-invariant/R3"])
        self.assertEqual(action_rules.validate_ownership(r3, aid, self.T, "rev-1")[0], "blocked")
        unattested = OwnershipClearance(action_id=aid, target=self.T, plan_revision="rev-1", verdict="cleared")
        self.assertIn("not attested", action_rules.validate_ownership(unattested, aid, self.T, "rev-1")[1])
        self.assertEqual(action_rules.validate_ownership(cleared, aid, self.T, "rev-9")[0], "pending")
        self.assertEqual(action_rules.validate_ownership(cleared, aid, None, "rev-1")[0], "pending")

    def test_evaluate_action_is_the_design_signature(self):
        doc = ontology.load_actions_doc()
        a = action_rules.evaluate_action(doc, "ksre:action/restart-broker", [], "2026-11-29T22:30:00Z")
        b = evaluate_action_preconditions(doc, "ksre:action/restart-broker", [], "2026-11-29T22:30:00Z")
        self.assertEqual(a, b)
        self.assertIs(action_rules.ActionEvaluation, action_rules.ActionEvaluationResult)
        self.assertIs(a.grants_write_authority, False)


if __name__ == "__main__":
    unittest.main()
