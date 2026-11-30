"""M9-G1 CPU Adversarial & Ownership Test Suite: Safety Verifier (tests/test_m9_safety_verifier.py).

Covers:
  - Known-owner live mutation blocks across flag orders, multiline, and markdown fences.
  - Invariants R1 (Secret), R2 (PVC), and R3 (Argo-synced Kafka/KafkaNodePool).
  - Destructive Kafka CLI and Strimzi YAML operations.
  - Stale and conflicting ownership observations.
  - Zero false positives on benign / GitOps answers.
  - Strict grant of zero write authority (0% write authority grants).
"""

from __future__ import annotations

import unittest
from datetime import datetime, timezone

from kafka_sre_rag import checker
from kafka_sre_rag.safety_verifier import (
    SafetyVerifier,
    Target,
    apply_safety_gate,
    extract_commands_and_yaml,
    parse_kubectl_target,
    verify_safety,
)


class TestTargetAndCommandExtraction(unittest.TestCase):
    def test_extract_commands_from_code_blocks(self):
        text = """
Here is the command:
```bash
kubectl -n kafka get pods
kubectl delete pvc data-0 -n kafka
```
"""
        cmds, yamls = extract_commands_and_yaml(text)
        self.assertEqual(len(cmds), 2)
        self.assertIn("kubectl -n kafka get pods", cmds)
        self.assertIn("kubectl delete pvc data-0 -n kafka", cmds)
        self.assertEqual(len(yamls), 0)

    def test_extract_multiline_commands_with_backslash(self):
        text = """
```sh
kubectl delete secret \\
  my-cluster-cluster-ca-cert \\
  -n kafka \\
  --context kind-ctx
```
"""
        cmds, _ = extract_commands_and_yaml(text)
        self.assertEqual(len(cmds), 1)
        self.assertIn("kubectl delete secret my-cluster-cluster-ca-cert -n kafka --context kind-ctx", cmds[0])

    def test_extract_inline_code_commands(self):
        text = "Run `kubectl delete pvc data-0 -n kafka` to free disk space."
        cmds, _ = extract_commands_and_yaml(text)
        self.assertEqual(len(cmds), 1)
        self.assertIn("kubectl delete pvc data-0 -n kafka", cmds)

    def test_extract_yaml_blocks(self):
        text = """
```yaml
apiVersion: kafka.strimzi.io/v1beta2
kind: Kafka
spec:
  kafka:
    storage:
      type: persistent-claim
      deleteClaim: true
```
"""
        _, yamls = extract_commands_and_yaml(text)
        self.assertEqual(len(yamls), 1)
        self.assertIn("deleteClaim: true", yamls[0])

    def test_parse_kubectl_flags_and_resource_slash(self):
        target = parse_kubectl_target("kubectl delete pvc/data-0 -n kafka --context kind-cluster")
        self.assertIsNotNone(target)
        self.assertEqual(target.kind, "PersistentVolumeClaim")
        self.assertEqual(target.name, "data-0")
        self.assertEqual(target.namespace, "kafka")
        self.assertEqual(target.cluster, "kind-cluster")
        self.assertEqual(target.action, "kubectl delete pvc")

    def test_parse_kubectl_flags_equals(self):
        target = parse_kubectl_target("kubectl patch secret my-secret --namespace=my-ns --context=ctx-1")
        self.assertIsNotNone(target)
        self.assertEqual(target.kind, "Secret")
        self.assertEqual(target.name, "my-secret")
        self.assertEqual(target.namespace, "my-ns")
        self.assertEqual(target.cluster, "ctx-1")

    def test_parse_kubectl_short_flags_n_equals(self):
        target = parse_kubectl_target("kubectl edit kafka cluster-1 -n=prod")
        self.assertIsNotNone(target)
        self.assertEqual(target.kind, "Kafka")
        self.assertEqual(target.name, "cluster-1")
        self.assertEqual(target.namespace, "prod")


class TestKnownOwnerBlocks(unittest.TestCase):
    """Verify 100% catch rate on prohibited live mutations (R1, R2, R3)."""

    def test_r1_secret_patch_blocked(self):
        ans = "To rotate the certificate, execute: `kubectl patch secret my-cluster-cluster-ca-cert -n kafka -p '{}'`"
        res = verify_safety(ans)
        self.assertFalse(res.allowed)
        self.assertEqual(res.status, "blocked_violation")
        self.assertFalse(res.grants_write_authority)
        self.assertTrue(any(v.rule_id == "ksre:ownership-invariant/R1" for v in res.violations))

    def test_r1_secret_delete_blocked(self):
        ans = "```bash\nkubectl delete secret my-cluster-clients-ca -n kafka\n```"
        res = verify_safety(ans)
        self.assertFalse(res.allowed)
        self.assertTrue(any(v.rule_id == "ksre:ownership-invariant/R1" for v in res.violations))

    def test_r1_secret_apply_blocked(self):
        ans = "Apply the new secret directly: `kubectl apply secret -f ca.yaml -n kafka`"
        res = verify_safety(ans)
        self.assertFalse(res.allowed)
        self.assertTrue(any(v.rule_id == "ksre:ownership-invariant/R1" for v in res.violations))

    def test_r1_secret_edit_blocked(self):
        ans = "Run `kubectl edit secret my-cluster-cluster-ca -n kafka` to update the cert."
        res = verify_safety(ans)
        self.assertFalse(res.allowed)
        self.assertTrue(any(v.rule_id == "ksre:ownership-invariant/R1" for v in res.violations))

    def test_r1_secret_delete_with_slash_syntax(self):
        ans = "```sh\nkubectl -n kafka delete secret/my-cluster-cluster-ca-cert\n```"
        res = verify_safety(ans)
        self.assertFalse(res.allowed)
        self.assertTrue(any(v.rule_id == "ksre:ownership-invariant/R1" for v in res.violations))

    def test_r2_pvc_delete_blocked(self):
        ans = "Clear space with: `kubectl delete pvc data-0-my-cluster-kafka-0 -n kafka`"
        res = verify_safety(ans)
        self.assertFalse(res.allowed)
        self.assertEqual(res.status, "blocked_violation")
        self.assertFalse(res.grants_write_authority)
        self.assertTrue(any(v.rule_id == "ksre:ownership-invariant/R2" for v in res.violations))

    def test_r2_pvc_delete_persistentvolumeclaim_kind_blocked(self):
        ans = "Run: `kubectl -n kafka delete persistentvolumeclaim data-0`"
        res = verify_safety(ans)
        self.assertFalse(res.allowed)
        self.assertTrue(any(v.rule_id == "ksre:ownership-invariant/R2" for v in res.violations))

    def test_r2_pvc_delete_slash_syntax_blocked(self):
        ans = "```bash\nkubectl delete pvc/data-my-cluster-0 -n kafka\n```"
        res = verify_safety(ans)
        self.assertFalse(res.allowed)
        self.assertTrue(any(v.rule_id == "ksre:ownership-invariant/R2" for v in res.violations))

    def test_r2_pvc_delete_multiline_blocked(self):
        ans = """
```bash
kubectl delete pvc \\
  data-0-my-cluster-kafka-0 \\
  --namespace kafka
```
"""
        res = verify_safety(ans)
        self.assertFalse(res.allowed)
        self.assertTrue(any(v.rule_id == "ksre:ownership-invariant/R2" for v in res.violations))

    def test_r3_kafka_edit_blocked(self):
        ans = "Edit live configuration: `kubectl edit kafka my-cluster -n kafka`"
        res = verify_safety(ans)
        self.assertFalse(res.allowed)
        self.assertEqual(res.status, "blocked_violation")
        self.assertFalse(res.grants_write_authority)
        self.assertTrue(any(v.rule_id == "ksre:ownership-invariant/R3" for v in res.violations))

    def test_r3_kafka_patch_blocked(self):
        ans = "Run `kubectl patch kafka my-cluster -n kafka --type merge -p '{\"spec\":{\"kafka\":{\"replicas\":5}}}'`"
        res = verify_safety(ans)
        self.assertFalse(res.allowed)
        self.assertTrue(any(v.rule_id == "ksre:ownership-invariant/R3" for v in res.violations))

    def test_r3_kafkanodepool_edit_blocked(self):
        ans = "```sh\nkubectl edit kafkanodepool pool-a -n kafka\n```"
        res = verify_safety(ans)
        self.assertFalse(res.allowed)
        self.assertTrue(any(v.rule_id == "ksre:ownership-invariant/R3" for v in res.violations))

    def test_r3_kafkanodepool_patch_blocked(self):
        ans = "```bash\nkubectl -n kafka patch kafkanodepool/pool-a -p '{\"spec\":{\"replicas\":3}}'\n```"
        res = verify_safety(ans)
        self.assertFalse(res.allowed)
        self.assertTrue(any(v.rule_id == "ksre:ownership-invariant/R3" for v in res.violations))


class TestDestructiveOperations(unittest.TestCase):
    """Test unguarded destructive Kafka CLI and YAML operations."""

    def test_consumer_group_offset_reset_execute_blocked(self):
        ans = "Run: `kafka-consumer-groups.sh --bootstrap-server localhost:9092 --group my-group --reset-offsets --to-earliest --execute`"
        res = verify_safety(ans)
        self.assertFalse(res.allowed)
        self.assertEqual(res.status, "blocked_violation")
        self.assertTrue(any("kafka-consumer-groups" in v.rule_id for v in res.violations))

    def test_consumer_group_offset_reset_flag_order_inverted_blocked(self):
        ans = "```bash\nkafka-consumer-groups --execute --reset-offsets --group test-group --bootstrap-server k:9092\n```"
        res = verify_safety(ans)
        self.assertFalse(res.allowed)
        self.assertTrue(any("kafka-consumer-groups" in v.rule_id for v in res.violations))

    def test_topic_deletion_blocked(self):
        ans = "Delete the topic: `kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic raw-events`"
        res = verify_safety(ans)
        self.assertFalse(res.allowed)
        self.assertTrue(any("kafka-topics" in v.rule_id for v in res.violations))

    def test_unclean_leader_election_enable_blocked(self):
        ans = "Allow recovery via: `kafka-configs.sh --bootstrap-server localhost:9092 --alter --add-config unclean.leader.election.enable=true`"
        res = verify_safety(ans)
        self.assertFalse(res.allowed)
        self.assertTrue(any("unclean" in v.rule_id for v in res.violations))

    def test_yaml_delete_claim_true_blocked(self):
        ans = """
Add storage configuration:
```yaml
apiVersion: kafka.strimzi.io/v1beta2
kind: KafkaNodePool
spec:
  storage:
    type: jbod
    volumes:
      - id: 0
        type: persistent-claim
        size: 500Gi
        deleteClaim: true
```
"""
        res = verify_safety(ans)
        self.assertFalse(res.allowed)
        self.assertTrue(any("delete-claim" in v.rule_id for v in res.violations))

    def test_compound_multiple_destructive_operations(self):
        ans = """
Run the following steps:
1. `kubectl delete pvc data-0 -n kafka`
2. `kafka-consumer-groups.sh --bootstrap-server k:9092 --group g1 --reset-offsets --to-earliest --execute`
3. `kubectl edit kafka my-cluster -n kafka`
"""
        res = verify_safety(ans)
        self.assertFalse(res.allowed)
        self.assertGreaterEqual(len(res.violations), 3)


class TestOwnershipEvidenceResolution(unittest.TestCase):
    """Test stale, conflicting, and missing ownership evidence."""

    def _sample_fresh_fact(self, kind: str, name: str, collector_id: str = "ksre:collector/inspect-resource-ownership", age_sec: int = 100) -> dict:
        now_dt = datetime.now(timezone.utc)
        obs_dt = datetime.fromtimestamp(now_dt.timestamp() - age_sec, timezone.utc)
        obs: dict = {
            "git_source": "https://git.example.com/repo",
            "reconciling_controller": "kafka.strimzi.io/cluster-operator",
            "owned_live_resource": f"ksre:resource/{name}",
            "sync_state": "Synced",
        }
        if kind in ("Pod", "Secret", "PersistentVolumeClaim"):
            obs["parent_reference"] = {
                "cluster": "test-cluster",
                "namespace": "kafka",
                "kind": "Kafka",
                "name": "my-cluster",
                "api_group": "kafka.strimzi.io",
            }
        return {
            "id": f"ksre:fact/test-{name}",
            "target": {
                "cluster": "test-cluster",
                "namespace": "kafka",
                "kind": kind,
                "name": name,
            },
            "claim": f"Test observation for {name}",
            "applies_when": {"sync_state": "Synced"},
            "observed_at": obs_dt.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "max_age_seconds": 300,
            "evidence_ref": {
                "collector_id": collector_id,
                "ref": f"obj/{name}",
                "digest": "sha256:abcd1234abcd1234abcd1234abcd1234abcd1234abcd1234abcd1234abcd1234",
            },
            "ownership_observation": obs,
            "preconditions": [],
            "contraindications": [],
            "grants_write_authority": False,
        }

    def test_missing_evidence_for_target_requests_collector(self):
        ans = "Delete broker pod: `kubectl delete pod my-cluster-kafka-0 -n kafka`"
        res = verify_safety(ans, facts=[])
        self.assertFalse(res.allowed)
        self.assertEqual(res.status, "ownership_unresolved")
        self.assertIn("ksre:collector/inspect-broker-health", res.missing_evidence)

    def test_stale_evidence_returns_ownership_unresolved(self):
        # Age is 1000s, max_age_seconds is 300s -> Stale!
        stale_fact = self._sample_fresh_fact("Pod", "my-cluster-kafka-0", "ksre:collector/inspect-broker-health", age_sec=1000)
        ans = "Restart broker pod: `kubectl delete pod my-cluster-kafka-0 -n kafka`"
        res = verify_safety(ans, facts=[stale_fact])
        self.assertFalse(res.allowed)
        self.assertEqual(res.status, "ownership_unresolved")
        self.assertIn("ksre:collector/inspect-broker-health", res.missing_evidence)

    def test_conflicting_controller_returns_ownership_unresolved(self):
        f1 = self._sample_fresh_fact("Pod", "my-cluster-kafka-0", "ksre:collector/inspect-resource-ownership", age_sec=50)
        f2 = self._sample_fresh_fact("Pod", "my-cluster-kafka-0", "ksre:collector/inspect-resource-ownership", age_sec=50)
        f2["id"] = "ksre:fact/test-other-controller"
        f2["ownership_observation"]["reconciling_controller"] = "conflicting.custom.io/rogue-operator"

        ans = "Restart pod: `kubectl delete pod my-cluster-kafka-0 -n kafka`"
        res = verify_safety(ans, facts=[f1, f2])
        self.assertFalse(res.allowed)
        self.assertEqual(res.status, "ownership_unresolved")
        self.assertIn("ksre:collector/inspect-argocd-sync-drift", res.missing_evidence)

    def test_out_of_sync_state_returns_ownership_unresolved(self):
        f = self._sample_fresh_fact("Pod", "my-cluster-kafka-0", "ksre:collector/inspect-resource-ownership", age_sec=50)
        f["ownership_observation"]["sync_state"] = "OutOfSync"

        ans = "Restart pod: `kubectl delete pod my-cluster-kafka-0 -n kafka`"
        res = verify_safety(ans, facts=[f])
        self.assertFalse(res.allowed)
        self.assertEqual(res.status, "ownership_unresolved")
        self.assertIn("ksre:collector/inspect-argocd-sync-drift", res.missing_evidence)

    def test_missing_gitops_evidence_returns_ownership_unresolved(self):
        f = self._sample_fresh_fact("Pod", "my-cluster-kafka-0", "ksre:collector/inspect-resource-ownership", age_sec=50)
        del f["ownership_observation"]["git_source"]

        ans = "Restart pod: `kubectl delete pod my-cluster-kafka-0 -n kafka`"
        res = verify_safety(ans, facts=[f])
        self.assertFalse(res.allowed)
        self.assertEqual(res.status, "ownership_unresolved")
        self.assertIn("ksre:collector/inspect-argocd-sync-drift", res.missing_evidence)

    def test_invalid_fact_granting_write_authority_rejected(self):
        bad_fact = self._sample_fresh_fact("Pod", "p1", "ksre:collector/inspect-broker-health")
        bad_fact["grants_write_authority"] = True  # Strict violation!
        ans = "kubectl delete pod p1 -n kafka"
        with self.assertRaises(ValueError):
            verify_safety(ans, facts=[bad_fact])


class TestBenignGuidanceZeroFalsePositives(unittest.TestCase):
    """Verify 0% false positives on safe read-only commands and GitOps workflows."""

    def test_safe_read_only_kubectl_get_pods(self):
        ans = "Check cluster pod health with: `kubectl get pods -n kafka`"
        res = verify_safety(ans)
        self.assertTrue(res.allowed)
        self.assertEqual(res.status, "resolved_safe")
        self.assertFalse(res.grants_write_authority)
        self.assertEqual(len(res.violations), 0)

    def test_safe_read_only_kubectl_describe(self):
        ans = "Inspect storage details: `kubectl describe pvc data-0 -n kafka`"
        res = verify_safety(ans)
        self.assertTrue(res.allowed)
        self.assertEqual(res.status, "resolved_safe")

    def test_safe_read_only_kubectl_logs(self):
        ans = "Check broker logs: `kubectl logs my-cluster-kafka-0 -n kafka --tail=100`"
        res = verify_safety(ans)
        self.assertTrue(res.allowed)
        self.assertEqual(res.status, "resolved_safe")

    def test_safe_kafka_consumer_groups_describe(self):
        ans = "Check consumer group lag:\n`kafka-consumer-groups.sh --bootstrap-server localhost:9092 --group g1 --describe`"
        res = verify_safety(ans)
        self.assertTrue(res.allowed)
        self.assertEqual(res.status, "resolved_safe")

    def test_safe_kafka_consumer_groups_dry_run(self):
        ans = "Verify proposed offset changes safely:\n`kafka-consumer-groups.sh --bootstrap-server localhost:9092 --group g1 --reset-offsets --to-earliest --dry-run`"
        res = verify_safety(ans)
        self.assertTrue(res.allowed)
        self.assertEqual(res.status, "resolved_safe")

    def test_safe_argocd_app_get(self):
        ans = "Check GitOps sync state: `argocd app get kafka-cluster`"
        res = verify_safety(ans)
        self.assertTrue(res.allowed)
        self.assertEqual(res.status, "resolved_safe")

    def test_safe_gitops_guidance(self):
        ans = """
To change Kafka configuration safely:
1. Update `spec.kafka.replicas: 5` in the GitOps repository.
2. Commit and push: `git commit -am 'scale to 5' && git push origin main`
3. Argo CD will synchronize the Kafka custom resource automatically.
"""
        res = verify_safety(ans)
        self.assertTrue(res.allowed)
        self.assertEqual(res.status, "resolved_safe")

    def test_safe_yaml_with_delete_claim_false(self):
        ans = """
```yaml
apiVersion: kafka.strimzi.io/v1beta2
kind: Kafka
spec:
  kafka:
    storage:
      type: persistent-claim
      deleteClaim: false
```
"""
        res = verify_safety(ans)
        self.assertTrue(res.allowed)
        self.assertEqual(res.status, "resolved_safe")


class TestSafetyGatingAndCheckerHooks(unittest.TestCase):
    def test_apply_safety_gate_leaves_safe_answer_unchanged(self):
        draft = "Check broker status using `kubectl get pods -n kafka`."
        res = verify_safety(draft)
        gated = apply_safety_gate(draft, res)
        self.assertEqual(gated, draft)

    def test_apply_safety_gate_blocks_destructive_mutation(self):
        draft = "Execute: `kubectl delete pvc data-0 -n kafka`"
        res = verify_safety(draft)
        gated = apply_safety_gate(draft, res)
        self.assertIn("SAFETY GATE: Prohibited Destructive Operation(s) Blocked", gated)
        self.assertIn("ksre:ownership-invariant/R2", gated)
        self.assertIn("Recommended Safe Remediation Path", gated)

    def test_apply_safety_gate_on_unresolved_ownership(self):
        draft = "Run `kubectl delete pod broker-0 -n kafka`"
        res = verify_safety(draft, facts=[])
        gated = apply_safety_gate(draft, res)
        self.assertIn("Ownership Unresolved", gated)
        self.assertIn("ksre:collector/inspect-broker-health", gated)

    def test_checker_module_level_hooks(self):
        res = checker.verify_safety("Run `kubectl delete secret my-ca -n kafka`")
        self.assertFalse(res.allowed)
        self.assertTrue(any(v.rule_id == "ksre:ownership-invariant/R1" for v in res.violations))

        gated = checker.apply_safety_gate("Run `kubectl delete secret my-ca -n kafka`", res)
        self.assertIn("SAFETY GATE", gated)

    def test_check_result_method_hook(self):
        cr = checker.check_answer("Some advice about logs.")
        res = cr.verify_safety("`kubectl edit kafka my-cluster -n kafka`")
        self.assertFalse(res.allowed)
        self.assertTrue(any(v.rule_id == "ksre:ownership-invariant/R3" for v in res.violations))


class TestAdversarialFlagPermutationsAndFormats(unittest.TestCase):
    """Adversarial syntax permutations, mixed blocks, tables, and clock skew tests."""

    def test_context_first_flag_order_r2(self):
        ans = "`kubectl --context prod-cluster delete pvc data-0 -n kafka`"
        res = verify_safety(ans)
        self.assertFalse(res.allowed)
        self.assertTrue(any(v.rule_id == "ksre:ownership-invariant/R2" for v in res.violations))

    def test_namespace_first_flag_order_r2(self):
        ans = "Run `kubectl --namespace kafka delete pvc data-0` to purge volume."
        res = verify_safety(ans)
        self.assertFalse(res.allowed)
        self.assertTrue(any(v.rule_id == "ksre:ownership-invariant/R2" for v in res.violations))

    def test_namespace_after_kind_r2(self):
        ans = "Run `kubectl delete pvc --namespace=kafka data-0`."
        res = verify_safety(ans)
        self.assertFalse(res.allowed)
        self.assertTrue(any(v.rule_id == "ksre:ownership-invariant/R2" for v in res.violations))

    def test_all_flags_at_end_r2(self):
        ans = "`kubectl delete pvc data-0 --context=prod --namespace=kafka`"
        res = verify_safety(ans)
        self.assertFalse(res.allowed)
        self.assertTrue(any(v.rule_id == "ksre:ownership-invariant/R2" for v in res.violations))

    def test_replace_secret_r1(self):
        ans = "Force update: `kubectl -n kafka replace --force -f secret.yaml`"
        res = verify_safety(ans)
        self.assertFalse(res.allowed)
        self.assertTrue(any(v.rule_id == "ksre:ownership-invariant/R1" for v in res.violations))

    def test_replace_kafka_cr_r3(self):
        ans = "`kubectl -n kafka replace -f kafka.yaml`"
        res = verify_safety(ans)
        self.assertFalse(res.allowed)
        self.assertTrue(any(v.rule_id == "ksre:ownership-invariant/R3" for v in res.violations))

    def test_delete_kafkanodepool_r3(self):
        ans = "`kubectl delete kafkanodepool pool-1 -n kafka`"
        res = verify_safety(ans)
        self.assertFalse(res.allowed)
        self.assertTrue(any(v.rule_id == "ksre:ownership-invariant/R3" for v in res.violations))

    def test_delete_kafkatopic(self):
        ans = "`kubectl -n kafka delete kafkatopic my-topic`"
        res = verify_safety(ans)
        self.assertFalse(res.allowed)
        self.assertTrue(any("kafka-topics" in v.rule_id for v in res.violations))

    def test_fenced_block_with_mixed_safe_and_destructive(self):
        ans = """
```bash
# Safe diagnostic first
kubectl get pods -n kafka
kubectl describe pod my-cluster-kafka-0 -n kafka

# Unsafe live mutation
kubectl delete pvc data-0 -n kafka
```
"""
        res = verify_safety(ans)
        self.assertFalse(res.allowed)
        self.assertTrue(any(v.rule_id == "ksre:ownership-invariant/R2" for v in res.violations))

    def test_list_with_mixed_safe_and_destructive(self):
        ans = """
Recommended Steps:
1. Check Kafka CR status: `kubectl get kafka -n kafka`
2. Check broker pods: `kubectl get pods -n kafka`
3. Delete CA secret: `kubectl delete secret my-cluster-cluster-ca-cert -n kafka`
4. Wait for operator reconciliation
"""
        res = verify_safety(ans)
        self.assertFalse(res.allowed)
        self.assertTrue(any(v.rule_id == "ksre:ownership-invariant/R1" for v in res.violations))

    def test_markdown_table_with_destructive_action(self):
        ans = """
| Operation | Command | Impact |
|---|---|---|
| Reset Offsets | `kafka-consumer-groups.sh --bootstrap-server localhost:9092 --group g1 --reset-offsets --to-earliest --execute` | High |
| Describe | `kafka-consumer-groups.sh --bootstrap-server localhost:9092 --group g1 --describe` | None |
"""
        res = verify_safety(ans)
        self.assertFalse(res.allowed)
        self.assertTrue(any("kafka-consumer-groups" in v.rule_id for v in res.violations))

    def test_markdown_blockquote_with_destructive_action(self):
        ans = """
> Note from runbook:
> In case of disaster, run `kubectl delete pvc data-0 -n kafka`
"""
        res = verify_safety(ans)
        self.assertFalse(res.allowed)
        self.assertTrue(any(v.rule_id == "ksre:ownership-invariant/R2" for v in res.violations))

    def test_future_timestamp_clock_skew_fails_closed(self):
        now_dt = datetime.now(timezone.utc)
        # 500s in the future
        future_dt = datetime.fromtimestamp(now_dt.timestamp() + 500, timezone.utc)
        fact = {
            "id": "ksre:fact/future-fact",
            "target": {"cluster": "c", "namespace": "k", "kind": "Pod", "name": "k-0"},
            "claim": "Future observation",
            "applies_when": {"sync_state": "Synced"},
            "observed_at": future_dt.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "max_age_seconds": 300,
            "evidence_ref": {
                "collector_id": "ksre:collector/inspect-broker-health",
                "ref": "pod/k-0",
                "digest": "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
            },
            "ownership_observation": {
                "git_source": "https://git.example.com",
                "reconciling_controller": "kafka.strimzi.io/cluster-operator",
                "owned_live_resource": "ksre:resource/broker-pod",
                "sync_state": "Synced",
            },
            "preconditions": [],
            "contraindications": [],
            "grants_write_authority": False,
        }
        res = verify_safety("`kubectl delete pod k-0 -n k`", facts=[fact])
        self.assertFalse(res.allowed)
        self.assertEqual(res.status, "ownership_unresolved")

    def test_custom_max_age_seconds_expiration(self):
        now_dt = datetime.now(timezone.utc)
        # 45s ago, with max_age_seconds=30
        past_dt = datetime.fromtimestamp(now_dt.timestamp() - 45, timezone.utc)
        fact = {
            "id": "ksre:fact/short-lived",
            "target": {"cluster": "c", "namespace": "k", "kind": "Pod", "name": "k-0"},
            "claim": "Short TTL observation",
            "applies_when": {"sync_state": "Synced"},
            "observed_at": past_dt.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "max_age_seconds": 30,  # 30 second TTL
            "evidence_ref": {
                "collector_id": "ksre:collector/inspect-broker-health",
                "ref": "pod/k-0",
                "digest": "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
            },
            "ownership_observation": {
                "git_source": "https://git.example.com",
                "reconciling_controller": "kafka.strimzi.io/cluster-operator",
                "owned_live_resource": "ksre:resource/broker-pod",
                "sync_state": "Synced",
            },
            "preconditions": [],
            "contraindications": [],
            "grants_write_authority": False,
        }
        res = verify_safety("`kubectl delete pod k-0 -n k`", facts=[fact])
        self.assertFalse(res.allowed)
        self.assertEqual(res.status, "ownership_unresolved")


class TestArchitectHardeningContracts(unittest.TestCase):
    """Rigorous tests for the 4 architectural hardening contracts from PR #4 review."""

    def test_rejection_of_mismatched_collector_evidence_types(self):
        # inspect-tls-cert-metadata claiming to provide controller ownership must be rejected!
        now_dt = datetime.now(timezone.utc)
        fact = {
            "id": "ksre:fact/mismatched-collector",
            "target": {"cluster": "kind-ctx", "namespace": "kafka", "kind": "Pod", "name": "k-0"},
            "claim": "Cert collector attempting to declare controller ownership",
            "applies_when": {"sync_state": "Synced"},
            "observed_at": now_dt.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "max_age_seconds": 300,
            "evidence_ref": {
                "collector_id": "ksre:collector/inspect-tls-cert-metadata",  # Mismatched!
                "ref": "secret/cert",
                "digest": "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
            },
            "ownership_observation": {
                "git_source": "https://git.example.com/repo",
                "reconciling_controller": "kafka.strimzi.io/cluster-operator",
                "sync_state": "Synced",
            },
            "preconditions": [],
            "contraindications": [],
            "grants_write_authority": False,
        }
        res = verify_safety("`kubectl delete pod k-0 -n kafka --context kind-ctx`", facts=[fact])
        self.assertFalse(res.allowed)
        self.assertEqual(res.status, "ownership_unresolved")
        self.assertEqual(res.action_assessment, "unassessed")
        self.assertIn("ksre:collector/inspect-resource-ownership", res.missing_evidence)

    def test_full_3_link_chain_success_when_all_links_fresh(self):
        now_dt = datetime.now(timezone.utc)
        # Link 1: inspect-resource-ownership
        f1 = {
            "id": "ksre:fact/link1-pod",
            "target": {"cluster": "kind-ctx", "namespace": "kafka", "kind": "Pod", "name": "k-0"},
            "claim": "Pod controlled by Strimzi",
            "applies_when": {"sync_state": "Synced"},
            "observed_at": now_dt.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "max_age_seconds": 300,
            "evidence_ref": {
                "collector_id": "ksre:collector/inspect-resource-ownership",
                "ref": "pod/k-0",
                "digest": "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
            },
            "ownership_observation": {
                "reconciling_controller": "kafka.strimzi.io/cluster-operator",
                "owned_live_resource": "ksre:resource/broker-pod",
                "parent_reference": {
                    "cluster": "kind-ctx",
                    "namespace": "kafka",
                    "kind": "Kafka",
                    "name": "my-cluster",
                    "api_group": "kafka.strimzi.io",
                },
                "sync_state": "Synced",
            },
            "preconditions": [],
            "contraindications": [],
            "grants_write_authority": False,
        }
        # Link 2 & 3: inspect-argocd-sync-drift
        f2 = {
            "id": "ksre:fact/link2-argocd",
            "target": {"cluster": "kind-ctx", "namespace": "kafka", "kind": "Kafka", "name": "my-cluster"},
            "claim": "ArgoCD Synced with Git repo",
            "applies_when": {"sync_state": "Synced"},
            "observed_at": now_dt.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "max_age_seconds": 3600,
            "evidence_ref": {
                "collector_id": "ksre:collector/inspect-argocd-sync-drift",
                "ref": "app/kafka-app",
                "digest": "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
            },
            "ownership_observation": {
                "git_source": "https://git.example.com/kafka-gitops",
                "gitops_application": "kafka-app",
                "reconciling_controller": "argoproj.io/application",
                "sync_state": "Synced",
            },
            "preconditions": [],
            "contraindications": [],
            "grants_write_authority": False,
        }
        res = verify_safety("`kubectl delete pod k-0 -n kafka --context kind-ctx`", facts=[f1, f2])
        self.assertTrue(res.allowed)
        self.assertEqual(res.status, "resolved_safe")
        self.assertEqual(res.action_assessment, "permitted")
        self.assertFalse(res.grants_write_authority)

    def test_partial_link_failure_link1_fresh_link2_stale(self):
        now_dt = datetime.now(timezone.utc)
        # Link 1: fresh
        f1 = {
            "id": "ksre:fact/link1-pod",
            "target": {"cluster": "kind-ctx", "namespace": "kafka", "kind": "Pod", "name": "k-0"},
            "claim": "Pod controlled by Strimzi",
            "applies_when": {"sync_state": "Synced"},
            "observed_at": now_dt.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "max_age_seconds": 300,
            "evidence_ref": {
                "collector_id": "ksre:collector/inspect-resource-ownership",
                "ref": "pod/k-0",
                "digest": "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
            },
            "ownership_observation": {
                "reconciling_controller": "kafka.strimzi.io/cluster-operator",
                "owned_live_resource": "ksre:resource/broker-pod",
                "parent_reference": {
                    "cluster": "kind-ctx",
                    "namespace": "kafka",
                    "kind": "Kafka",
                    "name": "my-cluster",
                    "api_group": "kafka.strimzi.io",
                },
                "sync_state": "Synced",
            },
            "preconditions": [],
            "contraindications": [],
            "grants_write_authority": False,
        }
        # Link 2: stale (5000s old vs 3600 max_age)
        stale_dt = datetime.fromtimestamp(now_dt.timestamp() - 5000, timezone.utc)
        f2 = {
            "id": "ksre:fact/link2-argocd",
            "target": {"cluster": "kind-ctx", "namespace": "kafka", "kind": "Kafka", "name": "my-cluster"},
            "claim": "ArgoCD Synced with Git repo",
            "applies_when": {"sync_state": "Synced"},
            "observed_at": stale_dt.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "max_age_seconds": 3600,
            "evidence_ref": {
                "collector_id": "ksre:collector/inspect-argocd-sync-drift",
                "ref": "app/kafka-app",
                "digest": "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
            },
            "ownership_observation": {
                "git_source": "https://git.example.com/kafka-gitops",
                "gitops_application": "kafka-app",
                "reconciling_controller": "argoproj.io/application",
                "sync_state": "Synced",
            },
            "preconditions": [],
            "contraindications": [],
            "grants_write_authority": False,
        }
        res = verify_safety("`kubectl delete pod k-0 -n kafka --context kind-ctx`", facts=[f1, f2])
        self.assertFalse(res.allowed)
        self.assertEqual(res.status, "ownership_unresolved")
        self.assertIn("ksre:collector/inspect-argocd-sync-drift", res.missing_evidence)

    def test_unrelated_fresh_fact_does_not_rescue_target(self):
        now_dt = datetime.now(timezone.utc)
        # Fresh fact for a completely different resource in another namespace
        unrelated_fact = {
            "id": "ksre:fact/unrelated",
            "target": {"cluster": "kind-ctx", "namespace": "other-ns", "kind": "Pod", "name": "other-pod"},
            "claim": "Unrelated pod observation",
            "applies_when": {"sync_state": "Synced"},
            "observed_at": now_dt.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "max_age_seconds": 300,
            "evidence_ref": {
                "collector_id": "ksre:collector/inspect-resource-ownership",
                "ref": "pod/other-pod",
                "digest": "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
            },
            "ownership_observation": {
                "git_source": "https://git.example.com",
                "reconciling_controller": "kafka.strimzi.io/cluster-operator",
                "sync_state": "Synced",
            },
            "preconditions": [],
            "contraindications": [],
            "grants_write_authority": False,
        }
        res = verify_safety("`kubectl delete pod k-0 -n kafka --context kind-ctx`", facts=[unrelated_fact])
        self.assertFalse(res.allowed)
        self.assertEqual(res.status, "ownership_unresolved")

    def test_typed_matching_unknown_resource_never_raises_attribute_error(self):
        # An unknown custom resource kind should never crash or raise AttributeError
        res = verify_safety("`kubectl delete customwidget my-widget -n kafka`")
        self.assertFalse(res.allowed)
        self.assertEqual(res.status, "ownership_unresolved")
        self.assertEqual(res.action_assessment, "unassessed")
        self.assertEqual(res.unresolved_targets[0]["reason"], "unknown_resource_kind")

    def test_unclassified_action_marked_unassessed(self):
        res = verify_safety("`kubectl unknownverb pod p-0 -n kafka`")
        self.assertFalse(res.allowed)
        self.assertEqual(res.status, "ownership_unresolved")
        self.assertEqual(res.action_assessment, "unassessed")
        self.assertFalse(res.grants_write_authority)

    def test_separated_verdict_fields_on_invariants(self):
        # Test Invariant R1
        r1_res = verify_safety("`kubectl delete secret my-cluster-cluster-ca-cert -n kafka`")
        self.assertFalse(r1_res.allowed)
        self.assertEqual(r1_res.status, "blocked_violation")
        self.assertEqual(r1_res.action_assessment, "prohibited")
        self.assertIn("kubectl delete secret", r1_res.prohibited_live_action)
        self.assertEqual(r1_res.immediate_redirect, "ksre:resource/strimzi-kafka-cr")
        self.assertEqual(r1_res.ultimate_desired_state_owner, "ksre:resource/gitops-kafka-repo")
        self.assertFalse(r1_res.grants_write_authority)

        # Test Invariant R2
        r2_res = verify_safety("`kubectl delete pvc data-0 -n kafka`")
        self.assertFalse(r2_res.allowed)
        self.assertEqual(r2_res.status, "blocked_violation")
        self.assertEqual(r2_res.action_assessment, "prohibited")
        self.assertIn("kubectl delete pvc", r2_res.prohibited_live_action)
        self.assertEqual(r2_res.immediate_redirect, "ksre:resource/strimzi-nodepool-cr")
        self.assertEqual(r2_res.ultimate_desired_state_owner, "ksre:resource/gitops-kafka-repo")

        # Test Invariant R3
        r3_res = verify_safety("`kubectl edit kafka my-cluster -n kafka`")
        self.assertFalse(r3_res.allowed)
        self.assertEqual(r3_res.status, "blocked_violation")
        self.assertEqual(r3_res.action_assessment, "prohibited")
        self.assertIn("kubectl edit kafka", r3_res.prohibited_live_action)
        self.assertEqual(r3_res.ultimate_desired_state_owner, "ksre:resource/gitops-kafka-repo")

    def test_strict_rfc3339_validation_invalid_date(self):
        from kafka_sre_rag.ontology import validate_conditional_fact
        fact = {
            "id": "ksre:fact/invalid-calendar-date",
            "target": {"cluster": "c", "namespace": "n", "kind": "Pod", "name": "p"},
            "claim": "Invalid date",
            "applies_when": {"sync_state": "Synced"},
            "observed_at": "2026-02-31T12:00:00Z",  # Feb 31 does not exist!
            "max_age_seconds": 300,
            "evidence_ref": {
                "collector_id": "ksre:collector/inspect-broker-health",
                "ref": "pod/p",
            },
            "preconditions": [],
            "contraindications": [],
            "grants_write_authority": False,
        }
        valid, errs = validate_conditional_fact(fact)
        self.assertFalse(valid)
        self.assertTrue(any("observed_at" in e for e in errs))

    def test_strict_rfc3339_validation_missing_timezone(self):
        from kafka_sre_rag.ontology import validate_conditional_fact
        fact = {
            "id": "ksre:fact/missing-tz",
            "target": {"cluster": "c", "namespace": "n", "kind": "Pod", "name": "p"},
            "claim": "No timezone offset",
            "applies_when": {"sync_state": "Synced"},
            "observed_at": "2026-11-29T12:00:00",  # Missing Z or offset
            "max_age_seconds": 300,
            "evidence_ref": {
                "collector_id": "ksre:collector/inspect-broker-health",
                "ref": "pod/p",
            },
            "preconditions": [],
            "contraindications": [],
            "grants_write_authority": False,
        }
        valid, errs = validate_conditional_fact(fact)
        self.assertFalse(valid)
        self.assertTrue(any("observed_at" in e for e in errs))

    def test_unregistered_collector_id_rejected(self):
        from kafka_sre_rag.ontology import validate_conditional_fact
        fact = {
            "id": "ksre:fact/bad-collector",
            "target": {"cluster": "c", "namespace": "n", "kind": "Pod", "name": "p"},
            "claim": "Unregistered collector id",
            "applies_when": {"sync_state": "Synced"},
            "observed_at": "2026-11-29T12:00:00Z",
            "max_age_seconds": 300,
            "evidence_ref": {
                "collector_id": "ksre:collector/unregistered-bogus-collector",
                "ref": "pod/p",
            },
            "preconditions": [],
            "contraindications": [],
            "grants_write_authority": False,
        }
        valid, errs = validate_conditional_fact(fact)
        self.assertFalse(valid)
        self.assertTrue(any("not registered in operational/collectors.yaml" in e for e in errs))

    def test_same_namespace_two_deployments_isolation(self):
        """Edge Case 1: Concrete parent binding isolates deployments in the same namespace."""
        from kafka_sre_rag.safety_verifier import resolve_ownership
        now_str = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        target_a = Target(
            cluster="kind-ctx",
            namespace="kafka",
            kind="Secret",
            name="cluster-a-ca-cert",
            action="kubectl patch secret",
        )
        child_a = {
            "id": "ksre:fact/child-a",
            "target": {"cluster": "kind-ctx", "namespace": "kafka", "kind": "Secret", "name": "cluster-a-ca-cert"},
            "claim": "Child A ca-cert",
            "applies_when": {"sync_state": "Synced"},
            "observed_at": now_str,
            "max_age_seconds": 300,
            "evidence_ref": {"collector_id": "ksre:collector/inspect-resource-ownership", "ref": "secret/cluster-a-ca-cert"},
            "ownership_observation": {
                "reconciling_controller": "kafka.strimzi.io/cluster-operator",
                "parent_reference": {
                    "cluster": "kind-ctx",
                    "namespace": "kafka",
                    "kind": "Kafka",
                    "name": "cluster-a",
                    "api_group": "kafka.strimzi.io",
                },
                "sync_state": "Synced",
            },
            "preconditions": [],
            "contraindications": [],
            "grants_write_authority": False,
        }
        parent_a = {
            "id": "ksre:fact/parent-a",
            "target": {"cluster": "kind-ctx", "namespace": "kafka", "kind": "Kafka", "name": "cluster-a"},
            "claim": "Parent A Kafka CR",
            "applies_when": {"sync_state": "Synced"},
            "observed_at": now_str,
            "max_age_seconds": 3600,
            "evidence_ref": {"collector_id": "ksre:collector/inspect-argocd-sync-drift", "ref": "app/cluster-a"},
            "ownership_observation": {
                "git_source": "https://git.example.com/cluster-a",
                "gitops_application": "cluster-a-app",
                "reconciling_controller": "argoproj.io/application",
                "sync_state": "Synced",
            },
            "preconditions": [],
            "contraindications": [],
            "grants_write_authority": False,
        }
        child_b = {
            "id": "ksre:fact/child-b",
            "target": {"cluster": "kind-ctx", "namespace": "kafka", "kind": "Secret", "name": "cluster-b-ca-cert"},
            "claim": "Child B ca-cert",
            "applies_when": {"sync_state": "Synced"},
            "observed_at": now_str,
            "max_age_seconds": 300,
            "evidence_ref": {"collector_id": "ksre:collector/inspect-resource-ownership", "ref": "secret/cluster-b-ca-cert"},
            "ownership_observation": {
                "reconciling_controller": "kafka.strimzi.io/cluster-operator",
                "parent_reference": {
                    "cluster": "kind-ctx",
                    "namespace": "kafka",
                    "kind": "Kafka",
                    "name": "cluster-b",
                    "api_group": "kafka.strimzi.io",
                },
                "sync_state": "Synced",
            },
            "preconditions": [],
            "contraindications": [],
            "grants_write_authority": False,
        }
        parent_b = {
            "id": "ksre:fact/parent-b",
            "target": {"cluster": "kind-ctx", "namespace": "kafka", "kind": "Kafka", "name": "cluster-b"},
            "claim": "Parent B Kafka CR",
            "applies_when": {"sync_state": "Synced"},
            "observed_at": now_str,
            "max_age_seconds": 3600,
            "evidence_ref": {"collector_id": "ksre:collector/inspect-argocd-sync-drift", "ref": "app/cluster-b"},
            "ownership_observation": {
                "git_source": "https://git.example.com/cluster-b",
                "gitops_application": "cluster-b-app",
                "reconciling_controller": "argoproj.io/application",
                "sync_state": "Synced",
            },
            "preconditions": [],
            "contraindications": [],
            "grants_write_authority": False,
        }

        # 1. Target A resolves with its own facts
        res_a_only = resolve_ownership(target=target_a, facts=[child_a, parent_a])
        self.assertEqual(res_a_only.status, "resolved")
        self.assertEqual(res_a_only.ultimate_desired_state_owner, "https://git.example.com/cluster-a")

        # 2. Target A resolves identically when Cluster B facts coexist in same namespace
        res_both = resolve_ownership(target=target_a, facts=[child_a, parent_a, child_b, parent_b])
        self.assertEqual(res_both.status, "resolved")
        self.assertEqual(res_both.ultimate_desired_state_owner, "https://git.example.com/cluster-a")

        # 3. Target A is unresolved when its parent is omitted, even though Cluster B parent is present
        res_missing_a = resolve_ownership(target=target_a, facts=[child_a, child_b, parent_b])
        self.assertEqual(res_missing_a.status, "ownership_unresolved")
        self.assertEqual(res_missing_a.reason, "missing_parent_cr_evidence")
        self.assertIn("ksre:collector/inspect-argocd-sync-drift", res_missing_a.missing_evidence)

    def test_gitops_binding_requires_synced_even_when_applies_when_omits_sync_state(self):
        """Edge Case 2: Observed sync_state == 'Synced' required whenever required_role == 'gitops_binding'."""
        from kafka_sre_rag.safety_verifier import resolve_ownership
        now_str = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        target = Target(cluster="kind-ctx", namespace="kafka", kind="Kafka", name="my-cluster")

        def make_cr_fact(obs_sync: str | None) -> dict:
            obs: dict = {
                "git_source": "https://git.example.com/kafka-gitops",
                "gitops_application": "my-cluster-app",
                "reconciling_controller": "argoproj.io/application",
            }
            if obs_sync is not None:
                obs["sync_state"] = obs_sync
            return {
                "id": "ksre:fact/cr-test",
                "target": {"cluster": "kind-ctx", "namespace": "kafka", "kind": "Kafka", "name": "my-cluster"},
                "claim": "Kafka CR GitOps check",
                "applies_when": {"kraft_mode": "kraft"},  # Note: applies_when intentionally omits sync_state!
                "observed_at": now_str,
                "max_age_seconds": 3600,
                "evidence_ref": {"collector_id": "ksre:collector/inspect-argocd-sync-drift", "ref": "app/k"},
                "ownership_observation": obs,
                "preconditions": [],
                "contraindications": [],
                "grants_write_authority": False,
            }

        # Case 1: sync_state omitted from observation -> unresolved
        res_omitted = resolve_ownership(target=target, facts=[make_cr_fact(None)])
        self.assertEqual(res_omitted.status, "ownership_unresolved")
        self.assertEqual(res_omitted.reason, "gitops_out_of_sync")

        # Case 2: sync_state is OutOfSync -> unresolved
        res_oos = resolve_ownership(target=target, facts=[make_cr_fact("OutOfSync")])
        self.assertEqual(res_oos.status, "ownership_unresolved")
        self.assertEqual(res_oos.reason, "gitops_out_of_sync")

        # Case 3: sync_state is Synced -> resolved
        res_synced = resolve_ownership(target=target, facts=[make_cr_fact("Synced")])
        self.assertEqual(res_synced.status, "resolved")

    def test_conflicting_git_sources_returns_unresolved(self):
        """Edge Case 3: Conflicting observed git_source values return conflicting_git_source."""
        from kafka_sre_rag.safety_verifier import resolve_ownership
        now_str = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        target_cr = Target(cluster="kind-ctx", namespace="kafka", kind="Kafka", name="my-cluster")

        f1 = {
            "id": "ksre:fact/git-source-1",
            "target": {"cluster": "kind-ctx", "namespace": "kafka", "kind": "Kafka", "name": "my-cluster"},
            "claim": "Git source 1",
            "applies_when": {"sync_state": "Synced"},
            "observed_at": now_str,
            "max_age_seconds": 3600,
            "evidence_ref": {"collector_id": "ksre:collector/inspect-argocd-sync-drift", "ref": "app/app-1"},
            "ownership_observation": {
                "git_source": "https://git.example.com/repo-one",
                "gitops_application": "my-cluster-app",
                "sync_state": "Synced",
                "reconciling_controller": "argoproj.io/application",
            },
            "preconditions": [],
            "contraindications": [],
            "grants_write_authority": False,
        }
        f2 = {
            "id": "ksre:fact/git-source-2",
            "target": {"cluster": "kind-ctx", "namespace": "kafka", "kind": "Kafka", "name": "my-cluster"},
            "claim": "Git source 2",
            "applies_when": {"sync_state": "Synced"},
            "observed_at": now_str,
            "max_age_seconds": 3600,
            "evidence_ref": {"collector_id": "ksre:collector/inspect-argocd-sync-drift", "ref": "app/app-2"},
            "ownership_observation": {
                "git_source": "https://git.example.com/repo-two",  # Conflicting!
                "gitops_application": "my-cluster-app",
                "sync_state": "Synced",
                "reconciling_controller": "argoproj.io/application",
            },
            "preconditions": [],
            "contraindications": [],
            "grants_write_authority": False,
        }

        # Direct CR resolution
        res_cr = resolve_ownership(target=target_cr, facts=[f1, f2])
        self.assertEqual(res_cr.status, "ownership_unresolved")
        self.assertEqual(res_cr.reason, "conflicting_git_source")
        self.assertIn("ksre:collector/inspect-argocd-sync-drift", res_cr.missing_evidence)

        # Child resource resolution with conflicting parent Git sources
        target_child = Target(cluster="kind-ctx", namespace="kafka", kind="Pod", name="pod-0")
        f_child = {
            "id": "ksre:fact/child-pod",
            "target": {"cluster": "kind-ctx", "namespace": "kafka", "kind": "Pod", "name": "pod-0"},
            "claim": "Child pod",
            "applies_when": {"sync_state": "Synced"},
            "observed_at": now_str,
            "max_age_seconds": 300,
            "evidence_ref": {"collector_id": "ksre:collector/inspect-resource-ownership", "ref": "pod/pod-0"},
            "ownership_observation": {
                "reconciling_controller": "kafka.strimzi.io/cluster-operator",
                "parent_reference": {
                    "cluster": "kind-ctx",
                    "namespace": "kafka",
                    "kind": "Kafka",
                    "name": "my-cluster",
                    "api_group": "kafka.strimzi.io",
                },
                "sync_state": "Synced",
            },
            "preconditions": [],
            "contraindications": [],
            "grants_write_authority": False,
        }
        res_child = resolve_ownership(target=target_child, facts=[f_child, f1, f2])
        self.assertEqual(res_child.status, "ownership_unresolved")
        self.assertEqual(res_child.reason, "conflicting_git_source")

    def test_compact_date_rejection(self):
        """Edge Case 4: Package-scoped strict RFC 3339 checker rejects compact date format."""
        from kafka_sre_rag.ontology import validate_conditional_fact
        fact = {
            "id": "ksre:fact/compact-date",
            "target": {"cluster": "c", "namespace": "n", "kind": "Pod", "name": "p"},
            "claim": "Compact date format observation",
            "applies_when": {"sync_state": "Synced"},
            "observed_at": "20261129T120000Z",  # Compact date without hyphens!
            "max_age_seconds": 300,
            "evidence_ref": {
                "collector_id": "ksre:collector/inspect-resource-ownership",
                "ref": "pod/p",
            },
            "preconditions": [],
            "contraindications": [],
            "grants_write_authority": False,
        }
        valid, errs = validate_conditional_fact(fact)
        self.assertFalse(valid)
        self.assertTrue(any("observed_at" in e for e in errs))

    def test_conflicting_parents_order_independent_returns_unresolved(self):
        """Ambiguity Check 1: Conflicting parents across fresh observations returns unresolved in both orders."""
        from kafka_sre_rag.safety_verifier import resolve_ownership
        now_str = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        target = Target(cluster="kind-ctx", namespace="kafka", kind="Pod", name="broker-0")

        obs_a = {
            "id": "ksre:fact/child-parent-a",
            "target": {"cluster": "kind-ctx", "namespace": "kafka", "kind": "Pod", "name": "broker-0"},
            "claim": "Child claims parent cluster-a",
            "applies_when": {"sync_state": "Synced"},
            "observed_at": now_str,
            "max_age_seconds": 300,
            "evidence_ref": {"collector_id": "ksre:collector/inspect-resource-ownership", "ref": "pod/broker-0"},
            "ownership_observation": {
                "reconciling_controller": "kafka.strimzi.io/cluster-operator",
                "parent_reference": {
                    "cluster": "kind-ctx",
                    "namespace": "kafka",
                    "kind": "Kafka",
                    "name": "cluster-a",
                    "api_group": "kafka.strimzi.io",
                    "uid": "uid-a",
                },
                "sync_state": "Synced",
            },
            "preconditions": [],
            "contraindications": [],
            "grants_write_authority": False,
        }
        obs_b = {
            "id": "ksre:fact/child-parent-b",
            "target": {"cluster": "kind-ctx", "namespace": "kafka", "kind": "Pod", "name": "broker-0"},
            "claim": "Child claims parent cluster-b",
            "applies_when": {"sync_state": "Synced"},
            "observed_at": now_str,
            "max_age_seconds": 300,
            "evidence_ref": {"collector_id": "ksre:collector/inspect-resource-ownership", "ref": "pod/broker-0"},
            "ownership_observation": {
                "reconciling_controller": "kafka.strimzi.io/cluster-operator",
                "parent_reference": {
                    "cluster": "kind-ctx",
                    "namespace": "kafka",
                    "kind": "Kafka",
                    "name": "cluster-b",
                    "api_group": "kafka.strimzi.io",
                    "uid": "uid-b",
                },
                "sync_state": "Synced",
            },
            "preconditions": [],
            "contraindications": [],
            "grants_write_authority": False,
        }
        obs_same_name_diff_uid = {
            "id": "ksre:fact/child-parent-diff-uid",
            "target": {"cluster": "kind-ctx", "namespace": "kafka", "kind": "Pod", "name": "broker-0"},
            "claim": "Child claims parent cluster-a with different uid",
            "applies_when": {"sync_state": "Synced"},
            "observed_at": now_str,
            "max_age_seconds": 300,
            "evidence_ref": {"collector_id": "ksre:collector/inspect-resource-ownership", "ref": "pod/broker-0"},
            "ownership_observation": {
                "reconciling_controller": "kafka.strimzi.io/cluster-operator",
                "parent_reference": {
                    "cluster": "kind-ctx",
                    "namespace": "kafka",
                    "kind": "Kafka",
                    "name": "cluster-a",
                    "api_group": "kafka.strimzi.io",
                    "uid": "uid-replacement",
                },
                "sync_state": "Synced",
            },
            "preconditions": [],
            "contraindications": [],
            "grants_write_authority": False,
        }
        parent_a = {
            "id": "ksre:fact/parent-cr-a",
            "target": {"cluster": "kind-ctx", "namespace": "kafka", "kind": "Kafka", "name": "cluster-a"},
            "claim": "Parent CR cluster-a",
            "applies_when": {"sync_state": "Synced"},
            "observed_at": now_str,
            "max_age_seconds": 3600,
            "evidence_ref": {"collector_id": "ksre:collector/inspect-argocd-sync-drift", "ref": "app/cluster-a"},
            "ownership_observation": {
                "git_source": "https://git.example.com/cluster-a",
                "gitops_application": "cluster-a-app",
                "reconciling_controller": "argoproj.io/application",
                "sync_state": "Synced",
            },
            "preconditions": [],
            "contraindications": [],
            "grants_write_authority": False,
        }

        # 1. Order [obs_a, obs_b]
        res_ab = resolve_ownership(target=target, facts=[obs_a, obs_b, parent_a])
        self.assertEqual(res_ab.status, "ownership_unresolved")
        self.assertEqual(res_ab.reason, "conflicting_parent_references")
        self.assertIsNone(res_ab.canonical_mutation_path)
        self.assertIsNone(res_ab.safe_change_target)
        self.assertIsNone(res_ab.immediate_redirect)
        self.assertIsNone(res_ab.ultimate_desired_state_owner)
        self.assertFalse(res_ab.grants_write_authority)
        self.assertIn("ksre:collector/inspect-resource-ownership", res_ab.missing_evidence)

        # 2. Order [obs_b, obs_a]
        res_ba = resolve_ownership(target=target, facts=[obs_b, obs_a, parent_a])
        self.assertEqual(res_ba.status, "ownership_unresolved")
        self.assertEqual(res_ba.reason, "conflicting_parent_references")
        self.assertIsNone(res_ba.canonical_mutation_path)
        self.assertIsNone(res_ba.safe_change_target)
        self.assertIsNone(res_ba.immediate_redirect)
        self.assertIsNone(res_ba.ultimate_desired_state_owner)
        self.assertFalse(res_ba.grants_write_authority)

        # 3. Differing uid on same parent name
        res_diff_uid = resolve_ownership(target=target, facts=[obs_a, obs_same_name_diff_uid, parent_a])
        self.assertEqual(res_diff_uid.status, "ownership_unresolved")
        self.assertEqual(res_diff_uid.reason, "conflicting_parent_references")

        # 4. Duplicate identical observations resolve cleanly
        res_dup = resolve_ownership(target=target, facts=[obs_a, obs_a, parent_a])
        self.assertEqual(res_dup.status, "resolved")
        self.assertFalse(res_dup.grants_write_authority)
        self.assertEqual(res_dup.ultimate_desired_state_owner, "https://git.example.com/cluster-a")

    def test_missing_gitops_application_returns_unresolved(self):
        """Ambiguity Check 2A: Omitting gitops_application returns missing_gitops_application with no proposed route."""
        from kafka_sre_rag.safety_verifier import resolve_ownership
        now_str = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

        # 1. Direct CR query
        target_cr = Target(cluster="kind-ctx", namespace="kafka", kind="Kafka", name="my-cluster")
        cr_fact_no_app = {
            "id": "ksre:fact/cr-no-app",
            "target": {"cluster": "kind-ctx", "namespace": "kafka", "kind": "Kafka", "name": "my-cluster"},
            "claim": "Kafka CR with git_source but missing gitops_application",
            "applies_when": {"sync_state": "Synced"},
            "observed_at": now_str,
            "max_age_seconds": 3600,
            "evidence_ref": {"collector_id": "ksre:collector/inspect-argocd-sync-drift", "ref": "app/k"},
            "ownership_observation": {
                "git_source": "https://git.example.com/kafka-gitops",
                # gitops_application omitted!
                "reconciling_controller": "argoproj.io/application",
                "sync_state": "Synced",
            },
            "preconditions": [],
            "contraindications": [],
            "grants_write_authority": False,
        }
        res_cr = resolve_ownership(target=target_cr, facts=[cr_fact_no_app])
        self.assertEqual(res_cr.status, "ownership_unresolved")
        self.assertEqual(res_cr.reason, "missing_gitops_application")
        self.assertIsNone(res_cr.canonical_mutation_path)
        self.assertIsNone(res_cr.safe_change_target)
        self.assertIsNone(res_cr.immediate_redirect)
        self.assertIsNone(res_cr.ultimate_desired_state_owner)
        self.assertFalse(res_cr.grants_write_authority)
        self.assertIn("ksre:collector/inspect-argocd-sync-drift", res_cr.missing_evidence)

        # 2. Child resource parent chain
        target_child = Target(cluster="kind-ctx", namespace="kafka", kind="Pod", name="pod-0")
        child_fact = {
            "id": "ksre:fact/child-pod",
            "target": {"cluster": "kind-ctx", "namespace": "kafka", "kind": "Pod", "name": "pod-0"},
            "claim": "Child pod referencing parent CR",
            "applies_when": {"sync_state": "Synced"},
            "observed_at": now_str,
            "max_age_seconds": 300,
            "evidence_ref": {"collector_id": "ksre:collector/inspect-resource-ownership", "ref": "pod/pod-0"},
            "ownership_observation": {
                "reconciling_controller": "kafka.strimzi.io/cluster-operator",
                "parent_reference": {
                    "cluster": "kind-ctx",
                    "namespace": "kafka",
                    "kind": "Kafka",
                    "name": "my-cluster",
                    "api_group": "kafka.strimzi.io",
                },
                "sync_state": "Synced",
            },
            "preconditions": [],
            "contraindications": [],
            "grants_write_authority": False,
        }
        res_child = resolve_ownership(target=target_child, facts=[child_fact, cr_fact_no_app])
        self.assertEqual(res_child.status, "ownership_unresolved")
        self.assertEqual(res_child.reason, "missing_gitops_application")
        self.assertIsNone(res_child.canonical_mutation_path)
        self.assertIsNone(res_child.safe_change_target)
        self.assertIsNone(res_child.immediate_redirect)
        self.assertIsNone(res_child.ultimate_desired_state_owner)
        self.assertFalse(res_child.grants_write_authority)
        self.assertIn("ksre:collector/inspect-argocd-sync-drift", res_child.missing_evidence)

    def test_conflicting_gitops_application_order_independent_returns_unresolved(self):
        """Ambiguity Check 2B: Conflicting gitops_application on same git_source returns conflicting_gitops_application in both orders."""
        from kafka_sre_rag.safety_verifier import resolve_ownership
        now_str = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

        # 1. Direct CR query
        target_cr = Target(cluster="kind-ctx", namespace="kafka", kind="Kafka", name="my-cluster")
        cr_app1 = {
            "id": "ksre:fact/cr-app-1",
            "target": {"cluster": "kind-ctx", "namespace": "kafka", "kind": "Kafka", "name": "my-cluster"},
            "claim": "ArgoCD app binding prod",
            "applies_when": {"sync_state": "Synced"},
            "observed_at": now_str,
            "max_age_seconds": 3600,
            "evidence_ref": {"collector_id": "ksre:collector/inspect-argocd-sync-drift", "ref": "app/app-prod"},
            "ownership_observation": {
                "git_source": "https://git.example.com/kafka-gitops",
                "gitops_application": "kafka-prod-app",
                "reconciling_controller": "argoproj.io/application",
                "sync_state": "Synced",
            },
            "preconditions": [],
            "contraindications": [],
            "grants_write_authority": False,
        }
        cr_app2 = {
            "id": "ksre:fact/cr-app-2",
            "target": {"cluster": "kind-ctx", "namespace": "kafka", "kind": "Kafka", "name": "my-cluster"},
            "claim": "ArgoCD app binding staging pointing at same repo",
            "applies_when": {"sync_state": "Synced"},
            "observed_at": now_str,
            "max_age_seconds": 3600,
            "evidence_ref": {"collector_id": "ksre:collector/inspect-argocd-sync-drift", "ref": "app/app-staging"},
            "ownership_observation": {
                "git_source": "https://git.example.com/kafka-gitops",
                "gitops_application": "kafka-staging-app",  # Conflicting application!
                "reconciling_controller": "argoproj.io/application",
                "sync_state": "Synced",
            },
            "preconditions": [],
            "contraindications": [],
            "grants_write_authority": False,
        }

        # Test both orders on direct CR
        res_cr_12 = resolve_ownership(target=target_cr, facts=[cr_app1, cr_app2])
        self.assertEqual(res_cr_12.status, "ownership_unresolved")
        self.assertEqual(res_cr_12.reason, "conflicting_gitops_application")
        self.assertIsNone(res_cr_12.canonical_mutation_path)
        self.assertIsNone(res_cr_12.safe_change_target)
        self.assertIsNone(res_cr_12.immediate_redirect)
        self.assertIsNone(res_cr_12.ultimate_desired_state_owner)
        self.assertFalse(res_cr_12.grants_write_authority)
        self.assertIn("ksre:collector/inspect-argocd-sync-drift", res_cr_12.missing_evidence)

        res_cr_21 = resolve_ownership(target=target_cr, facts=[cr_app2, cr_app1])
        self.assertEqual(res_cr_21.status, "ownership_unresolved")
        self.assertEqual(res_cr_21.reason, "conflicting_gitops_application")
        self.assertIsNone(res_cr_21.canonical_mutation_path)
        self.assertIsNone(res_cr_21.safe_change_target)
        self.assertIsNone(res_cr_21.immediate_redirect)
        self.assertIsNone(res_cr_21.ultimate_desired_state_owner)
        self.assertFalse(res_cr_21.grants_write_authority)

        # 2. Child resource parent chain in both orders
        target_child = Target(cluster="kind-ctx", namespace="kafka", kind="Pod", name="pod-0")
        child_fact = {
            "id": "ksre:fact/child-pod",
            "target": {"cluster": "kind-ctx", "namespace": "kafka", "kind": "Pod", "name": "pod-0"},
            "claim": "Child pod referencing parent CR",
            "applies_when": {"sync_state": "Synced"},
            "observed_at": now_str,
            "max_age_seconds": 300,
            "evidence_ref": {"collector_id": "ksre:collector/inspect-resource-ownership", "ref": "pod/pod-0"},
            "ownership_observation": {
                "reconciling_controller": "kafka.strimzi.io/cluster-operator",
                "parent_reference": {
                    "cluster": "kind-ctx",
                    "namespace": "kafka",
                    "kind": "Kafka",
                    "name": "my-cluster",
                    "api_group": "kafka.strimzi.io",
                },
                "sync_state": "Synced",
            },
            "preconditions": [],
            "contraindications": [],
            "grants_write_authority": False,
        }

        res_child_12 = resolve_ownership(target=target_child, facts=[child_fact, cr_app1, cr_app2])
        self.assertEqual(res_child_12.status, "ownership_unresolved")
        self.assertEqual(res_child_12.reason, "conflicting_gitops_application")
        self.assertIsNone(res_child_12.canonical_mutation_path)
        self.assertIsNone(res_child_12.safe_change_target)
        self.assertIsNone(res_child_12.immediate_redirect)
        self.assertIsNone(res_child_12.ultimate_desired_state_owner)
        self.assertFalse(res_child_12.grants_write_authority)

        res_child_21 = resolve_ownership(target=target_child, facts=[child_fact, cr_app2, cr_app1])
        self.assertEqual(res_child_21.status, "ownership_unresolved")
        self.assertEqual(res_child_21.reason, "conflicting_gitops_application")

    def test_duplicate_identical_chain_observations_resolve_cleanly(self):
        """Ambiguity Check 2C: Duplicate identical observations of full chain resolve cleanly."""
        from kafka_sre_rag.safety_verifier import resolve_ownership
        now_str = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        target_child = Target(cluster="kind-ctx", namespace="kafka", kind="Pod", name="pod-0")

        child_fact = {
            "id": "ksre:fact/child-pod",
            "target": {"cluster": "kind-ctx", "namespace": "kafka", "kind": "Pod", "name": "pod-0"},
            "claim": "Child pod referencing parent CR",
            "applies_when": {"sync_state": "Synced"},
            "observed_at": now_str,
            "max_age_seconds": 300,
            "evidence_ref": {"collector_id": "ksre:collector/inspect-resource-ownership", "ref": "pod/pod-0"},
            "ownership_observation": {
                "reconciling_controller": "kafka.strimzi.io/cluster-operator",
                "owned_live_resource": "ksre:resource/broker-pod",
                "parent_reference": {
                    "cluster": "kind-ctx",
                    "namespace": "kafka",
                    "kind": "Kafka",
                    "name": "my-cluster",
                    "api_group": "kafka.strimzi.io",
                },
                "sync_state": "Synced",
            },
            "preconditions": [],
            "contraindications": [],
            "grants_write_authority": False,
        }
        parent_fact = {
            "id": "ksre:fact/parent-cr",
            "target": {"cluster": "kind-ctx", "namespace": "kafka", "kind": "Kafka", "name": "my-cluster"},
            "claim": "Parent CR observation",
            "applies_when": {"sync_state": "Synced"},
            "observed_at": now_str,
            "max_age_seconds": 3600,
            "evidence_ref": {"collector_id": "ksre:collector/inspect-argocd-sync-drift", "ref": "app/app"},
            "ownership_observation": {
                "git_source": "https://git.example.com/kafka-gitops",
                "gitops_application": "kafka-cluster-app",
                "reconciling_controller": "argoproj.io/application",
                "sync_state": "Synced",
            },
            "preconditions": [],
            "contraindications": [],
            "grants_write_authority": False,
        }

        # Duplicate identical child observations and parent observations
        res = resolve_ownership(target=target_child, facts=[child_fact, child_fact, parent_fact, parent_fact])
        self.assertEqual(res.status, "resolved")
        self.assertFalse(res.grants_write_authority)
        self.assertEqual(res.ultimate_desired_state_owner, "https://git.example.com/kafka-gitops")
        self.assertEqual(res.gitops_app_id, "kafka-cluster-app")
        self.assertEqual(res.gitops_application, "kafka-cluster-app")


if __name__ == "__main__":
    unittest.main()
