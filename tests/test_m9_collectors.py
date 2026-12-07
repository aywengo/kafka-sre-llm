"""M9-G1 CPU Adversarial & Ownership Test Suite: Diagnostic Collectors (tests/test_m9_collectors.py).

Covers:
  - Scope invariants: rejection of missing namespace/context, rejection of all_namespaces / -A.
  - Command invariants: explicit --context and -n, never use-context, never requests Secret data.
  - Diagnostic collectors 1-to-1 with operational/collectors.yaml.
  - JSON Schema validation of all emitted conditional fact records (grants_write_authority strictly False).
  - 100% deterministic offline execution via mock runners.
"""

from __future__ import annotations

import json
import unittest

from kafka_sre_rag.ontology import load_collectors_doc, validate_conditional_fact
from kafka_sre_rag.tools.collectors import (
    COLLECTORS,
    CollectorScopeError,
    collect,
    inspect_argocd_sync_drift,
    inspect_broker_health,
    inspect_resource_ownership,
    inspect_storage_status,
    inspect_tls_cert_metadata,
    redact_sensitive_strings,
    sanitize_k8s_json,
)


class TestCollectorScopeEnforcement(unittest.TestCase):
    def test_missing_cluster_raises_scope_error(self):
        with self.assertRaises(CollectorScopeError):
            inspect_broker_health("", "kafka", "kind-ctx")
        with self.assertRaises(CollectorScopeError):
            inspect_broker_health("   ", "kafka", "kind-ctx")

    def test_missing_namespace_raises_scope_error(self):
        with self.assertRaises(CollectorScopeError):
            inspect_broker_health("cluster-a", "", "kind-ctx")
        with self.assertRaises(CollectorScopeError):
            inspect_storage_status("cluster-a", "   ", "kind-ctx")

    def test_missing_context_raises_scope_error(self):
        with self.assertRaises(CollectorScopeError):
            inspect_tls_cert_metadata("cluster-a", "kafka", "")
        with self.assertRaises(CollectorScopeError):
            inspect_argocd_sync_drift("cluster-a", "kafka", "   ")

    def test_all_namespaces_flag_rejected(self):
        with self.assertRaises(CollectorScopeError):
            inspect_broker_health("cluster-a", "--all-namespaces", "kind-ctx")
        with self.assertRaises(CollectorScopeError):
            inspect_storage_status("cluster-a", "-A", "kind-ctx")
        with self.assertRaises(CollectorScopeError):
            inspect_tls_cert_metadata("cluster-a", "*", "kind-ctx")


class TestCommandConstructionInvariants(unittest.TestCase):
    """Verify in tests that every generated kubectl command explicitly passes --context and -n, never use-context, never Secret data."""

    def test_broker_health_command_construction(self):
        captured_cmds = []

        def mock_runner(cmd):
            captured_cmds.append(cmd)
            return 0, json.dumps({"kind": "PodList", "items": []}), ""

        inspect_broker_health("my-cluster", "kafka-ns", "my-context", runner=mock_runner)
        self.assertEqual(len(captured_cmds), 1)
        cmd = captured_cmds[0]
        self.assertEqual(cmd[0], "kubectl")
        self.assertIn("-n", cmd)
        self.assertEqual(cmd[cmd.index("-n") + 1], "kafka-ns")
        self.assertIn("--context", cmd)
        self.assertEqual(cmd[cmd.index("--context") + 1], "my-context")
        self.assertNotIn("use-context", " ".join(cmd))
        self.assertNotIn("--all-namespaces", cmd)
        self.assertNotIn("-A", cmd)

    def test_storage_status_command_construction(self):
        captured_cmds = []

        def mock_runner(cmd):
            captured_cmds.append(cmd)
            return 0, json.dumps({"kind": "PersistentVolumeClaimList", "items": []}), ""

        inspect_storage_status("my-cluster", "storage-ns", "ctx-prod", runner=mock_runner)
        cmd = captured_cmds[0]
        self.assertEqual(cmd[0], "kubectl")
        self.assertIn("-n", cmd)
        self.assertEqual(cmd[cmd.index("-n") + 1], "storage-ns")
        self.assertIn("--context", cmd)
        self.assertEqual(cmd[cmd.index("--context") + 1], "ctx-prod")
        self.assertNotIn("use-context", " ".join(cmd))

    def test_tls_cert_metadata_never_requests_secret_data(self):
        captured_cmds = []

        def mock_runner(cmd):
            captured_cmds.append(cmd)
            return 0, json.dumps({"name": "my-ca-cert", "annotations": {}}), ""

        inspect_tls_cert_metadata("my-cluster", "kafka", "ctx-tls", secret_name="my-ca-cert", runner=mock_runner)
        cmd = captured_cmds[0]
        cmd_str = " ".join(cmd)
        self.assertEqual(cmd[0], "kubectl")
        self.assertIn("-n", cmd)
        self.assertEqual(cmd[cmd.index("-n") + 1], "kafka")
        self.assertIn("--context", cmd)
        self.assertEqual(cmd[cmd.index("--context") + 1], "ctx-tls")
        # Impossibility to request Secret data: must request only metadata!
        self.assertIn("jsonpath={.metadata}", cmd_str)
        self.assertNotIn(".data", cmd_str)
        self.assertNotIn(".stringData", cmd_str)

    def test_argocd_sync_drift_command_construction(self):
        captured_cmds = []

        def mock_runner(cmd):
            captured_cmds.append(cmd)
            return 0, json.dumps({"spec": {}, "status": {}}), ""

        inspect_argocd_sync_drift("cluster-a", "argocd", "ctx-gitops", app_name="kafka-app", runner=mock_runner)
        cmd = captured_cmds[0]
        self.assertEqual(cmd[0], "kubectl")
        self.assertIn("-n", cmd)
        self.assertEqual(cmd[cmd.index("-n") + 1], "argocd")
        self.assertIn("--context", cmd)
        self.assertEqual(cmd[cmd.index("--context") + 1], "ctx-gitops")
        self.assertNotIn("use-context", " ".join(cmd))


class TestInspectBrokerHealthCollector(unittest.TestCase):
    def test_successful_pod_health_observation(self):
        pod_json = {
            "kind": "PodList",
            "items": [
                {
                    "metadata": {"name": "kafka-cluster-kafka-0"},
                    "status": {
                        "phase": "Running",
                        "containerStatuses": [{"name": "kafka", "ready": True, "restartCount": 2}],
                    },
                },
                {
                    "metadata": {"name": "kafka-cluster-kafka-1"},
                    "status": {
                        "phase": "Running",
                        "containerStatuses": [{"name": "kafka", "ready": True, "restartCount": 0}],
                    },
                },
            ],
        }

        def mock_runner(cmd):
            return 0, json.dumps(pod_json), ""

        facts = inspect_broker_health("kafka-cluster", "kafka", "kind-ctx", runner=mock_runner)
        self.assertEqual(len(facts), 2)
        for f in facts:
            self.assertFalse(f["grants_write_authority"])
            self.assertEqual(f["target"]["kind"], "Pod")
            self.assertEqual(f["target"]["namespace"], "kafka")
            self.assertEqual(f["evidence_ref"]["collector_id"], "ksre:collector/inspect-broker-health")
            valid, errs = validate_conditional_fact(f)
            self.assertTrue(valid, errs)

    def test_filter_by_broker_id(self):
        pod_json = {
            "kind": "PodList",
            "items": [
                {"metadata": {"name": "k-kafka-0"}, "status": {"phase": "Running"}},
                {"metadata": {"name": "k-kafka-1"}, "status": {"phase": "Running"}},
            ],
        }

        def mock_runner(cmd):
            return 0, json.dumps(pod_json), ""

        facts = inspect_broker_health("k", "kafka", "kind-ctx", broker_id=1, runner=mock_runner)
        self.assertEqual(len(facts), 1)
        self.assertEqual(facts[0]["target"]["name"], "k-kafka-1")

    def test_negative_broker_id_rejected(self):
        with self.assertRaises(ValueError):
            inspect_broker_health("k", "kafka", "kind-ctx", broker_id=-1)

    def test_no_record_when_pod_list_empty(self):
        # An empty list means no broker pod came back: no record, never a default one (M9-3)
        def mock_runner(cmd):
            return 0, json.dumps({"kind": "PodList", "items": []}), ""

        self.assertEqual(inspect_broker_health("k", "kafka", "kind-ctx", runner=mock_runner), [])


class TestInspectStorageStatusCollector(unittest.TestCase):
    def test_successful_storage_status_observation(self):
        pvc_json = {
            "kind": "PersistentVolumeClaimList",
            "items": [
                {
                    "metadata": {"name": "data-0-k-kafka-0"},
                    "spec": {"resources": {"requests": {"storage": "250Gi"}}},
                }
            ],
        }

        def mock_runner(cmd):
            return 0, json.dumps(pvc_json), ""

        facts = inspect_storage_status("k", "kafka", "kind-ctx", runner=mock_runner)
        self.assertEqual(len(facts), 1)
        fact = facts[0]
        self.assertFalse(fact["grants_write_authority"])
        self.assertEqual(fact["target"]["kind"], "PersistentVolumeClaim")
        self.assertEqual(fact["target"]["name"], "data-0-k-kafka-0")
        self.assertIn("250Gi", fact["claim"])
        valid, errs = validate_conditional_fact(fact)
        self.assertTrue(valid, errs)

    def test_no_record_when_storage_command_fails(self):
        # A failed command means no PVC came back: no record, never a default one (M9-3)
        def mock_runner(cmd):
            return 1, "", "NotFound"

        self.assertEqual(inspect_storage_status("k", "kafka", "kind-ctx", runner=mock_runner), [])


class TestInspectTlsCertMetadataCollector(unittest.TestCase):
    def test_cert_metadata_observation(self):
        meta_json = {
            "name": "my-cluster-cluster-ca-cert",
            "annotations": {
                "strimzi.io/ca-issuer": "Kafka CA",
                "strimzi.io/ca-cert-generation": "3",
            },
        }

        def mock_runner(cmd):
            return 0, json.dumps(meta_json), ""

        facts = inspect_tls_cert_metadata("my-cluster", "kafka", "kind-ctx", runner=mock_runner)
        self.assertEqual(len(facts), 1)
        fact = facts[0]
        self.assertFalse(fact["grants_write_authority"])
        self.assertEqual(fact["target"]["kind"], "Secret")
        self.assertEqual(fact["target"]["name"], "my-cluster-cluster-ca-cert")
        self.assertIn("generation 3", fact["claim"])
        self.assertNotIn("reconciling_controller", fact.get("ownership_observation", {}))
        self.assertNotIn("owned_live_resource", fact.get("ownership_observation", {}))
        valid, errs = validate_conditional_fact(fact)
        self.assertTrue(valid, errs)

    def test_leaked_secret_data_is_stripped_by_construction(self):
        # Even if a malicious mock runner somehow returns data/stringData:
        dangerous_payload = {
            "name": "my-ca-cert",
            "data": {"ca.key": "LS0tLS1CRUdJTiBQUklWQVRFIEtFWS0tLS0tCg=="},
            "stringData": {"token": "secret-plain-text-token-value"},
            "annotations": {"strimzi.io/ca-issuer": "Strimzi CA"},
        }

        def mock_runner(cmd):
            return 0, json.dumps(dangerous_payload), ""

        facts = inspect_tls_cert_metadata("my-cluster", "kafka", "kind-ctx", secret_name="my-ca-cert", runner=mock_runner)
        fact = facts[0]
        fact_str = json.dumps(fact)
        self.assertNotIn("ca.key", fact_str)
        self.assertNotIn("LS0tLS1", fact_str)
        self.assertNotIn("secret-plain-text-token-value", fact_str)
        valid, errs = validate_conditional_fact(fact)
        self.assertTrue(valid, errs)


class TestInspectArgoCdSyncDriftCollector(unittest.TestCase):
    def test_argocd_synced_state(self):
        app_json = {
            "spec": {"source": {"repoURL": "https://git.corp.io/kafka-gitops"}},
            "status": {"sync": {"status": "Synced", "revision": "1234567890abcdef"}},
        }

        def mock_runner(cmd):
            return 0, json.dumps(app_json), ""

        facts = inspect_argocd_sync_drift("cluster-a", "argocd", "kind-ctx", runner=mock_runner)
        self.assertEqual(len(facts), 1)
        fact = facts[0]
        self.assertFalse(fact["grants_write_authority"])
        self.assertEqual(fact["applies_when"]["sync_state"], "Synced")
        self.assertEqual(fact["ownership_observation"]["sync_state"], "Synced")
        valid, errs = validate_conditional_fact(fact)
        self.assertTrue(valid, errs)

    def test_argocd_outofsync_state(self):
        app_json = {
            "spec": {"source": {"repoURL": "https://git.corp.io/kafka-gitops"}},
            "status": {"sync": {"status": "OutOfSync", "revision": "9876543210fedcba"}},
        }

        def mock_runner(cmd):
            return 0, json.dumps(app_json), ""

        facts = inspect_argocd_sync_drift("cluster-a", "argocd", "kind-ctx", runner=mock_runner)
        self.assertEqual(len(facts), 1)
        fact = facts[0]
        self.assertEqual(fact["applies_when"]["sync_state"], "OutOfSync")
        self.assertEqual(fact["ownership_observation"]["sync_state"], "OutOfSync")
        valid, errs = validate_conditional_fact(fact)
        self.assertTrue(valid, errs)

class TestInspectResourceOwnershipCollector(unittest.TestCase):
    def test_ownership_pod_managed_by_strimzi(self):
        pod_json = {
            "kind": "Pod",
            "apiVersion": "v1",
            "metadata": {
                "name": "my-cluster-kafka-0",
                "namespace": "kafka",
                "ownerReferences": [
                    {
                        "apiVersion": "core.strimzi.io/v1beta2",
                        "kind": "StrimziPodSet",
                        "name": "my-cluster-kafka",
                        "controller": True,
                    }
                ],
            },
        }

        def mock_runner(cmd):
            self.assertIn("-n", cmd)
            self.assertIn("kafka", cmd)
            self.assertIn("--context", cmd)
            self.assertIn("kind-ctx", cmd)
            self.assertNotIn("use-context", " ".join(cmd))
            return 0, json.dumps(pod_json), ""

        facts = inspect_resource_ownership(
            cluster="my-cluster",
            namespace="kafka",
            context="kind-ctx",
            kind="Pod",
            name="my-cluster-kafka-0",
            runner=mock_runner,
        )
        self.assertEqual(len(facts), 1)
        fact = facts[0]
        self.assertFalse(fact["grants_write_authority"])
        self.assertEqual(fact["evidence_ref"]["collector_id"], "ksre:collector/inspect-resource-ownership")
        self.assertEqual(fact["target"]["kind"], "Pod")
        self.assertEqual(fact["target"]["name"], "my-cluster-kafka-0")
        self.assertEqual(fact["ownership_observation"]["reconciling_controller"], "kafka.strimzi.io/cluster-operator")
        self.assertEqual(fact["ownership_observation"]["owned_live_resource"], "ksre:resource/broker-pod")
        valid, errs = validate_conditional_fact(fact)
        self.assertTrue(valid, errs)

    def test_ownership_pvc_managed_by_strimzi(self):
        pvc_json = {
            "kind": "PersistentVolumeClaim",
            "apiVersion": "v1",
            "metadata": {
                "name": "data-0-my-cluster-kafka-0",
                "namespace": "kafka",
                "ownerReferences": [
                    {
                        "apiVersion": "kafka.strimzi.io/v1beta2",
                        "kind": "KafkaNodePool",
                        "name": "pool-a",
                        "controller": True,
                    }
                ],
            },
        }

        def mock_runner(cmd):
            return 0, json.dumps(pvc_json), ""

        facts = inspect_resource_ownership(
            cluster="my-cluster",
            namespace="kafka",
            context="kind-ctx",
            kind="PersistentVolumeClaim",
            name="data-0-my-cluster-kafka-0",
            runner=mock_runner,
        )
        self.assertEqual(len(facts), 1)
        fact = facts[0]
        self.assertEqual(fact["ownership_observation"]["reconciling_controller"], "kafka.strimzi.io/cluster-operator")
        self.assertEqual(fact["ownership_observation"]["owned_live_resource"], "ksre:resource/broker-pvc")
        valid, errs = validate_conditional_fact(fact)
        self.assertTrue(valid, errs)

    def test_ownership_secret_strips_secret_payload_and_uses_jsonpath(self):
        captured_cmd = []
        secret_json = {
            "name": "my-cluster-cluster-ca-cert",
            "data": {"ca.crt": "LS0tLS1..."},
            "stringData": {"token": "secret"},
            "ownerReferences": [
                {
                    "apiVersion": "kafka.strimzi.io/v1beta2",
                    "kind": "Kafka",
                    "name": "my-cluster",
                    "controller": True,
                }
            ],
        }

        def mock_runner(cmd):
            captured_cmd.extend(cmd)
            return 0, json.dumps(secret_json), ""

        facts = inspect_resource_ownership(
            cluster="my-cluster",
            namespace="kafka",
            context="kind-ctx",
            kind="Secret",
            name="my-cluster-cluster-ca-cert",
            runner=mock_runner,
        )
        self.assertIn("jsonpath={.metadata}", " ".join(captured_cmd))
        self.assertEqual(len(facts), 1)
        fact_str = json.dumps(facts[0])
        self.assertNotIn("ca.crt", fact_str)
        self.assertNotIn("LS0tLS1", fact_str)
        self.assertEqual(facts[0]["ownership_observation"]["reconciling_controller"], "kafka.strimzi.io/cluster-operator")
        valid, errs = validate_conditional_fact(facts[0])
        self.assertTrue(valid, errs)

    def test_ownership_kafka_cr_managed_by_argocd(self):
        kafka_json = {
            "kind": "Kafka",
            "apiVersion": "kafka.strimzi.io/v1beta2",
            "metadata": {
                "name": "prod-kafka",
                "namespace": "kafka",
                "ownerReferences": [
                    {
                        "apiVersion": "argoproj.io/v1alpha1",
                        "kind": "Application",
                        "name": "kafka-cluster-app",
                        "controller": True,
                    }
                ],
            },
        }

        def mock_runner(cmd):
            return 0, json.dumps(kafka_json), ""

        facts = inspect_resource_ownership(
            cluster="prod",
            namespace="kafka",
            context="kind-ctx",
            kind="Kafka",
            name="prod-kafka",
            runner=mock_runner,
        )
        self.assertEqual(len(facts), 1)
        self.assertEqual(facts[0]["ownership_observation"]["reconciling_controller"], "argoproj.io/application")
        self.assertEqual(facts[0]["target"]["api_group"], "kafka.strimzi.io")
        valid, errs = validate_conditional_fact(facts[0])
        self.assertTrue(valid, errs)

    def test_ownership_unowned_resource(self):
        pod_json = {
            "kind": "Pod",
            "apiVersion": "v1",
            "metadata": {
                "name": "standalone-pod",
                "namespace": "default",
            },
        }

        def mock_runner(cmd):
            return 0, json.dumps(pod_json), ""

        facts = inspect_resource_ownership(
            cluster="prod",
            namespace="default",
            context="kind-ctx",
            kind="Pod",
            name="standalone-pod",
            runner=mock_runner,
        )
        self.assertEqual(len(facts), 1)
        self.assertNotIn("reconciling_controller", facts[0]["ownership_observation"])
        valid, errs = validate_conditional_fact(facts[0])
        self.assertTrue(valid, errs)

    def test_ownership_missing_kind_or_name_raises(self):
        with self.assertRaises(ValueError):
            inspect_resource_ownership("c", "n", "ctx", kind="", name="obj")
        with self.assertRaises(ValueError):
            inspect_resource_ownership("c", "n", "ctx", kind="Pod", name="  ")

    def test_ownership_scope_error(self):
        with self.assertRaises(CollectorScopeError):
            inspect_resource_ownership("c", "--all-namespaces", "ctx", kind="Pod", name="p")


class TestCollectorRegistryAndHelpers(unittest.TestCase):
    def test_registry_matches_ontology_operational_collectors_yaml(self):
        doc = load_collectors_doc()
        yaml_ids = {c["id"] for c in doc["collectors"]}
        # M9-0: Slice 2 catalogues 9 collectors; the 4 below are implemented in M9-3.
        not_yet = {
            "ksre:collector/inspect-consumer-group-state",
            "ksre:collector/inspect-isr-status",
            "ksre:collector/inspect-cfs-cpu-throttling",
            "ksre:collector/inspect-schema-compatibility",
        }
        self.assertEqual(yaml_ids - not_yet, set(COLLECTORS.keys()))
        self.assertTrue(not_yet <= yaml_ids)

    def test_catalogued_but_unimplemented_collectors_are_refused(self):
        calls = []

        def runner(cmd):
            calls.append(cmd)
            return 0, "{}", ""

        for cid in (
            "ksre:collector/inspect-consumer-group-state",
            "ksre:collector/inspect-isr-status",
            "ksre:collector/inspect-cfs-cpu-throttling",
            "ksre:collector/inspect-schema-compatibility",
        ):
            with self.assertRaises(ValueError):
                collect(cid, "c", "n", "ctx", runner=runner)
        self.assertEqual(calls, [])

    def test_collect_dispatcher(self):
        def mock_runner(cmd):
            return 0, json.dumps({"kind": "List", "items": [
                {"kind": "Pod", "metadata": {"name": "c1-broker-0"}, "status": {"phase": "Running"}}]}), ""

        facts = collect(
            "ksre:collector/inspect-broker-health",
            cluster="c1",
            namespace="k",
            context="ctx",
            runner=mock_runner,
        )
        self.assertEqual(len(facts), 1)

    def test_unknown_collector_id_raises_value_error(self):
        with self.assertRaises(ValueError):
            collect("ksre:collector/unknown-collector", cluster="c", namespace="n", context="ctx")

    def test_redact_sensitive_strings(self):
        text = "password=SuperSecret123 token: bearer-xyz-1234"
        redacted = redact_sensitive_strings(text)
        self.assertNotIn("SuperSecret123", redacted)
        self.assertNotIn("bearer-xyz-1234", redacted)
        self.assertIn("[REDACTED]", redacted)

    def test_sanitize_k8s_json_strips_secret_data(self):
        data = {
            "name": "sec",
            "data": {"password": "secret_data_bytes"},
            "stringData": {"token": "plain_text_token"},
            "env": [{"name": "AUTH_TOKEN", "value": "token: topsecret123"}],
        }
        cleaned = sanitize_k8s_json(data)
        self.assertNotIn("data", cleaned)
        self.assertNotIn("stringData", cleaned)
        self.assertNotIn("topsecret123", json.dumps(cleaned))


class TestCollectorEdgeCasesAndTelemetry(unittest.TestCase):
    def test_pod_phases_and_readiness_states(self):
        pods_json = {
            "kind": "PodList",
            "items": [
                {
                    "metadata": {"name": "c-kafka-0"},
                    "status": {
                        "phase": "CrashLoopBackOff",
                        "containerStatuses": [{"name": "kafka", "ready": False, "restartCount": 15}],
                    },
                },
                {
                    "metadata": {"name": "c-kafka-1"},
                    "status": {
                        "phase": "Pending",
                        "containerStatuses": [],
                    },
                },
            ],
        }

        def mock_runner(cmd):
            return 0, json.dumps(pods_json), ""

        facts = inspect_broker_health("c", "ns", "ctx", runner=mock_runner)
        self.assertEqual(len(facts), 2)
        self.assertIn("15", facts[0]["claim"])
        self.assertIn("ready=False", facts[0]["claim"])
        self.assertIn("Pending", facts[1]["claim"])

    def test_container_statuses_missing(self):
        pod_json = {
            "kind": "Pod",
            "metadata": {"name": "c-kafka-0"},
            "status": {"phase": "Running"},
        }

        def mock_runner(cmd):
            return 0, json.dumps(pod_json), ""

        facts = inspect_broker_health("c", "ns", "ctx", runner=mock_runner)
        self.assertEqual(len(facts), 1)
        valid, errs = validate_conditional_fact(facts[0])
        self.assertTrue(valid, errs)

    def test_custom_secret_name_tls_metadata(self):
        def mock_runner(cmd):
            return 0, json.dumps({"name": "custom-ca-secret", "annotations": {"strimzi.io/ca-issuer": "InternalCA"}}), ""

        facts = inspect_tls_cert_metadata("c", "ns", "ctx", secret_name="custom-ca-secret", runner=mock_runner)
        self.assertEqual(facts[0]["target"]["name"], "custom-ca-secret")
        self.assertIn("InternalCA", facts[0]["claim"])

    def test_custom_app_name_argocd_sync(self):
        def mock_runner(cmd):
            return 0, json.dumps({"spec": {"source": {"repoURL": "https://git.internal"}}, "status": {"sync": {"status": "Synced", "revision": "rev123"}}}), ""

        facts = inspect_argocd_sync_drift("c", "ns", "ctx", app_name="my-custom-app", runner=mock_runner)
        self.assertEqual(len(facts), 1)
        self.assertEqual(facts[0]["evidence_ref"]["ref"], "app/my-custom-app")

    def test_runner_non_zero_exit_error_handling(self):
        # A failed command gives no record from any collector, never a default one (M9-3)
        def failing_runner(cmd):
            return 1, "", "connection to api server failed"

        self.assertEqual(inspect_broker_health("c", "ns", "ctx", runner=failing_runner), [])
        self.assertEqual(inspect_storage_status("c", "ns", "ctx", runner=failing_runner), [])
        self.assertEqual(inspect_tls_cert_metadata("c", "ns", "ctx", runner=failing_runner), [])
        self.assertEqual(inspect_argocd_sync_drift("c", "ns", "ctx", runner=failing_runner), [])
        self.assertEqual(inspect_resource_ownership("c", "ns", "ctx", kind="Pod", name="p", runner=failing_runner), [])

    def test_default_runner_handles_invalid_command(self):
        from kafka_sre_rag.tools.collectors import default_runner
        rc, stdout, stderr = default_runner(["nonexistent_command_12345"])
        self.assertNotEqual(rc, 0)

    def test_all_emitted_facts_strictly_forbid_write_authority(self):
        replies = {  # one object that came back per collector (a collector makes no record without one)
            "pods": {"kind": "List", "items": [{"kind": "Pod", "metadata": {"name": "c-broker-0"}, "status": {}}]},
            "pvc": {"kind": "List", "items": [{"kind": "PersistentVolumeClaim", "metadata": {"name": "data-c-0"}}]},
            "secret": {"name": "c-cluster-ca-cert"},
            "application": {"kind": "Application", "metadata": {"name": "c-apps"},
                            "spec": {"source": {"repoURL": "https://git.example.com/kafka-gitops"}},
                            "status": {"sync": {"status": "Synced", "revision": "0123abcd"}}},
            "pod": {"kind": "Pod", "apiVersion": "v1", "metadata": {"name": "p"}},
        }

        def mock_runner(cmd):
            return 0, json.dumps(replies[cmd[2]]), ""

        all_facts = []
        all_facts.extend(inspect_broker_health("c", "n", "ctx", runner=mock_runner))
        all_facts.extend(inspect_storage_status("c", "n", "ctx", runner=mock_runner))
        all_facts.extend(inspect_tls_cert_metadata("c", "n", "ctx", runner=mock_runner))
        all_facts.extend(inspect_argocd_sync_drift("c", "n", "ctx", runner=mock_runner))
        all_facts.extend(inspect_resource_ownership("c", "n", "ctx", kind="Pod", name="p", runner=mock_runner))

        self.assertGreaterEqual(len(all_facts), 5)
        for f in all_facts:
            self.assertIs(f["grants_write_authority"], False)
            self.assertIsNot(f["grants_write_authority"], True)
            valid, errs = validate_conditional_fact(f)
            self.assertTrue(valid, errs)


class TestKubectlListReplies(unittest.TestCase):
    """M9-3: `kubectl get -l ... -o json` answers with kind "List". A List gives its items, a single object gives
    itself, and an object that did not come back gives no record, never a default one."""

    @staticmethod
    def _runner(reply, rc=0, stderr=""):
        def run(cmd):
            return rc, reply if isinstance(reply, str) else json.dumps(reply), stderr
        return run

    @staticmethod
    def _pod(name, ready=True, restarts=0):
        return {"apiVersion": "v1", "kind": "Pod", "metadata": {"name": name, "namespace": "kafka"},
                "status": {"phase": "Running", "containerStatuses": [{"ready": ready, "restartCount": restarts}]}}

    @staticmethod
    def _pvc(name, size):
        return {"apiVersion": "v1", "kind": "PersistentVolumeClaim", "metadata": {"name": name, "namespace": "kafka"},
                "spec": {"resources": {"requests": {"storage": size}}}}

    def test_empty_list_gives_no_record(self):
        empty = {"apiVersion": "v1", "kind": "List", "items": [], "metadata": {"resourceVersion": ""}}
        self.assertEqual(inspect_broker_health("kafka", "kafka", "ctx", runner=self._runner(empty)), [])
        self.assertEqual(inspect_storage_status("kafka", "kafka", "ctx", runner=self._runner(empty)), [])

    def test_list_of_several_items_gives_one_record_each(self):
        pods = {"apiVersion": "v1", "kind": "List", "items": [
            self._pod("kafka-broker-0"), self._pod("kafka-broker-1", ready=False, restarts=4), self._pod("kafka-broker-2")]}
        facts = inspect_broker_health("kafka", "kafka", "ctx", runner=self._runner(pods))
        self.assertEqual([f["target"]["name"] for f in facts], ["kafka-broker-0", "kafka-broker-1", "kafka-broker-2"])
        self.assertIn("4 container restart(s); ready=False", facts[1]["claim"])
        only = inspect_broker_health("kafka", "kafka", "ctx", broker_id=2, runner=self._runner(pods))
        self.assertEqual([f["target"]["name"] for f in only], ["kafka-broker-2"])

        pvcs = {"apiVersion": "v1", "kind": "List", "items": [
            self._pvc("data-kafka-broker-0", "1Gi"), self._pvc("data-kafka-broker-1", "2Gi")]}
        facts = inspect_storage_status("kafka", "kafka", "ctx", runner=self._runner(pvcs))
        self.assertEqual([f["target"]["name"] for f in facts], ["data-kafka-broker-0", "data-kafka-broker-1"])
        self.assertIn("2Gi", facts[1]["claim"])
        for f in facts:
            valid, errs = validate_conditional_fact(f)
            self.assertTrue(valid, errs)

    def test_list_items_of_another_kind_or_without_a_name_are_not_records(self):
        mixed = {"apiVersion": "v1", "kind": "List", "items": [
            {"kind": "Service", "metadata": {"name": "kafka-bootstrap"}}, {"kind": "Pod", "status": {}},
            self._pod("kafka-broker-0")]}
        facts = inspect_broker_health("kafka", "kafka", "ctx", runner=self._runner(mixed))
        self.assertEqual([f["target"]["name"] for f in facts], ["kafka-broker-0"])

    def test_single_object_gives_one_record(self):
        facts = inspect_broker_health("kafka", "kafka", "ctx", runner=self._runner(self._pod("kafka-broker-1")))
        self.assertEqual([f["target"]["name"] for f in facts], ["kafka-broker-1"])
        facts = inspect_storage_status("kafka", "kafka", "ctx",
                                       runner=self._runner(self._pvc("data-kafka-broker-0", "5Gi")))
        self.assertEqual([f["target"]["name"] for f in facts], ["data-kafka-broker-0"])
        app = {"apiVersion": "argoproj.io/v1alpha1", "kind": "Application", "metadata": {"name": "kafka-topics"},
               "spec": {"source": {"repoURL": "https://git.example.com/kafka-gitops"}},
               "status": {"sync": {"status": "OutOfSync", "revision": "0123456789abcdef"}}}
        facts = inspect_argocd_sync_drift("kafka", "argocd", "ctx", app_name="kafka-topics", runner=self._runner(app))
        self.assertEqual(len(facts), 1)
        self.assertEqual(facts[0]["applies_when"]["sync_state"], "OutOfSync")

    def test_missing_object_gives_no_record(self):
        def not_found(resource):
            return self._runner("", rc=1, stderr=f'Error from server (NotFound): {resource} not found')

        self.assertEqual(inspect_tls_cert_metadata("kafka", "kafka", "ctx", runner=not_found(
            'secrets "kafka-cluster-ca-cert"')), [])
        self.assertEqual(inspect_argocd_sync_drift("kafka", "argocd", "ctx", app_name="kafka-topics", runner=not_found(
            'applications.argoproj.io "kafka-topics"')), [])
        self.assertEqual(inspect_resource_ownership("kafka", "kafka", "ctx", kind="Pod", name="kafka-broker-9",
                                                    runner=not_found('pods "kafka-broker-9"')), [])
        # A selector that matches nothing is not an error for kubectl: rc 0 and an empty List
        empty = {"apiVersion": "v1", "kind": "List", "items": []}
        self.assertEqual(inspect_broker_health("kafka", "kafka", "ctx", broker_id=7, runner=self._runner(empty)), [])
        self.assertEqual(inspect_resource_ownership("kafka", "kafka", "ctx", kind="Pod", name="kafka-broker-9",
                                                    runner=self._runner(empty)), [])

    def test_reply_that_is_not_the_object_asked_for_gives_no_record(self):
        # Grok's review of this fix: TLS, Argo CD and ownership took any JSON object as the object asked for
        empty = {"apiVersion": "v1", "kind": "List", "items": []}
        for reply in (empty, {}):
            with self.subTest(reply=reply):
                self.assertEqual(inspect_tls_cert_metadata("kafka", "kafka", "ctx", runner=self._runner(reply)), [])
                self.assertEqual(inspect_argocd_sync_drift("kafka", "argocd", "ctx", app_name="kafka-topics",
                                                           runner=self._runner(reply)), [])
                self.assertEqual(inspect_resource_ownership("kafka", "kafka", "ctx", kind="Pod", name="kafka-broker-0",
                                                            runner=self._runner(reply)), [])
        self.assertEqual(inspect_tls_cert_metadata("kafka", "kafka", "ctx", runner=self._runner(
            {"name": "kafka-clients-ca-cert"})), [])
        self.assertEqual(inspect_resource_ownership("kafka", "kafka", "ctx", kind="Pod", name="kafka-broker-0",
                                                    runner=self._runner(self._pod("kafka-broker-1"))), [])

    def test_list_of_several_items_takes_the_named_one(self):
        apps = {"apiVersion": "v1", "kind": "List", "items": [
            {"kind": "Application", "metadata": {"name": "other"}, "status": {"sync": {"status": "Synced"}}},
            {"kind": "Application", "metadata": {"name": "kafka-topics"},
             "status": {"sync": {"status": "OutOfSync", "revision": "abcdef0123"}}}]}
        facts = inspect_argocd_sync_drift("kafka", "argocd", "ctx", app_name="kafka-topics", runner=self._runner(apps))
        self.assertEqual(len(facts), 1)
        self.assertIn("app/kafka-topics", facts[0]["evidence_ref"]["ref"])
        self.assertEqual(facts[0]["applies_when"]["sync_state"], "OutOfSync")
        pods = {"apiVersion": "v1", "kind": "List", "items": [self._pod("kafka-broker-1"), self._pod("kafka-broker-0")]}
        facts = inspect_resource_ownership("kafka", "kafka", "ctx", kind="Pod", name="kafka-broker-0",
                                           runner=self._runner(pods))
        self.assertEqual([f["target"]["name"] for f in facts], ["kafka-broker-0"])

    def test_unparsable_or_empty_reply_gives_no_record(self):
        for reply in ("", "   ", "not json", "[1, 2]"):
            with self.subTest(reply=reply):
                self.assertEqual(inspect_broker_health("kafka", "kafka", "ctx", runner=self._runner(reply)), [])
                self.assertEqual(inspect_storage_status("kafka", "kafka", "ctx", runner=self._runner(reply)), [])
                self.assertEqual(inspect_tls_cert_metadata("kafka", "kafka", "ctx", runner=self._runner(reply)), [])
                self.assertEqual(inspect_argocd_sync_drift("kafka", "argocd", "ctx", runner=self._runner(reply)), [])
                self.assertEqual(inspect_resource_ownership("kafka", "kafka", "ctx", kind="Pod", name="p",
                                                            runner=self._runner(reply)), [])


if __name__ == "__main__":
    unittest.main()
