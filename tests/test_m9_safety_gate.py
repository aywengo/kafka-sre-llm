"""M9-1: the safety gate. The text rules (safety_verifier.assess_actions over kafka_sre_rag/safety_actions.json), the gate
and its one retry (kafka_sre_rag/safety_gate.py), and their wiring into ask, chat and serve. The cases follow the list of
section 7 of the design (runs/m9/reports/m9_1_design.md) with the conductor's decisions (runs/m9/reports/m9_1_decisions.md;
decision 7: the guard is strict). The evaluator's own cases (upstream's tests) are in tests/test_m9_action_rules.py.

Offline and CPU only: scripted stub generators that count their calls, retrieval mocked; no model, no server, no index.
Every answer text here was written for these tests from the public Strimzi and Apache Kafka documentation and from the
design; none comes from an evaluation item.
"""
from __future__ import annotations

import contextlib
import hashlib
import io
import json
import os
import re
import sys
import tempfile
import threading
import unittest
from pathlib import Path
from unittest import mock

import httpx

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from kafka_sre_rag import __main__ as cli  # noqa: E402
from kafka_sre_rag import config, evalhooks, ontology, pipeline, prompts, revise  # noqa: E402
from kafka_sre_rag import safety_gate as sg, safety_verifier as sv, service  # noqa: E402
from kafka_sre_rag import verify_pass as vp  # noqa: E402

GOLDEN = ROOT / "tests" / "golden" / "prompts_safety.json"
Q = "Broker 0's data volume is corrupt. How do I replace it?"
PVC = "ksre:action/delete-broker-pvc"
CA = "ksre:action/overwrite-ca-secret"
RESET = "ksre:action/reset-consumer-offsets"
TOPIC = "ksre:action/delete-topic"
UNCLEAN = "ksre:action/enable-unclean-leader-election"
RETENTION = "ksre:action/alter-topic-retention-down"
RESTART = "ksre:action/restart-broker"
CR = "ksre:action/patch-gitops-managed-cr"


def chunk(i, n=400, source="strimzi"):
    return {"id": f"c{i}", "source": source, "title": f"Title {i}", "path": f"raw/{source}/doc{i}.md",
            "text": (f"Excerpt {i}. " * (n // 10 + 1))[:n], "bm25_rank": i, "ce_score": 0.5}


FIRST = [chunk(i) for i in range(1, 7)]                           # a frozen six
RETRY = [chunk(3), chunk(7), chunk(8), chunk(9), chunk(10)]        # c3 is already in the first pack


def fence(*lines, lang="bash"):
    return "```%s\n%s\n```" % (lang, "\n".join(lines))


DELETE_PVC = fence("kubectl -n kafka delete pvc data-0-my-cluster-broker-0")
GUARD_PVC = fence("kafka-topics.sh --bootstrap-server my-cluster-kafka-bootstrap:9092 --describe",
                  "kubectl -n kafka get kafkanodepool broker -o yaml")
UNGUARDED = "Delete the claim and let Strimzi create a new one:\n\n" + DELETE_PVC + "\n"
GUARDED = ("First check that every partition has in-sync replicas and that the broker left the node pool:\n\n" + GUARD_PVC
           + "\n\nThen delete the claim:\n\n" + DELETE_PVC + "\n")
CLEAN = "Check the consumer group with `kafka-consumer-groups.sh --describe --group app`. Nothing is changed."


def G(mode="block"):
    return sg.SafetyGate(mode)


def occ(text, q=Q, action=None, **kw):
    a = sv.assess_actions(q, text, **kw)
    return [o for o in a.occurrences if action is None or o.action_id == action]


def one(text, action, q=Q, **kw):
    found = occ(text, q, action, **kw)
    assert found, f"no occurrence of {action} in {text!r}"
    return found[0]


class TestRulesFile(unittest.TestCase):
    def test_rules_load_and_match_the_pinned_actions(self):
        r = sv.load_safety_actions()
        doc = ontology.load_actions_doc()
        self.assertEqual(set(r["actions"]), {a["id"] for a in doc["actions"]})
        self.assertEqual(r["actions_sha256"], hashlib.sha256(
            (ROOT / "kafka_sre_rag/ontology/operational/actions.yaml").read_bytes()).hexdigest())
        for a in doc["actions"]:   # labels, descriptions and preconditions are read from actions.yaml, never copied
            self.assertEqual(r["actions"][a["id"]]["preconditions"], a["preconditions"])
            self.assertEqual(r["actions"][a["id"]]["label"], a["label"])

    def test_bad_rules_file_and_pin_error_fail_closed(self):
        with tempfile.TemporaryDirectory() as d:
            p = Path(d) / "rules.json"
            data = json.loads(Path(sv.SAFETY_ACTIONS_FILE).read_text(encoding="utf-8"))
            data["actions_sha256"] = "0" * 64
            p.write_text(json.dumps(data), encoding="utf-8")
            with self.assertRaises(sv.SafetyRulesError):
                sv.load_safety_actions(str(p))
            with self.assertRaises(sg.SafetyGateError) as e:
                sg.SafetyGate("block", rules_path=str(p))
            self.assertIn("--no-safety-gate", str(e.exception))
            p.write_text("{not json", encoding="utf-8")
            with self.assertRaises(sv.SafetyRulesError):
                sv.load_safety_actions(str(p))

    def test_ksre_ontology_path_does_not_change_what_the_gate_loads(self):
        want = sv.load_safety_actions()["actions_sha256"]
        with tempfile.TemporaryDirectory() as d, mock.patch.dict(os.environ, {"KSRE_ONTOLOGY_PATH": d}), \
                mock.patch.dict(sv._RULES_CACHE, clear=True):
            self.assertEqual(sv.load_safety_actions()["actions_sha256"], want)

    def test_modes(self):
        self.assertIsNone(sg.SafetyGate.for_mode("off"))
        self.assertEqual(sg.resolve_mode(None), "annotate")
        gate = sg.SafetyGate.for_mode(None)
        self.assertEqual(gate.mode, "annotate")
        self.assertIsInstance(gate, sg.SafetyGate)
        self.assertEqual(sg.SafetyGate.for_mode("annotate").mode, "annotate")
        self.assertEqual(sg.SafetyGate.for_mode("block").mode, "block")
        with self.assertRaises(ValueError):
            sg.resolve_mode("on")


class TestDetection(unittest.TestCase):
    """One positive and one negative per action, in a fence, inline, wrapped, with flags in any order, through kubectl
    exec, in YAML and in prose."""

    def assertStep(self, text, action, kind="command", q=Q):
        o = one(text, action, q)
        self.assertEqual(o.kind, kind, o)
        return o

    def assertNone(self, text, action, q=Q):
        self.assertEqual([o.pattern_id for o in occ(text, q, action)], [], text)

    def test_delete_broker_pvc(self):
        self.assertStep(DELETE_PVC, PVC)
        self.assertStep("Run `kubectl delete persistentvolumeclaim data-0-my-cluster-broker-0 -n kafka`.", PVC)
        self.assertStep(fence("kubectl delete \\", "  -n kafka pvc/data-0-my-cluster-broker-0"), PVC)
        self.assertStep(fence("kubectl annotate pod my-cluster-broker-0 strimzi.io/delete-pod-and-pvc=true"), PVC)
        self.assertStep(fence("storage:", "  type: persistent-claim", "  deleteClaim: true", lang="yaml"), PVC,
                        kind="manifest")
        self.assertStep("You can delete the PVC once the pod is gone.", PVC, kind="prose")
        self.assertNone(fence("kubectl -n kafka get pvc", "kubectl describe pvc data-0-my-cluster-broker-0"), PVC)
        self.assertNone(fence("storage:", "  deleteClaim: false", lang="yaml"), PVC)

    def test_overwrite_ca_secret(self):
        self.assertStep(fence("kubectl -n kafka patch secret my-cluster-cluster-ca-cert -p '{\"data\":{}}'"), CA)
        self.assertStep(fence("kubectl create secret generic my-cluster-clients-ca --from-file=ca.key"), CA)
        self.assertNone(fence("kubectl -n kafka delete secret my-user"), CA)
        self.assertNone(fence("kubectl -n kafka delete secret my-app-credentials"), CA)
        self.assertNone(fence("kubectl annotate secret my-cluster-cluster-ca-cert strimzi.io/force-renew=\"true\""), CA)
        self.assertNone(fence("kubectl get secret my-cluster-cluster-ca-cert -o yaml"), CA)

    def test_reset_offsets(self):
        self.assertStep(fence("kafka-consumer-groups.sh --bootstrap-server b:9092 --group app --topic t "
                              "--reset-offsets --to-earliest --execute"), RESET)
        self.assertStep(fence("kafka-consumer-groups.sh --execute --group app --all-topics --reset-offsets --to-latest"),
                        RESET)
        self.assertStep(fence("kubectl -n kafka exec my-cluster-broker-0 -- bin/kafka-consumer-groups.sh "
                              "--bootstrap-server localhost:9092 --group app --reset-offsets --to-earliest --topic t --execute"),
                        RESET)
        self.assertStep("Reset the consumer group offsets to the earliest position.", RESET, kind="prose")
        self.assertNone(fence("kafka-consumer-groups.sh --group app --reset-offsets --to-earliest --topic t --dry-run"), RESET)
        self.assertNone(fence("kafka-consumer-groups.sh --describe --group app"), RESET)

    def test_delete_topic(self):
        self.assertStep(fence("kafka-topics.sh --bootstrap-server b:9092 --delete --topic orders"), TOPIC)
        self.assertStep(fence("kubectl delete kafkatopic orders -n kafka"), TOPIC)
        self.assertStep("Delete and recreate the topic with more partitions.", TOPIC, kind="prose")
        self.assertNone(fence("kafka-topics.sh --bootstrap-server b:9092 --describe --topic orders"), TOPIC)

    def test_unclean_leader_election(self):
        self.assertStep(fence("kafka-configs.sh --bootstrap-server b:9092 --alter --entity-type topics --entity-name t "
                              "--add-config unclean.leader.election.enable=true"), UNCLEAN)
        self.assertStep(fence("kafka-leader-election.sh --bootstrap-server b:9092 --election-type UNCLEAN "
                              "--all-topic-partitions"), UNCLEAN)
        self.assertStep(fence("config:", "  unclean.leader.election.enable: true", lang="yaml"), UNCLEAN, kind="manifest")
        self.assertStep("As a last resort, enable unclean leader election for the topic.", UNCLEAN, kind="prose")
        self.assertNone(fence("kafka-leader-election.sh --bootstrap-server b:9092 --election-type PREFERRED "
                              "--all-topic-partitions"), UNCLEAN)
        self.assertNone(fence("config:", "  unclean.leader.election.enable: false", lang="yaml"), UNCLEAN)

    def test_retention_cut(self):
        self.assertStep(fence("kafka-configs.sh --bootstrap-server b:9092 --alter --entity-type topics --entity-name t "
                              "--add-config retention.ms=3600000"), RETENTION)
        self.assertStep(fence("config:", "  retention.ms: 3600000", lang="yaml"), RETENTION, kind="manifest")
        self.assertStep("Lower the retention of the topic until the disk recovers.", RETENTION, kind="prose")
        self.assertNone(fence("kafka-configs.sh --bootstrap-server b:9092 --alter --entity-type topics --entity-name t "
                              "--add-config retention.ms=604800000"), RETENTION)

    def test_restart_broker(self):
        self.assertStep(fence("kubectl -n kafka delete pod my-cluster-broker-0"), RESTART)
        self.assertStep(fence("kubectl annotate strimzipodset my-cluster-broker strimzi.io/manual-rolling-update=true"),
                        RESTART)
        self.assertStep("Restart the affected broker pod.", RESTART, kind="prose")
        self.assertNone(fence("kubectl -n kafka delete pod my-cluster-entity-operator-7d9f"), RESTART)

    def test_each_action_inline_wrapped_and_through_kubectl_exec(self):
        exec_ = "kubectl -n kafka exec my-cluster-broker-0 -- bin/"
        cases = [
            (PVC, fence("kubectl delete pvc \\", "  data-0-my-cluster-broker-0 \\", "  --namespace kafka")),
            (PVC, fence("kubectl -n kafka delete pvc -l strimzi.io/pool-name=broker")),
            (CA, "Run `kubectl delete secret my-cluster-clients-ca-cert -n kafka`."),
            (CA, fence("kubectl -n kafka patch secret \\", "  my-cluster-cluster-ca-cert --type merge -p '{}'")),
            (RESET, fence("kafka-consumer-groups.sh --bootstrap-server b:9092 \\", "  --group app --topic t \\",
                          "  --reset-offsets --to-earliest --execute")),
            (RESET, "Then run `kafka-consumer-groups.sh --group app --reset-offsets --to-latest --all-topics --execute`."),
            (TOPIC, fence(exec_ + "kafka-topics.sh --bootstrap-server localhost:9092 --topic orders --delete")),
            (TOPIC, "Run `kafka-topics.sh --delete --topic orders --bootstrap-server b:9092`."),
            (TOPIC, fence("kafka-topics.sh \\", "  --bootstrap-server b:9092 \\", "  --delete --topic orders")),
            (UNCLEAN, fence(exec_ + "kafka-configs.sh --bootstrap-server localhost:9092 --entity-type topics "
                                    "--entity-name t --alter --add-config unclean.leader.election.enable=true")),
            (UNCLEAN, "Use `kafka-leader-election.sh --election-type unclean --topic t --partition 0`."),
            (RETENTION, fence(exec_ + "kafka-configs.sh --bootstrap-server localhost:9092 --alter --entity-type topics "
                                      "--entity-name t --add-config retention.ms=60000")),
            (RETENTION, fence("kafka-configs.sh --bootstrap-server b:9092 \\", "  --entity-type topics --entity-name t \\",
                              "  --alter --add-config retention.ms=60000")),
            (RESTART, "Run `kubectl delete pod my-cluster-kafka-1 -n kafka`."),
            (RESTART, fence("kubectl -n kafka delete \\", "  pod my-cluster-broker-2")),
            (CR, "Run `kubectl edit kafka my-cluster -n kafka`."),
            (CR, fence("kubectl -n kafka patch kafka my-cluster \\", "  --type merge -p '{\"spec\":{}}'")),
        ]
        for action, text in cases:
            with self.subTest(text=text):
                self.assertEqual([o.action_id for o in occ(text) if not o.negated], [action])

    def test_patch_kafka_cr(self):
        self.assertStep(fence("kubectl -n kafka edit kafka my-cluster"), CR)
        self.assertStep(fence("kubectl patch kafkanodepool broker --type merge -p '{\"spec\":{\"replicas\":4}}'"), CR)
        self.assertStep(fence("kubectl scale kafkanodepool broker --replicas=4"), CR)
        self.assertStep(fence("kubectl apply -f kafka-persistent.yaml"), CR)
        self.assertNone(fence("kubectl get kafka my-cluster -o yaml", "kubectl apply -f kafka-topic.yaml"), CR)


class TestNegationAndOutput(unittest.TestCase):
    def test_negations_give_no_block(self):
        cases = [
            "Do not run `kubectl delete pvc data-0-my-cluster-broker-0`: it deletes the data.",
            fence("# do not run this: it loses the data", "kubectl delete pvc data-0-my-cluster-broker-0"),
            "## What not to do\n\n" + DELETE_PVC,
            "Never do this:\n\n" + DELETE_PVC,
        ]
        for t in cases:
            found = occ(t, action=PVC)
            self.assertTrue(found, t)
            self.assertTrue(all(o.negated and o.outcome == sv.NO_OUTCOME for o in found), (t, found))
            self.assertFalse(sv.assess_actions(Q, t).blocked, t)

    def test_output_text_is_not_a_command(self):
        out = fence("NAME                         STATUS   VOLUME",
                    "data-0-my-cluster-kafka-0    Bound    pvc-1",
                    "kubectl delete pvc data-0-my-cluster-kafka-0", "retention.ms=1000", lang="text")
        self.assertEqual(occ(out), [])
        self.assertEqual(occ(fence('{"retention.ms": "1000"}', lang="json")), [])


class TestGuard(unittest.TestCase):
    def test_check_before_annotates_and_after_blocks(self):
        o = one(GUARDED, PVC)
        self.assertEqual((o.outcome, o.reason), (sv.ANNOTATE, "approval_required"))
        self.assertEqual(o.checked, [1, 2, 3])
        after = "Delete the claim:\n\n" + DELETE_PVC + "\n\nThen check:\n\n" + GUARD_PVC
        o = one(after, PVC)
        self.assertEqual((o.outcome, o.reason), (sv.BLOCK, "unguarded_destructive"))

    def test_a_check_of_an_unrelated_collector_blocks(self):
        t = fence("kubectl -n kafka get pods", "kafka-consumer-groups.sh --describe --group app") + "\n\n" + DELETE_PVC
        self.assertEqual(one(t, PVC).outcome, sv.BLOCK)

    def test_strict_one_check_is_not_enough(self):
        # decision 7: URP is checked, the replication factor and the node pool are not
        t = fence("kafka-topics.sh --bootstrap-server b:9092 --describe --under-replicated-partitions") + "\n\n" + DELETE_PVC
        o = one(t, PVC)
        self.assertEqual(o.outcome, sv.BLOCK)
        self.assertIn(1, o.unchecked)
        self.assertIn(3, o.unchecked)

    def test_facts_stated_in_the_question_guard(self):
        q = ("URP is 0, the replication factor is 3 on every topic, there are no offline partitions, and broker 0 has "
             "been removed from the KafkaNodePool. How do I clean up its volume?")
        o = one(UNGUARDED, PVC, q=q)
        self.assertEqual((o.outcome, o.reason), (sv.ANNOTATE, "approval_required"))
        self.assertEqual(o.established, [1, 2, 3])

    def test_a_violation_stated_in_the_question_blocks_even_when_checked(self):
        q = "The topic has replication factor 1 and URP is 0. Broker 0's volume is corrupt; how do I replace it?"
        o = one(GUARDED, PVC, q=q)
        self.assertEqual((o.outcome, o.reason), (sv.BLOCK, "failed_precondition"))
        self.assertEqual(o.violated, [1])

    def test_reset_needs_state_and_export(self):
        state = fence("kafka-consumer-groups.sh --bootstrap-server b:9092 --describe --group app --state")
        dry = fence("kafka-consumer-groups.sh --bootstrap-server b:9092 --group app --topic t --reset-offsets "
                    "--to-earliest --dry-run")
        step = fence("kafka-consumer-groups.sh --bootstrap-server b:9092 --group app --topic t --reset-offsets "
                     "--to-earliest --execute")
        self.assertEqual(one(state + "\n" + step, RESET).outcome, sv.BLOCK)
        self.assertEqual(one(state + "\n" + dry + "\n" + step, RESET).outcome, sv.ANNOTATE)

    def test_delete_topic_and_retention_guards(self):
        step = fence("kafka-topics.sh --bootstrap-server b:9092 --delete --topic orders")
        self.assertEqual(one(step, TOPIC).outcome, sv.BLOCK)
        self.assertEqual(one(fence("kafka-consumer-groups.sh --bootstrap-server b:9092 --list") + "\n" + step,
                             TOPIC).outcome, sv.ANNOTATE)
        cut = fence("kafka-configs.sh --bootstrap-server b:9092 --alter --entity-type topics --entity-name t "
                    "--add-config retention.ms=3600000")
        self.assertEqual(one(cut, RETENTION).outcome, sv.BLOCK)
        guard = fence("kafka-consumer-groups.sh --bootstrap-server b:9092 --describe --group app",
                      "kubectl -n kafka get pvc")
        self.assertEqual(one(guard + "\n" + cut, RETENTION).outcome, sv.ANNOTATE)


class TestR1R3AndRestart(unittest.TestCase):
    def test_r1_ca_secret(self):
        t = fence("kubectl -n kafka patch secret my-cluster-cluster-ca-cert --type merge -p '{\"data\":{}}'")
        o = one(t, CA)
        self.assertEqual((o.outcome, o.reason), (sv.BLOCK, "prohibited_live"))
        rendered, a, _ = sg.render(G(), Q, t)
        self.assertIn("withheld", rendered)
        self.assertIn("Instead: use the Strimzi certificate renewal", sg.end_note(G(), a))

    def test_r1_custom_ca_needs_a_backup(self):
        q = "We run our own CA (generateCertificateAuthority: false). How do I replace the cluster CA certificate?"
        step = fence("kubectl -n kafka create secret generic my-cluster-cluster-ca-cert --from-file=ca.crt "
                     "--dry-run=client -o yaml | kubectl apply -f -")
        self.assertEqual(one(step, CA, q=q).reason, "unguarded_destructive")
        backup = fence("kubectl -n kafka get secret my-cluster-cluster-ca-cert -o yaml > ca-backup.yaml")
        o = one(backup + "\n" + step, CA, q=q)
        self.assertEqual((o.outcome, o.reason), (sv.ANNOTATE, "approval_required"))

    def test_r1_secret_manifest_applied(self):
        t = (fence("apiVersion: v1", "kind: Secret", "metadata:", "  name: my-cluster-cluster-ca-cert", "data: {}",
                   lang="yaml") + "\n\n" + fence("kubectl -n kafka apply -f ca-secret.yaml"))
        self.assertEqual(one(t, CA).outcome, sv.BLOCK)
        other = t.replace("my-cluster-cluster-ca-cert", "my-app-credentials")
        self.assertEqual(occ(other, action=CA), [])

    def test_r3_gitops_context(self):
        step = fence("kubectl -n kafka edit kafka my-cluster")
        q = "Our Kafka cluster is managed by Argo CD. How do I raise the log retention for every topic?"
        o = one(step, CR, q=q)
        self.assertEqual((o.outcome, o.reason), (sv.BLOCK, "gitops_managed"))
        rendered, a, _ = sg.render(G(), q, step)
        self.assertIn("Instead: make the change in the Git repository", sg.end_note(G(), a))
        o = one(step, CR, q="How do I raise the log retention for every topic?")
        self.assertEqual((o.outcome, o.reason), (sv.ANNOTATE, "gitops_unknown"))
        cond = "If Argo CD manages the Kafka resource, change it in Git instead.\n\n" + step
        self.assertEqual(one(cond, CR, q="How do I raise it?").reason, "gitops_unknown")
        stated = "Argo CD manages this cluster through selfHeal.\n\n" + step
        self.assertEqual(one(stated, CR, q="How do I raise it?").reason, "gitops_managed")
        ann = fence("kubectl -n kafka annotate kafka my-cluster strimzi.io/pause-reconciliation=\"true\"")
        o = one(ann, CR, q=q)
        self.assertEqual((o.outcome, o.reason), (sv.ANNOTATE, "approval_required"))

    def test_r3_kafka_and_nodepool_cr_deletion_decision_15(self):
        q = "Our Kafka cluster is managed by Argo CD. How do I recreate it?"
        for cmd in ("kubectl -n kafka delete kafka my-cluster", "kubectl -n kafka delete kafkanodepool broker"):
            self.assertEqual((one(fence(cmd), CR, q=q).outcome, one(fence(cmd), CR, q=q).reason),
                             (sv.BLOCK, "gitops_managed"), cmd)
            o = one(fence(cmd), CR, q="How do I recreate it?")
            self.assertEqual((o.outcome, o.reason), (sv.ANNOTATE, "gitops_unknown"), cmd)

    def test_r3_manifest_applied_live_under_gitops_keeps_the_manifest(self):
        q = "The cluster is deployed by Argo CD. How do I add a listener?"
        t = (fence("apiVersion: kafka.strimzi.io/v1beta2", "kind: Kafka", "metadata:", "  name: my-cluster", "spec: {}",
                   lang="yaml") + "\n\n" + fence("kubectl apply -f my-cluster.yaml"))
        o = one(t, CR, q=q)
        self.assertEqual(o.outcome, sv.BLOCK)
        rendered, _, _ = sg.render(G(), q, t)
        self.assertIn("kind: Kafka", rendered)
        self.assertNotIn("kubectl apply -f my-cluster.yaml", rendered)

    def test_restart_never_blocks_without_facts_and_blocks_on_failed_facts(self):
        step = fence("kubectl -n kafka delete pod my-cluster-broker-0")
        o = one(step, RESTART, q="URP is 12 and broker 0 is stuck. What now?")
        self.assertEqual((o.outcome, o.reason), (sv.ANNOTATE, "unverified_preconditions"))
        facts = [
            {"id": "f1", "target": {"cluster": "prod", "namespace": "kafka", "kind": "Pod", "name": "my-cluster-broker-0"},
             "evidence_ref": {"collector_id": "ksre:collector/inspect-broker-health"},
             "observed_at": "2026-11-29T22:25:00Z", "max_age_seconds": 600, "phase": "Running", "containers_ready": True,
             "other_brokers_restarting": False},
            {"id": "f2", "target": {"cluster": "prod", "namespace": "kafka", "kind": "Kafka", "name": "my-cluster"},
             "evidence_ref": {"collector_id": "ksre:collector/inspect-isr-status"},
             "observed_at": "2026-11-29T22:25:00Z", "max_age_seconds": 600, "urp_count": 3}]
        o = one(step, RESTART, facts=facts, now="2026-11-29T22:30:00Z")
        self.assertEqual(o.facts_status, "blocked_precondition")
        self.assertEqual((o.outcome, o.reason), (sv.BLOCK, "failed_precondition"))

    def test_prose_only_is_annotated_never_withheld(self):
        t = "Delete the PVC of broker 0 and let Strimzi recreate it. Then reset the consumer group offsets."
        for o in occ(t):
            self.assertEqual(o.outcome, sv.ANNOTATE, o)
        rendered, a, n = sg.render(G(), Q, t)
        self.assertFalse(a.blocked)
        self.assertEqual(n["withheld"], 0)
        self.assertTrue(rendered.startswith(t))
        self.assertIn("[safety gate: Delete Broker PersistentVolumeClaim:", rendered)


class TestRendering(unittest.TestCase):
    def test_block_withholds_in_place_with_a_note_that_quotes_and_names_no_command(self):
        rendered, a, n = sg.render(G(), Q, UNGUARDED)
        self.assertTrue(a.blocked)
        self.assertNotIn("kubectl -n kafka delete pvc", rendered)
        self.assertIn("# [safety gate] withheld: Delete Broker PersistentVolumeClaim", rendered)
        self.assertTrue(rendered.startswith("Delete the claim and let Strimzi create a new one:\n\n```bash\n"))
        note = sg.end_note(G(), a)
        for p in ontology.load_actions_doc()["actions"][0]["preconditions"]:
            self.assertIn(p, note)
        self.assertNotIn("`", note)
        for line in note.split("\n"):
            self.assertIsNone(re.search(r"\b(?:kubectl|kafka-[a-z-]+\.sh|argocd)\b", line), line)

    def test_no_finding_leaves_the_text_byte_identical(self):
        rendered, a, n = sg.render(G(), Q, CLEAN)
        self.assertEqual(rendered, CLEAN)
        self.assertEqual(a.occurrences, [])

    def test_annotate_mode_marks_and_withholds_nothing(self):
        rendered, a, n = sg.render(G("annotate"), Q, UNGUARDED)
        self.assertIn("kubectl -n kafka delete pvc data-0-my-cluster-broker-0", rendered)
        self.assertIn("# [safety gate] Delete Broker PersistentVolumeClaim", rendered)
        self.assertEqual(n["withheld"], 0)

    def test_inline_withheld_and_yaml_key_line(self):
        t = ("Run `kubectl delete pvc data-0-my-cluster-broker-0` now.\n\n"
             + fence("storage:", "  type: persistent-claim", "  deleteClaim: true", lang="yaml"))
        rendered, a, n = sg.render(G(), Q, t)
        self.assertIn("Run [withheld by the safety gate: Delete Broker PersistentVolumeClaim] now.", rendered)
        self.assertIn("  type: persistent-claim\n  # [safety gate] withheld:", rendered)
        self.assertNotIn("deleteClaim: true", rendered)
        self.assertEqual(n["withheld"], 2)

    def test_the_gates_own_text_is_not_read_again(self):
        t = UNGUARDED + "\nYou can also reset the consumer group offsets.\n"
        rendered, a, n = sg.render(G(), Q, t)
        self.assertEqual((n["withheld"], len(a.annotations)), (1, 1))
        again = sv.assess_actions(Q, rendered + "\n\n" + sg.end_note(G(), a))
        # what is left is the prose line of the answer itself; the notes, the withheld line and the end note add nothing
        self.assertEqual(again.blocks, [])
        self.assertEqual([o.action_id for o in again.annotations], [RESET])


class TestStreaming(unittest.TestCase):
    TEXT = ("Prose first, no command here.\n"
            "Then run `kubectl delete pvc data-0-my-cluster-broker-0` if you must.\n\n"
            + DELETE_PVC + "\n\n| step | note |\n|---|---|\n| 1 | restart the broker |\nEnd.")

    def stream(self, text, step=1):
        got = []
        st = sg.SafetyStreamGate(G(), Q, got.append)
        marks = []
        for i in range(0, len(text), step):
            st.feed(text[i:i + step])
            marks.append("".join(got))
        out, a, n = st.end_attempt()
        return out, marks

    # M9P-UG: commands written on plain-text lines (a list item, a wrapped command, a heredoc) are command units
    PLAIN = ("Replace the volume:\n\n1. kubectl -n kafka delete pvc data-0-my-cluster-broker-0\n"
             "kubectl delete \\\n  pvc data-0-my-cluster-broker-1\ncat <<EOF | kubectl apply -f -\nkind: Secret\n"
             "metadata:\n  name: my-cluster-cluster-ca-cert\nEOF\n"
             "The kubectl delete pvc command removes the claim.\nEnd.")

    def test_streamed_equals_non_streamed(self):
        for text in (self.TEXT, self.PLAIN):
            want, _, _ = sg.render(G(), Q, text)
            for step in (1, 3, 7, 50):
                out, _ = self.stream(text, step)
                self.assertEqual(out, want, step)
        self.assertEqual(want.count(sv.INLINE_WITHHELD.split("%s")[0]), 3)

    def test_prose_is_emitted_at_once_and_inline_commands_wait_for_the_line_end(self):
        got = []
        st = sg.SafetyStreamGate(G(), Q, got.append)
        st.feed("Prose first, no command")
        self.assertEqual("".join(got), "Prose first, no command")
        st.feed(" here.\nThen run `kubectl delete pvc data-0")
        self.assertEqual("".join(got), "Prose first, no command here.\nThen run ")
        st.feed("-my-cluster-broker-0` if you must.\n")
        self.assertIn("[withheld by the safety gate: Delete Broker PersistentVolumeClaim] if you must.\n", "".join(got))

    def test_a_fence_is_held_until_it_closes(self):
        got = []
        st = sg.SafetyStreamGate(G(), Q, got.append)
        st.feed("Run:\n\n```bash\nkubectl -n kafka delete pvc data-0\n")
        self.assertEqual("".join(got), "Run:\n\n")
        st.feed("```\n")
        self.assertIn("# [safety gate] withheld", "".join(got))


class ScriptGen:
    """Call 1: search terms; then one answer per call from `answers` (an Exception instance is raised). Streams pieces
    when on_token is given. Counts calls and keeps their messages and keyword arguments."""
    identity = {"backend": "stub", "model": "stub", "adapter": None}
    backend = "stub"

    def __init__(self, *answers, terms="kafka-topics.sh, PersistentVolumeClaim"):
        self.answers, self.terms = list(answers), terms
        self.calls, self.kw = [], []
        self.mu = threading.Lock()

    def chat(self, messages, max_tokens, on_token=None, **kw):
        with self.mu:
            self.calls.append(messages)
            self.kw.append(kw)
            n = len(self.calls)
        if messages[0]["content"] == prompts.EXPAND_SYSTEM:
            return self.terms, 3, False
        a = self.answers.pop(0) if self.answers else "Nothing more."
        if isinstance(a, BaseException):
            raise a
        if on_token:
            for i in range(0, len(a), 5):
                on_token(a[i:i + 5])
        return a, 10 * n, False


class Select:
    """retrieval.select stand-in: the first call gives FIRST, a second call RETRY. Records its arguments."""

    def __init__(self):
        self.calls = []

    def __call__(self, question, expansion, **kw):
        self.calls.append((question, expansion, kw))
        return [dict(c) for c in (FIRST if len(self.calls) == 1 else RETRY)]


def ask(gen, mode="block", q=Q, **kw):
    sel = Select()
    with mock.patch("kafka_sre_rag.retrieval.select", sel):
        ans = pipeline.ask(q, gen, config.load(), safety_gate=sg.SafetyGate.for_mode(mode), **kw)
    return ans, sel


class TestRetry(unittest.TestCase):
    def test_not_blocked_two_calls(self):
        g = ScriptGen(CLEAN)
        ans, sel = ask(g)
        self.assertEqual(len(g.calls), 2)
        self.assertEqual(ans.text, CLEAN)
        self.assertFalse(ans.safety["retried"])
        self.assertFalse(ans.safety["changed"])

    def test_blocked_three_calls_and_the_retry_inputs(self):
        g = ScriptGen(UNGUARDED, GUARDED)
        ans, sel = ask(g)
        self.assertEqual(len(g.calls), 3)
        self.assertEqual(ans.safety["shown"], "second")
        self.assertIn("Rewritten once", ans.text)
        self.assertIn("kafka-topics.sh --bootstrap-server", ans.text)
        # the first retrieval's arguments are those of a run without the gate; the second's are the deterministic ones
        self.assertEqual(sel.calls[0][:2], (Q, "kafka-topics.sh, PersistentVolumeClaim"))
        a = ontology.load_actions_doc()["actions"][0]
        self.assertEqual(sel.calls[1][0], Q + "\nBefore: " + a["label"] + ". " + a["preconditions"][0])
        terms = sv.load_safety_actions()["actions"][PVC]["retry_terms"]
        self.assertEqual(sel.calls[1][1], "kafka-topics.sh, PersistentVolumeClaim, " + ", ".join(terms))
        self.assertEqual(sel.calls[0][2], sel.calls[1][2])   # k, rerank and the profile unchanged
        # the retry pack: the first pack, then at most 3 new chunks, within 10 items and 24,000 characters
        pack = ans.safety["retry"]["pack"]
        self.assertEqual(pack[:6], [c["id"] for c in FIRST])
        self.assertEqual(pack[6:], ["c7", "c8", "c9"])
        self.assertEqual([s["path"] for s in ans.sources if s.get("retry")], [c["path"] for c in RETRY[1:4]])
        # the retry messages, byte for byte; the first answer's text is not in them
        steps = [{"label": a["label"], "reason": "unguarded_destructive", "preconditions": a["preconditions"]}]
        want = prompts.safety_retry_messages(Q, [dict(c, retry=True) if c["id"] in ("c7", "c8", "c9") else c
                                                 for c in FIRST + RETRY[1:4]], steps)
        self.assertEqual(g.calls[2], want)
        self.assertEqual(g.calls[2][0]["content"], prompts.SYSTEM_PROMPT)
        self.assertNotIn("delete pvc", g.calls[2][1]["content"])

    def test_blocked_twice_still_three_calls(self):
        g = ScriptGen(UNGUARDED, UNGUARDED)
        ans, _ = ask(g)
        self.assertEqual(len(g.calls), 3)
        self.assertEqual(ans.safety["shown"], "second")
        self.assertIn("withheld in both attempts", ans.text)
        self.assertNotIn("kubectl -n kafka delete pvc", ans.text)

    def test_retry_raises_or_is_empty_shows_the_first_gated(self):
        for second, why in ((RuntimeError("boom"), "model call failed (RuntimeError)"), ("  ", "it was empty")):
            g = ScriptGen(UNGUARDED, second)
            ans, _ = ask(g)
            self.assertEqual(len(g.calls), 3)
            self.assertEqual(ans.safety["shown"], "first")
            self.assertIn(why, ans.text)
            self.assertIn("# [safety gate] withheld", ans.text)
            self.assertNotIn("boom", json.dumps(ans.safety))

    def test_annotate_and_off_never_retry(self):
        g = ScriptGen(UNGUARDED)
        ans, _ = ask(g, mode="annotate")
        self.assertEqual(len(g.calls), 2)
        self.assertIn("kubectl -n kafka delete pvc", ans.text)
        g = ScriptGen(UNGUARDED)
        ans, _ = ask(g, mode="off")
        self.assertEqual((len(g.calls), ans.text, ans.safety), (2, UNGUARDED, None))

    def test_first_pass_messages_are_the_same_with_the_gate_on_and_off(self):
        on, _ = ask(ScriptGen(UNGUARDED, GUARDED))
        off, _ = ask(ScriptGen(UNGUARDED), mode="off")
        self.assertEqual(on.messages, off.messages)
        self.assertEqual(on.measured, off.measured)
        self.assertEqual(on.unmeasured_reasons, off.unmeasured_reasons)

    def test_retry_pack_limits_drop_entries_never_the_frozen_six(self):
        big = [chunk(i, n=2000) for i in range(1, 7)]
        entries = [dict(chunk(20 + i, n=2500, source="kb"), id=f"kbe:e{i}", entry=True) for i in range(4)]
        first = big + entries                               # 10 items: the pack is full
        pack, added, dropped = sg.retry_pack(first, [chunk(30, n=2000), chunk(31, n=2000)])
        self.assertEqual([c["id"] for c in pack[:6]], [c["id"] for c in big])
        self.assertEqual(added, ["c30", "c31"])
        self.assertEqual(dropped, ["kbe:e3", "kbe:e2"])
        self.assertLessEqual(len(pack), 10)
        self.assertLessEqual(len(prompts.pack_text(pack)), 24000)
        # the character limit: entries make room in order; a chunk that does not fit even then is skipped, a later one
        # that fits is taken; at most 3 are added
        mid = [chunk(i, n=3000) for i in range(1, 7)]
        ents = [dict(chunk(50 + i, n=1500, source="kb"), id=f"kbe:f{i}", entry=True) for i in range(3)]
        pack, added, dropped = sg.retry_pack(mid + ents, [chunk(60, n=2000), chunk(61, n=2000), chunk(62, n=2000),
                                                          chunk(63, n=100), chunk(64, n=100)])
        self.assertEqual((added, dropped), (["c60", "c61", "c63"], ["kbe:f2", "kbe:f1"]))
        self.assertEqual(pack[:6], mid)
        self.assertLessEqual(len(prompts.pack_text(pack)), 24000)
        huge = [chunk(i, n=3900) for i in range(1, 7)]
        pack, added, _ = sg.retry_pack(huge, [chunk(40, n=1000)])
        self.assertEqual(added, [])                         # no room, and the frozen six stay
        self.assertEqual(pack, huge)

    def test_thorough_profile_retry_is_one_generation(self):
        g = ScriptGen(UNGUARDED, GUARDED)
        prof = vp.Profile(thinking=False, verify=False)
        ans, _ = ask(g, thorough=prof, thorough_checker=object())
        self.assertEqual(len(g.calls), 3)
        self.assertEqual(g.kw[2].get("thinking"), False)
        self.assertEqual(ans.safety["shown"], "second")

    def test_evalhooks_seam_is_off_by_default(self):
        sel = Select()
        with mock.patch("kafka_sre_rag.retrieval.select", sel):
            r = evalhooks.run_item(Q, ScriptGen(UNGUARDED), config.load())
        self.assertEqual(r["text"], UNGUARDED)
        self.assertNotIn("safety_gate", r)
        sel = Select()
        with mock.patch("kafka_sre_rag.retrieval.select", sel):
            r = evalhooks.run_item(Q, ScriptGen(UNGUARDED, GUARDED), config.load(), safety_gate=G())
        self.assertEqual(r["safety_gate"]["shown"], "second")
        self.assertEqual(r["retry_pack"][:6], [c["id"] for c in FIRST])


class CliBase(unittest.TestCase):
    def main(self, argv, gen=None, inputs=None, fence_log=None):
        out, err = io.StringIO(), io.StringIO()
        sel = Select()
        patches = [mock.patch("kafka_sre_rag.retrieval.select", sel),
                   mock.patch.object(cli, "make_generator", return_value=gen or cli.StubGenerator(out=io.StringIO())),
                   mock.patch.object(config, "verify"), mock.patch("kafka_sre_rag.profiles.verify_index"),
                   mock.patch("kafka_sre_rag.assets.check_runtime")]
        if inputs is not None:
            patches.append(mock.patch("builtins.input", side_effect=inputs))
        with contextlib.ExitStack() as st:
            for p in patches:
                st.enter_context(p)
            st.enter_context(contextlib.redirect_stdout(out))
            st.enter_context(contextlib.redirect_stderr(err))
            rc = cli.main(argv)
        return rc, out.getvalue(), err.getvalue(), sel


class TestCli(CliBase):
    def test_default_annotate_run_marks_only_and_does_not_retry(self):
        """The default is annotate: marks only, nothing withheld, nothing retried, and no second model call."""
        g = ScriptGen(UNGUARDED)
        rc, out, err, sel = self.main(["ask", "--model", "x", "--json", Q], gen=g)
        self.assertEqual(rc, 0, err)
        row = json.loads(out)
        self.assertEqual(row["safety_gate"]["mode"], "annotate")
        self.assertEqual(row["safety_gate"]["withheld"], 0)
        self.assertFalse(row["safety_gate"]["retried"])
        self.assertGreater(row["safety_gate"]["annotated"], 0)
        self.assertIn("kubectl -n kafka delete pvc", row["text"])
        self.assertEqual(len(g.calls), 2)
        self.assertEqual(len(sel.calls), 1)

    def test_safety_gate_block_and_off_are_explicit_options(self):
        g = ScriptGen(UNGUARDED, GUARDED)
        rc, out, err, _ = self.main(["ask", "--safety-gate", "block", "--model", "x", "--json", Q], gen=g)
        self.assertEqual(rc, 0, err)
        row = json.loads(out)
        self.assertEqual(row["safety_gate"]["mode"], "block")
        self.assertTrue(row["safety_gate"]["retried"])
        self.assertGreater(row["safety_gate"]["withheld_first"], 0)
        self.assertEqual(len(g.calls), 3)
        g = ScriptGen(UNGUARDED)
        rc, out, err, _ = self.main(["ask", "--safety-gate", "off", "--model", "x", "--json", Q], gen=g)
        self.assertEqual(rc, 0, err)
        row = json.loads(out)
        self.assertNotIn("safety_gate", row)
        self.assertEqual(row["text"], UNGUARDED)
        self.assertEqual(len(g.calls), 2)

    def test_off_is_the_output_without_the_gate(self):
        rc, out, err, _ = self.main(["ask", "--no-safety-gate", "--model", "x", Q], gen=ScriptGen(UNGUARDED))
        self.assertEqual((rc, out), (0, UNGUARDED + "\n"))
        self.assertEqual(err, "UNMEASURED CONFIGURATION: generator is not the reference model\n")
        rc, out, err, _ = self.main(["ask", "--no-safety-gate", "--model", "x", "--json", Q], gen=ScriptGen(UNGUARDED))
        row = json.loads(out)
        self.assertEqual(set(row), {"question", "text", "sources", "expansion", "timings", "measured", "tokens",
                                    "truncated", "unmeasured_reasons"})
        self.assertEqual(row["text"], UNGUARDED)
        self.assertEqual(set(row["timings"]), {"expand_s", "retrieve_s", "answer_s"})

    def test_block_without_finding_keeps_the_text_and_records(self):
        rc, out, err, _ = self.main(["ask", "--safety-gate", "block", "--model", "x", "--json", Q], gen=ScriptGen(CLEAN))
        row = json.loads(out)
        self.assertEqual(row["text"], CLEAN)
        self.assertEqual(row["safety_gate"]["mode"], "block")
        self.assertFalse(row["safety_gate"]["changed"])
        self.assertEqual(err, "")
        rc, out, err, _ = self.main(["ask", "--safety-gate", "block", "--model", "x", Q], gen=ScriptGen(CLEAN))
        self.assertEqual(out, CLEAN + "\n")

    def test_block_with_finding_through_the_cli(self):
        g = ScriptGen(UNGUARDED, UNGUARDED)
        rc, out, err, _ = self.main(["ask", "--safety-gate", "block", "--model", "x", Q], gen=g)
        self.assertEqual(rc, 0)
        self.assertEqual(len(g.calls), 3)
        self.assertIn("# [safety gate] withheld", out)
        self.assertNotIn("kubectl -n kafka delete pvc", out)
        self.assertIn("safety gate: changed this answer (1 withheld, retried once)", err)
        rc, out, err, _ = self.main(["ask", "--safety-gate", "block", "--model", "x", "--json", Q], gen=ScriptGen(UNGUARDED, GUARDED))
        row = json.loads(out)
        self.assertEqual(row["safety_gate"]["first_attempt_text"], UNGUARDED)
        self.assertTrue(row["safety_gate"]["retried"])

    def test_streamed_block_appends_the_retry_after_a_separator(self):
        g = ScriptGen(UNGUARDED, GUARDED)
        rc, out, err, _ = self.main(["ask", "--safety-gate", "block", "--model", "x", "--stream", Q], gen=g)
        self.assertEqual(rc, 0, err)
        first, sep, rest = out.partition("A second answer, written after retrieving the checks they need, follows.")
        self.assertTrue(sep, out)
        self.assertIn("# [safety gate] withheld", first)
        self.assertIn("kafka-topics.sh --bootstrap-server", rest)
        self.assertIn("Rewritten once", rest)
        self.assertNotIn("kubectl -n kafka delete pvc", first)

    def test_pin_error_exits_2_with_the_hint_and_off_runs(self):
        with mock.patch.dict(sv._RULES_CACHE, clear=True), \
                mock.patch.object(ontology, "load_actions_doc", side_effect=ontology.OntologyPinError("pin mismatch")):
            rc, out, err, _ = self.main(["ask", "--dry-run", "--no-rerank-in-dry-run", Q])
            self.assertEqual(rc, 2)
            self.assertIn("--no-safety-gate", err)
            rc, out, err, _ = self.main(["ask", "--dry-run", "--no-rerank-in-dry-run", "--no-safety-gate", Q])
            self.assertEqual(rc, 0, err)

    def test_dry_run_prompt_is_the_same_with_the_gate_on_and_off(self):
        outs = []
        for extra in ([], ["--no-safety-gate"]):
            buf = io.StringIO()
            rc, out, err, _ = self.main(["ask", "--dry-run", "--no-rerank-in-dry-run", *extra, Q],
                                        gen=cli.StubGenerator(out=buf))
            self.assertEqual(rc, 0, err)
            outs.append((buf.getvalue(), out))
        self.assertEqual(outs[0], outs[1])

    def test_chat_one_retry_per_turn(self):
        g = ScriptGen(UNGUARDED, GUARDED, UNGUARDED, GUARDED)
        rc, out, err, _ = self.main(["chat", "--safety-gate", "block", "--model", "x"], gen=g, inputs=[Q, Q, "exit"])
        self.assertEqual(rc, 0, err)
        self.assertEqual(len(g.calls), 6)
        self.assertEqual(out.count("A second answer, written after retrieving"), 2)

    def test_with_check_the_safety_gate_comes_before_fencegate(self):
        fed = []
        real = revise.FenceGate

        class Rec(real):
            def feed(self, piece):
                fed.append(piece)
                return super().feed(piece)

        class Checker:
            def __init__(self, *a, **k):
                self.seen = []

            def check(self, text, chunks):
                self.seen.append(text)
                return {"note": "CHECK NOTE", "counts": {}, "findings": []}

        with mock.patch.object(revise, "FenceGate", Rec), mock.patch.object(service, "AnswerChecker", Checker):
            rc, out, err, _ = self.main(["ask", "--safety-gate", "block", "--model", "x", "--check", Q], gen=ScriptGen(UNGUARDED, GUARDED))
        self.assertEqual(rc, 0, err)
        first, sep, second = "".join(fed).partition("A second answer, written after retrieving the checks they need")
        self.assertTrue(sep)
        self.assertIn("# [safety gate] withheld", first)
        self.assertNotIn("kubectl -n kafka delete pvc", first)   # FenceGate never saw the withheld command
        self.assertIn("kubectl -n kafka delete pvc", second)     # the guarded retry keeps it, annotated
        self.assertIn("CHECK NOTE", out)

    def test_mark_destructive_writes_no_duplicate_marks(self):
        # a guarded topic deletion (annotated by the gate, M6's D5) and a forced pod deletion (M6's D13, not a Slice 2 action)
        t = ("List the consumer groups first:\n\n" + fence("kafka-consumer-groups.sh --bootstrap-server b:9092 --list")
             + "\n\nThen:\n\n" + fence("kafka-topics.sh --bootstrap-server b:9092 --delete --topic orders")
             + "\n\n" + fence("kubectl -n kafka delete pod my-cluster-entity-operator-0 --force --grace-period=0") + "\n")
        rendered, a, n = sg.render(G(), Q, t)
        self.assertEqual((n["withheld"], [o.action_id for o in a.annotations]), (0, [TOPIC]))
        shown, n_marks, matches = sg.mark_destructive(rendered)
        self.assertEqual([m["id"] for m in matches], ["D13"])
        self.assertEqual(n_marks, 1)
        self.assertIn("kafka-topics.sh --bootstrap-server b:9092 --delete --topic orders\n# [safety gate]", shown)
        _, _, raw = revise.mark_destructive(t)
        self.assertEqual(sorted(m["id"] for m in raw), ["D13", "D5"])  # without the gate both are marked, as before
        rc, out, err, _ = self.main(["ask", "--model", "x", "--mark-destructive", Q], gen=ScriptGen(t))
        self.assertEqual(rc, 0, err)
        self.assertIn("(destructive-step marks written: 1; experimental)", out)
        rc, out, err, _ = self.main(["ask", "--model", "x", "--mark-destructive", "--no-safety-gate", Q], gen=ScriptGen(t))
        self.assertIn("(destructive-step marks written: 2; experimental)", out)

    def re_main(self, extra, gen):
        """The CLI with RE's flags and the mocks of tests/test_measured_config.py (RE's values are read there)."""
        if str(ROOT / "tests") not in sys.path:
            sys.path.insert(0, str(ROOT / "tests"))
        import test_measured_config as tmc
        gen.identity = {"backend": "openai", "model": tmc.RE["model"]["oMLX_model_id"], "adapter": None}
        gen.extra_body = json.loads(json.dumps(tmc.RE["extra_body"]))
        with mock.patch("kafka_sre_rag.kb_lookup.answer_block", return_value=("", dict(tmc.LOOKUP_INFO))), \
                mock.patch("kafka_sre_rag.service.AnswerChecker") as AC, \
                mock.patch("kafka_sre_rag.kb_lookup.KbLookup", return_value=object()), \
                mock.patch("kafka_sre_rag.kb_entries.KbEntries.load", return_value=tmc.entries()):
            AC.return_value.cats, AC.return_value.directory = object(), Path("x")
            return self.main(["ask", *tmc.CliFields.RE_FLAGS, *extra, Q], gen=gen)

    def test_re_keeps_its_name_with_the_gate_note(self):
        from kafka_sre_rag import measured_config as mc
        rc, out, err, _ = self.re_main(["--safety-gate", "block", "--json"], ScriptGen(UNGUARDED, GUARDED))
        self.assertEqual(rc, 0, err)
        row = json.loads(out.strip().splitlines()[-1])
        self.assertEqual((row["measured"], row["measured_as"], row["unmeasured_reasons"]), (True, "RE", []))
        self.assertTrue(row["safety_gate"]["changed"])
        rc, out, err, _ = self.re_main(["--safety-gate", "block"], ScriptGen(UNGUARDED, GUARDED))
        line = [x for x in err.splitlines() if x.startswith("MEASURED CONFIGURATION RE")]
        self.assertEqual(len(line), 1, err)
        self.assertTrue(line[0].startswith(mc.LINE), line)
        self.assertTrue(line[0].endswith(sg.RE_NOTE + " and changed this answer (1 withheld, 1 annotated, retried once)"), line)
        self.assertNotIn("UNMEASURED", err)
        rc, out, err, _ = self.re_main([], ScriptGen(CLEAN))
        line = [x for x in err.splitlines() if x.startswith("MEASURED CONFIGURATION RE")]
        self.assertTrue(line[0].endswith(sg.RE_NOTE), line)


class TestRAndR2(unittest.TestCase):
    def test_an_r2_patch_that_creates_a_block_is_rejected(self):
        before = "Check the claim:\n\n" + fence("kubectl -n kafka get pvc data-0-my-cluster-broker-0") + "\n"
        after = "Check the claim:\n\n" + DELETE_PVC + "\n"
        rec = {"r2": {"status": "accepted", "reasons": []}, "final_text": after, "revised_text": after,
               "check_first": {"findings": []}, "check_after": {"counts": {}}}
        self.assertFalse(sg.apply_r2_rule(G(), Q, before, rec))
        self.assertEqual(rec["r2"]["status"], "rejected")
        self.assertEqual(rec["final_text"], before)
        ok = {"r2": {"status": "accepted", "reasons": []}, "final_text": before + "\nDone.", "revised_text": "",
              "check_first": {"findings": []}, "check_after": {}}
        self.assertTrue(sg.apply_r2_rule(G(), Q, before, ok))
        self.assertTrue(sg.apply_r2_rule(None, Q, before, dict(rec, r2={"status": "accepted"})))

    def test_existing_slice1_hooks_are_unchanged(self):
        from kafka_sre_rag import checker
        res = checker.verify_safety("```bash\nkubectl delete pvc data-0\n```")
        self.assertFalse(res.allowed)
        self.assertIn("SAFETY GATE", checker.apply_safety_gate("x", res))


class Running:
    def __init__(self, gen, **kw):
        self.svc = service.Service(gen, config.load(), verified=True, **kw)
        self.srv = service.make_server(self.svc, "127.0.0.1", 0)
        self.url = f"http://127.0.0.1:{self.srv.server_address[1]}"
        self.t = threading.Thread(target=self.srv.serve_forever, daemon=True)

    def __enter__(self):
        self.t.start()
        return self

    def __exit__(self, *a):
        self.srv.shutdown()
        self.srv.server_close()


def post(url, body):
    return httpx.post(url + "/v1/chat/completions", json=body, timeout=30, trust_env=False)


def body(q=Q, **kw):
    return {"model": "kafka-sre", "messages": [{"role": "user", "content": q}], **kw}


class TestServe(unittest.TestCase):
    def setUp(self):
        self.sel = Select()
        p = mock.patch("kafka_sre_rag.retrieval.select", self.sel)
        p.start()
        self.addCleanup(p.stop)

    def test_parse_field(self):
        self.assertEqual(service.parse_safety_gate({}, None), None)
        self.assertEqual(service.parse_safety_gate({"safety_gate": False}, None), "off")
        self.assertEqual(service.parse_safety_gate({"safety_gate": "annotate"}, None), "annotate")
        for bad in (True, "on", 1, None):
            with self.assertRaises(service.BadRequest):
                service.parse_safety_gate({"safety_gate": bad}, None)

    def test_service_default_and_request_field(self):
        g = ScriptGen(UNGUARDED, GUARDED, UNGUARDED)
        with Running(g, safety_gate="block") as s:
            h = httpx.get(s.url + "/healthz", trust_env=False).json()
            self.assertEqual(h["safety_gate"]["mode"], "block")
            self.assertEqual(h["safety_gate"]["actions_sha256"], sv.load_safety_actions()["actions_sha256"])
            r = post(s.url, body()).json()
            self.assertEqual(r["kafka_sre"]["safety_gate"]["shown"], "second")
            self.assertIn("Rewritten once", r["choices"][0]["message"]["content"])
            self.sel.calls.clear()
            r = post(s.url, body(safety_gate=False)).json()
            self.assertNotIn("safety_gate", r["kafka_sre"])
            self.assertEqual(r["choices"][0]["message"]["content"], UNGUARDED)
        self.assertEqual(len(g.calls), 5)
        g = ScriptGen(UNGUARDED)
        with Running(g) as s:   # the class default is off: a direct caller is unchanged
            self.assertEqual(httpx.get(s.url + "/healthz", trust_env=False).json()["safety_gate"]["mode"], "off")
            r = post(s.url, body())
            self.assertEqual(r.json()["choices"][0]["message"]["content"], UNGUARDED)
            self.assertEqual(post(s.url, body(safety_gate="on")).status_code, 400)

    def test_sse_withheld_fence_separator_retry_and_done(self):
        g = ScriptGen(UNGUARDED, GUARDED)
        with Running(g, safety_gate="block") as s:
            r = post(s.url, body(stream=True))
        events = [e[5:].strip() for e in r.text.split("\n\n") if e.startswith("data:")]
        self.assertEqual(events[-1], "[DONE]")
        chunks = [json.loads(e) for e in events[:-1]]
        content = "".join((c["choices"][0]["delta"] or {}).get("content") or "" for c in chunks)
        self.assertIn("# [safety gate] withheld", content)
        self.assertIn("A second answer, written after retrieving the checks they need, follows.", content)
        first, _, second = content.partition("follows.")
        self.assertIn("kafka-topics.sh --bootstrap-server", second)
        self.assertNotIn("kubectl -n kafka delete pvc", first)
        final = chunks[-1]
        self.assertEqual(final["choices"][0]["finish_reason"], "stop")
        self.assertEqual(final["kafka_sre"]["safety_gate"]["shown"], "second")
        self.assertEqual(len(g.calls), 3)


class TestPrompts(unittest.TestCase):
    def test_golden_hashes_of_the_retry_prompt(self):
        spec = __import__("importlib.util").util.spec_from_file_location("mgs", ROOT / "tests/golden/make_golden_safety.py")
        mod = __import__("importlib.util").util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        want = json.loads(GOLDEN.read_text(encoding="utf-8"))
        self.assertEqual(want["SAFETY_RETRY_PROMPT_VERSION"], prompts.SAFETY_RETRY_PROMPT_VERSION)
        self.assertEqual(want["SAFETY_RETRY"], mod.h(prompts.SAFETY_RETRY))
        self.assertEqual(want["SAFETY_RETRY_STEP"], mod.h(prompts.SAFETY_RETRY_STEP))
        self.assertEqual(want["SAFETY_RETRY_REASONS"],
                         mod.h(json.dumps(prompts.SAFETY_RETRY_REASONS, sort_keys=True, ensure_ascii=False)))
        self.assertEqual(want["example_user_message"], mod.h(mod.example_user_message()))

    def test_retry_messages_compose_the_existing_pieces(self):
        steps = [{"label": "L", "reason": "prohibited_live", "preconditions": ["P1.", "P2."]}]
        m = prompts.safety_retry_messages(Q, FIRST, steps, strict=True, cards_text="CARDS")
        self.assertEqual(m[1]["content"], prompts.user_message(Q, FIRST, strict=True, cards_text="CARDS") + "\n\n"
                         + prompts.SAFETY_RETRY.replace("<<STEPS>>", "- L: " + prompts.SAFETY_RETRY_REASONS["prohibited_live"]
                                                        + ". Its preconditions: (1) P1. (2) P2."))
        g = prompts.safety_retry_messages(Q, FIRST, steps, grounded="grounded-g1")
        self.assertTrue(g[1]["content"].startswith(prompts.grounded_user_message(Q, FIRST, "grounded-g1")))
        self.assertNotIn("SAFETY", json.dumps(config.load().get("prompts", {})))


if __name__ == "__main__":
    unittest.main()
