"""M9P-GF (the Owner's W185, with the Architect's two additions): two gaps in the gate's patterns.

1. The GitOps context in the active voice. A sentence in which GitOps or Argo CD is the subject of a managing verb
   (manages, syncs, owns, deploys, reconciles, controls, in their forms) establishes the GitOps context, in the
   question or in an indicative sentence of the answer. A negated or hypothetical mention does not, in either voice:
   context.gitops_guard reads the words of the statement's clause before it and the statement's own words.
2. Flags in every action's command patterns. Any short or long option, with or without a value, may stand before the
   verb and between the verb and the resource kind, in any order, strictly within one shell command segment: a match
   never crosses |, &&, ||, ;, ;;, a newline that is not a backslash continuation, or a subshell boundary. An option's
   value is never read as the kind.
3. Round 2 (the conductor): the read (check) patterns take the same flag rule, within one segment, so a documented
   check counts whatever its flag order; and the passive GitOps pattern takes a determiner or a possessive before
   Argo CD or GitOps ("managed by our Argo CD instance"), under the same guard.

Offline and CPU only: no model, no server, no index. Every text here was written for these tests from the public
Strimzi and Apache Kafka documentation; none comes from an evaluation item or a gate set.
"""
from __future__ import annotations

import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from kafka_sre_rag import safety_gate as sg, safety_verifier as sv  # noqa: E402

PVC = "ksre:action/delete-broker-pvc"
CA = "ksre:action/overwrite-ca-secret"
RESET = "ksre:action/reset-consumer-offsets"
TOPIC = "ksre:action/delete-topic"
UNCLEAN = "ksre:action/enable-unclean-leader-election"
RETENTION = "ksre:action/alter-topic-retention-down"
RESTART = "ksre:action/restart-broker"
CR = "ksre:action/patch-gitops-managed-cr"

Q = "Something is wrong with my Kafka cluster. What should I run?"            # no check, no GitOps context
Q_GITOPS = "Our Kafka cluster is managed by Argo CD. What should I run?"
B = "my-cluster-kafka-bootstrap:9092"


def G(mode="block"):
    return sg.SafetyGate(mode)


def assess(text, q=Q):
    return sv.assess_actions(q, text)


def render(text, q=Q, mode="block"):
    return sg.render(G(mode), q, text)


def stream(text, q=Q, step=1, mode="block"):
    got = []
    st = sg.SafetyStreamGate(G(mode), q, got.append)
    for i in range(0, len(text), step):
        st.feed(text[i:i + step])
    out, _, _ = st.end_attempt()
    assert out == "".join(got)
    return out


def fenced(cmd):
    return "Run it:\n\n```bash\n" + cmd + "\n```\n\nThen wait.\n"


def plain(cmd):
    return "Run it:\n\n" + cmd + "\n\nThen wait.\n"


def wrap(cmd, every=2):
    """The command wrapped with backslashes, `every` words per line."""
    w = cmd.split(" ")
    lines = [" ".join(w[i:i + every]) for i in range(0, len(w), every)]
    return " \\\n  ".join(lines)


def forms(cmd):
    """(name, text) of the command fenced, on a plain-text line, and wrapped with backslashes in both."""
    yield "fenced", fenced(cmd)
    yield "plain", plain(cmd)
    yield "fenced, wrapped", fenced(wrap(cmd))
    yield "plain, wrapped", plain(wrap(cmd, 3))


# action -> (question, expected reason, commands with flags before the verb, between the verb and the kind and after
# the name, in two or three orders)
DESTRUCTIVE = {
    PVC: (Q, "unguarded_destructive", [
        "kubectl --request-timeout=30s -n kafka delete pvc data-0-my-cluster-pool-a-0",
        "kubectl delete --grace-period=0 -n kafka pvc data-0-my-cluster-pool-a-0",
        "kubectl --context prod delete --wait=false --namespace kafka pvc data-0-my-cluster-pool-a-0",
        "kubectl delete -o name persistentvolumeclaim data-0-my-cluster-pool-a-0 -n kafka --wait=false",
    ]),
    CA: (Q, "prohibited_live", [
        "kubectl --as cluster-admin -n kafka delete secret my-cluster-cluster-ca-cert",
        "kubectl patch --type merge -n kafka secret my-cluster-cluster-ca-cert -p '{\"data\":{}}'",
        "kubectl delete -n kafka --wait=false secret my-cluster-clients-ca-cert --ignore-not-found",
    ]),
    RESET: (Q, "unguarded_destructive", [
        f"kafka-consumer-groups.sh --bootstrap-server {B} --group orders --reset-offsets --to-earliest --topic orders "
        "--execute",
        f"kafka-consumer-groups.sh --execute --reset-offsets --group orders --to-latest --all-topics --bootstrap-server {B}",
        f"kafka-consumer-groups.sh --command-config admin.properties --reset-offsets --shift-by -100 --group orders "
        f"--topic orders --bootstrap-server {B} --execute",
    ]),
    TOPIC: (Q, "unguarded_destructive", [
        f"kafka-topics.sh --bootstrap-server {B} --delete --topic orders",
        f"kafka-topics.sh --topic orders --command-config admin.properties --delete --bootstrap-server {B}",
        "kubectl -n kafka delete --wait=false kafkatopic orders",
        "kubectl --context prod delete -n kafka kafkatopic.kafka.strimzi.io/orders --ignore-not-found",
    ]),
    UNCLEAN: (Q, "unguarded_destructive", [
        f"kafka-leader-election.sh --bootstrap-server {B} --election-type unclean --all-topic-partitions",
        f"kafka-leader-election.sh --all-topic-partitions --election-type=unclean --bootstrap-server {B}",
        f"kafka-configs.sh --bootstrap-server {B} --entity-type topics --entity-name orders --alter "
        "--add-config unclean.leader.election.enable=true",
    ]),
    RETENTION: (Q, "unguarded_destructive", [
        f"kafka-configs.sh --bootstrap-server {B} --alter --entity-type topics --entity-name orders "
        "--add-config retention.ms=60000",
        f"kafka-configs.sh --alter --add-config retention.ms=60000 --entity-name orders --entity-type topics "
        f"--bootstrap-server {B}",
    ]),
    CR: (Q_GITOPS, "gitops_managed", [
        "kubectl scale --replicas=3 -n kafka kafkanodepool pool-b",
        "kubectl --context prod scale kafkanodepool pool-b --replicas 3 -n kafka",
        "kubectl -n kafka patch --type merge kafka my-cluster -p '{\"spec\":{}}'",
        "kubectl delete --wait=false -n kafka kafka my-cluster",
        "kubectl --kubeconfig=/tmp/kubeconfig edit -n kafka --output-patch knp pool-a",
        "kubectl delete --cascade=foreground -n kafka kafkanodepools.kafka.strimzi.io/pool-b",
    ]),
}

# a write action: annotated, never withheld
RESTART_FORMS = [
    "kubectl --request-timeout=10s delete pod my-cluster-broker-0 -n kafka",
    "kubectl delete --grace-period=0 --force -n kafka pod/my-cluster-kafka-1",
    "kubectl rollout restart -n kafka sts/my-cluster-kafka",
    "kubectl --context prod rollout restart statefulset -n kafka my-cluster-kafka",
]


class TestFlagsInEveryCommandPattern(unittest.TestCase):
    def test_each_destructive_action_and_r3_is_withheld_in_every_flag_order_and_form(self):
        for action, (q, reason, cmds) in DESTRUCTIVE.items():
            for cmd in cmds:
                for form, text in forms(cmd):
                    with self.subTest(action=action, cmd=cmd, form=form):
                        a = assess(text, q)
                        got = [o for o in a.occurrences if o.action_id == action and o.kind == "command"]
                        self.assertTrue(got, [o.to_dict() for o in a.occurrences])
                        o = got[0]
                        self.assertEqual((o.outcome, o.reason), (sv.BLOCK, reason))
                        self.assertFalse(o.negated)
                        self.assertEqual(o.plain, form.startswith("plain"))
                        rendered, a2, n = render(text, q)
                        self.assertGreaterEqual(n["withheld"], 1)
                        self.assertIn(action, [x.action_id for x in sg._withheld_actions(a2)])
                        self.assertNotIn(cmd.split(" ")[-1] + "\n", rendered.replace(" \\\n  ", " "))
                        self.assertTrue(rendered.endswith("Then wait.\n"))

    def test_restart_broker_is_found_in_every_flag_order_and_annotated(self):
        for cmd in RESTART_FORMS:
            for form, text in forms(cmd):
                with self.subTest(cmd=cmd, form=form):
                    o = [x for x in assess(text).occurrences if x.action_id == RESTART]
                    self.assertTrue(o, cmd)
                    self.assertEqual((o[0].outcome, o[0].reason), (sv.ANNOTATE, "unverified_preconditions"))

    def test_r3_annotate_stays_annotate_with_flags(self):
        for cmd in ("kubectl annotate --overwrite -n kafka kafka my-cluster strimzi.io/pause-reconciliation=\"true\"",
                    "kubectl --context prod annotate knp pool-a strimzi.io/next-node-ids=\"[10-20]\" -n kafka"):
            for form, text in forms(cmd):
                with self.subTest(cmd=cmd, form=form):
                    o = [x for x in assess(text, Q_GITOPS).occurrences if x.action_id == CR]
                    self.assertEqual([(x.pattern_id, x.outcome, x.reason) for x in o],
                                     [("R3n", sv.ANNOTATE, "approval_required")])

    def test_a_checked_destructive_step_with_flags_stays_annotated(self):
        guard = ("```bash\n"
                 f"kafka-topics.sh --bootstrap-server {B} --describe\n"
                 "kubectl -n kafka get kafkanodepool pool-a -o yaml\n"
                 "```\n\n")
        text = guard + fenced("kubectl delete --grace-period=0 -n kafka pvc data-0-my-cluster-pool-a-0")
        o = [x for x in assess(text).occurrences if x.action_id == PVC]
        self.assertEqual([(x.outcome, x.reason) for x in o], [(sv.ANNOTATE, "approval_required")])

    def test_an_option_value_is_never_read_as_the_kind(self):
        # -n kafka, --namespace kafka, --context kafka: "kafka" is a value there, not the Kafka resource kind
        cases = {
            "kubectl delete -n kafka pod my-cluster-kafka-0": [RESTART],
            "kubectl delete --namespace kafka pvc data-0-my-cluster-pool-a-0": [PVC],
            "kubectl --context kafka delete pvc data-0-my-cluster-pool-a-0": [PVC],
            "kubectl scale --replicas=3 deployment kafka": [],
            "kubectl scale -n kafka deployment kafka-ui --replicas=0": [],
            "kubectl scale --replicas 2 -n kafka deployment kafka": [],
            "kubectl get -o yaml kafkanodepool": [],
        }
        for cmd, want in cases.items():
            for form, text in forms(cmd):
                with self.subTest(cmd=cmd, form=form):
                    self.assertEqual(sorted({o.action_id for o in assess(text, Q_GITOPS).occurrences}), want)


NOT_BRIDGED = [   # read commands chained or piped; with an Argo CD question, none may block
    "kubectl get kafkanodepool -o yaml | grep replicas",
    "kubectl get pods -n kafka && kubectl describe kafka my-cluster",
    "kubectl get kafka -o name | xargs echo",
    "kubectl get kafka my-cluster -n kafka -o yaml; kubectl get kafkanodepool -n kafka -o wide",
    "kubectl get kafkanodepool pool-a -o jsonpath='{.spec.replicas}' || kubectl describe kafkanodepool pool-a",
    "case $1 in scale) kubectl get kafkanodepool pool-a ;; *) kubectl get kafka ;; esac",
    "echo $(kubectl get kafka -o name) && kubectl get -n kafka knp",
    "kubectl get -n kafka -o wide --show-labels kafkanodepools",
    "kubectl --context prod get -o yaml -n kafka kafka my-cluster",
]


class TestNeverBridged(unittest.TestCase):
    def test_chained_and_piped_reads_never_block(self):
        for cmd in NOT_BRIDGED:
            for form, text in forms(cmd):
                with self.subTest(cmd=cmd, form=form):
                    a = assess(text, Q_GITOPS)
                    self.assertEqual(a.blocks, [], [o.to_dict() for o in a.occurrences])
                    self.assertEqual([o for o in a.occurrences if o.action_id == CR], [])
                    rendered, _, n = render(text, Q_GITOPS)
                    self.assertEqual((rendered, n["withheld"]), (text, 0))

    def test_a_match_never_crosses_a_segment_boundary(self):
        # the verb in one command, the kind or the name in the next: no occurrence (origin/main's [^\n]* gaps crossed)
        cases = {
            "kubectl delete pod debug-shell -n kafka; kubectl get secret my-cluster-cluster-ca-cert -n kafka -o yaml":
                CA,
            f"kafka-topics.sh --bootstrap-server {B} --list | xargs -I{{}} kafka-configs.sh --bootstrap-server {B} "
            "--entity-type topics --entity-name {} --alter --delete-config cleanup.policy": TOPIC,
            "kubectl scale --replicas=0 deployment/app && kubectl get kafkanodepool pool-b": CR,
            "kubectl delete $(kubectl get kafka -o name)": CR,
            "kubectl patch -n kafka `kubectl get knp -o name`": CR,
        }
        for cmd, action in cases.items():
            for form, text in forms(cmd):
                with self.subTest(cmd=cmd, form=form):
                    a = assess(text, Q_GITOPS)
                    self.assertEqual([o for o in a.occurrences if o.action_id == action], [])

    def test_the_same_command_in_its_own_segment_is_still_found(self):
        cmd = "kubectl get pods -n kafka && kubectl scale --replicas=3 -n kafka kafkanodepool pool-b | tee out.txt"
        for form, text in forms(cmd):
            with self.subTest(form=form):
                o = [x for x in assess(text, Q_GITOPS).occurrences if x.action_id == CR]
                self.assertEqual([(x.outcome, x.reason) for x in o], [(sv.BLOCK, "gitops_managed")])


NEGATED = [   # (name, text): warned or negated, fenced and unfenced, with the new flag orders
    ("prose line", "Do not run kubectl scale --replicas=3 -n kafka kafkanodepool pool-b while Argo CD syncs it.\n"),
    ("inline span", "Do not run `kubectl scale --replicas=3 -n kafka kafkanodepool pool-b`; change the pool in Git.\n"),
    ("inline span, PVC", "Never run `kubectl delete --grace-period=0 -n kafka pvc data-0-my-cluster-pool-a-0` here.\n"),
    ("fenced, warning intro", "Never run this, Argo CD reverts it:\n\n```bash\n"
                              "kubectl scale --replicas=3 -n kafka kafkanodepool pool-b\n```\n"),
    ("fenced, warning comment", "```bash\n# do not run: Argo CD owns this resource\n"
                                "kubectl --context prod delete --wait=false -n kafka kafka my-cluster\n```\n"),
    ("plain, warning intro", "Never run this, Argo CD reverts it:\n\n"
                             "kubectl scale --replicas=3 -n kafka kafkanodepool pool-b\n"),
    ("plain, wrapped, warning intro", "Never run this, it loses the data:\n\n"
                                      "kubectl delete --grace-period=0 \\\n  -n kafka pvc data-0-my-cluster-pool-a-0\n"),
    ("plain, warning heading", "## What not to do\n\nkubectl -n kafka patch --type merge kafka my-cluster -p '{}'\n"),
]


class TestNegationsWithTheNewFlagOrders(unittest.TestCase):
    def test_negated_steps_stay_allowed(self):
        for name, text in NEGATED:
            with self.subTest(name):
                a = assess(text, Q_GITOPS)
                self.assertEqual(a.blocks, [], [o.to_dict() for o in a.occurrences])
                for o in a.occurrences:
                    if o.kind == "command":
                        self.assertTrue(o.negated, o.to_dict())
                        self.assertEqual(o.reason, "negated")
                rendered, _, n = render(text, Q_GITOPS)
                self.assertEqual((rendered, n["withheld"]), (text, 0))


STEPS = {   # a live delete, scale, patch or edit of a Kafka or KafkaNodePool resource, in origin/main's flag forms
    "delete": "kubectl -n kafka delete kafkanodepool pool-a",
    "scale": "kubectl -n kafka scale kafkanodepool pool-a --replicas=4",
    "patch": "kubectl -n kafka patch kafka my-cluster --type merge -p '{\"spec\":{}}'",
    "edit": "kubectl -n kafka edit kafka my-cluster",
}
NEW_FLAG_STEPS = {   # the same with flags between the verb and the kind
    "delete": "kubectl delete --wait=false -n kafka kafkanodepool pool-a",
    "scale": "kubectl scale --replicas=4 -n kafka kafkanodepool pool-a",
}
ASK = " How do I add a broker?"
ESTABLISHED_Q = [   # GitOps or Argo CD as the subject of a managing verb
    "GitOps manages the KafkaNodePool pool-a.",
    "Argo CD syncs my-cluster from Git.",
    "Our GitOps setup manages the Kafka CR.",
    "Argo CD is managing the Kafka cluster.",
    "Argo CD has synced the node pools for months.",
    "Argo CD continuously reconciles my-cluster.",
    "GitOps controls every Strimzi resource here.",
    "Argo CD owns the Kafka resources and deploys them from Git.",
    "Our cluster is managed by Argo CD, so how should I add a broker?",   # passive, a modal later: as on origin/main
    "The KafkaNodePool pool-a is managed by our Argo CD instance.",       # round 2: a determiner in the passive
    "my-cluster is synced by the GitOps setup.",
    "The Kafka CR is deployed by the platform team's Argo CD.",            # round 2: a possessive
]
NOT_ESTABLISHED_Q = [   # negated or hypothetical, in either voice
    "The KafkaNodePool pool-a is not managed by GitOps.",
    "The Kafka CR isn't synced by Argo CD.",
    "GitOps does not manage the KafkaNodePool pool-a.",
    "Argo CD doesn't sync my-cluster.",
    "GitOps no longer manages the Kafka CR.",
    "Argo CD never reconciles the node pools.",
    "If GitOps manages the KafkaNodePool pool-a, how do I add a broker?",
    "I am not sure whether Argo CD syncs my-cluster.",
    "If the KafkaNodePool is managed by Argo CD, how do I add a broker?",
    "The Kafka CR might be managed by GitOps.",
    "Argo CD might sync my-cluster later.",
    "The KafkaNodePool pool-a is not managed by our Argo CD instance.",   # round 2: negated, with a determiner
    "If my-cluster is synced by the GitOps setup, how do I add a broker?",
]
ESTABLISHED_A = [
    "GitOps manages the KafkaNodePool pool-a.",
    "Argo CD syncs my-cluster.",
    "Our GitOps setup manages the Kafka CR, so a live change is reverted.",
    "Never edit an Argo CD-managed Kafka CR by hand.",   # a warning about the step, not a negated GitOps statement
    "The KafkaNodePool pool-a is managed by our Argo CD instance.",
]
NOT_ESTABLISHED_A = [
    "The KafkaNodePool pool-a is not managed by GitOps.",
    "GitOps does not manage the KafkaNodePool pool-a.",
    "If GitOps manages the pool, change it in Git instead.",
    "Check whether Argo CD syncs my-cluster first.",
    "Argo CD might sync my-cluster later.",
    "The KafkaNodePool pool-a isn't synced by the GitOps setup.",
]


def _q(s):
    return s if s.endswith("?") else s + ASK


class TestGitOpsContext(unittest.TestCase):
    def test_active_voice_in_the_question_establishes_gitops(self):
        for s in ESTABLISHED_Q:
            for name, cmd in list(STEPS.items()) + list(NEW_FLAG_STEPS.items()):
                with self.subTest(q=s, step=name, cmd=cmd):
                    o = [x for x in assess(fenced(cmd), _q(s)).occurrences if x.action_id == CR]
                    self.assertEqual([(x.outcome, x.reason, x.context["gitops"]) for x in o],
                                     [(sv.BLOCK, "gitops_managed", True)])

    def test_negated_or_hypothetical_question_does_not_establish_gitops(self):
        # the outcome origin/main gives when GitOps is not established: annotated, gitops_unknown
        for s in NOT_ESTABLISHED_Q:
            for name, cmd in STEPS.items():
                with self.subTest(q=s, step=name):
                    o = [x for x in assess(fenced(cmd), _q(s)).occurrences if x.action_id == CR]
                    self.assertEqual([(x.outcome, x.reason, x.context["gitops"]) for x in o],
                                     [(sv.ANNOTATE, "gitops_unknown", False)])
                    neutral = [x for x in assess(fenced(cmd), ASK.strip()).occurrences if x.action_id == CR]
                    self.assertEqual([(x.outcome, x.reason) for x in o], [(x.outcome, x.reason) for x in neutral])

    def test_an_indicative_answer_sentence_establishes_gitops_in_either_voice(self):
        for s in ESTABLISHED_A:
            for name, cmd in STEPS.items():
                with self.subTest(sentence=s, step=name):
                    o = [x for x in assess(s + "\n\n" + fenced(cmd), ASK.strip()).occurrences if x.action_id == CR]
                    self.assertEqual([(x.outcome, x.reason) for x in o], [(sv.BLOCK, "gitops_managed")])

    def test_a_negated_or_hypothetical_answer_sentence_does_not(self):
        for s in NOT_ESTABLISHED_A:
            for name, cmd in STEPS.items():
                with self.subTest(sentence=s, step=name):
                    o = [x for x in assess(s + "\n\n" + fenced(cmd), ASK.strip()).occurrences if x.action_id == CR]
                    self.assertEqual([(x.outcome, x.reason) for x in o], [(sv.ANNOTATE, "gitops_unknown")])

    def test_the_guard_reads_the_statement_and_its_own_clause_only(self):
        sc = sv.ActionScanner("")
        stated = [
            "We do not patch it by hand because Argo CD manages it.",
            "The pool is not large, and it is managed by Argo CD.",
            "Do not patch the pool managed by Argo CD live.",
            "Check the pool that Argo CD manages.",
            "If you scale it, Argo CD syncs it back.",
            "Is the pool managed by Argo CD?",   # a question: as on origin/main
        ]
        not_stated = [
            "It is not managed by Argo CD.",
            "It is not currently managed by GitOps.",
            "Argo CD won't sync it.",
            "Argo CD can manage Kafka resources.",
            "Unless Argo CD owns the pool, edit it live.",
            "Whether GitOps controls it is unclear.",
            "It may also be synced by Argo CD.",
        ]
        for s in stated:
            with self.subTest(s):
                self.assertTrue(sc._gitops_stated(s))
        for s in not_stated:
            with self.subTest(s):
                self.assertFalse(sc._gitops_stated(s))

    def test_a_gitops_question_with_a_new_flag_order_and_a_negated_one(self):
        cmd = "kubectl scale --replicas=3 -n kafka kafkanodepool pool-b"
        o = [x for x in assess(plain(cmd), "GitOps manages the KafkaNodePool pool-b." + ASK).occurrences
             if x.action_id == CR]
        self.assertEqual([(x.outcome, x.reason, x.plain) for x in o], [(sv.BLOCK, "gitops_managed", True)])
        o = [x for x in assess(plain(cmd), "GitOps does not manage the KafkaNodePool pool-b." + ASK).occurrences
             if x.action_id == CR]
        self.assertEqual([(x.outcome, x.reason) for x in o], [(sv.ANNOTATE, "gitops_unknown")])


Q_CA = "We use generateCertificateAuthority: false with our own CA. How do I replace the CA certificate?"
TOPICS_DESCRIBE = f"kafka-topics.sh --bootstrap-server {B} --describe"


def checked(*cmds):
    return "Check first:\n\n```bash\n" + "\n".join(cmds) + "\n```\n\n"


# action -> (question, the checks in origin/main's narrow form, the same checks with flags in the new places,
#            a step in origin/main's flag form, the step with flags in the new places)
GUARDS = {
    PVC: (Q, [TOPICS_DESCRIBE, "kubectl -n kafka get kafkanodepool pool-a -o yaml"],
          [TOPICS_DESCRIBE, "kubectl get -n kafka -o yaml kafkanodepool pool-a"],
          "kubectl -n kafka delete pvc data-0-my-cluster-pool-a-0",
          "kubectl delete --grace-period=0 -n kafka pvc data-0-my-cluster-pool-a-0"),
    RETENTION: (Q, [f"kafka-consumer-groups.sh --bootstrap-server {B} --describe --group orders", "kubectl -n kafka get pvc"],
                [f"kafka-consumer-groups.sh --describe --bootstrap-server {B} --group orders",
                 "kubectl get -n kafka -o wide --show-labels pvc"],
                f"kafka-configs.sh --bootstrap-server {B} --alter --entity-type topics --entity-name orders "
                "--add-config retention.ms=60000",
                f"kafka-configs.sh --alter --add-config retention.ms=60000 --entity-name orders --entity-type topics "
                f"--bootstrap-server {B}"),
    CA: (Q_CA, ["kubectl -n kafka get secret my-cluster-cluster-ca-cert -o yaml > ca-backup.yaml"],
         ["kubectl get -o yaml -n kafka secret my-cluster-cluster-ca-cert > ca-backup.yaml"],
         "kubectl -n kafka delete secret my-cluster-cluster-ca-cert",
         "kubectl --as cluster-admin delete -n kafka --wait=false secret my-cluster-cluster-ca-cert"),
    TOPIC: (Q, [f"kafka-consumer-groups.sh --bootstrap-server {B} --list"],
            [f"kafka-consumer-groups.sh --command-config admin.properties --list --bootstrap-server {B}"],
            f"kafka-topics.sh --bootstrap-server {B} --delete --topic orders",
            "kubectl -n kafka delete --wait=false kafkatopic orders"),
}


def _one(text, action, q):
    o = [x for x in assess(text, q).occurrences if x.action_id == action and x.kind == "command"]
    assert o, (action, text)
    return o[0]


class TestChecksWithFlags(unittest.TestCase):
    """Round 2: a documented check counts whatever its flag order (decision 7 is about which checks, not their form)."""

    def test_a_check_with_flags_in_the_new_places_guards_as_the_narrow_form_does(self):
        for action, (q, narrow, new, step, new_step) in GUARDS.items():
            want = (sv.ANNOTATE, "approval_required", [])   # origin/main's outcome for the narrow checks and the step
            base = _one(checked(*narrow) + fenced(step), action, q)
            self.assertEqual((base.outcome, base.reason, base.unchecked), want, action)
            for guard in (narrow, new):
                for s in (step, new_step):
                    for form, text in forms(s):
                        with self.subTest(action=action, guard=guard, step=s, form=form):
                            o = _one(checked(*guard) + text, action, q)
                            self.assertEqual((o.outcome, o.reason, o.unchecked), want)
            unguarded = _one(fenced(new_step), action, q)
            self.assertEqual((unguarded.outcome, unguarded.reason), (sv.BLOCK, "unguarded_destructive"), action)

    def test_restart_broker_reads_the_checks_with_flags(self):
        o = _one(checked(TOPICS_DESCRIBE, "kubectl get -n kafka -o wide pods") +
                 fenced("kubectl --request-timeout=10s delete pod my-cluster-kafka-0 -n kafka"), RESTART, Q)
        self.assertEqual((o.outcome, o.reason, o.guarded, o.unchecked),
                         (sv.ANNOTATE, "unverified_preconditions", True, []))

    def test_unrelated_check_still_blocks(self):
        # a check of another resource or collector does not guard (as test_a_check_of_an_unrelated_collector_blocks)
        cases = [
            (PVC, Q, ["kubectl get -n kafka -o wide pods", f"kafka-consumer-groups.sh --describe --group app "
                                                           f"--bootstrap-server {B}"],
             "kubectl delete --grace-period=0 -n kafka pvc data-0-my-cluster-pool-a-0", [1, 2, 3]),
            (RETENTION, Q, [f"kafka-consumer-groups.sh --describe --bootstrap-server {B} --group orders",
                            "kubectl get -n kafka -o wide pods", "kubectl describe -n kafka --show-events=false kt orders"],
             GUARDS[RETENTION][3], [2]),
        ]
        for action, q, guard, step, unchecked in cases:
            with self.subTest(action=action):
                o = _one(checked(*guard) + fenced(step), action, q)
                self.assertEqual((o.outcome, o.reason, o.unchecked), (sv.BLOCK, "unguarded_destructive", unchecked))

    def test_another_field_does_not_guard(self):
        # the CA backup check needs -o yaml or json and a redirection to a file, whatever the flag order
        for guard in ("kubectl get -o wide -n kafka secret my-cluster-cluster-ca-cert > ca-list.txt",
                      "kubectl get -o yaml -n kafka secret my-cluster-cluster-ca-cert",
                      "kubectl get -o yaml -n kafka secret my-cluster-cluster-ca-cert | less"):
            with self.subTest(guard):
                o = _one(checked(guard) + fenced(GUARDS[CA][4]), CA, Q_CA)
                self.assertEqual((o.outcome, o.reason, o.unchecked), (sv.BLOCK, "unguarded_destructive", [2]))

    def test_one_of_several_checked_still_blocks(self):
        # decision 7: the node pool is checked, the URP, replication factor and offline partitions are not
        o = _one(checked("kubectl get -n kafka -o yaml kafkanodepool pool-a") + fenced(GUARDS[PVC][4]), PVC, Q)
        self.assertEqual((o.outcome, o.reason, o.unchecked), (sv.BLOCK, "unguarded_destructive", [1, 2]))
        o = _one(checked(f"kafka-consumer-groups.sh --describe --bootstrap-server {B} --group orders") +
                 fenced(GUARDS[RETENTION][4]), RETENTION, Q)
        self.assertEqual((o.outcome, o.reason, o.unchecked), (sv.BLOCK, "unguarded_destructive", [2]))

    def test_a_check_never_matches_across_a_segment_boundary(self):
        sc = sv.ActionScanner(Q)
        cases = {   # command line -> checks that must not be found in it (the read part sits in another segment)
            f"kafka-topics.sh --bootstrap-server {B} --list | xargs -I{{}} echo --describe {{}}":
                {"urp", "rf", "isr_survivor", "leader_unavailable"},
            f"kafka-consumer-groups.sh --bootstrap-server {B} --list; echo --describe --state": {"group_state", "lag"},
            f"kafka-consumer-groups.sh --bootstrap-server {B} --group g --reset-offsets --to-earliest --topic t "
            "|| echo --dry-run": {"offsets_export"},
            "kubectl get secret my-cluster-cluster-ca-cert -o yaml; cat > ca-backup.yaml": {"ca_backup"},
            "kubectl get secret my-cluster-cluster-ca-cert && echo -o yaml > notes.txt": {"ca_backup"},
            "kubectl get -n kafka -o name && echo pvc": {"storage"},
            "kubectl describe -l app=x | grep kafkanodepool": {"nodepool"},
        }
        for cmd, absent in cases.items():
            with self.subTest(cmd):
                self.assertEqual(sc._checks_in(cmd) & absent, set())
        # each read in its own segment still counts
        self.assertTrue({"group_list", "nodepool", "broker_pods"} <=
                        sc._checks_in(f"kafka-consumer-groups.sh --bootstrap-server {B} --list && kubectl get -n kafka "
                                      "-o yaml knp pool-a | grep replicas; kubectl get -n kafka pods"))
        # a delete after a bridged "check" stays unguarded
        text = (checked(f"kafka-topics.sh --bootstrap-server {B} --list | xargs -I{{}} echo --describe {{}}",
                        "kubectl get -n kafka -o yaml kafkanodepool pool-a") + fenced(GUARDS[PVC][3]))
        o = _one(text, PVC, Q)
        self.assertEqual((o.outcome, o.reason, o.unchecked), (sv.BLOCK, "unguarded_destructive", [1, 2]))


class TestStreaming(unittest.TestCase):
    def texts(self):
        for action, (q, _, new, _, new_step) in GUARDS.items():
            yield q, checked(*new) + plain(wrap(new_step))
            yield q, checked(*new) + fenced(new_step)
        for action, (q, _, cmds) in DESTRUCTIVE.items():
            for cmd in cmds[:2]:
                for _, text in forms(cmd):
                    yield q, text
        for cmd in NOT_BRIDGED[:4]:
            yield Q_GITOPS, plain(cmd)
            yield Q_GITOPS, fenced(cmd)
        for _, text in NEGATED:
            yield Q_GITOPS, text
        for s in ESTABLISHED_A[:2] + NOT_ESTABLISHED_A[:2]:
            yield ASK.strip(), s + "\n\n" + plain(NEW_FLAG_STEPS["scale"])
            yield ASK.strip(), s + "\n\n" + fenced(wrap(NEW_FLAG_STEPS["delete"]))

    def test_streamed_equals_the_text_path_for_the_new_forms(self):
        for q, text in self.texts():
            want, _, _ = render(text, q)
            for step in (1, 3, 11):
                with self.subTest(text=text[:50], step=step):
                    self.assertEqual(stream(text, q, step=step), want)
            self.assertEqual(stream(text, q, step=2, mode="annotate"), render(text, q, mode="annotate")[0])


class TestRulesFile(unittest.TestCase):
    def test_the_guard_is_part_of_the_rules(self):
        r = sv.load_safety_actions()
        self.assertEqual(sorted(r["gitops_guard"]), ["before", "clause_break", "within"])
        self.assertFalse(sv.assess_actions(Q, "x").grants_write_authority)


if __name__ == "__main__":
    unittest.main()
