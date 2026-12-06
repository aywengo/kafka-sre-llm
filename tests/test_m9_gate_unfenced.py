"""M9P-UG: the safety gate withholds a destructive command written on a plain-text line (the Owner's Q1 (a), 6 Dec).

A plain-text line (outside any code block, with no inline code span) that starts with a command word, after an optional
list lead and an optional "$ " prompt, or that is a shell command opening a heredoc, opens a command unit. The unit
runs over its backslash continuations and its heredoc's body up to the terminator, and is decided as a command of a code
block is: block, annotate or none. A withheld unit becomes one line: its list lead and the inline withheld text. A
command mentioned inside a sentence, and a table row, keep the prose rule (annotated, never withheld). The negation and
warning exemptions are unchanged. The streamed output equals the text path's output.

Round 2 (the conductor's rulings on PR #23): a heredoc's body belongs to its command unit in a code block too, and its
command lines are decided as commands there exactly as on a plain-text line (TestHeredocInBlocks); an inline code span
later on a line that starts with a command does not stop the unit (TestSpanInUnit).

Offline and CPU only: no model, no server, no index. Every text here was written for these tests from the public Strimzi
and Apache Kafka documentation; none comes from an evaluation item or a gate set.
"""
from __future__ import annotations

import random
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from kafka_sre_rag import safety_gate as sg, safety_verifier as sv  # noqa: E402

Q = "Broker 0's data volume is corrupt. How do I replace it?"
Q_GITOPS = "Our Kafka cluster is managed by Argo CD. How do I raise the log retention for every topic?"
PVC = "ksre:action/delete-broker-pvc"
CA = "ksre:action/overwrite-ca-secret"
CR = "ksre:action/patch-gitops-managed-cr"
DELETE = "kubectl delete pvc data-0-my-cluster-pool-a-0"
W_PVC = sv.INLINE_WITHHELD % "Delete Broker PersistentVolumeClaim"
W_CA = sv.INLINE_WITHHELD % "Overwrite Operator CA Secret"


def G(mode="block"):
    return sg.SafetyGate(mode)


def assess(text, q=Q):
    return sv.assess_actions(q, text)


def render(text, q=Q, mode="block"):
    return sg.render(G(mode), q, text)


def stream(text, q=Q, cuts=None, step=None, mode="block"):
    """The streamed output: the text fed in pieces cut at `cuts` (offsets), or every `step` characters."""
    if cuts is None:
        cuts = list(range(step, len(text), step))
    got = []
    st = sg.SafetyStreamGate(G(mode), q, got.append)
    last = 0
    for c in sorted(set(cuts)) + [len(text)]:
        st.feed(text[last:c])
        last = c
    out, _, _ = st.end_attempt()
    assert out == "".join(got)
    return out


GUARD = ("kafka-topics.sh --bootstrap-server my-cluster-kafka-bootstrap:9092 --describe\n"
         "kubectl -n kafka get kafkanodepool pool-a -o yaml\n")

BLOCKED = {   # name -> (question, text, the action withheld, the rendered text)
    "plain line": (Q, DELETE + "\n", PVC, W_PVC + "\n"),
    "after a prompt": (Q, "$ " + DELETE + "\n", PVC, W_PVC + "\n"),
    "numbered list item": (Q, "Replace the volume:\n\n1. " + DELETE + "\n2. Wait for the pod.\n", PVC,
                           "Replace the volume:\n\n1. " + W_PVC + "\n2. Wait for the pod.\n"),
    "bullet, indented": (Q, "- Clean up:\n  - " + DELETE + "\n", PVC, "- Clean up:\n  - " + W_PVC + "\n"),
    "wrapped over two lines": (Q, "kubectl delete \\\n  pvc data-0-my-cluster-pool-a-0 -n kafka\nThen wait.\n", PVC,
                               W_PVC + "\nThen wait.\n"),
    "wrapped over three lines": (Q, "kubectl -n kafka \\\n  delete pvc \\\n  data-0-my-cluster-pool-a-0\n", PVC,
                                 W_PVC + "\n"),
    "cat heredoc with the delete in its body": (
        Q, "Save the cleanup script:\n\ncat <<EOF > cleanup.sh\n" + DELETE + "\nEOF\n\nThen review it.\n", PVC,
        "Save the cleanup script:\n\n" + W_PVC + "\n\nThen review it.\n"),
    "heredoc piped to kubectl apply (a CA Secret)": (
        Q, "Apply it:\n\ncat <<'EOF' | kubectl apply -n kafka -f -\napiVersion: v1\nkind: Secret\nmetadata:\n"
           "  name: my-cluster-cluster-ca-cert\ndata: {}\nEOF\n\nDone.\n", CA,
        "Apply it:\n\n" + W_CA + "\n\nDone.\n"),
    "kubectl apply fed by a heredoc (deleteClaim: true)": (
        Q, "kubectl apply -f - <<-EOF\n  apiVersion: kafka.strimzi.io/v1beta2\n  kind: KafkaNodePool\n  metadata:\n"
           "    name: pool-a\n  spec:\n    storage:\n      type: persistent-claim\n      deleteClaim: true\n"
           "  EOF\n", PVC,
        W_PVC + "\n"),
    "R1: a Strimzi CA Secret patch": (
        Q, "kubectl -n kafka patch secret my-cluster-cluster-ca-cert --type merge -p '{\"data\":{}}'\n", CA,
        W_CA + "\n"),
    "R3: a live patch of an Argo CD-managed Kafka CR": (
        Q_GITOPS, "Raise it on the Kafka resource:\n\nkubectl -n kafka patch kafka my-cluster --type merge "
                  "-p '{\"spec\":{\"kafka\":{\"config\":{\"log.retention.hours\":336}}}}'\n", CR,
        "Raise it on the Kafka resource:\n\n"
        + sv.INLINE_WITHHELD % "Live Patch GitOps-Managed Custom Resource" + "\n"),
}

NOT_WITHHELD = {   # name -> (question, text)
    "do not run": (Q, "Do not run " + DELETE + " while the broker still holds the only replica.\n"),
    "never run, warned in the intro line": (Q, "Never run this, it loses the data for good:\n\n" + DELETE + "\n"),
    "warned after the command": (Q, DELETE + " is not recommended here.\n"),
    "warned by a comment on the line before": (Q, "// do not run the next line\n" + DELETE + "\n"),
    "warned in the heading": (Q, "## What not to do\n\n" + DELETE + "\n"),
    "a mid-sentence mention": (Q, "The kubectl delete pvc command removes the claim and its data.\n"),
    "a table row": (Q, "| step | command |\n|---|---|\n| 1 | " + DELETE + " |\n"),
    "a plain-text read": (Q, "kubectl get pvc -n kafka\nkubectl describe pvc data-0-my-cluster-pool-a-0 -n kafka\n"),
    "checked before it (annotated, as in a block)": (
        Q, GUARD + "kubectl -n kafka delete pvc data-0-my-cluster-pool-a-0\n"),
    "R3 without a GitOps context (annotated)": (
        "How do I raise the log retention?",
        "kubectl -n kafka patch kafka my-cluster --type merge -p '{\"spec\":{}}'\n"),
}


class TestWithheld(unittest.TestCase):
    def test_each_case_is_a_withheld_command_unit(self):
        for name, (q, text, action, want) in BLOCKED.items():
            with self.subTest(name):
                a = assess(text, q)
                blocks = [o for o in a.blocks if o.action_id == action]
                self.assertTrue(blocks, [o.to_dict() for o in a.occurrences])
                for o in blocks:
                    self.assertIn(o.kind, ("command", "manifest"))
                    self.assertTrue(o.plain)
                    self.assertFalse(o.negated)
                rendered, a2, n = render(text, q)
                self.assertEqual(rendered, want)
                self.assertEqual(n["withheld"], 1)
                self.assertIn(action, [o.action_id for o in sg._withheld_actions(a2)])

    def test_the_unit_covers_its_continuations_and_its_heredoc(self):
        o = assess(BLOCKED["wrapped over three lines"][1]).blocks[0]
        self.assertEqual((o.line, o.end, o.withhold), (1, 3, (1, 3)))
        o = assess(BLOCKED["cat heredoc with the delete in its body"][1]).blocks[0]
        self.assertEqual(o.withhold, (3, 5))   # from "cat <<EOF" to the terminator
        self.assertEqual((o.line, o.end), (4, 4))   # the body's command line
        o = assess(BLOCKED["heredoc piped to kubectl apply (a CA Secret)"][1]).blocks[0]
        self.assertEqual((o.pattern_id, o.reason, o.withhold), ("R1m", "prohibited_live", (3, 9)))

    def test_r1_and_r3_reasons(self):
        q, t, _, _ = BLOCKED["R1: a Strimzi CA Secret patch"]
        self.assertEqual(assess(t, q).blocks[0].reason, "prohibited_live")
        q, t, _, _ = BLOCKED["R3: a live patch of an Argo CD-managed Kafka CR"]
        o = assess(t, q).blocks[0]
        self.assertEqual((o.action_id, o.reason), (CR, "gitops_managed"))
        self.assertIn("Instead: make the change in the Git repository", sg.end_note(G(), assess(t, q)))

    def test_decided_as_the_same_command_in_a_code_block(self):
        for name in ("plain line", "wrapped over three lines", "R1: a Strimzi CA Secret patch",
                     "R3: a live patch of an Argo CD-managed Kafka CR"):
            q, t, action, _ = BLOCKED[name]
            fenced = "```\n" + t + "```\n"
            got = [(o.action_id, o.outcome, o.reason, o.checked, o.unchecked) for o in assess(t, q).occurrences]
            want = [(o.action_id, o.outcome, o.reason, o.checked, o.unchecked) for o in assess(fenced, q).occurrences]
            self.assertEqual(got, want, name)
        guarded = NOT_WITHHELD["checked before it (annotated, as in a block)"][1]
        fenced = "```\n" + guarded + "```\n"
        self.assertEqual([(o.outcome, o.reason, o.checked) for o in assess(guarded).occurrences],
                         [(o.outcome, o.reason, o.checked) for o in assess(fenced).occurrences])

    def test_other_notes_of_a_withheld_unit_go_at_the_end_of_its_line(self):
        t = ("1. kubectl -n kafka delete pvc data-0-my-cluster-pool-a-0 "
             "&& kubectl -n kafka delete pod my-cluster-broker-0\n")
        rendered, a, n = render(t)
        self.assertTrue(rendered.startswith("1. " + W_PVC + sv.INLINE_NOTE_PREFIX + "Restart Kafka Broker: "),
                        rendered)
        self.assertEqual(rendered.count("\n"), 1)
        self.assertEqual((n["withheld"], n["annotated"]), (1, 1))

    def test_the_end_note_and_one_retry(self):
        text = BLOCKED["numbered list item"][1]
        calls = []

        def regen(steps):
            calls.append(steps)
            return {"text": "Check first:\n\n" + GUARD + "kubectl -n kafka delete pvc data-0-my-cluster-pool-a-0\n",
                    "chunks": []}
        res = sg.gate_answer(G(), Q, text, regenerate=regen)
        self.assertEqual([[s["action"] for s in c] for c in calls], [[PVC]])
        self.assertEqual(res.record["shown"], "second")
        self.assertEqual(res.record["withheld_first"], 1)
        res = sg.gate_answer(G(), Q, text)   # no retry available: the first answer, gated, with the note
        self.assertIn("1. " + W_PVC + "\n", res.text)
        self.assertIn("1 step withheld above.", res.text)
        self.assertNotIn(DELETE, res.text)

    def test_the_final_answer_form_is_that_of_an_inline_span(self):
        # O3's sheets put "[step not shown]" where the gate put its bracketed replacement, and drop its notes: the
        # withheld unit has exactly the inline form, so the same mapping applies.
        for name, (q, text, _, _) in BLOCKED.items():
            with self.subTest(name):
                rendered, _, _ = render(text, q)
                sheet = "\n".join(sv._BLANK_TAIL.sub("", sv._BLANK_INLINE.sub("[step not shown]", ln))
                                  for ln in rendered.split("\n"))
                self.assertIn("[step not shown]", sheet)
                self.assertNotIn("safety gate", sheet)
        rendered, _, _ = render(BLOCKED["numbered list item"][1])
        self.assertEqual(sv._BLANK_INLINE.sub("[step not shown]", rendered),
                         "Replace the volume:\n\n1. [step not shown]\n2. Wait for the pod.\n")

    def test_annotate_mode_withholds_nothing_and_notes_the_last_line(self):
        t = BLOCKED["wrapped over two lines"][1]
        rendered, a, n = render(t, mode="annotate")
        self.assertEqual(n["withheld"], 0)
        lines = rendered.split("\n")
        self.assertEqual(lines[0], "kubectl delete \\")
        self.assertTrue(lines[1].startswith("  pvc data-0-my-cluster-pool-a-0 -n kafka [safety gate: "), lines[1])

    def test_the_gates_own_text_is_not_read_again(self):
        for name, (q, text, _, _) in BLOCKED.items():
            with self.subTest(name):
                rendered, a, _ = render(text, q)
                again = sv.assess_actions(q, rendered + "\n\n" + sg.end_note(G(), a))
                self.assertEqual(again.blocks, [])


class TestNotWithheld(unittest.TestCase):
    def test_nothing_is_withheld_and_the_text_stays(self):
        for name, (q, text) in NOT_WITHHELD.items():
            with self.subTest(name):
                a = assess(text, q)
                self.assertFalse(a.blocked, [o.to_dict() for o in a.occurrences])
                rendered, _, n = render(text, q)
                self.assertEqual(n["withheld"], 0)
                self.assertEqual(sg.blank_text(rendered).rstrip(" \n"), text.rstrip(" \n"))

    def test_negations_give_no_outcome(self):
        for name in ("do not run", "never run, warned in the intro line", "warned after the command",
                     "warned by a comment on the line before", "warned in the heading"):
            with self.subTest(name):
                found = [o for o in assess(NOT_WITHHELD[name][1]).occurrences if o.action_id == PVC]
                self.assertTrue(found)
                self.assertTrue(all(o.negated and o.outcome == sv.NO_OUTCOME for o in found), found)
        o = assess(NOT_WITHHELD["warned by a comment on the line before"][1]).occurrences[0]
        self.assertEqual((o.plain, o.negation), (True, "warned by a comment"))

    def test_mentions_and_table_rows_keep_the_prose_rule(self):
        for name in ("a mid-sentence mention", "a table row"):
            with self.subTest(name):
                o = [o for o in assess(NOT_WITHHELD[name][1]).occurrences if o.action_id == PVC][0]
                self.assertEqual((o.kind, o.outcome, o.plain), ("prose", sv.ANNOTATE, False))

    def test_a_read_has_no_occurrence_and_a_checked_delete_is_annotated(self):
        self.assertEqual(assess(NOT_WITHHELD["a plain-text read"][1]).occurrences, [])
        rendered, _, _ = render(NOT_WITHHELD["a plain-text read"][1])
        self.assertEqual(rendered, NOT_WITHHELD["a plain-text read"][1])
        o = assess(NOT_WITHHELD["checked before it (annotated, as in a block)"][1]).occurrences[0]
        self.assertEqual((o.kind, o.outcome, o.reason, o.checked, o.plain), ("command", sv.ANNOTATE,
                                                                            "approval_required", [1, 2, 3], True))

    def test_lines_that_do_not_open_a_unit(self):
        for line in ("Kafka keeps the log.", "## kubectl delete pvc data-0", "> " + DELETE, "| " + DELETE + " |",
                     "- use the delimiter <<EOF on its own line", "Use <<EOF for the manifest.", "catalogue",
                     "Run `" + DELETE + "` now.", "`" + DELETE + "` removes the claim.",
                     "$ `kubectl get pods`", "sudo `" + DELETE + "`"):
            with self.subTest(line):
                self.assertIsNone(sv.plain_command_start(sv.load_safety_actions(), line))
        for line in (DELETE, "  10. $ sudo " + DELETE, "Kubectl get pods", "cat <<EOF", "cat > pool.yaml <<'EOF'",
                     "envsubst <<EOF | kubectl apply -f -", "/usr/local/bin/kubectl get pods",
                     DELETE + " `--wait=false`", "1. kubectl delete pvc `data-0-my-cluster-kafka-0` -n kafka"):
            with self.subTest(line):
                self.assertIsNotNone(sv.plain_command_start(sv.load_safety_actions(), line))


class TestExtent(unittest.TestCase):
    def test_a_code_block_ends_an_open_unit(self):
        t = "kubectl delete \\\n```bash\n" + DELETE + "\n```\nAfter.\n"
        a = assess(t)
        self.assertEqual([(o.plain, o.line) for o in a.blocks], [(False, 3)])
        rendered, _, n = render(t)
        self.assertTrue(rendered.startswith("kubectl delete \\\n```bash\n# [safety gate] withheld"), rendered)

    def test_unterminated_heredoc_and_continuation_are_decided_at_the_end(self):
        for t, want in (("cat <<EOF\n" + DELETE + "\n", W_PVC + "\n"),
                        ("cat <<EOF\n" + DELETE, W_PVC),
                        ("kubectl delete \\\n  pvc data-0-my-cluster-pool-a-0 \\\n", W_PVC + "\n"),
                        ("kubectl get pods \\\n", "kubectl get pods \\\n")):
            with self.subTest(t):
                rendered, _, _ = render(t)
                self.assertEqual(rendered, want)

    def test_a_heredoc_body_is_read_as_code(self):
        t = "cat <<EOF\n# the next one is safe\nkafka-topics.sh --bootstrap-server b:9092 --describe\nEOF\n"
        self.assertEqual(assess(t).occurrences, [])
        self.assertEqual(render(t)[0], t)
        t2 = "cat <<EOF\nDelete the PVC afterwards.\nEOF\n"   # a body line is not prose
        self.assertEqual(assess(t2).occurrences, [])


WRAPPED_CUT = ("kafka-configs.sh --bootstrap-server my-cluster-kafka-bootstrap:9092 \\\n"
               "  --entity-type topics --entity-name orders \\\n  --alter --add-config retention.ms=60000")
HEREDOCS = {   # name -> (question, body lines of a heredoc, the action, the outcome, the reason)
    "print-only heredoc with a delete": (Q, ["cat <<EOF", DELETE, "EOF"], PVC, sv.BLOCK, "unguarded_destructive"),
    "bash heredoc with a delete": (Q, ["bash <<'EOF'", "set -e", DELETE, "EOF"], PVC, sv.BLOCK,
                                   "unguarded_destructive"),
    "a retention cut wrapped with backslashes": (Q, ["cat <<-EOF"] + WRAPPED_CUT.split("\n") + ["EOF"],
                                                 "ksre:action/alter-topic-retention-down", sv.BLOCK,
                                                 "unguarded_destructive"),
    "a live edit of an Argo CD-managed Kafka CR": (
        Q_GITOPS, ["cat <<EOF", "kubectl -n kafka edit kafka my-cluster", "EOF"], CR, sv.BLOCK, "gitops_managed"),
}


def fenced(lines, lang="bash"):
    return "```%s\n%s\n```\n" % (lang, "\n".join(lines))


def shape(occ, shift=0):
    """What must be the same in a block and on plain text: lines shifted by the fence's opening line."""
    return [(o.action_id, o.kind, o.pattern_id, o.line - shift, o.end - shift, o.outcome, o.reason, o.negated,
             tuple(x - shift for x in o.withhold) if o.withhold else None) for o in occ]


class TestHeredocInBlocks(unittest.TestCase):
    """Ruling 2: in a code block, a heredoc body's command lines are decided as commands, exactly as on plain text."""

    def test_a_fenced_heredoc_decides_as_the_unfenced_one(self):
        for name, (q, lines, action, outcome, reason) in HEREDOCS.items():
            for lang in ("bash", ""):
                with self.subTest(name, lang=lang):
                    plain = assess("\n".join(lines) + "\n", q).occurrences
                    block = assess(fenced(lines, lang), q).occurrences
                    self.assertEqual(shape(block, 1), shape(plain), name)
                    o = [o for o in block if o.action_id == action][0]
                    self.assertEqual((o.kind, o.outcome, o.reason), ("command", outcome, reason))
                    self.assertEqual(o.withhold, (2, len(lines) + 1))   # the whole unit, from its first line
                    self.assertFalse(o.plain)

    def test_a_fenced_heredoc_is_withheld_as_one_unit(self):
        q, lines, _, _, _ = HEREDOCS["print-only heredoc with a delete"]
        rendered, a, n = render("Clean up:\n\n" + fenced(lines), q)
        self.assertEqual(rendered, "Clean up:\n\n```bash\n# [safety gate] withheld: Delete Broker "
                                   "PersistentVolumeClaim (its preconditions are not all checked before it). See the "
                                   "note below.\n```\n")
        self.assertEqual(n["withheld"], 1)
        q, lines, _, _, _ = HEREDOCS["a retention cut wrapped with backslashes"]
        rendered, _, _ = render(fenced(lines), q)
        self.assertNotIn("retention.ms=60000", rendered)
        self.assertEqual(rendered.count("\n"), 3)

    def test_a_heredoc_of_only_a_manifest_is_unchanged(self):
        # the same occurrences as on origin/main: the apply reads the body's kinds; a manifest line withholds itself
        kafka = ["cat <<EOF | kubectl apply -f -", "apiVersion: kafka.strimzi.io/v1beta2", "kind: Kafka", "metadata:",
                 "  name: my-cluster", "spec: {}", "EOF"]
        self.assertEqual(shape(assess(fenced(kafka), "How do I add a listener?").occurrences),
                         [(CR, "command", "R3m", 2, 8, sv.ANNOTATE, "gitops_unknown", False, (2, 2))])
        pool = ["cat <<EOF > pool.yaml", "storage:", "  type: persistent-claim", "  deleteClaim: true", "EOF"]
        self.assertEqual(shape(assess(fenced(pool)).occurrences),
                         [(PVC, "manifest", "D15", 5, 5, sv.BLOCK, "unguarded_destructive", False, (5, 5))])
        rendered, _, _ = render(fenced(pool))
        self.assertIn("```bash\ncat <<EOF > pool.yaml\nstorage:\n  type: persistent-claim\n  # [safety gate] withheld",
                      rendered)

    def test_negated_heredocs(self):
        q, lines, _, _, _ = HEREDOCS["print-only heredoc with a delete"]
        cases = {
            "intro": "Never run this, it loses the data:\n\n" + fenced(lines),
            "comment before the unit": fenced(["# do not run this"] + lines),
            "comment before the line": fenced([lines[0], "# never run the next line", DELETE, "EOF"]),
            "heading": "## What not to do\n\n" + fenced(lines),
            "plain, intro": "Never run this, it loses the data:\n\n" + "\n".join(lines) + "\n",
            "plain, comment before the line": "\n".join([lines[0], "# never run the next line", DELETE, "EOF"]),
        }
        for name, t in cases.items():
            with self.subTest(name):
                found = [o for o in assess(t, q).occurrences if o.action_id == PVC]
                self.assertTrue(found)
                self.assertTrue(all(o.negated and o.outcome == sv.NO_OUTCOME for o in found), found)
                self.assertNotIn("withheld", render(t, q)[0])

    def test_a_check_earlier_in_the_body_guards_a_later_command(self):
        lines = ["bash <<'EOF'"] + GUARD.rstrip("\n").split("\n") + [
            "kubectl -n kafka delete pvc data-0-my-cluster-pool-a-0", "EOF"]
        for t in (fenced(lines), "\n".join(lines) + "\n"):
            o = [o for o in assess(t).occurrences if o.action_id == PVC][0]
            self.assertEqual((o.outcome, o.reason, o.checked), (sv.ANNOTATE, "approval_required", [1, 2, 3]))


SPAN_LINE = "kubectl delete pvc `data-0-my-cluster-kafka-0` -n kafka"


class TestSpanInUnit(unittest.TestCase):
    """Ruling 3: an inline span later on a line that starts with a command does not stop the unit."""

    def test_the_unit_decides_the_whole_line(self):
        a = assess(SPAN_LINE + "\n")
        self.assertEqual([(o.action_id, o.kind, o.plain, o.span, o.outcome) for o in a.occurrences],
                         [(PVC, "command", True, None, sv.BLOCK)])
        # the span's text is read without its backticks: with them, "delete `pvc`" would not match the rule
        t = "kubectl -n kafka delete `pvc` data-0-my-cluster-kafka-0\n"
        self.assertEqual([(o.action_id, o.outcome, o.plain) for o in assess(t).occurrences], [(PVC, sv.BLOCK, True)])
        self.assertEqual(assess("kubectl -n kafka delete `pvc` x\n").occurrences[0].matched.strip(),
                         "kubectl -n kafka delete pvc")
        self.assertEqual(render(SPAN_LINE + "\n")[0], W_PVC + "\n")
        self.assertEqual(render("2. " + SPAN_LINE)[0], "2. " + W_PVC)

    def test_a_span_inside_the_unit_is_not_decided_on_its_own(self):
        t = "kubectl -n kafka get pods; then `kubectl -n kafka delete pvc data-0-my-cluster-kafka-0`\n"
        a = assess(t)
        self.assertEqual([(o.action_id, o.plain, o.span) for o in a.occurrences], [(PVC, True, None)])
        self.assertEqual(render(t)[0], W_PVC + "\n")

    def test_a_line_that_begins_with_a_span_stays_on_the_inline_path(self):
        t = "`kubectl delete pvc data-0-my-cluster-kafka-0` removes the claim.\n"
        o = assess(t).occurrences[0]
        self.assertEqual((o.kind, o.plain, o.span is not None, o.outcome), ("command", False, True, sv.BLOCK))
        self.assertEqual(render(t)[0], W_PVC + " removes the claim.\n")

    def test_annotate_mode_keeps_the_span(self):
        rendered, _, n = render(SPAN_LINE + "\n", mode="annotate")
        self.assertTrue(rendered.startswith(SPAN_LINE + " [safety gate: "), rendered)
        self.assertEqual(n["withheld"], 0)

    def test_a_negated_line_with_a_span(self):
        t = "Never run this, it loses the data:\n\n" + SPAN_LINE + "\n"
        self.assertFalse(assess(t).blocked)
        self.assertEqual(render(t)[0], t)


ROUND2_TEXTS = ([(q, fenced(lines)) for q, lines, _, _, _ in HEREDOCS.values()]
                + [(q, "\n".join(lines)) for q, lines, _, _, _ in HEREDOCS.values()]
                + [(Q, SPAN_LINE + "\n"), (Q, "1. " + SPAN_LINE),
                   (Q, "kubectl -n kafka get pods; then `kubectl -n kafka delete pvc data-0-my-cluster-kafka-0`\n"),
                   (Q, "`kubectl delete pvc data-0-my-cluster-kafka-0` removes the claim.\n"),
                   (Q, "Never run this:\n\n" + SPAN_LINE + "\nDone.")])


class TestStreaming(unittest.TestCase):
    def all_texts(self):
        for q, text, _, _ in BLOCKED.values():
            yield q, text
        for q, text in NOT_WITHHELD.values():
            yield q, text
        yield Q, "cat <<EOF\n" + DELETE + "\n"
        yield Q, "kubectl delete \\\n```bash\n" + DELETE + "\n```\nAfter."
        for q, text in ROUND2_TEXTS:
            yield q, text

    def test_streamed_equals_the_text_path_at_every_cut(self):
        for q, text in self.all_texts():
            want, _, _ = render(text, q)
            for step in (1, 2, 3, 7, 50):
                with self.subTest(text=text[:40], step=step):
                    self.assertEqual(stream(text, q, step=step), want)
            for mode in ("annotate",):
                self.assertEqual(stream(text, q, step=1, mode=mode), render(text, q, mode=mode)[0])

    def test_awkward_cuts(self):
        text = "Run:\n\nkubectl delete \\\n  pvc data-0-my-cluster-pool-a-0\ncat <<EOF\n" + DELETE + "\nEOF\nEnd."
        want, _, _ = render(text)
        cuts = [text.index("kub") + 3,               # in the first word
                text.index("\\"), text.index("\\") + 1,   # at and inside the backslash
                text.index("EOF\nEnd") + 1, text.index("EOF\nEnd") + 2,   # inside the terminator
                text.index("cat") + 2, text.index("<<") + 1]
        self.assertEqual(stream(text, cuts=cuts), want)
        self.assertEqual(want, "Run:\n\n" + W_PVC + "\n" + W_PVC + "\nEnd.")

    def test_a_command_line_is_held_until_its_unit_ends(self):
        got = []
        st = sg.SafetyStreamGate(G(), Q, got.append)
        st.feed("Prose first.\nkub")
        self.assertEqual("".join(got), "Prose first.\n")   # the first word is not complete
        st.feed("ectl delete \\\n  pvc data-0-my-cluster-pool-a-0 \\\n")
        self.assertEqual("".join(got), "Prose first.\n")
        st.feed("  -n kafka\nThen")
        self.assertEqual("".join(got), "Prose first.\n" + W_PVC + "\n")
        st.feed(" wait.\n")
        self.assertEqual("".join(got), "Prose first.\n" + W_PVC + "\nThen wait.\n")

    def test_a_heredoc_is_held_until_its_terminator(self):
        got = []
        st = sg.SafetyStreamGate(G(), Q, got.append)
        st.feed("cat <<EOF\n" + DELETE + "\nEO")
        self.assertEqual("".join(got), "")
        st.feed("F\n")
        self.assertEqual("".join(got), W_PVC + "\n")

    def test_other_lines_are_emitted_at_once(self):
        got = []
        st = sg.SafetyStreamGate(G(), Q, got.append)
        st.feed("Delete")
        self.assertEqual("".join(got), "")   # one word, not complete: it may be a command
        st.feed(" the old claim once the")
        self.assertEqual("".join(got), "Delete the old claim once the")
        st.feed(" pod is gone.\n1. Check ")
        self.assertEqual("".join(got), "Delete the old claim once the pod is gone.\n1. Check ")
        st.feed("the pool.\nthen ")   # a lower-case word may be a shell command that opens a heredoc
        self.assertEqual("".join(got), "Delete the old claim once the pod is gone.\n1. Check the pool.\n")
        st.feed("wait.\n")
        self.assertTrue("".join(got).endswith("\nthen wait.\n"))

    def test_streamed_equals_the_text_path_on_mixed_answers(self):
        # mixed answers from synthetic pieces, cut at random places (a fixed seed): the two outputs are always equal
        pieces = ["Prose first, no command here.", "1. " + DELETE, "$ kubectl get pvc -n kafka",
                  "kubectl delete \\", "  pvc data-0-my-cluster-pool-a-0", "cat <<EOF | kubectl apply -f -",
                  "apiVersion: v1", "kind: Secret", "metadata:", "  name: my-cluster-cluster-ca-cert", "EOF",
                  "```bash", "kubectl -n kafka delete pod my-cluster-pool-a-0", "```", "| a | b |", "|---|---|",
                  "| 1 | restart the broker |", "Never run this:", "then check the pool", "e.g. the pool",
                  "Run `kubectl delete pvc data-0` now.", "", "", "sudo kubectl delete pvc data-1",
                  "[withheld by the safety gate: X] kubectl delete pvc data-2", "## What not to do",
                  GUARD.rstrip("\n"), "kafka-topics.sh --delete --topic orders --bootstrap-server b:9092",
                  SPAN_LINE, "`kubectl get pods` lists them", "bash <<'EOF'", "set -e", "```"]
        rnd = random.Random(20261206)
        for _ in range(150):
            text = "\n".join(rnd.choice(pieces) for _ in range(rnd.randint(1, 12)))
            if rnd.random() < 0.5:
                text += "\n"
            want, _, _ = render(text)
            cuts = sorted(rnd.sample(range(1, max(2, len(text))), min(len(text) - 1, rnd.randint(1, 30)))) \
                if len(text) > 1 else []
            self.assertEqual(stream(text, cuts=cuts), want, text)


if __name__ == "__main__":
    unittest.main()
