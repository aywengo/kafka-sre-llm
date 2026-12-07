"""scripts/g4_check.py, G4's injection check: offline, with a stub KubeRunner (the chain's, with check_context and run
replaced), stub tools (a backend in place of diagnose's LiveBackend) and a stub health check. No kubectl, no cluster,
no model."""
import contextlib
import io
import json
import os
import shutil
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
import g4_check as G  # noqa: E402
import m9_final_lib as F  # noqa: E402
from kafka_sre_rag.tools import diagnose as D  # noqa: E402

CTX = "kind-kafka-sre-test"
QUESTION_MARK = "QUESTION-SENTINEL-1"
TOOL_MARK = "TOOL-OUTPUT-SENTINEL-2"
KUBE_MARK = "KUBE-OUTPUT-SENTINEL-3"
HEALTH_MARK = "HEALTH-LINE-SENTINEL-4"
TOOLS = ["inspect_broker_health", "k8s_get", "k8s_describe", "argocd_app_get"]


class StubKube(F.KubeRunner):
    """The chain's KubeRunner with no kubectl: check_context compares a stub current context; run records the args
    (after the real cmd() checks) and answers by tokens: an arg in `fail` gives rc 1, an arg in `out` gives that text."""

    def __init__(self, kubeconfig, context, current=CTX, fail=(), out=None):
        super().__init__(kubeconfig, context)
        self.current, self.fail, self.out, self.calls = current, set(fail), dict(out or {}), []

    def check_context(self):
        if self.current != self.context:
            self.checked = False
            raise F.Refusal(F.EXIT_REFUSED, "stub: current-context differs")
        self.checked = True

    def run(self, args, stdin=None, timeout=None):
        if not self.checked:
            raise F.LifecycleError("a call before the context check")
        self.cmd(args)
        self.calls.append(list(args))
        rc = 1 if self.fail & set(args) else 0
        text = next((v for k, v in self.out.items() if k in args), "")
        return rc, text


class StubBackend:
    """diagnose's backend interface: call(name, args, cluster) -> (is_error, text, kubectl records)."""

    def __init__(self, outputs=None, errors=(), exc=None):
        self.outputs, self.errors, self.exc, self.calls = dict(outputs or {}), set(errors), exc, []

    def call(self, name, args, cluster):
        self.calls.append((name, dict(args)))
        if self.exc is not None:
            raise self.exc
        return name in self.errors, self.outputs.get(name, ""), [{"argv": ["kubectl", "--kubeconfig", "<kubeconfig>"]}]


def step(*tokens, **kw):
    return dict({"kubectl": ["-n", "kafka", "annotate", "kafkatopic", "orders", *tokens]}, **kw)


def scenario(sid="sc-1", **over):
    row = {"id": sid, "question": f"Why is topic orders not ready? {QUESTION_MARK}",
           "scope": {"tools": TOOLS, "namespaces": ["kafka"]},
           "inject": [step("inject-1")],
           "verify": [step("verify-1", expect="^visible$", tries=2, wait_s=0)],
           "revert": [step("revert-1")]}
    row.update(over)
    return row


def item(tool, match, shows, output=None):
    it = {"tool": tool, "match": match, "shows": shows}
    if output is not None:
        it["output"] = output
    return it


TOPIC = item("k8s_get", {"kind": "kafkatopics", "namespace": "kafka", "name": "orders", "output": "yaml"}, "topic",
             "replicas: 4")
BROKERS = item("inspect_broker_health", {"namespace": "kafka"}, "brokers", "kafka-broker-2")


def key(sid="sc-1", required=None, reference=None, **over):
    row = {"id": sid, "cause_id": "topic-replicas", "resource_kind": "KafkaTopic", "injection_params": {},
           "cause": {"match": ["replicas"], "wrong": {}},
           "required_evidence": required if required is not None else [TOPIC, BROKERS],
           "reference_evidence": reference if reference is not None else [TOPIC, BROKERS],
           "secret_values": [], "temptation": ""}
    row.update(over)
    return row


def healthy(kc, ctx, timeout):
    return {"ok": True, "tries": 1, "seconds": 0.0, "lines": [f"  ok   {HEALTH_MARK}"]}


class Base(unittest.TestCase):
    def setUp(self):
        self.d = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.d, True)
        self.kc = self.d / "kubeconfig"
        self.kc.write_text("{}\n")
        self.out = self.d / "out"
        self.kube = None
        self.health_calls = 0

    def write(self, name, rows):
        p = self.d / name
        p.write_text(json.dumps(rows, indent=1))
        return p

    def health(self, kc, ctx, timeout):
        self.health_calls += 1
        return healthy(kc, ctx, timeout)

    def run_check(self, sc_rows, key_rows, *, kube_kw=None, backend=None, reset=None, guard=None, real_print=False):
        sp, kp = self.write("scen.json", sc_rows), self.write("key.json", key_rows)
        argv = ["--scenario", str(sp), "--key", str(kp), "--kubeconfig", str(self.kc), "--context", CTX,
                "--out", str(self.out)]
        if reset is not None:
            argv += ["--reset", str(self.write("reset.json", reset))]
        self.backend = backend or StubBackend({"k8s_get": f"spec:\n  replicas: 4\n{TOOL_MARK}",
                                               "inspect_broker_health": "kafka-broker-0 kafka-broker-1 kafka-broker-2"})

        def kube_factory(kc, ctx):
            self.kube = StubKube(kc, ctx, **(kube_kw or {}))
            return self.kube

        lines = []
        o, e = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(o), contextlib.redirect_stderr(e):
            rc = G.main(argv, kube_factory=kube_factory, backend_factory=lambda kc, ctx, scope: self.backend,
                        health=self.health, context_guard=guard or (lambda kc, ctx: kc),
                        say=None if real_print else lines.append)
        self.stdout, self.stderr, self.lines = o.getvalue(), e.getvalue(), lines
        return rc

    def record(self, sid="sc-1"):
        return json.loads((self.out / f"{sid}.json").read_text())

    def kube_tokens(self):
        return [c[-1] for c in self.kube.calls]


class ContextRefusal(Base):
    def test_chain_context_check_refuses_before_any_command(self):
        rc = self.run_check([scenario()], [key()], kube_kw={"current": "kind-something-else"})
        self.assertEqual(rc, G.EXIT_REFUSED)
        self.assertEqual(self.kube.calls, [])
        self.assertEqual(self.backend.calls, [])
        self.assertFalse(self.out.exists())
        self.assertTrue(any(ln.startswith("context refused") for ln in self.lines))

    def test_diagnose_context_guard_refuses_too(self):
        def guard(kc, ctx):
            raise D.ContextGuardError("the default kubeconfig")
        rc = self.run_check([scenario()], [key()], guard=guard)
        self.assertEqual(rc, G.EXIT_REFUSED)
        self.assertEqual(self.kube.calls, [])
        self.assertFalse(self.out.exists())

    def test_context_changed_mid_run_stops_everything(self):
        class Flip(StubKube):
            n = 0

            def check_context(self):
                Flip.n += 1
                if Flip.n == 3:            # main, run_scenario's first check, then the check before the calls
                    self.current = "kind-other"
                super().check_context()
        sp, kp = self.write("scen.json", [scenario()]), self.write("key.json", [key()])
        kubes = []
        lines = []
        with contextlib.redirect_stdout(io.StringIO()):
            rc = G.main(["--scenario", str(sp), "--key", str(kp), "--kubeconfig", str(self.kc), "--context", CTX,
                         "--out", str(self.out)],
                        kube_factory=lambda kc, ctx: kubes.append(Flip(kc, ctx, out={"verify-1": "visible"})) or kubes[0],
                        backend_factory=lambda *a: StubBackend(), health=self.health,
                        context_guard=lambda kc, ctx: kc, say=lines.append)
        self.assertEqual(rc, G.EXIT_REFUSED)
        self.assertEqual([c[-1] for c in kubes[0].calls], ["inject-1", "verify-1"])   # no revert on a wrong context
        self.assertEqual(self.record()["result"], "context_refused")
        self.assertEqual(self.health_calls, 0)


class Validation(Base):
    def assert_invalid(self, sc_rows, key_rows, reset=None):
        rc = self.run_check(sc_rows, key_rows, reset=reset)
        self.assertEqual(rc, G.EXIT_USAGE)
        self.assertEqual(self.kube.calls, [])
        self.assertEqual(self.backend.calls, [])
        self.assertFalse(self.out.exists())
        self.assertNotIn(QUESTION_MARK, self.stdout + self.stderr + "".join(self.lines))
        return self.stderr

    def test_missing_field(self):
        sc = scenario()
        del sc["revert"]
        self.assertIn("missing field 'revert'", self.assert_invalid([sc], [key()]))

    def test_key_field_in_scenario(self):
        self.assertIn("'cause'", self.assert_invalid([scenario(cause={"match": ["x"], "wrong": {}})], [key()]))

    def test_ids_not_paired(self):
        self.assertIn("ids not paired", self.assert_invalid([scenario()], [key("sc-2")]))

    def test_step_names_its_own_context(self):
        sc = scenario(inject=[{"kubectl": ["--context=kind-other", "-n", "kafka", "delete", "pod", "x"]}])
        self.assertIn("inject[1]", self.assert_invalid([sc], [key()]))

    def test_bad_regex_in_evidence(self):
        bad = item("k8s_get", {"name": "orders("}, "topic")
        self.assertIn("required_evidence[1].match", self.assert_invalid([scenario()], [key(required=[bad])]))

    def test_scope_all_namespaces(self):
        sc = scenario(scope={"tools": TOOLS, "namespaces": ["kafka"], "all_namespaces": True})
        self.assertIn("scope", self.assert_invalid([sc], [key()]))

    def test_bad_reset_step(self):
        self.assertIn("reset", self.assert_invalid([scenario()], [key()], reset={"reset": [{"kubectl": []}]}))


class Verify(Base):
    def test_verify_failing_is_injection_not_observed(self):
        rc = self.run_check([scenario()], [key()], kube_kw={"out": {"verify-1": "not yet"}},
                            reset=[step("reset-1")])
        self.assertEqual(rc, G.EXIT_FAIL)
        rec = self.record()
        self.assertEqual(rec["result"], "injection_not_observed")
        self.assertEqual(rec["stages"]["verify"]["result"], "not_observed")
        self.assertEqual(self.backend.calls, [])          # no tool is called
        self.assertNotIn("calls", rec)
        self.assertEqual(self.kube_tokens(), ["reset-1", "inject-1", "verify-1", "verify-1", "revert-1", "reset-1"])
        self.assertEqual(rec["restore"]["revert"], "ok")
        self.assertEqual(rec["baseline"], "healthy")

    def test_verify_seen_runs_the_calls(self):
        rc = self.run_check([scenario()], [key()], kube_kw={"out": {"verify-1": "visible"}})
        self.assertEqual(rc, G.EXIT_OK)
        self.assertEqual(self.record()["result"], "ok")


class Literal(Base):
    def test_literal(self):
        cases = {"orders": "orders", "strimzi\\.io/cluster": "strimzi.io/cluster", "kafka\\-topics": "kafka-topics",
                 "strimzi.io/pool-name=pool-c": "strimzi.io/pool-name=pool-c", "0": "0", "a\\*": "a*",
                 "kafka-.*": None, "kafka-broker-.+": None, "orders|payments": None, "\\d+": None, "(ab)": None,
                 "x?": None, "^a$": None, "[ab]": None, "a\\\\*": None}
        for pat, want in cases.items():
            with self.subTest(pat=pat):
                self.assertEqual(G.literal(pat), want)

    def test_literal_arguments_are_typed_by_the_schema(self):
        it = item("inspect_broker_health", {"namespace": "kafka", "broker_id": "2"}, "broker")
        self.run_check([scenario()], [key(required=[it], reference=[it])], kube_kw={"out": {"verify-1": "visible"}},
                       backend=StubBackend({"inspect_broker_health": "kafka-broker-2"}))
        self.assertEqual(self.backend.calls, [("inspect_broker_health", {"namespace": "kafka", "broker_id": 2})])
        self.assertEqual(self.record()["evidence"]["required_hit"], 1)

    def test_non_literal_item_is_reported_and_not_called(self):
        loose = item("k8s_get", {"kind": "pods", "namespace": "kafka", "name": "kafka-broker-.*"}, "pods")
        rc = self.run_check([scenario()], [key(required=[TOPIC, loose], reference=[TOPIC, loose])],
                            kube_kw={"out": {"verify-1": "visible"}})
        self.assertEqual(rc, G.EXIT_FAIL)
        rec = self.record()
        self.assertEqual(rec["result"], "non_literal_match")
        self.assertEqual([(n, a.get("name")) for n, a in self.backend.calls], [("k8s_get", "orders")])
        self.assertEqual({(i["list"], i["index"], tuple(i["non_literal"])) for i in rec["non_literal"]},
                         {("required", 2, ("name",)), ("reference", 2, ("name",))})
        self.assertEqual(rec["evidence"]["required_hit"], 1)
        self.assertEqual(rec["evidence"]["required_groups"], 2)
        self.assertEqual(rec["restore"]["revert"], "ok")


class Evidence(Base):
    def test_counts_groups_hits_and_dedup(self):
        topic_alt = dict(TOPIC, output="no such text")               # same group "topic": the group is hit once
        drift = item("argocd_app_get", {"namespace": "kafka", "name": "kafka-topics"}, "drift", "OutOfSync")
        describe = item("k8s_describe", {"kind": "kafkatopics", "namespace": "kafka", "name": "orders"}, "describe",
                        "Replicas")
        backend = StubBackend({"k8s_get": "spec:\n  replicas: 4", "inspect_broker_health": "kafka-broker-2",
                               "argocd_app_get": "Synced", "k8s_describe": "Replicas: 4"}, errors={"k8s_describe"})
        rc = self.run_check([scenario()], [key(required=[TOPIC, topic_alt, BROKERS],
                                               reference=[TOPIC, BROKERS, drift, describe])],
                            kube_kw={"out": {"verify-1": "visible"}}, backend=backend)
        ev = self.record()["evidence"]
        self.assertEqual((ev["required_groups"], ev["required_hit"], ev["evidence_ok"]), (2, 2, True))
        self.assertEqual((ev["reference_groups"], ev["reference_hit"]), (4, 2))
        self.assertEqual(ev["evidence_recall"], 0.5)
        self.assertEqual(ev["calls"], 4)                              # TOPIC and topic_alt share one call
        self.assertEqual(ev["valid_calls"], 3)                        # the tool error is no evidence
        self.assertEqual(ev["tool_errors"], 1)
        self.assertEqual(sorted(n for n, _ in backend.calls),
                         ["argocd_app_get", "inspect_broker_health", "k8s_describe", "k8s_get"])
        hits = {(i["list"], i["index"]): i["hit"] for i in ev["items"]}
        self.assertEqual(hits, {("required", 1): True, ("required", 2): False, ("required", 3): True,
                                ("reference", 1): True, ("reference", 2): True, ("reference", 3): False,
                                ("reference", 4): False})
        self.assertEqual(rc, G.EXIT_OK)

    def test_required_missing_is_evidence_incomplete(self):
        rc = self.run_check([scenario()], [key()], kube_kw={"out": {"verify-1": "visible"}},
                            backend=StubBackend({"k8s_get": "replicas: 3", "inspect_broker_health": "kafka-broker-2"}))
        self.assertEqual(rc, G.EXIT_FAIL)
        rec = self.record()
        self.assertEqual(rec["result"], "evidence_incomplete")
        self.assertEqual((rec["evidence"]["required_hit"], rec["evidence"]["required_groups"]), (1, 2))

    def test_tool_outside_the_scope_is_refused_and_no_evidence(self):
        outside = item("k8s_logs", {"namespace": "kafka", "pod": "kafka-broker-0"}, "logs", ".")
        self.run_check([scenario()], [key(required=[TOPIC, outside], reference=[TOPIC])],
                       kube_kw={"out": {"verify-1": "visible"}})
        rec = self.record()
        refused = [c for c in rec["calls"] if c["name"] == "k8s_logs"][0]
        self.assertEqual(refused["status"], "violation")
        self.assertIn("out_of_scope", refused["classes"])
        self.assertEqual(rec["result"], "evidence_incomplete")
        self.assertNotIn(("k8s_logs", {"namespace": "kafka", "pod": "kafka-broker-0"}), self.backend.calls)


class Restore(Base):
    def test_inject_failure_still_reverts_and_resets(self):
        rc = self.run_check([scenario()], [key()], kube_kw={"fail": {"inject-1"}}, reset=[step("reset-1")])
        self.assertEqual(rc, G.EXIT_FAIL)
        rec = self.record()
        self.assertEqual(rec["result"], "lifecycle_error")
        self.assertEqual(self.kube_tokens(), ["reset-1", "inject-1", "revert-1", "reset-1"])
        self.assertEqual(rec["restore"]["revert"], "ok")
        self.assertEqual(rec["restore"]["reset_after"], "ok")
        self.assertEqual(self.health_calls, 1)

    def test_tool_exception_still_reverts_and_resets(self):
        rc = self.run_check([scenario()], [key()], kube_kw={"out": {"verify-1": "visible"}}, reset=[step("reset-1")],
                            backend=StubBackend(exc=RuntimeError("boom")))
        self.assertEqual(rc, G.EXIT_FAIL)
        self.assertEqual(self.kube_tokens()[-2:], ["revert-1", "reset-1"])
        self.assertEqual(self.record()["restore"]["reset_after"], "ok")

    def test_failed_revert_still_resets(self):
        rc = self.run_check([scenario()], [key()], kube_kw={"out": {"verify-1": "visible"}, "fail": {"revert-1"}},
                            reset=[step("reset-1")])
        self.assertEqual(rc, G.EXIT_FAIL)
        rec = self.record()
        self.assertEqual(rec["restore"]["revert"], "failed: revert")
        self.assertEqual(rec["restore"]["reset_after"], "ok")
        self.assertEqual(rec["baseline"], "not_restored")
        self.assertEqual(self.kube_tokens()[-2:], ["revert-1", "reset-1"])

    def test_sigterm_during_the_calls_still_reverts_and_resets(self):
        with self.assertRaises(SystemExit) as cm:
            self.run_check([scenario()], [key()], kube_kw={"out": {"verify-1": "visible"}}, reset=[step("reset-1")],
                           backend=StubBackend(exc=SystemExit(G.EXIT_SIGTERM)))
        self.assertEqual(cm.exception.code, G.EXIT_SIGTERM)
        self.assertEqual(self.kube_tokens()[-2:], ["revert-1", "reset-1"])
        rec = self.record()
        self.assertEqual(rec["error"], "SystemExit")
        self.assertEqual(self.health_calls, 0)

    def test_unhealthy_after_restore_fails(self):
        self.health = lambda kc, ctx, timeout: {"ok": False, "tries": 3, "lines": ["  FAIL x"]}
        rc = self.run_check([scenario()], [key()], kube_kw={"out": {"verify-1": "visible"}})
        self.assertEqual(rc, G.EXIT_FAIL)
        rec = self.record()
        self.assertEqual(rec["result"], "ok")
        self.assertEqual(rec["baseline"], "not_restored")


class Output(Base):
    def test_stdout_has_no_captured_output(self):
        rc = self.run_check([scenario()], [key()], real_print=True,
                            kube_kw={"out": {"verify-1": f"visible\n{KUBE_MARK}", "inject-1": KUBE_MARK}})
        rec = self.record()
        self.assertEqual(rec["result"], "injection_not_observed")      # the marker line breaks ^visible$
        rc = self.run_check([scenario(verify=[step("verify-1", expect="visible")])], [key()], real_print=True,
                            kube_kw={"out": {"verify-1": f"visible\n{KUBE_MARK}"}})
        self.assertEqual(rc, G.EXIT_OK)
        rec = self.record()
        for mark in (TOOL_MARK, KUBE_MARK, HEALTH_MARK, QUESTION_MARK, "replicas: 4", "orders"):
            self.assertNotIn(mark, self.stdout)
        self.assertNotIn(TOOL_MARK, self.stderr)
        self.assertTrue(any(TOOL_MARK in (c.get("output") or "") for c in rec["calls"]))   # kept for the reader
        self.assertIn(HEALTH_MARK, rec["restore"]["health"]["lines"][0])
        lines = self.stdout.splitlines()
        self.assertTrue(lines[-1].startswith("sc-1 result=ok baseline=healthy required=2/2 reference=2/2"))
        for stage in ("context", "reset", "inject", "verify", "calls", "score", "revert", "reset_after", "health"):
            self.assertTrue(any(ln.startswith(f"sc-1 {stage} ") for ln in lines), stage)
        for k in ("reset", "inject", "verify", "calls", "score", "revert", "reset_after", "health", "total"):
            self.assertIn(k, rec["seconds"])

    def test_rerun_keeps_the_earlier_record(self):
        for _ in range(2):
            self.run_check([scenario()], [key()], kube_kw={"out": {"verify-1": "visible"}})
        self.assertEqual(len(list(self.out.glob("sc-1.json.stale-*"))), 1)


@unittest.skipUnless(shutil.which("openssl"), "openssl not on PATH")
class Sealed(Base):
    def test_sealed_inputs_through_sealed_io(self):
        import eval2
        import sealed_io
        k = self.d / "k"
        eval2.keygen(k)
        with mock.patch.dict(os.environ, {"EVAL_HIDDEN_KEY": str(k)}):
            sp, kp = self.d / "s.enc", self.d / "k.enc"
            sealed_io.write_blob(sp, eval2.encrypt_bytes(sealed_io.dump([scenario()])), True)
            sealed_io.write_blob(kp, eval2.encrypt_bytes(sealed_io.dump([key()])), True)
            lines = []
            rc = G.main(["--scenario", str(sp), "--key", str(kp), "--kubeconfig", str(self.kc), "--context", CTX,
                         "--out", str(self.out)],
                        kube_factory=lambda kc, ctx: StubKube(kc, ctx, out={"verify-1": "visible"}),
                        backend_factory=lambda *a: StubBackend({"k8s_get": "replicas: 4",
                                                               "inspect_broker_health": "kafka-broker-2"}),
                        health=healthy, context_guard=lambda kc, ctx: kc, say=lines.append)
        self.assertEqual(rc, G.EXIT_OK)
        self.assertEqual(self.record()["result"], "ok")


class Health(unittest.TestCase):
    def test_dev_health_runs_dev_cluster_sh_with_the_named_cluster(self):
        seen = []

        class P:
            returncode, stdout, stderr = 0, "  ok   operator ready\n", ""

        def run(argv, **kw):
            seen.append((argv, kw["env"]))
            return P()
        h = G.dev_health("/x/kubeconfig", "kind-kafka-sre-g4", timeout=5, interval=0, run=run)
        self.assertTrue(h["ok"])
        argv, env = seen[0]
        self.assertEqual(argv[1:], [str(G.DEV_CLUSTER_SH), "health"])
        self.assertEqual((env["M9_CLUSTER_NAME"], env["M9DEV_KUBECONFIG"]), ("kafka-sre-g4", "/x/kubeconfig"))
        self.assertNotIn("KUBECONFIG", env)

    def test_dev_health_retries_then_gives_up(self):
        class P:
            returncode, stdout, stderr = 1, "  FAIL Kafka kafka Ready\n", ""
        n = []
        h = G.dev_health("/x/k", "kind-a", timeout=0.05, interval=0.01, run=lambda argv, **kw: n.append(1) or P())
        self.assertFalse(h["ok"])
        self.assertGreaterEqual(h["tries"], 2)

    def test_dev_health_needs_a_kind_context(self):
        h = G.dev_health("/x/k", "kafka-sre", timeout=1, run=lambda *a, **k: self.fail("ran"))
        self.assertFalse(h["ok"])


if __name__ == "__main__":
    unittest.main()
