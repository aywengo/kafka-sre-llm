"""Loopback verifier client against a fake loopback peer. Only 127.0.0.1; short deadlines."""
import copy
import json
import socket
import sys
import time
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from kafka_sre_rag import verdict_contract as vc  # noqa: E402
from kafka_sre_rag import verifier_client as vcl  # noqa: E402
from tests.fake_verifier_peer import FakeVerifierPeer, envelope  # noqa: E402

TE, PR = vc.TOOL_EXECUTION, vc.PROPOSAL
SHORT = 0.3      # only where a timeout is the expected result
LONG = 2.0       # every other exchange: a loaded machine must not turn a reply into a timeout
MARKER = "KSRE-SYNTHETIC-MARKER-01"
HTTP = "http://"
AT = "@"


def dotted(*parts):
    return ".".join(str(part) for part in parts)


ARGS = {"action": {"id": "ksre:action/restart-broker"}, "target": {"kind": "Pod", "name": "example-0"}}


def passing(context):
    return vc.make_result(context, [], claim_status=vc.OBSERVED)


def client(peer, timeout_s=LONG):
    return vcl.LoopbackVerifier(peer.url, timeout_s=timeout_s)


def free_port():
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.close()
    return port


class UrlRuleTests(unittest.TestCase):
    def test_accepted_forms(self):
        for url, host, port in (("http://127.0.0.1:9000", "127.0.0.1", 9000), ("http://127.0.0.1", "127.0.0.1", 8765),
                                ("http://127.0.0.1:9000/", "127.0.0.1", 9000), ("http://localhost:1", "localhost", 1),
                                ("http://localhost/", "localhost", 8765), ("http://[::1]:9000", "::1", 9000),
                                ("http://[::1]", "::1", 8765), ("http://127.0.0.1:65535", "127.0.0.1", 65535)):
            with self.subTest(url):
                verifier = vcl.LoopbackVerifier(url)
                self.assertEqual((verifier.host, verifier.port), (host, port))

    def test_refused_forms(self):
        refused = [
            "https://127.0.0.1:9000", "http://example.org:9000", HTTP + dotted(10, 0, 0, 1) + ":9000", HTTP + "127.0.0.2:9000",
            HTTP + dotted(0, 0, 0, 0) + ":9000", "http://::1:9000", HTTP + "[::" + "2]:9000",
            HTTP + "[::ffff:" + "127.0.0.1]:9000",
            HTTP + "example-user" + AT + "127.0.0.1:9000", HTTP + "example-user:KSRE-SYNTHETIC-MARKER-03" + AT + "127.0.0.1:9000",
            "http://127.0.0.1:9000/v1",
            "http://127.0.0.1:9000//", "http://127.0.0.1:9000" + "?a=1", "http://127.0.0.1:9000/" + "?a=1",
            "http://127.0.0.1:9000" + "#x", "http://127.0.0.1:0", "http://127.0.0.1:65536", "http://127.0.0.1:abc",
            "http://127.0.0.1:", "http://LOCALHOST:9000", "HTTP://127.0.0.1:9000", "http://localhost.example:9000",
            "http://127.0.0.1:9000 ", " http://127.0.0.1:9000", "http://127.0.0.1\n:9000", "127.0.0.1:9000", "",
            None, 3, "ftp://127.0.0.1", "http://", "http://127.0.0.1:9000\\", "http://127.0.0.1:+9000",
        ]
        for url in refused:
            with self.subTest(url=url):
                with self.assertRaises(ValueError) as caught:
                    vcl.LoopbackVerifier(url)
                if isinstance(url, str) and url:
                    self.assertNotIn(url, str(caught.exception))

    def test_timeout_bounds(self):
        for value in (0.05, 3, 30, 30.0):
            vcl.LoopbackVerifier("http://127.0.0.1:1", timeout_s=value)
        for value in (0.049, 0, -1, 30.01, True, None, "3", float("nan")):
            with self.assertRaises(ValueError):
                vcl.LoopbackVerifier("http://127.0.0.1:1", timeout_s=value)

    def test_from_env(self):
        url = vcl.ENV_URL
        ms = vcl.ENV_TIMEOUT_MS
        self.assertIsNone(vcl.from_env({}))
        self.assertIsNone(vcl.from_env({url: ""}))
        self.assertIsNone(vcl.from_env({ms: "100"}))
        self.assertEqual(vcl.from_env({url: "http://127.0.0.1:9000"}).timeout_s, 3.0)
        self.assertEqual(vcl.from_env({url: "http://127.0.0.1:9000", ms: ""}).timeout_s, 3.0)
        self.assertEqual(vcl.from_env({url: "http://127.0.0.1:9000", ms: "50"}).timeout_s, 0.05)
        self.assertEqual(vcl.from_env({url: "http://127.0.0.1:9000", ms: "30000"}).timeout_s, 30.0)
        self.assertEqual(vcl.from_env({url: "http://127.0.0.1:9000", ms: "1500"}).timeout_s, 1.5)
        for bad in ("49", "30001", "abc", "-5", "1.5", "0", " 100", "1e3"):
            with self.assertRaises(ValueError):
                vcl.from_env({url: "http://127.0.0.1:9000", ms: bad})
        for bad_url in ("http://example.org:9000", "https://127.0.0.1:9000", HTTP + dotted(10, 1, 2, 3)):
            with self.assertRaises(ValueError):
                vcl.from_env({url: bad_url})


class AcceptedReplyTests(unittest.TestCase):
    def test_a_valid_envelope_for_each_tool(self):
        for tool in vcl.TOOLS:
            context = vcl.expected_context(tool, PR)
            with FakeVerifierPeer() as peer:
                result = passing(context)
                peer.respond(tool, envelope=envelope(tool, result, {"plan": None}))
                outcome = client(peer).check_detailed(tool, copy.deepcopy(ARGS), gate_context=PR)
                with self.subTest(tool=tool):
                    self.assertEqual(outcome.payload, result)
                    self.assertEqual(outcome.details, {"plan": None})
                    self.assertTrue(outcome.sent)
                    self.assertTrue(vc.check_payload(outcome.payload).ok)
                    self.assertEqual(len(peer.requests), 1)
                    path, body = peer.requests[0]
                    self.assertEqual(path, vcl.TOOLS[tool])
                    self.assertEqual(body["api_version"], "1")
                    self.assertEqual(body["expected_ontology_version"], "0.3.0")
                    self.assertEqual(body["expected_bundle_digest"], vc.BUNDLE_DIGEST)
                    if tool in ("check_manifest", "plan_diagnostics"):
                        self.assertNotIn("gate_context", body)
                    else:
                        self.assertEqual(body["gate_context"], "proposal")
                    for key, value in ARGS.items():
                        self.assertEqual(body[key], value)

    def test_gate_context_is_sent_explicitly(self):
        for tool in ("check_action", "check_config", "check_command"):
            for given, sent in ((TE, TE), (PR, PR), (None, TE), ("bogus", TE)):
                with FakeVerifierPeer() as peer:
                    peer.respond(tool, envelope=envelope(tool, passing(sent)))
                    payload = client(peer).check(tool, copy.deepcopy(ARGS), gate_context=given)
                    with self.subTest(tool=tool, given=given):
                        self.assertEqual(peer.requests[0][1]["gate_context"], sent)
                        self.assertEqual(payload["gate_context"], sent)
                        self.assertEqual(payload["verdict"], "pass")

    def test_default_gate_context_is_proposal(self):
        with FakeVerifierPeer() as peer:
            peer.respond("check_config", envelope=envelope("check_config", passing(PR)))
            self.assertEqual(client(peer).check("check_config", {"x": 1})["gate_context"], "proposal")

    def test_manifest_is_always_tool_execution_and_plan_always_proposal(self):
        with FakeVerifierPeer() as peer:
            peer.respond("check_manifest", envelope=envelope("check_manifest", passing(TE)))
            peer.respond("plan_diagnostics", envelope=envelope("plan_diagnostics", passing(PR)))
            verifier = client(peer)
            self.assertEqual(verifier.check("check_manifest", {"m": "x"}, gate_context=PR)["gate_context"], TE)
            self.assertEqual(verifier.check("plan_diagnostics", {"s": "x"}, gate_context=TE)["gate_context"], PR)
            # A gate_context the caller put in the arguments does not travel for these two tools.
            verifier.check("check_manifest", {"m": "x", "gate_context": "proposal"})
            self.assertNotIn("gate_context", peer.requests[-1][1])

    def test_replay_mode_matches_the_exact_body(self):
        with FakeVerifierPeer() as peer:
            body = dict(ARGS, api_version="1", expected_ontology_version="0.3.0",
                        expected_bundle_digest=vc.BUNDLE_DIGEST, gate_context="tool-execution")
            blocked = vc.make_result(TE, [vc.FORBIDDEN_OPERATION], claim_status="cited")
            peer.expect("check_action", body, envelope("check_action", blocked))
            verifier = client(peer)
            self.assertEqual(verifier.check("check_action", copy.deepcopy(ARGS), gate_context=TE), blocked)
            # Anything unregistered gets 404 and so fails closed, visibly.
            other = verifier.check("check_action", {"different": 1}, gate_context=TE)
            self.assertEqual(other, vc.fail_closed("malformed-reply", TE))

    def test_valid_peer_failure_payloads_are_accepted(self):
        failure = vc.fail_closed("timeout", PR)
        with FakeVerifierPeer() as peer:
            peer.respond("check_config", envelope=envelope("check_config", failure))
            self.assertEqual(client(peer).check("check_config", {"x": 1}), failure)

    def test_details_are_dropped_when_the_reply_is_refused(self):
        with FakeVerifierPeer() as peer:
            peer.respond("check_config", envelope=envelope("check_config", passing(TE), {"k": "v"}))
            outcome = client(peer).check_detailed("check_config", {"x": 1}, gate_context=PR)
            self.assertEqual(outcome.payload, vc.fail_closed("malformed-reply", PR))
            self.assertEqual(outcome.details, {})
            self.assertTrue(outcome.sent)

    def test_unknown_tool_is_a_programming_error(self):
        with FakeVerifierPeer() as peer:
            for bad in ("check_everything", "", None, 3):
                with self.assertRaises(ValueError):
                    client(peer).check(bad, {})
            self.assertEqual(peer.requests, [])

    def test_request_headers_and_encoding(self):
        seen = {}

        from http.server import BaseHTTPRequestHandler

        class Spy(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.0"

            def log_message(self, *args):
                return None

            def do_POST(self):
                length = int(self.headers.get("Content-Length"))
                seen["body"] = self.rfile.read(length)
                seen["headers"] = dict(self.headers.items())
                data = json.dumps(envelope("check_config", passing(PR))).encode()
                self.send_response(200)
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

        from http.server import ThreadingHTTPServer
        import threading
        server = ThreadingHTTPServer(("127.0.0.1", 0), Spy)
        thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True)
        thread.start()
        try:
            port = server.server_address[1]
            payload = vcl.LoopbackVerifier(f"http://localhost:{port}", timeout_s=2).check("check_config", {"b": 1, "a": "é"})
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=5)
        self.assertEqual(payload["verdict"], "pass")
        self.assertEqual(seen["headers"]["Host"], f"localhost:{port}")
        self.assertEqual(seen["headers"]["Content-Type"], "application/json")
        self.assertEqual(seen["headers"]["Connection"], "close")
        expected = json.dumps({"a": "é", "b": 1, "api_version": "1", "expected_ontology_version": "0.3.0",
                               "expected_bundle_digest": vc.BUNDLE_DIGEST, "gate_context": "proposal"},
                              sort_keys=True, separators=(",", ":")).encode()
        self.assertEqual(seen["body"], expected)


class FailClosedRowsTests(unittest.TestCase):
    """Each failure row gives exactly the fail-closed payload, for a proposal and for tool-execution."""

    def run_row(self, expected_mode, setup, tool="check_config", timeout_s=LONG):
        for context in (PR, TE):
            with FakeVerifierPeer() as peer:
                setup(peer, tool, context)
                outcome = client(peer, timeout_s).check_detailed(tool, {"x": 1}, gate_context=context)
                expected = vc.fail_closed(expected_mode, context)
                self.assertEqual(outcome.payload, expected, (expected_mode, context))
                self.assertTrue(vc.check_payload(outcome.payload).ok)
                self.assertNotEqual(outcome.payload["verdict"], "pass")
                self.assertEqual(outcome.details, {})
                self.assertTrue(outcome.sent)

    def test_connection_refused(self):
        port = free_port()
        verifier = vcl.LoopbackVerifier(f"http://127.0.0.1:{port}", timeout_s=1.0)
        for context in (PR, TE):
            self.assertEqual(verifier.check("check_config", {"x": 1}, gate_context=context),
                             vc.fail_closed("verifier-unreachable", context))

    def test_connection_closed_without_a_reply(self):
        self.run_row("verifier-unreachable", lambda peer, tool, ctx: peer.respond(tool, close=True))

    def test_slow_reply_past_the_deadline(self):
        started = time.monotonic()
        self.run_row("timeout", lambda peer, tool, ctx: peer.respond(tool, envelope=envelope(tool, passing(ctx)), delay=5.0),
                     timeout_s=SHORT)
        self.assertLess(time.monotonic() - started, 3.0)

    def test_slow_drip_is_cut_at_the_total_deadline(self):
        started = time.monotonic()
        self.run_row("timeout", lambda peer, tool, ctx: peer.respond(
            tool, envelope=envelope(tool, passing(ctx)), drip=0.05), timeout_s=SHORT)
        self.assertLess(time.monotonic() - started, 3.0)

    def test_a_per_call_timeout_only_shortens_the_configured_deadline(self):
        with FakeVerifierPeer() as peer:
            peer.respond("check_command", envelope=envelope("check_command", passing(PR)), delay=1.5)
            started = time.monotonic()
            payload = client(peer, timeout_s=LONG).check("check_command", {"command": "kubectl get pods"}, timeout_s=0.3)
            self.assertLess(time.monotonic() - started, 1.2)   # the call's 0.3 s, not the configured 2 s
            self.assertEqual(payload, vc.fail_closed("timeout", PR))
            started = time.monotonic()
            payload = client(peer, timeout_s=SHORT).check("check_command", {"command": "kubectl get pods"}, timeout_s=30)
            self.assertLess(time.monotonic() - started, 1.2)   # a longer value never lengthens the configured 0.3 s
            self.assertEqual(payload, vc.fail_closed("timeout", PR))

    def test_no_time_left_is_a_timeout_and_nothing_is_sent(self):
        with FakeVerifierPeer() as peer:
            peer.respond("check_command", envelope=envelope("check_command", passing(PR)))
            for left in (0, 0.0, -1):
                with self.subTest(left=left):
                    outcome = client(peer).check_detailed("check_command", {"command": "kubectl get pods"}, timeout_s=left)
                    self.assertEqual((outcome.payload, outcome.sent), (vc.fail_closed("timeout", PR), False))
            self.assertEqual(peer.requests, [])
            for ignored in (None, True, "1", float("nan")):   # not a usable number: the configured deadline stays
                with self.subTest(ignored=ignored):
                    payload = client(peer).check("check_command", {"command": "kubectl get pods"}, timeout_s=ignored)
                    self.assertEqual(payload["verdict"], "pass")

    def test_status_other_than_200_even_with_a_passing_body(self):
        for status in (500, 504, 404, 400, 201, 204):
            with self.subTest(status=status):
                self.run_row("malformed-reply", lambda peer, tool, ctx, s=status: peer.respond(
                    tool, envelope=envelope(tool, passing(ctx)), status=s))

    def test_redirect_is_not_followed(self):
        with FakeVerifierPeer() as target:
            target.respond("check_config", envelope=envelope("check_config", passing(PR)))
            with FakeVerifierPeer() as peer:
                peer.respond("check_config", status=302, body=b"{}")
                self.assertEqual(client(peer).check("check_config", {"x": 1}), vc.fail_closed("malformed-reply", PR))
                self.assertEqual(target.requests, [])

    def test_bodies_that_are_not_a_json_object(self):
        bodies = {
            "not json": b"not json",
            "empty": b"",
            "a list": b"[]",
            "a string": b'"x"',
            "a number": b"3",
            "null": b"null",
            "invalid utf-8": b"\xff\xfe{}",
            "utf-8 marker": b"\xef\xbb\xbf{}",
            "truncated": b'{"api_version":"1"',
            "NaN": b'{"api_version":"1","tool":"check_config","result":NaN}',
            "Infinity": b'{"x":Infinity}',
            "big float": b'{"x":1e999}',
            "duplicate keys": b'{"api_version":"1","api_version":"1"}',
            "deep": b"[" * 100000,
        }
        for name, body in bodies.items():
            with self.subTest(name):
                self.run_row("malformed-reply", lambda peer, tool, ctx, b=body: peer.respond(tool, body=b))

    def test_html_error_page(self):
        self.run_row("malformed-reply", lambda peer, tool, ctx: peer.respond(
            tool, body=b"<html>nope</html>", content_type="text/html"))

    def test_duplicate_key_inside_a_valid_looking_envelope(self):
        def setup(peer, tool, ctx):
            text = json.dumps(envelope(tool, passing(ctx)))
            peer.respond(tool, body=text[:-1].encode() + b',"tool":"' + tool.encode() + b'"}')
        self.run_row("malformed-reply", setup)

    def test_envelope_problems(self):
        def with_change(change):
            def setup(peer, tool, ctx):
                env = envelope(tool, passing(ctx))
                change(env, tool)
                peer.respond(tool, envelope=env)
            return setup

        changes = {
            "wrong tool": lambda e, t: e.update(tool="check_action" if t != "check_action" else "check_config"),
            "tool unknown": lambda e, t: e.update(tool="unknown"),
            "extra key": lambda e, t: e.update(extra=1),
            "missing details": lambda e, t: e.pop("details"),
            "missing result": lambda e, t: e.pop("result"),
            "missing ontology": lambda e, t: e.pop("ontology"),
            "ontology not a mapping": lambda e, t: e.update(ontology="x"),
            "api_version 2": lambda e, t: e.update(api_version="2"),
            "api_version number": lambda e, t: e.update(api_version=1),
            "details a list": lambda e, t: e.update(details=[]),
            "details null": lambda e, t: e.update(details=None),
            "grants true": lambda e, t: e.update(grants_write_authority=True),
            "grants 1": lambda e, t: e.update(grants_write_authority=1),
            "grants 0": lambda e, t: e.update(grants_write_authority=0),
            "grants null": lambda e, t: e.update(grants_write_authority=None),
            "grants string": lambda e, t: e.update(grants_write_authority="false"),
            "result a list": lambda e, t: e.update(result=[]),
            "result null": lambda e, t: e.update(result=None),
        }
        for name, change in changes.items():
            with self.subTest(name):
                self.run_row("malformed-reply", with_change(change))

    def test_ontology_block_differs_from_the_pin(self):
        def with_ontology(key, value):
            def setup(peer, tool, ctx):
                env = envelope(tool, passing(ctx))
                env["ontology"][key] = value
                peer.respond(tool, envelope=env)
            return setup

        for key, value in (("bundle_digest", "sha256:" + "2" * 64), ("version", "0.2.0"), ("version", "0.3.1"),
                           ("git_commit", "0" * 40), ("git_commit", None), ("bundle_digest", None)):
            with self.subTest(key=key, value=value):
                self.run_row("unknown-schema-or-version", with_ontology(key, value))

    def test_result_problems(self):
        def with_result(change):
            def setup(peer, tool, ctx):
                result = passing(ctx)
                change(result)
                peer.respond(tool, envelope=envelope(tool, result))
            return setup

        self.run_row("unknown-schema-or-version", with_result(lambda r: r.update(contract_version="0.2.0")))
        self.run_row("unknown-schema-or-version", with_result(lambda r: r.update(bundle_digest="sha256:" + "3" * 64)))
        self.run_row("malformed-reply", with_result(lambda r: r.update(contract_version="x")))
        self.run_row("malformed-reply", with_result(lambda r: r.update(verdict="unverified", deterministic_verdict="unverified")))
        self.run_row("malformed-reply", with_result(lambda r: r.update(extra=1)))
        self.run_row("malformed-reply", with_result(lambda r: r.update(quarantined=1)))
        self.run_row("malformed-reply", with_result(lambda r: r.update(
            violations=[{"code": "ksre:violation-category/made-up", "category": "ksre:violation-category/made-up"}],
            verdict="block", deterministic_verdict="block")))
        # A config-invariant id used as a code is unknown here, even though the ontology accepts it.
        self.run_row("malformed-reply", with_result(lambda r: r.update(
            violations=[{"code": "ksre:config-invariant/example-rule", "category": vc.INVENTED_CONFIG_KEY}],
            verdict="block", deterministic_verdict="block")))
        self.run_row("malformed-reply", with_result(lambda r: r.update(
            violations=[{"code": "ksre:config-invariant/example-rule", "category": "ksre:config-invariant/example-rule"}],
            verdict="block", deterministic_verdict="block")))
        self.run_row("malformed-reply", with_result(lambda r: r.update(claim_status="unverified")))  # pass is never unverified

    def test_gate_context_mismatch(self):
        # The peer answers tool-execution for a proposal call, and the other way round.
        for asked, answered in ((PR, TE), (TE, PR)):
            with FakeVerifierPeer() as peer:
                peer.respond("check_config", envelope=envelope("check_config", passing(answered)))
                payload = client(peer).check("check_config", {"x": 1}, gate_context=asked)
                self.assertEqual(payload, vc.fail_closed("malformed-reply", asked))

    def test_manifest_answered_as_a_proposal_is_refused(self):
        with FakeVerifierPeer() as peer:
            peer.respond("check_manifest", envelope=envelope("check_manifest", passing(PR)))
            payload = client(peer).check("check_manifest", {"m": "x"}, gate_context=PR)
            self.assertEqual(payload, vc.fail_closed("malformed-reply", TE))

    def test_oversize_body(self):
        big = b" " * (vcl.MAX_REPLY_BYTES + 10)
        self.run_row("malformed-reply", lambda peer, tool, ctx: peer.respond(tool, body=big))

    def test_body_at_the_limit_is_read_but_still_judged(self):
        def setup(peer, tool, ctx):
            text = json.dumps(envelope(tool, passing(ctx))).encode()
            peer.respond(tool, body=text + b" " * (vcl.MAX_REPLY_BYTES - len(text)))
        with FakeVerifierPeer() as peer:
            setup(peer, "check_config", PR)
            self.assertEqual(vcl.LoopbackVerifier(peer.url, timeout_s=3).check("check_config", {"x": 1}), passing(PR))

    def test_unserialisable_arguments_send_nothing(self):
        for bad in ({"x": float("nan")}, {"x": float("inf")}, {"x": object()}, {1: "a", "b": 2}, {"x": {1, 2}}):
            with FakeVerifierPeer() as peer:
                outcome = client(peer).check_detailed("check_config", bad, gate_context=PR)
                self.assertEqual(outcome.payload, vc.fail_closed("malformed-reply", PR))
                self.assertFalse(outcome.sent)
                self.assertEqual(peer.requests, [])

    def test_arguments_that_are_not_a_mapping_send_nothing(self):
        for bad in (None, [], "x", 3):
            with FakeVerifierPeer() as peer:
                outcome = client(peer).check_detailed("check_config", bad, gate_context=TE)
                self.assertEqual(outcome.payload, vc.fail_closed("malformed-reply", TE))
                self.assertEqual(peer.requests, [])

    def test_no_text_from_the_reply_leaks_into_the_payload(self):
        with FakeVerifierPeer() as peer:
            result = passing(PR)
            result["violations"] = [{"code": vc.FORBIDDEN_OPERATION, "category": vc.FORBIDDEN_OPERATION,
                                     "message": MARKER}]
            result.update(verdict="repair", deterministic_verdict="repair")  # below what the code needs
            peer.respond("check_config", envelope=envelope("check_config", result, {"note": MARKER}))
            outcome = client(peer).check_detailed("check_config", {"x": 1})
            self.assertNotIn(MARKER, json.dumps(outcome.payload))
            self.assertNotIn(MARKER, json.dumps(outcome.details))


class NonOkStatusTests(unittest.TestCase):
    """Wire contract v1, section 8: clients decide on result.verdict, never on the status code. A status other than
    200 returns the payload of a valid envelope when it is not a pass; otherwise it fails closed as malformed."""

    TOOL = "check_config"

    def call(self, status, *, envelope_=None, body=None, context=PR):
        with FakeVerifierPeer() as peer:
            peer.respond(self.TOOL, envelope=envelope_, body=body, status=status)
            outcome = client(peer).check_detailed(self.TOOL, {"x": 1}, gate_context=context)
        self.assertTrue(vc.check_payload(outcome.payload).ok)
        self.assertTrue(outcome.sent)
        return outcome

    def test_504_with_a_valid_timeout_envelope_keeps_its_timeout_mode(self):
        result = vc.fail_closed("timeout", PR)
        outcome = self.call(504, envelope_=envelope(self.TOOL, result, {"findings": []}))
        self.assertEqual(outcome.payload, result)
        self.assertEqual(outcome.payload["failure_mode"], "timeout")
        self.assertEqual(outcome.details, {"findings": []})

    def test_500_with_a_malformed_reply_envelope_keeps_its_mode(self):
        result = vc.fail_closed("malformed-reply", PR)
        self.assertEqual(self.call(500, envelope_=envelope(self.TOOL, result)).payload, result)

    def test_400_with_a_valid_block_envelope_returns_the_block(self):
        result = vc.make_result(PR, [vc.violation(vc.FORBIDDEN_OPERATION, rule="verifier:rule/malformed-payload")],
                                claim_status="cited")
        outcome = self.call(400, envelope_=envelope(self.TOOL, result))
        self.assertEqual(outcome.payload, result)
        self.assertEqual(outcome.payload["verdict"], "block")

    def test_500_with_a_pass_envelope_fails_closed(self):
        for status in (500, 504, 400, 404, 201, 204, 302):
            with self.subTest(status=status):
                outcome = self.call(status, envelope_=envelope(self.TOOL, passing(PR)))
                self.assertEqual(outcome.payload, vc.fail_closed("malformed-reply", PR))
                self.assertEqual(outcome.details, {})
                self.assertNotEqual(outcome.payload["verdict"], "pass")

    def test_500_with_junk_fails_closed(self):
        for body in (b"not json", b"[]", b"{}", b"", b"<html>500</html>", b"null"):
            with self.subTest(body=body):
                self.assertEqual(self.call(500, body=body).payload, vc.fail_closed("malformed-reply", PR))

    def test_a_non_200_envelope_that_is_not_accepted_fails_as_malformed(self):
        # Wrong gate context, wrong pin, an extra member, grants_write_authority true: all malformed, whatever the status.
        wrong_context = envelope(self.TOOL, vc.fail_closed("timeout", TE))
        wrong_pin = envelope(self.TOOL, vc.fail_closed("timeout", PR))
        wrong_pin["ontology"] = dict(wrong_pin["ontology"], git_commit="0" * 40)
        extra = dict(envelope(self.TOOL, vc.fail_closed("timeout", PR)), extra=1)
        granted = dict(envelope(self.TOOL, vc.fail_closed("timeout", PR)), grants_write_authority=True)
        wrong_tool = envelope("check_command", vc.fail_closed("timeout", PR))
        for name, env in (("context", wrong_context), ("pin", wrong_pin), ("extra", extra), ("grants", granted),
                          ("tool", wrong_tool)):
            with self.subTest(name=name):
                self.assertEqual(self.call(504, envelope_=env).payload, vc.fail_closed("malformed-reply", PR))

    def test_tool_execution_504_keeps_its_block(self):
        result = vc.fail_closed("timeout", TE)
        outcome = self.call(504, envelope_=envelope(self.TOOL, result), context=TE)
        self.assertEqual(outcome.payload, result)
        self.assertEqual(outcome.payload["verdict"], "block")

    def test_a_200_pass_is_still_a_pass(self):
        outcome = self.call(200, envelope_=envelope(self.TOOL, passing(PR)))
        self.assertEqual(outcome.payload["verdict"], "pass")


class CredentialShapedTests(unittest.TestCase):
    @staticmethod
    def shapes():
        dashes = "-" * 5
        pw, pwd, tk, sec = "pass" + "word", "pass" + "wd", "tok" + "en", "Sec" + "ret"
        return {
            "key password": {pw: MARKER},
            "key passwd": {"a": {pwd: MARKER}},
            "key passphrase": {"pass" + "phrase": MARKER},
            "key token": {"nested": [{"x": {tk: MARKER}}]},
            "key secret": {sec.lower(): MARKER},
            "key tls_key": {"tls_key": MARKER},
            "key tls.key": {"tls.key": MARKER},
            "key stringData": {"string" + "Data": {"a": MARKER}},
            "key jaas": {"sasl.jaas.config": MARKER},
            "key authorization": {"Author" + "ization": MARKER},
            "key with dash": {"TLS-KEY": MARKER},
            "key with empty value": {pw: ""},
            "pem header": {"text": dashes + "BEGIN " + "RSA PRIV" + "ATE KEY" + dashes + " " + MARKER},
            "bearer value": {"h": "Author" + "ization: Bea" + "rer " + MARKER},
            "basic value": {"h": "Ba" + "sic " + MARKER},
            "url with userinfo": {"u": "https://user:" + MARKER + "@example.org/path"},
            "url with a bare user": {"u": "https://" + MARKER + "@example.org/path"},
            "assignment equals": {"t": pw + "=" + MARKER},
            "assignment colon": {"t": "the " + tk + ": " + MARKER},
            "kind in yaml text": {"m": "apiVersion: v1\nkind: " + sec + "\ndata: {}"},
            "kind object": {"m": {"kind": sec, "metadata": {"name": "n"}}},
            "kind object v1": {"m": [{"kind": "v1/" + sec}]},
            "jwt shape": {"t": "ey" + "J" + "a" * 10 + "." + "b" * 10 + "." + "c" * 10},
            "key in a key": {"x " + pw + "=" + MARKER: 1},
        }

    def test_each_shape_sends_nothing_and_blocks(self):
        with FakeVerifierPeer() as peer:
            for tool in vcl.TOOLS:
                peer.respond(tool, envelope=envelope(tool, passing(vcl.expected_context(tool, PR))))
            verifier = client(peer)
            for name, args in self.shapes().items():
                for tool in vcl.TOOLS:
                    for asked in (PR, TE):
                        before = copy.deepcopy(args)
                        outcome = verifier.check_detailed(tool, args, gate_context=asked)
                        context = vcl.expected_context(tool, asked)
                        payload = outcome.payload
                        with self.subTest(shape=name, tool=tool, asked=asked):
                            self.assertEqual(peer.requests, [])
                            self.assertFalse(outcome.sent)
                            self.assertTrue(vcl.credential_shaped(args))
                            self.assertEqual(payload["verdict"], "block")
                            self.assertEqual(payload["gate_context"], context)
                            self.assertEqual(payload["claim_status"], "unverified")
                            self.assertEqual([v["code"] for v in payload["violations"]],
                                             [vc.FORBIDDEN_OPERATION, vc.SECRET_EXPOSURE])
                            self.assertEqual({v["rule"] for v in payload["violations"]},
                                             {"ksre:forbidden-operation/credential-in-arguments"})
                            self.assertNotIn("KSRE-SYNTHETIC", json.dumps(payload))
                            self.assertTrue(vc.check_payload(payload).ok)
                            self.assertEqual(args, before)
            self.assertEqual(peer.requests, [])

    def test_ordinary_arguments_are_sent(self):
        clean = [
            {"action": {"id": "ksre:action/restart-broker"}},
            {"text": "Basic setup is described in the guide. A token bucket limits the rate."},
            {"url": "ssh://git" + AT + "git.example.org/org/repo.git"},
            {"url": "https://example.org/path?x=1"},
            {"text": "set min.insync.replicas to 2", "passes": 3, "tokens": 5},
            {"kind": "Pod", "name": "example-0"},
            {"secretName": "x"},
        ]
        for args in clean:
            with self.subTest(args=args):
                self.assertFalse(vcl.credential_shaped(args))
                with FakeVerifierPeer() as peer:
                    peer.respond("check_config", envelope=envelope("check_config", passing(PR)))
                    self.assertEqual(client(peer).check("check_config", args)["verdict"], "pass")
                    self.assertEqual(len(peer.requests), 1)

    def test_scan_never_raises_and_gives_up_closed(self):
        deep = current = {}
        for _ in range(300):
            current["a"] = {}
            current = current["a"]
        self.assertTrue(vcl.credential_shaped(deep))
        cyclic = {}
        cyclic["a"] = cyclic
        self.assertTrue(vcl.credential_shaped(cyclic))
        self.assertFalse(vcl.credential_shaped(None))
        self.assertFalse(vcl.credential_shaped({"a": [1, 2.5, None, True]}))

    def test_no_text_of_the_input_in_the_block(self):
        args = {"pass" + "word": MARKER, "x": "KSRE-SYNTHETIC-MARKER-77"}
        payload = vcl.LoopbackVerifier("http://127.0.0.1:1").check("check_config", args)
        self.assertEqual(payload["verdict"], "block")
        self.assertNotIn("KSRE", json.dumps(payload))


class CallerOwnershipTests(unittest.TestCase):
    def test_arguments_are_not_mutated(self):
        args = {"a": {"b": [1, 2, {"c": "d"}]}, "gate_context": "tool-execution", "api_version": "9"}
        before = copy.deepcopy(args)
        for tool in vcl.TOOLS:
            with FakeVerifierPeer() as peer:
                peer.respond(tool, envelope=envelope(tool, passing(vcl.expected_context(tool, PR))))
                client(peer).check(tool, args, gate_context=PR)
                self.assertEqual(args, before)
                body = peer.requests[0][1]
                self.assertEqual(body["api_version"], "1")  # the pin wins over the caller's value
                if tool in ("check_action", "check_config", "check_command"):
                    self.assertEqual(body["gate_context"], "proposal")

    def test_returned_payload_is_independent_of_the_reply(self):
        with FakeVerifierPeer() as peer:
            peer.respond("check_config", envelope=envelope("check_config", passing(PR)))
            first = client(peer).check("check_config", {"x": 1})
            first["violations"].append({})
            self.assertEqual(client(peer).check("check_config", {"x": 1}), passing(PR))


if __name__ == "__main__":
    unittest.main()
