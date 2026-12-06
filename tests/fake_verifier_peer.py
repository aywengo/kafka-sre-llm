"""A loopback HTTP peer for tests of `kafka_sre_rag.verifier_client`.

Test support, not a test module. It binds 127.0.0.1 on an ephemeral port, serves from a daemon
thread, writes nothing to stderr, and never reads KAFKA_SRE_VERIFIER_URL.

    with FakeVerifierPeer() as peer:
        peer.expect("check_action", body, peer_envelope("check_action", result))
        ...
        peer.requests    # [(path, parsed JSON body), ...]

Replay mode: `expect` registers the reply for a POST to the tool's route whose body equals the
given one. Any other request gets status 404 with an empty JSON object, so a test that sends
something unregistered fails closed and shows up. Misbehaviour mode: `respond` sets one route to
a fixed behaviour whatever the body is.
"""
from __future__ import annotations

import copy
import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Optional

from kafka_sre_rag import verdict_contract as vc

ROUTES = {
    "check_action": "/v1/check-action",
    "plan_diagnostics": "/v1/plan-diagnostics",
    "check_config": "/v1/check-config",
    "check_manifest": "/v1/check-manifest",
    "check_command": "/v1/check-command",
}
_TOOL_OF_PATH = {path: tool for tool, path in ROUTES.items()}


def envelope(tool: str, result: Any, details: Optional[dict] = None) -> dict:
    """A contract-v1 envelope with the pinned ontology block and grants_write_authority False."""
    return {
        "api_version": "1",
        "tool": tool,
        "result": copy.deepcopy(result),
        "details": {} if details is None else copy.deepcopy(details),
        "ontology": dict(vc.ONTOLOGY_PIN),
        "grants_write_authority": False,
    }


peer_envelope = envelope


class _Server(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def handle_error(self, request, client_address) -> None:  # nothing on stderr
        return None


class FakeVerifierPeer:
    def __init__(self) -> None:
        self.requests: list = []
        self._expected: list = []
        self._behaviour: dict = {}
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._server = _Server(("127.0.0.1", 0), self._make_handler())
        self._thread = threading.Thread(target=self._server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True)
        self._thread.start()
        self.port = self._server.server_address[1]
        self.url = f"http://127.0.0.1:{self.port}"

    # ---- registration

    def expect(self, tool: str, arguments_body: Any, envelope: Any) -> None:
        with self._lock:
            self._expected.append((ROUTES[tool], copy.deepcopy(arguments_body), copy.deepcopy(envelope)))

    def respond(
        self,
        tool: str,
        *,
        envelope: Any = None,
        body: Optional[bytes] = None,
        status: int = 200,
        delay: float = 0.0,
        drip: Optional[float] = None,
        close: bool = False,
        content_type: str = "application/json; charset=utf-8",
    ) -> None:
        """Make one route behave the same way for every request. `body` wins over `envelope`."""
        if body is None:
            body = json.dumps(envelope if envelope is not None else {}).encode("utf-8")
        with self._lock:
            self._behaviour[ROUTES[tool]] = {
                "body": body, "status": status, "delay": delay, "drip": drip,
                "close": close, "content_type": content_type,
            }

    # ---- the handler

    def _make_handler(self):
        peer = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.0"

            def log_message(self, format, *args):  # noqa: A002
                return None

            def log_error(self, format, *args):  # noqa: A002
                return None

            def do_POST(self) -> None:
                try:
                    self._post()
                except Exception:
                    pass

            def _post(self) -> None:
                length = int(self.headers.get("Content-Length") or 0)
                raw = self.rfile.read(length) if length > 0 else b""
                try:
                    parsed = json.loads(raw.decode("utf-8"))
                except Exception:
                    parsed = None
                with peer._lock:
                    peer.requests.append((self.path, parsed))
                    behaviour = peer._behaviour.get(self.path)
                    replay = None
                    for path, body, envelope in peer._expected:
                        if path == self.path and body == parsed:
                            replay = envelope
                            break
                if behaviour is None:
                    if replay is None:
                        behaviour = {"body": b"{}", "status": 404, "delay": 0.0, "drip": None,
                                     "close": False, "content_type": "application/json"}
                    else:
                        behaviour = {"body": json.dumps(replay).encode("utf-8"), "status": 200, "delay": 0.0,
                                     "drip": None, "close": False, "content_type": "application/json; charset=utf-8"}
                if behaviour["close"]:
                    return
                if behaviour["delay"] and peer._stop.wait(behaviour["delay"]):
                    return
                body = behaviour["body"]
                self.send_response_only(behaviour["status"])
                self.send_header("Content-Type", behaviour["content_type"])
                self.send_header("Content-Length", str(len(body)))
                self.send_header("Connection", "close")
                self.end_headers()
                self.wfile.flush()
                if behaviour["drip"]:
                    for index in range(len(body)):
                        self.wfile.write(body[index:index + 1])
                        self.wfile.flush()
                        if peer._stop.wait(behaviour["drip"]):
                            return
                else:
                    self.wfile.write(body)
                    self.wfile.flush()

        return Handler

    # ---- life cycle

    def close(self) -> None:
        self._stop.set()
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(timeout=5)

    def __enter__(self) -> "FakeVerifierPeer":
        return self

    def __exit__(self, *exc: Any) -> None:
        self.close()
