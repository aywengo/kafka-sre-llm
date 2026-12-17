"""Loopback /noul/probes server: the wire contract of kafka-sre-harness-local's "jev" backend.

    POST /noul/probes   {"model"?: str, "subject"?: str, "probes": [{"id": str, "question": str}, ...]}
    -> 200 {"scores": {"<id>": p_yes}, "calibrated": bool, "uncertain": ["<id>", ...]}
    GET /health         -> 200 when a versioned artifact is loaded, 503 otherwise

The harness (src/option-scorer.mjs at 9e5e51f1) sends two requests one after the other for a
mutating option (the four risk probes, then the three solves probes) and the solves probes
alone for a read. Any non-empty subset of the served probes is accepted. Each id is bound to its
exact versioned question; a different question, a duplicate id, an unknown id, an empty list,
malformed JSON and an oversized body are refused with a short JSON error that never repeats
the request, a path, a traceback or a secret.

`calibrated` is true only when the loaded artifact carries a selected calibration of every
served probe, applied here once; the harness then leaves the numbers as they are. `uncertain`
lists the requested ids whose returned probability lies in the band [lo, hi], ends included
(default [0.25, 0.75], as the harness's DEFAULT_UNCERTAINTY_BAND).

The server binds 127.0.0.1 and nothing else, reads its artifact from a local file, and makes no
outbound connection. Standard library only.
"""

from __future__ import annotations

import argparse
import json
import math
import os
import re
import sys
import threading
import unicodedata
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from typing import Dict, List, Optional, Sequence, Tuple

from . import artifact as art

LOOPBACK_HOST = "127.0.0.1"
PROBES_PATH = "/noul/probes"
HEALTH_PATH = "/health"
MAX_REQUEST_BYTES = 65536
MAX_LENGTH_DIGITS = 10  # a longer Content-Length is refused as too large before int() is called
ASCII_DIGITS = re.compile(r"[0-9]+")
MAX_SUBJECT_CHARS = 16384
MAX_MODEL_CHARS = 128
MAX_PROBES = 16
DEFAULT_UNCERTAINTY_BAND = (0.25, 0.75)
READ_TIMEOUT_SECONDS = 5.0
REQUEST_FIELDS = frozenset({"model", "subject", "probes"})
PROBE_FIELDS = frozenset({"id", "question"})

# Every error word the server can answer with, and its HTTP status. The body is {"error": word}.
ERRORS: Dict[str, int] = {
    "malformed-json": 400,
    "invalid-request": 400,
    "unknown-field": 400,
    "invalid-model": 400,
    "model-mismatch": 400,
    "invalid-subject": 400,
    "invalid-probes": 400,
    "empty-probes": 400,
    "too-many-probes": 400,
    "invalid-probe": 400,
    "unknown-probe": 400,
    "duplicate-probe": 400,
    "question-mismatch": 400,
    "bad-request": 400,
    "not-found": 404,
    "method-not-allowed": 405,
    "length-required": 411,
    "payload-too-large": 413,
    "unsupported-media-type": 415,
    "request-header-too-large": 431,
    "scorer-error": 500,
    "not-implemented": 501,
    "artifact-unavailable": 503,
}


class BindRefused(ValueError):
    pass


class RequestError(Exception):
    def __init__(self, word: str):
        super().__init__(word)
        self.word = word


def checked_band(band: Sequence[float]) -> Tuple[float, float]:
    if len(band) != 2:
        raise ValueError("uncertainty band must be two numbers")
    lo, hi = band
    for v in (lo, hi):
        if isinstance(v, bool) or not isinstance(v, (int, float)) or not math.isfinite(v):
            raise ValueError("uncertainty band must be two finite numbers")
    if not (0.0 <= lo < hi <= 1.0):
        raise ValueError("uncertainty band must satisfy 0 <= lo < hi <= 1")
    return float(lo), float(hi)


def _strict_object(pairs):
    out = {}
    for k, v in pairs:
        if k in out:
            raise RequestError("malformed-json")
        out[k] = v
    return out


def _no_constant(_name):
    raise RequestError("malformed-json")


def _plain_text(value: str) -> bool:
    """No control character but line feed and tab, and no lone surrogate. Any other character,
    including non-ASCII letters, joiners and soft hyphens the harness may send, is accepted."""
    return all(ch in "\n\t" or unicodedata.category(ch) not in ("Cc", "Cs") for ch in value)


class ProbeService:
    """The request logic, apart from HTTP. Thread-safe: the artifact is swapped as one reference."""

    def __init__(self, loaded: Optional[art.LoadedArtifact] = None, band: Sequence[float] = DEFAULT_UNCERTAINTY_BAND):
        self._artifact = loaded
        self.band = checked_band(band)
        self._lock = threading.Lock()

    @property
    def artifact(self) -> Optional[art.LoadedArtifact]:
        return self._artifact

    def load(self, path: Path, *, allow_stub: bool = False) -> None:
        loaded = art.load_artifact(path, allow_stub=allow_stub)
        with self._lock:
            self._artifact = loaded

    def unload(self) -> None:
        with self._lock:
            self._artifact = None

    def health(self) -> Tuple[int, dict]:
        a = self._artifact
        if a is None:
            return 503, {"status": "unavailable"}
        return 200, {
            "status": "ready",
            "artifact_version": a.artifact_version,
            "artifact_sha256": a.sha256,
            "model_id": a.model_id,
            "probe_registries": list(a.registries),
            "calibrated": a.calibrated,
        }

    def parse(self, body: bytes, a: art.LoadedArtifact) -> Tuple[str, List[str]]:
        try:
            text = body.decode("utf-8")
            request = json.loads(text, object_pairs_hook=_strict_object, parse_constant=_no_constant)
        except RequestError:
            raise
        except (UnicodeDecodeError, ValueError, RecursionError):
            raise RequestError("malformed-json") from None
        if not isinstance(request, dict):
            raise RequestError("invalid-request")
        if set(request) - REQUEST_FIELDS:
            raise RequestError("unknown-field")
        if "model" in request:
            model = request["model"]
            if not isinstance(model, str) or not model or len(model) > MAX_MODEL_CHARS or not model.isprintable():
                raise RequestError("invalid-model")
            if model != a.model_id:
                raise RequestError("model-mismatch")
        subject = request.get("subject", "")
        if not isinstance(subject, str) or len(subject) > MAX_SUBJECT_CHARS or not _plain_text(subject):
            raise RequestError("invalid-subject")
        if "probes" not in request or not isinstance(request["probes"], list):
            raise RequestError("invalid-probes")
        items = request["probes"]
        if not items:
            raise RequestError("empty-probes")
        if len(items) > MAX_PROBES:
            raise RequestError("too-many-probes")
        ids: List[str] = []
        for item in items:
            if not isinstance(item, dict) or set(item) != PROBE_FIELDS:
                raise RequestError("invalid-probe")
            pid, question = item["id"], item["question"]
            if not isinstance(pid, str) or not isinstance(question, str):
                raise RequestError("invalid-probe")
            if pid not in a.questions:
                raise RequestError("unknown-probe")
            if pid in ids:
                raise RequestError("duplicate-probe")
            if question != a.questions[pid]:
                raise RequestError("question-mismatch")
            ids.append(pid)
        return subject, ids

    def probes(self, body: bytes) -> Tuple[int, dict]:
        a = self._artifact
        if a is None:
            return error_body("artifact-unavailable")
        try:
            subject, ids = self.parse(body, a)
        except RequestError as e:
            return error_body(e.word)
        try:
            scores = a.score(subject, ids)
        except Exception:  # noqa: BLE001 - a scorer failure is one fixed word, never a traceback
            return error_body("scorer-error")
        if set(scores) != set(ids) or not all(isinstance(v, float) and math.isfinite(v) and 0.0 <= v <= 1.0 for v in scores.values()):
            return error_body("scorer-error")
        lo, hi = self.band
        return 200, {
            "scores": {pid: scores[pid] for pid in ids},
            "calibrated": a.calibrated,
            "uncertain": [pid for pid in ids if lo <= scores[pid] <= hi],
        }


def error_body(word: str) -> Tuple[int, dict]:
    return ERRORS[word], {"error": word}


def _encode(payload: dict) -> bytes:
    return json.dumps(payload, sort_keys=False, separators=(",", ":"), ensure_ascii=True, allow_nan=False).encode("ascii")


class Handler(BaseHTTPRequestHandler):
    server_version = "noul-probes"
    sys_version = ""
    protocol_version = "HTTP/1.1"
    timeout = READ_TIMEOUT_SECONDS
    service: ProbeService  # set on the subclass made by make_server

    def version_string(self) -> str:
        return self.server_version

    def log_message(self, format, *args) -> None:  # noqa: A002 - signature of the base class
        # No request line, path, client address or header is written anywhere.
        return

    def _send(self, status: int, payload: dict) -> None:
        body = _encode(payload)
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("Connection", "close")
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)
        self.close_connection = True

    def send_error(self, code, message=None, explain=None) -> None:
        # The base class calls this for a bad request line, oversized headers and an unknown
        # method. Its HTML page would repeat the request; a fixed JSON word is sent instead.
        word = {400: "bad-request", 404: "not-found", 405: "method-not-allowed", 408: "bad-request",
                414: "bad-request", 431: "request-header-too-large", 501: "not-implemented"}.get(int(code), "bad-request")
        try:
            self._send(ERRORS[word], {"error": word})
        except Exception:  # noqa: BLE001
            self.close_connection = True

    def do_GET(self) -> None:  # noqa: N802
        if self.path == HEALTH_PATH:
            self._send(*self.service.health())
        elif self.path == PROBES_PATH:
            self._send(*error_body("method-not-allowed"))
        else:
            self._send(*error_body("not-found"))

    def do_POST(self) -> None:  # noqa: N802
        if self.path != PROBES_PATH:
            self._send(*error_body("method-not-allowed" if self.path == HEALTH_PATH else "not-found"))
            return
        ctype = (self.headers.get("Content-Type") or "").split(";", 1)[0].strip().lower()
        if ctype != "application/json":
            self._send(*error_body("unsupported-media-type"))
            return
        if self.headers.get("Transfer-Encoding") is not None:
            self._send(*error_body("length-required"))
            return
        lengths = self.headers.get_all("Content-Length") or []
        if not lengths:
            self._send(*error_body("length-required"))
            return
        if len(lengths) > 1:
            self._send(*error_body("bad-request"))
            return
        raw_length = lengths[0]
        # ASCII digits only: str.isdigit() and int() also take other Unicode digits, and int()
        # refuses a string of more than 4300 digits with a ValueError.
        if not ASCII_DIGITS.fullmatch(raw_length):
            self._send(*error_body("bad-request"))
            return
        if len(raw_length) > MAX_LENGTH_DIGITS:
            self._send(*error_body("payload-too-large"))
            return
        length = int(raw_length)
        if length > MAX_REQUEST_BYTES:
            # The body is never read: the size is refused from the header alone.
            self._send(*error_body("payload-too-large"))
            return
        try:
            body = self.rfile.read(length)
        except OSError:
            self.close_connection = True
            return
        if len(body) != length:
            self._send(*error_body("bad-request"))
            return
        self._send(*self.service.probes(body))

    def _not_allowed(self) -> None:
        self._send(*error_body("method-not-allowed"))

    do_PUT = do_DELETE = do_PATCH = do_HEAD = do_OPTIONS = _not_allowed  # noqa: N815


class LoopbackServer(HTTPServer):
    allow_reuse_address = False

    def handle_error(self, request, client_address) -> None:
        # The default prints a traceback with the client address to stderr. Nothing is printed.
        return


def make_server(host: str, port: int, service: ProbeService) -> LoopbackServer:
    """A server bound to 127.0.0.1. Any other host (localhost, ::1, 0.0.0.0, a name) is refused."""
    if host != LOOPBACK_HOST:
        raise BindRefused("the /noul/probes server binds 127.0.0.1 only")
    if isinstance(port, bool) or not isinstance(port, int) or not 0 <= port <= 65535:
        raise BindRefused("port must be a number from 0 to 65535")
    handler = type("BoundHandler", (Handler,), {"service": service})
    server = LoopbackServer((LOOPBACK_HOST, port), handler)
    if server.server_address[0] != LOOPBACK_HOST:
        server.server_close()
        raise BindRefused("the socket is not bound to 127.0.0.1")
    return server


def build_arg_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="Loopback /noul/probes server (127.0.0.1 only, offline artifacts).")
    p.add_argument("--host", default=LOOPBACK_HOST, help="must be 127.0.0.1")
    p.add_argument("--port", type=int, default=8765)
    p.add_argument("--artifact", type=Path, default=None, help="local artifact JSON; without it /health is 503")
    p.add_argument("--allow-stub", action="store_true", help="explicit gate: allow the cpu-stub scorer kind")
    p.add_argument("--uncertainty-band", type=float, nargs=2, default=list(DEFAULT_UNCERTAINTY_BAND), metavar=("LO", "HI"))
    return p


def main(argv: Optional[Sequence[str]] = None) -> int:
    args = build_arg_parser().parse_args(argv)
    os.environ.setdefault("HF_HUB_OFFLINE", "1")
    os.environ.setdefault("TRANSFORMERS_OFFLINE", "1")
    try:
        service = ProbeService(band=args.uncertainty_band)
    except ValueError as e:
        print(f"noul-probes: {e}", file=sys.stderr)
        return 2
    if args.artifact is not None:
        try:
            service.load(args.artifact, allow_stub=args.allow_stub)
        except art.ArtifactError as e:
            print(f"noul-probes: artifact not loaded: {e}", file=sys.stderr)
    try:
        server = make_server(args.host, args.port, service)
    except BindRefused as e:
        print(f"noul-probes: refused: {e}", file=sys.stderr)
        return 2
    except OSError:
        print("noul-probes: could not bind 127.0.0.1 on that port", file=sys.stderr)
        return 2
    ready = service.artifact is not None
    print(f"noul-probes: listening on {LOOPBACK_HOST}:{server.server_address[1]} ready={str(ready).lower()}", file=sys.stderr, flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
