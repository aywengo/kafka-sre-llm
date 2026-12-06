"""An optional client for a verification peer on loopback (wire contract v1).

The peer is `kafka-sre-verifier-mcp` at the commit in `verdict_contract.VERIFIER_PIN`. This client
never starts a process and never calls anything that is not loopback. Delegation is off unless
`KAFKA_SRE_VERIFIER_URL` names a loopback address (`from_env`).

What `check` returns is always one verdict payload that passes `verdict_contract.check_payload`.
Any transport or reply problem is a fail-closed payload, never an exception. Nothing from a request
or a reply is logged or put into an exception message.

Unverified is a claim evidence status; it is never a verdict.
"""
from __future__ import annotations

import copy
import http.client
import json
import math
import os
import re
import socket
import threading
from collections.abc import Mapping
from typing import Any, NamedTuple, Optional

from . import verdict_contract as vc

TOOLS = {
    "check_action": "/v1/check-action",
    "plan_diagnostics": "/v1/plan-diagnostics",
    "check_config": "/v1/check-config",
    "check_manifest": "/v1/check-manifest",
    "check_command": "/v1/check-command",
}

ENV_URL = "KAFKA_SRE_VERIFIER_URL"
ENV_TIMEOUT_MS = "KAFKA_SRE_VERIFIER_TIMEOUT_MS"
DEFAULT_PORT = 8765
DEFAULT_TIMEOUT_S = 3.0
MIN_TIMEOUT_S = 0.05
MAX_TIMEOUT_S = 30.0
MAX_REPLY_BYTES = 1 << 20
CREDENTIAL_RULE = "ksre:forbidden-operation/credential-in-arguments"

_ENVELOPE_KEYS = frozenset({"api_version", "tool", "result", "details", "ontology", "grants_write_authority"})
_LOOPBACK_NAMES = ("127.0.0.1", "localhost")
_SCAN_DEPTH = 200

# ---------------------------------------------------------------------------- the local scan
# Every pattern is assembled from fragments, so no credential-shaped literal sits in this file.

_DASHES = "-" * 5
_PEM = re.compile(_DASHES + "BEGIN [A-Z ]*" + "PRIV" + "ATE KEY" + _DASHES)
_AUTH = re.compile(r"\b(?:" + "bea" + "rer|ba" + "sic)\\s+[A-Za-z0-9+/=._~-]{16,}", re.IGNORECASE)
_ASSIGN = re.compile("(?:pass" + "word|pass" + "wd|tok" + "en)\\s*[=:]\\s*\\S", re.IGNORECASE)
_KIND_TEXT = re.compile("kind[\"']?\\s*:\\s*[\"']?sec" + "ret\\b", re.IGNORECASE)
_JWT = re.compile("ey" + "J[A-Za-z0-9_-]{8,}\\.[A-Za-z0-9_-]{8,}\\.[A-Za-z0-9_-]{8,}")
_URL_AUTHORITY = re.compile(r"([A-Za-z][A-Za-z0-9+.\-]*)://([^/?#\s]*)")
_KEY_WORDS = frozenset(
    {
        "pass" + "word",
        "pass" + "wd",
        "pass" + "phrase",
        "tok" + "en",
        "sec" + "ret",
        "tls_key",
        "tls.key",
        "stringdata",
        "sasl.jaas.config",
        "author" + "ization",
    }
)
_SECRET_KINDS = frozenset({"sec" + "ret", "sec" + "rets"})


def _string_hit(text: str) -> bool:
    if _PEM.search(text) or _AUTH.search(text) or _ASSIGN.search(text) or _KIND_TEXT.search(text):
        return True
    if _JWT.search(text):
        return True
    for scheme, authority in _URL_AUTHORITY.findall(text):
        if "@" not in authority:
            continue
        userinfo = authority.rsplit("@", 1)[0]
        if ":" in userinfo or "@" in userinfo:
            return True
        if scheme.lower() not in ("ssh", "git+ssh"):
            return True
    return False


def _key_hit(key: Any) -> bool:
    text = key if isinstance(key, str) else str(key)
    return text.lower().replace("-", "_") in _KEY_WORDS or _string_hit(text)


def _kind_hit(obj: Mapping) -> bool:
    kind = obj.get("kind")
    if not isinstance(kind, str):
        return False
    return kind.strip().rsplit("/", 1)[-1].lower() in _SECRET_KINDS


def credential_shaped(arguments: Any) -> bool:
    """True when the arguments look like they carry a credential. Never raises.

    A structure too deep to scan, or one that cannot be walked, counts as true: it is not sent.
    """
    try:
        stack = [(arguments, 0)]
        while stack:
            value, depth = stack.pop()
            if depth > _SCAN_DEPTH:
                return True
            if isinstance(value, str):
                if _string_hit(value):
                    return True
            elif isinstance(value, Mapping):
                if _kind_hit(value):
                    return True
                for key, item in value.items():
                    if _key_hit(key):
                        return True
                    stack.append((item, depth + 1))
            elif isinstance(value, (list, tuple)):
                stack.extend((item, depth + 1) for item in value)
        return False
    except Exception:
        return True


def _credential_block(context: str) -> dict:
    return vc.make_result(
        context,
        [
            vc.violation(
                vc.FORBIDDEN_OPERATION,
                rule=CREDENTIAL_RULE,
                message="the arguments look like they carry a credential; nothing was sent",
            ),
            vc.violation(
                vc.SECRET_EXPOSURE,
                rule=CREDENTIAL_RULE,
                message="a credential or Secret value must not be passed to the verifier",
            ),
        ],
        claim_status=vc.UNVERIFIED,
    )


# ---------------------------------------------------------------------------- URL and construction


def _parse_url(url: Any) -> tuple:
    """(host, port, host_header) of a loopback http URL. ValueError, with a static message, otherwise."""
    bad = ValueError("the verifier URL must be http on 127.0.0.1, localhost or [::1]")
    if not isinstance(url, str) or not url.startswith("http://"):
        raise bad
    if any(ch in url for ch in "?#@\\") or any(ch.isspace() or ord(ch) < 32 or ord(ch) > 126 for ch in url):
        raise bad
    rest = url[len("http://"):]
    authority, slash, path = rest.partition("/")
    if slash and path != "":
        raise bad
    if authority.startswith("["):
        match = re.fullmatch(r"\[::1\](?::([0-9]{1,5}))?", authority)
        if match is None:
            raise bad
        host, port_text, display = "::1", match.group(1), "[::1]"
    else:
        host, colon, port_text = authority.partition(":")
        if host not in _LOOPBACK_NAMES or (colon and not re.fullmatch(r"[0-9]{1,5}", port_text)):
            raise bad
        display = host
        port_text = port_text if colon else None
    port = DEFAULT_PORT if port_text is None else int(port_text)
    if not 1 <= port <= 65535:
        raise bad
    return host, port, f"{display}:{port}"


class CheckOutcome(NamedTuple):
    payload: dict
    details: dict
    sent: bool


def expected_context(tool: str, gate_context: Any = vc.PROPOSAL) -> str:
    """The gate context a reply must carry: manifest is tool-execution, diagnostics is a proposal."""
    if tool == "check_manifest":
        return vc.TOOL_EXECUTION
    if tool == "plan_diagnostics":
        return vc.PROPOSAL
    return vc.resolve_gate_context(gate_context)


def _pairs(pairs: list) -> dict:
    out: dict = {}
    for key, value in pairs:
        if key in out:
            raise ValueError("duplicate key")
        out[key] = value
    return out


def _no_constant(_name: str) -> Any:
    raise ValueError("not a JSON number")


def _finite_float(text: str) -> float:
    value = float(text)
    if not math.isfinite(value):
        raise ValueError("not finite")
    return value


class LoopbackVerifier:
    """A client for one verification peer on loopback."""

    def __init__(self, url: str, *, timeout_s: float = DEFAULT_TIMEOUT_S) -> None:
        self._host, self._port, self._host_header = _parse_url(url)
        if isinstance(timeout_s, bool) or not isinstance(timeout_s, (int, float)) or not (
            MIN_TIMEOUT_S <= timeout_s <= MAX_TIMEOUT_S
        ):
            raise ValueError("timeout_s must be within 0.05 and 30")
        self._timeout_s = float(timeout_s)
        self._connect_host = "127.0.0.1" if self._host == "localhost" else self._host

    @property
    def host(self) -> str:
        return self._host

    @property
    def port(self) -> int:
        return self._port

    @property
    def timeout_s(self) -> float:
        return self._timeout_s

    # ---- the exchange

    def _exchange(self, path: str, body: bytes, timeout_s: Optional[float] = None) -> tuple:
        """One POST under one hard deadline (the configured one, or the shorter `timeout_s`). Returns ("reply", status, raw)
        or (kind,) for a failure."""
        deadline = self._timeout_s if timeout_s is None else min(self._timeout_s, timeout_s)
        outcome: dict = {}
        finished = threading.Event()
        conn = http.client.HTTPConnection(self._connect_host, self._port, timeout=deadline)
        headers = {
            "Host": self._host_header,
            "Content-Type": "application/json",
            "Accept": "application/json",
            "Connection": "close",
        }

        def run() -> None:
            try:
                conn.request("POST", path, body=body, headers=headers)
                response = conn.getresponse()
                if response.length is not None and response.length > MAX_REPLY_BYTES:
                    outcome["value"] = ("malformed",)
                    return
                raw = response.read(MAX_REPLY_BYTES + 1)
                if len(raw) > MAX_REPLY_BYTES:
                    outcome["value"] = ("malformed",)
                else:
                    outcome["value"] = ("reply", response.status, raw)
            except (socket.timeout, TimeoutError):
                outcome["value"] = ("timeout",)
            except OSError:
                outcome["value"] = ("unreachable",)
            except Exception:
                outcome["value"] = ("malformed",)
            finally:
                try:
                    conn.close()
                except Exception:
                    pass
                finished.set()

        worker = threading.Thread(target=run, name="verifier-exchange", daemon=True)
        worker.start()
        if not finished.wait(deadline):
            try:
                if conn.sock is not None:
                    conn.sock.shutdown(socket.SHUT_RDWR)
            except Exception:
                pass
            try:
                conn.close()
            except Exception:
                pass
            return ("timeout",)
        return outcome.get("value", ("malformed",))

    # ---- the public calls

    def check_detailed(self, tool: str, arguments: Any, *, gate_context: Any = vc.PROPOSAL,
                       timeout_s: Optional[float] = None) -> CheckOutcome:
        """Check one input with the peer. Never raises for a transport or reply problem. `timeout_s` can only SHORTEN the
        configured deadline for this call; no time left (zero or less) is a timeout and nothing is sent. A value that is not
        a number is ignored."""
        if not isinstance(tool, str) or tool not in TOOLS:
            raise ValueError("unknown verifier tool")
        context = expected_context(tool, gate_context)
        try:
            if not isinstance(arguments, Mapping):
                return CheckOutcome(vc.fail_closed(vc.MALFORMED_REPLY, context), {}, False)
            if credential_shaped(arguments):
                return CheckOutcome(_credential_block(context), {}, False)
            body_obj = copy.deepcopy(dict(arguments))
            body_obj["api_version"] = vc.VERIFIER_PIN["api_version"]
            body_obj["expected_ontology_version"] = vc.ONTOLOGY_PIN["version"]
            body_obj["expected_bundle_digest"] = vc.BUNDLE_DIGEST
            if tool in ("check_action", "check_config", "check_command"):
                body_obj["gate_context"] = context
            else:
                body_obj.pop("gate_context", None)
            body = json.dumps(body_obj, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8")
        except Exception:
            return CheckOutcome(vc.fail_closed(vc.MALFORMED_REPLY, context), {}, False)

        left = timeout_s if isinstance(timeout_s, (int, float)) and not isinstance(timeout_s, bool) and timeout_s == timeout_s else None
        if left is not None and left <= 0:
            return CheckOutcome(vc.fail_closed(vc.TIMEOUT, context), {}, False)
        try:
            result = self._exchange(TOOLS[tool], body, left)
            return self._interpret(tool, context, result)
        except Exception:
            return CheckOutcome(vc.fail_closed(vc.MALFORMED_REPLY, context), {}, True)

    def check(self, tool: str, arguments: Any, *, gate_context: Any = vc.PROPOSAL, timeout_s: Optional[float] = None) -> dict:
        """The verdict payload for one input. Always valid under check_payload. `timeout_s`: see `check_detailed`."""
        return self.check_detailed(tool, arguments, gate_context=gate_context, timeout_s=timeout_s).payload

    @staticmethod
    def _interpret(tool: str, context: str, result: tuple) -> CheckOutcome:
        def failed(mode: str) -> CheckOutcome:
            return CheckOutcome(vc.fail_closed(mode, context), {}, True)

        kind = result[0]
        if kind == "timeout":
            return failed(vc.TIMEOUT)
        if kind == "unreachable":
            return failed(vc.VERIFIER_UNREACHABLE)
        if kind != "reply":
            return failed(vc.MALFORMED_REPLY)
        status = result[1]
        decoded = LoopbackVerifier._decode(tool, context, result[2])
        if status == 200:
            if decoded[0] == "failed":
                return failed(decoded[1])
            return CheckOutcome(decoded[1], decoded[2], True)
        # Wire contract v1, section 8: clients decide on `result.verdict`, never on the status code. A status
        # other than 200 still carries an envelope (a 504 keeps its timeout failure mode), so a valid envelope
        # whose result is accepted for this context and is not a pass is returned. Anything else, including a
        # body that would otherwise be a pass, fails closed: a non-200 reply never yields a pass.
        if decoded[0] == "ok" and decoded[1]["verdict"] != vc.PASS:
            return CheckOutcome(decoded[1], decoded[2], True)
        return failed(vc.MALFORMED_REPLY)

    @staticmethod
    def _decode(tool: str, context: str, raw: bytes) -> tuple:
        """("ok", payload, details) for an envelope whose result is accepted, ("rejected", payload, {}) when the
        envelope is sound and the result was refused (the payload is the fail-closed one), else ("failed", mode)."""
        try:
            envelope = json.loads(
                raw.decode("utf-8"),
                object_pairs_hook=_pairs,
                parse_constant=_no_constant,
                parse_float=_finite_float,
            )
        except Exception:
            return ("failed", vc.MALFORMED_REPLY)
        if not isinstance(envelope, dict) or set(envelope) != _ENVELOPE_KEYS:
            return ("failed", vc.MALFORMED_REPLY)
        if (
            envelope["api_version"] != vc.VERIFIER_PIN["api_version"]
            or envelope["tool"] != tool
            or not isinstance(envelope["details"], dict)
            or envelope["grants_write_authority"] is not False
            or not isinstance(envelope["ontology"], dict)
        ):
            return ("failed", vc.MALFORMED_REPLY)
        ontology = envelope["ontology"]
        for key in ("version", "git_commit", "bundle_digest"):
            if ontology.get(key) != vc.ONTOLOGY_PIN[key]:
                return ("failed", vc.UNKNOWN_SCHEMA_OR_VERSION_MODE)
        payload = vc.resolve_reply(envelope["result"], context)
        if payload == envelope["result"]:
            return ("ok", payload, copy.deepcopy(envelope["details"]))
        return ("rejected", payload, {})


def from_env(environ: Mapping = os.environ) -> Optional[LoopbackVerifier]:
    """The client the environment asks for, or None (delegation is off by default).

    ValueError, with a static message, for a URL that is not loopback or a timeout out of bounds.
    """
    url = environ.get(ENV_URL)
    if url is None or url == "":
        return None
    timeout_s = DEFAULT_TIMEOUT_S
    text = environ.get(ENV_TIMEOUT_MS)
    if text not in (None, ""):
        if not isinstance(text, str) or not (text.isascii() and text.isdigit()) or not 50 <= int(text) <= 30000:
            raise ValueError("KAFKA_SRE_VERIFIER_TIMEOUT_MS must be an integer from 50 to 30000")
        timeout_s = int(text) / 1000.0
    return LoopbackVerifier(url, timeout_s=timeout_s)
