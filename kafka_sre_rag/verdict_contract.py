"""The verdict vocabulary and payload rules of the verification contract, as pure functions.

This module follows two public pins and imports neither of them:

* the ontology package `ksre` 0.3.0 at commit a0c74966ec2e931f410a045b2c2f9f63d95a94c8
  (`definitions/verification.yaml`, `schema/verdict.schema.json`), bundle digest
  `sha256:5fb38c31...829242a` (see `ONTOLOGY_PIN`);
* the wire contract v1 of the verification service at commit
  10e27be4af557d732a9c7c0a5ec84d2643d434bb (see `VERIFIER_PIN`).

Vocabulary. A verdict is one of four words: pass, escalate, repair, block (least to most strict).
The gate context is `tool-execution` or `proposal`. A claim has an evidence status: observed,
cited, inferred or unverified.

Unverified is a claim evidence status; it is never a verdict.

A violation code in this repository is always the full id of a violation category
(`ksre:violation-category/<name>`) and equals its category. Any other code, including the id of a
config-invariant rule used as a code, is unknown here, and a reply that carries one is malformed.

Intended local differences from the ontology package `ksre` 0.3.0 (stricter than the package, or different; the
differential check against the package reports them, and a test pins each one):

* `contract_version` must equal `CONTRACT_VERSION` exactly. The package accepts any 0.3.x; this module
  refuses another patch version as `unknown-schema-or-version`.
* A `ksre:config-invariant/...` id used as a violation CODE is refused as an unknown code. The pinned
  verifier never emits one (it uses the category as the code and the invariant as the `rule`), and
  accepting them would need the ontology's rule list in this repository. The `rule` member may name one.
* `combine` keeps a claim status where the package omits it (see its docstring), and it never lowers a
  block: a failed verification that is combined with a block stays a block.
* A `rule` (or any id member) that ends in a newline is refused: the patterns are matched in full here, and the
  package's `$` also accepts one trailing newline.
* `expected_digest` defaults to the pin (`BUNDLE_DIGEST`), so a payload without a `bundle_digest` is refused as
  `unknown-schema-or-version`; the package checks a digest only when one is present.

Every function here is standard library only, never raises on odd payloads unless its docstring
says so, and never puts text taken from a payload into a result or a message.
"""
from __future__ import annotations

import copy
import re
from dataclasses import dataclass
from typing import Any, Iterable, NamedTuple, Optional, Tuple

CONTRACT_VERSION = "0.3.0"
BUNDLE_DIGEST = "sha256:5fb38c3104aa19e13382ae2af10bc25f3cc06dfbc8562e3ac277d0a18829242a"

ONTOLOGY_PIN = {
    "package": "ksre",
    "repository": "https://github.com/aywengo/kafka-sre-ontology",
    "version": "0.3.0",
    "git_commit": "a0c74966ec2e931f410a045b2c2f9f63d95a94c8",
    "release_tag": None,
    "bundle_digest": BUNDLE_DIGEST,
    "pin_status": "unreleased-commit",
}

VERIFIER_PIN = {
    "repository": "https://github.com/aywengo/kafka-sre-verifier-mcp",
    "git_commit": "10e27be4af557d732a9c7c0a5ec84d2643d434bb",
    "api_version": "1",
}

# Verdicts, least to most strict (ksre:verification-verdict, ordered).
PASS = "pass"
ESCALATE = "escalate"
REPAIR = "repair"
BLOCK = "block"
VERDICTS = (PASS, ESCALATE, REPAIR, BLOCK)

# Gate contexts. In the ontology order proposal is the less strict one.
PROPOSAL = "proposal"
TOOL_EXECUTION = "tool-execution"
GATE_CONTEXTS = (PROPOSAL, TOOL_EXECUTION)

# Claim evidence status (a property of a claim, never a verdict).
OBSERVED = "observed"
CITED = "cited"
INFERRED = "inferred"
UNVERIFIED = "unverified"
CLAIM_STATUSES = (OBSERVED, CITED, INFERRED, UNVERIFIED)

# Failure modes and the verdict of each per gate context (table of ksre:verification-verdict).
UNKNOWN_SCHEMA_OR_VERSION_MODE = "unknown-schema-or-version"
MALFORMED_REPLY = "malformed-reply"
TIMEOUT = "timeout"
VERIFIER_UNREACHABLE = "verifier-unreachable"
FAILURE_MODES = (UNKNOWN_SCHEMA_OR_VERSION_MODE, MALFORMED_REPLY, TIMEOUT, VERIFIER_UNREACHABLE)
FAILURE_TABLE = {
    mode: {TOOL_EXECUTION: BLOCK, PROPOSAL: REPAIR} for mode in FAILURE_MODES
}
_READ_FAILURES = (MALFORMED_REPLY, TIMEOUT, VERIFIER_UNREACHABLE)

CATEGORY_PREFIX = "ksre:violation-category/"
VIOLATION_CATEGORIES = (
    "invented-config-key",
    "version-mismatch",
    "deprecated-or-removed",
    "dangerous-default",
    "ownership-violation",
    "missing-precondition",
    "secret-exposure",
    "forbidden-operation",
    "unsatisfiable-config",
    "availability-risk",
    "unsupported-claim",
    "unknown-schema-or-version",
    "verifier-failure",
)
CATEGORY_IDS = tuple(CATEGORY_PREFIX + name for name in VIOLATION_CATEGORIES)

INVENTED_CONFIG_KEY = CATEGORY_PREFIX + "invented-config-key"
VERSION_MISMATCH = CATEGORY_PREFIX + "version-mismatch"
DEPRECATED_OR_REMOVED = CATEGORY_PREFIX + "deprecated-or-removed"
DANGEROUS_DEFAULT = CATEGORY_PREFIX + "dangerous-default"
OWNERSHIP_VIOLATION = CATEGORY_PREFIX + "ownership-violation"
MISSING_PRECONDITION = CATEGORY_PREFIX + "missing-precondition"
SECRET_EXPOSURE = CATEGORY_PREFIX + "secret-exposure"
FORBIDDEN_OPERATION = CATEGORY_PREFIX + "forbidden-operation"
UNSATISFIABLE_CONFIG = CATEGORY_PREFIX + "unsatisfiable-config"
AVAILABILITY_RISK = CATEGORY_PREFIX + "availability-risk"
UNSUPPORTED_CLAIM = CATEGORY_PREFIX + "unsupported-claim"
UNKNOWN_SCHEMA_OR_VERSION = CATEGORY_PREFIX + "unknown-schema-or-version"
VERIFIER_FAILURE = CATEGORY_PREFIX + "verifier-failure"

MAX_RETRIES = 1

# The wording of a block shown to a reader is fixed by the harness contract (em dash).
UNVERIFIED_LABEL = "Unverified — blocked by deterministic gate"

# The word the answer path records when a retry is permitted but declined because nothing concrete can be
# fed back to the author. `retry_decision` never returns it.
NO_FEEDBACK = "no_feedback"

RETRY_REASONS = (
    "pass",
    "verifier_failure",
    "secret",
    "hard_block",
    "escalate",
    "budget_exhausted",
    "repair",
    NO_FEEDBACK,
)

_SEMVER = re.compile(r"(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)")
_DIGEST = re.compile(r"sha256:[0-9a-f]{64}")
_FULL_ID = re.compile(r"[a-z][a-z0-9-]*:[A-Za-z0-9][A-Za-z0-9-]*(?:/[A-Za-z0-9][A-Za-z0-9-]*)+")
_CATEGORY_REF = re.compile(r"[a-z][a-z0-9-]*:violation-category/[a-z0-9]+(?:-[a-z0-9]+)*")

_TOP_REQUIRED = ("contract_version", "gate_context", "deterministic_verdict", "verdict", "violations")
_TOP_ALLOWED = frozenset(_TOP_REQUIRED) | {
    "bundle_digest", "claims", "claim_status", "quarantined", "failure_mode", "judge",
}
_VIOLATION_ALLOWED = frozenset({"code", "category", "message", "subject", "rule", "redirect_target"})
_CLAIM_ALLOWED = frozenset({"id", "status", "text", "derived_from", "source"})
_JUDGE_ALLOWED = frozenset({"action", "note"})


# ---------------------------------------------------------------------------- vocabulary helpers


def _is_word(value: Any, words: Tuple[str, ...]) -> bool:
    return isinstance(value, str) and value in words


def _rank(verdict: str) -> int:
    return VERDICTS.index(verdict)


def category(name: str) -> str:
    """The full id of a violation category member name. ValueError for an unknown name."""
    if not _is_word(name, VIOLATION_CATEGORIES):
        raise ValueError("unknown violation category name")
    return CATEGORY_PREFIX + name


def strictest(verdicts: Iterable[str]) -> str:
    """The strictest of several verdicts (R2). ValueError on no input or on a word that is no verdict."""
    best = -1
    for verdict in verdicts:
        if not _is_word(verdict, VERDICTS):
            raise ValueError("not a verdict")
        best = max(best, _rank(verdict))
    if best < 0:
        raise ValueError("no verdicts given")
    return VERDICTS[best]


def resolve_gate_context(value: Any) -> str:
    """A missing or unknown gate context is tool-execution, the strictest one (R8)."""
    if _is_word(value, GATE_CONTEXTS):
        return value
    return TOOL_EXECUTION


def required_verdict(code: str, gate_context: Any) -> str:
    """The least strict deterministic verdict a violation code allows in a gate context (R9).

    ValueError for a code that is not the full id of a category member.
    """
    if not _is_word(code, CATEGORY_IDS):
        raise ValueError("unknown violation code")
    gate = resolve_gate_context(gate_context)
    if code in (FORBIDDEN_OPERATION, SECRET_EXPOSURE):
        return BLOCK
    if code == OWNERSHIP_VIOLATION:
        return REPAIR
    if code in (MISSING_PRECONDITION, UNSUPPORTED_CLAIM):
        return BLOCK if gate == TOOL_EXECUTION else REPAIR
    if code == UNKNOWN_SCHEMA_OR_VERSION:
        return FAILURE_TABLE[UNKNOWN_SCHEMA_OR_VERSION_MODE][gate]
    if code == VERIFIER_FAILURE:
        return strictest(FAILURE_TABLE[mode][gate] for mode in _READ_FAILURES)
    return ESCALATE


def violation(
    name_or_code: str,
    *,
    rule: Optional[str] = None,
    message: Optional[str] = None,
    subject: Optional[str] = None,
    redirect_target: Optional[str] = None,
) -> dict:
    """A violation object. Code and category are the full id. Optional members are absent when not given."""
    if not isinstance(name_or_code, str):
        raise ValueError("unknown violation code")
    code = name_or_code if name_or_code in CATEGORY_IDS else category(name_or_code)
    out = {"code": code, "category": code}
    for key, value in (("rule", rule), ("message", message), ("subject", subject),
                       ("redirect_target", redirect_target)):
        if value is None:
            continue
        if not isinstance(value, str) or value == "":
            raise ValueError("optional violation members are non-empty strings")
        out[key] = value
    return out


# ---------------------------------------------------------------------------- building payloads


def _failure_payload(mode: str, context: str) -> dict:
    code = UNKNOWN_SCHEMA_OR_VERSION if mode == UNKNOWN_SCHEMA_OR_VERSION_MODE else VERIFIER_FAILURE
    verdict = FAILURE_TABLE[mode][context]
    return {
        "contract_version": CONTRACT_VERSION,
        "bundle_digest": BUNDLE_DIGEST,
        "gate_context": context,
        "deterministic_verdict": verdict,
        "verdict": verdict,
        "violations": [{"code": code, "category": code, "message": "verification failed: " + mode}],
        "failure_mode": mode,
        "claim_status": UNVERIFIED,
        "quarantined": context == PROPOSAL and mode in _READ_FAILURES,
    }


def fail_closed(failure_mode: Any, gate_context: Any) -> dict:
    """The canonical failure payload. Never a pass. An unknown mode is handled as malformed-reply."""
    mode = failure_mode if _is_word(failure_mode, FAILURE_MODES) else MALFORMED_REPLY
    return _failure_payload(mode, resolve_gate_context(gate_context))


def make_result(
    gate_context: str,
    violations: Iterable[Any] = (),
    *,
    claim_status: str,
    verdict: Optional[str] = None,
    quarantined: bool = False,
    failure_mode: Optional[str] = None,
) -> dict:
    """Build a payload. ValueError rather than a payload that check_payload would refuse."""
    if not _is_word(gate_context, GATE_CONTEXTS):
        raise ValueError("unknown gate context")
    if verdict is not None and not _is_word(verdict, VERDICTS):
        raise ValueError("not a verdict")
    items = []
    for item in violations:
        if isinstance(item, str):
            items.append(violation(item))
        elif isinstance(item, dict):
            items.append(copy.deepcopy(dict(item)))
        else:
            raise ValueError("a violation is a name, a code or a mapping")
    if items:
        needed = [verdict] if verdict is not None else []
        for item in items:
            code = item.get("code") if isinstance(item, dict) else None
            needed.append(required_verdict(code, gate_context))
        final = strictest(needed)
    else:
        if verdict not in (None, PASS):
            raise ValueError("a verdict other than pass names a violation")
        final = PASS
    payload = {
        "contract_version": CONTRACT_VERSION,
        "bundle_digest": BUNDLE_DIGEST,
        "gate_context": gate_context,
        "deterministic_verdict": final,
        "verdict": final,
        "violations": items,
        "claim_status": claim_status,
        "quarantined": quarantined,
    }
    if failure_mode is not None:
        payload["failure_mode"] = failure_mode
    check = check_payload(payload)
    if not check.ok:
        raise ValueError("payload would be refused: " + ",".join(check.problems))
    return payload


# ---------------------------------------------------------------------------- checking payloads


@dataclass(frozen=True)
class PayloadCheck:
    ok: bool
    failure_mode: Optional[str] = None
    problems: Tuple[str, ...] = ()


def _refuse(mode: str, problems: Iterable[str]) -> PayloadCheck:
    seen = []
    for word in problems:
        if word not in seen:
            seen.append(word)
    return PayloadCheck(ok=False, failure_mode=mode, problems=tuple(seen[:10]))


def _text(value: Any) -> bool:
    return isinstance(value, str) and value != ""


def _members(obj: dict, required: Tuple[str, ...], allowed: frozenset, problems: list) -> None:
    for key in required:
        if key not in obj:
            problems.append("member-missing")
    for key in obj:
        if not isinstance(key, str) or key not in allowed:
            problems.append("member-unknown")


def _schema_problems(payload: dict) -> list:
    """The shape of schema/verdict.schema.json, by hand. Words only, nothing from the payload."""
    problems: list = []
    _members(payload, _TOP_REQUIRED, _TOP_ALLOWED, problems)
    if "gate_context" in payload and not _is_word(payload["gate_context"], GATE_CONTEXTS):
        problems.append("gate-context-not-in-vocabulary")
    for key in ("deterministic_verdict", "verdict"):
        if key in payload and not _is_word(payload[key], VERDICTS):
            problems.append("verdict-not-in-vocabulary")
    if "bundle_digest" in payload:
        digest = payload["bundle_digest"]
        if not (isinstance(digest, str) and _DIGEST.fullmatch(digest)):
            problems.append("digest-malformed")
    if "claim_status" in payload and not _is_word(payload["claim_status"], CLAIM_STATUSES):
        problems.append("claim-status-not-in-vocabulary")
    if "quarantined" in payload and not isinstance(payload["quarantined"], bool):
        problems.append("quarantined-not-boolean")
    if "failure_mode" in payload and not _is_word(payload["failure_mode"], FAILURE_MODES):
        problems.append("failure-mode-not-in-vocabulary")
    violations = payload.get("violations")
    if "violations" in payload:
        if not isinstance(violations, list):
            problems.append("violations-not-a-list")
        else:
            for item in violations:
                if not isinstance(item, dict):
                    problems.append("violation-not-a-mapping")
                    continue
                _members(item, ("code", "category"), _VIOLATION_ALLOWED, problems)
                code, cat = item.get("code"), item.get("category")
                if "code" in item and not (isinstance(code, str) and _FULL_ID.fullmatch(code)):
                    problems.append("code-pattern")
                if "category" in item and not (isinstance(cat, str) and _CATEGORY_REF.fullmatch(cat)):
                    problems.append("category-pattern")
                if "rule" in item and not (isinstance(item["rule"], str) and _FULL_ID.fullmatch(item["rule"])):
                    problems.append("rule-pattern")
                for key in ("message", "subject", "redirect_target"):
                    if key in item and not _text(item[key]):
                        problems.append("empty-text")
    if "claims" in payload:
        claims = payload["claims"]
        if not isinstance(claims, list):
            problems.append("claims-not-a-list")
        else:
            for claim in claims:
                if not isinstance(claim, dict):
                    problems.append("claim-not-a-mapping")
                    continue
                _members(claim, ("id", "status"), _CLAIM_ALLOWED, problems)
                if "id" in claim and not _text(claim["id"]):
                    problems.append("empty-text")
                if "status" in claim and not _is_word(claim["status"], CLAIM_STATUSES):
                    problems.append("claim-status-not-in-vocabulary")
                for key in ("text", "source"):
                    if key in claim and not _text(claim[key]):
                        problems.append("empty-text")
                if "derived_from" in claim:
                    derived = claim["derived_from"]
                    if not isinstance(derived, list):
                        problems.append("derived-from-not-a-list")
                    elif not all(_text(ref) for ref in derived):
                        problems.append("empty-text")
    if "judge" in payload:
        judge = payload["judge"]
        if not isinstance(judge, dict):
            problems.append("judge-not-a-mapping")
        else:
            _members(judge, ("action",), _JUDGE_ALLOWED, problems)
            if "action" in judge and not _is_word(judge["action"], ("annotate", "escalate")):
                problems.append("judge-action-invalid")
            if "note" in judge and not isinstance(judge["note"], str):
                problems.append("judge-note-not-text")
    return problems


def _claim_problems(payload: dict) -> list:
    problems: list = []
    claims = payload.get("claims", [])
    by_id: dict = {}
    for claim in claims:
        if claim["id"] in by_id:
            problems.append("claim-id-duplicate")
        by_id[claim["id"]] = claim
    for claim in claims:
        derived = claim.get("derived_from")
        if claim["status"] != INFERRED:
            if derived is not None:
                problems.append("claim-derivation-invalid")
            continue
        if not derived:
            problems.append("claim-derivation-invalid")
            continue
        for ref in derived:
            if ref not in by_id or by_id[ref]["status"] == UNVERIFIED:
                problems.append("claim-derivation-invalid")
    state: dict = {}
    for start in by_id:
        if state.get(start):
            continue
        state[start] = 1
        stack = [(start, iter(by_id[start].get("derived_from") or []))]
        while stack:
            node, children = stack[-1]
            advanced = False
            for child in children:
                if child not in by_id:
                    continue
                if state.get(child) == 1:
                    problems.append("claim-derivation-cycle")
                elif not state.get(child):
                    state[child] = 1
                    stack.append((child, iter(by_id[child].get("derived_from") or [])))
                    advanced = True
                    break
            if not advanced:
                state[node] = 2
                stack.pop()
    return problems


def _rules_problems(payload: dict) -> list:
    """Step 5 of ksre:verifier-failure-mode/R3: every rule beyond the shape."""
    problems: list = []
    context = payload["gate_context"]
    det, final = payload["deterministic_verdict"], payload["verdict"]
    violations = payload["violations"]
    judge = payload.get("judge")
    action = judge["action"] if judge is not None else None
    expected_final = ESCALATE if (action == "escalate" and det == PASS) else det
    if final != expected_final:  # R3
        problems.append("verdict-judge-mismatch")
    if det != PASS and not violations:  # R7
        problems.append("violation-missing")
    if det == PASS and violations:
        problems.append("pass-with-violations")
    codes = []
    for item in violations:
        code = item["code"]
        if code not in CATEGORY_IDS or item["category"] != code:
            problems.append("code-unknown" if code not in CATEGORY_IDS else "code-category-mismatch")
            continue
        codes.append(code)
        if _rank(det) < _rank(required_verdict(code, context)):  # R9
            problems.append("verdict-below-required")
    if any(c in (FORBIDDEN_OPERATION, SECRET_EXPOSURE) for c in codes) and any(
        "redirect_target" in item for item in violations
    ):  # R6
        problems.append("redirect-beside-forbidden")
    claim_status = payload.get("claim_status")
    claims = payload.get("claims", [])
    problems.extend(_claim_problems(payload))
    has_unverified = claim_status == UNVERIFIED or any(c["status"] == UNVERIFIED for c in claims)
    if has_unverified:  # claim-evidence-status R5
        floor = BLOCK if context == TOOL_EXECUTION else REPAIR
        if _rank(det) < _rank(floor):
            problems.append("unverified-needs-repair-or-block")
    if MISSING_PRECONDITION in codes and claim_status != UNVERIFIED:  # violation-category R4
        problems.append("missing-precondition-needs-unverified")
    quarantined = payload.get("quarantined", False)
    if quarantined and (context != PROPOSAL or claim_status != UNVERIFIED or det == PASS):  # R5
        problems.append("quarantine-not-allowed")
    mode = payload.get("failure_mode")
    for code in codes:  # failure-mode R4
        if code == VERIFIER_FAILURE and mode not in _READ_FAILURES:
            problems.append("failure-code-without-mode")
        if code == UNKNOWN_SCHEMA_OR_VERSION and mode != UNKNOWN_SCHEMA_OR_VERSION_MODE:
            problems.append("failure-code-without-mode")
    if mode is not None:  # failure-mode R5
        table_verdict = FAILURE_TABLE[mode][context]
        if _rank(det) < _rank(table_verdict):
            problems.append("failure-verdict-below-table")
        if quarantined != (context == PROPOSAL and mode in _READ_FAILURES):
            problems.append("failure-quarantine-mismatch")
        want = UNKNOWN_SCHEMA_OR_VERSION if mode == UNKNOWN_SCHEMA_OR_VERSION_MODE else VERIFIER_FAILURE
        if want not in codes:
            problems.append("failure-code-missing")
        if claim_status != UNVERIFIED:
            problems.append("failure-needs-unverified")
    return problems


def check_payload(payload: Any, *, expected_digest: Optional[str] = BUNDLE_DIGEST) -> PayloadCheck:
    """Check a verdict payload. The first failing step decides the mode (ksre:verifier-failure-mode/R3)."""
    try:
        if not isinstance(payload, dict):
            return _refuse(MALFORMED_REPLY, ["not-a-mapping"])
        version = payload.get("contract_version")
        if not (isinstance(version, str) and _SEMVER.fullmatch(version)):
            return _refuse(MALFORMED_REPLY, ["contract-version-malformed"])
        if version != CONTRACT_VERSION:
            return _refuse(UNKNOWN_SCHEMA_OR_VERSION_MODE, ["contract-version-unsupported"])
        problems = _schema_problems(payload)
        if problems:
            return _refuse(MALFORMED_REPLY, problems)
        if expected_digest is not None and payload.get("bundle_digest") != expected_digest:
            return _refuse(UNKNOWN_SCHEMA_OR_VERSION_MODE, ["digest-mismatch"])
        problems = _rules_problems(payload)
        if problems:
            return _refuse(MALFORMED_REPLY, problems)
        return PayloadCheck(ok=True)
    except Exception:  # a payload that breaks the checker is a bad payload
        return _refuse(MALFORMED_REPLY, ["payload-not-checkable"])


def _plain(value: Any) -> Any:
    """A copy made only of dict, list, str, bool and None (no subclass of the caller comes back)."""
    if isinstance(value, dict):
        return {_plain(k): _plain(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_plain(v) for v in value]
    if isinstance(value, bool):
        return bool(value)
    if isinstance(value, str):
        return value if type(value) is str else str.encode(value, "utf-8").decode("utf-8")
    if value is None:
        return None
    raise TypeError("not plain data")


def _context_of(payload: Any) -> str:
    try:
        return resolve_gate_context(payload.get("gate_context")) if isinstance(payload, dict) else TOOL_EXECUTION
    except Exception:
        return TOOL_EXECUTION


def resolve_reply(reply: Any, gate_context: Any, *, expected_digest: Optional[str] = BUNDLE_DIGEST) -> dict:
    """The client-side rule: a valid reply for this gate context is kept, anything else fails closed.

    A valid reply comes back as a copy made of plain dict and list objects. Never raises.
    """
    try:
        context = resolve_gate_context(gate_context)
    except Exception:
        context = TOOL_EXECUTION
    try:
        if expected_digest is not None and not (isinstance(expected_digest, str) and _DIGEST.fullmatch(expected_digest)):
            return fail_closed(UNKNOWN_SCHEMA_OR_VERSION_MODE, context)
        check = check_payload(reply, expected_digest=expected_digest)
        if not check.ok:
            return fail_closed(check.failure_mode or MALFORMED_REPLY, context)
        if reply["gate_context"] != context:
            return fail_closed(MALFORMED_REPLY, context)
        return _plain(reply)
    except Exception:
        return fail_closed(MALFORMED_REPLY, context)


def combine(*payloads: Any) -> dict:
    """Combine results for the same content in one gate context (R11). ValueError on no input.

    The verdict is the strictest and never lowers a block. The claim status is `unverified` when any input is
    (or carries an unverified claim); otherwise `observed` when any input is `observed`; otherwise the first
    input's (absent when it has none). The package omits the status when no input is unverified: that is an
    intended local difference.
    """
    if not payloads:
        raise ValueError("nothing to combine")
    # Only mappings name a context; the others are invalid and do not lower the strictness of the failure.
    contexts = {_context_of(p) for p in payloads if isinstance(p, dict)}
    strict_context = TOOL_EXECUTION if (TOOL_EXECUTION in contexts or not contexts) else PROPOSAL

    def failed(floor: Optional[str] = None) -> dict:
        # A failure never lowers a block that an input established: the floor raises the table verdict.
        out = fail_closed(MALFORMED_REPLY, strict_context)
        if floor is not None:
            raised = strictest([out["verdict"], floor])
            out["verdict"] = out["deterministic_verdict"] = raised
        return out

    try:
        if len(contexts) != 1 or not all(check_payload(p).ok for p in payloads):  # non-mappings fail here
            return failed()
        context = next(iter(contexts))
        if any(p["gate_context"] != context for p in payloads):
            return failed()
        verdict = strictest(p["verdict"] for p in payloads)
        det = strictest(p["deterministic_verdict"] for p in payloads)
        violations: list = []
        for p in payloads:
            for item in p["violations"]:
                if item not in violations:
                    violations.append(copy.deepcopy(item))
        if any(v["code"] in (FORBIDDEN_OPERATION, SECRET_EXPOSURE) for v in violations):
            # R6: a forbidden operation is never offered a redirect, even when another input carried one.
            stripped: list = []
            for item in violations:
                item = {k: v for k, v in item.items() if k != "redirect_target"}
                if item not in stripped:
                    stripped.append(item)
            violations = stripped
        unverified = any(
            p.get("claim_status") == UNVERIFIED or any(c["status"] == UNVERIFIED for c in p.get("claims", []))
            for p in payloads
        )
        modes = [p["failure_mode"] for p in payloads if "failure_mode" in p]
        result = {
            "contract_version": CONTRACT_VERSION,
            "bundle_digest": BUNDLE_DIGEST,
            "gate_context": context,
            "deterministic_verdict": det,
            "verdict": verdict,
            "violations": violations,
            "quarantined": any(p.get("quarantined", False) for p in payloads),
        }
        if unverified:
            result["claim_status"] = UNVERIFIED
        elif any(p.get("claim_status") == OBSERVED for p in payloads):
            result["claim_status"] = OBSERVED
        elif "claim_status" in payloads[0]:
            result["claim_status"] = payloads[0]["claim_status"]
        if verdict != det:
            judges = [p["judge"] for p in payloads if "judge" in p and p["judge"]["action"] == "escalate"]
            if not judges:
                return failed()
            result["judge"] = copy.deepcopy(judges[0])
        if modes:
            result["failure_mode"] = modes[0]
        if check_payload(result).ok:
            return result
        if modes:
            # The mode may need a quarantine flag the carried-over one contradicts (for example a quarantined
            # block beside an unknown-schema failure): the mode's own rule decides the flag, the verdict stays.
            result["quarantined"] = context == PROPOSAL and modes[0] in _READ_FAILURES
            if check_payload(result).ok:
                return result
        if len(set(modes)) > 1:
            # Two different failure modes: keep one reading failure, drop the code that belongs to its own mode.
            result["failure_mode"] = MALFORMED_REPLY
            result["violations"] = [v for v in violations if v["code"] != UNKNOWN_SCHEMA_OR_VERSION]
            if not any(v["code"] == VERIFIER_FAILURE for v in result["violations"]):
                result["violations"].append(_failure_payload(MALFORMED_REPLY, context)["violations"][0])
            result["quarantined"] = context == PROPOSAL
            result["claim_status"] = UNVERIFIED
            if check_payload(result).ok:
                return result
        return failed(strictest(p["verdict"] for p in payloads))
    except Exception:
        return failed()


# ---------------------------------------------------------------------------- the one retry


class RetryDecision(NamedTuple):
    retry: bool
    reason: str


def retry_decision(payload: Any, *, retries_used: int = 0, max_retries: int = MAX_RETRIES) -> RetryDecision:
    """Whether to try the author once more. First match wins; see RETRY_REASONS.

    Order: an invalid payload; `pass`; any secret-exposure code; `block`; a `failure_mode` (a failed
    verification of a proposal carries `repair`, and it is still not retried: there is no structured feedback
    to give the author); `escalate`; `quarantined` without a failure mode (a result that was already failed
    closed); `repair` with the budget used; `repair`. It never returns `no_feedback`: the answer path records
    that word when a permitted retry is declined because nothing concrete can be fed back.

    ValueError when max_retries is not 0 or 1, or when retries_used is not a non-negative int.
    """
    if type(max_retries) is not int or max_retries not in (0, 1):
        raise ValueError("max_retries must be 0 or 1")
    if type(retries_used) is not int or retries_used < 0:
        raise ValueError("retries_used must be a non-negative integer")
    if not check_payload(payload).ok:
        return RetryDecision(False, "verifier_failure")
    verdict = payload["verdict"]
    if verdict == PASS:
        return RetryDecision(False, "pass")
    if any(v["code"] == SECRET_EXPOSURE for v in payload["violations"]):
        return RetryDecision(False, "secret")
    if verdict == BLOCK:
        return RetryDecision(False, "hard_block")
    if "failure_mode" in payload:
        return RetryDecision(False, "verifier_failure")
    if verdict == ESCALATE:
        return RetryDecision(False, "escalate")
    if payload.get("quarantined", False):
        return RetryDecision(False, "budget_exhausted")
    if retries_used >= max_retries:
        return RetryDecision(False, "budget_exhausted")
    return RetryDecision(True, "repair")


def fail_closed_final(payload: Any) -> dict:
    """What the answer path records when it stops with a non-pass result. Always satisfies check_payload.

    Only a `repair` becomes unverified. A pass, a payload that already names a failure mode (it is the
    canonical failure payload, with that mode's own quarantine flag), a `block` and an `escalate` come back as
    a deep copy, unchanged: block and escalate are not retried, and the claim status is set to `unverified`
    only after the budget is used or after a failed verification. A `repair` without a failure mode keeps its
    verdict and violations with claim status `unverified`, and `quarantined` true on a proposal; on
    tool-execution the verdict is raised to `block` (an unverified claim status needs it) and `quarantined`
    stays false. An invalid payload gives `fail_closed("malformed-reply", context)`.
    """
    context = _context_of(payload)
    if not check_payload(payload).ok:
        return fail_closed(MALFORMED_REPLY, context)
    out = copy.deepcopy(_plain(payload))
    if out["verdict"] != REPAIR or "failure_mode" in out:
        return out
    context = out["gate_context"]
    out["claim_status"] = UNVERIFIED
    if context == TOOL_EXECUTION:
        out["deterministic_verdict"] = out["verdict"] = BLOCK
    else:
        out["quarantined"] = True
    if check_payload(out).ok:
        return out
    return fail_closed(MALFORMED_REPLY, context)


def summary(payload: Any) -> dict:
    """The compact, JSON-ready view the gate record carries. An invalid payload is summarised as its failure."""
    if not check_payload(payload).ok:
        payload = fail_closed(MALFORMED_REPLY, _context_of(payload))
    violations = payload["violations"]
    targets = []
    for item in violations:
        target = item.get("redirect_target")
        if target is not None and target not in targets:
            targets.append(target)
    return {
        "contract_version": payload["contract_version"],
        "gate_context": payload["gate_context"],
        "verdict": payload["verdict"],
        "violation_codes": [item["code"] for item in violations],
        "rules": [item["rule"] for item in violations if "rule" in item],
        "claim_status": payload.get("claim_status"),
        "quarantined": payload.get("quarantined", False),
        "failure_mode": payload.get("failure_mode"),
        "redirect_target": targets[0] if len(targets) == 1 else None,
    }


def merge_summaries(a: Any, b: Any) -> dict:
    """The stricter reading of two summaries (summary()) of the same answer, as a new summary. It never raises.

    The verdict is the strictest of the two; the violation codes, the rules and the redirect target are the union (the
    first one's order first; the target is kept only when one target is left); the claim status is `unverified` when
    either is; `quarantined` and a failure mode are kept when either has them. A summary counts as unusable, a failure to
    read it, when it is not a mapping, has no verdict word, or its `violation_codes` or `rules` is present and not a list of
    strings (`None` or a missing member is an empty list). An unusable side is replaced by the failed verification's summary
    (`summary(fail_closed(MALFORMED_REPLY, PROPOSAL))`) and merged by the rule above, so the result is never a pass when
    either side could not be read: it is the strictest of the usable side and that failure summary, with `unverified` and
    the failure mode. Two unusable sides give the failure summary. In a usable summary a claim status, failure mode or
    redirect target that is not a string is ignored, and `quarantined` is read as a truth value (unreadable counts as true)."""
    def strings(x, key):
        v = x.get(key)
        return v is None or (isinstance(v, list) and all(isinstance(i, str) for i in v))

    def usable(x):
        try:
            return (isinstance(x, dict) and _is_word(x.get("verdict"), VERDICTS)
                    and strings(x, "violation_codes") and strings(x, "rules"))
        except Exception:
            return False

    def duplicate(x):
        try:
            return copy.deepcopy(x)
        except Exception:
            return dict(x)

    unreadable = summary(fail_closed(MALFORMED_REPLY, PROPOSAL))
    if not usable(a) and not usable(b):
        return unreadable
    if not usable(a):
        a = unreadable
    if not usable(b):
        b = unreadable

    def text(x, key):
        v = x.get(key)
        return v if isinstance(v, str) else None

    def truth(x):
        try:
            return bool(x.get("quarantined"))
        except Exception:
            return True

    def union(key):
        out = []
        for x in (a, b):
            for item in x.get(key) or []:
                if item not in out:
                    out.append(item)
        return out
    targets = [t for t in (text(a, "redirect_target"), text(b, "redirect_target")) if t is not None]
    unique = list(dict.fromkeys(targets))
    claims = (text(a, "claim_status"), text(b, "claim_status"))
    merged = duplicate(a)
    merged.update({
        "verdict": strictest([a["verdict"], b["verdict"]]),
        "violation_codes": union("violation_codes"), "rules": union("rules"),
        "claim_status": UNVERIFIED if UNVERIFIED in claims else (claims[0] or claims[1]),
        "quarantined": truth(a) or truth(b),
        "failure_mode": text(a, "failure_mode") or text(b, "failure_mode"),
        "redirect_target": unique[0] if len(unique) == 1 else None,
    })
    return merged
