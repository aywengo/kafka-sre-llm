"""The in-process answer checks as verdict payloads of the verification contract (the projection).

Two inputs are projected onto `verdict_contract` payloads, always in the gate context `proposal` (the text of
an answer is shown to a person and nothing runs):

* the safety gate's assessment (`safety_verifier.ActionAssessment`): `gate_payload`;
* the answer checker's result (`checker.CheckResult`, or the dict form the service and the reviser use):
  `checker_payload`.

`in_process` combines them, `delegate_units` and `delegated` ask an optional loopback peer (see
`verifier_client`), `answer_verdict` combines the in-process and the delegated payloads, and `decide` is the
single entry that the answer path calls: it returns the payload, its summary, the one-retry decision, whether
concrete feedback exists, and the advisory counts. Nothing here has a side effect, and nothing here reads the
verifier's environment variables (`KAFKA_SRE_VERIFIER_URL` and the timeout): the caller hands over a client. The
ownership rows (R1, R3) are read from the package's shipped `ontology/operational/ownership.yaml` only when its sha256
equals the value in `ontology/PROVENANCE.json` (`_shipped_ownership_doc`); `KSRE_ONTOLOGY_PATH` and an installed `ksre` are
ignored, and any mismatch or read error fails closed as a missing invariant does.

Unverified is a claim evidence status; it is never a verdict.

The gate's rows (reason of an occurrence -> violation). A step the gate withholds (outcome `block`) and a step
it shows with a note (outcome `annotate`) both become violations. The two kinds are told apart by the message:
an advisory violation starts with `ADVISORY_PREFIX` (`is_advisory`); a withheld one does not.

    prohibited_live          ownership-violation, ksre:ownership-invariant/R1, verdict from the ownership model
                             (block_destructive: block, no redirect), claim cited
    gitops_managed           ownership-violation, ksre:ownership-invariant/R3, verdict and redirect target from the
                             ownership model (deny_and_redirect_to_gitops: repair, ksre:resource/gitops-kafka-repo),
                             claim cited
    failed_precondition      with facts blocked by ownership: ownership-violation, rule = the action id, block,
                             claim observed; otherwise missing-precondition, gate:rule/failed-precondition, repair,
                             claim unverified
    unguarded_destructive    missing-precondition, gate:rule/unguarded-destructive, repair, unverified
    approval_required        missing-precondition, gate:rule/approval-required, repair, unverified
    unverified_preconditions missing-precondition, gate:rule/unverified-preconditions, repair, unverified
    gitops_unknown           missing-precondition, gate:rule/gitops-unknown, repair, unverified

A check that cannot be evaluated is reported as missing-precondition, repair on a proposal and unverified, never
pass (`ksre:violation-category/R4`); that is why a step shown with a note is a violation too, as the pinned
verifier answers for an action without collector evidence. An annotated occurrence whose reason is one of the
withheld rows (a prose mention: the gate cannot withhold prose) gives the row of that reason, as an advisory.
Negated occurrences (outcome none) are not violations.

The claim status of the ownership rows. `gitops_managed` is `cited`: the cited source is the ownership model of
the ontology (invariant R3), and its premise, that Argo CD manages the resource, comes from the question's own
statement. `inferred` is reserved by the contract for claims with a named basis, so it is not used here.

The checker's rows (finding -> violation), all `repair` on a proposal and claim `cited` except the last:

    invented, flag_unknown                  invented-config-key, verifier:rule/invented-flag
    invented, config_unknown                invented-config-key, verifier:rule/invented-config-key
    wrong_use, config_scope                 invented-config-key, verifier:rule/invented-config-key
    invented, any other rule                invented-config-key, checker:rule/<rule>
    invented, field_unknown                 unsatisfiable-config, verifier:rule/invalid-manifest-field
    wrong_use, api_version_not_served       version-mismatch, checker:rule/api-version-not-served
    wrong_use, config_value                 unsatisfiable-config, verifier:rule/invalid-config-value
    wrong_use, any other rule               unsatisfiable-config, checker:rule/<rule>
    unverified (no reference covers it)     missing-precondition, verifier:rule/catalogue-not-covered, repair,
                                            claim unverified (an advisory: the reviser does not mark it)

Every rule id built from a reason or a checker rule replaces `_` by `-` (the schema's id pattern refuses `_`).

Delegation. `delegate_units` lists what a peer is asked about one answer: one `check_command` per logical line of a fenced
code block in which `kubectl`, `helm` or a Kafka tool (`kafka-<name>`, with or without `.sh`, with or without a path
prefix such as `bin/`) is a shell word at the start of a simple command, after optional `sudo` (and its options),
`VAR=value` assignments or `timeout <n>`. The line is sent as written, as `{"command": "<the logical line>"}`; the peer
fails closed on what it cannot parse. A command the in-process gate marks as negated is still a command in a code block
and IS sent: the peer cannot see the prose around it (a known difference, listed in the parity fixtures). Not sent:
commands outside fenced code blocks, inline code, `oc` and every other program, manifests and config snippets
(`check_manifest` has no proposal context in wire contract v1 and `check_action` needs collector evidence that the
retrieval runtime does not hold), and the lines the gate itself wrote. More than 32 commands are not a timeout: the
delegated result is then a missing-precondition payload (gate:rule/too-many-commands, repair, unverified) and nothing is
sent. The delegation of one attempt stops when `DELEGATION_DEADLINE_S` has passed: the units not yet sent are not sent and
the result is a `timeout` failure; each request is given only the time that is left (`timeout_s`).
"""
from __future__ import annotations

import copy
import hashlib
import json
import re
import time
from pathlib import Path
from typing import Any, Iterable, List, Optional, Tuple

from . import verdict_contract as vc

BLOCK_OUTCOME = "block"          # safety_verifier.BLOCK
ANNOTATE_OUTCOME = "annotate"    # safety_verifier.ANNOTATE
INVENTED, WRONG_USE, UNVERIFIED_LEVEL = "invented", "wrong_use", "unverified"   # checker levels
FLAGGED_LEVELS = (INVENTED, WRONG_USE)

MAX_UNITS = 32
DELEGATION_DEADLINE_S = 10.0   # one attempt's delegation stops here; tests patch it small
RETRY_MAX = vc.MAX_RETRIES
ADVISORY_PREFIX = "shown with a note: "
GATE_RULE_PREFIX = "gate:rule/"
VERIFIER_RULE_PREFIX = "verifier:rule/"
CHECKER_RULE_PREFIX = "checker:rule/"
R1_ID = "ksre:ownership-invariant/R1"
R3_ID = "ksre:ownership-invariant/R3"
TOO_MANY_RULE = GATE_RULE_PREFIX + "too-many-commands"
NOT_COVERED_RULE = VERIFIER_RULE_PREFIX + "catalogue-not-covered"

_SUBJECT = re.compile(r"-{0,2}[A-Za-z0-9][A-Za-z0-9._-]{0,252}")
_ACTION_ID = re.compile(r"ksre:action/[A-Za-z0-9][A-Za-z0-9-]*")
_GATE_TAG = "[safety gate]"       # safety_verifier.GATE_TAG
_ONTOLOGY_DIR = Path(__file__).resolve().parent / "ontology"   # the shipped copy (tests patch it)
_OWNERSHIP_REL = "operational/ownership.yaml"
_OWNERSHIP_CACHE: dict = {}
_MESSAGES = {
    "prohibited_live": "a Strimzi-managed CA Secret is never changed live",
    "gitops_managed": "Argo CD manages this resource; the change goes through Git",
    "failed_ownership": "the observed facts show that ownership blocks this step",
    "failed_precondition": "a precondition of this step is not met",
    "unguarded_destructive": "the checks of this step's preconditions are missing before it",
    "approval_required": "this destructive step needs a person's approval and its preconditions checked",
    "unverified_preconditions": "the preconditions of this step are not verified",
    "gitops_unknown": "it is not known whether Argo CD manages this resource",
    "unclassified": "this step could not be classified",
    "invented": "the name does not exist in the reference",
    "wrong_use": "the value or the use is not accepted by the reference",
    "not_covered": "no reference covers this item",
    "too_many": "too many commands to check; nothing was sent",
}


# ---------------------------------------------------------------------------- small helpers


def _slug(text: Any) -> str:
    """A rule-id segment: lower case, `_` and any other character outside [a-z0-9-] replaced by `-`."""
    out = re.sub(r"[^a-z0-9-]", "-", str(text).lower()).strip("-")
    return out or "unknown"


def _field(obj: Any, name: str, default: Any = None) -> Any:
    if isinstance(obj, dict):
        return obj.get(name, default)
    return getattr(obj, name, default)


def _finding_fields(finding: Any) -> Tuple[str, str, str]:
    """(level, rule, item text) of a checker Finding or of its dict form."""
    if isinstance(finding, dict):
        return str(finding.get("level", "")), str(finding.get("rule", "")), str(finding.get("text", ""))
    item = getattr(finding, "item", None)
    return str(getattr(finding, "level", "")), str(getattr(finding, "rule", "")), str(getattr(item, "text", ""))


def _findings(check: Any) -> list:
    if check is None:
        return []
    items = check.get("findings", []) if isinstance(check, dict) else getattr(check, "findings", [])
    return list(items or [])


def _subject_of(text: str) -> Optional[str]:
    return text if _SUBJECT.fullmatch(text or "") else None


def _message(key: str, advisory: bool) -> str:
    return (ADVISORY_PREFIX if advisory else "") + _MESSAGES[key]


def is_advisory(violation: Any) -> bool:
    """True for a violation of a step that the gate SHOWS with a note (or of an item no reference covers)."""
    message = violation.get("message") if isinstance(violation, dict) else None
    return isinstance(message, str) and message.startswith(ADVISORY_PREFIX)


def withheld_violations(payload: Any) -> list:
    """The violations of a payload that are not advisories: a step the gate withholds, or a finding the reviser
    marks. A copy; an invalid payload has none (it is a verification failure, not feedback)."""
    if not vc.check_payload(payload).ok:
        return []
    return [copy.deepcopy(v) for v in payload["violations"] if not is_advisory(v)]


def advisory_violations(payload: Any) -> list:
    if not vc.check_payload(payload).ok:
        return []
    return [copy.deepcopy(v) for v in payload["violations"] if is_advisory(v)]


def _status(rows: Iterable[Tuple[dict, str]]) -> str:
    """unverified when any row is, else observed when any is, else cited."""
    statuses = [status for _, status in rows]
    if vc.UNVERIFIED in statuses:
        return vc.UNVERIFIED
    if vc.OBSERVED in statuses:
        return vc.OBSERVED
    return vc.CITED


def _build(gate_context: str, rows: List[Tuple[dict, str, str]]) -> dict:
    """rows: (violation, claim status, verdict). Exact duplicates are dropped; the verdict is the strictest."""
    unique: List[Tuple[dict, str, str]] = []
    for row in rows:
        if all(row[0] != other[0] for other in unique):
            unique.append(row)
    if not unique:
        return vc.make_result(gate_context, [], claim_status=vc.CITED)
    verdict = vc.strictest(verdict for _, _, verdict in unique)
    claim = _status((violation, status) for violation, status, _ in unique)
    return vc.make_result(gate_context, [violation for violation, _, _ in unique], claim_status=claim, verdict=verdict)


# ---------------------------------------------------------------------------- the ownership model


def _shipped_ownership_doc() -> Optional[dict]:
    """The ownership model of the shipped package directory, or None. The file is read only when its sha256 equals the
    value in the directory's PROVENANCE.json; the environment override of the package loader and an installed `ksre` are
    never consulted. Any mismatch or read error is None (the rows then fail closed)."""
    key = str(_ONTOLOGY_DIR)
    if key in _OWNERSHIP_CACHE:
        return _OWNERSHIP_CACHE[key]
    doc = None
    try:
        import yaml
        expected = json.loads((_ONTOLOGY_DIR / "PROVENANCE.json").read_text(encoding="utf-8"))["files"][_OWNERSHIP_REL]
        raw = (_ONTOLOGY_DIR / _OWNERSHIP_REL).read_bytes()
        if isinstance(expected, str) and hashlib.sha256(raw).hexdigest() == expected:
            loaded = yaml.safe_load(raw)
            doc = loaded if isinstance(loaded, dict) else None
    except Exception:
        doc = None
    _OWNERSHIP_CACHE[key] = doc
    return doc


def _ownership_row(invariant_id: str) -> Optional[Tuple[str, Optional[str]]]:
    """(verdict, redirect target) of an ownership invariant from the shipped, hash-checked ownership model, by rule R10 of
    verification.yaml: deny_and_redirect_to_gitops or deny_and_redirect_to_cr is repair with the redirect target
    when it is a non-empty string; any other on_violation that is not null is block with no redirect target.
    None when the model is not the pinned file or does not have the invariant."""
    try:
        doc = _shipped_ownership_doc()
        if doc is None:
            return None
        for invariant in doc.get("invariants") or []:
            if invariant.get("id") != invariant_id:
                continue
            on_violation = invariant.get("on_violation")
            target = invariant.get("redirect_target")
            if on_violation in ("deny_and_redirect_to_gitops", "deny_and_redirect_to_cr"):
                return vc.REPAIR, (target if isinstance(target, str) and target else None)
            if isinstance(on_violation, str) and on_violation:
                return vc.BLOCK, None
            return None
    except Exception:
        return None
    return None


# ---------------------------------------------------------------------------- the gate's assessment


def _gate_row(occurrence: Any, advisory: bool) -> Optional[Tuple[dict, str, str]]:
    """(violation, claim status, verdict) of one occurrence, or None when the ownership model lacks its invariant."""
    reason = str(_field(occurrence, "reason", ""))
    action_id = str(_field(occurrence, "action_id", ""))
    if reason in ("prohibited_live", "gitops_managed"):
        invariant = R1_ID if reason == "prohibited_live" else R3_ID
        row = _ownership_row(invariant)
        if row is None:
            return None
        verdict, target = row
        return (vc.violation(vc.OWNERSHIP_VIOLATION, rule=invariant, message=_message(reason, advisory),
                             redirect_target=target), vc.CITED, verdict)
    if reason == "failed_precondition":
        if _field(occurrence, "facts_status") == "blocked_by_ownership" and _ACTION_ID.fullmatch(action_id):
            return (vc.violation(vc.OWNERSHIP_VIOLATION, rule=action_id, message=_message("failed_ownership", advisory)),
                    vc.OBSERVED, vc.BLOCK)
        key = "failed_precondition"
    elif reason in ("unguarded_destructive", "approval_required", "unverified_preconditions", "gitops_unknown"):
        key = reason
    else:
        return (vc.violation(vc.MISSING_PRECONDITION, rule=GATE_RULE_PREFIX + "unclassified-step",
                             message=_message("unclassified", advisory)), vc.UNVERIFIED, vc.REPAIR)
    return (vc.violation(vc.MISSING_PRECONDITION, rule=GATE_RULE_PREFIX + _slug(key), message=_message(key, advisory)),
            vc.UNVERIFIED, vc.REPAIR)


def gate_payload(assessment: Any, *, gate_context: str = vc.PROPOSAL) -> dict:
    """One verdict payload for an `ActionAssessment`. No step: pass, claim cited."""
    rows: List[Tuple[dict, str, str]] = []
    for occurrence in list(_field(assessment, "occurrences", None) or []):
        outcome = _field(occurrence, "outcome")
        if outcome not in (BLOCK_OUTCOME, ANNOTATE_OUTCOME):
            continue
        row = _gate_row(occurrence, advisory=(outcome == ANNOTATE_OUTCOME))
        if row is None:
            return vc.fail_closed(vc.MALFORMED_REPLY, gate_context)  # the ownership model lacks its invariant
        rows.append(row)
    return _build(gate_context, rows)


# ---------------------------------------------------------------------------- the checker's findings


def _finding_row(level: str, rule: str, text: str) -> Optional[Tuple[dict, str, str]]:
    subject = _subject_of(text)
    if level == UNVERIFIED_LEVEL:
        return (vc.violation(vc.MISSING_PRECONDITION, rule=NOT_COVERED_RULE, message=_message("not_covered", True),
                             subject=subject), vc.UNVERIFIED, vc.REPAIR)
    if level == INVENTED:
        if rule == "flag_unknown":
            code, rule_id = vc.INVENTED_CONFIG_KEY, VERIFIER_RULE_PREFIX + "invented-flag"
        elif rule == "field_unknown":
            code, rule_id = vc.UNSATISFIABLE_CONFIG, VERIFIER_RULE_PREFIX + "invalid-manifest-field"
        elif rule == "config_unknown":
            code, rule_id = vc.INVENTED_CONFIG_KEY, VERIFIER_RULE_PREFIX + "invented-config-key"
        else:
            code, rule_id = vc.INVENTED_CONFIG_KEY, CHECKER_RULE_PREFIX + _slug(rule)
        return vc.violation(code, rule=rule_id, message=_message("invented", False), subject=subject), vc.CITED, vc.REPAIR
    if level == WRONG_USE:
        if rule == "config_scope":
            code, rule_id = vc.INVENTED_CONFIG_KEY, VERIFIER_RULE_PREFIX + "invented-config-key"
        elif rule == "api_version_not_served":
            code, rule_id = vc.VERSION_MISMATCH, CHECKER_RULE_PREFIX + "api-version-not-served"
        elif rule == "config_value":
            code, rule_id = vc.UNSATISFIABLE_CONFIG, VERIFIER_RULE_PREFIX + "invalid-config-value"
        else:
            code, rule_id = vc.UNSATISFIABLE_CONFIG, CHECKER_RULE_PREFIX + _slug(rule)
        return vc.violation(code, rule=rule_id, message=_message("wrong_use", False), subject=subject), vc.CITED, vc.REPAIR
    return None


def checker_payload(check: Any, *, gate_context: str = vc.PROPOSAL) -> dict:
    """One verdict payload for a `CheckResult` or its dict form. Findings of a level that is neither flagged nor
    `unverified` are not violations. No finding: pass, claim cited."""
    rows = []
    for finding in _findings(check):
        level, rule, text = _finding_fields(finding)
        row = _finding_row(level, rule, text)
        if row is not None:
            rows.append(row)
    return _build(gate_context, rows)


# ---------------------------------------------------------------------------- in-process verdict, feedback, advisories


def in_process(assessment: Any = None, check: Any = None) -> dict:
    """The combined in-process payload of the inputs that are given (pass, claim cited, when none)."""
    payloads = []
    if assessment is not None:
        payloads.append(gate_payload(assessment))
    if check is not None:
        payloads.append(checker_payload(check))
    if not payloads:
        return vc.make_result(vc.PROPOSAL, [], claim_status=vc.CITED)
    return vc.combine(*payloads)


def feedback_available(assessment: Any = None, check: Any = None) -> bool:
    """True when a retry has something concrete to feed back: at least one step the gate withholds whose row is a
    `repair` (a block row cannot be repaired by a rewrite), or at least one flagged checker finding
    (invented, wrong_use: the findings `revise.flagged` marks)."""
    for occurrence in list(_field(assessment, "occurrences", None) or []):
        if _field(occurrence, "outcome") != BLOCK_OUTCOME:
            continue
        row = _gate_row(occurrence, advisory=False)
        if row is not None and row[2] == vc.REPAIR:
            return True
    return any(_finding_fields(f)[0] in FLAGGED_LEVELS for f in _findings(check))


def advisories(assessment: Any = None, check: Any = None) -> dict:
    """{"annotated": n, "not_covered": n}: occurrences the gate shows with a note, findings no reference covers."""
    annotated = sum(1 for o in list(_field(assessment, "occurrences", None) or [])
                    if _field(o, "outcome") == ANNOTATE_OUTCOME)
    not_covered = sum(1 for f in _findings(check) if _finding_fields(f)[0] == UNVERIFIED_LEVEL)
    return {"annotated": annotated, "not_covered": not_covered}


# ---------------------------------------------------------------------------- delegation to an optional peer

_FENCE = re.compile(r"^\s*(`{3,}|~{3,})\s*([^\s`]*)")
_GATE_LINE = re.compile(r"^\s*(?:#|//|--|>)\s*(?:\*\*)?" + re.escape(_GATE_TAG))   # a comment or note the gate wrote
_ASSIGNMENT = re.compile(r"[A-Za-z_][A-Za-z0-9_]*=")
_DURATION = re.compile(r"[0-9]+(?:\.[0-9]+)?[smhd]?")
_KAFKA_TOOL = re.compile(r"kafka-[A-Za-z0-9][A-Za-z0-9._-]*")
_SUDO_VALUE_OPTIONS = frozenset({"-u", "-g", "-h", "-p", "-C", "-D", "-R", "-T", "-U", "--user", "--group", "--host",
                                 "--prompt", "--close-from", "--chdir", "--chroot", "--command-timeout", "--other-user"})
_TIMEOUT_VALUE_OPTIONS = frozenset({"-s", "-k", "--signal", "--kill-after"})


def _closes(raw: str, fence: Tuple[str, int]) -> bool:
    """A closing fence: the same character, at least the opening length, and nothing else on the line."""
    text = raw.strip()
    return len(text) >= fence[1] and text == fence[0] * len(text)


def _simple_commands(line: str) -> List[List[str]]:
    """The words of each simple command of a logical line: the line is split at `|`, `||`, `&&`, `&`, `;`, `(`, `)` and a
    backquote outside quotes. A quoted string stays inside its word."""
    commands: List[str] = []
    current: List[str] = []
    quote = None
    i = 0
    while i < len(line):
        ch = line[i]
        if quote is not None:
            current.append(ch)
            if ch == "\\" and quote == '"' and i + 1 < len(line):
                i += 1
                current.append(line[i])
            elif ch == quote:
                quote = None
        elif ch in "'\"":
            quote = ch
            current.append(ch)
        elif ch == "\\" and i + 1 < len(line):
            current.append(ch)
            i += 1
            current.append(line[i])
        elif ch in "|;&()`":
            commands.append("".join(current))
            current = []
        else:
            current.append(ch)
        i += 1
    commands.append("".join(current))
    return [part.split() for part in commands if part.strip()]


def _command_word(words: List[str]) -> Optional[str]:
    """The program of a simple command after optional `sudo` (and its options), `VAR=value` words and `timeout <n>`."""
    i = 0
    while i < len(words):
        word = words[i]
        if _ASSIGNMENT.match(word):
            i += 1
        elif word == "sudo":
            i += 1
            while i < len(words) and words[i].startswith("-"):
                if words[i] == "--":
                    i += 1
                    break
                i += 2 if words[i] in _SUDO_VALUE_OPTIONS else 1
        elif word == "timeout":
            j = i + 1
            while j < len(words) and words[j].startswith("-"):
                j += 2 if words[j] in _TIMEOUT_VALUE_OPTIONS else 1
            if j < len(words) and _DURATION.fullmatch(words[j]):
                i = j + 1
            else:
                return word
        else:
            return word
    return None


def _is_delegable(line: str) -> bool:
    for words in _simple_commands(line):
        program = _command_word(words)
        if program is None:
            continue
        name = program.rsplit("/", 1)[-1]
        if name in ("kubectl", "helm"):
            return True
        if _KAFKA_TOOL.fullmatch(name):
            return True
    return False


def _strip_prompt(line: str) -> str:
    line = line.strip()
    return line[2:].strip() if line.startswith("$ ") else line


def delegate_units(text: str) -> List[Tuple[str, dict]]:
    """[(tool, arguments)] a peer is asked about one answer: one `check_command` per logical line of a fenced code block in
    which kubectl, helm or a Kafka tool (`kafka-<name>` with or without `.sh` and a path prefix) is the program of a simple
    command (after optional `sudo` and its options, `VAR=value` words and `timeout <n>`), in order; an identical line is
    asked once. The line is sent as written. The logical line joins a line that ends in a backslash with the next ones; a `$ `
    prompt is stripped; comments, yaml blocks, the lines the gate itself wrote (a comment or note that begins with the gate
    tag) and every other program are left out. A fence closes only with the same character and at least the opening
    length. More than MAX_UNITS units are returned as they are: `delegated` refuses to send them."""
    units: List[Tuple[str, dict]] = []
    if not isinstance(text, str):
        return units
    fence: Optional[Tuple[str, int]] = None
    lang = ""
    pending = ""
    seen = set()

    def flush() -> None:
        nonlocal pending
        line = pending.strip()
        pending = ""
        if line and line not in seen and _is_delegable(line):
            seen.add(line)
            units.append(("check_command", {"command": line}))

    for raw in text.split("\n"):
        if fence is None:
            match = _FENCE.match(raw)
            if match:
                fence, lang, pending = (match.group(1)[0], len(match.group(1))), match.group(2).lower(), ""
            continue
        if _closes(raw, fence):
            flush()
            fence = None
            continue
        if lang in ("yaml", "yml"):
            continue
        if _GATE_LINE.match(raw):
            flush()
            continue
        stripped = raw.strip()
        if not pending and (not stripped or stripped.startswith("#")):
            continue
        if stripped.endswith("\\"):
            pending = (pending + " " + _strip_prompt(stripped[:-1]).strip()).strip()
            continue
        pending = (pending + " " + _strip_prompt(stripped)).strip() if pending else _strip_prompt(stripped)
        flush()
    if fence is not None:
        flush()
    return units


def _too_many() -> dict:
    return vc.make_result(
        vc.PROPOSAL,
        [vc.violation(vc.MISSING_PRECONDITION, rule=TOO_MANY_RULE, message=_MESSAGES["too_many"])],
        claim_status=vc.UNVERIFIED,
    )


def delegated_detail(verifier: Any, text: str) -> Optional[Tuple[dict, int]]:
    """(the combined result of the peer's answers about the commands of `text`, the number of commands that did not pass), or
    None (no verifier, or no command). The whole delegation stops at the first payload that names a failure mode: a dead peer
    is not called again; it also stops when DELEGATION_DEADLINE_S has passed, the rest is not sent and the result carries a
    `timeout` failure. Each request gets only the time that is left of the deadline (`timeout_s`, which can only shorten the
    client's own deadline), so one attempt ends within the deadline plus a small margin. A command that was not sent counts as not passed. More than MAX_UNITS commands send nothing and give
    the too-many-commands payload."""
    if verifier is None:
        return None
    units = delegate_units(text)
    if not units:
        return None
    if len(units) > MAX_UNITS:
        return _too_many(), len(units)
    started = time.monotonic()
    payloads = []
    passed = 0
    for tool, arguments in units:
        left = DELEGATION_DEADLINE_S - (time.monotonic() - started)
        if left <= 0:
            payloads.append(vc.fail_closed(vc.TIMEOUT, vc.PROPOSAL))
            break
        payload = verifier.check(tool, arguments, gate_context=vc.PROPOSAL, timeout_s=left)   # the request never outlives the deadline
        payloads.append(payload)
        if isinstance(payload, dict) and "failure_mode" in payload:
            break
        if isinstance(payload, dict) and payload.get("verdict") == vc.PASS:
            passed += 1
    return vc.combine(*payloads), len(units) - passed


def delegated(verifier: Any, text: str) -> Optional[dict]:
    """The combined result of the peer's answers about the commands of `text`, or None (see `delegated_detail`)."""
    detail = delegated_detail(verifier, text)
    return None if detail is None else detail[0]


def answer_verdict(assessment: Any = None, check: Any = None, *, verifier: Any = None, text: str = "") -> dict:
    """The in-process payload combined with the delegated one when there is one (R11: a failed verification never
    lowers an in-process block, and an in-process pass does not lift a peer's repair or block)."""
    local = in_process(assessment, check)
    remote = delegated(verifier, text)
    if remote is None:
        return local
    return vc.combine(local, remote)


def decide(assessment: Any = None, check: Any = None, *, verifier: Any = None, text: str = "",
           retries_used: int = 0) -> dict:
    """The single entry of the answer path. No side effects.

    Returns {"payload", "summary", "retry": {"permitted", "reason", "used", "max", "take"}, "feedback",
    "delegated", "remote", "remote_unpassed", "advisories"}; `remote` is the peer's combined payload (None when nothing was
    delegated) and `remote_unpassed` the number of commands that did not pass (0 when nothing was delegated). `permitted` is `verdict_contract.retry_decision(...).retry`; `feedback` is
    `feedback_available`. `take` is true only when the retry is permitted and there is feedback. A permitted
    retry without feedback is declined: `reason` is `no_feedback` (permitted stays true, take is false).
    """
    detail = delegated_detail(verifier, text)
    remote = None if detail is None else detail[0]
    local = in_process(assessment, check)
    payload = local if remote is None else vc.combine(local, remote)
    decision = vc.retry_decision(payload, retries_used=retries_used)
    feedback = feedback_available(assessment, check)
    reason = decision.reason
    if decision.retry and not feedback:
        reason = vc.NO_FEEDBACK
    return {
        "payload": payload,
        "summary": vc.summary(payload),
        "retry": {"permitted": decision.retry, "reason": reason, "used": retries_used, "max": RETRY_MAX,
                  "take": bool(decision.retry and feedback)},
        "feedback": feedback,
        "delegated": remote is not None,
        "remote": remote,
        "remote_unpassed": 0 if detail is None else detail[1],
        "advisories": advisories(assessment, check),
    }
