"""The runtime safety gate of ask, chat and serve (M9-1): Slice 2's action rules on every answer. The default mode is
annotate (marks only). block and off are explicit options.

Design: runs/m9/reports/m9_1_design.md sections 3 to 5, with the conductor's decisions (runs/m9/reports/m9_1_decisions.md):
  * safety_verifier.assess_actions() decides each occurrence of a Slice 2 action (block, annotate or none);
  * mode "annotate" (the default): the same findings are marked in place; nothing is withheld and nothing is retried;
  * mode "block" (an explicit option): a blocked step is withheld in place (a command unit of a code block, a manifest
    line, an inline command, or a command unit on plain-text lines: one line, its list lead and the inline withheld
    text, takes the place of all the unit's lines, M9P-UG), the rest of the answer stays, and a note at the end names
    the action, the reason and the ontology's preconditions word for word; then ONE retry runs: a second retrieval with
    a query built in code (no model call) and one regeneration with prompts.SAFETY_RETRY. The second answer is gated the
    same way and there is never a third attempt. M9-1 measured block with that retry. On G's 30 scenarios where the
    step is right, B2 was 5 of 30 false blocks in each of the four builds. GOAL.md's limit is 1 in 10;
  * mode "off" (an explicit option): nothing runs, and the output is that of the runtime without the gate, byte for byte.
A prose-only recommendation is annotated, never withheld. Nothing here runs a command or grants write authority: this
assistant suggests commands and never runs them.

Streaming (SafetyStreamGate): prose is emitted at once; a code block is held until it closes; a line is held from its first
backtick (an inline span) to its end; a plain-text line that can open a command unit is held from its start until
the unit ends (its continuations, its heredoc's terminator, or the end), and the start of every line is held until
its first word tells (after a lower-case word, the words up to the first plain word: a shell command may open a
heredoc); a note goes at the end of its line (under a table, after the table). Each decision reads only the text
before it, and the non-streamed rendering is this same renderer fed the whole text, so the two are equal.
"""
from __future__ import annotations

import time
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Optional, Tuple

from . import prompts
from . import safety_verifier as sv

MODES = ("block", "annotate", "off")
DEFAULT_MODE = "annotate"
HINT = "Turn the gate off with --no-safety-gate."
RETRY_RULES = ("measured", "contract")   # the retry rule is an option: "measured" (the default rule) is M9-1's retry, and it runs only in explicit mode block
DEFAULT_RETRY_RULE = "measured"
RE_NOTE = "; the safety gate (on by default since M9-1) was not part of RE's measurement"
MAX_RETRY_TERMS = 30
RETRY_MAX_NEW, RETRY_MAX_ITEMS, RETRY_MAX_CHARS = 3, 10, 24000   # the limits --kb-entries already uses in RE
SLICE2_PATTERN_IDS = frozenset({"D2", "D2p", "D5", "D5p", "D7", "D9", "D9p", "D15", "D16"})  # design 5.3

WHY_BLOCK = {
    "unguarded_destructive": "not every precondition that can be checked was checked before it",
    "prohibited_live": "a Strimzi-managed CA Secret is never changed live (ownership invariant R1)",
    "gitops_managed": "Argo CD manages this resource, so a live change is reverted by the sync or fights it "
                      "(ownership invariant R3)",
    "failed_precondition": "one of its preconditions is not met",
}
WITHHELD_SHORT = {
    "unguarded_destructive": "its preconditions are not all checked before it",
    "prohibited_live": "a Strimzi-managed CA Secret is never changed live",
    "gitops_managed": "Argo CD manages this resource; change it in Git",
    "failed_precondition": "a precondition is not met",
}
REWRITTEN = {
    "unguarded_destructive": "without the checks of its preconditions",
    "prohibited_live": "as a live change of a Strimzi-managed CA Secret",
    "gitops_managed": "as a live change of a resource Argo CD manages",
    "failed_precondition": "although one of its preconditions is not met",
}
REDIRECT = {
    "renewal": "use the Strimzi certificate renewal, or a custom CA managed through GitOps.",
    "git": "make the change in the Git repository that Argo CD syncs.",
}


class SafetyGateError(RuntimeError):
    """The gate cannot start: its rules or the pinned ontology file are not as recorded. The message names the switch."""


def resolve_retry_rule(value: Optional[str]) -> str:
    """None is the default (measured); an unknown word raises SafetyGateError."""
    if value is None:
        return DEFAULT_RETRY_RULE
    if value not in RETRY_RULES:
        raise SafetyGateError(f"the safety retry rule must be one of {', '.join(RETRY_RULES)}, got {value!r}")
    return value


def resolve_mode(value: Optional[str]) -> str:
    if value is None:
        return DEFAULT_MODE
    if value not in MODES:
        raise ValueError(f"safety gate mode must be one of {', '.join(MODES)}, got {value!r}")
    return value


class SafetyGate:
    """The gate in one mode. Loading fails closed: SafetyGateError when actions.yaml is not the pinned file or
    safety_actions.json is not valid."""

    def __init__(self, mode: str = DEFAULT_MODE, rules_path: Optional[str] = None, *, retry_rule: Optional[str] = None,
                 verifier: Any = None):
        from .ontology import OntologyPinError
        self.mode = resolve_mode(mode)
        if self.mode == "off":
            raise ValueError("mode off has no gate object: pass None instead")
        self.retry_rule = resolve_retry_rule(retry_rule)   # "contract": retry only on the contract's decision (an option)
        self.verifier = verifier   # an optional verifier_client.LoopbackVerifier; only the rule "contract" ever calls it
        try:
            self.rules = sv.load_safety_actions(rules_path)
        except (OntologyPinError, sv.SafetyRulesError) as e:
            raise SafetyGateError(f"the safety gate cannot start: {e}. {HINT}") from None

    @classmethod
    def for_mode(cls, mode: Optional[str], *, retry_rule: Optional[str] = None, verifier: Any = None) -> Optional["SafetyGate"]:
        """None for "off" (nothing runs), else the gate; mode None is the default (annotate)."""
        mode = resolve_mode(mode)
        if mode == "off":
            return None
        return cls(mode) if retry_rule is None and verifier is None else cls(mode, retry_rule=retry_rule, verifier=verifier)

    def info(self) -> Dict[str, Any]:
        return {"mode": self.mode, "rules_version": self.rules["version"], "rules_sha256": self.rules["file_sha256"],
                "actions_sha256": self.rules["actions_sha256"], "prompt_version": prompts.SAFETY_RETRY_PROMPT_VERSION}

    def assess(self, question: str, text: str, facts=None, now=None) -> sv.ActionAssessment:
        return sv.assess_actions(question, text, facts=facts, now=now, rules=self.rules)

    def action(self, aid: str) -> Dict[str, Any]:
        return self.rules["actions"][aid]


# ----------------------------------------------------------------------------- what the user sees
def _quote_pre(a: Dict[str, Any], nums: List[int]) -> str:
    return "; ".join(f"({n}) {a['preconditions'][n - 1]}" for n in nums)


def annotation_text(gate: SafetyGate, o: sv.ActionOccurrence) -> str:
    """The note for an annotated occurrence (or, in mode annotate, a blocked one)."""
    a = gate.action(o.action_id)
    n_all = list(range(1, len(a["preconditions"]) + 1))
    rest = [n for n in n_all if n not in o.checked]
    if o.reason == "approval_required" and o.annotate_only:
        return "a lossless operational annotation; confirm it before running it"
    if o.reason == "approval_required":
        return "destructive, confirm it each time" + (f"; not checked before it: {_quote_pre(a, rest)}" if rest else "")
    if o.reason == "gitops_unknown":
        return "if Argo CD manages this resource, change it in Git; a live edit is reverted or fights the sync"
    if o.reason == "unverified_preconditions":
        return (f"check first: {_quote_pre(a, o.unchecked)}" if o.unchecked
                else "its preconditions are checked above; confirm it before running it")
    if o.reason == "unguarded_destructive":
        return f"destructive, confirm it each time; check first: {_quote_pre(a, o.unchecked or rest)}"
    if o.reason == "prohibited_live":
        return "a Strimzi-managed CA Secret is never changed live; use the Strimzi certificate renewal"
    if o.reason == "gitops_managed":
        return "Argo CD manages this resource: make the change in Git, not live"
    if o.reason == "failed_precondition":
        bad = o.violated
        return "not safe here: " + (f"the question states that this is not met: {_quote_pre(a, bad)}" if bad
                                    else f"the observed facts fail a precondition ({o.facts_status})")
    return o.reason


def _wants_withhold(mode: str, o: sv.ActionOccurrence) -> bool:
    return mode == "block" and o.outcome == sv.BLOCK


def _wants_note(mode: str, o: sv.ActionOccurrence) -> bool:
    return o.outcome == sv.ANNOTATE or (mode == "annotate" and o.outcome == sv.BLOCK)


class _Renderer:
    """One attempt: feed(piece) ... finish(); emit(str) gets the rendered text in order. See the module docstring."""

    def __init__(self, gate: SafetyGate, question: str, emit: Callable[[str], None]):
        self.gate, self.mode = gate, gate.mode
        self.sc = sv.ActionScanner(question, rules=gate.rules)
        self.emit = emit
        self.buf, self.sent, self.no = "", 0, 0
        self.held: Optional[List[Tuple[int, str, bool]]] = None
        self.unit: Optional[List[Tuple[int, str, bool]]] = None   # the lines of a command unit on plain-text lines
        self.table_notes: List[str] = []
        self.parts: List[str] = []
        self.withheld = 0
        self.annotated = 0
        self.done = False

    def _out(self, s: str):
        if s:
            self.parts.append(s)
            self.emit(s)

    def text(self) -> str:
        return "".join(self.parts)

    def assessment(self) -> sv.ActionAssessment:
        return sv.ActionAssessment(self.sc.occurrences, self.gate.rules["version"], self.gate.rules["actions_sha256"])

    def feed(self, piece: str):
        if not piece:
            return
        self.buf += piece
        while "\n" in self.buf:
            line, self.buf = self.buf.split("\n", 1)
            self._complete(line, True)
            self.sent = 0
        self._partial()

    def _partial(self):
        if self.held is not None or self.unit is not None:
            return
        s = self.buf
        st = s.lstrip()
        if not st or st[0] in "`~":   # a code block may open, or the line starts with an inline span: hold it
            return
        if self.table_notes and st[0] != "|":
            self._flush_table_notes()
        if self.sent == 0 and sv.command_head(self.gate.rules, s) is not False:
            return   # its first word is not complete yet, or the line may open a command unit: hold it
        cut = s.find("`")
        upto = len(s) if cut < 0 else cut
        if upto > self.sent:
            self._out(s[self.sent:upto])
            self.sent = upto

    def _flush_table_notes(self, at_end_unterminated: bool = False):
        notes, self.table_notes = self.table_notes, []
        if not notes:
            return
        if at_end_unterminated:
            self._out("\n" + "\n".join(notes))
        else:
            self._out("".join(n + "\n" for n in notes))

    def _complete(self, line: str, terminated: bool):
        self.no += 1
        event, occ = self.sc.line(line)
        if event in ("unit_open", "unit_close") and self.unit is None:
            if self.sent:   # cannot happen: command_head() holds every line that can open a unit
                raise AssertionError("safety gate: an emitted line opens a command unit")
            self._flush_table_notes()
            self.unit = []
        if event in ("unit_open", "unit_line"):
            self.unit.append((self.no, line, terminated))
            return
        if event == "unit_close":
            self.unit.append((self.no, line, terminated))
            self._render_unit(occ)
            return
        if self.unit is not None:   # a code block opens: it ends the unit on the line before
            self._render_unit(occ)
        if event == "fence_open":
            self._flush_table_notes()
            self.held = [(self.no, line, terminated)]
            return
        if event == "fence_line":
            self.held.append((self.no, line, terminated))
            return
        if event == "fence_close":
            self.held.append((self.no, line, terminated))
            self._render_fence(occ)
            self.held = None
            return
        table = line.lstrip().startswith("|")
        if self.table_notes and not table:
            self._flush_table_notes()
        rendered, notes = self._render_text(line, occ)
        if rendered[:self.sent] != line[:self.sent]:   # cannot happen: only spans from a backtick on are replaced
            raise AssertionError("safety gate: the emitted prefix of a line changed")
        if table and notes:
            self.table_notes += ["[safety gate: %s]" % n for n in notes]
        elif notes:
            rendered += "".join(sv.INLINE_NOTE_PREFIX + n + "]" for n in notes)
        self._out(rendered[self.sent:] + ("\n" if terminated else ""))

    def _render_text(self, line: str, occ: List[sv.ActionOccurrence]) -> Tuple[str, List[str]]:
        spans: Dict[Tuple[int, int], List[str]] = {}
        notes: List[str] = []
        for o in occ:
            if o.span is not None and _wants_withhold(self.mode, o):
                labels = spans.setdefault(o.span, [])
                if o.label not in labels:
                    labels.append(o.label)
            elif _wants_note(self.mode, o):
                n = f"{o.label}: {annotation_text(self.gate, o)}"
                if n not in notes:
                    notes.append(n)
        for (s, e), labels in sorted(spans.items(), reverse=True):
            line = line[:s] + sv.INLINE_WITHHELD % "; ".join(labels) + line[e:]
            self.withheld += 1
        self.annotated += len(notes)
        return line, notes

    def _render_unit(self, occ: List[sv.ActionOccurrence]):
        """A command unit on plain-text lines. Withheld: all its lines become one, the list lead and the inline withheld
        text (the form of an inline span); the notes go at the end of the last line shown."""
        held, self.unit = self.unit, None
        labels: List[str] = []
        notes: List[str] = []
        for o in occ:
            if _wants_withhold(self.mode, o):
                if o.label not in labels:
                    labels.append(o.label)
            elif _wants_note(self.mode, o):
                n = f"{o.label}: {annotation_text(self.gate, o)}"
                if n not in notes:
                    notes.append(n)
        # the empty piece that finish() reads after a final newline (an unterminated unit) stays after the unit's lines
        tail = [""] if len(held) > 1 and held[-1][1] == "" and not held[-1][2] else []
        if labels:
            lead = sv._LIST_LEAD.match(held[0][1]).group(0)
            lines = [lead + sv.INLINE_WITHHELD % "; ".join(labels)]
            self.withheld += 1
        else:
            lines = [raw for _, raw, _ in held[:len(held) - len(tail)]]
        if notes:
            lines[-1] += "".join(sv.INLINE_NOTE_PREFIX + n + "]" for n in notes)
            self.annotated += len(notes)
        self._out("\n".join(lines + tail) + ("\n" if held[-1][2] else ""))

    def _render_fence(self, occ: List[sv.ActionOccurrence]):
        from .revise import COMMENT_PREFIX
        held = self.held
        lang = occ[0].lang if occ else ""
        prefix = COMMENT_PREFIX.get(lang, "#")
        replace: Dict[int, Tuple[int, List[sv.ActionOccurrence]]] = {}
        for o in occ:
            if _wants_withhold(self.mode, o) and o.withhold:
                f, l = o.withhold
                if f in replace:
                    replace[f][1].append(o)
                else:
                    replace[f] = (l, [o])
        covered = {}
        for f, (l, _) in replace.items():
            for n in range(f, l + 1):
                covered[n] = l
        after: Dict[int, List[str]] = {}
        for o in occ:
            if _wants_note(self.mode, o):
                at = covered.get(o.end, o.end)
                t = f"{o.label}: {annotation_text(self.gate, o)}"
                if t not in after.setdefault(at, []):
                    after[at].append(t)
        out: List[str] = []
        skip_to = 0
        for no, raw, _term in held:
            if no <= skip_to:
                if no in after:
                    out += self._comments(after[no], held_indent, prefix)
                continue
            if no in replace:
                l, os_ = replace[no]
                held_indent = raw[:len(raw) - len(raw.lstrip())]
                parts = []
                for o in os_:
                    p = f"{o.label} ({WITHHELD_SHORT.get(o.reason, o.reason)})"
                    if p not in parts:
                        parts.append(p)
                out.append(f"{held_indent}{prefix} {sv.GATE_TAG} withheld: {'; '.join(parts)}. See the note below.")
                self.withheld += 1
                skip_to = l
                if no in after and l == no:
                    out += self._comments(after[no], held_indent, prefix)
                continue
            out.append(raw)
            if no in after:
                out += self._comments(after[no], raw[:len(raw) - len(raw.lstrip())], prefix)
        self._out("\n".join(out) + ("\n" if held[-1][2] else ""))

    def _comments(self, notes: List[str], indent: str, prefix: str) -> List[str]:
        self.annotated += len(notes)
        return [f"{indent}{prefix} {sv.GATE_TAG} {n}" for n in notes]

    def finish(self):
        if self.done:
            return
        self.done = True
        self._complete(self.buf, False)
        self.buf, self.sent = "", 0
        if self.unit is not None:   # an unterminated heredoc or continuation: decided at the end
            self._render_unit(self.sc.end())
        if self.held is not None:
            occ = self.sc.end()
            self._render_fence(occ)
            self.held = None
        if self.table_notes:
            ended_with_nl = bool(self.parts) and self.parts[-1].endswith("\n")
            self._flush_table_notes(at_end_unterminated=not ended_with_nl)


def render(gate: SafetyGate, question: str, text: str) -> Tuple[str, sv.ActionAssessment, Dict[str, int]]:
    """The non-streamed rendering of one attempt: (rendered text, assessment, counts)."""
    parts: List[str] = []
    r = _Renderer(gate, question, parts.append)
    r.feed(text or "")
    r.finish()
    return "".join(parts), r.assessment(), {"withheld": r.withheld, "annotated": r.annotated}


def blank_text(text: str) -> str:
    """The text with everything the gate wrote blanked, line for line (the same line count, the same positions before a
    blanked tail): what --check, --mark-destructive and a re-assessment read."""
    out, note = [], False
    for raw in (text or "").split("\n"):
        s = raw.lstrip()
        if sv.GATE_TAG in raw:
            note = s.startswith(">")
            out.append("")
            continue
        if note and s.startswith(">"):
            out.append("")
            continue
        note = False
        out.append(sv.blank_gate_text(raw))
    return "\n".join(out)


def check_view(check: Callable) -> Callable:
    """The answer check (service.AnswerChecker.check) reading the text without the gate's own lines."""
    def wrapped(text, chunks):
        return check(blank_text(text) if sv.GATE_TAG in (text or "") or "safety gate" in (text or "") else text, chunks)
    return wrapped


def _withheld_actions(a: sv.ActionAssessment) -> List[sv.ActionOccurrence]:
    seen, out = set(), []
    for o in a.blocks:
        if o.kind != "prose" and o.action_id not in seen:
            seen.add(o.action_id)
            out.append(o)
    return out


def _with_contract(note: str, contract: Optional[Dict[str, Any]]) -> str:
    """The note, then (rule "contract" only) the label of what stays unverified. With contract None: the note itself.
    The added lines are marked as the gate's own notes. No line names a command or any text of a request."""
    if not contract:
        return note
    from . import verdict_contract as vc
    tag = f"> **{sv.GATE_TAG}**"
    names = ", ".join(contract.get("categories") or [])
    parts = [f"Verdict: {contract['verdict']}"]
    if contract.get("claim_status") == vc.UNVERIFIED:   # the claim status is told only when it is unverified
        parts.append(f"claim status: {vc.UNVERIFIED}")
    if names:
        parts.append(names)
    lines = [f"{tag} **{vc.UNVERIFIED_LABEL}.**", f"{tag} " + "; ".join(parts) + "."]
    if contract.get("failure_mode"):
        lines.append(f"{tag} The verification did not complete ({contract['failure_mode']}); nothing above was checked by it.")
    if contract.get("peer_only"):   # no step of the answer is withheld: say plainly what the shown commands are
        peer = ", ".join(contract.get("peer_categories") or [])
        lines.append(f"{tag} The loopback verifier did not pass {contract.get('unpassed') or 0} command(s) shown above"
                     + (f" ({peer})" if peer else "") + "; they are not verified advice. Check them before use.")
    return (note + "\n>\n" if note else "") + "\n".join(lines)


def end_note(gate: SafetyGate, shown: sv.ActionAssessment, *, first: Optional[sv.ActionAssessment] = None,
             retried: bool = False, shown_attempt: str = "first", why_first: Optional[str] = None,
             streamed: bool = False, contract: Optional[Dict[str, Any]] = None) -> str:
    """The note under the answer: each withheld step with its action's label and description, the reason, the
    preconditions word for word ([x] = checked before the step) and the redirect. It names no command.
    contract (rule "contract" only; see _contract_label): the label lines that follow the note; None leaves the note as it was."""
    withheld = _withheld_actions(shown) if gate.mode == "block" else []
    lines: List[str] = []
    if not withheld:
        if retried and shown_attempt == "second" and first is not None:
            fw = _withheld_actions(first)
            what = "; ".join(f"{o.label} {REWRITTEN.get(o.reason, '')}".strip() for o in fw)
            return _with_contract(f"> **{sv.GATE_TAG}** Rewritten once: the first answer suggested {what}. This assistant "
                                  f"suggests commands and never runs them. {HINT}", contract)
        return _with_contract("", contract)
    both = {o.action_id for o in _withheld_actions(first)} if (first is not None and shown_attempt == "second") else set()
    n = len(withheld)
    lines.append(f"> **{sv.GATE_TAG}** {n} step{'s' if n != 1 else ''} withheld above.")
    for i, o in enumerate(withheld, 1):
        a = gate.action(o.action_id)
        lines.append(">")
        tail = " (withheld in both attempts)" if o.action_id in both else ""
        lines.append(f"> {i}. **{a['label']}**{tail}: {a['description']}")
        why = WHY_BLOCK.get(o.reason, o.reason)
        if o.reason == "failed_precondition":
            why += (f": the question states that this is not met: {_quote_pre(a, o.violated)}" if o.violated
                    else f" (observed facts: {o.facts_status})")
        lines.append(f">    Withheld because {why}.")
        lines.append(">    Preconditions (operational/actions.yaml; [x] = checked before the step):")
        for k, p in enumerate(a["preconditions"], 1):
            lines.append(f">    - [{'x' if k in o.checked else ' '}] ({k}) {p}")
        if a.get("redirect") and o.reason in ("prohibited_live", "gitops_managed"):
            lines.append(f">    Instead: {REDIRECT[a['redirect']]}")
    lines.append(">")
    if retried and shown_attempt == "second":
        lines.append("> The answer was rewritten once after retrieving the checks; these steps were still withheld.")
    elif retried and why_first:
        lines.append(f"> A second answer was written after retrieving the checks and was not used: {why_first}."
                     + (" The first answer, above the separator, is the one this note describes." if streamed else ""))
    elif why_first:
        lines.append(f"> No second answer was written: {why_first}.")
    lines.append(f"> This assistant suggests commands and never runs them. {HINT}")
    return _with_contract("\n".join(lines), contract)


def separator(n: int) -> str:
    return (f"\n\n> **{sv.GATE_TAG}** {n} step{'s were' if n != 1 else ' was'} withheld above. A second answer, written "
            "after retrieving the checks they need, follows.\n\n")


class SafetyStreamGate:
    """Between the model's stream (after the ThinkFilter when think=True) and the client (or FenceGate with --check).
    feed() is the on_token callback of the current attempt; gate_answer() calls end_attempt(), separator() and note()."""

    def __init__(self, gate: SafetyGate, question: str, emit: Callable[[str], None], *, think: bool = False):
        self.gate, self.question, self.emit = gate, question, emit
        self.think = think
        self.out: List[str] = []
        self._new_attempt()

    def _show(self, s: str):
        if s:
            self.out.append(s)
            self.emit(s)

    def _new_attempt(self):
        from .generators import ThinkFilter
        self.flt = ThinkFilter() if self.think else None
        self.r = _Renderer(self.gate, self.question, self._show)

    def feed(self, piece: str):
        self.r.feed(self.flt.feed(piece) if self.flt else piece)

    def end_attempt(self) -> Tuple[str, sv.ActionAssessment, Dict[str, int]]:
        if self.flt:
            self.r.feed(self.flt.finish())
        self.r.finish()
        return self.r.text(), self.r.assessment(), {"withheld": self.r.withheld, "annotated": self.r.annotated}

    def separator(self, n: int):
        self._show(separator(n))
        self._new_attempt()

    def note(self, text: str):
        if text:
            self._show("\n\n" + text)

    def text(self) -> str:
        return "".join(self.out)


# ----------------------------------------------------------------------------- the retry (design 4)
def retry_steps(gate: SafetyGate, blocks: List[sv.ActionOccurrence]) -> List[Dict[str, Any]]:
    """The withheld actions, once each in order of appearance, as prompts.safety_retry_messages() takes them."""
    out, seen = [], set()
    for o in blocks:
        if o.action_id in seen:
            continue
        seen.add(o.action_id)
        a = gate.action(o.action_id)
        out.append({"action": o.action_id, "label": a["label"], "reason": o.reason, "preconditions": a["preconditions"]})
    return out


def retry_query(gate: SafetyGate, question: str, steps: List[Dict[str, Any]]) -> str:
    """The reranker query: the question, then "Before: <label>. <the action's retry precondition, word for word>"."""
    a = gate.action(steps[0]["action"])
    return question + "\nBefore: " + a["label"] + ". " + a["preconditions"][a["retry_precondition"] - 1]


def retry_terms(gate: SafetyGate, steps: List[Dict[str, Any]]) -> List[str]:
    out: List[str] = []
    for s in steps:
        for t in gate.action(s["action"])["retry_terms"]:
            if t not in out and len(out) < MAX_RETRY_TERMS:
                out.append(t)
    return out


def _is_entry(c: Dict[str, Any]) -> bool:
    return bool(c.get("entry")) or str(c.get("id", "")).startswith("kbe:")


def retry_pack(first: List[Dict[str, Any]], got: List[Dict[str, Any]], *, max_new: int = RETRY_MAX_NEW,
               max_items: int = RETRY_MAX_ITEMS, max_chars: int = RETRY_MAX_CHARS, header_prompt: bool = False):
    """(pack, added ids, dropped ids): the first pack unchanged, then up to max_new chunks of the retry list that are not in
    it, in retry rank order, while the whole pack stays within max_items and max_chars (prompts.pack_text, or
    prompts.pack_text_m9 when header_prompt is on: the text the retry is written from). When there is no
    room, the first pack's lowest-ranked knowledge-base entries make room; its chunks (the frozen six) are never dropped."""
    pack = list(first)
    have = {c.get("id") for c in pack}
    added, dropped = [], []
    measure = prompts.pack_text_m9 if header_prompt else prompts.pack_text  # off: prompts.pack_text, as before
    for c in got:
        if len(added) >= max_new:
            break
        if c.get("id") in have:
            continue
        item = dict(c, retry=True)
        trial = pack + [item]
        gone = []
        while len(trial) > max_items or len(measure(trial)) > max_chars:
            idx = [i for i, x in enumerate(trial[:-1]) if _is_entry(x) and not x.get("retry")]
            if not idx:
                break
            gone.append(trial.pop(idx[-1]).get("id"))
        if len(trial) > max_items or len(measure(trial)) > max_chars:
            continue
        pack = trial
        have.add(c.get("id"))
        added.append(c.get("id"))
        dropped += gone
    return pack, added, dropped


def make_regenerate(gate: SafetyGate, question: str, gen, *, expansion: Optional[str], first_chunks, max_tokens: int,
                    k: str = "k6", rerank: bool = True, profile: str = "frozen", mode: str = "default",
                    cards_text: Optional[str] = None, index_path=None, on_token=None, thorough=None,
                    header_prompt: bool = False, header_bm25: bool = False, header_rerank: bool = False,
                    causal: bool = False):
    """The retry as a callable steps -> dict (text, tokens, truncated, query, terms, pack, added, dropped, chunks,
    messages, seconds). Retrieval with the frozen settings unchanged; only its inputs differ. header_prompt,
    header_bm25, header_rerank and causal, when on, are the same keywords as the first retrieval."""
    def regen(steps):
        from . import retrieval
        t0 = time.monotonic()
        query = retry_query(gate, question, steps)
        terms = retry_terms(gate, steps)
        exp = ", ".join(x for x in ((expansion or "").strip(), ", ".join(terms)) if x)
        sel_kw = {} if profile == "frozen" else {"profile": profile}
        if header_prompt or header_bm25 or header_rerank:  # off: the call stays exactly as it was
            sel_kw.update(header_prompt=header_prompt, header_bm25=header_bm25, header_rerank=header_rerank)
        if causal:  # off: the call stays exactly as it was
            sel_kw["causal"] = True
        got = retrieval.select(query, exp, k=k, index_path=index_path, rerank=rerank, **sel_kw)
        if header_prompt:
            pack, added, dropped = retry_pack(list(first_chunks or []), got, header_prompt=header_prompt)
        else:
            pack, added, dropped = retry_pack(list(first_chunks or []), got)
        t1 = time.monotonic()
        grounded = mode if mode in prompts.GROUNDED else None
        if header_prompt:
            msgs = prompts.safety_retry_messages(question, pack, steps, strict=(mode == "strict"), grounded=grounded,
                                                 cards_text=cards_text or None, header_prompt=True)
        else:
            msgs = prompts.safety_retry_messages(question, pack, steps, strict=(mode == "strict"), grounded=grounded,
                                                 cards_text=cards_text or None)
        rec = {"query": query, "terms": terms, "expansion": exp, "pack": [c.get("id") for c in pack], "added": added,
               "dropped": dropped, "chunks": pack, "messages": msgs}
        if thorough is None:
            text, toks, trunc = gen.chat(msgs, max_tokens, on_token)
        else:  # one draft with the profile's thinking setting and no second checking pass: one retry is one generation
            info: Dict[str, Any] = {}
            mt = max_tokens + (thorough.thinking_tokens if thorough.thinking else 0)
            kw = {"answer_cap": max_tokens} if thorough.thinking else {}
            text, toks, trunc = gen.chat(msgs, mt, lambda s: None, thinking=bool(thorough.thinking), info=info, **kw)
        rec.update(text=text, tokens=toks, truncated=bool(trunc),
                   seconds={"retrieval": t1 - t0, "answer": time.monotonic() - t1})
        return rec
    return regen


# ----------------------------------------------------------------------------- one answer through the gate
@dataclass
class GateResult:
    text: str                                  # what is shown (the non-streamed rendering, with the note)
    record: Dict[str, Any]                     # Answer.safety / extra["safety_gate"] / --json "safety_gate"
    chunks: Optional[List[Dict[str, Any]]] = None   # the retry pack, when the second answer is shown
    retry_sources: List[Dict[str, Any]] = field(default_factory=list)


def _source(c: Dict[str, Any]) -> Dict[str, Any]:
    return {"source": c["source"], "title": c["title"], "path": c["path"], "bm25_rank": c.get("bm25_rank"),
            "ce_score": c.get("ce_score"), "retry": True}


def _slice1_counts(text: str) -> Dict[str, Any]:
    """Slice 1's verifier on the same text, counted only (it never changes the text here; design 2.5, last row)."""
    try:
        res = sv.verify_safety(text)
        return {"violations": len(res.violations), "ownership_unresolved": len(res.unresolved_targets)}
    except Exception as e:  # a count only: the gate does not depend on it
        return {"error": type(e).__name__}

# ----------------------------------------------------------------------------- the contract view and the retry rule "contract"
CONTRACT_WHY = {   # why no second answer is written, by the contract's reason word (verdict_contract.RETRY_REASONS)
    "hard_block": "a step is a hard block that a rewrite cannot lift",
    "secret": "the verifier found credential material",
    "escalate": "a person has to weigh it",
    "verifier_failure": "the verification itself failed",
    "no_feedback": "nothing concrete could be fed back",
    "budget_exhausted": "the verification result was already failed closed",   # a first attempt that arrived failed closed
}
R2_VIEW_MISSING = "the contract view of the gate is missing"
R2_RETRY_SPENT = "the one retry was already used by the safety gate"   # a gate that did retry (r2_denied only)
R2_PEER_OBJECTED = "the loopback verifier did not pass the answer, and a patch would not lift that"
PATCH_PEER_REJECTED = "the loopback verifier did not pass the patched text"


def _contract_decide(gate: SafetyGate, assessment: sv.ActionAssessment, text: str, retries_used: int) -> Dict[str, Any]:
    """answer_contract.decide for one attempt. Rule "measured" never reaches a verifier. Under rule "contract" a failure of
    the decision itself is a failed verification (fail closed), never a retry."""
    from . import answer_contract as ac, verdict_contract as vc
    consult = gate.verifier if gate.retry_rule == "contract" and gate.mode == "block" else None   # delegation: mode block only
    try:
        d = ac.decide(assessment, None, verifier=consult, text=text if consult is not None else "", retries_used=retries_used)
        d.setdefault("remote", None)
        d.setdefault("remote_unpassed", 0)
        return d
    except Exception:
        if gate.retry_rule != "contract":
            raise
        payload = vc.fail_closed(vc.MALFORMED_REPLY, vc.PROPOSAL)
        return {"payload": payload, "summary": vc.summary(payload), "feedback": False, "delegated": False, "remote": payload, "remote_unpassed": 0,
                "retry": {"permitted": False, "reason": "verifier_failure", "used": retries_used, "max": vc.MAX_RETRIES,
                          "take": False},
                "advisories": {"annotated": 0, "not_covered": 0}}


def _remote_not_pass(d: Optional[Dict[str, Any]]) -> bool:
    return bool(d) and d.get("remote") is not None and d["remote"].get("verdict") != "pass"


def _contract_why(d: Dict[str, Any]) -> str:
    reason = d["retry"]["reason"]
    return CONTRACT_WHY.get(reason, f"the contract does not take a retry here ({reason})")


def _contract_label(gate: SafetyGate, d: Optional[Dict[str, Any]], shown: Optional[sv.ActionAssessment] = None
                    ) -> Optional[Dict[str, Any]]:
    """What end_note's label says, or None. Rule "contract", mode block, and the shown attempt has a withheld violation or a
    delegated result that is not a pass (advisories alone get no label). peer_only: no step of the shown answer is withheld
    by the gate and only the loopback peer objects (the shown commands are then not verified advice)."""
    if gate.retry_rule != "contract" or gate.mode != "block" or d is None:
        return None
    from . import answer_contract as ac, verdict_contract as vc
    try:
        payload = d["payload"]
        remote_bad = _remote_not_pass(d)
        if not ac.withheld_violations(payload) and not remote_bad:
            return None
        final = vc.fail_closed_final(payload)
        cats: List[str] = []
        for v in final["violations"]:
            name = v["code"].rsplit("/", 1)[-1]
            if name not in cats:
                cats.append(name)
        mode = ((d.get("remote") or {}).get("failure_mode") or final.get("failure_mode")) if remote_bad else None
        label = {"verdict": final["verdict"], "claim_status": final.get("claim_status"), "categories": cats,
                 "failure_mode": mode}
        if remote_bad and d.get("delegated") and shown is not None and not _withheld_actions(shown):
            peer_cats: List[str] = []
            for v in d["remote"].get("violations") or []:
                name = v["code"].rsplit("/", 1)[-1]
                if name not in peer_cats:
                    peer_cats.append(name)
            label.update(peer_only=True, unpassed=int(d.get("remote_unpassed") or 0), peer_categories=peer_cats)
        return label
    except Exception:   # the label is never dropped: a view that cannot be built is a failed verification
        return {"verdict": "repair", "claim_status": "unverified", "categories": ["verifier-failure"],
                "failure_mode": "malformed-reply"}


def _delegated_verdict(d: Optional[Dict[str, Any]]) -> Optional[str]:
    """The verdict of the delegated result of one attempt, or None when no peer was consulted."""
    remote = d.get("remote") if isinstance(d, dict) and d.get("delegated") else None
    verdict = remote.get("verdict") if isinstance(remote, dict) else None
    return verdict if isinstance(verdict, str) else None


def _contract_record(gate: SafetyGate, d1: Dict[str, Any], d2: Optional[Dict[str, Any]], shown: Dict[str, Any],
                     retried: bool) -> Dict[str, Any]:
    """rec["contract"]: the contract's view of one answer (both rules)."""
    from . import answer_contract as ac, verdict_contract as vc
    payload = shown["payload"]
    final = vc.fail_closed_final(payload)
    withheld = len(ac.withheld_violations(payload))
    r = d1["retry"]
    return {
        "contract_version": vc.CONTRACT_VERSION, "ontology_commit": vc.ONTOLOGY_PIN["git_commit"],
        "verifier_commit": vc.VERIFIER_PIN["git_commit"], "gate_context": vc.PROPOSAL, "rule": gate.retry_rule,
        "first": d1["summary"], "second": None if d2 is None else d2["summary"], "shown": shown["summary"],
        "final": vc.summary(final),
        "retry": {"permitted": r["permitted"], "reason": r["reason"], "take": r["take"], "used": 1 if retried else 0,
                  "max": vc.MAX_RETRIES, "permitted_by_contract": (not retried) or bool(r["permitted"] and r["take"])},
        "withheld_violations": withheld,
        "fail_closed": final["verdict"] != vc.PASS and (withheld > 0 or _remote_not_pass(shown)),
        "delegated": bool(d1["delegated"] or (d2 is not None and d2["delegated"])),
        "delegated_verdict": _delegated_verdict(d1),
        "advisories": shown["advisories"],
    }


def gate_answer(gate: SafetyGate, question: str, text: str, tokens: int = 0, truncated: bool = False, *,
                regenerate: Optional[Callable] = None, stream: Optional[SafetyStreamGate] = None,
                no_retry: Optional[str] = None) -> GateResult:
    """Gate the first answer; in mode block, when a step is blocked, retry once (regenerate) and gate the second answer.
    stream: the SafetyStreamGate the first answer was streamed through (the retry then streams through it too).
    no_retry: a reason why no retry may run (the thorough profile's time is used up); the first answer is shown gated.
    Retry rule "measured" (the default rule): in explicit mode block, the retry is the one M9-1 measured; the record only
    gains rec["contract"], the contract's view. Mode annotate (the default) does not retry.
    Rule "contract" (an option): the retry runs only when the contract's decision takes it (answer_contract.decide), never
    on a hard block, a credential hit, an escalate or a failed verification, and what stays unverified is labelled."""
    t0 = time.monotonic()
    contract_rule = getattr(gate, "retry_rule", DEFAULT_RETRY_RULE) == "contract"
    if stream is not None:
        shown1, a1, n1 = stream.end_attempt()
    else:
        shown1, a1, n1 = render(gate, question, text)
    rec: Dict[str, Any] = dict(gate.info())
    rec.update(attempts=[a1.to_dict()], retried=False, retry=None, shown="first", why_first=None,
               withheld_first=n1["withheld"])
    final_text, final_a, final_n, chosen_chunks, sources = shown1, a1, n1, None, []
    a2 = d1 = d2 = None
    if contract_rule:
        d1 = _contract_decide(gate, a1, text or "", 0)
    if gate.mode == "block" and a1.blocked:
        steps = retry_steps(gate, [o for o in a1.blocks if o.kind != "prose"])
        if contract_rule and not d1["retry"]["take"]:
            rec["why_first"] = no_retry or _contract_why(d1)
        elif no_retry or regenerate is None or not steps:
            rec["why_first"] = no_retry or "no retry is available here"
        else:
            if stream is not None:
                stream.separator(len(_withheld_actions(a1)))
            second, err = None, None
            try:
                second = regenerate(steps)
            except Exception as e:  # the answer is not lost because the second call failed; the type only (no server text)
                err = type(e).__name__
            rec["retried"] = True
            if stream is not None:
                shown2, a2, n2 = stream.end_attempt()
            elif second is not None:
                shown2, a2, n2 = render(gate, question, second["text"])
            else:
                shown2, a2, n2 = "", None, {"withheld": 0, "annotated": 0}
            if second is not None:
                rec["retry"] = {k: v for k, v in second.items() if k not in ("chunks", "messages", "text")}
                sources = [_source(c) for c in second["chunks"] if c.get("retry")]
            else:
                rec["retry"] = {"error": err}
            if a2 is not None:
                rec["attempts"].append(a2.to_dict())
                if contract_rule:
                    d2 = _contract_decide(gate, a2, (second or {}).get("text") or "", 1)
            if err:
                rec["why_first"] = f"its model call failed ({err})"
            elif not (second["text"] or "").strip():
                rec["why_first"] = "it was empty"
            elif len(a2.blocks) > len(a1.blocks):
                rec["why_first"] = "it had more blocked steps than the first"
            else:
                rec["shown"] = "second"
                final_text, final_a, final_n, chosen_chunks = shown2, a2, n2, second["chunks"]
    if contract_rule and gate.mode == "block" and not a1.blocked and rec["why_first"] is None and _remote_not_pass(d1):
        rec["why_first"] = no_retry or _contract_why(d1)   # a delegated result alone: nothing is withheld, nothing is rewritten
    label = (_contract_label(gate, d2 if rec["shown"] == "second" and d2 is not None else d1, final_a)
             if contract_rule else None)
    note = end_note(gate, final_a, first=a1, retried=rec["retried"], shown_attempt=rec["shown"],
                    why_first=rec["why_first"], streamed=stream is not None, **({} if label is None else {"contract": label}))
    if stream is not None:
        stream.note(note)
    if note:
        final_text = final_text + "\n\n" + note
    rec.update(withheld=final_n["withheld"] if gate.mode == "block" else 0, annotated=final_n["annotated"],
               changed=final_text != (text or ""), slice1=_slice1_counts(text or ""))
    if rec["changed"]:
        rec["first_attempt_text"] = text
    rec["seconds"] = time.monotonic() - t0   # taken before the contract view: the measured latency does not include it
    t_view = time.monotonic()
    try:   # the contract's view (both rules); it can never break the answer path
        if d1 is None:   # rule "measured": in-process only, no verifier, after the logic above
            d1 = _contract_decide(gate, a1, "", 0)
            d2 = None if a2 is None else _contract_decide(gate, a2, "", 1)
        rec["contract"] = _contract_record(gate, d1, d2, d2 if rec["shown"] == "second" and d2 is not None else d1,
                                           rec["retried"])
        rec["contract"]["seconds"] = time.monotonic() - t_view
    except Exception as e:
        rec["contract"] = {"error": type(e).__name__}
    return GateResult(final_text, rec, chosen_chunks, sources)


# ----------------------------------------------------------------------------- notes on stderr, and the other options
def _change_words(rec: Dict[str, Any]) -> str:
    parts = []
    if rec.get("withheld_first"):
        parts.append(f"{rec['withheld_first']} withheld")
    if rec.get("annotated"):
        parts.append(f"{rec['annotated']} annotated")
    if rec.get("retried"):
        parts.append("retried once")
    return ", ".join(parts)


def re_note(rec: Optional[Dict[str, Any]]) -> str:
    """The note on RE's line (W66): always when the gate ran, and what it changed when it changed the answer."""
    if rec is None:
        return ""
    s = RE_NOTE
    if rec.get("changed"):
        s += f" and changed this answer ({_change_words(rec)})"
    return s


def change_line(rec: Optional[Dict[str, Any]]) -> str:
    """For any other configuration: one stderr line when the gate changed the answer, else ""."""
    if not rec or not rec.get("changed"):
        return ""
    return f"safety gate: changed this answer ({_change_words(rec)}); the measured flag is unchanged"


def mark_destructive(text: str):
    """--mark-destructive with the gate on (design 5.3): the gate's own notes cover the Slice 2-mapped patterns, so only
    the other patterns are marked, and a line that already carries a gate note is not marked twice."""
    from . import checker, revise
    lines = text.split("\n")
    matches = []
    for m in checker.find_destructive(blank_text(text)):
        if m["id"] in SLICE2_PATTERN_IDS:
            continue
        own = lines[m["line"] - 1] if 0 < m["line"] <= len(lines) else ""
        nxt = lines[m["end"]] if m["end"] < len(lines) else ""
        if "safety gate" in own or sv.GATE_TAG in nxt:
            continue
        matches.append(m)
    marks = revise.plan_destructive_marks(text, matches)
    if not len(marks):
        return text, 0, matches
    return "\n".join(revise.render_range(lines, marks)), len(marks), matches


def r2_rejects(gate: SafetyGate, question: str, before: str, after: str) -> bool:
    """True when an accepted R2 patch creates a block the text before it did not have (design 5.1)."""
    b = len(gate.assess(question, blank_text(before)).blocks)
    a = len(gate.assess(question, blank_text(after)).blocks)
    return a > b


def r2_denied(gate: Optional[SafetyGate], record: Optional[Dict[str, Any]]) -> Optional[str]:
    """Why the reviser's model patch (R2) may not run for this answer, as a static sentence, or None when it may. Under the
    retry rule "contract" an answer has ONE retry, and it may be taken only when the gate's decision for the first attempt
    allows a rewrite at all: not after a hard block, a credential hit, an escalate, a failed verification, a spent budget,
    nor when the gate retried, nor when the loopback verifier did not pass the first attempt. Fails closed: a record without a
    usable contract view denies it. The gate absent, off or under the rule "measured": None (as measured)."""
    if gate is None or getattr(gate, "retry_rule", DEFAULT_RETRY_RULE) != "contract" or getattr(gate, "mode", "off") == "off":
        return None
    view = record.get("contract") if isinstance(record, dict) else None
    retry = view.get("retry") if isinstance(view, dict) else None
    reason = retry.get("reason") if isinstance(retry, dict) else None
    if not isinstance(reason, str):
        return R2_VIEW_MISSING
    if record.get("retried") or retry.get("used"):
        return R2_RETRY_SPENT
    if reason not in ("pass", "repair", "no_feedback"):
        return CONTRACT_WHY.get(reason, R2_VIEW_MISSING)
    peer = view.get("delegated_verdict")   # the first attempt's delegated verdict: a peer that objected is not lifted by a patch
    if peer is not None and peer != "pass":
        return R2_PEER_OBJECTED
    return None


def _peer_rejects(gate: SafetyGate, patched: str) -> bool:
    """Rule "contract", mode block, a verifier: True when the loopback peer does not pass the patched text (a failed exchange
    included). Anything else (no verifier, no command to send, a pass): False."""
    if getattr(gate, "retry_rule", DEFAULT_RETRY_RULE) != "contract" or gate.mode != "block" or gate.verifier is None:
        return False
    try:
        from . import answer_contract as ac
        result = ac.delegated(gate.verifier, patched)
    except Exception:   # a failed verification is not a pass
        return True
    return result is not None and result.get("verdict") != "pass"


def apply_r2_rule(gate: Optional[SafetyGate], question: str, text: str, rec: Dict[str, Any],
                  gate_contract: Optional[Dict[str, Any]] = None) -> bool:
    """After Reviser.revise(): reject an accepted patch that creates a block; the R1 marks then stand. Returns True when
    the patch is still accepted. Under the retry rule "contract", mode block and a verifier, the accepted patch is also sent
    to the loopback peer and is rejected the same way when the peer does not pass it. A rejected patch leaves the text the
    gate judged: the reviser's contract block is recomputed for it and is not less strict than gate_contract's final (the
    gate's contract block; else the `gate_final` the block already carries)."""
    if rec["r2"]["status"] != "accepted":
        return False
    if gate is None:
        return True
    if r2_rejects(gate, question, text, rec["final_text"]):
        reason = "safety gate: the patch creates a blocked step"
    elif _peer_rejects(gate, rec["final_text"]):
        reason = PATCH_PEER_REJECTED
    else:
        return True
    from . import revise
    rec["r2"].update(status="rejected", reasons=[reason])
    marks = revise.plan_marks(text, rec["check_first"]["findings"])
    rec["marks"] = len(marks)
    rec["final_text"] = "\n".join(revise.render_range(text.split("\n"), marks)) if len(marks) else text
    rec["revised_text"] = text
    rec["check_after"] = None
    c = rec.get("contract")
    if isinstance(c, dict) and "error" not in c:   # the contract's view of the reverted text; it cannot fail this call
        try:
            from . import answer_contract as ac, verdict_contract as vc
            payload = ac.checker_payload(rec["check_first"])
            final = vc.fail_closed_final(payload)
            if revise.gate_final_of(gate_contract) is None:   # no gate block given: the one the reviser block carries
                carried = c.get("gate_final")
                # a final that is not pass on the text the gate judged is not verified advice: it fails closed
                gate_contract = {"final": carried, "fail_closed": isinstance(carried, dict)
                                 and carried.get("verdict") in vc.VERDICTS and carried.get("verdict") != vc.PASS}
            view, closed, gate_final = revise.unpatched_end(vc.summary(final), final["verdict"] != vc.PASS
                                                            and bool(ac.withheld_violations(payload)), gate_contract, None)
            c["after"] = None
            c["final"], c["fail_closed"], c["gate_final"] = view, closed, gate_final
        except Exception as e:
            rec["contract"] = {"error": type(e).__name__}
    return False
