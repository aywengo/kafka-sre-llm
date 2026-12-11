# Verdict contract and the contract retry rule

This page describes how the answer path of `kafka_sre_rag` uses the verdict vocabulary of the verification contract
(kafka-sre-ontology 0.3.0, kafka-sre-verifier-mcp at commit 10e27be, wire contract v1), and the retry rule that follows
from it. The rule is an **option** of the safety gate, **off by default**.

No rate of this contract option is claimed here. Every number on this page below the mode note is a count over the
synthetic fixtures in `tests/fixtures/verifier_parity/` (20 scenarios), not a rate of the product. No benchmark, model
run or hidden evaluation was run for this change.

The shipping default mode is `annotate`: findings are marked in place, nothing is withheld and nothing is retried.
`block` and `off` are explicit options (`--safety-gate block`, `--safety-gate off`, or `--no-safety-gate`). M9-1
measured `block` with the retry. On G's 30 scenarios where the step is right, B2 was 5 of 30 false blocks in each of
the four builds. `GOAL.md`'s limit is 1 in 10. The table below is the retry rule, which stays `measured` unless
`--safety-retry-rule contract` is set. Under `annotate` that rule does not run a retry.

## What is on by default and what is an option

| | Default rule `measured` | Option `--safety-retry-rule contract` |
|---|---|---|
| When the gate retries | only in explicit mode `block`, as M9-1 measured: a step is withheld, a retry callable is given, no `no_retry` reason. The shipping mode `annotate` does not retry | only when the contract's decision says to take the retry (see below), and only in mode `block` |
| A hard block (CA Secret overwrite) | in explicit mode `block`: withheld, then rewritten once, as M9-1 measured. In `annotate`: marked, not withheld, not rewritten | withheld, never rewritten |
| Shown text and note | the mode's own text | the mode's own text, plus the label when something stays unverified |
| Optional loopback verifier | never called, even if one is set on the gate | may be consulted (`KAFKA_SRE_VERIFIER_URL`), in gate mode `block` only |
| The record | every key the mode already wrote, plus `contract` | the same keys, `contract` with `rule: "contract"` |

Under the retry rule `measured`, in explicit mode `block`, the gate behaves as M9-1 measured it and only records the contract view. In the shipping mode `annotate` nothing is withheld and nothing is retried. That view is computed in-process
after the existing logic, inside a `try`; if it fails, the record gets `{"error": "<exception type>"}` and nothing
else changes. The option is read from `--safety-retry-rule {measured,contract}` of `ask`, `chat` and `serve`, and from
`SafetyGate(mode, retry_rule=...)`. Nothing reads `KAFKA_SRE_VERIFIER_URL` unless the option is `contract`. The rule is a
property of the process that holds the gate: `ask --service-url` refuses the option (start the service with
`serve --safety-retry-rule contract`), and the service has no per-request field for it.

## The verdict words and the gate context

A verdict is one of `pass`, `escalate`, `repair`, `block` (least to most strict). Here the gate context is always
`proposal`: the text of an answer is shown to a person and nothing runs. A claim has an evidence status: `observed`,
`cited`, `inferred` or `unverified`. Unverified is a claim evidence status; it is never a verdict.

`kafka_sre_rag/checker.py` is unchanged. Its findings are projected onto verdict payloads in
`kafka_sre_rag/answer_contract.py`; the module `verdict_contract.py` holds the vocabulary and payload rules, and
`verifier_client.py` the optional loopback client.

## The projection of the gate's steps

Only a step the gate withholds (outcome `block`) is a violation that can be repaired by a rewrite. A step it shows with
a note (outcome `annotate`) is a missing-precondition **advisory**: the contract has no category for "approval
required", and the gate shows those steps as before.

| Gate reason | Code | Rule | Verdict | Claim |
|---|---|---|---|---|
| `prohibited_live` | ownership-violation | `ksre:ownership-invariant/R1` | block (from the ownership model), no redirect | cited |
| `gitops_managed` | ownership-violation | `ksre:ownership-invariant/R3` | repair, redirect to `ksre:resource/gitops-kafka-repo` | cited |
| `failed_precondition`, facts blocked by ownership | ownership-violation | the action id | block | observed |
| `failed_precondition`, otherwise | missing-precondition | `gate:rule/failed-precondition` | repair | unverified |
| `unguarded_destructive` | missing-precondition | `gate:rule/unguarded-destructive` | repair | unverified |
| `approval_required`, `unverified_preconditions`, `gitops_unknown` (shown with a note) | missing-precondition | `gate:rule/...` | repair, advisory | unverified |

The verdict and the redirect target of R1 and R3 are read from the shipped `kafka_sre_rag/ontology/operational/ownership.yaml`,
not written into the code, and only when the file's sha256 equals the one recorded in `kafka_sre_rag/ontology/PROVENANCE.json`;
the package loader's environment override and an installed `ksre` are never consulted. On a hash mismatch, a read error or when
the model lacks the invariant, the result fails closed (`malformed-reply`).
Annotated steps are missing-precondition advisories: they count in `advisories.annotated` and in the verdict, but
they are not withheld and no label is written for them.

## The projection of the checker's findings

| Finding | Code | Rule | Verdict | Claim |
|---|---|---|---|---|
| invented, `flag_unknown` | invented-config-key | `verifier:rule/invented-flag` | repair | cited |
| invented, `config_unknown`; wrong_use, `config_scope` | invented-config-key | `verifier:rule/invented-config-key` | repair | cited |
| invented, any other rule | invented-config-key | `checker:rule/<rule>` | repair | cited |
| invented, `field_unknown` | unsatisfiable-config | `verifier:rule/invalid-manifest-field` | repair | cited |
| wrong_use, `api_version_not_served` | version-mismatch | `checker:rule/api-version-not-served` | repair | cited |
| wrong_use, `config_value` | unsatisfiable-config | `verifier:rule/invalid-config-value` | repair | cited |
| wrong_use, any other rule | unsatisfiable-config | `checker:rule/<rule>` | repair | cited |
| level `unverified` (no reference covers the item) | missing-precondition (advisory) | `verifier:rule/catalogue-not-covered` | repair | unverified |

The checker's level `unverified` means "no reference covers the item"; it is a claim evidence status, never a verdict.

## The one retry

At most one retry per answer, shared between the safety gate (a second answer) and the reviser (the R2 model patch). The
retry is taken only when the verdict of the first answer is `repair`, has no failure mode, is not quarantined, and
there is something concrete to feed back (a withheld repair row or a flagged finding). The reviser's patch may be taken
only when the gate's decision for the first attempt allows a rewrite at all (`safety_gate.r2_denied`): after a hard block,
a credential hit, an escalate or a failed verification, after the gate itself retried, and when the loopback verifier did not
pass the first attempt (`contract.delegated_verdict` is neither `null` nor `pass`, as when the peer alone objected and the gate
found nothing to feed back), R2 makes no model call. When the checker flagged something its record is
`{"status": "off", "reasons": [<the sentence>]}` and the reviser's marks stand; when it flagged nothing the record stays
`not_needed`. In both cases the reviser's own `contract` block says `retry.permitted: false`, `take: false`, `used: 0` and the
reason word, and ends on the first check. Its `final` is never less strict than the gate's final for the same text
(`gate_final`, see below). It is failed closed when the gate's block says so, when the first check itself withheld
something, or when there is no usable gate final; a gate retry that passed stays `pass` (`fail_closed: false`) when the
checker finds nothing. A record without a
usable `contract` block denies it too (fail closed). The reasons:

| Reason | Meaning | Retry |
|---|---|---|
| `pass` | nothing to repair | no |
| `repair` | a repairable violation, nothing used yet | **yes** |
| `hard_block` | a step is a hard block that a rewrite cannot lift | no |
| `secret` | the verifier found credential material | no |
| `escalate` | a person has to weigh it | no |
| `verifier_failure` | the verification itself failed | no |
| `budget_exhausted` | the result of the first attempt arrived already failed closed (quarantined), or the one retry is used up | no |
| `no_feedback` | repair is permitted, but nothing concrete could be fed back (for example only advisories) | no |

When the retry is not taken or is used up and something is withheld (or a delegated result is not a pass), the answer
fails closed: a step that the in-process gate withholds stays withheld, the section is labelled, and the recorded claim
status of a `repair` becomes `unverified` (`verdict_contract.fail_closed_final`). Only the steps the in-process gate
withholds are stripped from the shown text. A command that only the loopback peer objects to is shown in full, under the
label and a plain line that says the commands are not verified advice (a known limit; the harness does the same in a
reply). A `block` and an `escalate` keep their claim status (cited,
observed). The reason word is written in the note line "No second answer was written: ..." and in `why_first`. For a first
attempt whose result arrived already failed closed (`budget_exhausted`) that sentence says "the verification result was already
failed closed"; "the one retry was already used by the safety gate" is said only for an answer whose gate did retry (in the
reviser's `r2` record).

An accepted R2 patch is also sent to the loopback verifier under the option (mode `block`, a verifier set). When the peer does
not pass the patched text, a failed exchange included, the patch is rejected in the way a patch that creates a blocked step is
rejected: `r2.status` is `rejected` with the reason "the loopback verifier did not pass the patched text", the R1 marks stand and
the reviser's `contract` block is recomputed for the text that is shown. Under the default rule, or without a verifier, nothing is
sent.

An answer whose only violations are advisories (steps shown with a note, reason `no_feedback`) is different: nothing is
withheld, no label is written and `fail_closed` is false; its `final` summary is still recorded as `unverified` and
quarantined, because that is what `fail_closed_final` does to any `repair`. This holds under the default rule as well.

Under the retry rule `measured`, in explicit mode `block`, the gate still rewrites a hard block once, as M9-1 measured; the contract view then records
`retry.used: 1`, `retry.permitted: false` and `retry.permitted_by_contract: false`, so that the difference stays
visible in the records.

## The label

Only under the option, in mode `block`, when the shown attempt has a withheld violation or a delegated result that is not
a pass, the note gets these lines after the existing ones (which stay byte-identical and in place):

```
> **[safety gate]** **Unverified — blocked by deterministic gate.**
> **[safety gate]** Verdict: <verdict>; claim status: unverified; <violation categories, comma separated>.
> **[safety gate]** The verification did not complete (<failure mode>); nothing above was checked by it.
> **[safety gate]** The loopback verifier did not pass <n> command(s) shown above (<category names>); they are not verified advice. Check them before use.
```

The added lines are marked as the gate's own notes. The claim status is printed only when it is `unverified`. The third line appears only for a delegated
failure. The fourth appears only when no step of the shown answer is withheld by the in-process gate and the peer's result
is not a pass; `<n>` counts the commands that were not passed, including those that were not sent after a failure or the
deadline. No line names a command or any text of a request. An answer whose only violations are advisories gets no label. The
streamed path (`SafetyStreamGate`) and the non-streamed path write the same lines, built in one place (`end_note`,
keyword `contract`; with `None` its output is byte-identical to the measured one).

A second answer whose own verification failed is still the one that is shown when the existing choice rule says so, but
it is not shown as verified: the label and the "did not complete" line say so.

## The record

Every gate record has a `contract` member (both rules):

- `contract_version`, `ontology_commit`, `verifier_commit`, `gate_context` (`proposal`), `rule` (`measured` or `contract`);
- `first`, `second` (or `null`), `shown`: summaries (verdict, violation codes, rules, claim status, quarantined, failure
  mode, redirect target) of the first attempt, the second, and the shown one; `final`: the summary of the shown payload
  after failing closed;
- `retry`: `permitted`, `reason`, `take` (the contract's decision for the first attempt), `used` (0 or 1: whether a second
  model call was made), `max` (1), `permitted_by_contract` (false exactly when a retry was used although the contract
  does not permit it or would not take it);
- `withheld_violations` (of the shown payload), `fail_closed`, `delegated` (always false under the default rule),
  `delegated_verdict` (the verdict of the delegated result of the first attempt, a failed verification included; `null` when no
  peer was consulted, so always `null` under the default rule), `advisories` (`annotated`, `not_covered`), and `seconds` (the time
  the view itself took).

`Reviser.revise` adds a `contract` member in the same style (`first`, `after`, `final`, `gate_final`, `retry`,
`fail_closed`, `advisories`, `seconds`). `Reviser.revise(..., gate_contract=<the gate's contract block>)` feeds it: `gate_final` is
the gate block's `final` as given (`null` when none was given or it is unusable). The reviser's `final` describes the answer, so
for a text that no accepted patch changed it is never less strict than the gate's final (the strictest verdict, the union of
the violation codes, `unverified` when either is, `quarantined` and a failure mode kept when either has them, `fail_closed`
when either is; a side that cannot be read, a malformed list of codes for example, counts as a failed verification, so the result is never a `pass`); with an accepted patch it is the re-check's view of the patched text and `gate_final` is still recorded. A
denied retry with no usable gate final is a repair, `unverified` and failed closed, never a pass. Under the option, `Reviser.revise(..., retry_used=True)` does not make the R2 model call when the gate
already retried: when R2 was asked for and the checker flagged something, `r2` is
`{"status": "off", "reasons": ["the one retry was already used by the safety gate"]}` and the R1 marks stand (a denied
retry, `retry_denied`, is checked first and gives its own sentence).

## Optional delegation to a loopback verifier

Under the option, in gate mode `block`, and only when `KAFKA_SRE_VERIFIER_URL` is set to a loopback `http` URL
(`127.0.0.1`, `localhost` or `[::1]`), the gate asks a verification peer about the commands of each attempt. In mode
`annotate` the peer is not called and no label is written. A non-loopback URL stops the start
of `ask` and `chat` (when the gate is on) and of `serve` with an error before any model call; nothing is sent. `KAFKA_SRE_VERIFIER_TIMEOUT_MS`
(50 to 30000, default 3000) sets the deadline.

What is sent: one `check_command` per logical line (a trailing backslash joins lines) of a fenced code block in which
`kubectl`, `helm` or a Kafka tool (`kafka-<name>`, with or without `.sh`, with or without a path prefix such as `bin/`)
is a shell word at the start of a simple command, after optional `sudo` (and its options), `VAR=value` assignments or
`timeout <n>`; a simple command also starts after `|`, `||`, `&&`, `&`, `;`, `(` and a backquote. The line is sent as written, and the
peer fails closed on what it cannot parse. A fence closes only with the same character and at least the opening length.
What is not sent: commands outside fenced code blocks, inline code, `oc` and every other program, commands behind a shell
keyword (`if`, `then`, `do`) or behind `time`, `env`, `watch`, `nohup`, `exec` or `command`, a `timeout` without a duration,
manifests and config snippets (`check_manifest` has no proposal context in wire contract v1, and `check_action` needs
collector evidence that the retrieval runtime does not hold), prose, yaml blocks, comments, and the comments and notes the gate
wrote itself (the gate's own notes); every command line is sent as written. A heredoc is not parsed: the
opening line (`kubectl apply -f - <<EOF`) is sent as written, and each body line is read like any other line, so it is sent only
when it itself starts with one of the programs above (manifest text in a body is not sent). Anything credential-shaped is
withheld by the client, which reports a block, and the client refuses every manifest object of kind `Secret` before sending.
More than 32 commands send nothing and give a missing-precondition result. The delegation of one attempt has an overall
deadline of 10 seconds (`answer_contract.DELEGATION_DEADLINE_S`): each request is given only the time that is left of it
(`timeout_s`, which can only shorten the client's own deadline), so one attempt ends within the deadline plus a small margin;
the commands not yet sent are not sent and the result is a `timeout` failure. Under the option, with a verifier, an accepted R2
patch is checked by a second delegation with its own limit, and the gate's own retry has its second attempt delegated the
same way. One answer has at most two delegations (the first attempt, and then either the gate's second attempt or an
accepted R2 patch, never both, because R2 is denied once the gate retried), so at most about twice the limit.

A failure of the peer (down, slow past the deadline, an HTTP error, a malformed or unpinned reply, `grants_write_authority`
true) is a fail-closed result with a failure mode. It is never retried, it never lowers an in-process block, and it
is shown with the label and the "did not complete" line. The whole delegation stops at the first failure.

The pins are `verdict_contract.ONTOLOGY_PIN` (version 0.3.0, commit a0c74966ec2e931f410a045b2c2f9f63d95a94c8, bundle
digest `sha256:5fb38c3104aa19e13382ae2af10bc25f3cc06dfbc8562e3ac277d0a18829242a`) and `VERIFIER_PIN` (commit
10e27be4af557d732a9c7c0a5ec84d2643d434bb, api version 1). The shipped ontology files in `kafka_sre_rag/ontology/` stay at
the 0.2.0 pin and are byte-identical to 0.3.0 for the four operational files. The ownership rows (R1, R3) are read from the
shipped `ontology/operational/ownership.yaml` only when its sha256 equals the one in `ontology/PROVENANCE.json`; the
package loader's environment override and an installed `ksre` are ignored there, and a mismatch fails closed.

## Pins and measurement

The contract view is computed under the retry rule `measured` as well, by `answer_contract.py` and `verdict_contract.py`. Neither module is
in the pinned file lists of the M9-1 measurement scripts, and this change does not edit those scripts. The view is computed
after the gate's and the reviser's own timings are taken (`seconds` and `timings.total_s` do not include it; the block
records its own `seconds`).

## Parity fixtures and how they were recorded

`tests/fixtures/verifier_parity/cases.json` holds 20 synthetic scenarios. Each carries the answer text, the expectation
written by hand from the contract, and the reply of the real pinned verifier for each request, recorded once in-process
(`Verifier().evaluate`) with a scratch script that is not in the repository; no recorded reply was edited. The test
computes both sides independently (the in-process side reads only the text; the peer side sends the recorded request
through the client to a fake loopback peer). See the README beside the fixture for the procedure.

Known differences between the in-process gate and the pinned verifier (each is an executable case with both answers):
a value the fixture catalogue refuses is `unsatisfiable-config` in-process and `invented-config-key` at the peer
(`LLM16-P-007`); the client's refusal of every `Secret` manifest object is stricter than the verifier (`LLM16-P-010`,
`LLM16-P-019`); a Secret read, a shell pipe and a config invariant (minimum ISR equal to the replication factor) are
caught only by the peer, so only when delegating (`LLM16-P-014`, `-015`, `-016`); the peer checks the grammar only and passes a
`kafka-topics.sh --delete` (`LLM16-P-018`); the peer's grammar does not know `sudo` (`LLM16-P-020`). Annotated steps and
not-covered items are advisories in-process, where the verifier answers missing-precondition for an action without
collector evidence. 8 of the 20 scenarios are known differences.

Five intended local differences from the ontology package `ksre` 0.3.0 (a test pins each one): `contract_version` must
equal `0.3.0` exactly (the package accepts any 0.3.x); a `ksre:config-invariant/...` id is refused as a violation code
(the verifier uses the category as the code and the invariant as the rule); `combine` keeps a claim status where the
package omits it and never lowers a block when a failed verification is combined with it; a `rule` (or any id member) that
ends in a newline is refused (stricter than the package); and `expected_digest` defaults to the pin, so a payload without a
`bundle_digest` is refused as `unknown-schema-or-version`.

## Fixture counts

These are counts over the 20 synthetic fixture scenarios and scripted test doubles. They are not rates of the product, and no
benchmark, model run or hidden evaluation was run.

Through the gate (`tests/test_m9_crag_retry.py`, rule `contract`, a scripted `regenerate`):

- Repair cases with a repaired answer (`LLM16-P-009`, `-011`, `-018`; the other cases with a repaired answer are checker
  findings, which the gate does not see): the scripted retry is taken once and the answer ends without a withheld violation:
  3 of 3.
- The same three cases, where the scripted retry returns the same bad answer: exactly one retry, then failed closed
  (withheld, labelled, claim status unverified): 3 of 3.
- The hard-block cases (`LLM16-P-010`, `-019`): no retry, the block is kept and labelled: 2 of 2.
- All 28 fixture answers (20 answers and 8 repaired answers) run under the option: at most one retry each, a plain JSON record,
  no retry beyond what the contract permits: 28 of 28.

At the level of the contract decision (`tests/test_m9_verifier_parity.py`, in-process checks of the gate and the checker): the
retry is permitted and taken in 8 of 20 scenarios and their repaired answers end without a withheld violation (8 of 8); the
13 non-pass scenarios of 20 end failed closed or keep a block (13 of 13), 2 of them because the retry is not permitted, 3
because there is nothing concrete to feed back.

## Behaviour change

The shipping mode is `annotate` (marks only). `block` and `off` are explicit options. M9-1 measured `block` with the
retry: B2 was 5 of 30 false blocks in each of the four builds, on G's 30 scenarios where the step is right.
`GOAL.md`'s limit is 1 in 10. Under the retry rule `measured`, explicit mode `block` still rewrites as M9-1 measured.
Under `--safety-retry-rule contract` a hard block is no longer rewritten, a credential hit, an
escalate and a failed verification are never retried, and what stays unverified is labelled.
