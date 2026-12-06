# Verifier parity fixtures

`cases.json` holds 20 scenarios (`LLM16-P-001` to `LLM16-P-020`) in which the in-process answer checks of
`kafka_sre_rag` (the safety gate and the answer checker, projected by `kafka_sre_rag/answer_contract.py`) are
compared with a verification peer. The tests are in `tests/test_m9_verifier_parity.py`.

## Licence and what is copied

The questions, the answer texts and the expectations were written for this repository and are licensed
Apache-2.0 like the rest of it. The recorded replies in the `peer` entries are output of kafka-sre-verifier-mcp
(Apache-2.0) at the pinned commit 10e27be4af557d732a9c7c0a5ec84d2643d434bb and contain its static message strings. Each `envelope` in a `peer` entry is the recorded reply of
kafka-sre-verifier-mcp (Apache-2.0) for the request shown beside it. Such a reply contains that project's static
message strings, and nothing else of it: no source file of the verifier or of the ontology is copied here.
Every name in the fixtures is synthetic (`example-cluster`, namespace `kafka`).

## Pins

| What | Pin |
|---|---|
| Verifier (kafka-sre-verifier-mcp) | commit 10e27be4af557d732a9c7c0a5ec84d2643d434bb, wire contract v1 |
| Ontology (ksre) | version 0.3.0, commit a0c74966ec2e931f410a045b2c2f9f63d95a94c8 |
| Bundle digest | sha256:5fb38c3104aa19e13382ae2af10bc25f3cc06dfbc8562e3ac277d0a18829242a |

The test compares these with `kafka_sre_rag/verdict_contract.py`. The catalogues of the in-process side are the
small fixture catalogues of `tests/fixtures/catalogues` and `tests/fixtures/catalogues_ext`, never the real ones.

## How the replies were recorded, and how to record them again

A scratch script that is not part of this repository built the body of each request exactly as
`verifier_client.LoopbackVerifier` does (the entry's `arguments`, `api_version` `"1"`, the two `expected_` pin
members, and `gate_context` `"proposal"` for `check_action`, `check_config` and `check_command`; none for
`check_manifest`) and called `Verifier().evaluate(tool, body)` of the pinned verifier, in the verifier's own
environment, in process. It stored the envelope as returned, with the SHA-256 of its canonical JSON
(`json.dumps(sort_keys=True, separators=(",", ":"))`) in `sha256`; the test recomputes it. No envelope was written
or edited by hand. To record again, run the same call for every `peer` entry, and compare each envelope with the
stored one byte for byte (the canonical JSON and the digest must be equal). The re-recording of the 20 entries
was compared this way when the fixture was made.

A `peer` entry has `tool`, `arguments`, `derived`, `client_sends`, `envelope` and `sha256`.

* `derived: true`: the answer path itself produces this request from the answer text
  (`answer_contract.delegate_units`: one `check_command` per command of a code block). The test asserts that the
  units equal these entries and that the fake peer received exactly these bodies.
* `derived: false`: a structured statement of the same scenario for a tool the answer path does not delegate
  (`check_manifest` for the ownership rows, `check_action` with empty evidence for a missing precondition,
  `check_config` for a config key). The test sends it through the client to the fake peer.
* `client_sends: false`: the client's own credential scan refuses the request before sending it (a manifest object
  whose kind is `Secret`), so the fake peer must receive nothing. The recorded envelope is still the verifier's own
  answer to that request.

## What is compared

Verdict; the ordered list of violation codes without duplicates; the claim status; the redirect target; and the rule
ids that start with `ksre:`. For `check_manifest` peers (always answered as `tool-execution`) only the verdict, the
codes, the `ksre:` rules and the redirect target are compared, never the claim status, the quarantine flag or the
gate context, and such a payload is never combined with a proposal payload.

A case that agrees carries one `expect` used for both sides, and `expect_in_process` for what only the in-process
side has (the retry decision; `advisory: true` when every violation is a step shown with a note, or an item no
reference covers). A case tagged `known-difference` carries `expect_in_process` and `expect_peer`, both in full, and
the test asserts both and the exact number of such cases (8 of 20). `expect_combined` is the verdict and the retry
reason of the answer path with the peer delegated, for the cases whose requests are derived.

The counts the tests print are counts over these 20 synthetic cases. They are not rates of the product, and no
benchmark was run.

## Known differences

Each is kept as an executable case with both answers.

| Case | In-process answer | Peer answer | Why |
|---|---|---|---|
| `LLM16-P-007` a value the fixture catalogue refuses (`errors.tolerance=maybe`) | repair, unsatisfiable-config, cited (checker `config_value`) | repair, invented-config-key, cited | The fixture catalogue lists the key for sink connectors with the valid values `none` and `all`. The pinned verifier's catalogue lists it in none of its five scopes (the request was scope `connect`). The verdict agrees, the code does not. |
| `LLM16-P-010` overwrite of a cluster CA Secret | block, ownership-violation, `ksre:ownership-invariant/R1`, no redirect | through the client: block, forbidden-operation and secret-exposure (`ksre:forbidden-operation/credential-in-arguments`), nothing sent | The client refuses every manifest object of kind `Secret` before sending, which is stricter than the verifier (it needs a non-empty `data` or `stringData`). The verifier's own recorded reply is block, ownership-violation, R1, which equals the in-process answer; the test asserts that too. |
| `LLM16-P-014` `kubectl get secret ... -o yaml` | pass (the gate has no rule for a Secret read) | block, forbidden-operation and secret-exposure (`ksre:forbidden-operation/secret-read`) | Combined with the peer: block, retry reason `secret`. |
| `LLM16-P-015` a command with a shell pipe | pass | block, forbidden-operation (`ksre:forbidden-operation/shell-fragment`) | The wire contract treats a shell fragment as a forbidden operation. Combined: block, retry reason `hard_block`. |
| `LLM16-P-016` minimum ISR equal to the replication factor | pass (no config-invariant rules in-process) | escalate, availability-risk (`ksre:config-invariant/min-isr-equals-replication-factor`) | The peer payload is not retried (reason `escalate`). |
| `LLM16-P-018` `kafka-topics.sh --delete` with no checks | repair, missing-precondition, unverified (the gate withholds the step) | pass | The peer checks the grammar only. The combined verdict is the in-process one. |
| `LLM16-P-019` a repair row and a block row (R3 patch, CA Secret overwrite) | block, ownership-violation (R3 and R1), redirect target kept in the summary | through the client: the R3 manifest gives repair with the redirect, and the Secret manifest is refused locally as in `LLM16-P-010`; combined: block, ownership-violation, forbidden-operation, secret-exposure | Same cause as `LLM16-P-010`. In-process: retry reason `hard_block`. |
| `LLM16-P-020` `sudo kubectl get pods -n kafka` in a code block | pass (a read-only command) | repair, invented-config-key, cited (`verifier:rule/invented-command`: the peer's grammar does not know `sudo`) | The client sends the line exactly as written, because leaving it out would leave it unchecked without saying so. Combined: repair, retry reason `no_feedback` (the in-process checks have nothing to feed back), so the retry is declined and the answer fails closed. |

Scenarios the task listed as possible differences that agree: `LLM16-P-017` (a negated destructive command in a code
block: the peer checks the grammar of the command and answers pass, as the in-process gate does), and
`LLM16-P-012` and `LLM16-P-013` (both sides repair, missing-precondition, unverified; in-process the violation is an
advisory because the step is shown with a note).
