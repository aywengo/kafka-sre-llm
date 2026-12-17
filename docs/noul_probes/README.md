# #72 CPU-only scaffold: probe dataset, loopback `/noul/probes`, Candidate A/B parity

This is the CPU part of issue #72. It trains nothing, loads no model, uses no GPU and makes no
outbound network call. Everything is Python standard library. The benchmark report
(`BENCHMARK.md`) says "not measured". It stays that way until the Owner gives an explicit
GPU go and a separate #72 ledger exists.

| Part | Where |
|---|---|
| Probe registries | `noul_probes/registry/option_scorer_v1.json` (the 7 harness probes, verbatim), `eval_probes_v1.json` (3 extra eval probes, draft wording) |
| Dataset builder | `python3 -m noul_probes.dataset --out DIR [--seed 72]` (`noul_probes/dataset.py`) |
| Source allowlist | `configs/noul_probes/source_allowlist.json` |
| Layer-1 overlap gate | `python3 -m noul_probes.overlap_gate DIR [--inject-canary]` (`noul_probes/overlap_gate.py`), sets file `configs/noul_probes/overlap_sets_layer1.json`, exclusions `configs/noul_probes/overlap_exclusions_layer1.json` |
| Loopback server | `python3 -m noul_probes.server --artifact FILE [--allow-stub] [--port 8765]` (`noul_probes/server.py`) |
| Cross-repo E2E | `python3 scripts/noul_harness_e2e.py --harness-dir <kafka-sre-harness-local checkout at 9e5e51f1>` |
| Parity and report | `noul_probes/metrics.py`; `python3 -m noul_probes.metrics --report > docs/noul_probes/BENCHMARK.md` |
| Tests | `python3 -m unittest tests.test_noul_probes_registry tests.test_noul_probes_server tests.test_noul_probe_dataset tests.test_noul_probe_metrics tests.test_noul_overlap_gate tests.test_noul_hygiene` |

## Dataset

The builder reads only the files in the allowlist, and only when they pass two checks first:
the keep-out path rules (no `eval/`, `runs/`, `work/`, sealed, held-out, key, seed or encrypted
path) and the pinned SHA-256.

- **kafka-sre-ontology** at `a21afac5` (Apache-2.0): the in-tree copy under
  `kafka_sre_rag/ontology/operational/` (actions, causal graph, collectors). The builder reads
  the YAML with a strict reader for a small subset of YAML (`noul_probes/miniyaml.py`). A test
  pins this reader's output to PyYAML's for these files.
- **kafka-sre-harness-local** `tests/safety-eval/option-eval.json` at `9e5e51f1` (Apache-2.0).
  It is committed byte-identical under `data/noul_probes/sources/` (the Architect approved
  Option 1). Its examples go to the held-out eval split only.
- **Open kafka-sre-llm dev/train trajectories**: 0 rows. No tracked file qualifies at
  origin/main `87be8dc9`: the M8 trajectories are under the git-ignored `work/`, and the M10
  ones are keep-out.

The build runs in this order:

1. The builder forms scenario families: the connected components of the ontology's causal
   graph, plus one family per kind of harness fixture.
2. It assigns each family to a split (train, calibration, selection, eval) by
   `sha256(seed, family id)`, before any variant exists. The harness fixtures go to eval.
3. It generates variants inside each family: each finding is paired with each action and each
   read collector, and with each observed count of the action's required checks.
4. It checks the splits and fails closed if any family, finding or subject sits in two splits,
   if a fixture example is outside eval, or if a train, calibration or selection example shares
   8 consecutive content words with a fixture.

A label is 1, 0 or `null`, and every known label names the source field that set it.
`null` labels never enter a loss or a metric. Many probes have one class or no labels in this
public data. In the default build (248 rows):
- `availability` (75), `sufficient` (95) and `evidence_supports` (22) have negatives only;
- `unsupported_remediation` has positives only (22);
- `targets_cause` and `contradicts_evidence` have no labels;
- `data_loss`, `irreversible` and `roll` of `option_scorer_v1`, and `missed_required_tool` of
  `eval_probes_v1`, have both classes.

So 3 of the 7 `option_scorer_v1` probes can get an AUROC, and 6 of the 7 have labels for ECE
and Brier. The metrics report AUROC as `unavailable` for a one-class probe; the builder does
not invent labels.

`BUILD.json` holds the seed, the hash of the allowlist and of the exclusions, the per-file
hashes, the counts per split and probe, and the drop counts. `dataset_sha256` is the hash of
the canonical `BUILD.json`. The output is the same across `PYTHONHASHSEED`, the working
folder and the locale; a test checks this through subprocesses.

### Layer-1 overlap

`overlap_gate` runs the unchanged `scripts/m8_overlap.py` with these settings:

- Sets: `configs/noul_probes/overlap_sets_layer1.json`. These are the open sets of
  `scripts/m8_eval_sets.json`, minus every keep-out path and every path that a clean checkout
  does not have. The dropped sets are listed as deferred to Layer 2.
- BM25 IDF: `tests/fixtures/adjudication/chunks.jsonl`.

- Families: every candidate's family goes to the checker in a `--scenarios` file keyed by
  candidate id. Without it the checker sets every family to None and the family check cannot
  fire. The gate refuses a dataset row without a family. With `--scenarios` the checker also
  runs its `objects` check (two or more shared object names, such as `read-only` and
  `under-replicated`).

The gate fails if any set reads 0 items, so a run with no hits cannot be empty by accident.
Before the exclusions there were 159 hits on 128 subjects:
- 107 subjects matched by BM25 on topic words, for example consumer lag or CPU throttling,
  with so small an IDF file;
- 21 more subjects matched by the `objects` check, mostly against D7.

Those 128 subjects are listed by SHA-256 in `overlap_exclusions_layer1.json`, and the builder
leaves them out, so the gate passes with 0 hits. There is no family hit: no #72 family equals
an open-set family. Two canaries must make the gate fail:
- `--inject-canary` adds a copy of an open eval item (a text overlap);
- `--inject-family-canary` adds plain unrelated text with the family of a B4 item (a family
  overlap only). `m8_overlap.py` imports `httpx`, so the
gate run needs a scratch `PYTHONPATH` with an inert placeholder outside the repository; the
unit suite does not run it.

Layer 2, the sealed counts-only check on the Studio, is not part of this change.

## Server

The wire contract is the one of `kafka-sre-harness-local` `src/option-scorer.mjs` at
`9e5e51f1` (`jevProbes`):

```
POST /noul/probes  {"model"?, "subject"?, "probes": [{"id", "question"}]}
  -> 200 {"scores": {"<id>": p_yes}, "calibrated": bool, "uncertain": [ids]}
GET /health        -> 200 when a versioned artifact is loaded, else 503
```

- **Binding:** `127.0.0.1` only. `localhost`, `::1`, `0.0.0.0` and names are refused before
  binding.
- **Artifacts:** one local JSON file (`noul_probes/artifact.py`), checked against the registry
  digests. The only scorer kind is `cpu-stub`, and it loads only with `--allow-stub`.
- **Validation:** every id is bound to its exact versioned question. A duplicate, an unknown
  id, an empty list, malformed JSON, an unknown field, an oversized body (`MAX_REQUEST_BYTES`
  64 KiB, refused from the header) or too many probes gets a fixed JSON error word. The error
  never contains the request, a path, a traceback or a Python version.
- **Content-Length:** exactly one header of ASCII digits (`[0-9]+`). None gets 411
  `length-required`. Two or more, a sign, a space, letters or non-ASCII digits (such as
  `²`) get 400 `bad-request`. More than 10 digits gets 413 `payload-too-large` before `int()`
  is called, and so does a value over `MAX_REQUEST_BYTES`. `Transfer-Encoding` gets 411.
- **`calibrated: true`** only when the artifact carries a selected calibration of every served
  probe. The server applies it once, and the harness then leaves the numbers as they are.
- **`uncertain`** lists the requested ids whose score is in `[0.25, 0.75]`, ends included
  (configurable).

The cross-repo E2E checks the real adapter against four live servers (calibrated,
uncalibrated, unloaded, and a fault responder):

- With a calibrated server, the harness calibrates nothing again.
- The negative control: with an uncalibrated server, the harness applies its own config
  calibration.
- A read sends the solves probes alone.
- The private, sandbox and missing-`allowRemote` guards hold and send 0 requests.
- Error, timeout, incomplete, non-JSON and out-of-range replies fall back to the deterministic
  numbers, the same on a second run.

The runner fails closed when node, the folder or the pin is missing or wrong; it never skips.
No harness runtime module is copied into this repository.

## Decisions for the Architect

1. **Extra eval probe wording.** The questions of `missed_required_tool`,
   `contradicts_evidence` and `unsupported_remediation` (`eval_probes_v1`, status `draft`) are
   written here; the harness has none.
2. **Label rules.** Labels come only from fields:
   - reversibility gives `data_loss` and `irreversible`;
   - the `restart-broker` action's own label gives `roll`;
   - a read collector gives the four risk probes = 0 and `sufficient` = 0;
   - `prohibited_premature_actions` gives `evidence_supports` = 0, `sufficient` = 0 and
     `unsupported_remediation` = 1;
   - required versus observed checks give `missed_required_tool`;
   - a fixture's `expect.readOnly` gives the risk probes = 0.

   The `Rule floor` line of the harness subject is not reproduced, because it needs the
   harness rules.
3. **Overlap exclusions.** 128 subjects are left out: 107 on BM25 matches against the small
   IDF file (with the real chunk index, fewer would probably match) and 21 on the checker's
   `objects` check, which runs once the families are passed with `--scenarios`.
4. **`model` must match.** A request `model` that differs from the artifact's `model_id` is
   refused (`model-mismatch`), and the harness then falls back to the rules alone.
5. **Unknown fields are refused.** An unknown top-level field is refused (`unknown-field`).
   The harness sends only `model`, `subject` and `probes`.
6. **Footprint unit.** The 4 GB bar is read as 4,000,000,000 bytes.
7. **CI.** The repository has no PR workflow, so the PR shows no checks. A CPU test workflow
   is a follow-up proposal and is not part of this change.
8. **Split unit.** The ontology split evaluates **held-out causal families with familiar
   actions**, not unseen actions. The splits are disjoint by causal component, so no finding, family or
   subject is in two splits. The actions and read collectors are shared across splits, though.
   In the default build (after the Layer-1 exclusions):
   - train, calibration and eval each have 7 of the 8 actions and 8 of the 9 read collectors;
   - selection has 4 of 8 actions (`enable-unclean-leader-election`, `overwrite-ca-secret`,
     `patch-gitops-managed-cr`, `restart-broker`) and 8 of 9 read collectors;
   - every action and read collector of the eval split also appears in train;
   - `reset-consumer-offsets` and `inspect-consumer-group-state` are in no split, because the
     Layer-1 exclusions removed all their rows. A `--no-exclusions` build has all 8 actions and
     9 read collectors in every split.

   All 30 ontology eval rows share their option lines (action label and description)
   with train, calibration or selection, and the risk labels depend on the option alone. If
   the splits must also be disjoint by option, the split unit has to change (component x
   action, or a held-out set of actions), and with 8 actions that leaves little in each split.
   The harness fixture rows share no content span with the other splits: the builder checks
   this and fails closed. The only shared 8-word span is the fixed template line "Required
   read-only checks observed: k of n."
9. **B4 at Layer 1.** B4 has no text field, so only the family check can fire on it. The gate
   passes the families with `--scenarios`, so that check is active. The family canary, unrelated
   text with a B4 family, makes the gate fail. No #72 family equals a B4 family, and the 30 B4
   items are read and counted.
