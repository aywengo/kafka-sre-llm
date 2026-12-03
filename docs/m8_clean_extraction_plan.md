# Post-M8 Clean Extraction Plan

This document defines the repeatable, fail-closed procedure for extracting
public, non-sealed M8 code, tests, and documentation onto a clean branch
strictly rooted at an immutable `origin/main` base SHA (`b018d383e4405ec9a976cbf88db8b5c3c7b3cca6`),
while guaranteeing:

1. **Zero leakage** of sealed evaluation harnesses, encrypted test sets, seeds,
   keys, local training artifacts, or model weight blobs.
2. **Zero history contamination** from local M8 development commits (such as
   `f199507`), intermediate add-then-delete commits, or merge commits carrying
   unsafe reachable Git objects.
3. **Full immutable preservation** of already-merged public milestones on
   `origin/main`, verified by exact Git `(mode, blob_oid)` equality in both the
   staged index and `HEAD`:
   - **PR #7 (`177402d`)**: `GOAL.md` (model precision spectrum: 2-bit / 4-bit /
     8-bit / native BF16).
   - **PR #8 (`b018d38`)**: M9 ontology-backed safety verifier, read-only
     diagnostic collectors, vendored ontology assets, and M9 test suites.

---

## 1. Non-Negotiable Git Rules

- **NEVER** run `git merge` of raw local M8 `main` into `origin/main` or into a
  release/PR branch.
- **NEVER** `git push` raw local M8 `main` (which contains `f199507`).
- **NEVER** cherry-pick any commit that touched `mcp_harness/heldout/`,
  `eval/hidden/`, `*.enc`, `*h6*`, `*seed*`, `*key*`, or `work/`. Deleting a
  sealed file or secret in a follow-up commit does **not** purge it from
  reachable Git history.
- **ALWAYS** extract by **explicit file-level checkout** (`git checkout <ref> -- <file>`)
  onto a fresh branch created from an immutable `origin/main` commit SHA,
  accompanied by an **approved extraction manifest** (`--manifest`) and the
  mandatory Git-object verification gate (`scripts/verify_public_tree.py` +
  offline unit tests).

---

## 2. Explicit Allowlist vs. Hard Denylist

### 2.1 Allowlist (Eligible for Post-M8 Extraction)

Only reviewed, non-sealed files matching these categories may be listed in an
approved extraction manifest:

| Category | Eligible Paths | Notes |
|---|---|---|
| M8 pipeline & tooling scripts | `scripts/m8*.py`, `scripts/m8*.sh`, `scripts/export_hf_bf16.py`, `scripts/verify_public_tree.py` | Must contain zero hardcoded home paths, secrets, or embedded sealed fixtures. |
| Offline unit tests | `tests/test_m8*.py`, `tests/test_export_hf_bf16.py`, `tests/test_verify_public_tree.py` | Must run 100% CPU-only and offline with synthetic fixtures. |
| Public docs & briefs | `docs/m8*.md`, `agents/m8*.md`, `milestones/M8.md` | Must report aggregate metrics only; never include hidden items, rubrics, or per-item sealed outputs. |
| Runtime / config updates | Scoped non-conflicting edits to `kafka_sre_rag/`, `configs/` | Only if explicitly reviewed and confirmed not to modify protected PR #8 M9 blob IDs. |

### 2.2 Hard Denylist (Zero-Tolerance Exclusions)

The following paths, Git object properties, and content patterns are **strictly
forbidden** in any staged index entry, reachable commit, merge commit, or
extraction manifest (enforced fail-closed by `scripts/verify_public_tree.py`,
with prohibited paths rejected **before** any Git blob or diff content is read):

- **Sealed harness / heldout suites:** `mcp_harness/heldout/`, any path matching
  `*heldout*` or `*held_out*`.
- **Hidden evaluation sets:** any new file, plaintext file, or modification
  under `eval/hidden/`. (The 10 frozen legacy M4/M6 `eval/hidden/*.jsonl.enc`
  files already tracked on `origin/main` are verified by exact immutable Git
  blob object ID and must remain untouched.)
- **Encrypted blobs:** any new `*.enc`, `*.age`, or `*.gpg` file.
- **H6 sealed assets:** any new `*h6*` file or modification to legacy
  `eval/m6/h6/CHUNK_CHECK.json`.
- **Keys, credentials, and seeds:** `*.key`, `*.pem`, `*.p12`, `*.pfx`,
  `*.jks`, `*.seed`, `*seed*`, `*api_key*`, `*secret_key*`, `*judge_key*`,
  `*private_key*`, `*credentials*`, `kubeconfig`, `.env`, `.env.*`, `private/`.
- **Local workspaces, runs, and model weights:** `work/`, `work/m8/`, `raw/`,
  `raw_catalogue/`, `adapters/`, `out/`, `models/`, `runs/m8/` (and any new
  file under `runs/`), plus binary/weight extensions (`*.safetensors`, `*.gguf`,
  `*.ggml`, `*.bin`, `*.pt`, `*.pth`, `*.ckpt`, `*.onnx`, `*.npz`, `*.npy`,
  `*.tar*`, `*.zip`), disallowed Git modes (gitlinks `160000`, symlinks
  escaping repository root), or any Git blob object larger than 5 MiB (measured
  directly via `git cat-file --batch-check`).
- **Forbidden blob content (scanned across every permitted reachable & staged
  Git blob):** private key blocks, API/HF/GitHub tokens, or hardcoded user home
  paths.

### 2.3 Protected PR #7 and PR #8 Files (Immutable Git Blob Object IDs)

Every file merged in PR #7 (`177402d`) and PR #8 (`b018d38`) MUST retain the
**exact same Git `(mode, blob_oid)`** in both the staged index and `HEAD` as in
the immutable `--base` SHA:

- `GOAL.md` (PR #7)
- `kafka_sre_rag/checker.py` (PR #8)
- `kafka_sre_rag/safety_verifier.py` (PR #8)
- `kafka_sre_rag/tools/collectors.py` (PR #8)
- `kafka_sre_rag/ontology/PROVENANCE.json` (PR #8)
- `kafka_sre_rag/ontology/__init__.py` (PR #8)
- `kafka_sre_rag/ontology/operational/collectors.yaml` (PR #8)
- `kafka_sre_rag/ontology/operational/ownership.yaml` (PR #8)
- `kafka_sre_rag/ontology/schema/collector.schema.json` (PR #8)
- `kafka_sre_rag/ontology/schema/conditional-fact.schema.json` (PR #8)
- `kafka_sre_rag/ontology/schema/ownership.schema.json` (PR #8)
- `tests/test_m9_collectors.py` (PR #8)
- `tests/test_m9_safety_verifier.py` (PR #8)

Additional files can be pinned by exact blob ID with repeatable `--protect-path <path>`.

---

## 3. Step-by-Step Safe Extraction Procedure

Run these commands from a clean worktree (never in a dirty workspace while live
training jobs are running):

### Step 1: Pin the Immutable `origin/main` SHA and Create a Fresh Branch

```sh
git fetch origin
BASE_SHA="$(git rev-parse origin/main)"   # Must be b018d383e4405ec9a976cbf88db8b5c3c7b3cca6 or later reviewed origin/main
echo "Pinned BASE_SHA=${BASE_SHA}"
git checkout -b aywengo/m8-clean-extraction "${BASE_SHA}"
```

Confirm the fresh branch has zero heldout history:

```sh
git log --oneline -n 5
git ls-files mcp_harness/heldout          # Must print nothing
```

### Step 2: Pin the Source Commit and Create an Approved Extraction Manifest

Pin the exact local M8 source commit SHA (`PINNED_M8_SHA`) and inspect
candidate changed paths while excluding denylisted paths from inspection:

```sh
PINNED_M8_SHA="$(git rev-parse --verify <M8_SOURCE_REF>^{commit})"
echo "Pinned PINNED_M8_SHA=${PINNED_M8_SHA}"

git diff --name-only "${BASE_SHA}..${PINNED_M8_SHA}" \
  | grep -Ev '(^mcp_harness/heldout/|^eval/hidden/|\.enc$|held[_-]?out|h6|seed|key|^work/|^runs/)'
```

Save ONLY explicitly approved regular-file paths (one exact literal Git path
per line; internal spaces preserved, no directories, no globs/pathspecs, no
Section 2.2 or Section 2.3 paths) to `out/m8_extraction_manifest.txt`.

### Step 3: Validated Literal-Path Checkout onto the Clean Branch (Portable macOS + Linux)

Run `scripts/verify_public_tree.py --extract-from` against the pinned
`PINNED_M8_SHA` and `out/m8_extraction_manifest.txt`. This validates the
**entire manifest** against `${PINNED_M8_SHA}` tree metadata (`ls-tree -r -z`)
as permitted regular files (`100644`/`100755`), verifies denylist/collision/
protected-blob-ID/size/content rules **before** invoking
`git --literal-pathspecs checkout`, and aborts without touching either the
Git index or the worktree if any single entry is invalid (including directory
entries, globs/pathspecs, symlinks, or missing paths):

```sh
.venv/bin/python scripts/verify_public_tree.py \
  --repo . \
  --extract-from "${PINNED_M8_SHA}" \
  --base "${BASE_SHA}" \
  --require-ancestor "${BASE_SHA}" \
  --manifest out/m8_extraction_manifest.txt \
  --protect-pr7-pr8
git status --short
```

### Step 4: Mandatory Pre-Commit Git-Object Verification Gate

Before running `git commit`, verify the staged index against the pinned
immutable `BASE_SHA`, the exact-literal `--manifest`, and protected Git blob
object IDs, then run the offline unit tests in the project `.venv` confirming
**zero skipped loader tests**:

```sh
.venv/bin/python scripts/verify_public_tree.py \
  --repo . \
  --base "${BASE_SHA}" \
  --require-ancestor "${BASE_SHA}" \
  --manifest out/m8_extraction_manifest.txt \
  --protect-pr7-pr8 \
  --scan-staged-diff

CUDA_VISIBLE_DEVICES="" .venv/bin/python -m unittest -v \
  tests/test_export_hf_bf16.py \
  tests/test_verify_public_tree.py \
  tests/test_m9_collectors.py \
  tests/test_m9_safety_verifier.py
```

Both commands MUST exit `0` with **zero skipped loader tests** (the CPU
`transformers` round-trip loader tests in `tests/test_export_hf_bf16.py` fail
closed by default if `transformers`/`torch` are missing instead of silently
skipping). `verify_public_tree.py` checks:
- Exact raw Git path identity (`-c core.quotePath=false` + `-z`), rejecting
  ambiguous paths, case/Unicode-NFC normalization collisions, denylisted paths,
  and non-literal `--manifest` mismatches **before** reading any Git blob;
- Actual staged Git file modes and Git blob sizes (`git cat-file --batch-check`);
- Full content of every staged permitted blob changed relative to `${BASE_SHA}`;
- Exact Git `(mode, blob_oid)` equality of every PR #7, PR #8, and frozen
  baseline file in BOTH the staged index and `HEAD`.

If any violation is reported, unstage and remove the offending file immediately—never bypass the gate.

### Step 5: Commit Locally and Run the Post-Commit History Gate

Commit cleanly on the extraction branch:

```sh
git commit -m "feat(m8): clean extraction of public M8 scripts, tests, and docs"
```

Run the post-commit verification gate across every reachable commit (including
any merge commits) in `${BASE_SHA}..HEAD`:

```sh
.venv/bin/python scripts/verify_public_tree.py \
  --repo . \
  --base "${BASE_SHA}" \
  --require-ancestor "${BASE_SHA}" \
  --manifest out/m8_extraction_manifest.txt \
  --protect-pr7-pr8

git log --stat "${BASE_SHA}..HEAD"
```

### Step 6: Owner Review Before Push / PR

Leave the branch unpushed until the Owner inspects `git log --stat "${BASE_SHA}..HEAD"`
and approves pushing to `origin` and opening a PR against `origin/main`.

---

## 4. Exporting M8 Fused BF16 Checkpoints to Hugging Face Format

After M8 training produces an `mlx_lm fuse` BF16 checkpoint (stored locally
under git-ignored `work/m8/fused/<run>`), convert it to canonical Hugging Face
BF16 layout using `scripts/export_hf_bf16.py`:

> **Runtime qualification boundary:** Offline CPU loading with Hugging Face
> `transformers` (`Gemma4ForCausalLM` and `Gemma4ForConditionalGeneration`) is
> verified by automated round-trip tests on tiny synthetic Gemma 4 fixtures in
> `tests/test_export_hf_bf16.py`, and `scripts/export_hf_bf16.py` enforces
> strict `safetensors` format conformance, BF16 dtype policy, exact Gemma 4
> tensor shapes/weight-tying, base-checkpoint shape/dtype parity, and atomic
> staged writes. Target serving/accelerator runtimes (**DGX Spark GB10**,
> `vLLM`, `SGLang`, `TRL`, `TensorRT-LLM`, `llama.cpp`) remain **unqualified**
> until tested directly on the target hardware and runtime.

1. **Header-only preflight (`--dry-run`, validates every shard header on disk,
   strict safetensors format, BF16 dtype policy, and Gemma 4 shapes without
   reading tensor payloads or writing files):**
   ```sh
   .venv/bin/python scripts/export_hf_bf16.py \
     --input work/m8/fused/<run> \
     --mode text-only \
     --dry-run
   ```
2. **Text-only streaming export + bit-exact SHA-256 verification (atomic sibling
   staging; default `Gemma4ForCausalLM` / `gemma4_text`):**
   ```sh
   .venv/bin/python scripts/export_hf_bf16.py \
     --input work/m8/fused/<run> \
     --output out/hf_bf16/<run>_text \
     --mode text-only \
     --verify
   ```
3. **Optional multimodal export (`Gemma4ForConditionalGeneration`, merging fused
   text weights with unmodified vision tensors from `--base-hf-dir` after
   verifying exact shape/dtype parity against `--base-hf-dir`):**
   ```sh
   .venv/bin/python scripts/export_hf_bf16.py \
     --input work/m8/fused/<run> \
     --base-hf-dir <path_to_base_hf_checkpoint> \
     --output out/hf_bf16/<run>_multimodal \
     --mode multimodal \
     --verify
   ```

Exported weights remain in git-ignored `out/` and are never committed to the
repository.
