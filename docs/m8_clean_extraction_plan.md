# Post-M8 Clean Extraction Plan

This document defines the repeatable, fail-closed procedure for extracting
public, non-sealed M8 code, tests, and documentation onto a clean branch
strictly rooted at `origin/main` (`b018d38`), while guaranteeing:

1. **Zero leakage** of sealed evaluation harnesses, encrypted test sets, seeds,
   keys, local training artifacts, or model weight blobs.
2. **Zero history contamination** from local M8 development commits (such as
   `f199507`) that touched sealed heldout paths.
3. **Full preservation** of already-merged public milestones on `origin/main`:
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
  sealed file in a follow-up commit does **not** purge it from git history.
- **ALWAYS** extract by **explicit file-level checkout** (`git checkout <ref> -- <file>`)
  onto a fresh branch created from `origin/main` (`b018d38`), followed by the
  mandatory automated verification gate (`scripts/verify_public_tree.py` +
  offline unit tests).

---

## 2. Explicit Allowlist vs. Hard Denylist

### 2.1 Allowlist (Eligible for Post-M8 Extraction)

Only reviewed, non-sealed files matching these categories may be extracted:

| Category | Eligible Paths | Notes |
|---|---|---|
| M8 pipeline & tooling scripts | `scripts/m8*.py`, `scripts/m8*.sh`, `scripts/export_hf_bf16.py`, `scripts/verify_public_tree.py` | Must contain zero hardcoded home paths, secrets, or embedded sealed fixtures. |
| Offline unit tests | `tests/test_m8*.py`, `tests/test_export_hf_bf16.py`, `tests/test_verify_public_tree.py` | Must run 100% CPU-only and offline with synthetic fixtures. |
| Public docs & briefs | `docs/m8*.md`, `agents/m8*.md`, `milestones/M8.md` | Must report aggregate metrics only; never include hidden items, rubrics, or per-item sealed outputs. |
| Runtime / config updates | Scoped non-conflicting edits to `kafka_sre_rag/`, `configs/` | Only if explicitly reviewed and confirmed not to overwrite PR #8 M9 modules. |

### 2.2 Hard Denylist (Zero-Tolerance Exclusions)

The following paths and patterns are **strictly forbidden** in any extracted
file, staged diff, or commit history (enforced automatically by
`scripts/verify_public_tree.py`):

- **Sealed harness / heldout suites:** `mcp_harness/heldout/`, any path matching
  `*heldout*` or `*held_out*`.
- **Hidden evaluation sets:** any new file, plaintext file, or modification
  under `eval/hidden/`. (The 10 frozen legacy M4/M6 `eval/hidden/*.jsonl.enc`
  files already tracked on `origin/main` must remain untouched.)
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
  `*.tar*`, `*.zip`) or any file larger than 5 MiB.
- **Forbidden diff content:** private key blocks, API/HF/GitHub tokens, or
  hardcoded user home paths.

### 2.3 Protected PR #7 and PR #8 Files (Must Remain Intact)

The extraction branch MUST preserve all 13 files merged in PR #7 (`177402d`)
and PR #8 (`b018d38`):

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

`scripts/verify_public_tree.py --protect-pr7-pr8` fails closed if any of these
files is missing or unexpectedly modified in the extraction diff.

---

## 3. Step-by-Step Safe Extraction Procedure

Run these commands from a clean worktree (never in a dirty workspace while live
training jobs are running):

### Step 1: Verify `origin/main` and Create a Fresh Extraction Branch

```sh
git fetch origin
git rev-parse origin/main            # Confirm b018d38 (or later clean origin/main)
git checkout -b aywengo/m8-clean-extraction origin/main
```

Confirm the fresh branch has zero heldout history:

```sh
git log --oneline -n 5
git ls-files mcp_harness/heldout     # Must print nothing
```

### Step 2: Build an Allowlisted File Manifest (Do NOT Read Sealed Files)

List changed paths on the local M8 source ref (`<M8_SOURCE_REF>`) while
excluding denylisted paths from inspection:

```sh
git diff --name-only origin/main..<M8_SOURCE_REF> \
  | grep -Ev '(^mcp_harness/heldout/|^eval/hidden/|\.enc$|held[_-]?out|h6|seed|key|^work/|^runs/)'
```

Review the resulting list manually and retain **only** paths covered by Section
2.1 (and never any path from Section 2.2 or Section 2.3).

### Step 3: File-Level Checkout onto the Clean Branch

Check out ONLY the explicitly approved files from `<M8_SOURCE_REF>`:

```sh
git checkout <M8_SOURCE_REF> -- \
  scripts/m8_<approved_script>.py \
  tests/test_m8_<approved_test>.py \
  docs/m8_<approved_doc>.md
```

Double-check staged paths before running tests:

```sh
git status --short
```

### Step 4: Mandatory Pre-Commit Verification Gate

Run both the public-tree guard (including staged diff scanning and PR #7 / PR #8
protection) and the full offline test suite:

```sh
.venv/bin/python scripts/verify_public_tree.py \
  --repo . \
  --require-ancestor origin/main \
  --protect-pr7-pr8 \
  --scan-staged-diff

.venv/bin/python -m unittest discover -s tests
```

Both commands MUST exit `0`. If `verify_public_tree.py` reports any violation,
unstage and remove the offending file or content immediately—do not bypass the
check.

### Step 5: Commit Locally and Verify Commit-by-Commit History

Commit cleanly on the extraction branch:

```sh
git commit -m "feat(m8): clean extraction of public M8 scripts, tests, and docs"
```

Run the post-commit history gate across the entire `origin/main..HEAD` range
(this inspects **every individual commit**, not just the net diff):

```sh
.venv/bin/python scripts/verify_public_tree.py \
  --repo . \
  --base origin/main \
  --require-ancestor origin/main \
  --protect-pr7-pr8

git log --stat origin/main..HEAD
```

### Step 6: Owner Review Before Push / PR

Leave the branch unpushed until the Owner inspects `git log --stat origin/main..HEAD`
and approves pushing to `origin` and opening a PR against `origin/main`.

---

## 4. Exporting M8 Fused BF16 Checkpoints for DGX Spark GB10

After M8 training produces an `mlx_lm fuse` BF16 checkpoint (stored locally
under git-ignored `work/m8/fused/<run>`), convert it to canonical Hugging Face
BF16 layout using `scripts/export_hf_bf16.py` before transferring to DGX Spark
GB10 (`vLLM`, `SGLang`, `TRL`, or `llama.cpp`):

1. **Metadata-only preflight (`--dry-run`, zero weight I/O):**
   ```sh
   .venv/bin/python scripts/export_hf_bf16.py \
     --input work/m8/fused/<run> \
     --mode text-only \
     --dry-run
   ```
2. **Text-only streaming export + bit-exact SHA-256 verification (default,
   recommended for `vLLM` / `llama.cpp` / NVFP4 / FP8):**
   ```sh
   .venv/bin/python scripts/export_hf_bf16.py \
     --input work/m8/fused/<run> \
     --output out/hf_bf16/<run>_text \
     --mode text-only \
     --verify \
     --expected-dtype BF16
   ```
3. **Optional multimodal export (`Gemma4ForConditionalGeneration`, merging fused
   text weights with unmodified vision tensors from `--base-hf-dir`):**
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
