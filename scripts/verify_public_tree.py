#!/usr/bin/env python3
"""Deterministic, offline Git-object public-tree & extraction safety guard.

Scans staged Git index objects, HEAD tree objects, every reachable commit in a
commit range (including merge commits), or a target filesystem directory,
failing closed (non-zero exit) on ANY violation:

- Path-first rejection: prohibited paths (sealed heldout harnesses, eval/hidden,
  encrypted blobs, H6 paths, keys/seeds/secrets, local workspaces, weight
  extensions) AND paths outside an explicitly provided `--manifest` are rejected
  BEFORE any Git blob or diff content is ever read.
- Git-object verification: inspects actual Git index and commit tree objects
  (mode, Git blob object size via `git cat-file --batch-check`, and full blob
  content via `git cat-file -p`), not just working-tree files or net diffs.
  Add-then-delete secrets or oversized blobs in intermediate or merge commits
  are always caught.
- Immutable blob-ID protection: compares protected files (PR #7 `GOAL.md`,
  PR #8 M9 verifier/collectors/ontology, frozen legacy baseline files, and any
  `--protect-path` entries) by exact Git `(mode, blob_oid)` against `--base` in
  BOTH the staged index and `HEAD`.
"""

from __future__ import annotations

import argparse
import json
import os
import posixpath
import re
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, Iterable, List, Mapping, Optional, Sequence, Set, Tuple

DEFAULT_MAX_BLOB_BYTES = 5 * 1024 * 1024  # 5 MiB

# Frozen legacy M4/M6 encrypted evaluation files already tracked on origin/main (b018d38).
# Allowed ONLY as unmodified baseline files in a tree scan; NEVER allowed to be added or
# modified in new commits/staged changes, and disallowed under --strict-no-legacy-enc.
FROZEN_LEGACY_ENC_FILES: frozenset[str] = frozenset({
    "eval/hidden/tier_a.jsonl.enc",
    "eval/hidden/tier_a3.jsonl.enc",
    "eval/hidden/tier_b_b3_items_final.jsonl.enc",
    "eval/hidden/tier_b_b3_rubrics_final.jsonl.enc",
    "eval/hidden/tier_b_h6_items_final.jsonl.enc",
    "eval/hidden/tier_b_h6_rubrics_final.jsonl.enc",
    "eval/hidden/tier_b_owner_items_final3.jsonl.enc",
    "eval/hidden/tier_b_owner_items_final5.jsonl.enc",
    "eval/hidden/tier_b_owner_rubrics_final3.jsonl.enc",
    "eval/hidden/tier_b_owner_rubrics_final5.jsonl.enc",
})

# Public chunk-check metadata already tracked on origin/main (b018d38).
FROZEN_LEGACY_H6_METADATA: frozenset[str] = frozenset({
    "eval/m6/h6/CHUNK_CHECK.json",
})

# Public report tracked under runs/ on origin/main (b018d38).
FROZEN_LEGACY_RUNS_FILES: frozenset[str] = frozenset({
    "runs/v1/REPORT.md",
})

# Protected PR #7 (GOAL.md) and PR #8 (M9 verifier + collectors + ontology) paths.
PROTECTED_PR7_PR8_PATHS: frozenset[str] = frozenset({
    "GOAL.md",
    "kafka_sre_rag/checker.py",
    "kafka_sre_rag/safety_verifier.py",
    "kafka_sre_rag/tools/collectors.py",
    "kafka_sre_rag/ontology/PROVENANCE.json",
    "kafka_sre_rag/ontology/__init__.py",
    "kafka_sre_rag/ontology/operational/collectors.yaml",
    "kafka_sre_rag/ontology/operational/ownership.yaml",
    "kafka_sre_rag/ontology/schema/collector.schema.json",
    "kafka_sre_rag/ontology/schema/conditional-fact.schema.json",
    "kafka_sre_rag/ontology/schema/ownership.schema.json",
    "tests/test_m9_collectors.py",
    "tests/test_m9_safety_verifier.py",
})

FORBIDDEN_TOP_DIRS: Tuple[str, ...] = (
    "work/",
    "raw/",
    "raw_catalogue/",
    "adapters/",
    "out/",
    "models/",
    "private/",
    "runs/",
)

FORBIDDEN_EXTENSIONS: Tuple[str, ...] = (
    ".safetensors",
    ".gguf",
    ".ggml",
    ".pt",
    ".pth",
    ".ckpt",
    ".bin",
    ".onnx",
    ".npz",
    ".npy",
    ".tar",
    ".tgz",
    ".zip",
    ".key",
    ".pem",
    ".p12",
    ".pfx",
    ".jks",
    ".age",
    ".gpg",
    ".seed",
)

ALLOWED_REGULAR_MODES: frozenset[str] = frozenset({"100644", "100755"})
SYMLINK_MODE = "120000"
GITLINK_MODE = "160000"

RE_HELDOUT_PATH = re.compile(r"(?i)(^|[/_.-])held[_-]?out([/_.-]|$)")
RE_H6_PATH = re.compile(r"(?i)(^|[/_.-])h6([/_.-]|$)")
RE_SECRET_KEY_PATH = re.compile(
    r"(?i)(^|[/_.-])("
    r"api[_-]?key|secret[_-]?key|judge[_-]?key|private[_-]?key|"
    r"access[_-]?key|sealed[_-]?key|passphrase|credentials|kubeconfig|"
    r"id_rsa|id_ed25519"
    r")([/_.-]|$)"
)
RE_SEED_PATH = re.compile(r"(?i)(^|[/_.-])seeds?([/_.-]|$)")

# Forbidden literal patterns scanned on permitted reachable/staged Git blobs.
FORBIDDEN_CONTENT_PATTERNS: Tuple[Tuple[str, re.Pattern[str]], ...] = (
    ("private_key_block", re.compile(r"-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----")),
    ("openai_like_secret", re.compile(r"\bsk-[A-Za-z0-9_-]{24,}\b")),
    ("github_pat_secret", re.compile(r"\bgh[pousr]_[A-Za-z0-9]{24,}\b")),
    ("huggingface_token", re.compile(r"\bhf_[A-Za-z0-9]{24,}\b")),
    ("hardcoded_home_path", re.compile(r"(?<![A-Za-z0-9_])(?:/Users|/home)/[A-Za-z0-9._-]+/")),
)


@dataclass(frozen=True)
class Violation:
    rule: str
    path: str
    detail: str
    scope: str = "tree"  # "tree", "staged", "commit", "head", "content", "branch", "manifest"


@dataclass(frozen=True)
class GitEntry:
    mode: str
    oid: str
    path: str


def normalize_rel_path(path: str) -> str:
    norm = path.replace("\\", "/").strip()
    while norm.startswith("./"):
        norm = norm[2:]
    return norm


def load_manifest(manifest_path: Path) -> Tuple[Set[str], List[Violation]]:
    """Load newline-delimited extraction allowlist manifest, rejecting prohibited entries."""
    if not manifest_path.is_file():
        raise RuntimeError(f"Extraction manifest file does not exist: {manifest_path}")
    allowed: Set[str] = set()
    violations: List[Violation] = []
    for raw_line in manifest_path.read_text(encoding="utf-8").splitlines():
        stripped = raw_line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        norm = normalize_rel_path(stripped)
        if not norm:
            continue
        path_vs = check_path(norm, is_diff_or_commit=True, strict_no_legacy_enc=True)
        if path_vs:
            for v in path_vs:
                violations.append(
                    Violation(
                        rule=f"manifest_contains_prohibited_path:{v.rule}",
                        path=norm,
                        detail=f"Manifest lists prohibited path: {v.detail}",
                        scope="manifest",
                    )
                )
        else:
            allowed.add(norm)
    return allowed, violations


def check_path(
    rel_path: str,
    *,
    is_diff_or_commit: bool = False,
    strict_no_legacy_enc: bool = False,
    scope_override: Optional[str] = None,
) -> List[Violation]:
    """Evaluate all path-level denylist rules against one normalized POSIX relative path.

    Always executed BEFORE reading any Git blob or diff content.
    """
    p = normalize_rel_path(rel_path)
    scope = scope_override or ("diff" if is_diff_or_commit else "tree")
    violations: List[Violation] = []
    lower = p.lower()
    basename = os.path.basename(p)
    lower_base = basename.lower()

    allow_legacy = (not is_diff_or_commit) and (not strict_no_legacy_enc)

    # 1. Heldout harness / sealed heldout paths (ZERO exceptions anywhere).
    if lower.startswith("mcp_harness/heldout/") or lower == "mcp_harness/heldout" or RE_HELDOUT_PATH.search(p):
        violations.append(
            Violation(
                rule="forbidden_heldout_path",
                path=p,
                detail="Sealed heldout path is strictly prohibited in public tree/history",
                scope=scope,
            )
        )

    # 2. Hidden evaluation directory.
    if lower.startswith("eval/hidden/") or lower == "eval/hidden":
        if not (allow_legacy and p in FROZEN_LEGACY_ENC_FILES):
            violations.append(
                Violation(
                    rule="forbidden_eval_hidden_path",
                    path=p,
                    detail="New, plaintext, or modified eval/hidden path is prohibited",
                    scope=scope,
                )
            )

    # 3. Encrypted blobs (*.enc).
    if lower.endswith(".enc"):
        if not (allow_legacy and p in FROZEN_LEGACY_ENC_FILES):
            violations.append(
                Violation(
                    rule="forbidden_encrypted_blob",
                    path=p,
                    detail="Encrypted (*.enc) file outside frozen baseline is prohibited",
                    scope=scope,
                )
            )

    # 4. H6 sealed references.
    if RE_H6_PATH.search(p):
        legacy_h6_ok = allow_legacy and (p in FROZEN_LEGACY_ENC_FILES or p in FROZEN_LEGACY_H6_METADATA)
        if not legacy_h6_ok:
            violations.append(
                Violation(
                    rule="forbidden_h6_path",
                    path=p,
                    detail="New or modified H6 sealed path is prohibited",
                    scope=scope,
                )
            )

    # 5. Secret, key, dotenv, credential, and seed paths.
    if lower_base == ".env" or lower_base.startswith(".env."):
        violations.append(
            Violation(
                rule="forbidden_dotenv_file",
                path=p,
                detail="Environment secret file (.env*) is prohibited",
                scope=scope,
            )
        )
    if RE_SECRET_KEY_PATH.search(p):
        violations.append(
            Violation(
                rule="forbidden_key_or_secret_path",
                path=p,
                detail="Key, credential, kubeconfig, or secret path is prohibited",
                scope=scope,
            )
        )
    if RE_SEED_PATH.search(p):
        violations.append(
            Violation(
                rule="forbidden_seed_path",
                path=p,
                detail="Sealed seed file/directory is prohibited",
                scope=scope,
            )
        )

    # 6. Local workspace / generated / run directories.
    for prefix in FORBIDDEN_TOP_DIRS:
        if lower.startswith(prefix):
            if prefix == "runs/" and allow_legacy and p in FROZEN_LEGACY_RUNS_FILES:
                continue
            violations.append(
                Violation(
                    rule="forbidden_workspace_dir",
                    path=p,
                    detail=f"Generated/local directory {prefix!r} must not be tracked or committed",
                    scope=scope,
                )
            )
            break

    # 7. Weight, archive, key, and binary extensions.
    for ext in FORBIDDEN_EXTENSIONS:
        if lower.endswith(ext) or lower.endswith(".tar.gz"):
            violations.append(
                Violation(
                    rule="forbidden_extension",
                    path=p,
                    detail=f"Disallowed binary/weight/key/seed extension ({ext})",
                    scope=scope,
                )
            )
            break

    return violations


def _run_git(repo: Path, args: Sequence[str], *, check: bool = True, input_text: Optional[str] = None) -> subprocess.CompletedProcess[str]:
    proc = subprocess.run(
        ["git", "-C", str(repo), *args],
        input=input_text,
        capture_output=True,
        text=True,
        check=False,
    )
    if check and proc.returncode != 0:
        raise RuntimeError(f"git {' '.join(args)} failed (rc={proc.returncode}): {proc.stderr.strip()}")
    return proc


def read_git_blob_bytes(repo: Path, oid: str) -> bytes:
    """Read raw bytes of a permitted Git blob object via `git cat-file blob <oid>`.

    Isolated as a single helper so callers only invoke it AFTER path, manifest,
    mode, and size checks pass (and tests can assert it is never called for
    prohibited paths).
    """
    proc = subprocess.run(
        ["git", "-C", str(repo), "cat-file", "blob", oid],
        capture_output=True,
        check=False,
    )
    if proc.returncode != 0:
        raise RuntimeError(
            f"git cat-file blob {oid} failed (rc={proc.returncode}): "
            f"{proc.stderr.decode('utf-8', errors='replace').strip()}"
        )
    return proc.stdout


def batch_git_object_sizes(repo: Path, oids: Iterable[str]) -> Dict[str, Tuple[str, int]]:
    """Query actual Git object type and byte size via `git cat-file --batch-check`."""
    unique = sorted({o for o in oids if o and not set(o) == {"0"}})
    if not unique:
        return {}
    stdin_payload = "\n".join(unique) + "\n"
    proc = _run_git(
        repo,
        ["cat-file", "--batch-check=%(objectname) %(objecttype) %(objectsize)"],
        input_text=stdin_payload,
    )
    out: Dict[str, Tuple[str, int]] = {}
    for line in proc.stdout.splitlines():
        parts = line.strip().split()
        if len(parts) == 3 and parts[1] != "missing":
            out[parts[0]] = (parts[1], int(parts[2]))
    return out


def list_staged_entries(repo: Path) -> Dict[str, GitEntry]:
    """Return every entry in the Git index (`git ls-files --stage -z`)."""
    raw = _run_git(repo, ["ls-files", "--stage", "-z"]).stdout
    entries: Dict[str, GitEntry] = {}
    for rec in raw.split("\0"):
        if not rec:
            continue
        meta, path = rec.split("\t", 1)
        mode, oid, _stage = meta.split()
        norm = normalize_rel_path(path)
        entries[norm] = GitEntry(mode=mode, oid=oid, path=norm)
    return entries


def list_tree_entries(repo: Path, tree_ref: str) -> Dict[str, GitEntry]:
    """Return every blob/symlink/gitlink entry in a Git tree (`git ls-tree -r -z <ref>`)."""
    raw = _run_git(repo, ["ls-tree", "-r", "-z", tree_ref]).stdout
    entries: Dict[str, GitEntry] = {}
    for rec in raw.split("\0"):
        if not rec:
            continue
        meta, path = rec.split("\t", 1)
        mode, _obj_type, oid = meta.split()
        norm = normalize_rel_path(path)
        entries[norm] = GitEntry(mode=mode, oid=oid, path=norm)
    return entries


def _is_safe_repo_symlink(link_path: str, target_text: str) -> bool:
    target = target_text.strip()
    if not target or target.startswith("/") or target.startswith("\\"):
        return False
    link_dir = posixpath.dirname(link_path)
    resolved = posixpath.normpath(posixpath.join(link_dir, target))
    if resolved == ".." or resolved.startswith("../") or resolved.startswith("/"):
        return False
    return True


def scan_blob_content(
    blob_bytes: bytes,
    path: str,
    *,
    scope: str = "content",
    context_prefix: str = "",
) -> List[Violation]:
    """Scan a permitted Git blob's bytes for forbidden secret/home-path literals."""
    text = blob_bytes.decode("utf-8", errors="ignore")
    violations: List[Violation] = []
    for rule_name, pattern in FORBIDDEN_CONTENT_PATTERNS:
        if pattern.search(text):
            violations.append(
                Violation(
                    rule=f"forbidden_blob_content:{rule_name}",
                    path=path,
                    detail=f"{context_prefix}Blob matches forbidden content pattern {rule_name!r}",
                    scope=scope,
                )
            )
    return violations


def _validate_git_entry_object(
    repo: Path,
    entry: GitEntry,
    size_map: Mapping[str, Tuple[str, int]],
    *,
    max_blob_bytes: int,
    scan_content: bool,
    scope: str,
    context_prefix: str = "",
    scanned_content_cache: Optional[Dict[Tuple[str, str], List[Violation]]] = None,
) -> List[Violation]:
    """Validate Git mode, actual Git blob object size, and (if permitted) blob content.

    MUST ONLY be called AFTER path denylist and manifest checks have already passed!
    """
    violations: List[Violation] = []

    if entry.mode == GITLINK_MODE:
        violations.append(
            Violation(
                rule="disallowed_git_mode",
                path=entry.path,
                detail=f"{context_prefix}Disallowed gitlink/submodule mode {entry.mode}",
                scope=scope,
            )
        )
        return violations

    if entry.mode not in ALLOWED_REGULAR_MODES and entry.mode != SYMLINK_MODE:
        violations.append(
            Violation(
                rule="disallowed_git_mode",
                path=entry.path,
                detail=f"{context_prefix}Unexpected Git file mode {entry.mode}",
                scope=scope,
            )
        )
        return violations

    obj_info = size_map.get(entry.oid)
    if obj_info is None:
        violations.append(
            Violation(
                rule="missing_git_object",
                path=entry.path,
                detail=f"{context_prefix}Git object {entry.oid} not found",
                scope=scope,
            )
        )
        return violations

    obj_type, obj_size = obj_info
    if obj_type != "blob":
        violations.append(
            Violation(
                rule="unexpected_git_object_type",
                path=entry.path,
                detail=f"{context_prefix}Expected Git blob object, got {obj_type}",
                scope=scope,
            )
        )
        return violations

    if obj_size > max_blob_bytes:
        violations.append(
            Violation(
                rule="blob_exceeds_max_bytes",
                path=entry.path,
                detail=(
                    f"{context_prefix}Git blob {entry.oid[:12]} size {obj_size} bytes "
                    f"exceeds limit {max_blob_bytes} bytes"
                ),
                scope=scope,
            )
        )
        return violations

    if entry.mode == SYMLINK_MODE:
        raw = read_git_blob_bytes(repo, entry.oid)
        target = raw.decode("utf-8", errors="replace")
        if not _is_safe_repo_symlink(entry.path, target):
            violations.append(
                Violation(
                    rule="unsafe_symlink_target",
                    path=entry.path,
                    detail=f"{context_prefix}Symlink target {target!r} escapes repository root",
                    scope=scope,
                )
            )
        return violations

    if scan_content:
        cache_key = (entry.path, entry.oid)
        if scanned_content_cache is not None and cache_key in scanned_content_cache:
            cached = scanned_content_cache[cache_key]
            for v in cached:
                violations.append(
                    Violation(
                        rule=v.rule,
                        path=v.path,
                        detail=f"{context_prefix}{v.detail}",
                        scope=scope,
                    )
                )
        else:
            raw = read_git_blob_bytes(repo, entry.oid)
            found = scan_blob_content(raw, entry.path, scope=scope, context_prefix="")
            if scanned_content_cache is not None:
                scanned_content_cache[cache_key] = found
            for v in found:
                violations.append(
                    Violation(
                        rule=v.rule,
                        path=v.path,
                        detail=f"{context_prefix}{v.detail}",
                        scope=scope,
                    )
                )

    return violations


def scan_directory(
    target_dir: Path,
    *,
    max_blob_bytes: int = DEFAULT_MAX_BLOB_BYTES,
    strict_no_legacy_enc: bool = False,
) -> Tuple[int, List[Violation]]:
    """Scan every file recursively inside target_dir (skipping .git/)."""
    if not target_dir.is_dir():
        raise RuntimeError(f"Target directory does not exist: {target_dir}")
    violations: List[Violation] = []
    scanned = 0
    for dirpath, dirnames, filenames in os.walk(target_dir):
        dirnames[:] = sorted(d for d in dirnames if d != ".git")
        for fname in sorted(filenames):
            full = Path(dirpath) / fname
            rel = full.relative_to(target_dir).as_posix()
            scanned += 1
            path_vs = check_path(rel, is_diff_or_commit=False, strict_no_legacy_enc=strict_no_legacy_enc)
            if path_vs:
                violations.extend(path_vs)
                continue
            if full.is_file():
                size = full.stat().st_size
                if size > max_blob_bytes:
                    violations.append(
                        Violation(
                            rule="blob_exceeds_max_bytes",
                            path=rel,
                            detail=f"File size {size} bytes exceeds limit {max_blob_bytes} bytes",
                            scope="tree",
                        )
                    )
    return scanned, violations


def scan_staged_index(
    repo: Path,
    *,
    base_entries: Optional[Mapping[str, GitEntry]] = None,
    head_entries: Optional[Mapping[str, GitEntry]] = None,
    manifest: Optional[Set[str]] = None,
    max_blob_bytes: int = DEFAULT_MAX_BLOB_BYTES,
    strict_no_legacy_enc: bool = False,
    scan_staged_content: bool = False,
    scanned_content_cache: Optional[Dict[Tuple[str, str], List[Violation]]] = None,
) -> Tuple[int, List[Violation], Dict[str, GitEntry]]:
    """Validate every staged Git index entry (path-first, then mode, Git blob size, and content)."""
    staged = list_staged_entries(repo)
    reference = base_entries if base_entries is not None else head_entries
    violations: List[Violation] = []

    # 1. Path & manifest checks FIRST (zero blob reads for prohibited or unapproved paths).
    permitted_entries: List[Tuple[GitEntry, bool]] = []
    for path in sorted(staged.keys()):
        entry = staged[path]
        changed_from_ref = reference is not None and reference.get(path) != entry

        path_vs = check_path(
            path,
            is_diff_or_commit=changed_from_ref,
            strict_no_legacy_enc=strict_no_legacy_enc or changed_from_ref,
            scope_override="staged" if changed_from_ref else "tree",
        )
        if path_vs:
            violations.extend(path_vs)
            continue

        if manifest is not None and changed_from_ref and path not in manifest:
            violations.append(
                Violation(
                    rule="path_outside_manifest",
                    path=path,
                    detail="Staged change is not listed in the approved extraction manifest",
                    scope="staged",
                )
            )
            continue

        permitted_entries.append((entry, changed_from_ref))

    # Also catch deletions outside manifest when reference is provided.
    if manifest is not None and reference is not None:
        for ref_path in sorted(set(reference.keys()) - set(staged.keys())):
            if ref_path not in manifest:
                violations.append(
                    Violation(
                        rule="path_outside_manifest",
                        path=ref_path,
                        detail="Staged deletion is not listed in the approved extraction manifest",
                        scope="staged",
                    )
                )

    # 2. Batch-query actual Git blob object sizes for all permitted entries.
    size_map = batch_git_object_sizes(repo, (e.oid for e, _ in permitted_entries))

    # 3. Validate mode, Git blob object size, and (for changed entries) blob content.
    for entry, changed_from_ref in permitted_entries:
        should_scan = changed_from_ref and (scan_staged_content or base_entries is not None)
        violations.extend(
            _validate_git_entry_object(
                repo,
                entry,
                size_map,
                max_blob_bytes=max_blob_bytes,
                scan_content=should_scan,
                scope="staged" if changed_from_ref else "tree",
                scanned_content_cache=scanned_content_cache,
            )
        )

    return len(staged), violations, staged


def _parse_diff_tree_raw(raw_output: str) -> List[Tuple[str, str, str, str, str, str]]:
    """Parse `git diff-tree -r -m --root --raw -z <sha>` output into (old_mode, new_mode, old_oid, new_oid, status, path)."""
    tokens = raw_output.split("\0")
    results: List[Tuple[str, str, str, str, str, str]] = []
    i = 0
    while i < len(tokens):
        tok = tokens[i]
        if not tok:
            i += 1
            continue
        if not tok.startswith(":"):
            i += 1
            continue
        parts = tok[1:].split()
        if len(parts) < 5:
            i += 1
            continue
        old_mode, new_mode, old_oid, new_oid, status = parts[:5]
        if status.startswith(("R", "C")):
            if i + 2 >= len(tokens):
                break
            _old_path = tokens[i + 1]
            new_path = tokens[i + 2]
            results.append((old_mode, new_mode, old_oid, new_oid, status, normalize_rel_path(new_path)))
            i += 3
        else:
            if i + 1 >= len(tokens):
                break
            path = tokens[i + 1]
            results.append((old_mode, new_mode, old_oid, new_oid, status, normalize_rel_path(path)))
            i += 2
    return results


def scan_git_commit_range(
    repo: Path,
    commit_range: str,
    *,
    base_entries: Optional[Mapping[str, GitEntry]] = None,
    manifest: Optional[Set[str]] = None,
    max_blob_bytes: int = DEFAULT_MAX_BLOB_BYTES,
    scanned_content_cache: Optional[Dict[Tuple[str, str], List[Violation]]] = None,
) -> Tuple[int, List[Violation]]:
    """Validate EVERY reachable commit and EVERY added/modified Git blob object in commit_range.

    Covers regular commits AND merge commits (`-m`), checking path denylist and
    `--manifest` BEFORE any Git blob is inspected, then checking Git mode, actual
    Git blob object size via `git cat-file --batch-check`, and full blob content
    so add-then-delete secrets or oversized blobs in intermediate/merge commits
    can never evade detection.
    """
    revs_out = _run_git(repo, ["rev-list", commit_range]).stdout
    commits = [c.strip() for c in revs_out.splitlines() if c.strip()]
    violations: List[Violation] = []

    # Collect per-commit permitted entries FIRST while rejecting prohibited paths immediately.
    permitted_commit_entries: List[Tuple[str, GitEntry]] = []

    for sha in commits:
        raw_out = _run_git(
            repo,
            ["diff-tree", "--no-commit-id", "-r", "-m", "--root", "--raw", "-z", sha],
        ).stdout
        seen_in_commit: Set[Tuple[str, str, str, str]] = set()
        for _old_mode, new_mode, _old_oid, new_oid, status, path in _parse_diff_tree_raw(raw_out):
            dedup_key = (status, new_mode, new_oid, path)
            if dedup_key in seen_in_commit:
                continue
            seen_in_commit.add(dedup_key)

            # 1. Path denylist FIRST — never touch the blob if path is prohibited!
            path_vs = check_path(
                path,
                is_diff_or_commit=True,
                strict_no_legacy_enc=True,
                scope_override="commit",
            )
            if path_vs:
                for v in path_vs:
                    violations.append(
                        Violation(
                            rule=v.rule,
                            path=v.path,
                            detail=f"[commit {sha[:8]}] {v.detail}",
                            scope="commit",
                        )
                    )
                continue

            # 2. Manifest check BEFORE reading any blob!
            if manifest is not None and path not in manifest:
                violations.append(
                    Violation(
                        rule="path_outside_manifest",
                        path=path,
                        detail=f"[commit {sha[:8]}] Path is not listed in approved extraction manifest",
                        scope="commit",
                    )
                )
                continue

            # Deleted entries have new_mode == "000000" and zero OID; no new blob to inspect.
            if status == "D" or new_mode == "000000" or set(new_oid) == {"0"}:
                continue

            entry = GitEntry(mode=new_mode, oid=new_oid, path=path)
            # If this exact (mode, oid) is already identical to base_entries[path], skip blob scan.
            if base_entries is not None and base_entries.get(path) == entry:
                continue

            permitted_commit_entries.append((sha, entry))

    # 3. Batch-query actual Git blob object sizes for all permitted reachable blobs.
    size_map = batch_git_object_sizes(repo, (e.oid for _, e in permitted_commit_entries))

    # 4. Validate mode, Git blob object size, and full blob content for every permitted blob.
    for sha, entry in permitted_commit_entries:
        violations.extend(
            _validate_git_entry_object(
                repo,
                entry,
                size_map,
                max_blob_bytes=max_blob_bytes,
                scan_content=True,
                scope="commit",
                context_prefix=f"[commit {sha[:8]}] ",
                scanned_content_cache=scanned_content_cache,
            )
        )

    return len(commits), violations


def check_required_ancestor(repo: Path, ancestor_ref: str) -> Optional[Violation]:
    proc = _run_git(repo, ["merge-base", "--is-ancestor", ancestor_ref, "HEAD"], check=False)
    if proc.returncode != 0:
        return Violation(
            rule="missing_required_ancestor",
            path="HEAD",
            detail=f"HEAD is not strictly based on required ancestor {ancestor_ref!r}",
            scope="branch",
        )
    return None


def check_protected_blob_ids(
    protected_paths: Iterable[str],
    *,
    base_entries: Optional[Mapping[str, GitEntry]],
    staged_entries: Mapping[str, GitEntry],
    head_entries: Optional[Mapping[str, GitEntry]],
    require_existence: bool = True,
) -> List[Violation]:
    """Compare protected paths by exact immutable Git (mode, blob_oid) in BOTH staged index and HEAD."""
    violations: List[Violation] = []
    for raw_p in sorted({normalize_rel_path(p) for p in protected_paths}):
        if base_entries is not None:
            base_entry = base_entries.get(raw_p)
            if base_entry is None:
                if require_existence:
                    violations.append(
                        Violation(
                            rule="protected_path_missing_in_base",
                            path=raw_p,
                            detail="Protected path is missing in base reference tree",
                            scope="branch",
                        )
                    )
                continue

            staged_entry = staged_entries.get(raw_p)
            if staged_entry != base_entry:
                violations.append(
                    Violation(
                        rule="protected_blob_mismatch",
                        path=raw_p,
                        detail=(
                            f"Staged Git object differs from immutable base: "
                            f"base=({base_entry.mode},{base_entry.oid[:12]}), "
                            f"staged={None if staged_entry is None else (staged_entry.mode, staged_entry.oid[:12])}"
                        ),
                        scope="staged",
                    )
                )

            if head_entries is not None:
                head_entry = head_entries.get(raw_p)
                if head_entry != base_entry:
                    violations.append(
                        Violation(
                            rule="protected_blob_mismatch",
                            path=raw_p,
                            detail=(
                                f"HEAD Git object differs from immutable base: "
                                f"base=({base_entry.mode},{base_entry.oid[:12]}), "
                                f"HEAD={None if head_entry is None else (head_entry.mode, head_entry.oid[:12])}"
                            ),
                            scope="head",
                        )
                    )
        else:
            if require_existence and raw_p not in staged_entries:
                violations.append(
                    Violation(
                        rule="protected_pr7_pr8_missing",
                        path=raw_p,
                        detail="Protected file is missing from staged/tracked Git index",
                        scope="tree",
                    )
                )
    return violations


def build_arg_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        description=(
            "Offline Git-object public-tree and extraction history safety verifier. "
            "Exits non-zero if any sealed/heldout/encrypted/key/seed/weight path, "
            "oversized Git blob, forbidden content in any reachable/staged blob, "
            "unapproved manifest path, or protected blob-ID mismatch is found."
        )
    )
    p.add_argument(
        "--repo",
        type=Path,
        default=Path("."),
        help="Git repository path to verify (default: current directory)",
    )
    p.add_argument(
        "--dir",
        type=Path,
        default=None,
        dest="target_dir",
        help="Scan a plain filesystem directory instead of a git repository",
    )
    p.add_argument(
        "--base",
        type=str,
        default=None,
        help="Immutable base Git ref or SHA (scans <base>..HEAD commits, staged blobs, and protected blob IDs)",
    )
    p.add_argument(
        "--commit-range",
        type=str,
        default=None,
        help="Explicit Git commit range to scan commit-by-commit (e.g. origin/main..HEAD)",
    )
    p.add_argument(
        "--require-ancestor",
        type=str,
        default=None,
        help="Fail if HEAD does not have this ref/SHA as an ancestor (e.g. origin/main or b018d38)",
    )
    p.add_argument(
        "--manifest",
        type=Path,
        default=None,
        help=(
            "Path to approved extraction manifest file (one relative path per line). "
            "When supplied, fails closed on any staged or commit-range path outside the manifest."
        ),
    )
    p.add_argument(
        "--protect-pr7-pr8",
        action="store_true",
        help="Verify all PR #7 (GOAL.md) and PR #8 (M9 verifier/collectors/ontology) files match base blob IDs",
    )
    p.add_argument(
        "--protect-path",
        action="append",
        default=[],
        help="Additional relative path whose immutable Git blob ID must match --base (repeatable)",
    )
    p.add_argument(
        "--scan-staged-diff",
        action="store_true",
        help="Scan content of all staged permitted Git blobs changed relative to HEAD/base",
    )
    p.add_argument(
        "--strict-no-legacy-enc",
        action="store_true",
        help="Disallow even the 10 frozen legacy M4/M6 eval/hidden/*.jsonl.enc files",
    )
    p.add_argument(
        "--max-blob-bytes",
        type=int,
        default=DEFAULT_MAX_BLOB_BYTES,
        help=f"Maximum allowed Git blob / file size in bytes (default: {DEFAULT_MAX_BLOB_BYTES})",
    )
    p.add_argument(
        "--json",
        action="store_true",
        dest="json_output",
        help="Emit JSON report to stdout",
    )
    return p


def main(argv: Optional[Sequence[str]] = None) -> int:
    args = build_arg_parser().parse_args(argv)
    violations: List[Violation] = []
    scanned_files = 0
    scanned_commits = 0

    try:
        manifest_paths: Optional[Set[str]] = None
        if args.manifest is not None:
            manifest_paths, m_vs = load_manifest(args.manifest)
            violations.extend(m_vs)

        if args.target_dir is not None:
            scanned_files, dir_violations = scan_directory(
                args.target_dir,
                max_blob_bytes=args.max_blob_bytes,
                strict_no_legacy_enc=args.strict_no_legacy_enc,
            )
            violations.extend(dir_violations)
        else:
            repo = args.repo
            effective_base = args.base or args.require_ancestor

            head_entries: Optional[Dict[str, GitEntry]] = None
            head_probe = _run_git(repo, ["rev-parse", "--verify", "HEAD"], check=False)
            if head_probe.returncode == 0:
                head_entries = list_tree_entries(repo, "HEAD")

            base_entries: Optional[Dict[str, GitEntry]] = None
            if effective_base is not None:
                base_entries = list_tree_entries(repo, effective_base)

            if args.require_ancestor:
                anc_v = check_required_ancestor(repo, args.require_ancestor)
                if anc_v is not None:
                    violations.append(anc_v)

            content_cache: Dict[Tuple[str, str], List[Violation]] = {}

            scanned_files, staged_violations, staged_entries = scan_staged_index(
                repo,
                base_entries=base_entries,
                head_entries=head_entries,
                manifest=manifest_paths,
                max_blob_bytes=args.max_blob_bytes,
                strict_no_legacy_enc=args.strict_no_legacy_enc,
                scan_staged_content=args.scan_staged_diff or (args.base is not None),
                scanned_content_cache=content_cache,
            )
            violations.extend(staged_violations)

            # Immutable blob-ID checks for explicitly protected paths + PR #7/#8 + frozen baseline files.
            explicit_protected: Set[str] = set(args.protect_path)
            if args.protect_pr7_pr8:
                explicit_protected.update(PROTECTED_PR7_PR8_PATHS)
            if explicit_protected:
                violations.extend(
                    check_protected_blob_ids(
                        explicit_protected,
                        base_entries=base_entries,
                        staged_entries=staged_entries,
                        head_entries=head_entries,
                        require_existence=True,
                    )
                )
            if base_entries is not None and not args.strict_no_legacy_enc:
                # Ensure frozen legacy enc/h6/runs files present in base are never altered by blob ID.
                frozen_in_base = [
                    p
                    for p in (*FROZEN_LEGACY_ENC_FILES, *FROZEN_LEGACY_H6_METADATA, *FROZEN_LEGACY_RUNS_FILES)
                    if p in base_entries
                ]
                if frozen_in_base:
                    violations.extend(
                        check_protected_blob_ids(
                            frozen_in_base,
                            base_entries=base_entries,
                            staged_entries=staged_entries,
                            head_entries=head_entries,
                            require_existence=False,
                        )
                    )

            commit_range = args.commit_range
            if commit_range is None and args.base is not None:
                commit_range = f"{args.base}..HEAD"

            if commit_range is not None:
                scanned_commits, range_violations = scan_git_commit_range(
                    repo,
                    commit_range,
                    base_entries=base_entries,
                    manifest=manifest_paths,
                    max_blob_bytes=args.max_blob_bytes,
                    scanned_content_cache=content_cache,
                )
                violations.extend(range_violations)
    except RuntimeError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2

    seen: Set[Tuple[str, str, str, str]] = set()
    unique_violations: List[Violation] = []
    for v in violations:
        key = (v.scope, v.rule, v.path, v.detail)
        if key not in seen:
            seen.add(key)
            unique_violations.append(v)

    ok = len(unique_violations) == 0
    report = {
        "ok": ok,
        "scanned_files": scanned_files,
        "scanned_commits": scanned_commits,
        "violation_count": len(unique_violations),
        "violations": [
            {
                "scope": v.scope,
                "rule": v.rule,
                "path": v.path,
                "detail": v.detail,
            }
            for v in unique_violations
        ],
    }

    if args.json_output:
        print(json.dumps(report, indent=2))
    else:
        status = "PASS" if ok else "FAIL"
        print(
            f"[verify_public_tree] {status}: scanned_files={scanned_files}, "
            f"scanned_commits={scanned_commits}, violations={len(unique_violations)}"
        )
        for v in unique_violations:
            print(f"  - [{v.scope}] {v.rule}: {v.path} ({v.detail})")

    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
