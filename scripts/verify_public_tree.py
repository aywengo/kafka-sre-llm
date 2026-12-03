#!/usr/bin/env python3
"""Deterministic, offline Git-object public-tree & extraction safety guard.

Scans staged Git index objects, HEAD tree objects, every reachable commit in a
commit range (including merge commits), or a target filesystem directory,
failing closed (non-zero exit) on ANY violation:

- Exact Git path identity: reads Git index (`ls-files --stage -z`), trees
  (`ls-tree -r -z`), and commit diffs (`diff-tree -r -m --root --raw -z`) with
  `-c core.quotePath=false` and keys every entry by its EXACT raw Git path
  (never collapsing distinct entries through normalization).
- Path-first rejection: rejects invalid/ambiguous Git paths (leading/trailing
  slashes or whitespace, `.`/`..`/`//`, backslashes, control chars), detects
  normalization/case/Unicode-NFC collisions across entries, checks path
  denylists, and enforces exact literal `--manifest` membership BEFORE any Git
  blob or diff content is ever read.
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
import unicodedata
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


def canonical_collision_key(raw_path: str) -> str:
    """Compute canonical key ONLY for collision detection & denylist evasion checks.

    NEVER used as a dictionary key for storing Git entries or matching manifests.
    """
    s = unicodedata.normalize("NFC", raw_path.replace("\\", "/").strip())
    parts = [seg for seg in s.split("/") if seg not in ("", ".")]
    return "/".join(parts).casefold()


def validate_raw_git_path(raw_path: str, *, scope: str = "tree") -> List[Violation]:
    """Strictly reject ambiguous or unsupported raw Git path names before reading any blob."""
    violations: List[Violation] = []
    if not raw_path:
        violations.append(
            Violation(
                rule="invalid_or_ambiguous_git_path",
                path=raw_path,
                detail="Empty Git path is prohibited",
                scope=scope,
            )
        )
        return violations

    reasons: List[str] = []
    if raw_path != raw_path.strip():
        reasons.append("leading/trailing whitespace")
    if raw_path.startswith("/") or raw_path.endswith("/"):
        reasons.append("leading/trailing slash")
    if "\\" in raw_path:
        reasons.append("backslash character")
    if "//" in raw_path:
        reasons.append("empty path segment '//'")
    if any(ord(ch) < 32 or ord(ch) == 127 for ch in raw_path):
        reasons.append("ASCII control character")
    segments = raw_path.split("/")
    if any(seg in (".", "..") for seg in segments):
        reasons.append("dot or dotdot path segment")

    if reasons:
        violations.append(
            Violation(
                rule="invalid_or_ambiguous_git_path",
                path=raw_path,
                detail=f"Ambiguous/unsupported raw Git path ({', '.join(reasons)})",
                scope=scope,
            )
        )
    return violations


def detect_path_collisions(
    raw_paths: Iterable[str],
    *,
    scope: str = "tree",
    context_prefix: str = "",
) -> Tuple[Set[str], List[Violation]]:
    """Detect distinct raw Git paths that collide under case/Unicode-NFC/slash normalization."""
    groups: Dict[str, List[str]] = {}
    for p in sorted(set(raw_paths)):
        ckey = canonical_collision_key(p)
        groups.setdefault(ckey, []).append(p)

    colliding: Set[str] = set()
    violations: List[Violation] = []
    for _ckey, members in sorted(groups.items()):
        if len(members) > 1:
            colliding.update(members)
            joined = ", ".join(repr(m) for m in members)
            for m in members:
                violations.append(
                    Violation(
                        rule="path_normalization_collision",
                        path=m,
                        detail=f"{context_prefix}Distinct Git paths collide under normalization: {joined}",
                        scope=scope,
                    )
                )
    return colliding, violations


def load_manifest(manifest_path: Path) -> Tuple[Set[str], List[Violation]]:
    """Load exact-literal newline-delimited extraction allowlist manifest.

    Preserves exact literal paths (no silent normalization); rejects invalid,
    duplicate, colliding, or prohibited manifest entries.
    """
    if not manifest_path.is_file():
        raise RuntimeError(f"Extraction manifest file does not exist: {manifest_path}")
    allowed: Set[str] = set()
    violations: List[Violation] = []
    seen_exact: Set[str] = set()

    for raw_line in manifest_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.rstrip("\r\n")
        if not line.strip() or line.lstrip().startswith("#"):
            continue

        if line in seen_exact:
            violations.append(
                Violation(
                    rule="duplicate_manifest_entry",
                    path=line,
                    detail="Manifest contains duplicate exact path entry",
                    scope="manifest",
                )
            )
            continue
        seen_exact.add(line)

        raw_vs = validate_raw_git_path(line, scope="manifest")
        if raw_vs:
            violations.extend(raw_vs)
            continue

        path_vs = check_path(line, is_diff_or_commit=True, strict_no_legacy_enc=True, scope_override="manifest")
        if path_vs:
            for v in path_vs:
                violations.append(
                    Violation(
                        rule=f"manifest_contains_prohibited_path:{v.rule}",
                        path=line,
                        detail=f"Manifest lists prohibited path: {v.detail}",
                        scope="manifest",
                    )
                )
            continue

        allowed.add(line)

    colliding, coll_vs = detect_path_collisions(allowed, scope="manifest")
    if coll_vs:
        violations.extend(coll_vs)
        allowed -= colliding

    return allowed, violations


def check_path(
    raw_path: str,
    *,
    is_diff_or_commit: bool = False,
    strict_no_legacy_enc: bool = False,
    scope_override: Optional[str] = None,
) -> List[Violation]:
    """Evaluate all path-level denylist rules against one exact raw path.

    Always executed BEFORE reading any Git blob or diff content. Checks both
    exact path and canonicalized form so backslashes/case/Unicode cannot evade
    denylist rules, while frozen legacy allowlist matches ONLY exact raw paths.
    """
    scope = scope_override or ("diff" if is_diff_or_commit else "tree")
    violations: List[Violation] = []

    # Check raw path ambiguity first (backslashes, ./, .., leading/trailing spaces/slashes, control chars).
    violations.extend(validate_raw_git_path(raw_path, scope=scope))

    # Canonical slash/NFC lowercase view solely for denylist matching (prevents evasion).
    canon = canonical_collision_key(raw_path)
    basename = posixpath.basename(canon)

    allow_legacy = (not is_diff_or_commit) and (not strict_no_legacy_enc)

    # 1. Heldout harness / sealed heldout paths (ZERO exceptions anywhere).
    if (
        canon.startswith("mcp_harness/heldout/")
        or canon == "mcp_harness/heldout"
        or RE_HELDOUT_PATH.search(canon)
    ):
        violations.append(
            Violation(
                rule="forbidden_heldout_path",
                path=raw_path,
                detail="Sealed heldout path is strictly prohibited in public tree/history",
                scope=scope,
            )
        )

    # 2. Hidden evaluation directory.
    if canon.startswith("eval/hidden/") or canon == "eval/hidden":
        if not (allow_legacy and raw_path in FROZEN_LEGACY_ENC_FILES):
            violations.append(
                Violation(
                    rule="forbidden_eval_hidden_path",
                    path=raw_path,
                    detail="New, plaintext, or modified eval/hidden path is prohibited",
                    scope=scope,
                )
            )

    # 3. Encrypted blobs (*.enc).
    if canon.endswith(".enc"):
        if not (allow_legacy and raw_path in FROZEN_LEGACY_ENC_FILES):
            violations.append(
                Violation(
                    rule="forbidden_encrypted_blob",
                    path=raw_path,
                    detail="Encrypted (*.enc) file outside frozen baseline is prohibited",
                    scope=scope,
                )
            )

    # 4. H6 sealed references.
    if RE_H6_PATH.search(canon):
        legacy_h6_ok = allow_legacy and (
            raw_path in FROZEN_LEGACY_ENC_FILES or raw_path in FROZEN_LEGACY_H6_METADATA
        )
        if not legacy_h6_ok:
            violations.append(
                Violation(
                    rule="forbidden_h6_path",
                    path=raw_path,
                    detail="New or modified H6 sealed path is prohibited",
                    scope=scope,
                )
            )

    # 5. Secret, key, dotenv, credential, and seed paths.
    if basename == ".env" or basename.startswith(".env."):
        violations.append(
            Violation(
                rule="forbidden_dotenv_file",
                path=raw_path,
                detail="Environment secret file (.env*) is prohibited",
                scope=scope,
            )
        )
    if RE_SECRET_KEY_PATH.search(canon):
        violations.append(
            Violation(
                rule="forbidden_key_or_secret_path",
                path=raw_path,
                detail="Key, credential, kubeconfig, or secret path is prohibited",
                scope=scope,
            )
        )
    if RE_SEED_PATH.search(canon):
        violations.append(
            Violation(
                rule="forbidden_seed_path",
                path=raw_path,
                detail="Sealed seed file/directory is prohibited",
                scope=scope,
            )
        )

    # 6. Local workspace / generated / run directories.
    for prefix in FORBIDDEN_TOP_DIRS:
        if canon.startswith(prefix):
            if prefix == "runs/" and allow_legacy and raw_path in FROZEN_LEGACY_RUNS_FILES:
                continue
            violations.append(
                Violation(
                    rule="forbidden_workspace_dir",
                    path=raw_path,
                    detail=f"Generated/local directory {prefix!r} must not be tracked or committed",
                    scope=scope,
                )
            )
            break

    # 7. Weight, archive, key, and binary extensions.
    for ext in FORBIDDEN_EXTENSIONS:
        if canon.endswith(ext) or canon.endswith(".tar.gz"):
            violations.append(
                Violation(
                    rule="forbidden_extension",
                    path=raw_path,
                    detail=f"Disallowed binary/weight/key/seed extension ({ext})",
                    scope=scope,
                )
            )
            break

    return violations


def _run_git(
    repo: Path,
    args: Sequence[str],
    *,
    check: bool = True,
    input_text: Optional[str] = None,
) -> subprocess.CompletedProcess[str]:
    """Run git with `-c core.quotePath=false` so paths are emitted verbatim."""
    proc = subprocess.run(
        ["git", "-c", "core.quotePath=false", "-C", str(repo), *args],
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

    Isolated as a single helper so callers ONLY invoke it AFTER exact path
    validation, collision detection, denylist, manifest, mode, and size checks
    pass (and tests can assert it is never called for prohibited paths).
    """
    proc = subprocess.run(
        ["git", "-c", "core.quotePath=false", "-C", str(repo), "cat-file", "blob", oid],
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
    unique = sorted({o for o in oids if o and set(o) != {"0"}})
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


def list_staged_entries(repo: Path) -> Tuple[Dict[str, GitEntry], List[Violation]]:
    """Return every entry in the Git index keyed by its EXACT raw Git path (`ls-files --stage -z`)."""
    raw = _run_git(repo, ["ls-files", "--stage", "-z"]).stdout
    entries: Dict[str, GitEntry] = {}
    violations: List[Violation] = []
    for rec in raw.split("\0"):
        if not rec:
            continue
        meta, raw_path = rec.split("\t", 1)
        mode, oid, stage = meta.split()
        if stage != "0":
            violations.append(
                Violation(
                    rule="unmerged_index_entry",
                    path=raw_path,
                    detail=f"Unmerged Git index stage {stage} for path {raw_path!r}",
                    scope="staged",
                )
            )
            continue
        if raw_path in entries:
            violations.append(
                Violation(
                    rule="duplicate_index_entry",
                    path=raw_path,
                    detail=f"Duplicate exact Git index entry for path {raw_path!r}",
                    scope="staged",
                )
            )
            continue
        entries[raw_path] = GitEntry(mode=mode, oid=oid, path=raw_path)
    return entries, violations


def list_tree_entries(repo: Path, tree_ref: str) -> Tuple[Dict[str, GitEntry], List[Violation]]:
    """Return every entry in a Git tree keyed by its EXACT raw Git path (`ls-tree -r -z`)."""
    raw = _run_git(repo, ["ls-tree", "-r", "-z", tree_ref]).stdout
    entries: Dict[str, GitEntry] = {}
    violations: List[Violation] = []
    for rec in raw.split("\0"):
        if not rec:
            continue
        meta, raw_path = rec.split("\t", 1)
        mode, _obj_type, oid = meta.split()
        if raw_path in entries:
            violations.append(
                Violation(
                    rule="duplicate_tree_entry",
                    path=raw_path,
                    detail=f"Duplicate exact Git tree entry for {raw_path!r} in {tree_ref}",
                    scope="tree",
                )
            )
            continue
        entries[raw_path] = GitEntry(mode=mode, oid=oid, path=raw_path)
    return entries, violations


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

    MUST ONLY be called AFTER exact path validation, collision checks, denylist,
    and manifest checks have already passed!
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
    rel_paths: List[Tuple[str, Path]] = []
    for dirpath, dirnames, filenames in os.walk(target_dir):
        dirnames[:] = sorted(d for d in dirnames if d != ".git")
        for fname in sorted(filenames):
            full = Path(dirpath) / fname
            rel = full.relative_to(target_dir).as_posix()
            rel_paths.append((rel, full))

    colliding, coll_vs = detect_path_collisions((p for p, _ in rel_paths), scope="tree")
    violations.extend(coll_vs)

    for rel, full in rel_paths:
        if rel in colliding:
            continue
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
    return len(rel_paths), violations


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
    """Validate every staged Git index entry preserving exact raw Git path identity."""
    staged, index_vs = list_staged_entries(repo)
    reference = base_entries if base_entries is not None else head_entries
    violations: List[Violation] = list(index_vs)

    # Detect normalization collisions across all staged exact raw Git paths BEFORE reading blobs.
    colliding_staged, coll_vs = detect_path_collisions(staged.keys(), scope="staged")
    violations.extend(coll_vs)

    # Also detect collisions between staged paths and base/reference paths (e.g. Docs/Plan.md vs docs/plan.md).
    if reference is not None:
        ref_union_colliding, ref_coll_vs = detect_path_collisions(
            set(staged.keys()) | set(reference.keys()),
            scope="staged",
        )
        colliding_staged |= ref_union_colliding
        violations.extend(ref_coll_vs)

    # 1. Path & exact-literal manifest checks FIRST (zero blob reads for prohibited/colliding/unapproved paths).
    permitted_entries: List[Tuple[GitEntry, bool]] = []
    for raw_path in sorted(staged.keys()):
        if raw_path in colliding_staged:
            continue
        entry = staged[raw_path]
        changed_from_ref = reference is not None and reference.get(raw_path) != entry

        path_vs = check_path(
            raw_path,
            is_diff_or_commit=changed_from_ref,
            strict_no_legacy_enc=strict_no_legacy_enc or changed_from_ref,
            scope_override="staged" if changed_from_ref else "tree",
        )
        if path_vs:
            violations.extend(path_vs)
            continue

        if manifest is not None and changed_from_ref and raw_path not in manifest:
            violations.append(
                Violation(
                    rule="path_outside_manifest",
                    path=raw_path,
                    detail="Staged change does not match any exact literal path in the approved manifest",
                    scope="staged",
                )
            )
            continue

        permitted_entries.append((entry, changed_from_ref))

    # Catch deletions outside manifest when reference is provided.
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
    """Parse `git diff-tree -r -m --root --raw -z <sha>` output preserving exact raw Git paths."""
    tokens = raw_output.split("\0")
    results: List[Tuple[str, str, str, str, str, str]] = []
    i = 0
    while i < len(tokens):
        tok = tokens[i]
        if not tok or not tok.startswith(":"):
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
            results.append((old_mode, new_mode, old_oid, new_oid, status, new_path))
            i += 3
        else:
            if i + 1 >= len(tokens):
                break
            path = tokens[i + 1]
            results.append((old_mode, new_mode, old_oid, new_oid, status, path))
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

    Preserves exact raw Git path identity, detects normalization collisions inside
    every commit tree, rejects prohibited/unapproved paths BEFORE reading any blob,
    and checks Git mode, actual Git blob size, and full blob content across both
    regular and merge commits.
    """
    revs_out = _run_git(repo, ["rev-list", commit_range]).stdout
    commits = [c.strip() for c in revs_out.splitlines() if c.strip()]
    violations: List[Violation] = []

    permitted_commit_entries: List[Tuple[str, GitEntry]] = []

    for sha in commits:
        # Check full commit tree for exact-path duplicates & normalization collisions BEFORE reading blobs.
        tree_entries, tree_vs = list_tree_entries(repo, sha)
        for tv in tree_vs:
            violations.append(
                Violation(
                    rule=tv.rule,
                    path=tv.path,
                    detail=f"[commit {sha[:8]}] {tv.detail}",
                    scope="commit",
                )
            )
        colliding_in_commit, coll_vs = detect_path_collisions(
            tree_entries.keys(),
            scope="commit",
            context_prefix=f"[commit {sha[:8]}] ",
        )
        violations.extend(coll_vs)

        raw_out = _run_git(
            repo,
            ["diff-tree", "--no-commit-id", "-r", "-m", "--root", "--raw", "-z", sha],
        ).stdout
        seen_in_commit: Set[Tuple[str, str, str, str]] = set()
        for _old_mode, new_mode, _old_oid, new_oid, status, raw_path in _parse_diff_tree_raw(raw_out):
            dedup_key = (status, new_mode, new_oid, raw_path)
            if dedup_key in seen_in_commit:
                continue
            seen_in_commit.add(dedup_key)

            if raw_path in colliding_in_commit:
                continue

            # 1. Path ambiguity & denylist FIRST — never touch the blob if prohibited!
            path_vs = check_path(
                raw_path,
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

            # 2. Exact-literal manifest check BEFORE reading any blob!
            if manifest is not None and raw_path not in manifest:
                violations.append(
                    Violation(
                        rule="path_outside_manifest",
                        path=raw_path,
                        detail=f"[commit {sha[:8]}] Path does not match any exact literal path in manifest",
                        scope="commit",
                    )
                )
                continue

            if status == "D" or new_mode == "000000" or set(new_oid) == {"0"}:
                continue

            entry = GitEntry(mode=new_mode, oid=new_oid, path=raw_path)
            if base_entries is not None and base_entries.get(raw_path) == entry:
                continue

            permitted_commit_entries.append((sha, entry))

    size_map = batch_git_object_sizes(repo, (e.oid for _, e in permitted_commit_entries))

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
    for raw_p in sorted(set(protected_paths)):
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


def extract_from_commit(
    repo: Path,
    source_ref: str,
    manifest_paths: Set[str],
    *,
    base_entries: Optional[Mapping[str, GitEntry]],
    staged_entries: Mapping[str, GitEntry],
    protected_paths: Set[str],
    max_blob_bytes: int,
    scanned_content_cache: Optional[Dict[Tuple[str, str], List[Violation]]] = None,
) -> Tuple[Optional[str], List[str], List[Violation]]:
    """Validate an entire manifest against a pinned source commit BEFORE running git checkout.

    Requires every manifest entry to match one permitted regular file (mode 100644
    or 100755) by its exact literal Git path at `<source_ref>^{commit}` and pass
    denylist, collision, protected-path, blob-size, and blob-content checks.
    If ANY entry fails validation, returns violations immediately WITHOUT invoking
    `git checkout`, leaving both the Git index and worktree 100% untouched.
    Only after all entries pass does it run `git --literal-pathspecs checkout`.
    """
    violations: List[Violation] = []

    if not manifest_paths:
        violations.append(
            Violation(
                rule="empty_manifest",
                path="<manifest>",
                detail="Extraction manifest contains zero paths",
                scope="manifest",
            )
        )
        return None, [], violations

    rev_proc = _run_git(repo, ["rev-parse", "--verify", f"{source_ref}^{{commit}}"], check=False)
    if rev_proc.returncode != 0:
        violations.append(
            Violation(
                rule="invalid_source_commit",
                path=source_ref,
                detail=f"Source ref {source_ref!r} does not resolve to a valid Git commit",
                scope="branch",
            )
        )
        return None, [], violations
    pinned_sha = rev_proc.stdout.strip()

    src_tree, src_tree_vs = list_tree_entries(repo, pinned_sha)
    violations.extend(src_tree_vs)

    # Check normalization collisions between manifest paths and existing staged/base paths.
    existing_union = set(staged_entries.keys())
    if base_entries is not None:
        existing_union |= set(base_entries.keys())
    colliding_dest, dest_coll_vs = detect_path_collisions(
        existing_union | set(manifest_paths),
        scope="extract",
        context_prefix=f"[extract {pinned_sha[:8]}] ",
    )
    violations.extend(dest_coll_vs)

    # Check normalization collisions inside the source tree for any manifest path.
    colliding_src, src_coll_vs = detect_path_collisions(
        src_tree.keys(),
        scope="extract",
        context_prefix=f"[source {pinned_sha[:8]}] ",
    )
    for v in src_coll_vs:
        if v.path in manifest_paths:
            violations.append(v)

    # Pre-build O(N) exact + case/Unicode-folded ancestor/descendant index maps for destination index
    # so file<->directory conflicts are rejected BEFORE any `git checkout` runs.
    dest_index_by_canon: Dict[str, List[str]] = {}
    dest_ancestors_to_descendants: Dict[str, List[str]] = {}
    for tracked_path in sorted(staged_entries.keys()):
        dest_index_by_canon.setdefault(canonical_collision_key(tracked_path), []).append(tracked_path)
        t_parts = tracked_path.split("/")
        for k in range(1, len(t_parts)):
            anc_canon = canonical_collision_key("/".join(t_parts[:k]))
            dest_ancestors_to_descendants.setdefault(anc_canon, []).append(tracked_path)

    matched_entries: List[GitEntry] = []
    for raw_path in sorted(manifest_paths):
        if raw_path in colliding_dest or raw_path in colliding_src:
            continue

        # Re-check denylist explicitly before any lookup/blob read.
        path_vs = check_path(
            raw_path,
            is_diff_or_commit=True,
            strict_no_legacy_enc=True,
            scope_override="extract",
        )
        if path_vs:
            violations.extend(path_vs)
            continue

        src_entry = src_tree.get(raw_path)
        if src_entry is None:
            violations.append(
                Violation(
                    rule="manifest_path_not_in_source_tree",
                    path=raw_path,
                    detail=(
                        f"Exact literal path does not match a leaf file in source commit "
                        f"{pinned_sha[:8]} (directories, globs/pathspecs, and missing paths are rejected)"
                    ),
                    scope="extract",
                )
            )
            continue

        if src_entry.mode not in ALLOWED_REGULAR_MODES:
            violations.append(
                Violation(
                    rule="disallowed_git_mode",
                    path=raw_path,
                    detail=(
                        f"Source entry at {pinned_sha[:8]} has mode {src_entry.mode}; "
                        "only regular files (100644/100755) may be extracted"
                    ),
                    scope="extract",
                )
            )
            continue

        # File/directory conflict preflight against destination index & worktree (exact + case-folded).
        has_fd_conflict = False
        p_parts = raw_path.split("/")
        for k in range(1, len(p_parts)):
            anc = "/".join(p_parts[:k])
            anc_canon = canonical_collision_key(anc)
            if anc_canon in dest_index_by_canon:
                violations.append(
                    Violation(
                        rule="file_directory_conflict",
                        path=raw_path,
                        detail=(
                            f"Manifest path {raw_path!r} conflicts with tracked ancestor file "
                            f"{dest_index_by_canon[anc_canon][:3]!r} in destination index"
                        ),
                        scope="extract",
                    )
                )
                has_fd_conflict = True
            wt_anc = repo / anc
            if os.path.lexists(wt_anc) and (os.path.islink(wt_anc) or not wt_anc.is_dir()):
                violations.append(
                    Violation(
                        rule="file_directory_conflict",
                        path=raw_path,
                        detail=(
                            f"Manifest path {raw_path!r} conflicts with non-directory ancestor "
                            f"{anc!r} in destination worktree"
                        ),
                        scope="extract",
                    )
                )
                has_fd_conflict = True

        p_canon = canonical_collision_key(raw_path)
        if p_canon in dest_ancestors_to_descendants:
            violations.append(
                Violation(
                    rule="file_directory_conflict",
                    path=raw_path,
                    detail=(
                        f"Manifest path {raw_path!r} conflicts with tracked descendant(s) "
                        f"{dest_ancestors_to_descendants[p_canon][:3]!r} in destination index"
                    ),
                    scope="extract",
                )
            )
            has_fd_conflict = True
        wt_p = repo / raw_path
        if os.path.lexists(wt_p) and not os.path.islink(wt_p) and wt_p.is_dir():
            violations.append(
                Violation(
                    rule="file_directory_conflict",
                    path=raw_path,
                    detail=(
                        f"Manifest path {raw_path!r} conflicts with existing directory "
                        f"{raw_path!r} in destination worktree"
                    ),
                    scope="extract",
                )
            )
            has_fd_conflict = True

        if has_fd_conflict:
            continue

        if raw_path in protected_paths:
            if base_entries is None or base_entries.get(raw_path) != src_entry:
                violations.append(
                    Violation(
                        rule="protected_blob_mismatch",
                        path=raw_path,
                        detail=(
                            f"Manifest attempts to extract protected path {raw_path!r} "
                            f"whose blob at {pinned_sha[:8]} differs from immutable base"
                        ),
                        scope="extract",
                    )
                )
                continue

        matched_entries.append(src_entry)

    # Validate actual Git blob object sizes & content of all matched permitted entries BEFORE checkout.
    size_map = batch_git_object_sizes(repo, (e.oid for e in matched_entries))
    for entry in matched_entries:
        violations.extend(
            _validate_git_entry_object(
                repo,
                entry,
                size_map,
                max_blob_bytes=max_blob_bytes,
                scan_content=True,
                scope="extract",
                context_prefix=f"[extract {pinned_sha[:8]}] ",
                scanned_content_cache=scanned_content_cache,
            )
        )

    # Atomic abort: if ANY entry failed, NEVER invoke git checkout!
    if violations:
        return pinned_sha, [], violations

    # Every manifest entry is a verified permitted regular file at pinned_sha.
    # Extract using `git --literal-pathspecs checkout <pinned_sha> -- <paths>` so
    # filenames with spaces or metacharacters are never interpreted as pathspecs.
    ordered_paths = [e.path for e in matched_entries]
    chunk_size = 200
    for start in range(0, len(ordered_paths), chunk_size):
        chunk = ordered_paths[start : start + chunk_size]
        proc = subprocess.run(
            [
                "git",
                "--literal-pathspecs",
                "-c",
                "core.quotePath=false",
                "-C",
                str(repo),
                "checkout",
                pinned_sha,
                "--",
                *chunk,
            ],
            capture_output=True,
            text=True,
            check=False,
        )
        if proc.returncode != 0:
            raise RuntimeError(
                f"git --literal-pathspecs checkout {pinned_sha} failed (rc={proc.returncode}): "
                f"{proc.stderr.strip()}"
            )

    return pinned_sha, ordered_paths, []


def build_arg_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        description=(
            "Offline Git-object public-tree and extraction history safety verifier. "
            "Preserves exact Git path identity and exits non-zero on any sealed/heldout/"
            "encrypted/key/seed/weight path, path collision, oversized Git blob, forbidden "
            "content in any reachable/staged blob, unapproved manifest path, or protected "
            "blob-ID mismatch."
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
            "Path to approved extraction manifest file (one exact literal Git path per line). "
            "When supplied, fails closed on any staged or commit-range path outside the manifest."
        ),
    )
    p.add_argument(
        "--extract-from",
        type=str,
        default=None,
        help=(
            "Pinned source commit SHA/ref for safe extraction (requires --manifest). "
            "Validates EVERY manifest entry against source commit tree metadata as a permitted "
            "regular file BEFORE invoking `git --literal-pathspecs checkout`; aborts without "
            "modifying the index or worktree if any entry fails."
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
        help="Additional exact relative path whose immutable Git blob ID must match --base (repeatable)",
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
    extracted_files: List[str] = []

    try:
        if args.extract_from is not None:
            if args.target_dir is not None:
                raise RuntimeError("--extract-from cannot be combined with --dir")
            if args.manifest is None:
                raise RuntimeError("--extract-from requires --manifest <path>")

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
                head_entries, head_tree_vs = list_tree_entries(repo, "HEAD")
                violations.extend(head_tree_vs)
                _, head_coll_vs = detect_path_collisions(head_entries.keys(), scope="head")
                violations.extend(head_coll_vs)

            base_entries: Optional[Dict[str, GitEntry]] = None
            if effective_base is not None:
                base_entries, base_tree_vs = list_tree_entries(repo, effective_base)
                violations.extend(base_tree_vs)

            if args.require_ancestor:
                anc_v = check_required_ancestor(repo, args.require_ancestor)
                if anc_v is not None:
                    violations.append(anc_v)

            content_cache: Dict[Tuple[str, str], List[Violation]] = {}

            explicit_protected: Set[str] = set(args.protect_path)
            if args.protect_pr7_pr8:
                explicit_protected.update(PROTECTED_PR7_PR8_PATHS)
            all_protected: Set[str] = set(explicit_protected)
            if base_entries is not None and not args.strict_no_legacy_enc:
                for p in (*FROZEN_LEGACY_ENC_FILES, *FROZEN_LEGACY_H6_METADATA, *FROZEN_LEGACY_RUNS_FILES):
                    if p in base_entries:
                        all_protected.add(p)

            if args.extract_from is not None:
                # Abort before checkout if manifest itself or branch ancestry already failed!
                pre_staged, pre_idx_vs = list_staged_entries(repo)
                violations.extend(pre_idx_vs)
                if not violations:
                    assert manifest_paths is not None
                    _pinned_sha, extracted_files, extract_vs = extract_from_commit(
                        repo,
                        args.extract_from,
                        manifest_paths,
                        base_entries=base_entries,
                        staged_entries=pre_staged,
                        protected_paths=all_protected,
                        max_blob_bytes=args.max_blob_bytes,
                        scanned_content_cache=content_cache,
                    )
                    violations.extend(extract_vs)

            scanned_files, staged_violations, staged_entries = scan_staged_index(
                repo,
                base_entries=base_entries,
                head_entries=head_entries,
                manifest=manifest_paths,
                max_blob_bytes=args.max_blob_bytes,
                strict_no_legacy_enc=args.strict_no_legacy_enc,
                scan_staged_content=args.scan_staged_diff or (args.base is not None) or (args.extract_from is not None),
                scanned_content_cache=content_cache,
            )
            violations.extend(staged_violations)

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
        "extracted_files": extracted_files,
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
        extra = f", extracted_files={len(extracted_files)}" if args.extract_from is not None else ""
        print(
            f"[verify_public_tree] {status}: scanned_files={scanned_files}, "
            f"scanned_commits={scanned_commits}{extra}, violations={len(unique_violations)}"
        )
        for v in unique_violations:
            print(f"  - [{v.scope}] {v.rule}: {v.path} ({v.detail})")

    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
