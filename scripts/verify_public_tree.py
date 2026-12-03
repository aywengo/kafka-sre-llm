#!/usr/bin/env python3
"""Deterministic, offline public-tree & extraction safety guard.

Scans tracked + staged git files (or a target directory) and optional git
commit ranges / diffs, failing closed (non-zero exit) if ANY denylisted sealed
evaluation path, heldout harness path, encrypted blob, secret/key/seed file,
local workspace/weight blob, oversized artifact, or forbidden diff content is
present.

Designed as the mandatory pre-commit / pre-push verification gate for post-M8
clean extraction onto `origin/main` (preserving PR #7 and PR #8).
"""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, Iterable, List, Optional, Sequence, Set, Tuple

DEFAULT_MAX_BLOB_BYTES = 5 * 1024 * 1024  # 5 MiB

# Frozen legacy M4/M6 encrypted evaluation files already tracked on origin/main (b018d38).
# Allowed ONLY as unmodified baseline files in a tree scan; NEVER allowed to be added or
# modified in new commits/diffs, and disallowed completely under --strict-no-legacy-enc.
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

# Forbidden literal patterns in added diff lines.
FORBIDDEN_DIFF_CONTENT_PATTERNS: Tuple[Tuple[str, re.Pattern[str]], ...] = (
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
    scope: str = "tree"  # "tree", "commit", "diff", "content", "branch"


def normalize_rel_path(path: str) -> str:
    norm = path.replace("\\", "/").strip()
    while norm.startswith("./"):
        norm = norm[2:]
    return norm


def check_path(
    rel_path: str,
    *,
    is_diff_or_commit: bool = False,
    strict_no_legacy_enc: bool = False,
) -> List[Violation]:
    """Evaluate all path-level denylist rules against one normalized POSIX relative path."""
    p = normalize_rel_path(rel_path)
    scope = "diff" if is_diff_or_commit else "tree"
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


def check_file_size(
    root: Path,
    rel_path: str,
    max_blob_bytes: int,
    *,
    scope: str = "tree",
) -> Optional[Violation]:
    full = root / rel_path
    if not full.is_file():
        return None
    size = full.stat().st_size
    if size > max_blob_bytes:
        return Violation(
            rule="blob_exceeds_max_bytes",
            path=normalize_rel_path(rel_path),
            detail=f"File size {size} bytes exceeds limit {max_blob_bytes} bytes",
            scope=scope,
        )
    return None


def _run_git(repo: Path, args: Sequence[str], *, check: bool = True) -> subprocess.CompletedProcess[str]:
    proc = subprocess.run(
        ["git", "-C", str(repo), *args],
        capture_output=True,
        text=True,
        check=False,
    )
    if check and proc.returncode != 0:
        raise RuntimeError(f"git {' '.join(args)} failed (rc={proc.returncode}): {proc.stderr.strip()}")
    return proc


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
            violations.extend(
                check_path(rel, is_diff_or_commit=False, strict_no_legacy_enc=strict_no_legacy_enc)
            )
            size_v = check_file_size(target_dir, rel, max_blob_bytes, scope="tree")
            if size_v is not None:
                violations.append(size_v)
    return scanned, violations


def scan_git_tree(
    repo: Path,
    *,
    max_blob_bytes: int = DEFAULT_MAX_BLOB_BYTES,
    strict_no_legacy_enc: bool = False,
) -> Tuple[int, List[Violation]]:
    """Scan all git-tracked and staged files in repo."""
    tracked_raw = _run_git(repo, ["ls-files", "-z"]).stdout
    staged_raw = _run_git(repo, ["diff", "--cached", "--name-only", "--diff-filter=ACMR", "-z"]).stdout

    paths: Set[str] = set()
    for blob in (tracked_raw, staged_raw):
        for entry in blob.split("\0"):
            if entry:
                paths.add(normalize_rel_path(entry))

    violations: List[Violation] = []
    for p in sorted(paths):
        violations.extend(
            check_path(p, is_diff_or_commit=False, strict_no_legacy_enc=strict_no_legacy_enc)
        )
        size_v = check_file_size(repo, p, max_blob_bytes, scope="tree")
        if size_v is not None:
            violations.append(size_v)
    return len(paths), violations


def scan_diff_content(
    diff_text: str,
    *,
    scope: str = "content",
) -> List[Violation]:
    """Scan added lines in a unified git diff for forbidden secret/home-path literals."""
    violations: List[Violation] = []
    current_file = "<unknown>"
    for line in diff_text.splitlines():
        if line.startswith("+++ b/"):
            current_file = normalize_rel_path(line[6:])
            continue
        if not line.startswith("+") or line.startswith("+++"):
            continue
        added = line[1:]
        for rule_name, pattern in FORBIDDEN_DIFF_CONTENT_PATTERNS:
            if pattern.search(added):
                violations.append(
                    Violation(
                        rule=f"forbidden_diff_content:{rule_name}",
                        path=current_file,
                        detail=f"Added line matches forbidden content pattern {rule_name!r}",
                        scope=scope,
                    )
                )
    return violations


def scan_git_commit_range(
    repo: Path,
    commit_range: str,
    *,
    protect_pr7_pr8: bool = False,
) -> Tuple[int, List[Violation]]:
    """Check EVERY commit in commit_range (not just net diff) + added diff content."""
    revs_out = _run_git(repo, ["rev-list", commit_range]).stdout
    commits = [c.strip() for c in revs_out.splitlines() if c.strip()]
    violations: List[Violation] = []

    for sha in commits:
        names_out = _run_git(
            repo,
            ["diff-tree", "--no-commit-id", "--name-only", "-r", "--root", "-z", sha],
        ).stdout
        for raw_path in names_out.split("\0"):
            if not raw_path:
                continue
            p = normalize_rel_path(raw_path)
            for v in check_path(p, is_diff_or_commit=True, strict_no_legacy_enc=True):
                violations.append(
                    Violation(
                        rule=v.rule,
                        path=v.path,
                        detail=f"[commit {sha[:8]}] {v.detail}",
                        scope="commit",
                    )
                )

    # Net diff check + added-line content scan
    net_diff_names = _run_git(repo, ["diff", "--name-status", commit_range]).stdout
    for line in net_diff_names.splitlines():
        if not line.strip():
            continue
        parts = line.split("\t")
        status = parts[0]
        changed_paths = [normalize_rel_path(x) for x in parts[1:]]
        if protect_pr7_pr8:
            for cp in changed_paths:
                if cp in PROTECTED_PR7_PR8_PATHS:
                    violations.append(
                        Violation(
                            rule="protected_pr7_pr8_modified",
                            path=cp,
                            detail=f"Protected PR #7/#8 file touched ({status}) in {commit_range}",
                            scope="diff",
                        )
                    )

    diff_text = _run_git(repo, ["diff", "--unified=0", commit_range]).stdout
    violations.extend(scan_diff_content(diff_text, scope="content"))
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


def check_protected_pr7_pr8_present(repo: Path) -> List[Violation]:
    violations: List[Violation] = []
    tracked = set(
        normalize_rel_path(p)
        for p in _run_git(repo, ["ls-files", "-z"]).stdout.split("\0")
        if p
    )
    for req in sorted(PROTECTED_PR7_PR8_PATHS):
        if req not in tracked:
            violations.append(
                Violation(
                    rule="protected_pr7_pr8_missing",
                    path=req,
                    detail="Protected PR #7/#8 file is missing from tracked git tree",
                    scope="tree",
                )
            )
    return violations


def build_arg_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        description=(
            "Offline public-tree and git-history safety verifier. Exits non-zero if any "
            "sealed/heldout/encrypted/key/seed/weight path or forbidden diff content is found."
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
        help="Base git ref (checks commit range <base>..HEAD and staged diff)",
    )
    p.add_argument(
        "--commit-range",
        type=str,
        default=None,
        help="Explicit git commit range to scan commit-by-commit (e.g. origin/main..HEAD)",
    )
    p.add_argument(
        "--require-ancestor",
        type=str,
        default=None,
        help="Fail if HEAD does not have this ref/SHA as an ancestor (e.g. origin/main or b018d38)",
    )
    p.add_argument(
        "--protect-pr7-pr8",
        action="store_true",
        help="Verify all PR #7 (GOAL.md) and PR #8 (M9 verifier/collectors) files are present and untouched in diff",
    )
    p.add_argument(
        "--scan-staged-diff",
        action="store_true",
        help="Also scan staged git diff lines for forbidden secret/home-path literals",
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
        help=f"Maximum allowed file size in bytes (default: {DEFAULT_MAX_BLOB_BYTES})",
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
        if args.target_dir is not None:
            scanned_files, dir_violations = scan_directory(
                args.target_dir,
                max_blob_bytes=args.max_blob_bytes,
                strict_no_legacy_enc=args.strict_no_legacy_enc,
            )
            violations.extend(dir_violations)
        else:
            repo = args.repo
            scanned_files, tree_violations = scan_git_tree(
                repo,
                max_blob_bytes=args.max_blob_bytes,
                strict_no_legacy_enc=args.strict_no_legacy_enc,
            )
            violations.extend(tree_violations)

            if args.require_ancestor:
                anc_v = check_required_ancestor(repo, args.require_ancestor)
                if anc_v is not None:
                    violations.append(anc_v)

            if args.protect_pr7_pr8:
                violations.extend(check_protected_pr7_pr8_present(repo))

            commit_range = args.commit_range
            if commit_range is None and args.base is not None:
                commit_range = f"{args.base}..HEAD"

            if commit_range is not None:
                scanned_commits, range_violations = scan_git_commit_range(
                    repo,
                    commit_range,
                    protect_pr7_pr8=args.protect_pr7_pr8,
                )
                violations.extend(range_violations)

            if args.scan_staged_diff or args.base is not None:
                staged_diff = _run_git(repo, ["diff", "--cached", "--unified=0"]).stdout
                if staged_diff:
                    violations.extend(scan_diff_content(staged_diff, scope="staged_content"))
                staged_names = _run_git(
                    repo, ["diff", "--cached", "--name-only", "--diff-filter=ACMR", "-z"]
                ).stdout
                for raw_p in staged_names.split("\0"):
                    if not raw_p:
                        continue
                    violations.extend(
                        check_path(raw_p, is_diff_or_commit=True, strict_no_legacy_enc=True)
                    )
    except RuntimeError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2

    # Deduplicate while preserving deterministic order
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
