"""Offline unit tests for scripts/verify_public_tree.py.

Uses temporary synthetic git repositories and directories to verify:
- Path-first rejection WITHOUT reading prohibited Git blobs (spied via mock).
- Full reachable commit-history scanning (intermediate add-then-delete paths
  and add-then-delete secrets/tokens in permitted paths).
- Merge commit scanning (oversized Git blobs and prohibited paths introduced
  through a merged side branch).
- Git-object size validation via `git cat-file --batch-check` (even when the
  working tree file is modified/shrunk after staging).
- Immutable Git blob-ID protection on BOTH staged index and HEAD.
- `--manifest` allowlist enforcement on staged and committed paths.
- Unsafe symlink rejection.
"""

from __future__ import annotations

import io
import json
import subprocess
import sys
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import verify_public_tree as V  # noqa: E402


def _git(repo: Path, *args: str) -> str:
    proc = subprocess.run(
        ["git", "-C", str(repo), *args],
        capture_output=True,
        text=True,
        check=True,
    )
    return proc.stdout.strip()


def _init_temp_git_repo(root: Path) -> None:
    _git(root, "init")
    _git(root, "config", "user.email", "test@example.com")
    _git(root, "config", "user.name", "Test User")
    (root / "README.md").write_text("# clean repo\n", encoding="utf-8")
    (root / "scripts").mkdir()
    (root / "scripts" / "tool.py").write_text("print('ok')\n", encoding="utf-8")
    _git(root, "add", ".")
    _git(root, "commit", "-m", "initial clean commit")


class TestVerifyPublicTreePathRules(unittest.TestCase):
    def test_clean_public_paths_allowed(self) -> None:
        clean_paths = [
            "GOAL.md",
            "scripts/export_hf_bf16.py",
            "scripts/m8_eval_runner.py",
            "tests/test_export_hf_bf16.py",
            "docs/m8_clean_extraction_plan.md",
            "data/runbooks/runbooks/kafka/monitoring-key-metrics.md",
            "data/runbooks/eval/monitoring-key-metrics.jsonl",
            "kafka_sre_rag/safety_verifier.py",
        ]
        for p in clean_paths:
            self.assertEqual(V.check_path(p), [], f"False positive on clean path {p!r}")

    def test_denylisted_paths_rejected(self) -> None:
        bad_cases = [
            ("mcp_harness/heldout/case_01.yaml", "forbidden_heldout_path"),
            ("eval/m8/held_out_cases.jsonl", "forbidden_heldout_path"),
            ("eval/hidden/new_items.jsonl", "forbidden_eval_hidden_path"),
            ("eval/hidden/new_items.jsonl.enc", "forbidden_eval_hidden_path"),
            ("data/secret.enc", "forbidden_encrypted_blob"),
            ("eval/m8/h6_notes.md", "forbidden_h6_path"),
            ("configs/judge_key.txt", "forbidden_key_or_secret_path"),
            ("secrets/api_key.json", "forbidden_key_or_secret_path"),
            ("eval/m8/eval_seeds.json", "forbidden_seed_path"),
            ("cluster/kubeconfig", "forbidden_key_or_secret_path"),
            (".env", "forbidden_dotenv_file"),
            (".env.local", "forbidden_dotenv_file"),
            ("work/m8/fused/dpo_e2/config.json", "forbidden_workspace_dir"),
            ("runs/m8/results.json", "forbidden_workspace_dir"),
            ("weights/model.safetensors", "forbidden_extension"),
            ("models/foo.gguf", "forbidden_extension"),
            ("tls/server.key", "forbidden_extension"),
        ]
        for path, expected_rule in bad_cases:
            vs = V.check_path(path)
            rules = {v.rule for v in vs}
            self.assertIn(expected_rule, rules, f"Expected {expected_rule} for {path!r}, got {rules}")

    def test_legacy_enc_allowed_only_in_unmodified_tree_never_in_diff(self) -> None:
        legacy = "eval/hidden/tier_a.jsonl.enc"
        self.assertEqual(V.check_path(legacy, is_diff_or_commit=False, strict_no_legacy_enc=False), [])
        self.assertNotEqual(V.check_path(legacy, is_diff_or_commit=False, strict_no_legacy_enc=True), [])
        self.assertNotEqual(V.check_path(legacy, is_diff_or_commit=True, strict_no_legacy_enc=False), [])


class TestVerifyPublicTreeHardenedGitObjectChecks(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp = Path(self._tmp.name)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_directory_scan_catches_heldout_and_oversized_blob(self) -> None:
        d = self.tmp / "dir_scan"
        d.mkdir()
        (d / "ok.py").write_text("x = 1\n", encoding="utf-8")
        out = io.StringIO()
        with redirect_stdout(out):
            self.assertEqual(V.main(["--dir", str(d), "--json"]), 0)
        self.assertTrue(json.loads(out.getvalue())["ok"])

        (d / "mcp_harness" / "heldout").mkdir(parents=True)
        (d / "mcp_harness" / "heldout" / "s1.yaml").write_text("case: 1\n", encoding="utf-8")
        (d / "big.txt").write_bytes(b"a" * 2048)

        out2 = io.StringIO()
        with redirect_stdout(out2):
            self.assertEqual(V.main(["--dir", str(d), "--max-blob-bytes", "1024", "--json"]), 1)
        rules = {v["rule"] for v in json.loads(out2.getvalue())["violations"]}
        self.assertIn("forbidden_heldout_path", rules)
        self.assertIn("blob_exceeds_max_bytes", rules)

    def test_intermediate_add_then_delete_prohibited_path_and_secret_content_both_fail(self) -> None:
        repo = self.tmp / "git_intermediate"
        repo.mkdir()
        _init_temp_git_repo(repo)
        base_sha = _git(repo, "rev-parse", "HEAD")

        # Commit 1 adds a prohibited heldout path AND a forbidden secret in a permitted script path
        (repo / "mcp_harness" / "heldout").mkdir(parents=True)
        (repo / "mcp_harness" / "heldout" / "leak.yaml").write_text("sealed\n", encoding="utf-8")
        fake_key = "-----BEGIN RSA " + "PRIVATE KEY-----"
        (repo / "scripts" / "temp_helper.py").write_text(f"KEY = '{fake_key}'\n", encoding="utf-8")
        _git(repo, "add", ".")
        _git(repo, "commit", "-m", "intermediate commit with leak")

        # Commit 2 deletes both — net diff against base_sha is completely empty!
        (repo / "mcp_harness" / "heldout" / "leak.yaml").unlink()
        (repo / "scripts" / "temp_helper.py").unlink()
        _git(repo, "add", "-A")
        _git(repo, "commit", "-m", "clean up later")

        out = io.StringIO()
        with redirect_stdout(out):
            rc = V.main(["--repo", str(repo), "--base", base_sha, "--json"])
        self.assertEqual(rc, 1)
        rep = json.loads(out.getvalue())
        rules = {(v["scope"], v["rule"], v["path"]) for v in rep["violations"]}
        self.assertIn(("commit", "forbidden_heldout_path", "mcp_harness/heldout/leak.yaml"), rules)
        self.assertIn(("commit", "forbidden_blob_content:private_key_block", "scripts/temp_helper.py"), rules)

    def test_merge_commit_bringing_in_oversized_blob_or_prohibited_path_fails(self) -> None:
        repo = self.tmp / "git_merge"
        repo.mkdir()
        _init_temp_git_repo(repo)
        base_sha = _git(repo, "rev-parse", "HEAD")
        main_branch = _git(repo, "branch", "--show-current")

        # Side branch commits an oversized permitted blob and a prohibited path
        _git(repo, "checkout", "-b", "side-bad")
        (repo / "scripts" / "huge.txt").write_bytes(b"x" * 2048)
        (repo / "mcp_harness" / "heldout").mkdir(parents=True)
        (repo / "mcp_harness" / "heldout" / "hidden.yaml").write_text("x\n", encoding="utf-8")
        _git(repo, "add", ".")
        _git(repo, "commit", "-m", "side branch with oversized blob and heldout")

        # Advance main so merge creates a real 2-parent merge commit
        _git(repo, "checkout", main_branch)
        (repo / "scripts" / "clean.py").write_text("print(1)\n", encoding="utf-8")
        _git(repo, "add", ".")
        _git(repo, "commit", "-m", "clean advance on main")

        _git(repo, "merge", "--no-ff", "side-bad", "-m", "merge side-bad")
        # Even if a follow-up commit deletes both files, the merged commits remain reachable!
        (repo / "scripts" / "huge.txt").unlink()
        (repo / "mcp_harness" / "heldout" / "hidden.yaml").unlink()
        _git(repo, "add", "-A")
        _git(repo, "commit", "-m", "delete merged files")

        out = io.StringIO()
        with redirect_stdout(out):
            rc = V.main(["--repo", str(repo), "--base", base_sha, "--max-blob-bytes", "1024", "--json"])
        self.assertEqual(rc, 1)
        rules = {v["rule"] for v in json.loads(out.getvalue())["violations"]}
        self.assertIn("blob_exceeds_max_bytes", rules)
        self.assertIn("forbidden_heldout_path", rules)

    def test_prohibited_path_rejected_without_reading_blob_content(self) -> None:
        repo = self.tmp / "git_no_blob_read"
        repo.mkdir()
        _init_temp_git_repo(repo)
        base_sha = _git(repo, "rev-parse", "HEAD")

        (repo / "mcp_harness" / "heldout").mkdir(parents=True)
        (repo / "mcp_harness" / "heldout" / "sealed.yaml").write_text("NEVER READ THIS\n", encoding="utf-8")
        _git(repo, "add", "mcp_harness/heldout/sealed.yaml")
        sealed_oid = _git(repo, "rev-parse", ":mcp_harness/heldout/sealed.yaml")
        _git(repo, "commit", "-m", "commit sealed path")

        read_oids = []
        real_read = V.read_git_blob_bytes

        def spy_read(repo_path: Path, oid: str) -> bytes:
            read_oids.append(oid)
            return real_read(repo_path, oid)

        out = io.StringIO()
        with mock.patch.object(V, "read_git_blob_bytes", side_effect=spy_read):
            with redirect_stdout(out):
                rc = V.main(["--repo", str(repo), "--base", base_sha, "--json"])

        self.assertEqual(rc, 1)
        self.assertNotIn(sealed_oid, read_oids, "Verifier MUST NOT read blob content of a prohibited path")

    def test_staged_protected_file_modification_caught_by_immutable_blob_id(self) -> None:
        repo = self.tmp / "git_protected_blob"
        repo.mkdir()
        _init_temp_git_repo(repo)
        for rel in sorted(V.PROTECTED_PR7_PR8_PATHS):
            p = repo / rel
            p.parent.mkdir(parents=True, exist_ok=True)
            p.write_text("original immutable content\n", encoding="utf-8")
        _git(repo, "add", ".")
        _git(repo, "commit", "-m", "seed protected PR7/PR8 files")
        base_sha = _git(repo, "rev-parse", "HEAD")

        # Stage a modification to GOAL.md WITHOUT committing yet (path still exists, different blob ID!)
        (repo / "GOAL.md").write_text("tampered content\n", encoding="utf-8")
        _git(repo, "add", "GOAL.md")

        out = io.StringIO()
        with redirect_stdout(out):
            rc = V.main([
                "--repo", str(repo),
                "--base", base_sha,
                "--require-ancestor", base_sha,
                "--protect-pr7-pr8",
                "--json",
            ])
        self.assertEqual(rc, 1)
        rep = json.loads(out.getvalue())
        self.assertTrue(
            any(
                v["scope"] == "staged"
                and v["rule"] == "protected_blob_mismatch"
                and v["path"] == "GOAL.md"
                for v in rep["violations"]
            ),
            f"Expected staged protected_blob_mismatch for GOAL.md, got {rep['violations']}",
        )

    def test_manifest_allowlist_and_clean_extraction_pass_and_fail(self) -> None:
        repo = self.tmp / "git_manifest"
        repo.mkdir()
        _init_temp_git_repo(repo)
        for rel in sorted(V.PROTECTED_PR7_PR8_PATHS):
            p = repo / rel
            p.parent.mkdir(parents=True, exist_ok=True)
            p.write_text("immutable\n", encoding="utf-8")
        _git(repo, "add", ".")
        _git(repo, "commit", "-m", "base with protected files")
        base_sha = _git(repo, "rev-parse", "HEAD")

        manifest = self.tmp / "approved_manifest.txt"
        manifest.write_text("# Approved M8 files\nscripts/m8_clean.py\n", encoding="utf-8")

        # Valid staged extraction matching manifest + protected blob IDs -> PASS
        (repo / "scripts" / "m8_clean.py").write_text("print('clean')\n", encoding="utf-8")
        _git(repo, "add", "scripts/m8_clean.py")
        out_ok = io.StringIO()
        with redirect_stdout(out_ok):
            rc_ok = V.main([
                "--repo", str(repo),
                "--base", base_sha,
                "--require-ancestor", base_sha,
                "--protect-pr7-pr8",
                "--manifest", str(manifest),
                "--json",
            ])
        self.assertEqual(rc_ok, 0, msg=out_ok.getvalue())

        # Stage an extra file outside the approved manifest -> FAIL
        (repo / "scripts" / "unlisted.py").write_text("print('surprise')\n", encoding="utf-8")
        _git(repo, "add", "scripts/unlisted.py")
        out_bad = io.StringIO()
        with redirect_stdout(out_bad):
            rc_bad = V.main([
                "--repo", str(repo),
                "--base", base_sha,
                "--require-ancestor", base_sha,
                "--protect-pr7-pr8",
                "--manifest", str(manifest),
                "--json",
            ])
        self.assertEqual(rc_bad, 1)
        rep = json.loads(out_bad.getvalue())
        self.assertTrue(
            any(v["rule"] == "path_outside_manifest" and v["path"] == "scripts/unlisted.py" for v in rep["violations"])
        )

    def test_staged_git_object_size_checked_not_working_tree_size(self) -> None:
        repo = self.tmp / "git_obj_size"
        repo.mkdir()
        _init_temp_git_repo(repo)
        base_sha = _git(repo, "rev-parse", "HEAD")

        # Stage a 2048-byte blob, then shrink the working tree file to 4 bytes!
        p = repo / "scripts" / "staged_big.txt"
        p.write_bytes(b"A" * 2048)
        _git(repo, "add", "scripts/staged_big.txt")
        p.write_bytes(b"tiny")

        out = io.StringIO()
        with redirect_stdout(out):
            rc = V.main(["--repo", str(repo), "--base", base_sha, "--max-blob-bytes", "1024", "--json"])
        self.assertEqual(rc, 1)
        rules = {v["rule"] for v in json.loads(out.getvalue())["violations"]}
        self.assertIn("blob_exceeds_max_bytes", rules)

    def test_staged_secret_home_path_and_escaping_symlink_rejected(self) -> None:
        repo = self.tmp / "git_secret_symlink"
        repo.mkdir()
        _init_temp_git_repo(repo)
        fake_key_header = "-----BEGIN RSA " + "PRIVATE KEY-----"
        fake_home = "/Us" + "ers/alice/secrets.txt"
        (repo / "scripts" / "oops.py").write_text(
            f"K = '{fake_key_header}'\nP = '{fake_home}'\n",
            encoding="utf-8",
        )
        (repo / "scripts" / "escape_link").symlink_to("../../etc/passwd")
        _git(repo, "add", "scripts/oops.py", "scripts/escape_link")

        out = io.StringIO()
        with redirect_stdout(out):
            rc = V.main(["--repo", str(repo), "--scan-staged-diff", "--json"])
        self.assertEqual(rc, 1)
        rules = {v["rule"] for v in json.loads(out.getvalue())["violations"]}
        self.assertIn("forbidden_blob_content:private_key_block", rules)
        self.assertIn("forbidden_blob_content:hardcoded_home_path", rules)
        self.assertIn("unsafe_symlink_target", rules)

    def test_normalization_collisions_and_ambiguous_git_paths_rejected_without_reading_blobs(self) -> None:
        # 1. Case collision (Docs/Plan.md vs docs/plan.md) injected directly into Git index via update-index
        repo_case = self.tmp / "git_case_collision"
        repo_case.mkdir()
        _init_temp_git_repo(repo_case)
        base_sha = _git(repo_case, "rev-parse", "HEAD")

        blob1 = subprocess.run(
            ["git", "-C", str(repo_case), "hash-object", "-w", "--stdin"],
            input="doc one\n",
            capture_output=True,
            text=True,
            check=True,
        ).stdout.strip()
        blob2 = subprocess.run(
            ["git", "-C", str(repo_case), "hash-object", "-w", "--stdin"],
            input="doc two\n",
            capture_output=True,
            text=True,
            check=True,
        ).stdout.strip()
        _git(repo_case, "update-index", "--add", "--cacheinfo", f"100644,{blob1},docs/plan.md")
        _git(repo_case, "update-index", "--add", "--cacheinfo", f"100644,{blob2},Docs/Plan.md")

        read_oids: list[str] = []
        real_read = V.read_git_blob_bytes

        def spy_read(repo_path: Path, oid: str) -> bytes:
            read_oids.append(oid)
            return real_read(repo_path, oid)

        out = io.StringIO()
        with mock.patch.object(V, "read_git_blob_bytes", side_effect=spy_read):
            with redirect_stdout(out):
                rc = V.main(["--repo", str(repo_case), "--base", base_sha, "--json"])

        self.assertEqual(rc, 1)
        rep = json.loads(out.getvalue())
        rules = {v["rule"] for v in rep["violations"]}
        self.assertIn("path_normalization_collision", rules)
        self.assertNotIn(blob1, read_oids)
        self.assertNotIn(blob2, read_oids)

        # 2. Unicode NFC vs NFD collision in a Git tree via mktree/commit-tree + backslash path in index
        repo_uni = self.tmp / "git_unicode_and_backslash"
        repo_uni.mkdir()
        _init_temp_git_repo(repo_uni)
        base_uni = _git(repo_uni, "rev-parse", "HEAD")

        b_nfc = subprocess.run(
            ["git", "-C", str(repo_uni), "hash-object", "-w", "--stdin"],
            input="nfc\n",
            capture_output=True,
            text=True,
            check=True,
        ).stdout.strip()
        b_nfd = subprocess.run(
            ["git", "-C", str(repo_uni), "hash-object", "-w", "--stdin"],
            input="nfd\n",
            capture_output=True,
            text=True,
            check=True,
        ).stdout.strip()
        b_bs = subprocess.run(
            ["git", "-C", str(repo_uni), "hash-object", "-w", "--stdin"],
            input="backslash\n",
            capture_output=True,
            text=True,
            check=True,
        ).stdout.strip()
        # Use git mktree so BOTH NFC and NFD distinct raw entries exist verbatim in the commit tree
        # regardless of macOS core.precomposeUnicode!
        sub_tree = subprocess.run(
            ["git", "-C", str(repo_uni), "mktree", "-z"],
            input=f"100644 blob {b_nfc}\tcaf\u00e9.md\0" f"100644 blob {b_nfd}\tcafe\u0301.md\0",
            capture_output=True,
            text=True,
            check=True,
        ).stdout.strip()
        base_tree_lines = _git(repo_uni, "ls-tree", base_uni)
        root_tree = subprocess.run(
            ["git", "-C", str(repo_uni), "mktree"],
            input=f"{base_tree_lines}\n040000 tree {sub_tree}\tdocs\n",
            capture_output=True,
            text=True,
            check=True,
        ).stdout.strip()
        bad_commit = _git(repo_uni, "commit-tree", root_tree, "-p", base_uni, "-m", "unicode collision tree")
        _git(repo_uni, "update-ref", "HEAD", bad_commit)
        _git(repo_uni, "update-index", "--add", "--cacheinfo", f"100644,{b_bs},scripts\\ambig.py")

        read_oids_uni: list[str] = []

        def spy_read_uni(repo_path: Path, oid: str) -> bytes:
            read_oids_uni.append(oid)
            return real_read(repo_path, oid)

        out_uni = io.StringIO()
        with mock.patch.object(V, "read_git_blob_bytes", side_effect=spy_read_uni):
            with redirect_stdout(out_uni):
                rc_uni = V.main(["--repo", str(repo_uni), "--base", base_uni, "--json"])

        self.assertEqual(rc_uni, 1)
        rules_uni = {v["rule"] for v in json.loads(out_uni.getvalue())["violations"]}
        self.assertIn("path_normalization_collision", rules_uni)
        self.assertIn("invalid_or_ambiguous_git_path", rules_uni)
        self.assertNotIn(b_nfc, read_oids_uni)
        self.assertNotIn(b_nfd, read_oids_uni)
        self.assertNotIn(b_bs, read_oids_uni)

    def test_manifest_exact_literal_path_matching_rejects_case_and_dot_slash_near_matches(self) -> None:
        repo = self.tmp / "git_manifest_exact"
        repo.mkdir()
        _init_temp_git_repo(repo)
        base_sha = _git(repo, "rev-parse", "HEAD")

        # Case near-match: index has scripts/M8_Clean.py, manifest has scripts/m8_clean.py -> MUST FAIL
        blob = subprocess.run(
            ["git", "-C", str(repo), "hash-object", "-w", "--stdin"],
            input="print('ok')\n",
            capture_output=True,
            text=True,
            check=True,
        ).stdout.strip()
        _git(repo, "update-index", "--add", "--cacheinfo", f"100644,{blob},scripts/M8_Clean.py")

        manifest = self.tmp / "manifest_exact.txt"
        manifest.write_text("scripts/m8_clean.py\n", encoding="utf-8")

        out = io.StringIO()
        with redirect_stdout(out):
            rc = V.main(["--repo", str(repo), "--base", base_sha, "--manifest", str(manifest), "--json"])
        self.assertEqual(rc, 1)
        rules = {v["rule"] for v in json.loads(out.getvalue())["violations"]}
        self.assertIn("path_outside_manifest", rules)

        # Leading './' in manifest itself -> MUST FAIL as invalid_or_ambiguous_git_path
        manifest_dot = self.tmp / "manifest_dot.txt"
        manifest_dot.write_text("./scripts/M8_Clean.py\n", encoding="utf-8")
        out_dot = io.StringIO()
        with redirect_stdout(out_dot):
            rc_dot = V.main(["--repo", str(repo), "--base", base_sha, "--manifest", str(manifest_dot), "--json"])
        self.assertEqual(rc_dot, 1)
        rules_dot = {v["rule"] for v in json.loads(out_dot.getvalue())["violations"]}
        self.assertIn("invalid_or_ambiguous_git_path", rules_dot)

        # Exact match in manifest -> PASS
        manifest_ok = self.tmp / "manifest_ok.txt"
        manifest_ok.write_text("scripts/M8_Clean.py\n", encoding="utf-8")
        out_ok = io.StringIO()
        with redirect_stdout(out_ok):
            rc_ok = V.main(["--repo", str(repo), "--base", base_sha, "--manifest", str(manifest_ok), "--json"])
        self.assertEqual(rc_ok, 0, msg=out_ok.getvalue())

    def test_runbook_step3_extract_from_validates_before_checkout_and_handles_spaces(self) -> None:
        """Runbook-level test for Step 3 (`--extract-from` + `--manifest`):
        - Directory entry fails without touching index or worktree.
        - Glob/pathspec entry fails without touching index or worktree.
        - Mixed valid + invalid (prohibited/symlink/missing) fails atomically without touching index or worktree.
        - Valid regular filename containing spaces is extracted literally and stages zero other files.
        """
        repo = self.tmp / "git_runbook_extract"
        repo.mkdir()
        _init_temp_git_repo(repo)
        for rel in sorted(V.PROTECTED_PR7_PR8_PATHS):
            p = repo / rel
            p.parent.mkdir(parents=True, exist_ok=True)
            p.write_text("protected base content\n", encoding="utf-8")
        _git(repo, "add", ".")
        _git(repo, "commit", "-m", "clean origin/main base")
        base_sha = _git(repo, "rev-parse", "HEAD")

        # Build a separate local M8 source branch containing multiple ordinary files,
        # a filename with spaces, a symlink, and a prohibited heldout file.
        _git(repo, "checkout", "-b", "local-m8-source")
        (repo / "scripts" / "m8_one.py").write_text("print('one')\n", encoding="utf-8")
        (repo / "scripts" / "m8_two.py").write_text("print('two')\n", encoding="utf-8")
        (repo / "scripts" / "m8_three.py").write_text("print('three')\n", encoding="utf-8")
        (repo / "docs").mkdir(exist_ok=True)
        (repo / "docs" / "release notes v1.md").write_text("# Release Notes v1\nClean content.\n", encoding="utf-8")
        (repo / "scripts" / "m8_link.py").symlink_to("m8_one.py")
        (repo / "mcp_harness" / "heldout").mkdir(parents=True)
        (repo / "mcp_harness" / "heldout" / "sealed.yaml").write_text("NEVER READ\n", encoding="utf-8")
        _git(repo, "add", ".")
        _git(repo, "commit", "-m", "local m8 source commit")
        pinned_m8_sha = _git(repo, "rev-parse", "HEAD")
        sealed_oid = _git(repo, "rev-parse", f"{pinned_m8_sha}:mcp_harness/heldout/sealed.yaml")

        # Switch to a fresh clean extraction branch strictly rooted at base_sha (Step 1).
        _git(repo, "checkout", "-b", "clean-extraction", base_sha)

        def _index_and_worktree_snapshot() -> tuple[str, str, dict[str, bytes]]:
            idx = _git(repo, "ls-files", "--stage")
            st = _git(repo, "status", "--porcelain")
            wt = {
                p.relative_to(repo).as_posix(): p.read_bytes()
                for p in sorted(repo.rglob("*"))
                if ".git" not in p.parts and p.is_file()
            }
            return idx, st, wt

        clean_snapshot = _index_and_worktree_snapshot()

        def _run_extract(manifest_text: str) -> tuple[int, dict]:
            mf = self.tmp / "step3_manifest.txt"
            mf.write_text(manifest_text, encoding="utf-8")
            out = io.StringIO()
            with redirect_stdout(out):
                rc = V.main([
                    "--repo", str(repo),
                    "--extract-from", pinned_m8_sha,
                    "--base", base_sha,
                    "--require-ancestor", base_sha,
                    "--manifest", str(mf),
                    "--protect-pr7-pr8",
                    "--json",
                ])
            return rc, json.loads(out.getvalue())

        # 1. Directory entry in manifest -> MUST FAIL, index & worktree 100% untouched
        rc_dir, rep_dir = _run_extract("scripts\n")
        self.assertEqual(rc_dir, 1)
        self.assertIn("manifest_path_not_in_source_tree", {v["rule"] for v in rep_dir["violations"]})
        self.assertEqual(rep_dir["extracted_files"], [])
        self.assertEqual(_index_and_worktree_snapshot(), clean_snapshot)

        # 2. Glob / pathspec entry in manifest -> MUST FAIL, index & worktree 100% untouched
        for glob_line in ("scripts/*.py\n", ":(glob)scripts/*.py\n"):
            rc_glob, rep_glob = _run_extract(glob_line)
            self.assertEqual(rc_glob, 1)
            self.assertIn("manifest_path_not_in_source_tree", {v["rule"] for v in rep_glob["violations"]})
            self.assertEqual(rep_glob["extracted_files"], [])
            self.assertEqual(_index_and_worktree_snapshot(), clean_snapshot)

        # 3. Valid file + invalid (prohibited / symlink / missing) -> atomic abort, zero files extracted!
        read_oids: list[str] = []
        real_read = V.read_git_blob_bytes

        def spy_read(repo_path: Path, oid: str) -> bytes:
            read_oids.append(oid)
            return real_read(repo_path, oid)

        with mock.patch.object(V, "read_git_blob_bytes", side_effect=spy_read):
            for bad_entry, expected_rule in (
                ("mcp_harness/heldout/sealed.yaml", "manifest_contains_prohibited_path:forbidden_heldout_path"),
                ("scripts/m8_link.py", "disallowed_git_mode"),
                ("scripts/does_not_exist.py", "manifest_path_not_in_source_tree"),
            ):
                rc_mix, rep_mix = _run_extract(f"scripts/m8_one.py\n{bad_entry}\n")
                self.assertEqual(rc_mix, 1, f"Expected failure for {bad_entry}")
                self.assertIn(expected_rule, {v["rule"] for v in rep_mix["violations"]})
                self.assertEqual(rep_mix["extracted_files"], [])
                self.assertEqual(_index_and_worktree_snapshot(), clean_snapshot)
        self.assertNotIn(sealed_oid, read_oids, "Must never read prohibited blob during extraction validation")

        # 4. Valid regular filename containing spaces -> extracts ONLY that exact file!
        rc_ok, rep_ok = _run_extract("docs/release notes v1.md\n")
        self.assertEqual(rc_ok, 0, msg=json.dumps(rep_ok, indent=2))
        self.assertEqual(rep_ok["extracted_files"], ["docs/release notes v1.md"])
        extracted_file = repo / "docs" / "release notes v1.md"
        self.assertTrue(extracted_file.is_file())
        self.assertEqual(extracted_file.read_text(encoding="utf-8"), "# Release Notes v1\nClean content.\n")
        staged_names = [
            p for p in _git(repo, "-c", "core.quotePath=false", "diff", "--cached", "--name-only", "-z").split("\0")
            if p
        ]
        self.assertEqual(staged_names, ["docs/release notes v1.md"])
        # Confirm none of the other M8 files were extracted into the worktree
        self.assertFalse((repo / "scripts" / "m8_one.py").exists())
        self.assertFalse((repo / "mcp_harness" / "heldout").exists())

    def test_extract_from_rejects_file_directory_conflicts_without_modifying_index_or_worktree(self) -> None:
        """Both directions of file<->directory reorganization must abort BEFORE git checkout."""

        def _full_snapshot(repo_dir: Path) -> tuple[str, dict[str, bytes]]:
            idx = _git(repo_dir, "-c", "core.quotePath=false", "ls-files", "--stage", "-z")
            wt = {
                p.relative_to(repo_dir).as_posix(): p.read_bytes()
                for p in sorted(repo_dir.rglob("*"))
                if ".git" not in p.parts and p.is_file()
            }
            return idx, wt

        # Case 1: Tracked regular file `docs/guide` -> directory `docs/guide/intro.md` in source
        repo1 = self.tmp / "git_fd_file_to_dir"
        repo1.mkdir()
        _init_temp_git_repo(repo1)
        (repo1 / "docs").mkdir()
        (repo1 / "docs" / "guide").write_text("original regular file\n", encoding="utf-8")
        _git(repo1, "add", ".")
        _git(repo1, "commit", "-m", "base tracks docs/guide as regular file")
        base1 = _git(repo1, "rev-parse", "HEAD")

        _git(repo1, "checkout", "-b", "m8-src-1")
        (repo1 / "docs" / "guide").unlink()
        (repo1 / "docs" / "guide").mkdir()
        (repo1 / "docs" / "guide" / "intro.md").write_text("# intro\n", encoding="utf-8")
        (repo1 / "scripts" / "ok_extra.py").write_text("print('ok')\n", encoding="utf-8")
        _git(repo1, "add", "-A")
        _git(repo1, "commit", "-m", "source replaces docs/guide with directory")
        src1 = _git(repo1, "rev-parse", "HEAD")

        _git(repo1, "checkout", "-b", "extract-1", base1)
        snap1_before = _full_snapshot(repo1)
        mf1 = self.tmp / "mf_file_to_dir.txt"
        mf1.write_text("scripts/ok_extra.py\ndocs/guide/intro.md\n", encoding="utf-8")
        out1 = io.StringIO()
        with redirect_stdout(out1):
            rc1 = V.main([
                "--repo", str(repo1),
                "--extract-from", src1,
                "--base", base1,
                "--require-ancestor", base1,
                "--manifest", str(mf1),
                "--json",
            ])
        self.assertEqual(rc1, 1)
        rep1 = json.loads(out1.getvalue())
        self.assertIn("file_directory_conflict", {v["rule"] for v in rep1["violations"]})
        self.assertEqual(rep1["extracted_files"], [])
        self.assertEqual(_full_snapshot(repo1), snap1_before)

        # Case 2: Tracked directory `docs/guide/intro.md` -> regular file `docs/guide` in source
        repo2 = self.tmp / "git_fd_dir_to_file"
        repo2.mkdir()
        _init_temp_git_repo(repo2)
        (repo2 / "docs" / "guide").mkdir(parents=True)
        (repo2 / "docs" / "guide" / "intro.md").write_text("original nested file\n", encoding="utf-8")
        _git(repo2, "add", ".")
        _git(repo2, "commit", "-m", "base tracks docs/guide/intro.md")
        base2 = _git(repo2, "rev-parse", "HEAD")

        _git(repo2, "checkout", "-b", "m8-src-2")
        (repo2 / "docs" / "guide" / "intro.md").unlink()
        (repo2 / "docs" / "guide").rmdir()
        (repo2 / "docs" / "guide").write_text("now a regular file\n", encoding="utf-8")
        (repo2 / "scripts" / "ok_extra2.py").write_text("print('ok2')\n", encoding="utf-8")
        _git(repo2, "add", "-A")
        _git(repo2, "commit", "-m", "source replaces docs/guide dir with regular file")
        src2 = _git(repo2, "rev-parse", "HEAD")

        _git(repo2, "checkout", "-b", "extract-2", base2)
        snap2_before = _full_snapshot(repo2)
        mf2 = self.tmp / "mf_dir_to_file.txt"
        mf2.write_text("scripts/ok_extra2.py\ndocs/guide\n", encoding="utf-8")
        out2 = io.StringIO()
        with redirect_stdout(out2):
            rc2 = V.main([
                "--repo", str(repo2),
                "--extract-from", src2,
                "--base", base2,
                "--require-ancestor", base2,
                "--manifest", str(mf2),
                "--json",
            ])
        self.assertEqual(rc2, 1)
        rep2 = json.loads(out2.getvalue())
        self.assertIn("file_directory_conflict", {v["rule"] for v in rep2["violations"]})
        self.assertEqual(rep2["extracted_files"], [])
        self.assertEqual(_full_snapshot(repo2), snap2_before)


if __name__ == "__main__":
    unittest.main()
