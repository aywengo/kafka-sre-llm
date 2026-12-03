"""Offline unit tests for scripts/verify_public_tree.py.

Uses temporary synthetic git repositories and directories to verify that all
sealed/heldout/encrypted/key/seed/weight/oversized/secret-diff violations are
caught fail-closed while clean public trees pass cleanly.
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


class TestVerifyPublicTreeIntegration(unittest.TestCase):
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
            rc = V.main(["--dir", str(d), "--json"])
        self.assertEqual(rc, 0)
        self.assertTrue(json.loads(out.getvalue())["ok"])

        # Add heldout file and oversized file
        (d / "mcp_harness" / "heldout").mkdir(parents=True)
        (d / "mcp_harness" / "heldout" / "s1.yaml").write_text("case: 1\n", encoding="utf-8")
        (d / "big.txt").write_bytes(b"a" * 2048)

        out2 = io.StringIO()
        with redirect_stdout(out2):
            rc2 = V.main(["--dir", str(d), "--max-blob-bytes", "1024", "--json"])
        self.assertEqual(rc2, 1)
        rep = json.loads(out2.getvalue())
        rules = {v["rule"] for v in rep["violations"]}
        self.assertIn("forbidden_heldout_path", rules)
        self.assertIn("blob_exceeds_max_bytes", rules)

    def test_git_commit_range_catches_reverted_heldout_commit_and_secret_content(self) -> None:
        repo = self.tmp / "git_repo"
        repo.mkdir()
        _init_temp_git_repo(repo)
        base_sha = _git(repo, "rev-parse", "HEAD")

        # Commit 1 adds a forbidden heldout file
        (repo / "mcp_harness" / "heldout").mkdir(parents=True)
        (repo / "mcp_harness" / "heldout" / "leak.yaml").write_text("leak\n", encoding="utf-8")
        _git(repo, "add", ".")
        _git(repo, "commit", "-m", "bad commit adding heldout")

        # Commit 2 deletes it again — net tree is clean, but history is STILL poisoned!
        (repo / "mcp_harness" / "heldout" / "leak.yaml").unlink()
        _git(repo, "add", "-A")
        _git(repo, "commit", "-m", "remove heldout later")

        # Tree scan alone passes, but commit-range scan catches commit 1!
        out_tree = io.StringIO()
        with redirect_stdout(out_tree):
            rc_tree = V.main(["--repo", str(repo), "--json"])
        self.assertEqual(rc_tree, 0)

        out_range = io.StringIO()
        with redirect_stdout(out_range):
            rc_range = V.main(["--repo", str(repo), "--base", base_sha, "--json"])
        self.assertEqual(rc_range, 1)
        rep = json.loads(out_range.getvalue())
        self.assertTrue(any(v["scope"] == "commit" and v["rule"] == "forbidden_heldout_path" for v in rep["violations"]))

    def test_staged_diff_catches_private_key_and_home_path(self) -> None:
        repo = self.tmp / "git_secret"
        repo.mkdir()
        _init_temp_git_repo(repo)
        fake_key_header = "-----BEGIN RSA " + "PRIVATE KEY-----"
        fake_home = "/Us" + "ers/alice/secrets.txt"
        (repo / "scripts" / "oops.py").write_text(
            f"K = '{fake_key_header}'\nP = '{fake_home}'\n",
            encoding="utf-8",
        )
        _git(repo, "add", "scripts/oops.py")

        out = io.StringIO()
        with redirect_stdout(out):
            rc = V.main(["--repo", str(repo), "--scan-staged-diff", "--json"])
        self.assertEqual(rc, 1)
        rep = json.loads(out.getvalue())
        rules = {v["rule"] for v in rep["violations"]}
        self.assertIn("forbidden_diff_content:private_key_block", rules)
        self.assertIn("forbidden_diff_content:hardcoded_home_path", rules)

    def test_protect_pr7_pr8_catches_unexpected_modification(self) -> None:
        repo = self.tmp / "git_protect"
        repo.mkdir()
        _init_temp_git_repo(repo)
        # Seed all protected PR #7 / PR #8 paths
        for rel in sorted(V.PROTECTED_PR7_PR8_PATHS):
            p = repo / rel
            p.parent.mkdir(parents=True, exist_ok=True)
            p.write_text("original\n", encoding="utf-8")
        _git(repo, "add", ".")
        _git(repo, "commit", "-m", "seed protected files")
        base_sha = _git(repo, "rev-parse", "HEAD")

        # Clean branch passes
        out_ok = io.StringIO()
        with redirect_stdout(out_ok):
            rc_ok = V.main([
                "--repo", str(repo),
                "--base", base_sha,
                "--require-ancestor", base_sha,
                "--protect-pr7-pr8",
                "--json",
            ])
        self.assertEqual(rc_ok, 0)

        # Modifying GOAL.md in extraction branch is flagged
        (repo / "GOAL.md").write_text("overwritten!\n", encoding="utf-8")
        _git(repo, "add", "GOAL.md")
        _git(repo, "commit", "-m", "accidental GOAL overwrite")

        out_bad = io.StringIO()
        with redirect_stdout(out_bad):
            rc_bad = V.main([
                "--repo", str(repo),
                "--base", base_sha,
                "--protect-pr7-pr8",
                "--json",
            ])
        self.assertEqual(rc_bad, 1)
        rep = json.loads(out_bad.getvalue())
        self.assertTrue(any(v["rule"] == "protected_pr7_pr8_modified" and v["path"] == "GOAL.md" for v in rep["violations"]))


if __name__ == "__main__":
    unittest.main()
