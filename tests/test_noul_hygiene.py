"""#72 hygiene: standard library only, no network client, no GPU or model library, nothing of the
harness runtime copied in, and the E2E runner fails closed (never skips). Offline."""

import ast
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
PACKAGE = ROOT / "noul_probes"
RUNNER = ROOT / "scripts" / "noul_harness_e2e.py"
NEW_TESTS = sorted((ROOT / "tests").glob("test_noul_*.py"))
FORBIDDEN_MODULES = {"torch", "mlx", "numpy", "httpx", "requests", "urllib3", "aiohttp", "huggingface_hub",
                     "transformers", "safetensors", "yaml", "tokenizers", "sentence_transformers"}
FORBIDDEN_STDLIB = {"urllib.request", "ftplib", "smtplib", "telnetlib", "xmlrpc.client"}
PRODUCTION_FORBIDDEN = {"http.client", "socket", "ssl"}


def imports(path):
    tree = ast.parse(path.read_text(encoding="utf-8"))
    out = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            out |= {a.name for a in node.names}
        elif isinstance(node, ast.ImportFrom) and node.module and node.level == 0:
            out.add(node.module)
    return out


class StandardLibraryOnly(unittest.TestCase):
    def test_package_runner_and_tests_import_no_model_gpu_or_network_library(self):
        stdlib = sys.stdlib_module_names
        for path in sorted(PACKAGE.glob("*.py")) + [RUNNER] + NEW_TESTS:
            for mod in imports(path):
                top = mod.split(".")[0]
                self.assertNotIn(top, FORBIDDEN_MODULES, f"{path.name}: {mod}")
                self.assertNotIn(mod, FORBIDDEN_STDLIB, f"{path.name}: {mod}")
                self.assertTrue(top in stdlib or top in ("noul_probes", "verify_public_tree", "noul_harness_e2e", "tests"),
                                f"{path.name} imports {mod}, which is not in the standard library")

    def test_production_modules_open_no_client_connection(self):
        for path in sorted(PACKAGE.glob("*.py")):
            mods = imports(path)
            self.assertFalse(mods & PRODUCTION_FORBIDDEN, f"{path.name}: {mods & PRODUCTION_FORBIDDEN}")
            self.assertNotIn("create_connection", path.read_text(encoding="utf-8"), path.name)


class NoHarnessRuntimeCopied(unittest.TestCase):
    def test_no_harness_local_module_is_in_the_tree(self):
        proc = subprocess.run(["git", "-C", str(ROOT), "ls-files", "*.mjs"], capture_output=True, text=True, check=True)
        tracked = [p for p in proc.stdout.splitlines() if p]
        self.assertTrue(all(p == "scripts/noul_harness_e2e_driver.mjs" or not p.startswith(("scripts/noul", "noul_probes", "data/noul"))
                            for p in tracked))
        for name in ("option-scorer.mjs", "option-calibration.mjs", "policy.mjs", "verifier.mjs", "llm.mjs"):
            self.assertFalse(list(ROOT.glob(f"**/{name}")), name)


class RunnerFailsClosed(unittest.TestCase):
    def run_runner(self, *args, env_dir=None):
        env = {"PATH": "/usr/bin:/bin"}
        if env_dir is not None:
            env["KAFKA_SRE_HARNESS_DIR"] = env_dir
        return subprocess.run([sys.executable, str(RUNNER), *args], capture_output=True, text=True, env=env,
                              cwd=str(ROOT), check=False)

    def test_no_harness_folder(self):
        p = self.run_runner()
        self.assertEqual(p.returncode, 2, p.stdout + p.stderr)
        self.assertIn("refused: no harness folder", p.stdout)

    def test_missing_module_or_wrong_pin(self):
        with tempfile.TemporaryDirectory() as d:
            p = self.run_runner("--harness-dir", d)
            self.assertEqual(p.returncode, 2)
            self.assertIn("no src/option-scorer.mjs", p.stdout)
            (Path(d) / "src").mkdir()
            (Path(d) / "src" / "option-scorer.mjs").write_text("export const RISK_PROBES = [];\n", encoding="utf-8")
            p = self.run_runner(env_dir=d)
            self.assertEqual(p.returncode, 2)
            self.assertIn("differs from the pinned SHA-256", p.stdout)

    def test_missing_node_is_a_refusal_not_a_skip(self):
        sys.path.insert(0, str(ROOT / "scripts"))
        import noul_harness_e2e as e2e  # noqa: E402

        original = e2e.sha256_file
        try:
            with tempfile.TemporaryDirectory() as d:
                (Path(d) / "src").mkdir()
                (Path(d) / "src" / "option-scorer.mjs").write_text("x", encoding="utf-8")
                pinned = json.loads((ROOT / "noul_probes/registry/option_scorer_v1.json").read_text(encoding="utf-8"))
                e2e.sha256_file = lambda _p: pinned["source"]["file_sha256"]
                with self.assertRaises(e2e.Refused) as cm:
                    e2e.check_harness(d, "node-that-does-not-exist-72")
                self.assertIn("node is not available", str(cm.exception))
                self.assertEqual(e2e.run(d, "node-that-does-not-exist-72"), 2)
        finally:
            e2e.sha256_file = original


if __name__ == "__main__":
    unittest.main()
