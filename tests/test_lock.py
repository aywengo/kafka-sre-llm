"""B53 item 4: requirements.lock and scripts/make_lock.py. Offline. Tests that need the measured environment (the host's .venv) run
when ROOT/.venv exists or LOCK_TEST_VENV_PYTHON names its python, and are skipped otherwise. The pip tests install a synthetic wheel
into a temporary folder (never a venv) with --no-index, so nothing is fetched."""
import base64
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import unittest
import zipfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))
import make_lock as L  # noqa: E402
from installer import manifest as gen  # noqa: E402

LOCK = ROOT / "requirements.lock"
TEXT = LOCK.read_text(encoding="utf-8")
VENV_PY = os.environ.get("LOCK_TEST_VENV_PYTHON") or str(ROOT / ".venv/bin/python")
HAS_VENV = Path(VENV_PY).exists()


class Tags(unittest.TestCase):
    def test_what_pip_on_macos_arm64_can_install(self):
        cases = [
            ("torch-2.15.0-cp313-cp313-macosx_14_0_arm64.whl", "3.13", True), ("torch-2.15.0-cp313-cp313-macosx_14_0_arm64.whl", "3.12", False),
            ("numpy-2.5.4-cp312-cp312-macosx_14_0_arm64.whl", "3.12", True), ("numpy-2.5.4-cp312-cp312-macosx_14_0_arm64.whl", "3.13", False),
            ("x-1-cp311-abi3-macosx_11_0_arm64.whl", "3.13", True), ("x-1-cp314-abi3-macosx_11_0_arm64.whl", "3.13", False),
            ("x-1-cp312-cp312-macosx_10_13_universal2.whl", "3.12", True),
            ("x-1-py3-none-any.whl", "3.12", True), ("x-1-py2.py3-none-any.whl", "3.13", True), ("x-1-py312-none-any.whl", "3.13", True),
            ("x-1-py313-none-any.whl", "3.12", False), ("x-1-py3-none-macosx_14_0_arm64.whl", "3.13", True),
            ("x-1-cp313-cp313-macosx_14_0_x86_64.whl", "3.13", False), ("x-1-cp313-cp313-manylinux_2_28_aarch64.whl", "3.13", False),
            ("x-1-cp313-cp313t-macosx_14_0_arm64.whl", "3.13", False), ("x-1-cp313-cp313-win_amd64.whl", "3.13", False),
            ("x-1.tar.gz", "3.13", False),
        ]
        for fn, py, want in cases:
            self.assertEqual(L.installs(fn, py), want, (fn, py))

    def test_the_macos_limit(self):
        self.assertTrue(L.installs("mlx-0.32.4-cp313-cp313-macosx_14_0_arm64.whl", "3.13", (14, 0)))
        self.assertFalse(L.installs("mlx-0.32.4-cp313-cp313-macosx_26_0_arm64.whl", "3.13", (14, 0)))
        self.assertTrue(L.installs("mlx-0.32.4-cp313-cp313-macosx_26_0_arm64.whl", "3.13"))
        self.assertEqual(L.lowest_macos("mlx-0.32.4-cp313-cp313-macosx_15_0_arm64.whl"), (15, 0))
        self.assertIsNone(L.lowest_macos("x-1-py3-none-any.whl"))

    def test_lock_files_take_wheels_only(self):
        files = [{"filename": "x-1-py3-none-any.whl", "packagetype": "bdist_wheel", "digests": {"sha256": "a" * 64}},
                 {"filename": "x-1.tar.gz", "packagetype": "sdist", "digests": {"sha256": "b" * 64}},
                 {"filename": "x-1-cp311-cp311-macosx_14_0_arm64.whl", "packagetype": "bdist_wheel", "digests": {"sha256": "c" * 64}},
                 {"filename": "x-1-cp313-cp313-macosx_14_0_arm64.whl", "packagetype": "bdist_wheel", "digests": {"sha256": "d" * 64}}]
        self.assertEqual(L.lock_files(files), [("x-1-cp313-cp313-macosx_14_0_arm64.whl", "d" * 64), ("x-1-py3-none-any.whl", "a" * 64)])


class TheLockFile(unittest.TestCase):
    def setUp(self):
        self.entries = L.parse(TEXT)

    def test_every_requirement_is_pinned_and_hashed(self):
        self.assertGreaterEqual(len(self.entries), 60)
        for name, version, hashes, files in self.entries:
            self.assertTrue(hashes, name)
            self.assertEqual(len(hashes), len(files), name)
            self.assertEqual(len(set(hashes)), len(hashes), name)
            for fn in files:
                self.assertTrue(fn.endswith(".whl"), fn)

    def test_no_index_option_or_source_line(self):
        for line in TEXT.splitlines():
            s = line.strip()
            if not s or s.startswith("#"):
                continue
            self.assertRegex(s, r"^([A-Za-z0-9][A-Za-z0-9._-]*==[A-Za-z0-9][A-Za-z0-9._+!-]*( \\)?|--hash=sha256:[0-9a-f]{64}( \\)?)$", line)
        self.assertNotRegex(TEXT, r"(?m)^\s*(-i|--index-url|--extra-index-url|--find-links|-f|-r|-e|--no-binary|--only-binary)\b")
        self.assertNotIn("@ ", TEXT)
        self.assertNotRegex(TEXT, r"\.tar\.gz|\.zip")

    def test_no_comment_between_hash_lines(self):
        """pip ends a continued line at a comment line: a comment inside a requirement would cut it."""
        lines = TEXT.splitlines()
        for i, line in enumerate(lines):
            if line.rstrip().endswith("\\"):
                self.assertFalse(lines[i + 1].lstrip().startswith("#"), lines[i:i + 2])
                self.assertTrue(lines[i + 1].strip(), lines[i:i + 2])

    def test_sorted_deterministic_and_free_of_dates_and_paths(self):
        names = [L.norm(n) for n, *_ in self.entries]
        self.assertEqual(names, sorted(names))
        self.assertEqual(len(names), len(set(names)))
        self.assertEqual(L.render([(n, v, list(zip(f, h))) for n, v, h, f in self.entries]), TEXT)      # render(parse(x)) == x
        self.assertNotRegex(TEXT, r"20\d\d-\d\d-\d\d|/Users/|/home/|/private/|\bhttps?://")

    def test_every_package_has_a_file_for_both_pythons_at_macos_14(self):
        """Each package has at least one file name that pip on macOS arm64 can install for cp312 and for cp313 (macOS 14 or newer)."""
        for name, version, _, files in self.entries:
            for py in L.PYTHONS:
                self.assertTrue(any(L.installs(f, py, L.MIN_MACOS) for f in files), f"{name}=={version} has no wheel for {py} at macOS 14")
            for f in files:
                self.assertTrue(f.split("-")[1] == version or L.norm(f.split("-")[1]) == L.norm(version), (name, f))

    def test_the_installer_manifest_reads_the_same_lock(self):
        pk = gen.parse_lock(TEXT)
        self.assertEqual([(n, v, h) for n, v, h, _ in self.entries], pk)

    def test_the_manifest_and_the_installer_agree_on_the_name(self):
        from installer import core
        self.assertEqual(core.LOCK_NAME, LOCK.name)


@unittest.skipUnless(HAS_VENV, "no measured environment (.venv) in this tree; set LOCK_TEST_VENV_PYTHON")
class AgainstTheMeasuredEnvironment(unittest.TestCase):
    def test_names_and_versions_equal_the_freeze_without_pip(self):
        pins = L.freeze(VENV_PY)
        lock = {L.norm(n): v for n, v, *_ in L.parse(TEXT)}
        self.assertEqual(len(lock), len(pins))
        self.assertEqual({k: v[1] for k, v in pins.items()}, lock)

    def test_the_check_command_passes_without_the_index(self):
        p = subprocess.run([VENV_PY, str(ROOT / "scripts/make_lock.py"), "check", "--lock", str(LOCK), "--venv-python", VENV_PY,
                            "--requirements", str(ROOT / "requirements.txt")], capture_output=True, text=True, timeout=300)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertIn("closure of requirements.txt for Python 3.12", p.stdout)
        self.assertIn("closure of requirements.txt for Python 3.13", p.stdout)
        self.assertNotIn("FAIL", p.stdout)

    def test_the_closure_differs_when_a_package_is_dropped(self):
        with tempfile.TemporaryDirectory() as t:
            short = Path(t) / "short.lock"
            lines = TEXT.split("\n\n")
            short.write_text("\n\n".join(b for b in lines if "tzdata==" not in b), encoding="utf-8")
            p = subprocess.run([VENV_PY, str(ROOT / "scripts/make_lock.py"), "check", "--lock", str(short), "--venv-python", VENV_PY,
                                "--requirements", str(ROOT / "requirements.txt")], capture_output=True, text=True, timeout=300)
        self.assertEqual(p.returncode, 1)
        self.assertIn("FAIL", p.stdout)


# ---- pip itself proves the format and refuses a bad lock (offline, into temporary folders only)
def make_wheel(folder, name="demo_pkg", version="1.0"):
    """A pure-Python wheel built with zipfile; returns (path, sha256)."""
    di = f"{name}-{version}.dist-info"
    files = {f"{name}/__init__.py": b"VALUE = 1\n",
             f"{di}/METADATA": f"Metadata-Version: 2.1\nName: {name}\nVersion: {version}\n".encode(),
             f"{di}/WHEEL": b"Wheel-Version: 1.0\nGenerator: test\nRoot-Is-Purelib: true\nTag: py3-none-any\n"}
    rec = [f"{n},sha256={base64.urlsafe_b64encode(hashlib.sha256(b).digest()).rstrip(b'=').decode()},{len(b)}" for n, b in files.items()]
    files[f"{di}/RECORD"] = ("\n".join(rec) + f"\n{di}/RECORD,,\n").encode()
    path = Path(folder) / f"{name}-{version}-py3-none-any.whl"
    with zipfile.ZipFile(path, "w") as z:
        for n, b in files.items():
            z.writestr(n, b)
    return path, hashlib.sha256(path.read_bytes()).hexdigest()


def pip_available():
    return subprocess.run([sys.executable, "-m", "pip", "--version"], capture_output=True).returncode == 0


@unittest.skipUnless(pip_available(), "pip is not available in this interpreter")
class PipRefuses(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.tmp, True)
        self.wheels = Path(self.tmp) / "wheels"
        self.wheels.mkdir()
        self.whl, self.digest = make_wheel(self.wheels)
        self.other, self.other_digest = make_wheel(self.wheels, "other_pkg", "2.0")      # resolvable, so pip reaches the hash check
        self.target = Path(self.tmp) / "target"                    # a temporary folder, never a venv

    def pip(self, lock_text):
        lock = Path(self.tmp) / "lock.txt"
        lock.write_text(lock_text, encoding="utf-8")
        return subprocess.run([sys.executable, "-m", "pip", "install", "--isolated", "--disable-pip-version-check", "--no-cache-dir",
                               "--no-index", "--find-links", str(self.wheels), "--require-hashes", "--only-binary", ":all:",
                               "--target", str(self.target), "-r", str(lock)], capture_output=True, text=True, timeout=300,
                              env={**{k: v for k, v in os.environ.items() if not k.startswith("PIP_")}})

    def good(self, digest=None):
        return L.format_requirement("demo-pkg", "1.0", [(self.whl.name, digest or self.digest)])

    def assertEmpty(self):
        self.assertTrue(not self.target.exists() or not any(self.target.iterdir()), list(self.target.iterdir()) if self.target.exists() else "")

    def test_positive_control_the_generated_format_installs(self):
        """The lock is written by the generator's own writer: comments above each requirement, hashes on continued lines. The
        second hash of demo-pkg is not a file that exists: pip accepts any one of the listed hashes."""
        text = L.render([("demo-pkg", "1.0", [(self.whl.name, self.digest), ("demo_pkg-1.0-py3-none-any2.whl", "9" * 64)]),
                         ("other-pkg", "2.0", [(self.other.name, self.other_digest)])])
        p = self.pip(text)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertTrue((self.target / "demo_pkg/__init__.py").is_file() and (self.target / "other_pkg/__init__.py").is_file())

    def test_a_wrong_hash_is_refused_and_nothing_is_installed(self):
        p = self.pip(self.good("0" * 64) + "\n" + L.format_requirement("other-pkg", "2.0", [(self.other.name, self.other_digest)]))
        self.assertNotEqual(p.returncode, 0)
        self.assertIn("THESE PACKAGES DO NOT MATCH THE HASHES FROM THE REQUIREMENTS FILE", p.stdout + p.stderr)
        self.assertEmpty()

    def test_a_requirement_without_a_hash_is_refused(self):
        p = self.pip(self.good() + "\nother-pkg==2.0\n")           # the wheel exists; the line has no hash
        self.assertNotEqual(p.returncode, 0)
        self.assertIn("Hashes are required in --require-hashes mode", p.stdout + p.stderr)
        self.assertEmpty()

    def test_an_unpinned_requirement_is_refused(self):
        p = self.pip(self.good() + "\nother-pkg\n")
        self.assertNotEqual(p.returncode, 0)
        self.assertIn("In --require-hashes mode, all requirements must have their versions pinned with ==", p.stdout + p.stderr)
        self.assertEmpty()

    def test_a_comment_inside_a_requirement_cuts_it_so_the_file_names_sit_above(self):
        """Why the file names are written above the requirement: a comment line between two hash pieces ends the continued line, and the
        hashes after it are lost. Here the good hash comes after the comment, and pip refuses; with the comment above, it installs."""
        cut = (f"demo-pkg==1.0 \\\n    --hash=sha256:{'1' * 64} \\\n# wheel: {self.whl.name}\n    --hash=sha256:{self.digest}\n"
               + L.format_requirement("other-pkg", "2.0", [(self.other.name, self.other_digest)]))
        p = self.pip(cut)
        self.assertNotEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertEmpty()
        shutil.rmtree(self.target, True)
        above = (f"# wheel: {self.whl.name}\ndemo-pkg==1.0 \\\n    --hash=sha256:{'1' * 64} \\\n    --hash=sha256:{self.digest}\n"
                 + L.format_requirement("other-pkg", "2.0", [(self.other.name, self.other_digest)]))
        p = self.pip(above)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)


if __name__ == "__main__":
    unittest.main()
