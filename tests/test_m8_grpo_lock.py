"""B124b: scripts/m8_cluster_lock.py, the W83 cluster lock. Offline, no cluster; every lock is in a temporary folder
(the real work/mcp_harness/cluster.lock is never touched).
Run:  .venv/bin/python -m unittest tests.test_m8_grpo_lock -v
"""
import json
import os
import subprocess
import sys
import tempfile
import time
import unittest
import unittest.mock
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))

import m8_cluster_lock as L  # noqa: E402

CLI = [sys.executable, str(ROOT / "scripts" / "m8_cluster_lock.py")]


def dead_pid():
    p = subprocess.Popen([sys.executable, "-c", "pass"])
    p.wait()
    return p.pid


class Lock(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.lock = Path(self.tmp.name) / "cluster.lock"
        self.quiet = lambda m: None

    def cli(self, *args, pid_shell=False):
        if pid_shell:                       # run from a shell: the default pid is that shell's
            # not the last command: `bash -c` execs its last command, which then has no shell as its parent
            cmd = "echo $$; " + " ".join(map(repr, CLI + ["--lock", str(self.lock), *args])) + "; true"
            p = subprocess.run(["bash", "-c", cmd], capture_output=True, text=True, timeout=60)
        else:
            p = subprocess.run(CLI + ["--lock", str(self.lock), *args], capture_output=True, text=True, timeout=60)
        return p

    def log(self):
        f = Path(str(self.lock) + ".log")
        return f.read_text().splitlines() if f.exists() else []

    def test_the_default_path_is_the_w83_file(self):
        self.assertEqual(L.DEFAULT_LOCK, ROOT / "work" / "mcp_harness" / "cluster.lock")

    def test_acquire_writes_session_purpose_start_and_pid(self):
        rec = L.acquire("fault check train", "M8", os.getpid(), self.lock, log=self.quiet)
        on_disk = json.loads(self.lock.read_text())
        self.assertEqual(on_disk, rec)
        self.assertEqual((on_disk["session"], on_disk["purpose"], on_disk["pid"]), ("M8", "fault check train", os.getpid()))
        self.assertRegex(on_disk["started"], r"^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ$")
        self.assertTrue(L.held_by("M8", os.getpid(), self.lock))
        self.assertIn("acquire", self.log()[-1])

    def test_a_held_lock_refuses_names_the_holder_and_is_never_stolen(self):
        L.acquire("M8 work", "M8", os.getpid(), self.lock, log=self.quiet)
        before = self.lock.read_text()
        with self.assertRaises(L.LockRefused) as cm:
            L.acquire("M9 work", "M9", os.getpid(), self.lock, force_stale=True, log=self.quiet)
        self.assertIn("'M8'", str(cm.exception))
        self.assertIn("M8 work", str(cm.exception))
        self.assertEqual(self.lock.read_text(), before)
        p = self.cli("acquire", "--purpose", "x", "--session", "M9")
        self.assertEqual(p.returncode, 1, p.stdout + p.stderr)
        self.assertIn("REFUSED", p.stdout)
        self.assertIn("M8 work", p.stdout)
        self.assertEqual(self.lock.read_text(), before)

    def test_exactly_one_of_many_simultaneous_takers_wins(self):
        procs = [subprocess.Popen(CLI + ["--lock", str(self.lock), "acquire", "--purpose", f"t{i}", "--session",
                                         f"s{i}", "--pid", str(os.getpid())], stdout=subprocess.PIPE,
                                  stderr=subprocess.PIPE, text=True) for i in range(8)]
        codes = [p.wait(60) for p in procs]
        for p in procs:
            p.stdout.close()
            p.stderr.close()
        self.assertEqual(sorted(codes), [0] + [1] * 7)
        self.assertEqual(sum("acquire" in x for x in self.log()), 1)

    def test_a_stale_lock_is_reported_and_only_force_stale_removes_it(self):
        L.acquire("died", "M9", dead_pid(), self.lock, log=self.quiet)
        before = self.lock.read_text()
        with self.assertRaises(L.LockRefused) as cm:
            L.acquire("next", "M8", os.getpid(), self.lock, log=self.quiet)
        self.assertTrue(cm.exception.stale)
        self.assertIn("STALE", str(cm.exception))
        self.assertEqual(self.lock.read_text(), before)
        p = self.cli("show")
        self.assertEqual(p.returncode, 3)
        p = self.cli("acquire", "--purpose", "next", "--session", "M8")
        self.assertEqual(p.returncode, 3)
        self.assertEqual(self.lock.read_text(), before)
        p = self.cli("acquire", "--purpose", "next", "--session", "M8", "--force-stale", "--pid", str(os.getpid()))
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertEqual(json.loads(self.lock.read_text())["session"], "M8")
        self.assertTrue(any("force-stale removed" in x and "died" in x for x in self.log()))

    def test_release_only_by_the_holder(self):
        L.acquire("w", "M8", os.getpid(), self.lock, log=self.quiet)
        for session, pid in (("M9", os.getpid()), ("M8", os.getpid() + 1)):
            with self.assertRaises(L.LockRefused):
                L.release(session, pid, self.lock)
            self.assertTrue(self.lock.exists())
        with self.assertRaises(L.LockRefused):                       # a live lock is no stale lock
            L.release("M9", None, self.lock, force_stale=True)
        self.assertTrue(L.release("M8", os.getpid(), self.lock, note="exit 0"))
        self.assertFalse(self.lock.exists())
        self.assertIn("note exit 0", self.log()[-1])
        self.assertFalse(L.release("M8", os.getpid(), self.lock))    # no lock: nothing to do
        p = self.cli("release", "--session", "M8")
        self.assertEqual(p.returncode, 0)
        self.assertIn("not held", p.stdout)

    def test_the_cli_default_pid_is_the_calling_shell(self):
        p = self.cli("acquire", "--purpose", "x", "--session", "M8", pid_shell=True)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        shell_pid = int(p.stdout.splitlines()[0])
        self.assertEqual(json.loads(self.lock.read_text())["pid"], shell_pid)

    def test_an_unreadable_lock_counts_as_held_then_stale_after_60_s(self):
        self.lock.write_text("")
        with self.assertRaises(L.LockRefused) as cm:
            L.acquire("x", "M8", os.getpid(), self.lock, log=self.quiet)
        self.assertFalse(cm.exception.stale)
        self.assertIn("unreadable", str(cm.exception))
        old = time.time() - 120
        os.utime(self.lock, (old, old))
        with self.assertRaises(L.LockRefused) as cm:
            L.acquire("x", "M8", os.getpid(), self.lock, log=self.quiet)
        self.assertTrue(cm.exception.stale)
        L.acquire("x", "M8", os.getpid(), self.lock, force_stale=True, log=self.quiet)
        self.assertTrue(L.held_by("M8", os.getpid(), self.lock))

    def test_cluster_lock_is_reentrant_and_released_at_the_end(self):
        with L.ClusterLock("outer", "M8", self.lock, log=self.quiet):
            with L.ClusterLock("inner", "M8", self.lock, log=self.quiet):
                self.assertTrue(L.held_by("M8", os.getpid(), self.lock))
            self.assertTrue(self.lock.exists())                    # the inner block does not release it
        self.assertFalse(self.lock.exists())
        with self.assertRaises(ValueError):
            with L.ClusterLock("boom", "M8", self.lock, log=self.quiet):
                raise ValueError("x")
        self.assertFalse(self.lock.exists())
        self.assertIn("note exception", self.log()[-1])

    def test_keep_leaves_the_lock_and_logs_why(self):
        with L.ClusterLock("w", "M8", self.lock, log=self.quiet) as lk:
            lk.keep = "the cluster is not healthy"
        self.assertTrue(L.held_by("M8", os.getpid(), self.lock))
        self.assertIn("kept", self.log()[-1])
        self.assertIn("not healthy", self.log()[-1])

    def test_show(self):
        self.assertEqual((self.cli("show").returncode, self.cli("show").stdout.strip()), (0, "free"))
        L.acquire("w", "M8", os.getpid(), self.lock, log=self.quiet)
        p = self.cli("show")
        self.assertEqual(p.returncode, 1)
        self.assertIn("held: session 'M8'", p.stdout)

    def test_the_env_names_another_lock_for_dry_runs(self):
        with unittest.mock.patch.dict(os.environ, {"MCP_HARNESS_CLUSTER_LOCK": str(self.lock)}):
            self.assertEqual(L.lock_path(), self.lock)
        with unittest.mock.patch.dict(os.environ, {"MCP_HARNESS_CLUSTER_LOCK": ""}):
            self.assertEqual(L.lock_path(), L.DEFAULT_LOCK)



if __name__ == "__main__":
    unittest.main()
