"""Installer A, offline: fake downloads, a fake model list, a temporary root and a temporary Hugging Face cache.
Expected messages are typed here as literals (plan section 4), not imported from the installer."""
import contextlib
import hashlib
import io
import json
import os
import shlex
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from installer import __main__ as cli  # noqa: E402
from installer import core, manifest as gen  # noqa: E402
from kafka_sre_rag.catalogue import CATALOGUE_NAMES, manifest_for  # noqa: E402

LOOP = "http://127.0.0.1:8000/v1"
RERANK_REV = "953dc6f6f85a1b2dbfca4c34a2796e7dde08d41e"
MODEL_REV = "696d436c404745a59f30e4939a658162b0a9e57f"
DATASET_REV = "d" * 40
ENTRIES_REPO = "owner/entries"
ENTRIES_REV = "e" * 40


def sha(b):
    return hashlib.sha256(b).hexdigest()


def write(path, data):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(data if isinstance(data, bytes) else data.encode())
    return path


class Release:
    """A tiny release: a 'remote' folder with index/, reranker/, catalogues/, model/ and a filled manifest."""

    def __init__(self, tmp):
        self.remote = Path(tmp) / "remote"
        self.chunks = b'{"id": "a"}\n{"id": "b"}\n'
        write(self.remote / "index/chunks.jsonl", self.chunks)
        write(self.remote / "index/SHA256SUMS", f"{sha(self.chunks)}  chunks.jsonl\n")
        self.rr = {"model.safetensors": b"rr-weights", "config.json": b"{}", "assets/tok.json": b"tok"}
        for n, b in self.rr.items():
            write(self.remote / "reranker" / n, b)
        for n in CATALOGUE_NAMES:
            write(self.remote / "catalogues" / (n + ".json"), '{"name": "%s"}' % n)
        info = manifest_for(self.remote / "catalogues")
        write(self.remote / "catalogues/CATALOGUES.json", json.dumps(info))
        self.cat_hash = info["catalogue_hash"]
        self.entries = b'{"id": "e1"}\n{"id": "e2"}\n{"id": "e3"}\n'
        write(self.remote / "entries/entries_index.jsonl", self.entries)
        self.record = json.dumps({"schema": 1, "file": "work/m7/kb/entries_index.jsonl", "sha256": sha(self.entries),
                                  "entries": 3}).encode()
        self.model = {"model-00001-of-00002.safetensors": b"w1", "model-00002-of-00002.safetensors": b"w2",
                      "config.json": b"{\"m\": 1}"}
        for n, b in self.model.items():
            write(self.remote / "model" / n, b)
        self.manifest = {
            "schema": 1, "release": "v4.0.1", "config": "RE", "runtime": {"tag": "v4.0.1"},
            "index": {"repo": "owner/index", "repo_type": "dataset", "revision": DATASET_REV, "file": "chunks.jsonl",
                      "install_to": "work/v3/chunks_s1.jsonl", "sha256": sha(self.chunks), "chunks": 2,
                      "sha256sums": {"chunks.jsonl": sha(self.chunks)}},
            "entries": {"file": "work/m7/kb/entries_index.jsonl", "sha256": sha(self.entries), "entries": 3,
                        "record": "kafka_sre_rag/kb_entries.json", "record_sha256": sha(self.record),
                        "source": {"kind": "hf_dataset", "repo": ENTRIES_REPO, "repo_type": "dataset",
                                   "revision": ENTRIES_REV, "file": "entries_index.jsonl", "folder": "entries"}},
            "reranker": {"repo": "BAAI/bge-reranker-v2-m3", "revision": RERANK_REV,
                         "files": {n: sha(b) for n, b in self.rr.items()}},
            "catalogues": {"dir": "work/m4/catalogues", "hash": self.cat_hash, "files": info["files"]},
            "model": {"repo": "mlx-community/gemma-4-31b-it-4bit", "revision": MODEL_REV,
                      "omlx_model_id": "gemma-4-31b-it-4bit", "files": {n: sha(b) for n, b in self.model.items()}},
            "launch": {"env": {"HF_HUB_OFFLINE": "1", "TRANSFORMERS_OFFLINE": "1"},
                       "argv": ["--backend", "openai", "--model", "gemma-4-31b-it-4bit", "--extra-body",
                                "{\"chat_template_kwargs\": {\"enable_thinking\": false}}", "--lookup-cards", "--kb-entries"]},
            "omlx_build": None,
        }


class FakeEnv(core.Env):
    """Downloads copy from the remote folder; hardware, the model list and subprocesses are fakes."""

    def __init__(self, root, rel, hf, models=("gemma-4-31b-it-4bit",), verify_rc=0, **kw):
        super().__init__(root, hf_cache=hf, **kw)
        self.rel, self.models, self.verify_rc = rel, list(models), verify_rc
        self.fetched, self.commands = [], []
        self.real_entries = False             # True: run the real fetch_entries (the test mocks hf_hub_download)
        self.arch, self.mem, self.disk = ("Darwin", "arm64"), 64.0, 500.0
        self.macos, self.py, self.pip_rc, self.venv_bad = (26, 1), (3, 13, 5), 0, []

    def machine(self):
        return self.arch

    def macos_version(self):
        return self.macos

    def python_version(self):
        return self.py

    def venv_problems(self):
        return list(self.venv_bad)

    def memory_gb(self):
        return self.mem

    def free_disk_gb(self, path):
        return self.disk

    def list_models(self):
        return self.models

    def fetch_index(self, dest, m):
        self.fetched.append("index")
        shutil.copytree(self.rel.remote / "index", dest, dirs_exist_ok=True)

    def fetch_entries(self, dest, m):
        self.fetched.append("entries")
        if self.real_entries:
            return super().fetch_entries(dest, m)
        write(dest, (self.rel.remote / "entries/entries_index.jsonl").read_bytes())

    def fetch_reranker(self, snapshot, m):
        self.fetched.append("reranker")
        shutil.copytree(self.rel.remote / "reranker", snapshot, dirs_exist_ok=True)

    def fetch_model(self, m):
        self.fetched.append("model")
        shutil.copytree(self.rel.remote / "model", self.model_dir, dirs_exist_ok=True)

    def fetch_catalogues(self, dest):
        self.fetched.append("catalogues")
        shutil.copytree(self.rel.remote / "catalogues", dest, dirs_exist_ok=True)

    def run(self, cmd, cwd=None, env=None):
        self.commands.append(cmd)
        if "venv" in cmd:
            (self.root / ".venv/bin").mkdir(parents=True, exist_ok=True)
            (self.root / ".venv/bin/python").write_text("")
        if "pip" in cmd and "install" in cmd and "--report" in cmd:       # pip's installation report: each wheel of the lock
            items = [{"metadata": {"name": n, "version": v},
                      "download_info": {"url": "https://files.invalid/x.whl",
                                        "archive_info": {"hash": "sha256=" + sorted(h)[0], "hashes": {"sha256": sorted(h)[0]}}}}
                     for n, v, h in core.read_lock(self.root).values()]
            write(self.root / "work/pip_report.json", json.dumps({"version": "1", "install": items}))
            return self.pip_rc
        return self.verify_rc if "verify" in cmd else 0


class Base(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.tmp, True)
        self.rel = Release(self.tmp)
        self.root = Path(self.tmp) / "root"
        self.root.mkdir()
        self.hf = Path(self.tmp) / "hf"
        write(self.root / "kafka_sre_rag/kb_entries.json", self.rel.record)     # tracked in the checkout
        self.lock_text = (f"# wheel: demo_a-1.0-py3-none-any.whl\ndemo-a==1.0 \\\n    --hash=sha256:{sha(b'wheel-a')}\n\n"
                          f"# wheel: demo_b-2.0-py3-none-any.whl\nDemo_B==2.0 \\\n    --hash=sha256:{sha(b'wheel-b')} \\\n"
                          f"    --hash=sha256:{sha(b'wheel-b2')}\n")
        write(self.root / "requirements.lock", self.lock_text)                    # tracked in the checkout
        self.mpath = write(Path(self.tmp) / "manifest.json", json.dumps(self.rel.manifest))
        p = mock.patch.dict(os.environ, {"OMLX_URL": LOOP}, clear=False)
        p.start()
        self.addCleanup(p.stop)
        os.environ.pop("OMLX_API_KEY", None)

    def env(self, **kw):
        return FakeEnv(self.root, self.rel, self.hf, **kw)

    def go(self, args, env=None, **kw):
        out, err = io.StringIO(), io.StringIO()
        env = env or self.env()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            rc = cli.main([*args, "--manifest", str(self.mpath), "--root", str(self.root)], env=env, reexec=False, **kw)
        return rc, out.getvalue(), err.getvalue(), env

    def install(self, env=None):
        rc, out, err, env = self.go([], env)
        self.assertEqual(rc, 0, out + err)
        return out, env

    def snap(self):
        return self.hf / "models--BAAI--bge-reranker-v2-m3" / "snapshots" / RERANK_REV


class HappyPath(Base):
    def test_install_runs_nine_steps_and_writes_installed_json(self):
        out, env = self.install()
        for n in range(1, 10):
            self.assertIn(f"[{n}/9]", out)
        self.assertEqual(sorted(env.fetched), ["catalogues", "entries", "index", "model", "reranker"])
        self.assertEqual((self.root / "work/v3/chunks_s1.jsonl").read_bytes(), self.rel.chunks)
        self.assertTrue((self.snap() / "assets/tok.json").is_file())
        info = json.loads((self.root / "work/INSTALLED.json").read_text())
        self.assertEqual(info["release"], "v4.0.1")
        self.assertNotIn(LOOP, json.dumps(info))
        self.assertIn([str(self.root / ".venv/bin/python"), "-m", "kafka_sre_rag", "verify"], env.commands)
        self.assertIn([str(self.root / ".venv/bin/python"), "-m", "pip", "install", "--isolated", "--require-hashes", "--only-binary",
                       ":all:", "--report", "work/pip_report.json", "-r", "requirements.lock"], env.commands)
        self.assertEqual(info["lock_sha256"], sha(self.lock_text.encode()))
        self.assertEqual(info["wheels"], {"Demo_B": sha(b"wheel-b"), "demo-a": sha(b"wheel-a")})

    def test_verify_failure_gives_error_code_2(self):
        rc, out, err, _ = self.go([], self.env(verify_rc=1))
        self.assertEqual(rc, 2)
        self.assertIn("verify", err)

    def test_check_passes_after_install(self):
        self.install()
        rc, out, err, _ = self.go(["check"])
        self.assertEqual((rc, err), (0, ""))

    def test_the_real_mirror_option_copies_and_verifies_in_place(self):
        env = core.Env(self.root, mirror=self.rel.remote, hf_cache=self.hf)
        env.machine, env.memory_gb, env.list_models = lambda: ("Darwin", "arm64"), lambda: 64.0, lambda: ["gemma-4-31b-it-4bit"]
        env.macos_version, env.python_version, env.venv_problems = lambda: (26, 1), lambda: (3, 13, 5), lambda: []
        fake = self.env()
        env.run = lambda cmd, cwd=None, env=None: fake.run(cmd)
        rc, out, err, _ = self.go([], env)
        self.assertEqual((rc, err), (0, ""))
        self.assertEqual(env.model_dir, self.rel.remote / "model")
        self.assertFalse((self.root / "models").exists())


class MirrorWithoutCatalogues(Base):
    def test_a_mirror_without_a_catalogues_folder_builds_them_from_the_pinned_sources(self):
        shutil.rmtree(self.rel.remote / "catalogues")
        env = core.Env(self.root, mirror=self.rel.remote, hf_cache=self.hf)
        calls = []
        env.run = lambda cmd, cwd=None, env=None: calls.append(cmd) or 0
        env.fetch_catalogues(self.root / "work/m4/catalogues")
        self.assertEqual([c[1] for c in calls], ["scripts/fetch_sources.py", "scripts/fetch_catalogue_sources.py",
                                                 "scripts/build_catalogues.py"])
        self.assertEqual(calls[0][2:], ["--only", *core.CATALOGUE_SOURCES])


class Messages(Base):
    """Each damaged asset, from a good install: the exact text, exit code 2, via `check` and via the launcher."""

    def setUp(self):
        super().setUp()
        self.install()

    def both(self, expected, **kw):
        rc, out, err, _ = self.go(["check"], self.env(**kw))
        self.assertEqual((rc, err.strip()), (2, expected))
        calls = []
        rc, out, err, _ = self.go(["launch"], self.env(**kw), execve=lambda *a: calls.append(a))
        self.assertEqual((rc, err.strip(), calls), (2, expected, []))     # chat never starts

    def test_index_missing(self):
        (self.root / "work/v3/chunks_s1.jsonl").unlink()
        self.both("error: the documentation index is missing (work/v3/chunks_s1.jsonl). "
                  "Run the installer again while online; answers need it.")

    def test_index_corrupt(self):
        p = self.root / "work/v3/chunks_s1.jsonl"
        p.write_bytes(self.rel.chunks[:-1] + b"X")
        self.both(f"error: the documentation index does not match this release (sha256 {sha(p.read_bytes())[:12]} "
                  f"instead of {sha(self.rel.chunks)[:12]}). Run the installer with --repair while online.")

    def test_entries_index_missing(self):
        (self.root / "work/m7/kb/entries_index.jsonl").unlink()
        self.both("error: the fact entries index is missing (work/m7/kb/entries_index.jsonl); the release configuration "
                  "needs it. Run the installer again while online.")

    def test_entries_index_wrong_hash(self):
        p = self.root / "work/m7/kb/entries_index.jsonl"
        p.write_bytes(self.rel.entries[:-2] + b"X\n")
        self.both(f"error: the fact entries index does not match this release (sha256 {sha(p.read_bytes())[:12]} "
                  f"instead of {sha(self.rel.entries)[:12]}). Run the installer with --repair while online.")

    def test_entries_record_changed(self):
        p = self.root / "kafka_sre_rag/kb_entries.json"
        p.write_bytes(self.rel.record + b" ")
        self.both(f"error: the entries record kafka_sre_rag/kb_entries.json does not match this release "
                  f"(sha256 {sha(p.read_bytes())[:12]} instead of {sha(self.rel.record)[:12]}). Restore it from the "
                  "release tag.")

    def test_reranker_missing(self):
        shutil.rmtree(self.hf)
        self.both("error: the reranker BAAI/bge-reranker-v2-m3 at revision 953dc6f6 is not in the local cache. "
                  "Run the installer again while online.")

    def test_reranker_other_revision(self):
        snaps = self.snap().parent
        self.snap().rename(snaps / ("a" * 40))
        self.both("error: the reranker in the local cache is revision aaaaaaaa, not 953dc6f6 of this release. "
                  "Run the installer with --repair while online.")

    def test_reranker_file_altered_is_a_new_message(self):
        (self.snap() / "config.json").write_bytes(b"{ }")
        self.both("error: config.json of the reranker BAAI/bge-reranker-v2-m3 does not match revision 953dc6f6 "
                  "(missing or sha256 differs). Run the installer with --repair while online.")

    def test_catalogues_missing(self):
        shutil.rmtree(self.root / "work/m4/catalogues")
        self.both("error: the reference catalogues are missing (work/m4/catalogues); the lookup cards need them. "
                  "Run the installer again while online.")

    def test_catalogues_mismatch(self):
        write(self.root / "work/m4/catalogues/kafka_config.json", "{}")
        got = manifest_for(self.root / "work/m4/catalogues")["catalogue_hash"]
        self.both(f"error: the reference catalogues do not match this release (hash {got[:12]} instead of "
                  f"{self.rel.cat_hash[:12]}). Run the installer with --repair while online.")

    def test_model_file_differs(self):
        write(self.root / "models/gemma-4-31b-it-4bit/model-00002-of-00002.safetensors", b"zz")
        self.both("error: model-00002-of-00002.safetensors of mlx-community/gemma-4-31b-it-4bit does not match "
                  "commit 696d436c (sha256 differs). Delete it and run the installer again.")

    def test_model_file_missing_is_a_new_message(self):
        (self.root / "models/gemma-4-31b-it-4bit/config.json").unlink()
        self.both("error: config.json of mlx-community/gemma-4-31b-it-4bit is missing (commit 696d436c). "
                  "Run the installer again while online.")

    def test_server_serves_another_model(self):
        self.both("error: the model server at OMLX_URL serves no model named gemma-4-31b-it-4bit. "
                  "Load it in oMLX, then try again.", models=["other-model"])

    def test_nothing_is_damaged_launch_starts_chat(self):
        calls = []
        rc, out, err, _ = self.go(["launch"], execve=lambda *a: calls.append(a))
        self.assertEqual((rc, len(calls)), (0, 1))


class MessagesOnInstall(Base):
    def test_corrupt_download_is_refused_and_leaves_no_index(self):
        write(self.rel.remote / "index/chunks.jsonl", b"tampered\n")
        rc, out, err, _ = self.go([])
        self.assertEqual(rc, 2)
        self.assertIn("the documentation index does not match this release", err)
        self.assertFalse((self.root / "work/v3/chunks_s1.jsonl").exists())

    def test_unreachable_server_stops_the_install(self):
        env = self.env()
        env.list_models = mock.Mock(side_effect=core.InstallError(core.msg_server_unreachable()))
        rc, out, err, _ = self.go([], env)
        self.assertEqual(rc, 2)
        self.assertEqual(env.fetched, [])


class Entries(Base):
    def test_a_wrong_hash_in_the_mirror_is_refused_and_leaves_no_entries_index(self):
        write(self.rel.remote / "entries/entries_index.jsonl", b"tampered\n")
        rc, out, err, _ = self.go([])
        self.assertEqual(rc, 2)
        self.assertIn("the fact entries index does not match this release", err)

    def download_env(self):
        env = self.env()
        env.real_entries = True                       # no mirror: the real fetch_entries, with hf_hub_download mocked
        return env

    def fake_download(self, content=None):
        """A stand-in for hf_hub_download that returns a file as the real one would (a path in a cache)."""
        data = self.rel.entries if content is None else content
        def download(**kw):
            self.download_calls.append(kw)
            return str(write(Path(self.tmp) / "hfcache" / "entries_index.jsonl", data))
        self.download_calls = []
        return mock.patch("huggingface_hub.hf_hub_download", side_effect=download)

    def test_without_a_mirror_the_entries_come_from_the_pinned_dataset_file(self):
        env = self.download_env()
        with self.fake_download():
            rc, out, err, _ = self.go([], env)
        self.assertEqual((rc, err), (0, ""), out)
        self.assertEqual(self.download_calls, [{"repo_id": ENTRIES_REPO, "filename": "entries_index.jsonl",
                                                "repo_type": "dataset", "revision": ENTRIES_REV}])
        self.assertEqual((self.root / "work/m7/kb/entries_index.jsonl").read_bytes(), self.rel.entries)

    def entries_line(self, out):
        lines = [l for l in out.splitlines() if l.startswith("[3/9] entries:")]
        self.assertEqual(len(lines), 1, out)
        return lines[0]

    def test_the_entries_step_says_where_the_file_came_from(self):
        env = self.download_env()
        with self.fake_download():
            rc, out, err, _ = self.go([], env)
        self.assertEqual(rc, 0, out + err)
        self.assertEqual(self.entries_line(out), f"[3/9] entries: downloaded from {ENTRIES_REPO} at {ENTRIES_REV[:8]}; "
                                                 "the hash and the tracked record agree")
        rc, out, err, _ = self.go([])                 # second run: the file is there and matches
        self.assertEqual(rc, 0, out + err)
        self.assertEqual(self.entries_line(out), "[3/9] entries: already installed and matching, skipped")

    def test_the_entries_step_says_when_the_file_was_copied_from_the_mirror(self):
        env = self.env()
        env.mirror = self.rel.remote                  # the fetch itself is the fake's copy from the remote folder
        rc, out, err, _ = self.go([], env)
        self.assertEqual(rc, 0, out + err)
        self.assertEqual(self.entries_line(out), "[3/9] entries: copied from the mirror; "
                                                 "the hash and the tracked record agree")

    def test_a_downloaded_file_with_the_wrong_hash_fails_closed(self):
        env = self.download_env()
        with self.fake_download(b"tampered\n"):
            rc, out, err, _ = self.go([], env)
        self.assertEqual(rc, 2)
        self.assertTrue(err.startswith("error: the fact entries index does not match this release (sha256 "), err)
        rc, out, err, _ = self.go(["check"])                         # the checker refuses it too, and no answer starts
        self.assertEqual(rc, 2)
        self.assertIn("does not match this release", err)

    def test_a_download_error_fails_closed_and_names_the_repository_and_revision(self):
        env = self.download_env()
        for exc in (OSError("network is unreachable"), ValueError("not found")):
            with mock.patch("huggingface_hub.hf_hub_download", side_effect=exc):
                rc, out, err, _ = self.go([], env)
            self.assertEqual(rc, 2)
            self.assertEqual(err.strip(), f"error: the fact entries index could not be downloaded from the dataset "
                             f"{ENTRIES_REPO} at revision {ENTRIES_REV[:8]}. Check the network connection and run the "
                             "installer again while online.")
            self.assertNotIn("network is unreachable", err)
            self.assertFalse((self.root / "work/m7/kb/entries_index.jsonl").exists())

    def test_no_network_use_in_the_mirror_path(self):
        env = core.Env(self.root, mirror=self.rel.remote, hf_cache=self.hf)
        env.machine, env.memory_gb, env.list_models = lambda: ("Darwin", "arm64"), lambda: 64.0, lambda: ["gemma-4-31b-it-4bit"]
        env.macos_version, env.python_version, env.venv_problems = lambda: (26, 1), lambda: (3, 13, 5), lambda: []
        fake = self.env()
        env.run = lambda cmd, cwd=None, env=None: fake.run(cmd)
        with mock.patch("huggingface_hub.hf_hub_download", side_effect=AssertionError("network")):
            rc, out, err, _ = self.go([], env)
        self.assertEqual((rc, err), (0, ""), out)
        self.assertEqual((self.root / "work/m7/kb/entries_index.jsonl").read_bytes(), self.rel.entries)

    def test_a_mirror_without_the_entries_file_refuses(self):
        (self.rel.remote / "entries/entries_index.jsonl").unlink()
        env = core.Env(self.root, mirror=self.rel.remote, hf_cache=self.hf)
        env.machine, env.memory_gb, env.list_models = lambda: ("Darwin", "arm64"), lambda: 64.0, lambda: ["gemma-4-31b-it-4bit"]
        env.macos_version, env.python_version, env.venv_problems = lambda: (26, 1), lambda: (3, 13, 5), lambda: []
        fake = self.env()
        env.run = lambda cmd, cwd=None, env=None: fake.run(cmd)
        rc, out, err, _ = self.go([], env)
        self.assertEqual(rc, 2)
        self.assertIn("the fact entries index is missing", err)

    def test_repair_replaces_a_wrong_entries_index(self):
        self.install()
        (self.root / "work/m7/kb/entries_index.jsonl").write_bytes(b"bad")
        rc, out, err, env = self.go([])
        self.assertEqual((rc, env.fetched), (2, []))
        rc, out, err, env = self.go(["--repair"])
        self.assertEqual((rc, err), (0, ""))
        self.assertIn("entries", env.fetched)

    def test_repair_downloads_missing_and_corrupt_entries_again(self):
        self.install()
        entries = self.root / "work/m7/kb/entries_index.jsonl"
        for damage in (lambda: entries.write_bytes(b"bad"), entries.unlink):
            damage()
            env = self.download_env()
            with self.fake_download():
                rc, out, err, _ = self.go(["--repair"], env)
            self.assertEqual((rc, err), (0, ""), out)
            self.assertEqual(len(self.download_calls), 1)
            self.assertEqual(entries.read_bytes(), self.rel.entries)

    def damage_read_only(self, path, data=b"bad"):
        path.chmod(0o644)
        path.write_bytes(data)
        path.chmod(0o444)                              # as an installed file is left on the user's disk

    def test_repair_replaces_a_changed_read_only_entries_file_from_the_download(self):
        self.install()
        entries = self.root / "work/m7/kb/entries_index.jsonl"
        mode = entries.stat().st_mode & 0o777
        self.damage_read_only(entries)
        env = self.download_env()
        with self.fake_download():
            rc, out, err, _ = self.go(["--repair"], env)
        self.assertEqual((rc, err), (0, ""), out + err)
        self.assertEqual(entries.read_bytes(), self.rel.entries)
        self.assertEqual(entries.stat().st_mode & 0o777, mode)
        self.assertEqual([p.name for p in entries.parent.iterdir()], ["entries_index.jsonl"])    # no temporary file left

    def test_repair_replaces_a_changed_read_only_entries_file_from_the_mirror(self):
        self.install()
        entries = self.root / "work/m7/kb/entries_index.jsonl"
        self.damage_read_only(entries)
        env = self.env()
        env.real_entries = True
        env.mirror = self.rel.remote
        rc, out, err, _ = self.go(["--repair"], env)
        self.assertEqual((rc, err), (0, ""), out + err)
        self.assertEqual(entries.read_bytes(), self.rel.entries)
        self.assertIn("copied from the mirror", out)

    def test_a_read_only_entries_file_that_is_a_link_is_replaced_and_the_target_untouched(self):
        self.install()
        entries = self.root / "work/m7/kb/entries_index.jsonl"
        target = Path(self.tmp) / "elsewhere.jsonl"
        write(target, b"bad")
        target.chmod(0o444)
        entries.unlink()
        entries.symlink_to(target)
        env = self.download_env()
        with self.fake_download():
            rc, out, err, _ = self.go(["--repair"], env)
        self.assertEqual((rc, err), (0, ""), out + err)
        self.assertFalse(entries.is_symlink())
        self.assertEqual(target.read_bytes(), b"bad")

    def test_repair_replaces_a_changed_read_only_index_file(self):
        self.install()
        chunks = self.root / "work/v3/chunks_s1.jsonl"
        self.damage_read_only(chunks, b"bad\n")
        rc, out, err, env = self.go(["--repair"])
        self.assertEqual((rc, err), (0, ""), out + err)
        self.assertEqual(chunks.read_bytes(), self.rel.chunks)
        self.assertIn("index", env.fetched)

    def test_copy_tree_replaces_read_only_files_and_keeps_the_source_mode(self):
        src, dst = Path(self.tmp) / "src", Path(self.tmp) / "dst"
        write(src / "sub/a.txt", b"new")
        write(dst / "sub/a.txt", b"old")
        (dst / "sub/a.txt").chmod(0o444)
        core.copy_tree(src, dst)
        self.assertEqual((dst / "sub/a.txt").read_bytes(), b"new")
        self.assertEqual((dst / "sub/a.txt").stat().st_mode & 0o777, (src / "sub/a.txt").stat().st_mode & 0o777)

    def test_template_has_the_entries_section_and_a_named_source(self):
        t = json.loads((ROOT / "installer/manifest_template.json").read_text())
        self.assertEqual(t["config"], "RE")
        self.assertIn("work/m7/kb/entries_index.jsonl", t["entries"]["file"])
        src = t["entries"]["source"]
        self.assertEqual((src["kind"], src["repo"], src["repo_type"], src["file"], src["folder"]),
                         ("hf_dataset", "aywengo/kafka-sre-fact-entries-v4", "dataset", "entries_index.jsonl", "entries"))
        self.assertIsNone(src["revision"])
        self.assertIsNone(t["entries"]["sha256"])


class Resume(Base):
    def test_second_run_skips_everything(self):
        self.install()
        out, env = self.install(self.env())
        self.assertEqual(env.fetched, [])
        self.assertEqual(out.count("skipped"), 6)
        self.assertEqual([c for c in env.commands if "pip" in c], [])

    def test_interrupted_run_fetches_only_what_is_missing(self):
        self.install()
        shutil.rmtree(self.hf)
        out, env = self.install(self.env())
        self.assertEqual(env.fetched, ["reranker"])

    def test_corrupt_is_not_overwritten_without_repair(self):
        self.install()
        p = self.root / "work/v3/chunks_s1.jsonl"
        p.write_bytes(b"bad")
        rc, out, err, env = self.go([])
        self.assertEqual((rc, env.fetched), (2, []))
        self.assertEqual(p.read_bytes(), b"bad")

    def test_repair_refetches_only_what_failed(self):
        self.install()
        (self.root / "work/v3/chunks_s1.jsonl").write_bytes(b"bad")
        write(self.root / "models/gemma-4-31b-it-4bit/config.json", b"nope")
        (self.root / "work/m7/kb/entries_index.jsonl").write_bytes(b"bad")
        (self.snap() / "model.safetensors").write_bytes(b"bad")
        shutil.rmtree(self.root / "work/m4/catalogues")
        sentinel = self.root / "models/gemma-4-31b-it-4bit/model-00001-of-00002.safetensors"
        before = sentinel.stat().st_mtime_ns
        rc, out, err, env = self.go(["--repair"])
        self.assertEqual((rc, err), (0, ""))
        self.assertEqual(sorted(env.fetched), ["catalogues", "entries", "index", "model", "reranker"])
        self.assertEqual(sentinel.stat().st_mtime_ns, before)           # the good weight file was not touched
        self.assertEqual((self.root / "models/gemma-4-31b-it-4bit/config.json").read_bytes(), b"{\"m\": 1}")

    def test_repair_on_a_good_install_fetches_nothing(self):
        self.install()
        rc, out, err, env = self.go(["--repair"])
        self.assertEqual((rc, env.fetched), (0, []))


class Preflight(Base):
    def test_non_loopback_url_warns_with_the_exact_text(self):
        os.environ["OMLX_URL"] = "http://models.example.invalid:8000/v1"
        rc, out, err, _ = self.go([])
        self.assertEqual(rc, 0)
        self.assertIn("warning: OMLX_URL is not on this machine; your questions and the retrieved documentation "
                      "will leave it.", out)
        self.assertNotIn("example.invalid", out + err)                  # the address is never printed

    def test_loopback_url_does_not_warn(self):
        for url in (LOOP, "http://localhost:8000/v1"):
            os.environ["OMLX_URL"] = url
            rc, out, err, _ = self.go([])
            self.assertEqual(rc, 0)
            self.assertNotIn("warning", out)

    def test_not_apple_silicon(self):
        env = self.env()
        env.arch = ("Linux", "x86_64")
        rc, out, err, _ = self.go([], env)
        self.assertEqual(rc, 2)
        self.assertIn("Apple Silicon", err)
        self.assertEqual(env.fetched, [])

    def test_too_little_memory_or_disk(self):
        for attr, val, word in (("mem", 16.0, "memory"), ("disk", 5.0, "free disk")):
            env = self.env()
            setattr(env, attr, val)
            rc, out, err, _ = self.go([], env)
            self.assertEqual(rc, 2)
            self.assertIn(word, err)

    def test_server_not_reachable_or_url_unset(self):
        os.environ.pop("OMLX_URL")
        real = core.Env(self.root, hf_cache=self.hf)
        with self.assertRaises(core.InstallError) as c:
            real.list_models()
        self.assertEqual(str(c.exception), core.msg_server_unreachable())
        self.assertIn("is not reachable", str(c.exception))


class Manifest(Base):
    def test_template_is_unfilled_and_a_real_run_refuses(self):
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            rc = cli.main(["check", "--manifest", str(ROOT / "installer/manifest_template.json"), "--root", str(self.root)],
                          env=self.env(), reexec=False)
        self.assertEqual(rc, 2)
        self.assertIn("the release manifest is not filled in", err.getvalue())

    def test_a_null_anywhere_refuses_not_skips(self):
        m = json.loads(json.dumps(self.rel.manifest))
        m["reranker"]["files"]["config.json"] = None
        write(self.mpath, json.dumps(m))
        rc, out, err, env = self.go([])
        self.assertEqual((rc, env.fetched), (2, []))
        self.assertIn("not filled in", err)

    def test_omlx_build_may_stay_null(self):
        core.load_manifest(self.mpath)

    def test_dry_run_prints_the_plan_without_network_or_writes(self):
        env = self.env()
        env.list_models = mock.Mock(side_effect=AssertionError("network"))
        with mock.patch("urllib.request.urlopen", side_effect=AssertionError("network")):
            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                rc = cli.main(["--dry-run", "--manifest", str(ROOT / "installer/manifest_template.json"),
                               "--root", str(self.root)], env=env, reexec=False)
        self.assertEqual(rc, 0)
        for n in range(1, 10):
            self.assertIn(f"[{n}/9]", out.getvalue())
        self.assertIn("nothing was downloaded", out.getvalue())
        self.assertEqual((env.fetched, env.commands, [q.name for q in self.root.iterdir()]), ([], [], ["kafka_sre_rag", "requirements.lock"]))   # only the tracked files of setUp

    def test_the_committed_manifest_is_filled_pins_the_entries_and_a_dataset_commit(self):
        m = core.load_manifest(ROOT / "installer" / core.LEGACY_MANIFEST_NAME)  # fails closed on any null
        self.assertEqual((m["config"], m["entries"]["sha256"][:8], m["entries"]["entries"]), ("RE", "9722a8f3", 7028))
        self.assertRegex(m["index"]["revision"], r"^[0-9a-f]{40}$")
        self.assertNotEqual(m["index"]["revision"], "main")
        self.assertIn("--kb-entries", m["launch"]["argv"])
        self.assertIn("--lookup-cards", m["launch"]["argv"])

    def test_install_sh_dry_run(self):
        import subprocess
        r = subprocess.run(["sh", str(ROOT / "install.sh"), "--dry-run"], capture_output=True, text=True,
                           env={**os.environ, "PYTHON": sys.executable})
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertIn("[9/9]", r.stdout)


class Generator(Base):
    def setUp(self):
        Base.setUp(self)                      # not super(): GeneratorB (B45) reuses this setUp without inheriting the tests
        self.template = json.loads((ROOT / "installer/manifest_template.json").read_text())
        self.snapdir = Path(self.tmp) / "hfsrc" / RERANK_REV
        shutil.copytree(self.rel.remote / "reranker", self.snapdir)
        self.configs = json.loads((ROOT / "eval/m7/release_test/configs.json").read_text())
        R = self.configs["RE"]
        R["entries"].update(sha256=sha(self.rel.entries), entries=3, record_sha256=sha(self.rel.record))
        self.entries_index = write(Path(self.tmp) / "ent/entries_index.jsonl", self.rel.entries)
        self.entries_record = write(Path(self.tmp) / "ent/kb_entries.json", self.rel.record)
        R["index"]["sha256"] = sha(self.rel.chunks)
        R["lookup_cards"]["catalogue_recorded_sha256"] = self.rel.cat_hash
        self.frozen = {"index": {"sha256": sha(self.rel.chunks), "chunks": 2},
                       "retrieval": {"reranker": {"model": "BAAI/bge-reranker-v2-m3", "revision": RERANK_REV}}}
        R["reranker"] = dict(self.frozen["retrieval"]["reranker"])

    def make(self, **over):
        args = dict(template=self.template, configs=self.configs, frozen=self.frozen,
                    index_dir=self.rel.remote / "index", dataset_revision=DATASET_REV,
                    reranker_snapshot=self.snapdir, catalogues_dir=self.rel.remote / "catalogues",
                    runtime_tag="v4.0.1", entries_index=self.entries_index, entries_record=self.entries_record,
                    entries_revision=ENTRIES_REV)
        args.update(over)
        return gen.generate(**args)

    def test_template_has_nulls_and_the_generator_fills_them_from_fixtures(self):
        self.assertTrue(core.find_nulls(self.template))
        m = self.make()
        self.assertEqual([p for p in core.find_nulls(m) if p not in core.OPTIONAL_NULL], [])
        R = self.configs["RE"]["model"]
        self.assertEqual((m["config"], m["entries"]["sha256"], m["entries"]["entries"]),
                         ("RE", sha(self.rel.entries), 3))
        self.assertIn("--kb-entries", m["launch"]["argv"])
        self.assertEqual(m["model"]["revision"], R["hf_repo_revision"])
        self.assertEqual(m["model"]["files"]["model-00004-of-00004.safetensors"],
                         R["sha256_weights"]["model-00004-of-00004.safetensors"])
        self.assertEqual(m["model"]["files"]["config.json"], R["sha256_config_json"])
        self.assertEqual(m["index"]["sha256"], sha(self.rel.chunks))
        self.assertEqual(m["index"]["revision"], DATASET_REV)
        self.assertEqual(m["entries"]["source"], {"kind": "hf_dataset", "repo": "aywengo/kafka-sre-fact-entries-v4",
                                                  "repo_type": "dataset", "revision": ENTRIES_REV,
                                                  "file": "entries_index.jsonl", "folder": "entries"})
        self.assertEqual(m["reranker"]["files"], {n: sha(b) for n, b in self.rel.rr.items()})
        self.assertEqual(m["catalogues"]["hash"], self.rel.cat_hash)
        self.assertEqual(m["launch"]["env"], {"HF_HUB_OFFLINE": "1", "TRANSFORMERS_OFFLINE": "1"})
        out = json.dumps(m)
        for p in (self.tmp, str(ROOT), os.path.expanduser("~")):
            self.assertNotIn(p, out)                                 # no absolute path in the manifest

    def test_generated_manifest_loads_in_the_installer(self):
        path = write(Path(self.tmp) / "gen.json", json.dumps(self.make()))
        self.assertEqual(core.load_manifest(path)["release"], "v4.0.1")

    def test_cli_writes_the_file(self):
        files = {"t": self.template, "c": self.configs, "f": self.frozen}
        a = []
        for k, v in files.items():
            a.append(str(write(Path(self.tmp) / (k + ".json"), json.dumps(v))))
        out = Path(self.tmp) / "out.json"
        with contextlib.redirect_stdout(io.StringIO()):
            rc = gen.main(["--template", a[0], "--configs", a[1], "--frozen", a[2],
                           "--index-dir", str(self.rel.remote / "index"), "--dataset-revision", DATASET_REV,
                           "--reranker-snapshot", str(self.snapdir), "--catalogues", str(self.rel.remote / "catalogues"),
                           "--runtime-tag", "v4.0.1", "--out", str(out),
                           "--entries-index", str(self.entries_index), "--entries-record", str(self.entries_record),
                           "--entries-revision", ENTRIES_REV])
        self.assertEqual(rc, 0)
        written = json.loads(out.read_text())
        self.assertEqual(written["runtime"]["tag"], "v4.0.1")
        self.assertEqual(written["entries"]["source"]["revision"], ENTRIES_REV)

    def test_the_generator_rejects_a_short_or_missing_entries_revision(self):
        for bad in ("short", ENTRIES_REV[:39], ENTRIES_REV + "0", "E" * 40, "", None):
            with self.assertRaises(gen.ManifestError, msg=repr(bad)):
                self.make(entries_revision=bad)
        files = {"t": self.template, "c": self.configs, "f": self.frozen}
        a = [str(write(Path(self.tmp) / (k + ".json"), json.dumps(v))) for k, v in files.items()]
        base = ["--template", a[0], "--configs", a[1], "--frozen", a[2],
                "--index-dir", str(self.rel.remote / "index"), "--dataset-revision", DATASET_REV,
                "--reranker-snapshot", str(self.snapdir), "--catalogues", str(self.rel.remote / "catalogues"),
                "--runtime-tag", "v4.0.1", "--out", str(Path(self.tmp) / "o.json"),
                "--entries-index", str(self.entries_index), "--entries-record", str(self.entries_record)]
        with contextlib.redirect_stderr(io.StringIO()) as err:
            self.assertEqual(gen.main([*base, "--entries-revision", "abc1234"]), 2)
        self.assertIn("40-character", err.getvalue())
        self.assertFalse((Path(self.tmp) / "o.json").exists())
        with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):      # the option is required
            gen.main(base)

    def test_every_disagreement_stops_the_generator(self):
        with self.assertRaises(gen.ManifestError):
            self.make(dataset_revision="short")
        self.frozen["index"]["sha256"] = "0" * 64
        with self.assertRaises(gen.ManifestError):
            self.make()
        self.frozen["index"]["sha256"] = sha(self.rel.chunks)
        self.configs["RE"]["lookup_cards"]["catalogue_recorded_sha256"] = "0" * 64
        with self.assertRaises(gen.ManifestError):
            self.make()
        self.configs["RE"]["lookup_cards"]["catalogue_recorded_sha256"] = self.rel.cat_hash
        self.entries_index.write_bytes(b"x\n")                      # entries index no longer matches record / configs
        with self.assertRaises(gen.ManifestError):
            self.make()

    def test_snapshot_folder_must_be_the_frozen_revision(self):
        other = Path(self.tmp) / "x" / ("b" * 40)
        shutil.copytree(self.snapdir, other)
        with self.assertRaises(gen.ManifestError):
            self.make(reranker_snapshot=other)


class GeneratorB(Base):
    """B45 (installer B, item 3): the runtime and dependencies blocks, `--check`, the release refusals. Fixtures only."""
    OLD, NEW = "a" * 40, "b" * 40
    LOCK = ("# a fixture lock\n"
            "alpha==1.0 \\\n    --hash=sha256:" + "1" * 64 + " \\\n    --hash=sha256:" + "2" * 64 + "\n"
            "beta==2.1.3 --hash=sha256:" + "3" * 64 + "\n")

    def setUp(self):
        Generator.setUp(self)
        self.pins_real = dict(self.configs["RE"]["runtime_files_sha256"])
        self.rt = Path(self.tmp) / "rtroot"
        for rel in self.pins_real:
            write(self.rt / rel, b"shipped " + rel.encode())
        self.pins = {rel: sha((self.rt / rel).read_bytes()) for rel in self.pins_real}
        self.configs["RE"]["runtime_files_sha256"] = dict(self.pins)
        self.main = "kafka_sre_rag/__main__.py"

    make = Generator.make

    def change(self, rel, data=b"changed after the measurement"):
        (self.rt / rel).write_bytes(data)
        return sha(data)

    def record(self, **over):
        rec = {"result": "TOTAL PASS: (a) 60/60 identical; (b) ok; (c) ok", "old_commit": self.OLD, "new_commit": self.NEW,
               "files": {rel: sha((self.rt / rel).read_bytes()) for rel in self.pins}}
        rec.update(over)
        return rec

    def lock(self, text=None):
        return write(Path(self.tmp) / "requirements.lock", self.LOCK if text is None else text)

    def b(self, **over):
        args = dict(runtime_root=self.rt, runtime_commit=self.NEW, release_name=gen.RELEASE_PLACEHOLDER)
        args.update(over)
        return self.make(**args)

    # ---- the runtime block
    def test_without_the_runtime_arguments_the_manifest_is_the_form_of_v4_0_1(self):
        m = self.make()
        self.assertNotIn("dependencies", m)
        self.assertEqual(m["runtime"], {"tag": "v4.0.1"})
        self.assertEqual(m["release"], "v4.0.1")
        for bad in (dict(lock=self.lock()), dict(release_name="v9.9.9"), dict(bytecheck=self.record()),
                    dict(python_versions=["3.13"])):
            with self.assertRaises(gen.ManifestError, msg=str(bad)):
                self.make(**bad)

    def test_the_runtime_block_names_the_commit_and_hashes_all_11_files_as_shipped(self):
        m = self.b()
        rt = m["runtime"]
        self.assertEqual((rt["tag"], rt["commit"], len(rt["files"])), ("v4.0.1", self.NEW, 11))
        self.assertEqual(rt["files"], dict(sorted(self.pins.items())))
        self.assertEqual(rt["differs_from_re_pin"], {})
        self.assertEqual(m["release"], gen.RELEASE_PLACEHOLDER)
        self.assertEqual(gen.verify_runtime(m, self.rt, self.pins), [])
        self.assertEqual([p for p in core.find_nulls(m) if p not in core.OPTIONAL_NULL], [])

    def test_a_file_that_differs_from_the_pin_carries_the_byte_check_result_and_commits(self):
        new = self.change(self.main)
        m = self.b(bytecheck=self.record())
        d = m["runtime"]["differs_from_re_pin"]
        self.assertEqual(list(d), [self.main])
        self.assertEqual(d[self.main], {"re_pin": self.pins[self.main], "shipped": new,
                                        "bytecheck": "TOTAL PASS: (a) 60/60 identical; (b) ok; (c) ok",
                                        "measured_commit": self.OLD, "checked_commit": self.NEW})
        self.assertEqual(m["runtime"]["files"][self.main], new)
        self.assertEqual(gen.verify_runtime(m, self.rt, self.pins), [])

    def test_a_differing_file_without_a_passing_matching_record_is_refused(self):
        self.change(self.main)
        for what, kw in (("no record", {}),
                         ("not a pass", dict(bytecheck=self.record(result="TOTAL FAIL: (a) 59/60 identical"))),
                         ("another commit", dict(bytecheck=self.record(new_commit="c" * 40))),
                         ("a short commit", dict(bytecheck=self.record(old_commit="a9c0cc0"))),
                         ("another file hash", dict(bytecheck=self.record(files={**self.record()["files"], self.main: "0" * 64}))),
                         ("a missing field", dict(bytecheck={"result": "TOTAL PASS: x"}))):
            with self.assertRaises(gen.ManifestError, msg=what):
                self.b(**kw)

    def test_the_commit_must_be_a_full_hash_and_every_pinned_file_must_exist(self):
        for bad in ("abc1234", "B" * 40, self.NEW + "0", ""):
            with self.assertRaises(gen.ManifestError, msg=repr(bad)):
                self.b(runtime_commit=bad)
        (self.rt / self.main).unlink()
        with self.assertRaises(gen.ManifestError):
            self.b()

    def test_the_runtime_hashes_are_cross_checked_against_the_files(self):
        self.change(self.main)
        m = self.b(bytecheck=self.record())
        self.assertEqual(gen.verify_runtime(m, self.rt, self.pins), [])
        rel = "kafka_sre_rag/prompts.py"
        original = (self.rt / rel).read_bytes()
        self.change(rel, b"edited after the manifest was made")                 # a shipped file changed
        self.assertTrue(any(rel in p for p in gen.verify_runtime(m, self.rt, self.pins)))
        self.change(rel, original)                                              # restored
        self.assertEqual(gen.verify_runtime(m, self.rt, self.pins), [])
        bad = json.loads(json.dumps(m))
        bad["runtime"]["files"][self.main] = "0" * 64                            # a hash that no file has
        self.assertTrue(gen.verify_runtime(bad, self.rt, self.pins))
        bad = json.loads(json.dumps(m))
        del bad["runtime"]["differs_from_re_pin"][self.main]                     # a difference that is not recorded
        self.assertTrue(any("exactly the files that differ" in p for p in gen.verify_runtime(bad, self.rt, self.pins)))
        bad = json.loads(json.dumps(m))
        bad["runtime"]["files"].pop("scripts/retrieve.py")
        self.assertTrue(any("exactly the files that RE pins" in p for p in gen.verify_runtime(bad, self.rt, self.pins)))

    def test_the_real_pinned_files_of_this_tree_are_the_known_three_or_equal_to_the_pin(self):
        configs = json.loads((ROOT / "eval/m7/release_test/configs.json").read_text())
        pins = configs["RE"]["runtime_files_sha256"]
        self.assertEqual(len(pins), 11)
        got = {rel: core.sha256_file(ROOT / rel) for rel in pins}
        differ = sorted(rel for rel in pins if got[rel] != pins[rel])
        # W46 and W48 recorded the first three. M9-4 adds causal retrieval, off by default, in retrieval.py.
        self.assertTrue(set(differ) <= {"kafka_sre_rag/__main__.py", "kafka_sre_rag/pipeline.py",
                                        "kafka_sre_rag/prompts.py", "kafka_sre_rag/retrieval.py"},
                        "a pinned file changed that W46, W48 and M9-4 did not record: " + ", ".join(differ))
        rec = {"result": "TOTAL PASS: fixture", "old_commit": self.OLD, "new_commit": self.NEW, "files": got}
        rt = gen.runtime_block(ROOT, pins, self.NEW, rec, "v4.0.1")
        self.assertEqual(sorted(rt["differs_from_re_pin"]), differ)
        self.assertEqual(rt["files"], dict(sorted(got.items())))

    # ---- the dependencies block
    def test_no_lock_says_lock_none_and_invents_no_pin(self):
        self.assertEqual(self.b()["dependencies"], {"lock": "none"})

    def test_a_lock_fills_the_block_from_the_file(self):
        lock = self.lock()
        d = self.b(lock=lock, python_versions=["3.12", "3.13"])["dependencies"]
        self.assertEqual(d, {"lock": "requirements.lock", "lock_sha256": sha(lock.read_bytes()), "packages": 2,
                             "python": ["3.12", "3.13"], "pip_flags": ["--isolated", "--require-hashes", "--only-binary", ":all:"]})
        self.assertEqual(gen.parse_lock(self.LOCK), [("alpha", "1.0", ["1" * 64, "2" * 64]), ("beta", "2.1.3", ["3" * 64])])

    def test_a_lock_that_pip_would_refuse_or_that_is_incomplete_is_refused(self):
        h = "--hash=sha256:" + "4" * 64
        for what, text in (("no hash", "alpha==1.0\n"), ("unpinned", f"alpha>=1.0 {h}\n"), ("an index line", f"--index-url x\nalpha==1.0 {h}\n"),
                           ("a short hash", "alpha==1.0 --hash=sha256:abc\n"), ("md5", "alpha==1.0 --hash=md5:" + "4" * 32 + "\n"),
                           ("twice", f"alpha==1.0 {h}\nAlpha==2.0 {h}\n"), ("empty", "# nothing\n"), ("cut", "alpha==1.0 \\\n")):
            with self.assertRaises(gen.ManifestError, msg=what):
                self.b(lock=self.lock(text), python_versions=["3.13"])
        for bad in (None, [], ["3"], ["three.13"]):
            with self.assertRaises(gen.ManifestError, msg=repr(bad)):
                self.b(lock=self.lock(), python_versions=bad)
        with self.assertRaises(gen.ManifestError):
            self.b(lock=Path(self.tmp) / "absent.lock", python_versions=["3.13"])
        with self.assertRaises(gen.ManifestError):
            self.b(python_versions=["3.13"])                                   # versions without a lock

    # ---- what is releasable
    def test_a_placeholder_name_and_no_lock_each_refuse_a_release_on_their_own(self):
        self.assertEqual(len(gen.release_problems(self.b())), 2)
        self.assertEqual(len(gen.release_problems(self.make())), 2)                       # v4.0.1's form: no runtime block, no lock
        lock = dict(lock=self.lock(), python_versions=["3.13"])
        only_name = gen.release_problems(self.b(**lock))
        self.assertEqual(len(only_name), 1)
        self.assertIn("placeholder", only_name[0])
        only_lock = gen.release_problems(self.b(release_name="v9.9.9"))
        self.assertEqual(len(only_lock), 1)
        self.assertIn("lock: none", only_lock[0])
        for bad in ("v9.9", "9.9.9", "v9.9.9+rc1", "x"):
            self.assertTrue(gen.release_problems(self.b(release_name=bad, **lock)), bad)
        self.assertEqual(gen.release_problems(self.b(release_name="v9.9.9", **lock)), [])

    def test_a_release_name_is_semver_with_an_optional_prerelease_and_no_build_metadata(self):
        lock = dict(lock=self.lock(), python_versions=["3.13"])
        for good in ("v5.0.0", "v5.0.0-preview.3", "v5.0.0-rc.1", "v10.2.3-rc.1.2", "v5.0.0-alpha-1"):
            self.assertTrue(gen.RELEASE_NAME_RE.fullmatch(good), good)
            self.assertEqual(gen.release_problems(self.b(release_name=good, **lock)), [], good)
        for bad in ("v5.0", "5.0.0", "v05.0.0", "v5.0.0-", "v5.0.0-preview..3", "v5.0.0-01", "v5.0.0+build.1",
                    "v5.0.0-preview/3", "v5.0.0-../x", "v5.0.0-rc.1+build", "v5.0.0-rc.1\n", "v5.0.0\n", " v5.0.0",
                    "v5.0.0-rc 1", "v\u0665.0.0", gen.RELEASE_PLACEHOLDER):
            self.assertIsNone(gen.RELEASE_NAME_RE.fullmatch(bad), bad)
            problems = gen.release_problems(self.b(release_name=bad, **lock))
            self.assertEqual(len(problems), 1, bad)
            self.assertIn("release name", problems[0])
        self.assertIsNone(gen.RELEASE_NAME_RE.fullmatch(""))
        empty = dict(self.b(release_name="v5.0.0", **lock), release="")
        self.assertTrue(gen.release_problems(empty))
        self.assertTrue(gen.release_problems(dict(empty, release=None)))

    def test_a_prerelease_name_gives_its_manifest_file_name(self):
        lock = dict(lock=self.lock(), python_versions=["3.13"])
        m = self.b(release_name="v5.0.0-preview.3", **lock)
        self.assertEqual(core.manifest_release_filename(m["release"]), "manifest_v5.0.0-preview.3.json")
        self.assertTrue(core.release_file_name_ok("manifest_v5.0.0-preview.3.json", m))
        self.assertFalse(core.release_file_name_ok("manifest_m9.json", m))
        self.assertFalse(core.release_file_name_ok("manifest_v5.0.0.json", m))

    # ---- --check
    def argv(self, *extra, lock=False, commit=True, name=gen.RELEASE_PLACEHOLDER):
        f = {}
        for k, v in {"t": self.template, "c": self.configs, "f": self.frozen}.items():
            f[k] = str(write(Path(self.tmp) / (k + ".json"), json.dumps(v)))
        a = ["--template", f["t"], "--configs", f["c"], "--frozen", f["f"], "--index-dir", str(self.rel.remote / "index"),
             "--dataset-revision", DATASET_REV, "--reranker-snapshot", str(self.snapdir),
             "--catalogues", str(self.rel.remote / "catalogues"), "--runtime-tag", "v4.0.1",
             "--entries-index", str(self.entries_index), "--entries-record", str(self.entries_record),
             "--entries-revision", ENTRIES_REV]
        if commit:
            a += ["--runtime-root", str(self.rt), "--runtime-commit", self.NEW, "--release-name", name]
        if lock:
            a += ["--lock", str(self.lock()), "--python-versions", "3.12,3.13"]
        return a + list(extra)

    def run_cli(self, argv):
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            rc = gen.main(argv)
        return rc, out.getvalue(), err.getvalue()

    def test_check_is_equal_on_the_fixtures_and_differs_on_any_one_changed_byte(self):
        path = Path(self.tmp) / "committed.json"
        rc, out, err = self.run_cli(self.argv("--out", str(path)))
        self.assertEqual(rc, 0, err)
        self.assertIn("not releasable", out)
        good = path.read_bytes()
        rc, out, err = self.run_cli(self.argv("--check", str(path)))
        self.assertEqual((rc, err), (0, ""))
        self.assertIn("byte for byte", out)
        self.assertEqual(path.read_bytes(), good)                               # --check writes nothing
        for i in sorted({0, 1, len(good) // 3, len(good) // 2, len(good) - 2, len(good) - 1}):
            path.write_bytes(good[:i] + bytes([good[i] ^ 1]) + good[i + 1:])
            rc, out, err = self.run_cli(self.argv("--check", str(path)))
            self.assertEqual(rc, 2, f"byte {i}")
            self.assertIn("differs from the manifest regenerated", err)
        for cut in (good[:-1], good + b"\n", good + b" ", b"", good.replace(b"\n", b"\r\n")):       # length and line ends count
            path.write_bytes(cut)
            self.assertEqual(self.run_cli(self.argv("--check", str(path)))[0], 2)
        path.unlink()
        rc, out, err = self.run_cli(self.argv("--check", str(path)))
        self.assertEqual(rc, 2)
        self.assertIn("does not exist", err)

    def test_first_difference_finds_every_single_byte_change(self):
        text = gen.render(self.b()).encode()
        self.assertIsNone(gen.first_difference(text, text))
        for i in range(len(text)):
            other = text[:i] + bytes([text[i] ^ 0x20]) + text[i + 1:]
            self.assertEqual(gen.first_difference(text, other)[0], i)

    def test_check_follows_the_inputs_not_the_file(self):
        path = Path(self.tmp) / "committed.json"
        self.assertEqual(self.run_cli(self.argv("--out", str(path)))[0], 0)
        self.change("kafka_sre_rag/retrieval.py", b"a shipped file changed after the manifest was written")
        rc, _, err = self.run_cli(self.argv("--check", str(path)))
        self.assertEqual(rc, 2)                                                # a changed pinned file with no byte check record: refused
        self.assertIn("retrieval.py differs from RE's pin", err)
        self.change("kafka_sre_rag/retrieval.py", (self.rt / "kafka_sre_rag/retrieval.py").read_bytes())
        (self.rt / "kafka_sre_rag/retrieval.py").write_bytes(b"shipped kafka_sre_rag/retrieval.py")
        self.assertEqual(self.run_cli(self.argv("--check", str(path)))[0], 0)    # restored: equal again
        rc, _, err = self.run_cli(self.argv("--check", str(path), name="v9.9.9"))   # another input, same file: differs
        self.assertEqual(rc, 2)
        self.assertIn("differs from the manifest regenerated", err)

    def test_a_release_build_refuses_even_when_the_bytes_are_equal(self):
        path = Path(self.tmp) / "committed.json"
        self.assertEqual(self.run_cli(self.argv("--out", str(path)))[0], 0)
        rc, _, err = self.run_cli(self.argv("--check", str(path), "--release-build"))
        self.assertEqual(rc, 2)
        self.assertIn("placeholder", err)
        self.assertIn("lock: none", err)
        o2 = Path(self.tmp) / "never.json"
        rc, _, err = self.run_cli(self.argv("--out", str(o2), "--release-build"))
        self.assertEqual(rc, 2)
        self.assertFalse(o2.exists())                                          # a refused release build writes nothing
        a = self.argv(lock=True, name="v9.9.9")                                 # a named release with its lock is releasable
        rc, _, err = self.run_cli([*a, "--out", str(path), "--release-build"])
        self.assertEqual((rc, err), (0, ""))
        self.assertEqual(self.run_cli([*a, "--check", str(path), "--release-build"])[0], 0)
        self.assertEqual(json.loads(path.read_text())["dependencies"]["packages"], 2)

    def test_the_released_v4_0_1_manifest_is_unchanged_and_the_installer_still_loads_it(self):
        self.assertEqual(core.sha256_file(ROOT / "installer/manifest_v4.0.1.json")[:8], "6245df83")
        m = core.load_manifest(ROOT / "installer/manifest_v4.0.1.json")
        self.assertNotIn("dependencies", m)
        self.assertEqual(m["runtime"], {"tag": "v4.0.1"})
        self.assertEqual(len(gen.release_problems(m)), 2)                       # it is v4.0.1's form: no runtime block, lock: none

    def test_the_shipped_manifest_of_v4_1_0(self):
        """B53 item 3: the committed manifest is named by D9 and D11, is releasable, and agrees with the files it describes."""
        self.assertEqual(core.LEGACY_MANIFEST_NAME, "manifest_v4.1.0.json")
        m = core.load_manifest(ROOT / "installer" / core.LEGACY_MANIFEST_NAME)
        self.assertEqual((m["release"], m["runtime"]["tag"], m["config"]), ("v4.1.0", "v4.1.0", "RE"))
        self.assertEqual(gen.release_problems(m), [])
        lock = ROOT / "requirements.lock"
        d = m["dependencies"]
        self.assertEqual(d, {"lock": "requirements.lock", "lock_sha256": core.sha256_file(lock), "packages": len(core.parse_lock(lock.read_text())),
                             "python": ["3.12", "3.13"], "pip_flags": ["--isolated", "--require-hashes", "--only-binary", ":all:"]})
        self.assertEqual(d["packages"], 67)
        self.assertEqual(d["pip_flags"], core.PIP_FLAGS)
        pins = json.loads((ROOT / "eval/m7/release_test/configs.json").read_text())["RE"]["runtime_files_sha256"]
        # M9-1 changed three of the runtime files on main after v4.1.0 (the safety gate). M9-4 changes retrieval.py
        # (causal retrieval, off by default). The manifest is checked against the files of the commit it records.
        shipped = Path(self.tmp) / "shipped"
        for rel in m["runtime"]["files"]:
            write(shipped / rel, subprocess.run(["git", "-C", str(ROOT), "show", f"{m['runtime']['commit']}:{rel}"],
                                                capture_output=True, check=True).stdout)
        self.assertEqual(gen.verify_runtime(m, shipped, pins), [])           # the 11 pinned files are as shipped
        self.assertEqual(sorted(x.split(":")[0] for x in gen.verify_runtime(m, ROOT, pins)),
                         ["kafka_sre_rag/__main__.py", "kafka_sre_rag/pipeline.py", "kafka_sre_rag/prompts.py",
                          "kafka_sre_rag/retrieval.py"])
        self.assertEqual(sorted(m["runtime"]["differs_from_re_pin"]),
                         ["kafka_sre_rag/__main__.py", "kafka_sre_rag/pipeline.py", "kafka_sre_rag/prompts.py"])
        self.assertRegex(m["runtime"]["commit"], r"^[0-9a-f]{40}$")
        self.assertEqual(core.load_manifest(ROOT / "installer/manifest_v4.1.0.json"), m)
        self.assertNotRegex(json.dumps(m), r"/Users/|/home/|/private/")

    def test_the_runtime_finds_the_installed_manifest_under_the_installers_name(self):
        from kafka_sre_rag import assets
        with tempfile.TemporaryDirectory() as t:
            root = Path(t)
            m = core.load_manifest(ROOT / "installer" / core.LEGACY_MANIFEST_NAME)
            write(root / "installer" / core.LEGACY_MANIFEST_NAME,
                  (ROOT / "installer" / core.LEGACY_MANIFEST_NAME).read_bytes())
            write(root / core.INSTALLED_REL, json.dumps({"release": m["release"], "manifest_sha256":
                  hashlib.sha256(json.dumps(m, sort_keys=True).encode()).hexdigest()}))
            self.assertEqual(assets.installed_manifest(root), m)

    def test_the_generated_b_manifest_loads_in_the_installer_and_has_no_path(self):
        m = self.b(lock=self.lock(), python_versions=["3.13"])
        path = write(Path(self.tmp) / "gen_b.json", gen.render(m))
        self.assertEqual(core.load_manifest(path)["runtime"]["commit"], self.NEW)
        for p in (self.tmp, str(ROOT), os.path.expanduser("~")):
            self.assertNotIn(p, path.read_text())


class Launcher(Base):
    def r_command(self):
        toks = shlex.split(json.loads((ROOT / "eval/m7/release_test/configs.json").read_text())["RE"]["ask_command"])
        i = toks.index("ask")
        return toks[:i], toks[i + 1:]

    def test_the_generator_derives_chat_flags_from_r(self):
        _, rest = self.r_command()
        argv, flags = gen.launch_argv(json.loads((ROOT / "eval/m7/release_test/configs.json").read_text())["RE"]["ask_command"])
        self.assertIn("--kb-entries", argv)
        self.assertEqual(argv, rest[:-1][:rest.index("--json")] + rest[rest.index("--json") + 1:-1])
        self.assertNotIn("--json", argv)
        self.assertEqual(flags["extra_body"], {"chat_template_kwargs": {"enable_thinking": False}})

    def test_launch_command_is_r_with_chat_and_offline_env(self):
        self.install()
        got = []
        rc, out, err, env = self.go(["launch"], execve=lambda path, argv, e: got.append((path, argv, e)))
        self.assertEqual(rc, 0)
        path, argv, e = got[0]
        py = str(self.root / ".venv/bin/python")
        self.assertEqual(argv[:4], [py, "-m", "kafka_sre_rag", "chat"])
        self.assertEqual(argv[4:], ["--backend", "openai", "--model", "gemma-4-31b-it-4bit", "--extra-body",
                                    "{\"chat_template_kwargs\": {\"enable_thinking\": false}}", "--lookup-cards", "--kb-entries"])
        self.assertEqual((e["HF_HUB_OFFLINE"], e["TRANSFORMERS_OFFLINE"]), ("1", "1"))

    def test_chat_parser_accepts_the_argv_and_gets_r_values(self):
        from kafka_sre_rag.__main__ import build_parser
        self.install()
        got = []
        self.go(["launch"], execve=lambda path, argv, e: got.append(argv))
        a = build_parser().parse_args(got[0][3:])
        self.assertEqual((a.cmd, a.backend, a.model, a.lookup_cards, a.json), ("chat", "openai", "gemma-4-31b-it-4bit", True, False))
        self.assertTrue(a.kb_entries)
        self.assertEqual(a.extra_body, {"chat_template_kwargs": {"enable_thinking": False}})
        self.assertEqual((a.profile, a.mode, a.k, a.check, a.revise, a.answer_profile), ("frozen", "default", "k6", False, False, None))

    def test_the_shell_launcher_sets_the_offline_variables(self):
        text = (ROOT / "kafka-sre.sh").read_text()
        self.assertIn("HF_HUB_OFFLINE=1", text)
        self.assertIn("TRANSFORMERS_OFFLINE=1", text)
        self.assertIn("-m installer launch", text)


class DependenciesB(Base):
    """Installer B, item 4: the hash-locked venv step, its marker, the Python and macOS bounds, the offline check of the venv and its
    repair of one package. Texts are typed as literals."""
    PIP = ["-m", "pip", "install", "--isolated", "--require-hashes", "--only-binary", ":all:", "--report", "work/pip_report.json",
           "-r", "requirements.lock"]

    def lock_sha(self):
        return sha(self.lock_text.encode())

    def pip_runs(self, env):
        return [c for c in env.commands if "pip" in c]

    def old_venv(self, marker_name, text="ok\n"):
        write(self.root / ".venv/bin/python", "")
        write(self.root / ".venv" / marker_name, text)
        write(self.root / ".venv/lib/python3.13/site-packages/old_pkg.py", "x = 1\n")

    def test_the_pip_command_is_the_locked_one(self):
        out, env = self.install()
        self.assertEqual([c[1:] for c in self.pip_runs(env)], [self.PIP])
        self.assertEqual((self.root / ".venv/.kafka_sre_lock_sha256").read_text(), self.lock_sha() + "\n")
        self.assertFalse((self.root / ".venv/.kafka_sre_lock_pending").exists())
        self.assertIn(f"[2/9] venv: done: 2 wheels installed from requirements.lock ({self.lock_sha()[:12]}); each one's sha256 is in the lock", out)
        self.assertNotIn("requirements.txt", " ".join(" ".join(c) for c in env.commands))

    def test_a_marker_of_installer_a_is_not_accepted_and_the_old_venv_is_set_aside_not_deleted(self):
        self.old_venv(".kafka_sre_requirements_ok")
        out, env = self.install()
        prev = [p for p in self.root.iterdir() if p.name.startswith(".venv.prev-")]
        self.assertEqual(len(prev), 1)
        self.assertTrue((prev[0] / "lib/python3.13/site-packages/old_pkg.py").is_file())          # kept, with its files
        self.assertTrue((prev[0] / ".kafka_sre_requirements_ok").is_file())
        self.assertFalse((self.root / ".venv/.kafka_sre_requirements_ok").exists())
        self.assertEqual(len(self.pip_runs(env)), 1)
        self.assertIn(f"the earlier .venv is kept as {prev[0].name}", out)
        self.assertTrue(env.commands[0][1:] == ["-m", "venv", ".venv"] or ["-m", "venv", ".venv"] in [c[1:] for c in env.commands])

    def test_a_venv_of_unknown_origin_or_another_lock_is_set_aside(self):
        for marker, text in ((None, None), (".kafka_sre_lock_sha256", "0" * 64 + "\n")):
            shutil.rmtree(self.root / ".venv", True)
            self.old_venv(marker or "something_else", text or "x")
            out, env = self.install(self.env())
            self.assertEqual((self.root / ".venv/.kafka_sre_lock_sha256").read_text(), self.lock_sha() + "\n")
            self.assertTrue(any(p.name.startswith(".venv.prev-") for p in self.root.iterdir()))
            shutil.rmtree(self.root / ".venv", True)

    def test_the_new_venv_comes_from_the_base_interpreter_not_from_the_one_being_set_aside(self):
        self.old_venv(".kafka_sre_requirements_ok")
        with mock.patch.object(sys, "_base_executable", "/base/python3.13", create=True):
            out, env = self.install()
        self.assertEqual([c for c in env.commands if c[1:] == ["-m", "venv", ".venv"]], [["/base/python3.13", "-m", "venv", ".venv"]])

    def test_a_venv_made_from_this_lock_is_skipped(self):
        self.install()
        out, env = self.install(self.env())
        self.assertEqual(self.pip_runs(env), [])
        self.assertIn(f"[2/9] venv: already done for the lock {self.lock_sha()[:12]}, skipped", out)
        self.assertFalse(any(p.name.startswith(".venv.prev-") for p in self.root.iterdir()))

    def test_pip_refusing_stops_the_installer_with_the_one_line_and_leaves_a_pending_marker(self):
        env = self.env()
        env.pip_rc = 1
        rc, out, err, env = self.go([], env)
        self.assertEqual(rc, 2)
        self.assertEqual(err.strip(), core.msg_pip_refused())
        self.assertEqual(err.strip(), "error: pip refused the dependencies (a hash does not match requirements.lock, or a requirement "
                         "has no hash), or could not fetch them. Nothing was installed. Run the installer again while online; if pip "
                         "names a hash, the package index no longer serves the file the lock was made from.")
        self.assertEqual(env.fetched, [])                                             # steps 3 to 9 never ran
        self.assertFalse((self.root / ".venv/.kafka_sre_lock_sha256").exists())
        self.assertTrue((self.root / ".venv/.kafka_sre_lock_pending").is_file())
        out, env2 = self.install(self.env())                                          # the next run reuses that venv
        self.assertFalse(any(p.name.startswith(".venv.prev-") for p in self.root.iterdir()))
        self.assertEqual(len(self.pip_runs(env2)), 1)
        self.assertTrue((self.root / ".venv/.kafka_sre_lock_sha256").is_file())

    def test_a_report_that_names_a_wheel_the_lock_does_not_hold_stops_the_install(self):
        env = self.env()
        real = env.run

        def run(cmd, cwd=None, env_=None):
            rc = real(cmd)
            if "--report" in cmd:
                data = json.loads((self.root / "work/pip_report.json").read_text())
                data["install"][0]["download_info"]["archive_info"]["hashes"]["sha256"] = "f" * 64
                (self.root / "work/pip_report.json").write_text(json.dumps(data))
            return rc
        env.run = run
        rc, out, err, _ = self.go([], env)
        self.assertEqual(rc, 2)
        self.assertIn("pip's report does not match requirements.lock (demo-a==1.0: the installed wheel's sha256 is not in the lock)", err)
        self.assertFalse((self.root / ".venv/.kafka_sre_lock_sha256").exists())

    def test_python_bounds_both_ends(self):
        for py, ok in (((3, 9, 6), False), ((3, 10, 14), False), ((3, 11, 9), False), ((3, 12, 0), True), ((3, 13, 5), True),
                       ((3, 13, 17), True), ((3, 14, 0), False), ((3, 15, 1), False)):
            env = self.env()
            env.py = py
            rc, out, err, _ = self.go([], env)
            found = ".".join(map(str, py))
            if ok:
                self.assertEqual(rc, 0, (py, err))
            else:
                self.assertEqual((rc, err.strip(), env.fetched, self.pip_runs(env)), (2, f"error: Python 3.12 or 3.13 is needed (found {found}). "
                                 "The measured package set needs Python 3.12 or newer, and a Python newer than 3.13 is not supported.", [], []), py)
            shutil.rmtree(self.root / ".venv", True)

    def test_macos_bound(self):
        for mac, ok in (((13, 6), False), ((14, 0), True), ((15, 2), True), ((26, 1), True), ((), True)):
            env = self.env()
            env.macos = mac
            rc, out, err, _ = self.go([], env)
            if ok:
                self.assertEqual(rc, 0, (mac, err))
            else:
                self.assertEqual((rc, err.strip()), (2, "error: macOS 14 or newer is needed (found 13.6)."))
            shutil.rmtree(self.root / ".venv", True)

    def test_the_lock_must_exist_and_be_a_lock(self):
        (self.root / "requirements.lock").unlink()
        rc, out, err, env = self.go([])
        self.assertEqual((rc, err.strip(), self.pip_runs(env)), (2, "error: requirements.lock is missing from this checkout. Restore it from the release tag.", []))
        write(self.root / "requirements.lock", "demo-a==1.0\n")                     # no hash
        rc, out, err, env = self.go([])
        self.assertEqual(rc, 2)
        self.assertIn("is not a hash lock", err)

    def test_the_dry_run_names_the_lock_and_the_ranges(self):
        rc, out, err, _ = self.go(["--dry-run"])
        self.assertIn("preflight: Apple Silicon, macOS >= 14, memory >= 32 GB, free disk >= 25 GB, Python 3.12 or 3.13", out)
        self.assertIn("pip install --require-hashes --only-binary :all: -r requirements.lock", out)

    # ---- the check of the venv and its repair
    def test_check_and_launcher_refuse_a_drifted_package_with_the_exact_text_and_no_chat(self):
        self.install()
        want = ("error: the Python package demo-a in .venv does not match the release lock (demo_a/x.py differs from its RECORD). "
                "Run the installer with --repair while online.")
        env = self.env()
        env.venv_bad = [("demo-a", "demo_a/x.py differs from its RECORD")]
        rc, out, err, _ = self.go(["check"], env)
        self.assertEqual((rc, err.strip()), (2, want))
        calls = []
        rc, out, err, _ = self.go(["launch"], env, execve=lambda *a: calls.append(a))
        self.assertEqual((rc, err.strip(), calls), (2, want, []))

    def test_repair_reinstalls_only_the_failing_package_with_its_own_hashes(self):
        self.install()
        env = self.env()
        env.venv_bad = [("Demo_B", "version 1.0 instead of 2.0")]
        real = env.run
        seen = []

        def run(cmd, cwd=None, env_=None):
            if "--force-reinstall" in cmd:
                seen.append((cmd, (self.root / cmd[-1]).read_text()))
                env.venv_bad = []
            return real(cmd)
        env.run = run
        rc, out, err, _ = self.go(["--repair"], env)
        self.assertEqual((rc, err), (0, ""))
        self.assertEqual(len(seen), 1)
        cmd, text = seen[0]
        self.assertEqual(cmd[1:-1], ["-m", "pip", "install", "--isolated", "--require-hashes", "--only-binary", ":all:", "--force-reinstall",
                                     "--no-deps", "-r"])
        self.assertEqual(text, f"Demo_B==2.0 --hash=sha256:{min(sha(b'wheel-b'), sha(b'wheel-b2'))} --hash=sha256:"
                               f"{max(sha(b'wheel-b'), sha(b'wheel-b2'))}\n")
        self.assertIn("repaired 1 package(s): Demo_B", out)
        self.assertFalse(list((self.root / "work").glob(".repair_*")))

    def test_repair_uninstalls_a_package_the_lock_does_not_hold(self):
        self.install()
        env = self.env()
        env.venv_bad = [("stray", "not in the lock")]
        real = env.run

        def run(cmd, cwd=None, env_=None):
            if "uninstall" in cmd:
                env.venv_bad = []
            return real(cmd)
        env.run = run
        rc, out, err, _ = self.go(["--repair"], env)
        self.assertEqual((rc, err), (0, ""))
        self.assertIn([str(self.root / ".venv/bin/python"), "-m", "pip", "uninstall", "-y", "stray"], env.commands)

    def test_repair_that_does_not_fix_it_fails_closed(self):
        self.install()
        env = self.env()
        env.venv_bad = [("demo-a", "demo_a/x.py differs from its RECORD")]
        rc, out, err, _ = self.go(["--repair"], env)
        self.assertEqual(rc, 2)
        self.assertIn("error: the Python package demo-a in .venv does not match the release lock", err)

    def test_after_a_rebuild_the_installer_executes_again_under_the_new_venv_whatever_sys_prefix_says(self):
        from installer import __main__ as m
        env = self.env()
        write(self.root / ".venv/bin/python", "")
        with mock.patch("os.execv") as ex:
            m.reexec_in_venv(env, ["--repair"], force=True)
            ex.assert_called_once_with(str(self.root / ".venv/bin/python"), [str(self.root / ".venv/bin/python"), "-m", "installer", "--repair"])
            ex.reset_mock()
            with mock.patch.object(sys, "prefix", str(self.root / ".venv")):
                m.reexec_in_venv(env, [], force=False)
            ex.assert_not_called()


class RealVenvCheck(unittest.TestCase):
    """core.venv_problems on a synthetic site-packages: names and versions, nothing extra or missing, RECORD hashes."""

    def setUp(self):
        import base64
        self.tmp = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.tmp, True)
        self.root = Path(self.tmp)
        self.sp = self.root / ".venv/lib/python3.13/site-packages"
        self.b64 = lambda b: base64.urlsafe_b64encode(hashlib.sha256(b).digest()).rstrip(b"=").decode()
        write(self.root / "requirements.lock", f"demo-a==1.0 \\\n    --hash=sha256:{'a' * 64}\n\nDemo_B==2.0 \\\n    --hash=sha256:{'b' * 64}\n")
        self.dist("demo_a", "1.0", {"demo_a/__init__.py": b"A = 1\n", "demo_a/x.py": b"X = 1\n"})
        self.dist("demo_b", "2.0", {"demo_b/__init__.py": b"B = 1\n"})
        self.dist("pip", "25.1.1", {"pip/__init__.py": b"P = 1\n"})

    def dist(self, name, version, files):
        di = f"{name}-{version}.dist-info"
        rows = [f"{n},sha256={self.b64(b)},{len(b)}" for n, b in files.items()]
        for n, b in files.items():
            write(self.sp / n, b)
        write(self.sp / di / "METADATA", f"Name: {name}\nVersion: {version}\n")
        write(self.sp / di / "RECORD", "\n".join(rows + ["../../../bin/tool,sha256=zzz,1", f"{di}/RECORD,,", "demo/__pycache__/x.pyc,,"]) + "\n")

    def test_a_good_venv_has_no_problem_and_pip_is_not_checked(self):
        self.assertEqual(core.venv_problems(self.root), [])
        (self.sp / "pip/__init__.py").write_bytes(b"changed")                       # pip is not part of the lock
        self.assertEqual(core.venv_problems(self.root), [])

    def test_one_changed_byte_names_the_package_and_the_file(self):
        (self.sp / "demo_a/x.py").write_bytes(b"X = 2\n")
        self.assertEqual(core.venv_problems(self.root), [("demo-a", "demo_a/x.py differs from its RECORD")])

    def test_a_missing_file_a_missing_package_a_version_and_an_extra_package(self):
        (self.sp / "demo_a/x.py").unlink()
        shutil.rmtree(self.sp / "demo_b-2.0.dist-info")
        self.dist("stray", "0.1", {"stray.py": b"1\n"})
        self.assertEqual(core.venv_problems(self.root), [("demo-a", "demo_a/x.py is missing"), ("Demo_B", "not installed"),
                                                         ("stray", "not in the lock")])
        shutil.rmtree(self.sp / "demo_a-1.0.dist-info")
        self.dist("demo_a", "1.1", {"demo_a/__init__.py": b"A = 1\n"})
        self.assertIn(("demo-a", "version 1.1 instead of 1.0"), core.venv_problems(self.root))

    def test_a_recorded_install_wheel_that_the_lock_does_not_hold_is_a_problem(self):
        write(self.root / "work/INSTALLED.json", json.dumps({"wheels": {"demo-a": "a" * 64, "Demo_B": "c" * 64}}))
        self.assertEqual(core.venv_problems(self.root), [("Demo_B", "the wheel recorded at install is not in the lock")])

    def test_no_venv_and_no_lock(self):
        shutil.rmtree(self.root / ".venv")
        with self.assertRaises(core.InstallError) as c:
            core.venv_problems(self.root)
        self.assertEqual(str(c.exception), "error: the virtual environment .venv is missing. Run the installer again while online.")
        (self.root / "requirements.lock").unlink()
        with self.assertRaises(core.InstallError) as c:
            core.venv_problems(self.root)
        self.assertEqual(str(c.exception), "error: requirements.lock is missing from this checkout. Restore it from the release tag.")


class PythonThreeNineSyntax(unittest.TestCase):
    """install.sh may run the installer under Apple's Python 3.9 to print the supported-range message: these files must parse there."""

    def test_the_installer_and_the_asset_module_parse_as_python_3_9(self):
        import ast
        for p in [*(ROOT / "installer").glob("*.py"), ROOT / "kafka_sre_rag/assets.py", ROOT / "kafka_sre_rag/offline.py"]:
            ast.parse(p.read_text(encoding="utf-8"), filename=str(p), feature_version=(3, 9))


class NewFilesOnly(unittest.TestCase):
    def test_no_secret_or_address_in_the_installer_files(self):
        import re
        for p in [*(ROOT / "installer").glob("*"), ROOT / "install.sh", ROOT / "kafka-sre.sh"]:
            if p.is_file():
                text = p.read_text()
                self.assertIsNone(re.search(r"\b\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3}\b", text.replace("127.0.0.1", "")), p)
                self.assertNotIn("/Users/", text, p)


if __name__ == "__main__":
    unittest.main()
