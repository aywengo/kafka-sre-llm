"""Installer B, schema 2 (configuration M9). Synthetic fixtures only: temporary folders, a fake model list,
no network, no model load. v4.1.0's manifest bytes stay the ones named in the brief."""
import contextlib
import hashlib
import io
import json
import os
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
from kafka_sre_rag import labels  # noqa: E402
from tests.test_installer import DATASET_REV, ENTRIES_REV, LOOP, MODEL_REV, RERANK_REV, FakeEnv, Release, sha, write  # noqa: E402

M9_ID = "kafka-sre-gemma4-31b-mlx-4bit"
V410_SHA = "b688a902433f79a6c346f20f07bdae1f2d6d3c97e3992ffda12a22c9d73189c7"


def git(repo, *args):
    cmd = ["git", "-c", "user.email=dev@example.com", "-c", "user.name=Dev", "-c", "commit.gpgsign=false",
           "-C", str(repo), *args]
    subprocess.run(cmd, check=True, capture_output=True)


def commit_sha(repo):
    return subprocess.run(["git", "-C", str(repo), "rev-parse", "HEAD"], check=True, capture_output=True,
                          text=True).stdout.strip()


class InstallBase(unittest.TestCase):
    """A schema-2 install into a temporary root. Frames are off unless a subclass turns them on."""

    frames = False

    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.tmp, True)
        self.root = self.tmp / "root"
        self.root.mkdir()
        self.hf = self.tmp / "hf"
        self.rel = Release(str(self.tmp))
        self.v3 = (json.dumps({"id": "a", "source": "demo", "path": "docs/a.md", "title": "A"}) + "\n").encode()
        write(self.rel.remote / "index/chunks.jsonl", self.v3)
        write(self.rel.remote / "index/SHA256SUMS", "%s  chunks.jsonl\n" % sha(self.v3))
        write(self.root / "sources.yaml", "sources:\n  - name: demo\n    ref: \"1.0\"\n")
        named = write(self.tmp / "chunks_s1.jsonl", self.v3)
        preview = self.tmp / "preview"
        core.derive_m9_index(named, sha(self.v3), self.root / "sources.yaml", preview)
        self.m9 = (preview / "chunks_m9.jsonl").read_bytes()
        self.pin = (preview / "INDEX_M9.json").read_bytes()
        self.onto = self._ontology()
        self.label = self._label()
        write(self.root / "kafka_sre_rag/label_m9.json", json.dumps(self.label))
        write(self.root / "kafka_sre_rag/kb_entries.json", self.rel.record)
        self.lock_text = ("demo-a==1.0 \\\n    --hash=sha256:%s\n" % sha(b"wheel-a"))
        write(self.root / "requirements.lock", self.lock_text)
        self.manifest = self._manifest()
        # A releasable install is refused unless the file is <root>/installer/manifest_<release>.json.
        self.mpath = write(self.root / "installer" / ("manifest_%s.json" % self.manifest["release"]),
                           json.dumps(self.manifest))
        p = mock.patch.dict(os.environ, {"OMLX_URL": LOOP}, clear=False)
        p.start()
        self.addCleanup(p.stop)
        os.environ.pop("OMLX_API_KEY", None)
        os.environ.pop("KSRE_ONTOLOGY_PATH", None)

    def _ontology(self):
        body = b"a: 1\n"
        rel = "operational/ownership.yaml"
        write(self.root / "kafka_sre_rag/ontology" / rel, body)
        prov = {"source_commit": "c" * 40, "files": {rel: sha(body)}}
        raw = json.dumps(prov).encode()
        write(self.root / "kafka_sre_rag/ontology/PROVENANCE.json", raw)
        return sha(raw), prov

    def _label(self):
        prov_sha, _ = self.onto
        return {"index": {"sha256": sha(self.m9), "chunks": 1, "header_format": "m9-header/1",
                          "pin_file": {"sha256": sha(self.pin)}, "base": {"sha256": sha(self.v3)}},
                "kb": {"frames": {"enabled": False, "reason": "pinned off in the install fixture"}},
                "gate": {"mode": "block", "retry_rule": "measured"},
                "ontology": {"provenance_sha256": prov_sha}}

    def _frames_block(self):
        return {"enabled": False, "reason": self.label["kb"]["frames"]["reason"]}

    def _manifest(self):
        m = {
            "schema": 2, "release": "v9.9.9", "config": "M9",
            "label": {"definition": "kafka_sre_rag/label_m9.json", "definition_sha256": sha(json.dumps(self.label).encode()),
                      "freeze": "v6-M9-test"},
            "runtime": {"tag": "v9.9.9", "commit": "a" * 40, "label_commit": "b" * 40,
                        "files": {"kafka_sre_rag/marker.py": "d" * 64}, "differs_from_label_pin": {}},
            "index": {"repo": "owner/index", "repo_type": "dataset", "revision": DATASET_REV, "file": "chunks.jsonl",
                      "install_to": "work/v3/chunks_s1.jsonl", "sha256": sha(self.v3), "chunks": 1,
                      "sha256sums": {"chunks.jsonl": sha(self.v3)}},
            "index_m9": {"how": "derived", "builder": "scripts/build_m9_index.py", "from": "index",
                         "install_to": "work/m9/index/chunks_m9.jsonl", "sha256": sha(self.m9), "chunks": 1,
                         "header_format": "m9-header/1",
                         "pin_file": {"install_to": "work/m9/index/INDEX_M9.json", "sha256": sha(self.pin)}},
            "entries": {"file": "work/m7/kb/entries_index.jsonl", "sha256": sha(self.rel.entries), "entries": 3,
                        "record": "kafka_sre_rag/kb_entries.json", "record_sha256": sha(self.rel.record),
                        "source": {"kind": "hf_dataset", "repo": "owner/entries", "repo_type": "dataset",
                                   "revision": ENTRIES_REV, "file": "entries_index.jsonl", "folder": "entries"}},
            "frames": self._frames_block(),
            "ontology": {"dir": "kafka_sre_rag/ontology", "provenance_sha256": self.onto[0],
                         "source_commit": "c" * 40, "files": self.onto[1]["files"]},
            "safety_gate": {"mode": "block", "retry_rule": "measured",
                            "label": {"mode": "block", "retry_rule": "measured"},
                            "rules_sha256": "e" * 64, "actions_sha256": "f" * 64, "equals_label": True},
            "prompts_sha256": {"SYSTEM_PROMPT": "1" * 64},
            "golden": {"tests/golden/prompts_m9.json": "2" * 64},
            "retrieval": {"header_prompt": False, "header_bm25": False, "header_rerank": False,
                          "causal_planner": False, "hybrid": False},
            "reranker": {"repo": "BAAI/bge-reranker-v2-m3", "revision": RERANK_REV,
                         "files": {n: sha(b) for n, b in self.rel.rr.items()}},
            "catalogues": {"dir": "work/m4/catalogues", "hash": self.rel.cat_hash,
                           "files": json.loads((self.rel.remote / "catalogues/CATALOGUES.json").read_text())["files"]},
            "model": {"build": "DWQ-4", "of": "dpo_e2", "repo": "aywengo/kafka-sre-gemma4-31b-mlx-4bit",
                      "revision": "f" * 40, "weights_commit": gen.M9_WEIGHTS_COMMIT,
                      "omlx_model_id": M9_ID, "files": {n: sha(b) for n, b in self.rel.model.items()},
                      "min_memory_gb": 32, "min_disk_gb": 25},
            "launch": {"env": {"HF_HUB_OFFLINE": "1", "TRANSFORMERS_OFFLINE": "1", "KSRE_LAUNCH_MARKER": "from-manifest"},
                       "argv": ["--config", "M9", "--backend", "openai", "--model", M9_ID, "--extra-body",
                                "{\"chat_template_kwargs\": {\"enable_thinking\": false}}", "--marker", "synthetic"]},
            "omlx_build": None,
            "dependencies": {"lock": "requirements.lock", "lock_sha256": sha(self.lock_text.encode()), "packages": 1,
                             "python": ["3.12", "3.13"], "pip_flags": ["--isolated", "--require-hashes", "--only-binary", ":all:"]},
        }
        return m

    def env(self, **kw):
        return M9Env(self.root, self.rel, self.hf, **kw)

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


class M9Env(FakeEnv):
    def __init__(self, root, rel, hf, **kw):
        super().__init__(root, rel, hf, models=(M9_ID,), **kw)
        self.real_frames = False

    def fetch_frames(self, dest, m):
        self.fetched.append("frames")
        if self.real_frames or self.mirror:
            return core.Env.fetch_frames(self, dest, m)
        src = self.rel.remote / "frames"
        Path(dest).mkdir(parents=True, exist_ok=True)
        for p in src.iterdir():
            if p.is_file():
                core.put_file(p, Path(dest) / p.name)


class Shape(unittest.TestCase):
    def test_v410_manifest_bytes_and_schema1_are_unchanged(self):
        raw = (ROOT / "installer/manifest_v4.1.0.json").read_bytes()
        self.assertEqual(hashlib.sha256(raw).hexdigest(), V410_SHA)
        self.assertEqual(json.loads(raw)["schema"], 1)
        self.assertNotIn(b"index_m9", raw)
        self.assertEqual(core.OPTIONAL_NULL, {"/omlx_build"})
        self.assertEqual(core.LEGACY_MANIFEST_NAME, "manifest_v4.1.0.json")
        self.assertEqual(core.DEFAULT_MANIFEST_NAME, "manifest_m9.json")

    def test_the_template_refuses_nulls_and_a_dry_run_still_has_nine_lines(self):
        path = ROOT / "installer/manifest_template_m9.json"
        text = path.read_text(encoding="utf-8")
        self.assertNotIn("/Users/", text)
        m = json.loads(text)
        self.assertEqual(m["schema"], 2)
        self.assertTrue(core.find_nulls(m))
        with self.assertRaises(core.InstallError) as cm:
            core.load_manifest(path)
        self.assertIn("the release manifest is not filled in", str(cm.exception))
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            rc = cli.main(["--dry-run", "--manifest", str(path), "--root", str(path.parent)])
        self.assertEqual(rc, 0, err.getvalue())
        for n in range(1, 10):
            self.assertIn("[%d/9]" % n, out.getvalue())
        self.assertIn("configuration M9", out.getvalue())
        self.assertIn("not filled in", out.getvalue())

    def test_frames_off_is_accepted_and_any_other_null_is_refused(self):
        base = InstallBase()
        base.setUp()
        self.addCleanup(shutil.rmtree, base.tmp, True)
        self.assertEqual([p for p in core.find_nulls(base.manifest) if p not in core.OPTIONAL_NULL], [])
        self.assertEqual(core.load_manifest(base.mpath)["frames"], base._frames_block())
        broken = json.loads(json.dumps(base.manifest))
        broken["retrieval"]["header_prompt"] = None
        path = write(base.tmp / "null.json", json.dumps(broken))
        with self.assertRaises(core.InstallError) as cm:
            core.load_manifest(path)
        self.assertIn("not filled in", str(cm.exception))

    def test_dwq4_table_is_the_published_one(self):
        self.assertEqual(gen.DWQ4_SHARDS, {
            "model-00001-of-00004.safetensors": "e0be348a1983de6a19c344d3c5c0421f59c85cb5de24163e8fc091983985d841",
            "model-00002-of-00004.safetensors": "e41c436a1fbf32bf10cd280f0f5687026bc63766493b93a9a0ecb6dcf45606f1",
            "model-00003-of-00004.safetensors": "c358c782007fb78250fda8b0eaac9f917a30b58e669659905c40d31560d3b935",
            "model-00004-of-00004.safetensors": "b5a46bf8c21bee64706bfd384c70c2176db8041d83da578e41045cbe5a67a058",
        })
        self.assertEqual(gen.M9_MODEL_ID, M9_ID)

    def test_a_releasable_manifest_must_be_named_for_its_release(self):
        """The committed default passes the name rule. A releasable fixture under another name fails it."""
        path = core.default_manifest_path()
        raw = json.loads(path.read_text(encoding="utf-8"))
        self.assertEqual(path.name, core.DEFAULT_MANIFEST_NAME)
        self.assertTrue(core.release_file_name_ok(path.name, raw))
        releasable = {"release": "v9.9.9", "runtime": {"commit": "a" * 40},
                      "dependencies": {"lock": "requirements.lock"}}
        self.assertEqual(gen.release_problems(releasable), [])
        self.assertFalse(core.release_file_name_ok("manifest_m9.json", releasable))
        self.assertFalse(core.release_file_name_ok("manifest.json", releasable))
        self.assertTrue(core.release_file_name_ok("manifest_v9.9.9.json", releasable))
        shipped = core.load_manifest(ROOT / "installer/manifest_v4.1.0.json")
        self.assertEqual(gen.release_problems(shipped), [])
        core.guard_releasable_install(ROOT, ROOT / "installer/manifest_v4.1.0.json", shipped)
        with self.assertRaises(core.InstallError) as cm:
            core.guard_releasable_install(ROOT, ROOT / "installer/manifest_m9.json", shipped)
        self.assertIn("labels.release_block()", str(cm.exception))
        self.assertIn("/healthz", str(cm.exception))
        old = core.load_manifest(ROOT / "installer/manifest_v4.0.1.json")
        self.assertTrue(gen.release_problems(old))
        core.guard_releasable_install(ROOT, Path("not-the-release-name.json"), old)


class Happy(InstallBase):
    def test_install_derives_the_index_writes_installed_json_and_check_reads_that_manifest(self):
        out, env = self.install()
        for n in range(1, 10):
            self.assertIn("[%d/9]" % n, out)
        self.assertIn("[3/9] frames: off (pinned off)", out)
        self.assertNotIn("frames", env.fetched)
        self.assertEqual((self.root / "work/m9/index/chunks_m9.jsonl").read_bytes(), self.m9)
        self.assertEqual((self.root / "work/m9/index/INDEX_M9.json").read_bytes(), self.pin)
        self.assertEqual((self.root / "work/v3/chunks_s1.jsonl").read_bytes(), self.v3)
        info = json.loads((self.root / "work/INSTALLED.json").read_text())
        self.assertEqual(info["config"], "M9")
        self.assertEqual(info["model_id"], M9_ID)
        self.assertIs(info["frames"], False)
        self.assertEqual(info["safety_gate"], {"mode": "block", "retry_rule": "measured"})
        self.assertEqual(info["label_sha256"], sha(json.dumps(self.label).encode()))
        self.assertEqual(info["runtime_commit"], "a" * 40)
        self.assertTrue(info["manifest"])
        rc, out, err, _ = self.go(["check"])
        self.assertEqual((rc, err), (0, ""), out)
        # The default manifest is v4.1.0. With no --manifest, check uses the one INSTALLED.json names.
        rc, out, err = cli_only(["check", "--root", str(self.root)], self.env())
        self.assertEqual(rc, 0, err)

    def test_a_second_run_does_not_derive_again(self):
        self.install()
        with mock.patch("installer.core.derive_m9_index", side_effect=AssertionError("derived again")):
            rc, out, err, env = self.go([])
        self.assertEqual(rc, 0, out + err)
        self.assertIn("M9 index already derived and matching, skipped", out)
        self.assertNotIn("index", env.fetched)

    def test_plan_has_nine_lines_and_names_configuration_m9_and_the_gate(self):
        lines = core.Installer(self.env(), self.manifest).plan()
        self.assertEqual(len(lines), 9)
        text = "\n".join(lines)
        self.assertIn("configuration M9", text)
        self.assertIn("safety gate block, measured", text)
        rc, out, err, _ = self.go(["--dry-run"])
        self.assertEqual(rc, 0, err)
        for n in range(1, 10):
            self.assertIn("[%d/9]" % n, out)

    def test_launch_argv_and_env_come_from_the_manifest(self):
        self.install()
        got = []
        rc, out, err, _ = self.go(["launch"], execve=lambda path, argv, e: got.append((argv, e)))
        self.assertEqual(rc, 0, out + err)
        argv, env = got[0]
        self.assertEqual(argv[4:], self.manifest["launch"]["argv"])
        self.assertEqual(env["HF_HUB_OFFLINE"], "1")
        self.assertEqual(env["TRANSFORMERS_OFFLINE"], "1")
        self.assertEqual(env["KSRE_LAUNCH_MARKER"], "from-manifest")

    def test_ksre_ontology_path_refuses_the_launch_and_not_check(self):
        self.install()
        os.environ["KSRE_ONTOLOGY_PATH"] = "somewhere"
        try:
            rc, _, err, _ = self.go(["check"])
            self.assertEqual(rc, 0, err)
            got = []
            rc, _, err, _ = self.go(["launch"], execve=lambda *a: got.append(a))
            self.assertEqual(rc, 2)
            self.assertIn("KSRE_ONTOLOGY_PATH", err)
            self.assertEqual(got, [])
        finally:
            os.environ.pop("KSRE_ONTOLOGY_PATH", None)

    def test_ontology_damage_makes_check_and_launch_exit_2(self):
        self.install()
        target = self.root / "kafka_sre_rag/ontology/operational/ownership.yaml"
        target.write_bytes(b"a: 2\n")
        rc, _, err, _ = self.go(["check"])
        self.assertEqual(rc, 2)
        self.assertIn("ownership.yaml", err)
        got = []
        rc, _, err, _ = self.go(["launch"], execve=lambda *a: got.append(a))
        self.assertEqual(rc, 2)
        self.assertEqual(got, [])

    def test_repair_of_a_changed_tracked_ontology_file_exits_2_and_fetches_nothing(self):
        self.install()
        name = "kafka_sre_rag/ontology/operational/ownership.yaml"
        target = self.root / name
        target.write_bytes(b"a: 2\n")
        want, got = sha(b"a: 1\n"), sha(b"a: 2\n")
        expected = ("error: %s does not match this release (sha256 %s instead of %s). "
                    "%s is part of the repository and the installer does not overwrite it. "
                    "Restore it with git checkout -- %s, or use a fresh clone of the release."
                    % (name, got[:12], want[:12], name, name))

        def refuse_network(*args, **kwargs):
            raise AssertionError("network")

        env = self.env()
        for attr in ("fetch_index", "fetch_entries", "fetch_reranker", "fetch_model", "fetch_catalogues", "fetch_frames"):
            setattr(env, attr, refuse_network)
        with mock.patch("urllib.request.urlopen", side_effect=AssertionError("network")):
            with mock.patch("installer.core.derive_m9_index", side_effect=AssertionError("rebuilt")):
                rc, out, err, env = self.go(["--repair"], env)
        self.assertEqual(rc, 2)
        self.assertEqual(err.strip(), expected)
        self.assertNotIn("--repair while online", err)
        self.assertNotIn("again while online", err)
        self.assertEqual(env.fetched, [])
        self.assertEqual(target.read_bytes(), b"a: 2\n")
        self.assertNotIn("downloaded", out)
        self.assertNotIn("derived by", out)

    def test_floors_and_the_server_model_come_from_the_manifest(self):
        self.manifest["model"]["min_memory_gb"] = 40
        self.manifest["model"]["min_disk_gb"] = 100
        self.mpath.write_text(json.dumps(self.manifest))
        env = self.env()
        env.mem, env.disk = 36.0, 500.0
        rc, _, err, _ = self.go([], env)
        self.assertEqual(rc, 2)
        self.assertIn("40 GB of memory or more is needed for %s" % M9_ID, err)
        env.mem, env.disk = 64.0, 50.0
        rc, _, err, _ = self.go([], env)
        self.assertEqual(rc, 2)
        self.assertIn("at least 100 GB", err)
        env.mem, env.disk = 64.0, 500.0
        env.models = ["other-model"]
        rc, _, err, _ = self.go([], env)
        self.assertEqual(rc, 2)
        self.assertIn("no model named %s" % M9_ID, err)

    def test_repair_redoes_only_the_m9_index(self):
        self.install()
        path = self.root / "work/m9/index/chunks_m9.jsonl"
        path.write_bytes(self.m9 + b" ")
        v3 = (self.root / "work/v3/chunks_s1.jsonl").read_bytes()
        rc, _, err, env = self.go([])
        self.assertEqual(rc, 2)
        self.assertIn("Run the installer with --repair", err)
        self.assertEqual(path.read_bytes(), self.m9 + b" ")
        self.assertNotIn("index", env.fetched)
        rc, out, err, env = self.go(["--repair"])
        self.assertEqual(rc, 0, out + err)
        self.assertEqual(path.read_bytes(), self.m9)
        self.assertEqual((self.root / "work/v3/chunks_s1.jsonl").read_bytes(), v3)
        self.assertNotIn("index", env.fetched)
        self.assertNotIn("entries", env.fetched)
        self.assertNotIn("model", env.fetched)

    def test_a_missing_m9_index_at_check_says_run_again_while_online(self):
        self.install()
        (self.root / "work/m9/index/chunks_m9.jsonl").unlink()
        rc, _, err, _ = self.go(["check"])
        self.assertEqual(rc, 2)
        self.assertIn("Run the installer again while online", err)

    def test_rel_that_differs_from_the_label_fails_check_only(self):
        self.install()
        label = json.loads((self.root / "kafka_sre_rag/label_m9.json").read_text())
        label["gate"]["mode"] = "annotate"
        write(self.root / "kafka_sre_rag/label_m9.json", json.dumps(label))
        rc, _, err, _ = self.go(["check"])
        self.assertEqual(rc, 2)
        self.assertIn("effective default", err)
        got = []
        rc, _, err, _ = self.go(["launch"], execve=lambda *a: got.append(a))
        self.assertEqual(rc, 0, err)
        self.assertEqual(len(got), 1)

    def test_null_label_gate_fields_use_annotate_and_measured(self):
        """Null label gate fields: the release-setting check uses annotate and measured.

        An Owner decision is set so a null label is not itself a refusal. The check then
        accepts a release setting of annotate and measured, and refuses block and measured.
        The installer hard-codes that pair, so it must stay the code default."""
        self.assertEqual(("annotate", "measured"), labels.code_default_pair())
        label = json.loads((self.root / "kafka_sre_rag/label_m9.json").read_text())
        label["gate"]["mode"] = None
        label["gate"]["retry_rule"] = None
        write(self.root / "kafka_sre_rag/label_m9.json", json.dumps(label))
        env = self.env()
        core.check_release_setting(env, {
            "schema": 2,
            "safety_gate": {"mode": "annotate", "retry_rule": "measured",
                            "owner_decision": "the code default"},
        })
        with self.assertRaises(core.InstallError) as caught:
            core.check_release_setting(env, {
                "schema": 2,
                "safety_gate": {"mode": "block", "retry_rule": "measured",
                                "owner_decision": "not the code default"},
            })
        self.assertIn("effective default", str(caught.exception))

    def test_re_model_is_installed_only_on_request(self):
        self.install()
        self.assertFalse((self.root / "models/gemma-4-31b-it-4bit").exists())
        self.assertTrue((self.root / "models" / M9_ID).is_dir())
        re_m = {"schema": 1, "release": "v4.1.0", "omlx_build": None,
                "model": {"repo": "mlx-community/gemma-4-31b-it-4bit", "revision": MODEL_REV,
                          "omlx_model_id": "gemma-4-31b-it-4bit",
                          "files": {n: sha(b) for n, b in self.rel.model.items()}}}
        path = write(self.tmp / "re.json", json.dumps(re_m))
        with mock.patch("installer.core.re_manifest_path", return_value=path):
            rc, out, err, _ = self.go(["--with-re-model"])
        self.assertEqual(rc, 0, out + err)
        self.assertTrue((self.root / "models/gemma-4-31b-it-4bit/config.json").is_file())
        self.assertIn("RE model installed on request", out)

    def test_a_frames_block_that_is_neither_on_nor_off_is_not_filled_in(self):
        self.manifest["frames"] = {"reason": "x"}
        self.mpath.write_text(json.dumps(self.manifest))
        rc, _, err, _ = self.go([])
        self.assertEqual(rc, 2)
        self.assertIn("the release manifest is not filled in", err)

    def test_an_explicit_manifest_wins_over_the_installed_record(self):
        self.install()
        alt = json.loads(json.dumps(self.manifest))
        alt["index"]["sha256"] = "0" * 64
        bad = write(self.tmp / "other.json", json.dumps(alt))
        rc, _, err = cli_only(["check", "--root", str(self.root), "--manifest", str(bad)], self.env())
        self.assertEqual(rc, 2)
        self.assertIn("does not match", err)
        rc, _, err = cli_only(["check", "--root", str(self.root)], self.env())
        self.assertEqual(rc, 0, err)
        got = []
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            rc = cli.main(["launch", "--root", str(self.root), "--manifest", str(bad)], env=self.env(),
                          reexec=False, execve=lambda *a: got.append(a))
        self.assertEqual(rc, 2)
        self.assertEqual(got, [])
        info = json.loads((self.root / "work/INSTALLED.json").read_text())
        info.pop("manifest")
        write(self.root / "work/INSTALLED.json", json.dumps(info))
        self.assertIsNone(core.named_manifest_path(self.root))
        fallback = core.manifest_for_installed(self.root, None)
        shipped = json.loads((ROOT / "installer/manifest_v4.1.0.json").read_text())
        self.assertEqual(fallback["schema"], shipped["schema"])
        self.assertEqual(fallback["release"], shipped["release"])
        honored = core.manifest_for_installed(self.root, str(self.mpath))
        self.assertEqual(honored["schema"], 2)
        self.assertEqual(honored["release"], "v9.9.9")

    def _re_manifest(self):
        return {"schema": 1, "release": "v4.1.0", "omlx_build": None,
                "model": {"repo": "mlx-community/gemma-4-31b-it-4bit", "revision": MODEL_REV,
                          "omlx_model_id": "gemma-4-31b-it-4bit",
                          "files": {n: sha(b) for n, b in self.rel.model.items()}}}

    def test_re_model_refuses_a_differing_file_when_another_is_missing(self):
        re_path = write(self.tmp / "re.json", json.dumps(self._re_manifest()))
        dest = self.root / "models" / "gemma-4-31b-it-4bit"
        dest.mkdir(parents=True)
        differing = dest / "config.json"
        differing.write_bytes(b"not-the-file")
        (dest / "model-00002-of-00002.safetensors").write_bytes(self.rel.model["model-00002-of-00002.safetensors"])
        env = self.env()
        inst = core.Installer(env, self.manifest, out=lambda text: None, with_re_model=True)
        with mock.patch("installer.core.re_manifest_path", return_value=re_path):
            with self.assertRaises(core.InstallError) as cm:
                inst.install_re_model()
        self.assertIn("sha256 differs", str(cm.exception))
        self.assertEqual(differing.read_bytes(), b"not-the-file")
        self.assertTrue((dest / "model-00002-of-00002.safetensors").is_file())
        self.assertFalse((dest / "model-00001-of-00002.safetensors").exists())
        self.assertNotIn("model", env.fetched)

    def test_re_model_with_a_mirror_refuses_before_touching_files(self):
        re_path = write(self.tmp / "re.json", json.dumps(self._re_manifest()))
        dest = self.root / "models" / "gemma-4-31b-it-4bit"
        dest.mkdir(parents=True)
        differing = dest / "config.json"
        differing.write_bytes(b"keep-me")
        env = self.env()
        env.mirror = self.rel.remote
        inst = core.Installer(env, self.manifest, out=lambda text: None, repair=True, with_re_model=True)
        with mock.patch("installer.core.re_manifest_path", return_value=re_path):
            with self.assertRaises(core.InstallError) as cm:
                inst.install_re_model()
        self.assertIn("--with-re-model cannot be used with --mirror", str(cm.exception))
        self.assertEqual(differing.read_bytes(), b"keep-me")
        self.assertNotIn("model", env.fetched)
        self.assertEqual(env.model_dir, self.root / "models" / "gemma-4-31b-it-4bit")

    def test_schema2_mirror_uses_the_small_disk_floor(self):
        env = self.env()
        inst = core.Installer(env, self.manifest, out=lambda text: None)
        self.assertEqual(inst._floors()[1], self.manifest["model"]["min_disk_gb"])
        env.mirror = self.rel.remote
        self.assertEqual(inst._floors(), (self.manifest["model"]["min_memory_gb"], core.MIN_DISK_GB_MIRROR, M9_ID))
        env.disk = 4.0
        inst.preflight()
        env.disk = 2.0
        with self.assertRaises(core.InstallError) as cm:
            inst.preflight()
        self.assertIn("at least %s GB" % core.MIN_DISK_GB_MIRROR, str(cm.exception))

    def test_an_empty_error_kind_is_not_repaired_by_deriving_or_fetching(self):
        self.manifest["index_m9"]["install_to"] = "/abs/chunks_m9.jsonl"
        env = self.env()
        inst = core.Installer(env, self.manifest, out=lambda text: None, repair=True)
        with mock.patch("installer.core.derive_m9_index", side_effect=AssertionError("derived")):
            with self.assertRaises(core.InstallError) as cm:
                inst.index_m9()
        self.assertEqual(cm.exception.kind, "")
        self.manifest["index_m9"]["install_to"] = "work/m9/index/chunks_m9.jsonl"
        self.manifest["frames"] = {"enabled": True, "install_to": "work/m9/frames", "file": "frames.jsonl",
                                   "sha256": "a" * 64, "count": 1, "record": "/etc/RECORD.json",
                                   "record_sha256": "b" * 64, "rules_version": "kbf-rules/3",
                                   "schema_sha256": "c" * 64}
        inst = core.Installer(env, self.manifest, out=lambda text: None, repair=True)
        with self.assertRaises(core.InstallError) as cm:
            inst.frames()
        self.assertEqual(cm.exception.kind, "")
        self.assertNotIn("frames", env.fetched)

    def test_verify_checks_the_ontology_once(self):
        _, env = self.install()
        inst = core.Installer(env, self.manifest, out=lambda text: None)
        with mock.patch("installer.core.assets.check_ontology", wraps=core.assets.check_ontology) as chk:
            inst.verify()
        self.assertEqual(chk.call_count, 1)


def cli_only(args, env):
    out, err = io.StringIO(), io.StringIO()
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        rc = cli.main(args, env=env, reexec=False)
    return rc, out.getvalue(), err.getvalue()


class FramesInstall(InstallBase):
    frames = True

    def setUp(self):
        super().setUp()
        sys.path.insert(0, str(ROOT / "scripts"))
        sys.path.insert(0, str(ROOT / "tests" / "fixtures" / "kb_frames"))
        import kb_build_frames as B  # noqa: E402
        import kb_frames_fixtures as F  # noqa: E402
        frames, drops, counts = B.build(F.entries(), B.Context(F.SOURCES, F.PIN, B.DictChunks(F.CH)))
        out = self.tmp / "built-frames"
        B.write_outputs(out, frames, drops, counts, {}, "2026-12-01T00:00:00Z")
        rec = json.loads((out / "RECORD.json").read_text())
        for name in (rec["file"], "RECORD.json"):
            write(self.rel.remote / "frames" / name, (out / name).read_bytes())
        write(self.root / "kafka_sre_rag/fact_frame.schema.json", (ROOT / "kafka_sre_rag/fact_frame.schema.json").read_bytes())
        self.frames_rec = rec
        self.frames_record = (out / "RECORD.json").read_bytes()
        self.frames_file = (out / rec["file"]).read_bytes()
        self.manifest["frames"] = {
            "enabled": True, "install_to": "work/m9/frames", "file": rec["file"], "sha256": sha(self.frames_file),
            "count": rec["frames"], "record": "RECORD.json", "record_sha256": sha(self.frames_record),
            "rules_version": rec["rules_version"], "schema_sha256": sha((self.root / "kafka_sre_rag/fact_frame.schema.json").read_bytes()),
            "source": {"kind": "hf_dataset", "repo": "owner/frames", "repo_type": "dataset", "revision": "a" * 40,
                       "folder": "frames"},
        }
        self.mpath.write_text(json.dumps(self.manifest))
        p = mock.patch("retrieve.reranker", side_effect=AssertionError("the real reranker was loaded"))
        p.start()
        self.addCleanup(p.stop)

    def test_frames_are_copied_from_the_mirror_checked_and_repaired_alone(self):
        env = core.Env(self.root, mirror=self.rel.remote, hf_cache=self.hf)
        env.machine = lambda: ("Darwin", "arm64")
        env.memory_gb = lambda: 64.0
        env.free_disk_gb = lambda path: 500.0
        env.list_models = lambda: [M9_ID]
        env.macos_version = lambda: (26, 1)
        env.python_version = lambda: (3, 13, 5)
        env.venv_problems = lambda: []
        fake = self.env()
        env.run = lambda cmd, cwd=None, env=None: fake.run(cmd)
        rc, out, err, _ = self.go([], env)
        self.assertEqual(rc, 0, out + err)
        self.assertIn("copied from the mirror", out)
        self.assertEqual((self.root / "work/m9/frames" / self.frames_rec["file"]).read_bytes(), self.frames_file)
        info = json.loads((self.root / "work/INSTALLED.json").read_text())
        self.assertIs(info["frames"], True)
        target = self.root / "work/m9/frames" / self.frames_rec["file"]
        good = target.read_bytes()
        target.write_bytes(good + b" ")
        m9 = (self.root / "work/m9/index/chunks_m9.jsonl").read_bytes()
        rc, _, err, _ = self.go([], env)
        self.assertEqual(rc, 2)
        self.assertIn("Run the installer with --repair", err)
        self.assertEqual((self.root / "work/m9/index/chunks_m9.jsonl").read_bytes(), m9)
        rc, out, err, _ = self.go(["--repair"], env)
        self.assertEqual(rc, 0, out + err)
        self.assertEqual(target.read_bytes(), good)
        self.assertEqual((self.root / "work/m9/index/chunks_m9.jsonl").read_bytes(), m9)

    def test_frames_are_fetched_when_there_is_no_mirror(self):
        env = self.env()
        env.real_frames = True
        calls = []

        def download(*args, **kw):
            if args:
                kw = dict(kw, repo_id=args[0])
            calls.append(kw)
            local = Path(kw["local_dir"])
            folder = local / "frames"
            folder.mkdir(parents=True)
            (folder / self.frames_rec["file"]).write_bytes(self.frames_file)
            (folder / "RECORD.json").write_bytes(self.frames_record)

        with mock.patch("huggingface_hub.snapshot_download", side_effect=download):
            rc, out, err, _ = self.go([], env)
        self.assertEqual(rc, 0, out + err)
        self.assertEqual(calls[0]["repo_id"], "owner/frames")
        self.assertEqual(calls[0]["revision"], "a" * 40)
        self.assertIn("downloaded from owner/frames", out)
        self.assertIn("frames", env.fetched)


class DefaultManifest(InstallBase):
    """The new-install default is the M9 manifest. An old v4.1.0 record still resolves to v4.1.0."""

    def test_a_fresh_install_defaults_to_the_m9_manifest(self):
        self.assertEqual(core.DEFAULT_MANIFEST_NAME, "manifest_m9.json")
        self.assertEqual(core.default_manifest_path(), ROOT / "installer/manifest_m9.json")
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            rc = cli.main(["--dry-run", "--root", str(self.root)], env=self.env(), reexec=False)
        self.assertEqual(rc, 0, err.getvalue())
        text = out.getvalue()
        self.assertIn("configuration M9", text)
        self.assertIn("[9/9]", text)
        self.assertIn("not filled in", text)
        help_text = cli.build_parser().format_help()
        self.assertIn("manifest_m9.json", help_text)
        self.assertIn("--with-re-model", help_text)

    def test_an_old_v410_record_still_loads_v410(self):
        write(self.root / "work/INSTALLED.json", json.dumps({"release": "v4.1.0"}))
        self.assertIsNone(core.named_manifest_path(self.root))
        loaded = core.manifest_for_installed(self.root, None)
        shipped = json.loads((ROOT / "installer/manifest_v4.1.0.json").read_text())
        self.assertEqual(loaded, shipped)
        self.assertEqual((loaded["schema"], loaded["release"]), (1, "v4.1.0"))

    def test_a_record_naming_the_m9_manifest_loads_it(self):
        write(self.root / "installer/manifest_m9.json", json.dumps(self.manifest))
        write(self.root / "work/INSTALLED.json", json.dumps({
            "release": "v9.9.9", "manifest": "installer/manifest_m9.json"}))
        loaded = core.manifest_for_installed(self.root, None)
        self.assertEqual(loaded["schema"], 2)
        self.assertEqual(loaded["release"], "v9.9.9")
        self.assertEqual(loaded["config"], "M9")

    def test_an_explicit_manifest_wins(self):
        self.install()
        info = json.loads((self.root / "work/INSTALLED.json").read_text())
        write(self.root / "installer/manifest_m9.json", self.mpath.read_text())
        info["manifest"] = "installer/manifest_m9.json"
        write(self.root / "work/INSTALLED.json", json.dumps(info))
        other = json.loads(json.dumps(self.manifest))
        other["index"]["sha256"] = "0" * 64
        bad = write(self.tmp / "other.json", json.dumps(other))
        rc, _, err = cli_only(["check", "--root", str(self.root), "--manifest", str(bad)], self.env())
        self.assertEqual(rc, 2)
        self.assertIn("does not match", err)
        rc, _, err = cli_only(["check", "--root", str(self.root)], self.env())
        self.assertEqual(rc, 0, err)

    def test_re_manifest_path_is_still_v410(self):
        path = core.re_manifest_path()
        self.assertEqual(path.name, "manifest_v4.1.0.json")
        self.assertEqual(path, ROOT / "installer" / core.LEGACY_MANIFEST_NAME)
        loaded = core.load_manifest(path)
        self.assertEqual((loaded["schema"], loaded["release"], loaded["config"]), (1, "v4.1.0", "RE"))

    def test_check_and_launch_follow_the_record(self):
        self.install()
        info = json.loads((self.root / "work/INSTALLED.json").read_text())
        write(self.root / "installer/manifest_m9.json", self.mpath.read_text())
        info["manifest"] = "installer/manifest_m9.json"
        write(self.root / "work/INSTALLED.json", json.dumps(info))
        rc, _, err = cli_only(["check", "--root", str(self.root)], self.env())
        self.assertEqual(rc, 0, err)
        got = []
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            rc = cli.main(["launch", "--root", str(self.root)], env=self.env(), reexec=False,
                          execve=lambda *a: got.append(a))
        self.assertEqual(rc, 0, err.getvalue())
        self.assertEqual(len(got), 1)
        info.pop("manifest")
        write(self.root / "work/INSTALLED.json", json.dumps(info))
        fallback = core.manifest_for_installed(self.root, None)
        self.assertEqual(fallback["release"], "v4.1.0")
        self.assertEqual(fallback["schema"], 1)
        rc, _, err = cli_only(["check", "--root", str(self.root)], self.env())
        self.assertEqual(rc, 2)
        self.assertNotIn("not filled in", err)
        got = []
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            rc = cli.main(["launch", "--root", str(self.root)], env=self.env(), reexec=False,
                          execve=lambda *a: got.append(a))
        self.assertEqual(rc, 2)
        self.assertEqual(got, [])

    def test_the_placeholder_is_refused_by_a_real_install(self):
        path = ROOT / "installer/manifest_m9.json"
        text = path.read_text(encoding="utf-8")
        self.assertIn("NOT RELEASABLE", text)
        self.assertNotIn("/Users/", text)
        self.assertNotIn("/home/", text)
        raw = json.loads(text)
        self.assertEqual(raw["schema"], 2)
        self.assertEqual(raw["release"], "NOT-RELEASABLE")
        self.assertTrue([p for p in core.find_nulls(raw) if p not in core.OPTIONAL_NULL])
        problems = gen.release_problems(raw)
        self.assertTrue(problems)
        self.assertTrue(any("placeholder" in p for p in problems))
        with self.assertRaises(core.InstallError) as cm:
            core.load_manifest(path)
        self.assertIn("not filled in", str(cm.exception))
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            rc = cli.main(["--root", str(self.root)], env=self.env(), reexec=False)
        self.assertEqual(rc, 2)
        self.assertIn("not filled in", err.getvalue())
        self.assertFalse((self.root / core.INSTALLED_REL).exists())


class ReleaseNamedInstall(InstallBase):
    """verify and /healthz read installer/manifest_<release>.json. A real install of anything else is refused."""

    def test_a_release_named_install_is_what_verify_and_healthz_read(self):
        from kafka_sre_rag import assets
        self.install()
        self.assertEqual(self.mpath.name, "manifest_%s.json" % self.manifest["release"])
        self.assertEqual(self.mpath.resolve(),
                         (self.root / "installer" / self.mpath.name).resolve())
        got = assets.installed_manifest(self.root)
        self.assertEqual(got, json.loads(self.mpath.read_text(encoding="utf-8")))
        self.assertEqual(got["release"], "v9.9.9")
        self.assertEqual(labels.release_block(self.root), self.manifest["safety_gate"])

    def test_a_misnamed_releasable_manifest_is_refused_before_anything_is_written(self):
        path = write(self.tmp / "manifest_m9.json", json.dumps(self.manifest))
        env = self.env()
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            rc = cli.main(["--manifest", str(path), "--root", str(self.root)], env=env, reexec=False)
        self.assertEqual(rc, 2)
        text = err.getvalue()
        self.assertIn("installer/manifest_v9.9.9.json", text)
        self.assertIn("verify", text)
        self.assertIn("labels.release_block()", text)
        self.assertIn("/healthz", text)
        self.assertNotIn("[1/9]", out.getvalue())
        self.assertFalse((self.root / core.INSTALLED_REL).exists())
        self.assertFalse((self.root / ".venv").exists())
        self.assertEqual(env.fetched, [])
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            rc = cli.main(["--dry-run", "--manifest", str(path), "--root", str(self.root)],
                          env=env, reexec=False)
        self.assertEqual(rc, 0, err.getvalue())
        self.assertIn("[9/9]", out.getvalue())
        self.assertIn("dry run: nothing was downloaded or written.", out.getvalue())
        self.assertFalse((self.root / core.INSTALLED_REL).exists())


class Schema1Still(unittest.TestCase):
    def test_a_schema1_install_still_checks_and_an_old_record_names_no_manifest(self):
        tmp = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, tmp, True)
        root = tmp / "root"
        root.mkdir()
        rel = Release(str(tmp))
        write(root / "kafka_sre_rag/kb_entries.json", rel.record)
        lock = "demo-a==1.0 \\\n    --hash=sha256:%s\n" % sha(b"wheel-a")
        write(root / "requirements.lock", lock)
        mpath = write(tmp / "manifest.json", json.dumps(rel.manifest))
        env = FakeEnv(root, rel, tmp / "hf")
        with mock.patch.dict(os.environ, {"OMLX_URL": LOOP}, clear=False):
            out, err = io.StringIO(), io.StringIO()
            with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
                rc = cli.main(["--manifest", str(mpath), "--root", str(root)], env=env, reexec=False)
            self.assertEqual(rc, 0, out.getvalue() + err.getvalue())
            info = json.loads((root / "work/INSTALLED.json").read_text())
            self.assertEqual(info["model_id"], "gemma-4-31b-it-4bit")
            self.assertNotIn("config", info)
            out, err = io.StringIO(), io.StringIO()
            with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
                rc = cli.main(["check", "--manifest", str(mpath), "--root", str(root)], env=env, reexec=False)
            self.assertEqual((rc, err.getvalue()), (0, ""))
            info.pop("manifest")
            write(root / "work/INSTALLED.json", json.dumps(info))
            out, err = io.StringIO(), io.StringIO()
            with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
                rc = cli.main(["check", "--manifest", str(mpath), "--root", str(root)], env=env, reexec=False)
            self.assertEqual(rc, 0, err.getvalue())


class Generator(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.tmp, True)
        self.repo = self.tmp / "repo"
        self.repo.mkdir()
        self.v3 = (json.dumps({"id": "a", "source": "demo", "path": "docs/a.md", "title": "A"}) + "\n").encode()
        sources = write(self.repo / "sources.yaml", "sources:\n  - name: demo\n    ref: \"1.0\"\n")
        named = write(self.tmp / "chunks_s1.jsonl", self.v3)
        index_dir = self.tmp / "index"
        write(index_dir / "chunks.jsonl", self.v3)
        write(index_dir / "SHA256SUMS", "%s  chunks.jsonl\n" % sha(self.v3))
        preview = self.tmp / "preview"
        core.derive_m9_index(named, sha(self.v3), sources, preview)
        self.m9_path = preview / "chunks_m9.jsonl"
        self.pin_path = preview / "INDEX_M9.json"
        body = b"a: 1\n"
        write(self.repo / "kafka_sre_rag/ontology/operational/ownership.yaml", body)
        prov = {"source_commit": "c" * 40, "source_repository": "https://example.invalid/onto",
                "files": {"operational/ownership.yaml": sha(body)}}
        write(self.repo / "kafka_sre_rag/ontology/PROVENANCE.json", json.dumps(prov))
        self.prov_sha = sha((self.repo / "kafka_sre_rag/ontology/PROVENANCE.json").read_bytes())
        actions = {"actions_sha256": "ab" * 32, "version": "safety-actions/1"}
        write(self.repo / "kafka_sre_rag/safety_actions.json", json.dumps(actions))
        write(self.repo / "kafka_sre_rag/marker.py", b"print(1)\n")
        write(self.repo / "scripts/retrieve.py", b"# retrieve\n")
        write(self.repo / "scripts/build_m9_index.py", b"# build\n")
        subprocess.run(["git", "init", "-b", "main", str(self.repo)], check=True, capture_output=True)
        git(self.repo, "add", "-A")
        git(self.repo, "commit", "-m", "label")
        self.label_commit = commit_sha(self.repo)
        self.runtime_commit = self.label_commit
        self.entries = b'{"id": "e1"}\n'
        self.record = json.dumps({"schema": 1, "file": "work/m7/kb/entries_index.jsonl", "sha256": sha(self.entries),
                                  "entries": 1}).encode()
        write(self.tmp / "entries_index.jsonl", self.entries)
        write(self.tmp / "kb_entries.json", self.record)
        self.rr = self.tmp / "snap" / RERANK_REV
        write(self.rr / "config.json", b"{}")
        from kafka_sre_rag.catalogue import CATALOGUE_NAMES, manifest_for
        for n in CATALOGUE_NAMES:
            write(self.tmp / "catalogues" / (n + ".json"), '{"name": "%s"}' % n)
        info = manifest_for(self.tmp / "catalogues")
        write(self.tmp / "catalogues/CATALOGUES.json", json.dumps(info))
        self.cat_hash = info["catalogue_hash"]
        self.model = self.tmp / "model"
        self.shards = {}
        for i in range(1, 5):
            name = "model-0000%d-of-00004.safetensors" % i
            blob = ("shard-%d" % i).encode()
            write(self.model / name, blob)
            self.shards[name] = sha(blob)
        write(self.model / "config.json", b"{}")
        self.shards_table = dict(self.shards)
        self.lock = write(self.tmp / "requirements.lock", "demo-a==1.0 \\\n    --hash=sha256:%s\n" % sha(b"wheel-a"))
        self.frames = self._frames_dir()
        self.label = self._label(False)
        self.label_path = write(self.tmp / "label_m9.json", json.dumps(self.label))
        self.template = json.loads((ROOT / "installer/manifest_template_m9.json").read_text())
        self.frozen = {"index": {"sha256": sha(self.v3), "chunks": 1},
                       "retrieval": {"reranker": {"model": "BAAI/bge-reranker-v2-m3", "revision": RERANK_REV}}}

    def _frames_dir(self):
        data = b'{"id": "f1"}\n'
        rec = {"file": "frames.jsonl", "sha256": sha(data), "frames": 1, "rules_version": "kbf-rules/3",
               "frame_schema_sha256": "5" * 64}
        folder = self.tmp / "frames"
        write(folder / "frames.jsonl", data)
        write(folder / "RECORD.json", json.dumps(rec))
        self.frame_sha = sha(data)
        self.frame_count = 1
        self.record_sha = sha((folder / "RECORD.json").read_bytes())
        return folder

    def _label(self, frames_on):
        frames = {"enabled": False, "reason": "pinned off in the generator fixture"}
        if frames_on:
            frames = {"enabled": True, "file_sha256": self.frame_sha, "count": self.frame_count,
                      "record_sha256": self.record_sha, "rules_version": "kbf-rules/3", "schema_sha256": "5" * 64}
        return {
            "index": {"sha256": sha(self.m9_path.read_bytes()), "chunks": 1, "header_format": "m9-header/1",
                      "pin_file": {"sha256": sha(self.pin_path.read_bytes())}, "base": {"sha256": sha(self.v3)}},
            "retrieval": {"header_prompt": False, "header_bm25": False, "header_rerank": False,
                          "causal_planner": False, "hybrid": False},
            "kb": {"frames": frames},
            "ontology": {"provenance_sha256": self.prov_sha},
            "gate": {"mode": "block", "retry_rule": "measured"},
            "prompts_sha256": {"SYSTEM_PROMPT": "1" * 64},
            "golden": {"tests/golden/prompts_m9.json": "2" * 64},
            "catalogue_hash": self.cat_hash,
        }

    def args(self, **over):
        kw = dict(template=self.template, label=self.label, frozen=self.frozen, index_dir=self.tmp / "index",
                  dataset_revision=DATASET_REV, reranker_snapshot=self.rr, catalogues_dir=self.tmp / "catalogues",
                  entries_index=self.tmp / "entries_index.jsonl", entries_record=self.tmp / "kb_entries.json",
                  entries_revision=ENTRIES_REV, m9_index=self.m9_path, m9_pin=self.pin_path, frames_off=True,
                  model_dir=self.model, model_revision="f" * 40, gate_mode="block", gate_retry="measured",
                  runtime_commit=self.runtime_commit, label_commit=self.label_commit, runtime_tag="v9.9.9",
                  release_name="v9.9.9", freeze="v6-M9-test", lock=self.lock, python_versions=["3.12", "3.13"],
                  repo=self.repo, label_path=self.label_path, shard_table=self.shards_table)
        kw.update(over)
        return kw

    def make(self, **over):
        return gen.generate_m9(**self.args(**over))

    def retarget(self, m9_raw, pin):
        """Point the label and the pin at a different M9 file, keeping the v3 base."""
        self.m9_path.write_bytes(m9_raw)
        pin["output_sha256"] = sha(m9_raw)
        pin["rows"] = sum(1 for line in m9_raw.splitlines() if line.strip())
        pin["round_trip"] = True
        self.pin_path.write_text(json.dumps(pin))
        self.label["index"]["sha256"] = sha(m9_raw)
        self.label["index"]["chunks"] = pin["rows"]
        self.label["index"]["pin_file"]["sha256"] = sha(self.pin_path.read_bytes())
        self.frozen["index"]["chunks"] = pin["rows"]

    def restore_index(self):
        core.derive_m9_index(self.tmp / "chunks_s1.jsonl", sha(self.v3), self.repo / "sources.yaml", self.tmp / "preview")
        self.m9_path = self.tmp / "preview" / "chunks_m9.jsonl"
        self.pin_path = self.tmp / "preview" / "INDEX_M9.json"
        self.frozen["index"]["chunks"] = 1

    def refuses(self, message, **kw):
        with self.assertRaises(gen.ManifestError) as cm:
            self.make(**kw)
        self.assertIn(message, str(cm.exception), str(cm.exception))

    def test_frames_off_builds_a_schema2_manifest_with_no_null_but_omlx_build(self):
        m = self.make()
        self.assertEqual([p for p in core.find_nulls(m) if p not in core.OPTIONAL_NULL], [])
        self.assertEqual(m["schema"], 2)
        self.assertEqual(m["config"], "M9")
        self.assertIsNone(m["omlx_build"])
        self.assertEqual(m["frames"], {"enabled": False, "reason": self.label["kb"]["frames"]["reason"]})
        self.assertEqual(m["model"]["omlx_model_id"], M9_ID)
        self.assertIn("--config", m["launch"]["argv"])
        self.assertIn("M9", m["launch"]["argv"])
        self.assertIn(M9_ID, m["launch"]["argv"])
        self.assertEqual(m["retrieval"]["hybrid"], False)
        self.assertEqual(m["prompts_sha256"]["SYSTEM_PROMPT"], "1" * 64)
        self.assertEqual(m["ontology"]["files"]["operational/ownership.yaml"],
                         sha(b"a: 1\n"))
        self.assertEqual(m["safety_gate"]["equals_label"], True)
        self.assertNotIn("owner_decision", m["safety_gate"])
        self.assertEqual(m["runtime"]["differs_from_label_pin"], {})
        self.assertIn("kafka_sre_rag/marker.py", m["runtime"]["files"])
        self.assertIn("scripts/retrieve.py", m["runtime"]["files"])
        self.assertIn("scripts/build_m9_index.py", m["runtime"]["files"])
        self.assertEqual(m["index"]["sha256"], sha(self.v3))
        self.assertNotEqual(m["index_m9"]["sha256"], m["index"]["sha256"])
        text = json.dumps(m)
        self.assertNotIn(str(self.tmp), text)
        self.assertNotIn("/Users/", text)

    def test_frames_on_copies_the_record(self):
        self.label = self._label(True)
        m = self.make(frames_off=False, frames_dir=self.frames, frames_repo="owner/frames", frames_revision="a" * 40)
        self.assertEqual(m["frames"]["sha256"], self.frame_sha)
        self.assertEqual(m["frames"]["count"], 1)
        self.assertEqual(m["frames"]["source"]["revision"], "a" * 40)
        self.assertTrue(m["frames"]["enabled"] is True)

    def test_frames_off_copies_the_label_reason(self):
        reason = "G5 FAIL accepted by Owner ruling under W195 (2)"
        self.label["kb"]["frames"] = {"enabled": False, "reason": reason}
        m = self.make()
        self.assertEqual(m["frames"], {"enabled": False, "reason": reason})

    def test_frames_off_without_a_reason_is_refused(self):
        for bad in ({"enabled": False},
                    {"enabled": False, "reason": None},
                    {"enabled": False, "reason": ""},
                    {"enabled": False, "reason": "  \n"},
                    {"enabled": False, "reason": 3}):
            self.label["kb"]["frames"] = dict(bad)
            self.refuses("label kb.frames.reason is missing")

    def test_frames_on_stays_unchanged(self):
        self.label = self._label(True)
        self.assertNotIn("reason", self.label["kb"]["frames"])
        m = self.make(frames_off=False, frames_dir=self.frames, frames_repo="owner/frames", frames_revision="a" * 40)
        self.assertEqual(m["frames"]["enabled"], True)
        self.assertNotIn("reason", m["frames"])
        self.assertEqual(m["frames"]["sha256"], self.frame_sha)
        self.assertEqual(m["frames"]["count"], 1)
        self.assertEqual(m["frames"]["record"], "RECORD.json")
        self.assertEqual(m["frames"]["rules_version"], "kbf-rules/3")
        self.assertEqual(m["frames"]["schema_sha256"], "5" * 64)
        self.assertEqual(m["frames"]["source"]["revision"], "a" * 40)

    def test_a_differing_runtime_file_needs_a_passing_byte_check(self):
        (self.repo / "kafka_sre_rag/marker.py").write_bytes(b"print(2)\n")
        git(self.repo, "add", "-A")
        git(self.repo, "commit", "-m", "runtime")
        self.runtime_commit = commit_sha(self.repo)
        with self.assertRaises(gen.ManifestError) as cm:
            self.make()
        self.assertIn("no passing byte-check record", str(cm.exception))
        shipped = sha(b"print(2)\n")
        rec = {"result": "TOTAL PASS: synthetic", "old_commit": self.label_commit, "new_commit": self.runtime_commit,
               "files": {"kafka_sre_rag/marker.py": shipped}}
        m = self.make(bytecheck=rec)
        diff = m["runtime"]["differs_from_label_pin"]
        self.assertEqual(list(diff), ["kafka_sre_rag/marker.py"])
        self.assertEqual(diff["kafka_sre_rag/marker.py"]["shipped"], shipped)
        self.assertEqual(diff["kafka_sre_rag/marker.py"]["checked_commit"], self.runtime_commit)
        self.assertTrue(diff["kafka_sre_rag/marker.py"]["bytecheck"].startswith("TOTAL PASS:"))

    def test_every_refusal(self):
        self.refuses("equals the v3 file", m9_index=self.tmp / "chunks_s1.jsonl")

        saved = self.label["index"]["sha256"]
        self.label["index"]["sha256"] = "e" * 64
        self.refuses("differs from the label record")
        self.label["index"]["sha256"] = saved

        pin = json.loads(self.pin_path.read_text())
        pin["output_sha256"] = "e" * 64
        self.pin_path.write_text(json.dumps(pin))
        self.label["index"]["pin_file"]["sha256"] = sha(self.pin_path.read_bytes())
        self.refuses("differs from the pin file")
        self.restore_index()
        self.label = self._label(False)

        bare = dict(json.loads(self.v3.decode()))
        bare["extra"] = 1
        self.retarget((json.dumps(bare) + "\n").encode(), json.loads(self.pin_path.read_text()))
        self.refuses("lacks header")
        self.restore_index()
        self.label = self._label(False)

        bad = bytearray(self.m9_path.read_bytes())
        bad[bad.find(b"demo")] = ord("x")
        self.retarget(bytes(bad), json.loads(self.pin_path.read_text()))
        self.refuses("round trip fails")
        self.restore_index()
        self.label = self._label(False)

        self.label["kb"]["frames"]["enabled"] = None
        self.refuses("neither on nor off")
        self.label = self._label(False)

        self.label = self._label(True)
        flipped = bytearray((self.frames / "frames.jsonl").read_bytes())
        flipped[0] ^= 0x01
        (self.frames / "frames.jsonl").write_bytes(bytes(flipped))
        self.refuses("sha256 differs from the record", frames_off=False, frames_dir=self.frames,
                     frames_repo="owner/frames", frames_revision="a" * 40)
        self.frames = self._frames_dir()
        self.label = self._label(True)
        rec = json.loads((self.frames / "RECORD.json").read_text())
        rec["frames"] = 99
        (self.frames / "RECORD.json").write_text(json.dumps(rec))
        self.refuses("count differs from the record", frames_off=False, frames_dir=self.frames,
                     frames_repo="owner/frames", frames_revision="a" * 40)
        self.label = self._label(False)

        self.label["ontology"]["provenance_sha256"] = "d" * 64
        self.refuses("PROVENANCE.json differs")
        self.label = self._label(False)

        self.refuses("no --owner-decision", gate_mode="annotate")

        argv = [t for t in self.template["launch"]["argv"] if t not in ("--config", "M9")]
        self.template["launch"]["argv"] = argv
        self.refuses("lacks --config M9")
        self.template["launch"]["argv"] = ["--config", "M9", "--model", "other"]
        self.refuses("lacks the model id")
        self.template["launch"]["argv"] = ["--config", "M9", "--backend", M9_ID]
        self.refuses("lacks the model id")
        self.template = json.loads((ROOT / "installer/manifest_template_m9.json").read_text())

        self.refuses("safety gate mode", gate_mode="sideways", owner_decision="the Owner said so")
        self.refuses("safety retry rule", gate_retry="twice", owner_decision="the Owner said so")
        self.refuses("label path", label_path=None)

        self.refuses("DWQ-4", shard_table=None)

    def test_the_cli_refuses_a_shard_and_writes_nothing(self):
        out = self.tmp / "out.json"
        argv = ["--label", str(self.label_path), "--frozen", str(write(self.tmp / "frozen.json", json.dumps(self.frozen))),
                "--index-dir", str(self.tmp / "index"), "--dataset-revision", DATASET_REV,
                "--reranker-snapshot", str(self.rr), "--catalogues", str(self.tmp / "catalogues"),
                "--entries-index", str(self.tmp / "entries_index.jsonl"), "--entries-record", str(self.tmp / "kb_entries.json"),
                "--entries-revision", ENTRIES_REV, "--m9-index", str(self.m9_path), "--m9-pin", str(self.pin_path),
                "--frames-off", "--model-dir", str(self.model), "--model-revision", "f" * 40,
                "--gate-mode", "block", "--gate-retry", "measured", "--runtime-commit", self.runtime_commit,
                "--label-commit", self.label_commit, "--runtime-tag", "v9.9.9", "--release-name", "v9.9.9",
                "--freeze", "v6-M9-test", "--lock", str(self.lock), "--python-versions", "3.12,3.13",
                "--repo", str(self.repo), "--out", str(out)]
        err = io.StringIO()
        with contextlib.redirect_stderr(err):
            rc = gen.main(argv)
        self.assertEqual(rc, 2)
        self.assertIn("DWQ-4", err.getvalue())
        self.assertFalse(out.exists())

    def _m9_cli(self, release_name="v9.9.9", release_build=False):
        argv = ["--label", str(self.label_path),
                "--frozen", str(write(self.tmp / "frozen.json", json.dumps(self.frozen))),
                "--index-dir", str(self.tmp / "index"), "--dataset-revision", DATASET_REV,
                "--reranker-snapshot", str(self.rr), "--catalogues", str(self.tmp / "catalogues"),
                "--entries-index", str(self.tmp / "entries_index.jsonl"),
                "--entries-record", str(self.tmp / "kb_entries.json"),
                "--entries-revision", ENTRIES_REV, "--m9-index", str(self.m9_path),
                "--m9-pin", str(self.pin_path), "--frames-off", "--model-dir", str(self.model),
                "--model-revision", "f" * 40, "--gate-mode", "block", "--gate-retry", "measured",
                "--runtime-commit", self.runtime_commit, "--label-commit", self.label_commit,
                "--runtime-tag", "v9.9.9", "--release-name", release_name, "--freeze", "v6-M9-test",
                "--lock", str(self.lock), "--python-versions", "3.12,3.13", "--repo", str(self.repo)]
        if release_build:
            argv.append("--release-build")
        return argv

    def test_release_build_refuses_a_placeholder_name(self):
        """--release-build refuses a placeholder name and writes nothing, including when --check matches."""
        refused = self.tmp / "never.json"
        err = io.StringIO()
        with mock.patch.object(gen, "DWQ4_SHARDS", self.shards_table), contextlib.redirect_stderr(err):
            rc = gen.main([*self._m9_cli("NOT-RELEASABLE", release_build=True), "--out", str(refused)])
        self.assertEqual(rc, 2)
        self.assertIn("not a release build", err.getvalue())
        self.assertIn("placeholder", err.getvalue())
        self.assertFalse(refused.exists())
        plain = self.tmp / "plain.json"
        with mock.patch.object(gen, "DWQ4_SHARDS", self.shards_table):
            self.assertEqual(gen.main([*self._m9_cli("NOT-RELEASABLE"), "--out", str(plain)]), 0)
        self.assertTrue(plain.is_file())
        err = io.StringIO()
        with mock.patch.object(gen, "DWQ4_SHARDS", self.shards_table), contextlib.redirect_stderr(err):
            rc = gen.main([*self._m9_cli("NOT-RELEASABLE", release_build=True), "--check", str(plain)])
        self.assertEqual(rc, 2)
        self.assertIn("placeholder", err.getvalue())
        good = self.tmp / "good.json"
        err = io.StringIO()
        with mock.patch.object(gen, "DWQ4_SHARDS", self.shards_table), contextlib.redirect_stderr(err):
            rc = gen.main([*self._m9_cli(release_build=True), "--out", str(good)])
        self.assertEqual((rc, err.getvalue()), (0, ""))
        self.assertEqual(gen.release_problems(json.loads(good.read_text())), [])

    def test_owner_decision_allows_a_different_rel(self):
        m = self.make(gate_mode="annotate", gate_retry="contract", owner_decision="the Owner said so")
        self.assertFalse(m["safety_gate"]["equals_label"])
        self.assertEqual(m["safety_gate"]["owner_decision"], "the Owner said so")
        self.assertEqual(m["safety_gate"]["label"], {"mode": "block", "retry_rule": "measured"})

    def test_frames_on_requires_the_five_pins_and_a_plain_file_path(self):
        kw = dict(frames_off=False, frames_dir=self.frames, frames_repo="owner/frames", frames_revision="a" * 40)
        self.label = self._label(True)
        for key in ("file_sha256", "count", "record_sha256", "rules_version", "schema_sha256"):
            self.label["kb"]["frames"][key] = None
            self.refuses("label kb.frames.%s is null" % key, **kw)
            self.label = self._label(True)
        self.label["kb"]["frames"]["record_sha256"] = "0" * 64
        self.refuses("RECORD.json's sha256 differs from the label record", **kw)
        self.label = self._label(True)
        self.label["kb"]["frames"]["file_sha256"] = "0" * 64
        self.refuses("file_sha256 differs from the label record", **kw)
        self.label = self._label(True)
        self.label["kb"]["frames"]["count"] = 9
        self.refuses("count differs from the label record", **kw)

        rec = json.loads((self.frames / "RECORD.json").read_text())
        rec["rules_version"] = "kbf-rules/9"
        (self.frames / "RECORD.json").write_text(json.dumps(rec))
        self.label = self._label(True)
        self.label["kb"]["frames"]["record_sha256"] = sha((self.frames / "RECORD.json").read_bytes())
        self.refuses("rules_version differs from the label record", **kw)
        rec["rules_version"] = "kbf-rules/3"
        rec["frame_schema_sha256"] = "6" * 64
        (self.frames / "RECORD.json").write_text(json.dumps(rec))
        self.label = self._label(True)
        self.label["kb"]["frames"]["record_sha256"] = sha((self.frames / "RECORD.json").read_bytes())
        self.refuses("frame_schema_sha256 differs from the label record", **kw)

        self.frames = self._frames_dir()
        outside = self.tmp / "secret"
        outside.write_bytes(b"secret\n")
        rec = json.loads((self.frames / "RECORD.json").read_text())
        rec["file"] = "../secret"
        (self.frames / "RECORD.json").write_text(json.dumps(rec))
        self.label = self._label(True)
        self.refuses("not a plain relative path", **kw)
        self.assertEqual(outside.read_bytes(), b"secret\n")

    def test_the_header_suffix_is_the_one_the_builder_writes(self):
        line = self.v3.decode().rstrip("\n")
        header = "café"
        suffix = ', "header": ' + json.dumps(header, ensure_ascii=False, separators=(", ", ": "), sort_keys=True)
        good = (line[:-1] + suffix + "}\n").encode()
        pin = json.loads(self.pin_path.read_text())
        self.retarget(good, pin)
        m = self.make()
        self.assertEqual(m["index_m9"]["chunks"], 1)
        wrong = (line[:-1] + ', "header": ' + json.dumps(header, ensure_ascii=True) + "}\n").encode()
        self.retarget(wrong, json.loads(self.pin_path.read_text()))
        self.refuses("round trip fails")


if __name__ == "__main__":
    unittest.main()
