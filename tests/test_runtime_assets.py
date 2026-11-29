"""B53 item 2: the runtime's own asset check (kafka_sre_rag/assets.py, called by ask, chat and serve before anything is loaded).
Offline: a tiny release in a temporary root and a temporary Hugging Face cache; no model, no server, no network."""
import contextlib
import hashlib
import io
import json
import os
import shutil
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "tests"))
from installer import core  # noqa: E402
from kafka_sre_rag import __main__ as cli, assets, config  # noqa: E402
from test_installer import RERANK_REV, Release, sha, write  # noqa: E402

H, W = "0123456789abcdef" * 4, "fedcba9876543210" * 4
MODEL = "gemma-4-31b-it-4bit"
FLAGS = ["--backend", "openai", "--model", MODEL, "--lookup-cards", "--kb-entries"]

# v4.0.1's texts (installer/core.py at the tag), typed here as literals: a change of one byte is a failure
V401 = [
    ('msg_index_missing', (), 'error: the documentation index is missing (work/v3/chunks_s1.jsonl). Run the installer again while online; answers need it.'),
    ('msg_index_mismatch', (H, W), 'error: the documentation index does not match this release (sha256 0123456789ab instead of fedcba987654). Run the installer with --repair while online.'),
    ('msg_entries_missing', (), 'error: the fact entries index is missing (work/m7/kb/entries_index.jsonl); the release configuration needs it. Run the installer again while online.'),
    ('msg_entries_mismatch', (H, W), 'error: the fact entries index does not match this release (sha256 0123456789ab instead of fedcba987654). Run the installer with --repair while online.'),
    ('msg_entries_record', (H, W), 'error: the entries record kafka_sre_rag/kb_entries.json does not match this release (sha256 0123456789ab instead of fedcba987654). Restore it from the release tag.'),
    ('msg_entries_download', ('owner/entries', 'eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee'), 'error: the fact entries index could not be downloaded from the dataset owner/entries at revision eeeeeeee. Check the network connection and run the installer again while online.'),
    ('msg_reranker_missing', ('BAAI/bge-reranker-v2-m3', 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa'), 'error: the reranker BAAI/bge-reranker-v2-m3 at revision aaaaaaaa is not in the local cache. Run the installer again while online.'),
    ('msg_reranker_revision', ('bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb', 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa'), 'error: the reranker in the local cache is revision bbbbbbbb, not aaaaaaaa of this release. Run the installer with --repair while online.'),
    ('msg_reranker_file', ('BAAI/bge-reranker-v2-m3', 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa', 'model.safetensors'), 'error: model.safetensors of the reranker BAAI/bge-reranker-v2-m3 does not match revision aaaaaaaa (missing or sha256 differs). Run the installer with --repair while online.'),
    ('msg_catalogues_missing', (), 'error: the reference catalogues are missing (work/m4/catalogues); the lookup cards need them. Run the installer again while online.'),
    ('msg_catalogues_mismatch', (H, W), 'error: the reference catalogues do not match this release (hash 0123456789ab instead of fedcba987654). Run the installer with --repair while online.'),
    ('msg_model_file', ('model.safetensors', 'mlx-community/gemma', 'cccccccccccccccccccccccccccccccccccccccc'), 'error: model.safetensors of mlx-community/gemma does not match commit cccccccc (sha256 differs). Delete it and run the installer again.'),
    ('msg_model_file_missing', ('model.safetensors', 'mlx-community/gemma', 'cccccccccccccccccccccccccccccccccccccccc'), 'error: model.safetensors of mlx-community/gemma is missing (commit cccccccc). Run the installer again while online.'),
    ('msg_server_model', (), 'error: the model server at OMLX_URL serves no model named gemma-4-31b-it-4bit. Load it in oMLX, then try again.'),
    ('msg_server_unreachable', (), 'error: the model server at OMLX_URL is not reachable (or OMLX_URL is not set). Start oMLX, then try again.'),
]


class Texts(unittest.TestCase):
    def test_every_text_equals_v4_0_1_byte_for_byte(self):
        for name, args, want in V401:
            self.assertEqual(getattr(assets, name)(*args), want, name)

    def test_the_installer_uses_the_same_functions(self):
        for name, _, _ in V401:
            self.assertIs(getattr(core, name), getattr(assets, name), name)
        self.assertIs(core.InstallError, assets.AssetError)
        self.assertEqual(assets.WARN_NON_LOOPBACK, "warning: OMLX_URL is not on this machine; your questions and the "
                         "retrieved documentation will leave it.")

    def test_the_server_text_names_the_requested_model(self):
        self.assertEqual(assets.msg_server_model("other-model"),
                         "error: the model server at OMLX_URL serves no model named other-model. Load it in oMLX, then try again.")


class Installed(unittest.TestCase):
    """A good install: the files, the cache, work/INSTALLED.json and the manifest it names."""

    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.tmp, True)
        self.rel = Release(self.tmp)
        self.root = Path(self.tmp) / "root"
        self.hf = Path(self.tmp) / "hf"
        r = self.rel.remote
        shutil.copy(r / "index/chunks.jsonl", write(self.root / "work/v3/chunks_s1.jsonl", b""))
        shutil.copy(r / "entries/entries_index.jsonl", write(self.root / "work/m7/kb/entries_index.jsonl", b""))
        write(self.root / "kafka_sre_rag/kb_entries.json", self.rel.record)
        shutil.copytree(r / "catalogues", self.root / "work/m4/catalogues")
        shutil.copytree(r / "reranker", self.snap())
        m = self.rel.manifest
        write(self.root / "installer/manifest_v4.0.1.json", json.dumps(m))
        write(self.root / "work/INSTALLED.json", json.dumps(
            {"release": m["release"], "manifest_sha256": hashlib.sha256(json.dumps(m, sort_keys=True).encode()).hexdigest()}))
        for p in (mock.patch.object(assets, "ROOT", self.root),
                  mock.patch.dict(os.environ, {"HF_HUB_CACHE": str(self.hf), "OMLX_URL": "http://127.0.0.1:9"}),
                  mock.patch.object(assets, "list_models", return_value=[MODEL]),
                  # what runs after the asset check passes (--lookup-cards, --kb-entries) loads the git-ignored
                  # work/m4/catalogues and work/m7/kb/entries_index.jsonl of the real repository, not of the fixture root;
                  # loading them is not the subject here, the asset check is (and stays real)
                  mock.patch("kafka_sre_rag.service.AnswerChecker"),
                  mock.patch("kafka_sre_rag.kb_lookup.KbLookup"),
                  mock.patch("kafka_sre_rag.kb_entries.KbEntries.load")):
            p.start()
            self.addCleanup(p.stop)
        os.environ.pop("OMLX_API_KEY", None)
        os.environ.pop("HF_HUB_OFFLINE", None)
        os.environ.pop("TRANSFORMERS_OFFLINE", None)
        self.gen = mock.patch.object(cli, "make_generator", side_effect=AssertionError("a generator was made"))
        self.srv = mock.patch("kafka_sre_rag.service.make_server", side_effect=AssertionError("the service started"))
        self.svc = mock.patch("kafka_sre_rag.service.Service", side_effect=AssertionError("the service was built"))
        self.ver = mock.patch.object(config, "verify", side_effect=AssertionError("config.verify was reached"))
        self.gen.start(), self.srv.start(), self.svc.start(), self.ver.start()
        for p in (self.gen, self.srv, self.svc, self.ver):
            self.addCleanup(p.stop)

    def snap(self):
        return self.hf / "models--BAAI--bge-reranker-v2-m3" / "snapshots" / RERANK_REV

    def start(self, cmd, *extra, flags=FLAGS):
        argv = {"ask": ["ask", *flags, *extra, "How do I check consumer lag?"], "chat": ["chat", *flags, *extra],
                "serve": ["serve", *flags, *extra]}[cmd]
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            rc = cli.main(argv)
        return rc, out.getvalue(), err.getvalue()

    def passes(self, cmd, *extra, **kw):
        """The checks pass: the run goes on to config.verify (a real run) or to the generator (a dry run), where the stubs stop it."""
        with self.assertRaises(AssertionError) as c:
            self.start(cmd, *extra, **kw)
        self.assertRegex(str(c.exception), "config.verify was reached|a generator was made")

    def refused(self, want, **kw):
        """Each of ask, chat and serve: exit 2, the one line, no generator, no service."""
        for cmd in ("ask", "chat", "serve"):
            rc, out, err = self.start(cmd, **kw)
            self.assertEqual((cmd, rc, err.strip(), out), (cmd, 2, want, ""))


class Cases(Installed):
    def test_a_good_install_passes_every_check_and_reaches_the_generator(self):
        for cmd in ("ask", "serve"):
            self.passes(cmd)

    def test_case_1_index_missing(self):
        (self.root / "work/v3/chunks_s1.jsonl").unlink()
        self.refused(assets.msg_index_missing())

    def test_case_2_index_corrupt(self):
        p = self.root / "work/v3/chunks_s1.jsonl"
        p.write_bytes(self.rel.chunks[:-1] + b"X")
        self.refused(assets.msg_index_mismatch(sha(p.read_bytes()), sha(self.rel.chunks)))

    def test_case_3_entries_missing_only_with_the_option(self):
        (self.root / "work/m7/kb/entries_index.jsonl").unlink()
        self.refused(assets.msg_entries_missing())
        self.passes("ask", flags=["--backend", "openai", "--model", MODEL])        # without --kb-entries nothing needs it

    def test_case_3_entries_corrupt(self):
        p = self.root / "work/m7/kb/entries_index.jsonl"
        p.write_bytes(self.rel.entries[:-2] + b"X\n")
        self.refused(assets.msg_entries_mismatch(sha(p.read_bytes()), sha(self.rel.entries)))

    def test_case_3_entries_record_changed(self):
        p = self.root / "kafka_sre_rag/kb_entries.json"
        p.write_bytes(self.rel.record + b" ")
        self.refused(assets.msg_entries_record(sha(p.read_bytes()), sha(self.rel.record)))

    def test_case_4_catalogues_missing_only_with_the_option(self):
        shutil.rmtree(self.root / "work/m4/catalogues")
        self.refused(assets.msg_catalogues_missing())
        self.passes("ask", flags=["--backend", "openai", "--model", MODEL, "--kb-entries"])

    def test_case_4_catalogues_changed(self):
        p = self.root / "work/m4/catalogues" / (sorted(os.listdir(self.root / "work/m4/catalogues"))[0])
        if p.name == "CATALOGUES.json":
            p = self.root / "work/m4/catalogues" / sorted(os.listdir(self.root / "work/m4/catalogues"))[1]
        p.write_text(p.read_text() + " ")
        got = assets.catalogue_hash(self.root / "work/m4/catalogues")
        self.refused(assets.msg_catalogues_mismatch(got, self.rel.cat_hash))

    def test_case_5_reranker_missing(self):
        shutil.rmtree(self.hf)
        self.refused(assets.msg_reranker_missing("BAAI/bge-reranker-v2-m3", RERANK_REV))

    def test_case_5_reranker_other_revision(self):
        self.snap().rename(self.snap().with_name("c" * 40))
        self.refused(assets.msg_reranker_revision("c" * 40, RERANK_REV))

    def test_case_5_reranker_file_damaged_or_missing(self):
        f = self.snap() / "model.safetensors"
        f.chmod(0o644)
        f.write_bytes(b"damaged")
        self.refused(assets.msg_reranker_file("BAAI/bge-reranker-v2-m3", RERANK_REV, "model.safetensors"))
        f.unlink()
        self.refused(assets.msg_reranker_file("BAAI/bge-reranker-v2-m3", RERANK_REV, "model.safetensors"))

    def test_case_5_no_reranker_needed_for_a_dry_run_without_it(self):
        shutil.rmtree(self.hf)
        self.passes("ask", "--dry-run", "--no-rerank-in-dry-run")

    def test_case_8a_server_unreachable(self):
        with mock.patch.object(assets, "list_models", side_effect=assets.AssetError(assets.msg_server_unreachable())):
            self.refused(assets.msg_server_unreachable())

    def test_case_8b_model_not_served(self):
        with mock.patch.object(assets, "list_models", return_value=["some-other-model"]):
            self.refused(assets.msg_server_model(MODEL))

    def test_the_model_list_is_read_with_the_server_url_and_never_under_dry_run(self):
        os.environ["OMLX_API_KEY"] = "k"
        with mock.patch.object(assets, "list_models", return_value=[MODEL]) as lm:
            self.passes("ask")
            lm.assert_called_once_with("http://127.0.0.1:9", "k")
        with mock.patch.object(assets, "list_models", side_effect=AssertionError("a server request")) as lm:
            self.passes("ask", "--dry-run")                             # reached the generator, no request was sent
            lm.assert_not_called()

    def test_case_7_the_weights_are_not_read_by_the_runtime(self):
        """The model files are an installer and launcher check; with --backend openai the server holds its own copy."""
        self.assertFalse(hasattr(assets, "check_model"))

    def test_ask_through_a_running_service_checks_nothing_here(self):
        shutil.rmtree(self.hf)
        (self.root / "work/v3/chunks_s1.jsonl").unlink()
        with mock.patch.object(cli, "ask_service", side_effect=AssertionError("ask_service reached")):
            with self.assertRaises(AssertionError) as c:
                self.start("ask", "--service-url", "http://127.0.0.1:1", flags=[])
        self.assertIn("ask_service reached", str(c.exception))

    def test_the_other_commands_are_not_checked(self):
        (self.root / "work/v3/chunks_s1.jsonl").unlink()
        with mock.patch.object(config, "verify", return_value={"index": {"match": True, "sha256": "x"}, "prompts": {},
                                                                "reranker": {"revision": "r", "cached": None, "match": None}}):
            out, err = io.StringIO(), io.StringIO()
            with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
                self.assertEqual(cli.main(["verify"]), 0)

    def test_refusals_leave_the_guard_set(self):
        (self.root / "work/v3/chunks_s1.jsonl").unlink()
        self.start("ask")
        self.assertEqual((os.environ.get("HF_HUB_OFFLINE"), os.environ.get("TRANSFORMERS_OFFLINE")), ("1", "1"))


class WithoutAnInstalledManifest(Installed):
    """A checkout that was not installed (a development tree): frozen.json's hash and the entries record decide; what only the
    manifest holds (every reranker file, the catalogue hash, the record's own hash) is not checked."""

    def setUp(self):
        super().setUp()
        (self.root / "work/INSTALLED.json").unlink()
        cfg = config.load()
        self.cfg = json.loads(json.dumps(cfg))
        self.cfg["index"]["sha256"] = sha(self.rel.chunks)
        p = mock.patch.object(config, "load", return_value=self.cfg)
        p.start()
        self.addCleanup(p.stop)

    def test_the_index_is_checked_against_frozen_json(self):
        (self.root / "work/v3/chunks_s1.jsonl").write_bytes(b"x")
        self.refused(assets.msg_index_mismatch(sha(b"x"), self.cfg["index"]["sha256"]))

    def test_the_entries_are_checked_against_the_record(self):
        (self.root / "work/m7/kb/entries_index.jsonl").write_bytes(b"x")
        self.refused(assets.msg_entries_mismatch(sha(b"x"), sha(self.rel.entries)))

    def test_the_reranker_directory_is_checked_not_every_file(self):
        (self.snap() / "model.safetensors").write_bytes(b"damaged")      # not seen without the manifest
        self.passes("ask")
        self.snap().rename(self.snap().with_name("c" * 40))
        self.assertEqual(self.cfg["retrieval"]["reranker"]["revision"], RERANK_REV)     # the cache layout is frozen.json's
        self.refused(assets.msg_reranker_revision("c" * 40, RERANK_REV))

    def test_a_manifest_that_no_longer_matches_its_record_is_not_used(self):
        write(self.root / "work/INSTALLED.json", json.dumps({"release": "v4.0.1", "manifest_sha256": "0" * 64}))
        self.assertIsNone(assets.installed_manifest(self.root))


if __name__ == "__main__":
    unittest.main()
