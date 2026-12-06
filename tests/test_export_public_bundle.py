"""Offline tests of scripts/export_public_bundle.py.

They run on the tiny tracked fixtures under tests/fixtures/public_bundle/ and on temporary
directories. Nothing here reads a git-ignored file, and nothing is skipped.
"""

from __future__ import annotations

import builtins
import contextlib
import hashlib
import io
import json
import os
import re
import shutil
import subprocess
import sys
import tarfile
import tempfile
import types
import unittest
from pathlib import Path
from unittest import mock

REPO = Path(__file__).resolve().parents[1]
SCRIPTS = REPO / "scripts"
FIXTURE = REPO / "tests" / "fixtures" / "public_bundle"
sys.path.insert(0, str(SCRIPTS))
import export_public_bundle as E  # noqa: E402

HOME_STYLE = "/" + "Users" + "/someone/x"
STRIMZI_COMMIT = "555c3e0f07c203911bc3cb7d13ac085bfaa81b50"

# Input paths of the fixture spec (the real layout of the data root) and where the tracked fixture
# file lives. The fixture directories cannot carry the real names (work, raw, ...), so every test
# builds its data root at run time.
P_ALPHA = "work/m4/catalogues/alpha.json"
P_BETA = "work/m4/catalogues/beta.json"
P_CONFIG = "work/m4/catalogues/kafka_config.json"
P_GAMMA = "work/m4/catalogues_a3/gamma.json"
P_CRD_S = "raw_catalogue/strimzi-install/packaging/install/cluster-operator/040-Crd-kafka.yaml"
P_CRD_A = "raw_catalogue/argocd-crds/manifests/crds/application-crd.yaml"
P_K8S = "raw_catalogue/kubernetes-api/api/openapi-spec/swagger.json"
P_ENTRIES = "work/m7/kb/entries_index.jsonl"
P_NOTICE = "raw/apache-kafka/NOTICE"
LAYOUT = {
    "catalogues/alpha.json": P_ALPHA,
    "catalogues/beta.json": P_BETA,
    "catalogues/kafka_config.json": P_CONFIG,
    "catalogues_a3/gamma.json": P_GAMMA,
    "crd_strimzi/040-Crd-kafka.yaml": P_CRD_S,
    "crd_argocd/application-crd.yaml": P_CRD_A,
    "k8s/swagger.json": P_K8S,
    "facts/entries_index.jsonl": P_ENTRIES,
    "notices/apache-kafka.NOTICE": P_NOTICE,
}


def sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def tree(directory: Path) -> dict:
    out = {}
    for p in sorted(directory.rglob("*")):
        if p.is_file():
            out[p.relative_to(directory).as_posix()] = p.read_bytes()
    return out


class Env:
    """A private copy of the fixture data root, spec and source list."""

    def __init__(self, base: Path):
        self.base = base
        self.root = base / "data_root"
        for fixture_rel, rel in LAYOUT.items():
            (self.root / rel).parent.mkdir(parents=True, exist_ok=True)
            shutil.copy(FIXTURE / "data_root" / fixture_rel, self.root / rel)
        self.spec = base / "bundle.yaml"
        shutil.copy(FIXTURE / "bundle.fixture.yaml", self.spec)
        self.sources = base / "sources.yaml"
        shutil.copy(FIXTURE / "catalogue_sources.fixture.yaml", self.sources)
        self.record = base / "kb_entries.json"
        shutil.copy(FIXTURE / "kb_entries.fixture.json", self.record)
        self.fact_sources = base / "fact_sources.yaml"
        shutil.copy(FIXTURE / "fact_sources.fixture.yaml", self.fact_sources)
        self.frozen = base / "frozen.json"
        shutil.copy(FIXTURE / "frozen.fixture.json", self.frozen)
        self.entries_rel = P_ENTRIES
        # Optional replacements for tracked inputs: option name -> path.
        self.options = {}

    def args(self, out: Path, *extra: str) -> list:
        base = ["--out", str(out), "--data-root", str(self.root), "--spec", str(self.spec),
                "--sources", str(self.sources), "--entries-record", str(self.record),
                "--fact-sources", str(self.fact_sources), "--frozen", str(self.frozen)]
        for name, path in self.options.items():
            base += [f"--{name}", str(path)]
        return base + list(extra)

    def entry_rows(self) -> list:
        text = (self.root / self.entries_rel).read_text(encoding="utf-8")
        return [json.loads(line) for line in text.split("\n") if line]

    def set_entry_lines(self, lines: list) -> None:
        """Write raw lines as the entries file; move the pin and the record with it."""
        old = (self.root / self.entries_rel).read_bytes()
        new = "".join(l + "\n" for l in lines).encode("utf-8")
        (self.root / self.entries_rel).write_bytes(new)
        self.replace_in(self.spec, sha(old), sha(new))
        rec = json.loads(self.record.read_text(encoding="utf-8"))
        rec["sha256"], rec["entries"] = sha(new), len(lines)
        self.record.write_text(json.dumps(rec), encoding="utf-8")

    def set_entries(self, rows: list) -> None:
        self.set_entry_lines([json.dumps(r, sort_keys=True, ensure_ascii=False) for r in rows])

    def replace_in(self, path: Path, old: str, new: str) -> None:
        text = path.read_text(encoding="utf-8")
        self.assert_in(old, text)
        path.write_text(text.replace(old, new), encoding="utf-8", newline="\n")

    @staticmethod
    def assert_in(needle: str, haystack: str) -> None:
        if needle not in haystack:
            raise AssertionError(f"fixture text {needle!r} not found")

    def change_input(self, rel: str, old: str, new: str) -> None:
        """Edit an input file and move its pin in the spec, so only the content changes."""
        path = self.root / rel
        before = path.read_bytes()
        text = before.decode("utf-8")
        self.assert_in(old, text)
        after = text.replace(old, new).encode("utf-8")
        path.write_bytes(after)
        self.replace_in(self.spec, sha(before), sha(after))


def run_main(argv: list) -> tuple:
    out, err = io.StringIO(), io.StringIO()
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        rc = E.main(argv)
    return rc, out.getvalue(), err.getvalue()


class TempCase(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.tmp = Path(self._tmp.name)
        self.env = Env(self.tmp / "env")
        self.counter = 0

    def new_out(self) -> Path:
        self.counter += 1
        return self.tmp / f"out{self.counter}"

    def export(self, *extra: str) -> Path:
        out = self.new_out()
        rc, _, err = run_main(self.env.args(out, *extra))
        self.assertEqual(rc, 0, err)
        return out

    def manifest(self, out: Path) -> dict:
        return json.loads((out / "manifest.json").read_text(encoding="utf-8"))


class DeterminismTests(TempCase):
    def test_two_exports_are_byte_identical(self):
        a, b = self.export(), self.export()
        self.assertEqual(tree(a), tree(b))
        self.assertIn("manifest.json", tree(a))

    def test_subprocess_runs_with_different_hash_seed_and_time_zone(self):
        outs = []
        for seed, tz, lang in (("0", "UTC", "C"), ("123", "Pacific/Auckland", "tr_TR.UTF-8")):
            out = self.new_out()
            env = dict(os.environ, PYTHONHASHSEED=seed, TZ=tz, LANG=lang, LC_ALL=lang)
            proc = subprocess.run(
                [sys.executable, str(SCRIPTS / "export_public_bundle.py"), *self.env.args(out)],
                capture_output=True, text=True, env=env, cwd=self.tmp,
            )
            self.assertEqual(proc.returncode, 0, proc.stderr)
            outs.append(out)
        self.assertEqual(tree(outs[0]), tree(outs[1]))
        self.assertEqual(tree(outs[0]), tree(self.export()))


class BundleContentTests(TempCase):
    def setUp(self):
        super().setUp()
        self.out = self.export()
        self.manifest_data = self.manifest(self.out)

    def test_checksums_and_inventory(self):
        m = self.manifest_data
        for a in m["artifacts"]:
            data = (self.out / a["path"]).read_bytes()
            self.assertEqual(sha(data), a["sha256"], a["path"])
            self.assertEqual(len(data), a["bytes"], a["path"])
            self.assertIn(a["role"], E.ROLES)
        paths = [a["path"] for a in m["artifacts"]]
        self.assertEqual(paths, sorted(paths))
        text = "".join(f"{a['sha256']}  {a['path']}\n" for a in m["artifacts"])
        self.assertEqual(m["bundle_sha256"], sha(text.encode("utf-8")))
        sums = (self.out / "SHA256SUMS").read_text(encoding="utf-8")
        lines = sums.splitlines()
        self.assertEqual(lines, sorted(lines, key=lambda s: s.split("  ", 1)[1]))
        for line in lines:
            digest, rel = line.split("  ", 1)
            self.assertEqual(sha((self.out / rel).read_bytes()), digest, rel)
        self.assertEqual({l.split("  ", 1)[1] for l in lines}, set(paths) | {"manifest.json"})
        on_disk = set(tree(self.out))
        self.assertEqual(on_disk, set(paths) | {"manifest.json", "SHA256SUMS"})
        self.assertEqual(E.verify_bundle(self.out)[0], [])

    def test_roles_and_layout(self):
        roles = {a["path"]: a["role"] for a in self.manifest_data["artifacts"]}
        self.assertEqual(roles["LICENSE"], "licence")
        self.assertEqual(roles["NOTICE"], "notice")
        self.assertEqual(roles["catalogues/alpha.json"], "catalogue")
        self.assertEqual(roles["schemas/strimzi/kafkas.kafka.strimzi.io.json"], "schema_slice")
        self.assertEqual(roles["schemas/argocd/applications.argoproj.io.json"], "schema_slice")
        self.assertEqual(roles["schemas/kubernetes/openapi-slice.json"], "schema_slice")
        self.assertEqual((self.out / "LICENSE").read_bytes(), (REPO / "LICENSE").read_bytes())

    def test_files_are_mode_0644_lf_utf8(self):
        for rel in tree(self.out):
            mode = (self.out / rel).stat().st_mode & 0o777
            self.assertEqual(mode, 0o644, rel)
        slice_bytes = (self.out / "schemas/strimzi/kafkas.kafka.strimzi.io.json").read_bytes()
        self.assertNotIn(b"\r", slice_bytes)
        self.assertTrue(slice_bytes.endswith(b"}\n"))
        self.assertIn("Café".encode("utf-8"), slice_bytes)

    def test_catalogues_are_copied_byte_for_byte(self):
        for name, rel in (("alpha", P_ALPHA), ("beta", P_BETA), ("gamma", P_GAMMA)):
            self.assertEqual((self.out / "catalogues" / f"{name}.json").read_bytes(),
                             (self.env.root / rel).read_bytes())

    def test_manifest_fields(self):
        m = self.manifest_data
        self.assertTrue(E.is_semver(m["bundle_version"]))
        self.assertEqual(m["format"], "kafka-sre-public-bundle/1")
        sources = E.load_sources(REPO / "catalogue_sources.yaml")
        expected = {"kafka": "apache-kafka-tools", "strimzi": "strimzi-install",
                    "argocd": "argocd-crds", "kubernetes": "kubernetes-api"}
        for comp, src in expected.items():
            self.assertEqual(m["upstream"][comp]["version"], sources[src]["ref"])
            self.assertEqual(m["upstream"][comp]["commit"], sources[src]["commit"])
        pages = sources["kafka-config-pages"]
        self.assertEqual(m["extra_sources"]["kafka-config-pages"]["commit"], pages["commit"])
        prov = json.loads((REPO / "kafka_sre_rag/ontology/PROVENANCE.json").read_text(encoding="utf-8"))
        self.assertEqual(m["ontology"]["version"], prov["version"])
        self.assertEqual(m["ontology"]["source_commit"], prov["source_commit"])
        self.assertEqual(set(m["ontology"]), {"version", "source_repository", "source_commit", "slice"})
        self.assertEqual(m["counts"]["catalogues"], 4)
        self.assertEqual(m["counts"]["schema_slices"], 3)
        self.assertEqual(m["counts"]["kubernetes_definitions"], 4)
        self.assertEqual(set(m["inputs"]["catalogue_a3_files"]), {"gamma.json"})

        iso = re.compile(r"\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}")
        absolute = re.compile(r"^(/|[A-Za-z]:[\\/])")

        def walk(node, where="manifest"):
            if isinstance(node, dict):
                for k, v in node.items():
                    self.assertFalse(re.search(r"time|date|host|user|python", k, re.I), f"{where}.{k}")
                    walk(k, where)
                    walk(v, f"{where}.{k}")
            elif isinstance(node, list):
                for v in node:
                    walk(v, where)
            elif isinstance(node, str):
                self.assertIsNone(iso.search(node), f"{where}: {node}")
                self.assertIsNone(absolute.match(node), f"{where}: {node}")

        walk(m)

    def test_kubernetes_slice_holds_closure_only(self):
        k8s = json.loads((self.out / "schemas/kubernetes/openapi-slice.json").read_text(encoding="utf-8"))
        prefix = "io.k8s.api.core.v1."
        self.assertEqual(set(k8s["definitions"]), {prefix + n for n in ("Root", "Child", "Leaf", "Other")})
        self.assertNotIn(prefix + "Unrelated", k8s["definitions"])
        self.assertEqual(k8s["roots"], [{"definition": prefix + "Root", "group": "", "version": "v1",
                                         "kind": "Root"}])
        original = json.loads((self.env.root / P_K8S).read_text(encoding="utf-8"))
        for name, d in k8s["definitions"].items():
            self.assertEqual(d, original["definitions"][name])
        self.assertEqual(k8s["upstream_commit"], self.manifest_data["upstream"]["kubernetes"]["commit"])

    def test_crd_slice_shape(self):
        s = json.loads((self.out / "schemas/strimzi/kafkas.kafka.strimzi.io.json").read_text(encoding="utf-8"))
        self.assertEqual(s["format"], E.SLICE_FORMAT)
        self.assertEqual((s["component"], s["group"], s["kind"], s["plural"], s["scope"]),
                         ("strimzi", "kafka.strimzi.io", "Kafka", "kafkas", "Namespaced"))
        self.assertEqual(s["source_path"], "packaging/install/cluster-operator/040-Crd-kafka.yaml")
        self.assertEqual(s["upstream_commit"], STRIMZI_COMMIT)
        v = s["versions"][0]
        self.assertEqual((v["name"], v["served"], v["storage"]), ("v1", True, True))
        self.assertEqual(v["schema"]["properties"]["spec"]["properties"]["version"]["default"], "4.3")
        self.assertEqual(v["schema"]["properties"]["spec"]["properties"]["ratio"]["default"], 0.5)

    def test_notice_lists_upstream_projects(self):
        notice = (self.out / "NOTICE").read_text(encoding="utf-8")
        self.assertIn("Apache-2.0", notice)
        for text in ("- apache-kafka-tools: https://github.com/apache/kafka.git, ref 4.3.2, commit 0a6c96d3",
                     "- strimzi-install: https://github.com/strimzi/strimzi-kafka-operator.git, ref 1.3.1, commit 555c3e0f",
                     "- argocd-crds: https://github.com/argoproj/argo-cd.git, ref v3.6.1, commit 94037c4d",
                     "- kubernetes-api: https://github.com/kubernetes/kubernetes.git, ref v1.37.2, commit c50e5395"):
            self.assertIn(text, notice)
        self.assertNotIn("Those projects are licensed under", notice)
        self.assertIn("All content sources are licensed under the Apache License", notice)


class RefusalTests(TempCase):
    def refuse(self, code: int = 2) -> str:
        out = self.new_out()
        rc, _, err = run_main(self.env.args(out))
        self.assertEqual(rc, code, err)
        self.assertFalse((out / "manifest.json").exists())
        return err

    def test_tampered_input_names_file_and_hashes(self):
        path = self.env.root / P_ALPHA
        before = path.read_bytes()
        path.write_bytes(before + b" ")
        err = self.refuse()
        self.assertIn(P_ALPHA, err)
        self.assertIn(sha(before), err)
        self.assertIn(sha(before + b" "), err)

    def test_missing_input(self):
        (self.env.root / P_BETA).unlink()
        self.assertIn(P_BETA, self.refuse())

    def test_dotdot_path(self):
        self.env.replace_in(self.env.spec, f"path: {P_ALPHA}", "path: work/m4/catalogues/../catalogues/alpha.json")
        self.assertIn("..", self.refuse())

    def test_absolute_path(self):
        self.env.replace_in(self.env.spec, f"path: {P_ALPHA}", "path: /" + "tmp/alpha.json")
        self.assertIn("absolute", self.refuse())

    def test_symlink_leaving_the_data_root(self):
        outside = self.tmp / "outside.json"
        outside.write_text('{"x": 1}\n', encoding="utf-8")
        link = self.env.root / P_GAMMA
        link.unlink()
        os.symlink(outside, link)
        self.env.replace_in(self.env.spec, sha((FIXTURE / "data_root" / "catalogues_a3/gamma.json").read_bytes()),
                            sha(outside.read_bytes()))
        self.assertIn("symlink component", self.refuse())

    def test_commit_differs_from_source_list(self):
        self.env.replace_in(self.env.spec, f"commit: {STRIMZI_COMMIT}", "commit: " + "a" * 40)
        self.assertIn("differs from the source list", self.refuse())

    def test_ref_differs_from_source_list(self):
        self.env.replace_in(self.env.spec, "version: 1.3.1", "version: 1.3.2")
        self.assertIn("differs from the source list", self.refuse())

    def test_non_apache_licence(self):
        text = self.env.sources.read_text(encoding="utf-8")
        head, tail = text.split("name: strimzi-install", 1)
        self.env.sources.write_text(head + "name: strimzi-install" + tail.replace("Apache-2.0", "MIT", 1),
                                    encoding="utf-8")
        self.assertIn("Apache-2.0", self.refuse())

    def test_crd_with_a_date_value(self):
        self.env.change_input(P_CRD_S, 'default: "4.3"', "default: 2024-01-15")
        self.assertIn("date", self.refuse())

    def test_crd_with_non_string_key(self):
        self.env.change_input(P_CRD_S, "minimum: 1", "1: 1")
        self.assertIn("not a string", self.refuse())

    def test_crd_with_two_documents(self):
        self.env.change_input(P_CRD_A, "apiVersion: apiextensions.k8s.io/v1\n",
                              "---\nkind: ConfigMap\n---\napiVersion: apiextensions.k8s.io/v1\n")
        self.assertIn("exactly one", self.refuse())

    def test_dangling_ref(self):
        self.env.change_input(P_K8S, '"#/definitions/io.k8s.api.core.v1.Child"',
                              '"#/definitions/io.k8s.api.core.v1.Missing"')
        self.assertIn("dangling", self.refuse())

    def test_unknown_root(self):
        self.env.replace_in(self.env.spec, "- io.k8s.api.core.v1.Root", "- io.k8s.api.core.v1.Nope")
        self.assertIn("Nope", self.refuse())

    def test_bad_semver(self):
        self.env.replace_in(self.env.spec, "bundle_version: 0.1.0", "bundle_version: 1.0")
        self.assertIn("semantic version", self.refuse())

    def test_unknown_spec_key(self):
        with open(self.env.spec, "a", encoding="utf-8") as fh:
            fh.write("surprise: 1\n")
        self.assertIn("unknown keys", self.refuse())

    def test_non_empty_output_directory(self):
        out = self.new_out()
        out.mkdir()
        (out / "keep.txt").write_text("keep", encoding="utf-8")
        rc, _, err = run_main(self.env.args(out))
        self.assertEqual(rc, 2, err)
        self.assertEqual(tree(out), {"keep.txt": b"keep"})

    def test_empty_output_directory_is_accepted(self):
        out = self.new_out()
        out.mkdir()
        rc, _, err = run_main(self.env.args(out))
        self.assertEqual(rc, 0, err)

    def test_existing_archive_is_not_overwritten(self):
        archive = self.tmp / "x.tar"
        archive.write_bytes(b"old")
        out = self.new_out()
        rc, _, _ = run_main(self.env.args(out, "--archive", str(archive)))
        self.assertEqual(rc, 2)
        self.assertEqual(archive.read_bytes(), b"old")
        self.assertFalse(out.exists())

    def test_missing_arguments(self):
        rc, _, _ = run_main(["--out", str(self.new_out())])
        self.assertEqual(rc, 2)


class ArchiveTests(TempCase):
    def test_archive_is_reproducible_and_matches_directory(self):
        out = self.export()
        a1, a2 = self.tmp / "a1.tar", self.tmp / "a2.tar"
        rc, _, err = run_main(self.env.args(self.new_out(), "--archive", str(a1)))
        self.assertEqual(rc, 0, err)
        rc, _, err = run_main(self.env.args(self.new_out(), "--archive", str(a2)))
        self.assertEqual(rc, 0, err)
        self.assertEqual(a1.read_bytes(), a2.read_bytes())
        top = "kafka-sre-public-bundle-0.1.0"
        with tarfile.open(a1) as tar:
            members = tar.getmembers()
            names = [m.name for m in members]
            self.assertEqual(names, sorted(names))
            self.assertEqual(names[0], top)
            for m in members:
                self.assertEqual((m.mtime, m.uid, m.gid, m.uname, m.gname), (0, 0, 0, "", ""), m.name)
                self.assertEqual(m.mode, 0o755 if m.isdir() else 0o644, m.name)
            files = {m.name[len(top) + 1:]: tar.extractfile(m).read() for m in members if m.isfile()}
        self.assertEqual(files, tree(out))


class VerifyTests(TempCase):
    def setUp(self):
        super().setUp()
        self.out = self.export()

    def test_passes_on_fresh_export(self):
        rc, stdout, _ = run_main(["--verify", str(self.out)])
        self.assertEqual(rc, 0)
        self.assertIn("PASS bundle_version=0.1.0 bundle_sha256=" + self.manifest(self.out)["bundle_sha256"], stdout)

    def test_fails_on_changed_byte(self):
        target = self.out / "catalogues/alpha.json"
        data = bytearray(target.read_bytes())
        data[2] ^= 1
        target.write_bytes(bytes(data))
        rc, stdout, _ = run_main(["--verify", str(self.out)])
        self.assertEqual(rc, 1)
        self.assertIn("sha256 mismatch: catalogues/alpha.json", stdout)
        self.assertIn("FAIL", stdout)

    def test_fails_on_missing_artifact(self):
        (self.out / "NOTICE").unlink()
        rc, stdout, _ = run_main(["--verify", str(self.out)])
        self.assertEqual(rc, 1)
        self.assertIn("artifact missing: NOTICE", stdout)

    def test_fails_on_extra_file(self):
        (self.out / "extra.txt").write_text("x", encoding="utf-8")
        rc, stdout, _ = run_main(["--verify", str(self.out)])
        self.assertEqual(rc, 1)
        self.assertIn("file not in the manifest: extra.txt", stdout)

    def test_fails_on_changed_manifest(self):
        m = self.manifest(self.out)
        m["bundle_version"] = "9.9.9"
        (self.out / "manifest.json").write_text(json.dumps(m), encoding="utf-8")
        rc, stdout, _ = run_main(["--verify", str(self.out)])
        self.assertEqual(rc, 1)
        self.assertIn("SHA256SUMS", stdout)

    def test_fails_without_manifest(self):
        (self.out / "manifest.json").unlink()
        rc, stdout, _ = run_main(["--verify", str(self.out)])
        self.assertEqual(rc, 1)

    def test_verify_does_not_need_pyyaml(self):
        code = ("import sys; sys.modules['yaml'] = None; sys.path.insert(0, sys.argv[1]); "
                "import export_public_bundle as E; sys.exit(E.main(['--verify', sys.argv[2]]))")
        proc = subprocess.run([sys.executable, "-c", code, str(SCRIPTS), str(self.out)],
                              capture_output=True, text=True, cwd=self.tmp)
        self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
        self.assertIn("PASS", proc.stdout)


class OfflineConsumerTests(TempCase):
    def test_standard_library_consumer(self):
        work = self.tmp / "consumer"
        work.mkdir()
        shutil.copy(FIXTURE / "offline_consumer.py", work / "offline_consumer.py")
        bundle = work / "bundle"
        rc, _, err = run_main(self.env.args(bundle))
        self.assertEqual(rc, 0, err)
        proc = subprocess.run(
            [sys.executable, "-I", "offline_consumer.py", "bundle", str(REPO)],
            capture_output=True, text=True, cwd=work,
        )
        self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
        self.assertTrue(proc.stdout.startswith("OK 0.1.0"), proc.stdout)


class PublicScanTests(TempCase):
    def test_repository_check_passes_on_the_bundle(self):
        out = self.export()
        proc = subprocess.run([sys.executable, str(SCRIPTS / "verify_public_tree.py"), "--dir", str(out)],
                              capture_output=True, text=True, cwd=self.tmp)
        self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)

    def test_home_style_path_in_an_input_fails_the_scan(self):
        self.env.change_input(P_GAMMA, "no restart", HOME_STYLE + "/ no restart")
        out = self.new_out()
        rc, _, err = run_main(self.env.args(out))
        self.assertEqual(rc, 1, err)
        self.assertIn("hardcoded_home_path", err)
        self.assertFalse((out / "manifest.json").exists())
        self.assertFalse((out / "SHA256SUMS").exists())

    def test_home_style_path_through_the_subprocess_exit_code(self):
        self.env.change_input(P_GAMMA, "no restart", HOME_STYLE + "/ no restart")
        out = self.new_out()
        proc = subprocess.run([sys.executable, str(SCRIPTS / "export_public_bundle.py"), *self.env.args(out)],
                              capture_output=True, text=True, cwd=self.tmp)
        self.assertEqual(proc.returncode, 1, proc.stderr)
        self.assertFalse((out / "manifest.json").exists())


class RealSpecTests(unittest.TestCase):
    """The tracked spec, without any data."""

    @classmethod
    def setUpClass(cls):
        cls.spec = E.load_spec(E.DEFAULT_SPEC)
        cls.sources = E.load_sources(REPO / "catalogue_sources.yaml")

    def entries(self):
        s = self.spec
        return (list(s["catalogues"]) + list(s["schema_sources"]["crds"]) + [s["schema_sources"]["kubernetes"]])

    def test_pins_and_paths(self):
        prefixes = ("work/m4/catalogues/", "work/m4/catalogues_a3/", "raw_catalogue/")
        for e in self.entries():
            self.assertRegex(e["sha256"], r"^[0-9a-f]{64}$", e["path"])
            self.assertFalse(e["path"].startswith("/"), e["path"])
            self.assertNotIn("..", e["path"].split("/"), e["path"])
            self.assertTrue(e["path"].startswith(prefixes), e["path"])

    def test_counts(self):
        s = self.spec
        self.assertEqual(len(s["catalogues"]), 11)
        self.assertEqual(sum(1 for c in s["catalogues"] if c["set"] == "main"), 9)
        crds = s["schema_sources"]["crds"]
        self.assertEqual(sum(1 for c in crds if c["component"] == "strimzi"), 10)
        self.assertEqual(sum(1 for c in crds if c["component"] == "argocd"), 3)
        self.assertEqual(len(s["schema_sources"]["kubernetes_roots"]), 22)
        names = {c["name"] for c in s["catalogues"]}
        self.assertNotIn("java_api", names)
        self.assertNotIn("python_symbols", names)

    def test_upstream_matches_the_source_list(self):
        E.cross_check_sources(self.spec, self.sources)
        for group in ("upstream", "extra_sources"):
            for key, item in self.spec[group].items():
                src = self.sources[item["source"]]
                self.assertEqual(item["commit"], src["commit"], key)
                self.assertEqual(item["version"], src["ref"], key)
                self.assertEqual(src["license"], "Apache-2.0", key)
        self.assertEqual({k: v["source"] for k, v in self.spec["upstream"].items()},
                         {"kafka": "apache-kafka-tools", "strimzi": "strimzi-install",
                          "argocd": "argocd-crds", "kubernetes": "kubernetes-api"})

    def test_source_paths_match_upstream_layout(self):
        for c in self.spec["schema_sources"]["crds"]:
            src = self.spec["upstream"][c["component"]]["source"]
            self.assertEqual(c["path"], f"raw_catalogue/{src}/{c['source_path']}")
        k = self.spec["schema_sources"]["kubernetes"]
        self.assertEqual(k["path"], f"raw_catalogue/{self.spec['upstream']['kubernetes']['source']}/{k['source_path']}")

    def test_the_attribution_agrees_with_the_tracked_definitions_and_the_root_notice(self):
        fact_sources = E.load_sources(REPO / "sources.yaml")
        pins = json.loads((REPO / "kafka_sre_rag" / "frozen.json").read_text(encoding="utf-8"))["index"]["source_commits"]
        self.assertEqual(set(self.spec["attributions"]), {"kubernetes"})
        a = self.spec["attributions"]["kubernetes"]
        self.assertEqual(a["licence"], fact_sources["kubernetes"]["license"])
        self.assertEqual(a["licence"], "CC-BY-4.0")
        self.assertEqual(a["repo"], fact_sources["kubernetes"]["repo"])
        self.assertEqual(a["commit"], pins["kubernetes"])
        self.assertEqual(fact_sources["kubernetes"]["ref"], pins["kubernetes"])
        # the facts of item 6 of the tracked root NOTICE
        root = " ".join((REPO / "NOTICE").read_text(encoding="utf-8").split())
        for text in (a["title"], a["author"], a["repo"][:-len(".git")], a["commit"], a["licence_name"],
                     a["licence_url"], a["copyright"], a["disclaimer"], a["source_note"].split(";")[0],
                     "published at https://kubernetes.io/docs/"):
            self.assertIn(text, root)
        self.assertIn("are not endorsed by The Kubernetes Authors or The Linux Foundation", root)
        self.assertIn("are not endorsed by The Kubernetes Authors or The Linux Foundation", a["non_endorsement"])
        self.assertIn("catalogues/kubernetes.json", a["changes"])
        self.assertIn("catalogues/semantic_rules.json", a["changes"])

    def test_the_declared_source_equals_the_tracked_fetch_script(self):
        self.assertEqual(set(self.spec["declared_sources"]), {"apache-kafka-api"})
        d = self.spec["declared_sources"]["apache-kafka-api"]
        text = (REPO / "scripts" / "fetch_maven_jars.py").read_text(encoding="utf-8")

        def const(name):
            return re.search(rf'^{name} = "([^"]+)"$', text, re.M).group(1)

        self.assertEqual(const("CLONE_NAME"), "apache-kafka-api")
        self.assertEqual((d["repo"], d["ref"], d["commit"], d["licence"]),
                         (const("REPO"), const("REF"), const("COMMIT"), const("LICENCE")))
        self.assertIn('KAFKA_SRC = "raw_catalogue/apache-kafka-api"',
                      (REPO / "scripts" / "build_catalogues_a3.py").read_text(encoding="utf-8"))
        # same repository and commit as the tracked entry of the catalogue source list
        tools = self.sources["apache-kafka-tools"]
        self.assertEqual((d["repo"], d["ref"], d["commit"], d["licence"]),
                         (tools["repo"], tools["ref"], tools["commit"], tools["license"]))
        # no tracked list defines it: the exporter refuses a declaration that shadows one
        self.assertNotIn("apache-kafka-api", self.sources)
        self.assertNotIn("apache-kafka-api", E.load_sources(REPO / "sources.yaml"))

    def test_version_and_unique_names(self):
        self.assertTrue(E.is_semver(self.spec["bundle_version"]))
        out_names = [f"catalogues/{c['name']}.json" for c in self.spec["catalogues"]]
        paths = [e["path"] for e in self.entries()]
        self.assertEqual(len(set(out_names)), len(out_names))
        self.assertEqual(len(set(paths)), len(paths))
        roots = self.spec["schema_sources"]["kubernetes_roots"]
        self.assertEqual(len(set(roots)), len(roots))


# ---------------------------------------------------------------------------------------
# fact frames, knowledge-base index, reference record

PROVENANCE = REPO / "kafka_sre_rag" / "ontology" / "PROVENANCE.json"
COLLECTORS = REPO / "kafka_sre_rag" / "ontology" / "operational" / "collectors.yaml"
RULES = REPO / "configs" / "public_bundle" / "collector_rules.yaml"
SCHEMA = REPO / "configs" / "public_bundle" / "fact-frame.schema.json"
RECORD_DIR = REPO / "configs" / "public_bundle" / "records"


def read_jsonl(path: Path) -> list:
    return [json.loads(l) for l in path.read_text(encoding="utf-8").split("\n") if l]


def collector_ids() -> list:
    import yaml
    doc = yaml.safe_load(COLLECTORS.read_text(encoding="utf-8"))
    return [c["id"] for c in doc["collectors"]]


def schema_problems(schema: dict, value, where: str = "$") -> list:
    """A small hand-written check of the keywords the frame schema uses."""
    out = []
    types = schema.get("type")
    if types is not None:
        names = types if isinstance(types, list) else [types]
        py = {"string": str, "null": type(None), "object": dict, "array": list}
        if not any(isinstance(value, py[n]) for n in names):
            return [f"{where}: type is not {names}"]
    if "enum" in schema and value not in schema["enum"]:
        out.append(f"{where}: {value!r} not in enum")
    if isinstance(value, str):
        if len(value) < schema.get("minLength", 0):
            out.append(f"{where}: too short")
        if "pattern" in schema and re.search(schema["pattern"], value) is None:
            out.append(f"{where}: pattern")
    if isinstance(value, list):
        if len(value) < schema.get("minItems", 0):
            out.append(f"{where}: too few items")
        for i, item in enumerate(value):
            out += schema_problems(schema.get("items", {}), item, f"{where}[{i}]")
    if isinstance(value, dict):
        for key in schema.get("required", []):
            if key not in value:
                out.append(f"{where}: missing {key}")
        props = schema.get("properties", {})
        for key, item in value.items():
            if key in props:
                out += schema_problems(props[key], item, f"{where}.{key}")
            elif schema.get("additionalProperties") is False:
                out.append(f"{where}: unexpected {key}")
    return out


class FactFrameTests(TempCase):
    def setUp(self):
        super().setUp()
        self.out = self.export()
        self.rows = {r["id"]: r for r in self.env.entry_rows()}
        self.frames = {}
        for comp in ("kafka", "strimzi"):
            for f in read_jsonl(self.out / f"facts/fact_frames.{comp}.jsonl"):
                self.frames[f["id"]] = f

    def test_one_frame_per_entry_with_verbatim_text(self):
        self.assertEqual(set(self.frames), set(self.rows))
        for eid, entry in self.rows.items():
            f = self.frames[eid]
            self.assertEqual(set(f), {"id", "kind", "component", "version", "condition", "title", "claim",
                                      "sources", "required_collector", "collector_rule"})
            self.assertEqual(f["kind"], entry["kind"])
            self.assertEqual(f["title"], entry["title"])
            self.assertEqual(f["claim"], entry["statement"])
            self.assertEqual(f["version"], entry["scope"]["version"])
            self.assertEqual(f["component"], {"Apache Kafka": "kafka", "Strimzi": "strimzi"}[entry["scope"]["product"]])
            self.assertEqual(
                [{k: s[k] for k in ("source", "path", "commit")} for s in f["sources"]],
                [{"source": s["source"], "path": s["path"][len(f"raw/{s['source']}/"):], "commit": s["commit"]}
                 for s in entry["sources"]])
            expected = entry.get("applies_when") or None
            self.assertEqual(f["condition"], expected, eid)
        self.assertIsNone(self.frames["kbe-0008"]["condition"])
        self.assertIsNone(self.frames["kbe-0007"]["condition"])
        self.assertEqual(self.frames["kbe-0001"]["condition"],
                         "No in-sync replica is available to take on leadership")
        self.assertEqual(len(self.frames["kbe-0008"]["sources"]), 2)
        self.assertEqual({s["repo"] for s in self.frames["kbe-0001"]["sources"]},
                         {"https://github.com/apache/kafka.git"})
        self.assertEqual(self.frames["kbe-0004"]["sources"][0]["repo"],
                         "https://github.com/strimzi/strimzi-kafka-operator.git")

    def test_files_are_sorted_compact_json_lines_per_component(self):
        for comp, count in (("kafka", 4), ("strimzi", 4)):
            raw = (self.out / f"facts/fact_frames.{comp}.jsonl").read_text(encoding="utf-8")
            self.assertTrue(raw.endswith("\n"))
            self.assertNotIn("\r", raw)
            lines = raw.split("\n")[:-1]
            self.assertEqual(len(lines), count)
            ids = [json.loads(l)["id"] for l in lines]
            self.assertEqual(ids, sorted(ids))
            for l in lines:
                obj = json.loads(l)
                self.assertEqual(l, json.dumps(obj, sort_keys=True, ensure_ascii=False, separators=(",", ":")))
                self.assertEqual(obj["component"], comp)

    def test_null_condition_gives_null_collector_even_if_the_title_matches_a_rule(self):
        f = self.frames["kbe-0006"]
        self.assertIn("not managed by Strimzi", f["title"])
        self.assertIsNone(f["condition"])
        self.assertIsNone(f["required_collector"])
        self.assertIsNone(f["collector_rule"])

    def test_rules_set_the_collector_and_unmatched_conditions_stay_null(self):
        self.assertEqual((self.frames["kbe-0001"]["required_collector"], self.frames["kbe-0001"]["collector_rule"]),
                         ("ksre:collector/inspect-isr-status", "isr-in-sync-replicas"))
        self.assertEqual(self.frames["kbe-0004"]["required_collector"], "ksre:collector/inspect-resource-ownership")
        self.assertEqual(self.frames["kbe-0005"]["required_collector"], "ksre:collector/inspect-storage-status")
        self.assertEqual(self.frames["kbe-0002"]["condition"], "KRaft mode")
        self.assertIsNone(self.frames["kbe-0002"]["required_collector"])
        self.assertIsNone(self.frames["kbe-0002"]["collector_rule"])

    def test_every_collector_is_an_id_of_the_collectors_file(self):
        ids = set(collector_ids())
        used = {f["required_collector"] for f in self.frames.values() if f["required_collector"]}
        self.assertTrue(used)
        self.assertLessEqual(used, ids)
        for f in self.frames.values():
            self.assertEqual(f["required_collector"] is None, f["collector_rule"] is None)

    def test_first_rule_wins(self):
        rules = self.tmp / "rules.yaml"
        rules.write_text(
            "- {id: first, collector: 'ksre:collector/inspect-storage-status', pattern: 'kraft'}\n"
            "- {id: second, collector: 'ksre:collector/inspect-isr-status', pattern: 'MODE$'}\n",
            encoding="utf-8")
        self.env.options["rules"] = rules
        out = self.export()
        frames = {f["id"]: f for f in read_jsonl(out / "facts/fact_frames.kafka.jsonl")}
        self.assertEqual(frames["kbe-0002"]["collector_rule"], "first")
        self.assertEqual(frames["kbe-0002"]["required_collector"], "ksre:collector/inspect-storage-status")
        self.assertIsNone(frames["kbe-0001"]["required_collector"])

    def test_patterns_ignore_case(self):
        rules = self.tmp / "rules.yaml"
        rules.write_text("- {id: only, collector: 'ksre:collector/inspect-isr-status', pattern: 'KRAFT MODE'}\n",
                         encoding="utf-8")
        self.env.options["rules"] = rules
        out = self.export()
        frames = {f["id"]: f for f in read_jsonl(out / "facts/fact_frames.kafka.jsonl")}
        self.assertEqual(frames["kbe-0002"]["collector_rule"], "only")

    def test_frames_validate_against_the_shipped_schema(self):
        schema = json.loads((self.out / "facts/fact-frame.schema.json").read_text(encoding="utf-8"))
        self.assertEqual((self.out / "facts/fact-frame.schema.json").read_bytes(), SCHEMA.read_bytes())
        self.assertIn("NOT the ontology's conditional-fact schema", schema["description"])
        self.assertIn("observed_at", schema["description"])
        self.assertIn("evidence_ref", schema["description"])
        for f in self.frames.values():
            self.assertEqual(schema_problems(schema, f), [], f["id"])
        bad = dict(self.frames["kbe-0001"], extra=1)
        self.assertTrue(schema_problems(schema, bad))
        bad = {k: v for k, v in self.frames["kbe-0001"].items() if k != "claim"}
        self.assertTrue(schema_problems(schema, bad))
        self.assertTrue(schema_problems(schema, dict(self.frames["kbe-0001"], component="argocd")))
        self.assertTrue(schema_problems(schema, dict(self.frames["kbe-0001"], condition="")))

    def test_notice_and_manifest_carry_the_audit_caveat(self):
        notice = (self.out / "NOTICE").read_text(encoding="utf-8")
        for text in ("THE FRAMES ARE MODEL-WRITTEN", "not documentation", "178 ok", "22 partial", "0 wrong",
                     "190 of 200", "was not met", "changed to 80 %", "passes that", "rule table",
                     "Apache Kafka 4.3.2", "Strimzi", "example/fact-entries-fixture",
                     "0123456789abcdef0123456789abcdef01234567", "not endorsed"):
            self.assertIn(text, notice)
        m = self.manifest(self.out)
        spec = E.load_spec(self.env.spec)
        facts = m["facts"]
        self.assertEqual(facts["audit"], spec["facts"]["audit"])
        self.assertFalse(facts["audit"]["bar_met"])
        self.assertEqual(facts["dataset"], spec["facts"]["dataset"])
        self.assertEqual(facts["entries_sha256"], spec["facts"]["entries"]["sha256"])
        self.assertEqual((facts["frames"], facts["conditional_frames"], facts["frames_with_collector"]), (8, 4, 3))
        self.assertEqual(facts["collector_rules_sha256"], sha(RULES.read_bytes()))
        self.assertEqual(facts["ontology_collectors_sha256"], sha(COLLECTORS.read_bytes()))
        roles = [a["role"] for a in m["artifacts"]]
        self.assertEqual((roles.count("fact_frames"), roles.count("kb_index"), roles.count("frame_schema")), (2, 1, 1))
        self.assertEqual(m["counts"]["fact_frames"], 8)


class KbIndexTests(TempCase):
    def setUp(self):
        super().setUp()
        self.out = self.export()
        self.index = json.loads((self.out / "facts/kb_index.json").read_text(encoding="utf-8"))
        self.frames = {}
        self.lines = 0
        for comp in ("kafka", "strimzi"):
            rows = read_jsonl(self.out / f"facts/fact_frames.{comp}.jsonl")
            self.lines += len(rows)
            self.frames.update({f["id"]: f for f in rows})

    def test_index_is_consistent_with_the_frames(self):
        ix = self.index
        self.assertEqual(ix["format"], "kafka-sre-public-bundle/kb-index/1")
        self.assertEqual(ix["frames"], self.lines)
        self.assertEqual(ix["frames"], len(self.frames))
        self.assertEqual(ix["components"]["kafka"], {"version": "4.3.2", "file": "facts/fact_frames.kafka.jsonl",
                                                      "frames": 4, "conditional": 2})
        self.assertEqual(ix["components"]["strimzi"], {"version": "1.3.1", "file": "facts/fact_frames.strimzi.jsonl",
                                                        "frames": 4, "conditional": 2})
        ids = set(self.frames)
        groups = list(ix["by_kind"].values()) + [ix["conditional"]] + list(ix["by_collector"].values()) \
            + list(ix["by_config_key"].values())
        for group in groups:
            self.assertEqual(group, sorted(group))
            self.assertTrue(set(group) <= ids)
        self.assertEqual(sorted(i for g in ix["by_kind"].values() for i in g), sorted(ids))
        for kind, group in ix["by_kind"].items():
            self.assertTrue(all(self.frames[i]["kind"] == kind for i in group))
        self.assertEqual(ix["conditional"], sorted(i for i, f in self.frames.items() if f["condition"] is not None))
        for coll, group in ix["by_collector"].items():
            self.assertEqual(group, sorted(i for i, f in self.frames.items() if f["required_collector"] == coll))
        self.assertEqual(sum(len(g) for g in ix["by_collector"].values()),
                         sum(1 for f in self.frames.values() if f["required_collector"]))
        self.assertEqual(self.manifest(self.out)["facts"]["conditional_frames"], len(ix["conditional"]))

    def test_by_config_key_uses_dotted_keys_and_whole_tokens(self):
        by_key = self.index["by_config_key"]
        # min.insync.replicas stands in parentheses in a title; log.retention.ms ends a sentence.
        self.assertEqual(by_key["min.insync.replicas"], ["kbe-0001"])
        self.assertEqual(by_key["log.retention.ms"], ["kbe-0002"])
        # num.partitions only appears with a prefix or a suffix, retention has no dot, the last key has no frame.
        self.assertEqual(set(by_key), {"min.insync.replicas", "log.retention.ms"})

    def test_token_rule_directly(self):
        frames = [
            {"id": "a", "title": "x", "condition": None, "claim": "set a.b.c here"},
            {"id": "b", "title": "(a.b.c)", "condition": None, "claim": "z"},
            {"id": "c", "title": "x", "condition": "a.b.c.", "claim": "z"},
            {"id": "d", "title": "x", "condition": None, "claim": "a.b.c, a.b.c=1 and `a.b.c`"},
            {"id": "e", "title": "xa.b.c", "condition": None, "claim": "a.b.cx a.b.c.d a.b.c-d _a.b.c a.b.c_ 1a.b.c a.b.c1"},
            {"id": "f", "title": "x", "condition": None, "claim": "a.b.c.."},
            {"id": "g", "title": "x", "condition": None, "claim": "ends with a.b.c"},
        ]
        got = E.config_key_matches(frames, ["a.b.c", "nodots", "d.e"])
        self.assertEqual(got, {"a.b.c": ["a", "b", "c", "d", "g"]})

    def test_a_key_without_a_dot_is_never_indexed(self):
        frames = [{"id": "a", "title": "retention", "condition": None, "claim": "retention"}]
        self.assertEqual(E.config_key_matches(frames, ["retention"]), {})


class FactRefusalTests(TempCase):
    def refuse(self) -> str:
        out = self.new_out()
        rc, _, err = run_main(self.env.args(out))
        self.assertEqual(rc, 2, err)
        self.assertFalse(out.exists() and any(out.iterdir()))
        self.assertFalse((out / "manifest.json").exists())
        return err

    def mutate(self, eid: str, fn) -> None:
        rows = self.env.entry_rows()
        for r in rows:
            if r["id"] == eid:
                fn(r)
        self.env.set_entries(rows)

    def test_line_that_is_not_an_object(self):
        lines = [json.dumps(r) for r in self.env.entry_rows()] + ["[1, 2]"]
        self.env.set_entry_lines(lines)
        self.assertIn("not a JSON object", self.refuse())

    def test_line_that_is_not_json(self):
        lines = [json.dumps(r) for r in self.env.entry_rows()] + ["{broken"]
        self.env.set_entry_lines(lines)
        self.assertIn("not valid JSON", self.refuse())

    def test_blank_line(self):
        lines = [json.dumps(r) for r in self.env.entry_rows()]
        self.env.set_entry_lines(lines[:3] + [""] + lines[3:])
        self.refuse()

    def test_missing_required_field(self):
        for field in ("id", "kind", "title", "statement", "scope", "sources"):
            with self.subTest(field=field):
                self.setUp()
                rows = self.env.entry_rows()
                del rows[1][field]
                self.env.set_entries(rows)
                self.refuse()

    def test_non_string_required_field(self):
        for field, value in (("title", 5), ("statement", ["x"]), ("kind", None), ("applies_when", 7)):
            with self.subTest(field=field):
                self.setUp()
                rows = self.env.entry_rows()
                rows[1][field] = value
                self.env.set_entries(rows)
                self.refuse()

    def test_empty_required_string(self):
        self.mutate("kbe-0001", lambda r: r.update(title=""))
        self.refuse()

    def test_duplicate_id(self):
        rows = self.env.entry_rows()
        rows.append(dict(rows[0]))
        self.env.set_entries(rows)
        self.assertIn("duplicate entry id", self.refuse())

    def test_unknown_product(self):
        self.mutate("kbe-0001", lambda r: r["scope"].update(product="Apache Flink"))
        self.assertIn("unknown product", self.refuse())

    def test_version_differs_from_the_pinned_upstream_version(self):
        self.mutate("kbe-0001", lambda r: r["scope"].update(version="4.3.1"))
        self.assertIn("differs from the pinned kafka version", self.refuse())

    def test_source_not_in_the_source_list(self):
        self.mutate("kbe-0001", lambda r: r["sources"][0].update(source="apache-flink"))
        self.assertIn("not in the source list", self.refuse())

    def test_source_with_another_licence(self):
        def to_k8s(r):
            r["sources"][0].update(source="kubernetes", commit="18f8e9f6d2b0bc9d33e82ceac8abcfffdf8c1ca8")
        self.mutate("kbe-0001", to_k8s)
        self.assertIn("not Apache-2.0", self.refuse())

    def test_entry_without_a_source(self):
        self.mutate("kbe-0001", lambda r: r.update(sources=[]))
        self.assertIn("no source", self.refuse())

    def test_source_commit_differs_from_the_frozen_pin(self):
        self.mutate("kbe-0001", lambda r: r["sources"][0].update(commit="1" * 40))
        self.assertIn("differs from the frozen pin", self.refuse())

    def test_source_without_a_frozen_pin(self):
        frozen = json.loads(self.env.frozen.read_text(encoding="utf-8"))
        del frozen["index"]["source_commits"]["strimzi"]
        self.env.frozen.write_text(json.dumps(frozen), encoding="utf-8")
        self.refuse()

    def test_entries_file_differs_from_its_pin(self):
        path = self.env.root / self.env.entries_rel
        path.write_bytes(path.read_bytes() + b"\n")
        self.assertIn("pin mismatch", self.refuse())

    def test_entries_pin_differs_from_the_record(self):
        rec = json.loads(self.env.record.read_text(encoding="utf-8"))
        rec["sha256"] = "0" * 64
        self.env.record.write_text(json.dumps(rec), encoding="utf-8")
        self.assertIn("entries record", self.refuse())

    def test_entry_count_differs_from_the_record(self):
        rec = json.loads(self.env.record.read_text(encoding="utf-8"))
        rec["entries"] += 1
        self.env.record.write_text(json.dumps(rec), encoding="utf-8")
        self.assertIn("entries record", self.refuse())

    def test_rule_with_an_unknown_collector(self):
        rules = self.tmp / "rules.yaml"
        rules.write_text("- {id: r, collector: 'ksre:collector/no-such', pattern: 'x'}\n",
                         encoding="utf-8")
        self.env.options["rules"] = rules
        self.assertIn("unknown collector id", self.refuse())

    def test_rule_with_an_invalid_pattern(self):
        rules = self.tmp / "rules.yaml"
        rules.write_text("- {id: r, collector: 'ksre:collector/inspect-isr-status', pattern: '('}\n",
                         encoding="utf-8")
        self.env.options["rules"] = rules
        self.assertIn("invalid pattern", self.refuse())

    def test_duplicate_rule_id(self):
        rules = self.tmp / "rules.yaml"
        rules.write_text("- {id: r, collector: 'ksre:collector/inspect-isr-status', pattern: 'a'}\n"
                         "- {id: r, collector: 'ksre:collector/inspect-isr-status', pattern: 'b'}\n"
                         , encoding="utf-8")
        self.env.options["rules"] = rules
        self.assertIn("duplicate rule id", self.refuse())

    def test_rule_with_an_unknown_key(self):
        rules = self.tmp / "rules.yaml"
        rules.write_text("- {id: r, collector: 'ksre:collector/inspect-isr-status', pattern: 'a', extra: 1}\n"
                         , encoding="utf-8")
        self.env.options["rules"] = rules
        self.refuse()

    def test_collectors_file_differs_from_the_provenance(self):
        changed = self.tmp / "collectors.yaml"
        changed.write_bytes(COLLECTORS.read_bytes() + b"# changed\n")
        self.env.options["collectors"] = changed
        self.assertIn("differs from the ontology provenance", self.refuse())

    def test_provenance_without_a_collectors_hash(self):
        prov = json.loads(PROVENANCE.read_text(encoding="utf-8"))
        del prov["files"]["operational/collectors.yaml"]
        path = self.tmp / "PROVENANCE.json"
        path.write_text(json.dumps(prov), encoding="utf-8")
        self.env.options["provenance"] = path
        self.refuse()

    def test_spec_without_facts_is_refused(self):
        text = self.env.spec.read_text(encoding="utf-8")
        self.env.spec.write_text(text[:text.index("\nfacts:\n")] + "\n",
                                 encoding="utf-8")
        self.refuse()

    def test_spec_audit_that_does_not_add_up(self):
        self.env.replace_in(self.env.spec, "rated_partial: 22", "rated_partial: 21")
        self.refuse()

    def test_spec_audit_bar_flag_must_agree(self):
        self.env.replace_in(self.env.spec, "bar_met: false", "bar_met: true")
        self.refuse()


class FactVerifyAndRecordTests(TempCase):
    def setUp(self):
        super().setUp()
        self.out = self.export()

    def rewrite_manifest(self, fn) -> None:
        m = self.manifest(self.out)
        fn(m)
        (self.out / "manifest.json").write_bytes(E.canonical_json(m))

    def test_verify_requires_the_facts_field(self):
        self.rewrite_manifest(lambda m: m.pop("facts"))
        rc, stdout, _ = run_main(["--verify", str(self.out)])
        self.assertEqual(rc, 1)
        self.assertIn("manifest field missing: facts", stdout)

    def test_verify_checks_the_frame_counts(self):
        self.rewrite_manifest(lambda m: m["facts"].update(frames=9))
        rc, stdout, _ = run_main(["--verify", str(self.out)])
        self.assertEqual(rc, 1)
        self.assertIn("manifest facts.frames is 9", stdout)

    def test_verify_checks_the_facts_hashes_and_audit(self):
        def bad(m):
            m["facts"]["collector_rules_sha256"] = "x"
            m["facts"]["audit"] = {}
        self.rewrite_manifest(bad)
        rc, stdout, _ = run_main(["--verify", str(self.out)])
        self.assertEqual(rc, 1)
        self.assertIn("facts.collector_rules_sha256 is not a sha256", stdout)
        self.assertIn("facts.audit is missing", stdout)

    def test_record_equal_to_the_manifest_passes(self):
        record = self.tmp / "record.json"
        shutil.copy(self.out / "manifest.json", record)
        rc, stdout, _ = run_main(["--verify", str(self.out), "--record", str(record)])
        self.assertEqual(rc, 0, stdout)
        self.assertIn("PASS", stdout)

    def test_record_mismatch_exits_1(self):
        record = self.tmp / "record.json"
        record.write_bytes((self.out / "manifest.json").read_bytes() + b" ")
        rc, stdout, _ = run_main(["--verify", str(self.out), "--record", str(record)])
        self.assertEqual(rc, 1)
        self.assertIn("differs from the reference record", stdout)
        self.assertIn("FAIL", stdout)

    def test_record_without_verify_is_a_usage_error(self):
        rc, _, err = run_main(self.env.args(self.new_out(), "--record", str(self.tmp / "r.json")))
        self.assertEqual(rc, 2)
        self.assertIn("--record", err)


class RealFactsSpecTests(unittest.TestCase):
    """The tracked spec, rules and schema, without any data."""

    @classmethod
    def setUpClass(cls):
        cls.spec = E.load_spec(E.DEFAULT_SPEC)

    def test_dataset_equals_the_installer_manifest(self):
        inst = json.loads((REPO / "installer" / "manifest_v4.1.0.json").read_text(encoding="utf-8"))
        src = inst["entries"]["source"]
        self.assertEqual(self.spec["facts"]["dataset"], {"repo": src["repo"], "revision": src["revision"]})
        self.assertEqual(self.spec["facts"]["entries"]["sha256"], inst["entries"]["sha256"])
        self.assertEqual(self.spec["facts"]["entries"]["path"], inst["entries"]["file"])

    def test_entries_pin_equals_the_tracked_record(self):
        rec = json.loads((REPO / "kafka_sre_rag" / "kb_entries.json").read_text(encoding="utf-8"))
        self.assertEqual(self.spec["facts"]["entries"]["sha256"], rec["sha256"])
        self.assertEqual(rec["entries"], 7028)

    def test_products_and_audit(self):
        self.assertEqual(self.spec["facts"]["products"], {"Apache Kafka": "kafka", "Strimzi": "strimzi"})
        a = self.spec["facts"]["audit"]
        self.assertEqual((a["sample_size"], a["rated_ok"], a["rated_partial"], a["rated_wrong"]), (200, 178, 22, 0))
        self.assertEqual((a["bar_fixed_beforehand"], a["bar_met"], a["bar_after_result_percent"]), (190, False, 80))

    def test_inputs_are_under_the_allowlist(self):
        s = self.spec
        paths = ([c["path"] for c in s["catalogues"]] + [c["path"] for c in s["schema_sources"]["crds"]]
                 + [s["schema_sources"]["kubernetes"]["path"], s["facts"]["entries"]["path"]]
                 + [n["path"] for n in s["notices"].values()])
        for path in paths:
            self.assertTrue(E.input_allowed(path), path)
        self.assertEqual(s["notices"]["apache-kafka"]["path"], "raw/apache-kafka/NOTICE")

    def test_catalogue_hash_is_the_published_one_and_the_main_set_is_the_runtimes(self):
        main = [c["name"] for c in self.spec["catalogues"] if c["set"] == "main"]
        self.assertEqual(sorted(main), sorted(E.CATALOGUE_NAMES))
        self.assertEqual(self.spec["catalogue_hash"],
                         "e319653a543211a5366cd1a5734c83ee4d2683c2d41077058369116804a8447e")

    def test_model_licences_equal_the_model_card_notice(self):
        card = (REPO / "model_cards" / "NOTICE.kafka-sre-fact-entries-v4").read_text(encoding="utf-8")
        verb = {"writer": "wrote", "checker": "checked"}
        for m in self.spec["facts"]["models"]:
            self.assertIn(f"- {m['name']} {verb[m['role']]} the entries. Licence: {m['licence']}. {m['url']}", card)
        note = " ".join(self.spec["facts"]["models_note"].split())
        self.assertIn(note, " ".join(card.split()))

    def test_tracked_rules_validate_against_the_tracked_collectors(self):
        ids, digest = E.load_collectors(COLLECTORS, PROVENANCE)
        self.assertEqual(ids, collector_ids())
        rules, rules_sha = E.load_rules(RULES, ids)
        self.assertTrue(rules)
        self.assertEqual(rules_sha, sha(RULES.read_bytes()))
        self.assertEqual(len({r[0] for r in rules}), len(rules))
        for _rid, collector, _rx in rules:
            self.assertIn(collector, ids)

    def test_tracked_schema_is_a_valid_draft_2020_12_frame_schema(self):
        schema = json.loads(SCHEMA.read_text(encoding="utf-8"))
        self.assertEqual(schema["$schema"], "https://json-schema.org/draft/2020-12/schema")
        self.assertEqual(set(schema["required"]), set(schema["properties"]))
        self.assertIs(schema["additionalProperties"], False)
        self.assertIn("NOT the ontology's conditional-fact schema", schema["description"])


class ReferenceRecordTests(unittest.TestCase):
    """The committed manifest of the current bundle version, without any data."""

    @classmethod
    def setUpClass(cls):
        cls.spec = E.load_spec(E.DEFAULT_SPEC)
        cls.record_path = RECORD_DIR / f"{cls.spec['name']}-{cls.spec['bundle_version']}.manifest.json"

    def setUp(self):
        self.assertTrue(self.record_path.is_file(),
                        f"no reference record for bundle_version {self.spec['bundle_version']}: "
                        "export the bundle and copy its manifest.json there")
        self.rec = json.loads(self.record_path.read_text(encoding="utf-8"))
        self.arts = {a["path"]: a for a in self.rec["artifacts"]}

    def test_record_is_canonical_json(self):
        self.assertEqual(self.record_path.read_bytes(), E.canonical_json(self.rec))

    def test_bundle_sha256_recomputes_from_the_artifact_list(self):
        text = "".join(f"{a['sha256']}  {a['path']}\n" for a in sorted(self.rec["artifacts"], key=lambda a: a["path"]))
        self.assertEqual(self.rec["bundle_sha256"], sha(text.encode("utf-8")))
        paths = [a["path"] for a in self.rec["artifacts"]]
        self.assertEqual(paths, sorted(paths))
        self.assertEqual(self.rec["counts"]["artifacts"], len(paths))

    def test_version_and_pins_equal_the_spec_and_tracked_sources(self):
        rec, spec = self.rec, self.spec
        self.assertEqual(rec["bundle_version"], spec["bundle_version"])
        self.assertEqual(rec["name"], spec["name"])
        for group in ("upstream", "extra_sources"):
            for key, item in spec[group].items():
                self.assertEqual(rec[group][key], {f: item[f] for f in ("version", "repo", "commit")}, key)
        sources = E.load_sources(REPO / "catalogue_sources.yaml")
        for key, item in rec["upstream"].items():
            src = sources[spec["upstream"][key]["source"]]
            self.assertEqual((item["version"], item["commit"], item["repo"]),
                             (src["ref"], src["commit"], src["repo"]), key)
        for key, item in rec["extra_sources"].items():
            src = sources[spec["extra_sources"][key]["source"]]
            self.assertEqual((item["commit"], item["repo"]), (src["commit"], src["repo"]), key)
        prov = json.loads(PROVENANCE.read_text(encoding="utf-8"))
        self.assertEqual(rec["ontology"], {k: prov[k] for k in ("version", "source_repository", "source_commit", "slice")})
        self.assertEqual(rec["facts"]["ontology_collectors_sha256"], prov["files"]["operational/collectors.yaml"])

    def test_catalogue_artifacts_equal_the_spec_pins(self):
        for c in self.spec["catalogues"]:
            self.assertEqual(self.arts[f"catalogues/{c['name']}.json"]["sha256"], c["sha256"], c["name"])
            self.assertEqual(self.arts[f"catalogues/{c['name']}.json"]["role"], "catalogue")
        self.assertEqual(sum(1 for a in self.rec["artifacts"] if a["role"] == "catalogue"),
                         len(self.spec["catalogues"]))

    def test_facts_block_equals_tracked_inputs(self):
        facts = self.rec["facts"]
        rec = json.loads((REPO / "kafka_sre_rag" / "kb_entries.json").read_text(encoding="utf-8"))
        self.assertEqual(facts["entries_sha256"], rec["sha256"])
        self.assertEqual(facts["frames"], rec["entries"])
        self.assertEqual(facts["collector_rules_sha256"], sha(RULES.read_bytes()))
        self.assertEqual(facts["dataset"], self.spec["facts"]["dataset"])
        self.assertEqual(facts["audit"], self.spec["facts"]["audit"])
        self.assertEqual(self.rec["counts"]["fact_frames"], facts["frames"])
        self.assertLessEqual(facts["frames_with_collector"], facts["conditional_frames"])

    def test_tracked_files_shipped_as_they_are(self):
        self.assertEqual(self.arts["facts/fact-frame.schema.json"]["sha256"], sha(SCHEMA.read_bytes()))
        self.assertEqual(self.arts["facts/fact-frame.schema.json"]["role"], "frame_schema")
        self.assertEqual(self.arts["LICENSE"]["sha256"], sha((REPO / "LICENSE").read_bytes()))
        self.assertEqual(self.arts["LICENSE"]["role"], "licence")

    def test_the_documentation_names_the_record_hashes(self):
        doc = (REPO / "docs" / "public_bundle.md").read_text(encoding="utf-8")
        self.assertIn(self.rec["bundle_sha256"], doc)
        self.assertIn(sha(self.record_path.read_bytes()), doc)  # manifest_sha256, the identity
        self.assertIn(self.record_path.name, doc)

    def test_inputs_equal_the_spec(self):
        self.assertEqual(self.rec["inputs"]["catalogue_hash"], self.spec["catalogue_hash"])
        self.assertNotIn("catalogue_set_sha256", self.rec["inputs"])
        a3 = {f"{c['name']}.json": c["sha256"] for c in self.spec["catalogues"] if c["set"] == "a3"}
        self.assertEqual(self.rec["inputs"]["catalogue_a3_files"], a3)

    def test_the_upstream_notice_equals_the_spec_pin(self):
        for name, item in self.spec["notices"].items():
            art = self.arts[f"notices/{name}/NOTICE"]
            self.assertEqual((art["sha256"], art["role"]), (item["sha256"], "upstream_notice"))

    def test_the_notice_rebuilds_from_tracked_files_only(self):
        # the spec (attributions, notices, facts) and the record's content_sources and frame count
        n = self.rec["facts"]["frames"]
        text = E.render_notice(E.base_notice_sections(self.spec, self.rec["content_sources"])
                               + E.fact_notice_sections(self.spec, n))
        self.assertEqual(sha(text), self.arts["NOTICE"]["sha256"])
        self.assertEqual(len(text), self.arts["NOTICE"]["bytes"])
        notice = text.decode("utf-8")
        self.assertNotIn("Those projects are licensed under", notice)
        self.assertIn("mixed-licence work", notice)
        self.assertIn("Attribution: kubernetes", notice)
        self.assertIn("The Kubernetes Authors", notice)
        self.assertIn("catalogues/kubernetes.json and catalogues/semantic_rules.json taken from the source", " ".join(notice.split()))

    def tracked_definition(self, name):
        ctx = types.SimpleNamespace(
            catalogue_sources=E.load_sources(REPO / "catalogue_sources.yaml"),
            fact_sources=E.load_sources(REPO / "sources.yaml"),
            pins=E.load_pins(REPO / "kafka_sre_rag" / "frozen.json"))
        return E.resolve_source(name, self.spec, ctx)

    def test_content_sources_equal_the_tracked_definitions(self):
        content = self.rec["content_sources"]
        self.assertEqual(sorted(content), ["apache-kafka", "apache-kafka-api", "apache-kafka-config", "apache-kafka-tools",
                                           "argo-cd", "argocd-crds", "kafka-config-pages", "kubernetes",
                                           "kubernetes-api", "strimzi", "strimzi-install"])
        attributions = self.spec["attributions"]
        for name, item in content.items():
            definition = self.tracked_definition(name)
            self.assertEqual({k: v for k, v in item.items() if k != "artifacts"}, definition, name)
            self.assertTrue(item["licence"] == "Apache-2.0" or name in attributions, name)
            self.assertEqual(item["artifacts"], sorted(set(item["artifacts"])), name)
            for path in item["artifacts"]:
                self.assertIn(path, self.arts, (name, path))
                self.assertNotIn(self.arts[path]["role"], E.OWN_ROLES, (name, path))
        # the one source that is not Apache-2.0 reaches exactly two catalogues
        self.assertEqual([n for n, i in content.items() if i["licence"] != "Apache-2.0"], ["kubernetes"])
        self.assertEqual(content["kubernetes"]["artifacts"],
                         ["catalogues/kubernetes.json", "catalogues/semantic_rules.json"])
        self.assertEqual(content["kubernetes"]["licence"], "CC-BY-4.0")
        self.assertEqual(content["apache-kafka-api"]["artifacts"], ["catalogues/semantic_rules.json"])
        # slices, notice and frames name the source of their own input
        self.assertEqual([p for p in content["strimzi-install"]["artifacts"] if p.startswith("schemas/")],
                         sorted(p for p in self.arts if p.startswith("schemas/strimzi/")))
        self.assertEqual([p for p in content["argocd-crds"]["artifacts"] if p.startswith("schemas/")],
                         sorted(p for p in self.arts if p.startswith("schemas/argocd/")))
        self.assertIn("schemas/kubernetes/openapi-slice.json", content["kubernetes-api"]["artifacts"])
        self.assertIn("notices/apache-kafka/NOTICE", content["apache-kafka"]["artifacts"])
        self.assertIn("facts/fact_frames.kafka.jsonl", content["apache-kafka"]["artifacts"])
        self.assertIn("facts/fact_frames.strimzi.jsonl", content["strimzi"]["artifacts"])

    def test_every_artifact_has_the_licences_that_content_sources_gives(self):
        drawn = E.artifact_licences(self.rec["content_sources"])
        for path, art in self.arts.items():
            if art["role"] in E.OWN_ROLES:
                self.assertEqual(art["licences"], ["Apache-2.0"], path)
                self.assertNotIn(path, drawn)
            else:
                self.assertEqual(art["licences"], drawn[path], path)
        self.assertEqual(self.arts["catalogues/kubernetes.json"]["licences"], ["Apache-2.0", "CC-BY-4.0"])
        self.assertEqual(self.arts["catalogues/semantic_rules.json"]["licences"], ["Apache-2.0", "CC-BY-4.0"])
        self.assertEqual(sorted(p for p, a in self.arts.items() if "CC-BY-4.0" in a["licences"]),
                         ["catalogues/kubernetes.json", "catalogues/semantic_rules.json"])
        self.assertEqual(self.arts["notices/apache-kafka/NOTICE"]["licences"], ["Apache-2.0"])

    def test_frame_sources_equal_the_tracked_source_list_and_frozen_pins(self):
        fact_sources = E.load_sources(REPO / "sources.yaml")
        frozen = json.loads((REPO / "kafka_sre_rag" / "frozen.json").read_text(encoding="utf-8"))
        pins = frozen["index"]["source_commits"]
        recorded = self.rec["facts"]["sources"]
        self.assertEqual(set(recorded), {"apache-kafka", "strimzi"})
        for name, item in recorded.items():
            self.assertEqual(item["repo"], fact_sources[name]["repo"], name)
            self.assertEqual(item["licence"], fact_sources[name]["license"], name)
            self.assertEqual(item["commit"], pins[name], name)
            for comp, up in self.spec["upstream"].items():
                if up["repo"] == item["repo"]:
                    self.assertEqual(item["commit"], up["commit"], (name, comp))

    def test_frame_files_stay_under_5_mib(self):
        names = [p for p, a in self.arts.items() if a["role"] == "fact_frames"]
        self.assertEqual(sorted(names), ["facts/fact_frames.kafka.jsonl", "facts/fact_frames.strimzi.jsonl"])
        for p in names:
            self.assertLess(self.arts[p]["bytes"], 5 * 1024 * 1024, p)

    def test_no_machine_specific_text_in_the_record(self):
        text = self.record_path.read_text(encoding="utf-8")
        for needle in ("/" + "Users/", "/" + "home/", "dev" + "ops"):
            self.assertNotIn(needle, text)


# ---------------------------------------------------------------------------------------
# review fixes: identity, source paths, shape, catalogue hash, allowlist, collectors, failures


def rewrite_consistently(out: Path, fn) -> None:
    """Change the manifest with fn and make bundle_sha256 and SHA256SUMS agree with it again."""
    m = json.loads((out / "manifest.json").read_text(encoding="utf-8"))
    fn(m)
    arts = sorted(m["artifacts"], key=lambda a: a["path"])
    m["artifacts"] = arts
    m["bundle_sha256"] = sha("".join(f"{a['sha256']}  {a['path']}\n" for a in arts).encode("utf-8"))
    raw = E.canonical_json(m)
    (out / "manifest.json").write_bytes(raw)
    sums = E.sums_text([(a["sha256"], a["path"]) for a in arts] + [(sha(raw), "manifest.json")])
    (out / "SHA256SUMS").write_bytes(sums.encode("utf-8"))


class IdentityTests(TempCase):
    """F1: the sha256 of the bytes of manifest.json is the identity of a bundle."""

    def setUp(self):
        super().setUp()
        self.out = self.export()
        self.msha = sha((self.out / "manifest.json").read_bytes())

    def test_export_and_verify_print_the_manifest_hash(self):
        rc, stdout, _ = run_main(self.env.args(self.new_out()))
        self.assertEqual(rc, 0)
        self.assertIn(f"manifest_sha256={self.msha}", stdout.strip().splitlines()[-1])
        rc, stdout, _ = run_main(["--verify", str(self.out)])
        self.assertEqual(rc, 0)
        self.assertTrue(stdout.strip().splitlines()[-1].endswith(f"manifest_sha256={self.msha}"), stdout)

    def test_pin_passes_and_a_wrong_pin_fails(self):
        rc, stdout, _ = run_main(["--verify", str(self.out), "--manifest-sha256", self.msha])
        self.assertEqual(rc, 0, stdout)
        rc, stdout, _ = run_main(["--verify", str(self.out), "--manifest-sha256", "0" * 64])
        self.assertEqual(rc, 1)
        self.assertIn("manifest_sha256 differs from the pin", stdout)
        self.assertIn("FAIL", stdout)

    def test_the_pin_is_accepted_in_upper_case(self):
        rc, stdout, _ = run_main(["--verify", str(self.out), "--manifest-sha256", self.msha.upper()])
        self.assertEqual(rc, 0, stdout)
        self.assertIn("PASS", stdout)
        wrong = ("A" * 63) + "B"
        rc, stdout, _ = run_main(["--verify", str(self.out), "--manifest-sha256", wrong])
        self.assertEqual(rc, 1)
        self.assertIn("manifest_sha256 differs from the pin", stdout)

    def test_malformed_pin_and_pin_without_verify_are_usage_errors(self):
        rc, _, err = run_main(["--verify", str(self.out), "--manifest-sha256", "abc"])
        self.assertEqual(rc, 2)
        self.assertIn("64 hex", err)
        rc, _, err = run_main(self.env.args(self.new_out(), "--manifest-sha256", self.msha))
        self.assertEqual(rc, 2)
        self.assertIn("--manifest-sha256", err)

    def test_a_changed_upstream_block_with_rewritten_sums_passes_alone_but_fails_with_the_pin(self):
        def change(m):
            m["upstream"]["kafka"]["commit"] = "f" * 40
            m["facts"]["audit"]["rated_ok"] = 199
        rewrite_consistently(self.out, change)
        rc, stdout, _ = run_main(["--verify", str(self.out)])
        self.assertEqual(rc, 0, stdout)  # without a pin or a record only self-agreement is checked
        rc, stdout, _ = run_main(["--verify", str(self.out), "--manifest-sha256", self.msha])
        self.assertEqual(rc, 1)
        self.assertIn("manifest_sha256 differs from the pin", stdout)

    def test_non_canonical_manifest_bytes_fail_even_with_matching_sums(self):
        m = json.loads((self.out / "manifest.json").read_text(encoding="utf-8"))
        raw = json.dumps(m, indent=2, sort_keys=True).encode("utf-8")
        (self.out / "manifest.json").write_bytes(raw)
        sums = E.sums_text([(a["sha256"], a["path"]) for a in m["artifacts"]] + [(sha(raw), "manifest.json")])
        (self.out / "SHA256SUMS").write_bytes(sums.encode("utf-8"))
        rc, stdout, _ = run_main(["--verify", str(self.out)])
        self.assertEqual(rc, 1)
        self.assertIn("not the canonical serialization", stdout)

    def test_duplicate_key_variant_fails(self):
        text = (self.out / "manifest.json").read_text(encoding="utf-8")
        line = ' "name": "kafka-sre-public-bundle",\n'
        self.assertIn(line, text)
        raw = text.replace(line, line + line).encode("utf-8")
        (self.out / "manifest.json").write_bytes(raw)
        m = json.loads(raw)
        sums = E.sums_text([(a["sha256"], a["path"]) for a in m["artifacts"]] + [(sha(raw), "manifest.json")])
        (self.out / "SHA256SUMS").write_bytes(sums.encode("utf-8"))
        rc, stdout, _ = run_main(["--verify", str(self.out)])
        self.assertEqual(rc, 1)
        self.assertIn("not the canonical serialization", stdout)


class ShapeTests(TempCase):
    """F3: --verify requires the whole shape."""

    def setUp(self):
        super().setUp()
        self.out = self.export()

    def problems(self) -> str:
        rc, stdout, _ = run_main(["--verify", str(self.out)])
        self.assertEqual(rc, 1, stdout)
        return stdout

    def test_a_bundle_stripped_to_the_fact_files_fails(self):
        keep = {"fact_frames", "kb_index", "frame_schema"}
        m = json.loads((self.out / "manifest.json").read_text(encoding="utf-8"))
        for a in m["artifacts"]:
            if a["role"] not in keep:
                (self.out / a["path"]).unlink()
        rewrite_consistently(self.out, lambda m: m.update(
            artifacts=[a for a in m["artifacts"] if a["role"] in keep]))
        out = self.problems()
        for role in ("licence", "notice", "catalogue", "schema_slice", "upstream_notice"):
            self.assertIn(f"role {role}", out)

    def test_unknown_role(self):
        def change(m):
            for a in m["artifacts"]:
                if a["path"] == "catalogues/alpha.json":
                    a["role"] = "mystery"
        rewrite_consistently(self.out, change)
        self.assertIn("unknown artifact role 'mystery'", self.problems())

    def test_second_notice_or_licence_at_another_path(self):
        def change(m):
            for a in m["artifacts"]:
                if a["path"] == "catalogues/alpha.json":
                    a["role"] = "notice"
        rewrite_consistently(self.out, change)
        self.assertIn("exactly one artifact with role notice", self.problems())

    def test_artifact_paths_equal_after_case_folding(self):
        def change(m):
            extra = dict(next(a for a in m["artifacts"] if a["path"] == "catalogues/alpha.json"))
            extra["path"] = "catalogues/ALPHA.json"
            m["artifacts"].append(extra)
        rewrite_consistently(self.out, change)
        self.assertIn("equal after case folding", self.problems())


class SourcePathTests(TempCase):
    """F2: a frame's source path is the path in the upstream repository."""

    def test_the_fetch_prefix_is_removed(self):
        out = self.export()
        frames = {f["id"]: f for f in read_jsonl(out / "facts/fact_frames.kafka.jsonl")}
        self.assertEqual(frames["kbe-0001"]["sources"][0]["path"], "docs/ops.md")
        self.assertEqual([s["path"] for s in frames["kbe-0008"]["sources"]], ["docs/a.md", "docs/b.md"])
        strimzi = {f["id"]: f for f in read_jsonl(out / "facts/fact_frames.strimzi.jsonl")}
        self.assertEqual(strimzi["kbe-0004"]["sources"][0]["path"], "documentation/assemblies/ops.adoc")

    def refuse_path(self, path: str) -> str:
        rows = self.env.entry_rows()
        for r in rows:
            if r["id"] == "kbe-0001":
                r["sources"][0]["path"] = path
        self.env.set_entries(rows)
        out = self.new_out()
        rc, _, err = run_main(self.env.args(out))
        self.assertEqual(rc, 2, err)
        self.assertFalse((out / "manifest.json").exists())
        return err

    def test_a_path_without_the_prefix_is_refused(self):
        self.assertIn("does not start with 'raw/apache-kafka/'", self.refuse_path("docs/ops.md"))

    def test_the_prefix_of_another_source_is_refused(self):
        self.refuse_path("raw/strimzi/documentation/x.adoc")

    def test_a_path_that_is_only_the_prefix_is_refused(self):
        self.refuse_path("raw/apache-kafka/")

    def test_a_prefix_that_only_looks_alike_is_refused(self):
        self.refuse_path("raw/apache-kafka-config/docs/ops.md")


class CatalogueHashTests(TempCase):
    """F4: inputs.catalogue_hash is the runtime's catalogue hash."""

    def test_formula_equals_the_runtime_manifest_for(self):
        sys.path.insert(0, str(REPO))
        try:
            from kafka_sre_rag import catalogue as runtime
        finally:
            sys.path.remove(str(REPO))
        self.assertEqual(E.CATALOGUE_NAMES, runtime.CATALOGUE_NAMES)
        for names in (runtime.CATALOGUE_NAMES, runtime.CATALOGUE_NAMES[:3], runtime.CATALOGUE_NAMES[2:7]):
            d = self.tmp / f"cat{len(names)}{names[0]}"
            d.mkdir()
            shas = {}
            for i, name in enumerate(names):
                data = f'{{"catalogue": "{name}", "n": {i}}}\n'.encode("utf-8")
                (d / f"{name}.json").write_bytes(data)
                shas[name] = sha(data)
            self.assertEqual(E.catalogue_hash(shas), runtime.manifest_for(d)["catalogue_hash"])
            # the order of the mapping does not matter
            self.assertEqual(E.catalogue_hash(dict(reversed(list(shas.items())))), E.catalogue_hash(shas))

    def test_manifest_carries_the_hash_and_not_the_old_field(self):
        out = self.export()
        m = self.manifest(out)
        spec = E.load_spec(self.env.spec)
        self.assertEqual(m["inputs"]["catalogue_hash"], spec["catalogue_hash"])
        self.assertNotIn("catalogue_set_sha256", m["inputs"])
        self.assertEqual(set(m["inputs"]), {"catalogue_hash", "catalogue_a3_files"})

    def test_a_pinned_hash_that_differs_is_refused(self):
        text = self.env.spec.read_text(encoding="utf-8")
        old = re.search(r"^catalogue_hash: ([0-9a-f]{64})$", text, re.M).group(1)
        self.env.replace_in(self.env.spec, f"catalogue_hash: {old}", "catalogue_hash: " + "0" * 64)
        out = self.new_out()
        rc, _, err = run_main(self.env.args(out))
        self.assertEqual(rc, 2)
        self.assertIn("catalogue_hash", err)
        self.assertFalse(out.exists())

    def test_a_changed_main_pin_without_the_hash_is_refused(self):
        self.env.change_input(P_BETA, '"a"', '"b"')
        rc, _, err = run_main(self.env.args(self.new_out()))
        self.assertEqual(rc, 2)
        self.assertIn("catalogue_hash", err)


class AllowlistTests(TempCase):
    """F5: the input allowlist is enforced in code."""

    def refuse_spec(self, old: str, new: str) -> str:
        self.env.replace_in(self.env.spec, old, new)
        out = self.new_out()
        rc, _, err = run_main(self.env.args(out))
        self.assertEqual(rc, 2, err)
        self.assertFalse(out.exists())
        return err

    def test_path_under_eval_is_refused(self):
        err = self.refuse_spec(f"path: {P_GAMMA}", "path: eval/m6/d5/gamma.json")
        self.assertIn("allowed input", err)

    def test_path_under_private_is_refused(self):
        self.assertIn("allowed input", self.refuse_spec(f"path: {P_GAMMA}", "path: private/notes/gamma.json"))

    def test_a_prefix_that_is_only_a_string_prefix_is_refused(self):
        err = self.refuse_spec(f"path: {P_GAMMA}", "path: work/m4/catalogues_other/x.json")
        self.assertIn("allowed input", err)
        self.assertTrue(E.input_allowed("work/m4/catalogues_a3/x.json"))
        self.assertFalse(E.input_allowed("work/m4/catalogues_other/x.json"))
        self.assertFalse(E.input_allowed("raw_catalogue2/x.json"))
        self.assertFalse(E.input_allowed("work/m7/kb/entries_index.jsonl.bak"))
        self.assertFalse(E.input_allowed("raw/apache-kafka/NOTICE2"))
        self.assertFalse(E.input_allowed("raw/strimzi/NOTICE"))

    def test_the_entries_file_and_the_notice_are_allowed_only_at_their_exact_path(self):
        self.assertIn("allowed input", self.refuse_spec(f"path: {P_ENTRIES}", "path: work/m7/kb/other.jsonl"))
        self.setUp()
        self.assertIn("allowed input", self.refuse_spec(f"path: {P_NOTICE}", "path: raw/apache-kafka/docs/NOTICE"))

    def test_there_is_no_command_line_switch_for_the_allowlist(self):
        self.assertNotIn("allow", E.build_parser().format_help().lower())

    def test_the_allowlist_is_a_constant_of_exactly_the_five_inputs(self):
        self.assertEqual(E.INPUT_ALLOWED_DIRS, ("work/m4/catalogues/", "work/m4/catalogues_a3/", "raw_catalogue/"))
        self.assertEqual(E.INPUT_ALLOWED_FILES, ("work/m7/kb/entries_index.jsonl", "raw/apache-kafka/NOTICE"))


class CollectorRuleTests(TempCase):
    """F6: a collector is named only where it clearly observes the condition."""

    def frames_for(self, conditions: dict) -> dict:
        rows = self.env.entry_rows()
        for r in rows:
            if r["id"] in conditions:
                r["applies_when"] = conditions[r["id"]]
        self.env.set_entries(rows)
        out = self.export()
        return {f["id"]: f for comp in ("kafka", "strimzi") for f in read_jsonl(out / f"facts/fact_frames.{comp}.jsonl")}

    def test_not_managed_by_strimzi_no_longer_matches(self):
        frames = self.frames_for({
            "kbe-0004": "The Kafka cluster is not managed by Strimzi",
            "kbe-0005": "Using a Kafka cluster that is not managed by the Cluster Operator"})
        for eid in ("kbe-0004", "kbe-0005"):
            self.assertIsNone(frames[eid]["required_collector"])
            self.assertIsNone(frames[eid]["collector_rule"])

    def test_a_bare_persistent_claim_type_no_longer_matches(self):
        frames = self.frames_for({"kbe-0005": "type=persistent-claim"})
        self.assertIsNone(frames["kbe-0005"]["required_collector"])

    def test_the_kept_branches_match(self):
        frames = self.frames_for({"kbe-0004": "Kafka pods are deployed by the Cluster Operator",
                                  "kbe-0005": "The cluster uses persistent-claim storage"})
        self.assertEqual(frames["kbe-0004"]["collector_rule"], "ownership-managed-by-strimzi")
        self.assertEqual(frames["kbe-0005"]["collector_rule"], "storage-persistent-claim")

    def test_a_whitespace_only_condition_becomes_null(self):
        frames = self.frames_for({"kbe-0005": "   \t "})
        self.assertIsNone(frames["kbe-0005"]["condition"])
        self.assertIsNone(frames["kbe-0005"]["required_collector"])

    def test_the_tracked_rules_on_the_conditions_of_the_real_data(self):
        ids, _ = E.load_collectors(COLLECTORS, PROVENANCE)
        rules, _ = E.load_rules(RULES, ids)

        def rule(cond):
            for rid, _coll, rx in rules:
                if rx.search(cond):
                    return rid
            return None

        self.assertEqual(rule("No in-sync replica is available to take on leadership"), "isr-in-sync-replicas")
        self.assertEqual(rule("Kafka pods were deployed by Strimzi"), "ownership-managed-by-strimzi")
        self.assertEqual(rule("The Strimzi cluster uses persistent-claim volumes"), "storage-persistent-claim")
        for cond in ("For Kafka clusters not managed by Strimzi", "The Kafka cluster is not managed by Strimzi.",
                     "Using a Kafka cluster that is not managed by the Cluster Operator",
                     "For a Kafka cluster that is not managed by Strimzi", "type=persistent-claim"):
            self.assertIsNone(rule(cond), cond)

    def test_the_rules_file_is_read_once(self):
        ids, _ = E.load_collectors(COLLECTORS, PROVENANCE)
        reads = []
        original = E.Path.read_bytes

        def counting(self_path):
            reads.append(self_path.name)
            return original(self_path)

        with mock.patch.object(E.Path, "read_bytes", counting), \
                mock.patch.object(E.Path, "read_text", side_effect=AssertionError("read_text")):
            E.load_rules(RULES, ids)
        self.assertEqual(reads, [RULES.name])


class UpstreamNoticeTests(TempCase):
    """F9: the upstream NOTICE, the statement of changes and the model licences."""

    def setUp(self):
        super().setUp()
        self.out = self.export()
        self.m = self.manifest(self.out)

    def test_the_upstream_notice_is_copied_byte_for_byte(self):
        self.assertEqual((self.out / "notices/apache-kafka/NOTICE").read_bytes(),
                         (self.env.root / P_NOTICE).read_bytes())
        roles = {a["path"]: a["role"] for a in self.m["artifacts"]}
        self.assertEqual(roles["notices/apache-kafka/NOTICE"], "upstream_notice")

    def test_the_generated_notice_says_so(self):
        notice = " ".join((self.out / "NOTICE").read_text(encoding="utf-8").split())
        self.assertIn("The upstream NOTICE file of Apache Kafka is reproduced in notices/apache-kafka/NOTICE.", notice)
        for text in ("Statement of changes", "compiled", "converted from YAML to JSON",
                     "reduced to", "a subset of the fields", "Models and their licences",
                     "- Writer model wrote the entries. Licence: MIT. https://example.org/models/writer",
                     "- Checker model checked the entries. Licence: Apache-2.0. https://example.org/models/checker",
                     "The fixture models ran locally."):
            self.assertIn(text, notice)

    def test_a_changed_upstream_notice_is_a_pin_mismatch(self):
        path = self.env.root / P_NOTICE
        path.write_bytes(path.read_bytes() + b"x")
        rc, _, err = run_main(self.env.args(self.new_out()))
        self.assertEqual(rc, 2)
        self.assertIn("pin mismatch for " + P_NOTICE, err)

    def test_the_spec_models_and_note_are_required(self):
        text = self.env.spec.read_text(encoding="utf-8")
        self.env.spec.write_text(text.replace("  models_note: The fixture models ran locally.\n", ""), encoding="utf-8")
        rc, _, err = run_main(self.env.args(self.new_out()))
        self.assertEqual(rc, 2)
        self.assertIn("models_note", err)


class ExporterRefusalTests(TempCase):
    """F10: inputs the exporter must refuse."""

    def refuse(self) -> str:
        out = self.new_out()
        rc, _, err = run_main(self.env.args(out))
        self.assertEqual(rc, 2, err)
        self.assertFalse((out / "manifest.json").exists())
        return err

    def test_archive_path_inside_the_output_directory(self):
        out = self.new_out()
        archive = out / "inside.tar"
        rc, _, err = run_main(self.env.args(out, "--archive", str(archive)))
        self.assertEqual(rc, 2)
        self.assertIn("inside the output directory", err)
        self.assertFalse(out.exists())

    def test_duplicate_yaml_keys_in_a_crd(self):
        self.env.change_input(P_CRD_S, "    served: true\n", "    served: true\n    served: false\n")
        self.assertIn("duplicate mapping key", self.refuse())

    def test_a_ref_that_is_not_into_definitions(self):
        self.env.change_input(P_K8S, '"#/definitions/io.k8s.api.core.v1.Child"', '"#/parameters/Child"')
        self.assertIn("does not point into #/definitions/", self.refuse())

    def test_a_crd_version_without_a_schema(self):
        path = self.env.root / P_CRD_A
        before = path.read_bytes()
        text = before.decode("utf-8")
        after = text[:text.index("    schema:")].encode("utf-8")
        path.write_bytes(after)
        self.env.replace_in(self.env.spec, sha(before), sha(after))
        self.assertIn("no schema.openAPIV3Schema", self.refuse())

    def test_two_crds_with_the_same_output_name(self):
        copy_rel = "raw_catalogue/strimzi-install/packaging/install/cluster-operator/040-Crd-kafka-copy.yaml"
        shutil.copy(self.env.root / P_CRD_S, self.env.root / copy_rel)
        entry = (f"    - {{component: strimzi, path: {copy_rel}, source_path: "
                 f"packaging/install/cluster-operator/040-Crd-kafka-copy.yaml, "
                 f"sha256: {sha((self.env.root / P_CRD_S).read_bytes())}}}\n")
        self.env.replace_in(self.env.spec, "  kubernetes:\n    path:", entry + "  kubernetes:\n    path:")
        self.assertIn("same output name", self.refuse())

    def test_two_catalogues_that_differ_only_in_case(self):
        new = "work/m4/catalogues_a3/Alpha.json"
        data = b'{"x": 1}' + b"\n"
        (self.env.root / new).write_bytes(data)
        entry = f"  - {{name: Alpha, set: a3, path: {new}, sha256: {sha(data)}}}" + "\n"
        marker = "\n# Hash of the main catalogue pins"
        self.env.replace_in(self.env.spec, marker, entry + marker)
        self.assertIn("differ only in case", self.refuse())

    def test_a_frame_commit_that_differs_from_the_upstream_pin_of_its_repository(self):
        new = "b" * 40
        self.env.replace_in(self.env.spec, f"commit: {STRIMZI_COMMIT}", f"commit: {new}")
        self.env.replace_in(self.env.sources, f"commit: {STRIMZI_COMMIT}", f"commit: {new}")
        self.assertIn("differs from the pinned strimzi commit", self.refuse())


class FailureHandlingTests(TempCase):
    """F8: OSError ends in exit 2 with one line, no traceback, the path as given."""

    def test_output_below_a_regular_file(self):
        blocker = self.tmp / "blocker"
        blocker.write_text("x", encoding="utf-8")
        out = blocker / "bundle"
        rc, _, err = run_main(self.env.args(out))
        self.assertEqual(rc, 2)
        self.assertEqual(len(err.strip().splitlines()), 1, err)
        self.assertIn(str(out), err)
        self.assertNotIn("Traceback", err)

    def test_the_path_is_named_as_given_not_resolved(self):
        real = self.tmp / "real_target_name"
        real.write_text("x", encoding="utf-8")
        link = self.tmp / "given_link"
        os.symlink(real, link)
        out = link / "bundle"
        rc, _, err = run_main(self.env.args(out))
        self.assertEqual(rc, 2)
        self.assertIn("given_link", err)
        self.assertNotIn("real_target_name", err)

    def test_archive_directory_that_does_not_exist_is_checked_before_any_work(self):
        out = self.new_out()
        archive = self.tmp / "nodir" / "x.tar"
        rc, _, err = run_main(self.env.args(out, "--archive", str(archive)))
        self.assertEqual(rc, 2)
        self.assertIn(str(archive.parent), err)
        self.assertFalse(out.exists())

    def test_archive_directory_that_is_not_writable(self):
        ro = self.tmp / "ro"
        ro.mkdir()
        os.chmod(ro, 0o555)
        self.addCleanup(os.chmod, ro, 0o755)
        writable = os.access(ro, os.W_OK | os.X_OK)  # true for a superuser
        out = self.new_out()
        rc, _, err = run_main(self.env.args(out, "--archive", str(ro / "x.tar")))
        self.assertEqual(rc, 0 if writable else 2, err)
        if not writable:
            self.assertIn("not writable", err)
            self.assertFalse(out.exists())

    def test_a_failure_while_writing_the_archive_leaves_no_file(self):
        archive = self.tmp / "x.tar"
        with mock.patch.object(E.tarfile, "open", side_effect=OSError(28, "No space left on device")):
            rc, _, err = run_main(self.env.args(self.new_out(), "--archive", str(archive)))
        self.assertEqual(rc, 2)
        self.assertIn(str(archive), err)
        self.assertIn("No space left on device", err)
        self.assertEqual([p.name for p in self.tmp.iterdir() if p.name.endswith(".part") or p.name == "x.tar"], [])

    def test_a_failed_archive_leaves_a_complete_valid_bundle_directory(self):
        out = self.new_out()
        with mock.patch.object(E.tarfile, "open", side_effect=OSError(28, "No space left on device")):
            rc, _, _ = run_main(self.env.args(out, "--archive", str(self.tmp / "x.tar")))
        self.assertEqual(rc, 2)
        self.assertEqual(E.verify_bundle(out)[0], [])
        rc, _, err = run_main(self.env.args(out))  # a rerun into the same --out is refused
        self.assertEqual(rc, 2)
        self.assertIn("not empty", err)

    def test_a_pre_existing_temporary_name_is_refused_and_kept(self):
        part = self.tmp / ".x.tar.part"
        part.write_bytes(b"mine")
        out = self.new_out()
        rc, _, err = run_main(self.env.args(out, "--archive", str(self.tmp / "x.tar")))
        self.assertEqual(rc, 2)
        self.assertFalse(out.exists())
        self.assertEqual(part.read_bytes(), b"mine")
        self.assertFalse((self.tmp / "x.tar").exists())

    def test_a_good_archive_leaves_no_temporary_file(self):
        archive = self.tmp / "x.tar"
        rc, _, err = run_main(self.env.args(self.new_out(), "--archive", str(archive)))
        self.assertEqual(rc, 0, err)
        self.assertTrue(archive.is_file())
        self.assertEqual(sorted(p.name for p in self.tmp.iterdir() if p.name.startswith(".")), [])

    def test_an_unreadable_record_is_exit_2_and_names_the_path_as_given(self):
        out = self.export()
        record = self.tmp / "missing" / "record.json"
        rc, stdout, err = run_main(["--verify", str(out), "--record", str(record)])
        self.assertEqual(rc, 2)
        self.assertIn(str(record), err)
        self.assertIn("No such file", err)
        self.assertNotIn("Traceback", err)

    def test_verify_messages_do_not_carry_absolute_paths(self):
        out = self.export()
        (out / "manifest.json").unlink()
        rc, stdout, _ = run_main(["--verify", str(out)])
        self.assertEqual(rc, 1)
        self.assertIn("manifest.json cannot be read: No such file or directory", stdout)
        self.assertNotIn(str(self.tmp), stdout)


class VerifyTreeTests(TempCase):
    """F10: byte-exact SHA256SUMS, symlinks and special files."""

    def setUp(self):
        super().setUp()
        self.out = self.export()

    def failing(self) -> str:
        rc, stdout, _ = run_main(["--verify", str(self.out)])
        self.assertEqual(rc, 1, stdout)
        return stdout

    def test_crlf_sha256sums_fails(self):
        path = self.out / "SHA256SUMS"
        path.write_bytes(path.read_bytes().replace(b"\n", b"\r\n"))
        self.assertIn("SHA256SUMS does not match", self.failing())

    def test_manifest_symlink_fails(self):
        real = self.tmp / "manifest-copy.json"
        shutil.move(self.out / "manifest.json", real)
        os.symlink(real, self.out / "manifest.json")
        self.assertIn("manifest.json is a symlink", self.failing())

    def test_sha256sums_symlink_fails(self):
        real = self.tmp / "sums-copy"
        shutil.move(self.out / "SHA256SUMS", real)
        os.symlink(real, self.out / "SHA256SUMS")
        self.assertIn("symlink in the bundle: SHA256SUMS", self.failing())

    def test_any_symlink_fails(self):
        os.symlink(self.out / "NOTICE", self.out / "extra-link")
        self.assertIn("symlink in the bundle: extra-link", self.failing())

    def test_a_directory_symlink_fails(self):
        os.symlink(self.tmp, self.out / "dirlink")
        self.assertIn("directory is a symlink: dirlink", self.failing())

    def test_a_non_regular_file_fails(self):
        os.mkfifo(self.out / "pipe")
        self.assertIn("not a regular file: pipe", self.failing())



# ---------------------------------------------------------------------------------------
# content sources, licences, attributions


ATTRIBUTION = """
attributions:
  kubernetes:
    licence: CC-BY-4.0
    licence_name: Creative Commons Attribution 4.0 International (CC BY 4.0)
    licence_url: https://creativecommons.org/licenses/by/4.0/
    title: Fixture documentation
    author: The Fixture Authors
    repo: https://github.com/kubernetes/website.git
    commit: 18f8e9f6d2b0bc9d33e82ceac8abcfffdf8c1ca8
    source_note: fixture pin
    copyright: The Fixture Authors
    changes: identifiers were extracted into catalogues/gamma.json.
    non_endorsement: This bundle is not endorsed by The Fixture Authors.
    disclaimer: The fixture documentation is provided without warranties.
"""
GAMMA_ORIGIN = '"origin": "raw/strimzi/documentation/modules/x.adoc"'
K8S_REF = ', "also": "raw/kubernetes/content/en/docs/tasks/x.md"'
P_NOTICE_ART = "notices/apache-kafka/NOTICE"


class ContentSourceTests(TempCase):
    """G1: content sources, licences, attributions."""

    def gamma_edit(self, new_origin_text: str) -> None:
        self.env.change_input(P_GAMMA, GAMMA_ORIGIN, new_origin_text)

    def add_k8s_ref(self) -> None:
        self.gamma_edit(GAMMA_ORIGIN + K8S_REF)

    def add_attribution(self, text: str = ATTRIBUTION) -> None:
        with open(self.env.spec, "a", encoding="utf-8") as fh:
            fh.write(text)

    def refuse(self) -> str:
        out = self.new_out()
        rc, stdout, err = run_main(self.env.args(out))
        self.assertEqual(rc, 2, err)
        self.assertEqual(stdout, "")
        self.assertFalse(out.exists())
        return err

    def test_the_fixture_bundle_lists_its_sources_and_licences(self):
        m = self.manifest(self.export())
        cs = m["content_sources"]
        self.assertEqual(sorted(cs), ["apache-kafka", "apache-kafka-tools", "argocd-crds", "kafka-config-pages",
                                      "kubernetes-api", "strimzi", "strimzi-install"])
        self.assertEqual(cs["apache-kafka-tools"], {
            "repo": "https://github.com/apache/kafka.git", "ref": "4.3.2",
            "commit": "0a6c96d3b61167f1141df2032f25f10fd6e118fe", "licence": "Apache-2.0",
            "artifacts": ["catalogues/alpha.json"]})
        # a name of sources.yaml: the commit comes from the frozen pins
        self.assertEqual(cs["apache-kafka"]["commit"], "0a6c96d3b61167f1141df2032f25f10fd6e118fe")
        self.assertEqual(cs["apache-kafka"]["artifacts"], ["facts/fact_frames.kafka.jsonl", P_NOTICE_ART])
        self.assertEqual(cs["strimzi-install"]["artifacts"],
                         ["catalogues/beta.json", "schemas/strimzi/kafkas.kafka.strimzi.io.json"])
        self.assertEqual(cs["strimzi"]["artifacts"], ["catalogues/gamma.json", "facts/fact_frames.strimzi.jsonl"])
        self.assertEqual(cs["kubernetes-api"]["artifacts"], ["schemas/kubernetes/openapi-slice.json"])
        for a in m["artifacts"]:
            self.assertEqual(a["licences"], ["Apache-2.0"], a["path"])
        self.assertEqual(E.verify_bundle(self.tmp / "out1")[0], [])

    def test_a_cc_by_catalogue_with_an_attribution_exports_and_the_notice_names_it(self):
        self.add_k8s_ref()
        self.add_attribution()
        out = self.export()
        m = self.manifest(out)
        k = m["content_sources"]["kubernetes"]
        self.assertEqual(k, {"repo": "https://github.com/kubernetes/website.git",
                             "ref": "18f8e9f6d2b0bc9d33e82ceac8abcfffdf8c1ca8",
                             "commit": "18f8e9f6d2b0bc9d33e82ceac8abcfffdf8c1ca8", "licence": "CC-BY-4.0",
                             "artifacts": ["catalogues/gamma.json"]})
        arts = {a["path"]: a for a in m["artifacts"]}
        # two licences on one artifact, sorted; the others keep one
        self.assertEqual(arts["catalogues/gamma.json"]["licences"], ["Apache-2.0", "CC-BY-4.0"])
        self.assertEqual(arts["catalogues/alpha.json"]["licences"], ["Apache-2.0"])
        for own in ("LICENSE", "NOTICE", "facts/fact-frame.schema.json", "facts/kb_index.json"):
            self.assertEqual(arts[own]["licences"], ["Apache-2.0"], own)
        self.assertEqual(m["content_sources"]["strimzi"]["artifacts"],
                         ["catalogues/gamma.json", "facts/fact_frames.strimzi.jsonl"])
        notice = (out / "NOTICE").read_text(encoding="utf-8")
        flat = " ".join(notice.split())
        for text in ("This bundle is a mixed-licence work", "for everything except the parts of catalogues/gamma.json "
                     "taken from the source kubernetes", "Attribution: kubernetes", "Title of the work: Fixture documentation",
                     "Author: The Fixture Authors", "commit 18f8e9f6d2b0bc9d33e82ceac8abcfffdf8c1ca8 (fixture pin)",
                     "Licence: Creative Commons Attribution 4.0 International (CC BY 4.0), https://creativecommons.org/licenses/by/4.0/",
                     "Changes were made: identifiers were extracted into catalogues/gamma.json.",
                     "This bundle is not endorsed by The Fixture Authors.",
                     "The fixture documentation is provided without warranties.",
                     "- kubernetes: https://github.com/kubernetes/website.git"):
            self.assertIn(text, flat)
        self.assertNotIn("All content sources are licensed under the Apache License", notice)
        self.assertEqual(E.verify_bundle(out)[0], [])

    def test_the_same_catalogue_without_an_attribution_is_refused(self):
        self.add_k8s_ref()
        err = self.refuse()
        self.assertIn("kubernetes", err)
        self.assertIn("CC-BY-4.0", err)
        self.assertIn("no attribution", err)

    def test_an_attribution_that_no_artifact_draws_on_is_refused(self):
        self.add_attribution()
        self.assertIn("no artifact draws on", self.refuse())

    def test_an_attribution_that_differs_from_the_tracked_definition_is_refused(self):
        for old, new, needle in (
                ("    licence: CC-BY-4.0\n", "    licence: CC-BY-3.0\n", "licence"),
                ("    repo: https://github.com/kubernetes/website.git\n",
                 "    repo: https://github.com/kubernetes/other.git\n", "repo"),
                ("    commit: 18f8e9f6d2b0bc9d33e82ceac8abcfffdf8c1ca8\n", "    commit: " + "a" * 40 + "\n", "commit")):
            with self.subTest(field=needle):
                self.setUp()
                self.add_k8s_ref()
                self.add_attribution(ATTRIBUTION.replace(old, new))
                self.assertIn(f"attributions.kubernetes: {needle}", self.refuse())

    def test_the_attribution_must_have_all_its_fields(self):
        self.add_k8s_ref()
        self.add_attribution(ATTRIBUTION.replace("    disclaimer: The fixture documentation is provided without warranties.\n", ""))
        self.assertIn("attributions.kubernetes", self.refuse())

    def test_an_unknown_source_name_in_a_sources_block_is_refused(self):
        self.gamma_edit(GAMMA_ORIGIN + ', "sources": {"no-such-source": {"license": "Apache-2.0"}}')
        self.assertIn("'no-such-source'", self.refuse())

    def test_an_unknown_source_name_in_a_path_reference_is_refused(self):
        for ref in ("raw/no-such-source/a.md", "raw_catalogue/no-such-source/a.md"):
            with self.subTest(ref=ref):
                self.setUp()
                self.gamma_edit(GAMMA_ORIGIN + f', "also": "{ref}"')
                self.assertIn("'no-such-source'", self.refuse())

    def test_a_path_reference_must_start_at_a_path_boundary(self):
        # "withdraw/x/" and "myraw_catalogue/x/" are not path references
        self.gamma_edit(GAMMA_ORIGIN + ', "also": "withdraw/x/y and myraw_catalogue/z/w"')
        self.export()

    def test_a_licence_in_a_sources_block_that_differs_from_the_tracked_definition_is_refused(self):
        self.gamma_edit(GAMMA_ORIGIN + ', "sources": {"strimzi-install": {"license": "MIT"}}')
        err = self.refuse()
        self.assertIn("states licence 'MIT'", err)
        self.assertIn("strimzi-install", err)
        self.setUp()
        self.gamma_edit(GAMMA_ORIGIN + ', "sources": {"strimzi-install": {"license": "Apache-2.0"}}')
        self.export()

    def test_a_block_that_states_the_licence_of_a_cc_by_source_must_agree_too(self):
        self.gamma_edit(GAMMA_ORIGIN + ', "sources": {"kubernetes": {"license": "Apache-2.0"}}')
        self.add_attribution()
        self.assertIn("states licence 'Apache-2.0'", self.refuse())

    def test_a_malformed_sources_block_is_refused(self):
        self.gamma_edit(GAMMA_ORIGIN + ', "sources": ["strimzi"]')
        self.assertIn("sources block is not a mapping", self.refuse())

    def test_a_catalogue_with_no_content_source_is_refused(self):
        self.gamma_edit('"origin": "no source here"')
        self.assertIn("no content source found", self.refuse())

    def test_a_catalogue_that_is_not_json_is_refused(self):
        self.gamma_edit('"origin": "x"}\n{"y"')
        self.assertIn("not valid", self.refuse())

    def test_a_declared_source_resolves_a_name_that_no_tracked_list_defines(self):
        self.gamma_edit(GAMMA_ORIGIN + ', "also": "raw_catalogue/apache-kafka-api/x.java"')
        self.assertIn("'apache-kafka-api'", self.refuse())
        self.setUp()
        self.gamma_edit(GAMMA_ORIGIN + ', "also": "raw_catalogue/apache-kafka-api/x.java"')
        self.add_declared("apache-kafka-api")
        m = self.manifest(self.export())
        self.assertEqual(m["content_sources"]["apache-kafka-api"], {
            "repo": "https://github.com/apache/kafka.git", "ref": "4.3.2",
            "commit": "0a6c96d3b61167f1141df2032f25f10fd6e118fe", "licence": "Apache-2.0",
            "artifacts": ["catalogues/gamma.json"]})

    def add_declared(self, name: str, licence: str = "Apache-2.0", commit: str = "0a6c96d3b61167f1141df2032f25f10fd6e118fe") -> None:
        with open(self.env.spec, "a", encoding="utf-8") as fh:
            fh.write(f"\ndeclared_sources:\n  {name}:\n    repo: https://github.com/apache/kafka.git\n"
                     f"    ref: 4.3.2\n    commit: {commit}\n    licence: {licence}\n")

    def test_a_declaration_that_repeats_a_tracked_name_is_refused(self):
        self.add_declared("strimzi-install")
        self.assertIn("declared in the spec and is also in a tracked source list", self.refuse())

    def test_a_declared_non_apache_source_needs_an_attribution_too(self):
        self.gamma_edit(GAMMA_ORIGIN + ', "also": "raw_catalogue/apache-kafka-api/x.java"')
        self.add_declared("apache-kafka-api", licence="MIT")
        self.assertIn("no attribution", self.refuse())

    def test_a_bad_declaration_is_refused(self):
        self.add_declared("apache-kafka-api", commit="abc")
        self.assertIn("declared_sources.apache-kafka-api.commit", self.refuse())

    def test_a_source_of_sources_yaml_without_a_frozen_pin_is_refused(self):
        self.add_k8s_ref()
        self.add_attribution()
        frozen = json.loads(self.env.frozen.read_text(encoding="utf-8"))
        del frozen["index"]["source_commits"]["kubernetes"]
        self.env.frozen.write_text(json.dumps(frozen), encoding="utf-8")
        err = self.refuse()
        self.assertIn("source 'kubernetes' has no commit in the frozen pins", err)

    def test_a_cc_by_source_in_a_frame_is_still_refused_even_with_an_attribution(self):
        self.add_attribution()

        def to_k8s(r):
            r["sources"][0].update(source="kubernetes", commit="18f8e9f6d2b0bc9d33e82ceac8abcfffdf8c1ca8",
                                   path="raw/kubernetes/content/x.md")
        rows = self.env.entry_rows()
        for r in rows:
            if r["id"] == "kbe-0001":
                to_k8s(r)
        self.env.set_entries(rows)
        self.assertIn("not Apache-2.0", self.refuse())

    def test_the_notice_is_the_same_for_the_same_inputs(self):
        self.add_k8s_ref()
        self.add_attribution()
        a, b = self.export(), self.export()
        self.assertEqual((a / "NOTICE").read_bytes(), (b / "NOTICE").read_bytes())


class ContentVerifyTests(TempCase):
    """G1: --verify checks content_sources and licences against each other."""

    def setUp(self):
        super().setUp()
        self.out = self.export()

    def problems(self, fn) -> str:
        rewrite_consistently(self.out, fn)
        rc, stdout, _ = run_main(["--verify", str(self.out)])
        self.assertEqual(rc, 1, stdout)
        return stdout

    def test_a_fresh_bundle_passes(self):
        self.assertEqual(E.verify_bundle(self.out)[0], [])

    def test_a_changed_licences_field_fails(self):
        def change(m):
            for a in m["artifacts"]:
                if a["path"] == "catalogues/alpha.json":
                    a["licences"] = ["CC-BY-4.0"]
        self.assertIn("artifact catalogues/alpha.json has licences ['CC-BY-4.0'], content_sources gives ['Apache-2.0']",
                      self.problems(change))

    def test_a_missing_or_malformed_licences_field_fails(self):
        for value in ("drop", [], "Apache-2.0", [1]):
            with self.subTest(value=value):
                self.setUp()

                def change(m, value=value):
                    for a in m["artifacts"]:
                        if a["path"] == "catalogues/beta.json":
                            if value == "drop":
                                del a["licences"]
                            else:
                                a["licences"] = value
                self.assertIn("artifact catalogues/beta.json has no licences list", self.problems(change))

    def test_a_changed_source_licence_fails(self):
        def change(m):
            m["content_sources"]["strimzi"]["licence"] = "CC-BY-4.0"
        out = self.problems(change)
        self.assertIn("artifact facts/fact_frames.strimzi.jsonl has licences ['Apache-2.0'], content_sources gives ['CC-BY-4.0']", out)
        self.assertIn("manifest facts.sources.strimzi disagrees with content_sources", out)

    def test_a_source_that_names_a_missing_artifact_fails(self):
        def change(m):
            m["content_sources"]["strimzi"]["artifacts"].append("catalogues/nope.json")
        self.assertIn("content_sources.strimzi names catalogues/nope.json, which is not an artifact", self.problems(change))

    def test_an_artifact_that_no_source_names_fails(self):
        def change(m):
            m["content_sources"]["apache-kafka-tools"]["artifacts"] = ["catalogues/beta.json"]
        out = self.problems(change)
        self.assertIn("artifact catalogues/alpha.json is named by no content source", out)

    def test_an_own_file_named_by_a_source_fails(self):
        def change(m):
            m["content_sources"]["strimzi"]["artifacts"].append("NOTICE")
            m["content_sources"]["strimzi"]["artifacts"].sort()
        self.assertIn("content_sources.strimzi names NOTICE, which is this project's own file", self.problems(change))

    def test_an_own_file_with_another_licence_fails(self):
        def change(m):
            for a in m["artifacts"]:
                if a["path"] == "LICENSE":
                    a["licences"] = ["MIT"]
        self.assertIn("artifact LICENSE has licences ['MIT'], content_sources gives ['Apache-2.0']", self.problems(change))

    def test_missing_or_malformed_content_sources_fail(self):
        def drop(m):
            del m["content_sources"]
        self.assertIn("manifest field missing: content_sources", self.problems(drop))
        self.setUp()

        def empty(m):
            m["content_sources"] = {}
        self.assertIn("content_sources is not a non-empty object", self.problems(empty))
        self.setUp()

        def bad(m):
            m["content_sources"]["strimzi"] = {"repo": "x", "commit": "y"}
            m["content_sources"]["apache-kafka"]["artifacts"] = []
            m["content_sources"]["kubernetes-api"]["artifacts"] = ["b", "a"]
        out = self.problems(bad)
        self.assertIn("content_sources.strimzi lacks repo, commit or licence", out)
        self.assertIn("content_sources.apache-kafka.artifacts is not a non-empty list of paths", out)
        self.assertIn("content_sources.kubernetes-api.artifacts is not sorted and unique", out)


class FactsSourcesVerifyTests(TempCase):
    """G3: the three problems that --verify reports for facts.sources."""

    def setUp(self):
        super().setUp()
        self.out = self.export()

    def run_verify(self, fn) -> str:
        rewrite_consistently(self.out, fn)
        rc, stdout, _ = run_main(["--verify", str(self.out)])
        self.assertEqual(rc, 1, stdout)
        return stdout

    def test_a_commit_that_differs_from_the_frames_fails(self):
        def change(m):
            m["facts"]["sources"]["apache-kafka"]["commit"] = "f" * 40
        self.assertIn("frame source apache-kafka disagrees with manifest facts.sources", self.run_verify(change))

    def test_a_repo_that_differs_from_the_frames_fails(self):
        def change(m):
            m["facts"]["sources"]["strimzi"]["repo"] = "https://example.org/other.git"
        self.assertIn("frame source strimzi disagrees with manifest facts.sources", self.run_verify(change))

    def test_a_source_without_a_licence_fails(self):
        def change(m):
            del m["facts"]["sources"]["apache-kafka"]["licence"]
        self.assertIn("manifest facts.sources.apache-kafka lacks repo, commit or licence", self.run_verify(change))

    def test_a_missing_or_empty_sources_block_fails(self):
        def drop(m):
            del m["facts"]["sources"]
        self.assertIn("manifest facts.sources is missing", self.run_verify(drop))
        self.setUp()

        def empty(m):
            m["facts"]["sources"] = {}
        out = self.run_verify(empty)
        self.assertIn("manifest facts.sources is missing", out)
        self.assertIn("frame source apache-kafka disagrees with manifest facts.sources", out)


# ---------------------------------------------------------------------------------------
# symlinks below the data root


class SymlinkInputTests(TempCase):
    """G2: no component below the data root may be a symlink, and the file must be a regular file."""

    def refuse(self) -> str:
        out = self.new_out()
        rc, stdout, err = run_main(self.env.args(out))
        self.assertEqual(rc, 2, err)
        self.assertEqual(stdout, "")
        self.assertFalse(out.exists())
        return err

    def test_a_file_symlink_in_an_allowed_directory_to_another_directory_of_the_data_root(self):
        target = self.env.root / "work" / "elsewhere" / "gamma.json"
        target.parent.mkdir(parents=True)
        shutil.copy(self.env.root / P_GAMMA, target)
        (self.env.root / P_GAMMA).unlink()
        os.symlink(target, self.env.root / P_GAMMA)  # same bytes, so the pin matches
        err = self.refuse()
        self.assertIn("symlink component", err)
        self.assertIn(P_GAMMA, err)
        self.assertNotIn(str(self.tmp), err)

    def test_a_relative_file_symlink_is_refused_too(self):
        link = self.env.root / P_GAMMA
        data = link.read_bytes()
        link.unlink()
        (self.env.root / "work" / "m4" / "hidden.json").write_bytes(data)
        os.symlink("../hidden.json", link)
        self.assertIn("symlink component", self.refuse())

    def test_an_allowed_directory_that_is_a_symlink(self):
        real = self.env.root / "work" / "m4" / "real_a3"
        os.rename(self.env.root / "work" / "m4" / "catalogues_a3", real)
        os.symlink(real, self.env.root / "work" / "m4" / "catalogues_a3")
        err = self.refuse()
        self.assertIn("symlink component (work/m4/catalogues_a3)", err)

    def test_a_directory_symlink_higher_up_is_refused(self):
        os.rename(self.env.root / "raw_catalogue", self.env.root / "moved")
        os.symlink(self.env.root / "moved", self.env.root / "raw_catalogue")
        self.assertIn("symlink component (raw_catalogue)", self.refuse())

    def test_an_input_that_is_a_directory_or_a_fifo_is_refused(self):
        link = self.env.root / P_GAMMA
        link.unlink()
        os.mkfifo(link)  # not read: the kind of file is checked first
        self.assertIn("not a regular file", self.refuse())
        link.unlink()
        link.mkdir()
        self.assertIn("not a regular file", self.refuse())

    def test_a_parent_that_is_a_file_is_refused(self):
        shutil.rmtree(self.env.root / "raw" / "apache-kafka")
        (self.env.root / "raw" / "apache-kafka").write_text("x", encoding="utf-8")
        self.assertIn("is not a directory", self.refuse())

    def test_the_data_root_itself_may_be_a_symlink(self):
        link = self.tmp / "data_root_link"
        os.symlink(self.env.root, link)
        out_direct = self.export()
        args = self.env.args(self.new_out())
        args[args.index("--data-root") + 1] = str(link)
        out_via_link = Path(args[1])
        rc, _, err = run_main(args)
        self.assertEqual(rc, 0, err)
        self.assertEqual(tree(out_direct), tree(out_via_link))


# ---------------------------------------------------------------------------------------
# --verify reads only what passed the path checks (review fixes 1 to 3)


@contextlib.contextmanager
def recorded_reads():
    """Record the real path of every file opened through open, Path.open, Path.read_bytes,
    Path.read_text and os.open while the block runs."""
    seen: list = []
    real_open, real_path_open = builtins.open, Path.open
    real_rb, real_rt, real_osopen = Path.read_bytes, Path.read_text, os.open

    def note(path):
        try:
            seen.append(os.path.realpath(os.fspath(path)))
        except TypeError:  # a file descriptor
            pass

    def r_open(file, *a, **k):
        note(file)
        return real_open(file, *a, **k)

    def r_path_open(self, *a, **k):
        if not inside:
            note(self)
        return real_path_open(self, *a, **k)

    inside = []  # Path.read_bytes and read_text call Path.open: count one read, not two

    def r_rb(self):
        note(self)
        inside.append(1)
        try:
            return real_rb(self)
        finally:
            inside.pop()

    def r_rt(self, *a, **k):
        note(self)
        inside.append(1)
        try:
            return real_rt(self, *a, **k)
        finally:
            inside.pop()

    def r_osopen(path, *a, **k):
        note(path)
        return real_osopen(path, *a, **k)

    with mock.patch.object(builtins, "open", r_open), mock.patch.object(Path, "open", r_path_open), \
            mock.patch.object(Path, "read_bytes", r_rb), mock.patch.object(Path, "read_text", r_rt), \
            mock.patch.object(os, "open", r_osopen):
        yield seen


class VerifyReadDisciplineTests(TempCase):
    """--verify opens no file unless its manifest path passed safe_relative and a component-wise
    lstat check under the bundle directory (no symlink component, a regular file at the end)."""

    def setUp(self):
        super().setUp()
        self.out = self.export()
        self.outside = self.tmp / "outside"
        self.outside.mkdir()

    def verify(self, directory=None, *extra):
        with recorded_reads() as seen:
            rc, stdout, err = run_main(["--verify", str(directory or self.out), *extra])
        return rc, stdout, err, seen

    def assert_never_read(self, seen, *forbidden: Path):
        """No recorded path is below any of the forbidden paths (compared by real path)."""
        for f in forbidden:
            base = os.path.realpath(f)
            for path in seen:
                self.assertFalse(path == base or path.startswith(base + os.sep),
                                 f"{path} was opened")

    def test_a_fresh_export_and_a_bundle_reached_through_a_symlink_verify(self):
        rc, stdout, err, _ = self.verify()
        self.assertEqual((rc, err), (0, ""), stdout)
        self.assertIn("PASS", stdout)
        link = self.tmp / "bundle_link"
        os.symlink(self.out, link)
        rc, stdout, err, _ = self.verify(link)
        self.assertEqual(rc, 0, stdout)
        self.assertIn("PASS", stdout)

    def test_dot_dot_path_in_fact_frames_is_never_opened(self):
        data = (self.out / "facts" / "fact_frames.kafka.jsonl").read_bytes()
        (self.tmp / "outside.jsonl").write_bytes(data)

        def move(m):
            for a in m["artifacts"]:
                if a["path"] == "facts/fact_frames.kafka.jsonl":
                    a["path"] = "../outside.jsonl"
        rewrite_consistently(self.out, move)
        rc, stdout, _, seen = self.verify()
        self.assertEqual(rc, 1, stdout)
        self.assertIn("'..'", stdout)
        self.assert_never_read(seen, self.tmp / "outside.jsonl")

    def test_absolute_paths_in_facts_roles_are_never_opened(self):
        for rel in ("facts/fact_frames.kafka.jsonl", "facts/kb_index.json", "facts/fact-frame.schema.json"):
            with self.subTest(rel=rel):
                out = self.export()
                target = self.outside / Path(rel).name
                shutil.copy(out / rel, target)

                def move(m, rel=rel, target=target):
                    for a in m["artifacts"]:
                        if a["path"] == rel:
                            a["path"] = str(target)
                rewrite_consistently(out, move)
                rc, stdout, _, seen = self.verify(out)
                self.assertEqual(rc, 1, stdout)
                self.assertIn("absolute path", stdout)
                self.assertNotIn(str(self.tmp), stdout.replace(str(target), ""))
                self.assert_never_read(seen, self.outside)

    def test_a_symlinked_intermediate_directory_is_refused_without_reading_through_it(self):
        for name in ("facts", "catalogues"):
            with self.subTest(name=name):
                out = self.export()
                copy = self.tmp / f"copy_of_{name}_{self.counter}"
                shutil.copytree(out / name, copy)  # identical contents: every hash matches
                shutil.rmtree(out / name)
                os.symlink(copy, out / name)
                rc, stdout, _, seen = self.verify(out)
                self.assertEqual(rc, 1, stdout)
                self.assertIn(f"has a symlink component ({name})", stdout)
                self.assertNotIn("sha256 mismatch", stdout)
                self.assert_never_read(seen, copy)

    def test_an_intermediate_component_that_is_a_file_is_refused(self):
        def nest(m):
            for a in m["artifacts"]:
                if a["path"] == "catalogues/alpha.json":
                    a["path"] = "NOTICE/alpha.json"
        rewrite_consistently(self.out, nest)
        rc, stdout, _, _ = self.verify()
        self.assertEqual(rc, 1, stdout)
        self.assertIn("NOTICE is not a directory", stdout)

    def test_sha256sums_as_a_symlink_is_not_read(self):
        outside = self.outside / "SHA256SUMS"
        outside.write_bytes((self.out / "SHA256SUMS").read_bytes())
        (self.out / "SHA256SUMS").unlink()
        os.symlink(outside, self.out / "SHA256SUMS")
        rc, stdout, _, seen = self.verify()
        self.assertEqual(rc, 1, stdout)
        self.assertIn("SHA256SUMS cannot be read", stdout)
        self.assert_never_read(seen, outside)

    def test_sha256sums_as_a_directory_fails(self):
        (self.out / "SHA256SUMS").unlink()
        (self.out / "SHA256SUMS").mkdir()
        rc, stdout, _, _ = self.verify()
        self.assertEqual(rc, 1, stdout)
        self.assertIn("SHA256SUMS cannot be read", stdout)

    def test_sha256sums_as_a_fifo_is_not_opened(self):
        (self.out / "SHA256SUMS").unlink()
        os.mkfifo(self.out / "SHA256SUMS")
        # A subprocess with a timeout: a FIFO that was opened for reading would block for ever.
        proc = subprocess.run([sys.executable, str(SCRIPTS / "export_public_bundle.py"),
                               "--verify", str(self.out)],
                              capture_output=True, text=True, timeout=60, cwd=self.tmp)
        self.assertEqual(proc.returncode, 1, proc.stdout + proc.stderr)
        self.assertIn("SHA256SUMS cannot be read", proc.stdout)

    def test_a_symlinked_manifest_is_not_read_at_all(self):
        outside = self.outside / "manifest.json"
        shutil.move(self.out / "manifest.json", outside)
        os.symlink(outside, self.out / "manifest.json")
        digest = sha(outside.read_bytes())
        record = self.tmp / "record.json"
        shutil.copy(outside, record)
        for extra in ((), ("--record", str(record)), ("--manifest-sha256", digest),
                      ("--record", str(record), "--manifest-sha256", digest)):
            with self.subTest(extra=extra):
                rc, stdout, _, seen = self.verify(self.out, *extra)
                self.assertEqual(rc, 1, stdout)
                self.assertIn("manifest.json is a symlink", stdout)
                self.assertNotIn(digest, stdout)
                self.assertNotRegex(stdout, r"manifest_sha256=[0-9a-f]{64}")
                self.assert_never_read(seen, outside)
                if extra:
                    self.assertIn("not possible", stdout)

    def test_a_directory_as_manifest_is_not_read(self):
        (self.out / "manifest.json").unlink()
        (self.out / "manifest.json").mkdir()
        rc, stdout, _, _ = self.verify(self.out, "--manifest-sha256", "0" * 64)
        self.assertEqual(rc, 1, stdout)
        self.assertNotRegex(stdout, r"manifest_sha256=[0-9a-f]{64}")

    def test_the_manifest_is_read_once_and_the_hash_is_of_those_bytes(self):
        raw = (self.out / "manifest.json").read_bytes()
        with recorded_reads() as seen:
            rc, stdout, _ = run_main(["--verify", str(self.out), "--manifest-sha256", sha(raw)])
        self.assertEqual(rc, 0, stdout)
        self.assertIn(f"manifest_sha256={sha(raw)}", stdout)
        self.assertEqual(seen.count(os.path.realpath(self.out / "manifest.json")), 1)

    def test_bytes_must_be_a_non_negative_int_and_not_a_bool(self):
        (self.out / "NOTICE").write_bytes(b"x")  # one byte, so that True == 1 would pass the size check

        def set_bytes(value):
            def fn(m):
                for a in m["artifacts"]:
                    if a["path"] == "NOTICE":
                        a["sha256"], a["bytes"] = sha(b"x"), value
            return fn
        rewrite_consistently(self.out, set_bytes(1))
        rc, stdout, _, _ = self.verify()
        self.assertEqual(rc, 0, stdout)  # control: the honest value passes
        for value in (True, False, -1, 1.0, "12", None):
            with self.subTest(value=value):
                rewrite_consistently(self.out, set_bytes(value))
                rc, stdout, _, _ = self.verify()
                self.assertEqual(rc, 1, stdout)
                self.assertIn("malformed artifact entry", stdout)

    def test_facts_integers_must_be_non_negative_ints_and_not_bools(self):
        for field in ("frames", "conditional_frames", "frames_with_collector"):
            for value in (True, -1, 1.0, "3"):
                with self.subTest(field=field, value=value):
                    out = self.export()
                    rewrite_consistently(out, lambda m: m["facts"].update({field: value}))
                    rc, stdout, _, _ = self.verify(out)
                    self.assertEqual(rc, 1, stdout)
                    self.assertIn(f"facts.{field} is not a non-negative integer", stdout)
        for field in ("sample_size", "rated_ok", "bar_fixed_beforehand"):
            for value in (True, -1, 1.5):
                with self.subTest(audit=field, value=value):
                    out = self.export()
                    rewrite_consistently(out, lambda m: m["facts"]["audit"].update({field: value}))
                    rc, stdout, _, _ = self.verify(out)
                    self.assertEqual(rc, 1, stdout)
                    self.assertIn(f"facts.audit.{field} is not a non-negative integer", stdout)

    def test_a_missing_frame_file_is_reported_not_opened(self):
        (self.out / "facts" / "fact_frames.kafka.jsonl").unlink()
        rc, stdout, _, _ = self.verify()
        self.assertEqual(rc, 1, stdout)
        self.assertIn("artifact missing: facts/fact_frames.kafka.jsonl", stdout)
        self.assertIn("cannot check the facts", stdout)

    def test_read_bundle_file_refuses_what_is_not_plain(self):
        d = self.out
        data, kind, _ = E.read_bundle_file(d, "NOTICE")
        self.assertEqual((data is not None, kind), (True, None))
        for rel, expected in (("nothing", "missing"), ("../x", "refused"), ("/etc/hosts", "refused"),
                              ("facts", "refused"), ("NOTICE/x", "refused")):
            data, kind, message = E.read_bundle_file(d, rel)
            self.assertEqual((data, kind), (None, expected), rel)
            self.assertNotIn(str(self.tmp), message)


class VerifyMalformedContentTests(TempCase):
    """--verify collects a problem for malformed frame, index and manifest content; it never raises."""

    def setUp(self):
        super().setUp()
        self.out = self.export()

    def replace_artifact(self, rel: str, data: bytes) -> None:
        (self.out / rel).write_bytes(data)

        def fn(m):
            for a in m["artifacts"]:
                if a["path"] == rel:
                    a["sha256"], a["bytes"] = sha(data), len(data)
        rewrite_consistently(self.out, fn)

    def frame_lines(self, rel="facts/fact_frames.kafka.jsonl") -> list:
        return [l for l in (self.out / rel).read_text(encoding="utf-8").split("\n") if l]

    def change_first_frame(self, fn_or_raw, rel="facts/fact_frames.kafka.jsonl"):
        lines = self.frame_lines(rel)
        if callable(fn_or_raw):
            frame = json.loads(lines[0])
            fn_or_raw(frame)
            lines[0] = json.dumps(frame, sort_keys=True)
        else:
            lines[0] = fn_or_raw
        self.replace_artifact(rel, ("\n".join(lines) + "\n").encode("utf-8"))

    def failing(self) -> str:
        rc, stdout, err = run_main(["--verify", str(self.out)])
        self.assertEqual(rc, 1, stdout + err)
        self.assertRegex(stdout, r"(?m)^FAIL ")
        for text in ("Traceback", "internal error"):
            self.assertNotIn(text, stdout + err)
        return stdout

    def test_control_unchanged_frames_still_pass(self):
        self.change_first_frame(lambda f: None)
        rc, stdout, _ = run_main(["--verify", str(self.out)])
        self.assertEqual(rc, 0, stdout)

    def test_frame_sources_null_empty_list_of_null_and_string(self):
        for value in (None, [], [None], "x", [{"source": 5, "commit": "c", "repo": "r", "path": "p"}],
                      [{"source": "s"}], [["s"]]):
            with self.subTest(value=value):
                self.change_first_frame(lambda f: f.update(sources=value))
                out = self.failing()
                self.assertIn("facts/fact_frames.kafka.jsonl:1: sources", out)

    def test_frame_line_that_is_an_array_or_not_json(self):
        self.change_first_frame("[1, 2]")
        self.assertIn("fact_frames.kafka.jsonl:1: the frame is not a JSON object", self.failing())
        self.change_first_frame("{not json")
        self.assertIn("fact_frames.kafka.jsonl:1: not valid JSON", self.failing())
        self.change_first_frame("[" * 100000)  # deeper than the parser allows
        self.assertIn("fact_frames.kafka.jsonl:1: not valid JSON", self.failing())

    def test_frame_field_types(self):
        for field, value in (("id", 5), ("component", None), ("required_collector", 7),
                             ("condition", ["x"]), ("collector_rule", 1), ("kind", 3)):
            with self.subTest(field=field):
                self.change_first_frame(lambda f: f.update({field: value}))
                self.assertIn(f"fact_frames.kafka.jsonl:1: {field} is not", self.failing())

    def test_frame_source_reference_that_is_a_list_is_not_hashed(self):
        self.change_first_frame(lambda f: f["sources"][0].update(source=["a"]))
        self.assertIn("sources[0].source is not a non-empty string", self.failing())

    def test_many_bad_lines_are_capped(self):
        rel = "facts/fact_frames.kafka.jsonl"
        n = len(self.frame_lines(rel))
        self.replace_artifact(rel, b"[]\n" * 100)
        out = self.failing()
        self.assertEqual(out.count("is not a JSON object"), E.PROBLEM_LIMIT)
        self.assertIn(f"{rel}: and {100 - E.PROBLEM_LIMIT} more problems", out)
        self.assertGreater(n, 0)

    def test_frame_file_that_is_not_utf8(self):
        self.replace_artifact("facts/fact_frames.kafka.jsonl", b"\xff\xfe\n")
        self.assertIn("not valid UTF-8", self.failing())

    def test_kb_index_wrong_types(self):
        rel = "facts/kb_index.json"
        good = json.loads((self.out / rel).read_text(encoding="utf-8"))
        for name, value in (("by_collector", None), ("by_kind", {"x": "y"}), ("conditional", {}),
                            ("components", []), ("frames", True), ("by_config_key", {"k": [1]}),
                            ("format", "x")):
            with self.subTest(field=name):
                index = dict(good)
                index[name] = value
                self.replace_artifact(rel, E.canonical_json(index))
                self.assertIn(f"{rel}: {name} is not" if name != "format" else f"{rel}: format is not",
                              self.failing())
        self.replace_artifact(rel, E.canonical_json([1, 2]))
        self.assertIn(f"{rel}: the index is not an object", self.failing())
        self.replace_artifact(rel, b"nope")
        self.assertIn(f"{rel}: not valid UTF-8 JSON", self.failing())

    def test_manifest_wrong_types(self):
        cases = {
            "facts null": lambda m: m.update(facts=None),
            "facts.sources null": lambda m: m["facts"].update(sources=None),
            "facts.audit list": lambda m: m["facts"].update(audit=[]),
            "facts.sources item": lambda m: m["facts"]["sources"].update(x=None),
            "artifacts null item": lambda m: m["artifacts"].append(None),
            "artifact path number": lambda m: m["artifacts"][0].update(path=5),
            "artifact role number": lambda m: m["artifacts"][0].update(role=5),
            "content_sources list": lambda m: m.update(content_sources=[]),
            "content_sources item": lambda m: m["content_sources"].update(x=None),
            "content_sources artifacts": lambda m: next(iter(m["content_sources"].values())).update(artifacts=[5]),
            "inputs null": lambda m: m.update(inputs=None),
            "counts list": lambda m: m.update(counts=[]),
            "counts bool": lambda m: m["counts"].update(artifacts=True),
            "upstream list": lambda m: m.update(upstream=[]),
            "artifacts string": lambda m: m.update(artifacts="x"),
        }
        for name, fn in cases.items():
            with self.subTest(name):
                self.out = self.export()
                m = self.manifest(self.out)
                fn(m)
                entries = [(a["sha256"], a["path"]) for a in m["artifacts"]
                           if isinstance(a, dict) and isinstance(a.get("path"), str)] \
                    if isinstance(m["artifacts"], list) else []
                if isinstance(m["artifacts"], list):
                    m["bundle_sha256"] = sha(E.sums_text(entries).encode("utf-8"))
                raw = E.canonical_json(m)
                (self.out / "manifest.json").write_bytes(raw)
                (self.out / "SHA256SUMS").write_bytes(
                    E.sums_text(entries + [(sha(raw), "manifest.json")]).encode("utf-8"))
                self.failing()

    def test_the_last_line_net_is_one_line_without_the_message(self):
        secret = "/some/absolute/path"
        with mock.patch.object(E, "verify_bundle", side_effect=KeyError(secret)):
            rc, stdout, err = run_main(["--verify", str(self.out)])
        self.assertEqual(rc, 1)
        self.assertIn("PROBLEM internal error while verifying: KeyError\n", stdout)
        self.assertNotIn(secret, stdout + err)
        self.assertNotIn("Traceback", stdout + err)
        self.assertEqual(len([l for l in stdout.splitlines() if l.startswith("PROBLEM")]), 1)


class TamperCase(TempCase):
    """Tamper with one artifact of a fresh export and make every checksum agree with it again, so
    that only a content rule of --verify can catch the change."""

    KAFKA = "facts/fact_frames.kafka.jsonl"
    INDEX = "facts/kb_index.json"

    def setUp(self):
        super().setUp()
        self.out = self.export()
        self.original = {rel: (self.out / rel).read_bytes() for rel in (self.KAFKA, self.INDEX)}

    def replace_artifact(self, rel: str, data: bytes, also=None) -> None:
        (self.out / rel).write_bytes(data)

        def fn(m):
            for a in m["artifacts"]:
                if a["path"] == rel:
                    a["sha256"], a["bytes"] = sha(data), len(data)
            if also:
                also(m)
        rewrite_consistently(self.out, fn)

    def frames(self) -> list:
        return [json.loads(l) for l in self.original[self.KAFKA].decode("utf-8").split("\n") if l]

    def write_frames(self, frames: list, also=None) -> None:
        self.replace_artifact(self.KAFKA, "".join(E.frame_line(f) for f in frames).encode("utf-8"), also)

    def write_index(self, fn) -> None:
        index = json.loads(self.original[self.INDEX].decode("utf-8"))
        fn(index)
        self.replace_artifact(self.INDEX, E.canonical_json(index))

    def assert_checksums_agree(self) -> None:
        """The tampered bundle is self-consistent: every artifact hash, bundle_sha256 and SHA256SUMS."""
        m = self.manifest(self.out)
        for a in m["artifacts"]:
            data = (self.out / a["path"]).read_bytes()
            self.assertEqual((sha(data), len(data)), (a["sha256"], a["bytes"]), a["path"])
        lines = "".join(f"{a['sha256']}  {a['path']}\n" for a in m["artifacts"])
        self.assertEqual(m["bundle_sha256"], sha(lines.encode("utf-8")))
        raw = (self.out / "manifest.json").read_bytes()
        sums = E.sums_text([(a["sha256"], a["path"]) for a in m["artifacts"]] + [(sha(raw), "manifest.json")])
        self.assertEqual((self.out / "SHA256SUMS").read_bytes(), sums.encode("utf-8"))

    def failing(self) -> str:
        """--verify exits 1, also when the consumer pins the tampered manifest's own hash."""
        self.assert_checksums_agree()
        rc, stdout, err = run_main(["--verify", str(self.out)])
        self.assertEqual(rc, 1, stdout + err)
        self.assertRegex(stdout, r"(?m)^FAIL ")
        pin = sha((self.out / "manifest.json").read_bytes())
        rc, pinned, err = run_main(["--verify", str(self.out), "--manifest-sha256", pin])
        self.assertEqual(rc, 1, pinned + err)
        for text in ("Traceback", "internal error"):
            self.assertNotIn(text, stdout + pinned + err)
        return stdout

    def passing(self) -> None:
        self.assert_checksums_agree()
        rc, stdout, err = run_main(["--verify", str(self.out)])
        self.assertEqual(rc, 0, stdout + err)


class VerifyFrameFieldTests(TamperCase):
    """A frame must carry every field the shipped schema requires. An absent condition,
    required_collector or collector_rule is not read as null."""

    NULLABLE = ("condition", "required_collector", "collector_rule")

    def unconditional(self, frames: list) -> dict:
        found = [f for f in frames if f["condition"] is None]
        self.assertTrue(found, "the fixture needs a frame without a condition")
        self.assertIsNone(found[0]["required_collector"])
        self.assertIsNone(found[0]["collector_rule"])
        return found[0]

    def test_control_rewritten_frames_still_pass(self):
        self.write_frames(self.frames())
        self.passing()

    def test_the_schema_requires_the_three_fields(self):
        schema = json.loads(SCHEMA.read_text(encoding="utf-8"))
        for field in self.NULLABLE:
            self.assertIn(field, schema["required"])
            self.assertEqual(schema["properties"][field]["type"], ["string", "null"])
            self.assertEqual(schema["properties"][field]["minLength"], 1)
        self.assertEqual(set(schema["properties"]), set(E.FRAME_FIELDS))
        self.assertEqual(set(schema["required"]), set(E.FRAME_FIELDS))
        self.assertIs(schema["additionalProperties"], False)

    def test_a_deleted_nullable_field_fails_with_updated_checksums(self):
        for field in self.NULLABLE:
            with self.subTest(field=field):
                frames = self.frames()
                frame = self.unconditional(frames)
                del frame[field]
                # A schema-validating consumer rejects the frame; --verify must agree with it.
                self.assertTrue(schema_problems(json.loads(SCHEMA.read_text(encoding="utf-8")), frame))
                self.write_frames(frames)
                out = self.failing()
                self.assertRegex(out, rf"fact_frames\.kafka\.jsonl:\d+: {field} is missing")

    def test_an_empty_string_fails(self):
        for field in self.NULLABLE:
            with self.subTest(field=field):
                frames = self.frames()
                self.unconditional(frames)[field] = ""
                self.write_frames(frames)
                out = self.failing()
                self.assertRegex(out, rf"fact_frames\.kafka\.jsonl:\d+: {field} is not null or a non-empty string")

    def test_a_field_the_schema_does_not_know_fails(self):
        frames = self.frames()
        frames[0]["note"] = "x"
        self.write_frames(frames)
        self.assertIn("unexpected field 'note'", self.failing())
        frames = self.frames()
        frames[0]["sources"][0]["line"] = "3"
        self.write_frames(frames)
        self.assertIn("sources[0] has an unexpected field 'line'", self.failing())

    def test_collector_and_rule_are_null_together(self):
        frames = self.frames()
        self.unconditional(frames)["collector_rule"] = "some-rule"
        self.write_frames(frames)
        self.assertIn("collector_rule is null exactly when required_collector is null", self.failing())

    def test_component_and_commit_follow_the_schema(self):
        frames = self.frames()
        frames[0]["component"] = "zookeeper"
        self.write_frames(frames)
        self.assertIn("component is not one of kafka, strimzi", self.failing())
        frames = self.frames()
        frames[0]["sources"][0]["commit"] = "main"
        self.write_frames(frames)
        self.assertIn("sources[0].commit is not a 40-digit hexadecimal commit", self.failing())

    def test_a_frame_in_the_file_of_the_other_component_or_a_repeated_id_fails(self):
        frames = self.frames()
        frames[0]["component"] = "strimzi"
        self.write_frames(frames)
        self.assertIn("component 'strimzi' is in the file of 'kafka'", self.failing())
        frames = self.frames()
        frames[1]["id"] = frames[0]["id"]
        self.write_frames(frames)
        self.assertIn("is already used in facts/fact_frames.kafka.jsonl:1", self.failing())


class VerifyIndexConsistencyTests(TamperCase):
    """The index must agree with the frame files: counts, component records and grouped ids."""

    def index(self) -> dict:
        return json.loads(self.original[self.INDEX].decode("utf-8"))

    def test_control_rewritten_index_still_passes(self):
        self.write_index(lambda i: None)
        self.passing()

    def test_fixture_index_has_every_group(self):
        index = self.index()
        for key in ("by_kind", "by_collector", "by_config_key", "conditional"):
            self.assertTrue(index[key], key)

    def test_a_wrong_frame_count_fails_with_updated_checksums(self):
        self.write_index(lambda i: i.update(frames=999))
        out = self.failing()
        self.assertRegex(out, r"facts/kb_index\.json: frames is 999, the frame files hold \d+")

    def test_an_id_that_is_in_no_frame_fails_with_updated_checksums(self):
        def fn(index):
            kind = sorted(index["by_kind"])[0]
            index["by_kind"][kind] = sorted(index["by_kind"][kind] + ["kbe-ffffffffffffffff"])
        self.write_index(fn)
        self.assertIn("facts/kb_index.json: by_kind does not agree with the frame files", self.failing())

    def test_every_grouping_is_compared(self):
        ghost = "kbe-ffffffffffffffff"
        cases = {
            "by_kind": lambda i: i["by_kind"].update(ghostkind=[ghost]),
            "by_collector": lambda i: i["by_collector"].update({"ksre:collector/ghost": [ghost]}),
            "by_config_key": lambda i: i["by_config_key"].update({"ghost.key": [ghost]}),
            "conditional": lambda i: i["conditional"].append(ghost),
        }
        for key, fn in cases.items():
            with self.subTest(key=key):
                self.write_index(fn)
                self.assertRegex(self.failing(), rf"facts/kb_index\.json: {key} (does not agree|lists \d+ ids and does not agree)")

    def test_a_dropped_id_fails(self):
        def fn(index):
            kind = sorted(index["by_kind"])[0]
            index["by_kind"][kind] = index["by_kind"][kind][1:]
        self.write_index(fn)
        self.assertIn("by_kind does not agree with the frame files", self.failing())
        self.write_index(lambda i: i["conditional"].pop())
        self.assertIn("conditional lists", self.failing())

    def test_component_records_are_compared(self):
        for field, value in (("frames", 999), ("conditional", 999), ("version", "0.0.0"),
                             ("file", "facts/fact_frames.other.jsonl")):
            with self.subTest(field=field):
                self.write_index(lambda i: i["components"]["kafka"].update({field: value}))
                self.assertIn("components does not agree with the frame files (differs at 'kafka')", self.failing())
        self.write_index(lambda i: i["components"].update(ghost={"frames": 0}))
        self.assertIn("components does not agree with the frame files (differs at 'ghost')", self.failing())
        self.write_index(lambda i: i["components"].pop("strimzi"))
        self.assertIn("components does not agree with the frame files (differs at 'strimzi')", self.failing())

    def test_an_unknown_index_field_fails(self):
        self.write_index(lambda i: i.update(extra=1))
        self.assertIn("facts/kb_index.json: unexpected field 'extra'", self.failing())

    def test_a_removed_frame_with_updated_counts_leaves_a_stale_index(self):
        frames = self.frames()
        gone = frames.pop()

        def also(m):
            m["facts"]["frames"] -= 1
            m["facts"]["conditional_frames"] -= gone["condition"] is not None
            m["facts"]["frames_with_collector"] -= gone["required_collector"] is not None
        self.write_frames(frames, also)
        out = self.failing()
        self.assertNotIn("manifest facts.", out)  # the facts block agrees; only the index is stale
        self.assertRegex(out, r"facts/kb_index\.json: frames is \d+, the frame files hold \d+")

    def test_frames_of_another_version_than_the_manifest_pins_fail(self):
        frames = self.frames()
        frames[0]["version"] = "0.0.1"
        self.write_frames(frames)
        self.assertIn("carry another version than the manifest pins", self.failing())

    def test_the_index_is_rebuilt_with_the_exporter_s_own_builder(self):
        index = self.index()
        frames = []
        for comp in E.FACT_COMPONENTS:
            frames += read_jsonl(self.out / E.frames_path(comp))
        keys = E.config_keys_of((self.out / "catalogues/kafka_config.json").read_bytes())
        self.assertEqual(E.build_kb_index(index["components"], frames, keys), index)


class VerifyUnlistableDirectoryTests(TempCase):
    """A directory that cannot be listed could hide files the manifest does not name. --verify
    reports it; os.walk would otherwise drop the error and the bundle would pass."""

    def setUp(self):
        super().setUp()
        self.out = self.export()

    def verify(self, *extra: str) -> tuple:
        rc, stdout, err = run_main(["--verify", str(self.out), *extra])
        for text in ("Traceback", "internal error", str(self.tmp)):
            self.assertNotIn(text, stdout + err)
        return rc, stdout

    def test_control_passes(self):
        self.assertEqual(self.verify()[0], 0)

    def test_a_listing_error_is_a_problem_even_with_the_correct_manifest_pin(self):
        hidden = self.out / "catalogues" / "hidden.json"
        hidden.write_text("{}", encoding="utf-8")
        pin = sha((self.out / "manifest.json").read_bytes())
        real_scandir = os.scandir
        blocked = os.fspath(self.out / "catalogues")

        def scandir(path="."):
            if os.fspath(path) == blocked:
                raise PermissionError(13, "Permission denied", os.fspath(path))
            return real_scandir(path)

        with mock.patch.object(os, "scandir", scandir):
            rc, stdout = self.verify("--manifest-sha256", pin)
        self.assertEqual(rc, 1, stdout)
        self.assertIn("PROBLEM cannot list directory: catalogues: Permission denied", stdout)
        self.assertRegex(stdout, r"(?m)^FAIL ")
        # The hidden file itself was never seen: the listing error is the only thing that fails.
        self.assertNotIn("hidden.json", stdout)
        self.assertEqual(stdout.count("PROBLEM"), 1, stdout)

    def test_a_directory_without_read_permission_fails(self):
        target = self.out / "catalogues"
        (target / "hidden.json").write_text("{}", encoding="utf-8")
        os.chmod(target, 0o300)  # may be entered, may not be listed: every artifact still reads
        self.addCleanup(os.chmod, target, 0o755)
        rc, stdout = self.verify()
        self.assertEqual(rc, 1, stdout)
        if os.geteuid() != 0:  # a superuser lists it anyway and finds the unlisted file instead
            self.assertIn("cannot list directory: catalogues", stdout)
            self.assertNotIn("artifact cannot", stdout)
        else:
            self.assertIn("file not in the manifest: catalogues/hidden.json", stdout)

    def test_an_extra_directory_is_a_problem(self):
        (self.out / "extra").mkdir()
        rc, stdout = self.verify()
        self.assertEqual(rc, 1, stdout)
        self.assertIn("directory not in the manifest: extra", stdout)

    def test_an_unlistable_extra_directory_is_a_problem(self):
        extra = self.out / "extra"
        extra.mkdir()
        (extra / "unlisted.bin").write_bytes(b"x")
        os.chmod(extra, 0)
        self.addCleanup(os.chmod, extra, 0o755)
        rc, stdout = self.verify()
        self.assertEqual(rc, 1, stdout)
        self.assertIn("directory not in the manifest: extra", stdout)
        if os.geteuid() != 0:
            self.assertIn("cannot list directory: extra", stdout)


class HelperTests(unittest.TestCase):
    def test_json_walker_rejects_what_json_cannot_hold(self):
        import datetime
        for bad in (datetime.date(2024, 1, 1), datetime.datetime(2024, 1, 1), b"x", {1, 2}, (1, 2),
                    float("nan"), float("inf"), {1: "a"}, {"a": {True: 1}}):
            with self.assertRaises(E.InputError, msg=repr(bad)):
                E.to_json_value(bad)
        self.assertEqual(E.to_json_value({"a": [1, 2.5, None, True, "é"]}), {"a": [1, 2.5, None, True, "é"]})

    def test_semver(self):
        for good in ("0.1.0", "1.2.3", "1.0.0-rc.1", "1.0.0+build.5"):
            self.assertTrue(E.is_semver(good), good)
        for bad in ("1.0", "01.0.0", "v1.0.0", "", None, "1.0.0.0"):
            self.assertFalse(E.is_semver(bad), bad)


if __name__ == "__main__":
    unittest.main()
