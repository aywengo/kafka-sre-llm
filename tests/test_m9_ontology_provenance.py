"""M9-0: the vendored ontology snapshot matches PROVENANCE.json, file by file."""

from __future__ import annotations

import hashlib
import json
import re
import unittest
from pathlib import Path

VENDOR = Path(__file__).resolve().parent.parent / "kafka_sre_rag" / "ontology"
OWN = {"__init__.py", "PROVENANCE.json"}


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _vendored_files() -> set[str]:
    out = set()
    for p in VENDOR.rglob("*"):
        if not p.is_file() or "__pycache__" in p.parts or p.suffix == ".pyc":
            continue
        rel = p.relative_to(VENDOR).as_posix()
        if rel in OWN:  # the two root metadata files only, not same-named files in subfolders (PR #12 review)
            continue
        out.add(rel)
    return out


class OntologyProvenanceTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.prov = json.loads((VENDOR / "PROVENANCE.json").read_text(encoding="utf-8"))

    def test_source_commit_is_full_sha(self) -> None:
        self.assertRegex(self.prov["source_commit"], r"^[0-9a-f]{40}$")

    def test_slice_and_version(self) -> None:
        self.assertEqual(self.prov["version"], "0.2.0")
        self.assertEqual(self.prov["slice"], "Slice 2")

    def test_listed_files_match_hash(self) -> None:
        self.assertTrue(self.prov["files"])
        for rel, digest in self.prov["files"].items():
            self.assertRegex(digest, r"^[0-9a-f]{64}$", rel)
            path = VENDOR / rel
            self.assertTrue(path.is_file(), f"listed file missing: {rel}")
            self.assertEqual(_sha256(path), digest, f"hash mismatch: {rel}")

    def test_no_unlisted_files(self) -> None:
        extra = _vendored_files() - set(self.prov["files"])
        self.assertEqual(sorted(extra), [], "files in the vendor folder not listed in PROVENANCE.json")

    def test_runtime_constant_matches(self) -> None:
        from kafka_sre_rag import ontology

        self.assertEqual(ontology.SOURCE_COMMIT, self.prov["source_commit"])
        self.assertEqual(ontology.SLICE, self.prov["slice"])
        self.assertEqual(ontology.VERSION, self.prov["version"])


if __name__ == "__main__":
    unittest.main()
