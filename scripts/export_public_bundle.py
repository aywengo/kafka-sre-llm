#!/usr/bin/env python3
"""Export a versioned, public-only, offline bundle of config catalogues and schema slices.

    python3 scripts/export_public_bundle.py --out DIR --data-root DIR [--spec FILE]
                                            [--archive FILE.tar]
    python3 scripts/export_public_bundle.py --verify DIR [--record FILE] [--manifest-sha256 HEX]

The spec (configs/public_bundle/bundle.yaml) is the allowlist: the exporter reads only the
files it names, each under the data root and each with a sha256 pin. It never lists or globs
the data root. Nothing is ever deleted or overwritten: a non-empty --out is refused.

Exit codes: 0 ok, 1 the bundle failed the public scan or --verify found a mismatch,
2 bad input (missing or unreadable file, pin mismatch, bad spec, output directory not empty,
a file that cannot be written).

Written for Python 3.9 or newer (it uses Path.is_relative_to); tested on 3.13 only.

Extension point: a function appended to EXTENSIONS receives the validated spec, the Context
and the Plan, and may add files with Plan.add_file(), notice sections, manifest keys, counts
and inputs. It runs after the core artifacts are planned and before the notice is rendered
and the public scan runs. The fact-frame extension (conditional fact frames, the knowledge-base
index, the frame schema) is registered this way.

Content sources and licences: for every catalogue the exporter derives its content sources from
the bytes (the union of the names in its `sources` block and of the names in raw/<name>/ and
raw_catalogue/<name>/ path references); the slices and the upstream notice take theirs from the
input path, the fact frames from their own sources. Every name must resolve to a tracked definition
(catalogue_sources.yaml, sources.yaml with kafka_sre_rag/frozen.json, or the spec's declared_sources
for a name no tracked list defines). Apache-2.0 is allowed; any other licence is refused unless the
spec has an attribution for that source. manifest.json lists them in content_sources and gives each
artifact its licences.

An input path may not hold a symlink at any component below the data root, and the file must be a
regular file. The data root itself may be given through a symlink.

The identity of a bundle is the sha256 of the bytes of its manifest.json (manifest_sha256).
Export and --verify print it. --manifest-sha256 HEX (with --verify; upper or lower case) fails when it differs, so a
consumer can pin one string. --record FILE (with --verify) requires manifest.json to equal FILE
byte for byte. Without a pin or a record, --verify only checks that the bundle agrees with itself.

--verify uses the standard library only; PyYAML is imported lazily inside the export path.
"""

from __future__ import annotations

import argparse
import contextlib
import hashlib
import io
import json
import math
import os
import re
import stat
import sys
import tarfile
import textwrap
from dataclasses import dataclass, field
from pathlib import Path, PurePosixPath
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

SCRIPTS_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPTS_DIR.parent
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

import verify_public_tree as _public_tree  # noqa: E402

BUNDLE_FORMAT = "kafka-sre-public-bundle/1"
SLICE_FORMAT = "kafka-sre-public-bundle/schema-slice/1"
K8S_SLICE_FORMAT = "kafka-sre-public-bundle/openapi-slice/1"

DEFAULT_SPEC = REPO_ROOT / "configs" / "public_bundle" / "bundle.yaml"
DEFAULT_SOURCES = REPO_ROOT / "catalogue_sources.yaml"
DEFAULT_PROVENANCE = REPO_ROOT / "kafka_sre_rag" / "ontology" / "PROVENANCE.json"
DEFAULT_LICENSE = REPO_ROOT / "LICENSE"
DEFAULT_ENTRIES_RECORD = REPO_ROOT / "kafka_sre_rag" / "kb_entries.json"
DEFAULT_FACT_SOURCES = REPO_ROOT / "sources.yaml"
DEFAULT_FROZEN = REPO_ROOT / "kafka_sre_rag" / "frozen.json"
DEFAULT_COLLECTORS = REPO_ROOT / "kafka_sre_rag" / "ontology" / "operational" / "collectors.yaml"
DEFAULT_RULES = REPO_ROOT / "configs" / "public_bundle" / "collector_rules.yaml"
DEFAULT_FRAME_SCHEMA = REPO_ROOT / "configs" / "public_bundle" / "fact-frame.schema.json"
COLLECTORS_KEY = "operational/collectors.yaml"
CONFIG_CATALOGUE = "kafka_config"
FRAME_SCHEMA_PATH = "facts/fact-frame.schema.json"
KB_INDEX_PATH = "facts/kb_index.json"
KB_INDEX_FORMAT = "kafka-sre-public-bundle/kb-index/1"
FACT_COMPONENTS = ("kafka", "strimzi")

UPSTREAM_COMPONENTS = ("kafka", "strimzi", "argocd", "kubernetes")
CRD_COMPONENTS = ("strimzi", "argocd")
ALLOWED_LICENCE = "Apache-2.0"
# The licence of this project's own files (LICENSE, NOTICE, the frame schema, the index).
OWN_LICENCE = "Apache-2.0"
# Artifacts that are this project's own work: no content source is named for them.
OWN_ROLES = ("licence", "notice", "frame_schema", "kb_index")
# Roles an artifact may carry.
ROLES = ("catalogue", "schema_slice", "notice", "licence", "fact_frames", "kb_index", "frame_schema",
         "upstream_notice")
CATALOGUE_SETS = ("main", "a3")
SPEC_KEYS = {
    "format", "name", "bundle_version", "upstream", "extra_sources", "catalogues",
    "catalogue_hash", "schema_sources", "notices", "facts", "declared_sources", "attributions",
}
# The runtime's own list and order (kafka_sre_rag/catalogue.py, CATALOGUE_NAMES). The exporter
# does not import the package; a test compares the formula below with the runtime's manifest_for.
CATALOGUE_NAMES = ("kafka_config", "strimzi_resources", "strimzi_annotations",
                   "kafka_cli", "argocd", "kubernetes", "protocol_errors", "connect_rest",
                   "kafka_config_history")
# The input allowlist. Every path of the spec must be under one of these directories or be one of
# these files. There is no switch to change it.
INPUT_ALLOWED_DIRS = ("work/m4/catalogues/", "work/m4/catalogues_a3/", "raw_catalogue/")
INPUT_ALLOWED_FILES = ("work/m7/kb/entries_index.jsonl", "raw/apache-kafka/NOTICE")

SEMVER_RE = re.compile(
    r"^(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)"
    r"(?:-((?:0|[1-9]\d*|\d*[a-zA-Z-][0-9a-zA-Z-]*)(?:\.(?:0|[1-9]\d*|\d*[a-zA-Z-][0-9a-zA-Z-]*))*))?"
    r"(?:\+([0-9a-zA-Z-]+(?:\.[0-9a-zA-Z-]+)*))?$"
)
SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]*$")
COMMIT_RE = re.compile(r"^[0-9a-f]{40}$")
# A path reference to a fetched source: raw/<name>/... or raw_catalogue/<name>/... The name is the
# source name of sources.yaml or catalogue_sources.yaml.
SOURCE_REF_RE = re.compile(rb"(?<![A-Za-z0-9_.-])(?:raw|raw_catalogue)/([A-Za-z0-9][A-Za-z0-9_.-]*)/")
SOURCE_REF_STR_RE = re.compile(r"^(?:raw|raw_catalogue)/([A-Za-z0-9][A-Za-z0-9_.-]*)/")
ATTRIBUTION_FIELDS = ("licence", "licence_name", "licence_url", "title", "author", "repo", "commit",
                      "source_note", "copyright", "changes", "non_endorsement", "disclaimer")
DECLARED_FIELDS = ("repo", "ref", "commit", "licence")


class InputError(Exception):
    """Bad input: exit code 2."""


class ScanError(Exception):
    """The bundle failed the public scan: exit code 1."""


# --------------------------------------------------------------------------------------
# small helpers


def sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def canonical_json(obj: Any) -> bytes:
    try:
        text = json.dumps(obj, indent=1, sort_keys=True, ensure_ascii=False, allow_nan=False)
        return (text + "\n").encode("utf-8")
    except (ValueError, TypeError, UnicodeEncodeError) as exc:
        raise InputError(f"value cannot be written as JSON: {exc}") from exc


def sums_text(entries: Sequence[Tuple[str, str]]) -> str:
    """entries: (sha256, path); returns "<sha256>  <path>\\n" lines in path order."""
    return "".join(f"{sha}  {path}\n" for sha, path in sorted(entries, key=lambda e: e[1]))


def is_semver(value: Any) -> bool:
    return isinstance(value, str) and SEMVER_RE.match(value) is not None


def safe_relative(path: Any, what: str) -> str:
    """A relative POSIX path with no '..', no empty or '.' parts, no backslash."""
    if not isinstance(path, str) or not path:
        raise InputError(f"{what}: path must be a non-empty string")
    if "\\" in path or "\x00" in path:
        raise InputError(f"{what}: path {path!r} has a backslash or NUL")
    if path.startswith("/") or PurePosixPath(path).is_absolute() or re.match(r"^[A-Za-z]:", path):
        raise InputError(f"{what}: absolute path {path!r} is not allowed")
    parts = path.split("/")
    if any(p in ("", ".", "..") for p in parts):
        raise InputError(f"{what}: path {path!r} has an empty, '.' or '..' component")
    return path


# --------------------------------------------------------------------------------------
# YAML to JSON (strict)


def _load_yaml_module():
    try:
        import yaml  # imported lazily: --verify must work without PyYAML
    except ImportError as exc:  # pragma: no cover
        raise InputError("PyYAML is required to export a bundle") from exc
    return yaml


def _strict_loader(yaml):
    class StrictLoader(yaml.SafeLoader):
        pass

    def construct_mapping(loader, node, deep=False):
        seen = set()
        for key_node, _ in node.value:
            key = loader.construct_object(key_node, deep=True)
            try:
                hash(key)
            except TypeError:
                raise InputError(f"unhashable mapping key at line {key_node.start_mark.line + 1}")
            if key in seen:
                raise InputError(f"duplicate mapping key {key!r} at line {key_node.start_mark.line + 1}")
            seen.add(key)
        return yaml.SafeLoader.construct_mapping(loader, node, deep=deep)

    StrictLoader.add_constructor(yaml.resolver.BaseResolver.DEFAULT_MAPPING_TAG, construct_mapping)
    return StrictLoader


def yaml_documents(text: str, what: str) -> List[Any]:
    yaml = _load_yaml_module()
    try:
        return list(yaml.load_all(text, Loader=_strict_loader(yaml)))
    except yaml.YAMLError as exc:
        raise InputError(f"{what}: not valid YAML: {exc}") from exc


def to_json_value(value: Any, where: str = "$", depth: int = 0) -> Any:
    """Return `value` only if JSON can represent it exactly; raise InputError otherwise."""
    if depth > 400:
        raise InputError(f"{where}: nesting is too deep")
    if value is None or isinstance(value, (bool, str)):
        return value
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        if not math.isfinite(value):
            raise InputError(f"{where}: NaN or infinite number cannot be written as JSON")
        return value
    if isinstance(value, list):
        return [to_json_value(v, f"{where}[{i}]", depth + 1) for i, v in enumerate(value)]
    if isinstance(value, dict):
        out = {}
        for k, v in value.items():
            if not isinstance(k, str):
                raise InputError(f"{where}: mapping key {k!r} ({type(k).__name__}) is not a string")
            out[k] = to_json_value(v, f"{where}.{k}", depth + 1)
        return out
    raise InputError(f"{where}: {type(value).__name__} value {value!r} cannot be written as JSON exactly")


def read_spec_yaml(path: Path) -> Any:
    try:
        text = path.read_text(encoding="utf-8")
    except OSError as exc:
        raise InputError(f"cannot read {path.name}: {exc.strerror or exc}") from exc
    docs = yaml_documents(text, path.name)
    if len(docs) != 1:
        raise InputError(f"{path.name}: expected exactly one YAML document, found {len(docs)}")
    return to_json_value(docs[0], path.name)


# --------------------------------------------------------------------------------------
# spec and sources


def _require(cond: bool, msg: str) -> None:
    if not cond:
        raise InputError(f"bad spec: {msg}")


def input_allowed(path: str) -> bool:
    """True when the data-root-relative path is under an allowed directory or is an allowed file."""
    return path in INPUT_ALLOWED_FILES or any(path.startswith(d) for d in INPUT_ALLOWED_DIRS)


def catalogue_hash(main_shas: Dict[str, str]) -> str:
    """The runtime's catalogue hash (kafka_sre_rag.catalogue.manifest_for): sha256 over the lines
    "<name>.json <sha256>\\n" in the order of CATALOGUE_NAMES. A name outside that list would
    come after, in name order; the tracked spec holds exactly the nine names."""
    order = [n for n in CATALOGUE_NAMES if n in main_shas] + sorted(n for n in main_shas
                                                                     if n not in CATALOGUE_NAMES)
    return sha256_hex("".join(f"{n}.json {main_shas[n]}\n" for n in order).encode("utf-8"))


def _check_pinned_entry(entry: Any, what: str) -> None:
    _require(isinstance(entry, dict), f"{what} must be a mapping")
    _require(isinstance(entry.get("path"), str), f"{what}: path missing")
    safe_relative(entry["path"], what)
    _require(input_allowed(entry["path"]),
             f"{what}: input path {entry['path']!r} is not under an allowed input directory or file")
    sha = entry.get("sha256")
    _require(isinstance(sha, str) and SHA256_RE.match(sha) is not None,
             f"{what}: sha256 must be 64 lowercase hex characters")


def validate_spec(spec: Any) -> Dict[str, Any]:
    _require(isinstance(spec, dict), "top level must be a mapping")
    unknown = sorted(set(spec) - SPEC_KEYS)
    _require(not unknown, f"unknown keys {unknown}")
    _require(spec.get("format") == BUNDLE_FORMAT, f"format must be {BUNDLE_FORMAT}")
    _require(isinstance(spec.get("name"), str) and NAME_RE.match(spec["name"]) is not None,
             "name must be a simple name")
    _require(is_semver(spec.get("bundle_version")), "bundle_version must be a semantic version")

    upstream = spec.get("upstream")
    _require(isinstance(upstream, dict) and set(upstream) == set(UPSTREAM_COMPONENTS),
             f"upstream must hold exactly {list(UPSTREAM_COMPONENTS)}")
    extra = spec.get("extra_sources")
    _require(isinstance(extra, dict) and bool(extra), "extra_sources must be a non-empty mapping")
    for group, items in (("upstream", upstream), ("extra_sources", extra)):
        for key, item in items.items():
            what = f"{group}.{key}"
            _require(isinstance(item, dict), f"{what} must be a mapping")
            for field_name in ("version", "repo", "commit", "source"):
                _require(isinstance(item.get(field_name), str) and item[field_name],
                         f"{what}.{field_name} must be a non-empty string")
            _require(re.match(r"^[0-9a-f]{40}$", item["commit"]) is not None,
                     f"{what}.commit must be 40 hex characters")
    for key in extra:
        _require(key not in upstream, f"extra source {key} repeats an upstream component")

    cats = spec.get("catalogues")
    _require(isinstance(cats, list) and cats, "catalogues must be a non-empty list")
    names = set()
    for i, c in enumerate(cats):
        what = f"catalogues[{i}]"
        _check_pinned_entry(c, what)
        _require(isinstance(c.get("name"), str) and NAME_RE.match(c["name"]) is not None,
                 f"{what}: name must be a simple name")
        _require(c.get("set") in CATALOGUE_SETS, f"{what}: set must be one of {list(CATALOGUE_SETS)}")
        _require(c["name"] not in names, f"{what}: duplicate catalogue name {c['name']}")
        names.add(c["name"])

    pinned_hash = spec.get("catalogue_hash")
    _require(isinstance(pinned_hash, str) and SHA256_RE.match(pinned_hash) is not None,
             "catalogue_hash must be 64 lowercase hex characters")
    computed_hash = catalogue_hash({c["name"]: c["sha256"] for c in cats if c["set"] == "main"})
    _require(computed_hash == pinned_hash,
             f"catalogue_hash {pinned_hash} differs from the hash of the main catalogue pins {computed_hash}")

    ss = spec.get("schema_sources")
    _require(isinstance(ss, dict) and set(ss) == {"crds", "kubernetes", "kubernetes_roots"},
             "schema_sources must hold crds, kubernetes and kubernetes_roots")
    _require(isinstance(ss["crds"], list) and ss["crds"], "schema_sources.crds must be a non-empty list")
    for i, c in enumerate(ss["crds"]):
        _check_pinned_entry(c, f"schema_sources.crds[{i}]")
        safe_relative(c.get("source_path"), f"schema_sources.crds[{i}].source_path")
        _require(c.get("component") in CRD_COMPONENTS,
                 f"schema_sources.crds[{i}]: component must be one of {list(CRD_COMPONENTS)}")
    _check_pinned_entry(ss["kubernetes"], "schema_sources.kubernetes")
    safe_relative(ss["kubernetes"].get("source_path"), "schema_sources.kubernetes.source_path")
    roots = ss["kubernetes_roots"]
    _require(isinstance(roots, list) and roots and all(isinstance(r, str) and r for r in roots),
             "schema_sources.kubernetes_roots must be a non-empty list of definition names")
    _require(len(set(roots)) == len(roots), "schema_sources.kubernetes_roots has duplicates")

    notices = spec.get("notices")
    _require(isinstance(notices, dict) and bool(notices), "notices must be a non-empty mapping")
    for name, item in notices.items():
        what = f"notices.{name}"
        _require(isinstance(name, str) and NAME_RE.match(name) is not None, f"{what}: name must be a simple name")
        _check_pinned_entry(item, what)
        _require(isinstance(item.get("project"), str) and item["project"], f"{what}.project must be a non-empty string")

    all_paths = ([c["path"] for c in cats] + [c["path"] for c in ss["crds"]] + [ss["kubernetes"]["path"]]
                 + [n["path"] for n in notices.values()])
    _require(len(set(all_paths)) == len(all_paths), "a path is listed twice")
    validate_facts_spec(spec.get("facts"))
    validate_declared_sources(spec.get("declared_sources", {}))
    validate_attributions(spec.get("attributions", {}))
    return spec


def validate_declared_sources(declared: Any) -> None:
    _require(isinstance(declared, dict), "declared_sources must be a mapping")
    for name, item in declared.items():
        what = f"declared_sources.{name}"
        _require(isinstance(name, str) and NAME_RE.match(name) is not None, f"{what}: name must be a simple name")
        _require(isinstance(item, dict) and set(item) == set(DECLARED_FIELDS),
                 f"{what} must hold exactly {list(DECLARED_FIELDS)}")
        for f in DECLARED_FIELDS:
            _require(isinstance(item[f], str) and item[f], f"{what}.{f} must be a non-empty string")
        _require(COMMIT_RE.match(item["commit"]) is not None, f"{what}.commit must be 40 hex characters")


def validate_attributions(attributions: Any) -> None:
    _require(isinstance(attributions, dict), "attributions must be a mapping")
    for name, item in attributions.items():
        what = f"attributions.{name}"
        _require(isinstance(name, str) and NAME_RE.match(name) is not None, f"{what}: name must be a simple name")
        _require(isinstance(item, dict) and set(item) == set(ATTRIBUTION_FIELDS),
                 f"{what} must hold exactly {list(ATTRIBUTION_FIELDS)}")
        for f in ATTRIBUTION_FIELDS:
            _require(isinstance(item[f], str) and item[f].strip(), f"{what}.{f} must be a non-empty string")
        _require(COMMIT_RE.match(item["commit"]) is not None, f"{what}.commit must be 40 hex characters")


AUDIT_INT_FIELDS = ("sample_size", "rated_ok", "rated_partial", "rated_wrong", "second_rater_rerated",
                    "second_rater_agreed", "bar_fixed_beforehand", "bar_after_result_percent")
AUDIT_STR_FIELDS = ("entries_written_by", "entries_checked_by")


def validate_audit(audit: Any, what: str = "facts.audit") -> None:
    _require(isinstance(audit, dict), f"{what} must be a mapping")
    expected = set(AUDIT_INT_FIELDS) | set(AUDIT_STR_FIELDS) | {"ok_share_percent", "interval_90_percent", "bar_met"}
    _require(set(audit) == expected, f"{what} must hold exactly {sorted(expected)}")
    for f in AUDIT_INT_FIELDS:
        _require(isinstance(audit[f], int) and not isinstance(audit[f], bool) and audit[f] >= 0,
                 f"{what}.{f} must be a non-negative integer")
    for f in AUDIT_STR_FIELDS:
        _require(isinstance(audit[f], str) and audit[f], f"{what}.{f} must be a non-empty string")
    _require(isinstance(audit["bar_met"], bool), f"{what}.bar_met must be true or false")
    share = audit["ok_share_percent"]
    _require(isinstance(share, (int, float)) and not isinstance(share, bool) and 0 <= share <= 100,
             f"{what}.ok_share_percent must be a number from 0 to 100")
    iv = audit["interval_90_percent"]
    _require(isinstance(iv, list) and len(iv) == 2
             and all(isinstance(v, (int, float)) and not isinstance(v, bool) for v in iv) and iv[0] <= iv[1],
             f"{what}.interval_90_percent must be two numbers, low then high")
    _require(audit["rated_ok"] + audit["rated_partial"] + audit["rated_wrong"] == audit["sample_size"],
             f"{what}: the ratings do not add up to sample_size")
    _require(audit["second_rater_agreed"] <= audit["second_rater_rerated"],
             f"{what}: second_rater_agreed exceeds second_rater_rerated")
    _require(audit["bar_met"] == (audit["rated_ok"] >= audit["bar_fixed_beforehand"]),
             f"{what}: bar_met disagrees with rated_ok and bar_fixed_beforehand")


def validate_facts_spec(facts: Any) -> None:
    _require(isinstance(facts, dict), "facts must be a mapping")
    _require(set(facts) == {"entries", "dataset", "products", "audit", "models", "models_note"},
             "facts must hold exactly entries, dataset, products, audit, models and models_note")
    _require(isinstance(facts["models_note"], str) and facts["models_note"],
             "facts.models_note must be a non-empty string")
    _check_pinned_entry(facts["entries"], "facts.entries")
    _require(set(facts["entries"]) == {"path", "sha256"}, "facts.entries must hold exactly path and sha256")
    ds = facts["dataset"]
    _require(isinstance(ds, dict) and set(ds) == {"repo", "revision"}, "facts.dataset must hold repo and revision")
    _require(isinstance(ds["repo"], str) and ds["repo"], "facts.dataset.repo must be a non-empty string")
    _require(isinstance(ds["revision"], str) and re.match(r"^[0-9a-f]{40}$", ds["revision"]) is not None,
             "facts.dataset.revision must be 40 hex characters")
    prod = facts["products"]
    _require(isinstance(prod, dict) and prod and all(isinstance(k, str) and k for k in prod),
             "facts.products must be a non-empty mapping")
    _require(sorted(prod.values()) == sorted(FACT_COMPONENTS),
             f"facts.products must map one product to each of {list(FACT_COMPONENTS)}")
    validate_audit(facts["audit"])
    models = facts["models"]
    _require(isinstance(models, list) and len(models) == 2, "facts.models must list the writer and the checker")
    _require([m.get("role") if isinstance(m, dict) else None for m in models] == ["writer", "checker"],
             "facts.models must list the writer first, then the checker")
    for m in models:
        _require(set(m) == {"role", "name", "licence", "url"}, "facts.models: each model needs role, name, licence and url")
        for k in ("name", "licence", "url"):
            _require(isinstance(m[k], str) and m[k], f"facts.models: {k} must be a non-empty string")


def load_spec(path: Path) -> Dict[str, Any]:
    return validate_spec(read_spec_yaml(Path(path)))


def load_sources(path: Path) -> Dict[str, Dict[str, Any]]:
    data = read_spec_yaml(Path(path))
    items = data.get("sources") if isinstance(data, dict) else None
    if not isinstance(items, list):
        raise InputError(f"{Path(path).name}: no 'sources' list")
    out: Dict[str, Dict[str, Any]] = {}
    for item in items:
        if isinstance(item, dict) and isinstance(item.get("name"), str):
            out[item["name"]] = item
    return out


def cross_check_sources(spec: Dict[str, Any], sources: Dict[str, Dict[str, Any]]) -> None:
    for group in ("upstream", "extra_sources"):
        for key, item in spec[group].items():
            src = sources.get(item["source"])
            if src is None:
                raise InputError(f"{group}.{key}: source {item['source']!r} is not in the source list")
            for spec_field, src_field in (("version", "ref"), ("commit", "commit"), ("repo", "repo")):
                if item[spec_field] != src.get(src_field):
                    raise InputError(
                        f"{group}.{key}: {spec_field} {item[spec_field]!r} differs from the source list "
                        f"{src_field} {src.get(src_field)!r}"
                    )
            if src.get("license") != ALLOWED_LICENCE:
                raise InputError(
                    f"{group}.{key}: licence {src.get('license')!r} is not {ALLOWED_LICENCE}; refused"
                )


# --------------------------------------------------------------------------------------
# reading pinned inputs


class Context:
    def __init__(self, data_root: Path, catalogue_sources: Dict[str, Dict[str, Any]],
                 fact_sources: Dict[str, Dict[str, Any]], pins: Dict[str, str],
                 provenance_path: Path, facts_inputs: Any = None):
        # The data root itself may be given through a symlink: it is resolved once, here. Nothing
        # below it may be a symlink (see read_pinned).
        try:
            self.data_root = Path(data_root).resolve(strict=True)
        except OSError as exc:
            raise InputError("data root does not exist") from exc
        if not self.data_root.is_dir():
            raise InputError("data root is not a directory")
        self.catalogue_sources = catalogue_sources
        self.fact_sources = fact_sources
        self.pins = pins
        self.provenance_path = Path(provenance_path)
        self.facts_inputs = facts_inputs

    def read_pinned(self, rel: str, sha: str) -> bytes:
        safe_relative(rel, "input")
        current = self.data_root
        parts = rel.split("/")
        for i, part in enumerate(parts):
            current = current / part
            try:
                mode = os.lstat(current).st_mode
            except OSError:
                raise InputError(f"missing input file {rel}") from None
            if stat.S_ISLNK(mode):
                raise InputError(f"input {rel} has a symlink component ({'/'.join(parts[:i + 1])}); refused")
            if i < len(parts) - 1:
                if not stat.S_ISDIR(mode):
                    raise InputError(f"input {rel}: {'/'.join(parts[:i + 1])} is not a directory")
            elif not stat.S_ISREG(mode):
                raise InputError(f"input {rel} is not a regular file")
        try:
            data = current.read_bytes()
        except OSError as exc:
            raise InputError(f"cannot read input {rel}: {exc.strerror or exc}") from exc
        actual = sha256_hex(data)
        if actual != sha:
            raise InputError(f"pin mismatch for {rel}: expected sha256 {sha}, actual {actual}")
        return data


@dataclass
class Plan:
    files: Dict[str, Tuple[bytes, str]] = field(default_factory=dict)
    folded: Dict[str, str] = field(default_factory=dict)
    notice_sections: List[str] = field(default_factory=list)
    manifest_extra: Dict[str, Any] = field(default_factory=dict)
    counts: Dict[str, int] = field(default_factory=dict)
    inputs: Dict[str, Any] = field(default_factory=dict)
    # Content sources: source name -> paths of the artifacts that draw on it, and the licences that
    # catalogues state for a source in their own `sources` block: (artifact path, source, licence).
    draws: Dict[str, set] = field(default_factory=dict)
    stated_licences: List[Tuple[str, str, str]] = field(default_factory=list)

    def draw(self, name: str, path: str) -> None:
        self.draws.setdefault(name, set()).add(path)

    def add_file(self, path: str, data: bytes, role: str) -> None:
        safe_relative(path, "output")
        if role not in ROLES:
            raise InputError(f"unknown artifact role {role!r}")
        if path in self.files:
            raise InputError(f"duplicate output file {path}")
        if path.casefold() in self.folded:
            raise InputError(f"output files {self.folded[path.casefold()]} and {path} differ only in case")
        if path in ("manifest.json", "SHA256SUMS") or path.casefold() in ("manifest.json", "sha256sums"):
            raise InputError(f"{path} is reserved")
        self.files[path] = (data, role)
        self.folded[path.casefold()] = path


Extension = Callable[[Dict[str, Any], Context, Plan], None]
# Each extension adds its files, notice sections, counts, inputs and manifest keys to the plan.
# Reading pinned inputs goes through Context.read_pinned. The fact-frame extension is appended
# further down, after its helpers.
EXTENSIONS: List[Extension] = []


# --------------------------------------------------------------------------------------
# content sources and licences


def source_name_of_path(rel: str, what: str) -> str:
    """The source name of an input path raw/<name>/... or raw_catalogue/<name>/..."""
    m = SOURCE_REF_STR_RE.match(rel)
    if m is None:
        raise InputError(f"{what}: input path {rel!r} does not name a source (raw/<name>/ or raw_catalogue/<name>/)")
    return m.group(1)


def catalogue_source_use(data: bytes, rel: str) -> Tuple[set, Dict[str, str]]:
    """The content sources of a catalogue, derived from its bytes: the union of the names in its
    `sources` block (when it has one) and the names in raw/<name>/ and raw_catalogue/<name>/ path
    references. Also returns the licences that the block states, by name."""
    try:
        obj = json.loads(data.decode("utf-8"), parse_constant=_reject_constant)
    except (ValueError, UnicodeDecodeError):
        raise InputError(f"catalogue {rel}: not valid UTF-8 JSON") from None
    names = {m.group(1).decode("ascii") for m in SOURCE_REF_RE.finditer(data)}
    stated: Dict[str, str] = {}
    block = obj.get("sources") if isinstance(obj, dict) else None
    if block is not None:
        if not isinstance(block, dict):
            raise InputError(f"catalogue {rel}: the sources block is not a mapping")
        for name, item in block.items():
            if NAME_RE.match(name) is None or not isinstance(item, dict):
                raise InputError(f"catalogue {rel}: the sources block has a malformed entry {name!r}")
            names.add(name)
            for key in ("license", "licence"):
                if key in item:
                    if not (isinstance(item[key], str) and item[key]):
                        raise InputError(f"catalogue {rel}: source {name!r} has a {key} that is not a string")
                    if stated.setdefault(name, item[key]) != item[key]:
                        raise InputError(f"catalogue {rel}: source {name!r} states two different licences")
    return names, stated


def _norm_repo(repo: str) -> str:
    repo = repo.rstrip("/")
    return repo[:-4] if repo.endswith(".git") else repo


def resolve_source(name: str, spec: Dict[str, Any], ctx: Context) -> Dict[str, str]:
    """The tracked definition of a source: repo, licence, commit and (when it has one) ref.

    The order of the tracked definitions: catalogue_sources.yaml (repo, ref, commit, licence),
    sources.yaml (repo, ref, licence; the commit from kafka_sre_rag/frozen.json
    index.source_commits), and the spec's declared_sources for a name that no tracked list has.
    A declaration that repeats a name of a tracked list is refused."""
    cat = ctx.catalogue_sources.get(name)
    doc = ctx.fact_sources.get(name)
    declared = spec.get("declared_sources", {}).get(name)
    if declared is not None and (cat is not None or doc is not None):
        raise InputError(f"source {name!r} is declared in the spec and is also in a tracked source list; "
                         "declare only a name that no tracked list defines")
    if cat is not None:
        src, commit = cat, cat.get("commit")
        if doc is not None and (doc.get("repo") != cat.get("repo") or doc.get("license") != cat.get("license")):
            raise InputError(f"source {name!r} is defined differently in the two tracked source lists")
    elif doc is not None:
        src, commit = doc, ctx.pins.get(name)
        if not (isinstance(commit, str) and COMMIT_RE.match(commit)):
            raise InputError(f"source {name!r} has no commit in the frozen pins (index.source_commits)")
    elif declared is not None:
        src, commit = {"repo": declared["repo"], "ref": declared["ref"], "license": declared["licence"]}, declared["commit"]
    else:
        raise InputError(f"source {name!r} is in no tracked source list and is not declared in the spec; refused")
    out = {}
    for field_name, key in (("repo", "repo"), ("licence", "license")):
        if not (isinstance(src.get(key), str) and src[key]):
            raise InputError(f"source {name!r} has no {key} in its definition")
        out[field_name] = src[key]
    if not (isinstance(commit, str) and COMMIT_RE.match(commit)):
        raise InputError(f"source {name!r} has no commit in its definition")
    out["commit"] = commit
    if isinstance(src.get("ref"), str) and src["ref"]:
        out["ref"] = src["ref"]
    return out


def build_content_sources(spec: Dict[str, Any], ctx: Context, plan: Plan) -> Dict[str, Dict[str, Any]]:
    """The one complete list of content sources: name -> repo, ref, commit, licence, artifacts."""
    definitions = {name: resolve_source(name, spec, ctx) for name in sorted(plan.draws)}
    for path, name, stated in plan.stated_licences:
        if stated != definitions[name]["licence"]:
            raise InputError(f"{path}: its sources block states licence {stated!r} for source {name!r}, "
                             f"the tracked definition says {definitions[name]['licence']!r}; refused")
    attributions = spec.get("attributions", {})
    for name, definition in definitions.items():
        if definition["licence"] != ALLOWED_LICENCE and name not in attributions:
            raise InputError(f"source {name!r} has licence {definition['licence']!r}, not {ALLOWED_LICENCE}, "
                             "and the spec has no attribution for it; refused")
    for name, item in sorted(attributions.items()):
        definition = definitions.get(name)
        if definition is None:
            raise InputError(f"attributions.{name}: no artifact draws on source {name!r}; refused")
        if item["licence"] != definition["licence"]:
            raise InputError(f"attributions.{name}: licence {item['licence']!r} differs from the tracked "
                             f"definition {definition['licence']!r}")
        if _norm_repo(item["repo"]) != _norm_repo(definition["repo"]):
            raise InputError(f"attributions.{name}: repo {item['repo']!r} differs from the tracked "
                             f"definition {definition['repo']!r}")
        if item["commit"] != definition["commit"]:
            raise InputError(f"attributions.{name}: commit {item['commit']!r} differs from the tracked "
                             f"definition {definition['commit']!r}")
    content = {}
    for name, definition in definitions.items():
        own = sorted(p for p in plan.draws[name] if plan.files[p][1] in OWN_ROLES)
        if own:
            raise InputError(f"source {name!r} is named for {own}, which are this project's own files")
        content[name] = dict(definition, artifacts=sorted(plan.draws[name]))
    return content


def artifact_licences(content: Dict[str, Dict[str, Any]]) -> Dict[str, List[str]]:
    found: Dict[str, set] = {}
    for item in content.values():
        for path in item["artifacts"]:
            found.setdefault(path, set()).add(item["licence"])
    return {p: sorted(v) for p, v in found.items()}


# --------------------------------------------------------------------------------------
# slices


def crd_slice(spec: Dict[str, Any], ctx: Context, component: str, rel: str, sha: str,
              source_path: str) -> Tuple[str, bytes]:
    data = ctx.read_pinned(rel, sha)
    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError:
        raise InputError(f"{rel}: not UTF-8") from None
    docs = yaml_documents(text, rel)
    docs = [d for d in docs if d is not None]
    if len(docs) != 1:
        raise InputError(f"{rel}: expected exactly one CustomResourceDefinition document, found {len(docs)}")
    doc = to_json_value(docs[0], rel)
    if not isinstance(doc, dict) or doc.get("kind") != "CustomResourceDefinition":
        raise InputError(f"{rel}: not a CustomResourceDefinition")
    try:
        crd_spec = doc["spec"]
        names = crd_spec["names"]
        group, scope = crd_spec["group"], crd_spec["scope"]
        kind, plural = names["kind"], names["plural"]
        raw_versions = crd_spec["versions"]
    except (KeyError, TypeError):
        raise InputError(f"{rel}: CustomResourceDefinition is missing spec fields") from None
    if not (isinstance(group, str) and isinstance(scope, str) and isinstance(kind, str)
            and isinstance(plural, str) and isinstance(raw_versions, list) and raw_versions):
        raise InputError(f"{rel}: CustomResourceDefinition spec has unexpected types")
    versions = []
    for v in raw_versions:
        try:
            schema = v["schema"]["openAPIV3Schema"]
            versions.append({"name": v["name"], "served": v["served"], "storage": v["storage"],
                             "schema": schema})
        except (KeyError, TypeError):
            raise InputError(f"{rel}: a version has no schema.openAPIV3Schema") from None
    up = spec["upstream"][component]
    obj = {
        "format": SLICE_FORMAT,
        "component": component,
        "upstream_version": up["version"],
        "upstream_commit": up["commit"],
        "source_path": source_path,
        "source_sha256": sha,
        "group": group,
        "kind": kind,
        "plural": plural,
        "scope": scope,
        "versions": versions,
    }
    return f"schemas/{component}/{plural}.{group}.json", canonical_json(obj)


def _collect_refs(node: Any, out: List[str]) -> None:
    if isinstance(node, dict):
        for k, v in node.items():
            if k == "$ref" and isinstance(v, str):
                out.append(v)
            else:
                _collect_refs(v, out)
    elif isinstance(node, list):
        for v in node:
            _collect_refs(v, out)


def kubernetes_slice(spec: Dict[str, Any], ctx: Context) -> Tuple[bytes, Dict[str, int]]:
    ss = spec["schema_sources"]
    rel, sha = ss["kubernetes"]["path"], ss["kubernetes"]["sha256"]
    data = ctx.read_pinned(rel, sha)
    try:
        swagger = json.loads(data.decode("utf-8"), parse_constant=_reject_constant)
    except (ValueError, UnicodeDecodeError) as exc:
        raise InputError(f"{rel}: not valid JSON: {exc}") from exc
    defs = swagger.get("definitions") if isinstance(swagger, dict) else None
    if not isinstance(defs, dict):
        raise InputError(f"{rel}: no definitions object")
    up = spec["upstream"]["kubernetes"]

    roots = []
    for name in sorted(ss["kubernetes_roots"]):
        if name not in defs:
            raise InputError(f"kubernetes root {name} is not in {rel}")
        gvk = defs[name].get("x-kubernetes-group-version-kind")
        if not (isinstance(gvk, list) and len(gvk) == 1 and isinstance(gvk[0], dict)):
            raise InputError(f"kubernetes root {name} has no single x-kubernetes-group-version-kind")
        g = gvk[0]
        roots.append({"definition": name, "group": g.get("group"), "version": g.get("version"),
                      "kind": g.get("kind")})

    needed = set()
    queue = [r["definition"] for r in roots]
    while queue:
        name = queue.pop()
        if name in needed:
            continue
        needed.add(name)
        refs: List[str] = []
        _collect_refs(defs[name], refs)
        for ref in refs:
            if not ref.startswith("#/definitions/"):
                raise InputError(f"definition {name}: $ref {ref!r} does not point into #/definitions/")
            target = ref[len("#/definitions/"):]
            if target not in defs:
                raise InputError(f"definition {name}: dangling $ref {ref!r}")
            queue.append(target)

    obj = {
        "format": K8S_SLICE_FORMAT,
        "component": "kubernetes",
        "upstream_version": up["version"],
        "upstream_commit": up["commit"],
        "source_path": ss["kubernetes"]["source_path"],
        "source_sha256": sha,
        "roots": roots,
        "definitions": {name: defs[name] for name in sorted(needed)},
    }
    return canonical_json(obj), {"kubernetes_roots": len(roots), "kubernetes_definitions": len(needed)}


def _reject_constant(name: str) -> Any:
    raise ValueError(f"constant {name} is not allowed")


# --------------------------------------------------------------------------------------
# fact frames, knowledge-base index, frame schema


def _read_json_file(path: Path, what: str) -> Any:
    try:
        text = Path(path).read_text(encoding="utf-8")
    except OSError as exc:
        raise InputError(f"cannot read {what} {Path(path).name}: {exc.strerror or 'I/O error'}") from exc
    except ValueError as exc:
        raise InputError(f"cannot read {what} {Path(path).name}: not UTF-8") from exc
    try:
        return json.loads(text, parse_constant=_reject_constant)
    except ValueError as exc:
        raise InputError(f"cannot read {what} {Path(path).name}: not valid JSON: {exc}") from exc


def load_collectors(path: Path, provenance_path: Path) -> Tuple[List[str], str]:
    """Collector ids of the ontology file, after checking its hash against PROVENANCE.json."""
    try:
        data = Path(path).read_bytes()
    except OSError as exc:
        raise InputError(f"cannot read collectors file {Path(path).name}: {exc.strerror or exc}") from exc
    digest = sha256_hex(data)
    prov = _read_json_file(provenance_path, "ontology provenance")
    files = prov.get("files") if isinstance(prov, dict) else None
    pinned = files.get(COLLECTORS_KEY) if isinstance(files, dict) else None
    if not isinstance(pinned, str):
        raise InputError(f"ontology provenance has no hash for {COLLECTORS_KEY}")
    if pinned != digest:
        raise InputError(
            f"collectors file {Path(path).name} differs from the ontology provenance: "
            f"expected sha256 {pinned}, actual {digest}"
        )
    try:
        docs = yaml_documents(data.decode("utf-8"), Path(path).name)
    except UnicodeDecodeError:
        raise InputError(f"{Path(path).name}: not UTF-8") from None
    if len(docs) != 1 or not isinstance(docs[0], dict) or not isinstance(docs[0].get("collectors"), list):
        raise InputError(f"{Path(path).name}: no 'collectors' list")
    ids = []
    for item in docs[0]["collectors"]:
        if not (isinstance(item, dict) and isinstance(item.get("id"), str) and item["id"]):
            raise InputError(f"{Path(path).name}: a collector has no id")
        ids.append(item["id"])
    if len(set(ids)) != len(ids):
        raise InputError(f"{Path(path).name}: duplicate collector id")
    return ids, digest


def load_rules(path: Path, collector_ids: Sequence[str]) -> Tuple[List[Tuple[str, str, "re.Pattern[str]"]], str]:
    """The ordered rule table: (rule id, collector id, compiled pattern) and the file's sha256.
    The file is read once: the hash and the parse use the same bytes."""
    try:
        raw = Path(path).read_bytes()
    except OSError as exc:
        raise InputError(f"cannot read rules file {Path(path).name}: {exc.strerror or exc}") from exc
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError:
        raise InputError(f"{Path(path).name}: not UTF-8") from None
    docs = yaml_documents(text, Path(path).name)
    if len(docs) != 1:
        raise InputError(f"{Path(path).name}: expected exactly one YAML document, found {len(docs)}")
    data = to_json_value(docs[0], Path(path).name)
    if not isinstance(data, list):
        raise InputError(f"{Path(path).name}: the rule table must be a list")
    rules = []
    seen = set()
    for i, item in enumerate(data):
        what = f"{Path(path).name} rule {i + 1}"
        if not (isinstance(item, dict) and set(item) == {"id", "collector", "pattern"}):
            raise InputError(f"{what}: must be a mapping with exactly id, collector and pattern")
        for key in ("id", "collector", "pattern"):
            if not (isinstance(item[key], str) and item[key]):
                raise InputError(f"{what}: {key} must be a non-empty string")
        if NAME_RE.match(item["id"]) is None:
            raise InputError(f"{what}: id {item['id']!r} is not a simple name")
        if item["id"] in seen:
            raise InputError(f"{what}: duplicate rule id {item['id']!r}")
        seen.add(item["id"])
        if item["collector"] not in collector_ids:
            raise InputError(f"{what}: unknown collector id {item['collector']!r}")
        try:
            rx = re.compile(item["pattern"], re.IGNORECASE)
        except re.error as exc:
            raise InputError(f"{what}: invalid pattern: {exc}") from exc
        rules.append((item["id"], item["collector"], rx))
    return rules, sha256_hex(raw)


def _req_str(obj: Any, key: str, where: str) -> str:
    value = obj.get(key) if isinstance(obj, dict) else None
    if not (isinstance(value, str) and value):
        raise InputError(f"{where}: field {key} is missing or not a non-empty string")
    return value


def parse_entries(data: bytes) -> List[Dict[str, Any]]:
    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError:
        raise InputError("entries file is not UTF-8") from None
    lines = text.split("\n")
    if lines and lines[-1] == "":
        lines.pop()
    entries = []
    for n, line in enumerate(lines, 1):
        try:
            obj = json.loads(line, parse_constant=_reject_constant)
        except ValueError as exc:
            raise InputError(f"entries line {n}: not valid JSON: {exc}") from exc
        if not isinstance(obj, dict):
            raise InputError(f"entries line {n}: not a JSON object")
        entries.append(obj)
    return entries


def make_frame(entry: Dict[str, Any], n: int, spec: Dict[str, Any], fact_sources: Dict[str, Dict[str, Any]],
               pins: Dict[str, str], rules: Sequence[Tuple[str, str, Any]]) -> Tuple[str, Dict[str, Any]]:
    where = f"entries line {n}"
    eid = _req_str(entry, "id", where)
    where = f"entry {eid}"
    kind = _req_str(entry, "kind", where)
    title = _req_str(entry, "title", where)
    claim = _req_str(entry, "statement", where)
    scope = entry.get("scope")
    if not isinstance(scope, dict):
        raise InputError(f"{where}: field scope is missing or not an object")
    product = _req_str(scope, "product", f"{where} scope")
    version = _req_str(scope, "version", f"{where} scope")
    component = spec["facts"]["products"].get(product)
    if component is None:
        raise InputError(f"{where}: unknown product {product!r}")
    pinned_version = spec["upstream"][component]["version"]
    if version != pinned_version:
        raise InputError(f"{where}: scope version {version!r} differs from the pinned {component} "
                         f"version {pinned_version!r}")
    raw_sources = entry.get("sources")
    if not (isinstance(raw_sources, list) and raw_sources):
        raise InputError(f"{where}: the entry has no source")
    sources = []
    for s in raw_sources:
        if not isinstance(s, dict):
            raise InputError(f"{where}: a source is not an object")
        name = _req_str(s, "source", f"{where} source")
        path = _req_str(s, "path", f"{where} source")
        commit = _req_str(s, "commit", f"{where} source")
        src = fact_sources.get(name)
        if src is None:
            raise InputError(f"{where}: source {name!r} is not in the source list")
        if src.get("license") != ALLOWED_LICENCE:
            raise InputError(f"{where}: source {name!r} has licence {src.get('license')!r}, "
                             f"not {ALLOWED_LICENCE}; refused")
        repo = src.get("repo")
        if not (isinstance(repo, str) and repo):
            raise InputError(f"{where}: source {name!r} has no repo in the source list")
        if pins.get(name) != commit:
            raise InputError(f"{where}: source {name!r} commit {commit!r} differs from the frozen pin "
                             f"{pins.get(name)!r}")
        # When the source is the repository of a pinned upstream component, the commit must be
        # that component's pin as well (both pins are equal today).
        for comp in UPSTREAM_COMPONENTS:
            up = spec["upstream"][comp]
            if up["repo"] == repo and up["commit"] != commit:
                raise InputError(f"{where}: source {name!r} commit {commit!r} differs from the pinned "
                                 f"{comp} commit {up['commit']!r}")
        # The fetch layout is raw/<source>/<path in the upstream repository>. A frame carries the
        # upstream path, so the exact prefix is removed; any other path is refused.
        fetch_prefix = f"raw/{name}/"
        if not (path.startswith(fetch_prefix) and len(path) > len(fetch_prefix)):
            raise InputError(f"{where}: source path {path!r} does not start with {fetch_prefix!r}")
        sources.append({"source": name, "path": path[len(fetch_prefix):], "commit": commit, "repo": repo})
    cond = entry.get("applies_when")
    if cond is not None and not isinstance(cond, str):
        raise InputError(f"{where}: applies_when is not a string")
    condition = cond if (cond is not None and cond.strip() != "") else None
    collector = rule_id = None
    if condition is not None:
        for rid, coll, rx in rules:
            if rx.search(condition):
                collector, rule_id = coll, rid
                break
    frame = {
        "id": eid, "kind": kind, "component": component, "version": version,
        "condition": condition, "title": title, "claim": claim, "sources": sources,
        "required_collector": collector, "collector_rule": rule_id,
    }
    return component, frame


def frame_line(frame: Dict[str, Any]) -> str:
    try:
        text = json.dumps(frame, sort_keys=True, ensure_ascii=False, separators=(",", ":"), allow_nan=False)
        text.encode("utf-8")
    except (ValueError, TypeError, UnicodeEncodeError) as exc:
        raise InputError(f"frame {frame.get('id')!r} cannot be written as JSON: {exc}") from exc
    return text + "\n"


TOKEN_RE = re.compile(r"[\w.\-]+")


def config_key_matches(frames: Sequence[Dict[str, Any]], keys: Sequence[str]) -> Dict[str, List[str]]:
    """ids of frames whose title, condition or claim holds a dotted key as a whole token.

    A token is a maximal run of letters, digits, dots, underscores and hyphens. A key matches
    a token that equals it, or equals it plus one sentence-ending dot.
    """
    keyset = {k for k in keys if "." in k}
    found: Dict[str, set] = {}
    for fr in frames:
        for text in (fr["title"], fr["condition"], fr["claim"]):
            if not text:
                continue
            for m in TOKEN_RE.finditer(text):
                tok = m.group(0)
                if tok in keyset:
                    found.setdefault(tok, set()).add(fr["id"])
                elif tok.endswith(".") and tok[:-1] in keyset:
                    found.setdefault(tok[:-1], set()).add(fr["id"])
    return {k: sorted(v) for k, v in sorted(found.items())}


def config_keys_of(data: bytes) -> List[str]:
    """The keys of the entries of a config catalogue. Raises ValueError when it has none to read."""
    try:
        cfg = json.loads(data.decode("utf-8"))
        return [e["key"] for e in cfg["entries"] if isinstance(e.get("key"), str)]
    except (ValueError, KeyError, TypeError, AttributeError, RecursionError):
        raise ValueError("no entries with keys") from None


def build_kb_index(components: Dict[str, Dict[str, Any]], frames: Sequence[Dict[str, Any]],
                   cfg_keys: Sequence[str]) -> Dict[str, Any]:
    """The index of the frames. The exporter writes it; --verify rebuilds it from the frame files
    and compares, so the two can never use different rules. Standard library only."""
    by_kind: Dict[str, List[str]] = {}
    by_collector: Dict[str, List[str]] = {}
    conditional = []
    for fr in frames:
        by_kind.setdefault(fr["kind"], []).append(fr["id"])
        if fr["condition"] is not None:
            conditional.append(fr["id"])
        if fr["required_collector"] is not None:
            by_collector.setdefault(fr["required_collector"], []).append(fr["id"])
    return {
        "format": KB_INDEX_FORMAT,
        "frames": len(frames),
        "components": components,
        "by_kind": {k: sorted(v) for k, v in sorted(by_kind.items())},
        "conditional": sorted(conditional),
        "by_collector": {k: sorted(v) for k, v in sorted(by_collector.items())},
        "by_config_key": config_key_matches(frames, cfg_keys),
    }


def frames_path(component: str) -> str:
    return f"facts/fact_frames.{component}.jsonl"


def facts_notice(spec: Dict[str, Any], n_frames: int) -> str:
    facts, a = spec["facts"], spec["facts"]["audit"]
    kafka, strimzi = spec["upstream"]["kafka"]["version"], spec["upstream"]["strimzi"]["version"]
    met = "was met" if a["bar_met"] else "was not met"
    passes = ("passes that" if a["rated_ok"] * 100 >= a["bar_after_result_percent"] * a["sample_size"]
              else "does not pass that")
    return (
        "Fact frames\n"
        f"The files in facts/ hold fact frames: short statements about Apache Kafka {kafka} and Strimzi\n"
        f"{strimzi}, each with its source file and the source commit, and some of them with the condition\n"
        "it holds under (a frame without a condition is not a claim that it holds always).\n"
        "THE FRAMES ARE MODEL-WRITTEN. Each frame is one entry of the public dataset\n"
        f"{facts['dataset']['repo']} (revision {facts['dataset']['revision']}). One language model,\n"
        f"{a['entries_written_by']}, wrote the entries from documentation chunks of the two projects, and a\n"
        f"second language model, {a['entries_checked_by']}, checked each one against its chunk. The title,\n"
        "the claim and the condition of a frame are restatements by the model, not text of the\n"
        "documentation. Frames are not documentation, may be partial, and are not a primary source. They\n"
        "are not endorsed by the Apache Software Foundation or the Strimzi authors.\n"
        "\n"
        f"Audit result: an independent audit rated {a['sample_size']} entries drawn from the {n_frames:,} accepted entries: "
        f"{a['rated_ok']} ok ({a['ok_share_percent']:.1f} %,\n"
        f"90 % interval {a['interval_90_percent'][0]:.1f} % to {a['interval_90_percent'][1]:.1f} %), "
        f"{a['rated_partial']} partial, {a['rated_wrong']} wrong. A second rater agreed on\n"
        f"{a['second_rater_agreed']} of {a['second_rater_rerated']} re-rated entries. The bar fixed before the audit was "
        f"{a['bar_fixed_beforehand']} of {a['sample_size']};\n"
        f"it {met}. After the result the bar was changed to {a['bar_after_result_percent']} % for the dataset release only, "
        f"and {a['rated_ok']} of {a['sample_size']}\n"
        f"{passes}. The {a['rated_partial']} partial entries drop a condition, a version or a scope, which can "
        "mislead a reader.\n"
        "Check a frame against the cited source before you act on it.\n"
        "\n"
        "The field required_collector is not a property of the frame as written by the model. It comes from a\n"
        "rule table (a case-insensitive pattern matched against the condition text, first match wins) and\n"
        "names the read-only ontology collector whose output shows whether the condition holds on a live\n"
        "cluster. A collector cannot prove the absence of something outside what it inspects. It is null\n"
        "when the frame has no condition and when no rule matches."
    )


def models_notice(spec: Dict[str, Any]) -> str:
    facts = spec["facts"]
    verb = {"writer": "wrote", "checker": "checked"}
    lines = ["Models and their licences"]
    for m in facts["models"]:
        lines.append(f"- {m['name']} {verb[m['role']]} the entries. Licence: {m['licence']}. {m['url']}")
    lines.append(facts["models_note"])
    return "\n".join(lines)


def fact_notice_sections(spec: Dict[str, Any], n_frames: int) -> List[str]:
    return [facts_notice(spec, n_frames), models_notice(spec)]


def load_pins(path: Path) -> Dict[str, str]:
    """index.source_commits of the frozen pins."""
    frozen = _read_json_file(path, "frozen pins")
    try:
        pins = frozen["index"]["source_commits"]
    except (KeyError, TypeError):
        raise InputError("frozen.json has no index.source_commits") from None
    if not (isinstance(pins, dict) and all(isinstance(v, str) for v in pins.values())):
        raise InputError("frozen.json index.source_commits is not a mapping of strings")
    return pins


class FactsInputs:
    """Tracked files the fact-frame extension reads; tests pass fixture copies."""

    def __init__(self, entries_record: Path = DEFAULT_ENTRIES_RECORD,
                 sources: Path = DEFAULT_FACT_SOURCES, frozen: Path = DEFAULT_FROZEN,
                 collectors: Path = DEFAULT_COLLECTORS, rules: Path = DEFAULT_RULES,
                 frame_schema: Path = DEFAULT_FRAME_SCHEMA):
        self.entries_record = Path(entries_record)
        self.sources = Path(sources)
        self.frozen = Path(frozen)
        self.collectors = Path(collectors)
        self.rules = Path(rules)
        self.frame_schema = Path(frame_schema)


def facts_extension(spec: Dict[str, Any], ctx: Context, plan: Plan) -> None:
    facts = spec["facts"]
    fi: FactsInputs = ctx.facts_inputs
    pin = facts["entries"]
    entries_bytes = ctx.read_pinned(pin["path"], pin["sha256"])

    record = _read_json_file(fi.entries_record, "entries record")
    if not isinstance(record, dict):
        raise InputError("entries record is not an object")
    if record.get("sha256") != pin["sha256"]:
        raise InputError(f"entries pin {pin['sha256']} differs from the entries record "
                         f"({record.get('sha256')!r})")
    entries = parse_entries(entries_bytes)
    if not (isinstance(record.get("entries"), int) and record["entries"] == len(entries)):
        raise InputError(f"entries file has {len(entries)} entries, the entries record says "
                         f"{record.get('entries')!r}")

    pins, fact_sources = ctx.pins, ctx.fact_sources
    collector_ids, collectors_sha = load_collectors(fi.collectors, ctx.provenance_path)
    rules, rules_sha = load_rules(fi.rules, collector_ids)

    by_component: Dict[str, List[Dict[str, Any]]] = {c: [] for c in FACT_COMPONENTS}
    seen = set()
    for n, entry in enumerate(entries, 1):
        component, frame = make_frame(entry, n, spec, fact_sources, pins, rules)
        if frame["id"] in seen:
            raise InputError(f"duplicate entry id {frame['id']!r}")
        seen.add(frame["id"])
        by_component[component].append(frame)

    all_frames: List[Dict[str, Any]] = []
    components: Dict[str, Any] = {}
    for comp in FACT_COMPONENTS:
        frames = sorted(by_component[comp], key=lambda f: f["id"])
        all_frames.extend(frames)
        path = frames_path(comp)
        plan.add_file(path, "".join(frame_line(f) for f in frames).encode("utf-8"), "fact_frames")
        for fr in frames:
            for src in fr["sources"]:
                plan.draw(src["source"], path)
        components[comp] = {"version": spec["upstream"][comp]["version"], "file": path,
                            "frames": len(frames),
                            "conditional": sum(1 for f in frames if f["condition"] is not None)}

    try:
        schema_bytes = Path(fi.frame_schema).read_bytes()
    except OSError as exc:
        raise InputError(f"cannot read the frame schema: {exc.strerror or exc}") from exc
    plan.add_file(FRAME_SCHEMA_PATH, schema_bytes, "frame_schema")

    cfg_path = f"catalogues/{CONFIG_CATALOGUE}.json"
    if cfg_path not in plan.files:
        raise InputError(f"the bundle has no {cfg_path}; the index by config key needs it")
    try:
        cfg_keys = config_keys_of(plan.files[cfg_path][0])
    except ValueError:
        raise InputError(f"{cfg_path} has no entries with keys") from None

    index = build_kb_index(components, all_frames, cfg_keys)
    conditional = index["conditional"]
    by_collector = index["by_collector"]
    plan.add_file(KB_INDEX_PATH, canonical_json(index), "kb_index")

    frame_sources: Dict[str, Dict[str, str]] = {}
    for fr in all_frames:
        for src in fr["sources"]:
            frame_sources[src["source"]] = {"repo": src["repo"], "commit": src["commit"],
                                            "licence": fact_sources[src["source"]]["license"]}
    frame_sources = dict(sorted(frame_sources.items()))

    n_cond = len(conditional)
    n_coll = sum(len(v) for v in by_collector.values())
    plan.manifest_extra["facts"] = {
        "dataset": dict(facts["dataset"]),
        "entries_sha256": pin["sha256"],
        "frames": len(all_frames),
        "conditional_frames": n_cond,
        "frames_with_collector": n_coll,
        "collector_rules_sha256": rules_sha,
        "ontology_collectors_sha256": collectors_sha,
        "sources": frame_sources,
        "audit": dict(facts["audit"]),
    }
    plan.counts.update({"fact_frames": len(all_frames), "conditional_frames": n_cond,
                        "frames_with_collector": n_coll})
    plan.notice_sections.extend(fact_notice_sections(spec, len(all_frames)))


EXTENSIONS.append(facts_extension)


# --------------------------------------------------------------------------------------
# notice


def _wrap(text: str, indent: str = "  ") -> str:
    return textwrap.fill(text, width=100, initial_indent=indent, subsequent_indent=indent,
                         break_long_words=False, break_on_hyphens=False)


def _join_and(items: Sequence[str]) -> str:
    items = list(items)
    return items[0] if len(items) == 1 else ", ".join(items[:-1]) + " and " + items[-1]


def _mixed_licence_sentence(spec: Dict[str, Any], content: Dict[str, Dict[str, Any]]) -> str:
    others = sorted(n for n, item in content.items() if item["licence"] != ALLOWED_LICENCE)
    if not others:
        return ("All content sources are licensed under the Apache License, Version 2.0, and so is this "
                "bundle (the text is in the file LICENSE next to this notice).")
    parts = []
    for name in others:
        item = spec["attributions"][name]
        parts.append(f"the parts of {_join_and(content[name]['artifacts'])} taken from the source {name}, "
                     f"which are licensed under {item['licence_name']} and need the attribution given "
                     f"below under \"Attribution: {name}\"")
    return ("This bundle is a mixed-licence work: Apache License, Version 2.0 (the text is in the file "
            "LICENSE next to this notice) for everything except " + "; and ".join(parts) + ".")


def attribution_section(name: str, item: Dict[str, str]) -> str:
    source = f"{item['repo']}, commit {item['commit']} ({item['source_note']})"
    lines = [
        f"Attribution: {name}",
        f"Title of the work: {item['title']}",
        f"Author: {item['author']}",
        f"Source: {source}",
        f"Licence: {item['licence_name']}, {item['licence_url']}",
        f"Copyright: {item['copyright']}",
        f"Changes were made: {item['changes']}",
        item["non_endorsement"],
        item["disclaimer"],
    ]
    return "\n".join(textwrap.fill(l, width=100, subsequent_indent="  ", break_long_words=False,
                                   break_on_hyphens=False) if i else l for i, l in enumerate(lines))


def base_notice_sections(spec: Dict[str, Any], content: Dict[str, Dict[str, Any]]) -> List[str]:
    """The sections before the fact-frame sections. A pure function of the spec and of the manifest's
    content_sources block, so a test can rebuild the notice from tracked files."""
    head = (
        f"{spec['name']} {spec['bundle_version']}\n\n"
        + textwrap.fill("This bundle contains data derived from the projects and documentation listed under "
                        "Content sources. " + _mixed_licence_sentence(spec, content), width=100,
                        break_long_words=False, break_on_hyphens=False)
    )
    lines = [
        "Content sources",
        "Each source below is named by a catalogue (a sources block or a path reference), or is the source of\n"
        "a schema slice, of an upstream notice or of a fact frame. For each: the repository, the pin, the\n"
        "licence, and the files of this bundle that draw on it.",
    ]
    for name in sorted(content):
        item = content[name]
        pin = f"ref {item['ref']}, " if item.get("ref") not in (None, item["commit"]) else ""
        lines.append(f"- {name}: {item['repo']}, {pin}commit {item['commit']}, licence {item['licence']}")
        lines.append(_wrap("Files: " + ", ".join(item["artifacts"])))
    attributions = [attribution_section(n, spec["attributions"][n]) for n in sorted(spec.get("attributions", {}))]
    derived = (
        "Derived material\n"
        "The files in catalogues/ are catalogues of identifiers (configuration names, command-line\n"
        "options, resource kinds and fields, error codes, REST routes) extracted from those\n"
        "sources. The files in schemas/ are slices of the published schemas: the custom\n"
        "resource definitions of Strimzi and Argo CD, and the Kubernetes OpenAPI definitions\n"
        "reachable from a fixed list of resource kinds. Each schema slice names the upstream\n"
        "file it was taken from."
    )
    upstream_notices = ["Upstream notices"]
    for name in sorted(spec["notices"]):
        upstream_notices.append(
            f"The upstream NOTICE file of {spec['notices'][name]['project']} is reproduced in "
            f"notices/{name}/NOTICE."
        )
    changes = (
        "Statement of changes\n"
        "The material of the upstream sources was changed. The catalogues in catalogues/ are compiled\n"
        "from the upstream sources into JSON files. The custom resource definition files of Strimzi and\n"
        "Argo CD in schemas/ are extracts of the upstream files, converted from YAML to JSON. The\n"
        "Kubernetes slice in schemas/kubernetes/ is an extract of the upstream OpenAPI file, reduced to\n"
        "the listed resource kinds and the definitions they reference. The fact frames in facts/ keep a\n"
        "subset of the fields of the entries of the dataset named below, with these changes: the field\n"
        "statement is renamed claim; the field applies_when is renamed condition (null when the entry has\n"
        "none); version is copied from scope.version; the prefix raw/<source>/ is removed from each source\n"
        "path, so that the path is the one in the upstream repository; repo is added for each source, taken\n"
        "from the source list sources.yaml of this project; and the fields component, required_collector and\n"
        "collector_rule are added by the exporter."
    )
    return [head, "\n".join(lines), *attributions, derived, "\n".join(upstream_notices), changes]


def render_notice(sections: Sequence[str]) -> bytes:
    return ("\n\n".join(s.strip("\n") for s in sections) + "\n").encode("utf-8")


# --------------------------------------------------------------------------------------
# plan


def read_provenance(path: Path) -> Dict[str, Any]:
    try:
        data = json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise InputError(f"cannot read ontology provenance {Path(path).name}") from exc
    out = {}
    for key in ("version", "source_repository", "source_commit", "slice"):
        if not isinstance(data, dict) or not isinstance(data.get(key), str):
            raise InputError(f"ontology provenance has no string field {key}")
        out[key] = data[key]
    return out


def build_plan(spec_path: Path, data_root: Path, sources_path: Path = DEFAULT_SOURCES,
               provenance_path: Path = DEFAULT_PROVENANCE,
               license_path: Path = DEFAULT_LICENSE,
               facts_inputs: Optional["FactsInputs"] = None) -> Tuple[Dict[str, Any], Plan]:
    spec = load_spec(spec_path)
    sources = load_sources(sources_path)
    cross_check_sources(spec, sources)
    fi = facts_inputs if facts_inputs is not None else FactsInputs()
    ctx = Context(data_root, sources, load_sources(fi.sources), load_pins(fi.frozen), provenance_path, fi)
    plan = Plan()

    for c in spec["catalogues"]:
        data = ctx.read_pinned(c["path"], c["sha256"])
        out_path = f"catalogues/{c['name']}.json"
        plan.add_file(out_path, data, "catalogue")
        names, stated = catalogue_source_use(data, c["path"])
        if not names:
            raise InputError(f"{c['path']}: no content source found (no sources block, no raw/<name>/ or "
                             "raw_catalogue/<name>/ path reference); its licence cannot be known; refused")
        for name in sorted(names):
            plan.draw(name, out_path)
        plan.stated_licences += [(c["path"], n, lic) for n, lic in sorted(stated.items())]

    slice_names = set()
    n_slices = {c: 0 for c in CRD_COMPONENTS}
    for c in spec["schema_sources"]["crds"]:
        out_path, blob = crd_slice(spec, ctx, c["component"], c["path"], c["sha256"], c["source_path"])
        if out_path in slice_names:
            raise InputError(f"two CRD files produce the same output name {out_path}")
        slice_names.add(out_path)
        plan.add_file(out_path, blob, "schema_slice")
        plan.draw(source_name_of_path(c["path"], "schema_sources.crds"), out_path)
        n_slices[c["component"]] += 1
    k8s_blob, k8s_counts = kubernetes_slice(spec, ctx)
    plan.add_file("schemas/kubernetes/openapi-slice.json", k8s_blob, "schema_slice")
    plan.draw(source_name_of_path(spec["schema_sources"]["kubernetes"]["path"], "schema_sources.kubernetes"),
              "schemas/kubernetes/openapi-slice.json")

    try:
        licence = Path(license_path).read_bytes()
    except OSError as exc:
        raise InputError(f"cannot read the licence file: {exc.strerror or exc}") from exc
    plan.add_file("LICENSE", licence, "licence")

    # The a3 set has no set hash here: only two of its four files are in the bundle.
    a3_cats = {c["name"]: c["sha256"] for c in spec["catalogues"] if c["set"] == "a3"}
    plan.inputs.update({
        "catalogue_hash": spec["catalogue_hash"],
        "catalogue_a3_files": {f"{k}.json": a3_cats[k] for k in sorted(a3_cats)},
    })
    plan.counts.update({
        "catalogues": len(spec["catalogues"]),
        "schema_slices": sum(n_slices.values()) + 1,
        "strimzi_crds": n_slices["strimzi"],
        "argocd_crds": n_slices["argocd"],
        **k8s_counts,
    })
    for name in sorted(spec["notices"]):
        item = spec["notices"][name]
        plan.add_file(f"notices/{name}/NOTICE", ctx.read_pinned(item["path"], item["sha256"]),
                      "upstream_notice")
        plan.draw(source_name_of_path(item["path"], f"notices.{name}"), f"notices/{name}/NOTICE")

    for ext in EXTENSIONS:
        ext(spec, ctx, plan)

    # The content sources are complete only after the extensions have run (the frames name theirs);
    # the notice is a function of them.
    content = build_content_sources(spec, ctx, plan)
    plan.manifest_extra["content_sources"] = content
    plan.add_file("NOTICE", render_notice(base_notice_sections(spec, content) + plan.notice_sections), "notice")
    plan.counts["artifacts"] = len(plan.files)
    return spec, plan


def build_manifest(spec: Dict[str, Any], plan: Plan, provenance: Dict[str, Any]) -> Dict[str, Any]:
    drawn = artifact_licences(plan.manifest_extra["content_sources"])
    artifacts = []
    for p, (data, role) in sorted(plan.files.items()):
        licences = [OWN_LICENCE] if role in OWN_ROLES else drawn.get(p, [])
        if not licences:
            raise InputError(f"{p}: no content source names this file; its licence cannot be known")
        artifacts.append({"path": p, "sha256": sha256_hex(data), "bytes": len(data), "role": role,
                          "licences": licences})
    sums = sums_text([(a["sha256"], a["path"]) for a in artifacts])
    manifest: Dict[str, Any] = dict(plan.manifest_extra)
    manifest.update({
        "format": BUNDLE_FORMAT,
        "name": spec["name"],
        "bundle_version": spec["bundle_version"],
        "upstream": {k: {f: spec["upstream"][k][f] for f in ("version", "repo", "commit")}
                     for k in UPSTREAM_COMPONENTS},
        "extra_sources": {k: {f: v[f] for f in ("version", "repo", "commit")}
                          for k, v in sorted(spec["extra_sources"].items())},
        "ontology": provenance,
        "inputs": plan.inputs,
        "artifacts": artifacts,
        "counts": plan.counts,
        "bundle_sha256": sha256_hex(sums.encode("utf-8")),
    })
    return manifest


# --------------------------------------------------------------------------------------
# public scan and writing


def scan_bytes(files: Dict[str, bytes]) -> List[str]:
    """The repository's public check applied in memory: path rules and content patterns."""
    problems: List[str] = []
    _, coll = _public_tree.detect_path_collisions(files.keys(), scope="tree")
    problems += [f"{v.rule}: {v.path}: {v.detail}" for v in coll]
    for rel in sorted(files):
        for v in _public_tree.check_path(rel, is_diff_or_commit=False, strict_no_legacy_enc=False):
            problems.append(f"{v.rule}: {v.path}: {v.detail}")
        for v in _public_tree.scan_blob_content(files[rel], rel):
            problems.append(f"{v.rule}: {v.path}: {v.detail}")
        if len(files[rel]) > _public_tree.DEFAULT_MAX_BLOB_BYTES:
            problems.append(f"blob_exceeds_max_bytes: {rel}: {len(files[rel])} bytes")
    return problems


@contextlib.contextmanager
def _fs(path: Any):
    """Turn an OSError into an InputError that names the path as the user gave it, with no
    resolved absolute path and no traceback."""
    try:
        yield
    except OSError as exc:
        raise InputError(f"cannot write {path}: {exc.strerror or 'I/O error'}") from None


def write_file(path: Path, data: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "xb") as fh:
        fh.write(data)
    os.chmod(path, 0o644)


def check_out_dir(out: Path) -> None:
    if out.exists() or out.is_symlink():
        if not out.is_dir() or out.is_symlink():
            raise InputError(f"output path {out} exists and is not a directory")
        if any(out.iterdir()):
            raise InputError(f"output directory {out} exists and is not empty; nothing was written")


def archive_tmp_name(archive: Path) -> Path:
    return archive.with_name(f".{archive.name}.part")


def check_archive(archive: Path, out: Path) -> None:
    """Everything that can be known about the archive before any work is done."""
    if archive.exists() or archive.is_symlink():
        raise InputError(f"archive file {archive} already exists; refusing to overwrite")
    if archive.resolve().is_relative_to(out.resolve()):
        raise InputError(f"archive path {archive} is inside the output directory {out}")
    parent = archive.parent
    if not parent.is_dir():
        raise InputError(f"archive directory {parent} does not exist")
    if not os.access(parent, os.W_OK | os.X_OK):
        raise InputError(f"archive directory {parent} is not writable")
    tmp = archive_tmp_name(archive)
    if tmp.exists() or tmp.is_symlink():
        raise InputError(f"temporary archive name {tmp} already exists; refusing to touch it")


def export(out: Path, data_root: Path, spec_path: Path = DEFAULT_SPEC,
           sources_path: Path = DEFAULT_SOURCES, provenance_path: Path = DEFAULT_PROVENANCE,
           license_path: Path = DEFAULT_LICENSE, archive: Optional[Path] = None,
           facts_inputs: Optional["FactsInputs"] = None) -> Dict[str, Any]:
    out = Path(out)
    check_out_dir(out)
    if archive is not None:
        archive = Path(archive)
        check_archive(archive, out)
    spec, plan = build_plan(spec_path, data_root, sources_path, provenance_path, license_path,
                            facts_inputs)
    provenance = read_provenance(provenance_path)
    manifest = build_manifest(spec, plan, provenance)
    manifest_bytes = canonical_json(manifest)
    sums = sums_text(
        [(a["sha256"], a["path"]) for a in manifest["artifacts"]]
        + [(sha256_hex(manifest_bytes), "manifest.json")]
    ).encode("utf-8")

    # The one public scan, in memory, before anything is written: a failed scan leaves no file.
    everything = {p: d for p, (d, _) in plan.files.items()}
    everything["manifest.json"] = manifest_bytes
    everything["SHA256SUMS"] = sums
    problems = scan_bytes(everything)
    if problems:
        raise ScanError("\n".join(problems))

    with _fs(out):
        out.mkdir(parents=True, exist_ok=True)
        os.chmod(out, 0o755)
    for p, (data, _) in sorted(plan.files.items()):
        with _fs(out / p):
            write_file(out / p, data)
    with _fs(out / "manifest.json"):
        write_file(out / "manifest.json", manifest_bytes)
    with _fs(out / "SHA256SUMS"):
        write_file(out / "SHA256SUMS", sums)
    with _fs(out):
        for dirpath, _dirnames, _filenames in os.walk(out):
            os.chmod(dirpath, 0o755)
    if archive is not None:
        write_archive(out, archive, f"{spec['name']}-{spec['bundle_version']}")
    return manifest


# --------------------------------------------------------------------------------------
# archive


def bundle_files(directory: Path) -> List[str]:
    found = []
    for dirpath, dirnames, filenames in os.walk(directory):
        dirnames.sort()
        for fname in filenames:
            found.append((Path(dirpath) / fname).relative_to(directory).as_posix())
    return sorted(found)


def write_archive(directory: Path, archive: Path, top: str) -> None:
    """Write the reproducible tar to a temporary name next to the target and rename it at the end.
    The temporary file is removed on any failure."""
    tmp = archive_tmp_name(archive)
    created = False
    try:
        with _fs(archive):
            files = bundle_files(directory)
            dirs = sorted({str(PurePosixPath(f).parents[i]) for f in files
                           for i in range(len(PurePosixPath(f).parents) - 1)})
            members: List[Tuple[str, Optional[str]]] = [(top, None)]
            members += [(f"{top}/{d}", None) for d in dirs]
            members += [(f"{top}/{f}", f) for f in files]
            members.sort(key=lambda m: m[0])
            with open(tmp, "xb") as raw:
                created = True
                with tarfile.open(fileobj=raw, mode="w", format=tarfile.USTAR_FORMAT) as tar:
                    for name, rel in members:
                        info = tarfile.TarInfo(name)
                        info.mtime = 0
                        info.uid = info.gid = 0
                        info.uname = info.gname = ""
                        if rel is None:
                            info.type = tarfile.DIRTYPE
                            info.mode = 0o755
                            tar.addfile(info)
                        else:
                            data = (directory / rel).read_bytes()
                            info.size = len(data)
                            info.mode = 0o644
                            tar.addfile(info, io.BytesIO(data))
            os.chmod(tmp, 0o644)
            if archive.exists() or archive.is_symlink():
                raise InputError(f"archive file {archive} already exists; refusing to overwrite")
            os.rename(tmp, archive)
    except BaseException:
        if created:
            try:
                tmp.unlink()
            except OSError:
                pass
        raise


# --------------------------------------------------------------------------------------
# verify (standard library only)

REQUIRED_MANIFEST_FIELDS = (
    "format", "name", "bundle_version", "upstream", "extra_sources", "ontology", "inputs",
    "artifacts", "counts", "bundle_sha256", "facts", "content_sources",
)
FACTS_STR_FIELDS = ("entries_sha256", "collector_rules_sha256", "ontology_collectors_sha256")
FACTS_INT_FIELDS = ("frames", "conditional_frames", "frames_with_collector")
FACTS_ROLE_COUNTS = {"fact_frames": 2, "kb_index": 1, "frame_schema": 1}


def _is_count(value: Any) -> bool:
    """An integer that is not a bool and not negative (True and False are ints in Python)."""
    return isinstance(value, int) and not isinstance(value, bool) and value >= 0


def read_bundle_file(directory: Path, rel: str) -> Tuple[Optional[bytes], Optional[str], str]:
    """Read one file below a bundle directory, refusing anything but plain directories and a
    regular file. Returns (data, kind, message): data is None when the file was refused or cannot
    be read; kind is None, "missing", "refused" or "io"; message names the path as given.

    Every component below the directory is checked by lstat before any read: the path must pass
    safe_relative, each intermediate component must be a real directory (not a symlink), and the
    leaf must be a regular file (not a symlink, a directory or a FIFO; a FIFO is never opened).
    The directory itself may be reached through a symlink, as the data root on the export side."""
    try:
        safe_relative(rel, "artifact")
    except InputError as exc:
        return None, "refused", str(exc)
    parts = rel.split("/")
    current = Path(directory)
    for i, part in enumerate(parts):
        current = current / part
        sub = "/".join(parts[:i + 1])
        try:
            mode = os.lstat(current).st_mode
        except FileNotFoundError:
            return None, "missing", f"artifact missing: {rel}"
        except OSError as exc:
            return None, "io", f"artifact cannot be inspected: {rel}: {exc.strerror or 'I/O error'}"
        if stat.S_ISLNK(mode):
            return None, "refused", f"artifact {rel} has a symlink component ({sub}); refused"
        if i < len(parts) - 1:
            if not stat.S_ISDIR(mode):
                return None, "refused", f"artifact {rel}: {sub} is not a directory"
        elif not stat.S_ISREG(mode):
            return None, "refused", f"artifact is not a regular file: {rel}"
    try:
        return current.read_bytes(), None, ""
    except OSError as exc:
        return None, "io", f"artifact cannot be read: {rel}: {exc.strerror or 'I/O error'}"


def _roles_of(manifest: Dict[str, Any]) -> Dict[str, List[str]]:
    """Role -> paths of the well-formed artifact entries of a manifest."""
    roles: Dict[str, List[str]] = {}
    artifacts = manifest.get("artifacts")
    for a in artifacts if isinstance(artifacts, list) else []:
        if isinstance(a, dict) and isinstance(a.get("role"), str) and isinstance(a.get("path"), str):
            roles.setdefault(a["role"], []).append(a["path"])
    return roles


PROBLEM_LIMIT = 20  # problems reported per file; the rest is counted in one last line
FRAME_STR_FIELDS = ("id", "component", "kind", "claim", "title", "version")
FRAME_NULLABLE_STR_FIELDS = ("condition", "required_collector", "collector_rule")
FRAME_SOURCE_FIELDS = ("source", "commit", "repo", "path")
FRAME_FIELDS = frozenset(FRAME_STR_FIELDS + FRAME_NULLABLE_STR_FIELDS + ("sources",))
FRAMES_PATH_RE = re.compile(r"^facts/fact_frames\.([a-z0-9]+)\.jsonl$")


class _Capped:
    """Collect the problems of one file; report at most PROBLEM_LIMIT, then 'and N more'."""

    def __init__(self, problems: List[str], label: str):
        self.problems, self.label, self.n = problems, label, 0

    def add(self, text: str) -> None:
        self.n += 1
        if self.n <= PROBLEM_LIMIT:
            self.problems.append(text)

    def finish(self) -> None:
        if self.n > PROBLEM_LIMIT:
            self.problems.append(f"{self.label}: and {self.n - PROBLEM_LIMIT} more problems")


def _frame_issues(frame: Dict[str, Any]) -> List[str]:
    """Problems of one frame object, by the rules of the shipped frame schema
    (facts/fact-frame.schema.json): every required field is present, no other field is, the three
    nullable fields are null or a non-empty string, and collector_rule is null exactly when
    required_collector is. An absent field is a problem; it is not read as null."""
    issues = []
    for f in FRAME_STR_FIELDS:
        if not (isinstance(frame.get(f), str) and frame[f]):
            issues.append(f"{f} is not a non-empty string")
    if isinstance(frame.get("component"), str) and frame["component"] and frame["component"] not in FACT_COMPONENTS:
        issues.append(f"component is not one of {', '.join(FACT_COMPONENTS)}")
    nullable_ok = True
    for f in FRAME_NULLABLE_STR_FIELDS:
        if f not in frame:
            issues.append(f"{f} is missing (the schema requires it; null is written as null)")
            nullable_ok = False
        elif not (frame[f] is None or (isinstance(frame[f], str) and frame[f])):
            issues.append(f"{f} is not null or a non-empty string")
            nullable_ok = False
    if nullable_ok and (frame["required_collector"] is None) != (frame["collector_rule"] is None):
        issues.append("collector_rule is null exactly when required_collector is null; this frame has one of them")
    for f in sorted(set(frame) - FRAME_FIELDS, key=str):
        issues.append(f"unexpected field {f!r}")
    srcs = frame.get("sources")
    if not (isinstance(srcs, list) and srcs):
        issues.append("sources is not a non-empty list")
    else:
        for i, src in enumerate(srcs):
            if not isinstance(src, dict):
                issues.append(f"sources[{i}] is not an object")
                continue
            for f in FRAME_SOURCE_FIELDS:
                if not (isinstance(src.get(f), str) and src[f]):
                    issues.append(f"sources[{i}].{f} is not a non-empty string")
            if isinstance(src.get("commit"), str) and src["commit"] and not COMMIT_RE.match(src["commit"]):
                issues.append(f"sources[{i}].commit is not a 40-digit hexadecimal commit")
            for f in sorted(set(src) - set(FRAME_SOURCE_FIELDS), key=str):
                issues.append(f"sources[{i}] has an unexpected field {f!r}")
    return issues


def _kb_index_issues(index: Any) -> List[str]:
    if not isinstance(index, dict):
        return ["the index is not an object"]
    issues = []
    if index.get("format") != KB_INDEX_FORMAT:
        issues.append(f"format is not {KB_INDEX_FORMAT}")
    if not _is_count(index.get("frames")):
        issues.append("frames is not a non-negative integer")
    comps = index.get("components")
    if not (isinstance(comps, dict) and all(isinstance(v, dict) for v in comps.values())):
        issues.append("components is not an object of objects")
    for f in ("by_kind", "by_collector", "by_config_key"):
        block = index.get(f)
        if not (isinstance(block, dict) and all(
                isinstance(v, list) and all(isinstance(x, str) for x in v) for v in block.values())):
            issues.append(f"{f} is not an object of lists of strings")
    cond = index.get("conditional")
    if not (isinstance(cond, list) and all(isinstance(x, str) for x in cond)):
        issues.append("conditional is not a list of strings")
    return issues


def _differing_keys(found: Any, expected: Dict[str, Any]) -> str:
    """Up to three keys on which two objects differ, for a problem line."""
    keys = sorted(k for k in set(found) | set(expected) if found.get(k) != expected.get(k))
    more = f" and {len(keys) - 3} more" if len(keys) > 3 else ""
    return ", ".join(repr(k) for k in keys[:3]) + more


def _kb_index_disagreements(index: Dict[str, Any], parsed: Dict[str, List[Dict[str, Any]]],
                            files: Dict[str, bytes], manifest: Dict[str, Any]) -> List[str]:
    """Rebuild the index from the parsed frames with the exporter's own builder and compare.

    parsed: fact-frame path -> its frames, every one already checked by _frame_issues. An index
    whose counts, component records or grouped ids differ from the frames is a problem, whatever
    its checksum says."""
    issues = []
    upstream = manifest.get("upstream")
    components: Dict[str, Dict[str, Any]] = {}
    all_frames: List[Dict[str, Any]] = []
    for path in sorted(parsed):
        comp = FRAMES_PATH_RE.match(path).group(1)
        frames = parsed[path]
        item = upstream.get(comp) if isinstance(upstream, dict) else None
        version = item.get("version") if isinstance(item, dict) else None
        if not isinstance(version, str):
            issues.append(f"cannot check components.{comp}: the manifest has no upstream version of {comp}")
        other = [fr for fr in frames if isinstance(version, str) and fr["version"] != version]
        if other:
            issues.append(f"{len(other)} frame(s) of {comp} carry another version than the manifest pins "
                          f"({version!r}); the first is {other[0]['id']}")
        components[comp] = {"version": version, "file": path, "frames": len(frames),
                            "conditional": sum(1 for f in frames if f["condition"] is not None)}
        all_frames.extend(frames)
    cfg_path = f"catalogues/{CONFIG_CATALOGUE}.json"
    cfg_keys: Optional[List[str]] = None
    if cfg_path in files:
        try:
            cfg_keys = config_keys_of(files[cfg_path])
        except ValueError:
            pass
    if cfg_keys is None:
        issues.append(f"cannot check by_config_key: {cfg_path} is missing, was refused or has no keys")
    expected = build_kb_index(components, all_frames, cfg_keys or [])
    for key in sorted(set(index) - set(expected), key=str):
        issues.append(f"unexpected field {key!r}")
    if index["frames"] != expected["frames"]:
        issues.append(f"frames is {index['frames']}, the frame files hold {expected['frames']}")
    if index["conditional"] != expected["conditional"]:
        issues.append(f"conditional lists {len(index['conditional'])} ids and does not agree with the "
                      f"frame files, which give {len(expected['conditional'])}")
    for key in ("components", "by_kind", "by_collector", "by_config_key"):
        if key == "by_config_key" and cfg_keys is None:
            continue
        if index[key] != expected[key]:
            issues.append(f"{key} does not agree with the frame files (differs at "
                          f"{_differing_keys(index[key], expected[key])})")
    return issues


def _verify_facts(files: Dict[str, bytes], manifest: Dict[str, Any], problems: List[str]) -> None:
    """Check the manifest's facts block against the frame files. Standard library only.

    files: path -> bytes of the artifacts that verify_bundle read through read_bundle_file. This
    function opens nothing itself."""
    facts = manifest.get("facts")
    if not isinstance(facts, dict):
        if "facts" in manifest:
            problems.append("manifest facts is not an object")
        return
    for f in FACTS_STR_FIELDS:
        if not (isinstance(facts.get(f), str) and SHA256_RE.match(facts[f])):
            problems.append(f"manifest facts.{f} is not a sha256")
    for f in FACTS_INT_FIELDS:
        if not _is_count(facts.get(f)):
            problems.append(f"manifest facts.{f} is not a non-negative integer")
    ds = facts.get("dataset")
    if not (isinstance(ds, dict) and all(isinstance(ds.get(k), str) and ds[k] for k in ("repo", "revision"))):
        problems.append("manifest facts.dataset lacks repo or revision")
    audit = facts.get("audit")
    if not (isinstance(audit, dict) and audit):
        problems.append("manifest facts.audit is missing")
    else:
        for f in ("sample_size", "rated_ok", "rated_partial", "rated_wrong", "bar_fixed_beforehand"):
            if not _is_count(audit.get(f)):
                problems.append(f"manifest facts.audit.{f} is not a non-negative integer")
        if not isinstance(audit.get("bar_met"), bool):
            problems.append("manifest facts.audit.bar_met is not true or false")
    src_block = facts.get("sources")
    if not (isinstance(src_block, dict) and src_block):
        problems.append("manifest facts.sources is missing")
        src_block = {}
    else:
        for name, item in src_block.items():
            if not (isinstance(item, dict) and all(isinstance(item.get(k), str) and item[k]
                                                   for k in ("repo", "commit", "licence"))):
                problems.append(f"manifest facts.sources.{name} lacks repo, commit or licence")
    if not isinstance(manifest.get("artifacts"), list):
        return
    roles = _roles_of(manifest)
    for role, n in FACTS_ROLE_COUNTS.items():
        if len(roles.get(role, [])) != n:
            problems.append(f"expected {n} artifact(s) with role {role}, found {len(roles.get(role, []))}")
    total = conditional = with_collector = 0
    bad_sources = set()
    countable = True
    # What the index is rebuilt from: the frames of each file, kept only while every frame is sound.
    frames_sound = True
    parsed: Dict[str, List[Dict[str, Any]]] = {}
    seen_ids: Dict[str, str] = {}
    for path in roles.get("fact_frames", []):
        if path not in files:
            problems.append(f"cannot check the facts: fact-frame file {path} is missing or was refused")
            countable = False
            continue
        capped = _Capped(problems, path)
        named = FRAMES_PATH_RE.match(path)
        if not named:
            problems.append(f"fact-frame file {path} is not named facts/fact_frames.<component>.jsonl")
            frames_sound = False
        parsed[path] = []
        try:
            lines = files[path].decode("utf-8").split("\n")
        except UnicodeDecodeError:
            problems.append(f"{path}: not valid UTF-8")
            countable = False
            continue
        for lineno, raw in enumerate(lines, 1):
            if not raw:
                continue
            try:
                frame = json.loads(raw)
            except (ValueError, RecursionError):
                capped.add(f"{path}:{lineno}: not valid JSON")
                frames_sound = False
                continue
            if not isinstance(frame, dict):
                capped.add(f"{path}:{lineno}: the frame is not a JSON object")
                frames_sound = False
                continue
            issues = _frame_issues(frame)
            if not issues:
                if named and frame["component"] != named.group(1):
                    issues.append(f"component {frame['component']!r} is in the file of {named.group(1)!r}")
                if frame["id"] in seen_ids:
                    issues.append(f"id {frame['id']!r} is already used in {seen_ids[frame['id']]}")
                else:
                    seen_ids[frame["id"]] = f"{path}:{lineno}"
            for issue in issues:
                capped.add(f"{path}:{lineno}: {issue}")
            if issues:
                frames_sound = False
            else:
                parsed[path].append(frame)
            total += 1
            conditional += frame.get("condition") is not None
            with_collector += frame.get("required_collector") is not None
            srcs = frame.get("sources")
            for src in srcs if isinstance(srcs, list) else []:
                if not (isinstance(src, dict) and isinstance(src.get("source"), str)):
                    continue  # reported above
                ref = src_block.get(src["source"])
                if not (isinstance(ref, dict) and ref.get("repo") == src.get("repo")
                        and ref.get("commit") == src.get("commit")):
                    bad_sources.add(src["source"])
        capped.finish()
    for path in roles.get("kb_index", []):
        if path not in files:
            problems.append(f"cannot check the facts: kb_index file {path} is missing or was refused")
            continue
        try:
            index = json.loads(files[path].decode("utf-8"))
        except (ValueError, RecursionError):
            problems.append(f"{path}: not valid UTF-8 JSON")
            continue
        capped = _Capped(problems, path)
        issues = _kb_index_issues(index)
        for issue in issues:
            capped.add(f"{path}: {issue}")
        if not issues:
            if countable and frames_sound:
                for issue in _kb_index_disagreements(index, parsed, files, manifest):
                    capped.add(f"{path}: {issue}")
            else:
                capped.add(f"{path}: cannot be compared with the frame files, which have problems")
        capped.finish()
    if not countable:
        return
    for name in sorted(bad_sources):
        problems.append(f"frame source {name} disagrees with manifest facts.sources")
    for name, actual in (("frames", total), ("conditional_frames", conditional),
                         ("frames_with_collector", with_collector)):
        if facts.get(name) != actual:
            problems.append(f"manifest facts.{name} is {facts.get(name)!r}, the frame files hold {actual}")


# Roles that must be present, with the exact path where a role has one.
SHAPE_SINGLE = {"licence": "LICENSE", "notice": "NOTICE"}
SHAPE_AT_LEAST_ONE = ("catalogue", "schema_slice", "upstream_notice")


def _verify_shape(manifest: Dict[str, Any], problems: List[str]) -> None:
    if not isinstance(manifest.get("artifacts"), list):
        return
    roles = _roles_of(manifest)
    for role in sorted(roles):
        if role not in ROLES:
            for path in roles[role]:
                problems.append(f"unknown artifact role {role!r}: {path}")
    for role, path in SHAPE_SINGLE.items():
        if roles.get(role, []) != [path]:
            problems.append(f"expected exactly one artifact with role {role}, at {path}; found {roles.get(role, [])}")
    for role in SHAPE_AT_LEAST_ONE:
        if not roles.get(role):
            problems.append(f"expected at least one artifact with role {role}")


def _verify_content(manifest: Dict[str, Any], problems: List[str]) -> None:
    """The licence fields: content_sources names real artifacts, and the licences of every artifact
    are what content_sources gives (this project's own files: Apache-2.0, named by no source)."""
    content = manifest.get("content_sources")
    artifacts = manifest.get("artifacts")
    if not isinstance(content, dict) or not content:
        if "content_sources" in manifest:
            problems.append("manifest content_sources is not a non-empty object")
        return
    if not isinstance(artifacts, list):
        return
    by_path = {a["path"]: a for a in artifacts if isinstance(a, dict) and isinstance(a.get("path"), str)}
    drawn: Dict[str, set] = {}
    for name, item in sorted(content.items()):
        if not (isinstance(item, dict) and all(isinstance(item.get(k), str) and item[k]
                                               for k in ("repo", "commit", "licence"))):
            problems.append(f"manifest content_sources.{name} lacks repo, commit or licence")
            continue
        if "ref" in item and not (isinstance(item["ref"], str) and item["ref"]):
            problems.append(f"manifest content_sources.{name}.ref is not a non-empty string")
        paths = item.get("artifacts")
        if not (isinstance(paths, list) and paths and all(isinstance(p, str) for p in paths)):
            problems.append(f"manifest content_sources.{name}.artifacts is not a non-empty list of paths")
            continue
        if paths != sorted(set(paths)):
            problems.append(f"manifest content_sources.{name}.artifacts is not sorted and unique")
        for path in paths:
            art = by_path.get(path)
            if art is None:
                problems.append(f"content_sources.{name} names {path}, which is not an artifact")
                continue
            if art.get("role") in OWN_ROLES:
                problems.append(f"content_sources.{name} names {path}, which is this project's own file")
            drawn.setdefault(path, set()).add(item["licence"])
    for path, art in sorted(by_path.items()):
        licences = art.get("licences")
        if not (isinstance(licences, list) and licences and all(isinstance(l, str) and l for l in licences)):
            problems.append(f"artifact {path} has no licences list")
            continue
        if art.get("role") in OWN_ROLES:
            expected = [OWN_LICENCE]
        elif path in drawn:
            expected = sorted(drawn[path])
        else:
            problems.append(f"artifact {path} is named by no content source")
            continue
        if licences != expected:
            problems.append(f"artifact {path} has licences {licences}, content_sources gives {expected}")
    facts = manifest.get("facts")
    frame_sources = facts.get("sources") if isinstance(facts, dict) else None
    if isinstance(frame_sources, dict):
        for name, ref in sorted(frame_sources.items()):
            item = content.get(name)
            if not (isinstance(item, dict) and isinstance(ref, dict)
                    and all(item.get(k) == ref.get(k) for k in ("repo", "commit", "licence"))):
                problems.append(f"manifest facts.sources.{name} disagrees with content_sources")


def _verify_tree(directory: Path, listed: set, problems: List[str]) -> None:
    """Every entry of the bundle folder must be a regular file or a plain directory, and the whole
    folder must be listable: a directory that cannot be read could hide files that the manifest
    does not list, so it is a problem and never skipped. A directory that holds no listed file is
    a problem too."""
    listed_dirs = set()
    for rel in listed:
        parts = rel.split("/")[:-1] if isinstance(rel, str) else []
        for i in range(1, len(parts) + 1):
            listed_dirs.add("/".join(parts[:i]))

    def on_error(exc: OSError) -> None:
        # os.walk calls this when it cannot list a directory; without it the error is dropped.
        try:
            rel = Path(exc.filename).relative_to(directory).as_posix()
        except (TypeError, ValueError):
            rel = "."
        problems.append(f"cannot list directory: {rel}: {exc.strerror or 'I/O error'}")

    for dirpath, dirnames, filenames in os.walk(directory, followlinks=False, onerror=on_error):
        dirnames.sort()
        for dname in dirnames:
            full = Path(dirpath) / dname
            rel = full.relative_to(directory).as_posix()
            if full.is_symlink():
                problems.append(f"directory is a symlink: {rel}")
            elif rel not in listed_dirs:
                problems.append(f"directory not in the manifest: {rel}")
        for fname in sorted(filenames):
            full = Path(dirpath) / fname
            rel = full.relative_to(directory).as_posix()
            try:
                mode = os.lstat(full).st_mode
            except OSError:
                problems.append(f"cannot inspect: {rel}")
                continue
            if stat.S_ISLNK(mode):
                problems.append(f"symlink in the bundle: {rel}")
                continue
            if not stat.S_ISREG(mode):
                problems.append(f"not a regular file: {rel}")
                continue
            if rel not in ("manifest.json", "SHA256SUMS") and rel not in listed:
                problems.append(f"file not in the manifest: {rel}")


def verify_bundle(directory: Path) -> Tuple[List[str], Dict[str, Any], Optional[bytes]]:
    """Return (problems, manifest, manifest_bytes). Uses the standard library only.

    manifest_bytes are the bytes of manifest.json as read once through read_bundle_file, or None
    when the file was refused (a symlink, not a regular file) or cannot be read; callers that need
    the manifest hash use these and never read the file again. Every file is read through
    read_bundle_file, once, and the accepted bytes are handed on to the checks.

    Without a pin (--manifest-sha256) or a record (--record) this only checks that the bundle
    agrees with itself."""
    directory = Path(directory)
    problems: List[str] = []
    raw_manifest, kind, message = read_bundle_file(directory, "manifest.json")
    if raw_manifest is None:
        if kind == "refused":
            return ["manifest.json is a symlink or not a regular file"], {}, None
        reason = "No such file or directory" if kind == "missing" else message
        return [f"manifest.json cannot be read: {reason}"], {}, None
    try:
        manifest = json.loads(raw_manifest.decode("utf-8"), parse_constant=_reject_constant)
    except (ValueError, RecursionError):
        return ["manifest.json is not valid UTF-8 JSON"], {}, raw_manifest
    if not isinstance(manifest, dict):
        return ["manifest.json is not an object"], {}, raw_manifest
    try:
        if canonical_json(manifest) != raw_manifest:
            problems.append("manifest.json is not the canonical serialization of its content "
                            "(whitespace, key order or a repeated key)")
    except (InputError, RecursionError):
        problems.append("manifest.json cannot be serialized canonically")
    for f in REQUIRED_MANIFEST_FIELDS:
        if f not in manifest:
            problems.append(f"manifest field missing: {f}")
    for f in ("inputs", "upstream", "ontology", "extra_sources"):
        if f in manifest and not isinstance(manifest[f], dict):
            problems.append(f"manifest {f} is not an object")
    if "counts" in manifest:
        counts = manifest["counts"]
        if not (isinstance(counts, dict) and all(_is_count(v) for v in counts.values())):
            problems.append("manifest counts is not an object of non-negative integers")
    if manifest.get("format") != BUNDLE_FORMAT:
        problems.append(f"manifest format is not {BUNDLE_FORMAT}")
    if "bundle_version" in manifest and not is_semver(manifest["bundle_version"]):
        problems.append("bundle_version is not a semantic version")
    up = manifest.get("upstream")
    if isinstance(up, dict):
        for comp in UPSTREAM_COMPONENTS:
            item = up.get(comp)
            if not (isinstance(item, dict) and all(isinstance(item.get(k), str) and item[k]
                                                   for k in ("version", "repo", "commit"))):
                problems.append(f"upstream component {comp} lacks version, repo or commit")
    artifacts = manifest.get("artifacts")
    entries: List[Tuple[str, str]] = []
    listed = set()
    files: Dict[str, bytes] = {}
    if isinstance(artifacts, list):
        for a in artifacts:
            if not (isinstance(a, dict) and isinstance(a.get("path"), str)
                    and isinstance(a.get("sha256"), str) and _is_count(a.get("bytes"))
                    and isinstance(a.get("role"), str)):
                problems.append(f"malformed artifact entry: {a!r}")
                continue
            path = a["path"]
            try:
                safe_relative(path, "artifact")
            except InputError as exc:
                problems.append(str(exc))
                continue
            if path in listed:
                problems.append(f"artifact listed twice: {path}")
            listed.add(path)
            entries.append((a["sha256"], path))
            if path in files:
                data = files[path]
            else:
                data, _, message = read_bundle_file(directory, path)
                if data is None:
                    problems.append(message)
                    continue
                files[path] = data
            if len(data) != a["bytes"]:
                problems.append(f"size mismatch: {path}: manifest {a['bytes']}, actual {len(data)}")
            actual = sha256_hex(data)
            if actual != a["sha256"]:
                problems.append(f"sha256 mismatch: {path}: manifest {a['sha256']}, actual {actual}")
        paths = [a["path"] for a in artifacts if isinstance(a, dict) and isinstance(a.get("path"), str)]
        if paths != sorted(paths):
            problems.append("artifacts are not sorted by path")
        folded: Dict[str, str] = {}
        for path in paths:
            other = folded.setdefault(path.casefold(), path)
            if other != path:
                problems.append(f"artifact paths equal after case folding: {other}, {path}")
        recomputed = sha256_hex(sums_text(entries).encode("utf-8"))
        if manifest.get("bundle_sha256") != recomputed:
            problems.append(
                f"bundle_sha256 mismatch: manifest {manifest.get('bundle_sha256')}, recomputed {recomputed}"
            )
        expected_sums = sums_text(entries + [(sha256_hex(raw_manifest), "manifest.json")])
        actual_sums, kind, message = read_bundle_file(directory, "SHA256SUMS")
        if actual_sums is None:
            reason = "No such file or directory" if kind == "missing" else message
            problems.append(f"SHA256SUMS cannot be read: {reason}")
        elif actual_sums != expected_sums.encode("utf-8"):
            problems.append("SHA256SUMS does not match the manifest and the files")
    else:
        problems.append("manifest artifacts is not a list")
    _verify_shape(manifest, problems)
    _verify_facts(files, manifest, problems)
    _verify_content(manifest, problems)
    _verify_tree(directory, listed, problems)
    return problems, manifest, raw_manifest


# --------------------------------------------------------------------------------------
# command line


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="Export or verify the public offline bundle.")
    p.add_argument("--out", type=Path, help="output directory (new or empty)")
    p.add_argument("--data-root", type=Path, help="directory that holds the pinned inputs")
    p.add_argument("--spec", type=Path, default=DEFAULT_SPEC, help="bundle spec (default: tracked)")
    p.add_argument("--sources", type=Path, default=DEFAULT_SOURCES,
                   help="catalogue source list (default: tracked catalogue_sources.yaml)")
    p.add_argument("--provenance", type=Path, default=DEFAULT_PROVENANCE,
                   help="ontology PROVENANCE.json (default: tracked)")
    p.add_argument("--license-file", type=Path, default=DEFAULT_LICENSE, help="licence text to ship")
    p.add_argument("--archive", type=Path, help="also write a reproducible .tar of the bundle")
    p.add_argument("--verify", type=Path, metavar="DIR", help="verify an exported bundle")
    p.add_argument("--record", type=Path, metavar="FILE",
                   help="with --verify: manifest.json must equal this reference record byte for byte")
    p.add_argument("--manifest-sha256", metavar="HEX",
                   help="with --verify: the sha256 of manifest.json must equal this value")
    p.add_argument("--entries-record", type=Path, default=DEFAULT_ENTRIES_RECORD,
                   help="record of the entries file (default: tracked kafka_sre_rag/kb_entries.json)")
    p.add_argument("--fact-sources", type=Path, default=DEFAULT_FACT_SOURCES,
                   help="source list for the frames (default: tracked sources.yaml)")
    p.add_argument("--frozen", type=Path, default=DEFAULT_FROZEN,
                   help="frozen pins of the source commits (default: tracked kafka_sre_rag/frozen.json)")
    p.add_argument("--collectors", type=Path, default=DEFAULT_COLLECTORS,
                   help="ontology collectors.yaml (default: tracked)")
    p.add_argument("--rules", type=Path, default=DEFAULT_RULES,
                   help="collector rule table (default: tracked configs/public_bundle/collector_rules.yaml)")
    p.add_argument("--frame-schema", type=Path, default=DEFAULT_FRAME_SCHEMA,
                   help="frame schema to ship (default: tracked configs/public_bundle/fact-frame.schema.json)")
    return p


def _run_verify(args: argparse.Namespace) -> int:
    if not args.verify.is_dir():
        print(f"error: {args.verify}: not a directory", file=sys.stderr)
        return 2
    pin = args.manifest_sha256.lower() if args.manifest_sha256 is not None else None
    if pin is not None and SHA256_RE.match(pin) is None:
        print("error: --manifest-sha256 must be 64 hex characters", file=sys.stderr)
        return 2
    # manifest.json is read once, inside verify_bundle, after its checks; it is never read again.
    try:
        problems, manifest, manifest_bytes = verify_bundle(args.verify)
    except Exception as exc:  # last line of defence only: no message text, it could hold a path
        print(f"PROBLEM internal error while verifying: {type(exc).__name__}")
        print("FAIL bundle_version=None bundle_sha256=None manifest_sha256=unavailable")
        return 1
    manifest_sha = sha256_hex(manifest_bytes) if manifest_bytes is not None else None
    if args.record is not None:
        if manifest_bytes is None:
            problems.append("the comparison with the reference record is not possible: "
                            "manifest.json was not accepted")
        else:
            try:
                record_bytes = args.record.read_bytes()
            except OSError as exc:
                print(f"error: cannot read the record {args.record}: {exc.strerror or 'I/O error'}",
                      file=sys.stderr)
                return 2
            if manifest_bytes != record_bytes:
                problems.append(f"manifest.json differs from the reference record {args.record.name}")
    if pin is not None:
        if manifest_sha is None:
            problems.append("the comparison with --manifest-sha256 is not possible: "
                            "manifest.json was not accepted")
        elif manifest_sha != pin:
            problems.append(f"manifest_sha256 differs from the pin: expected {pin}, actual {manifest_sha}")
    for line in problems:
        print(f"PROBLEM {line}")
    status = "FAIL" if problems else "PASS"
    print(f"{status} bundle_version={manifest.get('bundle_version')} "
          f"bundle_sha256={manifest.get('bundle_sha256')} "
          f"manifest_sha256={manifest_sha if manifest_sha is not None else 'unavailable'}")
    return 1 if problems else 0


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = build_parser()
    try:
        args = parser.parse_args(argv)
    except SystemExit as exc:
        return 2 if exc.code else 0
    if args.verify is not None:
        return _run_verify(args)
    if args.record is not None:
        print("error: --record is only valid with --verify", file=sys.stderr)
        return 2
    if args.manifest_sha256 is not None:
        print("error: --manifest-sha256 is only valid with --verify", file=sys.stderr)
        return 2
    if args.out is None or args.data_root is None:
        print("error: --out and --data-root are required to export", file=sys.stderr)
        return 2
    try:
        facts_inputs = FactsInputs(args.entries_record, args.fact_sources, args.frozen,
                                   args.collectors, args.rules, args.frame_schema)
        manifest = export(args.out, args.data_root, args.spec, args.sources, args.provenance,
                          args.license_file, args.archive, facts_inputs)
    except InputError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    except ScanError as exc:
        print("public scan failed:", file=sys.stderr)
        print(str(exc), file=sys.stderr)
        return 1
    except OSError as exc:
        print(f"error: {exc.strerror or 'I/O error'}", file=sys.stderr)
        return 2
    total = sum(a["bytes"] for a in manifest["artifacts"])
    print(f"exported {manifest['name']} {manifest['bundle_version']}: "
          f"{len(manifest['artifacts']) + 2} files, {total} artifact bytes, "
          f"bundle_sha256={manifest['bundle_sha256']} "
          f"manifest_sha256={sha256_hex(canonical_json(manifest))}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
