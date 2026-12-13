#!/usr/bin/env python3
"""Generate installer/manifest_v4.0.1.json from the release's own records, so that no hash is typed by hand.

Inputs (all paths are arguments; nothing is read from the home directory and no path is written out):
  --config    RE (default)                          (the release configuration: lookup cards and fact entries)
  --entries-index work/m7/kb/entries_index.jsonl and --entries-record kafka_sre_rag/kb_entries.json
  --entries-revision  the full 40-character commit of the public entries dataset (the template names the repository)
  --configs   eval/m7/release_test/configs.json     (the chosen config: model repo, commit, file hashes, the ask command)
  --frozen    kafka_sre_rag/frozen.json             (index hash and chunk count, reranker revision)
  --index-dir the uploaded dataset folder           (chunks.jsonl and SHA256SUMS)
  --dataset-revision  the commit of the dataset on Hugging Face (the one the folder was uploaded as)
  --reranker-snapshot <hf cache>/models--BAAI--bge-reranker-v2-m3/snapshots/<revision>
  --catalogues work/m4/catalogues                   (CATALOGUES.json; the hash is recomputed and compared)
  --runtime-tag v4.0.1
  --omlx-build  optional text (the oMLX build in use); the one value allowed to stay null

Installer B additions (item 3 of runs/m7/reports/b42_installer_b_plan.md); all optional. Without --runtime-commit the output is the
form of v4.0.1 byte for byte (installer/manifest_v4.0.1.json regenerates from the same inputs):
  --runtime-commit   the 40-character commit that the runtime files are shipped at (an input: a committed file cannot name its own
                     commit, and HEAD moves with every commit). Adds the `runtime` block: that commit, the sha256 of the files that
                     configs.json RE pins (`runtime_files_sha256`) as they are in --runtime-root, and, for each file that differs
                     from RE's pin, the byte check's result line and commits (read from --bytecheck-record, never typed)
  --runtime-root     the tree whose files are hashed (default: this repository)
  --bytecheck-record the JSON that `scripts/m7_v4_bytecheck.py check --record-out` wrote: result line, measured commit, checked
                     commit and the sha256 of the pinned files it checked; it must say TOTAL PASS, name --runtime-commit as the
                     checked commit and agree with the shipped hashes
  --release-name     the release's name (a placeholder until decision D9; a placeholder is never releasable)
  --lock FILE        a hash lock (requirements.lock) with --python-versions 3.12,3.13: fills the `dependencies` block from it.
                     No lock: the block says "lock: none". Nothing in it is invented.
  --check FILE       instead of --out: regenerate in memory and compare byte for byte with the committed FILE; exit 2 on any
                     difference. Inputs that no record holds (revisions, the tag, the commit) are the arguments above.
  --release-build    refuse (exit 2, nothing written; with --check also when the bytes are equal) while the release is not
                     releasable: a placeholder name, no runtime block, or "lock: none"

Every cross-check that fails stops the generator with a message and writes nothing.
Usage: .venv/bin/python installer/manifest.py --configs ... --out installer/manifest_v4.0.1.json
"""
import argparse
import hashlib
import json
import re
import shlex
import subprocess
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from installer.core import (HERE, OPTIONAL_NULL, ROOT, catalogue_hash, find_nulls,  # noqa: E402
                            parse_sha256sums, sha256_file)

RELEASE_PLACEHOLDER = "UNNAMED-awaiting-D9"      # the release name is the Owner's decision D9; --release-build refuses it
# A SemVer 2.0 version after "v", with an optional prerelease suffix (v5.0.0, v5.0.0-preview.3, v5.0.0-rc.1).
# No build metadata: the name becomes the file name installer/manifest_<release>.json, and a "+" must not reach it.
# ASCII digits only. Always used with fullmatch.
_SEMVER_NUM = r"(?:0|[1-9][0-9]*)"
_SEMVER_PRE = r"(?:0|[1-9][0-9]*|[0-9]*[A-Za-z-][0-9A-Za-z-]*)"
RELEASE_NAME_RE = re.compile(r"v%s\.%s\.%s(?:-%s(?:\.%s)*)?" % (_SEMVER_NUM, _SEMVER_NUM, _SEMVER_NUM, _SEMVER_PRE, _SEMVER_PRE))
PIP_FLAGS = ["--isolated", "--require-hashes", "--only-binary", ":all:"]   # the plan's pip command line (item 4), not a pin
HEX40 = re.compile(r"[0-9a-f]{40}")
OFFLINE_ENV = {"HF_HUB_OFFLINE": "1", "TRANSFORMERS_OFFLINE": "1"}
# file names of the model folder that configs.json R hashes under a name of its own
MODEL_NAMED = {"sha256_weight_index": "model.safetensors.index.json", "sha256_config_json": "config.json",
               "sha256_generation_config_json": "generation_config.json"}

# Schema 2 (M9). The four shard hashes are freeze 1.1's DWQ-4 table. The model id is ruling C3.
M9_MODEL_ID = "kafka-sre-gemma4-31b-mlx-4bit"
M9_MODEL_REPO = "aywengo/kafka-sre-gemma4-31b-mlx-4bit"
M9_WEIGHTS_COMMIT = "1faea8c9ef93e193a0704bb13c7438e6c9af8458"
DWQ4_SHARDS = {
    "model-00001-of-00004.safetensors": "e0be348a1983de6a19c344d3c5c0421f59c85cb5de24163e8fc091983985d841",
    "model-00002-of-00004.safetensors": "e41c436a1fbf32bf10cd280f0f5687026bc63766493b93a9a0ecb6dcf45606f1",
    "model-00003-of-00004.safetensors": "c358c782007fb78250fda8b0eaac9f917a30b58e669659905c40d31560d3b935",
    "model-00004-of-00004.safetensors": "b5a46bf8c21bee64706bfd384c70c2176db8041d83da578e41045cbe5a67a058",
}
RUNTIME_EXTRA = ("scripts/retrieve.py", "scripts/build_m9_index.py")


class ManifestError(Exception):
    pass


def need(cond, text):
    if not cond:
        raise ManifestError(text)


def launch_argv(ask_command):
    """R's ask command with `chat` in place of `ask`, without --json and without the question."""
    toks = shlex.split(ask_command)
    need("ask" in toks, "the ask command has no `ask`")
    after = toks[toks.index("ask") + 1:]
    need(len(after) >= 2 and "--json" in after, "unexpected ask command shape (no --json and question)")
    after = [t for t in after if t != "--json"][:-1]            # the last token is the question
    flags = {}
    for i, t in enumerate(after):
        if t == "--extra-body":
            flags["extra_body"] = json.loads(after[i + 1])
    return after, flags


def parse_lock(text):
    """[(name, version, [hashes])] of a hash lock: `name==version \\` lines with `--hash=sha256:<64 hex>` pieces. Comments and
    blank lines are ignored; any other piece (an index line, an option, an unpinned or unhashed requirement) is refused."""
    out, logical = [], ""
    for raw in text.splitlines():
        line = "" if raw.lstrip().startswith("#") else raw.split(" #", 1)[0]
        if line.rstrip().endswith("\\"):
            logical += " " + line.rstrip()[:-1]
            continue
        toks = (logical + " " + line).split()
        logical = ""
        if not toks:
            continue
        m = re.fullmatch(r"([A-Za-z0-9][A-Za-z0-9._-]*)==([A-Za-z0-9][A-Za-z0-9._+!-]*)", toks[0])
        need(m, f"lock: {toks[0]!r} is not a `name==version` requirement")
        hashes = []
        for t in toks[1:]:
            h = re.fullmatch(r"--hash=sha256:([0-9a-f]{64})", t)
            need(h, f"lock: {m.group(1)}: {t!r} is not a --hash=sha256:<64 hex> piece")
            hashes.append(h.group(1))
        need(hashes, f"lock: {m.group(1)}=={m.group(2)} has no hash")
        out.append((m.group(1), m.group(2), hashes))
    need(not logical.strip(), "lock: the file ends inside a continued line")
    return out


def dependencies_block(lock=None, python_versions=None):
    """No lock: {"lock": "none"} (a release build refuses it). A lock: its name, sha256, package count, the Python versions and the
    pip flags; every value is read from the file or given, none is made up."""
    if lock is None:
        need(not python_versions, "--python-versions without --lock")
        return {"lock": "none"}
    path = Path(lock)
    need(path.is_file(), f"the lock file {path.name} does not exist")
    pk = parse_lock(path.read_text(encoding="utf-8"))
    need(pk, f"the lock file {path.name} holds no package")
    need(len({n.lower().replace("_", "-") for n, _, _ in pk}) == len(pk), "lock: a package is listed twice")
    need(python_versions and all(re.fullmatch(r"\d+\.\d+", v) for v in python_versions),
         "--python-versions is needed with --lock (for example 3.12,3.13)")
    return {"lock": path.name, "lock_sha256": sha256_file(path), "packages": len(pk),
            "python": list(python_versions), "pip_flags": list(PIP_FLAGS)}


def check_bytecheck_record(rec, commit):
    need(isinstance(rec, dict) and all(k in rec for k in ("result", "old_commit", "new_commit", "files")),
         "the byte check record needs result, old_commit, new_commit and files")
    need(str(rec["result"]).startswith("TOTAL PASS:"), f"the byte check did not pass: {rec['result']!r}")
    need(HEX40.fullmatch(str(rec["old_commit"])) and HEX40.fullmatch(str(rec["new_commit"])),
         "the byte check record needs full 40-character commits")
    need(rec["new_commit"] == commit,
         f"the byte check ran on {rec['new_commit'][:12]}, the runtime commit is {commit[:12]}; run it on the shipped commit")
    return rec


def runtime_block(root, pins, commit, bytecheck, tag):
    """The runtime block: commit, the sha256 of every pinned file as it is in root, and the files that differ from RE's pin with
    the byte check that holds them. Refuses a differing file that no passing record covers (same commit, same hash)."""
    need(HEX40.fullmatch(commit or ""), "--runtime-commit must be a full 40-character commit (lower-case hex)")
    root, files = Path(root), {}
    for rel in sorted(pins):
        need((root / rel).is_file(), f"the pinned file {rel} is not in {root.name}")
        files[rel] = sha256_file(root / rel)
    diff = {}
    for rel, got in files.items():
        if got == pins[rel]:
            continue
        need(bytecheck is not None, f"{rel} differs from RE's pin and no --bytecheck-record covers it")
        rec = check_bytecheck_record(bytecheck, commit)
        need(rec["files"].get(rel) == got,
             f"{rel}: the byte check saw {str(rec['files'].get(rel))[:12]}, the shipped file is {got[:12]}")
        diff[rel] = {"re_pin": pins[rel], "shipped": got, "bytecheck": rec["result"],
                     "measured_commit": rec["old_commit"], "checked_commit": rec["new_commit"]}
    return {"tag": tag, "commit": commit, "files": files, "differs_from_re_pin": diff}


def verify_runtime(m, root, pins):
    """Cross-check of a manifest's runtime block against the files in root and RE's pins. Returns a list of problems."""
    bad, rt, root = [], m.get("runtime") or {}, Path(root)
    if "files" not in rt:
        return ["the manifest has no runtime block"]
    if sorted(rt["files"]) != sorted(pins):
        bad.append("the runtime block does not list exactly the files that RE pins")
    for rel, h in rt["files"].items():
        p = root / rel
        if not p.is_file():
            bad.append(f"{rel}: not in the tree")
        elif sha256_file(p) != h:
            bad.append(f"{rel}: the manifest says {h[:12]}, the file is {sha256_file(p)[:12]}")
    want = {r for r, h in rt["files"].items() if h != pins.get(r)}
    if set(rt["differs_from_re_pin"]) != want:
        bad.append("differs_from_re_pin does not name exactly the files that differ from RE's pin")
    for rel, d in rt["differs_from_re_pin"].items():
        if d.get("re_pin") != pins.get(rel) or d.get("shipped") != rt["files"].get(rel):
            bad.append(f"{rel}: the recorded pin or shipped hash is not the real one")
        if not str(d.get("bytecheck", "")).startswith("TOTAL PASS:") or d.get("checked_commit") != rt.get("commit"):
            bad.append(f"{rel}: no passing byte check at the runtime commit")
    return bad


def release_problems(m):
    """Why this manifest is not a release (empty: it can be one). Separate from whether its bytes are right."""
    bad = []
    if m.get("release") == RELEASE_PLACEHOLDER or not RELEASE_NAME_RE.fullmatch(str(m.get("release"))):
        bad.append(f"the release name is {m.get('release')!r}, a placeholder (decision D9)")
    if "commit" not in (m.get("runtime") or {}):
        bad.append("no runtime block (no --runtime-commit)")
    if (m.get("dependencies") or {}).get("lock", "none") == "none":
        bad.append("lock: none (no requirements.lock; a release build needs the hash lock)")
    return bad


def render(m):
    return json.dumps(m, indent=1, sort_keys=False) + "\n"


def first_difference(a, b):
    """(byte offset, line number) of the first difference of two byte strings; None when they are equal."""
    if a == b:
        return None
    n = next((i for i, (x, y) in enumerate(zip(a, b)) if x != y), min(len(a), len(b)))
    return n, a[:n].count(b"\n") + 1


def generate(template, configs, frozen, index_dir, dataset_revision, reranker_snapshot, catalogues_dir,
             runtime_tag, entries_index, entries_record, entries_revision, omlx_build=None, config="RE",
             runtime_root=None, runtime_commit=None, bytecheck=None, lock=None, python_versions=None, release_name=None):
    R, m = configs[config], json.loads(json.dumps(template))
    m["config"] = config
    index_dir, snap, cat = Path(index_dir), Path(reranker_snapshot), Path(catalogues_dir)

    # index
    chunks = index_dir / m["index"]["file"]
    need(chunks.is_file() and (index_dir / "SHA256SUMS").is_file(), "the index folder needs chunks.jsonl and SHA256SUMS")
    sums = parse_sha256sums((index_dir / "SHA256SUMS").read_text(encoding="utf-8"))
    got = sha256_file(chunks)
    for what, val in (("frozen.json", frozen["index"]["sha256"]), (f"configs.json {config}", R["index"]["sha256"]),
                      ("SHA256SUMS", sums.get(m["index"]["file"]))):
        need(val == got, f"chunks.jsonl has sha256 {got}, {what} says {val}")
    need(len(dataset_revision) == 40, "the dataset revision must be a full 40-character commit")
    m["index"].update(revision=dataset_revision, sha256=got, chunks=frozen["index"]["chunks"], sha256sums=sums)

    # fact entries (W43): the index file, its tracked record, and configs.json's own pins must all agree
    E, ep, er = R["entries"], Path(entries_index), Path(entries_record)
    need(E.get("on") is True, f"configs.json {config} does not switch the entries on")
    need(ep.is_file() and er.is_file(), "the entries index and its record must both exist")
    rec = json.loads(er.read_text(encoding="utf-8"))
    egot, rgot = sha256_file(ep), sha256_file(er)
    with ep.open("rb") as fh:
        count = sum(1 for line in fh if line.strip())
    for what, val in (("the record", rec["sha256"]), (f"configs.json {config}", E["sha256"])):
        need(val == egot, f"the entries index has sha256 {egot}, {what} says {val}")
    need(rgot == E["record_sha256"], f"the entries record has sha256 {rgot}, configs.json {config} says {E['record_sha256']}")
    need(count == rec["entries"] == E["entries"], f"entries: file {count}, record {rec['entries']}, configs.json {E['entries']}")
    need(rec["file"] == E["index"] == m["entries"]["file"], "the entries file name differs between record, configs.json and template")
    need(re.fullmatch(r"[0-9a-f]{40}", entries_revision or ""),
         "the entries revision must be a full 40-character commit (lower-case hex)")
    m["entries"].update(sha256=egot, entries=count, record_sha256=rgot)
    m["entries"]["source"]["revision"] = entries_revision

    # reranker
    rr = frozen["retrieval"]["reranker"]
    need(R["reranker"]["revision"] == rr["revision"] and R["reranker"]["model"] == rr["model"],
         "frozen.json and configs.json R disagree on the reranker")
    need(snap.name == rr["revision"], f"the snapshot folder is {snap.name}, the frozen revision is {rr['revision']}")
    files = {p.relative_to(snap).as_posix(): sha256_file(p) for p in sorted(snap.rglob("*")) if p.is_file()}
    need(files, "the reranker snapshot folder holds no files")
    m["reranker"].update(repo=rr["model"], revision=rr["revision"], files=files)

    # catalogues
    rec = json.loads((cat / "CATALOGUES.json").read_text(encoding="utf-8"))["catalogue_hash"]
    again = catalogue_hash(cat)
    want = R["lookup_cards"]["catalogue_recorded_sha256"]
    need(rec == again == want, f"catalogue hash: CATALOGUES.json {rec}, recomputed {again}, configs.json R {want}")
    m["catalogues"].update(hash=again, files=json.loads((cat / "CATALOGUES.json").read_text())["files"])

    # model
    mod = R["model"]
    files = dict(mod["sha256_weights"])
    for key, name in MODEL_NAMED.items():
        files[name] = mod[key]
    files.update(mod["sha256_tokenizer_files"])
    files.update(mod["sha256_other_files"])
    m["model"].update(repo=mod["hf_repo"], revision=mod["hf_repo_revision"], omlx_model_id=mod["oMLX_model_id"],
                      files=dict(sorted(files.items())))

    # launcher: the config's flags with chat in place of ask
    argv, _ = launch_argv(R["ask_command"])
    need("--lookup-cards" in argv and "--kb-entries" in argv and mod["oMLX_model_id"] in argv,
         f"{config}'s ask command lost its flags")
    m["launch"].update(env=dict(OFFLINE_ENV), argv=argv)
    m["runtime"]["tag"] = runtime_tag
    m["omlx_build"] = omlx_build
    if runtime_commit is not None:                       # installer B: the runtime and dependencies blocks
        need(release_name, "--release-name is needed with --runtime-commit (a placeholder is allowed until D9)")
        m["release"] = release_name
        m["runtime"] = runtime_block(runtime_root or ROOT, R["runtime_files_sha256"], runtime_commit, bytecheck, runtime_tag)
        m["dependencies"] = dependencies_block(lock, python_versions)
    else:
        need(lock is None and python_versions is None and bytecheck is None and release_name is None,
             "--lock, --python-versions, --bytecheck-record and --release-name need --runtime-commit")
    nulls = [p for p in find_nulls(m) if p not in OPTIONAL_NULL]
    need(not nulls, "values left unfilled: " + ", ".join(nulls))
    return m


def _sha256_bytes(data):
    return hashlib.sha256(data).hexdigest()


def _lines(raw):
    if b"\r" in raw:
        raise ManifestError("the M9 index must use newline line endings")
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError:
        raise ManifestError("the M9 index is not UTF-8")
    if text.endswith("\n"):
        return text[:-1].split("\n"), True
    return text.split("\n"), False


def _argv_has(argv, flag, value):
    return any(argv[i] == flag and i + 1 < len(argv) and argv[i + 1] == value for i in range(len(argv)))


def _plain_rel(rel):
    """A non-empty relative path: no absolute path, no '..', no backslash and no NUL."""
    return isinstance(rel, str) and bool(rel) and "\\" not in rel and "\x00" not in rel \
        and not Path(rel).is_absolute() and ".." not in Path(rel).parts


def _header_suffix(header):
    """The exact text scripts/build_m9_index.py inserts before a row's final '}'."""
    return ', "header": ' + json.dumps(header, ensure_ascii=False, separators=(", ", ": "), sort_keys=True)


def _git(repo, args):
    r = subprocess.run(["git", "-C", str(repo), "--no-pager", *args], capture_output=True)
    return r.returncode, r.stdout


def _runtime_paths(repo, commit):
    code, out = _git(repo, ["ls-tree", "-r", "--name-only", commit])
    need(code == 0, "git ls-tree failed; the runtime commit must be a commit in the repository")
    names = []
    for line in out.decode("utf-8", "replace").splitlines():
        if line.startswith("kafka_sre_rag/") or line in RUNTIME_EXTRA:
            names.append(line)
    need(names, "the commit has no tracked files under kafka_sre_rag/")
    return sorted(set(names))


def _check_m9_index(label, v3_raw, m9_raw, pin_raw):
    """Refusals 1 and 2: the derived index is not the v3 file, agrees with the label and the pin, and round-trips."""
    m9_sha, v3_sha = _sha256_bytes(m9_raw), _sha256_bytes(v3_raw)
    need(m9_sha != v3_sha, "the M9 index's sha256 equals the v3 file's")
    need(m9_sha == label["index"]["sha256"], "the M9 index's sha256 differs from the label record")
    pin_sha = _sha256_bytes(pin_raw)
    need(pin_sha == label["index"]["pin_file"]["sha256"], "the M9 index's pin file differs from the label record")
    try:
        pin = json.loads(pin_raw.decode("utf-8"))
    except (UnicodeDecodeError, ValueError):
        raise ManifestError("the M9 index's sha256 differs from the pin file")
    need(isinstance(pin, dict) and pin.get("output_sha256") == m9_sha, "the M9 index's sha256 differs from the pin file")
    need(pin.get("input_sha256") == v3_sha, "the M9 index's sha256 differs from the pin file")
    need(pin.get("header_format") == label["index"]["header_format"], "the M9 index's sha256 differs from the pin file")
    need(pin.get("round_trip") is True, "the round trip fails")
    m9_lines, m9_nl = _lines(m9_raw)
    v3_lines, v3_nl = _lines(v3_raw)
    need(len(m9_lines) == label["index"]["chunks"] == pin.get("rows"), "the M9 index's sha256 differs from the label record")
    need(len(m9_lines) == len(v3_lines) and m9_nl == v3_nl, "the round trip fails")
    stripped = []
    for n, (ml, vl) in enumerate(zip(m9_lines, v3_lines), 1):
        try:
            row = json.loads(ml)
        except ValueError:
            raise ManifestError("a row of the M9 index lacks header")
        header = row.get("header") if isinstance(row, dict) else None
        if not isinstance(header, str) or not header:
            raise ManifestError("a row of the M9 index lacks header")
        pos = ml.rfind("}")
        suffix = _header_suffix(header)
        if pos < len(suffix) or ml[pos - len(suffix):pos] != suffix:
            raise ManifestError("the round trip fails")
        one = ml[:pos - len(suffix)] + ml[pos:]
        if one != vl:
            raise ManifestError("the round trip fails")
        stripped.append(one)
    text = "\n".join(stripped) + ("\n" if m9_nl else "")
    need(text.encode("utf-8") == v3_raw, "the round trip fails")
    return m9_sha, pin_sha, len(m9_lines)


def _check_frames(label, frames_dir, frames_off, frames_repo, frames_revision):
    """Refusal 3. Returns the frames block. Frames off fetches nothing."""
    fr = (label.get("kb") or {}).get("frames")
    enabled = fr.get("enabled") if isinstance(fr, dict) else None
    if not isinstance(enabled, bool) or bool(frames_off) == bool(frames_dir):
        raise ManifestError("the frames are neither on nor off")
    if frames_off:
        if enabled is not False:
            raise ManifestError("the frames are neither on nor off")
        reason = fr.get("reason")
        if not isinstance(reason, str) or reason.strip() == "":
            raise ManifestError("label kb.frames.reason is missing")
        return {"enabled": False, "reason": reason}
    if enabled is not True:
        raise ManifestError("the frames are neither on nor off")
    for key in ("file_sha256", "count", "record_sha256", "rules_version", "schema_sha256"):
        if fr.get(key) is None:
            raise ManifestError("label kb.frames.%s is null" % key)
    folder = Path(frames_dir)
    try:
        rec_raw = (folder / "RECORD.json").read_bytes()
        rec = json.loads(rec_raw.decode("utf-8"))
    except (OSError, ValueError, TypeError):
        raise ManifestError("the frames sha256 differs from the record")
    if not isinstance(rec, dict) or not _plain_rel(rec.get("file")):
        raise ManifestError("the frames file is not a plain relative path")
    try:
        data = (folder / rec["file"]).read_bytes()
    except (OSError, ValueError, TypeError):
        raise ManifestError("the frames sha256 differs from the record")
    got = _sha256_bytes(data)
    if got != rec.get("sha256"):
        raise ManifestError("the frames sha256 differs from the record")
    count = sum(1 for line in data.splitlines() if line.strip())
    if count != rec.get("frames"):
        raise ManifestError("the frames count differs from the record")
    rec_sha = _sha256_bytes(rec_raw)
    if fr["record_sha256"] != rec_sha:
        raise ManifestError("RECORD.json's sha256 differs from the label record")
    if rec.get("rules_version") != fr["rules_version"]:
        raise ManifestError("rules_version differs from the label record")
    if rec.get("frame_schema_sha256") != fr["schema_sha256"]:
        raise ManifestError("frame_schema_sha256 differs from the label record")
    if fr["file_sha256"] != got:
        raise ManifestError("file_sha256 differs from the label record")
    if fr["count"] != count:
        raise ManifestError("count differs from the label record")
    need(HEX40.fullmatch(frames_revision or "") and frames_repo, "the frames source revision must be a full 40-character commit")
    return {"enabled": True, "install_to": "work/m9/frames", "file": rec["file"], "sha256": got, "count": count,
            "record": "RECORD.json", "record_sha256": rec_sha,
            "rules_version": fr["rules_version"], "schema_sha256": fr["schema_sha256"],
            "source": {"kind": "hf_dataset", "repo": frames_repo, "repo_type": "dataset",
                       "revision": frames_revision, "folder": "frames"}}


def _runtime_files(repo, runtime_commit, label_commit, bytecheck):
    """Refusal 8. Hashes come from git show at the two commits, not from the working tree."""
    need(HEX40.fullmatch(runtime_commit or "") and HEX40.fullmatch(label_commit or ""),
         "the runtime commit and the label commit must be full 40-character commits")
    at_run = _runtime_paths(repo, runtime_commit)
    at_label = _runtime_paths(repo, label_commit)
    need(at_run == at_label, "a runtime file exists at only one of the two commits and no byte-check record covers it")
    rec = None
    if bytecheck is not None:
        rec = check_bytecheck_record(bytecheck, runtime_commit)
        need(rec["old_commit"] == label_commit, "the byte check record does not name the label commit")
    files, diff = {}, {}
    for rel in at_run:
        code_r, blob_r = _git(repo, ["show", "%s:%s" % (runtime_commit, rel)])
        code_l, blob_l = _git(repo, ["show", "%s:%s" % (label_commit, rel)])
        need(code_r == 0 and code_l == 0, "%s differs from the label commit and no passing byte-check record is given" % rel)
        got, pin = _sha256_bytes(blob_r), _sha256_bytes(blob_l)
        files[rel] = got
        if got == pin:
            continue
        need(rec is not None and rec["files"].get(rel) == got,
             "%s differs from the label commit and no passing byte-check record is given" % rel)
        diff[rel] = {"label_pin": pin, "shipped": got, "bytecheck": rec["result"],
                     "measured_commit": rec["old_commit"], "checked_commit": rec["new_commit"]}
    return files, diff


def generate_m9(template, label, frozen, index_dir, dataset_revision, reranker_snapshot, catalogues_dir,
                entries_index, entries_record, entries_revision, m9_index, m9_pin, frames_dir=None, frames_off=False,
                frames_repo=None, frames_revision=None, model_dir=None, model_revision=None, gate_mode=None,
                gate_retry=None, owner_decision=None, runtime_commit=None, label_commit=None, runtime_tag=None,
                release_name=None, freeze=None, lock=None, python_versions=None, repo=None, bytecheck=None,
                label_path=None, shard_table=None):
    """Schema 2. Refuses with ManifestError (the CLI exits 2 and writes nothing) on each condition in the brief.
    shard_table defaults to freeze 1.1's DWQ-4 hashes; it is not a command-line option."""
    m = json.loads(json.dumps(template))
    m["schema"] = 2
    m["config"] = "M9"
    repo = Path(repo or ROOT)
    index_dir, snap, cat = Path(index_dir), Path(reranker_snapshot), Path(catalogues_dir)

    v3_path = index_dir / m["index"]["file"]
    need(v3_path.is_file() and (index_dir / "SHA256SUMS").is_file(), "the index folder needs chunks.jsonl and SHA256SUMS")
    sums = parse_sha256sums((index_dir / "SHA256SUMS").read_text(encoding="utf-8"))
    v3_raw = v3_path.read_bytes()
    got = _sha256_bytes(v3_raw)
    need(frozen["index"]["sha256"] == got and sums.get(m["index"]["file"]) == got, "chunks.jsonl does not match frozen.json")
    need(HEX40.fullmatch(dataset_revision or ""), "the dataset revision must be a full 40-character commit")
    need(label["index"]["base"]["sha256"] == got, "the v3 file differs from the label record")
    need(frozen["index"]["chunks"] == label["index"]["chunks"], "the M9 index's sha256 differs from the label record")
    m["index"].update(revision=dataset_revision, sha256=got, chunks=label["index"]["chunks"], sha256sums=sums)

    m9_sha, pin_sha, nrows = _check_m9_index(label, v3_raw, Path(m9_index).read_bytes(), Path(m9_pin).read_bytes())
    m["index_m9"].update(sha256=m9_sha, chunks=nrows, header_format=label["index"]["header_format"])
    m["index_m9"]["pin_file"]["sha256"] = pin_sha

    ep, er = Path(entries_index), Path(entries_record)
    need(ep.is_file() and er.is_file(), "the entries index and its record must both exist")
    rec = json.loads(er.read_text(encoding="utf-8"))
    egot, rgot = sha256_file(ep), sha256_file(er)
    with ep.open("rb") as fh:
        ecount = sum(1 for line in fh if line.strip())
    need(rec["sha256"] == egot, "the entries index does not match its record")
    need(ecount == rec["entries"], "the entries count does not match its record")
    need(HEX40.fullmatch(entries_revision or ""), "the entries revision must be a full 40-character commit")
    m["entries"].update(sha256=egot, entries=ecount, record_sha256=rgot)
    m["entries"]["source"]["revision"] = entries_revision

    m["frames"] = _check_frames(label, frames_dir, frames_off, frames_repo, frames_revision)

    prov_path = repo / "kafka_sre_rag" / "ontology" / "PROVENANCE.json"
    need(prov_path.is_file(), "PROVENANCE.json differs from the label record's ontology.provenance_sha256")
    prov_sha = sha256_file(prov_path)
    need(prov_sha == label["ontology"]["provenance_sha256"],
         "PROVENANCE.json differs from the label record's ontology.provenance_sha256")
    prov = json.loads(prov_path.read_text(encoding="utf-8"))
    m["ontology"] = {"dir": "kafka_sre_rag/ontology", "provenance_sha256": prov_sha,
                     "source_commit": prov.get("source_commit"), "files": prov["files"]}

    from kafka_sre_rag.safety_gate import MODES, RETRY_RULES
    need(gate_mode in MODES, "the safety gate mode must be one of %s" % ", ".join(MODES))
    need(gate_retry in RETRY_RULES, "the safety retry rule must be one of %s" % ", ".join(RETRY_RULES))
    lab_mode = label["gate"]["mode"]
    lab_rule = label["gate"]["retry_rule"]
    same = (gate_mode, gate_retry) == (lab_mode, lab_rule)
    if not same:
        need(isinstance(owner_decision, str) and owner_decision.strip() != "",
             "REL differs from the label's gate block and no --owner-decision was given")
    rules_path = repo / "kafka_sre_rag" / "safety_actions.json"
    need(rules_path.is_file(), "safety_actions.json is missing from the repository")
    rules = json.loads(rules_path.read_text(encoding="utf-8"))
    gate = {"mode": gate_mode, "retry_rule": gate_retry, "label": {"mode": lab_mode, "retry_rule": lab_rule},
            "rules_sha256": sha256_file(rules_path), "actions_sha256": rules["actions_sha256"], "equals_label": bool(same)}
    if not same:
        gate["owner_decision"] = owner_decision
    m["safety_gate"] = gate

    ret = label["retrieval"]
    m["retrieval"] = {k: ret[k] for k in ("header_prompt", "header_bm25", "header_rerank", "causal_planner", "hybrid")}
    m["prompts_sha256"] = dict(label["prompts_sha256"])
    m["golden"] = dict(label["golden"])

    rr = frozen["retrieval"]["reranker"]
    need(snap.name == rr["revision"], "the snapshot folder is not the frozen reranker revision")
    rfiles = {p.relative_to(snap).as_posix(): sha256_file(p) for p in sorted(snap.rglob("*")) if p.is_file()}
    need(rfiles, "the reranker snapshot folder holds no files")
    m["reranker"].update(repo=rr["model"], revision=rr["revision"], files=rfiles)

    recorded = json.loads((cat / "CATALOGUES.json").read_text(encoding="utf-8"))
    again = catalogue_hash(cat)
    need(recorded["catalogue_hash"] == again, "the catalogue hash does not match CATALOGUES.json")
    if label.get("catalogue_hash"):
        need(again == label["catalogue_hash"], "the catalogue hash differs from the label record")
    m["catalogues"].update(hash=again, files=recorded["files"])

    argv = (m.get("launch") or {}).get("argv")
    need(isinstance(argv, list) and _argv_has(argv, "--config", "M9"), "the launch argv lacks --config M9")
    need(isinstance(argv, list) and _argv_has(argv, "--model", M9_MODEL_ID), "the launch argv lacks the model id")
    m["launch"]["env"] = dict(OFFLINE_ENV)

    model = Path(model_dir)
    need(model.is_dir(), "the model folder is missing")
    need(HEX40.fullmatch(model_revision or ""), "the model revision must be a full 40-character commit")
    mfiles = {p.relative_to(model).as_posix(): sha256_file(p) for p in sorted(model.rglob("*")) if p.is_file()}
    table = DWQ4_SHARDS if shard_table is None else shard_table
    for name, want in table.items():
        if mfiles.get(name) != want:
            raise ManifestError("model LFS shard %s differs from freeze 1.1's DWQ-4 table" % name)
    m["model"].update(build="DWQ-4", of="dpo_e2", repo=M9_MODEL_REPO, revision=model_revision,
                      weights_commit=M9_WEIGHTS_COMMIT, omlx_model_id=M9_MODEL_ID, files=dict(sorted(mfiles.items())))

    files, diff = _runtime_files(repo, runtime_commit, label_commit, bytecheck)
    need(isinstance(release_name, str) and release_name.strip() and "\n" not in release_name, "the release name is empty")
    need(isinstance(freeze, str) and freeze.strip(), "the freeze version is missing")
    need(runtime_tag, "the runtime tag is missing")
    m["release"] = release_name
    need(label_path is not None, "the label path is missing")
    m["label"] = {"definition": "kafka_sre_rag/label_m9.json",
                  "definition_sha256": sha256_file(label_path), "freeze": freeze}
    m["runtime"] = {"tag": runtime_tag, "commit": runtime_commit, "label_commit": label_commit,
                    "files": files, "differs_from_label_pin": diff}
    m["dependencies"] = dependencies_block(lock, python_versions)
    m["omlx_build"] = None
    nulls = [p for p in find_nulls(m) if p not in OPTIONAL_NULL]
    need(not nulls, "values left unfilled: " + ", ".join(nulls))
    return m


def main_m9(argv):
    """Schema 2. Exit 2 writes nothing."""
    ap = argparse.ArgumentParser(description="Generate a schema-2 M9 manifest from the label record and the built assets.")
    ap.add_argument("--template", default=str(HERE / "manifest_template_m9.json"))
    ap.add_argument("--label", required=True)
    ap.add_argument("--frozen", required=True)
    ap.add_argument("--index-dir", required=True)
    ap.add_argument("--dataset-revision", required=True)
    ap.add_argument("--reranker-snapshot", required=True)
    ap.add_argument("--catalogues", required=True)
    ap.add_argument("--entries-index", required=True)
    ap.add_argument("--entries-record", required=True)
    ap.add_argument("--entries-revision", required=True)
    ap.add_argument("--m9-index", required=True)
    ap.add_argument("--m9-pin", required=True)
    fr = ap.add_mutually_exclusive_group(required=True)
    fr.add_argument("--frames-dir")
    fr.add_argument("--frames-off", action="store_true")
    ap.add_argument("--frames-repo", default=None)
    ap.add_argument("--frames-revision", default=None)
    ap.add_argument("--model-dir", required=True)
    ap.add_argument("--model-revision", required=True)
    ap.add_argument("--gate-mode", required=True)
    ap.add_argument("--gate-retry", required=True)
    ap.add_argument("--owner-decision", default=None)
    ap.add_argument("--runtime-commit", required=True)
    ap.add_argument("--label-commit", required=True)
    ap.add_argument("--runtime-tag", required=True)
    ap.add_argument("--release-name", required=True)
    ap.add_argument("--freeze", required=True)
    ap.add_argument("--lock", required=True)
    ap.add_argument("--python-versions", required=True)
    ap.add_argument("--repo", default=str(ROOT))
    ap.add_argument("--bytecheck-record", default=None)
    ap.add_argument("--release-build", action="store_true",
                    help="refuse while the release is not releasable (a placeholder name, no runtime commit, lock: none)")
    mode = ap.add_mutually_exclusive_group(required=True)
    mode.add_argument("--out")
    mode.add_argument("--check", metavar="FILE")
    a = ap.parse_args(argv)
    load = lambda p: json.loads(Path(p).read_text(encoding="utf-8"))
    try:
        versions = [v.strip() for v in a.python_versions.split(",")]
        m = generate_m9(load(a.template), load(a.label), load(a.frozen), a.index_dir, a.dataset_revision,
                        a.reranker_snapshot, a.catalogues, a.entries_index, a.entries_record, a.entries_revision,
                        a.m9_index, a.m9_pin, frames_dir=a.frames_dir, frames_off=a.frames_off,
                        frames_repo=a.frames_repo, frames_revision=a.frames_revision, model_dir=a.model_dir,
                        model_revision=a.model_revision, gate_mode=a.gate_mode, gate_retry=a.gate_retry,
                        owner_decision=a.owner_decision, runtime_commit=a.runtime_commit, label_commit=a.label_commit,
                        runtime_tag=a.runtime_tag, release_name=a.release_name, freeze=a.freeze, lock=a.lock,
                        python_versions=versions, repo=a.repo,
                        bytecheck=load(a.bytecheck_record) if a.bytecheck_record else None, label_path=a.label)
    except ManifestError as e:
        print("error: %s" % e, file=sys.stderr)
        return 2
    problems = release_problems(m)
    if a.release_build and problems:
        print("error: not a release build: " + "; ".join(problems), file=sys.stderr)
        return 2
    text = render(m)
    if a.check:
        path = Path(a.check)
        if not path.is_file():
            print("error: %s does not exist; nothing to compare" % path.name, file=sys.stderr)
            return 2
        diff = first_difference(path.read_bytes(), text.encode("utf-8"))
        if diff is not None:
            print("error: %s differs from the regenerated manifest (first difference at byte %s, line %s)"
                  % (path.name, diff[0], diff[1]), file=sys.stderr)
            return 2
        print("%s equals the regenerated manifest, byte for byte" % path.name
              + ("" if not problems else "; not releasable: " + "; ".join(problems)))
        return 0
    Path(a.out).write_text(text, encoding="utf-8")
    frames = "off" if m["frames"].get("enabled") is False else "on"
    print("wrote %s: schema 2, config M9, frames %s" % (Path(a.out).name, frames))
    if problems:
        print("note: not releasable: " + "; ".join(problems))
    return 0


def main(argv=None):
    argv = list(sys.argv[1:] if argv is None else argv)
    if any(a == "--label" or a.startswith("--label=") for a in argv):
        return main_m9(argv)
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--template", default=str(HERE / "manifest_template.json"))
    ap.add_argument("--configs", required=True)
    ap.add_argument("--frozen", required=True)
    ap.add_argument("--index-dir", required=True)
    ap.add_argument("--dataset-revision", required=True)
    ap.add_argument("--reranker-snapshot", required=True)
    ap.add_argument("--catalogues", required=True)
    ap.add_argument("--runtime-tag", required=True)
    ap.add_argument("--config", default="RE")
    ap.add_argument("--entries-index", required=True)
    ap.add_argument("--entries-record", required=True)
    ap.add_argument("--entries-revision", required=True)
    ap.add_argument("--omlx-build", default=None)
    ap.add_argument("--runtime-root", default=None)
    ap.add_argument("--runtime-commit", default=None)
    ap.add_argument("--bytecheck-record", default=None)
    ap.add_argument("--release-name", default=None)
    ap.add_argument("--lock", default=None)
    ap.add_argument("--python-versions", default=None, help="comma-separated, for example 3.12,3.13 (with --lock)")
    ap.add_argument("--release-build", action="store_true",
                    help="refuse while the release is not releasable (a placeholder name, no runtime block, lock: none)")
    mode = ap.add_mutually_exclusive_group(required=True)
    mode.add_argument("--out")
    mode.add_argument("--check", metavar="FILE",
                      help="regenerate in memory and compare byte for byte with the committed FILE; exit 2 on any difference")
    a = ap.parse_args(argv)
    load = lambda p: json.loads(Path(p).read_text(encoding="utf-8"))
    try:
        versions = [v.strip() for v in a.python_versions.split(",")] if a.python_versions else None
        m = generate(load(a.template), load(a.configs), load(a.frozen), a.index_dir, a.dataset_revision,
                     a.reranker_snapshot, a.catalogues, a.runtime_tag, a.entries_index, a.entries_record, a.entries_revision, a.omlx_build, a.config,
                     runtime_root=a.runtime_root, runtime_commit=a.runtime_commit,
                     bytecheck=load(a.bytecheck_record) if a.bytecheck_record else None, lock=a.lock,
                     python_versions=versions, release_name=a.release_name)
    except ManifestError as e:
        print(f"error: {e}", file=sys.stderr)
        return 2
    problems = release_problems(m)
    if a.release_build and problems:
        print("error: not a release build: " + "; ".join(problems), file=sys.stderr)
        return 2
    text = render(m)
    if a.check:
        path = Path(a.check)
        if not path.is_file():
            print(f"error: {path.name} does not exist; nothing to compare", file=sys.stderr)
            return 2
        diff = first_difference(path.read_bytes(), text.encode("utf-8"))
        if diff is not None:
            print(f"error: {path.name} differs from the manifest regenerated from the records (first difference at byte "
                  f"{diff[0]}, line {diff[1]}); regenerate it with --out and review the change", file=sys.stderr)
            return 2
        print(f"{path.name} equals the regenerated manifest, byte for byte"
              + ("" if not problems else "; not releasable: " + "; ".join(problems)))
        return 0
    Path(a.out).write_text(text, encoding="utf-8")
    print(f"wrote {a.out.split('/')[-1]}: index {m['index']['sha256'][:12]}, {len(m['reranker']['files'])} reranker files, "
          f"catalogues {m['catalogues']['hash'][:12]}, {len(m['model']['files'])} model files, "
          f"{m['entries']['entries']} entries {m['entries']['sha256'][:8]}")
    if problems:
        print("note: not releasable: " + "; ".join(problems))
    return 0


if __name__ == "__main__":
    sys.exit(main())
