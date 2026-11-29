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
import json
import re
import shlex
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from installer.core import (HERE, OPTIONAL_NULL, ROOT, catalogue_hash, find_nulls,  # noqa: E402
                            parse_sha256sums, sha256_file)

RELEASE_PLACEHOLDER = "UNNAMED-awaiting-D9"      # the release name is the Owner's decision D9; --release-build refuses it
RELEASE_NAME_RE = re.compile(r"v\d+\.\d+\.\d+")
PIP_FLAGS = ["--isolated", "--require-hashes", "--only-binary", ":all:"]   # the plan's pip command line (item 4), not a pin
HEX40 = re.compile(r"[0-9a-f]{40}")
OFFLINE_ENV = {"HF_HUB_OFFLINE": "1", "TRANSFORMERS_OFFLINE": "1"}
# file names of the model folder that configs.json R hashes under a name of its own
MODEL_NAMED = {"sha256_weight_index": "model.safetensors.index.json", "sha256_config_json": "config.json",
               "sha256_generation_config_json": "generation_config.json"}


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


def main(argv=None):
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
