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
from installer.core import (HERE, OPTIONAL_NULL, catalogue_hash, find_nulls,  # noqa: E402
                            parse_sha256sums, sha256_file)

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


def generate(template, configs, frozen, index_dir, dataset_revision, reranker_snapshot, catalogues_dir,
             runtime_tag, entries_index, entries_record, entries_revision, omlx_build=None, config="RE"):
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
    ap.add_argument("--out", required=True)
    a = ap.parse_args(argv)
    load = lambda p: json.loads(Path(p).read_text(encoding="utf-8"))
    try:
        m = generate(load(a.template), load(a.configs), load(a.frozen), a.index_dir, a.dataset_revision,
                     a.reranker_snapshot, a.catalogues, a.runtime_tag, a.entries_index, a.entries_record, a.entries_revision, a.omlx_build, a.config)
    except ManifestError as e:
        print(f"error: {e}", file=sys.stderr)
        return 2
    Path(a.out).write_text(json.dumps(m, indent=1, sort_keys=False) + "\n", encoding="utf-8")
    print(f"wrote {a.out.split('/')[-1]}: index {m['index']['sha256'][:12]}, {len(m['reranker']['files'])} reranker files, "
          f"catalogues {m['catalogues']['hash'][:12]}, {len(m['model']['files'])} model files, "
          f"{m['entries']['entries']} entries {m['entries']['sha256'][:8]}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
