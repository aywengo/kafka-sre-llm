#!/usr/bin/env python3
"""Generate installer/manifest_v4.0.0.json from the release's own records, so that no hash is typed by hand.

Inputs (all paths are arguments; nothing is read from the home directory and no path is written out):
  --configs   eval/m7/release_test/configs.json     (config R: model repo, commit, file hashes, the ask command)
  --frozen    kafka_sre_rag/frozen.json             (index hash and chunk count, reranker revision)
  --index-dir the uploaded dataset folder           (chunks.jsonl and SHA256SUMS)
  --dataset-revision  the commit of the dataset on Hugging Face (the one the folder was uploaded as)
  --reranker-snapshot <hf cache>/models--BAAI--bge-reranker-v2-m3/snapshots/<revision>
  --catalogues work/m4/catalogues                   (CATALOGUES.json; the hash is recomputed and compared)
  --runtime-tag v4.0.0
  --omlx-build  optional text (the oMLX build in use); the one value allowed to stay null

Every cross-check that fails stops the generator with a message and writes nothing.
Usage: .venv/bin/python installer/manifest.py --configs ... --out installer/manifest_v4.0.0.json
"""
import argparse
import json
import shlex
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from installer.core import (HERE, MANIFEST_NAME, OPTIONAL_NULL, catalogue_hash, find_nulls,  # noqa: E402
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
             runtime_tag, omlx_build=None):
    R, m = configs["R"], json.loads(json.dumps(template))
    index_dir, snap, cat = Path(index_dir), Path(reranker_snapshot), Path(catalogues_dir)

    # index
    chunks = index_dir / m["index"]["file"]
    need(chunks.is_file() and (index_dir / "SHA256SUMS").is_file(), "the index folder needs chunks.jsonl and SHA256SUMS")
    sums = parse_sha256sums((index_dir / "SHA256SUMS").read_text(encoding="utf-8"))
    got = sha256_file(chunks)
    for what, val in (("frozen.json", frozen["index"]["sha256"]), ("configs.json R", R["index"]["sha256"]),
                      ("SHA256SUMS", sums.get(m["index"]["file"]))):
        need(val == got, f"chunks.jsonl has sha256 {got}, {what} says {val}")
    need(len(dataset_revision) == 40, "the dataset revision must be a full 40-character commit")
    m["index"].update(revision=dataset_revision, sha256=got, chunks=frozen["index"]["chunks"], sha256sums=sums)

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

    # launcher: R's flags with chat in place of ask
    argv, _ = launch_argv(R["ask_command"])
    need("--lookup-cards" in argv and mod["oMLX_model_id"] in argv, "R's ask command lost its flags")
    m["launch"].update(env=dict(OFFLINE_ENV), argv=argv)
    m["runtime"]["tag"] = runtime_tag
    m["omlx_build"] = omlx_build
    nulls = [p for p in find_nulls(m) if p not in OPTIONAL_NULL]
    need(not nulls, "values left unfilled: " + ", ".join(nulls))
    return m


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--template", default=str(HERE / MANIFEST_NAME))
    ap.add_argument("--configs", required=True)
    ap.add_argument("--frozen", required=True)
    ap.add_argument("--index-dir", required=True)
    ap.add_argument("--dataset-revision", required=True)
    ap.add_argument("--reranker-snapshot", required=True)
    ap.add_argument("--catalogues", required=True)
    ap.add_argument("--runtime-tag", required=True)
    ap.add_argument("--omlx-build", default=None)
    ap.add_argument("--out", required=True)
    a = ap.parse_args(argv)
    load = lambda p: json.loads(Path(p).read_text(encoding="utf-8"))
    try:
        m = generate(load(a.template), load(a.configs), load(a.frozen), a.index_dir, a.dataset_revision,
                     a.reranker_snapshot, a.catalogues, a.runtime_tag, a.omlx_build)
    except ManifestError as e:
        print(f"error: {e}", file=sys.stderr)
        return 2
    Path(a.out).write_text(json.dumps(m, indent=1, sort_keys=False) + "\n", encoding="utf-8")
    print(f"wrote {a.out.split('/')[-1]}: index {m['index']['sha256'][:12]}, {len(m['reranker']['files'])} reranker files, "
          f"catalogues {m['catalogues']['hash'][:12]}, {len(m['model']['files'])} model files")
    return 0


if __name__ == "__main__":
    sys.exit(main())
