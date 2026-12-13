# The M9 release manifest

`installer/manifest_v5.0.0-preview.3.json` is the manifest a new install reads (release `v5.0.0-preview.3`). It replaced the placeholder `installer/manifest_m9.json`.

Do not edit that file by hand. It was regenerated on the Studio by the command below from the final records, after freeze v7e was signed (the label's freeze is v7c) and before G6's VM run, and committed onto this same branch. The release name, the runtime tag, the runtime commit and `label.freeze` are arguments of that run; the manifest records each of them.

The index folder, the reranker snapshot, the model folder, `work/m9/index/` and the entries index exist only on the Studio. The label file, `frozen.json`, the entries record and `requirements.lock` are in the checkout. Frames stay off: the label pins them off.

```bash
python installer/manifest.py \
  --template installer/manifest_template_m9.json \
  --label kafka_sre_rag/label_m9.json \
  --frozen kafka_sre_rag/frozen.json \
  --index-dir <index-dir> \
  --dataset-revision <dataset-revision> \
  --reranker-snapshot <reranker-snapshot> \
  --catalogues <catalogues-dir> \
  --entries-index <entries-index> \
  --entries-record kafka_sre_rag/kb_entries.json \
  --entries-revision <entries-revision> \
  --m9-index work/m9/index/chunks_m9.jsonl \
  --m9-pin work/m9/index/INDEX_M9.json \
  --frames-off \
  --model-dir <model-dir> \
  --model-revision <model-revision> \
  --gate-mode <gate-mode> \
  --gate-retry <gate-retry> \
  --runtime-commit <runtime-commit> \
  --label-commit <label-commit> \
  --runtime-tag <runtime-tag> \
  --release-name <release-name> \
  --freeze <freeze> \
  --lock requirements.lock \
  --python-versions 3.12,3.13 \
  --release-build \
  --out installer/manifest_<release>.json
```

`<index-dir>` holds `chunks.jsonl` and `SHA256SUMS` for the v3 index. `<reranker-snapshot>` is the snapshot folder whose name is the frozen reranker revision. `<model-dir>` holds exactly the files the Hub serves for the DWQ-4 repository at `--model-revision` (14 files, with no `.cache/` folder). It is not the local export folder, whose card and tokenizer config differ, so that an online install's hash check passes. `<entries-index>` is the fact-entries jsonl. `work/m9/index/chunks_m9.jsonl` and `INDEX_M9.json` are the derived M9 index and its pin. `<catalogues-dir>` holds `CATALOGUES.json`. `<dataset-revision>`, `<entries-revision>` and `<model-revision>` are full 40-character commits. `<gate-mode>` and `<gate-retry>` are the label's gate; if they differ, also pass `--owner-decision`. `<runtime-commit>` and `<label-commit>` are full commits. If a runtime file differs from the label pin, also pass `--bytecheck-record` for that pair. `<release-name>` must be a SemVer version with an optional prerelease suffix, e.g. `v5.0.0-preview.3`, written to `installer/manifest_v5.0.0-preview.3.json`, or `--release-build` refuses and writes nothing. Build metadata (`+...`) is refused. `<runtime-tag>` and `<freeze>` are the final tag and the freeze name. `<release>` in the output path is that same release name.

`--release-build` also refuses a missing runtime commit and `lock: none`. A run that passes it writes `installer/manifest_<release>.json` only when the generated manifest is releasable.

## After v7c

The regeneration commit wrote `installer/manifest_v5.0.0-preview.3.json`. It deleted the placeholder `installer/manifest_m9.json`, set `DEFAULT_MANIFEST_NAME` to the new file and removed the placeholder wording in `README.md`, `install.sh` and this file. It is on this same branch; there is no second pull request for it.

Until the post-tag runtime pull request, the installer requires a release-named manifest under `installer/`. verify, `labels.release_block()` and serve `/healthz` load only `installer/manifest_<release>.json`. A real install of a releasable manifest is refused unless its resolved path is that file under the checkout. A dry run is not refused. `installer/manifest_v4.0.1.json` and `installer/manifest_v4.1.0.json` are already release-named, so those installs are unchanged.
