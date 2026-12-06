"""Standard-library-only consumer of an exported public bundle.

Usage (run with `python -I`, the bundle directory as an argument, the repository path last):
    python -I offline_consumer.py BUNDLE_DIR REPO_DIR
"""
import hashlib
import json
import os
import sys


def main(bundle, repo):
    with open(os.path.join(bundle, "manifest.json"), encoding="utf-8") as fh:
        manifest = json.load(fh)
    for art in manifest["artifacts"]:
        with open(os.path.join(bundle, art["path"]), "rb") as fh:
            data = fh.read()
        assert hashlib.sha256(data).hexdigest() == art["sha256"], art["path"]
        assert len(data) == art["bytes"], art["path"]
    catalogues = [a for a in manifest["artifacts"] if a["role"] == "catalogue"]
    slices = [a for a in manifest["artifacts"] if a["role"] == "schema_slice"]
    with open(os.path.join(bundle, catalogues[0]["path"]), encoding="utf-8") as fh:
        json.load(fh)
    crd = [a for a in slices if a["path"].startswith("schemas/strimzi/")][0]
    with open(os.path.join(bundle, crd["path"]), encoding="utf-8") as fh:
        loaded = json.load(fh)
    assert loaded["versions"][0]["schema"]["type"] == "object"

    frame_files = [a["path"] for a in manifest["artifacts"] if a["role"] == "fact_frames"]
    index_path = [a["path"] for a in manifest["artifacts"] if a["role"] == "kb_index"][0]
    frames = {}
    for rel in frame_files:
        with open(os.path.join(bundle, rel), encoding="utf-8") as fh:
            for line in fh:
                frame = json.loads(line)
                frames[frame["id"]] = frame
    with open(os.path.join(bundle, index_path), encoding="utf-8") as fh:
        index = json.load(fh)
    assert index["frames"] == len(frames) == manifest["facts"]["frames"]
    assert all(i in frames for ids in index["by_kind"].values() for i in ids)
    some = next(iter(frames.values()))
    assert some["sources"][0]["repo"].startswith("https://")

    assert "kafka_sre_rag" not in sys.modules
    repo_real = os.path.realpath(repo)
    venv = os.path.realpath(sys.prefix) if sys.prefix != sys.base_prefix else None
    for entry in sys.path:
        real = os.path.realpath(entry or os.getcwd())
        if venv and (real == venv or real.startswith(venv + os.sep)):
            continue  # the interpreter's own virtual environment, not repository code
        assert real != repo_real and not real.startswith(repo_real + os.sep), entry
    print("OK", manifest["bundle_version"], len(manifest["artifacts"]))


main(sys.argv[1], sys.argv[2])
