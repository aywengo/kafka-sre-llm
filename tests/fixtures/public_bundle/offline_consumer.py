"""Standard-library-only consumer of an exported public bundle.

Usage (run with `python -I`, the bundle directory as an argument, the repository path last):
    python -I offline_consumer.py BUNDLE_DIR REPO_DIR
"""
import hashlib
import json
import os
import stat
import sys

NULLABLE = ("condition", "required_collector", "collector_rule")


def read_checked(bundle, rel):
    """Read one file of the bundle. Before the read: the path is relative with plain components,
    no component below the bundle folder is a symlink, every intermediate one is a directory and
    the last one is a regular file. Nothing is opened before these checks (a FIFO would block, a
    symlink could lead outside the bundle)."""
    parts = rel.split("/")
    assert rel and not rel.startswith("/") and "\\" not in rel, rel
    assert all(part not in ("", ".", "..") for part in parts), rel
    current = bundle
    for i, part in enumerate(parts):
        current = os.path.join(current, part)
        mode = os.lstat(current).st_mode  # lstat does not follow a symlink
        if i < len(parts) - 1:
            assert stat.S_ISDIR(mode), rel
        else:
            assert stat.S_ISREG(mode), rel
    with open(current, "rb") as fh:
        return fh.read()


def main(bundle, repo):
    manifest = json.loads(read_checked(bundle, "manifest.json").decode("utf-8"))
    files = {}
    for art in manifest["artifacts"]:
        data = read_checked(bundle, art["path"])
        assert hashlib.sha256(data).hexdigest() == art["sha256"], art["path"]
        assert len(data) == art["bytes"], art["path"]
        files[art["path"]] = data
    catalogues = [a for a in manifest["artifacts"] if a["role"] == "catalogue"]
    slices = [a for a in manifest["artifacts"] if a["role"] == "schema_slice"]
    json.loads(files[catalogues[0]["path"]].decode("utf-8"))
    crd = [a for a in slices if a["path"].startswith("schemas/strimzi/")][0]
    loaded = json.loads(files[crd["path"]].decode("utf-8"))
    assert loaded["versions"][0]["schema"]["type"] == "object"

    frame_files = [a["path"] for a in manifest["artifacts"] if a["role"] == "fact_frames"]
    index_path = [a["path"] for a in manifest["artifacts"] if a["role"] == "kb_index"][0]
    frames = {}
    for rel in frame_files:
        for line in files[rel].decode("utf-8").split("\n"):
            if not line:
                continue
            frame = json.loads(line)
            for field in NULLABLE:  # present in every frame; null or a non-empty string
                assert field in frame and (frame[field] is None or frame[field]), (frame["id"], field)
            assert frame["id"] not in frames, frame["id"]
            frames[frame["id"]] = frame
    index = json.loads(files[index_path].decode("utf-8"))
    assert index["frames"] == len(frames) == manifest["facts"]["frames"]
    assert all(i in frames for ids in index["by_kind"].values() for i in ids)
    assert sorted(i for ids in index["by_kind"].values() for i in ids) == sorted(frames)
    assert index["conditional"] == sorted(i for i, f in frames.items() if f["condition"] is not None)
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
