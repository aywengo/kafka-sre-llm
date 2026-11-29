"""The release's asset checks and their messages. Standard library only, and no import of another runtime module at the top
(installer/core.py imports this file under the system Python, before the virtual environment exists; keep it valid for
Python 3.9).

One source for both users: installer/core.py (setup, `check`, the launcher) and `python -m kafka_sre_rag ask|chat|serve`
(the runtime's own check, before anything is loaded or sent). An error prints its one line and the process exits 2, with no
answer. `config.verify` stays behind it as the second line of defence.

What the runtime checks is scoped to the options that need it: the index always (frozen profile); the fact entries with
--kb-entries; the reranker snapshot unless no reranker is used; the catalogues with --lookup-cards; the server's model list
with --backend openai (not under --dry-run). The expected hashes come from the installed release manifest when this checkout
was installed by the installer (work/INSTALLED.json names it and its hash); otherwise from frozen.json and the entries
record, and the checks that need the manifest (every reranker file, the catalogue hash, the record's own hash) are not made."""
import hashlib
import json
import os
import sys
import urllib.error
import urllib.request
from pathlib import Path
from urllib.parse import urlparse

ROOT = Path(__file__).resolve().parent.parent
INDEX_REL = "work/v3/chunks_s1.jsonl"
ENTRIES_REL = "work/m7/kb/entries_index.jsonl"
ENTRIES_RECORD_REL = "kafka_sre_rag/kb_entries.json"
CATALOGUES_REL = "work/m4/catalogues"
INSTALLED_REL = "work/INSTALLED.json"
MODEL_ID = "gemma-4-31b-it-4bit"


class AssetError(Exception):
    """An error whose text is printed as is; the process exits with code 2.
    kind: 'missing' (fetching fixes it), 'differs' (--repair replaces it) or '' (anything else)."""
    code = 2

    def __init__(self, text, kind=""):
        super().__init__(text)
        self.kind = kind


# ---- messages: section 4 of runs/m7/reports/installer_plan.md. Placeholders: the first 12 characters of a
# hash, the first 8 of a commit, the file name relative to its repository. Three are NEW (not in the plan).
def msg_index_missing():
    return ("error: the documentation index is missing (work/v3/chunks_s1.jsonl). "
            "Run the installer again while online; answers need it.")


def msg_index_mismatch(got, want):
    return (f"error: the documentation index does not match this release (sha256 {got[:12]} instead of {want[:12]}). "
            "Run the installer with --repair while online.")


def msg_entries_missing():
    return ("error: the fact entries index is missing (work/m7/kb/entries_index.jsonl); the release configuration needs it. "
            "Run the installer again while online.")


def msg_entries_mismatch(got, want):
    return (f"error: the fact entries index does not match this release (sha256 {got[:12]} instead of {want[:12]}). "
            "Run the installer with --repair while online.")


def msg_entries_record(got, want):
    return (f"error: the entries record kafka_sre_rag/kb_entries.json does not match this release "
            f"(sha256 {got[:12]} instead of {want[:12]}). Restore it from the release tag.")


def msg_entries_download(repo, rev):              # a failed download: no network, file or revision not found
    return (f"error: the fact entries index could not be downloaded from the dataset {repo} at revision {rev[:8]}. "
            "Check the network connection and run the installer again while online.")


def msg_reranker_missing(model, rev):
    return (f"error: the reranker {model} at revision {rev[:8]} is not in the local cache. "
            "Run the installer again while online.")


def msg_reranker_revision(found, rev):
    return (f"error: the reranker in the local cache is revision {found[:8]}, not {rev[:8]} of this release. "
            "Run the installer with --repair while online.")


def msg_reranker_file(model, rev, name):          # NEW: a file of the right revision is missing or altered
    return (f"error: {name} of the reranker {model} does not match revision {rev[:8]} (missing or sha256 differs). "
            "Run the installer with --repair while online.")


def msg_catalogues_missing():
    return ("error: the reference catalogues are missing (work/m4/catalogues); the lookup cards need them. "
            "Run the installer again while online.")


def msg_catalogues_mismatch(got, want):
    return (f"error: the reference catalogues do not match this release (hash {got[:12]} instead of {want[:12]}). "
            "Run the installer with --repair while online.")


def msg_model_file(name, repo, rev):
    return (f"error: {name} of {repo} does not match commit {rev[:8]} (sha256 differs). "
            "Delete it and run the installer again.")


def msg_model_file_missing(name, repo, rev):      # NEW: a file is absent (the plan covers only a differing one)
    return f"error: {name} of {repo} is missing (commit {rev[:8]}). Run the installer again while online."


def msg_server_model(model=MODEL_ID):
    return f"error: the model server at OMLX_URL serves no model named {model}. Load it in oMLX, then try again."


def msg_server_unreachable():                     # NEW
    return "error: the model server at OMLX_URL is not reachable (or OMLX_URL is not set). Start oMLX, then try again."


WARN_NON_LOOPBACK = "warning: OMLX_URL is not on this machine; your questions and the retrieved documentation will leave it."


# ---- helpers
def sha256_file(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            h.update(block)
    return h.hexdigest()


def is_loopback(url):
    host = (urlparse(url).hostname or "").lower()
    return host in ("localhost", "::1") or host.startswith("127.")


def catalogue_hash(directory):
    """The runtime's own function (kafka_sre_rag.catalogue.manifest_for), read-only use."""
    if str(ROOT) not in sys.path:
        sys.path.insert(0, str(ROOT))
    from kafka_sre_rag.catalogue import manifest_for
    return manifest_for(directory)["catalogue_hash"]


def list_models(url=None, key=None, timeout=10):
    """GET <url>/models with the standard library (works before the venv exists). Defaults: OMLX_URL and OMLX_API_KEY. The URL
    and the key are never printed. AssetError (server unreachable) when there is no URL or no answer."""
    url = url or os.environ.get("OMLX_URL")
    if not url:
        raise AssetError(msg_server_unreachable())
    base = url.rstrip("/")
    req = urllib.request.Request(base + ("/models" if base.endswith("/v1") else "/v1/models"))
    key = key or os.environ.get("OMLX_API_KEY")
    if key:
        req.add_header("Authorization", "Bearer " + key)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            data = json.loads(r.read().decode("utf-8")).get("data")
    except (urllib.error.URLError, OSError, ValueError, AttributeError):
        raise AssetError(msg_server_unreachable())
    return [m["id"] for m in data if isinstance(m, dict) and m.get("id")] if isinstance(data, list) else []


# ---- checks: None when fine, else AssetError with the section-4 text
def check_index(root, m):
    path = Path(root) / INDEX_REL
    if not path.is_file():
        raise AssetError(msg_index_missing(), "missing")
    got, want = sha256_file(path), m["index"]["sha256"]
    if got != want:
        raise AssetError(msg_index_mismatch(got, want), "differs")


def check_entries(root, m):
    """Fails closed, as for the index: the file, its hash, and the tracked record it is checked against (the record's own
    hash only when the manifest holds it)."""
    e = m["entries"]
    path = Path(root) / e["file"]
    if not path.is_file():
        raise AssetError(msg_entries_missing(), "missing")
    got = sha256_file(path)
    if got != e["sha256"]:
        raise AssetError(msg_entries_mismatch(got, e["sha256"]), "differs")
    if e.get("record_sha256") is None:
        return
    rec = Path(root) / e["record"]
    if not rec.is_file():
        raise AssetError(msg_entries_record("0" * 12, e["record_sha256"]), "differs")
    got = sha256_file(rec)
    if got != e["record_sha256"]:
        raise AssetError(msg_entries_record(got, e["record_sha256"]), "differs")


def reranker_repo_dir(hf_cache, m):
    repo = Path(hf_cache) / ("models--" + m["reranker"]["repo"].replace("/", "--"))
    return repo, repo / "snapshots" / m["reranker"]["revision"]


def check_reranker(hf_cache, m):
    """The snapshot of the frozen revision is in the cache; with a file list (the manifest) every file is hashed."""
    rr = m["reranker"]
    repo, snap = reranker_repo_dir(hf_cache, m)
    if not snap.is_dir():
        snaps = repo / "snapshots"
        others = sorted(p.name for p in snaps.iterdir()) if snaps.is_dir() else []
        if others:
            raise AssetError(msg_reranker_revision(others[0], rr["revision"]), "differs")
        raise AssetError(msg_reranker_missing(rr["repo"], rr["revision"]), "missing")
    for name, want in sorted((rr.get("files") or {}).items()):
        f = snap / name
        if not f.is_file() or sha256_file(f) != want:
            raise AssetError(msg_reranker_file(rr["repo"], rr["revision"], name), "differs")


def check_catalogues(root, m, directory=None):
    """The catalogue folder exists; with a hash (the manifest) its recomputed hash must equal it."""
    d = Path(directory) if directory else Path(root) / CATALOGUES_REL
    if not (d / "CATALOGUES.json").is_file():
        raise AssetError(msg_catalogues_missing(), "missing")
    want = (m.get("catalogues") or {}).get("hash")
    if want is None:
        return
    got = catalogue_hash(d)
    if got != want:
        raise AssetError(msg_catalogues_mismatch(got, want), "differs")


# ---- the runtime's own check (ask, chat, serve)
def hf_cache_dir(environ=None):
    environ = os.environ if environ is None else environ
    home = Path(environ.get("HF_HOME") or (Path.home() / ".cache/huggingface"))
    return Path(environ.get("HF_HUB_CACHE") or (home / "hub"))


def installed_manifest(root):
    """The release manifest of this install: work/INSTALLED.json names the release and the sha256 of the manifest it was
    installed from (json.dumps of the manifest, sorted keys); the file installer/manifest_<release>.json must still have it.
    None when there is no such record or the file does not agree (a checkout that was not installed, or a changed manifest)."""
    root = Path(root)
    try:
        rec = json.loads((root / INSTALLED_REL).read_text(encoding="utf-8"))
        m = json.loads((root / "installer" / ("manifest_%s.json" % rec["release"])).read_text(encoding="utf-8"))
        if hashlib.sha256(json.dumps(m, sort_keys=True).encode()).hexdigest() != rec["manifest_sha256"]:
            return None
        return m
    except (OSError, ValueError, KeyError, TypeError):
        return None


def derived_manifest(root, cfg):
    """What the runtime knows without an installed manifest: frozen.json's index hash and reranker revision, the entries
    record's file and hash. A value only the manifest holds is None, and its check is not made."""
    m = {"index": {"sha256": cfg["index"]["sha256"]},
         "reranker": {"repo": cfg["retrieval"]["reranker"]["model"], "revision": cfg["retrieval"]["reranker"]["revision"],
                      "files": None},
         "catalogues": {"hash": None}, "entries": None}
    try:
        rec = json.loads((Path(root) / ENTRIES_RECORD_REL).read_text(encoding="utf-8"))
        m["entries"] = {"file": rec["file"], "sha256": rec["sha256"], "record": ENTRIES_RECORD_REL, "record_sha256": None}
    except (OSError, ValueError, KeyError, TypeError):
        pass       # the entries loader reports a missing or broken record itself
    return m


def check_runtime(a, cfg, root=None, environ=None, list_models_fn=None):
    """The checks of `ask`, `chat` and `serve` for the options in the parsed arguments `a`; raises AssetError (exit 2). Does
    nothing for `ask --service-url` (nothing is loaded here) and for the other commands. Reads only; hashes files."""
    if getattr(a, "cmd", None) not in ("ask", "chat", "serve") or getattr(a, "service_url", None):
        return
    root = Path(root or ROOT)
    inst = installed_manifest(root)
    m = inst or derived_manifest(root, cfg)
    frozen_profile = getattr(a, "profile", "frozen") == "frozen"
    if frozen_profile:
        check_index(root, m)
    if getattr(a, "kb_entries", False) and not getattr(a, "kb_entries_record", None) and m["entries"] is not None:
        check_entries(root, m)
    if not (a.dry_run and getattr(a, "no_rerank_in_dry_run", False)):
        check_reranker(hf_cache_dir(environ), m)
    if getattr(a, "lookup_cards", False):
        custom = getattr(a, "catalogues", None)
        check_catalogues(root, m if not custom else {"catalogues": {"hash": None}}, custom)
    if getattr(a, "backend", None) == "openai" and not a.dry_run and getattr(a, "model", None):
        env = os.environ if environ is None else environ
        base = getattr(a, "base_url", None) or env.get("OMLX_URL")
        listed = (list_models_fn or list_models)(base, env.get("OMLX_API_KEY"))
        if a.model not in listed:
            raise AssetError(msg_server_model(a.model))
