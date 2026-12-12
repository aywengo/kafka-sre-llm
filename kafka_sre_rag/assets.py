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


# ---- M9 load checks (runs/m9/reports/m9_rc_design.md, section 3). Each takes `root` (the repository, as above) and the
# matching block of kafka_sre_rag/label_m9.json, raises AssetError, and returns a small dict with the values `verify`'s
# lines need. A downloaded asset (the M9 index, its pin file, the frames record and file) keeps the download advice.
# A tracked file (the frames schema, PROVENANCE.json and every ontology file it lists) is named and restored from git:
# the installer does not overwrite it. They read files and hash them; they print nothing, and no message holds a row.
M9_PIN_KEYS = ("input_name", "input_sha256", "output_sha256", "rows", "versions", "round_trip", "header_format")
FRAMES_SCHEMA_REL = "kafka_sre_rag/fact_frame.schema.json"
ONTOLOGY_REL = "kafka_sre_rag/ontology"


def msg_not_filled(what):
    return f"error: {what} of the release manifest is not filled in (the release manifest is not filled in)."


def _tracked_repo_file(name):
    """A path the git tree ships. The installer never fetches it and --repair does not overwrite it.

    That is the frames schema, and every relative file under the vendored ontology (PROVENANCE.json and each file
    it lists). The M9 index, its pin file, and the frames record and file are downloaded assets and are not these.
    """
    if name == FRAMES_SCHEMA_REL:
        return True
    prefix = ONTOLOGY_REL + "/"
    if not isinstance(name, str) or not name.startswith(prefix):
        return False
    return _plain_rel(name[len(prefix):])


def _tracked_repo_advice(name):
    return (f"{name} is part of the repository and the installer does not overwrite it. "
            f"Restore it with git checkout -- {name}, or use a fresh clone of the release.")


def _m9_missing(name):
    if _tracked_repo_file(name):
        return AssetError(f"error: {name} is missing. {_tracked_repo_advice(name)}", "missing")
    return AssetError(f"error: {name} is missing. Run the installer again while online.", "missing")


def _m9_differs(name, what):
    lead = f"error: {name} does not match this release ({what})."
    if _tracked_repo_file(name):
        return AssetError(f"{lead} {_tracked_repo_advice(name)}", "differs")
    return AssetError(lead + " Run the installer with --repair while online.", "differs")


def _hex64(v):
    return isinstance(v, str) and len(v) == 64 and all(c in "0123456789abcdef" for c in v)


def _count(v):
    return isinstance(v, int) and not isinstance(v, bool) and v >= 0


def _spec_value(spec, key, what, ok):
    if not isinstance(spec, dict) or key not in spec or not ok(spec[key]):
        raise AssetError(msg_not_filled(what), "")
    return spec[key]


def _plain_rel(rel):
    return isinstance(rel, str) and bool(rel) and "\\" not in rel and "\x00" not in rel and not Path(rel).is_absolute() \
        and ".." not in Path(rel).parts


def _m9_file(root, rel, what):
    """root/rel for a relative path of the record, else 'not filled in' (an absolute path or '..' is never accepted)."""
    if not _plain_rel(rel):
        raise AssetError(msg_not_filled(what), "")
    return Path(root) / rel


def _m9_read(path, name):
    """(bytes, sha256) of a file, or AssetError 'missing'."""
    if not path.is_file():
        raise _m9_missing(name)
    try:
        raw = path.read_bytes()
    except OSError:
        raise _m9_missing(name)
    return raw, hashlib.sha256(raw).hexdigest()


def _m9_sha(path, name, want):
    raw, got = _m9_read(path, name)
    if got != want:
        raise _m9_differs(name, f"sha256 {got[:12]} instead of {want[:12]}")
    return raw, got


def check_index_m9(root, spec):
    """The M9 index: `spec` is the record's `index` block (path, sha256, chunks, header_format, pin_file {path, sha256},
    base {path, sha256}); paths are relative to `root`. Checks, in this order: the pin file's sha256; its seven keys, no more
    and no fewer, each against the spec (input_sha256 = base.sha256, input_name = the base file's name, output_sha256 =
    sha256, rows = chunks, header_format, round_trip is true); the index file's sha256; every row (a non-empty string
    `header`; the first failing row is named); then the round trip: with `header` dropped from every row the rows
    serialise to bytes whose sha256 is base.sha256 (the base file itself need not be present)."""
    path = _spec_value(spec, "path", "the M9 index path", _plain_rel)
    want = _spec_value(spec, "sha256", "the M9 index sha256", _hex64)
    chunks = _spec_value(spec, "chunks", "the M9 index row count", _count)
    fmt = _spec_value(spec, "header_format", "the M9 header format", lambda v: isinstance(v, str) and bool(v))
    pin_spec = _spec_value(spec, "pin_file", "the M9 pin file", lambda v: isinstance(v, dict))
    pin_rel = _spec_value(pin_spec, "path", "the M9 pin file path", _plain_rel)
    pin_want = _spec_value(pin_spec, "sha256", "the M9 pin file sha256", _hex64)
    base = _spec_value(spec, "base", "the M9 index base", lambda v: isinstance(v, dict))
    base_rel = _spec_value(base, "path", "the M9 index base path", _plain_rel)
    base_want = _spec_value(base, "sha256", "the M9 index base sha256", _hex64)

    pin_name = Path(pin_rel).name
    raw, pin_sha = _m9_sha(Path(root) / pin_rel, pin_rel, pin_want)
    try:
        pin = json.loads(raw.decode("utf-8"))
    except ValueError:
        raise _m9_differs(pin_rel, "not valid JSON")
    if not isinstance(pin, dict):
        raise _m9_differs(pin_rel, "not a JSON object")
    missing, extra = sorted(set(M9_PIN_KEYS) - set(pin)), sorted(set(pin) - set(M9_PIN_KEYS))
    if missing or extra:
        raise _m9_differs(pin_rel, "missing key %s" % missing[0] if missing else "unexpected key %s" % extra[0])
    for key, expected in (("input_sha256", base_want), ("input_name", Path(base_rel).name), ("output_sha256", want),
                          ("rows", chunks), ("header_format", fmt)):
        got = pin[key]
        if got != expected or (key == "rows" and isinstance(got, bool)):
            shown = got[:12] if isinstance(got, str) and key.endswith("sha256") else (got if isinstance(got, (str, int)) else "?")
            raise _m9_differs(pin_rel, f"{key} is {shown} in the pin file and differs from the release record")
    if pin["round_trip"] is not True:
        raise _m9_differs(pin_rel, "round_trip is not true")

    raw, got = _m9_sha(_m9_file(root, path, "the M9 index path"), path, want)
    try:
        lines = raw.decode("utf-8").split("\n")
    except UnicodeDecodeError:
        raise _m9_differs(path, "not valid UTF-8")
    if lines and lines[-1] == "":
        lines.pop()
    if len(lines) != chunks:
        raise _m9_differs(path, f"{len(lines)} rows instead of {chunks}")
    rebuilt = hashlib.sha256()
    for n, line in enumerate(lines, 1):
        try:
            row = json.loads(line)
        except ValueError:
            raise _m9_differs(path, f"row {n} is not valid JSON")
        header = row.get("header") if isinstance(row, dict) else None
        if not isinstance(header, str) or not header:
            raise _m9_differs(path, f"row {n} has no non-empty string header")
        del row["header"]
        rebuilt.update((json.dumps(row) + "\n").encode("utf-8"))
    if rebuilt.hexdigest() != base_want:
        raise _m9_differs(path, f"without its headers the rows give sha256 {rebuilt.hexdigest()[:12]} instead of "
                                f"{base_want[:12]} ({base_rel})")
    return {"path": path, "sha256": got, "rows": len(lines), "header_format": fmt, "header_on_every_row": True,
            "round_trip": True, "round_trip_sha256": base_want, "pin_file": pin_name, "pin_sha256": pin_sha}


def check_frames_pinned(root, spec):
    """The fact frames: `spec` is the record's `kb.frames` block. `{"enabled": false, "reason": ...}` passes and reads nothing.
    Anything else that is not `enabled: true` (None, an absent block, `enabled` missing, null or not a boolean) fails with
    'the release manifest is not filled in'. The enabled form (record, record_sha256, file_sha256, count, rules_version,
    schema_sha256) checks the record file's sha256, the frames file's sha256, the count, the rules version and the sha256 of
    kafka_sre_rag/fact_frame.schema.json, then runs KbFrames.load, whose own checks stay as they are. The frames' chunk ids are
    not compared with the index (CR-67)."""
    if not isinstance(spec, dict) or spec.get("enabled") not in (True, False) or not isinstance(spec.get("enabled"), bool):
        raise AssetError(msg_not_filled("the frames block"), "")
    if spec["enabled"] is False:
        return {"enabled": False, "reason": spec.get("reason")}
    rec_rel = _spec_value(spec, "record", "the frames record path", _plain_rel)
    rec_want = _spec_value(spec, "record_sha256", "the frames record sha256", _hex64)
    file_want = _spec_value(spec, "file_sha256", "the frames file sha256", _hex64)
    count = _spec_value(spec, "count", "the frames count", _count)
    rules = _spec_value(spec, "rules_version", "the frames rules version", lambda v: isinstance(v, str) and bool(v))
    schema_want = _spec_value(spec, "schema_sha256", "the frames schema sha256", _hex64)

    schema_path = Path(root) / FRAMES_SCHEMA_REL
    _, schema_got = _m9_read(schema_path, FRAMES_SCHEMA_REL)
    if schema_got != schema_want:
        raise _m9_differs(FRAMES_SCHEMA_REL, f"sha256 {schema_got[:12]} instead of {schema_want[:12]}")
    rec_path = Path(root) / rec_rel
    raw, rec_sha = _m9_sha(rec_path, rec_rel, rec_want)
    try:
        rec = json.loads(raw.decode("utf-8"))
    except ValueError:
        raise _m9_differs(rec_rel, "not valid JSON")
    if not isinstance(rec, dict) or not _plain_rel(rec.get("file")):
        raise _m9_differs(rec_rel, "the record does not name a frames file below its folder")
    frames_name = str(Path(rec_rel).parent / rec["file"])
    _, file_sha = _m9_sha(rec_path.parent / rec["file"], frames_name, file_want)
    if rec.get("frames") != count or not _count(rec.get("frames")):
        raise _m9_differs(rec_rel, f"frames is {rec.get('frames')!r} in the record, {count} in the release record")
    if rec.get("rules_version") != rules:
        raise _m9_differs(rec_rel, f"rules_version is {rec.get('rules_version')!r} in the record, {rules} in the release record")
    if rec.get("frame_schema_sha256") != schema_want:
        raise _m9_differs(rec_rel, "frame_schema_sha256 of the record differs from the release record")
    # KbFrames.load: its whole import tree is the standard library (config, prompts, kb_entry, kb_entries; retrieve and
    # evalhooks are imported inside functions that load() does not call), so it runs here, imported late.
    if str(ROOT) not in sys.path:
        sys.path.insert(0, str(ROOT))
    from kafka_sre_rag.kb_entries import KbEntriesError
    from kafka_sre_rag.kb_frames import KbFrames
    try:
        KbFrames.load(rec_path)
    except KbEntriesError as e:
        raise _m9_differs(rec_rel, "KbFrames.load refused it: %s" % e)
    return {"enabled": True, "sha256": file_sha, "count": count, "rules_version": rules, "record_sha256": rec_sha,
            "schema_sha256": schema_got, "loaded": True}


def check_ontology(root, provenance_sha256):
    """The vendored ontology: kafka_sre_rag/ontology/PROVENANCE.json has `provenance_sha256`, and every file it lists
    (paths relative to the ontology folder) has its listed sha256; the first mismatching or missing file is named. Reports
    whether KSRE_ONTOLOGY_PATH is set; refusing it is the caller's job. Hash-only: no yaml, so the installer can run it."""
    if not _hex64(provenance_sha256):
        raise AssetError(msg_not_filled("the ontology PROVENANCE.json sha256"), "")
    onto = Path(root) / ONTOLOGY_REL
    prov_name = ONTOLOGY_REL + "/PROVENANCE.json"
    raw, got = _m9_sha(onto / "PROVENANCE.json", prov_name, provenance_sha256)
    try:
        files = json.loads(raw.decode("utf-8"))["files"]
        if not isinstance(files, dict) or not files:
            raise ValueError
    except (ValueError, KeyError, TypeError):
        raise _m9_differs(prov_name, "it lists no files")
    for rel, want in files.items():
        if not _plain_rel(rel) or not _hex64(want):
            raise _m9_differs(prov_name, "a listed file entry is malformed")
        _m9_sha(onto / rel, ONTOLOGY_REL + "/" + rel, want)
    return {"files": len(files), "provenance_sha256": got, "ksre_ontology_path_set": bool(os.environ.get("KSRE_ONTOLOGY_PATH"))}
