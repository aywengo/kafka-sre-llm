"""Checks, steps and messages of installer A. Standard library only (huggingface_hub is imported lazily by
the real fetcher). Everything that touches the world (downloads, subprocesses, hardware, the model server)
goes through `Env`, so the tests inject fakes and run offline with a temporary root and cache."""
import hashlib
import json
import os
import platform
import shutil
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path
from urllib.parse import urlparse

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
MANIFEST_NAME = "manifest_v4.0.1.json"
INDEX_REL = "work/v3/chunks_s1.jsonl"
ENTRIES_REL = "work/m7/kb/entries_index.jsonl"
ENTRIES_RECORD_REL = "kafka_sre_rag/kb_entries.json"
CATALOGUES_REL = "work/m4/catalogues"
INSTALLED_REL = "work/INSTALLED.json"
MODEL_ID = "gemma-4-31b-it-4bit"
MIN_MEM_GB = 32
MIN_DISK_GB = 25
MIN_DISK_GB_MIRROR = 3          # with a mirror the model is verified in place, not copied
CATALOGUE_SOURCES = ["apache-kafka", "apache-kafka-config", "strimzi", "argo-cd", "kubernetes"]
OPTIONAL_NULL = {"/omlx_build"}  # informational; every other null in the manifest stops the installer


class InstallError(Exception):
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


def msg_server_model():
    return f"error: the model server at OMLX_URL serves no model named {MODEL_ID}. Load it in oMLX, then try again."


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


def parse_sha256sums(text):
    out = {}
    for line in text.splitlines():
        if line.strip():
            digest, _, name = line.partition("  ")
            out[name.strip()] = digest.strip()
    return out


def catalogue_hash(directory):
    """The runtime's own function (kafka_sre_rag.catalogue.manifest_for), read-only use."""
    if str(ROOT) not in sys.path:
        sys.path.insert(0, str(ROOT))
    from kafka_sre_rag.catalogue import manifest_for
    return manifest_for(directory)["catalogue_hash"]


def find_nulls(node, path=""):
    """Paths of every null in a manifest (a null is a value that was never filled)."""
    if node is None:
        return [path or "/"]
    items = node.items() if isinstance(node, dict) else enumerate(node) if isinstance(node, list) else ()
    found = []
    for k, v in items:
        found += find_nulls(v, f"{path}/{k}")
    return found


def load_manifest(path=None):
    """Fail closed: an unfilled value is a refusal, never a skipped check."""
    m = json.loads(Path(path or HERE / MANIFEST_NAME).read_text(encoding="utf-8"))
    nulls = [p for p in find_nulls(m) if p not in OPTIONAL_NULL]
    if nulls:
        raise InstallError("error: the release manifest is not filled in (" + ", ".join(nulls[:5]) +
                           "); it is generated by installer/manifest.py from the verified assets of the release.")
    return m


def hf_cache_dir():
    home = Path(os.environ.get("HF_HOME", Path.home() / ".cache/huggingface"))
    return Path(os.environ.get("HF_HUB_CACHE", home / "hub"))


def put_file(src, dst, **kw):
    """Copy src to dst the way a first install does (data and mode of src), by writing a temporary file in the same
    folder and replacing dst with it. An installed file is read-only (mode 444); copying over it would fail, a replace
    does not (it needs the folder, not the file, to be writable). A link at dst is replaced, never written through."""
    dst = Path(dst)
    tmp = dst.with_name(f".{dst.name}.{os.getpid()}.part")
    try:
        shutil.copy(src, tmp)
        os.replace(tmp, dst)
    finally:
        if tmp.exists() or tmp.is_symlink():
            tmp.unlink()


def copy_tree(src, dst):
    src = Path(src)
    if not src.is_dir():
        raise InstallError(f"error: the mirror has no {src.name}/ folder.")
    shutil.copytree(src, dst, dirs_exist_ok=True, copy_function=put_file)


# ---- the world, injectable
class Env:
    """Real implementations; tests replace methods. A mirror is a local folder with index/, reranker/,
    catalogues/ and model/ (see README); with it nothing touches the network and the model is not copied."""

    def __init__(self, root, mirror=None, model_dir=None, run=None, hf_cache=None):
        self.root = Path(root)
        self.mirror = Path(mirror) if mirror else None
        self.model_dir = Path(model_dir) if model_dir else (
            self.mirror / "model" if self.mirror else self.root / "models" / MODEL_ID)
        self.hf_cache = Path(hf_cache) if hf_cache else hf_cache_dir()
        if run:
            self.run = run

    def machine(self):
        return platform.system(), platform.machine()

    def memory_gb(self):
        try:
            out = subprocess.run(["sysctl", "-n", "hw.memsize"], capture_output=True, text=True, timeout=10).stdout
            return int(out.strip()) / 2 ** 30
        except (OSError, ValueError, subprocess.SubprocessError):
            return 0.0

    def free_disk_gb(self, path):
        p = Path(path)
        while not p.exists() and p != p.parent:
            p = p.parent
        return shutil.disk_usage(p).free / 2 ** 30

    def python_version(self):
        return sys.version_info[:3]

    def venv_python(self):
        return self.root / ".venv" / "bin" / "python"

    def run(self, cmd, cwd=None, env=None):
        return subprocess.run(cmd, cwd=cwd or self.root, env=env).returncode

    def list_models(self):
        """GET <OMLX_URL>/models with the standard library (works before the venv exists). The URL and the key
        are never printed."""
        url = os.environ.get("OMLX_URL")
        if not url:
            raise InstallError(msg_server_unreachable())
        base = url.rstrip("/")
        req = urllib.request.Request(base + ("/models" if base.endswith("/v1") else "/v1/models"))
        if os.environ.get("OMLX_API_KEY"):
            req.add_header("Authorization", "Bearer " + os.environ["OMLX_API_KEY"])
        try:
            with urllib.request.urlopen(req, timeout=10) as r:
                data = json.loads(r.read().decode("utf-8")).get("data")
        except (urllib.error.URLError, OSError, ValueError, AttributeError):
            raise InstallError(msg_server_unreachable())
        return [m["id"] for m in data if isinstance(m, dict) and m.get("id")] if isinstance(data, list) else []

    def fetch_index(self, dest, m):
        if self.mirror:
            return copy_tree(self.mirror / "index", dest)
        from huggingface_hub import snapshot_download
        snapshot_download(m["index"]["repo"], repo_type="dataset", revision=m["index"]["revision"],
                          local_dir=str(dest))

    def fetch_entries(self, dest, m):
        """The entries index: from the mirror's entries/ folder, else that one file of the public dataset at the
        pinned revision. The caller checks its sha256 and record either way."""
        src = m["entries"]["source"]
        dest = Path(dest)
        if self.mirror:
            f = self.mirror / src["folder"] / src["file"]
            if not f.is_file():
                raise InstallError(msg_entries_missing(), "missing")
        else:
            try:
                from huggingface_hub import hf_hub_download
                f = Path(hf_hub_download(repo_id=src["repo"], filename=src["file"], repo_type=src["repo_type"],
                                         revision=src["revision"]))
            except Exception:          # no network, repository or revision not found, offline mode: all the same to the user
                raise InstallError(msg_entries_download(src["repo"], src["revision"]), "missing")
        dest.parent.mkdir(parents=True, exist_ok=True)
        put_file(f, dest)

    def fetch_reranker(self, snapshot, m):
        """Fill snapshots/<revision>/ of the cache the runtime reads."""
        if self.mirror:
            return copy_tree(self.mirror / "reranker", snapshot)
        from huggingface_hub import snapshot_download
        snapshot_download(m["reranker"]["repo"], revision=m["reranker"]["revision"], cache_dir=str(self.hf_cache))

    def fetch_model(self, m):
        if self.mirror:
            return            # verified in place; nothing to fetch
        from huggingface_hub import snapshot_download
        snapshot_download(m["model"]["repo"], revision=m["model"]["revision"], local_dir=str(self.model_dir))

    def fetch_catalogues(self, dest):
        """Build them from the pinned sources (network during setup only), or copy the mirror's built set when
        the mirror has one."""
        if self.mirror and (self.mirror / "catalogues").is_dir():
            return copy_tree(self.mirror / "catalogues", dest)
        py = str(self.venv_python())
        for cmd in ([py, "scripts/fetch_sources.py", "--only", *CATALOGUE_SOURCES],
                    [py, "scripts/fetch_catalogue_sources.py"], [py, "scripts/build_catalogues.py"]):
            if self.run(cmd) != 0:
                raise InstallError(f"error: the catalogue build failed at {cmd[1]}. Run the installer again while online.")


# ---- checks: None when fine, else InstallError with the section-4 text
def check_index(root, m):
    path = Path(root) / INDEX_REL
    if not path.is_file():
        raise InstallError(msg_index_missing(), "missing")
    got, want = sha256_file(path), m["index"]["sha256"]
    if got != want:
        raise InstallError(msg_index_mismatch(got, want), "differs")


def check_entries(root, m):
    """Fails closed, as for the index: the file, its hash, and the tracked record it is checked against."""
    e = m["entries"]
    path = Path(root) / e["file"]
    if not path.is_file():
        raise InstallError(msg_entries_missing(), "missing")
    got = sha256_file(path)
    if got != e["sha256"]:
        raise InstallError(msg_entries_mismatch(got, e["sha256"]), "differs")
    rec = Path(root) / e["record"]
    if not rec.is_file():
        raise InstallError(msg_entries_record("0" * 12, e["record_sha256"]), "differs")
    got = sha256_file(rec)
    if got != e["record_sha256"]:
        raise InstallError(msg_entries_record(got, e["record_sha256"]), "differs")


def reranker_paths(env, m):
    repo = env.hf_cache / ("models--" + m["reranker"]["repo"].replace("/", "--"))
    return repo, repo / "snapshots" / m["reranker"]["revision"]


def check_reranker(env, m):
    rr = m["reranker"]
    repo, snap = reranker_paths(env, m)
    if not snap.is_dir():
        snaps = repo / "snapshots"
        others = sorted(p.name for p in snaps.iterdir()) if snaps.is_dir() else []
        if others:
            raise InstallError(msg_reranker_revision(others[0], rr["revision"]), "differs")
        raise InstallError(msg_reranker_missing(rr["repo"], rr["revision"]), "missing")
    for name, want in sorted(rr["files"].items()):
        f = snap / name
        if not f.is_file() or sha256_file(f) != want:
            raise InstallError(msg_reranker_file(rr["repo"], rr["revision"], name), "differs")


def check_catalogues(root, m):
    d = Path(root) / CATALOGUES_REL
    if not (d / "CATALOGUES.json").is_file():
        raise InstallError(msg_catalogues_missing(), "missing")
    got, want = catalogue_hash(d), m["catalogues"]["hash"]
    if got != want:
        raise InstallError(msg_catalogues_mismatch(got, want), "differs")


def bad_model_files(env, m):
    """[(name, 'missing' | 'differs')] over every file of the model manifest."""
    bad = []
    for name, want in sorted(m["model"]["files"].items()):
        f = env.model_dir / name
        if not f.is_file():
            bad.append((name, "missing"))
        elif sha256_file(f) != want:
            bad.append((name, "differs"))
    return bad


def check_model(env, m):
    bad = bad_model_files(env, m)
    if bad:
        name, why = bad[0]
        mm = m["model"]
        if why == "differs":
            raise InstallError(msg_model_file(name, mm["repo"], mm["revision"]), "differs")
        raise InstallError(msg_model_file_missing(name, mm["repo"], mm["revision"]), "missing")


def check_server(env):
    if MODEL_ID not in env.list_models():
        raise InstallError(msg_server_model())


def check_assets(env, m):
    """The offline check of every asset, in the order of the plan. The runtime's `verify` is not enough: it
    passes with no reranker cache and no catalogues, and it exits 1 on a mismatch."""
    check_index(env.root, m)
    check_entries(env.root, m)
    check_reranker(env, m)
    check_catalogues(env.root, m)
    check_model(env, m)


# ---- the installer
class Installer:
    def __init__(self, env, manifest, out=None, repair=False, after_venv=None):
        self.env, self.m, self.repair = env, manifest, repair
        self.out = out or (lambda text: print(text, flush=True))      # a line per step, at once, also into a pipe
        self.after_venv = after_venv      # the CLI re-executes under .venv/bin/python here (huggingface_hub lives there)

    def plan(self):
        m = self.m
        unset = "(filled in at release)"
        r8 = lambda k: str(m[k]["revision"])[:8] if m[k]["revision"] else unset
        repo = lambda k: m[k]["repo"] or unset
        es = m["entries"]["source"]
        entries_src = f"{es.get('repo') or unset} (dataset) at {str(es['revision'])[:8] if es.get('revision') else unset}"
        return [
            f"preflight: Apple Silicon, memory >= {MIN_MEM_GB} GB, free disk >= {MIN_DISK_GB} GB, Python >= 3.10, "
            "oMLX reachable at OMLX_URL (a warning when it is not on this machine)",
            "venv: .venv and pip install -r requirements.txt",
            f"index: {m['index']['repo']} (dataset) at {r8('index')} -> {INDEX_REL}; SHA256SUMS and the frozen.json hash checked; "
            f"the fact entries index (--kb-entries): {entries_src} -> {ENTRIES_REL}, sha256 and record checked (from --mirror: its entries/ folder)",
            f"reranker: {repo('reranker')} at {r8('reranker')} into the Hugging Face cache; every file checked",
            f"catalogues: fetch_sources.py, fetch_catalogue_sources.py, build_catalogues.py -> {CATALOGUES_REL}; hash checked",
            f"model: {repo('model')} at {r8('model')}; every file's sha256 checked",
            f"server: the model list of oMLX must serve {MODEL_ID} (loading it in oMLX is your step)",
            f"verify: python -m kafka_sre_rag verify, then {INSTALLED_REL}",
            "launcher: ./kafka-sre.sh (offline variables set; chat with the flags of configuration RE)",
        ]

    def say(self, n, name, text):
        self.out(f"[{n}/9] {name}: {text}")

    def run(self):
        self.preflight()
        self.venv()
        if self.after_venv:
            self.after_venv()
        self.index()
        self.entries()
        self.reranker()
        self.catalogues()
        self.model()
        check_server(self.env)
        self.say(7, "server", f"{MODEL_ID} is served")
        self.verify()
        self.say(9, "launcher", "run ./kafka-sre.sh to open the chat (the network is not used after setup)")
        return 0

    def preflight(self):
        e = self.env
        system, arch = e.machine()
        if (system, arch) != ("Darwin", "arm64"):
            raise InstallError(f"error: this installer needs a Mac with Apple Silicon (found {system} {arch}).")
        if e.memory_gb() < MIN_MEM_GB - 0.5:
            raise InstallError(f"error: {MIN_MEM_GB} GB of memory or more is needed for {MODEL_ID} "
                               f"(found {e.memory_gb():.0f} GB).")
        need = MIN_DISK_GB_MIRROR if e.mirror else MIN_DISK_GB
        if e.free_disk_gb(e.root) < need:
            raise InstallError(f"error: at least {need} GB of free disk is needed (found {e.free_disk_gb(e.root):.0f} GB).")
        if tuple(e.python_version()) < (3, 10):
            raise InstallError("error: Python 3.10 or newer is needed.")
        url = os.environ.get("OMLX_URL")
        if url and not is_loopback(url):
            self.out(WARN_NON_LOOPBACK)
        e.list_models()          # reachable at all; whether it serves the model is step 7
        self.say(1, "preflight", "ok")

    def venv(self):
        e = self.env
        marker = e.root / ".venv" / ".kafka_sre_requirements_ok"
        if marker.is_file():
            return self.say(2, "venv", "already done, skipped")
        if not e.venv_python().exists() and e.run([sys.executable, "-m", "venv", ".venv"]) != 0:
            raise InstallError("error: creating the virtual environment failed.")
        if e.run([str(e.venv_python()), "-m", "pip", "install", "-r", "requirements.txt"]) != 0:
            raise InstallError("error: pip install failed. Run the installer again while online.")
        marker.parent.mkdir(parents=True, exist_ok=True)
        marker.write_text("ok\n")
        self.say(2, "venv", "done")

    def index(self):
        e, m, root = self.env, self.m, self.env.root
        path = root / INDEX_REL
        want = m["index"]["sha256"]
        if path.is_file() and sha256_file(path) == want:
            return self.say(3, "index", "already installed and matching, skipped")
        if path.is_file() and not self.repair:
            check_index(root, m)          # raises the mismatch text; only --repair replaces a file
        tmp = root / "work" / "v3" / ".fetch_index"
        shutil.rmtree(tmp, ignore_errors=True)
        e.fetch_index(tmp, m)
        sums_file = tmp / "SHA256SUMS"
        sums = parse_sha256sums(sums_file.read_text(encoding="utf-8")) if sums_file.is_file() else {}
        src = tmp / m["index"]["file"]
        got = sha256_file(src) if src.is_file() else "0" * 64
        bad_listed = [n for n, d in sums.items() if (tmp / n).is_file() and sha256_file(tmp / n) != d]
        if got != want or sums.get(m["index"]["file"]) != want or bad_listed:
            shutil.rmtree(tmp, ignore_errors=True)
            raise InstallError(msg_index_mismatch(got, want), "differs")
        path.parent.mkdir(parents=True, exist_ok=True)
        put_file(src, path)
        shutil.rmtree(tmp, ignore_errors=True)
        check_index(root, m)
        self.say(3, "index", "installed; SHA256SUMS and frozen.json agree")

    def entries(self):
        e, m, root = self.env, self.m, self.env.root
        path = root / m["entries"]["file"]
        try:
            check_entries(root, m)
            return self.say(3, "entries", "already installed and matching, skipped")
        except InstallError as err:
            if err.kind == "differs" and not self.repair:
                raise
        e.fetch_entries(path, m)
        check_entries(root, m)
        src = m["entries"]["source"]
        if e.mirror:
            came = "copied from the mirror"
        else:
            came = f"downloaded from {src['repo']} at {str(src['revision'])[:8]}"
        self.say(3, "entries", f"{came}; the hash and the tracked record agree")

    def reranker(self):
        e, m = self.env, self.m
        try:
            check_reranker(e, m)
            return self.say(4, "reranker", "already in the cache and matching, skipped")
        except InstallError as err:
            if err.kind == "differs" and not self.repair:
                raise
        _, snap = reranker_paths(e, m)
        if self.repair:
            shutil.rmtree(snap, ignore_errors=True)
        e.fetch_reranker(snap, m)
        check_reranker(e, m)
        self.say(4, "reranker", "installed; every file matches")

    def catalogues(self):
        e, m, root = self.env, self.m, self.env.root
        try:
            check_catalogues(root, m)
            return self.say(5, "catalogues", "already built and matching, skipped")
        except InstallError as err:
            if err.kind == "differs" and not self.repair:
                raise
        if self.repair:
            shutil.rmtree(root / CATALOGUES_REL, ignore_errors=True)
        e.fetch_catalogues(root / CATALOGUES_REL)
        check_catalogues(root, m)
        self.say(5, "catalogues", "built; the hash matches the release")

    def model(self):
        e, m = self.env, self.m
        bad = bad_model_files(e, m)
        if not bad:
            return self.say(6, "model", "every file matches, skipped")
        differs = [n for n, why in bad if why == "differs"]
        if differs and not self.repair:
            check_model(e, m)             # raises: delete it and run the installer again
        for n in differs:                 # --repair removes only the files that failed, then fetches them again
            (e.model_dir / n).unlink()
        e.fetch_model(m)
        check_model(e, m)
        self.say(6, "model", "downloaded; every file matches")

    def verify(self):
        e, m, root = self.env, self.m, self.env.root
        check_assets(e, m)
        if e.run([str(e.venv_python()), "-m", "kafka_sre_rag", "verify"]) != 0:
            raise InstallError("error: `python -m kafka_sre_rag verify` failed; the install is not usable.")
        info = {"manifest_sha256": hashlib.sha256(json.dumps(m, sort_keys=True).encode()).hexdigest(),
                "release": m.get("release"), "installed_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
                "python": ".".join(map(str, e.python_version())), "machine": " ".join(e.machine()),
                "model_id": MODEL_ID, "mirror": bool(e.mirror)}
        (root / INSTALLED_REL).parent.mkdir(parents=True, exist_ok=True)
        (root / INSTALLED_REL).write_text(json.dumps(info, indent=1) + "\n")
        self.say(8, "verify", f"passed; wrote {INSTALLED_REL}")


# ---- the launcher
def launch_command(m, python):
    return [str(python), "-m", "kafka_sre_rag", "chat", *m["launch"]["argv"]]


def launch_env(m, base=None):
    env = dict(os.environ if base is None else base)
    env.update(m["launch"]["env"])
    return env


def launch(env, m, execve=os.execve):
    """The offline check first; `chat` starts only when every asset is verified and the model is served."""
    check_assets(env, m)
    check_server(env)
    cmd = launch_command(m, env.venv_python())
    execve(cmd[0], cmd, launch_env(m))
