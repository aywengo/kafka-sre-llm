"""Checks, steps and messages of installer A. Standard library only (huggingface_hub is imported lazily by
the real fetcher). Everything that touches the world (downloads, subprocesses, hardware, the model server)
goes through `Env`, so the tests inject fakes and run offline with a temporary root and cache."""
import hashlib
import json
import os
import platform
import re
import shutil
import subprocess
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
# A new install reads this file. The name does not include a release version: that name is not
# decided until freeze v7c. Until the Studio job regenerates it, the file is a placeholder.
DEFAULT_MANIFEST_NAME = "manifest_m9.json"
# An install whose work/INSTALLED.json names no manifest (v4.1.0, from before that field),
# and the RE model installed beside M9 with --with-re-model.
LEGACY_MANIFEST_NAME = "manifest_v4.1.0.json"
INDEX_REL = "work/v3/chunks_s1.jsonl"
ENTRIES_REL = "work/m7/kb/entries_index.jsonl"
ENTRIES_RECORD_REL = "kafka_sre_rag/kb_entries.json"
CATALOGUES_REL = "work/m4/catalogues"
INSTALLED_REL = "work/INSTALLED.json"
MODEL_ID = "gemma-4-31b-it-4bit"
LOCK_NAME = "requirements.lock"                 # the hash lock (B53 item 4)
LOCK_MARKER = ".kafka_sre_lock_sha256"          # in .venv: the lock the venv was installed from (a finished install)
LOCK_PENDING = ".kafka_sre_lock_pending"        # in .venv: an install from this lock that did not finish (reused, not set aside)
PIP_REPORT_REL = "work/pip_report.json"
PIP_FLAGS = ["--isolated", "--require-hashes", "--only-binary", ":all:"]     # as installer/manifest.py records them
PY_MIN, PY_MAX = (3, 12), (3, 13)               # the measured package set needs 3.12 or newer; 3.13 is the measured build
MIN_MACOS = (14, 0)                             # the torch, numpy and scipy wheels of the lock are macosx_14_0
MIN_MEM_GB = 32
MIN_DISK_GB = 25
MIN_DISK_GB_MIRROR = 3          # with a mirror the model is verified in place, not copied
CATALOGUE_SOURCES = ["apache-kafka", "apache-kafka-config", "strimzi", "argo-cd", "kubernetes"]
OPTIONAL_NULL = {"/omlx_build"}  # informational; every other null in the manifest stops the installer


# The messages, the error type and the asset checks live in kafka_sre_rag/assets.py (stdlib only), one source for the
# installer and for the runtime's own check; they are re-exported here under their old names.
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
from kafka_sre_rag import assets  # noqa: E402
from kafka_sre_rag.assets import (AssetError as InstallError, WARN_NON_LOOPBACK, catalogue_hash, is_loopback,  # noqa: E402,F401
                                  msg_catalogues_mismatch, msg_catalogues_missing, msg_entries_download,
                                  msg_entries_mismatch, msg_entries_missing, msg_entries_record, msg_index_mismatch,
                                  msg_index_missing, msg_model_file, msg_model_file_missing, msg_reranker_file,
                                  msg_reranker_missing, msg_reranker_revision, msg_server_model, msg_server_unreachable,
                                  sha256_file)


# ---- messages of installer B (the dependencies, the Python and macOS range)
def msg_python(found):
    return (f"error: Python 3.12 or 3.13 is needed (found {found}). The measured package set needs Python 3.12 or newer, "
            "and a Python newer than 3.13 is not supported.")


def msg_macos(found):
    return f"error: macOS 14 or newer is needed (found {found})."


def msg_lock_missing():
    return f"error: {LOCK_NAME} is missing from this checkout. Restore it from the release tag."


def msg_pip_refused():
    return ("error: pip refused the dependencies (a hash does not match requirements.lock, or a requirement has no hash), or "
            "could not fetch them. Nothing was installed. Run the installer again while online; if pip names a hash, the "
            "package index no longer serves the file the lock was made from.")


def msg_pip_report(why):
    return f"error: the dependencies were installed, but pip's report does not match requirements.lock ({why}). Run the installer again."


def msg_venv_missing():
    return "error: the virtual environment .venv is missing. Run the installer again while online."


def msg_venv_package(name, why):
    return (f"error: the Python package {name} in .venv does not match the release lock ({why}). "
            "Run the installer with --repair while online.")


def parse_sha256sums(text):
    out = {}
    for line in text.splitlines():
        if line.strip():
            digest, _, name = line.partition("  ")
            out[name.strip()] = digest.strip()
    return out


def find_nulls(node, path=""):
    """Paths of every null in a manifest (a null is a value that was never filled)."""
    if node is None:
        return [path or "/"]
    items = node.items() if isinstance(node, dict) else enumerate(node) if isinstance(node, list) else ()
    found = []
    for k, v in items:
        found += find_nulls(v, f"{path}/{k}")
    return found


def default_manifest_path():
    """The manifest a new install reads when --manifest is omitted."""
    return HERE / DEFAULT_MANIFEST_NAME


def legacy_manifest_path():
    """manifest_v4.1.0.json: the fallback for an old record, and RE's model beside an M9 install."""
    return HERE / LEGACY_MANIFEST_NAME


def load_manifest(path=None):
    """Fail closed: an unfilled value is a refusal, never a skipped check.

    With no path, this is the manifest a new install reads (manifest_m9.json). An old v4.1.0
    record that names no manifest is manifest_for_installed's fallback, not this default."""
    m = json.loads(Path(path or default_manifest_path()).read_text(encoding="utf-8"))
    nulls = [p for p in find_nulls(m) if p not in OPTIONAL_NULL]
    if nulls:
        raise InstallError("error: the release manifest is not filled in (" + ", ".join(nulls[:5]) +
                           "); it is generated by installer/manifest.py from the verified assets of the release.")
    return m


def is_m9(m):
    """Schema 2 is the M9 release. Schema 1 (v4.1.0 and the tests' fixtures) stays on the path below."""
    return isinstance(m, dict) and m.get("schema") == 2


def model_id_of(m):
    """The model the server must serve. Schema 1 keeps the constant; schema 2 reads the manifest (ruling C3)."""
    if is_m9(m):
        return m["model"]["omlx_model_id"]
    return MODEL_ID


def configure_env(env, m, explicit_model_dir=False):
    """Schema 2's default model folder is models/<omlx_model_id>. A mirror still verifies the model in place,
    and an explicit --model-dir is left as the caller set it. Schema 1 is untouched."""
    if explicit_model_dir or env.mirror is not None or not is_m9(m):
        return
    env.model_dir = env.root / "models" / m["model"]["omlx_model_id"]


def index_m9_spec(m):
    """The label-shaped block check_index_m9 reads, taken from the manifest's index_m9 and v3 index blocks."""
    b, pin = m["index_m9"], m["index_m9"]["pin_file"]
    return {"path": b["install_to"], "sha256": b["sha256"], "chunks": b["chunks"], "header_format": b["header_format"],
            "pin_file": {"path": pin["install_to"], "sha256": pin["sha256"]},
            "base": {"path": m["index"]["install_to"], "sha256": m["index"]["sha256"]}}


def frames_spec(m):
    """The label-shaped block check_frames_pinned reads. Off, or a block that is neither on nor off, is passed through."""
    fr = m.get("frames")
    if not isinstance(fr, dict) or fr.get("enabled") is not True:
        return fr
    install_to = str(fr["install_to"]).rstrip("/")
    record = fr["record"]
    rec_rel = record if "/" in str(record) else install_to + "/" + record
    return {"enabled": True, "record": rec_rel, "record_sha256": fr["record_sha256"], "file_sha256": fr["sha256"],
            "count": fr["count"], "rules_version": fr["rules_version"], "schema_sha256": fr["schema_sha256"]}


def named_manifest_path(root):
    """The manifest path work/INSTALLED.json records, or None when the record names none (a v4.1.0 install)."""
    try:
        rec = json.loads((Path(root) / INSTALLED_REL).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    named = rec.get("manifest") if isinstance(rec, dict) else None
    if not isinstance(named, str) or not named.strip():
        return None
    path = Path(named)
    if not path.is_absolute():
        path = Path(root) / named
    return path


def manifest_for_installed(root, explicit=None):
    """check and launch: an explicit --manifest wins. Otherwise the manifest INSTALLED.json names.
    When that record names none (a v4.1.0 install that predates the field), load manifest_v4.1.0.json.
    That fallback is never the M9 manifest."""
    if explicit is not None:
        return load_manifest(explicit)
    named = named_manifest_path(root)
    if named is None:
        return load_manifest(legacy_manifest_path())
    return load_manifest(named)


def record_manifest_name(root, path):
    """A path to store in INSTALLED.json: relative to the checkout when it lives there."""
    if not path:
        return None
    raw = Path(path)
    if not raw.is_absolute():
        raw = Path(root) / raw
    try:
        return raw.resolve().relative_to(Path(root).resolve()).as_posix()
    except (OSError, ValueError):
        return str(raw)


def manifest_release_filename(release):
    """The only name verify, labels.release_block() and /healthz load: installer/manifest_<release>.json."""
    return "manifest_%s.json" % release


def release_file_name_ok(name, m):
    """A releasable manifest's file name is manifest_<its release>.json.

    A manifest that is not releasable (the placeholder, and v4.0.1's form) may keep another name.
    The committed default passes today because it is a placeholder, and it passes later only when
    the regeneration commit names the file for the release it writes."""
    from installer import manifest as gen
    if gen.release_problems(m):
        return True
    return name == manifest_release_filename(m.get("release"))


def msg_releasable_manifest_path(release):
    return ("error: a releasable install must use installer/%s, because verify, "
            "labels.release_block() and /healthz look up the installed manifest only by that name."
            % manifest_release_filename(release))


def guard_releasable_install(root, path, m):
    """A real install of a releasable manifest must be <root>/installer/manifest_<release>.json.

    Called before anything is downloaded or written. A dry run never reaches it. A manifest that
    is not releasable is left to the checks that already refuse it (the placeholder's nulls) or
    that already install it (v4.0.1's form, from whatever path the caller passed). v4.1.0 is
    releasable and already lives at that name, so installing that file is unchanged."""
    from installer import manifest as gen
    if gen.release_problems(m):
        return
    release = m.get("release")
    want = (Path(root) / "installer" / manifest_release_filename(release)).resolve()
    got = Path(path).resolve() if path else None
    if got != want:
        raise InstallError(msg_releasable_manifest_path(release))


def re_manifest_path():
    """The v4.1.0 manifest, used only when --with-re-model asks for RE's model beside an M9 install."""
    return legacy_manifest_path()


def check_release_setting(env, m):
    """Schema 2, at check only: exit 2 when REL differs from the effective default of configuration M9.

    The effective default is the label record's gate when both of its values are filled, otherwise the
    literal ("annotate", "measured"). The fallback is a literal because this file is stdlib-only, and
    importing labels pulls in yaml. A difference from the label with no Owner decision is also a
    difference. Schema 1 has no release setting and is not checked."""
    if not is_m9(m):
        return
    path = Path(env.root) / "kafka_sre_rag" / "label_m9.json"
    try:
        defn = json.loads(path.read_text(encoding="utf-8"))
        gate = defn["gate"]
        lab = (gate.get("mode"), gate.get("retry_rule"))
    except (OSError, ValueError, KeyError, TypeError, AttributeError):
        raise InstallError("error: the release manifest has a gate setting, but the label M9 record cannot be read")
    eff = lab if lab[0] is not None and lab[1] is not None else ("annotate", "measured")
    block = m.get("safety_gate") if isinstance(m.get("safety_gate"), dict) else {}
    rel = (block.get("mode"), block.get("retry_rule"))
    owner = block.get("owner_decision")
    decided = isinstance(owner, str) and owner.strip() != ""
    refused = rel != lab and not decided
    if rel != eff or refused:
        raise InstallError("error: the release setting differs from the effective default of configuration M9.")


def _m9_builder():
    """scripts/build_m9_index.py, loaded from this installer. The file is importable; scripts/ is not a package."""
    import importlib.util
    path = ROOT / "scripts" / "build_m9_index.py"
    mod = sys.modules.get("build_m9_index")
    if mod is None:
        spec = importlib.util.spec_from_file_location("build_m9_index", path)
        mod = importlib.util.module_from_spec(spec)
        sys.modules["build_m9_index"] = mod
        spec.loader.exec_module(mod)
    return mod


def derive_m9_index(index_path, expected_sha256, sources_yaml, out_dir):
    """Derive the M9 index from the verified v3 file. Nothing is downloaded (the Architect's A7)."""
    mod = _m9_builder()
    try:
        return mod.build_index(index_path, expected_sha256, sources_yaml, out_dir=out_dir)
    except mod.BuildError as err:
        raise InstallError("error: the M9 index could not be derived (%s). Run the installer with --repair while online."
                           % err, "differs")
    except FileNotFoundError:
        raise InstallError("error: the M9 index could not be derived (a source file is missing). "
                           "Run the installer again while online.", "missing")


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


# ---- the lock: parsing, pip's report, the offline check of the venv
def norm_name(name):
    return re.sub(r"[-_.]+", "-", name).lower()


def parse_lock(text):
    """{normalised name: (name, version, set of sha256)} of a hash lock. Comment lines are skipped; a line that is not
    `name==version` with --hash=sha256 pieces is refused (the lock is read fail-closed)."""
    out, logical = {}, ""
    for raw in text.splitlines():
        if logical == "" and raw.lstrip().startswith("#"):
            continue
        if raw.rstrip().endswith("\\"):
            logical += " " + raw.rstrip()[:-1]
            continue
        toks = (logical + " " + raw).split()
        logical = ""
        if not toks:
            continue
        m = re.fullmatch(r"([A-Za-z0-9][A-Za-z0-9._-]*)==([A-Za-z0-9][A-Za-z0-9._+!-]*)", toks[0])
        hashes = {t[len("--hash=sha256:"):] for t in toks[1:] if re.fullmatch(r"--hash=sha256:[0-9a-f]{64}", t)}
        if not m or not hashes or len(hashes) != len(toks) - 1:
            raise InstallError(f"error: {LOCK_NAME} is not a hash lock (line {toks[0]!r}). Restore it from the release tag.")
        out[norm_name(m[1])] = (m[1], m[2], hashes)
    return out


def read_lock(root):
    path = Path(root) / LOCK_NAME
    if not path.is_file():
        raise InstallError(msg_lock_missing())
    return parse_lock(path.read_text(encoding="utf-8"))


def pip_report_wheels(path, lock):
    """[(name, version, sha256)] of what pip's --report says it installed, and the problems: a package the lock does not hold,
    another version, or a wheel whose sha256 is not one of the lock's for it."""
    try:
        data = json.loads(Path(path).read_text(encoding="utf-8"))
        items = data["install"]
    except (OSError, ValueError, KeyError, TypeError):
        return [], ["pip wrote no usable installation report"]
    wheels, bad = [], []
    for it in items:
        try:
            name, version = it["metadata"]["name"], it["metadata"]["version"]
            info = it["download_info"]["archive_info"]
            digest = (info.get("hashes") or {}).get("sha256") or str(info.get("hash", "")).partition("sha256=")[2]
        except (KeyError, TypeError, AttributeError):
            bad.append("an entry of the report has no name, version or hash")
            continue
        ent = lock.get(norm_name(name))
        if ent is None or ent[1] != version:
            bad.append(f"{name}=={version} is not in the lock")
        elif digest not in ent[2]:
            bad.append(f"{name}=={version}: the installed wheel's sha256 is not in the lock")
        wheels.append((name, version, digest))
    return wheels, bad


def site_packages(root):
    found = sorted((Path(root) / ".venv" / "lib").glob("python3.*/site-packages"))
    return found[0] if found else None


def record_problem(sp, dist_info):
    """None, or why the files of one installed distribution differ from its RECORD (sha256 of each recorded file)."""
    import base64
    import csv
    rec = dist_info / "RECORD"
    if not rec.is_file():
        return "no RECORD"
    with open(rec, newline="", encoding="utf-8") as f:
        for row in csv.reader(f):
            if len(row) < 2 or not row[1].startswith("sha256=") or row[0].startswith("..") or row[0].endswith(".pyc") \
                    or "__pycache__" in row[0]:
                continue
            p = sp / row[0]
            if not p.is_file():
                return f"{row[0]} is missing"
            h = hashlib.sha256()
            with open(p, "rb") as g:
                for block in iter(lambda: g.read(1 << 20), b""):
                    h.update(block)
            if base64.urlsafe_b64encode(h.digest()).rstrip(b"=").decode() != row[1][len("sha256="):]:
                return f"{row[0]} differs from its RECORD"
    return None


def venv_problems(root):
    """[(package, why)] of the venv against the lock, offline: the installed distributions equal the lock by name and version
    (pip excepted), nothing extra and nothing missing, and every recorded file matches its RECORD; also the wheel hashes
    that work/INSTALLED.json recorded from pip's report must all be in the lock."""
    root = Path(root)
    lock = read_lock(root)
    sp = site_packages(root)
    if sp is None:
        raise InstallError(msg_venv_missing())
    have = {}
    for d in sorted(sp.glob("*.dist-info")):
        name, _, version = d.name[:-len(".dist-info")].rpartition("-")
        if norm_name(name) != "pip":
            have[norm_name(name)] = (name, version, d)
    bad = []
    for key, (name, version, hashes) in sorted(lock.items()):
        if key not in have:
            bad.append((name, "not installed"))
        elif have[key][1] != version:
            bad.append((name, f"version {have[key][1]} instead of {version}"))
        else:
            why = record_problem(sp, have[key][2])
            if why:
                bad.append((name, why))
    bad += [(have[k][0], "not in the lock") for k in sorted(have) if k not in lock]
    try:
        rec = json.loads((root / INSTALLED_REL).read_text(encoding="utf-8"))
        for name, digest in sorted((rec.get("wheels") or {}).items()):
            ent = lock.get(norm_name(name))
            if ent is None or digest not in ent[2]:
                bad.append((name, "the wheel recorded at install is not in the lock"))
    except (OSError, ValueError, AttributeError):
        pass
    return bad


def check_venv(env):
    bad = env.venv_problems()
    if bad:
        raise InstallError(msg_venv_package(*bad[0]), "differs")


def lock_requirement_text(lock, key):
    name, version, hashes = lock[key]
    return f"{name}=={version} " + " ".join(f"--hash=sha256:{h}" for h in sorted(hashes)) + "\n"


def base_python():
    """The interpreter a new venv is made from: when this process runs inside .venv (which may be set aside a moment later)
    that is the interpreter the venv was made from, never the venv's own."""
    return getattr(sys, "_base_executable", None) or sys.executable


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

    def macos_version(self):
        """(major, minor) of macOS, or () when unknown (not a Mac)."""
        v = platform.mac_ver()[0]
        try:
            return tuple(int(x) for x in v.split(".")[:2]) if v else ()
        except ValueError:
            return ()

    def venv_problems(self):
        return venv_problems(self.root)

    def venv_python(self):
        return self.root / ".venv" / "bin" / "python"

    def run(self, cmd, cwd=None, env=None):
        return subprocess.run(cmd, cwd=cwd or self.root, env=env).returncode

    def list_models(self):
        """GET <OMLX_URL>/models with the standard library (works before the venv exists). The URL and the key
        are never printed."""
        return assets.list_models()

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

    def fetch_frames(self, dest, m):
        """The frames file and its record: from the mirror's frames/ folder, or the pinned dataset. The caller checks them.
        Tests mock this, or pass a mirror; nothing here runs unless the frames are on."""
        fr, src = m["frames"], m["frames"]["source"]
        dest = Path(dest)
        dest.mkdir(parents=True, exist_ok=True)
        names = [fr["file"], fr["record"]]
        folder_name = src.get("folder") or "frames"
        if self.mirror:
            folder = self.mirror / folder_name
            if not folder.is_dir():
                raise InstallError("error: the mirror has no %s/ folder." % folder_name, "missing")
            for name in names:
                f = folder / name
                if not f.is_file():
                    raise InstallError("error: %s is missing. Run the installer again while online." % name, "missing")
                put_file(f, dest / name)
            return
        tmp = dest.parent / ".fetch_frames"
        shutil.rmtree(tmp, ignore_errors=True)
        try:
            from huggingface_hub import snapshot_download
            snapshot_download(src["repo"], repo_type=src.get("repo_type") or "dataset", revision=src["revision"],
                              local_dir=str(tmp))
        except Exception:
            shutil.rmtree(tmp, ignore_errors=True)
            raise InstallError("error: the frames could not be downloaded from the dataset %s at revision %s. "
                               "Check the network connection and run the installer again while online."
                               % (src["repo"], str(src["revision"])[:8]), "missing")
        try:
            for name in names:
                f = tmp / folder_name / name
                if not f.is_file():
                    f = tmp / name
                if not f.is_file():
                    raise InstallError("error: %s is missing. Run the installer again while online." % name, "missing")
                put_file(f, dest / name)
        finally:
            shutil.rmtree(tmp, ignore_errors=True)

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


# ---- checks: None when fine, else InstallError with the section-4 text (implemented in kafka_sre_rag/assets.py)
check_index = assets.check_index
check_entries = assets.check_entries
check_catalogues = assets.check_catalogues


def reranker_paths(env, m):
    return assets.reranker_repo_dir(env.hf_cache, m)


def check_reranker(env, m):
    assets.check_reranker(env.hf_cache, m)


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


def check_server(env, m=None):
    mid = model_id_of(m) if m is not None else MODEL_ID
    if mid not in env.list_models():
        raise InstallError(msg_server_model(mid))


def check_assets(env, m):
    """The offline check of every asset, in the order of the plan. The runtime's `verify` is not enough: it
    passes with no reranker cache and no catalogues, and it exits 1 on a mismatch.

    Schema 2 adds the derived M9 index, the frames and the ontology. check_ontology is hash-only and lives in
    kafka_sre_rag/assets.py, which imports only the standard library, so it runs under the system Python before
    .venv exists. check_frames_pinned imports kb_frames lazily; that import tree is the standard library too
    (assets.py records why)."""
    check_venv(env)
    check_index(env.root, m)
    if is_m9(m):
        assets.check_index_m9(env.root, index_m9_spec(m))
    check_entries(env.root, m)
    if is_m9(m):
        assets.check_frames_pinned(env.root, frames_spec(m))
    check_reranker(env, m)
    check_catalogues(env.root, m)
    check_model(env, m)
    if is_m9(m):
        assets.check_ontology(env.root, m["ontology"]["provenance_sha256"])


# ---- the installer
class Installer:
    def __init__(self, env, manifest, out=None, repair=False, after_venv=None, manifest_path=None, with_re_model=False):
        self.env, self.m, self.repair = env, manifest, repair
        self.manifest_path, self.with_re_model = manifest_path, with_re_model
        self.venv_rebuilt = False     # True when this run made a new .venv: the process must re-execute under it
        self.out = out or (lambda text: print(text, flush=True))      # a line per step, at once, also into a pipe
        self.after_venv = after_venv      # the CLI re-executes under .venv/bin/python here (huggingface_hub lives there)

    def plan(self):
        if is_m9(self.m):
            return self.plan_m9()
        return self.plan_re()

    def plan_re(self):
        m = self.m
        unset = "(filled in at release)"
        r8 = lambda k: str(m[k]["revision"])[:8] if m[k]["revision"] else unset
        repo = lambda k: m[k]["repo"] or unset
        es = m["entries"]["source"]
        entries_src = f"{es.get('repo') or unset} (dataset) at {str(es['revision'])[:8] if es.get('revision') else unset}"
        return [
            f"preflight: Apple Silicon, macOS >= {MIN_MACOS[0]}, memory >= {MIN_MEM_GB} GB, free disk >= {MIN_DISK_GB} GB, "
            "Python 3.12 or 3.13, oMLX reachable at OMLX_URL (a warning when it is not on this machine)",
            f"venv: .venv and pip install --require-hashes --only-binary :all: -r {LOCK_NAME} (every wheel's sha256 is checked; "
            "an earlier .venv is set aside, not deleted)",
            f"index: {m['index']['repo']} (dataset) at {r8('index')} -> {INDEX_REL}; SHA256SUMS and the frozen.json hash checked; "
            f"the fact entries index (--kb-entries): {entries_src} -> {ENTRIES_REL}, sha256 and record checked (from --mirror: its entries/ folder)",
            f"reranker: {repo('reranker')} at {r8('reranker')} into the Hugging Face cache; every file checked",
            f"catalogues: fetch_sources.py, fetch_catalogue_sources.py, build_catalogues.py -> {CATALOGUES_REL}; hash checked",
            f"model: {repo('model')} at {r8('model')}; every file's sha256 checked",
            f"server: the model list of oMLX must serve {MODEL_ID} (loading it in oMLX is your step)",
            f"verify: python -m kafka_sre_rag verify, then {INSTALLED_REL}",
            "launcher: ./kafka-sre.sh (offline variables set; chat with the flags of configuration RE)",
        ]

    def plan_m9(self):
        """Nine lines, the same count as v4.1.0. Nulls print as not yet filled so a dry run of the template works."""
        m = self.m
        unset = "(filled in at release)"

        def rev(block):
            r = (m.get(block) or {}).get("revision") if isinstance(m.get(block), dict) else None
            return str(r)[:8] if r else unset

        def repo(block):
            r = (m.get(block) or {}).get("repo") if isinstance(m.get(block), dict) else None
            return r or unset

        model = m.get("model") if isinstance(m.get("model"), dict) else {}
        mem = model.get("min_memory_gb") or MIN_MEM_GB
        disk = model.get("min_disk_gb") or MIN_DISK_GB
        mid = model.get("omlx_model_id") or unset
        gate = m.get("safety_gate") if isinstance(m.get("safety_gate"), dict) else {}
        mode = gate.get("mode") or unset
        rule = gate.get("retry_rule") or unset
        fr = m.get("frames") if isinstance(m.get("frames"), dict) else {}
        if fr.get("enabled") is False:
            frames = "frames: off (pinned off)"
        elif fr.get("enabled") is True:
            frames = "frames fetched from the pinned source and checked"
        else:
            frames = "frames (filled in at release)"
        return [
            f"preflight: Apple Silicon, macOS >= {MIN_MACOS[0]}, memory >= {mem} GB, free disk >= {disk} GB, "
            f"Python 3.12 or 3.13, oMLX reachable at OMLX_URL, model {mid}",
            f"venv: .venv and pip install --require-hashes --only-binary :all: -r {LOCK_NAME} (every wheel's sha256 is checked; "
            "an earlier .venv is set aside, not deleted)",
            f"index: v3 {repo('index')} (dataset) at {rev('index')} -> {INDEX_REL}, then the M9 index derived by "
            f"scripts/build_m9_index.py into work/m9/index/ (never downloaded); entries as in v4.1.0; {frames}",
            f"reranker: {repo('reranker')} at {rev('reranker')} into the Hugging Face cache; every file checked",
            f"catalogues: fetch_sources.py, fetch_catalogue_sources.py, build_catalogues.py -> {CATALOGUES_REL}; hash checked",
            f"model: {repo('model')} at {rev('model')} ({model.get('build') or 'DWQ-4'}); every file's sha256 checked",
            f"server: the model list of oMLX must serve {mid} (loading it in oMLX is your step)",
            f"verify: python -m kafka_sre_rag verify, then check_ontology, then {INSTALLED_REL}",
            f"launcher: ./kafka-sre.sh (offline variables set; chat with the flags of configuration M9; "
            f"safety gate {mode}, {rule})",
        ]

    def say(self, n, name, text):
        self.out(f"[{n}/9] {name}: {text}")

    def run(self):
        guard_releasable_install(self.env.root, self.manifest_path, self.m)
        self.preflight()
        self.venv()
        if self.after_venv:
            self.after_venv()
        self.index()
        if is_m9(self.m):
            self.index_m9()
        self.entries()
        if is_m9(self.m):
            self.frames()
        self.reranker()
        self.catalogues()
        self.model()
        if self.with_re_model and is_m9(self.m):
            self.install_re_model()
        mid = model_id_of(self.m)
        check_server(self.env, self.m)
        self.say(7, "server", f"{mid} is served")
        self.verify()
        self.say(9, "launcher", "run ./kafka-sre.sh to open the chat (the network is not used after setup)")
        return 0

    def _floors(self):
        """Schema 1: the constants, including the smaller disk floor when a mirror verifies the model in place.
        Schema 2: the manifest's model block (memory and the model's name). A mirror verifies the model in place
        and does not copy it, so the smaller disk floor applies on schema 2 as well."""
        if not is_m9(self.m):
            need = MIN_DISK_GB_MIRROR if self.env.mirror else MIN_DISK_GB
            return MIN_MEM_GB, need, MODEL_ID
        model = self.m["model"]
        need = MIN_DISK_GB_MIRROR if self.env.mirror else model["min_disk_gb"]
        return model["min_memory_gb"], need, model["omlx_model_id"]

    def preflight(self):
        e = self.env
        system, arch = e.machine()
        if (system, arch) != ("Darwin", "arm64"):
            raise InstallError(f"error: this installer needs a Mac with Apple Silicon (found {system} {arch}).")
        mac = tuple(e.macos_version())
        if mac and mac < MIN_MACOS:
            raise InstallError(msg_macos(".".join(map(str, mac))))
        mem_gb, need, model_name = self._floors()
        if e.memory_gb() < mem_gb - 0.5:
            raise InstallError(f"error: {mem_gb} GB of memory or more is needed for {model_name} "
                               f"(found {e.memory_gb():.0f} GB).")
        if e.free_disk_gb(e.root) < need:
            raise InstallError(f"error: at least {need} GB of free disk is needed (found {e.free_disk_gb(e.root):.0f} GB).")
        py = tuple(e.python_version())
        if not (PY_MIN <= py[:2] <= PY_MAX):
            raise InstallError(msg_python(".".join(map(str, py))))
        url = os.environ.get("OMLX_URL")
        if url and not is_loopback(url):
            self.out(WARN_NON_LOOPBACK)
        e.list_models()          # reachable at all; whether it serves the model is step 7
        self.say(1, "preflight", "ok")

    def set_aside(self):
        """.venv -> .venv.prev-<time>: kept, never deleted."""
        root = self.env.root
        stamp = time.strftime("%Y%m%d-%H%M%S")
        target, n = root / f".venv.prev-{stamp}", 1
        while target.exists():
            n += 1
            target = root / f".venv.prev-{stamp}-{n}"
        os.rename(root / ".venv", target)
        return target

    def venv(self):
        e, root = self.env, self.env.root
        lock = read_lock(root)                                 # refuses a missing or malformed lock before anything is touched
        want = sha256_file(root / LOCK_NAME)
        venv = root / ".venv"
        marker, pending = venv / LOCK_MARKER, venv / LOCK_PENDING
        if marker.is_file() and marker.read_text().strip() == want:
            if self.repair:
                return self.repair_venv(lock)
            return self.say(2, "venv", f"already done for the lock {want[:12]}, skipped")
        kept = ""
        if venv.exists() and not (pending.is_file() and pending.read_text().strip() == want):
            kept = f"; the earlier .venv is kept as {self.set_aside().name}"       # an A install, an older lock, or a venv of unknown origin
            self.venv_rebuilt = True
        if not e.venv_python().exists():
            if e.run([base_python(), "-m", "venv", ".venv"]) != 0:
                raise InstallError("error: creating the virtual environment failed.")
            self.venv_rebuilt = True
        marker.parent.mkdir(parents=True, exist_ok=True)
        pending.write_text(want + "\n")
        report = root / PIP_REPORT_REL
        report.parent.mkdir(parents=True, exist_ok=True)
        if report.exists():
            report.unlink()
        if e.run([str(e.venv_python()), "-m", "pip", "install", *PIP_FLAGS, "--report", PIP_REPORT_REL, "-r", LOCK_NAME]) != 0:
            raise InstallError(msg_pip_refused())
        wheels, bad = pip_report_wheels(report, lock)
        if bad:
            raise InstallError(msg_pip_report("; ".join(bad[:3])))
        marker.write_text(want + "\n")
        pending.unlink()
        self.say(2, "venv", f"done: {len(wheels)} wheels installed from {LOCK_NAME} ({want[:12]}); each one's sha256 is in the lock{kept}")

    def repair_venv(self, lock):
        """--repair: reinstall only the packages that fail the offline check, each with its own hashes (--require-hashes);
        a package that is not in the lock is uninstalled."""
        e, root = self.env, self.env.root
        bad = e.venv_problems()
        for name, why in bad:
            key, tmp = norm_name(name), None
            if key in lock:
                tmp = root / "work" / f".repair_{key}.lock"
                tmp.parent.mkdir(parents=True, exist_ok=True)
                tmp.write_text(lock_requirement_text(lock, key))
                cmd = [str(e.venv_python()), "-m", "pip", "install", *PIP_FLAGS, "--force-reinstall", "--no-deps",
                       "-r", str(tmp.relative_to(root))]
            else:
                cmd = [str(e.venv_python()), "-m", "pip", "uninstall", "-y", name]
            try:
                rc = e.run(cmd)
            finally:
                if tmp is not None and tmp.exists():
                    tmp.unlink()
            if rc != 0:
                raise InstallError(msg_pip_refused())
        if bad and e.venv_problems():
            check_venv(e)
        self.say(2, "venv", "every package matches the lock" if not bad else
                 f"repaired {len(bad)} package(s): {', '.join(n for n, _ in bad)}")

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

    def index_m9(self):
        """Derive the M9 index from the v3 file that step 3 just verified. --repair redoes only this part."""
        root, m = self.env.root, self.m
        spec = index_m9_spec(m)
        try:
            assets.check_index_m9(root, spec)
            return self.say(3, "index", "M9 index already derived and matching, skipped")
        except InstallError as err:
            if err.kind == "" or (err.kind == "differs" and not self.repair):
                raise
        derive_m9_index(root / INDEX_REL, m["index"]["sha256"], root / "sources.yaml", root / "work" / "m9" / "index")
        assets.check_index_m9(root, spec)
        self.say(3, "index", "M9 index derived by scripts/build_m9_index.py from the verified v3 file")

    def frames(self):
        """Frames on: fetch or copy, then check_frames_pinned. Frames off: one line, and nothing is fetched.
        --repair replaces only the frames files."""
        e, m, root = self.env, self.m, self.env.root
        spec = frames_spec(m)
        if isinstance(spec, dict) and spec.get("enabled") is False:
            assets.check_frames_pinned(root, spec)
            self.out("[3/9] frames: off (pinned off)")
            return
        try:
            assets.check_frames_pinned(root, spec)
            return self.say(3, "frames", "already installed and matching, skipped")
        except InstallError as err:
            if err.kind == "" or (err.kind != "missing" and not self.repair):
                raise
        dest = root / m["frames"]["install_to"]
        if self.repair:
            for name in (m["frames"].get("file"), m["frames"].get("record")):
                if not name:
                    continue
                p = dest / name
                if p.is_file() or p.is_symlink():
                    p.unlink()
        e.fetch_frames(dest, m)
        assets.check_frames_pinned(root, frames_spec(m))
        if e.mirror:
            came = "copied from the mirror"
        else:
            src = m["frames"]["source"]
            came = "downloaded from %s at %s" % (src["repo"], str(src["revision"])[:8])
        self.say(3, "frames", "%s; check_frames_pinned passed" % came)

    def install_re_model(self):
        """RE's model, only when asked. The M9 model stays the one step 6 already installed.

        A mirror verifies the M9 model in place and does not fetch, so --with-re-model is refused before any
        file is touched. A differing file is refused the same way as step 6 when --repair is off, including
        when another file of the same model is missing."""
        if self.env.mirror:
            raise InstallError("error: --with-re-model cannot be used with --mirror. "
                               "A mirror verifies the model in place and does not fetch RE's model.")
        re_m = load_manifest(re_manifest_path())
        saved = self.env.model_dir
        self.env.model_dir = self.env.root / "models" / re_m["model"]["omlx_model_id"]
        try:
            bad = bad_model_files(self.env, re_m)
            differs = [n for n, why in bad if why == "differs"]
            if differs and not self.repair:
                check_model(self.env, re_m)             # raises: delete it and run the installer again
            if bad:
                for n in differs:
                    (self.env.model_dir / n).unlink()
                self.env.fetch_model(re_m)
                check_model(self.env, re_m)
        finally:
            self.env.model_dir = saved
        self.say(6, "model", "RE model installed on request")

    def verify(self):
        e, m, root = self.env, self.m, self.env.root
        check_assets(e, m)
        if e.run([str(e.venv_python()), "-m", "kafka_sre_rag", "verify"]) != 0:
            raise InstallError("error: `python -m kafka_sre_rag verify` failed; the install is not usable.")
        info = {"manifest_sha256": hashlib.sha256(json.dumps(m, sort_keys=True).encode()).hexdigest(),
                "release": m.get("release"), "installed_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
                "python": ".".join(map(str, e.python_version())), "machine": " ".join(e.machine()),
                "model_id": MODEL_ID, "mirror": bool(e.mirror), "lock_sha256": sha256_file(root / LOCK_NAME)}
        named = record_manifest_name(root, self.manifest_path)
        if named:
            info["manifest"] = named
        if is_m9(m):
            fr = m.get("frames") if isinstance(m.get("frames"), dict) else {}
            gate = m["safety_gate"]
            info.update(config=m.get("config"), model_id=m["model"]["omlx_model_id"],
                        frames=fr.get("enabled") is True,
                        safety_gate={"mode": gate["mode"], "retry_rule": gate["retry_rule"]},
                        label_sha256=m["label"]["definition_sha256"],
                        runtime_commit=m["runtime"]["commit"])
        wheels, _ = pip_report_wheels(root / PIP_REPORT_REL, read_lock(root))
        if wheels:
            info["wheels"] = {n: h for n, _, h in sorted(wheels)}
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
    """The offline check first; `chat` starts only when every asset is verified and the model is served.
    Under configuration M9 a set KSRE_ONTOLOGY_PATH refuses the launch (the Architect's A5). The argv and the
    environment come from the manifest's launch block."""
    if is_m9(m) and os.environ.get("KSRE_ONTOLOGY_PATH"):
        raise InstallError("error: KSRE_ONTOLOGY_PATH is set: under --config M9 the ontology is the pinned copy in "
                           "kafka_sre_rag/ontology (A5); unset it")
    check_assets(env, m)
    check_server(env, m)
    cmd = launch_command(m, env.venv_python())
    execve(cmd[0], cmd, launch_env(m))
