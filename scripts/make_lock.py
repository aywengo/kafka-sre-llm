#!/usr/bin/env python3
"""Generate and check requirements.lock, the hash lock of installer B (item 4 of runs/m7/reports/b42_installer_b_plan.md).

The lock holds the package versions of the measured environment (the host's .venv, `pip freeze --all` without pip) and, for each
pinned release, the sha256 of every wheel that pip can install on macOS arm64 with CPython 3.12 or 3.13, plus the pure-Python wheels;
no source distribution. The installer runs `pip install --isolated --require-hashes --only-binary :all: -r requirements.lock`.
There is no resolver: no version can drift from the measured set. The hashes come from PyPI's JSON API
(`<index>/pypi/<name>/<version>/json`); no wheel is downloaded.

  generate --venv-python PY --out requirements.lock [--cache-dir DIR] [--index-url URL]
      Reads `pip freeze --all` of the environment of PY, fetches the 67 release documents, writes the lock and prints the coverage:
      per package the number of installable wheels for 3.12 and for 3.13 (macOS 14 and newer), and any package whose wheels need a
      macOS newer than 14 or that has no wheel for a Python. A package with no wheel for either Python stops the run (exit 3, nothing
      written): the lock does not guess. Stdlib only. Deterministic: no date, no path, sorted.
  check --lock requirements.lock --venv-python PY [--requirements requirements.txt] [--pypi] [--cache-dir DIR]
      1. the lock's syntax (name==version, at least one --hash=sha256, no option or index lines, a `# wheel:` comment per hash);
      2. its names and versions against the environment of PY: equal, nothing extra, nothing missing (pip excepted);
      3. the dependency closure of requirements.txt, computed from PY's installed metadata with the markers evaluated for 3.12 and for
         3.13, against the lock's names (needs `packaging` in PY);
      4. with --pypi: every package's wheel set and hashes regenerated from the index and compared with the lock.
      Exit 0 only if every part passes.
  uv-check --lock requirements.lock [--uv PATH] [--cache-dir DIR] [--python-platform P]
      Optional cross-check with uv (a resolver; run with the lock's pins as constraints): `uv pip compile --generate-hashes` for
      3.12 and 3.13 on this machine's platform (macOS arm64); the names and versions must equal the lock's and the lock's hashes must be a subset of
      uv's. Skipped with a message when uv is not installed (it is never installed here). Reads package metadata from the index.

Nothing here installs a package or writes outside --out and the cache folder.
"""
import argparse
import json
import re
import shutil
import subprocess
import sys
import urllib.request
from pathlib import Path

PYTHONS = ("3.12", "3.13")
MIN_MACOS = (14, 0)                       # the preflight's minimum (decision D3)
DEFAULT_INDEX = "https://pypi.org"
USER_AGENT = "make_lock/1 (hash lock generator; read-only metadata requests)"
HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
WHEEL_RE = re.compile(r"^(?P<name>[^-]+)-(?P<ver>[^-]+)(?:-(?P<build>\d[^-]*))?-(?P<py>[^-]+)-(?P<abi>[^-]+)-(?P<plat>[^-]+)\.whl$")
MAC_RE = re.compile(r"^macosx_(\d+)_(\d+)_(arm64|universal2)$")
PIN_RE = re.compile(r"^([A-Za-z0-9][A-Za-z0-9._-]*)==([A-Za-z0-9][A-Za-z0-9._+!-]*)$")


class LockError(Exception):
    pass


def norm(name):
    return re.sub(r"[-_.]+", "-", name).lower()


# ---- wheels
def wheel_tags(filename):
    m = WHEEL_RE.match(filename)
    if not m:
        return None
    return set(m["py"].split(".")), set(m["abi"].split(".")), set(m["plat"].split("."))


def installs(filename, py, macos=None):
    """True if pip on macOS arm64 with CPython `py` (for example "3.13") can install this wheel; macos (a tuple) limits the
    platform tag to wheels built for that macOS or older (None: any macOS version)."""
    tags = wheel_tags(filename)
    if tags is None:
        return False
    pys, abis, plats = tags
    minor = int(py.split(".")[1])
    ok_py = False
    for t in pys:
        if t == "cp3%d" % minor:
            ok_py = ok_py or bool(abis & {"cp3%d" % minor, "abi3", "none"})
        elif re.fullmatch(r"cp3(\d+)", t) and int(t[3:]) <= minor:
            ok_py = ok_py or "abi3" in abis
        elif t == "py3" or (re.fullmatch(r"py3(\d+)", t) and int(t[3:]) <= minor):
            ok_py = ok_py or "none" in abis
    if not ok_py:
        return False
    for p in plats:
        if p == "any":
            return True
        m = MAC_RE.match(p)
        if m and (macos is None or (int(m[1]), int(m[2])) <= macos):
            return True
    return False


def lowest_macos(filename):
    """The lowest macOS tag of a wheel as a tuple, or None for a wheel with no macOS tag (pure Python)."""
    tags = wheel_tags(filename)
    vs = [(int(m[1]), int(m[2])) for p in (tags[2] if tags else ()) for m in [MAC_RE.match(p)] if m]
    return min(vs) if vs else None


def lock_files(files):
    """The (filename, sha256) pairs of a release's files that go into the lock: wheels for 3.12 or 3.13, any macOS version."""
    out = {}
    for f in files:
        fn = f.get("filename", "")
        if f.get("packagetype") == "bdist_wheel" and any(installs(fn, py) for py in PYTHONS):
            out[fn] = f["digests"]["sha256"]
    return sorted(out.items())


def coverage(files):
    """{py: (installable at macOS 14, installable at any macOS)} counts for a list of (filename, sha) pairs."""
    return {py: (sum(installs(fn, py, MIN_MACOS) for fn, _ in files), sum(installs(fn, py) for fn, _ in files)) for py in PYTHONS}


# ---- the environment
def freeze(py):
    p = subprocess.run([py, "-m", "pip", "freeze", "--all"], capture_output=True, text=True)
    if p.returncode != 0:
        raise LockError("pip freeze failed: " + " ".join(p.stderr.split())[-200:])
    pins = {}
    for line in p.stdout.splitlines():
        if not line.strip():
            continue
        m = PIN_RE.match(line.strip())
        if not m:
            raise LockError(f"pip freeze line {line!r} is not name==version (a local or editable install cannot be locked)")
        if norm(m[1]) != "pip":
            pins[norm(m[1])] = (m[1], m[2])
    return pins


# ---- the index
def fetch_release(name, version, index=DEFAULT_INDEX, cache=None):
    """The release document of PyPI's JSON API (cached in --cache-dir when given). Raises LockError."""
    cached = Path(cache) / f"{norm(name)}-{version}.json" if cache else None
    if cached is not None and cached.is_file():
        data = json.loads(cached.read_text(encoding="utf-8"))
    else:
        url = f"{index.rstrip('/')}/pypi/{norm(name)}/{version}/json"
        req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT, "Accept": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=60) as r:
                data = json.loads(r.read().decode("utf-8"))
        except Exception as e:                                   # network, 404, bad JSON: the same to the user
            raise LockError(f"cannot read the release document of {name}=={version} ({type(e).__name__})")
        if cached is not None:
            cached.parent.mkdir(parents=True, exist_ok=True)
            cached.write_text(json.dumps(data, sort_keys=True), encoding="utf-8")
    if (data.get("info") or {}).get("version") not in (version, None):
        raise LockError(f"{name}: the index answered for version {data['info']['version']}, not {version}")
    if not data.get("urls"):
        raise LockError(f"{name}=={version}: the index lists no files for this release")
    return data


# ---- the lock text
HEADER = [
    "# requirements.lock: the hash lock of this release. Generated by scripts/make_lock.py; do not edit by hand.",
    "# {n} packages at the versions of the measured environment (the Python 3.13 .venv of the measurement), each with the sha256 of",
    "# every wheel of that release that pip can install on macOS arm64 with CPython 3.12 or 3.13, and of the pure-Python wheels.",
    "# No source distribution. Installed with: pip install --isolated --require-hashes --only-binary :all: -r requirements.lock",
    "# Python 3.12 and 3.13 only (3.13 is the measured build). pip itself is not locked. The `# wheel:` lines name the files, in the",
    "# order of the hashes below them; they are comments to pip.",
]


def format_requirement(name, version, files):
    """One requirement. The file-name comments come ABOVE the requirement: pip ends a continued line at a comment, so a comment
    between two --hash pieces would cut the requirement."""
    lines = [f"# wheel: {fn}" for fn, _ in files]
    lines.append(f"{name}=={version} \\")
    lines += [f"    --hash=sha256:{h}" + (" \\" if i < len(files) - 1 else "") for i, (_, h) in enumerate(files)]
    return "\n".join(lines)


def render(entries):
    """entries: [(name, version, [(filename, sha256)])] -> the lock text."""
    entries = sorted(entries, key=lambda e: norm(e[0]))
    head = "\n".join(HEADER).format(n=len(entries))
    return head + "\n\n" + "\n\n".join(format_requirement(n, v, f) for n, v, f in entries) + "\n"


def parse(text):
    """[(name, version, [hash], [filename])]. Strict: every logical line is `name==version` with --hash=sha256:<64 hex> pieces
    and nothing else; `# wheel: <file>` comments directly above a requirement are its file names."""
    out, files, logical = [], [], ""
    for raw in text.splitlines():
        s = raw.strip()
        if logical == "":
            if s.startswith("#"):
                m = re.match(r"^# wheel: (\S+\.whl)$", s)
                if m:
                    files.append(m[1])
                elif not s.startswith("# "):
                    raise LockError(f"lock: unexpected comment {raw!r}")
                continue
            if not s:
                continue
        if raw.rstrip().endswith("\\"):
            logical += " " + raw.rstrip()[:-1]
            continue
        toks = (logical + " " + raw).split()
        logical = ""
        m = PIN_RE.match(toks[0]) if toks else None
        if not m:
            raise LockError(f"lock: {toks[0] if toks else raw!r} is not a `name==version` requirement")
        hashes = []
        for t in toks[1:]:
            h = re.fullmatch(r"--hash=sha256:([0-9a-f]{64})", t)
            if not h:
                raise LockError(f"lock: {m[1]}: {t!r} is not a --hash=sha256:<64 hex> piece")
            hashes.append(h[1])
        if not hashes:
            raise LockError(f"lock: {m[1]}=={m[2]} has no hash")
        if len(files) != len(hashes):
            raise LockError(f"lock: {m[1]}: {len(hashes)} hashes but {len(files)} `# wheel:` comments")
        out.append((m[1], m[2], hashes, files))
        files = []
    if logical.strip():
        raise LockError("lock: the file ends inside a continued line")
    return out


def lock_sha256(path):
    import hashlib
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


# ---- the closure (run under the environment's own python)
def requirement_roots(path):
    from packaging.requirements import Requirement
    roots = []
    for line in Path(path).read_text(encoding="utf-8").splitlines():
        line = line.split(" #", 1)[0].strip()
        if line and not line.startswith(("#", "-")):
            roots.append(Requirement(line))
    return roots


def closure(requirements, py):
    """Names of the packages the requirements need on CPython `py` (markers evaluated for it), from the installed metadata."""
    from importlib import metadata
    from packaging.markers import default_environment
    from packaging.requirements import Requirement
    base = default_environment()
    base.update(python_version=py, python_full_version=py + ".0")
    dists = {norm(d.metadata["Name"]): d for d in metadata.distributions()}
    done, todo, names = set(), [(norm(r.name), frozenset(r.extras)) for r in requirement_roots(requirements)], set()
    while todo:
        n, extras = todo.pop()
        if (n, extras) in done:
            continue
        done.add((n, extras))
        names.add(n)
        if n not in dists:
            raise LockError(f"closure: {n} is needed but not installed in this environment")
        for line in dists[n].requires or []:
            r = Requirement(line)
            envs = [dict(base, extra="")] + [dict(base, extra=e) for e in sorted(extras)]
            if r.marker is None or any(r.marker.evaluate(e) for e in envs):
                todo.append((norm(r.name), frozenset(r.extras)))
    return sorted(names)


def installed_tags():
    """{name: [tag triples]} of the installed distributions, from each WHEEL file (what pip installed from)."""
    from importlib import metadata
    out = {}
    for d in metadata.distributions():
        text = d.read_text("WHEEL") or ""
        out[norm(d.metadata["Name"])] = sorted(l.split(":", 1)[1].strip() for l in text.splitlines() if l.startswith("Tag:"))
    return out


# ---- commands
def cmd_generate(a):
    pins = freeze(a.venv_python)
    entries, problems, lines = [], [], []
    for key in sorted(pins):
        name, version = pins[key]
        files = lock_files(fetch_release(name, version, a.index_url, a.cache_dir)["urls"])
        cov = coverage(files)
        entries.append((name, version, files))
        tag = ""
        if not files:
            problems.append(f"{name}=={version}: no wheel for CPython 3.12 or 3.13 on macOS arm64")
            tag = "NO WHEEL"
        else:
            for py in PYTHONS:
                if cov[py][1] == 0:
                    tag += f" no wheel for {py};"
                elif cov[py][0] == 0:
                    low = min(lowest_macos(fn) for fn, _ in files if installs(fn, py))
                    tag += f" {py}: needs macOS {low[0]}.{low[1]} or newer;"
        lines.append(f"  {name}=={version}: {len(files)} wheels; 3.12: {cov['3.12'][0]} at macOS 14 ({cov['3.12'][1]} in all); "
                     f"3.13: {cov['3.13'][0]} at macOS 14 ({cov['3.13'][1]} in all){(' <- ' + tag.strip()) if tag else ''}")
    print(f"{len(entries)} packages from the environment of --venv-python (pip excluded):")
    print("\n".join(lines))
    if any(not f for _, _, f in entries):
        print("not written: " + "; ".join(problems), file=sys.stderr)
        return 3
    Path(a.out).write_text(render(entries), encoding="utf-8")
    print(f"wrote {Path(a.out).name}: {len(entries)} packages, {sum(len(f) for _, _, f in entries)} hashes, sha256 {lock_sha256(a.out)}")
    return 0


def run_in_venv(py, args):
    p = subprocess.run([py, str(Path(__file__).resolve()), *args], capture_output=True, text=True)
    if p.returncode != 0:
        raise LockError("closure helper failed: " + " ".join((p.stderr or p.stdout).split())[-300:])
    return json.loads(p.stdout)


def cmd_check(a):
    ok = True

    def report(good, text):
        nonlocal ok
        ok = ok and good
        print(("ok   " if good else "FAIL ") + text)

    lock = parse(Path(a.lock).read_text(encoding="utf-8"))
    report(True, f"syntax: {len(lock)} packages, {sum(len(h) for _, _, h, _ in lock)} hashes, every line name==version with sha256 hashes, "
                 f"a file-name comment per hash, no option or index line")
    seen = [norm(n) for n, *_ in lock]
    report(len(seen) == len(set(seen)), f"no package listed twice ({len(seen)} lines, {len(set(seen))} names)")
    pins = freeze(a.venv_python)
    mine = {norm(n): (n, v) for n, v, *_ in lock}
    eq = sorted(k for k in mine if k in pins and pins[k][1] == mine[k][1])
    diff = sorted(f"{k}: lock {mine[k][1]}, environment {pins[k][1]}" for k in mine if k in pins and pins[k][1] != mine[k][1])
    extra, missing = sorted(set(mine) - set(pins)), sorted(set(pins) - set(mine))
    report(not (diff or extra or missing) and len(eq) == len(pins),
           f"lock against the environment: {len(eq)}/{len(pins)} names and versions equal"
           + ("".join(f"; differs {d}" for d in diff) + (f"; only in the lock: {extra}" if extra else "")
              + (f"; only in the environment: {missing}" if missing else "")))
    try:
        cl = run_in_venv(a.venv_python, ["_closure", "--requirements", a.requirements])
        for py in PYTHONS:
            got = set(cl[py])
            report(got == set(mine), f"closure of {Path(a.requirements).name} for Python {py}: {len(got)} packages, "
                   f"{'equal to the lock' if got == set(mine) else 'differs: lock-only %s, closure-only %s' % (sorted(set(mine) - got), sorted(got - set(mine)))}")
    except LockError as e:
        report(False, f"closure: {e}")
    try:
        tags = run_in_venv(a.venv_python, ["_tags"])
        miss = []
        for n, v, _, files in lock:
            have = set(tags.get(norm(n), []))
            lockt = {"%s-%s-%s" % (x, y, z) for f in files for x in WHEEL_RE.match(f)["py"].split(".")
                     for y in WHEEL_RE.match(f)["abi"].split(".") for z in WHEEL_RE.match(f)["plat"].split(".")}
            if not have or not (have & lockt):
                miss.append(f"{n}=={v}: installed {sorted(have)}")
        report(not miss, f"the wheel each installed package came from (its WHEEL tag) is one of the lock's files: "
                         f"{len(lock) - len(miss)}/{len(lock)}" + (f"; not in the lock: {miss}" if miss else ""))
    except LockError as e:
        report(False, f"wheel tags: {e}")
    if a.pypi:
        bad = []
        for n, v, hashes, files in lock:
            want = lock_files(fetch_release(n, v, a.index_url, a.cache_dir)["urls"])
            if [h for _, h in want] != hashes or [f for f, _ in want] != files:
                bad.append(f"{n}=={v}")
        report(not bad, f"lock against the index: {len(lock) - len(bad)}/{len(lock)} packages have exactly the index's wheel set and hashes"
               + (f"; differ: {bad}" if bad else ""))
    else:
        print("skip the index comparison (run with --pypi)")
    return 0 if ok else 1


def cmd_uv_check(a):
    uv = a.uv or shutil.which("uv")
    if not uv or not Path(uv).exists():
        print("skipped: uv is not installed; the cross-check was not made (nothing is installed to make it)")
        return 0
    lock = parse(Path(a.lock).read_text(encoding="utf-8"))
    work = Path(a.cache_dir or ".") / "uv_check"
    work.mkdir(parents=True, exist_ok=True)
    cons = work / "constraints.txt"
    cons.write_text("".join(f"{n}=={v}\n" for n, v, *_ in lock), encoding="utf-8")
    mine = {norm(n): (v, set(h)) for n, v, h, _ in lock}
    ok = True
    for py in PYTHONS:
        out = work / f"uv_{py}.txt"
        cmd = [uv, "pip", "compile", str(a.requirements), "-c", str(cons), "--python-version", py,
               *(["--python-platform", a.python_platform] if a.python_platform else []),
               "--only-binary", ":all:", "--generate-hashes", "--no-header", "--no-annotate",
               "--cache-dir", str(work / "cache"), "-o", str(out)]
        p = subprocess.run(cmd, capture_output=True, text=True)
        if p.returncode != 0:
            print(f"FAIL uv {py}: " + " ".join(p.stderr.split())[-300:])
            ok = False
            continue
        theirs = {norm(n): (v, set(h)) for n, v, h, _ in parse_uv(out.read_text(encoding="utf-8"))}
        same = sorted(k for k in mine if k in theirs and theirs[k][0] == mine[k][0])
        subset = sorted(k for k in mine if k in theirs and mine[k][1] <= theirs[k][1])
        only_uv, only_lock = sorted(set(theirs) - set(mine)), sorted(set(mine) - set(theirs))
        good = len(same) == len(mine) == len(theirs) and len(subset) == len(mine)
        ok = ok and good
        print(f"{'ok  ' if good else 'FAIL'} uv for Python {py}: {len(same)}/{len(mine)} names and versions equal; lock hashes a subset of "
              f"uv's for {len(subset)}/{len(mine)}; only in uv {only_uv}; only in the lock {only_lock}")
    return 0 if ok else 1


def parse_uv(text):
    """uv's output (`name==version \\ --hash=...`) as parse() reads a lock, without the file-name comments."""
    out, cur = [], None
    for line in text.replace("\\\n", " ").splitlines():
        toks = line.split()
        if not toks or toks[0].startswith("#"):
            continue
        m = PIN_RE.match(toks[0])
        if not m:
            continue
        out.append((m[1], m[2], [t.split(":", 1)[1] for t in toks[1:] if t.startswith("--hash=sha256:")], []))
    return out


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    sub = ap.add_subparsers(dest="cmd", required=True)
    g = sub.add_parser("generate")
    g.add_argument("--venv-python", required=True)
    g.add_argument("--out", required=True)
    g.add_argument("--cache-dir")
    g.add_argument("--index-url", default=DEFAULT_INDEX)
    c = sub.add_parser("check")
    c.add_argument("--lock", required=True)
    c.add_argument("--venv-python", required=True)
    c.add_argument("--requirements", default=str(ROOT / "requirements.txt"))
    c.add_argument("--pypi", action="store_true")
    c.add_argument("--cache-dir")
    c.add_argument("--index-url", default=DEFAULT_INDEX)
    u = sub.add_parser("uv-check")
    u.add_argument("--lock", required=True)
    u.add_argument("--requirements", default=str(ROOT / "requirements.txt"))
    u.add_argument("--uv")
    u.add_argument("--python-platform", help="uv's --python-platform; default: the platform of this machine (uv's own macOS "
                   "default for aarch64-apple-darwin is 13, and torch 2.15.0 has only a macOS 14 wheel)")
    u.add_argument("--cache-dir")
    h = sub.add_parser("_closure")
    h.add_argument("--requirements", required=True)
    sub.add_parser("_tags")
    a = ap.parse_args(argv)
    try:
        if a.cmd == "_closure":
            print(json.dumps({py: closure(a.requirements, py) for py in PYTHONS}))
            return 0
        if a.cmd == "_tags":
            print(json.dumps(installed_tags()))
            return 0
        return {"generate": cmd_generate, "check": cmd_check, "uv-check": cmd_uv_check}[a.cmd](a)
    except LockError as e:
        print(f"error: {e}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
