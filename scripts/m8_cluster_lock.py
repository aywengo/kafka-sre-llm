#!/usr/bin/env python
"""The W83 cluster lock of `kind-kafka-sre-mcp`, shared by M8 and M9 (MILESTONE.md W83; mcp_harness/LOCK.md).

    .venv/bin/python scripts/m8_cluster_lock.py acquire --purpose TEXT --session NAME [--pid PID] [--force-stale]
    .venv/bin/python scripts/m8_cluster_lock.py release --session NAME [--pid PID] [--note TEXT] [--force-stale]
    .venv/bin/python scripts/m8_cluster_lock.py show

The lock is the file work/mcp_harness/cluster.lock. It is created with O_CREAT | O_EXCL, so of two takers exactly one
wins, and it holds one JSON object: the session, the purpose, the start time (UTC) and the pid of the holder.
Whoever holds it may change the cluster; read-only commands need no lock.

  acquire  takes the lock, or refuses (exit 1) and prints who holds it. It never steals the lock. A lock whose pid is
           no longer running is reported as stale (exit 3) and stays; only --force-stale removes a stale lock (one
           log line), then takes it. A lock that cannot be read (empty or not JSON, for example in the instant
           between its creation and its first write) counts as held; it counts as stale only when it is older than
           60 s.
  release  removes the lock when the session and the pid are the holder's; otherwise it refuses (exit 1) and the
           lock stays. No lock at all is not an error (exit 0). --force-stale removes a stale lock of any holder.
  show     prints the holder, or "free" (exit 0 free, 1 held, 3 stale).

--pid is the process that holds the lock. A shell script passes its own `$$`; the default is the parent of this
command (the shell that ran it), because this command itself exits at once. Pass --pid explicitly: a shell that
execs its last command (`bash -c "... acquire ..."`) leaves this command without that shell as its parent. A Python program uses `ClusterLock`,
which records its own pid and releases the lock when the block ends (it is re-entrant within one process).

Each acquire, release and forced removal appends one line to <lock>.log. MCP_HARNESS_CLUSTER_LOCK (or --lock) names
another lock file: for tests and dry runs only; the GRPO driver refuses any lock but the default.
"""
import argparse
import json
import os
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DEFAULT_LOCK = ROOT / "work" / "mcp_harness" / "cluster.lock"
LOCK_VERSION = "cluster-lock/1"
UNREADABLE_STALE_S = 60.0


def lock_path(path=None):
    return Path(path or os.environ.get("MCP_HARNESS_CLUSTER_LOCK") or DEFAULT_LOCK)


class LockRefused(Exception):
    """The lock is held by someone else (or could not be read); `holder` is what the file says."""

    def __init__(self, msg, holder=None, stale=False):
        super().__init__(msg)
        self.holder, self.stale = holder, stale


def _now():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def pid_alive(pid):
    try:
        pid = int(pid)
    except (TypeError, ValueError):
        return False
    if pid <= 0:
        return False
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:          # another user's process: it runs
        return True
    return True


def read(path=None, tries=5):
    """The holder (dict), None when there is no lock, or {"unreadable": True, "age_s": ...} after a few tries."""
    p = lock_path(path)
    for i in range(tries):
        try:
            text = p.read_text(encoding="utf-8")
        except FileNotFoundError:
            return None
        try:
            d = json.loads(text)
            if isinstance(d, dict) and "pid" in d:
                return d
        except ValueError:
            pass
        if i < tries - 1:
            time.sleep(0.1)          # created by O_EXCL, not yet written
    try:
        age = time.time() - p.stat().st_mtime
    except FileNotFoundError:
        return None
    return {"unreadable": True, "age_s": round(age, 1)}


def is_stale(holder):
    if holder is None:
        return False
    if holder.get("unreadable"):
        return holder.get("age_s", 0) > UNREADABLE_STALE_S
    return not pid_alive(holder.get("pid"))


def describe(holder):
    if holder is None:
        return "free"
    if holder.get("unreadable"):
        return f"held (unreadable lock file, {holder.get('age_s')} s old)"
    state = "STALE (pid not running)" if is_stale(holder) else "held"
    return (f"{state}: session {holder.get('session')!r}, purpose {holder.get('purpose')!r}, "
            f"since {holder.get('started')}, pid {holder.get('pid')}")


def _log(path, line):
    p = lock_path(path)
    try:
        with open(str(p) + ".log", "a", encoding="utf-8") as f:
            f.write(f"{_now()} {line}\n")
    except OSError:
        pass


def _say(msg):
    print(f"[{time.strftime('%H:%M:%S')}] cluster lock: {msg}", file=sys.stderr, flush=True)


def _remove_stale(p, holder, log):
    """Remove a stale lock, but only the one that was read: it is renamed aside first and compared."""
    aside = p.with_name(f"{p.name}.stale-{os.getpid()}-{time.time_ns()}")
    try:
        os.rename(p, aside)
    except FileNotFoundError:
        return
    now = read(aside, tries=1)
    if now != holder and not (holder.get("unreadable") and (now or {}).get("unreadable")):
        try:                         # it changed in between: put it back, never remove another lock
            os.link(aside, p)
        except FileExistsError:
            pass
        os.unlink(aside)
        raise LockRefused(f"the lock changed while a stale lock was being removed: {describe(read(p))}", read(p))
    os.unlink(aside)
    _log(p, f"force-stale removed: {describe(holder)}")
    log(f"--force-stale: removed the stale lock ({describe(holder)})")


def acquire(purpose, session, pid=None, path=None, force_stale=False, log=_say):
    """Take the lock (O_EXCL). -> the holder record written. LockRefused when it is held (or stale, unforced)."""
    if not purpose or not session:
        raise ValueError("a purpose and a session are both required")
    p = lock_path(path)
    p.parent.mkdir(parents=True, exist_ok=True)
    rec = {"session": str(session), "purpose": str(purpose), "started": _now(),
           "pid": int(pid if pid is not None else os.getpid()), "version": LOCK_VERSION}
    for _ in range(2):
        try:
            fd = os.open(p, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o644)
        except FileExistsError:
            holder = read(p)
            if holder is None:
                continue                                         # released in between: try once more
            if is_stale(holder):
                if not force_stale:
                    raise LockRefused(f"{describe(holder)}; nothing was removed (--force-stale removes a stale "
                                      "lock)", holder, stale=True)
                _remove_stale(p, holder, log)
                continue
            raise LockRefused(describe(holder), holder)
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            f.write(json.dumps(rec, sort_keys=True) + "\n")
            f.flush()
            os.fsync(f.fileno())
        _log(p, f"acquire: session {rec['session']!r}, purpose {rec['purpose']!r}, pid {rec['pid']}")
        return rec
    raise LockRefused(describe(read(p)), read(p))


def release(session, pid=None, path=None, force_stale=False, note=None, log=_say):
    """Remove the lock when `session` and `pid` are the holder's. -> True when removed, False when there was none."""
    p = lock_path(path)
    holder = read(p)
    if holder is None:
        return False
    if force_stale:
        if not is_stale(holder):
            raise LockRefused(f"{describe(holder)}; --force-stale removes only a stale lock", holder)
        _remove_stale(p, holder, log)
        return True
    pid = int(pid if pid is not None else os.getpid())
    if holder.get("unreadable") or holder.get("session") != str(session) or int(holder.get("pid", -1)) != pid:
        raise LockRefused(f"not the holder (session {session!r}, pid {pid}); {describe(holder)}", holder)
    os.unlink(p)
    _log(p, f"release: session {holder['session']!r}, purpose {holder['purpose']!r}, pid {pid}"
            + (f", note {note}" if note else ""))
    return True


def held_by(session=None, pid=None, path=None):
    """True when the lock exists and its pid (default: this process) and, if given, session are the holder's."""
    h = read(lock_path(path))
    if not h or h.get("unreadable"):
        return False
    if int(h.get("pid", -1)) != int(pid if pid is not None else os.getpid()):
        return False
    return session is None or h.get("session") == str(session)


_DEPTH = {}


class ClusterLock:
    """`with ClusterLock(purpose, session):` holds the lock for this process; re-entrant; released at the end.
    Set `.keep = "reason"` inside the block to leave the lock in place (it then reads as stale once this process
    has exited, so the next taker must look first)."""

    def __init__(self, purpose, session, path=None, log=_say):
        self.purpose, self.session, self.path, self.log = purpose, session, lock_path(path), log
        self.keep = None
        self._key = str(self.path.resolve())

    def __enter__(self):
        if _DEPTH.get(self._key) and held_by(self.session, os.getpid(), self.path):
            _DEPTH[self._key] += 1
            return self
        acquire(self.purpose, self.session, os.getpid(), self.path, log=self.log)
        _DEPTH[self._key] = 1
        self.log(f"taken: session {self.session!r}, purpose {self.purpose!r}, pid {os.getpid()}")
        return self

    def __exit__(self, *exc):
        _DEPTH[self._key] -= 1
        if _DEPTH[self._key]:
            return False
        _DEPTH.pop(self._key, None)
        if self.keep:
            _log(self.path, f"kept by pid {os.getpid()}: {self.keep}")
            self.log(f"KEPT (not released): {self.keep}; the next taker must look first (--force-stale)")
            return False
        try:
            release(self.session, os.getpid(), self.path, note=("exception" if exc[0] else None), log=self.log)
            self.log("released")
        except LockRefused as e:
            self.log(f"NOT released: {e}")
        return False


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--lock", help="lock file (default: work/mcp_harness/cluster.lock, or MCP_HARNESS_CLUSTER_LOCK)")
    sub = ap.add_subparsers(dest="cmd", required=True)
    a_ = sub.add_parser("acquire")
    a_.add_argument("--purpose", required=True)
    a_.add_argument("--session", required=True)
    a_.add_argument("--pid", type=int, default=None, help="the holding process (default: this command's parent)")
    a_.add_argument("--force-stale", action="store_true", help="remove a stale lock first (logged)")
    r_ = sub.add_parser("release")
    r_.add_argument("--session", required=True)
    r_.add_argument("--pid", type=int, default=None, help="the holding process (default: this command's parent)")
    r_.add_argument("--note", default=None, help="one word or phrase for the lock log, e.g. the exit status")
    r_.add_argument("--force-stale", action="store_true", help="remove a stale lock of any holder (logged)")
    sub.add_parser("show")
    a = ap.parse_args(argv)
    path = lock_path(a.lock)
    try:
        if a.cmd == "acquire":
            rec = acquire(a.purpose, a.session, a.pid if a.pid is not None else os.getppid(), path, a.force_stale)
            print(f"lock taken: {path.name}: session {rec['session']!r}, purpose {rec['purpose']!r}, "
                  f"pid {rec['pid']}, since {rec['started']}", flush=True)
            return 0
        if a.cmd == "release":
            done = release(a.session, a.pid if a.pid is not None else os.getppid(), path, a.force_stale, a.note)
            print(f"lock released: {path.name}" if done else f"lock not held: {path.name} (nothing to release)",
                  flush=True)
            return 0
        h = read(path)
        print(describe(h), flush=True)
        return 0 if h is None else (3 if is_stale(h) else 1)
    except LockRefused as e:
        print(f"REFUSED: {e}", flush=True)
        return 3 if e.stale else 1


if __name__ == "__main__":
    sys.exit(main())
