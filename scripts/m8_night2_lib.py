#!/usr/bin/env python3
"""M8 night 2 (B117): the helpers of scripts/m8_night2.sh. CPU only; the only network use is the model server's /api/status
and the admin unload, read through kb_write_entries.server_config (OMLX_URL / OMLX_API_KEY or --url); the address and the
key are never printed or written. All the time arithmetic is here (Europe/Berlin), because the shell on the Mac is bash 3.2
with a BSD date.

Subcommands (each prints one or a few lines; the exit code is the decision):
  start-at      --at HH:MM [--fake-now ISO] [--no-sleep]       wait until the start time (one line every 10 minutes)
  cutoff-check  [--night-start HH:MM] [--fake-now ISO]         exit 5 when new requests are not allowed now (07:55 to the
                                                               night's start, default 22:00)
  draw          --bank F --pilot F --out-dir D [...]           the SFT and pair prompts, seeded and stratified (CPU)
  overlap-record --log F --out F                               the counts of the m8_overlap run, as JSON
  server-check  --purpose terms|teacher --need-free-gib N      foreign models, busy, memory, swap (exit 2 = refused)
  foreign-check                                                exit 2 when a model other than DeepSeek-V4.1-Flash* is loaded (B124f)
  unload        --model ID --marker F                          unload our model (marker needed), as unload_now does
  perturb-select --pair-teacher F --withheld F --out-dir D     60 seeded rejected-answer sources, three types in equal shares
  ledger        --file F --what TEXT --start ISO --end ISO     one STUDIO_HOURS.md row
  times         --per-answer S                                 the inferred stage times (for the report)

Dry runs use --stub-status FILE (a JSON status file the plants edit) and --stub-mem FILE instead of the server and the system.
"""
import argparse
import datetime as dt
import hashlib
import json
import math
import os
import random
import re
import subprocess
import sys
import time
from collections import Counter
from pathlib import Path
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parent.parent
for p in (str(ROOT), str(ROOT / "scripts")):
    if p not in sys.path:
        sys.path.insert(0, p)

TZ = ZoneInfo("Europe/Berlin")
EXIT_REFUSED, EXIT_CUTOFF = 2, 5
GIB = 2 ** 30
WEIGHT_SUFFIXES = (".safetensors", ".gguf", ".bin")
SEED_SFT, SEED_PAIR, SEED_PERTURB = 117, 118, 119   # the brief gives 117 and 118; 119 is this chain's own (recorded)
N_SFT, N_PAIR, N_WITHHELD, N_PERTURB = 470, 215, 15, 60
MIN_FREE_TERMS, MIN_FREE_TEACHER, MAX_SWAP_GB = 200.0, 415.0, 1.0


def sha_file(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def read_jsonl(path):
    return [json.loads(l) for l in Path(path).read_text(encoding="utf-8").splitlines() if l.strip()]


def write_jsonl(path, rows):
    Path(path).write_text("".join(json.dumps(r, ensure_ascii=False) + "\n" for r in rows), encoding="utf-8")


def now_berlin(fake=None):
    return dt.datetime.fromisoformat(fake).astimezone(TZ) if fake else dt.datetime.now(TZ)


# ---------------------------------------------------------------- the start time

NIGHT_HOURS = 10   # a rerun up to ten hours after the start time is still inside that night (22:00 to 07:55 and a little more)


def start_target(now, hhmm):
    """The start time for `--start-at HH:MM`. The latest occurrence of HH:MM that is not in the future: when it is at most
    NIGHT_HOURS ago the chain starts now (a launch at 22:10, or a rerun at 03:00 with the same 22:00; the cutoff check still
    closes the morning), else the next occurrence is waited for. -> (target, start_now)."""
    h, m = (int(x) for x in hhmm.split(":"))
    latest = now.replace(hour=h, minute=m, second=0, microsecond=0)
    if latest > now:
        latest -= dt.timedelta(days=1)
    if now - latest <= dt.timedelta(hours=NIGHT_HOURS):
        return latest, True
    return latest + dt.timedelta(days=1), False


def cmd_start_at(a):
    if a.fake_now and not a.no_sleep:
        print("start-at: --fake-now needs --no-sleep", file=sys.stderr)
        return EXIT_REFUSED
    now = now_berlin(a.fake_now)
    target, immediately = start_target(now, a.at)
    if immediately:
        print(f"[start-at] {now:%H:%M} Europe/Berlin is {int((now - target).total_seconds() // 60)} min after {a.at}: starting now")
        return 0
    last_print = None
    while True:
        left = (target - now).total_seconds()
        if left <= 0:
            break
        if last_print is None or (now - last_print).total_seconds() >= 600 - 1:
            print(f"[start-at] waiting for {target:%Y-%m-%d %H:%M} Europe/Berlin: {math.ceil(left / 60)} min left", flush=True)
            last_print = now
        step = min(60.0, left)
        if a.no_sleep:
            now += dt.timedelta(seconds=step)
        else:
            time.sleep(step)
            now = dt.datetime.now(TZ)
    print(f"[start-at] {target:%H:%M} reached: starting", flush=True)
    return 0


def cmd_cutoff_check(a):
    import m8_teacher as T
    now = now_berlin(a.fake_now)
    try:   # B189: --night-start (default 22:00, the Owner opened night 2 early on 2026-11-30)
        start = T.parse_hhmm(a.night_start)
        c = T.Cutoff((7, 55), start)
    except T.Refused as e:
        print(f"cutoff-check: --night-start: {e}", file=sys.stderr)
        return EXIT_REFUSED
    if c.blocked(now):
        print(c.line(now))
        return EXIT_CUTOFF
    print(f"[cutoff] {now:%H:%M} Europe/Berlin: inside the night ({start[0]:02d}:{start[1]:02d} to 07:55)")
    return 0


def cmd_window_wait(a):
    """Before DeepSeek is loaded: when the first request (up to --timeout seconds) would reach a W80 window, wait here until
    two minutes after it. The teacher's own gate also waits, but after a wait it needs the model in /api/status loaded_models, and
    a model that loads on its first request is not there yet. With --fake-now and --no-sleep the clock jumps and clock=ISO is printed."""
    import m8_teacher as T
    now = now_berlin(a.fake_now) if a.fake_now else dt.datetime.now(TZ)
    if a.fake_now and not a.no_sleep:
        print("window-wait: --fake-now needs --no-sleep", file=sys.stderr)
        return EXIT_REFUSED
    while True:
        w = T.window_reached(now, a.timeout)
        if w is None:
            break
        start, end = w
        until = end + T.RESUME_AFTER
        while now < until:
            print(f"[W80] the first teacher request (up to {a.timeout:.0f}s) would reach the window {start:%H:%M}-{end:%H:%M} "
                  f"Europe/Berlin: waiting until {until:%H:%M} before DeepSeek is loaded "
                  f"({math.ceil((until - now).total_seconds() / 60)} min left)", flush=True)
            step = min(60.0, (until - now).total_seconds())
            if a.no_sleep:
                now += dt.timedelta(seconds=step)
            else:
                time.sleep(step)
                now = dt.datetime.now(TZ)
    if a.fake_now:
        print(f"clock={now.isoformat(timespec='seconds')}")
    return 0


# ---------------------------------------------------------------- the draw

def allocate(n, shares, available):
    """Largest-remainder allocation of n over the types by `shares` ({type: count in the bank}), each capped by what is
    available; what a capped type cannot give goes to the others by the same rule. -> {type: k}."""
    types = sorted(shares)
    tot = sum(shares.values())
    k = {t: 0 for t in types}
    left = n
    while left > 0:
        room = [t for t in types if k[t] < available.get(t, 0)]
        if not room:
            raise SystemExit(f"draw: the pool has only {sum(k.values())} prompts for {n}")
        w = {t: shares[t] for t in room}
        wt = sum(w.values())
        want = {t: left * w[t] / wt for t in room}
        base = {t: min(int(want[t]), available[t] - k[t]) for t in room}
        for t in room:
            k[t] += base[t]
        left -= sum(base.values())
        if left <= 0:
            break
        order = sorted(room, key=lambda t: (-(want[t] - int(want[t])), t))
        for t in order:
            if left > 0 and k[t] < available[t]:
                k[t] += 1
                left -= 1
    return k


def stratified_draw(rows, n, seed, shares):
    """rows in file order; draws per type with one RNG (types in sorted order), then shuffles the result with the same RNG, so
    the first rows of the result are a seeded random subset too."""
    by = {}
    for r in rows:
        by.setdefault(r["type"], []).append(r)
    k = allocate(n, shares, {t: len(v) for t, v in by.items()})
    rng = random.Random(seed)
    out = []
    for t in sorted(k):
        if k[t]:
            out += rng.sample(by[t], k[t])
    rng.shuffle(out)
    return out, k


def cmd_draw(a):
    out = Path(a.out_dir)
    out.mkdir(parents=True, exist_ok=True)
    plan = out / "DRAW.json"
    if plan.exists():
        rec = json.loads(plan.read_text())
        for key, path in (("bank_sha256", a.bank), ("pilot_sha256", a.pilot)):
            if rec[key] != sha_file(path):
                print(f"draw: {path} changed since the draw was recorded ({plan}); never redrawn", file=sys.stderr)
                return EXIT_REFUSED
        for name, h in rec["outputs"].items():
            if sha_file(out / name) != h:
                print(f"draw: {name} changed since the draw was recorded", file=sys.stderr)
                return EXIT_REFUSED
        print(f"draw: already recorded in {plan} (not redrawn): sft {rec['counts']['sft']}, pair {rec['counts']['pair']}, "
              f"withheld {rec['counts']['withheld']}")
        return 0
    bank = read_jsonl(a.bank)
    pilot_ids = {str(r["id"]) for r in read_jsonl(a.pilot)}
    shares = Counter(r["type"] for r in bank)
    pool = [r for r in bank if str(r["id"]) not in pilot_ids]
    if len(pool) != len(bank) - len(pilot_ids & {str(r["id"]) for r in bank}):
        raise SystemExit("draw: pool arithmetic")
    sft, k_sft = stratified_draw(pool, a.n_sft, a.seed_sft, shares)
    taken = {str(r["id"]) for r in sft}
    pool2 = [r for r in pool if str(r["id"]) not in taken]
    pair, k_pair = stratified_draw(pool2, a.n_pair, a.seed_pair, shares)
    # the abstention prompts (P-31): the first --n-withheld pair prompts, in the seeded order, that have a seed chunk and
    # the normal treatment (a row without a seed chunk cannot be withheld)
    withheld = [r for r in pair if r.get("seed_chunk_id") and r.get("treatment") == "normal"][: a.n_withheld]
    union = sft + pair
    files = {"sft_questions.jsonl": sft, "pair_questions.jsonl": pair, "withheld_questions.jsonl": withheld,
             "terms_questions.jsonl": [{"id": r["id"], "question": r["question"]} for r in union]}
    for name, rows in files.items():
        write_jsonl(out / name, rows)
    ids = [str(r["id"]) for r in union]
    assert len(set(ids)) == len(ids), "an id in both draws"
    assert not (set(ids) & pilot_ids), "a pilot id in a draw"
    rec = {"seeds": {"sft": a.seed_sft, "pair": a.seed_pair}, "bank": str(a.bank), "bank_sha256": sha_file(a.bank),
           "pilot": str(a.pilot), "pilot_sha256": sha_file(a.pilot), "bank_rows": len(bank), "pilot_rows": len(pilot_ids),
           "type_shares_of_the_bank": dict(sorted(shares.items())),
           "counts": {"sft": len(sft), "pair": len(pair), "withheld": len(withheld), "terms": len(union)},
           "by_type": {"sft": dict(sorted(Counter(r["type"] for r in sft).items())),
                       "pair": dict(sorted(Counter(r["type"] for r in pair).items()))},
           "withheld_rule": "the first rows of the seeded pair order with a seed_chunk_id and treatment normal",
           "outputs": {name: sha_file(out / name) for name in files}}
    plan.write_text(json.dumps(rec, indent=1, sort_keys=True) + "\n", encoding="utf-8")
    print(f"draw: sft {len(sft)} (seed {a.seed_sft}) {rec['by_type']['sft']}; pair {len(pair)} (seed {a.seed_pair}) "
          f"{rec['by_type']['pair']}; withheld {len(withheld)}; terms input {len(union)}; the pilot's {len(pilot_ids)} "
          f"excluded; record {plan}")
    return 0


def cmd_overlap_record(a):
    text = Path(a.log).read_text(encoding="utf-8")
    m = re.search(r"--drop: wrote (\d+) of (\d+) candidates", text)
    if not m:
        print("overlap-record: no '--drop: wrote N of M' line in the log", file=sys.stderr)
        return EXIT_REFUSED
    kept, cand = int(m.group(1)), int(m.group(2))
    per_set = {}
    for line in text.splitlines():
        mm = re.match(r"\s+(\S+)\s+items\s+(\d+)\s+candidates hit\s+(\d+)\s*(.*)$", line)
        if mm:
            per_set[mm.group(1)] = {"items": int(mm.group(2)), "candidates_hit": int(mm.group(3)), "checks": mm.group(4).strip()}
    rec = {"candidates": cand, "kept": kept, "dropped": cand - kept, "sets": per_set,
           "source_sha256": sha_file(a.source) if a.source else None, "log_sha256": hashlib.sha256(text.encode()).hexdigest()}
    Path(a.out).write_text(json.dumps(rec, indent=1, sort_keys=True) + "\n", encoding="utf-8")
    print(f"overlap: {cand} candidates in, {kept} kept, {cand - kept} dropped, against {len(per_set)} sets")
    return 0


# ---------------------------------------------------------------- the server and the machine

class Unreadable(Exception):
    pass


def _server():
    from kb_write_entries import server_config
    return server_config


def live_base(url=None):
    url, key = _server()(url)
    if not url:
        raise Unreadable("no server address (OMLX_URL or --url)")
    base = url.strip().rstrip("/")
    if base.endswith("/v1"):
        base = base[:-3]
    return base, ({"Authorization": f"Bearer {key}"} if key else {})


def read_status(a):
    """-> {active, waiting, loaded}. Fail closed: anything unreadable raises Unreadable (the callers refuse)."""
    if a.stub_status:
        try:
            f = Path(a.stub_status)
            d = json.loads(f.read_text())
            if int(d.get("down_polls_left", 0)) > 0:     # a planted server that does not answer (oMLX restarting)
                d["down_polls_left"] = int(d["down_polls_left"]) - 1
                f.write_text(json.dumps(d))
                raise OSError("planted: the server does not answer")
            leave = d.get("leave_after") or {}
            if leave:      # a planted model of another client that leaves after N status reads
                for m in list(leave):
                    leave[m] -= 1
                    if leave[m] <= 0:
                        d["loaded_models"] = [x for x in d.get("loaded_models", []) if x != m]
                        del leave[m]
                d["leave_after"] = leave
                f.write_text(json.dumps(d))
            polls = int(d.get("busy_polls_left", 0))
            busy = bool(d.get("foreign_active")) or polls > 0
            if polls > 0:
                d["busy_polls_left"] = polls - 1
                f.write_text(json.dumps(d))
            return {"active": 1 if busy else int(d.get("active_requests", 0)),
                    "waiting": int(d.get("waiting_requests", 0)), "loaded": list(d.get("loaded_models") or []),
                    "last_access": dict(d.get("model_last_access") or {})}
        except Exception as e:
            raise Unreadable(f"the stub status could not be read ({type(e).__name__})") from None
    try:
        import httpx
        base, headers = live_base(a.url)
        r = httpx.get(base + "/api/status", headers=headers, timeout=20)
        r.raise_for_status()
        d = r.json()
        st = {"active": int(d["active_requests"]), "waiting": int(d.get("waiting_requests", 0)),
              "loaded": list(d.get("loaded_models") or []), "last_access": {}, "sizes": {}, "paths": {}, "mmap": {},
              "mem_max": d.get("model_memory_max"), "mem_used": d.get("model_memory_used")}
    except Unreadable:
        raise
    except Exception as e:   # the class only: an httpx error text holds the server address
        raise Unreadable(f"the server's /api/status could not be read ({type(e).__name__})") from None
    try:   # /api/status has no load times; the admin list has each loaded model's last access (epoch seconds), as in
        #    scripts/m7_release_test.py: best effort, without it a model with a marker cannot be dated and is refused
        r = httpx.get(base + "/admin/api/models", headers=headers, timeout=20)
        r.raise_for_status()
        for m in (r.json().get("models") or []):
            if isinstance(m, dict) and m.get("loaded") and isinstance(m.get("id"), str) \
                    and isinstance(m.get("last_access"), (int, float)) and not isinstance(m.get("last_access"), bool):
                st["last_access"][m["id"]] = float(m["last_access"])
            if isinstance(m, dict) and isinstance(m.get("id"), str):      # loaded or not: the size of a model that may be loaded
                gib = _reported_gib(m)
                if gib:
                    st["sizes"][m["id"]] = gib
                if isinstance(m.get("model_path"), str):
                    st["paths"][m["id"]] = m["model_path"]               # used in memory only, never printed
                mm = m.get("deepseek_v41_engram_mmap_bytes")             # what oMLX charges when it loads DeepSeek V4.1 in mmap mode
                if isinstance(mm, (int, float)) and not isinstance(mm, bool) and mm > 0:
                    st["mmap"][m["id"]] = float(mm) / GIB
    except Exception:
        pass
    return st


def _reported_gib(m):
    """A model's size in GiB from the admin list entry (checked against the live server on 30 Nov 2026): `actual_size`
    (bytes; 0 while the model is not loaded), else `estimated_size` (bytes). The entry of a helper that has none (0) -> None.
    A few other byte-unit keys are tried after them; an unknown key is ignored, never guessed."""
    for k in ("actual_size", "estimated_size", "size_bytes", "memory_bytes", "model_size_bytes"):
        v = m.get(k)
        if isinstance(v, (int, float)) and not isinstance(v, bool) and v > 0:
            return float(v) / GIB
    return None


def machine_memory(a):
    """-> (free GiB by memory_pressure's free percentage x the total, swap used in GB). Fail closed."""
    if a.stub_mem:
        try:
            d = json.loads(Path(a.stub_mem).read_text())
            return float(d["free_gib"]), float(d["swap_gb"])
        except Exception as e:
            raise Unreadable(f"the stub memory file could not be read ({type(e).__name__})") from None
    try:
        mp = subprocess.run(["memory_pressure"], capture_output=True, text=True, timeout=60).stdout
        pct = float(re.search(r"free percentage:\s*([\d.]+)%", mp).group(1))
        total = int(subprocess.run(["sysctl", "-n", "hw.memsize"], capture_output=True, text=True, timeout=20).stdout.strip())
        sw = subprocess.run(["sysctl", "-n", "vm.swapusage"], capture_output=True, text=True, timeout=20).stdout
        m = re.search(r"used\s*=\s*([\d.]+)([MGK])", sw)
        used = float(m.group(1)) * {"K": 1 / 1024 ** 2, "M": 1 / 1024, "G": 1.0}[m.group(2)]   # GiB (macOS prints MiB)
        return pct / 100.0 * total / 2 ** 30, used
    except Exception as e:
        raise Unreadable(f"memory or swap could not be read ({type(e).__name__})") from None


def ownership(model, marker, st):
    """The rule of scripts/m7_kb2_rule.py server-gate (W2, the review of f45dd13): a loaded model is this chain's only when it
    has a marker this chain wrote and the server's last access of it is not later than the marker's time (+1 s; the chain
    touches the marker after every job, so a later access is another client's). The real server reports no load time.
    -> ("absent" | "ours" | "foreign" | "unknown", reason)."""
    if not model or model not in st["loaded"]:
        return "absent", ""
    if not marker or not Path(marker).exists():
        return "foreign", "it has no marker of this chain"
    mt = Path(marker).stat().st_mtime
    la = st.get("last_access", {}).get(model)
    if la is None:
        return "unknown", "the server reports no last access for it, so the marker's age cannot be checked"
    if la > mt + 1:
        return "foreign", f"it was last used {la - mt:.0f} s after this chain's marker was written (another client used it)"
    return "ours", ""


def other_models(st, own=None, prefix=None):
    """The loaded models that are not DeepSeek-V4.1-Flash (and not `own`). This chain loads nothing on the server but
    DeepSeek-V4.1-Flash, so each of these is another client's."""
    pre = prefix or W84_PREFIX
    return sorted(m for m in st["loaded"] if not m.startswith(pre) and m != own)


def _stub_room(a):
    try:
        return json.loads(Path(a.stub_room).read_text()) if getattr(a, "stub_room", None) else None
    except Exception as e:
        raise Unreadable(f"the stub room file could not be read ({type(e).__name__})") from None


def disk_gib_at(folder):
    """The on-disk size of the weight files in `folder` (read only), or None."""
    d = Path(folder)
    if not d.is_dir():
        return None
    tot = sum(f.stat().st_size for f in d.rglob("*") if f.is_file() and f.name.endswith(WEIGHT_SUFFIXES))
    return tot / GIB if tot else None


def disk_gib(model, root):
    """The on-disk size of the weight files of a model folder named `model` under the server's model folder (read only; the
    folder may sit one or two levels down, as mlx-community/<id>). None when no such folder or no weight file."""
    root = Path(root)
    if not root.is_dir():
        return None
    cands = [d for d in [root / model, *root.glob(f"*/{model}"), *root.glob(f"*/*/{model}")] if d.is_dir()]
    for d in cands:
        tot = sum(f.stat().st_size for f in d.rglob("*") if f.is_file() and f.name.endswith(WEIGHT_SUFFIXES))
        if tot:
            return tot / GIB
    return None


def model_gib(a, st, m):
    """-> (GiB, source) or (None, why). The server's own report first, then the weight files on disk."""
    stub = _stub_room(a)
    if stub is not None:
        if m in (stub.get("model_gib") or {}):
            return float(stub["model_gib"][m]), "stub"
        if m.startswith(W84_PREFIX) and stub.get("ds_gib"):
            return float(stub["ds_gib"]), "stub"
        return None, "no size in the stub"
    if st.get("sizes", {}).get(m):
        return st["sizes"][m], "server"
    mp = st.get("paths", {}).get(m)
    if mp:
        g = disk_gib_at(mp)
        if g:
            return g, "disk"
    root = getattr(a, "models_dir", None) or os.environ.get("OMLX_MODELS_DIR") or os.path.expanduser("~/.omlx/models")
    g = disk_gib(m, root)
    if g:
        return g, "disk"
    return None, "the server reports no size and no weight files were found in its model folder"


def running_vms_gib(a):
    """{name: configured memory in GiB} of the running tart VMs (`tart list`, `tart get`; read only). No tart: {}."""
    stub = _stub_room(a)
    if stub is not None:
        return {k: float(v) for k, v in (stub.get("vms_gib") or {}).items()}
    try:
        r = subprocess.run(["tart", "list", "--format", "json"], capture_output=True, text=True, timeout=60)
    except FileNotFoundError:
        return {}
    except Exception as e:
        raise Unreadable(f"tart list failed ({type(e).__name__})") from None
    if r.returncode != 0:
        raise Unreadable("tart list failed")
    out = {}
    try:
        for vm in json.loads(r.stdout or "[]"):
            running = vm.get("Running") is True or str(vm.get("State", "")).lower() == "running"
            if not running:
                continue
            g = subprocess.run(["tart", "get", vm["Name"], "--format", "json"], capture_output=True, text=True, timeout=60)
            mem = json.loads(g.stdout)["Memory"]               # MB
            out[vm["Name"]] = float(mem) / 1024.0
    except Exception as e:
        raise Unreadable(f"the memory of a running VM could not be read ({type(e).__name__})") from None
    return out


DOCKER_DOWN_MARKERS = ("cannot connect to the docker daemon", "is the docker daemon running", "connection refused",
                       "error during connect", "docker daemon is not running", "dial unix", "no such file or directory")


def docker_vm_gib(a):
    """B124k: the memory of Docker's VM (the kind cluster runs in it): `docker info --format '{{.MemTotal}}'`, read only.
    -> (GiB, note). Docker not running -> (0.0, a note that says so). Any other failure raises Unreadable (the room is unknown)."""
    stub = _stub_room(a)
    if stub is not None:
        mode = stub.get("docker", "ok")
        if mode == "down":
            return 0.0, "Docker is not running: counted as 0"
        if mode == "fail":
            raise Unreadable("docker info failed (stub)")
        return float(stub.get("docker_gib", 0.0)), ""
    try:
        r = subprocess.run(["docker", "info", "--format", "{{.MemTotal}}"], capture_output=True, text=True, timeout=60)
    except Exception as e:      # not installed, or no answer in time: not "not running"
        raise Unreadable(f"docker info could not be run ({type(e).__name__})") from None
    text = (r.stdout + r.stderr).strip()
    if r.returncode != 0:
        if any(m in text.lower() for m in DOCKER_DOWN_MARKERS):
            return 0.0, "Docker is not running: counted as 0"
        raise Unreadable("docker info failed")
    try:
        return int(r.stdout.strip()) / GIB, ""
    except ValueError:
        raise Unreadable("docker info gave no memory number") from None


def physical_gib(a):
    stub = _stub_room(a)
    if stub is not None:
        return float(stub["memsize_gib"])
    try:
        return int(subprocess.run(["sysctl", "-n", "hw.memsize"], capture_output=True, text=True, timeout=20).stdout.strip()) / GIB
    except Exception as e:
        raise Unreadable(f"the physical memory could not be read ({type(e).__name__})") from None


def room_report(a, st, skip=()):
    """B124l: the computed room = the memory_pressure gate's free figure (`machine_memory`, as the chain computes it) minus the sizes of
    the loaded foreign models, which memory_pressure does not see (on 29 Nov it read 451 GiB free beside a foreign 289 GB DeepSeek).
    The VMs' and Docker's configured sizes are limits, not use: they are only listed for information.
    -> {"room": GiB or None, "free", "models": {id: (GiB, source)}, "unknown": {id: why}, "physical", "vms", "docker", ...}.
    `skip`: ids not counted (a foreign DeepSeek that W84 may still unload). An unreadable free figure raises Unreadable."""
    free, _swap = machine_memory(a)
    models, unknown, info = {}, {}, {}
    for key, fn in (("physical", physical_gib), ("vms", running_vms_gib), ("docker", docker_vm_gib)):
        try:
            info[key] = fn(a)
        except Unreadable as e:
            info[key] = (None, f"unknown, {e}")
    for m in st["loaded"]:
        if m in skip:
            continue
        g, src = model_gib(a, st, m)
        if g is None:
            unknown[m] = src
        else:
            models[m] = (g, src)
    room = None if unknown else free - sum(g for g, _ in models.values())
    cap = {}
    if st.get("mem_max"):
        cap = {"cap_gib": float(st["mem_max"]) / GIB, "cap_used_gib": float(st.get("mem_used") or 0) / GIB}
    ph = info["physical"]
    vms = info["vms"] if isinstance(info["vms"], dict) else {}
    dk = info["docker"]
    return {"room": room, "free": free, "models": models, "unknown": unknown,
            "physical": ph if isinstance(ph, float) else None, "vms": vms,
            "docker": dk[0] if isinstance(dk, tuple) else None, "docker_note": dk[1] if isinstance(dk, tuple) else "", **cap}


def room_line(rep, need):
    ms = ", ".join(f"{m} {g:.1f} GiB ({src})" for m, (g, src) in sorted(rep["models"].items())) or "none"
    vs = ", ".join(f"{n} {g:.1f} GiB" for n, g in sorted(rep["vms"].items())) or "none"
    res = "cannot be computed" if rep["room"] is None else f"{rep['room']:.1f} GiB"
    dk = ("unknown" if rep.get("docker") is None else
          (f"{rep['docker']:.1f} GiB" + (f" ({rep['docker_note']})" if rep.get("docker_note") else "")))
    ph = "unknown" if rep.get("physical") is None else f"{rep['physical']:.1f} GiB"
    cap = (f" | oMLX's own model-memory cap {rep['cap_gib']:.1f} GiB, used {rep['cap_used_gib']:.1f} GiB"
           if rep.get("cap_gib") is not None else "")
    return (f"[room] memory_pressure free {rep['free']:.1f} GiB - loaded foreign models: {ms} = room {res} (need {need:.0f} GiB)"
            f" | for information, not subtracted: physical {ph}, running VMs as configured: {vs}, Docker MemTotal: {dk}{cap}")


# B124j (read from oMLX 0.8.4, engine_pool.py get_engine): a load starts evicting the least recently used idle model that is not pinned
# (any client's) once current + the new model's admission size passes the soft target = ceiling x a tier factor (0.85 safe, 0.90
# balanced, 0.95 aggressive); the lowest is used here because the tier is not read.
OMLX_SOFT_FACTOR = 0.85


def cap_gate(a, st, own, rep):
    """B124j: would oMLX evict another client's model to load ours? Foreign (non-DeepSeek) loaded sizes + DeepSeek's admission size
    over the soft target of oMLX's own model-memory cap. -> ("ok" | "short", text). DeepSeek is charged its mmap size (the mode of 29 Nov:
    302 GB actual); the resident size is printed as information. No cap reported (guard off): ok, oMLX never refuses then."""
    stub = _stub_room(a)
    cap = (float(stub["cap_gib"]) if stub is not None and stub.get("cap_gib") else
           (float(st["mem_max"]) / GIB if st.get("mem_max") else None))
    if not cap or not own:
        return "ok", ""
    ds_mmap = (float(stub["ds_mmap_gib"]) if stub is not None and stub.get("ds_mmap_gib") else st.get("mmap", {}).get(own))
    ds_res = (float(stub["ds_gib"]) if stub is not None and stub.get("ds_gib") else st.get("sizes", {}).get(own))
    charge = ds_mmap or ds_res
    if charge is None:
        return "ok", "[cap] DeepSeek's size is not reported: the cap gate is not applied"
    foreign = {m: g for m, (g, _) in rep["models"].items() if not m.startswith(W84_PREFIX)}
    tot = sum(foreign.values()) + charge
    limit = cap * OMLX_SOFT_FACTOR
    txt = (f"[cap] oMLX evicts idle models above {limit:.1f} GiB (cap {cap:.1f} GiB x {OMLX_SOFT_FACTOR}): foreign "
           f"{sum(foreign.values()):.1f} GiB + DeepSeek {charge:.1f} GiB ({'mmap' if ds_mmap else 'estimated'})"
           f" = {tot:.1f} GiB")
    if ds_mmap and ds_res and sum(foreign.values()) + ds_res > limit:
        txt += f"; note: with DeepSeek resident ({ds_res:.1f} GiB) it would be {sum(foreign.values()) + ds_res:.1f} GiB"
    return ("ok" if tot <= limit else "short"), txt


def check_room(a, st, need, skip=(), own=None):
    """-> ("fits" | "short" | "unknown", report). Prints the numbers (B124h). B124j: with `own` (a load of ours is planned) it is
    also "short" when oMLX would evict a foreign model to make room."""
    rep = room_report(a, st, skip)
    print(room_line(rep, need), flush=True)
    if rep["room"] is None:
        return "unknown", rep
    if rep["room"] < need:
        return "short", rep
    if own and need > 0:
        v, txt = cap_gate(a, st, own, rep)
        if txt:
            print(txt, flush=True)
        if v == "short":
            rep["cap_short"] = txt
            return "short", rep
    return "fits", rep


def refuse_other_models(st, own=None, a=None, need=0.0, skip=()):
    """B124h (replacing B124f's literal rule): another client's idle model that is not DeepSeek stays loaded beside ours when the
    computed room is at least `need` (and the memory_pressure gate, checked by the callers, passes). -> None (go) or the exit
    code after the refusal text (stderr). The model is never touched."""
    others = other_models(st, own)
    if not others:
        return None
    verdict, rep = check_room(a, st, need, skip, own)
    if verdict == "fits":
        return None
    if verdict == "unknown":
        print(f"REFUSED: another client has {', '.join(others)} loaded and the room cannot be computed (no size known for "
              f"{', '.join(f'{m}: {w}' for m, w in sorted(rep['unknown'].items()))}); it is left alone, not used, not unloaded; "
              "nothing was started; the Owner decides", file=sys.stderr)
    elif rep.get("cap_short"):
        print(f"REFUSED: another client has {', '.join(others)} loaded and oMLX would evict an idle model of another client to load "
              f"DeepSeek (W2): {rep['cap_short']}; it is left alone, not used, not unloaded; nothing was started; the Owner decides",
              file=sys.stderr)
    else:
        print(f"REFUSED: another client has {', '.join(others)} loaded and the computed room is {rep['room']:.1f} GiB, "
              f"{need:.0f} GiB are needed; it is left alone, not used, not unloaded; nothing was started; the Owner decides",
              file=sys.stderr)
    return EXIT_REFUSED


def cmd_foreign_check(a):
    """Before any load and before each teacher run. Exit 0: no model of another client besides DeepSeek is loaded, or it is idle
    and the computed room fits (B124h); 2 refused. With --own-model loaded, nothing more is needed (need 0). A foreign
    DeepSeek copy is not counted (the W84 path decides about it). B124h: a server that does not answer is waited for up to
    --server-wait-min minutes (a line per minute); with --foreign-wait-min N > 0 a foreign model that does NOT FIT is waited out
    for at most N minutes (a poll per minute, nothing unloaded), bracketed by FOREIGN-WAIT-START/END lines for the HEARTBEAT."""
    def pause():
        if not a.no_sleep:
            time.sleep(60)

    def read_waiting():
        waited = 0
        while True:
            try:
                return read_status(a)
            except Unreadable as e:
                if waited >= a.server_wait_min:
                    print(f"REFUSED: {e}; waited {a.server_wait_min} minutes without an answer; the check fails closed, "
                          "nothing was started", file=sys.stderr)
                    return None
                waited += 1
                print(f"[server] the server does not answer ({e}); waiting for it: minute {waited} of {a.server_wait_min}",
                      flush=True)
                pause()

    def verdict(st):
        others = other_models(st, a.own_model)
        if not others:
            return "none", None
        skip = [m for m in st["loaded"] if m.startswith(W84_PREFIX) and m != a.own_model]
        need = 0.0 if (a.own_model and a.own_model in st["loaded"]) else a.need_free_gib
        v, rep = check_room(a, st, need, skip, a.own_model)
        return v, (need, rep)

    try:
        st = read_waiting()
        if st is None:
            return EXIT_REFUSED
        v, info = verdict(st)
        if v == "short" and a.foreign_wait_min > 0:
            names = ", ".join(other_models(st, a.own_model))
            print(f"FOREIGN-WAIT-START {names} | another client's model that does not fit; nothing is unloaded; at most "
                  f"{a.foreign_wait_min:g} minutes, a poll per minute", flush=True)
            waited = 0
            while v == "short" and waited < a.foreign_wait_min:
                waited += 1
                pause()
                st2 = read_waiting()
                if st2 is None:
                    return EXIT_REFUSED
                st = st2
                v, info = verdict(st)
                names = ", ".join(other_models(st, a.own_model))
                print(f"[foreign-wait] {names or 'the model'} {'is still loaded by another client' if names else 'is gone'}: "
                      f"{waited} min of {a.foreign_wait_min:g} waited", flush=True)
            print(f"FOREIGN-WAIT-END {'fits now' if v in ('fits', 'none') else 'still does not fit'} after {waited} min", flush=True)
    except Unreadable as e:
        print(f"REFUSED: {e}; the check fails closed, nothing was started", file=sys.stderr)
        return EXIT_REFUSED
    if v == "none":
        print(f"[server] no loaded model other than {W84_PREFIX}* ({len(st['loaded'])} loaded)", flush=True)
        return 0
    if v == "fits":
        print(f"[server] another client's {', '.join(other_models(st, a.own_model))} is loaded and left alone: the computed room "
              "fits", flush=True)
        return 0
    skip = [m for m in st["loaded"] if m.startswith(W84_PREFIX) and m != a.own_model]
    need = info[0] if info else a.need_free_gib
    return refuse_other_models(st, a.own_model, a, need, skip)


def cmd_server_check(a):
    """Before the GPU terms job and before the teacher is loaded. Exit 0 go; 2 refused (nothing started; wait for the Owner)."""
    need = a.need_free_gib
    st = None
    try:
        for i in range(max(1, a.busy_polls)):
            st = read_status(a)
            busy = st["active"] + st["waiting"]
            if busy == 0:
                break
            print(f"[server] {st['active']} active and {st['waiting']} waiting requests: waiting (poll {i + 1} of "
                  f"{a.busy_polls})", flush=True)
            if i + 1 < a.busy_polls and not a.no_sleep:
                time.sleep(a.busy_interval)
        else:
            print(f"REFUSED: another client is active on the model server ({st['active']} active, {st['waiting']} waiting "
                  "after the wait); nothing was started; the Owner decides (W2)", file=sys.stderr)
            return EXIT_REFUSED
        free, swap = machine_memory(a)
        resumed_now = bool(a.model and a.model in st["loaded"])
        rc = refuse_other_models(st, a.model, a, 0.0 if resumed_now else need)      # B124h (i): the computed room
        if rc is not None:
            return rc
    except Unreadable as e:
        print(f"REFUSED: {e}; the check fails closed, nothing was started", file=sys.stderr)
        return EXIT_REFUSED
    own, why = ownership(a.model, a.marker, st)
    if own in ("foreign", "unknown"):
        print(f"REFUSED: {a.model} is loaded and {why}; it may be another client's copy (W2: left alone, not used, not "
              "unloaded); the Owner decides", file=sys.stderr)
        return EXIT_REFUSED
    if own == "absent" and a.marker and Path(a.marker).exists():
        Path(a.marker).unlink()
        print(f"[server] a leftover marker of this chain was removed: {a.model} is not loaded", flush=True)
    resumed = own == "ours"
    foreign = [m for m in st["loaded"] if m != a.model]
    if not resumed and free < need:
        print(f"REFUSED: {free:.0f} GiB free by memory_pressure x the total, {need:.0f} GiB needed for the {a.purpose}; "
              f"{len(foreign)} other loaded model(s) are left alone (W2); nothing was started", file=sys.stderr)
        return EXIT_REFUSED
    if swap >= MAX_SWAP_GB and not resumed:      # the brief's swap rule is a before-loading rule
        print(f"REFUSED: swap used {swap:.2f} GB, at least {MAX_SWAP_GB:.0f} GB; nothing was started", file=sys.stderr)
        return EXIT_REFUSED
    print(f"[server] go ({a.purpose}): idle (0 active, 0 waiting), {free:.0f} GiB free (need {need:.0f}"
          f"{', not needed: our copy is loaded' if resumed else ''}), swap {swap:.2f} GB, {len(foreign)} other loaded "
          f"model(s) left alone", flush=True)
    return 0


def post_unload(a, model):
    """The admin unload of `model` and the wait until it is gone. -> (ok, message). The caller has checked who owns it."""
    if a.stub_status:
        f = Path(a.stub_status)
        d = json.loads(f.read_text())
        d["loaded_models"] = [m for m in d.get("loaded_models", []) if m != model]
        (d.get("model_last_access") or {}).pop(model, None)
        f.write_text(json.dumps(d))
        code, body = 200, "stub"
    else:
        try:
            import httpx
            base, headers = live_base(a.url)
            r = httpx.post(f"{base}/admin/api/models/{model}/unload", headers=headers, timeout=300)
            code, body = r.status_code, r.text[:120].replace("\n", " ")
        except Exception as e:
            return False, f"the unload request failed ({type(e).__name__})"
    if not 200 <= code < 300:
        return False, f"the server answered {code} ({body})"
    waited = 0
    while True:
        try:
            if model not in read_status(a)["loaded"]:
                break
        except Unreadable as e:
            return False, str(e)
        if waited >= 600:
            return False, "accepted but the model is still loaded after 600 s"
        time.sleep(0 if a.no_sleep else 5)
        waited += 5
    return True, f"the server answered {code}; gone after {waited} s"


def cmd_unload(a):
    """Unload our model: only with our marker, only when no request is active or waiting, then wait until it is gone.
    Another client's copy (no marker) is never touched."""
    marker = Path(a.marker)
    try:
        st = read_status(a)
    except Unreadable as e:
        print(f"unload: {e}; the model stays loaded, the marker stays", file=sys.stderr)
        return EXIT_REFUSED
    own, why = ownership(a.model, str(marker), st)
    if own == "absent":
        marker.unlink(missing_ok=True)
        print(f"[unload] {a.model} is not loaded; marker removed")
        return 0
    if own != "ours":
        print(f"unload: {a.model} is loaded and {why}: not touched (W2)", file=sys.stderr)
        return EXIT_REFUSED
    for i in range(max(1, a.idle_polls)):
        try:
            st = read_status(a)
        except Unreadable as e:
            print(f"unload: {e}; the model stays loaded, the marker stays", file=sys.stderr)
            return EXIT_REFUSED
        if st["active"] + st["waiting"] == 0:
            break
        print(f"[unload] {st['active']} active, {st['waiting']} waiting: not unloading yet (poll {i + 1})", flush=True)
        if not a.no_sleep:
            time.sleep(a.busy_interval)
    else:
        print("unload: a request is still active or waiting; the model stays loaded, the marker stays", file=sys.stderr)
        return EXIT_REFUSED
    ok, msg = post_unload(a, a.model)
    if not ok:
        print(f"unload: {msg}; the model stays loaded, the marker stays", file=sys.stderr)
        return EXIT_REFUSED
    marker.unlink(missing_ok=True)
    print(f"[unload] {a.model} unloaded ({msg}); marker removed")
    return 0


W84_PREFIX = "DeepSeek-V4.1-Flash"
W84_IDLE_S, W84_TOTAL_S, W84_POLL_S = 600.0, 1800.0, 30.0


def cmd_w84_foreign(a):
    """W84 (the Owner, extending W16 to M8): another client's DeepSeek-V4.1-Flash that is loaded when the teacher stage starts may
    be unloaded, only after 10 continuous minutes with no active and no waiting request (polled every 30 s; any request restarts
    the 10 minutes) and, where the admin model list reports a last access, with that last access at least 10 minutes old.
    Exit 2 after 30 minutes in all. Any other model of another client is never touched. Prints one line per unload:
    `W84-UNLOADED <id> | <idle evidence>`."""
    offset = 0.0

    def vnow():
        return time.time() + offset
    start = vnow()
    idle_since, polls, i = None, 0, 0
    stub = Path(a.stub_status) if a.stub_status else None
    while True:
        try:
            st = read_status(a)
        except Unreadable as e:
            print(f"REFUSED: {e}; the check fails closed, nothing was unloaded", file=sys.stderr)
            return EXIT_REFUSED
        cands = [m for m in st["loaded"] if m.startswith(a.prefix) and not (m == a.own_model and ownership(
            m, a.marker, st)[0] == "ours")]
        if not cands:
            print("[W84] no foreign DeepSeek-V4.1-Flash is loaded" if polls == 0 else "[W84] the foreign copy is gone")
            return 0
        polls += 1
        busy = st["active"] + st["waiting"] > 0
        if stub is not None:
            d = json.loads(stub.read_text())
            busy = busy or i in (d.get("w84_busy_at") or []) or (bool(d.get("w84_busy_every")) and i > 0 and i % d["w84_busy_every"] == 0)
        t = vnow()
        if busy:
            if idle_since is not None:
                print(f"[W84] poll {i}: a request is active or waiting: the idle wait starts again", flush=True)
            idle_since = None
        elif idle_since is None:
            idle_since = t
        eff = 0.0 if idle_since is None else t - idle_since
        ages = {m: (t - st["last_access"][m]) for m in cands if m in st["last_access"]}
        if ages:
            eff = min(eff, min(ages.values()))
        if idle_since is not None and eff >= W84_IDLE_S:
            evid = (f"idle {eff:.0f} s: no active and no waiting request on {polls} polls 30 s apart; last access "
                    + (", ".join(f"{m} {ages[m]:.0f} s ago" for m in sorted(ages)) if ages else "not reported by the server"))
            for m in cands:
                ok, msg = post_unload(a, m)
                if not ok:
                    print(f"REFUSED: the unload of {m} failed ({msg}); nothing else was touched", file=sys.stderr)
                    return EXIT_REFUSED
                print(f"W84-UNLOADED {m} | {evid}", flush=True)
            return 0
        if t - start >= W84_TOTAL_S:
            print(f"REFUSED: another client's {', '.join(cands)} was not idle for {W84_IDLE_S / 60:.0f} minutes within "
                  f"{W84_TOTAL_S / 60:.0f} minutes (W84); nothing was unloaded; the Owner decides", file=sys.stderr)
            return EXIT_REFUSED
        print(f"[W84] poll {i}: another client's {', '.join(cands)} is "
              + (f"idle for {eff:.0f} s of {W84_IDLE_S:.0f} s" if idle_since is not None else "busy")
              + f"; waiting ({t - start:.0f} s of at most {W84_TOTAL_S:.0f} s used)", flush=True)     # B124f item 6: every poll, 30 s apart
        i += 1
        if a.no_sleep:
            offset += W84_POLL_S
        else:
            time.sleep(W84_POLL_S)


# ---------------------------------------------------------------- the perturbation draw

N_PERTURB_CAP = 90   # requests in all for the perturbations, retries included


def _plan_write(plan, rec):
    Path(plan).write_text(json.dumps(rec, indent=1, sort_keys=True) + "\n", encoding="utf-8")


def _perturb_row(r, dtype):
    return {"id": str(r["id"]), "defect_type": dtype, "question": r["question"], "messages": r["messages"]}


def cmd_perturb_select(a):
    """The first n of the seeded order of the pool get the types in equal shares; the rest of the order is the spare pool for
    replacements (perturb-replace). Written once."""
    import m8_teacher as T
    out = Path(a.out_dir)
    out.mkdir(parents=True, exist_ok=True)
    plan = out / "PERTURB_PLAN.json"
    if plan.exists():
        rec = json.loads(plan.read_text())
        if rec["pair_teacher_sha256"] != sha_file(a.pair_teacher):
            print("perturb-select: the pair teacher file changed since the plan was written; never redrawn", file=sys.stderr)
            return EXIT_REFUSED
        print(f"perturb-select: plan already written ({plan}): {rec['n']} rows, {rec['by_type']}, "
              f"{len(rec['replacements'])} replacements (not redrawn)")
        return 0
    withheld = {str(r["id"]) for r in read_jsonl(a.withheld)}
    rows = [r for r in read_jsonl(a.pair_teacher)
            if r.get("kept") == "pending_read" and r.get("answer") and str(r["id"]) not in withheld]
    order = list(rows)
    random.Random(a.seed).shuffle(order)
    n = min(a.n, len(order))
    pick, spares = order[:n], order[n:]
    types = T.assign_defect_types([str(r["id"]) for r in pick], a.seed)
    write_jsonl(out / "perturb_input.jsonl", [_perturb_row(r, types[str(r["id"])]) for r in pick])
    rec = {"seed": a.seed, "n": n, "wanted": a.n, "pool": len(rows), "shortfall": a.n - n,
           "pool_rule": "pair rows that are pending_read after the checks, without the abstention prompts (P-31 gives those "
                        "their own rejected answers); the seeded order, the first n are used, the rest are the spares",
           "by_type": dict(Counter(types.values())), "target_by_type": dict(Counter(types.values())),
           "spares": [str(r["id"]) for r in spares], "replacements": [], "request_cap": N_PERTURB_CAP,
           "pair_teacher_sha256": sha_file(a.pair_teacher), "withheld_sha256": sha_file(a.withheld),
           "input_sha256": sha_file(out / "perturb_input.jsonl")}
    _plan_write(plan, rec)
    print(f"perturb-select: {n} of a pool of {len(rows)} (seed {a.seed}), {rec['by_type']}, {len(spares)} spares"
          + (f"; SHORT by {a.n - n}" if n < a.n else ""))
    return 0


def cmd_perturb_replace(a):
    """After a perturbation run: every failed row that has no replacement yet gets the next spare, with the same defect
    type, appended to perturb_input.jsonl and recorded in the plan. Stops when the spares or the request cap are used up
    (every unfinished row needs at least one request). Prints `added N` (0: nothing more to run)."""
    out = Path(a.out_dir)
    plan = out / "PERTURB_PLAN.json"
    rec = json.loads(plan.read_text())
    result = {r["id"]: r for r in read_jsonl(out / "perturb.jsonl")} if (out / "perturb.jsonl").exists() else {}
    inp = read_jsonl(out / "perturb_input.jsonl")
    pair = {str(r["id"]): r for r in read_jsonl(a.pair_teacher)}
    used = sum(int(r.get("attempts") or 0) for r in result.values())
    pending = [r for r in inp if r["id"] not in result]
    replaced = {x["failed"] for x in rec["replacements"]}
    added, notes = [], []
    for r in inp:
        row = result.get(r["id"])
        if not row or row.get("status") != "failed" or r["id"] in replaced:
            continue
        if not rec["spares"]:
            notes.append(f"no spare left for {r['id']} ({r['defect_type']})")
            continue
        if used + len(pending) + len(added) >= rec["request_cap"]:
            notes.append(f"the cap of {rec['request_cap']} requests leaves no room for a replacement of {r['id']}")
            continue
        sid = rec["spares"].pop(0)
        added.append(_perturb_row(pair[sid], r["defect_type"]))
        rec["replacements"].append({"failed": r["id"], "replacement": sid, "defect_type": r["defect_type"]})
    if added:
        write_jsonl(out / "perturb_input.jsonl", inp + added)
        rec["input_sha256"] = sha_file(out / "perturb_input.jsonl")
    rec["notes"] = sorted(set(rec.get("notes", [])) | set(notes))
    ok = Counter(r["defect_type"] for r in result.values() if r.get("status") == "ok")
    rec["ok_by_type_now"] = dict(ok)
    _plan_write(plan, rec)
    print(f"perturb-replace: requests used {used} of {rec['request_cap']}, ok by type {dict(ok)}, added {len(added)}"
          + "".join(f"; {n}" for n in notes))
    return 0


def cmd_exclude_rows(a):
    """The pre-teacher exclusion: rows whose id is not in the kept file of the overlap re-check are left out of a new rows
    file (and its ids sidecar). Never redraws; reports the counts."""
    kept = {str(r["id"]) for r in read_jsonl(a.kept)}
    rows = read_jsonl(a.rows)
    side = read_jsonl(Path(a.rows).with_suffix(".ids.jsonl"))
    assert len(rows) == len(side)
    keep_rows, keep_side, dropped = [], [], []
    for r, sd in zip(rows, side):
        if str(sd["id"]) in kept:
            keep_rows.append(r)
            keep_side.append(sd)
        else:
            dropped.append(str(sd["id"]))
    write_jsonl(a.out, keep_rows)
    write_jsonl(Path(a.out).with_suffix(".ids.jsonl"), keep_side)
    print(f"exclude-rows: {Path(a.rows).name}: {len(rows)} rows, {len(dropped)} excluded"
          + (f" ({', '.join(dropped)})" if dropped else "") + f", {len(keep_rows)} left")
    return 0


# ---------------------------------------------------------------- the ledger and the times

def cmd_ledger(a):
    s, e = dt.datetime.fromisoformat(a.start).astimezone(TZ), dt.datetime.fromisoformat(a.end).astimezone(TZ)
    hours = max((e - s).total_seconds(), 0) / 3600
    row = f"| {s:%Y-%m-%d} | {s:%H:%M} | {e:%H:%M} | {hours:.2f} | {a.what} | {a.exclusive} |\n"
    f = Path(a.file)
    f.parent.mkdir(parents=True, exist_ok=True)
    if not f.exists():
        f.write_text("# Studio hours (dry run)\n\n| date | start | end | hours | what | exclusive |\n|---|---|---|---|---|---|\n")
    with f.open("a", encoding="utf-8") as fh:
        fh.write(row)
    print(f"[ledger] {row.strip()}")
    return 0


def stage_times(per_answer=32.0):
    """The inferred stage times from the pilot's rates: 32 s per answer (no verifier), terms 1.45 s per row (58.2 s for 40),
    rows about 7.5 s each on the CPU (the pilot's 40 rows took about 5 minutes), perturbations at the same rate as an answer
    plus the retries."""
    n_sft, n_pair, n_w, n_p = N_SFT, N_PAIR, N_WITHHELD, N_PERTURB
    terms = (n_sft + n_pair) * 58.2 / 40
    rows = (n_sft + n_pair + n_w) * 7.5
    t_sft, t_pair, t_w = n_sft * per_answer, n_pair * per_answer, n_w * per_answer
    t_p = n_p * per_answer * 1.25
    return {"terms_s": terms, "rows_s": rows, "teacher_sft_s": t_sft, "teacher_pair_s": t_pair, "teacher_withheld_s": t_w,
            "perturb_s": t_p, "teacher_total_s": t_sft + t_pair + t_w + t_p}


def cmd_times(a):
    t = stage_times(a.per_answer)
    for k, v in t.items():
        print(f"{k}: {v / 60:.0f} min ({v / 3600:.2f} h)")
    return 0


# ---------------------------------------------------------------- checks after a stage, stubs for the dry run

def cmd_terms_check(a):
    """After the terms job (or on an existing complete file). Every id of the input has a row (missing: 0 allowed); empty replies
    at most --max-empty of the rows (default 2 %); truncated replies at most --max-truncated (default 5 %): RE's expansion limit is
    300 tokens (frozen), so a reply cut at the limit is what RE serves and is accepted as served. The truncated ids are printed and
    recorded (--record)."""
    want = [str(r["id"]) for r in read_jsonl(a.input)]
    got = {str(r["id"]): r for r in read_jsonl(a.terms)}
    missing = [i for i in want if i not in got]
    empty_ids = [i for i in want if i in got and (got[i].get("empty") or not str(got[i].get("terms", "")).strip())]
    trunc_ids = [i for i in want if i in got and got[i].get("truncated")]
    n = len(want)
    print(f"terms-check: {n} wanted, {len(got)} rows, missing {len(missing)}, empty {len(empty_ids)}, truncated {len(trunc_ids)} "
          f"({100 * len(trunc_ids) / max(n, 1):.1f} %; limits: missing {a.max_missing}, empty {a.max_empty:.0%}, "
          f"truncated {a.max_truncated:.0%})")
    if trunc_ids:
        print("terms-check: truncated at max_tokens (accepted as served): " + ", ".join(trunc_ids))
    ok = len(missing) <= a.max_missing and len(empty_ids) <= a.max_empty * n and len(trunc_ids) <= a.max_truncated * n
    if a.record:
        Path(a.record).write_text(json.dumps({"wanted": n, "rows": len(got), "missing": missing, "empty_ids": empty_ids,
                                              "truncated_ids": trunc_ids, "limits": {"max_missing": a.max_missing,
                                              "max_empty": a.max_empty, "max_truncated": a.max_truncated}, "ok": ok},
                                             indent=1, sort_keys=True) + "\n", encoding="utf-8")
    if not ok:
        print("terms-check: REFUSED (a limit above is exceeded)", file=sys.stderr)
        return EXIT_REFUSED
    return 0


def cmd_terms_complete(a):
    """Exit 0 when terms.jsonl is already complete for this input: a row for every id, and the m8_gen done marker records the
    sha256 of this input and as many items. Then the chain runs the check on it and starts no m8_gen. Never writes."""
    try:
        want = [str(r["id"]) for r in read_jsonl(a.input)]
        got = {str(r["id"]) for r in read_jsonl(a.terms)}
        done = json.loads(Path(str(a.terms) + ".done").read_text())
    except (OSError, ValueError, KeyError):
        print("terms-complete: no complete terms file with its done marker")
        return 1
    if set(want) <= got and done.get("input_sha256") == sha_file(a.input) and done.get("items") == len(want):
        print(f"terms-complete: {len(got)} rows for {len(want)} ids and the done marker of this input")
        return 0
    print("terms-complete: the terms file does not match this input")
    return 1


def cmd_rows_check(a):
    """After m8_build_rows.py: its last line is a JSON of counts; every question is written or dropped as an open-eval
    duplicate, none lacks terms or an answer."""
    last = [l for l in Path(a.log).read_text(encoding="utf-8").splitlines() if l.startswith("{")][-1:]
    if not last:
        print("rows-check: no totals line in the log", file=sys.stderr)
        return EXIT_REFUSED
    st = json.loads(last[0])
    print(f"rows-check: questions {st['questions']}, written {st['written']}, dropped_open_eval {st['dropped_open_eval']}, "
          f"no_terms {st['no_terms']}, no_answer {st['no_answer']}"
          + (f", withheld applied {st.get('withheld_applied')}, no effect {st.get('withheld_no_effect')}, no seed "
             f"{st.get('no_seed')}, skipped (seed not in the pack) {st.get('withheld_skipped', 0)}" if "withheld_applied" in st else ""))
    if "withheld_applied" in st:
        rec = {"questions": st["questions"], "applied": st["withheld_applied"], "no_effect": st.get("withheld_no_effect", 0),
               "no_seed": st.get("no_seed", 0), "dropped_open_eval": st["dropped_open_eval"],
               "skipped_seed_not_in_pack": st.get("withheld_skipped", 0)}
        if a.record:
            Path(a.record).write_text(json.dumps(rec, indent=1, sort_keys=True) + "\n", encoding="utf-8")
        if rec["no_effect"] or rec["no_seed"] or rec["dropped_open_eval"] or rec["skipped_seed_not_in_pack"]:
            print(f"rows-check: WARNING {rec['no_effect']} of the withheld rows equal the normal rows (the seed chunk was not in "
                  f"the pack), {rec['skipped_seed_not_in_pack']} were left out for that reason (B124a F15) and "
                  f"{rec['no_seed'] + rec['dropped_open_eval']} were not built: the abstention pairs "
                  f"are {rec['applied']}, not {a.expect}", flush=True)
    if st["questions"] != a.expect or st["no_terms"] or st["written"] + st["dropped_open_eval"] + st.get("withheld_skipped", 0) != a.expect:
        print("rows-check: REFUSED (the counts do not add up to the draw)", file=sys.stderr)
        return EXIT_REFUSED
    return 0


def cmd_stub_status(a):
    f = Path(a.file)
    if a.action == "init":
        loaded = [m for m in (a.loaded or "").split(",") if m]
        f.write_text(json.dumps({"active_requests": 0, "waiting_requests": 0, "loaded_models": loaded,
                                 "busy_polls_left": a.busy, "foreign_active": a.foreign_active,
                                 "model_last_access": {m: time.time() + a.last_access_offset for m in loaded},
                                 "w84_busy_at": [a.w84_busy_at] if a.w84_busy_at >= 0 else [], "w84_busy_every": a.w84_busy_every,
                                 "down_polls_left": a.down_polls,
                                 "leave_after": {m: a.leave_after for m in loaded if not m.startswith(W84_PREFIX)} if a.leave_after else {}}))
    elif a.action == "load":
        d = json.loads(f.read_text())
        if a.model not in d["loaded_models"]:
            d["loaded_models"].append(a.model)
        d.setdefault("model_last_access", {})[a.model] = time.time()
        f.write_text(json.dumps(d))
    elif a.action == "show":
        print(f.read_text())
    return 0


def cmd_stub_terms(a):
    src = read_jsonl(a.input)
    k = int(round(a.truncated_fraction * len(src)))
    write_jsonl(a.out, [{"id": str(r["id"]), "terms": "stub terms of a dry run", "empty": False, "truncated": n < k}
                        for n, r in enumerate(src)])
    Path(str(a.out) + ".done").write_text(json.dumps({"mode": "terms", "items": len(src), "input_sha256": sha_file(a.input),
                                                      "empty": 0, "truncated": k}) + "\n")
    print(f"stub-terms: {len(read_jsonl(a.out))} rows, {k} truncated")
    return 0


def cmd_tree_hash(a):
    """A hash of the names, sizes and modification times under a folder (read-only): taken before and after the terms job to
    show that the served model's folder was not written."""
    h = hashlib.sha256()
    n = 0
    for p in sorted(Path(a.dir).rglob("*")):
        if p.is_file():
            s = p.stat()
            h.update(f"{p.relative_to(a.dir)}\0{s.st_size}\0{s.st_mtime_ns}\n".encode())
            n += 1
    print(f"{h.hexdigest()} {n}")
    return 0


# ---------------------------------------------------------------- the command line

def build_parser():
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    sub = ap.add_subparsers(dest="cmd", required=True)

    def add(name, fn, **kw):
        p = sub.add_parser(name, **kw)
        p.set_defaults(fn=fn)
        return p

    def common(p):
        p.add_argument("--url", default=None)
        p.add_argument("--stub-status", default=None)
        p.add_argument("--stub-mem", default=None)
        p.add_argument("--stub-room", default=None, help="a dry run's physical memory, model sizes and VM sizes (JSON)")
        p.add_argument("--models-dir", default=None, help="the server's model folder (read only; default OMLX_MODELS_DIR or ~/.omlx/models)")
        p.add_argument("--no-sleep", action="store_true")
        p.add_argument("--busy-interval", type=float, default=30.0)

    p = add("start-at", cmd_start_at)
    p.add_argument("--at", required=True)
    p.add_argument("--fake-now", default=None)
    p.add_argument("--no-sleep", action="store_true")
    p = add("window-wait", cmd_window_wait)
    p.add_argument("--fake-now", default=None)
    p.add_argument("--no-sleep", action="store_true")
    p.add_argument("--timeout", type=float, default=600.0)
    p = add("cutoff-check", cmd_cutoff_check)
    p.add_argument("--fake-now", default=None)
    p.add_argument("--night-start", default="22:00", metavar="HH:MM", help="the night's start (default 22:00)")
    p = add("draw", cmd_draw)
    p.add_argument("--bank", required=True)
    p.add_argument("--pilot", required=True)
    p.add_argument("--out-dir", required=True)
    p.add_argument("--n-sft", type=int, default=N_SFT)
    p.add_argument("--n-pair", type=int, default=N_PAIR)
    p.add_argument("--n-withheld", type=int, default=N_WITHHELD)
    p.add_argument("--seed-sft", type=int, default=SEED_SFT)
    p.add_argument("--seed-pair", type=int, default=SEED_PAIR)
    p = add("overlap-record", cmd_overlap_record)
    p.add_argument("--source", default=None)
    p.add_argument("--log", required=True)
    p.add_argument("--out", required=True)
    p = add("server-check", cmd_server_check)
    common(p)
    p.add_argument("--purpose", choices=("terms", "teacher"), required=True)
    p.add_argument("--need-free-gib", type=float, required=True)
    p.add_argument("--model", default=None)
    p.add_argument("--marker", default=None)
    p.add_argument("--busy-polls", type=int, default=20, help="polls (default 20, 30 s apart: 10 minutes) before another "
                                                              "client's activity is a refusal")
    p = add("foreign-check", cmd_foreign_check)
    common(p)
    p.add_argument("--foreign-wait-min", type=float, default=0.0)
    p.add_argument("--server-wait-min", type=int, default=10)
    p.add_argument("--need-free-gib", type=float, default=MIN_FREE_TEACHER)
    p.add_argument("--own-model", default=None)
    p = add("unload", cmd_unload)
    common(p)
    p.add_argument("--model", required=True)
    p.add_argument("--marker", required=True)
    p.add_argument("--idle-polls", type=int, default=20)
    p = add("w84-foreign", cmd_w84_foreign)
    common(p)
    p.add_argument("--prefix", default=W84_PREFIX)
    p.add_argument("--own-model", required=True)
    p.add_argument("--marker", required=True)
    p = add("perturb-select", cmd_perturb_select)
    p.add_argument("--pair-teacher", required=True)
    p.add_argument("--withheld", required=True)
    p.add_argument("--out-dir", required=True)
    p.add_argument("--n", type=int, default=N_PERTURB)
    p.add_argument("--seed", type=int, default=SEED_PERTURB)
    p = add("perturb-replace", cmd_perturb_replace)
    p.add_argument("--pair-teacher", required=True)
    p.add_argument("--out-dir", required=True)
    p = add("exclude-rows", cmd_exclude_rows)
    p.add_argument("--rows", required=True)
    p.add_argument("--kept", required=True)
    p.add_argument("--out", required=True)
    p = add("ledger", cmd_ledger)
    p.add_argument("--file", required=True)
    p.add_argument("--what", required=True)
    p.add_argument("--start", required=True)
    p.add_argument("--end", required=True)
    p.add_argument("--exclusive", default="yes")
    p = add("terms-check", cmd_terms_check)
    p.add_argument("--input", required=True)
    p.add_argument("--terms", required=True)
    p.add_argument("--max-missing", type=int, default=0)
    p.add_argument("--max-empty", type=float, default=0.02)
    p.add_argument("--max-truncated", type=float, default=0.05)
    p.add_argument("--record", default=None)
    p = add("terms-complete", cmd_terms_complete)
    p.add_argument("--input", required=True)
    p.add_argument("--terms", required=True)
    p = add("rows-check", cmd_rows_check)
    p.add_argument("--log", required=True)
    p.add_argument("--expect", type=int, required=True)
    p.add_argument("--record", default=None)
    p = add("stub-status", cmd_stub_status)
    p.add_argument("action", choices=("init", "load", "show"))
    p.add_argument("--file", required=True)
    p.add_argument("--loaded", default="")
    p.add_argument("--busy", type=int, default=0)
    p.add_argument("--foreign-active", action="store_true")
    p.add_argument("--last-access-offset", type=float, default=0.0)
    p.add_argument("--w84-busy-at", type=int, default=-1)
    p.add_argument("--w84-busy-every", type=int, default=0)
    p.add_argument("--down-polls", type=int, default=0, help="the stub server does not answer the first N status reads")
    p.add_argument("--leave-after", type=int, default=0, help="a loaded model that is not DeepSeek leaves after N status reads")
    p.add_argument("--model", default=None)
    p = add("stub-terms", cmd_stub_terms)
    p.add_argument("--truncated-fraction", type=float, default=0.0)
    p.add_argument("--input", required=True)
    p.add_argument("--out", required=True)
    p = add("tree-hash", cmd_tree_hash)
    p.add_argument("--dir", required=True)
    p = add("times", cmd_times)
    p.add_argument("--per-answer", type=float, default=32.0)
    return ap


def main(argv=None):
    a = build_parser().parse_args(argv)
    return a.fn(a)


if __name__ == "__main__":
    sys.exit(main())
