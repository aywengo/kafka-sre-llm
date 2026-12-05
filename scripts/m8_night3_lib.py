#!/usr/bin/env python3
"""M8 night 3 (B197): the helpers of scripts/m8_night3.sh, the SFT arms (LoRA, DoRA, top-8) to the half-way stop. CPU only. The
only network use is the model server's /api/status (read through scripts/m8_night2_lib.py, whose functions are imported, not
copied); the address and the key are never printed or written. This chain loads and unloads no model on the server.

Subcommands (each prints one or a few lines; the exit code is the decision):
  plan         [--sft-dir D]                    the dry run: every command, gate and path, nothing run, nothing written
  guard-args   --arm A --log F --heartbeat F    the guard's flags (the one source of the chain and the plan)
  arm-info     --config F                       the arm's run_dir, steps, stop_after_steps, config hash (refuses a config the chain must not run)
  record       --sft-dir D --arms A,B,C         write the hash record once (never overwritten); on later starts compare against it
  train-gate   --need-free-gib N [--swap-rule strict|stale-ok]  the server and memory gate before an arm (exit 2 = refused);
               stale-ok (B232, opt-in): swap >= 1 GB passes on two quiet vm_stat reads 30 s apart (see stale_swap)
  others       [--wait-min N]                   no other guarded job, trainer, teacher or generation job may run (exit 2 = one does)
  lock         acquire|release --file F --pid P one chain at a time
  watch        --log F ... -- GUARD CMD         run the guard as a child, one chain-log line per step, SIGTERM to the guard at the cutoff
  check-arm    --config F --log F --record F    the sanity checks after an arm
  status       --state S --note T               runs/v3/status.json, as night 2's chain writes it
Exit codes of the chain (scripts/m8_night3.sh): 0 done, 1 an arm failed, 2 refused (gate, lock, inputs), 3 a sanity check failed,
5 the 07:55 cutoff was reached (the guard was sent SIGTERM; the next night resumes).
"""
import argparse
import datetime as dt
import hashlib
import json
import math
import os
import re
import signal
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
for p in (str(ROOT), str(ROOT / "scripts")):
    if p not in sys.path:
        sys.path.insert(0, p)

import m8_night2_lib as L  # noqa: E402  (the night 2 helpers, reused as they are)
import m8_train as TR      # noqa: E402  (the trainer's own config loader and hash; stdlib at import, no mlx)

EXIT_OK, EXIT_FAILED, EXIT_REFUSED, EXIT_SANITY, EXIT_CUTOFF = 0, 1, 2, 3, 5
ARMS = ("lora", "dora", "top8")
STEPS, STOP_AFTER = 27, 13                      # H-28 (B194, ruled 1 Dec): 27 x 8 x 1 = 216 <= 219 rows; P-86 option A, half
# The rows file of H-17 (B194's report, runs/m8/reports/b194_h17_h28.md).
ROWS_SHA = "a6c1c2b094b1a9533854ebb93434ac9452fb295a97ab2d69265bd450eacca6a1"
# PROPOSED, NEEDS THE CONDUCTOR'S RULING (freeze 7.1 gives no room figure for training). Basis: the largest peak measured at 8,192
# tokens is DoRA's, 119.5 GB of mlx peak memory (B100, mlx_lm.lora, decimal GB = 111.3 GiB); LoRA 96.3 GB (B100; B107 97.9 GB) and
# top-8 91.8 GB (B100); the longest row of tonight's rows is 8,060 tokens. B100's DoRA and top-8 figures came from mlx_lm.lora, not
# from m8_train.py (whose first real run is tonight). 150 GiB is the DoRA peak plus about 35 %.
TRAIN_NEED_FREE_GIB = 150.0
ARM_LOG_STEP = re.compile(r"^step (\d+)/(\d+) loss (\S+) ")
STALL_MIN = 30           # the trainer logs once per optimiser step (8 microbatches of about 95 s); night 2's teacher uses 30 too
LIB_REL = "scripts/m8_night3_lib.py"
OTHER_JOB_PATTERN = r"run_guarded\.py|m8_teacher\.py|m8_gen\.py|m8_train\.py|mlx_lm"


FAKE_NOW = None     # a rehearsal's frozen clock (--fake-now), set by cmd_watch


def now():
    if FAKE_NOW:
        return dt.datetime.fromisoformat(FAKE_NOW).astimezone()
    return dt.datetime.now().astimezone()


def iso():
    return now().isoformat(timespec="seconds")


def sha_file(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def tilde(s):
    return str(s).replace(os.path.expanduser("~"), "~")


def load_arm(config):
    """-> the trainer's own validated config, plus the checks this chain adds: a half-way stop must be set (without it the arm
    would run to train.done) and every save must be kept (the chain never passes --allow-sparse-saves)."""
    cfg = TR.load_config(config)
    if cfg["stop_after_steps"] is None:
        raise TR.ConfigError("stop_after_steps is not set: the arm would run to train.done; night 3 stops each arm at half")
    if cfg["save_every_steps"] != 1:
        raise TR.ConfigError(f"save_every_steps is {cfg['save_every_steps']}: the chain never passes --allow-sparse-saves")
    return cfg


# ---------------------------------------------------------------- arm-info and the hash record
def arm_summary(config):
    cfg = load_arm(config)
    return {"config": str(config), "run_dir": cfg["run_dir"], "steps": cfg["steps"], "stop_after_steps": cfg["stop_after_steps"],
            "config_sha": TR.config_sha(cfg), "config_file_sha256": sha_file(config), "data": cfg["data"], "method": cfg["method"]}


def cmd_arm_info(a):
    try:
        s = arm_summary(a.config)
    except (TR.ConfigError, OSError) as e:
        print(f"REFUSED: {tilde(e)}", file=sys.stderr)
        return EXIT_REFUSED
    if a.field:
        print(s[a.field])
    else:
        print(json.dumps(s, sort_keys=True))
    return 0


def record_path(sft_dir):
    return Path(sft_dir) / "night3_record.json"


def cmd_record(a):
    """The first start records each arm's config hash, the config file's sha256 and the rows file's sha256; the record is never
    overwritten. A later start (the same night's rerun, or the next night) compares the files against it: a difference is exit 3."""
    sft = Path(a.sft_dir)
    cur = {"rows_sha256": None, "arms": {}}
    try:
        for arm in a.arms.split(","):
            s = arm_summary(sft / f"cfg_{arm}.yaml")
            cur["arms"][arm] = {"config_sha": s["config_sha"], "config_file_sha256": s["config_file_sha256"],
                                "steps": s["steps"], "stop_after_steps": s["stop_after_steps"]}
            cur["rows_sha256"] = sha_file(s["data"])
    except (TR.ConfigError, OSError) as e:
        print(f"REFUSED: {tilde(e)}", file=sys.stderr)
        return EXIT_REFUSED
    if a.expect_rows_sha and cur["rows_sha256"] != a.expect_rows_sha:
        print(f"REFUSED: the rows file has sha256 {cur['rows_sha256']}, H-17's is {a.expect_rows_sha}", file=sys.stderr)
        return EXIT_REFUSED
    rp = record_path(sft)
    if not rp.exists():
        rec = {"recorded": iso(), **cur}
        tmp = rp.with_name("." + rp.name + ".tmp")
        tmp.write_text(json.dumps(rec, indent=1, sort_keys=True))
        os.rename(tmp, rp)
        for arm, v in cur["arms"].items():
            print(f"[record] {arm}: config hash {v['config_sha']}, file sha256 {v['config_file_sha256']}")
        print(f"[record] rows sha256 {cur['rows_sha256']}; written to {rp.name} (never overwritten)")
        return 0
    rec = json.loads(rp.read_text())
    bad = []
    if rec.get("rows_sha256") != cur["rows_sha256"]:
        bad.append(f"rows sha256 {cur['rows_sha256']} (recorded {rec.get('rows_sha256')})")
    for arm, v in cur["arms"].items():
        r = rec["arms"].get(arm, {})
        for k in ("config_sha", "config_file_sha256", "steps", "stop_after_steps"):
            if r.get(k) != v[k]:
                bad.append(f"{arm} {k} {v[k]} (recorded {r.get(k)})")
    if bad:
        print("SANITY FAILED: the configs or rows differ from the record made at the first start: " + "; ".join(bad), file=sys.stderr)
        return EXIT_SANITY
    for arm, v in cur["arms"].items():
        print(f"[record] {arm}: config hash {v['config_sha']} equals the record of {rec['recorded']}")
    return 0


# ---------------------------------------------------------------- the gates
class Gate:
    """The namespace night 2's read_status, machine_memory and check_room read."""
    def __init__(self, a):
        self.url = a.url
        self.stub_status, self.stub_mem, self.stub_room = a.stub_status, a.stub_mem, a.stub_room
        self.models_dir = a.models_dir
        self.no_sleep = a.no_sleep


def cmd_train_gate(a):
    """Before every arm (freeze 7.1, W2; this chain loads and unloads nothing on the server): another client's active or waiting
    request is waited out (--busy-polls polls, --busy-interval apart: 10 minutes by default), then refused. Memory: the
    memory_pressure free figure minus the reported size of EVERY loaded model, DeepSeek included (the chain cannot unload it, so
    the W84 skip does not apply; B137), must be at least --need-free-gib; swap under 1 GB. An unknown size or an unreadable figure
    fails closed. B232: with --swap-rule stale-ok a swap of 1 GB or more is judged by stale_swap (default strict: today's rule).
    Exit 0 go, 2 refused."""
    g = Gate(a)
    need = a.need_free_gib
    try:
        st = None
        for i in range(max(1, a.busy_polls)):
            st = L.read_status(g)
            if st["active"] + st["waiting"] == 0:
                break
            print(f"[server] {st['active']} active and {st['waiting']} waiting requests: waiting (poll {i + 1} of {a.busy_polls})",
                  flush=True)
            if i + 1 < a.busy_polls and not a.no_sleep:
                time.sleep(a.busy_interval)
        else:
            print(f"REFUSED: another client is active on the model server ({st['active']} active, {st['waiting']} waiting after "
                  "the wait); nothing was started; the Owner decides (W2)", file=sys.stderr)
            return EXIT_REFUSED
        free, swap = L.machine_memory(g)
        verdict, rep = L.check_room(g, st, need)          # prints the [room] line; no skip, no own model: every loaded model counts
    except L.Unreadable as e:
        print(f"REFUSED: {e}; the check fails closed, nothing was started", file=sys.stderr)
        return EXIT_REFUSED
    loaded = ", ".join(sorted(st["loaded"])) or "none"
    if verdict == "unknown":
        print("REFUSED: a loaded model's size is unknown (" + ", ".join(f"{m}: {w}" for m, w in sorted(rep["unknown"].items()))
              + f"); loaded: {loaded}; nothing was started; the Owner decides", file=sys.stderr)
        return EXIT_REFUSED
    if verdict == "short":
        print(f"REFUSED: the computed room is {rep['room']:.1f} GiB, {need:.0f} GiB are needed for training (PROPOSED figure, "
              f"B197); loaded: {loaded} (left alone, never unloaded by this chain); nothing was started", file=sys.stderr)
        return EXIT_REFUSED
    if swap >= L.MAX_SWAP_GB:
        if getattr(a, "swap_rule", "strict") != "stale-ok":
            print(f"REFUSED: swap used {swap:.2f} GB, at least {L.MAX_SWAP_GB:.0f} GB; nothing was started", file=sys.stderr)
            return EXIT_REFUSED
        ok, why, room = stale_swap(a, g, free, swap, rep["room"], need)
        if not ok:
            print(f"REFUSED: swap used {swap:.2f} GB, at least {L.MAX_SWAP_GB:.0f} GB, and the stale-swap rule (B232) does not hold: "
                  f"{why}; nothing was started", file=sys.stderr)
            return EXIT_REFUSED
        print(f"[server] go (training): idle (0 active, 0 waiting), room {room:.0f} GiB (need {need:.0f} + {STALE_EXTRA_GIB:.0f}), swap "
              f"{swap:.2f} GB stale (swap rule stale-ok, B232), loaded models left alone: {loaded}", flush=True)
        return 0
    print(f"[server] go (training): idle (0 active, 0 waiting), room {rep['room']:.0f} GiB (need {need:.0f}), swap {swap:.2f} GB, "
          f"loaded models left alone: {loaded}", flush=True)
    return 0


# B232 (opt-in, off by default): the stale-swap rule. Swap of 1 GB or more passes only when two quiet reads STALE_QUIET_S apart show
# vm_stat's Pageouts and Swapouts unchanged, the swap not grown, and the room at least the need plus STALE_EXTRA_GIB.
STALE_QUIET_S, STALE_EXTRA_GIB = 30.0, 30.0
VM_COUNTERS = ("Pageouts", "Swapouts")


def vm_counters(g, read):
    """-> {"Pageouts": int, "Swapouts": int} from vm_stat (read 1 or 2). A stub (--stub-mem) plants them as "pageouts" and
    "swapouts" (read 1) and, for read 2, the same keys under "second" (absent: read 1's values). Fail closed: Unreadable."""
    if g.stub_mem:
        try:
            d = json.loads(Path(g.stub_mem).read_text())
        except Exception as e:
            raise L.Unreadable(f"the stub memory file could not be read ({type(e).__name__})") from None
        src = {**d, **(d.get("second") or {})} if read == 2 else d
        out = {}
        for k in VM_COUNTERS:
            v = src.get(k.lower())
            if not isinstance(v, int) or isinstance(v, bool) or v < 0:
                raise L.Unreadable(f"vm_stat's {k} counter could not be read (read {read}: {v!r})")
            out[k] = v
        return out
    try:
        txt = subprocess.run(["vm_stat"], capture_output=True, text=True, timeout=20).stdout
    except Exception as e:
        raise L.Unreadable(f"vm_stat could not be run ({type(e).__name__})") from None
    out = {}
    for k in VM_COUNTERS:
        m = re.search(rf"^{k}:\s*(\d+)\.?\s*$", txt, re.M)
        if not m:
            raise L.Unreadable(f"vm_stat's {k} counter could not be read (read {read})")
        out[k] = int(m.group(1))
    return out


def second_memory(g):
    """Read 2 of free and swap: the live figures, or the stub's with its "second" keys over read 1's."""
    if g.stub_mem:
        try:
            d = json.loads(Path(g.stub_mem).read_text())
            d = {**d, **(d.get("second") or {})}
            return float(d["free_gib"]), float(d["swap_gb"])
        except Exception as e:
            raise L.Unreadable(f"the stub memory file could not be read ({type(e).__name__})") from None
    return L.machine_memory(g)


def stale_swap(a, g, free1, swap1, room1, need):
    """-> (ok, reason, room). Read 1 (the gate's swap and free, the counters), a quiet wait, read 2. Room at read 2 = room 1 plus the
    change of the free figure; the smaller of the two counts. One [swap] line with both reads, the room, the need and the outcome.
    An unreadable counter or figure fails (refused)."""
    bar = need + STALE_EXTRA_GIB
    try:
        c1 = vm_counters(g, 1)
        if g.no_sleep:
            waited = f"{a.swap_quiet_s:g} s (not slept: --no-sleep)"
        else:
            time.sleep(a.swap_quiet_s)
            waited = f"{a.swap_quiet_s:g} s"
        free2, swap2 = second_memory(g)
        c2 = vm_counters(g, 2)
    except L.Unreadable as e:
        print(f"[swap] stale-ok rule (B232): swap {swap1:.2f} GB; a read failed: {e}; room {room1:.1f} GiB, need {need:.0f} + "
              f"{STALE_EXTRA_GIB:.0f} = {bar:.0f} GiB; outcome: REFUSED", flush=True)
        return False, f"{e} (the rule fails closed)", room1
    room = min(room1, room1 + (free2 - free1))
    why = []
    moved = [k for k in VM_COUNTERS if c2[k] != c1[k]]
    if moved:
        why.append(f"{' and '.join(moved)} moved")
    if swap2 > swap1:
        why.append(f"the swap grew from {swap1:.2f} to {swap2:.2f} GB")
    if room < bar:
        why.append(f"the room {room:.1f} GiB is under the need plus {STALE_EXTRA_GIB:.0f} ({bar:.0f} GiB)")
    print(f"[swap] stale-ok rule (B232): read 1 swap {swap1:.2f} GB, Pageouts {c1['Pageouts']}, Swapouts {c1['Swapouts']}; "
          f"read 2 after {waited}: swap {swap2:.2f} GB, Pageouts {c2['Pageouts']}, Swapouts {c2['Swapouts']}; room {room:.1f} GiB "
          f"(read 1 {room1:.1f}), need {need:.0f} + {STALE_EXTRA_GIB:.0f} = {bar:.0f} GiB; outcome: "
          + ("go (stale swap)" if not why else "REFUSED (" + "; ".join(why) + ")"), flush=True)
    return (not why), "; ".join(why), room


def other_jobs(a):
    if a.stub_others is not None:
        return [l for l in a.stub_others.split(";") if l]
    r = subprocess.run(["pgrep", "-fl", OTHER_JOB_PATTERN], capture_output=True, text=True, timeout=30)
    mine = {str(os.getpid()), str(os.getppid())}
    out = []
    for line in r.stdout.splitlines():
        pid = line.split(None, 1)[0]
        if pid not in mine and "m8_night3" not in line:
            out.append(tilde(line)[:120])
    return out


def cmd_others(a):
    """Our own jobs: no guarded job, trainer, teacher or generation job may run beside an arm. Waits --wait-min (a line per minute),
    then refuses (night 2's rule). With a stub (--stub-others 'a;b'), the list is planted and does not change."""
    waited = 0
    while True:
        jobs = other_jobs(a)
        if not jobs:
            print("[jobs] no other guarded job, trainer, teacher or generation job runs", flush=True)
            return 0
        if waited >= a.wait_min:
            print(f"REFUSED: another job still runs after {a.wait_min:g} min ({jobs[0]}); this chain does not start next to it",
                  file=sys.stderr)
            return EXIT_REFUSED
        print(f"[jobs] another job runs ({jobs[0]}): waiting, minute {waited + 1} of {a.wait_min:g}", flush=True)
        waited += 1
        if not a.no_sleep:
            time.sleep(60)


def cmd_lock(a):
    f = Path(a.file)
    if a.action == "acquire":
        f.parent.mkdir(parents=True, exist_ok=True)
        for _ in range(2):
            try:
                fd = os.open(f, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
            except FileExistsError:
                try:
                    old = int(f.read_text().split()[0])
                    os.kill(old, 0)
                    alive = True
                except (ValueError, IndexError, OSError):
                    alive = False
                if alive:
                    print(f"REFUSED: another night 3 chain runs (pid {old}, lock {tilde(f)}); nothing started", file=sys.stderr)
                    return EXIT_REFUSED
                f.unlink()          # a stale lock of a chain that is gone
                print(f"[lock] a stale lock of a finished chain was removed ({tilde(f)})")
                continue
            with os.fdopen(fd, "w") as fh:
                fh.write(f"{a.pid} {iso()}\n")
            print(f"[lock] taken by pid {a.pid}: {tilde(f)}")
            return 0
        return EXIT_REFUSED
    try:
        if f.exists() and f.read_text().split()[0] == str(a.pid):
            f.unlink()
    except OSError:
        pass
    return 0


# ---------------------------------------------------------------- the clock and the arm run
def blocked(now_, night_start):
    """The cutoff of night 2's chain: closed from 07:55 up to the night's start (m8_teacher.Cutoff; imported when needed)."""
    import m8_teacher as MT
    return MT.Cutoff((7, 55), MT.parse_hhmm(night_start)).blocked(now_)


def newest_step(run_dir):
    """The step of the newest checkpoint that has its meta.json (the trainer's `valid_checkpoint` also hashes the files; this is the
    cheap reading for a log line), or 0."""
    best = 0
    for n, d in TR.list_checkpoints(Path(run_dir) / "ckpt"):
        if (d / "meta.json").exists():
            best = max(best, n)
    return best


def cmd_watch(a):
    """Runs the guard (the command after `--`) as a child; its own log is --log. Every `step N/M loss` and `checkpoint saved` line
    the trainer writes there is repeated, with the arm's name, in --chain-log (one line per step). At the cutoff (the clock, or
    --plant-cutoff-after S seconds in a rehearsal) SIGTERM goes to the GUARD, never the trainer, and never SIGKILL; the guard stops
    the job (its own SIGKILL follows 30 s later if the trainer is inside a microbatch: at most the step in progress is lost). The
    step reached is read from the newest checkpoint. A SIGTERM or SIGINT to this process is forwarded to the guard the same way.
    Exit: the guard's code, 5 when the cutoff stopped it, 143 when this process was signalled."""
    global FAKE_NOW
    FAKE_NOW = a.fake_now
    cmd = a.cmd[1:] if a.cmd[:1] == ["--"] else a.cmd
    if not cmd:
        print("watch: no command", file=sys.stderr)
        return EXIT_REFUSED
    chain_log = Path(a.chain_log)
    state = {"signalled": False}

    def say(msg):
        line = f"[m8_night3 {dt.datetime.now():%H:%M:%S}] arm {a.arm}: {msg}"      # the real clock, also in a rehearsal
        print(line, flush=True)
        with chain_log.open("a") as fh:
            fh.write(line + "\n")

    log = Path(a.log)
    log.parent.mkdir(parents=True, exist_ok=True)
    pos = log.stat().st_size if log.exists() else 0       # an earlier session's lines are not repeated
    child = subprocess.Popen(cmd)
    say(f"guard pid {child.pid} started (log {tilde(log)})")

    def on_signal(signum, _f):
        state["signalled"] = True

    signal.signal(signal.SIGTERM, on_signal)
    signal.signal(signal.SIGINT, on_signal)

    def drain():
        nonlocal pos
        if not log.exists():
            return
        with log.open("rb") as fh:
            fh.seek(pos)
            chunk = fh.read()
        if not chunk:
            return
        cut = chunk.rfind(b"\n") + 1            # whole lines only
        pos += cut
        for line in chunk[:cut].decode("utf-8", "replace").splitlines():
            if ARM_LOG_STEP.match(line) or line.startswith(("checkpoint saved", "resumed from", "SIGTERM", "stopped after", "REFUSED",
                                                           "GUARD:", "done:")):
                say(line.replace(os.path.expanduser("~"), "~")[:300])

    t0 = time.monotonic()
    sent = None
    while child.poll() is None:
        drain()
        reason = None
        if state["signalled"]:
            reason = "this chain was signalled"
        elif a.plant_cutoff_after is not None:
            if time.monotonic() - t0 >= a.plant_cutoff_after:
                reason = "the planted cutoff"
        elif blocked(now(), a.night_start):
            reason = "the 07:55 cutoff"
        if reason and sent is None:
            sent = reason
            say(f"{reason}: SIGTERM to the guard (pid {child.pid}); the trainer is not signalled by this chain; step reached so far: "
                f"{newest_step(a.run_dir)}")
            child.send_signal(signal.SIGTERM)
        time.sleep(a.poll)
    rc = child.wait()
    drain()
    say(f"guard exited {rc}; newest checkpoint: step {newest_step(a.run_dir)}")
    if state["signalled"]:
        return 143
    if sent:
        return EXIT_CUTOFF
    return rc


# ---------------------------------------------------------------- the sanity checks after an arm
def last_losses(log):
    out = []
    for line in Path(log).read_text(errors="replace").splitlines():
        m = ARM_LOG_STEP.match(line)
        if m:
            out.append((int(m.group(1)), m.group(3)))
    return out


def check_arm(config, log, record):
    """-> a list of failures (empty = sane). stop_after.done and adapter_step_N/ exist, train.done does not, the log's last loss is
    finite (and every loss), and the config hash equals the one in the record and in stop_after.done."""
    bad = []
    cfg = load_arm(config)
    rd = Path(cfg["run_dir"])
    n = cfg["stop_after_steps"]
    sa = rd / "stop_after.done"
    if not sa.is_file():
        bad.append("stop_after.done is missing")
    if not (rd / f"adapter_step_{n}").is_dir() or not (rd / f"adapter_step_{n}" / "adapters.safetensors").is_file():
        bad.append(f"adapter_step_{n}/ (with adapters.safetensors) is missing")
    if (rd / "train.done").exists():
        bad.append("train.done exists (the arm ran past its half-way stop)")
    csha = TR.config_sha(cfg)
    rec = json.loads(Path(record).read_text()) if Path(record).exists() else {}
    arm = Path(config).stem.removeprefix("cfg_")
    if rec.get("arms", {}).get(arm, {}).get("config_sha") != csha:
        bad.append(f"the config hash {csha} differs from the record's {rec.get('arms', {}).get(arm, {}).get('config_sha')}")
    if sa.is_file():
        try:
            info = json.loads(sa.read_text())
            if info.get("config_sha") != csha:
                bad.append(f"stop_after.done holds config hash {info.get('config_sha')}, the config's is {csha}")
            if info.get("stop_after_steps") != n:
                bad.append(f"stop_after.done says step {info.get('stop_after_steps')}, the config says {n}")
        except ValueError:
            bad.append("stop_after.done is not JSON")
    if not Path(log).is_file():
        bad.append(f"the arm's log {tilde(log)} is missing, so its losses cannot be checked")
    else:
        ls = last_losses(log)
        if not ls:
            bad.append("the log has no step line")
        else:
            nonfinite = [(s, v) for s, v in ls if not math.isfinite(float(v))]
            if nonfinite:
                bad.append(f"non-finite loss at step(s) {', '.join(str(s) for s, _ in nonfinite[:5])}")
            if ls[-1][0] != n:
                bad.append(f"the log's last step line is step {ls[-1][0]}, not {n}")
    return bad, newest_step(rd), (last_losses(log)[-1] if Path(log).is_file() and last_losses(log) else None)


def cmd_check_arm(a):
    try:
        bad, step, last = check_arm(a.config, a.log, a.record)
    except (TR.ConfigError, OSError, ValueError) as e:
        print(f"SANITY FAILED: {tilde(e)}", file=sys.stderr)
        return EXIT_SANITY
    if bad:
        print("SANITY FAILED: " + "; ".join(bad), file=sys.stderr)
        return EXIT_SANITY
    print(f"[sanity] stop_after.done and adapter_step_N/ exist, no train.done, last loss {last[1]} (step {last[0]}) is finite, "
          f"the config hash equals the record's and stop_after.done's; newest checkpoint step {step}")
    return 0


def cmd_state(a):
    """What an arm has: done (stop_after.done), resume (a checkpoint), or fresh. Also refuses an arm with train.done."""
    cfg = load_arm(a.config)
    rd = Path(cfg["run_dir"])
    if (rd / "train.done").exists():
        print("train-done")
    elif (rd / "stop_after.done").exists():
        print("done")
    elif newest_step(rd):
        print(f"resume {newest_step(rd)}")
    else:
        print("fresh")
    return 0


def cmd_status(a):
    st = {"ts": now().isoformat(timespec="seconds"), "phase": "M8 night 3: the SFT arms (scripts/m8_night3.sh)", "kind": "job",
          "state": a.state, "needs_human": a.needs_human == "yes", "note": a.note}
    f = Path(a.file)
    f.parent.mkdir(parents=True, exist_ok=True)
    tmp = f.with_name("." + f.name + ".tmp")
    tmp.write_text(json.dumps(st, indent=2))
    os.rename(tmp, f)
    return 0


# ---------------------------------------------------------------- the plan (the dry run)
def guard_args(arm, log, hb, wait_min=None):
    """The guard's flags: the one source for the chain and for the plan. --max-restarts 0 and --other-retries 0: a memory or stall
    death returns to the chain, which re-runs its gates before it tries the arm again (once); an ungated restart is not wanted.
    --stall-min 30 is only safe because the chain sets PYTHONUNBUFFERED=1: the trainer's log lines are plain prints."""
    a = ["--stall-min", str(STALL_MIN), "--max-restarts", "0", "--other-retries", "0"]
    if wait_min is not None:
        a += ["--wait-min", str(wait_min)]
    return a + ["--heartbeat", hb, "--name", f"m8_night3_{arm}", "--log", log]


def cmd_guard_args(a):
    print(" ".join(guard_args(a.arm, a.log, a.heartbeat, a.wait_min)))
    return 0


def trainer_cmd(py, trainer, cfg):
    return [py, trainer, "--config", str(cfg)]       # never --allow-sparse-saves


def cmd_plan(a):
    sft = Path(a.sft_dir)
    logs, hb, st, led = "runs/m8/logs", "runs/v3/HEARTBEAT.md", "runs/v3/status.json", "runs/m8/STUDIO_HOURS.md"
    py, tpy = ".venv/bin/python", "work/m8/venv/bin/python"
    print("[plan] M8 night 3: the SFT arms to the half-way stop (nothing is run, nothing is written, nothing is read)")
    print(f"[plan] environment: PYTHONUNBUFFERED=1 is exported by the chain (the trainer's step lines are plain prints; without it the "
          f"log would not grow and the guard's --stall-min {STALL_MIN} would kill the arm)")
    print(f"[plan] window: from {a.night_start} (--night-start) to the 07:55 cutoff (W80); at the cutoff SIGTERM goes to the running "
          "guard, never the trainer, never SIGKILL; chain exit 5; the next night resumes")
    print(f"[plan] lock: {sft / 'night3.lock'}  (one chain at a time: {py} {LIB_REL} lock acquire)")
    print(f"[plan] hash record: {sft / 'night3_record.json'}  (written once at the first start, compared on every later start): "
          f"{py} {LIB_REL} record --sft-dir {sft} --expect-rows-sha {ROWS_SHA}")
    print(f"[plan] rows: {sft / 'rows_h17.jsonl'}  sha256 {ROWS_SHA}")
    print(f"[plan] chain log: {logs}/m8_night3.log (one line per step, per arm); arm logs: {logs}/m8_night3_<arm>.log; "
          f"cutoff note: {logs}/m8_night3_cutoff.out; HEARTBEAT: {hb}; status: {st}; ledger: {led}")
    print("[plan] preflight, once, real run only (tokenizer only): "
          + "; ".join(f"{tpy} scripts/m8_train.py --config {sft}/cfg_{x}.yaml --rows-only" for x in ARMS))
    print("[plan] gates before EACH arm, in this order:")
    print(f"[plan]   1 cutoff: {py} scripts/m8_night2_lib.py cutoff-check --night-start {a.night_start}   (exit 5 when closed)")
    print(f"[plan]   2 our own jobs: {py} {LIB_REL} others --wait-min {a.others_wait_min:g}   (no guarded job, trainer, teacher or "
          "generation job; waits, then exit 2)")
    print(f"[plan]   3 server and memory: {py} {LIB_REL} train-gate   (no active or waiting request: polls 20 x 30 s, then exit 2; "
          f"room = memory_pressure free - sizes of ALL loaded models >= {TRAIN_NEED_FREE_GIB:.0f} GiB; swap < 1 GB; unknown size or "
          "unreadable figure: exit 2)")
    print(f"[plan] ROOM FIGURE {TRAIN_NEED_FREE_GIB:.0f} GiB: PROPOSED, needs the conductor's ruling (freeze 7.1 has none for training); "
          "basis: DoRA's 119.5 GB peak (111.3 GiB) from B100 at 8,192 tokens, plus about 35 %")
    print("[plan] the chain loads and unloads no model on the server and sends no request; the W80 oMLX windows do not apply")
    for i, arm in enumerate(ARMS, 1):
        cfg = sft / f"cfg_{arm}.yaml"
        rd = sft / "runs" / arm
        alog = f"{logs}/m8_night3_{arm}.log"
        print(f"[plan] arm {i} {arm}: skipped when {rd / 'stop_after.done'} exists (its sanity checks still run); otherwise it resumes "
              f"from the newest checkpoint of {rd / 'ckpt'}")
        print(f"[plan]   command: {py} {LIB_REL} watch --arm {arm} --log {alog} --chain-log {logs}/m8_night3.log --run-dir {rd} "
              f"--night-start {a.night_start} -- {py} scripts/run_guarded.py {' '.join(guard_args(arm, alog, hb))} -- "
              f"{' '.join(trainer_cmd(tpy, 'scripts/m8_train.py', cfg))}")
        print(f"[plan]   after it: {py} {LIB_REL} check-arm --config {cfg} --log {alog} --record {sft / 'night3_record.json'}: "
              f"{rd / 'stop_after.done'} and {rd / f'adapter_step_{STOP_AFTER}'}/ exist; {rd / 'train.done'} does not; every loss "
              "finite; config hash equals the record's and stop_after.done's; then one HEARTBEAT line and one ledger row")
    print("[plan] an arm that fails (exit 1 or 75) is tried once more after its gates; trainer exit 2 (refused) is not retried")
    print(f"[plan] when all three have stop_after.done: {sft / 'night3.done'}, a HEARTBEAT line, status.json DONE")
    print("[plan] the chain never passes --allow-sparse-saves, and refuses it as an argument")
    return 0


# ---------------------------------------------------------------- the parser
def build_parser():
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    sub = ap.add_subparsers(dest="cmd", required=True)

    def add(name, fn):
        p = sub.add_parser(name)
        p.set_defaults(fn=fn)
        return p

    def stubs(p):
        p.add_argument("--url", default=None)
        p.add_argument("--stub-status", default=None)
        p.add_argument("--stub-mem", default=None)
        p.add_argument("--stub-room", default=None)
        p.add_argument("--models-dir", default=None)
        p.add_argument("--no-sleep", action="store_true")

    p = add("plan", cmd_plan)
    p.add_argument("--sft-dir", default="work/m8/sft")
    p.add_argument("--night-start", default="22:00")
    p.add_argument("--others-wait-min", type=float, default=60.0)
    p = add("guard-args", cmd_guard_args)
    p.add_argument("--arm", required=True)
    p.add_argument("--log", required=True)
    p.add_argument("--heartbeat", required=True)
    p.add_argument("--wait-min", type=float, default=None)
    p = add("arm-info", cmd_arm_info)
    p.add_argument("--config", required=True)
    p.add_argument("--field", default=None)
    p = add("record", cmd_record)
    p.add_argument("--sft-dir", required=True)
    p.add_argument("--arms", default=",".join(ARMS))
    p.add_argument("--expect-rows-sha", default=None)
    p = add("train-gate", cmd_train_gate)
    stubs(p)
    p.add_argument("--need-free-gib", type=float, default=TRAIN_NEED_FREE_GIB)
    p.add_argument("--busy-polls", type=int, default=20)
    p.add_argument("--busy-interval", type=float, default=30.0)
    p.add_argument("--swap-rule", choices=("strict", "stale-ok"), default="strict",
                   help="B232: strict (default, swap < 1 GB) or stale-ok (swap >= 1 GB passes on two quiet reads, see stale_swap)")
    p.add_argument("--swap-quiet-s", type=float, default=STALE_QUIET_S, help=argparse.SUPPRESS)
    p = add("others", cmd_others)
    p.add_argument("--wait-min", type=float, default=60.0)
    p.add_argument("--stub-others", default=None)
    p.add_argument("--no-sleep", action="store_true")
    p = add("lock", cmd_lock)
    p.add_argument("action", choices=("acquire", "release"))
    p.add_argument("--file", required=True)
    p.add_argument("--pid", type=int, required=True)
    p = add("watch", cmd_watch)
    p.add_argument("--arm", required=True)
    p.add_argument("--log", required=True, help="the guard's log (the trainer's lines are in it)")
    p.add_argument("--chain-log", required=True)
    p.add_argument("--run-dir", required=True)
    p.add_argument("--night-start", default="22:00")
    p.add_argument("--poll", type=float, default=10.0)
    p.add_argument("--plant-cutoff-after", type=float, default=None, help="rehearsals only: the cutoff after S seconds")
    p.add_argument("--fake-now", default=None, help="rehearsals only: a frozen clock (ISO)")
    p.add_argument("cmd", nargs=argparse.REMAINDER)
    p = add("check-arm", cmd_check_arm)
    p.add_argument("--config", required=True)
    p.add_argument("--log", required=True)
    p.add_argument("--record", required=True)
    p = add("state", cmd_state)
    p.add_argument("--config", required=True)
    p = add("status", cmd_status)
    p.add_argument("--file", default="runs/v3/status.json")
    p.add_argument("--state", required=True)
    p.add_argument("--needs-human", default="no")
    p.add_argument("--note", required=True)
    return ap


def main(argv=None):
    a = build_parser().parse_args(argv)
    return a.fn(a)


if __name__ == "__main__":
    sys.exit(main())
