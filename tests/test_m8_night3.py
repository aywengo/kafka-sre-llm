"""B197: scripts/m8_night3.sh and scripts/m8_night3_lib.py, rehearsed with a stub trainer and a stub server status. No model, no GPU,
no server request: HOME is a temporary folder and OMLX_* is unset, so nothing of ~/.config/kafka-sre-llm/ can be read. The real
scripts/run_guarded.py runs the stub trainer, so the SIGTERM-to-the-guard path at the cutoff is the real one. Every rehearsal
writes only under its own temporary folder. The stub trainer is embedded here."""
import json
import os
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
SCRIPT = ROOT / "scripts" / "m8_night3.sh"
PY = ROOT / ".venv" / "bin" / "python"
NEEDED = (PY, ROOT / "scripts" / "run_guarded.py", ROOT / "scripts" / "m8_night2_lib.py", ROOT / "scripts" / "m8_teacher.py")
DS = "DeepSeek-V4.1-Flash-1017-oQ4e-mtp"

# The stub prints WITHOUT flush, like the real trainer's `print` calls: its lines reach the guard's log file only because the chain
# exports PYTHONUNBUFFERED=1. (Stdout to a file is block-buffered otherwise; the guard's --stall-min would then kill a real arm.)
STUB_TRAINER = r'''
import json, os, signal, sys, time
from pathlib import Path
sys.path.insert(0, os.environ["STUB_ROOT"] + "/scripts")
import m8_train as T
args = sys.argv[1:]
cfg = T.load_config(args[args.index("--config") + 1])
with open(os.environ["STUB_CALLS"], "a") as f:
    f.write(json.dumps({"argv": args, "run_dir": cfg["run_dir"], "unbuffered": os.environ.get("PYTHONUNBUFFERED")}) + "\n")
run = Path(cfg["run_dir"]); run.mkdir(parents=True, exist_ok=True)
arm = run.name
ck = run / "ckpt"
start = max([int(d.name[5:]) for d in ck.glob("step_*") if (d / "meta.json").exists()] or [0])
print("resolved config: stub")
if start:
    print(f"resumed from step_{start}: step {start}")
stop = {"flag": False}
signal.signal(signal.SIGTERM, lambda *_: stop.update(flag=True))
target = cfg["stop_after_steps"] or cfg["steps"]
secs = float(os.environ.get("STUB_STEP_SECS", "0"))
fail_arm, fail_n = os.environ.get("STUB_FAIL_ARM"), int(os.environ.get("STUB_FAIL_TIMES", "0"))
counter = Path(os.environ["STUB_CALLS"] + "." + arm + ".fails")
for step in range(start + 1, target + 1):
    time.sleep(secs)
    if fail_arm == arm and step == 3:
        done = int(counter.read_text()) if counter.exists() else 0
        if done < fail_n:
            counter.write_text(str(done + 1))
            print("RuntimeError: stub failure")
            sys.exit(1)
    loss = "nan" if (os.environ.get("STUB_NAN_ARM") == arm and step == target) else f"{2.0 - 0.01 * step:.4f}"
    print(f"step {step}/{cfg['steps']} loss {loss} tokens 100 trained_tokens 10 sec 0.1 peak_mem_gb 1.00 rows a,b")
    d = ck / f"step_{step}"; d.mkdir(parents=True, exist_ok=True)
    (d / "meta.json").write_text(json.dumps({"step": step, "files": {}}))
    print(f"checkpoint saved: step_{step}")
    if stop["flag"] and step < target:
        print(f"SIGTERM: stopped cleanly after step {step}")
        sys.exit(143)
ad = run / f"adapter_step_{target}"; ad.mkdir(exist_ok=True)
(ad / "adapters.safetensors").write_bytes(b"stub")
(ad / "adapter_config.json").write_text("{}")
(run / "stop_after.done").write_text(json.dumps({"stop_after_steps": target, "config_sha": T.config_sha(cfg)}))
if os.environ.get("STUB_TRAIN_DONE_ARM") == arm:
    (run / "train.done").write_text("{}")
print(f"stopped after step {target} of {cfg['steps']} (stop_after_steps)")
sys.exit(0)
'''


def config(root, arm, **over):
    c = {"model": "stub-model", "data": str(root / "rows.jsonl"), "run_dir": str(root / "runs" / arm), "method": "lora",
         "num_layers": -1, "lora_parameters": {"rank": 16, "scale": 2.0, "dropout": 0.0, "keys": ["self_attn.q_proj"]},
         "optimizer": "adam", "optimizer_config": {}, "learning_rate": 1.0e-4,
         "lr_schedule": None, "batch_size": 1, "grad_accumulation_steps": 8, "steps": 27, "stop_after_steps": 13,
         "max_seq_length": 8192, "grad_checkpoint": True, "seed": 0, "save_every_steps": 1, "keep_last": 2}
    c.update(over)
    return c


def write_yaml(path, d):
    import yaml
    Path(path).write_text(yaml.safe_dump(d))


def clean_env(home, **extra):
    env = {k: v for k, v in os.environ.items() if not k.startswith("OMLX") and k not in ("JUDGE_API_KEY",)}
    env["HOME"] = str(home)
    env["STUB_ROOT"] = str(ROOT)
    env.update(extra)
    return env


@unittest.skipUnless(all(p.exists() for p in NEEDED), "the scripts of the chain are not all here")
class Rehearsal(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.TemporaryDirectory()
        cls.base = Path(cls.tmp.name)
        cls.home = cls.base / "home"
        cls.home.mkdir()
        cls.stub = cls.base / "stub_trainer.py"
        cls.stub.write_text(STUB_TRAINER)
        cls.n = 0

    @classmethod
    def tearDownClass(cls):
        cls.tmp.cleanup()

    def setup_work(self, **cfg_over):
        type(self).n += 1
        w = self.base / f"w{self.n}"
        (w / "sft").mkdir(parents=True)
        (w / "rows.jsonl").write_text('{"id": "a"}\n')
        for arm in ("lora", "dora", "top8"):
            write_yaml(w / "sft" / f"cfg_{arm}.yaml", config(w, arm, **cfg_over))
        return w

    def chain(self, w, *args, env=None, timeout=300):
        e = clean_env(self.home, STUB_CALLS=str(w / "calls.jsonl"), **(env or {}))
        return subprocess.run(["bash", str(SCRIPT), "--rehearse", "--work", str(w), "--stub-trainer", str(self.stub), *args], cwd=ROOT,
                              capture_output=True, text=True, env=e, timeout=timeout)

    def calls(self, w):
        f = w / "calls.jsonl"
        return [json.loads(l) for l in f.read_text().splitlines()] if f.exists() else []

    def arms_called(self, w):
        return [Path(c["run_dir"]).name for c in self.calls(w)]

    def chain_log(self, w):
        return (w / "logs" / "m8_night3.log").read_text()

    # ------------------------------------------------------------------ the whole run
    def test_order_markers_and_logs(self):
        w = self.setup_work()
        r = self.chain(w)
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertEqual(self.arms_called(w), ["lora", "dora", "top8"])            # the order
        for c in self.calls(w):
            self.assertNotIn("--allow-sparse-saves", c["argv"])                     # never passed
            self.assertEqual(c["argv"][0], "--config")
            self.assertEqual(c["unbuffered"], "1")                                  # the trainer's prints reach the log as they happen
        for arm in ("lora", "dora", "top8"):
            rd = w / "runs" / arm
            self.assertTrue((rd / "stop_after.done").exists())
            self.assertTrue((rd / "adapter_step_13").is_dir())
            self.assertFalse((rd / "train.done").exists())
        self.assertTrue((w / "sft" / "night3.done").exists())
        log = self.chain_log(w)
        for arm in ("lora", "dora", "top8"):                                        # one line per step in the chain log
            for step in range(1, 14):
                self.assertIn(f"arm {arm}: step {step}/27 loss", log)
            self.assertNotIn(f"arm {arm}: step 14/27", log)
        hb = (w / "HEARTBEAT.md").read_text()                                       # start, each arm's end, the end
        self.assertEqual(hb.count("started (SFT arms"), 1)
        for arm in ("lora", "dora", "top8"):
            self.assertIn(f"arm {arm} done", hb)
        self.assertIn("m8_night3: done", hb)
        st = json.loads((w / "status.json").read_text())
        self.assertEqual((st["state"], st["needs_human"]), ("DONE", False))
        self.assertIn("M8 night 3", st["phase"])
        rows = [l for l in (w / "STUDIO_HOURS.md").read_text().splitlines() if "night 3 SFT arm" in l]   # the line-E rows
        self.assertEqual(len(rows), 3)
        self.assertTrue(all("line E" in x and "rc 0" in x for x in rows))
        rec = json.loads((w / "sft" / "night3_record.json").read_text())
        self.assertEqual(sorted(rec["arms"]), ["dora", "lora", "top8"])
        self.assertFalse((w / "sft" / "night3.lock").exists())                      # the lock is released

    def test_skip_on_done_and_marker(self):
        w = self.setup_work()
        self.assertEqual(self.chain(w).returncode, 0)
        n = len(self.calls(w))
        r = self.chain(w)                                                           # night3.done: nothing to do
        self.assertEqual(r.returncode, 0)
        self.assertIn("nothing to do", r.stdout)
        self.assertEqual(len(self.calls(w)), n)
        (w / "sft" / "night3.done").unlink()
        r = self.chain(w)                                                           # no marker: every arm skipped, sanity runs
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertEqual(len(self.calls(w)), n)
        self.assertEqual(r.stdout.count("stop_after.done exists: skipped"), 3)
        self.assertTrue((w / "sft" / "night3.done").exists())

    def test_skip_one_arm_runs_the_others(self):
        w = self.setup_work()
        rd = w / "runs" / "lora"
        self.assertEqual(self.chain(w, env={"STUB_STEP_SECS": "0"}).returncode, 0)
        (w / "sft" / "night3.done").unlink()
        for arm in ("dora", "top8"):                                                # a fresh dora and top8: remove them in the copy
            import shutil
            shutil.rmtree(w / "runs" / arm)
        (w / "calls.jsonl").unlink()
        r = self.chain(w)
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertEqual(self.arms_called(w), ["dora", "top8"])                     # lora skipped, the others run in order
        self.assertTrue((rd / "stop_after.done").exists())

    # ------------------------------------------------------------------ the cutoff and the resume
    def test_cutoff_sigterm_goes_to_the_guard_then_resume(self):
        w = self.setup_work()
        r = self.chain(w, "--plant-cutoff-after", "2.5", env={"STUB_STEP_SECS": "0.5"})
        self.assertEqual(r.returncode, 5, r.stdout + r.stderr)                      # the distinct code
        log = self.chain_log(w)
        self.assertIn("SIGTERM to the guard", log)
        self.assertLess(log.index("arm lora: step 1/27 loss"), log.index("SIGTERM to the guard"))   # lines arrive while the arm runs
        self.assertIn("the trainer is not signalled by this chain", log)
        alog = (w / "logs" / "m8_night3_lora.log").read_text()
        self.assertIn("GUARD:", alog)
        self.assertIn("stopped by signal, not restarting", alog)                    # only a signalled guard writes this
        self.assertNotIn("SIGKILL", log)
        rd = w / "runs" / "lora"
        reached = max(int(d.name[5:]) for d in (rd / "ckpt").glob("step_*"))
        self.assertTrue(0 < reached < 13, reached)
        self.assertFalse((rd / "stop_after.done").exists())
        self.assertEqual(self.arms_called(w), ["lora"])                             # dora and top8 never started
        self.assertIn(f"step reached: {reached}", log)                       # logged
        hb = (w / "HEARTBEAT.md").read_text()
        self.assertIn("07:55 cutoff", hb)
        self.assertEqual(json.loads((w / "status.json").read_text())["state"], "STOPPED")
        led = (w / "STUDIO_HOURS.md").read_text()
        self.assertIn("rc 5: the 07:55 cutoff", led)
        self.assertFalse((w / "sft" / "night3.lock").exists())
        # the next night resumes from the newest checkpoint and goes on
        r = self.chain(w)
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertIn(f"resumed from step_{reached}", (w / "logs" / "m8_night3_lora.log").read_text())
        self.assertEqual(self.arms_called(w), ["lora", "lora", "dora", "top8"])
        self.assertTrue((w / "sft" / "night3.done").exists())

    def test_cutoff_by_the_clock_before_an_arm(self):
        w = self.setup_work()
        r = self.chain(w, "--plant-clock", "2026-12-01T08:30:00+01:00")             # inside 07:55 to 22:00: closed
        self.assertEqual(r.returncode, 5, r.stdout + r.stderr)
        self.assertEqual(self.calls(w), [])

    # ------------------------------------------------------------------ the gates
    def test_gate_other_client_active(self):
        w = self.setup_work()
        (w / "stub_status.json").write_text(json.dumps({"active_requests": 1, "waiting_requests": 0, "loaded_models": []}))
        r = self.chain(w)
        self.assertEqual(r.returncode, 2, r.stdout + r.stderr)
        self.assertEqual(self.calls(w), [])
        self.assertIn("another client is active", r.stderr + r.stdout)

    def test_gate_a_loaded_deepseek_is_counted(self):
        w = self.setup_work()
        (w / "stub_status.json").write_text(json.dumps({"active_requests": 0, "waiting_requests": 0, "loaded_models": [DS]}))
        (w / "stub_room.json").write_text(json.dumps({"memsize_gib": 512, "model_gib": {DS: 302.3}}))
        (w / "stub_mem.json").write_text(json.dumps({"free_gib": 400, "swap_gb": 0.1}))     # 400 - 302 = 98 < 150
        r = self.chain(w)
        self.assertEqual(r.returncode, 2, r.stdout + r.stderr)
        self.assertEqual(self.calls(w), [])
        self.assertIn("never unloaded by this chain", r.stderr)
        self.assertIn(DS, r.stdout + r.stderr)

    def test_gate_a_small_foreign_model_fits(self):
        w = self.setup_work()
        (w / "stub_status.json").write_text(json.dumps({"active_requests": 0, "waiting_requests": 0, "loaded_models": ["Qwen3.8-27B"]}))
        (w / "stub_room.json").write_text(json.dumps({"memsize_gib": 512, "model_gib": {"Qwen3.8-27B": 15.5}}))
        (w / "stub_mem.json").write_text(json.dumps({"free_gib": 400, "swap_gb": 0.1}))     # 384 >= 150
        r = self.chain(w)
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertIn("loaded models left alone: Qwen3.8-27B", r.stdout)
        st = json.loads((w / "stub_status.json").read_text())
        self.assertEqual(st["loaded_models"], ["Qwen3.8-27B"])                              # nothing was loaded or unloaded

    def test_gate_unknown_model_size_and_swap_refuse(self):
        w = self.setup_work()
        (w / "stub_status.json").write_text(json.dumps({"active_requests": 0, "waiting_requests": 0, "loaded_models": ["Mystery"]}))
        (w / "stub_room.json").write_text(json.dumps({"memsize_gib": 512, "model_gib": {}}))
        self.assertEqual(self.chain(w).returncode, 2)
        w = self.setup_work()
        (w / "stub_mem.json").write_text(json.dumps({"free_gib": 480, "swap_gb": 2.5}))
        r = self.chain(w)
        self.assertEqual(r.returncode, 2, r.stdout + r.stderr)
        self.assertIn("swap used", r.stderr)
        self.assertEqual(self.calls(w), [])

    def test_gate_our_own_jobs(self):
        w = self.setup_work()
        r = self.chain(w, "--plant-other-job")
        self.assertEqual(r.returncode, 2, r.stdout + r.stderr)
        self.assertIn("does not start next to it", r.stderr + r.stdout)
        self.assertEqual(self.calls(w), [])

    def test_gate_is_checked_again_before_each_arm(self):
        w = self.setup_work()
        r = self.chain(w)
        self.assertEqual(r.returncode, 0)
        self.assertEqual(r.stdout.count("go (training)"), 3)

    # ------------------------------------------------------------------ the lock
    def test_lock_refuses_a_second_chain_and_replaces_a_stale_one(self):
        w = self.setup_work()
        (w / "sft" / "night3.lock").write_text(f"{os.getpid()} 2026-12-01T22:00:00+01:00\n")     # a live pid: this test
        r = self.chain(w)
        self.assertEqual(r.returncode, 2, r.stdout + r.stderr)
        self.assertIn("another night 3 chain runs", r.stderr)
        self.assertEqual(self.calls(w), [])
        self.assertTrue((w / "sft" / "night3.lock").exists())                       # not removed by the refused chain
        (w / "sft" / "night3.lock").write_text("999999 2026-12-01T22:00:00+01:00\n")             # a dead pid
        r = self.chain(w)
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertIn("stale lock", r.stdout)

    # ------------------------------------------------------------------ failures and the sanity checks
    def test_failed_arm_is_tried_once_more_and_resumes(self):
        w = self.setup_work()
        r = self.chain(w, env={"STUB_FAIL_ARM": "dora", "STUB_FAIL_TIMES": "1"})
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertEqual(self.arms_called(w), ["lora", "dora", "dora", "top8"])
        self.assertIn("tried once more after its gates", r.stdout)
        self.assertEqual(r.stdout.count("go (training)"), 4)                        # the gates ran again

    def test_arm_failing_twice_stops_the_chain(self):
        w = self.setup_work()
        r = self.chain(w, env={"STUB_FAIL_ARM": "dora", "STUB_FAIL_TIMES": "2"})
        self.assertEqual(r.returncode, 1, r.stdout + r.stderr)
        self.assertEqual(self.arms_called(w), ["lora", "dora", "dora"])             # top8 never started
        self.assertFalse((w / "sft" / "night3.done").exists())

    def test_sanity_train_done_nan_and_hash(self):
        w = self.setup_work()
        r = self.chain(w, env={"STUB_TRAIN_DONE_ARM": "lora"})
        self.assertEqual(r.returncode, 3, r.stdout + r.stderr)
        self.assertIn("train.done exists", r.stderr)
        self.assertEqual(self.arms_called(w), ["lora"])
        w = self.setup_work()
        r = self.chain(w, env={"STUB_NAN_ARM": "lora"})
        self.assertEqual(r.returncode, 3, r.stdout + r.stderr)
        self.assertIn("non-finite loss", r.stderr)
        w = self.setup_work()
        self.assertEqual(self.chain(w, "--plant-cutoff-after", "0.3", env={"STUB_STEP_SECS": "0.5"}).returncode, 5)
        write_yaml(w / "sft" / "cfg_lora.yaml", config(w, "lora", learning_rate=2.0e-4))     # the config changed after the record
        r = self.chain(w)
        self.assertEqual(r.returncode, 3, r.stdout + r.stderr)
        self.assertIn("differ from the record", r.stderr)

    def test_config_without_stop_after_is_refused(self):
        w = self.setup_work()
        write_yaml(w / "sft" / "cfg_dora.yaml", config(w, "dora", stop_after_steps=None))
        r = self.chain(w)
        self.assertEqual(r.returncode, 2, r.stdout + r.stderr)
        self.assertIn("stop_after_steps is not set", r.stderr)
        self.assertEqual(self.calls(w), [])
        w = self.setup_work(save_every_steps=2)
        r = self.chain(w)
        self.assertEqual(r.returncode, 2, r.stdout + r.stderr)
        self.assertIn("never passes --allow-sparse-saves", r.stderr)

    def test_stop_after_done_with_another_hash_fails_sanity(self):
        w = self.setup_work()
        self.assertEqual(self.chain(w).returncode, 0)
        (w / "sft" / "night3.done").unlink()
        sa = w / "runs" / "top8" / "stop_after.done"
        sa.write_text(json.dumps({"stop_after_steps": 13, "config_sha": "0" * 64}))
        r = self.chain(w)
        self.assertEqual(r.returncode, 3, r.stdout + r.stderr)
        self.assertIn("stop_after.done holds config hash", r.stderr)


class RealModeRefusals(unittest.TestCase):
    """The real (non-rehearsal) entry: refusals and the dry run. Nothing is started."""

    def run_real(self, *args):
        with tempfile.TemporaryDirectory() as h:
            return subprocess.run(["bash", str(SCRIPT), *args], cwd=ROOT, capture_output=True, text=True, env=clean_env(h), timeout=120)

    def test_allow_sparse_saves_is_refused(self):
        for args in (("--allow-sparse-saves",), ("--dry-run", "--allow-sparse-saves"), ("--allow-sparse-saves=1",)):
            r = self.run_real(*args)
            self.assertEqual(r.returncode, 2, args)
            self.assertIn("never passed by this chain", r.stderr)

    def test_rehearsal_options_are_refused_in_real_mode(self):
        for args in (("--plant-other-job",), ("--stub-trainer", "x.py"), ("--work", "somewhere"), ("--plant-cutoff-after", "1")):
            r = self.run_real(*args)
            self.assertEqual(r.returncode, 2, args)
            self.assertIn("rehearsals only", r.stderr)

    def test_night_start_must_be_later_than_the_cutoff(self):
        self.assertEqual(self.run_real("--dry-run", "--night-start", "07:00").returncode, 2)
        self.assertEqual(self.run_real("--dry-run", "--night-start", "25:00").returncode, 2)

    @staticmethod
    def snapshot():
        """work/m8/sft (this brief's folder) and this chain's own log files; other workers write elsewhere under runs/."""
        out = {}
        paths = list((ROOT / "work/m8/sft").rglob("*")) + list((ROOT / "runs/m8/logs").glob("m8_night3*"))
        for p in paths:
            if p.is_file():
                s = p.stat()
                out[str(p)] = (s.st_size, s.st_mtime_ns)
        return out

    def test_dry_run_prints_everything_and_writes_nothing(self):
        before = self.snapshot()
        r = self.run_real("--dry-run")
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertEqual(before, self.snapshot())                                   # no lock, run dir, log, record or marker
        self.assertFalse((ROOT / "work/m8/sft/night3.lock").exists())
        out = r.stdout
        for needle in ("22:00", "07:55", "SIGTERM goes to the running guard", "night3.lock", "night3_record.json", "night3.done",
                       "PROPOSED, needs the conductor's ruling", "150 GiB", "ALL loaded models", "no active or waiting request",
                       "a6c1c2b094b1a9533854ebb93434ac9452fb295a97ab2d69265bd450eacca6a1"):
            self.assertIn(needle, out)
        cmds = [l for l in out.splitlines() if "command:" in l]
        self.assertEqual(len(cmds), 3)
        self.assertEqual([("cfg_" + a + ".yaml") in c for a, c in zip(("lora", "dora", "top8"), cmds)], [True] * 3)   # the order
        for c in cmds:
            self.assertIn("work/m8/venv/bin/python scripts/m8_train.py --config", c)
            self.assertIn("scripts/run_guarded.py", c)
            self.assertNotIn("--allow-sparse-saves", c)
            self.assertIn("--max-restarts 0", c)
        self.assertNotIn("OMLX", out)
        for needle in ("PYTHONUNBUFFERED=1", "lock acquire", "record --sft-dir work/m8/sft", "--rows-only", "cutoff-check --night-start 22:00",
                       "others --wait-min", "train-gate", "watch --arm lora", "check-arm --config work/m8/sft/cfg_lora.yaml",
                       "runs/m8/logs/m8_night3.log", "runs/m8/logs/m8_night3_cutoff.out", "runs/v3/status.json",
                       "runs/m8/STUDIO_HOURS.md", "runs/v3/HEARTBEAT.md"):
            self.assertIn(needle, out)
        import m8_night3_lib as L3                                                  # one source for the guard's flags
        flags = " ".join(L3.guard_args("lora", "runs/m8/logs/m8_night3_lora.log", "runs/v3/HEARTBEAT.md"))
        self.assertIn(flags, out)
        g = subprocess.run([str(PY), "scripts/m8_night3_lib.py", "guard-args", "--arm", "lora", "--log", "runs/m8/logs/m8_night3_lora.log",
                            "--heartbeat", "runs/v3/HEARTBEAT.md"], cwd=ROOT, capture_output=True, text=True)
        self.assertEqual(g.stdout.strip(), flags)

    def test_dry_run_night_start_option(self):
        r = self.run_real("--dry-run", "--night-start", "21:30")
        self.assertEqual(r.returncode, 0)
        self.assertIn("from 21:30", r.stdout)


class RealConfigs(unittest.TestCase):
    """The three real configs of work/m8/sft/ (git-ignored; skipped where they are not)."""
    D = ROOT / "work" / "m8" / "sft"

    @unittest.skipUnless((ROOT / "work/m8/sft/cfg_lora.yaml").exists(), "work/m8/sft/ configs are not here")
    def test_values_of_freeze_4_1_and_h28(self):
        import m8_train as T
        c = {a: T.load_config(self.D / f"cfg_{a}.yaml") for a in ("lora", "dora", "top8")}
        for a, cfg in c.items():
            self.assertEqual((cfg["steps"], cfg["stop_after_steps"]), (27, 13))
            self.assertEqual((cfg["batch_size"], cfg["grad_accumulation_steps"], cfg["max_seq_length"], cfg["seed"]), (1, 8, 8192, 0))
            self.assertEqual((cfg["grad_checkpoint"], cfg["save_every_steps"], cfg["keep_last"]), (True, 1, 2))
            self.assertEqual(cfg["run_dir"], f"work/m8/sft/runs/{a}")
            self.assertEqual(cfg["data"], "work/m8/sft/rows_h17.jsonl")
            self.assertEqual(cfg["lr_schedule"]["name"], "cosine_decay")
            self.assertEqual(cfg["lr_schedule"]["warmup"], 2)
            self.assertEqual(cfg["lr_schedule"]["arguments"][0], cfg["learning_rate"])
            self.assertAlmostEqual(cfg["lr_schedule"]["warmup_init"], cfg["learning_rate"] / 3)
            self.assertAlmostEqual(cfg["lr_schedule"]["arguments"][2], cfg["learning_rate"] / 10)
            self.assertLessEqual(cfg["steps"] * cfg["grad_accumulation_steps"] * cfg["batch_size"], 219)    # H-28's refusal rule
            self.assertGreater(28 * 8, 219)
        self.assertEqual((c["lora"]["method"], c["lora"]["lora_parameters"]),
                         ("lora", {"rank": 16, "scale": 2.0, "dropout": 0.0, "keys": ["self_attn.q_proj", "self_attn.o_proj"]}))
        self.assertEqual((c["dora"]["method"], c["dora"]["lora_parameters"]), ("dora", c["lora"]["lora_parameters"]))
        self.assertEqual((c["lora"]["learning_rate"], c["dora"]["learning_rate"], c["top8"]["learning_rate"]), (1e-4, 1e-4, 1e-5))
        self.assertEqual((c["top8"]["method"], c["top8"]["num_layers"], c["top8"]["optimizer"]), ("full", 8, "adafactor"))
        self.assertIs(c["top8"]["optimizer_config"]["relative_step"], False)
        self.assertIs(c["top8"]["optimizer_config"]["scale_parameter"], False)
        self.assertEqual(c["lora"]["optimizer_config"], {"betas": [0.9, 0.999], "eps": 1e-8, "bias_correction": False})
        self.assertEqual(len({T.config_sha(x) for x in c.values()}), 3)

    @unittest.skipUnless((ROOT / "work/m8/sft/rows_h17.jsonl").exists(), "the H-17 rows are not here")
    def test_rows_file_is_h17s(self):
        import hashlib
        import m8_night3_lib as L3
        self.assertEqual(hashlib.sha256((self.D / "rows_h17.jsonl").read_bytes()).hexdigest(), L3.ROWS_SHA)


class LibUnits(unittest.TestCase):
    def test_record_is_never_overwritten(self):
        import m8_night3_lib as L3
        with tempfile.TemporaryDirectory() as t:
            t = Path(t)
            (t / "rows.jsonl").write_text('{"id": "a"}\n')
            for arm in L3.ARMS:
                write_yaml(t / f"cfg_{arm}.yaml", config(t, arm))
            argv = ["record", "--sft-dir", str(t)]
            self.assertEqual(L3.main(argv), 0)
            first = (t / "night3_record.json").read_text()
            self.assertEqual(L3.main(argv), 0)                                                  # equal: ok, file untouched
            self.assertEqual((t / "night3_record.json").read_text(), first)
            write_yaml(t / "cfg_dora.yaml", config(t, "dora", seed=1))
            self.assertEqual(L3.main(argv), L3.EXIT_SANITY)                                     # a change: refused, not rewritten
            self.assertEqual((t / "night3_record.json").read_text(), first)
            self.assertEqual(L3.main(argv + ["--expect-rows-sha", "0" * 64]), L3.EXIT_REFUSED)

    def test_cutoff_blocked_window(self):
        import datetime as dt
        import m8_night3_lib as L3
        z = dt.timezone(dt.timedelta(hours=1))
        at = lambda h, m: dt.datetime(2026, 12, 1, h, m, tzinfo=z)
        self.assertFalse(L3.blocked(at(23, 0), "22:00"))
        self.assertFalse(L3.blocked(at(7, 54), "22:00"))
        self.assertTrue(L3.blocked(at(7, 55), "22:00"))
        self.assertTrue(L3.blocked(at(21, 59), "22:00"))
        self.assertFalse(L3.blocked(at(22, 0), "22:00"))
        self.assertFalse(L3.blocked(at(21, 40), "21:30"))

    def test_the_guard_flags_never_restart_ungated(self):
        import m8_night3_lib as L3
        f = L3.guard_args("lora", "x.log", "hb.md")
        self.assertEqual(f[f.index("--max-restarts") + 1], "0")
        self.assertEqual(f[f.index("--other-retries") + 1], "0")
        self.assertGreaterEqual(int(f[f.index("--stall-min") + 1]), 30)
        self.assertNotIn("--allow-sparse-saves", L3.trainer_cmd("py", "tr.py", "c.yaml"))

    def test_gate_in_process(self):
        import argparse
        import m8_night3_lib as L3
        with tempfile.TemporaryDirectory() as t:
            t = Path(t)

            def go(status, room, mem, need=150.0):
                (t / "s.json").write_text(json.dumps(status))
                (t / "r.json").write_text(json.dumps(room))
                (t / "m.json").write_text(json.dumps(mem))
                a = argparse.Namespace(url=None, stub_status=str(t / "s.json"), stub_mem=str(t / "m.json"), stub_room=str(t / "r.json"),
                                       models_dir=None, no_sleep=True, need_free_gib=need, busy_polls=2, busy_interval=0)
                return L3.cmd_train_gate(a)
            idle = {"active_requests": 0, "waiting_requests": 0, "loaded_models": []}
            self.assertEqual(go(idle, {"memsize_gib": 512}, {"free_gib": 200, "swap_gb": 0.1}), 0)
            self.assertEqual(go(idle, {"memsize_gib": 512}, {"free_gib": 120, "swap_gb": 0.1}), 2)
            self.assertEqual(go({**idle, "waiting_requests": 1}, {"memsize_gib": 512}, {"free_gib": 400, "swap_gb": 0}), 2)
            self.assertEqual(go({**idle, "loaded_models": [DS]}, {"memsize_gib": 512, "model_gib": {DS: 300}},
                                {"free_gib": 400, "swap_gb": 0}), 2)
            self.assertEqual(go({**idle, "loaded_models": ["Qwen"]}, {"memsize_gib": 512, "model_gib": {"Qwen": 20}},
                                {"free_gib": 400, "swap_gb": 0}), 0)


class StaleSwapRule(unittest.TestCase):
    """B232: train-gate --swap-rule strict|stale-ok (default strict, today's rule). The counters are planted in the stub memory file
    ("pageouts", "swapouts"; read 2 under "second")."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.t = Path(self.tmp.name)
        (self.t / "s.json").write_text(json.dumps({"active_requests": 0, "waiting_requests": 0, "loaded_models": []}))
        (self.t / "r.json").write_text(json.dumps({"memsize_gib": 512}))

    def tearDown(self):
        self.tmp.cleanup()

    def gate(self, mem, rule=None, need=220.0, sleep=False):
        import contextlib
        import io
        import m8_night3_lib as L3
        (self.t / "m.json").write_text(json.dumps(mem))
        argv = ["train-gate", "--need-free-gib", str(need), "--stub-status", str(self.t / "s.json"), "--stub-mem", str(self.t / "m.json"),
                "--stub-room", str(self.t / "r.json"), "--busy-polls", "1"] + ([] if sleep else ["--no-sleep"])
        if rule:
            argv += ["--swap-rule", rule]
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            rc = L3.main(argv)
        return rc, out.getvalue(), err.getvalue()

    STALE = {"free_gib": 486, "swap_gb": 6.83, "pageouts": 47304, "swapouts": 2125219}

    def test_strict_refuses_at_6_8_gb_and_is_the_default(self):
        for rule in (None, "strict"):
            rc, out, err = self.gate(self.STALE, rule)
            self.assertEqual(rc, 2, out + err)
            self.assertIn("REFUSED: swap used 6.83 GB, at least 1 GB; nothing was started", err)
            self.assertNotIn("[swap]", out)

    def test_stale_ok_passes_with_unchanged_counters_and_room(self):
        rc, out, err = self.gate(self.STALE, "stale-ok")
        self.assertEqual(rc, 0, out + err)
        line = [l for l in out.splitlines() if l.startswith("[swap]")]
        self.assertEqual(len(line), 1, out)
        for k in ("read 1 swap 6.83 GB, Pageouts 47304, Swapouts 2125219", "read 2 after 30 s", "swap 6.83 GB, Pageouts 47304, "
                  "Swapouts 2125219", "room 486.0 GiB", "need 220 + 30 = 250 GiB", "outcome: go (stale swap)"):
            self.assertIn(k, line[0])
        self.assertIn("swap rule stale-ok", out)
        # exactly at the bar passes
        rc, out, err = self.gate({**self.STALE, "free_gib": 250}, "stale-ok")
        self.assertEqual(rc, 0, out + err)

    def test_stale_ok_waits_30_s_between_the_reads(self):
        import m8_night3_lib as L3
        slept = []
        orig = L3.time.sleep
        L3.time.sleep = slept.append
        try:
            rc, out, err = self.gate(self.STALE, "stale-ok", sleep=True)
        finally:
            L3.time.sleep = orig
        self.assertEqual(rc, 0, out + err)
        self.assertEqual(slept, [30.0])

    def test_stale_ok_refusals(self):
        cases = {
            "Pageouts moved": {**self.STALE, "second": {"pageouts": 47305}},
            "Swapouts moved": {**self.STALE, "second": {"swapouts": 2125220}},
            "the swap grew from 6.83 to 6.90 GB": {**self.STALE, "second": {"swap_gb": 6.90}},
            "the room 240.0 GiB is under the need plus 30 (250 GiB)": {**self.STALE, "free_gib": 240},
            "the room 245.0 GiB is under the need plus 30": {**self.STALE, "free_gib": 300, "second": {"free_gib": 245}},
            "vm_stat's Pageouts counter could not be read": {k: v for k, v in self.STALE.items() if k != "pageouts"},
            "vm_stat's Swapouts counter could not be read (read 2": {**self.STALE, "second": {"swapouts": "n/a"}},
        }
        for why, mem in cases.items():
            with self.subTest(why):
                rc, out, err = self.gate(mem, "stale-ok")
                self.assertEqual(rc, 2, out + err)
                self.assertIn(why, err)
                self.assertIn("stale-swap rule (B232) does not hold", err)
                self.assertIn("outcome: REFUSED", out)
        # a shrinking swap with quiet counters still passes
        rc, out, err = self.gate({**self.STALE, "second": {"swap_gb": 6.5}}, "stale-ok")
        self.assertEqual(rc, 0, out + err)

    def test_under_1_gb_both_rules_are_the_same(self):
        for mem, need, want in (({"free_gib": 486, "swap_gb": 0.5, "second": {"pageouts": 9}}, 220, 0),
                                ({"free_gib": 486, "swap_gb": 0.99}, 220, 0),          # no counters needed under 1 GB
                                ({"free_gib": 230, "swap_gb": 0.5}, 220, 0),           # the + 30 applies only to stale swap
                                ({"free_gib": 200, "swap_gb": 0.5}, 220, 2)):
            res = [self.gate(mem, rule, need) for rule in (None, "strict", "stale-ok")]
            self.assertEqual({r[0] for r in res}, {want}, res)
            self.assertEqual(len({r[1] for r in res}), 1, res)                           # the same lines, word for word
            self.assertEqual(len({r[2] for r in res}), 1, res)

    def test_an_unknown_rule_is_refused_by_the_parser(self):
        import m8_night3_lib as L3
        with self.assertRaises(SystemExit):
            L3.build_parser().parse_args(["train-gate", "--swap-rule", "loose"])


if __name__ == "__main__":
    unittest.main()
