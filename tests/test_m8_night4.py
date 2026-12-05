"""B216: scripts/m8_night4.sh (night 4: one SFT arm continued from night 3's stop at step 13 to step 27), rehearsed with a stub
trainer and a stub server status; and night 4's launcher (--dry) and end notice in work/m8/night4/ (git-ignored: those tests are
skipped where the files are not). No model, no GPU, no server request: HOME is a temporary folder and OMLX_* is unset. The real
scripts/run_guarded.py runs the stub trainer, so the SIGTERM-to-the-guard path at the cutoff is the real one. The chain runs under
/bin/bash, which the launcher's exec uses (3.2 on macOS). Every rehearsal writes only under its own temporary folder; the night-3
state each one starts from (checkpoints 12 and 13, adapter_step_13/, stop_after.done, night3_record.json) is made by the same stub
trainer and night 3's own `record` command."""
import contextlib
import io
import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
SCRIPT = ROOT / "scripts" / "m8_night4.sh"
PY = ROOT / ".venv" / "bin" / "python"
BASH = "/bin/bash" if Path("/bin/bash").exists() else "bash"
NEEDED = (PY, SCRIPT, ROOT / "scripts" / "run_guarded.py", ROOT / "scripts" / "m8_night3_lib.py", ROOT / "scripts" / "m8_night2_lib.py",
          ROOT / "scripts" / "m8_teacher.py")
LAUNCHER = ROOT / "work" / "m8" / "night4" / "launch_2000.sh"
NOTICE = ROOT / "work" / "m8" / "night4" / "end_notice.py"
REAL_SFT = ROOT / "work" / "m8" / "sft"
HAVE_REAL = all((REAL_SFT / f).exists() for f in ("cfg_lora.yaml", "night3_record.json", "rows_h17.jsonl", "runs/lora/stop_after.done"))
ARMS = ("lora", "dora", "top8")

# Prints WITHOUT flush, like the real trainer: its lines reach the guard's log only because the chain exports PYTHONUNBUFFERED=1.
# It resumes from its newest checkpoint (refusing one written under another config hash, as m8_train does), keeps the last 2
# checkpoints, stops after stop_after_steps with adapter_step_N/ and stop_after.done (night 3), or runs to `steps` and writes
# adapter/ and train.done (night 4).
STUB_TRAINER = r'''
import json, os, shutil, signal, sys, time
from pathlib import Path
sys.path.insert(0, os.environ["STUB_ROOT"] + "/scripts")
import m8_train as T
args = sys.argv[1:]
cfg = T.load_config(args[args.index("--config") + 1])
with open(os.environ["STUB_CALLS"], "a") as f:
    f.write(json.dumps({"argv": args, "run_dir": cfg["run_dir"], "unbuffered": os.environ.get("PYTHONUNBUFFERED"),
                        "stop_after_steps": cfg["stop_after_steps"]}) + "\n")
run = Path(cfg["run_dir"]); run.mkdir(parents=True, exist_ok=True)
print("resolved config: stub")
if (run / "train.done").exists():
    print("train.done exists: nothing to do"); sys.exit(0)
ck = run / "ckpt"
csha = T.config_sha(cfg)
start = max([int(d.name[5:]) for d in ck.glob("step_*") if (d / "meta.json").exists()] or [0])
if start:
    if json.loads((ck / f"step_{start}" / "meta.json").read_text()).get("config_sha") != csha:
        print(f"REFUSED: cannot resume from step_{start}: config_sha differs from the run that wrote it"); sys.exit(2)
    print(f"resumed from step_{start}: step {start}, rows consumed {start * 8}")
stop = {"flag": False}
signal.signal(signal.SIGTERM, lambda *_: stop.update(flag=True))
target = cfg["stop_after_steps"] or cfg["steps"]
secs = float(os.environ.get("STUB_STEP_SECS", "0"))
fail_step, fail_n = int(os.environ.get("STUB_FAIL_STEP", "0")), int(os.environ.get("STUB_FAIL_TIMES", "0"))
counter = Path(os.environ["STUB_CALLS"] + ".fails")
for step in range(start + 1, target + 1):
    time.sleep(secs)
    if step == fail_step:
        n = int(counter.read_text()) if counter.exists() else 0
        if n < fail_n:
            counter.write_text(str(n + 1)); print("RuntimeError: stub failure"); sys.exit(1)
    loss = "nan" if os.environ.get("STUB_NAN_STEP") == str(step) else f"{2.0 - 0.01 * step:.4f}"
    print(f"step {step}/{cfg['steps']} loss {loss} tokens 100 trained_tokens 10 sec 0.1 peak_mem_gb {90 + step / 10:.2f} rows a,b")
    d = ck / f"step_{step}"; d.mkdir(parents=True, exist_ok=True)
    (d / "meta.json").write_text(json.dumps({"step": step, "config_sha": csha, "files": {}}))
    for old in list(ck.glob("step_*")):
        if int(old.name[5:]) <= step - cfg["keep_last"]:
            shutil.rmtree(old)
    print(f"checkpoint saved: step_{step}")
    if stop["flag"] and step < target:
        print(f"SIGTERM: stopped cleanly after step {step}, checkpoint step_{step} saved; rerun the same command to resume")
        sys.exit(143)
if target < cfg["steps"]:
    ad = run / f"adapter_step_{target}"; ad.mkdir(exist_ok=True)
    (ad / "adapters.safetensors").write_bytes(b"stub"); (ad / "adapter_config.json").write_text("{}")
    (run / "stop_after.done").write_text(json.dumps({"stop_after_steps": target, "config_sha": csha}))
    print(f"stopped after step {target} of {cfg['steps']} (stop_after_steps)"); sys.exit(0)
ad = run / "adapter"; ad.mkdir(exist_ok=True)
if os.environ.get("STUB_NO_ADAPTER") != "1":
    (ad / "adapters.safetensors").write_bytes(b"stub-final"); (ad / "adapter_config.json").write_text("{}")
done = {"steps": cfg["steps"], "config_sha": os.environ.get("STUB_TD_SHA") or csha, "peak_mem_gb": 92.7, "wall_s": 3.0,
        "sessions": 2, "weights_sha256": "0" * 64}
(run / "train.done").write_text(json.dumps(done, sort_keys=True))
print("done: " + json.dumps(done, sort_keys=True))
print("exit 0 (done)")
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
    Path(path).write_text("# a rehearsal config\n" + yaml.safe_dump(d))


def clean_env(home, **extra):
    env = {k: v for k, v in os.environ.items() if not k.startswith("OMLX") and k not in ("JUDGE_API_KEY",)}
    env["HOME"] = str(home)
    env["STUB_ROOT"] = str(ROOT)
    env.update(extra)
    return env


def snapshot(paths):
    out = {}
    for p in paths:
        if p.is_file():
            s = p.stat()
            out[str(p)] = (s.st_size, s.st_mtime_ns)
    return out


class Base(unittest.TestCase):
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

    def setup_work(self, night3_arms=ARMS, **cfg_over):
        """A rehearsal folder in night 3's end state: the three night-3 configs, night 3's record (its own `record` command), and,
        for each arm in night3_arms, the stub's run to stop_after_steps (ckpt step_12 and step_13, adapter_step_13/, stop_after.done)."""
        import m8_night3_lib as L3
        type(self).n += 1
        w = self.base / f"w{self.n}"
        (w / "sft").mkdir(parents=True)
        (w / "rows.jsonl").write_text('{"id": "a"}\n')
        for arm in ARMS:
            write_yaml(w / "sft" / f"cfg_{arm}.yaml", config(w, arm, **cfg_over))
        with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            rc = L3.main(["record", "--sft-dir", str(w / "sft")])
        if rc != 0:     # night 3's `record` refuses some configs (save_every_steps 2): the same fields, written here
            import m8_train as T
            arms = {}
            for arm in ARMS:
                p = w / "sft" / f"cfg_{arm}.yaml"
                c = T.load_config(p)
                arms[arm] = {"config_sha": T.config_sha(c), "config_file_sha256": L3.sha_file(p), "steps": c["steps"],
                             "stop_after_steps": c["stop_after_steps"]}
            (w / "sft" / "night3_record.json").write_text(json.dumps(
                {"recorded": "2026-12-01T20:00:00+01:00", "rows_sha256": L3.sha_file(w / "rows.jsonl"), "arms": arms}))
        for arm in night3_arms:
            r = subprocess.run([str(PY), str(self.stub), "--config", str(w / "sft" / f"cfg_{arm}.yaml")], cwd=ROOT, capture_output=True,
                               text=True, env=clean_env(self.home, STUB_CALLS=str(w / "calls_night3.jsonl")), timeout=60)
            self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        return w

    def chain(self, w, arm="lora", *args, env=None, timeout=300):
        e = clean_env(self.home, STUB_CALLS=str(w / "calls.jsonl"), **(env or {}))
        return subprocess.run([BASH, str(SCRIPT), arm, "--rehearse", "--work", str(w), "--stub-trainer", str(self.stub), *args],
                              cwd=ROOT, capture_output=True, text=True, env=e, timeout=timeout)

    def calls(self, w):
        f = w / "calls.jsonl"
        return [json.loads(l) for l in f.read_text().splitlines()] if f.exists() else []

    def chain_log(self, w):
        return (w / "logs" / "m8_night4.log").read_text()


@unittest.skipUnless(all(p.exists() for p in NEEDED), "the scripts of the chain are not all here")
class Rehearsal(Base):
    # ------------------------------------------------------------------ the whole run
    def test_full_run_lora(self):
        import m8_train as T
        w = self.setup_work()
        r = self.chain(w)
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        calls = self.calls(w)
        self.assertEqual(len(calls), 1)
        c = calls[0]
        self.assertEqual(c["argv"], ["--config", str(w / "sft" / "cfg_lora_full.yaml")])          # never --allow-sparse-saves
        self.assertEqual((c["unbuffered"], c["stop_after_steps"]), ("1", None))
        self.assertEqual(Path(c["run_dir"]), w / "runs" / "lora")                                   # night 3's run dir
        src = (w / "sft" / "cfg_lora.yaml").read_text()
        full = (w / "sft" / "cfg_lora_full.yaml").read_text()
        self.assertTrue(full.startswith("# B216 (night 4)"))
        body = full.split("\n", 3)[3]
        self.assertEqual(body, "".join(l for l in src.splitlines(keepends=True) if not l.startswith("stop_after_steps")))
        c3, c4 = T.load_config(w / "sft" / "cfg_lora.yaml"), T.load_config(w / "sft" / "cfg_lora_full.yaml")
        self.assertEqual(T.config_sha(c3), T.config_sha(c4))
        self.assertEqual({k: v for k, v in c3.items() if k != "stop_after_steps"}, {k: v for k, v in c4.items() if k != "stop_after_steps"})
        rd = w / "runs" / "lora"
        self.assertTrue((rd / "train.done").exists())
        self.assertTrue((rd / "adapter" / "adapters.safetensors").exists())
        self.assertTrue((rd / "stop_after.done").exists())                                          # night 3's, left as it was
        log = self.chain_log(w)
        for step in range(14, 28):                                                                  # one line per step
            self.assertIn(f"arm lora: step {step}/27 loss", log)
        self.assertNotIn("arm lora: step 13/27", log)
        self.assertIn("resumed from step_13", log)
        self.assertIn("[m8_night4 ", log)
        self.assertNotIn("[m8_night3 ", log)
        self.assertIn("[sanity] train.done and adapter/ exist", log)
        mk = json.loads((w / "sft" / "night4_lora.done").read_text())
        self.assertEqual((mk["arm"], mk["rehearsal"], mk["steps"], mk["config_sha"]), ("lora", "yes", 27, T.config_sha(c4)))
        hb = (w / "HEARTBEAT.md").read_text()
        self.assertEqual(hb.count("m8_night4: started (SFT arm lora continued from step 13 to step 27"), 1)
        self.assertIn("m8_night4: arm lora starting (continue 13, attempt 1; to step 27; config hash " + T.config_sha(c4), hb)
        self.assertIn("m8_night4: done: arm lora has train.done and adapter/ at step 27", hb)
        st = json.loads((w / "status.json").read_text())
        self.assertEqual((st["state"], st["needs_human"]), ("DONE", False))
        self.assertIn("M8 night 4: SFT arm lora", st["phase"])
        rows = [l for l in (w / "STUDIO_HOURS.md").read_text().splitlines() if "night 4 SFT arm" in l]
        self.assertEqual(len(rows), 1)
        self.assertIn("| night 4 SFT arm lora continuation to step 27, line E (B216) (B216, rc 0) | yes |", rows[0])
        self.assertFalse((w / "sft" / "night4.lock").exists())                                      # released
        for arm in ("dora", "top8"):                                                                # the other arms untouched
            self.assertFalse((w / "sft" / f"cfg_{arm}_full.yaml").exists())
            self.assertFalse((w / "runs" / arm / "train.done").exists())

    def test_the_arm_is_a_parameter(self):
        w = self.setup_work()
        r = self.chain(w, "top8")
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertEqual([Path(c["run_dir"]).name for c in self.calls(w)], ["top8"])
        self.assertTrue((w / "runs" / "top8" / "train.done").exists())
        self.assertTrue((w / "sft" / "night4_top8.done").exists())
        self.assertFalse((w / "runs" / "lora" / "train.done").exists())
        g = json.loads((w / "logs" / "m8_night4_top8.log.guard.json").read_text())                 # the guard's own status file
        self.assertEqual((g["name"], g["cmd"][-1], g["state"]), ("m8_night4_top8", str(w / "sft" / "cfg_top8_full.yaml"), "DONE"))
        self.assertIn("night 4 SFT arm top8 continuation", (w / "STUDIO_HOURS.md").read_text())
        r = self.chain(w, "dora")                                                                   # one chain, then another arm
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertEqual([Path(c["run_dir"]).name for c in self.calls(w)], ["top8", "dora"])

    def test_marker_and_skip_when_train_done_exists(self):
        w = self.setup_work()
        self.assertEqual(self.chain(w).returncode, 0)
        r = self.chain(w)                                                                           # the marker: nothing to do
        self.assertEqual(r.returncode, 0)
        self.assertIn("night4_lora.done exists: nothing to do", r.stdout)
        self.assertEqual(len(self.calls(w)), 1)
        (w / "sft" / "night4_lora.done").unlink()
        r = self.chain(w)                                                                           # train.done: skipped, sanity runs
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertIn("train.done exists: the run is skipped; its sanity checks run", r.stdout)
        self.assertIn("[sanity]", r.stdout)
        self.assertIn("[prep] inputs: train.done exists", r.stdout)
        self.assertEqual(len(self.calls(w)), 1)                                                     # the trainer was not started
        self.assertTrue((w / "sft" / "night4_lora.done").exists())

    def test_skip_with_a_bad_train_done_fails_sanity(self):
        w = self.setup_work()
        self.assertEqual(self.chain(w).returncode, 0)
        (w / "sft" / "night4_lora.done").unlink()
        td = w / "runs" / "lora" / "train.done"
        td.write_text(json.dumps({**json.loads(td.read_text()), "steps": 26}))
        r = self.chain(w)
        self.assertEqual(r.returncode, 3, r.stdout + r.stderr)
        self.assertIn("train.done says steps 26", r.stderr)
        self.assertFalse((w / "sft" / "night4_lora.done").exists())

    # ------------------------------------------------------------------ the cutoff and the resume
    def test_cutoff_sigterm_goes_to_the_guard_then_resume(self):
        w = self.setup_work()
        r = self.chain(w, "lora", "--plant-cutoff-after", "2.5", env={"STUB_STEP_SECS": "0.5"})
        self.assertEqual(r.returncode, 5, r.stdout + r.stderr)
        log = self.chain_log(w)
        self.assertIn("SIGTERM to the guard", log)
        self.assertLess(log.index("arm lora: step 14/27 loss"), log.index("SIGTERM to the guard"))   # lines arrive during the run
        self.assertIn("the trainer is not signalled by this chain", log)
        alog = (w / "logs" / "m8_night4_lora.log").read_text()
        self.assertIn("stopped by signal, not restarting", alog)                                    # only a signalled guard writes it
        self.assertNotIn("SIGKILL", log)
        rd = w / "runs" / "lora"
        reached = max(int(d.name[5:]) for d in (rd / "ckpt").glob("step_*"))
        self.assertTrue(14 <= reached < 27, reached)
        self.assertFalse((rd / "train.done").exists())
        self.assertTrue((rd / "stop_after.done").exists())
        self.assertIn(f"step reached: {reached}", log)
        self.assertIn("07:55 cutoff", (w / "HEARTBEAT.md").read_text())
        st = json.loads((w / "status.json").read_text())
        self.assertEqual((st["state"], st["needs_human"]), ("STOPPED", False))
        self.assertIn("(B216, rc 5: the 07:55 cutoff)", (w / "STUDIO_HOURS.md").read_text())
        self.assertFalse((w / "sft" / "night4.lock").exists())
        self.assertFalse((w / "sft" / "night4_lora.done").exists())
        # the next run resumes from the newest checkpoint; ckpt/step_13 may already be pruned (keep_last 2)
        if reached >= 15:
            self.assertFalse((rd / "ckpt" / "step_13").exists())
        r = self.chain(w)
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertIn(f"newest checkpoint is step {reached}", r.stdout)
        self.assertIn(f"resumed from step_{reached}", (w / "logs" / "m8_night4_lora.log").read_text())
        self.assertEqual(len(self.calls(w)), 2)
        self.assertTrue((rd / "train.done").exists())
        self.assertTrue((w / "sft" / "night4_lora.done").exists())
        led = [l for l in (w / "STUDIO_HOURS.md").read_text().splitlines() if "night 4 SFT arm lora continuation" in l]
        self.assertEqual(len(led), 2)                                                               # one row per session

    def test_cutoff_by_the_clock_before_the_run(self):
        for clock in ("2026-12-02T08:30:00+01:00", "2026-12-02T19:30:00+01:00"):                    # 07:55 to 20:00 is closed
            w = self.setup_work()
            r = self.chain(w, "lora", "--plant-clock", clock)
            self.assertEqual(r.returncode, 5, r.stdout + r.stderr)
            self.assertEqual(self.calls(w), [])
            self.assertFalse((w / "runs" / "lora" / "train.done").exists())
        w = self.setup_work()
        r = self.chain(w, "lora", "--plant-clock", "2026-12-02T20:01:00+01:00")                      # the default night start, W98
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)

    def test_start_at(self):
        w = self.setup_work()
        r = self.chain(w, "lora", "--start-at", "20:00", "--plant-clock", "2026-12-02T21:30:00+01:00")
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertIn("starting now", r.stdout)

    # ------------------------------------------------------------------ the config and the hash
    def test_config_hash_refusals(self):
        # (1) night 3's record holds another hash for the arm
        w = self.setup_work()
        rp = w / "sft" / "night3_record.json"
        rec = json.loads(rp.read_text())
        rec["arms"]["lora"]["config_sha"] = "0" * 64
        rp.write_text(json.dumps(rec))
        r = self.chain(w)
        self.assertEqual(r.returncode, 2, r.stdout + r.stderr)
        self.assertIn("differs from night 3's record", r.stderr)
        self.assertEqual(self.calls(w), [])
        self.assertFalse((w / "sft" / "cfg_lora_full.yaml").exists())                               # nothing written on a refusal
        self.assertEqual(json.loads((w / "status.json").read_text())["state"], "STOPPED")
        # (2) stop_after.done holds another hash
        w = self.setup_work()
        sa = w / "runs" / "lora" / "stop_after.done"
        sa.write_text(json.dumps({"stop_after_steps": 13, "config_sha": "1" * 64}))
        r = self.chain(w)
        self.assertEqual(r.returncode, 2, r.stdout + r.stderr)
        self.assertIn("stop_after.done holds config hash", r.stderr)
        self.assertEqual(self.calls(w), [])
        # (3) night 3's config changed after night 3 (a value inside the hash)
        w = self.setup_work()
        write_yaml(w / "sft" / "cfg_lora.yaml", config(w, "lora", learning_rate=2.0e-4))
        r = self.chain(w)
        self.assertEqual(r.returncode, 2, r.stdout + r.stderr)
        self.assertIn("night 3's config changed after night 3", r.stderr)
        self.assertEqual(self.calls(w), [])
        # (4) an existing continuation config that differs is never overwritten
        w = self.setup_work()
        bad = w / "sft" / "cfg_lora_full.yaml"
        write_yaml(bad, config(w, "lora", stop_after_steps=None, seed=1))
        before = bad.read_text()
        r = self.chain(w)
        self.assertEqual(r.returncode, 2, r.stdout + r.stderr)
        self.assertIn("it is not overwritten", r.stderr)
        self.assertEqual(bad.read_text(), before)
        self.assertEqual(self.calls(w), [])
        # (5) a hand copy of night 3's config (stop_after_steps still 13) passes the hash but is refused
        w = self.setup_work()
        shutil.copy(w / "sft" / "cfg_lora.yaml", w / "sft" / "cfg_lora_full.yaml")
        r = self.chain(w)
        self.assertEqual(r.returncode, 2, r.stdout + r.stderr)
        self.assertEqual(self.calls(w), [])

    def test_config_values_refused_although_the_record_matches(self):
        for over, needle in (({"save_every_steps": 2}, "never passes --allow-sparse-saves"),
                             ({"stop_after_steps": 12}, "not 27 and 13"),
                             ({"steps": 26}, "not 27 and 13")):
            w = self.setup_work(night3_arms=(), **over)                                             # the record holds these configs
            r = self.chain(w)
            self.assertEqual(r.returncode, 2, (over, r.stdout + r.stderr))
            self.assertIn(needle, r.stderr, over)
            self.assertEqual(self.calls(w), [])

    def test_rows_changed_after_the_record(self):
        w = self.setup_work()
        (w / "rows.jsonl").write_text('{"id": "b"}\n')
        r = self.chain(w)
        self.assertEqual(r.returncode, 2, r.stdout + r.stderr)
        self.assertIn("the rows file has sha256", r.stderr)
        self.assertEqual(self.calls(w), [])

    # ------------------------------------------------------------------ the inputs
    def test_input_refusals(self):
        w = self.setup_work(night3_arms=("dora", "top8"))                                           # lora never stopped at 13
        r = self.chain(w)
        self.assertEqual(r.returncode, 2, r.stdout + r.stderr)
        self.assertIn("stop_after.done is missing", r.stderr)
        self.assertEqual(self.calls(w), [])
        w = self.setup_work()
        shutil.rmtree(w / "runs" / "lora" / "adapter_step_13")
        r = self.chain(w)
        self.assertEqual(r.returncode, 2, r.stdout + r.stderr)
        self.assertIn("adapter_step_13/adapters.safetensors is missing", r.stderr)
        self.assertEqual(self.calls(w), [])
        w = self.setup_work()
        shutil.rmtree(w / "runs" / "lora" / "ckpt")                                                 # the trainer would start at step 1
        r = self.chain(w)
        self.assertEqual(r.returncode, 2, r.stdout + r.stderr)
        self.assertIn("the newest checkpoint", r.stderr)
        self.assertIn("is step 0, before step 13", r.stderr)
        self.assertEqual(self.calls(w), [])
        hb = (w / "HEARTBEAT.md").read_text()
        self.assertIn("refused", hb)
        self.assertIn("needs_human: yes", hb)

    # ------------------------------------------------------------------ the gates and the lock
    def test_gates(self):
        w = self.setup_work()
        (w / "stub_status.json").write_text(json.dumps({"active_requests": 1, "waiting_requests": 0, "loaded_models": []}))
        r = self.chain(w)
        self.assertEqual(r.returncode, 2, r.stdout + r.stderr)
        self.assertIn("another client is active", r.stderr)
        self.assertEqual(self.calls(w), [])
        w = self.setup_work()
        r = self.chain(w, "lora", "--plant-other-job")
        self.assertEqual(r.returncode, 2, r.stdout + r.stderr)
        self.assertIn("does not start next to it", r.stderr + r.stdout)
        self.assertEqual(self.calls(w), [])
        w = self.setup_work()
        ds = "DeepSeek-V4.1-Flash-1017-oQ4e-mtp"
        (w / "stub_status.json").write_text(json.dumps({"active_requests": 0, "waiting_requests": 0, "loaded_models": [ds]}))
        (w / "stub_room.json").write_text(json.dumps({"memsize_gib": 512, "model_gib": {ds: 302.3}}))
        (w / "stub_mem.json").write_text(json.dumps({"free_gib": 400, "swap_gb": 0.1}))            # 400 - 302 = 98 < 150
        r = self.chain(w)
        self.assertEqual(r.returncode, 2, r.stdout + r.stderr)
        self.assertIn("never unloaded by this chain", r.stderr)
        self.assertEqual(json.loads((w / "stub_status.json").read_text())["loaded_models"], [ds])  # nothing unloaded
        self.assertEqual(self.calls(w), [])

    def test_lock(self):
        w = self.setup_work()
        (w / "sft" / "night4.lock").write_text(f"{os.getpid()} 2026-12-02T20:00:00+01:00\n")          # a live pid: this test
        r = self.chain(w, "dora")
        self.assertEqual(r.returncode, 2, r.stdout + r.stderr)
        self.assertIn("another night 4 chain runs", r.stderr)
        self.assertTrue((w / "sft" / "night4.lock").exists())
        self.assertEqual(self.calls(w), [])
        (w / "sft" / "night4.lock").write_text("999999 2026-12-02T20:00:00+01:00\n")                 # a dead pid
        r = self.chain(w, "dora")
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertIn("stale lock", r.stdout)

    # ------------------------------------------------------------------ failures and the sanity checks
    def test_failure_is_tried_once_more_and_resumes(self):
        w = self.setup_work()
        r = self.chain(w, env={"STUB_FAIL_STEP": "16", "STUB_FAIL_TIMES": "1"})
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertEqual(len(self.calls(w)), 2)
        self.assertIn("tried once more after its gates", r.stdout)
        self.assertEqual(r.stdout.count("go (training)"), 2)                                        # the gates ran again
        self.assertIn("resumed from step_15", (w / "logs" / "m8_night4_lora.log").read_text())
        w = self.setup_work()
        r = self.chain(w, env={"STUB_FAIL_STEP": "16", "STUB_FAIL_TIMES": "2"})
        self.assertEqual(r.returncode, 1, r.stdout + r.stderr)
        self.assertIn("failed twice", r.stdout)
        self.assertFalse((w / "sft" / "night4_lora.done").exists())

    def test_sanity_checks(self):
        cases = (({"STUB_NAN_STEP": "27"}, "non-finite loss at step(s) 27"),
                 ({"STUB_TD_SHA": "2" * 64}, "train.done holds config hash"),
                 ({"STUB_NO_ADAPTER": "1"}, "adapter/adapters.safetensors (the final adapter) is missing"))
        for env, needle in cases:
            w = self.setup_work()
            r = self.chain(w, env=env)
            self.assertEqual(r.returncode, 3, (env, r.stdout + r.stderr))
            self.assertIn(needle, r.stderr, env)
            self.assertFalse((w / "sft" / "night4_lora.done").exists())
            self.assertEqual(json.loads((w / "status.json").read_text())["needs_human"], True)

    # ------------------------------------------------------------------ --prepare and --dry-run in a rehearsal
    def test_prepare_writes_only_the_config(self):
        w = self.setup_work()
        before = {p for p in w.rglob("*")}
        r = self.chain(w, "lora", "--prepare")
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertEqual({p for p in w.rglob("*")} - before, {w / "sft" / "cfg_lora_full.yaml"})
        self.assertIn("written as cfg_lora.yaml", r.stdout)
        r = self.chain(w, "lora", "--prepare")
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertIn("exists and equals cfg_lora.yaml", r.stdout)
        self.assertEqual(self.calls(w), [])

    def test_dry_run_writes_nothing(self):
        w = self.setup_work()
        before = snapshot(w.rglob("*"))
        r = self.chain(w, "dora", "--dry-run")
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertEqual(snapshot(w.rglob("*")), before)
        self.assertIn("not written (a dry run checks it in memory)", r.stdout)
        self.assertEqual(self.calls(w), [])

    # ------------------------------------------------------------------ the end notice (work/m8/night4/, git-ignored)
    @unittest.skipUnless(NOTICE.exists(), "work/m8/night4/end_notice.py is not here")
    def test_end_notice_from_a_rehearsal(self):
        w = self.setup_work()
        r = self.chain(w)
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        out = w / "m8_night4.out"
        out.write_text(r.stdout + r.stderr)

        def notice():
            n = subprocess.run([str(PY), "-I", str(NOTICE), "--arm", "lora", "--out", str(out), "--ledger", str(w / "STUDIO_HOURS.md"),
                                "--status", str(w / "status.json"), "--sft", str(w / "sft"), "--run-dir", str(w / "runs" / "lora")],
                               cwd=ROOT, capture_output=True, text=True, timeout=60)
            self.assertEqual(n.returncode, 0, n.stderr)
            return n.stdout
        txt = notice()
        for needle in ("M8 night 4: the SFT chain for arm lora exited (exit 0, marker", "step reached 27 of 27",
                       "loss at step 27 1.7300", "peak 92.7 GB (night 4's step lines)", "train.done: steps 27",
                       "Studio h (ledger rows 'night 4 SFT arm lora continuation')", "of the 64 h cap (W100)"):
            self.assertIn(needle, txt)
        # a cutoff: no marker, the step reached and its loss
        w = self.setup_work()
        r = self.chain(w, "lora", "--plant-cutoff-after", "1.5", env={"STUB_STEP_SECS": "0.4"})
        self.assertEqual(r.returncode, 5, r.stdout + r.stderr)
        out = w / "m8_night4.out"
        out.write_text(r.stdout + r.stderr)
        reached = max(int(d.name[5:]) for d in (w / "runs" / "lora" / "ckpt").glob("step_*"))
        txt = notice()
        self.assertIn("STOPPED without the marker: status STOPPED", txt)
        self.assertIn(f"step reached {reached} of 27", txt)


@unittest.skipUnless(SCRIPT.exists(), "scripts/m8_night4.sh is not here")
class RealEntry(unittest.TestCase):
    """The real (non-rehearsal) entry: the refusals at parse time and the dry run. Nothing is started and nothing is written."""

    def run_real(self, *args):
        with tempfile.TemporaryDirectory() as h:
            return subprocess.run([BASH, str(SCRIPT), *args], cwd=ROOT, capture_output=True, text=True, env=clean_env(h), timeout=120)

    def test_the_arm_argument(self):
        for args, needle in (((), "the arm is required"), (("full",), "unknown arm 'full'"), (("LORA",), "unknown arm"),
                             (("--dry-run",), "unknown arm '--dry-run'"), (("--dry-run", "lora"), "unknown arm"),
                             (("lora", "dora"), "one arm per run")):
            r = self.run_real(*args)
            self.assertEqual(r.returncode, 2, args)
            self.assertIn(needle, r.stderr, args)

    def test_option_refusals(self):
        for args, needle in ((("lora", "--allow-sparse-saves"), "never passed by this chain"),
                             (("lora", "--allow-sparse-saves=1"), "never passed by this chain"),
                             (("lora", "--plant-other-job"), "rehearsals only"), (("lora", "--work", "x"), "rehearsals only"),
                             (("lora", "--stub-trainer", "x.py"), "rehearsals only"), (("lora", "--plant-cutoff-after", "1"), "rehearsals only"),
                             (("lora", "--night-start", "07:00"), "later than 07:55"), (("lora", "--night-start", "25:00"), "HH:MM"),
                             (("lora", "--start-at", "7"), "HH:MM"), (("lora", "--dry-run", "--prepare"), "do not go together"),
                             (("lora", "--work"), "needs a value"), (("lora", "--bogus"), "unknown argument")):
            r = self.run_real(*args)
            self.assertEqual(r.returncode, 2, args)
            self.assertIn(needle, r.stderr, args)

    def test_rehearsal_folder_must_be_outside_the_repository(self):
        with tempfile.TemporaryDirectory() as h:
            stub = Path(h) / "stub.py"
            stub.write_text("")
            r = subprocess.run([BASH, str(SCRIPT), "lora", "--rehearse", "--work", "scripts", "--stub-trainer", str(stub)], cwd=ROOT,
                               capture_output=True, text=True, env=clean_env(h), timeout=60)
            self.assertEqual(r.returncode, 2)
            self.assertIn("outside the repository", r.stderr)

    @unittest.skipUnless(HAVE_REAL, "work/m8/sft (night 3's outputs) is not here")
    def test_dry_run_on_the_real_state_writes_nothing(self):
        rec = json.loads((REAL_SFT / "night3_record.json").read_text())
        paths = lambda: list(REAL_SFT.rglob("*")) + list((ROOT / "runs/m8/logs").glob("m8_night4*"))
        before = snapshot(paths())
        for arm in ARMS:
            r = self.run_real(arm, "--dry-run", "--night-start", "20:00", "--start-at", "20:00")
            self.assertEqual(r.returncode, 0, r.stderr)
            out = r.stdout
            self.assertIn(f"config hash {rec['arms'][arm]['config_sha']} equals night3_record.json's and stop_after.done's", out)
            self.assertIn("a6c1c2b094b1a9533854ebb93434ac9452fb295a97ab2d69265bd450eacca6a1 equals the record's and H-17's", out)
            cmd = [l for l in out.splitlines() if l.startswith("[plan] command:")]
            self.assertEqual(len(cmd), 1)
            self.assertIn(f"-- work/m8/venv/bin/python scripts/m8_train.py --config work/m8/sft/cfg_{arm}_full.yaml", cmd[0])
            self.assertIn(f"scripts/run_guarded.py --stall-min 30 --max-restarts 0 --other-retries 0 --heartbeat runs/v3/HEARTBEAT.md "
                          f"--name m8_night4_{arm} --log runs/m8/logs/m8_night4_{arm}.log", cmd[0])
            self.assertIn(f"--run-dir work/m8/sft/runs/{arm}", cmd[0])
            self.assertNotIn("--allow-sparse-saves", cmd[0])
            for needle in ("from 20:00 (--night-start) to the 07:55 cutoff", "--start-at 20:00 waits", "night4.lock", "150 GiB",
                           "PYTHONUNBUFFERED=1", "cutoff-check --night-start 20:00", "train-gate", "--rows-only",
                           f"'night 4 SFT arm {arm} continuation to step 27, line E (B216) (B216, rc N)'"):
                self.assertIn(needle, out)
            self.assertNotIn("OMLX", out)
        self.assertEqual(snapshot(paths()), before)                                                 # nothing written
        self.assertFalse((REAL_SFT / "night4.lock").exists())

    @unittest.skipUnless(HAVE_REAL and all((REAL_SFT / f"cfg_{a}_full.yaml").exists() for a in ARMS),
                         "the continuation configs are not written")
    def test_real_continuation_configs(self):
        import m8_train as T
        rec = json.loads((REAL_SFT / "night3_record.json").read_text())
        for arm in ARMS:
            c3, c4 = T.load_config(REAL_SFT / f"cfg_{arm}.yaml"), T.load_config(REAL_SFT / f"cfg_{arm}_full.yaml")
            self.assertIsNone(c4["stop_after_steps"])
            self.assertEqual((c4["steps"], c4["save_every_steps"], c4["run_dir"]), (27, 1, f"work/m8/sft/runs/{arm}"))
            self.assertEqual(T.config_sha(c4), rec["arms"][arm]["config_sha"])
            sa = json.loads((REAL_SFT / "runs" / arm / "stop_after.done").read_text())
            self.assertEqual(T.config_sha(c4), sa["config_sha"])
            self.assertEqual({k: v for k, v in c3.items() if k != "stop_after_steps"}, {k: v for k, v in c4.items() if k != "stop_after_steps"})


@unittest.skipUnless(LAUNCHER.exists() and HAVE_REAL, "work/m8/night4/launch_2000.sh or night 3's outputs are not here")
class Launcher(unittest.TestCase):
    """Night 4's launcher, --dry only: the sleep and the exec are prints, W84 reads a stub status, the HEARTBEAT is a copy."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.t = Path(self.tmp.name)
        self.stub = self.t / "stub_status.json"
        self.stub.write_text(json.dumps({"active_requests": 0, "waiting_requests": 0, "loaded_models": []}))
        self.hb = self.t / "HEARTBEAT_copy.md"
        self.hb.write_text("# copy\n")

    def tearDown(self):
        self.tmp.cleanup()

    def launch(self, *args):
        return subprocess.run([BASH, str(LAUNCHER), *args], cwd=self.t, capture_output=True, text=True, env=clean_env(self.t),
                              timeout=120)

    def test_dry_path_prints_the_exec_line(self):
        real = [ROOT / "runs/v3/HEARTBEAT.md"] + list((ROOT / "work/m8/night4").glob("*")) + list(REAL_SFT.glob("*"))
        before = snapshot(real)
        r = self.launch("lora", "--dry", "--stub-status", str(self.stub), "--hb", str(self.hb), "--now", "19:00")
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertIn("step 0: arm lora: the chain's dry run passed", r.stdout)
        self.assertIn("DRY: sleep 1500 replaced by a print", r.stdout)
        self.assertIn("DRY: exec scripts/m8_night4.sh lora --night-start 20:00 --start-at 20:00 >> runs/m8/logs/m8_night4.out 2>&1 "
                      "replaced by a print", r.stdout)
        hb = self.hb.read_text()
        self.assertEqual(hb.count("night 4 launch (arm lora): W84: no foreign DeepSeek-V4.1-Flash loaded at 19:25"), 1)
        self.assertIn("no foreign DeepSeek-V4.1-Flash is loaded", (self.t / "w84.out").read_text())
        self.assertIn("[prep] inputs:", (self.t / "precheck_lora.out").read_text())
        self.assertEqual(snapshot(real), before)                                                    # nothing real was written

    def test_late_unknown_arm_and_flags(self):
        r = self.launch("lora", "--dry", "--stub-status", str(self.stub), "--hb", str(self.hb), "--now", "19:30")
        self.assertEqual(r.returncode, 3, r.stdout + r.stderr)
        self.assertIn("19:25 or later; refusing to start (exit 3)", r.stdout)
        self.assertNotIn("exec", r.stdout)
        self.assertEqual(self.hb.read_text(), "# copy\n")
        for args in (("full", "--dry"), ("--dry", "lora"), ()):
            self.assertEqual(self.launch(*args).returncode, 2, args)
        r = self.launch("lora", "--dry", "--hb", str(self.hb), "--now", "19:00")                    # --dry without a stub status
        self.assertEqual(r.returncode, 2)
        self.assertIn("never reads the server", r.stderr)
        r = self.launch("lora", "--now", "19:00")                                                   # test flags without --dry
        self.assertEqual(r.returncode, 2)
        self.assertIn("only with --dry", r.stderr)


if __name__ == "__main__":
    unittest.main()
