"""B229: night 6, line H rerun at E epochs: scripts/m8_night5.sh --epochs E and scripts/m8_night5_lib.py, rehearsed with night 5's
stub trainer and stub server status (tests/test_m8_night5.py's fixtures), and night 6's launcher (--dry) and end notice in
work/m8/night6/ (git-ignored: those tests are skipped where the files are not). No model, no GPU, no server request: HOME is a
temporary folder and OMLX_* is unset; every rehearsal writes only under its own temporary folder. The row order is drawn with the
fork's own sampler (sampling.py, mlx stubbed), so those tests need the fork."""
import hashlib
import json
import math
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from tests import test_m8_night5 as T5

ROOT = T5.ROOT
SCRIPT, LIBF, PY, BASH, NEEDED = T5.SCRIPT, T5.LIBF, T5.PY, T5.BASH, T5.NEEDED
FORK_SAMPLER = ROOT / "work" / "m8" / "mlx-lm-lora" / "mlx_lm_lora" / "trainer" / "sampling.py"
LAUNCHER6 = ROOT / "work" / "m8" / "night6" / "launch.sh"
NOTIFY6 = ROOT / "work" / "m8" / "night6" / "notify.sh"
sys.path.insert(0, str(ROOT / "scripts"))

# night 5's YAMLs as run on 2 Dec (work/m8/night5/record.json): E = 1 must give these bytes
NIGHT5_YAML_SHA = {"h1_dpo.yaml": "3d30723f95c096ce0ca08e8f2dbb79adf832ef2d3ff5c13754c8c45431343d74",
                   "h1_dpo_resume.yaml": "e11b787753d17a5304e1388d44bdba407dcfe128f52a81f3364c64c5756808df",
                   "h2_ctl.yaml": "f75dce38d1491eb268bf977fcc576193fba266ae90d557fdcbe102dcd3bda932",
                   "h2_ctl_resume.yaml": "1611d1ac96ba4ec2645af5f01caf3a228173d83a373ef0c9ffd7d4d54dd335a6"}
NIGHT5_DPO_SHA = "e45a40ba4b89733bbac35e84c5cc0fd6262eb4e66d71be43cc8d85e44c4ac01c"
BASE_DONE = ROOT / "work" / "m8" / "setup" / "base_download.done"


def real_base():
    if not BASE_DONE.exists():
        return None
    for line in BASE_DONE.read_text().splitlines():
        if line.startswith("snapshot:"):
            return os.path.expanduser(line.split(":", 1)[1].strip())
    return None


@unittest.skipUnless(PY.exists(), "no venv")
class Derived(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        import m8_night5_lib as L
        cls.L = L

    @unittest.skipUnless(real_base() is not None, "needs work/m8/setup/base_download.done")
    def test_e1_yaml_bytes_are_night5s(self):
        """E = 1 (and no option) gives night 5's four YAMLs byte for byte, at night 5's paths."""
        L = self.L
        for lay in (L.Layout(None), L.Layout(None, 1)):
            d = L.derive(40)
            self.assertEqual(d, L.derive(40, 1))
            got = {}
            for s in L.STEPS:
                for resume in (False, True):
                    t = L.yaml_text(s, d, lay, real_base(), {"dpo_sha256": NIGHT5_DPO_SHA}, resume)
                    got[lay.yaml(s, resume).name] = hashlib.sha256(t.encode()).hexdigest()
                    self.assertEqual(str(lay.yaml(s, resume).parent), "work/m8/night5")
            self.assertEqual(got, NIGHT5_YAML_SHA)
        self.assertEqual((str(lay.marker), str(lay.lock), str(lay.log("H1"))),
                         ("work/m8/night5.done", "work/m8/night5/night5.lock", "runs/m8/logs/m8_night5_h1.log"))

    def test_e3_and_e2(self):
        L = self.L
        for e, iters, steps in ((3, 120, 15), (2, 80, 10)):
            with self.subTest(e=e):
                d = L.derive(40, e)
                self.assertEqual((d["n"], d["iters"], d["epochs"], d["optimizer_steps"], d["cosine_steps"]), (40, iters, e, steps, steps - 1))
                self.assertEqual(d["lr_schedule"], {"name": "cosine_decay", "arguments": [2.0e-5, steps - 1, 2.0e-6], "warmup": 1,
                                                    "warmup_init": 1.0e-5})
                self.assertEqual((d["learning_rate"], d["save_every"], d["steps_per_report"]), (2.0e-5, 8, 1))
                self.assertEqual(d["saves_at"], list(range(8, iters + 1, 8)))          # a checkpoint at every update
                plr = L.planned_lr(d)
                self.assertEqual(len(plr), steps)
                self.assertAlmostEqual(plr[0], 1.0e-5, places=15)
                self.assertAlmostEqual(plr[1], 2.0e-5, places=15)
                self.assertAlmostEqual(plr[2], 2.0e-5, places=15)
                for k in range(2, steps):          # cosine from 2e-5 over S - 1 to 2e-6 (mlx's join: step k uses k - 2)
                    self.assertAlmostEqual(plr[k], 2.0e-6 + 0.5 * (1 + math.cos(math.pi * (k - 2) / (steps - 1))) * 1.8e-5, places=15)
                self.assertTrue(all(a >= b for a, b in zip(plr[2:], plr[3:])))
                lay = L.Layout("/tmp/w", e)
                for s in L.STEPS:
                    for resume in (False, True):
                        v = L.yaml_values(s, d, lay, "/b", resume)
                        self.assertEqual((v["iters"], v["epochs"], v["save_every"], v["batch_size"], v["gradient_accumulation_steps"],
                                          v["seed"], v["max_seq_length"], v["sample_without_replacement"]),
                                         (iters, e, 8, 1, 8, 0, 8192, True))
                        self.assertEqual("resume_adapter_file" in v, not resume)
                        if not resume:
                            self.assertEqual(v["resume_adapter_file"], "/tmp/w/sft/runs/lora/adapter/adapters.safetensors")
                    self.assertTrue(v["data"].startswith("/tmp/w/night6/") and v["adapter_path"].startswith("/tmp/w/night6/runs/"))
                dv, cv = (L.yaml_values(s, d, lay, "/b") for s in L.STEPS)
                self.assertEqual((dv["train_mode"], dv["dpo_cpo_loss_type"], dv["beta"], dv["reference_model_path"]),
                                 ("dpo", "sigmoid", 0.1, "/tmp/w/fused/sft_lora"))
                shared = (set(dv) & set(cv)) - {"train_mode", "data", "adapter_path"}
                self.assertEqual({k: dv[k] for k in shared}, {k: cv[k] for k in shared})     # the matched control
                import yaml
                t = L.yaml_text("H1", d, lay, "/b", {"dpo_sha256": "0" * 64})
                self.assertEqual(yaml.safe_load(t), dv)
                self.assertIn(f"step H1e{e}", t)
        # the estimates: night 5's measured rates and about 2 min a load
        self.assertAlmostEqual(L.est("H1", 120, 3), 120 + 120 * 130.8)
        self.assertAlmostEqual(L.est("H2", 120, 3), 120 + 120 * 49.2)
        self.assertAlmostEqual((L.est("H1", 120, 3) + L.est("H2", 120, 3)) / 3600, 6.07, places=2)
        self.assertEqual(L.est("H1", 40), 120 + 126.0 * 40)                       # E = 1: night 5's figures

    def test_layouts_are_separate(self):
        L = self.L
        for work in (None, "/tmp/w"):
            a, b = L.Layout(work, 1), L.Layout(work, 3)
            pa = {a.n5, a.marker, a.lock, a.record, a.steps_file, a.sessions, a.log("H1"), a.log("H2"), a.yaml("H1"), a.run_dir("H1"),
                  a.data_dir("H2"), a.done("H1")}
            pb = {b.n5, b.marker, b.lock, b.record, b.steps_file, b.sessions, b.log("H1"), b.log("H2"), b.yaml("H1"), b.run_dir("H1"),
                  b.data_dir("H2"), b.done("H1")}
            self.assertFalse(pa & pb)
            self.assertTrue(all(str(p).startswith(str(b.n5)) for p in (b.lock, b.record, b.steps_file, b.sessions, b.yaml("H1"),
                                                                        b.run_dir("H1"), b.data_dir("H2"), b.done("H1"))))
            self.assertEqual((b.n5.name, b.marker.name, b.lock.name, b.log("H1").name, b.log("H2").name),
                             ("night6", "night6.done", "night6.lock", "m8_night6_h1e3.log", "m8_night6_h2e3.log"))
        self.assertEqual(str(L.Layout(None, 2).n5), "work/m8/night6")
        self.assertEqual(L.guard_args("H1", "x", "y", 3)[L.guard_args("H1", "x", "y", 3).index("--name") + 1], "m8_night6_h1e3")
        self.assertEqual(L.guard_args("H1", "x", "y")[L.guard_args("H1", "x", "y").index("--name") + 1], "m8_night5_h1")

    def test_epochs_outside_1_2_3_refused(self):
        L = self.L
        for e in (0, 4, -1, True, "3"):
            with self.subTest(e=e):
                with self.assertRaises(L.Refused):
                    L.derive(40, e)
                with self.assertRaises(L.Refused):
                    L.Layout(None, e)
        r = subprocess.run([str(PY), str(LIBF), "guard-args", "--step", "H1", "--log", "x", "--heartbeat", "y", "--epochs", "4"],
                           cwd=ROOT, capture_output=True, text=True, timeout=60)
        self.assertEqual(r.returncode, 6, r.stdout + r.stderr)
        self.assertIn("--epochs is 1, 2 or 3", r.stderr)

    def test_notice_subject(self):
        L = self.L
        self.assertEqual(L.notice_subject(1), "M8 night 5: line H (H1 DPO, H2 the matched control) exited")
        self.assertEqual(L.notice_subject(3), "M8 night 6, E = 3: line H rerun (H1e3 DPO, H2e3 the matched control) exited")
        self.assertEqual(L.notice_subject(2), "M8 night 6, E = 2: line H rerun (H1e2 DPO, H2e2 the matched control) exited")
        r = subprocess.run([str(PY), str(LIBF), "notice", "--subject", "--epochs", "3"], cwd=ROOT, capture_output=True, text=True,
                           timeout=60)
        self.assertEqual((r.returncode, r.stdout.strip()), (0, L.notice_subject(3)))

    @unittest.skipUnless(FORK_SAMPLER.exists(), "the fork is not here")
    def test_row_order_from_the_forks_sampler(self):
        """E = 3 over 40 rows: every epoch covers the 40 rows once, each update's 8 rows come from one epoch (no row twice), the order
        is the fork's EpochSampler's (RandomState([0, epoch])), and E = 1's order is epoch 1's (night 5's)."""
        import numpy as np
        L = self.L
        d3 = L.derive(40, 3)
        before = {k: sys.modules.get(k) for k in ("mlx", "mlx.core")}
        o = L.row_order(L.Layout(None, 3).fork, 40, d3)
        self.assertEqual({k: sys.modules.get(k) for k in ("mlx", "mlx.core")}, before)          # the stubs are removed again
        self.assertEqual((len(o["per_update"]), len(o["per_epoch"])), (15, 3))
        for e, ep in enumerate(o["per_epoch"]):
            self.assertEqual(sorted(ep), list(range(40)))
            self.assertEqual(ep, np.random.RandomState([0, e]).permutation(40).tolist())
        for u, rows in enumerate(o["per_update"]):
            self.assertEqual(len(rows), 8)
            self.assertEqual(len(set(rows)), 8)
            self.assertTrue(set(rows) <= set(o["per_epoch"][u * 8 // 40]))
        o1 = L.row_order(L.Layout(None, 3).fork, 40, L.derive(40, 1))
        self.assertEqual(o1["per_epoch"][0], o["per_epoch"][0])
        self.assertEqual(o1["per_update"], o["per_update"][:5])
        self.assertTrue(o["checks"]["epoch_1_is_night_5_order"])
        # the fork's own sampler, drawn through its sampled_batches, is a function of (seed, rows, batch) only: two samplers (the DPO
        # arm's and the control's) draw the same rows
        S = L.fork_sampler_module(L.Layout(None, 3).fork)
        a, b = S.EpochSampler(40, 1, 0), S.EpochSampler(40, 1, 0)
        ga, gb = S.sampled_batches(a, 40, 1), S.sampled_batches(b, 40, 1)
        self.assertEqual([next(ga) for _ in range(120)], [next(gb) for _ in range(120)])
        # a sampler resumed at an update (save_every 8) continues the same order
        c = S.EpochSampler(40, 1, 0, drawn=48)
        self.assertEqual([c.next_rows()[0] for _ in range(72)], [i for u in o["per_update"][6:] for i in u])


def night6_inputs(w, **kw):
    return T5.inputs(w, **kw) + ["--epochs", "3"]


@unittest.skipUnless(all(p.exists() for p in NEEDED) and FORK_SAMPLER.exists(), "the chain's inputs or the fork are not here")
class Chain(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.home = Path(self.tmp.name) / "home"
        self.home.mkdir()

    def tearDown(self):
        self.tmp.cleanup()

    def work(self, n=16, **kw):
        return T5.make_work(Path(tempfile.mkdtemp(dir=self.tmp.name)) / "w", n=n, **kw)

    def run_chain(self, w, *extra, inp=None, clock="2026-12-02T21:46:00+01:00", night_start="21:45", timeout=300, **envx):
        cmd = [BASH, str(SCRIPT), *(inp or night6_inputs(w)), "--night-start", night_start, "--rehearse", "--work", str(w),
               "--stub-bin", str(w / "stub.py"), "--plant-clock", clock, *extra]
        return subprocess.run(cmd, cwd=ROOT, env=T5.env(self.home, w, **envx), capture_output=True, text=True, timeout=timeout)

    def mode(self, w, flag, inp=None, night_start="21:45"):
        return subprocess.run([BASH, str(SCRIPT), *(inp or night6_inputs(w)), flag, "--night-start", night_start, "--rehearse",
                               "--work", str(w), "--stub-bin", str(w / "stub.py")], cwd=ROOT, env=T5.env(self.home, w),
                              capture_output=True, text=True, timeout=120)

    def test_e3_rehearsal_runs_both_arms_in_night6s_folder(self):
        w = self.work(n=16)
        r = self.run_chain(w)
        self.assertEqual(r.returncode, 0, r.stdout[-3000:] + r.stderr[-2000:])
        self.assertTrue((w / "night6.done").exists())
        self.assertFalse((w / "night5").exists())
        self.assertFalse((w / "night5.done").exists())
        self.assertEqual(T5.calls(w), [["-c", str(w / "night6" / "h1_dpo.yaml")], ["-c", str(w / "night6" / "h2_ctl.yaml")]])
        import yaml
        y1, y2 = (yaml.safe_load((w / "night6" / f).read_text()) for f in ("h1_dpo.yaml", "h2_ctl.yaml"))
        for y in (y1, y2):
            self.assertEqual((y["iters"], y["epochs"], y["save_every"], y["lr_schedule"]["arguments"]), (48, 3, 8, [2.0e-5, 5, 2.0e-6]))
            self.assertEqual(y["resume_adapter_file"], str(w / "sft/runs/lora/adapter/adapters.safetensors"))   # a fresh run
        self.assertEqual((y1["data"], y2["data"]), (str(w / "night6/data/dpo"), str(w / "night6/data/ctl")))
        rec = json.loads((w / "night6/record.json").read_text())
        self.assertEqual((rec["derived"]["iters"], rec["derived"]["optimizer_steps"], rec["derived"]["epochs"]), (48, 6, 3))
        self.assertEqual(len(rec["row_order"]["per_update"]), 6)
        self.assertEqual([sorted(e) for e in rec["row_order"]["per_epoch"]], [list(range(16))] * 3)
        h1, h2 = (json.loads((w / "night6" / f).read_text()) for f in ("h1.done", "h2.done"))
        for h, lab in ((h1, "H1e3"), (h2, "H2e3")):
            self.assertEqual((h["n"], h["iters"], h["epochs"], h["optimizer_steps"], h["label"], h["final_state"]["iteration"]),
                             (16, 48, 3, 6, lab, 48))
            self.assertEqual(len(h["lr_by_optimizer_step"]), 6)
            for a, b in zip(h["lr_by_optimizer_step"], h["planned_lr"]):
                self.assertAlmostEqual(a, b, delta=1e-8)
        self.assertEqual(sorted(p.name for p in (w / "night6/runs/dpo").iterdir() if p.name.endswith("_training_checkpoint") and p.name[:7].isdigit()),
                         [f"{i:07d}_training_checkpoint" for i in range(8, 49, 8)])
        st = [json.loads(l) for l in (w / "night6/steps.jsonl").read_text().splitlines()]
        self.assertEqual([(s["step"], s["state"]) for s in st], [("H1e3", "done"), ("H2e3", "done")])
        ledger = (w / "STUDIO_HOURS.md").read_text()
        self.assertIn("night 6 H1e3 DPO", ledger)
        self.assertIn("night 6 H2e3 the matched control", ledger)
        self.assertEqual(ledger.count("(B229, rc 0)"), 2)
        self.assertNotIn("night 5", ledger)
        hb = (w / "HEARTBEAT.md").read_text()
        for k in ("m8_night6: started (B229, line H rerun at E = 3 epochs", "m8_night6: H1e3 starting at iteration 1 of 48",
                  "m8_night6: H2e3 done", "m8_night6: done: H1e3 DPO and H2e3 the matched control"):
            self.assertIn(k, hb)
        stt = json.loads((w / "status.json").read_text())
        self.assertEqual(stt["state"], "DONE")
        self.assertIn("night 6", stt["phase"])
        self.assertIn("H1e3", stt["note"])
        self.assertTrue((w / "logs/m8_night6.log").exists() and (w / "logs/m8_night6_h1e3.log").exists())
        self.assertFalse((w / "logs/m8_night5.log").exists())
        self.assertFalse((w / "night6/night6.lock").exists())
        mk = json.loads((w / "night6.done").read_text())
        self.assertEqual((mk["epochs"], mk["iters"], sorted(mk["steps"]), mk["row_order_per_update"]),
                         (3, 48, ["H1e3", "H2e3"], rec["row_order"]["per_update"]))
        n = subprocess.run([str(PY), str(LIBF), "notice", "--root", str(w), "--epochs", "3"], cwd=ROOT, env=T5.env(self.home, w),
                           capture_output=True, text=True, timeout=60)
        self.assertEqual(n.returncode, 0, n.stderr)
        for k in ("M8 night 6, E = 3 (B229", "exit 0, marker night6.done written", "n 16 pairs x E = 3 epochs = 48 iterations",
                  "H1e3 (DPO): done", "H2e3 (the matched control", "iters 48", "Night 6:", "of the 64 h cap"):
            self.assertIn(k, n.stdout)
        # the marker exists: a rerun, the start check and the dry run are refused (exit 6), nothing runs
        for r in (self.run_chain(w), self.mode(w, "--check-start"), self.mode(w, "--dry-run")):
            self.assertEqual(r.returncode, 6, r.stdout[-2000:] + r.stderr[-2000:])
            self.assertIn("night6.done", r.stdout + r.stderr)
        self.assertEqual(len(T5.calls(w)), 2)

    def test_e1_and_no_option_are_night5_in_a_rehearsal(self):
        w = self.work(n=16)
        a = self.mode(w, "--dry-run", inp=T5.inputs(w))
        b = self.mode(w, "--dry-run", inp=T5.inputs(w) + ["--epochs", "1"])
        self.assertEqual((a.returncode, b.returncode), (0, 0), a.stderr + b.stderr)
        self.assertEqual(a.stdout, b.stdout)
        self.assertIn("M8 night 5 (B223)", a.stdout)
        self.assertNotIn("night6", a.stdout)
        self.assertFalse((w / "night6").exists() or (w / "night5").exists())

    STALE = {"free_gib": 486, "swap_gb": 6.83, "pageouts": 47304, "swapouts": 2125219}     # B232: night 6's refusal of 2 Dec

    def test_swap_rule_stale_ok_is_passed_to_every_gate_and_recorded(self):
        w = self.work(n=16)
        (w / "stub_mem.json").write_text(json.dumps(self.STALE))
        r = self.run_chain(w, "--swap-rule", "stale-ok")
        self.assertEqual(r.returncode, 0, r.stdout[-3000:] + r.stderr[-2000:])
        self.assertTrue((w / "night6.done").exists())
        log = (w / "logs" / "m8_night6.log").read_text()
        self.assertEqual(log.count("[swap] stale-ok rule (B232): read 1 swap 6.83 GB, Pageouts 47304, Swapouts 2125219"), 2, log[-3000:])
        self.assertIn("need 220 + 30 = 250 GiB; outcome: go (stale swap)", log)        # H1's bar
        self.assertIn("need 150 + 30 = 180 GiB; outcome: go (stale swap)", log)        # H2's bar
        hb = (w / "HEARTBEAT.md").read_text()
        start = [l for l in hb.splitlines() if "m8_night6: started" in l]
        self.assertEqual(len(start), 1, hb)
        self.assertIn("swap rule stale-ok (B232)", start[0])
        st = [json.loads(l) for l in (w / "night6/steps.jsonl").read_text().splitlines()]
        self.assertEqual([(s["step"], s["state"]) for s in st], [("H1e3", "done"), ("H2e3", "done")])
        for s in st:
            self.assertIn("swap rule stale-ok (B232)", s["note"])

    def test_without_the_swap_rule_the_old_refusal_stands(self):
        w = self.work(n=16)
        (w / "stub_mem.json").write_text(json.dumps(self.STALE))
        for extra in ((), ("--swap-rule", "strict")):
            r = self.run_chain(w, *extra)
            self.assertEqual(r.returncode, 2, r.stdout[-3000:] + r.stderr[-2000:])
            self.assertIn("REFUSED: swap used 6.83 GB, at least 1 GB; nothing was started", r.stdout + r.stderr)
            self.assertNotIn("[swap]", r.stdout + r.stderr)
            self.assertEqual(T5.calls(w), [])
        hb = (w / "HEARTBEAT.md").read_text()
        self.assertNotIn("swap rule stale-ok", hb)
        st = [json.loads(l) for l in (w / "night6/steps.jsonl").read_text().splitlines()]
        self.assertEqual(st[0]["note"].count("swap rule"), 0, st)                         # no option: the record is as before
        self.assertIn("swap rule strict (B232)", st[1]["note"])                           # an explicit strict is recorded
        bad = self.mode(w, "--dry-run", inp=night6_inputs(w) + ["--swap-rule", "loose"])
        self.assertEqual(bad.returncode, 6)
        self.assertIn("--swap-rule is strict or stale-ok", bad.stderr)

    def test_a_failed_run_resumes_from_its_last_update(self):
        w = self.work(n=16)
        r = self.run_chain(w, STUB_FAIL_ONCE="dpo")
        self.assertEqual(r.returncode, 0, r.stdout[-2000:] + r.stderr[-2000:])
        c = T5.calls(w)
        self.assertEqual(c[1], ["-c", str(w / "night6/h1_dpo_resume.yaml"), "--resume-checkpoint",
                                str(w / "night6/runs/dpo/0000016_training_checkpoint")])
        self.assertEqual(json.loads((w / "night6/h1.done").read_text())["session_rcs"], [1, 0])

    def test_epochs_refused_and_night5_lock_not_shared(self):
        w = self.work(n=16)
        for e in ("0", "4", "x", "1.5"):
            with self.subTest(e=e):
                r = self.run_chain(w, inp=T5.inputs(w) + ["--epochs", e])
                self.assertEqual(r.returncode, 6, r.stdout + r.stderr)
                self.assertIn("--epochs is 1, 2 or 3", r.stderr)
                self.assertEqual(self.mode(w, "--check-start", inp=T5.inputs(w) + ["--epochs", e]).returncode, 6)
        self.assertEqual(T5.calls(w), [])
        # a live night 5 lock does not stop night 6, and night 6's lock is its own
        (w / "night5").mkdir()
        (w / "night5" / "night5.lock").write_text(f"{os.getpid()} now\n")
        (w / "night6").mkdir()
        (w / "night6" / "night6.lock").write_text(f"{os.getpid()} now\n")
        r = self.run_chain(w)
        self.assertEqual(r.returncode, 2, r.stdout + r.stderr)
        self.assertIn("another night 6 chain runs", r.stderr)
        (w / "night6" / "night6.lock").unlink()
        r = self.run_chain(w)
        self.assertEqual(r.returncode, 0, r.stdout[-2000:] + r.stderr[-2000:])
        self.assertEqual(sorted(p.name for p in (w / "night5").iterdir()), ["night5.lock"])

    def test_dry_run_e3_and_e2_and_the_clock_from_2145(self):
        w = self.work(n=40)
        r = self.mode(w, "--dry-run")
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        for k in ("M8 night 6 (B229", "derived from n = 40 and E = 3 (B229, night 6): iters 120 (3 x 40), 15 optimiser steps",
                  "1.000e-05, 2.000e-05, 2.000e-05, 1.977e-05", "lr_schedule: {name: cosine_decay, arguments: [2.0e-5, 14, 2.0e-6]",
                  "iters: 120", "epochs: 3", "save_every: 8", "row order: update 15 (iterations 113 to 120, epoch 3)",
                  "--name m8_night6_h1e3", "-c " + str(w / "night6/h1_dpo.yaml"), "planned total 6.07 h",
                  "clock: H1e3 starts 21:45", "the 07:00 rule at its start: open", "before 07:00 (W105) with",
                  "lock " + str(w / "night6/night6.lock"), "marker " + str(w / "night6.done")):
            self.assertIn(k, r.stdout)
        self.assertFalse((w / "night6").exists())
        r2 = self.mode(w, "--dry-run", inp=T5.inputs(w) + ["--epochs", "2"])
        self.assertEqual(r2.returncode, 0, r2.stdout + r2.stderr)
        for k in ("iters 80 (2 x 40), 10 optimiser steps", "iters: 80", "epochs: 2", "--name m8_night6_h1e2"):
            self.assertIn(k, r2.stdout)
        c = subprocess.run([str(PY), "scripts/m8_night2_lib.py", "cutoff-check", "--night-start", "21:45", "--fake-now",
                            "2026-12-02T21:45:30+01:00"], cwd=ROOT, capture_output=True, text=True, timeout=60)
        self.assertEqual(c.returncode, 0, c.stdout + c.stderr)


@unittest.skipUnless(LAUNCHER6.exists() and all(p.exists() for p in NEEDED) and FORK_SAMPLER.exists(), "night 6's launcher is not here")
class Launcher(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.d = Path(self.tmp.name)
        self.home = self.d / "home"
        self.home.mkdir()
        self.out = self.d / "out"
        self.out.mkdir()
        subprocess.run([str(PY), "scripts/m8_night2_lib.py", "stub-status", "init", "--file", str(self.out / "stub.json")], cwd=ROOT,
                       check=True, capture_output=True)

    def tearDown(self):
        self.tmp.cleanup()

    def launch(self, w, *extra, now="21:45"):
        cmd = [BASH, str(LAUNCHER6), *T5.inputs(w), *extra, "--dry", "--stub-status", str(self.out / "stub.json"), "--hb",
               str(self.out / "HB.md"), "--work", str(w), "--stub-bin", str(w / "stub.py"), "--now", now]
        return subprocess.run(cmd, cwd=ROOT, env=T5.env(self.home, w), capture_output=True, text=True, timeout=180)

    def test_dry_passes_the_epochs_to_every_call(self):
        w = T5.make_work(self.d / "w", n=16)
        r = self.launch(w, "--epochs", "3")
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        for k in ("step 0: the chain's dry run passed (E = 3", "step 2: the pins and the earlier steps' outputs are there and match (E = 3)",
                  "step 3: night start 21:45", "iters 48 (3 x 16)", "DRY: scripts/m8_night5.sh --dpo", "--epochs 3 --night-start 21:45 "
                  "--start-at 21:45", "runs/m8/logs/m8_night6.out"):
            self.assertIn(k, r.stdout)
        self.assertIn("--epochs 3", (self.out / "precheck.out").read_text() + r.stdout)
        self.assertIn("E = 3", (self.out / "start.out").read_text() + r.stdout)
        self.assertIn("night 6, E = 3 (B229 launcher)", (self.out / "HB.md").read_text())
        self.assertEqual(T5.calls(w), [])
        self.assertFalse((w / "night6").exists())
        for bad in ([], ["--epochs", "1"], ["--epochs", "4"]):
            r = self.launch(w, *bad)
            self.assertEqual(r.returncode, 2, r.stdout + r.stderr)
            self.assertIn("--epochs is 2 or 3", r.stderr)
        (w / "night6.done").write_text("{}")
        r = self.launch(w, "--epochs", "2")
        self.assertEqual(r.returncode, 6, r.stdout + r.stderr)

    def test_dry_passes_the_swap_rule_to_every_call(self):
        w = T5.make_work(self.d / "w", n=16)
        r = self.launch(w, "--epochs", "2", "--swap-rule", "stale-ok")
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertIn("[plan] swap rule stale-ok (B232): every train-gate call gets --swap-rule stale-ok", (self.out / "precheck.out").read_text())
        self.assertIn("--epochs 2 --swap-rule stale-ok --night-start 21:45 --start-at 21:45", r.stdout)       # the try's command
        self.assertIn("    [plan] swap rule stale-ok (B232)", r.stdout)                                      # the try's plan
        self.assertIn("night 6, E = 2 (B229 launcher; swap rule stale-ok, B232)", (self.out / "HB.md").read_text())
        self.assertEqual(T5.calls(w), [])
        r = self.launch(w, "--epochs", "2")                                                 # without it: no rule anywhere
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertNotIn("swap rule", r.stdout + (self.out / "precheck.out").read_text())
        self.assertNotIn("--swap-rule", r.stdout)
        r = self.launch(w, "--epochs", "2", "--swap-rule", "loose")
        self.assertEqual(r.returncode, 2, r.stdout + r.stderr)
        self.assertIn("--swap-rule is strict or stale-ok", r.stderr)

    @unittest.skipUnless(NOTIFY6.exists(), "night 6's notifier is not here")
    def test_notify_dry_subject_says_night6_and_e(self):
        w = T5.make_work(self.d / "w", n=16)
        p = subprocess.Popen(["true"])
        p.wait()
        r = subprocess.run([BASH, str(NOTIFY6), str(p.pid), "3", "--dry", str(w)], cwd=ROOT, env=T5.env(self.home, w),
                           capture_output=True, text=True, timeout=60)
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertIn("--subject M8 night 6, E = 3: line H rerun (H1e3 DPO, H2e3 the matched control) exited", r.stdout)
        self.assertIn("--body-file " + str(w / "night6_notice.md"), r.stdout)
        body = (w / "night6_notice.md").read_text()
        self.assertIn("M8 night 6, E = 3", body)
        self.assertIn("H1e3 (DPO): not reached", body)
        r = subprocess.run([BASH, str(NOTIFY6), str(p.pid), "1", "--dry", str(w)], cwd=ROOT, capture_output=True, text=True, timeout=60)
        self.assertEqual(r.returncode, 2)


if __name__ == "__main__":
    unittest.main()
