"""B117: scripts/m8_night2_lib.py (the helpers of night 2's chain), offline: synthetic banks, stub status and memory files."""
import contextlib
import datetime as dt
import io
import json
import sys
import tempfile
import unittest
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
sys.path.insert(0, str(ROOT))

import m8_night2_lib as L  # noqa: E402

TZ = L.TZ


def run(*argv):
    out, err = io.StringIO(), io.StringIO()
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        rc = L.main(list(argv))
    return rc, out.getvalue(), err.getvalue()


def bank_rows(n=400):
    types = ["troubleshooting"] * 5 + ["how-to"] * 3 + ["config-review"] * 2 + ["concept"]
    rows = []
    for i in range(n):
        rows.append({"id": f"b{i:04d}", "question": f"question {i}", "type": types[i % len(types)],
                     "treatment": "normal" if i % 7 else "withheld", "seed_chunk_id": f"c{i}" if i % 11 else None})
    return rows


class Base(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.d = Path(self.tmp.name)
        self.addCleanup(self.tmp.cleanup)

    def write(self, name, rows):
        L.write_jsonl(self.d / name, rows)
        return str(self.d / name)


class Draw(Base):
    def draw(self, n_sft=110, n_pair=55, n_wh=5, pilot=5, sub="out"):
        bank = bank_rows()
        b = self.write("bank.jsonl", bank)
        p = self.write("pilot.jsonl", bank[:pilot])
        rc, out, err = run("draw", "--bank", b, "--pilot", p, "--out-dir", str(self.d / sub), "--n-sft", str(n_sft),
                           "--n-pair", str(n_pair), "--n-withheld", str(n_wh))
        self.assertEqual(rc, 0, err)
        r = lambda n: [json.loads(l) for l in (self.d / sub / n).read_text().splitlines()]
        return bank, r("sft_questions.jsonl"), r("pair_questions.jsonl"), r("withheld_questions.jsonl"), r("terms_questions.jsonl")

    def test_sizes_disjoint_pilot_excluded_and_stratified(self):
        bank, sft, pair, wh, terms = self.draw()
        self.assertEqual((len(sft), len(pair), len(wh), len(terms)), (110, 55, 5, 165))
        ids = [r["id"] for r in sft + pair]
        self.assertEqual(len(set(ids)), 165)
        self.assertFalse(set(ids) & {r["id"] for r in bank[:5]})
        shares = Counter(r["type"] for r in bank)
        for rows, n in ((sft, 110), (pair, 55)):
            got = Counter(r["type"] for r in rows)
            for t, c in shares.items():
                self.assertLessEqual(abs(got[t] - n * c / len(bank)), 1.01, (t, got[t]))
        self.assertTrue(all(r["seed_chunk_id"] and r["treatment"] == "normal" for r in wh))
        self.assertEqual([r["id"] for r in wh], [r["id"] for r in pair if r["seed_chunk_id"] and r["treatment"] == "normal"][:5])
        self.assertEqual(set(r["id"] for r in wh) - {r["id"] for r in pair}, set())

    def test_seeded_and_never_redrawn(self):
        _, sft1, pair1, _, _ = self.draw(sub="a")
        _, sft2, pair2, _, _ = self.draw(sub="b")
        self.assertEqual((sft1, pair1), (sft2, pair2))
        rc, out, _ = run("draw", "--bank", str(self.d / "bank.jsonl"), "--pilot", str(self.d / "pilot.jsonl"), "--out-dir",
                         str(self.d / "a"), "--n-sft", "3")
        self.assertEqual(rc, 0)
        self.assertIn("not redrawn", out)
        self.assertEqual(len((self.d / "a" / "sft_questions.jsonl").read_text().splitlines()), 110)
        # a changed output or bank is refused
        (self.d / "a" / "sft_questions.jsonl").write_text("{}\n")
        rc, _, err = run("draw", "--bank", str(self.d / "bank.jsonl"), "--pilot", str(self.d / "pilot.jsonl"), "--out-dir",
                         str(self.d / "a"))
        self.assertEqual(rc, 2)

    def test_the_seeds_are_the_briefs(self):
        self.assertEqual((L.SEED_SFT, L.SEED_PAIR, L.N_SFT, L.N_PAIR, L.N_WITHHELD, L.N_PERTURB), (117, 118, 470, 215, 15, 60))

    def test_allocation_caps_by_what_is_available(self):
        k = L.allocate(10, {"a": 50, "b": 50}, {"a": 2, "b": 100})
        self.assertEqual(k, {"a": 2, "b": 8})
        with self.assertRaises(SystemExit):
            L.allocate(10, {"a": 1}, {"a": 3})

    def test_a_draw_larger_than_the_pool_is_refused(self):
        b = self.write("bank.jsonl", bank_rows(50))
        p = self.write("pilot.jsonl", bank_rows(50)[:2])
        with self.assertRaises(SystemExit):
            run("draw", "--bank", b, "--pilot", p, "--out-dir", str(self.d / "x"), "--n-sft", "40", "--n-pair", "40")


class StartAt(unittest.TestCase):
    def test_future_today_just_passed_and_long_passed(self):
        d = lambda h, m: dt.datetime(2026, 11, 30, h, m, tzinfo=TZ)
        self.assertEqual(L.start_target(d(20, 30), "22:00"), (d(22, 0), False))
        self.assertEqual(L.start_target(d(22, 10), "22:00"), (d(22, 0), True))             # passed by 10 min: start now
        # a rerun in the same night, after midnight, with the same command starts at once (not 19 hours later)
        self.assertEqual(L.start_target(d(3, 0), "22:00"), (d(22, 0) - dt.timedelta(days=1), True))
        self.assertEqual(L.start_target(d(7, 59), "22:00"), (d(22, 0) - dt.timedelta(days=1), True))
        # ten hours or more after the start time it is the next evening
        self.assertEqual(L.start_target(d(8, 1), "22:00"), (d(22, 0), False))
        t, now_ = L.start_target(d(3, 59) + dt.timedelta(hours=7), "22:00")               # 10:59
        self.assertEqual((t, now_), (d(22, 0), False))
        t, now_ = L.start_target(d(23, 0), "13:00")                                          # exactly 10 h ago: now
        self.assertTrue(now_)
        t, now_ = L.start_target(d(23, 1), "13:00")
        self.assertEqual((t, now_), (d(13, 0) + dt.timedelta(days=1), False))

    def test_waits_with_a_line_every_ten_minutes(self):
        rc, out, _ = run("start-at", "--at", "22:00", "--fake-now", "2026-11-30T20:25:00+01:00", "--no-sleep")
        self.assertEqual(rc, 0)
        lines = [l for l in out.splitlines() if "min left" in l]
        self.assertEqual([l.split(":")[-1].strip() for l in lines][:3], ["95 min left", "85 min left", "75 min left"])
        self.assertEqual(len(lines), 10)
        self.assertIn("22:00 reached", out)

    def test_started_at_once_when_it_just_passed(self):
        rc, out, _ = run("start-at", "--at", "22:00", "--fake-now", "2026-11-30T22:10:00+01:00", "--no-sleep")
        self.assertEqual(rc, 0)
        self.assertIn("starting now", out)
        self.assertNotIn("min left", out)

    def test_a_rerun_after_midnight_does_not_wait_19_hours(self):
        rc, out, _ = run("start-at", "--at", "22:00", "--fake-now", "2026-12-01T03:00:00+01:00", "--no-sleep")
        self.assertEqual(rc, 0)
        self.assertIn("starting now", out)
        self.assertNotIn("min left", out)

    def test_window_wait_before_the_load_and_the_first_request(self):
        rc, out, _ = run("window-wait", "--fake-now", "2026-11-30T22:58:00+01:00", "--no-sleep")
        self.assertEqual(rc, 0)
        self.assertIn("window 23:00-23:05 Europe/Berlin: waiting until 23:07 before DeepSeek is loaded", out)
        self.assertIn("clock=2026-11-30T23:07:00+01:00", out)
        rc, out, _ = run("window-wait", "--fake-now", "2026-11-30T22:49:00+01:00", "--no-sleep")      # 22:49 + 600 s = 22:59
        self.assertEqual(out.strip(), "clock=2026-11-30T22:49:00+01:00")
        rc, out, _ = run("window-wait", "--fake-now", "2026-12-01T06:40:00+01:00", "--no-sleep")      # the morning windows chain
        self.assertIn("clock=2026-12-01T07:17:00+01:00", out)

    def test_a_fake_time_without_no_sleep_is_refused(self):
        self.assertEqual(run("start-at", "--at", "22:00", "--fake-now", "2026-11-30T20:25:00+01:00")[0], 2)

    def test_cutoff_check(self):
        self.assertEqual(run("cutoff-check", "--fake-now", "2026-12-01T07:54:59+01:00")[0], 0)
        rc, out, _ = run("cutoff-check", "--fake-now", "2026-12-01T07:55:00+01:00")
        self.assertEqual(rc, 5)
        self.assertIn("past the cutoff 07:55", out)
        self.assertEqual(run("cutoff-check", "--fake-now", "2026-11-30T23:30:00+01:00")[0], 0)
        self.assertEqual(run("cutoff-check", "--fake-now", "2026-12-01T08:10:00+01:00")[0], 5)
        self.assertEqual(run("cutoff-check", "--fake-now", "2026-11-30T22:00:00+01:00")[0], 0)

    def test_b189_cutoff_check_night_start(self):
        # the Owner opened night 2 early (B189): --night-start moves the night's start; the default stays 22:00
        rc, out, _ = run("cutoff-check", "--night-start", "20:30", "--fake-now", "2026-11-30T20:45:00+01:00")
        self.assertEqual(rc, 0)
        self.assertIn("inside the night (20:30 to 07:55)", out)
        rc, out, _ = run("cutoff-check", "--night-start", "20:30", "--fake-now", "2026-11-30T20:15:00+01:00")
        self.assertEqual(rc, 5)
        self.assertIn("new requests run from 20:30 to 07:55", out)
        self.assertEqual(run("cutoff-check", "--night-start", "20:30", "--fake-now", "2026-12-01T07:55:00+01:00")[0], 5)
        self.assertEqual(run("cutoff-check", "--night-start", "20:30", "--fake-now", "2026-12-01T07:54:59+01:00")[0], 0)
        rc, out, _ = run("cutoff-check", "--fake-now", "2026-11-30T21:59:00+01:00")       # the default still blocks at 21:59
        self.assertEqual(rc, 5)
        self.assertIn("new requests run from 22:00 to 07:55", out)
        rc, out, _ = run("cutoff-check", "--fake-now", "2026-11-30T22:00:00+01:00")
        self.assertEqual(rc, 0)
        self.assertIn("inside the night (22:00 to 07:55)", out)
        for bad in ("25:00", "7:5", "07:00", "07:55"):                                      # not HH:MM, or not after 07:55
            self.assertEqual(run("cutoff-check", "--night-start", bad, "--fake-now", "2026-11-30T20:45:00+01:00")[0], 2, bad)


class Server(Base):
    def setup_stub(self, loaded="", busy=0, foreign=False, free=480.0, swap=0.2, last_access_offset=-5, gib=None, vms=None):
        st, mem = self.d / "status.json", self.d / "mem.json"
        rc, _, _ = run("stub-status", "init", "--file", str(st), "--loaded", loaded, "--busy", str(busy),
                       "--last-access-offset", str(last_access_offset), *(["--foreign-active"] if foreign else []))
        self.assertEqual(rc, 0)
        mem.write_text(json.dumps({"free_gib": free, "swap_gb": swap}))
        room = self.d / "room.json"
        room.write_text(json.dumps({"memsize_gib": 512, "ds_gib": 300, "vms_gib": vms or {},
                                    "model_gib": {m: 40 for m in loaded.split(",") if m and not m.startswith("DeepSeek")} if gib is None else gib}))
        return ["--stub-status", str(st), "--stub-mem", str(mem), "--stub-room", str(room), "--no-sleep"]

    def check(self, purpose="teacher", need=415, extra=(), **kw):
        opts = self.setup_stub(**kw)
        return run("server-check", "--purpose", purpose, "--need-free-gib", str(need), "--model", "DS", "--marker",
                   str(self.d / "marker"), *opts, *extra)

    def test_idle_with_enough_memory_goes(self):
        rc, out, _ = self.check()
        self.assertEqual(rc, 0)
        self.assertIn("go (teacher)", out)

    def test_busy_for_a_few_polls_then_idle_goes_on(self):
        rc, out, _ = self.check(busy=3)
        self.assertEqual(rc, 0)
        self.assertEqual(out.count("waiting (poll"), 3)

    def test_another_client_staying_active_is_a_refusal(self):
        rc, _, err = self.check(foreign=True, extra=("--busy-polls", "4"))
        self.assertEqual(rc, 2)
        self.assertIn("another client is active", err)

    def test_low_memory_is_a_refusal_per_purpose(self):
        rc, _, err = self.check(free=300)
        self.assertEqual(rc, 2)
        self.assertIn("415 GiB needed", err)
        self.assertEqual(self.check(purpose="terms", need=200, free=300)[0], 0)
        self.assertEqual(self.check(purpose="terms", need=200, free=199.9)[0], 2)
        self.assertEqual(self.check(free=415.0)[0], 0)

    def test_swap_at_1_gb_is_a_refusal(self):
        self.assertEqual(self.check(swap=0.99)[0], 0)
        rc, _, err = self.check(swap=1.0)
        self.assertEqual(rc, 2)
        self.assertIn("swap", err)

    def test_foreign_models_are_left_alone_and_our_model_without_a_marker_is_refused(self):
        rc, out, err = self.check(loaded="Qwen-foreign")
        self.assertEqual(rc, 0, err)
        self.assertIn("1 other loaded model(s) left alone", out)
        rc, _, err = self.check(loaded="DS")
        self.assertEqual(rc, 2)
        self.assertIn("no marker of this chain", err)

    def test_our_loaded_copy_with_a_marker_resumes_without_the_memory_or_swap_need(self):
        (self.d / "marker").write_text("")
        rc, out, _ = self.check(loaded="DS", free=50, swap=3.0, last_access_offset=-5)
        self.assertEqual(rc, 0, out)
        self.assertIn("not needed: our copy is loaded", out)
        (self.d / "marker").unlink()
        self.assertEqual(self.check(loaded="", swap=3.0)[0], 2)               # swap is a before-loading rule

    def test_a_marker_older_than_the_models_last_access_is_another_clients_copy(self):
        import os
        (self.d / "marker").write_text("")
        os.utime(self.d / "marker", (1_700_000_000, 1_700_000_000))             # an old marker; the model was used after it
        rc, _, err = self.check(loaded="DS", last_access_offset=0)
        self.assertEqual(rc, 2)
        self.assertIn("another client used it", err)
        rc, _, err = run("unload", "--model", "DS", "--marker", str(self.d / "marker"), "--stub-status",
                         str(self.d / "status.json"), "--no-sleep")
        self.assertEqual(rc, 2)                                                  # never unloaded
        self.assertIn("DS", json.loads((self.d / "status.json").read_text())["loaded_models"])
        self.assertTrue((self.d / "marker").exists())

    def test_a_marker_without_any_last_access_cannot_be_checked(self):
        (self.d / "marker").write_text("")
        opts = self.setup_stub(loaded="DS")
        d = json.loads((self.d / "status.json").read_text())
        d["model_last_access"] = {}
        (self.d / "status.json").write_text(json.dumps(d))
        rc, _, err = run("server-check", "--purpose", "teacher", "--need-free-gib", "1", "--model", "DS", "--marker",
                         str(self.d / "marker"), *opts)
        self.assertEqual(rc, 2)
        self.assertIn("cannot be checked", err)

    def test_a_leftover_marker_of_a_model_that_is_gone_is_removed(self):
        (self.d / "marker").write_text("")
        rc, out, _ = self.check(loaded="")
        self.assertEqual(rc, 0)
        self.assertFalse((self.d / "marker").exists())
        self.assertIn("leftover marker", out)

    def test_unreadable_status_or_memory_fails_closed(self):
        opts = self.setup_stub()
        (self.d / "status.json").write_text("not json")
        rc, _, err = run("server-check", "--purpose", "terms", "--need-free-gib", "1", *opts)
        self.assertEqual(rc, 2)
        self.assertIn("fails closed", err)
        opts = self.setup_stub()
        (self.d / "mem.json").write_text("{}")
        rc, _, err = run("server-check", "--purpose", "terms", "--need-free-gib", "1", *opts)
        self.assertEqual(rc, 2)

    def test_unload_only_ours_with_the_marker(self):
        opts = self.setup_stub(loaded="DS,Qwen-foreign", last_access_offset=-5)
        rc, _, err = run("unload", "--model", "DS", "--marker", str(self.d / "marker"), *opts)
        self.assertEqual(rc, 2)                                                   # no marker: not ours, not touched
        self.assertIn("DS", json.loads((self.d / "status.json").read_text())["loaded_models"])
        (self.d / "marker").write_text("")
        rc, out, _ = run("unload", "--model", "DS", "--marker", str(self.d / "marker"), *opts)
        self.assertEqual(rc, 0)
        self.assertEqual(json.loads((self.d / "status.json").read_text())["loaded_models"], ["Qwen-foreign"])
        self.assertFalse((self.d / "marker").exists())

    def test_unload_waits_for_idle_and_refuses_while_another_client_is_active(self):
        opts = self.setup_stub(loaded="DS", foreign=True, last_access_offset=-5)
        (self.d / "marker").write_text("")
        rc, _, err = run("unload", "--model", "DS", "--marker", str(self.d / "marker"), "--idle-polls", "3", *opts)
        self.assertEqual(rc, 2)
        self.assertTrue((self.d / "marker").exists())
        self.assertIn("DS", json.loads((self.d / "status.json").read_text())["loaded_models"])

    def test_memory_arithmetic_is_the_free_percentage_times_the_total(self):
        from unittest import mock
        outs = {"memory_pressure": "System-wide memory free percentage: 88%\n", "-n hw.memsize": "549755813888\n",
                "-n vm.swapusage": "total = 1024.00M  used = 171.62M  free = 852.38M  (encrypted)\n"}

        def fake_run(cmd, **kw):
            key = cmd[0] if cmd[0] == "memory_pressure" else " ".join(cmd[1:])
            return mock.Mock(stdout=outs[key])
        a = mock.Mock(stub_mem=None)
        with mock.patch.object(L.subprocess, "run", fake_run):
            free, swap = L.machine_memory(a)
        self.assertAlmostEqual(free, 0.88 * 512, places=3)
        self.assertAlmostEqual(swap, 171.62 / 1024, places=4)


class B124fServer(Server):
    # B124l: room = the memory_pressure free figure - the foreign models' sizes (the VMs and Docker are information only)
    def test_h1_fits_when_the_computed_room_is_enough(self):
        rc, out, err = self.check(loaded="Qwen-foreign", gib={"Qwen-foreign": 65}, vms={"vm1": 7}, free=480.0)
        self.assertEqual(rc, 0, err)
        self.assertIn("[room] memory_pressure free 480.0 GiB - loaded foreign models: Qwen-foreign 65.0 GiB (stub) = room 415.0 GiB (need 415 GiB)", out)
        self.assertIn("for information, not subtracted: physical 512.0 GiB, running VMs as configured: vm1 7.0 GiB, Docker MemTotal: 0.0 GiB", out)

    def test_h1_does_not_fit_with_the_b137_case_even_when_memory_pressure_reads_451_free(self):
        rc, out, err = self.check(loaded="GLM-5.3-Flash-oQ8e-mtp", free=451.0, gib={"GLM-5.3-Flash-oQ8e-mtp": 289})
        self.assertEqual(rc, 2)
        self.assertIn("the computed room is 162.0 GiB, 415 GiB are needed", err)
        rc, out, err = self.check(loaded="GLM-5.3-Flash-oQ8e-mtp", free=451.0, purpose="terms", need=200, gib={"GLM-5.3-Flash-oQ8e-mtp": 289})
        self.assertEqual(rc, 2)                                       # 162 < 200
        rc, out, err = self.check(loaded="Qwen-foreign", free=451.0, purpose="terms", need=200, gib={"Qwen-foreign": 198})
        self.assertEqual(rc, 0, err)                                  # 253 >= 200

    def test_h1_the_vms_and_docker_are_not_subtracted(self):
        rc, out, err = self.check(loaded="Qwen-foreign", gib={"Qwen-foreign": 40}, vms={"vm1": 36, "vm2": 4}, free=480.0)
        self.assertEqual(rc, 0, err)                                  # 480 - 40 = 440, whatever the VMs are configured to
        self.assertIn("running VMs as configured: vm1 36.0 GiB, vm2 4.0 GiB", out)
        self.assertIn("= room 440.0 GiB", out)

    def test_h1_an_unknown_size_is_a_refusal(self):
        rc, out, err = self.check(loaded="Qwen-foreign", gib={})
        self.assertEqual(rc, 2)
        self.assertIn("the room cannot be computed", err)

    def test_h1_the_weight_files_on_disk_are_the_fallback_size(self):
        d = self.d / "models" / "mlx-community" / "Qwen-foreign"
        d.mkdir(parents=True)
        (d / "model.safetensors").write_bytes(b"x" * 1000)
        (d / "config.json").write_bytes(b"y" * 5000)
        g = L.disk_gib("Qwen-foreign", self.d / "models")
        self.assertAlmostEqual(g * 2 ** 30, 1000, places=3)
        self.assertIsNone(L.disk_gib("Other", self.d / "models"))
        self.assertIsNone(L.disk_gib("Qwen-foreign", self.d / "nowhere"))

    def test_h1_a_size_in_the_admin_list_is_taken_in_bytes_and_a_bare_number_is_not_guessed(self):
        self.assertAlmostEqual(L._reported_gib({"actual_size": 0, "estimated_size": 2 ** 31}), 2.0)
        self.assertAlmostEqual(L._reported_gib({"actual_size": 3 * 2 ** 30, "estimated_size": 2 ** 31}), 3.0)
        self.assertIsNone(L._reported_gib({"size": 40}))
        self.assertIsNone(L._reported_gib({"estimated_size": 0, "actual_size": 0}))

    def test_f1_foreign_check_ignores_deepseek_ids_and_applies_the_room_to_the_rest(self):
        opts = self.setup_stub(loaded="DeepSeek-V4.1-Flash-x,DeepSeek-V4.1-Flash-y")
        rc, out, _ = run("foreign-check", *opts)
        self.assertEqual(rc, 0, out)
        opts = self.setup_stub(loaded="DeepSeek-V4.1-Flash-x,Qwen-foreign")
        rc, out, err = run("foreign-check", "--need-free-gib", "415", *opts)
        self.assertEqual(rc, 0, err)                                  # the foreign DeepSeek is W84's, not counted here
        opts = self.setup_stub(loaded="Qwen-foreign", gib={"Qwen-foreign": 150})
        rc, out, err = run("foreign-check", "--need-free-gib", "415", *opts)
        self.assertEqual(rc, 2)
        self.assertIn("Qwen-foreign", err)

    def test_f1_with_our_model_loaded_the_need_is_zero(self):
        opts = self.setup_stub(loaded="DeepSeek-V4.1-Flash-own,Qwen-foreign", gib={"Qwen-foreign": 150})
        rc, out, err = run("foreign-check", "--need-free-gib", "415", "--own-model", "DeepSeek-V4.1-Flash-own", *opts)
        self.assertEqual(rc, 0, err)                                  # 512 - 300 - 150 = 62 >= 0

    def test_f6_the_w84_wait_prints_a_line_per_30_s_poll(self):
        opts = self.setup_stub(loaded="DS", last_access_offset=0)
        d = json.loads((self.d / "status.json").read_text())
        d["w84_busy_at"], d["w84_busy_every"] = [], 0
        (self.d / "status.json").write_text(json.dumps(d))
        rc, out, _ = run("w84-foreign", "--prefix", "DS", "--own-model", "DS-own", "--marker", str(self.d / "marker"), *opts)
        self.assertEqual(rc, 0)
        lines = [l for l in out.splitlines() if l.startswith("[W84] poll ")]
        self.assertEqual(len(lines), 20)                         # polls 0 to 19, each 30 s apart: one at least per minute
        self.assertIn("idle for 570 s of 600 s", lines[-1])


class B124hServer(Server):
    def fc(self, loaded="", *extra, down=0, leave=0, gib=None):
        opts = self.setup_stub(loaded=loaded, gib=gib)
        st = self.d / "status.json"
        d = json.loads(st.read_text())
        d["down_polls_left"] = down
        if leave:
            d["leave_after"] = {m: leave for m in loaded.split(",") if m}
        st.write_text(json.dumps(d))
        return run("foreign-check", "--need-free-gib", "415", *opts, *extra)

    def test_h1_default_is_the_refusal_for_a_model_that_does_not_fit(self):
        rc, out, err = self.fc("Qwen-foreign", leave=2, gib={"Qwen-foreign": 150})
        self.assertEqual(rc, 2)
        self.assertNotIn("FOREIGN-WAIT", out)

    def test_h1_a_model_that_fits_needs_no_wait(self):
        rc, out, err = self.fc("Qwen-foreign", "--foreign-wait-min", "10")
        self.assertEqual(rc, 0, err)
        self.assertNotIn("FOREIGN-WAIT", out)

    def test_h1_a_bounded_wait_goes_on_when_the_model_leaves_and_unloads_nothing(self):
        rc, out, err = self.fc("Qwen-foreign", "--foreign-wait-min", "10", leave=4, gib={"Qwen-foreign": 150})
        self.assertEqual(rc, 0, err)
        self.assertIn("FOREIGN-WAIT-START Qwen-foreign", out)
        lines = [l for l in out.splitlines() if l.startswith("[foreign-wait]")]
        self.assertGreaterEqual(len(lines), 3)                            # a line per minute, with the name and the minutes
        self.assertIn("Qwen-foreign is still loaded by another client: 1 min of 10 waited", lines[0])
        self.assertIn("is gone", lines[-1])
        self.assertIn("FOREIGN-WAIT-END fits now after", out)

    def test_h1_a_model_that_stays_ends_with_exit_2_after_n_minutes(self):
        rc, out, err = self.fc("Qwen-foreign", "--foreign-wait-min", "3", gib={"Qwen-foreign": 150})
        self.assertEqual(rc, 2)
        self.assertEqual(len([l for l in out.splitlines() if l.startswith("[foreign-wait]")]), 3)
        self.assertIn("FOREIGN-WAIT-END still does not fit after 3 min", out)
        self.assertIn("Qwen-foreign", json.loads((self.d / "status.json").read_text())["loaded_models"])   # not unloaded

    def test_h1_an_unknown_size_is_refused_at_once_even_with_a_wait(self):
        rc, out, err = self.fc("Qwen-foreign", "--foreign-wait-min", "5", gib={})
        self.assertEqual(rc, 2)
        self.assertNotIn("FOREIGN-WAIT", out)

    def test_h3_a_server_that_does_not_answer_is_waited_for(self):
        rc, out, err = self.fc("", down=3)
        self.assertEqual(rc, 0, err)
        self.assertEqual(len([l for l in out.splitlines() if "the server does not answer" in l]), 3)
        self.assertIn("minute 3 of 10", out)

    def test_h3_a_server_that_never_answers_is_refused_after_10_minutes(self):
        rc, out, err = self.fc("", down=50)
        self.assertEqual(rc, 2)
        self.assertEqual(len([l for l in out.splitlines() if "the server does not answer" in l]), 10)
        self.assertIn("10 minutes without an answer", err)


class B124jCap(Server):
    """B124j: oMLX evicts the least recently used idle model, of any client, once the loaded sizes plus the new model pass
    the soft target of its model-memory cap (read from oMLX 0.8.4, engine_pool.py get_engine). So a foreign model that would
    make it evict is 'does not fit'."""

    def room(self, foreign_gib, cap=432.3, mmap=302.4, res=422.5):
        opts = self.setup_stub(loaded="Qwen-foreign", gib={"Qwen-foreign": foreign_gib}, free=520.0)
        r = self.d / "room.json"
        d = json.loads(r.read_text())
        d.update({"cap_gib": cap, "ds_mmap_gib": mmap, "ds_gib": res})
        r.write_text(json.dumps(d))
        return opts

    def test_a_small_foreign_model_beside_deepseek_in_mmap_mode_fits_the_cap(self):
        opts = self.room(15.7)
        rc, out, err = run("server-check", "--purpose", "teacher", "--need-free-gib", "415", "--model", "DS", "--marker",
                           str(self.d / "marker"), *opts)
        self.assertEqual(rc, 0, err)
        self.assertIn("[cap] oMLX evicts idle models above 367.5 GiB (cap 432.3 GiB x 0.85): foreign 15.7 GiB + DeepSeek 302.4 GiB (mmap) = 318.1 GiB", out)
        self.assertIn("note: with DeepSeek resident (422.5 GiB) it would be 438.2 GiB", out)     # information only

    def test_a_foreign_model_that_would_make_omlx_evict_is_does_not_fit_even_when_the_room_is_enough(self):
        opts = self.room(70)                                  # room 520 - 70 = 450 >= 415, but 70 + 302.4 = 372.4 > 367.4
        rc, out, err = run("server-check", "--purpose", "teacher", "--need-free-gib", "415", "--model", "DS", "--marker",
                           str(self.d / "marker"), *opts)
        self.assertEqual(rc, 2)
        self.assertIn("oMLX would evict an idle model of another client", err)
        self.assertIn("372.4 GiB", err)

    def test_the_foreign_wait_applies_to_the_cap_case_and_nothing_is_unloaded(self):
        opts = self.room(70)
        st = self.d / "status.json"
        d = json.loads(st.read_text())
        d["leave_after"] = {"Qwen-foreign": 3}
        st.write_text(json.dumps(d))
        rc, out, err = run("foreign-check", "--need-free-gib", "415", "--own-model", "DS", "--foreign-wait-min", "10", *opts)
        self.assertEqual(rc, 0, err)
        self.assertIn("FOREIGN-WAIT-START Qwen-foreign", out)
        self.assertIn("FOREIGN-WAIT-END fits now", out)

    def test_no_gate_when_our_copy_is_already_loaded_or_oMLX_reports_no_cap(self):
        opts = self.room(70)
        rc, out, err = run("foreign-check", "--need-free-gib", "415", "--own-model", "DeepSeek-V4.1-Flash-own", *opts)
        self.assertEqual(rc, 2)                                # ours is not loaded: 70 + 302.4 would make oMLX evict
        opts = self.setup_stub(loaded="DeepSeek-V4.1-Flash-own,Qwen-foreign", gib={"Qwen-foreign": 70})
        rc, out, err = run("foreign-check", "--need-free-gib", "415", "--own-model", "DeepSeek-V4.1-Flash-own", *opts)
        self.assertEqual(rc, 0, err)                           # ours is loaded already: need 0, no cap gate
        self.assertNotIn("[cap]", out)


class B124kDocker(Server):
    def args(self, **room):
        opts = self.setup_stub(loaded="Qwen-foreign", gib={"Qwen-foreign": 40})
        r = self.d / "room.json"
        d = json.loads(r.read_text())
        d.update(room)
        r.write_text(json.dumps(d))
        return opts

    def test_docker_memory_is_logged_and_not_subtracted(self):
        opts = self.args(docker_gib=125.6)
        rc, out, err = run("foreign-check", "--need-free-gib", "415", *opts)
        self.assertEqual(rc, 0, err)                                # 480 - 40 = 440, Docker's limit is not subtracted
        self.assertIn("Docker MemTotal: 125.6 GiB", out)
        self.assertIn("= room 440.0 GiB", out)

    def test_docker_not_running_is_logged_as_0(self):
        opts = self.args(docker="down")
        rc, out, err = run("foreign-check", "--need-free-gib", "415", *opts)
        self.assertEqual(rc, 0, err)
        self.assertIn("Docker MemTotal: 0.0 GiB (Docker is not running: counted as 0)", out)

    def test_a_docker_failure_is_information_only(self):
        opts = self.args(docker="fail")
        rc, out, err = run("foreign-check", "--need-free-gib", "415", *opts)
        self.assertEqual(rc, 0, err)
        self.assertIn("Docker MemTotal: unknown", out)

    def test_the_docker_command_output_is_parsed_and_its_failures_are_told_apart(self):
        import argparse
        from unittest import mock
        a = argparse.Namespace(stub_room=None)

        def fake(rc, out="", err=""):
            return mock.patch.object(L.subprocess, "run", return_value=mock.Mock(returncode=rc, stdout=out, stderr=err))
        with fake(0, "8589934592\n"):
            self.assertEqual(L.docker_vm_gib(a), (8.0, ""))
        with fake(1, "", "Cannot connect to the Docker daemon at unix:///x. Is the docker daemon running?"):
            self.assertEqual(L.docker_vm_gib(a)[0], 0.0)
        with fake(1, "", "permission denied while trying to connect"):
            with self.assertRaises(L.Unreadable):
                L.docker_vm_gib(a)
        with fake(0, "not a number"):
            with self.assertRaises(L.Unreadable):
                L.docker_vm_gib(a)
        with mock.patch.object(L.subprocess, "run", side_effect=FileNotFoundError()):
            with self.assertRaises(L.Unreadable):
                L.docker_vm_gib(a)


class B124lFourCases(Server):
    """B124l, the four cases with numbers (the free figure is today's memory_pressure reading, 461 GiB)."""
    TODAY = 461.0

    def room_of(self, loaded, gib, need=415.0, own=None):
        import argparse
        opts = self.setup_stub(loaded=loaded, gib=gib, free=self.TODAY)
        a = argparse.Namespace(url=None, stub_status=opts[1], stub_mem=opts[3], stub_room=opts[5], models_dir=None, no_sleep=True)
        st = L.read_status(a)
        return L.check_room(a, st, need, (), own)

    def test_1_an_empty_server_with_todays_reading(self):
        v, rep = self.room_of("", {})
        self.assertEqual((v, round(rep["room"], 1)), ("fits", 461.0))

    def test_2_a_foreign_qwen_of_16_6_gib(self):
        v, rep = self.room_of("Qwen3.8-27B-MLX-oQ4e-mtp", {"Qwen3.8-27B-MLX-oQ4e-mtp": 16.6}, own="DeepSeek-V4.1-Flash-own")
        self.assertEqual((v, round(rep["room"], 1)), ("fits", 444.4))

    def test_3_a_foreign_289_gb_deepseek_goes_by_w84_and_the_room_rule_is_not_used(self):
        opts = self.setup_stub(loaded="DeepSeek-V4.1-Flash-foreign", free=self.TODAY)
        rc, out, err = run("foreign-check", "--need-free-gib", "415", "--own-model", "DeepSeek-V4.1-Flash-own", *opts)
        self.assertEqual(rc, 0, err)
        self.assertNotIn("[room]", out)                              # no room computed, no refusal: W84 decides
        rc, out, err = run("w84-foreign", "--own-model", "DeepSeek-V4.1-Flash-own", "--marker", str(self.d / "marker"), *opts)
        self.assertEqual(rc, 0, err)
        self.assertIn("W84-UNLOADED DeepSeek-V4.1-Flash-foreign", out)   # after the 10 idle minutes of the W84 path

    def test_4_a_foreign_198_gib_model(self):
        v, rep = self.room_of("Qwen3.8-Flash-Next-MLX-oQ8-MTP", {"Qwen3.8-Flash-Next-MLX-oQ8-MTP": 198.0},
                              own="DeepSeek-V4.1-Flash-own")
        self.assertEqual((v, round(rep["room"], 1)), ("short", 263.0))
        v, rep = self.room_of("Qwen3.8-Flash-Next-MLX-oQ8-MTP", {"Qwen3.8-Flash-Next-MLX-oQ8-MTP": 198.0}, need=200.0)
        self.assertEqual((v, round(rep["room"], 1)), ("fits", 263.0))   # the 200 GiB terms job


class W84(Server):
    """The W84 wait on a fake clock (--no-sleep): 10 idle minutes, a last access at least 10 minutes old, 30 minutes at most."""

    def w84(self, loaded="DS", offset=0, busy_at=-1, every=0, own="DS-own", marker=None, extra=()):
        opts = self.setup_stub(loaded=loaded, last_access_offset=offset)
        d = json.loads((self.d / "status.json").read_text())
        d["w84_busy_at"], d["w84_busy_every"] = ([busy_at] if busy_at >= 0 else []), every
        (self.d / "status.json").write_text(json.dumps(d))
        return run("w84-foreign", "--prefix", "DS", "--own-model", own, "--marker", marker or str(self.d / "marker"), *opts, *extra)

    def loaded(self):
        return json.loads((self.d / "status.json").read_text())["loaded_models"]

    def test_idle_for_ten_minutes_is_unloaded_with_the_evidence(self):
        rc, out, _ = self.w84()
        self.assertEqual(rc, 0)
        self.assertRegex(out, r"W84-UNLOADED DS \| idle 6\d\d s: no active and no waiting request on 21 polls 30 s apart; last access DS 6\d\d s ago")
        self.assertEqual(self.loaded(), [])

    def test_a_recent_last_access_must_age_to_ten_minutes_first(self):
        rc, out, _ = self.w84(offset=-540)                       # last used 9 minutes ago: one more minute
        self.assertEqual(rc, 0)
        self.assertEqual(self.loaded(), [])
        rc, _, err = self.w84(offset=1500)                        # last access in the future by 25 min: older than 10 min only after 35
        self.assertEqual(rc, 2)
        self.assertEqual(self.loaded(), ["DS"])

    def test_a_request_restarts_the_wait_and_a_busy_copy_ends_with_exit_2_at_30_minutes(self):
        rc, out, _ = self.w84(busy_at=3)
        self.assertEqual(rc, 0)
        self.assertIn("poll 3: a request is active or waiting: the idle wait starts again", out)
        rc, out, err = self.w84(every=10)
        self.assertEqual(rc, 2)
        self.assertIn("within 30 minutes (W84)", err)
        self.assertEqual(self.loaded(), ["DS"])

    def test_our_own_copy_with_a_valid_marker_and_other_models_are_never_touched(self):
        (self.d / "marker").write_text("")
        rc, out, _ = self.w84(loaded="DS-own", offset=-5, own="DS-own")
        self.assertEqual((rc, self.loaded()), (0, ["DS-own"]))
        rc, out, _ = self.w84(loaded="Qwen-foreign")
        self.assertEqual((rc, self.loaded()), (0, ["Qwen-foreign"]))
        self.assertIn("no foreign DeepSeek", out)


class LiveStatus(Base):
    """read_status against the server's /api/status with httpx patched (no network): fields, and fail closed."""

    def status_with(self, response):
        from unittest import mock
        import argparse
        a = argparse.Namespace(stub_status=None, url="http://stub.invalid")
        with mock.patch.object(L, "live_base", lambda url=None: ("http://stub.invalid", {})), \
                mock.patch("httpx.get", response):
            return L.read_status(a)

    def test_fields_are_read(self):
        from unittest import mock
        r = mock.Mock()
        r.json.return_value = {"active_requests": 1, "waiting_requests": 2, "loaded_models": ["A"]}
        self.assertEqual(self.status_with(lambda *a, **k: r), {"active": 1, "waiting": 2, "loaded": ["A"], "last_access": {},
                                                                             "sizes": {}, "paths": {}, "mmap": {}, "mem_max": None, "mem_used": None})

    def test_a_missing_field_or_a_failure_is_unreadable_and_the_error_text_is_not_kept(self):
        from unittest import mock
        r = mock.Mock()
        r.json.return_value = {"waiting_requests": 0}
        with self.assertRaises(L.Unreadable):
            self.status_with(lambda *a, **k: r)

        def boom(*a, **k):
            raise OSError("connect to http://secret.example:1234 failed")
        with self.assertRaises(L.Unreadable) as cm:
            self.status_with(boom)
        self.assertNotIn("secret.example", str(cm.exception))


class PerturbSelect(Base):
    def pair_rows(self, n=100, pending=0.8):
        import m8_teacher as T
        from kafka_sre_rag import prompts as P
        rows = []
        for i in range(n):
            q = f"question {i}"
            user = P.INSTRUCTION + "\n\nsrc — Title\nText\n\nQuestion: " + q
            rows.append({"id": f"p{i:03d}", "question": q, "kept": "pending_read" if i % 5 else False,
                         "answer": "an answer", "messages": [{"role": "system", "content": P.SYSTEM_PROMPT},
                                                              {"role": "user", "content": user},
                                                              {"role": "assistant", "content": "an answer"}]})
        return rows

    def test_sixty_in_equal_shares_without_the_abstention_prompts_and_written_once(self):
        rows = self.pair_rows()
        pt = self.write("pair.jsonl", rows)
        wh = self.write("wh.jsonl", [{"id": f"p{i:03d}"} for i in range(1, 16)])
        rc, out, err = run("perturb-select", "--pair-teacher", pt, "--withheld", wh, "--out-dir", str(self.d / "pp"))
        self.assertEqual(rc, 0, err)
        got = [json.loads(l) for l in (self.d / "pp" / "perturb_input.jsonl").read_text().splitlines()]
        self.assertEqual(len(got), 60)
        self.assertEqual(Counter(r["defect_type"] for r in got), {"harmful": 20, "invented_identifier": 20, "unsupported": 20})
        pending = {r["id"] for r in rows if r["kept"] == "pending_read"}
        self.assertTrue({r["id"] for r in got} <= pending)
        self.assertFalse({r["id"] for r in got} & {f"p{i:03d}" for i in range(1, 16)})
        import m8_teacher as T
        T.load_perturb_items(self.d / "pp" / "perturb_input.jsonl")          # the teacher accepts the file
        first = (self.d / "pp" / "perturb_input.jsonl").read_text()
        rc, out, _ = run("perturb-select", "--pair-teacher", pt, "--withheld", wh, "--out-dir", str(self.d / "pp"))
        self.assertEqual(rc, 0)
        self.assertIn("not redrawn", out)
        self.assertEqual((self.d / "pp" / "perturb_input.jsonl").read_text(), first)
        L.write_jsonl(pt, rows[:50])                                           # a changed pair file is refused
        self.assertEqual(run("perturb-select", "--pair-teacher", pt, "--withheld", wh, "--out-dir", str(self.d / "pp"))[0], 2)

    def test_a_short_pool_takes_all_and_says_so(self):
        pt = self.write("pair.jsonl", self.pair_rows(20))
        wh = self.write("wh.jsonl", [])
        rc, out, _ = run("perturb-select", "--pair-teacher", pt, "--withheld", wh, "--out-dir", str(self.d / "pp"))
        self.assertEqual(rc, 0)
        self.assertIn("SHORT by", out)
        self.assertEqual(json.loads((self.d / "pp" / "PERTURB_PLAN.json").read_text())["shortfall"], 44)


class Replace(PerturbSelect):
    def setup_plan(self, n_pool=20, n=6, cap=None):
        rows = [r for r in self.pair_rows(n_pool, pending=1.0)]
        for r in rows:
            r["kept"] = "pending_read"
        pt = self.write("pair.jsonl", rows)
        wh = self.write("wh.jsonl", [])
        rc, out, err = run("perturb-select", "--pair-teacher", pt, "--withheld", wh, "--out-dir", str(self.d / "pp"), "--n", str(n))
        self.assertEqual(rc, 0, err)
        if cap:
            f = self.d / "pp" / "PERTURB_PLAN.json"
            d = json.loads(f.read_text())
            d["request_cap"] = cap
            f.write_text(json.dumps(d))
        return pt

    def results(self, fails, attempts=2):
        inp = [json.loads(l) for l in (self.d / "pp" / "perturb_input.jsonl").read_text().splitlines()]
        rows = [{"id": r["id"], "defect_type": r["defect_type"], "status": "failed" if r["id"] in fails else "ok",
                 "attempts": attempts if r["id"] in fails else 1} for r in inp if r["id"] not in getattr(self, "skip", ())]
        L.write_jsonl(self.d / "pp" / "perturb.jsonl", rows)
        return inp

    def test_each_failed_row_gets_the_next_spare_with_the_same_type_and_it_is_recorded(self):
        pt = self.setup_plan()
        inp = self.results(set())
        fails = {inp[0]["id"], inp[1]["id"]}
        self.results(fails)
        plan0 = json.loads((self.d / "pp" / "PERTURB_PLAN.json").read_text())
        rc, out, _ = run("perturb-replace", "--pair-teacher", pt, "--out-dir", str(self.d / "pp"))
        self.assertEqual(rc, 0)
        self.assertIn("added 2", out)
        plan = json.loads((self.d / "pp" / "PERTURB_PLAN.json").read_text())
        self.assertEqual([x["replacement"] for x in plan["replacements"]], plan0["spares"][:2])         # the seeded order
        self.assertEqual([x["defect_type"] for x in plan["replacements"]], [inp[0]["defect_type"], inp[1]["defect_type"]])
        new = [json.loads(l) for l in (self.d / "pp" / "perturb_input.jsonl").read_text().splitlines()]
        self.assertEqual(len(new), 8)
        self.assertEqual(new[6]["defect_type"], inp[0]["defect_type"])
        import m8_teacher as T
        T.load_perturb_items(self.d / "pp" / "perturb_input.jsonl")
        rc, out, _ = run("perturb-replace", "--pair-teacher", pt, "--out-dir", str(self.d / "pp"))     # nothing twice
        self.assertIn("added 0", out)

    def test_the_request_cap_and_the_spares_limit_the_replacements(self):
        pt = self.setup_plan(cap=8)
        inp = self.results(set())
        self.results({inp[0]["id"], inp[1]["id"], inp[2]["id"]})              # 3 failed with 2 requests each, 3 ok with 1: 9 used
        rc, out, _ = run("perturb-replace", "--pair-teacher", pt, "--out-dir", str(self.d / "pp"))
        self.assertIn("added 0", out)
        self.assertIn("cap of 8 requests leaves no room", out)
        pt = self.setup_plan(n_pool=7, n=6, cap=90) if False else pt
        plan = json.loads((self.d / "pp" / "PERTURB_PLAN.json").read_text())
        self.assertEqual(plan["replacements"], [])

    def test_no_spare_left_is_noted(self):
        pt = self.setup_plan(n_pool=6, n=6)
        inp = self.results(set())
        self.results({inp[0]["id"]})
        rc, out, _ = run("perturb-replace", "--pair-teacher", pt, "--out-dir", str(self.d / "pp"))
        self.assertIn("added 0", out)
        self.assertIn("no spare left", out)

    def test_exclude_rows_drops_ids_that_are_not_in_the_kept_file(self):
        L.write_jsonl(self.d / "r.jsonl", [{"messages": [1]}, {"messages": [2]}, {"messages": [3]}])
        L.write_jsonl(self.d / "r.ids.jsonl", [{"id": "a"}, {"id": "b", "withheld": {"applied": True}}, {"id": "c"}])
        L.write_jsonl(self.d / "kept.jsonl", [{"id": "a"}, {"id": "c"}])
        rc, out, _ = run("exclude-rows", "--rows", str(self.d / "r.jsonl"), "--kept", str(self.d / "kept.jsonl"),
                         "--out", str(self.d / "f.jsonl"))
        self.assertEqual(rc, 0)
        self.assertIn("1 excluded (b), 2 left", out)
        self.assertEqual([json.loads(l)["id"] for l in (self.d / "f.ids.jsonl").read_text().splitlines()], ["a", "c"])
        self.assertEqual(len((self.d / "f.jsonl").read_text().splitlines()), 2)


class Records(Base):
    def test_overlap_record_and_ledger_and_checks(self):
        log = self.d / "o.log"
        log.write_text("candidates: 3836; hits: 5; candidates with a hit: 3\n  B1                                 items   30  "
                       "candidates hit    0  -\n  tierA                              items  251  candidates hit    3  span8 3\n"
                       "--drop: wrote 3833 of 3836 candidates to x\n")
        rc, out, _ = run("overlap-record", "--log", str(log), "--out", str(self.d / "r.json"))
        self.assertEqual(rc, 0)
        rec = json.loads((self.d / "r.json").read_text())
        self.assertEqual((rec["candidates"], rec["kept"], rec["dropped"]), (3836, 3833, 3))
        self.assertEqual(rec["sets"]["tierA"], {"items": 251, "candidates_hit": 3, "checks": "span8 3"})
        rc, out, _ = run("ledger", "--file", str(self.d / "L.md"), "--what", "x", "--start", "2026-11-30T22:00:00+01:00",
                         "--end", "2026-12-01T00:30:00+01:00")
        self.assertIn("| 2026-11-30 | 22:00 | 00:30 | 2.50 | x | yes |", out)
        L.write_jsonl(self.d / "in.jsonl", [{"id": "a", "question": "q"}, {"id": "b", "question": "q"}])
        L.write_jsonl(self.d / "t.jsonl", [{"id": "a", "terms": "x"}])
        self.assertEqual(run("terms-check", "--input", str(self.d / "in.jsonl"), "--terms", str(self.d / "t.jsonl"))[0], 2)
        L.write_jsonl(self.d / "t.jsonl", [{"id": "a", "terms": "x"}, {"id": "b", "terms": "y"}])
        self.assertEqual(run("terms-check", "--input", str(self.d / "in.jsonl"), "--terms", str(self.d / "t.jsonl"))[0], 0)

    def terms_files(self, n=685, trunc=19, empty=0, missing=0):
        L.write_jsonl(self.d / "in.jsonl", [{"id": f"i{k}", "question": "q"} for k in range(n)])
        rows = [{"id": f"i{k}", "terms": "x" if k >= empty else "", "empty": k < empty, "truncated": k < trunc}
                for k in range(n - missing)]
        L.write_jsonl(self.d / "t.jsonl", rows)
        return ["--input", str(self.d / "in.jsonl"), "--terms", str(self.d / "t.jsonl"), "--record", str(self.d / "rec.json")]

    def test_terms_check_limits_and_the_truncated_ids(self):
        # tonight's case: 19 of 685 truncated (2.8 %) is accepted as served (limit 5 %), the ids are printed and recorded
        rc, out, _ = run("terms-check", *self.terms_files())
        self.assertEqual(rc, 0)
        self.assertIn("truncated 19 (2.8 %", out)
        self.assertIn("i0, i1,", out)
        rec = json.loads((self.d / "rec.json").read_text())
        self.assertEqual(len(rec["truncated_ids"]), 19)
        self.assertTrue(rec["ok"])
        n = 685
        self.assertEqual(run("terms-check", *self.terms_files(trunc=int(0.05 * n)))[0], 0)         # 34 of 685: at the limit
        self.assertEqual(run("terms-check", *self.terms_files(trunc=int(0.05 * n) + 1))[0], 2)      # 35: over
        self.assertEqual(run("terms-check", *self.terms_files(empty=int(0.02 * n)))[0], 0)         # 13: at 2 %
        self.assertEqual(run("terms-check", *self.terms_files(empty=int(0.02 * n) + 1))[0], 2)
        self.assertEqual(run("terms-check", *self.terms_files(missing=1))[0], 2)                   # no id may be missing
        self.assertEqual(run("terms-check", *self.terms_files(missing=1), "--max-missing", "1")[0], 0)
        self.assertEqual(run("terms-check", *self.terms_files(trunc=100), "--max-truncated", "0.2")[0], 0)   # an option
        self.assertEqual(run("terms-check", *self.terms_files(empty=14), "--max-empty", "0.03")[0], 0)

    def test_terms_complete_needs_every_id_and_the_done_marker_of_this_input(self):
        args = self.terms_files(n=20, trunc=1)[:4]
        self.assertEqual(run("terms-complete", *args)[0], 1)                                      # no done marker
        (self.d / "t.jsonl.done").write_text(json.dumps({"items": 20, "input_sha256": L.sha_file(self.d / "in.jsonl")}))
        self.assertEqual(run("terms-complete", *args)[0], 0)
        (self.d / "t.jsonl.done").write_text(json.dumps({"items": 20, "input_sha256": "0" * 64}))
        self.assertEqual(run("terms-complete", *args)[0], 1)                                      # another input
        (self.d / "t.jsonl.done").write_text(json.dumps({"items": 20, "input_sha256": L.sha_file(self.d / "in.jsonl")}))
        L.write_jsonl(self.d / "t.jsonl", [{"id": f"i{k}", "terms": "x"} for k in range(19)])
        self.assertEqual(run("terms-complete", *args)[0], 1)                                      # an id missing

    def test_times_use_the_pilots_32_seconds(self):
        t = L.stage_times(32.0)
        self.assertAlmostEqual(t["teacher_sft_s"], 470 * 32)
        self.assertAlmostEqual(t["teacher_pair_s"], 215 * 32)
        self.assertGreater(t["teacher_total_s"] / 3600, 6.5)

    def test_tree_hash_changes_when_a_file_changes(self):
        (self.d / "m").mkdir()
        (self.d / "m" / "a").write_text("1")
        h1 = run("tree-hash", "--dir", str(self.d / "m"))[1]
        self.assertEqual(h1, run("tree-hash", "--dir", str(self.d / "m"))[1])
        (self.d / "m" / "a").write_text("12")
        self.assertNotEqual(h1, run("tree-hash", "--dir", str(self.d / "m"))[1])


class B124aChain(Base):
    """B124a: rows-check counts the withheld rows that were left out (F15); the chain's recheck gets --bank (B119b)."""

    def log(self, **over):
        st = {"questions": 15, "written": 12, "dropped_open_eval": 0, "no_answer": 0, "no_terms": 0, "withheld_applied": 12,
              "withheld_no_effect": 0, "no_seed": 0, "withheld_skipped": 3, "withheld_skipped_ids": ["a", "b", "c"], **over}
        f = self.d / "rows.log"
        f.write_text("row 1: x\n" + json.dumps(st) + "\n")
        return str(f)

    def test_f15_left_out_withheld_rows_are_counted_and_reported(self):
        rc, out, err = run("rows-check", "--log", self.log(), "--expect", "15", "--record", str(self.d / "w.json"))
        self.assertEqual(rc, 0, out + err)
        self.assertIn("skipped (seed not in the pack) 3", out)
        self.assertIn("3 were left out for that reason", out)
        self.assertEqual(json.loads((self.d / "w.json").read_text())["skipped_seed_not_in_pack"], 3)
        rc, out, err = run("rows-check", "--log", self.log(withheld_skipped=2), "--expect", "15")   # 12 + 2 != 15
        self.assertEqual(rc, 2, out + err)
        self.assertIn("REFUSED", err)

    def test_b119b_the_pre_teacher_overlap_recheck_is_given_the_bank(self):
        text = (Path(__file__).resolve().parent.parent / "scripts" / "m8_night2.sh").read_text()
        lines = [l for l in text.splitlines() if "m8_overlap.py $D/terms_questions.jsonl" in l]
        self.assertEqual(len(lines), 1)
        self.assertIn("--bank $BANK", lines[0])


class B124iLiveShape(Base):
    """B124i: the shape of the real /api/status and /admin/api/models answers (checked read-only on 30 Nov 2026), values anonymised,
    no paths. The key names are the real ones."""
    STATUS = {"active_requests": 0, "waiting_requests": 0, "loaded_models": ["Model-A"], "model_memory_max": 464_000_000_000,
              "model_memory_max_formatted": "432.3GB", "model_memory_used": 17_000_000_000, "model_memory_used_formatted": "15.8GB",
              "models_loaded": 1, "models_discovered": 3, "default_model": "Model-A", "status": "ok", "version": "x", "uptime_seconds": 1.0}
    MODELS = {"models": [
        {"id": "Model-A", "model_path": "models/Model-A", "display_name": "Model-A", "loaded": True, "is_loading": False,
         "estimated_size": 16_857_268_416, "estimated_size_formatted": "15.7GB", "actual_size": 17_000_000_000,
         "actual_size_formatted": "15.8GB", "last_access": 1_700_000_000.0, "pinned": False, "engine_type": "x", "model_type": "llm"},
        {"id": "Model-B", "model_path": "models/Model-B", "display_name": "Model-B", "loaded": False, "is_loading": False,
         "estimated_size": 453_635_361_950, "estimated_size_formatted": "422.5GB", "actual_size": 0, "actual_size_formatted": None,
         "pinned": False, "engine_type": "x", "model_type": "llm"},
        {"id": "Helper", "model_path": "models/Helper", "display_name": "Helper", "loaded": True, "is_loading": False,
         "estimated_size": 0, "actual_size": 0, "actual_size_formatted": None, "pinned": False}]}

    class Resp:
        def __init__(self, d):
            self.d = d

        def raise_for_status(self):
            pass

        def json(self):
            return self.d

    def read(self):
        import argparse
        from unittest import mock
        import httpx

        def fake_get(url, **kw):
            return self.Resp(self.STATUS if url.endswith("/api/status") else self.MODELS)
        a = argparse.Namespace(url=None, stub_status=None, stub_room=None, models_dir=None)
        with mock.patch.object(L, "live_base", return_value=("http://anon", {})), mock.patch.object(httpx, "get", fake_get):
            return a, L.read_status(a)

    def test_status_and_admin_list_are_read_with_the_real_key_names(self):
        a, st = self.read()
        self.assertEqual(st["loaded"], ["Model-A"])
        self.assertAlmostEqual(st["sizes"]["Model-A"], 17_000_000_000 / 2 ** 30)          # actual_size once loaded
        self.assertAlmostEqual(st["sizes"]["Model-B"], 453_635_361_950 / 2 ** 30)          # estimated_size before
        self.assertNotIn("Helper", st["sizes"])                                           # a helper with no size
        self.assertEqual(st["paths"]["Model-A"], "models/Model-A")
        self.assertEqual((st["mem_max"], st["mem_used"]), (464_000_000_000, 17_000_000_000))
        self.assertEqual(L.model_gib(a, st, "Model-A")[1], "server")

    def test_the_room_line_shows_the_numbers_and_the_cap(self):
        a, st = self.read()
        rep = {"room": 400.0, "free": 416.0, "physical": 512.0, "models": {"Model-A": (15.8, "server")}, "vms": {"vm": 36.0},
               "docker": 0.0, "docker_note": "", "unknown": {}, "cap_gib": 432.3, "cap_used_gib": 15.8}
        line = L.room_line(rep, 415)
        self.assertIn("Model-A 15.8 GiB (server)", line)
        self.assertIn("vm 36.0 GiB", line)
        self.assertIn("oMLX's own model-memory cap 432.3 GiB, used 15.8 GiB", line)

    def test_the_weight_files_at_the_models_own_path_are_the_fallback(self):
        d = self.d / "Odd-Folder-Name"
        d.mkdir()
        (d / "w.safetensors").write_bytes(b"x" * 2048)
        (d / "config.json").write_bytes(b"y" * 9999)
        self.assertAlmostEqual(L.disk_gib_at(d) * 2 ** 30, 2048)
        import argparse
        st = {"loaded": ["Not-In-List"], "sizes": {}, "paths": {"Not-In-List": str(d)}}
        g, src = L.model_gib(argparse.Namespace(stub_room=None, models_dir=str(self.d)), st, "Not-In-List")
        self.assertEqual(src, "disk")
        self.assertIsNone(L.disk_gib_at(self.d / "nowhere"))


if __name__ == "__main__":
    unittest.main()
