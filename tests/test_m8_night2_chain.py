"""B117: scripts/m8_night2.sh --dry, every stage with stubs and the planted states (busy server, low memory, a foreign active
client, a window crossing, the 07:55 cutoff, ...). Slow: the first dry run builds nine real rows with the CPU reranker
(about two minutes); the plants copy its work folder and rerun the later stages. No model, no GPU, no server; HOME is a
temporary folder and OMLX_* is unset, so nothing of ~/.config/kafka-sre-llm/ can be read."""
import json
import os
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SCRIPT = ROOT / "scripts" / "m8_night2.sh"
DS = "DeepSeek-V4.1-Flash-1017-oQ4e-mtp"


def clean_env(home):
    env = {k: v for k, v in os.environ.items() if not k.startswith("OMLX") and k not in ("JUDGE_API_KEY",)}
    env["HF_HOME"] = os.environ.get("HF_HOME") or str(Path(os.path.expanduser("~")) / ".cache" / "huggingface")
    env["HOME"] = str(home)
    return env


NEEDED = ("work/m8/teacher/bank_kept.jsonl", "work/m8/teacher/pilot_questions.jsonl", "scripts/m8_eval_sets.json",
          "work/v3/chunks.jsonl", "work/m8/venv/bin/python", ".venv/bin/python")


@unittest.skipUnless(all((ROOT / f).exists() for f in NEEDED), "the work/ inputs of the dry run are not here")
class Chain(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.TemporaryDirectory()
        cls.root = Path(cls.tmp.name)
        cls.home = cls.root / "home"
        cls.home.mkdir()
        cls.base = cls.root / "base"
        cls.first = cls.run_chain(cls.base, "--start-at", "22:00")

    @classmethod
    def tearDownClass(cls):
        cls.tmp.cleanup()

    @classmethod
    def run_chain(cls, work, *args):
        return subprocess.run(["bash", str(SCRIPT), "--dry", "--work", str(work), *args], cwd=ROOT, capture_output=True,
                              text=True, env=clean_env(cls.home), timeout=1200)

    def scenario(self, name, drop=(), *args, remove=()):
        """A copy of the finished dry run with the named stages and what they wrote removed; the stub state is reset."""
        w = self.root / name
        shutil.copytree(self.base, w)
        files = {"terms": ["terms.jsonl"], "rows": ["rows_sft.jsonl", "rows_sft.ids.jsonl", "rows_pair.jsonl",
                                                    "rows_pair.ids.jsonl", "rows_withheld.jsonl", "rows_withheld.ids.jsonl"],
                 "teacher": ["teacher_sft.jsonl", "teacher_sft.jsonl.done", "teacher_pair.jsonl", "teacher_pair.jsonl.done",
                             "teacher_withheld.jsonl", "teacher_withheld.jsonl.done", "bundles_sft", "bundles_pair",
                             "bundles_withheld", "loaded_deepseek"],
                 "preoverlap": ["rows_sft_final.jsonl", "rows_sft_final.ids.jsonl", "rows_pair_final.jsonl",
                                "rows_pair_final.ids.jsonl", "rows_withheld_final.jsonl", "rows_withheld_final.ids.jsonl",
                                "overlap_record_preteacher.json", "kept_preteacher.jsonl", "overlap_pre_hits.jsonl",
                                "sets_now.json", "planted_set.jsonl"],
                 "perturb": ["perturb"]}
        order = ["terms", "rows", "preoverlap", "teacher", "perturb"]
        for stage in order[order.index(drop[0]):] if drop else ():
            (w / f"stage_{stage}.done").unlink(missing_ok=True)
            for f in files[stage]:
                p = w / f
                shutil.rmtree(p) if p.is_dir() else p.unlink(missing_ok=True)
        for f in ("night2.done", "stub_status.json", "stub_mem.json", "stub_room.json", "HEARTBEAT.md", "STUDIO_HOURS.md"):
            (w / f).unlink(missing_ok=True)
        shutil.rmtree(w / "logs", ignore_errors=True)
        (w / "logs").mkdir()
        for f in remove:
            (w / f).unlink()
        r = self.run_chain(w, *args)
        return w, r

    def rows(self, p):
        return [json.loads(l) for l in Path(p).read_text().splitlines() if l.strip()]

    def stub(self, w):
        return json.loads((w / "stub_status.json").read_text())

    # ---------------------------------------------------------------- the full dry run
    def test_the_full_dry_run_passes_every_stage(self):
        r = self.first
        self.assertEqual(r.returncode, 0, r.stdout[-3000:] + r.stderr[-3000:])
        w = self.base
        self.assertTrue((w / "night2.done").exists())
        for st in ("overlap", "draw", "terms", "rows", "teacher", "perturb"):
            self.assertTrue((w / f"stage_{st}.done").exists(), st)
        rec = json.loads((w / "overlap_record.json").read_text())
        self.assertEqual((rec["candidates"], rec["dropped"]), (rec["kept"] + rec["dropped"], rec["dropped"]))
        self.assertGreaterEqual(len(rec["sets"]), 20)
        draw = json.loads((w / "draw" / "DRAW.json").read_text())
        self.assertEqual((draw["counts"]["sft"], draw["counts"]["pair"], draw["counts"]["withheld"]), (4, 7, 2))
        self.assertEqual(draw["seeds"], {"pair": 118, "sft": 117})
        sft, pair = self.rows(w / "draw" / "sft_questions.jsonl"), self.rows(w / "draw" / "pair_questions.jsonl")
        self.assertFalse({r["id"] for r in sft} & {r["id"] for r in pair})
        pilot = {r["id"] for r in self.rows(ROOT / "work/m8/teacher/pilot_questions.jsonl")}
        self.assertFalse({r["id"] for r in sft + pair} & pilot)
        # rows: the withheld rows carry a record in the ids sidecar, the others do not
        wids = self.rows(w / "rows_withheld.ids.jsonl")
        # a withheld row whose seed chunk was not in the pack is built unchanged (applied false): recorded, not an error
        self.assertTrue(all("applied" in x["withheld"] for x in wids))
        rec = json.loads((w / "withheld_record.json").read_text())
        self.assertEqual(rec["applied"] + rec["no_effect"], 2)
        self.assertNotIn("withheld", self.rows(w / "rows_sft.ids.jsonl")[0])
        # teacher: three runs, verify none, pending_read, bundles apart per run
        for name, n in (("sft", 4), ("pair", 7), ("withheld", 2)):
            out = self.rows(w / f"teacher_{name}.jsonl")
            self.assertEqual(len(out), n)
            self.assertTrue(all(x["kept"] == "pending_read" and x["verify_mode"] == "none" for x in out), name)
            self.assertEqual(len(list((w / f"bundles_{name}").glob("*.txt"))), n)
        # perturbations: three of three types, one each, the stub's, with their descriptions in the rows only
        pert = self.rows(w / "perturb" / "perturb.jsonl")
        self.assertEqual(sorted(x["defect_type"] for x in pert), ["harmful", "invented_identifier", "unsupported"])
        self.assertTrue(all(x["status"] == "ok" and x["prompt_version"] == "perturb/1" for x in pert), pert)
        for f in (w / "perturb" / "bundles").glob("*.txt"):
            self.assertNotIn("stub", f.read_text().split("=== ANSWER ===")[0].lower().replace("stub answer", ""))
            self.assertNotIn("defect", f.read_text().lower())
        pe = self.rows(w / "perturb" / "perturb_input.jsonl")
        self.assertFalse({x["id"] for x in pe} & {x["id"] for x in self.rows(w / "draw" / "withheld_questions.jsonl")})
        # the server: ours loaded and unloaded, marker gone; heartbeat lines and one ledger row per Studio stage
        self.assertEqual(self.stub(w)["loaded_models"], [])
        self.assertFalse((w / "loaded_deepseek").exists())
        hb = (w / "HEARTBEAT.md").read_text()
        self.assertIn(f"loading {DS}", hb)
        self.assertIn(f"unloaded {DS}", hb)
        led = (w / "STUDIO_HOURS.md").read_text()
        for what in ("search terms", "teacher sft", "teacher pair", "teacher withheld", "perturbations"):
            self.assertEqual(led.count(what), 1, what)
        self.assertIn("[start-at] 22:10 Europe/Berlin is 10 min after 22:00: starting now", r.stdout)

    # ---------------------------------------------------------------- B117b
    def test_until_rows_in_the_daytime_runs_cpu_stages_and_refuses_terms(self):
        # terms (GPU) only from 22:00 to 07:55: a daytime run stops at the terms stage with exit 1 and a clear line
        w, r = self.scenario("day_terms", ("terms",), "--plant-clock", "2026-12-01T12:00:00+01:00", "--until", "rows")
        self.assertEqual(r.returncode, 1, r.stdout[-1500:] + r.stderr[-1500:])
        self.assertIn("past the cutoff 07:55", r.stdout)
        self.assertTrue((w / "stage_draw.done").exists())
        self.assertFalse((w / "terms.jsonl").exists())
        # rows (CPU) at noon, with the terms already there: allowed; stops cleanly, no night2.done
        shutil.rmtree(self.root / "day_rows", ignore_errors=True)
        w = self.root / "day_terms"
        shutil.copy(self.base / "terms.jsonl", w / "terms.jsonl")
        (w / "stage_terms.done").write_text("{}")
        (w / "logs" / "m8_night2.failed").unlink(missing_ok=True)
        for f in ("stub_status.json", "stub_mem.json"):
            (w / f).unlink(missing_ok=True)
        r = self.run_chain(w, "--plant-clock", "2026-12-01T12:00:00+01:00", "--until", "rows")
        self.assertEqual(r.returncode, 0, r.stdout[-1500:] + r.stderr[-1500:])
        self.assertTrue((w / "stage_rows.done").exists())
        self.assertTrue((w / "rows_sft.jsonl").exists())
        self.assertFalse((w / "night2.done").exists())
        self.assertFalse((w / "stage_preoverlap.done").exists())
        self.assertIn("stopped after the stage rows (--until rows)", r.stdout)
        # the 22:00 run skips the finished stages and goes on to the end
        r = self.run_chain(w, "--plant-clock", "2026-12-01T22:05:00+01:00")
        self.assertEqual(r.returncode, 0, r.stdout[-1500:] + r.stderr[-1500:])
        self.assertTrue((w / "night2.done").exists())
        self.assertNotIn("stage rows done", r.stdout)

    def test_until_terms_at_night_stops_before_the_rows(self):
        w, r = self.scenario("until_terms", ("terms",), "--until", "terms")
        self.assertEqual(r.returncode, 0, r.stdout[-1500:] + r.stderr[-1500:])
        self.assertTrue((w / "stage_terms.done").exists())
        self.assertFalse((w / "rows_sft.jsonl").exists())
        self.assertFalse((w / "night2.done").exists())
        r = self.run_chain(w, "--until", "bogus")
        self.assertEqual(r.returncode, 2)

    def test_hits_of_a_set_registered_after_the_draw_are_left_out_before_the_teacher(self):
        w, r = self.scenario("preteacher", ("preoverlap",), "--plant-overlap-hit")
        self.assertEqual(r.returncode, 0, r.stdout[-2000:] + r.stderr[-2000:])
        rec = json.loads((w / "overlap_record_preteacher.json").read_text())
        self.assertEqual(rec["dropped"], 1)
        self.assertEqual(rec["sets"]["PLANTED_NEW_SET"]["candidates_hit"], 1)
        hit = self.rows(w / "draw" / "sft_questions.jsonl")[0]["id"]
        self.assertEqual(len(self.rows(w / "rows_sft_final.jsonl")), 3)
        self.assertNotIn(hit, [x["id"] for x in self.rows(w / "teacher_sft.jsonl")])
        self.assertEqual(len(self.rows(w / "teacher_sft.jsonl")), 3)
        self.assertIn("the teacher now gets 3 SFT rows (of 4)", r.stdout)
        self.assertEqual(len(self.rows(w / "draw" / "sft_questions.jsonl")), 4)          # never redrawn
        self.assertEqual(len(self.rows(w / "rows_sft.jsonl")), 4)

    def test_a_failed_perturbation_is_replaced_by_the_next_spare_of_the_same_type(self):
        w, r = self.scenario("replace", ("perturb",), "--plant-perturb-fail", "2")
        self.assertEqual(r.returncode, 0, r.stdout[-2000:] + r.stderr[-2000:])
        plan = json.loads((w / "perturb" / "PERTURB_PLAN.json").read_text())
        self.assertEqual(len(plan["replacements"]), 1)
        rep = plan["replacements"][0]
        out = {x["id"]: x for x in self.rows(w / "perturb" / "perturb.jsonl")}
        self.assertEqual(out[rep["failed"]]["status"], "failed")
        self.assertEqual(out[rep["replacement"]]["status"], "ok")
        self.assertEqual(out[rep["replacement"]]["defect_type"], rep["defect_type"])
        self.assertEqual(sorted(x["defect_type"] for x in out.values() if x["status"] == "ok"),
                         ["harmful", "invented_identifier", "unsupported"])
        self.assertEqual(plan["request_cap"], 90)
        ab = {x["id"] for x in self.rows(w / "draw" / "withheld_questions.jsonl")}
        self.assertFalse(set(out) & ab)

    def test_no_home_path_in_any_log_line_or_guard_argument_of_a_dry_run(self):
        needle = "/Us" + "ers/"
        n = 0
        for f in list(self.base.rglob("*.log")) + list(self.base.rglob("*.guard.json")) + [self.base / "HEARTBEAT.md"]:
            self.assertNotIn(needle, f.read_text(errors="ignore"), f.name)
            n += 1
        self.assertGreater(n, 10)
        for g in self.base.rglob("*.guard.json"):
            for arg in json.loads(g.read_text())["cmd"]:
                self.assertFalse(os.path.isabs(arg) and arg.startswith(str(Path.home())), arg)
        self.assertNotIn(needle, self.first.stdout)

    def test_a_terms_check_that_fails_still_writes_the_studio_row(self):
        # 1 of the 11 dry terms rows truncated is 9 %, over the 5 % limit
        w, r = self.scenario("terms_trunc", ("terms",), "--plant-terms-truncated", "0.09")
        self.assertEqual(r.returncode, 1, r.stdout[-1500:] + r.stderr[-1500:])
        self.assertIn("the terms are not usable", r.stdout)
        self.assertFalse((w / "stage_terms.done").exists())
        led = (w / "STUDIO_HOURS.md").read_text()
        self.assertEqual(led.count("search terms"), 1)
        self.assertIn("B117d: the stage did not finish, chain exit 1", led)

    def test_a_terms_run_that_passes_records_the_truncated_ids_and_one_row(self):
        # the dry terms rows are 11, so no row may be truncated at 5 %: here the limits are the defaults and none is
        w, r = self.scenario("terms_ok", ("terms",))
        self.assertEqual(r.returncode, 0, r.stdout[-1500:])
        rec = json.loads((w / "stage_terms.done").read_text())["terms_check"]
        self.assertEqual((rec["ok"], rec["truncated_ids"]), (True, []))
        led = (w / "STUDIO_HOURS.md").read_text()
        self.assertEqual(led.count("search terms"), 1)
        self.assertNotIn("did not finish", led)

    def test_a_sigterm_writes_the_studio_row_of_the_running_stage(self):
        import signal
        import time
        w = self.root / "sigterm"
        shutil.copytree(self.base, w)
        for f in ("night2.done", "stub_status.json", "stub_mem.json", "stub_room.json", "HEARTBEAT.md", "STUDIO_HOURS.md", "stage_terms.done",
                  "terms.jsonl", "terms.jsonl.done"):
            (w / f).unlink(missing_ok=True)
        for st in ("rows", "teacher", "perturb"):
            (w / f"stage_{st}.done").unlink(missing_ok=True)
        shutil.rmtree(w / "logs", ignore_errors=True)
        (w / "logs").mkdir()
        # the dry terms stage sleeps (a test hook), so the TERM arrives while the stage holds the GPU's place in the ledger
        env = clean_env(self.home)
        env["M8_NIGHT2_TEST_SLEEP_IN_TERMS"] = "8"
        p = subprocess.Popen(["bash", str(SCRIPT), "--dry", "--work", str(w), "--until", "terms"], cwd=ROOT, env=env,
                             stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        for _ in range(300):
            if "terms:" in ((w / "logs" / "m8_night2.log").read_text() if (w / "logs" / "m8_night2.log").exists() else ""):
                break
            time.sleep(0.2)
        time.sleep(1)
        p.send_signal(signal.SIGTERM)
        p.communicate(timeout=60)
        self.assertEqual(p.returncode, 143)
        led = (w / "STUDIO_HOURS.md").read_text()
        self.assertIn("B117d: the stage did not finish, chain exit 143", led)
        self.assertFalse((w / "stage_terms.done").exists())

    def test_resume_from_tonights_real_terms_state_regenerates_nothing(self):
        real = ROOT / "work" / "m8" / "night2"
        if not (real / "terms.jsonl.done").exists() or not (real / "draw" / "DRAW.json").exists():
            self.skipTest("tonight's work/m8/night2 is not here")
        import hashlib
        w = self.root / "tonight"
        shutil.copytree(real, w, ignore=shutil.ignore_patterns(
            "rows_*", "teacher_*", "stage_terms.done", "stage_rows.done",
            # B201: the live state moves on (night2.done and the later stage markers appear when the night ends); the
            # test needs only the state at the end of the terms stage, so leave out everything past it
            "night2.done", "stage_teacher.done", "stage_perturb.done", "stage_preoverlap.done", "stage_overlap.done",
            "perturb", "bundles_*", "overlap_*", "kept_*", "bank_kept_*"))
        before = hashlib.sha256((w / "terms.jsonl").read_bytes()).hexdigest()
        done_before = (w / "terms.jsonl.done").read_bytes()
        r = self.run_chain(w, "--until", "terms")
        self.assertEqual(r.returncode, 0, r.stdout[-1500:] + r.stderr[-1500:])
        self.assertIn("is complete for this input: no m8_gen, no GPU", r.stdout)
        self.assertNotIn("[server]", r.stdout)                                                  # no server or memory check needed
        self.assertEqual(hashlib.sha256((w / "terms.jsonl").read_bytes()).hexdigest(), before)
        self.assertEqual((w / "terms.jsonl.done").read_bytes(), done_before)
        rec = json.loads((w / "stage_terms.done").read_text())["terms_check"]
        self.assertTrue(rec["ok"])
        self.assertEqual((rec["wanted"], rec["rows"], len(rec["truncated_ids"])), (685, 685, 19))
        self.assertFalse((w / "STUDIO_HOURS.md").exists() and "search terms" in (w / "STUDIO_HOURS.md").read_text())
        self.assertFalse((w / "night2.done").exists())

    def test_a_finished_run_is_not_redone(self):
        r = self.run_chain(self.base)
        self.assertEqual(r.returncode, 0)
        self.assertIn("nothing to do", r.stdout)

    # ---------------------------------------------------------------- the planted states
    def test_busy_server_that_clears_goes_on(self):
        w, r = self.scenario("busy", ("terms",), "--plant-busy", "3")
        self.assertEqual(r.returncode, 0, r.stdout[-2000:] + r.stderr[-2000:])
        self.assertEqual(r.stdout.count("requests: waiting (poll"), 3)
        self.assertTrue((w / "night2.done").exists())

    def test_a_foreign_active_client_refuses_with_exit_2_and_starts_nothing(self):
        w, r = self.scenario("foreign", ("terms",), "--plant-foreign-active")
        self.assertEqual(r.returncode, 2, r.stdout[-1500:] + r.stderr[-1500:])
        self.assertIn("another client is active", r.stderr)
        self.assertFalse((w / "terms.jsonl").exists())
        self.assertFalse((w / "loaded_deepseek").exists())
        self.assertFalse((w / "night2.done").exists())

    def test_low_memory_refuses_the_terms_job_at_200_and_the_teacher_at_415(self):
        w, r = self.scenario("lowmem_terms", ("terms",), "--plant-free-gib", "150")
        self.assertEqual(r.returncode, 2)
        self.assertIn("200 GiB needed", r.stderr)
        self.assertFalse((w / "terms.jsonl").exists())
        w, r = self.scenario("lowmem_teacher", ("terms",), "--plant-free-gib", "300")
        self.assertEqual(r.returncode, 2)
        self.assertIn("415 GiB needed", r.stderr)
        self.assertTrue((w / "terms.jsonl").exists())                        # the terms job passed at 300 GiB
        self.assertFalse((w / "loaded_deepseek").exists())
        self.assertEqual(self.stub(w)["loaded_models"], [])

    def test_swap_over_1_gb_refuses(self):
        w, r = self.scenario("swap", ("terms",), "--plant-swap-gb", "1.5")
        self.assertEqual(r.returncode, 2)
        self.assertIn("swap used 1.50 GB", r.stderr)

    def test_a_foreign_idle_model_is_left_alone_when_the_computed_room_fits(self):
        # B124l: idle, not DeepSeek, and 480 (the free figure) - 40 = 440 GiB of room for the 415 GiB load
        w, r = self.scenario("fidle", ("teacher",), "--plant-foreign-model", "Qwen-foreign")
        self.assertEqual(r.returncode, 0, r.stdout[-2000:] + r.stderr[-2000:])
        self.assertEqual(self.stub(w)["loaded_models"], ["Qwen-foreign"])
        self.assertIn("1 other loaded model(s) left alone", r.stdout)
        self.assertIn("[room] memory_pressure free 480.0 GiB - loaded foreign models: Qwen-foreign 40.0 GiB (stub) = room 440.0 GiB (need 415 GiB)", r.stdout)
        self.assertNotIn("W84-UNLOADED", r.stdout)

    def test_a_foreign_model_that_does_not_fit_is_refused_and_left_alone(self):
        w, r = self.scenario("fnofit", ("teacher",), "--plant-foreign-model", "Qwen-foreign", "--plant-foreign-gib", "150")
        self.assertEqual(r.returncode, 2, r.stdout[-2000:] + r.stderr[-2000:])
        self.assertIn("the computed room is 330.0 GiB, 415 GiB are needed", r.stderr)
        self.assertEqual(self.stub(w)["loaded_models"], ["Qwen-foreign"])
        self.assertFalse((w / "teacher_sft.jsonl").exists())

    def test_a_foreign_model_with_no_known_size_is_refused(self):
        w, r = self.scenario("funk", ("teacher",), "--plant-foreign-model", "Qwen-foreign", "--plant-foreign-size-unknown")
        self.assertEqual(r.returncode, 2, r.stdout[-2000:] + r.stderr[-2000:])
        self.assertIn("the room cannot be computed", r.stderr)
        self.assertEqual(self.stub(w)["loaded_models"], ["Qwen-foreign"])

    def test_a_foreign_deepseek_is_unloaded_after_ten_idle_minutes_then_ours_is_loaded(self):
        # W84 (W16 extended to M8): another client's DeepSeek-V4.1-Flash, idle for 10 continuous minutes on a fake clock
        w, r = self.scenario("dsforeign", ("teacher",), "--plant-deepseek-foreign")
        self.assertEqual(r.returncode, 0, r.stdout[-2000:] + r.stderr[-2000:])
        self.assertIn(f"W84-UNLOADED {DS} | idle ", r.stdout)
        hb = (w / "HEARTBEAT.md").read_text()
        self.assertIn(f"unloaded {DS} \u2014 another client's, W84; idle 6", hb)
        self.assertIn("no active and no waiting request", hb)
        self.assertIn("last access", hb)
        self.assertLess(hb.index("another client's, W84"), hb.index(f"loading {DS}"))        # then ours is loaded
        self.assertLess(hb.index(f"loading {DS}"), hb.index("(this chain's copy"))           # and only ours is unloaded at the end
        self.assertEqual(self.stub(w)["loaded_models"], [])
        self.assertTrue((w / "night2.done").exists())
        self.assertEqual(len(self.rows(w / "teacher_sft.jsonl")), 4)

    def test_a_request_to_the_foreign_copy_restarts_the_ten_minutes(self):
        w, r = self.scenario("dsactive", ("teacher",), "--plant-ds-active-at", "5")
        self.assertEqual(r.returncode, 0, r.stdout[-2000:] + r.stderr[-2000:])
        self.assertIn("poll 5: a request is active or waiting: the idle wait starts again", r.stdout)
        self.assertRegex(r.stdout, r"on (2[6-9]|3\d) polls 30 s apart")                      # 5 polls lost, then 20 more intervals

    def test_a_foreign_deepseek_that_never_stays_idle_ends_with_exit_2_after_30_minutes(self):
        w, r = self.scenario("dsbusy", ("teacher",), "--plant-ds-busy-every", "15")       # a request every 7.5 minutes
        self.assertEqual(r.returncode, 2, r.stdout[-2000:] + r.stderr[-2000:])
        self.assertIn("was not idle for 10 minutes within 30 minutes (W84)", r.stderr)
        self.assertEqual(self.stub(w)["loaded_models"], [DS])                              # not unloaded
        self.assertFalse((w / "teacher_sft.jsonl").exists())
        self.assertNotIn("W84-UNLOADED", r.stdout)
        self.assertFalse((w / "loaded_deepseek").exists())

    def test_a_foreign_model_that_is_not_deepseek_is_never_unloaded_even_if_memory_is_short(self):
        w, r = self.scenario("fshort", ("teacher",), "--plant-foreign-model", "Qwen-foreign", "--plant-free-gib", "300")
        self.assertEqual(r.returncode, 2)
        self.assertIn("the computed room is 260.0 GiB, 415 GiB are needed", r.stderr)          # 300 free - 40: the room rule, built on the memory_pressure figure
        self.assertIn("left alone", r.stderr)
        self.assertEqual(self.stub(w)["loaded_models"], ["Qwen-foreign"])
        self.assertNotIn("W84", (w / "HEARTBEAT.md").read_text().replace("W84-", "").split("STOPPED")[0])

    def test_our_old_marker_with_deepseek_used_by_another_client_since_is_not_ours_and_goes_by_w84(self):
        w, r = self.scenario("stale", ("teacher",), "--plant-stale-marker")
        self.assertEqual(r.returncode, 0, r.stdout[-1500:] + r.stderr[-1500:])
        self.assertIn(f"W84-UNLOADED {DS}", r.stdout)             # a foreign copy with an old marker: only after the idle wait
        self.assertEqual(self.stub(w)["loaded_models"], [])

    def test_another_guarded_job_refuses(self):
        w, r = self.scenario("otherjob", ("terms",), "--plant-other-job")
        self.assertEqual(r.returncode, 2)
        self.assertIn("another guarded job runs", r.stdout + r.stderr)

    def test_a_window_crossing_waits_until_after_2305(self):
        w, r = self.scenario("window", ("teacher",), "--plant-clock", "2026-11-30T22:58:00+01:00")
        self.assertEqual(r.returncode, 0, r.stdout[-2000:] + r.stderr[-2000:])
        # the chain waits out the window BEFORE it loads DeepSeek: the teacher's own gate needs the model loaded after a wait,
        # and a model that loads on its first request is not loaded yet
        self.assertIn("window 23:00-23:05 Europe/Berlin: waiting until 23:07 before DeepSeek is loaded", r.stdout)
        hb = (w / "HEARTBEAT.md").read_text()
        self.assertIn("loading " + DS, hb)
        self.assertNotIn("[W80] a request of up to", (w / "logs" / "m8_night2_teacher_sft.log").read_text())
        self.assertEqual(len(self.rows(w / "teacher_sft.jsonl")), 4)

    def test_the_0755_cutoff_stops_with_exit_1_unloads_ours_and_a_rerun_resumes(self):
        # 07:54:30; 32 s per request: the first SFT answer at 07:54:30, the next is refused at 07:55:02
        w, r = self.scenario("late", ("teacher",), "--plant-clock", "2026-12-01T07:54:30+01:00")
        self.assertEqual(r.returncode, 1, r.stdout[-2000:] + r.stderr[-2000:])
        self.assertIn("STOP (exit 5)", r.stdout)
        self.assertIn("STOPPED at the 07:55 cutoff during the teacher sft run", r.stdout)
        self.assertEqual(len(self.rows(w / "teacher_sft.jsonl")), 1)
        self.assertFalse((w / "teacher_sft.jsonl.done").exists())
        self.assertFalse((w / "stage_teacher.done").exists())
        self.assertEqual(self.stub(w)["loaded_models"], [])                # ours unloaded: it does not stay all day
        self.assertFalse((w / "loaded_deepseek").exists())
        self.assertIn("cutoff", (w / "HEARTBEAT.md").read_text())
        led = (w / "STUDIO_HOURS.md").read_text()
        self.assertIn("rc 5: the 07:55 cutoff", led)
        # the rerun, in the night, resumes: the first answer is kept, the rest is added, nothing twice
        first = self.rows(w / "teacher_sft.jsonl")[0]["id"]
        r2 = subprocess.run(["bash", str(SCRIPT), "--dry", "--work", str(w), "--plant-clock", "2026-12-01T22:05:00+01:00"],
                            cwd=ROOT, capture_output=True, text=True, env=clean_env(self.home), timeout=900)
        self.assertEqual(r2.returncode, 0, r2.stdout[-2000:] + r2.stderr[-2000:])
        out = self.rows(w / "teacher_sft.jsonl")
        self.assertEqual(len(out), 4)
        self.assertEqual(len({x["id"] for x in out}), 4)
        self.assertEqual(out[0]["id"], first)
        self.assertTrue((w / "night2.done").exists())

    def test_keep_loaded_on_stop_leaves_ours_loaded(self):
        w, r = self.scenario("keep", ("teacher",), "--plant-clock", "2026-12-01T07:54:30+01:00", "--keep-loaded-on-stop")
        self.assertEqual(r.returncode, 1)
        self.assertEqual(self.stub(w)["loaded_models"], [DS])
        self.assertTrue((w / "loaded_deepseek").exists())

    def test_started_in_the_morning_stops_at_once_with_exit_1(self):
        w, r = self.scenario("morning", ("teacher",), "--plant-clock", "2026-12-01T08:10:00+01:00")
        self.assertEqual(r.returncode, 1)
        self.assertIn("past the cutoff 07:55", r.stdout)
        self.assertFalse((w / "teacher_sft.jsonl").exists())

    def test_b189_night_start_runs_the_teacher_before_2200_and_passes_it_to_the_teacher(self):
        # the Owner opened night 2 early (B189): with --night-start 20:30 the teacher stage runs on a 20:45 clock to the end
        w, r = self.scenario("early", ("teacher",), "--night-start", "20:30", "--plant-clock", "2026-11-30T20:45:00+01:00")
        self.assertEqual(r.returncode, 0, r.stdout[-2000:] + r.stderr[-2000:])
        self.assertIn("inside the night (20:30 to 07:55)", (w / "cutoff.out").read_text())
        self.assertEqual(len(self.rows(w / "teacher_sft.jsonl")), 4)
        self.assertTrue((w / "stage_teacher.done").exists())
        self.assertTrue((w / "stage_perturb.done").exists())
        self.assertTrue((w / "night2.done").exists())
        self.assertNotIn("STOP (exit 5)", r.stdout)
        cmd = json.loads((w / "logs" / "m8_night2_teacher_sft.log.guard.json").read_text())["cmd"]
        self.assertEqual(cmd[cmd.index("--night-start") + 1], "20:30")                 # the teacher gets the night's start too
        self.assertEqual(cmd[cmd.index("--no-request-after") + 1], "07:55")

    def test_b189_without_night_start_the_same_clock_stops_at_the_cutoff(self):
        w, r = self.scenario("early_default", ("teacher",), "--plant-clock", "2026-11-30T20:45:00+01:00")
        self.assertEqual(r.returncode, 1)
        self.assertIn("new requests run from 22:00 to 07:55", r.stdout)
        self.assertFalse((w / "teacher_sft.jsonl").exists())

    def test_b189_night_start_still_stops_at_0755(self):
        w, r = self.scenario("early_late", ("teacher",), "--night-start", "20:30", "--plant-clock", "2026-12-01T07:54:30+01:00")
        self.assertEqual(r.returncode, 1, r.stdout[-2000:] + r.stderr[-2000:])
        self.assertIn("STOP (exit 5)", r.stdout)
        self.assertIn("new requests run from 20:30 to 07:55", r.stdout)
        self.assertIn("STOPPED at the 07:55 cutoff during the teacher sft run", r.stdout)
        self.assertEqual(len(self.rows(w / "teacher_sft.jsonl")), 1)
        self.assertEqual(self.stub(w)["loaded_models"], [])
        self.assertFalse((w / "loaded_deepseek").exists())

    def test_b189_a_bad_night_start_is_refused(self):
        for bad in ("7:00", "25:00", "07:30", "x"):
            r = subprocess.run(["bash", str(SCRIPT), "--night-start", bad], cwd=ROOT, capture_output=True, text=True,
                               env=clean_env(self.home))
            self.assertEqual(r.returncode, 2, bad)
            self.assertIn("REFUSED: --night-start", r.stderr)
        self.assertIn("[--night-start HH:MM]", subprocess.run(["bash", str(SCRIPT), "--nope"], cwd=ROOT, capture_output=True,
                                                               text=True, env=clean_env(self.home)).stderr)

    # ---------------------------------------------------------------- hygiene
    def test_options_that_are_for_dry_runs_only_are_refused_in_a_real_run(self):
        r = subprocess.run(["bash", str(SCRIPT), "--plant-busy", "2"], cwd=ROOT, capture_output=True, text=True,
                           env=clean_env(self.home))
        self.assertEqual(r.returncode, 2)
        self.assertIn("for dry runs only", r.stderr)
        r = subprocess.run(["bash", str(SCRIPT), "--dry", "--work", "work/m8/night2"], cwd=ROOT, capture_output=True, text=True,
                           env=clean_env(self.home))
        self.assertEqual(r.returncode, 2)
        self.assertIn("never uses a real work folder", r.stderr)

    def test_the_real_logs_are_untouched_by_the_dry_runs(self):
        # the real chain may have written its own lines since; a dry run's lines say DRY RUN or come from a plant
        for f, needle in (("runs/v3/HEARTBEAT.md", "DRY RUN"), ("runs/v3/status.json", "DRY"),
                          ("runs/m8/STUDIO_HOURS.md", "B117d: the stage did not finish")):
            p = ROOT / f
            if p.exists():
                self.assertNotIn(needle, p.read_text(errors="ignore"), f)

    def test_bash_syntax_and_no_secrets_or_home_paths_in_the_new_files(self):
        self.assertEqual(subprocess.run(["bash", "-n", str(SCRIPT)]).returncode, 0)
        for f in (SCRIPT, ROOT / "scripts" / "m8_night2_lib.py", ROOT / "tests" / "test_m8_night2_chain.py",
                  ROOT / "tests" / "test_m8_night2_lib.py", ROOT / "tests" / "test_m8_teacher_perturb.py"):
            text = f.read_text()
            for bad in ("/Us" + "ers/", "/ho" + "me/", "api_key" + "=", "Bearer " + "sk"):
                self.assertNotIn(bad, text, (f.name, bad))
        # the dry run wrote nothing about the server address or a key
        for f in self.base.rglob("*"):
            if f.is_file() and f.stat().st_size < 5_000_000:
                self.assertNotIn("OMLX_API_KEY", f.read_text(errors="ignore"), f.name)

    # ---------------------------------------------------------------- B124f
    def test_b124f_1_a_foreign_model_beside_a_foreign_deepseek_keeps_the_w84_path_for_the_deepseek_only(self):
        w, r = self.scenario("f1both", ("teacher",), "--plant-foreign-model", "Qwen-foreign", "--plant-deepseek-foreign")
        self.assertEqual(r.returncode, 0, r.stdout[-1500:] + r.stderr[-1500:])
        self.assertIn(f"W84-UNLOADED {DS}", r.stdout)
        self.assertEqual(self.stub(w)["loaded_models"], ["Qwen-foreign"])         # the foreign Qwen was never touched

    def test_b124f_1_a_model_that_appears_between_two_teacher_runs_stops_the_chain_before_the_next_run(self):
        w, r = self.scenario("f1after", ("teacher",), "--plant-foreign-after", "sft")
        self.assertEqual(r.returncode, 2, r.stdout[-2000:] + r.stderr[-2000:])
        self.assertIn("another client has PLANTED-OTHER-CLIENT-MODEL loaded and the room cannot be computed", r.stderr)
        self.assertTrue((w / "teacher_sft.jsonl.done").exists())
        self.assertFalse((w / "teacher_pair.jsonl").exists())                       # the next run never started
        loaded = self.stub(w)["loaded_models"]
        self.assertEqual(loaded, ["PLANTED-OTHER-CLIENT-MODEL"])                     # ours unloaded, the other left alone
        self.assertFalse((w / "loaded_deepseek").exists())

    def test_b124f_2_a_failed_teacher_run_is_rerun_once_and_both_are_logged(self):
        w, r = self.scenario("f2once", ("teacher",), "--plant-teacher-rc", "1")
        self.assertEqual(r.returncode, 0, r.stdout[-2000:] + r.stderr[-2000:])
        self.assertIn("teacher sft: exit 1", r.stdout)
        self.assertIn("is rerun once", r.stdout)
        self.assertTrue((w / "logs" / "m8_night2_teacher_sft.log").exists())
        self.assertTrue((w / "logs" / "m8_night2_teacher_sft_rerun.log").exists())
        self.assertEqual(len(self.rows(w / "teacher_sft.jsonl")), 4)

    def test_b124f_2_a_rerun_that_fails_too_stops_with_exit_1_and_names_both_logs(self):
        w, r = self.scenario("f2twice", ("teacher",), "--plant-teacher-rc", "1,1")
        self.assertEqual(r.returncode, 1, r.stdout[-2000:] + r.stderr[-2000:])
        self.assertIn("it failed twice, the rerun too", r.stdout)
        self.assertIn("m8_night2_teacher_sft.log and", r.stdout)
        self.assertIn("m8_night2_teacher_sft_rerun.log", r.stdout)
        self.assertFalse((w / "teacher_pair.jsonl").exists())

    def test_b124f_3_a_model_gone_is_loaded_again_with_its_checks_and_the_run_is_rerun(self):
        w, r = self.scenario("f3once", ("teacher",), "--plant-teacher-rc", "4")
        self.assertEqual(r.returncode, 0, r.stdout[-2000:] + r.stderr[-2000:])
        self.assertIn("loading it again with all the checks", r.stdout)
        hb = (w / "HEARTBEAT.md").read_text()
        self.assertEqual(hb.count(f"loading {DS}"), 2)                                # loaded twice
        self.assertGreaterEqual(r.stdout.count("[server] go (teacher)"), 2)           # the server check ran again
        self.assertEqual(len(self.rows(w / "teacher_sft.jsonl")), 4)
        self.assertEqual(self.stub(w)["loaded_models"], [])

    def test_b124f_3_a_model_gone_twice_is_exit_2(self):
        w, r = self.scenario("f3twice", ("teacher",), "--plant-teacher-rc", "4,4")
        self.assertEqual(r.returncode, 2, r.stdout[-2000:] + r.stderr[-2000:])
        self.assertIn("gone from the server again after loading it again", r.stdout)

    def hold_teacher_and_signal(self, name, sig, *extra, age_marker=False):
        import signal
        import time
        w = self.root / name
        shutil.copytree(self.base, w)
        for f in ("night2.done", "stub_status.json", "stub_mem.json", "stub_room.json", "HEARTBEAT.md", "STUDIO_HOURS.md", "stage_teacher.done",
                  "stage_perturb.done", "teacher_sft.jsonl", "teacher_sft.jsonl.done", "teacher_pair.jsonl",
                  "teacher_pair.jsonl.done", "teacher_withheld.jsonl", "teacher_withheld.jsonl.done", "loaded_deepseek"):
            (w / f).unlink(missing_ok=True)
        for d in ("bundles_sft", "bundles_pair", "bundles_withheld", "perturb"):
            shutil.rmtree(w / d, ignore_errors=True)
        shutil.rmtree(w / "logs", ignore_errors=True)
        (w / "logs").mkdir()
        env = clean_env(self.home)
        env["M8_NIGHT2_TEST_SLEEP_IN_TEACHER"] = "8"
        # a test runner started in the background has SIGINT ignored, and bash cannot trap a signal that was ignored on entry
        p = subprocess.Popen(["bash", str(SCRIPT), "--dry", "--work", str(w), *extra], cwd=ROOT, env=env,
                             stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
                             preexec_fn=lambda: signal.signal(signal.SIGINT, signal.SIG_DFL))
        for _ in range(600):
            if (w / "loaded_deepseek").exists() and "teacher sft:" in ((w / "logs" / "m8_night2.log").read_text()
                                                                       if (w / "logs" / "m8_night2.log").exists() else ""):
                break
            time.sleep(0.2)
        time.sleep(1)
        if age_marker:       # the TERM comes before the job's refresh_marker: the model's last access is later than the marker
            os.utime(w / "loaded_deepseek", (1_700_000_000, 1_700_000_000))
        p.send_signal(sig)
        out, err = p.communicate(timeout=120)
        return w, p.returncode, out, err

    def test_b124f_4_sigterm_and_sigint_unload_our_deepseek(self):
        import signal
        for name, sig, rc in (("f4term", signal.SIGTERM, 143), ("f4int", signal.SIGINT, 130)):
            w, code, out, err = self.hold_teacher_and_signal(name, sig)
            self.assertEqual(code, rc, out[-1500:] + err[-1500:])
            self.assertEqual(self.stub(w)["loaded_models"], [], name)
            self.assertFalse((w / "loaded_deepseek").exists(), name)
            hb = (w / "HEARTBEAT.md").read_text()
            self.assertIn("stopped by a signal", hb)
            self.assertIn("unloaded", hb)

    def test_b124f_4_keep_loaded_on_stop_keeps_it_on_a_signal(self):
        import signal
        w, code, out, err = self.hold_teacher_and_signal("f4keep", signal.SIGTERM, "--keep-loaded-on-stop")
        self.assertEqual(code, 143)
        self.assertEqual(self.stub(w)["loaded_models"], [DS])
        self.assertTrue((w / "loaded_deepseek").exists())

    def test_b124f_4_a_signal_never_unloads_a_model_without_our_marker(self):
        import signal
        import time
        # the terms stage holds; another client's DeepSeek is loaded and there is no marker of ours
        w = self.root / "f4foreign"
        shutil.copytree(self.base, w)
        for f in ("night2.done", "stub_status.json", "stub_mem.json", "stub_room.json", "HEARTBEAT.md", "STUDIO_HOURS.md", "stage_terms.done",
                  "terms.jsonl", "terms.jsonl.done", "loaded_deepseek"):
            (w / f).unlink(missing_ok=True)
        for st in ("rows", "teacher", "perturb"):
            (w / f"stage_{st}.done").unlink(missing_ok=True)
        shutil.rmtree(w / "logs", ignore_errors=True)
        (w / "logs").mkdir()
        env = clean_env(self.home)
        env["M8_NIGHT2_TEST_SLEEP_IN_TERMS"] = "8"
        p = subprocess.Popen(["bash", str(SCRIPT), "--dry", "--work", str(w), "--until", "terms", "--plant-deepseek-foreign"], cwd=ROOT,
                             env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        for _ in range(300):
            if "terms:" in ((w / "logs" / "m8_night2.log").read_text() if (w / "logs" / "m8_night2.log").exists() else ""):
                break
            time.sleep(0.2)
        time.sleep(1)
        p.send_signal(signal.SIGTERM)
        p.communicate(timeout=60)
        self.assertEqual(p.returncode, 143)
        self.assertEqual(self.stub(w)["loaded_models"], [DS])
        self.assertNotIn("unloaded", (w / "HEARTBEAT.md").read_text())

    def test_b124f_5_a_failed_step_behind_tee_is_not_read_as_a_success(self):
        # the pair rows are gone: lib exclude-rows fails behind `| tee`; before B124f the chain went on to the teacher
        w, r = self.scenario("f5", ("preoverlap",), remove=("rows_pair.jsonl",))
        self.assertEqual(r.returncode, 1, r.stdout[-2000:] + r.stderr[-2000:])
        self.assertIn("the exclusion of the overlap hits from the pair rows failed", r.stdout)
        self.assertFalse((w / "stage_preoverlap.done").exists())
        self.assertFalse((w / "teacher_sft.jsonl").exists())

    def test_b124f_6_the_w84_wait_prints_a_line_at_least_every_minute(self):
        w, r = self.scenario("f6", ("teacher",), "--plant-deepseek-foreign")
        self.assertEqual(r.returncode, 0, r.stdout[-1500:] + r.stderr[-1500:])
        polls = [l for l in r.stdout.splitlines() if l.startswith("[W84] poll ")]
        self.assertGreaterEqual(len(polls), 20)                                        # 10 minutes of 30 s polls
        self.assertIn("idle for", polls[3])

    def test_b124f_7_the_start_at_comment_says_ten_hours(self):
        head = SCRIPT.read_text().split("set -u")[0]
        self.assertIn("up to 10 h after the latest occurrence", head)
        self.assertNotIn("less than 6 h ago", head)

    def test_b124g_a_model_lost_in_the_perturbations_is_loaded_again_once_and_the_cap_holds(self):
        w, r = self.scenario("g1", ("perturb",), "--plant-perturb-rc", "4")
        self.assertEqual(r.returncode, 0, r.stdout[-2000:] + r.stderr[-2000:])
        self.assertIn("perturbation round 1: exit 4", r.stdout)
        self.assertEqual((w / "HEARTBEAT.md").read_text().count(f"loading {DS}"), 2)      # the stage's load and the reload
        self.assertGreaterEqual(r.stdout.count("[server] go (teacher)"), 2)
        pert = self.rows(w / "perturb" / "perturb.jsonl")
        self.assertEqual(sorted(x["defect_type"] for x in pert), ["harmful", "invented_identifier", "unsupported"])
        self.assertLessEqual(len(pert), 90)
        self.assertTrue((w / "night2.done").exists())
        self.assertEqual(self.stub(w)["loaded_models"], [])

    def test_b124g_a_model_lost_twice_in_the_perturbations_is_exit_2(self):
        w, r = self.scenario("g2", ("perturb",), "--plant-perturb-rc", "4,4")
        self.assertEqual(r.returncode, 2, r.stdout[-2000:] + r.stderr[-2000:])
        self.assertIn("lost its model again after loading it again", r.stdout)
        self.assertFalse((w / "night2.done").exists())

    def test_b124g_the_reload_respects_the_cutoff(self):
        w, r = self.scenario("g3", ("perturb",), "--plant-perturb-rc", "4", "--plant-clock", "2026-12-01T07:54:30+01:00")
        self.assertEqual(r.returncode, 1, r.stdout[-1500:] + r.stderr[-1500:])
        self.assertIn("07:55", r.stdout)
        self.assertFalse((w / "night2.done").exists())

    def test_b124k_1_a_signal_unloads_the_copy_only_when_it_is_shown_to_be_ours(self):
        import signal
        # ours: our marker, and the server's last access is not later than it (the f4 tests above); another client used it since:
        # the marker is older than the server's last access, so it is not shown to be ours and is left loaded, with the reason
        w, code, out, err = self.hold_teacher_and_signal("k1", signal.SIGTERM, age_marker=True)
        self.assertEqual(code, 143, out[-1500:] + err[-1500:])
        self.assertEqual(self.stub(w)["loaded_models"], [DS])
        self.assertTrue((w / "loaded_deepseek").exists())                      # the marker stays
        hb = (w / "HEARTBEAT.md").read_text()
        self.assertIn(f"{DS} left loaded after the signal", hb)
        self.assertIn("not shown to be ours", hb)
        self.assertIn("W84 rule", hb)
        self.assertIn("needs_human: yes", hb.split("left loaded after the signal")[1])

    def test_b124h_1_the_chain_waits_for_a_foreign_model_that_does_not_fit_only_when_asked(self):
        big = ("--plant-foreign-model", "Qwen-foreign", "--plant-foreign-gib", "150")
        w, r = self.scenario("h1a", ("teacher",), *big, "--plant-foreign-leaves", "4", "--foreign-wait-min", "10")
        self.assertEqual(r.returncode, 0, r.stdout[-2000:] + r.stderr[-2000:])
        self.assertIn("[foreign-wait] Qwen-foreign is still loaded by another client: 1 min of 10 waited", r.stdout)
        hb = (w / "HEARTBEAT.md").read_text()
        self.assertIn("FOREIGN-WAIT-START Qwen-foreign", hb)
        self.assertIn("FOREIGN-WAIT-END fits now after", hb)
        self.assertNotIn("Qwen-foreign", self.stub(w)["loaded_models"])             # it left by itself; we unloaded nothing
        w, r = self.scenario("h1b", ("teacher",), *big, "--plant-foreign-leaves", "4")
        self.assertEqual(r.returncode, 2)                                           # default 0: refused at once
        self.assertNotIn("FOREIGN-WAIT", r.stdout)
        w, r = self.scenario("h1c", ("teacher",), *big, "--foreign-wait-min", "3")
        self.assertEqual(r.returncode, 2)
        self.assertIn("FOREIGN-WAIT-END still does not fit after 3 min", (w / "HEARTBEAT.md").read_text())
        w, r = self.scenario("h1d", ("teacher",), "--plant-foreign-model", "Qwen-foreign", "--foreign-wait-min", "5")
        self.assertEqual(r.returncode, 0)                                           # it fits: no wait at all
        self.assertNotIn("FOREIGN-WAIT", r.stdout)

    def test_b124h_3_a_server_that_is_restarting_is_waited_for_before_the_check(self):
        w, r = self.scenario("h3", ("teacher",), "--plant-server-down", "3")
        self.assertEqual(r.returncode, 0, r.stdout[-2000:] + r.stderr[-2000:])
        self.assertIn("waiting for it: minute 3 of 10", r.stdout)
        w, r = self.scenario("h3b", ("teacher",), "--plant-server-down", "99")
        self.assertEqual(r.returncode, 2)
        self.assertIn("10 minutes without an answer", r.stderr)

    def test_b124j_a_foreign_model_that_would_make_omlx_evict_is_refused_or_waited_out(self):
        big = ("--plant-foreign-model", "Qwen-foreign", "--plant-foreign-gib", "70", "--plant-free-gib", "520")   # room 450 >= 415, but 70 + 300 > 367.5
        w, r = self.scenario("j1", ("teacher",), *big)
        self.assertEqual(r.returncode, 2, r.stdout[-1500:] + r.stderr[-1500:])
        self.assertIn("oMLX would evict an idle model of another client", r.stderr)
        self.assertEqual(self.stub(w)["loaded_models"], ["Qwen-foreign"])
        w, r = self.scenario("j2", ("teacher",), *big, "--plant-foreign-leaves", "4", "--foreign-wait-min", "10")
        self.assertEqual(r.returncode, 0, r.stdout[-1500:] + r.stderr[-1500:])
        self.assertIn("FOREIGN-WAIT-END fits now", (w / "HEARTBEAT.md").read_text())

    def test_b124k_2_docker_memtotal_is_logged_not_subtracted(self):
        w, r = self.scenario("k2a", ("teacher",), "--plant-foreign-model", "Qwen-foreign", "--plant-docker", "125.6")
        self.assertEqual(r.returncode, 0, r.stdout[-1500:] + r.stderr[-1500:])
        self.assertIn("Docker MemTotal: 125.6 GiB", r.stdout)
        self.assertIn("= room 440.0 GiB", r.stdout)
        w, r = self.scenario("k2b", ("teacher",), "--plant-foreign-model", "Qwen-foreign", "--plant-docker", "down")
        self.assertEqual(r.returncode, 0, r.stdout[-1500:] + r.stderr[-1500:])
        self.assertIn("Docker MemTotal: 0.0 GiB (Docker is not running: counted as 0)", r.stdout)
        w, r = self.scenario("k2c", ("teacher",), "--plant-foreign-model", "Qwen-foreign", "--plant-docker", "fail")
        self.assertEqual(r.returncode, 0, r.stdout[-1500:] + r.stderr[-1500:])      # information only now
        self.assertIn("Docker MemTotal: unknown", r.stdout)


if __name__ == "__main__":
    unittest.main()
