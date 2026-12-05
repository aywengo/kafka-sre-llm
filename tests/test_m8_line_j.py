"""B231: scripts/m8_line_j.sh (line J, Q4's answers: J0 baseline, J1 DPO-BF16, J2 control-BF16, J3 DPO-4, J4 control-4) and
scripts/m8_line_j_lib.py, rehearsed with a stub m8_gen (it imports scripts/m8_gen.py's own resume and settings functions: load_items,
check_settings, run_settings, repair_tail, done_ids, append, batch_seed), a stub rows builder and a stub server status; and the
launcher (--dry) and end notice in work/m8/line_j/ (git-ignored: those tests are skipped where the files are not). No model, no GPU,
no server request: HOME is a temporary folder and OMLX_* is unset. The real scripts/run_guarded.py runs the stub, so the
SIGTERM-to-the-guard path of the cutoff is the real one. Every rehearsal writes only under its own temporary folder; the stub
answers are a fixed marker text, never a judged item's text."""
import json
import os
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SCRIPT = ROOT / "scripts" / "m8_line_j.sh"
LIBF = ROOT / "scripts" / "m8_line_j_lib.py"
PY = ROOT / ".venv" / "bin" / "python"
BASH = "/bin/bash" if Path("/bin/bash").exists() else "bash"
LAUNCHER = ROOT / "work" / "m8" / "line_j" / "launch.sh"
NOTIFY = ROOT / "work" / "m8" / "line_j" / "notify.sh"
sys.path.insert(0, str(ROOT / "scripts"))
sys.path.insert(0, str(ROOT))

import m8_line_j_lib as LJ  # noqa: E402

ANSWER_MARK = "STUB-ANSWER-TEXT-7f3a"
N_ITEMS, N_BASE, E = 20, 12, 2

# The stub m8_gen: m8_gen.py answer's interface and output lines, its own resume and settings functions; generation is a sleep.
STUB_GEN = r'''
import argparse, json, os, sys, time
from pathlib import Path
sys.path.insert(0, os.environ["REPO_SCRIPTS"])
import m8_gen as G
ap = argparse.ArgumentParser()
ap.add_argument("mode"); ap.add_argument("--model", required=True); ap.add_argument("--base-tokenizer"); ap.add_argument("--input", required=True)
ap.add_argument("--out", required=True); ap.add_argument("--batch", type=int, default=8); ap.add_argument("--seed", type=int, default=0)
ap.add_argument("--temp", type=float, default=0.0); ap.add_argument("--max-tokens", type=int)
a = ap.parse_args()
items = G.load_items("answer", a.input)
mt = a.max_tokens or G.re_settings()["answer"]["max_tokens"]
try:
    G.check_settings(a.out, G.run_settings("answer", a.model, None, mt, a.temp, a.seed, a.input), False)
except G.GenRefused as e:
    print(f"refused: {e}", file=sys.stderr); sys.exit(3)
G.repair_tail(a.out)
done = G.done_ids(a.out)
todo = [(rid, m) for rid, m in items if rid not in done]
print(f"gen answer: {len(items)} rows, {len(done)} done, {len(todo)} to do, batch {a.batch}, max_tokens {mt}, temp {a.temp}, seed {a.seed}", flush=True)
if not todo:
    print(f"nothing to do ({a.out})", flush=True); sys.exit(0)
print("gen loaded in 0.0s", flush=True)
env = lambda k: set(filter(None, os.environ.get(k, "").split(",")))
skip, empty, trunc = env("STUB_SKIP"), env("STUB_EMPTY"), env("STUB_TRUNC")
todo.sort(key=lambda x: x[0])
nb = -(-len(todo) // a.batch)
for b0 in range(0, len(todo), a.batch):
    ids = [r for r, _ in todo[b0:b0 + a.batch]]
    time.sleep(float(os.environ.get("STUB_BATCH_S", "0.05")))
    with open(os.environ["STUB_CALLS"], "a") as f:
        f.write(json.dumps({"model": Path(a.model).name, "out": Path(a.out).name, "ids": ids, "seed": a.seed, "temp": a.temp,
                            "batch": a.batch, "batch_seed": G.batch_seed(a.seed, ids)}) + "\n")
    print(f"batch {b0 // a.batch + 1}/{nb}: ids {','.join(ids)} secs 0.4 prompt_tokens {10 * len(ids)} gen_tokens {5 * len(ids)}", flush=True)
    for rid in ids:
        if rid in skip:
            continue
        row = {"id": rid, "answer": "" if rid in empty else os.environ["STUB_TEXT"], "prompt_tokens": 10, "gen_tokens": 5,
               "secs": 0.05, "truncated": rid in trunc, "empty": rid in empty, "model": G.portable(a.model)}
        G.append(a.out, row)
        print(f"item {rid}: prompt_tokens 10 gen_tokens 5 secs 0.05 truncated {row['truncated']} empty {row['empty']}", flush=True)
rows = G.read_jsonl(a.out)
tot = {"mode": "answer", "items": len({r["id"] for r in rows}), "wall_s": 0.1, "prompt_tokens": 10 * len(rows), "gen_tokens": 5 * len(rows),
       "peak_mem_gb": 1.25, "batch": a.batch, "max_tokens": mt, "temp": a.temp, "seed": a.seed}
if {r for r, _ in items} <= {r["id"] for r in rows}:
    if not os.environ.get("STUB_NO_DONE"):
        Path(a.out + ".done").write_text(json.dumps(tot) + "\n")
    print("gen done " + json.dumps(tot), flush=True); sys.exit(0)
print("gen incomplete " + json.dumps(tot), flush=True); sys.exit(1)
'''

# The stub rows builder: m8_build_rows.py --prompts-only's interface; RE's user message shape (INSTRUCTION, material, question).
STUB_ROWS = r'''
import argparse, json, os, sys
from pathlib import Path
sys.path.insert(0, os.environ["REPO_ROOT"])
from kafka_sre_rag import prompts as P
ap = argparse.ArgumentParser()
ap.add_argument("--questions"); ap.add_argument("--terms-file"); ap.add_argument("--prompts-only", action="store_true"); ap.add_argument("--out")
a = ap.parse_args()
qs = [json.loads(l) for l in open(a.questions) if l.strip()]
out = Path(a.out)
assert not out.exists()
rows, ids = [], []
for i, q in enumerate(qs):
    print(f"row {i + 1}: {q['id']}", flush=True)
    user = P.INSTRUCTION + "\n\n" + f"material of {q['id']}\n" + "\n\nQuestion: " + q["question"]
    rows.append({"messages": [{"role": "system", "content": P.SYSTEM_PROMPT}, {"role": "user", "content": user}]})
    ids.append({"id": q["id"]})
out.write_text("".join(json.dumps(r) + "\n" for r in rows))
out.with_suffix(".ids.jsonl").write_text("".join(json.dumps(r) + "\n" for r in ids))
print(json.dumps({"questions": len(qs), "written": len(rows), "no_answer": 0, "no_terms": 0, "no_terms_ids": [], "dropped_open_eval": 0, "dropped_open_eval_ids": []}))
'''


def wr(path, rows):
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    Path(path).write_text("".join(json.dumps(r) + "\n" for r in rows), encoding="utf-8")


def model_folder(d, tag):
    d.mkdir(parents=True, exist_ok=True)
    (d / "config.json").write_text(json.dumps({"model_type": "gemma4", "tag": tag}))
    (d / "model.safetensors").write_bytes(tag.encode() * 64)
    return LJ.tree_hash(d)[0]


class Work(type(Path())):
    """A rehearsal folder that carries its model pins."""


READY = {"DPO-BF16": True, "control-BF16": True, "DPO-4": True, "control-4": True}     # B230's line_j_arms names


def make_work(w, line_i=True, markers=True):
    """A rehearsal folder: 20 items, 12 baseline ids, terms, RE's stub folder; line I's four folders and markers unless told not, and
    (B232) line I's line_i_e<E>.done with every arm ready."""
    w = Work(w)
    w.mkdir(parents=True)
    ids = [f"t-{k:03d}" for k in range(1, N_ITEMS + 1)]
    wr(w / "items.jsonl", [{"id": i, "question": f"Why does stub case {i} fail?", "kind": "k", "family": i} for i in ids])
    (w / "baseline_ids.txt").write_text("".join(i + "\n" for i in ids[::2][:N_BASE - 2] + ids[1:4:2]))
    wr(w / "terms.jsonl", [{"id": i, "terms": "x"} for i in ids])
    (w / "base_tok").mkdir()
    pins = {"J0": model_folder(w / "re_model", "re")}
    if line_i:
        for s, d in (("J1", w / "fused" / f"dpo_e{E}"), ("J2", w / "fused" / f"ctl_e{E}"),
                     ("J3", w / "exports" / f"dpo_e{E}-4bit"), ("J4", w / "exports" / f"ctl_e{E}-4bit")):
            pins[s] = model_folder(d, s)
            if markers:
                Path(str(d) + ".done").write_text(json.dumps({"done": True, "tree_hash": pins[s]}))
        (w / f"line_i_e{E}.done").write_text(json.dumps({"done": True, "epochs": E, "line_j_arms": READY}))
    (w / "stub_gen.py").write_text(STUB_GEN)
    (w / "stub_rows.py").write_text(STUB_ROWS)
    w.pins = pins
    return w


def env(home, w, **extra):
    e = {k: v for k, v in os.environ.items() if not k.startswith("OMLX") and k != "JUDGE_API_KEY"}
    e.update({"HOME": str(home), "STUB_CALLS": str(w / "calls.jsonl"), "STUB_TEXT": ANSWER_MARK, "REPO_SCRIPTS": str(ROOT / "scripts"),
              "REPO_ROOT": str(ROOT)})
    e.update({k: str(v) for k, v in extra.items()})
    return e


def calls(w):
    p = w / "calls.jsonl"
    return [json.loads(l) for l in p.read_text().splitlines()] if p.exists() else []


def jlines(p):
    return [json.loads(l) for l in Path(p).read_text().splitlines() if l.strip()] if Path(p).exists() else []


@unittest.skipUnless(PY.exists(), "no venv")
class TestLineJChain(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.home = Path(self.tmp.name) / "home"
        self.home.mkdir()

    def tearDown(self):
        self.tmp.cleanup()

    def work(self, **kw):
        return make_work(Path(tempfile.mkdtemp(dir=self.tmp.name)) / "w", **kw)

    def args(self, w, pins=True):
        a = ["--epochs", str(E), "--pin", f"J0={w.pins['J0']}"]
        if pins:
            for s in ("J1", "J2", "J3", "J4"):
                if s in w.pins:
                    a += ["--pin", f"{s}={w.pins[s]}"]
        return a

    def run_chain(self, w, *extra, clock="2026-12-03T23:30:00+01:00", night_start="21:00", pins=True, timeout=240, **envx):
        cmd = [BASH, str(SCRIPT), *self.args(w, pins), "--night-start", night_start, "--rehearse", "--work", str(w), "--stub-bin",
               str(w / "stub_gen.py"), "--stub-rows", str(w / "stub_rows.py"), "--plant-clock", clock, *extra]
        return subprocess.run(cmd, cwd=ROOT, env=env(self.home, w, **envx), capture_output=True, text=True, timeout=timeout)

    def steps(self, w):
        return jlines(w / "line_j" / "steps.jsonl")

    def meta(self, w, arm):
        return json.loads((w / "line_j" / "answers" / f"{arm}.meta.json").read_text())

    def rows(self, w, arm):
        return jlines(w / "line_j" / "answers" / f"{arm}.jsonl")

    # ---------------------------------------------------------------- the order, the outputs
    def test_full_rehearsal_order_outputs_and_records(self):
        w = self.work()
        r = self.run_chain(w)
        self.assertEqual(r.returncode, 0, r.stdout[-3000:] + r.stderr[-3000:])
        done = [s["step"] for s in self.steps(w) if s["state"] == "done"]
        self.assertEqual(done, ["J0", "J1", "J2", "J3", "J4"])
        order = []
        for c in calls(w):
            if not order or order[-1] != c["model"]:
                order.append(c["model"])
        self.assertEqual(order, ["re_model", f"dpo_e{E}", f"ctl_e{E}", f"dpo_e{E}-4bit", f"ctl_e{E}-4bit"])
        self.assertTrue((w / "line_j" / "line_j.done").exists())
        base = [l.strip() for l in (w / "baseline_ids.txt").read_text().splitlines() if l.strip()]
        for s in LJ.STEPS:
            arm = LJ.ARM[s][0]
            ids = [x["id"] for x in self.rows(w, arm)]
            self.assertEqual(sorted(ids), sorted(base) if s == "J0" else [f"t-{k:03d}" for k in range(1, N_ITEMS + 1)])
            m = self.meta(w, arm)
            st = m["settings"]
            self.assertEqual((st["batch"], st["temp"], st["seed"], st["max_tokens"], st["adapter"]), (8, 0.0, 0, 2048, None))
            self.assertEqual(st["model_tree_hash"], w.pins[s])
            self.assertEqual(st["cases"]["n"], N_BASE if s == "J0" else N_ITEMS)
            self.assertEqual(m["counts"]["missing"], 0)
            self.assertEqual(m["peak_mem_gb"], 1.25)
            self.assertTrue((w / "line_j" / "answers" / f"{arm}.done").exists())
            self.assertTrue((w / "line_j" / "answers" / f"{arm}.jsonl.done").exists())       # m8_gen's own marker
        for c in calls(w):           # section 5: the same settings in every arm
            self.assertEqual((c["batch"], c["temp"], c["seed"]), (8, 0.0, 0))
        ledger = (w / "STUDIO_HOURS.md").read_text()
        self.assertEqual(sum(1 for l in ledger.splitlines() if "line J" in l and "B231" in l), 5)
        hb = (w / "HEARTBEAT.md").read_text()
        self.assertIn("m8_line_j: done: J0 to J4", hb)
        self.assertEqual(json.loads((w / "status.json").read_text())["state"], "DONE")
        rr = json.loads((w / "line_j" / "rows" / "rows.json").read_text())
        self.assertEqual((rr["rows"]["n"], rr["baseline_rows"]["n"]), (N_ITEMS, N_BASE))
        # the baseline rows are the judged rows' lines, byte for byte
        judged = (w / "line_j" / "rows" / "judged_rows.jsonl").read_bytes().split(b"\n")
        self.assertTrue(all(l in judged for l in (w / "line_j" / "rows" / "baseline_rows.jsonl").read_bytes().split(b"\n") if l))
        # no answer text in the chain's logs, records or notice
        for p in list((w / "logs").glob("*")) + [w / "HEARTBEAT.md", w / "line_j" / "steps.jsonl", w / "status.json"]:
            self.assertNotIn(ANSWER_MARK, p.read_text(errors="replace"), p)
        # one chain-log line per item
        clog = (w / "logs" / "m8_line_j.log").read_text()
        self.assertEqual(clog.count("] item "), N_BASE + 4 * N_ITEMS)

    def test_outputs_are_what_m8_blind_bundle_reads(self):
        w = self.work()
        self.assertEqual(self.run_chain(w).returncode, 0)
        wr(w / "rubrics.jsonl", [{"id": f"t-{k:03d}", "must": [{"id": "m1", "text": "state the fix", "weight": 1}], "must_not": []}
                                  for k in range(1, N_ITEMS + 1)])
        ans = w / "line_j" / "answers"
        rows = w / "line_j" / "rows"
        arms = [LJ.ARM[s][0] for s in LJ.STEPS]
        cmd = [str(PY), "scripts/m8_blind.py", "bundle", "--items", str(w / "items.jsonl"), "--rubrics", str(w / "rubrics.jsonl"),
               "--answers", *[f"{a}={ans / (a + '.jsonl')}" for a in arms],
               "--prompts", *[f"{a}={rows / ('baseline_rows.jsonl' if a == 'baseline' else 'judged_rows.jsonl')}" for a in arms],
               "--arm-cases", f"baseline={w / 'baseline_ids.txt'}", "--out", str(w / "bundle"), "--key", str(w / "key" / "key.json"),
               "--seed", "20261201"]
        r = subprocess.run(cmd, cwd=ROOT, env=env(self.home, w), capture_output=True, text=True, timeout=120)
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        key = json.loads((w / "key" / "key.json").read_text())
        self.assertEqual(key["n_items"], N_ITEMS)
        self.assertEqual(len(key["arm_cases"]["baseline"]), N_BASE)
        self.assertEqual(len(key["aid"]), 4 * N_ITEMS + N_BASE)
        self.assertEqual(key["mechanical"], {})

    # ---------------------------------------------------------------- the cutoff and the resume
    def test_cutoff_stops_at_a_batch_boundary_and_the_next_night_resumes_without_regeneration(self):
        w = self.work()
        # the gates pass at 08:29:40; the watch's clock runs 20x: the first batch (1.5 s real) begins before 08:30 and ends after it
        r = self.run_chain(w, "--clock-speed", "20", clock="2026-12-03T08:29:40+01:00", STUB_BATCH_S="1.5")
        self.assertEqual(r.returncode, 5, r.stdout[-3000:] + r.stderr[-3000:])
        self.assertIn("resume next night", r.stdout)
        first = self.rows(w, "baseline")
        self.assertEqual(len(first), 8)                     # the batch that began before the cutoff finished; none after it
        m1 = self.meta(w, "baseline")
        self.assertEqual((m1["state"], m1["counts"]["missing"]), ("partial", N_BASE - 8))
        self.assertEqual(m1["sessions"][0]["rc"], 5)
        self.assertFalse((w / "line_j" / "answers" / "baseline.done").exists())
        self.assertEqual(self.steps(w)[-1]["rc"], 5)
        self.assertEqual(json.loads((w / "status.json").read_text())["state"], "WAITING")
        c1 = calls(w)
        gen_settings = (w / "line_j" / "answers" / "baseline.jsonl.settings.json").read_text()
        # the next night: the same command, another clock
        r2 = self.run_chain(w, clock="2026-12-03T23:10:00+01:00")
        self.assertEqual(r2.returncode, 0, r2.stdout[-3000:] + r2.stderr[-3000:])
        c2 = calls(w)[len(c1):]
        night1 = {i for c in c1 for i in c["ids"]}
        night2_base = {i for c in c2 if c["out"] == "baseline.jsonl" for i in c["ids"]}
        self.assertFalse(night1 & night2_base, "a row written on night 1 was generated again")
        self.assertEqual(len(night1) + len(night2_base), N_BASE)
        self.assertEqual([x for x in self.rows(w, "baseline")][:8], first)       # the rows of night 1 are kept as written
        self.assertEqual((w / "line_j" / "answers" / "baseline.jsonl.settings.json").read_text(), gen_settings)
        self.assertEqual({(c["seed"], c["temp"], c["batch"]) for c in c1 + c2}, {(0, 0.0, 8)})   # the same seed and settings
        m2 = self.meta(w, "baseline")
        self.assertEqual((m2["state"], m2["counts"]["missing"], len(m2["sessions"])), ("done", 0, 2))
        self.assertEqual(m2["settings"], m1["settings"])

    def test_cutoff_gate_before_a_run_exits_5_and_starts_nothing(self):
        w = self.work()
        r = self.run_chain(w, clock="2026-12-03T08:31:00+01:00")
        self.assertEqual(r.returncode, 5, r.stdout + r.stderr)
        self.assertEqual(calls(w), [])
        self.assertIn("past the cutoff 08:30", r.stdout)

    def test_the_cutoff_is_an_option(self):
        w = self.work()
        r = self.run_chain(w, "--cutoff", "07:00", clock="2026-12-03T07:10:00+01:00")
        self.assertEqual(r.returncode, 5, r.stdout + r.stderr)
        r = self.run_chain(w, "--cutoff", "09:30", clock="2026-12-03T08:40:00+01:00")
        self.assertEqual(r.returncode, 0, r.stdout[-2000:] + r.stderr[-2000:])

    def test_a_settings_mismatch_on_resume_is_refused(self):
        w = self.work()
        self.run_chain(w, "--clock-speed", "20", clock="2026-12-03T08:29:40+01:00", STUB_BATCH_S="1.5")
        mp = w / "line_j" / "answers" / "baseline.meta.json"
        m = json.loads(mp.read_text())
        m["settings"]["batch"] = 16                       # as if the first night had run at another batch size
        mp.write_text(json.dumps(m))
        n = len(calls(w))
        r = self.run_chain(w, clock="2026-12-03T23:10:00+01:00")
        self.assertEqual(r.returncode, 6, r.stdout + r.stderr)
        self.assertIn("a resume with other settings is refused; differs: batch", r.stdout + r.stderr)
        self.assertEqual(len(calls(w)), n)
        # m8_gen's own settings file refuses too (its exit 3 is the chain's exit 6)
        m["settings"]["batch"] = 8
        mp.write_text(json.dumps(m))
        sp = w / "line_j" / "answers" / "baseline.jsonl.settings.json"
        s = json.loads(sp.read_text())
        s["seed"] = 7
        sp.write_text(json.dumps(s))
        r = self.run_chain(w, clock="2026-12-03T23:10:00+01:00")
        self.assertEqual(r.returncode, 6, r.stdout + r.stderr)
        self.assertIn("m8_gen refused", r.stdout)
        self.assertEqual(len(calls(w)), n)

    # ---------------------------------------------------------------- line I's outputs
    def test_j0_runs_when_line_i_failed_and_j1_waits(self):
        w = self.work(line_i=False)
        r = self.run_chain(w, pins=False)
        self.assertEqual(r.returncode, 4, r.stdout[-3000:] + r.stderr[-3000:])
        self.assertTrue((w / "line_j" / "answers" / "baseline.done").exists())
        self.assertFalse((w / "line_j" / "answers" / "dpo_bf16.jsonl").exists())
        self.assertIn("line I's marker", r.stdout)
        self.assertEqual({c["model"] for c in calls(w)}, {"re_model"})

    # ---------------------------------------------------------------- B232: line I's line_i_e<E>.done decides J1 to J4
    def test_an_arm_not_ready_in_line_i_is_skipped_and_the_next_runs(self):
        w = self.work()
        (w / f"line_i_e{E}.done").write_text(json.dumps({"done": True, "epochs": E, "line_j_arms": {
            "DPO-BF16": False, "control-BF16": True, "DPO-4": True}}))          # J1 not ready, J4's name absent
        d = self.run_chain(w, "--dry-run")
        self.assertEqual(d.returncode, 0, d.stdout + d.stderr)
        self.assertIn("SKIPPED (not ready in line I, B232): J1: not ready in line I", d.stdout)
        self.assertIn("SKIPPED (not ready in line I, B232): J4: not ready in line I", d.stdout)
        r = self.run_chain(w)
        self.assertEqual(r.returncode, 4, r.stdout[-3000:] + r.stderr[-3000:])
        order = []
        for c in calls(w):
            if not order or order[-1] != c["model"]:
                order.append(c["model"])
        self.assertEqual(order, ["re_model", f"ctl_e{E}", f"dpo_e{E}-4bit"])
        ans = w / "line_j" / "answers"
        for arm in ("baseline", "ctl_bf16", "dpo_4bit"):
            self.assertTrue((ans / f"{arm}.done").exists(), arm)
        for arm in ("dpo_bf16", "ctl_4bit"):
            self.assertFalse((ans / f"{arm}.jsonl").exists(), arm)
            self.assertFalse((ans / f"{arm}.meta.json").exists(), arm)
        self.assertFalse((w / "line_j" / "line_j.done").exists())
        st = [(s["step"], s["state"], s["summary"]) for s in self.steps(w)]
        self.assertEqual([x[:2] for x in st], [("J0", "done"), ("J1", "skipped"), ("J2", "done"), ("J3", "done"), ("J4", "skipped"),
                                               ("end", "stopped")])
        self.assertEqual((st[1][2], st[4][2]), ("not ready in line I", "not ready in line I"))
        self.assertIn("DPO-BF16: false", self.steps(w)[1]["note"])
        self.assertIn("control-4: null", self.steps(w)[4]["note"])
        hb = (w / "HEARTBEAT.md").read_text()
        self.assertIn("m8_line_j: J1 dpo_bf16 skipped: not ready in line I", hb)
        self.assertIn("m8_line_j: J4 ctl_4bit skipped: not ready in line I", hb)
        self.assertIn("ended without line_j.done: skipped, not ready in line I: J1 J4", hb)
        self.assertEqual(json.loads((w / "status.json").read_text())["state"], "STOPPED")
        n = subprocess.run([str(PY), str(LIBF), "notice", "--work", str(w)], cwd=ROOT, env=env(self.home, w), capture_output=True,
                           text=True, timeout=60)
        self.assertEqual(n.returncode, 0, n.stderr)
        self.assertIn("J1 dpo_bf16: skipped, not ready in line I", n.stdout)
        self.assertIn("J4 ctl_4bit: skipped, not ready in line I", n.stdout)
        self.assertIn("J2 ctl_bf16: done", n.stdout)
        # the --pin override still applies on top of a ready arm
        w2 = self.work()
        (w2 / f"line_i_e{E}.done").write_text(json.dumps({"done": True, "line_j_arms": {**READY, "DPO-BF16": False}}))
        r = subprocess.run([BASH, str(SCRIPT), "--epochs", str(E), "--pin", f"J0={w2.pins['J0']}", "--pin", "J2=" + "a" * 64,
                            "--night-start", "21:00", "--rehearse", "--work", str(w2), "--stub-bin", str(w2 / "stub_gen.py"),
                            "--stub-rows", str(w2 / "stub_rows.py"), "--plant-clock", "2026-12-03T23:30:00+01:00"],
                           cwd=ROOT, env=env(self.home, w2), capture_output=True, text=True, timeout=240)
        self.assertEqual(r.returncode, 6, r.stdout + r.stderr)
        self.assertIn("J1 dpo_bf16: skipped, not ready in line I", r.stdout)
        self.assertIn("differs from --pin", r.stdout)

    def test_no_line_i_done_is_todays_missing_output_and_j0_still_runs(self):
        w = self.work()
        (w / f"line_i_e{E}.done").unlink()
        r = self.run_chain(w)
        self.assertEqual(r.returncode, 4, r.stdout[-3000:] + r.stderr[-3000:])
        self.assertTrue((w / "line_j" / "answers" / "baseline.done").exists())
        self.assertEqual({c["model"] for c in calls(w)}, {"re_model"})
        self.assertIn(f"not started: J1: line I's marker {w / f'line_i_e{E}.done'} is missing", r.stdout)
        self.assertFalse((w / "line_j" / "answers" / "dpo_bf16.jsonl").exists())
        d = self.run_chain(w, "--dry-run")
        self.assertEqual(d.returncode, 0, d.stdout + d.stderr)
        self.assertEqual(d.stdout.count("NOT READY: not started: J"), 4)

    # ---------------------------------------------------------------- B232: the swap rule
    STALE = {"free_gib": 486, "swap_gb": 6.83, "pageouts": 47304, "swapouts": 2125219}

    def test_swap_rule_stale_ok_is_passed_to_every_gate_and_recorded(self):
        w = self.work()
        (w / "stub_mem.json").write_text(json.dumps(self.STALE))
        r = self.run_chain(w, "--swap-rule", "stale-ok")
        self.assertEqual(r.returncode, 0, r.stdout[-3000:] + r.stderr[-3000:])
        clog = (w / "logs" / "m8_line_j.log").read_text()
        self.assertEqual(clog.count("[swap] stale-ok rule (B232): read 1 swap 6.83 GB, Pageouts 47304, Swapouts 2125219"), 5)
        self.assertEqual(clog.count("need 150 + 30 = 180 GiB; outcome: go (stale swap)"), 5)
        start = [l for l in (w / "HEARTBEAT.md").read_text().splitlines() if "m8_line_j: started" in l]
        self.assertEqual(len(start), 1)
        self.assertIn("swap rule stale-ok (B232)", start[0])
        for s in self.steps(w):
            self.assertIn("swap rule stale-ok (B232)", s["note"])

    def test_without_the_swap_rule_the_old_refusal_stands(self):
        w = self.work()
        (w / "stub_mem.json").write_text(json.dumps(self.STALE))
        r = self.run_chain(w)
        self.assertEqual(r.returncode, 2, r.stdout[-3000:] + r.stderr[-3000:])
        self.assertIn("REFUSED: swap used 6.83 GB, at least 1 GB; nothing was started", r.stdout + r.stderr)
        self.assertNotIn("[swap]", r.stdout + r.stderr)
        self.assertEqual(calls(w), [])
        self.assertNotIn("swap rule", (w / "HEARTBEAT.md").read_text())
        r = self.run_chain(w, "--swap-rule", "loose")
        self.assertEqual(r.returncode, 6, r.stdout + r.stderr)
        self.assertIn("--swap-rule is strict or stale-ok", r.stderr)

    def test_j1_to_j4_refuse_without_markers_or_with_a_pin_mismatch(self):
        w = self.work(markers=False)
        r = self.run_chain(w)
        self.assertEqual(r.returncode, 4, r.stdout + r.stderr)
        self.assertEqual({c["model"] for c in calls(w)}, {"re_model"})
        # a marker whose tree hash is not the folder's
        w2 = self.work()
        Path(str(w2 / "fused" / f"dpo_e{E}") + ".done").write_text(json.dumps({"done": True, "tree_hash": "0" * 64}))
        r = self.run_chain(w2, pins=False)
        self.assertEqual(r.returncode, 6, r.stdout + r.stderr)
        self.assertIn("refused", r.stdout)
        self.assertFalse((w2 / "line_j" / "answers" / "dpo_bf16.jsonl").exists())
        # a --pin that differs from the marker
        w3 = self.work()
        r = subprocess.run([BASH, str(SCRIPT), "--epochs", str(E), "--pin", f"J0={w3.pins['J0']}", "--pin", "J1=" + "a" * 64,
                            "--night-start", "21:00", "--rehearse", "--work", str(w3), "--stub-bin", str(w3 / "stub_gen.py"),
                            "--stub-rows", str(w3 / "stub_rows.py"), "--plant-clock", "2026-12-03T23:30:00+01:00"],
                           cwd=ROOT, env=env(self.home, w3), capture_output=True, text=True, timeout=240)
        self.assertEqual(r.returncode, 6, r.stdout + r.stderr)
        self.assertIn("differs from --pin", r.stdout)
        # a folder changed after its marker (the live tree hash differs from the pin)
        w4 = self.work()
        (w4 / "exports" / f"ctl_e{E}-4bit" / "model.safetensors").write_bytes(b"changed")
        r = self.run_chain(w4)
        self.assertEqual(r.returncode, 6, r.stdout + r.stderr)
        self.assertEqual([c for c in calls(w4) if c["model"] == f"ctl_e{E}-4bit"], [])
        self.assertTrue((w4 / "line_j" / "answers" / "dpo_4bit.done").exists())

    def test_j0_refuses_a_changed_re_folder(self):
        w = self.work()
        (w / "re_model" / "extra.json").write_text("{}")
        r = self.run_chain(w)
        self.assertEqual(r.returncode, 6, r.stdout + r.stderr)
        self.assertEqual(calls(w), [])

    # ---------------------------------------------------------------- the gates
    def test_gates_other_job_server_busy_memory_lock(self):
        w = self.work()
        r = self.run_chain(w, "--plant-other-job")
        self.assertEqual(r.returncode, 2, r.stdout + r.stderr)
        self.assertIn("another job runs", r.stdout)
        self.assertEqual(calls(w), [])
        subprocess.run([str(PY), "scripts/m8_night2_lib.py", "stub-status", "init", "--file", str(w / "stub_status.json"),
                        "--foreign-active"], cwd=ROOT, check=True)
        r = self.run_chain(w)
        self.assertEqual(r.returncode, 2, r.stdout + r.stderr)
        self.assertIn("the server or the memory is not free", r.stdout)
        subprocess.run([str(PY), "scripts/m8_night2_lib.py", "stub-status", "init", "--file", str(w / "stub_status.json")],
                       cwd=ROOT, check=True)
        (w / "stub_mem.json").write_text(json.dumps({"free_gib": 120, "swap_gb": 0.2}))
        r = self.run_chain(w)
        self.assertEqual(r.returncode, 2, r.stdout + r.stderr)
        self.assertEqual(calls(w), [])
        (w / "stub_mem.json").write_text(json.dumps({"free_gib": 480, "swap_gb": 0.2}))
        # a loaded model of another client counts against the room and is never unloaded
        subprocess.run([str(PY), "scripts/m8_night2_lib.py", "stub-status", "init", "--file", str(w / "stub_status.json"),
                        "--loaded", "Other-Model-oQ4"], cwd=ROOT, check=True)
        (w / "stub_room.json").write_text(json.dumps({"memsize_gib": 512, "cap_gib": 432.3, "model_gib": {"Other-Model-oQ4": 400}}))
        r = self.run_chain(w)
        self.assertEqual(r.returncode, 2, r.stdout + r.stderr)
        self.assertIn("Other-Model-oQ4", (w / "stub_status.json").read_text())
        self.assertEqual(calls(w), [])
        (w / "stub_room.json").write_text(json.dumps({"memsize_gib": 512, "cap_gib": 432.3, "model_gib": {}}))
        subprocess.run([str(PY), "scripts/m8_night2_lib.py", "stub-status", "init", "--file", str(w / "stub_status.json")],
                       cwd=ROOT, check=True)
        # the lock: a live holder refuses
        holder = subprocess.Popen(["sleep", "30"])
        try:
            (w / "line_j").mkdir(exist_ok=True)
            (w / "line_j" / "line_j.lock").write_text(f"{holder.pid} x\n")
            r = self.run_chain(w)
            self.assertEqual(r.returncode, 2, r.stdout + r.stderr)
            self.assertIn("another line J chain runs", r.stderr)
        finally:
            holder.kill()
            holder.wait()
        r = self.run_chain(w)              # a stale lock is removed
        self.assertEqual(r.returncode, 0, r.stdout[-2000:] + r.stderr[-2000:])

    # ---------------------------------------------------------------- the denominator
    def test_missing_empty_and_truncated_answers_are_counted(self):
        w = self.work()
        r = self.run_chain(w, STUB_SKIP="t-005", STUB_EMPTY="t-001", STUB_TRUNC="t-003")
        self.assertEqual(r.returncode, 1, r.stdout[-2000:] + r.stderr[-2000:])        # m8_gen incomplete (exit 1) twice: the conductor
        m = self.meta(w, "baseline")
        c = m["counts"]
        self.assertEqual((c["missing"], c["missing_ids"], c["empty"], c["truncated"], c["n"]), (1, ["t-005"], 1, 1, N_BASE))
        self.assertEqual(m["state"], "partial")
        self.assertEqual(len(m["sessions"]), 2)
        self.assertIn("J0 failed twice (exit 1", r.stdout)
        self.assertEqual(self.steps(w)[-1]["rc"], 1)
        self.assertFalse((w / "line_j" / "answers" / "baseline.done").exists())

    def test_an_arm_with_every_row_but_no_m8_gen_marker_is_done(self):
        w = self.work()
        r = self.run_chain(w, STUB_NO_DONE="1")
        self.assertEqual(r.returncode, 0, r.stdout[-2000:] + r.stderr[-2000:])
        m = self.meta(w, "baseline")
        self.assertEqual((m["state"], m["m8_gen_done"], m["counts"]["missing"]), ("done", False, 0))

    def test_the_final_batch_after_the_cutoff_is_not_stopped(self):
        w = self.work()
        # 8 baseline cases, one batch: it begins before the cutoff and ends after it; as the final batch it is not stopped
        (w / "baseline_ids.txt").write_text("".join(f"t-{k:03d}\n" for k in range(1, 9)))
        r = self.run_chain(w, "--clock-speed", "20", clock="2026-12-03T08:29:40+01:00", STUB_BATCH_S="1.5")
        self.assertEqual(r.returncode, 5, r.stdout[-2000:] + r.stderr[-2000:])        # J0 complete; J1's gate is past the cutoff
        self.assertTrue((w / "line_j" / "answers" / "baseline.done").exists())
        self.assertIsNone(self.meta(w, "baseline")["sessions"][0]["stopped_by"])

    def test_counts_unit(self):
        w = self.work()
        a = type("A", (), {"work": str(w), "epochs": str(E), "model": [], "marker": [], "pin": []})()
        lay = LJ.Layout(a)
        lay.ans.mkdir(parents=True)
        base = lay.wanted("J0")
        wr(lay.out("J0"), [{"id": base[0], "answer": "x", "prompt_tokens": 3, "gen_tokens": 2, "truncated": True},
                           {"id": base[1], "answer": "", "empty": True, "prompt_tokens": 3, "gen_tokens": 0},
                           {"id": base[2], "answer": "y", "error": "boom", "prompt_tokens": 1, "gen_tokens": 1}])
        c = LJ.counts(lay, "J0")
        self.assertEqual((c["n"], c["answered"], c["missing"], c["empty"], c["errored"], c["truncated"]),
                         (N_BASE, 3, N_BASE - 3, 1, 1, 1))
        self.assertEqual((c["prompt_tokens"], c["gen_tokens"]), (7, 3))

    def test_the_watch_reads_real_m8_gen_lines(self):
        """The watch's patterns against a real m8_gen answer log (ids and token counts only), where one exists (runs/ is git-ignored)."""
        logs = [p for p in (ROOT / "runs/m8/logs/b211_re_4bit.log", ROOT / "runs/m8/logs/m8_night4b_f2.log") if p.exists()]
        if not logs:
            self.skipTest("no real m8_gen answer log here")
        for p in logs:
            lines = p.read_text(errors="replace").splitlines()
            items = [l for l in lines if l.startswith("item ")]
            batches = [i for i, l in enumerate(lines) if l.startswith("batch ")]
            self.assertTrue(items and batches and all(LJ.ITEM_RE.match(l) for l in items), p)
            self.assertTrue(any(LJ.TODO_RE.match(l) for l in lines) and any(l.startswith("gen loaded") for l in lines), p)
            for i in batches:
                ids = LJ.BATCH_RE.match(lines[i]).group(3).split(",")
                after = [LJ.ITEM_RE.match(x).group(1) for x in lines[i + 1:i + 1 + len(ids)] if LJ.ITEM_RE.match(x)]
                self.assertEqual(after, ids, p)

    def test_tree_hash_is_night_2s_rule(self):
        w = self.work()
        r = subprocess.run([str(PY), "scripts/m8_night2_lib.py", "tree-hash", "--dir", str(w / "re_model")], cwd=ROOT,
                           capture_output=True, text=True, timeout=60)
        self.assertEqual(r.stdout.split()[0], LJ.tree_hash(w / "re_model")[0])

    # ---------------------------------------------------------------- the plan, the notice
    def test_dry_run_prints_every_arms_command_and_writes_nothing(self):
        w = self.work()
        before = sorted(p.relative_to(w) for p in w.rglob("*"))
        r = subprocess.run([BASH, str(SCRIPT), *self.args(w), "--dry-run", "--night-start", "21:00", "--rehearse", "--work", str(w),
                            "--stub-bin", str(w / "stub_gen.py"), "--stub-rows", str(w / "stub_rows.py")], cwd=ROOT,
                           env=env(self.home, w), capture_output=True, text=True, timeout=120)
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertEqual(r.stdout.count("  command: "), 5)
        for s in LJ.STEPS:
            self.assertIn(f"--out {w}/line_j/answers/{LJ.ARM[s][0]}.jsonl --batch 8", r.stdout.replace(str(self.home), "~"))
        self.assertIn("a start at 04:00", r.stdout)
        self.assertEqual(sorted(p.relative_to(w) for p in w.rglob("*")), before)

    def test_timeline_and_cutoff_arithmetic(self):
        t = LJ.timeline(LJ.at_time("04:00"), [("J0", 100, "4bit"), ("J1", 250, "bf16"), ("J2", 250, "bf16"), ("J3", 250, "4bit"),
                                               ("J4", 250, "4bit")], LJ.at_time("08:30"))
        self.assertEqual([x[0] for x in t], ["J0", "J1", "J2", "J3", "J4"])
        self.assertIsNone(t[0][3])
        self.assertIsNotNone(t[2][3])                       # J2 is cut by the cutoff
        self.assertTrue(0 < t[2][3] < 250 and t[2][3] % 8 == 0)
        self.assertEqual((t[3][3], t[4][3]), (0, 0))        # J3 and J4: next night

    def test_notice_after_a_cutoff_says_resume_and_holds_no_answer_text(self):
        w = self.work()
        self.run_chain(w, "--clock-speed", "20", clock="2026-12-03T08:29:40+01:00", STUB_BATCH_S="1.5")
        n = subprocess.run([str(PY), str(LIBF), "notice", "--work", str(w)], cwd=ROOT, env=env(self.home, w), capture_output=True,
                           text=True, timeout=60)
        self.assertEqual(n.returncode, 0, n.stderr)
        self.assertIn("Resume next night", n.stdout)
        self.assertIn("J0 baseline: partial; 8 of 12 answered, missing 4", n.stdout)
        self.assertIn("J1 dpo_bf16: not started", n.stdout)
        self.assertNotIn(ANSWER_MARK, n.stdout)


@unittest.skipUnless(PY.exists() and LAUNCHER.exists() and NOTIFY.exists(), "the launcher and notice are in work/m8/line_j/")
class TestLauncherAndNotice(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.home = Path(self.tmp.name) / "home"
        self.home.mkdir()
        self.out = Path(self.tmp.name) / "out"
        self.out.mkdir()
        subprocess.run([str(PY), "scripts/m8_night2_lib.py", "stub-status", "init", "--file", str(self.out / "stub.json")], cwd=ROOT,
                       check=True)

    def tearDown(self):
        self.tmp.cleanup()

    def test_launcher_dry_prints_the_chain_and_runs_nothing(self):
        w = make_work(Path(self.tmp.name) / "w")
        cmd = [BASH, str(LAUNCHER), "--epochs", str(E), "--pin", f"J0={w.pins['J0']}", "--dry", "--stub-status", str(self.out / "stub.json"),
               "--hb", str(self.out / "HEARTBEAT.md"), "--work", str(w), "--stub-bin", str(w / "stub_gen.py"), "--stub-rows",
               str(w / "stub_rows.py"), "--now", "23:40"]
        r = subprocess.run(cmd, cwd=ROOT, env=env(self.home, w), capture_output=True, text=True, timeout=180)
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertIn("step 3: night start 23:40", r.stdout)
        self.assertIn("w84-foreign exit 0", r.stdout)
        self.assertGreaterEqual(r.stdout.count("command: "), 5)
        self.assertIn("replaced by a print", r.stdout)
        self.assertNotIn("swap rule", r.stdout)
        self.assertEqual(calls(w), [])
        self.assertFalse((w / "line_j" / "answers").exists())
        r = subprocess.run(cmd + ["--swap-rule", "stale-ok"], cwd=ROOT, env=env(self.home, w), capture_output=True, text=True,
                           timeout=180)                                                              # B232
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertIn("    [plan] swap rule stale-ok (B232): every train-gate call gets --swap-rule stale-ok", r.stdout)
        self.assertIn("--swap-rule stale-ok --cutoff 08:30 --night-start 23:40 --start-at 23:40", r.stdout)
        self.assertIn("swap rule stale-ok (B232)", (self.out / "HEARTBEAT.md").read_text())
        self.assertEqual(calls(w), [])
        r = subprocess.run(cmd + ["--swap-rule", "loose"], cwd=ROOT, env=env(self.home, w), capture_output=True, text=True, timeout=60)
        self.assertEqual(r.returncode, 2, r.stdout + r.stderr)
        self.assertIn("--swap-rule is strict or stale-ok", r.stderr)

    def test_launcher_refuses_test_flags_without_dry_and_a_foreign_pid(self):
        r = subprocess.run([BASH, str(LAUNCHER), "--hb", "x"], cwd=ROOT, capture_output=True, text=True, timeout=30)
        self.assertEqual(r.returncode, 2)
        w = make_work(Path(self.tmp.name) / "w2")
        p = subprocess.Popen(["sleep", "30"])
        try:
            cmd = [BASH, str(LAUNCHER), "--epochs", str(E), "--pin", f"J0={w.pins['J0']}", "--wait-pid", str(p.pid), "--dry",
                   "--stub-status", str(self.out / "stub.json"), "--hb", str(self.out / "HEARTBEAT.md"), "--work", str(w), "--stub-bin",
                   str(w / "stub_gen.py"), "--stub-rows", str(w / "stub_rows.py")]
            r = subprocess.run(cmd, cwd=ROOT, env=env(self.home, w), capture_output=True, text=True, timeout=60)
            self.assertEqual(r.returncode, 2, r.stdout + r.stderr)
            self.assertIn("not line I's or night 6's", r.stdout)
        finally:
            p.kill()
            p.wait()

    def test_notify_dry_builds_the_notice(self):
        w = make_work(Path(self.tmp.name) / "w3")
        r = subprocess.run([BASH, str(SCRIPT), "--epochs", str(E), "--pin", f"J0={w.pins['J0']}"] +
                           sum((["--pin", f"{s}={w.pins[s]}"] for s in ("J1", "J2", "J3", "J4")), []) +
                           ["--night-start", "21:00", "--rehearse", "--work", str(w), "--stub-bin", str(w / "stub_gen.py"),
                            "--stub-rows", str(w / "stub_rows.py"), "--plant-clock", "2026-12-03T23:30:00+01:00"],
                           cwd=ROOT, env=env(self.home, w), capture_output=True, text=True, timeout=240)
        self.assertEqual(r.returncode, 0, r.stdout[-2000:] + r.stderr[-2000:])
        p = subprocess.Popen(["sleep", "0.1"])
        p.wait()                    # an ended launcher (reaped: a zombie would still answer kill -0)
        n = subprocess.run([BASH, str(NOTIFY), str(p.pid), "--dry", str(w)], cwd=ROOT, env=env(self.home, w), capture_output=True,
                           text=True, timeout=60)
        self.assertEqual(n.returncode, 0, n.stdout + n.stderr)
        body = (w / "line_j_notice.md").read_text()
        self.assertIn("all five arms done", body)
        self.assertIn("J4 ctl_4bit: done; 20 of 20 answered, missing 0", body)
        self.assertNotIn(ANSWER_MARK, body)
        self.assertIn("--body-file", n.stdout)


if __name__ == "__main__":
    unittest.main()
