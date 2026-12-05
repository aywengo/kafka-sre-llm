"""B249: scripts/m8_dwq.py, DWQ-4 and DWQ-2 with the step-level resume (W80). Contract: runs/m8/reports/b247_line_mn_contract.md 2.3.

Three parts:
  Args   in-process, no mlx: the fixed values, the refused flags and argparse errors exit 6; --dry-run imports no mlx and writes
         nothing; the H-17 pin is night 3's.
  Stub   subprocesses of the stub (no mlx): the data, targets and distill records and lines; partial targets completed; a foreign or
         stale targets folder, a changed checkpoint meta, an existing .partial and targets without targets.done refused; the
         once-per-folder --stub-fail / --stub-watchdog / --stub-sigterm-at; --until saves and exits 5, and the rerun resumes.
  Tiny   the real path on the CPU (work/m8/venv; every subprocess sets mx.set_default_device(mx.cpu)) on a tiny random gemma4
         (hidden 64, 6 layers; B236's) with the master's tokenizer files (symlinks, read only): the data split equals dwq's own
         load_data; partial targets are completed byte-equal to a straight pass, and distill refuses them before targets.done
         (dwq's has_targets hazard); the resume after a SIGTERM to the guard and after the guard's own SIGTERM (its stall timer)
         equals the straight run within 1e-6 (the export's tensors and the final checkpoint's params and Adam state); the exports'
         config reads b / 64 / affine at 4 and 2 bits; the 250 GB watchdog's exit 9; real and stub records have the same keys.
Nothing is written to the real ledger, HEARTBEAT, runs or work folders: every path is a temporary folder.
Run:  .venv/bin/python -m unittest tests.test_m8_dwq -v
"""
import contextlib
import io
import json
import os
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import textwrap
import time
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SCRIPTS = ROOT / "scripts"
sys.path.insert(0, str(SCRIPTS))
import m8_dwq as D  # noqa: E402  (stdlib and numpy at import; mlx only inside the real paths)

DWQ = SCRIPTS / "m8_dwq.py"
GUARD = SCRIPTS / "run_guarded.py"
PY = sys.executable
VENV = ROOT / "work/m8/venv/bin/python"
TOKDIR = ROOT / "work/m8/fused/dpo_e2"
TOKFILES = ("tokenizer.json", "tokenizer_config.json", "chat_template.jinja", "generation_config.json")
HAVE = VENV.exists() and all((TOKDIR / f).exists() for f in TOKFILES)
SECRET = "ROWTEXT-MUST-NOT-LEAK"

CPU = textwrap.dedent('''
    import sys
    import mlx.core as mx
    mx.set_default_device(mx.cpu)
    mx.device_info = lambda *a, **k: {}          # the CPU device: no wired limit is set
''')
# the runner with H-17's pin patched to the fixture rows (the tests' only change to the script's behaviour)
RUNNER = CPU + textwrap.dedent('''
    sys.path.insert(0, sys.argv.pop(1))
    import m8_dwq as D
    D.ROWS_SHA = sys.argv.pop(1)
    sys.exit(D.main(sys.argv[1:]))
''')
MAKE_TINY = CPU + textwrap.dedent('''
    import json
    from pathlib import Path
    from mlx.utils import tree_flatten
    from mlx_lm.models import gemma4
    out, tokdir = Path(sys.argv[1]), Path(sys.argv[2])
    TEXT = dict(model_type="gemma4_text", hidden_size=64, num_hidden_layers=6, intermediate_size=128, num_attention_heads=4,
        head_dim=16, global_head_dim=32, num_key_value_heads=2, num_global_key_value_heads=1, num_kv_shared_layers=0,
        hidden_size_per_layer_input=0, vocab_size=262144, vocab_size_per_layer_input=262144, sliding_window=8,
        layer_types=["sliding_attention"]*5 + ["full_attention"], attention_k_eq_v=True, use_double_wide_mlp=False,
        tie_word_embeddings=True, bos_token_id=2, eos_token_id=1, pad_token_id=0, final_logit_softcapping=30.0)
    CFG = {"model_type": "gemma4", "text_config": TEXT, "vocab_size": 262144, "eos_token_id": [1, 106, 50]}
    mx.random.seed(0)
    m = gemma4.Model(gemma4.ModelArgs.from_dict(CFG)); mx.eval(m.parameters())
    out.mkdir(parents=True)
    mx.save_safetensors(str(out / "model.safetensors"), dict(tree_flatten(m.parameters())), metadata={"format": "mlx"})
    json.dump(CFG, open(out / "config.json", "w"))
    for f in ("tokenizer.json", "tokenizer_config.json", "chat_template.jinja", "generation_config.json"):
        (out / f).symlink_to(Path(tokdir) / f)
''')
# dwq's own load_data, called the way dwq.main calls it, against the manifest's prediction
DWQ_SPLIT = CPU + textwrap.dedent('''
    import json, hashlib
    import numpy as np
    from mlx_lm.utils import load_tokenizer
    import mlx_lm.quant.dwq as dwq
    tok, hf, man = sys.argv[1], sys.argv[2], json.load(open(sys.argv[3]))
    np.random.seed(0); mx.random.seed(0)
    train, valid = dwq.load_data(load_tokenizer(tok), hf, man["num_samples"], man["max_seq_length"], num_valid_samples=man["num_valid"])
    h = lambda t: hashlib.sha256(json.dumps([int(x) for x in t]).encode()).hexdigest()
    print(json.dumps({"train": [h(t) for t, _ in train], "valid": [h(t) for t, _ in valid]}))
''')
# mlx_lm loads an export and runs it: the quantized layers' bits, group size and mode, and finite logits
LOAD = CPU + textwrap.dedent('''
    import json
    import mlx.nn as nn
    from mlx_lm import load
    model, tok = load(sys.argv[1])
    logits = model(mx.array([[2, 10, 20, 30]]))
    mx.eval(logits)
    q = [m for _, m in model.named_modules() if isinstance(m, (nn.QuantizedLinear, nn.QuantizedEmbedding))]
    print(json.dumps({"shape": list(logits.shape), "n_quantized": len(q), "bits": sorted({m.bits for m in q}),
                      "group_size": sorted({m.group_size for m in q}), "mode": sorted({getattr(m, "mode", "affine") for m in q}),
                      "finite": bool(mx.isfinite(logits.astype(mx.float32)).all().item()), "tokenizer": tok is not None}))
''')
# max abs difference over every tensor of the safetensors files two folders share (cast to float32)
COMPARE = CPU + textwrap.dedent('''
    import json
    from pathlib import Path
    a, b = Path(sys.argv[1]), Path(sys.argv[2])
    names = sorted(p.name for p in a.glob("*.safetensors"))
    assert names == sorted(p.name for p in b.glob("*.safetensors")), "file names differ"
    worst, n, keys_equal = 0.0, 0, True
    for name in names:
        x, y = mx.load(str(a / name)), mx.load(str(b / name))
        keys_equal &= sorted(x) == sorted(y)
        for k in x:
            d = mx.abs(x[k].astype(mx.float32) - y[k].astype(mx.float32)).max().item()
            worst, n = max(worst, d), n + 1
    print(json.dumps({"max_abs": worst, "n_tensors": n, "files": len(names), "keys_equal": keys_equal}))
''')


def env_clean(extra=None):
    e = {k: v for k, v in os.environ.items() if not k.startswith(("HF_", "TRANSFORMERS_", "GUARD_"))}
    e.update(extra or {})
    return e


def run(cmd, timeout=900, **kw):
    return subprocess.run([str(c) for c in cmd], capture_output=True, text=True, cwd=str(ROOT), env=env_clean(), timeout=timeout, **kw)


def sft_rows(n=8):
    rows = []
    for i in range(n):
        u = f"{SECRET} question {i} about a Kafka cluster. " + "Documentation excerpt about replication and ISR. " * (3 + i)
        rows.append({"id": f"r{i}", "d1": {"keep": True},
                     "messages": [{"role": "system", "content": "You are an SRE assistant."}, {"role": "user", "content": u},
                                  {"role": "assistant", "content": f"{SECRET} answer {i}. Check the broker listeners, then ISR {i}."}]})
    return rows


def lines_of(text, prefix="DWQ "):
    return [l for l in text.splitlines() if l.startswith(prefix)]


def kinds(text):
    """The kinds of DWQ lines: STEP with its phase, and the other fixed prefixes."""
    out = set()
    for l in lines_of(text):
        m = re.match(r"DWQ STEP phase=(\S+) ", l)
        out.add(f"STEP {m.group(1)}" if m else " ".join(l.split()[:2]))
    return out


STEP_RE = re.compile(r"^DWQ STEP phase=(targets-valid|targets-train|distill|valid-initial|valid-final) i=\d+/\d+ tok=\d+ s=[\d.]+"
                     r"( loss=-?[\d.]+(e-?\d+)?)? peak_gb=[\d.]+$")


# ---------------------------------------------------------------- 1. arguments, the pin, the dry run (in-process, no mlx)
class Args(unittest.TestCase):
    def setUp(self):
        self._td = tempfile.TemporaryDirectory(prefix="m8_dwq_args_")
        self.tmp = Path(self._td.name)

    def tearDown(self):
        self._td.cleanup()

    def main(self, argv):
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            rc = D.main(argv)
        return rc, out.getvalue()

    def distill(self, *extra):
        t = self.tmp
        return ["distill", "--model", str(t / "m"), "--data", str(t / "d"), "--targets", str(t / "t"), "--bits", "4",
                "--run", str(t / "r"), "--export", str(t / "x")] + list(extra)

    def test_fixed_values_refused_flags_and_argument_errors_exit_6(self):
        for extra in (["--batch-size", "2"], ["--group-size", "32"], ["--learning-rate", "1e-5"], ["--seed", "1"],
                      ["--max-seq-length", "4096"], ["--keep-last", "1"], ["--save-every", "0"], ["--quantized-model", "q"],
                      ["--pipeline"], ["--trust-remote-code"], ["--targets-only"], ["--no-such-flag"], ["--until", "tomorrow"],
                      ["--stub-fail", "nowhere"], ["--test-pause-after", "distill"]):
            rc, out = self.main(self.distill(*extra))
            self.assertEqual(rc, 6, (extra, out))
            self.assertIn("DWQ REFUSED", out)
        rc, out = self.main(["distill", "--model", "m", "--data", "d", "--targets", "t", "--bits", "3", "--run", "r", "--export", "x"])
        self.assertEqual(rc, 6)
        rc, out = self.main(["targets", "--model", "m", "--data", "d", "--out", "o", "--batch-size", "4"])
        self.assertEqual(rc, 6)
        rc, out = self.main(["data", "--rows", "r", "--out", "o", "--seed", "123"])
        self.assertEqual(rc, 6)
        rc, out = self.main([])
        self.assertEqual(rc, 6)
        self.assertEqual(list(self.tmp.iterdir()), [])

    def test_the_rows_pin_is_h17s(self):
        import m8_night3_lib as N3
        self.assertEqual(D.ROWS_SHA, N3.ROWS_SHA)
        self.assertEqual(D.FIXED, {"batch_size": 1, "group_size": 64, "learning_rate": 1e-6, "seed": 0, "max_seq_length": 8192})
        self.assertEqual((D.MODE, D.TEMPERATURE, D.DTYPE, D.TOPK), ("affine", 2.0, "bfloat16", 1024))

    def test_dry_run_imports_no_mlx_and_writes_nothing(self):
        m = self.tmp / "model"
        m.mkdir()
        for f in ("config.json", "tokenizer.json", "tokenizer_config.json", "model.safetensors"):
            (m / f).write_text("{}")
        before = sorted(str(p) for p in self.tmp.rglob("*"))
        mods = set(sys.modules)
        rc, out = self.main(["distill", "--model", str(m), "--data", str(self.tmp / "d"), "--targets", str(self.tmp / "t"), "--bits",
                             "2", "--run", str(self.tmp / "r"), "--export", str(self.tmp / "x"), "--dry-run"])
        self.assertEqual(rc, 0, out)
        rc2, out2 = self.main(["targets", "--model", str(m), "--data", str(self.tmp / "d"), "--out", str(self.tmp / "t"), "--dry-run"])
        self.assertEqual(rc2, 0, out2)
        self.assertEqual([x for x in set(sys.modules) - mods if x.split(".")[0] in ("mlx", "mlx_lm", "datasets", "transformers")], [])
        self.assertEqual(sorted(str(p) for p in self.tmp.rglob("*")), before)
        for o in (out, out2):
            self.assertIn("DWQ PLAN planned_s=", o)
            self.assertIn("dry run: nothing written, no model loaded", o)
            self.assertNotIn("DWQ END", o)
        self.assertIn("the data step has not run", out)


# ---------------------------------------------------------------- 2. the stub (no mlx): records, refusals, resume
class StubBase(unittest.TestCase):
    def setUp(self):
        self._td = tempfile.TemporaryDirectory(prefix="m8_dwq_stub_")
        self.tmp = Path(self._td.name)
        self.rows = self.tmp / "rows.jsonl"
        self.rows.write_text("".join(json.dumps(r) + "\n" for r in sft_rows(8)))
        self.model = self.tmp / "fused"
        self.model.mkdir()
        (self.model / "config.json").write_text("{}")

    def tearDown(self):
        self._td.cleanup()

    def dwq(self, *args, timeout=120):
        # the fake --model here cannot be quantized: these fast tests take the fake export (the real one: Tiny's stub test)
        fake = ["--stub-fake-export"] if args and args[0] == "distill" else []
        return run([PY, DWQ] + [str(x) for x in args] + ["--stub"] + fake, timeout=timeout)

    def data(self, name="data", n=4):
        r = self.dwq("data", "--rows", self.rows, "--out", self.tmp / name, "--stub-n", n, "--num-valid", 2)
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        return self.tmp / name

    def targets(self, data, out, *extra):
        return self.dwq("targets", "--model", self.model, "--data", data, "--out", out, *extra)

    def distill(self, data, targets, name, bits=4, *extra):
        return self.dwq("distill", "--model", self.model, "--data", data, "--targets", targets, "--bits", bits,
                        "--run", self.tmp / f"{name}_run", "--export", self.tmp / f"{name}_x", "--save-every", 2, *extra)


class Stub(StubBase):
    def test_a_straight_stub_chain_writes_the_records_and_lines(self):
        d = self.data()
        man = json.loads((d / "manifest.json").read_text())
        self.assertEqual((man["num_samples"], man["num_valid"], man["stub"]), (4, 2, True))
        self.assertEqual(sorted(p.name for p in (d / "hf").iterdir()), ["train.jsonl"])
        r = self.targets(d, self.tmp / "t")
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        rec = json.loads((self.tmp / "t/targets.done").read_text())
        self.assertEqual((rec["n_train"], rec["n_valid"]), (4, 2))
        self.assertEqual(len(list((self.tmp / "t/train").glob("*.safetensors"))), 4)
        x = self.distill(d, self.tmp / "t", "a")
        self.assertEqual(x.returncode, 0, x.stdout + x.stderr)
        done = json.loads((self.tmp / "a_x.done").read_text())
        self.assertEqual(done["quantization"], {"bits": 4, "group_size": 64, "mode": "affine"})
        self.assertEqual((done["steps"], done["resumed_from"]), (4, []))
        self.assertEqual(json.loads((self.tmp / "a_x/config.json").read_text())["quantization"]["mode"], "affine")
        for t in (r.stdout, x.stdout):
            for l in lines_of(t):
                if l.startswith("DWQ STEP"):
                    self.assertRegex(l, STEP_RE)
            self.assertIn("DWQ END rc=0", t)
            self.assertNotIn(SECRET, t)
        self.assertEqual(kinds(x.stdout) & {"STEP valid-initial", "STEP distill", "STEP valid-final", "DWQ SAVE", "DWQ VALID"},
                         {"STEP valid-initial", "STEP distill", "STEP valid-final", "DWQ SAVE", "DWQ VALID"})
        self.assertEqual(sorted(int(p.name.split("_")[1]) for p in (self.tmp / "a_run/ckpt").iterdir()), [2, 4])
        again = self.distill(d, self.tmp / "t", "a")                   # done: nothing redone
        self.assertEqual(again.returncode, 0)
        self.assertIn("already done", again.stdout)

    def test_stub_sigterm_until_and_failures_resume_to_the_straight_result(self):
        d = self.data(n=5)
        self.assertEqual(self.targets(d, self.tmp / "t").returncode, 0)
        straight = self.distill(d, self.tmp / "t", "s")
        self.assertEqual(straight.returncode, 0)
        w_straight = json.loads((self.tmp / "s_x/model.safetensors").read_text())["w"]
        # SIGTERM after step 3 (save every 2): step 3 is saved, exit 143; the same command resumes from 3
        r = self.distill(d, self.tmp / "t", "g", 4, "--stub-sigterm-at", 3)
        self.assertEqual(r.returncode, 143, r.stdout)
        self.assertIn("DWQ SAVE step=3", r.stdout)
        r2 = self.distill(d, self.tmp / "t", "g", 4, "--stub-sigterm-at", 3)
        self.assertEqual(r2.returncode, 0, r2.stdout)
        self.assertIn("DWQ RESUME from=3", r2.stdout)
        self.assertEqual(json.loads((self.tmp / "g_x/model.safetensors").read_text())["w"], w_straight)
        self.assertEqual(json.loads((self.tmp / "g_x.done").read_text())["resumed_from"], [3])
        # --until with a fast fake clock: saves the last whole step and exits 5; the rerun without --until finishes
        r = self.distill(d, self.tmp / "t", "u", 4, "--stub-step-s", 0.3, "--fake-now", "2026-12-05T10:00", "--clock-speed", 3600,
                         "--until", "2026-12-05T11:00")
        self.assertEqual(r.returncode, 5, r.stdout)
        self.assertIn("DWQ UNTIL", r.stdout)
        m = re.search(r"last whole step (\d+) is saved", r.stdout)
        if int(m.group(1)) > 0:
            self.assertTrue((self.tmp / f"u_run/ckpt/step_{m.group(1)}/meta.json").exists())
        r2 = self.distill(d, self.tmp / "t", "u")
        self.assertEqual(r2.returncode, 0, r2.stdout)
        self.assertEqual(json.loads((self.tmp / "u_x/model.safetensors").read_text())["w"], w_straight)
        # --stub-watchdog and --stub-fail fire once per folder: exit 9 / 1, then the same command goes on
        r = self.distill(d, self.tmp / "t", "w", 4, "--stub-watchdog", "distill:4")
        self.assertEqual(r.returncode, 9, r.stdout)
        self.assertIn("DWQ WATCHDOG fired (stub)", r.stdout)
        self.assertNotIn("DWQ SAVE step=3", r.stdout)                  # a watchdog saves nothing
        r2 = self.distill(d, self.tmp / "t", "w", 4, "--stub-watchdog", "distill:4")
        self.assertEqual(r2.returncode, 0, r2.stdout)
        self.assertIn("DWQ RESUME from=2", r2.stdout)
        self.assertEqual(json.loads((self.tmp / "w_x/model.safetensors").read_text())["w"], w_straight)
        r = self.distill(d, self.tmp / "t", "f", 4, "--stub-fail", "valid-final")
        self.assertEqual(r.returncode, 1, r.stdout)
        r2 = self.distill(d, self.tmp / "t", "f", 4, "--stub-fail", "valid-final")
        self.assertEqual(r2.returncode, 0, r2.stdout)
        self.assertIn("DWQ RESUME from=5", r2.stdout)
        self.assertEqual(json.loads((self.tmp / "f_x/model.safetensors").read_text())["w"], w_straight)

    def test_stub_times_fails_n_runs_of_the_same_command_then_goes_on(self):
        d = self.data(n=4)
        self.assertEqual(self.targets(d, self.tmp / "t0", "--stub-times", 0).returncode, 6)
        # targets: the watchdog fires on the first two runs (before the first train file), the third run completes
        rs = [self.targets(d, self.tmp / "t", "--stub-watchdog", "targets-train", "--stub-times", 2) for _ in range(3)]
        self.assertEqual([r.returncode for r in rs], [9, 9, 0], [r.stdout for r in rs])
        self.assertIn("run=1/2", rs[0].stdout)
        self.assertIn("run=2/2", rs[1].stdout)
        self.assertEqual(len((self.tmp / "t/.stub_watchdog_targets-train.fired").read_text().splitlines()), 2)
        self.assertTrue((self.tmp / "t/targets.done").exists())
        # distill: --stub-fail at step 3 (save every 2) on two runs: each resumes from step 2 and fails again; the third completes
        rs = [self.distill(d, self.tmp / "t", "n", 4, "--stub-fail", "distill:3", "--stub-times", 2) for _ in range(3)]
        self.assertEqual([r.returncode for r in rs], [1, 1, 0], [r.stdout for r in rs])
        self.assertNotIn("DWQ RESUME", rs[0].stdout)
        for r in rs[1:]:
            self.assertIn("DWQ RESUME from=2", r.stdout)
        done = json.loads((self.tmp / "n_x.done").read_text())
        self.assertEqual((done["steps"], done["resumed_from"]), (4, [2]))
        # without a step: --stub-fail distill fires before the first step that runs, three times with --stub-times 3
        rs = [self.distill(d, self.tmp / "t", "m", 4, "--stub-fail", "distill", "--stub-times", 3) for _ in range(4)]
        self.assertEqual([r.returncode for r in rs], [1, 1, 1, 0], [r.stdout for r in rs])

    def test_a_cut_export_is_moved_aside_and_made_again(self):
        d = self.data(n=4)
        self.assertEqual(self.targets(d, self.tmp / "t").returncode, 0)
        straight = self.distill(d, self.tmp / "t", "s")
        self.assertEqual(straight.returncode, 0, straight.stdout)
        # a run stopped after its last step (saved), and an export cut by a kill: X.partial holds half an export
        r = self.distill(d, self.tmp / "t", "k", 4, "--stub-sigterm-at", 4)
        self.assertEqual(r.returncode, 143, r.stdout)
        part = self.tmp / "k_x.partial"
        part.mkdir()
        (part / "model.safetensors").write_bytes(b"half an export")
        dry = self.distill(d, self.tmp / "t", "k", 4, "--dry-run")
        self.assertEqual(dry.returncode, 0, dry.stdout)
        self.assertIn("moved aside to .partial.<UTC> first", dry.stdout)
        self.assertTrue(part.is_dir())                                                      # the dry run moves nothing
        r2 = self.distill(d, self.tmp / "t", "k")
        self.assertEqual(r2.returncode, 0, r2.stdout)
        self.assertIn("DWQ PARTIAL", r2.stdout)
        self.assertIn("DWQ RESUME from=4", r2.stdout)
        self.assertFalse(part.exists())
        aside = [x for x in self.tmp.iterdir() if re.fullmatch(r"k_x\.partial\.\d{8}T\d{6}Z", x.name)]
        self.assertEqual(len(aside), 1, sorted(x.name for x in self.tmp.iterdir()))
        self.assertEqual((aside[0] / "model.safetensors").read_bytes(), b"half an export")   # kept, nothing deleted
        self.assertEqual(json.loads((self.tmp / "k_x/model.safetensors").read_text())["w"],
                         json.loads((self.tmp / "s_x/model.safetensors").read_text())["w"])
        self.assertTrue(json.loads((self.tmp / "k_x.done").read_text())["done"])

    def test_a_torn_last_manifest_line_is_set_aside_and_recomputed(self):
        d = self.data(n=4)                                                                  # 2 valid, 4 train
        self.assertEqual(self.targets(d, self.tmp / "full").returncode, 0)
        full_sha = json.loads((self.tmp / "full/targets.done").read_text())["manifest_sha256"]

        def cut(name, k):
            r = self.targets(d, self.tmp / name, "--stub-sigterm-at", k)
            self.assertEqual(r.returncode, 143, r.stdout)
            return self.tmp / name, self.tmp / name / "targets_manifest.jsonl"

        # a SIGKILL inside the append of train 1's line: its file is in place, its line torn (no newline, not JSON)
        out, mf = cut("torn", 3)
        torn = b'{"i": 1, "s": 0.0, "sha256": "ab'
        mf.write_bytes(mf.read_bytes() + torn)
        (out / "train" / "0000000001.safetensors").write_bytes(b"its file, renamed before the line")
        r = self.targets(d, out)
        self.assertEqual(r.returncode, 0, r.stdout)
        self.assertIn("DWQ TORN", r.stdout)
        self.assertIn("listed=3 deleted_unlisted=1", r.stdout)
        aside = list(out.glob("targets_manifest.jsonl.torn.*"))
        self.assertEqual(len(aside), 1)
        self.assertEqual(aside[0].read_bytes(), torn)                                       # kept
        self.assertEqual(json.loads((out / "targets.done").read_text())["manifest_sha256"], full_sha)
        for raw in mf.read_text().splitlines():
            json.loads(raw)
        for split in ("valid", "train"):
            for f in sorted((self.tmp / "full" / split).iterdir()):
                self.assertEqual(f.read_bytes(), (out / split / f.name).read_bytes(), f.name)
        # a whole last line whose newline was cut: kept (listed), the newline added before the next line
        out, mf = cut("nonl", 3)
        mf.write_bytes(mf.read_bytes().rstrip(b"\n"))
        r = self.targets(d, out)
        self.assertEqual(r.returncode, 0, r.stdout)
        self.assertNotIn("DWQ TORN", r.stdout)
        self.assertIn("listed=3 deleted_unlisted=0", r.stdout)
        self.assertEqual(json.loads((out / "targets.done").read_text())["manifest_sha256"], full_sha)
        # any other bad line is refused: a bad last line with its newline, and a bad line before the last
        out, mf = cut("badnl", 3)
        mf.write_bytes(mf.read_bytes() + torn + b"\n")
        r = self.targets(d, out)
        self.assertEqual(r.returncode, 6, r.stdout)
        self.assertIn("is not a manifest line", r.stdout)
        out, mf = cut("badmid", 3)
        lines = mf.read_bytes().splitlines(keepends=True)
        mf.write_bytes(lines[0] + b"not json\n" + b"".join(lines[1:]))
        r = self.targets(d, out)
        self.assertEqual(r.returncode, 6, r.stdout)
        self.assertEqual(list(out.glob("targets_manifest.jsonl.torn.*")), [])
        # a complete targets folder with a torn tail is refused, by targets and by distill
        done = self.tmp / "donetorn"
        shutil.copytree(self.tmp / "full", done)
        (done / "targets_manifest.jsonl").write_bytes((done / "targets_manifest.jsonl").read_bytes() + torn)
        self.assertEqual(self.targets(d, done).returncode, 6)
        self.assertEqual(self.distill(d, done, "dt").returncode, 6)

    def test_partial_targets_are_completed_equal_to_a_straight_pass(self):
        d = self.data(n=4)
        self.assertEqual(self.targets(d, self.tmp / "full").returncode, 0)
        r = self.targets(d, self.tmp / "part", "--stub-sigterm-at", 4)       # valid 2, then train 1 and 2: stopped after item 4
        self.assertEqual(r.returncode, 143, r.stdout)
        part = self.tmp / "part"
        self.assertFalse((part / "targets.done").exists())
        self.assertEqual(len(list((part / "train").glob("*.safetensors"))), 2)
        # dwq's has_targets would call this folder complete (a train and a valid file exist): distill refuses it
        x = self.distill(d, part, "early")
        self.assertEqual(x.returncode, 6, x.stdout)
        self.assertIn("no targets.done", x.stdout)
        # a file without its manifest line (a stop between the rename and the line) and a temporary file are deleted first
        (part / "train" / "0000000002.safetensors").write_bytes(b"half")
        (part / "train" / "tmp_0000000003_1.safetensors").write_bytes(b"half")
        r2 = self.targets(d, part, "--stub-sigterm-at", 4)
        self.assertEqual(r2.returncode, 0, r2.stdout)
        self.assertIn("deleted_unlisted=2", r2.stdout)
        for split in ("valid", "train"):
            a = sorted((self.tmp / "full" / split).glob("*.safetensors"))
            b = sorted((part / split).glob("*.safetensors"))
            self.assertEqual([p.name for p in a], [p.name for p in b])
            for x1, x2 in zip(a, b):
                self.assertEqual(x1.read_bytes(), x2.read_bytes())
        self.assertEqual(json.loads((part / "targets.done").read_text())["manifest_sha256"],
                         json.loads((self.tmp / "full/targets.done").read_text())["manifest_sha256"])

    def test_foreign_stale_and_partial_states_are_refused(self):
        d = self.data()
        foreign = self.tmp / "foreign"
        (foreign / "train").mkdir(parents=True)
        (foreign / "train" / "0000000000.safetensors").write_bytes(b"x")
        r = self.targets(d, foreign)
        self.assertEqual(r.returncode, 6)
        self.assertIn("foreign folder", r.stdout)
        self.assertEqual(self.targets(d, self.tmp / "t").returncode, 0)
        other = self.tmp / "other_model"
        other.mkdir()
        (other / "config.json").write_text('{"other": 1}')
        r = self.dwq("targets", "--model", other, "--data", d, "--out", self.tmp / "t")      # a done folder of another master
        self.assertEqual(r.returncode, 6)
        self.assertIn("stale or foreign", r.stdout)
        x = self.dwq("distill", "--model", other, "--data", d, "--targets", self.tmp / "t", "--bits", 4, "--run", self.tmp / "o_run",
                     "--export", self.tmp / "o_x")
        self.assertEqual(x.returncode, 6)
        self.assertIn("source tree hash is not --model's", x.stdout)
        d2 = self.data("data2", n=3)                                                        # another data folder
        x = self.distill(d2, self.tmp / "t", "o2")
        self.assertEqual(x.returncode, 6)
        # a stale, unfinished targets folder (made for another master) is refused, not resumed
        r = self.targets(d, self.tmp / "t2", "--stub-sigterm-at", 1)
        self.assertEqual(r.returncode, 143)
        r = self.dwq("targets", "--model", other, "--data", d, "--out", self.tmp / "t2")
        self.assertEqual(r.returncode, 6)
        self.assertIn("stale targets", r.stdout)
        # a checkpoint whose meta differs (bits written as 2 into a 4-bit run) is refused
        r = self.distill(d, self.tmp / "t", "c", 4, "--stub-sigterm-at", 2)
        self.assertEqual(r.returncode, 143)
        meta_p = self.tmp / "c_run/ckpt/step_2/meta.json"
        meta = json.loads(meta_p.read_text())
        meta_p.write_text(json.dumps({**meta, "bits": 2}))
        r = self.distill(d, self.tmp / "t", "c")
        self.assertEqual(r.returncode, 6)
        self.assertIn("meta differs", r.stdout)
        meta_p.write_text(json.dumps({**meta, "script_sha256": "0" * 64}))
        self.assertEqual(self.distill(d, self.tmp / "t", "c").returncode, 6)
        # an export folder without its .done is refused (an EXPORT.partial is not: test_a_cut_export_...)
        (self.tmp / "e_x").mkdir()
        r = self.distill(d, self.tmp / "t", "e")
        self.assertEqual(r.returncode, 6)
        self.assertIn("exists without", r.stdout)
        self.assertFalse((self.tmp / "e_run").exists())                                     # refused: nothing written
        # step folders none of which is valid: refused, never a silent start from 0
        bad = self.tmp / "b_run/ckpt/step_2"
        bad.mkdir(parents=True)
        (bad / "meta.json").write_text("{}")
        self.assertEqual(self.distill(d, self.tmp / "t", "b").returncode, 6)


# ---------------------------------------------------------------- 3. the real path on the CPU, tiny gemma4
@unittest.skipUnless(HAVE, "needs work/m8/venv and the master's tokenizer files (work/m8/fused/dpo_e2)")
class Tiny(unittest.TestCase):
    STEPS = 4

    @classmethod
    def setUpClass(cls):
        cls.t0 = time.time()
        cls.tmp = Path(tempfile.mkdtemp(prefix="m8_dwq_tiny_"))
        cls.rows = cls.tmp / "rows.jsonl"
        cls.rows.write_text("".join(json.dumps(r) + "\n" for r in sft_rows(8)))
        cls.pin = D.LI.sha_file(cls.rows)
        cls.tiny = cls.tmp / "tiny"
        r = run([VENV, "-I", "-c", MAKE_TINY, cls.tiny, TOKDIR])
        assert r.returncode == 0, r.stderr[-3000:]
        # the probe data run gives the permutation and the row lengths; the real one targets exactly STEPS training rows
        probe = cls.dwq("data", "--rows", cls.rows, "--out", cls.tmp / "probe", "--tokenizer", cls.tiny, "--target-tokens", 1,
                        "--num-valid", 2)
        assert probe.returncode == 0, probe.stdout[-3000:] + probe.stderr[-3000:]
        pm = json.loads((cls.tmp / "probe/manifest.json").read_text())
        cls.target = sum(pm["rows_tokens"][q] - 1 for q in pm["perm"][:cls.STEPS])
        cls.data_run = cls.dwq("data", "--rows", cls.rows, "--out", cls.tmp / "data", "--tokenizer", cls.tiny, "--target-tokens",
                               cls.target, "--num-valid", 2)
        assert cls.data_run.returncode == 0, cls.data_run.stdout[-3000:] + cls.data_run.stderr[-3000:]
        cls.data = cls.tmp / "data"
        cls.t1 = cls.targets(cls.tmp / "T1")
        assert cls.t1.returncode == 0, cls.t1.stdout[-3000:] + cls.t1.stderr[-3000:]
        cls.e1 = cls.distill("E1")
        assert cls.e1.returncode == 0, cls.e1.stdout[-3000:] + cls.e1.stderr[-3000:]

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.tmp, ignore_errors=True)

    @classmethod
    def dwq_cmd(cls, *args):
        return [VENV, "-I", "-c", RUNNER, SCRIPTS, cls.pin] + [str(x) for x in args] + ["--mem-report-s", "600"]

    @classmethod
    def dwq(cls, *args, timeout=900):
        return run(cls.dwq_cmd(*args), timeout=timeout)

    @classmethod
    def targets(cls, out, *extra):
        return cls.dwq("targets", "--model", cls.tiny, "--data", cls.data, "--out", out, *extra)

    @classmethod
    def distill_args(cls, name, bits=4, targets=None, save_every=2, model=None):
        return ["distill", "--model", model or cls.tiny, "--data", cls.data, "--targets", targets or cls.tmp / "T1", "--bits", bits,
                "--run", cls.tmp / f"{name}_run", "--export", cls.tmp / f"{name}_x", "--save-every", save_every]

    @classmethod
    def distill(cls, name, *extra, **kw):
        return cls.dwq(*cls.distill_args(name, **kw), *extra)

    def compare(self, a, b):
        r = run([VENV, "-I", "-c", COMPARE, a, b])
        self.assertEqual(r.returncode, 0, r.stderr[-2000:])
        return json.loads(r.stdout.strip().splitlines()[-1])

    def guarded(self, name, log, *job_extra, stall_min=0.0, sigterm_on=None, timeout=600):
        """The distill job under scripts/run_guarded.py (as the chain runs it, with a temp HEARTBEAT). With sigterm_on (a regex),
        SIGTERM the guard once its log has a matching line. -> (guard rc, log text)."""
        cmd = [PY, GUARD, "--log", log, "--max-restarts", "0", "--other-retries", "0", "--wait-min", "0.01",
               "--heartbeat", self.tmp / f"{name}_HEARTBEAT.md", "--name", name]
        if stall_min:
            cmd += ["--stall-min", stall_min]
        cmd += ["--"] + self.dwq_cmd(*self.distill_args(name), *job_extra)
        g = subprocess.Popen([str(c) for c in cmd], cwd=str(ROOT), env=env_clean(), stdout=subprocess.DEVNULL,
                             stderr=subprocess.DEVNULL)
        end = time.time() + timeout
        sent = False
        while g.poll() is None and time.time() < end:
            time.sleep(0.2)
            if sigterm_on and not sent and Path(log).exists() and re.search(sigterm_on, Path(log).read_text()):
                g.send_signal(signal.SIGTERM)
                sent = True
        if g.poll() is None:
            g.kill()
            self.fail(f"the guard did not end within {timeout} s")
        return g.returncode, Path(log).read_text()

    # -- the data
    def test_data_manifest_and_the_predicted_split_equal_dwqs_own(self):
        man = json.loads((self.data / "manifest.json").read_text())
        for k in ("rows_sha256", "train_jsonl_sha256", "num_samples", "num_valid", "train_ids", "valid_ids", "train_tokens",
                  "valid_tokens", "eos_appended", "seed", "max_seq_length"):
            self.assertIn(k, man)
        self.assertEqual((man["num_samples"], man["num_valid"], man["eos_appended"], man["seed"], man["max_seq_length"]),
                         (self.STEPS, 2, True, 0, 8192))
        self.assertEqual(man["train_tokens"], self.target)
        self.assertEqual(man["rows_sha256"], self.pin)
        self.assertEqual(man["train_ids"], [f"r{q}" for q in man["perm"][:self.STEPS]])
        self.assertEqual(man["valid_ids"], [f"r{q}" for q in man["perm"][self.STEPS:self.STEPS + 2]])
        self.assertIn("returned the predicted train and valid rows", man["dwq_load_data_check"])
        r = run([VENV, "-I", "-c", DWQ_SPLIT, self.tiny, self.data / "hf", self.data / "manifest.json"])
        self.assertEqual(r.returncode, 0, r.stderr[-2000:])
        got = json.loads(r.stdout.strip().splitlines()[-1])
        self.assertEqual(got, {"train": man["train_rows_sha256"], "valid": man["valid_rows_sha256"]})
        texts = [json.loads(l)["text"] for l in (self.data / "hf/train.jsonl").read_text().splitlines()]
        self.assertEqual(len(texts), 8)
        self.assertTrue(all(D.THOUGHT in t for t in texts))
        self.assertEqual(sorted(p.name for p in (self.data / "hf").iterdir()), ["train.jsonl"])
        again = self.dwq("data", "--rows", self.rows, "--out", self.data, "--tokenizer", self.tiny, "--target-tokens", self.target,
                         "--num-valid", 2)
        self.assertEqual(again.returncode, 0)
        self.assertIn("already built", again.stdout)
        refused = self.dwq("data", "--rows", self.rows, "--out", self.data, "--tokenizer", self.tiny, "--target-tokens", 5,
                           "--num-valid", 2)
        self.assertEqual(refused.returncode, 6)
        for t in (self.data_run.stdout, self.data_run.stderr, json.dumps(man)):
            self.assertNotIn(SECRET, t)

    # -- the targets
    def test_partial_targets_are_completed_byte_equal_and_never_used_before_targets_done(self):
        t1, t2 = self.tmp / "T1", self.tmp / "T2"
        shutil.copytree(t1, t2)
        (t2 / "targets.done").unlink()
        lines = (t2 / "targets_manifest.jsonl").read_text().splitlines()
        (t2 / "targets_manifest.jsonl").write_text("\n".join(lines[:3]) + "\n")          # 2 valid + 1 train listed
        (t2 / "train" / f"tmp_{2:010d}_99.safetensors").write_bytes(b"partial")          # a temporary file of a stopped write
        x = self.distill("H", targets=t2)
        self.assertEqual(x.returncode, 6, x.stdout[-2000:])
        self.assertIn("no targets.done", x.stdout)
        self.assertFalse((self.tmp / "H_run").exists())
        r = self.targets(t2)
        self.assertEqual(r.returncode, 0, r.stdout[-3000:] + r.stderr[-3000:])
        self.assertIn("listed=3 deleted_unlisted=4", r.stdout)                            # 3 unlisted train files + the temporary
        self.assertEqual(sum(1 for l in lines_of(r.stdout) if l.startswith("DWQ STEP phase=targets-train")), self.STEPS - 1)
        for split in ("valid", "train"):
            a, b = sorted((t1 / split).iterdir()), sorted((t2 / split).iterdir())
            self.assertEqual([p.name for p in a], [p.name for p in b])
            for f1, f2 in zip(a, b):
                self.assertEqual(f1.read_bytes(), f2.read_bytes(), f1.name)
        d1, d2 = json.loads((t1 / "targets.done").read_text()), json.loads((t2 / "targets.done").read_text())
        self.assertEqual((d1["manifest_sha256"], d1["n_train"], d1["n_valid"]), (d2["manifest_sha256"], self.STEPS, 2))
        for l in lines_of(self.t1.stdout):
            if l.startswith("DWQ STEP"):
                self.assertRegex(l, STEP_RE)

    def test_the_watchdog_exits_9(self):
        r = self.targets(self.tmp / "WD", "--cap-gb", "0.000001")
        self.assertEqual(r.returncode, 9, r.stdout[-2000:] + r.stderr[-2000:])
        self.assertIn("DWQ WATCHDOG fired", r.stdout)

    # -- the distillation: the straight run, both SIGTERM paths, 2 bits
    def test_straight_run_records_and_the_config(self):
        rec = json.loads((self.tmp / "E1_x.done").read_text())
        for k in ("done", "export", "bytes", "files", "tree_hash", "quantization", "source", "command", "finished", "line",
                  "script_sha256", "data", "targets_manifest_sha256", "steps", "valid_loss_initial", "valid_loss_final",
                  "valid_worse", "resumed_from", "peak_gb", "wall_s"):
            self.assertIn(k, rec)
        self.assertEqual(rec["quantization"], {"bits": 4, "group_size": 64, "mode": "affine"})
        cfg = json.loads((self.tmp / "E1_x/config.json").read_text())["quantization"]
        self.assertEqual((cfg["bits"], cfg["group_size"], cfg["mode"]), (4, 64, "affine"))
        self.assertEqual((rec["steps"], rec["resumed_from"]), (self.STEPS, []))
        self.assertEqual(rec["source"]["tree_hash"], D.LI.tree_hash(self.tiny)[0])
        self.assertEqual(rec["script_sha256"], D.LI.sha_file(DWQ))
        self.assertIsInstance(rec["valid_worse"], bool)
        self.assertFalse(Path(f"{self.tmp / 'E1_x'}.partial").exists())
        self.assertEqual(sorted(int(p.name[5:]) for p in (self.tmp / "E1_run/ckpt").iterdir()), [2, 4])
        out = self.e1.stdout
        self.assertEqual(sum(1 for l in lines_of(out) if l.startswith("DWQ STEP phase=distill")), self.STEPS)
        self.assertEqual(sum(1 for l in lines_of(out) if l.startswith("DWQ VALID")), 2)
        for l in lines_of(out):
            if l.startswith("DWQ STEP"):
                self.assertRegex(l, STEP_RE)
        self.assertNotIn(SECRET, out + self.e1.stderr)

    def test_resume_after_a_sigterm_to_the_guard_equals_the_straight_run(self):
        log = self.tmp / "G1.log"
        rc, text = self.guarded("G1", log, "--test-pause-after", "distill:3", sigterm_on=r"DWQ TEST pause after phase=distill i=3")
        self.assertEqual(rc, 130, text[-3000:])                                 # the guard: stopped by a signal
        self.assertIn("DWQ SAVE step=3", text)                                 # step 3 was not saved (save every 2): saved now
        self.assertIn("DWQ SIGTERM", text)
        self.assertIn("DWQ END rc=143", text)
        self.assertNotIn("DWQ STEP phase=distill i=4/", text)
        r = self.distill("G1")
        self.assertEqual(r.returncode, 0, r.stdout[-3000:] + r.stderr[-3000:])
        self.assertIn("DWQ RESUME from=3", r.stdout)
        self.assertNotIn("DWQ STEP phase=valid-initial", r.stdout)              # the initial validation comes from the checkpoint
        self.check_equal("G1", [3])

    def test_resume_after_the_guards_own_sigterm_equals_the_straight_run(self):
        log = self.tmp / "G2.log"
        # 45 s: above the natural silences of the tiny run on the CPU (the load, the quantization and the first validation
        # item's compile were about 12 s together, which a 0.2-min window cut), below the pause's 120 s
        rc, text = self.guarded("G2", log, "--test-pause-after", "distill:1", stall_min=0.75)
        self.assertEqual(rc, 75, text[-3000:])                                  # a stall, no restart allowed: the guard gives up
        self.assertRegex(text, r"GUARD: .* no output for 0.75 min")
        self.assertIn("DWQ TEST pause after phase=distill i=1", text)          # the stall landed in the pause, after step 1
        self.assertIn("DWQ SAVE step=1", text)
        self.assertIn("DWQ END rc=143", text)
        r = self.distill("G2")
        self.assertEqual(r.returncode, 0, r.stdout[-3000:] + r.stderr[-3000:])
        self.assertIn("DWQ RESUME from=1", r.stdout)
        self.check_equal("G2", [1])

    def check_equal(self, name, resumed_from):
        rec = json.loads((self.tmp / f"{name}_x.done").read_text())
        e1 = json.loads((self.tmp / "E1_x.done").read_text())
        self.assertEqual(rec["resumed_from"], resumed_from)
        x = self.compare(self.tmp / "E1_x", self.tmp / f"{name}_x")              # the saved export: weights, scales and biases
        self.assertTrue(x["keys_equal"])
        self.assertGreater(x["n_tensors"], 10)
        self.assertLessEqual(x["max_abs"], 1e-6, x)
        c = self.compare(self.tmp / f"E1_run/ckpt/step_{self.STEPS}", self.tmp / f"{name}_run/ckpt/step_{self.STEPS}")
        self.assertTrue(c["keys_equal"])                                        # the float32 scales and biases, Adam's m, v, step
        self.assertLessEqual(c["max_abs"], 1e-6, c)
        self.assertAlmostEqual(rec["valid_loss_final"], e1["valid_loss_final"], delta=1e-6)
        self.assertAlmostEqual(rec["valid_loss_initial"], e1["valid_loss_initial"], delta=1e-6)
        self.assertEqual(rec["weights_sha256"], e1["weights_sha256"])

    def test_two_bits_config_and_refusals_on_real_folders(self):
        r = self.distill("B2", bits=2, save_every=8)
        self.assertEqual(r.returncode, 0, r.stdout[-3000:] + r.stderr[-3000:])
        cfg = json.loads((self.tmp / "B2_x/config.json").read_text())["quantization"]
        self.assertEqual((cfg["bits"], cfg["group_size"], cfg["mode"]), (2, 64, "affine"))
        self.assertEqual(json.loads((self.tmp / "B2_x.done").read_text())["quantization"], {"bits": 2, "group_size": 64, "mode": "affine"})
        self.assertEqual(sorted(p.name for p in (self.tmp / "B2_run/ckpt").iterdir()), [f"step_{self.STEPS}"])   # the last step always
        # another master (a copy of the tiny with new modification times): its tree hash differs, the targets are refused
        other = self.tmp / "tiny_copy"
        shutil.copytree(self.tiny, other, symlinks=True)
        os.utime(other / "model.safetensors", (time.time() + 5, time.time() + 5))
        x = self.distill("R1", model=other)
        self.assertEqual(x.returncode, 6, x.stdout[-2000:])
        self.assertIn("source tree hash is not --model's", x.stdout)
        # the 2-bit run folder used for a 4-bit run: its checkpoint meta differs
        x = self.dwq("distill", "--model", self.tiny, "--data", self.data, "--targets", self.tmp / "T1", "--bits", 4,
                     "--run", self.tmp / "B2_run", "--export", self.tmp / "R2_x")
        self.assertEqual(x.returncode, 6)
        self.assertIn("meta differs", x.stdout)
        # a target file changed after targets.done: refused (its sha256 is not the manifest's)
        t3 = self.tmp / "T3"
        shutil.copytree(self.tmp / "T1", t3)
        f = t3 / "train" / f"{0:010d}.safetensors"
        f.write_bytes(f.read_bytes()[:-1] + b"\0")
        x = self.distill("R3", targets=t3)
        self.assertEqual(x.returncode, 6)
        self.assertIn("differs from its sha256", x.stdout)

    def test_real_and_stub_records_and_lines_have_the_same_keys(self):
        st = self.tmp / "stub"
        st.mkdir()
        sm = st / "fused"
        sm.mkdir()
        (sm / "config.json").write_text("{}")
        S = lambda *a: run([PY, DWQ] + [str(x) for x in a] + ["--stub"])   # noqa: E731
        self.assertEqual(S("data", "--rows", self.rows, "--out", st / "data", "--stub-n", self.STEPS, "--num-valid", 2).returncode, 0)
        t = S("targets", "--model", sm, "--data", st / "data", "--out", st / "T")
        self.assertEqual(t.returncode, 0)
        x = S("distill", "--model", sm, "--data", st / "data", "--targets", st / "T", "--bits", 4, "--run", st / "run", "--export",
              st / "x", "--save-every", 2, "--stub-fake-export")
        self.assertEqual(x.returncode, 0, x.stdout)
        pairs = [(self.data / "manifest.json", st / "data/manifest.json"), (self.tmp / "T1/targets.done", st / "T/targets.done"),
                 (self.tmp / "T1/targets_meta.json", st / "T/targets_meta.json"), (self.tmp / "E1_x.done", st / "x.done"),
                 (self.tmp / "E1_run/ckpt/step_4/meta.json", st / "run/ckpt/step_4/meta.json"),
                 (self.tmp / "E1_run/valid_initial.json", st / "run/valid_initial.json")]
        for real, stub in pairs:
            self.assertEqual(sorted(json.loads(real.read_text())), sorted(json.loads(stub.read_text())), real.name)
        self.assertEqual(sorted(p.name for p in (self.tmp / "E1_run/ckpt/step_4").iterdir()),
                         sorted(p.name for p in (st / "run/ckpt/step_4").iterdir()))
        skip = {"DWQ GUARD", "DWQ MEM", "DWQ WARNING"}      # the real watchdog's lines; dwq's warning depends on the losses
        self.assertEqual(kinds(self.t1.stdout) - skip, kinds(t.stdout) - skip)
        self.assertEqual(kinds(self.e1.stdout) - skip, kinds(x.stdout) - skip)

    def test_the_stub_export_is_a_real_quantized_model_mlx_lm_loads(self):
        """The chain's rehearsal: --stub on the tiny model gives a 4-bit and a 2-bit export (b 64, affine) that mlx_lm loads."""
        st = self.tmp / "stubreal"
        r = self.dwq("data", "--rows", self.rows, "--out", st / "data", "--stub", "--stub-n", 3, "--num-valid", 2)
        self.assertEqual(r.returncode, 0, r.stdout[-2000:] + r.stderr[-2000:])
        r = self.dwq("targets", "--model", self.tiny, "--data", st / "data", "--out", st / "T", "--stub")
        self.assertEqual(r.returncode, 0, r.stdout[-2000:] + r.stderr[-2000:])
        e1_keys = sorted(json.loads((self.tmp / "E1_x.done").read_text()))
        for bits in (4, 2):
            x = self.dwq("distill", "--model", self.tiny, "--data", st / "data", "--targets", st / "T", "--bits", bits, "--run",
                         st / f"run{bits}", "--export", st / f"x{bits}", "--save-every", 2, "--stub")
            self.assertEqual(x.returncode, 0, x.stdout[-3000:] + x.stderr[-3000:])
            self.assertIn("DWQ STUB export: the real quantization", x.stdout)
            rec = json.loads((st / f"x{bits}.done").read_text())
            self.assertEqual(sorted(rec), e1_keys)                                     # the record's keys are the real run's
            self.assertEqual((rec["stub"], rec["quantization"]), (True, {"bits": bits, "group_size": 64, "mode": "affine"}))
            self.assertIn("the PTQ of --model", rec["stub_export"])
            self.assertEqual(rec["source"]["tree_hash"], D.LI.tree_hash(self.tiny)[0])
            cfg = json.loads((st / f"x{bits}/config.json").read_text())["quantization"]
            self.assertEqual((cfg["bits"], cfg["group_size"], cfg["mode"]), (bits, 64, "affine"))
            ld = run([VENV, "-I", "-c", LOAD, st / f"x{bits}"])
            self.assertEqual(ld.returncode, 0, ld.stderr[-3000:])
            got = json.loads(ld.stdout.strip().splitlines()[-1])
            self.assertEqual((got["bits"], got["group_size"], got["mode"]), ([bits], [64], ["affine"]), got)
            self.assertGreater(got["n_quantized"], 10, got)
            self.assertEqual(got["shape"], [1, 4, 262144])
            self.assertTrue(got["finite"] and got["tokenizer"], got)
        # the stub's real export needs a loadable --model: a fake folder is refused before anything is written
        fake = st / "fake"
        fake.mkdir()
        (fake / "config.json").write_text("{}")
        x = self.dwq("distill", "--model", fake, "--data", st / "data", "--targets", st / "T", "--bits", 4, "--run", st / "runf",
                     "--export", st / "xf", "--stub")
        self.assertEqual(x.returncode, 6, x.stdout[-2000:])
        self.assertFalse((st / "runf").exists())

    def test_zz_timing(self):
        sys.stderr.write(f"\n[test_m8_dwq.Tiny] {time.time() - self.t0:.0f} s since the class set-up began\n")


if __name__ == "__main__":
    unittest.main()
