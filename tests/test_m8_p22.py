"""B250 (M8 / KAF-5): scripts/m8_p22.py, P-22's check at 2 bits (H-11; B247's contract, section 2.6).

A tiny random bf16 gemma4 model (B242's shape, the 31B's wrapper type and key names) is quantized to 2 bits, group 64, affine
with mlx_lm's own convert() on the GPU, as line M's M2c makes the export (on the CPU where Metal is not available or
M8_NO_GPU_TESTS is set). P-22 on the same device then passes with a maximum absolute difference of 0 over its 31 tensors
(q, o, gate, up and down of the 6 layers, and the embedding); one planted group (one bias value of one tensor changed in a copy
of the export) fails with exit 3 and names that tensor; an export at other bits is refused (6) and nothing is written; a rerun
with the record present returns its result; stub mode and --dry-run import no mlx. The device finding (why the check runs on
the GPU, not on the CPU as the contract said): the CPU check of the GPU-made export fails, and a CPU-made export passes the CPU
check. The mlx work runs in subprocesses of work/m8/venv/bin/python (a tiny model, seconds); the file skips that part without
the venv or the tokenizer files.

  .venv/bin/python -m unittest tests.test_m8_p22 -v
"""
import json
import os
import shutil
import subprocess
import sys
import tempfile
import textwrap
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
import m8_line_i_lib as LI  # noqa: E402

VENV_PY = ROOT / "work" / "m8" / "venv" / "bin" / "python"
SCRIPT = ROOT / "scripts" / "m8_p22.py"
STUB_PY = str(VENV_PY) if VENV_PY.exists() else sys.executable


def _tokdir():
    env = os.environ.get("M8_TEST_TOKENIZER_DIR")
    cands = [Path(env)] if env else []
    cands += sorted(Path(os.path.expanduser("~/.cache/huggingface/hub/models--google--gemma-4-31B-it/snapshots")).glob("*"))
    for c in cands:
        if (c / "tokenizer.json").exists() and (c / "chat_template.jinja").exists():
            return c
    return None


TOKDIR = _tokdir()
HAVE = VENV_PY.exists() and TOKDIR is not None


def _gpu():
    if not VENV_PY.exists() or os.environ.get("M8_NO_GPU_TESTS"):
        return False
    p = subprocess.run([str(VENV_PY), "-I", "-c", "import mlx.core as mx; print(mx.metal.is_available())"], capture_output=True,
                       text=True, timeout=120)
    return p.stdout.strip() == "True"


GPU = HAVE and _gpu()
DEV = "gpu" if GPU else "cpu"
TEXT = dict(model_type="gemma4_text", hidden_size=64, num_hidden_layers=6, intermediate_size=128, num_attention_heads=4,
            head_dim=16, global_head_dim=32, num_key_value_heads=2, num_global_key_value_heads=1, num_kv_shared_layers=0,
            hidden_size_per_layer_input=0, vocab_size=262144, vocab_size_per_layer_input=262144, sliding_window=8,
            layer_types=["sliding_attention"] * 5 + ["full_attention"], attention_k_eq_v=True, use_double_wide_mlp=False,
            tie_word_embeddings=True, bos_token_id=2, eos_token_id=1, pad_token_id=0, final_logit_softcapping=30.0)

MAKE_AND_CONVERT = textwrap.dedent('''
    import json, os, sys
    from pathlib import Path
    os.environ["HF_HUB_OFFLINE"] = "1"
    import mlx.core as mx
    if sys.argv[4] == "cpu":
        mx.set_default_device(mx.cpu)
    from mlx.utils import tree_flatten
    from mlx_lm.models import gemma4
    from mlx_lm.convert import convert
    out, tokdir, text = Path(sys.argv[1]), Path(sys.argv[2]), json.loads(sys.argv[3])
    mx.random.seed(0)
    cfg = dict(model_type="gemma4", vocab_size=text["vocab_size"], tie_word_embeddings=True, text_config=dict(text))
    m = gemma4.Model(gemma4.ModelArgs.from_dict(cfg))
    mx.eval(m.parameters())
    m.set_dtype(mx.bfloat16)
    fused = out / "fused"
    fused.mkdir(parents=True)
    mx.save_safetensors(str(fused / "model.safetensors"), dict(tree_flatten(m.parameters())), metadata={"format": "mlx"})
    json.dump(cfg, open(fused / "config.json", "w"))
    for f in ("tokenizer.json", "tokenizer_config.json", "chat_template.jinja", "generation_config.json"):
        if (tokdir / f).exists():
            (fused / f).symlink_to(tokdir / f)
    convert(str(fused), str(out / "export"), quantize=True, q_group_size=64, q_bits=2, q_mode="affine")
    print("MADE", mx.default_device())
''')

FAKE_MLX = 'raise ImportError("B250 test: this path must not import mlx")\n'


def run(cmd, timeout=900, env=None):
    e = dict(os.environ)
    e.update(env or {})
    return subprocess.run(cmd, capture_output=True, text=True, cwd=str(ROOT), timeout=timeout, env=e)


def p22(*args, env=None, py=None):
    return run([py or str(VENV_PY), str(SCRIPT), *args], env=env)


def plant(export, key, delta_bits=0x0100):
    """Change the first bf16 value of tensor `key` in the export's model.safetensors (in place, on a copy)."""
    import numpy as np
    f = Path(export) / "model.safetensors"
    n, h = LI.st_header(f)
    m = h[key]
    assert m["dtype"] == "BF16", m["dtype"]
    a, _ = m["data_offsets"]
    mm = np.memmap(f, dtype=np.uint16, mode="r+", offset=8 + n + a, shape=(1,))
    mm[0] = (int(mm[0]) + delta_bits) & 0xFFFF
    mm.flush()
    del mm


@unittest.skipUnless(HAVE, "needs work/m8/venv and the base tokenizer files")
class Tiny(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = Path(tempfile.mkdtemp(prefix="b250_p22_"))
        mk = cls.tmp / "make.py"
        mk.write_text(MAKE_AND_CONVERT)
        cls.mk = mk
        p = run([str(VENV_PY), "-I", str(mk), str(cls.tmp / DEV), str(TOKDIR), json.dumps(TEXT), DEV], timeout=900)
        assert p.returncode == 0, p.stdout[-2000:] + p.stderr[-3000:]
        assert f"MADE Device({DEV}, 0)" in p.stdout, p.stdout[-500:]
        cls.fused, cls.export = cls.tmp / DEV / "fused", cls.tmp / DEV / "export"

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.tmp, ignore_errors=True)

    def test_1_the_tiny_model_at_2_bits_passes_with_0(self):
        out = self.tmp / "pass.json"
        p = p22("--fused", str(self.fused), "--export", str(self.export), "--bits", "2", "--out", str(out), "--device", DEV)
        self.assertEqual(p.returncode, 0, p.stdout[-3000:] + p.stderr[-3000:])
        rec = json.loads(out.read_text())
        self.assertTrue(rec["pass"])
        self.assertEqual(rec["n_tensors"], 31)
        self.assertEqual(rec["max_abs_overall"], 0.0)
        self.assertEqual((rec["bits"], rec["group_size"], rec["device"]), (2, 64, DEV))
        self.assertTrue(all(t["codes_equal"] for t in rec["tensors"]))
        self.assertTrue(all(t["max_abs"] == 0.0 and t["ok"] for t in rec["tensors"]))
        self.assertTrue(any(t["name"].endswith("embed_tokens.weight") for t in rec["tensors"]))
        self.assertEqual(len([l for l in p.stdout.splitlines() if l.startswith("P22 TENSOR")]), 31)
        self.assertIn("P22 END pass=1 n=31", p.stdout)
        for k in ("fused_tree_hash", "export_tree_hash", "seconds", "script_sha256"):
            self.assertIn(k, rec)
        p = p22("--fused", str(self.fused), "--export", str(self.export), "--bits", "2", "--out", str(out), "--device", DEV)
        self.assertEqual(p.returncode, 0)
        self.assertIn("already there", p.stdout)

    def test_2_one_planted_group_fails_and_is_named(self):
        bad = self.tmp / "export_planted"
        shutil.copytree(self.export, bad, symlinks=False)
        key = "language_model.model.layers.3.mlp.up_proj.biases"
        plant(bad, key)
        out = self.tmp / "planted.json"
        p = p22("--fused", str(self.fused), "--export", str(bad), "--bits", "2", "--out", str(out), "--device", DEV)
        self.assertEqual(p.returncode, 3, p.stdout[-3000:] + p.stderr[-3000:])
        rec = json.loads(out.read_text())
        self.assertFalse(rec["pass"])
        self.assertEqual(rec["failed"], ["language_model.model.layers.3.mlp.up_proj.weight"])
        t = {x["name"]: x for x in rec["tensors"]}["language_model.model.layers.3.mlp.up_proj.weight"]
        self.assertGreater(t["max_abs"], 0.0)
        self.assertFalse(t["codes_equal"])
        self.assertIn("P22 END pass=0 n=31", p.stdout)
        self.assertIn("name=language_model.model.layers.3.mlp.up_proj.weight shape=128x64 max_abs=", p.stdout)

    def test_3_an_export_at_other_bits_is_refused_and_nothing_written(self):
        other = self.tmp / "export_4bit_label"
        shutil.copytree(self.export, other, symlinks=False)
        cfg = json.loads((other / "config.json").read_text())
        cfg["quantization"]["bits"] = 4
        if "quantization_config" in cfg:
            cfg["quantization_config"]["bits"] = 4
        (other / "config.json").write_text(json.dumps(cfg))
        out = self.tmp / "refused.json"
        p = p22("--fused", str(self.fused), "--export", str(other), "--bits", "2", "--out", str(out))
        self.assertEqual(p.returncode, 6, p.stdout)
        self.assertFalse(out.exists())
        p = p22("--fused", str(self.export), "--export", str(self.export), "--bits", "2", "--out", str(out))
        self.assertEqual(p.returncode, 6, p.stdout)          # a quantized folder as --fused
        self.assertIn("is quantized", p.stdout)
        self.assertFalse(out.exists())

    def test_4_dry_run_imports_no_mlx_and_writes_nothing(self):
        fake = self.tmp / "fake" / "mlx"
        fake.mkdir(parents=True, exist_ok=True)
        (fake / "__init__.py").write_text(FAKE_MLX)
        out = self.tmp / "dry.json"
        p = p22("--fused", str(self.fused), "--export", str(self.export), "--bits", "2", "--out", str(out), "--dry-run",
                env={"PYTHONPATH": str(self.tmp / "fake")})
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertIn("31 tensors", p.stdout)
        self.assertFalse(out.exists())


    @unittest.skipUnless(GPU, "needs Metal (the GPU-made export)")
    def test_5_the_cpu_check_of_a_gpu_made_export_fails(self):
        out = self.tmp / "cpu_on_gpu_export.json"
        p = p22("--fused", str(self.fused), "--export", str(self.export), "--bits", "2", "--out", str(out), "--device", "cpu")
        self.assertEqual(p.returncode, 3, p.stdout[-3000:])
        rec = json.loads(out.read_text())
        self.assertFalse(rec["pass"])
        self.assertGreater(rec["max_abs_overall"], 0.0)

    def test_6_a_cpu_made_export_passes_the_cpu_check(self):
        if DEV == "cpu":
            fused, export = self.fused, self.export
        else:
            p = run([str(VENV_PY), "-I", str(self.mk), str(self.tmp / "cpu"), str(TOKDIR), json.dumps(TEXT), "cpu"], timeout=900)
            self.assertEqual(p.returncode, 0, p.stderr[-3000:])
            fused, export = self.tmp / "cpu" / "fused", self.tmp / "cpu" / "export"
        out = self.tmp / "cpu_pass.json"
        p = p22("--fused", str(fused), "--export", str(export), "--bits", "2", "--out", str(out), "--device", "cpu")
        self.assertEqual(p.returncode, 0, p.stdout[-3000:])
        self.assertEqual(json.loads(out.read_text())["max_abs_overall"], 0.0)


class Stub(unittest.TestCase):
    def test_stub_pass_fail_and_faults(self):
        with tempfile.TemporaryDirectory() as t:
            t = Path(t)
            fake = t / "fake" / "mlx"
            fake.mkdir(parents=True)
            (fake / "__init__.py").write_text(FAKE_MLX)
            env = {"PYTHONPATH": str(t / "fake")}
            args = ["--fused", str(t / "nofused"), "--export", str(t / "noexport"), "--bits", "2", "--stub", "--stub-n", "11"]
            p = p22(*args, "--out", str(t / "a.json"), env=env, py=STUB_PY)
            self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
            self.assertTrue(json.loads((t / "a.json").read_text())["stub"])
            p = p22(*args, "--out", str(t / "b.json"), "--stub-result", "fail", env=env, py=STUB_PY)
            self.assertEqual(p.returncode, 3, p.stdout)
            self.assertIn("P22 END pass=0 n=11", p.stdout)
            p = p22(*args, "--out", str(t / "c.json"), "--stub-fail", "load", env=env, py=STUB_PY)
            self.assertEqual(p.returncode, 1, p.stdout)
            self.assertFalse((t / "c.json").exists())
            p = p22(*args, "--out", str(t / "c.json"), "--stub-fail", "load", env=env, py=STUB_PY)
            self.assertEqual(p.returncode, 0, p.stdout)       # fires once per output
            p = p22(*args, "--out", str(t / "d.json"), "--stub-watchdog", "end", env=env, py=STUB_PY)
            self.assertEqual(p.returncode, 9, p.stdout)
            for rc in (1, 1, 0):                                 # --stub-fail-times 2: a run that fails twice
                p = p22(*args, "--out", str(t / "f.json"), "--stub-fail", "load", "--stub-fail-times", "2", env=env, py=STUB_PY)
                self.assertEqual(p.returncode, rc, p.stdout)
            for rc in (9, 9, 0):                                 # the same through M8_STUB_FAIL_TIMES
                p = p22(*args, "--out", str(t / "g.json"), "--stub-watchdog", "load", env={**env, "M8_STUB_FAIL_TIMES": "2"},
                        py=STUB_PY)
                self.assertEqual(p.returncode, rc, p.stdout)
            p = p22("--fused", "x", "--export", "y", "--bits", "4", "--out", str(t / "e.json"), py=STUB_PY)
            self.assertEqual(p.returncode, 6)                  # --bits 2 only; argument errors exit 6


if __name__ == "__main__":
    unittest.main()
