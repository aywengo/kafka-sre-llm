"""B115 and B115b: QAT with gradient checkpointing in the pinned mlx-lm-lora (work/m8/mlx-lm-lora, branch kaf5-keys).

Offline, CPU only, no real weights: tiny random gemma4_text models (hidden 64, 6 layers: 5 sliding, 1 full). The trainer runs
through its own entry point (`mlx_lm_lora.train -c <yaml>`) with the tokenizer files of the base snapshot (tokenizer only).
Everything that needs mlx runs in a subprocess of work/m8/venv/bin/python with the CPU as mlx's default device, so this file
never imports mlx in the test process and the suite skips cleanly where that venv or the tokenizer files are absent.

What it checks:
  - QAT with grad_checkpoint runs 3 QAT iterations in SFT, DPO and ORPO mode (iter 1 is plain training: the hooks install
    after the first optimiser step), and the fake quantiser is called once the hooks are installed;
  - B115b: the trainer's straight-through quantiser gives exactly dequantize(quantize(w)) in its forward (bit for bit, in
    bfloat16 and float32, at 4 and 2 bits, on a tensor of the 31B's k_proj shape), and its gradient is exactly the identity;
    a compiled QAT step (with and without grad checkpoint) gives the same loss as the deployed fake-quantized model;
  - through the installed hooks, the weight a layer uses equals mx.dequantize(mx.quantize(w, 64, bits)) for q_proj and o_proj
    (w = the weight mlx_lm's fuse() stores, with lora_b nonzero), k_proj, the MLP and the tied embedding, at 4 and 2 bits,
    in float32 and bfloat16; the gradient is straight-through;
  - loss and LoRA gradients of the compiled, checkpointed QAT step equal those of the runs that worked before B115's fix
    (compiled without checkpointing with the original quantiser formula; checkpointed without compiling);
  - B95's keys test (runs/m8/setup/test_lora_targets.py) still passes.
Every test loads a (tiny) model, so run the file under the guard:
  .venv/bin/python scripts/run_guarded.py --max-restarts 0 --other-retries 0 --stall-min 10 --log <log> -- \
      .venv/bin/python -m unittest tests.test_m8_qat -v
"""
import json
import os
import shutil
import subprocess
import tempfile
import textwrap
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
VENV_PY = ROOT / "work" / "m8" / "venv" / "bin" / "python"
TRAINER = ROOT / "work" / "m8" / "mlx-lm-lora"
KEYS_TEST = ROOT / "runs" / "m8" / "setup" / "test_lora_targets.py"


def _tokdir():
    env = os.environ.get("M8_TEST_TOKENIZER_DIR")
    cands = [Path(env)] if env else []
    cands += sorted(Path(os.path.expanduser("~/.cache/huggingface/hub/models--google--gemma-4-31B-it/snapshots")).glob("*"))
    cands.append(Path(os.path.expanduser("~/.omlx/models/mlx-community/gemma-4-31b-it-4bit")))
    for c in cands:
        if (c / "tokenizer.json").exists() and (c / "chat_template.jinja").exists():
            return c
    return None


TOKDIR = _tokdir()
HAVE = VENV_PY.exists() and TRAINER.exists()
HAVE_TOK = HAVE and TOKDIR is not None

CFG = dict(model_type="gemma4_text", hidden_size=64, num_hidden_layers=6, intermediate_size=128, num_attention_heads=4,
           head_dim=16, global_head_dim=32, num_key_value_heads=2, num_global_key_value_heads=1, num_kv_shared_layers=0,
           hidden_size_per_layer_input=0, vocab_size=262144, vocab_size_per_layer_input=262144, sliding_window=8,
           layer_types=["sliding_attention"] * 5 + ["full_attention"], attention_k_eq_v=True, use_double_wide_mlp=False,
           tie_word_embeddings=True, bos_token_id=2, eos_token_id=1, pad_token_id=0)

# Common prelude of every subprocess: CPU device, the trainers' device_info read, the tiny model builder.
PRELUDE = textwrap.dedent('''
    import json, sys
    import mlx.core as mx
    mx.set_default_device(mx.cpu)
    _info = mx.device_info   # the CPU device has no working-set size, which the trainers read
    mx.device_info = lambda *a, **k: {"max_recommended_working_set_size": 1 << 30, **_info(*a, **k)}
    import mlx.nn as nn
    from mlx_lm.models import gemma4_text
    def tiny(cfg):
        mx.random.seed(0)
        m = gemma4_text.Model(gemma4_text.ModelArgs.from_dict(cfg)); mx.eval(m.parameters())
        return m
''')

MAKE_TINY = PRELUDE + textwrap.dedent('''
    from pathlib import Path
    from mlx.utils import tree_flatten
    out, tokdir, cfg = Path(sys.argv[1]), Path(sys.argv[2]), json.loads(sys.argv[3])
    m = tiny(cfg)
    out.mkdir(parents=True)
    mx.save_safetensors(str(out / "model.safetensors"), dict(tree_flatten(m.parameters())), metadata={"format": "mlx"})
    json.dump(cfg, open(out / "config.json", "w"))
    for f in ("tokenizer.json", "tokenizer_config.json", "chat_template.jinja", "generation_config.json"):
        if (tokdir / f).exists():
            (out / f).symlink_to(tokdir / f)
''')

# Runs the trainer's own entry point; counts the calls of the fake quantiser and prints one line per "Iter N:" report.
RUN_TRAINER = PRELUDE + textwrap.dedent('''
    import runpy
    from tqdm import tqdm
    import mlx_lm_lora.trainer.sft_trainer as S
    calls = [0]
    _fq = S._affine_fake_quantize_tensor
    def counted(*a, **k):
        calls[0] += 1
        return _fq(*a, **k)
    S._affine_fake_quantize_tensor = counted
    _write = tqdm.write
    def write(s, *a, **k):
        _write(s, *a, **k)
        s = str(s).strip()
        if s.startswith("Iter ") and ": loss" in s:
            print(f"B115 IT it={int(s[5:s.index(':')])} qat_calls={calls[0]} loss={s.split('loss ')[1].split(',')[0]}", flush=True)
    tqdm.write = staticmethod(write)
    sys.argv = ["mlx_lm_lora.train", "-c", sys.argv[1]]
    runpy.run_module("mlx_lm_lora.train", run_name="__main__", alter_sys=True)
''')

WEIGHTS = PRELUDE + textwrap.dedent('''
    from mlx_lm.tuner.utils import linear_to_lora_layers
    import mlx_lm_lora.trainer.sft_trainer as S
    cfg = json.loads(sys.argv[1]); cfg["vocab_size"] = cfg["vocab_size_per_layer_input"] = 4096
    out = []
    def ref(w, bits):
        q, s, b = mx.quantize(w, group_size=64, bits=bits)
        return mx.dequantize(q, s, b, group_size=64, bits=bits).astype(w.dtype)
    def step_of(w, bits):   # each entry's quantization step: |scale| of its group of 64
        return mx.repeat(mx.abs(mx.quantize(w, group_size=64, bits=bits)[1].astype(mx.float32)), 64, axis=-1)
    def cmp(used, expect, step):
        # entries that differ, and the largest difference as a fraction of the entry's quantization step
        d = mx.abs(used.astype(mx.float32) - expect.astype(mx.float32)) / step
        return int(mx.sum(used != expect).item()), float(mx.max(d).item())
    for dtype in ("float32", "bfloat16"):
      for bits in (4, 2):
        m = tiny(cfg)
        if dtype == "bfloat16":
            m.set_dtype(mx.bfloat16)   # the real base is bf16
        m.freeze()
        linear_to_lora_layers(m, len(m.layers), {"rank": 4, "scale": 2.0, "dropout": 0.0,
                                                 "keys": ["self_attn.q_proj", "self_attn.o_proj"]})
        mx.random.seed(1)
        for l in m.layers:
            for p in (l.self_attn.q_proj, l.self_attn.o_proj):
                p.lora_b = mx.random.normal(p.lora_b.shape) * 0.05   # nonzero: the merged weight differs from the base
        mx.eval(m.parameters())
        cases = []
        for i in (0, 5):   # a sliding layer and the full layer (o_proj in dim 128: two groups per row)
            l = m.layers[i]
            for name in ("q_proj", "o_proj"):
                p = getattr(l.self_attn, name)
                cases.append((f"layers.{i}.self_attn.{name} (LoRA, fused)", p, p.fuse().weight))
            cases.append((f"layers.{i}.self_attn.k_proj", l.self_attn.k_proj, l.self_attn.k_proj.weight))
            for name in ("gate_proj", "up_proj", "down_proj"):
                p = getattr(l.mlp, name)
                cases.append((f"layers.{i}.mlp.{name}", p, p.weight))
        expect = {name: (ref(w, bits), step_of(w, bits)) for name, _, w in cases}
        E = m.model.embed_tokens
        expect_e = (ref(E.weight, bits), step_of(E.weight, bits))
        originals = S._install_qat(m, bits, 64)
        try:
            got = []
            for name, mod, w in cases:
                used = mod(mx.eye(w.shape[1], dtype=w.dtype)).T   # identity input: the output is the weight the layer uses
                assert not mx.array_equal(used, w).item(), name    # the hook is active
                got.append((name, used, expect[name]))
            got.append(("embed_tokens (lookup)", E(mx.arange(E.weight.shape[0])), expect_e))
            got.append(("embed_tokens.as_linear (tied output)", E.as_linear(mx.eye(E.weight.shape[1], dtype=E.weight.dtype)).T, expect_e))
            for name, used, (e, st) in got:
                n, frac = cmp(used, e, st)
                out.append([dtype, bits, name, n == 0, n, used.size, frac])   # B115b: exact in bf16 too
            if dtype == "float32":
                # straight-through gradient: d/d(lora) through the hook equals that of merged + stop_gradient(fq(merged) - merged)
                p = m.layers[5].self_attn.o_proj
                x = mx.random.normal((3, p.lora_a.shape[0])); c = mx.random.normal((3, p.linear.weight.shape[0]))
                def hook_loss(a, b):
                    p.lora_a, p.lora_b = a, b
                    return (p(x) * c).sum()
                def ref_loss(a, b):
                    merged = p.linear.weight + ((p.scale * b.T) @ a.T).astype(p.linear.weight.dtype)
                    ste = merged + mx.stop_gradient(ref(merged, bits) - merged)
                    return ((x @ ste.T) * c).sum()
                a0, b0 = p.lora_a, p.lora_b
                g_hook = mx.grad(hook_loss, argnums=(0, 1))(a0, b0)
                p.lora_a, p.lora_b = a0, b0
                g_ref = mx.grad(ref_loss, argnums=(0, 1))(a0, b0)
                ok = all(mx.allclose(u, v, rtol=1e-5, atol=1e-6).item() for u, v in zip(g_hook, g_ref))
                nonzero = all(float(mx.abs(u).sum()) > 0 for u in g_hook)
                out.append([dtype, bits, "straight-through gradient of layers.5.self_attn.o_proj", ok and nonzero,
                            sum(int(mx.sum(mx.abs(u - v) > 1e-6).item()) for u, v in zip(g_hook, g_ref)),
                            sum(u.size for u in g_hook), 0.0])
        finally:
            S._restore_qat(originals)
    print("B115 WEIGHTS " + json.dumps(out))
''')

# One step's loss and LoRA gradients, QAT installed, under: compile yes/no, grad checkpoint yes/no, quantiser old/new.
STEP = PRELUDE + textwrap.dedent('''
    from functools import partial
    from mlx.utils import tree_flatten
    from mlx_lm.tuner.utils import linear_to_lora_layers
    import mlx_lm_lora.trainer.sft_trainer as S
    cfg, compiled, ckpt, formula = json.loads(sys.argv[1]), sys.argv[2] == "1", sys.argv[3] == "1", sys.argv[4]
    cfg["vocab_size"] = cfg["vocab_size_per_layer_input"] = 4096
    if formula == "bacbd5d":   # the quantiser call exactly as it was before B115's change
        S._ste_fake_quantize = lambda w, bits, g: w + mx.stop_gradient(S._affine_fake_quantize_tensor(w, bits, g) - w)
    m = tiny(cfg); m.freeze()
    linear_to_lora_layers(m, len(m.layers), {"rank": 4, "scale": 2.0, "dropout": 0.0,
                                             "keys": ["self_attn.q_proj", "self_attn.o_proj"]})
    mx.random.seed(1)
    for l in m.layers:
        for p in (l.self_attn.q_proj, l.self_attn.o_proj):
            p.lora_b = mx.random.normal(p.lora_b.shape) * 0.05
    mx.eval(m.parameters())
    if ckpt:
        S.grad_checkpoint(m.layers[0])
    originals = S._install_qat(m, 4, 64)
    lvg = nn.value_and_grad(m, S.default_loss)
    state = [m.state]
    def step(batch, lengths):
        (lv, toks), g = lvg(m, batch, lengths)
        return lv, g
    if compiled:
        step = partial(mx.compile, inputs=state, outputs=state)(step)
    batch = mx.array([[2] + [(97 * i) % 4000 + 10 for i in range(47)]]); lengths = mx.array([[1, 48]])
    try:
        lv, g = step(batch, lengths); mx.eval(lv, g)
    except Exception as e:
        print("B115 STEP_ERROR " + type(e).__name__ + ": " + str(e)); sys.exit(1)
    flat = {k: v.flatten().tolist() for k, v in tree_flatten(g)}
    print("B115 STEP " + json.dumps({"loss": lv.item(), "grads": flat}))
''')


# B115b: the trainer's straight-through quantiser on a tensor of the 31B's k_proj shape (full layers): its forward against
# dequantize(quantize(w)) bit for bit, and its gradient against the cotangent.
EXACT = PRELUDE + textwrap.dedent('''
    import mlx_lm_lora.trainer.sft_trainer as S
    out = []
    mx.random.seed(0)
    for name, dt, it in (("bfloat16", mx.bfloat16, mx.uint16), ("float32", mx.float32, mx.uint32)):
        w = (mx.random.normal((2048, 5376)) * 0.02).astype(dt)
        c = mx.random.normal(w.shape).astype(dt)
        for bits in (4, 2):
            q, s, b = mx.quantize(w, group_size=64, bits=bits)
            fq = mx.dequantize(q, s, b, group_size=64, bits=bits).astype(dt)
            y = S._ste_fake_quantize(w, bits, 64)
            neg0 = (fq == 0) & (mx.view(fq, it) != 0)             # fq + 0 turns -0.0 into +0.0: equal value, other bits
            n_val = int(mx.sum(y != fq).item())
            n_bits = int(mx.sum((mx.view(y, it) != mx.view(fq, it)) & ~neg0).item())
            _, (g,) = mx.vjp(lambda x: [S._ste_fake_quantize(x, bits, 64)], [w], [c])
            out.append([name, bits, w.size, n_val, n_bits, int(mx.sum(neg0).item()),
                        int(mx.sum(g != c).item()), str(y.dtype), str(g.dtype)])
    print("B115 EXACT " + json.dumps(out))
''')


# B115b: one QAT forward against the deployed model's: every weight replaced by dequantize(quantize(fused weight)) and no
# hooks, with the same compiled step (with and without grad checkpoint). Equal losses mean the QAT forward uses the
# deployed values. "Embedding" installs only the embedding hooks (the case where the earlier form differed in bf16).
DEPLOYED = PRELUDE + textwrap.dedent('''
    from functools import partial
    from mlx_lm.tuner.utils import linear_to_lora_layers
    import mlx_lm_lora.trainer.sft_trainer as S
    cfg, dtype, ckpt = json.loads(sys.argv[1]), sys.argv[2], sys.argv[3] == "1"
    cfg["vocab_size"] = cfg["vocab_size_per_layer_input"] = 4096
    batch = mx.array([[2] + [(97 * i) % 4000 + 10 for i in range(47)]]); lengths = mx.array([[1, 48]])
    out, patched = [], False
    for bits in (4, 2):
        for hooks in ("all", "Embedding"):
            def fq(w):
                q, s, b = mx.quantize(w, group_size=64, bits=bits)
                return mx.dequantize(q, s, b, group_size=64, bits=bits).astype(w.dtype)
            m = tiny(cfg)
            if dtype == "bfloat16":
                m.set_dtype(mx.bfloat16)
            m.freeze()
            linear_to_lora_layers(m, len(m.layers), {"rank": 4, "scale": 2.0, "dropout": 0.0,
                                                     "keys": ["self_attn.q_proj", "self_attn.o_proj"]})
            mx.random.seed(1)
            for l in m.layers:
                for p in (l.self_attn.q_proj, l.self_attn.o_proj):
                    p.lora_b = mx.random.normal(p.lora_b.shape) * 0.05
            mx.eval(m.parameters())
            if ckpt and not patched:
                S.grad_checkpoint(m.layers[0]); patched = True   # patches the layer class once
            def loss_of():
                lvg = nn.value_and_grad(m, S.default_loss)
                state = [m.state]
                step = partial(mx.compile, inputs=state, outputs=state)(lambda b, l: lvg(m, b, l))
                (lv, toks), g = step(batch, lengths); mx.eval(lv, g)   # with the gradients: the recompute is live
                return lv.item()
            originals = S._install_qat(m, bits, 64)
            if hooks != "all":
                for (cls, attr), o in list(originals.items()):
                    if cls.__name__ != hooks:
                        setattr(cls, attr, o)
            try:
                l_qat = loss_of()
            finally:
                S._restore_qat(originals)
            mods = [mod for _, mod in m.named_modules()]
            inner = {id(mod.linear) for mod in mods if hasattr(mod, "lora_a")}
            new = {}
            for mod in mods:
                kind = "LoRALinear" if hasattr(mod, "lora_a") else type(mod).__name__
                if hooks != "all" and kind != hooks:
                    continue
                if hasattr(mod, "lora_a"):
                    new[id(mod)] = fq(mod.fuse().weight)
                elif isinstance(mod, (nn.Linear, nn.Embedding)) and id(mod) not in inner:
                    new[id(mod)] = fq(mod.weight)
            mx.eval(list(new.values()))
            for mod in mods:
                if id(mod) in new:
                    if hasattr(mod, "lora_a"):
                        mod.linear.weight = new[id(mod)]; mod.lora_b = mx.zeros_like(mod.lora_b)
                    else:
                        mod.weight = new[id(mod)]
            mx.eval(m.parameters())
            out.append([dtype, bits, hooks, int(ckpt), l_qat, loss_of()])
    print("B115 DEPLOYED " + json.dumps(out))
''')


def run(cmd, timeout=600, **kw):
    # -I (isolated) everywhere: mlx_lm_lora resolves to the editable install of work/m8/mlx-lm-lora in work/m8/venv
    return subprocess.run(cmd, capture_output=True, text=True, cwd=str(ROOT), timeout=timeout, **kw)


def pick(out, tag):
    lines = [l for l in out.splitlines() if l.startswith(tag)]
    return lines[-1][len(tag):].strip() if lines else None


@unittest.skipUnless(HAVE, "needs work/m8/venv and work/m8/mlx-lm-lora")
class QatExactForward(unittest.TestCase):
    """B115b: forward = dequantize(quantize(w)) exactly; gradient = identity exactly."""
    rows = None

    @classmethod
    def setUpClass(cls):
        r = run([str(VENV_PY), "-I", "-c", EXACT])
        cls.out = r.stdout + r.stderr
        got = pick(r.stdout, "B115 EXACT")
        cls.rows = json.loads(got) if r.returncode == 0 and got else None
        if cls.rows:
            print("\n" + "\n".join(f"  {dt:8s} {b} bits: forward differs from dequantize(quantize(w)) in {nv} of {n} entries "
                                    f"({nb} by bits, {n0} -0.0 in fq); gradient differs from the cotangent in {ng}"
                                    for dt, b, n, nv, nb, n0, ng, ydt, gdt in cls.rows))

    def test_forward_equals_dequantize_quantize_bit_for_bit_at_4_and_2_bits(self):
        self.assertIsNotNone(self.rows, self.out[-2500:])
        self.assertEqual(sorted((r[0], r[1]) for r in self.rows),
                         [("bfloat16", 2), ("bfloat16", 4), ("float32", 2), ("float32", 4)])
        for dt, b, n, nv, nb, n0, ng, ydt, gdt in self.rows:
            self.assertEqual(ydt.split(".")[-1], dt)
            self.assertEqual(nv, 0, f"{dt} {b} bits: {nv} of {n} forward values differ from dequantize(quantize(w))")
            self.assertEqual(nb, 0, f"{dt} {b} bits: {nb} of {n} forward values differ by bits")

    def test_qat_forward_equals_the_deployed_fake_quantized_model(self):
        rows = []
        for dtype in ("bfloat16", "float32"):
            for ckpt in ("1", "0"):
                r = run([str(VENV_PY), "-I", "-c", DEPLOYED, json.dumps(CFG), dtype, ckpt])
                got = pick(r.stdout, "B115 DEPLOYED")
                self.assertEqual(r.returncode, 0, (r.stdout + r.stderr)[-2500:])
                rows += json.loads(got)
        print("\n" + "\n".join(f"  {dt:8s} {b} bits hooks={h:9s} compiled, grad_checkpoint={c}: QAT loss {lq!r}, deployed "
                                f"model {ld!r}" for dt, b, h, c, lq, ld in rows))
        self.assertEqual(len(rows), 2 * 2 * 2 * 2)
        for dt, b, h, c, lq, ld in rows:
            self.assertEqual(lq, ld, f"{dt} {b} bits hooks={h} grad_checkpoint={c}")

    def test_gradient_is_the_identity(self):
        self.assertIsNotNone(self.rows, self.out[-2500:])
        for dt, b, n, nv, nb, n0, ng, ydt, gdt in self.rows:
            self.assertEqual(gdt.split(".")[-1], dt)
            self.assertEqual(ng, 0, f"{dt} {b} bits: the gradient differs from the cotangent in {ng} of {n} entries")


@unittest.skipUnless(HAVE, "needs work/m8/venv and work/m8/mlx-lm-lora")
class QatWeightsAndStep(unittest.TestCase):
    def test_fake_quantized_weight_equals_dequantize_quantize_at_4_and_2_bits(self):
        """Every entry equal, in float32 and in bfloat16 (the real base's dtype). Before B115b the forward value was
        w + (dequantize(quantize(w)) - w), whose bf16 rounding was off in a few entries (see the B115 report)."""
        r = run([str(VENV_PY), "-I", "-c", WEIGHTS, json.dumps(CFG)])
        got = pick(r.stdout, "B115 WEIGHTS")
        self.assertEqual(r.returncode, 0, (r.stdout + r.stderr)[-2500:])
        rows = json.loads(got)
        print("\n" + "\n".join(f"  {dt:8s} {b} bits  {'OK  ' if ok else 'FAIL'}  {name}: {n} of {size} entries differ"
                                + (f" (max {u:.2e} of a step)" if n else "") for dt, b, name, ok, n, size, u in rows))
        self.assertEqual(len(rows), 2 * (12 + 2 + 1) + 2 * (12 + 2))
        for dt, b, name, ok, n, size, u in rows:
            self.assertTrue(ok, f"{dt} {b} bits {name}: {n} of {size} entries differ, max {u} of a step")

    def test_checkpointed_compiled_step_equals_the_runs_that_worked_before(self):
        res = {}
        for compiled, ckpt, formula in (("1", "0", "bacbd5d"), ("0", "1", "bacbd5d"), ("1", "1", "bacbd5d"),
                                        ("1", "0", "current"), ("0", "1", "current"), ("1", "1", "current")):
            r = run([str(VENV_PY), "-I", "-c", STEP, json.dumps(CFG), compiled, ckpt, formula])
            out = r.stdout + r.stderr
            res[(compiled, ckpt, formula)] = (r.returncode, json.loads(pick(r.stdout, "B115 STEP")) if r.returncode == 0 else
                                              pick(out, "B115 STEP_ERROR") or out[-500:])
        for k, (rc, v) in res.items():
            print(f"\n  compile={k[0]} grad_checkpoint={k[1]} quantiser={k[2]}: " +
                  (f"loss {v['loss']:.7f}" if rc == 0 else f"FAILED {v}"), end="")
        print()
        ref_rc, ref = res[("1", "0", "bacbd5d")]
        self.assertEqual(ref_rc, 0, ref)
        self.assertEqual(res[("0", "1", "bacbd5d")][0], 0)
        target_rc, target = res[("1", "1", "current")]
        self.assertEqual(target_rc, 0, f"compiled + checkpointed QAT step fails: {target}")
        self.assertEqual(len(ref["grads"]), 6 * 2 * 2)   # 6 layers x (q, o) x (lora_a, lora_b)
        for key in (("1", "0", "current"), ("0", "1", "current"), ("1", "1", "current"), ("0", "1", "bacbd5d")):
            rc, v = res[key]
            self.assertEqual(rc, 0, f"{key}: {v}")
            self.assertAlmostEqual(v["loss"], ref["loss"], places=5, msg=str(key))
            self.assertEqual(sorted(v["grads"]), sorted(ref["grads"]))
            # per tensor relative L2 difference; compiled and uncompiled graphs round differently in float32 (about 1e-5)
            worst = max((sum((a - b) ** 2 for a, b in zip(v["grads"][t], g)) / sum(b * b for b in g)) ** 0.5
                        for t, g in ref["grads"].items())
            print(f"  compile={key[0]} grad_checkpoint={key[1]} quantiser={key[2]}: worst per-tensor relative L2 "
                  f"gradient difference against compile=1 grad_checkpoint=0 quantiser=bacbd5d: {worst:.2e}")
            self.assertLess(worst, 1e-4, f"{key}: worst per-tensor relative L2 gradient difference {worst}")
        # B115b changed the forward value in rare entries (exact form), so old and new are compared within tolerance above
        for g in (("1", "0"), ("0", "1")):
            same = res[g + ("current",)][1] == res[g + ("bacbd5d",)][1]
            print(f"  compile={g[0]} grad_checkpoint={g[1]}: current and bacbd5d formula identical bit for bit: {same}")


@unittest.skipUnless(HAVE_TOK, "needs work/m8/venv and the base tokenizer files")
class QatTrainerWithCheckpointing(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = Path(tempfile.mkdtemp(prefix="b115_qat_"))
        cls.tiny = cls.tmp / "tiny"
        r = run([str(VENV_PY), "-I", "-c", MAKE_TINY, str(cls.tiny), str(TOKDIR), json.dumps(CFG)])
        assert r.returncode == 0, r.stderr[-2000:]
        rows = []
        for i in range(6):
            u = f"Question {i} about a Kafka cluster. " + "Documentation excerpt about replication and ISR. " * (3 + 2 * i)
            rows.append([{"role": "system", "content": "You are an SRE assistant."}, {"role": "user", "content": u},
                         {"role": "assistant", "content": f"Answer {i}. Check the broker listeners first. Then the controller "
                                                          f"quorum. Then the ISR of each partition {i}."}])
        (cls.tmp / "sft").mkdir()
        (cls.tmp / "sft" / "train.jsonl").write_text("".join(json.dumps({"messages": m}) + "\n" for m in rows[:5]))
        (cls.tmp / "dpo").mkdir()
        (cls.tmp / "dpo" / "train.jsonl").write_text("".join(json.dumps(
            {"system": m[0]["content"], "prompt": m[1]["content"], "chosen": m[2]["content"],
             "rejected": m[2]["content"].replace("Then the controller quorum.", "Then restart everything.")}) + "\n"
            for m in rows[:4]))
        shutil.copytree(cls.tmp / "dpo", cls.tmp / "orpo")   # the same pairs

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.tmp, ignore_errors=True)

    def yaml(self, mode):
        lines = [f"model: {self.tiny}", "train: true", f"train_mode: {mode}", "train_type: lora",
                 'lora_parameters: {rank: 4, scale: 2.0, dropout: 0.0, keys: ["self_attn.q_proj", "self_attn.o_proj"]}',
                 "num_layers: -1", "batch_size: 1", "gradient_accumulation_steps: 1", "max_seq_length: 512",
                 "grad_checkpoint: true", "iters: 4", "steps_per_report: 1", "steps_per_eval: 1000", "val_batches: 1",
                 "save_every: 1000", "save_training_state: false", "learning_rate: 1.0e-5", "seed: 0",
                 "qat_enable: true", "qat_bits: 4", "qat_group_size: 64", "qat_mode: affine", "qat_start_step: 1",
                 "fuse: false", f"data: {self.tmp / mode}", f"adapter_path: {self.tmp / ('ad_' + mode)}"]
        if mode == "sft":
            lines.append("mask_prompt: true")
        elif mode == "dpo":
            lines += ["beta: 0.1", f"reference_model_path: {self.tiny}"]
        else:   # orpo: no reference model
            lines += ["beta: 0.1"]
        p = self.tmp / f"{mode}.yaml"
        p.write_text("\n".join(lines) + "\n")
        return p

    def check_mode(self, mode):
        r = run([str(VENV_PY), "-I", "-c", RUN_TRAINER, str(self.yaml(mode))])
        out = r.stdout + r.stderr
        its = [dict(kv.split("=") for kv in l.split()[2:]) for l in out.splitlines() if l.startswith("B115 IT")]
        err = [l for l in out.splitlines() if "Error" in l][-1:]
        print(f"\n  {mode}: exit {r.returncode}, iterations {len(its)} of 4, qat_calls per iteration "
              f"{[int(i['qat_calls']) for i in its]}, losses {[i['loss'] for i in its]}" + (f", last error: {err[0]}" if err else ""))
        self.assertEqual(r.returncode, 0, out[-2500:])
        self.assertEqual([int(i["it"]) for i in its], [1, 2, 3, 4], out[-1500:])
        calls = [int(i["qat_calls"]) for i in its]
        self.assertEqual(calls[0], 0, "iteration 1 must be plain training (hooks install after the first optimiser step)")
        self.assertGreater(calls[1], 0, "the fake quantiser is not called after the hooks are installed")
        for i in its:
            self.assertNotIn(i["loss"], ("nan", "inf"))

    def test_sft_qat_with_grad_checkpoint_runs_3_qat_iterations(self):
        self.check_mode("sft")

    def test_dpo_qat_with_grad_checkpoint_runs_3_qat_iterations(self):
        self.check_mode("dpo")

    def test_orpo_qat_with_grad_checkpoint_runs_3_qat_iterations(self):
        self.check_mode("orpo")


@unittest.skipUnless(HAVE and KEYS_TEST.exists(), "needs work/m8/venv and B95's keys test")
class B95KeysTest(unittest.TestCase):
    def test_b95_keys_test_still_passes(self):
        # the script sets no device; run it with the CPU as mlx's default device (no GPU in this suite)
        code = ("import sys, runpy; import mlx.core as mx; mx.set_default_device(mx.cpu); "
                "sys.argv = [sys.argv[1]]; runpy.run_path(sys.argv[0], run_name='__main__')")
        r = run([str(VENV_PY), "-I", "-c", code, str(KEYS_TEST)])
        last = (r.stdout.strip().splitlines() or ["(no output)"])[-1]
        print("\n  B95 keys test: " + last)
        self.assertEqual(r.returncode, 0, (r.stdout + r.stderr)[-2500:])
        self.assertIn("assertions passed", last)


if __name__ == "__main__":
    unittest.main()
