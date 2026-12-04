"""B242 (M8 / KAF-5): QAT in DPO mode on a bf16 model, the pinned mlx-lm-lora (work/m8/mlx-lm-lora, branch kaf5-keys).

P0 (3 Dec) ran DPO-mode QAT on the bf16 31B: p0_dpo4 and p0_dpo2w logged iteration 1 and exited at iteration 2, the first QAT
iteration, with "IndexError: unordered_map::at: key not found" from train_dpo's compiled step. The cause: the DPO step runs the
policy twice (chosen, rejected) in one mx.compile'd graph. The QAT hook of a LoRA layer rounds its merged weight with mx.quantize
(a node with three outputs), and the two forwards built identical merge-and-round chains, which mx.compile merges; its fusion
pass then fails. It needs bf16 on the tiny model (the float32 tests of tests/test_m8_qat.py never met it) and happens with or
without grad_checkpoint. ORPO (two forwards too) fails the same way; SFT (one forward) does not. The fix (fork commit after
9959098): the hook reads the LoRA matrices through mx.depends(., stop_gradient(x)), so each forward builds its own chain. The
values are unchanged.

Offline, CPU only: tiny random bf16 gemma4_text and gemma4 (the 31B's wrapper type) models of B115's shape, and the tokenizer
files of the base snapshot (tokenizer only). Every mlx run is a subprocess of work/m8/venv/bin/python with the CPU as mlx's
default device; the file skips without that venv or the tokenizer. The fork at 9959098 (before the fix) is taken with
`git archive` into a temporary folder; the fork's working tree is not touched. About 3 minutes.

  .venv/bin/python -m unittest tests.test_m8_b242_qat_dpo -v
"""
import json
import os
import re
import shutil
import subprocess
import tempfile
import textwrap
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
VENV_PY = ROOT / "work" / "m8" / "venv" / "bin" / "python"
FORK = ROOT / "work" / "m8" / "mlx-lm-lora"
PRE_FIX = "9959098"   # the fork commit P0 ran (3 Dec), before B242


def _tokdir():
    env = os.environ.get("M8_TEST_TOKENIZER_DIR")
    cands = [Path(env)] if env else []
    cands += sorted(Path(os.path.expanduser("~/.cache/huggingface/hub/models--google--gemma-4-31B-it/snapshots")).glob("*"))
    for c in cands:
        if (c / "tokenizer.json").exists() and (c / "chat_template.jinja").exists():
            return c
    return None


TOKDIR = _tokdir()
HAVE = VENV_PY.exists() and FORK.exists() and TOKDIR is not None
TEXT = dict(model_type="gemma4_text", hidden_size=64, num_hidden_layers=6, intermediate_size=128, num_attention_heads=4,
            head_dim=16, global_head_dim=32, num_key_value_heads=2, num_global_key_value_heads=1, num_kv_shared_layers=0,
            hidden_size_per_layer_input=0, vocab_size=262144, vocab_size_per_layer_input=262144, sliding_window=8,
            layer_types=["sliding_attention"] * 5 + ["full_attention"], attention_k_eq_v=True, use_double_wide_mlp=False,
            tie_word_embeddings=True, bos_token_id=2, eos_token_id=1, pad_token_id=0, final_logit_softcapping=30.0)
WIDE = ["self_attn.q_proj", "self_attn.k_proj", "self_attn.v_proj", "self_attn.o_proj", "mlp.gate_proj", "mlp.up_proj",
        "mlp.down_proj"]

PRELUDE = textwrap.dedent('''
    import json, sys
    if len(sys.argv) > 1 and sys.argv[1].startswith("--fork="):   # an archived fork tree first on the path
        sys.path.insert(0, sys.argv.pop(1)[len("--fork="):])
    import mlx.core as mx
    mx.set_default_device(mx.cpu)
    _info = mx.device_info   # the CPU device has no working-set size, which the trainers read
    mx.device_info = lambda *a, **k: {"max_recommended_working_set_size": 1 << 30, **_info(*a, **k)}
    import mlx.nn as nn
''')

# A tiny bf16 model on disk: gemma4_text, or the gemma4 wrapper (model_type of the 31B's config.json) around the same text config.
MAKE_TINY = PRELUDE + textwrap.dedent('''
    from pathlib import Path
    from mlx.utils import tree_flatten
    from mlx_lm.models import gemma4, gemma4_text
    out, tokdir, text, wrap = Path(sys.argv[1]), Path(sys.argv[2]), json.loads(sys.argv[3]), sys.argv[4] == "1"
    mx.random.seed(0)
    if wrap:
        cfg = dict(model_type="gemma4", vocab_size=text["vocab_size"], tie_word_embeddings=True, text_config=dict(text))
        m = gemma4.Model(gemma4.ModelArgs.from_dict(cfg))
    else:
        cfg = dict(text)
        m = gemma4_text.Model(gemma4_text.ModelArgs.from_dict(cfg))
    mx.eval(m.parameters())
    m.set_dtype(mx.bfloat16)   # the 31B is bf16
    out.mkdir(parents=True)
    mx.save_safetensors(str(out / "model.safetensors"), dict(tree_flatten(m.parameters())), metadata={"format": "mlx"})
    json.dump(cfg, open(out / "config.json", "w"))
    for f in ("tokenizer.json", "tokenizer_config.json", "chat_template.jinja", "generation_config.json"):
        if (tokdir / f).exists():
            (out / f).symlink_to(tokdir / f)
''')

# The trainer's own entry point; one "B242 LOSS" line per report with the full-precision loss and the quantiser's Python calls
# so far (calls happen while mx.compile traces, so a replayed trace adds none).
RUN_TRAINER = PRELUDE + textwrap.dedent('''
    import functools, importlib, runpy
    S = importlib.import_module("mlx_lm_lora.trainer.sft_trainer")
    print("B242 FORK " + S.__file__, flush=True)
    calls = [0]
    _fq = S._affine_fake_quantize_tensor
    def counted(*a, **k):
        calls[0] += 1
        return _fq(*a, **k)
    S._affine_fake_quantize_tensor = counted
    class Rec:
        def on_train_loss_report(self, info):
            print(f"B242 LOSS it={info['iteration']} loss={info['train_loss']!r} qat_calls={calls[0]}", flush=True)
        def on_val_loss_report(self, info):
            pass
    for mod, fn in (("dpo_trainer", "train_dpo"), ("orpo_trainer", "train_orpo")):
        m = importlib.import_module("mlx_lm_lora.trainer." + mod)
        orig = getattr(m, fn)
        def wrapped(*a, _orig=orig, **k):
            k["training_callback"] = k.get("training_callback") or Rec()
            return _orig(*a, **k)
        setattr(m, fn, functools.wraps(orig)(wrapped))
    sys.argv = ["mlx_lm_lora.train", "-c"] + sys.argv[1:]
    runpy.run_module("mlx_lm_lora.train", run_name="__main__", alter_sys=True)
''')

# One DPO step with the QAT hooks installed, built as train_dpo builds it (loss_wrapper over get_token_scores, compute_score and
# dpo_loss; the policy closed over; the reference a separate frozen copy under stop_gradient; mx.compile with
# inputs = outputs = [model.state, optimizer.state, mx.random.state]), compiled or not. Prints the loss and the LoRA gradients,
# and whether the hooks changed the reference's and the policy's token scores.
ONE_STEP = PRELUDE + textwrap.dedent('''
    from functools import partial
    from types import SimpleNamespace
    import mlx.optimizers as optim
    from mlx.utils import tree_flatten, tree_map
    from mlx_lm.models import gemma4_text
    from mlx_lm.tuner.utils import linear_to_lora_layers
    import mlx_lm_lora.trainer.dpo_trainer as D
    import mlx_lm_lora.trainer.sft_trainer as S
    text, dtype, compiled, keys, bits = json.loads(sys.argv[1]), sys.argv[2], sys.argv[3] == "1", json.loads(sys.argv[4]), int(sys.argv[5])
    text["vocab_size"] = text["vocab_size_per_layer_input"] = 4096
    dt = mx.bfloat16 if dtype == "bfloat16" else mx.float32
    def tiny():
        mx.random.seed(0)
        m = gemma4_text.Model(gemma4_text.ModelArgs.from_dict(text)); mx.eval(m.parameters()); m.set_dtype(dt)
        return m
    model = tiny(); model.freeze()
    linear_to_lora_layers(model, len(model.layers), {"rank": 4, "scale": 2.0, "dropout": 0.0, "keys": keys})
    mx.random.seed(1)   # a nonzero lora_b: the merged weight differs from the base
    model.update(tree_map(lambda p: p + 0.01 * mx.random.normal(p.shape).astype(p.dtype), model.trainable_parameters()))
    mx.eval(model.parameters())
    ref = tiny().freeze()
    S.grad_checkpoint(model.layers[0])
    opt = optim.Adam(learning_rate=1e-5)
    state = [model.state, opt.state, mx.random.state]
    mx.random.seed(7)
    chosen, rejected = mx.random.randint(3, 4000, (1, 40)), mx.random.randint(3, 4000, (1, 40))
    mask = mx.concatenate([mx.zeros((1, 9)), mx.ones((1, 31))], axis=1)
    r0, p0 = D.get_token_scores(ref, chosen, mask), D.get_token_scores(model, chosen, mask)
    mx.eval(r0, p0)
    S._install_qat_hooks(model, SimpleNamespace(qat_enable=True, qat_bits=bits, qat_group_size=64))
    r1, p1 = D.get_token_scores(ref, chosen, mask), D.get_token_scores(model, chosen, mask)
    mx.eval(r1, p1)
    def loss_wrapper(c, r, cm, rm):
        pc = D.compute_score(D.get_token_scores(model, c, cm), cm, "sigmoid")
        pr = D.compute_score(D.get_token_scores(model, r, rm), rm, "sigmoid")
        rc = D.compute_score(mx.stop_gradient(D.get_token_scores(ref, c, cm)), cm, "sigmoid")
        rr = D.compute_score(mx.stop_gradient(D.get_token_scores(ref, r, rm)), rm, "sigmoid")
        return D.dpo_loss(policy_chosen_score=pc, policy_rejected_score=pr, reference_chosen_score=rc,
                          reference_rejected_score=rr, chosen_masks=cm, rejected_masks=rm, beta=0.1, delta=50.0,
                          loss_type="sigmoid")
    lvg = nn.value_and_grad(model, loss_wrapper)
    def step(batch):
        (lv, _, _, _), g = lvg(*batch)
        return lv, g
    if compiled:
        step = partial(mx.compile, inputs=state, outputs=state)(step)
    try:
        lv, g = step((chosen, rejected, mask, mask)); mx.eval(lv, g)
    except Exception as e:
        print("B242 STEP " + json.dumps({"error": f"{type(e).__name__}: {e}"})); sys.exit(1)
    grads = {k: v.astype(mx.float32).flatten().tolist() for k, v in tree_flatten(g)}
    print("B242 STEP " + json.dumps({"loss": lv.item(), "grads": grads, "ref_unchanged": bool(mx.array_equal(r0, r1).item()),
                                     "policy_changed": not bool(mx.array_equal(p0, p1).item())}))
''')

# _adapter_merged_weight(after=x) against _adapter_merged_weight(): the same value, bit for bit (linear and embedding LoRA).
MERGED = PRELUDE + textwrap.dedent('''
    from mlx_lm.tuner.lora import LoRAEmbedding, LoRALinear
    import mlx_lm_lora.trainer.sft_trainer as S
    out = []
    for dt in (mx.float32, mx.bfloat16):
        mx.random.seed(3)
        lin = LoRALinear.from_base(nn.Linear(128, 96, bias=False), r=4, scale=2.0)
        emb = LoRAEmbedding.from_base(nn.Embedding(50, 64), r=4, scale=2.0)
        for mod in (lin, emb):
            mod.lora_b = 0.05 * mx.random.normal(mod.lora_b.shape)
            (mod.linear if mod is lin else mod.embedding).set_dtype(dt)
        x = mx.random.normal((2, 5, 128)).astype(dt)
        ids = mx.array([[1, 7, 9]])
        for mod, kind, after in ((lin, "linear", x), (emb, "embedding", ids)):
            a, b = S._adapter_merged_weight(mod, kind), S._adapter_merged_weight(mod, kind, after=mx.stop_gradient(after))
            out.append([str(dt), kind, a.dtype == b.dtype and a.shape == b.shape and bool(mx.array_equal(a, b).item())])
    print("B242 MERGED " + json.dumps(out))
''')


def run(cmd, timeout=900, **kw):
    # -I (isolated) everywhere: mlx_lm_lora resolves to the editable install of work/m8/mlx-lm-lora in work/m8/venv,
    # unless --fork=<dir> puts an archived tree first on sys.path
    return subprocess.run(cmd, capture_output=True, text=True, cwd=str(ROOT), timeout=timeout, **kw)


def pick(out, tag):
    lines = [l for l in out.splitlines() if l.startswith(tag)]
    return lines[-1][len(tag):].strip() if lines else None


def losses(out):
    return [(int(i), float(l), int(c)) for i, l, c in re.findall(r"B242 LOSS it=(\d+) loss=(\S+) qat_calls=(\d+)", out)]


@unittest.skipUnless(HAVE, "needs work/m8/venv, work/m8/mlx-lm-lora and the base tokenizer files")
class DpoQatBf16Trainer(unittest.TestCase):
    """P0's DPO settings through mlx_lm_lora.train on tiny bf16 models; the fork at 9959098 for the before-and-after checks."""

    @classmethod
    def setUpClass(cls):
        cls.tmp = Path(tempfile.mkdtemp(prefix="b242_qat_dpo_"))
        for name, wrap in (("text16", "0"), ("wrap16", "1")):
            r = run([str(VENV_PY), "-I", "-c", MAKE_TINY, str(cls.tmp / name), str(TOKDIR), json.dumps(TEXT), wrap])
            assert r.returncode == 0, r.stderr[-2000:]
        rows = []
        for i in range(4):   # 4 pairs of different lengths, so every iteration of epoch 1 is a new trace
            u = f"Question {i} about a Kafka cluster. " + "Documentation excerpt about replication and ISR. " * (3 + 2 * i)
            a = f"Answer {i}. Check the broker listeners first. Then the controller quorum. Then the ISR of each partition {i}."
            rows.append({"system": "You are an SRE assistant.", "prompt": u, "chosen": a,
                         "rejected": a.replace("Then the controller quorum.", "Then restart everything.")})
        (cls.tmp / "pairs").mkdir()
        (cls.tmp / "pairs" / "train.jsonl").write_text("".join(json.dumps(r) + "\n" for r in rows))
        cls.pre_fix = cls.tmp / "fork_pre_fix"
        cls.pre_fix.mkdir()
        arc = subprocess.run(["git", "-C", str(FORK), "archive", PRE_FIX, "mlx_lm_lora"], capture_output=True, timeout=120)
        assert arc.returncode == 0, arc.stderr[-500:]
        subprocess.run(["tar", "-x", "-C", str(cls.pre_fix)], input=arc.stdout, check=True, timeout=120)

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.tmp, ignore_errors=True)

    def yaml(self, name, model="text16", mode="dpo", qat=True, keys=("self_attn.q_proj", "self_attn.o_proj"), bits=4, **over):
        """p0_dpo4.yaml's values (B235), with rank 4 and max_seq_length 512 for the tiny model; `over` adds or replaces keys."""
        v = {"model": self.tmp / model, "train": "true", "train_mode": mode, "train_type": "lora",
             "lora_parameters": "{rank: 4, scale: 2.0, dropout: 0.0, keys: " + json.dumps(list(keys)) + "}",
             "num_layers": -1, "batch_size": 1, "gradient_accumulation_steps": 1, "max_seq_length": 512,
             "grad_checkpoint": "true", "iters": 5, "epochs": 2, "steps_per_report": 1, "steps_per_eval": 1000,
             "val_batches": 1, "save_every": 1000, "save_training_state": "false", "learning_rate": "1.0e-5", "beta": 0.1,
             "seed": 0, "qat_enable": "true" if qat else "false", "qat_bits": bits, "qat_group_size": 64, "qat_mode": "affine",
             "qat_start_step": 1, "qat_interval": 1, "fuse": "false", "data": self.tmp / "pairs",
             "adapter_path": self.tmp / f"ad_{name}"}
        if mode == "dpo":
            v.update({"dpo_cpo_loss_type": "sigmoid", "delta": 50.0, "reference_model_path": self.tmp / model})
        v.update(over)
        p = self.tmp / f"{name}.yaml"
        p.write_text("".join(f"{k}: {x}\n" for k, x in v.items()))
        return p

    def train(self, yaml, *extra, pre_fix=False):
        fork = [f"--fork={self.pre_fix}"] if pre_fix else []
        r = run([str(VENV_PY), "-I", "-c", RUN_TRAINER] + fork + [str(yaml), *extra])
        out = r.stdout + r.stderr
        where = pick(out, "B242 FORK") or ""
        self.assertEqual(str(self.pre_fix) in where, pre_fix, where)
        return r.returncode, losses(out), out

    def check_five_qat_iterations(self, name, **kw):
        rc, its, out = self.train(self.yaml(name, **kw))
        print(f"\n  {name}: exit {rc}, iterations {[i for i, _, _ in its]}, quantiser calls {[c for _, _, c in its]}, "
              f"losses {[round(l, 6) for _, l, _ in its]}", end="")
        self.assertEqual(rc, 0, out[-2500:])
        self.assertEqual([i for i, _, _ in its], [1, 2, 3, 4, 5], out[-1500:])
        calls = [c for _, _, c in its]
        self.assertEqual(calls[0], 0, "iteration 1 is plain DPO (the hooks install after the first optimiser step)")
        self.assertTrue(calls[0] < calls[1] < calls[2] < calls[3], f"iterations 2 to 4 (new pairs) trace the quantiser: {calls}")
        for _, l, _ in its:
            self.assertTrue(l == l and abs(l) < 1e6, its)

    def test_p0_dpo4_and_dpo2w_run_5_iterations_in_bf16(self):
        self.check_five_qat_iterations("dpo4_wrap16", model="wrap16")
        self.check_five_qat_iterations("dpo2w_wrap16", model="wrap16", keys=WIDE, bits=2)
        self.check_five_qat_iterations("dpo4_text16", model="text16")

    def test_orpo_qat_runs_5_iterations_in_bf16(self):
        self.check_five_qat_iterations("orpo4_text16", mode="orpo")

    def test_the_fork_before_the_fix_fails_at_the_first_qat_iteration(self):
        """The negative control: 9959098 (what P0 ran) on the same config ends at iteration 2 with P0's error."""
        rc, its, out = self.train(self.yaml("dpo4_pre_fix"), pre_fix=True)
        print(f"\n  9959098, dpo4 bf16: exit {rc}, iterations {[i for i, _, _ in its]}", end="")
        self.assertNotEqual(rc, 0)
        self.assertEqual([i for i, _, _ in its], [1])
        self.assertIn("IndexError: unordered_map::at: key not found", out)

    def test_dpo_without_qat_equals_the_fork_before_the_fix(self):
        rc_a, a, out_a = self.train(self.yaml("ctl_fixed", qat=False))
        rc_b, b, out_b = self.train(self.yaml("ctl_pre_fix", qat=False), pre_fix=True)
        print(f"\n  DPO without QAT, losses: fixed {[l for _, l, _ in a]}; 9959098 {[l for _, l, _ in b]}", end="")
        self.assertEqual((rc_a, rc_b), (0, 0), (out_a + out_b)[-2500:])
        self.assertEqual([i for i, _, _ in a], [1, 2, 3, 4, 5])
        self.assertEqual([i for i, _, _ in a], [i for i, _, _ in b])
        for (_, la, ca), (_, lb, cb) in zip(a, b):
            self.assertLessEqual(abs(la - lb), 1e-6)
            self.assertEqual((ca, cb), (0, 0))

    def test_resume_after_step_2_installs_the_hooks_and_continues(self):
        """H-30 (fork 963ed0b) in DPO mode with QAT in bf16: resumed from the step-2 checkpoint, iteration 3 traces the quantiser
        (the hooks went in before the loop) and iterations 3 to 5 equal the uninterrupted run's losses."""
        y = self.yaml("resume_straight", save_every=2, save_training_state="true")
        rc, straight, out = self.train(y)
        self.assertEqual(rc, 0, out[-2500:])
        ckpt = self.tmp / "ad_resume_straight" / "0000002_training_checkpoint"
        self.assertTrue((ckpt / "state.json").exists())
        rc, resumed, out = self.train(y, "--resume-checkpoint", str(ckpt), "--adapter-path", str(self.tmp / "ad_resumed"))
        print(f"\n  resume from {ckpt.name}: exit {rc}, iterations {[i for i, _, _ in resumed]}, quantiser calls "
              f"{[c for _, _, c in resumed]}, losses {[l for _, l, _ in resumed]} (straight {[l for _, l, _ in straight[2:]]})",
              end="")
        self.assertEqual(rc, 0, out[-2500:])
        self.assertIn(f"Resumed training state from {ckpt} at iteration 2", out)
        self.assertEqual([i for i, _, _ in resumed], [3, 4, 5])
        self.assertGreater(resumed[0][2], 0, "iteration 3, the first after the resume, runs under QAT")
        for (_, lr, _), (_, ls, _) in zip(resumed, straight[2:]):
            self.assertLessEqual(abs(lr - ls), 1e-6)


@unittest.skipUnless(HAVE, "needs work/m8/venv, work/m8/mlx-lm-lora and the base tokenizer files")
class DpoQatOneStep(unittest.TestCase):
    def step(self, dtype, compiled, keys, bits):
        r = run([str(VENV_PY), "-I", "-c", ONE_STEP, json.dumps(TEXT), dtype, "1" if compiled else "0", json.dumps(keys),
                 str(bits)])
        res = json.loads(pick(r.stdout, "B242 STEP") or "{}")
        self.assertEqual(r.returncode, 0, (r.stdout + r.stderr)[-2500:])
        return res

    def test_compiled_step_equals_uncompiled_and_the_reference_pass_is_full_precision(self):
        """bf16: loss and every LoRA gradient bit for bit; float32: loss within 1e-5 relative, gradients within 2e-5 relative L2
        per tensor (B115's compiled-against-uncompiled difference was 1.08e-05). The hooks leave the reference's token scores
        unchanged (bit for bit) and change the policy's."""
        for dtype in ("bfloat16", "float32"):
            for keys, bits in ((["self_attn.q_proj", "self_attn.o_proj"], 4), (WIDE, 2)):
                c, u = self.step(dtype, True, keys, bits), self.step(dtype, False, keys, bits)
                self.assertTrue(c["ref_unchanged"] and u["ref_unchanged"])
                self.assertTrue(c["policy_changed"] and u["policy_changed"])
                self.assertEqual(c["grads"].keys(), u["grads"].keys())
                worst = 0.0
                for k in c["grads"]:
                    a, b = c["grads"][k], u["grads"][k]
                    num = sum((x - y) ** 2 for x, y in zip(a, b)) ** 0.5
                    den = max(sum(y * y for y in b) ** 0.5, 1e-30)
                    worst = max(worst, num / den)
                print(f"\n  {dtype} {len(keys)} keys {bits} bits: loss compiled {c['loss']!r}, uncompiled {u['loss']!r}; "
                      f"{len(c['grads'])} gradient tensors, worst relative L2 {worst:.3g}", end="")
                if dtype == "bfloat16":
                    self.assertEqual(c["loss"], u["loss"])
                    self.assertEqual(worst, 0.0)
                else:
                    self.assertLessEqual(abs(c["loss"] - u["loss"]), 1e-5 * abs(u["loss"]))
                    self.assertLessEqual(worst, 2e-5)

    def test_merged_weight_through_depends_is_bit_identical(self):
        r = run([str(VENV_PY), "-I", "-c", MERGED])
        self.assertEqual(r.returncode, 0, (r.stdout + r.stderr)[-2500:])
        rows = json.loads(pick(r.stdout, "B242 MERGED") or "[]")
        self.assertEqual(len(rows), 4)
        for dt, kind, ok in rows:
            self.assertTrue(ok, f"{dt} {kind}")


if __name__ == "__main__":
    unittest.main()
