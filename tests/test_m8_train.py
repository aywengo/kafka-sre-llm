"""B101: scripts/m8_train.py, the M8 supervised training wrapper. Offline, CPU only, no weights: tiny random gemma4_text
and gemma4 models (hidden 64, 6 layers) with the real tokenizer files of the RE model folder (tokenizer only).

Everything that needs mlx runs in a subprocess of work/m8/venv/bin/python with --device cpu, so this file never sets an
mlx device in the test process and the suite skips cleanly where that venv or the tokenizer files are absent.
Run:  work/m8/venv/bin/python -m unittest tests.test_m8_train -v
"""
import json
import os
import signal
import subprocess
import sys
import tempfile
import textwrap
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SCRIPTS = ROOT / "scripts"
VENV_PY = ROOT / "work" / "m8" / "venv" / "bin" / "python"
TOKDIR = Path(os.environ.get("M8_TEST_TOKENIZER_DIR", os.path.expanduser("~/.omlx/models/mlx-community/gemma-4-31b-it-4bit")))
BASE_SNAP = sorted(Path(os.path.expanduser("~/.cache/huggingface/hub/models--google--gemma-4-31B-it/snapshots")).glob("*"))
HAVE = VENV_PY.exists() and (TOKDIR / "tokenizer.json").exists()
sys.path.insert(0, str(SCRIPTS))
import m8_train as T   # stdlib only at import time; mlx is imported lazily inside functions, never in this process

MAKE_TINY = textwrap.dedent('''
    import json, sys
    from pathlib import Path
    import mlx.core as mx
    mx.set_default_device(mx.cpu)
    from mlx.utils import tree_flatten
    from mlx_lm.models import gemma4, gemma4_text
    kind, out, tokdir = sys.argv[1:4]
    CFG = dict(model_type="gemma4_text", hidden_size=64, num_hidden_layers=6, intermediate_size=128, num_attention_heads=4,
        head_dim=16, global_head_dim=32, num_key_value_heads=2, num_global_key_value_heads=1, num_kv_shared_layers=0,
        hidden_size_per_layer_input=0, vocab_size=262144, vocab_size_per_layer_input=262144, sliding_window=8,
        layer_types=["sliding_attention"]*5 + ["full_attention"], attention_k_eq_v=True, use_double_wide_mlp=False,
        tie_word_embeddings=True, bos_token_id=2, eos_token_id=1, pad_token_id=0)
    mx.random.seed(0)
    if kind == "gemma4_text":
        cfg = CFG; m = gemma4_text.Model(gemma4_text.ModelArgs.from_dict(CFG))
    else:
        cfg = dict(model_type="gemma4", vocab_size=262144, text_config=dict(CFG)); m = gemma4.Model(gemma4.ModelArgs.from_dict(cfg))
    mx.eval(m.parameters())
    out = Path(out); out.mkdir(parents=True)
    mx.save_safetensors(str(out / "model.safetensors"), dict(tree_flatten(m.parameters())), metadata={"format": "mlx"})
    json.dump(cfg, open(out / "config.json", "w"))
    for f in ("tokenizer.json", "tokenizer_config.json", "chat_template.jinja", "generation_config.json"):
        (out / f).symlink_to(Path(tokdir) / f)
''')

DRIVER = textwrap.dedent('''
    import os, signal, sys
    sys.path.insert(0, {scripts!r})
    import mlx.core as mx
    mx.set_default_device(mx.cpu)
    import m8_train as T
    cfg = T.load_config({cfg!r})
    {body}
''')

COMPARE = textwrap.dedent('''
    import sys
    import mlx.core as mx
    mx.set_default_device(mx.cpu)
    a, b = mx.load(sys.argv[1]), mx.load(sys.argv[2])
    assert set(a) == set(b) and a, (len(a), len(b))
    d = max(float(mx.abs(a[k] - b[k]).max().item()) for k in a)
    moved = any(float(mx.abs(v).max().item()) > 0 for k, v in a.items() if k.endswith("lora_b")) or not any(k.endswith("lora_b") for k in a)
    print("MAXDIFF", d, "TENSORS", len(a), "MOVED", moved)
''')


def answer(i):
    return f"  Answer {i}: check the broker listeners, then the controller quorum.\n\nSecond paragraph {i} with `kafka-topics.sh`.\n "


def make_rows(n=6, long_row=False):
    rows = []
    for i in range(n):
        user = f"Question {i} about a Kafka cluster. " + ("Documentation excerpt about replication and ISR. " * (60 if long_row and i == 3 else 2))
        rows.append({"id": f"row{i}", "messages": [{"role": "system", "content": "You are an SRE assistant."},
                                                   {"role": "user", "content": user}, {"role": "assistant", "content": answer(i)}],
                     "d1": {"keep": True}})       # B175: SFT trains only rows with d1.keep true
    return rows


def py(args, **kw):
    return subprocess.run([str(VENV_PY), "-I", *args], capture_output=True, text=True, cwd=str(ROOT), **kw)


def step_lines(out):
    return [l for l in out.splitlines() if l.startswith("step ")]


def parse_step(line):
    f = line.split()
    return {"step": f[1], "loss": float(f[3]), "tokens": int(f[5]), "trained": int(f[7]), "rows": f[-1]}


@unittest.skipUnless(HAVE, "needs work/m8/venv and the RE tokenizer files")
class Base(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.TemporaryDirectory(prefix="b101_")
        cls.root = Path(cls.tmp.name)
        (cls.root / "make_tiny.py").write_text(MAKE_TINY)
        (cls.root / "compare.py").write_text(COMPARE)
        cls.models = {}
        for kind in ("gemma4_text", "gemma4"):
            r = py([str(cls.root / "make_tiny.py"), kind, str(cls.root / kind), str(TOKDIR)])
            assert r.returncode == 0, r.stderr[-2000:]
            cls.models[kind] = str(cls.root / kind)
        cls.data = cls.root / "rows.jsonl"
        cls.data.write_text("".join(json.dumps(r) + "\n" for r in make_rows(8)))   # steps 4 x accum 2 x bs 1 = 8 rows (B122 F4)

    @classmethod
    def tearDownClass(cls):
        cls.tmp.cleanup()

    def cfg(self, name, kind="gemma4_text", method="lora", **over):
        c = {"model": self.models[kind], "data": str(self.data), "run_dir": str(self.root / name), "method": method,
             "optimizer": "adam", "learning_rate": 1e-2, "steps": 4, "grad_accumulation_steps": 2, "batch_size": 1,
             "max_seq_length": 4096, "seed": 7, "save_every_steps": 2, "grad_checkpoint": False, "lr_schedule": None}
        if method == "full":
            c.update(num_layers=1, optimizer="adafactor", optimizer_config={"relative_step": False})
        else:
            c.update(num_layers=-1, lora_parameters={"rank": 4, "scale": 2.0, "dropout": 0.0,
                                                     "keys": ["self_attn.q_proj", "self_attn.o_proj"]})
        c.update(over)
        p = self.root / f"{name}.json"
        p.write_text(json.dumps(c))
        return c, str(p)

    def cli(self, cfgpath, *extra, sparse=True):
        """sparse=True adds --allow-sparse-saves (most of B101's configs save every 2 steps); the B122 tests pass sparse=False."""
        return py([str(SCRIPTS / "m8_train.py"), "--config", cfgpath, "--device", "cpu", *(["--allow-sparse-saves"] if sparse else []), *extra])

    def driver(self, cfgpath, body):
        return py(["-c", DRIVER.format(scripts=str(SCRIPTS), cfg=cfgpath, body=body)])

    def maxdiff(self, a, b):
        r = py([str(self.root / "compare.py"), a, b])
        self.assertEqual(r.returncode, 0, r.stderr[-1500:])
        line = [l for l in r.stdout.splitlines() if l.startswith("MAXDIFF")][-1].split()
        return float(line[1]), int(line[3]), line[5] == "True"


class RenderParity(Base):
    """(a) the trained text is the served prompt plus answer plus the template's own closure; the mask starts at the answer."""

    def test_prompt_part_byte_for_byte_and_mask_boundary(self):
        body = textwrap.dedent('''
            import json
            from transformers import AutoTokenizer
            tok = AutoTokenizer.from_pretrained(cfg["model"])
            traits = T.template_traits(tok)
            assert traits[0] == "<turn|>\\n", traits
            rows = [json.loads(l) for l in open(cfg["data"])][:3]
            for r in rows:
                msgs = r["messages"]
                served = tok.apply_chat_template(msgs[:-1], tokenize=False, add_generation_prompt=True, enable_thinking=False)
                assert served.endswith("<|turn>model\\n<|channel>thought\\n<channel|>"), repr(served[-60:])
                ex = T.build_example(tok, r, traits)
                assert ex["prompt"] == served
                assert ex["text"].startswith(served) and ex["text"][:len(served)].encode() == served.encode()
                ans = msgs[-1]["content"].strip()
                assert ex["text"] == served + ans + "<turn|>\\n", repr(ex["text"][-80:])
                p = tok(served, add_special_tokens=False)["input_ids"]
                assert ex["offset"] == len(p) and ex["ids"][:len(p)] == p and ex["ids"].count(tok.bos_token_id) == 1
                first = tok(ans + "<turn|>\\n", add_special_tokens=False)["input_ids"][0]
                assert ex["ids"][ex["offset"]] == first
                assert ex["ids"] == tok(ex["text"], add_special_tokens=False)["input_ids"]
                # the loss mask: trained targets are exactly tokens offset..L-1
                ex2 = [{"ids": ex["ids"], "offset": ex["offset"]}]
                batch, lengths, n_tok, n_tr = T.make_batch(ex2, [0])
                assert n_tr == len(ex["ids"]) - ex["offset"] and n_tok == len(ex["ids"])
                steps = mx.arange(1, batch.shape[1])
                mask = mx.logical_and(steps >= lengths[:, 0:1], steps <= lengths[:, 1:])[0]
                tgt = [i + 1 for i in range(batch.shape[1] - 1) if mask[i].item()]
                assert tgt[0] == ex["offset"] and tgt[-1] == len(ex["ids"]) - 1, (tgt[0], tgt[-1], ex["offset"], len(ex["ids"]))
                # mlx_lm's own ChatDataset boundary differs by the empty channel (the reason this script exists)
                full = tok.apply_chat_template(msgs, tokenize=False, enable_thinking=False)
                assert "<channel|>" not in full
            print("PARITY OK", len(rows))
        ''')
        _, p = self.cfg("a_parity")
        r = self.driver(p, body)
        self.assertEqual(r.returncode, 0, r.stderr[-2500:])
        self.assertIn("PARITY OK 3", r.stdout)

    @unittest.skipUnless(BASE_SNAP, "no base snapshot")
    def test_base_and_re_templates_render_the_same_bytes_for_these_rows(self):
        body = textwrap.dedent('''
            import json
            from transformers import AutoTokenizer
            a = AutoTokenizer.from_pretrained(cfg["model"]); b = AutoTokenizer.from_pretrained({snap!r})
            assert T.template_traits(a) == T.template_traits(b)
            for l in open(cfg["data"]):
                r = json.loads(l)
                assert T.render_prompt(a, r["messages"]) == T.render_prompt(b, r["messages"])
                assert T.build_example(a, r, T.template_traits(a))["ids"] == T.build_example(b, r, T.template_traits(b))["ids"]
            print("SAME OK")
        '''.replace("{snap!r}", repr(str(BASE_SNAP[-1]))))
        _, p = self.cfg("a_tpl")
        r = self.driver(p, body)
        self.assertEqual(r.returncode, 0, r.stderr[-2500:])
        self.assertIn("SAME OK", r.stdout)


class ResumeEquivalence(Base):
    """(b) 4 steps straight equal 2 steps, SIGTERM, resume to 4: same data order, same final weights."""

    def check_method(self, kind, method, tag):
        c, p = self.cfg(f"b_{tag}_straight", kind, method, save_every_steps=1)
        r = self.cli(p)
        self.assertEqual(r.returncode, 0, r.stdout[-1500:] + r.stderr[-1500:])
        straight = step_lines(r.stdout)
        self.assertEqual(len(straight), 4)
        run_s = Path(c["run_dir"])
        # keep the last 2 only
        self.assertEqual(sorted(d.name for d in (run_s / "ckpt").iterdir()), ["step_3", "step_4"])
        done = json.loads((run_s / "train.done").read_text())
        self.assertEqual(done["weights_sha256"], T.sha256_file(run_s / "adapter" / "adapters.safetensors"))
        self.assertEqual(done["steps"], 4)
        self.assertEqual(done["trained_tokens"], sum(parse_step(l)["trained"] for l in straight))
        self.assertEqual(done["tokens"], sum(parse_step(l)["tokens"] for l in straight))
        self.assertGreater(done["peak_mem_gb"], 0)

        c2, p2 = self.cfg(f"b_{tag}_resumed", kind, method)
        r1 = self.driver(p2, "st = T.train(cfg, allow_sparse_saves=True, on_step=lambda s: os.kill(os.getpid(), signal.SIGTERM) if s == 2 else None)\n"
                             "print('STATUS', st)")
        self.assertEqual(r1.returncode, 0, r1.stdout[-1500:] + r1.stderr[-1500:])
        self.assertIn("STATUS stopped", r1.stdout)
        self.assertIn("SIGTERM: stopped cleanly after step 2", r1.stdout)
        run_r = Path(c2["run_dir"])
        self.assertFalse((run_r / "train.done").exists())
        self.assertTrue((run_r / "ckpt" / "step_2" / "meta.json").exists())
        r2 = self.cli(p2)
        self.assertEqual(r2.returncode, 0, r2.stdout[-1500:] + r2.stderr[-1500:])
        self.assertIn("resumed from step_2: step 2", r2.stdout)
        resumed = step_lines(r1.stdout) + step_lines(r2.stdout)
        self.assertEqual([parse_step(l)["step"] for l in resumed], [parse_step(l)["step"] for l in straight])
        self.assertEqual([parse_step(l)["rows"] for l in resumed], [parse_step(l)["rows"] for l in straight], "data order")
        for a, b in zip(straight, resumed):
            self.assertAlmostEqual(parse_step(a)["loss"], parse_step(b)["loss"], places=4)
        d, n, moved = self.maxdiff(str(run_s / "adapter" / "adapters.safetensors"), str(run_r / "adapter" / "adapters.safetensors"))
        self.assertTrue(moved)
        self.assertLess(d, 1e-6, f"max weight difference {d} over {n} tensors")
        done2 = json.loads((run_r / "train.done").read_text())
        self.assertEqual(done2["tokens"], done["tokens"])
        self.assertEqual(done2["trained_tokens"], done["trained_tokens"])
        self.assertEqual(done2["sessions"], 2)
        # a finished run is left alone
        self.assertIn("nothing to do", self.cli(p2).stdout)
        return d

    def test_lora_adam(self):
        self.check_method("gemma4_text", "lora", "lora")

    def test_full_top1_adafactor(self):
        self.check_method("gemma4", "full", "full")

    def test_sigterm_between_periodic_saves_saves_at_the_boundary(self):
        c, p = self.cfg("b_odd", save_every_steps=3)
        r1 = self.driver(p, "st = T.train(cfg, allow_sparse_saves=True, on_step=lambda s: os.kill(os.getpid(), signal.SIGTERM) if s == 2 else None)")
        self.assertEqual(r1.returncode, 0, r1.stderr[-1500:])
        self.assertTrue((Path(c["run_dir"]) / "ckpt" / "step_2" / "meta.json").exists())


class Refusals(unittest.TestCase):
    """(c) config and rows are refused, not repaired. Pure Python: no mlx in this process."""
    BASE = {"model": "m", "data": "d", "run_dir": "r", "method": "lora", "optimizer": "adam", "learning_rate": 1e-5, "steps": 2,
            "batch_size": 1, "grad_accumulation_steps": 1, "grad_checkpoint": False, "lr_schedule": None, "seed": 0,
            "max_seq_length": 8192, "save_every_steps": 1,
            "num_layers": -1, "lora_parameters": {"rank": 16, "scale": 2.0, "dropout": 0.0, "keys": ["self_attn.q_proj"]}}

    def refused(self, **over):
        c = {**self.BASE, **over}
        c = {k: v for k, v in c.items() if v != "DEL"}
        with self.assertRaises(T.ConfigError) as cm:
            T.load_config(c)
        return str(cm.exception)

    def test_base_config_is_valid(self):
        self.assertEqual(T.load_config(dict(self.BASE))["method"], "lora")
        T.load_config({**self.BASE, "method": "dora"})
        T.load_config({**self.BASE, "method": "full", "num_layers": 4, "lora_parameters": None, "optimizer": "adafactor",
                       "optimizer_config": {"relative_step": False}})

    def test_lora_and_dora_without_keys_are_refused(self):
        for m in ("lora", "dora"):
            self.assertIn("keys", self.refused(method=m, lora_parameters={"rank": 16, "scale": 2.0, "dropout": 0.0}))
            self.assertIn("keys", self.refused(method=m, lora_parameters={"rank": 16, "scale": 2.0, "dropout": 0.0, "keys": []}))
            self.assertIn("lora_parameters", self.refused(method=m, lora_parameters=None))
        for k in ("rank", "scale", "dropout"):
            lp = {kk: v for kk, v in self.BASE["lora_parameters"].items() if kk != k}
            self.assertIn(k, self.refused(lora_parameters=lp))

    def test_full_needs_num_layers_and_adafactor_needs_relative_step_false(self):
        full = dict(method="full", lora_parameters=None, optimizer="adafactor", optimizer_config={"relative_step": False})
        self.assertIn("num_layers", self.refused(**{**full, "num_layers": "DEL"}))
        self.assertIn("num_layers", self.refused(**{**full, "num_layers": -1}))
        self.assertIn("relative_step", self.refused(**{**full, "num_layers": 2, "optimizer_config": {}}))

    def test_over_length_row_is_refused_with_its_id_and_nothing_is_written(self):
        if not HAVE:
            self.skipTest("needs work/m8/venv and the RE tokenizer files")
        with tempfile.TemporaryDirectory() as d:
            d = Path(d)
            data = d / "rows.jsonl"
            data.write_text("".join(json.dumps(r) + "\n" for r in make_rows(long_row=True)))
            cfg = {**self.BASE, "model": str(TOKDIR), "data": str(data), "run_dir": str(d / "run"), "max_seq_length": 300}
            (d / "c.json").write_text(json.dumps(cfg))
            r = py([str(SCRIPTS / "m8_train.py"), "--config", str(d / "c.json"), "--device", "cpu"])
            self.assertEqual(r.returncode, 2, r.stdout + r.stderr[-800:])
            self.assertIn("REFUSED", r.stdout)
            self.assertIn("row3", r.stdout)
            self.assertNotIn("row0", r.stdout)
            self.assertFalse((d / "run" / "adapter").exists() or (d / "run" / "ckpt").exists())
            # the same rows pass when the limit is large enough (nothing is truncated to make them fit)
            cfg["max_seq_length"] = 4096
            (d / "c.json").write_text(json.dumps(cfg))
            r = py([str(SCRIPTS / "m8_train.py"), "--config", str(d / "c.json"), "--device", "cpu", "--rows-only"])
            self.assertEqual(r.returncode, 0, r.stdout + r.stderr[-800:])
            self.assertIn("rows ok: 6 rows", r.stdout)

    def test_config_without_keys_through_the_cli_exits_2(self):
        if not HAVE:
            self.skipTest("needs work/m8/venv")
        with tempfile.TemporaryDirectory() as d:
            cfg = {**self.BASE, "lora_parameters": {"rank": 16, "scale": 2.0, "dropout": 0.0}}
            Path(d, "c.json").write_text(json.dumps(cfg))
            r = py([str(SCRIPTS / "m8_train.py"), "--config", str(Path(d, "c.json"))])
            self.assertEqual(r.returncode, 2)
            self.assertIn("REFUSED config", r.stdout)


class AtomicSaves(Base):
    """(d) a save killed before its rename leaves the previous checkpoint usable and the run resumable."""

    def test_killed_save_leaves_previous_checkpoint(self):
        c, p = self.cfg("d_kill")
        r1 = self.driver(p, "T._SAVE_FAULT = lambda step, tmp: os._exit(9) if step == 4 else None\nT.train(cfg, allow_sparse_saves=True)")
        self.assertEqual(r1.returncode, 9, r1.stdout[-800:] + r1.stderr[-800:])
        ck = Path(c["run_dir"]) / "ckpt"
        names = sorted(d.name for d in ck.iterdir())
        self.assertIn("step_2", names)
        self.assertNotIn("step_4", names)
        self.assertTrue(any(n.startswith(".tmp_step_4") for n in names), names)
        self.assertIsNotNone(T.valid_checkpoint(ck / "step_2"))
        self.assertFalse((Path(c["run_dir"]) / "train.done").exists())
        # a damaged newest checkpoint (renamed but corrupt) is skipped as well
        r2 = self.cli(p)
        self.assertEqual(r2.returncode, 0, r2.stdout[-1500:] + r2.stderr[-1500:])
        self.assertIn("resumed from step_2: step 2", r2.stdout)
        self.assertFalse(any(d.name.startswith(".tmp_") for d in ck.iterdir()))
        c2, p2 = self.cfg("d_straight")
        self.assertEqual(self.cli(p2).returncode, 0)
        d, _, _ = self.maxdiff(str(Path(c["run_dir"]) / "adapter" / "adapters.safetensors"),
                               str(Path(c2["run_dir"]) / "adapter" / "adapters.safetensors"))
        self.assertLess(d, 1e-6)

    def test_corrupt_newest_checkpoint_falls_back(self):
        c, p = self.cfg("d_corrupt", steps=4)
        r1 = self.driver(p, "T.train(cfg, allow_sparse_saves=True, on_step=lambda s: os._exit(3) if s == 3 else None)")
        self.assertEqual(r1.returncode, 3)
        ck = Path(c["run_dir"]) / "ckpt"
        self.assertEqual([d.name for d in ck.iterdir()], ["step_2"])
        # fake a newer one whose weights file does not match its recorded hash
        import shutil
        shutil.copytree(ck / "step_2", ck / "step_3")
        (ck / "step_3" / "weights.safetensors").write_bytes(b"broken")
        self.assertIsNone(T.valid_checkpoint(ck / "step_3"))
        self.assertEqual(T.find_resume(c["run_dir"])[0].name, "step_2")
        r2 = self.cli(p)
        self.assertEqual(r2.returncode, 0, r2.stdout[-1500:] + r2.stderr[-1500:])
        self.assertIn("resumed from step_2", r2.stdout)

    def test_resume_with_a_changed_config_is_refused(self):
        c, p = self.cfg("d_cfg")
        r1 = self.driver(p, "T.train(cfg, allow_sparse_saves=True, on_step=lambda s: os.kill(os.getpid(), signal.SIGTERM) if s == 2 else None)")
        self.assertEqual(r1.returncode, 0)
        _, p2 = self.cfg("d_cfg", seed=8)
        r2 = self.cli(p2)
        self.assertEqual(r2.returncode, 2)
        self.assertIn("cannot resume", r2.stdout)


class Output(Base):
    """The final adapter is in mlx_lm's layout: load_adapters applies it, and the config carries what a continuation must repeat."""

    def test_dora_with_grad_checkpoint_and_load_adapters_round_trip(self):
        c, p = self.cfg("e_dora", method="dora", grad_checkpoint=True, steps=2)
        r = self.cli(p)
        self.assertEqual(r.returncode, 0, r.stdout[-1500:] + r.stderr[-1500:])
        out = Path(c["run_dir"]) / "adapter"
        ac = json.loads((out / "adapter_config.json").read_text())
        self.assertEqual(ac["fine_tune_type"], "dora")
        self.assertEqual(ac["num_layers"], -1)
        self.assertEqual(ac["lora_parameters"], c["lora_parameters"])
        body = textwrap.dedent('''
            from mlx_lm import load
            from mlx_lm.tuner.utils import load_adapters
            from mlx.utils import tree_flatten
            m, _ = load(cfg["model"])
            m = load_adapters(m, {out!r})
            have = {{k: v for k, v in tree_flatten(m.parameters())}}
            saved = mx.load({out!r} + "/adapters.safetensors")
            assert saved and all(k in have and mx.array_equal(have[k], v).item() for k, v in saved.items())
            assert any(k.endswith("lora_b") and mx.abs(v).max().item() > 0 for k, v in saved.items())
            print("ROUNDTRIP OK", len(saved))
        ''').format(out=str(out))
        r = self.driver(p, body)
        self.assertEqual(r.returncode, 0, r.stderr[-2500:])
        self.assertIn("ROUNDTRIP OK", r.stdout)


SCHEDULE = {"name": "cosine_decay", "arguments": [1e-2, 4, 1e-3], "warmup": 1, "warmup_init": 3e-3}   # over the FULL 4 steps


def exact(line):
    f = line.split()
    return (f[1], f[3], f[5], f[7], f[-1])        # step, loss as printed, tokens, trained tokens, rows


class RequiredKeys(unittest.TestCase):
    """B122 F23: no trainer defaults; stop_after_steps bounds. Pure Python, no mlx."""
    BASE = Refusals.BASE

    def refused(self, **over):
        c = {k: v for k, v in {**self.BASE, **over}.items() if v != "DEL"}
        with self.assertRaises(T.ConfigError) as cm:
            T.load_config(c)
        return str(cm.exception)

    def test_each_required_key_is_refused_when_missing_and_named(self):
        for k in ("batch_size", "grad_accumulation_steps", "grad_checkpoint", "lr_schedule", "seed", "max_seq_length",
                  "learning_rate", "steps", "save_every_steps"):
            self.assertIn(k, self.refused(**{k: "DEL"}), k)
        self.assertIn("grad_checkpoint", self.refused(grad_checkpoint=None))
        self.assertIn("batch_size", self.refused(batch_size=None))

    def test_lr_schedule_must_be_written_but_null_means_constant(self):
        self.assertIsNone(T.load_config(dict(self.BASE))["lr_schedule"])
        self.assertEqual(T.load_config({**self.BASE, "lr_schedule": SCHEDULE})["lr_schedule"], SCHEDULE)
        self.assertIn("lr_schedule", self.refused(lr_schedule=0.1))

    def test_stop_after_steps_bounds(self):
        c = {**self.BASE, "steps": 4}
        self.assertEqual(T.load_config({**c, "stop_after_steps": 2})["stop_after_steps"], 2)
        self.assertIsNone(T.load_config(c)["stop_after_steps"])
        for bad in (0, 4, 5, 1.5, True, "2"):
            self.assertIn("stop_after_steps", self.refused(steps=4, stop_after_steps=bad), bad)

    def test_stop_after_steps_and_save_every_steps_are_outside_the_hash(self):
        h = T.config_sha(T.load_config({**self.BASE, "steps": 4}))
        self.assertEqual(h, T.config_sha(T.load_config({**self.BASE, "steps": 4, "stop_after_steps": 2, "save_every_steps": 3})))
        self.assertNotEqual(h, T.config_sha(T.load_config({**self.BASE, "steps": 5})))


class RowsAndSaves(Base):
    """B122 F1 (m8_train side), F3 (save_every_steps), F4 (no second epoch), printed config."""

    def test_rows_marked_dropped_by_d1_or_the_teacher_are_refused(self):
        rows = make_rows(8)
        rows[2]["d1"] = {"keep": False}
        rows[5]["kept"] = False
        rows[6]["kept"] = "pending_read"
        rows[7]["d1"] = {"keep": True}
        data = self.root / "f1_rows.jsonl"
        data.write_text("".join(json.dumps(r) + "\n" for r in rows))
        _, p = self.cfg("f1", data=str(data))
        r = self.cli(p, "--rows-only")
        self.assertEqual(r.returncode, 2, r.stdout + r.stderr[-800:])
        self.assertIn("row2", r.stdout)
        self.assertIn("row5", r.stdout)
        self.assertNotIn("row6", r.stdout)
        self.assertNotIn("row7", r.stdout)
        data.write_text("".join(json.dumps(r) + "\n" for r in make_rows(8)[:6] + rows[6:]))     # only kept / d1-kept rows
        self.assertEqual(self.cli(p, "--rows-only").returncode, 0)

    def test_b175_sft_refuses_every_row_whose_d1_keep_is_not_true(self):
        for tag, bad in (("none", None), ("pending", {"keep": "pending_read"}), ("missing_key", {}), ("string", {"keep": "true"}),
                         ("one", {"keep": 1}), ("null", {"keep": None})):
            rows = make_rows(8)
            if bad is None:
                del rows[3]["d1"]
            else:
                rows[3]["d1"] = bad
            data = self.root / f"b175_{tag}.jsonl"
            data.write_text("".join(json.dumps(r) + "\n" for r in rows))
            _, p = self.cfg(f"b175_{tag}", data=str(data))
            r = self.cli(p, "--rows-only")
            self.assertEqual(r.returncode, 2, tag + r.stdout + r.stderr[-800:])
            self.assertIn("row3", r.stdout, tag)
            self.assertIn("d1.keep true", r.stdout, tag)
        _, p = self.cfg("b175_ok")
        self.assertEqual(self.cli(p, "--rows-only").returncode, 0)

    def test_b175_build_optimizer_refuses_a_learning_rate_that_differs_from_the_schedule_start(self):
        body = ("try:\n    T.build_optimizer(cfg)\n    print('BUILT')\nexcept T.ConfigError as e:\n    print('REFUSED', e)\n")
        _, p = self.cfg("b175_lr_bad", learning_rate=1e-3, lr_schedule=SCHEDULE)       # SCHEDULE starts at 1e-2
        r = self.driver(p, body)
        self.assertEqual(r.returncode, 0, r.stderr[-800:])
        self.assertIn("REFUSED", r.stdout)
        self.assertIn("differs from the lr_schedule's starting value", r.stdout)
        _, p = self.cfg("b175_lr_ok", learning_rate=1e-2, lr_schedule=SCHEDULE)
        self.assertIn("BUILT", self.driver(p, body).stdout)
        _, p = self.cfg("b175_lr_const", learning_rate=1e-3, lr_schedule=None)        # no schedule: any rate
        self.assertIn("BUILT", self.driver(p, body).stdout)

    def test_sparse_saves_are_refused_unless_allowed(self):
        c, p = self.cfg("f3_sparse", save_every_steps=2, steps=2)
        r = self.cli(p, sparse=False)
        self.assertEqual(r.returncode, 2, r.stdout + r.stderr[-800:])
        self.assertIn("save_every_steps is 2", r.stdout)
        self.assertIn("--allow-sparse-saves", r.stdout)
        self.assertFalse(Path(c["run_dir"]).exists())
        r = self.cli(p, sparse=True)
        self.assertEqual(r.returncode, 0, r.stdout[-1500:] + r.stderr[-1500:])
        c1, p1 = self.cfg("f3_one", save_every_steps=1, steps=2)
        self.assertEqual(self.cli(p1, sparse=False).returncode, 0)

    def test_more_rows_needed_than_exist_is_refused_with_both_numbers(self):
        c, p = self.cfg("f4", steps=5, save_every_steps=1)          # 5 x 2 x 1 = 10 rows needed, 8 exist
        r = self.cli(p, sparse=False)
        self.assertEqual(r.returncode, 2, r.stdout + r.stderr[-800:])
        self.assertIn("= 10 rows", r.stdout)
        self.assertIn("has 8 rows", r.stdout)
        self.assertFalse((Path(c["run_dir"]) / "ckpt").exists())
        c, p = self.cfg("f4_ok", steps=4, save_every_steps=1)       # exactly 8
        self.assertEqual(self.cli(p, sparse=False).returncode, 0)

    def test_resolved_config_is_printed_and_written_to_train_done(self):
        c, p = self.cfg("f23_print", steps=2, save_every_steps=1, lr_schedule=SCHEDULE)
        r = self.cli(p, sparse=False)
        self.assertEqual(r.returncode, 0, r.stdout[-1500:] + r.stderr[-1500:])
        first = [l for l in r.stdout.splitlines() if l.startswith("resolved config: ")]
        self.assertEqual(len(first), 1)
        shown = json.loads(first[0][len("resolved config: "):])
        for k in T.REQUIRED:
            self.assertIn(k, shown)
        self.assertEqual(shown["lr_schedule"], SCHEDULE)
        self.assertIsNone(shown["stop_after_steps"])
        done = json.loads((Path(c["run_dir"]) / "train.done").read_text())
        self.assertEqual(done["config"]["lr_schedule"], SCHEDULE)
        self.assertEqual(done["config"]["grad_accumulation_steps"], 2)


class StopAfterSteps(Base):
    """B122 F2 (P-41): run on the full schedule, stop after N with a checkpoint, resume the same config to the full steps."""

    def check_equal_to_straight(self, kind, method, tag):
        cs, p0 = self.cfg(f"{tag}_straight", kind, method, save_every_steps=1, lr_schedule=SCHEDULE, steps=4)
        rs = self.cli(p0, sparse=False)
        self.assertEqual(rs.returncode, 0, rs.stdout[-1500:] + rs.stderr[-1500:])
        straight = step_lines(rs.stdout)
        self.assertEqual(len(straight), 4)
        run_s = Path(cs["run_dir"])

        c1, p1 = self.cfg(f"{tag}_arm", kind, method, save_every_steps=1, lr_schedule=SCHEDULE, steps=4, stop_after_steps=2)
        r1 = self.cli(p1, sparse=False)
        self.assertEqual(r1.returncode, 0, r1.stdout[-1500:] + r1.stderr[-1500:])
        run_a = Path(c1["run_dir"])
        self.assertEqual(len(step_lines(r1.stdout)), 2)
        self.assertIn("stopped after step 2 of 4", r1.stdout)
        self.assertFalse((run_a / "train.done").exists())
        self.assertFalse((run_a / "adapter").exists())
        self.assertTrue((run_a / "stop_after.done").exists())
        self.assertTrue((run_a / "adapter_step_2" / "adapters.safetensors").exists())
        self.assertTrue((run_a / "adapter_step_2" / "adapter_config.json").exists())
        self.assertIsNotNone(T.valid_checkpoint(run_a / "ckpt" / "step_2"))
        sa = json.loads((run_a / "stop_after.done").read_text())
        self.assertEqual((sa["stop_after_steps"], sa["steps"]), (2, 4))
        self.assertEqual(sa["weights_sha256"], T.sha256_file(run_a / "adapter_step_2" / "adapters.safetensors"))
        # the same stop config again does nothing more
        r1b = self.cli(p1, sparse=False)
        self.assertEqual(r1b.returncode, 0)
        self.assertEqual(step_lines(r1b.stdout), [])
        # the winner: the same config without stop_after_steps, same run_dir, to the full steps
        c2, p2 = self.cfg(f"{tag}_arm", kind, method, save_every_steps=1, lr_schedule=SCHEDULE, steps=4)
        r2 = self.cli(p2, sparse=False)
        self.assertEqual(r2.returncode, 0, r2.stdout[-1500:] + r2.stderr[-1500:])
        self.assertIn("resumed from step_2: step 2", r2.stdout)
        resumed = step_lines(r1.stdout) + step_lines(r2.stdout)
        self.assertEqual([exact(l) for l in resumed], [exact(l) for l in straight], "step, loss as printed, tokens, data order")
        ds = json.loads((run_s / "train.done").read_text())
        dr = json.loads((run_a / "train.done").read_text())
        self.assertEqual(dr["weights_sha256"], ds["weights_sha256"], "final weights bit-identical")
        self.assertEqual(T.sha256_file(run_a / "adapter" / "adapters.safetensors"), T.sha256_file(run_s / "adapter" / "adapters.safetensors"))
        ms, mr = T.valid_checkpoint(run_s / "ckpt" / "step_4"), T.valid_checkpoint(run_a / "ckpt" / "step_4")
        self.assertEqual(mr["files"]["weights.safetensors"], ms["files"]["weights.safetensors"], "step-4 weights bit-identical")
        # the optimiser file's bytes depend on the order of its tensors, which a resume reorders; its tensors are compared instead
        d_opt, n_opt, _ = self.maxdiff(str(run_a / "ckpt" / "step_4" / "optimizer.safetensors"), str(run_s / "ckpt" / "step_4" / "optimizer.safetensors"))
        self.assertEqual(d_opt, 0.0, f"optimiser state differs over {n_opt} tensors")
        for k in ("config_sha", "data_sha", "order_sha", "seed", "rows_consumed", "row_ids_last_step"):
            self.assertEqual(mr[k], ms[k], k)
        for k in ("tokens", "trained_tokens", "config_sha", "order_sha", "steps"):
            self.assertEqual(dr[k], ds[k], k)
        self.assertEqual(dr["sessions"], 2)
        return sa

    def test_lora_stop_after_and_resume_equal_an_uninterrupted_run(self):
        self.check_equal_to_straight("gemma4_text", "lora", "g_lora")

    def test_full_top1_adafactor_stop_after_and_resume_equal_an_uninterrupted_run(self):
        self.check_equal_to_straight("gemma4", "full", "g_full")

    def test_stop_after_with_a_checkpoint_beyond_it_is_refused(self):
        c, p = self.cfg("g_beyond", save_every_steps=1, steps=4)
        self.assertEqual(self.cli(p, sparse=False).returncode, 0)
        (Path(c["run_dir"]) / "train.done").unlink()
        _, p2 = self.cfg("g_beyond", save_every_steps=1, steps=4, stop_after_steps=2)
        r = self.cli(p2, sparse=False)
        self.assertEqual(r.returncode, 2)
        self.assertIn("newest checkpoint is step 4", r.stdout)


class SigtermSafePoint(Base):
    """B122 F3: SIGTERM inside an optimiser step stops at the end of the microbatch, saves nothing partial, exits 143."""

    def term_body(self, cfgpath, step, micro, allow=False):
        return (f"T._ON_MICROBATCH = lambda s, a: os.kill(os.getpid(), signal.SIGTERM) if (s, a) == ({step}, {micro}) else None\n"
                f"sys.exit(T.main(['--config', {cfgpath!r}, '--device', 'cpu'" + (", '--allow-sparse-saves'" if allow else "") + "]))")

    def straight(self, tag):
        c, p = self.cfg(f"{tag}_straight", save_every_steps=1, steps=4, lr_schedule=SCHEDULE)
        r = self.cli(p, sparse=False)
        self.assertEqual(r.returncode, 0, r.stdout[-1500:] + r.stderr[-1500:])
        return c, r

    def test_sigterm_in_the_middle_of_a_step_exits_143_and_the_resume_equals_a_straight_run(self):
        cs, rs = self.straight("h1")
        c, p = self.cfg("h1_term", save_every_steps=1, steps=4, lr_schedule=SCHEDULE)
        r1 = self.driver(p, self.term_body(p, 3, 0))
        self.assertEqual(r1.returncode, 143, r1.stdout[-1500:] + r1.stderr[-1500:])
        self.assertIn("exit 143 (stopped)", r1.stdout)
        self.assertIn("dropped the partial step 3", r1.stdout)
        self.assertEqual(len(step_lines(r1.stdout)), 2)               # step 3 never completed, so it is not logged
        run = Path(c["run_dir"])
        self.assertEqual(sorted(d.name for d in (run / "ckpt").iterdir()), ["step_1", "step_2"])
        self.assertFalse((run / "train.done").exists())
        r2 = self.cli(p, sparse=False)
        self.assertEqual(r2.returncode, 0, r2.stdout[-1500:] + r2.stderr[-1500:])
        self.assertIn("resumed from step_2: step 2", r2.stdout)
        self.assertEqual([exact(l) for l in step_lines(r1.stdout) + step_lines(r2.stdout)], [exact(l) for l in step_lines(rs.stdout)])
        self.assertEqual(json.loads((run / "train.done").read_text())["weights_sha256"],
                         json.loads((Path(cs["run_dir"]) / "train.done").read_text())["weights_sha256"])

    def test_sigterm_with_the_last_step_already_saved_exits_at_once(self):
        # SIGTERM at the first microbatch of step 2: step 1 is saved (save_every_steps 1), so nothing is written and the exit is 143
        c, p = self.cfg("h2_term", save_every_steps=1, steps=4)
        r1 = self.driver(p, self.term_body(p, 2, 0))
        self.assertEqual(r1.returncode, 143, r1.stdout[-1500:] + r1.stderr[-1500:])
        self.assertNotIn("checkpoint saved: step_1\ncheckpoint saved", r1.stdout)
        self.assertEqual(sorted(d.name for d in (Path(c["run_dir"]) / "ckpt").iterdir()), ["step_1"])

    def test_sigterm_in_step_one_leaves_no_checkpoint_and_the_rerun_starts_over(self):
        c, p = self.cfg("h3_term", save_every_steps=1, steps=4)
        r1 = self.driver(p, self.term_body(p, 1, 0))
        self.assertEqual(r1.returncode, 143, r1.stdout[-1500:] + r1.stderr[-1500:])
        self.assertFalse((Path(c["run_dir"]) / "ckpt").exists())
        self.assertEqual(self.cli(p, sparse=False).returncode, 0)

    def test_sparse_saves_save_the_last_completed_step_on_a_mid_step_sigterm(self):
        c, p = self.cfg("h4_term", save_every_steps=3, steps=4)
        r1 = self.driver(p, self.term_body(p, 3, 0, allow=True))
        self.assertEqual(r1.returncode, 143, r1.stdout[-1500:] + r1.stderr[-1500:])
        self.assertEqual(sorted(d.name for d in (Path(c["run_dir"]) / "ckpt").iterdir()), ["step_2"])
        self.assertIn("checkpoint saved: step_2", r1.stdout)


KEEP_LAST = textwrap.dedent('''
    import sys, tempfile
    from pathlib import Path
    sys.path.insert(0, sys.argv[1])
    import mlx.core as mx
    import mlx.nn as nn
    import mlx.optimizers as optim
    mx.set_default_device(mx.cpu)
    import m8_train as T
    m = nn.Linear(4, 4)
    o = optim.Adam(learning_rate=1e-3)
    o.init(m.trainable_parameters())
    state = lambda d: [(s, T.valid_checkpoint(p) is not None) for s, p in T.list_checkpoints(Path(d) / "ckpt")]
    with tempfile.TemporaryDirectory() as d:
        # the normal case: keep_last 2 keeps the newest two
        for st in (2, 4, 6):
            T.save_checkpoint(d, st, m, o, {"totals": {}}, 2)
        print("NORMAL", state(d))
    with tempfile.TemporaryDirectory() as d:
        for st in (4, 6, 8):
            T.save_checkpoint(d, st, m, o, {"totals": {}}, 2)
        for st in (6, 8):                                    # both newer ones corrupt
            (Path(d) / "ckpt" / f"step_{st}" / "weights.safetensors").write_bytes(b"corrupt")
        T.save_checkpoint(d, 5, m, o, {"totals": {}}, 2)     # a run resumed below them saves step 5
        print("AFTER", state(d))
        print("RESUME", T.find_resume(d)[0].name)
    with tempfile.TemporaryDirectory() as d:
        for st in (4, 6):
            T.save_checkpoint(d, st, m, o, {"totals": {}}, 2)
        for st in (4, 6):
            (Path(d) / "ckpt" / f"step_{st}" / "weights.safetensors").write_bytes(b"corrupt")
        try:
            T.find_resume(d)
            print("NOREFUSE")
        except T.ConfigError as e:
            print("REFUSED", e)
        print("STILL", [s for s, _ in T.list_checkpoints(Path(d) / "ckpt")])
    with tempfile.TemporaryDirectory() as d:
        print("EMPTY", T.find_resume(d))
''')


@unittest.skipUnless(HAVE, "needs work/m8/venv and the RE tokenizer files")
class B124aHardening(unittest.TestCase):
    def test_f16_keep_last_prunes_only_below_the_current_step_and_never_starts_fresh_by_accident(self):
        with tempfile.TemporaryDirectory() as d:
            f = Path(d) / "kl.py"
            f.write_text(KEEP_LAST)
            r = py([str(f), str(SCRIPTS)])
        self.assertEqual(r.returncode, 0, r.stdout[-800:] + r.stderr[-1500:])
        out = {l.split(" ", 1)[0]: l.split(" ", 1)[1] for l in r.stdout.splitlines() if l[:1].isupper()}
        self.assertEqual(out["NORMAL"], "[(4, True), (6, True)]")
        self.assertEqual(out["AFTER"], "[(5, True)]")        # was [(6, False), (8, False)]: step_5 deleted itself
        self.assertEqual(out["RESUME"], "step_5")
        self.assertIn("none is valid", out["REFUSED"])
        self.assertEqual(out["STILL"], "[4, 6]")                       # nothing deleted on the refusal
        self.assertEqual(out["EMPTY"], "(None, None)")

    def test_f17_rows_only_counts_the_answers_over_2048_tokens_and_drops_nothing(self):
        rows = make_rows(6)
        rows[2]["messages"][2]["content"] = "check the broker listeners and the quorum. " * 400
        rows[4]["messages"][2]["content"] = "short enough. " * 20
        with tempfile.TemporaryDirectory() as d:
            d = Path(d)
            data = d / "rows.jsonl"
            data.write_text("".join(json.dumps(r) + "\n" for r in rows))
            cfg = {**Refusals.BASE, "model": str(TOKDIR), "data": str(data), "run_dir": str(d / "run"), "max_seq_length": 8192}
            (d / "c.json").write_text(json.dumps(cfg))
            r = py([str(SCRIPTS / "m8_train.py"), "--config", str(d / "c.json"), "--device", "cpu", "--rows-only"])
            self.assertEqual(r.returncode, 0, r.stdout + r.stderr[-800:])
            self.assertIn("rows ok: 6 rows", r.stdout)
            self.assertIn("answers over 2048 tokens (RE's serving limit): 1 of 6 rows: row2 (", r.stdout)
            self.assertIn("none dropped", r.stdout)
            self.assertEqual(len(data.read_text().splitlines()), 6)
        self.assertEqual(T.SERVING_ANSWER_TOKENS, 2048)


if __name__ == "__main__":
    unittest.main()
