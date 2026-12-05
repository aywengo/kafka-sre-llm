"""F1: a `~/...` --model (from scripts.m8_line_i_lib.rel) is expanded where it is consumed (m8_gen, m8_latency).
Offline, CPU only: the loaders are replaced by stubs, HOME is a temp dir holding a fake model folder.
Run:  .venv/bin/python -m unittest tests.test_m8_path_expand -v
"""
import json
import os
import sys
import tempfile
import types
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
import m8_gen as G  # noqa: E402
import m8_latency as L  # noqa: E402


class Stop(Exception):
    pass


class ExpandTilde(unittest.TestCase):
    def setUp(self):
        self.td = tempfile.TemporaryDirectory()
        self.home = Path(self.td.name).resolve()
        (self.home / ".omlx" / "models" / "fake").mkdir(parents=True)
        (self.home / ".omlx" / "models" / "fake" / "config.json").write_text("{}")
        inp = self.home / "q.jsonl"
        inp.write_text(json.dumps({"id": "q0", "question": "what is isr?"}) + "\n")
        self.inp = inp
        env = mock.patch.dict(os.environ, {"HOME": str(self.home)})
        env.start()
        self.addCleanup(env.stop)
        self.addCleanup(self.td.cleanup)
        self.want = str(self.home / ".omlx" / "models" / "fake")

    def test_gen_parse_args_expands_every_path_argument(self):
        a = G.parse_args(["answer", "--model", "~/.omlx/models/fake", "--adapter", "~/ad", "--base-tokenizer", "~/bt",
                          "--input", "~/in.jsonl", "--out", "~/out.jsonl"])
        self.assertEqual(a.model, self.want)
        self.assertEqual((a.adapter, a.base_tokenizer, a.input, a.out),
                         (str(self.home / "ad"), str(self.home / "bt"), str(self.home / "in.jsonl"), str(self.home / "out.jsonl")))
        a = G.parse_args(["answer", "--model", "relative/dir", "--input", "x", "--out", "y"])
        self.assertEqual((a.model, a.adapter), ("relative/dir", None))

    def test_gen_main_hands_a_real_path_to_from_pretrained_and_to_mlx_load(self):
        seen = []
        tf = types.ModuleType("transformers")

        class Tok:
            @staticmethod
            def from_pretrained(p):
                seen.append(("tok", p))
                return object()
        tf.AutoTokenizer = Tok
        mx = types.ModuleType("mlx.core")
        mlx = types.ModuleType("mlx")
        mlx.core = mx
        ml = types.ModuleType("mlx_lm")

        def load(p, adapter_path=None):
            seen.append(("load", p))
            raise Stop()
        ml.load = load
        mx.set_default_device = lambda d: None
        mx.cpu = mx.gpu = None
        out = self.home / "o.jsonl"
        with mock.patch.dict(sys.modules, {"transformers": tf, "mlx": mlx, "mlx.core": mx, "mlx_lm": ml}), \
                mock.patch.object(G, "check_template", lambda *a: None), \
                mock.patch.object(G, "check_settings", lambda *a: None):
            with self.assertRaises(Stop):
                G.main(["terms", "--model", "~/.omlx/models/fake", "--base-tokenizer", str(self.home), "--input", str(self.inp),
                        "--out", str(out), "--device", "cpu"])
        self.assertEqual(seen[0], ("tok", self.want))
        self.assertIn(("load", self.want), seen)
        self.assertFalse(any(p.startswith("~") for _, p in seen))

    def test_latency_main_expands_model_before_cmd_run(self):
        got = []
        with mock.patch.object(L, "cmd_run", lambda a: got.append(a.model) or 0):
            rc = L.main(["run", "--build", "re", "--model", "~/.omlx/models/fake", "--prompts", "p.json", "--out", "o.json"])
        self.assertEqual((rc, got), (0, [self.want]))


if __name__ == "__main__":
    unittest.main()
