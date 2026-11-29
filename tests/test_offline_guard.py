"""B53 item 1: the runtime's offline guard (kafka_sre_rag/offline.py). Offline; subprocesses run only imports and the guard."""
import io
import os
import subprocess
import sys
import textwrap
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from kafka_sre_rag import offline  # noqa: E402

HEAVY = ("huggingface_hub", "transformers", "sentence_transformers")


def clean_env(**extra):
    env = {k: v for k, v in os.environ.items() if k not in offline.VARIABLES}
    env.update(extra)
    return env


def run_py(code, **extra):
    return subprocess.run([sys.executable, "-c", textwrap.dedent(code)], cwd=ROOT, env=clean_env(**extra),
                          capture_output=True, text=True, timeout=120)


class Apply(unittest.TestCase):
    def test_unset_and_empty_are_set_to_one(self):
        env = {"HF_HUB_OFFLINE": ""}
        err = io.StringIO()
        self.assertEqual(offline.apply(env, err), [])
        self.assertEqual(env, {"HF_HUB_OFFLINE": "1", "TRANSFORMERS_OFFLINE": "1"})
        self.assertEqual(err.getvalue(), "")

    def test_one_is_kept_without_a_warning(self):
        env = {"HF_HUB_OFFLINE": "1", "TRANSFORMERS_OFFLINE": "true"}
        err = io.StringIO()
        offline.apply(env, err)
        self.assertEqual(env, {"HF_HUB_OFFLINE": "1", "TRANSFORMERS_OFFLINE": "true"})
        self.assertEqual(err.getvalue(), "")

    def test_an_explicit_zero_is_respected_with_one_warning_line(self):
        for value in ("0", "false", "No", "off"):
            env, err = {"HF_HUB_OFFLINE": value}, io.StringIO()
            self.assertEqual(offline.apply(env, err), ["HF_HUB_OFFLINE"])
            self.assertEqual(env["HF_HUB_OFFLINE"], value)        # kept as the caller set it
            self.assertEqual(env["TRANSFORMERS_OFFLINE"], "1")    # the other one is still set
            lines = err.getvalue().splitlines()
            self.assertEqual(len(lines), 1)
            self.assertTrue(lines[0].startswith("warning: HF_HUB_OFFLINE=%s is set" % value), lines[0])

    def test_two_explicit_zeros_still_give_one_line(self):
        env, err = {"HF_HUB_OFFLINE": "0", "TRANSFORMERS_OFFLINE": "0"}, io.StringIO()
        self.assertEqual(offline.apply(env, err), ["HF_HUB_OFFLINE", "TRANSFORMERS_OFFLINE"])
        self.assertEqual(len(err.getvalue().splitlines()), 1)


class BeforeTheFirstImport(unittest.TestCase):
    """The variables must be set before huggingface_hub, transformers or sentence-transformers is imported: huggingface_hub
    reads them once, at import."""

    PROBE = """
        import os, sys
        import kafka_sre_rag.__main__ as m
        assert not [n for n in %r if n in sys.modules], "a heavy module was imported with the runtime's own imports"
        assert "HF_HUB_OFFLINE" not in os.environ and "TRANSFORMERS_OFFLINE" not in os.environ
        seen = {}
        def stop(a, cfg, **kw):
            seen["env"] = (os.environ.get("HF_HUB_OFFLINE"), os.environ.get("TRANSFORMERS_OFFLINE"))
            seen["heavy"] = [n for n in %r if n in sys.modules]
            raise m.assets.AssetError("stop here")
        m.assets.check_runtime = stop
        rc = m.main(%%r)
        print("RESULT", rc, seen["env"], seen["heavy"])
    """ % (HEAVY, HEAVY)

    def test_ask_chat_and_serve_set_both_before_anything_is_loaded(self):
        for argv in (["ask", "--dry-run", "q"], ["chat", "--dry-run"], ["serve", "--dry-run"]):
            p = run_py(self.PROBE % (argv,))
            self.assertEqual(p.returncode, 0, p.stderr)
            self.assertIn("RESULT 2 ('1', '1') []", p.stdout, argv)

    def test_an_explicit_zero_is_kept_and_warned_about_in_a_real_start(self):
        p = run_py("""
            import os, sys
            import kafka_sre_rag.__main__ as m
            def stop(a, cfg, **kw):
                print("ENV", os.environ.get("HF_HUB_OFFLINE"), os.environ.get("TRANSFORMERS_OFFLINE"))
                raise m.assets.AssetError("stop here")
            m.assets.check_runtime = stop
            print("RC", m.main(["ask", "--dry-run", "q"]))
        """, HF_HUB_OFFLINE="0")
        self.assertEqual(p.returncode, 0, p.stderr)
        self.assertIn("ENV 0 1", p.stdout)
        self.assertIn("warning: HF_HUB_OFFLINE=0 is set", p.stderr)

    def test_verify_does_not_apply_the_guard(self):
        p = run_py("""
            import os
            import kafka_sre_rag.__main__ as m
            m.config.verify = lambda *a, **k: {"index": {"match": True, "sha256": "x"}, "prompts": {},
                                               "reranker": {"revision": "r", "cached": None, "match": None}}
            m.main(["verify"])
            print("ENV", os.environ.get("HF_HUB_OFFLINE"), os.environ.get("TRANSFORMERS_OFFLINE"))
        """)
        self.assertEqual(p.returncode, 0, p.stderr)
        self.assertIn("ENV None None", p.stdout)

    def test_scripts_that_import_the_package_are_not_affected(self):
        """The installer and the scripts import the package (and catalogue) and download with it: no guard on import."""
        p = run_py("""
            import os, sys
            import kafka_sre_rag, kafka_sre_rag.catalogue, kafka_sre_rag.assets, kafka_sre_rag.offline
            import installer.core
            print("ENV", os.environ.get("HF_HUB_OFFLINE"), os.environ.get("TRANSFORMERS_OFFLINE"))
        """)
        self.assertEqual(p.returncode, 0, p.stderr)
        self.assertIn("ENV None None", p.stdout)


if __name__ == "__main__":
    unittest.main()
