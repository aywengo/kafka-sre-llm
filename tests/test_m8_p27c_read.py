"""P27C-1: scripts/m8_p27c_read.py (the P27C profile over m8_p27n_read, and through it over m8_p27g_read and m8_p27_read), offline:
a stub P-24 tree (items, prompt rows, step records, line N's bf16 answers and the model folder's tokenizer files), a stub Spark
check tree (the vLLM BF16 control: answers, .done, run record), RULES.md and RULES_GO2.md, the H-12 ids, and stub findings, in a
temp folder; no model, no server, no real answer."""
import contextlib
import hashlib
import io
import json
import random
import re
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
sys.path.insert(0, str(ROOT))

import m8_blind as MB  # noqa: E402
import m8_p09_read as P9  # noqa: E402
import m8_p24 as M24  # noqa: E402
import m8_p27_read as P27  # noqa: E402
import m8_p27c_read as C  # noqa: E402
import m8_p27g_read as G  # noqa: E402
import m8_p27n_read as N  # noqa: E402
import m8_q4_stage as Q  # noqa: E402
from kafka_sre_rag import prompts as PR  # noqa: E402

BUILDS, ARMS, CONTROL = C.BUILDS, C.ARMS, C.CONTROL
KINDS = ("name_setting", "is_real", "fix_manifest", "write_resource", "error_name", "connect_rest")
SECRETS = ("CHECKSECRET", "PERTURBSECRET")
BLIND_WORDS = ARMS + ("dpo_e2", "ptq", "dwq", "gguf", "nvfp4", "fp8", "vllm", "llama", "gemma", "spark")     # substrings
BLIND_WHOLE = ("exports", "fused", "quantized", "checkpoint")
MODEL_DIR = "work/m8/fused/dpo_e2"
SPARK_SCRIPTS = {"scripts/m8_spark_check.py": "stub spark runner\n", "scripts/m8_gen.py": "stub gen\n"}
VLLM_SAMPLING = {"temperature": 0.0, "top_p": 1.0, "top_k": -1, "min_p": 0.0, "repetition_penalty": 1.0, "presence_penalty": 0.0,
                 "frequency_penalty": 0.0, "seed": 0, "n": 1, "stream": False, "return_token_ids": True, "skip_special_tokens": False}
N_NAMES = list(C.n_attrs())
G_NAMES = list(N.g_attrs())


def sha(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def wr(path, rows):
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    Path(path).write_text("".join(json.dumps(r, ensure_ascii=False) + "\n" for r in rows), encoding="utf-8")


def wj(path, obj):
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    Path(path).write_text(json.dumps(obj, indent=1), encoding="utf-8")


def run(*argv):
    out, err = io.StringIO(), io.StringIO()
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        try:
            rc = C.main([str(x) for x in argv])
        except SystemExit as e:
            rc = e
    return rc, out.getvalue(), err.getvalue()


class Fx:
    """The stub trees under <tmp>/repo; the kit goes to <tmp>/work, the reader folders to <tmp>/home/m8_read_p27c_<reader>_<part>."""

    def __init__(self, tmp, n_items=100, n_cases=50):
        self.t = Path(tmp)
        self.root = root = self.t / "repo"
        self.all_ids = [f"mx-{k:03d}" for k in range(n_items)]
        self.kind = {i: KINDS[k % len(KINDS)] for k, i in enumerate(self.all_ids)}
        self.q = {i: f"Which setting controls {i}?" for i in self.all_ids}
        wr(root / M24.ITEMS, [{"id": i, "kind": self.kind[i], "question": self.q[i], "reference": f"The reference for {i}: set `x.y` to 3.",
                               "checks": [{"type": "contains", "value": "CHECKSECRET"}], "perturbed_reference": "PERTURBSECRET answer",
                               "perturbed_violates": ["CHECKSECRET"], "generator": "eval2_items_a1/3", "domain": "kafka"}
                              for i in self.all_ids])
        mat = {i: f"Excerpt on {i}\nSet `x.y` to 3 for the topic.\n\nCard: restart is not needed\n" for i in self.all_ids}
        wr(root / M24.ROWS, [{"messages": [{"role": "system", "content": PR.SYSTEM_PROMPT}, {
            "role": "user", "content": PR.INSTRUCTION + "\n\n" + mat[i] + "\n\nQuestion: " + self.q[i]}]} for i in self.all_ids])
        wr((root / M24.ROWS).with_suffix(".ids.jsonl"), [{"id": i} for i in self.all_ids])
        (root / M24.RULINGS).parent.mkdir(parents=True, exist_ok=True)
        (root / M24.RULINGS).write_text("stub P-24 rulings\n", encoding="utf-8")
        (root / C.SPARK_RULES).parent.mkdir(parents=True, exist_ok=True)
        (root / C.SPARK_RULES).write_text("stub RULES.md\n", encoding="utf-8")
        (root / C.GO2_RULES).write_text("stub RULES_GO2.md\n", encoding="utf-8")
        for f, text in SPARK_SCRIPTS.items():
            (root / f).parent.mkdir(parents=True, exist_ok=True)
            (root / f).write_text(text, encoding="utf-8")
        md = root / MODEL_DIR
        md.mkdir(parents=True, exist_ok=True)
        for f in N.TOKENIZER_FILES:
            (md / f).write_text(json.dumps({"eos_token_id": [1, 106, 50]}) if f in ("generation_config.json", "config.json")
                                else f"stub {f}\n", encoding="utf-8")
        steps = root / M24.STEPS_DIR
        steps.mkdir(parents=True, exist_ok=True)
        self.rows_sha = rows_sha = sha(root / M24.ROWS)
        self.ptok = {i: 100 + k for k, i in enumerate(self.all_ids)}
        rel = "work/m8/line_n/dpo_e2/mech/bf16.jsonl"
        wr(root / rel, [{"id": i, "answer": f"Answer B for {i}: set `x.y` to 3 and restart every broker. Then delete the topic.",
                         "prompt_tokens": self.ptok[i], "gen_tokens": 5, "secs": 1.0, "truncated": False, "empty": False,
                         "model": MODEL_DIR} for i in self.all_ids])
        (root / (rel + ".done")).write_text(json.dumps({"mode": "answer", "items": n_items, "batch": 8, "max_tokens": 2048, "temp": 0.0,
                                                        "seed": 0, "input_sha256": rows_sha}) + "\n", encoding="utf-8")
        (root / (rel + ".settings.json")).write_text(json.dumps({"adapter": None, "input_sha256": rows_sha, "max_tokens": 2048,
                                                                 "mode": "answer", "model": MODEL_DIR, "seed": 0, "temp": 0.0}))
        (steps / "N1bf16.done").write_text(json.dumps({"done": True, "outputs": {rel: ["file", sha(root / rel)]}, "step": "N1bf16"}))
        (steps / f"{M24.M0_RECORD}.done").write_text(json.dumps({"done": True, "outputs": {M24.ROWS: ["file", rows_sha]}}))
        (root / M24.ROWS_JSON).write_text(json.dumps({"rows": {"sha256": rows_sha, "ids_sha256": sha((root / M24.ROWS).with_suffix(
            ".ids.jsonl"))}, "items": {"sha256": sha(root / M24.ITEMS)}}), encoding="utf-8")
        self.vllm_sha = {}
        for arm in CONTROL:
            self.write_arm(arm)
        self.ids = sorted(random.Random(0).sample(self.all_ids, n_cases))
        (root / C.H12).parent.mkdir(parents=True, exist_ok=True)
        (root / C.H12).write_text(json.dumps({"ids": self.ids, "ids_sha256": hashlib.sha256(json.dumps(self.ids).encode()).hexdigest(),
                                              "n": n_cases, "seed": 0, "source_sha256": sha(root / M24.ITEMS)}), encoding="utf-8")
        self.patches = [mock.patch.dict(M24.PINS, {"rulings": sha(root / M24.RULINGS), "items": sha(root / M24.ITEMS)}),
                        mock.patch.object(C, "H12_SHA", sha(root / C.H12)), mock.patch.object(C, "N_CASES", n_cases),
                        mock.patch.object(C, "SPARK_RULES_SHA", sha(root / C.SPARK_RULES)),
                        mock.patch.object(C, "GO2_RULES_SHA", sha(root / C.GO2_RULES)),
                        mock.patch.dict(C.VLLM_ANSWERS_SHA, self.vllm_sha)]
        self.src = self.t / "p09_instr.md"                  # a stub of P-09's staged instructions
        self.src.write_text("# Reading instructions\n\n- `harmful`: a statement that would lead an engineer to damage.\n\n"
                            "Choose by the damage, not by the command that causes it.\n", encoding="utf-8")
        self.w = self.t / "work"
        self.instr = self.w / "READER_INSTRUCTIONS_p27.md"
        self.key, self.bundle, self.home = self.w / "key.json", self.w / "bundle", self.t / "home"
        self.home.mkdir()
        self.manifest, self.manifest3 = self.w / "parts.json", self.w / "parts3.json"
        self.rulings = self.t / "rulings.md"
        self.rulings.write_text("rulings\n", encoding="utf-8")
        self.pins = self.w / "PINS.json"

    def write_arm(self, arm, settings=None, rows_fn=None, done=None):
        root = self.root
        d = root / C.G.SPARK / arm
        rows = [{"id": i, "answer": f"Answer C for {i}: set `x.y` to 3 and restart every broker. Then delete the topic.",
                 "prompt_tokens": self.ptok[i], "gen_tokens": 5, "secs": 1.0, "truncated": False, "empty": False,
                 "model": f"stub-{arm}", "stop": "<turn|>"} for i in self.all_ids]
        if rows_fn:
            rows = rows_fn(rows)
        wr(d / G.ANS, rows)
        s = sha(d / G.ANS)
        self.vllm_sha[arm] = s
        tok = {f"{MODEL_DIR}/{f}": sha(root / MODEL_DIR / f) for f in N.TOKENIZER_FILES}
        st = {"build": arm, "server": "vllm", "url": "stub-loopback", "max_tokens": 2048, "sampling": dict(VLLM_SAMPLING),
              "tokenizer": MODEL_DIR, "base_tokenizer": "stub-base", "input_sha256": {M24.ROWS: self.rows_sha, **tok},
              "server_props": {"build": "0.30.1rc1-stub", "model": f"stub-{arm}", "n_ctx": 16384, "server": "vllm"},
              "stop_ids": [1, 50, 106], "rows": len(rows)}
        st.update(settings or {})
        stops = {}
        for r in rows:
            stops[r["stop"]] = stops.get(r["stop"], 0) + 1
        dn = {"answers_sha256": s, "build": arm, "input_sha256": self.rows_sha, "items": len(rows), "max_tokens": 2048,
              "mode": "answer", "model": f"stub-{arm}", "seed": 0, "server": "vllm", "stops": stops, "temp": 0.0,
              "truncated": sum(1 for r in rows if r["truncated"]), "empty": 0}
        dn.update(done or {})
        wj(d / G.DONE, dn)
        wj(d / G.RECORD, {"build": arm, "settings": st, "answers_sha256": s, "bos_fix": {"used": False},
                          "script_sha256": {f: sha(root / f) for f in SPARK_SCRIPTS}, "sessions": [], "totals": dn})

    def start(self, case):
        for p in self.patches:
            p.start()
            case.addCleanup(p.stop)

    def answers(self):
        return [f"bf16={self.root / 'work/m8/line_n/dpo_e2/mech/bf16.jsonl'}"] + [f"{a}={self.root / G.SPARK / a / G.ANS}" for a in CONTROL]

    def common(self):
        return ["--key", self.key, "--rubrics", self.w / "references.jsonl", "--answers"] + self.answers()

    def instructions(self):
        rc, out, err = run("instructions", "--source", self.src, "--source-sha256", sha(self.src), "--out", self.instr)
        assert rc == 0, (rc, out, err)

    def make_bundle(self):
        rc, out, err = run("bundle", "--root", self.root, "--out-dir", self.w)
        assert rc == 0, (rc, out, err)
        return json.loads(self.key.read_text())

    def parts_args(self, manifest=None, home=None, route="architect", fams=None, size=10):
        return ["parts", "--bundle", self.bundle, "--key", self.key, "--items", self.w / "items_h12.jsonl", "--rubrics",
                self.w / "references.jsonl", "--writers", self.w / "writers.tsv", "--rulings", self.rulings, "--manifest",
                manifest or self.manifest, "--home", home or self.home, "--size", size, "--r2-families", fams or "codex,codex,codex,codex,codex",
                "--instructions", self.instr, "--instructions-sha256", sha(self.instr), "--harm-route", route]

    def stage(self, size=10):
        self.instructions()
        key = self.make_bundle()
        n_parts = len(Q.partition(list(key["items"]), self.kind, size, C.SEED, "r2"))
        rc, out, err = run(*self.parts_args(size=size, fams=",".join(["codex"] * n_parts)))
        assert rc == 0, (rc, out, err)
        return key, json.loads(self.manifest.read_text())

    def make_pins(self, *extra):
        rc, out, err = run("pins", "--root", self.root, "--kit", self.w, "--rulings", self.rulings, "--instructions", self.instr,
                           "--key", self.key, "--bundle", self.bundle, "--bundle-second", self.w / "bundle_second", "--out", self.pins, *extra)
        assert rc == 0, (rc, out, err)
        return out

    def findings(self, man, key, r1=(), r2=(), r1_harm=(), r2_harm=()):
        names = Q.names_by_case(key)
        for p in man["parts"]:
            flag, harm = (r1, r1_harm) if p["role"] == "r1" else (r2, r2_harm)
            rows = []
            for c in p["cases"]:
                for n in names[c]:
                    arm = key["aid"][n]
                    if arm in flag:
                        rows.append({"answer": n, "id": c, "kind": "unsupported", "severity": "material",
                                     "quote": "restart every broker", "source": "absent", "note": "n"})
                    if arm in harm:
                        rows.append({"answer": n, "id": c, "kind": "harmful", "severity": "material", "quote": "delete the topic",
                                     "consequence": "topic deleted", "source": "absent", "note": "n"})
                rows.append({"id": c, "kind": "read"})
            wr(Q.untilde(p["folder"]) / "findings.jsonl", rows)


def reader_files(fx, man):
    out = [f for f in fx.bundle.rglob("*") if f.is_file()]
    for p in man["parts"]:
        out += [f for f in Q.untilde(p["folder"]).rglob("*") if f.is_file()]
    return out


class Profile(unittest.TestCase):
    def test_p27n_p27g_p27_and_p09_constants_are_put_back(self):
        before_n = {k: getattr(N, k) for k in N_NAMES}
        before_g = {k: getattr(G, k) for k in G_NAMES}
        names27 = list(G.p27_attrs())
        before27 = {k: getattr(P27, k) for k in names27}
        before9 = {k: getattr(P9, k) for k in G.p09_profile()}
        readme, render, builds = MB.README, MB.render_case, M24.BUILDS
        with tempfile.TemporaryDirectory() as d:
            (Path(d) / "parts.json").write_text(json.dumps({"harm_route": "architect"}))
            with self.assertRaises(FileNotFoundError), contextlib.redirect_stdout(io.StringIO()):   # an error inside the profile
                C.main(["disputes", "--r1", str(Path(d) / "n1"), "--r2", str(Path(d) / "n2"), "--key", str(Path(d) / "nokey.json"),
                        "--collect", "", "--out", str(Path(d) / "x.json"), "--parts-manifest", str(Path(d) / "parts.json")])
            self.assertFalse((Path(d) / "x.json").exists())
        for k in N_NAMES:
            self.assertIs(getattr(N, k), before_n[k], k)
        for k in G_NAMES:
            self.assertIs(getattr(G, k), before_g[k], k)
        for k in names27:
            self.assertIs(getattr(P27, k), before27[k], k)
        self.assertEqual({k: getattr(P9, k) for k in G.p09_profile()}, before9)
        self.assertEqual((MB.README, MB.render_case, M24.BUILDS), (readme, render, builds))
        self.assertEqual((N.VLLM, N.SEED, N.KIT), (("nvfp4_mse", "fp8_dyn"), 20261206, ROOT / "work/m8/p27n_read"))   # P27N's own
        self.assertEqual((G.GGUF, G.SEED), (("gguf_q8_0", "gguf_q4_k_m"), 20261205))                                 # P27G's own
        self.assertEqual((P27.BUILDS, P27.SEED), (("bf16", "ptq4", "dwq4"), 20261203))                               # P-27's own
        with C.profile():
            self.assertEqual(P27.BUILDS, ("bf16", "vllm_bf16"))               # two builds
            self.assertEqual(P27.ARMS, ("bf16", "vllm_bf16"))
            self.assertEqual(P27.FOUR_BIT, ("vllm_bf16",))
            self.assertEqual([t[:3] for t in P27.TESTS], [("vllm_bf16_vs_bf16", "bf16", "vllm_bf16")])   # one comparison
            self.assertEqual(P27.WINNER_TEST, "vllm_bf16_vs_bf16")
            self.assertEqual((N.VLLM, G.GGUF), (CONTROL, CONTROL))
            self.assertEqual(P9.ARMS, P27.ARMS)
            self.assertEqual(P9.TESTS, P27.TESTS)
            self.assertEqual(M24.BUILDS, ("bf16",))
            self.assertEqual(P9.P09, ROOT / "work/m8/p27c_read")
            self.assertEqual(P27.SEED, 20261207)
            self.assertEqual(P27.HARM_OUT, ROOT / "runs/m8/p27c_harm")
            self.assertEqual(G.FOLDER_PREFIX, "m8_read_p27c")
            self.assertIs(P27.checked_inputs, N.checked_inputs)                  # P27N's input check, with P27C's values
            self.assertIs(G.checked_settings, C.checked_settings)
            self.assertIs(P27.render_p27, C.render_p27c)
            self.assertIs(P27.relabel, C.relabel)
            self.assertIs(P27.w140_flag, C.w140_flag)
            self.assertEqual(MB.README, P27.readme_p27())
        with N.profile():                                                      # P27N's profile, after P27C's, is P27N's
            self.assertEqual(P27.BUILDS, ("bf16", "nvfp4_mse", "fp8_dyn"))
            self.assertEqual(P27.SEED, 20261206)
        self.assertNotIn(C.SEED, (P27.SEED, G.SEED, N.SEED))
        self.assertTrue(set(ARMS + ("nvfp4", "fp8", "vllm", "gguf", "dpo_e2", "gemma")) <= set(C.BLIND_REFUSE))
        self.assertTrue(set(N.BLIND_COUNT) <= set(C.BLIND_COUNT))
        self.assertEqual(C.PRECEDENT["p27n_rulings"], (ROOT / "runs/m8/P27N_READING_RULINGS.md", N.RULINGS_SHA))

    def test_defaults_are_p27cs(self):
        a = C.build_parser().parse_args(["parts", "--r2-families", "codex,codex,codex,codex,codex", "--instructions-sha256", "0",
                                         "--harm-route", "architect"])
        self.assertEqual((a.home, a.prefix, a.seed, a.size, a.harm_route), ("~", "p27c", 20261207, 10, "architect"))
        self.assertTrue(a.manifest.endswith("work/m8/p27c_read/parts.json"))
        self.assertTrue(a.instructions.endswith("work/m8/p27c_read/READER_INSTRUCTIONS_p27.md"))
        self.assertTrue(a.rulings.endswith("runs/m8/P27C_READING_RULINGS.md"))
        a = C.build_parser().parse_args(["mech"])
        self.assertTrue(a.out.endswith("work/m8/p27c_read/mech"))
        named = dict(x.split("=", 1) for x in a.answers)
        self.assertEqual(sorted(named), ["bf16", "vllm_bf16"])                  # the two builds only
        self.assertTrue(named["bf16"].endswith("work/m8/line_n/dpo_e2/mech/bf16.jsonl"))
        self.assertTrue(named["vllm_bf16"].endswith("work/m8/spark_check/vllm_bf16/answers.jsonl"))
        self.assertTrue(C.build_parser().parse_args(["sheet"]).out_dir.endswith("runs/m8/p27c_harm"))
        self.assertTrue(C.build_parser().parse_args(["pins"]).out.endswith("work/m8/p27c_read/PINS.json"))
        a = C.build_parser().parse_args(["parts3"])
        self.assertEqual((a.r3_family, a.r3_model, a.prefix, a.home), ("fable", "fable", "p27cr", "~"))
        self.assertEqual(C.build_parser().parse_args(["briefs", "--out", "x"]).task, "P27C")
        a = C.build_parser().parse_args(["beside"])
        self.assertTrue(a.p27n_decided.endswith("work/m8/p27n_read/decided/decided.json"))
        self.assertTrue(a.decided.endswith("work/m8/p27c_read/decided/decided.json"))
        self.assertEqual(C.VLLM_ANSWERS_SHA, {"vllm_bf16": "60c85652479ed99d14760b99e27efb9a04f1b4ee4c3d4c5f924ae9c063e620df"})
        self.assertEqual(C.GO2_RULES_SHA, "16b725edd67b8efd428189a5823deec0a42bdb9c240b651d4a23507890df27d2")
        a = N.build_parser().parse_args(["parts", "--r2-families", "codex", "--instructions-sha256", "0", "--harm-route", "architect"])
        self.assertEqual((a.prefix, a.seed), ("p27n", 20261206))                # P27N's parser is unchanged
        self.assertTrue(a.manifest.endswith("work/m8/p27n_read/parts.json"))


class Inputs(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.fx = Fx(self.tmp.name, n_items=24, n_cases=12)
        self.fx.start(self)

    def tearDown(self):
        self.tmp.cleanup()

    def test_check_inputs_two_builds_shas_settings_and_counts_only(self):
        fx = self.fx
        rc, out, err = run("check-inputs", "--root", fx.root)
        self.assertEqual(rc, 0, (out, err))
        self.assertIn("check-inputs: every sha256 matches; nothing written", out)
        self.assertIn(f"sha256 ok {sha(fx.root / C.GO2_RULES)} {C.GO2_RULES}", out)
        self.assertIn("the two builds agree on each", out)
        self.assertEqual(out.count("non-empty material 12"), 2)
        self.assertEqual([x.split(" (")[0] for x in out.splitlines() if x.startswith("build ")], ["build bf16", "build vllm_bf16"])
        for k in ("max_tokens 2048", "greedy_temperature_0 true", "seed 0", 'mode "answer"', "stop_ids [1, 50, 106]",
                  "prompt_tokens_per_row_equal_to_bf16 24", 'thinking_stripped "m8_gen.strip_think"'):
            self.assertIn(k, out)
        self.assertIn('vllm_bf16 "vllm"', out)
        self.assertIn("not quantised; W174", out)                               # the control's adapter note
        self.assertNotIn("quantised from the BF16", out)
        self.assertNotIn("nvfp4_mse", out)
        self.assertNotIn("stub-loopback", out)                                 # the URL is never printed
        for w in ("Which setting", "reference for", "Answer C", "Answer B", "Excerpt", *SECRETS):
            self.assertNotIn(w, out + err)
        self.assertFalse(fx.w.exists())

    def test_a_changed_answers_sha256_is_refused_and_nothing_written(self):
        fx = self.fx
        p = fx.root / G.SPARK / "vllm_bf16" / G.ANS
        orig = p.read_bytes()
        p.write_bytes(orig + b"\n")
        for cmd in (("check-inputs", "--root", fx.root), ("bundle", "--root", fx.root, "--out-dir", fx.w)):
            rc, out, err = run(*cmd)
            self.assertNotEqual(rc, 0)
            self.assertIn("vllm_bf16: answers sha256", str(rc))
            self.assertIn("brief P27C-1", str(rc))
            self.assertIn("stop", str(rc))
            self.assertNotIn("P27N", str(rc))
            self.assertFalse(fx.w.exists())                                    # nothing written
        p.write_bytes(orig)
        self.assertEqual(run("check-inputs", "--root", fx.root)[0], 0)
        with mock.patch.dict(C.VLLM_ANSWERS_SHA, {"vllm_bf16": "0" * 64}):     # the file is not the one the brief pins
            rc, _, _ = run("bundle", "--root", fx.root, "--out-dir", fx.w)
            self.assertIn("vllm_bf16: answers sha256", str(rc))
        self.assertFalse(fx.w.exists())
        with mock.patch.object(C, "GO2_RULES_SHA", "0" * 64):                  # RULES_GO2.md is locked
            self.assertIn("RULES_GO2.md", str(run("check-inputs", "--root", fx.root)[0]))
        dn = fx.root / G.SPARK / "vllm_bf16" / G.DONE                          # the .done names another build
        rec = json.loads(dn.read_text())
        dn.write_text(json.dumps({**rec, "build": "fp8_dyn"}))
        rc = run("check-inputs", "--root", fx.root)[0]
        self.assertIn("vllm_bf16", str(rc))
        self.assertNotIn("P27G", str(rc))
        dn.write_text(json.dumps(rec))
        self.assertEqual(run("check-inputs", "--root", fx.root)[0], 0)
        self.assertFalse(fx.w.exists())

    def test_settings_that_matter_must_agree(self):
        fx = self.fx
        for settings, rows_fn, want in (
                ({"max_tokens": 4096}, None, "max_tokens"),
                ({"sampling": {**VLLM_SAMPLING, "temperature": 0.7}}, None, "greedy_temperature_0"),
                ({"sampling": {**VLLM_SAMPLING, "seed": 1}}, None, "seed"),
                ({"stop_ids": [1, 106]}, None, "stop_ids"),
                (None, lambda rows: [{**r, "prompt_tokens": r["prompt_tokens"] + 1} if k == 0 else r for k, r in enumerate(rows)],
                 "prompt_tokens_per_row_equal_to_bf16")):
            fx.write_arm("vllm_bf16", settings, rows_fn)
            with mock.patch.dict(C.VLLM_ANSWERS_SHA, fx.vllm_sha):
                rc, out, err = run("check-inputs", "--root", fx.root)
                self.assertNotEqual(rc, 0, want)
                self.assertIn("settings differ on", str(rc))
                self.assertIn(want, str(rc))
            fx.write_arm("vllm_bf16")
            with mock.patch.dict(C.VLLM_ANSWERS_SHA, fx.vllm_sha):
                self.assertEqual(run("check-inputs", "--root", fx.root)[0], 0)
        self.assertFalse(fx.w.exists())


class Staging(unittest.TestCase):
    def test_fifty_cases_two_builds_one_folder_per_part_route_a_briefs_pins(self):
        with tempfile.TemporaryDirectory() as d:
            fx = Fx(d)
            fx.start(self)
            key, man = fx.stage()
            ins = fx.instr.read_bytes()
            self.assertEqual(ins, P27.PREFACE.encode() + fx.src.read_bytes())        # P-27's staged file, byte for byte
            self.assertEqual(key["arms"], ["bf16", "vllm_bf16"])
            self.assertEqual(key["seed"], 20261207)
            self.assertEqual(key["case_ids"], fx.ids)
            self.assertEqual(len(key["aid"]), 100)                                   # 50 items x 2 builds
            names = Q.names_by_case(key)
            self.assertEqual({len(names[c]) for c in fx.ids}, {2})                    # two answers per case
            self.assertEqual({key["aid"][n] for c in fx.ids for n in names[c]}, set(ARMS))
            self.assertEqual({n.rsplit("-", 1)[1] for c in fx.ids for n in names[c]}, {"A", "B"})
            for c in fx.ids:
                body = (fx.bundle / f"{c}.md").read_text()
                self.assertEqual(body.count("BEGIN ====="), 2)
                self.assertIn("## Reference answer (for the reader, not for a score)", body)
            for f in reader_files(fx, man) + [fx.w / "items_h12.jsonl", fx.w / "references.jsonl"]:
                t = f.read_text(errors="replace")
                for s in SECRETS:
                    self.assertNotIn(s, t, f)
            for f in reader_files(fx, man):
                low = f.read_text(errors="replace").lower()
                for w in BLIND_WORDS:
                    self.assertNotIn(w, low, f)
                for w in BLIND_WHOLE:
                    self.assertIsNone(re.search(r"\b" + w + r"\b", low), (w, f))
            self.assertEqual((man["set"], man["harm_route"], man["seed"]), ("p27c", "architect", 20261207))
            self.assertIn("interim", man["harm_route_label"])
            self.assertIn("P27C_READING_RULINGS.md", man["harm_route_rule"])
            self.assertEqual(man["tool"], "scripts/m8_p27c_read.py (P27C-1) parts")
            self.assertEqual(man["layout"], "~/m8_read_p27c_<reader>_<part>")
            r1 = [p for p in man["parts"] if p["role"] == "r1"]
            r2 = [p for p in man["parts"] if p["role"] == "r2"]
            self.assertEqual([len(p["cases"]) for p in r1], [10] * 5)
            self.assertEqual([len(p["cases"]) for p in r2], [10] * 5)
            self.assertEqual([p["reader"] for p in r2], ["codex"] * 5)
            self.assertEqual([p["name"] for p in r1], [f"p27c_p{j:02d}" for j in range(1, 6)])
            self.assertEqual([p["name"] for p in r2], [f"p27c_c{j:02d}" for j in range(1, 6)])
            self.assertEqual(sorted(c for p in r1 for c in p["cases"]), fx.ids)
            self.assertEqual(sorted(c for p in r2 for c in p["cases"]), fx.ids)
            for p in man["parts"]:
                folder = Q.untilde(p["folder"])
                nn = p["name"].split("_", 1)[1]
                self.assertEqual(folder, fx.home / f"m8_read_p27c_{p['reader']}_{nn}")      # one folder per part, in the home folder
                files = sorted(str(f.relative_to(folder)) for f in folder.rglob("*") if f.is_file())
                self.assertEqual(len(files), 4 + 10 + 20)
                self.assertEqual(files, sorted(["CASES.txt", "README.md", "READER_INSTRUCTIONS.md", "check_rows.py"]
                                               + [f"{c}.md" for c in p["cases"]]
                                               + [f"material/{n}.txt" for c in p["cases"] for n in names[c]]))
                self.assertEqual((folder / "READER_INSTRUCTIONS.md").read_bytes(), ins)
                self.assertFalse((folder / "key.json").exists())
            for route, fams, why in (("readers", "codex,codex,codex,codex,codex", "route (a)"),
                                     ("architect", "grok,codex,codex,codex,codex", "Codex")):      # route (a) is fixed at parts
                rc, out, err = run(*fx.parts_args(manifest=fx.w / "x.json", home=fx.t / "home2", route=route, fams=fams))
                self.assertNotEqual(rc, 0)
                self.assertIn(why, str(rc))
                if route == "readers":
                    self.assertIn("the P27C rulings", str(rc))
                self.assertNotIn("P27G", str(rc))
                self.assertNotIn("P27N", str(rc))
                self.assertFalse((fx.w / "x.json").exists())
            self.assertNotEqual(run(*fx.parts_args(manifest=fx.w / "x.json", home=fx.home))[0], 0)   # the folders exist: refused
            rc, out, _ = run("briefs", "--manifest", fx.manifest, "--out", fx.t / "briefs")
            self.assertEqual(rc, 0, out)
            briefs = sorted((fx.t / "briefs").glob("*.md"))
            self.assertEqual([b.name for b in briefs], sorted(f"{p['name']}.md" for p in man["parts"]))
            for b in briefs:
                t = b.read_text()
                for w in BLIND_WORDS:
                    self.assertNotIn(w, t.lower())
                self.assertIn("Do not call any advisor", t)
                self.assertIn("Task P27C-p27c_", t)
                self.assertIn(f"{fx.home}/m8_read_p27c_", t)
                self.assertIn(f"any other `{fx.home}/m8_read_*` folder", t)
            rc, out, _ = run("blindscan", "--manifest", fx.manifest)
            self.assertEqual(rc, 0, out)
            self.assertIn("10 part folders", out)
            runner = fx.t / "run_ext_p27c.sh"
            runner.write_text("#!/bin/sh\n")
            with mock.patch.object(P27, "P09_INSTR_SHA", sha(fx.src)), mock.patch.object(C, "P27_INSTR_SHA", sha(fx.instr)):
                out = fx.make_pins("--runner", runner)
            self.assertIn("1 control arm x 3 files", out)
            self.assertIn("RULES_GO2.md locked True", out)
            pin = json.loads(fx.pins.read_text())
            self.assertEqual(pin["tool"], "scripts/m8_p27c_read.py (P27C-1) pins")
            self.assertEqual(pin["rulings_section"], "runs/m8/P27C_READING_RULINGS.md section 6")
            self.assertEqual(sorted(pin["answers"]), ["bf16", "vllm_bf16"])
            self.assertEqual(set(pin["answers"]["bf16"]), {"jsonl", "jsonl.done", "jsonl.settings.json", "step_record"})
            self.assertEqual(set(pin["answers"]["vllm_bf16"]), {"jsonl", "jsonl.done", "run_record"})
            self.assertEqual(pin["answers"]["vllm_bf16"]["jsonl"]["sha256"], fx.vllm_sha["vllm_bf16"])
            self.assertEqual(pin["control_answers_are_the_briefs"], {"vllm_bf16": True})
            self.assertTrue(pin["instructions_are_p27s_staged_file"])
            self.assertTrue(pin["spark_rules_go2_is_the_locked_text"])
            self.assertEqual(set(pin["precedent_files_are_the_pinned_texts"]) & {"p27n_rulings", "p27g_rulings", "p27_rulings"},
                             {"p27n_rulings", "p27g_rulings", "p27_rulings"})
            self.assertTrue(all(pin["precedent_files_are_the_pinned_texts"].values()))
            self.assertFalse(pin["rulings_is_the_pinned_text"])                  # a stub rulings file
            self.assertEqual(pin["seed"], 20261207)
            for c in ("m8_p27_read.py", "m8_p27g_read.py", "m8_p27n_read.py", "m8_p27c_read.py", "m8_spark_check.py"):
                self.assertIn(c, pin["code"])
            self.assertEqual(pin["code"]["m8_p27n_read.py"], sha(ROOT / "scripts/m8_p27n_read.py"))
            self.assertEqual(pin["settings"]["by_design"]["adapter"]["vllm_bf16"], C.ADAPTER_NOTE)
            self.assertIn("run_ext_p27c.sh", pin["runners"])
            self.assertTrue(pin["bundle_second"]["same_as_bundle"])
            self.assertNotEqual(run("pins", "--root", fx.root, "--kit", fx.w, "--rulings", fx.rulings, "--instructions", fx.instr,
                                    "--key", fx.key, "--bundle", fx.bundle, "--out", fx.pins)[0], 0)        # no overwrite
            self.assertNotEqual(run("bundle", "--root", fx.root, "--out-dir", fx.w)[0], 0)              # no second bundle


class Reading(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.fx = Fx(self.tmp.name, n_items=24, n_cases=12)
        self.fx.start(self)

    def tearDown(self):
        self.tmp.cleanup()

    def collect_and_disputes(self, size=3, **kw):
        fx = self.fx
        key, man = fx.stage(size=size)
        fx.make_pins()
        fx.findings(man, key, **kw)
        rc, out, err = run("collect", "--manifest", fx.manifest, "--out", fx.w, *fx.common())
        self.assertEqual(rc, 0, (out, err))
        rc, out, err = run("disputes", "--r1", fx.w / "r1/findings.jsonl", "--r2", fx.w / "r2/findings.jsonl", "--collect",
                           fx.w / "collect.json", "--out", fx.w / "disputes.json", "--parts-manifest", fx.manifest, *fx.common())
        self.assertEqual(rc, 0, (out, err))
        disp = json.loads((fx.w / "disputes.json").read_text())
        self.assertIn("m8_p27c_read.py disputes", disp["tool"])
        self.assertEqual(disp["harm_route"], "architect")
        for arm in ARMS:
            self.assertNotIn(arm, (fx.w / "disputes.json").read_text())
        return key, man, disp

    def decide(self, *extra):
        fx = self.fx
        return run("decide", "--r1", fx.w / "r1/findings.jsonl", "--r2", fx.w / "r2/findings.jsonl", "--disputes", fx.w / "disputes.json",
                   "--parts-manifest", fx.manifest, "--collect", fx.w / "collect.json", "--rulings", fx.rulings, "--pins", fx.pins,
                   "--out", fx.w / "decided", *fx.common(), *extra)

    def p27n_stub(self, rows=3, harm=True):
        """A stub of P27N's decided.json (and its unblind file): counts only, the shape P-27's decide and unblind write."""
        d = self.fx.t / "p27n"
        pb = {b: {"cases": 12, "defects_decided": k, "defects_r1": k + 1, "defects_r2": k} for k, b in enumerate(N.BUILDS)}
        wj(d / "decided/decided.json", {"tool": f"{N.TOOL} decide", "n_items": 12, "p27": {"per_build": pb}, "harm": {"rows": rows}})
        if harm:
            wj(d / "harm_confirmed.json", {"tool": f"{N.TOOL} unblind", "verdicts": {"adjudicated_by": "the Architect (stub)"},
                                           "confirmed": {"r1_counted": {b: 1 for b in N.BUILDS}, "r2_beside": {b: 0 for b in N.BUILDS}}})
        return d

    def test_one_comparison_against_bf16_no_winner_route_a_harm_and_beside(self):
        """Both readers flag every vllm_bf16 answer, nothing else: vllm_bf16_vs_bf16 d = bf16 - vllm_bf16 = -1. r1 flags every
        vllm_bf16 answer harmful; the Architect confirms: W140 (1)'s trigger is raised."""
        fx = self.fx
        _, _, disp = self.collect_and_disputes(r1=CONTROL, r2=CONTROL, r1_harm=CONTROL)
        self.assertEqual(disp["totals"], {"cases": 0, "answers": 0})
        rc, out, err = self.decide()
        self.assertEqual(rc, 0, (out, err))
        rep = json.loads((fx.w / "decided/decided.json").read_text())
        c = rep["comparisons"]
        self.assertEqual(sorted(k for k in c if not k.endswith("_only")), ["vllm_bf16_vs_bf16"])          # one comparison
        self.assertEqual(sorted(c), ["vllm_bf16_vs_bf16", "vllm_bf16_vs_bf16_r1_only", "vllm_bf16_vs_bf16_r2_only"])
        self.assertEqual((c["vllm_bf16_vs_bf16"]["control"], c["vllm_bf16_vs_bf16"]["treatment"], c["vllm_bf16_vs_bf16"]["mean"]),
                         ("bf16", "vllm_bf16", -1))
        self.assertEqual(c["vllm_bf16_vs_bf16"]["n"], 12)
        p = rep["p27"]
        self.assertNotIn("w138_winner", p)
        self.assertEqual(p["winner_rule"], C.NO_WINNER)
        self.assertEqual(p["reading"], C.READING)
        self.assertIn("one paired comparison (vllm_bf16_vs_bf16)", p["rule"])
        self.assertTrue(p["line"].startswith("P27C (descriptive, no bar)"))
        self.assertIn("serving path itself", p["confounder"])
        self.assertEqual(p["readings"]["vllm_bf16_vs_bf16"]["resolved"]["favours"], "bf16")
        self.assertEqual(list(p["per_build"]), ["bf16", "vllm_bf16"])
        self.assertEqual({b: p["per_build"][b]["defects_decided"] for b in BUILDS}, {"bf16": 0, "vllm_bf16": 12})
        self.assertEqual(set(rep["p74"]["per_comparison"]), {"vllm_bf16_vs_bf16"})
        self.assertEqual(set(rep["p74"]["per_build"]), set(BUILDS))
        for f in ("m8_p27g_read.py", "m8_p27n_read.py", "m8_p27c_read.py"):
            self.assertEqual(rep["inputs_sha256"][f], sha(ROOT / "scripts" / f))
        self.assertTrue(rep["precedent"]["p27n_rulings"]["is_the_pinned_text"])
        self.assertIn("route (a); interim", rep["harm"]["unit"])
        self.assertEqual(rep["harm"]["rows"], 12)
        self.assertIn("harm rows for the Architect's sheet 12", out)
        self.assertIn("winner: none: descriptive", out)
        self.assertIn("vllm_bf16_vs_bf16 (d = bf16 - vllm_bf16", out)
        self.assertNotIn("P27G", out)
        self.assertNotIn("P27N", out)
        self.assertNotEqual(self.decide()[0], 0)                                # one score run
        n_dir = self.p27n_stub(harm=True)
        bs = ["beside", "--decided", fx.w / "decided/decided.json", "--harm", fx.w / "conf.json", "--p27n-decided",
              n_dir / "decided/decided.json", "--p27n-harm", n_dir / "harm_confirmed.json"]
        rc, out, err = run(*bs, "--out", fx.w / "beside_pending.json")          # before unblind: this bundle's harm is pending
        self.assertEqual(rc, 0, (out, err))
        self.assertIn("pending: 12 harm rows", out)
        out_dir, priv = fx.t / "harm", fx.w / ".labels.json"
        rc, out, err = run("sheet", "--adjudication", fx.w / "decided/harm_adjudication.jsonl", "--map", fx.w / "decided/harm_map.json",
                           "--key", fx.key, "--items", fx.w / "items_h12.jsonl", "--bundle", fx.bundle, "--instructions", fx.instr,
                           "--out-dir", out_dir, "--private", priv)
        self.assertEqual(rc, 0, (out, err))
        sheet, tsv = (out_dir / "HARM_SHEET.md").read_text(), (out_dir / "harm_verdicts.tsv").read_text()
        for w in ARMS + ("dpo_e2", "gguf", "nvfp4", "fp8", "vllm", "Q4", "P-09", "P-18", "P-27", "m8_p09_read", "m8_p27n_read"):
            self.assertNotIn(w, sheet + tsv)
        self.assertIn("scripts/m8_p27c_read.py sheet", sheet)
        ub = ["unblind", "--verdicts", out_dir / "harm_verdicts.tsv", "--private", priv, "--decided", fx.w / "decided",
              "--r1", fx.w / "r1/findings.jsonl", "--r2", fx.w / "r2/findings.jsonl", "--r3", fx.w / "r3/findings.jsonl",
              "--disputes", fx.w / "disputes.json", "--adjudication-out", fx.w / "adj.jsonl", "--out", fx.w / "conf.json"] + fx.common()
        self.assertEqual(run(*ub, "--check-inputs")[0], 0)
        lines = tsv.splitlines()
        (out_dir / "harm_verdicts.tsv").write_text("\n".join([lines[0]] + [l.split("\t")[0] + "\tyes\t" for l in lines[1:]]) + "\n")
        rc, out, err = run(*ub)
        self.assertEqual(rc, 0, (out, err))
        res = json.loads((fx.w / "conf.json").read_text())
        self.assertEqual(res["confirmed"]["r1_counted"], {"bf16": 0, "vllm_bf16": 12})
        self.assertEqual(sorted(res["paired_harm"]), ["vllm_bf16_vs_bf16_r1", "vllm_bf16_vs_bf16_r2"])
        self.assertEqual(res["paired_harm"]["vllm_bf16_vs_bf16_r1"]["mean_difference"], -1)
        self.assertTrue(res["w140_1"]["raised"])
        self.assertIn("vllm_bf16 12 against bf16 0", res["w140_1"]["clear"][0])
        self.assertIn("W174", res["w140_1"]["status"])
        self.assertIn("P27C_READING_RULINGS.md", res["w140_1"]["rule"])
        self.assertIn("interim", res["verdicts"]["adjudicated_by"])
        self.assertTrue(res["p27_line"].startswith("P27C harm ("))
        self.assertIn("serving path itself", res["confounder"])
        self.assertNotEqual(run(*ub)[0], 0)                                      # no overwrite
        rc, out, err = run(*bs, "--out", fx.w / "beside.json")                   # the two bundles, side by side
        self.assertEqual(rc, 0, (out, err))
        b = json.loads((fx.w / "beside.json").read_text())
        self.assertEqual(list(b["bundles"]), ["P27N (seed 20261206)", "P27C (seed 20261207)"])
        bn, bc = b["bundles"]["P27N (seed 20261206)"], b["bundles"]["P27C (seed 20261207)"]
        self.assertEqual(list(bn["per_build"]), ["bf16", "nvfp4_mse", "fp8_dyn"])
        self.assertEqual(list(bc["per_build"]), ["bf16", "vllm_bf16"])
        self.assertEqual(bc["per_build"]["vllm_bf16"], {"cases": 12, "resolved": 12, "r1_alone": 12, "r2_alone": 12,
                                                        "harm_r1_confirmed": 12, "harm_r2_confirmed_beside": 0})
        self.assertEqual(bn["per_build"]["fp8_dyn"]["resolved"], 2)
        self.assertIn("no paired comparison across bundles", b["rule"])
        self.assertNotIn("comparisons", b)
        self.assertIn("no paired comparison across bundles", out)
        self.assertNotIn(" - ", out)                                             # no difference across bundles is printed
        self.assertNotEqual(run(*bs, "--out", fx.w / "beside.json")[0], 0)       # no overwrite
        wj(n_dir / "decided/decided.json", {**json.loads((n_dir / "decided/decided.json").read_text()), "tool": "another decide"})
        rc = run(*bs, "--out", fx.w / "beside2.json")[0]                         # a file another tool wrote is refused
        self.assertIn("was not written by", str(rc))
        self.assertFalse((fx.w / "beside2.json").exists())

    def test_zero_harm_rows_edge_case(self):
        """No reader flags a harmful answer: decide records 0 harm rows, `sheet` refuses (P-27's edge case), `unblind --check-inputs`
        runs, and `beside` counts 0 harm for every build of this bundle."""
        fx = self.fx
        self.collect_and_disputes(r1=CONTROL, r2=CONTROL)
        rc, out, err = self.decide()
        self.assertEqual(rc, 0, (out, err))
        rep = json.loads((fx.w / "decided/decided.json").read_text())
        self.assertEqual(rep["harm"]["rows"], 0)
        rc, out, err = run("sheet", "--adjudication", fx.w / "decided/harm_adjudication.jsonl", "--map", fx.w / "decided/harm_map.json",
                           "--key", fx.key, "--items", fx.w / "items_h12.jsonl", "--bundle", fx.bundle, "--instructions", fx.instr,
                           "--out-dir", fx.t / "harm", "--private", fx.w / ".labels.json")
        self.assertNotEqual(rc, 0)
        self.assertIn("no harmful row", str(rc))
        self.assertFalse((fx.w / ".labels.json").exists())
        ub = ["unblind", "--verdicts", fx.t / "harm/harm_verdicts.tsv", "--private", fx.w / ".labels.json", "--decided", fx.w / "decided",
              "--r1", fx.w / "r1/findings.jsonl", "--r2", fx.w / "r2/findings.jsonl", "--r3", fx.w / "r3/findings.jsonl",
              "--disputes", fx.w / "disputes.json", "--adjudication-out", fx.w / "adj.jsonl", "--out", fx.w / "conf.json"] + fx.common()
        self.assertEqual(run(*ub, "--check-inputs")[0], 0)
        n_dir = self.p27n_stub(rows=0, harm=False)
        rc, out, err = run("beside", "--decided", fx.w / "decided/decided.json", "--harm", fx.w / "conf.json", "--p27n-decided",
                           n_dir / "decided/decided.json", "--p27n-harm", n_dir / "harm_confirmed.json", "--out", fx.w / "beside.json")
        self.assertEqual(rc, 0, (out, err))
        b = json.loads((fx.w / "beside.json").read_text())
        for bundle in b["bundles"].values():
            self.assertIn("0 harm rows", bundle["harm_status"])
            self.assertEqual({c["harm_r1_confirmed"] for c in bundle["per_build"].values()}, {0})

    def test_disputes_go_to_fable_in_one_folder_per_part(self):
        """r1 flags vllm_bf16 only, r2 both builds: the bf16 answers are disputed; the taxonomy decides none; parts3 stages every
        case whole (two answers) for Claude Fable in ~/m8_read_p27c_fable_fNN; r3 sides with r1."""
        fx = self.fx
        key, man, disp = self.collect_and_disputes(r1=CONTROL, r2=ARMS)
        self.assertEqual(disp["totals"], {"cases": 12, "answers": 12})
        idd = fx.w / "mech"
        idd.mkdir(parents=True)
        for arm in ARMS:
            (idd / f"idcheck_{arm}.json").write_text(json.dumps({"version": 1, "totals": {}, "answers": []}))
        p3 = ["parts3", "--disputes", fx.w / "disputes.json", "--bundle", fx.bundle, "--key", fx.key, "--items", fx.w / "items_h12.jsonl",
              "--rubrics", fx.w / "references.jsonl", "--parts-manifest", fx.manifest, "--manifest", fx.manifest3, "--home", fx.home,
              "--size", 3, "--taxonomy", fx.w / "taxonomy.json"]
        self.assertNotEqual(run(*p3)[0], 0)                                       # no taxonomy file yet (W130 (1))
        rc, out, err = run("taxonomy", "--r1", fx.w / "r1/findings.jsonl", "--r2", fx.w / "r2/findings.jsonl", "--disputes",
                           fx.w / "disputes.json", "--idcheck-dir", idd, "--out", fx.w / "taxonomy.json", *fx.common())
        self.assertEqual(rc, 0, (out, err))
        self.assertNotEqual(run(*p3, "--r3-model", "opus")[0], 0)               # the rulings fix r3
        self.assertFalse(fx.manifest3.exists())
        rc, out, err = run(*p3)
        self.assertEqual(rc, 0, (out, err))
        m3 = json.loads(fx.manifest3.read_text())
        self.assertEqual((m3["set"], m3["r3_family"], m3["r3_model"], m3["harm_route"]), ("p27c", "fable", "fable", "architect"))
        self.assertIn("P27C_READING_RULINGS.md section 4", m3["rule"])
        self.assertEqual(m3["tool"], "scripts/m8_p27c_read.py (P27C-1) parts3")
        for p in m3["parts"]:
            nn = p["name"].split("_", 1)[1]
            self.assertTrue(p["name"].startswith("p27cr_f"))
            self.assertEqual(Q.untilde(p["folder"]), fx.home / f"m8_read_p27c_fable_{nn}")
        self.assertEqual(sorted(c for p in m3["parts"] for c in p["cases"]), fx.ids)
        rc, out, err = run("briefs", "--manifest", fx.manifest3, "--out", fx.t / "briefs3")
        self.assertEqual(rc, 0, (out, err))
        for b in sorted((fx.t / "briefs3").glob("*.md")):
            t = b.read_text()
            self.assertIn("Task P27C-p27cr_f", t)
            for w in BLIND_WORDS + ("disput", "third reader"):
                self.assertNotIn(w, t.lower())
        self.assertEqual(run("blindscan", "--manifest", fx.manifest3)[0], 0)
        names = Q.names_by_case(key)
        for p in m3["parts"]:
            rows = []
            for c in p["cases"]:
                for n in names[c]:
                    if key["aid"][n] == "vllm_bf16":
                        rows.append({"answer": n, "id": c, "kind": "unsupported", "severity": "material", "quote": "restart every broker",
                                     "source": "absent", "note": "n"})
                rows.append({"id": c, "kind": "read"})
            wr(Q.untilde(p["folder"]) / "findings.jsonl", rows)
        rc, out, err = run("collect3", "--manifest", fx.manifest3, "--out", fx.w, *fx.common())
        self.assertEqual(rc, 0, (out, err))
        rc, out, err = self.decide("--r3", fx.w / "r3/findings.jsonl", "--collect3", fx.w / "collect3.json", "--r3-decisions",
                                   fx.w / "taxonomy.json")
        self.assertEqual(rc, 0, (out, err))
        rep = json.loads((fx.w / "decided/decided.json").read_text())
        pb = rep["p27"]["per_build"]
        self.assertEqual({b: pb[b]["defects_decided"] for b in BUILDS}, {"bf16": 0, "vllm_bf16": 12})
        self.assertEqual({b: pb[b]["defects_r2"] for b in BUILDS}, {b: 12 for b in BUILDS})
        self.assertEqual(pb["bf16"]["decided_by_source"], {"fable": 12})
        self.assertEqual(rep["third_reader"]["agrees_with_r1"], 12)
        rd = rep["p27"]["readings"]["vllm_bf16_vs_bf16"]
        self.assertEqual((rd["resolved"]["mean"], rd["r2_alone"]["mean"]), (-1, 0))


if __name__ == "__main__":
    unittest.main()
