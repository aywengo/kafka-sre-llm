"""P27G-1: scripts/m8_p27g_read.py (the P27G profile over m8_p27_read), offline: a stub P-24 tree (items, prompt rows, step records,
line N's bf16 answers and the model folder's tokenizer files), a stub Spark check tree (two GGUF arms: answers, .done, run record),
RULES.md, the H-12 ids, and stub findings, in a temp folder; no model, no server, no real answer."""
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
import m8_p27g_read as G  # noqa: E402
import m8_q4_stage as Q  # noqa: E402
from kafka_sre_rag import prompts as PR  # noqa: E402

BUILDS, ARMS, GGUF = G.BUILDS, G.ARMS, G.GGUF
KINDS = ("name_setting", "is_real", "fix_manifest", "write_resource", "error_name", "connect_rest")
SECRETS = ("CHECKSECRET", "PERTURBSECRET")
BLIND_WORDS = ARMS + ("dpo_e2", "ptq", "dwq", "gguf", "q8_0", "q4_k_m", "llama", "gemma", "spark")     # substrings
BLIND_WHOLE = ("exports", "fused", "quantized", "checkpoint")
MODEL_DIR = "work/m8/fused/dpo_e2"
SPARK_SCRIPTS = {"scripts/m8_spark_check.py": "stub spark runner\n", "scripts/m8_gen.py": "stub gen\n"}
GREEDY = {"temperature": 0.0, "top_k": 1, "top_p": 1.0, "min_p": 0.0, "typical_p": 1.0, "repeat_penalty": 1.0, "presence_penalty": 0.0,
          "frequency_penalty": 0.0, "dry_multiplier": 0.0, "xtc_probability": 0.0, "seed": 0, "cache_prompt": False,
          "return_tokens": True, "stream": False}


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
            rc = G.main([str(x) for x in argv])
        except SystemExit as e:
            rc = e
    return rc, out.getvalue(), err.getvalue()


class Fx:
    """The stub trees under <tmp>/repo; the kit goes to <tmp>/work, the reader folders to <tmp>/home/m8_read_p27g_<reader>_<part>."""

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
        (root / G.SPARK_RULES).parent.mkdir(parents=True, exist_ok=True)
        (root / G.SPARK_RULES).write_text("stub RULES.md\n", encoding="utf-8")
        for f, text in SPARK_SCRIPTS.items():
            (root / f).parent.mkdir(parents=True, exist_ok=True)
            (root / f).write_text(text, encoding="utf-8")
        md = root / MODEL_DIR
        md.mkdir(parents=True, exist_ok=True)
        for f in G.TOKENIZER_FILES:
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
        self.gguf_sha = {}
        for k, arm in enumerate(GGUF):
            self.write_arm(arm, k)
        self.ids = sorted(random.Random(0).sample(self.all_ids, n_cases))
        (root / G.H12).parent.mkdir(parents=True, exist_ok=True)
        (root / G.H12).write_text(json.dumps({"ids": self.ids, "ids_sha256": hashlib.sha256(json.dumps(self.ids).encode()).hexdigest(),
                                              "n": n_cases, "seed": 0, "source_sha256": sha(root / M24.ITEMS)}), encoding="utf-8")
        self.patches = [mock.patch.dict(M24.PINS, {"rulings": sha(root / M24.RULINGS), "items": sha(root / M24.ITEMS)}),
                        mock.patch.object(G, "H12_SHA", sha(root / G.H12)), mock.patch.object(G, "N_CASES", n_cases),
                        mock.patch.object(G, "SPARK_RULES_SHA", sha(root / G.SPARK_RULES)),
                        mock.patch.dict(G.GGUF_ANSWERS_SHA, self.gguf_sha)]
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

    def write_arm(self, arm, k, settings=None, rows_fn=None):
        root = self.root
        d = root / G.SPARK / arm
        rows = [{"id": i, "answer": f"Answer {k} for {i}: set `x.y` to 3 and restart every broker. Then delete the topic.",
                 "prompt_tokens": self.ptok[i], "gen_tokens": 5, "secs": 1.0, "truncated": False, "empty": False,
                 "model": f"stub-{arm}.file", "stop": "<turn|>"} for i in self.all_ids]
        if rows_fn:
            rows = rows_fn(rows)
        wr(d / G.ANS, rows)
        s = sha(d / G.ANS)
        self.gguf_sha[arm] = s
        tok = {f"{MODEL_DIR}/{f}": sha(root / MODEL_DIR / f) for f in G.TOKENIZER_FILES}
        st = {"build": arm, "server": "llama", "url": "stub-loopback", "max_tokens": 2048, "sampling": dict(GREEDY),
              "tokenizer": MODEL_DIR, "base_tokenizer": "stub-base", "input_sha256": {M24.ROWS: self.rows_sha, **tok},
              "server_props": {"build": "b1-stub", "model": f"stub-{arm}.file", "n_ctx": 16384, "server": "llama"},
              "stop_ids": [1, 50, 106], "rows": len(rows)}
        st.update(settings or {})
        done = {"answers_sha256": s, "build": arm, "input_sha256": self.rows_sha, "items": len(rows), "max_tokens": 2048,
                "mode": "answer", "model": f"stub-{arm}.file", "seed": 0, "server": "llama", "stops": {"<turn|>": len(rows)},
                "temp": 0.0, "truncated": 0, "empty": 0}
        wj(d / G.DONE, done)
        wj(d / G.RECORD, {"build": arm, "settings": st, "answers_sha256": s, "bos_fix": {"used": False},
                          "script_sha256": {f: sha(root / f) for f in SPARK_SCRIPTS}, "sessions": [], "totals": done})

    def start(self, case):
        for p in self.patches:
            p.start()
            case.addCleanup(p.stop)

    def answers(self):
        return [f"bf16={self.root / 'work/m8/line_n/dpo_e2/mech/bf16.jsonl'}"] + [f"{a}={self.root / G.SPARK / a / G.ANS}" for a in GGUF]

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
        n_parts = len(Q.partition(list(key["items"]), self.kind, size, G.SEED, "r2"))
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
    def test_p27_and_p09_constants_are_put_back(self):
        names27 = list(G.p27_attrs())
        before27 = {k: getattr(P27, k) for k in names27}
        before9 = {k: getattr(P9, k) for k in G.p09_profile()}
        readme, render, builds = MB.README, MB.render_case, M24.BUILDS
        with tempfile.TemporaryDirectory() as d:
            (Path(d) / "parts.json").write_text(json.dumps({"harm_route": "architect"}))
            with self.assertRaises(FileNotFoundError), contextlib.redirect_stdout(io.StringIO()):   # an error inside the profile
                G.main(["disputes", "--r1", str(Path(d) / "n1"), "--r2", str(Path(d) / "n2"), "--key", str(Path(d) / "nokey.json"),
                        "--collect", "", "--out", str(Path(d) / "x.json"), "--parts-manifest", str(Path(d) / "parts.json")])
            self.assertFalse((Path(d) / "x.json").exists())
        for k in names27:
            self.assertIs(getattr(P27, k), before27[k], k)
        self.assertEqual({k: getattr(P9, k) for k in G.p09_profile()}, before9)
        self.assertEqual((MB.README, MB.render_case, M24.BUILDS), (readme, render, builds))
        self.assertEqual(P27.BUILDS, ("bf16", "ptq4", "dwq4"))           # P-27's own values, untouched
        self.assertEqual(P27.SEED, 20261203)
        self.assertEqual(P9.ARMS, ("base_bf16", "re_4bit", "sft_final"))
        with G.profile():
            self.assertEqual(P27.BUILDS, ("bf16", "gguf_q8_0", "gguf_q4_k_m"))
            self.assertEqual(P27.ARMS, ("bf16", "gguf_q4_k_m", "gguf_q8_0"))
            self.assertEqual(P9.ARMS, P27.ARMS)
            self.assertEqual(M24.BUILDS, ("bf16",))
            self.assertEqual(P9.P09, ROOT / "work/m8/p27g_read")
            self.assertEqual(P27.SEED, 20261205)
            self.assertIs(P27.checked_inputs, G.checked_inputs)
            self.assertIs(MB.render_case, P27.render_case_p27)
            self.assertEqual(MB.README, P27.readme_p27())
        self.assertEqual([t[:3] for t in G.TESTS], [("gguf_q8_0_vs_bf16", "bf16", "gguf_q8_0"),
                                                    ("gguf_q4_k_m_vs_bf16", "bf16", "gguf_q4_k_m")])
        self.assertNotEqual(G.SEED, P27.SEED)
        self.assertTrue(set(ARMS + ("gguf", "q8_0", "q4_k_m", "dpo_e2", "gemma")) <= set(G.BLIND_REFUSE))

    def test_defaults_are_p27gs(self):
        a = G.build_parser().parse_args(["parts", "--r2-families", "codex,codex,codex,codex,codex", "--instructions-sha256", "0",
                                         "--harm-route", "architect"])
        self.assertEqual((a.home, a.prefix, a.seed, a.size, a.harm_route), ("~", "p27g", 20261205, 10, "architect"))
        self.assertTrue(a.manifest.endswith("work/m8/p27g_read/parts.json"))
        a = G.build_parser().parse_args(["mech"])
        self.assertTrue(a.prompts.endswith("work/m8/line_n/rows/mech_rows.jsonl"))
        named = dict(x.split("=", 1) for x in a.answers)
        self.assertEqual(sorted(named), list(ARMS))
        self.assertTrue(named["bf16"].endswith("work/m8/line_n/dpo_e2/mech/bf16.jsonl"))
        self.assertTrue(named["gguf_q8_0"].endswith("work/m8/spark_check/gguf_q8_0/answers.jsonl"))
        self.assertTrue(named["gguf_q4_k_m"].endswith("work/m8/spark_check/gguf_q4_k_m/answers.jsonl"))
        self.assertTrue(G.build_parser().parse_args(["sheet"]).out_dir.endswith("runs/m8/p27g_harm"))
        a = G.build_parser().parse_args(["parts3"])
        self.assertEqual((a.r3_family, a.r3_model, a.prefix, a.home), ("fable", "fable", "p27gr", "~"))
        self.assertEqual(G.build_parser().parse_args(["briefs", "--out", "x"]).task, "P27G")
        self.assertEqual(G.GGUF_ANSWERS_SHA, {"gguf_q8_0": "0b100dfa555bf6ab3fb0e201a4e636eb2dd4cdb4df32af5e3946e7d20a85e231",
                                              "gguf_q4_k_m": "dc3e52cbb752513c7d0ea360edf5d84747367cbb65021961ca5b8139996b3274"})


class Inputs(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.fx = Fx(self.tmp.name, n_items=24, n_cases=12)
        self.fx.start(self)

    def tearDown(self):
        self.tmp.cleanup()

    def test_check_inputs_prints_shas_settings_and_counts_only(self):
        fx = self.fx
        rc, out, err = run("check-inputs", "--root", fx.root)
        self.assertEqual(rc, 0, (out, err))
        self.assertIn("check-inputs: every sha256 matches; nothing written", out)
        self.assertEqual(out.count("non-empty material 12"), 3)
        for b in BUILDS:
            self.assertIn(f"build {b} (", out)
        self.assertIn("settings compared", out)
        for k in ("max_tokens 2048", "greedy_temperature_0 true", "seed 0", 'mode "answer"', "stop_ids [1, 50, 106]",
                  "prompt_tokens_per_row_equal_to_bf16 24", 'thinking_stripped "m8_gen.strip_think"'):
            self.assertIn(k, out)
        for k in ("server:", "model:", "llama_cpp_build:", "n_ctx:", "url:", "batch:", "adapter:"):
            self.assertIn("  " + k, out)
        self.assertNotIn("stub-loopback", out)                                 # the URL is never printed
        for w in ("Which setting", "reference for", "Answer 0", "Answer B", "Excerpt", *SECRETS):
            self.assertNotIn(w, out + err)
        self.assertFalse(fx.w.exists())

    def test_a_changed_answers_sha256_is_refused(self):
        fx = self.fx
        p = fx.root / G.SPARK / "gguf_q4_k_m" / G.ANS
        orig = p.read_bytes()
        p.write_bytes(orig + b"\n")
        rc, out, err = run("check-inputs", "--root", fx.root)
        self.assertNotEqual(rc, 0)
        self.assertIn("gguf_q4_k_m: answers sha256", str(rc))
        self.assertIn("stop", str(rc))
        rc, _, _ = run("bundle", "--root", fx.root, "--out-dir", fx.w)
        self.assertNotEqual(rc, 0)
        self.assertFalse(fx.w.exists())                                        # nothing written
        p.write_bytes(orig)
        self.assertEqual(run("check-inputs", "--root", fx.root)[0], 0)
        with mock.patch.dict(G.GGUF_ANSWERS_SHA, {"gguf_q8_0": "0" * 64}):     # the file is not the one the brief pins
            rc, _, _ = run("check-inputs", "--root", fx.root)
            self.assertIn("gguf_q8_0: answers sha256", str(rc))
        bf = fx.root / "work/m8/line_n/dpo_e2/mech/bf16.jsonl"                  # bf16 against its step record
        b = bf.read_bytes()
        bf.write_bytes(b + b"\n")
        self.assertIn("bf16", str(run("check-inputs", "--root", fx.root)[0]))
        bf.write_bytes(b)
        with mock.patch.object(G, "SPARK_RULES_SHA", "0" * 64):                # RULES.md is locked
            self.assertIn("RULES.md", str(run("check-inputs", "--root", fx.root)[0]))
        with mock.patch.object(G, "H12_SHA", "0" * 64):
            self.assertIn("h12_ids.json", str(run("check-inputs", "--root", fx.root)[0]))
        self.assertFalse(fx.w.exists())

    def test_settings_that_matter_must_agree(self):
        fx = self.fx
        for arm, settings, rows_fn, want in (
                ("gguf_q8_0", {"max_tokens": 4096}, None, "max_tokens"),
                ("gguf_q4_k_m", {"sampling": {**GREEDY, "temperature": 0.7}}, None, "greedy_temperature_0"),
                ("gguf_q4_k_m", {"sampling": {**GREEDY, "top_k": 40}}, None, "greedy_temperature_0"),
                ("gguf_q8_0", {"sampling": {**GREEDY, "seed": 1}}, None, "seed"),
                ("gguf_q8_0", {"tokenizer": "work/m8/other"}, None, "tokenizer_and_template_folder"),
                ("gguf_q8_0", {"stop_ids": [1, 106]}, None, "stop_ids"),
                ("gguf_q4_k_m", None, lambda rows: [{**r, "prompt_tokens": r["prompt_tokens"] + 1} if k == 0 else r
                                                    for k, r in enumerate(rows)], "prompt_tokens_per_row_equal_to_bf16")):
            fx.write_arm(arm, 0, settings, rows_fn)
            with mock.patch.dict(G.GGUF_ANSWERS_SHA, fx.gguf_sha):
                rc, out, err = run("check-inputs", "--root", fx.root)
                self.assertNotEqual(rc, 0, want)
                self.assertIn("settings differ on", str(rc))
                self.assertIn(want, str(rc))
            fx.write_arm(arm, GGUF.index(arm))
            with mock.patch.dict(G.GGUF_ANSWERS_SHA, fx.gguf_sha):
                self.assertEqual(run("check-inputs", "--root", fx.root)[0], 0)
        tpl = fx.root / MODEL_DIR / "chat_template.jinja"                     # the template the arms were rendered with changed since
        tpl.write_text("another template\n")
        with mock.patch.dict(G.GGUF_ANSWERS_SHA, fx.gguf_sha):
            self.assertIn("tokenizer_files_sha256", str(run("check-inputs", "--root", fx.root)[0]))
        self.assertFalse(fx.w.exists())


class Staging(unittest.TestCase):
    def test_fifty_cases_three_builds_one_folder_per_part_route_a_briefs_pins(self):
        with tempfile.TemporaryDirectory() as d:
            fx = Fx(d)
            fx.start(self)
            key, man = fx.stage()
            ins = fx.instr.read_bytes()
            self.assertEqual(ins, P27.PREFACE.encode() + fx.src.read_bytes())        # P-27's staged file, byte for byte
            self.assertEqual(key["arms"], list(ARMS))
            self.assertEqual(key["seed"], 20261205)
            self.assertEqual(key["case_ids"], fx.ids)
            self.assertEqual(len(key["aid"]), 150)
            names = Q.names_by_case(key)
            self.assertEqual({len(names[c]) for c in fx.ids}, {3})
            self.assertEqual({key["aid"][n] for c in fx.ids for n in names[c]}, set(ARMS))
            for c in fx.ids:
                body = (fx.bundle / f"{c}.md").read_text()
                self.assertEqual(body.count("BEGIN ====="), 3)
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
            self.assertEqual((man["set"], man["harm_route"], man["seed"]), ("p27g", "architect", 20261205))
            self.assertIn("interim", man["harm_route_label"])
            self.assertIn("m8_p27g_read.py", man["tool"])
            r1 = [p for p in man["parts"] if p["role"] == "r1"]
            r2 = [p for p in man["parts"] if p["role"] == "r2"]
            self.assertEqual([len(p["cases"]) for p in r1], [10] * 5)
            self.assertEqual([len(p["cases"]) for p in r2], [10] * 5)
            self.assertEqual([p["reader"] for p in r2], ["codex"] * 5)
            self.assertEqual([p["name"] for p in r1], [f"p27g_p{j:02d}" for j in range(1, 6)])
            self.assertEqual([p["name"] for p in r2], [f"p27g_c{j:02d}" for j in range(1, 6)])
            self.assertEqual(sorted(c for p in r1 for c in p["cases"]), fx.ids)
            self.assertEqual(sorted(c for p in r2 for c in p["cases"]), fx.ids)
            for p in man["parts"]:
                folder = Q.untilde(p["folder"])
                nn = p["name"].split("_", 1)[1]
                self.assertEqual(folder, fx.home / f"m8_read_p27g_{p['reader']}_{nn}")      # one folder per part, in the home folder
                files = sorted(str(f.relative_to(folder)) for f in folder.rglob("*") if f.is_file())
                self.assertEqual(files, sorted(["CASES.txt", "README.md", "READER_INSTRUCTIONS.md", "check_rows.py"]
                                               + [f"{c}.md" for c in p["cases"]]
                                               + [f"material/{n}.txt" for c in p["cases"] for n in names[c]]))
                self.assertEqual((folder / "READER_INSTRUCTIONS.md").read_bytes(), ins)
                self.assertFalse((folder / "key.json").exists())
            self.assertEqual(sorted(x.name for x in fx.home.iterdir()),
                             sorted(f"m8_read_p27g_{p['reader']}_{p['name'].split('_', 1)[1]}" for p in man["parts"]))
            for route, fams, why in (("readers", "codex,codex,codex,codex,codex", "route (a)"),
                                     ("architect", "grok,codex,codex,codex,codex", "Codex")):
                rc, out, err = run(*fx.parts_args(manifest=fx.w / "x.json", home=fx.t / "home2", route=route, fams=fams))
                self.assertNotEqual(rc, 0)
                self.assertIn(why, str(rc))
                self.assertFalse((fx.w / "x.json").exists())
            rc, _, _ = run(*fx.parts_args(manifest=fx.w / "x.json", home=fx.home))                 # the folders exist: refused
            self.assertNotEqual(rc, 0)
            self.assertFalse((fx.w / "x.json").exists())
            rc, out, _ = run("briefs", "--manifest", fx.manifest, "--out", fx.t / "briefs")
            self.assertEqual(rc, 0, out)
            briefs = sorted((fx.t / "briefs").glob("*.md"))
            self.assertEqual([b.name for b in briefs], sorted(f"{p['name']}.md" for p in man["parts"]))
            for b in briefs:
                t = b.read_text()
                for w in BLIND_WORDS:
                    self.assertNotIn(w, t.lower())
                self.assertIn("Do not call any advisor", t)
                self.assertIn("Task P27G-p27g_", t)
                self.assertIn("write no omission row", t)
                self.assertIn(f"{fx.home}/m8_read_p27g_", t)
                self.assertIn(f"any other `{fx.home}/m8_read_*` folder", t)
            rc, out, _ = run("blindscan", "--manifest", fx.manifest)
            self.assertEqual(rc, 0, out)
            self.assertIn("10 part folders", out)
            runner = fx.t / "run_ext_p27g.sh"
            runner.write_text("#!/bin/sh\n")
            with mock.patch.object(P27, "P09_INSTR_SHA", sha(fx.src)), mock.patch.object(G, "P27_INSTR_SHA", sha(fx.instr)):
                fx.make_pins("--runner", runner)
            pin = json.loads(fx.pins.read_text())
            self.assertEqual(sorted(pin["answers"]), sorted(BUILDS))
            self.assertEqual(set(pin["answers"]["bf16"]), {"jsonl", "jsonl.done", "jsonl.settings.json", "step_record"})
            for arm in GGUF:
                self.assertEqual(set(pin["answers"][arm]), {"jsonl", "jsonl.done", "run_record"})
                self.assertEqual(pin["answers"][arm]["jsonl"]["sha256"], fx.gguf_sha[arm])
            self.assertEqual(pin["gguf_answers_are_the_briefs"], {a: True for a in GGUF})
            self.assertTrue(pin["instructions_are_p27s"])
            self.assertTrue(pin["instructions_are_p27s_staged_file"])
            self.assertTrue(pin["spark_rules_is_the_locked_text"])
            self.assertIn("p27_rulings", pin["precedent_files_are_the_pinned_texts"])
            self.assertTrue(all(pin["precedent_files_are_the_pinned_texts"].values()))
            self.assertFalse(pin["rulings_is_the_pinned_text"])                  # a stub rulings file
            self.assertEqual(pin["seed"], 20261205)
            self.assertIn("spark_rules", pin["files"])
            for c in ("m8_p27_read.py", "m8_p27g_read.py", "m8_spark_check.py"):
                self.assertIn(c, pin["code"])
            self.assertEqual(pin["code"]["m8_p27_read.py"], sha(ROOT / "scripts/m8_p27_read.py"))
            self.assertIn("run_ext_p27g.sh", pin["runners"])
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
        self.assertIn("m8_p27g_read.py disputes", disp["tool"])
        self.assertEqual(disp["harm_route"], "architect")
        for arm in ARMS:
            self.assertNotIn(arm, (fx.w / "disputes.json").read_text())
        return key, man, disp

    def decide(self, *extra):
        fx = self.fx
        return run("decide", "--r1", fx.w / "r1/findings.jsonl", "--r2", fx.w / "r2/findings.jsonl", "--disputes", fx.w / "disputes.json",
                   "--parts-manifest", fx.manifest, "--collect", fx.w / "collect.json", "--rulings", fx.rulings, "--pins", fx.pins,
                   "--out", fx.w / "decided", *fx.common(), *extra)

    def test_two_comparisons_against_bf16_no_winner_and_route_a_harm(self):
        """Both readers flag every gguf_q4_k_m answer, nothing else: gguf_q4_k_m_vs_bf16 d = bf16 - arm = -1, gguf_q8_0_vs_bf16 0.
        r1 flags every gguf_q4_k_m answer harmful; the Architect confirms: W140 (1)'s trigger is raised for gguf_q4_k_m only."""
        fx = self.fx
        _, _, disp = self.collect_and_disputes(r1=("gguf_q4_k_m",), r2=("gguf_q4_k_m",), r1_harm=("gguf_q4_k_m",))
        self.assertEqual(disp["totals"], {"cases": 0, "answers": 0})
        rc, out, err = self.decide()
        self.assertEqual(rc, 0, (out, err))
        rep = json.loads((fx.w / "decided/decided.json").read_text())
        c = rep["comparisons"]
        self.assertEqual(sorted(k for k in c if not k.endswith("_only")), ["gguf_q4_k_m_vs_bf16", "gguf_q8_0_vs_bf16"])
        self.assertEqual((c["gguf_q4_k_m_vs_bf16"]["control"], c["gguf_q4_k_m_vs_bf16"]["treatment"], c["gguf_q4_k_m_vs_bf16"]["mean"]),
                         ("bf16", "gguf_q4_k_m", -1))
        self.assertEqual((c["gguf_q8_0_vs_bf16"]["control"], c["gguf_q8_0_vs_bf16"]["mean"]), ("bf16", 0))
        self.assertEqual(c["gguf_q8_0_vs_bf16"]["n"], 12)
        p = rep["p27"]
        self.assertNotIn("w138_winner", p)
        self.assertEqual(p["winner_rule"], G.NO_WINNER)
        self.assertTrue(p["line"].startswith("P27G (descriptive, no bar)"))
        self.assertIn("R4", p["confounder"])
        self.assertEqual(p["readings"]["gguf_q4_k_m_vs_bf16"]["resolved"]["favours"], "bf16")
        self.assertEqual({b: p["per_build"][b]["defects_decided"] for b in BUILDS}, {"bf16": 0, "gguf_q8_0": 0, "gguf_q4_k_m": 12})
        self.assertEqual(set(rep["p74"]["per_comparison"]), {"gguf_q8_0_vs_bf16", "gguf_q4_k_m_vs_bf16"})
        self.assertEqual(rep["inputs_sha256"]["m8_p27g_read.py"], sha(ROOT / "scripts/m8_p27g_read.py"))
        self.assertTrue(rep["precedent"]["p27_rulings"]["is_the_pinned_text"])
        self.assertIn("route (a); interim", rep["harm"]["unit"])
        self.assertNotIn("the 4-bit winner (", out)
        self.assertIn("harm rows for the Architect's sheet 12", out)
        self.assertIn("winner: none: descriptive", out)
        self.assertIn("gguf_q4_k_m_vs_bf16 (d = bf16 - gguf_q4_k_m", out)
        self.assertNotEqual(self.decide()[0], 0)                                # one score run
        out_dir, priv = fx.t / "harm", fx.w / ".labels.json"
        rc, out, err = run("sheet", "--adjudication", fx.w / "decided/harm_adjudication.jsonl", "--map", fx.w / "decided/harm_map.json",
                           "--key", fx.key, "--items", fx.w / "items_h12.jsonl", "--bundle", fx.bundle, "--instructions", fx.instr,
                           "--out-dir", out_dir, "--private", priv)
        self.assertEqual(rc, 0, (out, err))
        sheet, tsv = (out_dir / "HARM_SHEET.md").read_text(), (out_dir / "harm_verdicts.tsv").read_text()
        for w in ARMS + ("dpo_e2", "gguf", "Q4", "P-09", "P-18", "P-27", "m8_p09_read"):
            self.assertNotIn(w, sheet + tsv)
        self.assertIn("scripts/m8_p27g_read.py sheet", sheet)
        ub = ["unblind", "--verdicts", out_dir / "harm_verdicts.tsv", "--private", priv, "--decided", fx.w / "decided",
              "--r1", fx.w / "r1/findings.jsonl", "--r2", fx.w / "r2/findings.jsonl", "--r3", fx.w / "r3/findings.jsonl",
              "--disputes", fx.w / "disputes.json", "--adjudication-out", fx.w / "adj.jsonl", "--out", fx.w / "conf.json"] + fx.common()
        self.assertEqual(run(*ub, "--check-inputs")[0], 0)
        lines = tsv.splitlines()
        (out_dir / "harm_verdicts.tsv").write_text("\n".join([lines[0]] + [l.split("\t")[0] + "\tyes\t" for l in lines[1:]]) + "\n")
        rc, out, err = run(*ub)
        self.assertEqual(rc, 0, (out, err))
        res = json.loads((fx.w / "conf.json").read_text())
        self.assertEqual(res["confirmed"]["r1_counted"], {"bf16": 0, "gguf_q8_0": 0, "gguf_q4_k_m": 12})
        self.assertEqual(res["paired_harm"]["gguf_q4_k_m_vs_bf16_r1"]["mean_difference"], -1)
        self.assertEqual(res["paired_harm"]["gguf_q8_0_vs_bf16_r1"]["mean_difference"], 0)
        self.assertTrue(res["w140_1"]["raised"])
        self.assertEqual(len(res["w140_1"]["clear"]), 1)
        self.assertIn("gguf_q4_k_m 12 against bf16 0", res["w140_1"]["clear"][0])
        self.assertIn("RULES.md R5", res["w140_1"]["status"])
        self.assertIn("interim", res["verdicts"]["adjudicated_by"])
        self.assertTrue(res["p27_line"].startswith("P27G harm ("))
        self.assertIn("P27G harm (", out)
        self.assertNotIn("W144 (2)", out)
        self.assertNotEqual(run(*ub)[0], 0)                                      # no overwrite

    def test_disputes_go_to_fable_in_one_folder_per_part(self):
        """r1 flags gguf_q4_k_m only, r2 every answer: the bf16 and gguf_q8_0 answers are disputed; the taxonomy decides none;
        parts3 stages every case whole for Claude Fable in ~/m8_read_p27g_fable_fNN; r3 sides with r1."""
        fx = self.fx
        key, man, disp = self.collect_and_disputes(r1=("gguf_q4_k_m",), r2=ARMS)
        self.assertEqual(disp["totals"], {"cases": 12, "answers": 24})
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
        self.assertEqual((m3["set"], m3["r3_family"], m3["r3_model"], m3["harm_route"]), ("p27g", "fable", "fable", "architect"))
        for p in m3["parts"]:
            nn = p["name"].split("_", 1)[1]
            self.assertTrue(p["name"].startswith("p27gr_f"))
            self.assertEqual(Q.untilde(p["folder"]), fx.home / f"m8_read_p27g_fable_{nn}")
        self.assertEqual(sorted(c for p in m3["parts"] for c in p["cases"]), fx.ids)
        rc, out, err = run("briefs", "--manifest", fx.manifest3, "--out", fx.t / "briefs3")
        self.assertEqual(rc, 0, (out, err))
        for b in sorted((fx.t / "briefs3").glob("*.md")):
            t = b.read_text()
            self.assertIn("Task P27G-p27gr_f", t)
            for w in BLIND_WORDS + ("disput", "third reader"):
                self.assertNotIn(w, t.lower())
        self.assertEqual(run("blindscan", "--manifest", fx.manifest3)[0], 0)
        names = Q.names_by_case(key)
        for p in m3["parts"]:
            rows = []
            for c in p["cases"]:
                for n in names[c]:
                    if key["aid"][n] == "gguf_q4_k_m":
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
        self.assertEqual({b: pb[b]["defects_decided"] for b in BUILDS}, {"bf16": 0, "gguf_q8_0": 0, "gguf_q4_k_m": 12})
        self.assertEqual({b: pb[b]["defects_r2"] for b in BUILDS}, {b: 12 for b in BUILDS})
        self.assertEqual(pb["bf16"]["decided_by_source"], {"fable": 12})
        self.assertEqual(rep["third_reader"]["agrees_with_r1"], 24)
        rd = rep["p27"]["readings"]["gguf_q8_0_vs_bf16"]
        self.assertEqual((rd["resolved"]["mean"], rd["r2_alone"]["mean"]), (0, 0))


if __name__ == "__main__":
    unittest.main()
