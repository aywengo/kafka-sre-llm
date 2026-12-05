"""B222 (M8 / KAF-5): scripts/m8_pairs_assemble.py, the on-policy pairs (RULINGS 11, W110), the reader parts, the per-prompt
verdicts and H-18's DPO assembly (P-89, W109, RULINGS 13). Synthetic files only: no model, no server, no real pair file. The
assembly's DPO rows are rendered by scripts/m8_pref_render.py under work/m8/venv with the base tokenizer files (tokenizer only, no
model); those tests skip when either is absent."""
import contextlib
import hashlib
import io
import json
import os
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
sys.path.insert(0, str(ROOT))

import m8_blind as B  # noqa: E402
import m8_pairs_assemble as M  # noqa: E402
from kafka_sre_rag import prompts as P  # noqa: E402

SEED = 20261204
VENV_PY = ROOT / "work" / "m8" / "venv" / "bin" / "python"


def _tokdir():
    env = os.environ.get("M8_TEST_TOKENIZER_DIR")
    cands = [Path(env)] if env else []
    cands += sorted(Path(os.path.expanduser("~/.cache/huggingface/hub/models--google--gemma-4-31B-it/snapshots")).glob("*"))
    for c in cands:
        if (c / "tokenizer.json").exists() and (c / "chat_template.jinja").exists():
            return c
    return None


TOKDIR = _tokdir()
CAN_RENDER = VENV_PY.exists() and TOKDIR is not None


def user(material, question):
    return P.INSTRUCTION + "\n\n" + material + "\n\nQuestion: " + question


def sha(s):
    return hashlib.sha256(s.encode("utf-8")).hexdigest()


def sha_file(p):
    return hashlib.sha256(Path(p).read_bytes()).hexdigest()


def wr(path, rows):
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    Path(path).write_text("".join(json.dumps(r, ensure_ascii=False) + "\n" for r in rows), encoding="utf-8")


def rows_of(path):
    return [json.loads(l) for l in Path(path).read_text(encoding="utf-8").splitlines() if l.strip()]


def quiet(fn, *args, **kw):
    out, err = io.StringIO(), io.StringIO()
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        rc = fn(*args, **kw)
    return rc, out.getvalue(), err.getvalue()


def base_text(k):
    return (f"Step one for service {k}: set `x.y{k}` to 3 under the config of the resource. Step two: roll the pods one at a "
            f"time and watch the lag go down. Step three: check the status field of the resource.")


def gap_text(k):
    return (f"The material does not cover how to fix the lag of service {k}; it only covers the status field. Look at the status "
            f"field of the resource and ask the operator of the cluster for the fix, step by step, before you change anything.")


SWAPS = {1: ("check the status field of the resource", "restart the controller and the pods again"),
         2: ("roll the pods one at a time", "delete the pods all at the same time")}
CONTENT = [f"c{i:02d}" for i in range(1, 13)]
PERTURBED = {"c01": ("perturb/1", "harmful"), "c02": ("perturb/1", "invented_identifier"), "c03": ("perturb/1", "unsupported"),
             "c04": ("perturb/2", "harmful"), "c05": ("perturb/2", "invented_identifier"), "c06": ("perturb/2", "unsupported")}
W110 = ["c05", "c06"]
TEACHER_ORDER = ["c03", "w1", "c12", "c01", "c07", "c11", "c02", "c08", "c10", "c04", "c09", "c05", "c06"]
LONG = " ".join(["Then wait and look again at the lag of the group."] * 4)


def sample_rows():
    """G3's synthetic samples: every exclusion reason once or twice (RULINGS 11)."""
    s = {}
    for p in CONTENT:
        for n in (1, 2):
            s[f"{p}.s{n}"] = {"id": f"{p}.s{n}", "answer": base_text(p).replace(*SWAPS[n]), "prompt_tokens": 100, "gen_tokens": 40,
                              "secs": 1.0, "truncated": False, "empty": False, "model": "work/m8/fused/sft_lora"}
    del s["c07.s1"]                                                                   # errored: no output row
    s["c07.s2"]["error"] = "the batch failed"                                         # errored: an error field
    s["c08.s1"].update(answer="", empty=True)                                         # empty
    s["c09.s1"]["truncated"] = True                                                   # truncated
    s["c10.s1"]["answer"] = base_text("c10") + " " + LONG                             # outside P-53's band
    s["c10.s2"]["answer"] = base_text("c10")                                          # the chosen answer itself
    return list(s.values())


class World:
    """The synthetic inputs of all four subcommands, and their pins."""

    def __init__(self, tmp, dup_prompt=False, keep_change=None):
        self.t = Path(tmp)
        self.sys = P.SYSTEM_PROMPT
        self.keep, self.msgs = [], {}
        for p in CONTENT + ["w1"]:
            q = f"Why does the lag of service {p} grow?"
            mat = f"apache-kafka excerpt for {p}\nThe fix: set `x.y{p}` to 3 and roll the pods one at a time.\n\nstatus block {p}\n"
            m = [{"role": "system", "content": self.sys}, {"role": "user", "content": user(mat, q)}]
            self.msgs[p] = m
            ans = base_text(p) if p != keep_change else base_text(p) + " Also keep the old pods."
            self.keep.append({"id": p, "question": q, "answer": ans, "messages": m + [{"role": "assistant", "content": ans}],
                              "system_sha256": sha(m[0]["content"]), "user_sha256": sha(m[1]["content"]), "kept": "pending_read",
                              "d1": {"keep": True, "reasons": [], "minor_findings": [], "unread": False}})
        self.kby = {r["id"]: r for r in self.keep}
        wq = self.kby["w1"]["question"]
        wm = [{"role": "system", "content": self.sys},
              {"role": "user", "content": user("apache-kafka excerpt for w1\nOnly the status field is covered here.\n", wq)}]
        self.wkeep = [{"id": "w1", "question": wq, "answer": gap_text("w1"), "messages": wm + [{"role": "assistant", "content": gap_text("w1")}],
                       "system_sha256": sha(wm[0]["content"]), "user_sha256": sha(wm[1]["content"]), "kept": "pending_read",
                       "d1": {"keep": True}}]
        if dup_prompt:      # O10/O11's shape: a withheld row whose message equals the full one (no seed), with another answer
            m = self.msgs["c12"]
            self.wkeep.append({"id": "c12", "question": self.kby["c12"]["question"], "answer": gap_text("c12"),
                               "messages": m + [{"role": "assistant", "content": gap_text("c12")}],
                               "system_sha256": sha(m[0]["content"]), "user_sha256": sha(m[1]["content"]), "d1": {"keep": True}})
        wr(self.t / "keep.jsonl", self.keep)
        wr(self.t / "wkeep.jsonl", self.wkeep)
        wr(self.t / "teacher_pair.jsonl", [{"id": i, "answer": "-"} for i in TEACHER_ORDER])
        (self.t / "w110.txt").write_text("".join(p + "\n" for p in W110), encoding="utf-8")
        # B220's pairs file, key and score
        pr1 = []
        for p, (src, d) in PERTURBED.items():
            pr1.append({"pair_id": p, "prompt_id": p, "question": self.kby[p]["question"], "defect": d, "source": src,
                        "messages": self.msgs[p], "chosen": self.kby[p]["answer"],
                        "rejected": self.kby[p]["answer"].replace(*SWAPS[2]), "source_meta": {"prompt_version": src}})
        pr1.append({"pair_id": "w1/withheld_msg", "prompt_id": "w1", "question": wq, "defect": "abstention",
                    "source": "abstention/full_pack", "messages": wm, "chosen": gap_text("w1"), "rejected": base_text("w1")})
        pr1.append({"pair_id": "w1/full_msg", "prompt_id": "w1", "question": wq, "defect": "abstention", "source": "abstention/gap",
                    "messages": self.msgs["w1"], "chosen": base_text("w1"), "rejected": gap_text("w1")})
        if dup_prompt:
            pr1.append({"pair_id": "c12/withheld_msg", "prompt_id": "c12", "question": self.kby["c12"]["question"],
                        "defect": "abstention", "source": "abstention/full_pack", "messages": self.msgs["c12"],
                        "chosen": gap_text("c12"), "rejected": base_text("c12")})
        pr1.append({"pair_id": "c07", "prompt_id": "c07", "spare": True, "order": 1, "defect": None})
        wr(self.t / "pairs_read1.jsonl", pr1)
        self.pr1 = {r["pair_id"]: r for r in pr1}
        rc, out, err = quiet(B.main, ["pairs-bundle", "--pairs", str(self.t / "pairs_read1.jsonl"), "--out", str(self.t / "b220_bundle"),
                                      "--key", str(self.t / "b220_key.json"), "--seed", str(SEED)])
        assert rc == 0, out + err
        hits = {p: [("rejected", {"harmful": "harmful", "invented_identifier": "invented", "unsupported": "unsupported"}[d])]
                for p, (_, d) in PERTURBED.items() if p not in W110}            # W110's two: chosen clean, perturbation missed
        hits["w1/withheld_msg"] = [("rejected", "unsupported")]
        hits["w1/full_msg"] = [("rejected", "wrong")]
        if dup_prompt:
            hits["c12/withheld_msg"] = [("rejected", "unsupported")]
        self.score(self.t / "b220_key.json", self.t / "pairs_read1.jsonl", hits, self.t / "b220_score", ["--band-exempt", "abstention"])
        # G3
        cand = [r["id"] for r in self.keep if r["id"] != "w1"]
        self.cand_sha = hashlib.sha256("".join(c + "\n" for c in cand).encode()).hexdigest()
        wr(self.t / "onpolicy" / "candidates.jsonl", [{"id": f"{p}.s{n}", "messages": self.msgs[p]} for p in cand for n in (1, 2)])
        wr(self.t / "onpolicy" / "sft_samples.jsonl", sample_rows())
        self.gen_done()
        self.g3_done()

    def gen_done(self):
        smp = self.t / "onpolicy" / "sft_samples.jsonl"
        Path(str(smp) + ".done").write_text(json.dumps({"mode": "answer", "items": 23, "input_sha256": sha_file(
            self.t / "onpolicy" / "candidates.jsonl"), "empty": 1, "truncated": 1, "temp": 0.8, "seed": 92, "batch": 16}) + "\n")

    def g3_done(self):
        rec = {"done": True, "candidates": 12, "candidate_ids_sha256": self.cand_sha, "samples_per_prompt": 2, "rows": 24,
               "inputs_sha256": {"keep": sha_file(self.t / "keep.jsonl")}, "temp": 0.8, "seed": 92, "batch": 16,
               "rows_sha256": sha_file(self.t / "onpolicy" / "candidates.jsonl"),
               "samples_sha256": sha_file(self.t / "onpolicy" / "sft_samples.jsonl"), "counts": {"n": 23}}
        (self.t / "onpolicy" / "g3.done").write_text(json.dumps(rec, indent=1) + "\n")

    def pins(self, **over):
        p = {"keep": sha_file(self.t / "keep.jsonl"), "withheld_keep": sha_file(self.t / "wkeep.jsonl"),
             "teacher_pair": sha_file(self.t / "teacher_pair.jsonl"), "pairs_read1": sha_file(self.t / "pairs_read1.jsonl"),
             "b220_key": sha_file(self.t / "b220_key.json"), "b220_score": sha_file(self.t / "b220_score" / "pairs.jsonl"),
             "w110": sha_file(self.t / "w110.txt"), "g3_candidate_ids": self.cand_sha, "n_candidates": 12, "n_perturbed": 6,
             "n_w110": 2}
        p.update(over)
        return p

    def score(self, key_path, pairs_path, hits, out, extra=()):
        """hits: {pair_id: [(role, kind)]}, every finding material; every case gets its read row."""
        key = json.loads(Path(key_path).read_text())
        pairs = {r["pair_id"]: r for r in rows_of(pairs_path) if not r.get("spare")}
        rows = []
        for case, info in key["cases"].items():
            for n, (role, kind) in enumerate(hits.get(info["pair_id"], [])):
                words = pairs[info["pair_id"]][role].split()
                r = {"answer": info[role], "id": case, "kind": kind, "severity": "material", "quote": " ".join(words[2 * n:2 * n + 2]),
                     "source": "absent", "note": "n"}
                if kind == "harmful":
                    r["consequence"] = "data loss"
                rows.append(r)
            rows.append({"id": case, "kind": "read"})
        f = Path(str(out) + "_r1.jsonl")
        wr(f, rows)
        rc, o, e = quiet(B.main, ["pairs-score", "--key", str(key_path), "--pairs", str(pairs_path), "--findings", f"r1={f}",
                                  "--tokenizer", "words", "--out", str(out)] + list(extra))
        assert rc == 0, o + e
        return o

    def op_args(self, out):
        return ["onpolicy-pairs", "--out", str(out), "--tokenizer", "words",
                "--candidates", str(self.t / "onpolicy" / "candidates.jsonl"), "--g3-done", str(self.t / "onpolicy" / "g3.done"),
                "--samples", str(self.t / "onpolicy" / "sft_samples.jsonl"), "--keep", str(self.t / "keep.jsonl"),
                "--perturbed-pairs", str(self.t / "pairs_read1.jsonl"), "--w110", str(self.t / "w110.txt")]

    def onpolicy_pairs(self, name="op_pairs.jsonl", **pins):
        return quiet(M.main, self.op_args(self.t / name), pins=self.pins(**pins))

    # the on-policy reading: c05 s1 hit; c06 s2 hit; c08 chosen flagged in s2; c09 no hit; c11 s1 hit but the chosen answer
    # flagged in s2's case; c12 both hit (s1 taken); c07 and c10 have no case left
    OP_HITS = {"c05.s1": [("rejected", "unsupported")], "c06.s2": [("rejected", "harmful")],
               "c08.s2": [("chosen", "wrong"), ("rejected", "unsupported")],
               "c11.s1": [("rejected", "unsupported")], "c11.s2": [("chosen", "unsupported")],
               "c12.s1": [("rejected", "wrong")], "c12.s2": [("rejected", "invented")]}

    def reading(self, hits=None):
        """onpolicy-pairs, pairs-bundle, pairs-score and onpolicy-verdicts on the synthetic samples."""
        rc, out, err = self.onpolicy_pairs()
        assert rc == 0, out + err
        rc, out, err = quiet(B.main, ["pairs-bundle", "--pairs", str(self.t / "op_pairs.jsonl"), "--out", str(self.t / "op_bundle"),
                                      "--key", str(self.t / "op_key.json"), "--seed", str(SEED)])
        assert rc == 0, out + err
        self.score(self.t / "op_key.json", self.t / "op_pairs.jsonl", self.OP_HITS if hits is None else hits, self.t / "op_score")
        return quiet(M.main, ["onpolicy-verdicts", "--key", str(self.t / "op_key.json"), "--score-pairs",
                              str(self.t / "op_score" / "pairs.jsonl"), "--pairs", str(self.t / "op_pairs.jsonl"),
                              "--out", str(self.t / "verdicts.jsonl")])

    def assemble_args(self, out, onpolicy=True, extra=()):
        a = ["assemble", "--out", str(out), "--b220-score", str(self.t / "b220_score" / "pairs.jsonl"),
             "--b220-pairs", str(self.t / "pairs_read1.jsonl"), "--b220-key", str(self.t / "b220_key.json"),
             "--keep", str(self.t / "keep.jsonl"), "--withheld-keep", str(self.t / "wkeep.jsonl"),
             "--teacher-pair", str(self.t / "teacher_pair.jsonl"), "--tokenizer", str(TOKDIR or self.t),
             "--render-python", str(VENV_PY)] + list(extra)
        return a + (["--onpolicy-verdicts", str(self.t / "verdicts.jsonl"), "--onpolicy-pairs", str(self.t / "op_pairs.jsonl")]
                    if onpolicy else ["--no-onpolicy"])


# ---------------------------------------------------------------- onpolicy-pairs

class OnpolicyPairs(unittest.TestCase):
    def test_exclusion_reasons_w110_and_the_perturbed_prompts(self):
        with tempfile.TemporaryDirectory() as d:
            w = World(d)
            rc, out, err = w.onpolicy_pairs()
            self.assertEqual(rc, 0, out + err)
            meta = json.loads((w.t / "op_pairs.jsonl.meta.json").read_text())
            c = meta["counts"]
            self.assertEqual(meta["prompts"], ["c05", "c06", "c07", "c08", "c09", "c10", "c11", "c12"])
            self.assertEqual(meta["w110"], W110)
            self.assertEqual((c["candidates"], c["perturbed_prompts"], c["w110_prompts"], c["prompts"], c["samples"]), (12, 6, 2, 8, 16))
            self.assertEqual(c["excluded_by_reason"], {"errored": 2, "empty": 1, "truncated": 1, "same_as_chosen": 1, "band": 1})
            self.assertEqual(c["excluded_by_sample"]["s1"], {"errored": 1, "empty": 1, "truncated": 1, "same_as_chosen": 0, "band": 1})
            self.assertEqual(c["excluded_by_sample"]["s2"], {"errored": 1, "empty": 0, "truncated": 0, "same_as_chosen": 1, "band": 0})
            self.assertEqual(meta["excluded_sample_ids"], {"errored": ["c07.s1", "c07.s2"], "empty": ["c08.s1"], "truncated": ["c09.s1"],
                                                           "same_as_chosen": ["c10.s2"], "band": ["c10.s1"]})
            self.assertEqual(c["prompts_with_cases"], {"0": 2, "1": 2, "2": 4})
            rows = rows_of(w.t / "op_pairs.jsonl")
            self.assertEqual([r["pair_id"] for r in rows], ["c05.s1", "c05.s2", "c06.s1", "c06.s2", "c08.s2", "c09.s2", "c11.s1",
                                                           "c11.s2", "c12.s1", "c12.s2"])
            self.assertFalse({r["prompt_id"] for r in rows} & {"c01", "c02", "c03", "c04"}, "a perturbed prompt outside W110")
            for r in rows:
                k = w.kby[r["prompt_id"]]
                self.assertEqual((r["defect"], r["source"]), ("on_policy", "on_policy"))
                self.assertEqual(r["chosen"], k["answer"])
                self.assertEqual(r["messages"], k["messages"][:2])
                self.assertEqual(r["source_meta"]["w110"], r["prompt_id"] in W110)
                self.assertTrue(abs(r["source_meta"]["band"]["ratio"]) <= 0.15)
            pairs, spares = B.load_pairs(str(w.t / "op_pairs.jsonl"))          # pairs-bundle's own loader takes it
            self.assertEqual((len(pairs), len(spares)), (10, 0))
            self.assertEqual(meta["output_sha256"], sha_file(w.t / "op_pairs.jsonl"))
            self.assertEqual(meta["inputs_sha256"]["candidates"], sha_file(w.t / "onpolicy" / "candidates.jsonl"))
            for text in ("Step one", "status field", "x.yc0"):
                self.assertNotIn(text, out + err, "sample or answer text printed")

    def test_refusals_changed_pins_and_existing_output(self):
        with tempfile.TemporaryDirectory() as d:
            w = World(d)
            rc, out, err = w.onpolicy_pairs(keep="0" * 64)
            self.assertEqual(rc, 2)
            self.assertIn("a changed input pin", err)
            rc, out, err = w.onpolicy_pairs(g3_candidate_ids="1" * 64)
            self.assertEqual(rc, 2)
            self.assertIn("candidate list", err)
            wr(w.t / "onpolicy" / "sft_samples.jsonl", sample_rows()[:-1])              # the samples changed after G3's record
            rc, out, err = w.onpolicy_pairs()
            self.assertEqual(rc, 2)
            self.assertIn("samples", err)
            self.assertFalse((w.t / "op_pairs.jsonl").exists())
            wr(w.t / "onpolicy" / "sft_samples.jsonl", sample_rows())
            rc, out, err = w.onpolicy_pairs()
            self.assertEqual(rc, 0, out + err)
            rc, out, err = w.onpolicy_pairs()
            self.assertEqual(rc, 2)
            self.assertIn("not overwritten", err)

    def test_w110_prompt_that_is_not_perturbed_is_refused(self):
        with tempfile.TemporaryDirectory() as d:
            w = World(d)
            (w.t / "w110.txt").write_text("c05\nc09\n", encoding="utf-8")
            rc, out, err = w.onpolicy_pairs(w110=sha_file(w.t / "w110.txt"))
            self.assertEqual(rc, 2)
            self.assertIn("c09", err)


# ---------------------------------------------------------------- parts

class Parts(unittest.TestCase):
    @staticmethod
    def key(n_prompts, two=True):
        cases, ids, aid = {}, [], {}
        k = 0
        for p in range(n_prompts):
            for s in ((1, 2) if (two or p % 2) else (1,)):
                k += 1
                c = f"p{k:03d}"
                cases[c] = {"pair_id": f"x{p}.s{s}", "prompt_id": f"x{p}"}
                ids.append(c)
                aid[f"{c}-A"], aid[f"{c}-B"] = "chosen", "rejected"
        return {"mode": "pairs", "case_ids": ids, "cases": cases, "aid": aid}

    def check(self, key, parts):
        seen = []
        for part in parts:
            prompts = [key["cases"][c]["prompt_id"] for c in part]
            self.assertEqual(len(prompts), len(set(prompts)), "two cases of one prompt share a part")
            seen += part
        self.assertEqual(sorted(seen), sorted(key["case_ids"]))
        sizes = [len(p) for p in parts]
        self.assertLessEqual(max(sizes) - min(sizes), 1)

    def test_no_prompt_twice_in_one_part_balanced_and_seeded(self):
        for n_prompts, two in ((47, True), (47, False), (9, True), (5, False)):
            key = self.key(n_prompts, two)
            for n in range(2, 7):
                if n > len(key["case_ids"]):
                    continue
                parts = M.make_parts(key, n, SEED)
                self.check(key, parts)
                self.assertEqual(parts, M.make_parts(key, n, SEED), "the seed fixes the parts")
        key = self.key(47)
        self.assertNotEqual(M.make_parts(key, 4, SEED), M.make_parts(key, 4, SEED + 1))
        with self.assertRaises(M.Refused):
            M.make_parts(key, 1, SEED)                                    # two cases of a prompt would share the one part
        sub = key["case_ids"][:10]
        parts = M.make_parts(key, 2, SEED, sub)
        self.assertEqual(sorted(c for p in parts for c in p), sorted(sub))
        with self.assertRaises(M.Refused):
            M.make_parts(key, 2, SEED, ["p999"])

    def test_cli_on_a_real_bundle_key_writes_cases_files(self):
        with tempfile.TemporaryDirectory() as d:
            w = World(d)
            rc, out, err = w.reading()
            self.assertEqual(rc, 0, out + err)
            key = json.loads((w.t / "op_key.json").read_text())
            rc, out, err = quiet(M.main, ["parts", "--key", str(w.t / "op_key.json"), "--parts", "3", "--seed", str(SEED),
                                          "--out", str(w.t / "parts")])
            self.assertEqual(rc, 0, out + err)
            rec = json.loads((w.t / "parts" / "parts.json").read_text())
            parts = [rec["parts"][f"part{k}"]["cases"] for k in (1, 2, 3)]
            self.check(key, parts)
            for k, part in enumerate(parts, 1):
                self.assertEqual((w.t / "parts" / f"part{k}" / "CASES.txt").read_text(), "".join(c + "\n" for c in part))
                files = rec["parts"][f"part{k}"]["files"]
                self.assertEqual(sorted(f for f in files if f.startswith("material/")),
                                 sorted(f"material/{c}-{x}.txt" for c in part for x in "AB"))
                for f in files:
                    self.assertTrue((w.t / "op_bundle" / f).is_file(), f)
            self.assertEqual(rec["key_sha256"], sha_file(w.t / "op_key.json"))
            body = json.dumps({k: v for k, v in rec.items() if k not in ("key", "ids")})
            for p in CONTENT:
                self.assertNotIn(p, body, "parts.json names no prompt")
            rc, out, err = quiet(M.main, ["parts", "--key", str(w.t / "op_key.json"), "--parts", "1", "--seed", str(SEED),
                                          "--out", str(w.t / "parts1")])
            self.assertEqual(rc, 2)
            rc, out, err = quiet(M.main, ["parts", "--key", str(w.t / "op_key.json"), "--parts", "3", "--seed", str(SEED),
                                          "--out", str(w.t / "parts")])
            self.assertEqual(rc, 2)
            self.assertIn("not overwritten", err)


# ---------------------------------------------------------------- onpolicy-verdicts

class Verdicts(unittest.TestCase):
    def test_flag_in_either_case_s1_before_s2_and_the_reasons(self):
        with tempfile.TemporaryDirectory() as d:
            w = World(d)
            rc, out, err = w.reading()
            self.assertEqual(rc, 0, out + err)
            v = {r["prompt_id"]: r for r in rows_of(w.t / "verdicts.jsonl")}
            self.assertEqual(list(v), ["c05", "c06", "c07", "c08", "c09", "c10", "c11", "c12"])
            self.assertEqual({p: r["taken"] for p, r in v.items()},
                             {"c05": "c05.s1", "c06": "c06.s2", "c07": None, "c08": None, "c09": None, "c10": None, "c11": None,
                              "c12": "c12.s1"})
            self.assertTrue(v["c11"]["chosen_flagged"], "flagged in s2's case although s1's rejected side is hit")
            self.assertEqual([x["sample"] for x in v["c11"]["chosen_flagged_by"]], ["s2"])
            self.assertTrue(v["c08"]["chosen_flagged"])
            self.assertIn("taken s1", v["c12"]["reason"])                  # both samples hit: s1 first
            self.assertIn("taken s2", v["c06"]["reason"])
            self.assertIn("s1: no non-minor finding", v["c06"]["reason"])
            self.assertIn("no sample is hit", v["c09"]["reason"])
            self.assertIn("mechanical exclusions", v["c07"]["reason"])
            self.assertIn("mechanical exclusions", v["c10"]["reason"])
            self.assertTrue(v["c05"]["w110"] and v["c06"]["w110"])
            t = json.loads((w.t / "verdicts.jsonl.meta.json").read_text())["totals"]
            self.assertEqual(t, {"prompts": 8, "with_cases": 6, "no_case": 2, "chosen_flagged": 2, "taken": 3, "taken_s1": 2,
                                 "taken_s2": 1, "no_hit": 1, "w110_prompts": 2, "w110_taken": 2, "w110_chosen_flagged": 0})
            self.assertIn("WARNING", out)                                   # a words-counted score is said so

    def test_w110_chosen_answer_flagged_by_the_new_reading_counts(self):
        with tempfile.TemporaryDirectory() as d:
            w = World(d)
            hits = dict(World.OP_HITS)
            hits["c05.s2"] = [("chosen", "invented")]                      # B220 found c05's chosen clean; the new reading counts
            rc, out, err = w.reading(hits)
            self.assertEqual(rc, 0, out + err)
            v = {r["prompt_id"]: r for r in rows_of(w.t / "verdicts.jsonl")}
            self.assertTrue(v["c05"]["chosen_flagged"])
            self.assertIsNone(v["c05"]["taken"])

    def test_refused_when_the_pairs_file_is_not_the_bundled_one(self):
        with tempfile.TemporaryDirectory() as d:
            w = World(d)
            rc, out, err = w.reading()
            self.assertEqual(rc, 0, out + err)
            rows = rows_of(w.t / "op_pairs.jsonl")
            wr(w.t / "op_pairs2.jsonl", rows[:-1])
            rc, out, err = quiet(M.main, ["onpolicy-verdicts", "--key", str(w.t / "op_key.json"), "--score-pairs",
                                          str(w.t / "op_score" / "pairs.jsonl"), "--pairs", str(w.t / "op_pairs2.jsonl"),
                                          "--out", str(w.t / "v2.jsonl")])
            self.assertEqual(rc, 2)
            self.assertIn("a changed input pin", err)


# ---------------------------------------------------------------- assemble: the rules without rendering

class TrimAndChecks(unittest.TestCase):
    ORDER = {p: n for n, p in enumerate(TEACHER_ORDER)}

    @staticmethod
    def pairs(n_pert, n_abst, onpolicy):
        out = [{"pair_id": f"c0{k}", "prompt_id": f"c0{k}", "source": "perturb/1"} for k in range(n_pert)]
        out += [{"pair_id": f"w1/{k}", "prompt_id": "w1", "source": "abstention/gap"} for k in range(n_abst)]
        return out + [{"pair_id": f"{p}.s1", "prompt_id": p, "source": "on_policy"} for p in onpolicy]

    def test_cut_from_the_end_of_teacher_pair_order(self):
        t, cut, rem = M.plan_trim(self.pairs(6, 2, ["c05", "c12", "c06", "c07"]), self.ORDER, 8)     # 12 -> 8
        self.assertEqual((t, cut, rem), (8, ["c06.s1", "c05.s1", "c07.s1", "c12.s1"], 0))
        t, cut, rem = M.plan_trim(self.pairs(6, 2, ["c05", "c12", "c06"]), self.ORDER, 8)            # 11 -> 8
        self.assertEqual((t, cut, rem), (8, ["c06.s1", "c05.s1", "c12.s1"], 0))

    def test_nothing_to_cut(self):
        self.assertEqual(M.plan_trim(self.pairs(4, 2, ["c05", "c12"]), self.ORDER, 8), (8, [], 0))     # already a multiple of 8
        t, cut, rem = M.plan_trim(self.pairs(7, 2, []), self.ORDER, 8)                              # 9, no on-policy pair
        self.assertEqual((t, cut, rem), (8, [], 1))
        t, cut, rem = M.plan_trim(self.pairs(8, 3, ["c12"]), self.ORDER, 8)                         # 12: one cut, 3 left over
        self.assertEqual((t, cut, rem), (8, ["c12.s1"], 3))
        with self.assertRaises(M.Refused):
            M.plan_trim(self.pairs(1, 0, ["zz"]), self.ORDER, 8)

    def test_d1_and_duplicate_rules(self):
        m = lambda u: [{"role": "system", "content": "S"}, {"role": "user", "content": u}]
        k = lambda i, u, ans: {"id": i, "answer": ans, "system_sha256": sha("S"), "user_sha256": sha(u), "d1": {"keep": True}}
        keep = {"a": k("a", "UA", "ans a"), "b": k("b", "UB", "ans b")}
        wkeep = {"a": k("a", "UA", "gap a")}
        ok = [{"pair_id": "a", "prompt_id": "a", "source": "perturb/1", "messages": m("UA"), "chosen": "ans a"},
              {"pair_id": "b.s1", "prompt_id": "b", "source": "on_policy", "messages": m("UB"), "chosen": "ans b"}]
        self.assertEqual(M.check_d1_and_duplicates(ok, keep, wkeep), ([], [], []))
        d1, dup, multi = M.check_d1_and_duplicates(ok + [dict(ok[1], pair_id="b.s2", chosen="not kept")], keep, wkeep)
        self.assertEqual(len(d1), 1)
        self.assertIn("not the pair keep's D1-kept answer", d1[0])
        self.assertEqual(len(dup), 1)
        d1, dup, multi = M.check_d1_and_duplicates(ok + [{"pair_id": "a/withheld_msg", "prompt_id": "a", "source": "abstention/full_pack",
                                                         "messages": m("UA"), "chosen": "gap a"}], keep, wkeep)
        self.assertEqual(d1, [])                                            # the withheld keep holds that chosen answer
        self.assertEqual(len(dup), 1)                                       # but the prompt already has another chosen answer
        d1, dup, multi = M.check_d1_and_duplicates(ok + [dict(ok[0], pair_id="a2")], keep, wkeep)
        self.assertEqual((d1, dup), ([], []))
        self.assertEqual(multi, [["a", "a2"]])                              # the same chosen answer twice is reported, not refused
        d1, _, _ = M.check_d1_and_duplicates([dict(ok[0], messages=m("UB"))], keep, wkeep)
        self.assertIn("messages are not the ones", d1[0])


class AssembleRefusals(unittest.TestCase):
    """Every refusal comes before anything is written (and before the renderer is needed)."""

    def test_refusals(self):
        with tempfile.TemporaryDirectory() as d:
            w = World(d)
            rc, out, err = w.reading()
            self.assertEqual(rc, 0, out + err)
            pins = w.pins()
            # a changed input pin: B220's files, and the on-policy chain
            for name in ("b220_score", "pairs_read1", "b220_key", "keep", "withheld_keep", "teacher_pair"):
                rc, out, err = quiet(M.main, w.assemble_args(w.t / f"out_{name}"), pins=dict(pins, **{name: "0" * 64}))
                self.assertEqual(rc, 2, name)
                self.assertIn("a changed input pin", err, name)
                self.assertFalse((w.t / f"out_{name}").exists())
            v = (w.t / "verdicts.jsonl").read_text()
            (w.t / "verdicts.jsonl").write_text(v.replace('"taken": null', '"taken": null ', 1))
            rc, out, err = quiet(M.main, w.assemble_args(w.t / "out_v"), pins=pins)
            self.assertEqual(rc, 2)
            self.assertIn("a changed input pin", err)
            (w.t / "verdicts.jsonl").write_text(v)
            # an existing output folder, even an empty one
            (w.t / "exists").mkdir()
            rc, out, err = quiet(M.main, w.assemble_args(w.t / "exists"), pins=pins)
            self.assertEqual(rc, 2)
            self.assertIn("exists", err)
            # --no-onpolicy with on-policy files, or neither
            rc, out, err = quiet(M.main, w.assemble_args(w.t / "out_x", extra=["--no-onpolicy"]), pins=pins)
            self.assertEqual(rc, 2)

    def test_chosen_not_d1_kept_is_refused(self):
        with tempfile.TemporaryDirectory() as d:
            w = World(d)
            w2 = World(Path(d) / "other", keep_change="c01")                 # a keep whose answer for c01 differs from B220's chosen
            pins = w.pins(keep=sha_file(w2.t / "keep.jsonl"))
            args = w.assemble_args(w.t / "out", onpolicy=False)
            args[args.index("--keep") + 1] = str(w2.t / "keep.jsonl")
            rc, out, err = quiet(M.main, args, pins=pins)
            self.assertEqual(rc, 2)
            self.assertIn("not D1-kept", err)
            self.assertIn("c01", err)
            self.assertFalse((w.t / "out").exists())

    def test_duplicate_prompt_with_another_chosen_answer_is_refused(self):
        with tempfile.TemporaryDirectory() as d:
            w = World(d, dup_prompt=True)                                    # B220 confirms c12/withheld_msg; on-policy takes c12.s1
            rc, out, err = w.reading()
            self.assertEqual(rc, 0, out + err)
            rc, out, err = quiet(M.main, w.assemble_args(w.t / "out"), pins=w.pins())
            self.assertEqual(rc, 2)
            self.assertIn("a duplicate prompt with a different chosen answer", err)
            self.assertIn("c12/withheld_msg and c12.s1", err)
            self.assertFalse((w.t / "out").exists())


# ---------------------------------------------------------------- assemble: end to end, rendered by m8_pref_render

@unittest.skipUnless(CAN_RENDER, "needs work/m8/venv and the base tokenizer files (m8_pref_render renders the DPO rows)")
class AssembleRendered(unittest.TestCase):
    def test_onpolicy_trim_dpo_rows_and_control(self):
        with tempfile.TemporaryDirectory() as d:
            w = World(d)
            rc, out, err = w.reading()
            self.assertEqual(rc, 0, out + err)
            rc, out, err = quiet(M.main, w.assemble_args(w.t / "asm"), pins=w.pins())
            self.assertEqual(rc, 0, out + err)
            man = json.loads((w.t / "asm" / "MANIFEST.json").read_text())
            c = man["counts"]
            # B220: c01-c04 and w1's two = 6; on-policy c05.s1, c06.s2, c12.s1 = 3; 9 -> 8: c06 is last in teacher_pair's order
            self.assertEqual((c["b220_confirmed"], c["onpolicy_taken"], c["confirmed_total"], c["target"], c["trimmed"],
                              c["remainder_left_to_trainer"], c["dpo_pairs"]), (6, 3, 9, 8, 1, 0, 8))
            self.assertEqual(man["trim"]["trimmed_pair_ids"], ["c06.s2"])
            self.assertEqual(man["pair_ids"], ["c01", "c02", "c03", "c04", "w1/withheld_msg", "w1/full_msg", "c12.s1", "c05.s1"])
            self.assertEqual(c["after_trim"]["by_source"], {"abstention/full_pack": 1, "abstention/gap": 1, "on_policy": 2,
                                                            "perturb/1": 3, "perturb/2": 1})
            self.assertIn("c05.s1", man["pair_ids"], "W110's prompt takes its on-policy pair")
            dpo = rows_of(w.t / "asm" / "dpo" / "train.jsonl")
            self.assertEqual([r["id"] for r in dpo], man["pair_ids"])
            for r in dpo:                                                    # the fork's format, as m8_pref_render writes it
                self.assertEqual(r["format"], "kaf5_prerendered_v1")
                self.assertEqual(r["chosen_ids"][:r["prompt_length"]], r["rejected_ids"][:r["prompt_length"]])
                self.assertTrue(r["prompt_text"].endswith("<|channel>thought\n<channel|>"))
            self.assertEqual(sha_file(w.t / "asm" / "control" / "train.jsonl"), sha_file(w.t / "asm" / "dpo" / "train.jsonl"))
            sft = rows_of(w.t / "asm" / "control" / "sft_rows.jsonl")
            pref = {r["id"]: r for r in rows_of(w.t / "asm" / "pref_rows.jsonl")}
            self.assertEqual([r["id"] for r in sft], man["pair_ids"])
            for r in sft:
                self.assertEqual(r["d1"], {"keep": True})
                self.assertEqual(r["messages"], pref[r["id"]]["messages"])
                self.assertEqual(r["messages"][2]["content"], w.kby[r["id"].split("/")[0].split(".")[0]]["answer"]
                                 if not r["id"].startswith("w1/withheld") else gap_text("w1"))
            for k, v in man["outputs_sha256"].items():
                self.assertEqual(v, sha_file(w.t / "asm" / k), k)
            self.assertEqual(man["inputs_sha256"]["onpolicy_pairs"], sha_file(w.t / "op_pairs.jsonl"))
            self.assertEqual(set(man["rulings_applied"]), {"W108", "W109", "W110", "W111", "RULINGS 11", "RULINGS 12", "RULINGS 13"})
            # m8_train's SFT loader (d1.keep true) on the control's rows gives the DPO file's chosen ids and prompt length
            import m8_train
            from transformers import AutoTokenizer
            tok = AutoTokenizer.from_pretrained(str(TOKDIR), local_files_only=True)
            ex = m8_train.load_examples(tok, w.t / "asm" / "control" / "sft_rows.jsonl", 8192, mode="sft")
            self.assertEqual([e["ids"] for e in ex], [r["chosen_ids"] for r in dpo])
            self.assertEqual([e["offset"] for e in ex], [r["prompt_length"] for r in dpo])
            for text in ("Step one", "status field"):
                self.assertNotIn(text, out + err)

    def test_no_onpolicy_leaves_the_remainder_to_the_trainer(self):
        with tempfile.TemporaryDirectory() as d:
            w = World(d)
            rc, out, err = quiet(M.main, w.assemble_args(w.t / "asm", onpolicy=False), pins=w.pins())
            self.assertEqual(rc, 0, out + err)
            man = json.loads((w.t / "asm" / "MANIFEST.json").read_text())
            c = man["counts"]
            self.assertEqual((c["b220_confirmed"], c["onpolicy_taken"], c["target"], c["trimmed"], c["remainder_left_to_trainer"],
                              c["dpo_pairs"]), (6, 0, 0, 0, 6, 6))
            self.assertTrue(man["options"]["no_onpolicy"])
            self.assertNotIn("W110", man["rulings_applied"])
            self.assertEqual(len(rows_of(w.t / "asm" / "dpo" / "train.jsonl")), 6)
            rc, out, err = quiet(M.main, w.assemble_args(w.t / "asm", onpolicy=False), pins=w.pins())
            self.assertEqual(rc, 2, "an existing output folder")

    def test_the_renderer_checks_apply(self):
        with tempfile.TemporaryDirectory() as d:
            w = World(d)
            rc, out, err = quiet(M.main, w.assemble_args(w.t / "asm", onpolicy=False, extra=["--max-seq-length", "40"]),
                                 pins=w.pins())
            self.assertEqual(rc, 2)
            self.assertIn("m8_pref_render refused", err)
            self.assertFalse((w.t / "asm" / "MANIFEST.json").exists())
            self.assertFalse((w.t / "asm" / "dpo" / "train.jsonl").exists())
            self.assertTrue((w.t / "asm" / "FAILED.txt").exists())


if __name__ == "__main__":
    unittest.main()
