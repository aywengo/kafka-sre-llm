"""B256: scripts/m8_p24.py, offline, on synthetic items and answers in a temp dir (no real file, no model, no server)."""
import json
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
sys.path.insert(0, str(ROOT))

import m8_blind as MB  # noqa: E402
import m8_p24 as P  # noqa: E402
from kafka_sre_rag import prompts as PR  # noqa: E402

N = 100
KINDS = ("name_setting", "fix_manifest", "error_name", "write_resource")


def wr(path, rows):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("".join(json.dumps(r) + "\n" for r in rows), encoding="utf-8")


def ids():
    return [f"s-{i:03d}" for i in range(N)]


def score_fn(item, text):                 # the stub scorer: an answer passes when it says GOOD
    ok = "GOOD" in text
    return {"id": item["id"], "all_pass": ok, "format_ok": ok, "checks_passed": int(ok), "checks_total": 1}


def id_fn(text, material, user):          # one nonexistent identifier per answer that says BADID
    return text.count("BADID")


def make_tree(root, passes, shuffle=False, **flags):
    """passes: {build: set of item indexes that pass}; flags: {build: {index: dict(row overrides) or None to drop the row}}."""
    root = Path(root)
    items = [{"id": i, "kind": KINDS[n % 4], "question": f"q {n}", "checks": [{"type": "x"}]} for n, i in enumerate(ids())]
    wr(root / P.ITEMS, items)
    prompts = [{"messages": [{"role": "user", "content": PR.INSTRUCTION + "\n\nmaterial " + str(n) + f"\n\nQuestion: q {n}"}]}
               for n in range(N)]
    wr(root / P.ROWS, prompts)
    wr(Path(root / P.ROWS).with_suffix(".ids.jsonl"), [{"id": i} for i in ids()])
    (root / P.RULINGS).parent.mkdir(parents=True, exist_ok=True)
    (root / P.RULINGS).write_text("stub rulings\n")
    for b in P.BUILDS:
        rows = []
        for n, i in enumerate(ids()):
            ov = (flags.get(b) or {}).get(n, {})
            if ov is None:
                continue
            row = {"id": i, "answer": "GOOD text" if n in passes[b] else "weak text", "empty": False, "truncated": False}
            row.update(ov)
            rows.append(row)
        if shuffle:
            rows = rows[::-1]                              # m8_gen writes answers in prompt-length order, not the items' order
        rel = f"work/m8/line_n/dpo_e2/mech/{b}.jsonl"
        wr(root / rel, rows)
        rec = {"done": True, "facts": {"items": N, "truncated": sum(bool(r.get("truncated")) for r in rows), "empty": 0},
               "outputs": {rel: ["file", P.sha256_file(root / rel)]}, "step": P.RECORDS[b]}
        (root / P.STEPS_DIR).mkdir(parents=True, exist_ok=True)
        (root / P.STEPS_DIR / f"{P.RECORDS[b]}.done").write_text(json.dumps(rec))
    return root


def pins_of(root):
    root = Path(root)
    return {"rulings": P.sha256_file(root / P.RULINGS), "items": P.sha256_file(root / P.ITEMS), "catalogue": "stubcat"}


def add_m0(root, bad=None):
    """The M0 record and rows.json as the real tree has them; `bad` names one field to break."""
    root = Path(root)
    rsha = P.sha256_file(root / P.ROWS)
    ids = P.sha256_file(Path(root / P.ROWS).with_suffix(".ids.jsonl"))
    isha = P.sha256_file(root / P.ITEMS)
    m0 = {"done": True, "outputs": {P.ROWS: ["file", "0" * 64 if bad == "m0" else rsha]}}
    (root / P.STEPS_DIR / f"{P.M0_RECORD}.done").write_text(json.dumps(m0))
    rj = {"rows": {"sha256": "0" * 64 if bad == "rows" else rsha, "ids_sha256": "0" * 64 if bad == "ids" else ids},
          "items": {"sha256": "0" * 64 if bad == "items" else isha}}
    (root / P.ROWS_JSON).write_text(json.dumps(rj))


def same(k):
    return {b: set(range(k)) for b in P.BUILDS}


def run_it(root):
    out = Path(root) / "out"
    return P.run(root, out, score_fn, id_fn, "stubcat", "stub/1", pins=pins_of(root), require_m0=False), out


def rd_items(root):
    return P.rd(Path(root) / P.ITEMS)


class P24Tests(unittest.TestCase):
    def setUp(self):
        self._t = tempfile.TemporaryDirectory()
        self.root = Path(self._t.name)

    def tearDown(self):
        self._t.cleanup()

    def test_strictly_worse_fails_p24(self):
        passes = same(80)
        passes["ptq8"] = set(range(60))                      # the same 80 minus 20
        make_tree(self.root, passes)
        s, _ = run_it(self.root)
        r = s["p24"]["ptq8"]
        self.assertEqual(r["mean"], -0.2)                    # the sign: build - bf16, 1 good
        self.assertLess(r["p5"], BOUND := -0.05)
        self.assertFalse(r["pass"])
        self.assertEqual((r["better"], r["worse"]), (0, 20))
        self.assertTrue(s["p24"]["ptq4"]["pass"])
        self.assertEqual(s["builds"]["ptq8"]["all_pass"], 60)
        self.assertEqual(s["builds"]["bf16"]["all_pass"], 80)

    def test_identical_builds_pass(self):
        make_tree(self.root, same(80))
        s, _ = run_it(self.root)
        for b in P.P24_BAR:
            r = s["p24"][b]
            self.assertEqual((r["mean"], r["p5"], r["p95"]), (0, 0, 0))
            self.assertTrue(r["pass"])
        for b in P.P24_NO_BAR:
            self.assertNotIn("pass", s["p24"][b])
            self.assertEqual(s["p24"][b]["bar"], "no bar")
        self.assertEqual(s["p26"]["qat2_minus_ptq2"]["result"], "no measured difference")

    def test_bound_is_strict(self):
        passes = same(80)
        passes["ptq4"] = set(range(75))                      # d = -5 of 100: p5 is below -0.05 here
        make_tree(self.root, passes)
        s, _ = run_it(self.root)
        self.assertFalse(s["p24"]["ptq4"]["pass"])

    def test_missing_row_fails_item_and_n_stays_100(self):
        make_tree(self.root, same(80), ptq4={0: None})
        s, _ = run_it(self.root)
        c = s["builds"]["ptq4"]
        self.assertEqual((c["n"], c["missing"], c["all_pass"]), (100, 1, 79))
        self.assertEqual(s["p24"]["ptq4"]["pairs"], 100)

    def test_empty_answer_fails_item(self):
        make_tree(self.root, same(80), ptq8={1: {"answer": "", "empty": True}, 2: {"answer": "GOOD", "empty": True},
                                              3: {"answer": "   "}})
        s, _ = run_it(self.root)
        c = s["builds"]["ptq8"]
        self.assertEqual((c["n"], c["empty"], c["all_pass"], c["missing"]), (100, 3, 77, 0))

    def test_errored_answer_fails_item(self):
        make_tree(self.root, same(80), ptq8={1: {"answer": "GOOD", "error": "boom"}})
        s, _ = run_it(self.root)
        c = s["builds"]["ptq8"]
        self.assertEqual((c["errored"], c["all_pass"], c["n"]), (1, 79, 100))

    def test_truncated_scored_as_it_stands(self):
        make_tree(self.root, same(80), ptq2={0: {"truncated": True}, 90: {"truncated": True}})
        s, _ = run_it(self.root)
        c = s["builds"]["ptq2"]
        self.assertEqual((c["truncated"], c["all_pass"]), (2, 80))      # item 0 passes truncated; item 90 fails on its text

    def test_identifier_counts(self):
        make_tree(self.root, same(80), ptq2={5: {"answer": "GOOD BADID BADID"}, 6: {"answer": "x BADID"}})
        s, _ = run_it(self.root)
        c = s["builds"]["ptq2"]
        self.assertEqual((c["answers_with_nonexistent_id"], c["nonexistent_ids_total"]), (2, 3))

    def test_answer_sha_mismatch_exits_nonzero_and_writes_no_score(self):
        make_tree(self.root, same(80))
        pins = pins_of(self.root)                             # the stub's items and rulings shas pass: only the answer file is wrong
        with open(self.root / "work/m8/line_n/dpo_e2/mech/qat2.jsonl", "a") as f:
            f.write(json.dumps({"id": "zz", "answer": "x"}) + "\n")
        with self.assertRaises(P.InputError) as cm:
            P.load_inputs(self.root, pins, require_m0=False)
        self.assertIn("build qat2: answer file sha256", str(cm.exception))
        with self.assertRaises(P.InputError):
            run_it(self.root)
        self.assertFalse((self.root / "out").exists())
        with self.assertRaises(P.InputError):
            P.check_inputs(self.root, lambda *_: None, pins, catalogues=False)
        rc = P.main(["--root", str(self.root)])              # the real entry (real pins): refused, no score directory
        self.assertEqual(rc, 2)
        self.assertFalse((self.root / P.SCORE_DIR).exists())

    def test_rulings_sha_mismatch_refused_in_check_and_run(self):
        make_tree(self.root, same(80))
        pins = pins_of(self.root)
        (self.root / P.RULINGS).write_text("edited rulings\n")
        with self.assertRaises(P.InputError) as cm:
            P.check_inputs(self.root, lambda *_: None, pins, catalogues=False)
        self.assertIn("rulings file sha256", str(cm.exception))
        with self.assertRaises(P.InputError):
            P.run(self.root, self.root / "out", score_fn, id_fn, "stubcat", "stub/1", pins=pins, require_m0=False)
        self.assertFalse((self.root / "out").exists())

    def test_items_sha_mismatch_refused(self):
        make_tree(self.root, same(80))
        pins = pins_of(self.root)
        pins["items"] = "1" * 64
        with self.assertRaises(P.InputError) as cm:
            P.load_inputs(self.root, pins, require_m0=False)
        self.assertIn("items sha256", str(cm.exception))

    def test_catalogue_hash_mismatch_refused(self):
        make_tree(self.root, same(80))
        with self.assertRaises(P.InputError) as cm:
            P.run(self.root, self.root / "out", score_fn, id_fn, "othercat", "stub/1", pins=pins_of(self.root), require_m0=False)
        self.assertIn("catalogue hash", str(cm.exception))
        self.assertFalse((self.root / "out").exists())

    def test_m0_and_rows_json_checks(self):
        make_tree(self.root, same(80))
        pins = pins_of(self.root)
        add_m0(self.root)
        P.load_inputs(self.root, pins)                        # all consistent: passes
        for bad, text in (("m0", "M0 step record"), ("rows", "rows.json"), ("ids", "ids sha256"), ("items", "items sha256")):
            add_m0(self.root, bad)
            with self.assertRaises(P.InputError, msg=bad) as cm:
                P.load_inputs(self.root, pins)
            self.assertIn(text, str(cm.exception), bad)

    def test_changed_since_check_refused(self):
        make_tree(self.root, same(80))
        inp = P.load_inputs(self.root, pins_of(self.root), require_m0=False)
        path = inp["builds"]["ptq4"]["path"]
        with open(path, "a") as f:
            f.write("\n")
        with self.assertRaises(P.InputError) as cm:
            P.score_build(rd_items(self.root), path, inp["builds"]["ptq4"]["sha256"], MB.load_prompts(inp["rows"]),
                          score_fn, id_fn, lambda k, n: (0, 0), lambda *a: {})
        self.assertIn("changed since the check", str(cm.exception))

    def test_p5_exactly_at_the_bound_fails(self):
        passes = same(80)
        passes["ptq8"] = set(range(78))                      # 2 items where only bf16 passes: the bootstrap's p5 is -0.05
        make_tree(self.root, passes)
        s, _ = run_it(self.root)
        r = s["p24"]["ptq8"]
        self.assertEqual(r["p5"], -0.05)
        self.assertFalse(r["pass"])                          # strict: p5 > -0.05

    def test_answers_in_another_order(self):
        passes = same(80)
        passes["ptq8"] = set(range(60))
        make_tree(self.root, passes, shuffle=True)
        s, out = run_it(self.root)
        self.assertEqual(s["builds"]["bf16"]["all_pass"], 80)
        self.assertEqual(s["p24"]["ptq8"]["mean"], -0.2)
        self.assertEqual(s["p24"]["ptq4"]["mean"], 0)
        rows = [json.loads(l) for l in (out / "p24_rows.jsonl").read_text().splitlines()]
        self.assertEqual([r["id"] for r in rows if r["build"] == "bf16"], ids())      # per-item rows come in the items' order

    def test_pairs_must_be_100_with_identical_ids(self):
        full = [{"id": i, "all_pass": True} for i in ids()]
        with self.assertRaises(P.InputError):
            P.paired(full[:99], full)
        other = [dict(r, id=r["id"] + "x") if n == 0 else r for n, r in enumerate(full)]
        with self.assertRaises(P.InputError):
            P.paired(other, full)

    def test_no_overwrite(self):
        make_tree(self.root, same(80))
        run_it(self.root)
        with self.assertRaises(P.InputError):
            run_it(self.root)

    def test_qat_better_than_ptq_p26(self):
        passes = same(70)
        passes["qat2"] = set(range(90))                      # QAT strictly better
        passes["ptq2"] = set(range(70))
        make_tree(self.root, passes)
        s, _ = run_it(self.root)
        r = s["p26"]["qat2_minus_ptq2"]
        self.assertEqual(r["result"], "better")
        self.assertEqual(r["mean"], 0.2)
        self.assertGreater(r["p5"], 0)
        self.assertEqual((r["better"], r["worse"]), (20, 0))
        # the reverse is not "better"
        passes["qat2"], passes["ptq2"] = passes["ptq2"], passes["qat2"]
        t2 = tempfile.TemporaryDirectory()
        self.addCleanup(t2.cleanup)
        make_tree(t2.name, passes)
        s2, _ = run_it(t2.name)
        self.assertEqual(s2["p26"]["qat2_minus_ptq2"]["result"], "no measured difference")
        self.assertEqual(s2["p26"]["qat2_minus_ptq2"]["mean"], -0.2)

    def test_dwq_comparisons_have_no_bar(self):
        passes = same(70)
        passes["dwq4"] = set(range(85))
        make_tree(self.root, passes)
        s, _ = run_it(self.root)
        r = s["p26"]["dwq4_minus_ptq4"]
        self.assertEqual((r["bar"], r["mean"]), ("no bar", 0.15))
        self.assertNotIn("result", r)

    def test_agrees_with_paired_test_sign_flipped(self):
        a = set(range(70))                                   # base
        b = set(range(40)) | set(range(70, 85))              # build: loses 30, gains 15
        build = [{"id": i, "all_pass": n in b} for n, i in enumerate(ids())]
        base = [{"id": i, "all_pass": n in a} for n, i in enumerate(ids())]
        mine = P.paired(build, base)
        ep = {}
        for r in base:
            ep[("base", r["id"])] = {"score": 1 - int(r["all_pass"])}       # paired_test's 1 is the bad score
        for r in build:
            ep[("build", r["id"])] = {"score": 1 - int(r["all_pass"])}
        theirs = MB.paired_test(ep, "base", "build")                          # control - treatment
        self.assertEqual(mine["mean"], theirs["mean_difference"])
        self.assertEqual((mine["p5"], mine["p95"]), (theirs["p5"], theirs["p95"]))
        self.assertEqual(mine["mean"], -0.15)

    def test_output_files_and_no_item_text_on_screen(self):
        make_tree(self.root, same(80))
        s, out = run_it(self.root)
        self.assertEqual(len((out / "p24_rows.jsonl").read_text().splitlines()), 7 * N)
        saved = json.loads((out / "p24_summary.json").read_text())
        self.assertEqual(saved["catalogue_hash"], "stubcat")
        self.assertIn(P.RULINGS, saved["input_sha256"])
        lines = []
        P.print_summary(s, lines.append)
        text = "\n".join(lines)
        self.assertNotIn("s-000", text)
        self.assertNotIn("q 0", text)
        self.assertNotIn("GOOD", text)


if __name__ == "__main__":
    unittest.main()
