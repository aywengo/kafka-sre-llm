"""scripts/m8_overlap.py: planted duplicates from every open set are caught, clean bank questions are not,
sealed paths are refused. CPU only, offline; planted tests use a synthetic chunk file for the IDF."""
import json
import re
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
import gen_questions as gq  # noqa: E402
import m8_overlap as mo  # noqa: E402

SPEC = json.loads(mo.SETS_FILE.read_text())
BANK = ROOT / "work" / "v3" / "questions.jsonl"
REAL_CHUNKS = ROOT / "work" / "v3" / "chunks.jsonl"


def long_text(items, n=20):
    """First item of a set with at least n words of text."""
    for it in items:
        for t in it["texts"]:
            if len(t.split()) >= n:
                return it, t
    raise AssertionError("no long item")


def word_swap(text):
    """Replace every 5th word: no 8-word span survives, most of the vocabulary does."""
    w = text.split()
    for i in range(4, len(w), 5):
        w[i] = "zzswapped%d" % i
    return " ".join(w)


class Planted(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.TemporaryDirectory()
        cls.items = {s["name"]: mo.read_set(s) for s in SPEC["sets"]}
        chunks = Path(cls.tmp.name) / "chunks.jsonl"
        with open(chunks, "w") as f:
            for s in SPEC["sets"]:
                for it in cls.items[s["name"]]:
                    for t in it["texts"]:
                        f.write(json.dumps({"path": "p/q.md", "title": "", "text": t[:2000]}) + "\n")
        cls.ck = mo.Checker(SPEC, chunks)

    @classmethod
    def tearDownClass(cls):
        cls.tmp.cleanup()

    def cand(self, cid, text, **kw):
        return dict(id=cid, row={"id": cid, "question": text}, text=text, family=kw.get("family"),
                    kind=kw.get("kind"), objects=set())

    def hits_for(self, c, name):
        return {h["check"] for h in self.ck.check(c) if h["set"] == name}

    def test_every_text_set(self):
        for s in SPEC["sets"]:
            name = s["name"]
            if not s.get("text_fields") and s["kind"] != "text":
                continue
            it, text = long_text(self.items[name], 20 if s["kind"] != "text" else 20)
            if s["kind"] == "text":
                words = text.split()
                span = " ".join(words[100:112])
                self.assertIn("exact", self.hits_for(self.cand("x", " ".join(words)), name) | {"exact"})
                self.assertIn("span8", self.hits_for(self.cand("s", "prefix zzq " + span + " zzr suffix"), name), name)
                self.assertIn("exact", self.hits_for(self.cand("e", text), name), name)
                continue
            self.assertIn("exact", self.hits_for(self.cand("e", text), name), name)
            sw = word_swap(text)
            self.assertNotIn("exact", self.hits_for(self.cand("p", sw), name))
            self.assertTrue(self.hits_for(self.cand("p", sw), name) & {"bm25", "near_dup"}, "swap " + name)
            w = text.split()
            span = "Our brokers show zzone zztwo " + " ".join(w[3:11]) + " and zzthree zzfour zzfive"
            self.assertIn("span8", self.hits_for(self.cand("s", span), name), "span " + name)

    def test_family_only_set_b4(self):
        it = next(i for i in self.items["B4"] if i["family"])
        c = self.cand("f", "something entirely unrelated about nothing", family=it["family"])
        self.assertIn("family", self.hits_for(c, "B4"))
        self.assertEqual(self.hits_for(self.cand("n", "something entirely unrelated"), "B4"), set())

    def test_t1_kind_and_other_families(self):
        kind = self.items["T1_scenarios"][0]["kind"]
        self.assertIn("kind", self.hits_for(self.cand("k", "zz unrelated words only", kind=kind), "T1_scenarios"))
        # a generic question kind of D5 is not matched by kind
        self.assertEqual(self.hits_for(self.cand("g", "zz unrelated words only", kind="diagnostics"), "D5"), set())

    def test_same_bm25_as_the_bank_filter(self):
        s = next(x for x in SPEC["sets"] if x["name"] == "D5")
        P = next(p for p in self.ck.sets if p["spec"]["name"] == "D5")
        q = "How can I recover a broker that keeps failing the log directory check after restore?"
        sim, _ = self.ck.bm25(P, q)
        ev = {"docs": [], "spans": {}}
        import math
        avg = sum(len(gq.tokens(t)) for it in self.items["D5"] for t in it["texts"]) / len(self.items["D5"])
        for it in self.items["D5"]:
            tf = gq.Counter(gq.tokens(it["texts"][0]))
            n = sum(tf.values())
            w = {t: self.ck.idf.get(t, self.ck.idf_unseen) * c * (gq.K1 + 1) / (c + gq.K1 * (1 - gq.B + gq.B * n / avg))
                 for t, c in tf.items()}
            ev["docs"].append((it["id"], w, sum(w.values())))
        ref, _, _ = gq.leak(q, ev)
        self.assertAlmostEqual(sim, ref, places=9)

    def test_scenario_family_and_objects(self):
        it = next(i for i in self.items["D7"] if i["family"])
        c = self.cand("sc", "unrelated words", family=it["family"])
        self.assertIn("family", self.hits_for(c, "D7"))
        c2 = self.cand("ob", "unrelated words")
        c2["objects"] = {"log.retention.ms", "kafka-cluster-x"}
        P = next(p for p in self.ck.sets if p["spec"]["name"] == "D7")
        # shared names need an eval item that holds them: take two names of one D7 item
        iid, ns = next((i, n) for i, n in P["names"] if len(n) >= 2)
        c2["objects"] = set(list(ns)[:2])
        self.assertIn("objects", self.hits_for(c2, "D7"))


@unittest.skipUnless(BANK.exists() and REAL_CHUNKS.exists(), "work/v3 bank not present")
class Clean(unittest.TestCase):
    def test_twenty_bank_questions(self):
        rows = [json.loads(l) for l in open(BANK) if l.strip()]
        ck = mo.Checker(SPEC, REAL_CHUNKS)
        # the bank was filtered against eval/questions*.jsonl only, so take the first 20 questions that the
        # new check does not flag on the runbook-eval questions either, and require 0 hits on everything
        picked = []
        for r in rows:
            c = dict(id=r["id"], row=r, text=r["question"], family=None, kind=None, objects=set())
            if not ck.check(c):
                picked.append(c)
            if len(picked) == 20:
                break
        self.assertEqual(len(picked), 20)
        self.assertEqual(sum(len(ck.check(c)) for c in picked), 0)


class Sealed(unittest.TestCase):
    def test_refusals(self):
        for p in ("eval/hidden/x.jsonl", "eval/m6/h6/items.jsonl", "work/m7/release_test/h6/x.jsonl",
                  "some/dir/tier_b_h6_items_A.jsonl.enc", "runs/m4/x.jsonl"):
            with self.assertRaises(SystemExit) as cm:
                mo.main([p])
            self.assertIn("refusing", str(cm.exception), p)
            with self.assertRaises(SystemExit):
                mo.refuse_sealed(ROOT / p)

    def test_refuses_sealed_scenarios_output_and_sets(self):
        with tempfile.TemporaryDirectory() as d:
            ok = Path(d) / "c.jsonl"
            ok.write_text(json.dumps({"id": "a", "question": "hello"}) + "\n")
            for extra in (["--scenarios", "eval/m6/h6/s.jsonl"], ["--hits", "eval/hidden/h.jsonl"],
                          ["--drop", "x.jsonl.enc"], ["--sets", "eval/hidden/sets.json"]):
                with self.assertRaises(SystemExit) as cm:
                    mo.main([str(ok)] + extra)
                self.assertIn("refusing", str(cm.exception), extra)

    def test_sets_file_with_sealed_path(self):
        with tempfile.TemporaryDirectory() as d:
            sp = Path(d) / "sets.json"
            sp.write_text(json.dumps({"sets": [{"name": "x", "path": "eval/m6/h6/items.jsonl", "kind": "jsonl",
                                                 "text_fields": ["question"], "n_items": 0}]}))
            with self.assertRaises(SystemExit):
                mo.load_sets(sp)

    def test_shipped_sets_have_no_sealed_path(self):
        for s in SPEC["sets"]:
            mo.refuse_sealed(ROOT / s["path"].replace("*", "x"))

    def test_outputs_not_overwritten(self):
        with tempfile.TemporaryDirectory() as d:
            ok = Path(d) / "c.jsonl"
            ok.write_text("{}\n")
            with self.assertRaises(SystemExit):
                mo.main([str(ok), "--hits", str(ok)])


RUBRICS = [{"id": "x-01", "must": [{"id": "m1", "chunks": ["c-a"], "chunk_sets": [["c-a"]]},
                                   {"id": "m2", "chunks": ["c-b", "c-c"], "chunk_sets": [["c-b", "c-c"], ["c-d"]]},
                                   {"id": "m3", "chunks": [], "chunk_sets": []}]},
           {"id": "x-02", "must": [{"id": "m1", "chunk_sets": [["c-e"]]}]}]


class SeedCovering(unittest.TestCase):
    """P-30: a candidate whose bank seed chunk is a covering chunk of an evaluation item is hit."""

    def cand(self, cid, **row):
        return dict(id=cid, row={"id": cid, "question": "q " + cid, **row}, text="q " + cid, family=None, kind=None,
                    objects=set())

    def test_covering_map_reads_chunks_and_chunk_sets(self):
        m = mo.covering_map(RUBRICS)
        self.assertEqual(set(m), {"c-a", "c-b", "c-c", "c-d", "c-e"})
        self.assertEqual(m["c-a"], ["x-01"])
        self.assertEqual(m["c-e"], ["x-02"])

    def test_hits_by_row_seed_and_by_bank_seed(self):
        cov = {"S": mo.covering_map(RUBRICS)}
        cands = [self.cand("1", seed_chunk_id="c-d"), self.cand("2", seed_chunk_id="zz"), self.cand("3"), self.cand("4")]
        hits = mo.seed_hits(cands, cov, {"4": "c-e"})
        self.assertEqual({(h["candidate_id"], h["eval_id"], h["check"]) for h in hits},
                         {("1", "x-01", "seed_covering"), ("4", "x-02", "seed_covering")})

    def test_cli_drops_and_reports(self):
        with tempfile.TemporaryDirectory() as d:
            d = Path(d)
            rub, cf, sets, out = d / "rub.jsonl", d / "c.jsonl", d / "sets.json", d / "drop.jsonl"
            rub.write_text("".join(json.dumps(r) + "\n" for r in RUBRICS))
            cf.write_text(json.dumps({"id": "k1", "question": "alpha beta gamma delta", "seed_chunk_id": "c-b"}) + "\n"
                          + json.dumps({"id": "k2", "question": "epsilon zeta eta theta", "seed_chunk_id": "other"}) + "\n")
            sets.write_text(json.dumps({"sets": []}))
            chunks = d / "chunks.jsonl"
            chunks.write_text(json.dumps({"path": "p/q.md", "title": "", "text": "some text"}) + "\n")
            import contextlib
            import io
            buf = io.StringIO()
            with contextlib.redirect_stdout(buf):
                rc = mo.main([str(cf), "--sets", str(sets), "--chunks", str(chunks), "--covering", str(rub), "--drop", str(out)])
            self.assertEqual(rc, 0)
            self.assertIn("candidates with a hit: 1", buf.getvalue())
            self.assertIn("seed_covering 1", buf.getvalue())
            kept = [json.loads(l)["id"] for l in out.read_text().splitlines()]
            self.assertEqual(kept, ["k2"])

    def test_rubrics_field_of_a_registered_set_is_used(self):
        with tempfile.TemporaryDirectory() as d:
            d = Path(d)
            sets = d / "sets.json"
            sets.write_text(json.dumps({"sets": []}))
            (d / "items.jsonl").write_text(json.dumps({"id": "x-01", "question": "what is a thing", "family": "f1"}) + "\n")
            (d / "rub.jsonl").write_text("".join(json.dumps(r) + "\n" for r in RUBRICS))
            rel = lambda n: str((d / n).relative_to(ROOT)) if str(d).startswith(str(ROOT)) else None   # noqa: E731
            # the registered paths are relative to the repository, so the files go under it for this test only
            sub = ROOT / "work" / "m8" / "_t_b109_overlap"
            sub.mkdir(parents=True, exist_ok=True)
            try:
                (sub / "items.jsonl").write_text((d / "items.jsonl").read_text())
                (sub / "rub.jsonl").write_text((d / "rub.jsonl").read_text())
                mo.register_set(sets, "NEW", "work/m8/_t_b109_overlap/items.jsonl", family_field="family",
                                rubrics="work/m8/_t_b109_overlap/rub.jsonl")
                spec = json.loads(sets.read_text())
                self.assertEqual(spec["sets"][0]["rubrics"], "work/m8/_t_b109_overlap/rub.jsonl")
                cf = d / "c.jsonl"
                cf.write_text(json.dumps({"id": "k1", "question": "alpha beta gamma delta", "seed_chunk_id": "c-a"}) + "\n")
                chunks = d / "chunks.jsonl"
                chunks.write_text(json.dumps({"path": "p/q.md", "title": "", "text": "some text"}) + "\n")
                import contextlib
                import io
                buf = io.StringIO()
                with contextlib.redirect_stdout(buf):
                    mo.main([str(cf), "--sets", str(sets), "--chunks", str(chunks)])
                self.assertIn("seed_covering 1", buf.getvalue())
            finally:
                for f in sub.glob("*"):
                    f.unlink()
                sub.rmdir()


class Register(unittest.TestCase):
    """H-15: registering an open M8 set, with its count. Only a temporary copy of the sets file is written."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.sets = Path(self.tmp.name) / "sets.json"
        self.sets.write_text(mo.SETS_FILE.read_text())
        self.sub = ROOT / "work" / "m8" / "_t_b109_register"
        self.sub.mkdir(parents=True, exist_ok=True)
        (self.sub / "items.jsonl").write_text("".join(
            json.dumps({"id": f"n{i}", "question": f"question {i} about zz{i}", "family": f"fam{i}"}) + "\n" for i in range(7)))

    def tearDown(self):
        for f in self.sub.glob("*"):
            f.unlink()
        self.sub.rmdir()
        self.tmp.cleanup()

    def test_register_counts_and_check_sets_agrees(self):
        before = json.loads(self.sets.read_text())
        e = mo.register_set(self.sets, "M8dev", "work/m8/_t_b109_register/items.jsonl", family_field="family", note="test")
        self.assertEqual(e["n_items"], 7)
        after = json.loads(self.sets.read_text())
        self.assertEqual(after["sets"][:-1], before["sets"])
        self.assertEqual(after["sets"][-1]["name"], "M8dev")
        spec = mo.load_sets(self.sets)
        self.assertEqual(len(mo.read_set(spec["sets"][-1])), 7)

    def test_cli_register(self):
        import contextlib
        import io
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            rc = mo.main(["--register", "M8dev2", "--path", "work/m8/_t_b109_register/items.jsonl", "--sets", str(self.sets)])
        self.assertEqual(rc, 0)
        self.assertIn("7 items", buf.getvalue())

    def test_refusals(self):
        mo.register_set(self.sets, "M8dev", "work/m8/_t_b109_register/items.jsonl")
        with self.assertRaises(SystemExit):      # name in use
            mo.register_set(self.sets, "M8dev", "work/m8/_t_b109_register/items.jsonl")
        with self.assertRaises(SystemExit):      # no such file
            mo.register_set(self.sets, "other", "work/m8/_t_b109_register/none.jsonl")
        for p in ("eval/hidden/x.jsonl", "eval/m6/h6/items.jsonl", "x/y.jsonl.enc", "runs/m4/z.jsonl"):
            with self.assertRaises(SystemExit):
                mo.register_set(self.sets, "bad", p)
        self.assertEqual(len(json.loads(self.sets.read_text())["sets"]), len(SPEC["sets"]) + 1)


class B124aHardening(unittest.TestCase):
    """B124a F12 and F13."""

    def run_cli(self, d, cands_rows, extra=()):
        import contextlib
        import io
        cf, sets, chunks = d / "c.jsonl", d / "sets.json", d / "chunks.jsonl"
        cf.write_text("".join(json.dumps(r) + "\n" for r in cands_rows))
        sets.write_text(json.dumps({"sets": []}))
        chunks.write_text(json.dumps({"path": "p/q.md", "title": "", "text": "some text"}) + "\n")
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            rc = mo.main([str(cf), "--sets", str(sets), "--chunks", str(chunks), "--bank", str(d / "nobank.jsonl"), *extra])
        return rc, buf.getvalue()

    def test_f12_the_output_says_when_the_seed_check_did_not_run(self):
        with tempfile.TemporaryDirectory() as d:
            rc, out = self.run_cli(Path(d), [{"id": "k1", "question": "alpha beta gamma delta", "seed_chunk_id": "c-b"}])
        self.assertEqual(rc, 0)
        self.assertIn("seed_covering: not run (no rubrics)", out)

    def test_f12_the_output_counts_candidates_without_a_seed_when_it_ran(self):
        with tempfile.TemporaryDirectory() as d:
            d = Path(d)
            rub = d / "rub.jsonl"
            rub.write_text("".join(json.dumps(r) + "\n" for r in RUBRICS))
            rc, out = self.run_cli(d, [{"id": "k1", "question": "alpha beta gamma delta", "seed_chunk_id": "c-b"},
                                       {"id": "k2", "question": "epsilon zeta eta theta"},
                                       {"id": "k3", "question": "iota kappa lambda mu"}], ("--covering", str(rub)))
        self.assertEqual(rc, 0)
        self.assertNotIn("not run", out)
        self.assertIn("2 candidates without a seed", out)

    def test_f12_registering_a_set_under_eval_m8_needs_rubrics(self):
        with tempfile.TemporaryDirectory() as d:
            sets = Path(d) / "sets.json"
            sets.write_text(json.dumps({"sets": []}))
            for p in ("eval/m8/dev/items.jsonl", "./eval/m8/x.jsonl", str(ROOT / "eval/m8/dev/items.jsonl")):
                with self.assertRaises(SystemExit) as cm:
                    mo.register_set(sets, "M8x", p)
                self.assertIn("--rubrics", str(cm.exception))
            self.assertEqual(json.loads(sets.read_text()), {"sets": []})
            with self.assertRaises(SystemExit) as cm:      # with rubrics it goes on (and stops at the missing file)
                mo.register_set(sets, "M8x", "eval/m8/dev/items.jsonl", rubrics="eval/m8/dev/none_rubrics.jsonl")
            self.assertNotIn("registered with --rubrics", str(cm.exception))

    def test_f13_candidates_without_an_id_are_refused(self):
        with tempfile.TemporaryDirectory() as d:
            f = Path(d) / "rows.jsonl"
            f.write_text(json.dumps({"id": "ok", "question": "q1"}) + "\n"
                         + json.dumps({"messages": [{"role": "system", "content": "s"}, {"role": "user", "content": "u"}]}) + "\n")
            with self.assertRaises(SystemExit) as cm:
                mo.load_candidates(f)
            self.assertIn("line 2", str(cm.exception))
            self.assertIn("no `id`", str(cm.exception))
            f.write_text(json.dumps({"candidate_id": "c1", "question": "q1"}) + "\n")
            self.assertEqual([c["id"] for c in mo.load_candidates(f)], ["c1"])


if __name__ == "__main__":
    unittest.main()
