"""Tests of scripts/g2_disjoint.py on synthetic data only."""
import contextlib
import io
import json
import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
import eval2  # noqa: E402
import g2_disjoint as g  # noqa: E402

SECRET = "zebrafish quartz marmalade"


def toks(prefix, n):
    return " ".join(f"{prefix}{i}" for i in range(1, n + 1))


class Base(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.dir = Path(self.tmp.name)
        self.addCleanup(self.tmp.cleanup)

    def jl(self, name, rows):
        p = self.dir / name
        p.write_text("".join(json.dumps(r) + "\n" for r in rows), encoding="utf-8")
        return str(p)

    def half(self, name, qs, musts):
        """qs: {id: question}; musts: {id: [(mid, text)]}"""
        items = self.jl(f"{name}_i.jsonl", [{"id": i, "question": q} for i, q in qs.items()])
        rub = self.jl(f"{name}_r.jsonl", [{"id": i, "must": [{"id": m, "text": t} for m, t in ms],
                                           "must_not": [], "any_of": []} for i, ms in musts.items()])
        return {"name": name, "items": items, "rubrics": rub}

    def ref(self, name, qs, musts=None):
        items = self.jl(f"{name}_i.jsonl", [{"id": i, "q": q} for i, q in qs.items()])
        spec = {"name": name, "items": items, "question_field": "q", "rubrics": None, "must_field": None,
                "must_text_key": None}
        if musts is not None:
            spec["rubrics"] = self.jl(f"{name}_r.jsonl", [{"id": i, "pts": [{"text": t} for t in ts]}
                                                          for i, ts in musts.items()])
            spec["must_field"], spec["must_text_key"] = "pts", "text"
        return spec

    def run_cfg(self, candidates, references):
        cfg = self.dir / "cfg.json"
        cfg.write_text(json.dumps({"candidates": candidates, "references": references}))
        return self.call([str(cfg)])

    def call(self, argv):
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            code = g.main(argv)
        return code, out.getvalue(), err.getvalue()


class TestNormalisation(unittest.TestCase):
    def test_tokens(self):
        self.assertEqual(g.tokens("Kafka-Connect v1.2.3, a_b c/d! e--f"),
                         ["kafka-connect", "v1.2.3", "a_b", "c/d", "e", "f"])

    def test_nfkc_lowercase(self):
        self.assertEqual(g.tokens("ＡＢＣ ﬁx"), ["abc", "fix"])

    def test_grams(self):
        self.assertEqual(len(g.grams("a b c d e f g")), 3)
        self.assertEqual(g.grams("a b c d e"), {("a", "b", "c", "d", "e")})

    def test_short_text_is_one_gram(self):
        self.assertEqual(g.grams("one two three"), {("one", "two", "three")})
        self.assertTrue(g.similar(g.grams("One Two Three"), g.grams("one two three")))
        self.assertFalse(g.similar(g.grams("one two three"), g.grams("one two four")))

    def test_empty_never_flagged(self):
        self.assertEqual(g.grams("  ... ,, "), frozenset())
        self.assertFalse(g.similar(frozenset(), frozenset()))
        self.assertFalse(g.similar(frozenset(), g.grams("a b c")))

    def test_threshold_constant(self):
        self.assertEqual(g.THRESHOLD, 0.30)


class TestThresholdEdge(Base):
    def test_exactly_030_flags(self):
        a, b = toks("t", 10), toks("t", 7) + " " + toks("x", 4)
        self.assertEqual((len(g.grams(a)), len(g.grams(b)), len(g.grams(a) & g.grams(b))), (6, 7, 3))
        self.assertTrue(g.similar(g.grams(a), g.grams(b)))
        code, out, _ = self.run_cfg([self.half("A", {"d1": a}, {"d1": [("m1", "alpha beta")]})],
                                    [self.ref("old", {"r1": b})])
        self.assertEqual(code, 1)
        self.assertIn("flag d1 question old", out)

    def test_just_under_does_not_flag(self):
        a, b = toks("t", 10), toks("t", 7) + " " + toks("x", 5)
        self.assertEqual(len(g.grams(a)) + len(g.grams(b)) - len(g.grams(a) & g.grams(b)), 11)
        self.assertFalse(g.similar(g.grams(a), g.grams(b)))
        code, out, _ = self.run_cfg([self.half("A", {"d1": a}, {"d1": [("m1", "alpha beta")]})],
                                    [self.ref("old", {"r1": b})])
        self.assertEqual(code, 0)
        self.assertNotIn("\nflag ", "\n" + out)
        self.assertIn("counts A vs old question: pairs=1 flagged=0", out)


class TestRun(Base):
    def test_halves_against_each_other_questions(self):
        q = toks("w", 8)
        A = self.half("A", {"a1": q}, {"a1": [("m1", "alpha one two three four")]})
        B = self.half("B", {"b1": q}, {"b1": [("m1", "completely different words here now")]})
        code, out, _ = self.run_cfg([A, B], [])
        self.assertEqual(code, 1)
        self.assertIn("flag a1 question B", out)
        self.assertIn("flag b1 question A", out)
        self.assertNotIn("flag a1 must", out)

    def test_must_against_must(self):
        m = toks("p", 8)
        A = self.half("A", {"a1": toks("u", 8)}, {"a1": [("ma", "unrelated words only here today"), ("mb", m)]})
        B = self.half("B", {"b1": toks("v", 8)}, {"b1": [("mx", m)]})
        code, out, _ = self.run_cfg([A, B], [])
        self.assertEqual(code, 1)
        self.assertIn("flag a1 must mb B", out)
        self.assertIn("flag b1 must mx A", out)
        self.assertNotIn("flag a1 question", out)
        self.assertNotIn("flag a1 must ma", out)

    def test_reference_must_with_object_field_and_rubric_match(self):
        m = toks("p", 8)
        A = self.half("A", {"a1": toks("u", 8)}, {"a1": [("ma", m)]})
        ref = self.ref("old", {"r1": toks("z", 8)}, {"r1": [m]})
        code, out, _ = self.run_cfg([A], [ref])
        self.assertEqual(code, 1)
        self.assertIn("flag a1 must ma old", out)
        self.assertIn("counts A vs old must: pairs=1 flagged=1", out)

    def test_reference_list_of_strings_field(self):
        q = toks("w", 8)
        items = self.jl("r.jsonl", [{"id": "r1", "qs": [q, "other"]}, {"id": "r2", "qs": toks("y", 8)}])
        ref = {"name": "old", "items": items, "question_field": "qs", "rubrics": None, "must_field": None,
               "must_text_key": None}
        code, out, _ = self.run_cfg([self.half("A", {"a1": q}, {"a1": [("m", "x y")]})], [ref])
        self.assertEqual(code, 1)
        self.assertIn("counts A vs old question: pairs=3 flagged=1", out)

    def test_evidence_is_part_of_the_question(self):
        ev = toks("e", 12)
        items = self.jl("ci.jsonl", [{"id": "a1", "question": "short q", "evidence": ev}])
        rub = self.jl("cr.jsonl", [{"id": "a1", "must": [{"id": "m", "text": "k l"}], "must_not": [], "any_of": []}])
        cand = {"name": "A", "items": items, "rubrics": rub}
        code, out, _ = self.run_cfg([cand], [self.ref("old", {"r1": ev})])
        self.assertEqual(code, 1)
        self.assertIn("flag a1 question old", out)

    def test_empty_text_not_flagged_or_counted(self):
        A = self.half("A", {"a1": "..."}, {"a1": [("m", "")]})
        code, out, _ = self.run_cfg([A], [self.ref("old", {"r1": "..."}, {"r1": [""]})])
        self.assertEqual(code, 0)
        self.assertIn("question: pairs=0 flagged=0", out)
        self.assertIn("must: pairs=0 flagged=0", out)

    def test_disjoint_exit_0(self):
        A = self.half("A", {"a1": toks("u", 8)}, {"a1": [("m", toks("k", 8))]})
        code, out, err = self.run_cfg([A], [self.ref("old", {"r1": toks("z", 8)}, {"r1": [toks("j", 8)]})])
        self.assertEqual((code, err), (0, ""))
        self.assertNotIn("\nflag ", "\n" + out)


class TestDotted(Base):
    def nested(self, rows, **kw):
        items = self.jl("n.jsonl", rows)
        spec = {"name": "old", "items": items, "question_field": "input.question", "rubrics": None,
                "must_field": None, "must_text_key": None}
        spec.update(kw)
        return spec

    def cand(self, q):
        return self.half("A", {"a1": q}, {"a1": [("m", "x y")]})

    def test_dotted_path(self):
        q = toks("w", 8)
        ref = self.nested([{"id": "r1", "input": {"question": q}}])
        code, out, _ = self.run_cfg([self.cand(q)], [ref])
        self.assertEqual(code, 1)
        self.assertIn("flag a1 question old", out)

    def test_dotted_must_path(self):
        m = toks("p", 8)
        items = self.jl("n.jsonl", [{"id": "r1", "input": {"question": "k"},
                                     "gold": {"pts": [{"meta": {"t": m}}]}}])
        ref = {"name": "old", "items": items, "question_field": "input.question", "rubrics": None,
               "must_field": "gold.pts", "must_text_key": "meta.t"}
        A = self.half("A", {"a1": toks("u", 8)}, {"a1": [("ma", m)]})
        code, out, _ = self.run_cfg([A], [ref])
        self.assertEqual(code, 1)
        self.assertIn("flag a1 must ma old", out)

    def test_path_through_non_object_is_absent(self):
        self.assertEqual(g.get_path({"input": "text"}, "input.question"), (False, None))
        ref = self.nested([{"id": "r1", "input": "text"}])
        code, out, err = self.run_cfg([self.cand(toks("w", 8))], [ref])
        self.assertEqual(code, 2)
        self.assertIn("field input.question", err)

    def test_skip_missing_true_counts(self):
        q = toks("w", 8)
        ref = self.nested([{"id": "r1", "input": {"question": q}}, {"id": "r2", "input": "text"},
                           {"id": "r3"}, {"id": "r4", "input": {"question": None}}], skip_missing=True)
        code, out, err = self.run_cfg([self.cand(q)], [ref])
        self.assertEqual((code, err), (1, ""))
        self.assertIn("counts A vs old question: pairs=1 flagged=1 rows without the field: 3", out)

    def test_skip_missing_false_exits_2(self):
        ref = self.nested([{"id": "r1", "input": {"question": toks("w", 8)}}, {"id": "r2"}], skip_missing=False)
        code, out, err = self.run_cfg([self.cand(toks("w", 8))], [ref])
        self.assertEqual((code, out), (2, ""))
        self.assertIn("line 2", err)
        self.assertIn("field input.question", err)


class TestFollowUp2(Base):
    def cand_with_evidence(self, name, rows, rub_rows=None):
        items = self.jl(f"{name}_i.jsonl", rows)
        rub_rows = rub_rows if rub_rows is not None else [
            {"id": r["id"], "must": [{"id": "m", "text": "x y"}], "must_not": [], "any_of": []} for r in rows]
        return {"name": name, "items": items, "rubrics": self.jl(f"{name}_r.jsonl", rub_rows)}

    def test_reference_evidence_verbatim_copy_flagged(self):
        q, ev = toks("q", 12), toks("e", 40)
        cand = self.cand_with_evidence("A", [{"id": "a1", "question": q, "evidence": ev}])
        items = self.jl("r.jsonl", [{"id": "r1", "q": q, "ev": ev}])
        ref = {"name": "old", "items": items, "question_field": "q", "evidence_field": "ev", "rubrics": None,
               "must_field": None, "must_text_key": None}
        code, out, _ = self.run_cfg([cand], [ref])
        self.assertEqual(code, 1)
        self.assertIn("flag a1 question old", out)
        ref["evidence_field"] = None  # without evidence the copy is missed (8/48)
        self.assertEqual(self.run_cfg([cand], [ref])[0], 0)

    def test_reference_evidence_absent_null_and_bad_type(self):
        q = toks("q", 12)
        cand = self.cand_with_evidence("A", [{"id": "a1", "question": q}])
        def ref(rows):
            return {"name": "old", "items": self.jl("r.jsonl", rows), "question_field": "q",
                    "evidence_field": "x.ev", "rubrics": None, "must_field": None, "must_text_key": None}
        code, out, _ = self.run_cfg([cand], [ref([{"id": "r1", "q": q}, {"id": "r2", "q": q, "x": {"ev": None}}])])
        self.assertEqual(code, 1)
        code, _, err = self.run_cfg([cand], [ref([{"id": "r1", "q": q, "x": {"ev": 5}}])])
        self.assertEqual(code, 2)
        self.assertIn("field x.ev", err)

    def test_duplicate_candidate_item_ids(self):
        cand = self.cand_with_evidence("A", [{"id": "a1", "question": "q q q"}, {"id": "a1", "question": "z z z"}],
                                       [{"id": "a1", "must": [{"id": "m", "text": "x y"}], "must_not": [], "any_of": []}])
        code, _, err = self.run_cfg([cand], [])
        self.assertEqual(code, 2)
        self.assertIn("line 2", err)
        self.assertIn("field id", err)

    def test_duplicate_candidate_rubric_ids(self):
        r = {"id": "a1", "must": [{"id": "m", "text": "x y"}], "must_not": [], "any_of": []}
        cand = self.cand_with_evidence("A", [{"id": "a1", "question": "q q q"}], [r, r])
        code, _, err = self.run_cfg([cand], [])
        self.assertEqual(code, 2)
        self.assertIn("line 2", err)
        self.assertIn("field id", err)

    def test_candidate_evidence_type(self):
        cand = self.cand_with_evidence("A", [{"id": "a1", "question": "q q q", "evidence": ["x"]}])
        code, _, err = self.run_cfg([cand], [])
        self.assertEqual(code, 2)
        self.assertIn("line 1", err)
        self.assertIn("field evidence", err)
        ok = self.cand_with_evidence("B", [{"id": "b1", "question": "q q q", "evidence": None}])
        self.assertEqual(self.run_cfg([ok], [])[0], 0)

    def test_unhashable_config_name(self):
        cand = self.cand_with_evidence("A", [{"id": "a1", "question": "q q q"}])
        cand["name"] = ["A"]
        code, out, err = self.run_cfg([cand], [])
        self.assertEqual((code, out), (2, ""))
        self.assertIn("field name", err)


class TestNoLeak(Base):
    def test_nothing_secret_printed(self):
        q = f"{SECRET} {toks('s', 8)}"
        A = self.half("A", {"a1": q}, {"a1": [("m1", q)]})
        ref = self.ref("old", {"REFID-77": q}, {"REFID-77": [q]})
        code, out, err = self.run_cfg([A], [ref])
        self.assertEqual(code, 1)
        for text in (out, err):
            for bad in ("zebrafish", "marmalade", "REFID-77", "1.0", "similarity", "jaccard"):
                self.assertNotIn(bad, text.lower() if bad.islower() else text)
        for line in out.splitlines():
            self.assertRegex(line, r"^(counts \S+ vs \S+ (question|must): pairs=\d+ flagged=\d+"
                                   r"|flag \S+ (question|must \S+) \S+)$")

    def test_errors_name_only_file_line_field(self):
        p = self.dir / "bad.jsonl"
        p.write_text('{"id": "x1", "question": "ok"}\n{"id": "x2", "question": "' + SECRET + '" BROKEN\n')
        cand = {"name": "A", "items": str(p), "rubrics": str(p)}
        code, out, err = self.run_cfg([cand], [])
        self.assertEqual((code, out), (2, ""))
        self.assertIn("line 2", err)
        self.assertIn(str(p), err)
        self.assertNotIn("zebrafish", err)


class TestSealed(Base):
    def test_enc_input(self):
        key = self.dir / "key"
        eval2.keygen(key)
        q = toks("w", 8)
        with mock.patch.dict(os.environ, {"EVAL_HIDDEN_KEY": str(key)}):
            items = [{"id": "a1", "question": q}]
            rub = [{"id": "a1", "must": [{"id": "m1", "text": toks("k", 8)}], "must_not": [], "any_of": []}]
            ip, rp = self.dir / "i.jsonl.enc", self.dir / "r.jsonl.enc"
            ip.write_bytes(eval2.encrypt_bytes("".join(json.dumps(r) + "\n" for r in items).encode()))
            rp.write_bytes(eval2.encrypt_bytes("".join(json.dumps(r) + "\n" for r in rub).encode()))
            before = set(self.dir.iterdir())
            cand = {"name": "A", "items": str(ip), "rubrics": str(rp)}
            code, out, err = self.run_cfg([cand], [self.ref("old", {"r1": q})])
            self.assertEqual((code, err), (1, ""))
            self.assertIn("flag a1 question old", out)
            # only the config and the reference files were added: no plain copy of the .enc inputs
            added = {p.name for p in set(self.dir.iterdir()) - before}
            self.assertEqual(added, {"cfg.json", "old_i.jsonl"} - {p.name for p in before})

    def test_enc_without_key_is_input_error(self):
        key = self.dir / "key"
        eval2.keygen(key)
        with mock.patch.dict(os.environ, {"EVAL_HIDDEN_KEY": str(key)}):
            ip = self.dir / "i.enc"
            ip.write_bytes(eval2.encrypt_bytes(b'{"id": "a", "question": "x"}\n'))
        with mock.patch.dict(os.environ, {"EVAL_HIDDEN_KEY": str(self.dir / "missing")}):
            code, out, err = self.run_cfg([{"name": "A", "items": str(ip), "rubrics": str(ip)}], [])
        self.assertEqual((code, out), (2, ""))
        self.assertIn(str(ip), err)


class TestFields(Base):
    def test_schema_only(self):
        p = self.jl("f.jsonl", [{"id": "r1", "question": SECRET, "must": [{"id": "m1", "text": SECRET}],
                                 "tags": ["a", "b"], "n": 3},
                                {"id": "r2", "question": SECRET, "must": [], "tags": [], "n": None}])
        code, out, err = self.call(["--fields", p])
        self.assertEqual((code, err), (0, ""))
        self.assertNotIn("zebrafish", out)
        self.assertNotIn("r1", out)
        self.assertIn("rows 2", out)
        self.assertIn("key must: list", out)
        self.assertIn("  elements: object", out)
        self.assertIn("  element key text: str", out)
        self.assertIn("key tags: list", out)
        self.assertIn("  elements: str", out)
        self.assertIn("key n: int|null", out)

    def test_nested_objects(self):
        p = self.jl("n.jsonl", [{"id": "r1", "input": {"question": SECRET, "meta": {"src": SECRET, "deep": {"x": 1}}},
                                 "items": [{"a": 1, "b": {"c": SECRET}}]}])
        code, out, err = self.call(["--fields", p])
        self.assertEqual((code, err), (0, ""))
        self.assertNotIn("zebrafish", out)
        self.assertIn("key input: object", out)
        self.assertIn("key input.question: str", out)
        self.assertIn("key input.meta: object", out)
        self.assertIn("key input.meta.src: str", out)
        self.assertIn("key input.meta.deep: object", out)
        self.assertNotIn("input.meta.deep.x", out)
        self.assertIn("  element key b: object", out)

    def test_fields_enc(self):
        key = self.dir / "key"
        eval2.keygen(key)
        with mock.patch.dict(os.environ, {"EVAL_HIDDEN_KEY": str(key)}):
            p = self.dir / "f.enc"
            p.write_bytes(eval2.encrypt_bytes(('{"id": "r1", "question": "%s"}\n' % SECRET).encode()))
            code, out, err = self.call(["--fields", str(p)])
        self.assertEqual((code, err), (0, ""))
        self.assertIn("rows 1", out)
        self.assertNotIn("zebrafish", out)


class TestExitCodes(Base):
    def test_exit_2_cases(self):
        self.assertEqual(self.call([])[0], 2)
        self.assertEqual(self.call(["--bogus"])[0], 2)
        code, out, err = self.call([str(self.dir / "nope.json")])
        self.assertEqual((code, out), (2, ""))
        self.assertIn("nope.json", err)
        bad = self.dir / "c.json"
        bad.write_text("{not json")
        self.assertEqual(self.call([str(bad)])[0], 2)
        bad.write_text(json.dumps({"candidates": []}))
        code, _, err = self.call([str(bad)])
        self.assertEqual(code, 2)
        self.assertIn("field candidates", err)
        self.assertEqual(self.call(["--fields", str(self.dir / "nope.jsonl")])[0], 2)

    def test_missing_rubric_for_candidate_is_error(self):
        items = self.jl("ci.jsonl", [{"id": "a1", "question": "q q q"}])
        rub = self.jl("cr.jsonl", [])
        code, _, err = self.run_cfg([{"name": "A", "items": items, "rubrics": rub}], [])
        self.assertEqual(code, 2)
        self.assertIn("field id", err)

    def test_exit_0_and_1(self):
        A = self.half("A", {"a1": toks("u", 8)}, {"a1": [("m", toks("k", 8))]})
        self.assertEqual(self.run_cfg([A], [self.ref("old", {"r": toks("z", 8)})])[0], 0)
        self.assertEqual(self.run_cfg([A], [self.ref("old", {"r": toks("u", 8)})])[0], 1)


if __name__ == "__main__":
    unittest.main()
