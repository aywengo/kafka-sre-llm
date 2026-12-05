import json
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
import m8_setcheck_apply as s  # noqa: E402

CH = [{"id": c, "title": "T" + c, "text": "Sentence one of %s. The flag foo.bar must be true. Tail." % c} for c in "abcdef"]


def must(pid, sets, text="foo.bar must be true"):
    ev = [["Sentence one of %s." % c for c in st] for st in sets]
    return {"id": pid, "text": text, "weight": 1, "first": False, "source": "x", "chunks": sorted({c for st in sets for c in st}),
            "chunk_sets": sets, "set_evidence": ev}


def rub(iid, musts, status="proposed"):
    return {"id": iid, "must": musts, "must_not": [], "any_of": [], "covered_by_index": True,
            "covered_chunks": [c for m in musts for c in m["chunks"]], "reference": "r", "correct_alternative": "c",
            "generic": "g", "note": "n", "weights_status": status}


def line_in(i, p, st):
    return {"id": i, "point": p, "point_text": "t", "set": st, "chunks": []}


def line_out(i, p, st, rating, found=(), fr=()):
    return {"item": i, "point": p, "set": st, "rating": rating, "missing": "", "found": [list(f) for f in found],
            "found_rating": list(fr)}


class Apply(unittest.TestCase):
    def setUp(self):
        self.t = Path(tempfile.mkdtemp())
        sc, sr = self.t / "sc", self.t / "sr"
        sc.mkdir()
        (sr / "dev40").mkdir(parents=True)
        rows = [rub("x-1", [must("m1", [["a"]]), must("m2", [["b"], ["c"]]), must("m3", [["d"]]),
                            must("m4", [["e"]]), {"id": "m5", "text": "ni", "weight": 1, "first": False, "source": "x",
                                                  "chunks": [], "chunk_sets": [], "set_evidence": [], "not_indexed": True}]),
                rub("x-2", [must("m1", [["a"]])])]
        s.write_jsonl(sr / "dev40" / "rubrics_dev40_rev.jsonl", rows)
        ins = [line_in("x-1", "m1", ["a"]), line_in("x-1", "m2", ["b"]), line_in("x-1", "m2", ["c"]),
               line_in("x-1", "m3", ["d"]), line_in("x-1", "m4", ["e"])]
        outs = [line_out("x-1", "m1", ["a"], "ok"), line_out("x-1", "m2", ["b"], "ok"),
                line_out("x-1", "m2", ["c"], "partial", [["c", "f"]], ["ok"]),
                line_out("x-1", "m3", ["d"], "partial", [["d", "e"], ["d", "f"]], ["partial", "ok"]),
                line_out("x-1", "m4", ["e"], "partial")]
        s.write_jsonl(sc / "in_B01.jsonl", ins)
        s.write_jsonl(sc / "out_B01.jsonl", outs)
        # control: reads m1 (a) as partial, m2 (b) as ok
        s.write_jsonl(sc / "in_control.jsonl", [line_in("x-1", "m1", ["a"]), line_in("x-1", "m2", ["b"])])
        s.write_jsonl(sc / "out_control.jsonl", [line_out("x-1", "m1", ["a"], "partial"), line_out("x-1", "m2", ["b"], "ok")])
        (sc / "MANIFEST.json").write_text(json.dumps({"seed": 1, "batches": {"B01": {}}}))
        s.write_jsonl(self.t / "chunks.jsonl", CH)
        self.args = dict(setcheck=sc, second_review=sr, chunks_path=self.t / "chunks.jsonl", repair=["x-2"], parts=["dev40"])

    def test_rule_and_rewrite(self):
        c = s.compute(**self.args)
        decs = s.decide_all(c)
        d = decs["dev40"]["x-1"]
        self.assertEqual(d["m1"]["recorded"], [])           # control reader said partial
        self.assertTrue(d["m1"]["no_covering"])
        self.assertEqual(d["m2"]["recorded"], [["b"]])       # b ok twice; c partial
        self.assertEqual([f["set"] for f in d["m2"]["found_used"]], [["c", "f"]])
        self.assertEqual([f["set"] for f in d["m3"]["found_used"]], [["d", "f"]])  # the partial found set is not used
        self.assertEqual(len(d["m3"]["found_dropped"]), 1)
        self.assertTrue(d["m4"]["no_covering"])
        self.assertNotIn("x-2", decs["dev40"])               # repair item not read
        rubs, quotes = s.build_outputs(c, decs)
        row = rubs["dev40"][0]
        m1, m2, m3, m5 = row["must"][0], row["must"][1], row["must"][2], row["must"][4]
        self.assertTrue(m1["no_covering_set"] and m1["chunk_sets"] == [] and "not_indexed" not in m1)
        self.assertEqual(m2["chunk_sets"], [["b"], ["c", "f"]])
        self.assertEqual(len(m2["set_evidence"]), 2)
        self.assertEqual(m2["set_evidence"][1][0], "Sentence one of c.")  # reused from the original set of c
        self.assertIn("B130-B01", m2["set_evidence_note"])
        self.assertEqual(m2["chunks"], ["b", "c", "f"])
        self.assertTrue(m5["not_indexed"])                   # not indexed points are untouched
        self.assertEqual(row["weights_status"], "reviewed")
        self.assertEqual(row["covered_chunks"], ["b", "c", "f", "d"])
        rep = rubs["dev40"][1]
        self.assertTrue(rep["repair_pending"])
        self.assertEqual(rep["weights_status"], "proposed")  # left as in the revised file
        self.assertEqual({k: v for k, v in rep.items() if k != "repair_pending"}, c["rubrics"]["dev40"][1])

    def test_picked_quote_is_verbatim_and_short(self):
        chunk = {"id": "z", "title": "Tz", "text": "Alpha beta. The flag foo.bar must be true here. " + "x " * 150}
        q = s.pick_quote(chunk, "foo.bar must be true")
        self.assertIn("foo.bar", q)
        self.assertLessEqual(len(q), 200)
        self.assertIn(q, s.norm("Tz\n" + chunk["text"]))
        long = {"id": "z", "title": "", "text": "word " * 100}
        self.assertLessEqual(len(s.pick_quote(long, "word")), 200)

    def test_misaligned_output_is_refused(self):
        sc = self.args["setcheck"]
        outs = s.read_jsonl(sc / "out_B01.jsonl")
        outs[0]["point"] = "m9"
        s.write_jsonl(sc / "out_B01.jsonl", outs)
        with self.assertRaises(ValueError):
            s.compute(**self.args)

    def test_control_agreement_and_counts(self):
        c = s.compute(**self.args)
        a = s.control_agreement(c)
        self.assertEqual((a["sets"], a["same_rating"]), (2, 1))
        self.assertEqual(a["disagreements"][0]["batch_reader"], "ok")
        f = s.first_count(c)["total"]
        self.assertEqual(f, {"sets": 5, "ok": 2, "partial": 3, "wrong": 0})
        cov = s.coverage(c, s.decide_all(c))
        self.assertEqual(cov["total"]["indexed_points"], 4)
        self.assertEqual(cov["total"]["points_with_recorded_set"], 2)
        self.assertFalse(cov["total"]["met"])

    def test_superset_found_set_is_not_recorded(self):
        c = s.compute(**self.args)
        c["found"][("x-1", "m2")].append({"set": ["b", "f"], "rating": "ok", "reader": "B130-B01"})
        d = s.decide_all(c)["dev40"]["x-1"]["m2"]
        self.assertEqual([f["set"] for f in d["found_used"]], [["c", "f"]])
        self.assertTrue(any("superset" in x["why"] for x in d["found_dropped"]))


    def test_options_exclude_pattern_and_record(self):
        sc, sr = self.args["setcheck"], self.args["second_review"]
        # a second item whose lines must be dropped; rubrics under a custom pattern
        rows = s.read_jsonl(sr / "dev40" / "rubrics_dev40_rev.jsonl") + [rub("x-9", [must("m1", [["a"]])])]
        (sr / "dev40_r1").mkdir()
        s.write_jsonl(sr / "dev40_r1" / "rubrics_dev40_r1_rev.jsonl", rows)
        s.write_jsonl(sc / "in_B01.jsonl", s.read_jsonl(sc / "in_B01.jsonl") + [line_in("x-9", "m1", ["a"])])
        s.write_jsonl(sc / "out_B01.jsonl", s.read_jsonl(sc / "out_B01.jsonl") + [line_out("x-9", "m1", ["a"], "partial")])
        s.write_jsonl(sc / "in_control.jsonl", s.read_jsonl(sc / "in_control.jsonl") + [line_in("x-9", "m1", ["a"])])
        s.write_jsonl(sc / "out_control.jsonl", s.read_jsonl(sc / "out_control.jsonl") + [line_out("x-9", "m1", ["a"], "ok")])
        kw = dict(self.args, rubric_pattern="{part}_r1/rubrics_{part}_r1_rev.jsonl")
        c = s.compute(**kw, exclude=["x-9"])
        self.assertEqual(c["dropped_lines"], {"B01": 1, "control": 1})
        self.assertEqual([r["id"] for r in c["rubrics"]["dev40"]], ["x-1", "x-2"])
        self.assertEqual(s.first_count(c)["total"], {"sets": 5, "ok": 2, "partial": 3, "wrong": 0})
        self.assertEqual(s.control_agreement(c)["sets"], 2)
        c2 = s.compute(**kw)  # nothing excluded: the lines count
        self.assertEqual(s.first_count(c2)["total"]["sets"], 6)
        self.assertEqual(c2["dropped_lines"], {})
        # the CLI: all options, folder written once, default names unchanged elsewhere
        out = self.t / "out"
        base = ["--setcheck", str(sc), "--second-review", str(sr), "--chunks", str(self.t / "chunks.jsonl"),
                "--parts", "dev40", "--repair", "x-2", "--rubric-pattern", "{part}_r1/rubrics_{part}_r1_rev.jsonl", "--exclude", "x-9",
                "--no-expected", "--record-name", "CHECK_r1.json", "--out-pattern", "rubrics_{part}_r1.jsonl"]
        import contextlib
        import io
        with contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(s.main(base + ["--out", str(out)]), 0)
        self.assertEqual(s.main(base + ["--out", str(out)]), 2)  # refuses a non-empty folder
        self.assertTrue((out / "rubrics_dev40_r1.jsonl").exists() and (out / "CHECK_r1.json").exists())
        self.assertFalse((out / "CHUNK_CHECK_dev.json").exists())
        self.assertEqual([r["id"] for r in s.read_jsonl(out / "rubrics_dev40_r1.jsonl")], ["x-1", "x-2"])
        counts = json.loads((out / "SETCHECK_COUNTS.json").read_text())
        self.assertIsNone(counts["expected_first_count"])
        self.assertIsNone(counts["first_count_matches_expected"])
        self.assertEqual(counts["excluded_items"], ["x-9"])
        self.assertEqual(counts["dropped_lines_per_batch"], {"B01": 1, "control": 1})
        rec = json.loads((out / "CHECK_r1.json").read_text())
        self.assertEqual(list(rec["sha256"]), ["rubrics_dev40_r1.jsonl"])
        self.assertEqual(rec["sha256"]["rubrics_dev40_r1.jsonl"], s.sha(out / "rubrics_dev40_r1.jsonl"))


if __name__ == "__main__":
    unittest.main()
