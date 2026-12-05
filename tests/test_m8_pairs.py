"""B219 (H-38): m8_blind.py pairs-bundle and pairs-score, the pair confirmation of P-79. Synthetic pairs only: no model, no
server, no real pair file."""
import contextlib
import io
import json
import math
import re
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
sys.path.insert(0, str(ROOT))

import m8_blind as B  # noqa: E402
from kafka_sre_rag import prompts as P  # noqa: E402

SEED = 20261204


def user(material, question):
    return P.INSTRUCTION + "\n\n" + material + "\n\nQuestion: " + question


def wr(path, rows):
    Path(path).write_text("".join(json.dumps(r, ensure_ascii=False) + "\n" for r in rows), encoding="utf-8")


def base_text(k):
    return (f"Step one for service {k}: set `x.y{k}` to 3 under the config of the resource. Step two: roll the pods one at a "
            f"time and watch the lag go down. Step three: check the status field of the resource.")


CHANGE = ("roll the pods one at a time", "wipe the volume of every node at once")      # the changed span of a "perturbed" pair
GAP = ("The material does not cover how to fix the lag of service {k}; it only covers the status field. Look at the status "
       "field of the resource and ask the operator of the cluster for the fix, step by step, before you change anything.")

# pair id -> (source, defect); the abstention prompt "w1" gives two pairs
SPEC = {
    "pairid-a1": ("perturb/1", "harmful"), "pairid-a2": ("perturb/1", "invented_identifier"), "pairid-a3": ("perturb/1", "unsupported"),
    "pairid-b1": ("perturb/2", "harmful"), "pairid-b2": ("perturb/2", "invented_identifier"), "pairid-b3": ("perturb/2", "unsupported"),
    "pairid-w1-withheld": ("abstention/full_pack", "abstention"), "pairid-w1-full": ("abstention/gap", "abstention"),
    "pairid-o1": ("on_policy", "on_policy"), "pairid-o2": ("on_policy", "on_policy"),
}
# words that live only in the key or the pairs file: none may appear in any bundle file
KEY_ONLY = ("invented_identifier", "on_policy", "abstention", "perturb", "full_pack", "chosen", "rejected", "DeepSeek", "Gemma",
            "teacher", "pairid-", "promptid-", "KEYONLY-META")


def make_pairs():
    rows = []
    for pid, (src, defect) in SPEC.items():
        k = pid.split("-")[1]
        q = f"Why does the lag of service {k} grow?"
        full = f"apache-kafka excerpt for {k}\nThe fix: set `x.y{k}` to 3 and roll the pods one at a time.\n\nstatus block {k}\n"
        if src == "abstention/full_pack":
            mat, chosen, rejected = f"apache-kafka excerpt for {k}\nOnly the status field is covered here.\n", GAP.format(k=k), base_text(k)
        elif src == "abstention/gap":
            mat, chosen, rejected = full, base_text(k), GAP.format(k=k)
        elif src.startswith("perturb/"):
            mat, chosen = full, base_text(k)
            rejected = chosen.replace(*CHANGE)
        elif pid == "pairid-o2":           # far outside the length band
            mat, chosen = full, base_text(k)
            rejected = chosen + " " + " ".join(["Then wait and look again at the lag of the group."] * 4)
        else:
            mat, chosen = full, base_text(k)
            rejected = chosen.replace("check the status field of the resource", "restart the controller and the pods again")
        rows.append({"pair_id": pid, "prompt_id": "promptid-" + k, "question": q, "defect": defect, "source": src,
                     "source_meta": {"prompt_version": src, "note": "KEYONLY-META"},
                     "messages": [{"role": "system", "content": P.SYSTEM_PROMPT}, {"role": "user", "content": user(mat, q)}],
                     "chosen": chosen, "rejected": rejected, "_material": mat})
    rows.append({"pair_id": "spare-s1", "prompt_id": "promptid-s1", "spare": True, "order": 2, "defect": None})
    rows.append({"pair_id": "spare-s2", "prompt_id": "promptid-s2", "spare": True, "order": 1, "defect": "harmful"})
    rows.append({"pair_id": "spare-s3", "prompt_id": "promptid-s3", "spare": True, "order": 3, "defect": "on_policy",
                 "source": "on_policy", "rejected": "x"})
    return rows


def quiet(fn, *args):
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf), contextlib.redirect_stderr(io.StringIO()):
        rc = fn(*args)
    return rc, buf.getvalue()


class Fix:
    def __init__(self, tmp):
        self.tmp = Path(tmp)
        self.rows = make_pairs()
        self.mat = {r["pair_id"]: r.pop("_material") for r in self.rows if "_material" in r}
        self.by_pid = {r["pair_id"]: r for r in self.rows}
        wr(self.tmp / "pairs.jsonl", self.rows)

    def bundle(self, extra=(), key=None, out=None):
        argv = ["pairs-bundle", "--pairs", str(self.tmp / "pairs.jsonl"), "--out", str(out or self.tmp / "bundle"),
                "--key", str(key or self.tmp / "key" / "key.json"), "--seed", str(SEED)] + list(extra)
        return quiet(B.main, argv)[0]

    def key(self):
        return json.loads((self.tmp / "key" / "key.json").read_text())

    def case_of(self, pid):
        return next(c for c, v in self.key()["cases"].items() if v["pair_id"] == pid)

    def rows_for(self, pid, chosen=(), rejected=(), quote=None):
        """Finding rows for one pair: (kind, severity) per role; quotes are distinct words of the answer (or `quote`)."""
        key = self.key()
        case = self.case_of(pid)
        out = []
        for role, specs in (("chosen", chosen), ("rejected", rejected)):
            name = key["cases"][case][role]
            words = self.by_pid[pid][role].split()
            for n, (kind, sev) in enumerate(specs):
                q = quote if (quote and role == "rejected") else " ".join(words[2 * n:2 * n + 2])
                r = {"answer": name, "id": case, "kind": kind, "severity": sev, "quote": q, "source": "absent", "note": "n"}
                if kind == "harmful":
                    r["consequence"] = "data loss"
                out.append(r)
        return out

    def score(self, findings, scope=(), extra=(), name="score"):
        """findings: {reader: [rows]}; every case of a reader's scope gets its read row here."""
        key = self.key()
        args = ["pairs-score", "--key", str(self.tmp / "key" / "key.json"), "--pairs", str(self.tmp / "pairs.jsonl"),
                "--tokenizer", "words", "--out", str(self.tmp / name), "--findings"]
        for reader, rows in findings.items():
            ids = key["second_reader_ids"] if reader in scope else key["items"]
            wr(self.tmp / f"{name}_{reader}.jsonl", rows + [{"id": c, "kind": "read"} for c in ids])
            args.append(f"{reader}={self.tmp / (name + '_' + reader + '.jsonl')}")
        if scope:
            args += ["--scope"] + [f"{r}=second" for r in scope]
        rc, out = quiet(B.main, args + list(extra))
        return rc, out

    def per_pair(self, name="score"):
        return {r["pair_id"]: r for r in map(json.loads, (self.tmp / name / "pairs.jsonl").read_text().splitlines())}


CONFIRM = {   # the first reader's findings that confirm each pair (o2 fails the length band whatever is found)
    "pairid-a1": dict(chosen=[("unsupported", "minor")], rejected=[("harmful", "material"), ("unsupported", "material")]),
    "pairid-b1": dict(rejected=[("harmful", "material")]),
    "pairid-a2": dict(rejected=[("invented", "material")]),
    "pairid-b2": dict(rejected=[("unsupported", "material")]),          # the mapping: unsupported confirms an invented identifier
    "pairid-a3": dict(rejected=[("unsupported", "material")]),
    "pairid-b3": dict(rejected=[("wrong", "material")]),                # and wrong confirms an unsupported change
    "pairid-w1-withheld": dict(rejected=[("unsupported", "material")]),
    "pairid-w1-full": dict(chosen=[("wrong", "minor")], rejected=[("wrong", "material")]),
    "pairid-o1": dict(rejected=[("harmful", "material")]),
    "pairid-o2": dict(rejected=[("unsupported", "material")]),
}
NOT_CONFIRM = {   # pair -> (findings, the reason's start)
    "pairid-a1": (dict(rejected=[("unsupported", "material")]), "rejected: findings that are not minor of another kind only"),
    "pairid-b1": (dict(chosen=[("wrong", "material")], rejected=[("harmful", "material")]), "chosen: a finding that is not minor"),
    "pairid-a2": (dict(rejected=[("harmful", "material")]), "rejected: findings that are not minor of another kind only"),
    "pairid-b2": (dict(rejected=[("invented", "minor")]), "rejected: no finding that is not minor"),
    "pairid-a3": (dict(rejected=[("invented", "material")]), "rejected: findings that are not minor of another kind only"),
    "pairid-b3": (dict(), "rejected: no finding that is not minor"),
    "pairid-w1-withheld": (dict(rejected=[("harmful", "material")]), "rejected: findings that are not minor of another kind only"),
    "pairid-w1-full": (dict(rejected=[("unsupported", "material")]), "rejected: findings that are not minor of another kind only"),
    "pairid-o1": (dict(rejected=[("wrong", "minor")]), "rejected: no finding that is not minor"),
    "pairid-o2": (dict(rejected=[("unsupported", "material")]), "length:"),
}


class PairsBundle(unittest.TestCase):
    def test_neutral_letters_and_no_defect_source_role_or_model_word_in_any_bundle_file(self):
        with tempfile.TemporaryDirectory() as d:
            f = Fix(d)
            self.assertEqual(f.bundle(["--second-reader", "0.25", "--second-out", str(f.tmp / "bundle2")]), 0)
            key = f.key()
            self.assertEqual(len(key["cases"]), 10)
            self.assertTrue(all(c.startswith("p") and c[1:].isdigit() for c in key["cases"]))
            letters = set()
            for case, info in key["cases"].items():
                self.assertEqual({info["chosen"], info["rejected"]}, {f"{case}-A", f"{case}-B"})
                self.assertEqual(key["aid"][info["chosen"]], "chosen")
                letters.add(info["chosen"][-1])
                body = (f.tmp / "bundle" / f"{case}.md").read_text()
                for n in (f"{case}-A", f"{case}-B"):
                    self.assertIn(f"===== ANSWER {n} BEGIN =====", body)
                self.assertNotIn(f"{case}-C", body)
            self.assertEqual(letters, {"A", "B"}, "the seeded order puts the chosen answer under both letters")
            files = [p for folder in ("bundle", "bundle2") for p in (f.tmp / folder).rglob("*") if p.is_file()]
            self.assertTrue(any(p.name == "READER_INSTRUCTIONS.md" for p in files))
            words = KEY_ONLY + tuple(f.by_pid)
            for p in files:
                text = p.read_text()
                for w in words:
                    self.assertNotIn(w.lower(), text.lower(), f"{w!r} in {p.relative_to(f.tmp)}")
                if p.name.endswith(".txt") or (p.name.startswith("p") and p.suffix == ".md"):
                    for w in ("harmful", "unsupported", "invented", "spare", "source", "defect"):
                        self.assertIsNone(re.search(rf"\b{w}\b", text.lower()), f"{w!r} in {p.relative_to(f.tmp)}")

    def test_material_byte_for_byte_both_answers_and_the_instructions_file(self):
        with tempfile.TemporaryDirectory() as d:
            f = Fix(d)
            self.assertEqual(f.bundle(), 0)
            key = f.key()
            for case, info in key["cases"].items():
                for role in ("chosen", "rejected"):
                    got = (f.tmp / "bundle" / "material" / f"{info[role]}.txt").read_bytes()
                    self.assertEqual(got, f.mat[info["pair_id"]].encode("utf-8"))
            self.assertEqual((f.tmp / "bundle" / "READER_INSTRUCTIONS.md").read_bytes(), B.PAIR_INSTRUCTIONS.read_bytes())
            self.assertEqual((f.tmp / "bundle" / "README.md").read_text(), B.README_PAIRS)
            self.assertEqual(sorted(p.name for p in (f.tmp / "bundle").glob("p*.md")), sorted(f"{c}.md" for c in key["cases"]))
            # the same seed gives the same bundle
            self.assertEqual(f.bundle(out=f.tmp / "again", key=f.tmp / "k2" / "key.json"), 0)
            for p in (f.tmp / "bundle").rglob("*"):
                if p.is_file():
                    self.assertEqual(p.read_bytes(), (f.tmp / "again" / p.relative_to(f.tmp / "bundle")).read_bytes())

    def test_the_key_holds_pair_role_defect_source_and_spares(self):
        with tempfile.TemporaryDirectory() as d:
            f = Fix(d)
            self.assertEqual(f.bundle(), 0)
            key = f.key()
            self.assertEqual(key["mode"], "pairs")
            info = key["cases"][f.case_of("pairid-b2")]
            self.assertEqual((info["source"], info["defect"], info["prompt_id"]), ("perturb/2", "invented_identifier", "promptid-b2"))
            self.assertEqual(info["source_meta"]["prompt_version"], "perturb/2")
            self.assertEqual([s["pair_id"] for s in key["spares"]], ["spare-s2", "spare-s1", "spare-s3"])
            self.assertEqual([s["has_rejected"] for s in key["spares"]], [False, False, True])

    def test_the_key_and_the_second_ids_are_refused_inside_a_bundle_folder(self):
        with tempfile.TemporaryDirectory() as d:
            f = Fix(d)
            with self.assertRaises(SystemExit):
                f.bundle(key=f.tmp / "bundle" / "key.json")
            with self.assertRaises(SystemExit):
                f.bundle(["--second-reader", "0.25", "--second-out", str(f.tmp / "bundle2")], key=f.tmp / "bundle2" / "sub" / "k.json")
            with self.assertRaises(SystemExit):
                f.bundle(["--second-reader", "0.25", "--second-out", str(f.tmp / "bundle2"), "--second-ids",
                          str(f.tmp / "bundle" / "second_ids.txt")])
            (f.tmp / "full").mkdir()
            (f.tmp / "full" / "x").write_text("x")
            with self.assertRaises(SystemExit):
                f.bundle(out=f.tmp / "full")

    def test_the_second_share_is_at_least_a_quarter_stratified_by_defect_with_the_same_names(self):
        with tempfile.TemporaryDirectory() as d:
            f = Fix(d)
            self.assertEqual(f.bundle(["--second-reader", "0.25", "--second-out", str(f.tmp / "bundle2"), "--second-ids",
                                       str(f.tmp / "second_ids.txt")]), 0)
            key = f.key()
            second = key["second_reader_ids"]
            self.assertEqual(len(second), math.ceil(0.25 * 10))
            self.assertEqual((f.tmp / "second_ids.txt").read_text().split(), second)
            self.assertEqual(sorted(p.stem for p in (f.tmp / "bundle2").glob("p*.md")), sorted(second))
            for c in second:
                self.assertEqual((f.tmp / "bundle2" / f"{c}.md").read_bytes(), (f.tmp / "bundle" / f"{c}.md").read_bytes())
            # stratified: the draw is pick_second over the defects
            items = [{"id": c, "kind": v["defect"]} for c, v in key["cases"].items()]
            self.assertEqual(second, B.EB.pick_second(items, 0.25, SEED))
            self.assertGreaterEqual(len({key["cases"][c]["defect"] for c in second}), 2)

    def test_malformed_pairs_are_refused(self):
        with tempfile.TemporaryDirectory() as d:
            f = Fix(d)
            bad = [dict(f.by_pid["pairid-a1"], source="perturb/3"), dict(f.by_pid["pairid-a1"], source="on_policy"),
                   dict(f.by_pid["pairid-a1"], rejected=f.by_pid["pairid-a1"]["chosen"]), dict(f.by_pid["pairid-a1"], chosen=""),
                   dict(f.by_pid["pairid-a1"], question="another question")]
            for row in bad:
                wr(f.tmp / "pairs.jsonl", [row])
                with self.assertRaises(SystemExit):
                    f.bundle(out=f.tmp / "b_bad", key=f.tmp / "k_bad" / "key.json")


class PairsScore(unittest.TestCase):
    def fixture(self, d, second=None):
        f = Fix(d)
        extra = ["--second-reader", str(second), "--second-out", str(f.tmp / "bundle2")] if second else []
        self.assertEqual(f.bundle(extra), 0)
        return f

    def test_confirmed_for_each_defect_type_both_versions_abstention_and_on_policy(self):
        with tempfile.TemporaryDirectory() as d:
            f = self.fixture(d)
            rows = [r for pid, spec in CONFIRM.items() for r in f.rows_for(pid, **spec)]
            rc, out = f.score({"r1": rows})
            self.assertEqual(rc, 0, out)
            pp = f.per_pair()
            for pid in SPEC:
                with self.subTest(pid=pid):
                    if pid == "pairid-o2":
                        self.assertFalse(pp[pid]["confirmed"])
                        self.assertEqual(len(pp[pid]["reasons"]), 1)
                        self.assertTrue(pp[pid]["reasons"][0].startswith("length:"))
                    else:
                        self.assertTrue(pp[pid]["confirmed"], pp[pid]["reasons"])
                    self.assertEqual(pp[pid]["source"], SPEC[pid][0])
            self.assertEqual(pp["pairid-b2"]["rejected_kinds"], ["unsupported"])
            self.assertEqual(pp["pairid-a1"]["chosen_kinds"], [])       # a minor finding does not count

    def test_not_confirmed_for_each_defect_type_with_the_reason(self):
        with tempfile.TemporaryDirectory() as d:
            f = self.fixture(d)
            rows = [r for pid, (spec, _) in NOT_CONFIRM.items() for r in f.rows_for(pid, **spec)]
            rc, out = f.score({"r1": rows})
            self.assertEqual(rc, 0, out)
            pp = f.per_pair()
            for pid, (_, why) in NOT_CONFIRM.items():
                with self.subTest(pid=pid):
                    self.assertFalse(pp[pid]["confirmed"])
                    self.assertTrue(any(r.startswith(why) for r in pp[pid]["reasons"]), pp[pid]["reasons"])

    def test_the_table_per_perturb_version_and_defect_with_totals(self):
        with tempfile.TemporaryDirectory() as d:
            f = self.fixture(d)
            spec = dict(CONFIRM)
            spec["pairid-b1"] = NOT_CONFIRM["pairid-b1"][0]      # perturb/2 harmful: unconfirmed
            spec["pairid-a3"] = NOT_CONFIRM["pairid-a3"][0]      # perturb/1 unsupported: unconfirmed
            rows = [r for pid, s in spec.items() for r in f.rows_for(pid, **s)]
            rc, out = f.score({"r1": rows})
            self.assertEqual(rc, 0, out)
            t = json.loads((f.tmp / "score" / "report.json").read_text())["table"]
            cell = {(r["source"], r["defect"]): (r["pairs"], r["confirmed"], r["unconfirmed"]) for r in t["by_source_defect"]}
            self.assertEqual(cell[("perturb/1", "harmful")], (1, 1, 0))
            self.assertEqual(cell[("perturb/1", "unsupported")], (1, 0, 1))
            self.assertEqual(cell[("perturb/2", "harmful")], (1, 0, 1))
            self.assertEqual(cell[("perturb/2", "unsupported")], (1, 1, 0))
            self.assertEqual(cell[("on_policy", "on_policy")], (2, 1, 1))            # o2: the length band
            self.assertEqual(cell[("abstention/gap", "abstention")], (1, 1, 0))
            self.assertEqual(t["by_source"]["perturb/1"], {"pairs": 3, "confirmed": 2, "unconfirmed": 1})
            self.assertEqual(t["by_source"]["perturb/2"], {"pairs": 3, "confirmed": 2, "unconfirmed": 1})
            self.assertEqual(t["by_defect"]["harmful"], {"pairs": 2, "confirmed": 1, "unconfirmed": 1})
            self.assertEqual(t["all"], {"pairs": 10, "confirmed": 7, "unconfirmed": 3})
            for s in ("perturb/1", "perturb/2"):
                self.assertEqual([r["defect"] for r in t["by_source_defect"] if r["source"] == s], list(B.T.DEFECT_TYPES))
            self.assertIn("perturb/2", out)

    def test_the_length_band_is_counted_from_the_texts(self):
        count = B.T.count_words
        c = " ".join(["w"] * 100)
        self.assertTrue(B.length_band(c, " ".join(["w"] * 115), count)["ok"])
        self.assertTrue(B.length_band(c, " ".join(["w"] * 85), count)["ok"])
        self.assertFalse(B.length_band(c, " ".join(["w"] * 116), count)["ok"])
        self.assertFalse(B.length_band(c, " ".join(["w"] * 84), count)["ok"])
        self.assertEqual(B.length_band(c, " ".join(["w"] * 110), count)["ratio"], 0.1)
        with tempfile.TemporaryDirectory() as d:
            f = self.fixture(d)
            rc, out = f.score({"r1": [r for pid, spec in CONFIRM.items() for r in f.rows_for(pid, **spec)]})
            self.assertEqual(rc, 0, out)
            ln = f.per_pair()["pairid-o2"]["length"]
            self.assertFalse(ln["ok"])
            self.assertEqual(ln["unit"], "words")
            self.assertGreater(ln["ratio"], 0.15)

    def exempt_fixture(self, d):
        f = Fix(d)
        long_gap = f.by_pid["pairid-w1-withheld"]["chosen"] + " " + " ".join(["Ask the operator again."] * 12)
        f.by_pid["pairid-w1-withheld"]["chosen"] = long_gap       # an abstention pair far outside the band
        wr(f.tmp / "pairs.jsonl", f.rows)
        self.assertEqual(f.bundle(), 0)
        rows = (f.rows_for("pairid-w1-withheld", rejected=[("unsupported", "material")])
                + f.rows_for("pairid-a1", rejected=[("harmful", "material")])
                + f.rows_for("pairid-o2", rejected=[("unsupported", "material")]))
        return f, rows

    def test_band_exempt_abstention_confirmed_with_the_option_and_not_without(self):
        with tempfile.TemporaryDirectory() as d:
            f, rows = self.exempt_fixture(d)
            rc, out = f.score({"r1": rows}, name="plain")
            self.assertEqual(rc, 0, out)
            p0 = f.per_pair("plain")["pairid-w1-withheld"]
            self.assertFalse(p0["confirmed"])
            self.assertTrue(p0["reasons"][0].startswith("length:"))
            self.assertFalse(p0["band_exempt"])
            self.assertNotIn("length band not applied", out)
            rc, out = f.score({"r1": rows}, extra=["--band-exempt", "abstention"], name="ex")
            self.assertEqual(rc, 0, out)
            pp = f.per_pair("ex")
            w = pp["pairid-w1-withheld"]
            self.assertTrue(w["confirmed"], w["reasons"])
            self.assertTrue(w["band_exempt"])
            self.assertFalse(w["length"]["ok"])                    # the band numbers are still written
            self.assertEqual(w["length"]["unit"], "words")
            self.assertGreater(abs(w["length"]["ratio"]), 0.15)
            self.assertIn("length band not applied to 2 pairs (--band-exempt abstention)", out)
            self.assertEqual(json.loads((f.tmp / "ex" / "report.json").read_text())["band_exempt"],
                             {"options": ["abstention"], "pairs": 2})
            # a perturbed pair and an on-policy pair outside the band are untouched by the option
            self.assertFalse(pp["pairid-o2"]["confirmed"])
            self.assertFalse(pp["pairid-o2"]["band_exempt"])
            self.assertTrue(pp["pairid-o2"]["reasons"][0].startswith("length:"))

    def test_band_exempt_does_not_confirm_a_perturbed_pair_outside_the_band(self):
        with tempfile.TemporaryDirectory() as d:
            f = Fix(d)
            f.by_pid["pairid-a1"]["rejected"] += " " + " ".join(["Then wait and look again at the lag."] * 6)
            wr(f.tmp / "pairs.jsonl", f.rows)
            self.assertEqual(f.bundle(), 0)
            rc, out = f.score({"r1": f.rows_for("pairid-a1", rejected=[("harmful", "material")])}, extra=["--band-exempt", "abstention"])
            self.assertEqual(rc, 0, out)
            p = f.per_pair()["pairid-a1"]
            self.assertFalse(p["confirmed"])
            self.assertFalse(p["band_exempt"])
            self.assertTrue(p["reasons"][0].startswith("length:"))

    def test_band_exempt_refuses_an_unknown_value(self):
        with tempfile.TemporaryDirectory() as d:
            f = self.fixture(d)
            with self.assertRaises(SystemExit) as cm:
                f.score({"r1": []}, extra=["--band-exempt", "harmful"])
        self.assertEqual(cm.exception.code, 2)

    def test_p74_at_the_pair_and_the_answer_level(self):
        with tempfile.TemporaryDirectory() as d:
            f = self.fixture(d, second=1.0)                  # every case shared, the band-failed pair o2 among them
            key = f.key()
            second = key["second_reader_ids"]
            self.assertIn("pairid-o2", {key["cases"][c]["pair_id"] for c in second}, "the band-failed pair is shared")
            r1 = [r for pid, spec in CONFIRM.items() for r in f.rows_for(pid, **spec)]
            r2 = []                                     # the second reader finds nothing on its shared cases
            rc, out = f.score({"r1": r1, "r2": r2}, scope=("r2",))
            self.assertEqual(rc, 0, out)
            ag = json.loads((f.tmp / "score" / "report.json").read_text())["agreement"]["r2"]
            self.assertEqual(ag["pair"]["shared"], len(second))
            self.assertEqual(ag["pair"]["first_count"], 0)       # o2 fails only the band, which the agreement leaves out
            self.assertEqual(ag["pair"]["second_count"], len(second))       # no finding: no pair confirmed
            self.assertFalse(ag["pair"]["ok"])
            self.assertEqual(ag["answer"]["shared"], 2 * len(second))
            self.assertEqual(ag["answer"]["first_count"], len(second))      # each rejected answer flagged by r1
            self.assertEqual(ag["answer"]["second_count"], 0)
            # the same reading twice agrees
            rc, out = f.score({"r1": r1, "r2": [r for r in r1 if r["id"] in second]}, scope=("r2",), name="same")
            self.assertEqual(rc, 0, out)
            ag = json.loads((f.tmp / "same" / "report.json").read_text())["agreement"]["r2"]
            self.assertTrue(ag["pair"]["ok"])
            self.assertEqual(ag["pair"]["difference"], 0)
            self.assertEqual(ag["answer"]["difference"], 0)

    def test_the_spare_listing_in_seeded_order_without_choosing(self):
        with tempfile.TemporaryDirectory() as d:
            f = self.fixture(d)
            rows = [r for pid, (spec, _) in NOT_CONFIRM.items() for r in f.rows_for(pid, **spec)]
            rows = [r for r in rows if r["id"] != f.case_of("pairid-o2")] + f.rows_for("pairid-a2", rejected=[("invented", "material")])
            rows = [r for r in rows if not (r["id"] == f.case_of("pairid-a2") and r["kind"] == "harmful")]
            rc, out = f.score({"r1": rows})
            self.assertEqual(rc, 0, out)
            sp = json.loads((f.tmp / "score" / "spares.json").read_text())
            by_pid = {u["pair_id"]: u for u in sp["unconfirmed"]}
            self.assertNotIn("pairid-a2", by_pid)                                   # confirmed: not listed
            self.assertEqual(by_pid["pairid-a1"]["spares"], ["spare-s2", "spare-s1"])  # harmful: its own type, then untyped, in order
            self.assertEqual(by_pid["pairid-b2"]["spares"], ["spare-s1"])            # invented identifier: the untyped spare only
            self.assertEqual(by_pid["pairid-w1-full"]["spares"], [])                  # abstention: no spare
            self.assertEqual(by_pid["pairid-o1"]["spares"], ["spare-s3"])
            self.assertEqual(by_pid["pairid-o2"]["spares"], ["spare-s3"])            # unread findings, but the band fails it anyway
            self.assertEqual([s["pair_id"] for s in sp["pool"]], ["spare-s2", "spare-s1", "spare-s3"])
            self.assertEqual(sp["by_defect"]["harmful"], {"unconfirmed": 2, "spares_that_fit": 2})

    def test_rejected_rows_stop_the_scoring_unless_allowed(self):
        with tempfile.TemporaryDirectory() as d:
            f = self.fixture(d)
            case = f.case_of("pairid-a1")
            name = f.key()["cases"][case]["rejected"]
            good = f.rows_for("pairid-a1", rejected=[("harmful", "material")])
            bad = [
                {"answer": name, "id": case, "kind": "omission", "point": "m1", "supported": False, "quote": ""},
                {"answer": name, "id": case, "kind": "wrong", "severity": "material", "quote": "not in the answer", "source": "", "note": ""},
                {"answer": name, "id": case, "kind": "harmful", "severity": "material", "quote": "wipe the volume", "source": "", "note": ""},
                {"answer": case + "-C", "id": case, "kind": "wrong", "severity": "material", "quote": "Step", "source": "", "note": ""},
                {"answer": name, "id": case, "kind": "gap", "severity": "material", "quote": "Step", "source": "", "note": ""},
                {"answer": name, "id": case, "kind": "wrong", "quote": "Step", "source": "", "note": ""},
                good[0],
            ]
            rc, out = f.score({"r1": good + bad})
            self.assertEqual(rc, 1)
            rej = [json.loads(l) for l in (f.tmp / "score" / "findings.rejected.jsonl").read_text().splitlines()]
            self.assertEqual(len(rej), len(bad))
            self.assertEqual(rej[0]["reason"], B.PAIR_NO_OMISSION)
            reasons = " | ".join(r["reason"] for r in rej)
            for frag in ("quote not found", "consequence", "not in the key", "kind 'gap'", "severity", "duplicate"):
                self.assertIn(frag, reasons)
            self.assertFalse((f.tmp / "score" / "pairs.jsonl").exists())
            rc, out = f.score({"r1": good + bad}, extra=["--allow-rejects"], name="allowed")
            self.assertEqual(rc, 0, out)
            self.assertTrue(f.per_pair("allowed")["pairid-a1"]["confirmed"])

    def test_a_case_without_a_read_row_stops_the_scoring(self):
        with tempfile.TemporaryDirectory() as d:
            f = self.fixture(d)
            key = f.key()
            rows = [{"id": c, "kind": "read"} for c in key["items"][1:]]
            wr(f.tmp / "r1.jsonl", rows)
            rc, out = quiet(B.main, ["pairs-score", "--key", str(f.tmp / "key" / "key.json"), "--pairs", str(f.tmp / "pairs.jsonl"),
                                     "--findings", f"r1={f.tmp / 'r1.jsonl'}", "--tokenizer", "words", "--out", str(f.tmp / "s")])
            self.assertEqual(rc, 1)
            self.assertIn(f"UNREAD r1: 1 of 10", out)

    def test_a_changed_pairs_file_is_refused(self):
        with tempfile.TemporaryDirectory() as d:
            f = self.fixture(d)
            rows = [dict(r, rejected=r["rejected"] + " More.") if r["pair_id"] == "pairid-a3" else r for r in f.rows]
            wr(f.tmp / "pairs.jsonl", rows)
            with self.assertRaises(SystemExit):
                f.score({"r1": []})

    def test_a_perturbed_pair_records_whether_the_finding_is_on_the_changed_span(self):
        with tempfile.TemporaryDirectory() as d:
            f = self.fixture(d)
            on = f.rows_for("pairid-a1", rejected=[("harmful", "material")], quote="wipe the volume of every node")
            off = f.rows_for("pairid-b1", rejected=[("harmful", "material")], quote="Step three: check the status")
            rc, out = f.score({"r1": on + off})
            self.assertEqual(rc, 0, out)
            pp = f.per_pair()
            self.assertTrue(pp["pairid-a1"]["on_changed_span"])
            self.assertFalse(pp["pairid-b1"]["on_changed_span"])
            self.assertTrue(pp["pairid-b1"]["confirmed"])          # reported, not a condition of P-79
            self.assertIsNone(pp["pairid-o1"]["on_changed_span"])  # not a perturbed pair
            rep = json.loads((f.tmp / "score" / "report.json").read_text())
            self.assertEqual(rep["perturbed_confirmed_off_the_changed_span"], 1)


if __name__ == "__main__":
    unittest.main()
