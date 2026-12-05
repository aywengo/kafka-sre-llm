"""B233: scripts/m8_q4_stage.py, offline: stub items, answers and findings in a temp folder; no model, no server, no real answer."""
import contextlib
import hashlib
import io
import json
import re
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
sys.path.insert(0, str(ROOT))

import m8_blind as MB  # noqa: E402
import m8_q4_stage as Q  # noqa: E402
from kafka_sre_rag import prompts as P  # noqa: E402

ARMS = Q.ARMS
KINDS = ("architecture", "coding", "configuration", "debugging", "diagnostics")
EVIDENCE = "\n\nEvidence:\n$ kubectl get pods"          # what eval2.full_question appends for the fixture's items
BANNED = ARMS + ("models/",)                                 # substrings
BANNED_WORDS = ("dpo", "ctl", "bf16", "4bit", "control")    # whole words ("ctl" is inside "kubectl")


def wr(path, rows):
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    Path(path).write_text("".join(json.dumps(r, ensure_ascii=False) + "\n" for r in rows), encoding="utf-8")


def quiet(fn, *a):
    out, err = io.StringIO(), io.StringIO()
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        try:
            rc = fn(*a)
        except SystemExit as e:
            rc = e
    return rc, out.getvalue(), err.getvalue()


class Fx:
    """30 cases, 6 per kind; writers codex and grok; five arms with line J's names, the baseline on 15 cases; one empty answer,
    one missing row, one truncated answer. Answer rows carry no messages (as m8_gen writes them): the material comes via --prompts."""

    def __init__(self, tmp, n=30):
        self.t = Path(tmp)
        self.ids = [f"t-{k:03d}" for k in range(1, n + 1)]
        self.kind = {i: KINDS[k % 5] for k, i in enumerate(self.ids)}
        self.writer = {i: ("grok" if k % 3 == 0 else "codex") for k, i in enumerate(self.ids)}
        self.base = self.ids[::2]
        wr(self.t / "items.jsonl", [{"id": i, "question": f"Why does {i} fail?", "kind": self.kind[i], "evidence": "$ kubectl get pods"}
                                    for i in self.ids])
        wr(self.t / "rubrics.jsonl", [{"id": i, "must": [{"id": f"m{j}", "text": f"point {j}", "weight": 1} for j in (1, 2, 3)],
                                       "any_of": [["m2", "m3"]], "must_not": [], "reference": "a reference"} for i in self.ids])
        (self.t / "writers.tsv").write_text("id\twriter\tround\tsource set\n" + "".join(
            f"{i}\t{self.writer[i]}\t0\tJ1\n" for i in self.ids), encoding="utf-8")
        (self.t / "baseline_ids.txt").write_text("".join(i + "\n" for i in self.base), encoding="utf-8")
        for k, arm in enumerate(ARMS):
            want = self.base if arm == "baseline" else self.ids
            mat = {i: f"Excerpt {k} on {i}\nSet `x.y` to 3 for the topic.  \n\nCard {k}: restart is not needed\n" for i in want}
            wr(self.t / f"prompts_{k}.jsonl", [{"id": i, "messages": [{"role": "system", "content": P.SYSTEM_PROMPT}, {
                "role": "user", "content": P.INSTRUCTION + "\n\n" + mat[i] + "\n\nQuestion: " + f"Why does {i} fail?" + EVIDENCE}]}
                for i in want])
            rows = []
            for i in want:
                r = {"id": i, "answer": f"Answer {k} for {i}: set `x.y` to 3 and restart every broker.", "prompt_tokens": 10,
                     "gen_tokens": 5, "secs": 1.0, "truncated": False, "empty": False, "model": f"models/{arm}"}
                if arm == "dpo_4bit" and i == self.ids[3]:
                    r.update(answer="", empty=True)
                if arm == "ctl_bf16" and i == self.ids[4]:
                    r.update(answer="Answer cut at the limit: set `x.y`", truncated=True)
                if arm == "ctl_4bit" and i == self.ids[5]:
                    continue
                rows.append(r)
            wr(self.t / f"ans_{k}.jsonl", rows)
        self.instr = self.t / "instr.md"
        self.instr.write_text("# Reading instructions\n\nRead every answer against its own material.\n", encoding="utf-8")
        self.instr_sha = hashlib.sha256(self.instr.read_bytes()).hexdigest()
        self.key = self.t / "work" / "key.json"
        self.bundle = self.t / "work" / "bundle"
        self.home = self.t / "home"
        self.manifest = self.t / "work" / "parts.json"

    def answers_args(self):
        return [f"{arm}={self.t / f'ans_{k}.jsonl'}" for k, arm in enumerate(ARMS)]

    def make_bundle(self, second=True):
        argv = ["bundle", "--items", str(self.t / "items.jsonl"), "--rubrics", str(self.t / "rubrics.jsonl"),
                "--answers"] + self.answers_args() + ["--prompts"] + [f"{arm}={self.t / f'prompts_{k}.jsonl'}" for k, arm in enumerate(ARMS)] \
            + ["--arm-cases", f"baseline={self.t / 'baseline_ids.txt'}", "--out", str(self.bundle), "--key", str(self.key),
               "--seed", "20261201"] + (["--second-reader", "1", "--second-out", str(self.t / "work" / "bundle_second")] if second else [])
        rc, out, err = quiet(MB.main, argv)
        assert rc == 0, (out, err)
        return json.loads(self.key.read_text())

    def parts_argv(self, **kw):
        a = {"--bundle": self.bundle, "--key": self.key, "--items": self.t / "items.jsonl", "--rubrics": self.t / "rubrics.jsonl",
             "--writers": self.t / "writers.tsv", "--manifest": self.manifest, "--root": self.home, "--size": 3,
             "--instructions": self.instr, "--instructions-sha256": self.instr_sha}
        a.update(kw)
        return ["parts"] + [x for k, v in a.items() for x in (k, str(v))]

    def stage(self, **kw):
        self.make_bundle()
        rc, out, err = quiet(Q.main, self.parts_argv(**kw))
        assert rc == 0, (rc, out, err)
        return json.loads(self.manifest.read_text())

    def write_findings(self, man, key, bad_part=None, unread_part=None):
        """Stub reader rows: per answer an unsupported row on its restart claim (material for r1, minor for some r2 answers)."""
        names = Q.names_by_case(key)
        for p in man["parts"]:
            rows = []
            for c in p["cases"]:
                for j, n in enumerate(names[c]):
                    sev = "material" if (p["role"] == "r1" or j % 2 == 0) else "minor"
                    q = "restart every broker" if "cut at the limit" not in MB.answer_text(self.row_of(key, n)) else "set `x.y`"
                    rows.append({"answer": n, "id": c, "kind": "unsupported", "severity": sev, "quote": q, "source": "absent", "note": "n"})
                    rows.append({"answer": n, "id": c, "kind": "omission", "point": "m2|m3", "supported": False, "quote": ""})
                if not (unread_part == p["name"] and c == p["cases"][0]):
                    rows.append({"id": c, "kind": "read"})
            if bad_part == p["name"]:
                rows.insert(0, dict(rows[0], quote="not in the answer at all"))
            wr(Q.untilde(p["folder"]) / "findings.jsonl", rows)

    def row_of(self, key, name):
        arm, case = key["aid"][name], name.rsplit("-", 1)[0]
        k = ARMS.index(arm)
        return next(r for r in MB.rd(self.t / f"ans_{k}.jsonl") if r["id"] == case)

    def collect(self, *extra):
        return quiet(Q.main, ["collect", "--manifest", str(self.manifest), "--key", str(self.key), "--rubrics",
                              str(self.t / "rubrics.jsonl"), "--answers"] + self.answers_args() + ["--out", str(self.t / "work")] + list(extra))


class Parts(unittest.TestCase):
    def test_every_case_once_per_reader_role_and_balanced(self):
        with tempfile.TemporaryDirectory() as d:
            f = Fx(d)
            man = f.stage()
            key = json.loads(f.key.read_text())
            self.assertEqual(len(key["items"]), 30)
            for role in ("r1", "r2"):
                got = [c for p in man["parts"] if p["role"] == role for c in p["cases"]]
                self.assertEqual(sorted(got), sorted(key["items"]), role)
                self.assertEqual(len(got), len(set(got)), role)
            r1 = [p for p in man["parts"] if p["role"] == "r1"]
            self.assertEqual(len(r1), 10)
            self.assertTrue(all(len(p["cases"]) == 3 for p in r1))
            for p in r1:                                 # balanced: 6 cases of a kind over 10 parts, at most one in each part
                self.assertEqual(max(p["kinds"].values()), 1, p["kinds"])
            self.assertEqual(Q.partition(["a", "b", "c"], {"a": "k", "b": "k", "c": "j"}, 10, 1, "x"), [["a", "b", "c"]])
            ids = [f"x{i:03d}" for i in range(250)]
            parts = Q.partition(ids, {i: KINDS[k % 5] for k, i in enumerate(ids)}, 10, 20261201, "claude")
            self.assertEqual(len(parts), 25)
            self.assertTrue(all(len(p) == 10 for p in parts))
            self.assertTrue(all(sorted(KINDS[ids.index(i) % 5] for i in p) == sorted(KINDS * 2) for p in parts))
            self.assertEqual(parts, Q.partition(ids, {i: KINDS[k % 5] for k, i in enumerate(ids)}, 10, 20261201, "claude"))

    def test_family_rule_and_folders(self):
        with tempfile.TemporaryDirectory() as d:
            f = Fx(d)
            man = f.stage()
            for p in man["parts"]:
                folder = Q.untilde(p["folder"])
                self.assertEqual(folder.parent, f.home / f"m8_read_{p['reader']}")
                if p["reader"] == "grok":
                    self.assertTrue(all(f.writer[c] == "codex" for c in p["cases"]), p["name"])
                if p["reader"] == "codex":
                    self.assertTrue(all(f.writer[c] == "grok" for c in p["cases"]), p["name"])
            r2 = {p["reader"] for p in man["parts"] if p["role"] == "r2"}
            self.assertEqual(r2, {"grok", "codex"})

    def test_staged_files_are_byte_for_byte_and_hold_no_arm_name(self):
        with tempfile.TemporaryDirectory() as d:
            f = Fx(d)
            man = f.stage()
            key = json.loads(f.key.read_text())
            out = f.t / "briefs"
            rc, _, err = quiet(Q.main, ["briefs", "--manifest", str(f.manifest), "--out", str(out)])
            self.assertEqual(rc, 0, err)
            for p in man["parts"]:
                folder = Q.untilde(p["folder"])
                self.assertEqual((folder / "CASES.txt").read_text().split(), p["cases"])
                self.assertEqual((folder / "README.md").read_text(), MB.README)
                self.assertEqual((folder / "READER_INSTRUCTIONS.md").read_bytes(), f.instr.read_bytes())
                for c in p["cases"]:
                    self.assertEqual((folder / f"{c}.md").read_bytes(), (f.bundle / f"{c}.md").read_bytes())
                    for n in Q.names_by_case(key)[c]:
                        b = (folder / "material" / f"{n}.txt").read_bytes()
                        self.assertEqual(b, (f.bundle / "material" / f"{n}.txt").read_bytes())
                        self.assertEqual(hashlib.sha256(b).hexdigest(), key["material_sha256"][n])
                expect = {"CASES.txt", "README.md", "READER_INSTRUCTIONS.md", "check_rows.py"} | {f"{c}.md" for c in p["cases"]} \
                    | {f"material/{n}.txt" for c in p["cases"] for n in Q.names_by_case(key)[c]}
                self.assertEqual({str(x.relative_to(folder)) for x in folder.rglob("*") if x.is_file()}, expect)
                self.assertEqual(set(p["files"]), expect)
            staged = [x for x in f.home.rglob("*") if x.is_file()] + list(out.glob("*.md")) + [f.manifest]
            self.assertGreater(len(staged), 100)
            for x in staged:
                low = x.read_text(encoding="utf-8").lower()
                for term in BANNED:
                    self.assertNotIn(term, low, f"{term!r} in {x}")
                for term in BANNED_WORDS:
                    self.assertIsNone(re.search(rf"\b{term}\b", low), f"{term!r} in {x}")
            self.assertEqual(len(list(out.glob("*.md"))), len(man["parts"]))
            for p in man["parts"]:
                t = (out / f"q4_{p['name']}.md").read_text()
                self.assertIn(str(Q.untilde(p["folder"])) + "/", t)
                self.assertIn(f"{Q.untilde(p['folder'])}/findings.jsonl", t)
                self.assertIn("Do not call any advisor or tool outside your folder", t)
                self.assertIn("No repository access", t)
                self.assertIn(f"cases read {len(p['cases'])} of {len(p['cases'])}", t)
            rc, _, _ = quiet(Q.main, ["briefs", "--manifest", str(f.manifest), "--out", str(out)])
            self.assertNotEqual(rc, 0)          # refuses existing briefs

    def test_refusals(self):
        with tempfile.TemporaryDirectory() as d:
            f = Fx(d)
            f.make_bundle()
            rc, _, err = quiet(Q.main, f.parts_argv(**{"--instructions-sha256": "0" * 64}))
            self.assertNotEqual(rc, 0)
            self.assertFalse(f.home.exists())
            rc, _, _ = quiet(Q.main, f.parts_argv(**{"--root": ROOT / "work" / "never_here"}))
            self.assertNotEqual(rc, 0)
            self.assertFalse((ROOT / "work" / "never_here").exists())
            rc, _, _ = quiet(Q.main, f.parts_argv(**{"--manifest": f.home / "m8_read_claude" / "parts.json"}))
            self.assertNotEqual(rc, 0)
            bad = f.t / "writers_bad.tsv"
            bad.write_text(f.t.joinpath("writers.tsv").read_text().replace("\tgrok\t", "\tclaude\t", 1))
            rc, _, _ = quiet(Q.main, f.parts_argv(**{"--writers": bad}))
            self.assertNotEqual(rc, 0)
            self.assertFalse(f.home.exists() and any(f.home.rglob("*.md")))
            (f.home / "m8_read_grok" / "q4_g01").mkdir(parents=True)          # one existing part folder: nothing is written
            rc, _, err = quiet(Q.main, f.parts_argv())
            self.assertNotEqual(rc, 0)
            self.assertFalse((f.home / "m8_read_claude").exists())
            self.assertFalse(f.manifest.exists())
            (f.home / "m8_read_grok" / "q4_g01").rmdir()
            rc, _, _ = quiet(Q.main, f.parts_argv())
            self.assertEqual(rc, 0)
            rc, _, _ = quiet(Q.main, f.parts_argv())                         # the manifest and the folders exist now
            self.assertNotEqual(rc, 0)

    def test_refuses_a_key_without_every_case_for_the_second_reader(self):
        with tempfile.TemporaryDirectory() as d:
            f = Fx(d)
            f.make_bundle(second=False)
            rc, _, _ = quiet(Q.main, f.parts_argv())
            self.assertIsInstance(rc, SystemExit)
            self.assertIn("--second-reader 1", str(rc.code))
            self.assertFalse(f.home.exists())


class CheckRowsAndCollect(unittest.TestCase):
    def test_check_rows_agrees_with_m8_blind(self):
        with tempfile.TemporaryDirectory() as d:
            f = Fx(d)
            man = f.stage()
            key = json.loads(f.key.read_text())
            p = man["parts"][0]
            folder = Q.untilde(p["folder"])
            names = Q.names_by_case(key)
            c0, c1 = p["cases"][0], p["cases"][1]
            n0 = names[c0][0]
            ok = {"answer": n0, "id": c0, "kind": "unsupported", "severity": "material", "quote": "restart  every\nbroker",
                  "source": "absent", "note": "n"}
            rows = [ok, dict(ok),                                                    # duplicate
                    dict(ok, quote="not in it"), dict(ok, severity="high"), dict(ok, kind="guess"),
                    dict(ok, kind="harmful", consequence="bad"), dict(ok, kind="harmful", consequence="other: a broker restarts"),
                    {"answer": n0, "id": c0, "kind": "omission", "point": "m2|m3", "supported": True, "quote": ""},
                    {"answer": n0, "id": c0, "kind": "omission", "point": "m1|m2", "supported": True, "quote": ""},
                    {"answer": n0, "id": c0, "kind": "omission", "point": "m9", "supported": False, "quote": ""},
                    {"answer": n0, "id": c0, "kind": "omission", "point": "m1", "quote": ""},
                    dict(ok, answer=names[c1][0]),                                   # id does not match the answer
                    dict(ok, answer="t-999-A", id="t-999"),
                    {"id": c0, "kind": "read"}, {"id": "t-999", "kind": "read"}]
            wr(folder / "findings.jsonl", rows)
            r = subprocess.run([sys.executable, "-I", str(folder / "check_rows.py"), str(folder)], capture_output=True, text=True)
            self.assertEqual(r.returncode, 1, r.stderr)
            last = r.stdout.strip().splitlines()[-1]
            merged, rejects, unread = Q.check_readers({"p": folder / "findings.jsonl"}, key, {x["id"]: x for x in MB.rd(f.t / "rubrics.jsonl")},
                                                      Q.texts_of(key, {a: {x["id"]: x for x in MB.rd(f.t / f"ans_{k}.jsonl")}
                                                                       for k, a in enumerate(ARMS)}), {"p": set(p["cases"])})
            self.assertEqual(sorted(rj["line"] for rj in rejects),
                             sorted(int(re.match(r"line (\d+)", l).group(1)) for l in r.stdout.splitlines() if l.startswith("line ")))
            self.assertIn(f"problems: {len(rejects)}", last)
            self.assertEqual(len(rejects), 11)
            self.assertIn(f"cases read 1 of {len(p['cases'])}", last)
            self.assertEqual(len(unread["p"]), len(p["cases"]) - 1)
            self.assertEqual(len(merged), 3)
            wr(folder / "findings.jsonl", [ok] + [{"id": c, "kind": "read"} for c in p["cases"]])
            r = subprocess.run([sys.executable, "-I", str(folder / "check_rows.py"), "."], capture_output=True, text=True, cwd=folder)
            self.assertEqual(r.returncode, 0, r.stdout)
            self.assertIn(f"problems: 0; cases read {len(p['cases'])} of {len(p['cases'])}", r.stdout)

    def test_collect_refuses_bad_or_unread_parts_and_writes_nothing(self):
        with tempfile.TemporaryDirectory() as d:
            f = Fx(d)
            man = f.stage()
            key = json.loads(f.key.read_text())
            f.write_findings(man, key, bad_part=man["parts"][2]["name"])
            rc, out, _ = f.collect()
            self.assertEqual(rc, 1)
            self.assertIn("REJECTED " + man["parts"][2]["name"], out)
            self.assertFalse((f.t / "work" / "r1").exists())
            f.write_findings(man, key, unread_part=man["parts"][-1]["name"])
            rc, out, _ = f.collect()
            self.assertEqual(rc, 1)
            self.assertIn("UNREAD " + man["parts"][-1]["cases"][0], out)
            self.assertFalse((f.t / "work" / "r2").exists())
            (Q.untilde(man["parts"][0]["folder"]) / "findings.jsonl").unlink()
            rc, out, _ = f.collect()
            self.assertEqual(rc, 1)
            self.assertIn("no findings.jsonl", out)

    def test_collect_merges_and_score_gives_p74_on_every_shared_answer(self):
        with tempfile.TemporaryDirectory() as d:
            f = Fx(d)
            man = f.stage()
            key = json.loads(f.key.read_text())
            f.write_findings(man, key)
            rc, out, err = f.collect("--check-only")
            self.assertEqual(rc, 0, out + err)
            self.assertFalse((f.t / "work" / "r1").exists())
            rc, out, err = f.collect()
            self.assertEqual(rc, 0, out + err)
            r1, r2 = f.t / "work" / "r1" / "findings.jsonl", f.t / "work" / "r2" / "findings.jsonl"
            cat = lambda fams: b"".join((Q.untilde(p["folder"]) / "findings.jsonl").read_bytes()  # noqa: E731
                                        for fam in fams for p in man["parts"] if p["reader"] == fam)
            self.assertEqual(r1.read_bytes(), cat(("claude",)))
            self.assertEqual(r2.read_bytes(), cat(("grok", "codex")))
            rc, out, err = f.collect()
            self.assertNotEqual(rc, 0)                          # refuses to overwrite the merged files
            base = ["score", "--key", str(f.key), "--rubrics", str(f.t / "rubrics.jsonl"), "--answers"] + f.answers_args()
            rc, out, err = quiet(MB.main, base + ["--findings", f"r1={r1}", f"r2={r2}", "--scope", "r2=second",
                                                  "--control", "ctl_bf16", "--treatment", "dpo_bf16", "--out", str(f.t / "score")])
            self.assertEqual(rc, 0, out + err)
            rep = json.loads((f.t / "score" / "report.json").read_text())
            self.assertEqual(rep["agreement"]["r2"]["shared"], len(key["aid"]))        # every answer that was read, both readers
            self.assertEqual(rep["agreement"]["r2"]["first_count"], len(key["aid"]))
            self.assertLess(rep["agreement"]["r2"]["second_count"], len(key["aid"]))
            self.assertEqual(rep["arms"]["baseline"]["cases"], len(f.base))
            self.assertEqual(rep["arms"]["ctl_bf16"]["truncated"], 1)
            self.assertEqual(rep["missing"], {"ctl_4bit": 1})
            # the route not taken: Grok and Codex as two second readers, each scoped to every case, are refused as UNREAD
            g, c = f.t / "g.jsonl", f.t / "c.jsonl"
            g.write_bytes(cat(("grok",)))
            c.write_bytes(cat(("codex",)))
            rc, out, err = quiet(MB.main, base + ["--findings", f"r1={r1}", f"r2={g}", f"r3={c}", "--scope", "r2=second", "r3=second",
                                                  "--control", "ctl_bf16", "--treatment", "dpo_bf16", "--out", str(f.t / "score23")])
            self.assertEqual(rc, 1)
            self.assertIn("UNREAD r2", out)
            self.assertIn("UNREAD r3", out)


class Blindcheck(unittest.TestCase):
    def test_counts_paths_outside_and_advisor_calls(self):
        with tempfile.TemporaryDirectory() as d:
            f = Fx(d)
            man = f.stage()
            p = man["parts"][0]
            own = str(Q.untilde(p["folder"]))
            ev = lambda *c: json.dumps({"type": "assistant", "message": {"content": list(c)}})  # noqa: E731
            tu = lambda i, name, inp: {"type": "tool_use", "id": i, "name": name, "input": inp}  # noqa: E731
            lines = [ev(tu("1", "Read", {"file_path": own + "/CASES.txt"})),
                     ev(tu("2", "Bash", {"command": f"cd {own} && python3 check_rows.py ."})),
                     ev(tu("2", "Bash", {"command": f"cd {own} && python3 check_rows.py ."})),      # repeated block: counted once
                     ev({"type": "text", "text": "server_tool_use mentioned in text is not a call"})]
            clean = f.t / "clean.jsonl"
            clean.write_text("\n".join(lines) + "\n")
            rc, out, _ = quiet(Q.main, ["blindcheck", "--manifest", str(f.manifest), "--transcript", f"{p['name']}={clean}"])
            self.assertEqual(rc, 0, out)
            self.assertIn("2 tool calls", out)
            dirty = f.t / "dirty.jsonl"
            dirty.write_text("\n".join(lines + [
                ev(tu("3", "Read", {"file_path": own + "x/other.md"})),
                ev(tu("4", "Bash", {"command": "cat /opt/elsewhere/repo/MILESTONE.md"})),
                ev(tu("5", "Bash", {"command": "git log -1"})),
                ev({"type": "server_tool_use", "id": "s1", "name": "advisor", "input": {}}),
                ev(tu("6", "WebFetch", {"url": "https://example.org"}))]) + "\n")
            rc, out, _ = quiet(Q.main, ["blindcheck", "--manifest", str(f.manifest), "--transcript", f"{p['name']}={dirty}"])
            self.assertEqual(rc, 1)
            self.assertIn("6 tool calls", out)                  # the server tool call is counted apart
            self.assertIn("paths outside the folder 2", out)
            self.assertIn("other tools 1", out)
            self.assertIn("(server_tool_use) 1 {'advisor': 1}", out)
            self.assertIn("without an absolute path (they run in the start folder) 1", out)


class Precheck(unittest.TestCase):
    def build(self, d):
        f = Fx(d)
        w = f.t / "w"
        ans = w / "line_j" / "answers"
        ans.mkdir(parents=True)
        settings = {"line": "J", "batch": 8, "max_tokens": 2048, "temp": 0.0, "seed": 0, "input": {"sha256": "aa"}, "cases": {"n": 30}}
        led = ["| date | start | end | hours | what | exclusive |", "|---|---|---|---|---|---|"]
        for k, arm in enumerate(ARMS):
            src = (f.t / f"ans_{k}.jsonl").read_bytes()
            if arm == "ctl_4bit":                    # complete the stub arm: the precheck wants every case answered
                src += (json.dumps({"id": f.ids[5], "answer": "x", "truncated": False, "empty": False}) + "\n").encode()
            (ans / f"{arm}.jsonl").write_bytes(src)
            s = dict(settings, arm=arm, step=Q.ARM_STEP[arm], model=f"m/{arm}", model_tree_hash=str(k) * 64,
                     precision="4bit" if "4bit" in arm or arm == "baseline" else "bf16")
            if arm == "baseline":
                s.update(cases={"n": 15}, input={"sha256": "bb"})
            sess = [{"step": Q.ARM_STEP[arm], "start": "s"}] * (2 if arm == "dpo_4bit" else 1)
            meta = {"settings": s, "started": "2026-12-03T06:54:02+01:00", "state": "done", "sessions": sess}
            (ans / f"{arm}.meta.json").write_text(json.dumps(meta))
            (ans / f"{arm}.done").write_text(json.dumps({"rows_sha256": hashlib.sha256(src).hexdigest(), "meta_settings_sha256":
                                                         hashlib.sha256(json.dumps(s, sort_keys=True).encode()).hexdigest()}))
            (ans / f"{arm}.jsonl.settings.json").write_text(json.dumps({"mode": "answer", "temp": 0.0, "model": f"m/{arm}",
                                                                        "input_sha256": "bb" if arm == "baseline" else "aa"}))
            (ans / f"{arm}.jsonl.done").write_text("{}")
            for _ in sess:
                led.append(f"| 2026-12-03 | 01:00 | 02:00 | 1.00 | line J {Q.ARM_STEP[arm]} {arm}, Q4's answers, batch 8 (B231, rc 0) | yes |")
        (w / "night6.done").write_text("{}")
        (w / "line_i_e2.done").write_text(json.dumps({"line_j_arms": {"DPO-BF16": True, "control-BF16": True, "DPO-4": True,
                                                                      "control-4": True}}))
        (w / "line_j" / "line_j.done").write_text("{}")
        (f.t / "ledger.md").write_text("\n".join(led) + "\n")
        (f.t / "chain.log").write_text("[J3] the settings equal the record of 2026-12-03T06:54:02+01:00 (resume by id: ...)\n")
        argv = ["precheck", "--work-root", str(w), "--items", str(f.t / "items.jsonl"), "--baseline-ids", str(f.t / "baseline_ids.txt"),
                "--ledger", str(f.t / "ledger.md"), "--chain-log", str(f.t / "chain.log"), "--epochs", "2"]
        return f, w, ans, argv

    def test_ready_on_complete_stubs(self):
        with tempfile.TemporaryDirectory() as d:
            f, w, ans, argv = self.build(d)
            rc, out, err = quiet(Q.main, argv)
            self.assertEqual(rc, 0, out + err)
            self.assertIn("PRECHECK: READY TO BUNDLE", out)
            self.assertIn("J4 ctl_4bit: answered 30 of 30", out)
            self.assertIn("J3 dpo_4bit: answered 30 of 30, missing 0, empty 1, errored 0, truncated 0", out)
            self.assertIn("J2 ctl_bf16: answered 30 of 30, missing 0, empty 0, errored 0, truncated 1", out)
            self.assertIn("J0 baseline: answered 15 of 15", out)
            self.assertIn("J3 dpo_4bit: 2 sessions under one settings record", out)
            for arm in ARMS:
                self.assertNotIn("Answer ", out)

    def test_not_ready_names_what_is_wrong(self):
        with tempfile.TemporaryDirectory() as d:
            f, w, ans, argv = self.build(d)
            (ans / "ctl_4bit.done").unlink()
            m = json.loads((ans / "dpo_bf16.meta.json").read_text())
            m["settings"]["max_tokens"] = 1024
            (ans / "dpo_bf16.meta.json").write_text(json.dumps(m))
            (f.t / "chain.log").write_text("")
            rows = (ans / "dpo_4bit.jsonl").read_text().splitlines()
            (ans / "dpo_4bit.jsonl").write_text("\n".join(rows[:-2]) + "\n")
            rc, out, _ = quiet(Q.main, argv)
            self.assertEqual(rc, 1)
            self.assertIn("PRECHECK: NOT READY", out)
            self.assertIn("ctl_4bit: .done or .meta.json absent", out)
            self.assertIn("settings differ across the arms: ['max_tokens']", out)
            self.assertIn("J3: sessions and settings records do not agree", out)
            self.assertIn("dpo_4bit: missing 2", out)
            self.assertIn("dpo_4bit: .done does not match the rows or the settings", out)

    def test_ledger_rows_against_sessions(self):
        with tempfile.TemporaryDirectory() as d:
            f, w, ans, argv = self.build(d)
            led = (f.t / "ledger.md").read_text().splitlines()
            (f.t / "ledger.md").write_text("\n".join(l for l in led if "J3 dpo_4bit" not in l) + "\n")
            rc, out, _ = quiet(Q.main, argv)
            self.assertEqual(rc, 1)
            self.assertIn("J3: 0 ledger rows, 2 sessions", out)

    def test_arm_names_match_line_j(self):
        import m8_line_j_lib as LJ
        self.assertEqual({LJ.ARM[s][0]: s for s in LJ.STEPS}, Q.ARM_STEP)


if __name__ == "__main__":
    unittest.main()
