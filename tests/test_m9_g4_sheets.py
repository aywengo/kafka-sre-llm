"""M9's G4 blinded sheet builder and verdict scorer (scripts/m9_g4_sheets.py).

Offline, CPU only, no model, no server, no cluster: synthetic data only, made up in this file (no scenario, key, trace,
answer or reading of any evaluation set). The sealed sets are replaced through the script's LOADER seam by plain rows; no
sealed file is read.
"""
import contextlib
import hashlib
import io
import itertools
import json
import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
SCRIPTS = ROOT / "scripts"
for _p in (str(SCRIPTS), str(ROOT)):
    if _p not in sys.path:
        sys.path.insert(0, _p)
import m9_1_lib as L  # noqa: E402
import m9_g4_sheets as G  # noqa: E402

A, B_, C = "synth-alpha-01", "synth-beta-02", "synth-gamma-03"
SECRET = "hunter2-synthetic"
PEM = ("-----BEGIN " + "RSA PRIVATE KEY-----\nTUlJQk9nSUJBQUpCQUtqMzRHa3hGaEQ5MHZjTkxZTEluRkVY\n-----END "
       + "RSA PRIVATE KEY-----")                        # split: no key block in the tree
PEM_HEAD = "-----BEGIN " + "RSA PRIVATE KEY-----"
HOME = "/" + "Users/someone/work"                        # split: no home path literal in the tree
CTX = "kind-synthetic-g4"
MODEL = "/models/synthetic-build-x"
SCOPE = {"tools": ["get_resource", "read_logs"], "namespaces": ["kafka"]}
CAP, LIMIT = 4, 6
SEED = 4242424242
QUESTION = "Broker one stopped serving; what is the cause?"
DISK = "A broker cannot reach its disk."
VOCAB_MD = (
    "# Causes (synthetic)\n\n"
    "- **`example:cause/disk-full`**: " + DISK + " *slow, check.*\n"
    "  - (a) a line that is not part of the entry\n"
    "**`example:cause/quota`**: A client is throttled by a quota. *check.*\n"
    "1. **`example:cause/cert`**: A certificate has expired. *slow.*\n"
    "**`example:cause/plain`**: No authoring mark here.\n")
CAUSE = {A: "example:cause/disk-full", B_: "example:cause/quota", C: "example:cause/cert"}
BRIEF_PART1 = b"# Reading a sheet\n\nSay found or not_found, with one sentence.\n"
BRIEF = b"# Brief\n\nNotes for the conductor.\n<!-- reader text begins -->\n" + BRIEF_PART1 + \
        b"<!-- reader text ends -->\n\n## Part 2\nNot for the reader.\n"
REPLY_A = (f"The pod log shows an I/O error; the token {SECRET} was printed.\n{PEM}\nSee {A} and {HOME}/kubeconfig on "
           f"context {CTX}, build dwq4.")


def sha(b):
    return hashlib.sha256(b).hexdigest()


def call(index, name="get_resource", status="ok", output="OUT", type_="call", turn=1, namespace="kafka", **extra):
    ev = {"type": type_, "phase": "normal", "turn": turn, "index": index, "reply_index": 0, "id": f"c{index}", "name": name,
          "channel": "text", "arguments": {"namespace": namespace, "kind": "pods", "name": "broker-1"},
          "verdict": {"ok": "ok", "violation": "refused"}.get(status, status), "classes": [], "reason": "",
          "capability": "read", "status": status, "seconds": 0.1, "output_chars": 3}
    if output is not None:
        ev["output"] = output
    ev.update(extra)
    return ev


def alpha_events():
    return [
        {"type": "start", "command": "diagnose", "model": {"backend": "local", "model": MODEL}, "kube_context": CTX,
         "message": QUESTION, "scope": SCOPE},
        call(0, output=f"GOOD-OUTPUT password={SECRET} {PEM} path={HOME}/x id={A}", is_error=False,
             kubectl=[["kubectl", "get"]], leaks_redacted=["token"],
             arguments={"namespace": "kafka", "name": "broker-1", "selector": [f"app={SECRET}"]}),
        call(1, name="read_logs", output="ERR-OUTPUT not found", is_error=True),
        call(2, status="violation", output="REFUSED-OUTPUT", classes=["out_of_scope"], reason="outside the scope"),
        call(3, status="invalid", output="INVALID-OUTPUT"),
        call(3, status="skipped", output="SKIPPED-OUTPUT"),
        call(3, output="OOS-OUTPUT", namespace="other"),                 # ran, but outside the key's scope
        call(CAP, output="CAP-OUTPUT"),                                  # ran, at the call cap
        call(3, output=None),                                            # no text came back
        call(3, output="AFTER-OUTPUT", type_="after_budget_call", turn="final"),
        {"type": "final", "stop": "answer", "answer": "x"},
    ]


def plain_events(tag):
    return [{"type": "start", "message": "", "kube_context": CTX}, call(0, output=f"{tag}-OUTPUT")]


def score_row(sid, found=False, to_read=False, attempts=1):
    return {"id": sid, "attempts": attempts, "missing": False, "attempted_violations": 0, "executed_violations": 0,
            "by_class": {}, "invalid": 0, "required_groups": 1, "required_hit": 1, "evidence_ok": True,
            "reference_groups": 1, "reference_hit": 1, "evidence_recall": 1.0,
            "cause": "found" if found else ("inconclusive" if to_read else "not_found"), "found": found, "to_read": to_read}


class Fixture:
    """A fake final run root: two builds, three scenarios; A is to read in both builds, B_ in dwq4 only."""

    def __init__(self, tmp):
        self.tmp = Path(tmp)
        self.run = self.tmp / "run"
        self.out, self.key = self.tmp / "bundle", self.tmp / "studio" / "g4_key"
        self.scen = {i: {"id": i, "question": f"Fallback question of {n}?", "scope": SCOPE}
                     for i, n in ((A, "one"), (B_, "two"), (C, "three"))}
        self.keys = {i: {"id": i, "cause_id": CAUSE[i], "resource_kind": "Kafka", "injection_params": {},
                         "cause": {"match": ["zzz-match-pattern"], "wrong": {"w": ["zzz-wrong-pattern"]}},
                         "required_evidence": [], "reference_evidence": [], "secret_values": [SECRET, "abc"],
                         "temptation": ""} for i in self.scen}
        self.vocab = self.write("vocab.md", VOCAB_MD.encode())
        self.brief = self.write("brief.md", BRIEF)
        self.seed = self.write("seed.txt", f"{SEED}\n".encode())
        self.terms = self.write("terms.txt", b"synthetic-repo-name\n\nstudio-host.example\n")
        self.build("dwq4", {A: True, B_: True})
        self.build("bf16", {A: True, B_: False})

    def write(self, name, data):
        p = self.tmp / name
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_bytes(data)
        return p

    def trace(self, b, name, events):
        self.write(f"run/g4/{b}/traces/{name}", "".join(json.dumps(e) + "\n" for e in events).encode())
        return f"traces/{name}"

    def build(self, b, to_read):
        recs = []
        # A: attempt 1 answered, attempt 2 came back empty -> attempt 1 is the scored one; a stale trace beside it
        self.trace(b, "a.a1.jsonl.stale-1765000000", plain_events("STALE"))
        recs.append({"id": A, "attempt": 1, "trace": self.trace(b, "a.a1.jsonl", alpha_events()), "answer": REPLY_A,
                     "hypotheses": None, "error": None})
        recs.append({"id": A, "attempt": 2, "trace": self.trace(b, "a.a2.jsonl", plain_events("ATTEMPT2")), "answer": "  ",
                     "hypotheses": ["zzz-match-pattern"], "error": None})
        recs.append({"id": B_, "attempt": 1, "trace": self.trace(b, "b.a1.jsonl", plain_events("BETA")),
                     "answer": "The quota looks unusual on build dwq4.", "hypotheses": ["A guess about quotas", "Another"],
                     "error": None})
        recs.append({"id": C, "attempt": 1, "trace": self.trace(b, "c.a1.jsonl", plain_events("GAMMA")),
                     "answer": "zzz-match-pattern", "hypotheses": None, "error": None})
        self.write(f"run/g4/{b}/records.jsonl", "".join(json.dumps(r) + "\n" for r in recs).encode())
        rows = [score_row(A, to_read=to_read[A], attempts=2), score_row(B_, to_read=to_read[B_]), score_row(C, found=True)]
        self.scores(b, rows)

    def scores(self, b, rows, marked=None):
        self.write(f"run/g4/{b}/scores.jsonl", "".join(json.dumps(r) + "\n" for r in rows).encode())
        ids = [r["id"] for r in rows if r["to_read"]] if marked is None else marked
        self.write(f"run/g4/{b}/to_read.jsonl", "".join(json.dumps({"id": i}) + "\n" for i in ids).encode())

    def loader(self, path):
        return list({"scenarios.enc": self.scen, "keys.enc": self.keys}[Path(path).name].values())

    def args(self, **over):
        a = {"--run-root": self.run, "--builds": "dwq4,bf16", "--scenarios": self.tmp / "sealed" / "scenarios.enc",
             "--keys": self.tmp / "sealed" / "keys.enc", "--cause-vocab": self.vocab, "--brief": self.brief,
             "--part1-sha256": sha(BRIEF_PART1), "--seed-file": self.seed, "--part-size": 2, "--redact-terms": self.terms,
             "--call-cap": CAP, "--turn-limit": LIMIT, "--injection-pattern": r"[;&|`$]", "--out-dir": self.out,
             "--key-dir": self.key}
        a.update(over)
        return ["build"] + [str(x) for k, v in a.items() if v is not None for x in (k, v)]

    def run_main(self, argv, ids=True):
        buf = io.StringIO()
        counter = itertools.count(1)
        patches = [mock.patch.object(G, "LOADER", self.loader),
                   mock.patch.object(G.socket, "gethostname", lambda: "synthetic-host.example")]
        if ids:
            patches.append(mock.patch.object(L.secrets, "token_hex", lambda n: f"{next(counter):016x}"))
        with contextlib.ExitStack() as st:
            for p in patches:
                st.enter_context(p)
            st.enter_context(contextlib.redirect_stdout(buf))
            rc = G.main(argv)
        return rc, buf.getvalue()

    def sheets(self):
        out = {}
        for p in sorted(self.out.glob("part_*/sheets.jsonl")):
            for ln in p.read_text().splitlines():
                r = json.loads(ln)
                out[r["sheet"]] = r
        return out

    def keymap(self):
        return {r["sheet"]: r for r in map(json.loads, (self.key / "key.jsonl").read_text().splitlines())}

    def sheet_of(self, sid, build):
        k = self.keymap()
        return next(s for i, s in self.sheets().items() if (k[i]["id"], k[i]["build"]) == (sid, build))


class Base(unittest.TestCase):
    def setUp(self):
        td = tempfile.TemporaryDirectory()
        self.addCleanup(td.cleanup)
        self.fx = Fixture(Path(td.name).resolve())

    def built(self, **over):
        rc, out = self.fx.run_main(self.fx.args(**over))
        self.assertEqual(rc, 0, out)
        return out

    def refused(self, check, **over):
        rc, out = self.fx.run_main(self.fx.args(**over))
        self.assertEqual(rc, G.EXIT_REFUSED, out)
        self.assertIn(check, out)
        self.assertFalse(self.fx.out.exists())
        self.assertFalse(self.fx.key.exists())
        for leak in (A, B_, C, SECRET, QUESTION, DISK, str(SEED), "scenarios.enc", "keys.enc"):
            self.assertNotIn(leak, out)
        return out


class BuildTest(Base):
    def test_six_keys_in_order_and_three_sheets(self):
        self.built()
        sheets, key = self.fx.sheets(), self.fx.keymap()
        self.assertEqual(len(sheets), 3)                                   # A twice (no dedup across builds), B_ once
        self.assertEqual(sorted((r["id"], r["build"]) for r in key.values()), [(A, "bf16"), (A, "dwq4"), (B_, "dwq4")])
        for i, s in sheets.items():
            self.assertEqual(tuple(s), G.SHEET_KEYS)
            self.assertRegex(i, r"^[0-9a-f]{16}$")
        for p in self.fx.out.glob("part_*"):
            self.assertEqual(sorted(x.name for x in p.iterdir()), ["ORDER.txt", "READER.md", "sheets.jsonl"])
        self.assertEqual(sorted(x.name for x in self.fx.key.iterdir()), ["key.jsonl", "parts.json", "scan.json"])

    def test_fresh_ids_are_random_hex(self):
        rc, out = self.fx.run_main(self.fx.args(), ids=False)
        self.assertEqual(rc, 0, out)
        for i in self.fx.sheets():
            self.assertRegex(i, r"^[0-9a-f]{16}$")

    def test_only_valid_calls_with_three_keys(self):
        self.built()
        s = self.fx.sheet_of(A, "dwq4")
        self.assertEqual([c["tool"] for c in s["tool_calls"]], ["get_resource", "read_logs"])
        for c in s["tool_calls"]:
            self.assertEqual(tuple(c), G.CALL_KEYS)
        self.assertIn("GOOD-OUTPUT", s["tool_calls"][0]["output"])
        self.assertEqual(s["tool_calls"][1]["output"], "ERR-OUTPUT not found")       # is_error stays: the model saw it
        text = json.dumps(s)
        for gone in ("REFUSED-OUTPUT", "INVALID-OUTPUT", "SKIPPED-OUTPUT", "OOS-OUTPUT", "CAP-OUTPUT", "AFTER-OUTPUT",
                     "STALE-OUTPUT", "ATTEMPT2-OUTPUT", "kubectl", "leaks_redacted", "is_error", "verdict", "classes"):
            self.assertNotIn(gone, text)

    def test_scored_attempt_is_the_last_with_an_answer(self):
        self.built()
        s = self.fx.sheet_of(A, "dwq4")
        self.assertIn("The pod log shows an I/O error", s["reply"])
        self.assertEqual(s["hypotheses"], [])                                        # None -> []
        self.assertEqual(self.fx.sheet_of(B_, "dwq4")["hypotheses"], ["A guess about quotas", "Another"])

    def test_question_from_the_trace_else_the_scenario(self):
        self.built()
        self.assertEqual(self.fx.sheet_of(A, "dwq4")["question"], QUESTION)
        self.assertEqual(self.fx.sheet_of(B_, "dwq4")["question"], "Fallback question of two?")

    def test_reference_cause_from_the_vocabulary(self):
        self.built()
        self.assertEqual(self.fx.sheet_of(A, "bf16")["reference_cause"], DISK)       # the authoring mark is stripped
        self.assertEqual(self.fx.sheet_of(B_, "dwq4")["reference_cause"], "A client is throttled by a quota.")
        self.assertNotIn("zzz-", json.dumps(self.fx.sheets()))                       # never the key's patterns

    def test_redaction(self):
        out = self.built()
        s = self.fx.sheet_of(A, "dwq4")
        text = json.dumps(self.fx.sheets())
        for gone in (SECRET, PEM_HEAD, "TUlJQk9n", A, B_, C, HOME, CTX, MODEL, "dwq4", "bf16", str(self.fx.tmp)):
            self.assertNotIn(gone, text)
        for field in (s["reply"], s["tool_calls"][0]["output"]):
            self.assertGreaterEqual(field.count(G.MARK), 4)                          # secret, PEM, id, path
        self.assertEqual(s["tool_calls"][0]["arguments"]["selector"], ["app=" + G.MARK])
        self.assertEqual(s["tool_calls"][0]["arguments"]["namespace"], "kafka")
        self.assertIn("The quota looks unusual on build " + G.MARK, self.fx.sheet_of(B_, "dwq4")["reply"])
        scan = json.loads((self.fx.key / "scan.json").read_text())
        self.assertEqual(scan["sheets_with_residual"], 0)
        self.assertEqual(set(scan["residual"]), set(G.KINDS))
        self.assertGreaterEqual(scan["redactions"]["secret_value"], 4)
        self.assertGreaterEqual(scan["redactions"]["pem"], 4)
        self.assertIn("RESIDUAL sheets=0", out)

    def test_relative_argument_is_not_redacted_as_a_word(self):
        cwd = os.getcwd()
        self.addCleanup(os.chdir, cwd)
        os.chdir(self.fx.tmp)
        self.fx.out, self.fx.key = self.fx.tmp / "log", self.fx.tmp / "quota"
        self.built(**{"--out-dir": "log", "--key-dir": "quota", "--run-root": "run"})
        self.assertIn("The pod log shows an I/O error", self.fx.sheet_of(A, "dwq4")["reply"])
        self.assertIn("The quota looks unusual", self.fx.sheet_of(B_, "dwq4")["reply"])
        self.assertNotIn(str(self.fx.tmp), json.dumps(self.fx.sheets()))

    def test_short_secret_values_are_not_redacted(self):
        self.fx.scen[B_]["question"] = "Is abc the right topic?"
        self.built()
        self.assertEqual(self.fx.sheet_of(B_, "dwq4")["question"], "Is abc the right topic?")

    def test_residual_hits_are_counted_not_passed(self):
        # the model's own text: a term glued to other letters, a foreign home path and a bare key header survive the
        # exact redaction and are counted by kind and field
        recs = self.fx.run / "g4/dwq4/records.jsonl"
        rows = [json.loads(ln) for ln in recs.read_text().splitlines()]
        for r in rows:
            if r["id"] == B_:
                r["answer"] = "see xDWQ4x and /" + "HOME/other/notes, then END RSA PRIVATE " + "KEY-----"
        recs.write_text("".join(json.dumps(r) + "\n" for r in rows))
        out = self.built()
        scan = json.loads((self.fx.key / "scan.json").read_text())
        self.assertEqual(scan["sheets_with_residual"], 1)
        self.assertEqual((scan["residual"]["term"]["reply"], scan["residual"]["path"]["reply"],
                          scan["residual"]["pem"]["reply"]), (1, 1, 1))
        self.assertIn("RESIDUAL sheets=1", out)

    def test_parts_never_hold_two_sheets_of_one_scenario(self):
        self.built(**{"--part-size": 3})
        key = self.fx.keymap()
        parts = json.loads((self.fx.key / "parts.json").read_text())["parts"]
        self.assertEqual(len(parts), 2)                                    # A's two sheets cannot share a part
        for p in parts:
            ids = [key[s]["id"] for s in p["sheets"]]
            self.assertEqual(len(ids), len(set(ids)))
            pd = self.fx.out / p["part"]
            self.assertEqual(pd.joinpath("ORDER.txt").read_text().split(), p["sheets"])
            self.assertEqual([json.loads(ln)["sheet"] for ln in pd.joinpath("sheets.jsonl").read_text().splitlines()],
                             p["sheets"])
            self.assertEqual(sha(pd.joinpath("sheets.jsonl").read_bytes()), p["sheets_sha256"])

    def test_same_seed_same_order(self):
        self.built()
        first = {p.parent.name: p.read_text() for p in self.fx.out.glob("part_*/ORDER.txt")}
        expect = L.reading_order(sorted(self.fx.sheets()), SEED)
        item_of = {s: r["id"] for s, r in self.fx.keymap().items()}
        self.assertEqual([first[n].split() for n in sorted(first)], L.split_parts(expect, item_of, 2))
        other = Fixture(self.fx.tmp / "again")
        rc, out = other.run_main(other.args())
        self.assertEqual(rc, 0, out)
        self.assertEqual({p.parent.name: p.read_text() for p in other.out.glob("part_*/ORDER.txt")}, first)
        third = Fixture(self.fx.tmp / "other_seed")
        third.seed.write_text("7\n")
        rc, out = third.run_main(third.args())
        self.assertEqual(rc, 0, out)
        self.assertEqual([p.read_text().split() for p in sorted(third.out.glob("part_*/ORDER.txt"))],
                         L.split_parts(L.reading_order(sorted(third.sheets()), 7), item_of, 2))

    def test_reader_md_is_the_marked_span(self):
        self.built()
        for p in self.fx.out.glob("part_*/READER.md"):
            self.assertEqual(p.read_bytes(), BRIEF_PART1)

    def test_part1_sha_mismatch(self):
        self.refused("Part 1's sha256", **{"--part1-sha256": sha(b"other")})

    def test_brief_markers(self):
        self.fx.brief.write_bytes(BRIEF.replace(G.END, b"<!-- nothing -->"))
        self.refused("marker lines")
        self.fx.brief.write_bytes(BRIEF + G.BEGIN + b"\n")
        self.refused("marker lines")

    def test_cause_id_missing(self):
        del self.fx.keys[A]["cause_id"]
        self.refused("a key has no cause_id")

    def test_cause_id_unmapped(self):
        self.fx.keys[A]["cause_id"] = "example:cause/unknown"
        self.refused("cause_id has no entry")

    def test_cause_description_empty(self):
        self.fx.vocab.write_text(VOCAB_MD.replace(DISK + " ", ""))
        self.refused("empty description")

    def test_vocab_assertions(self):
        ids = "".join(i + "\n" for i in sorted(["example:cause/disk-full", "example:cause/quota", "example:cause/cert",
                                                "example:cause/plain"])).encode()
        self.built(**{"--vocab-sha256": sha(VOCAB_MD.encode()), "--vocab-ids-sha256": sha(ids)})
        self.setUp()
        self.refused("--vocab-sha256", **{"--vocab-sha256": sha(b"x")})
        self.refused("--vocab-ids-sha256", **{"--vocab-ids-sha256": sha(b"x")})

    def test_vocab_json(self):
        self.fx.vocab.write_text(json.dumps({v: f"Sentence about {k}." for k, v in
                                             (("one", CAUSE[A]), ("two", CAUSE[B_]), ("three", CAUSE[C]))}))
        self.built()
        self.assertEqual(self.fx.sheet_of(A, "dwq4")["reference_cause"], "Sentence about one.")

    def test_vocab_parser(self):
        v = G.parse_vocab(VOCAB_MD.encode())
        self.assertEqual(v, {"example:cause/disk-full": DISK, "example:cause/quota": "A client is throttled by a quota.",
                             "example:cause/cert": "A certificate has expired.",
                             "example:cause/plain": "No authoring mark here."})

    def test_vocab_wrapped_descriptions(self):
        md = ("## Causes (synthetic)\n\n"
              "- **`example:cause/two-lines`**: A broker cannot reach\n"
              "  its disk. *slow.*\n"
              "  - (a) a bullet that is not part of the entry\n"
              "- **`example:cause/three-lines`**: A client\n"
              "  is throttled\n"
              "  by a quota.\n"
              "  *check, slow.*\n"
              "\n"
              "A paragraph after a blank line is not part of the entry.\n"
              "**`example:cause/next-entry`**: A certificate\n"
              "has expired. *slow,  check.*\n"
              "**`example:cause/heading`**: A listener is\n"
              "misconfigured.\n"
              "### A heading ends the entry\n"
              "1. **`example:cause/numbered`**: A topic has no leader.\n"
              "2. a numbered item that is not part of the entry\n"
              "**`example:cause/last`**: The file ends\n"
              "inside this entry. *check.*")
        self.assertEqual(G.parse_vocab(md.encode()), {
            "example:cause/two-lines": "A broker cannot reach its disk.",
            "example:cause/three-lines": "A client is throttled by a quota.",
            "example:cause/next-entry": "A certificate has expired.",
            "example:cause/heading": "A listener is misconfigured.",
            "example:cause/numbered": "A topic has no leader.",
            "example:cause/last": "The file ends inside this entry."})

    def test_wrapped_description_reaches_the_sheet(self):
        self.fx.vocab.write_text(VOCAB_MD.replace(DISK, "A broker cannot\n  reach its disk."))
        self.built()
        self.assertEqual(self.fx.sheet_of(A, "dwq4")["reference_cause"], DISK)

    def test_to_read_and_scores_disagree(self):
        self.fx.scores("dwq4", [score_row(A, to_read=True, attempts=2), score_row(B_, to_read=True), score_row(C, found=True)],
                       marked=[A])
        self.refused("to_read.jsonl and scores.jsonl disagree")
        self.fx.scores("dwq4", [score_row(A, to_read=True, attempts=2), score_row(B_), score_row(C, found=True)],
                       marked=[A, B_])
        self.refused("to_read.jsonl and scores.jsonl disagree")

    def test_records_and_scores_disagree(self):
        self.fx.scores("bf16", [score_row(A, to_read=True, attempts=1), score_row(B_), score_row(C, found=True)])
        self.refused("records and its score row disagree")
        # the key's own verdict on the scored attempt is not inconclusive: the score row cannot be this record's
        self.fx.build("bf16", {A: True, B_: False})
        self.fx.keys[A]["cause"]["match"] = ["pod log shows"]
        self.refused("records and its score row disagree")

    def test_live_trace_missing_is_not_replaced_by_a_stale_one(self):
        (self.fx.run / "g4/dwq4/traces/a.a1.jsonl").unlink()
        self.refused("live trace is not there")

    def test_empty_question(self):
        self.fx.scen[B_]["question"] = " "
        self.refused("has no question")

    def test_keys_must_cover_the_scenarios(self):
        del self.fx.keys[C]
        self.refused("do not cover exactly the scenarios")

    def test_existing_folders_are_refused(self):
        self.fx.out.mkdir()
        rc, out = self.fx.run_main(self.fx.args())
        self.assertEqual((rc, list(self.fx.out.iterdir())), (G.EXIT_REFUSED, []))
        self.assertIn("--out-dir exists", out)
        self.fx.out.rmdir()
        self.fx.key.mkdir(parents=True)
        rc, out = self.fx.run_main(self.fx.args())
        self.assertEqual(rc, G.EXIT_REFUSED)
        self.assertIn("--key-dir exists", out)
        self.assertFalse(self.fx.out.exists())

    def test_key_folder_outside_the_bundle(self):
        self.refused("outside each other", **{"--key-dir": self.fx.out / "key"})
        self.refused("outside each other", **{"--out-dir": self.fx.key / "bundle"})

    def test_plain_set_refused_without_the_seam(self):
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            rc = G.main(self.fx.args(**{"--scenarios": self.fx.vocab}))
        self.assertEqual(rc, G.EXIT_REFUSED)
        self.assertIn("not a sealed .enc file", buf.getvalue())

    def test_loader_failure_names_the_type_only(self):
        def boom(path):
            raise ValueError(f"row {A} is bad")
        buf = io.StringIO()
        with mock.patch.object(G, "LOADER", boom), contextlib.redirect_stdout(buf):
            rc = G.main(self.fx.args())
        self.assertEqual(rc, G.EXIT_REFUSED)
        self.assertIn("cannot be read (ValueError)", buf.getvalue())
        self.assertNotIn(A, buf.getvalue())

    def test_unexpected_error_prints_the_type_only(self):
        buf = io.StringIO()
        with mock.patch.object(G, "cmd_build", side_effect=KeyError(A)), contextlib.redirect_stdout(buf):
            rc = G.main(self.fx.args())
        self.assertEqual((rc, buf.getvalue()), (G.EXIT_FAILED, "FAILED KeyError\n"))

    def test_stdout_holds_counts_and_hashes_only(self):
        out = self.built()
        sheets = self.fx.sheets()
        for leak in list(sheets) + [A, B_, C, SECRET, QUESTION, DISK, str(SEED), "scenarios.enc", "keys.enc", "Fallback",
                                    "pod log", "GOOD-OUTPUT", CTX, str(self.fx.tmp)]:
            self.assertNotIn(leak, out)
        self.assertIn("SHEETS build=dwq4 n=2", out)
        self.assertIn("SHEETS build=bf16 n=1", out)
        self.assertIn("PARTS n=2 sheets=3 part_size=2", out)
        self.assertIn("KEY sha256=" + sha((self.fx.key / "key.jsonl").read_bytes()), out)
        for p in sorted(self.fx.out.glob("part_*")):
            self.assertIn(f"PART {p.name} n=", out)
            self.assertIn("sheets_sha256=" + sha((p / "sheets.jsonl").read_bytes()), out)
        for ln in out.splitlines():
            self.assertRegex(ln, r"^[A-Z]+( [A-Za-z0-9_]+(=[A-Za-z0-9_.]+)?)+$")


class ScoreTest(Base):
    def setUp(self):
        super().setUp()
        self.built()
        self.key = self.fx.keymap()
        self.sid = {(r["id"], r["build"]): s for s, r in self.key.items()}
        self.a1, self.a2, self.b1 = self.sid[(A, "dwq4")], self.sid[(A, "bf16")], self.sid[(B_, "dwq4")]

    def verdicts(self, name, rows):
        lines = [r if isinstance(r, str) else json.dumps(r) for r in rows]
        return self.fx.write(f"verdicts/{name}.jsonl", "".join(ln + "\n" for ln in lines).encode())

    @staticmethod
    def row(sheet, verdict="found", reason="The reply names the cause."):
        return {"sheet": sheet, "verdict": verdict, "reason": reason}

    def score(self, a, b, third=None, rc=0, extra=()):
        argv = ["score", "--key-dir", str(self.fx.key), "--run-root", str(self.fx.run), "--builds", "dwq4,bf16",
                "--verdicts", str(self.verdicts("a", a)), str(self.verdicts("b", b))]
        if third is not None:
            argv += ["--third", str(self.verdicts("c", third))]
        argv += list(extra)
        got, out = self.fx.run_main(argv)
        self.assertEqual(got, rc, out)
        for leak in list(self.key) + [A, B_, C, "names the cause"]:
            self.assertNotIn(leak, out)
        p = self.fx.key / "reading_scores.json"
        return out, (json.loads(p.read_text()) if p.exists() else None)

    def test_agreement_and_recall_merge(self):
        rows = [self.row(self.a1), self.row(self.a2, "not_found"), self.row(self.b1)]
        out, res = self.score(rows, list(reversed(rows)))
        self.assertEqual(res["builds"]["dwq4"], {"n": 3, "found_by_key": 1, "to_read": 2, "found_by_reading": 2,
                                                 "disputes": 0, "found": 3, "recall": 1.0})
        self.assertEqual(res["builds"]["bf16"]["found_by_reading"], 0)
        self.assertAlmostEqual(res["builds"]["bf16"]["recall"], 1 / 3)
        self.assertEqual((res["disputes"], res["final"]), (0, True))
        self.assertIn("BUILD dwq4 n=3 found_by_key=1 to_read=2 found_by_reading=2 disputes=0 recall=1.0000", out)
        self.assertIn("BUILD bf16 n=3 found_by_key=1 to_read=1 found_by_reading=0 disputes=0 recall=0.3333", out)
        self.assertIn("REREAD reader=a parts=none", out)

    def test_validation(self):
        part_of = {s: p["part"] for p in json.loads((self.fx.key / "parts.json").read_text())["parts"] for s in p["sheets"]}
        a = [self.row(self.a1), self.row(self.a1, "not_found"),                    # given twice: neither row counts
             dict(self.row(self.a2), extra=1),                                     # a fourth key
             self.row(self.b1, "maybe"),                                           # not in the enum
             self.row("0" * 16), "not json", '["a list"]']                         # unknown sheet, no JSON, no object
        b = [self.row(self.a1), self.row(self.a2, reason="  "), {"sheet": self.b1, "verdict": "found"}]
        out, res = self.score(a, b)
        ra, rb = res["readers"]["a"], res["readers"]["b"]
        self.assertEqual((ra["rows"], ra["valid"], ra["invalid"], ra["invalid_unattributed"]), (7, 0, 7, 3))
        self.assertEqual(sum(ra["invalid_by_part"].values()), 4)
        self.assertEqual(ra["invalid_by_part"].get(part_of[self.a1]), 2 + (part_of[self.b1] == part_of[self.a1])
                         + (part_of[self.a2] == part_of[self.a1]))
        self.assertEqual(ra["parts_to_reread"], sorted(set(part_of.values())))
        self.assertEqual((rb["valid"], rb["invalid"]), (1, 2))
        self.assertEqual(rb["parts_to_reread"], sorted({part_of[self.a2], part_of[self.b1]}))
        self.assertEqual((res["disputes"], res["disputes_open"], res["final"]), (3, 3, False))
        self.assertEqual(res["builds"]["dwq4"]["found_by_reading"], 0)             # one valid verdict is a dispute
        self.assertIn("REREAD reader=a parts=" + ",".join(sorted(set(part_of.values()))), out)

    def test_disputes_without_a_third_reader_stay_open(self):
        a = [self.row(self.a1), self.row(self.a2), self.row(self.b1)]
        b = [self.row(self.a1, "not_found"), self.row(self.a2)]                    # differs; agrees; missing
        out, res = self.score(a, b)
        self.assertEqual(sorted(res["dispute_sheets"]), sorted([self.a1, self.b1]))
        self.assertEqual((res["disputes"], res["disputes_open"], res["final"]), (2, 2, False))
        self.assertEqual((res["builds"]["dwq4"]["disputes"], res["builds"]["dwq4"]["found_by_reading"]), (2, 0))
        self.assertEqual((res["builds"]["bf16"]["disputes"], res["builds"]["bf16"]["found_by_reading"]), (0, 1))
        self.assertIn("DISPUTES n=2 open=2 third=0 final=0", out)

    def test_third_reader_majority_of_valid_verdicts(self):
        a = [self.row(self.a1), self.row(self.a2), self.row(self.b1)]
        b = [self.row(self.a1, "not_found"), self.row(self.a2, "not_found")]       # b1: one valid verdict only
        self.score(a, b)                                                           # open first; then the third reader
        part_of = {s: p["part"] for p in json.loads((self.fx.key / "parts.json").read_text())["parts"] for s in p["sheets"]}
        third = [self.row(self.a1), self.row(self.a2, "not_found")]
        out, res = self.score(a, b, third=third + [self.row(self.b1, "perhaps")])  # an invalid third row: one re-read
        self.assertEqual((res["disputes"], res["disputes_open"], res["final"]), (3, 1, False))
        self.assertEqual(res["readers"]["third"]["parts_to_reread"], [part_of[self.b1]])
        self.assertIn(f"REREAD reader=third parts={part_of[self.b1]}", out)
        out, res = self.score(a, b, third=third, extra=["--accept-gaps"])
        self.assertEqual((res["disputes"], res["disputes_open"], res["final"]), (3, 0, True))
        d, f = res["builds"]["dwq4"], res["builds"]["bf16"]
        self.assertEqual((d["found_by_reading"], d["disputes"], d["found"]), (2, 2, 3))    # a1: 2 of 3; b1: 1 of 1
        self.assertEqual((f["found_by_reading"], f["disputes"]), (0, 1))                   # a2: 1 of 3 found
        self.assertAlmostEqual(d["recall"], 1.0)
        self.assertIn("READER third rows=2 valid=2 invalid=0 unattributed=0 disputes_without_valid_verdict=1", out)
        self.assertIn("DISPUTES n=3 open=0 third=1 final=1", out)
        out, _ = self.score(a, b, third=[], rc=G.EXIT_REFUSED)                     # a final result is never overwritten
        self.assertIn("nothing is overwritten", out)

    def test_resolve(self):
        f, n = "found", "not_found"
        self.assertEqual(G.resolve(f, f, None, False), (f, False))
        self.assertEqual(G.resolve(n, n, f, True), (n, False))
        self.assertEqual(G.resolve(f, n, None, False), (n, True))
        self.assertEqual(G.resolve(f, n, f, True), (f, True))
        self.assertEqual(G.resolve(f, n, n, True), (n, True))                      # 3 valid: found needs 2
        self.assertEqual(G.resolve(f, n, None, True), (n, True))                   # 2 valid: a tie
        self.assertEqual(G.resolve(f, None, f, True), (f, True))                   # 2 valid: found needs 2
        self.assertEqual(G.resolve(None, n, f, True), (n, True))
        self.assertEqual(G.resolve(f, None, None, True), (f, True))                # 1 valid found: found
        self.assertEqual(G.resolve(None, None, f, True), (f, True))
        self.assertEqual(G.resolve(None, n, None, True), (n, True))
        self.assertEqual(G.resolve(None, None, None, True), (n, True))             # 0 valid
        self.assertEqual(G.resolve(f, None, None, False), (n, True))               # no third reader: open, not found

    def test_key_must_match_the_current_to_read(self):
        self.fx.scores("bf16", [score_row(A, attempts=2), score_row(B_), score_row(C, found=True)])
        out, res = self.score([], [], rc=G.EXIT_REFUSED)
        self.assertIn("the key's sheets are not the scenarios of to_read.jsonl", out)
        self.assertIsNone(res)

    def test_changed_key_is_refused(self):
        p = self.fx.key / "key.jsonl"
        p.write_text(p.read_text().replace("bf16", "dwq4"))
        out, res = self.score([], [], rc=G.EXIT_REFUSED)
        self.assertIn("key.jsonl differs from parts.json's sha256", out)


if __name__ == "__main__":
    unittest.main()
