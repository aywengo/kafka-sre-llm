"""B45 (installer B, item 5): the serve byte check (scripts/b42_bytecheck_serve.py) and the VM dry-run comparison helper
(scripts/b42_vm_dryrun_compare.py). Offline: synthetic data, no server, no model. One test runs the real emitter on three rows when the
git-ignored inputs of the byte check are present, and is skipped otherwise."""
import contextlib
import copy
import io
import json
import os
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))
import b42_bytecheck_serve as S  # noqa: E402
import b42_vm_dryrun_compare as V  # noqa: E402
import m7_v4_bytecheck as B  # noqa: E402
from kafka_sre_rag import __main__ as cli  # noqa: E402


def run_rec(tag):
    return {m: {"expand": f"e{tag}", "answer": f"a{tag}{m}", "keys": ["max_tokens", "messages", "model"] + (["stream"] if m == "stream" else [])}
            for m in ("plain", "stream")}


def tree(ids, cards_supported=False, **over):
    items = {}
    for i in ids:
        runs = {"ask/nocards": run_rec(i + "n"), "ask/cards": run_rec(i + "c"),
                "serve/nocards": run_rec(i + "n"), "serve/cards": run_rec(i + "c") if cards_supported else None}
        items[i] = {"id": i, "runs": runs, "anchor": {"pack_chars": 100, "n_pack": 2, "cards": {"cards_found": 1, "cards": 1, "chars": 5},
                                                      "sources": [["s", "t", "p"], ["s2", "t2", "p2"]]}}
    return {"package": "/x", "serve_cards_supported": cards_supported, "constants": dict(B.EXPECTED), "items": items,
            "tools_imported": False, "heavy_modules": [], **over}


def rows(ids, zero_cards=()):
    return [{"id": i, "pack": ["a", "b"], "kb_entries": {"pack_chars": 100},
             "lookup": {"cards_found": 0, "cards": 0, "chars": 0} if i in zero_cards else {"cards_found": 1, "cards": 1, "chars": 5},
             "sources": [{"source": "s", "title": "t", "path": "p"}, {"source": "s2", "title": "t2", "path": "p2"}]} for i in ids]


def anchored(t, rs):
    for r in rs:           # the anchors of a row with no cards say zero cards
        if (r["lookup"]["cards"]) == 0:
            t["items"][r["id"]]["anchor"]["cards"] = {"cards_found": 0, "cards": 0, "chars": 0}
    return t


class Report(unittest.TestCase):
    ids = ["d-1", "d-2", "d-3"]

    def go(self, old, new, rs=None):
        rs = rs or rows(self.ids, zero_cards=("d-3",))
        return S.report(anchored(old, rs), anchored(new, rs), rs)

    def test_today_serve_has_no_cards_so_the_verdict_is_partial_and_says_so(self):
        # the rows with zero cards: ask with cards must equal serve without them
        old, new = tree(self.ids), tree(self.ids)
        old["items"]["d-3"]["runs"]["ask/cards"] = run_rec("d-3n")
        lines, verdict = self.go(old, new)
        text = "\n".join(lines)
        self.assertEqual(verdict, "PARTIAL")
        self.assertIn("3/3 identical", text)
        self.assertIn("(a3) rows whose recorded RE answer has no cards (1)", text)
        self.assertIn("not yet supported by serve", text)
        self.assertIn("0/3 compared, not counted as passed", text)

    def test_with_cards_in_serve_the_same_code_compares_them_and_can_pass(self):
        old, new = tree(self.ids), tree(self.ids, cards_supported=True)
        old["items"]["d-3"]["runs"]["ask/cards"] = run_rec("d-3n")      # d-3 has no cards: with and without are the same body
        new["items"]["d-3"]["runs"]["serve/cards"] = run_rec("d-3n")
        lines, verdict = self.go(old, new)
        self.assertEqual(verdict, "PASS")
        self.assertIn("(a2) old ask with cards against new serve with cards: 3/3 identical", "\n".join(lines))
        new["items"]["d-2"]["runs"]["serve/cards"]["stream"]["answer"] = "other"
        lines, verdict = self.go(old, new)
        self.assertEqual(verdict, "FAIL")
        self.assertIn("d-2", "\n".join(lines))

    def test_any_changed_body_fails_and_names_the_item(self):
        for key in ("expand", "answer"):
            for mode in ("plain", "stream"):
                old, new = tree(self.ids), tree(self.ids)
                old["items"]["d-3"]["runs"]["ask/cards"] = run_rec("d-3n")
                new["items"]["d-2"]["runs"]["serve/nocards"][mode][key] = "x"
                lines, verdict = self.go(old, new)
                self.assertEqual(verdict, "FAIL", (key, mode))
                self.assertIn("differing: d-2: request bodies differ", "\n".join(lines))

    def test_zero_card_rows_must_match_asks_body_with_cards_and_a_row_with_cards_is_not_compared_to_it(self):
        old, new = tree(self.ids), tree(self.ids)                            # d-3 has zero cards but ask/cards differs from serve
        lines, verdict = self.go(old, new)
        self.assertEqual(verdict, "FAIL")
        self.assertIn("(a3)", "\n".join(lines))
        self.assertIn("d-3", [l for l in lines if l.startswith("(a3)")][0])

    def test_an_error_in_a_run_is_a_failure(self):
        old, new = tree(self.ids), tree(self.ids)
        old["items"]["d-3"]["runs"]["ask/cards"] = run_rec("d-3n")
        new["items"]["d-1"] = {"id": "d-1", "error": "RuntimeError: serve's pack differs from the recorded pack"}
        lines, verdict = self.go(old, new)
        self.assertEqual(verdict, "FAIL")
        self.assertIn("serve's pack differs", "\n".join(lines))

    def test_a_missing_serve_cards_run_is_not_a_pass_even_if_supported_is_claimed(self):
        old, new = tree(self.ids), tree(self.ids, cards_supported=False)
        new["serve_cards_supported"] = True                                   # claims support but has no run: must fail
        old["items"]["d-3"]["runs"]["ask/cards"] = run_rec("d-3n")
        self.assertEqual(self.go(old, new)[1], "FAIL")

    def test_tools_key_tools_import_and_model_libraries_fail(self):
        for over in (dict(tools_imported=True), dict(heavy_modules=["torch"])):
            old, new = tree(self.ids), tree(self.ids, **over)
            old["items"]["d-3"]["runs"]["ask/cards"] = run_rec("d-3n")
            self.assertEqual(self.go(old, new)[1], "FAIL", over)
        old, new = tree(self.ids), tree(self.ids)
        old["items"]["d-3"]["runs"]["ask/cards"] = run_rec("d-3n")
        new["items"]["d-1"]["runs"]["serve/nocards"]["plain"]["keys"].append("tools")
        lines, verdict = self.go(old, new)
        self.assertEqual(verdict, "FAIL")
        self.assertIn("tools key: ['tools']", "\n".join(lines))

    def test_both_sides_wrong_the_same_way_is_caught_by_the_recorded_row(self):
        old, new = tree(self.ids), tree(self.ids)
        old["items"]["d-3"]["runs"]["ask/cards"] = run_rec("d-3n")
        for t in (old, new):
            t["items"]["d-1"]["anchor"]["pack_chars"] = 99
        lines, verdict = self.go(old, new)
        self.assertEqual(verdict, "FAIL")
        self.assertIn("(anchor)", "\n".join(lines))

    def test_changed_constants_fail(self):
        old, new = tree(self.ids), tree(self.ids)
        old["items"]["d-3"]["runs"]["ask/cards"] = run_rec("d-3n")
        new["constants"]["EXPAND_SYSTEM"] = "0" * 64
        self.assertEqual(self.go(old, new)[1], "FAIL")


class Stub(unittest.TestCase):
    def test_the_stub_transport_answers_the_first_call_with_the_search_terms_and_bodies_are_the_raw_request_bytes(self):
        from kafka_sre_rag import generators
        req = []
        gen = S.stub_generator(generators, "term a, term b", req)
        msgs = [{"role": "user", "content": "q"}]
        text, _, _ = gen.chat(msgs, 10, None)
        self.assertEqual(text, "term a, term b")
        got = []
        gen.chat(msgs, 20, lambda t: got.append(t))
        self.assertEqual("".join(got), "x")
        self.assertEqual(len(req), 2)
        a, b = S.body_record(req), S.body_record(req[::-1])
        self.assertEqual(a["keys"], b["keys"])
        self.assertIn("stream", a["keys"])
        self.assertNotIn("tools", a["keys"])
        self.assertNotEqual(a["expand"], a["answer"])
        self.assertEqual(a["expand"], S.body_record(req)["expand"])           # stable


class RealEmitter(unittest.TestCase):
    """The real emitter on three rows of the recorded RE answers; needs the git-ignored inputs of the byte check."""

    def test_three_rows_run_ask_and_serve_without_a_model_or_a_server(self):
        answers = Path(os.environ.get("B42_ANSWERS") or ROOT / B.DEFAULT_ANSWERS)    # B42_ANSWERS: the answer file, when work/ has no copy
        items = ROOT / B.DEFAULT_ITEMS
        need = [answers, items, ROOT / "work/v3/chunks_s1.jsonl", ROOT / "work/m7/kb/entries_index.jsonl",
                ROOT / "work/m4/catalogues/CATALOGUES.json", ROOT / "runs/v3/INDEX_FROZEN.json"]
        missing = [p.name for p in need if not p.exists()]
        if missing:
            self.skipTest("git-ignored inputs missing: " + ", ".join(missing))
        with tempfile.TemporaryDirectory() as tmp:
            small = Path(tmp) / "three.jsonl"
            small.write_text("\n".join(json.dumps(r) for r in B.read_rows(answers)[:3]) + "\n", encoding="utf-8")
            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                S.emit(ROOT, small, items)
        d = json.loads(out.getvalue().strip().splitlines()[-1])
        self.assertEqual(len(d["items"]), 3)
        for r in d["items"].values():
            self.assertNotIn("error", r, r)
            self.assertEqual(sorted(r["runs"]), ["ask/cards", "ask/nocards", "serve/cards", "serve/nocards"])
            self.assertEqual(r["runs"]["serve/nocards"], r["runs"]["ask/nocards"])
            self.assertEqual(r["runs"]["serve/cards"] is None, not d["serve_cards_supported"])
        self.assertEqual((d["tools_imported"], d["heavy_modules"]), (False, []))


def dry_run_output(question="How do I check consumer lag?", user_tail="", banner=False, end_extra=""):
    """What `ask --dry-run` prints on stdout: the runtime's own StubGenerator printing two requests, then the stub's answer."""
    buf = io.StringIO()
    gen = cli.StubGenerator(out=buf)
    gen.chat([{"role": "system", "content": "expand system"}, {"role": "user", "content": question}], 256)
    gen.chat([{"role": "system", "content": "answer system\n\nwith a blank line"},
              {"role": "user", "content": "Excerpts:\n[1] text\n\n\nQuestion: " + question + user_tail}], 2048)
    buf.write("[dry run: no model was called]\n" + end_extra)
    return buf.getvalue()


class VmHelper(unittest.TestCase):
    def files(self, **texts):
        tmp = tempfile.mkdtemp()
        self.addCleanup(__import__("shutil").rmtree, tmp, True)
        out = {}
        for k, t in texts.items():
            out[k] = Path(tmp) / (k + ".txt")
            out[k].write_text(t, encoding="utf-8")
        return out

    def test_the_runtimes_own_dry_run_output_parses_into_two_calls_with_their_messages(self):
        calls = V.parse(dry_run_output())
        self.assertEqual([(c, n, len(m)) for c, n, m in calls], [("expansion", 256, 2), ("answer", 2048, 2)])
        self.assertEqual(calls[1][2][0], ("system", "answer system\n\nwith a blank line"))
        self.assertTrue(calls[1][2][1][1].endswith("Question: How do I check consumer lag?"))

    def test_the_banners_and_anything_after_the_stub_answer_do_not_change_the_hash(self):
        a = V.digest(V.parse(dry_run_output()))
        b = V.digest(V.parse("noise before the first header\n" + dry_run_output(end_extra="UNMEASURED banner of another wording\nsources\n")))
        self.assertEqual(a, b)

    def test_one_changed_byte_in_any_message_changes_the_hash(self):
        base = V.digest(V.parse(dry_run_output()))[0]
        for kwargs in (dict(question="How do I check consumer lag!"), dict(user_tail=" "), dict(user_tail="\n")):
            self.assertNotEqual(V.digest(V.parse(dry_run_output(**kwargs)))[0], base, kwargs)
        text = dry_run_output()
        for old, new in (("expand system", "expand systen"), ("answer system", "answer system "), ("[1] text", "[1] texT")):
            self.assertNotEqual(V.digest(V.parse(text.replace(old, new)))[0], base, old)
        self.assertNotEqual(V.digest(V.parse(text.replace("--- system ---\nanswer", "--- user ---\nanswer")))[0], base)   # a role

    def test_a_trailing_newline_in_a_message_is_kept(self):
        a = V.parse(dry_run_output(user_tail="\n"))
        self.assertTrue(a[1][2][1][1].endswith("lag?\n"))

    def test_the_cli_exit_codes(self):
        f = self.files(a=dry_run_output(), b=dry_run_output(), c=dry_run_output(user_tail="x"), bad="hello\n",
                       cut=dry_run_output().replace("[dry run: no model was called]\n", ""), one="===== EXPANSION REQUEST (max_tokens 1) =====\n--- user ---\nq\n")
        total = V.digest(V.parse(f["a"].read_text()))[0]

        def run(*argv):
            out, err = io.StringIO(), io.StringIO()
            with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
                rc = V.main([str(x) for x in argv])
            return rc, out.getvalue(), err.getvalue()
        rc, out, _ = run("compare", f["a"], f["b"])
        self.assertEqual((rc, total in out), (0, True))
        rc, out, _ = run("compare", f["a"], f["c"])
        self.assertEqual(rc, 1)
        self.assertIn("answer call, message 2 (user)", out)
        self.assertEqual(run("expect", f["a"], total)[0], 0)
        self.assertEqual(run("expect", f["c"], total)[0], 1)
        rc, out, _ = run("hash", f["a"])
        self.assertEqual(rc, 0)
        self.assertIn("expansion: 2 messages, max_tokens 256", out)
        for name in ("bad", "cut", "one"):
            rc, _, err = run("hash", f[name])
            self.assertEqual(rc, 2, name)
            self.assertIn("not a dry-run output", err)
        self.assertEqual(run("hash", Path(f["a"]).with_name("absent.txt"))[0], 2)
        self.assertEqual(run()[0], 2)

    def test_no_address_secret_or_home_path_in_the_new_scripts(self):
        import re
        for name in ("b42_bytecheck_serve.py", "b42_vm_dryrun_compare.py"):
            text = (ROOT / "scripts" / name).read_text()
            self.assertNotIn("/Users/", text, name)
            self.assertIsNone(re.search(r"\b\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3}\b", text.replace("127.0.0.1", "")), name)


class RecordOut(unittest.TestCase):
    def test_the_byte_check_record_holds_the_result_the_commits_and_the_shipped_hashes_and_the_generator_accepts_it(self):
        import hashlib
        sys.path.insert(0, str(ROOT))
        from installer import manifest as gen
        with tempfile.TemporaryDirectory() as tmp:
            new = Path(tmp) / "new"
            pins = {"kafka_sre_rag/a.py": "0" * 64, "kafka_sre_rag/b.py": "1" * 64}
            (new / "eval/m7/release_test").mkdir(parents=True)
            for rel in pins:
                (new / rel).parent.mkdir(parents=True, exist_ok=True)
                (new / rel).write_bytes(b"shipped " + rel.encode())
            (new / "eval/m7/release_test/configs.json").write_text(json.dumps({"RE": {"runtime_files_sha256": pins}}))
            args = type("A", (), dict(new=str(new), record_out=str(Path(tmp) / "rec.json"), old_commit="a" * 40, new_commit="b" * 40))
            with contextlib.redirect_stdout(io.StringIO()):
                B.write_record(args, "TOTAL PASS: (a) 60/60 identical; (b) ok; (c) ok")
            rec = json.loads((Path(tmp) / "rec.json").read_text())
            self.assertEqual(rec["files"]["kafka_sre_rag/a.py"], hashlib.sha256(b"shipped kafka_sre_rag/a.py").hexdigest())
            self.assertEqual((rec["old_commit"], rec["new_commit"]), ("a" * 40, "b" * 40))
            block = gen.runtime_block(new, pins, "b" * 40, rec, "v4.0.1")      # both fixture files differ from the (fake) pins
            self.assertEqual(sorted(block["differs_from_re_pin"]), sorted(pins))
            bad = copy.deepcopy(rec)
            bad["result"] = "TOTAL FAIL: (a) 59/60 identical; (b) ok; (c) ok"
            with self.assertRaises(gen.ManifestError):
                gen.runtime_block(new, pins, "b" * 40, bad, "v4.0.1")


if __name__ == "__main__":
    unittest.main()
