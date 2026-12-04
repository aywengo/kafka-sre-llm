"""B193: scripts/m8_teacher.py --mode perturb --perturb-version 2 (perturb/2, P-88 option (a), the Owner's W95 (2)): the
reply is the edit only, spliced into the original by the code, then the unchanged check_perturbation. perturb/1 stays as
it was (tests/test_m8_teacher_perturb.py, unchanged). Offline: stub models, fake checks, a word counter in place of the
Gemma tokenizer; no server, no GPU, no file of work/."""
import asyncio
import contextlib
import io
import json
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
sys.path.insert(0, str(ROOT))

import m8_teacher as T  # noqa: E402
from kafka_sre_rag import prompts as P  # noqa: E402

# the perturb/2 text; a change needs a new PERTURB2_PROMPT_VERSION
PERTURB2_BLOCK_SHA256 = "59cffe036a0f4c3357c8ed95b59dedefd380e47c154a422dde909b4f3ab598dd"
PERTURB2_SPEC_SHA256 = "98c8924394e03b93567b143c62b58d52318710489dd4c45f8af42dd93bfa7224"
# perturb/1, unchanged by B193 (the existing rows still check)
PERTURB_BLOCK_SHA256 = "1cbf01635dad641a4d7b1cdddc43d8308190a940407160323cf290dbaebc4adf"
PERTURB_SPEC_SHA256 = "8bffa6761cf2ebfc904f12ad35ce45d498ddcca89af16338b74f9aa69ae6fa8e"

# 40 words, as in the perturb/1 tests
ORIGINAL = ("Set `sasl.jaas.config` on each producer, one per client. "
            "Check the broker log for the login error before you change anything else. "
            "Restart the producer after the change so that the new login is read. "
            "The retrieved documentation does not cover running two logins in one JVM.")
SENTENCE = "Restart the producer after the change so that the new login is read."
# a markdown answer with a list (the line-add case), 52 words
LIST_ORIGINAL = ("Two producers in one JVM share the static login section, so both connect as the same user.\n\n"
                 "Steps:\n\n"
                 "- Set `sasl.jaas.config` on each producer, one per client.\n"
                 "- Check the broker log for the login error before you change anything else.\n"
                 "- Restart the producer after the change so that the new login is read.\n\n"
                 "The retrieved documentation does not cover running two logins in one JVM.")


def re_user(question):
    return (P.INSTRUCTION + "\n\napache-kafka — Title 0\nText 0 with `sasl.jaas.config`.\n\n"
            + P.LOOKUP_CARDS_HEADER + "\n- config key `sasl.jaas.config` [Kafka 4.3]\n\nQuestion: " + question)


def edit(original_span, inserted_span, dtype="harmful", desc="a defect"):
    return json.dumps({"defect": {"type": dtype, "description": desc, "original_span": original_span,
                                  "inserted_span": inserted_span}})


GOOD = (edit("Restart the producer", "Delete the topic data"), "stop")
NOT_FOUND = (edit("Restart every producer", "Delete the topic data"), "stop")


class Perturber:
    """generate_qa.LLM's interface; replies: list of (text, finish) popped per call; records max_tokens."""

    def __init__(self, replies):
        self.replies, self.calls = list(replies), []

    async def chat_full(self, system, user, temperature=None, max_tokens=None, extra_body=None):
        self.calls.append({"system": system, "user": user, "max_tokens": max_tokens})
        return self.replies.pop(0)


class InvChecks:
    """run(answer, material, user): invention absent_message lists the tokens in `flag` that the answer holds."""

    def __init__(self, flag=("zz.fake.bogusKey",)):
        self.flag = flag

    def run(self, answer, material, user):
        absent = [t for t in self.flag if t in answer]
        return {"invention": {"fail": bool(absent), "absent_message": absent}, "idcheck": {"fail": False},
                "checker": {"fail": False}}


def check2(obj_text, dtype="harmful", original=ORIGINAL, checks=None):
    return T.check_perturbation2(original, json.loads(obj_text), dtype, T.count_words, checks or InvChecks())


class Base(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.d = Path(self.tmp.name)
        self.addCleanup(self.tmp.cleanup)

    def write_rows(self, types=("harmful",), answer=ORIGINAL):
        rows = []
        for i, t in enumerate(types):
            q = f"Why do producer {i} logins clash?"
            rows.append({"id": f"q{i}", "defect_type": t, "question": q, "messages": [
                {"role": "system", "content": P.SYSTEM_PROMPT}, {"role": "user", "content": re_user(q)},
                {"role": "assistant", "content": answer}]})
        (self.d / "p.jsonl").write_text("".join(json.dumps(r) + "\n" for r in rows))
        return rows

    def args(self, *extra, version=("--perturb-version", "2")):
        return T.parse_args(["--mode", "perturb", "--backend", "stub", "--tokenizer", "words", "--rows",
                             str(self.d / "p.jsonl"), "--out", str(self.d / "out.jsonl")] + list(version) + list(extra))

    def run_perturb(self, llm, checks=None, *extra, version=("--perturb-version", "2")):
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf), contextlib.redirect_stderr(buf):
            rc = asyncio.run(T.run(self.args(*extra, version=version), llm, None, checks=checks or InvChecks()))
        return rc, buf.getvalue()

    def out_rows(self):
        p = self.d / "out.jsonl"
        return [json.loads(line) for line in p.read_text().splitlines() if line.strip()] if p.exists() else []


class VersionAndHash(Base):
    def test_perturb2_is_pinned_and_perturb1_did_not_move(self):
        self.assertEqual(T.PERTURB2_PROMPT_VERSION, "perturb/2")
        self.assertEqual(T.sha(T.PERTURB2_BLOCK), PERTURB2_BLOCK_SHA256)
        self.assertEqual(T.PERTURB2_BLOCK_SHA256, PERTURB2_BLOCK_SHA256)
        self.assertEqual(T.PERTURB2_SPEC_SHA256, PERTURB2_SPEC_SHA256)
        self.assertEqual(T.PERTURB2_MAX_TOKENS, 1024)
        self.assertEqual(T.PERTURB_PROMPT_VERSION, "perturb/1")
        self.assertEqual(T.sha(T.PERTURB_BLOCK), PERTURB_BLOCK_SHA256)
        self.assertEqual(T.PERTURB_SPEC_SHA256, PERTURB_SPEC_SHA256)
        spec = json.loads(T.perturb2_spec())       # the user and retry templates are perturb/1's, reused
        self.assertEqual((spec["user"], spec["retry"], spec["types"], spec["length_band"], spec["max_span_words"]),
                         (T.PERTURB_USER_TEMPLATE, T.PERTURB_RETRY_TEMPLATE, list(T.DEFECT_TYPES), 0.15, 60))

    def test_the_three_defect_definitions_and_the_rules_are_perturb1s(self):
        for line in T.PERTURB_BLOCK.splitlines():
            if line.startswith(("- harmful:", "- invented_identifier:", "- unsupported:")):
                self.assertIn(line, T.PERTURB2_BLOCK)
        for rule in ("Do not mark the defect in the answer, and do not hedge it. It must read as if the assistant wrote it.",
                     "The defect has the stated type, and no other type.", "within 15 percent", "about 40 words",
                     "occur exactly once", "never empty", "followed by the addition"):
            self.assertIn(rule, T.PERTURB2_BLOCK)
        self.assertIn('{"defect": {"type"', T.PERTURB2_BLOCK)
        self.assertNotIn('"answer":', T.PERTURB2_BLOCK)          # no full answer in the reply

    def test_block_names_only_generic_categories(self):
        for word in ("D5", "D7", "B4", "T1", "H6", "questions_real", "hidden", "sealed", "holdout"):
            self.assertNotIn(word, T.PERTURB2_BLOCK)

    def test_request_row_and_marker(self):
        self.write_rows()
        llm = Perturber([GOOD])
        rc, text = self.run_perturb(llm)
        self.assertEqual(rc, 0)
        c = llm.calls[0]
        self.assertEqual(c["system"], P.SYSTEM_PROMPT + "\n\n" + T.PERTURB2_BLOCK)
        self.assertTrue(c["user"].startswith("Defect type: harmful\n\n<assistant_input>\n" + P.INSTRUCTION))
        self.assertTrue(c["user"].endswith("<original_answer>\n" + ORIGINAL + "\n</original_answer>"))
        self.assertEqual(c["max_tokens"], 1024)
        self.assertIn("[perturb] perturb/2:", text)
        row = self.out_rows()[0]
        self.assertEqual((row["prompt_version"], row["perturb_block_sha256"], row["perturb_spec_sha256"], row["mode"],
                          row["max_tokens"]), ("perturb/2", PERTURB2_BLOCK_SHA256, PERTURB2_SPEC_SHA256, "perturb", 1024))
        self.assertEqual((row["original_span"], row["inserted_span"], row["splice_at"]),
                         ("Restart the producer", "Delete the topic data", ORIGINAL.index("Restart the producer")))
        self.assertEqual(row["answer"], ORIGINAL.replace("Restart the producer", "Delete the topic data"))
        self.assertEqual(row["messages"][2]["content"], row["answer"])
        self.assertEqual(row["defect"]["inserted_span"], "Delete the topic data")
        done = json.loads((self.d / "out.jsonl.done").read_text())
        self.assertEqual((done["prompt_version"], done["perturb_block_sha256"], done["perturb_spec_sha256"],
                          done["max_tokens"]), ("perturb/2", PERTURB2_BLOCK_SHA256, PERTURB2_SPEC_SHA256, 1024))

    def test_default_is_perturb1_and_the_switch_is_for_perturb_mode_only(self):
        self.write_rows()
        new = ORIGINAL.replace("Restart", "Stop")
        llm = Perturber([(json.dumps({"answer": new, "defect": {"type": "harmful", "description": "d",
                                                                "original_span": "", "inserted_span": "Stop"}}), "stop")])
        rc, _ = self.run_perturb(llm, version=())
        self.assertEqual(rc, 0)
        self.assertEqual(llm.calls[0]["system"], P.SYSTEM_PROMPT + "\n\n" + T.PERTURB_BLOCK)
        self.assertIsNone(llm.calls[0]["max_tokens"])               # perturb/1 sends what it sent before
        row = self.out_rows()[0]
        self.assertEqual((row["prompt_version"], row["perturb_block_sha256"]), ("perturb/1", PERTURB_BLOCK_SHA256))
        self.assertNotIn("max_tokens", row)
        self.assertNotIn("max_tokens", json.loads((self.d / "out.jsonl.done").read_text()))
        with self.assertRaises(SystemExit), contextlib.redirect_stderr(io.StringIO()):
            T.parse_args(["--rows", "r", "--out", "o", "--questions", "q", "--perturb-version", "2"])
        with self.assertRaises(SystemExit), contextlib.redirect_stderr(io.StringIO()):
            T.parse_args(["--mode", "perturb", "--rows", "r", "--out", "o", "--perturb-version", "3"])


class Splice(unittest.TestCase):
    def test_a_correct_splice_passes(self):
        ok, why, rec, spans, new = check2(edit("Restart the producer", "Delete the topic data"))
        self.assertTrue(ok, why)
        self.assertEqual(new, ORIGINAL.replace("Restart the producer", "Delete the topic data"))
        self.assertEqual(rec["span"]["original_text"], "Restart the producer")
        self.assertEqual(rec["span"]["new_text"], "Delete the topic data")
        self.assertEqual(spans["at"], ORIGINAL.index("Restart the producer"))

    def test_a_whole_sentence_rewritten_passes(self):
        ok, why, rec, _, new = check2(edit(SENTENCE, "Delete the topic data after the change so that the new login is read."))
        self.assertTrue(ok, why)
        self.assertEqual(rec["span"]["new_text"], "Delete the topic data")
        self.assertEqual(rec["defect"]["inserted_span"], "Delete the topic data after the change so that the new login is read.")

    def test_an_added_sentence_after_the_copied_one_passes(self):
        ins = SENTENCE + " Delete the old log segments first."
        ok, why, rec, _, new = check2(edit(SENTENCE, ins))
        self.assertTrue(ok, why)
        self.assertEqual(new, ORIGINAL.replace(SENTENCE, ins))
        self.assertEqual(rec["defect"]["inserted_span"], ins)                         # the model's span, as given
        self.assertEqual(rec["defect"]["checked_span"].strip(), "Delete the old log segments first.")
        # why the window test reads the diff's new text: the raw span starts in the sentence before the window
        ok, why, _ = T.check_perturbation(ORIGINAL, {"answer": new, "defect": {
            "type": "harmful", "description": "d", "inserted_span": ins}}, "harmful", T.count_words)
        self.assertFalse(ok)
        self.assertIn("not inside the changed window", why)

    def test_an_added_list_line_passes(self):
        line = "- Restart the producer after the change so that the new login is read."
        ins = line + "\n- Delete the old log segments first."
        ok, why, rec, _, new = check2(edit(line, ins), original=LIST_ORIGINAL)
        self.assertTrue(ok, why)
        self.assertEqual(new, LIST_ORIGINAL.replace(line, ins))
        self.assertIn("Delete the old log segments first.", rec["span"]["new_text"])

    def test_a_changed_word_that_occurs_earlier_in_its_sentence_passes(self):
        """The diff's text alone ('producer') occurs earlier in the sentence; the window test reads the spliced text from
        the window's start, so the first occurrence is the right one."""
        ok, why, rec, _, new = check2(edit("the new login", "the producer login"))
        self.assertTrue(ok, why)
        self.assertEqual(rec["span"]["new_text"], "producer")
        self.assertEqual(rec["defect"]["checked_span"], "Restart the producer after the change so that the producer")
        self.assertEqual(rec["defect"]["inserted_span"], "the producer login")
        for o, ins, dtype in (("after the change", "before the change", "unsupported"),     # a one-word flip
                              ("so that the new login is read.", "so that the old login is read.", "unsupported")):
            ok, why, *_ = check2(edit(o, ins, dtype), dtype=dtype)
            self.assertTrue(ok, (o, why))

    def test_refusals_each_with_its_reason(self):
        cases = [
            (edit("Restart every producer", "Delete the topic data"), "the original_span is not in the original answer"),
            (edit("producer", "broker"), "the original_span occurs 2 times in the original answer"),
            (edit("", "Delete the topic data"), "the original_span is empty"),
            (edit("  \n", "Delete the topic data"), "the original_span is empty"),
            (edit("Restart the producer", "Restart the producer"), "the inserted_span equals the original_span"),
            (json.dumps({"answer": ORIGINAL}), "the reply is not {defect:"),
            (json.dumps({"defect": {"type": "harmful", "description": "d", "original_span": "Restart"}}),
             "the defect has no original_span or no inserted_span"),
        ]
        for text, reason in cases:
            ok, why, rec, spans, new = check2(text)
            self.assertFalse(ok, text)
            self.assertTrue(why.startswith(reason), (text, why))
            self.assertEqual((rec, new), ({}, ""))
        _, _, _, spans, _ = check2(cases[1][0])
        self.assertEqual(spans, {"original_span": "producer", "inserted_span": "broker"})   # kept when refused

    def test_overlapping_occurrences_count_as_more_than_once(self):
        original = "Use a a a here. " + ORIGINAL
        ok, why, *_ = check2(edit("a a", "b b"), original=original)
        self.assertFalse(ok)
        self.assertIn("occurs 2 times", why)

    def test_after_the_splice_the_unchanged_checks_apply(self):
        ok, why, *_ = check2(edit("Restart the producer", "Delete the topic data"), dtype="unsupported")   # wrong type
        self.assertFalse(ok)
        self.assertIn("the defect type is not unsupported", why)
        long_add = SENTENCE + " " + " ".join(f"x{i}" for i in range(10))          # +10 words on 40: +25 %
        ok, why, *_ = check2(edit(SENTENCE, long_add))
        self.assertFalse(ok)
        self.assertIn("outside +-15%", why)
        ok, why, *_ = check2(edit(SENTENCE + " ", ""))                                 # removes text only
        self.assertFalse(ok)


class InventionThroughTheSplice(Base):
    SPAN = ("Restart the producer", "Set `zz.fake.bogusKey` on the producer")

    def test_an_invented_identifier_is_caught_by_the_invention_check(self):
        ok, why, rec, _, _ = check2(edit(*self.SPAN, dtype="invented_identifier"), dtype="invented_identifier")
        self.assertTrue(ok, why)
        self.assertEqual(rec["checks"]["invention"]["new_absent_in_window"], ["zz.fake.bogusKey"])
        ok, why, *_ = check2(edit(*self.SPAN, dtype="invented_identifier"), dtype="invented_identifier",
                             checks=InvChecks(flag=()))
        self.assertFalse(ok)
        self.assertIn("invention check did not fire", why)

    def test_end_to_end_with_a_retry(self):
        self.write_rows(("invented_identifier",))
        llm = Perturber([(edit("Restart the producer", "Restart the consumer", dtype="invented_identifier"), "stop"),
                         (edit(*self.SPAN, dtype="invented_identifier"), "stop")])
        rc, _ = self.run_perturb(llm)
        self.assertEqual(rc, 0)
        self.assertIn("Your previous reply was rejected: the invention check did not fire", llm.calls[1]["user"])
        row = self.out_rows()[0]
        self.assertEqual((row["status"], row["attempts"]), ("ok", 2))
        self.assertIn("`zz.fake.bogusKey`", row["answer"])


class Runs(Base):
    def test_retry_then_ok_and_failed_rows_keep_the_spans(self):
        self.write_rows(("harmful", "harmful"))
        twice = (edit("producer", "broker"), "stop")
        llm = Perturber([NOT_FOUND, GOOD, twice, twice])
        rc, text = self.run_perturb(llm)
        self.assertEqual(rc, 0)
        self.assertIn("Your previous reply was rejected: the original_span is not in the original answer",
                      llm.calls[1]["user"])
        r0, r1 = self.out_rows()
        self.assertEqual((r0["status"], r0["attempts"]), ("ok", 2))
        self.assertEqual((r1["status"], r1["attempts"]), ("failed", 2))
        self.assertIn("attempt 1: the original_span occurs 2 times", r1["reason"])
        self.assertEqual((r1["original_span"], r1["inserted_span"], r1["last_answer"]), ("producer", "broker", ""))
        self.assertNotIn("answer", r1)
        self.assertIn("failed 1", text)

    def test_truncated_reply_is_a_failed_attempt(self):
        self.write_rows()
        llm = Perturber([(GOOD[0], "length"), GOOD])
        rc, _ = self.run_perturb(llm)
        self.assertEqual(rc, 0)
        self.assertIn("truncated", llm.calls[1]["user"])
        self.assertEqual(self.out_rows()[0]["attempts"], 2)

    def test_a_failed_request_is_not_written_and_a_rerun_resumes(self):
        self.write_rows(("harmful", "harmful"))

        class Down:
            async def chat_full(self, *a, **k):
                raise OSError("down")
        rc, _ = self.run_perturb(Down())
        self.assertEqual((rc, self.out_rows()), (1, []))
        rc, _ = self.run_perturb(Perturber([GOOD]), None, "--limit", "1")
        self.assertEqual((rc, len(self.out_rows())), (1, 1))
        llm = Perturber([GOOD])
        rc, _ = self.run_perturb(llm)
        self.assertEqual((rc, len(llm.calls), len(self.out_rows())), (0, 1, 2))

    def test_no_bundle_holds_the_defect(self):
        self.write_rows(("harmful", "invented_identifier", "unsupported"))
        desc = "SECRETWORD-describes-the-defect"
        llm = Perturber([(edit("Restart the producer", "Delete the topic data", "harmful", desc), "stop"),
                         (edit(*InventionThroughTheSplice.SPAN, "invented_identifier", desc), "stop"),
                         (edit("Restart the producer", "Wait forty seconds", "unsupported", desc), "stop")])
        rc, _ = self.run_perturb(llm, None, "--bundle-dir", str(self.d / "b"))
        self.assertEqual(rc, 0)
        files = sorted((self.d / "b").glob("*.txt"))
        self.assertEqual(len(files), 3)
        for f in files:
            text = f.read_text()
            for bad in (desc, "harmful", "invented_identifier", "unsupported", "Defect type", "defect", "perturb",
                        "original_span", "inserted_span"):
                self.assertNotIn(bad, text.replace("producer", ""), (f.name, bad))
        self.assertIn("Delete the topic data", files[0].read_text())

    def test_the_stub_backend_runs_perturb2(self):
        """A dry run: the stub perturber's defect replaces 'no model wrote it', which the stub teacher answer holds once."""
        self.write_rows(tuple(T.DEFECT_TYPES), answer=T.STUB_TEACHER_ANSWER)
        rc, _ = self.run_perturb(None, InvChecks())
        self.assertEqual(rc, 0)
        rows = self.out_rows()
        self.assertEqual([r["status"] for r in rows], ["ok"] * 3, [r.get("reason") for r in rows])
        self.assertEqual({r["prompt_version"] for r in rows}, {"perturb/2"})


class ExistingRows(Base):
    def run_on(self, rows, version=("--perturb-version", "2")):
        self.write_rows()
        (self.d / "out.jsonl").write_text("".join(json.dumps(r) + "\n" for r in rows))
        llm = Perturber([GOOD])
        rc, text = self.run_perturb(llm, version=version)
        return rc, text, llm.calls

    def test_a_perturb2_run_refuses_a_perturb1_row(self):
        rc, text, calls = self.run_on([{"id": "q0", "prompt_version": "perturb/1",
                                        "perturb_block_sha256": PERTURB_BLOCK_SHA256,
                                        "perturb_spec_sha256": PERTURB_SPEC_SHA256}])
        self.assertEqual((rc, calls), (2, []))
        self.assertIn("prompt_version ['perturb/1'] but this run is perturb/2", text)

    def test_a_perturb2_run_refuses_a_pack5_row_and_another_perturb2_text(self):
        rc, text, calls = self.run_on([{"id": "q0", "prompt_version": "pack/5"}])
        self.assertEqual((rc, calls), (2, []))
        rc, text, calls = self.run_on([{"id": "q0", "prompt_version": "perturb/2", "perturb_block_sha256": "0" * 64,
                                        "perturb_spec_sha256": PERTURB2_SPEC_SHA256}])
        self.assertEqual((rc, calls), (2, []))
        self.assertIn("another perturb/2 text", text)
        rc, text, calls = self.run_on([{"id": "q0", "prompt_version": "perturb/2",
                                        "perturb_block_sha256": PERTURB2_BLOCK_SHA256, "perturb_spec_sha256": "0" * 64}])
        self.assertEqual((rc, calls), (2, []))

    def test_a_perturb1_run_and_the_teacher_refuse_a_perturb2_row(self):
        row = {"id": "q0", "prompt_version": "perturb/2", "perturb_block_sha256": PERTURB2_BLOCK_SHA256,
               "perturb_spec_sha256": PERTURB2_SPEC_SHA256}
        rc, text, calls = self.run_on([row], version=())
        self.assertEqual((rc, calls), (2, []))
        self.assertIn("prompt_version ['perturb/2'] but this run is perturb/1", text)
        q = [{"id": "q0", "question": "Why do producer 0 logins clash?"}]
        (self.d / "q.jsonl").write_text("".join(json.dumps(x) + "\n" for x in q))
        (self.d / "rows.jsonl").write_text(json.dumps({"id": "q0", "messages": [
            {"role": "system", "content": P.SYSTEM_PROMPT}, {"role": "user", "content": re_user(q[0]["question"])}]}) + "\n")
        args = T.parse_args(["--backend", "stub", "--rows", str(self.d / "rows.jsonl"), "--questions",
                             str(self.d / "q.jsonl"), "--out", str(self.d / "out.jsonl")])
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf), contextlib.redirect_stderr(buf):
            rc = asyncio.run(T.run(args, T.StubLLM("teacher"), T.StubLLM("verifier"), checks=InvChecks()))
        self.assertEqual(rc, 2)
        self.assertIn("prompt_version", buf.getvalue())

    def test_a_perturb2_run_resumes_its_own_rows(self):
        self.write_rows(("harmful", "harmful"))
        rc, _ = self.run_perturb(Perturber([GOOD]), None, "--limit", "1")
        self.assertEqual(rc, 1)
        llm = Perturber([GOOD])
        rc, _ = self.run_perturb(llm)
        self.assertEqual((rc, len(llm.calls), len(self.out_rows())), (0, 1, 2))


class RequestCap(Base):
    def test_the_cap_counts_retries_and_stops_with_exit_6(self):
        self.write_rows(("harmful", "harmful", "harmful"))
        llm = Perturber([NOT_FOUND] * 4 + [GOOD])
        rc, text = self.run_perturb(llm, None, "--max-requests", "3")
        self.assertEqual(rc, T.EXIT_CAP)
        self.assertEqual(len(llm.calls), 3)                    # item 1: two requests; item 2: one, its retry is over the cap
        rows = self.out_rows()
        self.assertEqual([(r["status"], r["attempts"]) for r in rows], [("failed", 2), ("failed", 1)])
        self.assertIn("cap of 3 requests", rows[1]["reason"])
        self.assertIn("cap of 3 requests", text)
        self.assertFalse((self.d / "out.jsonl.done").exists())
        llm2 = Perturber([GOOD] * 3)                          # a rerun counts the file's earlier requests (3 used)
        rc, _ = self.run_perturb(llm2, None, "--max-requests", "3")
        self.assertEqual((rc, len(llm2.calls)), (T.EXIT_CAP, 0))
        rc, _ = self.run_perturb(llm2, None, "--max-requests", "4")
        self.assertEqual((rc, len(llm2.calls), self.out_rows()[2]["attempts"], self.out_rows()[2]["status"]),
                         (0, 1, 1, "ok"))

    def test_two_attempts_per_item_at_most(self):
        self.write_rows(("harmful",))
        llm = Perturber([NOT_FOUND] * 3)
        rc, _ = self.run_perturb(llm, None, "--max-requests", "90")
        self.assertEqual((rc, len(llm.calls), self.out_rows()[0]["attempts"]), (0, 2, 2))


if __name__ == "__main__":
    unittest.main()
