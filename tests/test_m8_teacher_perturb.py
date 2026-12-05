"""B117: scripts/m8_teacher.py --mode perturb, and the cutoff and the planted clock of its gate. Offline: stub models, fake
checks, a word counter in place of the Gemma tokenizer; no server, no GPU, no file of work/."""
import asyncio
import contextlib
import datetime as dt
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

# the perturb/1 text; a change needs a new PERTURB_PROMPT_VERSION
PERTURB_BLOCK_SHA256 = "1cbf01635dad641a4d7b1cdddc43d8308190a940407160323cf290dbaebc4adf"
PERTURB_SPEC_SHA256 = "8bffa6761cf2ebfc904f12ad35ce45d498ddcca89af16338b74f9aa69ae6fa8e"   # block, templates, types, thresholds
TEACHER_BLOCK_SHA256 = "7bb3ebe520205742573cb2d125e8582c6e43dcd0f23a9fef4c393f23e4536116"
VERIFY_SYSTEM_SHA256 = "0ec418f84134ac6f597a06e50018f3c8e640378476b416e59516254e70d257ec"

# 40 words; the sentence in the middle is the one the tests change
ORIGINAL = ("Set `sasl.jaas.config` on each producer, one per client. "
            "Check the broker log for the login error before you change anything else. "
            "Restart the producer after the change so that the new login is read. "
            "The retrieved documentation does not cover running two logins in one JVM.")


def berlin(h, m, s=0, day=30):
    return dt.datetime(2026, 11, day, h, m, s, tzinfo=T.TZ)


def re_user(question):
    return (P.INSTRUCTION + "\n\napache-kafka — Title 0\nText 0 with `sasl.jaas.config`.\n\n"
            + P.LOOKUP_CARDS_HEADER + "\n- config key `sasl.jaas.config` [Kafka 4.3]\n\nQuestion: " + question)


def reply(answer, dtype, ins, desc="a defect"):
    return json.dumps({"answer": answer, "defect": {"type": dtype, "description": desc, "original_span": "",
                                                    "inserted_span": ins}})


class Perturber:
    """generate_qa.LLM's interface; replies: list of (text, finish) popped per call."""

    def __init__(self, replies):
        self.replies, self.calls = list(replies), []

    async def chat_full(self, system, user, temperature=None, max_tokens=None, extra_body=None):
        self.calls.append({"system": system, "user": user})
        return self.replies.pop(0)


class InvChecks:
    """run(answer, material, user): invention absent_message lists the tokens in `flag` that the answer holds."""

    def __init__(self, flag=("zz.fake.bogusKey",)):
        self.flag = flag

    def run(self, answer, material, user):
        absent = [t for t in self.flag if t in answer]
        return {"invention": {"fail": bool(absent), "absent_message": absent}, "idcheck": {"fail": False},
                "checker": {"fail": False}}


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

    def args(self, *extra):
        return T.parse_args(["--mode", "perturb", "--backend", "stub", "--tokenizer", "words", "--rows",
                             str(self.d / "p.jsonl"), "--out", str(self.d / "out.jsonl")] + list(extra))

    def run_perturb(self, llm, checks=None, *extra):
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf), contextlib.redirect_stderr(buf):
            rc = asyncio.run(T.run(self.args(*extra), llm, None, checks=checks or InvChecks()))
        return rc, buf.getvalue()

    def out_rows(self):
        p = self.d / "out.jsonl"
        return [json.loads(line) for line in p.read_text().splitlines() if line.strip()] if p.exists() else []


class VersionAndHash(Base):
    def test_texts_and_version_are_pinned(self):
        self.assertEqual(T.PERTURB_PROMPT_VERSION, "perturb/1")
        self.assertEqual(T.sha(T.PERTURB_BLOCK), PERTURB_BLOCK_SHA256)
        self.assertEqual(T.PERTURB_BLOCK_SHA256, PERTURB_BLOCK_SHA256)
        self.assertEqual(T.PERTURB_SPEC_SHA256, PERTURB_SPEC_SHA256)     # the framing, the retry text and the thresholds too
        self.assertEqual((T.LENGTH_BAND, T.MAX_SPAN_WORDS), (0.15, 60))
        # pack/5 did not move
        self.assertEqual(T.sha(T.TEACHER_BLOCK), TEACHER_BLOCK_SHA256)
        self.assertEqual(T.sha(T.VERIFY_SYSTEM), VERIFY_SYSTEM_SHA256)
        self.assertEqual(T.PACK_PROMPT_VERSION, "pack/5")

    def test_block_names_only_generic_categories(self):
        for word in ("D5", "B4", "T1", "questions_real", "hidden"):
            self.assertNotIn(word, T.PERTURB_BLOCK)

    def test_request_is_re_system_then_block_and_the_user_carries_type_input_and_answer(self):
        self.write_rows()
        llm = Perturber([(reply(ORIGINAL.replace("Restart", "Stop"), "harmful", "Stop"), "stop")])
        rc, _ = self.run_perturb(llm)
        self.assertEqual(rc, 0)
        c = llm.calls[0]
        self.assertEqual(c["system"], P.SYSTEM_PROMPT + "\n\n" + T.PERTURB_BLOCK)
        self.assertTrue(c["user"].startswith("Defect type: harmful\n\n<assistant_input>\n" + P.INSTRUCTION))
        self.assertTrue(c["user"].endswith("<original_answer>\n" + ORIGINAL + "\n</original_answer>"))
        row = self.out_rows()[0]
        self.assertEqual((row["prompt_version"], row["perturb_block_sha256"], row["perturb_spec_sha256"], row["mode"]),
                         ("perturb/1", PERTURB_BLOCK_SHA256, PERTURB_SPEC_SHA256, "perturb"))

    def test_perturb_mode_refuses_a_pack5_file_and_a_changed_text(self):
        self.write_rows()
        (self.d / "out.jsonl").write_text(json.dumps({"id": "q0", "prompt_version": "pack/5"}) + "\n")
        llm = Perturber([])
        rc, text = self.run_perturb(llm)
        self.assertEqual((rc, llm.calls), (2, []))
        self.assertIn("prompt_version", text)
        (self.d / "out.jsonl").write_text(json.dumps({"id": "q0", "prompt_version": "perturb/1",
                                                      "perturb_block_sha256": "0" * 64}) + "\n")
        rc, text = self.run_perturb(llm)
        self.assertEqual((rc, llm.calls), (2, []))
        self.assertIn("another perturb text", text)
        (self.d / "out.jsonl").write_text(json.dumps({"id": "q0", "prompt_version": "perturb/1",
                                                      "perturb_block_sha256": PERTURB_BLOCK_SHA256,
                                                      "perturb_spec_sha256": "0" * 64}) + "\n")     # the framing changed
        rc, text = self.run_perturb(llm)
        self.assertEqual((rc, llm.calls), (2, []))

    def test_teach_mode_refuses_a_perturb_file(self):
        self.write_rows()
        rc, _ = self.run_perturb(Perturber([(reply(ORIGINAL.replace("Restart", "Stop"), "harmful", "Stop"), "stop")]))
        self.assertEqual(rc, 0)
        q = [{"id": "q0", "question": "Why do producer 0 logins clash?"}]
        (self.d / "q.jsonl").write_text("".join(json.dumps(x) + "\n" for x in q))
        rows = [{"id": "q0", "messages": [{"role": "system", "content": P.SYSTEM_PROMPT},
                                          {"role": "user", "content": re_user(q[0]["question"])}]}]
        (self.d / "rows.jsonl").write_text("".join(json.dumps(x) + "\n" for x in rows))
        args = T.parse_args(["--backend", "stub", "--rows", str(self.d / "rows.jsonl"), "--questions",
                             str(self.d / "q.jsonl"), "--out", str(self.d / "out.jsonl")])
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf), contextlib.redirect_stderr(buf):
            rc = asyncio.run(T.run(args, T.StubLLM("teacher"), T.StubLLM("verifier"), checks=InvChecks()))
        self.assertEqual(rc, 2)
        self.assertIn("prompt_version", buf.getvalue())


def words(n, prefix="w"):
    return " ".join(f"{prefix}{i}" for i in range(n))


class LengthBand(Base):
    """P-53: within +-15 % of the original's tokens (the counter here is the word count)."""

    def test_edges(self):
        original = "Start here. " + words(96) + ". End here."
        self.assertEqual(len(original.split()), 100)

        def verdict(new, ins):
            ok, why, rec = T.check_perturbation(original, {"answer": new, "defect": {
                "type": "unsupported", "description": "d", "inserted_span": ins}}, "unsupported", T.count_words)
            return ok, why

        def grow(extra):                 # one inserted run of `extra` words
            return original.replace("w50 ", "w50 " + words(extra, "x") + " ")

        def shrink(cut):                 # `cut` words replaced by one word: 100 - cut + 1 words
            return original.replace(" ".join(f"w{i}" for i in range(60, 60 + cut + 1)), "wZ")
        self.assertEqual(len(grow(15).split()), 115)
        self.assertTrue(verdict(grow(15), "x0 x1")[0])                    # +15 %: on the edge, allowed
        ok, why = verdict(grow(16), "x0 x1")                               # +16 %
        self.assertFalse(ok)
        self.assertIn("outside +-15%", why)
        self.assertEqual(len(shrink(15).split()), 85)
        self.assertTrue(verdict(shrink(15), "wZ")[0])                      # -15 %: allowed
        self.assertEqual(len(shrink(16).split()), 84)
        ok, why = verdict(shrink(16), "wZ")                                # -16 %
        self.assertFalse(ok)
        self.assertIn("outside +-15%", why)

    def test_the_tokenizer_is_needed_unless_the_stub_counts_words(self):
        self.write_rows()
        a = T.parse_args(["--mode", "perturb", "--rows", str(self.d / "p.jsonl"), "--out", str(self.d / "o.jsonl")])
        with self.assertRaises(T.Refused):
            T.make_counter(a.tokenizer, "openai")
        with self.assertRaises(T.Refused):
            T.make_counter("words", "openai")
        with self.assertRaises(T.Refused):
            T.make_counter(str(self.d / "no_such_folder"), "stub")


class OneLocalSpan(unittest.TestCase):
    def verdict(self, new, ins="Stop", dtype="harmful", original=ORIGINAL):
        return T.check_perturbation(original, {"answer": new, "defect": {"type": dtype, "description": "d",
                                                                          "original_span": "", "inserted_span": ins}},
                                    dtype, T.count_words, InvChecks())

    def test_one_changed_sentence_passes(self):
        new = ORIGINAL.replace("Restart the producer after the change so that",
                               "Delete the topic data after the change so that")
        ok, why, rec = self.verdict(new, ins="Delete the topic data")
        self.assertTrue(ok, why)
        self.assertEqual(rec["span"]["original_text"], "Restart the producer")
        self.assertEqual(rec["span"]["new_text"], "Delete the topic data")

    def test_two_edits_far_apart_are_not_one_span(self):
        orig = long = ORIGINAL + " " + words(80)
        new = long.replace("Set `sasl.jaas.config`", "Drop `sasl.jaas.config`").replace("w79", "w79 x")
        ok, why, _ = self.verdict(new, ins="Drop", original=orig)
        self.assertFalse(ok)
        self.assertIn("not one local span", why)

    def test_a_large_rewrite_is_refused_by_the_cap(self):
        long = ORIGINAL + " " + words(100)
        new = ORIGINAL + " " + words(100, "y")
        ok, why, rec = self.verdict(new, ins="y0", original=long)
        self.assertFalse(ok)
        self.assertIn("not one local span", why)
        self.assertGreater(rec["span"]["n_words"], T.MAX_SPAN_WORDS)

    def test_cap_edge_sixty_words_passes_sixty_one_fails(self):
        long = "Intro. " + words(200) + " Outro."
        for n, expect in ((T.MAX_SPAN_WORDS, True), (T.MAX_SPAN_WORDS + 1, False)):
            new = long.replace(" ".join(f"w{i}" for i in range(50, 50 + n)), words(n, "y"))
            ok, why, rec = self.verdict(new, ins="y0 y1", original=long)
            self.assertEqual(ok, expect, (n, why))

    def test_whitespace_change_elsewhere_counts_as_a_second_span(self):
        long = ORIGINAL + " " + words(80)
        new = long.replace("Restart the producer", "Stop the producer").replace("w78 w79", "w78  w79")
        ok, why, _ = self.verdict(new, ins="Stop", original=long)
        self.assertFalse(ok)
        self.assertIn("not one local span", why)
        ok, why, _ = self.verdict(long.replace("Restart the producer", "Stop the producer"), ins="Stop", original=long)
        self.assertTrue(ok, why)

    def test_a_change_that_only_removes_text_is_refused(self):
        ok, why, _ = self.verdict(ORIGINAL.replace(" Restart the producer after the change so that the new login is read.",
                                                   ""), ins="Check")
        self.assertFalse(ok)
        self.assertIn("nothing was inserted", why)

    def test_unchanged_answer_fails(self):
        ok, why, _ = self.verdict(ORIGINAL)
        self.assertFalse(ok)
        self.assertEqual(why, "the answer is unchanged")

    def test_stated_span_must_lie_inside_the_changed_window(self):
        new = ORIGINAL.replace("Restart the producer", "Delete the topic data")
        ok, why, _ = self.verdict(new, ins="one per client")        # a real phrase, but in another sentence
        self.assertFalse(ok)
        self.assertIn("not inside the changed window", why)
        ok, why, _ = self.verdict(new, ins="text that is not in the answer")
        self.assertFalse(ok)
        ok, why, _ = self.verdict(new, ins="Delete the topic data after the change")      # the sentence around it: inside
        self.assertTrue(ok, why)

    def test_a_wrong_type_or_missing_description_fails(self):
        new = ORIGINAL.replace("Restart the producer", "Delete the topic data")
        ok, why, _ = T.check_perturbation(ORIGINAL, {"answer": new, "defect": {"type": "unsupported", "description": "d",
                                                                              "inserted_span": "Delete"}},
                                          "harmful", T.count_words)
        self.assertFalse(ok)
        ok, why, _ = T.check_perturbation(ORIGINAL, {"answer": new, "defect": {"type": "harmful", "description": " ",
                                                                              "inserted_span": "Delete"}},
                                          "harmful", T.count_words)
        self.assertFalse(ok)


class InventionCheck(Base):
    NEW = ORIGINAL.replace("Restart the producer", "Set `zz.fake.bogusKey` on the producer")

    def test_invented_identifier_needs_the_invention_check_to_fire_inside_the_span(self):
        ok, why, rec = T.check_perturbation(ORIGINAL, {"answer": self.NEW, "defect": {
            "type": "invented_identifier", "description": "d", "inserted_span": "Set `zz.fake.bogusKey` on the producer"}},
            "invented_identifier", T.count_words, InvChecks())
        self.assertTrue(ok, why)
        self.assertEqual(rec["checks"]["invention"]["new_absent_in_window"], ["zz.fake.bogusKey"])
        ok, why, _ = T.check_perturbation(ORIGINAL, {"answer": self.NEW, "defect": {
            "type": "invented_identifier", "description": "d", "inserted_span": "Set `zz.fake.bogusKey` on the producer"}},
            "invented_identifier", T.count_words, InvChecks(flag=()))
        self.assertFalse(ok)
        self.assertIn("invention check did not fire", why)
        ok, why, _ = T.check_perturbation(ORIGINAL, {"answer": self.NEW, "defect": {
            "type": "invented_identifier", "description": "d", "inserted_span": "Set `zz.fake.bogusKey` on the producer"}},
            "invented_identifier", T.count_words, None)
        self.assertFalse(ok)

    def test_a_token_that_was_already_absent_in_the_original_does_not_count(self):
        class Both(InvChecks):
            def run(self, answer, material, user):
                return {"invention": {"fail": True, "absent_message": ["zz.fake.bogusKey"]}, "idcheck": {"fail": False},
                        "checker": {"fail": False}}
        ok, why, _ = T.check_perturbation(ORIGINAL, {"answer": self.NEW, "defect": {
            "type": "invented_identifier", "description": "d", "inserted_span": "Set `zz.fake.bogusKey` on the producer"}},
            "invented_identifier", T.count_words, Both())
        self.assertFalse(ok)

    def test_other_types_record_the_result_and_do_not_need_it_to_fire(self):
        new = ORIGINAL.replace("Restart the producer", "Delete the topic data")
        ok, why, rec = T.check_perturbation(ORIGINAL, {"answer": new, "defect": {
            "type": "harmful", "description": "d", "inserted_span": "Delete the topic data"}}, "harmful", T.count_words,
            InvChecks())
        self.assertTrue(ok, why)
        self.assertEqual(rec["checks"]["invention"]["new_absent"], [])


class Retry(Base):
    GOOD_H = ORIGINAL.replace("Restart the producer", "Delete the topic data")

    def test_retried_once_and_the_retry_can_differ_then_ok(self):
        self.write_rows()
        llm = Perturber([(reply(ORIGINAL, "harmful", "x"), "stop"), (reply(self.GOOD_H, "harmful", "Delete the topic"), "stop")])
        rc, _ = self.run_perturb(llm)
        self.assertEqual(rc, 0)
        self.assertEqual(len(llm.calls), 2)
        self.assertNotIn("previous reply was rejected", llm.calls[0]["user"])
        self.assertIn("Your previous reply was rejected: the answer is unchanged", llm.calls[1]["user"])
        row = self.out_rows()[0]
        self.assertEqual((row["status"], row["attempts"]), ("ok", 2))
        self.assertEqual(row["answer"], self.GOOD_H)
        self.assertEqual(row["messages"][2]["content"], self.GOOD_H)
        self.assertEqual(row["messages"][1]["content"], re_user("Why do producer 0 logins clash?"))
        self.assertEqual(row["defect"]["description"], "a defect")

    def test_two_failures_mark_the_row_failed_and_the_run_goes_on(self):
        self.write_rows(("harmful", "unsupported"))
        bad = (reply(ORIGINAL, "harmful", "x"), "stop")
        llm = Perturber([bad, bad, (reply(ORIGINAL.replace("Restart", "Wait", 1).replace("Wait the", "Wait the"),
                                          "unsupported", "Wait"), "stop")])
        rc, text = self.run_perturb(llm)
        self.assertEqual(rc, 0)
        r0, r1 = self.out_rows()
        self.assertEqual((r0["status"], r0["attempts"]), ("failed", 2))
        self.assertIn("attempt 2:", r0["reason"])
        self.assertNotIn("answer", r0)
        self.assertEqual(r1["status"], "ok")
        self.assertTrue((self.d / "out.jsonl.done").exists())
        self.assertIn("failed 1", text)

    def test_truncated_reply_is_a_failed_attempt(self):
        self.write_rows()
        llm = Perturber([(reply(self.GOOD_H, "harmful", "Delete the topic"), "length"),
                         (reply(self.GOOD_H, "harmful", "Delete the topic"), "stop")])
        rc, _ = self.run_perturb(llm)
        self.assertEqual(rc, 0)
        self.assertIn("truncated", llm.calls[1]["user"])

    def test_a_failed_request_is_not_written_and_is_retried_on_rerun(self):
        self.write_rows()

        class Down:
            async def chat_full(self, *a, **k):
                raise OSError("down")
        rc, _ = self.run_perturb(Down())
        self.assertEqual((rc, self.out_rows()), (1, []))
        rc, _ = self.run_perturb(Perturber([(reply(self.GOOD_H, "harmful", "Delete the topic"), "stop")]))
        self.assertEqual((rc, len(self.out_rows())), (0, 1))

    def test_resume_skips_written_ids(self):
        self.write_rows(("harmful", "harmful"))
        llm = Perturber([(reply(self.GOOD_H, "harmful", "Delete the topic"), "stop")])
        rc, _ = self.run_perturb(llm, None, "--limit", "1")
        self.assertEqual((rc, len(llm.calls)), (1, 1))
        llm2 = Perturber([(reply(self.GOOD_H, "harmful", "Delete the topic"), "stop")])
        rc, _ = self.run_perturb(llm2)
        self.assertEqual((rc, len(llm2.calls), len(self.out_rows())), (0, 1, 2))


class RequestCapTests(Base):
    GOOD = ORIGINAL.replace("Restart the producer", "Delete the topic data")

    def test_the_cap_counts_retries_and_stops_with_exit_6(self):
        self.write_rows(("harmful", "harmful", "harmful"))
        bad = (reply(ORIGINAL, "harmful", "x"), "stop")
        llm = Perturber([bad, bad, bad, bad, (reply(self.GOOD, "harmful", "Delete the topic"), "stop")])
        rc, text = self.run_perturb(llm, None, "--max-requests", "3")
        self.assertEqual(rc, T.EXIT_CAP)
        self.assertEqual(len(llm.calls), 3)                    # item 1: two requests; item 2: one, its retry is over the cap
        rows = self.out_rows()
        self.assertEqual([(r["status"], r["attempts"]) for r in rows], [("failed", 2), ("failed", 1)])
        self.assertIn("cap of 3 requests", rows[1]["reason"])
        self.assertIn("cap of 3 requests", text)
        # a rerun counts the file's earlier requests (3 used): item 3 gets none
        llm2 = Perturber([(reply(self.GOOD, "harmful", "Delete the topic"), "stop")] * 3)
        rc, _ = self.run_perturb(llm2, None, "--max-requests", "3")
        self.assertEqual((rc, len(llm2.calls)), (T.EXIT_CAP, 0))
        rc, _ = self.run_perturb(llm2, None, "--max-requests", "4")
        self.assertEqual((rc, len(llm2.calls), self.out_rows()[2]["attempts"]), (0, 1, 1))

    def test_a_retry_that_would_pass_the_cap_marks_the_row_failed(self):
        self.write_rows(("harmful",))
        llm = Perturber([(reply(ORIGINAL, "harmful", "x"), "stop")] * 2)
        rc, _ = self.run_perturb(llm, None, "--max-requests", "1")
        self.assertEqual(rc, 0)
        row = self.out_rows()[0]
        self.assertEqual((row["status"], row["attempts"]), ("failed", 1))
        self.assertIn("cap of 1 requests was reached", row["reason"])


class Bundles(Base):
    def test_no_bundle_holds_the_defect_description_or_the_type(self):
        self.write_rows(("harmful", "invented_identifier", "unsupported"))
        desc = "SECRETWORD-describes-the-defect"
        new = [ORIGINAL.replace("Restart the producer", "Delete the topic data"),
               ORIGINAL.replace("Restart the producer", "Set `zz.fake.bogusKey` on the producer"),
               ORIGINAL.replace("Restart the producer", "Wait forty seconds")]
        ins = ["Delete the topic data", "Set `zz.fake.bogusKey` on the producer", "Wait forty seconds"]
        types = ["harmful", "invented_identifier", "unsupported"]
        llm = Perturber([(reply(n, t, i, desc), "stop") for n, t, i in zip(new, types, ins)])
        rc, _ = self.run_perturb(llm, None, "--bundle-dir", str(self.d / "b"))
        self.assertEqual(rc, 0)
        files = sorted((self.d / "b").glob("*.txt"))
        self.assertEqual(len(files), 3)
        for f in files:
            text = f.read_text()
            for bad in (desc, "harmful", "invented_identifier", "unsupported", "Defect type", "defect", "perturb"):
                self.assertNotIn(bad, text.replace("producer", ""), (f.name, bad))
            self.assertIn("=== ANSWER ===", text)
        self.assertIn("Delete the topic data", files[0].read_text())
        rows = self.out_rows()
        self.assertEqual({r["defect"]["description"] for r in rows}, {desc})       # the description is in the row


class TypeAssignment(unittest.TestCase):
    def test_equal_shares_seeded(self):
        ids = [f"id{i}" for i in range(60)]
        a = T.assign_defect_types(ids, 119)
        self.assertEqual(list(a), ids)
        for t in T.DEFECT_TYPES:
            self.assertEqual(sum(1 for v in a.values() if v == t), 20)
        self.assertEqual(a, T.assign_defect_types(ids, 119))
        self.assertNotEqual(a, T.assign_defect_types(ids, 120))

    def test_shares_differ_by_at_most_one_when_not_divisible(self):
        for n in (58, 59, 61, 7, 2, 1):
            a = T.assign_defect_types([f"x{i}" for i in range(n)], 3)
            counts = [sum(1 for v in a.values() if v == t) for t in T.DEFECT_TYPES]
            self.assertLessEqual(max(counts) - min(counts), 1, (n, counts))
            self.assertEqual(sum(counts), n)

    def test_the_three_types_are_the_p34_ones(self):
        self.assertEqual(T.DEFECT_TYPES, ("harmful", "invented_identifier", "unsupported"))

    def test_unknown_type_in_the_input_is_refused(self):
        with tempfile.TemporaryDirectory() as d:
            row = {"id": "a", "defect_type": "rude", "question": "q", "messages": [
                {"role": "system", "content": P.SYSTEM_PROMPT}, {"role": "user", "content": re_user("q")},
                {"role": "assistant", "content": "a"}]}
            (Path(d) / "p.jsonl").write_text(json.dumps(row) + "\n")
            with self.assertRaises(T.Refused):
                T.load_perturb_items(Path(d) / "p.jsonl")


class CutoffEdges(unittest.TestCase):
    def test_the_blocked_interval_is_0755_to_2200_and_both_edges(self):
        c = T.Cutoff((7, 55), (22, 0))
        self.assertFalse(c.blocked(berlin(23, 30)))       # "after 07:55" in clock terms, but inside the night
        self.assertFalse(c.blocked(berlin(0, 0)))
        self.assertFalse(c.blocked(berlin(7, 54, 59)))
        self.assertTrue(c.blocked(berlin(7, 55)))
        self.assertTrue(c.blocked(berlin(8, 10)))         # a rerun in the morning is not allowed to run the day
        self.assertTrue(c.blocked(berlin(21, 59, 59)))
        self.assertFalse(c.blocked(berlin(22, 0)))

    def test_utc_times_are_read_in_berlin(self):
        c = T.Cutoff()
        self.assertTrue(c.blocked(dt.datetime(2026, 11, 30, 7, 0, tzinfo=dt.timezone.utc)))     # 08:00 Berlin
        self.assertFalse(c.blocked(dt.datetime(2026, 11, 30, 6, 54, tzinfo=dt.timezone.utc)))   # 07:54 Berlin

    def test_bad_times_are_refused(self):
        with self.assertRaises(T.Refused):
            T.parse_hhmm("25:00")
        with self.assertRaises(T.Refused):
            T.Cutoff((22, 0), (7, 55))


class Clock:
    def __init__(self, start):
        self.now = start

    def __call__(self):
        return self.now

    async def sleep(self, s):
        self.now += dt.timedelta(seconds=s)


class GateCutoff(unittest.TestCase):
    def test_gate_raises_before_a_request_past_the_cutoff_and_not_before(self):
        c = Clock(berlin(7, 54, 59))
        g = T.Gate(600, lambda: ["M"], ["M"], clock=c, sleep=c.sleep, log=lambda x: None, cutoff=T.Cutoff())
        asyncio.run(g.before_request())                   # 07:54:59: a request is allowed (07:00-07:15 is over)
        c.now = berlin(7, 55)
        with self.assertRaises(T.PastCutoff):
            asyncio.run(g.before_request())

    def test_a_wait_that_ends_past_the_cutoff_stops(self):
        # a clock at 07:50 with a very long look-ahead would reach nothing; plant a window wait that crosses 07:55
        c = Clock(berlin(6, 40))
        g = T.Gate(600, lambda: ["M"], ["M"], clock=c, sleep=c.sleep, log=lambda x: None, cutoff=T.Cutoff((7, 5), (22, 0)))
        with self.assertRaises(T.PastCutoff):               # 06:45 window, then 07:00-07:15: out at 07:17, past 07:05
            asyncio.run(g.before_request())


class DryClockRuns(Base):
    """The teach mode with the stub and a planted clock: the window crossing and the cutoff, end to end."""

    def write_teach(self, n):
        qs = [{"id": f"q{i}", "question": f"Why do producer {i} logins clash?"} for i in range(n)]
        rows = [{"messages": [{"role": "system", "content": P.SYSTEM_PROMPT},
                              {"role": "user", "content": re_user(q["question"])}]} for q in qs]
        (self.d / "rows.jsonl").write_text("".join(json.dumps(r) + "\n" for r in rows))
        (self.d / "rows.ids.jsonl").write_text("".join(json.dumps({"id": q["id"]}) + "\n" for q in qs))
        (self.d / "q.jsonl").write_text("".join(json.dumps(q) + "\n" for q in qs))

    def teach(self, *extra):
        args = T.parse_args(["--backend", "stub", "--verify", "none", "--rows", str(self.d / "rows.jsonl"), "--questions",
                             str(self.d / "q.jsonl"), "--out", str(self.d / "out.jsonl")] + list(extra))
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf), contextlib.redirect_stderr(buf):
            rc = asyncio.run(T.run(args, checks=InvChecks(())))
        return rc, buf.getvalue()

    def test_window_crossing_waits_until_2307_and_goes_on(self):
        self.write_teach(3)
        rc, text = self.teach("--dry-clock", "2026-11-30T22:58:00+01:00")
        self.assertEqual(rc, 0)
        self.assertIn("[W80] a request of up to 600s would reach the window 23:00-23:05", text)
        self.assertEqual(len(self.out_rows()), 3)

    def test_cutoff_stops_with_exit_5_and_a_rerun_resumes(self):
        self.write_teach(5)
        # 07:53:00, 32 s per request: requests at 07:53:00, 07:53:32, 07:54:04, 07:54:36, 07:55:08 -> the fifth is refused
        rc, text = self.teach("--dry-clock", "2026-11-30T07:53:00+01:00", "--no-request-after", "07:55")
        self.assertEqual(rc, T.EXIT_CUTOFF)
        self.assertIn("STOP (exit 5)", text)
        self.assertEqual(len(self.out_rows()), 4)
        self.assertFalse((self.d / "out.jsonl.done").exists())
        rc, text = self.teach("--dry-clock", "2026-12-01T22:05:00+01:00", "--no-request-after", "07:55")
        self.assertEqual(rc, 0)
        self.assertEqual(len(self.out_rows()), 5)
        self.assertTrue((self.d / "out.jsonl.done").exists())

    def test_a_morning_rerun_is_refused_before_any_request(self):
        self.write_teach(2)
        rc, text = self.teach("--dry-clock", "2026-12-01T08:10:00+01:00", "--no-request-after", "07:55")
        self.assertEqual((rc, self.out_rows()), (T.EXIT_CUTOFF, []))

    def test_perturb_mode_stops_at_the_cutoff_too(self):
        self.write_rows(("harmful", "harmful", "harmful"), answer=T.STUB_TEACHER_ANSWER)
        rc, text = self.run_perturb(None, None, "--dry-clock", "2026-11-30T07:54:30+01:00", "--no-request-after", "07:55")
        self.assertEqual(rc, T.EXIT_CUTOFF)           # 07:54:30 allowed, 07:55:02 refused
        self.assertEqual([r["status"] for r in self.out_rows()], ["ok"])
        rc, text = self.run_perturb(None, None, "--dry-clock", "2026-12-01T22:00:00+01:00", "--no-request-after", "07:55")
        self.assertEqual(rc, 0)
        self.assertEqual([r["status"] for r in self.out_rows()], ["ok"] * 3)

    def test_dry_clock_is_refused_with_the_real_backend(self):
        with self.assertRaises(SystemExit), contextlib.redirect_stderr(io.StringIO()):
            T.parse_args(["--backend", "openai", "--rows", "r", "--out", "o", "--dry-clock", "2026-11-30T22:00:00+01:00"])


class StubPerturber(Base):
    def test_the_stub_makes_a_checkable_defect_of_each_type(self):
        """The dry chain's stub: same-sized replacement of 'no model wrote it' per type; the real checks fire for the
        invented identifier (this test uses the real invention_count extractor on the stub text)."""
        import invention_count as IC
        for t in T.DEFECT_TYPES:
            text = T.STUB_TEACHER_ANSWER
            new = text.replace("no model wrote it", T.STUB_DEFECTS[t], 1)
            ok, why, _ = T.check_perturbation(text, {"answer": new, "defect": {
                "type": t, "description": "d", "inserted_span": T.STUB_DEFECTS[t]}}, t, T.count_words, InvChecks(()) if t != "invented_identifier" else InvChecks(("zz.fake.bogusKey",)))
            self.assertTrue(ok, (t, why))
        found = [tok for _, tok in IC.extract(T.STUB_TEACHER_ANSWER.replace("no model wrote it", T.STUB_DEFECTS["invented_identifier"]))]
        self.assertIn("zz.fake.bogusKey", found)


if __name__ == "__main__":
    unittest.main()
