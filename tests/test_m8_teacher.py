"""B102: the pack/5 teacher (scripts/m8_teacher.py), offline: stub models, a fixed clock, fake checks; no server, no GPU,
no files of work/ (the rows are built here in RE's format from kafka_sre_rag.prompts)."""
import asyncio
import datetime as dt
import json
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
sys.path.insert(0, str(ROOT))

import generate_qa as G  # noqa: E402
import m8_teacher as T  # noqa: E402
from kafka_sre_rag import prompts as P  # noqa: E402

# pack/5's texts; a change needs a new PACK_PROMPT_VERSION and a new pilot
TEACHER_BLOCK_SHA256 = "7bb3ebe520205742573cb2d125e8582c6e43dcd0f23a9fef4c393f23e4536116"
VERIFY_SYSTEM_SHA256 = "0ec418f84134ac6f597a06e50018f3c8e640378476b416e59516254e70d257ec"

GOOD = ("Set `sasl.jaas.config` on each producer, one per client.\n\n"
        "The retrieved documentation does not cover running two logins in one JVM.")


def re_user(question, n=1):
    items = "\n\n".join(f"apache-kafka — Title {i}\nText {i} with `sasl.jaas.config`." for i in range(n))
    cards = P.LOOKUP_CARDS_HEADER + "\n- config key `sasl.jaas.config` [Kafka 4.3]"
    return P.INSTRUCTION + "\n\n" + items + "\n\n" + cards + "\n\nQuestion: " + question


class Stub:
    """generate_qa.LLM's interface. replies: list of (text, finish) popped per call, else a default."""

    def __init__(self, default, replies=None):
        self.default, self.replies, self.calls = default, list(replies or []), []

    async def chat_full(self, system, user, temperature=None, max_tokens=None, extra_body=None):
        self.calls.append({"system": system, "user": user})
        return self.replies.pop(0) if self.replies else (self.default, "stop")

    async def chat(self, system, user, temperature=None, max_tokens=None, extra_body=None):
        return (await self.chat_full(system, user, temperature, max_tokens, extra_body))[0]


def teacher_reply(answer=GOOD, coverage="partial"):
    return json.dumps({"coverage": coverage, "not_covered": "x", "answer": answer})


GROUNDED = json.dumps({"claims": [], "identifiers_not_in_material": [], "causes_with_check_and_fix": 0,
                       "coverage": "partial", "gap_ok": True, "grounded": True, "reason": "ok"})


class FakeChecks:
    def __init__(self, fail=()):
        self.fail, self.calls = set(fail), []

    def run(self, answer, material, user):
        self.calls.append((answer, material, user))
        return {k: {"fail": k in self.fail} for k in ("invention", "idcheck", "checker")}


class Base(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.d = Path(self.tmp.name)
        self.addCleanup(self.tmp.cleanup)

    def write_inputs(self, n=3, ids_file=True):
        qs = [{"id": f"q{i}", "question": f"Why do producer {i} logins clash?"} for i in range(n)]
        rows = [{"messages": [{"role": "system", "content": P.SYSTEM_PROMPT},
                              {"role": "user", "content": re_user(q["question"], 2)}]} for q in qs]
        if not ids_file:
            rows = [{"id": q["id"], **r} for q, r in zip(qs, rows)]
        (self.d / "rows.jsonl").write_text("".join(json.dumps(r) + "\n" for r in rows))
        if ids_file:
            (self.d / "rows.ids.jsonl").write_text("".join(json.dumps({"id": q["id"]}) + "\n" for q in qs))
        (self.d / "q.jsonl").write_text("".join(json.dumps(q) + "\n" for q in qs))
        return qs, rows

    def args(self, *extra):
        return T.parse_args(["--backend", "stub", "--rows", str(self.d / "rows.jsonl"), "--questions",
                             str(self.d / "q.jsonl"), "--out", str(self.d / "out.jsonl")] + list(extra))

    def run_teacher(self, args, llm=None, vllm=None, gate=None, checks=None):
        llm = llm or Stub(teacher_reply())
        vllm = vllm or Stub(GROUNDED)
        return asyncio.run(T.run(args, llm, vllm, gate=gate, checks=checks or FakeChecks())), llm, vllm

    def out_rows(self):
        p = self.d / "out.jsonl"
        return [json.loads(line) for line in p.read_text().splitlines() if line.strip()] if p.exists() else []


class TrainedRow(Base):
    def test_system_and_user_byte_equal_and_no_teacher_block(self):
        qs, rows = self.write_inputs()
        rc, llm, vllm = self.run_teacher(self.args())
        self.assertEqual(rc, 0)
        out = self.out_rows()
        self.assertEqual([r["id"] for r in out], [q["id"] for q in qs])
        for r, src in zip(out, rows):
            sysm, user, asst = r["messages"]
            self.assertEqual((sysm["role"], user["role"], asst["role"]), ("system", "user", "assistant"))
            self.assertEqual(sysm["content"].encode(), src["messages"][0]["content"].encode())
            self.assertEqual(user["content"].encode(), src["messages"][1]["content"].encode())
            self.assertEqual(asst["content"], GOOD)
            for m in r["messages"]:
                self.assertNotIn("Teacher instructions", m["content"])
                self.assertNotIn(T.TEACHER_BLOCK, m["content"])
        # the teacher request: RE's system, then the block; RE's user message unchanged
        for call, src in zip(llm.calls, rows):
            self.assertEqual(call["system"], P.SYSTEM_PROMPT + "\n\n" + T.TEACHER_BLOCK)
            self.assertEqual(call["user"], src["messages"][1]["content"])
        # the verifier: the material without RE's instruction line or the question line
        v0 = vllm.calls[0]
        self.assertEqual(v0["system"], T.VERIFY_SYSTEM)
        self.assertTrue(v0["user"].startswith("<material>\napache-kafka — Title 0\n"))
        self.assertIn(P.LOOKUP_CARDS_HEADER, v0["user"])
        self.assertNotIn(P.INSTRUCTION, v0["user"])
        self.assertTrue(v0["user"].endswith(f"\n</material>\n\nQuestion: {qs[0]['question']}\n\nAnswer:\n{GOOD}"))

    def test_ids_inside_rows_also_read(self):
        self.write_inputs(ids_file=False)
        rc, _, _ = self.run_teacher(self.args())
        self.assertEqual(rc, 0)
        self.assertEqual(len(self.out_rows()), 3)

    def test_row_not_in_re_format_is_refused_before_any_request(self):
        qs, rows = self.write_inputs()
        rows[1]["messages"][1]["content"] = rows[1]["messages"][1]["content"].replace("Question: ", "Q: ")
        (self.d / "rows.jsonl").write_text("".join(json.dumps(r) + "\n" for r in rows))
        rc, llm, _ = self.run_teacher(self.args())
        self.assertEqual(rc, 2)
        self.assertEqual(llm.calls, [])
        self.assertFalse((self.d / "out.jsonl").exists())


class Prompts(unittest.TestCase):
    def test_pack5_texts_are_pinned(self):
        self.assertEqual(T.sha(T.TEACHER_BLOCK), TEACHER_BLOCK_SHA256)
        self.assertEqual(T.sha(T.VERIFY_SYSTEM), VERIFY_SYSTEM_SHA256)

    def test_only_the_listed_replacements_differ_from_pack4(self):
        back = T.TEACHER_BLOCK
        for old, new, _ in T.TEACHER_CHANGES:
            back = back.replace(new, old)
        self.assertEqual(back, G.PACK_GEN_SYSTEM)
        self.assertIn('"The retrieved documentation does not cover <what is missing>."', T.TEACHER_BLOCK)
        self.assertTrue(T.TEACHER_BLOCK.endswith('"answer": "..."}'))
        self.assertNotIn("<withheld>", T.VERIFY_SYSTEM)
        self.assertNotIn("Excerpts are numbered", T.VERIFY_SYSTEM)


class Version(Base):
    def test_version_recorded_and_stale_file_refused(self):
        self.write_inputs()
        rc, _, _ = self.run_teacher(self.args())
        self.assertEqual(rc, 0)
        self.assertEqual({r["prompt_version"] for r in self.out_rows()}, {"pack/5"})
        done = json.loads((self.d / "out.jsonl.done").read_text())
        self.assertEqual(done["prompt_version"], "pack/5")
        # a file of pack/4 rows is refused, nothing written
        stale = self.d / "stale.jsonl"
        stale.write_text(json.dumps({"id": "q0", "prompt_version": "pack/4"}) + "\n")
        before = stale.read_bytes()
        a = self.args()
        a.out = str(stale)
        rc, llm, _ = self.run_teacher(a)
        self.assertEqual(rc, 2)
        self.assertEqual(llm.calls, [])
        self.assertEqual(stale.read_bytes(), before)

    def test_other_verify_mode_in_the_file_is_refused(self):
        self.write_inputs()
        self.assertEqual(self.run_teacher(self.args("--limit", "1"))[0], 1)
        rc, llm, _ = self.run_teacher(self.args("--verify", "none"))
        self.assertEqual(rc, 2)
        self.assertEqual(llm.calls, [])


def berlin(h, m, s=0, day=29):
    return dt.datetime(2026, 11, day, h, m, s, tzinfo=T.TZ)


class Clock:
    def __init__(self, start):
        self.now, self.slept = start, []

    def __call__(self):
        return self.now

    async def sleep(self, s):
        self.slept.append(s)
        self.now += dt.timedelta(seconds=s)


def gate_at(start, timeout=600, models=("M",), need=("M",)):
    c = Clock(start)
    lines = []
    g = T.Gate(timeout, lambda: list(models), need, clock=c, sleep=c.sleep, log=lines.append)
    return g, c, lines


class Windows(unittest.TestCase):
    def test_request_that_would_reach_2300_waits_until_2307(self):
        g, c, lines = gate_at(berlin(22, 55))
        asyncio.run(g.before_request())
        self.assertGreaterEqual(c.now, berlin(23, 7))
        self.assertLess(c.now, berlin(23, 8))
        self.assertEqual(len(lines), 12)          # one line a minute, 22:55 to 23:07
        self.assertTrue(all(s <= 60 for s in c.slept))
        self.assertIn("23:00-23:05", lines[0])

    def test_request_that_ends_before_2300_does_not_wait(self):
        for start in (berlin(22, 40), berlin(22, 49, 59)):
            g, c, lines = gate_at(start)
            asyncio.run(g.before_request())
            self.assertEqual((c.now, c.slept, lines), (start, [], []))

    def test_inside_a_window_waits_and_morning_windows_chain(self):
        g, c, _ = gate_at(berlin(23, 2))
        asyncio.run(g.before_request())
        self.assertGreaterEqual(c.now, berlin(23, 7))
        g, c, _ = gate_at(berlin(6, 44))      # 06:52 + 10 min reaches 07:00: wait again, to 07:17
        asyncio.run(g.before_request())
        self.assertGreaterEqual(c.now, berlin(7, 17))
        self.assertEqual(g.waits, 2)

    def test_after_a_wait_a_missing_model_raises(self):
        g, c, _ = gate_at(berlin(22, 58), models=("Other",))
        with self.assertRaises(T.ModelGone) as e:
            asyncio.run(g.before_request())
        self.assertIn("M", str(e.exception))
        g, c, _ = gate_at(berlin(22, 0), models=())      # no wait: the list is not read
        asyncio.run(g.before_request())

    def test_gate_covers_every_http_request_of_generate_qa_llm(self):
        import httpx
        sent = []

        def handler(request):
            sent.append(request)
            return httpx.Response(200, json={"choices": [{"message": {"content": "{}"}, "finish_reason": "stop"}]})
        llm = G.LLM("http://stub.invalid/v1", "M", "k", 0.0, 10, {}, {"calls": 0, "prompt_tokens": 0,
                                                                     "completion_tokens": 0, "reasoning_tokens": 0})
        llm.client = httpx.AsyncClient(base_url="http://stub.invalid/v1", transport=httpx.MockTransport(handler))
        g, c, _ = gate_at(berlin(22, 0))
        T.install_gate(llm, g, 600)
        self.assertEqual(asyncio.run(llm.chat_full("s", "u")), ("{}", "stop"))
        self.assertEqual(len(sent), 1)
        g2, c2, _ = gate_at(berlin(22, 57), models=())
        T.install_gate(llm, g2, 600)
        with self.assertRaises(T.ModelGone):      # not swallowed by LLM's retry loop
            asyncio.run(llm.chat_full("s", "u"))
        self.assertEqual(len(sent), 1)


class WindowsRun(Base):
    def test_missing_model_after_a_wait_exits_4_and_sends_nothing(self):
        self.write_inputs()
        g, c, _ = gate_at(berlin(22, 56), models=("Another-Clients-Model",))
        rc, llm, vllm = self.run_teacher(self.args(), gate=g)
        self.assertEqual(rc, 4)
        self.assertEqual((llm.calls, vllm.calls), ([], []))
        self.assertEqual(self.out_rows(), [])
        self.assertFalse((self.d / "out.jsonl.done").exists())


class LoadedAfterWait(Base):
    """Decision 4 on B102: after a W80 wait the model must be in /api/status loaded_models (mocked here)."""
    URL = "http://stub.invalid/v1"

    def status(self, loaded, seen):
        import httpx

        def handler(request):
            seen.append((request.url.path, request.headers.get("authorization")))
            return httpx.Response(200, json={"loaded_models": list(loaded), "active_requests": 0,
                                             "waiting_requests": 0})
        return T.status_loaded_lister(self.URL, "k", transport=httpx.MockTransport(handler))

    def test_listed_but_unloaded_after_a_wait_exits_4_and_sends_nothing(self):
        self.write_inputs()
        seen = []
        c = Clock(berlin(22, 58))
        g = T.Gate(600, lambda: ["M"], ["M"], clock=c, sleep=c.sleep, log=lambda line: None,
                   loaded_fn=self.status(["Another-Clients-Model"], seen))
        rc, llm, vllm = self.run_teacher(self.args(), gate=g)
        self.assertEqual(rc, 4)
        self.assertEqual((llm.calls, vllm.calls, self.out_rows()), ([], [], []))
        self.assertEqual(seen, [("/api/status", "Bearer k")])       # at the root, not under /v1

    def test_loaded_after_a_wait_goes_on_and_no_wait_reads_no_status(self):
        seen = []
        c = Clock(berlin(22, 58))
        g = T.Gate(600, lambda: ["M"], ["M"], clock=c, sleep=c.sleep, log=lambda line: None,
                   loaded_fn=self.status(["M"], seen))
        asyncio.run(g.before_request())
        self.assertEqual(len(seen), 1)
        c.now = berlin(12, 0)
        asyncio.run(g.before_request())
        g.check_models("before the first request")                  # the start check: the listing only
        self.assertEqual(len(seen), 1)

    def test_unreadable_status_after_a_wait_exits(self):
        c = Clock(berlin(22, 58))

        def broken():
            raise OSError("no route")
        g = T.Gate(600, lambda: ["M"], ["M"], clock=c, sleep=c.sleep, log=lambda line: None, loaded_fn=broken)
        with self.assertRaises(T.ModelGone) as e:
            asyncio.run(g.before_request())
        self.assertIn("/api/status could not be read", str(e.exception))


class WaitTiming(Base):
    def test_w80_wait_is_not_counted_as_request_time(self):
        self.write_inputs(1)
        g, c, _ = gate_at(berlin(22, 58))
        epoch = c.now
        rc = asyncio.run(T.run(self.args(), Stub(teacher_reply()), Stub(GROUNDED), gate=g, checks=FakeChecks(),
                               mono=lambda: (c.now - epoch).total_seconds()))
        self.assertEqual(rc, 0)
        secs = self.out_rows()[0]["secs"]
        self.assertEqual((secs["answer"], secs["verify"]), (0.0, 0.0))
        self.assertEqual(secs["w80_wait"], 540.0)      # 22:58 to 23:07


class RealBackend(Base):
    """--backend openai end to end, offline: server_config, the model list and the HTTP transport are patched."""
    URL, KEY = "http://stub.invalid", "k-not-a-real-key"

    def no_status(self):
        raise AssertionError("/api/status is read only after a W80 wait, not at the start")

    def run_openai(self, listed):
        import contextlib
        import io
        from unittest import mock
        import httpx
        sent = []

        def handler(request):
            body = json.loads(request.content)
            sent.append((request.url.path, body, request.headers.get("authorization")))
            text = GROUNDED if body["messages"][0]["content"] == T.VERIFY_SYSTEM else teacher_reply()
            return httpx.Response(200, json={"choices": [{"message": {"content": text}, "finish_reason": "stop"}],
                                             "usage": {}})
        real_make_llms, real_make_gate = G.make_llms, T.make_gate

        def make_llms(ns):
            llm, vllm = real_make_llms(ns)
            for x in {id(llm): llm, id(vllm): vllm}.values():
                x.client = httpx.AsyncClient(base_url=x.client.base_url, headers=x.client.headers,
                                             transport=httpx.MockTransport(handler))
            return llm, vllm

        def make_gate(args):
            g = real_make_gate(args)
            g.clock = lambda: berlin(12, 0)        # no window, whatever the time of the test run
            return g
        args = T.parse_args(["--rows", str(self.d / "rows.jsonl"), "--questions", str(self.d / "q.jsonl"),
                             "--out", str(self.d / "out.jsonl")])
        buf = io.StringIO()
        with mock.patch("kb_write_entries.server_config", return_value=(self.URL, self.KEY)), \
                mock.patch.object(T, "models_lister", lambda url, key: (lambda: list(listed))), \
                mock.patch.object(T, "status_loaded_lister", lambda url, key: self.no_status), \
                mock.patch.object(G, "make_llms", make_llms), mock.patch.object(T, "make_gate", make_gate), \
                contextlib.redirect_stdout(buf), contextlib.redirect_stderr(buf):
            rc = asyncio.run(T.run(args, checks=FakeChecks()))
        return rc, sent, buf.getvalue()

    def test_model_not_listed_at_start_exits_4_with_no_request(self):
        self.write_inputs(1)
        rc, sent, printed = self.run_openai(["Another-Clients-Model"])
        self.assertEqual((rc, sent), (4, []))
        self.assertIn("STOP (exit 4)", printed)
        self.assertFalse((self.d / "out.jsonl").exists())

    def test_requests_are_reS_messages_and_secrets_are_not_printed(self):
        qs, rows = self.write_inputs(1)
        rc, sent, printed = self.run_openai([T.DEFAULT_MODEL])
        self.assertEqual(rc, 0)
        self.assertEqual([s[0] for s in sent], ["/v1/chat/completions"] * 2)
        (_, teach, auth), (_, ver, _) = sent
        self.assertEqual(auth, "Bearer " + self.KEY)
        self.assertEqual(teach["model"], T.DEFAULT_MODEL)
        self.assertEqual(teach["chat_template_kwargs"], {"thinking_mode": "chat"})
        self.assertEqual(teach["messages"], [{"role": "system", "content": P.SYSTEM_PROMPT + "\n\n" + T.TEACHER_BLOCK},
                                             {"role": "user", "content": rows[0]["messages"][1]["content"]}])
        self.assertEqual((ver["temperature"], ver["messages"][0]["content"]), (0.0, T.VERIFY_SYSTEM))
        self.assertIs(self.out_rows()[0]["kept"], True)
        written = (self.d / "out.jsonl").read_text() + (self.d / "out.jsonl.done").read_text()
        for secret in (self.KEY, "stub.invalid"):
            self.assertNotIn(secret, printed)
            self.assertNotIn(secret, written)


class Resume(Base):
    def test_resume_skips_done_ids(self):
        qs, _ = self.write_inputs()
        rc, llm1, _ = self.run_teacher(self.args("--limit", "1"))
        self.assertEqual((rc, len(llm1.calls)), (1, 1))
        self.assertFalse((self.d / "out.jsonl.done").exists())
        rc, llm2, _ = self.run_teacher(self.args())
        self.assertEqual(rc, 0)
        self.assertEqual(len(llm2.calls), 2)
        self.assertNotIn(qs[0]["question"], llm2.calls[0]["user"])
        self.assertEqual(sorted(r["id"] for r in self.out_rows()), ["q0", "q1", "q2"])
        self.assertTrue((self.d / "out.jsonl.done").exists())
        rc, llm3, _ = self.run_teacher(self.args())
        self.assertEqual((rc, llm3.calls), (0, []))

    def test_failed_request_is_not_written_and_retried(self):
        self.write_inputs(1)

        class Down(Stub):
            async def chat_full(self, *a, **k):
                raise OSError("down")
        rc, _, _ = self.run_teacher(self.args(), llm=Down(""))
        self.assertEqual((rc, self.out_rows()), (1, []))
        rc, _, _ = self.run_teacher(self.args())
        self.assertEqual((rc, len(self.out_rows())), (0, 1))


class Kept(Base):
    def test_failing_check_is_not_kept(self):
        self.write_inputs(1)
        rc, _, _ = self.run_teacher(self.args(), checks=FakeChecks(fail={"idcheck"}))
        r = self.out_rows()[0]
        self.assertIs(r["kept"], False)
        self.assertIn("checks failed: idcheck", r["reason"])
        self.assertTrue(r["checks"]["idcheck"]["fail"])
        self.assertIs(r["verify"]["grounded"], True)       # grounded, but a check failed

    def test_mechanical_problem_truncation_and_ungrounded_are_not_kept(self):
        self.write_inputs(3)
        llm = Stub(teacher_reply(), [(teacher_reply("As the excerpt says, set `sasl.jaas.config`.\n\nThe retrieved "
                                                   "documentation does not cover two logins."), "stop"),
                                     (teacher_reply(), "length"), (teacher_reply(), "stop")])
        vllm = Stub(json.dumps({"grounded": False, "reason": "claim 2 unsupported"}))
        self.run_teacher(self.args(), llm=llm, vllm=vllm)
        r0, r1, r2 = self.out_rows()
        self.assertIs(r0["kept"], False)
        self.assertTrue(r0["checks"]["mech"]["fail"])
        self.assertIn("checks failed: mech", r0["reason"])
        self.assertIs(r1["kept"], False)
        self.assertIn("truncated", r1["reason"])
        self.assertIs(r2["kept"], False)
        self.assertIn("not grounded", r2["reason"])
        self.assertEqual(len(vllm.calls), 2)                 # no verifier request for the truncated reply


class VerifyNone(Base):
    def test_answers_only_pending_read_and_blind_bundles(self):
        qs, rows = self.write_inputs(2)
        bundles = self.d / "bundles"
        llm = Stub(teacher_reply(), [(teacher_reply(), "stop"), (teacher_reply(), "stop")])
        rc, _, vllm = self.run_teacher(self.args("--verify", "none", "--bundle-dir", str(bundles)), llm=llm,
                                       checks=FakeChecks())
        self.assertEqual(rc, 0)
        self.assertEqual(vllm.calls, [])
        out = self.out_rows()
        for r in out:
            self.assertIsNone(r["verify"])
            self.assertEqual(r["kept"], "pending_read")
            self.assertEqual(r["verify_mode"], "none")
            self.assertIsNone(r["verify_model"])
            self.assertEqual(set(r["checks"]), {"mech", "invention", "idcheck", "checker"})
        files = sorted(p.name for p in bundles.iterdir())
        self.assertEqual(files, ["q0.txt", "q1.txt"])
        text = (bundles / "q0.txt").read_text()
        material = T.split_user(rows[0]["messages"][1]["content"], qs[0]["question"])
        self.assertIn(qs[0]["question"], text)
        self.assertIn(material, text)
        self.assertIn(GOOD, text)
        for word in ("grounded", "pending", "kept", T.DEFAULT_MODEL, "stub", "verdict", "pack/5"):
            self.assertNotIn(word, text)

    def test_failing_check_under_verify_none_is_not_kept(self):
        self.write_inputs(1)
        self.run_teacher(self.args("--verify", "none"), checks=FakeChecks(fail={"checker"}))
        self.assertIs(self.out_rows()[0]["kept"], False)


if __name__ == "__main__":
    unittest.main()
