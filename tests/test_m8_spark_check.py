"""SC-1: scripts/m8_spark_check.py, offline: a stub llama-server and a stub vLLM on 127.0.0.1, fake tokenizers and a synthetic
tree in a temp dir (no real row, no model, no other host). One test loads the BF16 model folder's tokenizer when it is there.
Run with both interpreters: work/m8/venv/bin/python (render-check, canary and run; the score tests are skipped there, since
score runs under .venv) and .venv/bin/python (everything, score included)."""
import contextlib
import hashlib
import io
import json
import sys
import tempfile
import threading
import time
import unittest
import unittest.mock
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
sys.path.insert(0, str(ROOT))

import m8_spark_check as S  # noqa: E402

P = S.p24(placeholder=True)                   # scripts/m8_p24.py, as the m8-venv subcommands import it
SCORE_HERE = not S.placeholder_loaded()       # score runs under .venv/bin/python (real httpx) only
from kafka_sre_rag import prompts as PR  # noqa: E402

SECRET = "SECRET-ID-"                          # every synthetic item id starts with it; no request may hold it
SPECIAL = {"<bos>": 2, "<eos>": 1, "<|turn>": 105, "<turn|>": 106, "<x50>": 50}
REV = {v: k for k, v in SPECIAL.items()}
KINDS = ("name_setting", "fix_manifest", "error_name", "write_resource")


class CharTok:
    """One id per character (1000 + code point) and five special tokens; Gemma-like ids for <bos> and <turn|>."""
    bos_token_id, bos_token, eos_token_ids, chat_template = 2, "<bos>", {1, 106, 50}, "fake"

    def apply_chat_template(self, messages, tokenize=False, add_generation_prompt=True, **kw):
        s = "<bos>" + "".join(f"<|turn>{m['role']}\n{m['content']}<turn|>\n" for m in messages)
        return s + ("<|turn>model\n" if add_generation_prompt else "")

    def encode(self, text, add_special_tokens=False):
        ids, i = [], 0
        while i < len(text):
            for sp, tid in SPECIAL.items():
                if text.startswith(sp, i):
                    ids.append(tid)
                    i += len(sp)
                    break
            else:
                ids.append(1000 + ord(text[i]))
                i += 1
        return ids

    def decode(self, ids):
        return "".join(REV.get(t) or chr(t - 1000) for t in ids)

    def convert_tokens_to_ids(self, t):
        return SPECIAL.get(t)


TOK = CharTok()


# ---------------------------------------------------------------- the stub server

class Stub:
    """llama-server (/health, /props, /completion) or vLLM (/health, /v1/models, /version, /v1/completions) on 127.0.0.1."""

    def __init__(self, kind="llama", answer="GOOD answer", answer_ids=None, add_bos=False, eval_offset=0, fail_at=(),
                 delay_s=0.0, bos_token="<bos>", n_ctx=16384, model_path="/models/stub-Q8_0.gguf", build="b0-stub",
                 tick=None, return_tokens=True, echo=None, port=0):
        self.kind, self.add_bos, self.eval_offset, self.fail_at = kind, add_bos, eval_offset, set(fail_at)
        self.delay_s, self.bos_token, self.n_ctx, self.model_path, self.build = delay_s, bos_token, n_ctx, model_path, build
        self.tick, self.return_tokens, self.echo = tick, return_tokens, echo
        self.answer_ids = answer_ids if answer_ids is not None else TOK.encode(answer) + [106] + TOK.encode(" after the stop")
        self.requests, self.completions = [], 0
        self.httpd = ThreadingHTTPServer(("127.0.0.1", port), _handler())
        self.httpd.daemon_threads = True
        self.httpd.stub = self
        self.thread = threading.Thread(target=self.httpd.serve_forever, daemon=True)
        self.thread.start()

    @property
    def url(self):
        return f"http://127.0.0.1:{self.httpd.server_address[1]}"

    def prompts(self):
        return [json.loads(b)["prompt"] for m, p, h, b in self.requests if m == "POST"]

    def close(self):
        self.httpd.shutdown()
        self.httpd.server_close()


def _handler():
    class H(BaseHTTPRequestHandler):
        def log_message(self, *a):
            pass

        def _send(self, code, obj):
            b = json.dumps(obj).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(b)))
            self.end_headers()
            self.wfile.write(b)

        def do_GET(self):
            st = self.server.stub
            st.requests.append(("GET", self.path, dict(self.headers), b""))
            if self.path == "/health":
                return self._send(200, {"status": "ok"})
            if st.kind == "llama" and self.path == "/props":
                return self._send(200, {"default_generation_settings": {"n_ctx": st.n_ctx}, "model_path": st.model_path,
                                        "build_info": st.build, "bos_token": st.bos_token, "total_slots": 1})
            if st.kind == "vllm" and self.path == "/v1/models":
                return self._send(200, {"data": [{"id": st.model_path, "root": st.model_path, "max_model_len": st.n_ctx}]})
            if st.kind == "vllm" and self.path == "/version":
                return self._send(200, {"version": st.build})
            return self._send(404, {"error": "not found"})

        def do_POST(self):
            st = self.server.stub
            raw = self.rfile.read(int(self.headers.get("Content-Length") or 0))
            st.requests.append(("POST", self.path, dict(self.headers), raw))
            st.completions += 1
            if st.tick:
                st.tick()
            if st.delay_s:
                time.sleep(st.delay_s)
            if st.completions in st.fail_at:
                return self._send(500, {"error": "stub failure"})
            body = json.loads(raw)
            prompt = body["prompt"]
            if st.kind == "llama" and self.path == "/completion":
                d = {"content": "not used", "tokens_evaluated": len(prompt) + (1 if st.add_bos else 0) + st.eval_offset,
                     "truncated": False, "stop_type": "eos"}
                if st.return_tokens:
                    d["tokens"] = st.answer_ids[:body["n_predict"]]
                return self._send(200, d)
            if st.kind == "vllm" and self.path == "/v1/completions":
                echo = prompt if st.echo is None else st.echo
                return self._send(200, {"choices": [{"token_ids": st.answer_ids[:body["max_tokens"]], "finish_reason": "stop",
                                                     "prompt_token_ids": echo}],
                                        "usage": {"prompt_tokens": len(prompt) + st.eval_offset}})
            return self._send(404, {"error": "not found"})
    return H


class FakeClock:
    def __init__(self):
        self.t = 0.0

    def time(self):
        return self.t

    def adder(self, hours):
        def tick():
            self.t += hours * 3600
        return tick


# ---------------------------------------------------------------- fixtures

def make_prep(n=6):
    items = [(f"{SECRET}{i:03d}", TOK.encode(f"<bos><|turn>user\nprompt number {i}<turn|>\n<|turn>model\n")) for i in range(n)]
    return {"items": items, "tok": TOK, "eos_ids": [1, 50, 106], "bos_id": 2, "bos_token": "<bos>", "shas": {"rows": "0" * 64},
            "rows_rel": "rows", "model": "fake", "base": "fake", "counts": {}}


def wr(path, rows):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("".join(json.dumps(r) + "\n" for r in rows), encoding="utf-8")


def sha(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def make_tree(root, passes, n=100):
    """Items, [system, user] rows, the answers of bf16, ptq8, ptq4 and dwq4 with their step records, bf16's settings."""
    root = Path(root)
    ids = [f"{SECRET}{k:03d}" for k in range(n)]
    wr(root / P.ITEMS, [{"id": i, "kind": KINDS[k % 4], "question": f"q {k}", "checks": [{"type": "x"}]} for k, i in enumerate(ids)])
    rows = [{"messages": [{"role": "system", "content": "sys"},
                          {"role": "user", "content": PR.INSTRUCTION + f"\n\nmaterial {k}\n\nQuestion: q {k}"}]} for k in range(n)]
    wr(root / P.ROWS, rows)
    wr(Path(root / P.ROWS).with_suffix(".ids.jsonl"), [{"id": i} for i in ids])
    (root / P.RULINGS).parent.mkdir(parents=True, exist_ok=True)
    (root / P.RULINGS).write_text("stub rulings\n")
    for b in S.SCORE_BUILDS:
        rel = f"work/m8/line_n/dpo_e2/mech/{b}.jsonl"
        wr(root / rel, [{"id": i, "answer": "GOOD text" if k in passes[b] else "weak text", "empty": False, "truncated": False,
                         "prompt_tokens": len(S.encode(TOK, rows[k]["messages"])), "gen_tokens": 2, "secs": 1.0}
                        for k, i in enumerate(ids)])
        rec = {"done": True, "facts": {"items": n, "truncated": 0, "empty": 0}, "outputs": {rel: ["file", sha(root / rel)]},
               "step": P.RECORDS[b]}
        (root / P.STEPS_DIR).mkdir(parents=True, exist_ok=True)
        (root / P.STEPS_DIR / f"{P.RECORDS[b]}.done").write_text(json.dumps(rec))
        if b == "bf16":
            (root / (rel + ".settings.json")).write_text(json.dumps({"model": "work/m8/fused/fake", "input_sha256": sha(root / P.ROWS)}))
    return ids, {"rulings": sha(root / P.RULINGS), "items": sha(root / P.ITEMS), "catalogue": "stubcat"}


def score_fn(item, text):
    ok = "GOOD" in text
    return {"id": item["id"], "all_pass": ok, "format_ok": ok, "checks_passed": int(ok), "checks_total": 1}


def id_fn(text, material, user):
    return text.count("BADID")


class Base(unittest.TestCase):
    def setUp(self):
        self._t = tempfile.TemporaryDirectory()
        self.tmp = Path(self._t.name)
        self.stubs = []
        self.lines = []

    def tearDown(self):
        for s in self.stubs:
            s.close()
        self._t.cleanup()

    def stub(self, **kw):
        s = Stub(**kw)
        self.stubs.append(s)
        return s

    def run_arm(self, stub, prep=None, out=None, bos_fix=False, **kw):
        prep = prep or make_prep()
        client = S.client_for(stub.kind, stub.url)
        props = client.props()
        settings = S.run_settings(prep, "gguf_test", stub.kind, stub.url, props)
        kw.setdefault("retry_wait_s", 0)
        code = S.run_arm(prep, client, out or self.tmp / "arm", settings, build="gguf_test", props=props, bos_fix=bos_fix,
                         w=self.lines.append, **kw)
        return code, prep, self.tmp / "arm" if out is None else Path(out)

    def rows(self, out):
        p = Path(out) / S.ANSWERS
        return [json.loads(l) for l in p.read_text().splitlines() if l.strip()] if p.exists() else []

    def record(self, out):
        return json.loads((Path(out) / S.RECORD).read_text())


# ---------------------------------------------------------------- tests

class LoopbackTests(Base):
    def test_only_loopback_urls(self):
        for ok in ("http://127.0.0.1:18090", "http://localhost:18090/", "http://[::1]:18090"):
            S.check_url(ok)
        for bad in ("http://remote.invalid:18090", "http://127.0.0.2:18090", "https://127.0.0.1:18090",
                    "http://user@127.0.0.1:18090", "http://127.0.0.1:18090/completion", "http://127.0.0.1.invalid:1",
                    "http://localhost.invalid:1", "ftp://127.0.0.1:21", "127.0.0.1:18090"):
            with self.assertRaises(S.Refused, msg=bad):
                S.check_url(bad)
        with self.assertRaises(S.Refused):
            S.LlamaClient("http://remote.invalid:18090")

    def test_run_refuses_before_anything_else(self):
        out = self.tmp / "arm"
        err = io.StringIO()
        with contextlib.redirect_stderr(err):
            code = S.main(["run", "--build", "gguf_test", "--url", "http://remote.invalid:18090", "--server", "llama",
                           "--canary-cleared", "SPARKCANARY-0123456789abcdef", "--expect-model", "Q8_0",
                           "--out-dir", str(out), "--canary-dir", str(self.tmp / "c"), "--allow-outside-repo"])
        self.assertEqual(code, S.EXIT_REFUSED)
        self.assertIn("loopback", err.getvalue())
        self.assertFalse(out.exists())

    def test_write_folders(self):
        with self.assertRaises(S.Refused):
            S.checked_dir(S.ROOT / "work" / "m8" / "elsewhere", "--out-dir")
        with self.assertRaises(S.Refused):
            S.checked_dir(self.tmp / "x", "--out-dir")
        self.assertEqual(S.checked_dir(self.tmp / "x", "--out-dir", True).name, "x")
        self.assertTrue(str(S.checked_dir(S.ROOT / S.OUT_ROOT / "gguf_q8_0", "--out-dir")).endswith("spark_check/gguf_q8_0"))


class CanaryTests(Base):
    def canary(self, stub, cdir=None):
        client = S.client_for(stub.kind, stub.url)
        return S.do_canary(client, TOK, TOK, TOK, cdir or self.tmp / "canary", stub.url, w=self.lines.append)

    def test_canary_prints_string_and_both_id_forms(self):
        st = self.stub()
        code, rec, path = self.canary(st)
        self.assertEqual(code, 0)
        c = rec["canary"]
        self.assertRegex(c, S.CANARY_RE)
        out = "\n".join(self.lines)
        self.assertIn(c, out)
        comma = next(l for l in self.lines if "comma form" in l).split(": ", 1)[1]
        space = next(l for l in self.lines if "space form" in l).split(": ", 1)[1]
        ids_c = [int(x) for x in comma.split(", ")]
        ids_s = [int(x) for x in space.split(" ")]
        self.assertEqual(ids_c, ids_s)
        self.assertGreaterEqual(len(ids_c), S.CANARY_MIN_IDS)
        self.assertEqual(TOK.decode(ids_c), c)                       # the printed ids decode back to the canary
        sent = st.prompts()[0]
        self.assertTrue(any(sent[i:i + len(ids_c)] == ids_c for i in range(len(sent))))   # consecutive prompt ids
        on_disk = json.loads(path.read_text())
        self.assertEqual((on_disk["ids_comma"], on_disk["ids_space"], on_disk["span_ids"]), (comma, space, ids_c))
        self.assertTrue(on_disk["ok"] and on_disk["taken_as_given"] and not on_disk["bos_fix"])
        self.assertEqual(on_disk["props"], {"server": "llama", "model": "stub-Q8_0.gguf", "n_ctx": 16384, "build": "b0-stub"})
        self.assertIn("model file stub-Q8_0.gguf, n_ctx 16384, build b0-stub", out)
        self.assertIn("prompt taken as given: yes", out)

    def test_canary_with_bos_fix(self):
        st = self.stub(add_bos=True)
        code, rec, _ = self.canary(st)
        self.assertEqual(code, 0)
        self.assertTrue(rec["bos_fix"] and not rec["taken_as_given"] and rec["taken_with_bos_fix"])
        full, fixed = st.prompts()
        self.assertEqual(fixed, full[1:])

    @unittest.skipUnless((S.ROOT / "work/m8/fused/dpo_e2/tokenizer.json").is_file(), "the BF16 model folder is not here")
    def test_canary_ids_decode_with_the_real_tokenizer(self):
        from transformers import AutoTokenizer
        tok = AutoTokenizer.from_pretrained(str(S.ROOT / "work/m8/fused/dpo_e2"))
        for _ in range(3):
            c = S.new_canary()
            ids = S.encode(tok, S.canary_messages(c))
            span = S.canary_span(tok, ids, c)
            self.assertGreaterEqual(len(span), S.CANARY_MIN_IDS)
            comma, space = S.id_forms(span)
            self.assertEqual(tok.decode([int(x) for x in comma.split(", ")]), c)
            self.assertEqual(tok.decode([int(x) for x in space.split(" ")]), c)

    def test_gate(self):
        st = self.stub()
        cdir = self.tmp / "canary"
        client = S.client_for("llama", st.url)
        with self.assertRaisesRegex(S.Refused, "no canary record"):
            S.canary_gate(cdir, "SPARKCANARY-0123456789abcdef", st.url, client.props())          # missing
        _, rec, _ = self.canary(st, cdir)
        props = client.props()
        S.canary_gate(cdir, rec["canary"], st.url, props)                                         # the cleared one
        with self.assertRaisesRegex(S.Refused, "not the string"):
            S.canary_gate(cdir, "SPARKCANARY-0123456789abcdef", st.url, props)                  # wrong string
        with self.assertRaisesRegex(S.Refused, "SPARKCANARY"):
            S.canary_gate(cdir, "anything", st.url, props)
        st.build = "b1-other"
        with self.assertRaisesRegex(S.Refused, "props differ.*build"):
            S.canary_gate(cdir, rec["canary"], st.url, client.props())                          # other server props
        st.build, st.model_path = "b0-stub", "/models/stub-Q4_K_M.gguf"
        with self.assertRaisesRegex(S.Refused, "props differ.*model"):
            S.canary_gate(cdir, rec["canary"], st.url, client.props())
        other = self.stub()
        with self.assertRaisesRegex(S.Refused, "another URL"):
            S.canary_gate(cdir, rec["canary"], other.url, S.client_for("llama", other.url).props())


class RunTests(Base):
    def test_full_run_and_stop_token_cut(self):
        st = self.stub(answer="<think>plan</think>GOOD answer")
        code, prep, out = self.run_arm(st)
        self.assertEqual(code, 0)
        rows = self.rows(out)
        self.assertEqual(len(rows), 6)
        for r, (rid, ids) in zip(rows, prep["items"]):
            self.assertEqual(r["id"], rid)
            self.assertEqual(r["answer"], "GOOD answer")             # cut at <turn|>, then strip_think
            self.assertEqual(r["gen_tokens"], len(TOK.encode("<think>plan</think>GOOD answer")))   # the stop id not counted
            self.assertEqual(r["prompt_tokens"], len(ids))
            self.assertEqual((r["truncated"], r["empty"], r["stop"], r["model"]), (False, False, "<turn|>", "stub-Q8_0.gguf"))
            self.assertTrue({"id", "answer", "prompt_tokens", "gen_tokens", "secs", "truncated"} <= set(r))
        done = json.loads((out / S.DONE).read_text())
        self.assertEqual((done["items"], done["answers_sha256"]), (6, sha(out / S.ANSWERS)))
        rec = self.record(out)
        self.assertEqual(rec["answers_sha256"], done["answers_sha256"])
        self.assertFalse(rec["bos_fix"]["used"])
        self.assertTrue(rec["sessions"][0]["start"] and rec["sessions"][0]["end"])
        item_lines = [l for l in self.lines if l.split(" ")[0].count("/") == 1 and "prompt_tokens" in l]
        self.assertEqual(len(item_lines), 6)
        self.assertTrue(item_lines[0].startswith("1/6 prompt_tokens "))
        for l in self.lines:
            self.assertNotIn(SECRET, l)
            self.assertNotIn("GOOD", l)

    def test_cut_at_other_eos_and_limit(self):
        st = self.stub(answer_ids=TOK.encode("abc") + [50] + TOK.encode("rest"))
        self.assertEqual(self.run_arm(st, out=self.tmp / "a1")[0], 0)
        r = self.rows(self.tmp / "a1")[0]
        self.assertEqual((r["answer"], r["gen_tokens"], r["stop"]), ("abc", 3, "eos 50"))
        st2 = self.stub(answer_ids=TOK.encode("x" * (S.MAX_TOKENS + 10)))
        self.assertEqual(self.run_arm(st2, out=self.tmp / "a2")[0], 0)
        r = self.rows(self.tmp / "a2")[0]
        self.assertEqual((r["gen_tokens"], r["truncated"], r["stop"]), (S.MAX_TOKENS, True, "limit"))
        self.assertEqual(json.loads(st2.requests[-1][3])["n_predict"], S.MAX_TOKENS)

    def test_bos_fix_detected_in_the_run(self):
        st = self.stub(add_bos=True)
        code, prep, out = self.run_arm(st)
        self.assertEqual(code, 0)
        sent = st.prompts()
        full = [ids for _, ids in prep["items"]]
        self.assertEqual(sent[0], full[0])                         # the first try: as rendered; the server added a BOS
        self.assertEqual(sent[1:], [ids[1:] for ids in full])      # then ids[1:] for every row (amendment 5)
        rec = self.record(out)
        self.assertTrue(rec["bos_fix"]["used"])
        self.assertEqual(rec["bos_fix"]["first_row_ordinal"], 1)
        self.assertTrue(rec["bos_fix"]["server_bos_token_is_tokenizers"])
        self.assertTrue(json.loads((out / S.DONE).read_text())["bos_fix_used"])
        self.assertEqual([r["prompt_tokens"] for r in self.rows(out)], [len(i) for i in full])
        self.assertIn("bos-fix", self.lines[1])

    def test_bos_fix_from_the_canary(self):
        st = self.stub(add_bos=True)
        code, prep, out = self.run_arm(st, bos_fix=True, canary_name="canary_x.json")
        self.assertEqual(code, 0)
        self.assertEqual(st.prompts(), [ids[1:] for _, ids in prep["items"]])
        rec = self.record(out)
        self.assertTrue(rec["bos_fix"]["used"])
        self.assertIn("canary_x.json", rec["bos_fix"]["source"])
        self.assertTrue(json.loads((out / S.DONE).read_text())["bos_fix_used"])
        st2 = self.stub(add_bos=True, bos_token="<s>")          # the canary's fix, but the server's BOS is not confirmed
        with self.assertRaisesRegex(S.Refused, "not confirmed"):
            self.run_arm(st2, bos_fix=True, out=self.tmp / "b2")
        self.assertEqual(st2.prompts(), [])
        st3 = self.stub()                                         # the fix on, but this server adds no BOS: stops
        self.assertEqual(self.run_arm(st3, bos_fix=True, out=self.tmp / "b3")[0], S.EXIT_STOP)
        self.assertEqual(self.rows(self.tmp / "b3"), [])

    def test_bos_fix_refused_when_the_servers_bos_is_not_confirmed(self):
        st = self.stub(add_bos=True, bos_token="<s>")
        code, _, out = self.run_arm(st)
        self.assertEqual(code, S.EXIT_STOP)
        self.assertEqual(self.rows(out), [])
        self.assertIn("not confirmed", self.record(out)["sessions"][-1]["stop"])

    def test_other_mismatches_stop(self):
        for off in (-3, 2):
            st = self.stub(eval_offset=off)
            out = self.tmp / f"m{off}"
            code, _, _ = self.run_arm(st, out=out)
            self.assertEqual(code, S.EXIT_STOP)
            self.assertEqual(self.rows(out), [])
            self.assertIn("not take the prompt as given", self.record(out)["sessions"][-1]["stop"])
            self.assertEqual(len(st.prompts()), 1)
            self.assertFalse((out / S.DONE).exists())
        st = self.stub(return_tokens=False)
        self.assertEqual(self.run_arm(st, out=self.tmp / "nt")[0], S.EXIT_STOP)

    def test_one_error_is_retried(self):
        st = self.stub(fail_at={2})
        code, prep, out = self.run_arm(st)
        self.assertEqual(code, 0)
        self.assertEqual(len(self.rows(out)), 6)
        self.assertEqual(st.prompts()[1], st.prompts()[2])         # the same row again
        self.assertTrue(any("status error" in l and "1 in a row" in l for l in self.lines))

    def test_two_errors_stop_then_resume(self):
        st = self.stub(fail_at={3, 4})
        code, prep, out = self.run_arm(st)
        self.assertEqual(code, S.EXIT_STOP)
        self.assertEqual(len(self.rows(out)), 2)
        self.assertEqual(self.record(out)["sessions"][-1]["stop"], "two consecutive errors")
        self.assertFalse((out / S.DONE).exists())
        with open(out / S.ANSWERS, "a") as f:
            f.write('{"id": "' + SECRET + '002", "answ')           # a partial last line (a stop in mid-write)
        before = len(st.prompts())
        st.fail_at = set()                                         # the same server (a resume keeps the URL and props)
        code, _, _ = self.run_arm(st, prep=prep)
        self.assertEqual(code, 0)
        self.assertEqual(st.prompts()[before:], [ids for _, ids in prep["items"][2:]])   # rows 3 to 6 only
        ids = [r["id"] for r in self.rows(out)]
        self.assertEqual(ids, [rid for rid, _ in prep["items"]])
        self.assertEqual(len(self.record(out)["sessions"]), 2)
        self.assertTrue((out / S.DONE).exists())
        self.assertTrue(any(l.startswith("3/6 ") for l in self.lines))

    def test_resume_with_other_settings_refused(self):
        st = self.stub(fail_at={1, 2})
        prep = make_prep()
        self.run_arm(st, prep=prep)
        st2 = self.stub(build="b9-other")
        with self.assertRaisesRegex(S.Refused, "other settings.*server_props"):
            self.run_arm(st2, prep=prep)

    def test_per_item_timeout(self):
        st = self.stub(delay_s=1.5)
        code, _, out = self.run_arm(st, item_timeout_s=0.3)
        self.assertEqual(code, S.EXIT_STOP)
        self.assertEqual(self.rows(out), [])
        self.assertIn("per-item timeout", self.record(out)["sessions"][-1]["stop"])

    def test_projection_stop_at_half(self):
        fc = FakeClock()
        st = self.stub(tick=fc.adder(0.3))
        code, _, out = self.run_arm(st, prep=make_prep(10), clock=fc.time, hard_stop_h=2.0)
        self.assertEqual(code, S.EXIT_CLOCK)
        self.assertEqual(len(self.rows(out)), 5)
        self.assertIn("5/10 done: elapsed 1.50 h, projected total 3.00 h (hard stop 2 h)", self.lines)
        self.assertIn("projection", self.record(out)["sessions"][-1]["stop"])

    def test_projection_under_the_stop_goes_on(self):
        fc = FakeClock()
        st = self.stub(tick=fc.adder(0.1))
        code, _, out = self.run_arm(st, prep=make_prep(10), clock=fc.time, hard_stop_h=2.0)
        self.assertEqual(code, 0)
        self.assertEqual(len(self.rows(out)), 10)

    def test_hard_stop(self):
        fc = FakeClock()
        st = self.stub(tick=fc.adder(1.0))
        code, _, out = self.run_arm(st, prep=make_prep(10), clock=fc.time, hard_stop_h=2.0)
        self.assertEqual(code, S.EXIT_CLOCK)
        self.assertEqual(len(self.rows(out)), 2)
        self.assertIn("hard stop", self.record(out)["sessions"][-1]["stop"])

    def test_hard_stop_is_per_arm_over_resumed_sessions(self):
        fc = FakeClock()
        st = self.stub(tick=fc.adder(0.5))
        prep = make_prep(10)
        code, _, out = self.run_arm(st, prep=prep, clock=fc.time, hard_stop_h=2.0)
        self.assertEqual((code, len(self.rows(out))), (S.EXIT_CLOCK, 4))
        n = len(st.prompts())
        code, _, _ = self.run_arm(st, prep=prep, clock=fc.time, hard_stop_h=2.0)     # the resume: 2 h of the arm are spent
        self.assertEqual((code, len(st.prompts())), (S.EXIT_CLOCK, n))
        self.assertEqual(len(self.rows(out)), 4)

    def test_bos_fix_recorded_when_its_resend_was_retried(self):
        st = self.stub(add_bos=True, fail_at={2})               # the resend of row 1 fails once, its retry succeeds
        code, prep, out = self.run_arm(st)
        self.assertEqual(code, 0)
        rec = self.record(out)
        self.assertTrue(rec["bos_fix"]["used"])
        self.assertEqual(rec["bos_fix"]["first_row_ordinal"], 1)
        self.assertEqual(st.prompts()[2:], [ids[1:] for _, ids in prep["items"]])

    def test_no_id_in_any_request(self):
        for kind, fields in (("llama", set(S.GREEDY_LLAMA) | {"prompt", "n_predict"}),
                             ("vllm", set(S.VLLM_SAMPLING) | {"prompt", "max_tokens"})):
            st = self.stub(kind=kind)
            S.do_canary(S.client_for(kind, st.url), TOK, TOK, TOK, self.tmp / f"c-{kind}", st.url, w=self.lines.append)
            code, prep, out = self.run_arm(st, out=self.tmp / kind)
            self.assertEqual(code, 0)
            posts = [r for r in st.requests if r[0] == "POST"]
            self.assertEqual(len(posts), 7)
            for method, path, headers, raw in st.requests:
                blob = path + json.dumps(headers) + raw.decode("utf-8")
                for bad in (SECRET, "mech_rows", "answers", "gguf_test", "spark_check", ".jsonl"):
                    self.assertNotIn(bad, blob)
                self.assertTrue(set(headers) <= {"Host", "User-Agent", "Accept-Encoding", "Content-Type", "Content-Length",
                                                 "Connection"}, headers)
            for _, _, _, raw in posts:
                body = json.loads(raw)
                self.assertEqual(set(body), fields)
                self.assertTrue(all(isinstance(t, int) for t in body["prompt"]))

    def test_vllm_path(self):
        st = self.stub(kind="vllm", model_path="/models/stub-nvfp4")
        code, prep, out = self.run_arm(st)
        self.assertEqual(code, 0)
        self.assertEqual(st.prompts(), [ids for _, ids in prep["items"]])
        self.assertEqual(self.rows(out)[0]["answer"], "GOOD answer")
        self.assertEqual(self.record(out)["settings"]["server_props"]["model"], "stub-nvfp4")
        for kw in ({"eval_offset": 1}, {"echo": [1, 2, 3]}):
            st = self.stub(kind="vllm", **kw)
            out = self.tmp / ("v" + str(len(self.stubs)))
            self.assertEqual(self.run_arm(st, out=out)[0], S.EXIT_STOP)
            self.assertEqual(self.rows(out), [])


class TreeTests(Base):
    """prepare and score on a synthetic tree (require_m0 off, pins of the tree), with fake tokenizers and stub scorers."""

    def test_prepare_counts(self):
        _, pins = make_tree(self.tmp, {b: set() for b in S.SCORE_BUILDS})
        prep = S.prepare(self.tmp, model_dir=self.tmp / "m", base_dir=self.tmp / "b", pins=pins, require_m0=False,
                         tokenizers=(TOK, TOK, TOK))
        c = prep["counts"]
        self.assertTrue(S.counts_ok(c))
        self.assertEqual(c["n_ctx_needed"], c["max"] + 2048)
        rel = "work/m8/line_n/dpo_e2/mech/bf16.jsonl"        # one BF16 count off by one -> not ok
        rows = [json.loads(l) for l in (self.tmp / rel).read_text().splitlines()]
        rows[7]["prompt_tokens"] += 1
        wr(self.tmp / rel, rows)
        rec = json.loads((self.tmp / P.STEPS_DIR / "N1bf16.done").read_text())
        rec["outputs"][rel][1] = sha(self.tmp / rel)
        (self.tmp / P.STEPS_DIR / "N1bf16.done").write_text(json.dumps(rec))
        prep = S.prepare(self.tmp, model_dir=self.tmp / "m", base_dir=self.tmp / "b", pins=pins, require_m0=False,
                         tokenizers=(TOK, TOK, TOK))
        self.assertEqual(prep["counts"]["matches"], 99)
        self.assertFalse(S.counts_ok(prep["counts"]))
        pins["items"] = "0" * 64
        with self.assertRaisesRegex(S.Refused, "load_inputs"):
            S.prepare(self.tmp, model_dir=self.tmp / "m", base_dir=self.tmp / "b", pins=pins, require_m0=False,
                      tokenizers=(TOK, TOK, TOK))

    def arm(self, ids, good):
        run = self.tmp / "spark" / "gguf_test"
        wr(run / S.ANSWERS, [{"id": i, "answer": "GOOD x" if k in good else "weak", "prompt_tokens": 1, "gen_tokens": 2,
                              "secs": 1.0, "truncated": False, "empty": False} for k, i in enumerate(ids)])
        a = sha(run / S.ANSWERS)
        (run / S.RECORD).write_text(json.dumps({"build": "gguf_test", "answers_sha256": a,
                                                "settings": {"input_sha256": {P.ROWS: sha(self.tmp / P.ROWS)}}}))
        (run / S.DONE).write_text(json.dumps({"answers_sha256": a}))
        return run

    def test_score_refuses_the_httpx_placeholder(self):
        with unittest.mock.patch.dict(sys.modules, {"httpx": S._AbsentModule("httpx")}):
            with self.assertRaisesRegex(S.Refused, r"\.venv/bin/python"):
                S.score("gguf_test", self.tmp / "run", self.tmp / "score", root=self.tmp)
        self.assertFalse((self.tmp / "score").exists())

    @unittest.skipUnless(SCORE_HERE, "score runs under .venv/bin/python")
    def test_score(self):
        passes = {b: set(range(80)) for b in S.SCORE_BUILDS}
        ids, pins = make_tree(self.tmp, passes)
        run = self.arm(ids, set(range(60)))                  # the bf16 80 minus 20
        out = self.tmp / "score"
        summ = S.score("gguf_test", run, out, root=self.tmp, scorers=(score_fn, id_fn, "stubcat"), pins=pins,
                       require_m0=False, w=self.lines.append)
        self.assertEqual(summ["builds"]["gguf_test"]["all_pass"], 60)
        p = summ["p24"]
        self.assertEqual((p["mean"], p["worse"], p["better"]), (-0.2, 20, 0))
        self.assertFalse(p["meets_bound"])
        self.assertEqual(p["verdict"], "below P-24's bound")
        self.assertEqual(sorted(summ["descriptive"]), ["gguf_test_minus_dwq4", "gguf_test_minus_ptq4", "gguf_test_minus_ptq8"])
        self.assertTrue((out / "p24_rows.jsonl").exists())
        for l in self.lines:
            self.assertNotIn(SECRET, l)
        with self.assertRaisesRegex(S.Refused, "not overwriting"):
            S.score("gguf_test", run, out, root=self.tmp, scorers=(score_fn, id_fn, "stubcat"), pins=pins, require_m0=False,
                    w=self.lines.append)
        self.assertEqual(P.BUILDS, ("bf16", "ptq8", "ptq4", "ptq2", "qat2", "dwq4", "dwq2"))   # m8_p24's list put back

    @unittest.skipUnless(SCORE_HERE, "score runs under .venv/bin/python")
    def test_score_same_as_bf16_meets_the_bound_and_checks_the_sha(self):
        passes = {b: set(range(70)) for b in S.SCORE_BUILDS}
        ids, pins = make_tree(self.tmp, passes)
        run = self.arm(ids, set(range(70)))
        summ = S.score("gguf_test", run, self.tmp / "s1", root=self.tmp, scorers=(score_fn, id_fn, "stubcat"), pins=pins,
                       require_m0=False, w=self.lines.append)
        self.assertTrue(summ["p24"]["meets_bound"])
        with open(run / S.ANSWERS, "a") as f:
            f.write("\n")
        with self.assertRaisesRegex(S.Refused, "sha256"):
            S.score("gguf_test", run, self.tmp / "s2", root=self.tmp, scorers=(score_fn, id_fn, "stubcat"), pins=pins,
                    require_m0=False, w=self.lines.append)


if __name__ == "__main__":
    unittest.main()
