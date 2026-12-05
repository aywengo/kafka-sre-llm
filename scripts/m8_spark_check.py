#!/usr/bin/env python
"""M8 (W168, SC-1): the Studio-side runner of the Spark build check (runs/m8/spark_check/RULES.md, RUNNER_BRIEF.md).
Interpreters: render-check, canary and run with work/m8/venv/bin/python (the venv scripts/m8_gen.py uses: its transformers
and mlx_lm tokenizer); score with .venv/bin/python (the interpreter scripts/m8_p24.py runs under, with the real httpx). CPU only:
a tokenizer is loaded, never a model, and the only server it talks to is a loopback URL (an ssh tunnel to the Spark's
llama-server or vLLM, opened by the Architect).

  m8_spark_check.py render-check
  m8_spark_check.py canary --url URL --server llama|vllm [--canary-dir DIR]
  m8_spark_check.py run    --build NAME --url URL --server llama|vllm --canary-cleared STRING --expect-model SUBSTR
                           [--out-dir work/m8/spark_check/<NAME>/] [--hard-stop-h 2] [--item-timeout-s 900]
  m8_spark_check.py score  --build NAME [--run-dir work/m8/spark_check/<NAME>/] [--score-dir work/m8/spark_check/score/<NAME>/]

render-check: the 100 M8_mech100_owner rows (work/m8/line_n/rows/mech_rows.jsonl) checked by m8_p24.load_inputs (the rows
  against M0 and rows.json, the items against the pin, the BF16 answers against N1bf16), then rendered and tokenised exactly
  as `m8_gen.py answer` does (m8_gen.render with its stub, tok.encode(..., add_special_tokens=False), the tokenizer of the
  BF16 model folder N1bf16 used, loaded as mlx_lm.load loads it, m8_gen.check_template against the base tokenizer and
  m8_gen.check_stop_token). Per row: len(ids) equals the BF16 answer's prompt_tokens, and the ids start with exactly one BOS.
  Prints counts only. Writes nothing.
canary: one request through the run's request path, with a public prompt holding a fresh SPARKCANARY-<16 hex>. Prints the
  string, the ids that encode it (>= 8 consecutive prompt ids, as "a, b, c" and as "a b c"), the server's model file
  (basename), n_ctx and build, and whether the prompt was taken as given (and whether M9-0's BOS fix was needed). Writes a
  canary record under work/m8/spark_check/canary/. The Architect greps the Spark for the string and both id forms before any
  M8_mech100_owner row is sent.
run: the 100 rows one request at a time, token ids and sampling fields only (greedy, every sampler neutral, max tokens RE's
  answer.max_tokens, seed 0, no prompt cache, token ids returned); no item id, file name or other metadata in any request.
  llama-server: POST /completion, the prompt must be taken as given (tokens_evaluated = len(ids)); M9-0's pre-authorised BOS
  fix (runs/m9/spark/m9_0_qualification_brief.md, amendment 5) is applied and recorded when the server prepends a BOS; any
  other mismatch stops the run. vLLM: POST /v1/completions with the ids as the prompt (checked against a stub only so far).
  The returned ids are decoded on the Studio with the same tokenizer, cut at the first stop id (the tokenizer's eos ids,
  which hold <turn|>; m8_gen's batch_generate stops at the same set; the stop id is not counted), then m8_gen.strip_think.
  Rows {id, answer, prompt_tokens, gen_tokens, secs, truncated, empty, model, stop} go to <out-dir>/answers.jsonl; the run
  record (settings, input sha256 values, server props with basenames only, sessions with start and end times, the BOS fix)
  to <out-dir>/run_record.json; <out-dir>/answers.jsonl.done holds the totals. Stops: the per-item timeout, two consecutive
  errors (an error is retried once on the same row), the hard stop (no row starts after --hard-stop-h hours of the arm,
  earlier sessions included; RULES.md R7: 2 h), and at 50 of 100 the projected total of the arm against --hard-stop-h. Resumable: ids already in answers.jsonl are skipped and a
  partial last line is ignored. One line per row: ordinal, prompt tokens, generated tokens, seconds, status; never an id or
  any text.
score: P-24 for the arm against line N's BF16 answers, wrapping scripts/m8_p24.py as scripts/m8_p27_read.py does (m8_p24
  unchanged; its build list is set for the call and put back): the arm's answers checked against its run record's sha256,
  H-34 conversion, score_item per item, all_pass; d = arm - bf16, P-04's paired bootstrap (m8_blind.bootstrap_p5, 10,000
  resamples, seed 0), p5 beside -0.05 (RULES.md R3: "meets P-24's bound" when p5 > -0.05, else "below P-24's bound").
  Descriptive, no bar: d against line N's ptq8, ptq4 and dwq4. Beside: all-pass k/100 with Wilson 95 %, per kind, format
  failures, answers with a nonexistent identifier, truncated, empty, errored, missing. Writes work/m8/spark_check/score/<NAME>/
  (refuses to overwrite). Totals only.

Writes only under work/m8/spark_check/; a folder outside the repository (dry runs, tests) needs --allow-outside-repo.
Exit: 0 done, 2 refused (nothing sent for the rows), 3 stopped by a check (prompt not taken as given, timeout, two errors),
5 stopped by the clock (hard stop or the 50 % projection), 1 incomplete for another reason.
"""
import argparse
import contextlib
import hashlib
import http.client
import json
import os
import re
import secrets
import statistics
import sys
import threading
import time
import types
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
for _p in (str(ROOT), str(ROOT / "scripts")):
    if _p not in sys.path:
        sys.path.insert(0, _p)
import m8_gen as G  # noqa: E402  (stdlib at import)

OUT_ROOT = "work/m8/spark_check"
LOOPBACK = ("127.0.0.1", "localhost", "::1")
SERVERS = ("llama", "vllm")
REF = "bf16"
COMPARATORS = ("ptq8", "ptq4", "dwq4")
SCORE_BUILDS = (REF,) + COMPARATORS
BOUND = -0.05
N_ROWS = 100
MAX_TOKENS = G.re_settings()["answer"]["max_tokens"]          # RE's answer.max_tokens (kafka_sre_rag/frozen.json)
CTX_MARGIN = 2048                                              # the n_ctx needed: the longest prompt + 2048
HARD_STOP_H = 2.0                                              # RULES.md R7: per arm
ITEM_TIMEOUT_S = 900.0
RETRY_WAIT_S = 10.0
CANARY_PREFIX = "SPARKCANARY-"
CANARY_RE = re.compile(r"^SPARKCANARY-[0-9a-f]{16}$")
CANARY_MIN_IDS = 8
CANARY_SYSTEM = "You are a connectivity check for a documentation assistant."
CANARY_USER = "Reply with the marker on the next line, exactly as written, and nothing else.\n{canary}\n"
# M9-0's gguf_run.py GREEDY (runs/m9/spark/m9_0_qualification_brief.md, Appendix A): every sampler neutral
GREEDY_LLAMA = {"temperature": 0.0, "top_k": 1, "top_p": 1.0, "min_p": 0.0, "typical_p": 1.0, "repeat_penalty": 1.0,
                "presence_penalty": 0.0, "frequency_penalty": 0.0, "dry_multiplier": 0.0, "xtc_probability": 0.0,
                "seed": 0, "cache_prompt": False, "return_tokens": True, "stream": False}
# vLLM's OpenAI completions: greedy with every sampler neutral sent explicitly (vLLM otherwise applies the model's
# generation_config defaults); no "model" field (the server's only model is used); prefix caching is a server flag.
VLLM_SAMPLING = {"temperature": 0.0, "top_p": 1.0, "top_k": -1, "min_p": 0.0, "repetition_penalty": 1.0,
                 "presence_penalty": 0.0, "frequency_penalty": 0.0, "seed": 0, "n": 1, "stream": False,
                 "return_token_ids": True, "skip_special_tokens": False}
ANSWERS, RECORD, DONE = "answers.jsonl", "run_record.json", "answers.jsonl.done"
PROPS_KEYS = ("server", "model", "n_ctx", "build")              # what the canary gate compares
BOS_RULE = "M9-0 amendment 5 (runs/m9/spark/m9_0_qualification_brief.md): the server prepended a BOS, so prompt_ids[1:] is sent"
EXIT_OK, EXIT_INCOMPLETE, EXIT_REFUSED, EXIT_STOP, EXIT_CLOCK = 0, 1, 2, 3, 5


class Refused(Exception):
    """A gate or an input check failed before any M8_mech100_owner row was sent."""


class Stop(Exception):
    """The run stops: the prompt was not taken as given, or the server's reply cannot be used."""


class ItemTimeout(Stop):
    pass


class RequestError(Exception):
    """A request failed (connection, HTTP status, no JSON). Two in a row stop the run."""


# ---------------------------------------------------------------- small helpers

def say(line):
    print(line, flush=True)


def now():
    return datetime.now(timezone.utc).astimezone().isoformat(timespec="seconds")


def sha256_file(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def basename(p):
    return os.path.basename(str(p).rstrip("/")) if p else None


def write_json(path, obj):
    path = Path(path)
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(json.dumps(obj, indent=1, sort_keys=True) + "\n", encoding="utf-8")
    os.replace(tmp, path)


def inside(path, folder):
    path, folder = os.path.realpath(path), os.path.realpath(folder)
    return path == folder or path.startswith(folder.rstrip(os.sep) + os.sep)


def checked_dir(path, what, allow_outside=False):
    """A folder this tool may write: under work/m8/spark_check/; outside the repository only with --allow-outside-repo."""
    p = Path(os.path.realpath(os.path.expanduser(str(path))))
    if inside(p, ROOT / OUT_ROOT):
        return p
    if inside(p, ROOT):
        raise Refused(f"{what} {G.portable(p)} is inside the repository but not under {OUT_ROOT}/: nothing is written there")
    if not allow_outside:
        raise Refused(f"{what} ({p.name}) is outside the repository: pass --allow-outside-repo (dry runs and tests only)")
    return p


def check_url(url):
    """-> the base URL. Only http to 127.0.0.1, localhost or ::1, with no user, path, query or fragment."""
    try:
        u = urllib.parse.urlsplit(str(url))
        host, _ = u.hostname, u.port
    except ValueError as e:
        raise Refused(f"--url is not a URL ({e})")
    if u.scheme != "http":
        raise Refused("--url: http to a loopback address only")
    if host not in LOOPBACK:
        raise Refused(f"--url: the host must be one of {', '.join(LOOPBACK)}; a tunnel ends on the Studio's loopback")
    if u.username or u.password or u.path not in ("", "/") or u.query or u.fragment:
        raise Refused("--url: a base URL only (scheme, loopback host and port)")
    return f"http://{u.netloc}"


class _AbsentModule(types.ModuleType):
    def __getattr__(self, name):
        raise AttributeError(f"{self.__name__} is not installed in this venv; m8_spark_check makes no {self.__name__} call")


def p24(placeholder=False):
    """scripts/m8_p24.py, unchanged. Its import chain (m8_blind -> ... -> generate_qa) imports httpx at module level; the m8
    venv has no httpx (m8_gen's docstring notes it). placeholder=True (render-check, canary and run only, which use nothing of
    m8_p24 but load_inputs): when httpx cannot be imported, an absent-module placeholder stands in, and any use of it raises.
    score never installs it and refuses when it is loaded (the conductor's ruling: score runs under .venv/bin/python)."""
    if placeholder and "m8_p24" not in sys.modules:
        try:
            import httpx  # noqa: F401
        except ModuleNotFoundError:
            sys.modules["httpx"] = _AbsentModule("httpx")
    import m8_p24
    return m8_p24


def placeholder_loaded():
    return isinstance(sys.modules.get("httpx"), _AbsentModule)


@contextlib.contextmanager
def p24_builds(builds):
    """m8_p24's build list for one call (as m8_p27_read's profile sets it); put back afterwards, also on an error."""
    M24 = p24()
    old = M24.BUILDS
    M24.BUILDS = tuple(builds)
    try:
        yield M24
    finally:
        M24.BUILDS = old


# ---------------------------------------------------------------- tokenizer and rows

def bf16_model_dir(root=ROOT):
    """The model folder line N's N1bf16 step used: the `model` of its answer file's .settings.json (m8_gen wrote it)."""
    M24 = p24(placeholder=True)
    rec = json.loads((Path(root) / M24.STEPS_DIR / f"{M24.RECORDS[REF]}.done").read_text(encoding="utf-8"))
    (rel, _), = (rec.get("outputs") or {}).items()
    st = json.loads((Path(root) / (rel + ".settings.json")).read_text(encoding="utf-8"))
    return Path(root) / st["model"], st


def load_tokenizers(model_dir, base_dir):
    """-> (tok, model_hf, base_hf). tok as mlx_lm.load builds it for m8_gen (mlx_lm.utils.load_tokenizer with the eos ids of
    load_config; no weights are read); model_hf and base_hf as m8_gen's template check loads them."""
    from mlx_lm.utils import load_config, load_tokenizer
    from transformers import AutoTokenizer
    tok = load_tokenizer(Path(model_dir), None, eos_token_ids=load_config(Path(model_dir)).get("eos_token_id"))
    return tok, AutoTokenizer.from_pretrained(str(model_dir)), AutoTokenizer.from_pretrained(str(base_dir))


def tokenizer_shas(model_dir):
    out = {}
    for name in ("tokenizer.json", "tokenizer_config.json", "chat_template.jinja", "config.json", "generation_config.json"):
        p = Path(model_dir) / name
        if p.is_file():
            out[f"{G.portable(model_dir)}/{name}"] = sha256_file(p)
    return out


def encode(tok, messages):
    """m8_gen answer's prompt ids: tok.encode(render(tok, m), add_special_tokens=False)."""
    return tok.encode(G.render(tok, messages), add_special_tokens=False)


def one_bos(ids, bos_id):
    return len(ids) > 1 and ids[0] == bos_id and ids[1] != bos_id


def prepare(root=ROOT, model_dir=None, base_dir=None, pins=None, require_m0=True, tokenizers=None):
    """The rows checked and tokenised. -> dict with items [(id, ids)], tok, counts, shas, names."""
    root = Path(root)
    M24 = p24(placeholder=True)
    try:
        with p24_builds((REF,)):
            inp = M24.load_inputs(root, pins, require_m0)
    except M24.InputError as e:
        raise Refused(f"input check (m8_p24.load_inputs): {e}")
    rows_sha = inp["shas"][M24.ROWS]
    bf = inp["builds"][REF]
    st_path = Path(bf["path"] + ".settings.json")
    if not st_path.is_file():
        raise Refused(f"the BF16 answers have no {st_path.name}")
    st = json.loads(st_path.read_text(encoding="utf-8"))
    if st.get("input_sha256") != rows_sha:
        raise Refused("the BF16 answers' settings name other prompt rows (input_sha256 differs)")
    model_dir = Path(model_dir) if model_dir else root / st["model"]
    if base_dir is None:
        base_dir = G.default_base_tokenizer()
        if base_dir is None:
            raise Refused("the base snapshot of m8_gen's template check is not in the local cache: pass --base-tokenizer")
    try:
        items = G.load_items("answer", inp["rows"])
        tok, model_hf, base_hf = tokenizers or load_tokenizers(model_dir, base_dir)
        G.check_template(model_hf, base_hf, items)
        G.check_stop_token(tok)
    except G.GenRefused as e:
        raise Refused(str(e))
    enc = [(rid, encode(tok, m)) for rid, m in items]
    bf_rows = {str(r["id"]): r for r in G.read_jsonl(bf["path"])}
    lens = [len(ids) for _, ids in enc]
    counts = {"rows": len(enc), "matches": sum(1 for rid, ids in enc if rid in bf_rows and bf_rows[rid].get("prompt_tokens") == len(ids)),
              "one_bos": sum(1 for _, ids in enc if one_bos(ids, tok.bos_token_id)),
              "min": min(lens) if lens else 0, "mean": round(statistics.mean(lens), 1) if lens else 0, "max": max(lens) if lens else 0}
    counts["n_ctx_needed"] = counts["max"] + CTX_MARGIN
    shas = dict(inp["shas"])
    shas.update(tokenizer_shas(model_dir))
    return {"items": enc, "tok": tok, "counts": counts, "shas": shas, "rows_rel": M24.ROWS,
            "model": G.portable(model_dir), "base": Path(base_dir).name, "bos_id": tok.bos_token_id,
            "bos_token": tok.bos_token, "eos_ids": sorted(set(tok.eos_token_ids)), "model_hf": model_hf, "base_hf": base_hf}


def counts_ok(c):
    return c["rows"] == N_ROWS and c["matches"] == N_ROWS and c["one_bos"] == N_ROWS


def print_counts(c, w=say):
    w(f"render-check: rows {c['rows']}, prompt-token counts equal to the BF16 file's {c['matches']} of {c['rows']}, "
      f"one BOS {c['one_bos']} of {c['rows']}")
    w(f"prompt tokens: min {c['min']}, mean {c['mean']}, max {c['max']}; n_ctx needed {c['n_ctx_needed']} (max + {CTX_MARGIN})")


# ---------------------------------------------------------------- servers

class Client:
    kind = None

    def __init__(self, base_url, timeout_s=30.0):
        self.base = check_url(base_url)
        self.timeout = timeout_s
        self._open = urllib.request.build_opener(urllib.request.ProxyHandler({})).open    # never a proxy

    def _call(self, method, path, body=None, timeout=None):
        data = None if body is None else json.dumps(body).encode("utf-8")
        headers = {"Content-Type": "application/json"} if data is not None else {}
        req = urllib.request.Request(self.base + path, data=data, headers=headers, method=method)
        try:
            with self._open(req, timeout=timeout or self.timeout) as r:
                raw = r.read()
        except urllib.error.HTTPError as e:
            e.close()
            raise RequestError(f"HTTP {e.code} on {path}") from None
        except (urllib.error.URLError, OSError, http.client.HTTPException) as e:
            raise RequestError(f"{type(getattr(e, 'reason', e)).__name__} on {path}") from None
        try:
            return json.loads(raw) if raw.strip() else {}
        except (json.JSONDecodeError, UnicodeDecodeError):
            raise RequestError(f"no JSON from {path}") from None


class LlamaClient(Client):
    kind = "llama"

    def health(self):
        self._call("GET", "/health")

    def props(self):
        d = self._call("GET", "/props")
        dgs = d.get("default_generation_settings") or {}
        model = d.get("model_path")
        if not model:
            data = (self._call("GET", "/v1/models").get("data") or [{}])
            model = data[0].get("id")
        return {"server": self.kind, "model": basename(model), "n_ctx": d.get("n_ctx") or dgs.get("n_ctx"),
                "build": d.get("build_info"), "bos_token": d.get("bos_token")}

    def complete(self, ids, max_tokens, timeout):
        d = self._call("POST", "/completion", dict(GREEDY_LLAMA, prompt=list(ids), n_predict=max_tokens), timeout)
        if not isinstance(d.get("tokens"), list):
            raise Stop("this llama-server does not return token ids (return_tokens)")
        return {"tokens": d["tokens"], "evaluated": d.get("tokens_evaluated"), "truncated": bool(d.get("truncated")),
                "stop": d.get("stop_type")}


class VllmClient(Client):
    kind = "vllm"

    def health(self):
        self._call("GET", "/health")

    def props(self):
        data = self._call("GET", "/v1/models").get("data") or []
        if len(data) != 1:
            raise Refused(f"the vLLM server serves {len(data)} models, not 1")
        v = self._call("GET", "/version")
        return {"server": self.kind, "model": basename(data[0].get("root") or data[0].get("id")),
                "n_ctx": data[0].get("max_model_len"), "build": v.get("version"), "bos_token": None}

    def complete(self, ids, max_tokens, timeout):
        d = self._call("POST", "/v1/completions", dict(VLLM_SAMPLING, prompt=list(ids), max_tokens=max_tokens), timeout)
        ch = (d.get("choices") or [{}])[0]
        if not isinstance(ch.get("token_ids"), list):
            raise Stop("this vLLM server does not return token ids (return_token_ids)")
        echo = ch.get("prompt_token_ids", d.get("prompt_token_ids"))
        return {"tokens": ch["token_ids"], "evaluated": (d.get("usage") or {}).get("prompt_tokens"), "truncated": False,
                "stop": ch.get("finish_reason"), "echo_ok": None if echo is None else list(echo) == list(ids)}


def client_for(kind, url, timeout_s=30.0):
    if kind not in SERVERS:
        raise Refused(f"--server: one of {', '.join(SERVERS)}")
    return (LlamaClient if kind == "llama" else VllmClient)(url, timeout_s)


def props_key(props):
    return {k: props.get(k) for k in PROPS_KEYS}


def server_props(client):
    try:
        client.health()
        return client.props()
    except RequestError as e:
        raise Refused(f"the server is not ready ({e})")


def with_deadline(fn, seconds):
    """fn() in a daemon thread; ItemTimeout when it has not returned within `seconds`."""
    box = {}

    def target():
        try:
            box["ok"] = fn()
        except BaseException as e:      # noqa: BLE001  (re-raised in the caller's thread)
            box["err"] = e
    t = threading.Thread(target=target, daemon=True)
    t.start()
    t.join(seconds)
    if t.is_alive():
        raise ItemTimeout(f"per-item timeout: no reply within {seconds:g} s")
    if "err" in box:
        raise box["err"]
    return box["ok"]


def taken(r, n):
    return r.get("evaluated") == n and not r.get("truncated") and r.get("echo_ok") is not False


def ask(client, ids, max_tokens, state, timeout_s):
    """One row's request for its golden prompt ids. state: {bos_fix, bos_id, server_bos_ok}. M9-0 amendment 5: when a
    llama-server prepends a BOS to ids that start with one (tokens_evaluated = len(ids) + 1), ids[1:] is sent and the evaluated
    count must then be len(ids), with the server's BOS token the tokenizer's. Any other mismatch stops. -> (reply, fixed now)."""
    def once(send):
        return with_deadline(lambda: client.complete(send, max_tokens, timeout_s + 5), timeout_s)
    r = once(ids[1:] if state["bos_fix"] else ids)
    if taken(r, len(ids)):
        return r, False
    if (not state["bos_fix"] and client.kind == "llama" and r.get("evaluated") == len(ids) + 1 and not r.get("truncated")
            and one_bos(ids, state["bos_id"])):
        if not state["server_bos_ok"]:
            raise Stop("the server prepends a token and its BOS is not confirmed as the tokenizer's (/props bos_token): "
                       "M9-0's BOS fix cannot be checked")
        state["bos_fix"] = True
        r = once(ids[1:])
        if taken(r, len(ids)):
            return r, True
    raise Stop(f"the server did not take the prompt as given (evaluated {r.get('evaluated')} of {len(ids)}, truncated "
               f"{bool(r.get('truncated'))}, ids echoed {r.get('echo_ok')}, BOS fix {state['bos_fix']})")


def decode(tok, tokens, eos_ids, turn_id, max_tokens):
    """The returned ids cut at the first stop id (not counted), decoded, then m8_gen.strip_think. -> (answer, gen, stop)."""
    cut = next((i for i, t in enumerate(tokens) if t in eos_ids), None)
    gen = list(tokens if cut is None else tokens[:cut])
    if cut is not None:
        stop = "<turn|>" if tokens[cut] == turn_id else f"eos {tokens[cut]}"
    else:
        stop = "limit" if len(gen) >= max_tokens else "server"
    return G.strip_think(tok.decode(gen)), len(gen), stop


# ---------------------------------------------------------------- canary

def new_canary():
    return CANARY_PREFIX + secrets.token_hex(8)


def canary_messages(canary):
    return [{"role": "system", "content": CANARY_SYSTEM}, {"role": "user", "content": CANARY_USER.format(canary=canary)}]


def canary_span(tok, ids, canary):
    """The shortest run of consecutive prompt ids whose decoding holds the canary string."""
    end = next((j for j in range(1, len(ids) + 1) if canary in tok.decode(ids[:j])), None)
    if end is None:
        raise Refused("the rendered canary prompt does not decode to a text holding the canary")
    start = max(i for i in range(end) if canary in tok.decode(ids[i:end]))
    return list(ids[start:end])


def id_forms(span):
    return ", ".join(str(i) for i in span), " ".join(str(i) for i in span)


def do_canary(client, tok, model_hf, base_hf, canary_dir, url, item_timeout_s=ITEM_TIMEOUT_S, canary=None, w=say):
    """One request through the run's path with a public prompt holding a fresh canary; writes the canary record."""
    canary = canary or new_canary()
    msgs = canary_messages(canary)
    try:
        G.check_template(model_hf, base_hf, [("canary", msgs)])
    except G.GenRefused as e:
        raise Refused(str(e))
    ids = encode(tok, msgs)
    if not one_bos(ids, tok.bos_token_id):
        raise Refused("the rendered canary prompt does not start with exactly one BOS")
    span = canary_span(tok, ids, canary)
    if len(span) < CANARY_MIN_IDS:
        raise Refused(f"the canary is encoded by {len(span)} ids, fewer than {CANARY_MIN_IDS}")
    props = server_props(client)
    state = {"bos_fix": False, "bos_id": tok.bos_token_id, "server_bos_ok": props.get("bos_token") == tok.bos_token}
    comma, space = id_forms(span)
    rec = {"tool": "scripts/m8_spark_check.py canary (SC-1, W168)", "time": now(), "canary": canary, "span_ids": span,
           "ids_comma": comma, "ids_space": space, "url": check_url(url), "props": props_key(props),
           "server_bos_token_is_tokenizers": state["server_bos_ok"], "prompt_tokens": len(ids), "max_tokens": MAX_TOKENS,
           "script_sha256": sha256_file(__file__)}
    code = EXIT_OK
    try:
        r, fixed = ask(client, ids, MAX_TOKENS, state, item_timeout_s)
        _, gen, stop = decode(tok, r["tokens"], set(tok.eos_token_ids), tok.convert_tokens_to_ids(G.STOP_TOKEN), MAX_TOKENS)
        rec.update(ok=True, taken_as_given=not fixed, bos_fix=fixed, taken_with_bos_fix=fixed, tokens_evaluated=r.get("evaluated"),
                   gen_tokens=gen, stop=stop, reply_holds_canary=canary in tok.decode(r["tokens"]))
    except (Stop, RequestError) as e:
        rec.update(ok=False, taken_as_given=False, bos_fix=state["bos_fix"], why=str(e))
        code = EXIT_STOP
    canary_dir.mkdir(parents=True, exist_ok=True)
    path = canary_dir / f"canary_{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}_{canary[-6:]}.json"
    if path.exists():
        raise Refused(f"{path.name} exists")
    write_json(path, rec)
    w(f"canary: {canary}")
    w(f"canary ids ({len(span)}), comma form: {comma}")
    w(f"canary ids ({len(span)}), space form: {space}")
    w(f"server: {props['server']}, model file {props['model']}, n_ctx {props['n_ctx']}, build {props['build']}")
    if rec["ok"]:
        w(f"prompt taken as given: {'yes' if not rec['bos_fix'] else 'no, the server prepends a BOS; with M9-0 amendment 5 (ids[1:]): yes'}; "
          f"generated {rec['gen_tokens']} tokens, stop {rec['stop']}")
    else:
        w(f"prompt taken as given: no ({rec['why']})")
    w(f"canary record: {path.name}")
    return code, rec, path


def canary_gate(canary_dir, string, url, props):
    """--canary-cleared must be the string of a canary record for this URL and these server props. -> (record, file name)."""
    if not CANARY_RE.match(str(string or "")):
        raise Refused("--canary-cleared: SPARKCANARY- and 16 hex characters")
    recs = sorted(Path(canary_dir).glob("canary_*.json")) if Path(canary_dir).is_dir() else []
    if not recs:
        raise Refused("no canary record: run `canary` and have the Architect clear it first")
    hits = [(p, json.loads(p.read_text(encoding="utf-8"))) for p in recs]
    hits = [(p, r) for p, r in hits if r.get("canary") == string]
    if not hits:
        raise Refused("--canary-cleared is not the string of any canary record")
    p, rec = hits[-1]
    if rec.get("url") != check_url(url):
        raise Refused("the cleared canary was sent to another URL")
    want = props_key(props)
    if rec.get("props") != want:
        diff = [k for k in PROPS_KEYS if (rec.get("props") or {}).get(k) != want.get(k)]
        raise Refused("the server props differ from the cleared canary's: " + ", ".join(diff))
    if not rec.get("ok"):
        raise Refused("the cleared canary's request did not succeed")
    return rec, p.name


# ---------------------------------------------------------------- run

def run_settings(prep, build, kind, url, props):
    return {"build": build, "server": kind, "url": check_url(url), "max_tokens": MAX_TOKENS,
            "sampling": GREEDY_LLAMA if kind == "llama" else VLLM_SAMPLING, "tokenizer": prep["model"],
            "base_tokenizer": prep["base"], "input_sha256": prep["shas"], "server_props": props_key(props),
            "stop_ids": prep["eos_ids"], "rows": len(prep["items"])}


def start_record(recp, ans, settings, build):
    if recp.exists():
        rec = json.loads(recp.read_text(encoding="utf-8"))
        old = rec.get("settings") or {}
        diff = [k for k in sorted(set(old) | set(settings)) if old.get(k) != settings.get(k)]
        if diff:
            raise Refused("a resume with other settings is refused; differs: " + ", ".join(diff))
        return rec
    if ans.exists() and ans.stat().st_size:
        raise Refused(f"{ans.name} has rows but there is no {recp.name}: write to a new --out-dir")
    return {"tool": "scripts/m8_spark_check.py run (SC-1, W168)", "build": build, "settings": settings,
            "script_sha256": {"scripts/m8_spark_check.py": sha256_file(__file__), "scripts/m8_gen.py": sha256_file(G.__file__)},
            "bos_fix": {"used": False, "rule": BOS_RULE}, "sessions": [], "start": now()}


def run_arm(prep, client, out_dir, settings, *, build, props, hard_stop_h=HARD_STOP_H, item_timeout_s=ITEM_TIMEOUT_S,
            canary_name=None, bos_fix=False, retry_wait_s=RETRY_WAIT_S, clock=time.monotonic, sleep=time.sleep, w=say):
    """The rows one request at a time. -> exit code."""
    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    ans, recp, donep = out_dir / ANSWERS, out_dir / RECORD, out_dir / DONE
    rec = start_record(recp, ans, settings, build)
    items, tok = prep["items"], prep["tok"]
    n, wanted = len(items), {rid for rid, _ in items}
    eos_ids, turn_id = set(prep["eos_ids"]), tok.convert_tokens_to_ids(G.STOP_TOKEN)
    G.repair_tail(ans)
    got = [str(r["id"]) for r in G.read_jsonl(ans)] if ans.exists() else []
    if len(set(got)) != len(got) or set(got) - wanted:
        raise Refused(f"{ans.name} holds duplicate ids or ids that are not in the rows")
    done = set(got)
    todo = [(rid, ids) for rid, ids in items if rid not in done]
    state = {"bos_fix": bool(bos_fix or rec["bos_fix"].get("used")), "bos_id": prep["bos_id"],
             "server_bos_ok": props.get("bos_token") is not None and props.get("bos_token") == prep["bos_token"]}
    if state["bos_fix"]:
        if not state["server_bos_ok"]:
            raise Refused("the BOS fix is on (from the canary or an earlier session) but the server's BOS token is not "
                          "confirmed as the tokenizer's (/props bos_token): nothing sent")
        if not rec["bos_fix"].get("used"):
            rec["bos_fix"].update(used=True, source=f"the cleared canary record {canary_name}", first_row_ordinal=len(done) + 1,
                                  server_bos_token_is_tokenizers=True)
    sess = {"start": now(), "done_before": len(done), "canary_record": canary_name, "hard_stop_h": hard_stop_h,
            "item_timeout_s": item_timeout_s, "bos_fix_at_start": state["bos_fix"]}
    rec["sessions"].append(sess)
    write_json(recp, rec)
    w(f"spark run {build}: {n} rows, {len(done)} done, {len(todo)} to do; server {props['server']}, model file {props['model']}, "
      f"n_ctx {props['n_ctx']}; max_tokens {MAX_TOKENS}, greedy, seed 0; hard stop {hard_stop_h:g} h, item timeout "
      f"{item_timeout_s:g} s; BOS fix {'on' if state['bos_fix'] else 'off'}")
    prior_h = sum(s.get("wall_s") or 0 for s in rec["sessions"][:-1]) / 3600     # the hard stop is per arm: earlier sessions count
    t0 = clock()
    k_sess, errors, half_checked = 0, 0, False
    code, why = EXIT_OK, None
    try:
        for rid, ids in todo:
            if prior_h + (clock() - t0) / 3600 >= hard_stop_h:
                code, why = EXIT_CLOCK, f"hard stop: {hard_stop_h:g} h of this arm reached; no new row starts"
                break
            k = len(done) + 1
            was_fixed = state["bos_fix"]
            while True:
                t1 = clock()
                try:
                    r, _ = ask(client, ids, MAX_TOKENS, state, item_timeout_s)
                    errors = 0
                    break
                except RequestError as e:
                    errors += 1
                    w(f"{k}/{n} prompt_tokens {len(ids)} gen_tokens - secs {clock() - t1:.1f} status error ({e}), {errors} in a row")
                    if errors >= 2:
                        raise Stop("two consecutive errors")
                    sleep(retry_wait_s)
            secs = clock() - t1
            fixed = state["bos_fix"] and not was_fixed          # switched on at this row (also when its resend was retried)
            if fixed:
                rec["bos_fix"].update(used=True, source=f"detected at row {k}", first_row_ordinal=k,
                                      server_bos_token_is_tokenizers=state["server_bos_ok"])
                write_json(recp, rec)
            answer, gen, stop = decode(tok, r["tokens"], eos_ids, turn_id, MAX_TOKENS)
            row = {"id": rid, "answer": answer, "prompt_tokens": len(ids), "gen_tokens": gen, "secs": round(secs, 3),
                   "truncated": gen >= MAX_TOKENS, "empty": not answer, "model": props["model"], "stop": stop}
            G.append(ans, row)
            done.add(rid)
            k_sess += 1
            status = "ok" + (" truncated" if row["truncated"] else "") + (" empty" if row["empty"] else "") + \
                     (" bos-fix" if fixed else "")
            w(f"{k}/{n} prompt_tokens {len(ids)} gen_tokens {gen} secs {secs:.1f} status {status}")
            if not half_checked and len(done) >= n // 2:
                half_checked = True
                el = prior_h + (clock() - t0) / 3600
                proj = prior_h + (clock() - t0) / 3600 / k_sess * len(todo)
                sess["projection"] = {"at": len(done), "elapsed_h": round(el, 3), "projected_h": round(proj, 3)}
                w(f"{len(done)}/{n} done: elapsed {el:.2f} h, projected total {proj:.2f} h (hard stop {hard_stop_h:g} h)")
                if proj > hard_stop_h:
                    code, why = EXIT_CLOCK, f"projection: {proj:.2f} h > the hard stop {hard_stop_h:g} h at {len(done)} of {n}"
                    break
    except Stop as e:
        code, why = EXIT_STOP, str(e)
    sess.update(end=now(), done_after=len(done), wall_s=round(clock() - t0, 1), stop=why, bos_fix_at_end=state["bos_fix"])
    rec["end"] = sess["end"]
    complete = wanted <= done
    if complete and code == EXIT_OK:
        rows = G.read_jsonl(ans)
        asha = sha256_file(ans)
        stops = {}
        for r in rows:
            stops[r.get("stop")] = stops.get(r.get("stop"), 0) + 1
        totals = {"mode": "answer", "build": build, "items": len(wanted & {r["id"] for r in rows}), "server": props["server"],
                  "model": props["model"], "wall_s": round(sum(s.get("wall_s") or 0 for s in rec["sessions"]), 1),
                  "prompt_tokens": sum(r["prompt_tokens"] for r in rows), "gen_tokens": sum(r["gen_tokens"] for r in rows),
                  "truncated": sum(1 for r in rows if r.get("truncated")), "empty": sum(1 for r in rows if r.get("empty")),
                  "stops": stops, "max_tokens": MAX_TOKENS, "temp": 0.0, "seed": 0, "bos_fix_used": rec["bos_fix"]["used"],
                  "input_sha256": prep["shas"].get(prep["rows_rel"]), "answers_sha256": asha}
        rec["answers_sha256"] = asha
        rec["totals"] = totals
        write_json(recp, rec)
        write_json(donep, totals)
        w(f"spark run {build} done: {totals['items']} rows, prompt_tokens {totals['prompt_tokens']}, gen_tokens "
          f"{totals['gen_tokens']}, truncated {totals['truncated']}, empty {totals['empty']}, BOS fix "
          f"{'used' if totals['bos_fix_used'] else 'not used'}, answers sha256 {asha}")
        return EXIT_OK
    write_json(recp, rec)
    w(f"stopped: {why or 'incomplete'} ({len(done)} of {n} done; resume with the same command)")
    return code if code != EXIT_OK else EXIT_INCOMPLETE


# ---------------------------------------------------------------- score

def score(build, run_dir, out_dir, root=ROOT, scorers=None, pins=None, require_m0=True, w=say):
    """P-24 for the arm against line N's BF16 answers; descriptive d against ptq8, ptq4 and dwq4. -> summary.
    Runs under .venv/bin/python with the real httpx: refused when the httpx placeholder is loaded."""
    if placeholder_loaded():
        raise Refused("score runs under .venv/bin/python with the real httpx; the httpx placeholder of the m8-venv "
                      "subcommands is loaded here")
    try:
        M24 = p24()
        import eval2_score as ES
        import m8_blind as MB
    except ModuleNotFoundError as e:
        raise Refused(f"score runs under .venv/bin/python: {e.name} cannot be imported here")
    run_dir, out_dir = Path(run_dir), Path(out_dir)
    rows_out, summ_out = out_dir / "p24_rows.jsonl", out_dir / "summary.json"
    if out_dir.exists() and any(out_dir.iterdir()):
        raise Refused(f"the score folder {out_dir.name} is not empty; not overwriting")
    recp, donep, ans = run_dir / RECORD, run_dir / DONE, run_dir / ANSWERS
    for p in (recp, donep, ans):
        if not p.is_file():
            raise Refused(f"the arm's run is not complete: no {p.name}")
    rec = json.loads(recp.read_text(encoding="utf-8"))
    if rec.get("build") != build:
        raise Refused(f"the run record is for build {rec.get('build')!r}, not {build!r}")
    asha = rec.get("answers_sha256")
    if not asha or json.loads(donep.read_text(encoding="utf-8")).get("answers_sha256") != asha:
        raise Refused("the run record and the .done marker do not name the same answers sha256")
    pins = pins or M24.PINS
    try:
        with p24_builds(SCORE_BUILDS):
            inp = M24.load_inputs(root, pins, require_m0)
    except M24.InputError as e:
        raise Refused(f"input check (m8_p24.load_inputs): {e}")
    if (rec.get("settings") or {}).get("input_sha256", {}).get(M24.ROWS) != inp["shas"][M24.ROWS]:
        raise Refused("the arm answered other prompt rows (the run record's rows sha256 differs)")
    if scorers is None:
        score_fn, id_fn, chash, _ = M24.real_scorers()
    else:
        score_fn, id_fn, chash = scorers
    if chash != pins["catalogue"]:
        raise Refused(f"catalogue hash {chash} differs from the pinned {pins['catalogue']}")
    items = M24.rd(inp["items"])
    if len(items) != M24.N_ITEMS:
        raise Refused(f"{len(items)} items, not {M24.N_ITEMS}")
    prompts = MB.load_prompts(inp["rows"])
    scored, counts = {}, {}
    try:
        scored[build], counts[build] = M24.score_build(items, ans, asha, prompts, score_fn, id_fn, ES.wilson, ES.group_stats)
        for b in SCORE_BUILDS:
            scored[b], counts[b] = M24.score_build(items, inp["builds"][b]["path"], inp["builds"][b]["sha256"], prompts,
                                                   score_fn, id_fn, ES.wilson, ES.group_stats)
        p = M24.paired(scored[build], scored[REF])
    except M24.InputError as e:
        raise Refused(str(e))
    meets = bool(p.pop("p5_exact") > BOUND)
    p.update(d=f"all_pass({build}) - all_pass(bf16) per item", bound=BOUND, meets_bound=meets,
             verdict="meets P-24's bound" if meets else "below P-24's bound")
    desc = {}
    for c in COMPARATORS:
        q = M24.paired(scored[build], scored[c])
        q.pop("p5_exact")
        q.update(d=f"all_pass({build}) - all_pass({c}) per item", bar="no bar")
        desc[f"{build}_minus_{c}"] = q
    shas = dict(inp["shas"])
    shas[f"{run_dir.name}/{ANSWERS}"] = asha
    summ = {"tool": "scripts/m8_spark_check.py score (SC-1, W168; scripts/m8_p24.py unchanged)", "build": build,
            "scorer": getattr(ES, "VERSION", None), "catalogue_hash": chash, "n_items": len(items), "input_sha256": shas,
            "run_record_sha256": sha256_file(recp),
            "script_sha256": {"scripts/m8_spark_check.py": sha256_file(__file__), "scripts/m8_p24.py": sha256_file(M24.__file__)},
            "builds": counts, "p24": p, "descriptive": desc, "bos_fix_used": (rec.get("bos_fix") or {}).get("used"),
            "confounder": "RULES.md R4: the arm differs from the reference in the quantisation and the serving path at once"}
    out_dir.mkdir(parents=True, exist_ok=True)
    rows_out.write_text("".join(json.dumps({"build": b, **r}, sort_keys=True) + "\n"
                                for b in (build,) + SCORE_BUILDS for r in scored[b]), encoding="utf-8")
    write_json(summ_out, summ)
    print_score(summ, w)
    return summ


def print_score(s, w=say):
    b = s["build"]
    w(f"score {b}: {s['n_items']} items, scorer {s['scorer']}, catalogue hash {s['catalogue_hash']}")
    w("build        all-pass/n  wilson95       fmt_fail  nonexist(ans/total)  truncated empty errored missing")
    for name in (b,) + SCORE_BUILDS:
        c = s["builds"][name]
        w(f"{name:12s} {c['all_pass']:3d}/{c['n']:<3d}     {c['wilson95'][0]:.3f}-{c['wilson95'][1]:.3f}  {c['format_failures']:4d}      "
          f"{c['answers_with_nonexistent_id']:3d}/{c['nonexistent_ids_total']:<4d}            {c['truncated']:4d} {c['empty']:5d} "
          f"{c['errored']:7d} {c['missing']:7d}")
    w("per kind (all-pass k/n):")
    for name in (b,) + SCORE_BUILDS:
        w(f"  {name}: " + ", ".join(f"{g} {v['all_pass']}/{v['n']}" for g, v in s["builds"][name]["by_kind"].items()))
    p = s["p24"]
    w(f"P-24, d = {b} - bf16, paired bootstrap of the mean (10000, seed 0): mean {p['mean']:+.4f}, p5 {p['p5']:+.4f} "
      f"(bound {BOUND:+.2f}), p95 {p['p95']:+.4f} ({p['pairs']} pairs; {p['better']} better, {p['worse']} worse): {p['verdict']}")
    for k, q in s["descriptive"].items():
        w(f"  {k}: mean {q['mean']:+.4f}, p5 {q['p5']:+.4f}, p95 {q['p95']:+.4f} ({q['pairs']} pairs): no bar")


# ---------------------------------------------------------------- commands

BUILD_RE = re.compile(r"^[a-z0-9][a-z0-9_.-]{0,63}$")


def check_build(name):
    if not BUILD_RE.match(name or "") or name in SCORE_BUILDS + ("score", "canary", "ptq2", "qat2", "dwq2"):
        raise Refused(f"--build: lower-case letters, digits, '_', '.', '-', and not a line N build or a reserved folder name ({name!r})")
    return name


def cmd_render_check(a):
    prep = prepare(model_dir=a.model, base_dir=a.base_tokenizer)
    print("inputs verified (m8_p24.load_inputs: rulings, items pin, rows against M0 and rows.json, BF16 answers against N1bf16)")
    print_counts(prep["counts"])
    return EXIT_OK if counts_ok(prep["counts"]) else EXIT_STOP


def cmd_canary(a):
    url = check_url(a.url)
    cdir = checked_dir(a.canary_dir, "--canary-dir", a.allow_outside_repo)
    client = client_for(a.server, url)
    model_dir = Path(a.model) if a.model else bf16_model_dir()[0]
    base_dir = a.base_tokenizer or G.default_base_tokenizer()
    if base_dir is None:
        raise Refused("the base snapshot is not in the local cache: pass --base-tokenizer")
    tok, model_hf, base_hf = load_tokenizers(model_dir, base_dir)
    code, _, _ = do_canary(client, tok, model_hf, base_hf, cdir, url, a.item_timeout_s)
    return code


def cmd_run(a):
    url = check_url(a.url)                                   # first: nothing else happens for a non-loopback URL
    build = check_build(a.build)
    out = checked_dir(a.out_dir or ROOT / OUT_ROOT / build, "--out-dir", a.allow_outside_repo)
    cdir = checked_dir(a.canary_dir, "--canary-dir", a.allow_outside_repo)
    if not CANARY_RE.match(a.canary_cleared or ""):
        raise Refused("--canary-cleared: SPARKCANARY- and 16 hex characters")
    if a.hard_stop_h <= 0 or a.item_timeout_s <= 0:
        raise Refused("--hard-stop-h and --item-timeout-s must be positive")
    client = client_for(a.server, url)
    props = server_props(client)
    if not a.expect_model or a.expect_model not in (props.get("model") or ""):
        raise Refused(f"the server's model file {props.get('model')!r} does not contain --expect-model {a.expect_model!r}")
    crec, cname = canary_gate(cdir, a.canary_cleared, url, props)
    prep = prepare(model_dir=a.model, base_dir=a.base_tokenizer)
    print_counts(prep["counts"])
    if not counts_ok(prep["counts"]):
        raise Refused("the rows' counts differ from the BF16 file's (render-check): nothing sent")
    if not isinstance(props.get("n_ctx"), int) or props["n_ctx"] < prep["counts"]["n_ctx_needed"]:
        raise Refused(f"the server's n_ctx {props.get('n_ctx')} is below the {prep['counts']['n_ctx_needed']} needed")
    settings = run_settings(prep, build, a.server, url, props)
    return run_arm(prep, client, out, settings, build=build, props=props, hard_stop_h=a.hard_stop_h,
                   item_timeout_s=a.item_timeout_s, canary_name=cname, bos_fix=bool(crec.get("bos_fix")))


def cmd_score(a):
    build = check_build(a.build)
    run_dir = Path(os.path.realpath(os.path.expanduser(str(a.run_dir or ROOT / OUT_ROOT / build))))
    out = checked_dir(a.score_dir or ROOT / OUT_ROOT / "score" / build, "--score-dir", a.allow_outside_repo)
    score(build, run_dir, out)
    return EXIT_OK


def build_parser():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    sub = ap.add_subparsers(dest="cmd", required=True)

    def tokargs(p):
        p.add_argument("--model", help="the BF16 model folder (default: the one N1bf16's answers name)")
        p.add_argument("--base-tokenizer", help="the base snapshot for m8_gen's template check (default: m8_gen's)")

    p = sub.add_parser("render-check")
    tokargs(p)
    p = sub.add_parser("canary")
    p.add_argument("--url", required=True)
    p.add_argument("--server", required=True, choices=SERVERS)
    p.add_argument("--canary-dir", default=str(ROOT / OUT_ROOT / "canary"))
    p.add_argument("--item-timeout-s", type=float, default=ITEM_TIMEOUT_S)
    p.add_argument("--allow-outside-repo", action="store_true")
    tokargs(p)
    p = sub.add_parser("run")
    p.add_argument("--build", required=True)
    p.add_argument("--url", required=True)
    p.add_argument("--server", required=True, choices=SERVERS)
    p.add_argument("--canary-cleared", required=True)
    p.add_argument("--expect-model", required=True)
    p.add_argument("--out-dir", help=f"default {OUT_ROOT}/<build>/")
    p.add_argument("--canary-dir", default=str(ROOT / OUT_ROOT / "canary"))
    p.add_argument("--hard-stop-h", type=float, default=HARD_STOP_H)
    p.add_argument("--item-timeout-s", type=float, default=ITEM_TIMEOUT_S)
    p.add_argument("--allow-outside-repo", action="store_true")
    tokargs(p)
    p = sub.add_parser("score")
    p.add_argument("--build", required=True)
    p.add_argument("--run-dir", help=f"default {OUT_ROOT}/<build>/")
    p.add_argument("--score-dir", help=f"default {OUT_ROOT}/score/<build>/")
    p.add_argument("--allow-outside-repo", action="store_true")
    return ap


def main(argv=None):
    a = build_parser().parse_args(argv)
    cmd = {"render-check": cmd_render_check, "canary": cmd_canary, "run": cmd_run, "score": cmd_score}[a.cmd]
    try:
        return cmd(a)
    except Refused as e:
        print(f"refused: {e}", file=sys.stderr)
        return EXIT_REFUSED


if __name__ == "__main__":
    sys.exit(main())
