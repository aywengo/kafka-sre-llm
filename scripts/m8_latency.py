#!/usr/bin/env python
"""M8 (KAF-5) B250: P-29's latency runner and its prompt draw (C10; freeze v8, line N; B247's contract, section 2.7).

  .venv/bin/python scripts/m8_latency.py draw --rows work/m8/dev_answers/dev_rows.jsonl --out work/m8/line_n/latency_prompts.json
                                              [--seed 0] [--n 10] [--write]
  .venv/bin/python scripts/m8_latency.py draw --stub --out FILE --write [--n 10]      (a stub draw for rehearsals)
  .venv/bin/python scripts/m8_latency.py run  --build NAME --model DIR --prompts work/m8/line_n/latency_prompts.json --out FILE
                                              [--until YYYY-MM-DDTHH:MM] [--cap-gb 250] [--dry-run] [--on-mismatch refuse|frozen]
                                              [--stub [knobs] | --stub-generator]
  .venv/bin/python scripts/m8_latency.py check-source --rows work/m8/dev_answers/dev_rows.jsonl [--ids all|FILE] [--out FILE]

draw. The ids only: `random.Random(seed).sample(sorted(ids), n)` from the development ids in <rows>.ids.jsonl (the 40 ids of
dev_rows.jsonl, whose rows hold `messages` only), written sorted. Record {seed, n, source, source_sha256, source_ids_sha256,
n_source, ids, ids_sha256, rule, script_sha256}. Without --write it prints what it would write and writes nothing; with --write
it writes once (the same bytes again: a no-op; other bytes: refused, 6). One line: DRAW latency n=<k> sha256=<prefix>.

run. Each drawn prompt is answered at batch 1 through `ask`'s own pipeline in process (kafka_sre_rag.pipeline.ask) with RE's
options on the mlx backend: the frozen profile, k6, the default mode, the reranker, lookup cards and fact entries loaded as
`python -m kafka_sre_rag ask --backend mlx --model DIR --lookup-cards --kb-entries` loads them (offline.apply, config.verify,
profiles.verify_index, assets.check_runtime, AnswerChecker / KbLookup(verify=True), KbEntries.load), and the generator is
kafka_sre_rag.generators.MLXGenerator(DIR) (greedy, enable_thinking false, frozen.json's limits: 300 for the search terms, 2048
for the answer).
The question for each id: the development set dev_rows.jsonl was built from (eval/m8/dev/items.jsonl, `--questions`; the text
is m8_gen.question_of: the question, plus the pasted evidence when the item has one), and the search terms the rows were built
with (work/m8/terms_eval/terms.jsonl, `--terms`; B211 built the rows with scripts/m8_build_rows.py --prompts-only from these
two files). `ask` makes two model calls. Call 1 (the search terms) runs on the model under test and is timed, and `ask` is then
handed the recorded terms instead of the model's own, so that retrieval and the prompt are those of the frozen row. Call 2 (the
answer): the messages `ask` built are checked by sha256 against the id's frozen row (sha256 of the canonical JSON of the
messages); a mismatch is refused (6) before the model answers: the frozen rows win. All drawn prompts are checked once before
the model is loaded (this also loads the retrieval structures and the reranker, so the first timed prompt does not), and again
inside each timed call. --on-mismatch frozen is the brief's fallback (the conductor's ruling): call 2 is fed the frozen row's
messages instead, the item records messages_match false, and retrieval stays timed apart (retrieve_s).
The model is loaded once, before the first timed prompt; load_s is recorded and not timed. s is the wall time of ask() for one
prompt (both calls, retrieval, the prompt); expand_s, retrieve_s and answer_s are ask's own timings.
Each item is one JSON line appended to --out: {id, s, ctx_tok, ans_tok, rss_gb, mx_peak_gb, ...}; ctx_tok is the answer call's
prompt tokens (mlx_lm's count), ans_tok its generated tokens. rss_gb is the whole assistant's resident memory: the sum over the
process tree of the guard (the nearest ancestor running scripts/run_guarded.py; this process when there is none), sampled every
0.5 s during the item, the maximum (probe 2's rss_tree.py logic, copied). mx_peak_gb is mlx's peak over the item. One line per
item: LAT ITEM build=<name> i=<k>/<n> id=<id> s=<sec> ctx_tok=<int> ans_tok=<int> rss_gb=<x> mx_peak_gb=<x>
and LAT END build=<name> median_s=<x> p90_s=<x>, with LAT MEM every 60 s. No question, row or answer text is printed or written.
Resume by id: a rerun skips the ids already in --out; the medians are over all n. Each process's load seconds are kept in
<out>.loads.json (load_s is the first, loads_s all of them). At the end <out>.done: {build, model,
model_tree_hash, n, median_s, p90_s, ctx_tok_median, rss_peak_gb, mx_peak_gb, load_s, prompts_ids_sha256, script_sha256, ...}.
p90 is scripts/m7_six_arm_rule.py's rule: the sorted values at index min(n-1, int(0.9 n)) (for n = 10, the largest).
--until: no item starts at or after it (exit 5). SIGTERM: exit 143 (the item in progress is not written).
Exit codes (contract 1.1): 0 done, 1 failed, 5 --until, 6 refused (arguments or inputs; nothing written), 9 the watchdog
(--cap-gb on mlx's active memory), 143 SIGTERM.
--stub: no retrieval, no model and no mlx; items of --stub-step-s seconds with the real names and shape; --stub-fail PHASE (exit 1),
--stub-watchdog PHASE (exit 9) at load, item:K (the first item at or after K that a run reaches) or end, and --stub-sigterm-at K,
each once per output (counter files); with --stub-fail-times N (default: the environment's M8_STUB_FAIL_TIMES, else 1) the first
two fire on the first N runs (2: a run that fails twice). It takes a stub draw (`draw --stub --out FILE --write`: synthetic ids stub-01.., the real record's keys,
marked stub; a run without --stub refuses it), the real draw, or, without the prompts file, --stub-n synthetic ids. --stub-generator: the real `ask` pipeline (retrieval, reranker, the messages check)
with a stand-in model that returns a fixed answer (tests; no mlx). --dry-run prints the command, inputs, outputs and planned
seconds and writes nothing (no model loaded).

check-source. P-29's question source: builds each id's messages through `ask` with the recorded terms (no model; the reranker on
the CPU) and compares their sha256 with the frozen row. Prints ids and match flags only. Exit 0 all match, 3 some do not, 6 inputs.
"""
import argparse
import datetime as dt
import hashlib
import json
import os
import random
import signal
import statistics
import subprocess
import sys
import threading
import time
from pathlib import Path
from types import SimpleNamespace
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[1]
for _p in (str(ROOT), str(ROOT / "scripts")):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import m8_line_i_lib as LI   # noqa: E402  atomic_json, tree_hash, sha_file (contract 1.3)
import m8_gen                # noqa: E402  question_of (stdlib only at import)

TZ = ZoneInfo("Europe/Berlin")
EXIT_DONE, EXIT_FAILED, EXIT_CHECK, EXIT_UNTIL, EXIT_INPUTS, EXIT_WATCHDOG, EXIT_SIGTERM = 0, 1, 3, 5, 6, 9, 143
SEED, N = 0, 10
CAP_GB = 250.0
QUESTIONS = ROOT / "eval" / "m8" / "dev" / "items.jsonl"
TERMS = ROOT / "work" / "m8" / "terms_eval" / "terms.jsonl"
RULE = "random.Random(seed).sample(sorted(ids), n), written sorted"
# planned seconds per prompt at batch 1 (B107: 74.3 s BF16 and 30.7 s 4-bit; the others are guesses) and per load
PLAN_S = {"bf16": (74.3, 120.0), "ptq8": (45.0, 60.0), "ptq4": (30.7, 40.0), "dwq4": (30.7, 40.0), "ptq2": (25.0, 30.0),
          "dwq2": (25.0, 30.0), "qat2": (25.0, 30.0)}


class Refused(Exception):
    pass


class Stop(Exception):
    def __init__(self, code, why=""):
        super().__init__(why)
        self.code, self.why = code, why


class Mismatch(Exception):
    pass


def say(s):
    sys.stdout.write(s + "\n")
    sys.stdout.flush()


def rel(p):
    ap = Path(os.path.abspath(os.path.expanduser(str(p))))
    try:
        return str(ap.relative_to(ROOT))
    except ValueError:
        return LI.tilde(ap)


def sha_json(obj):
    return hashlib.sha256(json.dumps(obj).encode("utf-8")).hexdigest()


def msg_sha(messages):
    """sha256 of the canonical JSON of a message list (key order and spacing fixed; the text as it is)."""
    canon = [{k: m[k] for k in sorted(m)} for m in messages]
    return hashlib.sha256(json.dumps(canon, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")).hexdigest()


def script_sha():
    return LI.sha_file(Path(__file__).resolve())


def iso():
    return dt.datetime.now(TZ).isoformat(timespec="seconds")


def read_jsonl(p):
    with open(p, encoding="utf-8") as f:
        return [json.loads(line) for line in f if line.strip()]


def ids_file(rows):
    return Path(rows).with_suffix(".ids.jsonl")


def median(xs):
    return statistics.median(xs) if xs else None


def p90(xs):
    """scripts/m7_six_arm_rule.py's p90: the sorted values at index min(n-1, int(0.9 n))."""
    xs = sorted(x for x in xs if x is not None)
    return xs[min(len(xs) - 1, int(0.9 * len(xs)))] if xs else None


# ---------------------------------------------------------------- the process tree's resident memory (probe 2's rss_tree.py)
def ps_table():
    out = subprocess.run(["ps", "-axo", "pid=,ppid=,rss="], capture_output=True, text=True, timeout=30).stdout
    kids, rss, parent = {}, {}, {}
    for line in out.splitlines():
        p = line.split()
        if len(p) == 3 and all(x.isdigit() for x in p):
            pid, ppid, kb = map(int, p)
            kids.setdefault(ppid, []).append(pid)
            rss[pid] = kb
            parent[pid] = ppid
    return kids, rss, parent


def tree_rss_kb(root):
    kids, rss, _ = ps_table()
    seen, todo, total = set(), [root], 0
    while todo:
        pid = todo.pop()
        if pid in seen:
            continue
        seen.add(pid)
        total += rss.get(pid, 0)
        todo += kids.get(pid, [])
    return total


def guard_root(pid=None):
    """-> (pid, how): the nearest ancestor whose command line runs scripts/run_guarded.py, else this process."""
    pid = pid or os.getpid()
    cur = pid
    for _ in range(12):
        r = subprocess.run(["ps", "-o", "ppid=,command=", "-p", str(cur)], capture_output=True, text=True, timeout=30)
        parts = r.stdout.strip().split(None, 1)
        if len(parts) < 2:
            break
        ppid, cmd = int(parts[0]), parts[1]
        if cur != pid and "run_guarded" in cmd:
            return cur, "guard"
        if ppid <= 1:
            break
        cur = ppid
    return pid, "self"


class RssSampler:
    """The maximum of the tree's resident memory between start() and stop(), sampled every `every` seconds."""

    def __init__(self, root, every=0.5):
        self.root, self.every, self.peak_kb, self._stop = root, every, 0, threading.Event()
        self._th = None

    def _run(self):
        while not self._stop.is_set():
            try:
                self.peak_kb = max(self.peak_kb, tree_rss_kb(self.root))
            except (OSError, subprocess.SubprocessError, ValueError):
                pass
            self._stop.wait(self.every)

    def start(self):
        self.peak_kb, self._stop = tree_rss_kb(self.root), threading.Event()
        self._th = threading.Thread(target=self._run, name="lat-rss", daemon=True)
        self._th.start()

    def stop(self):
        self._stop.set()
        if self._th:
            self._th.join(timeout=10)
        self.peak_kb = max(self.peak_kb, tree_rss_kb(self.root))
        return self.peak_kb / 1048576


# ---------------------------------------------------------------- draw
def draw_record(rows, seed, n):
    rows, idsf = Path(rows), ids_file(rows)
    if not rows.is_file() or not idsf.is_file():
        raise Refused(f"{rel(rows)} and {rel(idsf)} are needed (the ids are read from the second)")
    ids = [r["id"] for r in read_jsonl(idsf)]
    if len(set(ids)) != len(ids):
        raise Refused(f"{rel(idsf)} has duplicate ids")
    if n > len(ids) or n < 1:
        raise Refused(f"--n {n} is not between 1 and the {len(ids)} ids")
    with open(rows, encoding="utf-8") as f:
        n_rows = sum(1 for line in f if line.strip())
    if n_rows != len(ids):
        raise Refused(f"{rel(rows)} has {n_rows} rows and {rel(idsf)} {len(ids)} ids")
    picked = sorted(random.Random(seed).sample(sorted(ids), n))
    return {"seed": seed, "n": n, "source": rel(rows), "source_sha256": LI.sha_file(rows), "source_ids": rel(idsf),
            "source_ids_sha256": LI.sha_file(idsf), "n_source": len(ids), "ids": picked, "ids_sha256": sha_json(picked),
            "rule": RULE, "what": "P-29's latency prompts (C10), ids only", "script_sha256": script_sha()}


def stub_draw(seed, n):
    """A stub draw for the chain's rehearsal: synthetic ids, the real record's keys, marked stub (run refuses it unless --stub)."""
    ids = [f"stub-{i:02d}" for i in range(1, n + 1)]
    return {"seed": seed, "n": n, "source": "stub", "source_sha256": "stub", "source_ids": "stub", "source_ids_sha256": "stub",
            "n_source": n, "ids": ids, "ids_sha256": sha_json(ids), "rule": RULE, "stub": True,
            "what": "a stub of P-29's latency prompts (synthetic ids; not the real draw)", "script_sha256": script_sha()}


def cmd_draw(a):
    if a.stub:
        rec = stub_draw(a.seed, a.n)
    elif not a.rows:
        raise Refused("--rows is required (except with --stub)")
    else:
        rec = draw_record(a.rows, a.seed, a.n)
    text = json.dumps(rec, indent=1, sort_keys=True) + "\n"
    out = Path(a.out)
    if not a.write:
        say(f"DRAW latency n={rec['n']} sha256={rec['ids_sha256'][:12]} (not written: pass --write to write {rel(out)})")
        return EXIT_DONE
    if out.exists():
        if out.read_text(encoding="utf-8") == text:
            say(f"DRAW latency n={rec['n']} sha256={rec['ids_sha256'][:12]} ({rel(out)} already holds this draw)")
            return EXIT_DONE
        raise Refused(f"{rel(out)} exists with another draw; not overwritten (the conductor decides)")
    out.parent.mkdir(parents=True, exist_ok=True)
    tmp = out.with_name("." + out.name + ".tmp")
    tmp.write_text(text, encoding="utf-8")
    os.replace(tmp, out)
    say(f"DRAW latency n={rec['n']} sha256={rec['ids_sha256'][:12]}")
    return EXIT_DONE


def check_prompts(path):
    """The prompts file is a draw of this script's rule over the current source files (refused otherwise)."""
    p = Path(path)
    rec = LI.read_json(p)
    if not rec:
        raise Refused(f"{rel(p)} is not there or not JSON (run `draw --write` first)")
    s = os.path.expanduser(str(rec.get("source", "")))
    src = Path(s) if os.path.isabs(s) else ROOT / s
    want = draw_record(src, rec.get("seed"), rec.get("n"))
    bad = [k for k in ("source_sha256", "source_ids_sha256", "ids", "ids_sha256", "n_source") if rec.get(k) != want[k]]
    if bad:
        raise Refused(f"{rel(p)} is not this rule's draw over the current {rel(src)}: {bad} differ")
    return rec, src


# ---------------------------------------------------------------- the question source
class Source:
    """Questions, recorded terms and frozen rows by id (texts kept in memory, never printed or written)."""

    def __init__(self, rows, questions=QUESTIONS, terms=TERMS):
        rows, idsf = Path(rows), ids_file(rows)
        for p in (rows, idsf, Path(questions), Path(terms)):
            if not Path(p).is_file():
                raise Refused(f"{rel(p)} is not there")
        ids = [r["id"] for r in read_jsonl(idsf)]
        frozen = read_jsonl(rows)
        if len(ids) != len(frozen):
            raise Refused(f"{rel(rows)} and {rel(idsf)} differ in length")
        self.frozen = {i: r["messages"] for i, r in zip(ids, frozen)}
        self.questions = {q["id"]: q for q in read_jsonl(questions)}
        self.terms = {}
        for r in read_jsonl(terms):
            self.terms.setdefault(r["id"], r.get("terms"))
        self.meta = {"rows": rel(rows), "rows_sha256": LI.sha_file(rows), "questions": rel(questions),
                     "questions_sha256": LI.sha_file(questions), "terms": rel(terms), "terms_sha256": LI.sha_file(terms)}

    def need(self, ids):
        bad = [i for i in ids if i not in self.frozen or i not in self.questions or self.terms.get(i) is None]
        if bad:
            raise Refused(f"{len(bad)} ids lack a frozen row, a question or recorded terms (first {bad[:5]})")

    def question(self, i):
        return m8_gen.question_of(self.questions[i])

    def want_sha(self, i):
        return msg_sha(self.frozen[i])


class RE:
    """RE's options, loaded as `python -m kafka_sre_rag ask --backend mlx --model DIR --lookup-cards --kb-entries` loads them."""

    def __init__(self, model=None, verify=True):
        from kafka_sre_rag import offline
        offline.apply()                     # before anything imports huggingface_hub, transformers or sentence-transformers
        from kafka_sre_rag import assets, config, profiles, service
        from kafka_sre_rag.kb_entries import KbEntries
        from kafka_sre_rag.kb_lookup import KbLookup
        self.cfg = config.load()
        if verify:
            ns = SimpleNamespace(cmd="ask", service_url=None, profile="frozen", kb_entries=True, kb_entries_record=None,
                                 dry_run=False, no_rerank_in_dry_run=False, lookup_cards=True, catalogues=None, backend="mlx",
                                 model=str(model) if model else None)
            try:
                assets.check_runtime(ns, self.cfg)
                config.verify(cfg=self.cfg)
                profiles.verify_index("frozen")
            except (assets.AssetError, config.ConfigError) as e:
                raise Refused(f"the runtime's own checks: {e}")
        ck = service.AnswerChecker(None)
        self.lookup_kb = KbLookup(ck.cats, ck.directory, verify=True)
        self.kb_entries = KbEntries.load(None)

    def ask(self, question, gen):
        from kafka_sre_rag.pipeline import ask
        return ask(question, gen, self.cfg, lookup_cards=True, lookup_kb=self.lookup_kb, kb_entries=self.kb_entries)


class Recorder:
    """No model: call 1 returns the recorded terms, call 2 keeps the messages (as scripts/m8_build_rows.py's Recorder)."""
    backend = "stub"
    identity = {"backend": "stub", "model": "stub", "adapter": None}

    def __init__(self, terms):
        self.terms, self.messages, self.n = terms, None, 0

    def chat(self, messages, max_tokens, on_token=None, **kw):
        self.n += 1
        if self.n == 1:
            return self.terms, 0, False
        self.messages = [dict(m) for m in messages]
        return "", 0, False


def built_sha(re_, src, i):
    rec = Recorder(src.terms[i])
    re_.ask(src.question(i), rec)
    if rec.n != 2 or rec.messages is None:
        raise Refused(f"{i}: ask() did not make the expected two calls")
    return msg_sha(rec.messages)


class StandIn:
    """--stub-generator: a model that answers at once (tests). Counts are the characters / 4 of the messages."""
    backend = "stub"

    def __init__(self, model):
        self.identity = {"backend": "stub", "model": str(model), "adapter": None}

    def chat(self, messages, max_tokens, on_token=None, *, info=None, **kw):
        time.sleep(0.01)
        if info is not None:
            info["prompt_tokens"] = sum(len(m.get("content") or "") for m in messages) // 4
        return "stub answer", 3, False


class Timed:
    """The generator `ask` is handed for a timed prompt: call 1 runs the model (timed) and returns the recorded terms; call 2
    checks the messages against the frozen row, then runs the model with info for the prompt-token count."""

    def __init__(self, real, terms, want_sha, frozen_messages, on_mismatch):
        self.real, self.terms, self.want, self.frozen, self.on_mismatch = real, terms, want_sha, frozen_messages, on_mismatch
        self.n, self.exp_tok, self.exp_trunc, self.ctx_tok, self.ans_tok, self.trunc = 0, None, None, None, None, None
        self.got_sha, self.match = None, None

    @property
    def backend(self):
        return self.real.backend

    @property
    def identity(self):
        return self.real.identity

    def chat(self, messages, max_tokens, on_token=None, **kw):
        self.n += 1
        if self.n == 1:
            _, toks, trunc = self.real.chat(messages, max_tokens, on_token, **kw)
            self.exp_tok, self.exp_trunc = toks, trunc
            return self.terms, toks, trunc
        self.got_sha = msg_sha(messages)
        self.match = self.got_sha == self.want
        if not self.match:
            if self.on_mismatch != "frozen":
                raise Mismatch("the messages ask() built are not the frozen row's")
            messages = self.frozen
        info = {}
        text, toks, trunc = self.real.chat(messages, max_tokens, on_token, info=info, **kw)
        self.ctx_tok, self.ans_tok, self.trunc = info.get("prompt_tokens"), toks, trunc
        return text, toks, trunc


# ---------------------------------------------------------------- run
def read_items(out):
    items = []
    p = Path(out)
    if not p.exists():
        return items
    with open(p, encoding="utf-8") as f:
        for line in f:
            try:
                items.append(json.loads(line))
            except ValueError:
                continue
    return items


def append_item(out, rec):
    """One JSON line, fsynced; a line cut by a stop is closed first, so it never joins the next one (read_items skips it)."""
    line = json.dumps(rec, sort_keys=True) + "\n"
    with open(out, "a+b") as f:
        f.seek(0, os.SEEK_END)
        if f.tell() > 0:
            f.seek(-1, os.SEEK_END)
            if f.read(1) != b"\n":
                line = "\n" + line
        f.write(line.encode("utf-8"))
        f.flush()
        os.fsync(f.fileno())


def fire_once(out, what, times=1):
    """A stub fault fires on the first `times` runs that reach it for an output (a counter file next to it); False afterwards."""
    m = Path(out).with_name("." + Path(out).name + f".stub_fired_{what.replace(':', '_')}")
    try:
        n = int(m.read_text().split()[0]) if m.exists() else 0
    except (ValueError, IndexError):
        n = 1
    if n >= times:
        return False
    m.parent.mkdir(parents=True, exist_ok=True)
    m.write_text(f"{n + 1}\n")
    return True


def fail_times(a):
    """--stub-fail-times, else the environment's M8_STUB_FAIL_TIMES, else 1."""
    t = getattr(a, "stub_fail_times", None)
    if t is None:
        try:
            t = int(os.environ.get("M8_STUB_FAIL_TIMES", "1"))
        except ValueError:
            t = 1
    return max(1, t)


def fault_at(want, phase):
    """True when a planted fault `want` (load | item:K | end) is due at `phase`. item:K is due at the first item at or after K a
    run reaches, so a resumed run (which skips the items already written) can fail again under --stub-fail-times."""
    if not want:
        return False
    if want.startswith("item:") and phase.startswith("item:"):
        try:
            return int(phase[5:]) >= int(want[5:])
        except ValueError:
            return False
    return want == phase


def stub_fault(a, phase):
    if fault_at(a.stub_fail, phase) and fire_once(a.out, f"fail_{a.stub_fail}", fail_times(a)):
        raise Stop(EXIT_FAILED, f"stub failure at {phase}")
    if fault_at(a.stub_watchdog, phase) and fire_once(a.out, f"watchdog_{a.stub_watchdog}", fail_times(a)):
        say(f"LAT WATCHDOG (stub) above the cap of {a.cap_gb:g} GB; the process ends here, exit 9")
        raise Stop(EXIT_WATCHDOG, f"stub watchdog at {phase}")


class Clock:
    def __init__(self, fake=None, speed=1.0):
        self.fake = None
        if fake:
            f = dt.datetime.fromisoformat(fake)
            self.fake = f.replace(tzinfo=TZ) if f.tzinfo is None else f.astimezone(TZ)
        self.speed, self.m0 = float(speed or 1.0), time.monotonic()

    def now(self):
        if self.fake is None:
            return dt.datetime.now(TZ)
        return self.fake + dt.timedelta(seconds=(time.monotonic() - self.m0) * self.speed)


def parse_until(s):
    if not s:
        return None
    try:
        return dt.datetime.strptime(s, "%Y-%m-%dT%H:%M").replace(tzinfo=TZ)
    except ValueError:
        raise Refused(f"--until {s!r} is not YYYY-MM-DDTHH:MM (Europe/Berlin)")


def plan_for(build):
    for k, v in PLAN_S.items():
        if k in build.lower():
            return v
    return (75.0, 120.0)


def summary(a, items, ids, model_th, load_s, extra):
    s = [it["s"] for it in items]
    rec = {"build": a.build, "model": rel(a.model), "model_tree_hash": model_th, "n": len(items), "median_s": round(median(s), 3),
           "p90_s": round(p90(s), 3), "p90_rule": "sorted[min(n-1, int(0.9 n))] (scripts/m7_six_arm_rule.py)",
           "ctx_tok_median": median([it["ctx_tok"] for it in items if it.get("ctx_tok") is not None]),
           "ans_tok_median": median([it["ans_tok"] for it in items if it.get("ans_tok") is not None]),
           "rss_peak_gb": round(max(it["rss_gb"] for it in items), 3),
           "mx_peak_gb": round(max((it.get("mx_peak_gb") or 0.0) for it in items), 3),
           "load_s": load_s[0] if load_s else None, "loads_s": load_s, "prompts_ids_sha256": sha_json(ids),
           "ids": ids, "messages_match": sum(1 for it in items if it.get("messages_match")),
           "truncated": sum(1 for it in items if it.get("truncated")), "batch": 1, "script_sha256": script_sha(),
           "finished": iso()}
    rec.update(extra)
    return rec


def cmd_run(a):
    clock = Clock(a.fake_now, a.clock_speed)
    until = parse_until(a.until)
    out, done = Path(a.out), Path(str(a.out) + ".done")
    model = Path(a.model)
    pr = LI.read_json(a.prompts) if Path(a.prompts).exists() else None
    if pr and pr.get("stub"):              # a stub draw (draw --stub): rehearsals only
        if not a.stub:
            raise Refused(f"{rel(a.prompts)} is a stub draw; a real run needs the real draw")
        if not pr.get("ids") or pr.get("ids_sha256") != sha_json(pr["ids"]):
            raise Refused(f"{rel(a.prompts)}: its ids are not its ids_sha256")
        prompts, src_rows = pr, None
    elif a.stub and pr is None:
        prompts = {"ids": [f"stub-{i:02d}" for i in range(1, a.stub_n + 1)], "stub": True}
        src_rows = None
    else:
        prompts, src_rows = check_prompts(a.prompts)
    ids = list(prompts["ids"])
    n = len(ids)
    if done.exists():
        d = LI.read_json(done) or {}
        if d.get("prompts_ids_sha256") == sha_json(ids) and d.get("build") == a.build and d.get("model") == rel(model):
            say(f"LAT END build={a.build} median_s={d.get('median_s')} p90_s={d.get('p90_s')} (already done)")
            return EXIT_DONE
        raise Refused(f"{rel(done)} exists for another build, model or draw; not overwritten")
    items = read_items(out)
    other = [it.get("id") for it in items if it.get("id") not in ids or it.get("build") != a.build]
    if other:
        raise Refused(f"{rel(out)} holds items of other ids or builds (first {other[:3]}); write to a new file")
    have = {it["id"] for it in items}
    todo = [i for i in ids if i not in have]
    if not a.stub and not a.stub_generator and not (model / "config.json").is_file():
        raise Refused(f"{rel(model)} has no config.json")
    src = None
    if not a.stub:
        src = Source(src_rows, a.questions, a.terms)
        src.need(ids)
    if a.dry_run:
        per, load = plan_for(a.build)
        say(f"LAT DRY command: .venv/bin/python scripts/m8_latency.py run --build {a.build} --model {rel(model)} "
            f"--prompts {rel(a.prompts)} --out {rel(out)}" + (f" --until {a.until}" if a.until else ""))
        say(f"LAT DRY inputs: {n} prompts (ids sha256 {sha_json(ids)[:12]}), "
            + (f"rows {src.meta['rows_sha256'][:12]}, questions {src.meta['questions_sha256'][:12]}, terms "
               f"{src.meta['terms_sha256'][:12]}; " if src else "stub ids; ")
            + f"model {rel(model)}; batch 1 through ask (mlx, RE's options)")
        say(f"LAT DRY outputs: {rel(out)} ({len(have)} of {n} done), {rel(done)}")
        say(f"LAT DRY planned: load about {load:.0f} s (not timed) + {len(todo)} x about {per:.0f} s = about "
            f"{load + len(todo) * per:.0f} s (planning figures); nothing written, no model loaded")
        return EXIT_DONE
    out.parent.mkdir(parents=True, exist_ok=True)

    def on_term(signum, frame):
        raise Stop(EXIT_SIGTERM, "SIGTERM: stopped; the item in progress is not written")
    signal.signal(signal.SIGTERM, on_term)
    if not todo:
        return finish(a, out, done, ids, items, model, src)
    if until is not None and clock.now() >= until:
        say(f"LAT END rc=5 the clock is at or after --until {a.until}; nothing started")
        return EXIT_UNTIL
    say(f"LAT START build={a.build} n={n} todo={len(todo)} out={rel(out)} stub={int(a.stub)} stub_generator={int(a.stub_generator)}")
    root, how = guard_root()
    mx = None
    load_s = None
    if a.stub:
        stub_fault(a, "load")
        gen = None
        load_s = 0.0
    else:
        re_ = RE(model=None if a.stub_generator else model, verify=not a.stub_generator)
        t0 = time.monotonic()
        for k, i in enumerate(ids, 1):       # all drawn prompts, before the model is loaded (also loads retrieval)
            got = built_sha(re_, src, i)
            ok = got == src.want_sha(i)
            say(f"LAT CHECK i={k}/{n} id={i} messages_match={int(ok)}")
            if not ok and a.on_mismatch != "frozen":
                raise Refused(f"{i}: the messages ask() builds are not the frozen row's (sha256 {got[:12]} vs "
                              f"{src.want_sha(i)[:12]}): the frozen rows win (--on-mismatch frozen is the brief's fallback)")
        say(f"LAT CHECK n={n} seconds={time.monotonic() - t0:.1f}")
        t0 = time.monotonic()
        if a.stub_generator:
            gen = StandIn(model)
        else:
            from kafka_sre_rag.generators import MLXGenerator
            gen = MLXGenerator(str(model), None)
            import mlx.core as mx_
            mx = mx_
            start_watchdog(mx, a.cap_gb, a.mem_every_s, root)
        load_s = round(time.monotonic() - t0, 3)
        say(f"LAT LOAD build={a.build} load_s={load_s} rss_root={how}")
    loads = [x for x in (LI.read_json(str(out) + ".loads.json") or {}).get("loads_s", [])] + [load_s]
    LI.atomic_json(str(out) + ".loads.json", {"loads_s": loads, "build": a.build})
    last_mem = time.monotonic()
    for i in todo:
        if until is not None and clock.now() >= until:
            say(f"LAT END rc=5 --until {a.until} reached; {len(read_items(out))} of {n} done")
            return EXIT_UNTIL
        k = ids.index(i) + 1
        sampler = RssSampler(root)
        sampler.start()
        if mx is not None:
            mx.reset_peak_memory()
        extra = {}
        if a.stub:
            time.sleep(a.stub_step_s)
            s, ctx, ans = round(a.stub_step_s + 0.001 * k, 4), 1000 + k, 100 + k
            extra = {"stub": True}
        else:
            tg = Timed(gen, src.terms[i], src.want_sha(i), src.frozen[i], a.on_mismatch)
            t0 = time.monotonic()
            try:
                ans_ = re_.ask(src.question(i), tg)
            except Mismatch as e:
                sampler.stop()
                raise Refused(f"{i}: {e}")
            s = round(time.monotonic() - t0, 3)
            ctx, ans = tg.ctx_tok, tg.ans_tok
            extra = {"expand_s": round(ans_.timings["expand_s"], 3), "retrieve_s": round(ans_.timings["retrieve_s"], 3),
                     "answer_s": round(ans_.timings["answer_s"], 3), "exp_tok": tg.exp_tok, "exp_truncated": tg.exp_trunc,
                     "truncated": tg.trunc, "messages_sha256": tg.got_sha, "messages_match": tg.match}
            del ans_
        rss = round(sampler.stop(), 3)
        mxp = round(mx.get_peak_memory() / 1e9, 3) if mx is not None else None
        rec = {"id": i, "i": k, "build": a.build, "s": s, "ctx_tok": ctx, "ans_tok": ans, "rss_gb": rss, "mx_peak_gb": mxp,
               "t": iso(), **extra}
        append_item(out, rec)
        say(f"LAT ITEM build={a.build} i={k}/{n} id={i} s={s} ctx_tok={ctx} ans_tok={ans} rss_gb={rss} mx_peak_gb={mxp}")
        if a.stub:
            stub_fault(a, f"item:{k}")
            if a.stub_sigterm_at == k and fire_once(out, f"sigterm_{k}"):
                os.kill(os.getpid(), signal.SIGTERM)
                time.sleep(0.5)
        if time.monotonic() - last_mem >= a.mem_every_s and mx is None:
            last_mem = time.monotonic()
            say(f"LAT MEM rss_gb={tree_rss_kb(root) / 1048576:.2f} (no mlx)")
    if a.stub:
        stub_fault(a, "end")
    return finish(a, out, done, ids, read_items(out), model, src)


def finish(a, out, done, ids, items, model, src=None):
    by = {it["id"]: it for it in items}
    miss = [i for i in ids if i not in by]
    if miss:
        say(f"LAT END rc=1 {len(miss)} items missing")
        return EXIT_FAILED
    items = [by[i] for i in ids]
    th = LI.tree_hash(model)[0] if Path(model).is_dir() else "stub"
    loads = (LI.read_json(str(out) + ".loads.json") or {}).get("loads_s", [])
    extra = {"rss_root": "the guard's process tree (scripts/run_guarded.py), else this process", "items_file": rel(out),
             "items_sha256": LI.sha_file(out), "on_mismatch": a.on_mismatch,
             "generator": "stub" if a.stub else "stand-in (tests)" if a.stub_generator else "kafka_sre_rag MLXGenerator",
             "question_source": src.meta if src else None,
             "path": "kafka_sre_rag.pipeline.ask with RE's options (frozen, k6, default, reranker, lookup cards, fact entries); "
                     "call 1 timed on the model, the recorded terms handed on; call 2 checked against the frozen row"}
    if a.stub:
        extra["stub"] = True
    rec = summary(a, items, ids, th, loads, extra)
    LI.atomic_json(done, rec)
    say(f"LAT END build={a.build} median_s={rec['median_s']} p90_s={rec['p90_s']}")
    return EXIT_DONE


def start_watchdog(mx, cap_gb, every_s, root):
    cap = int(cap_gb * 1e9)

    def run():
        last = time.monotonic()
        while True:
            act = mx.get_active_memory()
            if act > cap:
                say(f"LAT WATCHDOG active_gb={act / 1e9:.2f} is above the cap of {cap_gb:g} GB; the process ends here on purpose, exit 9")
                os._exit(EXIT_WATCHDOG)
            if time.monotonic() - last >= every_s:
                last = time.monotonic()
                try:
                    rss = tree_rss_kb(root) / 1048576
                except (OSError, subprocess.SubprocessError):
                    rss = -1.0
                say(f"LAT MEM active_gb={act / 1e9:.2f} peak_gb={mx.get_peak_memory() / 1e9:.2f} rss_gb={rss:.2f}")
            time.sleep(0.1)
    threading.Thread(target=run, name="lat-watchdog", daemon=True).start()


# ---------------------------------------------------------------- check-source
def cmd_check_source(a):
    src = Source(a.rows, a.questions, a.terms)
    ids = [r["id"] for r in read_jsonl(ids_file(a.rows))]
    if a.ids != "all":
        ids = list((LI.read_json(a.ids) or {}).get("ids") or [])
    src.need(ids)
    re_ = RE(verify=True)
    t0 = time.monotonic()
    res = []
    for k, i in enumerate(ids, 1):
        got = built_sha(re_, src, i)
        ok = got == src.want_sha(i)
        res.append({"id": i, "match": ok, "built_sha256": got, "frozen_sha256": src.want_sha(i)})
        say(f"SOURCE i={k}/{len(ids)} id={i} match={int(ok)}")
    n_ok = sum(1 for r in res if r["match"])
    rec = {"n": len(res), "match": n_ok, "items": res, "source": src.meta, "seconds": round(time.monotonic() - t0, 1),
           "how": "kafka_sre_rag.pipeline.ask with RE's options and the recorded terms (no model); sha256 of the canonical JSON "
                  "of the messages against the frozen row", "script_sha256": script_sha(), "finished": iso()}
    if a.out:
        LI.atomic_json(a.out, rec)
    say(f"SOURCE END match={n_ok}/{len(res)}")
    return EXIT_DONE if n_ok == len(res) else EXIT_CHECK


# ---------------------------------------------------------------- the command line
class Parser(argparse.ArgumentParser):
    """Argument errors exit 6 (contract 1.1: refused, nothing written), not argparse's 2 (2 is a gate refusal in the chain)."""

    def error(self, message):
        self.print_usage(sys.stderr)
        sys.stderr.write(f"{self.prog}: error: {message} (exit 6)\n")
        sys.exit(6)


def main(argv=None):
    ap = Parser(description=__doc__.split("\n\n")[0], formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    d = sub.add_parser("draw")
    d.add_argument("--rows", default=None, help="the development rows (required, except with --stub)")
    d.add_argument("--stub", action="store_true", help="write a stub draw (synthetic ids, marked stub) for rehearsals")
    d.add_argument("--out", required=True)
    d.add_argument("--seed", type=int, default=SEED)
    d.add_argument("--n", type=int, default=N)
    d.add_argument("--write", action="store_true")
    r = sub.add_parser("run")
    r.add_argument("--build", required=True)
    r.add_argument("--model", required=True)
    r.add_argument("--prompts", required=True)
    r.add_argument("--out", required=True)
    r.add_argument("--questions", default=str(QUESTIONS))
    r.add_argument("--terms", default=str(TERMS))
    r.add_argument("--until", default=None)
    r.add_argument("--cap-gb", type=float, default=CAP_GB)
    r.add_argument("--on-mismatch", choices=("refuse", "frozen"), default="refuse")
    r.add_argument("--mem-every-s", type=float, default=60.0, help=argparse.SUPPRESS)
    r.add_argument("--dry-run", action="store_true")
    r.add_argument("--fake-now", default=None)
    r.add_argument("--clock-speed", type=float, default=1.0)
    r.add_argument("--stub", action="store_true")
    r.add_argument("--stub-generator", action="store_true", help="the real ask pipeline with a stand-in model (tests)")
    r.add_argument("--stub-n", type=int, default=N)
    r.add_argument("--stub-step-s", type=float, default=0.0)
    r.add_argument("--stub-fail", default=None, help="load | item:K | end")
    r.add_argument("--stub-watchdog", default=None, help="load | item:K | end")
    r.add_argument("--stub-sigterm-at", type=int, default=None)
    r.add_argument("--stub-fail-times", type=int, default=None,
                   help="--stub-fail and --stub-watchdog fire on the first N runs (default: M8_STUB_FAIL_TIMES, else 1)")
    c = sub.add_parser("check-source")
    c.add_argument("--rows", required=True)
    c.add_argument("--questions", default=str(QUESTIONS))
    c.add_argument("--terms", default=str(TERMS))
    c.add_argument("--ids", default="all", help="all, or a prompts file (its ids)")
    c.add_argument("--out", default=None)
    a = ap.parse_args(argv)
    if getattr(a, "model", None):          # a `~/...` path from a command builder: no shell expands it in an argv list
        a.model = os.path.expanduser(a.model)
    try:
        if a.cmd == "draw":
            return cmd_draw(a)
        if a.cmd == "check-source":
            return cmd_check_source(a)
        return cmd_run(a)
    except Refused as e:
        say(f"LAT REFUSED (exit 6): {e}")
        return EXIT_INPUTS
    except Stop as e:
        say(f"LAT END rc={e.code} {e.why}")
        return e.code


if __name__ == "__main__":
    sys.exit(main())
