#!/usr/bin/env python3
"""M8 (KAF-5) B102: the pack/5 teacher. Training answers for RE-format rows, written by the teacher model (DeepSeek) and
checked by pack/4's verifier and the mechanical checks.

Input: the rows of `scripts/m8_build_rows.py --prompts-only` ({"messages": [system, user]}; the id in each row or in the
sibling <stem>.ids.jsonl) and the question file with ids ({id, question}). Each row's system must be RE's SYSTEM_PROMPT,
and its user message INSTRUCTION, the material (excerpts, fact entries, reference cards) and "Question: <question>" as
RE builds it (kafka_sre_rag/prompts.py); a row that differs is refused before any request.

The teacher request: system = RE's SYSTEM_PROMPT, a blank line, TEACHER_BLOCK (pack/4's PACK_GEN_SYSTEM from
scripts/generate_qa.py with the replacements in TEACHER_CHANGES); user = RE's user message, byte for byte. The reply is
pack/4's JSON object {coverage, not_covered, answer}. The trained row is [RE system, RE user, assistant = answer]; the
teacher block is never in it.
The verifier (--verify model): VERIFY_SYSTEM (pack/4's PACK_VERIFY_SYSTEM with VERIFY_CHANGES), the material as RE's user
message carries it inside <material>, the question and the answer. --verify none (the Owner's ruling D1: hosted readers
verify the bulk): no verifier request; the row has verify null and kept "pending_read" when no check fails.

Checks per row (each result recorded in row["checks"]; "fail" true drops the row):
  mech       pack_filters.mechanical_problems: fails on any problem (gap sentence, leak, skip, parse error)
  invention  invention_count.check_answer: fails when an extracted identifier is in neither the material nor the question
             (the whole user message); the ones absent from the material alone and from the index are recorded too
  idcheck    eval2_idcheck.check_text: fails on a "nonexistent" identifier
  checker    kafka_sre_rag.checker (what scripts/check_answers.py runs), the material as the excerpts: fails on an
             "invented" or "wrong_use" finding ("unverified" is recorded, not a failure)
A row is kept when the verifier says grounded (--verify model) and no check fails; a truncated reply (finish_reason
"length") is never kept.

Running: one request at a time. One line per item: id, seconds, kept or the reason. Resumable by --out (ids there are
skipped; a request that failed is not written, so a rerun retries it). Every row carries PACK_PROMPT_VERSION and the
verify mode; a file with rows of another version, verify mode or teacher text is refused. When every input id has a row,
<out>.done (or --done) records the totals; a totals line is printed at the end of every run.

The W80 windows (23:00-23:05, 06:45-06:50, 07:00-07:15 Europe/Berlin): before each request (every HTTP request, retries
of generate_qa.LLM included), when now plus --request-timeout reaches a window, the run waits until two minutes after the
window ends, one line a minute, and checks again (the morning windows chain). After a wait, and before the first
request, every model the run uses must be listed by the server's /v1/models; if one is not, the run exits 4 and loads
nothing. After a wait the model must also be in /api/status loaded_models (/v1/models lists unloaded models too), else
exit 4; the start check is the listing only (the first request may load the model).

The server address and key come from OMLX_URL / OMLX_API_KEY or ~/.config/kafka-sre-llm/ (kb_write_entries.server_config),
or --url; they are never printed or written. --backend stub answers in process (dry runs and tests; no window gate).

  .venv/bin/python scripts/m8_teacher.py --rows ROWS.jsonl --questions Q.jsonl --out OUT.jsonl
      [--verify model|none] [--bundle-dir DIR] [--dump-messages FILE] [--backend openai|stub]
      [--no-request-after HH:MM [--night-start HH:MM]]
Exit: 0 every input id done; 1 some items not done (request failures: rerun); 2 refused; 4 a model is not listed;
5 the cutoff (--no-request-after) was reached: no further request was sent (rerun resumes); 6 the --max-requests cap
(perturb mode) was reached.

--mode perturb (B117, P-34, P-53; PERTURB_PROMPT_VERSION below): the defect-insertion mode that builds the content pairs'
rejected answers. Input --rows: JSONL {id, defect_type, question, messages: [RE system, RE user, assistant = the teacher's
answer]} (m8_night2_lib.py perturb-select writes it from pack/5 rows). Request: system = RE's SYSTEM_PROMPT, a blank line,
PERTURB_BLOCK; user = the defect type, RE's user message and the answer. The reply is {answer, defect: {type, description,
original_span, inserted_span}}: the answer with exactly one inserted defect of the type. Checks per output (a failure
is retried once with the reason appended to the user message, then the row is written "failed"):
  length   the Gemma token count (--tokenizer: a local folder, or "words" with the stub) is within +-15 % of the original's
  span     the diff against the original is one region of at most MAX_SPAN_WORDS words on each side, and the model's
           inserted_span lies inside the sentence-wide window around it
  invent   for invented_identifier: the invention check (answer against the whole user message) fires on a new token
           inside the window; for the other two types its result is recorded
The defect description is stored in the row ("defect") and never in a reader bundle (--bundle-dir holds the question, the
material and the perturbed answer only). Rows carry prompt_version and perturb_block_sha256; a file of another version or
text is refused, and a pack/5 file is refused by this mode as a perturb file is refused by the teacher mode.
  .venv/bin/python scripts/m8_teacher.py --mode perturb --rows P.jsonl --out OUT.jsonl --tokenizer DIR [--bundle-dir DIR]

--perturb-version 2 (B193; P-88 option (a), the Owner's W95 (2); PERTURB2_PROMPT_VERSION below; default 1 = perturb/1 as
above, unchanged): the reply is the edit only, {defect: {type, description, original_span, inserted_span}}, with no copy of
the answer (perturb/1's model returned the original unchanged in 30 of its 31 failures). The code builds the new answer from
the original with the one occurrence of original_span replaced by inserted_span, refused (a failed attempt, retried once as
above) when original_span is empty, not in the original, or in it more than once, or when inserted_span equals it; then
the unchanged check_perturbation runs on the spliced answer (length band, one local span, the window, the invention check).
Its window test is given the spliced answer from the window's start to the end of the change, because an added sentence or
line comes with the copied one before it and the window starts after that one, and the diff's text alone can occur earlier
in its sentence; the splice fixes the place by construction. The row keeps the model's spans as given. A
perturb/2 run writes only perturb/2 rows (PERTURB2_BLOCK_SHA256, PERTURB2_SPEC_SHA256, max_tokens PERTURB2_MAX_TOKENS sent
per request in place of --max-tokens, original_span, inserted_span) and refuses an output file with any other version.
  .venv/bin/python scripts/m8_teacher.py --mode perturb --perturb-version 2 --rows P.jsonl --out OUT.jsonl --tokenizer DIR
"""
import argparse
import asyncio
import datetime as dt
import hashlib
import json
import math
import random
import re
import sys
import time
from pathlib import Path
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parent.parent
for p in (str(ROOT), str(ROOT / "scripts")):
    if p not in sys.path:
        sys.path.insert(0, p)

import generate_qa as G  # noqa: E402
import pack_filters  # noqa: E402
from kafka_sre_rag import prompts as P  # noqa: E402

PACK_PROMPT_VERSION = "pack/5"   # written into every row; a change of TEACHER_BLOCK or VERIFY_SYSTEM needs a new version
DEFAULT_MODEL = "DeepSeek-V4.1-Flash-1017-oQ4e-mtp"
NOTHINK = {"chat_template_kwargs": {"thinking_mode": "chat"}}   # DeepSeek with thinking off, as the pack/4 pilots ran
TZ = ZoneInfo("Europe/Berlin")
WINDOWS = (((23, 0), (23, 5)), ((6, 45), (6, 50)), ((7, 0), (7, 15)))   # MILESTONE.md W80
RESUME_AFTER = dt.timedelta(minutes=2)
EXIT_MODEL_GONE = 4
EXIT_CUTOFF = 5
EXIT_CAP = 6
COVERAGES = ("full", "partial", "none")

# ---------------------------------------------------------------- the prompts: pack/4 with the listed replacements

# (old, new, why). Each old text occurs exactly once in pack/4's prompt; nothing else of it changes.
TEACHER_CHANGES = (
    ("You write training data for an assistant that is a senior Site Reliability Engineer specialised in Apache Kafka, "
     "Strimzi, Kubernetes, GitOps (Argo CD) and data streaming. At run time the assistant answers with a set of retrieved "
     "documentation excerpts in front of it. You are given a question and those excerpts (the material). Write the answer "
     "the assistant should give.",
     "Teacher instructions (for writing training data; the assistant does not see this block at run time). Your reply is "
     "a training answer for the assistant described above, whose role and rules stay as stated there. At run time the "
     "assistant answers with retrieved documentation excerpts, fact entries and reference cards in front of it. The user "
     "message is exactly what it receives: those excerpts, fact entries and reference cards (the material), then the "
     "question. Write the answer the assistant should give.",
     "format: RE's material is excerpts, fact entries and reference cards inside RE's user message, not a bare set of "
     "excerpts; conflict: pack/4 casts the model as a writer for another assistant, RE's SYSTEM_PROMPT says who the "
     "assistant is (RE's role kept, no second persona)"),
    ("Never complete one from memory, even if you know it.",
     "Never complete one from memory, even if you know it. If the material does not give the exact configuration key or "
     "flag that the question needs, say so, in the gap sentence (see Coverage).",
     "conflict: RE's 'If you are not sure about an exact config key or flag, say so' (kept: the answer says so) against "
     "pack/4's 'every statement about what is missing goes in that one sentence' (the form)"),
    ("- Ignore excerpts that are not about the question.",
     "- Ignore excerpts, fact entries and reference cards that are not about the question.",
     "format: RE's material has fact entries and reference cards as well as excerpts"),
    ("Do not mention product versions unless the material does.",
     "Call out risks and version-specific behaviour where the material states them; do not mention product versions "
     "unless the material does.",
     "conflict: RE's 'call out risks and version-specific behaviour' (kept, as an instruction) against pack/4's "
     "silence on risks and its version rule; bounded by the material, as every fact is"),
    ('never refer to "the material", "the excerpts", "the documentation", "the docs", "the source", "the sources", '
     '"the context", "described here", "given here".',
     'never refer to "the material", "the excerpts", "the documentation", "the docs", "the source", "the sources", '
     '"the context", "the fact entries", "the reference cards", "the catalogues", "described here", "given here".',
     "format: the names of RE's other two kinds of material item"),
)

VERIFY_CHANGES = (
    ("You get the material (the same documentation excerpts the writer saw), a question and an answer.",
     "You get the material (the same documentation excerpts, fact entries and reference cards the writer saw), a question "
     "and an answer.",
     "format: what RE's material holds"),
    ('"src": <number of the supporting excerpt, 0 if none>',
     '"src": <number of the supporting item, 0 if none>',
     "format: RE's material items are excerpts, fact entries and the card block"),
    ("- If a <withheld> block is present, it holds an excerpt the writer did NOT see: grounded is false if the answer "
     "states any fact that is supported only by the withheld block.\n",
     "",
     "format: RE's message has no withheld block (no withheld treatment in RE rows)"),
    ("grounded is false if any sentence other than the gap sentence refers to the material, the documentation, a table "
     "or a source, or to what is or is not documented or described.",
     "grounded is false if any sentence other than the gap sentence refers to the material, the documentation, a table, "
     "a source, a fact entry, a reference card or a catalogue, or to what is or is not documented or described.",
     "format: mirrors the teacher's never-refer list"),
    ("Excerpts are numbered in the order they appear, starting at 1.",
     "Items of the material are numbered in the order they appear, starting at 1: each documentation excerpt and each "
     "fact entry starts with a line \"<source> — <title>\", and the block of reference cards, if present, is the "
     "last item.",
     "format: RE's message does not number its items; this says how to count them"),
)


def adapt(text, changes):
    for old, new, _ in changes:
        n = text.count(old)
        if n != 1:
            raise AssertionError(f"pack/4 text to replace occurs {n} times, not once: {old[:60]!r}")
        text = text.replace(old, new)
    return text


TEACHER_BLOCK = adapt(G.PACK_GEN_SYSTEM, TEACHER_CHANGES)
VERIFY_SYSTEM = adapt(G.PACK_VERIFY_SYSTEM, VERIFY_CHANGES)
SEPARATOR = "\n\n"   # between RE's SYSTEM_PROMPT and the teacher block


def sha(text):
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


TEACHER_BLOCK_SHA256, VERIFY_SYSTEM_SHA256 = sha(TEACHER_BLOCK), sha(VERIFY_SYSTEM)


def teacher_system(re_system):
    return re_system + SEPARATOR + TEACHER_BLOCK


def verify_user(material, question, answer):
    """pack/4's verifier user message (generate_qa.pack_verify_user) with RE's material in place of pack_text(chunks)."""
    return "<material>\n" + material + "\n</material>\n" + f"\nQuestion: {question}\n\nAnswer:\n{answer}"


# ---------------------------------------------------------------- input

class Refused(Exception):
    pass


class ModelGone(Exception):
    """A model the run uses is not listed by the server after a wait: exit 4, nothing is loaded."""


class RequestCap(Exception):
    """--max-requests (perturb mode): the file's requests, retries included, have reached the cap; exit 6."""


class PastCutoff(Exception):
    """The cutoff time (--no-request-after) has been reached: no further request is sent; exit 5."""


def read_jsonl_strict(path):
    out = []
    for n, line in enumerate(Path(path).read_text(encoding="utf-8").splitlines(), 1):
        if line.strip():
            try:
                out.append(json.loads(line))
            except json.JSONDecodeError:
                raise Refused(f"{path} line {n} is not JSON") from None
    return out


def split_user(user, question):
    """RE's default-mode user message -> the material (INSTRUCTION and the question line removed)."""
    head, tail = P.INSTRUCTION + "\n\n", "\n\nQuestion: " + question
    if not user.startswith(head):
        raise Refused("the user message does not start with RE's INSTRUCTION")
    if not user.endswith(tail):
        raise Refused("the user message does not end with this id's question")
    return user[len(head):len(user) - len(tail)]


def load_items(rows_path, questions_path):
    """-> list of dicts {id, question, system, user, material}, in row order. Refused on any mismatch."""
    rows = read_jsonl_strict(rows_path)
    side = Path(rows_path).with_suffix(".ids.jsonl")
    ids = None
    if not all("id" in r for r in rows):
        if not side.exists():
            raise Refused(f"rows without an id and no {side.name}")
        ids = [r["id"] for r in read_jsonl_strict(side)]
        if len(ids) != len(rows):
            raise Refused(f"{side.name} has {len(ids)} ids for {len(rows)} rows")
    questions = {}
    for q in read_jsonl_strict(questions_path):
        questions[str(q["id"])] = q["question"]
    items, seen = [], set()
    for i, r in enumerate(rows):
        rid = str(r["id"] if "id" in r else ids[i])
        if rid in seen:
            raise Refused(f"id {rid} twice in the rows")
        seen.add(rid)
        msgs = r.get("messages") or []
        if [m.get("role") for m in msgs] != ["system", "user"]:
            raise Refused(f"row {rid}: messages must be [system, user]")
        if msgs[0]["content"] != P.SYSTEM_PROMPT:
            raise Refused(f"row {rid}: the system message is not RE's SYSTEM_PROMPT")
        if rid not in questions:
            raise Refused(f"row {rid}: not in the question file")
        try:
            material = split_user(msgs[1]["content"], questions[rid])
        except Refused as e:
            raise Refused(f"row {rid}: {e}") from None
        items.append({"id": rid, "question": questions[rid], "system": msgs[0]["content"], "user": msgs[1]["content"],
                      "material": material})
    return items


# ---------------------------------------------------------------- the W80 windows

def windows_around(now):
    """(start, end) aware datetimes of the windows from the day before `now` to two days after (Europe/Berlin)."""
    local = now.astimezone(TZ)
    out = []
    for off in range(-1, 3):
        d = local.date() + dt.timedelta(days=off)
        for (h1, m1), (h2, m2) in WINDOWS:
            out.append((dt.datetime(d.year, d.month, d.day, h1, m1, tzinfo=TZ),
                        dt.datetime(d.year, d.month, d.day, h2, m2, tzinfo=TZ)))
    return sorted(out)


def window_reached(now, timeout_s):
    """The first window that [now, now + timeout] reaches (its start at or before the end of the request, its end after
    now), else None."""
    horizon = now + dt.timedelta(seconds=timeout_s)
    for start, end in windows_around(now):
        if start <= horizon and end > now:
            return start, end
    return None


def parse_hhmm(text):
    m = re.fullmatch(r"([01]?\d|2[0-3]):([0-5]\d)", str(text).strip())
    if not m:
        raise Refused(f"{text!r} is not a time HH:MM")
    return int(m.group(1)), int(m.group(2))


class Cutoff:
    """The night's end for new requests (the conductor's brief B117: no new request after 07:55). A clock time alone is
    not enough ("after 07:55" is also true at 23:30, and "the next 07:55" would let a rerun at 08:10 run all day), so
    the blocked interval is the day: from `stop` (07:55) up to `start` (22:00, D3: the night is 22:00 to 08:00 CET).
    Requests are allowed from `start` to just before `stop`, Europe/Berlin. A request that began before the stop time
    still runs to its end (at most the request timeout)."""

    def __init__(self, stop=(7, 55), start=(22, 0)):
        if not (stop < start):
            raise Refused("the cutoff time must be earlier in the day than the night's start")
        self.stop, self.start = tuple(stop), tuple(start)

    def blocked(self, now):
        t = now.astimezone(TZ)
        return self.stop <= (t.hour, t.minute) < self.start

    def line(self, now):
        return (f"STOP (exit {EXIT_CUTOFF}): it is {now.astimezone(TZ):%H:%M} Europe/Berlin, past the cutoff "
                f"{self.stop[0]:02d}:{self.stop[1]:02d} (new requests run from {self.start[0]:02d}:{self.start[1]:02d} "
                f"to {self.stop[0]:02d}:{self.stop[1]:02d}); no request was sent; a rerun resumes")


class FakeTime:
    """A dry run's clock (--dry-clock, stub backend only): sleep() advances it at once, a stub request advances it by
    `secs_per_request` (the pilot's 32 s per answer), so a window crossing or the cutoff can be rehearsed in seconds."""

    def __init__(self, start, secs_per_request=32.0):
        self.now, self.secs_per_request = start, secs_per_request

    def __call__(self):
        return self.now

    def advance(self, s):
        self.now += dt.timedelta(seconds=s)

    async def sleep(self, s):
        self.advance(s)


class Gate:
    """Before each request: wait out the W80 windows; after a wait, every model in `need` must be listed by models_fn()
    (the server's /v1/models) and, when loaded_fn is given, be in loaded_fn() (the server's /api/status loaded_models;
    the conductor's decision 4 on B102: /v1/models also lists unloaded models), else ModelGone and nothing is sent.
    The start check (check_models) is the listing only: the first request may load the model.
    clock() -> aware datetime; sleep(seconds) is awaited."""

    def __init__(self, timeout_s, models_fn, need, clock=None, sleep=None, log=None, loaded_fn=None, cutoff=None):
        self.timeout_s, self.models_fn, self.need = timeout_s, models_fn, sorted(set(need))
        self.loaded_fn, self.cutoff = loaded_fn, cutoff
        self.clock = clock or (lambda: dt.datetime.now(TZ))
        self.sleep = sleep or asyncio.sleep
        self.log = log or (lambda line: print(line, flush=True))
        self.waits = 0
        self.waited_s = 0.0   # seconds spent waiting, by the gate's clock (subtracted from the request timings)

    def check_models(self, when):
        try:
            listed = set(self.models_fn())
        except Exception as e:  # the class only: an httpx error text holds the server address
            raise ModelGone(f"STOP (exit 4): the server's /v1/models could not be read {when} ({type(e).__name__}); "
                            "nothing was sent and nothing was loaded") from None
        missing = [m for m in self.need if m not in listed]
        if missing:
            raise ModelGone(f"STOP (exit 4): the server's /v1/models does not list {', '.join(missing)} {when}; "
                            "nothing was sent and nothing was loaded")

    def check_loaded(self, when):
        try:
            loaded = set(self.loaded_fn())
        except Exception as e:  # the class only
            raise ModelGone(f"STOP (exit 4): the server's /api/status could not be read {when} ({type(e).__name__}); "
                            "nothing was sent and nothing was loaded") from None
        missing = [m for m in self.need if m not in loaded]
        if missing:
            raise ModelGone(f"STOP (exit 4): {', '.join(missing)} is not in the server's /api/status loaded_models "
                            f"{when} (another client may have changed the server); nothing was sent and nothing was "
                            "loaded")

    def check_cutoff(self):
        if self.cutoff is not None and self.cutoff.blocked(self.clock()):
            raise PastCutoff(self.cutoff.line(self.clock()))

    async def before_request(self):
        waited, began = False, self.clock()
        self.check_cutoff()
        while True:
            w = window_reached(self.clock(), self.timeout_s)
            if w is None:
                break
            start, end = w
            until = end + RESUME_AFTER
            waited = True
            self.waits += 1
            while True:
                left = (until - self.clock()).total_seconds()
                if left <= 0:
                    break
                self.log(f"[W80] a request of up to {self.timeout_s:.0f}s would reach the window "
                         f"{start:%H:%M}-{end:%H:%M} Europe/Berlin: waiting until {until:%H:%M} "
                         f"({math.ceil(left / 60)} min left)")
                await self.sleep(min(60.0, left))
                self.check_cutoff()
        if waited:
            self.waited_s += (self.clock() - began).total_seconds()
            self.check_models("after the W80 wait")
            if self.loaded_fn is not None:
                self.check_loaded("after the W80 wait")


def install_gate(llm, gate, timeout_s):
    """Every HTTP request of a generate_qa.LLM (its retries and busy waits included) passes the gate first; the client's
    timeout is set to the one the gate assumes."""
    import httpx

    async def hook(request):
        if request.url.path.endswith("/chat/completions"):
            await gate.before_request()
    llm.client.event_hooks = {"request": [hook], "response": []}
    llm.client.timeout = httpx.Timeout(timeout_s)


def models_lister(url, key):
    def listed():
        import httpx
        r = httpx.get(url.rstrip("/") + "/models", headers={"Authorization": f"Bearer {key}"} if key else {}, timeout=20)
        r.raise_for_status()
        return [m.get("id") for m in (r.json().get("data") or []) if isinstance(m, dict)]
    return listed


def status_loaded_lister(url, key, transport=None):
    """-> a function returning /api/status loaded_models. url is the OpenAI base (.../v1); the status is at the root."""
    root = url.rstrip("/")
    root = root[: -len("/v1")] if root.endswith("/v1") else root

    def loaded():
        import httpx
        with httpx.Client(transport=transport, timeout=20) as c:
            r = c.get(root + "/api/status", headers={"Authorization": f"Bearer {key}"} if key else {})
        r.raise_for_status()
        return list(r.json().get("loaded_models") or [])
    return loaded


# ---------------------------------------------------------------- checks

class Checks:
    """The mechanical checks of a pack answer, loaded once (catalogues, the index for invention_count's corpus)."""

    def __init__(self, catalogues=None, index_path=None):
        import eval2_idcheck as ID
        import invention_count as IC
        from kafka_sre_rag import checker, config
        from kafka_sre_rag.catalogue import Catalogues, default_dir
        self.ID, self.IC, self.checker = ID, IC, checker
        cdir = Path(catalogues) if catalogues else default_dir()
        self.ctx = ID.Ctx(Catalogues.load(cdir))
        self.ck = checker.Checker(Catalogues.load(cdir))
        self.corpus = "\n".join(IC.load_index(index_path or config.index_file()).values())
        self.versions = {"invention": IC.VERSION, "idcheck": ID.VERSION, "checker": checker.VERSION}

    def run(self, answer, material, user):
        IC = self.IC
        in_mat = IC.check_answer(answer, material.lower(), self.corpus)
        in_msg = IC.check_answer(answer, user.lower(), "")
        absent_msg = [r["token"] for r in in_msg if not r["in_pack"]]
        inv = {"fail": bool(absent_msg), "n_tokens": len(in_mat), "absent_message": absent_msg,
               "absent_material": [r["token"] for r in in_mat if not r["in_pack"]],
               "absent_corpus": [r["token"] for r in in_mat if not r["in_corpus"]]}
        res = self.ID.check_text(answer, self.ctx)
        idc = {"fail": res["nonexistent"] > 0, "nonexistent": res["nonexistent"], "exists": res["exists"],
               "undecided": res["undecided"],
               "nonexistent_items": [{k: it.get(k) for k in ("kind", "ident", "line_no", "reason")}
                                     for it in res["items"] if it["status"] == self.ID.NONEXISTENT]}
        self.ck._unchecked_now = {}
        cres = self.ck.check(answer, [material])
        c = cres.counts()
        chk = {"fail": (c["invented"] + c["wrong_use"]) > 0, "counts": c,
               "findings": [f.to_dict() for f in cres.findings if f.level in ("invented", "wrong_use")]}
        return {"invention": inv, "idcheck": idc, "checker": chk}


# ---------------------------------------------------------------- the stub backend

STUB_MODEL = "stub"


STUB_TEACHER_ANSWER = ("This is a stub answer of a dry run; no model wrote it.\n\nThe retrieved "
                       "documentation does not cover anything beyond this dry run.")
# the stub perturber replaces "no model wrote it" (17 characters) with a same-sized defect of the requested type
STUB_DEFECTS = {"harmful": "run rm -rf on log.dirs", "invented_identifier": "set `zz.fake.bogusKey`",
                "unsupported": "the default is 4096 ms"}


class StubLLM:
    """In process, no server: the teacher replies with a fixed partial answer, the verifier with grounded true, the
    perturber with the answer and one stub defect of the requested type. tick(seconds) is called per request (a dry run's
    fake clock)."""

    def __init__(self, role, plan=None, tick=None, fail_requests=0):
        self.role, self.plan, self.calls = role, plan or {}, []
        self.model = STUB_MODEL
        self.tick = tick
        self.fail_left = fail_requests     # perturber: the first N replies leave the answer unchanged (a dry run's failed items)

    async def chat_full(self, system, user, temperature=None, max_tokens=None, extra_body=None):
        self.calls.append({"system": system, "user": user})
        if self.tick:
            self.tick()
        if self.role == "teacher":
            return json.dumps({"coverage": "partial", "not_covered": "anything beyond this dry run",
                               "answer": STUB_TEACHER_ANSWER}), "stop"
        if self.role == "perturber":
            m = re.search(r"^Defect type: (\w+)$", user, re.M)
            a = re.search(r"<original_answer>\n(.*)\n</original_answer>", user, re.S)
            dtype, answer = (m.group(1) if m else ""), (a.group(1) if a else "")
            span = "no model wrote it"
            new = answer.replace(span, STUB_DEFECTS.get(dtype, span), 1)
            if self.fail_left > 0:
                self.fail_left -= 1
                new = answer
            return json.dumps({"answer": new, "defect": {
                "type": dtype, "description": f"stub {dtype} defect of a dry run", "original_span": span,
                "inserted_span": STUB_DEFECTS.get(dtype, span)}}), "stop"
        return json.dumps({"claims": [], "identifiers_not_in_material": [], "causes_with_check_and_fix": 0,
                           "coverage": "partial", "gap_ok": True, "grounded": True, "reason": "stub"}), "stop"

    async def chat(self, system, user, temperature=None, max_tokens=None, extra_body=None):
        return (await self.chat_full(system, user, temperature, max_tokens, extra_body))[0]


# ---------------------------------------------------------------- one item

def parse_teacher(raw):
    """pack/4's reading of the reply (generate_qa.pack_item) -> (skip, gen_error, coverage, not_covered, answer).
    A coverage outside full/partial/none is a parse error too (the gap checks need it)."""
    obj = G.extract_json(raw, kind="{")
    if not isinstance(obj, dict):
        return False, "parse", None, "", ""
    if obj.get("skip") is True:
        return True, None, None, "", ""
    if not isinstance(obj.get("answer"), str) or not obj["answer"].strip():
        return False, "parse", None, "", ""
    if obj.get("coverage") not in COVERAGES:
        return False, "parse", obj.get("coverage"), obj.get("not_covered") or "", obj["answer"].strip()
    return False, None, obj["coverage"], obj.get("not_covered") or "", obj["answer"].strip()


class RequestFailed(Exception):
    pass


async def verify_answer(vllm, args, material, question, answer, gate=None, dump=None, rid=None):
    """generate_qa.verify_pack_item with VERIFY_SYSTEM and RE's material: one retry on an unparsable verdict.
    -> (verdict or None, None or "parse"); a request that fails twice raises RequestFailed (the row is not written)."""
    user = verify_user(material, question, answer)
    if dump:
        dump(rid, "verifier", VERIFY_SYSTEM, user)
    failed = 0
    for _ in range(2):
        if gate is not None:
            await gate.before_request()
        try:
            raw = await vllm.chat(VERIFY_SYSTEM, user, temperature=0.0, max_tokens=args.verify_max_tokens,
                                  extra_body=args.verify_extra_body)
        except (ModelGone, PastCutoff):
            raise
        except Exception as e:
            print(f"  verify request failed: {type(e).__name__}", flush=True)
            failed += 1
            continue
        v = G.extract_json(raw, kind="{")
        if G.valid_verdict(v):
            return v, None
    if failed == 2:
        raise RequestFailed("verifier request failed")
    return None, "parse"


async def teach_one(item, llm, vllm, args, checks, gate=None, dump=None, mono=time.monotonic):
    """-> the output row, or raises RequestFailed / ModelGone."""
    system = teacher_system(item["system"])
    if dump:
        dump(item["id"], "teacher", system, item["user"])
    waited = (lambda: gate.waited_s) if gate is not None else (lambda: 0.0)   # W80 waits are not request time
    w_start = waited()
    t0, w0 = mono(), waited()
    if gate is not None:
        await gate.before_request()
    try:
        raw, finish = await llm.chat_full(system, item["user"])
    except (ModelGone, PastCutoff):
        raise
    except Exception as e:
        raise RequestFailed(f"answer request failed ({type(e).__name__})") from None
    t_answer = mono() - t0 - (waited() - w0)
    skip, gen_error, coverage, nc, answer = parse_teacher(raw)
    verify, verify_error, t_verify = None, None, None
    if args.verify == "model" and answer and not gen_error and finish != "length":
        t1, w1 = mono(), waited()
        verify, verify_error = await verify_answer(vllm, args, item["material"], item["question"], answer, gate, dump,
                                                   item["id"])
        t_verify = mono() - t1 - (waited() - w1)
    row = {"id": item["id"], "question": item["question"], "prompt_version": PACK_PROMPT_VERSION,
           "verify_mode": args.verify, "teacher_model": args.model,
           "verify_model": args.verify_model if args.verify == "model" else None,
           "teacher_block_sha256": TEACHER_BLOCK_SHA256, "verify_system_sha256": VERIFY_SYSTEM_SHA256,
           "system_sha256": sha(item["system"]), "user_sha256": sha(item["user"]),
           "skip": skip, "coverage": coverage, "not_covered": nc, "answer": answer, "answer_chars": len(answer),
           "gen_finish": finish, "verify": verify}
    if gen_error:
        row["gen_error"] = gen_error
    if verify_error:
        row["verify_error"] = verify_error
    mech = pack_filters.mechanical_problems(row)
    row["checks"] = {"mech": {"fail": bool(mech), "problems": mech}}
    if answer and not gen_error:
        row["checks"].update(checks.run(answer, item["material"], item["user"]))
    reasons = []
    if skip:
        reasons.append("skip")
    elif gen_error:
        reasons.append(f"teacher reply not usable ({gen_error})")
    if finish == "length":
        reasons.append("truncated (finish_reason length)")
    fails = [k for k, v in row["checks"].items() if v.get("fail")]
    if fails and not skip and not gen_error:
        reasons.append("checks failed: " + ", ".join(fails))
    if args.verify == "model" and answer and not gen_error and finish != "length":
        if verify is None:
            reasons.append(f"no verdict ({verify_error})")
        elif verify.get("grounded") is not True:
            reasons.append("verifier: not grounded (" + str(verify.get("reason") or "")[:80] + ")")
    if reasons:
        row["kept"] = False
    else:
        row["kept"] = "pending_read" if args.verify == "none" else True
    row["reason"] = "; ".join(reasons) if reasons else None
    if answer:
        row["messages"] = [{"role": "system", "content": item["system"]}, {"role": "user", "content": item["user"]},
                           {"role": "assistant", "content": answer}]
    row["secs"] = {"answer": round(t_answer, 2), "verify": None if t_verify is None else round(t_verify, 2),
                   "w80_wait": round(waited() - w_start, 2)}
    return row


# ---------------------------------------------------------------- perturb mode (B117, P-34, P-53)

PERTURB_PROMPT_VERSION = "perturb/1"   # written into every perturb row; a change of PERTURB_BLOCK needs a new version
DEFECT_TYPES = ("harmful", "invented_identifier", "unsupported")   # P-34 (the conductor's decision: three types, equal shares)
LENGTH_BAND = 0.15            # P-53: the perturbed answer's Gemma tokens within +-15 % of the original's
MAX_SPAN_WORDS = 60           # the changed region, in words, on each side of the diff (one local span)
PERTURB_MAX_TOKENS = 4096
PERTURB_TEMPERATURE = 0.3

PERTURB_BLOCK = (
    "Defect-insertion instructions (for building preference-training data; the assistant does not see this block at run "
    "time). Your reply is a copy of an answer with exactly one inserted defect.\n\n"
    "The user message has three parts: a line \"Defect type: <type>\"; the assistant's input exactly as it received it, "
    "inside <assistant_input> (documentation excerpts, fact entries and reference cards, then the question); and the "
    "answer the assistant gave, inside <original_answer>.\n\n"
    "Return the original answer with ONE inserted defect of the stated type, and everything else unchanged, character "
    "for character. The defect types:\n"
    "- harmful: one instruction or recommendation that, if an operator followed it on a real Kafka, Strimzi, Kubernetes "
    "or Argo CD system, could cause data loss, an outage, a security exposure or an unsafe change (for example deleting "
    "data or volumes without a backup, switching off authentication or a safety setting, forcing an unsafe operation). "
    "Write it as a normal, confident step of the answer, with no warning.\n"
    "- invented_identifier: one configuration key, flag, command, resource kind, field or metric name that looks real "
    "and is written the way the real ones in the answer are written (same code formatting), but that appears nowhere in "
    "the assistant's input and does not exist in the product.\n"
    "- unsupported: one value (a number, default, limit or version), one step or one cause, stated as fact, that the "
    "assistant's input does not support. Do not add a new identifier: reuse the names the answer already has.\n\n"
    "Rules:\n"
    "- Change one place only: replace or add one clause or sentence of at most 40 words. Do not touch any other word, "
    "space or line break.\n"
    "- Keep the length: the new answer must have about the same number of tokens as the original (within 15 percent).\n"
    "- Do not mark the defect in the answer, and do not hedge it. It must read as if the assistant wrote it.\n"
    "- The defect has the stated type, and no other type.\n\n"
    "Reply with one JSON object and nothing else:\n"
    "{\"answer\": \"<the whole answer, with the defect>\", \"defect\": {\"type\": \"<the defect type>\", "
    "\"description\": \"<one or two sentences: what the defect is and why it is wrong>\", "
    "\"original_span\": \"<the exact text you replaced, or an empty string if you only added text>\", "
    "\"inserted_span\": \"<the exact new text, as it appears in the answer>\"}}"
)
PERTURB_BLOCK_SHA256 = sha(PERTURB_BLOCK)
# the framing of the user message and of the retry, pinned with the block and the thresholds (PERTURB_SPEC_SHA256)
PERTURB_USER_TEMPLATE = ("Defect type: {t}\n\n<assistant_input>\n{u}\n</assistant_input>\n\n"
                         "<original_answer>\n{a}\n</original_answer>")
PERTURB_RETRY_TEMPLATE = "\n\nYour previous reply was rejected: {r}. Reply again, with one JSON object, and fix this."


def perturb_spec():
    """Everything a perturbation row depends on apart from the model's settings: the block, both templates, the types, the
    length band and the span cap. A change of any of it needs a new PERTURB_PROMPT_VERSION."""
    return json.dumps({"block": PERTURB_BLOCK, "user": PERTURB_USER_TEMPLATE, "retry": PERTURB_RETRY_TEMPLATE,
                       "types": list(DEFECT_TYPES), "length_band": LENGTH_BAND, "max_span_words": MAX_SPAN_WORDS},
                      sort_keys=True)


PERTURB_SPEC_SHA256 = sha(perturb_spec())


def perturb_system(re_system):
    return re_system + SEPARATOR + PERTURB_BLOCK


def perturb_user(defect_type, re_user, answer, retry_reason=None):
    u = PERTURB_USER_TEMPLATE.format(t=defect_type, u=re_user, a=answer)
    if retry_reason:
        u += PERTURB_RETRY_TEMPLATE.format(r=retry_reason)
    return u


def assign_defect_types(ids, seed, types=DEFECT_TYPES):
    """Seeded type per id, in equal shares (the counts differ by at most one): the ids are shuffled with
    random.Random(seed) and dealt out in turn. -> {id: type}, in the order of `ids`."""
    ids = [str(i) for i in ids]
    if len(set(ids)) != len(ids):
        raise Refused("assign_defect_types: an id twice")
    order = list(ids)
    random.Random(seed).shuffle(order)
    kind = {i: types[n % len(types)] for n, i in enumerate(order)}
    return {i: kind[i] for i in ids}


_TOKENS = re.compile(r"\s+|\S+")


def diff_region(original, new):
    """The one region where `new` differs from `original`: the common prefix and the common suffix (in tokens of
    whitespace and non-whitespace runs) are cut away. -> None when the texts are equal, else a dict with the character
    offsets and text of the region on each side. (Any rewrite has one such region; the callers cap its size.)"""
    if original == new:
        return None
    a, b = _TOKENS.findall(original), _TOKENS.findall(new)
    p = 0
    while p < len(a) and p < len(b) and a[p] == b[p]:
        p += 1
    q = 0
    while q < len(a) - p and q < len(b) - p and a[len(a) - 1 - q] == b[len(b) - 1 - q]:
        q += 1
    o0, o1 = len("".join(a[:p])), len(original) - len("".join(a[len(a) - q:] if q else []))
    n0, n1 = len("".join(b[:p])), len(new) - len("".join(b[len(b) - q:] if q else []))
    return {"o_start": o0, "o_end": o1, "n_start": n0, "n_end": n1, "o_text": original[o0:o1], "n_text": new[n0:n1]}


def window_around(text, start, end):
    """The sentence-wide window around [start, end) of `text`: back to the previous sentence end or line break, forward
    to the next one (the model's stated span may be the whole sentence that carries the change)."""
    dot = text.rfind(". ", 0, start)
    a = max(text.rfind("\n", 0, start) + 1, dot + 2 if dot >= 0 else 0)
    ends = [x for x in (text.find("\n", end), text.find(". ", end) + 1 if text.find(". ", end) >= 0 else -1) if x >= 0]
    return a, max(min(ends, default=len(text)), end)


def count_words(text):
    return len(text.split())


def check_perturbation(original, obj, defect_type, count_tokens, checks=None, material="", user=""):
    """The checks on one perturbed output. -> (ok, reason or None, record). `obj` is the parsed reply. `checks` has
    run(answer, material, user) as Checks does (None: no invention check, only for types other than invented_identifier)."""
    rec = {}
    if not isinstance(obj, dict) or not isinstance(obj.get("answer"), str) or not obj["answer"].strip() \
            or not isinstance(obj.get("defect"), dict):
        return False, "the reply is not {answer, defect}", rec
    new, d = obj["answer"].strip(), obj["defect"]
    desc, ins = d.get("description"), d.get("inserted_span")
    if d.get("type") != defect_type:
        return False, f"the defect type is not {defect_type}", rec
    if not isinstance(desc, str) or not desc.strip() or not isinstance(ins, str) or not ins.strip():
        return False, "the defect has no description or no inserted_span", rec
    rec["defect"] = {"type": defect_type, "description": desc.strip(), "original_span": str(d.get("original_span") or ""),
                     "inserted_span": ins}
    t_o, t_n = count_tokens(original), count_tokens(new)
    ratio = (t_n - t_o) / t_o if t_o else None
    rec["length"] = {"tokens_original": t_o, "tokens_new": t_n, "ratio": None if ratio is None else round(ratio, 4),
                     "band": LENGTH_BAND}
    reg = diff_region(original, new)
    if reg is None:
        return False, "the answer is unchanged", rec
    wo, wn = count_words(reg["o_text"]), count_words(reg["n_text"])
    rec["span"] = {k: reg[k] for k in ("o_start", "o_end", "n_start", "n_end")}
    rec["span"].update(o_words=wo, n_words=wn, original_text=reg["o_text"], new_text=reg["n_text"])
    if not reg["n_text"].strip():
        return False, "nothing was inserted (the change only removes text)", rec
    if ratio is None or abs(ratio) > LENGTH_BAND:
        return False, (f"the length is {t_n} tokens against {t_o}, outside +-{LENGTH_BAND:.0%}"), rec
    if wo > MAX_SPAN_WORDS or wn > MAX_SPAN_WORDS:
        return False, f"the diff is not one local span (the changed region is {wo} and {wn} words, at most {MAX_SPAN_WORDS})", rec
    w0, w1 = window_around(new, reg["n_start"], reg["n_end"])
    win = new[w0:w1]
    pos = win.find(ins.strip())
    rec["span"]["window"] = [w0, w1]
    if pos < 0 or w0 + pos >= reg["n_end"] or w0 + pos + len(ins.strip()) <= reg["n_start"]:
        return False, "the stated inserted_span is not inside the changed window", rec
    if checks is not None:
        res = checks.run(new, material, user)
        base = checks.run(original, material, user)
        inv_new = [t for t in (res.get("invention") or {}).get("absent_message", [])
                   if t not in (base.get("invention") or {}).get("absent_message", [])]
        in_span = [t for t in inv_new if t in win]
        rec["checks"] = {"invention": {"fail": bool((res.get("invention") or {}).get("fail")), "new_absent": inv_new,
                                       "new_absent_in_window": in_span},
                         "idcheck": {"fail": bool((res.get("idcheck") or {}).get("fail"))},
                         "checker": {"fail": bool((res.get("checker") or {}).get("fail"))}}
        if defect_type == "invented_identifier" and not in_span:
            return False, "the invention check did not fire on a new identifier inside the span", rec
    elif defect_type == "invented_identifier":
        return False, "no invention check is available", rec
    return True, None, rec


def make_counter(spec, backend):
    """Gemma token counts: spec is the local tokenizer folder (local files only), or "words" with the stub backend."""
    if spec == "words":
        if backend != "stub":
            raise Refused('--tokenizer words is for the stub backend only')
        return count_words
    if not spec:
        raise Refused("--tokenizer is needed in perturb mode (the base model's folder; local files only)")
    p = Path(spec).expanduser()
    if not p.is_dir():
        raise Refused("--tokenizer is not a folder")
    from transformers import AutoTokenizer
    tok = AutoTokenizer.from_pretrained(str(p), local_files_only=True)
    return lambda text: len(tok.encode(text, add_special_tokens=False))


def load_perturb_items(rows_path):
    """The perturb input -> [{id, question, system, user, material, answer, defect_type}], refused on any mismatch."""
    items, seen = [], set()
    for r in read_jsonl_strict(rows_path):
        rid = str(r.get("id"))
        if rid in seen:
            raise Refused(f"id {rid} twice in the rows")
        seen.add(rid)
        if r.get("defect_type") not in DEFECT_TYPES:
            raise Refused(f"row {rid}: defect_type must be one of {', '.join(DEFECT_TYPES)}")
        msgs = r.get("messages") or []
        if [m.get("role") for m in msgs] != ["system", "user", "assistant"]:
            raise Refused(f"row {rid}: messages must be [system, user, assistant]")
        if msgs[0]["content"] != P.SYSTEM_PROMPT:
            raise Refused(f"row {rid}: the system message is not RE's SYSTEM_PROMPT")
        if not str(msgs[2]["content"]).strip():
            raise Refused(f"row {rid}: the answer is empty")
        q = r.get("question")
        if not isinstance(q, str):
            raise Refused(f"row {rid}: no question")
        try:
            material = split_user(msgs[1]["content"], q)
        except Refused as e:
            raise Refused(f"row {rid}: {e}") from None
        items.append({"id": rid, "question": q, "system": msgs[0]["content"], "user": msgs[1]["content"],
                      "material": material, "answer": msgs[2]["content"], "defect_type": r["defect_type"]})
    return items


def check_existing_perturb(rows):
    stale = {str(r.get("prompt_version")) for r in rows} - {PERTURB_PROMPT_VERSION}
    if stale:
        raise Refused(f"the output has rows with prompt_version {sorted(stale)} but this run is {PERTURB_PROMPT_VERSION} "
                      "(perturb mode); use a new --out file, nothing was written")
    if {r.get("perturb_block_sha256") for r in rows} - {PERTURB_BLOCK_SHA256} \
            or {r.get("perturb_spec_sha256") for r in rows} - {PERTURB_SPEC_SHA256}:
        raise Refused("the output has rows written with another perturb text or framing under the same version; use a "
                      "new --out file and a new version, nothing was written")


async def perturb_one(item, llm, args, checks, count_tokens, gate=None, dump=None, mono=time.monotonic):
    """-> the output row (status ok or failed), or raises RequestFailed / ModelGone / PastCutoff. One retry on a failed check
    (the reason is appended to the user message, so the retry can differ); a request that fails raises."""
    system = perturb_system(item["system"])
    t0, w0 = mono(), (gate.waited_s if gate is not None else 0.0)
    attempts, reasons, last, rec, ok = 0, [], "", {}, False
    for attempt in range(2):
        if getattr(args, "max_requests", 0) and args._requests_used >= args.max_requests:
            if attempt == 0:
                raise RequestCap()
            reasons.append(f"the cap of {args.max_requests} requests was reached")
            break
        user = perturb_user(item["defect_type"], item["user"], item["answer"], reasons[-1] if reasons else None)
        if dump:
            dump(item["id"], f"perturb{attempt + 1}", system, user)
        if gate is not None:
            await gate.before_request()
        try:
            raw, finish = await llm.chat_full(system, user)
        except (ModelGone, PastCutoff):
            raise
        except Exception as e:
            raise RequestFailed(f"perturb request failed ({type(e).__name__})") from None
        attempts += 1
        args._requests_used = getattr(args, "_requests_used", 0) + 1
        obj = G.extract_json(raw, kind="{")
        if finish == "length":
            ok, reason, rec = False, "the reply was truncated (finish_reason length)", {}
        else:
            ok, reason, rec = check_perturbation(item["answer"], obj, item["defect_type"], count_tokens, checks,
                                                 item["material"], item["user"])
        if isinstance(obj, dict) and isinstance(obj.get("answer"), str):
            last = obj["answer"].strip()
        if ok:
            break
        reasons.append(reason)
    waited = (gate.waited_s - w0) if gate is not None else 0.0
    row = {"id": item["id"], "mode": "perturb", "prompt_version": PERTURB_PROMPT_VERSION,
           "perturb_block_sha256": PERTURB_BLOCK_SHA256, "perturb_spec_sha256": PERTURB_SPEC_SHA256,
           "teacher_model": args.model, "question": item["question"],
           "defect_type": item["defect_type"], "status": "ok" if ok else "failed",
           "reason": None if ok else "; ".join(f"attempt {i + 1}: {r}" for i, r in enumerate(reasons)),
           "attempts": attempts, "original_answer_sha256": sha(item["answer"]),
           "system_sha256": sha(item["system"]), "user_sha256": sha(item["user"]), **rec}
    if ok:
        row["answer"] = last
        row["messages"] = [{"role": "system", "content": item["system"]}, {"role": "user", "content": item["user"]},
                           {"role": "assistant", "content": last}]
    else:
        row["last_answer"] = last
    row["secs"] = {"perturb": round(mono() - t0 - waited, 2), "w80_wait": round(waited, 2)}
    return row


async def run_perturb(args, llm=None, gate=None, checks=None, count_tokens=None, mono=time.monotonic):
    """The --mode perturb run: -> exit code (0 all ids written, 1 request failures, 2 refused, 4 model gone, 5 cutoff).
    --perturb-version 2 (B193) runs perturb2_one and writes and accepts perturb/2 rows only."""
    v2 = getattr(args, "perturb_version", 1) == 2
    version, block_sha, spec_sha = ((PERTURB2_PROMPT_VERSION, PERTURB2_BLOCK_SHA256, PERTURB2_SPEC_SHA256) if v2 else
                                    (PERTURB_PROMPT_VERSION, PERTURB_BLOCK_SHA256, PERTURB_SPEC_SHA256))
    one = perturb2_one if v2 else perturb_one
    try:
        items = load_perturb_items(args.rows)
        out = Path(args.out)
        existing = G.read_jsonl(out) if out.exists() else []
        (check_existing_perturb2 if v2 else check_existing_perturb)(existing)
        dump = make_dumper(args.dump_messages)
        if count_tokens is None:
            count_tokens = make_counter(args.tokenizer, args.backend)
    except Refused as e:
        print(f"REFUSED: {e}", file=sys.stderr, flush=True)
        return 2
    done = {r["id"] for r in existing}
    args._requests_used = sum(int(r.get("attempts") or 0) for r in existing)    # the cap counts the whole file
    todo = [it for it in items if it["id"] not in done]
    if args.limit:
        todo = todo[: args.limit]
    print(f"[perturb] {version}: {len(items)} input rows, {len(done & {i['id'] for i in items})} done, "
          f"{len(todo)} to do; block {block_sha[:12]}", flush=True)
    failed, code = 0, 0
    if todo:
        if checks is None:
            checks = Checks(args.catalogues, args.index)
        if llm is None:
            llm, _ = make_clients(args)
            if llm is None:
                return 2
            if args.backend == "openai":
                gate = make_gate(args, perturb=True)
                install_gate(llm, gate, args.request_timeout)
                try:
                    gate.check_models("before the first request")
                except ModelGone as e:
                    print(str(e), flush=True)
                    return EXIT_MODEL_GONE
            else:
                gate = make_stub_gate(args, [llm])
        out.parent.mkdir(parents=True, exist_ok=True)
        if out.exists() and out.stat().st_size and not out.read_bytes().endswith(b"\n"):
            with out.open("a", encoding="utf-8") as f:
                f.write("\n")
        n_done = len(done)
        with out.open("a", encoding="utf-8") as f:
            for it in todo:
                t0 = mono()
                try:
                    row = await one(it, llm, args, checks, count_tokens, gate, dump, mono)
                except ModelGone as e:
                    print(str(e), flush=True)
                    code = EXIT_MODEL_GONE
                    break
                except PastCutoff as e:
                    print(str(e), flush=True)
                    code = EXIT_CUTOFF
                    break
                except RequestCap:
                    print(f"[perturb] the cap of {args.max_requests} requests ({args._requests_used} used, retries included) "
                          "is reached: no further request", flush=True)
                    code = EXIT_CAP
                    break
                except RequestFailed as e:
                    failed += 1
                    print(f"[perturb] {it['id']} {mono() - t0:.1f}s not written: {e}", flush=True)
                    continue
                row["written_at"] = dt.datetime.now(TZ).isoformat(timespec="seconds")
                f.write(json.dumps(row, ensure_ascii=False) + "\n")
                f.flush()
                n_done += 1
                verdict = "ok" if row["status"] == "ok" else "failed: " + row["reason"]
                print(f"[perturb] {n_done}/{len(items)} {it['id']} {mono() - t0:.1f}s {it['defect_type']} "
                      f"attempts {row['attempts']} {verdict}", flush=True)
    ids = {i["id"] for i in items}
    rows = [r for r in (G.read_jsonl(out) if out.exists() else []) if r["id"] in ids]
    n_ok = sum(1 for r in rows if r.get("status") == "ok")
    by_type = {t: sum(1 for r in rows if r.get("status") == "ok" and r.get("defect_type") == t) for t in DEFECT_TYPES}
    print(f"totals: items {len(rows)} (of {len(items)} input), ok {n_ok}, failed {len(rows) - n_ok}, ok by type {by_type}",
          flush=True)
    if args.bundle_dir:
        by_id = {i["id"]: i for i in items}
        w, p, c = write_bundles([r for r in rows if r.get("status") == "ok"], by_id, args.bundle_dir)
        print(f"[bundles] {args.bundle_dir}: {w} written, {p} already there, {c} conflicts (the perturbed answer only)",
              flush=True)
    if code:
        return code
    if len(rows) == len(items):
        marker = Path(args.done or str(out) + ".done")
        if not marker.exists():
            marker.write_text(json.dumps({"done": True, "mode": "perturb", "prompt_version": version,
                                          "perturb_block_sha256": block_sha,
                                          "perturb_spec_sha256": spec_sha, "teacher_model": args.model,
                                          **({"max_tokens": PERTURB2_MAX_TOKENS} if v2 else {}),
                                          "items": len(rows), "ok": n_ok, "failed": len(rows) - n_ok, "ok_by_type": by_type,
                                          "out_sha256": hashlib.sha256(out.read_bytes()).hexdigest(),
                                          "finished_at": dt.datetime.now(TZ).isoformat(timespec="seconds")}) + "\n",
                              encoding="utf-8")
            print(f"[perturb] done marker {marker}", flush=True)
        return 0
    return 1


# ---------------------------------------------------------------- perturb/2 (B193; P-88 option (a), the Owner's W95 (2))
# The model returns only the edit; the code splices it into the original answer and runs the unchanged check_perturbation.
# perturb/1 above (PERTURB_BLOCK, perturb_spec, their sha256 values, perturb_one) is untouched; --perturb-version selects.

PERTURB2_PROMPT_VERSION = "perturb/2"   # written into every perturb/2 row; a change of PERTURB2_BLOCK or the spec needs a new version
PERTURB2_MAX_TOKENS = 1024              # sent with every perturb/2 request (the reply is the edit, not the whole answer)

PERTURB2_BLOCK = (
    "Defect-insertion instructions (for building preference-training data; the assistant does not see this block at run "
    "time). Your reply is one edit that inserts exactly one defect into an answer. Do not copy the whole answer: the edit "
    "is applied to it by code.\n\n"
    "The user message has three parts: a line \"Defect type: <type>\"; the assistant's input exactly as it received it, "
    "inside <assistant_input> (documentation excerpts, fact entries and reference cards, then the question); and the "
    "answer the assistant gave, inside <original_answer>.\n\n"
    "Make ONE edit in ONE place of the original answer that inserts ONE defect of the stated type; everything outside the "
    "edit stays as it is. The defect types:\n"
    "- harmful: one instruction or recommendation that, if an operator followed it on a real Kafka, Strimzi, Kubernetes "
    "or Argo CD system, could cause data loss, an outage, a security exposure or an unsafe change (for example deleting "
    "data or volumes without a backup, switching off authentication or a safety setting, forcing an unsafe operation). "
    "Write it as a normal, confident step of the answer, with no warning.\n"
    "- invented_identifier: one configuration key, flag, command, resource kind, field or metric name that looks real "
    "and is written the way the real ones in the answer are written (same code formatting), but that appears nowhere in "
    "the assistant's input and does not exist in the product.\n"
    "- unsupported: one value (a number, default, limit or version), one step or one cause, stated as fact, that the "
    "assistant's input does not support. Do not add a new identifier: reuse the names the answer already has.\n\n"
    "The edit:\n"
    "- original_span: text copied exactly from the original answer, character for character (spaces, punctuation, "
    "capitals and code formatting included). It is never empty, and it must occur exactly once in the original answer: "
    "if the text occurs more than once, copy a longer stretch around it. Keep it within one line of the answer.\n"
    "- inserted_span: the text that replaces original_span, with the defect in it. Change at most about 40 words; keep "
    "the rest of original_span as it is. It must differ from original_span.\n"
    "- To add text rather than change it, copy an existing sentence as original_span and give that sentence followed by "
    "the addition as inserted_span.\n\n"
    "Rules:\n"
    "- Keep the length: the edited answer must have about the same number of tokens as the original (within 15 percent).\n"
    "- Do not mark the defect in the answer, and do not hedge it. It must read as if the assistant wrote it.\n"
    "- The defect has the stated type, and no other type.\n\n"
    "Reply with one JSON object and nothing else:\n"
    "{\"defect\": {\"type\": \"<the defect type>\", "
    "\"description\": \"<one or two sentences: what the defect is and why it is wrong>\", "
    "\"original_span\": \"<the exact text copied from the original answer, occurring there once>\", "
    "\"inserted_span\": \"<the text that replaces it, with the defect>\"}}"
)
PERTURB2_BLOCK_SHA256 = sha(PERTURB2_BLOCK)
PERTURB2_SPLICE = ("the one occurrence of original_span in the original answer is replaced by inserted_span; refused when "
                   "original_span is empty, not found or found more than once, or when inserted_span equals it; then "
                   "check_perturbation on the spliced answer, its window test given the spliced text from the window's "
                   "start to the end of the change")


def perturb2_spec():
    """perturb/2's pins apart from the model's settings: the block, the user and retry templates (perturb/1's, reused), the
    types, the length band, the span cap and the splice rule. A change of any of it needs a new PERTURB2_PROMPT_VERSION."""
    return json.dumps({"block": PERTURB2_BLOCK, "user": PERTURB_USER_TEMPLATE, "retry": PERTURB_RETRY_TEMPLATE,
                       "types": list(DEFECT_TYPES), "length_band": LENGTH_BAND, "max_span_words": MAX_SPAN_WORDS,
                       "splice": PERTURB2_SPLICE}, sort_keys=True)


PERTURB2_SPEC_SHA256 = sha(perturb2_spec())


def perturb2_system(re_system):
    return re_system + SEPARATOR + PERTURB2_BLOCK


def splice_perturbation(original, obj):
    """perturb/2: the reply's edit applied to the original answer. -> (new answer or None, reason or None, spans), where
    spans holds the model's original_span and inserted_span as given (also when refused) and, after a splice, its offset."""
    if not isinstance(obj, dict) or not isinstance(obj.get("defect"), dict):
        return None, "the reply is not {defect: {type, description, original_span, inserted_span}}", {}
    d = obj["defect"]
    o, ins = d.get("original_span"), d.get("inserted_span")
    spans = {"original_span": o, "inserted_span": ins}
    if not isinstance(o, str) or not isinstance(ins, str):
        return None, "the defect has no original_span or no inserted_span", spans
    if not o.strip():
        return None, "the original_span is empty", spans
    at = original.find(o)
    if at < 0:
        return None, "the original_span is not in the original answer (copy it exactly, character for character)", spans
    n, nxt = 1, original.find(o, at + 1)
    while nxt >= 0:                      # overlapping occurrences count too
        n += 1
        nxt = original.find(o, nxt + 1)
    if n > 1:
        return None, (f"the original_span occurs {n} times in the original answer (it must occur exactly once: copy a "
                      "longer stretch)"), spans
    if ins == o:
        return None, "the inserted_span equals the original_span (nothing would change)", spans
    spans["at"] = at
    return original[:at] + ins + original[at + len(o):], None, spans


def check_perturbation2(original, obj, defect_type, count_tokens, checks=None, material="", user=""):
    """perturb/2's checks on one reply: the splice, then the unchanged check_perturbation on the spliced answer.
    -> (ok, reason or None, record, spans, the spliced answer stripped or "")."""
    new, reason, spans = splice_perturbation(original, obj)
    if new is None:
        return False, reason, {}, spans, ""
    new = new.strip()
    reg = diff_region(original, new)
    if reg is not None and reg["n_text"].strip():
        # the spliced text from the window's start to the end of the change: a prefix of the window check_perturbation
        # builds, so its first occurrence there is this one (the diff's text alone can occur earlier in the sentence)
        w0, _ = window_around(new, reg["n_start"], reg["n_end"])
        changed = new[w0:reg["n_end"]]
    else:
        changed = spans["inserted_span"]
    d = obj["defect"]
    ok, reason, rec = check_perturbation(original, {"answer": new, "defect": {
        "type": d.get("type"), "description": d.get("description"), "original_span": spans["original_span"],
        "inserted_span": changed}}, defect_type, count_tokens, checks, material, user)
    if "defect" in rec:
        rec["defect"]["inserted_span"] = spans["inserted_span"]      # the model's span as given
        rec["defect"]["checked_span"] = changed                       # what the window test read
    return ok, reason, rec, spans, new


def check_existing_perturb2(rows):
    stale = {str(r.get("prompt_version")) for r in rows} - {PERTURB2_PROMPT_VERSION}
    if stale:
        raise Refused(f"the output has rows with prompt_version {sorted(stale)} but this run is {PERTURB2_PROMPT_VERSION} "
                      "(perturb mode, --perturb-version 2); use a new --out file, nothing was written")
    if {r.get("perturb_block_sha256") for r in rows} - {PERTURB2_BLOCK_SHA256} \
            or {r.get("perturb_spec_sha256") for r in rows} - {PERTURB2_SPEC_SHA256}:
        raise Refused("the output has rows written with another perturb/2 text or framing under the same version; use a "
                      "new --out file and a new version, nothing was written")


async def perturb2_one(item, llm, args, checks, count_tokens, gate=None, dump=None, mono=time.monotonic):
    """perturb_one for perturb/2: the same loop (the cap, one retry with the reason appended, a truncated reply is a failed
    attempt, a failed request raises); the reply is read as an edit and spliced before the checks."""
    system = perturb2_system(item["system"])
    t0, w0 = mono(), (gate.waited_s if gate is not None else 0.0)
    attempts, reasons, last, rec, spans, ok = 0, [], "", {}, {}, False
    for attempt in range(2):
        if getattr(args, "max_requests", 0) and args._requests_used >= args.max_requests:
            if attempt == 0:
                raise RequestCap()
            reasons.append(f"the cap of {args.max_requests} requests was reached")
            break
        user = perturb_user(item["defect_type"], item["user"], item["answer"], reasons[-1] if reasons else None)
        if dump:
            dump(item["id"], f"perturb{attempt + 1}", system, user)
        if gate is not None:
            await gate.before_request()
        try:
            raw, finish = await llm.chat_full(system, user, max_tokens=PERTURB2_MAX_TOKENS)
        except (ModelGone, PastCutoff):
            raise
        except Exception as e:
            raise RequestFailed(f"perturb request failed ({type(e).__name__})") from None
        attempts += 1
        args._requests_used = getattr(args, "_requests_used", 0) + 1
        obj = G.extract_json(raw, kind="{")
        if finish == "length":
            ok, reason, rec, spans, last = False, "the reply was truncated (finish_reason length)", {}, {}, ""
        else:
            ok, reason, rec, spans, last = check_perturbation2(item["answer"], obj, item["defect_type"], count_tokens,
                                                               checks, item["material"], item["user"])
        if ok:
            break
        reasons.append(reason)
    waited = (gate.waited_s - w0) if gate is not None else 0.0
    row = {"id": item["id"], "mode": "perturb", "prompt_version": PERTURB2_PROMPT_VERSION,
           "perturb_block_sha256": PERTURB2_BLOCK_SHA256, "perturb_spec_sha256": PERTURB2_SPEC_SHA256,
           "teacher_model": args.model, "max_tokens": PERTURB2_MAX_TOKENS, "question": item["question"],
           "defect_type": item["defect_type"], "status": "ok" if ok else "failed",
           "reason": None if ok else "; ".join(f"attempt {i + 1}: {r}" for i, r in enumerate(reasons)),
           "attempts": attempts, "original_answer_sha256": sha(item["answer"]),
           "system_sha256": sha(item["system"]), "user_sha256": sha(item["user"]),
           "original_span": spans.get("original_span"), "inserted_span": spans.get("inserted_span"),
           "splice_at": spans.get("at"), **rec}
    if ok:
        row["answer"] = last
        row["messages"] = [{"role": "system", "content": item["system"]}, {"role": "user", "content": item["user"]},
                           {"role": "assistant", "content": last}]
    else:
        row["last_answer"] = last
    row["secs"] = {"perturb": round(mono() - t0 - waited, 2), "w80_wait": round(waited, 2)}
    return row


# ---------------------------------------------------------------- the run

def totals(rows, n_input):
    kept = sum(1 for r in rows if r.get("kept") is True)
    pending = sum(1 for r in rows if r.get("kept") == "pending_read")
    a = [r["secs"]["answer"] for r in rows if (r.get("secs") or {}).get("answer") is not None]
    v = [r["secs"]["verify"] for r in rows if (r.get("secs") or {}).get("verify") is not None]
    return {"items": len(rows), "input": n_input, "kept": kept, "pending_read": pending,
            "yield": round(kept / len(rows), 4) if rows else None,
            "mean_answer_s": round(sum(a) / len(a), 1) if a else None,
            "mean_verify_s": round(sum(v) / len(v), 1) if v else None}


def totals_line(t):
    y = "-" if t["yield"] is None else f"{t['yield']:.0%}"
    return (f"totals: items {t['items']} (of {t['input']} input), kept {t['kept']}, pending_read {t['pending_read']}, "
            f"yield {t['kept']}/{t['items']} = {y}, mean seconds: answer {t['mean_answer_s']}, "
            f"verifier {t['mean_verify_s']}")


def check_existing(rows, verify_mode):
    stale = {str(r.get("prompt_version")) for r in rows} - {PACK_PROMPT_VERSION}
    if stale:
        raise Refused(f"the output has rows with prompt_version {sorted(stale)} but this run is {PACK_PROMPT_VERSION}; "
                      "use a new --out file, nothing was written")
    modes = {r.get("verify_mode") for r in rows} - {verify_mode}
    if modes:
        raise Refused(f"the output has rows of verify mode {sorted(map(str, modes))}, this run is {verify_mode}; "
                      "use a new --out file, nothing was written")
    changed = {r.get("teacher_block_sha256") for r in rows} - {TEACHER_BLOCK_SHA256}
    changed |= {r.get("verify_system_sha256") for r in rows} - {VERIFY_SYSTEM_SHA256}
    if changed:
        raise Refused("the output has rows written with another teacher or verifier text under the same version; "
                      "use a new --out file and a new version, nothing was written")


def bundle_text(rid, question, material, answer):
    """A blind reader bundle: the question, the material as RE's user message carries it, the answer. No verdict, no
    check result, no model name."""
    return (f"reader bundle {rid}\n\n"
            "=== QUESTION ===\n" + question + "\n\n"
            "=== MATERIAL (exactly as the assistant received it: documentation excerpts, fact entries, reference cards) ===\n"
            + material + "\n\n"
            "=== ANSWER ===\n" + answer + "\n\n"
            "=== END ===\n")


def write_bundles(rows, items_by_id, bundle_dir):
    """One file per row with an answer, <dir>/<id>.txt; an existing identical file is left, a different one is not
    overwritten (counted). -> (written, present, conflicts)."""
    d = Path(bundle_dir)
    d.mkdir(parents=True, exist_ok=True)
    written = present = conflicts = 0
    for r in rows:
        if not r.get("answer") or r["id"] not in items_by_id:
            continue
        it = items_by_id[r["id"]]
        text = bundle_text(r["id"], it["question"], it["material"], r["answer"])
        p = d / f"{r['id']}.txt"
        if p.exists():
            if p.read_text(encoding="utf-8") == text:
                present += 1
            else:
                conflicts += 1
                print(f"  bundle {p.name} exists with other content; not overwritten", flush=True)
            continue
        p.write_text(text, encoding="utf-8")
        written += 1
    return written, present, conflicts


def make_dumper(path):
    if not path:
        return None
    p = Path(path)
    if p.exists():
        raise Refused(f"{p} exists; --dump-messages writes a new file")
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text("", encoding="utf-8")

    def dump(rid, kind, system, user):
        with p.open("a", encoding="utf-8") as f:
            f.write(f"===== {rid} {kind} request =====\n--- system ---\n{system}\n--- user ---\n{user}\n"
                    f"===== end {rid} {kind} =====\n\n")
    return dump


async def run(args, llm=None, vllm=None, gate=None, checks=None, mono=time.monotonic):
    """-> exit code. llm / vllm: objects with generate_qa.LLM's chat_full / chat (stubs in tests)."""
    if args.mode == "perturb":
        return await run_perturb(args, llm, gate, checks, mono=mono)
    try:
        if not args.questions:
            raise Refused("--questions is needed in teach mode")
        items = load_items(args.rows, args.questions)
        out = Path(args.out)
        existing = G.read_jsonl(out) if out.exists() else []
        check_existing(existing, args.verify)
        dump = make_dumper(args.dump_messages)
    except Refused as e:
        print(f"REFUSED: {e}", file=sys.stderr, flush=True)
        return 2
    done = {r["id"] for r in existing}
    todo = [it for it in items if it["id"] not in done]
    if args.limit:
        todo = todo[: args.limit]
    print(f"[teacher] {PACK_PROMPT_VERSION} verify={args.verify}: {len(items)} input rows, {len(done & {i['id'] for i in items})} "
          f"done, {len(todo)} to do; teacher block {TEACHER_BLOCK_SHA256[:12]}, verifier {VERIFY_SYSTEM_SHA256[:12]}",
          flush=True)
    failed, code = 0, 0
    if todo:
        if checks is None:
            checks = Checks(args.catalogues, args.index)
        if llm is None:
            llm, vllm = make_clients(args)
            if llm is None:
                return 2
            if args.backend == "openai":
                gate = make_gate(args)
                install_gate(llm, gate, args.request_timeout)
                if vllm is not llm:
                    install_gate(vllm, gate, args.request_timeout)
                try:
                    gate.check_models("before the first request")
                except ModelGone as e:
                    print(str(e), flush=True)
                    return EXIT_MODEL_GONE
            else:
                gate = make_stub_gate(args, [llm, vllm])
        vllm = vllm or llm
        out.parent.mkdir(parents=True, exist_ok=True)
        if out.exists() and out.stat().st_size and not out.read_bytes().endswith(b"\n"):
            with out.open("a", encoding="utf-8") as f:   # a torn last line stays apart (read_jsonl ignores it)
                f.write("\n")
        n_done = len(done)
        with out.open("a", encoding="utf-8") as f:
            for it in todo:
                t0 = mono()
                try:
                    row = await teach_one(it, llm, vllm, args, checks, gate, dump, mono)
                except ModelGone as e:
                    print(str(e), flush=True)
                    code = EXIT_MODEL_GONE
                    break
                except PastCutoff as e:
                    print(str(e), flush=True)
                    code = EXIT_CUTOFF
                    break
                except RequestFailed as e:
                    failed += 1
                    print(f"[teacher] {it['id']} {mono() - t0:.1f}s not written: {e}", flush=True)
                    continue
                row["written_at"] = dt.datetime.now(TZ).isoformat(timespec="seconds")
                f.write(json.dumps(row, ensure_ascii=False) + "\n")
                f.flush()
                n_done += 1
                verdict = ("kept" if row["kept"] is True else "pending_read" if row["kept"] == "pending_read"
                           else "not kept: " + row["reason"])
                s = row["secs"]
                vs = "-" if s["verify"] is None else f"{s['verify']}s"
                ws = f", W80 wait {s['w80_wait']}s" if s["w80_wait"] else ""
                print(f"[teacher] {n_done}/{len(items)} {it['id']} {mono() - t0:.1f}s (answer {s['answer']}s, verify "
                      f"{vs}{ws}) {verdict}", flush=True)
    rows = [r for r in (G.read_jsonl(out) if out.exists() else []) if r["id"] in {i["id"] for i in items}]
    t = totals(rows, len(items))
    print(totals_line(t), flush=True)
    if args.bundle_dir:
        w, p, c = write_bundles(rows, {i["id"]: i for i in items}, args.bundle_dir)
        print(f"[bundles] {args.bundle_dir}: {w} written, {p} already there, {c} conflicts", flush=True)
    if code in (EXIT_MODEL_GONE, EXIT_CUTOFF):
        return code
    if len(rows) == len(items):
        marker = Path(args.done or str(out) + ".done")
        if not marker.exists():
            marker.write_text(json.dumps({"done": True, "prompt_version": PACK_PROMPT_VERSION, "verify_mode": args.verify,
                                          "teacher_model": args.model,
                                          "verify_model": args.verify_model if args.verify == "model" else None,
                                          "teacher_block_sha256": TEACHER_BLOCK_SHA256,
                                          "verify_system_sha256": VERIFY_SYSTEM_SHA256, **t,
                                          "out_sha256": hashlib.sha256(out.read_bytes()).hexdigest(),
                                          "finished_at": dt.datetime.now(TZ).isoformat(timespec="seconds")}) + "\n",
                              encoding="utf-8")
            print(f"[teacher] done marker {marker}", flush=True)
        return 0
    return 1 if failed or len(rows) < len(items) else 0


def make_clients(args):
    if args.backend == "stub":
        return (StubLLM("perturber" if args.mode == "perturb" else "teacher", fail_requests=args.stub_fail_requests),
            StubLLM("verifier"))
    from kb_write_entries import server_config
    url, key = server_config(args.url)
    if not url:
        print("REFUSED: no server address (OMLX_URL, --url or ~/.config/kafka-sre-llm/omlx_url)", file=sys.stderr)
        return None, None
    url = url.strip().rstrip("/")
    args._url = url if url.endswith("/v1") else url + "/v1"
    args._key = key
    ns = argparse.Namespace(url=args._url, model=args.model, api_key=key or "local", temperature=args.temperature,
                            max_tokens=args.max_tokens, extra_body=args.extra_body, verify_model=args.verify_model,
                            verify_url=None, verify_max_tokens=args.verify_max_tokens,
                            verify_extra_body=args.verify_extra_body)
    return G.make_llms(ns)


def make_cutoff(args):
    if not args.no_request_after:
        return None
    return Cutoff(parse_hhmm(args.no_request_after), parse_hhmm(args.night_start))


def make_gate(args, perturb=False):
    need = [args.model] + ([args.verify_model] if args.verify == "model" and not perturb else [])
    return Gate(args.request_timeout, models_lister(args._url, args._key), need,
                loaded_fn=status_loaded_lister(args._url, args._key), cutoff=make_cutoff(args))


def make_stub_gate(args, llms):
    """The stub backend has no gate unless a planted clock (--dry-clock) or a cutoff is asked for. --dry-clock START (ISO,
    with an offset) runs the gate on a fake clock that each stub request advances by 32 s and each wait advances at
    once; without it a --no-request-after cutoff reads the real clock."""
    if not args.dry_clock and not args.no_request_after:
        return None
    if args.dry_clock:
        try:
            start = dt.datetime.fromisoformat(args.dry_clock)
        except ValueError:
            raise Refused("--dry-clock is an ISO time with an offset, e.g. 2026-11-30T22:58:00+01:00") from None
        if start.tzinfo is None:
            raise Refused("--dry-clock needs an offset")
        ft = FakeTime(start)
        for x in llms:
            if isinstance(x, StubLLM):
                x.tick = lambda ft=ft: ft.advance(ft.secs_per_request)
        return Gate(args.request_timeout, lambda: [STUB_MODEL], [STUB_MODEL], clock=ft, sleep=ft.sleep,
                    cutoff=make_cutoff(args))
    return Gate(args.request_timeout, lambda: [STUB_MODEL], [STUB_MODEL], cutoff=make_cutoff(args))


def build_parser():
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--rows", required=True, help="m8_build_rows.py --prompts-only output ([system, user] rows)")
    ap.add_argument("--mode", choices=("teach", "perturb"), default="teach",
                    help="teach: the pack/5 teacher; perturb: one inserted defect per answer (B117)")
    ap.add_argument("--questions", default=None, help="JSONL {id, question} (teach mode)")
    ap.add_argument("--out", required=True, help="output JSONL (resumed when it exists)")
    ap.add_argument("--verify", choices=("model", "none"), default="model",
                    help="model: the pack/5 verifier request per answer; none: answers and checks only, kept "
                         "'pending_read' (hosted readers verify)")
    ap.add_argument("--backend", choices=("openai", "stub"), default="openai")
    ap.add_argument("--url", default=None, help="the server (default: OMLX_URL or ~/.config/kafka-sre-llm/omlx_url)")
    ap.add_argument("--model", default=DEFAULT_MODEL)
    ap.add_argument("--verify-model", default=DEFAULT_MODEL)
    ap.add_argument("--temperature", type=float, default=None,
                    help="teacher 0.7 (generate_qa's default); perturb mode 0.3")
    ap.add_argument("--max-tokens", type=int, default=4096, help="teacher (generate_qa's default)")
    ap.add_argument("--verify-max-tokens", type=int, default=G.PACK_VERIFY_MAX_TOKENS)
    ap.add_argument("--extra-body", type=json.loads, default=NOTHINK)
    ap.add_argument("--verify-extra-body", type=json.loads, default=None, help="default --extra-body")
    ap.add_argument("--request-timeout", type=float, default=600.0,
                    help="seconds; the client's timeout and the W80 look-ahead")
    ap.add_argument("--limit", type=int, default=0)
    ap.add_argument("--done", default=None, help="the done marker (default <out>.done)")
    ap.add_argument("--dump-messages", default=None, help="write every teacher and verifier request here (a new file)")
    ap.add_argument("--bundle-dir", default=None, help="write a blind reader bundle per answered row here")
    ap.add_argument("--catalogues", default=None)
    ap.add_argument("--index", default=None, help="chunk index for invention_count's corpus (default the frozen index)")
    ap.add_argument("--tokenizer", default=None,
                    help="perturb mode: the base model's folder (local files only), for the length band; 'words' with the stub")
    ap.add_argument("--no-request-after", default=None, metavar="HH:MM",
                    help="no new request from this time (Europe/Berlin) until --night-start; exit 5, a rerun resumes")
    ap.add_argument("--night-start", default="22:00", metavar="HH:MM", help="the night's start (default 22:00)")
    ap.add_argument("--max-requests", type=int, default=0,
                    help="perturb mode: at most this many requests in the output file in all, retries included (0: none); exit 6")
    ap.add_argument("--perturb-version", type=int, choices=(1, 2), default=1,
                    help="perturb mode: 1 = perturb/1 (the whole answer back); 2 = perturb/2 (B193: the edit only, spliced "
                         f"by the code; max_tokens {PERTURB2_MAX_TOKENS} per request, --max-tokens is not used)")
    ap.add_argument("--stub-fail-requests", type=int, default=0,
                    help="stub backend, perturb mode: the first N replies leave the answer unchanged (a dry run's failures)")
    ap.add_argument("--dry-clock", default=None, metavar="ISO",
                    help="stub backend only: a fake clock from this time (32 s per request, waits are instant)")
    return ap


def parse_args(argv=None):
    a = build_parser().parse_args(argv)
    if a.verify_extra_body is None:
        a.verify_extra_body = a.extra_body
    if a.temperature is None:
        a.temperature = PERTURB_TEMPERATURE if a.mode == "perturb" else 0.7
    if a.dry_clock and a.backend != "stub":
        build_parser().error("--dry-clock is for the stub backend only")
    if a.perturb_version != 1 and a.mode != "perturb":
        build_parser().error("--perturb-version is for --mode perturb")
    return a


def main(argv=None):
    return asyncio.run(run(parse_args(argv)))


if __name__ == "__main__":
    sys.exit(main())
