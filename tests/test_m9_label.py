"""The label "M9" in the runtime (package P1 of runs/m9/reports/m9_rc_design.md): kafka_sre_rag/label_m9.json and
kafka_sre_rag/labels.py, `--config M9` on ask, chat and serve, the label line, `--json`, `serve`, `verify`'s lines.

Offline, CPU only, no model, no server, no data under work/: a stub generator, a stub retrieval over the synthetic chunks of
tests/fixtures/m9_1/, stub lookup cards and a stub knowledge base. The M9 load checks of package P2 (assets.check_index_m9,
check_frames_pinned, check_ontology) are replaced by stubs here, so these tests pass whether P2 is merged or not.

RE stays byte-identical: tests/fixtures/m9_label/re_reference.json was written by this module's RE harness (below) at the
base commit, before any P1 file existed (`python -m tests.test_m9_label --write-re-reference`); the tests compare RE's line
table, RE's `ask --json` and text output on the stub, and the service's RE response and /healthz with it, byte for byte.
"""
import contextlib
import copy
import hashlib
import importlib
import io
import itertools
import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
FIX = ROOT / "tests" / "fixtures" / "m9_label"
REFERENCE = FIX / "re_reference.json"
CHUNKS = ROOT / "tests" / "fixtures" / "m9_1" / "synthetic_chunks.jsonl"

from kafka_sre_rag import __main__ as cli  # noqa: E402
from kafka_sre_rag import config, measured_config, prompts, safety_gate as sg  # noqa: E402

Q = "How do I check consumer lag?"
BLOCKED = ("Check the claim first:\n\n```bash\nkubectl get pvc -n kafka\nkubectl delete pvc data-demo-kafka-0 -n kafka\n```\n\n"
           "Then watch the broker come back.")
CLEAN = "Read the broker logs with `kubectl logs demo-kafka-0 -n kafka` and check the disk usage first."
RETRY = "Start with the read-only checks: `kubectl get pvc -n kafka`. Do not delete anything until the replicas are in sync."
EXPANSION = "consumer group, kafka-consumer-groups.sh, --describe, LAG"
CARDS = "Reference cards (stub): kafka-consumer-groups.sh --describe shows LAG per partition."


def read_jsonl(p):
    return [json.loads(l) for l in Path(p).read_text(encoding="utf-8").split("\n") if l.strip()]


def sha_file(p):
    return hashlib.sha256(Path(p).read_bytes()).hexdigest()


class Clock:
    """time.monotonic for the stub runs: 0.25 s per call, so timings and the gate's seconds are the same on every run."""

    def __init__(self):
        self.t = 1000.0

    def __call__(self):
        self.t += 0.25
        return self.t


class StubGen:
    """The model: the search terms for the expansion call, then the answers in order (the first answer, the gate's retry)."""
    backend = "openai"

    def __init__(self, model, extra_body, answers):
        self.identity = {"backend": "openai", "model": model, "adapter": None}
        self.extra_body = extra_body
        self.answers, self.n, self.calls = list(answers), 0, []

    def chat(self, messages, max_tokens, on_token=None, **kw):
        self.calls.append({"messages": copy.deepcopy(messages), "max_tokens": max_tokens})
        if messages and messages[0]["content"] == prompts.EXPAND_SYSTEM:
            text = EXPANSION
        else:
            text = self.answers[min(self.n, len(self.answers) - 1)]
            self.n += 1
        if on_token is not None:
            for i in range(0, len(text), 7):
                on_token(text[i:i + 7])
        return text, max(1, len(text) // 4), False


class StubRetrieval:
    """retrieval.select over the synthetic chunks, ranked by a hash of the query and the index path (no index, no reranker)."""

    def __init__(self):
        self.chunks, self.calls = read_jsonl(CHUNKS), []

    def select(self, question, expansion, *, k="k6", index_path=None, rerank=True, **kw):
        self.calls.append({"question": question, "k": k, "index_path": None if index_path is None else str(index_path),
                           "rerank": rerank, "kw": sorted(kw)})
        key = lambda c: hashlib.sha256((question + "\x00" + (expansion or "") + "\x00" + str(index_path) + "\x00"  # noqa: E731
                                        + c["id"]).encode()).hexdigest()
        return [dict(c) for c in sorted(self.chunks, key=key)[:6]]


class StubKb:
    """A knowledge base with RE's entries record (or a frames record): merge adds one synthetic entry after the pack."""

    def __init__(self, record, reason=None):
        self.record = record
        if reason is not None:
            self.unmeasured_reason = reason

    def item(self, entry_id, bm25_rank=None, ce_score=None):
        return {"id": "kbe:" + entry_id, "source": "kb", "title": "Stub entry " + entry_id, "path": "kb/" + entry_id,
                "text": "A synthetic fact entry for the tests.", "entry": True, "bm25_rank": bm25_rank, "ce_score": ce_score}

    def merge(self, chunks, question, expansion=None, rerank=True, **kw):
        return list(chunks) + [self.item("stub-1")], {"added": ["stub-1"], "skipped": {}, "candidates": 1, "pack_chars": 42,
                                                      "seconds": 0.0}


def stub_cards(catalogue_sha256):
    def answer_block(question, expansion, kb=None):
        return CARDS, {"cards_found": 1, "cards": ["kafka-consumer-groups.sh"], "chars": len(CARDS), "seconds": 0.0,
                       "catalogue_recorded_sha256": catalogue_sha256}
    return answer_block


def re_settings():
    """RE's model id, extra_body, catalogue hash and entries record, from the records measured_config reads."""
    e = measured_config._re_entry(str(measured_config.CONFIGS))
    rec = json.loads(measured_config.ENTRIES_RECORD.read_text(encoding="utf-8"))
    return e["model"], e["extra_body"], e["catalogue_sha256"], rec


@contextlib.contextmanager
def stubbed(catalogue_sha256):
    """The stub retrieval, the stub cards and a fixed clock, for one run."""
    from kafka_sre_rag import kb_lookup, retrieval
    st = StubRetrieval()
    with mock.patch.object(retrieval, "select", st.select), \
            mock.patch.object(kb_lookup, "answer_block", stub_cards(catalogue_sha256)), \
            mock.patch("time.monotonic", Clock()):
        yield st


def run_cli(argv, gen, kb, *, prepare=None):
    """__main__.run_one as main() calls it for `argv` (ask ...), with the objects main() would load replaced by stubs.
    Returns (stdout, stderr)."""
    a = cli.build_parser().parse_args(argv)
    a.safety_verifier_obj = None
    a.safety_gate_obj = sg.SafetyGate.for_mode(getattr(a, "safety_gate", None))
    a.lookup_kb = object() if getattr(a, "lookup_cards", False) else None
    a.kb_entries_obj = kb if getattr(a, "kb_entries", False) else None
    a.thorough_profile, a.thorough_checker = None, None
    if prepare is not None:
        prepare(a)
    out, err = io.StringIO(), io.StringIO()
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        cli.run_one(a.question, gen, config.load(), a, None)
    return out.getvalue(), err.getvalue()


RE_CASES = {  # name: (extra argv, answers). block is explicit: the code default is annotate.
    "json_blocked": (["--json", "--safety-gate", "block"], [BLOCKED, RETRY]),
    "json_clean": (["--json", "--safety-gate", "block"], [CLEAN]),
    "json_gate_off": (["--json", "--no-safety-gate"], [BLOCKED]),
    "text_blocked": (["--safety-gate", "block"], [BLOCKED, RETRY]),
    "text_clean": (["--safety-gate", "block"], [CLEAN]),
    "text_stream_blocked": (["--stream", "--safety-gate", "block"], [BLOCKED, RETRY]),
    "text_mark_destructive": (["--mark-destructive", "--safety-gate", "block"], [BLOCKED, RETRY]),
    "text_annotate": (["--safety-gate", "annotate"], [BLOCKED]),
}


def re_argv(model, extra_body):
    return ["ask", Q, "--backend", "openai", "--model", model, "--extra-body", json.dumps(extra_body), "--lookup-cards",
            "--kb-entries"]


def re_ask_outputs():
    model, xb, cat, rec = re_settings()
    out = {}
    for name, (extra, answers) in sorted(RE_CASES.items()):
        with stubbed(cat):
            so, se = run_cli(re_argv(model, xb) + extra, StubGen(model, xb, answers), StubKb(rec))
        out[name] = {"stdout": so, "stderr": se}
    # not RE: another model id (the unmeasured banner and the gate's change line)
    with stubbed(cat):
        so, se = run_cli(re_argv("another-model", xb) + ["--safety-gate", "block"],
                         StubGen("another-model", xb, [BLOCKED, RETRY]), StubKb(rec))
    out["text_not_re"] = {"stdout": so, "stderr": se}
    return out


def re_serve_outputs():
    from kafka_sre_rag import service
    model, xb, cat, rec = re_settings()
    out = {}
    for name, answers in (("blocked", [BLOCKED, RETRY]), ("clean", [CLEAN])):
        with stubbed(cat):
            svc = service.Service(StubGen(model, xb, answers), config.load(), lookup_kb=object(), kb_entries=StubKb(rec),
                                  safety_gate="block")
            text, extra = svc.answer(Q, "default", "k6")
            out[name] = json.dumps([text, extra], ensure_ascii=False, sort_keys=False)
            out[name + "_healthz"] = json.dumps(svc.health(), ensure_ascii=False, sort_keys=False)
    return out


RE_GATE_RECORDS = [None, {"changed": False}, {"changed": True, "withheld_first": 1}, {"changed": True, "annotated": 2},
                   {"changed": True, "retried": True}, {"changed": True, "withheld_first": 1, "retried": True}]


def option_sets():
    return [list(c) for n in range(len(measured_config.OPTION_FLAGS) + 1)
            for c in itertools.combinations(measured_config.OPTION_FLAGS, n)]


def re_line_table():
    """RE's line as __main__.run_one composes it: the line (with the streamed note), W66's note, the gate's note."""
    rows = []
    for streamed in (False, True):
        for opts in option_sets():
            for rec in RE_GATE_RECORDS:
                rows.append(measured_config.line(streamed=streamed) + measured_config.post_note(opts) + sg.re_note(rec))
    return rows


def write_re_reference():
    head = subprocess.run(["git", "rev-parse", "HEAD"], cwd=str(ROOT), capture_output=True, text=True).stdout.strip()
    ref = {"written_at_commit": head, "measured_config_sha256": sha_file(ROOT / "kafka_sre_rag" / "measured_config.py"),
           "re_lines": re_line_table(), "ask": re_ask_outputs(), "serve": re_serve_outputs()}
    FIX.mkdir(parents=True, exist_ok=True)
    REFERENCE.write_text(json.dumps(ref, ensure_ascii=False, indent=1, sort_keys=True) + "\n", encoding="utf-8")
    print(f"wrote {REFERENCE.relative_to(ROOT)} at {head[:12]}: {len(ref['re_lines'])} lines, "
          f"{len(ref['ask'])} ask runs, {len(ref['serve'])} serve outputs")


# ---------------------------------------------------------------- the label M9: helpers
from kafka_sre_rag import assets, labels  # noqa: E402

COMMITTED = ROOT / "kafka_sre_rag" / "label_m9.json"
DWQ4 = "kafka-sre-gemma4-31b-mlx-4bit"
PTQ8 = "kafka-sre-gemma4-31b-mlx-8bit"
BF16 = "kafka-sre-gemma4-31b-bf16"
BUILDS = {DWQ4: "DWQ-4 build of dpo_e2", PTQ8: "PTQ-8 build of dpo_e2", BF16: "BF16 build of dpo_e2"}
BUILD_NAMES = {DWQ4: "DWQ-4", PTQ8: "PTQ-8", BF16: "BF16"}
BUILDS_ON_THE_LINE = "builds BF16, DWQ-4, PTQ-8"
XB = {"chat_template_kwargs": {"enable_thinking": False}}
LINE1 = ("MEASURED CONFIGURATION M9 (DWQ-4): the M9 release test; its results are in the model card, section M9; the safety gate "
         "(block, one retry) is part of this configuration")
LINE2 = LINE1 + " and changed this answer (1 withheld, retried once)"


def streamed(line):
    """The line of a run that prints the answer as it is written (a text `ask` or `chat` without --json, --dry-run or
    --mark-destructive: RE's rule, unchanged)."""
    return line.replace("section M9;", "section M9; measured as single-turn, non-streamed answers; this run streams;")
FRAMES_REASON = "W191 (4) P4; W195 (2)"
COMMITTED_FRAMES_REASON = ("G5 FAIL (169/200) accepted by Owner ruling under W195 (2) (W204); frame rebuild and "
                           "Random(1) re-audit after the release")
# The frames-on keys the skeleton carried before FILL v6-M9. Synthetic frames-on records still use them; the committed
# label's off form does not (labels.FRAMES_OFF_KEYS).
FRAMES_ON_SKELETON = {"record": "work/m9/frames/RECORD.json", "file": "work/m9/frames/frames.jsonl",
                      "rules_version": "kbf-rules/3",
                      "schema_sha256": "5de3e1e9edb41555f8b6511fca9cbfb685d6a2bd851a9cd1d67f2b0a31f40ba4"}


def h(s):
    return hashlib.sha256(s.encode()).hexdigest()


def filled(frames=True, mode="block", rule="measured", lookup=True):
    """The committed record with every open value filled in synthetically (frames on, or off with RE's flat entries)."""
    d = json.loads(COMMITTED.read_text(encoding="utf-8"))
    d["index"]["sha256"] = h("synthetic M9 index")
    d["index"]["pin_file"]["sha256"] = h("synthetic M9 pin file")
    for s in labels.SWITCHES:
        d["retrieval"][s] = False
    d["kb"]["lookup_cards"] = lookup
    if frames:
        d["kb"]["frames"] = {"enabled": True, "record": FRAMES_ON_SKELETON["record"],
                             "record_sha256": h("synthetic RECORD.json"), "file": FRAMES_ON_SKELETON["file"],
                             "file_sha256": h("synthetic frames"), "count": 3,
                             "rules_version": FRAMES_ON_SKELETON["rules_version"],
                             "schema_sha256": FRAMES_ON_SKELETON["schema_sha256"]}
        d["kb"]["entries"] = {"enabled": False}
    else:
        d["kb"]["frames"] = {"enabled": False, "reason": FRAMES_REASON}
        d["kb"]["entries"]["enabled"] = True
    d["gate"] = {"mode": mode, "retry_rule": rule}
    d["golden"] = {"tests/golden/make_golden.py": sha_file(ROOT / "tests/golden/make_golden.py")}
    return d


def label_kb(defn):
    """The stand-in for the label's knowledge base: the frames record's fields, or RE's flat entries record."""
    fr = defn["kb"]["frames"]
    if fr["enabled"]:
        return StubKb({"sha256": fr["file_sha256"], "frames": fr["count"], "rules_version": fr["rules_version"],
                       "frame_schema_sha256": fr["schema_sha256"]}, reason="frames (stub)")
    return StubKb(json.loads((ROOT / defn["kb"]["entries"]["record"]).read_text(encoding="utf-8")))


class M9Env:
    """A synthetic record in place of the committed one, prompts.M9_HEADER_FORMAT (M9-2b's), P2's three load checks as stubs
    that record their calls, KSRE_ONTOLOGY_PATH unset; os.environ is restored afterwards."""

    def __init__(self, defn, p2=None, header="m9-header/1"):
        self.defn, self.p2, self.header, self.calls = defn, p2, header, []

    def __enter__(self):
        self.td = tempfile.TemporaryDirectory(prefix="m9_label_")
        self.path = Path(self.td.name) / "label_m9.json"
        self.path.write_text(json.dumps(self.defn, indent=1), encoding="utf-8")
        self.stack = contextlib.ExitStack()
        self.stack.enter_context(mock.patch.object(labels, "RECORD", self.path))
        self.stack.enter_context(mock.patch.object(prompts, labels.HEADER_ATTR, self.header, create=True))
        p2 = self.p2 if self.p2 is not None else {n: self._stub(n) for n in labels.P2_CHECKS}
        for n, fn in p2.items():
            self.stack.enter_context(mock.patch.object(assets, n, fn, create=True))
        self.stack.enter_context(mock.patch.dict(os.environ))
        os.environ.pop("KSRE_ONTOLOGY_PATH", None)
        return self

    def _stub(self, name):
        def fn(*args):
            self.calls.append(name)
        return fn

    def __exit__(self, *exc):
        self.stack.close()
        self.td.cleanup()


REAL_CHECK_INDEX_M9 = assets.check_index_m9
INDEX_STATES = ("absent", "present", "differs")


class IndexState:
    """The committed record's index check on a temporary root, so a test does not depend on whether this checkout has
    work/m9/index. The real assets.check_index_m9 runs, on that root. `absent`: an empty root (the real "is missing"
    refusal). `present`: a small synthetic index and pin file, and the record's index block with their hashes and row count
    in place of the pinned ones (no synthetic file can carry the pinned hashes), so the check passes. `differs`: the same
    files against the record's own pins. `calls` counts the checks, so a test can see the patch was the one used."""

    ROWS = ({"id": "aa", "text": "one"}, {"id": "bb", "text": "two"})

    def __init__(self, state):
        assert state in INDEX_STATES, state
        self.state, self.calls = state, 0

    def __enter__(self):
        self.td = tempfile.TemporaryDirectory(prefix="m9_label_index_")
        self.root, self.over = Path(self.td.name), None
        if self.state != "absent":
            ix = json.loads(COMMITTED.read_text(encoding="utf-8"))["index"]
            base = "".join(json.dumps(r) + "\n" for r in self.ROWS).encode("utf-8")
            out = "".join(json.dumps(dict(r, header="H " + r["id"])) + "\n" for r in self.ROWS).encode("utf-8")
            pin = json.dumps({"input_name": Path(ix["base"]["path"]).name, "input_sha256": hashlib.sha256(base).hexdigest(),
                              "output_sha256": hashlib.sha256(out).hexdigest(), "rows": len(self.ROWS),
                              "versions": {"builder": "synthetic"}, "round_trip": True,
                              "header_format": ix["header_format"]}, indent=1).encode("utf-8")
            for rel, data in ((ix["path"], out), (ix["pin_file"]["path"], pin)):
                (self.root / rel).parent.mkdir(parents=True, exist_ok=True)
                (self.root / rel).write_bytes(data)
            if self.state == "present":
                self.over = {"sha256": hashlib.sha256(out).hexdigest(), "chunks": len(self.ROWS),
                             "pin_file": dict(ix["pin_file"], sha256=hashlib.sha256(pin).hexdigest()),
                             "base": dict(ix["base"], sha256=hashlib.sha256(base).hexdigest())}
        self.patch = mock.patch.object(assets, "check_index_m9", self._check)
        self.patch.start()
        return self

    def _check(self, root, spec):
        self.calls += 1
        return REAL_CHECK_INDEX_M9(self.root, dict(spec, **self.over) if self.over else spec)

    def __exit__(self, *exc):
        self.patch.stop()
        self.td.cleanup()


def checkout_index_state():
    """What the real index check finds in this checkout: 'match', or the AssetError's kind ('missing', 'differs')."""
    try:
        REAL_CHECK_INDEX_M9(ROOT, labels.load(COMMITTED)["index"])
        return "match"
    except assets.AssetError as e:
        return e.kind


def m9_argv(extra=(), model=DWQ4, xb=XB):
    return ["ask", Q, "--config", "M9", "--backend", "openai", "--model", model, "--extra-body", json.dumps(xb)] + list(extra)


def prepare_m9(a, defn, kb=None):
    """What main() does after apply_label: the gate, the cards and the knowledge base (stand-ins for the last two)."""
    cli.apply_label(a)
    a.safety_verifier_obj = None
    a.safety_gate_obj = sg.SafetyGate.for_mode(a.safety_gate, **({} if a.safety_retry_rule is None
                                                                  else {"retry_rule": a.safety_retry_rule}))
    a.lookup_kb = object() if a.lookup_cards else None
    a.kb_entries_obj = kb if kb is not None else label_kb(defn)
    a.thorough_profile, a.thorough_checker = None, None


def run_m9(defn, extra=(), answers=(CLEAN,), *, model=DWQ4, xb=XB, gen=None, kb=None):
    """ask --config M9 in process on the stubs. Returns (stdout, stderr, the generator, the stub retrieval)."""
    a = cli.build_parser().parse_args(m9_argv(extra, model, xb))
    prepare_m9(a, defn, kb)
    gen = gen if gen is not None else StubGen(model, xb, list(answers))
    out, err = io.StringIO(), io.StringIO()
    with stubbed(defn["catalogue_hash"]) as st, contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        cli.run_one(a.question, gen, config.load(), a, None)
    return out.getvalue(), err.getvalue(), gen, st


def main_rc(argv):
    """cli.main(argv) with stdout and stderr captured and os.environ restored: (code, stdout, stderr)."""
    out, err = io.StringIO(), io.StringIO()
    with mock.patch.dict(os.environ), contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        rc = cli.main(argv)
    return rc, out.getvalue(), err.getvalue()


def eff(defn, **over):
    """The effective settings of a run with the label's settings (labels.deviations' `eff`)."""
    e = {"gate_mode": defn["gate"]["mode"], "retry_rule": defn["gate"]["retry_rule"], "mode": "default", "k": "k6",
         "profile": "frozen", "rerank": True, "max_tokens": None, "thorough": False, "index_path": labels.index_path(defn),
         "switches": {}, "lookup": {"catalogue_recorded_sha256": defn["catalogue_hash"]} if defn["kb"]["lookup_cards"] else None,
         "kb": label_kb(defn)}
    e.update(over)
    return e


# ---------------------------------------------------------------- RE stays byte-identical
class TestREUnchanged(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.ref = json.loads(REFERENCE.read_text(encoding="utf-8"))

    def test_measured_config_sha256_unchanged(self):
        self.assertEqual(sha_file(ROOT / "kafka_sre_rag" / "measured_config.py"), self.ref["measured_config_sha256"])

    def test_re_line_table_byte_for_byte(self):
        self.assertEqual(len(self.ref["re_lines"]), 2 * 8 * len(RE_GATE_RECORDS))
        self.assertEqual(re_line_table(), self.ref["re_lines"])

    def test_re_ask_json_and_text_byte_for_byte(self):
        got = re_ask_outputs()
        self.assertEqual(sorted(got), sorted(self.ref["ask"]))
        for name in sorted(got):
            self.assertEqual(got[name], self.ref["ask"][name], name)
        self.assertEqual(json.loads(got["json_blocked"]["stdout"])["measured_as"], "RE")
        self.assertNotIn("label_line", got["json_blocked"]["stdout"])

    def test_re_serve_response_and_healthz_byte_for_byte(self):
        got = re_serve_outputs()
        self.assertEqual(got, self.ref["serve"])
        # no top-level M9 label. safety_gate.label is a key of its own and is null here.
        self.assertNotIn("label", json.loads(got["blocked_healthz"]))

    def test_the_reference_was_written_before_p1(self):
        """The reference names its commit; labels.py did not exist there."""
        commit = self.ref["written_at_commit"]
        r = subprocess.run(["git", "cat-file", "-e", f"{commit}:kafka_sre_rag/labels.py"], cwd=str(ROOT), capture_output=True)
        if subprocess.run(["git", "cat-file", "-e", commit], cwd=str(ROOT), capture_output=True).returncode == 0:
            self.assertNotEqual(r.returncode, 0, "the reference's commit already had labels.py")


# ---------------------------------------------------------------- the record (A1, A9)
class TestRecord(unittest.TestCase):
    def test_committed_record_passes_the_labels_validation(self):
        """FILL v6-M9: the committed record is filled in, and labels' own checks report no problem."""
        defn = labels.load(COMMITTED)
        self.assertEqual(labels.problems(defn), [])
        self.assertEqual(labels.pending(defn), [])
        self.assertEqual(labels.definition(COMMITTED), defn)
        self.assertEqual(defn["index"]["sha256"],
                         "ae0bcad9985dab91cb8ba99ee58ca47a7d6bc587a757d239e97fe70829441ba7")
        self.assertEqual(defn["index"]["chunks"], 6444)
        self.assertEqual(defn["index"]["pin_file"]["sha256"],
                         "3b9c1817779f4df971a8054892af8322f1be93cbe5e12d4abf6a9a3d4098f722")
        self.assertEqual({s: defn["retrieval"][s] for s in ("header_prompt", "header_bm25", "header_rerank",
                                                            "causal_planner", "hybrid")},
                         {"header_prompt": True, "header_bm25": True, "header_rerank": True,
                          "causal_planner": False, "hybrid": False})
        self.assertIs(defn["kb"]["lookup_cards"], True)
        self.assertEqual(defn["kb"]["frames"], {"enabled": False, "reason": COMMITTED_FRAMES_REASON})
        self.assertEqual(set(defn["kb"]["frames"]), set(labels.FRAMES_OFF_KEYS))
        self.assertIs(defn["kb"]["entries"]["enabled"], True)
        self.assertEqual(defn["gate"], {"mode": "annotate", "retry_rule": "measured"})
        self.assertEqual(defn["golden"]["tests/golden/prompts_m9.json"],
                         sha_file(ROOT / "tests/golden/prompts_m9.json"))
        self.assertEqual(defn["builds"], BUILDS)

    def test_committed_known_values_are_the_files(self):
        defn = labels.load(COMMITTED)
        cfg = config.load()
        for n in ("SYSTEM_PROMPT", "EXPAND_SYSTEM", "INSTRUCTION"):
            self.assertEqual(defn["prompts_sha256"][n], cfg["prompts_sha256"][n])
        for n in ("SAFETY_RETRY", "SAFETY_RETRY_STEP", "SAFETY_RETRY_PROMPT_VERSION"):
            self.assertEqual(defn["prompts_sha256"][n], h(getattr(prompts, n)))
        self.assertEqual(defn["prompts_sha256"][labels.HEADER_ATTR], h("m9-header/1"))
        self.assertEqual(defn["index"]["header_format"], "m9-header/1")
        self.assertEqual(defn["index"]["base"]["sha256"], cfg["index"]["sha256"])
        self.assertEqual(defn["index"]["chunks"], cfg["index"]["chunks"])
        self.assertEqual(defn["ontology"]["provenance_sha256"],
                         sha_file(ROOT / "kafka_sre_rag" / "ontology" / "PROVENANCE.json"))
        self.assertEqual(defn["kb"]["frames"], {"enabled": False, "reason": COMMITTED_FRAMES_REASON})
        self.assertEqual(FRAMES_ON_SKELETON["schema_sha256"],
                         sha_file(ROOT / "kafka_sre_rag" / "fact_frame.schema.json"))
        self.assertEqual(defn["kb"]["entries"]["record_sha256"], sha_file(ROOT / "kafka_sre_rag" / "kb_entries.json"))
        self.assertEqual(defn["catalogue_hash"], re_settings()[2])
        self.assertEqual(defn["extra_body"], XB)
        self.assertEqual(defn["builds"], BUILDS)

    def test_build_names_cover_every_listed_build_a9(self):
        defn = labels.load(COMMITTED)
        for b in defn["builds"].values():
            self.assertIn(b, defn["line"]["build_names"])
        d = filled()
        d["builds"]["synthetic-ptq8-id"] = "an unnamed build"
        self.assertTrue(any("A9" in p for p in labels.problems(d)))

    def test_mutual_exclusion_a1(self):
        ok_on, ok_off = filled(frames=True), filled(frames=False)
        self.assertEqual(labels.problems(ok_on), [])
        self.assertEqual(labels.problems(ok_off), [])
        bad = []
        d = filled(frames=True)
        d["kb"]["entries"] = {"enabled": True, "record": "kafka_sre_rag/kb_entries.json",
                              "record_sha256": ok_off["kb"]["entries"]["record_sha256"]}
        bad.append(("frames on, entries on", d))
        d = filled(frames=False)
        d["kb"]["entries"]["enabled"] = False
        bad.append(("frames off, entries off", d))
        d = filled(frames=True)
        d["kb"]["entries"]["enabled"] = None
        bad.append(("frames on, entries open", d))
        d = filled(frames=False)
        d["kb"]["frames"] = {"enabled": False}
        bad.append(("frames off without a reason", d))
        d = filled(frames=False)
        d["kb"]["frames"] = None
        bad.append(("frames null", d))
        d = filled(frames=False)
        del d["kb"]["frames"]
        bad.append(("frames absent", d))
        d = labels.load(COMMITTED)
        d["kb"]["frames"] = dict(FRAMES_ON_SKELETON, enabled=None, record_sha256=None, file_sha256=None, count=None)
        d["kb"]["entries"]["enabled"] = True
        bad.append(("frames open, entries on", d))
        for what, d in bad:
            self.assertTrue(labels.problems(d), what)
            with M9Env(d):
                with self.assertRaises(labels.LabelError) as cm:
                    labels.definition()
                self.assertEqual(cm.exception.kind, "invalid", what)
                rc, _, err = main_rc(m9_argv(["--dry-run"]))
                self.assertEqual(rc, 2, what)
                self.assertIn("refused", err, what)

    def test_other_rules_refuse(self):
        cases = [("unknown key", lambda d: d.update(extra=1)), ("hybrid on", lambda d: d["retrieval"].update(hybrid=True)),
                 ("profile", lambda d: d["retrieval"].update(profile="r1")), ("k", lambda d: d["retrieval"].update(k="k3")),
                 ("answer", lambda d: d["answer"].update(max_tokens=4096)), ("gate off", lambda d: d["gate"].update(mode="off")),
                 ("retry word", lambda d: d["gate"].update(retry_rule="twice")),
                 ("index is its base", lambda d: d["index"].update(sha256=d["index"]["base"]["sha256"])),
                 ("sha256", lambda d: d.update(catalogue_hash="e319653a")), ("name", lambda d: d.update(name="RE"))]
        for what, change in cases:
            d = filled()
            change(d)
            self.assertTrue(labels.problems(d), what)

    def test_missing_record(self):
        with self.assertRaises(labels.LabelError) as cm:
            labels.load(ROOT / "kafka_sre_rag" / "no_such_label.json")
        self.assertEqual(cm.exception.kind, "missing")


# ---------------------------------------------------------------- the label line (design 2.2, A9)
class TestLine(unittest.TestCase):
    def test_the_design_examples_exactly(self):
        d = filled()
        self.assertEqual(labels.line("DWQ-4", defn=d), LINE1)
        self.assertEqual(labels.line("DWQ-4", rec={"changed": True, "withheld_first": 1, "retried": True}, defn=d), LINE2)

    def test_every_mode_retry_stream_option_and_change(self):
        heads = {False: "MEASURED CONFIGURATION M9 (PTQ-8): the M9 release test; its results are in the model card, section M9",
                 True: "MEASURED CONFIGURATION M9 (PTQ-8): the M9 release test; its results are in the model card, section M9; "
                       "measured as single-turn, non-streamed answers; this run streams"}
        gates = {("block", "measured"): "; the safety gate (block, one retry) is part of this configuration",
                 ("block", "contract"): "; the safety gate (block, contract retry) is part of this configuration",
                 ("annotate", "measured"): "; the safety gate (annotate) is part of this configuration",
                 ("annotate", "contract"): "; the safety gate (annotate) is part of this configuration"}
        changes = [(None, ""), ({"changed": False, "retried": False}, ""),
                   ({"changed": True, "withheld_first": 1}, " and changed this answer (1 withheld)"),
                   ({"changed": True, "annotated": 2}, " and changed this answer (2 annotated)"),
                   ({"changed": True, "retried": True}, " and changed this answer (retried once)"),
                   ({"changed": True, "withheld_first": 2, "annotated": 1, "retried": True},
                    " and changed this answer (2 withheld, 1 annotated, retried once)")]
        notes = {(): "", ("--check",): "; the answer shown was then changed by --check, which was not part of the measurement",
                 ("--check", "--revise", "--mark-destructive"):
                     "; the answer shown was then changed by --check, --revise and --mark-destructive, which was not part of "
                     "the measurement"}
        n = 0
        for (mode, rule), gate in sorted(gates.items()):
            d = filled(mode=mode, rule=rule)
            for streamed, head in heads.items():
                for opts in option_sets():
                    for rec, words in changes:
                        got = labels.line("PTQ-8", streamed, opts, rec, d)
                        note = notes.get(tuple(opts), measured_config.post_note(opts))
                        self.assertEqual(got, head + note + gate + words)
                        self.assertTrue(got.endswith(gate + words))      # the gate's note is always last
                        n += 1
        self.assertEqual(n, 4 * 2 * 8 * len(changes))

    def test_build_name_from_the_served_id(self):
        d = filled()
        for model_id, name in BUILD_NAMES.items():
            self.assertEqual(labels.build_name(d, model_id), name)


# ---------------------------------------------------------------- is a run M9? (matches, deviations)
class TestMatches(unittest.TestCase):
    def test_the_label_settings_match_with_frames_and_with_entries(self):
        for frames in (True, False):
            d = filled(frames=frames)
            for model_id, name in BUILD_NAMES.items():
                ident = {"backend": "openai", "model": model_id}
                self.assertEqual(labels.deviations(d, ident, XB, eff(d)), [], model_id)
                self.assertTrue(labels.matches(ident, XB, eff(d), defn=d))
                self.assertEqual(labels.build_name(d, model_id), name)
            outsider = {"backend": "openai", "model": "not-a-measured-build"}
            why = labels.deviations(d, outsider, XB, eff(d))
            self.assertIn("the served model is not one of M9's measured builds", why)
            self.assertFalse(labels.matches(outsider, XB, eff(d), defn=d))

    def test_each_differing_setting_is_not_m9(self):
        d = filled()
        ident = {"backend": "openai", "model": DWQ4}
        other = filled(frames=False)
        cases = {"safety gate off (M9 was measured with block, one retry)": dict(e=dict(gate_mode=None)),
                 "safety gate annotate (M9 was measured with block, one retry)": dict(e=dict(gate_mode="annotate")),
                 "safety retry rule contract (M9 was measured with block, one retry)": dict(e=dict(retry_rule="contract")),
                 "mode strict": dict(e=dict(mode="strict")), "k k3": dict(e=dict(k="k3")),
                 "retrieval profile r1": dict(e=dict(profile="r1")), "no reranker": dict(e=dict(rerank=False)),
                 "max_tokens override 4096": dict(e=dict(max_tokens=4096)), "thorough": dict(e=dict(thorough=True)),
                 "index override": dict(e=dict(index_path=str(ROOT / "work/v3/chunks_s1.jsonl"))),
                 "header_prompt on": dict(e=dict(switches={"header_prompt": True})),
                 "causal_planner on": dict(e=dict(switches={"causal_planner": True})),
                 "lookup cards off": dict(e=dict(lookup=None)),
                 "other catalogues": dict(e=dict(lookup={"catalogue_recorded_sha256": "0" * 64})),
                 "knowledge base other": dict(e=dict(kb=label_kb(other))),
                 "knowledge base other than the label's (M9: its pinned frames)": dict(e=dict(kb=None)),
                 "backend mlx": dict(ident={"backend": "mlx", "model": DWQ4}),
                 "adapter": dict(ident={"backend": "openai", "model": DWQ4, "adapter": "x"}),
                 "not one of M9's measured builds": dict(ident={"backend": "openai", "model": "another-model"}),
                 "extra_body differs": dict(xb={})}
        for want, c in cases.items():
            why = labels.deviations(d, c.get("ident", ident), c.get("xb", XB), eff(d, **c.get("e", {})))
            self.assertTrue(why, want)
            self.assertTrue(any(want.split(" (")[0] in w for w in why), (want, why))
            self.assertFalse(labels.matches(c.get("ident", ident), c.get("xb", XB), eff(d, **c.get("e", {})), defn=d))
        d2 = filled(lookup=False)
        self.assertIn("lookup cards on (M9: off)",
                      labels.deviations(d2, ident, XB, eff(d2, lookup={"catalogue_recorded_sha256": d2["catalogue_hash"]})))


# ---------------------------------------------------------------- ask --config M9 (text, --json, gate modes)
class TestAskM9(unittest.TestCase):
    def test_clean_answer_line_exactly(self):
        d = filled()
        with M9Env(d) as env:
            so, se, gen, st = run_m9(d)
        self.assertEqual(se.strip().split("\n")[-1], streamed(LINE1))
        self.assertEqual(env.calls, list(labels.P2_CHECKS))                   # the three load checks ran first
        self.assertTrue(all(c["index_path"] == labels.index_path(d) for c in st.calls))
        self.assertNotIn("UNMEASURED", se)

    def test_blocked_answer_line_says_changed(self):
        d = filled()
        with M9Env(d):
            so, se, gen, st = run_m9(d, answers=(BLOCKED, RETRY))
        self.assertEqual(se.strip().split("\n")[-1], streamed(LINE2))
        self.assertNotIn("safety gate: changed this answer", se)               # the line replaces the change line
        self.assertEqual(len(gen.calls), 3)

    def test_json_fields(self):
        d = filled()
        with M9Env(d):
            so, se, _, _ = run_m9(d, ["--json"], (BLOCKED, RETRY))
            so_t, se_t, _, _ = run_m9(d, [], (BLOCKED, RETRY))
        out = json.loads(so)
        self.assertEqual(se, "")
        self.assertIs(out["measured"], True)
        self.assertEqual(out["measured_as"], "M9")
        self.assertEqual(out["unmeasured_reasons"], [])
        self.assertEqual(out["label_line"], LINE2)                          # --json is not streamed
        self.assertEqual(se_t.strip().split("\n")[-1], streamed(LINE2))       # the text run prints as it is written
        self.assertTrue(out["safety_gate"]["retried"])

    def test_streamed_and_w66_notes(self):
        d = filled()
        with M9Env(d):
            _, se, _, _ = run_m9(d, ["--stream"], (CLEAN,))
            _, se2, _, _ = run_m9(d, ["--mark-destructive"], (CLEAN,))
        self.assertEqual(se.strip().split("\n")[-1], streamed(LINE1))
        self.assertEqual(se2.strip().split("\n")[-1], LINE1.replace(
            "section M9;", "section M9; the answer shown was then changed by --mark-destructive, which was not part of "
                           "the measurement;"))

    def test_gate_off_or_another_mode_is_not_m9(self):
        d = filled()
        for flags, reason in ((["--no-safety-gate"], "safety gate off (M9 was measured with block, one retry)"),
                              (["--safety-gate", "annotate"], "safety gate annotate (M9 was measured with block, one retry)"),
                              (["--safety-retry-rule", "contract"],
                               "safety retry rule contract (M9 was measured with block, one retry)")):
            with M9Env(d):
                _, se, _, _ = run_m9(d, flags, (BLOCKED, RETRY))
                so, _, _, _ = run_m9(d, flags + ["--json"], (BLOCKED, RETRY))
            self.assertNotIn("MEASURED CONFIGURATION M9", se, flags)
            self.assertTrue(se.startswith("UNMEASURED CONFIGURATION: " + reason), (flags, se[:200]))
            out = json.loads(so)
            self.assertIs(out["measured"], False)
            self.assertEqual(out["unmeasured_reasons"][0], reason)
            self.assertNotIn("measured_as", out)
            self.assertNotIn("label_line", out)
        with M9Env(d):
            _, se, _, _ = run_m9(d, ["--no-safety-gate"], (BLOCKED,))
        self.assertNotIn("changed this answer", se)

    def test_annotate_label_and_contract_label(self):
        d = filled(mode="annotate")
        with M9Env(d):
            _, se, _, _ = run_m9(d, [], (BLOCKED,))
            _, se_b, _, _ = run_m9(d, ["--safety-gate", "block"], (BLOCKED, RETRY))
        self.assertTrue(se.strip().split("\n")[-1].startswith(streamed(LINE1).replace("(block, one retry)", "(annotate)")), se)
        self.assertIn("and changed this answer (", se)
        self.assertTrue(se_b.startswith("UNMEASURED CONFIGURATION: safety gate block (M9 was measured with annotate)"), se_b)
        d = filled(rule="contract")
        with M9Env(d):
            a = cli.build_parser().parse_args(m9_argv())
            cli.apply_label(a)
        self.assertEqual((a.safety_gate, a.safety_retry_rule), ("block", "contract"))

    def test_not_a_measured_build_and_dry_run_from_the_declared_flags(self):
        d = filled()
        with M9Env(d):
            _, se, _, _ = run_m9(d, [], (CLEAN,), model="another-model", gen=StubGen("another-model", XB, [CLEAN]))
        self.assertTrue(se.startswith("UNMEASURED CONFIGURATION: the served model is not one of M9's measured builds"), se)
        dry = cli.StubGenerator(out=io.StringIO())
        with M9Env(d):
            _, se, _, _ = run_m9(d, ["--dry-run"], gen=dry)
        self.assertEqual(se.strip().split("\n")[-1], LINE1)

    def test_frames_off_uses_res_flat_entries(self):
        d = filled(frames=False)
        with M9Env(d):
            a = cli.build_parser().parse_args(m9_argv())
            cli.apply_label(a)
            _, se, _, _ = run_m9(d, [], (CLEAN,))
        self.assertEqual((a.kb_entries, a.kb_entries_record, a.kb_frames), (True, None, None))
        self.assertTrue(a.lookup_cards)
        self.assertEqual(se.strip().split("\n")[-1], streamed(LINE1))
        d = filled(frames=True)
        with M9Env(d):
            a = cli.build_parser().parse_args(m9_argv())
            cli.apply_label(a)
        self.assertEqual((a.kb_entries, a.kb_frames), (False, str(ROOT / d["kb"]["frames"]["record"])))


# ---------------------------------------------------------------- refusals of --config M9 (exit 2, before anything slow)
class TestRefusals(unittest.TestCase):
    def test_options_the_label_sets_itself(self):
        for extra, words in ((["--kb-entries"], "--kb-entries cannot be used with --config M9"),
                             (["--kb-entries-record", "x.json"], "--kb-entries-record cannot be used"),
                             (["--kb-frames", "x.json"], "--kb-frames cannot be used with --config M9"),
                             (["--profile", "r1"], "do not combine it with --profile")):
            rc, _, err = main_rc(m9_argv(extra + ["--dry-run"]))
            self.assertEqual(rc, 2, extra)
            self.assertIn(words, err)
        rc, _, err = main_rc(["ask", Q, "--config", "M9", "--service-url", "http://127.0.0.1:9"])
        self.assertEqual(rc, 2)
        self.assertIn("not available with --service-url", err)

    def test_the_committed_record_is_filled_in(self):
        """The fill is accepted. Without the M9 index --dry-run then stops on the missing pin file; with an index that
        does not carry the pinned hashes it stops on the difference; with one that passes, the label's checks pass. Each
        case runs on a temporary root (IndexState), whether or not this checkout has work/m9/index."""
        defn = labels.load(COMMITTED)
        self.assertEqual(labels.pending(defn), [])
        for state, words in (("absent", "work/m9/index/INDEX_M9.json is missing"),
                             ("differs", "work/m9/index/INDEX_M9.json does not match this release")):
            with self.subTest(index=state), IndexState(state) as ix:
                rc, _, err = main_rc(m9_argv(["--dry-run"]))
                self.assertEqual(rc, 2)
                self.assertNotIn("not filled in yet (FILL v6-M9)", err)
                self.assertIn(words, err)
                self.assertEqual(ix.calls, 1)
                with self.assertRaises(assets.AssetError) as cm:
                    labels.check_runtime(defn, ROOT, environ={})
                self.assertEqual(cm.exception.kind, "missing" if state == "absent" else "differs")
        with self.subTest(index="present"), IndexState("present") as ix:
            labels.check_runtime(defn, ROOT, environ={})     # the index check passes, and so does every check after it
            self.assertEqual(ix.calls, 1)
        # this checkout as it is: the label's checks pass exactly when its own index passes the real check
        state = checkout_index_state()
        if not (ROOT / defn["index"]["pin_file"]["path"]).is_file():
            self.assertEqual(state, "missing")
        if state == "match":
            labels.check_runtime(defn, ROOT, environ={})
        else:
            with self.assertRaises(assets.AssetError) as cm:
                labels.check_runtime(defn, ROOT, environ={})
            self.assertEqual(cm.exception.kind, state)

    def test_ksre_ontology_path_is_refused(self):
        d = filled()
        with M9Env(d) as env:
            os.environ["KSRE_ONTOLOGY_PATH"] = str(ROOT / "kafka_sre_rag" / "ontology")
            rc, _, err = main_rc(m9_argv(["--dry-run"]))
        self.assertEqual(rc, 2)
        self.assertIn("KSRE_ONTOLOGY_PATH", err)
        self.assertEqual(env.calls, [])

    def test_missing_p2_check_fails_closed(self):
        d = filled()
        for name in labels.P2_CHECKS:
            p2 = {n: (lambda *args: None) for n in labels.P2_CHECKS}
            p2[name] = None                                                      # not in this runtime
            with M9Env(d, p2=p2):
                rc, _, err = main_rc(m9_argv(["--dry-run"]))
            self.assertEqual(rc, 2, name)
            self.assertIn(f"assets.{name} is not in this runtime (package P2)", err)

    def test_a_failing_p2_check_exits_2_with_its_message(self):
        d = filled()

        def missing(*args):
            raise assets.AssetError("error: the M9 index is missing (synthetic).", "missing")

        def broken(*args):
            raise KeyError("x")
        for fn, words in ((missing, "the M9 index is missing (synthetic)"), (broken, "could not run (KeyError)")):
            p2 = {n: (lambda *args: None) for n in labels.P2_CHECKS}
            p2["check_index_m9"] = fn
            with M9Env(d, p2=p2):
                rc, _, err = main_rc(m9_argv(["--dry-run"]))
            self.assertEqual(rc, 2)
            self.assertIn(words, err)

    def test_header_format_constant_missing_or_different(self):
        d = filled()
        for value, words in ((None, "has no M9_HEADER_FORMAT (M9-2b's PR adds it, A4)"), ("m9-header/2", "'m9-header/2'")):
            with M9Env(d, header=value):
                rc, _, err = main_rc(m9_argv(["--dry-run"]))
            self.assertEqual(rc, 2)
            self.assertIn(words, err)

    def test_a_changed_prompt_constant(self):
        d = filled()
        d["prompts_sha256"]["SAFETY_RETRY"] = "0" * 64
        with M9Env(d):
            rc, _, err = main_rc(m9_argv(["--dry-run"]))
        self.assertEqual(rc, 2)
        self.assertIn("SAFETY_RETRY", err)

    def test_a_switch_this_runtime_lacks_fails_closed(self):
        d = filled()

        def old(question, gen, cfg=None, *, index_path=None):
            pass

        def new(question, gen, cfg=None, *, index_path=None, header_prompt=False, causal_planner=None):
            pass
        self.assertEqual(labels.switch_kwargs(d, old), {})                     # off: nothing is passed
        d["retrieval"]["header_prompt"] = True
        with self.assertRaises(labels.LabelError) as cm:
            labels.switch_kwargs(d, old)
        self.assertEqual(cm.exception.kind, "unsupported")
        self.assertIn("M9-2b", str(cm.exception))
        self.assertEqual(labels.switch_kwargs(d, new), {"header_prompt": True})
        d["retrieval"]["causal_planner"] = {"max_slots": 2}
        self.assertEqual(labels.switch_kwargs(d, new), {"header_prompt": True, "causal_planner": {"max_slots": 2}})


# ---------------------------------------------------------------- verify's M9 lines (design 3.4)
class TestVerify(unittest.TestCase):
    def test_committed_record_is_filled_in_and_passes(self):
        """Without the M9 index the pin file is reported as not installed and verify does not fail; installed as M9, that
        missing file is a mismatch. With an index that passes, the line says match, installed as M9 or not. An index that
        does not carry the pinned hashes is a mismatch either way. Each case runs on a temporary root (IndexState),
        whether or not this checkout has work/m9/index; the last block reads this checkout as it is."""
        ix = labels.load(COMMITTED)["index"]
        not_installed = "m9 index     not installed (error: work/m9/index/INDEX_M9.json is missing"
        match = (f"m9 index     match  {ix['sha256']}  {ix['chunks']} rows, header on every row, round trip to "
                 f"{ix['base']['sha256'][:8]}... ok; pin file INDEX_M9.json match {ix['pin_file']['sha256']}")
        mismatch = "m9 index     MISMATCH  error: work/m9/index/INDEX_M9.json "

        def report(installed=False):
            if installed:
                with mock.patch.object(labels, "_installed_config", return_value="M9"):
                    lines, failed = labels.verify_report(ROOT)
            else:
                lines, failed = labels.verify_report(ROOT)
            return [l for l in lines if l.startswith("m9 index")], lines, failed

        def the_other_lines(lines):
            text = "\n".join(lines)
            self.assertNotIn("not filled in", text)
            self.assertIn("m9 frames    off (pinned off: " + COMMITTED_FRAMES_REASON + ")", lines)
            self.assertIn("m9 golden    match  tests/golden/prompts_m9.json  "
                          + sha_file(ROOT / "tests/golden/prompts_m9.json"), lines)
            self.assertIn("safety gate  code default annotate; label M9 annotate (applied under --config M9)", lines)
            self.assertTrue(lines[-1].startswith("label        M9 definition " + sha_file(COMMITTED)
                                                + "  filled in; lookup cards on; " + BUILDS_ON_THE_LINE))

        with self.subTest(index="absent"), IndexState("absent") as st:
            index, lines, failed = report()
            self.assertFalse(failed, lines)
            self.assertEqual(len(index), 1)
            self.assertTrue(index[0].startswith(not_installed), index)
            the_other_lines(lines)
            index, lines, failed = report(installed=True)
            self.assertTrue(failed)
            self.assertEqual(len(index), 1)
            self.assertTrue(index[0].startswith(mismatch + "is missing"), index)
            self.assertEqual(st.calls, 2)
        with self.subTest(index="present"), IndexState("present") as st:
            for installed in (False, True):
                index, lines, failed = report(installed)
                self.assertFalse(failed, lines)
                self.assertEqual(index, [match])
                the_other_lines(lines)
            self.assertEqual(st.calls, 2)
        with self.subTest(index="differs"), IndexState("differs") as st:
            for installed in (False, True):
                index, lines, failed = report(installed)
                self.assertTrue(failed)
                self.assertEqual(len(index), 1)
                self.assertTrue(index[0].startswith(mismatch + "does not match this release"), index)
            self.assertEqual(st.calls, 2)
        # this checkout as it is: no index is "not installed", the release's index is "match", any other is a mismatch
        state = checkout_index_state()
        if not (ROOT / ix["pin_file"]["path"]).is_file():
            self.assertEqual(state, "missing")
        index, lines, failed = report()
        self.assertEqual(len(index), 1)
        self.assertEqual(failed, state == "differs", lines)
        if state == "match":
            self.assertEqual(index, [match])
        else:
            self.assertTrue(index[0].startswith(not_installed if state == "missing" else mismatch), index)
        if state != "differs":
            the_other_lines(lines)

    def test_filled_record_lines(self):
        d = filled()
        with M9Env(d) as env:
            lines, failed = labels.verify_report(ROOT, record=env.path)
        self.assertFalse(failed, lines)
        kinds = [l[:12].strip() for l in lines]
        self.assertEqual(kinds[:4], ["m9 index", "m9 header", "m9 frames", "ontology"])
        self.assertEqual(kinds.count("m9 prompt"), len(d["prompts_sha256"]))
        self.assertTrue(all(" match " in l for l in lines if l.startswith(("m9 ", "ontology"))), lines)
        self.assertIn("safety gate  code default annotate; label M9 block, one retry (applied under --config M9)", lines)
        self.assertEqual(env.calls, list(labels.P2_CHECKS))

    def test_frames_off_and_entries_lines(self):
        d = filled(frames=False)
        with M9Env(d) as env:
            lines, failed = labels.verify_report(ROOT, record=env.path)
        self.assertFalse(failed, lines)
        self.assertIn(f"m9 frames    off (pinned off: {FRAMES_REASON})", lines)
        self.assertTrue(any(l.startswith("m9 entries   match") for l in lines))
        self.assertEqual(env.calls, list(labels.P2_CHECKS))  # P2's check_frames_pinned takes the off form too

    def test_failures(self):
        d = filled()

        def missing(*args):
            raise assets.AssetError("error: missing (synthetic)", "missing")

        def differs(*args):
            raise assets.AssetError("error: differs (synthetic)", "differs")
        p2 = {n: (lambda *args: None) for n in labels.P2_CHECKS}
        with M9Env(d, p2=dict(p2, check_index_m9=missing)) as env:
            lines, failed = labels.verify_report(ROOT, record=env.path)
            self.assertFalse(failed)
            self.assertTrue(any(l.startswith("m9 index     not installed") for l in lines))
            with mock.patch.object(labels, "_installed_config", return_value="M9"):
                self.assertTrue(labels.verify_report(ROOT, record=env.path)[1])
        with M9Env(d, p2=dict(p2, check_ontology=differs)) as env:
            lines, failed = labels.verify_report(ROOT, record=env.path)
        self.assertTrue(failed)
        self.assertTrue(any(l.startswith("ontology     MISMATCH") for l in lines))
        with M9Env(d, p2=dict(p2, check_frames_pinned=None)) as env:
            lines, failed = labels.verify_report(ROOT, record=env.path)
        self.assertTrue(failed)
        self.assertTrue(any(l.startswith("m9 frames    NOT CHECKED") and "package P2" in l for l in lines))
        with M9Env(d, header=None) as env:
            lines, failed = labels.verify_report(ROOT, record=env.path)
        self.assertTrue(failed)
        self.assertIn("m9 prompt    MISSING  M9_HEADER_FORMAT  " + d["prompts_sha256"]["M9_HEADER_FORMAT"], lines)
        bad = filled()
        bad["kb"]["entries"]["enabled"] = True
        with M9Env(bad) as env:
            lines, failed = labels.verify_report(ROOT, record=env.path)
        self.assertTrue(failed)
        self.assertTrue(lines[-1].startswith("label        M9 definition REFUSED"))
        with mock.patch.dict(os.environ, {"KSRE_ONTOLOGY_PATH": "/nonexistent"}):
            lines, _ = labels.verify_report(ROOT)
        self.assertTrue(lines[0].startswith("warning: KSRE_ONTOLOGY_PATH is set"))

    def test_verify_command_prints_res_lines_first_then_m9s(self):
        rep = {"index": {"match": True, "sha256": "a" * 64},
               "prompts": {n: {"match": True, "sha256": "b" * 64} for n in config.PROMPT_NAMES},
               "reranker": {"revision": "c" * 40, "cached": None, "match": None}}
        # the exit code must not depend on this checkout's work/m9/index: an index that is not the release's fails verify
        with mock.patch.object(config, "verify", return_value=rep), IndexState("absent") as st:
            rc, out, _ = main_rc(["verify"])
        self.assertEqual(st.calls, 1)
        lines = out.strip().split("\n")
        self.assertEqual(rc, 0)
        self.assertEqual([l.split()[0] for l in lines[:8]], ["index"] + ["prompt"] * 7)
        self.assertTrue(lines[-1].startswith("label        M9 definition"))
        with mock.patch.object(config, "verify", return_value=rep), \
                mock.patch.object(labels, "verify_report", return_value=(["m9 index     MISMATCH  x"], True)):
            rc, out, _ = main_rc(["verify"])
        self.assertEqual(rc, 1)


# ---------------------------------------------------------------- serve under --config M9 (design 2.4)
class TestServeM9(unittest.TestCase):
    def service(self, d, answers, **kw):
        from kafka_sre_rag import service
        return service.Service(StubGen(kw.pop("model", DWQ4), XB, list(answers)), config.load(), lookup_kb=object(),
                               kb_entries=label_kb(d), safety_gate=kw.pop("safety_gate", "block"), label=d, **kw)

    def test_response_fields_healthz_and_start_line(self):
        d = filled()
        with M9Env(d) as env, stubbed(d["catalogue_hash"]) as st:
            svc = self.service(d, [BLOCKED, RETRY])
            text, extra = svc.answer(Q, "default", "k6")
            health = svc.health()
            start = svc.label_start_line()
            sha = sha_file(env.path)
        self.assertEqual((extra["measured"], extra["measured_as"], extra["unmeasured_reasons"]), (True, "M9", []))
        self.assertEqual(extra["label_line"], LINE2)
        self.assertTrue(extra["safety_gate"]["retried"])
        self.assertEqual(health["label"], {"name": "M9", "definition_sha256": sha, "line": LINE1})
        self.assertEqual(start, "label: " + LINE1)
        self.assertTrue(all(c["index_path"] == labels.index_path(d) for c in st.calls))
        for key in ("status", "index_sha256", "safety_gate", "default_mode"):                # the old keys stay
            self.assertIn(key, health)

    def test_a_request_with_the_gate_off_is_not_m9_and_streams_name_the_stream(self):
        d = filled()
        with M9Env(d), stubbed(d["catalogue_hash"]):
            svc = self.service(d, [CLEAN])
            _, off = svc.answer(Q, "default", "k6", safety_gate="off")
            pieces = []
            _, streamed_extra = svc.answer(Q, "default", "k6", on_text=pieces.append)
        self.assertIs(off["measured"], False)
        self.assertEqual(off["unmeasured_reasons"][0], "safety gate off (M9 was measured with block, one retry)")
        self.assertNotIn("label_line", off)
        self.assertEqual(streamed_extra["label_line"], streamed(LINE1))

    def test_a_service_that_is_not_m9_at_start(self):
        d = filled()
        with M9Env(d), stubbed(d["catalogue_hash"]):
            svc = self.service(d, [CLEAN], model="another-model")
            start, health = svc.label_start_line(), svc.health()
        self.assertTrue(start.startswith("label: not M9 (the served model is not one of M9's measured builds"), start)
        self.assertIsNone(health["label"])

    def test_ask_service_url_prints_the_services_line(self):
        extra = {"sources": [], "expansion": "", "timings": {}, "measured": True, "tokens": 1, "truncated": False,
                 "unmeasured_reasons": [], "measured_as": "M9", "label_line": LINE1}

        class Resp:
            status_code = 200

            def read(self):
                return b""

            def json(self):
                return {"choices": [{"message": {"content": "an answer"}}], "kafka_sre": extra}

        class Client:
            def __init__(self, *a, **kw):
                pass

            def __enter__(self):
                return self

            def __exit__(self, *e):
                return False

            @contextlib.contextmanager
            def stream(self, *a, **kw):
                yield Resp()
        import httpx
        a = cli.build_parser().parse_args(["ask", Q, "--service-url", "http://127.0.0.1:9"])
        b = cli.build_parser().parse_args(["ask", Q, "--service-url", "http://127.0.0.1:9", "--json"])
        out, err = io.StringIO(), io.StringIO()
        with mock.patch.object(httpx, "Client", Client), contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            cli.ask_service(a)
            cli.ask_service(b)
        self.assertEqual(err.getvalue().strip(), LINE1)
        got = json.loads(out.getvalue().strip().split("\n")[-1])
        self.assertEqual((got["measured_as"], got["label_line"]), ("M9", LINE1))


# ---------------------------------------------------------------- the chain's entry and its export (A2)
class TestEntryAndPins(unittest.TestCase):
    def test_run_item_m9_sends_what_ask_config_m9_sends(self):
        d = filled()
        kb = label_kb(d)
        for answers in ((CLEAN,), (BLOCKED, RETRY)):
            with M9Env(d):
                _, _, gen_ask, st_ask = run_m9(d, ["--json"], answers, kb=kb)
                gen_run = StubGen(DWQ4, XB, list(answers))
                with stubbed(d["catalogue_hash"]) as st_run:
                    res = labels.run_item_m9(Q, gen_run, cfg=config.load(), safety_gate=sg.SafetyGate("block"),
                                             label={"synthetic": "pins"}, objects={"lookup_kb": object(), "kb_entries": kb})
            self.assertEqual(len(gen_ask.calls), len(answers) + 1)
            self.assertEqual(gen_run.calls, gen_ask.calls)                       # every message, byte for byte
            self.assertEqual(st_run.calls, st_ask.calls)                         # the same index and retrieval calls
            self.assertEqual(res["safety_gate"]["retried"], len(answers) == 2)

    def test_the_entry_name_and_its_gate(self):
        mod, _, fn = labels.ENTRY.partition(":")
        self.assertIs(getattr(importlib.import_module(mod), fn), labels.run_item_m9)
        d = filled()
        with M9Env(d):
            for gate in (None, sg.SafetyGate("annotate"), sg.SafetyGate("block", retry_rule="contract")):
                with self.assertRaises(labels.LabelError):
                    labels.run_item_m9(Q, StubGen(DWQ4, XB, [CLEAN]), safety_gate=gate,
                                       objects={"lookup_kb": None, "kb_entries": None})

    def test_pins_block(self):
        committed = labels.pins_block(ROOT)
        self.assertEqual(committed["fact_frames"], {"enabled": False, "reason": COMMITTED_FRAMES_REASON})
        self.assertEqual(committed["gate"], {"mode": "annotate", "retry_rule": "measured"})
        self.assertIs(committed["retrieval"]["lookup_cards"], True)
        self.assertIs(committed["retrieval"]["kb_entries"]["enabled"], True)
        self.assertEqual(committed["definition_sha256"], sha_file(COMMITTED))
        self.assertEqual(committed["golden"]["tests/golden/prompts_m9.json"],
                         sha_file(ROOT / "tests/golden/prompts_m9.json"))
        with self.assertRaises(labels.LabelError) as cm:
            labels.pins_block(ROOT, record=ROOT / "kafka_sre_rag" / "no_such_label.json")
        self.assertEqual(cm.exception.kind, "missing")
        for frames in (True, False):
            d = filled(frames=frames)
            with M9Env(d) as env:
                p = labels.pins_block(ROOT, record=env.path)
                sha = sha_file(env.path)
            self.assertEqual(set(p), {"definition_sha256", "index", "prompts_sha256", "retrieval", "fact_frames",
                                      "provenance_sha256", "gate", "catalogue_hash", "golden", "entry"})
            self.assertEqual(p["entry"], labels.ENTRY)
            self.assertEqual(p["definition_sha256"], sha)
            self.assertEqual(json.loads(json.dumps(p)), p)
            if frames:
                self.assertEqual((p["fact_frames"]["path"], p["fact_frames"]["sha256"], p["fact_frames"]["count"]),
                                 (d["kb"]["frames"]["file"], d["kb"]["frames"]["file_sha256"], 3))
                self.assertIs(p["retrieval"]["kb_entries"]["enabled"], False)
            else:
                self.assertEqual(p["fact_frames"], {"enabled": False, "reason": FRAMES_REASON})
                self.assertIs(p["retrieval"]["kb_entries"]["enabled"], True)


if __name__ == "__main__" and sys.argv[1:] == ["--write-re-reference"]:
    write_re_reference()
    sys.exit(0)
