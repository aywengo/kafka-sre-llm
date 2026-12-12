"""M9 header-prompt golden: tests/golden/prompts_m9.json.

The constants and the synthetic pack are recomputed with no work/ data. The questions test
checks the index when work/m9/index/chunks_m9.jsonl is present. It recomputes the 40 questions
only when that file's sha256 is the one recorded in the golden file and
work/v3/real_exp_base.jsonl is present. An absent index, or an index whose sha256 differs,
skips the whole questions test. An absent questions file still checks the index, including a
question recorded as skipped (k6 ids not in this index), then skips the per-question
comparison. A present questions file that is wrong fails. A missing golden file is a failure.

The real index is not in this tree, and prompts_m9.json is written by the conductor, so the
comparison tests fail with "file missing" until that file exists.
"""
import contextlib
import hashlib
import io
import json
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from kafka_sre_rag import kb_entries, kb_frames  # noqa: E402
from kafka_sre_rag import prompts as P  # noqa: E402

GOLDEN = ROOT / "tests/golden/prompts_m9.json"
PACKS = ROOT / "tests/golden/packs_k6_k3_40.json"


def load_generator():
    import importlib.util
    spec = importlib.util.spec_from_file_location(
        "make_golden_m9", ROOT / "tests/golden/make_golden_m9.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


G = load_generator()


def golden_state():
    """The real golden file's bytes, or None when it is absent. The generator's refusal tests
    write only to a temporary path, so this must be the same before and after each of them."""
    return GOLDEN.read_bytes() if GOLDEN.is_file() else None


def h(s):
    return {"sha256": hashlib.sha256(s.encode("utf-8")).hexdigest(), "len": len(s)}


def k6_ids():
    rows = json.loads(PACKS.read_text(encoding="utf-8"))["rows"]
    ids = []
    seen = set()
    for row in rows:
        for cid in row["k6"]:
            if cid not in seen:
                seen.add(cid)
                ids.append(cid)
    return ids


def write_index(path, ids, empty_header=None):
    lines = []
    for n, cid in enumerate(ids):
        header = "" if cid == empty_header else "apache-kafka | doc | T%d" % n
        row = {"id": cid, "source": "apache-kafka", "title": "T%d" % n, "path": "raw/a/%d.md" % n,
               "text": "synthetic excerpt %d" % n, "header": header}
        lines.append(json.dumps(row, sort_keys=True))
    Path(path).write_text("\n".join(lines) + "\n", encoding="utf-8")


def write_questions(path, n=40):
    lines = [json.dumps({"id": "q%d" % i, "question": "synthetic question %d" % i, "expansion": "terms"})
             for i in range(1, n + 1)]
    Path(path).write_text("\n".join(lines) + "\n", encoding="utf-8")


# Only an absent questions file skips. A present file that is wrong still fails.
QUESTIONS_ABSENT_REASON = "work/v3/real_exp_base.jsonl absent"


def compare_questions(case, index_path, questions_path, gold):
    """Index checks, then the per-question comparison.

    The index digest and any check that needs no question text run whenever the index
    matches the golden file. The per-question comparison is skipped only when the
    questions file is absent. A present file is loaded: a row without a question, a
    count that differs, or rendered hashes that differ all fail.
    """
    reason = G.questions_skip_reason(index_path, gold["index"]["sha256"])
    if reason:
        case.skipTest(reason)
    by_id, n_rows, digest = G.load_index(index_path)
    case.assertEqual(gold["index"], {
        "name": G.INDEX_NAME, "sha256": digest, "rows": n_rows,
        "packs": {"name": PACKS.name, "sha256": hashlib.sha256(PACKS.read_bytes()).hexdigest()},
    })
    pack_rows = G.read_packs(G.PACKS)
    case.assertEqual(len(pack_rows), 40)
    case.assertEqual(set(gold["questions"]), {str(i) for i in range(1, 41)})
    for i, row in enumerate(pack_rows, 1):
        got = gold["questions"][str(i)]
        missing = sum(1 for cid in row["k6"] if cid not in by_id)
        if missing or "skipped" in got:
            case.assertEqual(got, {"skipped": "k6 ids not in this index", "missing": missing})
    if not Path(questions_path).is_file():
        case.skipTest(QUESTIONS_ABSENT_REASON)
    texts = G.load_question_texts(pack_rows, questions_path)
    steps = G.example_steps()
    for i, (row, question) in enumerate(zip(pack_rows, texts), 1):
        got = gold["questions"][str(i)]
        missing = sum(1 for cid in row["k6"] if cid not in by_id)
        if missing or "skipped" in got:
            case.assertEqual(got, {"skipped": "k6 ids not in this index", "missing": missing})
            continue
        chunks = G.chunks_for(by_id, row["k6"])
        case.assertEqual(h(P.user_message(question, chunks, header_prompt=True)), got["user_k6"], i)
        case.assertEqual(h(P.pack_text_m9(chunks)), got["pack_k6"], i)
        retry = P.safety_retry_messages(question, chunks, steps, header_prompt=True)[1]["content"]
        case.assertEqual(h(retry), got["retry_k6"], i)
        case.assertNotIn(G.CARDS, P.user_message(question, chunks, header_prompt=True))


class CompareToGolden(unittest.TestCase):
    """Recomputed constants, synthetic renderings and, when the index matches, the 40 questions."""

    def golden(self):
        if not GOLDEN.is_file():
            self.fail("file missing: tests/golden/prompts_m9.json")
        return json.loads(GOLDEN.read_text(encoding="utf-8"))

    def test_constants(self):
        gold = self.golden()
        self.assertEqual(G.constants_record(), gold["constants"])
        self.assertEqual(h(P.SYSTEM_PROMPT), gold["constants"]["SYSTEM_PROMPT"])
        self.assertEqual(h(P.INSTRUCTION), gold["constants"]["INSTRUCTION"])
        fmt = gold["constants"]["M9_HEADER_FORMAT"]
        self.assertEqual(fmt["value"], P.M9_HEADER_FORMAT)
        self.assertEqual({"sha256": fmt["sha256"], "len": fmt["len"]}, h(P.M9_HEADER_FORMAT))

    def test_settings_and_note(self):
        gold = self.golden()
        self.assertEqual(gold["settings"], {
            "header_prompt": True, "header_bm25": True, "header_rerank": True,
            "mode": "default", "k": "k6"})
        self.assertEqual(gold["_note"], G.NOTE)
        self.assertEqual(set(gold), {"_note", "settings", "constants", "synthetic", "index", "questions"})

    def test_synthetic(self):
        gold = self.golden()
        self.assertEqual(gold["synthetic"], G.synthetic_record())
        for name, (m9_text, re_text) in G.synthetic_texts().items():
            self.assertNotEqual(m9_text, re_text, name)
            self.assertEqual(gold["synthetic"][name]["m9"], h(m9_text), name)
            self.assertEqual(gold["synthetic"][name]["re"], h(re_text), name)
            self.assertNotEqual(gold["synthetic"][name]["m9"]["sha256"],
                                gold["synthetic"][name]["re"]["sha256"], name)

    def test_questions(self):
        compare_questions(self, G.DEFAULT_INDEX, G.DEFAULT_QUESTIONS, self.golden())


class SyntheticProperties(unittest.TestCase):
    """Always run: the fixed pack, no work/ data, no golden file."""

    def test_pack_shape(self):
        self.assertEqual(len(G.CHUNKS), 3)
        self.assertEqual([c["title"] for c in G.CHUNKS].count(""), 1)
        for chunk in G.CHUNKS:
            self.assertTrue(chunk["header"])

    def test_each_m9_rendering_differs_from_re(self):
        texts = G.synthetic_texts()
        self.assertEqual(set(texts), {
            "user_message", "user_message_cards", "user_message_entry", "user_message_frame",
            "pack_text", "retry_user_message", "retry_user_message_cards"})
        for name, (m9_text, re_text) in texts.items():
            self.assertNotEqual(m9_text, re_text, name)
            self.assertNotEqual(h(m9_text), h(re_text), name)

    def test_cards_follow_the_excerpts(self):
        m9_text, re_text = G.synthetic_texts()["user_message_cards"]
        for text in (m9_text, re_text):
            self.assertLess(text.index(P.pack_text(G.CHUNKS) if text is re_text else P.pack_text_m9(G.CHUNKS)),
                            text.index(G.CARDS))
            self.assertLess(text.index(G.CARDS), text.index("\n\nQuestion:"))
        retry, _ = G.synthetic_texts()["retry_user_message_cards"]
        self.assertLess(retry.index(G.CARDS), retry.index("\n\nQuestion:"))
        self.assertIn(G.example_steps()[0]["label"], retry)

    def test_kb_items_carry_no_header(self):
        entry = G.entry_pack_item(G.ENTRY)
        frame = G.frame_pack_item(G.FRAME)
        self.assertEqual(entry["id"], kb_entries.PACK_PREFIX + G.ENTRY["id"])
        self.assertTrue(entry["entry"])
        self.assertNotIn("frame", entry)
        self.assertNotIn("header", entry)
        self.assertEqual(frame["id"], kb_frames.PACK_PREFIX + G.FRAME["id"])
        self.assertTrue(frame["frame"])
        self.assertTrue(frame["entry"])
        self.assertNotIn("header", frame)
        # Same objects the library appends. KbFrames.item keeps entry=True and sets frame=True.
        self.assertEqual(entry, kb_entries.KbEntries([G._kb_row(G.ENTRY)]).item(G.ENTRY["id"]))
        # KbFrames.item is the entry item with the frames prefix and frame=True. super() rejects a bare KbEntries.
        same = kb_entries.KbEntries([G._kb_row(G.FRAME)]).item(G.FRAME["id"])
        self.assertEqual(frame["source"], same["source"])
        self.assertEqual(frame["title"], same["title"])
        self.assertEqual(frame["path"], same["path"])
        self.assertEqual(frame["text"], same["text"])
        self.assertEqual(frame["entry_id"], same["entry_id"])
        for item in (entry, frame):
            got = P.pack_text_m9([G.CHUNKS[0], item])
            self.assertEqual(got, G.CHUNKS[0]["header"] + "\n" + P.pack_text([G.CHUNKS[0]])
                             + "\n\n" + P.pack_text([item]))
            self.assertNotIn(item["text"], G.CHUNKS[0]["header"])
        entry_msg, _ = G.synthetic_texts()["user_message_entry"]
        frame_msg, _ = G.synthetic_texts()["user_message_frame"]
        self.assertIn(P.pack_text([entry]), entry_msg)
        self.assertIn(P.pack_text([frame]), frame_msg)
        self.assertNotIn(entry["id"], entry_msg)
        self.assertNotIn(frame["id"], frame_msg)
        # The entry block is pack_text alone: no header line between the third chunk and the entry.
        third = P.pack_text([G.CHUNKS[2]])
        self.assertIn(G.CHUNKS[2]["header"] + "\n" + third + "\n\n" + P.pack_text([entry]), entry_msg)
        self.assertIn(G.CHUNKS[2]["header"] + "\n" + third + "\n\n" + P.pack_text([frame]), frame_msg)

    def test_retry_uses_the_safety_example_step(self):
        self.assertEqual(G.example_steps(), G.safety_module().EXAMPLE_STEPS)
        retry, re_retry = G.synthetic_texts()["retry_user_message"]
        direct = P.safety_retry_messages(G.QUESTION, G.CHUNKS, G.safety_module().EXAMPLE_STEPS,
                                         header_prompt=True)[1]["content"]
        self.assertEqual(retry, direct)
        self.assertNotEqual(re_retry, direct)


class SkipReason(unittest.TestCase):
    def test_absent_index(self):
        with tempfile.TemporaryDirectory() as tmp:
            missing = Path(tmp) / "work/m9/index/chunks_m9.jsonl"
            reason = G.questions_skip_reason(missing, "a" * 64)
        self.assertIsNotNone(reason)
        self.assertIn("absent", reason)
        self.assertIn("work/", reason)
        self.assertIn("chunks_m9.jsonl", reason)

    def test_hash_mismatch(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "chunks_m9.jsonl"
            write_index(path, ["only"])
            reason = G.questions_skip_reason(path, "b" * 64)
            self.assertIsNotNone(reason)
            self.assertIn("does not match", reason)
            self.assertIn("b" * 64, reason)
            digest = G.file_sha256(path)
            self.assertIsNone(G.questions_skip_reason(path, digest))


class SmallIndex(unittest.TestCase):
    def test_question_record_matches_the_prompt_functions(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "chunks_m9.jsonl"
            write_index(path, ["c1", "c2"])
            by_id, n_rows, digest = G.load_index(path)
            self.assertEqual(n_rows, 2)
            self.assertEqual(digest, hashlib.sha256(path.read_bytes()).hexdigest())
            chunks = G.chunks_for(by_id, ["c2", "c1"])
            self.assertEqual([c["id"] for c in chunks], ["c2", "c1"])
            question = "synthetic question for the small index"
            got = G.question_record(question, chunks)
            self.assertEqual(got["user_k6"], h(P.user_message(question, chunks, header_prompt=True)))
            self.assertEqual(got["pack_k6"], h(P.pack_text_m9(chunks)))
            retry = P.safety_retry_messages(question, chunks, G.example_steps(), header_prompt=True)[1]["content"]
            self.assertEqual(got["retry_k6"], h(retry))
            plain = P.user_message(question, chunks)
            self.assertNotEqual(plain, P.user_message(question, chunks, header_prompt=True))

    def test_questions_carried_on_the_pack_rows_need_no_file(self):
        rows = [{"k6": ["c1"], "question": "from the row"}]
        self.assertEqual(G.load_question_texts(rows, Path("/no/such/questions.jsonl")), ["from the row"])

    def test_empty_header_and_missing_id_on_a_small_index(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "chunks_m9.jsonl"
            write_index(path, ["c1", "c2"], empty_header="c2")
            with self.assertRaises(G.Refuse) as raised:
                G.load_index(path)
            self.assertIn("lacks a non-empty header", str(raised.exception))
            self.assertIn("c2", str(raised.exception))
            write_index(path, ["c1"])
            by_id, _, _ = G.load_index(path)
            with self.assertRaises(G.Refuse) as raised:
                G.chunks_for(by_id, ["c1", "missing-id"])
            self.assertIn("missing-id", str(raised.exception))
            self.assertIn("not in the index", str(raised.exception))


class GeneratorRefusals(unittest.TestCase):
    def setUp(self):
        self.golden_before = golden_state()

    def run_main(self, argv):
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            code = G.main(argv)
        return code, err.getvalue(), out.getvalue()

    def test_missing_index_writes_nothing(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "prompts_m9.json"
            missing = Path(tmp) / "no-index.jsonl"
            code, err, _out = self.run_main(["--index", str(missing), str(out)])
            self.assertEqual(code, 2)
            self.assertIn("index missing", err)
            self.assertFalse(out.exists())
            self.assertEqual(golden_state(), self.golden_before)

    def test_k6_id_not_in_the_index_writes_nothing(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "prompts_m9.json"
            index = Path(tmp) / "chunks_m9.jsonl"
            write_index(index, ["not-a-real-k6-id"])
            code, err, _out = self.run_main(["--index", str(index), str(out)])
            self.assertEqual(code, 2)
            self.assertIn("not in the index", err)
            self.assertFalse(out.exists())

    def test_row_without_a_header_writes_nothing(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "prompts_m9.json"
            index = Path(tmp) / "chunks_m9.jsonl"
            ids = k6_ids()
            write_index(index, ids, empty_header=ids[0])
            code, err, _out = self.run_main(["--index", str(index), str(out)])
            self.assertEqual(code, 2)
            self.assertIn("lacks a non-empty header", err)
            self.assertIn(ids[0], err)
            self.assertFalse(out.exists())

    def test_overwrite_refused_unless_force(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "prompts_m9.json"
            out.write_text("keep\n", encoding="utf-8")
            index = Path(tmp) / "chunks_m9.jsonl"
            questions = Path(tmp) / "questions.jsonl"
            ids = k6_ids()
            write_index(index, ids)
            write_questions(questions)
            code, err, _out = self.run_main(["--index", str(index), "--questions", str(questions), str(out)])
            self.assertEqual(code, 2)
            self.assertIn("--force", err)
            self.assertEqual(out.read_text(encoding="utf-8"), "keep\n")
            code, err, stdout = self.run_main(["--index", str(index), "--questions", str(questions),
                                               "--force", str(out)])
            self.assertEqual(code, 0, err)
            self.assertIn("wrote ", stdout)
            written = out.read_text(encoding="utf-8")
            self.assertTrue(written.endswith("\n"))
            payload = json.loads(written)
            self.assertEqual(set(payload["questions"]), {str(i) for i in range(1, 41)})
            self.assertEqual(payload["index"]["name"], "chunks_m9.jsonl")
            self.assertEqual(payload["index"]["rows"], len(ids))
            self.assertEqual(payload["index"]["sha256"], hashlib.sha256(index.read_bytes()).hexdigest())
            self.assertEqual(payload["index"]["packs"], {
                "name": "packs_k6_k3_40.json",
                "sha256": hashlib.sha256(PACKS.read_bytes()).hexdigest(),
            })
            self.assertEqual(payload["settings"]["mode"], "default")
            self.assertNotIn("synthetic question", written)
            self.assertNotIn("synthetic excerpt", written)
            self.assertEqual(written, json.dumps(payload, indent=1, sort_keys=True) + "\n")
            # A second forced write replaces the file; without --force it stays byte for byte.
            before = out.read_bytes()
            code, err, _out = self.run_main(["--index", str(index), "--questions", str(questions), str(out)])
            self.assertEqual(code, 2)
            self.assertEqual(out.read_bytes(), before)
            self.assertEqual(golden_state(), self.golden_before)

    def test_force_does_not_replace_a_file_when_the_index_is_missing(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "prompts_m9.json"
            out.write_text("keep\n", encoding="utf-8")
            code, err, _out = self.run_main(["--index", str(Path(tmp) / "missing.jsonl"), "--force", str(out)])
            self.assertEqual(code, 2)
            self.assertIn("index missing", err)
            self.assertEqual(out.read_text(encoding="utf-8"), "keep\n")

    def test_missing_question_file_writes_nothing(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "prompts_m9.json"
            index = Path(tmp) / "chunks_m9.jsonl"
            write_index(index, k6_ids())
            missing = Path(tmp) / "no-questions.jsonl"
            code, err, _out = self.run_main(["--index", str(index), "--questions", str(missing), str(out)])
            self.assertEqual(code, 2)
            self.assertIn("question texts", err)
            self.assertFalse(out.exists())


def disjoint_rows(n):
    """The first n pack rows whose k6 ids appear in no other row, and every pack row."""
    rows = json.loads(PACKS.read_text(encoding="utf-8"))["rows"]
    counts = {}
    for row in rows:
        for cid in row["k6"]:
            counts[cid] = counts.get(cid, 0) + 1
    picked = [i for i, row in enumerate(rows) if all(counts[cid] == 1 for cid in row["k6"])]
    if len(picked) < n:
        raise AssertionError("packs file has %d rows with k6 ids no other row uses; need %d" % (len(picked), n))
    return rows, picked[:n]


def ids_except(rows, omit):
    """k6 ids from rows, dropping every id that belongs to a row index in omit."""
    drop = set()
    for i in omit:
        drop.update(rows[i]["k6"])
    ids = []
    seen = set()
    for row in rows:
        for cid in row["k6"]:
            if cid in drop or cid in seen:
                continue
            seen.add(cid)
            ids.append(cid)
    return ids


class PackRowGaps(unittest.TestCase):
    def setUp(self):
        self.golden_before = golden_state()

    """A pack row whose k6 ids are absent is skipped. More than two such rows, or a present id with no header, refuses."""

    def run_main(self, argv):
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            code = G.main(argv)
        return code, err.getvalue(), out.getvalue()

    def test_one_row_with_absent_ids_is_recorded_as_skipped(self):
        rows, picked = disjoint_rows(1)
        target = picked[0]
        missing = len(rows[target]["k6"])
        qnum = target + 1
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "prompts_m9.json"
            index = Path(tmp) / "chunks_m9.jsonl"
            questions = Path(tmp) / "questions.jsonl"
            kept = ids_except(rows, picked)
            write_index(index, kept)
            write_questions(questions)
            code, err, stdout = self.run_main(["--index", str(index), "--questions", str(questions), str(out)])
            self.assertEqual(code, 0, err)
            self.assertIn("wrote ", stdout)
            self.assertEqual(
                [line for line in err.splitlines() if "skipped:" in line],
                ["question %d skipped: %d k6 ids not in the index" % (qnum, missing)])
            for cid in rows[target]["k6"]:
                self.assertNotIn(cid, err)
                self.assertNotIn(cid, stdout)
            self.assertNotIn("synthetic question", err)
            written = out.read_text(encoding="utf-8")
            self.assertNotIn("synthetic question", written)
            payload = json.loads(written)
            self.assertEqual(payload["questions"][str(qnum)],
                             {"skipped": "k6 ids not in this index", "missing": missing})
            self.assertEqual(payload["index"]["packs"], {
                "name": "packs_k6_k3_40.json",
                "sha256": hashlib.sha256(PACKS.read_bytes()).hexdigest(),
            })
            by_id, n_rows, _digest = G.load_index(index)
            self.assertEqual(n_rows, len(kept))
            other = 1 if qnum != 1 else 2
            chunks = G.chunks_for(by_id, rows[other - 1]["k6"])
            self.assertEqual(payload["questions"][str(other)],
                             G.question_record("synthetic question %d" % other, chunks))
            for i in range(1, 41):
                rec = payload["questions"][str(i)]
                if i == qnum:
                    continue
                self.assertEqual(set(rec), {"user_k6", "pack_k6", "retry_k6"}, i)
            self.assertEqual(golden_state(), self.golden_before)

    def test_three_rows_with_absent_ids_refuses(self):
        rows, picked = disjoint_rows(3)
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "prompts_m9.json"
            index = Path(tmp) / "chunks_m9.jsonl"
            write_index(index, ids_except(rows, picked))
            code, err, _out = self.run_main(["--index", str(index), str(out)])
            self.assertEqual(code, 2)
            self.assertFalse(out.exists())
            self.assertIn("3 questions have k6 ids not in the index", err)
            lines = [line for line in err.splitlines() if line.startswith("question ")]
            self.assertEqual(lines, [
                "question %d skipped: %d k6 ids not in the index" % (i + 1, len(rows[i]["k6"]))
                for i in picked])
            for i in picked:
                for cid in rows[i]["k6"]:
                    self.assertNotIn(cid, err)
            self.assertNotIn("synthetic question", err)
            self.assertEqual(golden_state(), self.golden_before)

    def test_present_id_without_a_header_still_refuses(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "prompts_m9.json"
            index = Path(tmp) / "chunks_m9.jsonl"
            present = k6_ids()[0]
            write_index(index, k6_ids(), empty_header=present)
            code, err, _out = self.run_main(["--index", str(index), str(out)])
            self.assertEqual(code, 2)
            self.assertIn("lacks a non-empty header", err)
            self.assertIn(present, err)
            self.assertNotIn("skipped", err)
            self.assertFalse(out.exists())
            self.assertEqual(golden_state(), self.golden_before)


def pinned_index_stand_in(tmp):
    """A temp tree whose index is the one the golden copy pins, and no questions file.

    Questions the golden records as skipped have that many of their k6 ids left out,
    the same way the pinned index does, so the index-only skip record still matches.
    The copy's index.sha256 and row count are this stand-in file's.
    """
    rows = json.loads(PACKS.read_text(encoding="utf-8"))["rows"]
    gold = json.loads(GOLDEN.read_text(encoding="utf-8"))
    counts = {}
    for row in rows:
        for cid in row["k6"]:
            counts[cid] = counts.get(cid, 0) + 1
    drop = set()
    for i, row in enumerate(rows):
        got = gold["questions"][str(i + 1)]
        if "skipped" not in got:
            continue
        unique = [cid for cid in row["k6"] if counts[cid] == 1]
        need = got["missing"]
        if not isinstance(need, int) or len(unique) < need:
            raise AssertionError("question %d records %s missing and has %d unique k6 ids"
                                 % (i + 1, need, len(unique)))
        drop.update(unique[:need])
    kept = []
    seen = set()
    for row in rows:
        for cid in row["k6"]:
            if cid in drop or cid in seen:
                continue
            seen.add(cid)
            kept.append(cid)
    index = Path(tmp) / "work/m9/index/chunks_m9.jsonl"
    index.parent.mkdir(parents=True)
    write_index(index, kept)
    questions = Path(tmp) / "work/v3/real_exp_base.jsonl"
    _by_id, n_rows, digest = G.load_index(index)
    gold["index"]["sha256"] = digest
    gold["index"]["rows"] = n_rows
    return index, questions, gold


class QuestionsFile(unittest.TestCase):
    """The pinned index with no questions file skips. A present but wrong file fails."""

    def test_pinned_index_and_absent_questions_file_skips(self):
        with tempfile.TemporaryDirectory() as tmp:
            index, questions, gold = pinned_index_stand_in(tmp)
            self.assertTrue(index.is_file())
            self.assertFalse(questions.exists())
            with self.assertRaises(unittest.SkipTest) as caught:
                compare_questions(self, index, questions, gold)
        self.assertEqual(str(caught.exception), QUESTIONS_ABSENT_REASON)
        self.assertIn("work/v3/real_exp_base.jsonl", str(caught.exception))
        self.assertIn("absent", str(caught.exception))

    def test_row_without_a_question_fails(self):
        with tempfile.TemporaryDirectory() as tmp:
            index, questions, gold = pinned_index_stand_in(tmp)
            questions.parent.mkdir(parents=True)
            lines = []
            for i in range(1, 41):
                row = {"id": "q%d" % i, "expansion": "terms"}
                if i != 1:
                    row["question"] = "synthetic question %d" % i
                lines.append(json.dumps(row))
            questions.write_text("\n".join(lines) + "\n", encoding="utf-8")
            self.assert_refuses(index, questions, gold, "lacks a question")

    def test_different_count_fails(self):
        with tempfile.TemporaryDirectory() as tmp:
            index, questions, gold = pinned_index_stand_in(tmp)
            questions.parent.mkdir(parents=True)
            write_questions(questions, n=3)
            self.assert_refuses(index, questions, gold, "has 3 questions, the packs file has 40 rows")

    def test_different_rendered_hash_fails(self):
        with tempfile.TemporaryDirectory() as tmp:
            index, questions, gold = pinned_index_stand_in(tmp)
            questions.parent.mkdir(parents=True)
            write_questions(questions, n=40)
            needle = gold["questions"]["1"]["user_k6"]["sha256"]
            self.assertNotIn("skipped", gold["questions"]["1"])
            try:
                compare_questions(self, index, questions, gold)
            except unittest.SkipTest as exc:
                self.fail("skipped (%s)" % exc)
            except AssertionError as exc:
                self.assertIn(needle, str(exc))
            else:
                self.fail("expected the per-question comparison to fail")

    def assert_refuses(self, index, questions, gold, text):
        try:
            compare_questions(self, index, questions, gold)
        except unittest.SkipTest as exc:
            self.fail("skipped (%s)" % exc)
        except G.Refuse as exc:
            self.assertIn(text, str(exc))
        else:
            self.fail("expected Refuse")


if __name__ == "__main__":
    unittest.main()
