#!/usr/bin/env python3
"""M8 (KAF-5) B231: line J's answer chain (Q4's answers), the helpers of scripts/m8_line_j.sh. CPU only: no model, no server request.

Line J (fit plan v2; freeze 1.0, 1.2, 5 and 6.1): RE's answers to the judged set (eval/m8/judged/items.jsonl, 250 cases) by five arms,
each one scripts/m8_gen.py answer run, unchanged, on the same message rows, so the arms are paired:
  J0 baseline  RE's served 4-bit build (P-11, read only from the model server's folder), on the 100 ids of baseline_ids.txt (H-05)
  J1 dpo_bf16  line I's fused DPO checkpoint                       J2 ctl_bf16  line I's fused matched control
  J3 dpo_4bit  line I's PTQ-4 export of the DPO checkpoint         J4 ctl_4bit  line I's PTQ-4 export of the control
The order is J0, J1, J2, J3, J4: sections 5 and 6.1 ask for the same batch size, backend and precision path within a pair (P-71,
P-84), not for interleaved generation. J0 needs nothing of line I.
B232: J1 to J4 run only when line I's work/m8/line_i_e<E>.done exists and its `line_j_arms` names the arm as ready (DPO-BF16,
control-BF16, DPO-4, control-4, B230's names). Without that file: "not started" (exit 4), as for a missing marker. An arm it does
not name as ready is skipped, not refused (check-arm exits EXIT_NOT_READY, 7), and the next arm goes on; the skip is recorded as
"not ready in line I". The --marker and --pin overrides still apply on top. J0 is unchanged.

The rows (step JR, CPU): scripts/m8_build_rows.py --prompts-only --terms-file work/m8/terms_eval/terms.jsonl (H-32's RE-written terms,
sha256 pinned) on the judged items, once, into work/m8/line_j/rows/judged_rows.jsonl (+ .ids.jsonl), with the baseline's 100 rows
copied byte for byte into baseline_rows.jsonl; rows.json records every sha256 and a later night refuses a file that differs.
The settings (section 5): batch 8 (P-84), greedy (temperature 0), RE's max_tokens 2048 (kafka_sre_rag/frozen.json), thinking off,
RE's reply parsing; seed 0, recorded (m8_gen uses a seed only when the temperature is above 0). They are written once per arm into
work/m8/line_j/answers/<arm>.meta.json with the model's tree hash (night 2's rule), the rows' and the case list's sha256, m8_gen.py's
sha256 and the source of m8_train.render_prompt; a resume with other settings is refused with the fields named (m8_gen refuses its
own settings file's differences too).
Outputs, per arm: answers/<arm>.jsonl (m8_gen's rows {id, answer, prompt_tokens, gen_tokens, secs, truncated, empty, model}: what
m8_blind.py bundle --answers ARM=FILE reads, with --prompts ARM=rows/judged_rows.jsonl for the material), m8_gen's own
<arm>.jsonl.settings.json and <arm>.jsonl.done, and the chain's <arm>.meta.json and <arm>.done (counts, pins, wall time, peak
memory, tokens). A case without a row is missing: counted here, scored 1 by bundle and score (P-05, R9).
The cutoff (W105; B231): no new item starts after --cutoff (default 08:30). The watch lets the batch that began before the cutoff
finish, and sends SIGTERM to the GUARD (never the job, never SIGKILL) when the next batch would begin; the rows written stay and the
next night resumes the same arm by id with the same settings.
No answer, question or rubric text is printed by this file: it reads ids, flags and token counts.
"""
import argparse
import datetime as dt
import glob
import hashlib
import json
import math
import os
import re
import signal
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
for _p in (str(ROOT), str(ROOT / "scripts")):
    if _p not in sys.path:
        sys.path.insert(0, _p)
import m8_gen as G  # noqa: E402  read_jsonl, portable, re_settings, default_base_tokenizer: unchanged

EXIT_FAILED, EXIT_REFUSED, EXIT_SANITY, EXIT_NOT_STARTED, EXIT_CUTOFF, EXIT_INPUTS = 1, 2, 3, 4, 5, 6
EXIT_NOT_READY = 7                    # B232: check-arm's "not ready in line I" (the chain skips the arm; never a chain exit code)
LINE_I_ARM = {"J1": "DPO-BF16", "J2": "control-BF16", "J3": "DPO-4", "J4": "control-4"}   # line_i_e<E>.done's line_j_arms (B230)
NOT_READY = "not ready in line I"
STEPS = ("J0", "J1", "J2", "J3", "J4")
ARM = {"J0": ("baseline", "4bit", "the operational baseline, RE's served 4-bit build (P-11), read only"),
       "J1": ("dpo_bf16", "bf16", "DPO, line I's fused BF16 checkpoint"),
       "J2": ("ctl_bf16", "bf16", "the matched control, line I's fused BF16 checkpoint"),
       "J3": ("dpo_4bit", "4bit", "DPO, line I's PTQ-4 export"),
       "J4": ("ctl_4bit", "4bit", "the matched control, line I's PTQ-4 export")}
RE_NAME = "mlx-community/gemma-4-31b-it-4bit"            # eval/m7/release_test/configs.json, RE (P-11)
RE_REVISION = "696d436c404745a59f30e4939a658162b0a9e57f"
RE_TREE = "6e2d641e951db4edb6fa3d2336464b3ac76782b91d662a0c73f62f65e559794f"   # B199, B211: night 2's tree hash, 42 files
PINS = {"items": "49e64f46ecd2fbb7829f025f2a660e08d06d060ba60fec2738af65c388ef784f",       # eval/m8/judged/items.jsonl, 250
        "baseline_ids": "85fc409643cb766ed498444f10ea2c8ae1ff442b6fa32f6cb18e36633ee35968",  # H-05, freeze 1.2 (B184, B191)
        "terms": "f6c29db55877566520ac3eee763db68ac38f05cc74c149c786df85398a1e8d9d"}         # H-32, freeze 5 (B202)
N_ITEMS, N_BASELINE = 250, 100
BATCH, TEMP, SEED = 8, 0.0, 0         # P-84: batch 8 in both precisions; RE is greedy
ROOM_GIB = 150                        # night 3's train-gate figure, ruled (freeze 7.1); answers peak 95.8 GB BF16, 51.7 GB 4-bit
RATE_S = {"bf16": 28.7, "4bit": 21.2}  # s per answer at batch 8, line F (B211: base_bf16 and re_4bit, 40 dev answers each)
LOAD_S = {"bf16": 90, "4bit": 30}
STALL_MIN = 20                        # B211's and F2's guard line
OTHER_JOB_PATTERN = r"run_guarded\.py|m8_teacher\.py|m8_gen\.py|m8_train\.py|mlx_lm"   # night 3's
BUNDLE_SEED = 20261201                # Q4 (P-73); the bundle is a later step
TREE_RULE = "night 2's tree-hash (relative names, sizes and mtimes of every file; m8_night2_lib.py tree-hash)"

BATCH_RE = re.compile(r"^batch (\d+)/(\d+): ids (\S+) secs ([\d.]+)")
ITEM_RE = re.compile(r"^item (\S+): prompt_tokens (\d+) gen_tokens (\d+) secs ([\d.]+) truncated (\w+) empty (\w+)")
TODO_RE = re.compile(r"^gen answer: (\d+) rows, (\d+) done, (\d+) to do")


class Refused(Exception):
    def __init__(self, msg, code=EXIT_INPUTS):
        super().__init__(msg)
        self.code = code


def iso(t=None):
    return (t or dt.datetime.now().astimezone()).isoformat(timespec="seconds")


def sha_file(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for b in iter(lambda: f.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def sha_text(s):
    return hashlib.sha256(s.encode("utf-8")).hexdigest()


def tilde(s):
    return str(s).replace(os.path.expanduser("~"), "~")


def tree_hash(folder):
    """night 2's tree-hash, the same rule (m8_night2_lib.cmd_tree_hash): -> (hex, number of files)."""
    h = hashlib.sha256()
    n = 0
    for p in sorted(Path(folder).rglob("*")):
        if p.is_file():
            s = p.stat()
            h.update(f"{p.relative_to(folder)}\0{s.st_size}\0{s.st_mtime_ns}\n".encode())
            n += 1
    return h.hexdigest(), n


def jl(path):
    return G.read_jsonl(path) if Path(path).exists() else []


def write_json(path, obj):
    p = Path(path)
    p.parent.mkdir(parents=True, exist_ok=True)
    tmp = p.with_name("." + p.name + ".tmp")
    tmp.write_text(json.dumps(obj, indent=1, sort_keys=True, ensure_ascii=False) + "\n", encoding="utf-8")
    os.replace(tmp, p)


def named(values, what):
    """['J1=x', ...] -> {'J1': 'x'}; the arm's name may stand for its step."""
    out = {}
    for v in values or []:
        k, sep, val = v.partition("=")
        k = {ARM[s][0]: s for s in STEPS}.get(k, k)
        if not sep or k not in STEPS or not val:
            raise Refused(f"{what} takes STEP=VALUE with STEP one of {', '.join(STEPS)} (or the arm's name): {v!r}")
        out[k] = val
    return out


# ---------------------------------------------------------------- the layout
class Layout:
    """Every path of the chain; with --work DIR (a rehearsal) every path is under DIR and nothing is pinned."""

    def __init__(self, a):
        self.rehearsal = bool(getattr(a, "work", None))
        if self.rehearsal:
            w = Path(a.work)
            self.lj, self.items, self.base_ids, self.terms = w / "line_j", w / "items.jsonl", w / "baseline_ids.txt", w / "terms.jsonl"
            self.re_dir, self.fused, self.exports = w / "re_model", w / "fused", w / "exports"
            self.hb, self.status, self.ledger, self.logs = w / "HEARTBEAT.md", w / "status.json", w / "STUDIO_HOURS.md", w / "logs"
            self.base_tok = w / "base_tok"
            self.n_items, self.n_base = None, None
        else:
            models = os.environ.get("OMLX_MODELS_DIR") or os.path.expanduser("~/.omlx/models")
            self.lj, self.items = ROOT / "work/m8/line_j", ROOT / "eval/m8/judged/items.jsonl"
            self.base_ids, self.terms = ROOT / "eval/m8/judged/baseline_ids.txt", ROOT / "work/m8/terms_eval/terms.jsonl"
            self.re_dir, self.fused, self.exports = Path(models) / RE_NAME, ROOT / "work/m8/fused", ROOT / "work/m8/exports"
            self.hb, self.status = ROOT / "runs/v3/HEARTBEAT.md", ROOT / "runs/v3/status.json"
            self.ledger, self.logs = ROOT / "runs/m8/STUDIO_HOURS.md", ROOT / "runs/m8/logs"
            self.base_tok = G.default_base_tokenizer()
            self.n_items, self.n_base = N_ITEMS, N_BASELINE
        self.ans, self.rows_dir = self.lj / "answers", self.lj / "rows"
        self.rows, self.base_rows = self.rows_dir / "judged_rows.jsonl", self.rows_dir / "baseline_rows.jsonl"
        self.rows_rec = self.rows_dir / "rows.json"
        self.lock, self.steps, self.sessions, self.marker = (self.lj / "line_j.lock", self.lj / "steps.jsonl",
                                                             self.lj / "sessions.jsonl", self.lj / "line_j.done")
        self.epochs = getattr(a, "epochs", None)
        li_root = Path(a.work) if self.rehearsal else ROOT / "work/m8"
        self.line_i_done = (li_root / f"line_i_e{self.epochs}.done") if self.epochs is not None else None    # B232
        self.models = named(getattr(a, "model", None), "--model")
        self.markers = named(getattr(a, "marker", None), "--marker")
        self.pins = named(getattr(a, "pin", None), "--pin")
        for s, v in self.pins.items():
            if not re.fullmatch(r"[0-9a-f]{64}", v):
                raise Refused(f"--pin {s}: a tree hash is 64 lower-case hex characters")

    def ids_of(self, rows):
        return rows.with_suffix(".ids.jsonl")

    def model_dir(self, s):
        if s in self.models:
            return Path(self.models[s])
        if s == "J0":
            return self.re_dir
        if self.epochs is None:
            raise Refused(f"{s}: line I's folder needs --epochs E (work/m8/fused/dpo_e<E>, ...) or --model {s}=DIR")
        e = self.epochs
        return {"J1": self.fused / f"dpo_e{e}", "J2": self.fused / f"ctl_e{e}",
                "J3": self.exports / f"dpo_e{e}-4bit", "J4": self.exports / f"ctl_e{e}-4bit"}[s]

    def marker_of(self, s):
        if s == "J0":
            return None
        if s in self.markers:
            return Path(self.markers[s])
        return Path(str(self.model_dir(s)) + ".done")

    def out(self, s):
        return self.ans / f"{ARM[s][0]}.jsonl"

    def meta(self, s):
        return self.ans / f"{ARM[s][0]}.meta.json"

    def done(self, s):
        return self.ans / f"{ARM[s][0]}.done"

    def input(self, s):
        return self.base_rows if s == "J0" else self.rows

    def case_file(self, s):
        return self.base_ids if s == "J0" else self.items

    def wanted(self, s):
        if s == "J0":
            ids = [l.strip() for l in self.base_ids.read_text(encoding="utf-8").splitlines() if l.strip()]
        else:
            ids = [str(r["id"]) for r in G.read_jsonl(self.items)]
        return ids

    def log(self, s):
        return self.logs / f"m8_line_j_{s.lower()}.log"


def add_ctx(p):
    p.add_argument("--work", default=None, help="a rehearsal folder: every path under it, nothing pinned")
    p.add_argument("--epochs", default=None, help="E of line I's folders (work/m8/fused/dpo_e<E>, ...)")
    p.add_argument("--pin", action="extend", nargs="+", default=[], metavar="STEP=TREEHASH",
                   help="a model folder's tree hash (night 2's rule)")
    p.add_argument("--model", action="extend", nargs="+", default=[], metavar="STEP=DIR",
                   help="another folder for a step (default: line I's names)")
    p.add_argument("--marker", action="extend", nargs="+", default=[], metavar="STEP=FILE",
                   help="another marker for a step (default: DIR.done)")


# ---------------------------------------------------------------- the rows (JR, CPU)
def rows_builder_cmd(lay, a, out):
    if lay.rehearsal:
        if not a.stub_rows:
            raise Refused("a rehearsal builds its rows with --stub-rows FILE")
        head = [sys.executable, a.stub_rows]
    else:
        head = [str(ROOT / ".venv/bin/python"), str(ROOT / "scripts/m8_build_rows.py")]
    return head + ["--questions", str(lay.items), "--terms-file", str(lay.terms), "--prompts-only", "--out", str(out)]


def check_inputs(lay):
    """The judged items, the baseline's ids and the terms: present, and in a real run equal to their pins."""
    for k, p in (("items", lay.items), ("baseline_ids", lay.base_ids), ("terms", lay.terms)):
        if not Path(p).is_file():
            raise Refused(f"not started: {tilde(p)} is missing", EXIT_NOT_STARTED)
        if not lay.rehearsal and sha_file(p) != PINS[k]:
            raise Refused(f"{tilde(p)}: sha256 {sha_file(p)[:12]}... differs from its pin {PINS[k][:12]}... (freeze 1.2, 5)")
    items, base = lay.wanted("J1"), lay.wanted("J0")
    if len(set(items)) != len(items) or (lay.n_items and len(items) != lay.n_items):
        raise Refused(f"the items file has {len(items)} rows ({len(set(items))} ids), {lay.n_items} wanted")
    if len(set(base)) != len(base) or (lay.n_base and len(base) != lay.n_base) or set(base) - set(items):
        raise Refused(f"the baseline list has {len(base)} ids ({len(set(base))} distinct, {len(set(base) - set(items))} not among the items)")
    return items, base


def rows_record(lay):
    items, base = lay.wanted("J1"), lay.wanted("J0")
    return {"items": {"path": G.portable(lay.items), "sha256": sha_file(lay.items), "n": len(items)},
            "baseline_ids": {"path": G.portable(lay.base_ids), "sha256": sha_file(lay.base_ids), "n": len(base)},
            "terms": {"path": G.portable(lay.terms), "sha256": sha_file(lay.terms)},
            "rows": {"path": G.portable(lay.rows), "sha256": sha_file(lay.rows), "ids_sha256": sha_file(lay.ids_of(lay.rows)),
                     "n": len(items)},
            "baseline_rows": {"path": G.portable(lay.base_rows), "sha256": sha_file(lay.base_rows),
                              "ids_sha256": sha_file(lay.ids_of(lay.base_rows)), "n": len(base)},
            "builder": "scripts/m8_build_rows.py --prompts-only --terms-file (RE's messages; section 5)",
            "builder_sha256": sha_file(ROOT / "scripts/m8_build_rows.py")}


def check_rows_file(rows_path, want_ids):
    rows = G.read_jsonl(rows_path)
    ids = [str(r["id"]) for r in G.read_jsonl(Path(rows_path).with_suffix(".ids.jsonl"))]
    if len(rows) != len(ids) or ids != [str(i) for i in want_ids] and sorted(ids) != sorted(want_ids):
        raise Refused(f"{tilde(rows_path)}: {len(rows)} rows, {len(ids)} ids; {len(want_ids)} cases wanted "
                      f"({len(set(want_ids) - set(ids))} missing, {len(set(ids) - set(want_ids))} extra)", EXIT_SANITY)
    for i, r in zip(ids, rows):
        if [m.get("role") for m in r.get("messages", [])] != ["system", "user"]:
            raise Refused(f"{tilde(rows_path)}: row {i}: messages are not [system, user]", EXIT_SANITY)
    return ids


def cmd_rows(a):
    """JR: the judged rows, built once (CPU: retrieval, the CPU reranker; no language model, no server), or checked."""
    lay = Layout(a)
    try:
        items, base = check_inputs(lay)
        if lay.rows_rec.exists():
            rec = json.loads(lay.rows_rec.read_text(encoding="utf-8"))
            now = rows_record(lay) if lay.rows.exists() and lay.base_rows.exists() else {}
            bad = [k for k in ("items", "baseline_ids", "terms", "rows", "baseline_rows") if rec.get(k) != now.get(k)]
            if bad:
                raise Refused("the rows differ from their record rows.json (built " + str(rec.get("built")) + "): " + ", ".join(bad)
                              + "; a night never rebuilds them: the conductor decides")
            print(f"[rows] rows.json matches: {rec['rows']['n']} judged rows sha256 {rec['rows']['sha256'][:12]}..., "
                  f"{rec['baseline_rows']['n']} baseline rows sha256 {rec['baseline_rows']['sha256'][:12]}...")
            return 0
        if not a.write:
            cmd = rows_builder_cmd(lay, a, lay.rows)
            print("[rows] not built yet; JR will run: " + tilde(" ".join(cmd)))
            return 0
        if lay.rows.exists() or lay.base_rows.exists():
            raise Refused(f"{tilde(lay.rows_dir)} holds rows but no rows.json: their origin is unknown; the conductor decides")
        tmpd = lay.rows_dir / "build.partial"
        if tmpd.exists():
            for f in tmpd.iterdir():
                f.unlink()
        tmpd.mkdir(parents=True, exist_ok=True)
        out = tmpd / "judged_rows.jsonl"
        cmd = rows_builder_cmd(lay, a, out)
        print("[rows] JR: " + tilde(" ".join(cmd)), flush=True)
        log = lay.logs / "m8_line_j_rows.log"
        log.parent.mkdir(parents=True, exist_ok=True)
        env = dict(os.environ, HF_HUB_OFFLINE="1", TRANSFORMERS_OFFLINE="1", PYTHONUNBUFFERED="1")
        t0 = time.time()
        with open(log, "a", encoding="utf-8") as fh:
            rc = subprocess.run(cmd, stdout=fh, stderr=subprocess.STDOUT, env=env, cwd=str(ROOT)).returncode
        if rc != 0:
            raise Refused(f"the rows builder exited {rc} (see {tilde(log)})")
        stats = {}
        for line in reversed(log.read_text(encoding="utf-8", errors="replace").splitlines()):
            if line.startswith("{") and "written" in line:
                stats = json.loads(line)
                break
        ids = check_rows_file(out, items)
        if stats.get("dropped_open_eval") or stats.get("no_terms"):
            raise Refused(f"the builder dropped rows: open eval {stats.get('dropped_open_eval')}, no terms {stats.get('no_terms')}",
                          EXIT_SANITY)
        lines = out.read_bytes().split(b"\n")
        keep = set(base)
        bl = [(i, l) for i, l in zip(ids, lines) if i in keep]
        if len(bl) != len(base):
            raise Refused(f"the baseline subset has {len(bl)} rows, {len(base)} wanted", EXIT_SANITY)
        (tmpd / "baseline_rows.jsonl").write_bytes(b"".join(l + b"\n" for _, l in bl))
        (tmpd / "baseline_rows.ids.jsonl").write_text("".join(json.dumps({"id": i}) + "\n" for i, _ in bl), encoding="utf-8")
        check_rows_file(tmpd / "baseline_rows.jsonl", [i for i in ids if i in keep])
        for name in ("judged_rows.jsonl", "judged_rows.ids.jsonl", "baseline_rows.jsonl", "baseline_rows.ids.jsonl"):
            os.replace(tmpd / name, lay.rows_dir / name)
        tmpd.rmdir()
        rec = rows_record(lay)
        rec.update({"built": iso(), "build_s": round(time.time() - t0, 1), "build_stats": {k: v for k, v in stats.items()
                                                                                       if not k.endswith("_ids")}})
        write_json(lay.rows_rec, rec)
        print(f"[rows] built in {time.time() - t0:.0f} s: {len(ids)} judged rows sha256 {rec['rows']['sha256'][:12]}..., "
              f"{len(bl)} baseline rows sha256 {rec['baseline_rows']['sha256'][:12]}...; record {tilde(lay.rows_rec)}")
        return 0
    except Refused as e:
        print(f"REFUSED: {e}" if e.code == EXIT_INPUTS else str(e), file=sys.stderr)
        return e.code


# ---------------------------------------------------------------- the arm's model and settings
def line_i_ready(lay, s):
    """B232: J1 to J4 need line I's line_i_e<E>.done, and its line_j_arms must name the arm as ready (True). Missing file: "not
    started" (4, the same as a missing marker); an arm not named as ready: EXIT_NOT_READY (7, the chain skips it); a file that
    cannot be read: refused (6). -> (path, sha256)."""
    li = lay.line_i_done
    if li is None:
        raise Refused(f"not started: {s}: line I's marker line_i_e<E>.done needs --epochs E (B232)", EXIT_NOT_STARTED)
    if not li.is_file():
        raise Refused(f"not started: {s}: line I's marker {tilde(li)} is missing (line I has not finished; B232)", EXIT_NOT_STARTED)
    try:
        mk = json.loads(li.read_text(encoding="utf-8"))
        arms = mk["line_j_arms"]
        if not isinstance(arms, dict):
            raise ValueError("line_j_arms is not a mapping")
    except (ValueError, KeyError, TypeError, OSError) as e:
        raise Refused(f"{s}: line I's marker {tilde(li)} cannot be read ({type(e).__name__}: no line_j_arms mapping)")
    name = LINE_I_ARM[s]
    if arms.get(name) is not True:
        raise Refused(f"{s}: {NOT_READY}: {tilde(li)} does not list {name} as ready (line_j_arms {name}: "
                      f"{json.dumps(arms.get(name))})", EXIT_NOT_READY)
    return li, sha_file(li)


def arm_model(lay, s):
    """-> info dict. Refused (6) on a pin mismatch or a missing pin; EXIT_NOT_STARTED (4) when line I's output is not there;
    EXIT_NOT_READY (7) when line I's line_i_e<E>.done does not list the arm as ready (B232)."""
    d = lay.model_dir(s)
    info = {"step": s, "dir": d, "marker": None, "marker_sha256": None, "pin_source": None}
    if s != "J0":
        info["line_i"], info["line_i_sha256"] = line_i_ready(lay, s)
        m = lay.marker_of(s)
        info["marker"] = m
        if not m.is_file():
            raise Refused(f"not started: {s}: line I's marker {tilde(m)} is missing (line I did not finish this output)", EXIT_NOT_STARTED)
        try:
            mk = json.loads(m.read_text(encoding="utf-8"))
        except (ValueError, OSError):
            mk = {}
        if isinstance(mk, dict) and "done" in mk and mk["done"] is not True:
            raise Refused(f"not started: {s}: the marker {tilde(m)} does not say done", EXIT_NOT_STARTED)
        info["marker_sha256"] = sha_file(m)
        mt = mk.get("tree_hash") if isinstance(mk, dict) else None
        pin = lay.pins.get(s)
        if pin and mt and mt != pin:
            raise Refused(f"{s}: the marker's tree_hash {mt[:12]}... differs from --pin {pin[:12]}...")
        if not pin and not mt:
            raise Refused(f"{s}: no pin: give --pin {s}=TREEHASH (B230's report), or a marker with tree_hash")
        info["pin"], info["pin_source"] = (pin, "--pin") if pin else (mt, f"line I's marker {G.portable(m)}")
    else:
        if lay.rehearsal and "J0" not in lay.pins:
            raise Refused("J0: a rehearsal gives --pin J0=TREEHASH")
        info["pin"], info["pin_source"] = lay.pins.get("J0", RE_TREE), ("--pin" if "J0" in lay.pins else
                                                                       "RE's recorded tree hash (B199, B211)")
    if not d.is_dir() or not (d / "config.json").is_file():
        raise Refused(f"not started: {s}: the model folder {tilde(d)} (with config.json) is missing", EXIT_NOT_STARTED)
    th, n = tree_hash(d)
    info["tree_hash"], info["files"] = th, n
    if th != info["pin"]:
        raise Refused(f"{s}: the model folder {tilde(d)} has tree hash {th[:12]}... ({n} files), the pin ({info['pin_source']}) is "
                      f"{info['pin'][:12]}...: refused")
    return info


def venv_versions():
    out = {}
    for pkg in ("mlx", "mlx_lm"):
        hits = sorted(glob.glob(str(ROOT / "work/m8/venv/lib/python*/site-packages" / f"{pkg}-*.dist-info")))
        out[pkg] = Path(hits[-1]).name[len(pkg) + 1:-len(".dist-info")] if hits else None
    return out


def render_source_sha():
    t = (ROOT / "scripts/m8_train.py").read_text(encoding="utf-8")
    m = re.search(r"^def render_prompt\(.*?(?=^def |\Z)", t, re.S | re.M)
    return sha_text(m.group(0)) if m else None


def settings_of(lay, s, info):
    arm, prec, _ = ARM[s]
    want = lay.wanted(s)
    rs = G.re_settings()["answer"]
    base = lay.base_tok
    return {"line": "J", "step": s, "arm": arm, "precision": prec, "mode": "answer",
            "model": G.portable(info["dir"]) if s != "J0" else f"{RE_NAME} at {RE_REVISION} (the model server's folder, read only)",
            "model_tree_hash": info["pin"], "tree_rule": TREE_RULE, "adapter": None,
            "batch": BATCH, "max_tokens": rs["max_tokens"], "temp": TEMP, "seed": SEED,
            "thinking": "off (m8_train.render_prompt: enable_thinking False)", "reply_parsing": "RE's strip_think (m8_gen)",
            "backend": "mlx-lm " + str(venv_versions().get("mlx_lm")) + ", mlx " + str(venv_versions().get("mlx")) + " (work/m8/venv)",
            "base_tokenizer": Path(str(base)).name if base else None,
            "input": {"path": G.portable(lay.input(s)), "sha256": sha_file(lay.input(s))},
            "cases": {"file": G.portable(lay.case_file(s)), "sha256": sha_file(lay.case_file(s)), "n": len(want),
                      "ids_sha256": sha_text("\n".join(sorted(want)))},
            "m8_gen_sha256": sha_file(ROOT / "scripts/m8_gen.py"), "render_prompt_sha256": render_source_sha(),
            "frozen_json_sha256": sha_file(ROOT / "kafka_sre_rag/frozen.json")}


def gen_cmd(lay, s, info, gen=None, gpy=None):
    base = lay.base_tok
    if base is None:
        raise Refused("the base snapshot 842da37... of google/gemma-4-31B-it is not in the local cache (m8_gen's template check)")
    return [gpy or "work/m8/venv/bin/python", gen or "scripts/m8_gen.py", "answer",
            "--model", str(info["dir"]), "--base-tokenizer", str(base), "--input", str(lay.input(s)),
            "--out", str(lay.out(s)), "--batch", str(BATCH)]


def guard_args(lay, s):
    return ["--stall-min", str(STALL_MIN), "--max-restarts", "0", "--other-retries", "0", "--heartbeat", str(lay.hb),
            "--name", f"m8_line_j_{s.lower()}", "--log", str(lay.log(s))]


def cmd_check_arm(a):
    lay = Layout(a)
    try:
        info = arm_model(lay, a.step)
    except Refused as e:
        print(f"REFUSED: {e}" if e.code == EXIT_INPUTS else str(e), file=sys.stderr)
        return e.code
    print(f"[{a.step}] model {tilde(info['dir'])}: tree hash {info['tree_hash'][:12]}... ({info['files']} files) equals the pin "
          f"({info['pin_source']})" + (f"; marker {tilde(info['marker'])} sha256 {info['marker_sha256'][:12]}..." if info["marker"] else "")
          + (f"; {LINE_I_ARM[a.step]} ready in {tilde(info['line_i'])}" if info.get("line_i") else ""))
    return 0


def cmd_gen_cmd(a):
    lay = Layout(a)
    try:
        info = arm_model(lay, a.step)
        print(" ".join(gen_cmd(lay, a.step, info, a.gen, a.gpy)))
    except Refused as e:
        print(f"REFUSED: {e}", file=sys.stderr)
        return e.code
    return 0


def cmd_guard_args(a):
    print(" ".join(guard_args(Layout(a), a.step)))
    return 0


def cmd_settings(a):
    """Write the arm's settings once (meta.json); a later start must have the same settings, or it is refused (the fields named)."""
    lay = Layout(a)
    s = a.step
    try:
        info = arm_model(lay, s)
        cur = settings_of(lay, s, info)
        mp = lay.meta(s)
        if mp.exists():
            meta = json.loads(mp.read_text(encoding="utf-8"))
            old = meta.get("settings") or {}
            diff = [k for k in sorted(set(old) | set(cur)) if old.get(k) != cur.get(k)]
            if diff:
                raise Refused(f"{s}: a resume with other settings is refused; differs: " + "; ".join(
                    f"{k} (recorded {json.dumps(old.get(k))[:90]}, now {json.dumps(cur.get(k))[:90]})" for k in diff))
            print(f"[{s}] the settings equal the record of {meta.get('started')} (resume by id: rows already written are kept)")
            return 0
        if lay.out(s).exists() and lay.out(s).stat().st_size:
            raise Refused(f"{s}: {tilde(lay.out(s))} has rows but no {lay.meta(s).name}: its settings are unknown; the conductor decides")
        meta = {"settings": cur, "started": iso(), "state": "started", "pins": {"model_dir": tilde(info["dir"]),
                "pin_source": info["pin_source"], "marker": G.portable(info["marker"]) if info["marker"] else None,
                "marker_sha256": info["marker_sha256"], "files": info["files"]}, "sessions": []}
        write_json(mp, meta)
        print(f"[{s}] settings recorded in {tilde(mp)}: batch {BATCH}, max_tokens {cur['max_tokens']}, temp {TEMP}, seed {SEED}, "
              f"model tree hash {cur['model_tree_hash'][:12]}..., input sha256 {cur['input']['sha256'][:12]}..., "
              f"cases {cur['cases']['n']} sha256 {cur['cases']['sha256'][:12]}...")
        return 0
    except Refused as e:
        print(f"REFUSED: {e}" if e.code == EXIT_INPUTS else str(e), file=sys.stderr)
        return e.code


# ---------------------------------------------------------------- counts, finish, done
def counts(lay, s):
    """Ids, flags and token counts only (no text is read out)."""
    want = lay.wanted(s)
    rows = jl(lay.out(s))
    ids = [str(r.get("id")) for r in rows]
    dup = sorted({i for i in ids if ids.count(i) > 1})
    extra = sorted(set(ids) - set(want))
    got = set(ids) & set(want)
    missing = [i for i in want if i not in got]
    c = {"n": len(want), "rows": len(rows), "answered": len(got), "missing": len(missing), "missing_ids": missing[:300],
         "empty": sum(1 for r in rows if r.get("empty") or not str(r.get("answer") or "").strip()),
         "errored": sum(1 for r in rows if r.get("error")), "truncated": sum(1 for r in rows if r.get("truncated")),
         "prompt_tokens": sum(int(r.get("prompt_tokens") or 0) for r in rows),
         "gen_tokens": sum(int(r.get("gen_tokens") or 0) for r in rows), "duplicates": dup, "extra": extra[:20]}
    return c


def short(c):
    return (f"{c['answered']} of {c['n']} answered, missing {c['missing']}, empty {c['empty']}, errored {c['errored']}, "
            f"truncated {c['truncated']}, tokens {c['prompt_tokens']} prompt + {c['gen_tokens']} generated")


def cmd_finish(a):
    """After every run of an arm: the counts, the model folder's tree hash after the run (it was read only), the sessions' wall time
    and peak memory into meta.json; when every case has a row and m8_gen wrote its done file, the chain's <arm>.done.
    Exit 0 complete, 1 not complete (resumable), 3 a check failed."""
    lay = Layout(a)
    s = a.step
    meta = json.loads(lay.meta(s).read_text(encoding="utf-8"))
    c = counts(lay, s)
    sess = [x for x in jl(lay.sessions) if x.get("step") == s]
    wall = round(sum(float(x.get("wall_s") or 0) for x in sess), 1)
    peaks = [x["totals"]["peak_mem_gb"] for x in sess if (x.get("totals") or {}).get("peak_mem_gb") is not None]
    th, n = tree_hash(lay.model_dir(s))
    meta.update({"counts": c, "wall_s": wall, "wall_h": round(wall / 3600, 2), "peak_mem_gb": max(peaks) if peaks else None,
                 "peak_note": None if len(peaks) == len(sess) else f"{len(sess) - len(peaks)} of {len(sess)} sessions ended "
                 "without m8_gen's totals line (stopped by the cutoff or a signal): their peak is not recorded",
                 "tokens": {"prompt": c["prompt_tokens"], "generated": c["gen_tokens"]}, "sessions": sess, "updated": iso()})
    meta["pins"]["tree_hash_after"] = th
    problems = []
    if th != meta["settings"]["model_tree_hash"]:
        problems.append(f"the model folder's tree hash after the run is {th[:12]}..., not the pin: it changed during the run")
    if c["duplicates"] or c["extra"]:
        problems.append(f"rows with repeated ids {c['duplicates'][:5]} or ids outside the case list {c['extra'][:5]}")
    # complete = every case has a row. m8_gen's own <out>.done is recorded, not required: a stop between its last row and its marker
    # (the cutoff's SIGTERM right after the final batch) leaves no marker, and m8_gen writes none when it has nothing to do.
    complete = not problems and c["missing"] == 0
    meta["m8_gen_done"] = Path(str(lay.out(s)) + ".done").exists()
    meta["state"] = "failed check" if problems else ("done" if complete else "partial")
    write_json(lay.meta(s), meta)
    if problems:
        print(f"SANITY FAILED: {s}: " + "; ".join(problems), file=sys.stderr)
        return EXIT_SANITY
    if complete:
        write_json(lay.done(s), {"step": s, "arm": ARM[s][0], "finished": iso(), "rows": G.portable(lay.out(s)),
                                 "rows_sha256": sha_file(lay.out(s)), "meta_settings_sha256": sha_text(json.dumps(meta["settings"],
                                 sort_keys=True)), "counts": {k: v for k, v in c.items() if not k.endswith("_ids")},
                                 "wall_s": wall, "peak_mem_gb": meta["peak_mem_gb"], "model_tree_hash": th})
    print(f"[{s}] {'done' if complete else 'partial'}: {short(c)}; wall {wall:.0f} s over {len(sess)} sessions; peak "
          f"{meta['peak_mem_gb']} GB")
    return 0 if complete else 1


def cmd_check_done(a):
    lay = Layout(a)
    s = a.step
    if not lay.done(s).exists():
        return 1
    d = json.loads(lay.done(s).read_text(encoding="utf-8"))
    if not lay.out(s).exists() or sha_file(lay.out(s)) != d.get("rows_sha256"):
        print(f"SANITY FAILED: {s}: {tilde(lay.out(s))} differs from its done file", file=sys.stderr)
        return EXIT_SANITY
    c = d["counts"]
    print(f"{c['answered']} of {c['n']} answered, missing {c['missing']}, empty {c['empty']}, truncated {c['truncated']}")
    return 0


def cmd_progress(a):
    print(short(counts(Layout(a), a.step)))
    return 0


def cmd_est(a):
    lay = Layout(a)
    s = a.step
    left = counts(lay, s)["missing"]
    p = ARM[s][1]
    print(int(left * RATE_S[p] + LOAD_S[p]))
    return 0


# ---------------------------------------------------------------- the clock, the cutoff
class Clock:
    def __init__(self, fake=None, speed=1.0):
        self.fake = dt.datetime.fromisoformat(fake) if fake else None
        self.speed, self.m0 = float(speed), time.monotonic()

    def now(self):
        import m8_teacher as MT
        if self.fake is None:
            return dt.datetime.now(MT.TZ)
        return (self.fake + dt.timedelta(seconds=(time.monotonic() - self.m0) * self.speed)).astimezone(MT.TZ)


def cutoff_of(cutoff, night_start):
    import m8_teacher as MT
    try:
        return MT.Cutoff(MT.parse_hhmm(cutoff), MT.parse_hhmm(night_start))
    except MT.Refused as e:
        raise Refused(f"--cutoff {cutoff} / --night-start {night_start}: {e}")


def cmd_cutoff_check(a):
    try:
        c = cutoff_of(a.cutoff, a.night_start)
    except Refused as e:
        print(f"REFUSED: {e}", file=sys.stderr)
        return EXIT_INPUTS
    now = Clock(a.fake_now).now()
    if c.blocked(now):
        print(f"STOP (exit 5): it is {now:%H:%M} Europe/Berlin, past the cutoff {a.cutoff} (no new item from {a.cutoff} to the night "
              f"start {a.night_start}); resume next night")
        return EXIT_CUTOFF
    print(f"[cutoff] {now:%H:%M} Europe/Berlin: inside the night ({a.night_start} to {a.cutoff}); new items may start until {a.cutoff}")
    return 0


# ---------------------------------------------------------------- the watch: one guarded run
def cmd_watch(a):
    """Runs the guard (the command after `--`) as a child; its log is --log. Every m8_gen `item` line is repeated in --chain-log
    with the step (one line per item). The cutoff: once the clock is past --cutoff, the batch that began before it finishes; when the
    next batch would begin (its predecessor's last item line, or the load, falls after the cutoff) SIGTERM goes to the GUARD (never
    m8_gen, never SIGKILL); a batch that began after the cutoff is stopped within one poll and writes no row. A SIGTERM or SIGINT to
    this process goes to the guard the same way. One line per run goes to --sessions. Exit: the guard's code, 5 when the cutoff
    stopped it, 143 when this process was signalled."""
    cmd = a.cmd[1:] if a.cmd and a.cmd[0] == "--" else a.cmd
    if not cmd:
        print("REFUSED: watch needs the guard's command after --", file=sys.stderr)
        return EXIT_INPUTS
    clock = Clock(a.fake_now, a.clock_speed)
    cut = cutoff_of(a.cutoff, a.night_start)
    log, clog = Path(a.log), Path(a.chain_log)
    log.parent.mkdir(parents=True, exist_ok=True)
    clog.parent.mkdir(parents=True, exist_ok=True)
    off = log.stat().st_size if log.exists() else 0
    t0, start = time.time(), iso()

    def say(msg):
        line = f"[{a.step} {clock.now():%H:%M:%S}] {msg}"
        with open(clog, "a", encoding="utf-8") as f:
            f.write(line + "\n")
        print(line, flush=True)

    child = subprocess.Popen(cmd)
    state = {"phase": "loading", "batch_t": None, "pending": set(), "stop": None, "signalled": False, "written": 0,
             "todo": None, "totals": None, "buf": b""}

    def stop(reason):
        if state["stop"] is None:
            state["stop"] = reason
            say(f"{reason}: SIGTERM to the guard (pid {child.pid}); the rows written stay")
            try:
                os.kill(child.pid, signal.SIGTERM)
            except ProcessLookupError:
                pass

    def on_signal(signum, _f):
        state["signalled"] = True
        stop(f"signal {signum} to the watch")

    signal.signal(signal.SIGTERM, on_signal)
    signal.signal(signal.SIGINT, on_signal)

    def drain():
        nonlocal off
        if not log.exists():
            return
        with open(log, "rb") as f:
            f.seek(off)
            data = f.read()
        off += len(data)
        buf = state["buf"] + data
        lines = buf.split(b"\n")
        state["buf"] = lines.pop()
        for raw in lines:
            line = raw.decode("utf-8", errors="replace").rstrip("\r")
            m = ITEM_RE.match(line)
            if m:
                state["written"] += 1
                state["pending"].discard(m.group(1))
                todo = state["todo"] or "?"
                say(f"item {state['written']}/{todo}: {m.group(1)} gen_tokens {m.group(3)} secs {m.group(4)} truncated "
                    f"{m.group(5)} empty {m.group(6)}")
                if not state["pending"] and state["phase"] == "writing":
                    state["phase"], state["batch_t"] = "generating", clock.now()
                continue
            m = BATCH_RE.match(line)
            if m:
                state["phase"], state["pending"] = "writing", set(m.group(3).split(","))
                say(f"batch {m.group(1)}/{m.group(2)}: {len(state['pending'])} items, {m.group(4)} s")
                continue
            m = TODO_RE.match(line)
            if m:
                state["phase"], state["todo"] = "loading", int(m.group(3))
                say(f"m8_gen: {m.group(1)} rows, {m.group(2)} done, {m.group(3)} to do")
                continue
            if line.startswith("gen loaded"):
                state["phase"], state["batch_t"] = "generating", clock.now()
                say(line)
            elif line.startswith(("gen done ", "gen incomplete ")):
                try:
                    state["totals"] = json.loads(line.split(" ", 2)[2])
                except (ValueError, IndexError):
                    pass
                say(line.split(" {", 1)[0] + " (totals in the log)")
            elif line.startswith(("refused:", "GUARD:", "nothing to do", "Traceback", "error:")):
                say(line[:300])

    while True:
        drain()
        rc = child.poll()
        if rc is not None:
            break
        now = clock.now()
        if state["stop"] is None and cut.blocked(now):
            ph = state["phase"]
            if ph == "loading":
                stop(f"the cutoff {a.cutoff} (no batch had begun)")
            elif ph == "generating" and cut.blocked(state["batch_t"]) and not (state["todo"] and state["written"] >= state["todo"]):
                stop(f"the cutoff {a.cutoff}: the next batch would begin at {state['batch_t']:%H:%M:%S}")
            # every item of this run is written: m8_gen is writing its totals and its done file; it is not stopped
        time.sleep(a.poll)
    while True:          # the guard is gone; wait for a signalled watch's own end too
        try:
            rc = child.wait()
            break
        except InterruptedError:
            continue
    drain()
    code = 143 if state["signalled"] else (EXIT_CUTOFF if state["stop"] else rc)
    rec = {"step": a.step, "arm": ARM[a.step][0], "start": start, "end": iso(), "wall_s": round(time.time() - t0, 1),
           "guard_rc": rc, "rc": code, "stopped_by": state["stop"], "items_written": state["written"], "todo_at_start": state["todo"],
           "totals": {k: v for k, v in (state["totals"] or {}).items() if k in ("items", "wall_s", "peak_mem_gb", "prompt_tokens",
                                                                               "gen_tokens", "empty", "truncated", "batch")} or None}
    Path(a.sessions).parent.mkdir(parents=True, exist_ok=True)
    with open(a.sessions, "a", encoding="utf-8") as f:
        f.write(json.dumps(rec) + "\n")
    say(f"run ended: guard exit {rc}, {state['written']} items written this run" + (f", stopped by {state['stop']}" if state["stop"] else ""))
    return code


# ---------------------------------------------------------------- our own jobs, the lock, records
def other_jobs(a):
    if a.stub_others is not None:
        return [l for l in a.stub_others.split(";") if l]
    r = subprocess.run(["pgrep", "-fl", OTHER_JOB_PATTERN], capture_output=True, text=True, timeout=30)
    mine = {str(os.getpid()), str(os.getppid())}
    return [tilde(l)[:120] for l in r.stdout.splitlines() if l.split(None, 1)[0] not in mine]


def cmd_others(a):
    waited = 0
    while True:
        jobs = other_jobs(a)
        if not jobs:
            print("[jobs] no other guarded job, trainer, teacher or generation job runs", flush=True)
            return 0
        if waited >= a.wait_min:
            print(f"REFUSED: another job still runs after {a.wait_min:g} min ({jobs[0]}); line J does not start next to it",
                  file=sys.stderr, flush=True)
            return EXIT_REFUSED
        print(f"[jobs] another job runs ({jobs[0]}): waiting, minute {waited + 1} of {a.wait_min:g}", flush=True)
        waited += 1
        if not a.no_sleep:
            time.sleep(60)


def cmd_lock(a):
    f = Path(a.file)
    if a.action == "acquire":
        f.parent.mkdir(parents=True, exist_ok=True)
        for _ in range(2):
            try:
                fd = os.open(f, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
            except FileExistsError:
                try:
                    old = int(f.read_text().split()[0])
                    os.kill(old, 0)
                    alive = True
                except (ValueError, IndexError, OSError):
                    alive = False
                if alive:
                    print(f"REFUSED: another line J chain runs (pid {old}, lock {tilde(f)}); nothing started", file=sys.stderr)
                    return EXIT_REFUSED
                f.unlink()
                print(f"[lock] a stale lock of a finished chain was removed ({tilde(f)})")
                continue
            with os.fdopen(fd, "w") as fh:
                fh.write(f"{a.pid} {iso()}\n")
            print(f"[lock] taken by pid {a.pid}: {tilde(f)}")
            return 0
        return EXIT_REFUSED
    try:
        if f.exists() and f.read_text().split()[0] == str(a.pid):
            f.unlink()
    except OSError:
        pass
    return 0


def cmd_status(a):
    st = {"ts": iso(), "phase": "M8 line J: Q4's answers (scripts/m8_line_j.sh, B231)", "kind": "job", "state": a.state,
          "needs_human": a.needs_human == "yes", "note": a.note}
    write_json(a.file, st)
    return 0


def cmd_step_record(a):
    rec = {"step": a.step, "arm": ARM.get(a.step, ("-",))[0], "state": a.state, "start": a.start, "end": a.end, "rc": a.rc,
           "summary": a.summary, "note": a.note}
    Path(a.file).parent.mkdir(parents=True, exist_ok=True)
    with open(a.file, "a", encoding="utf-8") as f:
        f.write(json.dumps(rec) + "\n")
    return 0


def cmd_marker(a):
    lay = Layout(a)
    arms = {}
    for s in STEPS:
        if not lay.done(s).exists():
            print(f"SANITY FAILED: {s} has no done file", file=sys.stderr)
            return EXIT_SANITY
        arms[s] = json.loads(lay.done(s).read_text(encoding="utf-8"))
    write_json(lay.marker, {"done": True, "finished": iso(), "rehearsal": lay.rehearsal, "arms": arms,
                            "rows": json.loads(lay.rows_rec.read_text(encoding="utf-8"))})
    print(f"[marker] {tilde(lay.marker)}")
    return 0


# ---------------------------------------------------------------- the plan (--dry-run) and the notice
def at_time(hhmm, base_day=None):
    import m8_teacher as MT
    h, m = MT.parse_hhmm(hhmm)
    d = base_day or dt.datetime(2026, 12, 3, tzinfo=MT.TZ)
    return d.replace(hour=h, minute=m, second=0, microsecond=0)


def timeline(start, arms, cutoff_t):
    """arms: [(step, items left, precision)] -> [(step, start, end, items done by the cutoff or None)] (planned; inferred)."""
    out, t = [], start
    for s, left, p in arms:
        if left == 0:
            continue
        if t >= cutoff_t:
            out.append((s, None, None, 0))
            continue
        per_batch = RATE_S[p] * BATCH
        end = t + dt.timedelta(seconds=LOAD_S[p] + left * RATE_S[p])
        if end <= cutoff_t:
            out.append((s, t, end, None))
            t = end
            continue
        began = (cutoff_t - t).total_seconds() - LOAD_S[p]      # seconds of generation before the cutoff
        batches = 0 if began <= 0 else min(math.ceil(left / BATCH), math.floor(began / per_batch) + 1)
        stop = t + dt.timedelta(seconds=LOAD_S[p] + batches * per_batch)
        out.append((s, t, stop, min(left, batches * BATCH)))
        t = stop
    return out


def cmd_plan(a):
    lay = Layout(a)
    p = lambda m: print("[plan] " + m)      # noqa: E731
    p(f"line J (B231): Q4's answers; order J0, J1, J2, J3, J4 (sections 5 and 6.1 ask for no interleaving: P-71 and P-84 fix the "
      f"batch, backend and precision path within a pair); {'REHEARSAL under ' + tilde(a.work) if lay.rehearsal else 'real paths'}")
    p(f"window: from the night start {a.night_start} to the cutoff {a.cutoff} (W105; no new item starts after the cutoff: the batch "
      f"that began before it finishes, then SIGTERM to the guard; the arm's rows stay; a rerun the next night resumes by id)")
    p(f"gates before every guarded run: 1 cutoff (this lib's cutoff-check --cutoff {a.cutoff}; exit 5, resume next night); 2 our own "
      f"jobs (others --wait-min {a.others_wait_min:g}; exit 2); 3 the server and the memory: m8_night3_lib.py train-gate --need-free-gib "
      f"{ROOM_GIB} (W2: another client's active or waiting request is waited out 10 min, then exit 2; every loaded model counts "
      f"against the room; swap < 1 GB; nothing is ever unloaded by the chain); W84's pre-step (another client's idle "
      f"DeepSeek-V4.1-Flash only, after 10 idle minutes, logged) is the launcher's, before every try; 4 the lock {tilde(lay.lock)}")
    rc = 0
    try:
        items, base = check_inputs(lay)
        p(f"cases: {len(items)} judged ({tilde(lay.items)}, sha256 {sha_file(lay.items)[:12]}...), baseline {len(base)} "
          f"({tilde(lay.base_ids)}, sha256 {sha_file(lay.base_ids)[:12]}...); terms {tilde(lay.terms)} sha256 {sha_file(lay.terms)[:12]}...")
    except Refused as e:
        p(f"REFUSED: {e}")
        return e.code
    if lay.rows_rec.exists():
        rr = cmd_rows(argparse.Namespace(**{**vars(a), "write": False, "stub_rows": getattr(a, "stub_rows", None)}))
        if rr:
            return rr
    else:
        p("JR (CPU, before J0; no ledger row: D2): " + tilde(" ".join(rows_builder_cmd(lay, a, lay.rows))) + "  -> rows/judged_rows.jsonl, "
          "rows/baseline_rows.jsonl (the 100 rows byte for byte), rows/rows.json")
    p(f"settings, every arm (section 5): batch {BATCH} (P-84), temperature {TEMP} (greedy), max_tokens "
      f"{G.re_settings()['answer']['max_tokens']} (RE, frozen.json), thinking off, RE's strip_think, seed {SEED} (recorded; unused "
      f"when greedy); backend {venv_versions()}; base tokenizer {Path(str(lay.base_tok)).name if lay.base_tok else 'MISSING'}")
    arms_left = []
    for s in STEPS:
        arm, prec, what = ARM[s]
        try:
            n = len(lay.wanted(s))
            c = counts(lay, s)
            state = "done" if lay.done(s).exists() else (f"partial, {c['answered']} of {n} written" if c["rows"] else "not started")
        except (OSError, ValueError) as e:
            state, n, c = f"unreadable ({e})", 0, {"missing": 0}
        left = 0 if lay.done(s).exists() else c["missing"]
        est = int(left * RATE_S[prec] + (LOAD_S[prec] if left else 0))
        arms_left.append((s, left, prec))
        p(f"{s} {arm}: {what}; {n} cases; {state}; planned {est / 60:.0f} min ({left} answers at {RATE_S[prec]} s, B211's line F "
          f"rate at batch 8, plus the load)")
        try:
            info = arm_model(lay, s)
            p(f"  model {tilde(info['dir'])} tree hash {info['tree_hash'][:16]}... ({info['files']} files) = pin ({info['pin_source']})"
              + (f"; marker {tilde(info['marker'])}" if info["marker"] else ""))
            gc = gen_cmd(lay, s, info, getattr(a, "gen", None), getattr(a, "gpy", None))
            p(f"  command: {tilde(' '.join([gc[0], 'scripts/run_guarded.py'] + guard_args(lay, s) + ['--'] + gc))}")
            p(f"  under: .venv/bin/python scripts/m8_line_j_lib.py watch --step {s} --cutoff {a.cutoff} --night-start "
              f"{a.night_start} ... -- <the command>; outputs {tilde(lay.out(s))} (+ .settings.json, .done), {tilde(lay.meta(s))}, "
              f"{tilde(lay.done(s))}")
        except Refused as e:
            if e.code == EXIT_NOT_READY:
                p(f"  SKIPPED ({NOT_READY}, B232): {e}")
                continue
            p(f"  {'NOT READY' if e.code == EXIT_NOT_STARTED else 'REFUSED'}: {e}")
            if e.code != EXIT_NOT_STARTED and s != "J0":
                rc = e.code
            if s == "J0":
                rc = e.code
    total = sum(left * RATE_S[pr] + (LOAD_S[pr] if left else 0) for _, left, pr in arms_left)
    p(f"planned total {total / 60:.0f} min ({total / 3600:.2f} h) for what is left; fit plan line J 6.3 to 7.6 h")
    for st in ("04:00", "06:00"):
        tl = timeline(at_time(st), arms_left, at_time(a.cutoff))
        parts = []
        for s, t1, t2, k in tl:
            if t1 is None:
                parts.append(f"{s} next night")
            elif k is None:
                parts.append(f"{s} {t1:%H:%M}-{t2:%H:%M}")
            else:
                parts.append(f"{s} {t1:%H:%M}-{t2:%H:%M} (cutoff: about {k} of its {dict((x, y) for x, y, _ in arms_left)[s]} left done, the "
                             f"rest next night)")
        p(f"a start at {st}: " + "; ".join(parts))
    arms_cmd = " ".join(f"{ARM[s][0]}={G.portable(lay.out(s))}" for s in STEPS)
    p(f"later, not here (section 6.1): m8_blind.py bundle --items {G.portable(lay.items)} --rubrics eval/m8/judged/rubrics.jsonl "
      f"--answers {arms_cmd} --prompts " + " ".join(f"{ARM[s][0]}={G.portable(lay.input(s))}" for s in STEPS)
      + f" --arm-cases baseline={G.portable(lay.base_ids)} --out <bundle> --key <key> --seed {BUNDLE_SEED}")
    return rc


def cmd_notice(a):
    lay = Layout(a)
    lines = []
    steps = jl(lay.steps)
    last = {}
    for r in steps:
        last[r["step"]] = r
    for s in STEPS:
        arm = ARM[s][0]
        if lay.meta(s).exists():
            m = json.loads(lay.meta(s).read_text(encoding="utf-8"))
            c = m.get("counts") or counts(lay, s)
            st = "done" if lay.done(s).exists() else (m.get("state") or "started")
            lines.append(f"{s} {arm}: {st}; {short(c)}; wall {float(m.get('wall_h') or 0):.2f} h over {len(m.get('sessions') or [])} "
                         f"runs; peak {m.get('peak_mem_gb')} GB")
        else:
            r = last.get(s)
            if r and r.get("summary") == NOT_READY:
                lines.append(f"{s} {arm}: skipped, {NOT_READY} ({r.get('note') or ''})")
                continue
            lines.append(f"{s} {arm}: not started" + (f" ({r.get('summary')})" if r and r.get("summary") else ""))
    end = steps[-1] if steps else {}
    led = 0.0
    if lay.ledger.exists():
        for row in lay.ledger.read_text(encoding="utf-8").splitlines():
            cells = [x.strip() for x in row.split("|")]
            if len(cells) > 5 and "line J" in cells[5] and "B231" in cells[5]:
                try:
                    led += float(cells[4])
                except ValueError:
                    pass
    done = lay.marker.exists()
    head = ("M8 line J (B231): " + ("all five arms done." if done else
            f"stopped: {end.get('state', 'no step record')} at {end.get('step', '-')} (exit {end.get('rc', '-')}): "
            f"{end.get('note') or end.get('summary') or ''}".strip()))
    if not done and str(end.get("rc")) == "5":
        head += " Resume next night: the same launcher command continues every partial arm by id with the same settings."
    body = head + "\n\n" + "\n".join("- " + l for l in lines) + (f"\n\nLedger rows of line J: {led:.2f} h (runs/m8/STUDIO_HOURS.md). "
            "Answer files: work/m8/line_j/answers/<arm>.jsonl (+ .meta.json, .done); no answer text was read by the chain.")
    print(body)
    return 0


# ---------------------------------------------------------------- the command line
def build_parser():
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    sub = ap.add_subparsers(dest="cmd", required=True)

    def add(name, fn, ctx=True, step=False):
        p = sub.add_parser(name)
        p.set_defaults(fn=fn)
        if ctx:
            add_ctx(p)
        if step:
            p.add_argument("--step", required=True, choices=STEPS)
        return p

    p = add("rows", cmd_rows)
    p.add_argument("--write", action="store_true")
    p.add_argument("--stub-rows", default=None)
    add("check-arm", cmd_check_arm, step=True)
    p = add("gen-cmd", cmd_gen_cmd, step=True)
    p.add_argument("--gen", default=None)
    p.add_argument("--gpy", default=None)
    add("guard-args", cmd_guard_args, step=True)
    add("settings", cmd_settings, step=True)
    add("finish", cmd_finish, step=True)
    add("check-done", cmd_check_done, step=True)
    add("est", cmd_est, step=True)
    add("progress", cmd_progress, step=True)
    add("marker", cmd_marker)
    p = add("plan", cmd_plan)
    p.add_argument("--night-start", default="22:00")
    p.add_argument("--cutoff", default="08:30")
    p.add_argument("--others-wait-min", type=float, default=60.0)
    p.add_argument("--stub-rows", default=None)
    p.add_argument("--gen", default=None)
    p.add_argument("--gpy", default=None)
    add("notice", cmd_notice)
    p = add("cutoff-check", cmd_cutoff_check, ctx=False)
    p.add_argument("--cutoff", default="08:30")
    p.add_argument("--night-start", required=True)
    p.add_argument("--fake-now", default=None)
    p = add("watch", cmd_watch, ctx=False, step=True)
    p.add_argument("--log", required=True)
    p.add_argument("--chain-log", required=True)
    p.add_argument("--sessions", required=True)
    p.add_argument("--cutoff", default="08:30")
    p.add_argument("--night-start", required=True)
    p.add_argument("--poll", type=float, default=2.0)
    p.add_argument("--fake-now", default=None)
    p.add_argument("--clock-speed", type=float, default=1.0)
    p.add_argument("cmd", nargs=argparse.REMAINDER)
    p = add("others", cmd_others, ctx=False)
    p.add_argument("--wait-min", type=float, default=60.0)
    p.add_argument("--stub-others", default=None)
    p.add_argument("--no-sleep", action="store_true")
    p = add("lock", cmd_lock, ctx=False)
    p.add_argument("action", choices=("acquire", "release"))
    p.add_argument("--file", required=True)
    p.add_argument("--pid", type=int, required=True)
    p = add("status", cmd_status, ctx=False)
    p.add_argument("--file", required=True)
    p.add_argument("--state", required=True)
    p.add_argument("--needs-human", default="no")
    p.add_argument("--note", required=True)
    p = add("step-record", cmd_step_record, ctx=False)
    p.add_argument("--file", required=True)
    p.add_argument("--step", required=True)
    p.add_argument("--state", required=True)
    p.add_argument("--start", required=True)
    p.add_argument("--end", required=True)
    p.add_argument("--rc", type=int, required=True)
    p.add_argument("--summary", default="")
    p.add_argument("--note", default="")
    return ap


def main(argv=None):
    a = build_parser().parse_args(argv)
    try:
        return a.fn(a)
    except Refused as e:
        print(f"REFUSED: {e}" if e.code == EXIT_INPUTS else str(e), file=sys.stderr)
        return e.code


if __name__ == "__main__":
    sys.exit(main())
