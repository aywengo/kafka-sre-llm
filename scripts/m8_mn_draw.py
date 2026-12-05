#!/usr/bin/env python
"""M8 (KAF-5) B249: H-12's draw, Q6b's reordered copy and S7's 150 rows for lines M and N. CPU only, stdlib only, ids only: no
model, no server, and no question, answer or row text is read into a line or a record (a rows file is copied as bytes, line by line).
Contract: runs/m8/reports/b247_line_mn_contract.md, section 2.4.

    .venv/bin/python scripts/m8_mn_draw.py h12      --items work/m8/mech/items_m8_mech100_owner.jsonl --out work/m8/line_n/h12_ids.json
                                                    [--seed 0] [--n 50] [--write]
    .venv/bin/python scripts/m8_mn_draw.py q6b-copy --rows work/m8/line_n/rows/mech_rows.jsonl
                                                    --out work/m8/line_n/rows/mech_rows_q6b.jsonl [--seed 1] [--write]
    .venv/bin/python scripts/m8_mn_draw.py s7-rows  --rows work/m8/line_j/rows/judged_rows.jsonl --baseline-ids eval/m8/judged/baseline_ids.txt
                                                    --out work/m8/line_n/rows/s7_rows.jsonl [--write]

h12: the items file's sha256 must be freeze 1.4's (2e187ab6..., H-21) and hold 100 rows with 100 unique ids; only each row's `id` is
  read. The draw is random.Random(seed).sample(sorted(ids), n) (P-45's seed 0). The record {seed, n, source, source_sha256, n_source,
  ids (sorted), ids_sha256, ids_sha256_rule, rule, drawn, script_sha256} is written to --out, never over an existing file.
  It runs once, after landing and before v8's signing, so that v8 records ids_sha256 (H-12 is drawn before line M's first answer).
q6b-copy: the 100 mechanical rows in a second seeded order: random.Random(seed).sample(range(100), 100) (seed 1), each row a
  byte-for-byte copy of its line, the sibling ids file (<name>.ids.jsonl, {"id": ...} a line, as line J's check_rows_file reads it)
  permuted the same way. Writes --out, its .ids.jsonl and <stem>.json: {seed, n, rule, source, source_sha256, source_ids_sha256,
  out_sha256, out_ids_sha256, order_sha256, written, script_sha256}.
s7-rows: line J's judged rows (sha256 and ids sha256 pinned to line J's rows.json of 2 Dec) whose ids are not among the baseline's
  100 (baseline_ids.txt, sha256 pinned to line J's H-05 pin 85fc4096...): 150 rows in file order, byte-for-byte, with their ids
  file. Writes --out, its .ids.jsonl and <stem>.json: {n: 150, source, source_sha256, source_ids_sha256, baseline_ids,
  baseline_ids_sha256, out_sha256, ids_sha256, written, script_sha256}.
Every output rows file has its .ids.jsonl beside it, with the same count (checked after the write). Without --write a subcommand prints
what it would write and writes nothing. Outputs are written under a temporary name and renamed; the record is written last.
LINE: one `DRAW <what> n=<k> sha256=<prefix> written=<path|no>` line (the sha256 of the drawn ids for h12, of the output rows for the
copies). A refusal prints `REFUSED: <reason>` (counts, paths and hash prefixes only) to stderr.
EXIT: 0 done (or the dry print); 6 refused: a pin, a count, a duplicate id, a missing input or an existing output.
"""
import argparse
import datetime as dt
import hashlib
import json
import os
import random
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
EXIT_OK, EXIT_REFUSED = 0, 6
ITEMS_SHA = "2e187ab60656faf544cf5ac53ac67296e0e91ee0a4762c35dd4954bc6cc92156"        # M8_mech100_owner, freeze 1.4 (H-21)
N_ITEMS = 100
BASELINE_SHA = "85fc409643cb766ed498444f10ea2c8ae1ff442b6fa32f6cb18e36633ee35968"     # H-05: scripts/m8_line_j_lib.py PINS
N_BASELINE = 100
JUDGED_ROWS_SHA = "92812bf6bda42be417ebab4b53486837e62899c20e10a6481bb4c620b5eaa911"  # work/m8/line_j/rows/rows.json (2 Dec)
JUDGED_IDS_SHA = "3077494cfbeaca66166c61c98c39d82ed91a967c317e833374e4f2c4cc742c59"   # the same record's ids_sha256
N_JUDGED, N_S7 = 250, 150
N_MECH = 100
PREFIX = 12


class Refused(Exception):
    pass


class Parser(argparse.ArgumentParser):
    def error(self, message):
        raise Refused(f"arguments: {message}")


def sha_bytes(b):
    return hashlib.sha256(b).hexdigest()


def sha_file(path):
    return sha_bytes(Path(path).read_bytes())


def script_sha():
    return sha_file(Path(__file__).resolve())


def now():
    return dt.datetime.now().astimezone().isoformat(timespec="seconds")


def rel(path):
    ap = Path(os.path.abspath(str(path)))
    try:
        return str(ap.relative_to(ROOT))
    except ValueError:
        return str(ap).replace(os.path.expanduser("~"), "~")


def ids_sha(ids):
    """The rule for a list of ids: sha256 of its JSON (json.dumps of the list, default separators)."""
    return sha_bytes(json.dumps(list(ids)).encode())


IDS_RULE = "sha256 of json.dumps(<the ids, sorted>) (default separators)"


def ids_path(rows_path):
    return Path(rows_path).with_suffix(".ids.jsonl")


def record_path(out):
    return Path(out).with_suffix(".json")


def read_lines(path, what):
    """The file's lines as bytes (without the newline); refuses an empty line or a missing file."""
    f = Path(path)
    if not f.is_file():
        raise Refused(f"{what} {rel(f)} is not a file")
    data = f.read_bytes()
    if data and not data.endswith(b"\n"):
        raise Refused(f"{what} {rel(f)} does not end with a newline")
    lines = data.split(b"\n")[:-1] if data else []
    if any(not x.strip() for x in lines):
        raise Refused(f"{what} {rel(f)} has an empty line")
    return lines


def read_ids_file(path, what):
    out = []
    for k, raw in enumerate(read_lines(path, what)):
        try:
            x = json.loads(raw)
            out.append(str(x["id"]))
        except (ValueError, KeyError, TypeError):
            raise Refused(f"{what} {rel(path)} line {k + 1} has no id")
    return out


def unique(ids, what):
    if len(set(ids)) != len(ids):
        raise Refused(f"{what}: {len(ids) - len(set(ids))} duplicate id(s)")


def rows_with_ids(rows_path, what):
    rows = read_lines(rows_path, what)
    ids = read_ids_file(ids_path(rows_path), f"{what}'s ids file")
    if len(rows) != len(ids):
        raise Refused(f"{what} {rel(rows_path)}: {len(rows)} rows, {len(ids)} ids in {rel(ids_path(rows_path))}")
    unique(ids, what)
    return rows, ids


def refuse_existing(paths):
    have = [rel(x) for x in paths if Path(x).exists()]
    if have:
        raise Refused(f"the output exists ({', '.join(have)}); never overwritten")


def write_atomic(path, data):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name("." + path.name + ".tmp")
    with open(tmp, "wb") as f:
        f.write(data)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)


def json_bytes(obj):
    return (json.dumps(obj, indent=1, sort_keys=True) + "\n").encode()


def ids_body(ids):
    return "".join(json.dumps({"id": i}) + "\n" for i in ids).encode()


def write_rows(out, rows, ids, record):
    """Rows, then their ids file, then the record; the counts checked after the write."""
    body = b"".join(r + b"\n" for r in rows)
    ibody = ids_body(ids)
    write_atomic(out, body)
    write_atomic(ids_path(out), ibody)
    back_rows = read_lines(out, "the output")
    back_ids = read_ids_file(ids_path(out), "the output's ids file")
    if len(back_rows) != len(back_ids) or back_ids != list(ids):
        raise Refused(f"{rel(out)}: {len(back_rows)} rows and {len(back_ids)} ids after the write")
    write_atomic(record_path(out), json_bytes(record))


def say_draw(what, n, sha, written):
    print(f"DRAW {what} n={n} sha256={sha[:PREFIX]} written={rel(written) if written else 'no'}", flush=True)


# ---------------------------------------------------------------- h12
def draw_h12(items, seed, n):
    lines = read_lines(items, "--items")
    src_sha = sha_file(items)
    if src_sha != ITEMS_SHA:
        raise Refused(f"--items {rel(items)}: sha256 {src_sha[:PREFIX]}... is not freeze 1.4's {ITEMS_SHA[:PREFIX]}...")
    ids = []
    for k, raw in enumerate(lines):
        try:
            ids.append(str(json.loads(raw)["id"]))       # only the id is read
        except (ValueError, KeyError, TypeError):
            raise Refused(f"--items {rel(items)} line {k + 1} has no id")
    if len(ids) != N_ITEMS:
        raise Refused(f"--items {rel(items)}: {len(ids)} rows, {N_ITEMS} expected")
    unique(ids, "--items")
    if not 0 < n <= len(ids):
        raise Refused(f"--n {n} is not between 1 and {len(ids)}")
    picked = sorted(random.Random(seed).sample(sorted(ids), n))
    return {"seed": seed, "n": n, "source": rel(items), "source_sha256": src_sha, "n_source": len(ids), "ids": picked,
            "ids_sha256": ids_sha(picked), "ids_sha256_rule": IDS_RULE,
            "rule": f"random.Random({seed}).sample(sorted(<the {len(ids)} ids>), {n}); ids stored sorted"}


def cmd_h12(a):
    rec = draw_h12(a.items, a.seed, a.n)
    out = Path(a.out)
    refuse_existing([out])
    if a.write:
        write_atomic(out, json_bytes({**rec, "drawn": now(), "script_sha256": script_sha()}))
    say_draw("h12", rec["n"], rec["ids_sha256"], out if a.write else None)
    return EXIT_OK


# ---------------------------------------------------------------- q6b-copy
def copy_q6b(rows_path, seed):
    rows, ids = rows_with_ids(rows_path, "--rows")
    if len(rows) != N_MECH:
        raise Refused(f"--rows {rel(rows_path)}: {len(rows)} rows, {N_MECH} expected")
    order = random.Random(seed).sample(range(len(rows)), len(rows))
    out_rows = [rows[j] for j in order]
    out_ids = [ids[j] for j in order]
    return out_rows, out_ids, {
        "seed": seed, "n": len(rows), "rule": f"random.Random({seed}).sample(range({len(rows)}), {len(rows)}): row k of the copy is "
                                              "row order[k] of the source, byte for byte; the ids file permuted the same way",
        "source": rel(rows_path), "source_sha256": sha_file(rows_path), "source_ids_sha256": sha_file(ids_path(rows_path)),
        "out_sha256": sha_bytes(b"".join(r + b"\n" for r in out_rows)), "out_ids_sha256": sha_bytes(ids_body(out_ids)),
        "order_sha256": ids_sha(order)}


def cmd_q6b(a):
    out = Path(a.out)
    rows, ids, rec = copy_q6b(a.rows, a.seed)
    refuse_existing([out, ids_path(out), record_path(out)])
    if a.write:
        write_rows(out, rows, ids, {**rec, "out": rel(out), "written": now(), "script_sha256": script_sha()})
    say_draw("q6b-copy", rec["n"], rec["out_sha256"], out if a.write else None)
    return EXIT_OK


# ---------------------------------------------------------------- s7-rows
def select_s7(rows_path, baseline_path):
    b_sha = sha_file(baseline_path) if Path(baseline_path).is_file() else None
    if b_sha != BASELINE_SHA:
        raise Refused(f"--baseline-ids {rel(baseline_path)}: sha256 {str(b_sha)[:PREFIX]}... is not line J's pin {BASELINE_SHA[:PREFIX]}...")
    base = [x.decode("utf-8").strip() for x in read_lines(baseline_path, "--baseline-ids")]
    if len(base) != N_BASELINE:
        raise Refused(f"--baseline-ids {rel(baseline_path)}: {len(base)} ids, {N_BASELINE} expected")
    unique(base, "--baseline-ids")
    src_sha = sha_file(rows_path) if Path(rows_path).is_file() else None
    if src_sha != JUDGED_ROWS_SHA:
        raise Refused(f"--rows {rel(rows_path)}: sha256 {str(src_sha)[:PREFIX]}... is not line J's {JUDGED_ROWS_SHA[:PREFIX]}...")
    ids_sha_src = sha_file(ids_path(rows_path)) if ids_path(rows_path).is_file() else None
    if ids_sha_src != JUDGED_IDS_SHA:
        raise Refused(f"{rel(ids_path(rows_path))}: sha256 {str(ids_sha_src)[:PREFIX]}... is not line J's {JUDGED_IDS_SHA[:PREFIX]}...")
    rows, ids = rows_with_ids(rows_path, "--rows")
    if len(rows) != N_JUDGED:
        raise Refused(f"--rows {rel(rows_path)}: {len(rows)} rows, {N_JUDGED} expected")
    missing = set(base) - set(ids)
    if missing:
        raise Refused(f"{len(missing)} baseline id(s) are not among the judged rows' ids")
    bset = set(base)
    keep = [k for k, i in enumerate(ids) if i not in bset]
    if len(keep) != N_S7:
        raise Refused(f"{len(keep)} judged rows are outside the baseline, {N_S7} expected")
    out_rows, out_ids = [rows[k] for k in keep], [ids[k] for k in keep]
    return out_rows, out_ids, {
        "n": len(keep), "rule": "the judged rows whose ids are not in the baseline's 100, in file order, byte for byte",
        "source": rel(rows_path), "source_sha256": src_sha, "source_ids_sha256": ids_sha_src,
        "baseline_ids": rel(baseline_path), "baseline_ids_sha256": b_sha,
        "out_sha256": sha_bytes(b"".join(r + b"\n" for r in out_rows)), "ids_sha256": sha_bytes(ids_body(out_ids))}


def cmd_s7(a):
    out = Path(a.out)
    rows, ids, rec = select_s7(a.rows, a.baseline_ids)
    refuse_existing([out, ids_path(out), record_path(out)])
    if a.write:
        write_rows(out, rows, ids, {**rec, "out": rel(out), "written": now(), "script_sha256": script_sha()})
    say_draw("s7-rows", rec["n"], rec["out_sha256"], out if a.write else None)
    return EXIT_OK


# ---------------------------------------------------------------- main
def build_parser():
    ap = Parser(prog="m8_mn_draw.py", description=__doc__.split("\n\n")[0])
    sub = ap.add_subparsers(dest="cmd", required=True, parser_class=Parser)
    h = sub.add_parser("h12")
    h.add_argument("--items", required=True)
    h.add_argument("--out", required=True)
    h.add_argument("--seed", type=int, default=0)
    h.add_argument("--n", type=int, default=50)
    h.add_argument("--write", action="store_true")
    q = sub.add_parser("q6b-copy")
    q.add_argument("--rows", required=True)
    q.add_argument("--out", required=True)
    q.add_argument("--seed", type=int, default=1)
    q.add_argument("--write", action="store_true")
    s = sub.add_parser("s7-rows")
    s.add_argument("--rows", required=True)
    s.add_argument("--baseline-ids", required=True)
    s.add_argument("--out", required=True)
    s.add_argument("--write", action="store_true")
    return ap


def main(argv=None):
    try:
        a = build_parser().parse_args(sys.argv[1:] if argv is None else argv)
        return {"h12": cmd_h12, "q6b-copy": cmd_q6b, "s7-rows": cmd_s7}[a.cmd](a)
    except Refused as e:
        print(f"REFUSED: {e}", file=sys.stderr, flush=True)
        return EXIT_REFUSED


if __name__ == "__main__":
    sys.exit(main())
