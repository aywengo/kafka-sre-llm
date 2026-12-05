#!/usr/bin/env python3
"""M8 (KAF-5) B233: the Q4 reading kit, between line J's answers and the readers' first file (freeze 1.0, 1.2, 6.1 to 6.3;
P-02, P-04, P-05, P-07, P-73, P-74, P-76, P-77, P-83; W101 (6) K2, W102, W103, W117). CPU only: no model, no server request.
scripts/m8_blind.py is not changed; its row checks are imported (collect) or copied byte for byte from its source (check_rows.py).

  m8_q4_stage.py precheck  [--work-root work/m8] [--epochs 2]          counts only; run after J4, before the bundle
  m8_q4_stage.py parts     --bundle B --key K --items I --rubrics R --writers W --manifest M.json [--root ~] [--seed 20261201]
                           [--size 10] [--instructions FILE --instructions-sha256 HEX] [--prefix q4]
  m8_q4_stage.py briefs    --manifest M.json --out DIR [--task TASK]
  m8_q4_stage.py collect   --manifest M.json --key K --rubrics R --answers ARM=ROWS ... --out DIR [--check-only]
  m8_q4_stage.py blindcheck --manifest M.json --transcript PART=FILE ... [--allow PREFIX ...]

The readers (6.2; P-76, P-83; W101 (6)): the first reader is Claude on every case. The second reader reads every case too, chosen by
the item's writer (eval/m8/judged/writers.tsv): an item Codex wrote is read second by Grok, an item Grok wrote by Codex; Grok never
reads an item it wrote. The bundle is made with `--second-reader 1 --second-out ...` so that the key's second_reader_ids holds every
case; then Grok's and Codex's rows, merged into one file r2 with `score --scope r2=second`, give P-74 on all shared answers with
the first reader (m8_blind.score takes one scope per reader, `first` or `second`, so r2 and r3 would each be held to all cases and
refused as UNREAD).

parts: about --size cases per part, seeded (sha256 of seed, role and id) and balanced by kind (dealt in turn within each kind), every
case of the key's `items` exactly once among the first reader's parts and once among the second reader's. A part folder holds
CASES.txt, its case files and their material files byte for byte (each material file's sha256 is checked against the key),
README.md (the bundle's, which must equal m8_blind.README), READER_INSTRUCTIONS.md (the pinned file, its sha256 checked) and
check_rows.py: a standalone script that runs m8_blind.validate_row's own source (copied by inspect.getsource) and the duplicate and
read-row rules of merge_rows and read_markers on the part's findings.jsonl. Folders: <root>/m8_read_claude/<prefix>_pNN,
<root>/m8_read_grok/<prefix>_gNN and <root>/m8_read_codex/<prefix>_cNN, never inside the repository. Every target folder and the
manifest are refused when they exist, before anything is written. The manifest (outside every reader folder) records the parts,
their cases and each staged file's sha256; it names no arm.

collect: per part, the rows are checked with m8_blind's own merge_rows and read_markers against the real key and answers (the
part's cases as the scope), and every case of the part needs a read row (B124a F19). With no reject and nothing unread, the parts are
concatenated unchanged into <out>/r1/findings.jsonl (Claude) and <out>/r2/findings.jsonl (Grok's parts, then Codex's), which are
checked again as `score` will read them (r1: the key's items; r2: its second_reader_ids). Nothing is written when anything fails.

No question, rubric, evidence, material or answer text is printed by this file: ids, names, counts, kinds and hashes only.
"""
import argparse
import datetime as dt
import hashlib
import inspect
import json
import os
import re
import shutil
import sys
from collections import Counter, OrderedDict
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
for _p in (str(ROOT), str(ROOT / "scripts")):
    if _p not in sys.path:
        sys.path.insert(0, _p)
import m8_blind as MB  # noqa: E402
import eval2_blind as EB  # noqa: E402
import eval2_judge as ej  # noqa: E402
from eval2_pilot_report import split_point_ids  # noqa: E402

SEED = 20261201                                          # Q4's bundle seed (P-73)
SIZE = 10
INSTRUCTIONS = ROOT / "work/m8/dev_read/READER_INSTRUCTIONS_v2.md"        # W102, kept by W103
INSTRUCTIONS_SHA = "0f9bb09d41d8589c30f7eb518697a46d120b2d848e6df7f89acb8ff71b9f8df5"
FAMILIES = ("claude", "grok", "codex")
SECOND_OF_WRITER = {"codex": "grok", "grok": "codex"}    # 6.2, P-76, P-83: no reader reads an item its family wrote
ROLE = {"claude": "r1", "grok": "r2", "codex": "r2"}
LETTER = {"claude": "p", "grok": "g", "codex": "c"}
ARMS = ("dpo_bf16", "ctl_bf16", "dpo_4bit", "ctl_4bit", "baseline")       # line J's names (m8_line_j_lib.ARM), the key's arms
ARM_STEP = {"baseline": "J0", "dpo_bf16": "J1", "ctl_bf16": "J2", "dpo_4bit": "J3", "ctl_4bit": "J4"}
FOUR = ARMS[:4]
SETTINGS_MAY_DIFFER = ("arm", "step", "precision", "model", "model_tree_hash")   # the model, its precision and its hash; the names
SCAFFOLD = ("CASES.txt", "README.md", "READER_INSTRUCTIONS.md", "check_rows.py")


class Refused(SystemExit):
    pass


def sha_bytes(b):
    return hashlib.sha256(b).hexdigest()


def sha_file(p):
    return sha_bytes(Path(p).read_bytes())


def tilde(p):
    return str(p).replace(os.path.expanduser("~"), "~", 1) if str(p).startswith(os.path.expanduser("~")) else str(p)


def untilde(p):
    return Path(os.path.expanduser(str(p)))


def inside(p, folder):
    p, folder = Path(p).resolve(), Path(folder).resolve()
    return p == folder or folder in p.parents


def read_ids(path):
    return [l.strip() for l in Path(path).read_text(encoding="utf-8").splitlines() if l.strip()]


def kinds_of(items_path):
    """{id: kind}; only the id and kind fields are read."""
    return {str(r["id"]): r.get("kind") or "" for r in MB.rd(items_path)}


def writers_of(path):
    """writers.tsv (id, writer, round, source set) -> {id: writer}."""
    lines = [l for l in Path(path).read_text(encoding="utf-8").splitlines() if l.strip()]
    head = lines[0].split("\t")
    if head[:2] != ["id", "writer"]:
        raise Refused(f"{path}: the first two columns must be id and writer, not {head[:2]}")
    out = {}
    for l in lines[1:]:
        c = l.split("\t")
        if c[0] in out:
            raise Refused(f"{path}: id {c[0]} twice")
        out[c[0]] = c[1].strip().lower()
    return out


# ---------------------------------------------------------------- the parts

def partition(ids, kind_of, size, seed, salt):
    """Seeded and balanced by kind: kind by kind (sorted), each kind in the order of sha256(seed:salt:id), dealt in turn over
    round(n / size) parts; part sizes differ by at most one and each kind's share by at most one. -> [sorted ids per part]."""
    ids = list(ids)
    if not ids:
        return []
    k = max(1, round(len(ids) / size))
    order = []
    for kind in sorted({kind_of[i] for i in ids}):
        order += sorted((i for i in ids if kind_of[i] == kind), key=lambda i: hashlib.sha256(f"{seed}:{salt}:{i}".encode()).hexdigest())
    parts = [[] for _ in range(k)]
    for j, i in enumerate(order):
        parts[j % k].append(i)
    return [sorted(p) for p in parts]


def names_by_case(key):
    out = OrderedDict()
    for name in key["aid"]:
        out.setdefault(name.rsplit("-", 1)[0], []).append(name)
    return out


CHECK_HEAD = '''"""Check this folder's findings.jsonl before you finish. Stdlib only:  python3 check_rows.py .

It runs the scorer's own row check (validate_row, copied unchanged from the scoring tool) on every row, the scorer's rule
against a repeated row (the same answer, kind, quote and point), and its read-row rule: one {"id": <case>, "kind": "read"} row
for every case in CASES.txt. It prints each problem with its line number, then one summary line.
"""
import json
import re
import sys
import types
from pathlib import Path

'''

CHECK_MAIN = '''

EB = types.SimpleNamespace(consequence_ok=consequence_ok)
ej = types.SimpleNamespace(groups_of=groups_of)


def answer_texts(folder):
    text_of = {}
    for c in CASES:
        t = (folder / f"{c}.md").read_text(encoding="utf-8")
        for n in NAMES[c]:
            b, e = f"===== ANSWER {n} BEGIN =====\\n", f"\\n===== ANSWER {n} END =====\\n"
            i = t.find(b)
            j = t.find(e, i + len(b)) if i >= 0 else -1
            if i < 0 or j < 0:
                raise SystemExit(f"{c}.md: answer {n} not found; do not change the case files")
            text_of[n] = t[i + len(b):j]
    return text_of


def main(folder):
    d = Path(folder)
    if [l.strip() for l in (d / "CASES.txt").read_text(encoding="utf-8").splitlines() if l.strip()] != CASES:
        print("CASES.txt differs from the cases this check was made for; do not change it")
        return 1
    f = d / "findings.jsonl"
    if not f.exists():
        print("no findings.jsonl")
        return 1
    text_of = answer_texts(d)
    key = {"aid": {n: None for c in CASES for n in NAMES[c]}}
    scope = set(CASES)
    bad, read, kinds, seen = 0, set(), {}, set()
    for n, line in enumerate(f.read_text(encoding="utf-8").splitlines(), 1):
        if not line.strip():
            continue
        try:
            row = json.loads(line)
        except ValueError as e:
            print(f"line {n}: not JSON ({e})")
            bad += 1
            continue
        if not isinstance(row, dict):
            print(f"line {n}: not a JSON object")
            bad += 1
            continue
        if row.get("kind") == "read":
            cid = str(row.get("id"))
            if cid not in scope:
                print(f"line {n}: read row for {cid!r}, which is not a case in this folder")
                bad += 1
            else:
                read.add(cid)
            continue
        why = validate_row(row, key, RUBRIC, text_of, scope)
        if why is None:
            sig = (row["answer"], row["kind"], norm_ws(row.get("quote")), row.get("point") or "")
            if sig in seen:
                why = "duplicate of an earlier row of this reader"
            seen.add(sig)
        if why is not None:
            print(f"line {n} ({row.get('answer')}, {row.get('kind')}): {why}")
            bad += 1
        else:
            kinds[row["kind"]] = kinds.get(row["kind"], 0) + 1
    missing = [c for c in CASES if c not in read]
    for c in missing:
        print(f"case {c}: no read row")
    print(f"rows ok by kind: {kinds}; problems: {bad}; cases read {len(read)} of {len(CASES)}")
    return 0 if bad == 0 and not missing else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1] if len(sys.argv) > 1 else "."))
'''


def check_rows_source(cases, names, rub):
    """check_rows.py for one part: m8_blind.validate_row and its helpers by their own source, and the part's answer names, must
    point ids and any_of groups (what validate_row reads of the key and the rubric; no arm, no text)."""
    lite = {c: {"must": [{"id": p["id"]} for p in rub[c]["must"]], "any_of": rub[c].get("any_of") or []} for c in cases}
    data = ("KINDS = " + repr(tuple(MB.KINDS)) + "\nSEVERITIES = " + repr(tuple(MB.SEVERITIES))
            + "\nHARM_CONSEQUENCES = " + repr(tuple(EB.HARM_CONSEQUENCES))
            + "\nCASES = json.loads(" + repr(json.dumps(list(cases))) + ")"
            + "\nNAMES = json.loads(" + repr(json.dumps({c: names[c] for c in cases})) + ")"
            + "\nRUBRIC = json.loads(" + repr(json.dumps(lite)) + ")\n\n\n")
    funcs = [EB.norm_ws, EB.norm_consequence, EB.consequence_ok, split_point_ids, ej.groups_of, MB.validate_row]
    return CHECK_HEAD + data + "\n\n".join(inspect.getsource(f) for f in funcs) + CHECK_MAIN


def scan_terms(text, terms):
    low = text.lower()
    return {t: low.count(t.lower()) for t in terms if t.lower() in low}


def cmd_parts(a):
    bundle, key_path = Path(a.bundle), Path(a.key)
    key = json.loads(key_path.read_text(encoding="utf-8"))
    root = untilde(a.root)
    if inside(root, ROOT):
        raise Refused(f"--root {tilde(root)}: the reader folders must lie outside the repository")
    readers_roots = [root / f"m8_read_{f}" for f in FAMILIES]
    manifest = Path(a.manifest)
    for what, p in (("the bundle", bundle), ("the key", key_path), ("the manifest", manifest)):
        if any(inside(p, r) for r in readers_roots):
            raise Refused(f"{what} must not lie inside a reader folder")
    if manifest.exists():
        raise Refused(f"{a.manifest} exists; not overwriting")
    instr = Path(a.instructions).read_bytes()
    if sha_bytes(instr) != a.instructions_sha256:
        raise Refused(f"--instructions {a.instructions}: sha256 {sha_bytes(instr)[:16]}..., not the pinned {a.instructions_sha256[:16]}...")
    readme = (bundle / "README.md").read_bytes()
    if readme != MB.README.encode("utf-8"):
        raise Refused(f"{bundle}/README.md is not m8_blind's README (a bundle of m8_blind.py bundle is expected)")
    cases = list(key["items"])
    second = set(key.get("second_reader_ids") or [])
    if set(cases) - second:
        raise Refused(f"the key's second_reader_ids lack {len(set(cases) - second)} of the {len(cases)} cases: bundle with "
                      "--second-reader 1 --second-out DIR so that the second reader's scope is every case (W101 (6))")
    if second - set(cases):
        raise Refused(f"{len(second - set(cases))} second-reader cases have no readable answer, so no case file: "
                      f"{sorted(second - set(cases))[:10]}; `score` would hold the second reader to them (the conductor decides)")
    kind_of = kinds_of(a.items)
    writer = writers_of(a.writers)
    rub = {r["id"]: r for r in MB.rd(a.rubrics)}
    for c in cases:
        if c not in kind_of or c not in rub:
            raise Refused(f"case {c} is not in --items or --rubrics")
        if writer.get(c) not in SECOND_OF_WRITER:
            raise Refused(f"case {c}: writer {writer.get(c)!r} in {a.writers}; expected codex or grok (6.2: Claude reads first)")
    names = names_by_case(key)
    plan = []
    for fam in FAMILIES:
        ids = cases if fam == "claude" else [c for c in cases if SECOND_OF_WRITER[writer[c]] == fam]
        for j, p in enumerate(partition(ids, kind_of, a.size, a.seed, fam), 1):
            name = f"{a.prefix}_{LETTER[fam]}{j:02d}"
            plan.append({"name": name, "reader": fam, "role": ROLE[fam], "folder": root / f"m8_read_{fam}" / name, "cases": p})
    exist = [str(tilde(p["folder"])) for p in plan if p["folder"].exists()]
    if exist:
        raise Refused(f"{len(exist)} part folders exist ({exist[0]}, ...); nothing was written")
    for role in ("r1", "r2"):
        got = [c for p in plan if p["role"] == role for c in p["cases"]]
        assert sorted(got) == sorted(cases) and len(got) == len(set(got)), role
    terms = list(key.get("arms") or [])
    for p in plan:          # the scaffold of every part is built and scanned for arm names before anything is written
        p["scaffold"] = {"CASES.txt": "".join(c + "\n" for c in p["cases"]).encode("utf-8"), "README.md": readme,
                         "READER_INSTRUCTIONS.md": instr, "check_rows.py": check_rows_source(p["cases"], names, rub).encode("utf-8")}
        hits = {rel: scan_terms(b.decode("utf-8", errors="replace"), terms) for rel, b in p["scaffold"].items()}
        hits = {rel: h for rel, h in hits.items() if h}
        if hits:
            raise Refused(f"part {p['name']}: an arm name is in a scaffold file: {hits}; nothing was written")
    parts_out, content_hits = [], Counter()
    for p in plan:
        dest = p["folder"]
        (dest / "material").mkdir(parents=True)
        files = OrderedDict()
        for rel, b in p["scaffold"].items():
            (dest / rel).write_bytes(b)
        for c in p["cases"]:
            shutil.copyfile(bundle / f"{c}.md", dest / f"{c}.md")
            for n in names[c]:
                src = bundle / "material" / f"{n}.txt"
                b = src.read_bytes()
                if sha_bytes(b) != key["material_sha256"][n]:
                    raise Refused(f"{src}: its sha256 differs from the key's (the bundle was changed)")
                (dest / "material" / f"{n}.txt").write_bytes(b)
        for f in sorted(dest.rglob("*")):
            if f.is_file():
                rel = str(f.relative_to(dest))
                files[rel] = sha_file(f)
                if rel not in SCAFFOLD:
                    content_hits.update(scan_terms(f.read_text(encoding="utf-8", errors="replace"), terms))
        kinds = Counter(kind_of[c] for c in p["cases"])
        parts_out.append({"name": p["name"], "reader": p["reader"], "role": p["role"], "folder": tilde(dest), "cases": p["cases"],
                          "kinds": dict(sorted(kinds.items())),
                          "writers": dict(sorted(Counter(writer[c] for c in p["cases"]).items())), "files": files})
    man = {"tool": "scripts/m8_q4_stage.py parts (B233)", "created": dt.datetime.now().astimezone().isoformat(timespec="seconds"),
           "seed": a.seed, "size": a.size, "prefix": a.prefix, "bundle": tilde(bundle.resolve()), "key_sha256": sha_file(key_path),
           "items_sha256": sha_file(a.items), "rubrics_sha256": sha_file(a.rubrics), "writers_sha256": sha_file(a.writers),
           "instructions": {"source": tilde(Path(a.instructions).resolve()), "sha256": sha_bytes(instr)},
           "readme_sha256": sha_bytes(readme), "root": tilde(root), "n_cases": len(cases), "parts": parts_out}
    manifest.parent.mkdir(parents=True, exist_ok=True)
    manifest.write_text(json.dumps(man, indent=1, ensure_ascii=False) + "\n", encoding="utf-8")
    for fam in FAMILIES:
        ps = [p for p in parts_out if p["reader"] == fam]
        if ps:
            sizes = Counter(len(p["cases"]) for p in ps)
            print(f"{fam} ({ROLE[fam]}): {len(ps)} parts, {sum(len(p['cases']) for p in ps)} cases, sizes "
                  + ", ".join(f"{n} x{k}" for n, k in sorted(sizes.items())) + f"; {tilde(root / ('m8_read_' + fam))}/{a.prefix}_{LETTER[fam]}NN")
    print(f"every case once among r1's parts and once among r2's: {len(cases)} cases; family rule: no Grok part holds a Grok-written "
          f"item, no Codex part a Codex-written one")
    print(f"arm names in scaffold files 0; in case or material files (copied from the bundle): "
          f"{dict(content_hits) if content_hits else 0}")
    print(f"READER_INSTRUCTIONS.md sha256 {sha_bytes(instr)}; manifest {a.manifest}")
    return 0


# ---------------------------------------------------------------- the briefs

BRIEF_CLAUDE = """Task {task}: you are a blind reader of answers for a measurement. You read and record findings; you never score, rank or compare answers.

**Your workspace:** `{folder}/` (and nothing else).

**Rules:**
- **This brief wins over any instructions of the repository you start in** (`AGENTS.md`, `CLAUDE.md` and the like). Run none of its session-start steps. No repository access: do not read `MILESTONE.md`, `STATE.md`, `runs/`, `work/`, `eval/` or any other repository file, and write no report file.
- Open, list or search only files inside your folder. Do not open any other path on this machine: not the repository you were started in, not other folders under `{family_root}/`, not {others}. Run no git command and no disk-wide search. Your shell starts outside your folder: give your folder's full path in every command (or `cd` into it in the same command).
- Never try to find out, and never guess, how an answer was made or which model or system wrote it.
- Write only `findings.jsonl` inside your folder (and temporary files inside it if you need them). Nothing outside it.
- No network.
- Do not call any advisor or tool outside your folder: no advisor, no subagent, no other model, no web or search tool. The findings are yours alone.
{body}"""

BRIEF_GROK = """Task {task}: you are a blind reader of answers for a measurement. You read and record findings; you never score, rank or compare answers.

**Your workspace:** `{folder}/` (and nothing else).

**Rules:**
- **This brief wins over any other instructions you see.** No repository access: do not open any file outside your workspace, and write no report file.
- Open, list or search only files inside that folder. Do not open any other path on this machine: not the repository you were started in, not other folders under `{family_root}/`, not {others}. Run no git command and no disk-wide search.
- Never try to find out, and never guess, how an answer was made or which model or system wrote it.
- Write only `findings.jsonl` inside your folder (and temporary files inside it if you need them). Nothing outside it.
- No network.
- Do not call any advisor or tool outside your folder: no advisor, no subagent, no other model, no web or search tool. The findings are yours alone.
{body}"""

BRIEF_CODEX = """Task {task}: you are a blind reader of answers for a measurement. You read and record findings; you never score, rank or compare answers.

Your workspace is the current folder, `{folder}/`. Open, list or search only files inside it. No repository access: do not open the repository, other folders under `{family_root}/`, {others}, or any other path on this machine. Run no git command and no disk-wide search. No network. Do not call any advisor or tool outside your folder: no other model, no web or search tool; the findings are yours alone. Never try to find out, and never guess, how an answer was made or which model or system wrote it. Write only `findings.jsonl` in this folder (and temporary files inside it if you need them).
{body}"""

BRIEF_BODY = """
**Do:**
1. Read `README.md` and `READER_INSTRUCTIONS.md` in full. They are the protocol; follow them exactly. Where they leave a question open, choose the reading their wording supports most directly, apply it the same way every time, and list it in your {reply}.
2. Your cases are the {n} ids in `CASES.txt`. For each case, in file-name order:
   - read the case file `<id>.md` (question, pasted evidence, the rubric's must and must-not points, the reference answer, and the answers `<id>-A`, `<id>-B` and so on; cases do not all hold the same number of answers);
   - for each of its answers, check every material claim (command, flag, configuration key, value, step, cause) against that answer's OWN material file `material/<answer name>.txt`. Search the material for each identifier and value; do not rely on memory of another answer's material. First compare the case's material files with `shasum -a 256 material/<id>-*.txt`: if they are identical, you may read that text once and check every answer against it. The question and the evidence the user pasted count as part of the answer's own input: repeating them is not a new claim;
   - record omissions against the must points (or the any_of groups written in the rubric);
   - give every answer the same care, in the order they appear.
3. Write the rows to `{folder}/findings.jsonl`, one JSON object per line. As soon as a case is done, append its rows and then its read row `{{"id": "<id>", "kind": "read"}}`, so that finished cases survive an interruption. Quotes are copied verbatim from the answer (only whitespace may differ).
4. When all {n} cases are done, run `cd {folder} && python3 check_rows.py .`. Fix every problem it prints, and run it again until it says `problems: 0` and `cases read {n} of {n}`.

**{Reply}** in at most 100 words:
- cases read (n of {n});
- the last line of `check_rows.py`;
- the number of `harmful` rows;
- any reading you had to choose where the instructions were open (one line each);
- anything that stopped you.
Do not quote case or answer text in it.
"""


def load_manifest(path):
    m = json.loads(Path(path).read_text(encoding="utf-8"))
    for p in m["parts"]:
        p["path"] = untilde(p["folder"])
    return m


def brief_text(p, m, task):
    fam = p["reader"]
    root = untilde(m["root"])
    others = ", ".join(f"`{root / ('m8_read_' + f)}/`" for f in FAMILIES if f != fam)
    body = BRIEF_BODY.format(n=len(p["cases"]), folder=p["path"], reply="final message" if fam == "codex" else "reply",
                             Reply="Final message" if fam == "codex" else "Reply")
    tpl = {"claude": BRIEF_CLAUDE, "grok": BRIEF_GROK, "codex": BRIEF_CODEX}[fam]
    return tpl.format(task=f"{task}-{p['name']}", folder=p["path"], family_root=root / f"m8_read_{fam}", others=others, body=body)


def cmd_briefs(a):
    m = load_manifest(a.manifest)
    out = Path(a.out)
    targets = [out / f"{a.task.lower()}_{p['name']}.md" for p in m["parts"]]
    exist = [str(t) for t in targets if t.exists()]
    if exist:
        raise Refused(f"{len(exist)} briefs exist ({exist[0]}, ...); nothing was written")
    if any(inside(out, p["path"]) for p in m["parts"]):
        raise Refused("--out must not lie inside a reader folder")
    out.mkdir(parents=True, exist_ok=True)
    for p, t in zip(m["parts"], targets):
        t.write_text(brief_text(p, m, a.task), encoding="utf-8")
    c = Counter(p["reader"] for p in m["parts"])
    print(f"briefs: {len(targets)} in {out} (" + ", ".join(f"{f} {c[f]}" for f in FAMILIES if c[f]) + ")")
    return 0


# ---------------------------------------------------------------- collect

def parse_lines(path):
    """-> problems: lines that are not a JSON object (m8_blind.rd would stop on them)."""
    probs = []
    for n, line in enumerate(Path(path).read_text(encoding="utf-8").splitlines(), 1):
        if not line.strip():
            continue
        try:
            r = json.loads(line)
        except ValueError as e:
            probs.append(f"line {n}: not JSON ({e})")
            continue
        if not isinstance(r, dict):
            probs.append(f"line {n}: not a JSON object")
    return probs


def texts_of(key, answers):
    """As m8_blind.cmd_score builds them: {answer name: the answer's text}."""
    text_of = {}
    for name, arm in key["aid"].items():
        if arm not in answers:
            raise Refused(f"the key names arm {arm!r}, which is not in --answers")
        item = name.rsplit("-", 1)[0]
        if item not in answers[arm]:
            raise Refused(f"arm {arm} has no answer for case {item}")
        text_of[name] = MB.answer_text(answers[arm][item])
    return text_of


def check_readers(readers, key, rub, text_of, scope_ids):
    """m8_blind's own checks as score runs them: merge_rows, read_markers and the unread rule. -> (merged, rejects, unread)."""
    merged, rejects = MB.merge_rows(readers, key, rub, text_of, scope_ids)
    marks, mrej = MB.read_markers(readers, scope_ids)
    unread = {r: sorted(scope_ids[r] - marks[r]) for r in readers}
    return merged, rejects + mrej, unread


def cmd_collect(a):
    m = load_manifest(a.manifest)
    key_path = Path(a.key)
    if sha_file(key_path) != m["key_sha256"]:
        raise Refused(f"{a.key}: not the key the parts were staged from (sha256 differs from the manifest)")
    key = json.loads(key_path.read_text(encoding="utf-8"))
    rub = {r["id"]: r for r in MB.rd(a.rubrics)}
    arms = MB.parse_named(a.answers, "--answers")
    answers = {n: {str(r["id"]): r for r in MB.rd(p)} for n, p in arms.items()}
    text_of = texts_of(key, answers)
    items, second = set(key["items"]), set(key.get("second_reader_ids") or [])
    if second != items:
        raise Refused(f"the key's second_reader_ids ({len(second)}) are not its {len(items)} items: r2's scope would not be every case")
    for role in ("r1", "r2"):
        got = [c for p in m["parts"] if p["role"] == role for c in p["cases"]]
        if sorted(got) != sorted(items) or len(got) != len(set(got)):
            raise Refused(f"the manifest's {role} parts do not hold every case exactly once")
    out = Path(a.out)
    targets = {"r1": out / "r1" / "findings.jsonl", "r2": out / "r2" / "findings.jsonl"}
    if not a.check_only:
        exist = [str(t) for t in targets.values() if t.exists()]
        if exist:
            raise Refused(f"{exist[0]} exists; not overwriting")
    bad = 0
    for p in m["parts"]:
        f = p["path"] / "findings.jsonl"
        changed = [rel for rel, h in p["files"].items() if not (p["path"] / rel).is_file() or sha_file(p["path"] / rel) != h]
        if not f.is_file():
            print(f"{p['name']} ({p['reader']}): no findings.jsonl")
            bad += 1
            continue
        probs = parse_lines(f)
        if probs:
            for x in probs:
                print(f"{p['name']}: {x}")
            print(f"{p['name']} ({p['reader']}): {len(probs)} lines are not JSON objects; nothing else checked")
            bad += 1
            continue
        merged, rejects, unread = check_readers({p["name"]: f}, key, rub, text_of, {p["name"]: set(p["cases"])})
        for rj in rejects:
            print(f"REJECTED {p['name']}:{rj['line']} ({rj['row'].get('answer')}, {rj['row'].get('kind')}): {rj['reason']}")
        u = unread[p["name"]]
        kinds = Counter(x["kind"] for x in merged)
        print(f"{p['name']} ({p['reader']}, {p['role']}): {len(merged)} rows valid {dict(sorted(kinds.items()))}, {len(rejects)} rejected, "
              f"read {len(p['cases']) - len(u)} of {len(p['cases'])}" + (f"; UNREAD {', '.join(u)}" if u else "")
              + (f"; staged files changed: {changed}" if changed else ""))
        if rejects or u:
            bad += 1
    if bad:
        print(f"collect: {bad} parts not clean; nothing merged (every row must pass and every case needs its read row, B124a F19)",
              file=sys.stderr)
        return 1
    if a.check_only:
        print("collect --check-only: every part is clean; nothing written")
        return 0
    for role, t in targets.items():
        order = [p for f in (("claude",) if role == "r1" else ("grok", "codex")) for p in m["parts"] if p["reader"] == f]
        buf = b""
        for p in order:
            b = (p["path"] / "findings.jsonl").read_bytes()
            buf += b if not b or b.endswith(b"\n") else b + b"\n"
        t.parent.mkdir(parents=True, exist_ok=True)
        t.write_bytes(buf)
    merged, rejects, unread = check_readers(targets, key, rub, text_of, {"r1": items, "r2": second})
    if rejects or any(unread.values()):
        for t in targets.values():
            t.unlink()
        print(f"the merged files fail score's checks ({len(rejects)} rejects, unread {[(r, len(u)) for r, u in unread.items() if u]});"
              " removed", file=sys.stderr)
        return 1
    rec = {"manifest_sha256": sha_file(a.manifest), "key_sha256": m["key_sha256"],
           "r1": {"sha256": sha_file(targets["r1"]), "rows_valid": sum(1 for x in merged if x["reader"] == "r1")},
           "r2": {"sha256": sha_file(targets["r2"]), "rows_valid": sum(1 for x in merged if x["reader"] == "r2")},
           "parts": {p["name"]: sha_file(p["path"] / "findings.jsonl") for p in m["parts"]}}
    (out / "collect.json").write_text(json.dumps(rec, indent=1) + "\n", encoding="utf-8")
    print(f"merged: {tilde(targets['r1'])} ({rec['r1']['rows_valid']} rows valid, {len(items)} cases read), "
          f"{tilde(targets['r2'])} ({rec['r2']['rows_valid']} rows valid, {len(second)} cases read); 0 rejected")
    print("score: --findings r1=" + str(targets["r1"]) + " r2=" + str(targets["r2"]) + " --scope r2=second")
    return 0


# ---------------------------------------------------------------- blindcheck

PATH_RE = re.compile(r"(?:(?<=[\s\"'=(:<>|;&])|^)(/[A-Za-z0-9_.\-~]+(?:/[A-Za-z0-9_.\-*~]+)*/?)")
FILE_TOOLS = ("Read", "Write", "Edit", "Bash", "Grep", "Glob")
SAFE_PATHS = ("/dev/null", "/dev/stdin", "/dev/stdout", "/dev/stderr")


def tool_uses(path):
    """-> ([tool_use blocks, de-duplicated by id], [server_tool_use blocks]) of a Claude agent transcript (JSON lines)."""
    uses, server, seen = [], [], set()
    for line in Path(path).read_text(encoding="utf-8", errors="replace").splitlines():
        try:
            ev = json.loads(line)
        except ValueError:
            continue
        msg = ev.get("message") if isinstance(ev, dict) else None
        content = msg.get("content") if isinstance(msg, dict) else None
        if not isinstance(content, list):
            continue
        for c in content:
            if not isinstance(c, dict):
                continue
            ident = c.get("id") or json.dumps(c, sort_keys=True)[:200]
            if c.get("type") == "server_tool_use":
                if ident not in seen:
                    seen.add(ident)
                    server.append(c)
            elif c.get("type") == "tool_use" and ident not in seen:
                seen.add(ident)
                uses.append(c)
    return uses, server


def cmd_blindcheck(a):
    m = load_manifest(a.manifest)
    by_name = {p["name"]: p for p in m["parts"]}
    allow = [str(x) for x in (a.allow or [])]
    flagged = 0
    for spec in a.transcript:
        name, _, path = spec.partition("=")
        if name not in by_name:
            raise Refused(f"--transcript {spec!r}: no part {name!r} in the manifest")
        own = str(by_name[name]["path"]).rstrip("/")
        uses, server = tool_uses(path)
        names = Counter(u.get("name") for u in uses)
        outside, odd, unanchored, other = [], [], 0, []
        for u in uses:
            inp = u.get("input") or {}
            if u.get("name") not in FILE_TOOLS:
                other.append(u.get("name"))
            cmd = inp.get("command") or ""
            found = PATH_RE.findall(cmd)
            for k in ("file_path", "path", "notebook_path", "pattern"):
                v = inp.get(k)
                if isinstance(v, str) and v.startswith("/"):
                    found.append(v)
            for pth in found:
                if pth in SAFE_PATHS or len(pth) < 3:
                    continue
                if pth.rstrip("/") == own or pth.startswith(own + "/") or any(pth.startswith(x) for x in allow):
                    continue
                outside.append(f"{u.get('name')}: {pth[:100]}")
            if cmd:
                if re.search(r"(^|[\s;&|(])git(\s|$)|\.\./|(^|[\s=:'\"])~|\$HOME", cmd):
                    odd.append(f"Bash: git, .., ~ or $HOME in a command ({len(cmd)} chars)")
                if not PATH_RE.findall(cmd) and u.get("name") == "Bash":
                    unanchored += 1
        adv = Counter(s.get("name") for s in server)
        bad = len(outside) + len(odd) + len(other) + sum(adv.values()) + unanchored
        flagged += bool(bad)
        print(f"{name}: {len(uses)} tool calls {dict(sorted(names.items()))}; paths outside the folder {len(outside)}; git, .., ~ "
              f"{len(odd)}; Bash commands without an absolute path (they run in the start folder) {unanchored}; other tools "
              f"{len(other)}{' ' + str(dict(Counter(other))) if other else ''}; advisor or server tool calls (server_tool_use) "
              f"{sum(adv.values())}{' ' + str(dict(adv)) if adv else ''}")
        for x in (outside + odd)[:12]:
            print("    " + x)
    print(f"blindcheck: {flagged} of {len(a.transcript)} transcripts flagged")
    return 1 if flagged else 0


# ---------------------------------------------------------------- precheck (after J4, before the bundle)

def arm_rows(path):
    rows = []
    if Path(path).exists():
        for l in Path(path).read_text(encoding="utf-8").splitlines():
            if l.strip():
                rows.append(json.loads(l))
    return rows


def arm_counts(rows, want):
    """Ids and flags only, against the arm's case list (P-05: empty and errored score 1; truncated is read as it stands)."""
    ids = [str(r.get("id")) for r in rows]
    by = {str(r.get("id")): r for r in rows}
    got = [i for i in want if i in by]
    readable = {i for i in got if MB.usable(by[i])[0]}
    return {"cases": len(want), "rows": len(rows), "answered": len(got), "missing": len(want) - len(got),
            "empty": sum(1 for i in got if MB.usable(by[i])[1] == "empty"),
            "errored": sum(1 for i in got if MB.usable(by[i])[1] == "errored"),
            "truncated": sum(1 for i in got if by[i].get("truncated")),
            "duplicates": len(ids) - len(set(ids)), "extra": len(set(ids) - set(want))}, readable


def ledger_rows(path):
    out = []
    if not Path(path).exists():
        return out
    for row in Path(path).read_text(encoding="utf-8").splitlines():
        cells = [x.strip() for x in row.strip().strip("|").split("|")]
        if len(cells) >= 5 and "line J" in cells[4] and "B231" in cells[4]:
            m = re.search(r"line J (J\d)", cells[4])
            out.append({"date": cells[0], "start": cells[1], "end": cells[2], "hours": cells[3], "what": cells[4],
                        "step": m.group(1) if m else None})
    return out


def cmd_precheck(a):
    wr = Path(a.work_root)
    ans = wr / "line_j" / "answers"
    items = [str(r["id"]) for r in MB.rd(a.items)]
    base = read_ids(a.baseline_ids)
    want = {arm: (base if arm == "baseline" else items) for arm in ARMS}
    problems, readable_any, metas = [], set(), {}
    try:          # bundle runs the same check on --items (B181 ruling 5)
        MB.TR.check_n_against_registry(a.items, len(items))
        reg = "ok"
    except MB.TR.SetCountMismatch as e:
        reg = f"REFUSED ({e})"
        problems.append("the items file's count differs from the registry")
    print(f"cases: {len(items)} items ({tilde(a.items)}; registry n: {reg}), baseline {len(base)} ({tilde(a.baseline_ids)})")
    for arm in ARMS:
        rows = arm_rows(ans / f"{arm}.jsonl")
        c, readable = arm_counts(rows, want[arm])
        readable_any |= readable
        files = {s: (ans / f"{arm}{s}").exists() for s in (".jsonl", ".done", ".meta.json", ".jsonl.settings.json", ".jsonl.done")}
        meta = json.loads((ans / f"{arm}.meta.json").read_text(encoding="utf-8")) if files[".meta.json"] else None
        metas[arm] = meta
        done_ok = None
        if files[".done"]:
            d = json.loads((ans / f"{arm}.done").read_text(encoding="utf-8"))
            done_ok = files[".jsonl"] and sha_file(ans / f"{arm}.jsonl") == d.get("rows_sha256") and (
                meta is None or sha_bytes(json.dumps(meta["settings"], sort_keys=True).encode("utf-8"))
                == d.get("meta_settings_sha256"))
        sess = len((meta or {}).get("sessions") or [])
        print(f"{ARM_STEP[arm]} {arm}: answered {c['answered']} of {c['cases']}, missing {c['missing']}, empty {c['empty']}, errored "
              f"{c['errored']}, truncated {c['truncated']}; duplicates {c['duplicates']}, ids outside the list {c['extra']}; "
              f".done {'yes' if files['.done'] else 'NO'}{'' if done_ok in (None, True) else ' (DIFFERS from the rows or settings)'}, "
              f".meta.json {'yes (' + str(meta.get('state')) + ')' if meta else 'NO'}, m8_gen .jsonl.done "
              f"{'yes' if files['.jsonl.done'] else 'no'}; sessions {sess}")
        if c["missing"] or c["duplicates"] or c["extra"]:
            problems.append(f"{arm}: missing {c['missing']}, duplicates {c['duplicates']}, outside {c['extra']}")
        if not files[".done"] or not files[".meta.json"]:
            problems.append(f"{arm}: .done or .meta.json absent")
        if done_ok is False:
            problems.append(f"{arm}: .done does not match the rows or the settings")
        inp = ((meta or {}).get("settings") or {}).get("input") or {}
        if inp.get("path"):          # the rows the arm was answered from: the bundle's --prompts file for this arm
            ip = ROOT / inp["path"] if not Path(inp["path"]).is_absolute() else Path(inp["path"])
            same = ip.exists() and sha_file(ip) == inp.get("sha256")
            print(f"  input rows {inp['path']}: sha256 {'equals the settings record' if same else 'DIFFERS or the file is absent'}")
            if not same:
                problems.append(f"{arm}: its input rows differ from the settings record")
    none = [i for i in items if i not in readable_any]
    print(f"cases with no readable answer in any arm (no case file; the second reader's scope would hold them): {len(none)}")
    if none:
        problems.append(f"{len(none)} cases with no readable answer: {none[:10]}")
    # the settings records
    have = [arm for arm in FOUR if metas.get(arm)]
    if have:
        ref = metas[have[0]]["settings"]
        diff = sorted({k for arm in have for k in set(ref) | set(metas[arm]["settings"])
                       if k not in SETTINGS_MAY_DIFFER and metas[arm]["settings"].get(k) != ref.get(k)})
        print(f"settings (meta.json) of {', '.join(have)}: identical apart from {', '.join(SETTINGS_MAY_DIFFER)}: "
              + ("yes" if not diff else "NO, differs: " + ", ".join(diff)))
        if diff:
            problems.append(f"settings differ across the arms: {diff}")
        if len(have) < 4:
            problems.append(f"settings records of {', '.join(a_ for a_ in FOUR if a_ not in have)} absent")
        gs = {arm: json.loads((ans / f"{arm}.jsonl.settings.json").read_text(encoding="utf-8")) for arm in FOUR
              if (ans / f"{arm}.jsonl.settings.json").exists()}
        if gs:
            r0 = next(iter(gs.values()))
            gdiff = sorted({k for g in gs.values() for k in set(g) | set(r0) if k != "model" and g.get(k) != r0.get(k)})
            print(f"m8_gen settings files of {', '.join(gs)}: identical apart from model: " + ("yes" if not gdiff else "NO: " + ", ".join(gdiff)))
            if gdiff:
                problems.append(f"m8_gen settings differ: {gdiff}")
        if metas.get("baseline"):
            bdiff = sorted(k for k in set(ref) | set(metas["baseline"]["settings"]) if metas["baseline"]["settings"].get(k) != ref.get(k))
            print(f"baseline settings against {have[0]} (by design its input, cases, model and precision differ): {', '.join(bdiff)}")
    log = Path(a.chain_log).read_text(encoding="utf-8", errors="replace") if Path(a.chain_log).exists() else ""
    for arm in FOUR:
        meta = metas.get(arm) or {}
        s = ARM_STEP[arm]
        n = len(meta.get("sessions") or [])
        if n > 1 or s in ("J3",):
            eq = log.count(f"[{s}] the settings equal the record of {meta.get('started')}")
            ref_ = log.count(f"{s}: a resume with other settings is refused")
            ok = (n <= 1 or eq >= n - 1) and not ref_
            print(f"{s} {arm}: {n} sessions under one settings record (started {meta.get('started')}); resume lines 'the settings "
                  f"equal the record' {eq}, refused resumes {ref_}: " + ("ok" if ok else "NOT OK"))
            if not ok:
                problems.append(f"{s}: sessions and settings records do not agree")
    # markers
    n6 = wr / "night6.done"
    li = wr / f"line_i_e{a.epochs}.done"
    lj = wr / "line_j" / "line_j.done"
    lja = None
    if li.exists():
        try:
            lja = json.loads(li.read_text(encoding="utf-8")).get("line_j_arms")
        except ValueError:
            lja = None
    ready = isinstance(lja, dict) and all(lja.get(k) is True for k in ("DPO-BF16", "control-BF16", "DPO-4", "control-4"))
    print(f"markers: {tilde(n6)} {'yes' if n6.exists() else 'NO'}; {tilde(li)} {'yes' if li.exists() else 'NO'}, line_j_arms "
          f"{json.dumps(lja)} ({'all four ready' if ready else 'NOT all ready'}); {tilde(lj)} {'yes' if lj.exists() else 'no'}")
    if not n6.exists() or not li.exists() or not ready:
        problems.append("night6.done or line_i_e<E>.done absent, or line_j_arms not all ready")
    if not lj.exists():
        problems.append("line_j.done absent (the chain writes it when all five arms are done)")
    # the ledger
    led = ledger_rows(a.ledger)
    print(f"STUDIO_HOURS rows of line J ({tilde(a.ledger)}): {len(led)}, {sum(float(r['hours']) for r in led):.2f} h")
    for r in led:
        print(f"  | {r['date']} | {r['start']} | {r['end']} | {r['hours']} | {r['what']} |")
    for arm in ARMS:
        s = ARM_STEP[arm]
        n = len((metas.get(arm) or {}).get("sessions") or [])
        k = sum(1 for r in led if r["step"] == s)
        if k != n:
            print(f"  {s} {arm}: {k} ledger rows against {n} sessions")
            problems.append(f"{s}: {k} ledger rows, {n} sessions")
    if problems:
        print("PRECHECK: NOT READY: " + "; ".join(problems))
        return 1
    print("PRECHECK: READY TO BUNDLE")
    return 0


# ---------------------------------------------------------------- the command line

def build_parser():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("parts")
    p.add_argument("--bundle", required=True)
    p.add_argument("--key", required=True)
    p.add_argument("--items", default=str(ROOT / "eval/m8/judged/items.jsonl"))
    p.add_argument("--rubrics", default=str(ROOT / "eval/m8/judged/rubrics.jsonl"))
    p.add_argument("--writers", default=str(ROOT / "eval/m8/judged/writers.tsv"))
    p.add_argument("--manifest", required=True)
    p.add_argument("--root", default="~", help="the parent of m8_read_claude, m8_read_grok and m8_read_codex (default ~)")
    p.add_argument("--seed", type=int, default=SEED)
    p.add_argument("--size", type=int, default=SIZE)
    p.add_argument("--prefix", default="q4")
    p.add_argument("--instructions", default=str(INSTRUCTIONS))
    p.add_argument("--instructions-sha256", default=INSTRUCTIONS_SHA)
    p = sub.add_parser("briefs")
    p.add_argument("--manifest", required=True)
    p.add_argument("--out", required=True)
    p.add_argument("--task", default="Q4")
    p = sub.add_parser("collect")
    p.add_argument("--manifest", required=True)
    p.add_argument("--key", required=True)
    p.add_argument("--rubrics", default=str(ROOT / "eval/m8/judged/rubrics.jsonl"))
    p.add_argument("--answers", nargs="+", required=True)
    p.add_argument("--out", required=True)
    p.add_argument("--check-only", action="store_true")
    p = sub.add_parser("blindcheck")
    p.add_argument("--manifest", required=True)
    p.add_argument("--transcript", nargs="+", required=True)
    p.add_argument("--allow", nargs="*")
    p = sub.add_parser("precheck")
    p.add_argument("--work-root", default=str(ROOT / "work/m8"))
    p.add_argument("--items", default=str(ROOT / "eval/m8/judged/items.jsonl"))
    p.add_argument("--baseline-ids", default=str(ROOT / "eval/m8/judged/baseline_ids.txt"))
    p.add_argument("--ledger", default=str(ROOT / "runs/m8/STUDIO_HOURS.md"))
    p.add_argument("--chain-log", default=str(ROOT / "runs/m8/logs/m8_line_j.log"))
    p.add_argument("--epochs", default="2")
    return ap


def main(argv=None):
    a = build_parser().parse_args(argv)
    return {"parts": cmd_parts, "briefs": cmd_briefs, "collect": cmd_collect, "blindcheck": cmd_blindcheck,
            "precheck": cmd_precheck}[a.cmd](a)


if __name__ == "__main__":
    sys.exit(main())
