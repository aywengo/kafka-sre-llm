#!/usr/bin/env python
"""M9-0, the Studio side of the parity run: MLX BF16 answers the Spark's 40 token-id prompts (`runs/m9/M9_1_PREP.md` 7).

  .venv/bin/python scripts/m9_0_mlx_parity.py --prompts PARITY_PROMPTS.jsonl --model work/m8/hf_export/dpo_e2-bf16
                                              --out work/m9/parity/mlx_bf16 [--hard-stop-h 2.5] [--check-only] [--stub]
                                              [--allow-blob-mismatch NAME ...]

It is the MLX counterpart of the Spark brief's gguf_run.py and vllm_run.py (`runs/m9/spark/m9_0_qualification_brief.md`,
section 6 and Appendix A): the same prompts as token ids, greedy, at most 2048 new tokens, stop on the eos set {1, 106, 50},
one prompt at a time; then the self-repeat of the first 3 prompts at 256 tokens.

Order of work (nothing is loaded before the checks pass):
  1. Prompt checks: the prompts file's sha256, the row count (40), each row's messages_sha256 against Appendix B, and
     (integrity) each row's n_prompt_tokens and ids_sha256 against its own prompt_ids. Any mismatch: exit 6.
  2. Model folder checks (when --model is given): each of Appendix C's 14 sha256 values (13 shards and tokenizer.json) and 8
     git blob ids; then the content tree hash (`runs/m9/M9_1_PREP.md` 5.7: the sha256 of the sorted "<relative path> <sha256>"
     lines of every regular file; symbolic links refused), which is printed. Any mismatch: exit 6. --check-only stops here
     with exit 0 and loads nothing.
     --allow-blob-mismatch NAME (once per exact name) accepts a blob-id mismatch of that one small file (recorded in the
     output); for LICENSE, NOTICE and README.md it also accepts the file's absence (recorded with reason "missing").
     Any other missing file is refused, waiver or not. The shards and tokenizer.json can never be waived.
  3. The load check (the conductor's ruling D11): mlx-lm loads the folder in process, as the text model, and one short
     greedy generation runs from the first prompt's first 64 ids. It is written to <out>/load_check.jsonl. On any failure
     the job stops with exit 3 and reports; there is no fallback to another folder.
  4. Generation: the 40 prompts, resumable by id; one line per prompt; a row is appended to parity_answers.jsonl only
     when complete; then self_repeat.jsonl; then parity.done.

Exit codes (M8's contract): 0 done, 1 failed, 3 the load check failed, 5 --hard-stop-h reached (parity.partial.json is
written), 6 refused (arguments or inputs; nothing generated), 143 SIGTERM.
--stub replaces the model with a deterministic fake (no mlx import), for tests. --stub-load-fail makes its load check fail;
--stub-step-s sleeps per prompt.
"""
import argparse
import hashlib
import json
import os
import platform
import signal
import sys
import time
from importlib import metadata
from pathlib import Path

EXIT_DONE, EXIT_FAILED, EXIT_LOAD, EXIT_HARD_STOP, EXIT_REFUSED, EXIT_SIGTERM = 0, 1, 3, 5, 6, 143

ENGINE = "mlx_bf16"
EOS_IDS = (1, 106, 50)  # generation_config.json eos_token_id of the BF16 repository
MAX_TOKENS, REPEAT_TOKENS, REPEAT_N = 2048, 256, 3
N_ROWS = 40
PROMPTS_SHA256 = "23167f38cb1a08f87592a268fdca195ced836be63d4b2445f7045ef74238228b"

# Appendix B of the Spark brief: messages_sha256 per id
MESSAGES_SHA256 = {
    "d7-01": "c30f5ebf6511e98a2938654caca1e9bf4864048778ccd7b5ecc1186314c8e4a7",
    "d7-02": "6834e2b0c3293a54b6714f1af22a61470e2664736cb5cb25c3f8ceee94fff59c",
    "d7-03": "bf21f4e3ca156bc6c6126f542200ed7a4c630afe24c967cbd0ad054969920cdb",
    "d7-04": "af36de0550f38fc9a1c772f7219abfb1835e0851aac43ce943e902b34b844d84",
    "d7-05": "8c64a1b3dbb75f66f9d1434019b34e41c7e7797330bc378ce255248995d497ff",
    "d7-06": "1102744be995cc6c88216c789ec722938a7647b2f5edd736fd44e5620483c1be",
    "d7-07": "e699abe646ef91fd67d2e799835e684befbc9ac209fcc2ab45b07447d711fe5c",
    "d7-08": "bdf6785f48dfc5fc5b88d93a230a0fcb8d4dc828a505c04982a8ff5a95aa729c",
    "d7-09": "8818959fc5358a65a84d288d165ee4384acde008f77f5890e00f4b80208f4622",
    "d7-10": "9c142814873b266f9c23b30c5c53632b95543fd0c364da49aaa194ca4ff8a971",
    "d7-11": "6b5d90c68e2caed79c01a1d647af285bf8991d148d742424038fdc3cd37cbd94",
    "d7-12": "ef054b2234732f34bfa9690addf38d2ac3e35873e53eadcda6a4b8a06c5e4ddb",
    "d7-13": "f9c3958052f275e2f21fd2fcd19b6d7bd3924749bc4db54d5cf6d6eeb79cbd06",
    "d7-14": "39fcc81112859591c2dc9ca57dcc38674bd2fe567cabd9d1e3b67ea2f722f874",
    "d7-15": "5b5048b49932306271699bc910ed509e5ab6f808b9d2a33dc36bb24cbb29d4eb",
    "d7-16": "e131926f7c5f64f9af62d28957c442ccc2eac58aef5d85fb625aa1905c2146d1",
    "d7-17": "567b79c79ad70cefcaef075527c72df15c91c3a7a6200c4fe837fff5f7b9b813",
    "d7-18": "f165c9da1a3a83a48f68eafffa9bf18c8204f2e832e68032bc5d8c01a95e0b36",
    "d7-19": "19c1d9f99fc89b1c9b8d418dfee2949f7c38101d58ee6c8cc83bb38ebc2fdee9",
    "d7-20": "ea8da0a0efeb1a6318c1a9ea6932a9bef1d418d290c41cdb31824e95d1a599e2",
    "d7-21": "a52f2e250f1b6d60a4bd07bc0cd93cdadfbed000d12e89292ba29459277cf543",
    "d7-22": "abfecb24dc6e41d3f3ef1c28ed2cea65d5eef4c8e2e8345b9f2547313f4331ad",
    "d7-23": "0515f3d20a978b888f869fcee083b09f0fd04bcbcedb5ae2d0ec4ec5137fa404",
    "d7-24": "0ec82947f8acd26d4536fafc876e3bd02c04837e2bf694bfbd736cef7bbcb970",
    "d7-25": "4adbc3d88c4bc005a59785b330e1027ae6fd1b0ac6dfd2188fb90f0871cab5e9",
    "d7-26": "953706bd69971ddc0006313ac601a399e78c0ff55e7e90febf79d9baa697e896",
    "d7-27": "1d4c1346aceb2de65821135c4ef4b2fb331ee64473abe231240e8394349b55f8",
    "d7-28": "a049ae6719d8355c1881190ef1ab10485499235ece904e4e8a5be44de282129b",
    "d7-29": "bee05e25afd003e4ab67033e5498bae95def16dd8d8a789c0e954f2276075bd5",
    "d7-30": "8a89b31c322d46862447d0c7d57b21df781999673b00149fe4c5450a3a6f450f",
    "d7-31": "bd02bfa3d80491db9728802666a4237109ec5cad6954282108f3b551f722eb28",
    "d7-32": "721556328b1c4419f2a27199921e6b1b256ea2f42497f6731b2f62ac8b507e26",
    "d7-33": "a6c95c28aa57dc108f0a891cf5f2fabd9375ca8f35a814e516ae5c0f22d384fb",
    "d7-34": "7a2b909c6d9e6105ad4fac5e9b68e9c8628c8490823e2a7241a62c306cdd001f",
    "d7-35": "1a6d5e59f2e8586bdb2ce144b55d0ef5b1032203b3ce75c2cd4bf2a05cffe164",
    "d7-36": "54493ba2a29e7018d95c4fde4deedb29f44e4392b1910ec1d7a035b036e74002",
    "d7-37": "ee3936432731f7d3169b8d7ae9f0429a5cf14490e811e13aeac6c4656e14bf73",
    "d7-38": "1f6ae01b7c05b406ac1ad6b32c754a9cfda89a1e0b163ac18229e7c9e8d822b5",
    "d7-39": "e16e7d5272eb83114adfa31f7c89577220eefdadf46a17aa1a800b0dce351150",
    "d7-40": "dc86e0ffb473e358800d748024833db0e5f22a1c6e7a5470d1d5c64e5f2b6729",
}

# Appendix C of the Spark brief: the BF16 repository's files at 0cba9899
SHARD_SHA256 = {
    "model-00001-of-00013.safetensors": "bc80e1aa2ea30274ed5fcfbd46e87f50f2b23330195dba4c6855713651ff9d3a",
    "model-00002-of-00013.safetensors": "063f6a78d55a5dbd07901c39185aa550e88b1f64cf9e528cf3eaa419dc951670",
    "model-00003-of-00013.safetensors": "bfc564fe21a1be7084297ea4be4efe836855a21cddb679050710af951910e8ea",
    "model-00004-of-00013.safetensors": "09b7cd45b53e221a47783a275220237cf9a699c611ff00e3c5ff791caa2c7b36",
    "model-00005-of-00013.safetensors": "fb4b5f91e014a67df9afc6fb59579dabfc792bd7d835cdbb169180be44492852",
    "model-00006-of-00013.safetensors": "1a8a94a371602009374a49cc80d5dc6cc9342a70e7a32ed82c53f03a851d9f65",
    "model-00007-of-00013.safetensors": "b89d753dd21fd0f2845b121db9f5c7ebc9860573566410dcdc444a5f8852f35d",
    "model-00008-of-00013.safetensors": "e3911d1ae56a7b4ce088d404c140288d3c84751f794c1877c868243200521a1c",
    "model-00009-of-00013.safetensors": "fd257433381d800979695396fe29c0cad1b679fc2193bb07a74c69f724fbd32b",
    "model-00010-of-00013.safetensors": "ff447a5db79d2575ac38228a994a07455a982a2222a8bade27a08f1a13ecc29e",
    "model-00011-of-00013.safetensors": "3b7565bf594d963394e7968694fb0e233ad1519b97b42d55aabcad087b2b28f3",
    "model-00012-of-00013.safetensors": "17af79639947c0d519d029b5510cec8dd36671ff55223ebf838612d5abed2675",
    "model-00013-of-00013.safetensors": "9fce8f9e0a1ed287515c3b57089bc89b1c70702210088fa19d492df07a4f8404",
    "tokenizer.json": "cc8d3a0ce36466ccc1278bf987df5f71db1719b9ca6b4118264f45cb627bfe0f",
}
BLOB_IDS = {
    "config.json": "2e52a99372acf5fb6f06327c267f354e247e3c1a",
    "generation_config.json": "e605bb4523b1462ea9d9a3810b9e3ecf7ab7b1f6",
    "chat_template.jinja": "4741bf6e4132ba23a5537f9d6e74e9a6d613d7cd",
    "tokenizer_config.json": "72d0e7b6c3a9901c44d90f83b82d50738179276d",
    "processor_config.json": "5465974d23e1eca2c46c2809b26c997946ce0d90",
    "model.safetensors.index.json": "5ec5ffa6041b013db82f0be4b29bf7fef8b1a9d2",
    "LICENSE": "d645695673349e3947e8e5ae42332d0ac3164cd7",
    "NOTICE": "4944d847c03c76f325d600a10ddef11daef85239",
}


# files that no loader reads: a waiver also covers their absence (README.md is not pinned by Appendix C: it differs
# between the two revisions, so there is no blob id to compare, and an absent one is only recorded when waived)
MISSING_WAIVABLE = ("LICENSE", "NOTICE", "README.md")


class Refused(Exception):
    pass


def say(s):
    sys.stdout.write(s + "\n")
    sys.stdout.flush()


# ---------------------------------------------------------------- hashes
def sha_bytes(b):
    return hashlib.sha256(b).hexdigest()


def sha_file(p, chunk=1 << 24):
    h = hashlib.sha256()
    with open(p, "rb") as f:
        while True:
            b = f.read(chunk)
            if not b:
                break
            h.update(b)
    return h.hexdigest()


def blob_id(p, chunk=1 << 24):
    """The git blob id (sha1 of "blob <size>\\0" and the content), without git."""
    h = hashlib.sha1(b"blob %d\0" % Path(p).stat().st_size)
    with open(p, "rb") as f:
        while True:
            b = f.read(chunk)
            if not b:
                break
            h.update(b)
    return h.hexdigest()


def ids_sha(ids):
    return sha_bytes(json.dumps(ids).encode("utf-8"))


def tree_hash_from(file_hashes):
    """5.7: the sha256 of the joined "<relative POSIX path> <sha256>\\n" lines, sorted by the path's UTF-8 bytes."""
    lines = sorted(file_hashes.items(), key=lambda kv: kv[0].encode("utf-8"))
    return sha_bytes("".join(f"{k} {v}\n" for k, v in lines).encode("utf-8"))


# ---------------------------------------------------------------- the prompt checks
def read_jsonl(p):
    out = []
    with open(p, encoding="utf-8") as f:
        for n, line in enumerate(f, 1):
            if not line.strip():
                continue
            try:
                out.append(json.loads(line))
            except ValueError as e:
                raise Refused(f"{p}: line {n} is not JSON ({e.__class__.__name__})")
    return out


def check_prompts(path):
    path = Path(path)
    if not path.is_file():
        raise Refused(f"prompts file not found: {path}")
    got = sha_file(path)
    if got != PROMPTS_SHA256:
        raise Refused(f"prompts file sha256 {got} != {PROMPTS_SHA256}")
    rows = read_jsonl(path)
    if len(rows) != N_ROWS:
        raise Refused(f"prompts file has {len(rows)} rows, expected {N_ROWS}")
    seen = set()
    for r in rows:
        i = r.get("id")
        if i in seen:
            raise Refused(f"duplicate id {i}")
        seen.add(i)
        want = MESSAGES_SHA256.get(i)
        if want is None:
            raise Refused(f"id {i} is not in Appendix B")
        if r.get("messages_sha256") != want:
            raise Refused(f"{i}: messages_sha256 {r.get('messages_sha256')} != Appendix B {want}")
        ids = r.get("prompt_ids")
        if not isinstance(ids, list) or not ids or not all(isinstance(x, int) for x in ids):
            raise Refused(f"{i}: prompt_ids is not a list of ints")
        if r.get("n_prompt_tokens") != len(ids):
            raise Refused(f"{i}: n_prompt_tokens {r.get('n_prompt_tokens')} != {len(ids)} ids")
        if r.get("ids_sha256") != ids_sha(ids):
            raise Refused(f"{i}: ids_sha256 does not match its prompt_ids")
    say(f"PARITY PROMPTS ok rows={len(rows)} sha256={got[:12]} messages_sha256={len(rows)}/{N_ROWS}")
    return rows


# ---------------------------------------------------------------- the model folder checks
def walk_files(root):
    """Every regular file under root, as relative POSIX paths. A symbolic link anywhere is refused (5.7)."""
    root = Path(root)
    out = []
    for dp, dns, fns in os.walk(root, followlinks=False):
        for n in dns + fns:
            p = Path(dp) / n
            if p.is_symlink():
                raise Refused(f"symbolic link in the model folder: {p.relative_to(root).as_posix()}")
        for n in fns:
            p = Path(dp) / n
            if p.is_file():
                out.append(p.relative_to(root).as_posix())
    return sorted(out, key=lambda s: s.encode("utf-8"))


def check_model_folder(model_dir, allow_blob=()):
    """Appendix C, then the tree hash. Each file is hashed once, and the hashes serve both. Returns the record."""
    root = Path(model_dir)
    if not root.is_dir():
        raise Refused(f"model folder not found: {root}")
    files = walk_files(root)
    for name in allow_blob:  # the waivers are known before any file is looked at
        if name not in BLOB_IDS and name not in MISSING_WAIVABLE:
            raise Refused(f"--allow-blob-mismatch {name}: only the small files of Appendix C can be waived")
    hashes, mismatches, waived = {}, [], []
    for name, want in sorted(SHARD_SHA256.items()):
        if name not in files:
            raise Refused(f"Appendix C file missing: {name}")
        t = time.monotonic()
        hashes[name] = sha_file(root / name)
        ok = hashes[name] == want
        say(f"PARITY MODEL sha256 {'OK' if ok else 'MISMATCH'} {name} ({time.monotonic() - t:.0f}s)")
        if not ok:
            raise Refused(f"{name}: sha256 {hashes[name]} != Appendix C {want}")
    for name in sorted(set(BLOB_IDS) | (set(allow_blob) & set(MISSING_WAIVABLE))):
        want = BLOB_IDS.get(name)
        if name not in files:
            if name in allow_blob and name in MISSING_WAIVABLE:
                say(f"PARITY MODEL blob WAIVED {name} missing")
                waived.append({"name": name, "file": name, "want": want, "got": None, "reason": "missing"})
                continue
            raise Refused(f"Appendix C file missing: {name}")
        if want is None:  # README.md, present: nothing is pinned
            say(f"PARITY MODEL blob not pinned {name}")
            continue
        got = blob_id(root / name)
        if got == want:
            say(f"PARITY MODEL blob OK {name}")
        elif name in allow_blob:
            say(f"PARITY MODEL blob WAIVED {name} got={got} want={want}")
            waived.append({"name": name, "file": name, "got": got, "want": want, "reason": "mismatch"})
        else:
            say(f"PARITY MODEL blob MISMATCH {name}")
            mismatches.append({"file": name, "got": got, "want": want})
    if mismatches:
        raise Refused("blob id mismatch: " + ", ".join(m["file"] for m in mismatches))
    for name in files:
        if name not in hashes:
            hashes[name] = sha_file(root / name)
    tree = tree_hash_from(hashes)
    say(f"PARITY MODEL tree_hash={tree} files={len(files)}")
    return {"tree_hash": tree, "n_files": len(files), "shards_sha256_ok": len(SHARD_SHA256),
            "blobs_ok": len(BLOB_IDS) - sum(w["name"] in BLOB_IDS for w in waived), "blobs_waived": waived}


# ---------------------------------------------------------------- engines
class StubEngine:
    """A deterministic fake: the answer's length and tokens follow from the prompt ids; no mlx."""
    name = "stub"

    def __init__(self, load_fail=False, step_s=0.0):
        if load_fail:
            raise RuntimeError("stub load failure")
        self.step_s = step_s
        self.eos = set(EOS_IDS)

    def smoke(self, ids):
        return self.generate(ids[:64], 2)[0]

    def generate(self, ids, max_tokens):
        if self.step_s:
            time.sleep(self.step_s)
        h = hashlib.sha256(json.dumps(ids).encode("utf-8")).digest()
        natural = 20 + (h[0] * 256 + h[1]) % 400  # answer tokens before the stop id
        out = [1000 + ((h[2 + i % 20] * 31 + i * 7) % 5000) for i in range(min(natural, max_tokens))]
        if natural < max_tokens:
            out.append(106)
            finish = "stop"
        else:
            finish = "length"
        return out, " ".join(f"t{x}" for x in out), finish


class MLXEngine:
    """mlx-lm in process, greedy (stream_generate's default sampler is the argmax), the prompt as its token-id list."""
    name = "mlx"

    def __init__(self, model_dir):
        from mlx_lm import load, stream_generate  # imported here: the module itself never loads mlx
        self._stream = stream_generate
        self.model, self.tok = load(str(model_dir))
        self.default_eos = sorted(getattr(self.tok, "eos_token_ids", None) or [])
        self.tok.eos_token_ids = set(EOS_IDS)  # the brief's stop set, whatever the folder's own default is

    def smoke(self, ids):
        return self.generate(ids[:64], 2)[0]

    def generate(self, ids, max_tokens):
        out, text, finish = [], [], None
        for r in self._stream(self.model, self.tok, prompt=list(ids), max_tokens=max_tokens):
            out.append(int(r.token))  # the final response carries the stop id (finish "stop") or the last token ("length")
            text.append(r.text)
            finish = r.finish_reason
        try:
            import mlx.core as mx
            mx.clear_cache()
        except Exception:
            pass
        return out, "".join(text), finish or "length"


def versions():
    out = {}
    for key, dist in (("mlx", "mlx"), ("mlx_lm", "mlx-lm")):
        try:
            out[key] = metadata.version(dist)
        except metadata.PackageNotFoundError:
            out[key] = None
    out["python"] = platform.python_version()
    return out


# ---------------------------------------------------------------- output files
def append_row(path, row):
    """One whole line in a single write, flushed to disk, so that a killed run leaves complete rows only."""
    line = (json.dumps(row, ensure_ascii=False) + "\n").encode("utf-8")
    fd = os.open(path, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o644)
    try:
        os.write(fd, line)
        os.fsync(fd)
    finally:
        os.close(fd)


def write_json(path, obj):
    path = Path(path)
    tmp = path.with_name("." + path.name + ".tmp")
    tmp.write_text(json.dumps(obj, indent=1, sort_keys=True) + "\n", encoding="utf-8")
    os.replace(tmp, path)


def load_existing(path, prompts_by_id, what):
    """Rows already written: refused when one does not belong to these prompts (another run's file)."""
    p = Path(path)
    if not p.exists():
        return {}
    rows = {}
    for r in read_jsonl(p):
        i = r.get("id")
        if i not in prompts_by_id or r.get("engine") != ENGINE or r.get("ids_sha256") != prompts_by_id[i]["ids_sha256"]:
            raise Refused(f"{p.name}: row {i!r} does not belong to these prompts and engine ({what})")
        rows[i] = r
    return rows


def first_divergence(a, b):
    i = next((i for i, (x, y) in enumerate(zip(a, b)) if x != y), None)
    return i if i is not None or len(a) == len(b) else min(len(a), len(b))


def public_row(row):
    return {k: v for k, v in row.items() if k not in ("output_ids", "text")}


# ---------------------------------------------------------------- the run
def run(a):
    t_start = time.monotonic()
    out = Path(a.out)
    rows = check_prompts(a.prompts)
    by_id = {r["id"]: r for r in rows}

    model_rec = None
    answers_p, repeat_p = out / "parity_answers.jsonl", out / "self_repeat.jsonl"
    answers = load_existing(answers_p, by_id, "answers")
    repeats = load_existing(repeat_p, by_id, "self-repeat")
    todo = [r for r in rows if r["id"] not in answers]
    todo_rep = [r for r in rows[:REPEAT_N] if r["id"] not in repeats]
    nothing = not todo and not todo_rep

    if a.model and (a.check_only or not nothing):
        model_rec = check_model_folder(a.model, tuple(a.allow_blob_mismatch or ()))
    elif a.model is None and not a.stub:
        raise Refused("--model is required (unless --stub)")
    if a.check_only:
        say("PARITY CHECK-ONLY ok (nothing loaded)")
        return EXIT_DONE
    if nothing:
        say(f"PARITY nothing to do: {len(answers)} answers and {len(repeats)} self-repeats exist")
        return EXIT_DONE

    out.mkdir(parents=True, exist_ok=True)
    # the load check (D11): the load itself and one short generation; a failure stops the job, with no fallback
    t_load = time.monotonic()
    lc = {"model": "stub" if a.stub else str(a.model), "mode": "text", "engine": "stub" if a.stub else "mlx_lm",
          "versions": versions(), "tree_hash": (model_rec or {}).get("tree_hash")}
    try:
        eng = StubEngine(load_fail=a.stub_load_fail, step_s=a.stub_step_s) if a.stub else MLXEngine(a.model)
        smoke = eng.smoke(rows[0]["prompt_ids"])
        if not smoke:
            raise RuntimeError("the smoke generation returned no token")
        lc.update(ok=True, load_s=round(time.monotonic() - t_load, 1), smoke_tokens=len(smoke),
                  default_eos_ids=getattr(eng, "default_eos", None), eos_ids_used=sorted(EOS_IDS))
    except Exception as e:  # noqa: BLE001 - any load failure is reported and stops the job
        lc.update(ok=False, error_type=type(e).__name__, error=str(e)[:600])
        append_row(out / "load_check.jsonl", lc)
        say(f"PARITY LOAD CHECK FAILED {type(e).__name__}: stopping, no fallback (see load_check.jsonl)")
        return EXIT_LOAD
    append_row(out / "load_check.jsonl", lc)
    say(f"PARITY LOAD CHECK ok load_s={lc['load_s']} default_eos={lc['default_eos_ids']}")

    limit_s = a.hard_stop_h * 3600
    hard = lambda: (time.monotonic() - t_start) >= limit_s  # noqa: E731

    def stop_partial(phase):
        write_json(out / "parity.partial.json", {
            "phase": phase, "n_answers": len(answers), "n_self_repeat": len(repeats), "of": N_ROWS,
            "hard_stop_h": a.hard_stop_h, "hours": round((time.monotonic() - t_start) / 3600, 4),
            "tree_hash": (model_rec or {}).get("tree_hash"), "versions": versions()})
        say(f"PARITY HARD STOP phase={phase} answers={len(answers)}/{N_ROWS} at a prompt boundary")
        return EXIT_HARD_STOP

    for k, r in enumerate(rows, 1):
        if r["id"] in answers:
            continue
        if hard():
            return stop_partial("answers")
        t = time.perf_counter()
        ids, text, finish = eng.generate(r["prompt_ids"], MAX_TOKENS)
        wall = round(time.perf_counter() - t, 2)
        row = {"id": r["id"], "engine": ENGINE, "ids_sha256": r["ids_sha256"], "n_prompt_tokens": r["n_prompt_tokens"],
               "output_ids": ids, "n_output_tokens": len(ids), "finish": finish, "wall_s": wall, "text": text}
        append_row(answers_p, row)
        answers[r["id"]] = row
        say(f"PARITY ITEM {k}/{N_ROWS} " + json.dumps(public_row(row)))

    for r in rows[:REPEAT_N]:
        if r["id"] in repeats:
            continue
        if hard():
            return stop_partial("self_repeat")
        t = time.perf_counter()
        ids, _, _ = eng.generate(r["prompt_ids"], REPEAT_TOKENS)
        wall = round(time.perf_counter() - t, 2)
        div = first_divergence(answers[r["id"]]["output_ids"][:REPEAT_TOKENS], ids)
        row = {"id": r["id"], "engine": ENGINE, "ids_sha256": r["ids_sha256"], "same_first_256": div is None,
               "first_divergence": div, "wall_s": wall}
        append_row(repeat_p, row)
        repeats[r["id"]] = row
        say("PARITY SELF-REPEAT " + json.dumps(row))

    done = {"engine": ENGINE, "n_answers": len(answers), "n_truncated": sum(x["finish"] == "length" for x in answers.values()),
            "n_output_tokens": sum(x["n_output_tokens"] for x in answers.values()),
            "n_self_repeat": len(repeats), "n_self_repeat_same": sum(bool(x["same_first_256"]) for x in repeats.values()),
            "versions": versions(), "tree_hash": (model_rec or {}).get("tree_hash"), "model_check": model_rec,
            "stub": bool(a.stub), "prompts_sha256": PROMPTS_SHA256, "eos_ids": sorted(EOS_IDS), "max_tokens": MAX_TOKENS,
            "script_sha256": sha_file(Path(__file__).resolve()),
            "hours": round((time.monotonic() - t_start) / 3600, 4), "load_s": lc["load_s"]}
    write_json(out / "parity.done", done)
    stale = out / "parity.partial.json"
    if stale.exists():
        stale.unlink()  # this runner's own marker of an earlier hard stop
    say(f"PARITY DONE answers={done['n_answers']} truncated={done['n_truncated']} self_repeat_same="
        f"{done['n_self_repeat_same']}/{done['n_self_repeat']} hours={done['hours']}")
    return EXIT_DONE


def parse(argv):
    ap = argparse.ArgumentParser(description="M9-0: MLX BF16 side of the parity run")
    ap.add_argument("--prompts", required=True, help="the Spark's parity_prompts.jsonl (sha256 23167f38...)")
    ap.add_argument("--model", help="the BF16 folder (the published export); checked against Appendix C before any load")
    ap.add_argument("--out", required=True, help="output folder (resumable)")
    ap.add_argument("--hard-stop-h", type=float, default=2.5,
                    help="no new prompt starts after this many hours of this process (exit 5)")
    ap.add_argument("--check-only", action="store_true", help="prompt and model checks only; load nothing")
    ap.add_argument("--stub", action="store_true", help="a deterministic fake instead of the model (tests); no mlx import")
    ap.add_argument("--stub-load-fail", action="store_true", help="--stub: the load check fails")
    ap.add_argument("--stub-step-s", type=float, default=0.0, help="--stub: seconds per prompt")
    ap.add_argument("--allow-blob-mismatch", action="append", metavar="NAME",
                    help="accept a git blob id mismatch of this small file, or the absence of LICENSE, NOTICE or README.md "
                         "(recorded); the shards can never be waived")
    return ap.parse_args(argv)


def main(argv=None):
    a = parse(sys.argv[1:] if argv is None else argv)
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(EXIT_SIGTERM))
    try:
        return run(a)
    except Refused as e:
        say(f"PARITY REFUSED: {e}")
        return EXIT_REFUSED


if __name__ == "__main__":
    sys.exit(main())
