#!/usr/bin/env python
"""M8 (KAF-5) local batched generator: the search terms and the answers of RE, on our own model files, in batches.
Run with work/m8/venv/bin/python (mlx-lm 0.32.2) under scripts/run_guarded.py; no server, no oMLX.

  m8_gen.py terms  --model DIR [--adapter DIR] --input QUESTIONS.jsonl --out TERMS.jsonl  [--batch 8]
  m8_gen.py answer --model DIR [--adapter DIR] --input ROWS.jsonl      --out ANSWERS.jsonl [--batch 8]

terms:  QUESTIONS.jsonl is {id, question}. The prompt is the one RE sends for its search-terms call,
        prompts.expand_messages(question), rendered like the served request (scripts/m8_train.render_prompt: the
        template with add_generation_prompt and enable_thinking=False). The reply is parsed the way RE's generator does
        (a <think>...</think> block removed, whitespace stripped). Output {id, terms, raw, ...} is what
        scripts/m8_build_rows.py --terms-file reads. RE's settings (kafka_sre_rag/frozen.json "expansion"): max_tokens
        300, temperature 0 (greedy), thinking off.
answer: ROWS.jsonl is what m8_build_rows.py --prompts-only writes: {"messages": [system, user]}, the ids in the
        sibling <stem>.ids.jsonl (or an "id" in each row). RE's settings ("answer"): max_tokens 2048, temperature 0
        (greedy), thinking off. Output {id, answer, prompt_tokens, gen_tokens, secs}.

Greedy where RE is greedy (both calls are). --temp > 0 samples (not RE's setting); --seed (recorded) seeds each batch
from the seed and the batch's ids, so a resumed run does not depend on how the batches fell. secs of an item is its
batch's wall time divided by the batch size (the batch runs as one). gen_tokens counts the generated tokens without the
stop token; truncated is true when the limit was reached.

Rows are sorted by prompt length (longest first) so a batch has little padding; the output is keyed by id, in the order
finished. Resumable: ids already in --out are skipped; a partial last line is ignored. One line per batch and per item
is printed. At the end <out>.done holds the totals. The model folder's chat template must render the first 3 prompts
exactly as the base tokenizer does (--base-tokenizer), or the run is refused.
"""
import argparse
import hashlib
import json
import os
import re
import sys
import time
import zlib
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
for p in (str(ROOT), str(ROOT / "scripts")):
    if p not in sys.path:
        sys.path.insert(0, p)
BASE_SNAPSHOTS = Path(os.path.expanduser("~/.cache/huggingface/hub/models--google--gemma-4-31B-it/snapshots"))
BASE_SNAPSHOT_PREFIX = "842da37"      # the frozen base snapshot (B124a F18); not "the last one in the folder"
STOP_TOKEN = "<turn|>"
_THINK = re.compile(r"<think>.*?</think>", re.S)   # kafka_sre_rag/generators.py line 12 (httpx is not in the m8 venv)
STUB = {"role": "assistant", "content": ""}


class GenRefused(RuntimeError):
    pass


def strip_think(text):
    """kafka_sre_rag.generators.strip_think, the reply parsing of RE's generator when thinking is off."""
    return _THINK.sub("", text).strip()


def re_settings():
    """The token limits and temperatures RE uses, from kafka_sre_rag/frozen.json (stdlib only)."""
    cfg = json.loads((ROOT / "kafka_sre_rag" / "frozen.json").read_text(encoding="utf-8"))
    return {"terms": {"max_tokens": cfg["expansion"]["max_tokens"], "temperature": cfg["expansion"]["temperature"]},
            "answer": {"max_tokens": cfg["answer"]["max_tokens"], "temperature": cfg["answer"]["temperature"]}}


def portable(path):
    """A path for a marker, a settings file or a row: relative to the repository when it lies inside it, else the folder name
    only (B124a F10: no home path is written)."""
    if path is None:
        return None
    ap = Path(os.path.abspath(os.path.expanduser(str(path))))
    try:
        return str(ap.relative_to(ROOT))
    except ValueError:
        return ap.name


def question_of(r):
    """What RE is asked for an item: the question, plus the pasted evidence when the item has one (B124a F11)."""
    if r.get("evidence"):
        import eval2
        return eval2.full_question(r)
    return r["question"]


def default_base_tokenizer(snapshots=None):
    """The frozen base snapshot (842da37...) of the local google/gemma-4-31B-it download; None when it is not there."""
    root = Path(snapshots) if snapshots is not None else BASE_SNAPSHOTS
    hits = sorted(root.glob(BASE_SNAPSHOT_PREFIX + "*")) if root.exists() else []
    return hits[0] if hits else None


def check_stop_token(tok):
    """B124a F18: the generation must stop on the end-of-turn token, so it has to be in the tokenizer's eos ids."""
    tid = tok.convert_tokens_to_ids(STOP_TOKEN)
    eos = set(getattr(tok, "eos_token_ids", None) or [])
    if tid is None or tid not in eos:
        raise GenRefused(f"{STOP_TOKEN} (id {tid}) is not in the model's eos ids {sorted(eos)}: generation would not stop at "
                         f"the end of the turn")


def run_settings(mode, model, adapter, max_tokens, temp, seed, input_path):
    return {"mode": mode, "model": portable(model), "adapter": portable(adapter), "max_tokens": max_tokens, "temp": temp,
            "seed": seed, "input_sha256": hashlib.sha256(Path(input_path).read_bytes()).hexdigest()}


def check_settings(out, settings, adopt=False):
    """B124a F10. The first start writes <out>.settings.json. A resume must have the same settings (the differing field is
    named). An output with rows and no settings file is refused unless adopt is true (then the current settings are written)."""
    sp = Path(str(out) + ".settings.json")
    if sp.exists():
        old = json.loads(sp.read_text(encoding="utf-8"))
        diff = [k for k in sorted(set(old) | set(settings)) if old.get(k) != settings.get(k)]
        if diff:
            raise GenRefused("a resume with other settings is refused; differs: " +
                             ", ".join(f"{k} (file {old.get(k)!r}, now {settings.get(k)!r})" for k in diff))
        return
    o = Path(out)
    if o.exists() and o.stat().st_size and not adopt:
        raise GenRefused(f"{out} has rows but no {sp.name}: its settings are unknown; use --adopt-settings to adopt the "
                         f"current ones, or write to a new --out")
    sp.write_text(json.dumps(settings, indent=1, sort_keys=True) + "\n", encoding="utf-8")


def render(tok, messages):
    """RE's served prompt for [system, user] messages (m8_train.render_prompt drops the last message, so a stub
    assistant message is appended)."""
    import m8_train
    return m8_train.render_prompt(tok, list(messages) + [STUB])


def read_jsonl(path):
    """The rows of a JSONL file; an unparsable last line without a newline (a stop in mid-write) is ignored."""
    text = Path(path).read_text(encoding="utf-8")
    lines = text.split("\n")
    out = []
    for i, line in enumerate(lines):
        if not line.strip():
            continue
        try:
            out.append(json.loads(line))
        except json.JSONDecodeError:
            if i == len(lines) - 1:
                break
            raise GenRefused(f"{path}: line {i + 1} is not JSON")
    return out


def repair_tail(path):
    """Cut a partial last line off the output, so the next row starts on its own line."""
    p = Path(path)
    if p.exists():
        b = p.read_bytes()
        if b and not b.endswith(b"\n"):
            p.write_bytes(b[:b.rfind(b"\n") + 1])


def load_items(mode, path):
    """[(id, messages)] from the input file."""
    items = []
    if mode == "terms":
        from kafka_sre_rag import prompts
        for r in read_jsonl(path):
            items.append((str(r["id"]), prompts.expand_messages(question_of(r))))
    else:
        rows = read_jsonl(path)
        side = Path(path).with_suffix(".ids.jsonl")
        ids = [r["id"] for r in read_jsonl(side)] if side.exists() and not all("id" in r for r in rows) else None
        if ids is not None and len(ids) != len(rows):
            raise GenRefused(f"{side} has {len(ids)} ids for {len(rows)} rows")
        for i, r in enumerate(rows):
            rid = r["id"] if "id" in r else (ids[i] if ids is not None else None)
            if rid is None:
                raise GenRefused(f"row {i + 1} has no id and there is no {side.name}")
            msgs = r["messages"]
            if [m.get("role") for m in msgs] != ["system", "user"]:
                raise GenRefused(f"row {rid!r}: messages must be [system, user]")
            items.append((str(rid), [dict(m) for m in msgs]))
    seen = set()
    for rid, _ in items:
        if rid in seen:
            raise GenRefused(f"duplicate id {rid!r} in {path}")
        seen.add(rid)
    return items


def check_template(model_tok, base_tok, items, n=3):
    """Refuse a model folder whose template renders the first n prompts differently from the base's."""
    for rid, msgs in items[:n]:
        a, b = render(model_tok, msgs), render(base_tok, msgs)
        if a != b:
            raise GenRefused(f"the model folder's chat template renders row {rid!r} differently from the base "
                             f"tokenizer's (first difference at character {next((i for i, (x, y) in enumerate(zip(a, b)) if x != y), min(len(a), len(b)))})")


def done_ids(out):
    return {r["id"] for r in read_jsonl(out)} if Path(out).exists() else set()


def append(out, row):
    with open(out, "a", encoding="utf-8") as f:
        f.write(json.dumps(row, ensure_ascii=False) + "\n")
        f.flush()
        os.fsync(f.fileno())


def run_batch(model, tokenizer, token_lists, max_tokens, temp=0.0, seed=0):
    """One batch_generate call. Returns (texts, token_ids, stats). Greedy unless temp > 0."""
    import mlx.core as mx
    from mlx_lm.generate import batch_generate
    kw = {}
    if temp > 0:
        from mlx_lm.sample_utils import make_sampler
        mx.random.seed(seed)
        kw["sampler"] = make_sampler(temp=temp)
    n = len(token_lists)
    r = batch_generate(model, tokenizer, token_lists, max_tokens=max_tokens, return_token_ids=True,
                       completion_batch_size=n, prefill_batch_size=n, **kw)
    return r.texts, r.token_ids, r.stats


def batch_seed(seed, ids):
    return (seed * 1000003 + zlib.crc32("\x00".join(ids).encode())) % (2 ** 31)


def parse_args(argv):
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("mode", choices=("terms", "answer"))
    ap.add_argument("--model", required=True, help="model folder (BF16 or quantized)")
    ap.add_argument("--adapter", help="adapter folder (optional)")
    ap.add_argument("--base-tokenizer", help="the base model's folder or snapshot, for the template check "
                                              "(default: the local google/gemma-4-31B-it snapshot 842da37)")
    ap.add_argument("--input", required=True)
    ap.add_argument("--out", required=True, help="output JSONL; resumed when it exists")
    ap.add_argument("--batch", type=int, default=8)
    ap.add_argument("--max-tokens", type=int, help="override RE's limit (the default is RE's)")
    ap.add_argument("--temp", type=float, default=0.0, help="0 = greedy, as RE; more samples (not RE's setting)")
    ap.add_argument("--seed", type=int, default=0, help="recorded; used when --temp > 0")
    ap.add_argument("--adopt-settings", action="store_true",
                    help="resume an output file that has rows but no .settings.json: write the current settings as its own")
    ap.add_argument("--limit", type=int, help="the first N rows of the input only")
    ap.add_argument("--device", choices=("cpu", "gpu"), help="mlx default device (tests use cpu)")
    a = ap.parse_args(argv)
    # a command builder may pass a `~/...` path (no shell expands it in an argv list): expand where it is consumed
    for k in ("model", "adapter", "base_tokenizer", "input", "out"):
        if getattr(a, k, None):
            setattr(a, k, os.path.expanduser(getattr(a, k)))
    return a


def main(argv=None):
    a = parse_args(argv)
    if a.batch < 1:
        print("error: --batch must be at least 1", file=sys.stderr)
        return 2
    cfg = re_settings()[a.mode]
    max_tokens = a.max_tokens or cfg["max_tokens"]
    if a.temp == 0 and cfg["temperature"] != 0:
        print("error: RE samples here and this script does not know how", file=sys.stderr)
        return 2
    out = Path(a.out)
    marker = Path(str(out) + ".done")
    try:
        items = load_items(a.mode, a.input)
        if a.limit:
            items = items[:a.limit]
        if not items:
            raise GenRefused("no rows")
        base_dir = a.base_tokenizer or default_base_tokenizer()
        if base_dir is None:
            raise GenRefused(f"the base snapshot {BASE_SNAPSHOT_PREFIX}... of google/gemma-4-31B-it is not in the local cache: "
                             f"pass --base-tokenizer")
        from transformers import AutoTokenizer
        check_template(AutoTokenizer.from_pretrained(a.model), AutoTokenizer.from_pretrained(str(base_dir)), items)
        check_settings(out, run_settings(a.mode, a.model, a.adapter, max_tokens, a.temp, a.seed, a.input), a.adopt_settings)
    except (GenRefused, KeyError) as e:
        print(f"refused: {e}", file=sys.stderr)
        return 3
    repair_tail(out)
    done = done_ids(out)
    todo = [(rid, m) for rid, m in items if rid not in done]
    print(f"gen {a.mode}: {len(items)} rows, {len(done)} done, {len(todo)} to do, batch {a.batch}, max_tokens {max_tokens}, "
          f"temp {a.temp}, seed {a.seed}", flush=True)
    if not todo:
        print(f"nothing to do ({out})", flush=True)
        return 0
    import mlx.core as mx
    if a.device:
        mx.set_default_device(mx.cpu if a.device == "cpu" else mx.gpu)
    from mlx_lm import load
    t_load = time.time()
    model, tok = load(a.model, adapter_path=a.adapter)
    mx.eval(model.parameters())
    try:
        check_stop_token(tok)
    except GenRefused as e:
        print(f"refused: {e}", file=sys.stderr)
        return 3
    print(f"gen loaded in {time.time() - t_load:.1f}s", flush=True)
    enc = {rid: tok.encode(render(tok, m), add_special_tokens=False) for rid, m in todo}
    todo.sort(key=lambda x: (-len(enc[x[0]]), x[0]))
    mx.reset_peak_memory()
    t0 = time.time()
    peak = 0.0
    for b0 in range(0, len(todo), a.batch):
        chunk = todo[b0:b0 + a.batch]
        ids = [rid for rid, _ in chunk]
        t1 = time.time()
        texts, tids, st = run_batch(model, tok, [enc[i] for i in ids], max_tokens, a.temp, batch_seed(a.seed, ids))
        secs = time.time() - t1
        peak = max(peak, st.peak_memory)
        print(f"batch {b0 // a.batch + 1}/{-(-len(todo) // a.batch)}: ids {','.join(ids)} secs {secs:.1f} "
              f"prompt_tokens {sum(len(enc[i]) for i in ids)} gen_tokens {sum(len(t) for t in tids)}", flush=True)
        for rid, text, gt in zip(ids, texts, tids):
            clean = strip_think(text)
            row = {"id": rid, "prompt_tokens": len(enc[rid]), "gen_tokens": len(gt), "secs": round(secs / len(ids), 3),
                   "truncated": len(gt) >= max_tokens, "empty": not clean, "model": portable(a.model)}
            if a.mode == "terms":
                row = {"id": rid, "terms": clean, "raw": text, **{k: v for k, v in row.items() if k != "id"}}
            else:
                row = {"id": rid, "answer": clean, **{k: v for k, v in row.items() if k != "id"}}
            append(out, row)
            print(f"item {rid}: prompt_tokens {row['prompt_tokens']} gen_tokens {row['gen_tokens']} secs {row['secs']} "
                  f"truncated {row['truncated']} empty {row['empty']}", flush=True)
    rows = read_jsonl(out)
    wanted = {rid for rid, _ in items}
    got = {r["id"] for r in rows}
    totals = {"mode": a.mode, "items": len(got & wanted), "wall_s": round(time.time() - t0, 1),
              "prompt_tokens": sum(r["prompt_tokens"] for r in rows), "gen_tokens": sum(r["gen_tokens"] for r in rows),
              "peak_mem_gb": round(max(peak, mx.get_peak_memory() / 1e9), 2), "batch": a.batch, "max_tokens": max_tokens,
              "temp": a.temp, "seed": a.seed, "model": portable(a.model), "adapter": portable(a.adapter),
              "input_sha256": hashlib.sha256(Path(a.input).read_bytes()).hexdigest(),
              "empty": sum(1 for r in rows if r.get("empty")), "truncated": sum(1 for r in rows if r.get("truncated"))}
    if wanted <= got:
        marker.write_text(json.dumps(totals) + "\n", encoding="utf-8")
        print("gen done " + json.dumps(totals), flush=True)
    else:
        print("gen incomplete " + json.dumps(totals), flush=True)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
