#!/usr/bin/env python
"""M8 (KAF-5) H-29: pre-render preference pairs exactly as RE serves the prompt, for mlx-lm-lora (branch kaf5-keys).

    work/m8/venv/bin/python scripts/m8_pref_render.py --pairs PAIRS.jsonl --tokenizer DIR --out OUT.jsonl \
        --max-seq-length 8192

Input, one JSONL row per pair: {"id", "messages": [system, user, assistant], "rejected": "<text>"}, where the assistant
message is the chosen answer. Without "rejected" this is the row scripts/m8_train.py trains on.

Rendering: each side is built by scripts/m8_train.py's own row builder (build_example with template_traits, which call
render_prompt), on the same messages with the chosen or the rejected answer in the assistant turn. So the text is
    apply_chat_template(messages[:-1], tokenize=False, add_generation_prompt=True, enable_thinking=False)
        + answer (trimmed when the template trims) + the template's closure ("<turn|>\\n" for Gemma 4),
the prompt ends with the empty thought channel, and the ids and the prompt length (the mask boundary) are the ones
m8_train trains on for the same messages. m8_train.py is imported, never changed; its sha256 goes into the meta file.

Output rows (format kaf5_prerendered_v1, read by mlx_lm_lora.trainer.datasets in dpo, orpo and sft mode):
    {"format", "id", "prompt_text", "chosen_text", "rejected_text", "prompt_length", "chosen_ids", "rejected_ids",
     "chosen_answer_tokens", "rejected_answer_tokens"}
The trainer re-encodes the texts with its own tokenizer and refuses a row whose ids differ. Put the file in the data
folder as train.jsonl (valid.jsonl for a validation split). OUT.meta.json records the hashes of the inputs.

Refused, with every offending id listed and nothing written: a malformed row, a duplicate id, a row marked kept false
or d1.keep false (as m8_train refuses them), an empty answer, a prompt that differs between the two sides or does not
end with the empty thought channel, a sequence
longer than --max-seq-length (never truncated), and any "<|think|>" in a text or its token in the ids.
An existing OUT is never overwritten.
"""
import argparse
import hashlib
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
import m8_train  # noqa: E402  (render_prompt, template_traits, build_example: imported, never changed)

FORMAT = "kaf5_prerendered_v1"
THINK = "<|think|>"
EMPTY_THOUGHT = "<|channel>thought\n<channel|>"   # what RE's served prompt ends with (Gemma 4, thinking off)


class Refused(Exception):
    pass


def sha256_file(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for b in iter(lambda: f.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def shown(path):
    """A path for the meta file: relative to the repository, or with ~ for the home folder (no home paths written)."""
    p = Path(path).resolve()
    try:
        return str(p.relative_to(ROOT))
    except ValueError:
        home = Path.home().resolve()
        return "~/" + str(p.relative_to(home)) if p.is_relative_to(home) else str(p)


def load_tokenizer(path):
    from transformers import AutoTokenizer      # the class m8_train loads its tokenizer with
    return AutoTokenizer.from_pretrained(str(path), local_files_only=True)


def think_id(tok):
    i = tok.convert_tokens_to_ids(THINK)
    return None if i is None or i == tok.unk_token_id else i


def render_pairs(tok, rows, max_seq_length):
    """-> output rows; raises Refused listing every bad row."""
    traits = m8_train.template_traits(tok)
    tid = think_id(tok)
    bad, out, seen = [], [], set()
    for n, r in enumerate(rows):
        rid = r.get("id")
        msgs = r.get("messages")
        if rid is None or not isinstance(msgs, list):
            bad.append(f"line {n + 1}: needs id and messages")
            continue
        if rid in seen:
            bad.append(f"{rid}: duplicate id")
            continue
        seen.add(rid)
        if r.get("kept") is False or (r.get("d1") or {}).get("keep") is False:
            bad.append(f"{rid}: marked kept false or d1.keep false")
            continue
        if [m.get("role") for m in msgs] != ["system", "user", "assistant"]:
            bad.append(f"{rid}: messages must be system, user, assistant (the assistant turn is the chosen answer)")
            continue
        rejected = r.get("rejected")
        if not isinstance(rejected, str):
            bad.append(f"{rid}: needs a rejected answer (a string)")
            continue
        try:
            c = m8_train.build_example(tok, {"id": rid, "messages": msgs}, traits)
            rj = m8_train.build_example(tok, {"id": rid, "messages": msgs[:-1] + [{"role": "assistant",
                                                                                    "content": rejected}]}, traits)
        except m8_train.RowsRefused as e:
            bad.append(f"{rid}: {e}")
            continue
        if c["prompt"] != rj["prompt"] or c["offset"] != rj["offset"] or c["ids"][:c["offset"]] != rj["ids"][:rj["offset"]]:
            bad.append(f"{rid}: the chosen and the rejected side do not share the prompt")
            continue
        if not c["prompt"].endswith(EMPTY_THOUGHT):
            bad.append(f"{rid}: the rendered prompt does not end with the empty thought channel {EMPTY_THOUGHT!r}")
            continue
        if c["ids"] == rj["ids"]:
            bad.append(f"{rid}: the chosen and the rejected answer are the same")
            continue
        if any(THINK in t for t in (c["text"], rj["text"])) or (tid is not None and (tid in c["ids"] or tid in rj["ids"])):
            bad.append(f"{rid}: {THINK} in the rendered text or ids")
            continue
        over = [f"{side} {len(e['ids'])}" for side, e in (("chosen", c), ("rejected", rj)) if len(e["ids"]) > max_seq_length]
        if over:
            bad.append(f"{rid}: longer than max_seq_length {max_seq_length} ({', '.join(over)})")
            continue
        p = c["offset"]
        out.append({"format": FORMAT, "id": rid, "prompt_text": c["prompt"], "chosen_text": c["text"],
                    "rejected_text": rj["text"], "prompt_length": p, "chosen_ids": c["ids"], "rejected_ids": rj["ids"],
                    "chosen_answer_tokens": len(c["ids"]) - p, "rejected_answer_tokens": len(rj["ids"]) - p})
    if bad:
        raise Refused(f"{len(bad)} rows refused, nothing written:\n  " + "\n  ".join(bad))
    if not out:
        raise Refused("no rows")
    return out


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--pairs", required=True, type=Path)
    ap.add_argument("--tokenizer", required=True, type=Path, help="the model folder (tokenizer files only are read)")
    ap.add_argument("--out", required=True, type=Path)
    ap.add_argument("--max-seq-length", required=True, type=int)
    a = ap.parse_args(argv)
    meta_path = a.out.with_name(a.out.name + ".meta.json")
    for p in (a.out, meta_path):
        if p.exists():
            print(f"REFUSED: {p} exists; not overwritten", file=sys.stderr)
            return 2
    rows = [json.loads(l) for l in open(a.pairs, encoding="utf-8") if l.strip()]
    tok = load_tokenizer(a.tokenizer)
    try:
        out = render_pairs(tok, rows, a.max_seq_length)
    except Refused as e:
        print(f"REFUSED: {e}", file=sys.stderr)
        return 2
    a.out.parent.mkdir(parents=True, exist_ok=True)
    tmp = a.out.with_name(a.out.name + ".tmp")
    with open(tmp, "w", encoding="utf-8") as f:
        for r in out:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")
    tmp.replace(a.out)
    lens = sorted(len(r[k]) for r in out for k in ("chosen_ids", "rejected_ids"))
    meta = {"format": FORMAT, "rows": len(out), "pairs": shown(a.pairs), "pairs_sha256": sha256_file(a.pairs),
            "out_sha256": sha256_file(a.out), "tokenizer": shown(a.tokenizer),
            "tokenizer_files_sha256": {f: sha256_file(a.tokenizer / f) for f in
                                       ("tokenizer.json", "tokenizer_config.json", "chat_template.jinja")
                                       if (a.tokenizer / f).exists()},
            "m8_train_sha256": sha256_file(ROOT / "scripts" / "m8_train.py"), "max_seq_length": a.max_seq_length,
            "tokens": {"min": lens[0], "median": lens[len(lens) // 2], "max": lens[-1]}}
    meta_path.write_text(json.dumps(meta, indent=1) + "\n", encoding="utf-8")
    print(f"rendered {len(out)} pairs to {a.out}: sequence tokens min {lens[0]} median {lens[len(lens) // 2]} "
          f"max {lens[-1]}; prompt ends with the empty thought channel; no {THINK}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
