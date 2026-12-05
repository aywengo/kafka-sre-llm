#!/usr/bin/env python
"""M8 (KAF-5) supervised training wrapper: renders the rows exactly as RE serves them, trains with mlx_lm's own
pieces, and is checkpoint-safe. Run with work/m8/venv/bin/python (mlx-lm 0.32.2); no server, no oMLX.

    work/m8/venv/bin/python scripts/m8_train.py --config <run.yaml> [--device cpu] [--rows-only]

Rows (JSONL, from scripts/m8_build_rows.py): {"id", "messages": [system, user, assistant]}.

RENDERING. RE's request goes to the oMLX server, which renders the messages with the model folder's chat template:
  tokenizer.apply_chat_template(messages, tokenize=False, add_generation_prompt=True, **chat_template_kwargs)
with chat_template_kwargs = {"enable_thinking": false} (RE's --extra-body); see oMLX engine/batched.py,
_apply_chat_template. This script makes the same call on messages[:-1] (render_prompt below). For Gemma 4 that string
ends with the empty thought channel "<|channel>thought\\n<channel|>". The trained text is
  prompt + answer + closure,
closure being what the template itself writes after an assistant message (found with a sentinel answer, so nothing is
hard-coded), and the answer trimmed exactly when the template trims it. The loss covers the answer and the closure
only. mlx_lm's ChatDataset is not used: it renders the full row (no empty channel) and takes its mask offset from
a generation-prompt render that does have it, which masks the first answer tokens and trains the wrong prefix.

LOSS MASK. mlx_lm's default_loss trains the target at steps offset..length (inclusive). With length = number of tokens
that includes one position past the row (a pad token in a padded batch). Here length-1 is passed, so exactly
L - P tokens are trained: the first trained target is the first answer token, the last is the last closure token.

CHECKPOINTS (<run_dir>/ckpt/step_<n>/): weights.safetensors (the trainable weights: the adapter, or the trained
layers for full), optimizer.safetensors, meta.json (written last; has the sha256 of the other files,
step, rows consumed, seed, config hash, data hash, totals; mlx cannot set its RNG key, so each step starts with
mx.random.seed(seed*1000003+step) and the seed is all the RNG state there is). Written into ckpt/.tmp_* and renamed. Last 2 are kept.
A start finds the newest valid one and continues: the data order is one permutation fixed by `seed`, so the position
(rows consumed) is all the data state there is.

SIGTERM (B122, F3): the run stops at the next safe point, which is the end of the current microbatch (the weights change only at
optimizer.update, so a partial optimiser step is dropped). If the last completed step is not saved yet it is saved, and the process
exits with code 143, without train.done. Under scripts/run_guarded.py the SIGKILL follows 30 s after the SIGTERM, and one microbatch
can take longer, so every M8 config sets save_every_steps: 1 and m8_train refuses a config with another value unless
--allow-sparse-saves is given.

STOP_AFTER_STEPS (B122, F2, P-41): `stop_after_steps: N` (N < steps, outside the config hash) runs with the full `steps` and the full
learning-rate schedule, saves checkpoint step_N, writes the adapter to adapter_step_N/ and stop_after.done, and exits 0 without
train.done. The same config without `stop_after_steps` resumes from step_N to `steps` and gives the weights, optimiser state, data
order and RNG state of an uninterrupted run.

Every value that decides the run is required in the config (no trainer default); the resolved config is printed at the start and
written to train.done.

OUTPUT: <run_dir>/adapter/{adapters.safetensors, adapter_config.json} (mlx_lm layout; mlx_lm.tuner.utils.load_adapters
and the mlx-lm-lora resume_adapter_file route read it), and <run_dir>/train.done (JSON).
"""
import argparse
import hashlib
import json
import os
import random
import re
import shutil
import signal
import sys
import time
from pathlib import Path

CONFIG_DEFAULTS = {
    "tokenizer": None, "keep_last": 2, "optimizer_config": {}, "num_layers": None, "lora_parameters": None,
    "stop_after_steps": None,
}
# B122 F23: no trainer default for anything that changes the run. lr_schedule must be present; an explicit null means a constant rate.
REQUIRED = ("model", "data", "run_dir", "method", "optimizer", "learning_rate", "steps", "batch_size", "grad_accumulation_steps",
            "grad_checkpoint", "lr_schedule", "seed", "max_seq_length", "save_every_steps")
NULL_OK = ("lr_schedule",)
# may change between a stop and a resume
NOT_IN_HASH = ("run_dir", "save_every_steps", "keep_last", "stop_after_steps")
EXIT_CODES = {"done": 0, "stop_after_steps": 0, "stopped": 143}   # 143 = SIGTERM (128 + 15)
THINKING_OFF = {"enable_thinking": False}                    # RE's --extra-body chat_template_kwargs
SENTINEL = "ZZSENTINELZZ"
OPTIMIZERS = ("adam", "adamw", "sgd", "adafactor")
_SAVE_FAULT = None    # tests only: called after the checkpoint files are written, before the rename
_ON_MICROBATCH = None  # tests only: called as (step, microbatch index) after each microbatch's loss and gradient


class ConfigError(Exception):
    pass


class RowsRefused(Exception):
    pass


# ---------------------------------------------------------------- config
def load_config(path_or_dict):
    if isinstance(path_or_dict, dict):
        raw = dict(path_or_dict)
    else:
        import yaml
        raw = yaml.safe_load(open(path_or_dict, "r", encoding="utf-8"))
    if not isinstance(raw, dict):
        raise ConfigError("the config is not a mapping")
    cfg = {**CONFIG_DEFAULTS, **{k: v for k, v in raw.items()}}
    unknown = sorted(set(cfg) - set(CONFIG_DEFAULTS) - set(REQUIRED))
    if unknown:
        raise ConfigError(f"unknown config keys: {unknown}")
    missing = [k for k in REQUIRED if k not in raw or (raw[k] is None and k not in NULL_OK)]
    if missing:
        raise ConfigError(f"missing config keys (every one of {list(REQUIRED)} is written in the config, no defaults): {missing}")
    if not isinstance(cfg["grad_checkpoint"], bool):
        raise ConfigError("grad_checkpoint must be true or false")
    if cfg["lr_schedule"] is not None and not isinstance(cfg["lr_schedule"], dict):
        raise ConfigError("lr_schedule must be a mapping (mlx_lm's name, arguments, warmup, warmup_init) or null for a constant rate")
    m = cfg["method"]
    if m not in ("lora", "dora", "full"):
        raise ConfigError(f"method must be lora, dora or full, not {m!r}")
    if m in ("lora", "dora"):
        lp = cfg["lora_parameters"]
        if not isinstance(lp, dict):
            raise ConfigError(f"{m} needs lora_parameters with keys, rank, scale and dropout")
        for k in ("keys", "rank", "scale", "dropout"):
            if k not in lp:
                raise ConfigError(f"{m}: lora_parameters.{k} is missing (all of keys, rank, scale, dropout are explicit)")
        if not isinstance(lp["keys"], list) or not lp["keys"] or not all(isinstance(k, str) and k for k in lp["keys"]):
            raise ConfigError(f"{m}: lora_parameters.keys must be a non-empty list of module names")
        n = cfg["num_layers"]
        if n is None or not isinstance(n, int) or n == 0 or n < -1:
            raise ConfigError(f"{m}: num_layers must be -1 (all layers) or a positive integer")
    else:
        n = cfg["num_layers"]
        if not isinstance(n, int) or isinstance(n, bool) or n < 1:
            raise ConfigError("full: num_layers N (a positive integer, the top N layers) is required")
        if cfg["lora_parameters"]:
            raise ConfigError("full does not take lora_parameters")
    opt = str(cfg["optimizer"]).lower()
    if opt not in OPTIMIZERS:
        raise ConfigError(f"optimizer must be one of {OPTIMIZERS}")
    cfg["optimizer"] = opt
    if opt == "adafactor" and (cfg["optimizer_config"] or {}).get("relative_step", True) is not False:
        raise ConfigError("adafactor needs optimizer_config.relative_step: false (the default ignores learning_rate)")
    for k in ("batch_size", "grad_accumulation_steps", "steps", "max_seq_length", "save_every_steps", "keep_last"):
        if not isinstance(cfg[k], int) or isinstance(cfg[k], bool) or cfg[k] < 1:
            raise ConfigError(f"{k} must be a positive integer")
    if cfg["keep_last"] < 2:
        raise ConfigError("keep_last must be at least 2")
    sa = cfg["stop_after_steps"]
    if sa is not None and (not isinstance(sa, int) or isinstance(sa, bool) or not 1 <= sa < cfg["steps"]):
        raise ConfigError(f"stop_after_steps must be an integer from 1 to steps - 1 ({cfg['steps'] - 1}), or null")
    if not isinstance(cfg["seed"], int) or isinstance(cfg["seed"], bool):
        raise ConfigError("seed must be an integer")
    return cfg


def resolved_config_text(cfg):
    """The whole resolved config as one JSON line; the home folder is written as ~."""
    return json.dumps(cfg, sort_keys=True, default=str).replace(os.path.expanduser("~"), "~")


def config_sha(cfg):
    d = {k: v for k, v in cfg.items() if k not in NOT_IN_HASH}
    return hashlib.sha256(json.dumps(d, sort_keys=True, default=str).encode()).hexdigest()


def sha256_file(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for b in iter(lambda: f.read(1 << 22), b""):
            h.update(b)
    return h.hexdigest()


# ---------------------------------------------------------------- rendering
def render_prompt(tok, messages):
    """The string RE's served request renders: the template on messages[:-1], generation prompt on, thinking off."""
    return tok.apply_chat_template(messages[:-1], tokenize=False, add_generation_prompt=True, **THINKING_OFF)


def template_traits(tok):
    """(closure, trims): what the template writes after an assistant message, and whether it trims the content."""
    base = [{"role": "system", "content": "s"}, {"role": "user", "content": "q"}]
    r = tok.apply_chat_template(base + [{"role": "assistant", "content": SENTINEL}], tokenize=False, **THINKING_OFF)
    if r.count(SENTINEL) != 1:
        raise RowsRefused("template does not render the assistant content exactly once")
    closure = r.split(SENTINEL, 1)[1]
    padded = f"  {SENTINEL}\n "
    r2 = tok.apply_chat_template(base + [{"role": "assistant", "content": padded}], tokenize=False, **THINKING_OFF)
    trims = padded not in r2
    return closure, trims


def encode(tok, text):
    return tok(text, add_special_tokens=False)["input_ids"]


def build_example(tok, row, traits):
    """{"id", "ids", "offset"}: the trained token ids and the number of prompt tokens (the mask boundary)."""
    closure, trims = traits
    msgs = row["messages"]
    if [m.get("role") for m in msgs] != ["system", "user", "assistant"]:
        raise RowsRefused(f"row {row.get('id')!r}: messages must be system, user, assistant")
    prompt = render_prompt(tok, msgs)
    answer = msgs[-1]["content"]
    if trims:
        answer = answer.strip()
    if not answer:
        raise RowsRefused(f"row {row.get('id')!r}: empty answer")
    text = prompt + answer + closure
    ids = encode(tok, text)
    p_ids = encode(tok, prompt)
    if ids[:len(p_ids)] != p_ids:
        raise RowsRefused(f"row {row.get('id')!r}: the prompt tokens are not a prefix of the trained text")
    return {"id": row["id"], "ids": ids, "offset": len(p_ids), "text": text, "prompt": prompt}


def load_examples(tok, data_path, max_seq_length, mode="rows"):
    """All rows as examples; any row longer than max_seq_length is refused (all of them listed), none truncated.
    mode "sft" (train() and --rows-only, B175 ruling 2): a row trains only when its `d1.keep` is True; a row with no `d1` field or
    any other value (None, "pending_read", 1, "true") is refused. Any other mode keeps the earlier rule (only an explicit false is refused)."""
    traits = template_traits(tok)
    rows = [json.loads(l) for l in open(data_path, encoding="utf-8") if l.strip()]
    seen = set()
    for r in rows:
        if "id" not in r or "messages" not in r:
            raise RowsRefused("every row needs id and messages")
        if r["id"] in seen:
            raise RowsRefused(f"duplicate id {r['id']!r}")
        seen.add(r["id"])
    rejected = [r["id"] for r in rows if r.get("kept") is False or (r.get("d1") or {}).get("keep") is False]
    if rejected:      # B122 F1: a teacher row whose checks failed, or that D1 dropped, is never trained on
        raise RowsRefused(f"{len(rejected)} rows are marked kept false or d1.keep false (use the file of the kept rows): "
                          + ", ".join(map(str, rejected[:20])) + (" ..." if len(rejected) > 20 else ""))
    if mode == "sft":
        not_kept = [r["id"] for r in rows if not isinstance(r.get("d1"), dict) or r["d1"].get("keep") is not True]
        if not_kept:
            raise RowsRefused(f"{len(not_kept)} rows without d1.keep true (SFT trains only rows the first reader's D1 read kept; "
                              "a row with no d1 field or a d1.keep other than true is refused): "
                              + ", ".join(map(str, not_kept[:20])) + (" ..." if len(not_kept) > 20 else ""))
    ex = [build_example(tok, r, traits) for r in rows]
    over = [(e["id"], len(e["ids"])) for e in ex if len(e["ids"]) > max_seq_length]
    if over:
        raise RowsRefused(f"{len(over)} rows longer than max_seq_length {max_seq_length}, refused (not truncated): "
                          + ", ".join(f"{i} ({n})" for i, n in over))
    if not ex:
        raise RowsRefused("no rows")
    for e in ex:
        del e["text"], e["prompt"]
    return ex


REGISTRY = Path(__file__).resolve().parent / "m8_eval_sets.json"


class SetCountMismatch(Exception):
    pass


def check_n_against_registry(path, n=None, registry=None, root=None):
    """B181 ruling 5: n comes from a set file (its non-empty lines). When the file is a registered jsonl set (scripts/m8_eval_sets.json,
    the entry's path), n must equal its `n_items`; otherwise SetCountMismatch naming both. -> the entry's name, or None when the file
    is not in the registry (nothing to check against). Entries with a glob path or a non-jsonl kind are not compared."""
    root = Path(root) if root else Path(__file__).resolve().parent.parent
    p = Path(path).resolve()
    if n is None:
        with open(p, encoding="utf-8") as f:
            n = sum(1 for l in f if l.strip())
    for e in json.loads(Path(registry or REGISTRY).read_text(encoding="utf-8"))["sets"]:
        if e.get("kind") != "jsonl" or any(c in e["path"] for c in "*?["):
            continue
        if (root / e["path"]).resolve() == p:
            if int(e["n_items"]) != n:
                raise SetCountMismatch(f"{path}: the file holds {n} items, but the registry's {e['name']} (scripts/m8_eval_sets.json) "
                                       f"says n_items {e['n_items']}; refusing (the file or the registry is stale, the Owner decides which)")
            return e["name"]
    return None


def assemble_sft_rows(tok, sources, out_path, max_seq_length, exclude_ids=()):
    """B181 ruling 3 (H-17, P-40, R6): the step from the `d1 keep` output (and the pilot's rows file) to the file m8_train reads.
    Takes the rows of `sources` whose `d1.keep` is True (and `kept` is not False; every other row is counted and skipped), less
    `exclude_ids`, and drops every row longer than max_seq_length tokens, counted exactly as load_examples counts them
    (build_example's ids). Writes the kept rows, unchanged and in order, to `out_path` (never overwritten) and the dropped ones,
    {"id", "tokens", "max_seq_length"}, to `<out_path>.overlength.jsonl`. -> {"read", "skipped", "excluded", "dropped", "written"}."""
    out_path = Path(out_path)
    side = out_path.with_name(out_path.name + ".overlength.jsonl")
    for p in (out_path, side):
        if p.exists():
            raise RowsRefused(f"{p} exists; not overwriting")
    exclude = set(map(str, exclude_ids))
    traits = template_traits(tok)
    seen, kept, dropped = set(), [], []
    n_read = skipped = excluded = 0
    for src in sources:
        with open(src, encoding="utf-8") as f:
            lines = [l for l in f if l.strip()]
        for line in lines:
            r = json.loads(line)
            n_read += 1
            if "id" not in r or "messages" not in r:
                raise RowsRefused(f"{src}: every row needs id and messages")
            if r["id"] in seen:
                raise RowsRefused(f"duplicate id {r['id']!r} (across {', '.join(map(str, sources))})")
            seen.add(r["id"])
            if r.get("kept") is False or not isinstance(r.get("d1"), dict) or r["d1"].get("keep") is not True:
                skipped += 1
                continue
            if str(r["id"]) in exclude:
                excluded += 1
                continue
            n = len(build_example(tok, r, traits)["ids"])
            if n > max_seq_length:
                dropped.append({"id": r["id"], "tokens": n, "max_seq_length": max_seq_length})
            else:
                kept.append(r)
    if not kept:
        raise RowsRefused("no rows left to write")
    tmp = out_path.with_name("." + out_path.name + ".tmp")
    tmp.write_text("".join(json.dumps(r, ensure_ascii=False) + "\n" for r in kept), encoding="utf-8")
    side.write_text("".join(json.dumps(d) + "\n" for d in dropped), encoding="utf-8")
    os.rename(tmp, out_path)
    return {"read": n_read, "skipped": skipped, "excluded": excluded, "dropped": len(dropped), "written": len(kept)}


SERVING_ANSWER_TOKENS = 2048      # RE answers up to this many tokens (kafka_sre_rag/frozen.json "answer")


def long_answers(tok, examples, limit=SERVING_ANSWER_TOKENS):
    """B124a F17: [(id, answer tokens)] of the examples whose answer is longer than `limit` tokens. The count is the trained tokens
    after the prompt without the closure (`<turn|>` and what the template adds). Nothing is dropped."""
    closure, _ = template_traits(tok)
    n_close = len(encode(tok, closure))
    return [(e["id"], len(e["ids"]) - e["offset"] - n_close) for e in examples
            if len(e["ids"]) - e["offset"] - n_close > limit]


def data_order(n, seed):
    order = list(range(n))
    random.Random(seed).shuffle(order)
    return order


# ---------------------------------------------------------------- checkpoints
def _fsync_file(p):
    fd = os.open(p, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def list_checkpoints(ckpt):
    out = []
    if ckpt.is_dir():
        for d in ckpt.iterdir():
            m = re.fullmatch(r"step_(\d+)", d.name)
            if m and d.is_dir():
                out.append((int(m.group(1)), d))
    return sorted(out)


def valid_checkpoint(d):
    try:
        with open(d / "meta.json") as f:
            meta = json.load(f)
        for name, sha in meta["files"].items():
            if sha256_file(d / name) != sha:
                return None
        return meta
    except (OSError, ValueError, KeyError):
        return None


def prune_checkpoints(ckpt, current, keep_last):
    """B124a F16. After a save of step `current`: an invalid checkpoint above it (a corrupt leftover that a resume skipped) is
    deleted first; then only checkpoints below `current` are pruned, so the newest keep_last - 1 of them stay with the new one.
    A checkpoint above `current` that is valid is never touched."""
    for s, d in list_checkpoints(ckpt):
        if s > current and valid_checkpoint(d) is None:
            shutil.rmtree(d, ignore_errors=True)
    older = [(s, d) for s, d in list_checkpoints(ckpt) if s < current]
    for _, d in older[:max(len(older) - (keep_last - 1), 0)]:
        shutil.rmtree(d, ignore_errors=True)


def save_checkpoint(run_dir, step, model, optimizer, meta, keep_last):
    import mlx.core as mx
    from mlx.utils import tree_flatten
    ckpt = Path(run_dir) / "ckpt"
    ckpt.mkdir(parents=True, exist_ok=True)
    final = ckpt / f"step_{step}"
    if final.exists() and valid_checkpoint(final):
        return final
    tmp = ckpt / f".tmp_step_{step}_{os.getpid()}"
    if tmp.exists():
        shutil.rmtree(tmp)
    tmp.mkdir()
    mx.save_safetensors(str(tmp / "weights.safetensors"), dict(tree_flatten(model.trainable_parameters())))
    mx.save_safetensors(str(tmp / "optimizer.safetensors"), dict(tree_flatten(optimizer.state)))
    files = {n: sha256_file(tmp / n) for n in ("weights.safetensors", "optimizer.safetensors")}
    for n in files:
        _fsync_file(tmp / n)
    with open(tmp / "meta.json", "w") as f:
        json.dump({**meta, "step": step, "files": files}, f, indent=1, sort_keys=True)
        f.flush()
        os.fsync(f.fileno())
    if _SAVE_FAULT is not None:
        _SAVE_FAULT(step, tmp)
    if final.exists():
        shutil.rmtree(final)             # an invalid leftover with the same name
    os.rename(tmp, final)
    prune_checkpoints(ckpt, step, keep_last)
    return final


def find_resume(run_dir):
    ckpt = Path(run_dir) / "ckpt"
    for step, d in reversed(list_checkpoints(ckpt)):
        meta = valid_checkpoint(d)
        if meta is not None:
            return d, meta
        print(f"checkpoint {d.name} is not valid, trying the previous one", flush=True)
    found = list_checkpoints(ckpt)
    if found:      # B124a F16: step folders exist and none is valid: never start from step 0 without a word
        raise ConfigError(f"{ckpt} has {len(found)} step folders ({', '.join(d.name for _, d in found)}) and none is valid: "
                          f"refusing to start from step 0; look at them, or move ckpt/ away to start fresh")
    return None, None


def clean_tmp(run_dir):
    ckpt = Path(run_dir) / "ckpt"
    if ckpt.is_dir():
        for d in ckpt.iterdir():
            if d.name.startswith(".tmp_"):
                shutil.rmtree(d, ignore_errors=True)


def load_checkpoint(d, model, optimizer):
    import mlx.core as mx
    from mlx.utils import tree_flatten, tree_unflatten
    w = mx.load(str(d / "weights.safetensors"))
    have = {k for k, _ in tree_flatten(model.trainable_parameters())}
    if set(w) != have:
        raise ConfigError("the checkpoint's trainable tensors do not match the model built from this config")
    model.load_weights(list(w.items()), strict=False)
    optimizer.init(model.trainable_parameters())
    fresh = {k for k, _ in tree_flatten(optimizer.state)}
    o = mx.load(str(d / "optimizer.safetensors"))
    if set(o) != fresh:
        raise ConfigError("the checkpoint's optimiser state does not match this config's optimiser")
    optimizer.state = tree_unflatten(list(o.items()))
    mx.eval(model.parameters(), optimizer.state)


# ---------------------------------------------------------------- model and optimiser
def build_model(cfg):
    import mlx.core as mx
    from mlx_lm import load
    from mlx_lm.tuner.utils import linear_to_lora_layers
    model, _ = load(cfg["model"])
    mx.random.seed(cfg["seed"])
    model.freeze()
    n = cfg["num_layers"]
    if n > len(model.layers):
        raise ConfigError(f"num_layers {n} but the model has {len(model.layers)} layers")
    if cfg["method"] == "full":
        for layer in model.layers[-n:]:
            layer.unfreeze()
    else:
        linear_to_lora_layers(model, n, dict(cfg["lora_parameters"]), use_dora=(cfg["method"] == "dora"))
    return model


def check_lr_matches_schedule(cfg):
    """B175 ruling 3: with a schedule set, learning_rate is not used; it must equal the schedule's first argument (its starting value)."""
    sch = cfg.get("lr_schedule")
    if not sch:
        return
    args = sch.get("arguments")
    if not isinstance(args, (list, tuple)) or not args or isinstance(args[0], bool) or not isinstance(args[0], (int, float)):
        raise ConfigError("lr_schedule.arguments must start with the schedule's starting learning rate (a number)")
    if float(cfg["learning_rate"]) != float(args[0]):
        raise ConfigError(f"learning_rate {cfg['learning_rate']!r} differs from the lr_schedule's starting value {args[0]!r}; "
                          "with a schedule the learning_rate is ignored, so the two must be the same number")


def build_optimizer(cfg):
    import mlx.optimizers as optim
    from mlx_lm.tuner.utils import build_schedule
    check_lr_matches_schedule(cfg)
    lr = build_schedule(cfg["lr_schedule"]) if cfg["lr_schedule"] else cfg["learning_rate"]
    cls = {"adam": optim.Adam, "adamw": optim.AdamW, "sgd": optim.SGD, "adafactor": optim.Adafactor}[cfg["optimizer"]]
    return cls(learning_rate=lr, **(cfg["optimizer_config"] or {}))


def make_batch(examples, idxs):
    import mlx.core as mx
    import numpy as np
    lens = [len(examples[i]["ids"]) for i in idxs]
    arr = np.zeros((len(idxs), max(lens)), np.int32)
    for j, i in enumerate(idxs):
        arr[j, :lens[j]] = examples[i]["ids"]
    # default_loss trains steps offset..lengths[1]; length-1 makes the last trained target the last real token
    lengths = mx.array([[examples[i]["offset"], lens[j] - 1] for j, i in enumerate(idxs)])
    trained = sum(lens[j] - examples[i]["offset"] for j, i in enumerate(idxs))
    return mx.array(arr), lengths, sum(lens), trained


def write_adapter(run_dir, model, cfg, name="adapter"):
    import mlx.core as mx
    from mlx.utils import tree_flatten
    from mlx_lm.lora import CONFIG_DEFAULTS as LORA_DEFAULTS
    from mlx_lm.utils import save_config
    out = Path(run_dir) / name
    out.mkdir(parents=True, exist_ok=True)
    mx.save_safetensors(str(out / "adapters.safetensors"), dict(tree_flatten(model.trainable_parameters())))
    ac = {**LORA_DEFAULTS, "model": cfg["model"], "train": True, "fine_tune_type": cfg["method"],
          "num_layers": cfg["num_layers"], "lora_parameters": (dict(cfg["lora_parameters"]) if cfg["lora_parameters"] else None),
          "optimizer": cfg["optimizer"], "optimizer_config": {cfg["optimizer"]: cfg["optimizer_config"] or {}},
          "learning_rate": cfg["learning_rate"], "batch_size": cfg["batch_size"], "iters": cfg["steps"],
          "grad_accumulation_steps": cfg["grad_accumulation_steps"], "max_seq_length": cfg["max_seq_length"],
          "grad_checkpoint": cfg["grad_checkpoint"], "mask_prompt": True, "seed": cfg["seed"], "adapter_path": str(out),
          "data": cfg["data"], "trained_with": "scripts/m8_train.py"}
    ac.pop("config", None)
    save_config(ac, out / "adapter_config.json")
    return out / "adapters.safetensors"


# ---------------------------------------------------------------- training
def train(cfg, on_step=None, log=print, allow_sparse_saves=False):
    """Runs (or resumes) a training run. Returns "done", "stop_after_steps" or "stopped" (SIGTERM; main exits 143).
    on_step(step) is a test hook."""
    import mlx.core as mx
    import mlx.nn as nn
    from mlx.utils import tree_flatten, tree_map
    from transformers import AutoTokenizer
    from mlx_lm.tuner.trainer import default_loss, grad_checkpoint

    if cfg["save_every_steps"] != 1 and not allow_sparse_saves:
        raise ConfigError(f"save_every_steps is {cfg['save_every_steps']}: M8 runs use 1 (the guard SIGKILLs 30 s after SIGTERM, "
                          "so only a step already saved is safe); pass --allow-sparse-saves to override")
    run_dir = Path(cfg["run_dir"])
    run_dir.mkdir(parents=True, exist_ok=True)
    log("resolved config: " + resolved_config_text(cfg))
    if (run_dir / "train.done").exists():
        log("train.done exists: nothing to do")
        return "done"
    t_session = time.perf_counter()
    tok = AutoTokenizer.from_pretrained(cfg["tokenizer"] or cfg["model"])
    examples = load_examples(tok, cfg["data"], cfg["max_seq_length"], mode="sft")
    n = len(examples)
    need = cfg["steps"] * cfg["grad_accumulation_steps"] * cfg["batch_size"]
    if need > n:       # B122 F4: no silent second epoch
        raise ConfigError(f"steps x grad_accumulation_steps x batch_size = {cfg['steps']} x {cfg['grad_accumulation_steps']} x "
                          f"{cfg['batch_size']} = {need} rows, but the data has {n} rows (one epoch only)")
    lens = [len(e["ids"]) for e in examples]
    log(f"rows ok: {n} rows, tokens min {min(lens)} max {max(lens)}, none over max_seq_length {cfg['max_seq_length']}")
    order = data_order(n, cfg["seed"])
    data_sha = sha256_file(cfg["data"])
    order_sha = hashlib.sha256(json.dumps([examples[i]["id"] for i in order]).encode()).hexdigest()
    csha = config_sha(cfg)

    model = build_model(cfg)
    optimizer = build_optimizer(cfg)
    ntrain = sum(v.size for _, v in tree_flatten(model.trainable_parameters()))
    log(f"method {cfg['method']}, trainable parameters {ntrain}")

    clean_tmp(run_dir)
    start, totals = 0, {"tokens": 0, "trained_tokens": 0, "wall_s": 0.0, "peak_mem_gb": 0.0, "sessions": 0}
    d, meta = find_resume(run_dir)
    if meta is not None:
        for k, want in (("config_sha", csha), ("data_sha", data_sha), ("order_sha", order_sha)):
            if meta.get(k) != want:
                raise ConfigError(f"cannot resume from {d.name}: {k} differs from the run that wrote it")
        load_checkpoint(d, model, optimizer)
        start, totals = meta["step"], {**totals, **meta["totals"]}
        log(f"resumed from {d.name}: step {start}, rows consumed {meta['rows_consumed']}")
    target = cfg["stop_after_steps"] or cfg["steps"]    # the schedule and the config hash always use the full `steps`
    if start > target:
        raise ConfigError(f"stop_after_steps is {cfg['stop_after_steps']} but the newest checkpoint is step {start}; "
                          "remove stop_after_steps to continue")
    totals["sessions"] += 1
    if cfg["grad_checkpoint"]:
        grad_checkpoint(model.layers[0])
    accum, bs, steps = cfg["grad_accumulation_steps"], cfg["batch_size"], cfg["steps"]
    wall0 = totals["wall_s"]

    stop = {"flag": False}
    old = None
    try:
        old = signal.signal(signal.SIGTERM, lambda *_: stop.update(flag=True))
    except ValueError:
        pass                                    # not the main thread

    loss_vg = nn.value_and_grad(model, default_loss)
    model.train()

    def snapshot(step):
        meta = {"seed": cfg["seed"], "config_sha": csha, "data_sha": data_sha, "order_sha": order_sha,
                "rows_consumed": step * accum * bs, "row_ids_last_step": list(last_ids),
                "totals": {**totals, "wall_s": wall0 + time.perf_counter() - t_session}}
        return save_checkpoint(run_dir, step, model, optimizer, meta, cfg["keep_last"])

    last_ids, status, saved_at = [], "done", start
    try:
        for step in range(start + 1, target + 1):
            if stop["flag"]:              # SIGTERM between two steps: the last completed step is already saved
                log(f"SIGTERM: stopped before step {step}; last completed step {step - 1} is saved; rerun the same command to resume")
                status = "stopped"
                break
            tic = time.perf_counter()
            # mlx has no setter for its RNG key, so the key is a function of (seed, step): a resume needs only the seed
            mx.random.seed(cfg["seed"] * 1000003 + step)
            g_acc, loss_sum, tok_n, trained_n, cur_ids = None, 0.0, 0, 0, []
            interrupted = False
            for a in range(accum):
                pos = ((step - 1) * accum + a) * bs
                idxs = [order[pos + j] for j in range(bs)]      # never wraps: steps x accum x bs <= n is checked above
                cur_ids += [examples[i]["id"] for i in idxs]
                batch, lengths, n_tok, n_tr = make_batch(examples, idxs)
                (lv, ntoks), g = loss_vg(model, batch, lengths)
                g_acc = g if g_acc is None else tree_map(lambda x, y: x + y, g_acc, g)
                mx.eval(lv, ntoks, g_acc)
                if int(ntoks.item()) != n_tr:
                    raise RuntimeError(f"step {step}: loss covers {int(ntoks.item())} tokens, expected {n_tr}")
                loss_sum += lv.item()
                tok_n += n_tok
                trained_n += n_tr
                if _ON_MICROBATCH is not None:
                    _ON_MICROBATCH(step, a)
                if stop["flag"] and a < accum - 1:
                    interrupted = True            # a safe point: the weights have not changed in this step
                    break
            if interrupted:
                del g_acc
                if step - 1 > saved_at:           # only with --allow-sparse-saves can the last completed step be unsaved
                    snapshot(step - 1)
                    saved_at = step - 1
                    log(f"checkpoint saved: step_{step - 1}")
                log(f"SIGTERM: dropped the partial step {step}; last completed step {step - 1} is saved; rerun the same command to resume")
                status = "stopped"
                break
            last_ids = cur_ids
            if accum > 1:
                g_acc = tree_map(lambda x: x / accum, g_acc)
            optimizer.update(model, g_acc)
            mx.eval(model.parameters(), optimizer.state)
            del g_acc
            mx.clear_cache()
            sec = time.perf_counter() - tic
            peak = mx.get_peak_memory() / 1e9
            totals["tokens"] += tok_n
            totals["trained_tokens"] += trained_n
            totals["peak_mem_gb"] = max(totals["peak_mem_gb"], peak)
            log(f"step {step}/{steps} loss {loss_sum / accum:.4f} tokens {tok_n} trained_tokens {trained_n} "
                f"sec {sec:.2f} peak_mem_gb {peak:.2f} rows {','.join(map(str, last_ids))}")
            if on_step is not None:
                on_step(step)
            if step % cfg["save_every_steps"] == 0 or step == steps or step == target or stop["flag"]:
                snapshot(step)
                saved_at = step
                log(f"checkpoint saved: step_{step}")
            if step == target and target < steps:
                status = "stop_after_steps"
                break
            if stop["flag"] and step < steps:
                log(f"SIGTERM: stopped cleanly after step {step}, checkpoint step_{step} saved; rerun the same command to resume")
                status = "stopped"
                break
    finally:
        if old is not None:
            signal.signal(signal.SIGTERM, old)
    if status == "done" and target < steps and start == target:
        status = "stop_after_steps"       # resumed from the stop step with stop_after_steps still set: nothing more to run
    if status == "stopped":
        return status
    if status == "stop_after_steps":
        totals["wall_s"] = wall0 + time.perf_counter() - t_session
        wfile = write_adapter(run_dir, model, cfg, name=f"adapter_step_{target}")
        info = {"stop_after_steps": target, "steps": steps, "tokens": totals["tokens"], "trained_tokens": totals["trained_tokens"],
                "weights_sha256": sha256_file(wfile), "weights_file": str(wfile), "rows": n, "config_sha": csha,
                "order_sha": order_sha, "config": json.loads(resolved_config_text(cfg))}
        tmp = run_dir / ".stop_after.done.tmp"
        tmp.write_text(json.dumps(info, indent=1, sort_keys=True))
        os.rename(tmp, run_dir / "stop_after.done")
        log(f"stopped after step {target} of {steps} (stop_after_steps); adapter in {wfile.parent.name}/; rerun the config "
            "without stop_after_steps to continue to the full steps")
        return status
    totals["wall_s"] = wall0 + time.perf_counter() - t_session
    wfile = write_adapter(run_dir, model, cfg)
    done = {"steps": steps, "tokens": totals["tokens"], "trained_tokens": totals["trained_tokens"],
            "wall_s": round(totals["wall_s"], 2), "peak_mem_gb": round(totals["peak_mem_gb"], 2),
            "weights_sha256": sha256_file(wfile), "weights_file": str(wfile), "sessions": totals["sessions"],
            "rows": n, "config_sha": csha, "order_sha": order_sha, "config": json.loads(resolved_config_text(cfg))}
    tmp = run_dir / ".train.done.tmp"
    tmp.write_text(json.dumps(done, indent=1, sort_keys=True))
    os.rename(tmp, run_dir / "train.done")
    log(f"done: {json.dumps(done, sort_keys=True)}")
    return "done"


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--config", required=True)
    ap.add_argument("--device", choices=["cpu", "gpu"], default=None, help="default: mlx's default (the GPU)")
    ap.add_argument("--allow-sparse-saves", action="store_true",
                    help="allow save_every_steps other than 1 (M8 runs under the guard use 1; a SIGKILL 30 s after SIGTERM loses the unsaved steps)")
    ap.add_argument("--rows-only", action="store_true", help="render and check the rows with the tokenizer only; no model")
    ap.add_argument("--assemble-out", metavar="OUT.jsonl",
                    help="H-17 (B181): write the SFT rows file from --assemble-in (rows with d1.keep true), dropping rows over max_seq_length "
                         "tokens and listing them in OUT.jsonl.overlength.jsonl; tokenizer only, no model")
    ap.add_argument("--assemble-in", nargs="+", metavar="ROWS.jsonl", help="with --assemble-out: the `d1 keep` output and the pilot rows file")
    ap.add_argument("--assemble-exclude", metavar="IDS.txt", help="with --assemble-out: ids to leave out, one per line")
    a = ap.parse_args(argv)
    if bool(a.assemble_out) != bool(a.assemble_in):
        ap.error("--assemble-out and --assemble-in go together")
    try:
        cfg = load_config(a.config)
    except ConfigError as e:
        print(f"REFUSED config: {e}", flush=True)
        return 2
    if a.device:
        import mlx.core as mx
        mx.set_default_device(mx.cpu if a.device == "cpu" else mx.gpu)
    try:
        if a.assemble_out:
            from transformers import AutoTokenizer
            tok = AutoTokenizer.from_pretrained(cfg["tokenizer"] or cfg["model"])
            ex_ids = ([l.strip() for l in open(a.assemble_exclude, encoding="utf-8") if l.strip()] if a.assemble_exclude else [])
            r = assemble_sft_rows(tok, a.assemble_in, a.assemble_out, cfg["max_seq_length"], ex_ids)
            print(f"assembled {a.assemble_out}: read {r['read']}, skipped (d1.keep not true) {r['skipped']}, excluded {r['excluded']}, "
                  f"dropped over {cfg['max_seq_length']} tokens {r['dropped']} (listed in {a.assemble_out}.overlength.jsonl), written {r['written']}", flush=True)
            return 0
        if a.rows_only:
            from transformers import AutoTokenizer
            tok = AutoTokenizer.from_pretrained(cfg["tokenizer"] or cfg["model"])
            ex = load_examples(tok, cfg["data"], cfg["max_seq_length"], mode="sft")
            ls = sorted(len(e["ids"]) for e in ex)
            print(f"rows ok: {len(ex)} rows, tokens min {ls[0]} median {ls[len(ls) // 2]} max {ls[-1]}", flush=True)
            long_rows = long_answers(tok, ex)
            print(f"answers over {SERVING_ANSWER_TOKENS} tokens (RE's serving limit): {len(long_rows)} of {len(ex)} rows"
                  + (": " + ", ".join(f"{i} ({n})" for i, n in long_rows[:50]) + (" ..." if len(long_rows) > 50 else "")
                     if long_rows else "") + "; none dropped", flush=True)
            return 0
        status = train(cfg, allow_sparse_saves=a.allow_sparse_saves)
    except (ConfigError, RowsRefused) as e:
        print(f"REFUSED: {e}", flush=True)
        return 2
    code = EXIT_CODES[status]
    print(f"exit {code} ({status})", flush=True)
    return code


if __name__ == "__main__":
    sys.exit(main())
