"""B125 and B125b (M8 / KAF-5): H-29, H-30 and the epoch sampler of the pinned mlx-lm-lora (work/m8/mlx-lm-lora,
branch kaf5-keys).

H-29: the preference trainer renders RE's served prompt. Pairs are pre-rendered by scripts/m8_pref_render.py (which
calls scripts/m8_train.py's row builder) and read by the fork's PrerenderedPairDataset / PrerenderedSFTDataset.
  - prompt + chosen and prompt + rejected are the token ids of m8_train's SFT row for the same messages, and the
    literal render (render_prompt + answer + "<turn|>\\n"); the prompt ends with the empty thought channel;
  - the masks the DPO and ORPO iterators yield, and the targets their losses differentiate, start at the first answer
    token and end at the last closure token (L - P of them);
  - the SFT control (iterate_prerendered_batches) gives m8_train.make_batch's arrays and mask; the fork's default
    iterate_batches would train one target more (the negative control);
  - no "<|think|>" in any text or ids; refusals of the renderer and of the fork's dataset;
  - the three iterators draw the same rows in the same order for a seed (the matched control). Without a sampler
    (sample_without_replacement: false) the draw is the fork's old one, a fresh permutation per iteration (with
    replacement; counted for 120 pairs), kept as the control.
B125b (P-49: one epoch is every pair exactly once): with sample_without_replacement (the fork's default for its configs
since B125b) the DPO, ORPO and SFT iterators take their training batches from trainer/sampling.py's EpochSampler: the
rows of epoch e in the order RandomState([seed, e]).permutation(rows), batches cut from it in order (the last one short
when the batch size does not divide the rows). Iterator level on 120 pre-rendered pairs: batch 1 reaches every pair
once per epoch, a new order per epoch; batch 8 gives 15 batches covering all 120; batch 7 gives 18 (the last of one
row); a sampler rebuilt at k draws continues the uninterrupted order (mid-epoch and at the boundary); the seed fixes the
order and the global NumPy state does not; the resume checks refuse another seed, other rows, batch or position.
Trainer level (mlx_lm_lora.train under the guard): 120 iterations over 120 pairs at batch 1 reach each pair once, at
accumulation 1 (120 optimizer steps) and 8 (15 optimizer steps); the H-30 runs (8 iterations over 6 pairs, epochs 2)
draw a permutation of the six pairs in iterations 1-6 and resume mid-epoch (from 4) and at the epoch boundary (from 6)
with the uninterrupted order; state.json holds the sampler's epoch and position; the YAML's seed sets the order; more
iterations than rows x epochs without epochs is refused, and so is a resume with another seed or with the sampler off.
H-30 (the W80 checkpoint-safety test): tiny-model runs of DPO, ORPO and SFT through mlx_lm_lora.train under
scripts/run_guarded.py, stopped with SIGTERM to the guard between saves, in the middle of the adapter-file write, and
in the middle of the optimizer write with SIGTERM ignored so the guard's SIGKILL (30 s later) lands mid-write; then
resumed from the newest complete checkpoint (scripts/m8_pref_ckpt.py latest) with a YAML without resume_adapter_file.
The resumed run must give the uninterrupted run's losses (bit for bit, repr of the float), learning rates, token
totals, drawn rows and final files (weights, optimizer state, RNG state: byte-identical). An interrupted save must
leave no complete-looking checkpoint and no truncated file under a final name. QAT (DPO and SFT mode) resumes the same.

Offline, CPU only, no real weights: tiny random gemma4_text models (B115's), the base snapshot's tokenizer files.
mlx runs only in subprocesses of work/m8/venv/bin/python with the CPU as mlx's default device; the file skips where
that venv or the tokenizer is absent. Every test loads mlx, and the H-30 tests run tiny models, so run it under the
guard (and not while runs/m8/GPU_HOLD exists):
  .venv/bin/python scripts/run_guarded.py --max-restarts 0 --other-retries 0 --stall-min 10 --log <log> -- \\
      .venv/bin/python -m unittest tests.test_m8_pref -v
"""
import hashlib
import json
import os
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import textwrap
import time
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
VENV_PY = ROOT / "work" / "m8" / "venv" / "bin" / "python"
TRAINER = ROOT / "work" / "m8" / "mlx-lm-lora"
GUARD = ROOT / "scripts" / "run_guarded.py"
RENDER = ROOT / "scripts" / "m8_pref_render.py"
CENSUS = ROOT / "work" / "m8" / "b101" / "census_rows_ids.jsonl"
sys.path.insert(0, str(ROOT / "scripts"))
import m8_pref_ckpt  # noqa: E402  (stdlib only)

EMPTY_THOUGHT = "<|channel>thought\n<channel|>"
THINK = "<|think|>"


def _tokdir():
    env = os.environ.get("M8_TEST_TOKENIZER_DIR")
    cands = [Path(env)] if env else []
    cands += sorted(Path(os.path.expanduser("~/.cache/huggingface/hub/models--google--gemma-4-31B-it/snapshots")).glob("*"))
    cands.append(Path(os.path.expanduser("~/.omlx/models/mlx-community/gemma-4-31b-it-4bit")))
    for c in cands:
        if (c / "tokenizer.json").exists() and (c / "chat_template.jinja").exists():
            return c
    return None


TOKDIR = _tokdir()
HOLD = ROOT / "runs" / "m8" / "GPU_HOLD"   # the coordinator's hold: no new guarded run, no test that loads mlx
HAVE = VENV_PY.exists() and TRAINER.exists() and TOKDIR is not None

# B115's tiny model (tests/test_m8_qat.py): 6 layers, 5 sliding and 1 full, the base's vocabulary size
CFG = dict(model_type="gemma4_text", hidden_size=64, num_hidden_layers=6, intermediate_size=128, num_attention_heads=4,
           head_dim=16, global_head_dim=32, num_key_value_heads=2, num_global_key_value_heads=1, num_kv_shared_layers=0,
           hidden_size_per_layer_input=0, vocab_size=262144, vocab_size_per_layer_input=262144, sliding_window=8,
           layer_types=["sliding_attention"] * 5 + ["full_attention"], attention_k_eq_v=True, use_double_wide_mlp=False,
           tie_word_embeddings=True, bos_token_id=2, eos_token_id=1, pad_token_id=0)
LORA = {"rank": 4, "scale": 2.0, "dropout": 0.0, "keys": ["self_attn.q_proj", "self_attn.o_proj"]}

PRELUDE = textwrap.dedent('''
    import json, os, sys
    import mlx.core as mx
    mx.set_default_device(mx.cpu)
    _info = mx.device_info   # the CPU device has no working-set size, which the trainers read
    mx.device_info = lambda *a, **k: {"max_recommended_working_set_size": 1 << 30, **_info(*a, **k)}
    import mlx.nn as nn
    import numpy as np
    from mlx_lm.models import gemma4_text
    def tiny(cfg):
        mx.random.seed(0)
        m = gemma4_text.Model(gemma4_text.ModelArgs.from_dict(cfg)); mx.eval(m.parameters())
        return m
''')

# The tiny model folder (weights + config + the base's tokenizer files as symlinks) and a start adapter (P-48: the
# preference stage resumes an adapter) with nonzero lora_b, saved under the trainer's own parameter names.
MAKE_TINY = PRELUDE + textwrap.dedent('''
    from pathlib import Path
    from mlx.utils import tree_flatten
    from mlx_lm.tuner.utils import linear_to_lora_layers
    out, tokdir, cfg, lora = Path(sys.argv[1]), Path(sys.argv[2]), json.loads(sys.argv[3]), json.loads(sys.argv[4])
    m = tiny(cfg)
    (out / "tiny").mkdir(parents=True)
    mx.save_safetensors(str(out / "tiny" / "model.safetensors"), dict(tree_flatten(m.parameters())), metadata={"format": "mlx"})
    json.dump(cfg, open(out / "tiny" / "config.json", "w"))
    for f in ("tokenizer.json", "tokenizer_config.json", "chat_template.jinja", "generation_config.json"):
        if (tokdir / f).exists():
            (out / "tiny" / f).symlink_to(tokdir / f)
    m.freeze()
    linear_to_lora_layers(m, len(m.layers), lora)
    mx.random.seed(1)
    for l in m.layers:
        for p in (l.self_attn.q_proj, l.self_attn.o_proj):
            p.lora_b = mx.random.normal(p.lora_b.shape) * 0.05
    mx.eval(m.parameters())
    (out / "start").mkdir()
    w = dict(tree_flatten(m.trainable_parameters()))
    mx.save_safetensors(str(out / "start" / "adapters.safetensors"), w)
    print("B125 START " + json.dumps(sorted(w)))
''')

# H-29 checks on the real tokenizer: m8_train's rows, the fork's datasets and iterators, the losses' trained targets.
PARITY = PRELUDE + textwrap.dedent('''
    import random, tempfile
    from pathlib import Path
    from types import SimpleNamespace
    sys.path.insert(0, "scripts")
    import m8_train as T
    from transformers import AutoTokenizer
    from mlx_lm.utils import load_tokenizer
    from mlx_lm_lora.trainer.datasets import CacheDataset, create_dataset
    from mlx_lm_lora.trainer import dpo_trainer as D, orpo_trainer as O, sft_trainer as S
    pairs = [json.loads(l) for l in open(sys.argv[1])]
    pre = [json.loads(l) for l in open(sys.argv[2])]
    tokdir = Path(sys.argv[3]); MAXLEN = 8192
    hf = AutoTokenizer.from_pretrained(str(tokdir), local_files_only=True)   # m8_train's tokenizer class
    wrapped = load_tokenizer(tokdir)                                         # the object the trainer's datasets get
    think = hf.convert_tokens_to_ids("<|think|>")
    out = {"m8_train_sha256": T.sha256_file(Path("scripts/m8_train.py")), "rows": {}}

    # m8_train's own rows for the same messages: chosen, and rejected in the assistant turn
    tmp = Path(tempfile.mkdtemp())
    for side in ("chosen", "rejected"):
        with open(tmp / f"{side}.jsonl", "w") as f:
            for p in pairs:
                msgs = p["messages"] if side == "chosen" else p["messages"][:-1] + [{"role": "assistant", "content": p["rejected"]}]
                f.write(json.dumps({"id": p["id"], "messages": msgs}) + "\\n")
    m8 = {side: {e["id"]: e for e in T.load_examples(hf, tmp / f"{side}.jsonl", MAXLEN)} for side in ("chosen", "rejected")}

    def lit(msgs, answer):   # the brief's literal render, independent of m8_train's closure detection
        return hf(T.render_prompt(hf, msgs) + answer.strip() + "<turn|>\\n", add_special_tokens=False)["input_ids"]

    def trained(fn, x, extra, V=16):
        """Batch positions whose target the loss differentiates (logits of a dummy model; ids mod V, mask unchanged)."""
        xs = x % V
        def f(logits):
            return fn(lambda inp, cache=None: logits, xs, *extra)
        g = mx.grad(f)(mx.zeros((1, x.shape[1] - 1, V)))
        nz = mx.any(g != 0, axis=-1)[0].tolist()
        return [t + 1 for t, v in enumerate(nz) if v]

    ds = {m: create_dataset(pre, wrapped, SimpleNamespace(train_mode=m, max_seq_length=MAXLEN)) for m in ("dpo", "orpo", "sft")}
    out["classes"] = {m: type(d).__name__ for m, d in ds.items()}
    cds = {m: CacheDataset(d) for m, d in ds.items()}
    by_ids = {tuple(r["chosen_ids"]): r["id"] for r in pre}
    for n, (p, r) in enumerate(zip(pairs, pre)):
        rid = p["id"]
        c, rj = m8["chosen"][rid], m8["rejected"][rid]
        prompt = T.render_prompt(hf, p["messages"])
        o = {"P": r["prompt_length"], "Lc": len(r["chosen_ids"]), "Lr": len(r["rejected_ids"])}
        o["prompt_ends_empty_thought"] = prompt.endswith("<|channel>thought\\n<channel|>") and r["prompt_text"] == prompt
        o["chosen_eq_m8"] = r["chosen_ids"] == c["ids"]
        o["rejected_eq_m8"] = r["rejected_ids"] == rj["ids"]
        o["offset_eq_m8"] = r["prompt_length"] == c["offset"] == rj["offset"]
        o["chosen_eq_literal"] = r["chosen_ids"] == lit(p["messages"], p["messages"][-1]["content"])
        o["rejected_eq_literal"] = r["rejected_ids"] == lit(p["messages"], p["rejected"])
        o["first_answer_token"] = hf.convert_ids_to_tokens(r["chosen_ids"][r["prompt_length"]])
        o["last_two"] = hf.convert_ids_to_tokens(r["chosen_ids"][-2:])
        o["one_bos"] = r["chosen_ids"][0] == hf.bos_token_id and r["chosen_ids"].count(hf.bos_token_id) == 1
        o["think"] = sum(think in x for x in (r["chosen_ids"], r["rejected_ids"], c["ids"], rj["ids"]))
        o["think"] += sum("<|think|>" in t for t in (r["prompt_text"], r["chosen_text"], r["rejected_text"],
                                                     hf.decode(r["chosen_ids"]), hf.decode(r["rejected_ids"])))
        for m in ("dpo", "orpo"):
            it = cds[m][n]
            o[f"{m}_item_eq"] = (it["chosen"] == c["ids"] and it["rejected"] == rj["ids"]
                                 and it["chosen_prompt_length"] == it["rejected_prompt_length"] == c["offset"])
        sid, soff = cds["sft"][n]
        o["sft_item_eq"] = sid == c["ids"] and soff == c["offset"]
        out["rows"][rid] = o

    # masks and trained targets through the iterators and losses, one row per batch, in the iterators' own order
    for m, it_fn in (("dpo", D.iterate_dpo_batches), ("orpo", O.iterate_orpo_batches)):
        for b in it_fn(cds[m], 1, MAXLEN, train=False):
            ch, rejd, cm, rm = b[:4]
            ids = [int(v) for v in np.array(ch[0])]
            while ids[-1] == 0:
                ids.pop()
            rid = by_ids[tuple(ids)]
            o, P = out["rows"][rid], out["rows"][rid]["P"]
            for side, x, mk, L in (("chosen", ch, cm, o["Lc"]), ("rejected", rejd, rm, o["Lr"])):
                mask = [int(v) for v in np.array(mk[0])]
                o[f"{m}_{side}_mask_ok"] = mask == [0] * P + [1] * (L - P) + [0] * (len(mask) - L)
                o[f"{m}_{side}_pad_ok"] = all(int(v) == 0 for v in np.array(x[0])[L:])
                if m == "dpo":
                    pos = trained(lambda mdl, xx, mm: D.get_token_scores(mdl, xx, mm).sum(), x, (mk,))
                else:
                    pos = trained(lambda mdl, xx, mm: O.get_logps(mdl, xx, mm)[0].sum(), x, (mk,))
                o[f"{m}_{side}_trained"] = [pos[0], pos[-1], len(pos)] if pos else []
                o[f"{m}_{side}_trained_ok"] = pos == list(range(P, L))

    # the SFT control: the pre-rendered iterator against m8_train.make_batch; the default iterator as negative control
    ex_list = [m8["chosen"][p["id"]] for p in pairs]
    loss_fn = lambda mdl, xx, ll: S.default_loss(mdl, xx, ll)[0]
    default = {}
    for dbatch, dlengths in S.iterate_batches(cds["sft"], 1, MAXLEN, train=False):   # permutes even when not training
        dids = [int(v) for v in np.array(dbatch[0])]
        L = int(np.array(dlengths)[0, 1])
        dpos = trained(loss_fn, dbatch, (dlengths,))
        default[by_ids[tuple(dids[:L])]] = ([dpos[0], dpos[-1], len(dpos)], [dids[t] for t in dpos if t >= L])
    for batch, lengths in S.iterate_prerendered_batches(cds["sft"], 1, MAXLEN, train=False):
        ids = [int(v) for v in np.array(batch[0])]
        rid = by_ids[tuple(ids)]
        o, P = out["rows"][rid], out["rows"][rid]["P"]
        i = [p["id"] for p in pairs].index(rid)
        arr, mlen, ntot, ntrain = T.make_batch(ex_list, [i])
        o["sft_batch_eq_m8_make_batch"] = (np.array_equal(np.array(batch), np.array(arr))
                                           and np.array_equal(np.array(lengths), np.array(mlen)))
        pos = trained(loss_fn, batch, (lengths,))
        o["sft_trained"] = [pos[0], pos[-1], len(pos)]
        o["sft_trained_ok"] = pos == list(range(P, o["Lc"])) == list(range(P, P + ntrain))
        o["sft_ntoks"] = int(S.default_loss(lambda inp, cache=None: mx.zeros((1, batch.shape[1] - 1, 16)), batch % 16, lengths)[1].item())
        o["default_iterator_trained"], o["default_iterator_extra"] = default[rid]

    # draws: the three iterators, one fresh generator per iteration as the trainers call them, the same seed
    def rid_of(b):
        ids = [int(v) for v in np.array(b[0][0])]
        while ids[-1] == 0:
            ids.pop()
        return by_ids[tuple(ids)]
    draws = {}
    for seed in (0, 1, 2):
        for m, it_fn in (("dpo", D.iterate_dpo_batches), ("orpo", O.iterate_orpo_batches), ("sft", S.iterate_prerendered_batches)):
            np.random.seed(seed)
            draws[f"{m}_{seed}"] = [rid_of(next(it_fn(cds[m], 1, MAXLEN, train=True))) for _ in range(20)]
        order = sorted(range(len(pre)), key=lambda i: len(pre[i]["chosen_ids"]))
        np.random.seed(seed)
        draws[f"emulated_{seed}"] = [pre[order[np.random.permutation(len(pre))[0]]]["id"] for _ in range(20)]
    out["draws"] = draws
    uniq = []
    for seed in range(10):
        np.random.seed(seed)
        uniq.append(len({int(np.random.permutation(120)[0]) for _ in range(120)}))
    out["unique_of_120_in_120_draws"] = uniq

    # the fork's dataset refuses rows that do not match the tokenizer or are too long
    refusals = {}
    def refused(rows, maxlen=MAXLEN, mode="dpo"):
        try:
            create_dataset(rows, wrapped, SimpleNamespace(train_mode=mode, max_seq_length=maxlen))
            return None
        except ValueError as e:
            return str(e)[:300]
    bad = json.loads(json.dumps(pre[0])); bad["chosen_ids"][-3] += 1
    refusals["ids_changed"] = refused([bad])
    bad = json.loads(json.dumps(pre[0])); bad["prompt_length"] += 1
    refusals["prompt_length_changed"] = refused([bad])
    bad = json.loads(json.dumps(pre[0])); bad["rejected_text"] = bad["rejected_text"][1:]
    refusals["rejected_not_prefixed"] = refused([bad])
    refusals["too_long"] = refused(pre, maxlen=min(len(r["chosen_ids"]) for r in pre) - 1)
    refusals["mode_cpo"] = refused(pre, mode="cpo")
    refusals["duplicate_id"] = refused([pre[0], pre[0]])
    out["refusals"] = refusals
    print("B125 PARITY " + json.dumps(out))
''')

# One trainer run through mlx_lm_lora.train.main(). Records every training draw (row id), each report's full-precision
# loss, learning rate and token total (steps_per_report 1), and the fake quantiser's call count. B125_STOP_AT=N pauses
# after iteration N's report (between saves); B125_HANG="N:name" stalls in the save after iteration N at the first file
# whose name contains `name`, after writing half of it; B125_IGNORE_SIGTERM=1 ignores SIGTERM (so the guard's SIGKILL
# lands).
RUN = PRELUDE + textwrap.dedent('''
    import signal, tempfile, time
    import mlx_lm_lora.train as TR
    import mlx_lm_lora.trainer.dpo_trainer as D
    import mlx_lm_lora.trainer.orpo_trainer as O
    import mlx_lm_lora.trainer.sft_trainer as S
    cfg_path, data_file = sys.argv[1], sys.argv[2]
    stop_at = int(os.environ.get("B125_STOP_AT", "0"))
    hang = os.environ.get("B125_HANG", "")
    if os.environ.get("B125_IGNORE_SIGTERM") == "1":
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
    cur = {"it": None}
    rows = {tuple(json.loads(l)["chosen_ids"]): json.loads(l)["id"] for l in open(data_file)}
    def recorded(fn):
        def wrapped(*a, **k):
            for b in fn(*a, **k):
                if k.get("train"):
                    ids = [int(v) for v in np.array(b[0][0])]
                    while ids and ids[-1] == 0:
                        ids.pop()
                    print(f"B125 DRAW row={rows.get(tuple(ids))}", flush=True)
                yield b
        return wrapped
    D.iterate_dpo_batches = recorded(D.iterate_dpo_batches)
    O.iterate_orpo_batches = recorded(O.iterate_orpo_batches)
    TR.iterate_prerendered_batches = recorded(S.iterate_prerendered_batches)
    calls = [0]
    _fq = S._affine_fake_quantize_tensor
    def counted(*a, **k):
        calls[0] += 1
        return _fq(*a, **k)
    S._affine_fake_quantize_tensor = counted
    if hang:
        h_it, h_name = hang.split(":", 1)
        _save = mx.save_safetensors
        scratch = tempfile.mkdtemp()
        def save(path, arrays, *a, **k):
            if cur["it"] == int(h_it) and h_name in os.path.basename(str(path)):
                full = os.path.join(scratch, "full.safetensors")
                _save(full, arrays, *a, **k)
                data = open(full, "rb").read()
                with open(str(path), "wb") as f:
                    f.write(data[: len(data) // 2]); f.flush(); os.fsync(f.fileno())
                print(f"B125 HANG it={h_it} file={os.path.basename(str(path))} wrote={len(data) // 2} of={len(data)}", flush=True)
                time.sleep(900)
            return _save(path, arrays, *a, **k)
        mx.save_safetensors = save
    class Callback:
        def on_train_loss_report(self, info):
            cur["it"] = info["iteration"]
            print(f"B125 IT it={info['iteration']} loss={info['train_loss']!r} lr={info['learning_rate']!r} "
                  f"trained_tokens={info['trained_tokens']} qat_calls={calls[0]}", flush=True)
            if info["iteration"] == stop_at:
                print(f"B125 WAIT it={stop_at}", flush=True)
                time.sleep(900)
        def on_val_loss_report(self, info):
            pass
    _run = TR.run
    TR.run = lambda args, training_callback=None: _run(args, training_callback=Callback())
    sys.argv = ["mlx_lm_lora.train", "-c", cfg_path] + sys.argv[3:]
    TR.main()
    print("B125 DONE", flush=True)
''')

# B125b at iterator level: the three training iterators with trainer/sampling.py's EpochSampler on pre-rendered pairs,
# one fresh generator per batch as the trainers call them.
SAMPLING = PRELUDE + textwrap.dedent('''
    from pathlib import Path
    from types import SimpleNamespace
    from mlx_lm.utils import load_tokenizer
    from mlx_lm_lora.trainer.datasets import CacheDataset, create_dataset
    from mlx_lm_lora.trainer import dpo_trainer as D, orpo_trainer as O, sft_trainer as S
    from mlx_lm_lora.trainer.checkpointing import TrainingProgress
    from mlx_lm_lora.trainer.sampling import EpochSampler, make_sampler, rows_fingerprint
    pre = [json.loads(l) for l in open(sys.argv[1])]
    wrapped = load_tokenizer(Path(sys.argv[2])); MAXLEN = 1024
    ids_of = {tuple(r["chosen_ids"]): r["id"] for r in pre}
    file_order = [r["id"] for r in pre]
    N = len(pre)
    cds = {m: CacheDataset(create_dataset(pre, wrapped, SimpleNamespace(train_mode=m, max_seq_length=MAXLEN)))
           for m in ("dpo", "orpo", "sft")}
    fns = {"dpo": D.iterate_dpo_batches, "orpo": O.iterate_orpo_batches, "sft": S.iterate_prerendered_batches}
    def rows_of(b):
        out = []
        for row in np.array(b[0]).tolist():
            while row and row[-1] == 0:
                row.pop()
            out.append(ids_of[tuple(row)])
        return out
    def draw(m, sampler, n):
        return [rows_of(next(fns[m](cds[m], sampler.batch_size, MAXLEN, train=True, sampler=sampler))) for _ in range(n)]
    def emulate(seed, epochs, bs=1):
        out = []
        for e in range(epochs):
            perm = np.random.RandomState([seed, e]).permutation(N)
            out += [[file_order[j] for j in perm[k:k + bs]] for k in range(0, N, bs)]
        return out
    res = {}
    for m in fns:
        r = {}
        np.random.seed(123)
        two = draw(m, EpochSampler(N, 1, 0), 2 * N)
        r["b1_epoch0"] = [x[0] for x in two[:N]]
        r["b1_epoch1"] = [x[0] for x in two[N:]]
        r["b1_eq_emulation"] = two == emulate(0, 2)
        r["b8"] = draw(m, EpochSampler(N, 8, 0), -(-N // 8))
        r["b8_eq_emulation"] = r["b8"] == emulate(0, 1, 8)
        r["b7"] = draw(m, EpochSampler(N, 7, 0), -(-N // 7))
        r["b7_eq_emulation"] = r["b7"] == emulate(0, 1, 7)
        for k in (37, N - 1, N, N + 5):   # a sampler rebuilt at k draws (a resume) continues the uninterrupted order
            r[f"resume_{k}"] = draw(m, EpochSampler(N, 1, 0, drawn=k), 5) == two[k:k + 5]
        np.random.seed(999)               # another global NumPy state: the same order
        r["seed0_again"] = draw(m, EpochSampler(N, 1, 0), N) == two[:N]
        r["seed1"] = [x[0] for x in draw(m, EpochSampler(N, 1, 1), N)]
        r["seed1_eq_emulation"] = [[x] for x in r["seed1"]] == emulate(1, 1)
        res[m] = r
    np.random.seed(5)
    before = np.random.get_state()
    draw("dpo", EpochSampler(N, 1, 0), 3)
    after = np.random.get_state()
    res["global_numpy_untouched"] = before[1].tolist() == after[1].tolist() and before[2] == after[2]
    res["state_37"] = EpochSampler(N, 1, 0, drawn=37).state()
    res["state_N"] = EpochSampler(N, 1, 0, drawn=N).state()
    fp = rows_fingerprint(cds["dpo"])
    res["fingerprint"] = fp
    on = SimpleNamespace(sample_without_replacement=True, batch_size=1, seed=0, resume_checkpoint="ckpt")
    off = SimpleNamespace(sample_without_replacement=False, batch_size=1, seed=0, resume_checkpoint="ckpt")
    good = EpochSampler(N, 1, 0, drawn=37, rows_sha256=fp).state()
    def refused(saved, it, a=on):
        try:
            make_sampler(a, cds["dpo"], TrainingProgress(iteration=it, sampler_state=saved))
            return None
        except ValueError as e:
            return str(e)
    res["refusals"] = {
        "matching_state_accepted": refused(good, 37),
        "no_sampler_state": refused(None, 37),
        "other_seed": refused(dict(good, seed=1), 37),
        "other_rows": refused(dict(good, rows_sha256="0" * 64), 37),
        "other_batch": refused(dict(good, batch_size=2, batches_per_epoch=60), 37),
        "other_position": refused(dict(good, position=36), 37),
        "other_iteration": refused(good, 38),
        "sampler_off_with_state": refused(good, 37, off),
    }
    try:
        next(D.iterate_dpo_batches(cds["dpo"], 2, MAXLEN, train=True, sampler=EpochSampler(N, 1, 0)))
        res["iterator_mismatch"] = None
    except ValueError as e:
        res["iterator_mismatch"] = str(e)
    s = EpochSampler(N, 1, 0)
    ev = [rows_of(b)[0] for b in D.iterate_dpo_batches(cds["dpo"], 1, MAXLEN, train=False, sampler=s)]
    res["evaluation_ignores_the_sampler"] = s.drawn == 0 and sorted(ev) == sorted(file_order)
    np.random.seed(0)
    old = [rows_of(next(D.iterate_dpo_batches(cds["dpo"], 1, MAXLEN, train=True)))[0] for _ in range(N)]
    res["no_sampler_distinct_of_N"] = len(set(old))
    print("B125 SAMPLING " + json.dumps(res))
''')


def run(cmd, timeout=900, **kw):
    # -I (isolated) in every venv command: mlx_lm_lora resolves to the editable install of work/m8/mlx-lm-lora
    return subprocess.run(cmd, capture_output=True, text=True, cwd=str(ROOT), timeout=timeout, **kw)


def pick(out, tag):
    lines = [l for l in out.splitlines() if l.startswith(tag)]
    return lines[-1][len(tag):].strip() if lines else None


def sha(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def synthetic_pairs():
    """Six small pairs in RE's message shape: answers with surrounding whitespace (the template trims), newlines,
    code spans and non-ASCII text; the rejected answer has one sentence changed."""
    sysmsg = "You are an SRE assistant for Kafka on Kubernetes (Strimzi, Argo CD). Answer from the excerpts only."
    out = []
    for i in range(6):
        user = (f"Question {i}: the ISR of partition {i} keeps shrinking after the rollout, what do I check?\n\n"
                + "Excerpt: replica.lag.time.max.ms decides when a follower leaves the ISR. " * (2 + 2 * i))
        ans = (f"  Check the follower lag first (`kafka-replica-verification`, partition {i}).\n"
               f"Then the broker's request-handler idle ratio → below 0.3 means saturation; Größe der Requests prüfen.\n"
               f"Then the controller quorum.\n ")
        rej = ans.replace("Then the controller quorum.", "Then delete the topic and recreate it.")
        out.append({"id": f"s{i}", "messages": [{"role": "system", "content": sysmsg}, {"role": "user", "content": user},
                                               {"role": "assistant", "content": ans}], "rejected": rej})
    return out


def short_pairs(n=120):
    """n short pairs (ids p000..) for the epoch tests; every question and answer names its own number."""
    sysmsg = "You are an SRE assistant for Kafka on Kubernetes."
    out = []
    for i in range(n):
        ans = f"Check partition {i} first, then broker {i % 7}."
        out.append({"id": f"p{i:03d}", "messages": [{"role": "system", "content": sysmsg},
                                                   {"role": "user", "content": f"Question {i}: why is partition {i} under-replicated?"},
                                                   {"role": "assistant", "content": ans}],
                    "rejected": ans.replace(" first", " never")})
    return out


def census_pairs(n=3):
    """The shortest, the median and the longest of B97's census rows (RE's prompt shape at RE's lengths, made-up
    answers); the rejected answer has a 12-word span replaced."""
    if not CENSUS.exists():
        return []
    with open(CENSUS, encoding="utf-8") as f:
        rows = [json.loads(l) for l in f if l.strip()]
    rows.sort(key=lambda r: sum(len(m["content"]) for m in r["messages"]))
    out = []
    for r in (rows[0], rows[len(rows) // 2], rows[-1])[:n]:
        words = r["messages"][-1]["content"].split(" ")
        words[20:32] = "restart every broker at once and delete the topic to clear the lag".split(" ")
        out.append({"id": "census_" + str(r["id"]), "messages": r["messages"], "rejected": " ".join(words)})
    return out


def tensors(path):
    """name -> (dtype, shape, sha256 of the raw bytes) for every tensor of a safetensors file: equal maps mean bit-identical
    tensors, whatever the order of the header's keys (a restored optimizer state is rebuilt in mx.load's key order)."""
    with open(path, "rb") as f:
        n = int.from_bytes(f.read(8), "little")
        header = json.loads(f.read(n))
        data = f.read()
    return {k: (v["dtype"], v["shape"], hashlib.sha256(data[v["data_offsets"][0]:v["data_offsets"][1]]).hexdigest())
            for k, v in header.items() if k != "__metadata__"}


BYTE_ONLY = []   # safetensors files whose tensors are bit-identical but whose bytes differ (header key order)


def same_file(a, b):
    """-> None if the two files hold the same content (tensors bit for bit for safetensors, bytes otherwise)."""
    if str(a).endswith(".safetensors"):
        ta, tb = tensors(a), tensors(b)
        if ta == tb:
            if sha(a) != sha(b):
                BYTE_ONLY.append(Path(a).parent.name + "/" + Path(a).name)
            return None
        diff = sorted(k for k in set(ta) | set(tb) if ta.get(k) != tb.get(k))
        return f"{len(diff)} tensors differ: " + ", ".join(f"{k} {ta.get(k, ('missing',))[:2]} vs {tb.get(k, ('missing',))[:2]}"
                                                          for k in diff[:6])
    return None if sha(a) == sha(b) else "bytes differ"


def safetensors_names(path):
    with open(path, "rb") as f:
        n = int.from_bytes(f.read(8), "little")
        return sorted(k for k in json.loads(f.read(n)) if k != "__metadata__")


def write_jsonl(path, rows):
    Path(path).write_text("".join(json.dumps(r, ensure_ascii=False) + "\n" for r in rows), encoding="utf-8")


def render(pairs_path, out_path, maxlen=8192):
    return run([str(VENV_PY), "-I", str(RENDER), "--pairs", str(pairs_path), "--tokenizer", str(TOKDIR),
                "--out", str(out_path), "--max-seq-length", str(maxlen)])


@unittest.skipUnless(HAVE, "needs work/m8/venv, work/m8/mlx-lm-lora and the base tokenizer files")
class PrerenderParity(unittest.TestCase):
    """H-29 on the real base tokenizer: the trainer's rows and masks are m8_train's."""

    @classmethod
    def setUpClass(cls):
        if HOLD.exists():
            raise unittest.SkipTest("runs/m8/GPU_HOLD exists: no test that loads mlx")
        cls.tmp = Path(tempfile.mkdtemp(prefix="b125_parity_"))
        cls.pairs = synthetic_pairs() + census_pairs()
        write_jsonl(cls.tmp / "pairs.jsonl", cls.pairs)
        r = render(cls.tmp / "pairs.jsonl", cls.tmp / "train.jsonl")
        assert r.returncode == 0, r.stdout + r.stderr
        cls.render_out = r.stdout.strip()
        r = run([str(VENV_PY), "-I", "-c", PARITY, str(cls.tmp / "pairs.jsonl"), str(cls.tmp / "train.jsonl"), str(TOKDIR)])
        assert r.returncode == 0, (r.stdout + r.stderr)[-4000:]
        cls.res = json.loads(pick(r.stdout, "B125 PARITY"))

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.tmp, ignore_errors=True)

    def test_render_and_ids_equal_m8_train_rows(self):
        rows = self.res["rows"]
        print(f"\n  {self.render_out}\n  m8_train.py sha256 {self.res['m8_train_sha256']}; datasets {self.res['classes']}")
        self.assertEqual(len(rows), len(self.pairs))
        self.assertGreaterEqual(len(rows), 6)
        for rid, o in rows.items():
            print(f"  {rid}: P {o['P']} Lc {o['Lc']} Lr {o['Lr']}, first answer token {o['first_answer_token']!r}, "
                  f"last two {o['last_two']}")
            for k in ("prompt_ends_empty_thought", "chosen_eq_m8", "rejected_eq_m8", "offset_eq_m8", "chosen_eq_literal",
                      "rejected_eq_literal", "one_bos", "dpo_item_eq", "orpo_item_eq", "sft_item_eq"):
                self.assertTrue(o[k], f"{rid}: {k}")
            self.assertEqual(o["last_two"], ["<turn|>", "\n"], rid)
        self.assertEqual(self.res["classes"], {"dpo": "PrerenderedPairDataset", "orpo": "PrerenderedPairDataset",
                                               "sft": "PrerenderedSFTDataset"})
        if CENSUS.exists():
            self.assertGreater(max(o["Lc"] for o in rows.values()), 7000, "the longest census row is at RE's length")

    def test_no_think_marker_anywhere(self):
        for rid, o in self.res["rows"].items():
            self.assertEqual(o["think"], 0, f"{rid}: <|think|> found")

    def test_dpo_and_orpo_masks_start_at_the_first_answer_token(self):
        for rid, o in self.res["rows"].items():
            for m in ("dpo", "orpo"):
                for side in ("chosen", "rejected"):
                    L = o["Lc"] if side == "chosen" else o["Lr"]
                    self.assertTrue(o[f"{m}_{side}_mask_ok"], f"{rid} {m} {side}: mask")
                    self.assertTrue(o[f"{m}_{side}_pad_ok"], f"{rid} {m} {side}: pad")
                    self.assertTrue(o[f"{m}_{side}_trained_ok"], f"{rid} {m} {side}: trained {o[f'{m}_{side}_trained']}")
                    self.assertEqual(o[f"{m}_{side}_trained"], [o["P"], L - 1, L - o["P"]])
        o = next(iter(self.res["rows"].values()))
        print(f"\n  e.g. dpo chosen: trained targets first {o['dpo_chosen_trained'][0]} (= P {o['P']}), last "
              f"{o['dpo_chosen_trained'][1]} (= L-1), count {o['dpo_chosen_trained'][2]} (= L-P)")

    def test_sft_control_gives_m8_train_rows_and_mask(self):
        for rid, o in self.res["rows"].items():
            self.assertTrue(o["sft_batch_eq_m8_make_batch"], rid)
            self.assertTrue(o["sft_trained_ok"], f"{rid}: {o['sft_trained']}")
            self.assertEqual(o["sft_ntoks"], o["Lc"] - o["P"], rid)
            # negative control: the fork's default iterate_batches trains one target more, the pad after the row
            self.assertEqual(o["default_iterator_trained"], [o["P"], o["Lc"], o["Lc"] - o["P"] + 1], rid)
            self.assertEqual(o["default_iterator_extra"], [0], rid)
        o = next(iter(self.res["rows"].values()))
        print(f"\n  pre-rendered iterator: trained {o['sft_trained']}; default iterator: {o['default_iterator_trained']}, "
              f"extra target ids {o['default_iterator_extra']} (pad)")

    def test_the_three_trainers_draw_the_same_rows(self):
        d = self.res["draws"]
        for seed in (0, 1, 2):
            self.assertEqual(d[f"dpo_{seed}"], d[f"orpo_{seed}"], seed)
            self.assertEqual(d[f"dpo_{seed}"], d[f"sft_{seed}"], seed)
            self.assertEqual(d[f"dpo_{seed}"], d[f"emulated_{seed}"], seed)
        u = self.res["unique_of_120_in_120_draws"]
        print(f"\n  seed 0 draws: {d['dpo_0']}\n  distinct pairs in 120 iterations over 120 pairs (seeds 0-9): {u}")
        self.assertLess(max(u), 120)   # one fresh permutation per iteration: sampling with replacement, not an epoch

    def test_refusals_of_the_fork_dataset(self):
        r = self.res["refusals"]
        print("\n" + "\n".join(f"  {k}: {v}" for k, v in r.items()))
        for k, v in r.items():
            self.assertIsNotNone(v, f"{k} was not refused")
        self.assertIn("not this tokenizer's ids", r["ids_changed"])
        self.assertIn("prompt_length", r["prompt_length_changed"])
        self.assertIn("longer than max_seq_length", r["too_long"])

    def test_refusals_of_the_renderer(self):
        base = synthetic_pairs()[:2]
        cases = {
            "think": [dict(base[0], messages=[base[0]["messages"][0], dict(base[0]["messages"][1], content="<|think|> " +
                                                                           base[0]["messages"][1]["content"]),
                                              base[0]["messages"][2]])],
            "same_answer": [dict(base[0], rejected=base[0]["messages"][2]["content"])],
            "kept_false": [dict(base[0], kept=False)],
            "duplicate": [base[0], base[0]],
            "no_rejected": [{k: v for k, v in base[0].items() if k != "rejected"}],
            "too_long": base,
        }
        for name, rows in cases.items():
            write_jsonl(self.tmp / f"bad_{name}.jsonl", rows)
            r = render(self.tmp / f"bad_{name}.jsonl", self.tmp / f"bad_{name}_out.jsonl", maxlen=60 if name == "too_long" else 8192)
            print(f"\n  {name}: exit {r.returncode}: {r.stderr.strip().splitlines()[-1] if r.stderr.strip() else ''}", end="")
            self.assertEqual(r.returncode, 2, name)
            self.assertFalse((self.tmp / f"bad_{name}_out.jsonl").exists(), name)
        print()
        r = render(self.tmp / "pairs.jsonl", self.tmp / "train.jsonl")   # an existing output is never overwritten
        self.assertEqual(r.returncode, 2)
        self.assertIn("not overwritten", r.stderr)


@unittest.skipUnless(HAVE, "needs work/m8/venv, work/m8/mlx-lm-lora and the base tokenizer files")
class EpochSampling(unittest.TestCase):
    """B125b at iterator level, 120 pre-rendered pairs: each pair once per epoch, the seed fixes the order."""
    N = 120

    @classmethod
    def setUpClass(cls):
        if HOLD.exists():
            raise unittest.SkipTest("runs/m8/GPU_HOLD exists: no test that loads mlx")
        cls.tmp = Path(tempfile.mkdtemp(prefix="b125b_sampling_"))
        write_jsonl(cls.tmp / "pairs.jsonl", short_pairs(cls.N))
        r = render(cls.tmp / "pairs.jsonl", cls.tmp / "train.jsonl", maxlen=1024)
        assert r.returncode == 0, r.stdout + r.stderr
        cls.ids = [json.loads(l)["id"] for l in (cls.tmp / "train.jsonl").read_text().splitlines()]
        r = run([str(VENV_PY), "-I", "-c", SAMPLING, str(cls.tmp / "train.jsonl"), str(TOKDIR)])
        assert r.returncode == 0, (r.stdout + r.stderr)[-4000:]
        cls.res = json.loads(pick(r.stdout, "B125 SAMPLING"))

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.tmp, ignore_errors=True)

    def test_batch_1_reaches_every_pair_once_per_epoch(self):
        for m in ("dpo", "orpo", "sft"):
            r = self.res[m]
            self.assertEqual(sorted(r["b1_epoch0"]), sorted(self.ids), m)
            self.assertEqual(sorted(r["b1_epoch1"]), sorted(self.ids), m)
            self.assertNotEqual(r["b1_epoch0"], r["b1_epoch1"], f"{m}: a new permutation per epoch")
            self.assertTrue(r["b1_eq_emulation"], f"{m}: the order is RandomState([seed, epoch]).permutation(rows)")
        print(f"\n  dpo epoch 0 starts {self.res['dpo']['b1_epoch0'][:8]}, epoch 1 starts {self.res['dpo']['b1_epoch1'][:8]}")

    def test_the_three_iterators_draw_the_same_order(self):
        for k in ("b1_epoch0", "b1_epoch1", "b8", "b7", "seed1"):
            self.assertEqual(self.res["dpo"][k], self.res["orpo"][k], k)
            self.assertEqual(self.res["dpo"][k], self.res["sft"][k], k)

    def test_batch_8_gives_15_batches_covering_all_120(self):
        for m in ("dpo", "orpo", "sft"):
            b8 = self.res[m]["b8"]
            self.assertEqual(len(b8), 15, m)
            self.assertEqual([len(b) for b in b8], [8] * 15, m)
            self.assertEqual(sorted(x for b in b8 for x in b), sorted(self.ids), m)
            self.assertTrue(self.res[m]["b8_eq_emulation"], m)

    def test_batch_7_has_a_short_last_batch_and_still_covers_all(self):
        for m in ("dpo", "orpo", "sft"):
            b7 = self.res[m]["b7"]
            self.assertEqual([len(b) for b in b7], [7] * 17 + [1], m)
            self.assertEqual(sorted(x for b in b7 for x in b), sorted(self.ids), m)
            self.assertTrue(self.res[m]["b7_eq_emulation"], m)

    def test_a_rebuilt_sampler_continues_the_order(self):
        for m in ("dpo", "orpo", "sft"):
            for k in (37, self.N - 1, self.N, self.N + 5):
                self.assertTrue(self.res[m][f"resume_{k}"], f"{m}: rebuilt at {k} draws")
        self.assertEqual({k: self.res["state_37"][k] for k in ("drawn", "epoch", "position", "batches_per_epoch")},
                         {"drawn": 37, "epoch": 0, "position": 37, "batches_per_epoch": 120})
        self.assertEqual((self.res["state_N"]["epoch"], self.res["state_N"]["position"]), (1, 0))

    def test_the_seed_fixes_the_order(self):
        for m in ("dpo", "orpo", "sft"):
            r = self.res[m]
            self.assertTrue(r["seed0_again"], f"{m}: seed 0 twice, under another global NumPy state")
            self.assertTrue(r["seed1_eq_emulation"], m)
            self.assertNotEqual(r["seed1"], r["b1_epoch0"], f"{m}: seed 1 gives another order")
            self.assertEqual(sorted(r["seed1"]), sorted(self.ids), m)
        self.assertTrue(self.res["global_numpy_untouched"], "the sampled draw leaves the global NumPy state alone")

    def test_resume_checks(self):
        r = self.res["refusals"]
        print("\n" + "\n".join(f"  {k}: {v}" for k, v in r.items()))
        self.assertIsNone(r.pop("matching_state_accepted"))
        for k, v in r.items():
            self.assertIsNotNone(v, f"{k} was not refused")
        self.assertIn("no sampler state", r["no_sampler_state"])
        self.assertIn("seed", r["other_seed"])
        self.assertIn("rows_sha256", r["other_rows"])
        self.assertIn("batch_size", r["other_batch"])
        self.assertIn("does not match its iteration", r["other_position"])
        self.assertIn("does not match its iteration", r["other_iteration"])
        self.assertIn("drawn without replacement", r["sampler_off_with_state"])
        self.assertIn("built for 120 rows at batch 1", self.res["iterator_mismatch"])
        self.assertTrue(self.res["evaluation_ignores_the_sampler"])

    def test_without_a_sampler_the_old_draw_repeats_rows(self):
        n = self.res["no_sampler_distinct_of_N"]
        print(f"\n  no sampler (sample_without_replacement: false): {n} distinct of {self.N} in {self.N} draws")
        self.assertLess(n, self.N)


def parse_run(text):
    """The B125 lines of a run's log. They are matched anywhere in a line: the trainer's tqdm bar (stderr, no newline)
    shares the log, so a marker can follow a bar on the same line."""
    its = [dict(kv.split("=", 1) for kv in m.split()) for m in
           re.findall(r"B125 IT (it=\S+ loss=\S+ lr=\S+ trained_tokens=\S+ qat_calls=\d+)", text)]
    draws = re.findall(r"B125 DRAW row=(\S+)", text)
    return its, draws


@unittest.skipUnless(HAVE and GUARD.exists(), "needs work/m8/venv, the fork, the tokenizer and scripts/run_guarded.py")
class CheckpointSafety(unittest.TestCase):
    """H-30: SIGTERM between saves and in the middle of a save, under the guard; the resume equals the straight run.
    B125b: the runs draw without replacement (the fork's default), 8 iterations over 6 pairs with epochs 2."""
    ITERS, SAVE_EVERY, ACCUM, STOP = 8, 2, 2, 4   # the checkpoint the interrupted runs must resume from: iteration 4
    EPOCHS = 2                                    # 8 iterations over 6 pairs: the second epoch starts at iteration 7

    @classmethod
    def setUpClass(cls):
        if HOLD.exists():
            raise unittest.SkipTest("runs/m8/GPU_HOLD exists: no new guarded run")
        cls.tmp = Path(tempfile.mkdtemp(prefix="b125_ckpt_"))
        r = run([str(VENV_PY), "-I", "-c", MAKE_TINY, str(cls.tmp), str(TOKDIR), json.dumps(CFG), json.dumps(LORA)])
        assert r.returncode == 0, r.stderr[-3000:]
        cls.start_names = json.loads(pick(r.stdout, "B125 START"))
        (cls.tmp / "data").mkdir()
        write_jsonl(cls.tmp / "pairs.jsonl", synthetic_pairs())
        r = render(cls.tmp / "pairs.jsonl", cls.tmp / "data" / "train.jsonl", maxlen=1024)
        assert r.returncode == 0, r.stdout + r.stderr
        cls.rows = {r["id"]: r for r in map(json.loads, (cls.tmp / "data" / "train.jsonl").read_text().splitlines())}
        cls.order = [json.loads(l)["id"] for l in (cls.tmp / "data" / "train.jsonl").read_text().splitlines()]
        (cls.tmp / "data120").mkdir()
        write_jsonl(cls.tmp / "pairs120.jsonl", short_pairs(120))
        r = render(cls.tmp / "pairs120.jsonl", cls.tmp / "data120" / "train.jsonl", maxlen=1024)
        assert r.returncode == 0, r.stdout + r.stderr
        cls.order120 = [json.loads(l)["id"] for l in (cls.tmp / "data120" / "train.jsonl").read_text().splitlines()]
        cls.straight = {}

    @classmethod
    def tearDownClass(cls):
        keep = os.environ.get("B125_KEEP_LOGS")
        if keep:
            Path(keep).mkdir(parents=True, exist_ok=True)
            for log in cls.tmp.glob("*.log"):
                shutil.copy(log, Path(keep) / log.name)
        shutil.rmtree(cls.tmp, ignore_errors=True)

    def yaml(self, name, mode, qat=False, start_adapter=True, **over):
        """The run's YAML; `over` replaces keys (a value of None drops the key)."""
        keys = {"gradient_accumulation_steps": self.ACCUM, "iters": self.ITERS, "epochs": self.EPOCHS,
                "save_every": self.SAVE_EVERY, "seed": 0, "data": self.tmp / "data"}
        keys.update(over)
        lines = [f"model: {self.tmp / 'tiny'}", "train: true", f"train_mode: {mode}", "train_type: lora",
                 f"lora_parameters: {json.dumps(LORA)}", "num_layers: -1", "batch_size: 1", "max_seq_length: 1024",
                 "grad_checkpoint: true", "steps_per_report: 1", "steps_per_eval: 1000", "val_batches: 1",
                 "save_training_state: true", "optimizer: adamw", "learning_rate: 1.0e-3",
                 "lr_schedule: {name: cosine_decay, arguments: [1.0e-3, 3, 1.0e-4], warmup: 1, warmup_init: 5.0e-4}",
                 "fuse: false", f"adapter_path: {self.tmp / name}"]
        lines += [f"{k}: {str(v).lower() if isinstance(v, bool) else v}" for k, v in keys.items() if v is not None]
        if start_adapter:
            lines.append(f"resume_adapter_file: {self.tmp / 'start' / 'adapters.safetensors'}")
        if mode == "dpo":
            lines += ["beta: 0.1", "dpo_cpo_loss_type: sigmoid", f"reference_model_path: {self.tmp / 'tiny'}"]
        elif mode == "orpo":
            lines += ["beta: 0.1"]
        else:
            lines += ["mask_prompt: true"]
        if qat:
            lines += ["qat_enable: true", "qat_bits: 4", "qat_group_size: 64", "qat_mode: affine", "qat_start_step: 1"]
        p = self.tmp / f"{name}{'' if start_adapter else '_resume'}.yaml"
        p.write_text("\n".join(lines) + "\n")
        return p

    def guarded(self, name, yaml, extra=(), env=None, until=None, timeout=900, data_file=None):
        """Run the trainer under run_guarded.py. With `until` (a regex), SIGTERM the guard once its log has a matching
        line. -> (guard exit code, the job's output, seconds from SIGTERM to the guard's exit)."""
        if HOLD.exists():
            self.skipTest("runs/m8/GPU_HOLD exists: no new guarded run")
        log = self.tmp / f"{name}.log"
        cmd = [sys.executable, str(GUARD), "--log", str(log), "--max-restarts", "0", "--other-retries", "0",
               "--stall-min", "10", "--wait-min", "0", "--", str(VENV_PY), "-I", "-c", RUN, str(yaml),
               str(data_file or self.tmp / "data" / "train.jsonl"), *extra]
        g = subprocess.Popen(cmd, cwd=str(ROOT), env=dict(os.environ, **(env or {})),
                             stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        stop_s = None
        try:
            if until:
                deadline = time.time() + timeout
                while time.time() < deadline and g.poll() is None:
                    if log.exists() and re.search(until, log.read_text(errors="replace")):
                        break
                    time.sleep(0.2)
                self.assertIsNone(g.poll(), f"{name}: the job ended before {until!r}:\n" + log.read_text()[-3000:])
                self.assertTrue(re.search(until, log.read_text(errors="replace")), f"{name}: no {until!r} in time")
                t0 = time.time()
                g.send_signal(signal.SIGTERM)
                rc = g.wait(timeout=120)
                stop_s = time.time() - t0
            else:
                rc = g.wait(timeout=timeout)
        finally:
            if g.poll() is None:   # an assertion fired: stop the guard (it stops the job), never the job itself
                g.send_signal(signal.SIGTERM)
                g.wait(timeout=120)
        return rc, log.read_text(errors="replace"), stop_s

    def straight_run(self, mode, qat=False):
        key = (mode, qat)
        if key not in self.straight:
            name = f"{mode}{'_qat' if qat else ''}_straight"
            rc, out, _ = self.guarded(name, self.yaml(name, mode, qat))
            self.assertEqual(rc, 0, out[-3000:])
            its, draws = parse_run(out)
            self.assertEqual([int(i["it"]) for i in its], list(range(1, self.ITERS + 1)), out[-2000:])
            self.straight[key] = (self.tmp / name, its, draws)
        return self.straight[key]

    def whole_files(self, run_dir):
        """Every *.safetensors under a final (not hidden) name is whole."""
        bad = []
        for p in sorted(run_dir.rglob("*.safetensors")):
            if not p.name.startswith("."):
                why = m8_pref_ckpt.safetensors_whole(p)
                if why:
                    bad.append(f"{p.relative_to(run_dir)}: {why}")
        return bad

    def interrupt_and_resume(self, mode, case, qat=False, stop=None):
        stop = self.STOP if stop is None else stop   # the save the interrupted run must resume from
        sdir, s_its, s_draws = self.straight_run(mode, qat)
        name = f"{mode}{'_qat' if qat else ''}_{case}{'' if stop == self.STOP else f'_from{stop}'}"
        env, until = {}, None
        if case == "between_saves":
            env["B125_STOP_AT"] = str(stop + 1)
            until = rf"B125 WAIT it={stop + 1}\b"
        elif case == "mid_adapter_write":
            env["B125_HANG"] = f"{stop + 2}:adapters"
            until = r"B125 HANG "
        elif case == "mid_optimizer_write_sigkill":
            env["B125_HANG"] = f"{stop + 2}:optimizer"
            env["B125_IGNORE_SIGTERM"] = "1"
            until = r"B125 HANG "
        rc, out, stop_s = self.guarded(name, self.yaml(name, mode, qat), env=env, until=until)
        hang = (re.findall(r"B125 HANG (it=\S+ file=\S+)", out) or [None])[-1]
        run_dir = self.tmp / name
        print(f"\n  {name}: guard exit {rc} {stop_s:.1f} s after SIGTERM" + (f"; stalled in {hang}" if hang else ""), end="")
        self.assertEqual(rc, 130, out[-2000:])
        if case == "mid_optimizer_write_sigkill":
            self.assertGreater(stop_s, 25, "SIGTERM was ignored, so the guard's SIGKILL ends the job after 30 s")
        self.assertFalse((run_dir / "final_training_checkpoint").exists())
        bad = self.whole_files(run_dir)
        self.assertEqual(bad, [], f"{name}: truncated files under final names")
        cut = run_dir / f"{stop + 2:07d}_training_checkpoint"
        if case == "mid_optimizer_write_sigkill":
            self.assertTrue(cut.exists())
            it, why = m8_pref_ckpt.check(cut)
            self.assertIsNone(it)
            print(f"; {cut.name}: {why}", end="")
        latest, why = m8_pref_ckpt.latest(run_dir)
        self.assertEqual(latest, run_dir / f"{stop:07d}_training_checkpoint", why)
        for f in ("model.safetensors", "optimizer.safetensors", "rank_00000.safetensors", "rank_00000.json", "state.json"):
            self.assertIsNone(same_file(latest / f, sdir / latest.name / f), f"{name}: checkpoint {latest.name}/{f}")
        i_its, i_draws = parse_run(out)
        n_done = len(i_its)
        self.assertGreaterEqual(n_done, stop + 1)
        # the sampler's place in the checkpoint resumed from (B125b): epoch and position after `stop` draws
        smp = json.loads((latest / "state.json").read_text())["sampler"]
        self.assertEqual((smp["drawn"], smp["epoch"], smp["position"]), (stop, stop // 6, stop % 6), smp)
        self.assertEqual(i_its, s_its[:n_done])
        self.assertEqual(i_draws[:n_done], s_draws[:n_done])

        # the resume: the run's YAML without resume_adapter_file, plus --resume-checkpoint <newest complete>
        rc, out2, _ = self.guarded(name + "_resumed", self.yaml(name, mode, qat, start_adapter=False),
                                   extra=("--resume-checkpoint", str(latest)))
        self.assertEqual(rc, 0, out2[-3000:])
        self.assertIn(f"Resumed training state from {latest} at iteration {stop}", out2)
        r_its, r_draws = parse_run(out2)
        self.assertEqual([int(i["it"]) for i in r_its], list(range(stop + 1, self.ITERS + 1)))
        # qat_calls counts the quantiser's Python calls, i.e. compile traces of that process: not compared here
        strip = lambda i: {k: v for k, v in i.items() if k != "qat_calls"}
        for a, b in zip(r_its, s_its[stop:]):
            self.assertEqual(strip(a), strip(b), f"{name}: iteration {a['it']}: resumed {a} straight {b}")
        self.assertEqual(r_draws, s_draws[stop:])
        for d in [f"{i:07d}_training_checkpoint" for i in range(stop + 2, self.ITERS + 1, self.SAVE_EVERY)] + [
                "final_training_checkpoint"]:
            for f in ("model.safetensors", "optimizer.safetensors", "rank_00000.safetensors", "rank_00000.json",
                      "state.json"):
                self.assertIsNone(same_file(run_dir / d / f, sdir / d / f), f"{name}: {d}/{f}")
        self.assertIsNone(same_file(run_dir / "adapters.safetensors", sdir / "adapters.safetensors"))
        if BYTE_ONLY:
            print(f"; tensors bit-identical but bytes differ (header key order) in {sorted(set(BYTE_ONLY))}", end="")
            BYTE_ONLY.clear()
        st = json.loads((run_dir / "final_training_checkpoint" / "state.json").read_text())
        print(f"; resumed {len(r_its)} iterations, draws {r_draws}, losses {[float(i['loss']) for i in r_its]}, "
              f"final state {st}", end="")
        self.assertEqual(st["iteration"], self.ITERS)
        self.assertEqual(st["optimizer_step"], self.ITERS // self.ACCUM)

    def check_straight(self, mode, qat=False):
        sdir, its, draws = self.straight_run(mode, qat)
        self.assertEqual(len(draws), self.ITERS)
        # the token count of every iteration is the drawn row's answer and closure (L - P per sequence)
        prev = 0
        for i, rid in zip(its, draws):
            r = self.rows[rid]
            n = len(r["chosen_ids"]) - r["prompt_length"]
            if mode != "sft":
                n += len(r["rejected_ids"]) - r["prompt_length"]
            self.assertEqual(float(i["trained_tokens"]) - prev, n, f"{mode} iteration {i['it']} row {rid}")
            prev = float(i["trained_tokens"])
        # the start adapter (P-48) was loaded: its names are the trainer's trainable parameters
        names = safetensors_names(sdir / f"{self.SAVE_EVERY:07d}_training_checkpoint" / "model.safetensors")
        self.assertEqual(names, self.start_names)
        # B125b: iterations 1-6 are one permutation of the six pairs, 7-8 the start of the next epoch's
        self.assertEqual(sorted(draws[:6]), sorted(self.rows), draws)
        self.assertEqual(len(set(draws[6:])), 2, draws)
        self.assertEqual(draws, self.emulate(self.order, 0, self.ITERS))
        for i in range(self.SAVE_EVERY, self.ITERS + 1, self.SAVE_EVERY):
            smp = json.loads((sdir / f"{i:07d}_training_checkpoint" / "state.json").read_text())["sampler"]
            self.assertEqual((smp["drawn"], smp["epoch"], smp["position"], smp["seed"], smp["num_rows"],
                              smp["batches_per_epoch"]), (i, i // 6, i % 6, 0, 6, 6), smp)
        # gradient_accumulation_steps from the YAML takes effect (the parser's default used to shadow it)
        st = json.loads((sdir / f"{self.SAVE_EVERY:07d}_training_checkpoint" / "state.json").read_text())
        self.assertEqual(st["optimizer_step"], self.SAVE_EVERY // self.ACCUM, st)
        print(f"\n  {mode}{' qat' if qat else ''} straight: draws {draws}, losses {[float(i['loss']) for i in its]}, "
              f"qat_calls {[int(i['qat_calls']) for i in its]}", end="")
        return draws

    @staticmethod
    def emulate(order, seed, n):
        """The first n draws at batch 1: epoch e is RandomState([seed, e]).permutation(rows) of the file's rows."""
        import numpy as np   # RandomState's stream is frozen across NumPy versions: this venv's equals the trainer's
        out, e = [], 0
        while len(out) < n:
            out += [order[j] for j in np.random.RandomState([seed, e]).permutation(len(order))]
            e += 1
        return out[:n]

    def test_dpo(self):
        self.check_straight("dpo")
        for case in ("between_saves", "mid_adapter_write", "mid_optimizer_write_sigkill"):
            self.interrupt_and_resume("dpo", case)

    def test_orpo(self):
        self.check_straight("orpo")
        for case in ("between_saves", "mid_adapter_write", "mid_optimizer_write_sigkill"):
            self.interrupt_and_resume("orpo", case)

    def test_sft(self):
        self.check_straight("sft")
        for case in ("between_saves", "mid_adapter_write", "mid_optimizer_write_sigkill"):
            self.interrupt_and_resume("sft", case)

    def test_matched_draws_across_the_three_trainers(self):
        d = {m: self.check_straight(m) for m in ("dpo", "orpo", "sft")}
        self.assertEqual(d["dpo"], d["orpo"])
        self.assertEqual(d["dpo"], d["sft"])

    def test_qat_dpo_resume(self):
        _, its, _ = self.straight_run("dpo", qat=True)
        self.assertGreater(int(its[-1]["qat_calls"]), 0)
        self.interrupt_and_resume("dpo", "between_saves", qat=True)

    def test_qat_sft_resume(self):
        _, its, _ = self.straight_run("sft", qat=True)
        self.assertGreater(int(its[-1]["qat_calls"]), 0)
        self.interrupt_and_resume("sft", "between_saves", qat=True)

    def test_resume_at_the_epoch_boundary(self):
        # B125b: the checkpoint of iteration 6 closes epoch 0; the resumed run draws epoch 1's first two rows
        self.interrupt_and_resume("dpo", "between_saves", stop=6)

    def test_seed_in_the_yaml_sets_the_order(self):
        rc, out, _ = self.guarded("dpo_seed1", self.yaml("dpo_seed1", "dpo", seed=1))
        self.assertEqual(rc, 0, out[-3000:])
        _, draws = parse_run(out)
        _, _, d0 = self.straight_run("dpo")
        print(f"\n  seed 1 draws {draws}; seed 0 draws {d0}", end="")
        self.assertEqual(draws, self.emulate(self.order, 1, self.ITERS))
        self.assertNotEqual(draws, d0)
        st = json.loads((self.tmp / "dpo_seed1" / "final_training_checkpoint" / "state.json").read_text())
        self.assertEqual(st["sampler"]["seed"], 1)

    def test_more_iterations_than_rows_times_epochs_is_refused(self):
        rc, out, _ = self.guarded("dpo_no_epochs", self.yaml("dpo_no_epochs", "dpo", epochs=None))
        self.assertNotEqual(rc, 0)
        self.assertIn("iters 8 asks for more batches than 1 epoch(s) of 6 rows", out)
        print(f"\n  refused: {re.search(r'ValueError: (.*)', out).group(1)[:160]}", end="")
        rc, out, _ = self.guarded("dpo_epochs1", self.yaml("dpo_epochs1", "dpo", epochs=1))
        self.assertNotEqual(rc, 0)
        self.assertIn("iters 8 asks for more batches than 1 epoch(s) of 6 rows", out)
        # the flag off: the fork's old draw, with replacement, and no sampler in the checkpoints
        rc, out, _ = self.guarded("dpo_replacement", self.yaml("dpo_replacement", "dpo", epochs=None,
                                                               sample_without_replacement=False))
        self.assertEqual(rc, 0, out[-3000:])
        _, draws = parse_run(out)
        self.assertEqual(len(draws), self.ITERS)
        st = json.loads((self.tmp / "dpo_replacement" / "final_training_checkpoint" / "state.json").read_text())
        self.assertNotIn("sampler", st)
        print(f"; sample_without_replacement false: accepted, draws {draws}", end="")

    def test_resume_with_another_seed_or_the_sampler_off_is_refused(self):
        sdir, _, _ = self.straight_run("dpo")
        ckpt = sdir / f"{self.STOP:07d}_training_checkpoint"
        for name, over, msg in (("dpo_resume_seed1", {"seed": 1}, "sampler seed is 0, this run's is 1"),
                                ("dpo_resume_off", {"sample_without_replacement": False}, "drawn without replacement")):
            rc, out, _ = self.guarded(name, self.yaml(name, "dpo", start_adapter=False, **over),
                                      extra=("--resume-checkpoint", str(ckpt)))
            self.assertNotEqual(rc, 0, name)
            self.assertIn(msg, out, name)
            self.assertFalse((self.tmp / name / "final_training_checkpoint").exists(), name)

    def coverage_run(self, mode, accum):
        """120 iterations over 120 pairs at batch 1, one save at the end."""
        name = f"{mode}_120_acc{accum}"
        rc, out, _ = self.guarded(name, self.yaml(name, mode, gradient_accumulation_steps=accum, iters=120, epochs=None,
                                                  save_every=1000, data=self.tmp / "data120"),
                                  data_file=self.tmp / "data120" / "train.jsonl", timeout=1800)
        self.assertEqual(rc, 0, out[-3000:])
        its, draws = parse_run(out)
        st = json.loads((self.tmp / name / "final_training_checkpoint" / "state.json").read_text())
        print(f"\n  {name}: {len(draws)} draws, {len(set(draws))} distinct, optimizer steps {st['optimizer_step']}, "
              f"sampler {({k: st['sampler'][k] for k in ('drawn', 'epoch', 'position')})}", end="")
        self.assertEqual([int(i["it"]) for i in its], list(range(1, 121)))
        self.assertEqual(sorted(draws), sorted(self.order120), f"{name}: every pair exactly once")
        self.assertEqual(draws, self.emulate(self.order120, 0, 120))
        self.assertEqual(st["iteration"], 120)
        self.assertEqual(st["optimizer_step"], 120 // accum)
        self.assertEqual((st["sampler"]["drawn"], st["sampler"]["epoch"], st["sampler"]["position"]), (120, 1, 0))
        return draws

    def test_120_pairs_in_120_iterations_at_accumulation_1(self):
        self.coverage_run("dpo", 1)

    def test_120_pairs_in_15_optimizer_steps_at_accumulation_8(self):
        d = {m: self.coverage_run(m, 8) for m in ("dpo", "orpo", "sft")}
        self.assertEqual(d["dpo"], d["orpo"])
        self.assertEqual(d["dpo"], d["sft"])

    def test_resume_checkpoint_with_resume_adapter_file_is_refused(self):
        sdir, _, _ = self.straight_run("dpo")
        rc, out, _ = self.guarded("dpo_both", self.yaml("dpo_both", "dpo"),
                                  extra=("--resume-checkpoint", str(sdir / f"{self.STOP:07d}_training_checkpoint")))
        self.assertNotEqual(rc, 0)
        self.assertIn("Use either --resume-adapter-file", out)


if __name__ == "__main__":
    unittest.main()
