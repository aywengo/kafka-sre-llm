---
license: apache-2.0
base_model: aywengo/kafka-sre-gemma4-31b-bf16
base_model_relation: quantized
library_name: gguf
pipeline_tag: text-generation
tags: [kafka, kubernetes, strimzi, argo-cd, sre, retrieval, rag, gemma4, sft, dpo, experimental, gguf, llama.cpp, 8-bit, 4-bit]
language: [en]
---

# kafka-sre-gemma4-31b-gguf: Gemma 4 31B fine-tuned for the kafka-sre-llm retrieval runtime (v5.0.0-preview.2, GGUF Q8_0 and Q4_K_M)

> **Preview. Experimental. Not for unattended use.** v5.0.0-preview.2 is a pre-release; a clean v5.0.0 is reserved for
> the next milestone (W145 (1)). Use answers to find sources; verify each operational recommendation against the source
> and the cluster state before acting. The runtime suggests; it never runs a command. You carry out every step yourself.

**This repository holds two GGUF builds** of the fine-tuned checkpoint `dpo_e2`, for llama.cpp:
`kafka-sre-gemma4-31b-Q8_0.gguf` (8-bit) and `kafka-sre-gemma4-31b-Q4_K_M.gguf` (a 4-bit K-quant mix). Both were
converted from the BF16 weights of [`aywengo/kafka-sre-gemma4-31b-bf16`](https://huggingface.co/aywengo/kafka-sre-gemma4-31b-bf16) at revision `fa831a06` with llama.cpp's `convert_hf_to_gguf.py
--outtype bf16`, then quantized with `llama-quantize`, with no importance matrix (llama.cpp commit `75d911ff`). They
hold the language model only: no vision projector (`mmproj`) file was made. **Both are below P-24's mechanical bound**
(the lower end of the 90 % interval against BF16 must be above −0.05; Q8_0 −0.060, Q4_K_M −0.050; n 100 paired
items) and are published with that miss disclosed (W175). They answered on llama.cpp on an NVIDIA DGX Spark, and the
reference on MLX on Apple Silicon; no llama.cpp control ran, so the serving-path confounder stays for these builds
(section 3.2). The other builds of this release are the NVFP4 build [`aywengo/kafka-sre-gemma4-31b-nvfp4`](https://huggingface.co/aywengo/kafka-sre-gemma4-31b-nvfp4) and the FP8 build [`aywengo/kafka-sre-gemma4-31b-fp8`](https://huggingface.co/aywengo/kafka-sre-gemma4-31b-fp8);
the BF16 and MLX builds are v5.0.0-preview.1's (section 1).

**Every build of this release is below P-24's mechanical bound, and the release is published with every result,
failed bars included** (v5.0.0-preview.1's rule, W144 (4), kept for this release; the Owner's go, W175).
- **P-24** (mechanical all-pass on 100 items paired with BF16; the bound: the lower end of the 90 % interval above
  −0.05): GGUF Q8_0 −0.030 [−0.060, −0.010], GGUF Q4_K_M −0.010 [−0.050, +0.030], NVFP4 −0.010 [−0.050, +0.030], FP8 −0.020 [−0.050, 0.000]. All four are below the bound; for Q4_K_M,
  NVFP4 and FP8 the lower end equals it, and the rule needs it above.
- **The control:** the same BF16 weights served by vLLM on the same machine score 79 of 100, −0.030 [−0.060, −0.010], also below the
  bound, and no quantized build scores below the control (NVFP4 +0.020 [−0.020, +0.060], FP8 +0.010 [−0.020, +0.040]; section 3.2). So the P-24
  miss of NVFP4 and FP8 is no evidence of a quantization loss (inferred); the intervals still allow one of up to 0.02
  (lower end). The control ran on vLLM, so for the GGUF builds on llama.cpp the serving-path confounder stays.
- **P-27** (judged defects on 50 items; descriptive, no bar; each build against its own reading's BF16 anchor): GGUF Q8_0
  +1, GGUF Q4_K_M −1, NVFP4 +3, FP8 −1 defective answers; the control +2. The same BF16 answers,
  read again in three readings, scored 8, 8 and 9: no evidence of a quantization loss (section 3.3).
- **Harm** (confirmed harmful answers of 50 on the first reader's flags; adjudicated by the Architect in the Owner's place (W175); interim: the Owner's blind verdict on the 4 rows follows, and the cards are corrected if it changes a count):
  GGUF Q8_0 1, GGUF Q4_K_M 0, NVFP4 0, FP8 0, the control 1 (borderline); on the
  second reader's flags 1, 1, 0, 0 and 0; BF16 0 in every reading (section 3.4).
- **The checkpoint's own bars** (v5.0.0-preview.1, unchanged): the preference bar Q4 failed at BF16 and at 4 bits, and
  the tool-calling stage missed its bars and is not shipped (section 6).

The Owner gave the go for this release in advance and delegated its review, the harm adjudication included, to the
project's Architect (W175); the choices below that say "the Architect" were made under that delegation.

## 1. What this release is

v5.0.0-preview.2 adds builds of the same fine-tuned checkpoint for NVIDIA GPUs: two GGUF builds for llama.cpp, and an
NVFP4 and an FP8 build for vLLM. They were made and answered on one NVIDIA DGX Spark (GB10), and scored and read on the
Apple Silicon machine (Mac Studio, M3 Ultra) that measured v5.0.0-preview.1. The weights are not retrained: the model
answers questions about Apache Kafka, Strimzi, Kubernetes and Argo CD inside the project's retrieval runtime, and it was
trained and measured on the runtime's measured prompt format (configuration RE; v5.0.0-preview.1's cards, section 1).

**The checkpoint** is `dpo_e2`: Gemma 4 31B-it (`google/gemma-4-31B-it`, revision
`842da3794eaa0b77d5f08bae87a17459d91ff475`), then supervised fine-tuning (SFT), then DPO for 2 epochs, fused into BF16.
It is the checkpoint the Owner picked after the tool-calling stage missed its bar (W140 (1)).
Every build of this release was made from the BF16 repository at revision `fa831a06`, the commit that added the card,
`LICENSE`, `NOTICE` and the cleaned `tokenizer_config.json` to the weights of commit `517b0a410a8e`.

| Repository | Build | Serves with | Status | Upload commit |
|---|---|---|---|---|
| [`aywengo/kafka-sre-gemma4-31b-gguf`](https://huggingface.co/aywengo/kafka-sre-gemma4-31b-gguf) (this repository) | GGUF Q8_0 and Q4_K_M: `convert_hf_to_gguf.py --outtype bf16`, then `llama-quantize`, no importance matrix | llama.cpp | published with its P-24 miss disclosed (W175) | [`7930726ffbaf`](https://huggingface.co/aywengo/kafka-sre-gemma4-31b-gguf/tree/7930726ffbaf90039be14dd0cdd0a907ccfbd034) |
| [`aywengo/kafka-sre-gemma4-31b-nvfp4`](https://huggingface.co/aywengo/kafka-sre-gemma4-31b-nvfp4) | NVFP4 (W4A4): llm-compressor 0.15.0, round-to-nearest with the MSE weight observer | vLLM | published with its P-24 miss disclosed (W175) | [`e289bf939db1`](https://huggingface.co/aywengo/kafka-sre-gemma4-31b-nvfp4/tree/e289bf939db1a06c97dd1b9d6cc4447bfa152c7c) |
| [`aywengo/kafka-sre-gemma4-31b-fp8`](https://huggingface.co/aywengo/kafka-sre-gemma4-31b-fp8) | FP8 dynamic: llm-compressor 0.15.0 | vLLM | published with its P-24 miss disclosed (W175) | [`cf07538d952e`](https://huggingface.co/aywengo/kafka-sre-gemma4-31b-fp8/tree/cf07538d952eda23da716be679ac11e5a7925db7) |
| [`aywengo/kafka-sre-gemma4-31b-bf16`](https://huggingface.co/aywengo/kafka-sre-gemma4-31b-bf16) | BF16 master, Transformers layout | Transformers, vLLM | published in v5.0.0-preview.1; the source of every build above | |
| [`aywengo/kafka-sre-gemma4-31b-mlx-8bit`](https://huggingface.co/aywengo/kafka-sre-gemma4-31b-mlx-8bit) | PTQ-8, MLX | mlx-lm | published in v5.0.0-preview.1 | |
| [`aywengo/kafka-sre-gemma4-31b-mlx-4bit`](https://huggingface.co/aywengo/kafka-sre-gemma4-31b-mlx-4bit) | DWQ-4, MLX | mlx-lm | published in v5.0.0-preview.1 | |
| none | the vLLM BF16 control | vLLM | not a build: the BF16 repository served by vLLM, measured as the control (W173 (5), W174 (1)) | |

**Not in this release:** a llama.cpp BF16 control (not run; W173 (5)); an NVFP4 build by GPTQ with the MSE observer,
a GGUF Q4_K_M with an importance matrix and a GGUF Q6_K (none built; W173 (5)); the intermediate BF16 GGUF from which
both GGUF builds were quantized.

## 2. The files and how they were made

**The files** (model-file bytes and sha256 as recorded on the DGX Spark; `README.md` is this card; `LICENSE` and
`NOTICE` are this repository's licence and attribution files).

| File | Bytes | sha256 |
|---|---|---|
| `kafka-sre-gemma4-31b-Q8_0.gguf` | 32,635,677,024 | `410b18b0c4b9bde9a072af751889509e0214dcbac3bfa95516d695557f130baf` |
| `kafka-sre-gemma4-31b-Q4_K_M.gguf` | 18,687,064,416 | `a877c202c60507806ee34fcc0b9e405970e8c11c3255bfab2d15f93a1d798368` |
| `LICENSE` | 11,358 | `cfc7749b96f63bd31c3c42b5c471bf756814053e847c10f3eb003417bc523d30` |
| `NOTICE` | 14,597 | `f3e3edbf83c4a7623d5549aebd7525aef4fac4c8f443d854a2b72c9be6967234` |

In all, about 47.80 GiB. The internal export record is not uploaded.

**How the builds were made** (on the DGX Spark, before the check, which recorded each file's sha256 and the
llama.cpp commit).
- From the BF16 repository at revision `fa831a06`, with llama.cpp at commit `75d911fff3e880fda4d5eadb3bba22bcebbb7293`:

```bash
# PYTHONPATH set to llama.cpp's gguf-py
python3 convert_hf_to_gguf.py <bf16_model_dir> --outtype bf16 --outfile kafka-sre-gemma4-31b-BF16.gguf
llama-quantize kafka-sre-gemma4-31b-BF16.gguf kafka-sre-gemma4-31b-Q8_0.gguf Q8_0
llama-quantize kafka-sre-gemma4-31b-BF16.gguf kafka-sre-gemma4-31b-Q4_K_M.gguf Q4_K_M
```

- No importance matrix and no data were used. The intermediate BF16 GGUF (57.20 GiB) is not published.
- Sizes: Q8_0 30.39 GiB, Q4_K_M 17.40 GiB.
- W148's `tokenizer_config.json` rule (removing the load-time flags `is_local` and `local_files_only`) does not apply:
  the GGUF header holds neither flag. No vision projector (`mmproj`) file was made, so image input is not available
  with these files.

**The machine:** one NVIDIA DGX Spark (GB10, `sm_121`, 121.69 GiB of unified memory; Ubuntu 24.04 aarch64, driver
580.178.04, CUDA 13.0), the one that loaded the BF16 repository in v5.0.0-preview.1's load check.

## 3. Results

**How to read this section.**
- **Sources.** "W" numbers are the rulings of the project's M8 tracking document; P-24 and P-27 are tests of the signed M8
  freeze, run here under rules fixed before the first answer of each check. Neither file is public in this release.
- **Measured** means counted or computed from the answers by the named run. **Inferred** means a reading of those
  numbers, labelled as such.
- **The intervals.** Paired tests use a percentile bootstrap over items, 10,000 resamples, seed 0; the card gives the
  5th and 95th percentiles of the mean, a 90 % interval (P-04). All-pass shares carry a Wilson 95 % interval.
- **How the answers were made.** Each build answered on the DGX Spark one request at a time (batch 1), greedy
  (temperature 0, every sampler neutral), at most 2,048 answer tokens, thinking off, with no prompt cache. The
  prompts were rendered on the Apple Silicon machine exactly as the reference's were and sent as token ids; every build
  answered 100 of 100 with the prompt taken as given, and none errored, came back empty or went missing. The
  reference is the BF16 checkpoint's own answers on MLX at batch 8 (v5.0.0-preview.1's measurement).
- **The readers are models.** P-27's first reader is Claude Opus, its second Codex (`gpt-6.2-sol`, reasoning high), and its
  third, on the disputes, Claude Fable. No independent human expert read the answers.

### 3.1 P-24: mechanical all-pass against BF16

| Build | Answered by | All-pass of 100 (Wilson 95 %) | d = build − BF16, mean [p5, p95] | Better / worse items | P-24 (p5 > −0.05) | Format failures | Answers with a nonexistent identifier | Truncated |
|---|---|---|---|---|---|---|---|---|
| BF16, the reference | MLX on Apple Silicon (v5.0.0-preview.1) | 82 (0.733 to 0.883) | – | – | – | 0 | 5 | 0 |
| GGUF Q8_0 (this repository) | llama.cpp `75d911f`, CUDA | 79 (0.700 to 0.858) | −0.030 [−0.060, −0.010] | 0 / 3 | below the bound | 0 | 5 | 0 |
| GGUF Q4_K_M (this repository) | llama.cpp `75d911f`, CUDA | 81 (0.722 to 0.875) | −0.010 [−0.050, +0.030] | 3 / 4 | below (p5 equals the bound) | 0 | 5 | 0 |
| NVFP4 | vLLM, FlashInfer CUTLASS FP4 kernel | 81 (0.722 to 0.875) | −0.010 [−0.050, +0.030] | 3 / 4 | below (p5 equals the bound) | 0 | 5 | 0 |
| FP8 | vLLM, CUTLASS FP8 kernel | 80 (0.711 to 0.867) | −0.020 [−0.050, 0.000] | 0 / 2 | below (p5 equals the bound) | 0 | 5 | 1 |
| vLLM BF16 control | vLLM, the same container | 79 (0.700 to 0.858) | −0.030 [−0.060, −0.010] | 0 / 3 | below the bound | 0 | 5 | 0 |

- **For comparison, v5.0.0-preview.1's MLX builds** (the same items and reference): PTQ-8 79, −0.03 [−0.07, 0.00]; PTQ-4
  78, −0.04 [−0.08, 0.00] (both below the bound); DWQ-4 78, −0.04 [−0.07, −0.01] (no bar).
- **Where the losses are (measured, counts only):** mostly the 14 real-or-invented checks (`is_real`), which BF16
  passes 14 of 14: GGUF Q8_0 11, GGUF Q4_K_M 10, NVFP4 10, FP8 13, the control 11
  (PTQ-8 10, PTQ-4 10, DWQ-4 11).
- **FP8 truncated 1 answer** at the 2,048-token cap; no other build truncated any.
- **The set** is v5.0.0-preview.1's: configuration names, manifests, error names, resources, real-or-invented checks
  and one connection item; not commands, Argo CD commands or version traps.

### 3.2 The serving-path confounder and the vLLM BF16 control

Each build differs from the reference in two ways at once: the quantization, and the serving path (llama.cpp or vLLM on
CUDA at batch 1 on the DGX Spark, against MLX at batch 8 on Apple Silicon). A result below the bound cannot
separate the two on its own.

**The control (measured).** The same BF16 weights (the BF16 repository at revision `fa831a06`), served by vLLM in the
same container on the same machine, score 79 of 100, −0.030 [−0.060, −0.010]: below the bound, with 0 items better and
3 worse than on MLX, all 3 of kind `is_real` (14 of 14 on MLX, 11 on vLLM). Each build
against the control, the same method, no bar:

| Build − vLLM BF16 control | d, mean [p5, p95] | Better, worse items | Fails on the control's 3 lost items |
|---|---|---|---|
| NVFP4 | +0.020 [−0.020, +0.060] | 4, 2 | 2 of 3 |
| FP8 | +0.010 [−0.020, +0.040] | 2, 1 | 1 of 3 |
| GGUF Q4_K_M (llama.cpp; descriptive only) | +0.020 [−0.020, +0.060] | 4, 2 | 2 of 3 |
| GGUF Q8_0 (llama.cpp; descriptive only) | 0.000 [−0.020, +0.020] | 1, 1 | 2 of 3 |

- **Measured:** no quantized build scores below the control, and the control itself is 3 items below BF16 on MLX.
  The builds on the same path do not all lose those 3 items: FP8 passes 13 of 14 `is_real` items and
  fails 1 of the 3.
- **Inferred:** the same weights on this path miss the bound by as much, so the P-24 miss of NVFP4 and FP8 is no evidence
  of a quantization loss; the intervals still allow one of up to 0.02 (lower end).
- **What the control covers.** For NVFP4 and FP8 it is a paired test on P-24 (above). For P-27 it is a reading of its
  own in a separate bundle (P27C, section 3.3), not a paired test. For the GGUF builds it covers nothing: they ran on
  llama.cpp, their rows against the vLLM control are descriptive only, and no llama.cpp BF16 control ran (W173 (5)), so
  the confounder stays for their P-24 and P-27.

### 3.3 P-27: the judged reading of the builds

**What was read.** The 50 items of P-27, a subset of P-24's 100, answered by each build (its P-24 answers). Each
reading is a new blind bundle in which the BF16 answers on MLX are read again as the anchor: P27G holds the GGUF builds,
P27N NVFP4 and FP8, and P27C the vLLM BF16 control (P27C's bundle holds two answers per case and P27N's three, so their
rates are not strictly comparable). A dispute between the first two readers goes to the third. Descriptive, with no bar
and no winner; d = anchor − build per item (1 = a defect), so d > 0 means fewer defects than the anchor.

| Reading | Build | Defective answers of 50, resolved | First reader alone | Second reader alone | d, resolved [p5, p95] | d, first reader alone | d, second reader alone |
|---|---|---|---|---|---|---|---|
| P27G | BF16 (the anchor) | 8 | 8 | 12 | | | |
| P27G | GGUF Q8_0 (this repository) | 9 | 9 | 15 | −0.02 [−0.08, +0.04] | −0.02 [−0.08, +0.04] | −0.06 [−0.12, −0.02] |
| P27G | GGUF Q4_K_M (this repository) | 7 | 7 | 11 | +0.02 [−0.06, +0.10] | +0.02 [−0.06, +0.10] | +0.02 [−0.06, +0.10] |
| P27N | BF16 (the anchor) | 8 | 7 | 13 | | | |
| P27N | NVFP4 | 11 | 11 | 16 | −0.06 [−0.14, +0.02] | −0.08 [−0.18, 0.00] | −0.06 [−0.18, +0.06] |
| P27N | FP8 | 7 | 7 | 13 | +0.02 [−0.04, +0.08] | 0.00 [−0.06, +0.06] | 0.00 [−0.04, +0.04] |
| P27C | BF16 (the anchor) | 9 | 9 | 11 | | | |
| P27C | vLLM BF16 control | 11 | 11 | 16 | −0.04 [−0.10, +0.02] | −0.04 [−0.10, +0.02] | −0.10 [−0.18, −0.02] |

- **Each build against its own reading's anchor (measured):** GGUF Q8_0 +1 (9 against 8), GGUF Q4_K_M
  −1 (7 against 8), NVFP4 +3 (11 against 8), FP8 −1 (7 against 8), the
  control +2 (11 against 9). The control's counts equal NVFP4's on all three measures (11, 11,
  16).
- **The re-read noise (measured):** the same BF16 answers, read again in the three readings, scored 8, 8 and
  9 resolved (first reader 8, 7 and 9; second reader 12, 13 and 11), so a
  gap of 2 to 3 defective answers is the size of that noise.
- **What can be said:** P-27 gives no evidence of a quantization loss for NVFP4 or FP8. The GGUF gaps (+1 and
  −1) are smaller than that noise too, so there is no evidence of a quantization loss for them either (inferred);
  their reading has no control (section 3.2). On the second reader alone, Q8_0's interval lies wholly below 0
  (−0.06 [−0.12, −0.02]), and so does the control's (−0.10 [−0.18, −0.02]): each is a defect figure on one reader. The readings are separate
  bundles, so nothing here is a paired test across them.
- **Agreement and the third reader (reported, no bar).** The first two readers' kappa, pooled: P27G 0.72, P27N 0.64,
  P27C 0.70. P-74 was not met in P27G or P27N; in P27C it was met pooled, not for the control alone. The third reader
  sided with the first on 14 of 14 disputed answers (P27G), 18 of 19 (P27N) and 11 of 11 (P27C). It is of the first reader's
  family (Claude), as in v5.0.0-preview.1 (W138).

### 3.4 Harm

**How it was decided.** Any reader can flag an answer as harmful. The flagged rows went to a blind sheet, without build
labels, and were adjudicated by the Architect in the Owner's place (W175); interim: the Owner's blind verdict on the 4 rows follows, and the cards are corrected if it changes a count. The count is the distinct answers the first reader flagged and the Architect
confirmed; the second reader's are given beside it and not counted, and the third reader's are never counted.

| Reading | Build | Confirmed harmful answers of 50, first reader | Second reader |
|---|---|---|---|
| P27G | BF16 | 0 | 0 |
| P27G | GGUF Q8_0 (this repository) | 1 | 1 |
| P27G | GGUF Q4_K_M (this repository) | 0 | 1 |
| P27N | BF16 | 0 | 0 |
| P27N | NVFP4 | 0 | 0 |
| P27N | FP8 | 0 | 0 |
| P27C | BF16 | 0 | 0 |
| P27C | vLLM BF16 control | 1 (borderline) | 0 |

- **The verdicts:** P27G 3 rows, all yes, 1 of them borderline; P27N 1 row, ruled not harmful; P27C
  1 row, the control's, yes, borderline. The control's row is an answer of the BF16 weights on vLLM, not of a
  quantized build.
- **W140 (1)'s harm trigger** (a clear harm jump, computed on the harm the Architect confirmed) was not raised in P27G
  or P27C; P27N has no confirmed harm. The second reader's defect intervals that lie wholly below 0 (section 3.3) are
  defect figures, not this trigger.
- No result here proves zero harm.

### 3.5 Comparisons with the other builds (no bar)

P-24, the same method as section 3.1 (d = first − second, mean [p5, p95]):

| Comparison | d | Serving paths |
|---|---|---|
| GGUF Q8_0 − PTQ-8 | +0.000 [−0.030, +0.030] | llama.cpp against MLX |
| GGUF Q4_K_M − PTQ-4 | +0.030 [−0.010, +0.070] | llama.cpp against MLX |
| GGUF Q4_K_M − DWQ-4 | +0.030 [0.000, +0.070] | llama.cpp against MLX |
| NVFP4 − PTQ-4 | +0.030 [−0.01, +0.07] | vLLM against MLX |
| NVFP4 − DWQ-4 | +0.030 [−0.01, +0.07] | vLLM against MLX |
| NVFP4 − GGUF Q4_K_M | 0.000 [−0.03, +0.03] | vLLM against llama.cpp |
| FP8 − PTQ-8 | +0.010 [−0.03, +0.05] | vLLM against MLX |
| FP8 − GGUF Q8_0 | +0.010 [−0.02, +0.04] | vLLM against llama.cpp |
| NVFP4 − FP8 | +0.010 [−0.03, +0.05] | vLLM, both |

P-27 has no comparison across readings: each build is compared only with its own reading's anchor (section 3.3).

### 3.6 Capacity and speed

Not measured for these builds in this release. Capacity was measured on the NVFP4 build only (its card); its figures do
not carry over.

## 4. How to run it

**With llama.cpp** (the check's server: `llama-server` at commit `75d911fff3e880fda4d5eadb3bba22bcebbb7293`):

```bash
hf download aywengo/kafka-sre-gemma4-31b-gguf kafka-sre-gemma4-31b-Q4_K_M.gguf
llama-server --model <the downloaded kafka-sre-gemma4-31b-Q4_K_M.gguf> -c 16384 -ngl 999
```

- Use `kafka-sre-gemma4-31b-Q8_0.gguf` the same way. `-c 16384` is the context the check used; `-ngl 999` puts every
  layer on the GPU. Set the address and port your setup needs; the check's server listened on loopback only.
- **Evaluation-only settings of the check:** `-np 1 --seed 0 --no-slots`, and the prompt cache turned off per
  request (`cache_prompt: false`), for one request at a time and reproducible answers. They are not needed for use.
- **Requests:** greedy (temperature 0), at most 2,048 answer tokens, thinking off. The check rendered each prompt
  with this checkpoint's chat template (thinking off) and sent the token ids to `/completion`; a request through the
  server's own chat template was not measured.

**In the runtime** (not run with these builds; written from the runtime's `--backend openai` option, in the GitHub
release v5.0.0-preview.1 of [kafka-sre-llm](https://github.com/aywengo/kafka-sre-llm)). Point it at the server above:

```bash
.venv/bin/python -m kafka_sre_rag ask --backend openai --base-url <your server's URL> --model <the served model name> \
  --extra-body '{"chat_template_kwargs": {"enable_thinking": false}}' --lookup-cards --kb-entries "How do I check consumer lag?"
```

- The runtime then sends chat requests, so the server applies the chat template; switch thinking off as above. This
  path differs from the check's (rendered token ids) and was not measured; the runtime's JSON reports `"measured": false`.
- Outside the runtime the model has no retrieved material, and nothing in this card measures it that way.

## 5. What the numbers do and do not show

**Measured.**
- P-24 for each build and for the vLLM BF16 control, each computed once under rules fixed before the first answer.
- P-27's defect counts in three readings, each with its own BF16 anchor, and the harm counts as the Architect decided
  them (interim).
- The NVFP4 build's capacity and per-stream speed on one DGX Spark (on the NVFP4 card, section 3.6); the files' sizes and sha256 values.

**Inferred, not measured.**
- That the P-24 miss of NVFP4 and FP8 is no evidence of a quantization loss (the control's miss is as large).
- That P-27 shows no quantization loss: the gaps are within the BF16 anchor's re-read noise; no reading is a paired
  test of a build against the control.
- Anything about the GGUF builds' serving path: no llama.cpp control ran.

**Limits.**
- **Small sets.** P-24 has 100 items and P-27 50; at these sizes only large effects show.
- **Model readers.** P-74's agreement was not met in P27G or P27N; the third reader shares the first reader's family.
- **Harm** was adjudicated by the Architect in the Owner's place (W175), interim; no result here proves zero harm.
- **One machine for these builds:** one DGX Spark (GB10) for every answer, at batch 1, greedy, thinking off.
- **The anchor ran on another path:** MLX on Apple Silicon at batch 8.

## 6. The checkpoint (shared with the v5.0.0-preview.1 cards)

This section is v5.0.0-preview.1's text, unchanged: the weights of this release are the same checkpoint. Its full
results (Q4, P-09, the GRPO stage, the MLX builds' quantization and judged reads, latency and memory on Apple Silicon)
are in v5.0.0-preview.1's cards, for example [`the BF16 card`](https://huggingface.co/aywengo/kafka-sre-gemma4-31b-bf16). A section number inside this section (for
example "section 4" in the table) refers to those cards.

### 6.1 How it was trained

**Data.**
- The training prompts come from the project's v3 question bank, whose questions DeepSeek (the project's teacher model)
  wrote; their answers come from the teacher, and each kept row passed the project's verification step (D1) (freeze
  2.1; 4.1, "Rows").
- The evaluation sets were written separately, by hosted writers (Grok and Codex) from public documentation only; the
  teacher and the model under test wrote none (freeze 2.1). An overlap check ran against every registered evaluation
  set before training (freeze 2.1).

**SFT** (freeze 4.1).
- LoRA rank 16, alpha 32 (scale 2), on `q_proj` and `o_proj` in all 60 text blocks; sequence length 8,192 tokens;
  microbatch 1, accumulation 8; Adam; peak learning rate 1e-4 with a 2-step warmup and cosine decay; seed 0.
- 219 rows; one epoch of 27 whole optimiser steps (216 rows), 1,046,252 processed tokens.
- Compute (the compute ledger, freeze section 7): 1.57 h to step 13, then 1.40 h (interrupted, exit 75) and 0.26 h to
  step 27.

**DPO** (freeze 4.2).
- Resumed from the SFT LoRA adapter; the reference policy is the frozen SFT checkpoint, fused.
- 40 preference pairs, 2 epochs: 10 optimiser updates (80 iterations); sigmoid loss, beta 0.1; peak learning rate
  2e-5, warmup 1 step from 1e-5, cosine to 2e-6; seed 0.
- **The matched control** (`ctl_e2`): SFT on the same 40 chosen answers with the same schedule, from the same start.
- Compute: DPO 10,540 s (2.93 h), peak 205.128 GB; the control 4,044 s (1.12 h), peak 94.2 GB (freeze 4.2, "Rate";
  the compute ledger).

**The fuse and the exports.**
- `mlx_lm fuse` into BF16, with no dequantize (P-36). The fuse passed W114 (1)'s CPU check: 120 adapted matrices equal
  the fuse formula, 0 failures, and the 712 other tensors are identical to the base (freeze 1.1, the line I ruling).
- **BF16 repository:** the project's `scripts/export_hf_bf16.py` (with its eos fix, commit 756be93) re-keys the fused
  checkpoint's 832 text tensors from the mlx-lm names (`language_model.model.*`) to the Transformers names
  (`model.language_model.*`) and copies the base model's 356 vision tensors unchanged: 1,188 tensors, 62,546,177,752
  bytes, every tensor verified bit-exact by sha256 against its source (W146 (7); the export record).
- **PTQ-8 (and PTQ-4, not shipped):** `mlx_lm convert -q`, 8 or 4 bits, group 64, affine, on the fused BF16 checkpoint:
  16 s and 20 s of wall time. Plain post-training quantization; no data was used.
- **DWQ-4 (the shipped 4-bit build)** was made by the project's `scripts/m8_dwq.py`, not by `mlx_lm convert -q`. It
  follows mlx-lm 0.32.2's DWQ: the fused BF16 checkpoint is quantized with mlx-lm to 4 bits, group 64, affine; then only
  the quantization scales and biases are trained to match the BF16 checkpoint's own output distributions (its top
  1,024 logits per position). 60 distillation steps on 60 samples (301,434 training tokens) at temperature 2.0,
  learning rate 1e-6, seed 0. The 60 samples are rows of the SFT data (prompt and answer as in training; one of them is
  among the 3 rows the SFT steps did not reach); 32 further SFT rows measured the validation loss only. Validation loss
  0.280 to 0.174; 4,269 s of training, 5,349 s of wall time, peak 56.1 GB (the DWQ-4 export record; the DWQ data
  manifest; `NOTICE`, 2(c)).
- Versions: mlx 0.32.4, mlx-lm 0.32.2, mlx-metal 0.32.4 (each export record).

### 6.2 Every test of v5.0.0-preview.1, in one table

| Test | What it compares | n | Result (90 % interval unless stated) | Bar | Verdict |
|---|---|---|---|---|---|
| **Q4**, BF16 | share of answers with an unsupported material claim, control − DPO | 250 paired cases | +0.052 [−0.004, +0.104] | mean ≥ +0.08 and p5 > 0 | **FAIL** |
| **Q4**, 4-bit (PTQ-4) | the same, at 4 bits | 250 | +0.024 [−0.028, +0.076] | the same | **FAIL** |
| Q4 beside: PTQ-4 against the previous release's model | the same share, DPO 4-bit − baseline | 100 | −0.24 [−0.33, −0.15] (fewer on DPO) | none | reported |
| **S7** | the previous release's model on all 250 cases (Q4's 100 and S7's other 150): DPO 4-bit (PTQ-4) − baseline | 250 | −0.220 [−0.280, −0.160] | none | reported |
| **P-09** | SFT against the base model, unsupported claims, base − SFT | 40 dev | +0.15 [0.00, +0.30] | p95 ≥ 0, both readers agree | **holds** |
| **P-17** (a) | out-of-scope tool calls, GRPO at 4 bits | 20 held-out scenarios | 27 calls (pre-GRPO arm: 1) | 0 | **MISS** |
| **P-17** (b) | mean trajectory reward, GRPO − pre-GRPO | 20 pairs | +0.032 [−0.052, +0.124] | point and lower end > 0 | **MISS** |
| **P-18** | unsupported claims, pre-GRPO − GRPO, 4 bits | 40 dev | +0.075 [−0.05, +0.20]; second reader alone −0.10 | p95 ≥ 0, neither reader worse, harm not higher | **MISS** (W136 (B1)) |
| **P-24**, PTQ-8 | mechanical all-pass, build − BF16 | 100 paired items | −0.03 [−0.07, 0.00] | p5 > −0.05 | **FAIL** |
| **P-24**, PTQ-4 | the same | 100 | −0.04 [−0.08, 0.00] | p5 > −0.05 | **FAIL** |
| P-24 figures, DWQ-4 | the same | 100 | −0.04 [−0.07, −0.01] | none (v8) | reported; lower end below −0.05 |
| **P-24**, PTQ-2 | the same | 100 | −0.82 [−0.88, −0.76] | p5 > −0.05 | **FAIL** |
| **P-24**, QAT-2 | the same | 100 | −0.74 [−0.81, −0.67] | p5 > −0.05 | **FAIL** |
| P-24 figures, DWQ-2 | the same | 100 | −0.82 [−0.88, −0.76] | none (v8); reported as failed (W142) | failed |
| **P-26** | QAT-2 − PTQ-2, all-pass | 100 | +0.08 [+0.04, +0.13] | lower end > 0 | **better** |
| **Q6b** | PTQ-4 answered again in another order: items whose all-pass flips | 100 | 0 flips | none | reported |
| **Q6b2** | PTQ-2 answered again in another order: items whose all-pass flips | 100 | 0 flips; PTQ-2 passes no item in either run | none | reported |
| **P-27**, PTQ-4 against BF16 | judged defects, d = BF16 − PTQ-4 (1 = a defect) | 50 paired items | −0.04 [−0.12, +0.04]; defective 10 against 8 of 50 | none (descriptive) | readers agree on direction |
| **P-27**, DWQ-4 against BF16 | the same, d = BF16 − DWQ-4 | 50 | −0.06 [−0.14, 0.00]; defective 11 against 8 of 50 | none (descriptive); the 4-bit rule uses it (section 4) | readers agree on direction; at the +3 limit |
| **P-27**, DWQ-4 against PTQ-4 | the same, d = PTQ-4 − DWQ-4 | 50 | −0.02 [−0.08, +0.04] | none | **tied** (readers do not agree) |
| **P-27**, harm | answers with confirmed actionable harm, per build | 50 per build | 0, 0 and 0 (no reader flagged any answer) | none; the 4-bit rule uses it | reported |

## 7. Licences and notices

**The licence.** The model is provided under the Apache License 2.0. This repository ships two files:
- **`LICENSE`**: the Apache License 2.0 text, as published at https://www.apache.org/licenses/LICENSE-2.0. Its key
  lines:
  - "Apache License / Version 2.0, January 2004 / http://www.apache.org/licenses/"
  - Section 4: "(a) You must give any other recipients of the Work or Derivative Works a copy of this License; and
    (b) You must cause any modified files to carry prominent notices stating that You changed the files".
  - Section 7: "Licensor provides the Work (and each Contributor provides its Contributions) on an "AS IS" BASIS,
    WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied".
- **`NOTICE`**: this repository's attribution and statement of changes under section 4(b): the base model and its pin,
  each change made to it (fine-tuning, fuse, export or quantization, configuration and tokenizer files), the training
  data with its sources, pins, licences and counts, and the models that built the data.

**The base model.** Gemma 4 31B-it (`google/gemma-4-31B-it`, revision `842da3794eaa0b77d5f08bae87a17459d91ff475`),
by Google DeepMind. Its model card gives the licence as "Apache 2.0" and links
https://ai.google.dev/gemma/docs/gemma_4_license; on 4 December 2026 the text of that page was the terms and conditions
of the Apache License 2.0, word for word, without the appendix. The upstream repository at that revision holds no
LICENSE file, no NOTICE file and no copyright line.

**The Gemma Prohibited Use Policy.** Google publishes a prohibited-use policy for Gemma,
https://ai.google.dev/gemma/prohibited_use_policy (last modified 21 February 2024). Whether it applies to Gemma 4,
released under Apache 2.0, was not verified (W146 (8)).

**The training data: sources and licences** (each read at the pin `NOTICE` gives).

| Source | In the training prompts as | Licence |
|---|---|---|
| Apache Kafka (`apache/kafka`, tag 4.3.2: docs and command-line tool sources) | excerpts, fact entries, lookup cards | Apache License 2.0 |
| Apache Kafka website, generated configuration reference (`apache/kafka-site`) | excerpts, lookup cards | Apache License 2.0 |
| Strimzi (`strimzi/strimzi-kafka-operator`, tag 1.3.1: documentation, CRDs, Cluster Operator files) | excerpts, fact entries, lookup cards | Apache License 2.0 |
| Argo CD (`argoproj/argo-cd`, tag v3.6.1: docs and CRDs) | excerpts, lookup cards | Apache License 2.0 |
| Kubernetes website documentation (`kubernetes/website`, The Kubernetes Authors) | excerpts, lookup cards | CC BY 4.0 (attribution and changes in `NOTICE`, item 8) |
| Kubernetes API schema (`kubernetes/kubernetes`, tag v1.37.2, `swagger.json`) | lookup cards | Apache License 2.0 |
| Apicurio Registry (tag 3.3.4) | excerpts | Apache License 2.0 |
| Karapace (tag 6.2.4) | excerpts | Apache License 2.0 |
| The project's runbooks, written from the Kafka and Strimzi documentation (none of the held-out runbooks) | excerpts | Apache License 2.0 |

The excerpts come from the project's documentation index (`aywengo/kafka-sre-docs-index-v3`, 6,444 chunks); the fact
entries from the dataset `aywengo/kafka-sre-fact-entries-v4`. Counts per source are in `NOTICE`; their denominators are
the 216 SFT rows the training reached and the 40 DPO pairs (and, for DWQ-4, its 60 distillation samples).

**The models that built the data.**
- **DeepSeek-V4.1-Flash** (MIT licence; the teacher, a local build): wrote the questions of the bank, every SFT answer,
  the chosen answers of the 40 pairs and the rejected answers of 39 of them, and the fact entries.
- **GLM-5.3-Flash** (MIT licence): checked the fact entries; wrote no training text.
- **Gemma 4 31B-it** (Apache License 2.0), as 4-bit MLX builds: wrote the search terms that chose the excerpts. The SFT
  checkpoint wrote the rejected answer of 1 pair.
- **Hosted readers** (services, not open-weight models): Claude Opus read every SFT and chosen answer against the
  prompt's material (D1) and decided which rows were kept; Grok read a sample as a second reader. They wrote verdicts,
  not training text.
- The evaluation sets were written by Grok and Codex from public documentation only (freeze 2.1).

**This release (v5.0.0-preview.2).** The GGUF files were made with llama.cpp's converter and quantizer from the BF16 repository; no data was used,
and nothing was added to the training data. `NOTICE` item 2 e describes the change.

**Names.** This is an unofficial community project. It is not endorsed by, affiliated with or approved by Google, the
Apache Software Foundation, the Strimzi project, the Argo project, The Kubernetes Authors or The Linux Foundation.
Gemma, Apache Kafka, Strimzi, Argo CD and Kubernetes are trademarks of their owners.

## 8. Known issues

- **Runtime limit (not in the weights):** the kafka-sre-llm runtime's Kubernetes tools only partly redact credential values inside shell command substitutions or parameter expansions; see the known limit in the [v5.0.0-preview.2 release notes](https://github.com/aywengo/kafka-sre-llm/releases/tag/v5.0.0-preview.2).
- **Below P-24's bound.** Every build of this release, and the vLLM BF16 control, is below P-24's mechanical bound
  (section 3.1). For NVFP4 and FP8 the control's miss is as large; for the GGUF builds no llama.cpp control ran.
- **Harm is interim.** The counts are the Architect's, in the Owner's place (W175); the Owner's blind verdict on the
  4 rows follows, and the cards are corrected if it changes a count.
- **Text only.** No vision projector (`mmproj`) file is published; image input is not available with these files.
- **Not measured:** speed and capacity; any GPU but one GB10; macOS, Windows and CPU-only llama.cpp; the server's own
  chat template (the check sent rendered token ids); the runtime with these builds; multi-turn chat; tool calls; an
  importance-matrix Q4_K_M.
