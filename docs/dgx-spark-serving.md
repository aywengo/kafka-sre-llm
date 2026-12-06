# Serving `v5.0.0-preview.2` on NVIDIA DGX Spark (GB10)

Verified serving recipes for the `v5.0.0-preview.2` and `v5.0.0-preview.1` builds of `kafka-sre-gemma4-31b` (`dpo_e2`, fine-tuned from `google/gemma-4-31B-it`) on an NVIDIA DGX Spark (GB10, `sm_121`, 128 GB / 121.69 GiB unified memory, Ubuntu 24.04 aarch64, CUDA 13.0).

**Pre-release. Experimental. Not for unattended use.** Every build suggests commands; it never runs them. Read every answer before acting on it.

## Published Hugging Face repositories

| Build | Format & runtime | Size on disk | Fits under 64 GiB? | Repository |
|---|---|---|---|---|
| **NVFP4** (W4A4 RTN, MSE observer) | vLLM (Blackwell native FP4) | `21.67 GiB` | Yes (`--gpu-memory-utilization 0.50`) | [`aywengo/kafka-sre-gemma4-31b-nvfp4`](https://huggingface.co/aywengo/kafka-sre-gemma4-31b-nvfp4) |
| **FP8** (`FP8_DYNAMIC`) | vLLM (CUTLASS FP8) | `30.98 GiB` | Yes (`--gpu-memory-utilization 0.50`) | [`aywengo/kafka-sre-gemma4-31b-fp8`](https://huggingface.co/aywengo/kafka-sre-gemma4-31b-fp8) |
| **GGUF Q4_K_M** | `llama.cpp` (CUDA) | `17.40 GiB` | Yes | [`aywengo/kafka-sre-gemma4-31b-gguf`](https://huggingface.co/aywengo/kafka-sre-gemma4-31b-gguf) |
| **GGUF Q8_0** | `llama.cpp` (CUDA) | `30.39 GiB` | Yes | [`aywengo/kafka-sre-gemma4-31b-gguf`](https://huggingface.co/aywengo/kafka-sre-gemma4-31b-gguf) |
| **BF16** (reference weights) | vLLM | `58.25 GiB` (`58.99 GiB` loaded) | No (exclusive GPU, `0.82`) | [`aywengo/kafka-sre-gemma4-31b-bf16`](https://huggingface.co/aywengo/kafka-sre-gemma4-31b-bf16) |

Full SHA-256 checksums, `LICENSE`, `NOTICE`, and evaluation tables live in each Hugging Face repository and in the [`v5.0.0-preview.2`](https://github.com/aywengo/kafka-sre-llm/releases/tag/v5.0.0-preview.2) and [`v5.0.0-preview.1`](https://github.com/aywengo/kafka-sre-llm/releases/tag/v5.0.0-preview.1) release notes.

---

## 1. vLLM NVFP4 (recommended on DGX Spark)

Measured with pinned container `eugr/spark-vllm@sha256:d8686cc0da9de31df2df477cebbb3f7f473ac771c8be1c0774f94e477d35220b` (`vllm 0.30.1rc1`, PyTorch `2.13.0+cu130`, Transformers `5.17.0`). On GB10, vLLM selects `FlashInferCutlassNvFp4LinearKernel` and `TRITON_ATTN` (Gemma 4 has heterogeneous head dimensions: 256 sliding / 512 full).

Download `aywengo/kafka-sre-gemma4-31b-nvfp4` to a local folder (`$MODEL_DIR`) and serve strictly on loopback:

```bash
VLLM_IMAGE="eugr/spark-vllm@sha256:d8686cc0da9de31df2df477cebbb3f7f473ac771c8be1c0774f94e477d35220b"

docker run --rm --gpus all --ipc=host --network host \
  -e HF_HUB_OFFLINE=1 \
  -v "$MODEL_DIR:/model:ro" \
  "$VLLM_IMAGE" \
  vllm serve /model \
    --served-model-name kafka-sre-gemma4-31b-nvfp4 \
    --host 127.0.0.1 --port 8090 \
    --max-model-len 32768 \
    --gpu-memory-utilization 0.50 \
    --attention-backend TRITON_ATTN \
    --no-enable-log-requests \
    --no-enable-log-outputs
```

Notes:
- `--gpu-memory-utilization 0.50` (~60.8 GiB) leaves room for a second service on the 121.69 GiB unified memory device. If OS buffers push startup free memory slightly below 60.85 GiB, use `0.45`–`0.48`. If the Spark is dedicated to this model alone, you may raise utilization up to `0.82`.
- Add `--kv-cache-dtype fp8` to roughly double 32k concurrency (from `5.05` to `9.98` simultaneous 32k sequences at `0.50` utilization). **Caveat:** FP8 KV cache was measured for speed and capacity only; every quality check (`P-24`, `P-27`) used a BF16 KV cache.
- Leave `--no-enable-log-requests --no-enable-log-outputs` on so prompts and cluster output are not written to server logs.

---

## 2. vLLM FP8 dynamic (8-bit vLLM fallback)

Download `aywengo/kafka-sre-gemma4-31b-fp8` to `$MODEL_DIR` and serve with the same pinned container:

```bash
docker run --rm --gpus all --ipc=host --network host \
  -e HF_HUB_OFFLINE=1 \
  -v "$MODEL_DIR:/model:ro" \
  "$VLLM_IMAGE" \
  vllm serve /model \
    --served-model-name kafka-sre-gemma4-31b-fp8 \
    --host 127.0.0.1 --port 8090 \
    --max-model-len 16384 \
    --gpu-memory-utilization 0.50 \
    --attention-backend TRITON_ATTN \
    --no-enable-log-requests \
    --no-enable-log-outputs
```

---

## 3. vLLM BF16 (full precision, exclusive GPU)

Requires >64 GiB free unified memory (stop any competing GPU service first):

```bash
docker run --rm --gpus all --ipc=host --network host \
  -e HF_HUB_OFFLINE=1 \
  -v "$MODEL_DIR:/model:ro" \
  "$VLLM_IMAGE" \
  vllm serve /model \
    --served-model-name kafka-sre-gemma4-31b-bf16 \
    --dtype bfloat16 \
    --host 127.0.0.1 --port 8090 \
    --max-model-len 16384 \
    --gpu-memory-utilization 0.82 \
    --attention-backend TRITON_ATTN \
    --no-enable-log-requests \
    --no-enable-log-outputs
```

---

## 4. `llama.cpp` GGUF (`Q4_K_M` and `Q8_0`)

Tested with `llama.cpp` commit `75d911fff3e880fda4d5eadb3bba22bcebbb7293` compiled with CUDA for GB10:

```bash
cmake -B build -DCMAKE_BUILD_TYPE=Release -DGGML_CUDA=ON -DCMAKE_CUDA_ARCHITECTURES=121 -DGGML_NATIVE=ON
cmake --build build --target llama-server -j
```

Download `kafka-sre-gemma4-31b-Q4_K_M.gguf` or `kafka-sre-gemma4-31b-Q8_0.gguf` from `aywengo/kafka-sre-gemma4-31b-gguf` and start `llama-server` on loopback (with `--no-slots` so the slots endpoint cannot expose prompts):

```bash
./build/bin/llama-server \
  -m /path/to/kafka-sre-gemma4-31b-Q4_K_M.gguf \
  --host 127.0.0.1 --port 8090 \
  -c 16384 -np 1 -ngl 999 --seed 0 --no-slots
```

All 61 layers offload to GPU and all three Gemma 4 end-of-generation tokens (`[1, 50, 106]`) are active natively.

---

## 5. Accessing from a workstation over SSH loopback

Keep the model server bound strictly to `127.0.0.1:8090` on the Spark and forward it to loopback on your workstation:

```bash
ssh -N -o ExitOnForwardFailure=yes -L 127.0.0.1:18090:127.0.0.1:8090 <your-spark-ssh-alias>
```

Verify health, model id, and a short non-thinking completion:

```bash
curl -sf http://127.0.0.1:18090/health
curl -sf http://127.0.0.1:18090/v1/models
curl -sf http://127.0.0.1:18090/v1/chat/completions \
  -H 'content-type: application/json' \
  -d '{"model":"kafka-sre-gemma4-31b-nvfp4","temperature":0,"max_tokens":64,"chat_template_kwargs":{"enable_thinking":false},"messages":[{"role":"user","content":"What does min.insync.replicas=2 with acks=all require on a 3-broker Kafka cluster? Answer in one sentence."}]}'
```

---

## 6. Measured results (from `v5.0.0-preview.2`)

### Quality: P-24 (`n = 100` paired) & P-27 (`n = 50`, blind model readers)

| Build | Serving | P-24 all-pass / 100 | `p5` vs MLX BF16 (`82/100`) | P-24 vs Spark vLLM BF16 control | P-27 resolved defects / 50 (anchor) | Interim confirmed harm (`r1; r2`) |
|---|---|---|---|---|---|---|
| **vLLM BF16 control** | vLLM (CUDA b1) | `79` | `−0.060` (missed) | — | `11` (`9`) | `1 (borderline); 0` |
| **NVFP4** | vLLM (FlashInfer CUTLASS FP4) | `81` | `−0.050` (missed) | `+0.020 [−0.020, +0.060]` | `11` (`8`) | `0; 0` |
| **FP8 dynamic** | vLLM (CUTLASS FP8) | `80` (`1` trunc) | `−0.050` (missed) | `+0.010 [−0.020, +0.040]` | `7` (`8`) | `0; 0` |
| **GGUF Q4_K_M** | `llama.cpp` (CUDA b1) | `81` | `−0.050` (missed) | `+0.020` *(descriptive)* | `7` (`8`) | `0; 1` |
| **GGUF Q8_0** | `llama.cpp` (CUDA b1) | `79` | `−0.060` (missed) | `0.000` *(descriptive)* | `9` (`8`) | `1; 1` |

- Every Spark build missed the pre-registered P-24 bound (`p5 > −0.05` against Mac Studio MLX BF16's `82/100`), **including the unquantized `vLLM BF16` control (`79/100`)**. For `NVFP4` and `FP8`, there is no evidence of quantization loss relative to the same weights on vLLM. No `llama.cpp` BF16 control ran, so GGUF retains the serving-path confounder.
- Harm counts are interim (adjudicated blind in the Owner's place; the Owner's blind check on the 4 flagged rows follows and model cards update if any count changes).

### NVFP4 capacity & throughput at 32k context (`--gpu-memory-utilization 0.50`)

Measured with public short (`43–54` tokens) and long (`6,693` tokens) prompts, prefix caching on, `max_tokens=256`, `temperature=0`, median of 3 repeats:

| KV cache | Available KV cache | 32k sequences at once | 1 stream (short / long) | 8 streams per stream (aggregate) | Cached TTFT (1 → 8 streams) |
|---|---|---|---|---|---|
| **BF16** | `165,574` tokens (`35.89 GiB`) | `5.05` | `10.67` / `10.06 tok/s` | `10.49` (`83.88`) / `9.22` (`73.71 tok/s`) | `0.11–0.12 s` → `0.21–0.28 s` |
| **FP8** *(speed only)* | `327,161` tokens (`35.46 GiB`) | `9.98` | `10.72` / `10.34 tok/s` | `10.84` (`86.72`) / `9.88` (`79.01 tok/s`) | `0.11–0.13 s` → `0.23–0.31 s` |

Cold prefill of the `6,693`-token prompt took `3.6–3.8 s`.

---

## 7. Supported client modes & tool-calling status

- **Supported today:**
  - Single-turn RAG Q&A (`kafka_sre_rag`) and non-tool incident summarization (verified end-to-end with `kafka-sre-harness-local`'s CLI/dashboard summarizer over an SSH loopback tunnel).
- **Not ready for interactive agent tool-calling yet:**
  - Adding `--enable-auto-tool-choice --tool-call-parser gemma4` passed an 8/8 isolated synthetic tool-call smoke check (`~240`-token prompt, 3 stub tools).
  - However, in a live end-to-end check against `kafka-sre-harness-local` (`pi` with its `~6,800`-token system prompt, skills, and `<tools>` XML block), `dpo_e2` NVFP4 issued **0 live tool calls** across 4 tasks: on operational prompts it reverted to printing suggested `kubectl` bash blocks in prose, and when forced to invoke `write` it emitted a malformed hybrid tag (`<tool>write{...}</tool>`) instead of Gemma 4's `<|tool_call>call:write{...}<tool_call|>`.
  - Because `dpo_e2` received no tool-call fine-tuning, use it for RAG Q&A and non-tool summarization today; interactive agent tool-calling is deferred to M10.
