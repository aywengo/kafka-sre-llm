"""Offline CPU-only unit tests for scripts/export_hf_bf16.py.

Covers:
- Architecturally valid tiny (<100 KB) Gemma 4 BF16 fixtures (sliding + full
  attention layers with global_head_dim and attention_k_eq_v=True).
- Mandatory offline CPU Hugging Face `transformers` loader round-trip tests
  for BOTH `Gemma4ForCausalLM` (text-only) and `Gemma4ForConditionalGeneration`
  (multimodal), asserting zero missing/unexpected/mismatched keys and bit-exact
  state_dict parity.
- Atomic non-destructive overwrite with rollback on injected mid-shard write
  failure and overlapping-path rejection (same path, parent/child, symlink).
- Architecture, shape, weight-tying, and base-checkpoint parity validation.
- Strict safetensors format conformance (missing shard, trailing 1 byte, gaps,
  overlaps, duplicate JSON keys) and BF16 dtype enforcement in preflight & export.
"""

from __future__ import annotations

import hashlib
import io
import json
import os
import struct
import sys
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from typing import Dict, List, Tuple
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import export_hf_bf16 as E  # noqa: E402


def _write_synthetic_safetensors(
    path: Path,
    tensors: Dict[str, Tuple[str, List[int], bytes]],
    metadata: Dict[str, str] | None = None,
    trailing_bytes: bytes = b"",
) -> None:
    """Write a spec-compliant safetensors file from raw bytes (supports BF16 natively)."""
    header: Dict[str, object] = {}
    if metadata is not None:
        header["__metadata__"] = dict(metadata)
    cursor = 0
    chunks: List[bytes] = []
    for name in sorted(tensors.keys()):
        dtype, shape, payload = tensors[name]
        end = cursor + len(payload)
        header[name] = {
            "dtype": dtype,
            "shape": list(shape),
            "data_offsets": [cursor, end],
        }
        chunks.append(payload)
        cursor = end
    header_bytes = json.dumps(header, separators=(",", ":")).encode("utf-8")
    path.write_bytes(
        struct.pack("<Q", len(header_bytes)) + header_bytes + b"".join(chunks) + trailing_bytes
    )


def _bf16_bytes(seed_tag: str, numel: int) -> bytes:
    """Generate deterministic non-trivial finite BF16 raw bytes (2 bytes/element)."""
    out = bytearray()
    counter = 0
    while len(out) < numel * 2:
        digest = hashlib.sha256(f"{seed_tag}:{counter}".encode("utf-8")).digest()
        # Mask exponent high bit so generated BF16 values stay finite (never NaN/Inf)
        for j in range(0, len(digest), 2):
            lo, hi = digest[j], digest[j + 1]
            # Exponent sits in hi bits 0..6 and lo bit 7; force exponent into [0x38..0x42]
            hi = (hi & 0x80) | 0x3E | (hi & 0x01)
            out.append(lo)
            out.append(hi)
        counter += 1
    return bytes(out[: numel * 2])


def _f32_bytes(seed_tag: str, numel: int) -> bytes:
    out = bytearray()
    counter = 0
    while len(out) < numel * 4:
        out.extend(hashlib.sha256(f"{seed_tag}:f32:{counter}".encode("utf-8")).digest())
        counter += 1
    return bytes(out[: numel * 4])


def _sample_mlx_fused_config(
    *,
    tie_word_embeddings: bool = True,
    with_mlx_quant: bool = False,
) -> Dict[str, object]:
    """Tiny architecturally valid Gemma 4 config (2 layers: sliding + full attention)."""
    cfg: Dict[str, object] = {
        "architectures": ["Gemma4ForConditionalGeneration"],
        "audio_config": None,
        "audio_token_id": 258881,
        "boa_token_id": 256000,
        "boi_token_id": 255999,
        "dtype": "bfloat16",
        "eoa_token_id": 258883,
        "eoa_token_index": 258883,
        "eoi_token_id": 258882,
        "eos_token_id": [1, 106, 50],
        "image_token_id": 258880,
        "initializer_range": 0.02,
        "model_type": "gemma4",
        "text_config": {
            "attention_bias": False,
            "attention_dropout": 0.0,
            "attention_k_eq_v": True,
            "bos_token_id": 2,
            "dtype": "bfloat16",
            "enable_moe_block": False,
            "eos_token_id": 1,
            "final_logit_softcapping": 30.0,
            "global_head_dim": 16,
            "head_dim": 8,
            "hidden_activation": "gelu_pytorch_tanh",
            "hidden_size": 16,
            "hidden_size_per_layer_input": 0,
            "initializer_range": 0.02,
            "intermediate_size": 32,
            "layer_types": ["sliding_attention", "full_attention"],
            "max_position_embeddings": 128,
            "model_type": "gemma4_text",
            "num_attention_heads": 2,
            "num_global_key_value_heads": 1,
            "num_hidden_layers": 2,
            "num_key_value_heads": 2,
            "num_kv_shared_layers": 0,
            "pad_token_id": 0,
            "rms_norm_eps": 1e-06,
            "rope_parameters": {
                "full_attention": {
                    "partial_rotary_factor": 0.25,
                    "rope_theta": 1000000.0,
                    "rope_type": "proportional",
                },
                "sliding_attention": {
                    "rope_theta": 10000.0,
                    "rope_type": "default",
                },
            },
            "sliding_window": 64,
            "tie_word_embeddings": tie_word_embeddings,
            "use_bidirectional_attention": "vision",
            "use_cache": True,
            "use_double_wide_mlp": False,
            "vocab_size": 64,
            "vocab_size_per_layer_input": 64,
        },
        "tie_word_embeddings": tie_word_embeddings,
        "transformers_version": "5.5.0.dev0",
        "video_token_id": 258884,
        "vision_soft_tokens_per_image": 280,
    }
    if with_mlx_quant:
        cfg["quantization"] = {"bits": 4, "group_size": 64}
        cfg["quantization_config"] = {"bits": 4, "group_size": 64}
    return cfg


def _valid_gemma4_text_specs(*, include_lm_head: bool = False) -> Tuple[List[Tuple[str, List[int]]], List[Tuple[str, List[int]]]]:
    """Exact architecturally valid shapes matching Gemma4ForCausalLM / Gemma4TextConfig.

    Layer 0: sliding_attention (head_dim=8, num_attention_heads=2, num_kv=2) -> q/k/v/o = [16, 16]
    Layer 1: full_attention + attention_k_eq_v=True (global_head_dim=16, num_attn=2, global_kv=1):
      - q_proj = [32, 16], o_proj = [16, 32], k_proj = [16, 16], no v_proj, q_norm/k_norm = [16]
    """
    shard1_specs: List[Tuple[str, List[int]]] = [
        ("language_model.model.embed_tokens.weight", [64, 16]),
        ("language_model.model.layers.0.input_layernorm.weight", [16]),
        ("language_model.model.layers.0.layer_scalar", [1]),
        ("language_model.model.layers.0.mlp.down_proj.weight", [16, 32]),
        ("language_model.model.layers.0.mlp.gate_proj.weight", [32, 16]),
        ("language_model.model.layers.0.mlp.up_proj.weight", [32, 16]),
        ("language_model.model.layers.0.post_attention_layernorm.weight", [16]),
        ("language_model.model.layers.0.post_feedforward_layernorm.weight", [16]),
        ("language_model.model.layers.0.pre_feedforward_layernorm.weight", [16]),
        ("language_model.model.layers.0.self_attn.k_norm.weight", [8]),
        ("language_model.model.layers.0.self_attn.k_proj.weight", [16, 16]),
        ("language_model.model.layers.0.self_attn.o_proj.weight", [16, 16]),
        ("language_model.model.layers.0.self_attn.q_norm.weight", [8]),
        ("language_model.model.layers.0.self_attn.q_proj.weight", [16, 16]),
        ("language_model.model.layers.0.self_attn.v_proj.weight", [16, 16]),
    ]
    shard2_specs: List[Tuple[str, List[int]]] = [
        ("language_model.model.layers.1.input_layernorm.weight", [16]),
        ("language_model.model.layers.1.layer_scalar", [1]),
        ("language_model.model.layers.1.mlp.down_proj.weight", [16, 32]),
        ("language_model.model.layers.1.mlp.gate_proj.weight", [32, 16]),
        ("language_model.model.layers.1.mlp.up_proj.weight", [32, 16]),
        ("language_model.model.layers.1.post_attention_layernorm.weight", [16]),
        ("language_model.model.layers.1.post_feedforward_layernorm.weight", [16]),
        ("language_model.model.layers.1.pre_feedforward_layernorm.weight", [16]),
        ("language_model.model.layers.1.self_attn.k_norm.weight", [16]),
        ("language_model.model.layers.1.self_attn.k_proj.weight", [16, 16]),
        ("language_model.model.layers.1.self_attn.o_proj.weight", [16, 32]),
        ("language_model.model.layers.1.self_attn.q_norm.weight", [16]),
        ("language_model.model.layers.1.self_attn.q_proj.weight", [32, 16]),
        ("language_model.model.norm.weight", [16]),
    ]
    if include_lm_head:
        shard2_specs.append(("language_model.lm_head.weight", [64, 16]))
    return shard1_specs, shard2_specs


def _valid_gemma4_vision_specs() -> List[Tuple[str, List[int]]]:
    """Exact vision parameter names & shapes matching Gemma4VisionConfig(hidden=16, inter=32, layers=1)."""
    return [
        ("model.embed_vision.embedding_projection.weight", [16, 16]),
        ("model.vision_tower.encoder.layers.0.input_layernorm.weight", [16]),
        ("model.vision_tower.encoder.layers.0.mlp.down_proj.linear.weight", [16, 32]),
        ("model.vision_tower.encoder.layers.0.mlp.gate_proj.linear.weight", [32, 16]),
        ("model.vision_tower.encoder.layers.0.mlp.up_proj.linear.weight", [32, 16]),
        ("model.vision_tower.encoder.layers.0.post_attention_layernorm.weight", [16]),
        ("model.vision_tower.encoder.layers.0.post_feedforward_layernorm.weight", [16]),
        ("model.vision_tower.encoder.layers.0.pre_feedforward_layernorm.weight", [16]),
        ("model.vision_tower.encoder.layers.0.self_attn.k_norm.weight", [8]),
        ("model.vision_tower.encoder.layers.0.self_attn.k_proj.linear.weight", [16, 16]),
        ("model.vision_tower.encoder.layers.0.self_attn.o_proj.linear.weight", [16, 16]),
        ("model.vision_tower.encoder.layers.0.self_attn.q_norm.weight", [8]),
        ("model.vision_tower.encoder.layers.0.self_attn.q_proj.linear.weight", [16, 16]),
        ("model.vision_tower.encoder.layers.0.self_attn.v_proj.linear.weight", [16, 16]),
        ("model.vision_tower.patch_embedder.input_proj.weight", [16, 48]),
        ("model.vision_tower.patch_embedder.position_embedding_table", [2, 16, 16]),
    ]


def _build_fused_gemma4_fixture(
    root: Path,
    *,
    tie_word_embeddings: bool = True,
    include_lm_head: bool = False,
    with_mlx_quant_cfg: bool = False,
    tag: str = "fused",
    key_prefix_override: str | None = None,
    single_shard: bool = False,
    dtype: str = "BF16",
    shape_overrides: Dict[str, List[int]] | None = None,
    trailing_shard_bytes: bytes = b"",
) -> Dict[str, bytes]:
    """Create a tiny architecturally valid Gemma 4 fixture."""
    root.mkdir(parents=True, exist_ok=True)
    (root / "config.json").write_text(
        json.dumps(
            _sample_mlx_fused_config(
                tie_word_embeddings=tie_word_embeddings,
                with_mlx_quant=with_mlx_quant_cfg,
            ),
            indent=2,
        ),
        encoding="utf-8",
    )
    (root / "tokenizer.json").write_text('{"version":"1.0"}\n', encoding="utf-8")
    (root / "tokenizer_config.json").write_text('{"tokenizer_class":"GemmaTokenizer"}\n', encoding="utf-8")
    (root / "chat_template.jinja").write_text("{{ bos_token }}", encoding="utf-8")
    (root / "generation_config.json").write_text('{"eos_token_id":[1,106,50]}\n', encoding="utf-8")
    (root / "README.md").write_text("# ignored readme\n", encoding="utf-8")
    (root / "stray_secret.txt").write_text("must-not-be-copied\n", encoding="utf-8")

    shard1_specs, shard2_specs = _valid_gemma4_text_specs(include_lm_head=include_lm_head)
    overrides = shape_overrides or {}

    def _transform_key(k: str) -> str:
        if key_prefix_override is None:
            return k
        if k.startswith("language_model.model."):
            return key_prefix_override + k[len("language_model.model."):]
        if k.startswith("language_model.lm_head."):
            return "lm_head." + k[len("language_model.lm_head."):]
        return k

    raw_payloads: Dict[str, bytes] = {}
    weight_map: Dict[str, str] = {}
    total_size = 0
    total_params = 0

    if single_shard:
        all_specs = shard1_specs + shard2_specs
        shard_tensors: Dict[str, Tuple[str, List[int], bytes]] = {}
        for orig_key, default_shape in all_specs:
            key = _transform_key(orig_key)
            shape = overrides.get(key, overrides.get(orig_key, default_shape))
            numel = 1
            for d in shape:
                numel *= d
            payload = _bf16_bytes(f"{tag}:{key}", numel) if dtype == "BF16" else _f32_bytes(f"{tag}:{key}", numel)
            shard_tensors[key] = (dtype, shape, payload)
            raw_payloads[key] = payload
        _write_synthetic_safetensors(
            root / "model.safetensors",
            shard_tensors,
            trailing_bytes=trailing_shard_bytes,
        )
        return raw_payloads

    for idx, (shard_name, specs) in enumerate(
        (
            ("model-00001-of-00002.safetensors", shard1_specs),
            ("model-00002-of-00002.safetensors", shard2_specs),
        )
    ):
        shard_tensors = {}
        for orig_key, default_shape in specs:
            key = _transform_key(orig_key)
            shape = overrides.get(key, overrides.get(orig_key, default_shape))
            numel = 1
            for d in shape:
                numel *= d
            payload = _bf16_bytes(f"{tag}:{key}", numel) if dtype == "BF16" else _f32_bytes(f"{tag}:{key}", numel)
            shard_tensors[key] = (dtype, shape, payload)
            raw_payloads[key] = payload
            weight_map[key] = shard_name
            total_size += len(payload)
            total_params += numel
        _write_synthetic_safetensors(
            root / shard_name,
            shard_tensors,
            trailing_bytes=trailing_shard_bytes if idx == 0 else b"",
        )

    index_obj = {
        "metadata": {"total_size": total_size, "total_parameters": total_params},
        "weight_map": dict(sorted(weight_map.items())),
    }
    (root / "model.safetensors.index.json").write_text(
        json.dumps(index_obj, indent=2), encoding="utf-8"
    )
    return raw_payloads


def _build_base_hf_multimodal_fixture(
    root: Path,
    *,
    tie_word_embeddings: bool = True,
    include_lm_head: bool = False,
    text_shape_overrides: Dict[str, List[int]] | None = None,
) -> Dict[str, bytes]:
    """Create a synthetic architecturally valid HF Gemma4ForConditionalGeneration base checkpoint."""
    root.mkdir(parents=True, exist_ok=True)
    cfg = _sample_mlx_fused_config(tie_word_embeddings=tie_word_embeddings)
    cfg["vision_config"] = {
        "model_type": "gemma4_vision",
        "hidden_size": 16,
        "intermediate_size": 32,
        "num_hidden_layers": 1,
        "num_attention_heads": 2,
        "num_key_value_heads": 2,
        "head_dim": 8,
        "patch_size": 4,
        "pooling_kernel_size": 2,
        "position_embedding_size": 16,
        "dtype": "bfloat16",
    }
    (root / "config.json").write_text(json.dumps(cfg, indent=2), encoding="utf-8")
    (root / "preprocessor_config.json").write_text('{"size": 224}\n', encoding="utf-8")

    shard1_specs, shard2_specs = _valid_gemma4_text_specs(include_lm_head=include_lm_head)
    overrides = text_shape_overrides or {}

    text_tensors: Dict[str, Tuple[str, List[int], bytes]] = {}
    vision_tensors: Dict[str, Tuple[str, List[int], bytes]] = {}
    weight_map: Dict[str, str] = {}
    base_payloads: Dict[str, bytes] = {}

    for fk, default_shape in shard1_specs + shard2_specs:
        hf_key, _ = E.map_fused_key(fk, mode="multimodal")
        shape = overrides.get(hf_key, default_shape)
        numel = 1
        for d in shape:
            numel *= d
        payload = _bf16_bytes(f"base_text:{hf_key}", numel)
        text_tensors[hf_key] = ("BF16", shape, payload)
        weight_map[hf_key] = "model-00001-of-00002.safetensors"
        base_payloads[hf_key] = payload

    for vk, shape in _valid_gemma4_vision_specs():
        numel = 1
        for d in shape:
            numel *= d
        payload = _bf16_bytes(f"base_vision:{vk}", numel)
        vision_tensors[vk] = ("BF16", shape, payload)
        weight_map[vk] = "model-00002-of-00002.safetensors"
        base_payloads[vk] = payload

    _write_synthetic_safetensors(root / "model-00001-of-00002.safetensors", text_tensors)
    _write_synthetic_safetensors(root / "model-00002-of-00002.safetensors", vision_tensors)

    total_size = sum(len(b) for b in base_payloads.values())
    index_obj = {
        "metadata": {"total_size": total_size, "total_parameters": total_size // 2},
        "weight_map": dict(sorted(weight_map.items())),
    }
    (root / "model.safetensors.index.json").write_text(
        json.dumps(index_obj, indent=2), encoding="utf-8"
    )
    return base_payloads


class TestExportHfBf16TextOnly(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp = Path(self._tmp.name)
        self.src = self.tmp / "fused"
        self.out = self.tmp / "exported"
        self.src_payloads = _build_fused_gemma4_fixture(
            self.src,
            tie_word_embeddings=True,
            include_lm_head=False,
            with_mlx_quant_cfg=True,
        )

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_text_only_export_and_bit_exact_bf16_verification(self) -> None:
        stdout_buf = io.StringIO()
        stderr_buf = io.StringIO()
        with redirect_stdout(stdout_buf), redirect_stderr(stderr_buf):
            rc = E.main([
                "--input", str(self.src),
                "--output", str(self.out),
                "--mode", "text-only",
                "--verify",
                "--json",
            ])
        self.assertEqual(rc, 0, msg=stderr_buf.getvalue())
        manifest = json.loads(stdout_buf.getvalue())
        self.assertTrue(manifest["verified"])
        self.assertEqual(manifest["mode"], "text-only")
        self.assertEqual(manifest["tensor_count"], 29)
        self.assertEqual(manifest["shard_count"], 2)
        self.assertEqual(manifest["dtypes"], {"BF16": 29})
        self.assertTrue(manifest["verification_summary"]["bit_exact_sha256"])

        cfg = json.loads((self.out / "config.json").read_text(encoding="utf-8"))
        self.assertEqual(cfg["architectures"], ["Gemma4ForCausalLM"])
        self.assertEqual(cfg["model_type"], "gemma4_text")
        self.assertEqual(cfg["dtype"], "bfloat16")
        self.assertEqual(cfg["torch_dtype"], "bfloat16")
        self.assertEqual(cfg["eos_token_id"], [1, 106, 50])
        self.assertTrue(cfg["tie_word_embeddings"])
        for forbidden in (
            "text_config",
            "vision_config",
            "audio_config",
            "quantization",
            "quantization_config",
            "image_token_id",
            "boi_token_id",
        ):
            self.assertNotIn(forbidden, cfg)

        for allowed in ("tokenizer.json", "tokenizer_config.json", "chat_template.jinja", "generation_config.json"):
            self.assertTrue((self.out / allowed).is_file(), f"missing {allowed}")
        self.assertFalse((self.out / "stray_secret.txt").exists())
        self.assertFalse((self.out / "README.md").exists())

        out_index = json.loads((self.out / "model.safetensors.index.json").read_text(encoding="utf-8"))
        wm = out_index["weight_map"]
        self.assertEqual(len(wm), 29)
        self.assertNotIn("lm_head.weight", wm)
        for src_key, expected_bytes in self.src_payloads.items():
            target_key, _ = E.map_fused_key(src_key, mode="text-only")
            shard_path = self.out / wm[target_key]
            hdr = E.read_safetensors_header(shard_path)
            spec = hdr.tensors[target_key]
            self.assertEqual(spec.dtype, "BF16")
            with shard_path.open("rb") as f:
                f.seek(hdr.data_start_offset + spec.data_offsets[0])
                actual_bytes = f.read(spec.nbytes)
            self.assertEqual(actual_bytes, expected_bytes)

    def test_untied_lm_head_and_idempotent_hf_language_keys(self) -> None:
        hf_in = self.tmp / "hf_untied_in"
        _build_fused_gemma4_fixture(
            hf_in,
            tie_word_embeddings=False,
            include_lm_head=True,
            key_prefix_override="model.language_model.",
            single_shard=True,
        )
        out_dir = self.tmp / "hf_untied_out"
        with redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()):
            rc = E.main(["--input", str(hf_in), "--output", str(out_dir), "--mode", "text-only", "--verify"])
        self.assertEqual(rc, 0)
        idx = json.loads((out_dir / "model.safetensors.index.json").read_text(encoding="utf-8"))
        self.assertEqual(len(idx["weight_map"]), 30)
        self.assertIn("lm_head.weight", idx["weight_map"])

    def test_verify_only_detects_bit_flip_corruption(self) -> None:
        with redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()):
            self.assertEqual(E.main(["--input", str(self.src), "--output", str(self.out), "--mode", "text-only"]), 0)
            self.assertEqual(
                E.main(["--input", str(self.src), "--output", str(self.out), "--mode", "text-only", "--verify-only"]),
                0,
            )
        shard1 = self.out / "model-00001-of-00002.safetensors"
        data = bytearray(shard1.read_bytes())
        data[-1] ^= 0xFF
        shard1.write_bytes(bytes(data))
        stderr_buf = io.StringIO()
        with redirect_stderr(stderr_buf):
            rc_bad = E.main([
                "--input", str(self.src),
                "--output", str(self.out),
                "--mode", "text-only",
                "--verify-only",
            ])
        self.assertNotEqual(rc_bad, 0)
        self.assertIn("SHA-256 byte mismatch", stderr_buf.getvalue())

    def test_check_against_index_pass_and_fail(self) -> None:
        ref_ok = self.tmp / "ref_ok.json"
        expected_keys = {E.map_fused_key(k, "text-only")[0]: "shard.safetensors" for k in self.src_payloads}
        ref_ok.write_text(json.dumps({"weight_map": expected_keys}), encoding="utf-8")
        with redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()):
            self.assertEqual(
                E.main(["--input", str(self.src), "--mode", "text-only", "--dry-run", "--check-against-index", str(ref_ok)]),
                0,
            )

        ref_bad = self.tmp / "ref_bad.json"
        expected_keys_bad = dict(expected_keys)
        expected_keys_bad["model.extra_missing.weight"] = "shard.safetensors"
        ref_bad.write_text(json.dumps({"weight_map": expected_keys_bad}), encoding="utf-8")
        stderr_buf = io.StringIO()
        with redirect_stderr(stderr_buf):
            rc = E.main([
                "--input", str(self.src),
                "--mode", "text-only",
                "--dry-run",
                "--check-against-index", str(ref_bad),
            ])
        self.assertNotEqual(rc, 0)
        self.assertIn("does not match --check-against-index", stderr_buf.getvalue())


class TestExportHfBf16TransformersRoundTrip(unittest.TestCase):
    """Mandatory offline CPU `transformers` loader round-trip tests (NO skip when installed)."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp = Path(self._tmp.name)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _require_transformers(self):
        try:
            import torch  # type: ignore
            from transformers import Gemma4ForCausalLM, Gemma4ForConditionalGeneration  # type: ignore
        except ImportError as exc:
            if os.environ.get("KSRE_ALLOW_SKIP_TRANSFORMERS_LOADER") == "1":
                self.skipTest(f"transformers/torch skipped via explicit opt-in: {exc}")
            self.fail(
                "Mandatory CPU transformers loader round-trip test requires transformers and torch "
                f"(run in the project .venv, or set KSRE_ALLOW_SKIP_TRANSFORMERS_LOADER=1 to opt out): {exc}"
            )
        return torch, Gemma4ForCausalLM, Gemma4ForConditionalGeneration

    def test_text_only_transformers_gemma4_for_causal_lm_round_trip(self) -> None:
        torch, Gemma4ForCausalLM, _ = self._require_transformers()
        src = self.tmp / "fused_text"
        out = self.tmp / "hf_text"
        src_payloads = _build_fused_gemma4_fixture(src, tie_word_embeddings=True, include_lm_head=False)

        with redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()):
            rc = E.main(["--input", str(src), "--output", str(out), "--mode", "text-only", "--verify"])
        self.assertEqual(rc, 0)

        model, loading_info = Gemma4ForCausalLM.from_pretrained(
            str(out),
            local_files_only=True,
            dtype=torch.bfloat16,
            device_map=None,
            output_loading_info=True,
        )
        self.assertEqual(list(loading_info["missing_keys"]), [])
        self.assertEqual(list(loading_info["unexpected_keys"]), [])
        self.assertEqual(list(loading_info["mismatched_keys"]), [])
        self.assertEqual(list(loading_info.get("error_msgs", [])), [])

        sd = model.state_dict()
        for src_key, expected_bytes in src_payloads.items():
            hf_key, _ = E.map_fused_key(src_key, mode="text-only")
            self.assertIn(hf_key, sd)
            t = sd[hf_key]
            self.assertEqual(t.dtype, torch.bfloat16)
            actual_bytes = t.detach().cpu().contiguous().view(torch.uint8).numpy().tobytes()
            self.assertEqual(actual_bytes, expected_bytes, f"Bit mismatch in loaded {hf_key}")
        # Tied lm_head.weight must match embed_tokens.weight bit-for-bit
        lm_bytes = sd["lm_head.weight"].detach().cpu().contiguous().view(torch.uint8).numpy().tobytes()
        self.assertEqual(lm_bytes, src_payloads["language_model.model.embed_tokens.weight"])

    def test_multimodal_transformers_gemma4_for_conditional_generation_round_trip(self) -> None:
        torch, _, Gemma4ForConditionalGeneration = self._require_transformers()
        src = self.tmp / "fused_mm"
        base = self.tmp / "base_mm"
        out = self.tmp / "hf_mm"
        fused_payloads = _build_fused_gemma4_fixture(src, tie_word_embeddings=True, include_lm_head=False, tag="fused_mm")
        base_payloads = _build_base_hf_multimodal_fixture(base, tie_word_embeddings=True, include_lm_head=False)

        with redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()):
            rc = E.main([
                "--input", str(src),
                "--base-hf-dir", str(base),
                "--output", str(out),
                "--mode", "multimodal",
                "--verify",
            ])
        self.assertEqual(rc, 0)

        model, loading_info = Gemma4ForConditionalGeneration.from_pretrained(
            str(out),
            local_files_only=True,
            dtype=torch.bfloat16,
            device_map=None,
            output_loading_info=True,
        )
        self.assertEqual(list(loading_info["missing_keys"]), [])
        self.assertEqual(list(loading_info["unexpected_keys"]), [])
        self.assertEqual(list(loading_info["mismatched_keys"]), [])
        self.assertEqual(list(loading_info.get("error_msgs", [])), [])

        sd = model.state_dict()
        # Every remapped language weight must match FUSED bytes bit-for-bit (and differ from base)
        for src_key, expected_bytes in fused_payloads.items():
            hf_key, _ = E.map_fused_key(src_key, mode="multimodal")
            self.assertIn(hf_key, sd)
            t = sd[hf_key]
            self.assertEqual(t.dtype, torch.bfloat16)
            actual_bytes = t.detach().cpu().contiguous().view(torch.uint8).numpy().tobytes()
            self.assertEqual(actual_bytes, expected_bytes, f"Fused text mismatch in {hf_key}")
            self.assertNotEqual(actual_bytes, base_payloads[hf_key])

        # Every vision weight must match BASE bytes bit-for-bit
        for vk, _ in _valid_gemma4_vision_specs():
            self.assertIn(vk, sd)
            t = sd[vk]
            self.assertEqual(t.dtype, torch.bfloat16)
            actual_bytes = t.detach().cpu().contiguous().view(torch.uint8).numpy().tobytes()
            self.assertEqual(actual_bytes, base_payloads[vk], f"Vision tensor mismatch in {vk}")


class TestExportHfBf16AtomicAndOverlapSafety(unittest.TestCase):
    """Tests for Finding 2: overlapping-path guard & atomic non-destructive overwrite."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp = Path(self._tmp.name)
        self.src = self.tmp / "fused"
        self.base = self.tmp / "base_hf"
        _build_fused_gemma4_fixture(self.src, tie_word_embeddings=True, include_lm_head=False)
        _build_base_hf_multimodal_fixture(self.base, tie_word_embeddings=True, include_lm_head=False)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _snapshot_dir(self, d: Path) -> Dict[str, bytes]:
        return {
            p.relative_to(d).as_posix(): p.read_bytes()
            for p in sorted(d.rglob("*"))
            if p.is_file()
        }

    def test_overlapping_paths_rejected_without_touching_source(self) -> None:
        src_before = self._snapshot_dir(self.src)
        base_before = self._snapshot_dir(self.base)

        link_to_src = self.tmp / "symlink_to_src"
        link_to_src.symlink_to(self.src)

        bad_outputs = [
            (self.src, "text-only", None),
            (self.src / "nested_out", "text-only", None),
            (self.tmp, "text-only", None),  # parent of src
            (link_to_src, "text-only", None),
            (self.base, "multimodal", self.base),
            (self.base / "child_out", "multimodal", self.base),
        ]
        for out_path, mode, base_dir in bad_outputs:
            argv = ["--input", str(self.src), "--output", str(out_path), "--mode", mode, "--overwrite"]
            if base_dir is not None:
                argv.extend(["--base-hf-dir", str(base_dir)])
            stderr_buf = io.StringIO()
            with redirect_stderr(stderr_buf):
                rc = E.main(argv)
            self.assertNotEqual(rc, 0, f"Expected overlap failure for {out_path}")
            self.assertIn("overlaps", stderr_buf.getvalue())

        self.assertEqual(self._snapshot_dir(self.src), src_before)
        self.assertEqual(self._snapshot_dir(self.base), base_before)

    def test_overwrite_preserves_prior_export_byte_for_byte_on_injected_shard2_failure(self) -> None:
        out = self.tmp / "existing_export"
        with redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()):
            rc = E.main(["--input", str(self.src), "--output", str(out), "--mode", "text-only", "--verify"])
        self.assertEqual(rc, 0)
        prior_snapshot = self._snapshot_dir(out)

        real_write_shard = E._write_streaming_shard
        call_count = {"n": 0}

        def failing_on_second_shard(*args, **kwargs):
            call_count["n"] += 1
            if call_count["n"] == 2:
                raise E.SafetensorsFormatError("Injected disk error during shard 2")
            return real_write_shard(*args, **kwargs)

        stderr_buf = io.StringIO()
        with mock.patch.object(E, "_write_streaming_shard", side_effect=failing_on_second_shard):
            with redirect_stderr(stderr_buf):
                rc_fail = E.main([
                    "--input", str(self.src),
                    "--output", str(out),
                    "--mode", "text-only",
                    "--overwrite",
                    "--verify",
                ])
        self.assertNotEqual(rc_fail, 0)
        self.assertIn("Injected disk error", stderr_buf.getvalue())

        # Every file in the prior valid export MUST remain byte-for-byte identical,
        # and no leftover .staging or .backup sibling directories may remain!
        self.assertEqual(self._snapshot_dir(out), prior_snapshot)
        leftovers = [p.name for p in self.tmp.iterdir() if ".staging." in p.name or ".backup." in p.name]
        self.assertEqual(leftovers, [])

    def test_concurrent_overwrite_false_race_preserves_second_writer_and_raises_file_exists(self) -> None:
        out = self.tmp / "raced_output"
        winner_src = self.tmp / "winner_src"
        _build_fused_gemma4_fixture(winner_src, tag="winner_v2")
        winner_plan = E.build_export_plan(winner_src, mode="text-only")
        first_plan = E.build_export_plan(self.src, mode="text-only")

        winner_snapshot: Dict[str, bytes] = {}
        raced = {"done": False}

        def simulate_second_writer_publishing(_staging: Path, target_out: Path) -> None:
            if raced["done"]:
                return
            raced["done"] = True
            # Second writer publishes a complete valid export to target_out AFTER first writer
            # passed its initial existence check and finished staging!
            E.execute_export(winner_plan, target_out, overwrite=False, verify=True, quiet=True)
            winner_snapshot.update(self._snapshot_dir(target_out))

        with mock.patch.object(E, "_before_promote_hook", side_effect=simulate_second_writer_publishing):
            with self.assertRaises(FileExistsError):
                E.execute_export(first_plan, out, overwrite=False, verify=True, quiet=True)

        # Winning second writer's export MUST remain byte-for-byte intact and staging cleaned up!
        self.assertTrue(winner_snapshot, "Second writer did not publish")
        self.assertEqual(self._snapshot_dir(out), winner_snapshot)
        leftovers = [p.name for p in self.tmp.iterdir() if ".staging." in p.name or ".backup." in p.name]
        self.assertEqual(leftovers, [])

    def test_overwrite_true_atomic_exchange_has_no_missing_gap_and_handles_interruptions(self) -> None:
        out = self.tmp / "live_export"
        src_v2 = self.tmp / "fused_v2"
        _build_fused_gemma4_fixture(src_v2, tag="fused_v2")

        plan_v1 = E.build_export_plan(self.src, mode="text-only")
        plan_v2 = E.build_export_plan(src_v2, mode="text-only")

        E.execute_export(plan_v1, out, overwrite=False, verify=True, quiet=True)
        snap_v1 = self._snapshot_dir(out)

        # (a) Verify atomic exchange uses single-syscall swap and out never disappears
        real_exchange = E._atomic_exchange_dirs
        exchange_called = {"count": 0, "existed_before": False, "existed_after": False}

        def spy_exchange(src_d: Path, dst_d: Path) -> None:
            exchange_called["count"] += 1
            exchange_called["existed_before"] = dst_d.is_dir()
            real_exchange(src_d, dst_d)
            exchange_called["existed_after"] = dst_d.is_dir()

        with mock.patch.object(E, "_atomic_exchange_dirs", side_effect=spy_exchange):
            E.execute_export(plan_v2, out, overwrite=True, verify=True, quiet=True)

        self.assertEqual(exchange_called["count"], 1)
        self.assertTrue(exchange_called["existed_before"])
        self.assertTrue(exchange_called["existed_after"])
        snap_v2 = self._snapshot_dir(out)
        self.assertNotEqual(snap_v2, snap_v1)
        self.assertEqual(
            E.verify_export(plan_v2, out)["bit_exact_sha256"],
            True,
        )

        # (b) Failure BEFORE swap leaves v2 intact and accessible
        with mock.patch.object(E, "_atomic_exchange_dirs", side_effect=OSError("injected swap failure")):
            with self.assertRaises(OSError):
                E.execute_export(plan_v1, out, overwrite=True, verify=True, quiet=True)
        self.assertTrue(out.is_dir())
        self.assertEqual(self._snapshot_dir(out), snap_v2)

        # (c) Interruption AFTER swap (during old-dir cleanup) leaves complete verified v1 at out
        with mock.patch.object(E.shutil, "rmtree", side_effect=OSError("injected cleanup interrupt")):
            with self.assertRaises(OSError):
                E.execute_export(plan_v1, out, overwrite=True, verify=True, quiet=True)
        self.assertTrue(out.is_dir())
        self.assertEqual(
            E.verify_export(plan_v1, out)["bit_exact_sha256"],
            True,
        )


class TestExportHfBf16StrictConformanceAndArchitecture(unittest.TestCase):
    """Tests for Findings 3 & 4: architecture/shape/tie/base checks + strict safetensors + BF16 policy."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp = Path(self._tmp.name)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_layer1_global_attention_shape_mismatch_rejected(self) -> None:
        src = self.tmp / "bad_layer1_shape"
        # Wrongly set layer 1 q_proj to [16, 16] instead of [32, 16] (num_heads=2 * global_head_dim=16)
        _build_fused_gemma4_fixture(
            src,
            shape_overrides={
                "language_model.model.layers.1.self_attn.q_proj.weight": [16, 16],
                "language_model.model.layers.1.self_attn.o_proj.weight": [16, 16],
            },
        )
        stderr_buf = io.StringIO()
        with redirect_stderr(stderr_buf):
            rc = E.main(["--input", str(src), "--mode", "text-only", "--dry-run"])
        self.assertNotEqual(rc, 0)
        self.assertIn("shape mismatch", stderr_buf.getvalue())

    def test_multimodal_fused_vs_base_embedding_shape_mismatch_rejected(self) -> None:
        src = self.tmp / "fused_ok"
        base = self.tmp / "base_mismatched_embed"
        _build_fused_gemma4_fixture(src)
        # Base has [4, 4] embedding while fused has [64, 16]
        _build_base_hf_multimodal_fixture(
            base,
            text_shape_overrides={"model.language_model.embed_tokens.weight": [4, 4]},
        )
        stderr_buf = io.StringIO()
        with redirect_stderr(stderr_buf):
            rc = E.main([
                "--input", str(src),
                "--base-hf-dir", str(base),
                "--mode", "multimodal",
                "--dry-run",
            ])
        self.assertNotEqual(rc, 0)
        self.assertIn("Shape mismatch against --base-hf-dir", stderr_buf.getvalue())

    def test_multimodal_vision_patch_size_config_vs_weight_shape_mismatch_rejected(self) -> None:
        # Exact Reviewer repro: base vision_config sets patch_size=2 (requires [16, 12]),
        # while saved base shard contains patch_embedder.input_proj.weight [16, 48] (patch_size=4).
        src = self.tmp / "fused_mm_ok"
        base = self.tmp / "base_mm_bad_patch"
        out = self.tmp / "out_mm_must_not_exist"
        _build_fused_gemma4_fixture(src)
        _build_base_hf_multimodal_fixture(base)

        # Mutate base config.json vision_config.patch_size from 4 -> 2 without changing saved weights!
        cfg_path = base / "config.json"
        cfg = json.loads(cfg_path.read_text(encoding="utf-8"))
        cfg["vision_config"]["patch_size"] = 2
        cfg_path.write_text(json.dumps(cfg, indent=2), encoding="utf-8")

        err_dry = io.StringIO()
        with redirect_stderr(err_dry):
            rc_dry = E.main([
                "--input", str(src),
                "--base-hf-dir", str(base),
                "--mode", "multimodal",
                "--dry-run",
            ])
        self.assertNotEqual(rc_dry, 0)
        self.assertIn("vision/projector tensor shape mismatch", err_dry.getvalue())
        self.assertIn("[16, 48]", err_dry.getvalue())
        self.assertIn("[16, 12]", err_dry.getvalue())

        err_exp = io.StringIO()
        with redirect_stderr(err_exp):
            rc_exp = E.main([
                "--input", str(src),
                "--base-hf-dir", str(base),
                "--output", str(out),
                "--mode", "multimodal",
                "--verify",
            ])
        self.assertNotEqual(rc_exp, 0)
        self.assertFalse(out.exists())
        leftovers = [p.name for p in self.tmp.iterdir() if ".staging." in p.name]
        self.assertEqual(leftovers, [])

    def test_weight_tying_violations_rejected(self) -> None:
        # Case A: tie_word_embeddings=True but separate lm_head.weight present
        src_a = self.tmp / "tie_true_with_lm_head"
        _build_fused_gemma4_fixture(src_a, tie_word_embeddings=True, include_lm_head=True)
        err_a = io.StringIO()
        with redirect_stderr(err_a):
            self.assertNotEqual(E.main(["--input", str(src_a), "--mode", "text-only", "--dry-run"]), 0)
        self.assertIn("Weight-tying violation", err_a.getvalue())

        # Case B: tie_word_embeddings=False but lm_head.weight missing
        src_b = self.tmp / "tie_false_missing_lm_head"
        _build_fused_gemma4_fixture(src_b, tie_word_embeddings=False, include_lm_head=False)
        err_b = io.StringIO()
        with redirect_stderr(err_b):
            self.assertNotEqual(E.main(["--input", str(src_b), "--mode", "text-only", "--dry-run"]), 0)
        self.assertIn("Weight-tying violation", err_b.getvalue())

    def test_missing_indexed_shard_rejected_in_dry_run(self) -> None:
        src = self.tmp / "missing_shard"
        _build_fused_gemma4_fixture(src)
        (src / "model-00002-of-00002.safetensors").unlink()
        stderr_buf = io.StringIO()
        with redirect_stderr(stderr_buf):
            rc = E.main(["--input", str(src), "--mode", "text-only", "--dry-run"])
        self.assertNotEqual(rc, 0)
        self.assertIn("missing on disk", stderr_buf.getvalue())

    def test_trailing_extra_byte_rejected_in_dry_run_and_export(self) -> None:
        src = self.tmp / "trailing_byte"
        _build_fused_gemma4_fixture(src, trailing_shard_bytes=b"\x00")
        err_dry = io.StringIO()
        with redirect_stderr(err_dry):
            self.assertNotEqual(E.main(["--input", str(src), "--mode", "text-only", "--dry-run"]), 0)
        self.assertIn("Trailing or uncovered payload bytes", err_dry.getvalue())

        out = self.tmp / "out_trailing"
        err_exp = io.StringIO()
        with redirect_stderr(err_exp):
            self.assertNotEqual(E.main(["--input", str(src), "--output", str(out), "--mode", "text-only"]), 0)
        self.assertFalse(out.exists())

    def test_gapped_offsets_and_duplicate_json_header_keys_rejected(self) -> None:
        # Gapped offsets: [0, 8] then [12, 20]
        gap = self.tmp / "gap.safetensors"
        hdr = json.dumps({
            "a": {"dtype": "BF16", "shape": [4], "data_offsets": [0, 8]},
            "b": {"dtype": "BF16", "shape": [4], "data_offsets": [12, 20]},
        }).encode("utf-8")
        gap.write_bytes(struct.pack("<Q", len(hdr)) + hdr + b"\x00" * 20)
        with self.assertRaises(E.SafetensorsFormatError):
            E.read_safetensors_header(gap)

        # Duplicate JSON key in safetensors header
        dup = self.tmp / "dup.safetensors"
        raw_hdr = (
            b'{"a":{"dtype":"BF16","shape":[4],"data_offsets":[0,8]},'
            b'"a":{"dtype":"BF16","shape":[4],"data_offsets":[0,8]}}'
        )
        dup.write_bytes(struct.pack("<Q", len(raw_hdr)) + raw_hdr + b"\x00" * 8)
        with self.assertRaises(E.SafetensorsFormatError):
            E.read_safetensors_header(dup)

    def test_fp32_input_rejected_under_default_bf16_policy(self) -> None:
        src = self.tmp / "fp32_src"
        _build_fused_gemma4_fixture(src, dtype="F32")
        err_dry = io.StringIO()
        with redirect_stderr(err_dry):
            self.assertNotEqual(E.main(["--input", str(src), "--mode", "text-only", "--dry-run"]), 0)
        self.assertIn("Dtype policy violation", err_dry.getvalue())

        out = self.tmp / "fp32_out"
        err_exp = io.StringIO()
        with redirect_stderr(err_exp):
            self.assertNotEqual(E.main(["--input", str(src), "--output", str(out), "--mode", "text-only"]), 0)
        self.assertFalse(out.exists())

    def test_unexpected_unmapped_quant_and_duplicate_keys_rejected(self) -> None:
        for label, bad_key, expected_err in (
            ("unmapped", "vision_tower.encoder.weight", "Unexpected/unmapped tensor key"),
            ("quant", "language_model.model.layers.0.mlp.gate_proj.scales", "Quantization sidecar"),
        ):
            src = self.tmp / f"bad_{label}"
            src.mkdir()
            (src / "config.json").write_text(json.dumps(_sample_mlx_fused_config()), encoding="utf-8")
            _write_synthetic_safetensors(
                src / "model.safetensors",
                {bad_key: ("BF16", [4], _bf16_bytes(label, 4))},
            )
            err = io.StringIO()
            with redirect_stderr(err):
                self.assertNotEqual(E.main(["--input", str(src), "--mode", "text-only", "--dry-run"]), 0)
            self.assertIn(expected_err, err.getvalue())

        # Duplicate mapped key across two keys in same shard
        dup_src = self.tmp / "dup_mapped"
        dup_src.mkdir()
        (dup_src / "config.json").write_text(json.dumps(_sample_mlx_fused_config()), encoding="utf-8")
        _write_synthetic_safetensors(
            dup_src / "model.safetensors",
            {
                "language_model.model.norm.weight": ("BF16", [16], _bf16_bytes("d1", 16)),
                "model.language_model.norm.weight": ("BF16", [16], _bf16_bytes("d2", 16)),
            },
        )
        err_dup = io.StringIO()
        with redirect_stderr(err_dup):
            self.assertNotEqual(E.main(["--input", str(dup_src), "--mode", "text-only", "--dry-run"]), 0)
        self.assertIn("Duplicate mapped target key", err_dup.getvalue())

    def test_dry_run_writes_zero_files_and_nonempty_output_refused_without_overwrite(self) -> None:
        src = self.tmp / "dry_src"
        _build_fused_gemma4_fixture(src)
        out = self.tmp / "must_not_exist"
        with redirect_stdout(io.StringIO()):
            self.assertEqual(E.main(["--input", str(src), "--output", str(out), "--mode", "text-only", "--dry-run"]), 0)
        self.assertFalse(out.exists())

        out.mkdir()
        (out / "existing.txt").write_text("keep", encoding="utf-8")
        err = io.StringIO()
        with redirect_stderr(err):
            self.assertNotEqual(E.main(["--input", str(src), "--output", str(out), "--mode", "text-only"]), 0)
        self.assertIn("already exists", err.getvalue())


class TestRewriteConfigMultimodalEos(unittest.TestCase):
    """Top-level eos_token_id handling of rewrite_config in multimodal mode (synthetic dicts)."""

    @staticmethod
    def _base(eos):
        cfg = {"model_type": "gemma4", "text_config": {"model_type": "gemma4_text", "eos_token_id": 1}}
        if eos is not None:
            cfg["eos_token_id"] = eos
        return cfg

    def test_source_list_kept_over_base_list(self) -> None:
        src = {"model_type": "gemma4_text", "eos_token_id": [1, 106, 50], "text_config": {"eos_token_id": 1}}
        out = E.rewrite_config(src, "multimodal", self._base([1, 106]))
        self.assertEqual(out["eos_token_id"], [1, 106, 50])
        self.assertEqual(out["text_config"]["eos_token_id"], 1)

    def test_base_list_not_downgraded_to_scalar(self) -> None:
        src = {"model_type": "gemma4_text", "eos_token_id": 1, "text_config": {"eos_token_id": 1}}
        out = E.rewrite_config(src, "multimodal", self._base([1, 106]))
        self.assertEqual(out["eos_token_id"], [1, 106])

    def test_no_source_list_keeps_base_value(self) -> None:
        src = {"model_type": "gemma4_text", "text_config": {"eos_token_id": 1}}
        out = E.rewrite_config(src, "multimodal", self._base([1, 106]))
        self.assertEqual(out["eos_token_id"], [1, 106])
        out = E.rewrite_config(src, "multimodal", self._base(None))
        self.assertNotIn("eos_token_id", out)


if __name__ == "__main__":
    unittest.main()
