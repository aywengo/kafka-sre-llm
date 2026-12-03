"""Offline CPU-only unit tests for scripts/export_hf_bf16.py.

Uses tiny (<100 KB) synthetic BF16 multi-shard safetensors fixtures modeled
directly on the Gemma 4 `mlx_lm fuse` key layout and config.json structure.
Zero GPU, zero MLX, zero PyTorch imports, zero external file dependencies.
"""

from __future__ import annotations

import hashlib
import io
import json
import struct
import sys
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from typing import Dict, List, Tuple

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import export_hf_bf16 as E  # noqa: E402


def _write_synthetic_safetensors(
    path: Path,
    tensors: Dict[str, Tuple[str, List[int], bytes]],
    metadata: Dict[str, str] | None = None,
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
    path.write_bytes(struct.pack("<Q", len(header_bytes)) + header_bytes + b"".join(chunks))


def _bf16_bytes(seed_tag: str, numel: int) -> bytes:
    """Generate deterministic non-trivial BF16 raw bytes (2 bytes/element)."""
    out = bytearray()
    counter = 0
    while len(out) < numel * 2:
        digest = hashlib.sha256(f"{seed_tag}:{counter}".encode("utf-8")).digest()
        out.extend(digest)
        counter += 1
    return bytes(out[: numel * 2])


def _sample_mlx_fused_config(*, with_mlx_quant: bool = False) -> Dict[str, object]:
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
            "max_position_embeddings": 1024,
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
            "sliding_window": 128,
            "tie_word_embeddings": True,
            "use_bidirectional_attention": "vision",
            "use_cache": True,
            "use_double_wide_mlp": False,
            "vocab_size": 64,
            "vocab_size_per_layer_input": 64,
        },
        "tie_word_embeddings": True,
        "transformers_version": "5.5.0.dev0",
        "video_token_id": 258884,
        "vision_soft_tokens_per_image": 280,
    }
    if with_mlx_quant:
        cfg["quantization"] = {"bits": 4, "group_size": 64}
        cfg["quantization_config"] = {"bits": 4, "group_size": 64}
    return cfg


def _build_fused_gemma4_fixture(
    root: Path,
    *,
    include_lm_head: bool = False,
    with_mlx_quant_cfg: bool = False,
    tag: str = "fused",
) -> Dict[str, bytes]:
    """Create a tiny 2-shard BF16 fixture covering all 16 Gemma4 text key patterns."""
    root.mkdir(parents=True, exist_ok=True)
    (root / "config.json").write_text(
        json.dumps(_sample_mlx_fused_config(with_mlx_quant=with_mlx_quant_cfg), indent=2),
        encoding="utf-8",
    )
    # Companion files + stray non-allowlisted files
    (root / "tokenizer.json").write_text('{"version":"1.0"}\n', encoding="utf-8")
    (root / "tokenizer_config.json").write_text('{"tokenizer_class":"GemmaTokenizer"}\n', encoding="utf-8")
    (root / "chat_template.jinja").write_text("{{ bos_token }}", encoding="utf-8")
    (root / "generation_config.json").write_text('{"eos_token_id":[1,106,50]}\n', encoding="utf-8")
    (root / "README.md").write_text("# ignored readme\n", encoding="utf-8")
    (root / "stray_secret.txt").write_text("must-not-be-copied\n", encoding="utf-8")

    # Exact 16 Gemma4 key patterns observed in mlx_lm fuse output (across 2 layers)
    shard1_specs = [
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
    shard2_specs = [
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
        ("language_model.model.layers.1.self_attn.o_proj.weight", [16, 16]),
        ("language_model.model.layers.1.self_attn.q_norm.weight", [16]),
        ("language_model.model.layers.1.self_attn.q_proj.weight", [16, 16]),
        ("language_model.model.layers.1.norm_unused_placeholder", [1]),  # removed below
    ]
    shard2_specs.pop()
    shard2_specs.append(("language_model.model.norm.weight", [16]))
    if include_lm_head:
        shard2_specs.append(("language_model.lm_head.weight", [64, 16]))

    raw_payloads: Dict[str, bytes] = {}
    weight_map: Dict[str, str] = {}
    total_size = 0
    total_params = 0

    for shard_name, specs in (
        ("model-00001-of-00002.safetensors", shard1_specs),
        ("model-00002-of-00002.safetensors", shard2_specs),
    ):
        shard_tensors: Dict[str, Tuple[str, List[int], bytes]] = {}
        for key, shape in specs:
            numel = 1
            for d in shape:
                numel *= d
            payload = _bf16_bytes(f"{tag}:{key}", numel)
            shard_tensors[key] = ("BF16", shape, payload)
            raw_payloads[key] = payload
            weight_map[key] = shard_name
            total_size += len(payload)
            total_params += numel
        _write_synthetic_safetensors(root / shard_name, shard_tensors)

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
    fused_keys: List[str],
) -> Dict[str, bytes]:
    """Create a synthetic HF Gemma4ForConditionalGeneration base dir with text + vision tensors."""
    root.mkdir(parents=True, exist_ok=True)
    cfg = _sample_mlx_fused_config()
    cfg["vision_config"] = {
        "model_type": "gemma4_vision",
        "hidden_size": 16,
        "num_hidden_layers": 2,
        "patch_size": 16,
    }
    (root / "config.json").write_text(json.dumps(cfg, indent=2), encoding="utf-8")
    (root / "preprocessor_config.json").write_text('{"size": 224}\n', encoding="utf-8")

    # Map fused keys into HF multimodal language keys (with distinct "base" weights)
    text_tensors: Dict[str, Tuple[str, List[int], bytes]] = {}
    vision_tensors: Dict[str, Tuple[str, List[int], bytes]] = {}
    weight_map: Dict[str, str] = {}
    base_payloads: Dict[str, bytes] = {}

    for fk in fused_keys:
        hf_key, _ = E.map_fused_key(fk, mode="multimodal")
        shape = [4, 4]
        payload = _bf16_bytes(f"base_text:{hf_key}", 16)
        text_tensors[hf_key] = ("BF16", shape, payload)
        weight_map[hf_key] = "model-00001-of-00002.safetensors"
        base_payloads[hf_key] = payload

    vision_specs = [
        ("model.vision_tower.patch_embedder.weight", [16, 8]),
        ("model.vision_tower.encoder.layers.0.self_attn.q_proj.weight", [16, 16]),
        ("model.embed_vision.embedding_projection.weight", [16, 16]),
        ("model.multi_modal_projector.linear.weight", [16, 16]),
    ]
    for vk, shape in vision_specs:
        numel = shape[0] * shape[1]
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
            self.src, include_lm_head=True, with_mlx_quant_cfg=True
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
                "--expected-dtype", "BF16",
                "--json",
            ])
        self.assertEqual(rc, 0, msg=stderr_buf.getvalue())
        manifest = json.loads(stdout_buf.getvalue())
        self.assertTrue(manifest["verified"])
        self.assertEqual(manifest["mode"], "text-only")
        self.assertEqual(manifest["tensor_count"], len(self.src_payloads))
        self.assertEqual(manifest["shard_count"], 2)
        self.assertEqual(manifest["dtypes"], {"BF16": len(self.src_payloads)})
        self.assertTrue(manifest["verification_summary"]["bit_exact_sha256"])

        # Check config.json rewrite
        cfg = json.loads((self.out / "config.json").read_text(encoding="utf-8"))
        self.assertEqual(cfg["architectures"], ["Gemma4ForCausalLM"])
        self.assertEqual(cfg["model_type"], "gemma4_text")
        self.assertEqual(cfg["dtype"], "bfloat16")
        self.assertEqual(cfg["torch_dtype"], "bfloat16")
        self.assertEqual(cfg["eos_token_id"], [1, 106, 50])
        self.assertEqual(cfg["hidden_size"], 16)
        self.assertEqual(cfg["vocab_size"], 64)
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

        # Check allowlisted companion files copied and stray files excluded
        for allowed in ("tokenizer.json", "tokenizer_config.json", "chat_template.jinja", "generation_config.json"):
            self.assertTrue((self.out / allowed).is_file(), f"missing {allowed}")
        self.assertFalse((self.out / "stray_secret.txt").exists())
        self.assertFalse((self.out / "README.md").exists())

        # Check model.safetensors.index.json keys and exact per-tensor SHA-256 against raw source payloads
        out_index = json.loads((self.out / "model.safetensors.index.json").read_text(encoding="utf-8"))
        wm = out_index["weight_map"]
        self.assertIn("model.embed_tokens.weight", wm)
        self.assertIn("model.layers.0.layer_scalar", wm)
        self.assertIn("model.norm.weight", wm)
        self.assertIn("lm_head.weight", wm)
        self.assertFalse(any(k.startswith("language_model.") for k in wm))

        for src_key, expected_bytes in self.src_payloads.items():
            target_key, _ = E.map_fused_key(src_key, mode="text-only")
            shard_path = self.out / wm[target_key]
            hdr = E.read_safetensors_header(shard_path)
            spec = hdr.tensors[target_key]
            self.assertEqual(spec.dtype, "BF16")
            with shard_path.open("rb") as f:
                f.seek(hdr.data_start_offset + spec.data_offsets[0])
                actual_bytes = f.read(spec.nbytes)
            self.assertEqual(
                hashlib.sha256(actual_bytes).hexdigest(),
                hashlib.sha256(expected_bytes).hexdigest(),
            )

        # Verify manifest file written on disk matches stdout
        disk_manifest = json.loads((self.out / "export_manifest.json").read_text(encoding="utf-8"))
        self.assertEqual(disk_manifest["tensor_count"], manifest["tensor_count"])
        for shard_name, info in disk_manifest["shards"].items():
            actual_shard_sha = hashlib.sha256((self.out / shard_name).read_bytes()).hexdigest()
            self.assertEqual(info["sha256"], actual_shard_sha)

        # Optional Rust safetensors cross-validation when safetensors is installed
        try:
            from safetensors import safe_open  # type: ignore
        except ImportError:
            safe_open = None  # type: ignore
        if safe_open is not None:
            for shard_name in disk_manifest["shards"]:
                with safe_open(str(self.out / shard_name), framework="numpy") as sf:
                    self.assertEqual(sf.metadata().get("format"), "pt")
                    for k in sf.keys():
                        self.assertEqual(sf.get_slice(k).get_dtype(), "BF16")

    def test_idempotent_hf_multimodal_language_keys_in_text_only_mode(self) -> None:
        hf_in = self.tmp / "hf_text_in"
        hf_in.mkdir()
        (hf_in / "config.json").write_text(json.dumps(_sample_mlx_fused_config()), encoding="utf-8")
        p1 = _bf16_bytes("hf:embed", 32)
        p2 = _bf16_bytes("hf:lm_head", 32)
        _write_synthetic_safetensors(
            hf_in / "model.safetensors",
            {
                "model.language_model.embed_tokens.weight": ("BF16", [4, 8], p1),
                "lm_head.weight": ("BF16", [4, 8], p2),
            },
        )
        out_dir = self.tmp / "hf_text_out"
        stdout_buf = io.StringIO()
        stderr_buf = io.StringIO()
        with redirect_stdout(stdout_buf), redirect_stderr(stderr_buf):
            rc = E.main(["--input", str(hf_in), "--output", str(out_dir), "--mode", "text-only", "--verify"])
        self.assertEqual(rc, 0, msg=stderr_buf.getvalue())
        idx = json.loads((out_dir / "model.safetensors.index.json").read_text(encoding="utf-8"))
        self.assertEqual(set(idx["weight_map"].keys()), {"model.embed_tokens.weight", "lm_head.weight"})

    def test_verify_only_detects_bit_flip_corruption(self) -> None:
        with redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()):
            rc = E.main(["--input", str(self.src), "--output", str(self.out), "--mode", "text-only"])
        self.assertEqual(rc, 0)
        # Verify-only passes before tampering
        with redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()):
            rc_ok = E.main(["--input", str(self.src), "--output", str(self.out), "--mode", "text-only", "--verify-only"])
        self.assertEqual(rc_ok, 0)
        # Flip one byte in the payload of shard 1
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
            rc_ok = E.main(["--input", str(self.src), "--mode", "text-only", "--dry-run", "--check-against-index", str(ref_ok)])
        self.assertEqual(rc_ok, 0)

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


class TestExportHfBf16Multimodal(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp = Path(self._tmp.name)
        self.src = self.tmp / "fused"
        self.base = self.tmp / "base_hf"
        self.out = self.tmp / "exported_mm"
        self.fused_payloads = _build_fused_gemma4_fixture(self.src, include_lm_head=False, tag="fused_mm")
        self.base_payloads = _build_base_hf_multimodal_fixture(
            self.base, sorted(self.fused_payloads.keys())
        )

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_multimodal_export_merges_fused_text_and_base_vision_bit_for_bit(self) -> None:
        stdout_buf = io.StringIO()
        stderr_buf = io.StringIO()
        with redirect_stdout(stdout_buf), redirect_stderr(stderr_buf):
            rc = E.main([
                "--input", str(self.src),
                "--base-hf-dir", str(self.base),
                "--output", str(self.out),
                "--mode", "multimodal",
                "--verify",
                "--json",
            ])
        self.assertEqual(rc, 0, msg=stderr_buf.getvalue())
        manifest = json.loads(stdout_buf.getvalue())
        self.assertTrue(manifest["verified"])
        self.assertEqual(manifest["mode"], "multimodal")
        self.assertEqual(manifest["tensor_count"], len(self.base_payloads))

        # Config preserves Gemma4ForConditionalGeneration + base vision_config
        cfg = json.loads((self.out / "config.json").read_text(encoding="utf-8"))
        self.assertEqual(cfg["architectures"], ["Gemma4ForConditionalGeneration"])
        self.assertEqual(cfg["model_type"], "gemma4")
        self.assertIn("vision_config", cfg)
        self.assertEqual(cfg["vision_config"]["model_type"], "gemma4_vision")
        self.assertTrue((self.out / "preprocessor_config.json").is_file())

        # Verify exported text weights match FUSED bytes (not base bytes), and vision weights match BASE bytes
        out_index = json.loads((self.out / "model.safetensors.index.json").read_text(encoding="utf-8"))
        wm = out_index["weight_map"]
        self.assertEqual(set(wm.keys()), set(self.base_payloads.keys()))

        # Spot-check a remapped text tensor equals fused payload
        fused_key = "language_model.model.embed_tokens.weight"
        hf_text_key = "model.language_model.embed_tokens.weight"
        hdr_t = E.read_safetensors_header(self.out / wm[hf_text_key])
        spec_t = hdr_t.tensors[hf_text_key]
        with (self.out / wm[hf_text_key]).open("rb") as f:
            f.seek(hdr_t.data_start_offset + spec_t.data_offsets[0])
            exported_text_bytes = f.read(spec_t.nbytes)
        self.assertEqual(exported_text_bytes, self.fused_payloads[fused_key])
        self.assertNotEqual(exported_text_bytes, self.base_payloads[hf_text_key])

        # Spot-check a vision tensor equals base payload bit-for-bit
        vision_key = "model.vision_tower.patch_embedder.weight"
        hdr_v = E.read_safetensors_header(self.out / wm[vision_key])
        spec_v = hdr_v.tensors[vision_key]
        with (self.out / wm[vision_key]).open("rb") as f:
            f.seek(hdr_v.data_start_offset + spec_v.data_offsets[0])
            exported_vision_bytes = f.read(spec_v.nbytes)
        self.assertEqual(exported_vision_bytes, self.base_payloads[vision_key])

    def test_multimodal_rejects_missing_base_hf_dir(self) -> None:
        stderr_buf = io.StringIO()
        with redirect_stderr(stderr_buf):
            rc = E.main(["--input", str(self.src), "--mode", "multimodal", "--dry-run"])
        self.assertNotEqual(rc, 0)
        self.assertIn("--base-hf-dir", stderr_buf.getvalue())

    def test_multimodal_rejects_keyset_mismatch_against_base(self) -> None:
        # Remove one key from fused index so keyset no longer matches base
        idx_path = self.src / "model.safetensors.index.json"
        idx = json.loads(idx_path.read_text(encoding="utf-8"))
        idx["weight_map"].pop("language_model.model.norm.weight")
        idx_path.write_text(json.dumps(idx), encoding="utf-8")

        stderr_buf = io.StringIO()
        with redirect_stderr(stderr_buf):
            rc = E.main([
                "--input", str(self.src),
                "--base-hf-dir", str(self.base),
                "--mode", "multimodal",
                "--dry-run",
            ])
        self.assertNotEqual(rc, 0)
        self.assertIn("keyset mismatch", stderr_buf.getvalue())


class TestExportHfBf16FailClosed(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp = Path(self._tmp.name)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_unexpected_unmapped_key_rejected(self) -> None:
        src = self.tmp / "bad_key"
        src.mkdir()
        (src / "config.json").write_text(json.dumps(_sample_mlx_fused_config()), encoding="utf-8")
        (src / "model.safetensors.index.json").write_text(
            json.dumps({
                "weight_map": {
                    "language_model.model.norm.weight": "model-00001-of-00001.safetensors",
                    "vision_tower.encoder.weight": "model-00001-of-00001.safetensors",
                }
            }),
            encoding="utf-8",
        )
        stderr_buf = io.StringIO()
        with redirect_stderr(stderr_buf):
            rc = E.main(["--input", str(src), "--mode", "text-only", "--dry-run"])
        self.assertNotEqual(rc, 0)
        self.assertIn("Unexpected/unmapped tensor key", stderr_buf.getvalue())

    def test_quantization_sidecar_key_rejected(self) -> None:
        src = self.tmp / "quant_key"
        src.mkdir()
        (src / "config.json").write_text(json.dumps(_sample_mlx_fused_config()), encoding="utf-8")
        (src / "model.safetensors.index.json").write_text(
            json.dumps({
                "weight_map": {
                    "language_model.model.layers.0.mlp.gate_proj.scales": "model-00001-of-00001.safetensors",
                }
            }),
            encoding="utf-8",
        )
        stderr_buf = io.StringIO()
        with redirect_stderr(stderr_buf):
            rc = E.main(["--input", str(src), "--mode", "text-only", "--dry-run"])
        self.assertNotEqual(rc, 0)
        self.assertIn("Quantization sidecar", stderr_buf.getvalue())

    def test_duplicate_mapped_target_key_rejected(self) -> None:
        src = self.tmp / "dup_key"
        src.mkdir()
        (src / "config.json").write_text(json.dumps(_sample_mlx_fused_config()), encoding="utf-8")
        (src / "model.safetensors.index.json").write_text(
            json.dumps({
                "weight_map": {
                    "language_model.model.norm.weight": "model-00001-of-00001.safetensors",
                    "model.language_model.norm.weight": "model-00001-of-00001.safetensors",
                }
            }),
            encoding="utf-8",
        )
        stderr_buf = io.StringIO()
        with redirect_stderr(stderr_buf):
            rc = E.main(["--input", str(src), "--mode", "text-only", "--dry-run"])
        self.assertNotEqual(rc, 0)
        self.assertIn("Duplicate mapped target key", stderr_buf.getvalue())

    def test_corrupt_truncated_safetensors_rejected(self) -> None:
        src = self.tmp / "corrupt"
        src.mkdir()
        (src / "config.json").write_text(json.dumps(_sample_mlx_fused_config()), encoding="utf-8")
        # Write header claiming 32 bytes payload, but truncate payload to 10 bytes
        hdr = json.dumps({
            "language_model.model.norm.weight": {
                "dtype": "BF16",
                "shape": [16],
                "data_offsets": [0, 32],
            }
        }).encode("utf-8")
        (src / "model-00001-of-00001.safetensors").write_bytes(
            struct.pack("<Q", len(hdr)) + hdr + b"\x00" * 10
        )
        (src / "model.safetensors.index.json").write_text(
            json.dumps({"weight_map": {"language_model.model.norm.weight": "model-00001-of-00001.safetensors"}}),
            encoding="utf-8",
        )
        out = self.tmp / "out_corrupt"
        stderr_buf = io.StringIO()
        with redirect_stderr(stderr_buf):
            rc = E.main(["--input", str(src), "--output", str(out), "--mode", "text-only"])
        self.assertNotEqual(rc, 0)
        self.assertIn("Out-of-bounds data_offsets", stderr_buf.getvalue())

    def test_dry_run_writes_zero_files(self) -> None:
        src = self.tmp / "dry_src"
        _build_fused_gemma4_fixture(src)
        out = self.tmp / "must_not_exist"
        stdout_buf = io.StringIO()
        with redirect_stdout(stdout_buf):
            rc = E.main(["--input", str(src), "--output", str(out), "--mode", "text-only", "--dry-run"])
        self.assertEqual(rc, 0)
        self.assertFalse(out.exists())
        self.assertIn("[DRY-RUN]", stdout_buf.getvalue())

    def test_existing_nonempty_output_rejected_without_overwrite(self) -> None:
        src = self.tmp / "src_ow"
        _build_fused_gemma4_fixture(src)
        out = self.tmp / "out_ow"
        out.mkdir()
        (out / "existing.txt").write_text("keep", encoding="utf-8")
        stderr_buf = io.StringIO()
        with redirect_stderr(stderr_buf):
            rc = E.main(["--input", str(src), "--output", str(out), "--mode", "text-only"])
        self.assertNotEqual(rc, 0)
        self.assertIn("not empty", stderr_buf.getvalue())

    def test_conflicting_tie_word_embeddings_rejected(self) -> None:
        cfg = _sample_mlx_fused_config()
        cfg["tie_word_embeddings"] = False
        with self.assertRaises(E.ConfigRewriteError):
            E.rewrite_config(cfg, mode="text-only")

    def test_overlapping_safetensors_offsets_rejected(self) -> None:
        bad = self.tmp / "overlap.safetensors"
        hdr = json.dumps({
            "language_model.model.a": {"dtype": "BF16", "shape": [4], "data_offsets": [0, 8]},
            "language_model.model.b": {"dtype": "BF16", "shape": [4], "data_offsets": [4, 12]},
        }).encode("utf-8")
        bad.write_bytes(struct.pack("<Q", len(hdr)) + hdr + b"\x00" * 12)
        with self.assertRaises(E.SafetensorsFormatError):
            E.read_safetensors_header(bad)

    def test_mismatched_tensor_nbytes_rejected(self) -> None:
        bad = self.tmp / "bad_len.safetensors"
        hdr = json.dumps({
            "language_model.model.a": {"dtype": "BF16", "shape": [4], "data_offsets": [0, 6]},
        }).encode("utf-8")
        bad.write_bytes(struct.pack("<Q", len(hdr)) + hdr + b"\x00" * 8)
        with self.assertRaises(E.SafetensorsFormatError):
            E.read_safetensors_header(bad)


if __name__ == "__main__":
    unittest.main()
