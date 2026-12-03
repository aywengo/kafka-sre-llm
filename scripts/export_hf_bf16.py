#!/usr/bin/env python3
"""Deterministic, streaming Hugging Face BF16 exporter & parity verifier.

Converts `mlx_lm fuse` BF16 checkpoints (such as Gemma 4 fused checkpoints whose
text tensors use `language_model.model.*` prefixes while `config.json` keeps
multimodal `Gemma4ForConditionalGeneration`) into canonical Hugging Face
checkpoints that load cleanly in `transformers`, `vLLM`, `SGLang`, `TRL`, and
`llama.cpp` on DGX Spark GB10 and other accelerators.

Design properties:
- Pure Python streaming binary safetensors rewriting: O(1) RAM regardless of
  checkpoint size (handles 60+ GB checkpoints with a 4 MiB copy buffer), zero
  GPU/MLX/PyTorch dependency, and guaranteed bit-for-bit BF16 payload identity.
- Fail-closed key remapping: every input tensor key must match an explicit rule;
  unmapped keys, duplicate target keys, quantization artifact keys, or
  corrupt/truncated safetensors files abort with a non-zero exit code.
- Metadata-only `--dry-run` mode: validates `config.json` and
  `model.safetensors.index.json` (or single-file header) without reading tensor
  payloads or writing any output files.
- Built-in `--verify` mode: independently re-reads source and exported shards
  and checks tensor count, shapes, dtypes, and per-tensor SHA-256 byte parity.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import shutil
import struct
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple

SCHEMA_VERSION = "1.0"
EXPORTER_ID = "scripts/export_hf_bf16.py"
COPY_CHUNK_BYTES = 4 * 1024 * 1024  # 4 MiB streaming buffer
MAX_SAFETENSORS_HEADER_BYTES = 100 * 1024 * 1024  # 100 MiB header sanity bound

SAFETENSORS_DTYPE_BYTES: Dict[str, int] = {
    "BOOL": 1,
    "U8": 1,
    "I8": 1,
    "F8_E5M2": 1,
    "F8_E4M3": 1,
    "I16": 2,
    "U16": 2,
    "F16": 2,
    "BF16": 2,
    "I32": 4,
    "U32": 4,
    "F32": 4,
    "I64": 8,
    "U64": 8,
    "F64": 8,
}

# Strictly allowlisted non-weight companion files copied from source checkpoint.
TEXT_COMPANION_ALLOWLIST: Tuple[str, ...] = (
    "tokenizer.json",
    "tokenizer_config.json",
    "tokenizer.model",
    "special_tokens_map.json",
    "added_tokens.json",
    "chat_template.jinja",
    "generation_config.json",
    "vocab.json",
    "merges.txt",
)

# Additional companion files allowed in multimodal mode (sourced from --base-hf-dir if absent in --input).
MULTIMODAL_COMPANION_ALLOWLIST: Tuple[str, ...] = (
    "preprocessor_config.json",
    "processor_config.json",
    "image_processor_config.json",
    "video_preprocessor_config.json",
)

# Quantization / MLX keys stripped from exported config.json.
MLX_CONFIG_STRIP_KEYS: Tuple[str, ...] = (
    "quantization",
    "quantization_config",
)

# Multimodal-only top-level config keys stripped in text-only mode.
MULTIMODAL_CONFIG_STRIP_KEYS: Tuple[str, ...] = (
    "text_config",
    "vision_config",
    "audio_config",
    "image_token_id",
    "video_token_id",
    "audio_token_id",
    "boi_token_id",
    "eoi_token_id",
    "boa_token_id",
    "eoa_token_id",
    "eoa_token_index",
    "vision_soft_tokens_per_image",
)

QUANTIZED_TENSOR_SUFFIXES: Tuple[str, ...] = (
    ".scales",
    ".biases",
)


class ExportError(Exception):
    """Base error for fail-closed export validation failures."""


class KeyMappingError(ExportError):
    """Raised on unmapped, disallowed, overlapping, or duplicate tensor keys."""


class SafetensorsFormatError(ExportError):
    """Raised on corrupt, truncated, or malformed safetensors files."""


class ConfigRewriteError(ExportError):
    """Raised when config.json cannot be safely rewritten."""


class VerificationError(ExportError):
    """Raised when post-export parity verification detects any mismatch."""


@dataclass(frozen=True)
class TensorSpec:
    name: str
    dtype: str
    shape: Tuple[int, ...]
    data_offsets: Tuple[int, int]

    @property
    def nbytes(self) -> int:
        return self.data_offsets[1] - self.data_offsets[0]

    @property
    def numel(self) -> int:
        return math.prod(self.shape) if self.shape else 1


@dataclass(frozen=True)
class SafetensorsHeader:
    path: Path
    header_len: int
    data_start_offset: int
    file_size: int
    metadata: Dict[str, str]
    tensors: Dict[str, TensorSpec]


@dataclass(frozen=True)
class PlannedTensor:
    source_key: str
    target_key: str
    source_dir: Path
    source_shard: str
    rule: str
    origin: str  # "fused_text" or "base_multimodal"


@dataclass(frozen=True)
class ExportPlan:
    mode: str
    source_dir: Path
    base_hf_dir: Optional[Path]
    planned_tensors: Tuple[PlannedTensor, ...]
    shard_groups: Tuple[Tuple[str, Tuple[PlannedTensor, ...]], ...]  # (out_shard_name, tensors)
    rule_counts: Dict[str, int]
    source_config: Dict[str, Any]
    target_config: Dict[str, Any]
    config_diff: Dict[str, Any]
    companion_files: Tuple[Tuple[str, Path], ...]  # (filename, source_path)


def _validate_safe_rel_shard_name(shard_name: str) -> None:
    if not isinstance(shard_name, str) or not shard_name:
        raise SafetensorsFormatError(f"Invalid shard filename: {shard_name!r}")
    p = Path(shard_name)
    if p.is_absolute() or ".." in p.parts or p.name != shard_name:
        raise SafetensorsFormatError(
            f"Unsafe shard path in index (must be plain filename): {shard_name!r}"
        )
    if not shard_name.endswith(".safetensors"):
        raise SafetensorsFormatError(f"Non-safetensors shard entry: {shard_name!r}")


def read_safetensors_header(path: Path) -> SafetensorsHeader:
    """Parse and strictly validate a safetensors binary header without reading tensor payloads."""
    if not path.is_file():
        raise SafetensorsFormatError(f"Safetensors file does not exist: {path}")

    file_size = path.stat().st_size
    if file_size < 8:
        raise SafetensorsFormatError(
            f"Truncated safetensors file ({file_size} bytes < 8): {path}"
        )

    with path.open("rb") as f:
        raw_len = f.read(8)
        if len(raw_len) != 8:
            raise SafetensorsFormatError(f"Could not read 8-byte header length: {path}")
        (header_len,) = struct.unpack("<Q", raw_len)

        if header_len == 0:
            raise SafetensorsFormatError(f"Zero-length safetensors header: {path}")
        if header_len > MAX_SAFETENSORS_HEADER_BYTES:
            raise SafetensorsFormatError(
                f"Safetensors header length {header_len} exceeds safety bound "
                f"{MAX_SAFETENSORS_HEADER_BYTES}: {path}"
            )
        if 8 + header_len > file_size:
            raise SafetensorsFormatError(
                f"Truncated safetensors header (needs {8 + header_len} bytes, "
                f"file has {file_size}): {path}"
            )

        raw_header = f.read(header_len)
        if len(raw_header) != header_len:
            raise SafetensorsFormatError(f"Short read on safetensors header: {path}")

    try:
        parsed = json.loads(raw_header.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise SafetensorsFormatError(f"Invalid UTF-8/JSON safetensors header in {path}: {exc}") from exc

    if not isinstance(parsed, dict):
        raise SafetensorsFormatError(f"Safetensors header must be a JSON object: {path}")

    payload_size = file_size - (8 + header_len)
    metadata: Dict[str, str] = {}
    tensors: Dict[str, TensorSpec] = {}
    intervals: List[Tuple[int, int, str]] = []

    for key, val in parsed.items():
        if key == "__metadata__":
            if not isinstance(val, dict) or not all(
                isinstance(mk, str) and isinstance(mv, str) for mk, mv in val.items()
            ):
                raise SafetensorsFormatError(
                    f"Invalid __metadata__ block in safetensors header: {path}"
                )
            metadata = dict(val)
            continue

        if not isinstance(val, dict):
            raise SafetensorsFormatError(f"Tensor header entry for {key!r} is not an object: {path}")

        dtype = val.get("dtype")
        shape = val.get("shape")
        offsets = val.get("data_offsets")

        if not isinstance(dtype, str) or dtype not in SAFETENSORS_DTYPE_BYTES:
            raise SafetensorsFormatError(
                f"Unsupported or invalid dtype {dtype!r} for tensor {key!r} in {path}"
            )
        if not isinstance(shape, list) or not all(
            isinstance(d, int) and not isinstance(d, bool) and d >= 0 for d in shape
        ):
            raise SafetensorsFormatError(
                f"Invalid shape {shape!r} for tensor {key!r} in {path}"
            )
        if (
            not isinstance(offsets, list)
            or len(offsets) != 2
            or not all(isinstance(o, int) and not isinstance(o, bool) for o in offsets)
        ):
            raise SafetensorsFormatError(
                f"Invalid data_offsets {offsets!r} for tensor {key!r} in {path}"
            )

        start, end = offsets[0], offsets[1]
        if start < 0 or end < start or end > payload_size:
            raise SafetensorsFormatError(
                f"Out-of-bounds data_offsets [{start}, {end}] (payload_size={payload_size}) "
                f"for tensor {key!r} in {path}"
            )

        expected_nbytes = (math.prod(shape) if shape else 1) * SAFETENSORS_DTYPE_BYTES[dtype]
        if end - start != expected_nbytes:
            raise SafetensorsFormatError(
                f"Byte-length mismatch for tensor {key!r} in {path}: "
                f"offsets span {end - start} bytes, expected {expected_nbytes} "
                f"for dtype={dtype} shape={shape}"
            )

        tensors[key] = TensorSpec(
            name=key,
            dtype=dtype,
            shape=tuple(shape),
            data_offsets=(start, end),
        )
        intervals.append((start, end, key))

    # Reject overlapping non-empty tensor byte ranges.
    intervals.sort(key=lambda item: (item[0], item[1]))
    prev_end = 0
    prev_key = ""
    for start, end, key in intervals:
        if start < prev_end:
            raise SafetensorsFormatError(
                f"Overlapping tensor data_offsets in {path}: {prev_key!r} and {key!r}"
            )
        prev_end = end
        prev_key = key

    return SafetensorsHeader(
        path=path,
        header_len=header_len,
        data_start_offset=8 + header_len,
        file_size=file_size,
        metadata=metadata,
        tensors=tensors,
    )


def load_checkpoint_weight_map(checkpoint_dir: Path) -> Tuple[Dict[str, str], Dict[str, Any]]:
    """Read weight_map metadata from `model.safetensors.index.json` or single `model.safetensors` header."""
    if not checkpoint_dir.is_dir():
        raise ExportError(f"Checkpoint directory does not exist: {checkpoint_dir}")

    index_path = checkpoint_dir / "model.safetensors.index.json"
    single_path = checkpoint_dir / "model.safetensors"

    if index_path.is_file():
        try:
            raw = json.loads(index_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            raise ExportError(f"Failed to read {index_path}: {exc}") from exc
        if not isinstance(raw, dict) or not isinstance(raw.get("weight_map"), dict):
            raise ExportError(f"Invalid index JSON (missing weight_map dict): {index_path}")
        weight_map: Dict[str, str] = {}
        for k, v in raw["weight_map"].items():
            if not isinstance(k, str) or not k:
                raise ExportError(f"Invalid tensor key {k!r} in {index_path}")
            _validate_safe_rel_shard_name(v)
            weight_map[k] = v
        if not weight_map:
            raise ExportError(f"Empty weight_map in {index_path}")
        metadata = raw.get("metadata") if isinstance(raw.get("metadata"), dict) else {}
        return weight_map, dict(metadata)

    if single_path.is_file():
        header = read_safetensors_header(single_path)
        if not header.tensors:
            raise ExportError(f"Single safetensors file contains zero tensors: {single_path}")
        weight_map = {k: "model.safetensors" for k in sorted(header.tensors)}
        total_size = sum(t.nbytes for t in header.tensors.values())
        total_params = sum(t.numel for t in header.tensors.values())
        return weight_map, {"total_size": total_size, "total_parameters": total_params}

    raise ExportError(
        f"Neither model.safetensors.index.json nor model.safetensors found in {checkpoint_dir}"
    )


def map_fused_key(key: str, mode: str) -> Tuple[str, str]:
    """Map one fused checkpoint tensor key deterministically; fail closed on any unexpected key."""
    if not isinstance(key, str) or not key:
        raise KeyMappingError(f"Empty or non-string tensor key: {key!r}")

    for suffix in QUANTIZED_TENSOR_SUFFIXES:
        if key.endswith(suffix):
            raise KeyMappingError(
                f"Quantization sidecar tensor key {key!r} is not supported by BF16 exporter"
            )

    if mode == "text-only":
        if key.startswith("language_model.model."):
            rest = key[len("language_model.model."):]
            if not rest:
                raise KeyMappingError(f"Malformed key with empty suffix: {key!r}")
            return f"model.{rest}", "language_model.model.* -> model.*"
        if key.startswith("language_model.lm_head."):
            rest = key[len("language_model.lm_head."):]
            if not rest:
                raise KeyMappingError(f"Malformed key with empty suffix: {key!r}")
            return f"lm_head.{rest}", "language_model.lm_head.* -> lm_head.*"
        if key.startswith("model.language_model."):
            rest = key[len("model.language_model."):]
            if not rest:
                raise KeyMappingError(f"Malformed key with empty suffix: {key!r}")
            return f"model.{rest}", "model.language_model.* -> model.*"
        if key.startswith("lm_head."):
            rest = key[len("lm_head."):]
            if not rest:
                raise KeyMappingError(f"Malformed key with empty suffix: {key!r}")
            return f"lm_head.{rest}", "lm_head.* -> lm_head.*"
        raise KeyMappingError(
            f"Unexpected/unmapped tensor key in text-only mode: {key!r}. "
            "Expected prefix language_model.model.*, language_model.lm_head.*, "
            "model.language_model.*, or lm_head.*"
        )

    if mode == "multimodal":
        if key.startswith("language_model.model."):
            rest = key[len("language_model.model."):]
            if not rest:
                raise KeyMappingError(f"Malformed key with empty suffix: {key!r}")
            return f"model.language_model.{rest}", "language_model.model.* -> model.language_model.*"
        if key.startswith("language_model.lm_head."):
            rest = key[len("language_model.lm_head."):]
            if not rest:
                raise KeyMappingError(f"Malformed key with empty suffix: {key!r}")
            return f"lm_head.{rest}", "language_model.lm_head.* -> lm_head.*"
        if key.startswith("model.language_model."):
            rest = key[len("model.language_model."):]
            if not rest:
                raise KeyMappingError(f"Malformed key with empty suffix: {key!r}")
            return f"model.language_model.{rest}", "model.language_model.* -> model.language_model.*"
        if key.startswith("lm_head."):
            rest = key[len("lm_head."):]
            if not rest:
                raise KeyMappingError(f"Malformed key with empty suffix: {key!r}")
            return f"lm_head.{rest}", "lm_head.* -> lm_head.*"
        raise KeyMappingError(
            f"Unexpected/unmapped fused tensor key in multimodal mode: {key!r}. "
            "Fused input must contain only language-model tensors."
        )

    raise ExportError(f"Unsupported export mode: {mode!r}")


def _is_hf_multimodal_language_key(key: str) -> bool:
    return key.startswith("model.language_model.") or key.startswith("lm_head.")


def rewrite_config(
    source_config: Mapping[str, Any],
    mode: str,
    base_config: Optional[Mapping[str, Any]] = None,
) -> Dict[str, Any]:
    """Deterministically rewrite config.json for canonical HF text-only or multimodal loading."""
    if not isinstance(source_config, Mapping):
        raise ConfigRewriteError("Source config.json must be a JSON object")

    if mode == "text-only":
        src_text = source_config.get("text_config")
        if isinstance(src_text, Mapping):
            out: Dict[str, Any] = dict(src_text)
        elif source_config.get("model_type") == "gemma4_text":
            out = dict(source_config)
        else:
            raise ConfigRewriteError(
                "Cannot build text-only Gemma4ForCausalLM config: source config has "
                f"model_type={source_config.get('model_type')!r} and no 'text_config' dict"
            )

        # Check tie_word_embeddings agreement if specified in both places.
        if (
            "tie_word_embeddings" in source_config
            and isinstance(src_text, Mapping)
            and "tie_word_embeddings" in src_text
            and source_config["tie_word_embeddings"] != src_text["tie_word_embeddings"]
        ):
            raise ConfigRewriteError(
                "Conflicting tie_word_embeddings between top-level config "
                f"({source_config['tie_word_embeddings']!r}) and text_config "
                f"({src_text['tie_word_embeddings']!r})"
            )

        # Preserve richer top-level eos_token_id (e.g. [1, 106, 50] for Gemma 4 instruct).
        top_eos = source_config.get("eos_token_id")
        if isinstance(top_eos, list) and top_eos:
            out["eos_token_id"] = list(top_eos)
        elif "eos_token_id" not in out and top_eos is not None:
            out["eos_token_id"] = top_eos

        if "tie_word_embeddings" not in out and "tie_word_embeddings" in source_config:
            out["tie_word_embeddings"] = source_config["tie_word_embeddings"]

        if "transformers_version" in source_config and "transformers_version" not in out:
            out["transformers_version"] = source_config["transformers_version"]

        for key in (*MLX_CONFIG_STRIP_KEYS, *MULTIMODAL_CONFIG_STRIP_KEYS):
            out.pop(key, None)

        out["architectures"] = ["Gemma4ForCausalLM"]
        out["model_type"] = "gemma4_text"
        out["dtype"] = "bfloat16"
        out["torch_dtype"] = "bfloat16"
        return dict(sorted(out.items()))

    if mode == "multimodal":
        if base_config is None or not isinstance(base_config, Mapping):
            raise ConfigRewriteError(
                "Multimodal mode requires a valid config.json in --base-hf-dir"
            )
        out = dict(base_config)
        base_text = out.get("text_config") if isinstance(out.get("text_config"), Mapping) else {}
        src_text = (
            source_config.get("text_config")
            if isinstance(source_config.get("text_config"), Mapping)
            else {}
        )
        merged_text = dict(base_text)
        merged_text.update(src_text)
        for key in MLX_CONFIG_STRIP_KEYS:
            merged_text.pop(key, None)
        merged_text["model_type"] = "gemma4_text"
        merged_text["dtype"] = "bfloat16"
        merged_text["torch_dtype"] = "bfloat16"
        out["text_config"] = dict(sorted(merged_text.items()))

        for key in MLX_CONFIG_STRIP_KEYS:
            out.pop(key, None)

        out["architectures"] = ["Gemma4ForConditionalGeneration"]
        out["model_type"] = "gemma4"
        out["dtype"] = "bfloat16"
        out["torch_dtype"] = "bfloat16"
        return dict(sorted(out.items()))

    raise ExportError(f"Unsupported export mode: {mode!r}")


def compute_config_diff(before: Mapping[str, Any], after: Mapping[str, Any]) -> Dict[str, Any]:
    before_keys = set(before.keys())
    after_keys = set(after.keys())
    added = sorted(after_keys - before_keys)
    removed = sorted(before_keys - after_keys)
    changed: Dict[str, Dict[str, Any]] = {}
    for k in sorted(before_keys & after_keys):
        if before[k] != after[k]:
            changed[k] = {"before": before[k], "after": after[k]}
    return {"added": added, "removed": removed, "changed": changed}


def _collect_companion_files(
    source_dir: Path,
    mode: str,
    base_hf_dir: Optional[Path],
) -> Tuple[Tuple[str, Path], ...]:
    found: Dict[str, Path] = {}
    for name in TEXT_COMPANION_ALLOWLIST:
        candidate = source_dir / name
        if candidate.is_file():
            found[name] = candidate
        elif mode == "multimodal" and base_hf_dir is not None:
            base_cand = base_hf_dir / name
            if base_cand.is_file():
                found[name] = base_cand

    if mode == "multimodal" and base_hf_dir is not None:
        for name in MULTIMODAL_COMPANION_ALLOWLIST:
            candidate = source_dir / name
            if candidate.is_file():
                found[name] = candidate
            else:
                base_cand = base_hf_dir / name
                if base_cand.is_file():
                    found[name] = base_cand

    return tuple((k, found[k]) for k in sorted(found))


def build_export_plan(
    source_dir: Path,
    mode: str = "text-only",
    base_hf_dir: Optional[Path] = None,
    check_against_index: Optional[Path] = None,
) -> ExportPlan:
    """Build and strictly validate the full key-mapping, shard, and config export plan (metadata-only)."""
    if mode not in ("text-only", "multimodal"):
        raise ExportError(f"Invalid --mode {mode!r}; expected 'text-only' or 'multimodal'")

    if mode == "multimodal" and base_hf_dir is None:
        raise ExportError("--mode multimodal requires --base-hf-dir")

    src_cfg_path = source_dir / "config.json"
    if not src_cfg_path.is_file():
        raise ConfigRewriteError(f"Missing config.json in source directory: {src_cfg_path}")
    try:
        source_config = json.loads(src_cfg_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise ConfigRewriteError(f"Failed to parse {src_cfg_path}: {exc}") from exc

    base_config: Optional[Dict[str, Any]] = None
    if mode == "multimodal":
        assert base_hf_dir is not None
        base_cfg_path = base_hf_dir / "config.json"
        if not base_cfg_path.is_file():
            raise ConfigRewriteError(f"Missing config.json in --base-hf-dir: {base_cfg_path}")
        try:
            base_config = json.loads(base_cfg_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            raise ConfigRewriteError(f"Failed to parse {base_cfg_path}: {exc}") from exc

    target_config = rewrite_config(source_config, mode=mode, base_config=base_config)
    config_diff = compute_config_diff(source_config, target_config)

    src_weight_map, _ = load_checkpoint_weight_map(source_dir)

    planned: List[PlannedTensor] = []
    seen_targets: Dict[str, str] = {}
    rule_counts: Dict[str, int] = {}

    # Preserve source shard grouping deterministically.
    src_shards_order = sorted(set(src_weight_map.values()))
    tensors_by_src_shard: Dict[str, List[PlannedTensor]] = {s: [] for s in src_shards_order}

    for src_key in sorted(src_weight_map.keys()):
        src_shard = src_weight_map[src_key]
        target_key, rule = map_fused_key(src_key, mode=mode)
        if target_key in seen_targets:
            raise KeyMappingError(
                f"Duplicate mapped target key {target_key!r}: "
                f"from both {seen_targets[target_key]!r} and {src_key!r}"
            )
        seen_targets[target_key] = src_key
        rule_counts[rule] = rule_counts.get(rule, 0) + 1
        item = PlannedTensor(
            source_key=src_key,
            target_key=target_key,
            source_dir=source_dir,
            source_shard=src_shard,
            rule=rule,
            origin="fused_text",
        )
        planned.append(item)
        tensors_by_src_shard[src_shard].append(item)

    raw_shard_batches: List[Tuple[PlannedTensor, ...]] = [
        tuple(tensors_by_src_shard[s]) for s in src_shards_order if tensors_by_src_shard[s]
    ]

    if mode == "multimodal":
        assert base_hf_dir is not None
        base_weight_map, _ = load_checkpoint_weight_map(base_hf_dir)
        base_non_lang_by_shard: Dict[str, List[PlannedTensor]] = {}
        base_non_lang_keys: set[str] = set()

        for base_key in sorted(base_weight_map.keys()):
            if _is_hf_multimodal_language_key(base_key):
                continue
            if base_key in seen_targets:
                raise KeyMappingError(
                    f"Key overlap between fused text key ({seen_targets[base_key]!r}) "
                    f"and base non-language key ({base_key!r})"
                )
            seen_targets[base_key] = f"base:{base_key}"
            base_non_lang_keys.add(base_key)
            rule = "base_multimodal (preserved verbatim)"
            rule_counts[rule] = rule_counts.get(rule, 0) + 1
            base_shard = base_weight_map[base_key]
            item = PlannedTensor(
                source_key=base_key,
                target_key=base_key,
                source_dir=base_hf_dir,
                source_shard=base_shard,
                rule=rule,
                origin="base_multimodal",
            )
            planned.append(item)
            base_non_lang_by_shard.setdefault(base_shard, []).append(item)

        # Complete keyset check against --base-hf-dir index.
        expected_base_keys = set(base_weight_map.keys())
        exported_keys = set(seen_targets.keys())
        if exported_keys != expected_base_keys:
            missing = sorted(expected_base_keys - exported_keys)
            extra = sorted(exported_keys - expected_base_keys)
            raise KeyMappingError(
                f"Multimodal keyset mismatch against --base-hf-dir index: "
                f"missing={len(missing)} (sample={missing[:5]}), "
                f"extra={len(extra)} (sample={extra[:5]})"
            )

        for base_shard in sorted(base_non_lang_by_shard.keys()):
            raw_shard_batches.append(tuple(base_non_lang_by_shard[base_shard]))

    # Optional external reference index keyset check.
    if check_against_index is not None:
        if not check_against_index.is_file():
            raise ExportError(f"Reference index file not found: {check_against_index}")
        try:
            ref_raw = json.loads(check_against_index.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            raise ExportError(f"Failed to parse reference index {check_against_index}: {exc}") from exc
        if not isinstance(ref_raw, dict) or not isinstance(ref_raw.get("weight_map"), dict):
            raise ExportError(f"Invalid reference index JSON: {check_against_index}")
        ref_keys = set(ref_raw["weight_map"].keys())
        exported_keys = set(seen_targets.keys())
        if exported_keys != ref_keys:
            missing = sorted(ref_keys - exported_keys)
            extra = sorted(exported_keys - ref_keys)
            raise KeyMappingError(
                f"Exported keyset does not match --check-against-index {check_against_index}: "
                f"missing={len(missing)} (sample={missing[:5]}), "
                f"extra={len(extra)} (sample={extra[:5]})"
            )

    total_out_shards = len(raw_shard_batches)
    shard_groups: List[Tuple[str, Tuple[PlannedTensor, ...]]] = []
    for idx, batch in enumerate(raw_shard_batches, start=1):
        out_name = f"model-{idx:05d}-of-{total_out_shards:05d}.safetensors"
        sorted_batch = tuple(sorted(batch, key=lambda t: t.target_key))
        shard_groups.append((out_name, sorted_batch))

    companions = _collect_companion_files(source_dir, mode=mode, base_hf_dir=base_hf_dir)

    return ExportPlan(
        mode=mode,
        source_dir=source_dir,
        base_hf_dir=base_hf_dir,
        planned_tensors=tuple(sorted(planned, key=lambda t: t.target_key)),
        shard_groups=tuple(shard_groups),
        rule_counts=dict(sorted(rule_counts.items())),
        source_config=source_config,
        target_config=target_config,
        config_diff=config_diff,
        companion_files=companions,
    )


def _hash_file_slice(path: Path, offset: int, nbytes: int) -> str:
    h = hashlib.sha256()
    remaining = nbytes
    with path.open("rb") as f:
        f.seek(offset)
        while remaining > 0:
            chunk = f.read(min(COPY_CHUNK_BYTES, remaining))
            if not chunk:
                raise SafetensorsFormatError(
                    f"Unexpected EOF while hashing slice at offset {offset} ({nbytes} bytes) in {path}"
                )
            h.update(chunk)
            remaining -= len(chunk)
    return h.hexdigest()


def _validate_source_shards_against_plan(plan: ExportPlan) -> Dict[Tuple[Path, str], SafetensorsHeader]:
    """Read and validate all source shard headers and verify exact key accounting."""
    headers: Dict[Tuple[Path, str], SafetensorsHeader] = {}
    planned_by_source_shard: Dict[Tuple[Path, str], set[str]] = {}
    origins_by_source_shard: Dict[Tuple[Path, str], set[str]] = {}

    for item in plan.planned_tensors:
        shard_key = (item.source_dir, item.source_shard)
        planned_by_source_shard.setdefault(shard_key, set()).add(item.source_key)
        origins_by_source_shard.setdefault(shard_key, set()).add(item.origin)

    for (sdir, sname), expected_keys in sorted(planned_by_source_shard.items()):
        shard_path = sdir / sname
        hdr = read_safetensors_header(shard_path)
        actual_keys = set(hdr.tensors.keys())
        missing = sorted(expected_keys - actual_keys)
        if missing:
            raise SafetensorsFormatError(
                f"Shard {shard_path} is missing indexed tensor(s): {missing[:5]}"
            )
        # For fused_text shards, every tensor in the shard must be accounted for by the index.
        if origins_by_source_shard[(sdir, sname)] == {"fused_text"}:
            unindexed = sorted(actual_keys - expected_keys)
            if unindexed:
                raise SafetensorsFormatError(
                    f"Shard {shard_path} contains unindexed tensor(s): {unindexed[:5]}"
                )
        headers[(sdir, sname)] = hdr

    return headers


def _write_streaming_shard(
    out_path: Path,
    tensors: Sequence[PlannedTensor],
    src_headers: Mapping[Tuple[Path, str], SafetensorsHeader],
) -> Tuple[Dict[str, Any], Dict[str, int], int, int]:
    """Stream raw tensor bytes directly from source shard(s) into out_path with O(1) RAM."""
    header_obj: Dict[str, Any] = {"__metadata__": {"format": "pt"}}
    cursor = 0
    copy_ops: List[Tuple[Path, int, int, str]] = []
    dtypes: Dict[str, int] = {}
    total_bytes = 0
    total_params = 0

    for item in tensors:
        src_hdr = src_headers[(item.source_dir, item.source_shard)]
        spec = src_hdr.tensors[item.source_key]
        end = cursor + spec.nbytes
        header_obj[item.target_key] = {
            "dtype": spec.dtype,
            "shape": list(spec.shape),
            "data_offsets": [cursor, end],
        }
        copy_ops.append((src_hdr.path, src_hdr.data_start_offset + spec.data_offsets[0], spec.nbytes, item.target_key))
        cursor = end
        dtypes[spec.dtype] = dtypes.get(spec.dtype, 0) + 1
        total_bytes += spec.nbytes
        total_params += spec.numel

    header_bytes = json.dumps(header_obj, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    header_prefix = struct.pack("<Q", len(header_bytes))

    tmp_path = out_path.with_suffix(out_path.suffix + ".tmp")
    shard_hasher = hashlib.sha256()
    written_size = 0

    try:
        with tmp_path.open("wb") as out_f:
            out_f.write(header_prefix)
            shard_hasher.update(header_prefix)
            out_f.write(header_bytes)
            shard_hasher.update(header_bytes)
            written_size += len(header_prefix) + len(header_bytes)

            # Group consecutive reads or open source shard files cleanly.
            open_files: Dict[Path, Any] = {}
            try:
                for src_path, src_offset, nbytes, target_key in copy_ops:
                    src_f = open_files.get(src_path)
                    if src_f is None:
                        src_f = src_path.open("rb")
                        open_files[src_path] = src_f
                    src_f.seek(src_offset)
                    remaining = nbytes
                    while remaining > 0:
                        chunk = src_f.read(min(COPY_CHUNK_BYTES, remaining))
                        if not chunk:
                            raise SafetensorsFormatError(
                                f"Unexpected EOF reading tensor {target_key!r} from {src_path}"
                            )
                        out_f.write(chunk)
                        shard_hasher.update(chunk)
                        remaining -= len(chunk)
                        written_size += len(chunk)
            finally:
                for fh in open_files.values():
                    fh.close()

        os.replace(tmp_path, out_path)
    except Exception:
        if tmp_path.exists():
            tmp_path.unlink(missing_ok=True)
        raise

    shard_info = {
        "size_bytes": written_size,
        "tensor_count": len(tensors),
        "sha256": shard_hasher.hexdigest(),
    }
    return shard_info, dtypes, total_bytes, total_params


def verify_export(
    plan: ExportPlan,
    output_dir: Path,
    *,
    expected_dtype: Optional[str] = None,
) -> Dict[str, Any]:
    """Independently verify exported checkpoint parity against source checkpoint(s)."""
    if not output_dir.is_dir():
        raise VerificationError(f"Export output directory does not exist: {output_dir}")

    # 1. Verify config.json
    cfg_path = output_dir / "config.json"
    if not cfg_path.is_file():
        raise VerificationError(f"Missing exported config.json: {cfg_path}")
    exported_cfg = json.loads(cfg_path.read_text(encoding="utf-8"))
    if exported_cfg != plan.target_config:
        raise VerificationError("Exported config.json does not match planned target config")
    for forbidden in MLX_CONFIG_STRIP_KEYS:
        if forbidden in exported_cfg:
            raise VerificationError(f"Forbidden MLX key {forbidden!r} present in exported config.json")
    if plan.mode == "text-only":
        if exported_cfg.get("architectures") != ["Gemma4ForCausalLM"]:
            raise VerificationError(f"Unexpected architectures: {exported_cfg.get('architectures')!r}")
        if exported_cfg.get("model_type") != "gemma4_text":
            raise VerificationError(f"Unexpected model_type: {exported_cfg.get('model_type')!r}")
        for forbidden in ("vision_config", "audio_config", "text_config"):
            if forbidden in exported_cfg:
                raise VerificationError(f"Forbidden multimodal key {forbidden!r} in text-only config.json")
    else:
        if exported_cfg.get("architectures") != ["Gemma4ForConditionalGeneration"]:
            raise VerificationError(f"Unexpected architectures: {exported_cfg.get('architectures')!r}")
        if exported_cfg.get("model_type") != "gemma4":
            raise VerificationError(f"Unexpected model_type: {exported_cfg.get('model_type')!r}")

    # 2. Verify model.safetensors.index.json and shard inventory
    out_weight_map, out_meta = load_checkpoint_weight_map(output_dir)
    expected_weight_map = {
        t.target_key: shard_name
        for shard_name, batch in plan.shard_groups
        for t in batch
    }
    if out_weight_map != expected_weight_map:
        raise VerificationError(
            "Exported model.safetensors.index.json weight_map does not match export plan"
        )

    actual_shard_files = sorted(p.name for p in output_dir.glob("*.safetensors"))
    expected_shard_files = sorted(shard_name for shard_name, _ in plan.shard_groups)
    if actual_shard_files != expected_shard_files:
        raise VerificationError(
            f"Safetensors shard file mismatch in {output_dir}: "
            f"actual={actual_shard_files}, expected={expected_shard_files}"
        )

    # 3. Parse all source and output shard headers
    src_headers = _validate_source_shards_against_plan(plan)
    out_headers: Dict[str, SafetensorsHeader] = {}
    for shard_name in expected_shard_files:
        out_path = output_dir / shard_name
        hdr = read_safetensors_header(out_path)
        expected_in_shard = {k for k, s in out_weight_map.items() if s == shard_name}
        actual_in_shard = set(hdr.tensors.keys())
        if actual_in_shard != expected_in_shard:
            raise VerificationError(
                f"Exported shard {shard_name} header keys differ from index: "
                f"missing={sorted(expected_in_shard - actual_in_shard)[:5]}, "
                f"extra={sorted(actual_in_shard - expected_in_shard)[:5]}"
            )
        out_headers[shard_name] = hdr

    # Optional cross-check with Rust safetensors.safe_open if installed (CPU header-only).
    rust_safetensors_checked = False
    try:
        from safetensors import safe_open  # type: ignore
    except ImportError:
        safe_open = None  # type: ignore

    if safe_open is not None:
        for shard_name in expected_shard_files:
            with safe_open(str(output_dir / shard_name), framework="numpy") as sf:
                sf_keys = set(sf.keys())
                if sf_keys != set(out_headers[shard_name].tensors.keys()):
                    raise VerificationError(
                        f"safetensors.safe_open keys disagree with binary header in {shard_name}"
                    )
        rust_safetensors_checked = True

    # 4. Per-tensor dtype, shape, and exact SHA-256 byte parity check
    verified_tensors = 0
    verified_bytes = 0
    dtypes: Dict[str, int] = {}

    for item in plan.planned_tensors:
        src_hdr = src_headers[(item.source_dir, item.source_shard)]
        src_spec = src_hdr.tensors[item.source_key]

        out_shard = out_weight_map[item.target_key]
        out_hdr = out_headers[out_shard]
        out_spec = out_hdr.tensors[item.target_key]

        if src_spec.dtype != out_spec.dtype:
            raise VerificationError(
                f"Dtype mismatch for {item.target_key!r}: source={src_spec.dtype}, exported={out_spec.dtype}"
            )
        if expected_dtype is not None and out_spec.dtype != expected_dtype:
            raise VerificationError(
                f"Unexpected dtype for {item.target_key!r}: got {out_spec.dtype}, expected {expected_dtype}"
            )
        if src_spec.shape != out_spec.shape:
            raise VerificationError(
                f"Shape mismatch for {item.target_key!r}: source={src_spec.shape}, exported={out_spec.shape}"
            )
        if src_spec.nbytes != out_spec.nbytes:
            raise VerificationError(
                f"Byte-length mismatch for {item.target_key!r}: source={src_spec.nbytes}, exported={out_spec.nbytes}"
            )

        src_sha = _hash_file_slice(
            src_hdr.path,
            src_hdr.data_start_offset + src_spec.data_offsets[0],
            src_spec.nbytes,
        )
        out_sha = _hash_file_slice(
            out_hdr.path,
            out_hdr.data_start_offset + out_spec.data_offsets[0],
            out_spec.nbytes,
        )
        if src_sha != out_sha:
            raise VerificationError(
                f"SHA-256 byte mismatch for tensor {item.target_key!r}: "
                f"source={src_sha}, exported={out_sha}"
            )

        verified_tensors += 1
        verified_bytes += out_spec.nbytes
        dtypes[out_spec.dtype] = dtypes.get(out_spec.dtype, 0) + 1

    if verified_tensors != len(plan.planned_tensors):
        raise VerificationError(
            f"Verified tensor count mismatch: {verified_tensors} != {len(plan.planned_tensors)}"
        )

    if out_meta.get("total_size") is not None and out_meta["total_size"] != verified_bytes:
        raise VerificationError(
            f"Index metadata total_size mismatch: {out_meta['total_size']} != {verified_bytes}"
        )

    return {
        "verified_tensors": verified_tensors,
        "verified_bytes": verified_bytes,
        "shard_count": len(expected_shard_files),
        "dtypes": dict(sorted(dtypes.items())),
        "rust_safetensors_checked": rust_safetensors_checked,
        "bit_exact_sha256": True,
    }


def execute_export(
    plan: ExportPlan,
    output_dir: Path,
    *,
    overwrite: bool = False,
    verify: bool = False,
    expected_dtype: Optional[str] = None,
    quiet: bool = False,
) -> Dict[str, Any]:
    """Execute the validated export plan, streaming shards into output_dir."""
    if output_dir.exists():
        if not output_dir.is_dir():
            raise ExportError(f"Output path exists and is not a directory: {output_dir}")
        existing = list(output_dir.iterdir())
        if existing and not overwrite:
            raise ExportError(
                f"Output directory {output_dir} is not empty (pass --overwrite to replace)"
            )
    else:
        output_dir.mkdir(parents=True, exist_ok=True)

    # Validate every source shard header before writing anything.
    src_headers = _validate_source_shards_against_plan(plan)

    if overwrite:
        for old_shard in output_dir.glob("*.safetensors"):
            old_shard.unlink()

    weight_map: Dict[str, str] = {}
    shards_manifest: Dict[str, Any] = {}
    all_dtypes: Dict[str, int] = {}
    total_tensor_bytes = 0
    total_parameters = 0

    total_shards = len(plan.shard_groups)
    for idx, (out_shard_name, batch) in enumerate(plan.shard_groups, start=1):
        out_path = output_dir / out_shard_name
        shard_info, shard_dtypes, shard_bytes, shard_params = _write_streaming_shard(
            out_path, batch, src_headers
        )
        shards_manifest[out_shard_name] = shard_info
        for dt, cnt in shard_dtypes.items():
            all_dtypes[dt] = all_dtypes.get(dt, 0) + cnt
        total_tensor_bytes += shard_bytes
        total_parameters += shard_params
        for item in batch:
            weight_map[item.target_key] = out_shard_name
        if not quiet:
            print(
                f"[export] shard {idx}/{total_shards} {out_shard_name}: "
                f"{len(batch)} tensors, {shard_bytes} bytes, sha256={shard_info['sha256'][:12]}",
                file=sys.stderr,
                flush=True,
            )

    # Write model.safetensors.index.json
    index_obj = {
        "metadata": {
            "total_size": total_tensor_bytes,
            "total_parameters": total_parameters,
        },
        "weight_map": dict(sorted(weight_map.items())),
    }
    (output_dir / "model.safetensors.index.json").write_text(
        json.dumps(index_obj, indent=2) + "\n",
        encoding="utf-8",
    )

    # Write config.json
    (output_dir / "config.json").write_text(
        json.dumps(plan.target_config, indent=2) + "\n",
        encoding="utf-8",
    )

    # Copy strictly allowlisted companion files
    copied_companions: List[str] = []
    for name, src_path in plan.companion_files:
        shutil.copy2(src_path, output_dir / name)
        copied_companions.append(name)

    verification_summary: Optional[Dict[str, Any]] = None
    if verify:
        verification_summary = verify_export(
            plan, output_dir, expected_dtype=expected_dtype
        )

    manifest = {
        "schema_version": SCHEMA_VERSION,
        "exporter": EXPORTER_ID,
        "mode": plan.mode,
        "source_dir": str(plan.source_dir),
        "base_hf_dir": str(plan.base_hf_dir) if plan.base_hf_dir is not None else None,
        "tensor_count": len(plan.planned_tensors),
        "shard_count": len(plan.shard_groups),
        "total_tensor_bytes": total_tensor_bytes,
        "total_parameters": total_parameters,
        "dtypes": dict(sorted(all_dtypes.items())),
        "key_remap_summary": plan.rule_counts,
        "config_changes": plan.config_diff,
        "copied_companion_files": copied_companions,
        "shards": shards_manifest,
        "verified": verify,
        "verification_summary": verification_summary,
    }
    (output_dir / "export_manifest.json").write_text(
        json.dumps(manifest, indent=2) + "\n",
        encoding="utf-8",
    )
    return manifest


def summarize_plan(plan: ExportPlan) -> Dict[str, Any]:
    return {
        "schema_version": SCHEMA_VERSION,
        "exporter": EXPORTER_ID,
        "dry_run": True,
        "mode": plan.mode,
        "source_dir": str(plan.source_dir),
        "base_hf_dir": str(plan.base_hf_dir) if plan.base_hf_dir is not None else None,
        "tensor_count": len(plan.planned_tensors),
        "shard_count": len(plan.shard_groups),
        "key_remap_summary": plan.rule_counts,
        "target_architectures": plan.target_config.get("architectures"),
        "target_model_type": plan.target_config.get("model_type"),
        "target_dtype": plan.target_config.get("dtype"),
        "config_changes": plan.config_diff,
        "companion_files": [name for name, _ in plan.companion_files],
    }


def _format_human_summary(summary: Mapping[str, Any]) -> str:
    lines: List[str] = []
    kind = "DRY-RUN" if summary.get("dry_run") else "EXPORT"
    lines.append(f"[{kind}] mode={summary['mode']} tensors={summary['tensor_count']} shards={summary['shard_count']}")
    lines.append(f"  source_dir: {summary['source_dir']}")
    if summary.get("base_hf_dir"):
        lines.append(f"  base_hf_dir: {summary['base_hf_dir']}")
    lines.append("  key_remap_summary:")
    for rule, count in summary["key_remap_summary"].items():
        lines.append(f"    {rule}: {count}")
    cfg_changes = summary["config_changes"]
    lines.append(
        f"  config_changes: +{len(cfg_changes['added'])} added, "
        f"-{len(cfg_changes['removed'])} removed, ~{len(cfg_changes['changed'])} changed"
    )
    if cfg_changes["changed"]:
        for k, v in cfg_changes["changed"].items():
            lines.append(f"    changed {k}: {v['before']!r} -> {v['after']!r}")
    if cfg_changes["removed"]:
        lines.append(f"    removed keys: {', '.join(cfg_changes['removed'])}")
    if cfg_changes["added"]:
        lines.append(f"    added keys ({len(cfg_changes['added'])}): {', '.join(cfg_changes['added'][:10])}"
                     + (" ..." if len(cfg_changes["added"]) > 10 else ""))
    companions = summary.get("companion_files") or summary.get("copied_companion_files") or []
    lines.append(f"  companion_files ({len(companions)}): {', '.join(companions)}")
    if summary.get("verified"):
        vs = summary.get("verification_summary") or {}
        lines.append(
            f"  verified: OK ({vs.get('verified_tensors')} tensors, "
            f"{vs.get('verified_bytes')} bytes, dtypes={vs.get('dtypes')}, "
            f"bit_exact_sha256={vs.get('bit_exact_sha256')})"
        )
    return "\n".join(lines)


def build_arg_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        description=(
            "Deterministic, streaming Hugging Face BF16 key-remapping exporter & "
            "parity verifier for mlx_lm fused checkpoints."
        )
    )
    p.add_argument("--input", required=True, type=Path, help="Input fused checkpoint directory")
    p.add_argument(
        "--output",
        type=Path,
        default=None,
        help="Output Hugging Face checkpoint directory (required unless --dry-run)",
    )
    p.add_argument(
        "--mode",
        choices=("text-only", "multimodal"),
        default="text-only",
        help="Export mode (default: text-only for Gemma4ForCausalLM / vLLM / llama.cpp)",
    )
    p.add_argument(
        "--base-hf-dir",
        type=Path,
        default=None,
        help="Original Hugging Face multimodal checkpoint directory (required for --mode multimodal)",
    )
    p.add_argument(
        "--dry-run",
        action="store_true",
        help="Metadata-only validation (reads config + index/headers only; writes zero files)",
    )
    p.add_argument(
        "--verify",
        action="store_true",
        help="Run post-export parity check (tensor count, shapes, dtypes, per-tensor SHA-256)",
    )
    p.add_argument(
        "--verify-only",
        action="store_true",
        help="Verify an already-exported --output directory against --input without writing",
    )
    p.add_argument(
        "--check-against-index",
        type=Path,
        default=None,
        help="Optional reference model.safetensors.index.json to assert exact keyset equality",
    )
    p.add_argument(
        "--expected-dtype",
        type=str,
        default=None,
        help="Optional strict dtype assertion during --verify (e.g. BF16)",
    )
    p.add_argument(
        "--overwrite",
        action="store_true",
        help="Allow overwriting an existing non-empty --output directory",
    )
    p.add_argument(
        "--json",
        action="store_true",
        dest="json_output",
        help="Print machine-readable JSON summary to stdout",
    )
    return p


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = build_arg_parser()
    args = parser.parse_args(argv)

    if args.dry_run and args.verify_only:
        print("ERROR: --dry-run and --verify-only are mutually exclusive", file=sys.stderr)
        return 2
    if not args.dry_run and args.output is None:
        print("ERROR: --output is required unless --dry-run is set", file=sys.stderr)
        return 2

    try:
        plan = build_export_plan(
            source_dir=args.input,
            mode=args.mode,
            base_hf_dir=args.base_hf_dir,
            check_against_index=args.check_against_index,
        )
        if args.dry_run:
            summary = summarize_plan(plan)
            if args.json_output:
                print(json.dumps(summary, indent=2))
            else:
                print(_format_human_summary(summary))
            return 0

        if args.verify_only:
            assert args.output is not None
            vs = verify_export(plan, args.output, expected_dtype=args.expected_dtype)
            out = {
                "schema_version": SCHEMA_VERSION,
                "exporter": EXPORTER_ID,
                "mode": plan.mode,
                "verified": True,
                "verification_summary": vs,
            }
            if args.json_output:
                print(json.dumps(out, indent=2))
            else:
                print(
                    f"[VERIFY-ONLY] OK: {vs['verified_tensors']} tensors, "
                    f"{vs['verified_bytes']} bytes, dtypes={vs['dtypes']}, "
                    f"bit_exact_sha256={vs['bit_exact_sha256']}"
                )
            return 0

        assert args.output is not None
        manifest = execute_export(
            plan,
            args.output,
            overwrite=args.overwrite,
            verify=args.verify,
            expected_dtype=args.expected_dtype,
            quiet=args.json_output,
        )
        if args.json_output:
            print(json.dumps(manifest, indent=2))
        else:
            print(_format_human_summary(manifest))
        return 0
    except ExportError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
