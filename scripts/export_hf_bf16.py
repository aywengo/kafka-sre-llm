#!/usr/bin/env python3
"""Deterministic, streaming Hugging Face BF16 exporter & parity verifier.

Converts `mlx_lm fuse` BF16 checkpoints (such as Gemma 4 fused checkpoints whose
text tensors use `language_model.model.*` prefixes while `config.json` keeps
multimodal `Gemma4ForConditionalGeneration`) into canonical Hugging Face
checkpoints.

Runtime qualification note:
- Offline CPU loading via Hugging Face `transformers` (`Gemma4ForCausalLM` and
  `Gemma4ForConditionalGeneration`) is verified by automated round-trip tests
  on tiny synthetic Gemma 4 fixtures in `tests/test_export_hf_bf16.py`.
- Target accelerator/serving runtimes (DGX Spark GB10, `vLLM`, `SGLang`, `TRL`,
  `TensorRT-LLM`, `llama.cpp`) remain UNQUALIFIED until tested directly on the
  target hardware and runtime.

Design properties:
- Pure Python streaming binary safetensors rewriting: O(1) RAM regardless of
  checkpoint size (4 MiB copy buffer), zero GPU/MLX/PyTorch dependency, and
  guaranteed bit-for-bit BF16 payload identity.
- Strict safetensors format conformance: rejects duplicate JSON header keys,
  invalid dtypes/shapes, gaps/overlaps in tensor data_offsets, truncated files,
  and trailing extra bytes during BOTH `--dry-run` and export/verification.
- Preflight shard & architecture validation: `--dry-run` validates every
  referenced shard header on disk (never trusting `model.safetensors.index.json`
  alone), enforces BF16 dtype policy, validates exact Gemma 4 text parameter
  names, shapes, and weight-tying invariants against `config.json`, and checks
  exact text tensor shape/dtype parity against `--base-hf-dir` when provided.
- Atomic non-destructive writes: rejects overlapping `--input`/`--base-hf-dir`/
  `--output` paths upfront, builds and verifies the complete export in a sibling
  staging directory, and atomically swaps into `--output` with rollback on swap
  failure so prior exports and source checkpoints are never corrupted.
"""

from __future__ import annotations

import argparse
import ctypes
import errno
import fcntl
import hashlib
import json
import math
import os
import platform
import secrets
import shutil
import struct
import sys
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, Iterator, List, Mapping, Optional, Sequence, Tuple

SCHEMA_VERSION = "1.1"
EXPORTER_ID = "scripts/export_hf_bf16.py"
COPY_CHUNK_BYTES = 4 * 1024 * 1024  # 4 MiB streaming buffer
MAX_SAFETENSORS_HEADER_BYTES = 100 * 1024 * 1024  # 100 MiB header sanity bound
DEFAULT_EXPECTED_DTYPE = "BF16"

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

DTYPE_TO_HF_CONFIG_STR: Dict[str, str] = {
    "BF16": "bfloat16",
    "F16": "float16",
    "F32": "float32",
    "F64": "float64",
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
    """Raised on corrupt, truncated, trailing-byte, or malformed safetensors files."""


class ConfigRewriteError(ExportError):
    """Raised when config.json cannot be safely rewritten."""


class ArchitectureValidationError(ExportError):
    """Raised when tensor names, shapes, dtypes, or weight tying disagree with config/base."""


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
    dtype: str
    shape: Tuple[int, ...]
    nbytes: int
    numel: int


@dataclass(frozen=True)
class ExportPlan:
    mode: str
    source_dir: Path
    base_hf_dir: Optional[Path]
    expected_dtype: str
    planned_tensors: Tuple[PlannedTensor, ...]
    shard_groups: Tuple[Tuple[str, Tuple[PlannedTensor, ...]], ...]  # (out_shard_name, tensors)
    rule_counts: Dict[str, int]
    dtypes: Dict[str, int]
    total_tensor_bytes: int
    total_parameters: int
    source_config: Dict[str, Any]
    target_config: Dict[str, Any]
    config_diff: Dict[str, Any]
    companion_files: Tuple[Tuple[str, Path], ...]  # (filename, source_path)


def _json_loads_no_duplicate_keys(raw_text: str, source_label: str) -> Any:
    def _reject_dups(pairs: List[Tuple[str, Any]]) -> Dict[str, Any]:
        obj: Dict[str, Any] = {}
        for k, v in pairs:
            if k in obj:
                raise SafetensorsFormatError(
                    f"Duplicate JSON key {k!r} in {source_label}"
                )
            obj[k] = v
        return obj

    try:
        return json.loads(raw_text, object_pairs_hook=_reject_dups)
    except SafetensorsFormatError:
        raise
    except json.JSONDecodeError as exc:
        raise SafetensorsFormatError(f"Invalid JSON in {source_label}: {exc}") from exc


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


def _paths_overlap(a: Path, b: Path) -> bool:
    ra = a.resolve(strict=False)
    rb = b.resolve(strict=False)
    return ra == rb or ra in rb.parents or rb in ra.parents


def validate_non_overlapping_paths(
    source_dir: Path,
    output_dir: Path,
    base_hf_dir: Optional[Path] = None,
) -> None:
    """Fail closed if output_dir equals or overlaps source_dir or base_hf_dir."""
    if _paths_overlap(output_dir, source_dir):
        raise ExportError(
            f"--output ({output_dir.resolve(strict=False)}) overlaps with --input "
            f"({source_dir.resolve(strict=False)}); refusing to write"
        )
    if base_hf_dir is not None and _paths_overlap(output_dir, base_hf_dir):
        raise ExportError(
            f"--output ({output_dir.resolve(strict=False)}) overlaps with --base-hf-dir "
            f"({base_hf_dir.resolve(strict=False)}); refusing to write"
        )


def read_safetensors_header(path: Path) -> SafetensorsHeader:
    """Parse and strictly validate a safetensors binary header without reading tensor payloads.

    Enforces full safetensors format conformance:
    - Rejects duplicate JSON header keys.
    - Validates dtype, shape, and exact byte length (`end - start == prod(shape) * itemsize`).
    - Enforces complete, non-overlapping, contiguous payload coverage starting at offset 0
      and ending at exact `file_size - (8 + header_len)` (rejecting gaps, overlaps,
      truncation, and trailing extra bytes).
    """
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
        header_text = raw_header.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise SafetensorsFormatError(f"Invalid UTF-8 safetensors header in {path}: {exc}") from exc

    parsed = _json_loads_no_duplicate_keys(header_text, f"safetensors header {path}")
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

    # Strict safetensors format conformance: contiguous coverage from 0 to exact payload_size.
    intervals.sort(key=lambda item: (item[0], item[1]))
    cursor = 0
    prev_key = "<start>"
    for start, end, key in intervals:
        if start < cursor:
            raise SafetensorsFormatError(
                f"Overlapping tensor data_offsets in {path}: {prev_key!r} and {key!r}"
            )
        if start > cursor:
            raise SafetensorsFormatError(
                f"Non-contiguous gap in tensor data_offsets in {path}: "
                f"expected offset {cursor} after {prev_key!r}, got {start} for {key!r}"
            )
        cursor = end
        prev_key = key

    if cursor != payload_size:
        raise SafetensorsFormatError(
            f"Trailing or uncovered payload bytes in {path}: "
            f"tensors cover {cursor} bytes, file payload has {payload_size} bytes "
            f"({payload_size - cursor} trailing bytes)"
        )

    return SafetensorsHeader(
        path=path,
        header_len=header_len,
        data_start_offset=8 + header_len,
        file_size=file_size,
        metadata=metadata,
        tensors=tensors,
    )


def load_checkpoint_weight_map(
    checkpoint_dir: Path,
) -> Tuple[Dict[str, str], Dict[str, Any], Dict[str, SafetensorsHeader]]:
    """Read weight_map AND strictly validate every referenced shard header on disk.

    Never trusts `model.safetensors.index.json` alone:
    - Verifies every shard referenced by `weight_map` exists on disk.
    - Parses every shard header via strict `read_safetensors_header` (header-only, zero weight I/O).
    - Rejects duplicate keys across shards, missing indexed keys, and unindexed extra keys.
    """
    if not checkpoint_dir.is_dir():
        raise ExportError(f"Checkpoint directory does not exist: {checkpoint_dir}")

    index_path = checkpoint_dir / "model.safetensors.index.json"
    single_path = checkpoint_dir / "model.safetensors"

    if index_path.is_file():
        try:
            raw_text = index_path.read_text(encoding="utf-8")
        except OSError as exc:
            raise ExportError(f"Failed to read {index_path}: {exc}") from exc
        raw = _json_loads_no_duplicate_keys(raw_text, str(index_path))
        if not isinstance(raw, dict) or not isinstance(raw.get("weight_map"), dict):
            raise ExportError(f"Invalid index JSON (missing weight_map dict): {index_path}")
        weight_map: Dict[str, str] = {}
        keys_by_shard: Dict[str, set[str]] = {}
        for k, v in raw["weight_map"].items():
            if not isinstance(k, str) or not k:
                raise ExportError(f"Invalid tensor key {k!r} in {index_path}")
            _validate_safe_rel_shard_name(v)
            weight_map[k] = v
            keys_by_shard.setdefault(v, set()).add(k)
        if not weight_map:
            raise ExportError(f"Empty weight_map in {index_path}")

        headers: Dict[str, SafetensorsHeader] = {}
        seen_shard_keys: Dict[str, str] = {}
        for shard_name in sorted(keys_by_shard.keys()):
            shard_path = checkpoint_dir / shard_name
            if not shard_path.is_file():
                raise SafetensorsFormatError(
                    f"Shard referenced by {index_path.name} is missing on disk: {shard_path}"
                )
            hdr = read_safetensors_header(shard_path)
            actual_keys = set(hdr.tensors.keys())
            expected_keys = keys_by_shard[shard_name]
            missing = sorted(expected_keys - actual_keys)
            if missing:
                raise SafetensorsFormatError(
                    f"Shard {shard_path} is missing indexed tensor(s): {missing[:5]}"
                )
            unindexed = sorted(actual_keys - expected_keys)
            if unindexed:
                raise SafetensorsFormatError(
                    f"Shard {shard_path} contains unindexed tensor(s): {unindexed[:5]}"
                )
            for k in actual_keys:
                if k in seen_shard_keys:
                    raise SafetensorsFormatError(
                        f"Duplicate tensor key {k!r} across shards "
                        f"{seen_shard_keys[k]!r} and {shard_name!r}"
                    )
                seen_shard_keys[k] = shard_name
            headers[shard_name] = hdr

        metadata = raw.get("metadata") if isinstance(raw.get("metadata"), dict) else {}
        return weight_map, dict(metadata), headers

    if single_path.is_file():
        header = read_safetensors_header(single_path)
        if not header.tensors:
            raise ExportError(f"Single safetensors file contains zero tensors: {single_path}")
        weight_map = {k: "model.safetensors" for k in sorted(header.tensors)}
        total_size = sum(t.nbytes for t in header.tensors.values())
        total_params = sum(t.numel for t in header.tensors.values())
        return (
            weight_map,
            {"total_size": total_size, "total_parameters": total_params},
            {"model.safetensors": header},
        )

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
    *,
    target_hf_dtype: str = "bfloat16",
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
        out["dtype"] = target_hf_dtype
        out["torch_dtype"] = target_hf_dtype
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
        merged_text["dtype"] = target_hf_dtype
        merged_text["torch_dtype"] = target_hf_dtype
        out["text_config"] = dict(sorted(merged_text.items()))

        # Preserve a richer top-level eos_token_id list from the source (as the text-only
        # path does); a list already in the base config is never downgraded to a scalar.
        top_eos = source_config.get("eos_token_id")
        if isinstance(top_eos, list) and top_eos:
            out["eos_token_id"] = list(top_eos)
        elif "eos_token_id" not in out and top_eos is not None:
            out["eos_token_id"] = top_eos

        if "tie_word_embeddings" in merged_text:
            out["tie_word_embeddings"] = merged_text["tie_word_embeddings"]

        for key in MLX_CONFIG_STRIP_KEYS:
            out.pop(key, None)

        out["architectures"] = ["Gemma4ForConditionalGeneration"]
        out["model_type"] = "gemma4"
        out["dtype"] = target_hf_dtype
        out["torch_dtype"] = target_hf_dtype
        return dict(sorted(out.items()))

    raise ExportError(f"Unsupported export mode: {mode!r}")


def expected_gemma4_text_shapes(
    target_config: Mapping[str, Any],
    mode: str,
) -> Dict[str, Tuple[int, ...]]:
    """Compute exact expected Gemma 4 text tensor names and shapes from target config.json."""
    if mode == "text-only":
        text_cfg = target_config
        prefix = "model."
    elif mode == "multimodal":
        text_cfg = target_config.get("text_config")
        if not isinstance(text_cfg, Mapping):
            raise ArchitectureValidationError("Multimodal target config missing text_config dict")
        prefix = "model.language_model."
    else:
        raise ExportError(f"Unsupported mode: {mode!r}")

    required_ints = (
        "vocab_size",
        "hidden_size",
        "intermediate_size",
        "num_hidden_layers",
        "num_attention_heads",
        "num_key_value_heads",
        "head_dim",
    )
    for field in required_ints:
        val = text_cfg.get(field)
        if not isinstance(val, int) or isinstance(val, bool) or val <= 0:
            raise ArchitectureValidationError(
                f"Invalid or missing positive int config field {field!r}: {val!r}"
            )

    vocab_size: int = text_cfg["vocab_size"]
    hidden_size: int = text_cfg["hidden_size"]
    intermediate_size: int = text_cfg["intermediate_size"]
    num_hidden_layers: int = text_cfg["num_hidden_layers"]
    num_attention_heads: int = text_cfg["num_attention_heads"]
    num_key_value_heads: int = text_cfg["num_key_value_heads"]
    head_dim: int = text_cfg["head_dim"]
    global_head_dim: int = int(text_cfg.get("global_head_dim") or 512)
    num_global_kv_heads_raw = text_cfg.get("num_global_key_value_heads")
    num_global_kv_heads: Optional[int] = (
        int(num_global_kv_heads_raw) if num_global_kv_heads_raw is not None else None
    )
    attention_k_eq_v: bool = bool(text_cfg.get("attention_k_eq_v", False))
    attention_bias: bool = bool(text_cfg.get("attention_bias", False))
    num_kv_shared_layers: int = int(text_cfg.get("num_kv_shared_layers") or 0)
    use_double_wide_mlp: bool = bool(text_cfg.get("use_double_wide_mlp", False))
    hidden_size_per_layer_input: int = int(text_cfg.get("hidden_size_per_layer_input") or 0)
    vocab_size_per_layer_input: int = int(text_cfg.get("vocab_size_per_layer_input") or vocab_size)
    enable_moe_block: bool = bool(text_cfg.get("enable_moe_block", False))
    tie_word_embeddings: bool = bool(text_cfg.get("tie_word_embeddings", True))

    layer_types_raw = text_cfg.get("layer_types")
    if layer_types_raw is None:
        layer_types = [
            "sliding_attention" if bool((i + 1) % 6) else "full_attention"
            for i in range(num_hidden_layers)
        ]
        if layer_types:
            layer_types[-1] = "full_attention"
    else:
        if not isinstance(layer_types_raw, list) or len(layer_types_raw) != num_hidden_layers:
            raise ArchitectureValidationError(
                f"layer_types length ({len(layer_types_raw) if isinstance(layer_types_raw, list) else type(layer_types_raw)}) "
                f"does not match num_hidden_layers ({num_hidden_layers})"
            )
        layer_types = list(layer_types_raw)

    expected: Dict[str, Tuple[int, ...]] = {
        f"{prefix}embed_tokens.weight": (vocab_size, hidden_size),
        f"{prefix}norm.weight": (hidden_size,),
    }
    if not tie_word_embeddings:
        expected["lm_head.weight"] = (vocab_size, hidden_size)

    if hidden_size_per_layer_input > 0:
        expected[f"{prefix}embed_tokens_per_layer.weight"] = (
            vocab_size_per_layer_input,
            num_hidden_layers * hidden_size_per_layer_input,
        )
        expected[f"{prefix}per_layer_model_projection.weight"] = (
            num_hidden_layers * hidden_size_per_layer_input,
            hidden_size,
        )
        expected[f"{prefix}per_layer_projection_norm.weight"] = (hidden_size_per_layer_input,)

    first_kv_shared = num_hidden_layers - num_kv_shared_layers

    for i in range(num_hidden_layers):
        ltype = layer_types[i]
        if ltype not in ("sliding_attention", "full_attention"):
            raise ArchitectureValidationError(f"Unsupported layer_type {ltype!r} at layer {i}")
        is_sliding = ltype == "sliding_attention"
        l_head_dim = head_dim if is_sliding else global_head_dim
        if is_sliding:
            l_kv_heads = num_key_value_heads
        else:
            l_kv_heads = (
                num_global_kv_heads
                if (attention_k_eq_v and num_global_kv_heads is not None)
                else num_key_value_heads
            )
        use_alt_attn = attention_k_eq_v and not is_sliding
        is_kv_shared = num_kv_shared_layers > 0 and i >= first_kv_shared >= 0
        l_inter = intermediate_size * (2 if (use_double_wide_mlp and is_kv_shared) else 1)

        lp = f"{prefix}layers.{i}"
        q_out = num_attention_heads * l_head_dim
        kv_out = l_kv_heads * l_head_dim

        expected[f"{lp}.self_attn.q_proj.weight"] = (q_out, hidden_size)
        expected[f"{lp}.self_attn.q_norm.weight"] = (l_head_dim,)
        expected[f"{lp}.self_attn.o_proj.weight"] = (hidden_size, q_out)
        if attention_bias:
            expected[f"{lp}.self_attn.q_proj.bias"] = (q_out,)
            expected[f"{lp}.self_attn.o_proj.bias"] = (hidden_size,)

        if not is_kv_shared:
            expected[f"{lp}.self_attn.k_norm.weight"] = (l_head_dim,)
            expected[f"{lp}.self_attn.k_proj.weight"] = (kv_out, hidden_size)
            if attention_bias:
                expected[f"{lp}.self_attn.k_proj.bias"] = (kv_out,)
            if not use_alt_attn:
                expected[f"{lp}.self_attn.v_proj.weight"] = (kv_out, hidden_size)
                if attention_bias:
                    expected[f"{lp}.self_attn.v_proj.bias"] = (kv_out,)

        expected[f"{lp}.mlp.gate_proj.weight"] = (l_inter, hidden_size)
        expected[f"{lp}.mlp.up_proj.weight"] = (l_inter, hidden_size)
        expected[f"{lp}.mlp.down_proj.weight"] = (hidden_size, l_inter)

        expected[f"{lp}.input_layernorm.weight"] = (hidden_size,)
        expected[f"{lp}.post_attention_layernorm.weight"] = (hidden_size,)
        expected[f"{lp}.pre_feedforward_layernorm.weight"] = (hidden_size,)
        expected[f"{lp}.post_feedforward_layernorm.weight"] = (hidden_size,)
        expected[f"{lp}.layer_scalar"] = (1,)

        if hidden_size_per_layer_input > 0:
            expected[f"{lp}.per_layer_input_gate.weight"] = (
                hidden_size_per_layer_input,
                hidden_size,
            )
            expected[f"{lp}.per_layer_projection.weight"] = (
                hidden_size,
                hidden_size_per_layer_input,
            )
            expected[f"{lp}.post_per_layer_input_norm.weight"] = (hidden_size,)

        if enable_moe_block:
            num_experts = text_cfg.get("num_experts")
            moe_inter = text_cfg.get("moe_intermediate_size") or text_cfg.get("expert_intermediate_size")
            if not isinstance(num_experts, int) or not isinstance(moe_inter, int):
                raise ArchitectureValidationError(
                    "enable_moe_block=True requires integer num_experts and moe_intermediate_size"
                )
            expected[f"{lp}.router.proj.weight"] = (num_experts, hidden_size)
            expected[f"{lp}.router.scale"] = (hidden_size,)
            expected[f"{lp}.router.per_expert_scale"] = (num_experts,)
            expected[f"{lp}.experts.gate_up_proj"] = (num_experts, 2 * moe_inter, hidden_size)
            expected[f"{lp}.experts.down_proj"] = (num_experts, hidden_size, moe_inter)
            expected[f"{lp}.post_feedforward_layernorm_1.weight"] = (hidden_size,)
            expected[f"{lp}.post_feedforward_layernorm_2.weight"] = (hidden_size,)
            expected[f"{lp}.pre_feedforward_layernorm_2.weight"] = (hidden_size,)

    return expected


def validate_text_architecture_and_tying(
    fused_items: Sequence[PlannedTensor],
    target_config: Mapping[str, Any],
    mode: str,
) -> None:
    """Validate fused text tensors match exact Gemma 4 names, shapes, and weight-tying rules."""
    expected_shapes = expected_gemma4_text_shapes(target_config, mode=mode)
    actual_by_key = {t.target_key: t for t in fused_items}

    text_cfg = target_config if mode == "text-only" else target_config.get("text_config", {})
    tie_word_embeddings = bool(text_cfg.get("tie_word_embeddings", True))

    if tie_word_embeddings and "lm_head.weight" in actual_by_key:
        raise ArchitectureValidationError(
            "Weight-tying violation: config has tie_word_embeddings=True but checkpoint "
            "contains a separate untied 'lm_head.weight' tensor"
        )
    if not tie_word_embeddings and "lm_head.weight" not in actual_by_key:
        raise ArchitectureValidationError(
            "Weight-tying violation: config has tie_word_embeddings=False but checkpoint "
            "is missing 'lm_head.weight'"
        )

    expected_keys = set(expected_shapes.keys())
    actual_keys = set(actual_by_key.keys())
    if actual_keys != expected_keys:
        missing = sorted(expected_keys - actual_keys)
        extra = sorted(actual_keys - expected_keys)
        raise ArchitectureValidationError(
            f"Gemma 4 text architecture key mismatch against config.json: "
            f"missing={len(missing)} (sample={missing[:5]}), "
            f"extra={len(extra)} (sample={extra[:5]})"
        )

    shape_mismatches: List[str] = []
    for key in sorted(expected_keys):
        exp_shape = expected_shapes[key]
        act_shape = actual_by_key[key].shape
        if act_shape != exp_shape:
            shape_mismatches.append(f"{key}: actual={list(act_shape)} != expected={list(exp_shape)}")
    if shape_mismatches:
        sample = "; ".join(shape_mismatches[:5])
        raise ArchitectureValidationError(
            f"Gemma 4 tensor shape mismatch ({len(shape_mismatches)} tensor(s)): {sample}"
        )


def expected_gemma4_vision_and_projector_shapes(
    target_config: Mapping[str, Any],
) -> Dict[str, Tuple[int, ...]]:
    """Compute exact expected Gemma 4 vision tower & multimodal embedder shapes from config.json."""
    vision_cfg = target_config.get("vision_config")
    text_cfg = target_config.get("text_config")
    if not isinstance(vision_cfg, Mapping):
        return {}
    if not isinstance(text_cfg, Mapping):
        raise ArchitectureValidationError("Multimodal target config missing text_config dict")

    def _pos_int(cfg: Mapping[str, Any], key: str, default: Optional[int] = None) -> int:
        val = cfg.get(key, default)
        if not isinstance(val, int) or isinstance(val, bool) or val <= 0:
            raise ArchitectureValidationError(
                f"Invalid or missing positive int vision/text config field {key!r}: {val!r}"
            )
        return val

    v_hidden = _pos_int(vision_cfg, "hidden_size", 768)
    v_inter = _pos_int(vision_cfg, "intermediate_size", 3072)
    v_layers = _pos_int(vision_cfg, "num_hidden_layers", 16)
    v_heads = _pos_int(vision_cfg, "num_attention_heads", 12)
    v_kv_heads = _pos_int(vision_cfg, "num_key_value_heads", 12)
    v_head_dim = _pos_int(vision_cfg, "head_dim", v_hidden // v_heads)
    patch_size = _pos_int(vision_cfg, "patch_size", 16)
    pos_emb_size = _pos_int(vision_cfg, "position_embedding_size", 10240)
    standardize = bool(vision_cfg.get("standardize", False))
    use_clipped = bool(vision_cfg.get("use_clipped_linears", False))
    mm_hidden = _pos_int(vision_cfg, "output_proj_dims", v_hidden) if vision_cfg.get("output_proj_dims") is not None else v_hidden
    text_hidden = _pos_int(text_cfg, "hidden_size")

    expected: Dict[str, Tuple[int, ...]] = {
        "model.vision_tower.patch_embedder.input_proj.weight": (v_hidden, 3 * patch_size * patch_size),
        "model.vision_tower.patch_embedder.position_embedding_table": (2, pos_emb_size, v_hidden),
        "model.embed_vision.embedding_projection.weight": (text_hidden, mm_hidden),
    }
    if standardize:
        expected["model.vision_tower.std_bias"] = (v_hidden,)
        expected["model.vision_tower.std_scale"] = (v_hidden,)

    q_out = v_heads * v_head_dim
    kv_out = v_kv_heads * v_head_dim

    for i in range(v_layers):
        lp = f"model.vision_tower.encoder.layers.{i}"
        linear_specs = (
            (f"{lp}.self_attn.q_proj", (q_out, v_hidden)),
            (f"{lp}.self_attn.k_proj", (kv_out, v_hidden)),
            (f"{lp}.self_attn.v_proj", (kv_out, v_hidden)),
            (f"{lp}.self_attn.o_proj", (v_hidden, q_out)),
            (f"{lp}.mlp.gate_proj", (v_inter, v_hidden)),
            (f"{lp}.mlp.up_proj", (v_inter, v_hidden)),
            (f"{lp}.mlp.down_proj", (v_hidden, v_inter)),
        )
        for lin_prefix, weight_shape in linear_specs:
            expected[f"{lin_prefix}.linear.weight"] = weight_shape
            if use_clipped:
                expected[f"{lin_prefix}.input_min"] = (1,)
                expected[f"{lin_prefix}.input_max"] = (1,)
                expected[f"{lin_prefix}.output_min"] = (1,)
                expected[f"{lin_prefix}.output_max"] = (1,)

        expected[f"{lp}.self_attn.q_norm.weight"] = (v_head_dim,)
        expected[f"{lp}.self_attn.k_norm.weight"] = (v_head_dim,)
        expected[f"{lp}.input_layernorm.weight"] = (v_hidden,)
        expected[f"{lp}.post_attention_layernorm.weight"] = (v_hidden,)
        expected[f"{lp}.pre_feedforward_layernorm.weight"] = (v_hidden,)
        expected[f"{lp}.post_feedforward_layernorm.weight"] = (v_hidden,)

    return expected


def validate_multimodal_vision_and_projector(
    base_non_lang_items: Sequence[PlannedTensor],
    target_config: Mapping[str, Any],
) -> None:
    """Validate vision tower & multimodal projector tensor names and shapes against target config."""
    vision_cfg = target_config.get("vision_config")
    audio_cfg = target_config.get("audio_config")
    if vision_cfg is None:
        return
    expected_vision = expected_gemma4_vision_and_projector_shapes(target_config)
    actual_by_key = {t.target_key: t for t in base_non_lang_items}

    # When audio_config is None, all non-language tensors must match vision + projector exactly.
    if audio_cfg is None:
        expected_keys = set(expected_vision.keys())
        actual_keys = set(actual_by_key.keys())
        if actual_keys != expected_keys:
            missing = sorted(expected_keys - actual_keys)
            extra = sorted(actual_keys - expected_keys)
            raise ArchitectureValidationError(
                f"Gemma 4 vision/projector key mismatch against config.json: "
                f"missing={len(missing)} (sample={missing[:5]}), "
                f"extra={len(extra)} (sample={extra[:5]})"
            )
    else:
        missing = sorted(set(expected_vision.keys()) - set(actual_by_key.keys()))
        if missing:
            raise ArchitectureValidationError(
                f"Gemma 4 vision/projector missing expected tensor(s): {missing[:5]}"
            )

    shape_mismatches: List[str] = []
    for key in sorted(expected_vision.keys()):
        exp_shape = expected_vision[key]
        act_shape = actual_by_key[key].shape
        if act_shape != exp_shape:
            shape_mismatches.append(f"{key}: actual={list(act_shape)} != expected={list(exp_shape)}")
    if shape_mismatches:
        sample = "; ".join(shape_mismatches[:5])
        raise ArchitectureValidationError(
            f"Gemma 4 vision/projector tensor shape mismatch ({len(shape_mismatches)} tensor(s)): {sample}"
        )


def validate_against_transformers_meta_model(
    target_config: Mapping[str, Any],
    planned_tensors: Sequence[PlannedTensor],
    mode: str,
) -> bool:
    """Cross-check complete (name, shape) parity against a zero-RAM CPU `meta` Transformers model.

    Runs automatically whenever `transformers` and `torch` are installed, using
    `torch.device("meta")` (zero weight memory allocation, zero GPU touch).
    Returns True if the check ran, False if `transformers`/`torch` are unavailable.
    """
    try:
        import torch  # type: ignore
        from transformers import (  # type: ignore
            Gemma4Config,
            Gemma4ForCausalLM,
            Gemma4ForConditionalGeneration,
            Gemma4TextConfig,
        )
    except ImportError:
        return False

    cfg_copy = json.loads(json.dumps(target_config))
    try:
        if mode == "text-only":
            hf_cfg = Gemma4TextConfig.from_dict(cfg_copy)
            with torch.device("meta"):
                model = Gemma4ForCausalLM(hf_cfg)
            tie_word_embeddings = bool(getattr(hf_cfg, "tie_word_embeddings", True))
        elif mode == "multimodal":
            hf_cfg = Gemma4Config.from_dict(cfg_copy)
            with torch.device("meta"):
                model = Gemma4ForConditionalGeneration(hf_cfg)
            tie_word_embeddings = bool(getattr(hf_cfg, "tie_word_embeddings", True))
        else:
            raise ExportError(f"Unsupported mode: {mode!r}")
    except ExportError:
        raise
    except Exception as exc:
        raise ConfigRewriteError(
            f"Target config.json failed Transformers meta-model instantiation: {exc}"
        ) from exc

    expected_sd: Dict[str, Tuple[int, ...]] = {
        k: tuple(int(d) for d in v.shape) for k, v in model.state_dict().items()
    }
    if tie_word_embeddings:
        expected_sd.pop("lm_head.weight", None)

    actual_sd: Dict[str, Tuple[int, ...]] = {t.target_key: t.shape for t in planned_tensors}
    if set(actual_sd.keys()) != set(expected_sd.keys()):
        missing = sorted(set(expected_sd.keys()) - set(actual_sd.keys()))
        extra = sorted(set(actual_sd.keys()) - set(expected_sd.keys()))
        raise ArchitectureValidationError(
            f"Transformers meta-model key mismatch ({mode}): "
            f"missing={len(missing)} (sample={missing[:5]}), "
            f"extra={len(extra)} (sample={extra[:5]})"
        )

    mismatches = [
        f"{k}: actual={list(actual_sd[k])} != expected={list(expected_sd[k])}"
        for k in sorted(expected_sd.keys())
        if actual_sd[k] != expected_sd[k]
    ]
    if mismatches:
        raise ArchitectureValidationError(
            f"Transformers meta-model shape mismatch ({len(mismatches)} tensor(s)): "
            + "; ".join(mismatches[:5])
        )
    return True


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
    expected_dtype: str = DEFAULT_EXPECTED_DTYPE,
) -> ExportPlan:
    """Build and strictly validate the full key-mapping, shard-header, dtype, and shape plan."""
    if mode not in ("text-only", "multimodal"):
        raise ExportError(f"Invalid --mode {mode!r}; expected 'text-only' or 'multimodal'")

    if mode == "multimodal" and base_hf_dir is None:
        raise ExportError("--mode multimodal requires --base-hf-dir")

    if expected_dtype != "any" and expected_dtype not in SAFETENSORS_DTYPE_BYTES:
        raise ExportError(
            f"Unsupported --expected-dtype {expected_dtype!r}; "
            f"expected one of {sorted(SAFETENSORS_DTYPE_BYTES)} or 'any'"
        )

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

    # Load and strictly validate ALL source shard headers on disk (header-only, zero weight I/O).
    src_weight_map, _, src_headers = load_checkpoint_weight_map(source_dir)

    planned_fused: List[PlannedTensor] = []
    seen_targets: Dict[str, str] = {}
    rule_counts: Dict[str, int] = {}
    dtypes: Dict[str, int] = {}

    src_shards_order = sorted(set(src_weight_map.values()))
    tensors_by_src_shard: Dict[str, List[PlannedTensor]] = {s: [] for s in src_shards_order}

    for src_key in sorted(src_weight_map.keys()):
        src_shard = src_weight_map[src_key]
        spec = src_headers[src_shard].tensors[src_key]

        if expected_dtype != "any" and spec.dtype != expected_dtype:
            raise ArchitectureValidationError(
                f"Dtype policy violation on source tensor {src_key!r}: "
                f"got {spec.dtype}, expected {expected_dtype} "
                f"(pass --expected-dtype {spec.dtype} or --expected-dtype any to opt in)"
            )

        target_key, rule = map_fused_key(src_key, mode=mode)
        if target_key in seen_targets:
            raise KeyMappingError(
                f"Duplicate mapped target key {target_key!r}: "
                f"from both {seen_targets[target_key]!r} and {src_key!r}"
            )
        seen_targets[target_key] = src_key
        rule_counts[rule] = rule_counts.get(rule, 0) + 1
        dtypes[spec.dtype] = dtypes.get(spec.dtype, 0) + 1

        item = PlannedTensor(
            source_key=src_key,
            target_key=target_key,
            source_dir=source_dir,
            source_shard=src_shard,
            rule=rule,
            origin="fused_text",
            dtype=spec.dtype,
            shape=spec.shape,
            nbytes=spec.nbytes,
            numel=spec.numel,
        )
        planned_fused.append(item)
        tensors_by_src_shard[src_shard].append(item)

    # Determine config dtype strictly from verified tensor dtypes (never claim bfloat16 for non-BF16!).
    if expected_dtype != "any":
        target_hf_dtype = DTYPE_TO_HF_CONFIG_STR.get(expected_dtype, expected_dtype.lower())
    elif len(dtypes) == 1:
        only_dt = next(iter(dtypes))
        target_hf_dtype = DTYPE_TO_HF_CONFIG_STR.get(only_dt, only_dt.lower())
    else:
        raise ArchitectureValidationError(
            f"Mixed tensor dtypes {dict(sorted(dtypes.items()))} cannot be written with a single "
            "canonical dtype in config.json without matching homogeneous tensor dtypes"
        )

    target_config = rewrite_config(
        source_config,
        mode=mode,
        base_config=base_config,
        target_hf_dtype=target_hf_dtype,
    )
    config_diff = compute_config_diff(source_config, target_config)

    # Validate exact Gemma 4 text architecture names, shapes, and weight-tying invariants.
    validate_text_architecture_and_tying(planned_fused, target_config, mode=mode)

    planned: List[PlannedTensor] = list(planned_fused)
    raw_shard_batches: List[Tuple[PlannedTensor, ...]] = [
        tuple(tensors_by_src_shard[s]) for s in src_shards_order if tensors_by_src_shard[s]
    ]

    # When --base-hf-dir is supplied (required in multimodal, optional reference in text-only),
    # strictly validate ALL base shard headers and check exact shape/dtype parity of every text tensor!
    if base_hf_dir is not None:
        base_weight_map, _, base_headers = load_checkpoint_weight_map(base_hf_dir)

        # Build lookup of base text specs keyed by target_key in current mode.
        base_text_specs: Dict[str, TensorSpec] = {}
        for bkey, bshard in base_weight_map.items():
            if not _is_hf_multimodal_language_key(bkey):
                continue
            bspec = base_headers[bshard].tensors[bkey]
            if mode == "text-only":
                mapped_bkey, _ = map_fused_key(bkey, mode="text-only")
            else:
                mapped_bkey = bkey
            base_text_specs[mapped_bkey] = bspec

        # Compare every fused text tensor's exact name, shape, and dtype against base HF checkpoint!
        fused_by_target = {t.target_key: t for t in planned_fused}
        if set(fused_by_target.keys()) != set(base_text_specs.keys()):
            missing = sorted(set(base_text_specs.keys()) - set(fused_by_target.keys()))
            extra = sorted(set(fused_by_target.keys()) - set(base_text_specs.keys()))
            raise KeyMappingError(
                f"Text keyset mismatch against --base-hf-dir: "
                f"missing={len(missing)} (sample={missing[:5]}), "
                f"extra={len(extra)} (sample={extra[:5]})"
            )
        for tkey in sorted(fused_by_target.keys()):
            ft = fused_by_target[tkey]
            bs = base_text_specs[tkey]
            if ft.shape != bs.shape:
                raise ArchitectureValidationError(
                    f"Shape mismatch against --base-hf-dir for {tkey!r}: "
                    f"fused={list(ft.shape)} != base={list(bs.shape)}"
                )
            if ft.dtype != bs.dtype:
                raise ArchitectureValidationError(
                    f"Dtype mismatch against --base-hf-dir for {tkey!r}: "
                    f"fused={ft.dtype} != base={bs.dtype}"
                )

        if mode == "multimodal":
            base_non_lang_by_shard: Dict[str, List[PlannedTensor]] = {}
            for base_key in sorted(base_weight_map.keys()):
                if _is_hf_multimodal_language_key(base_key):
                    continue
                if base_key in seen_targets:
                    raise KeyMappingError(
                        f"Key overlap between fused text key ({seen_targets[base_key]!r}) "
                        f"and base non-language key ({base_key!r})"
                    )
                base_shard = base_weight_map[base_key]
                bspec = base_headers[base_shard].tensors[base_key]
                if expected_dtype != "any" and bspec.dtype != expected_dtype:
                    raise ArchitectureValidationError(
                        f"Dtype policy violation on base multimodal tensor {base_key!r}: "
                        f"got {bspec.dtype}, expected {expected_dtype}"
                    )
                seen_targets[base_key] = f"base:{base_key}"
                rule = "base_multimodal (preserved verbatim)"
                rule_counts[rule] = rule_counts.get(rule, 0) + 1
                dtypes[bspec.dtype] = dtypes.get(bspec.dtype, 0) + 1
                item = PlannedTensor(
                    source_key=base_key,
                    target_key=base_key,
                    source_dir=base_hf_dir,
                    source_shard=base_shard,
                    rule=rule,
                    origin="base_multimodal",
                    dtype=bspec.dtype,
                    shape=bspec.shape,
                    nbytes=bspec.nbytes,
                    numel=bspec.numel,
                )
                planned.append(item)
                base_non_lang_by_shard.setdefault(base_shard, []).append(item)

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

            base_non_lang_items = [t for t in planned if t.origin == "base_multimodal"]
            validate_multimodal_vision_and_projector(base_non_lang_items, target_config)

    # Full zero-RAM meta-device Transformers cross-check (text + vision + projector) when installed.
    validate_against_transformers_meta_model(target_config, planned, mode=mode)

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
    total_tensor_bytes = sum(t.nbytes for t in planned)
    total_parameters = sum(t.numel for t in planned)

    return ExportPlan(
        mode=mode,
        source_dir=source_dir,
        base_hf_dir=base_hf_dir,
        expected_dtype=expected_dtype,
        planned_tensors=tuple(sorted(planned, key=lambda t: t.target_key)),
        shard_groups=tuple(shard_groups),
        rule_counts=dict(sorted(rule_counts.items())),
        dtypes=dict(sorted(dtypes.items())),
        total_tensor_bytes=total_tensor_bytes,
        total_parameters=total_parameters,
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
    """Read and strictly validate all source shard headers referenced by plan."""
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

    effective_dtype = plan.expected_dtype if expected_dtype is None else expected_dtype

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

    # 2. Verify model.safetensors.index.json and strict shard conformance
    out_weight_map, out_meta, out_headers = load_checkpoint_weight_map(output_dir)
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

    # Optional cross-check with reference Rust safetensors.safe_open if installed (CPU header-only).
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

    # 2.5 Re-validate full architecture & meta-model parity against exported headers.
    exported_items: List[PlannedTensor] = []
    for item in plan.planned_tensors:
        out_shard = out_weight_map[item.target_key]
        out_spec = out_headers[out_shard].tensors[item.target_key]
        exported_items.append(
            PlannedTensor(
                source_key=item.source_key,
                target_key=item.target_key,
                source_dir=item.source_dir,
                source_shard=item.source_shard,
                rule=item.rule,
                origin=item.origin,
                dtype=out_spec.dtype,
                shape=out_spec.shape,
                nbytes=out_spec.nbytes,
                numel=out_spec.numel,
            )
        )
    validate_text_architecture_and_tying(
        [t for t in exported_items if t.origin == "fused_text"],
        exported_cfg,
        mode=plan.mode,
    )
    if plan.mode == "multimodal":
        validate_multimodal_vision_and_projector(
            [t for t in exported_items if t.origin == "base_multimodal"],
            exported_cfg,
        )
    validate_against_transformers_meta_model(exported_cfg, exported_items, mode=plan.mode)

    # 3. Per-tensor dtype, shape, and exact SHA-256 byte parity check
    src_headers = _validate_source_shards_against_plan(plan)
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
        if effective_dtype != "any" and out_spec.dtype != effective_dtype:
            raise VerificationError(
                f"Unexpected dtype for {item.target_key!r}: got {out_spec.dtype}, expected {effective_dtype}"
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


_MACOS_RENAME_SWAP = 0x00000002
_MACOS_RENAME_EXCL = 0x00000004
_LINUX_AT_FDCWD = -100
_LINUX_RENAME_NOREPLACE = 1
_LINUX_RENAME_EXCHANGE = 2
_LINUX_SYS_RENAMEAT2 = {
    "x86_64": 316,
    "amd64": 316,
    "aarch64": 276,
    "arm64": 276,
}


def _atomic_rename_excl(src: Path, dst: Path) -> None:
    """Atomically rename src -> dst, failing with FileExistsError if dst already exists."""
    src_b = os.fsencode(src)
    dst_b = os.fsencode(dst)

    if sys.platform == "darwin":
        libc = ctypes.CDLL(None, use_errno=True)
        fn = libc.renamex_np
        fn.argtypes = [ctypes.c_char_p, ctypes.c_char_p, ctypes.c_uint]
        fn.restype = ctypes.c_int
        rc = fn(src_b, dst_b, _MACOS_RENAME_EXCL)
        if rc != 0:
            err = ctypes.get_errno()
            raise OSError(err, os.strerror(err), str(src), None, str(dst))
        return

    if sys.platform.startswith("linux"):
        libc = ctypes.CDLL(None, use_errno=True)
        fn = getattr(libc, "renameat2", None)
        if fn is not None:
            fn.argtypes = [ctypes.c_int, ctypes.c_char_p, ctypes.c_int, ctypes.c_char_p, ctypes.c_uint]
            fn.restype = ctypes.c_int
            rc = fn(_LINUX_AT_FDCWD, src_b, _LINUX_AT_FDCWD, dst_b, _LINUX_RENAME_NOREPLACE)
        else:
            sysno = _LINUX_SYS_RENAMEAT2.get(platform.machine().lower())
            if sysno is None:
                raise ExportError(f"Unsupported Linux arch for renameat2: {platform.machine()}")
            rc = libc.syscall(
                ctypes.c_long(sysno),
                ctypes.c_int(_LINUX_AT_FDCWD),
                ctypes.c_char_p(src_b),
                ctypes.c_int(_LINUX_AT_FDCWD),
                ctypes.c_char_p(dst_b),
                ctypes.c_uint(_LINUX_RENAME_NOREPLACE),
            )
        if rc != 0:
            err = ctypes.get_errno()
            raise OSError(err, os.strerror(err), str(src), None, str(dst))
        return

    if os.path.lexists(dst):
        raise FileExistsError(errno.EEXIST, os.strerror(errno.EEXIST), str(dst))
    os.rename(src, dst)


def _atomic_exchange_dirs(src: Path, dst: Path) -> None:
    """Single-syscall atomic directory swap so dst never disappears during overwrite."""
    src_b = os.fsencode(src)
    dst_b = os.fsencode(dst)

    if sys.platform == "darwin":
        libc = ctypes.CDLL(None, use_errno=True)
        fn = libc.renamex_np
        fn.argtypes = [ctypes.c_char_p, ctypes.c_char_p, ctypes.c_uint]
        fn.restype = ctypes.c_int
        rc = fn(src_b, dst_b, _MACOS_RENAME_SWAP)
        if rc != 0:
            err = ctypes.get_errno()
            raise OSError(err, os.strerror(err), str(src), None, str(dst))
        return

    if sys.platform.startswith("linux"):
        libc = ctypes.CDLL(None, use_errno=True)
        fn = getattr(libc, "renameat2", None)
        if fn is not None:
            fn.argtypes = [ctypes.c_int, ctypes.c_char_p, ctypes.c_int, ctypes.c_char_p, ctypes.c_uint]
            fn.restype = ctypes.c_int
            rc = fn(_LINUX_AT_FDCWD, src_b, _LINUX_AT_FDCWD, dst_b, _LINUX_RENAME_EXCHANGE)
        else:
            sysno = _LINUX_SYS_RENAMEAT2.get(platform.machine().lower())
            if sysno is None:
                raise ExportError(f"Unsupported Linux arch for renameat2: {platform.machine()}")
            rc = libc.syscall(
                ctypes.c_long(sysno),
                ctypes.c_int(_LINUX_AT_FDCWD),
                ctypes.c_char_p(src_b),
                ctypes.c_int(_LINUX_AT_FDCWD),
                ctypes.c_char_p(dst_b),
                ctypes.c_uint(_LINUX_RENAME_EXCHANGE),
            )
        if rc != 0:
            err = ctypes.get_errno()
            raise OSError(err, os.strerror(err), str(src), None, str(dst))
        return

    raise ExportError(f"Atomic directory exchange is not supported on platform {sys.platform!r}")


@contextmanager
def _exclusive_output_lock(output_resolved: Path) -> Iterator[None]:
    """Serialize promotion to output_resolved using an exclusive sibling lockfile."""
    lock_path = output_resolved.parent / f".{output_resolved.name}.export.lock"
    fd = os.open(lock_path, os.O_CREAT | os.O_RDWR, 0o644)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        yield
    finally:
        try:
            fcntl.flock(fd, fcntl.LOCK_UN)
        finally:
            os.close(fd)


def _atomic_promote_directory(staging_dir: Path, output_dir: Path, *, overwrite: bool) -> bool:
    """Race-safe, gap-free promotion of staging_dir to output_dir.

    Returns True once output_dir holds the newly promoted checkpoint (so caller
    knows whether staging_dir still holds the failed new build or now holds the
    exchanged prior directory to remove).
    """
    with _exclusive_output_lock(output_dir):
        if not overwrite:
            if os.path.lexists(output_dir):
                raise FileExistsError(
                    errno.EEXIST,
                    f"Destination already exists and overwrite=False: {output_dir}",
                    str(output_dir),
                )
            _atomic_rename_excl(staging_dir, output_dir)
            return True

        # overwrite=True
        if not os.path.lexists(output_dir):
            try:
                _atomic_rename_excl(staging_dir, output_dir)
                return True
            except FileExistsError:
                # Another writer published between lexists and rename; fall through to atomic exchange.
                pass

        if os.path.islink(output_dir) or not output_dir.is_dir():
            raise ExportError(
                f"Cannot atomically exchange non-directory/symlink destination: {output_dir}"
            )

        # Single-syscall atomic exchange: output_dir NEVER disappears for even a nanosecond.
        _atomic_exchange_dirs(staging_dir, output_dir)

    # Swap succeeded: output_dir now holds the complete verified new checkpoint,
    # and staging_dir now holds the old replaced checkpoint. Remove old checkpoint cleanly.
    shutil.rmtree(staging_dir, ignore_errors=False)
    return True


def _before_promote_hook(staging_dir: Path, output_dir: Path) -> None:
    """No-op hook executed right before promotion (patchable in concurrency tests)."""
    return None


def execute_export(
    plan: ExportPlan,
    output_dir: Path,
    *,
    overwrite: bool = False,
    verify: bool = False,
    expected_dtype: Optional[str] = None,
    quiet: bool = False,
) -> Dict[str, Any]:
    """Execute the validated export plan atomically via sibling staging + verification."""
    # Reject overlapping source/base/output paths BEFORE any filesystem mutation.
    validate_non_overlapping_paths(plan.source_dir, output_dir, plan.base_hf_dir)

    output_resolved = output_dir.resolve(strict=False)
    if os.path.lexists(output_resolved):
        if os.path.islink(output_resolved) or not output_resolved.is_dir():
            raise ExportError(f"Output path exists and is not a directory: {output_dir}")
        if not overwrite:
            raise FileExistsError(
                errno.EEXIST,
                f"Output directory {output_dir} already exists (pass --overwrite to replace)",
                str(output_dir),
            )

    # Validate every source shard header before staging anything.
    src_headers = _validate_source_shards_against_plan(plan)

    output_resolved.parent.mkdir(parents=True, exist_ok=True)
    staging_dir = (
        output_resolved.parent
        / f".{output_resolved.name}.staging.{os.getpid()}.{secrets.token_hex(6)}"
    )
    staging_dir.mkdir(mode=0o755, exist_ok=False)

    promoted = False
    try:
        weight_map: Dict[str, str] = {}
        shards_manifest: Dict[str, Any] = {}
        all_dtypes: Dict[str, int] = {}
        total_tensor_bytes = 0
        total_parameters = 0

        total_shards = len(plan.shard_groups)
        for idx, (out_shard_name, batch) in enumerate(plan.shard_groups, start=1):
            out_path = staging_dir / out_shard_name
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

        # Write model.safetensors.index.json inside staging_dir
        index_obj = {
            "metadata": {
                "total_size": total_tensor_bytes,
                "total_parameters": total_parameters,
            },
            "weight_map": dict(sorted(weight_map.items())),
        }
        (staging_dir / "model.safetensors.index.json").write_text(
            json.dumps(index_obj, indent=2) + "\n",
            encoding="utf-8",
        )

        # Write config.json inside staging_dir
        (staging_dir / "config.json").write_text(
            json.dumps(plan.target_config, indent=2) + "\n",
            encoding="utf-8",
        )

        # Copy strictly allowlisted companion files inside staging_dir
        copied_companions: List[str] = []
        for name, src_path in plan.companion_files:
            shutil.copy2(src_path, staging_dir / name)
            copied_companions.append(name)

        # Always run full verification inside staging_dir when --verify or --overwrite is set
        # so an unverified build can never replace an existing checkpoint.
        run_verify = verify or overwrite
        verification_summary: Optional[Dict[str, Any]] = None
        if run_verify:
            verification_summary = verify_export(
                plan,
                staging_dir,
                expected_dtype=plan.expected_dtype if expected_dtype is None else expected_dtype,
            )

        manifest = {
            "schema_version": SCHEMA_VERSION,
            "exporter": EXPORTER_ID,
            "mode": plan.mode,
            "source_dir": str(plan.source_dir),
            "base_hf_dir": str(plan.base_hf_dir) if plan.base_hf_dir is not None else None,
            "expected_dtype": plan.expected_dtype,
            "tensor_count": len(plan.planned_tensors),
            "shard_count": len(plan.shard_groups),
            "total_tensor_bytes": total_tensor_bytes,
            "total_parameters": total_parameters,
            "dtypes": dict(sorted(all_dtypes.items())),
            "key_remap_summary": plan.rule_counts,
            "config_changes": plan.config_diff,
            "copied_companion_files": copied_companions,
            "shards": shards_manifest,
            "verified": run_verify,
            "verification_summary": verification_summary,
        }
        (staging_dir / "export_manifest.json").write_text(
            json.dumps(manifest, indent=2) + "\n",
            encoding="utf-8",
        )

        _before_promote_hook(staging_dir, output_resolved)

        # Strictly preserve caller's overwrite choice during race-safe atomic promotion.
        promoted = _atomic_promote_directory(staging_dir, output_resolved, overwrite=overwrite)
        return manifest
    except Exception:
        if not promoted and staging_dir.exists():
            shutil.rmtree(staging_dir, ignore_errors=True)
        raise


def summarize_plan(plan: ExportPlan) -> Dict[str, Any]:
    return {
        "schema_version": SCHEMA_VERSION,
        "exporter": EXPORTER_ID,
        "dry_run": True,
        "mode": plan.mode,
        "source_dir": str(plan.source_dir),
        "base_hf_dir": str(plan.base_hf_dir) if plan.base_hf_dir is not None else None,
        "expected_dtype": plan.expected_dtype,
        "tensor_count": len(plan.planned_tensors),
        "shard_count": len(plan.shard_groups),
        "total_tensor_bytes": plan.total_tensor_bytes,
        "total_parameters": plan.total_parameters,
        "dtypes": plan.dtypes,
        "shard_headers_validated": True,
        "architecture_shapes_validated": True,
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
    lines.append(
        f"[{kind}] mode={summary['mode']} tensors={summary['tensor_count']} "
        f"shards={summary['shard_count']} dtypes={summary.get('dtypes')}"
    )
    lines.append(f"  source_dir: {summary['source_dir']}")
    if summary.get("base_hf_dir"):
        lines.append(f"  base_hf_dir: {summary['base_hf_dir']}")
    if summary.get("total_tensor_bytes") is not None:
        lines.append(
            f"  payload: {summary['total_tensor_bytes']} bytes, "
            f"{summary.get('total_parameters')} parameters"
        )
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
        lines.append(
            f"    added keys ({len(cfg_changes['added'])}): {', '.join(cfg_changes['added'][:10])}"
            + (" ..." if len(cfg_changes["added"]) > 10 else "")
        )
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
        help="Export mode (default: text-only for Gemma4ForCausalLM / gemma4_text)",
    )
    p.add_argument(
        "--base-hf-dir",
        type=Path,
        default=None,
        help=(
            "Original Hugging Face multimodal checkpoint directory "
            "(required for --mode multimodal; optional shape/dtype reference in text-only mode)"
        ),
    )
    p.add_argument(
        "--dry-run",
        action="store_true",
        help=(
            "Header-only preflight validation (validates config, index, every shard header on disk, "
            "BF16 dtype policy, and Gemma 4 tensor shapes without reading tensor payloads or writing files)"
        ),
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
        default=DEFAULT_EXPECTED_DTYPE,
        help=(
            f"Required tensor dtype enforced in preflight and verification "
            f"(default: {DEFAULT_EXPECTED_DTYPE}; pass 'any' only to opt out)"
        ),
    )
    p.add_argument(
        "--overwrite",
        action="store_true",
        help="Atomically replace an existing non-empty --output directory after staged verification",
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
        if args.output is not None and not args.verify_only and not args.dry_run:
            validate_non_overlapping_paths(args.input, args.output, args.base_hf_dir)

        plan = build_export_plan(
            source_dir=args.input,
            mode=args.mode,
            base_hf_dir=args.base_hf_dir,
            check_against_index=args.check_against_index,
            expected_dtype=args.expected_dtype,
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
    except (ExportError, FileExistsError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
