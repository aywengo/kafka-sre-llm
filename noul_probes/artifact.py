"""Versioned scorer artifacts for the /noul/probes server, loaded strictly offline.

An artifact is one local JSON file:

    {
      "format": "noul-probe-artifact/v1",
      "artifact_version": "cpu-stub-0.1.0",
      "model_id": "kafka-sre-jev-cpu-stub",
      "probe_registries": {"option_scorer_v1": "<registry digest>"},
      "scorer": {"kind": "cpu-stub", "raw_scores": {"data_loss": 0.9, ...}},
      "calibration": null
    }

The file is read from disk and nothing else: no download, no hub, no network. The registries it
names must match the versioned registries of this package by digest, so an artifact made for
other questions is refused. `calibration`, when present, is a selected calibration of
noul_probes.calibration that covers every served probe; only then does the server say
`calibrated: true`.

The only scorer kind of this CPU scaffold is "cpu-stub": a fixed raw probability per probe, for
tests and the harness E2E. It is gated: a server loads it only when started with an explicit
allow_stub flag. Candidate A and Candidate B scorers are not part of this scaffold (they need
an Owner GPU go and a separate #72 ledger).
"""

from __future__ import annotations

import hashlib
import json
import math
from dataclasses import dataclass, field
from pathlib import Path
from typing import Dict, Mapping, Optional, Sequence, Tuple

from . import calibration as cal
from . import probes as reg

ARTIFACT_FORMAT = "noul-probe-artifact/v1"
MAX_ARTIFACT_BYTES = 1 << 20
SCORER_KINDS = ("cpu-stub",)
GATED_SCORER_KINDS = frozenset({"cpu-stub"})
TEXT_LIMIT = 128


class ArtifactError(ValueError):
    """Raised with a fixed message that never repeats a path or a value."""


def _strict_object(pairs):
    out = {}
    for k, v in pairs:
        if k in out:
            raise ArtifactError("artifact has a duplicate key")
        out[k] = v
    return out


def _no_constant(_name):
    raise ArtifactError("artifact holds a non-finite number")


def _short_text(value) -> bool:
    return isinstance(value, str) and 0 < len(value) <= TEXT_LIMIT and value.isprintable() and value == value.strip()


@dataclass(frozen=True)
class LoadedArtifact:
    artifact_version: str
    model_id: str
    sha256: str
    registries: Tuple[str, ...]
    questions: Mapping[str, str]
    raw_scores: Mapping[str, float]
    calibration: Optional[Mapping[str, Mapping[str, float]]] = field(default=None)

    @property
    def calibrated(self) -> bool:
        return self.calibration is not None

    def served_ids(self) -> Tuple[str, ...]:
        return tuple(self.questions)

    def score(self, subject: str, probe_ids: Sequence[str]) -> Dict[str, float]:
        """{id: probability} for the ids asked, calibrated once when the artifact carries a calibration."""
        out: Dict[str, float] = {}
        for pid in probe_ids:
            p = float(self.raw_scores[pid])
            if self.calibration is not None:
                p = cal.calibrate_probability(p, self.calibration[pid])
            if not (math.isfinite(p) and 0.0 <= p <= 1.0):
                raise ArtifactError("scorer gave a number outside [0, 1]")
            out[pid] = p
        return out


def parse_artifact(raw: Mapping, *, file_sha256: str, allow_stub: bool) -> LoadedArtifact:
    if not isinstance(raw, Mapping):
        raise ArtifactError("artifact must be a JSON object")
    allowed = {"format", "artifact_version", "model_id", "probe_registries", "scorer", "calibration"}
    if set(raw) - allowed or {"format", "artifact_version", "model_id", "probe_registries", "scorer"} - set(raw):
        raise ArtifactError("artifact fields are not the v1 fields")
    if raw["format"] != ARTIFACT_FORMAT:
        raise ArtifactError("artifact format is not noul-probe-artifact/v1")
    if not _short_text(raw["artifact_version"]) or not _short_text(raw["model_id"]):
        raise ArtifactError("artifact version or model id is not a short plain text")
    regs = raw["probe_registries"]
    if not isinstance(regs, Mapping) or not regs:
        raise ArtifactError("artifact names no probe registry")
    loaded = []
    for version in sorted(regs):
        try:
            r = reg.load_registry(version)
        except reg.RegistryError:
            raise ArtifactError("artifact names an unknown probe registry") from None
        if regs[version] != r.digest:
            raise ArtifactError("artifact was made for other probe questions (registry digest differs)")
        loaded.append(r)
    questions = {pid: p.question for pid, p in reg.combined_questions(loaded).items()}
    scorer = raw["scorer"]
    if not isinstance(scorer, Mapping) or scorer.get("kind") not in SCORER_KINDS:
        raise ArtifactError("artifact scorer kind is not known")
    if scorer["kind"] in GATED_SCORER_KINDS and not allow_stub:
        raise ArtifactError("a stub scorer needs the explicit allow-stub gate")
    if set(scorer) != {"kind", "raw_scores"}:
        raise ArtifactError("cpu-stub scorer takes kind and raw_scores only")
    raw_scores = scorer["raw_scores"]
    if not isinstance(raw_scores, Mapping) or set(raw_scores) != set(questions):
        raise ArtifactError("cpu-stub raw_scores must name exactly the served probes")
    for v in raw_scores.values():
        if isinstance(v, bool) or not isinstance(v, (int, float)) or not math.isfinite(v) or not 0.0 <= v <= 1.0:
            raise ArtifactError("cpu-stub raw score is not a number in [0, 1]")
    calibration = None
    if raw.get("calibration") is not None:
        try:
            calibration = cal.parse_calibration(raw["calibration"], list(questions))
        except cal.CalibrationError:
            raise ArtifactError("artifact calibration is not a selected calibration of every served probe") from None
    return LoadedArtifact(
        artifact_version=raw["artifact_version"],
        model_id=raw["model_id"],
        sha256=file_sha256,
        registries=tuple(r.version for r in loaded),
        questions=questions,
        raw_scores={k: float(v) for k, v in raw_scores.items()},
        calibration=calibration,
    )


def load_artifact(path: Path, *, allow_stub: bool = False) -> LoadedArtifact:
    """Read one local artifact file. Errors carry fixed text only."""
    p = Path(path)
    try:
        if not p.is_file():
            raise ArtifactError("artifact file is missing")
        size = p.stat().st_size
        if size > MAX_ARTIFACT_BYTES:
            raise ArtifactError("artifact file is too large")
        data = p.read_bytes()
    except OSError:
        raise ArtifactError("artifact file is unreadable") from None
    try:
        raw = json.loads(data.decode("utf-8"), object_pairs_hook=_strict_object, parse_constant=_no_constant)
    except (UnicodeDecodeError, json.JSONDecodeError):
        raise ArtifactError("artifact file is not JSON") from None
    return parse_artifact(raw, file_sha256=hashlib.sha256(data).hexdigest(), allow_stub=allow_stub)


def stub_artifact(raw_scores: Mapping[str, float], *, calibration=None, registries=(reg.OPTION_SCORER_V1,),
                  artifact_version="cpu-stub-0.1.0", model_id="kafka-sre-jev-cpu-stub") -> dict:
    """The JSON object of a cpu-stub artifact (for tests and the E2E runner)."""
    return {
        "format": ARTIFACT_FORMAT,
        "artifact_version": artifact_version,
        "model_id": model_id,
        "probe_registries": {v: reg.load_registry(v).digest for v in registries},
        "scorer": {"kind": "cpu-stub", "raw_scores": dict(raw_scores)},
        "calibration": calibration,
    }
