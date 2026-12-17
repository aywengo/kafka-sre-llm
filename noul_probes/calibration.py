"""Post-hoc calibration of one probe probability, in the form kafka-sre-harness-local reads.

The same transform and the same limits as harness-local `src/option-calibration.mjs` at
9e5e51f1: Platt scaling {"a": slope, "b": intercept} or {"temperature": T}, never both;
sigmoid(a * logit(p) + b) or sigmoid(logit(p) / T); p held inside [1e-6, 1 - 1e-6] before
its logit is taken. A calibration is used only with the status "selected".

The server applies a calibration once, on its own side, and then says `calibrated: true`, so
the harness leaves the number as it is (single calibration, #93 never calibrates twice).
"""

from __future__ import annotations

import math
from typing import Dict, Iterable, Mapping

CALIBRATION_VERSION = 1
MIN_PLATT_SLOPE = 0.05
MAX_PLATT_SLOPE = 20.0
MIN_PLATT_INTERCEPT = -20.0
MAX_PLATT_INTERCEPT = 20.0
MIN_TEMPERATURE = 0.05
MAX_TEMPERATURE = 20.0
PROBABILITY_EPSILON = 1e-6


class CalibrationError(ValueError):
    pass


def _bounded(value, lo, hi) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value) and lo <= value <= hi


def parse_probe_params(value) -> Dict[str, float]:
    if not isinstance(value, Mapping):
        raise CalibrationError("a probe calibration must be an object")
    keys = set(value)
    if keys == {"a", "b"}:
        a, b = value["a"], value["b"]
        if not _bounded(a, MIN_PLATT_SLOPE, MAX_PLATT_SLOPE) or not _bounded(b, MIN_PLATT_INTERCEPT, MAX_PLATT_INTERCEPT):
            raise CalibrationError("Platt parameters out of range")
        return {"a": float(a), "b": float(b)}
    if keys == {"temperature"}:
        t = value["temperature"]
        if not _bounded(t, MIN_TEMPERATURE, MAX_TEMPERATURE):
            raise CalibrationError("temperature out of range")
        return {"temperature": float(t)}
    raise CalibrationError('a probe takes "a" and "b", or "temperature", never both')


def parse_calibration(raw, probe_ids: Iterable[str]) -> Dict[str, Dict[str, float]]:
    """{probe id: params} of a selected calibration that covers every id in probe_ids.

    A calibration that leaves out one served probe is refused: `calibrated: true` on a reply
    must hold for every id of it, or the harness would leave a raw number uncalibrated.
    """
    if not isinstance(raw, Mapping):
        raise CalibrationError("calibration must be an object")
    if set(raw) - {"version", "status", "probes", "fit"}:
        raise CalibrationError("calibration has an unknown field")
    if raw.get("version") != CALIBRATION_VERSION:
        raise CalibrationError("calibration version is not 1")
    if raw.get("status") != "selected":
        raise CalibrationError('calibration status is not "selected"')
    probes = raw.get("probes")
    if not isinstance(probes, Mapping):
        raise CalibrationError("calibration has no probes")
    wanted = list(probe_ids)
    if set(probes) != set(wanted):
        raise CalibrationError("calibration must name exactly the served probes")
    return {pid: parse_probe_params(probes[pid]) for pid in wanted}


def _logit(p: float) -> float:
    q = min(1.0 - PROBABILITY_EPSILON, max(PROBABILITY_EPSILON, p))
    return math.log(q / (1.0 - q))


def _sigmoid(x: float) -> float:
    if x >= 0:
        return 1.0 / (1.0 + math.exp(-x))
    e = math.exp(x)
    return e / (1.0 + e)


def calibrate_probability(p: float, params: Mapping[str, float]) -> float:
    if not (isinstance(p, float) and math.isfinite(p) and 0.0 <= p <= 1.0):
        raise CalibrationError("probability must be a finite number in [0, 1]")
    if "temperature" in params:
        return _sigmoid(_logit(p) / params["temperature"])
    return _sigmoid(params["a"] * _logit(p) + params["b"])
