"""CPU-only scaffold of issue #72: the probe registries, the public probe dataset builder, the
loopback /noul/probes server and the Candidate A / B parity and benchmark contract.

Pure Python standard library. Nothing here loads a model, uses a GPU or opens an outbound
network connection; the benchmark report says "not measured" until an Owner GPU go and a
separate #72 ledger exist.
"""

__all__ = ["probes", "calibration", "artifact", "server", "dataset", "metrics", "overlap_gate"]
