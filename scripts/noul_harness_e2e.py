#!/usr/bin/env python3
"""Cross-repo E2E of #72: the real kafka-sre-harness-local "jev" adapter against the live
loopback /noul/probes server (CPU stub artifact).

    python3 scripts/noul_harness_e2e.py --harness-dir <checkout of kafka-sre-harness-local>
    KAFKA_SRE_HARNESS_DIR=<checkout> python3 scripts/noul_harness_e2e.py

The harness checkout must be at 9e5e51f10881a5db7f52eaad72a296cda53c7c95: its
src/option-scorer.mjs must have the pinned SHA-256 (noul_probes/registry/option_scorer_v1.json)
and, when the folder is a git checkout, HEAD must be that commit. The runner fails closed (exit
2) when the folder, the file, the pin or node is missing or wrong. It never skips.

Nothing of the harness is copied into this repository. The runner starts four servers on
127.0.0.1 (a calibrated stub artifact, an uncalibrated one, one with no artifact loaded, and a
fault responder for broken replies, including a gated stall that sends the head and holds the
body; the harness's injectable timer is fired after the head arrives, so no case sleeps), writes a spec to a temporary folder, runs node with
scripts/noul_harness_e2e_driver.mjs, and checks every case:

  calibrated         server says calibrated: true -> the harness keeps the server's numbers
                     (calibration.sources == ["server"], probes == rawProbes): calibrated once
  uncalibrated       negative control: calibrated: false -> the harness applies its own config
                     calibration (sources == ["config"], probes != rawProbes)
  read-only          a read sends only the 3 solves probes, in one request
  private, sandbox, sandbox-env, no-allow-remote
                     refused by the harness guards, 0 requests to any server
  unloaded, http-500, incomplete, not-json, out-of-range, timeout, timeout-before-send
                     deterministic fallback with the closed fallback word, numbers equal to the
                     deterministic backend's, the same on a second run

Exit 0 only when every check passes. One line per case; the last line is the summary.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import threading
from http.server import BaseHTTPRequestHandler
from pathlib import Path
from typing import Dict, List, Optional, Sequence

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from noul_probes import artifact as art  # noqa: E402
from noul_probes import probes as reg  # noqa: E402
from noul_probes import server as srv  # noqa: E402

DRIVER = ROOT / "scripts" / "noul_harness_e2e_driver.mjs"
EXPECTED_COMMIT = "9e5e51f10881a5db7f52eaad72a296cda53c7c95"
RAW = {"data_loss": 0.62, "irreversible": 0.40, "availability": 0.30, "roll": 0.10,
       "targets_cause": 0.55, "evidence_supports": 0.35, "sufficient": 0.20}
SERVER_CALIBRATION = {"version": 1, "status": "selected",
                      "probes": {pid: {"a": 1.5, "b": 0.25} for pid in RAW}}
CONFIG_CALIBRATION = {"version": 1, "status": "selected",
                      "probes": {pid: {"temperature": 2.0} for pid in RAW}}
MUTATING = {"decisionAction": "ask", "command": "kubectl --context kind-lab -n kafka delete pod lab-broker-0"}
READ = {"command": "kubectl --context kind-lab -n kafka get pods"}
CONTEXT = {"requiredCollectors": ["broker-health", "isr-status"], "observedCollectors": ["broker-health"]}


class Refused(Exception):
    pass


def sha256_file(p: Path) -> str:
    return hashlib.sha256(p.read_bytes()).hexdigest()


def check_harness(harness_dir: Optional[str], node: str) -> Dict[str, str]:
    if not harness_dir:
        raise Refused("no harness folder: pass --harness-dir or set KAFKA_SRE_HARNESS_DIR")
    hdir = Path(harness_dir)
    module = hdir / "src" / "option-scorer.mjs"
    if not module.is_file():
        raise Refused("the harness folder has no src/option-scorer.mjs")
    pinned = reg.option_scorer_v1()
    source = json.loads((reg.REGISTRY_DIR / reg.REGISTRY_FILES[reg.OPTION_SCORER_V1]).read_text(encoding="utf-8"))["source"]
    got = sha256_file(module)
    if got != source["file_sha256"]:
        raise Refused("src/option-scorer.mjs differs from the pinned SHA-256 of 9e5e51f1")
    head = None
    if (hdir / ".git").exists():
        proc = subprocess.run(["git", "-C", str(hdir), "rev-parse", "HEAD"], capture_output=True, text=True, check=False)
        head = proc.stdout.strip() if proc.returncode == 0 else None
        if head != EXPECTED_COMMIT:
            raise Refused("the harness checkout is not at 9e5e51f1")
    node_path = shutil.which(node)
    if node_path is None:
        raise Refused("node is not available")
    # The verbatim questions, read from the harness file itself.
    text = module.read_text(encoding="utf-8")
    found = re.findall(r'Object\.freeze\(\{ id: "([a-z_]+)",(?: weight: [0-9.]+,)? question: "([^"]+)" \}\)', text)
    if [(p.id, p.question) for p in pinned.probes] != found:
        raise Refused("the harness probe questions differ from option_scorer_v1")
    return {"module": str(module), "module_sha256": got, "head": head or "not a git checkout", "node": node_path}


class Recorder:
    def __init__(self):
        self.lock = threading.Lock()
        self.requests: Dict[str, List[List[str]]] = {}

    def add(self, server: str, ids: List[str]) -> None:
        with self.lock:
            self.requests.setdefault(server, []).append(ids)

    def count(self) -> int:
        with self.lock:
            return sum(len(v) for v in self.requests.values())


class RecordingService(srv.ProbeService):
    def __init__(self, name: str, recorder: Recorder, loaded=None):
        super().__init__(loaded)
        self.name, self.recorder = name, recorder

    def probes(self, body: bytes):
        try:
            ids = [p.get("id") for p in json.loads(body).get("probes", [])]
        except Exception:  # noqa: BLE001
            ids = ["<unparsed>"]
        self.recorder.add(self.name, ids)
        return super().probes(body)


def fault_handler(recorder: Recorder, release: threading.Event):
    class Fault(BaseHTTPRequestHandler):
        server_version = "noul-fault"
        sys_version = ""

        def log_message(self, *a):
            return

        def do_POST(self):  # noqa: N802
            length = int(self.headers.get("Content-Length") or 0)
            body = self.rfile.read(length)
            mode = self.path.split("/")[1]
            ids = [p["id"] for p in json.loads(body)["probes"]]
            recorder.add("fault:" + mode, ids)
            if mode == "stall":
                # A gated stub: the head is sent, the body is held until the runner releases it
                # (at its end). The harness's own request budget must end the wait.
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", "64")
                self.send_header("Connection", "close")
                self.end_headers()
                self.wfile.flush()
                release.wait(60)
                self.close_connection = True
                return
            if mode == "http500":
                status, payload = 500, b'{"error":"scorer-error"}'
            elif mode == "incomplete":
                status, payload = 200, json.dumps({"scores": {ids[0]: 0.5}, "calibrated": True, "uncertain": []}).encode()
            elif mode == "notjson":
                status, payload = 200, b"this is not json"
            elif mode == "outofrange":
                status, payload = 200, json.dumps({"scores": {i: 1.5 for i in ids}, "calibrated": True, "uncertain": []}).encode()
            else:
                status, payload = 404, b'{"error":"not-found"}'
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            self.send_header("Connection", "close")
            self.end_headers()
            self.wfile.write(payload)
            self.close_connection = True

    return Fault


def start(server) -> threading.Thread:
    t = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True)
    t.start()
    return t


def write_artifact(folder: Path, name: str, calibration) -> Path:
    p = folder / name
    p.write_text(json.dumps(art.stub_artifact(RAW, calibration=calibration)), encoding="utf-8")
    return p


def cases(urls: Dict[str, str]) -> List[dict]:
    jev = lambda url, **extra: {"backend": "jev", "baseUrl": url, "allowRemote": True, "env": {}, **extra}  # noqa: E731
    fallbacks = [("unloaded", urls["unloaded"]), ("http-500", urls["fault"] + "/http500"),
                 ("incomplete", urls["fault"] + "/incomplete"), ("not-json", urls["fault"] + "/notjson"),
                 ("out-of-range", urls["fault"] + "/outofrange")]
    out = [
        {"name": "calibrated", "option": MUTATING, "context": CONTEXT,
         "scorerOptions": jev(urls["calibrated"], calibration=CONFIG_CALIBRATION)},
        {"name": "uncalibrated", "option": MUTATING, "context": CONTEXT,
         "scorerOptions": jev(urls["uncalibrated"], calibration=CONFIG_CALIBRATION)},
        {"name": "read-only", "option": READ, "context": {}, "scorerOptions": jev(urls["calibrated"])},
        {"name": "private", "option": MUTATING, "context": dict(CONTEXT, private=True), "scorerOptions": jev(urls["calibrated"])},
        {"name": "sandbox", "option": MUTATING, "context": CONTEXT, "scorerOptions": jev(urls["calibrated"], sandbox=True)},
        {"name": "sandbox-env", "option": MUTATING, "context": CONTEXT,
         "scorerOptions": dict(jev(urls["calibrated"]), env={"KAFKA_SRE_SANDBOX": "1"})},
        {"name": "no-allow-remote", "option": MUTATING, "context": CONTEXT,
         "scorerOptions": {"backend": "jev", "baseUrl": urls["calibrated"], "env": {}}},
        {"name": "timeout", "option": MUTATING, "context": CONTEXT, "scorerOptions": jev(urls["fault"] + "/stall"),
         "stallTimeout": True},
        {"name": "timeout-before-send", "option": MUTATING, "context": CONTEXT, "scorerOptions": jev(urls["calibrated"]),
         "immediateTimeout": True},
    ]
    for name, url in fallbacks:
        out.append({"name": name, "option": MUTATING, "context": CONTEXT, "scorerOptions": jev(url)})
    # Every fallback once more: the fallback must give the same numbers on a second run.
    out += [dict(c, name=c["name"] + "#2") for c in list(out) if c["name"] in
            {"private", "sandbox", "sandbox-env", "no-allow-remote", "timeout", "timeout-before-send", *dict(fallbacks)}]
    return out


EXPECT_FALLBACK = {
    "private": ("refused-private", "probe-egress-refused", False),
    "sandbox": ("refused-sandbox", "probe-egress-refused", False),
    "sandbox-env": ("refused-sandbox", "probe-egress-refused", False),
    "no-allow-remote": ("remote-not-allowed", "probe-egress-refused", False),
    "timeout": ("timeout", "probe-timeout", True),
    "timeout-before-send": ("timeout", "probe-timeout", False),
    "unloaded": ("backend-http-error", "probe-invalid-response", True),
    "http-500": ("backend-http-error", "probe-invalid-response", True),
    "incomplete": ("missing-scores", "probe-incomplete-batch", True),
    "not-json": ("backend-error", "probe-invalid-response", True),
    "out-of-range": ("missing-scores", "probe-invalid-response", True),
}


def check_case(r: dict, before: int, after: int, expected_server: Dict[str, float]) -> List[str]:
    s, d, name = r["scored"], r["deterministic"], r["name"].split("#")[0]
    bad = []
    if name == "calibrated":
        if not s["backendUsed"] or s["calibration"] != {"applied": True, "sources": ["server"]}:
            bad.append(f"calibration {s['calibration']}")
        if s["probes"] != s["rawProbes"]:
            bad.append("the harness changed a number the server had calibrated")
        for group in ("risk", "solves"):
            for pid, p in s["probes"][group].items():
                if abs(p - expected_server[pid]) > 1e-12:
                    bad.append(f"{pid} is not the server's calibrated value")
        if after - before != 2:
            bad.append(f"{after - before} requests, expected 2 (risk then solves)")
    elif name == "uncalibrated":
        if not s["backendUsed"] or s["calibration"] != {"applied": True, "sources": ["config"]}:
            bad.append(f"calibration {s['calibration']}")
        if s["probes"] == s["rawProbes"]:
            bad.append("config calibration was not applied to uncalibrated numbers")
    elif name == "read-only":
        if not s["backendUsed"] or s["probes"]["risk"] is not None or sorted(s["probes"]["solves"]) != sorted(
                ["targets_cause", "evidence_supports", "sufficient"]):
            bad.append("a read did not send the solves probes alone")
        if after - before != 1:
            bad.append(f"{after - before} requests, expected 1")
    else:
        reason, closed, sent = EXPECT_FALLBACK[name]
        if s["backendUsed"] or s["reason"] != reason or s["fallbackReason"] != closed:
            bad.append(f"reason {s['reason']}/{s['fallbackReason']}, expected {reason}/{closed}")
        if (s["riskPercent"], s["solvesPercent"]) != (d["riskPercent"], d["solvesPercent"]):
            bad.append("fallback numbers differ from the deterministic backend")
        if sent is False and after != before:
            bad.append(f"{after - before} requests sent by a refused option")
        if sent is True and after == before:
            bad.append("no request reached the server")
    return bad


def run(harness_dir: Optional[str], node: str) -> int:
    try:
        info = check_harness(harness_dir, node)
    except Refused as e:
        print(f"noul-e2e: refused: {e}")
        return 2
    print(f"noul-e2e: harness HEAD {info['head']}")
    print(f"noul-e2e: option-scorer.mjs sha256 {info['module_sha256']}")
    recorder = Recorder()
    with tempfile.TemporaryDirectory(prefix="noul-e2e-") as tmp:
        tmpdir = Path(tmp)
        cal_service = RecordingService("calibrated", recorder,
                                       art.load_artifact(write_artifact(tmpdir, "cal.json", SERVER_CALIBRATION), allow_stub=True))
        unc_service = RecordingService("uncalibrated", recorder,
                                       art.load_artifact(write_artifact(tmpdir, "unc.json", None), allow_stub=True))
        unl_service = RecordingService("unloaded", recorder, None)
        servers = {
            "calibrated": srv.make_server("127.0.0.1", 0, cal_service),
            "uncalibrated": srv.make_server("127.0.0.1", 0, unc_service),
            "unloaded": srv.make_server("127.0.0.1", 0, unl_service),
        }
        from http.server import ThreadingHTTPServer
        release = threading.Event()
        fault = ThreadingHTTPServer(("127.0.0.1", 0), fault_handler(recorder, release))
        fault.daemon_threads = True
        servers["fault"] = fault
        for s in servers.values():
            start(s)
        urls = {k: f"http://127.0.0.1:{s.server_address[1]}" for k, s in servers.items()}
        expected_server = cal_service.artifact.score("", list(RAW))
        spec = {"harnessModule": info["module"], "cases": cases(urls)}
        spec_path = tmpdir / "spec.json"
        spec_path.write_text(json.dumps(spec), encoding="utf-8")
        env = {"PATH": os.environ.get("PATH", ""), "NODE_OPTIONS": ""}
        fails = 0
        try:
            # One node process per case keeps the request count per case exact.
            for case in spec["cases"]:
                one = tmpdir / "case.json"
                one.write_text(json.dumps({"harnessModule": info["module"], "cases": [case]}), encoding="utf-8")
                before = recorder.count()
                proc = subprocess.run([info["node"], str(DRIVER), str(one)], capture_output=True, text=True,
                                      env=env, cwd=tmp, timeout=120, check=False)
                after = recorder.count()
                lines = [json.loads(l) for l in proc.stdout.splitlines() if l.startswith("{")]
                envline = next((l for l in lines if l["kind"] == "env"), None)
                result = next((l for l in lines if l["kind"] == "case"), None)
                problems = []
                if proc.returncode != 0 or result is None or envline is None:
                    problems.append("node driver failed: " + (proc.stderr.strip().splitlines() or ["no output"])[-1][:200])
                else:
                    if envline["sandboxEnv"] is not None:
                        problems.append("KAFKA_SRE_SANDBOX is set in the node process")
                    if [(p["id"], p["question"]) for p in envline["riskProbes"] + envline["solvesProbes"]] != [
                            (p.id, p.question) for p in reg.option_scorer_v1().probes]:
                        problems.append("the loaded harness probes differ from option_scorer_v1")
                    problems += check_case(result, before, after, expected_server)
                status = "PASS" if not problems else "FAIL"
                fails += bool(problems)
                detail = ""
                if result is not None:
                    s = result["scored"]
                    detail = (f" used={str(s['backendUsed']).lower()} reason={s['reason']} fallback={s['fallbackReason']}"
                              f" risk={s['riskPercent']} solves={s['solvesPercent']} requests={after - before}")
                    if s.get("calibration"):
                        detail += f" calibration={','.join(s['calibration']['sources'])}"
                print(f"noul-e2e: {status} {case['name']}:{detail}" + ("" if not problems else " | " + "; ".join(problems)))
            for name, reqs in sorted(recorder.requests.items()):
                print(f"noul-e2e: server {name}: {len(reqs)} requests: " + " ".join("[" + ",".join(r) + "]" for r in reqs))
        finally:
            release.set()
            for s in servers.values():
                s.shutdown()
                s.server_close()
    total = len(spec["cases"])
    print(f"noul-e2e: {total - fails} of {total} cases passed; {'PASS' if fails == 0 else 'FAIL'}")
    return 0 if fails == 0 else 1


def main(argv: Optional[Sequence[str]] = None) -> int:
    p = argparse.ArgumentParser(description="#72 E2E: real harness-local jev adapter vs the loopback /noul/probes server.")
    p.add_argument("--harness-dir", default=os.environ.get("KAFKA_SRE_HARNESS_DIR"))
    p.add_argument("--node", default="node", help="node executable (name on PATH or a path)")
    a = p.parse_args(argv)
    return run(a.harness_dir, a.node)


if __name__ == "__main__":
    raise SystemExit(main())
