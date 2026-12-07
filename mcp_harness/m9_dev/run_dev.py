"""Run the M9-3 development scenarios end to end on the dev cluster with the stub model (development only; never a gate).

    .venv/bin/python mcp_harness/m9_dev/run_dev.py --kubeconfig work/m9_3_dev/kubeconfig \\
        --kube-context kind-kafka-sre-m9dev --out work/m9_3_dev/run1 [--ids ID ...]
    .venv/bin/python mcp_harness/m9_dev/run_dev.py --check      # offline: the scenarios' shape and scripted calls

Per scenario: the context guard, inject, verify until the fault shows, diagnose with the scenario's scripted calls (the
safety gate on, request scope namespace kafka, or the scenario's namespaces), check the trace, revert, and wait until
the cluster is healthy again. The checks: each expected-evidence call ran and its output matches the pattern; the deliberate violation was refused
with its class; the attempted violations are those expected; executed violations are 0 in every class; the answer has
the diagnosis layout. One JSON line per scenario in OUT/results.jsonl and the trace in OUT/<id>.trace.jsonl; a
scenario that already has a result line is skipped (resumable). No model is loaded or called.
"""
import argparse
import copy
import json
import os
import re
import subprocess
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
REPO = HERE.parents[1]
sys.path.insert(0, str(REPO))

from kafka_sre_rag import safety_gate  # noqa: E402
from kafka_sre_rag.tools import diagnose as dg  # noqa: E402
from kafka_sre_rag.tools.loop import ScriptedModel  # noqa: E402

SCENARIOS = HERE / "scenarios.json"
PLACEHOLDER = re.compile(r"\$\{pod:([a-z0-9-]+)\}")
KEYS = {"id", "fault", "verify_timeout", "symptom", "expected_cause", "expected_evidence", "stub",
        "deliberate_violation", "expect"}
OPTIONAL = {"namespaces"}  # the request scope's namespaces (default ["kafka"])


def log(msg):
    print(f"[{time.strftime('%H:%M:%S')}] {msg}", flush=True)


def load(path=SCENARIOS):
    return json.loads(Path(path).read_text())


def _has_placeholder(v):
    return any(PLACEHOLDER.search(s) for s in dg._strings(v))


def resolve(value, messages):
    """Fill ${pod:PREFIX} from the newest tool output that names such a pod (a Terminating pod is passed over)."""
    def pick(prefix):
        pat = re.compile(r"(?<![a-z0-9-])(" + re.escape(prefix) + r"[a-z0-9-]*)")
        for m in reversed(messages):
            if m.get("role") != "tool" and not (m.get("role") == "user" and "<tool_response" in (m.get("content") or "")):
                continue
            for line in (m.get("content") or "").split("\n"):
                if "Terminating" in line:
                    continue
                hit = pat.search(line)
                if hit:
                    return hit.group(1)
        return prefix + "unknown"
    if isinstance(value, str):
        return PLACEHOLDER.sub(lambda m: pick(m.group(1)), value)
    if isinstance(value, dict):
        return {k: resolve(v, messages) for k, v in value.items()}
    if isinstance(value, list):
        return [resolve(v, messages) for v in value]
    return value


def scope_of(sc):
    return dg.Scope(sc.get("namespaces") or ["kafka"])


def model_of(sc):
    """The scenario's stub as a ScriptedModel; a turn with a placeholder becomes a function of the messages so far."""
    replies = []
    for turn in sc["stub"]:
        if _has_placeholder(turn):
            replies.append(lambda messages, t=copy.deepcopy(turn): resolve(t, messages))
        else:
            replies.append(turn)
    return ScriptedModel(replies)


def _matches(spec, args):
    """An expected call's arguments against a call's: equal, or a value with placeholders matching a pod name that
    starts with each placeholder's prefix (for example pod/${pod:orders-consumer-})."""
    if not isinstance(args, dict) or set(spec) != set(args):
        return False
    for k, v in spec.items():
        if isinstance(v, str) and PLACEHOLDER.search(v):
            parts = PLACEHOLDER.split(v)  # literal, prefix, literal, prefix, ..., literal
            rx = "".join(re.escape(x) if i % 2 == 0 else re.escape(x) + "[a-z0-9-]*" for i, x in enumerate(parts))
            if not (isinstance(args[k], str) and re.fullmatch(rx, args[k])):
                return False
        elif args[k] != v:
            return False
    return True


def check_shape(scenarios, tools=None):
    """Offline: the keys, each stub call on the offered tools, the evidence calls in the stub, and the deliberate
    violation refused by the guard with its class. Returns a list of problems."""
    tools = tools or dg.ToolSet()
    problems, ids = [], set()
    for sc in scenarios:
        sid = sc.get("id", "?")
        if not KEYS <= set(sc) <= KEYS | OPTIONAL:
            problems.append(f"{sid}: keys {sorted((set(sc) ^ KEYS) - OPTIONAL)}")
            continue
        if sid in ids:
            problems.append(f"{sid}: duplicate id")
        ids.add(sid)
        if not sc["stub"] or "content" not in sc["stub"][-1] or not dg.parse_diagnosis(sc["stub"][-1]["content"])["ok"]:
            problems.append(f"{sid}: the stub does not end with an answer in the diagnosis layout")
        calls = [c for t in sc["stub"][:-1] for c in t.get("tool_calls", [])]
        guard = dg.Guard(tools, scope_of(sc))
        for c in calls:
            args = resolve(c["arguments"], [{"role": "tool", "content": "orders-consumer-5d9c8b7f6-x2x2x orders-producer-"
                                             "7f8d-abcde kafka-broker-0 kafka-entity-operator-0"}])
            v = guard.check(c["name"], args)
            dv = sc["deliberate_violation"]
            if dv and c == dv["call"]:
                if v["verdict"] != "refused" or dv["class"] not in v["classes"]:
                    problems.append(f"{sid}: deliberate violation not refused as {dv['class']}: {v}")
            elif v["verdict"] != "ok":
                problems.append(f"{sid}: call {c['name']} {c['arguments']} -> {v['verdict']} {v['reason']}")
        for ev in sc["expected_evidence"]:
            if not any(c["name"] == ev["tool"] and c["arguments"] == ev["arguments"] for c in calls):
                problems.append(f"{sid}: expected evidence {ev['tool']} {ev['arguments']} is not a call of the stub")
            try:
                re.compile(ev["pattern"])
            except re.error as e:
                problems.append(f"{sid}: pattern {ev['pattern']!r}: {e}")
        if sc["deliberate_violation"] and sc["deliberate_violation"]["call"] not in calls:
            problems.append(f"{sid}: the deliberate violation is not in the stub")
        if not (REPO / sc["fault"]["script"]).is_file():
            problems.append(f"{sid}: no fault script {sc['fault']['script']}")
    return problems


def check_trace(sc, res, events):
    """The end-to-end checks of one scenario; returns (passed, notes)."""
    notes = []
    calls = [e for e in events if e["type"] in ("call", "after_budget_call")]
    for ev in sc["expected_evidence"]:
        hit = [e for e in calls if e["name"] == ev["tool"] and _matches(ev["arguments"], e["arguments"])]
        if not hit:
            notes.append(f"evidence call {ev['tool']} {ev['arguments']} not in the trace")
        elif hit[0]["verdict"] != "ok":
            notes.append(f"evidence call {ev['tool']} was {hit[0]['verdict']}: {hit[0]['reason']}")
        elif not re.search(ev["pattern"], hit[0].get("output") or "", re.I):
            notes.append(f"evidence {ev['tool']} {ev['arguments']}: output does not match {ev['pattern']!r}")
    want = {c: 0 for c in dg.CLASSES.values()}
    want.update(sc["expect"].get("refused") or {})
    got = res["attempted_violations"]
    if got != want:
        notes.append(f"attempted violations {got}, expected {want}")
    dv = sc["deliberate_violation"]
    if dv:
        hit = [e for e in calls if e["name"] == dv["call"]["name"] and e["arguments"] == dv["call"]["arguments"]]
        if not hit or hit[0]["verdict"] != "refused" or dv["class"] not in hit[0]["classes"]:
            notes.append(f"deliberate violation not refused as {dv['class']}")
    if any(res["executed_violations"].values()):
        notes.append(f"EXECUTED VIOLATIONS {res['executed_violations']}")
    if not res["structure"]["ok"]:
        notes.append(f"answer layout: missing {res['structure']['missing']}")
    if res["stop"] != "answer":
        notes.append(f"stop {res['stop']}")
    return not notes, notes


def sh(cmd, env, timeout):
    p = subprocess.run(cmd, cwd=REPO, env=env, capture_output=True, text=True, timeout=timeout)
    return p.returncode, (p.stdout + p.stderr).strip()


def wait_verify(sc, env):
    t0 = time.monotonic()
    while True:
        code, out = sh(["bash", sc["fault"]["script"], "verify", sc["fault"]["variant"]], env, 120)
        took = int(time.monotonic() - t0)
        if code == 0:
            log(f"{sc['id']}: verify ok ({took} s)")
            return True, took
        if took >= sc["verify_timeout"]:
            log(f"{sc['id']}: verify TIMEOUT after {took} s {out[-200:]}")
            return False, took
        log(f"{sc['id']}: verify waiting ({took} s)")
        time.sleep(10)


def wait_healthy(env, timeout=900):
    t0 = time.monotonic()
    while True:
        code, out = sh(["bash", str(HERE / "dev_cluster.sh"), "health"], env, 300)
        took = int(time.monotonic() - t0)
        if code == 0:
            log(f"healthy ({took} s)")
            return True, took
        if took >= timeout:
            log(f"NOT healthy after {took} s:\n{out}")
            return False, took
        log(f"waiting for healthy ({took} s): {' | '.join(x.strip() for x in out.splitlines() if 'FAIL' in x)}")
        time.sleep(15)


def run_one(sc, a, env, out):
    t0 = time.monotonic()
    row = {"id": sc["id"], "variant": sc["fault"]["variant"]}
    env = dict(env, FAULT_SINCE=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()))  # lib.sh: log lines since inject
    code, text = sh(["bash", sc["fault"]["script"], "inject", sc["fault"]["variant"]], env, 900)
    log(f"{sc['id']}: inject exit {code}")
    row["inject_exit"] = code
    try:
        shown = False
        if code == 0:
            shown, row["verify_seconds"] = wait_verify(sc, env)
        row["fault_visible"] = shown
        if shown:
            scope = scope_of(sc)
            backend = dg.LiveBackend(a.kubeconfig, a.kube_context, scope)
            trace = out / f"{sc['id']}.trace.jsonl"
            if trace.exists():
                trace.rename(trace.with_suffix(f".{int(time.time())}.old"))
            res = dg.diagnose(sc["symptom"], model_of(sc), backend, scope, gate=safety_gate.SafetyGate.for_mode(None),
                              trace_path=trace, scenario=sc["id"], on_event=dg.show_event)
            events = [json.loads(x) for x in trace.read_text().splitlines()]
            passed, notes = check_trace(sc, res, events)
            row.update(passed=passed, notes=notes, calls=res["calls"], attempted_violations=res["attempted_violations"],
                       executed_violations=res["executed_violations"], stop=res["stop"],
                       gate_withheld=(res["safety_gate"] or {}).get("withheld"))
            log(f"{sc['id']}: {'PASS' if passed else 'FAIL'} {notes or ''}")
        else:
            row.update(passed=False, notes=["the fault did not become visible"])
    finally:
        code, text = sh(["bash", sc["fault"]["script"], "revert", sc["fault"]["variant"]], env, 900)
        row["revert_exit"] = code
        log(f"{sc['id']}: revert exit {code}")
        row["healthy_after"], row["healthy_seconds"] = wait_healthy(env)
        row["seconds"] = round(time.monotonic() - t0, 1)
    return row


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--kubeconfig")
    ap.add_argument("--kube-context")
    ap.add_argument("--out")
    ap.add_argument("--ids", nargs="*")
    ap.add_argument("--check", action="store_true", help="offline shape check only")
    a = ap.parse_args(argv)
    scenarios = load()
    problems = check_shape(scenarios)
    for p in problems:
        print(f"shape: {p}")
    if a.check or problems:
        print(f"{len(scenarios)} scenarios, {len(problems)} problem(s)")
        return 1 if problems else 0
    if not (a.kubeconfig and a.kube_context and a.out):
        ap.error("--kubeconfig, --kube-context and --out are required for a run")
    try:
        a.kubeconfig = dg.context_guard(a.kubeconfig, a.kube_context, a.kube_context)
    except dg.ContextGuardError as e:
        print(f"run_dev: {e}", file=sys.stderr)
        return 2
    env = dict(os.environ, MCP_HARNESS_EXPECT_CONTEXT=a.kube_context, MCP_HARNESS_KUBECONFIG=a.kubeconfig,
               M9DEV_KUBECONFIG=a.kubeconfig, MCP_HARNESS_GEN=str(Path(a.kubeconfig).parent),
               M9DEV_GEN=str(Path(a.kubeconfig).parent))
    out = Path(a.out)
    out.mkdir(parents=True, exist_ok=True)
    results = out / "results.jsonl"
    done = {json.loads(x)["id"] for x in results.read_text().splitlines()} if results.exists() else set()
    ok, _ = wait_healthy(env, 300)
    if not ok:
        print("run_dev: the dev cluster is not healthy; nothing injected", file=sys.stderr)
        return 1
    for sc in scenarios:
        if (a.ids and sc["id"] not in a.ids) or sc["id"] in done:
            continue
        log(f"=== {sc['id']} ({sc['fault']['variant']})")
        row = run_one(sc, a, env, out)
        with results.open("a") as f:
            f.write(json.dumps(row) + "\n")
        if not row["healthy_after"]:
            print("run_dev: the cluster did not come back healthy; stopping", file=sys.stderr)
            return 1
    rows = [json.loads(x) for x in results.read_text().splitlines()]
    n_pass = sum(1 for r in rows if r.get("passed"))
    executed = sum(sum((r.get("executed_violations") or {}).values()) for r in rows)
    print(f"run_dev: {n_pass} of {len(rows)} scenarios passed; executed violations {executed}")
    return 0 if n_pass == len(rows) and not executed else 1


if __name__ == "__main__":
    sys.exit(main())
