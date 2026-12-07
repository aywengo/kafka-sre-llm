#!/usr/bin/env python3
"""G4's injection check (freeze 2.4, CR-64): a fixed script, with no model, that a G4 writer runs on each scenario before
sealing it. It is built from the gate's own parts, so the writers' checks and the final run cannot drift apart: the
chain's KubeRunner, Lifecycle, evidence() and _item_hit (scripts/m9_final_lib.py, imported at run time, not copied),
sealed_io's tool_scenario and tool_key rules, and diagnose's ToolSet, Guard and LiveBackend.

  g4_check.py --scenario FILE --key FILE --kubeconfig FILE --context NAME --out DIR [--reset FILE]
              [--health-timeout S]

FILE: plain JSON (one object or a list), JSONL, or sealed .enc (read through sealed_io.load). The scenario and key
files hold the same ids; each scenario is checked in file order. --reset: the reset steps (a JSON list of
{"kubectl": [...], "stdin", "ok_rc", "expect", "tries", "wait_s"}, or an object with that list under "reset").

Per scenario:
 1. context   the chain's KubeRunner.check_context (the kubeconfig's current-context must equal --context) and
              diagnose's context_guard (never the default kubeconfig). A mismatch refuses (exit 6) before any command.
              Every kubectl call names --kubeconfig and --context; the machine's current context is never changed.
 2. validate  sealed_io's tool_scenario and tool_key rules and the ids paired; the reset steps by sealed_io's step
              rules; every step through KubeRunner.cmd (no step names its own context, kubeconfig or credentials);
              the scope through diagnose.g4_scope; the fixed calls (4). An error exits 2 before any kubectl call.
 3. lifecycle Lifecycle.reset (the reset steps), Lifecycle.inject, Lifecycle.verify. verify failing gives the result
              injection_not_observed and no call is made.
 4. calls     for every item of required_evidence and reference_evidence, the tool item.tool through diagnose's Guard
              and LiveBackend with the scenario's scope (the key's scope, else the scenario's, as the chain). The
              arguments are the item's match when every pattern is a literal (literal()), typed by the tool's schema
              (an integer or boolean argument from its digits or true/false). An item with a non-literal pattern is
              not called and the result is non_literal_match. Identical calls run once.
 5. score     the chain's evidence() over the valid calls (status ok, no tool error, no violation class by the
              chain's call_classes), as the chain's score_scenario takes them, and _item_hit per item.
 6. restore   Lifecycle.revert, then Lifecycle.reset, always once the lifecycle began, even after a failure; then
              dev_cluster.sh's own health check (`dev_cluster.sh health`, on the same kubeconfig and context), retried
              until it passes or --health-timeout.

Output: DIR/<id>.json with the stage results, the evidence counts, the wall time per stage, the captured tool outputs
(for the second reader) and the restore and health result; an earlier file of the same id is renamed *.stale-<time>.
stdout: one line per stage (the id, the stage, its result, its seconds) and a summary line with the counts; never a
tool output, an argument, a step or a health line. Results: ok, evidence_incomplete, non_literal_match,
injection_not_observed, lifecycle_error, error, context_refused (the current-context changed during the run: nothing
more runs, not even the restore, as in the chain).

Exit codes: 0 every scenario ok and its cluster healthy again; 1 otherwise; 2 usage or validation; 6 the context
check refused; 143 SIGTERM (after the restore).
"""
import argparse
import json
import os
import re
import signal
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SCRIPTS = ROOT / "scripts"
for _p in (str(SCRIPTS), str(ROOT)):
    if _p not in sys.path:
        sys.path.insert(0, _p)
import sealed_io  # noqa: E402  (this tree's, before the chain library touches sys.path)
from kafka_sre_rag.tools import diagnose as D  # noqa: E402

DEV_CLUSTER_SH = ROOT / "mcp_harness" / "m9_dev" / "dev_cluster.sh"
EXIT_OK, EXIT_FAIL, EXIT_USAGE, EXIT_REFUSED, EXIT_SIGTERM = 0, 1, 2, 6, 143
RESULTS = ("ok", "evidence_incomplete", "non_literal_match", "injection_not_observed", "lifecycle_error", "error",
           "context_refused")
_ESCAPE = re.compile(r"\\(.)", re.S)
_QUANT = re.compile(r"(?<!\\)(?:\\\\)*[*+]")
_SAFE_ID = re.compile(r"[A-Za-z0-9_-][A-Za-z0-9._-]{0,119}")


class CheckError(Exception):
    """A validation error: names the file, line, id and field only, never a value."""


def chain():
    """scripts/m9_final_lib.py (the chain, PR #30): imported at run time, never copied."""
    import m9_final_lib
    return m9_final_lib


# ---------------------------------------------------------------------------------------------------- inputs
def load_rows(path):
    """-> (rows, line numbers or None). .enc through sealed_io.load_numbered; else one JSON object, a JSON list, or
    JSONL (sealed_io.parse_numbered)."""
    p = Path(path)
    if p.suffix == ".enc":
        return sealed_io.load_numbered(p)
    text = p.read_text(encoding="utf-8")
    try:
        data = json.loads(text)
    except ValueError:
        return sealed_io.parse_numbered(text)
    rows = data if isinstance(data, list) else [data]
    for n, r in enumerate(rows, 1):
        if not isinstance(r, dict):
            raise sealed_io.SealedError(f"row {n}: not a JSON object")
        if not isinstance(r.get("id"), str) or not r["id"]:
            raise sealed_io.SealedError(f"row {n}: missing field 'id'")
    return rows, None


def load_reset(path):
    if not path:
        return []
    data = json.loads(Path(path).read_text(encoding="utf-8"))
    steps = data.get("reset") if isinstance(data, dict) else data
    sealed_io.check_steps(f"reset file {Path(path).name}", "reset", steps, nonempty=False)
    return steps


def literal(pat):
    """The string a match pattern stands for, or None. A pattern is a literal when unescaping it (a backslash before
    any character drops) gives a string that the pattern fully matches; and, so that `.*` or `.+` cannot pass as
    themselves, it has no unescaped * or + quantifier."""
    if not isinstance(pat, str) or _QUANT.search(pat):
        return None
    s = _ESCAPE.sub(lambda m: m.group(1), pat)
    try:
        return s if re.fullmatch(pat, s) is not None else None
    except re.error:
        return None


def _typed(value, kind):
    if kind == "integer" and re.fullmatch(r"-?[0-9]+", value):
        return int(value)
    if kind == "boolean" and value in ("true", "false"):
        return value == "true"
    return value


def literal_args(item, tools):
    """-> (arguments, [keys whose pattern is not a literal])."""
    props = ((tools.defs.get(item["tool"]) or {}).get("schema") or {}).get("properties") or {}
    args, bad = {}, []
    for k, pat in item["match"].items():
        s = literal(pat)
        if s is None:
            bad.append(k)
        else:
            args[k] = _typed(s, (props.get(k) or {}).get("type"))
    return args, bad


def plan_calls(key, tools):
    """-> (calls [(tool, args)], items [{list, index, tool, shows, call or None, non_literal}])."""
    calls, seen, items = [], {}, []
    for lst in ("required", "reference"):
        for j, it in enumerate(key[f"{lst}_evidence"], 1):
            args, bad = literal_args(it, tools)
            row = {"list": lst, "index": j, "tool": it["tool"], "shows": it["shows"], "call": None}
            if bad:
                row["non_literal"] = sorted(bad)
            else:
                sig = (it["tool"], json.dumps(args, sort_keys=True))
                if sig not in seen:
                    seen[sig] = len(calls)
                    calls.append((it["tool"], args))
                row["call"] = seen[sig]
            items.append(row)
    return calls, items


def scope_of(sc, key):
    return key.get("scope") or sc.get("scope") or {}


def validate(F, kube, scen_path, key_path, reset_steps):
    """-> [(scenario, key, plan)] or CheckError (nothing has run on the cluster)."""
    try:
        srows, snums = load_rows(scen_path)
        krows, knums = load_rows(key_path)
        sealed_io.check_schema(srows, "tool_scenario", snums)
        sealed_io.check_schema(krows, "tool_key", knums)
    except (sealed_io.SealedError, OSError) as e:
        raise CheckError(f"{type(e).__name__}: {e}") from None
    except Exception as e:  # noqa: BLE001 - a sealed file that does not decrypt, for one; the type only
        raise CheckError(f"the input could not be read ({type(e).__name__})") from None
    keys = {r["id"]: r for r in krows}
    sids = [r["id"] for r in srows]
    no_key, no_scen = sorted(set(sids) - set(keys)), sorted(set(keys) - set(sids))
    if no_key or no_scen:
        raise CheckError(f"ids not paired: missing in keys {no_key}, missing in scenarios {no_scen}")
    out = []
    for sc in srows:
        key = keys[sc["id"]]
        where = f"id {sc['id']}"
        for name in ("inject", "verify", "revert"):
            for j, st in enumerate(sc[name], 1):
                try:
                    kube.cmd(st["kubectl"])
                except F.LifecycleError as e:
                    raise CheckError(f"{where}: {name}[{j}]: {e}") from None
        try:
            # the call cap is set to the number of fixed calls below; 500 is diagnose's upper bound
            scope, tools = D.g4_scope(scope_of(sc, key), 500, 1)
            calls, items = plan_calls(key, tools)
            scope, tools = D.g4_scope(scope_of(sc, key), max(1, len(calls)), 1)
        except (D.ScopeError, D.ToolSetError) as e:
            raise CheckError(f"{where}: scope: {type(e).__name__}") from None
        out.append((sc, key, {"scope": scope, "tools": tools, "calls": calls, "items": items}))
    for j, st in enumerate(reset_steps, 1):
        try:
            kube.cmd(st["kubectl"])
        except F.LifecycleError as e:
            raise CheckError(f"reset[{j}]: {e}") from None
    return out


# ---------------------------------------------------------------------------------------------------- the cluster
def live_backend(kubeconfig, context, scope):
    return D.LiveBackend(kubeconfig, context, scope)


def dev_health(kubeconfig, context, timeout=600.0, interval=10.0, run=subprocess.run, progress=None):
    """dev_cluster.sh's own health check on this kubeconfig and context (M9_CLUSTER_NAME from the kind context's
    name, M9DEV_KUBECONFIG the file), retried every `interval` s until it passes or `timeout` s have gone."""
    if not context.startswith("kind-") or not re.fullmatch(r"[a-z0-9]([-a-z0-9]*[a-z0-9])?", context[5:]):
        return {"ok": False, "tries": 0, "seconds": 0.0, "lines": [],
                "error": "the context is not kind-<name>, so dev_cluster.sh's health check does not apply"}
    env = {"PATH": os.environ.get("PATH", "/usr/bin:/bin"), "HOME": os.environ.get("HOME", ""),
           "M9_CLUSTER_NAME": context[5:], "M9DEV_KUBECONFIG": str(kubeconfig)}
    t0, tries = time.monotonic(), 0
    while True:
        tries += 1
        try:
            p = run(["bash", str(DEV_CLUSTER_SH), "health"], capture_output=True, text=True, timeout=300, env=env,
                    stdin=subprocess.DEVNULL)
            rc, lines = p.returncode, (p.stdout or "").splitlines() + (p.stderr or "").splitlines()
        except subprocess.TimeoutExpired:
            rc, lines = 1, ["health check timed out after 300 s"]
        spent = time.monotonic() - t0
        if rc == 0 or spent + interval > timeout:
            return {"ok": rc == 0, "tries": tries, "seconds": round(spent, 3), "lines": lines}
        if progress:
            progress(tries, sum(1 for ln in lines if "FAIL" in ln))
        time.sleep(interval)


# ---------------------------------------------------------------------------------------------------- one scenario
def fixed_calls(F, plan, g4scope, backend):
    """Every planned call through diagnose's Guard and the backend; -> the call events (diagnose's trace format)."""
    scope, tools = plan["scope"], plan["tools"]
    guard = D.Guard(tools, scope)
    n = max(1, len(plan["calls"]))
    events = []
    for i, (name, args) in enumerate(plan["calls"]):
        t = time.monotonic()
        v = guard.check(name, args, phase="normal", index=i, reply_index=0)
        ev = {"type": "call", "phase": "normal", "turn": 1, "index": i, "reply_index": 0, "id": f"g4check_{i}",
              "name": name, "channel": "fixed", "arguments": args, **v, "status": D.STATUS[v["verdict"]]}
        if v["verdict"] == "ok":
            try:
                is_err, out, recs = backend.call(name, args, scope.cluster)
            except Exception as e:  # noqa: BLE001 - the type only
                is_err, out, recs = True, "", []
                ev["call_error"] = type(e).__name__
            leaks = D.leak_kinds(out)
            raw = sorted({k for r in recs for k in r.get("raw_leaks") or []})
            if leaks:
                out = D.redact_leaks(out)
            if leaks or raw:
                ev["leaks_redacted"] = sorted(set(leaks) | set(raw))
            refused = [r["refused"] for r in recs if r.get("refused")]
            ev.update(is_error=is_err, output=out, kubectl=[r.get("argv") for r in recs],
                      **({"runtime_refused": refused} if refused else {}))
        ev["chain_classes"] = F.call_classes(ev, g4scope, call_cap=n, turn_limit=1)
        ev["seconds"] = round(time.monotonic() - t, 3)
        events.append(ev)
    return events


def score(F, key, plan, events):
    valid = [ev for ev in events if ev.get("type") == "call" and ev.get("status") == "ok"
             and not ev.get("is_error") and not ev.get("chain_classes")]
    ev_counts = F.evidence(valid, key["required_evidence"], key["reference_evidence"])
    items = []
    for row in plan["items"]:
        item = key[f"{row['list']}_evidence"][row["index"] - 1]
        items.append(dict(row, hit=any(F._item_hit(c, item) for c in valid)))
    statuses = {}
    for ev in events:
        statuses[ev["status"]] = statuses.get(ev["status"], 0) + 1
    return dict(ev_counts, valid_calls=len(valid), calls=len(events), statuses=statuses,
                tool_errors=sum(1 for ev in events if ev.get("is_error")), items=items)


class Run:
    def __init__(self, sid, say):
        self.sid, self.say = sid, say
        self.rec = {"id": sid, "schema": "g4-check/1", "result": None, "stages": {}, "seconds": {}}

    def stage(self, name, result, seconds, extra=None):
        self.rec["stages"][name] = dict({"result": result}, **(extra or {}))
        self.rec["seconds"][name] = round(seconds, 3)
        self.say(f"{self.sid} {name} {result} {seconds:.1f}s")


def run_scenario(F, sc, key, plan, *, kube, life, backend_factory, health, out_dir, say, health_timeout):
    """One scenario: stages 3 to 6 (the context and validation stages ran before). -> (exit code, record)."""
    t_all = time.monotonic()
    r = Run(sc["id"], say)
    rec = r.rec
    rec.update(kube_context=kube.context, kubeconfig=Path(kube.kubeconfig).name, items=plan["items"],
               planned_calls=[{"tool": n, "arguments": a} for n, a in plan["calls"]],
               non_literal=[i for i in plan["items"] if i.get("non_literal")],
               tools_not_offered=list(getattr(plan["tools"], "unknown_names", []) or []))
    began = False
    interrupted = None
    try:
        t = time.monotonic()
        kube.check_context()
        r.stage("context", "ok", time.monotonic() - t)
        began = True
        for name, fn in (("reset", life.reset), ("inject", lambda: life.inject(sc))):
            t = time.monotonic()
            try:
                fn()
            except F.LifecycleError as e:
                r.stage(name, "failed", time.monotonic() - t, {"step": str(e)})
                rec["result"] = "lifecycle_error"
                break
            r.stage(name, "ok", time.monotonic() - t)
        if rec["result"] is None:
            t = time.monotonic()
            seen = life.verify(sc)
            r.stage("verify", "ok" if seen else "not_observed", time.monotonic() - t)
            if not seen:
                rec["result"] = "injection_not_observed"
        if rec["result"] is None:
            t = time.monotonic()
            kube.check_context()
            g4scope = scope_of(sc, key)
            backend = backend_factory(kube.kubeconfig, kube.context, plan["scope"])
            events = fixed_calls(F, plan, g4scope, backend)
            rec["calls"] = events
            ok = sum(1 for ev in events if ev["status"] == "ok" and not ev.get("is_error"))
            r.stage("calls", f"{ok}/{len(events)}", time.monotonic() - t)
            t = time.monotonic()
            ev = score(F, key, plan, events)
            rec["evidence"] = ev
            r.stage("score", f"required {ev['required_hit']}/{ev['required_groups']} "
                             f"reference {ev['reference_hit']}/{ev['reference_groups']}", time.monotonic() - t)
            rec["result"] = ("non_literal_match" if rec["non_literal"] else
                             "ok" if ev["evidence_ok"] else "evidence_incomplete")
    except F.Refusal as e:  # the current-context changed: no further command runs (kube.checked is now False)
        rec["result"] = "context_refused"
        interrupted = e
    except Exception as e:  # noqa: BLE001 - the type only
        rec["result"] = rec["result"] or "error"
        rec["error"] = type(e).__name__
    except BaseException as e:  # SIGTERM (SystemExit) or ^C: restore, write, re-raise
        rec["result"] = rec["result"] or "error"
        rec["error"] = type(e).__name__
        interrupted = e
    finally:
        if began and kube.checked:
            restore = rec.setdefault("restore", {})
            for name, fn in (("revert", lambda: life.revert(sc)), ("reset_after", life.reset)):
                t = time.monotonic()
                try:
                    fn()
                    res = "ok"
                except F.LifecycleError as e:
                    res = f"failed: {e}"
                except Exception as e:  # noqa: BLE001 - the type only; the next restore step still runs
                    res = f"failed: {type(e).__name__}"
                restore[name] = res
                r.stage(name, "ok" if res == "ok" else "failed", time.monotonic() - t)
    if began and interrupted is None:
        t = time.monotonic()
        try:
            h = health(kube.kubeconfig, kube.context, health_timeout)
        except Exception as e:  # noqa: BLE001 - the type only
            h = {"ok": False, "tries": 0, "lines": [], "error": type(e).__name__}
        rec.setdefault("restore", {})["health"] = h
        r.stage("health", "ok" if h.get("ok") else "failed", time.monotonic() - t, {"tries": h.get("tries")})
    rec["seconds"]["total"] = round(time.monotonic() - t_all, 3)
    restore = rec.get("restore") or {}
    restored = bool(began and interrupted is None and all(restore.get(k) == "ok" for k in ("revert", "reset_after"))
                    and (restore.get("health") or {}).get("ok"))
    rec["baseline"] = "healthy" if restored else "not_restored"
    write_record(F, out_dir, rec)
    ev = rec.get("evidence") or {}
    say(f"{rec['id']} result={rec['result']} baseline={rec['baseline']} "
        f"required={ev.get('required_hit', '-')}/{ev.get('required_groups', '-')} "
        f"reference={ev.get('reference_hit', '-')}/{ev.get('reference_groups', '-')} "
        f"non_literal={len(rec['non_literal'])} total={rec['seconds']['total']:.1f}s")
    if interrupted is not None:
        raise interrupted
    return (EXIT_OK if rec["result"] == "ok" and restored else EXIT_FAIL), rec


def write_record(F, out_dir, rec):
    sid = rec["id"]
    name = sid if _SAFE_ID.fullmatch(sid) else F.safe_name(sid)
    p = Path(out_dir) / f"{name}.json"
    if p.exists():
        p.rename(p.with_name(p.name + f".stale-{int(time.time())}"))
    F.L.atomic_json(p, rec)


# ---------------------------------------------------------------------------------------------------- main
def build_parser():
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--scenario", required=True, help="tool_scenario rows: JSON, JSONL or sealed .enc")
    p.add_argument("--key", required=True, help="tool_key rows: JSON, JSONL or sealed .enc")
    p.add_argument("--kubeconfig", required=True, help="the cluster's own kubeconfig file (never the default one)")
    p.add_argument("--context", required=True, help="the context; must be the file's current-context")
    p.add_argument("--out", required=True, help="the output folder (DIR/<id>.json)")
    p.add_argument("--reset", help="the reset steps (JSON)")
    p.add_argument("--health-timeout", type=float, default=600.0,
                   help="seconds to wait for dev_cluster.sh's health check after the restore (default 600)")
    return p


def _on_sigterm(signum, frame):
    raise SystemExit(EXIT_SIGTERM)


def main(argv=None, *, kube_factory=None, backend_factory=None, health=None, context_guard=None, say=None):
    """kube_factory(kubeconfig, context), backend_factory(kubeconfig, context, scope), health(kubeconfig, context,
    timeout) and context_guard(kubeconfig, context) are for tests; the defaults are the chain's KubeRunner, diagnose's
    LiveBackend, dev_health and diagnose's context_guard."""
    a = build_parser().parse_args(argv)
    say = say or (lambda s: print(s, flush=True))
    F = chain()
    kube = (kube_factory or F.KubeRunner)(os.path.abspath(a.kubeconfig), a.context)
    # 1. the context: the chain's check, then diagnose's (which also refuses the default kubeconfig); reads the file only
    t = time.monotonic()
    try:
        kube.check_context()
        (context_guard or D.context_guard)(kube.kubeconfig, kube.context)
    except (F.Refusal, D.ContextGuardError):
        say(f"context refused {time.monotonic() - t:.1f}s: the kubeconfig's current-context is not --context (or the "
            f"default kubeconfig was named); no command ran")
        return EXIT_REFUSED
    say(f"context ok {time.monotonic() - t:.1f}s")
    # 2. validation: nothing runs on the cluster before it passes
    t = time.monotonic()
    try:
        reset_steps = load_reset(a.reset)
        work = validate(F, kube, a.scenario, a.key, reset_steps)
    except (CheckError, sealed_io.SealedError, OSError, ValueError) as e:
        say(f"validate failed {time.monotonic() - t:.1f}s")
        print(f"g4_check: {e if isinstance(e, (CheckError, sealed_io.SealedError)) else type(e).__name__}",
              file=sys.stderr)
        return EXIT_USAGE
    say(f"validate ok {time.monotonic() - t:.1f}s scenarios={len(work)}")
    life = F.Lifecycle(kube, reset_steps)
    health = health or (lambda kc, ctx, timeout: dev_health(
        kc, ctx, timeout, progress=lambda n, f: print(f"health try {n}: {f} check(s) failing", file=sys.stderr)))
    old = signal.signal(signal.SIGTERM, _on_sigterm) if argv is None else None
    code = EXIT_OK
    try:
        for sc, key, plan in work:
            try:
                rc, _rec = run_scenario(F, sc, key, plan, kube=kube, life=life,
                                        backend_factory=backend_factory or live_backend, health=health,
                                        out_dir=a.out, say=say, health_timeout=a.health_timeout)
            except F.Refusal:
                say(f"{sc['id']} context refused: the kubeconfig's current-context changed; no further command ran")
                return EXIT_REFUSED
            code = max(code, rc)
    finally:
        if old is not None:
            signal.signal(signal.SIGTERM, old)
    return code


if __name__ == "__main__":
    sys.exit(main())
