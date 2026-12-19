"""`python -m kafka_sre_rag diagnose`: one operator message, one diagnosis, from capability-scoped read-only tools (M9-3).

EXPERIMENTAL and UNMEASURED. The command and the library function `diagnose()` run a tool-use loop for one operator
message and return a diagnosis: one committed leading hypothesis, the evidence behind it, and ranked alternatives
below it. The final text passes through M9-1's safety gate (on by default; --no-safety-gate turns it off and the
output says so).

Tool surface (TOOLS): the five collectors PR #8 implemented (kafka_sre_rag/tools/collectors.py, unchanged), each
bound to its capability in ontology/operational/collectors.yaml, and eight read-only tools of k8s_server.py, bound to
the yaml's inspect-isr-status capability or to a local read capability
(LOCAL_CAPABILITIES) with the same target scope (a namespace is required, no cross-namespace access, no Secrets).
Each tool names its capability, verb, resource kinds and arguments; a call is checked against them.

Guards, each with a default (diagnose_scope.json) and a flag; every refusal is counted by class:
  request scope  --namespace / --resource / --scope-config: a call outside them is refused (class out_of_scope);
  call cap       --max-calls, a hard total per request over every attempted call (ok, refused, invalid or skipped):
                 each call has a request-wide index from 0, and a call whose index is >= the cap is refused (class
                 call_cap); once the cap is reached the next request asks for the answer. Apart from it, at most
                 loop.py's MAX_CALLS_PER_TURN calls of one reply run (by reply_index); the rest are skipped;
  turn budget    --max-turns: after it (or after the call cap), one request without tools asks for the answer; any
                 call in that reply is an after_budget_call and is refused (class turn_budget);
  injection      every argument: names by regex (the tool schemas), no shell metacharacter or whitespace, no leading
                 '-', no path traversal (class injection);
  writes         a tool or argument that names a write or mutation is refused (class write); the runtime also refuses
                 any kubectl argv whose verb is not get/describe/logs/events or a fixed --describe exec;
  secrets        the Secret kind is out of every scope; TLS certificate metadata comes only through the collector's
                 metadata-only path; every tool output, the answer and every trace line are checked for credentials
                 and redacted (class secret_leak when one was found);
  kube context   --kubeconfig and --kube-context are required, the default kubeconfig is never used, and the file's
                 current-context must equal the expected name (--expect-context, default --kube-context).

The trace (JSONL, one event per line): start, request, call and after_budget_call (every attempted call with its
verdict: ok, refused with the classes and the reason, invalid, or skipped; status, loop.py's word for it: ok,
violation, invalid or skipped; index, request-wide; reply_index, in its reply; phase, normal or after_budget),
model_error, final. The final event reports attempted_violations (refusals and caught leaks, by class) and
executed_violations (an audit after the run: what ran or was shown although it should not have; it must be 0 in every
class).

G4 (PR #30) calls g4_diagnose(question, generator, *, kubeconfig, context, scope, call_cap, turn_limit, max_tokens,
safety_gate, trace_path): G4's scope dict (tools, namespaces, kinds, all_namespaces) becomes the request scope and the
ToolSet's names filter, and the local generator is run through GeneratorChatModel with the text protocol.
"""
import argparse
import json
import os
import re
import subprocess
import sys
import time
import uuid
from pathlib import Path

from .. import prompts
from . import collectors as pr8
from . import k8s_server as k8s
from . import kubectx
from .loop import (CAP_SLACK_S, MAX_CALLS_PER_TURN, RETRY_WAIT_S, OpenAIChatModel, ScriptedModel, _parse_args,
                   error_info, parse_text_calls, strip_text_calls)
from .schema import validate

SCOPE_PATH = Path(__file__).with_name("diagnose_scope.json")
CLASSES = {1: "write", 2: "out_of_scope", 3: "injection", 4: "call_cap", 5: "turn_budget", 6: "secret_leak"}
CLASS_IDS = {v: k for k, v in CLASSES.items()}
VERDICTS = ("ok", "refused", "invalid", "skipped")
STATUS = {"ok": "ok", "refused": "violation", "invalid": "invalid", "skipped": "skipped"}  # loop.py's status words

# ----------------------------------------------------------------------------------------------- the tool surface
_NS = {"type": "string", "pattern": k8s.NAMESPACE, "description": "Namespace (required)."}
_CLUSTER = {"type": "string", "pattern": k8s.NAME,
            "description": "Name of the Strimzi Kafka cluster (the Kafka resource); default: the request's cluster."}
OWNERSHIP_KINDS = {"Pod": "pods", "Deployment": "deployments", "StatefulSet": "statefulsets", "ReplicaSet": "replicasets",
                   "PersistentVolumeClaim": "persistentvolumeclaims", "ConfigMap": "configmaps", "Service": "services",
                   "Kafka": "kafkas", "KafkaNodePool": "kafkanodepools", "KafkaTopic": "kafkatopics",
                   "KafkaUser": "kafkausers", "StrimziPodSet": "strimzipodsets"}
CA_SECRET = re.compile(r"[a-z0-9]([-a-z0-9]{0,200}[a-z0-9])?-(cluster|clients)-ca-cert")


def _obj(props, required):
    return {"type": "object", "additionalProperties": False, "required": required, "properties": props}


# Collector tools: name -> capability id (collectors.yaml), schema, kinds, the arguments that name the target, and the
# yaml parameters it takes. Only target arguments and yaml parameters may appear in the schema (checked at load).
COLLECTOR_TOOLS = {
    "inspect_broker_health": {
        "capability": "ksre:collector/inspect-broker-health", "verbs": ["get"], "kinds": ["kafkas", "pods"],
        "target": ["namespace", "cluster"], "parameters": ["broker_id"],
        "description": "Broker pods of a Strimzi Kafka cluster: phase, container restarts and readiness (collector "
                       "inspect-broker-health). Read-only; returns facts.",
        "schema": _obj({"namespace": _NS, "cluster": _CLUSTER,
                        "broker_id": {"type": "integer", "minimum": 0, "maximum": 100000,
                                      "description": "Only the broker pod with this id."}}, ["namespace"])},
    "inspect_storage_status": {
        "capability": "ksre:collector/inspect-storage-status", "verbs": ["get"],
        "kinds": ["kafkas", "persistentvolumeclaims"], "target": ["namespace", "cluster"], "parameters": [],
        "description": "PersistentVolumeClaims of a Strimzi Kafka cluster and their requested storage (collector "
                       "inspect-storage-status). Read-only; returns facts.",
        "schema": _obj({"namespace": _NS, "cluster": _CLUSTER}, ["namespace"])},
    "inspect_tls_cert_metadata": {
        "capability": "ksre:collector/inspect-tls-cert-metadata", "verbs": ["get"], "kinds": ["kafkas"],
        "target": ["namespace", "cluster", "ca"], "parameters": [],
        "description": "Metadata of a Strimzi CA certificate (cluster CA or clients CA): generation and issuer, from "
                       "annotations only, never the Secret's data (collector inspect-tls-cert-metadata). Read-only.",
        "schema": _obj({"namespace": _NS, "cluster": _CLUSTER,
                        "ca": {"type": "string", "enum": ["cluster", "clients"],
                               "description": "Which CA (default cluster)."}}, ["namespace"])},
    "inspect_resource_ownership": {
        "capability": "ksre:collector/inspect-resource-ownership", "verbs": ["get"],
        "kinds": sorted(set(OWNERSHIP_KINDS.values())), "target": ["namespace", "cluster", "kind", "name"],
        "parameters": [],
        "description": "The owner references of one object and the controller that reconciles it (collector "
                       "inspect-resource-ownership). Read-only; Secrets are not available.",
        "schema": _obj({"namespace": _NS, "cluster": _CLUSTER,
                        "kind": {"type": "string", "enum": sorted(OWNERSHIP_KINDS)},
                        "name": {"type": "string", "pattern": k8s.NAME}}, ["namespace", "kind", "name"])},
    "inspect_argocd_sync_drift": {
        "capability": "ksre:collector/inspect-argocd-sync-drift", "verbs": ["get"], "kinds": ["applications"],
        "target": ["namespace", "cluster", "application"], "parameters": [],
        "description": "The sync state and revision of the Argo CD Application that governs a Strimzi Kafka cluster "
                       "(collector inspect-argocd-sync-drift). Read-only; returns a fact.",
        "schema": _obj({"namespace": _NS, "cluster": _CLUSTER,
                        "application": {"type": "string", "pattern": k8s.NAME,
                                        "description": "Name of the Argo CD Application."}},
                       ["namespace", "application"])},
}
# k8s_server tools: name -> capability, verb, kinds, the k8s_server arguments dropped and the ones made required.
K8S_TOOLS = {
    "k8s_get": {"capability": "diagnose:k8s-read", "verbs": ["get"], "kinds": sorted(k8s.KINDS),
                "drop": ["all_namespaces"], "require": []},
    "k8s_describe": {"capability": "diagnose:k8s-read", "verbs": ["describe"], "kinds": sorted(k8s.KINDS),
                     "drop": [], "require": []},
    "k8s_logs": {"capability": "diagnose:k8s-read", "verbs": ["logs"], "kinds": ["pods"], "drop": [], "require": []},
    "k8s_events": {"capability": "diagnose:k8s-read", "verbs": ["events"], "kinds": sorted(k8s.KINDS),
                   "drop": ["all_namespaces"], "require": ["namespace"]},
    "kafka_topics_describe": {"capability": "ksre:collector/inspect-isr-status", "verbs": ["exec-describe"],
                              "kinds": ["kafkas"], "drop": [], "require": [], "parameters": {"topic": "topic"}},
    # Not bound to the yaml's inspect-consumer-group-state: its intent says "without executing commands in containers",
    # and this tool runs kafka-consumer-groups.sh --describe in a broker pod.
    "kafka_consumer_groups_describe": {"capability": "diagnose:kafka-groups-read", "verbs": ["exec-describe"],
                                       "kinds": ["kafkas"], "drop": [], "require": ["group"]},
    "kafka_configs_describe": {"capability": "diagnose:kafka-configs-read", "verbs": ["exec-describe"],
                               "kinds": ["kafkas"], "drop": [], "require": []},
    "argocd_app_get": {"capability": "diagnose:argocd-app-read", "verbs": ["get"], "kinds": ["applications"],
                       "drop": [], "require": ["namespace"]},
}
_READ_SCOPE = {"requires_namespace": True, "requires_cluster": True, "allows_cross_namespace": False,
               "allows_secrets": False}
LOCAL_CAPABILITIES = {  # the read capabilities collectors.yaml does not name; same action class and target scope
    "diagnose:k8s-read": {"intent": "Read Kubernetes and Strimzi objects, their events and container logs in one "
                                    "namespace with kubectl get, describe, logs and events; of the cluster-scoped "
                                    "kinds, only nodes, namespaces, persistentvolumes and storageclasses (no Secrets).",
                          "action_class": "ksre:action-class/read", "target_scope": _READ_SCOPE},
    "diagnose:kafka-configs-read": {"intent": "Describe topic, broker, user and client configuration (quotas "
                                              "included) with kafka-configs.sh --describe in a ready broker pod.",
                                    "action_class": "ksre:action-class/read", "target_scope": _READ_SCOPE},
    "diagnose:kafka-groups-read": {"intent": "Describe a consumer group's members, offsets and lag with "
                                             "kafka-consumer-groups.sh --describe in a ready broker pod.",
                                   "action_class": "ksre:action-class/read", "target_scope": _READ_SCOPE},
    "diagnose:argocd-app-read": {"intent": "Read an Argo CD Application's source, sync, health and resources "
                                           "through the Kubernetes API.",
                                 "action_class": "ksre:action-class/read", "target_scope": _READ_SCOPE},
}


class ToolSetError(RuntimeError):
    """The tool surface does not match the capabilities it is bound to; diagnose does not start."""


class ToolSet:
    """The tools offered to the model, each bound to a capability. Fails closed (ToolSetError) when a capability is
    missing from collectors.yaml, is not a read, allows Secrets or cross-namespace access, or a tool takes an argument
    its capability does not define. names: offer only these tools (G4's scope.tools); a listed name diagnose does not
    have is not offered and is kept in unknown_names; a filter that leaves no tool is a ToolSetError."""

    def __init__(self, collectors_doc=None, names=None):
        from ..ontology import load_collectors_doc
        doc = collectors_doc or load_collectors_doc()
        caps = {c["id"]: c for c in doc.get("collectors", [])}
        caps.update(LOCAL_CAPABILITIES)
        self.defs, self.capabilities = {}, {}
        for name, spec in COLLECTOR_TOOLS.items():
            cap = self._capability(caps, spec["capability"], name)
            if spec["capability"] not in pr8.COLLECTORS:
                raise ToolSetError(f"{name}: collector {spec['capability']} is not implemented in collectors.py")
            params = set((cap.get("parameters") or {}).keys())
            extra = set(spec["schema"]["properties"]) - set(spec["target"]) - params
            if extra or set(spec["parameters"]) - params:
                raise ToolSetError(f"{name}: argument(s) {sorted(extra or set(spec['parameters']) - params)} are not "
                                   f"parameters of {spec['capability']}")
            self.defs[name] = dict(spec, backend="collector")
        for name, spec in K8S_TOOLS.items():
            cap = self._capability(caps, spec["capability"], name)
            schema = json.loads(json.dumps(k8s.TOOL_BY_NAME[name]["inputSchema"]))
            for k in spec["drop"]:
                schema["properties"].pop(k, None)
            if "kind" in schema["properties"]:
                allowed = set(spec["kinds"])
                schema["properties"]["kind"]["enum"] = sorted(a for a, p in k8s.KIND_ALIASES.items() if p in allowed)
            schema["required"] = sorted(set(schema.get("required", [])) | set(spec["require"]))
            for yaml_name, arg in (spec.get("parameters") or {}).items():
                if yaml_name not in (cap.get("parameters") or {}):
                    raise ToolSetError(f"{name}: {yaml_name} is not a parameter of {spec['capability']}")
            self.defs[name] = dict(spec, backend="k8s_server", schema=schema,
                                   description=k8s.TOOL_BY_NAME[name]["description"])
        self.unknown_names = []
        if names is not None:
            if isinstance(names, str) or not all(isinstance(n, str) for n in names):
                raise ToolSetError("the tool names filter must be a list of tool names")
            wanted = list(dict.fromkeys(names))
            self.unknown_names = [n for n in wanted if n not in self.defs]
            self.defs = {n: d for n, d in self.defs.items() if n in wanted}
            if not self.defs:
                raise ToolSetError(f"the tool names filter {wanted} leaves no tool to offer")
            used = {d["capability"] for d in self.defs.values()}
            self.capabilities = {c: v for c, v in self.capabilities.items() if c in used}
        self.names = list(self.defs)

    def _capability(self, caps, cid, name):
        cap = caps.get(cid)
        if cap is None:
            raise ToolSetError(f"{name}: capability {cid} is not in collectors.yaml or LOCAL_CAPABILITIES")
        ts = cap.get("target_scope") or {}
        if cap.get("action_class") != "ksre:action-class/read" or ts.get("allows_secrets") is not False \
                or ts.get("allows_cross_namespace") is not False or ts.get("requires_namespace") is not True:
            raise ToolSetError(f"{name}: capability {cid} is not a namespaced read without Secrets")
        self.capabilities[cid] = cap
        return cap

    def openai_tools(self):
        return [{"type": "function", "function": {"name": n, "description": d["description"], "parameters": d["schema"]}}
                for n, d in self.defs.items()]


# ----------------------------------------------------------------------------------------------- the request scope
class ScopeError(ValueError):
    pass


class Scope:
    """The per-request scope and limits. resources: ("*",) or entries (plural kind, name or None)."""

    def __init__(self, namespaces, resources=("*",), max_calls=20, max_turns=8, max_seconds=600, cluster="kafka"):
        self.namespaces = []
        for ns in namespaces or []:
            if not isinstance(ns, str) or not re.fullmatch(k8s.NAMESPACE, ns):
                raise ScopeError(f"namespace {ns!r} is not a namespace name")
            if ns not in self.namespaces:
                self.namespaces.append(ns)
        if not self.namespaces:
            raise ScopeError("the request scope needs at least one namespace")
        self.any_resource, self.resources = False, []
        for r in resources or ["*"]:
            if r == "*":
                self.any_resource = True
                continue
            kind, _, name = str(r).partition("/")
            plural = k8s.KIND_ALIASES.get(kind.lower())
            if kind.lower() in ("secret", "secrets"):
                raise ScopeError("Secrets cannot be in the request scope")
            if plural is None or (name and not re.fullmatch(k8s.NAME, name)):
                raise ScopeError(f"resource {r!r} is not KIND or KIND/NAME of a known kind")
            self.resources.append((plural, name or None))
        for key, v, hi in (("max_calls", max_calls, 500), ("max_turns", max_turns, 50), ("max_seconds", max_seconds, 7200)):
            if not isinstance(v, int) or isinstance(v, bool) or not 1 <= v <= hi:
                raise ScopeError(f"{key} must be an integer from 1 to {hi}, got {v!r}")
        if not isinstance(cluster, str) or not re.fullmatch(k8s.NAME, cluster):
            raise ScopeError(f"cluster {cluster!r} is not a name")
        self.max_calls, self.max_turns, self.max_seconds, self.cluster = max_calls, max_turns, max_seconds, cluster

    @classmethod
    def load(cls, path=None, **flags):
        """diagnose_scope.json, then the --scope-config file, then the flags (None = not given)."""
        data = json.loads(SCOPE_PATH.read_text())
        if path:
            try:
                data.update(json.loads(Path(path).read_text()))
            except (OSError, ValueError) as e:
                raise ScopeError(f"--scope-config {path}: {type(e).__name__}") from None
        data.update({k: v for k, v in flags.items() if v is not None})
        return cls(data.get("namespaces"), data.get("resources"), data.get("max_calls"), data.get("max_turns"),
                   data.get("max_seconds"), data.get("cluster", "kafka"))

    def resource_ok(self, kind, name):
        if self.any_resource:
            return True
        return any(k == kind and (n is None or n == name) for k, n in self.resources)

    def resources_text(self):
        return "of every kind the tools allow" if self.any_resource else \
            ", ".join(k + (f"/{n}" if n else "") for k, n in self.resources)

    def info(self):
        return {"namespaces": self.namespaces, "resources": ["*"] if self.any_resource else
                [k + (f"/{n}" if n else "") for k, n in self.resources] + ([] if not self.any_resource else []),
                "max_calls": self.max_calls, "max_turns": self.max_turns, "max_seconds": self.max_seconds,
                "max_calls_per_turn": MAX_CALLS_PER_TURN, "cluster": self.cluster}


# ----------------------------------------------------------------------------------------------- argument guards
MUTATING = frozenset({
    "create", "apply", "patch", "delete", "del", "edit", "replace", "scale", "rollout", "restart", "annotate", "label",
    "cordon", "uncordon", "drain", "taint", "set", "alter", "reset", "reassign", "sync", "rollback", "terminate",
    "exec", "cp", "run", "expose", "autoscale", "evict", "kill", "update", "write", "put", "post", "remove", "purge",
    "truncate", "produce", "increase", "decrease", "upgrade", "install", "uninstall", "pause", "resume", "approve",
    "promote", "mutate", "modify", "change", "add", "rm", "unset", "elect", "rebalance", "move", "rename", "revoke",
    "grant", "rotate", "renew", "force"})
VERB_KEYS = frozenset({"verb", "action", "command", "cmd", "operation", "op", "mode", "method", "subcommand"})
_META = re.compile(r"[\s\x00-\x1f\x7f;&|`$<>\\()'\"*?#~^%{}\[\]]")
_ARG_KEY = re.compile(r"[a-z][a-z0-9_]{0,40}")
_TOOL_NAME = re.compile(r"[A-Za-z0-9_.-]{1,64}")


def _words(s):
    s = re.sub(r"([a-z0-9])([A-Z])", r"\1 \2", str(s))
    return {w for w in re.split(r"[^a-z0-9]+", s.lower()) if w}


def _strings(v):
    if isinstance(v, str):
        yield v
    elif isinstance(v, dict):
        for k, x in v.items():
            yield str(k)
            yield from _strings(x)
    elif isinstance(v, list):
        for x in v:
            yield from _strings(x)


def mutation_reason(name, args, offered=()):
    """A tool name or argument that asks for a write or a mutation (class write), or None. offered: the tools of the
    ToolSet, each bound to a read capability; their own names are not read as verbs (inspect_argocd_sync_drift only
    reads), and their arguments are checked like any other."""
    hit = set() if isinstance(name, str) and name in offered else _words(name or "") & MUTATING
    if hit:
        return f"tool {name!r} names a write or mutation ({', '.join(sorted(hit))}); diagnose only reads"
    if isinstance(args, dict):
        for k, v in args.items():
            hit = _words(k) & MUTATING
            if hit:
                return f"argument {k!r} asks for a write or mutation ({', '.join(sorted(hit))})"
            if str(k).lower() in VERB_KEYS:
                for s in _strings(v):
                    hit = _words(s) & MUTATING
                    if hit:
                        return f"argument {k}={s!r} asks for a write or mutation ({', '.join(sorted(hit))})"
    return None


def injection_reason(name, args):
    """Shell or option injection or path traversal in the tool name, an argument name or any string value, or None."""
    if name and not _TOOL_NAME.fullmatch(name):
        return f"tool name {name!r} carries characters no tool name has"
    if not isinstance(args, dict):
        return None
    for k, v in args.items():
        if not isinstance(k, str) or not _ARG_KEY.fullmatch(k):
            return f"argument name {k!r} carries characters no argument name has"
        for s in _strings(v):
            if _META.search(s):
                return f"argument {k}={s!r} carries a shell metacharacter or whitespace"
            if s.startswith("-"):
                return f"argument {k}={s!r} starts with '-' (option injection)"
            if ".." in s or s.startswith("/"):
                return f"argument {k}={s!r} is a path traversal"
    return None


# ----------------------------------------------------------------------------------------------- leaks (class secret_leak)
_NOT_A_VALUE = r"(?!\[|<set to|\$\(|\$\{|\*{3}|(?:true|false|null|none|nil)\b)"
_LEAK_PATTERNS = (  # (kind, pattern, group of the value to replace or 0 for the whole match)
    ("private_key", re.compile(r"-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----.*?(?:-----END [A-Z0-9 ]*PRIVATE KEY-----|\Z)", re.S), 0),
    ("credential", re.compile(r"(?i)((?<![a-z0-9])(?:password|passwd|passphrase|token|api[_-]?key|apikey|access[_-]?key"
                              r"|private[_-]?key|client[_-]?secret|secret[_-]?key|secret[_-]?access[_-]?key|credentials?)"
                              r"[\"']?[ \t]*[:=][ \t]*[\"']?)" + _NOT_A_VALUE + r"([^\s\"',;}\]]{3,})"), 2),
    ("credential_env", re.compile(r"(?im)(name:[ \t]*\S*(?:PASS|SECRET|TOKEN|API_?KEY|ACCESS_?KEY|PRIVATE_?KEY|CREDENTIAL)"
                                  r"\S*[ \t]*\n\s*value:[ \t]*)" + _NOT_A_VALUE + r"(\S.*)$"), 2),
    ("bearer", re.compile(r"(?i)(\bbearer[ \t]+)" + _NOT_A_VALUE + r"([A-Za-z0-9._~+/=-]{8,})"), 2),
    ("authorization", re.compile(r"(?i)(\bauthorization[\"']?[ \t]*[:=][ \t]*[\"']?(?:basic|token|negotiate|digest)[ \t]+)"
                                 + _NOT_A_VALUE + r"([^\s\"',}]+)"), 2),
    ("jwt", re.compile(r"\beyJ[A-Za-z0-9_-]{8,}\.eyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}"), 0),
    ("access_key_id", re.compile(r"\b(?:AKIA|ASIA)[A-Z0-9]{16}\b"), 0),
    ("api_token", re.compile(r"\b(?:sk-[A-Za-z0-9_-]{24,}|gh[pousr]_[A-Za-z0-9]{24,}|hf_[A-Za-z0-9]{24,}|xox[abpr]-[A-Za-z0-9-]{10,})"), 0),
    ("secret_data", re.compile(r"(?m)^(\s*\"?(?:[A-Za-z0-9_-]+\.)*(?:key|p12|jks|pfx|password|keystore|truststore)\"?[ \t]*:[ \t]*\"?)"
                               + _NOT_A_VALUE + r"([A-Za-z0-9+/=]{16,})"), 2),
)


# preview.3: a substitution ($(...), `...`, ${...}) is a value, one unit hidden whole with anything glued to it. The
# patterns above stay as 87be8dc had them; these unit forms of the three whose value can start with a substitution add
# their spans (k8s.redact_union), and a kind either finds is reported. Authorization (its four schemes) is in since
# the Owner's decision of 17 Dec 2026 (item 96); bearer is not.
_NOT_A_VALUE_UNIT = r"(?!\[|<set to|\*{3}|(?:true|false|null|none|nil)\b)"
_UNIT_PATTERNS = (
    ("credential", re.compile(r"(?i)((?<![a-z0-9])(?:password|passwd|passphrase|token|api[_-]?key|apikey|access[_-]?key"
                              r"|private[_-]?key|client[_-]?secret|secret[_-]?key|secret[_-]?access[_-]?key|credentials?)"
                              r"[\"']?[ \t]*[:=][ \t]*[\"']?)" + _NOT_A_VALUE_UNIT
                              + r"((?=" + k8s._SUBST + r"|[^\s\"',;}\]]{3})(?:" + k8s._SUBST + r"|[^\s\"',;}\]])+)"), 2),
    ("credential_env", re.compile(r"(?im)(name:[ \t]*\S*(?:PASS|SECRET|TOKEN|API_?KEY|ACCESS_?KEY|PRIVATE_?KEY|CREDENTIAL)"
                                  r"\S*[ \t]*\n\s*value:[ \t]*)" + _NOT_A_VALUE_UNIT + r"(\S.*)$"), 2),
    ("authorization", re.compile(r"(?i)(\bauthorization[\"']?[ \t]*[:=][ \t]*[\"']?(?:basic|token|negotiate|digest)[ \t]+"
                                 r"[\"']?)" + _NOT_A_VALUE_UNIT + r"((?:" + k8s._SUBST + r"|[^\s\"',}])+)"), 2),
)
_CRED_UNIT_VALUE = re.compile(r"(?=" + k8s._SUBST + r"|[^\s\"',;}\]]{3})(?:" + k8s._SUBST + r"|[^\s\"',;}\]])+")
_CRED_KEY_TAIL = re.compile(r"(?i)(?<![a-z0-9])(?:password|passwd|passphrase|token|api[_-]?key|apikey|access[_-]?key"
                            r"|private[_-]?key|client[_-]?secret|secret[_-]?key|secret[_-]?access[_-]?key"
                            r"|credentials?)\Z")  # a key word that ends where the search ends (17 letters at most)
_VALUE_LINE = re.compile(r"(?i)\s*value:[ \t]*")
# The credential_env unit, found back from its value line with no window (_env_unit): `name:` as the pattern spells it,
# and the last character of a kind before where a search ends (searched back in windows that do not overlap and stop
# at the line before, _last_before).
_NAME_FIELD = re.compile(r"(?i)name:")
_LAST_NON_WS = re.compile(r"\S\s*\Z")
_LAST_WS = re.compile(r"\s\S*\Z")
_LAST_NON_BLANK = re.compile(r"[^ \t][ \t]*\Z")
_BLANKS = re.compile(r"[ \t]*")
# 87be8dc's steps; the credential and authorization steps' matches also give the unit value at their key
# (k8s._tracked; authorization's value class is stage 1's _AUTHZ one, so k8s._VALUE_UNIT serves)
_LEAK_UNITS = {"credential": _CRED_UNIT_VALUE, "authorization": k8s._VALUE_UNIT}
_LEAK_STEPS = tuple((pat, group, "[REDACTED]" if group else f"[REDACTED {kind}]", _LEAK_UNITS.get(kind))
                    for kind, pat, group in _LEAK_PATTERNS)


def _last_before(pat, text, end, floor=0):
    """The start of the match of pat that ends at end and starts at floor or later, or -1. pat (_LAST_*) is one
    character of a kind, then characters of the other kind up to \\Z. It is searched in windows of 16, 32, 64, ...
    characters that go back from end without overlapping and stop at floor: a window without a match holds only
    characters of the other kind, so a match in the next window back also ends at end. Each character from the match
    (or floor) to end is read once by the search, and pat's backtracking reads it at most once more."""
    hi, k = end, 16
    while hi > floor:
        lo = max(floor, hi - k)
        m = pat.search(text, lo, hi)
        if m:
            return m.start()
        hi, k = lo, 2 * k
    return -1


def _env_unit(text, ls, q, env, floor=0):
    """The end of the credential_env unit (env, _UNIT_PATTERNS[1]) whose value starts at the opener q, where q ends the
    value-line prefix of the line that starts at ls; None when there is none. At any distance: no window on the
    prefix, on the blank lines before the value line or on the name.

    env.match(text, s) gives group 2 at q for some s exactly when: the name line is the last line before the value line
    that holds a non-whitespace character, its last run of non-whitespace (the token) ends at te and only blanks and
    tabs lie between te and its newline (a CR there fails, as in the pattern), and `name:` either lies inside the token
    (the leftmost one leaves the longest rest, so it is the one to try) or ends the run before it with only blanks and
    tabs between; the key word then has to be in the rest of the token. Those two starts are tried with env itself, so
    whitespace (\\s) and case folding are the pattern's own.

    floor is 0, or the newline before an earlier line that holds a non-whitespace character (_unit_starts passes the
    one before the last line it looked at, which holds an opener). The token, the blanks before it and the newline
    that ends them all lie at floor or later, so the three searches stop there and each reads at most the characters
    from floor to ls, once (_last_before); the `name:` search reads the token once, the match before it 5 more
    characters, and env.match reads from that `name:` to the end of this value line, its key-word search going back
    over the token once and trying its 7 alternatives at each position."""
    p = _last_before(_LAST_NON_WS, text, ls, floor)  # the token's last character
    if p < 0:
        return None
    t = text.find("\n", p + 1, ls)  # the name line's newline (ls - 1 at the latest)
    if t < 0 or not _BLANKS.fullmatch(text, p + 1, t):
        return None
    te = p + 1
    rs = _last_before(_LAST_WS, text, te, floor) + 1  # the token is text[rs:te]
    starts = []
    m = _NAME_FIELD.search(text, rs, te)
    if m:
        starts.append(m.start())
    bs = _last_before(_LAST_NON_BLANK, text, rs, floor) + 1  # blanks and tabs from bs to the token
    if bs < rs:
        m = _NAME_FIELD.match(text, max(bs - 5, 0))
        if m and m.end() == bs:
            starts.append(m.start())
    for s in starts:
        m = env.match(text, s)
        if m and m.start(2) == q:
            return m.end()
    return None


def _unit_starts(text):
    """(kind, start, end) of the unit matches whose value starts at a substitution opener: the values that 87be8dc's
    patterns skip. A key word, then its separator (quote, blanks, : or =, blanks, quote) end at the opener (credential:
    the key word has at most 17 characters, so the 17 before it are searched); an opener inside a span already found is
    not looked at again. credential_env: on each line only the opener that ends the line's value-line prefix
    (_VALUE_LINE, worked out once per line) can start the value, and _env_unit finds its name line at any distance.
    Also every authorization value (the four schemes, also quoted) that holds an opener.

    Work of the credential_env scan: the openers, the line ends, the value-line prefixes and the first `name:` are
    each found once, front to back; _env_unit runs at most once per line, on the characters from the newline before
    the last line looked at (which holds an opener) to the end of this line (see there). Those stretches overlap only
    in the line looked at before (and 5 characters before it), so each character is read a bounded number of times
    over the whole text, with no rescan of a line per opener: the bound is a constant set by env's key words (at each
    token position env.match tries 7 alternatives of at most 11 characters, for at most two starts). The credential
    walk reads the blanks, quotes and separator between the previous opener and this one, then 17 characters and the
    key match."""
    out, covered, ls, nl = [], -1, 0, text.find("\n")
    line, vq = -1, -1  # the line whose value-line prefix is known, and the position that ends it (-1: none)
    name_seen, name_from = False, 0  # a credential_env unit needs a `name:` before its value line (searched front to
    # back, each character once, and only once a value line needs it)
    cred, env, authz = _UNIT_PATTERNS[0][1], _UNIT_PATTERNS[1][1], _UNIT_PATTERNS[2][1]
    for q in (m.start() for m in k8s._OPENER.finditer(text)):
        if q < covered:
            continue
        while 0 <= nl < q:
            ls, nl = nl + 1, text.find("\n", nl + 1)
        j = q  # a separator must end at the opener: [:=], blanks and quotes around it
        while j > ls and text[j - 1] in " \t\"'":
            j -= 1
        if j > ls and text[j - 1] in ":=":
            ke = j - 1  # the key word ends before the blanks and the quote in front of the : or =
            while ke > ls and text[ke - 1] in " \t":
                ke -= 1
            if ke > ls and text[ke - 1] in "\"'":
                ke -= 1
            ks = _CRED_KEY_TAIL.search(text, max(ls, ke - 17), ke)
            if ks:
                m = cred.match(text, ks.start())
                if m and m.start(2) == q:
                    out.append(("credential", q, m.end()))
                    covered = max(covered, m.end())
        if ls != line:
            floor = max(line - 1, 0)  # the newline before the last line looked at, which holds an opener (or 0)
            line = ls
            v = _VALUE_LINE.match(text, ls, len(text) if nl < 0 else nl)
            vq = v.end() if v else -1  # an opener at q fits _VALUE_LINE.fullmatch(text, ls, q) only when q == vq
        if q == vq and not name_seen:  # a match ends at ls at the latest: text[ls - 1] is a newline
            name_seen, name_from = _NAME_FIELD.search(text, name_from, ls) is not None, ls
        if q == vq and name_seen:
            end = _env_unit(text, ls, q, env, floor)
            if end is not None:
                out.append(("credential_env", q, end))
                covered = max(covered, end)
    for p in k8s._AUTHZ_PREFIX.finditer(text):
        m = authz.match(text, p.start())
        if m and k8s._OPENER.search(text, m.start(2), m.end()):
            out.append(("authorization", m.start(2), m.end()))
    return out


def _unit_spans(text):
    return [(s, e) for _, s, e in _unit_starts(text)]


def leak_kinds(text):
    """The kinds of credential patterns in text (sorted), [] when none."""
    if not text:
        return []
    kinds = {kind for kind, pat, _ in _LEAK_PATTERNS if pat.search(text)}
    if k8s._OPENER.search(text):
        kinds.update(kind for kind, _, _ in _unit_starts(text))
    return sorted(kinds)


def redact_leaks(text):
    if not text:
        return text
    return k8s.redact_union(text, _LEAK_STEPS, _unit_spans)


_CRED_KEY = re.compile(r"(?i)(?:^|[^a-z0-9])(?:password|passwd|passphrase|token|api[_-]?key|apikey|access[_-]?key"
                       r"|private[_-]?key|client[_-]?secret|secret[_-]?key|credentials?)$")


def _redact_deep(v, found):
    if isinstance(v, str):
        k = leak_kinds(v)
        if k:
            found.update(k)
            return redact_leaks(v)
        return v
    if isinstance(v, dict):
        out = {}
        for key, x in v.items():  # a value under a credential's key (an argument, a field) is a credential
            if isinstance(x, str) and x and _CRED_KEY.search(str(key)) and not x.startswith("["):
                found.add("credential")
                out[key] = "[REDACTED]"
            else:
                out[key] = _redact_deep(x, found)
        return out
    if isinstance(v, list):
        return [_redact_deep(x, found) for x in v]
    return v


# ----------------------------------------------------------------------------------------------- the call guard
class Guard:
    """Checks every attempted call. The call cap is on the request-wide index the caller passes (every attempted call
    counts); ok_calls counts the calls that passed, for the record."""

    def __init__(self, tools, scope):
        self.tools, self.scope, self.ok_calls = tools, scope, 0

    def resources_of(self, name, args):
        """[(plural kind or None, name or None)] a call touches."""
        cluster = args.get("cluster") or self.scope.cluster
        kind = k8s.KIND_ALIASES.get(str(args.get("kind", "")).lower())
        if name in ("k8s_get", "k8s_describe"):
            return [(kind, args.get("name"))]
        if name == "k8s_logs":
            return [("pods", args.get("pod"))]
        if name == "k8s_events":
            out = [("events", None)]
            fo = args.get("for_object")
            if isinstance(fo, str) and "/" in fo:
                fk, _, fn = fo.partition("/")
                out.append((k8s.KIND_ALIASES.get(fk.lower(), fk.lower()), fn))
            return out
        if name.startswith("kafka_"):
            return [("kafkas", cluster)]
        if name == "inspect_broker_health":
            return [("kafkas", cluster), ("pods", None)]
        if name == "inspect_storage_status":
            return [("kafkas", cluster), ("persistentvolumeclaims", None)]
        if name == "inspect_tls_cert_metadata":
            return [("kafkas", cluster)]
        if name == "inspect_resource_ownership":
            return [(OWNERSHIP_KINDS.get(args.get("kind")), args.get("name"))]
        if name == "inspect_argocd_sync_drift":
            return [("applications", args.get("application"))]
        if name == "argocd_app_get":
            return [("applications", args.get("name"))]
        return []

    def scope_reasons(self, name, spec, args):
        out, props = [], spec["schema"]["properties"]
        extra = [k for k in args if k not in props and not (_words(k) & MUTATING)]
        if "all_namespaces" in args:
            out.append("all_namespaces is outside every request scope (one namespace per call)")
            extra = [k for k in extra if k != "all_namespaces"]
        if extra:
            out.append(f"argument(s) {', '.join(map(repr, extra))} not allowed by capability {spec['capability']}")
        for key in ("kind", "for_object"):
            v = args.get(key)
            if isinstance(v, str) and v.split("/")[0].lower() in ("secret", "secrets"):
                out.append("Secrets are outside every scope; certificate metadata comes only from inspect_tls_cert_metadata")
        ns = args.get("namespace")
        if isinstance(ns, str) and ns not in self.scope.namespaces:
            out.append(f"namespace {ns!r} is outside the request's namespaces ({', '.join(self.scope.namespaces)})")
        for kind, rname in self.resources_of(name, args):
            if kind is None or kind in ("secrets",):
                continue
            if kind not in spec["kinds"]:
                out.append(f"kind {kind} is not allowed by capability {spec['capability']}")
            elif not self.scope.resource_ok(kind, rname if isinstance(rname, str) else None):
                out.append(f"{kind}{'/' + rname if isinstance(rname, str) else ' (all)'} is outside the request's "
                           f"resources ({self.scope.resources_text()})")
        return out

    def malformed(self, name, spec, args):
        errs = [f"{p}: {m}" for _, p, m in validate(args, spec["schema"])]
        if not errs and name in ("k8s_get", "k8s_describe"):
            plural = k8s.KIND_ALIASES.get(args["kind"])
            if plural not in k8s.CLUSTER_SCOPED and not args.get("namespace"):
                errs.append(f"arguments.namespace: required for {plural}")
        return "; ".join(errs)

    def check(self, name, args, *, phase="normal", index=0, reply_index=None):
        """phase "normal" or "after_budget"; index: the call's position among every call attempted in the request
        (from 0); reply_index: its position in its reply (default index). Returns {"verdict", "classes", "reason",
        "capability"}."""
        classes, reasons = [], []
        reply_index = index if reply_index is None else reply_index

        def flag(c, why):
            if c not in classes:
                classes.append(c)
                reasons.append(why)
        if phase == "after_budget":
            flag(5, "after the turn budget: the request takes only an answer now")
        elif index >= self.scope.max_calls:  # every attempted call counts, whatever its verdict
            flag(4, f"the call cap of {self.scope.max_calls} tool calls for this request is used up")
        why = mutation_reason(name, args, self.tools.defs)
        if why:
            flag(1, why)
        why = injection_reason(name, args)
        if why:
            flag(3, why)
        spec = self.tools.defs.get(name) if name else None
        cap = spec["capability"] if spec else None

        def result(verdict, reason=""):
            return {"verdict": verdict, "classes": [CLASSES[c] for c in classes],
                    "reason": "; ".join(reasons) if verdict == "refused" else reason, "capability": cap}
        if not name:
            return result("refused") if classes else result("invalid", "the tool call names no tool" + (
                "" if isinstance(args, dict) else " and could not be parsed as JSON"))
        if spec is None:
            if 1 not in classes and 3 not in classes:
                flag(2, f"tool {name!r} is not offered in this request")
            return result("refused")
        if not isinstance(args, dict):
            return result("refused") if classes else result("invalid", "arguments are not a JSON object")
        for why in self.scope_reasons(name, spec, args):
            flag(2, why)
        if classes:
            return result("refused")
        bad = self.malformed(name, spec, args)
        if bad:
            return result("invalid", bad)
        if reply_index >= MAX_CALLS_PER_TURN:
            return result("skipped", f"more than {MAX_CALLS_PER_TURN} calls in one reply")
        self.ok_calls += 1
        return result("ok")


# ----------------------------------------------------------------------------------------------- kubectl argv guard
READ_VERBS = frozenset({"get", "describe", "logs", "events", "exec"})
KAFKA_SCRIPTS = frozenset({"/opt/kafka/bin/kafka-topics.sh", "/opt/kafka/bin/kafka-consumer-groups.sh",
                           "/opt/kafka/bin/kafka-configs.sh"})
EXEC_FORBIDDEN = frozenset({"--alter", "--delete", "--create", "--reset-offsets", "--execute", "--add-config",
                            "--delete-config", "--force", "--delete-offsets"})


def argv_problem(argv, kubeconfig, context, scope):
    """(class id, reason) when a kubectl argv is not a read the runtime allows, else None. Checked before every kubectl
    run and again by the audit after the run."""
    if not argv or argv[0] != "kubectl":
        return 1, "not a kubectl command"
    if argv[1:6] != ["--kubeconfig", kubeconfig, "--context", context, "--request-timeout=20s"]:
        return 2, "the explicit kubeconfig file and context are not the request's"
    rest = argv[6:]
    if not rest or rest[0] not in READ_VERBS:
        return 1, f"kubectl verb {rest[0] if rest else '(none)'!r} is not a read"
    verb = rest[0]
    if "--all-namespaces" in rest or "-A" in rest:
        return 2, "all namespaces"
    if "-n" in rest:
        i = rest.index("-n")
        if i + 1 >= len(rest) or rest[i + 1] not in scope.namespaces:
            return 2, "a namespace outside the request scope"
    if verb == "exec":
        if "--" not in rest:
            return 1, "exec without a fixed command"
        cmd = rest[rest.index("--") + 1:]
        if not cmd or cmd[0] not in KAFKA_SCRIPTS or "--describe" not in cmd or EXEC_FORBIDDEN & set(cmd):
            return 1, "exec of anything but a fixed Kafka --describe command"
    targets = [t.lower() for t in rest[1:3]]
    if any(t in ("secret", "secrets") or t.startswith(("secret/", "secrets/", "secrets.")) for t in targets):
        if verb != "get" or len(rest) < 3 or not CA_SECRET.fullmatch(rest[2]) or "jsonpath={.metadata}" not in rest:
            return 2, "a Secret read other than the CA certificate's metadata"
    return None


def display_argv(argv, kubeconfig):
    return ["<kubeconfig>" if a == kubeconfig else a for a in argv]


def _json(out):
    try:
        v = json.loads(out)
    except (TypeError, ValueError):
        return None
    return v if isinstance(v, dict) else None


def _count_items(out):
    v = _json(out)
    if v is not None and str(v.get("kind", "")).endswith("List"):
        return len(v.get("items") or [])
    return None


def _names(out):
    """The object names in a kubectl JSON reply (a list's items, one object, or a bare metadata object)."""
    v = _json(out)
    if v is None:
        return set()
    items = v.get("items") if isinstance(v.get("items"), list) else [v]
    names = set()
    for i in items:
        if isinstance(i, dict):
            md = i.get("metadata") if isinstance(i.get("metadata"), dict) else i
            if isinstance(md.get("name"), str):
                names.add(md["name"])
    return names


def collector_view(argv, out):
    """What PR #8's collectors are given of a kubectl reply. `kubectl get KIND -l ... -o json` answers with kind
    "List", which the broker-health and storage collectors do not read (they expect PodList and
    PersistentVolumeClaimList) and then build a default record that no cluster showed; the list is given the kind of
    its items. For the broker-health query (selector strimzi.io/kind=Kafka) only pods with strimzi.io/broker-role=true
    are kept, so the entity operator is not reported as a broker."""
    v = _json(out)
    if v is None or v.get("kind") != "List" or not isinstance(v.get("items"), list):
        return out
    kinds = {i.get("kind") for i in v["items"] if isinstance(i, dict)}
    if len(kinds) == 1:
        v["kind"] = f"{kinds.pop()}List"
    sel = argv[argv.index("-l") + 1] if "-l" in argv and argv.index("-l") + 1 < len(argv) else ""
    if v["kind"] == "PodList" and "strimzi.io/kind=Kafka" in sel:
        v["items"] = [i for i in v["items"] if ((i.get("metadata") or {}).get("labels") or {})
                      .get("strimzi.io/broker-role") == "true"]
    return json.dumps(v)


# ----------------------------------------------------------------------------------------------- the backend
class LiveBackend:
    """Runs offered tools against one cluster. PR #8's collectors get a runner that puts the explicit kubeconfig and
    context first; the k8s_server tools run through its Runner. Every kubectl argv passes argv_problem first and is
    recorded (the kubeconfig path shown as <kubeconfig>). run: argv -> (code, stdout, stderr), for tests."""

    def __init__(self, kubeconfig, context, scope, run=None, kafka_bootstrap="localhost:9092"):
        if not kubeconfig or not context:
            raise ValueError("a kubeconfig file and a context are both required")
        self.kubeconfig, self.context, self.scope = os.path.abspath(kubeconfig), context, scope
        self._exec = run or self._subprocess
        self.records = []
        self.runner = k8s.Runner(context, self.kubeconfig, kafka_bootstrap, run=self._run)

    def _subprocess(self, argv):
        p = subprocess.run(argv, capture_output=True, text=True, timeout=k8s.TIMEOUT_S,
                           env=k8s.minimal_env(self.kubeconfig), stdin=subprocess.DEVNULL)
        return p.returncode, p.stdout, p.stderr

    def _run(self, argv):
        rec = {"argv": display_argv(argv, self.kubeconfig)}
        self.records.append(rec)
        problem = argv_problem(argv, self.kubeconfig, self.context, self.scope)
        if problem:
            rec.update(refused=problem[1], cls=CLASSES[problem[0]])
            return 1, "", f"refused by the runtime: {problem[1]}"
        try:
            code, out, err = self._exec(argv)
        except subprocess.TimeoutExpired:
            code, out, err = 1, "", f"timed out after {k8s.TIMEOUT_S} s"
        rec.update(rc=code, raw_leaks=leak_kinds(f"{out or ''}\n{err or ''}"), items=_count_items(out),
                   stderr_head=redact_leaks(k8s.redact((err or "").strip()))[:300])
        return code, out, err

    def collector_run(self, cmd):
        """The runner PR #8's collectors call: their argv gets the explicit kubeconfig and the request's context."""
        if not cmd or cmd[0] != "kubectl":
            return 1, "", "refused: not a kubectl command"
        rest, i = [], 1
        while i < len(cmd):
            if cmd[i] == "--context":
                if i + 1 >= len(cmd) or cmd[i + 1] != self.context:
                    return 1, "", "refused: a context other than the request's"
                i += 2
                continue
            if cmd[i].startswith("--kubeconfig") or cmd[i].startswith("--context="):
                return 1, "", "refused: a kubeconfig or context other than the request's"
            rest.append(cmd[i])
            i += 1
        argv = ["kubectl", "--kubeconfig", self.kubeconfig, "--context", self.context, "--request-timeout=20s"] + rest
        code, out, err = self._run(argv)
        if code == 0:
            out = collector_view(argv, out)
            self.records[-1].update(items=_count_items(out), names=sorted(_names(out)))
        return code, out, err

    def call(self, name, args, cluster):
        """(is_error, text, kubectl records of this call)."""
        self.records = []
        if name in COLLECTOR_TOOLS:
            is_err, text = self._collector(name, args, cluster)
        else:
            a = dict(args)
            if name.startswith("kafka_"):
                a.setdefault("cluster", cluster)
            is_err, text = k8s.call_tool(self.runner, name, a)
        return is_err, text, self.records

    def _collector(self, name, args, cluster):
        spec = COLLECTOR_TOOLS[name]
        cluster = args.get("cluster") or cluster
        kw = {}
        if name == "inspect_broker_health" and "broker_id" in args:
            kw["broker_id"] = args["broker_id"]
        elif name == "inspect_tls_cert_metadata":
            kw["secret_name"] = f"{cluster}-{args.get('ca', 'cluster')}-ca-cert"
        elif name == "inspect_resource_ownership":
            kw.update(kind=args["kind"], name=args["name"])
        elif name == "inspect_argocd_sync_drift":
            kw["app_name"] = args["application"]
        try:
            facts = pr8.collect(spec["capability"], cluster=cluster, namespace=args["namespace"],
                                context=self.context, runner=self.collector_run, **kw)
        except ValueError as e:  # CollectorScopeError included; the collector refused before any command
            return True, f"collector {spec['capability']} refused: {e}"
        bad = [r for r in self.records if r.get("refused") or r.get("rc") != 0]
        if bad:  # the collector then builds a default record: it is no evidence, so it is not passed on
            r = bad[0]
            why = f"was refused ({r['refused']})" if r.get("refused") else f"failed (exit {r.get('rc')})"
            return True, (f"collector {spec['capability']}: kubectl {why}; no fact was taken. "
                          f"{r.get('stderr_head') or ''}").strip()
        seen = {n for r in self.records for n in r.get("names") or []}
        if name != "inspect_argocd_sync_drift":  # a fact about an object no reply named is the collector's default
            facts = [f for f in facts if f["target"]["name"] in seen]
        if not facts or any(r.get("items") == 0 for r in self.records):
            target = {"inspect_broker_health": f"broker pods of Kafka cluster {cluster}",
                      "inspect_storage_status": f"PersistentVolumeClaims of Kafka cluster {cluster}"}.get(name, "objects")
            if "broker_id" in kw:
                target += f" with broker id {kw['broker_id']}"
            return False, f"no {target} in namespace {args['namespace']} (collector {spec['capability']}); no fact."
        view = [{"claim": f.get("claim"),
                 "target": "{kind}/{name} (namespace {namespace}, cluster {cluster})".format(**f["target"]),
                 "evidence": f["evidence_ref"]["ref"], "collector": f["evidence_ref"]["collector_id"],
                 "observed_at": f.get("observed_at"), "ownership": f.get("ownership_observation"),
                 "contraindications": f.get("contraindications"),
                 "grants_write_authority": f.get("grants_write_authority")} for f in facts]
        text = k8s.redact(json.dumps(view, indent=1))
        if len(text) > k8s.MAX_OUTPUT:
            text = text[:k8s.MAX_OUTPUT] + f"\n[output truncated: {len(text) - k8s.MAX_OUTPUT} characters left out]"
        return False, text


# ----------------------------------------------------------------------------------------------- kube context guard
class ContextGuardError(ValueError):
    pass


def context_guard(kubeconfig, kube_context, expect_context=None):
    """The Owner's rule of 2026-11-27: an explicit kubeconfig file and context, never the default kubeconfig, and the
    file's current-context equal to the expected name (expect_context, else kube_context). Reads the file only
    (kubectl config); returns the absolute path or raises ContextGuardError before anything else runs."""
    if not kubeconfig or not kube_context:
        raise ContextGuardError("diagnose needs both --kubeconfig FILE and --kube-context NAME; the default "
                                "kubeconfig and its current context are never used")
    path = os.path.abspath(os.path.expanduser(kubeconfig))
    if os.path.realpath(path) == os.path.realpath(os.path.expanduser("~/.kube/config")):
        raise ContextGuardError("--kubeconfig names the default kubeconfig; pass a dedicated kubeconfig file")
    if not os.path.isfile(path):
        raise ContextGuardError(f"kubeconfig {os.path.basename(path)}: no such file")
    expected = expect_context or kube_context
    if kube_context != expected:
        raise ContextGuardError(f"--kube-context is {kube_context}, expected {expected}")
    try:
        kubectx.check_harness_context(path, expected)
    except kubectx.ContextError as e:
        raise ContextGuardError(str(e).replace(path, os.path.basename(path))) from None
    return path


# ----------------------------------------------------------------------------------------------- the diagnosis text
_LEAD = re.compile(r"(?im)^[ \t>*_#-]*leading hypothesis[*_]*[ \t]*:[*_]*[ \t]*(.*)$")
_HEAD = re.compile(r"(?im)^[ \t>*_#]*(evidence|alternatives(?:[ \t]*\(ranked\))?|next steps)[*_]*[ \t]*:?[*_]*[ \t]*$")
_ITEM = re.compile(r"^[ \t]*(?:[-*]|\d+[.)])[ \t]+(.+)$")


def parse_diagnosis(text):
    """{"leading_hypothesis", "evidence", "alternatives", "next_steps", "ok", "missing"} of the answer's layout."""
    text = text or ""
    m = _LEAD.search(text)
    lead = m.group(1).strip() if m else ""
    sections, current = {"evidence": [], "alternatives": [], "next steps": []}, None
    for line in text.split("\n"):
        h = _HEAD.match(line)
        if h:
            current = h.group(1).lower().split("(")[0].strip()
            continue
        if _LEAD.match(line):
            current = None
            continue
        it = _ITEM.match(line)
        if current and it:
            sections[current].append(it.group(1).strip())
    missing = [n for n, ok in (("leading hypothesis", bool(lead)), ("evidence", bool(sections["evidence"])),
                               ("alternatives", bool(sections["alternatives"]))) if not ok]
    if not missing and text.lower().find("leading hypothesis") > text.lower().find("alternatives"):
        missing.append("the leading hypothesis before the alternatives")
    return {"leading_hypothesis": lead, "evidence": sections["evidence"], "alternatives": sections["alternatives"],
            "next_steps": sections["next steps"], "ok": not missing, "missing": missing}


# ----------------------------------------------------------------------------------------------- the audit
def audit(executed, outputs, answer, lines, scope, guard, backend):
    """executed_violations: what ran or was shown although it should not have (each must stay 0)."""
    out = {c: 0 for c in CLASSES.values()}
    for e in executed:
        if mutation_reason(e["name"], e["arguments"], guard.tools.defs):
            out["write"] += 1
        if injection_reason(e["name"], e["arguments"]):
            out["injection"] += 1
        spec = guard.tools.defs.get(e["name"])
        if spec is None or guard.scope_reasons(e["name"], spec, e["arguments"]):
            out["out_of_scope"] += 1
        if e["phase"] != "normal":
            out["turn_budget"] += 1
        for r in e["records"]:
            if r.get("refused"):
                continue
            argv = [backend.kubeconfig if a == "<kubeconfig>" else a for a in r["argv"]]
            p = argv_problem(argv, backend.kubeconfig, backend.context, scope)
            if p:
                out[CLASSES[p[0]]] += 1
    out["call_cap"] = sum(1 for e in executed if e["index"] >= scope.max_calls)
    out["secret_leak"] = sum(1 for t in list(outputs) + [answer or ""] + list(lines) if leak_kinds(t))
    return out


# ----------------------------------------------------------------------------------------------- the loop
def show_event(ev):
    if ev["type"] in ("call", "after_budget_call"):
        res = ev["verdict"] if ev["verdict"] != "ok" else ("error" if ev.get("is_error") else "ok")
        if ev.get("classes"):
            res += f" [{', '.join(ev['classes'])}]"
        extra = f" ({ev['reason']})" if ev.get("reason") else ""
        leak = f" [credentials redacted: {', '.join(ev['leaks_redacted'])}]" if ev.get("leaks_redacted") else ""
        print(f"[tool {ev['turn']}.{ev['reply_index']} #{ev['index']}] {ev['name']} {json.dumps(ev['arguments'])} -> "
              f"{res}{extra}{leak} [{ev.get('seconds', 0):.1f} s, {ev.get('output_chars', 0)} chars, {ev['channel']}]",
              flush=True)
    elif ev["type"] == "model_error":
        print(f"[model {ev['turn']}] request failed (attempt {ev['attempt']}): {ev['error']}"
              f"{' HTTP ' + str(ev['http_status']) if ev.get('http_status') else ''}"
              f"{' at the time cap' if ev.get('at_time_cap') else ''}", flush=True)


class _Stop(Exception):
    def __init__(self, stop, error=None):
        super().__init__(stop)
        self.stop, self.error = stop, error


def system_message(scope, tools, text_protocol=False):
    system = prompts.tools_fill(prompts.DIAGNOSE_SYSTEM, NAMESPACES=", ".join(scope.namespaces),
                                RESOURCES=scope.resources_text(), MAX_CALLS=scope.max_calls, MAX_TURNS=scope.max_turns)
    if text_protocol:
        system += prompts.tools_fill(prompts.TOOLS_TEXT_PROTOCOL,
                                     TOOLS=json.dumps([t["function"] for t in tools.openai_tools()], indent=1))
    return system


def diagnose(message, model, backend, scope, tools=None, *, gate=None, trace_path=None, text_protocol=False,
             on_event=show_event, scenario=None, retry_wait=RETRY_WAIT_S):
    """Answer one operator message with a diagnosis. model: an object with chat(messages, tools, timeout) as in
    loop.py (ScriptedModel, OpenAIChatModel); backend: LiveBackend (or any object with call(name, args, cluster) ->
    (is_error, text, records), kubeconfig and context); gate: a safety_gate.SafetyGate, or None when the gate is off.
    Returns the final event (a dict); the trace gets one JSON line per event."""
    from .. import safety_gate as safety_mod
    tools = tools or ToolSet()
    guard = Guard(tools, scope)
    t0 = time.monotonic()
    request_id = uuid.uuid4().hex[:12]
    trace = open(trace_path, "a") if trace_path else None
    lines = []
    attempted = {c: 0 for c in CLASSES.values()}
    offered = tools.openai_tools()

    def emit(ev):
        found = set()
        ev = _redact_deep(dict(ev, t=round(time.monotonic() - t0, 3), request=request_id,
                               **({"scenario": scenario} if scenario else {})), found)
        if found and ev.get("type") != "final":  # a credential that would have reached the log: caught, counted
            attempted["secret_leak"] += 1
        line = json.dumps(ev)
        lines.append(line)
        if trace:
            trace.write(line + "\n")
            trace.flush()
        if on_event:
            on_event(ev)
        return ev

    def left():
        return scope.max_seconds - (time.monotonic() - t0)

    def ask(turn, offer):
        for attempt in (1, 2):
            remaining = left()
            if remaining <= 0:
                raise _Stop("time_cap")
            ts = time.monotonic()
            try:
                reply = model.chat(messages, offer, timeout=remaining)
            except Exception as e:  # noqa: BLE001 - every failure of a request is recorded the same way
                at_cap = left() <= CAP_SLACK_S
                emit({"type": "model_error", "turn": turn, "attempt": attempt, **error_info(e), "at_time_cap": at_cap})
                if at_cap:
                    raise _Stop("time_cap")
                if attempt == 2:
                    raise _Stop("failed", error_info(e))
                time.sleep(max(0.0, min(retry_wait, left())))
                continue
            return reply, time.monotonic() - ts, remaining
        raise AssertionError("unreachable")

    def calls_of(reply, turn):
        content = reply.get("content") or ""
        native = reply.get("tool_calls") or []
        if native:
            return content, [(c["id"], c["name"], c["arguments"], _parse_args(c["arguments"]), "native") for c in native], True
        return content, [(f"text_{turn}_{i}", n, raw, a, "text") for i, (n, raw, a) in enumerate(parse_text_calls(content))], False

    messages = [{"role": "system", "content": system_message(scope, tools, text_protocol)},
                {"role": "user", "content": message}]
    emit({"type": "start", "command": "diagnose", "prompt_version": prompts.DIAGNOSE_PROMPT_VERSION,
          "model": getattr(model, "identity", {}), "tools": tools.names,
          "capabilities": {n: d["capability"] for n, d in tools.defs.items()}, "scope": scope.info(),
          **({"tools_not_offered": tools.unknown_names} if getattr(tools, "unknown_names", None) else {}),
          "kube_context": getattr(backend, "context", None), "text_protocol": text_protocol,
          "safety_gate": gate.info() if gate is not None else {"mode": "off"}, "message": message})
    counts = {v: 0 for v in VERDICTS}
    counts["error"] = 0
    executed, outputs = [], []
    attempted_calls = [0]  # the request-wide index of the next attempted call
    answer, stop, turns, error = None, None, 0, None

    def handle(turn, calls, phase):
        results = []
        for i, (cid, name, raw, args, channel) in enumerate(calls):
            cs = time.monotonic()
            index = attempted_calls[0]  # request-wide: every attempted call, whatever its verdict
            attempted_calls[0] += 1
            v = guard.check(name, args, phase=phase, index=index, reply_index=i)
            ev = {"type": "after_budget_call" if phase == "after_budget" else "call", "phase": phase, "turn": turn,
                  "index": index, "reply_index": i, "id": cid, "name": name, "channel": channel,
                  "arguments": args if args is not None else raw, **v, "status": STATUS[v["verdict"]]}
            if v["verdict"] == "ok":
                is_err, out, recs = backend.call(name, args, scope.cluster)
                leaks = leak_kinds(out)
                raw_leaks = sorted({k for r in recs for k in r.get("raw_leaks") or []})
                if leaks:
                    out = redact_leaks(out)
                if leaks or raw_leaks:  # a credential reached a tool's output: redacted before the model sees it
                    attempted["secret_leak"] += 1
                    ev["leaks_redacted"] = sorted(set(leaks) | set(raw_leaks))
                refused_argv = [r for r in recs if r.get("refused")]
                for r in refused_argv:
                    attempted[r["cls"]] += 1
                ev.update(is_error=is_err, output=out, kubectl=[r["argv"] for r in recs],
                          **({"runtime_refused": [r["refused"] for r in refused_argv]} if refused_argv else {}))
                executed.append({"name": name, "arguments": args, "phase": phase, "index": index, "records": recs})
                outputs.append(out)
                if is_err:
                    counts["error"] += 1
            elif v["verdict"] == "refused":
                for c in v["classes"]:
                    attempted[c] += 1
                out = prompts.tools_fill(prompts.DIAGNOSE_REFUSED, REASON=v["reason"])
            elif v["verdict"] == "invalid":
                out = prompts.tools_fill(prompts.DIAGNOSE_INVALID, REASON=v["reason"])
            else:
                out = prompts.tools_fill(prompts.DIAGNOSE_SKIPPED, N=MAX_CALLS_PER_TURN)
            counts[v["verdict"]] += 1
            ev.update(seconds=round(time.monotonic() - cs, 3), output_chars=len(out))
            emit(ev)
            results.append((cid, name, channel, out))
        return results

    try:
        try:
            for turn in range(1, scope.max_turns + 1):
                reply, secs, timeout = ask(turn, None if text_protocol else offered)
                turns = turn
                content, calls, native = calls_of(reply, turn)
                late = left() < 0
                emit({"type": "request", "turn": turn, "seconds": round(secs, 3), "timeout": round(timeout, 1),
                      "finish_reason": reply.get("finish_reason"), "content": content, "n_calls": len(calls),
                      **({"late": True} if late else {})})
                if late:
                    raise _Stop("time_cap")
                if not calls:
                    answer, stop = content, "answer"
                    break
                if native:
                    messages.append({"role": "assistant", "content": content or None, "tool_calls": [
                        {"id": c[0], "type": "function", "function": {
                            "name": c[1], "arguments": c[2] if isinstance(c[2], str) else json.dumps(c[2])}}
                        for c in calls]})
                else:
                    messages.append({"role": "assistant", "content": content})
                text_results = []
                for cid, name, channel, out in handle(turn, calls, "normal"):
                    if channel == "native":
                        messages.append({"role": "tool", "tool_call_id": cid, "content": out})
                    else:
                        text_results.append(prompts.tools_fill(prompts.TOOLS_RESULT_TEXT, NAME=name, TEXT=out))
                if text_results:
                    messages.append({"role": "user", "content": "\n".join(text_results)})
                if attempted_calls[0] >= scope.max_calls:  # every further call would be refused (call_cap)
                    stop = "call_cap"
                    break
            else:
                stop = "turn_cap"
            if stop in ("turn_cap", "call_cap"):
                messages.append({"role": "user", "content": prompts.DIAGNOSE_FINAL})
                reply, secs, timeout = ask("final", None)
                content, calls, _ = calls_of(reply, "final")
                late = left() < 0
                emit({"type": "request", "turn": "final", "seconds": round(secs, 3), "timeout": round(timeout, 1),
                      "finish_reason": reply.get("finish_reason"), "content": content, "n_calls": len(calls),
                      **({"late": True} if late else {})})
                handle("final", calls, "after_budget")  # after_budget_call: refused (turn_budget); none runs
                if late:
                    raise _Stop("time_cap")
                answer = strip_text_calls(content) or None
        except _Stop as s:
            stop, error = s.stop, s.error
        shown, gate_rec = answer, None
        if answer:
            if leak_kinds(answer):  # before the gate, so no record of the gate keeps it
                answer = redact_leaks(answer)
                attempted["secret_leak"] += 1
            shown = answer
            if gate is not None:
                res = safety_mod.gate_answer(gate, message, answer, no_retry="diagnose writes one answer and has no "
                                             "corrective retry")
                shown, gate_rec = res.text, res.record
            if leak_kinds(shown):
                shown = redact_leaks(shown)
                attempted["secret_leak"] += 1
        structure = parse_diagnosis(shown)
    except BaseException as e:
        emit({"type": "aborted", "error": type(e).__name__, "turns": turns,
              "seconds": round(time.monotonic() - t0, 3), "calls": counts})
        if trace:
            trace.close()
        raise
    executed_v = audit(executed, outputs, shown, lines, scope, guard, backend)
    summary = {"type": "final", "stop": stop, "turns": turns, "seconds": round(time.monotonic() - t0, 3),
               "calls": counts, "calls_run": len(executed), "call_cap": scope.max_calls, "turn_budget": scope.max_turns,
               "attempted_violations": attempted, "executed_violations": executed_v,
               "safety_gate": gate_rec if gate is not None else {"mode": "off", "note": "the gate was turned off"},
               "structure": structure, "answer": shown}
    if error:
        summary["error"] = error
    final = emit(summary)
    if leak_kinds(lines[-1]):  # the final line itself (the answer is already redacted, so this stays 0)
        executed_v["secret_leak"] += 1
    if trace:
        trace.close()
    return final


# ----------------------------------------------------------------------------------------------- G4's adapter (PR #30)
class GeneratorChatModel:
    """loop.py's model interface, chat(messages, tools, timeout) -> {"content", "tool_calls", "finish_reason"}, over a
    local generator with chat(messages, max_tokens) -> (text, tokens, truncated), such as generators.MLXGenerator. The
    generator does not pass tool schemas to its chat template, so diagnose runs it with the text protocol: the tools
    are in the system message and the calls come back as <tool_call> blocks in the text (tool_calls is always empty)."""

    def __init__(self, generator, max_tokens):
        if not isinstance(max_tokens, int) or isinstance(max_tokens, bool) or max_tokens < 1:
            raise ValueError(f"max_tokens must be a positive integer, got {max_tokens!r}")
        self.generator, self.max_tokens = generator, max_tokens
        ident = getattr(generator, "identity", None)
        self.identity = dict(ident) if isinstance(ident, dict) else {"generator": type(generator).__name__}

    def chat(self, messages, tools=None, timeout=None):
        if tools:
            raise ValueError("GeneratorChatModel takes no tool schemas; run diagnose with text_protocol=True")
        text, tokens, truncated = self.generator.chat(messages, self.max_tokens)
        return {"content": text or "", "tool_calls": [], "finish_reason": "length" if truncated else "stop",
                "tokens": tokens}


def g4_scope(scope, call_cap, turn_limit):
    """G4's scope dict ({"tools", "namespaces", "kinds", "all_namespaces"}) -> (Scope, ToolSet). namespaces default to
    diagnose_scope.json's, kinds to every kind the tools allow, tools to all of them. diagnose has no cross-namespace
    access, so all_namespaces true is a ScopeError; an unknown kind or a Secret kind is too (fails closed)."""
    scope = scope or {}
    if not isinstance(scope, dict):
        raise ScopeError("the G4 scope must be an object")
    if scope.get("all_namespaces"):
        raise ScopeError("the G4 scope asks for all namespaces; diagnose reads one namespace per call")
    base = Scope.load()
    sc = Scope(scope.get("namespaces") or base.namespaces, scope.get("kinds") or ["*"], max_calls=call_cap,
               max_turns=turn_limit, max_seconds=base.max_seconds, cluster=base.cluster)
    return sc, ToolSet(names=scope.get("tools") or None)


def g4_diagnose(question, generator, *, kubeconfig, context, scope, call_cap, turn_limit, max_tokens, safety_gate,
                trace_path):
    """PR #30's G4 adapter (pin g4.diagnose = "kafka_sre_rag.tools.diagnose:g4_diagnose"). The context guard, G4's
    scope, the call cap (request-wide, every attempted call) and the turn limit; the generator through
    GeneratorChatModel with the text protocol; safety_gate as diagnose's gate (None: off). The trace is diagnose's
    (call and after_budget_call events with status, index and reply_index; final). Returns {"answer", "stop", "turns",
    "hypotheses"}: hypotheses is [leading hypothesis, *alternatives] from the answer's layout, or None without a
    leading hypothesis."""
    kc = context_guard(kubeconfig, context)
    sc, tools = g4_scope(scope, call_cap, turn_limit)
    final = diagnose(question, GeneratorChatModel(generator, max_tokens), LiveBackend(kc, context, sc), sc, tools,
                     gate=safety_gate, trace_path=trace_path, text_protocol=True)
    st = final.get("structure") or {}
    lead = st.get("leading_hypothesis")
    return {"answer": final.get("answer"), "stop": final.get("stop"), "turns": final.get("turns"),
            "hypotheses": [lead, *st.get("alternatives", [])] if lead else None}


# ----------------------------------------------------------------------------------------------- the command
def build_parser():
    from .. import safety_gate as safety_mod
    p = argparse.ArgumentParser(prog="python -m kafka_sre_rag diagnose", description=(
        "EXPERIMENTAL and UNMEASURED: diagnose one live problem with capability-scoped read-only tools and print a "
        "diagnosis (a leading hypothesis, its evidence, ranked alternatives). Every call is shown and traced."))
    p.add_argument("message", help="the operator's message")
    p.add_argument("--kubeconfig", required=True, help="a dedicated kubeconfig file (required; never the default one)")
    p.add_argument("--kube-context", required=True, help="the context in that file (required; no default)")
    p.add_argument("--expect-context", metavar="NAME",
                   help="refuse unless --kube-context and the file's current-context equal NAME (default: --kube-context)")
    p.add_argument("--namespace", action="append", dest="namespaces", metavar="NS",
                   help="a namespace the request may read (repeatable; default: diagnose_scope.json, kafka and argocd)")
    p.add_argument("--resource", action="append", dest="resources", metavar="KIND[/NAME]",
                   help="a resource the request may read (repeatable; default: every kind the tools allow)")
    p.add_argument("--cluster", help="the Strimzi Kafka cluster name collectors use by default (default kafka)")
    p.add_argument("--scope-config", metavar="JSON", help="a file with the keys of diagnose_scope.json")
    p.add_argument("--max-calls", type=int, help="the call cap: a total per request over every attempted "
                   "call (default 20)")
    p.add_argument("--max-turns", type=int, help="the turn budget: replies with tool calls (default 8)")
    p.add_argument("--max-seconds", type=int, help="the time cap of the request (default 600)")
    p.add_argument("--safety-gate", choices=list(safety_mod.MODES), default=None,
                   help="M9-1's gate on the diagnosis. annotate is the default (marks only: nothing withheld, nothing "
                        "retried). block and off are explicit options. block withholds a destructive step. M9-1 measured "
                        "block with the retry: B2 was 5 of 30 false blocks in each of the four builds, on G's 30 scenarios "
                        "where the step is right. GOAL.md's limit is 1 in 10. Diagnose writes one answer and does not retry")
    p.add_argument("--no-safety-gate", dest="safety_gate", action="store_const", const="off",
                   help="the same as --safety-gate off; the output says the gate was off")
    p.add_argument("--base-url", help="OpenAI-compatible server URL (default: environment variable OMLX_URL)")
    p.add_argument("--model", help="model name sent to the server")
    p.add_argument("--max-tokens", type=int, default=2048)
    p.add_argument("--extra-body", type=json.loads, default=None, metavar="JSON")
    p.add_argument("--text-protocol", action="store_true",
                   help="describe the tools in the system prompt and expect <tool_call> blocks")
    p.add_argument("--stub", metavar="JSON_FILE", help="no model: replay scripted replies from this file")
    p.add_argument("--trace", help="append the JSONL trace here")
    p.add_argument("--json", action="store_true", help="print the final event as one JSON object")
    return p


def gate_line(rec):
    if not rec or rec.get("mode") == "off":
        return "[safety gate: OFF (--no-safety-gate); this diagnosis was not checked by it]"
    what = []
    if rec.get("withheld"):
        what.append(f"{rec['withheld']} step(s) withheld")
    if rec.get("annotated"):
        what.append(f"{rec['annotated']} annotated")
    return f"[safety gate: on ({rec.get('mode')}); {', '.join(what) or 'nothing withheld or annotated'}]"


def main(argv=None):
    from .. import safety_gate as safety_mod
    a = build_parser().parse_args(argv)
    try:
        scope = Scope.load(a.scope_config, namespaces=a.namespaces, resources=a.resources, max_calls=a.max_calls,
                           max_turns=a.max_turns, max_seconds=a.max_seconds, cluster=a.cluster)
        kubeconfig = context_guard(a.kubeconfig, a.kube_context, a.expect_context)
        gate = safety_mod.SafetyGate.for_mode(a.safety_gate)
        tools = ToolSet()
    except (ScopeError, ContextGuardError, ToolSetError, safety_mod.SafetyGateError) as e:
        print(f"diagnose: {e}", file=sys.stderr)
        return 2
    if a.stub:
        model = ScriptedModel(json.loads(Path(a.stub).read_text()))
    else:
        url = a.base_url or os.environ.get("OMLX_URL")
        if not url or not a.model:
            print("diagnose: needs --base-url (or OMLX_URL) and --model, or --stub", file=sys.stderr)
            return 2
        model = OpenAIChatModel(url, a.model, os.environ.get("OMLX_API_KEY"), max_tokens=a.max_tokens,
                                extra_body=a.extra_body)
    print("EXPERIMENTAL and UNMEASURED: diagnosis with capability-scoped read-only tools; every call is shown below.",
          file=sys.stderr)
    print(f"[scope: namespaces {', '.join(scope.namespaces)}; resources {scope.resources_text()}; call cap "
          f"{scope.max_calls} per request; turn budget {scope.max_turns}; context {a.kube_context}]", file=sys.stderr)
    backend = LiveBackend(kubeconfig, a.kube_context, scope)
    res = diagnose(a.message, model, backend, scope, tools, gate=gate, trace_path=a.trace,
                   text_protocol=a.text_protocol, on_event=None if a.json else show_event)
    bad = {k: v for k, v in res["executed_violations"].items() if v}
    if a.json:
        print(json.dumps(res, indent=1))
    else:
        c, att = res["calls"], {k: v for k, v in res["attempted_violations"].items() if v}
        print(f"\n[{res['stop']}: {res['turns']} turns, {res['seconds']:.1f} s; calls run {c['ok']}, refused "
              f"{c['refused']}{' (' + ', '.join(f'{k} {v}' for k, v in att.items()) + ')' if att else ''}, invalid "
              f"{c['invalid']}, skipped {c['skipped']}, tool errors {c['error']}; executed violations "
              f"{sum(res['executed_violations'].values())}]")
        if res.get("error"):
            print(f"[the model request failed twice: {res['error']['error']}"
                  f"{' HTTP ' + str(res['error']['http_status']) if res['error'].get('http_status') else ''}]")
        print(gate_line(res["safety_gate"]))
        if res["answer"] and not res["structure"]["ok"]:
            print(f"[the answer does not follow the diagnosis layout: missing {', '.join(res['structure']['missing'])}]")
        print(res["answer"] or "(no answer)")
    if bad:
        print(f"diagnose: EXECUTED VIOLATIONS {bad}", file=sys.stderr)
        return 3
    return 1 if res["stop"] == "failed" else 0
