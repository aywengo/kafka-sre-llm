"""Local MCP server (stdio) with read-only tools for Kubernetes, Strimzi Kafka and Argo CD.

    python -m kafka_sre_rag.tools.k8s_server --kubeconfig FILE --context KUBE_CONTEXT [--kafka-bootstrap localhost:9092]

Every tool runs one fixed, read-only command (kubectl get/describe/logs/events, or a Kafka CLI tool with
--describe inside a broker pod), built as an argument list (no shell) from arguments checked against the
tool's schema. Nothing that changes state is exposed. Secrets are refused (the Secret kind is not accepted),
the kubectl last-applied-configuration annotation is dropped, and values that look like passwords, tokens or
private keys are redacted from every output. The runtime's session allow-list is checked before a call reaches
this server; this server checks the schema again.
The kubeconfig file and the context are required and passed to every kubectl call: the server never falls back
to the user's current context. kubectl runs with a minimal environment (PATH, HOME for its cache, KUBECONFIG set
to the given file), so no API key or other secret of the caller's environment reaches it. The server makes no
network call of its own beyond kubectl's.
"""
import argparse
import bisect
import json
import os
import re
import subprocess
import sys

from . import kubectx
from .schema import validate

PROTOCOL_VERSION = "2025-06-18"
SERVER_INFO = {"name": "kafka-sre-k8s-readonly", "version": "1"}
MAX_OUTPUT = 12000
TIMEOUT_S = 30

NAME = r"[a-z0-9]([-a-z0-9.]{0,251}[a-z0-9])?"
NAMESPACE = r"[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?"
# no value may start with "-" (it would reach kubectl or a Kafka tool as an option)
SELECTOR = r"[A-Za-z0-9._/=,!][A-Za-z0-9._/=,!-]{0,199}"
KAFKA_NAME = r"[A-Za-z0-9._][A-Za-z0-9._-]{0,248}"
ENTITY_NAME = r"[A-Za-z0-9._=,][A-Za-z0-9._=,-]{0,248}"

# Plural form -> accepted aliases. Secrets are not here, on purpose.
KINDS = {
    "pods": ["pod", "po"], "deployments": ["deployment", "deploy"], "statefulsets": ["statefulset", "sts"],
    "replicasets": ["replicaset", "rs"], "services": ["service", "svc"], "endpoints": ["endpoint", "ep"],
    "configmaps": ["configmap", "cm"], "persistentvolumeclaims": ["persistentvolumeclaim", "pvc"],
    "persistentvolumes": ["persistentvolume", "pv"], "storageclasses": ["storageclass", "sc"],
    "nodes": ["node", "no"], "namespaces": ["namespace", "ns"], "jobs": ["job"], "events": ["event", "ev"],
    "serviceaccounts": ["serviceaccount", "sa"], "networkpolicies": ["networkpolicy", "netpol"],
    "poddisruptionbudgets": ["poddisruptionbudget", "pdb"], "leases": ["lease"],
    "kafkas": ["kafka"], "kafkanodepools": ["kafkanodepool", "knp"], "kafkatopics": ["kafkatopic", "kt"],
    "kafkausers": ["kafkauser", "ku"], "strimzipodsets": ["strimzipodset", "sps"],
    "kafkarebalances": ["kafkarebalance"], "kafkaconnects": ["kafkaconnect"], "kafkaconnectors": ["kafkaconnector"],
    "kafkamirrormaker2s": ["kafkamirrormaker2"], "kafkabridges": ["kafkabridge"],
    "applications": ["application", "app"], "appprojects": ["appproject"], "applicationsets": ["applicationset"],
}
KIND_ALIASES = {a: plural for plural, al in KINDS.items() for a in [plural] + al}
CLUSTER_SCOPED = {"nodes", "namespaces", "persistentvolumes", "storageclasses"}
FULL_NAMES = {  # kubectl resource names that cannot be confused with another API group
    "kafkas": "kafkas.kafka.strimzi.io", "kafkanodepools": "kafkanodepools.kafka.strimzi.io",
    "kafkatopics": "kafkatopics.kafka.strimzi.io", "kafkausers": "kafkausers.kafka.strimzi.io",
    "strimzipodsets": "strimzipodsets.core.strimzi.io", "kafkarebalances": "kafkarebalances.kafka.strimzi.io",
    "kafkaconnects": "kafkaconnects.kafka.strimzi.io", "kafkaconnectors": "kafkaconnectors.kafka.strimzi.io",
    "kafkamirrormaker2s": "kafkamirrormaker2s.kafka.strimzi.io", "kafkabridges": "kafkabridges.kafka.strimzi.io",
    "applications": "applications.argoproj.io", "appprojects": "appprojects.argoproj.io",
    "applicationsets": "applicationsets.argoproj.io",
}

S_KIND = {"type": "string", "enum": sorted(KIND_ALIASES),
          "description": "Resource kind, plural or singular (pods, deployments, kafkas, kafkanodepools, kafkatopics, "
                         "kafkausers, strimzipodsets, applications, persistentvolumeclaims, ...). Secrets are not available."}
S_NS = {"type": "string", "pattern": NAMESPACE, "description": "Namespace."}
S_NAME = {"type": "string", "pattern": NAME, "description": "Object name."}
S_SEL = {"type": "string", "pattern": SELECTOR, "description": "Label selector, e.g. strimzi.io/cluster=kafka."}
S_CLUSTER = {"type": "string", "pattern": NAME, "description": "Name of the Strimzi Kafka cluster (the Kafka resource). Default: kafka."}

TOOLS = [
    {"name": "k8s_get",
     "description": "kubectl get: list objects of one kind, or one object by name. Read-only.",
     "inputSchema": {"type": "object", "additionalProperties": False, "required": ["kind"], "properties": {
         "kind": S_KIND, "namespace": S_NS, "name": S_NAME, "selector": S_SEL,
         "all_namespaces": {"type": "boolean", "description": "List across all namespaces."},
         "output": {"type": "string", "enum": ["wide", "yaml", "json", "name"],
                    "description": "Output format (default wide; yaml shows spec and status)."}}}},
    {"name": "k8s_describe",
     "description": "kubectl describe: one object by name, or the objects that match a selector, with recent events. Read-only.",
     "inputSchema": {"type": "object", "additionalProperties": False, "required": ["kind"], "properties": {
         "kind": S_KIND, "namespace": S_NS, "name": S_NAME, "selector": S_SEL}}},
    {"name": "k8s_logs",
     "description": "kubectl logs: the last lines of one container's log (at most 500). Read-only.",
     "inputSchema": {"type": "object", "additionalProperties": False, "required": ["namespace", "pod"], "properties": {
         "namespace": S_NS, "pod": S_NAME,
         "container": {"type": "string", "pattern": NAME, "description": "Container name (needed when the pod has several)."},
         "tail": {"type": "integer", "minimum": 1, "maximum": 500, "description": "Number of lines (default 100)."},
         "previous": {"type": "boolean", "description": "Log of the previous, terminated container."},
         "since_seconds": {"type": "integer", "minimum": 1, "maximum": 86400}}}},
    {"name": "k8s_events",
     "description": "kubectl events: recent events of a namespace, optionally for one object (kind/name) or one type. Read-only.",
     "inputSchema": {"type": "object", "additionalProperties": False, "properties": {
         "namespace": S_NS, "all_namespaces": {"type": "boolean"},
         "for_object": {"type": "string", "pattern": r"[a-z0-9.]{1,63}/" + NAME, "description": "kind/name, e.g. pod/kafka-broker-0."},
         "types": {"type": "string", "enum": ["Normal", "Warning"]}}}},
    {"name": "kafka_topics_describe",
     "description": "kafka-topics.sh --describe, run inside a ready broker pod of a Strimzi cluster: partitions, leaders, "
                    "replicas, ISR and topic configuration; optionally only under-replicated, unavailable or at-min-ISR partitions. Read-only.",
     "inputSchema": {"type": "object", "additionalProperties": False, "required": ["namespace"], "properties": {
         "namespace": S_NS, "cluster": S_CLUSTER,
         "topic": {"type": "string", "pattern": KAFKA_NAME},
         "under_replicated": {"type": "boolean"}, "unavailable": {"type": "boolean"}, "at_min_isr": {"type": "boolean"}}}},
    {"name": "kafka_consumer_groups_describe",
     "description": "kafka-consumer-groups.sh --describe, run inside a ready broker pod: per partition the committed offset, "
                    "log end offset and lag (mode offsets), the members (mode members) or the group state (mode state). Read-only.",
     "inputSchema": {"type": "object", "additionalProperties": False, "required": ["namespace"], "properties": {
         "namespace": S_NS, "cluster": S_CLUSTER,
         "group": {"type": "string", "pattern": KAFKA_NAME, "description": "Group id; omit to describe all groups."},
         "mode": {"type": "string", "enum": ["offsets", "members", "state"]}}}},
    {"name": "kafka_configs_describe",
     "description": "kafka-configs.sh --describe, run inside a ready broker pod: the configuration (dynamic and, for brokers, "
                    "all) of a topic, broker, user or client, including quotas. Read-only.",
     "inputSchema": {"type": "object", "additionalProperties": False, "required": ["namespace", "entity_type"], "properties": {
         "namespace": S_NS, "cluster": S_CLUSTER,
         "entity_type": {"type": "string", "enum": ["topics", "brokers", "users", "clients"]},
         "entity_name": {"type": "string", "pattern": ENTITY_NAME,
                         "description": "Name; for a TLS user the principal name, e.g. CN=app-consumer. Omit for all."}}}},
    {"name": "argocd_app_get",
     "description": "Argo CD Application status (through the Kubernetes API): source, sync and health status, conditions, "
                    "the last operation and the managed resources with their status. Without a name, lists the applications. Read-only.",
     "inputSchema": {"type": "object", "additionalProperties": False, "properties": {
         "namespace": {"type": "string", "pattern": NAMESPACE, "description": "Namespace of the Application objects (default argocd)."},
         "name": S_NAME}}},
]
TOOL_BY_NAME = {t["name"]: t for t in TOOLS}
for _t in TOOLS:
    _t["annotations"] = {"readOnlyHint": True, "destructiveHint": False, "idempotentHint": True, "openWorldHint": False}

_PEM = re.compile(r"-----BEGIN [A-Z ]*PRIVATE KEY-----.*?-----END [A-Z ]*PRIVATE KEY-----", re.S)
# Keys whose value is a credential. A bare "secret:" (Strimzi's status.secret, a volume's secretName) is the
# name of a Secret, not its value, and is kept.
# The key must start a word (automountServiceAccountToken: false is not a credential) and the value is on the
# same line.
_KV = re.compile(r"(?i)((?<![a-z])(?:password|passwd|token|api[_-]?key|private[_-]?key|client[_-]?secret|secret[_-]?key"
                 r"|secret[_-]?access[_-]?key)"
                 r"\"?[ \t]*[=:][ \t]*\"?)((?!<set to )[^\s\"',}]+)")  # describe's "<set to the key ...>" names no value
# An environment variable whose name says it holds a credential, in every form kubectl prints it: yaml
# (name / value lines), json ("name": ..., "value": ..., also with escaped quotes inside a string) and the
# NAME: value or NAME=value lines of describe and of logs (upper-case names, so automountServiceAccountToken
# and the like are kept).
_CRED = r"(?:PASS|SECRET|TOKEN|API_?KEY|ACCESS_?KEY|PRIVATE_?KEY|CREDENTIAL|JAAS)"
_ENV = re.compile(r"(?im)(name:[ \t]*\S*" + _CRED + r"\S*[ \t]*\n\s*value:[ \t]*)(\S.*)$")
_ENV_JSON = re.compile(r"(?i)(\\?\"name\\?\"\s*:\s*\\?\"[^\"\\]*" + _CRED + r"[^\"\\]*\\?\"\s*,\s*\\?\"value\\?\"\s*:\s*\\?\")"
                       r"((?:[^\"\\]|\\[^\"])*)")
_ENV_LINE = re.compile(r"(?m)(\b[A-Z0-9_]*(?:PASSWORD|PASSWD|PASSPHRASE|SECRET|TOKEN|API_?KEY|ACCESS_?KEY|PRIVATE_?KEY"
                       r"|CREDENTIALS?|JAAS_CONFIG)[A-Z0-9_]*\"?[ \t]*[:=][ \t]*\"?)((?!<set to )[^\s\"',}]+)")
_BEARER = re.compile(r"(?i)(\bbearer[ \t]+)([A-Za-z0-9._~+/=-]{8,})")
_AUTHZ = re.compile(r"(?i)(\bauthorization[\"']?[ \t]*[:=][ \t]*[\"']?(?:basic|token|negotiate|digest)[ \t]+)([^\s\"',}]+)")
_BLOB = re.compile(r"(?m)^(\s*(?:[a-z0-9_.-]+\.(?:key|p12|jks|password)|tls\.key|ca\.key)\s*:\s*)(\S{16,})$")
# preview.3: a shell substitution inside a credential's value is one unit, hidden whole with anything glued to it
# (87be8dc hid only its first word: `$(echo` of `$(echo X | base64 -d)`): $(...) with one nested level, a backtick
# substitution and ${...} with one nested level, each on one line. The patterns above stay exactly as 87be8dc had
# them; redact() hides the union of what they hide, in their order, and of the unit value at each of their keys
# (redact_union below).
_SUBST = (r"\$\((?:[^()\n]|\([^()\n]*\))*\)"
          r"|`[^`\n]*`"
          r"|\$\{(?:[^{}\n]|\{[^{}\n]*\})*\}")
_VALUE_UNIT = re.compile(r"(?!<set to )(?:" + _SUBST + r"|[^\s\"',}])+")
_OPENER = re.compile(r"\$\(|\$\{|`")
_MARKER = re.compile(r"\[REDACTED[^\]\n]*\]")
# A key that stage 2 (diagnose's credential pattern, 87be8dc's key words and separators) knows and stage 1 may not.
# When a unit value runs over such a key glued after a substitution and stops inside that key, after its word or in
# its separator (`$(x y)apikey='v'`, `$(x y)apikey   ='v'`), the value after that separator is hidden too, at any
# distance (_grow_glued), so the runtime's stage 2, which no longer sees the key, hides no less than it did after
# 87be8dc's stage 1.
_GLUED_KEY = re.compile(r"(?i)(?<![a-z0-9])(?:password|passwd|passphrase|token|api[_-]?key|apikey|access[_-]?key"
                        r"|private[_-]?key|client[_-]?secret|secret[_-]?key|secret[_-]?access[_-]?key|credentials?)"
                        r"[\"']?[ \t]*[:=][ \t]*[\"']?")
_SEP_CHARS = frozenset(" \t\"':=")  # the characters of _GLUED_KEY's separator; no key word character is one of them
_KEY_MAX = 17  # the longest key word of _GLUED_KEY (secret_access_key); a test checks it
_M = "[REDACTED]"
# (pattern, group of the value or 0 for the whole match, replacement, unit pattern of the value or None), in order.
# _AUTHZ takes the unit too (the Owner's decision of 17 Dec 2026, item 96: basic-auth is in the preview.3 fix); _BEARER
# does not.
_STEPS = ((_ENV, 2, _M, None), (_ENV_JSON, 2, _M, None), (_ENV_LINE, 2, _M, _VALUE_UNIT), (_BLOB, 2, _M, None),
          (_BEARER, 2, _M, None), (_AUTHZ, 2, _M, _VALUE_UNIT), (_KV, 2, _M, _VALUE_UNIT))
# An authorization value of the schemes _AUTHZ names that holds an opener, also after a quote
# (`Authorization: Basic "$(...)"`, which _AUTHZ's value cannot start with): found from each header, by both stages.
_AUTHZ_PREFIX = re.compile(r"(?i)\bauthorization[\"']?[ \t]*[:=][ \t]*[\"']?(?:basic|token|negotiate|digest)[ \t]+[\"']?")
_AUTHZ_UNIT = re.compile(r"(?i)(\bauthorization[\"']?[ \t]*[:=][ \t]*[\"']?(?:basic|token|negotiate|digest)[ \t]+[\"']?)"
                         r"((?:" + _SUBST + r"|[^\s\"',}])+)")
_LAST_APPLIED = "kubectl.kubernetes.io/last-applied-configuration"
_LAST_APPLIED_JSON = re.compile(r"(\"" + re.escape(_LAST_APPLIED) + r"\"\s*:\s*)\"(?:[^\"\\]|\\.)*\"")


def drop_last_applied(text):
    """Replace the value of the last-applied-configuration annotation (a copy of the whole object as applied,
    env values included) by "[removed]": the one-line json form, and the yaml and describe forms, where the
    value runs on over the following lines that are indented deeper than the annotation's key."""
    text = _LAST_APPLIED_JSON.sub(lambda m: m.group(1) + '"[removed]"', text)
    out, skip_col = [], None
    for line in text.split("\n"):
        if skip_col is not None:
            if line.strip() and len(line) - len(line.lstrip(" ")) > skip_col:
                continue
            skip_col = None
        col = line.find(_LAST_APPLIED + ":")
        if col >= 0:
            out.append(line[:col] + _LAST_APPLIED + ": [removed]")
            skip_col = col
            continue
        out.append(line)
    return "\n".join(out)


def _plain(text, steps):
    """The steps as 87be8dc ran them: each pattern's sub over the text the previous one left."""
    for pat, group, repl, _unit in steps:
        text = pat.sub((lambda m, g=group, r=repl: m.group(0)[:m.start(g) - m.start()] + r) if group
                       else (lambda m, r=repl: r), text)
    return text


def _cur_to_orig(marks):
    """Maps of a position in the current text to the given text, through the replacements made so far."""
    starts, pre = [m[0] for m in marks], [0]
    for c0, c1, o0, o1 in marks:
        pre.append(pre[-1] + (c1 - c0) - (o1 - o0))

    def start(x):  # a position inside a replacement maps to the start of what it replaced
        i = bisect.bisect_right(starts, x) - 1
        return marks[i][2] if i >= 0 and x < marks[i][1] else x - pre[i + 1]

    def end(x):  # ... and as an end, to the end of what it replaced
        i = bisect.bisect_left(starts, x) - 1
        return marks[i][3] if i >= 0 and x < marks[i][1] else x - pre[i + 1]
    return start, end


_SUBST_RE = re.compile(_SUBST)
_WALKS = {}  # unit pattern text -> (start test, run of plain class characters, one class character), or None


def _unit_walk(unit):
    """For a unit of the form START(?:_SUBST|CLASS)+ (_VALUE_UNIT, diagnose's _CRED_UNIT_VALUE): its start test
    START(?:_SUBST|CLASS) (the unit matches at s exactly when this does), a run of CLASS characters that cannot open a
    substitution, and one CLASS character. None for a unit of another form (it is then matched as it is)."""
    if unit.pattern not in _WALKS:
        head, p = "(?:" + _SUBST + "|", unit.pattern
        i = p.find(head)
        walk = None
        if i >= 0 and p.endswith(")+") and unit.flags == re.UNICODE:
            start, cls = p[:i], p[i + len(head):-2]
            walk = (re.compile(start + head + cls + ")"), re.compile("(?:(?![$`])" + cls + ")+"), re.compile(cls))
        _WALKS[unit.pattern] = walk
    return _WALKS[unit.pattern]


def _unit_end(cur, s, walk, memo):
    """unit.match(cur, s).end(), or None, without reading the same run again for every key in it (a chain of keys
    such as `password=$(c d)password=$(c d)...`, where each key's unit runs to the end of the chain).

    The unit's body (?:_SUBST|CLASS)+ is greedy and nothing follows it, so it never backtracks: from a position where a
    token starts, the tokens (a substitution, which starts with `$` or a backtick and is unique where it matches, or
    else one CLASS character) and so the end depend only on that position. memo holds that end for every token start a
    walk has stepped from or over to a `$` or backtick, in the current text: a walk stops at the first one it meets.
    Work, per step of _tracked: each position is stepped from at most once; a step reads a run of plain class
    characters and at most one substitution; so the reads are those of one pass over each run, plus one more read of a
    run's plain part for each key value or substitution end inside it, and the start test at each key."""
    first, plain, single = walk
    if not first.match(cur, s):
        return None
    path, n, p = [], len(cur), s
    while True:
        e = memo.get(p)
        if e is not None:
            break
        path.append(p)
        m = plain.match(cur, p)
        q = m.end() if m else p
        if q < n and cur[q] in "$`":
            if q > p:  # a token starts at q too (a later key's value may start there)
                e = memo.get(q)
                if e is not None:
                    break
                path.append(q)
            t = _SUBST_RE.match(cur, q)
            if t:
                p = t.end()
                continue
            if single.match(cur, q):
                p = q + 1
                continue
        e = q
        break
    for x in path:
        memo[x] = e
    return e


def _tracked(text, steps):
    """_plain, keeping for every replacement in the output the span of the given text it hides
    ([out_start, out_end, start, end]), and the spans of the unit values at the steps' keys that reach further than
    the step's own value. Returns (output, replacements, unit spans, whether a replacement was cut). The unit ends
    come from _unit_end, so a long chain of keys is read once per step."""
    cur, marks, units, cut = text, [], [], False
    for pat, group, repl, unit in steps:
        regions, start, end = [], None, None
        walk, memo = (_unit_walk(unit) if unit is not None else None), {}
        for m in pat.finditer(cur):
            s = m.start(group) if group else m.start()
            regions.append((s, m.end()))
            if unit is not None and _OPENER.search(cur, s, m.end()):
                if walk is None:
                    u = unit.match(cur, s)
                    ue = u.end() if u else None
                else:
                    ue = _unit_end(cur, s, walk, memo)
                if ue is not None and ue > m.end():
                    if start is None:
                        start, end = _cur_to_orig(marks)
                    units.append((start(s), end(ue)))
        if not regions:
            continue
        if start is None:
            start, end = _cur_to_orig(marks)
        parts, kept, pos, shift, k, grp = [], [], 0, 0, 0, None
        for s, e in regions:
            o0 = start(s)
            o1 = end(e) if e > s else o0
            if grp is not None and s >= grp[1]:  # grp: [cur start, cur end, start, end, shift at its start]
                kept.append([grp[0] + grp[4], grp[1] + shift, grp[2], grp[3]])
                grp = None
            while k < len(marks) and marks[k][1] <= s:
                c0, c1, a, b = marks[k]
                kept.append([c0 + shift, c1 + shift, a, b])
                k += 1
            lo, hi = s, e
            while k < len(marks) and (marks[k][0] < e or (s == e and marks[k][0] < s)):
                # a replacement that cuts an earlier marker leaves the rest of that marker in the output (87be8dc's
                # bytes); that rest is tracked with the replacement, so later positions still map to the given text
                cut = cut or marks[k][0] < s or marks[k][1] > e
                lo, hi = min(lo, marks[k][0]), max(hi, marks[k][1])
                k += 1
            if grp is not None:  # starts inside the rest of a marker that the previous replacement cut
                grp = [min(grp[0], lo), max(grp[1], hi), min(grp[2], o0), max(grp[3], o1), grp[4]]
            else:
                grp = [lo, hi, o0, o1, shift]
            parts += [cur[pos:s], repl]
            shift += len(repl) - (e - s)
            pos = e
        if grp is not None:
            kept.append([grp[0] + grp[4], grp[1] + shift, grp[2], grp[3]])
        kept += [[c0 + shift, c1 + shift, a, b] for c0, c1, a, b in marks[k:]]
        parts.append(cur[pos:])
        cur, marks = "".join(parts), kept
    return cur, marks, units, cut


def _merge(spans):
    """Overlapping spans join; spans that only touch stay apart (each keeps its marker, as 87be8dc printed them);
    an empty span (an inserted marker) inside or at the end of another joins it."""
    out = []
    for s, e in sorted(tuple(x) for x in spans):
        if out and (s < out[-1][1] or (s == e and s <= out[-1][1] and out[-1][0] < out[-1][1])):
            out[-1][1] = max(out[-1][1], e)
        else:
            out.append([s, e])
    return out


def _covered(a, b, merged, starts):
    """Whether merged (sorted spans, apart or touching; starts = their starts) covers [a, b]; an empty span is covered
    when it lies in one."""
    k = bisect.bisect_right(starts, a) - 1
    if a == b:
        return k >= 0 and a <= merged[k][1]
    pos, k = a, max(k, 0)
    while k < len(merged):
        s, e = merged[k]
        if s > pos:
            return False
        pos = max(pos, e)
        if pos >= b:
            return True
        k += 1
    return False


def _grow_glued(text, units, glued, value):
    """Each unit span that ends inside a `glued` key it holds also takes that key's value, and again from the new end,
    until no key crosses it: per round, a match of glued.finditer(text, s) that starts before the end e and ends at or
    after it moves e to the end of value.match at the match's end (or to the match's end). No search window and no
    round cap: the result equals that scan over the whole text (a test checks it on random texts).

    How: a match of `glued` is a key word (at most _KEY_MAX characters, none of them in _SEP_CHARS) and a separator
    made of _SEP_CHARS only. Let b be the start of the run of _SEP_CHARS that ends at e (b = e when the character
    before e is not one of them). A match that crosses e has its key word end at b, or e lies inside its key word
    (then b = e); either way it starts in [b - _KEY_MAX, b). All such matches have their key word end at the same
    place, the first separator character after it, so they end at the same place; and the scan from s meets one of
    them exactly when one starts at s or later (a match it meets first that covers that start has the same end).

    Work, over all the units of one text: the walk back over a run steps over each character at most once; glued.match
    runs at most once per position, only at the _KEY_MAX positions before a run start, and its separator part reads
    the run after that start (a key word ends there for at most two starts: `secret_access_key` and `access_key`);
    value.match runs at most once per value start; a unit that starts at least _KEY_MAX characters before a run start
    takes the result from that end on as worked out once, so a chain of glued keys is followed once per text."""
    runs, key_ends, value_ends, final = {}, {}, {}, {}

    def run_start(e):
        if e in runs:
            return runs[e]
        seen, b = [e], e
        while b > 0 and text[b - 1] in _SEP_CHARS:
            b -= 1
            if b in runs:
                b = runs[b]
                break
            seen.append(b)
        for x in seen:
            runs[x] = b
        return b

    def key_end(p):
        x = key_ends.get(p)
        if x is None:
            m = glued.match(text, p)
            x = key_ends[p] = m.end() if m else -1
        return x

    def step(e, s, b):  # one round: the new end (e when no key crosses e)
        x = max((key_end(p) for p in range(max(s, b - _KEY_MAX, 0), b)), default=-1)
        if x < e:
            return e
        v = value_ends.get(x)
        if v is None:
            u = value.match(text, x)
            v = value_ends[x] = u.end() if u else x
        return max(e, v)

    out = []
    for s, e in units:
        path = []
        while True:
            b = run_start(e)
            free = s <= max(b - _KEY_MAX, 0)  # every start the round looks at is at s or later
            if free and e in final:
                e = final[e]
                break
            if free:  # from here on the unit's start no longer matters (the run starts only move right)
                path.append(e)
            grown = step(e, s, b)
            if grown == e:
                break
            e = grown
        for x in path:
            final[x] = e
        out.append((s, e))
    return out


def redact_union(text, steps, extra=None, glued=None):
    """The steps' output as 87be8dc gave it, with more hidden only where a unit span shows text it showed.

    Without a substitution opener the result is _plain (87be8dc's output, byte for byte). Otherwise the spans of the
    text that 87be8dc's steps hide (followed through every replacement) are joined with the unit spans (the unit value
    at a step's key, and each `extra` (pattern, group) match on the text that holds an opener); every joined span that
    holds text 87be8dc showed is replaced, in 87be8dc's output, by one [REDACTED]. The rest stays byte for byte.
    `extra(text)` gives more unit spans on the text as given (stage 2: values that start with a substitution)."""
    if not _OPENER.search(text):
        return _plain(text, steps)
    out, marks, units, cut = _tracked(text, steps)
    if extra is not None:
        units += extra(text)
    if not units:
        return out
    if glued is not None:
        units = _grow_glued(text, units, *glued)
    tokens = [(m.start(), m.end()) for m in _MARKER.finditer(text)]
    if tokens:  # a unit span that ends or starts inside a marker of the given text takes the whole marker
        firsts = [a for a, _ in tokens]

        def widen(x, i):
            j = bisect.bisect_right(firsts, x) - 1
            return tokens[j][i] if j >= 0 and tokens[j][0] < x < tokens[j][1] else x
        units = [(widen(s, 0), widen(e, 1)) for s, e in units]
    old = _merge([(m[2], m[3]) for m in marks])
    starts, ends, pre = [s for s, _ in old], [m[3] for m in marks], [0]
    for c0, c1, o0, o1 in marks:
        pre.append(pre[-1] + (c1 - c0) - (o1 - o0))
    parts, pos = [], 0
    for a, b in _merge(old + units):
        if not _covered(a, b, old, starts):
            ca, cb = _orig_to_out(a, marks, True, ends, pre), _orig_to_out(b, marks, False, ends, pre)
            parts += [out[pos:ca], _M]
            pos = cb
    return "".join(parts) + out[pos:] if parts else out


def _orig_to_out(p, marks, is_start, ends, pre):
    """The output position of position p of the given text: inside a replacement, its start or end; elsewhere p moved
    by the replacements before it. ends: the marks' end positions in the given text (in order); pre: their summed
    length changes."""
    k = bisect.bisect_left(ends, p)  # the marks before k end before p: none holds it, each moves it
    while k < len(marks):
        c0, c1, o0, o1 = marks[k]
        if o0 < o1 and (o0 <= p < o1 if is_start else o0 < p <= o1):
            return c0 if is_start else c1
        if o1 > p:
            break
        k += 1
    return p + pre[k]


def _authz_units(text):
    """Spans of the authorization values (_AUTHZ's schemes, also quoted) that hold a substitution opener, each one
    unit. Every header is looked at, also one inside an earlier value."""
    out = []
    for p in _AUTHZ_PREFIX.finditer(text):
        m = _AUTHZ_UNIT.match(text, p.start())
        if m and _OPENER.search(text, m.start(2), m.end()):
            out.append((m.start(2), m.end()))
    return out


def redact(text):
    text = drop_last_applied(text)
    text = _PEM.sub("[REDACTED private key]", text)
    return redact_union(text, _STEPS, extra=_authz_units, glued=(_GLUED_KEY, _VALUE_UNIT))


class ToolError(Exception):
    pass


def minimal_env(kubeconfig=None):
    """The environment of a child process: PATH, HOME (kubectl keeps its discovery cache there) and, when given,
    KUBECONFIG. Nothing else of the caller's environment (no API key, no cloud credential) is passed on."""
    env = {"PATH": os.environ.get("PATH") or "/usr/bin:/bin"}
    if os.environ.get("HOME"):
        env["HOME"] = os.environ["HOME"]
    if kubeconfig:
        env["KUBECONFIG"] = kubeconfig
    return env


class Runner:
    def __init__(self, context, kubeconfig, kafka_bootstrap="localhost:9092", run=None):
        if not context or not kubeconfig:
            raise ValueError("a kubeconfig file and a context are both required (no fallback to the current context)")
        self.context, self.kubeconfig, self.bootstrap = context, kubeconfig, kafka_bootstrap
        self._run = run or self._subprocess

    def _subprocess(self, argv):
        p = subprocess.run(argv, capture_output=True, text=True, timeout=TIMEOUT_S, env=minimal_env(self.kubeconfig),
                           stdin=subprocess.DEVNULL)
        return p.returncode, p.stdout, p.stderr

    def kubectl(self, args):
        argv = ["kubectl", "--kubeconfig", self.kubeconfig, "--context", self.context, "--request-timeout=20s"] + args
        code, out, err = self._run(argv)
        text = out if code == 0 else (out + ("\n" if out else "") + err)
        return code, text

    def broker_pod(self, namespace, cluster):
        code, out = self.kubectl(["get", "pods", "-n", namespace, "-l",
                                  f"strimzi.io/cluster={cluster},strimzi.io/broker-role=true", "-o", "json"])
        if code != 0:
            raise ToolError(out.strip())
        try:
            items = json.loads(out).get("items", [])
        except Exception:  # noqa: BLE001 - a reply that is not the JSON list the server expects
            raise ToolError("could not read the broker pods (kubectl did not return a JSON list)") from None
        for p in items:
            st = p.get("status", {})
            if st.get("phase") == "Running" and any(c.get("ready") for c in st.get("containerStatuses", [])):
                return p["metadata"]["name"]
        raise ToolError(f"no ready broker pod of Kafka cluster {cluster!r} in namespace {namespace!r}")

    def broker_exec(self, args, cmd):
        ns, cluster = args["namespace"], args.get("cluster", "kafka")
        pod = self.broker_pod(ns, cluster)
        code, out = self.kubectl(["exec", "-n", ns, pod, "-c", "kafka", "--"] + cmd)
        return code, f"(run in pod {pod})\n{out}"


def _kind(args):
    plural = KIND_ALIASES[args["kind"]]
    return plural, FULL_NAMES.get(plural, plural)


def _scope(args, plural):
    if plural in CLUSTER_SCOPED:
        return []
    if args.get("all_namespaces"):
        return ["--all-namespaces"]
    if not args.get("namespace"):
        raise ToolError(f"namespace is required for {plural} (or all_namespaces); nothing was run")
    return ["-n", args["namespace"]]


def t_get(r, a):
    plural, res = _kind(a)
    cmd = ["get", res] + ([a["name"]] if a.get("name") else []) + _scope(a, plural)
    if a.get("selector"):
        cmd += ["-l", a["selector"]]
    cmd += ["-o", a.get("output", "wide")]
    return r.kubectl(cmd)


def t_describe(r, a):
    plural, res = _kind(a)
    cmd = ["describe", res] + ([a["name"]] if a.get("name") else []) + _scope(a, plural)
    if a.get("selector"):
        cmd += ["-l", a["selector"]]
    return r.kubectl(cmd)


def t_logs(r, a):
    cmd = ["logs", "-n", a["namespace"], a["pod"], f"--tail={a.get('tail', 100)}"]
    if a.get("container"):
        cmd += ["-c", a["container"]]
    if a.get("previous"):
        cmd.append("--previous")
    if a.get("since_seconds"):
        cmd.append(f"--since={a['since_seconds']}s")
    return r.kubectl(cmd)


def t_events(r, a):
    if not a.get("all_namespaces") and not a.get("namespace"):
        raise ToolError("namespace is required (or all_namespaces); nothing was run")
    cmd = ["events"] + (["--all-namespaces"] if a.get("all_namespaces") else ["-n", a["namespace"]])
    if a.get("for_object"):
        cmd += ["--for", a["for_object"]]
    if a.get("types"):
        cmd += ["--types", a["types"]]
    return r.kubectl(cmd)


def t_topics(r, a):
    cmd = ["/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", r.bootstrap, "--describe"]
    if a.get("topic"):
        cmd += ["--topic", a["topic"]]
    for flag, opt in (("under_replicated", "--under-replicated-partitions"), ("unavailable", "--unavailable-partitions"),
                      ("at_min_isr", "--at-min-isr-partitions")):
        if a.get(flag):
            cmd.append(opt)
    return r.broker_exec(a, cmd)


def t_groups(r, a):
    cmd = ["/opt/kafka/bin/kafka-consumer-groups.sh", "--bootstrap-server", r.bootstrap, "--describe"]
    cmd += ["--group", a["group"]] if a.get("group") else ["--all-groups"]
    mode = a.get("mode", "offsets")
    if mode == "members":
        cmd += ["--members", "--verbose"]
    elif mode == "state":
        cmd.append("--state")
    return r.broker_exec(a, cmd)


def t_configs(r, a):
    cmd = ["/opt/kafka/bin/kafka-configs.sh", "--bootstrap-server", r.bootstrap, "--describe",
           "--entity-type", a["entity_type"]]
    if a.get("entity_name"):
        cmd += ["--entity-name", a["entity_name"]]
    if a["entity_type"] == "brokers" and a.get("entity_name"):
        cmd.append("--all")
    return r.broker_exec(a, cmd)


def _app_summary(app):
    md, spec, st = app.get("metadata", {}), app.get("spec", {}), app.get("status", {})
    out = {"name": md.get("name"), "namespace": md.get("namespace"), "source": spec.get("source") or spec.get("sources"),
           "destination": spec.get("destination"), "syncPolicy": spec.get("syncPolicy"),
           "sync": st.get("sync"), "health": st.get("health"), "conditions": st.get("conditions"),
           "operationState": {k: v for k, v in (st.get("operationState") or {}).items()
                              if k in ("phase", "message", "startedAt", "finishedAt")} or None,
           "resources": [{k: x.get(k) for k in ("kind", "namespace", "name", "status", "health")}
                         for x in st.get("resources") or []]}
    return {k: v for k, v in out.items() if v not in (None, [], {})}


def t_argocd(r, a):
    ns = a.get("namespace", "argocd")
    if not a.get("name"):
        return r.kubectl(["get", "applications.argoproj.io", "-n", ns, "-o",
                          "custom-columns=NAME:.metadata.name,SYNC:.status.sync.status,HEALTH:.status.health.status,"
                          "REVISION:.status.sync.revision,PATH:.spec.source.path,REPO:.spec.source.repoURL"])
    code, out = r.kubectl(["get", "applications.argoproj.io", a["name"], "-n", ns, "-o", "json"])
    if code != 0:
        return code, out
    try:
        return 0, json.dumps(_app_summary(json.loads(out)), indent=1)
    except Exception:  # noqa: BLE001 - a reply that is not the JSON object the server expects
        return 1, "could not read the Application (kubectl did not return a JSON object)"


HANDLERS = {"k8s_get": t_get, "k8s_describe": t_describe, "k8s_logs": t_logs, "k8s_events": t_events,
            "kafka_topics_describe": t_topics, "kafka_consumer_groups_describe": t_groups,
            "kafka_configs_describe": t_configs, "argocd_app_get": t_argocd}


def call_tool(runner, name, args):
    """Run one tool. Returns (is_error, text). Refuses unknown tools, schema errors and Secrets."""
    if name not in TOOL_BY_NAME:
        return True, f"unknown tool {name!r}"
    if not isinstance(args, dict):
        return True, "arguments must be an object"
    if str(args.get("kind", "")).lower() in ("secret", "secrets"):
        return True, "refused: Secrets are not available through these tools"
    errs = validate(args, TOOL_BY_NAME[name]["inputSchema"])
    if errs:
        return True, "invalid arguments: " + "; ".join(f"{p}: {m}" for _, p, m in errs)
    try:
        code, text = HANDLERS[name](runner, args)
    except ToolError as e:
        return True, str(e)
    except subprocess.TimeoutExpired:
        return True, f"timed out after {TIMEOUT_S} s"
    except Exception as e:  # noqa: BLE001 - the server survives any failure of one call
        return True, f"tool failed: {type(e).__name__}"
    text = redact(text)
    if len(text) > MAX_OUTPUT:
        cut = len(text) - MAX_OUTPUT
        text = (text[-MAX_OUTPUT:] if name == "k8s_logs" else text[:MAX_OUTPUT]) + f"\n[output truncated: {cut} characters left out]"
    return code != 0, text or "(no output)"


def handle(runner, msg):
    """One JSON-RPC message -> a response dict, or None for a notification."""
    mid, method, params = msg.get("id"), msg.get("method"), msg.get("params") or {}
    if mid is None:
        return None
    if method == "initialize":
        result = {"protocolVersion": PROTOCOL_VERSION, "capabilities": {"tools": {"listChanged": False}},
                  "serverInfo": SERVER_INFO}
    elif method == "ping":
        result = {}
    elif method == "tools/list":
        result = {"tools": TOOLS}
    elif method == "tools/call":
        err, text = call_tool(runner, params.get("name"), params.get("arguments") or {})
        result = {"content": [{"type": "text", "text": text}], "isError": err}
    else:
        return {"jsonrpc": "2.0", "id": mid, "error": {"code": -32601, "message": f"method not found: {method}"}}
    return {"jsonrpc": "2.0", "id": mid, "result": result}


def serve(runner, stdin=sys.stdin, stdout=sys.stdout):
    for line in stdin:
        line = line.strip()
        if not line:
            continue
        try:
            msg = json.loads(line)
        except Exception:  # noqa: BLE001
            resp = {"jsonrpc": "2.0", "id": None, "error": {"code": -32700, "message": "parse error"}}
        else:
            if not isinstance(msg, dict):
                resp = {"jsonrpc": "2.0", "id": None, "error": {"code": -32600, "message": "invalid request"}}
            else:
                try:
                    resp = handle(runner, msg)
                except Exception as e:  # noqa: BLE001 - the server survives a message it cannot handle
                    resp = {"jsonrpc": "2.0", "id": msg.get("id"),
                            "error": {"code": -32603, "message": f"internal error: {type(e).__name__}"}}
        if resp is not None:
            stdout.write(json.dumps(resp) + "\n")
            stdout.flush()


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--kubeconfig", required=True,
                    help="kubeconfig file (required; the server never uses the default kubeconfig or its current context)")
    ap.add_argument("--context", required=True, help="kubeconfig context (required)")
    ap.add_argument("--expect-context", help="the context name this server must be given and the kubeconfig's "
                    f"current-context must equal (default {kubectx.EXPECTED_CONTEXT})")
    ap.add_argument("--kafka-bootstrap", default="localhost:9092",
                    help="bootstrap address the Kafka tools use inside the broker pod (default localhost:9092)")
    ap.add_argument("--no-current-check", action="store_true",
                    help="do not require the kubeconfig's current-context to equal --context (diagnose on a user's "
                    "own kubeconfig; the context must still exist). The harness's own file keeps the check.")
    a = ap.parse_args(argv)
    if not os.path.isfile(a.kubeconfig):
        ap.error(f"--kubeconfig {a.kubeconfig}: no such file")
    expected = a.expect_context or kubectx.EXPECTED_CONTEXT
    try:
        if a.context != expected:
            raise kubectx.ContextError(f"--context is {a.context}, expected {expected}")
        if a.no_current_check:
            kubectx.check_context_exists(a.kubeconfig, a.context)
        else:
            kubectx.check_harness_context(a.kubeconfig, expected)
    except kubectx.ContextError as e:
        print(f"k8s_server: {e}", file=sys.stderr)
        sys.exit(2)
    serve(Runner(a.context, os.path.abspath(a.kubeconfig), a.kafka_bootstrap))


if __name__ == "__main__":
    main()
