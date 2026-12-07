#!/usr/bin/env python3
"""G4 disjointness check: G4 tool scenarios against earlier sets and against each other (freeze 2.4, option A).

Each scenario becomes a tuple (cause set, resource kind, mechanism, field paths). A G4 draft collides with a
reference, or with another G4 draft, when all four of these hold:
  1. cause           the draft's cause_id is in the reference's cause set (a fixed keyword table over causal.yaml's
                     ids, applied to the reference's cause text); an unmapped reference cause matches any cause
  2. resource kind   both lowercased and mapped through KIND_ALIASES to the plural form; the reference's kinds come
                     from the fault table, or from the fault script when the table has no entry; an unknown kind matches any kind
  3. mechanism       one value of the fixed enum in the tables file; the draft's comes from inject (the kubectl verb
                     and what it patches or applies) united with injection_params; the reference's comes from the
                     fault table, or from the fault script when the table has no entry; an unknown mechanism matches any mechanism
  4. field paths     the set of field paths the injection changes (names, numbers, instance ids ignored); two sets
                     collide when they share a path or when either is unknown
Within G4 every pair is compared on the same tuple with exact equality (unknown still matches anything: fail-closed);
of a colliding pair the later draft (file order) is flagged.

Usage:
  g4_disjoint.py CONFIG.json     run the check
  g4_disjoint.py --fields FILE   print only the schema of a .jsonl, .json (array) or .enc file

Config (JSON):
  g4:         {scenarios, keys}                       tool_scenario and tool_key files (sealed_io schemas), plain or .enc
  references: [{name, path, schema: "t1" | "dev", root?}]
                                                      t1: mcp_harness/scenarios.jsonl rows (inject, reference_cause, kind);
                                                      dev: mcp_harness/m9_dev/scenarios.json (fault, expected_cause)
                                                      root: directory relative fault-script paths resolve against
                                                      (default: the repository root, the parent of scripts/)
  tables:     path of g4_disjoint_tables.json (its sha256 is printed)

On a fault-table miss, kinds, mechanisms and field paths are read from the row's fault script (text only, never
executed): the inject branch of that variant, helpers it calls, and shell files it sources. Anything that cannot
be classified leaves those components unknown. No script name, path, token or cause text is printed.

Output (stdout only): the tables' sha256; per reference set a counts line (rows read, rows with an unmapped cause, kind,
mechanism or field paths, G4 drafts flagged); one G4 line (drafts, unmapped components, pairs, flagged); then one line
per flagged draft: its id and the name of the set. No reference id, script name, cause text or value is printed.
Exit 0 nothing flagged, 1 something flagged, 2 input error (the message names only the file, the line and the field).
Plain text of .enc inputs lives in memory only.
"""
import fnmatch
import hashlib
import json
import os
import re
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parent))

from g2_disjoint import InputError, numbered, tname  # noqa: E402
from kafka_sre_rag.tools.k8s_server import KIND_ALIASES  # noqa: E402

# kubectl flags that take a value in the next token when written without "="
VALUE_FLAGS = {"-n", "--namespace", "--context", "--kubeconfig", "-c", "--container", "-l", "--selector", "-p",
               "--patch", "--type", "-f", "--filename", "--replicas", "-o", "--output", "--timeout", "--for",
               "-s", "--server", "--field-manager", "--requests", "--limits", "-e", "--env", "--from-literal"}
AUX_VERBS = {"get", "describe", "logs", "wait", "rollout", "top", "events", "version", "api-resources", "config",
             "explain", "diff", "cluster-info", "auth", "uncordon"}
DROP_PATHS = {"apiVersion", "kind", "metadata", "metadata.name", "metadata.namespace", "metadata.generateName"}
# a path is cut after one of these (free-form maps and lists of named things); "data" only at the top
CUT_AFTER = {"env", "labels", "annotations", "matchLabels", "jvmOptions"}
TOP_CUT = {"data": "data", "stringData": "data"}
FILL_TOKENS = ("dd if=", "fallocate", "truncate ", "head -c", "yes |")
NET_TOKENS = ("iptables", "tc qdisc", "nft ", "nc -l")
DELETE_PATH = "metadata.deletionTimestamp"


# ------------------------------------------------------------------ tables

def load_tables(path, cfg):
    try:
        blob = Path(path).read_bytes()
        t = json.loads(blob.decode("utf-8"))
    except (OSError, UnicodeDecodeError):
        raise InputError(cfg, None, "tables") from None
    except ValueError:
        raise InputError(path, None, "json") from None
    for k in ("mechanisms", "mechanism_priority", "mechanism_compat", "extra_kind_aliases", "cause_keywords",
              "faults"):
        if k not in t:
            raise InputError(path, None, k)
    enum = set(t["mechanisms"])
    if set(t["mechanism_priority"]) != enum:
        raise InputError(path, None, "mechanism_priority")
    for i, e in t["faults"].items():
        if not (isinstance(e, dict) and set(e) == {"kinds", "mechanisms", "paths"}
                and all(isinstance(e[k], list) and e[k] for k in e)
                and set(e["mechanisms"]) <= enum):
            raise InputError(path, None, "faults")
    t["_sha"] = hashlib.sha256(blob).hexdigest()
    t["_compat"] = {frozenset(p) for p in t["mechanism_compat"]}
    return t


def to_plural(kind, tables):
    """A kind as written (any case, singular, plural, alias) -> the plural form, or None when unknown."""
    if not isinstance(kind, str) or not kind.strip():
        return None
    k = kind.strip().lower()
    if k in KIND_ALIASES:
        return KIND_ALIASES[k]
    return tables["extra_kind_aliases"].get(k)


# ------------------------------------------------------------------ field paths

def norm_path(keys):
    """Keys of one leaf -> a normalised dotted path, or None when the path is boilerplate."""
    out = []
    for k in keys:
        k = str(k)
        if not k or k.isdigit():
            continue
        out.append(k)
        if k in CUT_AFTER:
            break
    if out and out[0] in TOP_CUT:
        out = [TOP_CUT[out[0]]]
    p = ".".join(out)
    return None if not p or p in DROP_PATHS else p


def tree_paths(obj, prefix=()):
    """Leaf paths of a merge patch or a manifest object (lists and scalars are leaves)."""
    if isinstance(obj, dict) and obj:
        res = set()
        for k, v in obj.items():
            res |= tree_paths(v, prefix + (k,))
        return res
    p = norm_path(prefix)
    return {p} if p else set()


def json_patch_paths(ops):
    res = set()
    for op in ops:
        path = op.get("path") if isinstance(op, dict) else None
        if not isinstance(path, str):
            return None
        keys = [s.replace("~1", "/").replace("~0", "~") for s in path.split("/") if s != ""]
        p = norm_path(keys)
        if p:
            res.add(p)
    return res


_KEY = re.compile(r"""^("[^"]*"|'[^']*'|[^\s#{}\[\],"'][^:]*?):(?:\s+(.*))?$""")
_FLOWKEY = re.compile(r"""([A-Za-z0-9_./\-]+)\s*:""")


def yaml_docs(text):
    """Minimal block-YAML reader for manifests -> list of (kind or None, set of leaf paths). JSON is accepted too."""
    try:
        obj = json.loads(text)
        objs = obj if isinstance(obj, list) else [obj]
        return [(o.get("kind"), tree_paths(o)) for o in objs if isinstance(o, dict)]
    except ValueError:
        pass
    docs, cur = [], []
    for line in text.splitlines():
        if line.strip() == "---":
            docs.append(cur)
            cur = []
        else:
            cur.append(line)
    docs.append(cur)
    out = []
    for lines in docs:
        stack, paths, kind, skip = [], set(), None, None
        for raw in lines:
            if not raw.strip() or raw.lstrip().startswith("#"):
                continue
            line = re.sub(r"\s+#.*$", "", raw) if "'" not in raw and '"' not in raw else raw
            indent = len(line) - len(line.lstrip())
            if skip is not None:
                if indent > skip:
                    continue
                skip = None
            content = line.strip()
            while content.startswith("- ") or content == "-":
                indent += 2
                content = content[1:].lstrip()
            m = _KEY.match(content)
            if not m:
                continue
            key = m.group(1).strip("\"'")
            rest = (m.group(2) or "").strip()
            while stack and stack[-1][0] >= indent:
                stack.pop()
            keys = [k for _, k in stack] + [key]
            if len(keys) == 1 and key == "kind" and rest:
                kind = rest.strip("\"'")
            if rest in ("|", "|-", "|+", ">", ">-", ">+"):
                skip = indent
            if rest:
                if rest.startswith("{"):
                    for fk in _FLOWKEY.findall(rest):
                        p = norm_path(keys + [fk])
                        if p:
                            paths.add(p)
                else:
                    p = norm_path(keys)
                    if p:
                        paths.add(p)
            else:
                stack.append((indent, key))
        out.append((kind, paths))
    return out


# ------------------------------------------------------------------ the draft's mechanism and field paths

def split_args(args):
    """-> (positionals, flags, command after "--")."""
    args = list(args)
    if args and args[0] == "kubectl":
        args = args[1:]
    pos, flags, cmd, i = [], {}, [], 0
    while i < len(args):
        a = args[i]
        if a == "--":
            cmd = args[i + 1:]
            break
        if a.startswith("--") and "=" in a:
            k, v = a.split("=", 1)
            flags[k] = v
        elif a in VALUE_FLAGS:
            flags[a] = args[i + 1] if i + 1 < len(args) else ""
            i += 1
        elif a.startswith("-") and len(a) > 1:
            flags.setdefault(a, "")
        else:
            pos.append(a)
        i += 1
    return pos, flags, cmd


def res_kind(token):
    if not token:
        return None
    return token.split("/")[0].split(".")[0].lower()


def patch_info(flags):
    """-> (paths or None, scale value or None) of a kubectl patch."""
    raw = flags.get("-p", flags.get("--patch"))
    if raw is None:
        return None, None
    try:
        obj = json.loads(raw)
    except ValueError:
        return None, None
    if isinstance(obj, list):
        return json_patch_paths(obj), None
    if not isinstance(obj, dict):
        return None, None
    spec = obj.get("spec")
    rep = spec.get("replicas") if isinstance(spec, dict) else None
    return tree_paths(obj), rep


def step_info(step):
    """One inject step -> (mechanism or None, paths set or None) or None for a step that changes nothing."""
    pos, flags, cmd = split_args(step["kubectl"])
    if not pos:
        return ("?", None)
    verb = pos[0]
    if verb in AUX_VERBS:
        return None
    kind = res_kind(pos[1]) if len(pos) > 1 else None
    if verb == "scale":
        v = flags.get("--replicas")
        return ("scale_to_zero" if v == "0" else "scale", {"spec.replicas"})
    if verb == "delete":
        return ("delete_pod" if kind in ("pod", "pods", "po") else "delete_resource", {DELETE_PATH})
    if verb in ("cordon", "drain", "taint"):
        p = {"spec.taints"} if verb == "taint" else {"spec.unschedulable"}
        return ("cordon_node", p | ({DELETE_PATH} if verb == "drain" else set()))
    if verb == "label":
        return ("label_change", {"metadata.labels"})
    if verb == "annotate":
        return ("annotate", {"metadata.annotations"})
    if verb == "set":
        sub = pos[1] if len(pos) > 1 else ""
        base = "spec.template.spec.containers"
        if sub == "env":
            return ("set_env", {base + ".env"})
        if sub == "resources":
            ps = set()
            for fl in ("--requests", "--limits"):
                for part in flags.get(fl, "").split(","):
                    if "=" in part:
                        ps.add(f"{base}.resources.{fl[2:]}.{part.split('=')[0]}")
            return ("set_resources", ps or {base + ".resources"})
        return ("patch_field", {f"{base}.{sub}"} if sub else None)
    if verb == "patch":
        paths, rep = patch_info(flags)
        if kind in ("secret", "secrets"):
            return ("replace_secret_data", paths if paths else {"data"})
        if paths is None:
            return ("patch_field", None)
        if paths == {"spec.replicas"} and isinstance(rep, int) and not isinstance(rep, bool):
            return ("scale_to_zero" if rep == 0 else "scale", paths)
        if any(p.startswith("metadata.ownerReferences") for p in paths):
            return ("remove_ownerref", paths)
        if paths and all(p.startswith("metadata.labels") for p in paths):
            return ("label_change", paths)
        if paths and all(p.startswith("metadata.annotations") for p in paths):
            return ("annotate", paths)
        return ("patch_field", paths)
    if verb in ("apply", "create", "replace"):
        stdin = step.get("stdin")
        target = flags.get("-f", flags.get("--filename"))
        if target == "-" and isinstance(stdin, str) and stdin.strip():
            docs = yaml_docs(stdin)
            kinds = {(k or "").lower() for k, _ in docs}
            paths = set().union(*[p for _, p in docs]) if docs else set()
            if "secret" in kinds:
                return ("replace_secret_data", paths or {"data"})
            if "networkpolicy" in kinds:
                return ("network_block", paths or None)
            return ("apply_manifest", paths or None)
        if kind in ("secret", "secrets"):
            return ("replace_secret_data", {"data"})
        return ("apply_manifest", None)
    if verb == "edit":
        return ("patch_field", None)
    if verb == "exec":
        text = " ".join(cmd)
        stdin = step.get("stdin")
        if "git " in text or "/repos/" in text:
            paths = None
            if isinstance(stdin, str) and stdin.strip():
                docs = yaml_docs(stdin)
                paths = set().union(*[p for _, p in docs]) if docs else None
            return ("git_commit", paths or None)
        if any(t in text for t in FILL_TOKENS):
            return ("fill_volume", {"volume.content"})
        if any(t in text for t in NET_TOKENS):
            return ("network_block", {"network.rules"})
        cfg = re.findall(r"--add-config\s+([A-Za-z0-9_.\-]+)=", text)
        return ("exec_in_pod", {f"broker.config.{c}" for c in cfg} or None)
    return ("?", None)


def param_hints(params, tables):
    """injection_params -> (mechanism hints, path hints). Any key names may be used; only fixed forms are read."""
    enum = set(tables["mechanisms"])
    mechs, paths = set(), set()
    mech_keys = {"mechanism", "verb", "action", "operation", "kind_of_fault"}
    path_keys = {"field", "fields", "field_path", "field_paths", "path", "paths", "patch_path", "patch_paths"}
    tree_keys = {"patch", "merge_patch", "manifest", "spec_patch"}
    pathlike = re.compile(r"^(spec|metadata|data|stringData|status)(\.[\w\-/]+)+$|^(data|stringData)$")

    def as_path(s):
        return norm_path([k for k in (s.split("/") if s.startswith("/") else s.split(".")) if k])

    def walk(v, key=None):
        if isinstance(v, dict):
            if key and key.lower() in tree_keys:
                paths.update(tree_paths(v))
                return
            for k, sub in v.items():
                walk(sub, str(k))
        elif isinstance(v, list):
            for sub in v:
                walk(sub, key)
        elif isinstance(v, str):
            lk = (key or "").lower()
            if lk in mech_keys:
                m = v.strip().lower().replace("-", "_")
                if m in enum:
                    mechs.add(m)
            if lk in path_keys or pathlike.match(v):
                p = as_path(v)
                if p:
                    paths.add(p)

    walk(params)
    return mechs, paths


def derive(steps, params, resource_kind, cause_id, tables):
    """-> {cause, kind, mechanism, paths} of a G4 draft; kind, mechanism and paths are None when unknown."""
    mechs, paths, unknown_paths = set(), set(), False
    for st in steps:
        info = step_info(st)
        if info is None:
            continue
        m, p = info
        if m != "?":
            mechs.add(m)
        if p is None:
            unknown_paths = True
        else:
            paths |= p
    hm, hp = param_hints(params, tables)
    mechs |= hm
    paths |= hp
    mech = next((m for m in tables["mechanism_priority"] if m in mechs), None)
    return {"cause": cause_id, "kind": to_plural(resource_kind, tables), "mechanism": mech,
            "paths": None if not paths or (unknown_paths and not hp) else frozenset(paths)}


# ------------------------------------------------------------------ the references

def ref_cause_set(text, tables):
    if not isinstance(text, str) or not text.strip():
        return None
    t = " ".join(text.lower().replace("_", " ").split())
    ids = {i for i, kws in tables["cause_keywords"].items() if any(kw in t for kw in kws)}
    return frozenset(ids) or None


def script_variant(row, schema):
    """-> the fault table key 'script:variant' of a reference row, or None."""
    if schema == "t1":
        inj = row.get("inject")
        m = re.search(r"([A-Za-z0-9_\-]+)\.sh\s+inject\s+([A-Za-z0-9_\-]+)", inj) if isinstance(inj, str) else None
        return f"{m.group(1)}:{m.group(2)}" if m else None
    f = row.get("fault")
    if isinstance(f, dict) and isinstance(f.get("script"), str) and isinstance(f.get("variant"), str):
        return f"{Path(f['script']).stem}:{f['variant']}"
    return None


# ------------------------------------------------------------------ fault-script fallback
# Text only: the inject branch of one variant, the shell functions it calls, and files it sources.
# An inject branch that is missing, empty, or not fully classified stays unknown (fail-closed).

_BLANK = {"kinds": None, "mechanisms": None, "paths": None}
_SCRIPT_RE = re.compile(r"(\S+\.sh)\s+inject\s+([A-Za-z0-9_\-]+)")
_MAX_SOURCE_UP = 4
_MAX_STACK = 8
_MAX_FOR = 256
_AUX = {
    "echo", "printf", "true", "false", "test", "[", ":", "sleep", "wait", "read", "break", "continue",
    "head", "tail", "cat", "grep", "egrep", "fgrep", "awk", "tr", "cut", "sort", "uniq", "wc", "date", "seq",
    "basename", "dirname", "pwd", "cd", "export", "set", "unset", "shift", "return", "exit", "local",
    "declare", "typeset", "readonly", "getent", "command", "builtin", "alias", "unalias", "type", "let",
}
_MISSING = object()
_UNK = object()


class _Unmapped(Exception):
    pass


class _ParseError(Exception):
    pass


def _row_script(row, schema):
    """-> (path relative to root, variant) named by a reference row, or (None, None)."""
    if schema == "t1":
        inj = row.get("inject")
        m = _SCRIPT_RE.search(inj) if isinstance(inj, str) else None
        return (m.group(1), m.group(2)) if m else (None, None)
    fault = row.get("fault")
    if isinstance(fault, dict) and isinstance(fault.get("script"), str) and isinstance(fault.get("variant"), str):
        return fault["script"], fault["variant"]
    return None, None


def _assign_split(frags):
    """A word that is NAME=value -> (name, value frags), else None."""
    if not frags or frags[0][0] != "L" or "=" not in frags[0][1]:
        return None
    name, rest = frags[0][1].split("=", 1)
    if not re.match(r"^[A-Za-z_][A-Za-z0-9_]*$", name):
        return None
    val = []
    if rest:
        val.append(("L", rest))
    val.extend(frags[1:])
    return name, tuple(val)


class _Lexer:
    """A small bash lexer: words, expansions, redirects and heredocs. Not an executor."""

    def __init__(self, text):
        self.s = text
        self.n = len(text)
        self.i = 0

    def tokens(self):
        out, pending = [], []
        while self.i < self.n:
            prev = self.i
            self._skip_ws_comment()
            if self.i >= self.n:
                break
            c = self.s[self.i]
            if c == "\n":
                self.i += 1
                self._fill_heredocs(pending)
                out.append(("nl",))
            elif c == "\\" and self.i + 1 < self.n and self.s[self.i + 1] == "\n":
                self.i += 2
            elif self._starts_redir():
                out.append(self._read_redir(pending))
            elif c == "!" and not self.s.startswith("!=", self.i):
                if self.i + 1 < self.n and self.s[self.i + 1] == "(":
                    frags, _quoted = self._read_word()
                    out.append(("word", frags))
                else:
                    self.i += 1
                    out.append(("op", "!"))
            elif c in "();&|{}":
                out.append(self._read_op())
            else:
                frags, _quoted = self._read_word()
                out.append(("word", frags))
            if self.i == prev:
                raise _ParseError("stuck")
        self._fill_heredocs(pending)
        return out

    def _skip_ws_comment(self):
        while self.i < self.n:
            if self.s[self.i] in " \t":
                self.i += 1
            elif self.s[self.i] == "#":
                while self.i < self.n and self.s[self.i] != "\n":
                    self.i += 1
            else:
                break

    def _starts_redir(self):
        j = self.i
        if self.s[j].isdigit():
            while j < self.n and self.s[j].isdigit():
                j += 1
            return j < self.n and self.s[j] in "<>"
        return self.s[j] in "<>"

    def _read_op(self):
        two = self.s[self.i:self.i + 2]
        if two in ("&&", "||", ";;"):
            self.i += 2
            return ("op", two)
        if two == "|&":
            self.i += 2
            return ("op", "|")
        if two == "((":
            self.i += 2
            return ("arith", self._scan_arith())
        ch = self.s[self.i]
        self.i += 1
        return ("op", ch)

    def _read_redir(self, pending):
        fd = None
        if self.s[self.i].isdigit():
            fd = 0
            while self.i < self.n and self.s[self.i].isdigit():
                fd = fd * 10 + int(self.s[self.i])
                self.i += 1
        c = self.s[self.i]
        self.i += 1
        if c == ">":
            if self.i < self.n and self.s[self.i] == ">":
                self.i += 1
                return ("redir", ">>", 1 if fd is None else fd)
            if self.i < self.n and self.s[self.i] == "&":
                self.i += 1
                return ("redir", ">&", 1 if fd is None else fd)
            if self.i < self.n and self.s[self.i] == "|":
                self.i += 1
            return ("redir", ">", 1 if fd is None else fd)
        if self.i < self.n and self.s[self.i] == "<":
            self.i += 1
            if self.i < self.n and self.s[self.i] == "<":
                self.i += 1
                return ("redir", "<<<", 0 if fd is None else fd)
            strip = False
            if self.i < self.n and self.s[self.i] == "-":
                self.i += 1
                strip = True
            while self.i < self.n and self.s[self.i] in " \t":
                self.i += 1
            frags, quoted = self._read_word()
            delim = "".join(f[1] for f in frags if f[0] == "L")
            tok = {"body": None, "quoted": quoted, "strip": strip, "delim": delim}
            pending.append(tok)
            return ("hdoc", tok)
        if self.i < self.n and self.s[self.i] == "&":
            self.i += 1
            return ("redir", "<&", 0 if fd is None else fd)
        return ("redir", "<", 0 if fd is None else fd)

    def _fill_heredocs(self, pending):
        while pending:
            tok = pending.pop(0)
            tok["body"] = self._heredoc_body(tok["delim"], tok["strip"])

    def _heredoc_body(self, delim, strip):
        lines = []
        while self.i < self.n:
            j = self.s.find("\n", self.i)
            if j < 0:
                line, self.i, more = self.s[self.i:], self.n, False
            else:
                line, self.i, more = self.s[self.i:j], j + 1, True
            raw = line.lstrip("\t") if strip else line
            if raw == delim:
                break
            lines.append(raw)
            if not more:
                break
        return "\n".join(lines) + ("\n" if lines else "")

    def _read_word(self):
        frags, quoted = [], False
        while self.i < self.n:
            c = self.s[self.i]
            if c in " \t\n":
                break
            if c == "\\" and self.i + 1 < self.n and self.s[self.i + 1] == "\n":
                self.i += 2
                continue
            if c == "\\" and self.i + 1 < self.n:
                frags.append(("L", self.s[self.i + 1]))
                self.i += 2
                quoted = True
                continue
            if c == "'":
                quoted = True
                self.i += 1
                j = self.s.find("'", self.i)
                if j < 0:
                    raise _ParseError("quote")
                frags.append(("L", self.s[self.i:j]))
                self.i = j + 1
                continue
            if c == '"':
                quoted = True
                self.i += 1
                frags.extend(self._read_dquote())
                continue
            if c == "$":
                frags.append(self._read_dollar(True))
                continue
            if c == "`":
                frags.append(self._read_backtick(True))
                continue
            if c == "#" and not frags:
                break
            if c == "!" and self.i + 1 < self.n and self.s[self.i + 1] == "(":
                self.i += 1
                frags.append(("L", "!" + self._read_extglob()))
                continue
            if c == "!" and not self.s.startswith("!=", self.i):
                break
            if c == "(" and self._extglob_ready(frags):
                frags.append(("L", self._read_extglob()))
                continue
            if c in "(){};&|<>":
                break
            j = self.i
            while j < self.n and self.s[j] not in " \t\n\\'\"$`(){};&|<>":
                if self.s[j] == "!" and not self.s.startswith("!=", j):
                    break
                if self.s[j] == "#" and j == self.i and not frags:
                    break
                j += 1
            if j == self.i:
                break
            frags.append(("L", self.s[self.i:j]))
            self.i = j
        if not frags:
            raise _ParseError("word")
        return tuple(frags), quoted

    def _extglob_ready(self, frags):
        if not frags or frags[-1][0] != "L" or not frags[-1][1]:
            return False
        return frags[-1][1][-1] in "@+*?!"

    def _read_extglob(self):
        """Balanced extglob group starting at the opening paren."""
        start, depth = self.i, 0
        while self.i < self.n:
            c = self.s[self.i]
            if c == "\\" and self.i + 1 < self.n:
                self.i += 2
                continue
            if c in "'\"":
                q = c
                self.i += 1
                while self.i < self.n and self.s[self.i] != q:
                    if q == '"' and self.s[self.i] == "\\" and self.i + 1 < self.n:
                        self.i += 2
                    else:
                        self.i += 1
                if self.i >= self.n:
                    raise _ParseError("quote")
                self.i += 1
                continue
            if c == "(":
                depth += 1
            elif c == ")":
                depth -= 1
                self.i += 1
                if depth == 0:
                    return self.s[start:self.i]
                continue
            self.i += 1
        raise _ParseError("extglob")

    def _read_dquote(self):
        frags = []
        while self.i < self.n:
            c = self.s[self.i]
            if c == '"':
                self.i += 1
                return frags
            if c == "\\":
                if self.i + 1 >= self.n:
                    break
                nxt = self.s[self.i + 1]
                self.i += 2
                if nxt == "\n":
                    continue
                frags.append(("L", nxt if nxt in "$`\"\\" else "\\" + nxt))
                continue
            if c == "$":
                frags.append(self._read_dollar(False))
                continue
            if c == "`":
                frags.append(self._read_backtick(False))
                continue
            frags.append(("L", c))
            self.i += 1
        raise _ParseError("dquote")

    def _read_dollar(self, split):
        self.i += 1
        if self.i >= self.n:
            return ("L", "$")
        c = self.s[self.i]
        if c == "(":
            if self.i + 1 < self.n and self.s[self.i + 1] == "(":
                self.i += 2
                return ("M", self._scan_arith(), split)
            self.i += 1
            return ("C", self._scan_balanced(")"), split)
        if c == "[":
            self.i += 1
            return ("M", self._scan_bracket())
        if c == "{":
            self.i += 1
            return self._read_brace(split)
        if c.isdigit():
            n = 0
            while self.i < self.n and self.s[self.i].isdigit():
                n = n * 10 + int(self.s[self.i])
                self.i += 1
            return ("N", n, split)
        if c in "@*#?-$!":
            self.i += 1
            return ("S", c, split)
        if c.isalpha() or c == "_":
            return ("V", self._read_name(), split)
        return ("L", "$")

    def _read_backtick(self, split):
        self.i += 1
        start = self.i
        while self.i < self.n and self.s[self.i] != "`":
            if self.s[self.i] == "\\" and self.i + 1 < self.n:
                self.i += 2
            else:
                self.i += 1
        body = self.s[start:self.i]
        if self.i < self.n:
            self.i += 1
        return ("C", body, split)

    def _read_name(self):
        j = self.i
        while j < self.n and (self.s[j].isalnum() or self.s[j] == "_"):
            j += 1
        if j == self.i:
            raise _ParseError("name")
        name = self.s[self.i:j]
        self.i = j
        return name

    def _param_start(self, j):
        if j >= self.n:
            return False
        c = self.s[j]
        return c.isalnum() or c == "_" or c in "@*#?-$!"

    def _read_param(self):
        if self.i >= self.n:
            raise _ParseError("brace")
        if self.s[self.i].isdigit():
            n = 0
            while self.i < self.n and self.s[self.i].isdigit():
                n = n * 10 + int(self.s[self.i])
                self.i += 1
            return ("N", n)
        if self.s[self.i] in "@*#?-$!":
            ch = self.s[self.i]
            self.i += 1
            return ("S", ch)
        name = self._read_name()
        if self.i < self.n and self.s[self.i] == "[":
            self.i += 1
            frags, end = self._read_operand("]")
            if end != "]":
                raise _ParseError("brace")
            self.i += 1
            if len(frags) == 1 and frags[0][0] == "L" and frags[0][1] in ("@", "*"):
                return ("A", name, frags[0][1])
            return ("I", name, tuple(frags))
        return ("V", name)

    def _bare(self, base, split):
        kind = base[0]
        if kind == "V":
            return ("V", base[1], split)
        if kind == "N":
            return ("N", base[1], split)
        if kind == "S":
            return ("S", base[1], split)
        if kind == "A":
            return ("A", base[1], base[2], split)
        return base

    def _read_brace(self, split):
        if self.i >= self.n:
            raise _ParseError("brace")
        indirect = False
        if self.s[self.i] == "!" and self._param_start(self.i + 1):
            indirect = True
            self.i += 1
        if not indirect and self.s[self.i] == "#":
            save = self.i
            self.i += 1
            if self._param_start(self.i):
                base = self._read_param()
                if self.i < self.n and self.s[self.i] == "}":
                    self.i += 1
                    return ("Len", base)
            self.i = save
        if not self._param_start(self.i):
            raise _ParseError("brace")
        base = self._read_param()
        if indirect and base[0] == "V" and self.i + 1 < self.n and self.s[self.i] in "*@" and self.s[self.i + 1] == "}":
            star = self.s[self.i]
            self.i += 2
            return ("Prefs", base[1], star, split)
        if indirect and base[0] == "A" and self.i < self.n and self.s[self.i] == "}":
            self.i += 1
            return ("Keys", base[1], base[2], split)
        if indirect:
            base = ("Ind", base)
        op = self._brace_op()
        if op is None:
            if self.i >= self.n or self.s[self.i] != "}":
                raise _ParseError("brace")
            self.i += 1
            if base[0] == "Ind":
                return ("Ind", base[1], split)
            return self._bare(base, split)
        if op == "@":
            word, end = self._read_operand("}")
            if end != "}":
                raise _ParseError("brace")
            self.i += 1
            if not word:
                raise _ParseError("brace")
            return ("At", base, tuple(word), split)
        if op == ":":
            off, end = self._read_operand(":}")
            if end == ":" and not off:
                raise _ParseError("brace")
            if not off and end == "}":
                raise _ParseError("brace")
            leng = None
            if end == ":":
                self.i += 1
                leng, end = self._read_operand("}")
                if end != "}":
                    raise _ParseError("brace")
            self.i += 1
            return ("Sub", base, tuple(off), None if leng is None else tuple(leng), split)
        if op in ("/", "//", "/#", "/%"):
            pat, end = self._read_operand("/}")
            rep = ()
            if end == "/":
                self.i += 1
                rep, end = self._read_operand("}")
            if end != "}":
                raise _ParseError("brace")
            self.i += 1
            return ("Rep", base, op, tuple(pat), tuple(rep), split)
        word, end = self._read_operand("}")
        if end != "}":
            raise _ParseError("brace")
        self.i += 1
        if op in ("#", "##", "%", "%%"):
            return ("Pat", base, op, tuple(word), split)
        if op in ("^", "^^", ",", ",,"):
            return ("Case", base, op, tuple(word), split)
        if op in (":-", ":+", ":=", ":?", "-", "+", "=", "?"):
            return ("Def", base, op, tuple(word), split)
        raise _ParseError("brace")

    def _brace_op(self):
        two = ("//", "/#", "/%", ":-", ":+", ":=", ":?", "##", "%%", "^^", ",,")
        for op in two:
            if self.s.startswith(op, self.i):
                self.i += len(op)
                return op
        if self.i < self.n and self.s[self.i] in "#%/^,@:-+?=":
            op = self.s[self.i]
            self.i += 1
            return op
        return None

    def _read_operand(self, enders):
        """Fragments up to an unnested ender. The ender is not consumed."""
        frags, depth = [], 0
        while self.i < self.n:
            c = self.s[self.i]
            if c == "\\" and self.i + 1 < self.n:
                frags.append(("L", self.s[self.i + 1]))
                self.i += 2
                continue
            if c == "'":
                self.i += 1
                j = self.s.find("'", self.i)
                if j < 0:
                    raise _ParseError("quote")
                frags.append(("L", self.s[self.i:j]))
                self.i = j + 1
                continue
            if c == '"':
                self.i += 1
                frags.extend(self._read_dquote())
                continue
            if c == "$":
                frags.append(self._read_dollar(False))
                continue
            if c == "`":
                frags.append(self._read_backtick(False))
                continue
            if c == "(":
                depth += 1
                frags.append(("L", c))
                self.i += 1
                continue
            if c == ")" and depth:
                depth -= 1
                frags.append(("L", c))
                self.i += 1
                continue
            if depth == 0 and c in enders:
                return frags, c
            frags.append(("L", c))
            self.i += 1
        raise _ParseError("brace")

    def _scan_balanced(self, end):
        """Raw text of $(...) starting just after the opening paren. Quotes hide parens."""
        start, depth, sq, dq = self.i, 1, False, False
        while self.i < self.n and depth:
            c = self.s[self.i]
            if sq:
                sq = c != "'"
                self.i += 1
                continue
            if dq:
                if c == "\\" and self.i + 1 < self.n:
                    self.i += 2
                    continue
                if c == '"':
                    dq = False
                self.i += 1
                continue
            if c == "'":
                sq = True
            elif c == '"':
                dq = True
            elif c == "\\":
                self.i += 2
                continue
            elif c == "(":
                depth += 1
            elif c == end:
                depth -= 1
                if depth == 0:
                    body = self.s[start:self.i]
                    self.i += 1
                    return body
            self.i += 1
        raise _ParseError("nest")

    def _scan_arith(self):
        start, depth = self.i, 0
        while self.i + 1 < self.n:
            if self.s[self.i:self.i + 2] == "))" and depth == 0:
                body = self.s[start:self.i]
                self.i += 2
                return body
            if self.s[self.i] == "(":
                depth += 1
            elif self.s[self.i] == ")":
                depth -= 1
            self.i += 1
        raise _ParseError("arith")

    def _scan_bracket(self):
        """Raw text of $[...] starting just after the opening bracket."""
        start, depth = self.i, 0
        while self.i < self.n:
            c = self.s[self.i]
            if c == "\\" and self.i + 1 < self.n:
                self.i += 2
                continue
            if c == "[":
                depth += 1
            elif c == "]":
                if depth == 0:
                    body = self.s[start:self.i]
                    self.i += 1
                    return body
                depth -= 1
            self.i += 1
        raise _ParseError("arith")


class _Parser:
    def __init__(self, toks):
        self.t = toks
        self.i = 0
        self.n = len(toks)

    def parse(self):
        stmts = self._stmts((), ())
        self._skip_nl()
        if self.i < self.n:
            raise _ParseError("trail")
        return stmts

    def _eof(self):
        return self.i >= self.n

    def _peek(self):
        return None if self._eof() else self.t[self.i]

    def _skip_nl(self):
        while not self._eof() and self.t[self.i][0] == "nl":
            self.i += 1

    def _word_text(self, tok=None):
        tok = self._peek() if tok is None else tok
        if not tok or tok[0] != "word":
            return None
        fr = tok[1]
        if len(fr) == 1 and fr[0][0] == "L":
            return fr[0][1]
        return None

    def _op(self):
        tok = self._peek()
        return tok[1] if tok and tok[0] == "op" else None

    def _take(self):
        tok = self.t[self.i]
        self.i += 1
        return tok

    def _expect_op(self, op):
        if self._op() != op:
            raise _ParseError("op")
        self._take()

    def _expect_word(self, text):
        if self._word_text() != text:
            raise _ParseError("kw")
        self._take()

    def _stmts(self, stop_words, stop_ops):
        out = []
        while True:
            self._skip_nl()
            if self._eof() or self._word_text() in stop_words or self._op() in stop_ops:
                break
            out.append(self._andor())
            if self._op() in (";", "&"):
                self._take()
        return out

    def _andor(self):
        left = self._pipeline()
        while self._op() in ("&&", "||"):
            op = self._take()[1]
            left = ("andor", op, left, self._pipeline())
        return left

    def _pipeline(self):
        bang = False
        if self._op() == "!":
            self._take()
            bang = True
        cmds = [self._primary()]
        while self._op() == "|":
            self._take()
            cmds.append(self._primary())
        if len(cmds) == 1 and not bang:
            return cmds[0]
        return ("pipe", bang, cmds)

    def _primary(self):
        kw = self._word_text()
        if kw == "if":
            self._take()
            return self._if()
        if kw == "for":
            self._take()
            return self._for()
        if kw == "while" or kw == "until":
            self._take()
            return ("while", self._andor(), self._do_block())
        if kw == "case":
            self._take()
            return self._case()
        if self._is_func():
            return self._func()
        if self._op() == "{":
            self._take()
            body = self._stmts((), ("}",))
            self._expect_op("}")
            return ("group", body)
        if self._op() == "(":
            self._take()
            body = self._stmts((), (")",))
            self._expect_op(")")
            return ("sub", body)
        if self._peek() and self._peek()[0] == "arith":
            return ("arith", self._take()[1])
        return self._simple()

    def _is_func(self):
        if self._word_text() is None or not re.match(r"^[A-Za-z_][A-Za-z0-9_]*$", self._word_text() or ""):
            return False
        return (self.i + 2 < self.n and self.t[self.i + 1][0] == "op" and self.t[self.i + 1][1] == "("
                and self.t[self.i + 2][0] == "op" and self.t[self.i + 2][1] == ")")

    def _func(self):
        name = self._word_text()
        self._take()
        self._expect_op("(")
        self._expect_op(")")
        self._skip_nl()
        self._expect_op("{")
        body = self._stmts((), ("}",))
        self._expect_op("}")
        return ("func", name, body)

    def _if(self):
        branches = []
        while True:
            cond = self._andor()
            self._skip_to_word("then")
            body = self._stmts(("fi", "elif", "else"), ())
            branches.append((cond, body))
            if self._word_text() != "elif":
                break
            self._take()
        other = None
        if self._word_text() == "else":
            self._take()
            other = self._stmts(("fi",), ())
        self._expect_word("fi")
        return ("if", branches, other)

    def _for(self):
        if self._word_text() is None:
            raise _ParseError("for")
        var = self._word_text()
        self._take()
        words = []
        if self._word_text() == "in":
            self._take()
            while self._word_text() != "do" and self._op() not in (";",) and not self._eof():
                if self._peek() and self._peek()[0] == "nl":
                    self._skip_nl()
                    if self._word_text() == "do":
                        break
                    continue
                if self._peek() and self._peek()[0] == "word":
                    words.append(self._take()[1])
                    continue
                break
        self._skip_to_word("do")
        return ("for", var, words, self._do_done())

    def _do_block(self):
        self._skip_to_word("do")
        return self._do_done()

    def _do_done(self):
        body = self._stmts(("done",), ())
        self._expect_word("done")
        return body

    def _skip_to_word(self, text):
        self._skip_nl()
        if self._op() in (";", "&"):
            self._take()
            self._skip_nl()
        self._expect_word(text)

    def _case(self):
        if not self._peek() or self._peek()[0] != "word":
            raise _ParseError("case")
        word = self._take()[1]
        self._skip_nl()
        if self._op() == ";":
            self._take()
            self._skip_nl()
        self._expect_word("in")
        branches = []
        while True:
            self._skip_nl()
            if self._word_text() == "esac" or self._eof():
                break
            patterns = [self._take()[1]]
            while self._op() == "|":
                self._take()
                patterns.append(self._take()[1])
            self._expect_op(")")
            body = self._stmts(("esac",), (";;",))
            if self._op() == ";;":
                self._take()
            branches.append((patterns, body))
        self._expect_word("esac")
        return ("case", word, branches)

    def _simple(self):
        assigns, words, redirs = [], [], []
        while not self._eof():
            tok = self._peek()
            if tok[0] == "word":
                asg = _assign_split(tok[1])
                nxt = self.t[self.i + 1] if self.i + 1 < self.n else None
                array = asg is not None and not asg[1] and nxt and nxt[0] == "op" and nxt[1] == "("
                if array and not words:
                    name = asg[0]
                    self._take()
                    self._expect_op("(")
                    assigns.append(("arr", name, self._array()))
                    continue
                if asg and not words:
                    self._take()
                    assigns.append(("var", asg[0], asg[1]))
                    continue
                if array and words:
                    name = asg[0]
                    self._take()
                    self._expect_op("(")
                    words.append(("arrw", name, self._array()))
                    continue
                words.append(self._take()[1])
                continue
            if tok[0] == "op" and tok[1] == "!" and words:
                # `[ ! -f file ]`: the bang is an argument, not a pipeline negation.
                self._take()
                words.append((("L", "!"),))
                continue
            if tok[0] == "hdoc":
                redirs.append(self._take())
                continue
            if tok[0] == "redir":
                red = self._take()
                target = self._take()[1] if not self._eof() and self._peek()[0] == "word" else ()
                redirs.append(("redir", red[1], red[2], target))
                continue
            break
        return ("cmd", assigns, words, redirs)

    def _array(self):
        elems = []
        while True:
            self._skip_nl()
            if self._op() == ")":
                self._take()
                return elems
            if self._peek() and self._peek()[0] == "word":
                elems.append(self._take()[1])
                continue
            raise _ParseError("array")


def _parse_shell(text):
    return _Parser(_Lexer(text).tokens()).parse()


_EXTGLOB = re.compile(r"[@+*?!]\(")
_DUMMY = "n"
_IGNORED_FLAGS = {"-n", "--namespace", "-c", "--container", "-l", "--selector", "--context", "--kubeconfig",
                  "--timeout"}
_RO_VERBS = {"get", "describe", "logs", "wait", "top", "events", "version", "api-resources", "explain", "diff",
             "cluster-info"}
_RO_ROLL = {"status", "history"}
_RO_AUTH = {"can-i", "whoami"}
_RO_CONF = {"view", "current-context", "get-contexts"}
# rollout restart rewrites the pod template annotation; pause and resume set spec.paused.
# undo replaces the live object with a previous revision, so no field path is bounded.
_ROLL_BODY = {
    "restart": {"spec": {"template": {"metadata": {"annotations": {"restartedAt": "1"}}}}},
    "pause": {"spec": {"paused": True}},
    "resume": {"spec": {"paused": True}},
}


def _extglob(pat):
    return bool(pat and _EXTGLOB.search(pat))


def _fn_ok(text, pat):
    return fnmatch.fnmatchcase(text, pat)


def _cut_prefix(text, pat, longest):
    if _extglob(pat):
        return None
    order = range(len(text), -1, -1) if longest else range(len(text) + 1)
    for i in order:
        if _fn_ok(text[:i], pat):
            return text[i:]
    return text


def _cut_suffix(text, pat, longest):
    if _extglob(pat):
        return None
    order = range(len(text), -1, -1) if longest else range(0, len(text) + 1)
    for length in order:
        if _fn_ok(text[len(text) - length:], pat):
            return text[:len(text) - length]
    return text


def _subst(text, pat, rep, mode):
    if pat == "" or _extglob(pat) or _extglob(rep):
        return None
    if mode == "/#":
        for i in range(len(text), -1, -1):
            if _fn_ok(text[:i], pat):
                return rep + text[i:]
        return text
    if mode == "/%":
        for length in range(len(text), -1, -1):
            if _fn_ok(text[len(text) - length:], pat):
                return text[:len(text) - length] + rep
        return text
    if mode == "//":
        out, i, n = [], 0, len(text)
        while i <= n:
            found = None
            for j in range(n, i - 1, -1):
                if j > i and _fn_ok(text[i:j], pat):
                    found = j
                    break
            if found is None:
                out.append(text[i:])
                break
            out.append(rep)
            i = found
        return "".join(out)
    found = None
    for i in range(len(text) + 1):
        for j in range(len(text), i - 1, -1):
            if j > i and _fn_ok(text[i:j], pat):
                found = (i, j)
                break
        if found:
            break
    if not found:
        return text
    i, j = found
    return text[:i] + rep + text[j:]


def _casemod(text, op, pat):
    if pat is not None and _extglob(pat):
        return None

    def hits(ch):
        if not pat:
            return True
        return _fn_ok(ch, pat)

    if op in ("^", ","):
        if not text:
            return text
        if not hits(text[0]):
            return text
        ch = text[0].upper() if op == "^" else text[0].lower()
        return ch + text[1:]
    out = []
    for ch in text:
        if hits(ch):
            ch = ch.upper() if op == "^^" else ch.lower()
        out.append(ch)
    return "".join(out)


def _bash_q(text):
    return "'" + text.replace("'", "'\\''") + "'"


def _ansi_c(text):
    out, i, n = [], 0, len(text)
    simple = {"n": "\n", "t": "\t", "r": "\r", "\\": "\\", "'": "'", '"': '"', "a": "\a", "b": "\b", "f": "\f",
              "v": "\v", "e": "\033"}
    while i < n:
        if text[i] != "\\":
            out.append(text[i])
            i += 1
            continue
        if i + 1 >= n:
            return None
        nxt = text[i + 1]
        if nxt in simple:
            out.append(simple[nxt])
            i += 2
            continue
        if nxt in "01234567":
            j, octs = i + 1, ""
            while j < n and j < i + 4 and text[j] in "01234567":
                octs += text[j]
                j += 1
            out.append(chr(int(octs, 8)))
            i = j
            continue
        if nxt == "x":
            j, hexd = i + 2, ""
            while j < n and len(hexd) < 2 and text[j] in "0123456789abcdefABCDEF":
                hexd += text[j]
                j += 1
            if not hexd:
                return None
            out.append(chr(int(hexd, 16)))
            i = j
            continue
        return None
    return "".join(out)


def _idiv(a, b):
    if b == 0:
        return None
    q = abs(a) // abs(b)
    return -q if (a < 0) != (b < 0) else q


def _imod(a, b):
    q = _idiv(a, b)
    return None if q is None else a - q * b


def _substr_chars(text, off, leng):
    n = len(text)
    start = n + off if off < 0 else off
    if start < 0 or start > n:
        return ""
    if leng is None:
        end = n
    elif leng < 0:
        end = n + leng
    else:
        end = start + leng
    if end < start:
        end = start
    if end < 0:
        end = 0
    return text[start:end]


def _flag(frag):
    return frag[-1] if frag and isinstance(frag[-1], bool) else False


def _nosplit(frags):
    """The same word with field splitting turned off (assignment values)."""
    out = []
    for frag in frags:
        if frag and isinstance(frag[-1], bool):
            out.append(frag[:-1] + (False,))
        else:
            out.append(frag)
    return tuple(out)


def _ipow(a, b):
    if b < 0 or b > 64:
        return None
    try:
        v = a ** b
    except OverflowError:
        return None
    if v.bit_length() > 256:
        return None
    return v


def _is_holes(val):
    return isinstance(val, tuple) and len(val) == 2 and val[0] == "holes"


def _is_parts(val):
    return isinstance(val, tuple) and len(val) == 2 and val[0] == "parts"


def _pieces(arg):
    """One expanded word -> strings and None (one unknown expansion), or None if it is not text."""
    if isinstance(arg, str):
        return [arg]
    if isinstance(arg, tuple) and len(arg) == 2 and arg[0] == "parts":
        return list(arg[1])
    if _is_holes(arg):
        return list(arg[1])
    if arg is None or arg is _UNK:
        return [None]
    return None


def _render_holes(parts):
    """Each unknown piece becomes a __G4UNKn__ token that does not otherwise occur in the text."""
    banned = "".join(p for p in parts if isinstance(p, str))
    n, out = 0, []
    for p in parts:
        if isinstance(p, str):
            out.append(p)
            continue
        while True:
            token = "__G4UNK%d__" % n
            n += 1
            if token not in banned and token not in "".join(out):
                break
        out.append(token)
    return "".join(out)


_HOLE = re.compile(r"__G4UNK\d+__")
_HOLE_KEY = re.compile(r"""["']__G4UNK\d+__["']\s*:""")
_HOLE_DASH = re.compile(r"---\s*__G4UNK\d+__|__G4UNK\d+__\s*---")
_HOLE_KIND = re.compile(r"""["'](?:kind|apiVersion)["']\s*:\s*["'][^"']*__G4UNK\d+__""")


def _hole_forbidden(text):
    """True when a placeholder could add a document, rename a key, or change kind or apiVersion."""
    if _HOLE_DASH.search(text) or _HOLE_KEY.search(text) or _HOLE_KIND.search(text):
        return True
    for raw in text.splitlines():
        if not _HOLE.search(raw):
            continue
        content = raw.lstrip()
        if content.startswith("#"):
            continue
        if content.startswith("---"):
            return True
        while content.startswith("- "):
            content = content[1:].lstrip()
        if _HOLE.match(content):
            return True
        m = _KEY.match(content)
        if m:
            key = m.group(1).strip("\"'")
            rest = m.group(2) or ""
            if _HOLE.search(key):
                return True
            if key in ("kind", "apiVersion") and _HOLE.search(rest):
                return True
        for fk in _FLOWKEY.findall(content):
            if _HOLE.search(fk):
                return True
    return False


def _doc_kinds(text):
    """Kinds yaml_docs can read, or None when a document has no kind. Empty documents are skipped."""
    docs = yaml_docs(text)
    if not docs:
        return None
    kinds = []
    for kind, paths in docs:
        if not isinstance(kind, str) or not kind.strip():
            if paths:
                return None
            continue
        kinds.append(kind)
    return kinds or None


def _partial_manifest_ok(text):
    """A stdin manifest whose only unknowns are scalar values.

    Assumption, which the Architect rules on: an unknown expansion in a value position does not add a
    YAML document and does not change kind or apiVersion. Paths stay unbounded, because that value could
    hold more structure.
    """
    if not isinstance(text, str) or not text.strip() or not _HOLE.search(text):
        return False
    if _hole_forbidden(text):
        return False
    kinds = _doc_kinds(text)
    if kinds is None:
        return False
    return _doc_kinds(_HOLE.sub("x", text)) == kinds


def _manifest_from_stdin(stdin):
    """(-f - text, paths unbounded) or (None, False) when the manifest cannot be read."""
    if isinstance(stdin, str):
        if not stdin.strip():
            return None, False
        return stdin, False
    if _is_holes(stdin):
        text = _render_holes(stdin[1])
        if not _partial_manifest_ok(text):
            return None, False
        return text, True
    return None, False


def _echo_render(argv):
    args = list(argv[1:])
    if any(_pieces(a) is None for a in args):
        return None
    nl = True
    if args and args[0] == "-n":
        nl = False
        args = args[1:]
    if args and isinstance(args[0], str) and args[0] in ("-e", "-E"):
        return None
    parts = []
    for i, arg in enumerate(args):
        if i:
            parts.append(" ")
        parts.extend(_pieces(arg))
    if nl:
        parts.append("\n")
    if any(p is None for p in parts):
        return ("holes", tuple(parts))
    return "".join(parts)


def _printf_render(argv):
    if len(argv) < 2 or not isinstance(argv[1], str):
        return None
    fmt, args, hole = argv[1], [], False
    for arg in argv[2:]:
        pcs = _pieces(arg)
        if pcs is None:
            return None
        args.append(pcs)
    out = []
    while True:
        j = 0
        while j < len(fmt):
            if fmt[j] == "%":
                if j + 1 >= len(fmt) or fmt[j + 1] not in "%s":
                    return None
                if fmt[j + 1] == "%":
                    out.append("%")
                elif args:
                    for p in args.pop(0):
                        if p is None:
                            hole = True
                            out.append(None)
                        else:
                            out.append(p)
                else:
                    out.append("")
                j += 2
                continue
            if fmt[j] == "\\":
                esc = {"n": "\n", "t": "\t", "r": "\r", "\\": "\\", "'": "'", '"': '"'}.get(
                    fmt[j + 1] if j + 1 < len(fmt) else "")
                if esc is None:
                    return None
                out.append(esc)
                j += 2
                continue
            out.append(fmt[j])
            j += 1
        if not args or not _fmt_converts_s(fmt):
            break
    if hole:
        return ("holes", tuple(out))
    return "".join(out)


def _echo_out(argv):
    args = list(argv[1:])
    if any(not isinstance(a, str) for a in args):
        return None
    nl = True
    if args and args[0] == "-n":
        nl = False
        args = args[1:]
    if args and args[0] in ("-e", "-E"):
        return None
    return " ".join(args) + ("\n" if nl else "")


def _fmt_converts_s(fmt):
    """True when the format has a %s conversion. %% is a literal percent, not a conversion."""
    j = 0
    while j < len(fmt):
        if fmt[j] == "\\" and j + 1 < len(fmt):
            j += 2
            continue
        if fmt[j] == "%" and j + 1 < len(fmt):
            if fmt[j + 1] == "s":
                return True
            j += 2
            continue
        j += 1
    return False


def _printf_out(argv):
    if len(argv) < 2 or any(not isinstance(a, str) for a in argv[1:]):
        return None
    fmt, args = argv[1], list(argv[2:])
    out = []
    while True:
        j = 0
        while j < len(fmt):
            if fmt[j] == "%":
                if j + 1 >= len(fmt) or fmt[j + 1] not in "%s":
                    return None
                if fmt[j + 1] == "%":
                    out.append("%")
                else:
                    out.append(args.pop(0) if args else "")
                j += 2
                continue
            if fmt[j] == "\\":
                esc = {"n": "\n", "t": "\t", "r": "\r", "\\": "\\", "'": "'", '"': '"'}.get(fmt[j + 1] if j + 1 < len(fmt) else "")
                if esc is None:
                    return None
                out.append(esc)
                j += 2
                continue
            out.append(fmt[j])
            j += 1
        if not args or not _fmt_converts_s(fmt):
            break
    return "".join(out)


def _cat_out(argv, stdin, kind):
    if kind not in ("hdoc", "hstr") or not (isinstance(stdin, str) or _is_holes(stdin)):
        return None
    rest = argv[1:]
    if any(not isinstance(a, str) for a in rest):
        return None
    if [a for a in rest if a != "--"]:
        return None
    return stdin


# Commands that may appear inside $(...) or backticks and must not blank the row.
# Anything else that would be unmapped blanks, the same as a top-level command.
_SUB_VALUE_TOOLS = {
    "base64", "od", "xxd", "sha256sum", "shasum", "md5sum", "uuidgen", "hostname", "id",
}
# POSIX BRE character classes in the C locale. ``.`` is any character except a
# newline; these classes are not Unicode categories.
_POSIX_CLASS = {
    "alpha": ("ranges", (("A", "Z"), ("a", "z"))),
    "digit": ("ranges", (("0", "9"),)),
    "alnum": ("ranges", (("A", "Z"), ("a", "z"), ("0", "9"))),
    "upper": ("ranges", (("A", "Z"),)),
    "lower": ("ranges", (("a", "z"),)),
    "xdigit": ("ranges", (("0", "9"), ("A", "F"), ("a", "f"))),
    "space": ("chars", " \t\n\r\f\v"),
    "blank": ("chars", " \t"),
    "punct": ("chars", "!\"#$%&'()*+,-./:;<=>?@[\\]^_`{|}~"),
}
_BRE_LIT_ESC = set(".[]*^$\\/")
_BRE_MAX_BOUND = 999


def _text_pieces(arg):
    """A word -> [str or None], or None when it is not text."""
    if isinstance(arg, str):
        return [arg]
    if _is_parts(arg):
        out = []
        for piece in arg[1]:
            if isinstance(piece, str):
                out.append(piece)
            elif piece is None:
                out.append(None)
            else:
                return None
        return out
    return None


def _cmd_text(result):
    """Command-substitution result. Trailing newlines are removed, as the shell does."""
    if isinstance(result, str):
        return result.rstrip("\n")
    if not _is_parts(result):
        return _UNK
    parts = [p if isinstance(p, str) else None for p in result[1]]
    while parts and parts[-1] == "":
        parts.pop()
    if parts and isinstance(parts[-1], str):
        stripped = parts[-1].rstrip("\n")
        if stripped:
            parts[-1] = stripped
        else:
            parts.pop()
    if not parts:
        return ""
    if all(isinstance(p, str) for p in parts):
        return "".join(parts)
    return ("parts", parts)


def _merge_pieces(parts):
    out = []
    for piece in parts:
        if piece is None:
            out.append(None)
            continue
        if not piece:
            continue
        if out and isinstance(out[-1], str):
            out[-1] += piece
        else:
            out.append(piece)
    return out or [""]


def _collapse_pieces(parts):
    merged = _merge_pieces(parts)
    if all(isinstance(p, str) for p in merged):
        return "".join(merged)
    return ("parts", merged)


def _awk_program(argv):
    """The awk program text, or None when it is not a single visible program."""
    i, n = 1, len(argv)
    while i < n:
        arg = argv[i]
        if not isinstance(arg, str):
            return None
        if arg == "--":
            i += 1
            break
        if arg in ("-f", "--file", "--source") or arg.startswith("--file=") or arg.startswith("--source="):
            return None
        if arg in ("-v", "-F", "--field-separator", "--assign"):
            i += 2
            continue
        if arg.startswith(("-v", "-F", "--field-separator=", "--assign=")):
            i += 1
            continue
        if arg.startswith("-"):
            return None
        return arg
    if i < n and isinstance(argv[i], str):
        return argv[i]
    return None


def _awk_redirects(prog):
    """True for awk `>` / `>>` redirection. A comparison such as NR>1 is not one."""
    if ">>" in prog:
        return True
    i, n = 0, len(prog)
    while i < n:
        if prog[i] != ">" or (i + 1 < n and prog[i + 1] == "="):
            i += 1
            continue
        prev = prog[:i].rstrip()
        found = re.search(r"([A-Za-z_][A-Za-z0-9_]*)$", prev)
        token = found.group(1) if found else ""
        nxt = prog[i + 1:].lstrip()
        if token in ("print", "printf") or nxt.startswith(("'", '"')):
            return True
        i += 1
    return False


def _awk_readonly(argv):
    """Safe awk reads and prints. system, a pipe, redirection, or getline from a command does not."""
    prog = _awk_program(argv)
    if prog is None:
        return False
    if re.search(r"system\s*\(", prog):
        return False
    if "|" in prog:
        return False
    if _awk_redirects(prog):
        return False
    # `cmd | getline` is already rejected by the pipe. A bare getline reads awk's stdin.
    if re.search(r"getline\s*(\"[^\"]*\"|'[^']*')", prog):
        return False
    return True


def _git_rev_parse(argv):
    """git rev-parse, or git -C <dir> rev-parse. No other git sub-command."""
    args = argv[1:]
    if not args:
        return False
    index = 0
    if isinstance(args[0], str) and args[0] == "-C":
        if len(args) < 3:
            return False
        index = 2
    return index < len(args) and isinstance(args[index], str) and args[index] == "rev-parse"


def _jq_inplace(argv):
    """True when jq or yq might rewrite a file, or an argument is not visible."""
    for arg in argv[1:]:
        if not isinstance(arg, str):
            return True
        if arg == "--":
            return False
        if arg in ("-i", "--inplace", "--in-place") or arg.startswith(("--inplace=", "--in-place=")):
            return True
        if arg.startswith("-") and not arg.startswith("--") and "i" in arg[1:]:
            return True
    return False


def _sed_field(tokens, index, delim):
    """Raw field up to an unescaped delimiter. Backslashes stay in the text."""
    parts, buf, n = [], "", len(tokens)
    while index < n:
        char = tokens[index]
        index += 1
        if char is None:
            if buf:
                parts.append(buf)
                buf = ""
            parts.append(None)
            continue
        if char == "\\":
            buf += "\\"
            if index >= n:
                return None, index
            nxt = tokens[index]
            index += 1
            if nxt is None:
                if buf:
                    parts.append(buf)
                    buf = ""
                parts.append(None)
                continue
            buf += nxt
            continue
        if char == delim:
            if buf:
                parts.append(buf)
            return parts, index
        buf += char
    return None, index


class _BreReject(Exception):
    """The pattern is outside the BRE subset."""


def _bre_dollar(raw, index, in_group):
    """``$`` anchors at the end of the pattern, or at the end of a group."""
    nxt = index + 1
    if nxt >= len(raw):
        return True
    return in_group and raw.startswith("\\)", nxt)


def _bre_interval(raw, index):
    """``\\{m\\}``, ``\\{m,\\}`` or ``\\{m,n\\}`` starting just after the brace."""
    n = len(raw)
    j = index
    if j >= n or not raw[j].isdigit():
        raise _BreReject()
    while j < n and raw[j].isdigit():
        j += 1
    lo = int(raw[index:j])
    if lo > _BRE_MAX_BOUND:
        raise _BreReject()
    if j + 1 < n and raw[j] == "\\" and raw[j + 1] == "}":
        return "{%d}" % lo, j + 2
    if j >= n or raw[j] != ",":
        raise _BreReject()
    j += 1
    if j < n and raw[j].isdigit():
        k = j
        while k < n and raw[k].isdigit():
            k += 1
        hi = int(raw[j:k])
        if hi > _BRE_MAX_BOUND or hi < lo:
            raise _BreReject()
        if k + 1 < n and raw[k] == "\\" and raw[k + 1] == "}":
            return "{%d,%d}" % (lo, hi), k + 2
        raise _BreReject()
    if j + 1 < n and raw[j] == "\\" and raw[j + 1] == "}":
        return "{%d,}" % lo, j + 2
    raise _BreReject()


def _expand_posix(name, singles, ranges):
    kind, body = _POSIX_CLASS[name]
    if kind == "ranges":
        ranges.extend(body)
    else:
        singles.extend(body)


def _py_class(neg, singles, ranges):
    """A bracket expression as a Python character class."""
    lead_bracket, hyphen, body = False, False, []
    seen = []
    for char in singles:
        if char == "]":
            lead_bracket = True
        elif char == "-":
            hyphen = True
        elif char not in seen:
            seen.append(char)
    if lead_bracket:
        body.append("]")
    for char in seen:
        if char == "\\":
            body.append("\\\\")
        elif char == "^":
            body.append("\\^")
        elif char == "\t":
            body.append("\\t")
        elif char == "\n":
            body.append("\\n")
        elif char == "\r":
            body.append("\\r")
        elif char == "\f":
            body.append("\\f")
        elif char == "\v":
            body.append("\\v")
        else:
            body.append(char)
    for start, end in ranges:
        if start in "\\]^-" or end in "\\]^-" or ord(start) > ord(end):
            raise _BreReject()
        body.append(start + "-" + end)
    if hyphen:
        body.append("-")
    if not body:
        raise _BreReject()
    text = "".join(body)
    if not neg and text.startswith("^"):
        text = "\\" + text
    return ("[^" if neg else "[") + text + "]"


def _bre_bracket(raw, index):
    """A ``[...]`` expression. ``index`` points at the opening bracket."""
    n = len(raw)
    index += 1
    if index >= n:
        raise _BreReject()
    neg = False
    if raw[index] == "^":
        neg = True
        index += 1
    singles, ranges = [], []
    prev = None
    if index < n and raw[index] == "]":
        singles.append("]")
        prev = ("c", "]")
        index += 1
    while index < n and raw[index] != "]":
        if raw.startswith("[:", index):
            end = raw.find(":]", index + 2)
            if end < 0:
                raise _BreReject()
            name = raw[index + 2:end]
            if name not in _POSIX_CLASS:
                raise _BreReject()
            _expand_posix(name, singles, ranges)
            prev = ("cls",)
            index = end + 2
            continue
        if raw.startswith("[.", index) or raw.startswith("[=", index):
            raise _BreReject()
        if raw[index] == "\\":
            raise _BreReject()
        if (raw[index] == "-" and prev is not None and prev[0] == "c"
                and index + 1 < n and raw[index + 1] != "]"):
            endch = raw[index + 1]
            if endch in "\\[]" or ord(endch) < ord(prev[1]):
                raise _BreReject()
            if endch in "^-" or prev[1] in "\\]^-":
                raise _BreReject()
            ranges.append((prev[1], endch))
            singles.pop()
            prev = None
            index += 2
            continue
        singles.append(raw[index])
        prev = ("c", raw[index])
        index += 1
    if index >= n or raw[index] != "]":
        raise _BreReject()
    return _py_class(neg, singles, ranges), index + 1


def _bre_parse(raw, delim):
    """POSIX BRE subset -> {'regex', 'literal', 'groups', 'unsafe'}, or None.

    A greedy ``*`` on one atom is the POSIX leftmost-longest match for what is
    still evaluated. There is no ``\\|``, so Python's leftmost-first alternation
    does not arise. Each such quantifier binds one atom, and a longer repeat of
    that atom is a longer string. The engine takes the longest prefix that still
    lets the rest of the pattern match: that is the longest match at the leftmost
    start. An unquantified group is the span of that subexpression under the same
    constraint. It shortens an earlier atom only so the remainder can match.
    A group followed by ``*`` or an interval is unknown whatever the replacement
    uses: the whole match can differ, not only the text the group captures.
    Any interval (``\\{m\\}``, ``\\{m,\\}``, ``\\{m,n\\}``) is unknown too, on a
    group or on one atom. ``unsafe`` is true for those patterns.
    """
    groups = [0]
    unsafe = [False]

    def parse_seq(index, in_group):
        regex, lit = [], []
        pure, at_start, after_anchor, pending = True, True, False, False
        atom_group = 0
        n = len(raw)

        def mark_special():
            nonlocal pure, at_start, after_anchor
            pure = False
            at_start = False
            after_anchor = False

        def emit_lit(char):
            nonlocal pending, at_start, after_anchor, atom_group
            regex.append(re.escape(char))
            if pure:
                lit.append(char)
            atom_group = 0
            pending = True
            at_start = False
            after_anchor = False

        while index < n:
            if in_group and raw.startswith("\\)", index):
                break
            char = raw[index]
            if char == "\n":
                raise _BreReject()
            if char == "$" and _bre_dollar(raw, index, in_group):
                regex.append("$")
                mark_special()
                pending = False
                atom_group = 0
                index += 1
                continue
            if char == "^" and at_start:
                regex.append("^")
                pure = False
                at_start = False
                after_anchor = True
                pending = False
                atom_group = 0
                index += 1
                continue
            if char == "*" and (at_start or after_anchor):
                emit_lit("*")
                index += 1
                continue
            if char == "*" and pending:
                if atom_group:
                    unsafe[0] = True
                regex.append("*")
                pure = False
                pending = False
                atom_group = 0
                at_start = False
                after_anchor = False
                index += 1
                continue
            if char == "*":
                raise _BreReject()
            if char == "\\":
                if index + 1 >= n:
                    raise _BreReject()
                nxt = raw[index + 1]
                if nxt == delim:
                    emit_lit(delim)
                    index += 2
                    continue
                if nxt == "(":
                    groups[0] += 1
                    if groups[0] > 9:
                        raise _BreReject()
                    gid = groups[0]
                    sub, _sub_lit, j = parse_seq(index + 2, True)
                    if not raw.startswith("\\)", j):
                        raise _BreReject()
                    regex.append("(" + sub + ")")
                    mark_special()
                    pending = True
                    atom_group = gid
                    index = j + 2
                    continue
                if nxt == ")":
                    raise _BreReject()
                if nxt == "{":
                    if not pending:
                        raise _BreReject()
                    quant, index = _bre_interval(raw, index + 2)
                    unsafe[0] = True
                    regex.append(quant)
                    pure = False
                    pending = False
                    atom_group = 0
                    at_start = False
                    after_anchor = False
                    continue
                if nxt in _BRE_LIT_ESC:
                    emit_lit(nxt)
                    index += 2
                    continue
                raise _BreReject()
            if char == ".":
                regex.append(".")
                mark_special()
                pending = True
                atom_group = 0
                index += 1
                continue
            if char == "[":
                frag, index = _bre_bracket(raw, index)
                regex.append(frag)
                mark_special()
                pending = True
                atom_group = 0
                continue
            emit_lit(char)
            index += 1
        text = "".join(regex)
        return text, ("".join(lit) if pure else None), index

    try:
        regex, literal, index = parse_seq(0, False)
    except _BreReject:
        return None
    if index != len(raw) or regex == "":
        return None
    return {"regex": regex, "literal": literal, "groups": groups[0], "unsafe": unsafe[0]}


def _sed_repl_ops(parts, delim):
    """Replacement ops, or None when an escape is outside the subset.

    Ops are ('lit', text), ('nl',), ('amp',), ('grp', n) and ('hole',).
    ``\\n`` is a newline. ``\\1`` to ``\\9`` and ``&`` are kept as ops.
    """
    ops, buf = [], ""

    def flush():
        nonlocal buf
        if buf:
            ops.append(("lit", buf))
            buf = ""

    def feed(text):
        nonlocal buf
        i = 0
        while i < len(text):
            if text[i] == "\\":
                if i + 1 >= len(text):
                    return False
                nxt = text[i + 1]
                if nxt.isdigit() and nxt != "0":
                    flush()
                    ops.append(("grp", int(nxt)))
                    i += 2
                    continue
                if nxt == "n":
                    flush()
                    ops.append(("nl",))
                    i += 2
                    continue
                if nxt in (delim, "\\", "&"):
                    buf += nxt
                    i += 2
                    continue
                return False
            if text[i] == "&":
                flush()
                ops.append(("amp",))
                i += 1
                continue
            buf += text[i]
            i += 1
        return True

    for part in parts:
        if part is None:
            flush()
            ops.append(("hole",))
            continue
        if not feed(part):
            return None
    flush()
    return ops


def _sed_hole_pieces(ops):
    """Literal replacement pieces. None when the ops are not literals and holes."""
    pieces, buf = [], ""
    for op in ops:
        if op[0] == "lit":
            buf += op[1]
        elif op[0] == "nl":
            buf += "\n"
        elif op[0] == "hole":
            if buf:
                pieces.append(buf)
                buf = ""
            pieces.append(None)
        else:
            return None
    if buf:
        pieces.append(buf)
    return pieces or [""]


def _sed_flags(tokens, index):
    """(nth, onward, index, status). status is 'danger', 'uneval', or None.

    No flag is the first match. ``g`` is every match. ``N`` is the Nth only.
    ``N`` starts at 1. ``N`` together with ``g`` is unknown: GNU sed accepts
    it and BSD sed refuses it.
    """
    n = len(tokens)
    digits, onward = "", False
    while index < n:
        flag = tokens[index]
        if flag is None or flag in "wWe":
            return 1, False, index, "danger"
        if flag in " \t\n;":
            break
        if flag.isdigit():
            if onward:
                return 1, False, index, "uneval"
            digits += flag
            index += 1
            continue
        if flag == "g" and not onward:
            onward = True
            index += 1
            continue
        return 1, False, index, "uneval"
    if not digits:
        return 1, onward, index, None
    nth = int(digits)
    if nth < 1 or onward:
        return 1, False, index, "uneval"
    return nth, False, index, None


def _parse_sed_script(pieces):
    """('danger',) a write or execute; ('uneval',) not one evaluable s/// ; ('ok', commands)."""
    tokens = []
    for piece in pieces:
        if piece is None:
            tokens.append(None)
        elif isinstance(piece, str):
            tokens.extend(piece)
        else:
            return "danger", None
    i, n, cmds = 0, len(tokens), []
    while True:
        while i < n and isinstance(tokens[i], str) and tokens[i] in " \t\n;":
            i += 1
        if i >= n:
            break
        char = tokens[i]
        if char is None or char in "wW":
            return "danger", None
        if char == "e" and (i + 1 >= n or tokens[i + 1] in (None, " ", "\t", "\n", ";")):
            return "danger", None
        if char != "s":
            return "uneval", None
        i += 1
        if i >= n or tokens[i] is None or tokens[i] in "\\\n" or tokens[i].isalnum():
            return "uneval", None
        delim = tokens[i]
        i += 1
        pattern, i = _sed_field(tokens, i, delim)
        if pattern is None:
            return "uneval", None
        repl, i = _sed_field(tokens, i, delim)
        if repl is None:
            return "uneval", None
        nth, onward, i, status = _sed_flags(tokens, i)
        if status:
            return status, None
        if any(part is None for part in pattern):
            return "uneval", None
        parsed = _bre_parse("".join(pattern), delim)
        if parsed is None or parsed["unsafe"]:
            return "uneval", None
        ops = _sed_repl_ops(repl, delim)
        if ops is None:
            return "uneval", None
        for op in ops:
            if op[0] == "grp" and not 1 <= op[1] <= parsed["groups"]:
                return "uneval", None
        holes = any(op[0] == "hole" for op in ops)
        special = any(op[0] in ("amp", "grp") for op in ops)
        if holes and (parsed["literal"] is None or special):
            return "uneval", None
        if holes:
            pieces_out = _sed_hole_pieces(ops)
            if pieces_out is None or parsed["literal"] is None:
                return "uneval", None
            cmds.append(("lit", parsed["literal"], pieces_out, nth, onward))
        else:
            try:
                compiled = re.compile(parsed["regex"])
            except re.error:
                return "uneval", None
            cmds.append(("re", compiled, ops, nth, onward))
    if len(cmds) != 1:
        return "uneval", None
    return "ok", cmds


def _sed_plan(argv):
    """('danger',) | ('uneval',) | ('run', commands, files)."""
    args = list(argv[1:])
    scripts, files = [], []
    seen_e, uneval_opt = False, False
    i, n = 0, len(args)
    while i < n:
        arg = args[i]
        if isinstance(arg, str) and arg == "--":
            files.extend(args[i + 1:])
            break
        if isinstance(arg, str) and (
            arg in ("-i", "--in-place") or arg.startswith("--in-place=")
            or (arg.startswith("-i") and not arg.startswith("--"))
        ):
            return ("danger",)
        if isinstance(arg, str) and (arg in ("-f", "--file") or arg.startswith("--file=")):
            return ("danger",)
        if isinstance(arg, str) and arg in ("-n", "--quiet", "--silent", "-E", "-r", "--regexp-extended"):
            uneval_opt = True
            i += 1
            continue
        if isinstance(arg, str) and arg in ("-e", "--expression"):
            if i + 1 >= n:
                return ("uneval",)
            pieces = _text_pieces(args[i + 1])
            if pieces is None:
                return ("danger",)
            scripts.append(pieces)
            seen_e = True
            i += 2
            continue
        if isinstance(arg, str) and arg.startswith("-e") and len(arg) > 2:
            scripts.append([arg[2:]])
            seen_e = True
            i += 1
            continue
        if isinstance(arg, str) and arg.startswith("--expression="):
            scripts.append([arg.split("=", 1)[1]])
            seen_e = True
            i += 1
            continue
        if isinstance(arg, str) and arg.startswith("-"):
            if arg.startswith("--"):
                uneval_opt = True
            elif "i" in arg[1:] or "f" in arg[1:]:
                return ("danger",)
            else:
                uneval_opt = True
            i += 1
            continue
        pieces = _text_pieces(arg)
        if pieces is None:
            return ("danger",)
        if not seen_e and not scripts:
            scripts.append(pieces)
        elif isinstance(arg, str):
            files.append(arg)
        else:
            files.append(None)
        i += 1
    if not scripts:
        return ("uneval",)
    commands, evaluable = [], True
    for pieces in scripts:
        status, cmds = _parse_sed_script(pieces)
        if status == "danger":
            return ("danger",)
        if status != "ok":
            evaluable = False
        else:
            commands.extend(cmds)
    if len(commands) != 1:
        evaluable = False
    if uneval_opt or not evaluable or any(item is None or not isinstance(item, str) for item in files):
        return ("uneval",)
    return ("run", commands, files)


def _sed_expand(ops, match):
    out = []
    for op in ops:
        tag = op[0]
        if tag == "lit":
            out.append(op[1])
        elif tag == "nl":
            out.append("\n")
        elif tag == "amp":
            out.append(match.group(0))
        else:
            got = match.group(op[1])
            out.append("" if got is None else got)
    return "".join(out)


def _sed_lit_line(line, needle, pieces, nth, onward):
    """Literal find. ``pieces`` may contain None, a hole in the replacement."""
    if not needle:
        return None
    out, pos, count = [], 0, 0
    while True:
        found = line.find(needle, pos)
        if found < 0:
            if pos < len(line):
                out.append(line[pos:])
            break
        count += 1
        if count >= nth and (onward or count == nth):
            if found > pos:
                out.append(line[pos:found])
            out.extend(pieces)
            pos = found + len(needle)
            if not onward:
                if pos < len(line):
                    out.append(line[pos:])
                break
        else:
            out.append(line[pos:found + len(needle)])
            pos = found + len(needle)
    return _merge_pieces(out)


def _sed_re_line(line, regex, ops, nth, onward):
    """Leftmost-longest substitution on one line.

    An empty match that starts where the previous match ended is not a match.
    It is not replaced and it is not counted. The search resumes one character
    later, and that character stays in the output. An empty match that does
    not start there is a match, including one at the end of the line.
    """
    out, pos, count = [], 0, 0
    length = len(line)
    prev_end = -1
    guard, limit = 0, 2 * length + 4
    while pos <= length:
        guard += 1
        if guard > limit:
            return None
        match = regex.search(line, pos)
        if match is None:
            out.append(line[pos:])
            break
        start, end = match.start(), match.end()
        if start < pos:
            return None
        if end == start and start == prev_end:
            if start >= length:
                if pos < length:
                    out.append(line[pos:])
                break
            if pos < start:
                out.append(line[pos:start])
            out.append(line[start])
            pos = start + 1
            continue
        count += 1
        prev_end = end
        if count >= nth and (onward or count == nth):
            if start > pos:
                out.append(line[pos:start])
            out.append(_sed_expand(ops, match))
            if not onward:
                out.append(line[end:])
                break
            pos = end
            if end == start and end >= length:
                break
        else:
            if end > pos:
                out.append(line[pos:end])
            pos = end
            if end == start and end >= length:
                break
    return "".join(out)


def _sed_one_line(line, cmd):
    if cmd[0] == "lit":
        _tag, needle, pieces, nth, onward = cmd
        return _sed_lit_line(line, needle, pieces, nth, onward)
    _tag, regex, ops, nth, onward = cmd
    return _sed_re_line(line, regex, ops, nth, onward)


def _sed_apply(text, commands):
    """One ``s///`` on each line. A trailing newline is left as it was."""
    if not isinstance(text, str) or len(commands) != 1:
        return None
    if text == "":
        lines, trailing = [], False
    else:
        trailing = text.endswith("\n")
        body = text[:-1] if trailing else text
        lines = body.split("\n")
    merged = []
    for index, line in enumerate(lines):
        got = _sed_one_line(line, commands[0])
        if got is None:
            return None
        if index:
            merged.append("\n")
        if isinstance(got, str):
            if got:
                merged.append(got)
        else:
            merged.extend(got)
    if trailing:
        merged.append("\n")
    if not merged:
        return ""
    return _collapse_pieces(merged)


def _stage_stdout(argv, stdin, kind):
    argv = _strip_shell_prefix(argv)
    if not argv or not isinstance(argv[0], str):
        return None
    base = argv[0].rsplit("/", 1)[-1]
    if base == "echo":
        if all(isinstance(a, str) for a in argv):
            return _echo_out(argv)
        return _echo_render(argv)
    if base == "printf":
        if all(isinstance(a, str) for a in argv):
            return _printf_out(argv)
        return _printf_render(argv)
    if base == "cat":
        return _cat_out(argv, stdin, kind)
    return None


def _strip_shell_prefix(argv):
    argv = list(argv)
    while argv and isinstance(argv[0], str) and argv[0].rsplit("/", 1)[-1] in ("command", "builtin"):
        argv = argv[1:]
        if argv and isinstance(argv[0], str) and argv[0] == "--":
            argv = argv[1:]
    return argv


def _arg_parts(arg):
    if isinstance(arg, str):
        return [arg]
    if isinstance(arg, tuple) and arg and arg[0] == "parts":
        return list(arg[1])
    return [None]


def _join_known(parts):
    if any(not isinstance(p, str) for p in parts):
        return None
    return "".join(parts)


def _render_name(parts):
    text = _join_known(parts)
    return text if text is not None else _DUMMY


def _render_kind(parts):
    if all(isinstance(p, str) for p in parts):
        return "".join(parts)
    kind, name, phase, unk = "", "", "k", False
    for p in parts:
        if not isinstance(p, str):
            if phase == "k":
                return None
            unk = True
            continue
        if phase == "k" and "/" in p:
            k, rest = p.split("/", 1)
            if not k:
                return None
            kind += k
            name = rest
            phase = "n"
        elif phase == "k":
            kind += p
        else:
            name += p
    if not kind:
        return None
    if phase == "k":
        return kind
    return kind + "/" + (_DUMMY if unk else name)


def _looks_kv(parts):
    return any(isinstance(p, str) and "=" in p for p in parts)


def _render_kv(parts):
    key, val, phase, unk = "", "", "k", False
    for p in parts:
        if not isinstance(p, str):
            if phase == "k":
                return None
            unk = True
            continue
        if phase == "k" and "=" in p:
            k, rest = p.split("=", 1)
            key += k
            val = rest
            phase = "v"
        elif phase == "k":
            key += p
        else:
            val += p
    if phase != "v" or not key:
        return None
    return key + "=" + (_DUMMY if unk else val)


def _flag_value(flag, parts):
    if flag in _IGNORED_FLAGS:
        text = _join_known(parts)
        return text if text is not None else _DUMMY
    return _join_known(parts)


def _resource_tokens(tokens):
    """Positionals after a rollout sub-command -> resource args, None where the kind is unknown."""
    out, i, n = [], 0, len(tokens)
    while i < n:
        rendered = _render_kind(tokens[i])
        if rendered is None:
            out.append(None)
            i += 1
            continue
        if "/" in rendered:
            out.append(rendered)
            i += 1
            continue
        if i + 1 < n:
            nxt = _render_kind(tokens[i + 1])
            if nxt is None or (isinstance(nxt, str) and "/" not in nxt):
                name = "n" if nxt is None else nxt
                out.append(rendered + "/" + name)
                i += 2
                continue
        out.append(rendered)
        i += 1
    return out


def _k_role(verb, pos):
    if verb in _RO_VERBS:
        return "ro"
    sub = _join_known(pos[1]) if len(pos) > 1 else None
    if verb in ("rollout", "auth", "config"):
        if not sub:
            return "no"
        table = {"rollout": _RO_ROLL, "auth": _RO_AUTH, "config": _RO_CONF}[verb]
        return "ro" if sub in table else "bad"
    if verb == "uncordon":
        return "bad"
    return "main"


def _render_pos(verb, index, parts):
    if index == 0:
        return _join_known(parts)
    if verb == "set":
        if index == 1:
            return _join_known(parts)
        if index == 2:
            return _render_kind(parts)
        return _join_known(parts)
    if verb == "exec":
        return _render_name(parts) if index == 1 else _join_known(parts)
    if verb in ("cordon", "drain", "taint", "uncordon"):
        return _render_name(parts)
    if verb in ("label", "annotate"):
        if _looks_kv(parts):
            return _render_kv(parts)
        if index == 1:
            return _render_kind(parts)
        if all(not isinstance(p, str) for p in parts):
            return None
        return _render_name(parts)
    if index == 1:
        return _render_kind(parts)
    return _render_name(parts)


def _k_prepare(argv, stdin):
    """('ro',) | ('aux', verb, pos, flags, stdin) | ('no',) | ('main', argv, stdin or None, unbounded)."""
    if not argv or not isinstance(argv[0], str) or argv[0].rsplit("/", 1)[-1] != "kubectl":
        return ("no",)
    args = list(argv[1:])
    out, pos, slots, flags, cmd = [], [], [], {}, None
    bad_flag = False
    i = 0
    while i < len(args):
        parts = _arg_parts(args[i])
        text = _join_known(parts)
        if text == "--":
            cmd = args[i + 1:]
            out.append("--")
            i = len(args)
            break
        if parts and isinstance(parts[0], str) and parts[0].startswith("--") and "=" in parts[0]:
            key, rest = parts[0].split("=", 1)
            val_parts = ([rest] if rest else []) + parts[1:]
            rendered = _flag_value(key, val_parts)
            if rendered is None:
                bad_flag = True
                rendered = _DUMMY
            out.append(key + "=" + rendered)
            flags[key] = val_parts
            i += 1
            continue
        if text in VALUE_FLAGS:
            vp = _arg_parts(args[i + 1]) if i + 1 < len(args) else [""]
            if i + 1 < len(args):
                i += 1
            rendered = _flag_value(text, vp)
            if rendered is None:
                bad_flag = True
                rendered = _DUMMY
            out.append(text)
            out.append(rendered)
            flags[text] = vp
            i += 1
            continue
        if text is not None and text.startswith("-") and len(text) > 1:
            out.append(text)
            i += 1
            continue
        slots.append(len(out))
        pos.append(parts)
        out.append(None)
        i += 1
    if not pos:
        return ("no",)
    verb = _join_known(pos[0])
    if not verb:
        return ("no",)
    role = _k_role(verb, pos)
    if role == "ro":
        return ("ro",)
    if role == "bad":
        # A mutation that is not read-only is classified, never dropped. An unknown flag value
        # still leaves the whole tuple unbounded.
        if bad_flag:
            return ("no",)
        return ("aux", verb, pos, flags, stdin)
    if role == "no" or bad_flag:
        return ("no",)
    for n, parts in enumerate(pos):
        rendered = _render_pos(verb, n, parts)
        if rendered is None:
            return ("no",)
        out[slots[n]] = rendered
    if cmd is not None:
        for arg in cmd:
            text = _join_known(_arg_parts(arg))
            if text is None:
                return ("no",)
            out.append(text)
    aimed = flags.get("-f", flags.get("--filename"))
    use_stdin = stdin if isinstance(stdin, str) else None
    unbounded = False
    if verb in ("apply", "create", "replace") and aimed is not None:
        target = _join_known(aimed)
        if target == "-":
            # Patches (-p / --patch) never come through here. An unknown patch stays ("no",).
            use_stdin, unbounded = _manifest_from_stdin(stdin)
            if use_stdin is None:
                return ("no",)
    return ("main", ["kubectl"] + out, use_stdin, unbounded)


class _Arith(object):
    def __init__(self, runner, text, depth=0):
        self.r = runner
        self.s = text
        self.n = len(text)
        self.i = 0
        self.assign = True
        self.depth = depth

    def value(self):
        self._ws()
        if self.i >= self.n:
            return None
        got = self._or()
        self._ws()
        if got is None or self.i < self.n:
            return None
        return got

    def _ws(self):
        while self.i < self.n and self.s[self.i] in " \t\n\r":
            self.i += 1

    def _eat(self, tok):
        self._ws()
        if not self.s.startswith(tok, self.i):
            return False
        nxt = self.i + len(tok)
        if tok in "+-*/<>!=" and nxt < self.n and self.s[nxt] == tok[-1]:
            return False
        self.i = nxt
        return True

    def _or(self):
        left = self._and()
        if left is None:
            return None
        saw = False
        while self._starts("||"):
            saw = True
            self.i += 2
            if left != 0:
                saved = self.assign
                self.assign = False
                if self._and() is None:
                    self.assign = saved
                    return None
                self.assign = saved
                continue
            right = self._and()
            if right is None:
                return None
            left = 1 if right else 0
        return (1 if left else 0) if saw else left

    def _and(self):
        left = self._not()
        if left is None:
            return None
        saw = False
        while self._starts("&&"):
            saw = True
            self.i += 2
            if left == 0:
                saved = self.assign
                self.assign = False
                if self._not() is None:
                    self.assign = saved
                    return None
                self.assign = saved
                continue
            right = self._not()
            if right is None:
                return None
            left = 1 if right else 0
        return (1 if left else 0) if saw else left

    def _starts(self, tok):
        self._ws()
        return self.s.startswith(tok, self.i)

    def _not(self):
        if self._starts("!") and not self._starts("!="):
            self.i += 1
            got = self._not()
            if got is None:
                return None
            return 0 if got else 1
        return self._cmp()

    def _cmp(self):
        left = self._sum()
        if left is None:
            return None
        while True:
            op = None
            for cand in ("==", "!=", "<=", ">=", "<", ">"):
                if self._starts(cand):
                    op = cand
                    self.i += len(cand)
                    break
            if op is None:
                break
            right = self._sum()
            if right is None:
                return None
            left = { "==": left == right, "!=": left != right, "<=": left <= right, ">=": left >= right,
                     "<": left < right, ">": left > right}[op]
            left = 1 if left else 0
        return left

    def _sum(self):
        left = self._prod()
        if left is None:
            return None
        while True:
            if self._eat("+"):
                right = self._prod()
                if right is None:
                    return None
                left += right
            elif self._eat("-"):
                right = self._prod()
                if right is None:
                    return None
                left -= right
            else:
                break
        return left

    def _prod(self):
        left = self._pow()
        if left is None:
            return None
        while True:
            if self._eat("*"):
                right = self._pow()
                if right is None:
                    return None
                left *= right
            elif self._eat("/"):
                right = self._pow()
                if right is None:
                    return None
                left = _idiv(left, right)
                if left is None:
                    return None
            elif self._eat("%"):
                right = self._pow()
                if right is None:
                    return None
                left = _imod(left, right)
                if left is None:
                    return None
            else:
                break
        return left

    def _pow(self):
        left = self._unary()
        if left is None:
            return None
        if self._starts("**"):
            self.i += 2
            right = self._pow()
            if right is None:
                return None
            return _ipow(left, right)
        return left

    def _unary(self):
        if self._starts("++"):
            self.i += 2
            name = self._ident()
            return None if not name else self._bump(name, 1, True)
        if self._starts("--"):
            self.i += 2
            name = self._ident()
            return None if not name else self._bump(name, -1, True)
        if self._eat("+"):
            return self._unary()
        if self._eat("-"):
            got = self._unary()
            return None if got is None else -got
        return self._primary()

    def _primary(self):
        self._ws()
        if self.i < self.n and self.s[self.i] == "(":
            self.i += 1
            got = self._or()
            if got is None or not self._eat(")"):
                return None
            return got
        if self.i < self.n and (self.s[self.i].isdigit() or self.s.startswith(("0x", "0X"), self.i)):
            return self._number()
        name = self._ident()
        if not name:
            return None
        if self._starts("++"):
            self.i += 2
            return self._bump(name, 1, False)
        if self._starts("--"):
            self.i += 2
            return self._bump(name, -1, False)
        return self._var(name)

    def _number(self):
        if self.s.startswith(("0x", "0X"), self.i):
            j, hexd = self.i + 2, ""
            while j < self.n and self.s[j] in "0123456789abcdefABCDEF":
                hexd += self.s[j]
                j += 1
            if not hexd:
                return None
            self.i = j
            return int(hexd, 16)
        j = self.i
        while j < self.n and self.s[j].isdigit():
            j += 1
        lit = self.s[self.i:j]
        self.i = j
        if len(lit) > 1 and lit[0] == "0":
            if any(c in "89" for c in lit):
                return None
            return int(lit, 8)
        return int(lit, 10)

    def _ident(self):
        self._ws()
        if self.i >= self.n or not (self.s[self.i].isalpha() or self.s[self.i] == "_"):
            return None
        j = self.i + 1
        while j < self.n and (self.s[j].isalnum() or self.s[j] == "_"):
            j += 1
        name = self.s[self.i:j]
        self.i = j
        return name

    def _var(self, name):
        if self.depth > 12:
            return None
        val = self.r.getvar(name)
        if not isinstance(val, str):
            return None
        return _Arith(self.r, val, self.depth + 1).value()

    def _bump(self, name, delta, pre):
        cur = self._var(name)
        if cur is None:
            return None
        if self.assign:
            self.r.setvar(name, str(cur + delta))
        return cur + delta if pre else cur


class _Runner:
    """Walk one inject branch. Records kubectl steps; never runs a subprocess."""

    def __init__(self, root):
        self.root = Path(root).resolve()
        self.scopes = [{}]
        self.pos = []
        self.dollar0 = ""
        self.bash_source = []
        self.functions = {}
        self.cwd = str(self.root)
        self._arith_depth = 0
        self.steps = []
        self.vfs = {}
        self.capture = None
        self.last = _UNK
        self.subshell = False
        self.cond_depth = 0
        self.base_depth = 0
        self.func_depth = 0
        self.returned = False
        self.exited = False
        self.source_stack = []
        self.inject_stack = []
        self.current = None
        self.depth = 0
        self.inherited = None
        self.cmdsub_depth = 0

    def getvar(self, name):
        for scope in reversed(self.scopes):
            if name in scope:
                return scope[name]
        return _MISSING

    def setvar(self, name, val, local=False):
        if local or self.subshell:
            self.scopes[-1][name] = val
            return
        for scope in reversed(self.scopes):
            if name in scope:
                scope[name] = val
                return
        self.scopes[0][name] = val

    def resolve_under(self, raw, base):
        if not isinstance(raw, str) or not raw:
            return None
        cand = Path(raw)
        if not cand.is_absolute():
            if base is None:
                return None
            cand = Path(base) / cand
        if sum(1 for part in cand.parts if part == "..") > _MAX_SOURCE_UP:
            return None
        try:
            real = cand.resolve()
        except OSError:
            return None
        try:
            real.relative_to(self.root)
        except ValueError:
            return None
        return real if real.is_file() else None

    def run_file(self, real, positional, sourced):
        if real in self.source_stack or len(self.source_stack) >= _MAX_STACK:
            raise _Unmapped()
        try:
            text = real.read_text(encoding="utf-8")
        except (OSError, UnicodeDecodeError):
            raise _Unmapped()
        if len(text) > 2000000:
            raise _Unmapped()
        ast = _parse_shell(text)
        self.source_stack.append(real)
        saved = (self.current, list(self.pos), self.dollar0, list(self.bash_source), self.exited, self.returned)
        self.current = real
        self.exited = False
        self.returned = False
        try:
            if sourced:
                self.bash_source = [str(real)] + self.bash_source
            else:
                self.dollar0 = str(real)
                self.pos = list(positional or [])
                self.bash_source = [str(real)]
            self.setvar("BASH_SOURCE", list(self.bash_source))
            self._register(ast)
            self.exec_stmts(ast)
        finally:
            self.source_stack.pop()
            self.current, self.pos, self.dollar0, self.bash_source, self.exited, self.returned = saved
            self.setvar("BASH_SOURCE", list(self.bash_source))

    def _register(self, stmts):
        for node in stmts:
            self._register_one(node)

    def _register_one(self, node):
        if not isinstance(node, tuple):
            return
        kind = node[0]
        if kind == "func":
            self.functions[node[1]] = node[2]
            self._register(node[2])
        elif kind == "if":
            for cond, body in node[1]:
                self._register_one(cond)
                self._register(body)
            if node[2]:
                self._register(node[2])
        elif kind == "for":
            self._register(node[3])
        elif kind == "while":
            self._register_one(node[1])
            self._register(node[2])
        elif kind == "case":
            for _p, body in node[2]:
                self._register(body)
        elif kind in ("group", "sub"):
            self._register(node[1])
        elif kind == "andor":
            self._register_one(node[2])
            self._register_one(node[3])
        elif kind == "pipe":
            for cmd in node[2]:
                self._register_one(cmd)

    def exec_stmts(self, stmts):
        for node in stmts:
            if self.exited and self.func_depth == 0:
                return
            if self.returned and self.cond_depth <= self.base_depth:
                return
            self.exec_one(node)

    def exec_one(self, node):
        kind = node[0]
        if kind == "cmd":
            self._exec_cmd(node)
        elif kind == "andor":
            self.exec_one(node[2])
            self.cond_depth += 1
            try:
                self.exec_one(node[3])
            finally:
                self.cond_depth -= 1
        elif kind == "pipe":
            self._exec_pipe(node[2])
        elif kind == "if":
            self.cond_depth += 1
            try:
                for cond, body in node[1]:
                    self.exec_one(cond)
                    self.exec_stmts(body)
                if node[2]:
                    self.exec_stmts(node[2])
            finally:
                self.cond_depth -= 1
        elif kind == "while":
            self.cond_depth += 1
            try:
                self.exec_one(node[1])
                self.exec_stmts(node[2])
            finally:
                self.cond_depth -= 1
        elif kind == "for":
            self._exec_for(node)
        elif kind == "case":
            self._exec_case(node)
        elif kind == "func":
            self.functions[node[1]] = node[2]
        elif kind == "group":
            self.exec_stmts(node[1])
        elif kind == "sub":
            self._subshell(node[1])
        elif kind == "arith":
            got = self._arith_value(node[1])
            self.last = str(got) if got is not None else _UNK
        else:
            raise _ParseError("node")

    def _subshell(self, stmts):
        saved = (self.cwd, self.subshell)
        self.scopes.append({})
        self.subshell = True
        try:
            self.exec_stmts(stmts)
        finally:
            self.scopes.pop()
            self.cwd, self.subshell = saved

    def _exec_for(self, node):
        _k, var, words, body = node
        vals = []
        for word in words:
            for val in self.expand_word(word):
                if isinstance(val, str) or (isinstance(val, tuple) and val and val[0] == "parts"):
                    vals.append(val)
                else:
                    vals.append(_UNK)
        if len(vals) > _MAX_FOR:
            raise _Unmapped()
        if not vals:
            return
        self.cond_depth += 1
        try:
            for val in vals:
                self.setvar(var, val)
                self.exec_stmts(body)
        finally:
            self.cond_depth -= 1

    def _run_union(self, body):
        self.cond_depth += 1
        try:
            self.exec_stmts(body)
        finally:
            self.cond_depth -= 1

    def _pat_extglob(self, frags):
        raw = "".join(f[1] for f in frags if isinstance(f, tuple) and f and f[0] == "L")
        if _extglob(raw):
            return True
        got = self.expand_one(frags)
        return isinstance(got, str) and _extglob(got)

    def _exec_case(self, node):
        val = self.expand_one(node[1])
        known = isinstance(val, str)
        for patterns, body in node[2]:
            if not known:
                self._run_union(body)
                continue
            definite, uncertain = False, False
            for pattern in patterns:
                if self._pat_extglob(pattern):
                    uncertain = True
                    continue
                pat = self.expand_one(pattern)
                if not isinstance(pat, str):
                    uncertain = True
                    continue
                if fnmatch.fnmatchcase(val, pat):
                    definite = True
                    break
            if definite:
                self.exec_stmts(body)
                return
            if uncertain:
                self._run_union(body)

    def _exec_pipe(self, cmds):
        saved, stages = self.capture, []
        self.capture = stages
        try:
            for cmd in cmds:
                self.exec_one(cmd)
        finally:
            self.capture = saved
        self._interpret(stages)

    def _interpret(self, stages):
        norm = []
        for item in stages:
            argv, stdin = item[0], item[1]
            kind = item[2] if len(item) > 2 else None
            norm.append((argv, stdin, kind))
        saved = self.capture
        self.capture = None
        last_out = _UNK
        try:
            plain = [(a, s if isinstance(s, str) else None) for a, s, _k in norm]
            if self._emit_jsonedit(plain):
                return
            pipe = _MISSING
            for argv, stdin, kind in norm:
                if not argv or not isinstance(argv[0], str):
                    raise _Unmapped()
                if pipe is _MISSING:
                    use = stdin
                elif kind in ("hdoc", "hstr") and (isinstance(stdin, str) or _is_holes(stdin)):
                    use = stdin
                elif isinstance(pipe, str) or _is_holes(pipe):
                    use = pipe
                elif _is_parts(pipe):
                    use = ("holes", tuple(pipe[1]))
                else:
                    use = _UNK
                produced = _stage_stdout(argv, use if isinstance(use, str) or _is_holes(use) else None, kind)
                self._dispatch(argv, use, None, kind)
                stripped = _strip_shell_prefix(list(argv))
                base = stripped[0].rsplit("/", 1)[-1] if stripped and isinstance(stripped[0], str) else ""
                if isinstance(produced, str) or _is_holes(produced):
                    pipe = produced
                elif base in ("sed", "cat") and (isinstance(self.last, str) or _is_parts(self.last)):
                    pipe = self.last
                else:
                    pipe = _UNK
                last_out = pipe
        finally:
            self.capture = saved
        if isinstance(last_out, str):
            self.last = last_out.rstrip("\n")
        elif _is_parts(last_out):
            self.last = _cmd_text(last_out)
        else:
            self.last = _UNK

    def _emit_jsonedit(self, stages):
        interesting = []
        for argv, stdin in stages:
            if not argv:
                continue
            if any(isinstance(a, str) and a.endswith("jsonedit.py") for a in argv):
                interesting.append((argv, stdin))
                continue
            if not isinstance(argv[0], str):
                continue
            base = argv[0].rsplit("/", 1)[-1]
            if base in _AUX or base == "[":
                continue
            interesting.append((argv, stdin))
        if len(interesting) != 3:
            return False
        get, mid, rep = interesting
        if get[0][0].rsplit("/", 1)[-1] != "kubectl" or rep[0][0].rsplit("/", 1)[-1] != "kubectl":
            return False
        if not any(isinstance(a, str) and a.endswith("jsonedit.py") for a in mid[0]) or "env" not in mid[0]:
            return False
        pos, _flags, _cmd = split_args(get[0])
        if not pos or pos[0] != "get" or len(pos) < 2:
            return False
        kind, name = pos[1], pos[2] if len(pos) > 2 else None
        if "/" in kind and name is None:
            kind, name = kind.split("/", 1)
        env_i = mid[0].index("env")
        if env_i + 2 >= len(mid[0]):
            return False
        var, val = mid[0][env_i + 1], mid[0][env_i + 2]
        if not isinstance(var, str) or not isinstance(val, str) or not isinstance(kind, str):
            return False
        ns = []
        if "-n" in get[0]:
            i = get[0].index("-n")
            if i + 1 < len(get[0]):
                ns = ["-n", get[0][i + 1]]
        target = "%s/%s" % (kind, name) if name else kind
        self._handle_k(["kubectl"] + ns + ["set", "env", target, "%s=%s" % (var, val)], None)
        if self._editor_sets_strategy(mid[0]):
            patch = '{"spec":{"strategy":{"type":"Recreate"}}}'
            self._handle_k(["kubectl"] + ns + ["patch", kind] + ([name] if name else [])
                           + ["--type", "merge", "-p", patch], None)
        return True

    def _editor_sets_strategy(self, argv):
        path = next((a for a in argv if isinstance(a, str) and a.endswith("jsonedit.py")), None)
        real = self.resolve_under(path, self.root) if path else None
        if real is None:
            return False
        try:
            return "strategy" in real.read_text(encoding="utf-8")
        except (OSError, UnicodeDecodeError):
            return False

    def _exec_cmd(self, node):
        _k, assigns, words, redirs = node
        if assigns and not words:
            self._do_assigns(assigns, False)
            return
        self._do_assigns(assigns, False)
        argv = []
        for word in words:
            if isinstance(word, tuple) and word and word[0] == "arrw":
                self._do_assigns([("arr", word[1], word[2])], True)
                continue
            argv.extend(self.expand_word(word))
        stdin, out_path, kind = self._redirs(redirs)
        if not argv:
            return
        self._dispatch(argv, stdin, out_path, kind)

    def _do_assigns(self, assigns, local):
        for item in assigns:
            if item[0] == "var":
                # An assignment does not word-split, so a substitution keeps its newlines.
                vals = self.expand_word(_nosplit(item[2]))
                if len(vals) == 1 and isinstance(vals[0], str):
                    val = vals[0]
                elif len(vals) == 1 and isinstance(vals[0], tuple) and vals[0] and vals[0][0] == "parts":
                    val = vals[0]
                elif not vals:
                    val = ""
                elif any(not isinstance(v, str) for v in vals):
                    val = _UNK
                else:
                    val = " ".join(vals)
                self.setvar(item[1], val, local)
            else:
                elems = []
                for word in item[2]:
                    for val in self.expand_word(word):
                        if isinstance(val, str):
                            elems.append(val)
                        elif isinstance(val, tuple) and val and val[0] == "parts":
                            elems.append(val)
                        else:
                            elems.append(_UNK)
                self.setvar(item[1], elems, local)

    def _redirs(self, redirs):
        stdin, out_path, kind = None, None, None
        for red in redirs:
            if red[0] == "hdoc":
                body = red[1].get("body") or ""
                if not red[1].get("quoted"):
                    expanded = self._expand_heredoc(body)
                    stdin = expanded if isinstance(expanded, str) or _is_holes(expanded) else _UNK
                else:
                    stdin = body
                kind = "hdoc"
            elif red[0] == "redir":
                op, _fd, target = red[1], red[2], red[3]
                vals = self.expand_word(target) if target else []
                text = vals[0] if vals else None
                if op == "<" and isinstance(text, str):
                    got = self.vfs.get(os.path.normpath(text), self.vfs.get(text))
                    if isinstance(got, str):
                        stdin, kind = got, "file"
                elif op == "<":
                    stdin, kind = _UNK, "file"
                elif op == "<<<":
                    if isinstance(text, str):
                        stdin = text
                    elif isinstance(text, tuple) and len(text) == 2 and text[0] == "parts":
                        stdin = ("holes", tuple(text[1]))
                    elif text is None:
                        stdin = ("holes", (None,))
                    else:
                        stdin = _UNK
                    kind = "hstr"
                elif op in (">", ">>") and isinstance(text, str) and text != "/dev/null":
                    out_path = text
        return stdin, out_path, kind

    def _expand_heredoc(self, body):
        lx, frags = _Lexer(body), []
        lx.n = len(body)
        while lx.i < lx.n:
            if body[lx.i] == "\\" and lx.i + 1 < lx.n:
                frags.append(("L", body[lx.i + 1]))
                lx.i += 2
            elif body[lx.i] == "$":
                frags.append(lx._read_dollar(False))
            else:
                frags.append(("L", body[lx.i]))
                lx.i += 1
        vals = self.expand_word(tuple(frags))
        if not vals or all(isinstance(v, str) for v in vals):
            return "".join(vals)
        if len(vals) == 1 and isinstance(vals[0], tuple) and vals[0][0] == "parts":
            return ("holes", tuple(vals[0][1]))
        if len(vals) == 1 and vals[0] is None:
            return ("holes", (None,))
        return None

    def _dispatch(self, argv, stdin, out_path, stdin_kind=None):
        argv = _strip_shell_prefix(list(argv))
        if argv is None:
            self.last = _UNK
            return
        if not argv:
            return
        raw = argv[0]
        if raw is None or not isinstance(raw, str):
            if self.capture is not None:
                self.capture.append((list(argv), stdin if isinstance(stdin, str) else None, stdin_kind))
                return
            raise _Unmapped()
        base = raw.rsplit("/", 1)[-1]
        if base == "exec" and base not in self.functions and raw not in self.functions and len(argv) > 1:
            rest = argv[1:]
            if rest and isinstance(rest[0], str) and rest[0] == "--":
                rest = rest[1:]
            if rest and isinstance(rest[0], str) and rest[0].startswith("-"):
                raise _Unmapped()
            if rest:
                self._dispatch(rest, stdin, out_path, stdin_kind)
            return
        if base in self.functions or raw in self.functions:
            saved_in = self.inherited
            if isinstance(stdin, str) or stdin is _UNK or _is_holes(stdin):
                self.inherited = stdin
            try:
                self._call(base if base in self.functions else raw, argv[1:])
            finally:
                self.inherited = saved_in
            return
        if self.capture is not None:
            if base == "cat" and out_path and isinstance(stdin, str):
                self.vfs[os.path.normpath(out_path)] = stdin
            if stdin is _UNK:
                kept = _UNK
            elif isinstance(stdin, str) or _is_holes(stdin):
                kept = stdin
            else:
                kept = None
            self.capture.append((list(argv), kept, stdin_kind))
            return
        if base in ("source", "."):
            if len(argv) < 2 or not isinstance(argv[1], str):
                raise _Unmapped()
            if self.cwd is None and not Path(argv[1]).is_absolute():
                raise _Unmapped()
            real = self.resolve_under(argv[1], self.cwd)
            if real is None:
                raise _Unmapped()
            self.run_file(real, None, True)
            return
        if base in ("bash", "sh"):
            self._invoke_shell(argv)
            return
        if base == "kubectl":
            passed = stdin if isinstance(stdin, str) or stdin is _UNK or _is_holes(stdin) else None
            self._handle_k(list(argv), passed)
            return
        if base == "cat" and out_path and isinstance(stdin, str):
            self.vfs[os.path.normpath(out_path)] = stdin
            self.last = stdin
            return
        if base in _AUX or base == "[":
            if self.cmdsub_depth and base == "awk" and not _awk_readonly(argv):
                raise _Unmapped()
            if self.cmdsub_depth and base == "cat":
                self.last = self._cat_value(argv, stdin)
                return
            self._aux(base, self._strings(argv))
            return
        if self.cmdsub_depth and self._sub_tool(base, argv, stdin):
            return
        raise _Unmapped()

    def _strings(self, argv):
        return list(argv)

    def _invoke_shell(self, argv):
        args = []
        for arg in argv:
            if not isinstance(arg, str):
                raise _Unmapped()
            args.append(arg)
        if len(args) >= 2 and args[1].endswith(".sh"):
            self._invoke_script(args[1], args[2:])
            return
        if len(args) >= 3 and args[1] == "-c":
            self._inline(args[2], args[3:])
            return
        raise _Unmapped()

    def _invoke_script(self, path, args):
        if not (len(args) >= 2 and args[0] == "inject"):
            raise _Unmapped()
        base = self.current.parent if self.current else self.root
        real = self.resolve_under(path, base) or self.resolve_under(path, self.root)
        if real is None:
            raise _Unmapped()
        key = (str(real), args[1])
        if key in self.inject_stack or len(self.inject_stack) >= _MAX_STACK:
            raise _Unmapped()
        self.inject_stack.append(key)
        try:
            self.run_file(real, ["inject", args[1]], False)
        finally:
            self.inject_stack.pop()

    def _inline(self, text, args):
        if self.depth > 20:
            raise _Unmapped()
        ast = _parse_shell(text)
        saved = list(self.pos)
        self.pos = list(args)
        self.depth += 1
        try:
            self.exec_stmts(ast)
        finally:
            self.depth -= 1
            self.pos = saved

    def _call(self, name, args):
        if self.func_depth > 30 or self.depth > 40:
            raise _Unmapped()
        body = self.functions[name]
        saved = (list(self.pos), self.returned, self.base_depth)
        norm = []
        for arg in args:
            if isinstance(arg, str) or (isinstance(arg, tuple) and arg and arg[0] == "parts"):
                norm.append(arg)
            else:
                norm.append(_UNK)
        self.pos = norm
        self.returned = False
        self.base_depth = self.cond_depth
        self.func_depth += 1
        self.scopes.append({})
        self.depth += 1
        try:
            self.exec_stmts(body)
        finally:
            self.depth -= 1
            self.scopes.pop()
            self.func_depth -= 1
            self.pos, self.returned, self.base_depth = saved

    def _handle_k(self, argv, stdin):
        if not argv or not isinstance(argv[0], str) or argv[0].rsplit("/", 1)[-1] != "kubectl":
            argv = ["kubectl"] + list(argv)
        if stdin is _UNK:
            prepared_stdin = _UNK
        elif isinstance(stdin, str) or _is_holes(stdin):
            prepared_stdin = stdin
        elif isinstance(self.inherited, str) or _is_holes(self.inherited):
            prepared_stdin = self.inherited
        else:
            prepared_stdin = None
        prepared = _k_prepare(argv, prepared_stdin)
        self.last = _UNK
        if prepared[0] == "ro":
            return
        if prepared[0] == "aux":
            self._classify_aux(prepared[1], prepared[2], prepared[3], prepared[4])
            return
        if prepared[0] != "main":
            raise _Unmapped()
        unbounded = prepared[3] if len(prepared) > 3 else False
        self._record_step(prepared[1], prepared[2], unbounded)

    def _record_step(self, argv, stdin, unbounded, keep=False):
        step = {"kubectl": argv}
        if isinstance(stdin, str):
            step["stdin"] = stdin
        if unbounded:
            step["unbounded_paths"] = True
        # Rollout is recorded as a patch so step_info can name the mechanism. That patch is not
        # an Argo CD edit, so a refresh annotation elsewhere in the branch must not relabel it.
        if keep:
            step["keep_mech"] = True
        info = step_info(step)
        if info is None:
            return
        if info[0] == "?":
            raise _Unmapped()
        self.steps.append(step)

    def _classify_aux(self, verb, pos, flags, stdin):
        """Non-read-only rollout, auth, config, or uncordon. Anything still unbounded blanks the tuple."""
        sub = _join_known(pos[1]) if len(pos) > 1 else None
        if verb == "rollout" and (sub in _ROLL_BODY or sub == "undo"):
            body = _ROLL_BODY.get(sub)
            tokens = _resource_tokens(pos[2:]) or [None]
            for token in tokens:
                argv = ["kubectl", "patch", token or "g4-unknown/x"]
                if body is not None:
                    argv += ["-p", json.dumps(body)]
                self._record_step(argv, None, False, True)
            return
        if verb == "uncordon":
            self._record_step(["kubectl", "cordon", "n"], None, False)
            return
        if verb == "auth" and sub == "reconcile":
            self._classify_reconcile(flags, stdin)
            return
        raise _Unmapped()

    def _read_inside(self, raw):
        if not isinstance(raw, str) or not raw or raw == "-":
            return None
        base = self.cwd if isinstance(self.cwd, str) else None
        real = self.resolve_under(raw, base)
        if real is None:
            real = self.resolve_under(raw, str(self.root))
        if real is None:
            return None
        try:
            return real.read_text(encoding="utf-8")
        except (OSError, UnicodeDecodeError):
            return None

    def _classify_reconcile(self, flags, stdin):
        """auth reconcile is apply when the manifest is known, and unknown otherwise."""
        aimed, present = None, False
        for name in ("-f", "--filename"):
            if name in flags:
                present = True
                aimed = _join_known(flags[name])
                break
        partial = False
        if present:
            if not isinstance(aimed, str):
                raise _Unmapped()
            if aimed == "-":
                text, partial = _manifest_from_stdin(stdin)
            else:
                text = self._read_inside(aimed)
        else:
            text, partial = _manifest_from_stdin(stdin)
        if not isinstance(text, str) or not text.strip() or _doc_kinds(text) is None:
            raise _Unmapped()
        self._record_step(["kubectl", "apply", "-f", "-"], text, partial)

    def _aux(self, base, argv):
        self.last = _UNK
        if base == "dirname" and len(argv) >= 2 and isinstance(argv[1], str):
            self.last = str(Path(argv[1]).parent)
        elif base == "basename" and len(argv) >= 2 and isinstance(argv[1], str):
            self.last = Path(argv[1]).name
        elif base == "pwd":
            self.last = self.cwd if isinstance(self.cwd, str) else _UNK
        elif base == "cd":
            if len(argv) < 2 or not isinstance(argv[1], str) or (self.cwd is None and not Path(argv[1]).is_absolute()):
                self.cwd = None
            else:
                dest = Path(argv[1])
                if not dest.is_absolute():
                    dest = Path(self.cwd) / dest
                self.cwd = os.path.normpath(str(dest))
            self.last = ""
        elif base == "echo":
            text = _echo_out(argv)
            self.last = text[:-1] if isinstance(text, str) and text.endswith("\n") else (text if isinstance(text, str) else _UNK)
        elif base == "printf":
            text = _printf_out(argv)
            self.last = text.rstrip("\n") if isinstance(text, str) else _UNK
        elif base == "shift":
            n = int(argv[1]) if len(argv) >= 2 and str(argv[1]).isdigit() else 1
            self.pos = self.pos[n:]
        elif base == "return":
            if self.cond_depth == self.base_depth:
                self.returned = True
        elif base == "exit":
            if self.func_depth > 0:
                if self.cond_depth == self.base_depth:
                    self.returned = True
            elif self.cond_depth == self.base_depth:
                self.exited = True
        elif base in ("export", "local"):
            for arg in argv[1:]:
                if isinstance(arg, tuple) and arg and arg[0] == "parts":
                    head = arg[1][0] if arg[1] else None
                    if isinstance(head, str) and "=" in head:
                        name = head.split("=", 1)[0]
                        if re.match(r"^[A-Za-z_][A-Za-z0-9_]*$", name):
                            self.setvar(name, _UNK, base == "local")
                    continue
                if arg is None or arg is _UNK:
                    continue
                if not isinstance(arg, str):
                    continue
                if "=" in arg:
                    name, val = arg.split("=", 1)
                    if re.match(r"^[A-Za-z_][A-Za-z0-9_]*$", name):
                        self.setvar(name, val, base == "local")
                elif base == "local" and re.match(r"^[A-Za-z_][A-Za-z0-9_]*$", arg):
                    self.setvar(arg, "", True)

    def expand_one(self, frags):
        vals = self.expand_word(frags)
        if not vals:
            return ""
        if all(isinstance(v, str) for v in vals):
            return vals[0] if len(vals) == 1 else " ".join(vals)
        return None

    def expand_word(self, frags):
        fields = [[]]

        def add_piece(piece):
            fields[-1].append(piece)

        def add_scalar(val, split):
            if val is _UNK or val is _MISSING or val is None:
                add_piece(None)
                return
            if isinstance(val, tuple) and val and val[0] == "parts":
                for piece in val[1]:
                    add_piece(piece if isinstance(piece, str) else None)
                return
            if not isinstance(val, str):
                add_piece(None)
                return
            if split:
                parts = [p for p in re.split(r"[ \t\n]+", val) if p]
                if not parts:
                    return
                add_piece(parts[0])
                for part in parts[1:]:
                    fields.append([part])
            else:
                add_piece(val)

        def add_many(vals, split=False):
            if not vals:
                return
            for i, val in enumerate(vals):
                if i:
                    fields.append([])
                add_scalar(_UNK if val is _UNK or val is None else val, split)

        for frag in frags:
            kind = frag[0]
            if kind == "L":
                add_scalar(frag[1], False)
            elif kind == "V":
                add_scalar(self.getvar(frag[1]), frag[2] if len(frag) > 2 else False)
            elif kind == "N":
                add_scalar(self._positional(frag[1]), frag[2] if len(frag) > 2 else False)
            elif kind == "S" and frag[1] == "@":
                add_many(list(self.pos), _flag(frag))
            elif kind == "S" and frag[1] == "*":
                if any(not isinstance(v, str) for v in self.pos):
                    add_scalar(_UNK, False)
                else:
                    add_scalar(" ".join(self.pos), False)
            elif kind == "S" and frag[1] == "#":
                add_scalar(str(len(self.pos)), False)
            elif kind == "S":
                add_scalar(_UNK, False)
            elif kind == "A":
                self._add_at(frag, add_scalar, add_many)
            elif kind == "I":
                add_scalar(self._index(frag[1], frag[2]), False)
            elif kind == "Def":
                add_scalar(self._expand_def(frag), _flag(frag))
            elif kind == "C":
                add_scalar(self._cmdsub(frag[1]), _flag(frag))
            elif kind == "M":
                add_scalar(self._arith_text(frag[1]), _flag(frag))
            elif kind == "Len":
                add_scalar(self._length(frag[1]), False)
            elif kind in ("Pat", "Rep", "Sub", "Case", "At", "Ind", "Prefs", "Keys"):
                self._add_exp(frag, add_scalar, add_many)
            else:
                add_scalar(_UNK, False)
        out = []
        for field in fields:
            if not field:
                continue
            if any(piece is None for piece in field):
                parts, buf = [], ""
                for piece in field:
                    if piece is None:
                        if buf:
                            parts.append(buf)
                            buf = ""
                        if not parts or parts[-1] is not None:
                            parts.append(None)
                    else:
                        buf += piece
                if buf:
                    parts.append(buf)
                out.append(None if all(part is None for part in parts) else ("parts", parts))
            else:
                out.append("".join(field))
        return out

    def _positional(self, n):
        if n == 0:
            return self.dollar0
        if 1 <= n <= len(self.pos):
            val = self.pos[n - 1]
            return _UNK if val is None else val
        return _MISSING

    def _index_key(self, idx):
        if isinstance(idx, str):
            text = idx
        elif isinstance(idx, tuple):
            text = self._frag_text(idx)
            if text is None:
                return None
        else:
            return None
        return self._arith_value(text)

    def _index(self, name, idx):
        val = self.getvar(name)
        if not isinstance(val, list):
            return _UNK
        key = self._index_key(idx)
        if key is None:
            return _UNK
        if key < 0:
            key += len(val)
        if 0 <= key < len(val):
            item = val[key]
            return item if isinstance(item, str) or (isinstance(item, tuple) and item and item[0] == "parts") else _UNK
        return _UNK

    def _frag_text(self, frags):
        if not frags:
            return ""
        vals = self.expand_word(tuple(frags))
        if any(not isinstance(v, str) for v in vals):
            return None
        return "".join(vals)

    def _state(self, base):
        kind = base[0]
        if kind == "Ind":
            inner = self._state(base[1])
            if inner[0] != "str" or not re.match(r"^[A-Za-z_][A-Za-z0-9_]*$", inner[1]):
                return ("unk",)
            return self._state(("V", inner[1]))
        if kind == "V":
            val = self.getvar(base[1])
            if val is _MISSING:
                return ("miss",)
            if isinstance(val, str):
                return ("str", val)
            if isinstance(val, list):
                if val and isinstance(val[0], str):
                    return ("str", val[0])
                return ("unk",)
            return ("unk",)
        if kind == "N":
            val = self._positional(base[1])
            if val is _MISSING:
                return ("miss",)
            if isinstance(val, str):
                return ("str", val)
            return ("unk",)
        if kind == "S":
            if base[1] == "#":
                return ("str", str(len(self.pos)))
            if base[1] == "*":
                if any(not isinstance(v, str) for v in self.pos):
                    return ("unk",)
                return ("str", " ".join(self.pos))
            if base[1] == "@":
                return ("list", [v if isinstance(v, str) else _UNK for v in self.pos])
            return ("unk",)
        if kind == "A":
            val = self.getvar(base[1])
            if not isinstance(val, list):
                return ("unk",)
            items = [x if isinstance(x, str) else _UNK for x in val]
            if base[2] == "@":
                return ("list", items)
            if any(x is _UNK for x in items):
                return ("unk",)
            return ("str", " ".join(items))
        if kind == "I":
            val = self._index(base[1], base[2])
            if isinstance(val, str):
                return ("str", val)
            return ("unk",)
        return ("unk",)

    def _expand_def(self, frag):
        base, op, word = frag[1], frag[2], frag[3]
        state = self._state(base)
        if state[0] == "unk" or state[0] == "list":
            return _UNK
        unset = state[0] == "miss"
        text = "" if unset else state[1]
        empty = text == ""

        def word_value():
            return self._frag_text(word)

        if op in ("-", ":-") and (unset or (op == ":-" and empty)):
            got = word_value()
            return got if got is not None else _UNK
        if op in ("+", ":+"):
            use_word = (op == "+" and not unset) or (op == ":+" and not unset and not empty)
            if use_word:
                got = word_value()
                return got if got is not None else _UNK
            return ""
        if op in ("=", ":=") and (unset or (op == ":=" and empty)):
            got = word_value()
            if got is None or not self._assign_base(base, got):
                return _UNK
            return got
        if op == "?" and unset or op == ":?" and (unset or empty):
            return _UNK
        if unset:
            return _UNK
        return text

    def _assign_base(self, base, value):
        if base[0] == "Ind":
            inner = self._state(base[1])
            if inner[0] == "str" and re.match(r"^[A-Za-z_][A-Za-z0-9_]*$", inner[1]):
                self.setvar(inner[1], value)
                return True
            return False
        if base[0] == "V":
            self.setvar(base[1], value)
            return True
        if base[0] == "I":
            key = self._index_key(base[2])
            cur = self.getvar(base[1])
            if key is None or not isinstance(cur, list):
                return False
            if key < 0:
                key += len(cur)
            if 0 <= key < len(cur):
                cur[key] = value
                self.setvar(base[1], cur)
                return True
        return False

    def _length(self, base):
        if base[0] == "A" and base[2] in ("@", "*"):
            val = self.getvar(base[1])
            return str(len(val)) if isinstance(val, list) else _UNK
        if base[0] == "S" and base[1] in ("@", "*"):
            return str(len(self.pos))
        state = self._state(base)
        if state[0] == "str":
            return str(len(state[1]))
        if state[0] == "list":
            return str(len(state[1]))
        return _UNK

    def _arith_text(self, body):
        got = self._arith_value(body)
        return str(got) if got is not None else _UNK

    def _arith_value(self, body):
        prepared = self._prep_arith(body)
        if prepared is None or self._arith_depth > 8:
            return None
        self._arith_depth += 1
        try:
            return _Arith(self, prepared).value()
        finally:
            self._arith_depth -= 1

    def _prep_arith(self, text):
        if self._arith_depth > 8:
            return None
        out, i, n = [], 0, len(text)
        while i < n:
            if text[i] != "$":
                out.append(text[i])
                i += 1
                continue
            lx = _Lexer(text[i:])
            try:
                frag = lx._read_dollar(False)
            except _ParseError:
                return None
            if frag[0] == "M":
                val = self._arith_text(frag[1])
            else:
                vals = self.expand_word((frag,))
                val = vals[0] if len(vals) == 1 and isinstance(vals[0], str) else None
            if not isinstance(val, str):
                return None
            out.append(val)
            i += lx.i
        return "".join(out)

    def _add_at(self, frag, add_scalar, add_many):
        state = self._state(frag)
        split = _flag(frag)
        if state[0] == "list":
            add_many(state[1], split)
        elif state[0] == "str":
            add_scalar(state[1], split)
        else:
            add_scalar(_UNK, False)

    def _names_with_prefix(self, prefix):
        seen, out = set(), []
        for scope in self.scopes:
            for name in scope:
                if name.startswith(prefix) and name not in seen and re.match(r"^[A-Za-z_][A-Za-z0-9_]*$", name):
                    seen.add(name)
                    out.append(name)
        return out

    def _add_exp(self, frag, add_scalar, add_many):
        kind = frag[0]
        if kind == "Prefs":
            names = self._names_with_prefix(frag[1])
            if frag[2] == "@":
                add_many(names, _flag(frag))
            else:
                add_scalar(" ".join(names), _flag(frag))
            return
        if kind == "Keys":
            val = self.getvar(frag[1])
            if not isinstance(val, list):
                add_scalar(_UNK, False)
                return
            keys = [str(i) for i in range(len(val))]
            if frag[2] == "@":
                add_many(keys, _flag(frag))
            else:
                add_scalar(" ".join(keys), _flag(frag))
            return
        if kind == "Ind":
            state = self._state(("Ind", frag[1]))
            add_scalar(state[1] if state[0] == "str" else _UNK, _flag(frag))
            return
        base = frag[1]
        state = self._state(base)
        if kind == "Sub" and state[0] == "list":
            self._substr_list(state[1], frag, add_many, add_scalar)
            return
        if state[0] == "list":
            outs = []
            for item in state[1]:
                if not isinstance(item, str):
                    outs.append(_UNK)
                else:
                    got = self._op_string(kind, frag, item)
                    outs.append(got if isinstance(got, str) else _UNK)
            add_many(outs, _flag(frag))
            return
        if state[0] != "str":
            add_scalar(_UNK, False)
            return
        got = self._op_string(kind, frag, state[1])
        add_scalar(got if isinstance(got, str) else _UNK, _flag(frag))

    def _op_string(self, kind, frag, text):
        if kind == "Pat":
            pat = self._frag_text(frag[3])
            if pat is None:
                return _UNK
            got = _cut_prefix(text, pat, frag[2] == "##") if frag[2] in ("#", "##") else _cut_suffix(text, pat, frag[2] == "%%")
            return got if isinstance(got, str) else _UNK
        if kind == "Rep":
            pat, rep = self._frag_text(frag[3]), self._frag_text(frag[4])
            if pat is None or rep is None:
                return _UNK
            got = _subst(text, pat, rep, frag[2])
            return got if isinstance(got, str) else _UNK
        if kind == "Case":
            pat = self._frag_text(frag[3]) if frag[3] else ""
            if frag[3] and pat is None:
                return _UNK
            got = _casemod(text, frag[2], pat)
            return got if isinstance(got, str) else _UNK
        if kind == "At":
            op = self._frag_text(frag[2])
            if not op:
                return _UNK
            if op == "Q":
                return _bash_q(text)
            if op == "U":
                return text.upper()
            if op == "u":
                return text[:1].upper() + text[1:] if text else text
            if op == "L":
                return text.lower()
            if op == "E":
                got = _ansi_c(text)
                return got if isinstance(got, str) else _UNK
            return _UNK
        if kind == "Sub":
            off = self._arith_frags(frag[2])
            if off is None:
                return _UNK
            leng = None
            if frag[3] is not None:
                leng = self._arith_frags(frag[3])
                if leng is None:
                    return _UNK
            return _substr_chars(text, off, leng)
        return _UNK

    def _arith_frags(self, frags):
        text = self._frag_text(frags)
        if text is None:
            return None
        return self._arith_value(text)

    def _substr_list(self, items, frag, add_many, add_scalar):
        off = self._arith_frags(frag[2])
        if off is None:
            add_scalar(_UNK, False)
            return
        leng = None
        if frag[3] is not None:
            leng = self._arith_frags(frag[3])
            if leng is None:
                add_scalar(_UNK, False)
                return
        n = len(items)
        start = n + off if off < 0 else off
        if start < 0 or start > n:
            return
        if leng is None:
            end = n
        elif leng < 0:
            end = n + leng
        else:
            end = start + leng
        if end < start:
            end = start
        add_many(items[start:end])

    def _resolve_file(self, raw):
        """A file strictly inside root after symlinks, or None. Does not read it."""
        if not isinstance(raw, str) or not raw or raw == "-":
            return None
        base = self.cwd if isinstance(self.cwd, str) else None
        real = self.resolve_under(raw, base)
        if real is None:
            real = self.resolve_under(raw, str(self.root))
        return real

    def _read_files(self, raws, stdin):
        """Concatenate file arguments inside root. One path outside root reads nothing."""
        if any(item == "-" for item in raws) and not isinstance(stdin, str):
            return None
        reals = []
        for raw in raws:
            if raw == "-":
                reals.append(None)
                continue
            real = self._resolve_file(raw)
            if real is None:
                return None
            reals.append(real)
        chunks = []
        for real in reals:
            if real is None:
                chunks.append(stdin)
                continue
            try:
                chunks.append(real.read_text(encoding="utf-8"))
            except (OSError, UnicodeDecodeError):
                return None
        return "".join(chunks)

    def _cat_value(self, argv, stdin):
        """cat of known files or known stdin. An option or a path outside root is unknown."""
        files = []
        for arg in argv[1:]:
            if isinstance(arg, str) and arg == "--":
                continue
            if not isinstance(arg, str) or (arg.startswith("-") and arg != "-"):
                return _UNK
            files.append(arg)
        if not files:
            if isinstance(stdin, str):
                return stdin
            if _is_holes(stdin):
                return ("parts", list(stdin[1]))
            return _UNK
        text = self._read_files(files, stdin)
        return text if isinstance(text, str) else _UNK

    def _sed_value(self, argv, stdin):
        plan = _sed_plan(argv)
        if plan[0] == "danger":
            raise _Unmapped()
        if plan[0] != "run":
            return _UNK
        _tag, commands, files = plan
        if files:
            text = self._read_files(files, stdin)
        elif isinstance(stdin, str):
            text = stdin
        else:
            text = None
        if not isinstance(text, str):
            return _UNK
        got = _sed_apply(text, commands)
        return got if got is not None else _UNK

    def _sub_tool(self, base, argv, stdin):
        """A read-only command inside a substitution. True when this command was handled."""
        if base == "git":
            if not _git_rev_parse(argv):
                raise _Unmapped()
            self.last = _UNK
            return True
        if base in ("jq", "yq"):
            if _jq_inplace(argv):
                raise _Unmapped()
            self.last = _UNK
            return True
        if base == "sed":
            self.last = self._sed_value(argv, stdin)
            return True
        if base in _SUB_VALUE_TOOLS:
            self.last = _UNK
            return True
        return False

    def _cmdsub(self, text):
        if self.depth > 20:
            return _UNK
        ast = _parse_shell(text)
        saved = (self.cwd, self.last, self.subshell, self.exited, self.returned)
        self.scopes.append({})
        self.subshell = True
        self.last = _UNK
        self.depth += 1
        self.cmdsub_depth += 1
        try:
            self.exec_stmts(ast)
            result = self.last
        finally:
            self.depth -= 1
            self.cmdsub_depth -= 1
            self.scopes.pop()
            self.cwd, self.last, self.subshell, self.exited, self.returned = saved
        return _cmd_text(result)


def _collect_steps(script, variant, root):
    root_r = Path(root).resolve()
    runner = _Runner(root_r)
    real = runner.resolve_under(script, root_r)
    if real is None:
        raise _Unmapped()
    runner.cwd = str(root_r)
    runner.run_file(real, ["inject", variant], False)
    return runner.steps


def _manifest_kinds(text, tables):
    found, saw = [], False
    for kind, _paths in yaml_docs(text):
        saw = True
        if not kind:
            return None
        plural = to_plural(kind, tables)
        if not plural:
            return None
        found.append(plural)
    return found if saw else None


def _step_kinds(step, mech, tables):
    """Plural kinds a recorded kubectl step touches, [] when it names none, None when unknown."""
    argv = step["kubectl"]
    pos, flags, _cmd = split_args(argv)
    if not pos:
        return None
    verb = pos[0]
    stdin = step.get("stdin")
    if mech == "git_commit":
        if isinstance(stdin, str) and stdin.strip():
            return _manifest_kinds(stdin, tables)
        return []
    if verb in ("cordon", "drain", "taint"):
        raw = ["node"]
    elif verb == "exec":
        raw = ["pod"]
    elif verb == "set":
        raw = [res_kind(pos[2])] if len(pos) > 2 else [None]
    elif verb in ("apply", "create", "replace"):
        aimed = flags.get("-f", flags.get("--filename"))
        if aimed == "-" and isinstance(stdin, str) and stdin.strip():
            return _manifest_kinds(stdin, tables)
        raw = [res_kind(pos[1])] if len(pos) > 1 else [None]
    else:
        raw = [res_kind(pos[1])] if len(pos) > 1 else [None]
    out = []
    for kind in raw:
        plural = to_plural(kind, tables) if kind else None
        if not plural:
            return None
        out.append(plural)
    return out


def _quota_kinds(step):
    """kafka-configs --alter names a quota subject. users and clients are recorded as kafkausers."""
    text = " ".join(step["kubectl"])
    if "kafka-configs" not in text or "--alter" not in text:
        return set()
    found = re.search(r"--entity-type\s+(\S+)", text)
    if not found:
        return set()
    return {"users": {"kafkausers"}, "clients": {"kafkausers"}, "topics": {"kafkatopics"},
            "brokers": {"kafkas"}}.get(found.group(1), set())


def _steps_to_fault(steps, tables):
    if not steps:
        return dict(_BLANK)
    refresh = any("argocd.argoproj.io/refresh" in arg for step in steps for arg in step["kubectl"])
    kinds, mechs, paths = set(), set(), set()
    unknown_kind, unknown_path = False, False
    for step in steps:
        info = step_info(step)
        if info is None:
            continue
        mech, pathset = info
        if mech == "?":
            return dict(_BLANK)
        step_kinds = _step_kinds(step, mech, tables)
        if (mech == "patch_field" and refresh and not step.get("keep_mech") and step_kinds
                and all(k != "applications" for k in step_kinds)):
            mech = "edit_outside_git"
        if mech == "git_commit" and pathset is None and not step.get("stdin"):
            pathset = set()
        if step.get("unbounded_paths"):
            pathset = None
        if step_kinds is None:
            unknown_kind = True
        else:
            kinds.update(step_kinds)
        kinds.update(_quota_kinds(step))
        mechs.add(mech)
        if pathset is None:
            unknown_path = True
        else:
            paths.update(pathset)
    if not mechs:
        return dict(_BLANK)
    return {"kinds": None if unknown_kind or not kinds else frozenset(kinds),
            "mechanisms": frozenset(mechs),
            "paths": None if unknown_path or not paths else frozenset(paths)}


def fault_from_script(script, variant, root, tables):
    """The inject branch of one fault script -> {kinds, mechanisms, paths}, each a frozenset or None.

    script is a path relative to root, or absolute and inside root. Text is read only. This never raises and
    never prints: a missing script, a path outside root, a cycle, or an inject branch that cannot be classified
    comes back unknown.
    """
    try:
        if not isinstance(script, str) or not script or not isinstance(variant, str) or not variant:
            return dict(_BLANK)
        if not isinstance(root, (str, Path)) or not str(root):
            return dict(_BLANK)
        return _steps_to_fault(_collect_steps(script, variant, root), tables)
    except Exception:
        return dict(_BLANK)


def ref_tuple(row, schema, tables, root=None):
    if schema == "t1":
        rc, kd = row.get("reference_cause"), row.get("kind")
        cause = ref_cause_set(rc + " " + (kd if isinstance(kd, str) else ""), tables) if isinstance(rc, str) else None
    else:
        cause = ref_cause_set(row.get("expected_cause"), tables)
    entry = tables["faults"].get(script_variant(row, schema) or "")
    if entry is not None:
        return {"cause": cause, "kinds": frozenset(entry["kinds"]), "mechanisms": frozenset(entry["mechanisms"]),
                "paths": frozenset(entry["paths"])}
    if root is None:
        root = str(HERE.parent)
    rel, variant = _row_script(row, schema)
    got = fault_from_script(rel, variant, root, tables) if rel and variant else dict(_BLANK)
    return {"cause": cause, "kinds": got["kinds"], "mechanisms": got["mechanisms"], "paths": got["paths"]}


def load_json_rows(path):
    """.json (an array of objects), .jsonl or .enc -> [(line or position, row)]."""
    if str(path).endswith(".json"):
        try:
            data = json.loads(Path(path).read_text(encoding="utf-8"))
        except (OSError, UnicodeDecodeError):
            raise InputError(path, None, "file") from None
        except ValueError:
            raise InputError(path, None, "json") from None
        if not isinstance(data, list) or not all(isinstance(r, dict) for r in data):
            raise InputError(path, None, "rows")
        return list(enumerate(data, 1))
    return numbered(path)


def load_reference(spec, i, cfg, tables):
    where = f"references[{i}]"
    for k in ("name", "path"):
        if not isinstance(spec.get(k), str) or not spec[k]:
            raise InputError(cfg, None, f"{where}.{k}")
    if spec.get("schema") not in ("t1", "dev"):
        raise InputError(cfg, None, f"{where}.schema")
    if "root" in spec and spec.get("root") is not None:
        if not isinstance(spec.get("root"), str) or not spec["root"]:
            raise InputError(cfg, None, f"{where}.root")
        root = spec["root"]
    else:
        root = str(HERE.parent)
    rows = load_json_rows(spec["path"])
    for n, r in rows:
        if not isinstance(r, dict):
            raise InputError(spec["path"], n, "row")
    return [ref_tuple(r, spec["schema"], tables, root) for _, r in rows]


# ------------------------------------------------------------------ the G4 drafts

def load_g4(g4, cfg, tables):
    if not isinstance(g4, dict):
        raise InputError(cfg, None, "g4")
    for k in ("scenarios", "keys"):
        if not isinstance(g4.get(k), str) or not g4[k]:
            raise InputError(cfg, None, f"g4.{k}")
    sp, kp = g4["scenarios"], g4["keys"]
    scen, seen = [], set()
    for n, row in numbered(sp):
        rid = row.get("id")
        if not isinstance(rid, str) or not rid or rid in seen:
            raise InputError(sp, n, "id")
        seen.add(rid)
        inj = row.get("inject")
        if not (isinstance(inj, list) and inj):
            raise InputError(sp, n, "inject")
        for st in inj:
            if not (isinstance(st, dict) and isinstance(st.get("kubectl"), list) and st["kubectl"]
                    and all(isinstance(a, str) for a in st["kubectl"])):
                raise InputError(sp, n, "inject")
            if "stdin" in st and not isinstance(st["stdin"], str):
                raise InputError(sp, n, "inject")
        scen.append((rid, inj))
    keys, kseen = {}, set()
    for n, row in numbered(kp):
        rid = row.get("id")
        if not isinstance(rid, str) or not rid or rid in kseen:
            raise InputError(kp, n, "id")
        kseen.add(rid)
        for f in ("cause_id", "resource_kind"):
            if not isinstance(row.get(f), str) or not row[f]:
                raise InputError(kp, n, f)
        if not isinstance(row.get("injection_params"), dict):
            raise InputError(kp, n, "injection_params")
        keys[rid] = row
    if kseen != seen:
        raise InputError(kp, None, "id")
    return [(rid, derive(inj, keys[rid]["injection_params"], keys[rid]["resource_kind"], keys[rid]["cause_id"],
                         tables)) for rid, inj in scen]


# ------------------------------------------------------------------ comparison

def mech_match(g, refset, tables):
    if g is None or refset is None:
        return True
    return any(g == r or frozenset((g, r)) in tables["_compat"] for r in refset)


def collides_ref(g, r, tables):
    if r["cause"] is not None and g["cause"] not in r["cause"]:
        return False
    if r["kinds"] is not None and g["kind"] is not None and g["kind"] not in r["kinds"]:
        return False
    if not mech_match(g["mechanism"], r["mechanisms"], tables):
        return False
    if r["paths"] is not None and g["paths"] is not None and not (r["paths"] & g["paths"]):
        return False
    return True


def collides_g4(a, b):
    if a["cause"] != b["cause"]:
        return False
    if a["kind"] is not None and b["kind"] is not None and a["kind"] != b["kind"]:
        return False
    if a["mechanism"] is not None and b["mechanism"] is not None and a["mechanism"] != b["mechanism"]:
        return False
    if a["paths"] is not None and b["paths"] is not None and a["paths"] != b["paths"]:
        return False
    return True


def run(cfgpath, out):
    try:
        cfg = json.loads(Path(cfgpath).read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError):
        raise InputError(cfgpath, None, "file") from None
    except ValueError:
        raise InputError(cfgpath, None, "json") from None
    if not isinstance(cfg, dict):
        raise InputError(cfgpath, None, "config")
    if not isinstance(cfg.get("tables"), str) or not cfg["tables"]:
        raise InputError(cfgpath, None, "tables")
    refs = cfg.get("references")
    if not isinstance(refs, list) or not refs or not all(isinstance(s, dict) for s in refs):
        raise InputError(cfgpath, None, "references")
    names = [s.get("name") for s in refs]
    if not all(isinstance(n, str) and n for n in names) or len(set(names)) != len(names) or "g4" in names:
        raise InputError(cfgpath, None, "references.name")
    tables = load_tables(cfg["tables"], cfgpath)
    drafts = load_g4(cfg.get("g4"), cfgpath, tables)
    loaded = [(s["name"], load_reference(s, i, cfgpath, tables)) for i, s in enumerate(refs)]
    lines, flags, anyflag = [f"tables sha256 {tables['_sha']}"], [], False
    for name, rows in loaded:
        un = {"cause": 0, "kind": 0, "mechanism": 0, "paths": 0}
        for r in rows:
            un["cause"] += r["cause"] is None
            un["kind"] += r["kinds"] is None
            un["mechanism"] += r["mechanisms"] is None
            un["paths"] += r["paths"] is None
        hit = [rid for rid, g in drafts if any(collides_ref(g, r, tables) for r in rows)]
        lines.append(f"counts {name}: rows={len(rows)} unmapped cause={un['cause']} kind={un['kind']} "
                     f"mechanism={un['mechanism']} paths={un['paths']} flagged={len(hit)}")
        flags += [f"flag {rid} {name}" for rid in hit]
    un = {"kind": 0, "mechanism": 0, "paths": 0}
    for _, g in drafts:
        un["kind"] += g["kind"] is None
        un["mechanism"] += g["mechanism"] is None
        un["paths"] += g["paths"] is None
    late, pairs = [], 0
    for j in range(len(drafts)):
        hit = False
        for i in range(j):
            pairs += 1
            hit = hit or collides_g4(drafts[i][1], drafts[j][1])
        if hit:
            late.append(drafts[j][0])
    lines.append(f"counts g4 vs g4: drafts={len(drafts)} unmapped kind={un['kind']} mechanism={un['mechanism']} "
                 f"paths={un['paths']} pairs={pairs} flagged={len(late)}")
    flags += [f"flag {rid} g4" for rid in late]
    for line in lines + flags:
        print(line, file=out)
    return 1 if flags else 0


# ------------------------------------------------------------------ --fields

FIELDS_DEPTH = 3


def fields(path, out):
    rows = [r for _, r in load_json_rows(path)]
    keys = {}

    def walk(path_, v, depth):
        e = keys.setdefault(path_, {"types": set(), "elems": set(), "okeys": {}})
        e["types"].add(tname(v))
        if isinstance(v, list):
            for el in v:
                e["elems"].add(tname(el))
                if isinstance(el, dict):
                    for ok, ov in el.items():
                        e["okeys"].setdefault(ok, set()).add(tname(ov))
        elif isinstance(v, dict) and depth < FIELDS_DEPTH:
            for k, sub in v.items():
                walk(f"{path_}.{k}", sub, depth + 1)

    for r in rows:
        for k, v in r.items():
            walk(k, v, 1)
    print(f"rows {len(rows)}", file=out)
    for k in sorted(keys):
        e = keys[k]
        print(f"key {k}: {'|'.join(sorted(e['types']))}", file=out)
        if e["elems"]:
            print(f"  elements: {'|'.join(sorted(e['elems']))}", file=out)
        for ok in sorted(e["okeys"]):
            print(f"  element key {ok}: {'|'.join(sorted(e['okeys'][ok]))}", file=out)
    return 0


def main(argv=None, out=None):
    argv = sys.argv[1:] if argv is None else argv
    out = out or sys.stdout
    try:
        if len(argv) == 2 and argv[0] == "--fields":
            return fields(argv[1], out)
        if len(argv) == 1 and not argv[0].startswith("-"):
            return run(argv[0], out)
        print("error: usage: g4_disjoint.py CONFIG.json | --fields FILE", file=sys.stderr)
        return 2
    except InputError as e:
        print(e.message(), file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
