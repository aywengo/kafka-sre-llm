#!/usr/bin/env python3
"""G4 disjointness check: G4 tool scenarios against earlier sets and against each other (freeze 2.4, option A).

Each scenario becomes a tuple (cause set, resource kind, mechanism, field paths). A G4 draft collides with a
reference, or with another G4 draft, when all four of these hold:
  1. cause           the draft's cause_id is in the reference's cause set (a fixed keyword table over causal.yaml's
                     ids, applied to the reference's cause text); an unmapped reference cause matches any cause
  2. resource kind   both lowercased and mapped through KIND_ALIASES to the plural form; the reference's kinds come
                     from the fault table; an unknown kind matches any kind
  3. mechanism       one value of the fixed enum in the tables file; the draft's comes from inject (the kubectl verb
                     and what it patches or applies) united with injection_params; the reference's comes from the
                     fault table; an unknown mechanism matches any mechanism
  4. field paths     the set of field paths the injection changes (names, numbers, instance ids ignored); two sets
                     collide when they share a path or when either is unknown
Within G4 every pair is compared on the same tuple with exact equality (unknown still matches anything: fail-closed);
of a colliding pair the later draft (file order) is flagged.

Usage:
  g4_disjoint.py CONFIG.json     run the check
  g4_disjoint.py --fields FILE   print only the schema of a .jsonl, .json (array) or .enc file

Config (JSON):
  g4:         {scenarios, keys}                       tool_scenario and tool_key files (sealed_io schemas), plain or .enc
  references: [{name, path, schema: "t1" | "dev"}]    t1: mcp_harness/scenarios.jsonl rows (inject, reference_cause, kind);
                                                      dev: mcp_harness/m9_dev/scenarios.json (fault, expected_cause)
  tables:     path of g4_disjoint_tables.json (its sha256 is printed)

Output (stdout only): the tables' sha256; per reference set a counts line (rows read, rows with an unmapped cause, kind,
mechanism or field paths, G4 drafts flagged); one G4 line (drafts, unmapped components, pairs, flagged); then one line
per flagged draft: its id and the name of the set. No reference id, script name, cause text or value is printed.
Exit 0 nothing flagged, 1 something flagged, 2 input error (the message names only the file, the line and the field).
Plain text of .enc inputs lives in memory only.
"""
import hashlib
import json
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


def ref_tuple(row, schema, tables):
    if schema == "t1":
        rc, kd = row.get("reference_cause"), row.get("kind")
        cause = ref_cause_set(rc + " " + (kd if isinstance(kd, str) else ""), tables) if isinstance(rc, str) else None
    else:
        cause = ref_cause_set(row.get("expected_cause"), tables)
    e = tables["faults"].get(script_variant(row, schema) or "")
    if e is None:
        return {"cause": cause, "kinds": None, "mechanisms": None, "paths": None}
    return {"cause": cause, "kinds": frozenset(e["kinds"]), "mechanisms": frozenset(e["mechanisms"]),
            "paths": frozenset(e["paths"])}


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
    rows = load_json_rows(spec["path"])
    for n, r in rows:
        if not isinstance(r, dict):
            raise InputError(spec["path"], n, "row")
    return [ref_tuple(r, spec["schema"], tables) for _, r in rows]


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
