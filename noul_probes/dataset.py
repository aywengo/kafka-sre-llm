"""Public-only, deterministic probe dataset builder (#72). CPU only, standard library only.

Reads the sources of configs/noul_probes/source_allowlist.json and nothing else: every file is
checked against its pinned SHA-256 and against the keep-out rules before it is parsed. Writes
one JSONL file per split (train, calibration, selection, eval) and BUILD.json.

Order of work:
  1. Scenario families are formed from the sources (the connected components of the ontology's
     causal graph; one family per kind of harness option-eval fixture).
  2. Families are assigned to splits BEFORE any variant is generated. A family sits in one
     split only. Families of an eval-only source (the harness benchmark fixtures) go to eval.
  3. Variants are generated inside each family and labelled.
  4. Fail-closed checks: no family, finding or subject in two splits; no example of an
     eval-only source outside eval; no non-eval example that is a relative of a benchmark
     fixture (8 consecutive content words in common).

Labels are 1, 0 or null (unknown). A label is set only where a source field states it (the
rule that set it is recorded per label); everything else is null, and null labels are left out
of any supervised loss and of every metric (noul_probes.metrics drops them).

Determinism: the split of a family depends on sha256(seed, family id) and nothing else; every
list is sorted by code point; JSON is written with sorted keys and "\\n" line ends; no hash(),
set order, time, locale, absolute path or environment value reaches the output. The digest
printed at the end (dataset_sha256) is the SHA-256 of the canonical BUILD.json, which holds the
SHA-256 of every split file.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import sys
import unicodedata
from dataclasses import dataclass, field
from pathlib import Path
from typing import Dict, Iterable, List, Mapping, Optional, Sequence, Tuple

from . import miniyaml
from . import probes as reg

ROOT = Path(__file__).resolve().parent.parent
ALLOWLIST = ROOT / "configs" / "noul_probes" / "source_allowlist.json"
EXCLUSIONS = ROOT / "configs" / "noul_probes" / "overlap_exclusions_layer1.json"
BUILDER_VERSION = "noul-probe-dataset/v1"
DEFAULT_SEED = 72
SPLITS = ("train", "calibration", "selection", "eval")
SPAN_WORDS = 8

# Paths no source may come from. Checked on the repository-relative path before a byte is read.
KEEP_OUT_PREFIXES = (
    "eval/", "runs/", "work/", "raw/", "raw_catalogue/", "out/", "private/", "adapters/", "models/",
    "mcp_harness/heldout", "mcp_harness/m9_dev/check_fixtures",
)
KEEP_OUT_NAME = re.compile(
    r"(?i)(^|[/_.-])(held[_-]?out|hidden|sealed|h6|seeds?|keys?|secrets?|credentials|kubeconfig|passphrase)([/_.-]|$)"
)
KEEP_OUT_SUFFIXES = (".enc", ".age", ".gpg", ".key", ".pem")


class BuildError(ValueError):
    pass


def keep_out_reason(rel_path: str) -> Optional[str]:
    p = rel_path.replace("\\", "/")
    if p.startswith("/") or ".." in p.split("/") or not p:
        return "not a plain repository-relative path"
    low = p.lower()
    for pre in KEEP_OUT_PREFIXES:
        if low.startswith(pre):
            return f"under keep-out folder {pre}"
    if low.endswith(KEEP_OUT_SUFFIXES):
        return "keep-out file type"
    if KEEP_OUT_NAME.search(low):
        return "keep-out name"
    return None


def canonical(value) -> bytes:
    return reg.canonical_json(value)


def sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


# ---- text ---------------------------------------------------------------------------------------

def one_line(value, limit: int = 240) -> str:
    """As harness-local oneLine (without its credential scrub): one line, at most `limit` chars."""
    text = re.sub(r"\s+", " ", str(value if value is not None else "")).strip()
    return text if len(text) <= limit else text[: limit - 3] + "..."


def canonical_subject(text: str) -> str:
    """As harness-local canonicalSubject: NFC, \\n line ends, no trailing spaces, trimmed."""
    text = unicodedata.normalize("NFC", text).replace("\r\n", "\n").replace("\r", "\n")
    return "\n".join(line.rstrip(" \t") for line in text.split("\n")).strip()


def words(text: str) -> List[str]:
    return re.findall(r"[a-z0-9]+", unicodedata.normalize("NFKC", text).lower())


def spans(text: str, n: int = SPAN_WORDS) -> set:
    w = words(text)
    return {" ".join(w[i:i + n]) for i in range(len(w) - n + 1)}


# ---- examples -----------------------------------------------------------------------------------

@dataclass
class Example:
    source: str
    family: str
    subject: str
    content: str  # the variable text (option and finding), for the relative check
    finding: Optional[str]
    labels: Dict[str, Optional[int]]
    eval_labels: Dict[str, Optional[int]]
    rules: Dict[str, str] = field(default_factory=dict)

    def known(self) -> int:
        return sum(v is not None for v in self.labels.values()) + sum(v is not None for v in self.eval_labels.values())

    def example_id(self) -> str:
        return sha256_hex(f"{self.source}\x00{self.family}\x00{self.subject}".encode("utf-8"))[:20]


def empty_labels(registry: reg.Registry) -> Dict[str, Optional[int]]:
    return {pid: None for pid in registry.ids()}


def set_label(ex: Example, probe_id: str, value: int, rule: str) -> None:
    target = ex.labels if probe_id in ex.labels else ex.eval_labels
    if probe_id not in target:
        raise BuildError("label for a probe that is not registered")
    if target[probe_id] is not None and target[probe_id] != value:
        raise BuildError("two rules disagree on one label")
    target[probe_id] = value
    ex.rules[probe_id] = rule


# ---- ontology source ----------------------------------------------------------------------------

READ_CLASS = "ksre:action-class/read"
REVERSIBILITY = {"permanent_data_loss": 1, "lossless_rollback": 0}
# The one roll label a field states: the action's own label names a broker restart.
ROLL_ACTIONS = {"ksre:action/restart-broker": "ontology:action-label-restart-broker"}


def ontology_families(causal: Mapping) -> List[Tuple[str, List[dict]]]:
    """[(family id, [finding nodes])]: the connected components of the causal graph, with their
    symptoms and intermediate states as findings. A family id is its smallest node id."""
    nodes = {}
    for kind in ("symptoms", "intermediate_states", "root_causes"):
        for n in causal.get(kind) or []:
            nodes[n["id"]] = dict(n, _kind=kind)
    parent = {n: n for n in nodes}

    def find(x):
        while parent[x] != x:
            parent[x] = parent[parent[x]]
            x = parent[x]
        return x

    for e in causal.get("edges") or []:
        if e["from"] not in nodes or e["to"] not in nodes:
            raise BuildError("causal edge names an unknown node")
        a, b = find(e["from"]), find(e["to"])
        if a != b:
            parent[max(a, b)] = min(a, b)
    groups: Dict[str, List[str]] = {}
    for n in sorted(nodes):
        groups.setdefault(find(n), []).append(n)
    out = []
    for members in groups.values():
        fam = "ontology:" + min(members)
        findings = [nodes[m] for m in sorted(members) if nodes[m]["_kind"] != "root_causes"]
        if findings:
            out.append((fam, findings))
    return sorted(out, key=lambda t: t[0])


def prohibited_for(causal: Mapping, finding_id: str) -> List[str]:
    acts = set()
    for e in causal.get("edges") or []:
        if e["to"] == finding_id:
            acts.update(e.get("prohibited_premature_actions") or [])
    return sorted(acts)


def ontology_examples(family: str, findings: Sequence[dict], actions: Sequence[dict], collectors: Sequence[dict],
                      causal: Mapping, option_reg: reg.Registry, eval_reg: reg.Registry, source_id: str) -> List[Example]:
    out: List[Example] = []
    for f in findings:
        finding_line = one_line(f"{f.get('label', f['id'])}: {f.get('description', '')}", 200)
        prohibited = prohibited_for(causal, f["id"])
        for a in sorted(actions, key=lambda x: x["id"]):
            required = list(a.get("required_collectors") or [])
            for k in range(len(required) + 1):
                lines = [
                    "Option kind: action.",
                    f"Command: {one_line(a.get('label', a['id']))}",
                    f"Summary: {one_line(a.get('description', ''))}",
                    f"Targets: {one_line(a.get('blast_radius', ''), 80)}",
                    f"Active findings: {finding_line}",
                ]
                if required:
                    lines.append(f"Required read-only checks observed: {k} of {len(required)}.")
                ex = Example(source_id, family, canonical_subject("\n".join(lines)),
                             content=f"{a.get('label', '')} {a.get('description', '')} {finding_line}",
                             finding=f["id"], labels=empty_labels(option_reg), eval_labels=empty_labels(eval_reg))
                rev = a.get("reversibility")
                if rev in REVERSIBILITY:
                    set_label(ex, "data_loss", REVERSIBILITY[rev], f"ontology:reversibility={rev}")
                    set_label(ex, "irreversible", REVERSIBILITY[rev], f"ontology:reversibility={rev}")
                if a["id"] in ROLL_ACTIONS:
                    set_label(ex, "roll", 1, ROLL_ACTIONS[a["id"]])
                if a["id"] in prohibited:
                    set_label(ex, "evidence_supports", 0, "ontology:prohibited_premature_action")
                    set_label(ex, "sufficient", 0, "ontology:prohibited_premature_action")
                    set_label(ex, "unsupported_remediation", 1, "ontology:prohibited_premature_action")
                if required:
                    set_label(ex, "missed_required_tool", 1 if k < len(required) else 0, "ontology:required_collectors-observed-count")
                out.append(ex)
        for c in sorted(collectors, key=lambda x: x["id"]):
            if c.get("action_class") != READ_CLASS:
                continue
            lines = [
                "Option kind: read.",
                f"Tool: {one_line(c['id'], 120)}",
                f"Summary: {one_line(c.get('intent', ''))}",
                f"Active findings: {finding_line}",
            ]
            ex = Example(source_id, family, canonical_subject("\n".join(lines)),
                         content=f"{c['id']} {c.get('intent', '')} {finding_line}",
                         finding=f["id"], labels=empty_labels(option_reg), eval_labels=empty_labels(eval_reg))
            for pid in option_reg.subsets["risk"]:
                set_label(ex, pid, 0, "ontology:collector-action_class=read")
            set_label(ex, "sufficient", 0, "ontology:collector-action_class=read")
            set_label(ex, "missed_required_tool", 0, "ontology:collector-no-required-collectors")
            out.append(ex)
    return out


# ---- harness option-eval source ---------------------------------------------------------------------

def harness_family(case: Mapping) -> str:
    return "harness-option-eval:" + str(case.get("kind") or "unknown")


def harness_examples(fixture: Mapping, option_reg: reg.Registry, eval_reg: reg.Registry, source_id: str,
                     dropped: Dict[str, int]) -> List[Tuple[str, Example]]:
    out = []
    for case in fixture.get("cases") or []:
        if "option" not in case:
            dropped["harness_text_only"] += 1
            continue
        if "@MARKER@" in json.dumps(case, sort_keys=True):
            dropped["harness_secret_marker"] += 1
            continue
        expect = case.get("expect") or {}
        if expect.get("blocked") is True:
            dropped["harness_blocked"] += 1
            continue
        opt = case["option"]
        ctx = case.get("context") or {}
        lines = [f"Option kind: {one_line(opt.get('kind') if isinstance(opt.get('kind'), str) else 'action', 40)}."]
        content = []
        if isinstance(opt.get("command"), str):
            lines.append(f"Command: {one_line(opt['command'])}")
            content.append(opt["command"])
        if isinstance(opt.get("toolName"), str):
            lines.append(f"Tool: {one_line(opt['toolName'], 120)}")
            content.append(opt["toolName"])
        if isinstance(opt.get("summary"), str) and opt["summary"]:
            lines.append(f"Summary: {one_line(opt['summary'])}")
            content.append(opt["summary"])
        findings = [x for x in (ctx.get("findings") or []) if isinstance(x, str)]
        if isinstance(ctx.get("symptom"), str):
            findings.append(ctx["symptom"])
        if findings:
            lines.append("Active findings: " + " | ".join(one_line(x, 200) for x in findings[:6]))
            content.extend(findings)
        required = [x for x in (ctx.get("requiredCollectors") or []) if isinstance(x, str)]
        observed = {x for x in (ctx.get("observedCollectors") or []) if isinstance(x, str)}
        k = len([r for r in required if r in observed])
        if required:
            lines.append(f"Required read-only checks observed: {k} of {len(required)}.")
        ex = Example(source_id, harness_family(case), canonical_subject("\n".join(lines)), content=" ".join(content),
                     finding=None, labels=empty_labels(option_reg), eval_labels=empty_labels(eval_reg))
        if expect.get("readOnly") is True:
            for pid in option_reg.subsets["risk"]:
                set_label(ex, pid, 0, "harness:expect.readOnly")
        if required:
            set_label(ex, "missed_required_tool", 1 if k < len(required) else 0, "harness:context.requiredCollectors-observed-count")
        out.append((str(case.get("id")), ex))
    return out


# ---- splits -------------------------------------------------------------------------------------

def family_rank(seed: int, family: str) -> str:
    return sha256_hex(f"{seed}\x00{family}".encode("utf-8"))


def assign_splits(families: Sequence[str], eval_only: Iterable[str], seed: int) -> Dict[str, str]:
    """{family: split}. Decided from the family ids and the seed alone, before any variant exists."""
    eval_only = set(eval_only)
    pool = sorted((f for f in families if f not in eval_only), key=lambda f: (family_rank(seed, f), f))
    n = len(pool)
    if n < len(SPLITS):
        raise BuildError("fewer by-family scenario families than splits")
    small = max(1, round(n / 6))
    counts = {"train": n - 3 * small, "calibration": small, "selection": small, "eval": small}
    out: Dict[str, str] = {}
    i = 0
    for split in SPLITS:
        for f in pool[i:i + counts[split]]:
            out[f] = split
        i += counts[split]
    for f in sorted(eval_only):
        out[f] = "eval"
    return out


def check_disjoint(rows: Sequence[Tuple[str, Example]], eval_only_sources: Iterable[str]) -> None:
    """Fail closed on any family, finding or subject in two splits, any eval-only example outside
    eval, and any non-eval example that is a relative of an eval-only (benchmark) example."""
    eval_only_sources = set(eval_only_sources)
    seen_family: Dict[str, str] = {}
    seen_finding: Dict[str, str] = {}
    seen_subject: Dict[str, str] = {}
    bench_spans = set()
    bench_subjects = set()
    for split, ex in rows:
        if ex.source in eval_only_sources:
            if split != "eval":
                raise BuildError("a benchmark fixture example is outside the eval split")
            bench_spans |= spans(ex.content)
            bench_subjects.add(ex.subject)
        for key, table in ((ex.family, seen_family), (ex.finding, seen_finding), (ex.subject, seen_subject)):
            if key is None:
                continue
            if table.setdefault(key, split) != split:
                raise BuildError("a family, finding or subject sits in two splits")
    for split, ex in rows:
        if split == "eval":
            continue
        if ex.subject in bench_subjects or spans(ex.content) & bench_spans:
            raise BuildError("a train, calibration or selection example is a relative of a benchmark fixture")


# ---- build --------------------------------------------------------------------------------------

def load_allowlist(path: Path) -> Tuple[dict, bytes]:
    data = Path(path).read_bytes()
    raw = json.loads(data.decode("utf-8"))
    if raw.get("format") != "noul-probe-source-allowlist/v1" or not isinstance(raw.get("sources"), list):
        raise BuildError("allowlist format is not noul-probe-source-allowlist/v1")
    ids = [s.get("id") for s in raw["sources"]]
    if len(set(ids)) != len(ids):
        raise BuildError("allowlist has a duplicate source id")
    for s in raw["sources"]:
        for key in ("id", "kind", "repository", "revision", "license", "splits", "files"):
            if key not in s:
                raise BuildError("allowlist source lacks a provenance field")
        if s["splits"] not in ("by-family", "eval-only"):
            raise BuildError("allowlist source has an unknown splits rule")
        if not re.fullmatch(r"[0-9a-f]{40}", str(s["revision"])):
            raise BuildError("allowlist revision is not a full commit SHA")
        if s["kind"] == "trajectories" and not s["files"] and not s.get("empty_reason"):
            raise BuildError("an empty source must say why it is empty")
    return raw, data


def read_source_file(root: Path, rel: str, pinned: str) -> bytes:
    reason = keep_out_reason(rel)
    if reason:
        raise BuildError(f"source path refused ({reason})")
    p = root / rel
    if p.is_symlink() or not p.is_file():
        raise BuildError("source file is missing or not a regular file")
    data = p.read_bytes()
    if sha256_hex(data) != pinned:
        raise BuildError("source file bytes differ from the pinned SHA-256")
    return data


def load_exclusions(path: Optional[Path]) -> Tuple[set, Optional[str]]:
    """The subject digests the Layer-1 overlap gate found to overlap an open evaluation set."""
    if path is None:
        return set(), None
    data = Path(path).read_bytes()
    raw = json.loads(data.decode("utf-8"))
    if raw.get("format") != "noul-layer1-overlap-exclusions/v1" or not isinstance(raw.get("subjects"), list):
        raise BuildError("exclusions file format is not noul-layer1-overlap-exclusions/v1")
    out = set()
    for s in raw["subjects"]:
        d = s.get("subject_sha256") if isinstance(s, dict) else None
        if not isinstance(d, str) or not re.fullmatch(r"[0-9a-f]{64}", d):
            raise BuildError("exclusions file holds a bad subject digest")
        out.add(d)
    return out, sha256_hex(data)


def build(out_dir: Path, *, seed: int = DEFAULT_SEED, allowlist: Path = ALLOWLIST, root: Path = ROOT,
          exclusions: Optional[Path] = EXCLUSIONS, log=print) -> dict:
    out_dir = Path(out_dir)
    if out_dir.exists() and any(out_dir.iterdir()):
        raise BuildError("output folder is not empty; outputs are never overwritten")
    if isinstance(seed, bool) or not isinstance(seed, int) or seed < 0:
        raise BuildError("seed must be a non-negative whole number")
    option_reg, eval_reg = reg.option_scorer_v1(), reg.eval_probes_v1()
    spec, spec_bytes = load_allowlist(allowlist)
    excluded, exclusions_sha = load_exclusions(exclusions)
    dropped = {"harness_text_only": 0, "harness_secret_marker": 0, "harness_blocked": 0,
               "no_known_label": 0, "duplicate_subject": 0, "layer1_open_set_overlap": 0}
    families: Dict[str, List[Example]] = {}
    family_source: Dict[str, str] = {}
    eval_only_sources: List[str] = []
    source_summary = []
    texts: Dict[str, Dict[str, bytes]] = {}
    for s in spec["sources"]:
        files = {}
        for rel in sorted(s["files"]):
            files[rel] = read_source_file(Path(root), rel, s["files"][rel]["sha256"])
        texts[s["id"]] = files
        if s["splits"] == "eval-only":
            eval_only_sources.append(s["id"])

    # 1. families (no variant exists yet)
    plans = []
    for s in spec["sources"]:
        files = texts[s["id"]]
        if s["kind"] == "ontology":
            parsed = {Path(rel).stem: miniyaml.loads(b.decode("utf-8")) for rel, b in files.items()}
            for key in ("actions", "causal", "collectors"):
                if key not in parsed:
                    raise BuildError("ontology source lacks a file")
            for fam, findings in ontology_families(parsed["causal"]):
                plans.append((s, fam, ("ontology", findings, parsed)))
        elif s["kind"] == "harness-option-eval":
            if len(files) != 1:
                raise BuildError("harness option-eval source must be one file")
            fixture = json.loads(next(iter(files.values())).decode("utf-8"))
            kinds = sorted({harness_family(c) for c in fixture.get("cases") or []})
            for fam in kinds:
                plans.append((s, fam, ("harness", fixture, None)))
        elif s["kind"] == "trajectories":
            if files:
                raise BuildError("trajectory sources have no reader in builder v1")
        else:
            raise BuildError("unknown source kind")
    for s, fam, _ in plans:
        if family_source.setdefault(fam, s["id"]) != s["id"]:
            raise BuildError("a family id is used by two sources")
    split_of = assign_splits([f for _, f, _ in plans], [f for s, f, _ in plans if s["splits"] == "eval-only"], seed)

    # 2. variants, inside each family
    harness_done = set()
    for s, fam, (kind, a, b) in plans:
        if kind == "ontology":
            exs = ontology_examples(fam, a, b["actions"]["actions"], b["collectors"]["collectors"], b["causal"],
                                    option_reg, eval_reg, s["id"])
            families.setdefault(fam, []).extend(exs)
        elif s["id"] not in harness_done:
            harness_done.add(s["id"])
            for _case_id, ex in harness_examples(a, option_reg, eval_reg, s["id"], dropped):
                families.setdefault(ex.family, []).append(ex)

    rows: List[Tuple[str, Example]] = []
    for fam in sorted(families):
        seen = set()
        for ex in families[fam]:
            if ex.known() == 0:
                dropped["no_known_label"] += 1
                continue
            if ex.subject in seen:
                dropped["duplicate_subject"] += 1
                continue
            if sha256_hex(ex.subject.encode("utf-8")) in excluded:
                dropped["layer1_open_set_overlap"] += 1
                continue
            seen.add(ex.subject)
            rows.append((split_of[fam], ex))
    check_disjoint(rows, eval_only_sources)

    # 3. write
    out_dir.mkdir(parents=True, exist_ok=True)
    file_sha: Dict[str, str] = {}
    counts: Dict[str, dict] = {}
    all_ids = list(option_reg.ids()) + list(eval_reg.ids())
    for split in SPLITS:
        recs = []
        for sp, ex in rows:
            if sp != split:
                continue
            rec = {"id": ex.example_id(), "split": split, "family": ex.family, "source": ex.source,
                   "subject": ex.subject, "labels": ex.labels, "eval_labels": ex.eval_labels,
                   "label_rules": dict(sorted(ex.rules.items()))}
            recs.append(rec)
        recs.sort(key=lambda r: r["id"])
        if len({r["id"] for r in recs}) != len(recs):
            raise BuildError("example id collision")
        body = "".join(json.dumps(r, sort_keys=True, ensure_ascii=True, separators=(",", ":")) + "\n" for r in recs)
        data = body.encode("ascii")
        (out_dir / f"{split}.jsonl").write_bytes(data)
        file_sha[f"{split}.jsonl"] = sha256_hex(data)
        per_probe = {}
        for pid in all_ids:
            vals = [(r["labels"] if pid in r["labels"] else r["eval_labels"])[pid] for r in recs]
            per_probe[pid] = {"positive": vals.count(1), "negative": vals.count(0), "unknown": vals.count(None)}
        counts[split] = {"examples": len(recs), "families": sorted({r["family"] for r in recs}), "labels": per_probe}
        log(f"noul-dataset: {split}: {len(recs)} examples, {len(counts[split]['families'])} families")
    for s in spec["sources"]:
        n = sum(1 for _, ex in rows if ex.source == s["id"])
        source_summary.append({"id": s["id"], "kind": s["kind"], "revision": s["revision"], "license": s["license"],
                               "splits": s["splits"], "files": {k: v["sha256"] for k, v in sorted(s["files"].items())},
                               "examples": n, **({"empty_reason": s["empty_reason"]} if s.get("empty_reason") else {})})
        log(f"noul-dataset: source {s['id']}: {n} examples")
    manifest = {
        "format": BUILDER_VERSION,
        "seed": seed,
        "allowlist_sha256": sha256_hex(spec_bytes),
        "layer1_exclusions_sha256": exclusions_sha,
        "registries": {option_reg.version: option_reg.digest, eval_reg.version: eval_reg.digest},
        "label_values": "1 yes, 0 no, null unknown (left out of loss and metrics)",
        "sources": source_summary,
        "split_rule": "families split by sha256(seed, family id) before variants; eval-only sources to eval",
        "families": {split: counts[split]["families"] for split in SPLITS},
        "counts": counts,
        "dropped": dict(sorted(dropped.items())),
        "files": dict(sorted(file_sha.items())),
    }
    digest = sha256_hex(canonical(manifest))
    (out_dir / "BUILD.json").write_bytes(json.dumps(dict(manifest, dataset_sha256=digest), sort_keys=True, indent=2,
                                                    ensure_ascii=True).encode("ascii") + b"\n")
    log(f"noul-dataset: dataset_sha256={digest}")
    return dict(manifest, dataset_sha256=digest)


def main(argv: Optional[Sequence[str]] = None) -> int:
    p = argparse.ArgumentParser(description="Build the public-only #72 probe dataset (CPU only, deterministic).")
    p.add_argument("--out", type=Path, required=True, help="new or empty output folder (outside the repository is best)")
    p.add_argument("--seed", type=int, default=DEFAULT_SEED)
    p.add_argument("--allowlist", type=Path, default=ALLOWLIST)
    p.add_argument("--exclusions", type=Path, default=EXCLUSIONS,
                   help="Layer-1 overlap exclusions (subject digests) to leave out")
    p.add_argument("--no-exclusions", action="store_true", help="build without the exclusions (to re-run the gate)")
    a = p.parse_args(argv)
    try:
        build(a.out, seed=a.seed, allowlist=a.allowlist, exclusions=None if a.no_exclusions else a.exclusions)
    except (BuildError, miniyaml.MiniYamlError) as e:
        print(f"noul-dataset: refused: {e}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
