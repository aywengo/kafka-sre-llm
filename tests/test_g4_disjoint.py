"""Tests of scripts/g4_disjoint.py on synthetic data only (the public T1 and dev files are read by one table check)."""
import contextlib
import io
import json
import os
import re
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
import eval2  # noqa: E402
import g4_disjoint as g  # noqa: E402
from kafka_sre_rag.tools.k8s_server import KIND_ALIASES  # noqa: E402

TABLES = ROOT / "scripts" / "g4_disjoint_tables.json"
CAUSAL = ROOT / "kafka_sre_rag" / "ontology" / "operational" / "causal.yaml"
CFS = "ksre:root-cause/cfs-quota-too-low"
THR = "ksre:state/cfs-cpu-throttling"
DISK = "ksre:root-cause/disk-iops-exhausted"
CA = "ksre:root-cause/ca-cert-expired"
SENT = "zebrafish-quartz-marmalade"  # must never be printed


def step(*args, stdin=None):
    s = {"kubectl": list(args)}
    if stdin is not None:
        s["stdin"] = stdin
    return s


SCALE0 = [step("-n", "kafka", "scale", "deploy", "web", "--replicas=0")]


class Base(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.dir = Path(self.tmp.name)
        self.addCleanup(self.tmp.cleanup)
        self.tables = g.load_tables(str(TABLES), "cfg")

    def jl(self, name, rows):
        p = self.dir / name
        p.write_text("".join(json.dumps(r) + "\n" for r in rows), encoding="utf-8")
        return str(p)

    def g4_files(self, drafts, enc=False):
        """drafts: [(id, cause_id, resource_kind, inject steps, params)] -> (scenarios path, keys path)"""
        scen = [{"id": d[0], "question": "q", "scope": {}, "inject": d[3], "verify": [], "revert": []} for d in drafts]
        keys = [{"id": d[0], "cause_id": d[1], "resource_kind": d[2], "injection_params": d[4]} for d in drafts]
        if not enc:
            return self.jl("s.jsonl", scen), self.jl("k.jsonl", keys)
        sp, kp = self.dir / "s.jsonl.enc", self.dir / "k.jsonl.enc"
        sp.write_bytes(eval2.encrypt_bytes("".join(json.dumps(r) + "\n" for r in scen).encode()))
        kp.write_bytes(eval2.encrypt_bytes("".join(json.dumps(r) + "\n" for r in keys).encode()))
        return str(sp), str(kp)

    def t1_row(self, script="operator", variant="scaled_to_zero", cause=None, kind="operator", rid="ref-1"):
        return {"id": rid, "kind": kind, "variant": variant,
                "inject": f"bash mcp_harness/faults/{script}.sh inject {variant}",
                "reference_cause": cause if cause is not None else "nothing in the keyword table",
                "symptom": SENT}

    def run_cfg(self, drafts, refs, enc=False, extra_cfg=None):
        """refs: [(name, schema, rows)]. -> (code, stdout, stderr)"""
        sp, kp = self.g4_files(drafts, enc)
        rl = []
        for name, schema, rows in refs:
            rl.append({"name": name, "path": self.jl(f"{name}.jsonl", rows), "schema": schema})
        cfg = {"g4": {"scenarios": sp, "keys": kp}, "references": rl, "tables": str(TABLES)}
        cfg.update(extra_cfg or {})
        cp = self.dir / "cfg.json"
        cp.write_text(json.dumps(cfg), encoding="utf-8")
        return self.main([str(cp)])

    def main(self, argv):
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stderr(err):
            code = g.main(argv, out)
        return code, out.getvalue(), err.getvalue()


class TestTables(Base):
    def test_ids_exist_in_causal_yaml(self):
        ids = set(re.findall(r"^\s*- id: (\S+)", CAUSAL.read_text(encoding="utf-8"), re.M))
        self.assertTrue(set(self.tables["cause_keywords"]) <= ids)
        roots = {i for i in ids if ":root-cause/" in i}
        self.assertTrue(roots <= set(self.tables["cause_keywords"]))

    def test_table_kinds_are_plural_forms(self):
        plurals = set(KIND_ALIASES.values())
        for e in self.tables["faults"].values():
            self.assertTrue(set(e["kinds"]) <= plurals)

    def test_public_sets_are_fully_mapped(self):
        t1 = [json.loads(x) for x in (ROOT / "mcp_harness" / "scenarios.jsonl").read_text().splitlines() if x.strip()]
        dev = json.loads((ROOT / "mcp_harness" / "m9_dev" / "scenarios.json").read_text())
        for schema, rows in (("t1", t1), ("dev", dev)):
            self.assertTrue(rows)
            for r in rows:
                self.assertIn(g.script_variant(r, schema), self.tables["faults"])

    def test_table_sha_printed(self):
        code, out, _ = self.run_cfg([("d1", CFS, "deployments", SCALE0, {})], [("t1", "t1", [self.t1_row()])])
        import hashlib
        self.assertIn("tables sha256 " + hashlib.sha256(TABLES.read_bytes()).hexdigest(), out)


class TestDerive(Base):
    def d(self, steps, params=None, kind="deployments", cause=CFS):
        return g.derive(steps, params or {}, kind, cause, self.tables)

    def test_scale_to_zero_and_scale(self):
        self.assertEqual(self.d(SCALE0)["mechanism"], "scale_to_zero")
        self.assertEqual(self.d([step("scale", "deploy", "web", "--replicas", "3")])["mechanism"], "scale")
        self.assertEqual(self.d(SCALE0)["paths"], frozenset({"spec.replicas"}))
        p = step("patch", "kafkanodepool", "b", "--type", "merge", "-p", '{"spec":{"replicas":0}}')
        self.assertEqual(self.d([p])["mechanism"], "scale_to_zero")

    def test_verbs(self):
        self.assertEqual(self.d([step("delete", "pod", "x-0")])["mechanism"], "delete_pod")
        self.assertEqual(self.d([step("delete", "pvc", "x")])["mechanism"], "delete_resource")
        self.assertEqual(self.d([step("cordon", "node-1")])["mechanism"], "cordon_node")
        self.assertEqual(self.d([step("label", "pod", "x", "a=b")])["mechanism"], "label_change")
        self.assertEqual(self.d([step("set", "env", "deploy/x", "A=1")])["paths"],
                         frozenset({"spec.template.spec.containers.env"}))
        sec = step("patch", "secret", "s", "-p", '{"data":{"ca.crt":"AAAA"}}')
        self.assertEqual(self.d([sec], kind="secrets")["mechanism"], "replace_secret_data")
        self.assertEqual(self.d([sec])["paths"], frozenset({"data"}))
        own = step("patch", "pod", "p", "-p", '{"metadata":{"ownerReferences":[]}}')
        self.assertEqual(self.d([own])["mechanism"], "remove_ownerref")
        lab = step("patch", "pod", "p", "-p", '{"metadata":{"labels":{"a":"b"}}}')
        self.assertEqual(self.d([lab])["mechanism"], "label_change")

    def test_manifest_and_exec(self):
        npol = "kind: NetworkPolicy\nmetadata:\n  name: n\nspec:\n  podSelector:\n    matchLabels: {app: x}\n  egress: []\n"
        d = self.d([step("apply", "-f", "-", stdin=npol)], kind="NetworkPolicy")
        self.assertEqual((d["mechanism"], d["kind"]), ("network_block", "networkpolicies"))
        self.assertEqual(d["paths"], frozenset({"spec.podSelector.matchLabels", "spec.egress"}))
        d = self.d([step("exec", "-n", "a", "p", "--", "sh", "-c", "dd if=/dev/zero of=/data/f bs=1M")])
        self.assertEqual(d["mechanism"], "fill_volume")
        d = self.d([step("exec", "-i", "p", "--", "sh", "-c", "git commit -m x", stdin="spec:\n  replicas: 5\n")])
        self.assertEqual((d["mechanism"], d["paths"]), ("git_commit", frozenset({"spec.replicas"})))

    def test_mechanism_from_inject_when_params_use_other_names(self):
        params = {"what_we_break": "the web deployment", "how_many": 0, "target": {"name": "web"}}
        d = self.d(SCALE0, params)
        self.assertEqual((d["mechanism"], d["paths"]), ("scale_to_zero", frozenset({"spec.replicas"})))

    def test_params_hints_union_with_inject(self):
        d = self.d([step("patch", "kafkatopic", "t", "-p", '{"spec":{"partitions":1}}')],
                   {"mechanism": "edit-outside-git", "field_path": "spec.config.retention.ms"}, kind="kafkatopics")
        self.assertEqual(d["mechanism"], "edit_outside_git")
        self.assertEqual(d["paths"], frozenset({"spec.partitions", "spec.config.retention.ms"}))

    def test_unknown_paths_and_kind(self):
        d = self.d([step("edit", "deploy", "x")], kind="widgets")
        self.assertEqual((d["mechanism"], d["paths"], d["kind"]), ("patch_field", None, None))

    def test_json_patch_ignores_indexes(self):
        p = step("patch", "deploy", "x", "--type", "json", "-p",
                 '[{"op":"replace","path":"/spec/template/spec/volumes/3/configMap/name","value":"y"}]')
        self.assertEqual(self.d([p])["paths"], frozenset({"spec.template.spec.volumes.configMap.name"}))

    def test_kind_aliasing(self):
        for raw, plural in (("Pod", "pods"), ("pods", "pods"), ("KafkaTopic", "kafkatopics"),
                            ("kafkatopics", "kafkatopics"), ("kt", "kafkatopics"), ("Secret", "secrets"),
                            # kinds G4's writer brief lets a fault create in kafka that KIND_ALIASES lacks
                            ("ResourceQuota", "resourcequotas"), ("resourcequotas", "resourcequotas"),
                            ("quota", "resourcequotas"), ("LimitRange", "limitranges"),
                            ("limitranges", "limitranges"), ("limits", "limitranges")):
            self.assertEqual(g.to_plural(raw, self.tables), plural)
        self.assertIsNone(g.to_plural("widget", self.tables))
        self.assertIsNone(g.to_plural("", self.tables))


class TestCollision(Base):
    REF = ("t1", "t1")

    def flags(self, drafts, rows, enc=False):
        code, out, err = self.run_cfg(drafts, [("t1", "t1", rows)], enc=enc)
        return code, out, err, [ln for ln in out.splitlines() if ln.startswith("flag ")]

    def base_ref(self, cause="The CFS CPU quota of the broker is too low: throttling"):
        return self.t1_row(cause=cause)  # operator:scaled_to_zero -> deployments, scale_to_zero, spec.replicas

    def test_all_four_hold_flags(self):
        code, out, err, fl = self.flags([("d1", CFS, "Deployment", SCALE0, {})], [self.base_ref()])
        self.assertEqual((code, err, fl), (1, "", ["flag d1 t1"]))
        self.assertIn("counts t1: rows=1 unmapped cause=0 kind=0 mechanism=0 paths=0 flagged=1", out)

    def test_cause_in_multi_id_set(self):
        s = g.ref_cause_set("CFS throttled the broker", self.tables)
        self.assertTrue({CFS, THR} <= s)
        for cid in (CFS, THR):
            self.assertEqual(self.flags([("d1", cid, "deployments", SCALE0, {})], [self.base_ref()])[0], 1)
        self.assertEqual(self.flags([("d1", DISK, "deployments", SCALE0, {})], [self.base_ref()])[0], 0)

    def test_cause_unmapped_reference_matches_any(self):
        code, out, _, fl = self.flags([("d1", CA, "deployments", SCALE0, {})], [self.t1_row()])
        self.assertEqual((code, fl), (1, ["flag d1 t1"]))
        self.assertIn("unmapped cause=1", out)

    def test_each_other_component_alone_clears(self):
        ref = self.base_ref()
        # kind differs
        self.assertEqual(self.flags([("d", CFS, "pods", SCALE0, {})], [ref])[0], 0)
        # mechanism differs (set env instead of scale to zero), same kind
        env = [step("set", "env", "deploy/web", "A=1")]
        self.assertEqual(self.flags([("d", CFS, "deployments", env, {})], [ref])[0], 0)
        # field paths differ (patch of another field, mechanism patch_field vs scale_to_zero would also differ,
        # so use a reference whose mechanism is patch_field: client_tls:truststore_wrong_ca)
        r2 = self.t1_row("client_tls", "truststore_wrong_ca", cause="CFS quota")
        other = [step("patch", "deploy", "web", "-p", '{"spec":{"minReadySeconds":5}}')]
        self.assertEqual(self.flags([("d", CFS, "deployments", other, {})], [r2])[0], 0)
        same = [step("patch", "deploy", "web", "--type", "json", "-p",
                     '[{"op":"replace","path":"/spec/template/spec/volumes/1/secret/secretName","value":"z"}]')]
        self.assertEqual(self.flags([("d", CFS, "deployments", same, {})], [r2])[0], 1)
        # cause differs
        self.assertEqual(self.flags([("d", CA, "deployments", SCALE0, {})], [ref])[0], 0)

    def test_mechanism_compat_pair(self):
        ref = self.t1_row("argocd", "live_edit", cause="CFS quota", kind="argocd_out_of_sync")
        patch = [step("patch", "kafkatopic", "t", "-p", '{"spec":{"config":{"retention.ms":"1"}}}')]
        self.assertEqual(self.flags([("d", CFS, "KafkaTopic", patch, {})], [ref])[0], 1)

    def test_fail_closed_on_unknown_script(self):
        row = self.t1_row(script=SENT, variant="nope", cause="CFS quota")
        code, out, err, fl = self.flags([("d1", CFS, "pods", [step("delete", "pod", "x")], {})], [row])
        self.assertEqual((code, err, fl), (1, "", ["flag d1 t1"]))
        self.assertIn("counts t1: rows=1 unmapped cause=0 kind=1 mechanism=1 paths=1 flagged=1", out)
        # an unknown script does not hide a draft whose cause differs: the cause still has to match
        self.assertEqual(self.flags([("d1", DISK, "pods", [step("delete", "pod", "x")], {})], [row])[0], 0)

    def test_dev_schema(self):
        row = {"id": "x", "fault": {"script": "mcp_harness/m9_dev/faults_dev.sh", "variant": "producer_scaled_to_zero"},
               "expected_cause": "the Deployment is scaled to 0; CFS quota"}
        code, out, err = self.run_cfg([("d1", CFS, "deployments", SCALE0, {})], [("dev", "dev", [row])])
        self.assertEqual((code, err), (1, ""))
        self.assertIn("flag d1 dev", out)

    def test_no_collision_exit_zero(self):
        code, out, err, fl = self.flags([("d1", DISK, "pods", [step("delete", "pod", "x")], {})], [self.base_ref()])
        self.assertEqual((code, err, fl), (0, "", []))
        self.assertIn("flagged=0", out)


class TestWithinG4(Base):
    def run_g4(self, drafts):
        code, out, err = self.run_cfg(drafts, [("t1", "t1", [self.t1_row(script="operator", variant="crashloop_bad_env",
                                                                          cause="CFS quota")])])
        return code, out, err, [ln for ln in out.splitlines() if ln.startswith("flag ")]

    def test_equal_tuples_flag_the_later_draft(self):
        a = ("a1", DISK, "pods", [step("delete", "pod", "x-0")], {})
        b = ("a2", DISK, "Pod", [step("delete", "pod", "y-1")], {})
        code, out, _, fl = self.run_g4([a, b])
        self.assertEqual((code, fl), (1, ["flag a2 g4"]))
        self.assertIn("counts g4 vs g4: drafts=2 unmapped kind=0 mechanism=0 paths=0 pairs=1 flagged=1", out)

    def test_each_component_differing_clears(self):
        a = ("a1", DISK, "pods", [step("delete", "pod", "x-0")], {})
        for b in (("a2", CA, "pods", [step("delete", "pod", "y")], {}),
                  ("a2", DISK, "nodes", [step("delete", "pod", "y")], {}),
                  ("a2", DISK, "pods", [step("delete", "pvc", "y")], {}),
                  ("a2", DISK, "pods", [step("delete", "pod", "y")], {"fields": "spec.other"})):
            self.assertEqual(self.run_g4([a, b])[3], [], b)

    def test_unknown_component_matches(self):
        a = ("a1", DISK, "pods", [step("edit", "pod", "x")], {})
        b = ("a2", DISK, "pods", [step("patch", "pod", "x", "-p", '{"spec":{"a":1}}')], {})
        code, out, _, fl = self.run_g4([a, b])
        self.assertEqual(fl, ["flag a2 g4"])
        self.assertIn("unmapped kind=0 mechanism=0 paths=1", out)


class TestInputsAndOutput(Base):
    def test_enc_inputs(self):
        key = self.dir / "key"
        eval2.keygen(key)
        with mock.patch.dict(os.environ, {"EVAL_HIDDEN_KEY": str(key)}):
            before = set(self.dir.iterdir())
            code, out, err = self.run_cfg([("d1", CFS, "deployments", SCALE0, {})],
                                          [("t1", "t1", [self.t1_row(cause="CFS quota")])], enc=True)
            self.assertEqual((code, err), (1, ""))
            self.assertIn("flag d1 t1", out)
            added = {p.name for p in set(self.dir.iterdir()) - before}
            self.assertEqual(added, {"cfg.json", "t1.jsonl", "s.jsonl.enc", "k.jsonl.enc"})  # no plain copy of an .enc input

    def test_enc_without_key_is_input_error(self):
        key = self.dir / "key"
        eval2.keygen(key)
        with mock.patch.dict(os.environ, {"EVAL_HIDDEN_KEY": str(key)}):
            sp, kp = self.g4_files([("d1", CFS, "deployments", SCALE0, {})], enc=True)
        cfg = {"g4": {"scenarios": sp, "keys": kp},
               "references": [{"name": "r", "path": self.jl("r.jsonl", [self.t1_row()]), "schema": "t1"}],
               "tables": str(TABLES)}
        cp = self.dir / "c.json"
        cp.write_text(json.dumps(cfg))
        with mock.patch.dict(os.environ, {"EVAL_HIDDEN_KEY": str(self.dir / "missing")}):
            code, out, err = self.main([str(cp)])
        self.assertEqual((code, out), (2, ""))
        self.assertIn(sp, err)

    def test_nothing_secret_is_printed(self):
        # reference ids, script names, cause text and values are sentinels; G4 ids are printed, nothing else
        row = {"id": SENT + "-id", "kind": SENT + "-kind", "variant": SENT,
               "inject": f"bash mcp_harness/faults/{SENT}.sh inject {SENT}",
               "reference_cause": "CFS quota " + SENT, "symptom": SENT, "reference_evidence": [SENT]}
        dev = {"id": SENT + "-dev", "fault": {"script": SENT + ".sh", "variant": SENT}, "expected_cause": SENT + " iops"}
        code, out, err = self.run_cfg([("g4-draft-1", CFS, "pods", [step("delete", "pod", "x")], {"v": SENT})],
                                      [("setA", "t1", [row]), ("setB", "dev", [dev])])
        self.assertEqual(code, 1)
        for text in (out, err):
            self.assertNotIn(SENT, text)
        self.assertNotIn(SENT, out)
        self.assertIn("flag g4-draft-1 setA", out)
        # input errors too
        bad = self.dir / "bad.jsonl"
        bad.write_text('{"id": "' + SENT + '"}\nnot json ' + SENT + "\n")
        cfg = self.dir / "c2.json"
        cfg.write_text(json.dumps({"g4": {"scenarios": str(bad), "keys": str(bad)}, "tables": str(TABLES),
                                   "references": [{"name": "r", "path": str(bad), "schema": "t1"}]}))
        code, out, err = self.main([str(cfg)])
        self.assertEqual(code, 2)
        self.assertNotIn(SENT, out + err)

    def test_exit_codes_and_error_messages(self):
        drafts = [("d1", CFS, "deployments", SCALE0, {})]
        self.assertEqual(self.run_cfg(drafts, [("t1", "t1", [self.t1_row(cause="CFS quota")])])[0], 1)
        self.assertEqual(self.run_cfg([("d1", DISK, "pods", [step("delete", "pod", "x")], {})],
                                      [("t1", "t1", [self.t1_row(cause="CFS quota")])])[0], 0)
        # 2: usage, missing config, bad json, missing field, bad reference line, missing tables, id mismatch
        self.assertEqual(self.main([])[0], 2)
        code, out, err = self.main([str(self.dir / "nope.json")])
        self.assertEqual((code, out), (2, ""))
        self.assertIn("nope.json", err)
        sp, kp = self.g4_files(drafts)
        rp = self.jl("r.jsonl", [self.t1_row()])
        Path(rp).write_text(Path(rp).read_text() + "{broken\n")
        cfg = {"g4": {"scenarios": sp, "keys": kp}, "tables": str(TABLES),
               "references": [{"name": "r", "path": rp, "schema": "t1"}]}
        cp = self.dir / "c.json"
        cp.write_text(json.dumps(cfg))
        code, out, err = self.main([str(cp)])
        self.assertEqual((code, out), (2, ""))
        self.assertEqual(err.strip(), f"error: {rp}: line 2: field json")
        # a key row without cause_id
        keys = [json.loads(x) for x in Path(kp).read_text().splitlines()]
        del keys[0]["cause_id"]
        kp2 = self.jl("k2.jsonl", keys)
        cfg["g4"]["keys"] = kp2
        cfg["references"][0]["path"] = self.jl("r2.jsonl", [self.t1_row()])
        cp.write_text(json.dumps(cfg))
        code, out, err = self.main([str(cp)])
        self.assertEqual((code, out, err.strip()), (2, "", f"error: {kp2}: line 1: field cause_id"))
        # scenario and key ids differ
        cfg["g4"]["keys"] = self.jl("k3.jsonl", [dict(keys[0], id="other", cause_id=CFS)])
        cp.write_text(json.dumps(cfg))
        self.assertEqual(self.main([str(cp)])[0], 2)
        # tables missing
        cfg["g4"]["keys"] = kp
        cfg["tables"] = str(self.dir / "no_tables.json")
        cp.write_text(json.dumps(cfg))
        self.assertEqual(self.main([str(cp)])[0], 2)
        # reference name "g4" is reserved
        cfg["tables"] = str(TABLES)
        cfg["references"][0]["name"] = "g4"
        cp.write_text(json.dumps(cfg))
        self.assertEqual(self.main([str(cp)])[0], 2)

    def test_fields_prints_schema_only(self):
        p = self.jl("f.jsonl", [{"id": SENT, "inject": [{"kubectl": [SENT]}], "n": 1}])
        code, out, err = self.main(["--fields", p])
        self.assertEqual((code, err), (0, ""))
        self.assertIn("rows 1", out)
        self.assertIn("key inject: list", out)
        self.assertNotIn(SENT, out)
        arr = self.dir / "a.json"
        arr.write_text(json.dumps([{"id": SENT, "fault": {"script": SENT}}]))
        code, out, _ = self.main(["--fields", str(arr)])
        self.assertEqual(code, 0)
        self.assertIn("key fault.script: str", out)
        self.assertNotIn(SENT, out)


if __name__ == "__main__":
    unittest.main()
