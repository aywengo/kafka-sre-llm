"""Fallback parser for fault scripts that are not in the fault table. Synthetic scripts, plus the 42 public keys."""
import contextlib
import io
import json
import shutil
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
import g4_disjoint as g  # noqa: E402

TABLES = ROOT / "scripts" / "g4_disjoint_tables.json"
TOKEN = "quartz-marmalade-token"


def _sets(got):
    return {k: None if got[k] is None else frozenset(got[k]) for k in ("kinds", "mechanisms", "paths")}


class Base(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.dir = Path(self.tmp.name)
        self.addCleanup(self.tmp.cleanup)
        self.tables = g.load_tables(str(TABLES), "cfg")

    def write(self, rel, text):
        path = self.dir / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")
        return path

    def derive(self, rel, variant):
        return g.fault_from_script(rel, variant, self.dir, self.tables)

    def main(self, argv):
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stderr(err):
            code = g.main(argv, out)
        return code, out.getvalue(), err.getvalue()


class TestParity(Base):
    def test_public_keys_are_covered_and_not_narrower(self):
        t1 = [json.loads(x) for x in (ROOT / "mcp_harness" / "scenarios.jsonl").read_text().splitlines() if x.strip()]
        dev = json.loads((ROOT / "mcp_harness" / "m9_dev" / "scenarios.json").read_text())
        locs = {}
        for row in t1:
            locs[g.script_variant(row, "t1")] = g._row_script(row, "t1")
        for row in dev:
            locs[g.script_variant(row, "dev")] = g._row_script(row, "dev")
        faults = self.tables["faults"]
        self.assertEqual(set(locs), set(faults))
        self.assertEqual(len(faults), 42)
        for key, entry in faults.items():
            rel, variant = locs[key]
            got = g.fault_from_script(rel, variant, ROOT, self.tables)
            for comp in ("kinds", "mechanisms", "paths"):
                self.assertIsNotNone(got[comp], key)
                self.assertTrue(set(entry[comp]) <= set(got[comp]), key)


class TestResolution(Base):
    LIB = "K() { kubectl \"$@\"; }\n"

    def test_sourced_helper_and_only_that_variant(self):
        self.write("lib.sh", self.LIB)
        self.write("faults/f.sh", """#!/bin/bash
source "$(dirname "$0")/../lib.sh"
action=$1 variant=$2
case "$action:$variant" in
  inject:gone) K -n kafka delete pod/web ;;
  inject:other) K -n kafka scale deploy web --replicas=0 ;;
  verify:gone) K -n kafka delete svc/other ;;
  revert:gone) K -n kafka delete deploy/web ;;
esac
""")
        got = _sets(self.derive("faults/f.sh", "gone"))
        self.assertEqual(got["kinds"], frozenset({"pods"}))
        self.assertEqual(got["mechanisms"], frozenset({"delete_pod"}))
        self.assertEqual(got["paths"], frozenset({"metadata.deletionTimestamp"}))

    def test_chained_inject_script(self):
        self.write("inner.sh", """#!/bin/bash
case "$1:$2" in
  inject:v) kubectl -n kafka delete pod/web ;;
  revert:v) kubectl delete svc/other ;;
esac
""")
        self.write("outer.sh", """#!/bin/bash
case "$1:$2" in
  inject:v) bash "$(dirname "$0")/inner.sh" inject v ;;
esac
""")
        got = _sets(self.derive("outer.sh", "v"))
        self.assertEqual(got["mechanisms"], frozenset({"delete_pod"}))
        self.assertEqual(got["kinds"], frozenset({"pods"}))

    def test_patch_variable_and_heredoc_variable(self):
        self.write("f.sh", r"""#!/bin/bash
N=0
case "$1:$2" in
  inject:patch)
    kubectl -n kafka patch deploy web --type merge -p "{\"spec\":{\"replicas\":$N}}"
    ;;
  inject:hdoc)
    kubectl apply -f - <<EOF
{"kind":"ConfigMap","metadata":{"name":"cm"},"data":{"k":$N}}
EOF
    ;;
esac
""")
        patch = _sets(self.derive("f.sh", "patch"))
        self.assertEqual(patch["mechanisms"], frozenset({"scale_to_zero"}))
        self.assertEqual(patch["kinds"], frozenset({"deployments"}))
        self.assertEqual(patch["paths"], frozenset({"spec.replicas"}))
        hdoc = _sets(self.derive("f.sh", "hdoc"))
        self.assertEqual(hdoc["mechanisms"], frozenset({"apply_manifest"}))
        self.assertEqual(hdoc["kinds"], frozenset({"configmaps"}))
        self.assertEqual(hdoc["paths"], frozenset({"data"}))

    def test_revert_and_verify_mutations_are_ignored(self):
        self.write("f.sh", """#!/bin/bash
case "$1:$2" in
  inject:v) kubectl -n kafka scale deploy web --replicas=0 ;;
  verify:v) kubectl -n kafka delete pod/web ;;
  revert:v) kubectl -n kafka delete deploy/web ;;
esac
""")
        got = _sets(self.derive("f.sh", "v"))
        self.assertEqual(got["mechanisms"], frozenset({"scale_to_zero"}))
        self.assertEqual(got["kinds"], frozenset({"deployments"}))
        self.assertEqual(got["paths"], frozenset({"spec.replicas"}))


class TestFailClosed(Base):
    def test_file_mutation_drops_the_whole_branch(self):
        self.write("f.sh", """#!/bin/bash
case "$1:$2" in
  inject:v)
    rm -f somewhere
    kubectl -n kafka scale deploy web --replicas=0
    ;;
esac
""")
        got = self.derive("f.sh", "v")
        self.assertEqual(got, {"kinds": None, "mechanisms": None, "paths": None})

    def test_unknown_command_drops_the_whole_branch(self):
        self.write("f.sh", """#!/bin/bash
case "$1:$2" in
  inject:v)
    not_a_real_command --flag
    kubectl -n kafka scale deploy web --replicas=0
    ;;
esac
""")
        got = self.derive("f.sh", "v")
        self.assertEqual(got, {"kinds": None, "mechanisms": None, "paths": None})

    def test_empty_inject_is_unknown(self):
        self.write("f.sh", """#!/bin/bash
case "$1:$2" in
  inject:v) ;;
  revert:v) kubectl delete pod/web ;;
esac
""")
        got = self.derive("f.sh", "v")
        self.assertEqual(got, {"kinds": None, "mechanisms": None, "paths": None})

    def test_missing_script(self):
        got = g.fault_from_script("no/such.sh", "v", self.dir, self.tables)
        self.assertEqual(got, {"kinds": None, "mechanisms": None, "paths": None})

    def test_symlink_outside_root(self):
        outside = self.dir.parent / (self.dir.name + "-outside")
        outside.mkdir()
        self.addCleanup(lambda: shutil.rmtree(outside, ignore_errors=True))
        (outside / "evil.sh").write_text("""#!/bin/bash
case "$1:$2" in
  inject:v) kubectl delete pod/web ;;
esac
""", encoding="utf-8")
        link = self.dir / "evil.sh"
        link.symlink_to(outside / "evil.sh")
        got = self.derive("evil.sh", "v")
        self.assertEqual(got, {"kinds": None, "mechanisms": None, "paths": None})

    def test_source_cycle(self):
        self.write("a.sh", """#!/bin/bash
source "$(dirname "$0")/b.sh"
case "$1:$2" in
  inject:v) K -n kafka delete pod/web ;;
esac
""")
        self.write("b.sh", """#!/bin/bash
source "$(dirname "$0")/a.sh"
K() { kubectl "$@"; }
""")
        got = self.derive("a.sh", "v")
        self.assertEqual(got, {"kinds": None, "mechanisms": None, "paths": None})

    def test_source_outside_root(self):
        outside = self.dir.parent / (self.dir.name + "-lib")
        outside.mkdir()
        self.addCleanup(lambda: shutil.rmtree(outside, ignore_errors=True))
        (outside / "lib.sh").write_text("K() { kubectl \"$@\"; }\n", encoding="utf-8")
        link = self.dir / "lib.sh"
        link.symlink_to(outside / "lib.sh")
        self.write("f.sh", """#!/bin/bash
source "$(dirname "$0")/lib.sh"
case "$1:$2" in
  inject:v) K -n kafka scale deploy web --replicas=0 ;;
esac
""")
        got = self.derive("f.sh", "v")
        self.assertEqual(got, {"kinds": None, "mechanisms": None, "paths": None})


class TestTableFirst(Base):
    def test_table_hit_ignores_the_script(self):
        row = {"id": "r", "kind": "operator", "variant": "scaled_to_zero",
               "inject": "bash mcp_harness/faults/operator.sh inject scaled_to_zero",
               "reference_cause": "nothing in the keyword table"}
        entry = self.tables["faults"]["operator:scaled_to_zero"]
        for root in (ROOT, self.dir):
            got = g.ref_tuple(row, "t1", self.tables, root)
            self.assertEqual(got["kinds"], frozenset(entry["kinds"]))
            self.assertEqual(got["mechanisms"], frozenset(entry["mechanisms"]))
            self.assertEqual(got["paths"], frozenset(entry["paths"]))
            self.assertNotIn("kafkas", got["kinds"])

    def test_outputs_do_not_leak(self):
        secret_name = "hidden-fault-name.sh"
        secret_cause = "cause-" + TOKEN
        self.write("sub/" + secret_name, """#!/bin/bash
case "$1:$2" in
  inject:v) not_a_real_command %s ;;
esac
""" % TOKEN)
        rows = self.dir / "refs.jsonl"
        rows.write_text(json.dumps({
            "id": "rid-" + TOKEN, "kind": "k", "variant": "v",
            "inject": "bash sub/%s inject v" % secret_name,
            "reference_cause": secret_cause, "symptom": TOKEN,
        }) + "\n", encoding="utf-8")
        scen = self.dir / "s.jsonl"
        keys = self.dir / "k.jsonl"
        scen.write_text(json.dumps({"id": "g4-draft-1", "question": "q", "scope": {},
                                     "inject": [{"kubectl": ["scale", "deploy", "web", "--replicas=0"]}],
                                     "verify": [], "revert": []}) + "\n", encoding="utf-8")
        keys.write_text(json.dumps({"id": "g4-draft-1", "cause_id": "ksre:root-cause/cfs-quota-too-low",
                                     "resource_kind": "deployments", "injection_params": {}}) + "\n",
                        encoding="utf-8")
        cfg = self.dir / "cfg.json"
        cfg.write_text(json.dumps({
            "g4": {"scenarios": str(scen), "keys": str(keys)},
            "references": [{"name": "setA", "path": str(rows), "schema": "t1", "root": str(self.dir)}],
            "tables": str(TABLES),
        }), encoding="utf-8")
        code, out, err = self.main([str(cfg)])
        self.assertEqual(err, "")
        self.assertIn("unmapped cause=", out)
        blob = out + err
        for secret in (TOKEN, secret_name, secret_cause, "not_a_real_command", str(self.dir / "sub" / secret_name)):
            self.assertNotIn(secret, blob)
        self.assertIn("counts setA: rows=1 unmapped cause=1 kind=1 mechanism=1 paths=1", out)
        # a bad root value is rejected without echoing it
        cfg.write_text(json.dumps({
            "g4": {"scenarios": str(scen), "keys": str(keys)},
            "references": [{"name": "setA", "path": str(rows), "schema": "t1", "root": ""}],
            "tables": str(TABLES),
        }), encoding="utf-8")
        code2, out2, err2 = self.main([str(cfg)])
        self.assertEqual(code2, 2)
        self.assertNotIn(TOKEN, out2 + err2)
        self.assertNotIn(secret_name, out2 + err2)
        self.assertIn("field references[0].root", err2)
        self.assertEqual(code, 1)


class TestFailClosedValues(Base):
    """Unknown values stay unknown. A placeholder must not steer a branch or a kubectl classification."""

    BLANK = {"kinds": None, "mechanisms": None, "paths": None}

    def script(self, body):
        self.write("f.sh", "#!/bin/bash\ncase \"$1:$2\" in\n  inject:v)\n%s\n;;\nesac\n" % body)
        return self.derive("f.sh", "v")

    def assert_pods(self, got):
        sets = _sets(got)
        self.assertEqual(sets["kinds"], frozenset({"pods"}))
        self.assertEqual(sets["mechanisms"], frozenset({"delete_pod"}))

    def assert_zero(self, got):
        sets = _sets(got)
        self.assertEqual(sets["mechanisms"], frozenset({"scale_to_zero"}))
        self.assertEqual(sets["kinds"], frozenset({"deployments"}))

    def assert_scale(self, got):
        sets = _sets(got)
        self.assertEqual(sets["mechanisms"], frozenset({"scale"}))

    def assert_blank(self, got):
        self.assertEqual(got, self.BLANK)

    def test_expansions_that_evaluate(self):
        bodies = {
            "default": "kubectl delete ${missing:-pod}/web",
            "default_empty": "e=\nkubectl delete ${e:-pod}/web",
            "default_unset_only": "e=\nkubectl delete ${missing-pod}/web",
            "assign": "kubectl delete ${x:=pod}/web",
            "alternate": "x=1\nkubectl delete ${x:+pod}/web",
            "alternate_colon": "x=1\nkubectl delete ${x:+pod}/web",
            "error_when_set": "x=pod\nkubectl delete ${x?no}/web",
            "error_colon_when_set": "x=pod\nkubectl delete ${x:?no}/web",
            "strip_suffix": "s=podX\nkubectl delete ${s%X}/web",
            "strip_suffix_long": "s=podXX\nkubectl delete ${s%%X*}/web",
            "strip_prefix": "s=Xpod\nkubectl delete ${s#X}/web",
            "strip_prefix_long": "s=XXpod\nkubectl delete ${s##XX}/web",
            "replace": "s=Xpod\nkubectl delete ${s/X/}/web",
            "replace_all": "s=pod\nkubectl delete ${s//z/y}/web",
            "replace_anchor_start": "s=Xpod\nkubectl delete ${s/#X/}/web",
            "replace_anchor_end": "s=podX\nkubectl delete ${s/%X/}/web",
            "substr": "s=XXpodYY\nkubectl delete ${s:2:3}/web",
            "substr_to_end": "s=XXpod\nkubectl delete ${s:2}/web",
            "substr_neg_space": "s=XXpod\nkubectl delete ${s: -3}/web",
            "substr_neg_paren": "s=XXpod\nkubectl delete ${s:(-3)}/web",
            "substr_arith": "s=XXpodYY\nkubectl delete ${s:1+1:3}/web",
            "substr_neg_len": "s=XXpodYY\nkubectl delete ${s:2: -2}/web",
            "case_first": "s=Pod\nkubectl delete ${s,}/web",
            "case_all": "s=POD\nkubectl delete ${s,,}/web",
            "case_pattern_miss": "s=pod\nkubectl delete ${s^x}/web",
            "at_lower": "s=POD\nkubectl delete ${s@L}/web",
            "at_expand": "s='\\x70\\x6f\\x64'\nkubectl delete ${s@E}/web",
            "indirect": "r=t\nt=pod\nkubectl delete ${!r}/web",
            "indirect_op": "r=t\nt=Xpod\nkubectl delete ${!r#X}/web",
            "index": "arr=(Xpod)\nkubectl delete ${arr[0]#X}/web",
            "index_slice": "arr=(pod svc)\nkubectl delete ${arr[@]:0:1}/web",
            "keys": "arr=(a b)\ncase \"${!arr[*]}\" in\n  '0 1') kubectl delete pod/web ;;\n  *) kubectl delete svc/web ;;\nesac",
            "prefix_names": "pod_a=1\ncase \"${!pod_*}\" in\n  pod_a) kubectl delete pod/web ;;\n  *) kubectl delete svc/web ;;\nesac",
            "prefix_at": "pod_a=1\ncase \"${!pod_@}\" in\n  pod_a) kubectl delete pod/web ;;\n  *) kubectl delete svc/web ;;\nesac",
            "nested": "kubectl delete ${u:-${v:-pod}}/web",
            "command_in_operand": "s=Xpod\nkubectl delete ${s#$(echo X)}/web",
            "escaped_brace": "s='pod}'\nkubectl delete ${s%\\}}/web",
            "positional": "f() { kubectl delete ${1}/web; }\nf pod",
            "length_empty": "s=\nkubectl scale deploy web --replicas=${#s}",
            "length_array": "arr=()\nkubectl scale deploy web --replicas=${#arr[@]}",
            "length_array_star": "arr=()\nkubectl scale deploy web --replicas=${#arr[*]}",
            "length_element": "arr=('')\nkubectl scale deploy web --replicas=${#arr[0]}",
        }
        zeros = {"length_empty", "length_array", "length_array_star", "length_element"}
        for name, body in bodies.items():
            with self.subTest(name=name):
                got = self.script(body)
                if name in zeros:
                    self.assert_zero(got)
                else:
                    self.assert_pods(got)

    def test_expansions_left_unknown_do_not_parse_fail(self):
        # An unknown operator result in the name is ignored; the same result as the kind blanks the row.
        # A parse error would blank both.
        for op in ("@P", "@A", "@a", "@K", "@k"):
            with self.subTest(op=op):
                self.assert_pods(self.script("s=pod\nkubectl delete pod/${s%s}" % op))
                self.assert_blank(self.script("s=pod\nkubectl delete ${s%s}/web" % op))
        self.assert_pods(self.script("s=zz\nkubectl delete pod/${s/}"))
        self.assert_blank(self.script("s=zz\nkubectl delete ${s/}/web"))
        self.assert_pods(self.script("s=pod\nkubectl delete pod/${s#@(x)}"))
        self.assert_blank(self.script("s=pod\nkubectl delete ${s#@(x)}/web"))
        self.assert_blank(self.script("kubectl delete ${missing?no}/web"))
        self.assert_blank(self.script("x=\nkubectl delete ${x:?no}/web"))
        self.assert_blank(self.script("kubectl scale deploy web --replicas=${#missing}"))

    def test_at_and_case_operators_evaluate(self):
        # Kind matching is case-insensitive, so the operator result is observed as a case subject.
        arms = {
            "s=pod\ncase \"${s@U}\" in\n  POD) kubectl delete pod/web ;;\n  *) kubectl delete svc/web ;;\nesac": "pods",
            "s=pod\ncase \"${s@u}\" in\n  Pod) kubectl delete pod/web ;;\n  *) kubectl delete svc/web ;;\nesac": "pods",
            "s=pod\ncase \"${s^^}\" in\n  POD) kubectl delete pod/web ;;\n  *) kubectl delete svc/web ;;\nesac": "pods",
            "s=pod\ncase \"${s@Q}\" in\n  \"'pod'\") kubectl delete pod/web ;;\n  *) kubectl delete svc/web ;;\nesac": "pods",
        }
        for body, kind in arms.items():
            with self.subTest(body=body.split("\n", 1)[0]):
                got = _sets(self.script(body))
                self.assertEqual(got["kinds"], frozenset({kind}))

    def test_malformed_expansion_blanks_the_row(self):
        for body in ("kubectl delete pod/web\necho ${#foo#h}",
                     "kubectl delete pod/web\necho ${var:}",
                     "kubectl delete pod/web\necho ${}",
                     "kubectl delete pod/web\necho ${foo"):
            with self.subTest(body=body):
                self.assert_blank(self.script(body))

    def test_case_unknown_subject_is_the_union(self):
        got = _sets(self.script("""case $unk in
  a) kubectl delete pod/web ;;
  b) kubectl delete svc/web ;;
esac"""))
        self.assertEqual(got["kinds"], frozenset({"pods", "services"}))
        self.assertEqual(got["mechanisms"], frozenset({"delete_pod", "delete_resource"}))

    def test_case_exit_in_an_uncertain_arm_does_not_skip_the_rest(self):
        self.assert_pods(self.script("""case $unk in
  a) exit 1 ;;
  b) kubectl delete pod/web ;;
esac"""))

    def test_case_unexpandable_and_extglob_arms_run_and_matching_continues(self):
        got = _sets(self.script("""case pod in
  $unk) kubectl delete svc/web ;;
  @(nope)) kubectl delete configmap/web ;;
  pod) kubectl delete pod/web ;;
  *) kubectl delete deploy/web ;;
esac"""))
        self.assertEqual(got["kinds"], frozenset({"pods", "services", "configmaps"}))
        self.assertNotIn("deployments", got["kinds"])

    def test_case_stops_at_the_first_definite_match(self):
        self.assert_pods(self.script("""case pod in
  pod) kubectl delete pod/web ;;
  *) kubectl delete svc/web ;;
esac"""))

    def test_inject_dispatch_skips_revert(self):
        self.write("f.sh", """#!/bin/bash
case "$1" in
  inject) kubectl delete pod/web ;;
  revert) kubectl delete svc/web ;;
esac
""")
        self.assert_pods(self.derive("f.sh", "v"))

    def test_for_unknown_value_does_not_become_a_literal(self):
        got = _sets(self.script("""for x in $unk; do
  case $x in
    a) kubectl delete pod/web ;;
    b) kubectl delete svc/web ;;
  esac
done"""))
        self.assertEqual(got["kinds"], frozenset({"pods", "services"}))

    def test_for_more_than_eight_values(self):
        words = " ".join("w%d" % i for i in range(9))
        self.assert_pods(self.script("""for x in %s; do
  case $x in
    w8) kubectl delete pod/web ;;
  esac
done""" % words))

    def test_for_stops_at_256(self):
        keep = " ".join("w%d" % i for i in range(256))
        self.assert_pods(self.script("""for x in %s; do
  case $x in
    w255) kubectl delete pod/web ;;
  esac
done""" % keep))
        over = " ".join("w%d" % i for i in range(257))
        self.assert_blank(self.script("""for x in %s; do
  kubectl delete pod/web
done""" % over))

    def test_arithmetic_known_unknown_and_assigning(self):
        zeros = {
            "literal": "kubectl scale deploy web --replicas=$((0))",
            "precedence": "kubectl scale deploy web --replicas=$((1+2*3-7))",
            "octal": "kubectl scale deploy web --replicas=$((010-8))",
            "hex": "kubectl scale deploy web --replicas=$((0x10-16))",
            "div": "kubectl scale deploy web --replicas=$((-5/2+2))",
            "mod": "kubectl scale deploy web --replicas=$((4%2))",
            "pow": "kubectl scale deploy web --replicas=$((-2**2-4))",
            "cmp": "kubectl scale deploy web --replicas=$((1>2))",
            "and": "kubectl scale deploy web --replicas=$((1&&0))",
            "not": "kubectl scale deploy web --replicas=$((!1))",
            "bracket": "kubectl scale deploy web --replicas=$[3-3]",
            "post": "n=1\n: $((n--))\nkubectl scale deploy web --replicas=$n",
            "pre": "n=-1\nkubectl scale deploy web --replicas=$((++n))",
            "parens": "n=1\n((n--))\nkubectl scale deploy web --replicas=$n",
            "short_circuit": "n=0\n: $((1 || n++))\nkubectl scale deploy web --replicas=$n",
        }
        for name, body in zeros.items():
            with self.subTest(name=name):
                self.assert_zero(self.script(body))
        self.assert_scale(self.script("n=0\n: $((0 || n++))\nkubectl scale deploy web --replicas=$n"))
        self.assert_blank(self.script("kubectl scale deploy web --replicas=$((1+nosuch))"))
        self.assert_blank(self.script("kubectl scale deploy web --replicas=$((08))"))

    def test_unknown_kubectl_positions(self):
        kept = {
            "name": "kubectl delete pod/$unk",
            "kind_name": "kubectl delete pod/$unk",
            "namespace_short": "kubectl -n $unk delete pod/web",
            "namespace_long": "kubectl --namespace $unk delete pod/web",
            "container": "kubectl exec web -c $unk -- echo hi",
            "selector_short": "kubectl delete pod -l $unk --field-selector metadata.name=web",
            "selector_long": "kubectl --selector $unk delete pod/web",
            "context": "kubectl --context $unk delete pod/web",
            "kubeconfig": "kubectl --kubeconfig $unk delete pod/web",
            "timeout": "kubectl --timeout $unk delete pod/web",
            "label_value": "kubectl label pod web app=$unk",
            "annotation_value": "kubectl annotate pod web app=$unk",
        }
        # selector form without a kind word still names pods via `pod`.
        for name, body in kept.items():
            with self.subTest(name=name):
                got = self.script(body)
                self.assertIsNotNone(got["kinds"], name)
                self.assertIsNotNone(got["mechanisms"], name)
        blanked = {
            "verb": "kubectl $unk pod/web",
            "kind": "kubectl delete $unk web",
            "kind_in_slash": "kubectl delete $unk/web",
            "set_sub": "kubectl set $unk deploy/web A=b",
            "replicas": "kubectl scale deploy web --replicas=$unk",
            "patch_short": "kubectl patch deploy web -p $unk",
            "patch_long": "kubectl patch deploy web --patch $unk",
            "patch_type": "kubectl patch deploy web --type $unk -p '{\"spec\":{\"replicas\":0}}'",
            "filename_short": "kubectl apply -f $unk",
            "filename_long": "kubectl apply --filename $unk",
            "requests": "kubectl set resources deploy/web --requests=$unk",
            "limits": "kubectl set resources deploy/web --limits=$unk",
            "exec_command": "kubectl exec web -- $unk",
            "label_key": "kubectl label pod web $unk=v",
            "annotation_key": "kubectl annotate pod web $unk=v",
        }
        for name, body in blanked.items():
            with self.subTest(name=name):
                self.assert_blank(self.script(body))

    def test_apply_stdin_from_a_known_producer_only(self):
        doc = '{"kind":"ConfigMap","metadata":{"name":"cm"},"data":{"k":"v"}}'
        producers = (
            "echo '%s' | kubectl apply -f -" % doc,
            "printf '%%s' '%s' | kubectl apply -f -" % doc,
            "cat <<'EOF' | kubectl apply -f -\n%s\nEOF" % doc,
            "cat <<< '%s' | kubectl apply -f -" % doc,
        )
        for body in producers:
            with self.subTest(body=body.split("|", 1)[0].strip()):
                got = _sets(self.script(body))
                self.assertEqual(got["kinds"], frozenset({"configmaps"}))
                self.assertEqual(got["mechanisms"], frozenset({"apply_manifest"}))
        for verb in ("apply", "create", "replace"):
            with self.subTest(verb=verb):
                self.assert_blank(self.script("kubectl %s -f -" % verb))
                self.assert_blank(self.script("true | kubectl %s -f -" % verb))
                got = _sets(self.script("echo '%s' | kubectl %s --filename=-" % (doc, verb)))
                self.assertEqual(got["kinds"], frozenset({"configmaps"}))

    def test_read_only_commands_stay_auxiliary(self):
        readonly = (
            "kubectl get pods", "kubectl describe pod web", "kubectl logs web", "kubectl wait pod/web",
            "kubectl top pod", "kubectl events", "kubectl version", "kubectl api-resources",
            "kubectl explain pod", "kubectl diff -f x", "kubectl cluster-info",
            "kubectl rollout status deploy/web", "kubectl rollout history deploy/web",
            "kubectl auth can-i get pods", "kubectl auth whoami",
            "kubectl config view", "kubectl config current-context", "kubectl config get-contexts",
        )
        for cmd in readonly:
            with self.subTest(cmd=cmd):
                self.assert_pods(self.script(cmd + "\nkubectl delete pod/web"))

    def test_non_readonly_config_and_other_auth_blank(self):
        bad = (
            "kubectl auth login",
            "kubectl config use-context foo", "kubectl config set a.b c",
            "kubectl config set-context foo", "kubectl config set-cluster foo",
            "kubectl config set-credentials foo", "kubectl config unset current-context",
            "kubectl config delete-context foo", "kubectl config delete-cluster foo",
            "kubectl config delete-user foo", "kubectl config rename-context a b",
            "kubectl config get-clusters", "kubectl config get-users",
        )
        for cmd in bad:
            with self.subTest(cmd=cmd):
                self.assert_blank(self.script(cmd))

    def test_rollout_and_uncordon_are_classified(self):
        restart = _sets(self.script("kubectl -n kafka rollout restart deploy/orders-consumer"))
        self.assertEqual(restart["mechanisms"], frozenset({"patch_field"}))
        self.assertEqual(restart["kinds"], frozenset({"deployments"}))
        self.assertEqual(restart["paths"], frozenset({"spec.template.metadata.annotations"}))
        sts = _sets(self.script("kubectl rollout restart statefulset/db"))
        self.assertEqual(sts["kinds"], frozenset({"statefulsets"}))
        self.assertEqual(sts["paths"], frozenset({"spec.template.metadata.annotations"}))
        named = _sets(self.script("kubectl rollout restart deployment web"))
        self.assertEqual(named["kinds"], frozenset({"deployments"}))
        # ds is not in the kind table, so the kind cannot be mapped.
        ds = _sets(self.script("kubectl rollout restart ds/web"))
        self.assertEqual(ds["mechanisms"], frozenset({"patch_field"}))
        self.assertIsNone(ds["kinds"])
        self.assertEqual(ds["paths"], frozenset({"spec.template.metadata.annotations"}))
        unknown = _sets(self.script("kubectl rollout restart $unk"))
        self.assertEqual(unknown["mechanisms"], frozenset({"patch_field"}))
        self.assertIsNone(unknown["kinds"])
        self.assertEqual(unknown["paths"], frozenset({"spec.template.metadata.annotations"}))
        for sub in ("pause", "resume"):
            got = _sets(self.script("kubectl rollout %s deploy/web" % sub))
            self.assertEqual(got["mechanisms"], frozenset({"patch_field"}))
            self.assertEqual(got["kinds"], frozenset({"deployments"}))
            self.assertEqual(got["paths"], frozenset({"spec.paused"}))
        undo = _sets(self.script("kubectl rollout undo deploy/web"))
        self.assertEqual(undo["mechanisms"], frozenset({"patch_field"}))
        self.assertEqual(undo["kinds"], frozenset({"deployments"}))
        self.assertIsNone(undo["paths"])
        undo_unk = _sets(self.script("kubectl rollout undo $unk"))
        self.assertEqual(undo_unk["mechanisms"], frozenset({"patch_field"}))
        self.assertIsNone(undo_unk["kinds"])
        self.assertIsNone(undo_unk["paths"])
        node = _sets(self.script("kubectl uncordon node1"))
        self.assertEqual(node["mechanisms"], frozenset({"cordon_node"}))
        self.assertEqual(node["kinds"], frozenset({"nodes"}))
        self.assertEqual(node["paths"], frozenset({"spec.unschedulable"}))

    def test_auth_reconcile_needs_a_known_manifest(self):
        doc = "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: cm\ndata:\n  k: v\n"
        got = _sets(self.script("kubectl auth reconcile -f - <<'EOF'\n%sEOF" % doc))
        self.assertEqual(got["kinds"], frozenset({"configmaps"}))
        self.assertEqual(got["mechanisms"], frozenset({"apply_manifest"}))
        self.assertEqual(got["paths"], frozenset({"data"}))
        self.write("cm.yaml", doc)
        filed = _sets(self.script("kubectl auth reconcile -f cm.yaml"))
        self.assertEqual(filed["kinds"], frozenset({"configmaps"}))
        self.assertEqual(filed["mechanisms"], frozenset({"apply_manifest"}))
        self.assertEqual(filed["paths"], frozenset({"data"}))
        self.assert_blank(self.script("kubectl auth reconcile"))
        self.assert_blank(self.script("kubectl auth reconcile -f missing.yaml"))
        self.assert_blank(self.script("kubectl auth reconcile -f -"))

    def test_stdin_manifest_unknown_scalar_keeps_kind(self):
        # An unknown expansion in a value is not taken to add a document or change kind.
        doc = """kubectl apply -f - <<EOF
apiVersion: v1
kind: ConfigMap
metadata:
  name: cm
data:
  k: $unk
EOF"""
        got = _sets(self.script(doc))
        self.assertEqual(got["kinds"], frozenset({"configmaps"}))
        self.assertEqual(got["mechanisms"], frozenset({"apply_manifest"}))
        self.assertIsNone(got["paths"])
        secret = """kubectl replace -f - <<EOF
apiVersion: v1
kind: Secret
metadata:
  name: s
data:
  k: $unk
EOF"""
        sec = _sets(self.script(secret))
        self.assertEqual(sec["kinds"], frozenset({"secrets"}))
        self.assertEqual(sec["mechanisms"], frozenset({"replace_secret_data"}))
        self.assertIsNone(sec["paths"])
        echoed = """echo "apiVersion: v1
kind: ConfigMap
metadata:
  name: cm
data:
  k: $unk" | kubectl create -f -"""
        self.assertEqual(_sets(self.script(echoed))["mechanisms"], frozenset({"apply_manifest"}))
        self.assertIsNone(_sets(self.script(echoed))["paths"])
        piped = """printf '%s\\n' 'apiVersion: v1' 'kind: ConfigMap' 'metadata:' '  name: cm' 'data:' "  k: $unk" | kubectl apply -f -"""
        self.assertEqual(_sets(self.script(piped))["kinds"], frozenset({"configmaps"}))
        self.assertIsNone(_sets(self.script(piped))["paths"])
        cat = """cat <<EOF | kubectl apply -f -
apiVersion: v1
kind: ConfigMap
metadata:
  name: cm
data:
  k: $unk
EOF"""
        self.assertEqual(_sets(self.script(cat))["kinds"], frozenset({"configmaps"}))
        here = '''kubectl apply -f - <<< "apiVersion: v1
kind: ConfigMap
metadata:
  name: cm
data:
  k: $unk"'''
        self.assertEqual(_sets(self.script(here))["kinds"], frozenset({"configmaps"}))
        self.assertIsNone(_sets(self.script(here))["paths"])
        forbidden = {
            "key": """kubectl apply -f - <<EOF
kind: ConfigMap
metadata:
  name$unk: cm
EOF""",
            "kind": """kubectl apply -f - <<EOF
kind: $unk
metadata:
  name: cm
EOF""",
            "apiVersion": """kubectl apply -f - <<EOF
apiVersion: v1$unk
kind: ConfigMap
EOF""",
            "line": """kubectl apply -f - <<EOF
kind: ConfigMap
$unk
EOF""",
            "indent": """kubectl apply -f - <<EOF
kind: ConfigMap
metadata:
  $unk extra
EOF""",
            "separator": """kubectl apply -f - <<EOF
kind: ConfigMap
---$unk
EOF""",
            "unparsed": """kubectl apply -f - <<EOF
{"kind": "ConfigMap", "data": {"k": $unk}}
EOF""",
        }
        for name, body in forbidden.items():
            with self.subTest(name=name):
                self.assert_blank(self.script(body))
        self.assert_blank(self.script("kubectl patch deploy web -p \"{\\\"spec\\\":{\\\"replicas\\\":$unk}}\""))

    def test_command_builtin_and_exec_dispatch(self):
        for body in ("command kubectl delete pod/web", "command -- kubectl delete pod/web",
                     "builtin kubectl delete pod/web", "exec kubectl delete pod/web",
                     "exec -- kubectl delete pod/web"):
            with self.subTest(body=body):
                self.assert_pods(self.script(body))

    def test_relative_source_follows_the_current_directory(self):
        self.write("nested/helper.sh", "do_it() { kubectl delete svc/web; }\n")
        self.write("sub/helper.sh", "do_it() { kubectl delete pod/web; }\n")
        self.write("nested/f.sh", """#!/bin/bash
cd sub
source helper.sh
case "$1:$2" in
  inject:v) do_it ;;
esac
""")
        self.assert_pods(self.derive("nested/f.sh", "v"))
        self.write("f.sh", """#!/bin/bash
cd "$nosuch"
source helper.sh
case "$1:$2" in
  inject:v) kubectl delete pod/web ;;
esac
""")
        self.assert_blank(self.derive("f.sh", "v"))


class TestCommandSubstitution(Base):
    """A substitution blanks the row for a command that is not read-only. Literal sed is applied."""

    BLANK = {"kinds": None, "mechanisms": None, "paths": None}

    def script(self, body):
        self.write("f.sh", "#!/bin/bash\ncase \"$1:$2\" in\n  inject:v)\n%s\n;;\nesac\n" % body)
        return self.derive("f.sh", "v")

    def test_unmapped_commands_inside_a_substitution_blank(self):
        bodies = (
            "x=$(curl -X DELETE http://example)\nkubectl delete pod/web",
            "x=$(python3 script.py)\nkubectl delete pod/web",
            "x=$(python -c 'print(1)')\nkubectl delete pod/web",
            "x=$(helm upgrade rel chart)\nkubectl delete pod/web",
            "x=$(git push origin main)\nkubectl delete pod/web",
            "x=$(git status)\nkubectl delete pod/web",
            "x=$(eval echo hi)\nkubectl delete pod/web",
            "x=`curl -X DELETE http://example`\nkubectl delete pod/web",
            "poison() { curl -X DELETE http://example; }\nx=$(poison)\nkubectl delete pod/web",
            "x=$(sed -i 's/a/b/' m.yaml)\nkubectl delete pod/web",
            "x=$(sed --in-place 's/a/b/' m.yaml)\nkubectl delete pod/web",
            "x=$(sed 's/a/b/w out')\nkubectl delete pod/web",
            "x=$(sed 's/a/b/e')\nkubectl delete pod/web",
            "x=$(awk 'BEGIN { system(\"rm /tmp/x\") }')\nkubectl delete pod/web",
            "x=$(awk '{ print | \"cat\" }')\nkubectl delete pod/web",
            "x=$(jq -i . m.yaml)\nkubectl delete pod/web",
            "x=$(yq --inplace . m.yaml)\nkubectl delete pod/web",
        )
        for body in bodies:
            with self.subTest(body=body.split("\n", 1)[0]):
                self.assertEqual(self.script(body), self.BLANK)

    def test_read_only_substitutions_do_not_blank(self):
        tools = (
            "echo hi", "printf %s hi", "true", "false", ": keep", "test 1", "[ 1 -eq 1 ]",
            "sleep 1", "wait", "read line", "break", "continue",
            "head", "tail", "cat", "grep pat", "egrep pat", "fgrep pat",
            "awk '{ print }'", "tr a b", "cut -c1", "sort", "uniq", "wc -l", "date", "seq 1 2",
            "basename /a/b", "dirname /a/b", "pwd", "cd /tmp", "export A=1", "set --", "unset A",
            "shift", "return", "exit 0", "local x", "declare x", "typeset x", "readonly x",
            "getent hosts", "command true", "builtin true", "alias a=b", "unalias a", "type true", "let 1",
            "base64", "od", "xxd", "sha256sum", "shasum", "md5sum", "uuidgen", "hostname", "id",
            "jq .", "yq .", "sed 's/a/b/'",
            "git rev-parse --show-toplevel", "git -C somewhere rev-parse HEAD",
            "kubectl get pods", "kubectl describe pod web", "kubectl logs web",
            "kubectl rollout status deploy/web", "kubectl auth can-i get pods", "kubectl config view",
        )
        for cmd in tools:
            with self.subTest(cmd=cmd):
                got = _sets(self.script("x=$(%s)\nkubectl delete pod/web" % cmd))
                self.assertEqual(got["kinds"], frozenset({"pods"}), cmd)
                self.assertEqual(got["mechanisms"], frozenset({"delete_pod"}), cmd)
        # a shell function is followed; echo is auxiliary
        got = _sets(self.script("say() { echo hi; }\nx=$(say)\nkubectl delete pod/web"))
        self.assertEqual(got["kinds"], frozenset({"pods"}))
        # a mutating kubectl inside a substitution is still recorded
        got = _sets(self.script("x=$(kubectl delete pod/web)"))
        self.assertEqual(got["kinds"], frozenset({"pods"}))
        self.assertEqual(got["mechanisms"], frozenset({"delete_pod"}))

    def test_literal_sed_feeds_a_manifest(self):
        doc = "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: cm\ndata:\n  k: OLD\n"
        self.write("m.yaml", doc)
        known = _sets(self.script("""doc=$(sed 's/OLD/NEW/' m.yaml)
kubectl apply -f - <<EOF
$doc
EOF"""))
        self.assertEqual(known["kinds"], frozenset({"configmaps"}))
        self.assertEqual(known["mechanisms"], frozenset({"apply_manifest"}))
        self.assertEqual(known["paths"], frozenset({"data"}))
        self.write("kind.yaml", "apiVersion: v1\nkind: OLD\nmetadata:\n  name: cm\ndata:\n  k: v\n")
        expanded = _sets(self.script("""val=ConfigMap
doc=$(sed "s/OLD/$val/" kind.yaml)
kubectl apply -f - <<EOF
$doc
EOF"""))
        self.assertEqual(expanded["kinds"], frozenset({"configmaps"}))
        self.assertEqual(expanded["mechanisms"], frozenset({"apply_manifest"}))
        self.assertEqual(expanded["paths"], frozenset({"data"}))
        unknown = _sets(self.script("""doc=$(sed "s/OLD/$unk/" m.yaml)
kubectl apply -f - <<EOF
$doc
EOF"""))
        self.assertEqual(unknown["kinds"], frozenset({"configmaps"}))
        self.assertEqual(unknown["mechanisms"], frozenset({"apply_manifest"}))
        self.assertIsNone(unknown["paths"])
        # first occurrence, all occurrences, and a non-slash delimiter
        first = _sets(self.script("""w=$(sed 's/a/b/' <<< aa)
case "$w" in
  ba) kubectl delete pod/web ;;
  *) kubectl delete svc/web ;;
esac"""))
        self.assertEqual(first["kinds"], frozenset({"pods"}))
        every = _sets(self.script("""w=$(sed 's/a/b/g' <<< aa)
case "$w" in
  bb) kubectl delete pod/web ;;
  *) kubectl delete svc/web ;;
esac"""))
        self.assertEqual(every["kinds"], frozenset({"pods"}))
        other = _sets(self.script("""w=$(sed 's|a|b|' <<< aa)
case "$w" in
  ba) kubectl delete pod/web ;;
  *) kubectl delete svc/web ;;
esac"""))
        self.assertEqual(other["kinds"], frozenset({"pods"}))

    def test_sed_that_is_not_a_literal_stays_unknown(self):
        self.write("m.yaml", "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: cm\ndata:\n  k: OLD\n")
        # ``.'' is a BRE atom: OLD becomes NEW, so only that arm runs
        got = _sets(self.script("""w=$(sed 's/O.D/NEW/' m.yaml)
case "$w" in
  *NEW*) kubectl delete svc/web ;;
  *) kubectl delete pod/web ;;
esac"""))
        self.assertEqual(got["kinds"], frozenset({"services"}))
        for body in (
            "x=$(sed -n 's/OLD/NEW/' m.yaml)\nkubectl delete pod/web",
            "x=$(sed -E 's/OLD/NEW/' m.yaml)\nkubectl delete pod/web",
            "x=$(sed -r 's/OLD/NEW/' m.yaml)\nkubectl delete pod/web",
            "x=$(sed '1s/OLD/NEW/' m.yaml)\nkubectl delete pod/web",
        ):
            with self.subTest(body=body.split("\n", 1)[0]):
                row = _sets(self.script(body))
                self.assertEqual(row["kinds"], frozenset({"pods"}))

    def test_sed_does_not_read_outside_root(self):
        outside = self.dir.parent / (self.dir.name + "-sed")
        outside.mkdir()
        self.addCleanup(lambda: shutil.rmtree(outside, ignore_errors=True))
        target = outside / "m.yaml"
        target.write_text("apiVersion: v1\nkind: Secret\nmetadata:\n  name: s\ndata:\n  k: OLD\n", encoding="utf-8")
        body = """w=$(sed 's/OLD/NEW/' '%s')
case "$w" in
  *NEW*) kubectl delete svc/web ;;
  *) kubectl delete pod/web ;;
esac""" % target
        got = _sets(self.script(body))
        self.assertEqual(got["kinds"], frozenset({"pods", "services"}))
        link = self.dir / "via-link.yaml"
        link.symlink_to(target)
        linked = _sets(self.script("""w=$(sed 's/OLD/NEW/' via-link.yaml)
case "$w" in
  *NEW*) kubectl delete svc/web ;;
  *) kubectl delete pod/web ;;
esac"""))
        self.assertEqual(linked["kinds"], frozenset({"pods", "services"}))
        inside = self.dir / "real.yaml"
        inside.write_text("apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: cm\ndata:\n  k: OLD\n", encoding="utf-8")
        alias = self.dir / "alias.yaml"
        alias.symlink_to(inside)
        followed = _sets(self.script("""doc=$(sed 's/OLD/NEW/' alias.yaml)
kubectl apply -f - <<EOF
$doc
EOF"""))
        self.assertEqual(followed["kinds"], frozenset({"configmaps"}))
        self.assertEqual(followed["paths"], frozenset({"data"}))


class TestSedBasicRegex(Base):
    """POSIX BRE subset of sed ``s///``. Expected text is derived from the rules, not from sed."""

    BLANK = {"kinds": None, "mechanisms": None, "paths": None}

    def script(self, body):
        self.write("f.sh", "#!/bin/bash\ncase \"$1:$2\" in\n  inject:v)\n%s\n;;\nesac\n" % body)
        return self.derive("f.sh", "v")

    def sed(self, script, text):
        plan = g._sed_plan(["sed", script])
        self.assertEqual(plan[0], "run", script)
        return g._sed_apply(text, plan[1])

    def assert_exact(self, body, text):
        """The substitution result is this text, so only the pod arm runs."""
        got = _sets(self.script("""w=$(%s)
case "$w" in
  %s) kubectl delete pod/web ;;
  *) kubectl delete svc/web ;;
esac""" % (body, text)))
        self.assertEqual(got["kinds"], frozenset({"pods"}), body)
        self.assertEqual(got["mechanisms"], frozenset({"delete_pod"}), body)

    def test_idioms_keep_the_exact_text(self):
        # Direct text, including the newline sed leaves in place.
        self.assertEqual(self.sed("s|^.*/||", "a/b/c\n"), "c\n")
        self.assertEqual(self.sed("s/^ *//", "   hi\n"), "hi\n")
        self.assertEqual(self.sed("s/x$/y/", "vx\n"), "vy\n")
        self.assertEqual(self.sed("s/[xz]/y/g", "xaz\n"), "yay\n")
        self.assertEqual(self.sed("s/k/&2/", "k\n"), "k2\n")
        # The same idioms through the shell, with the variable the idiom names.
        self.assert_exact("path=a/b/c\nprintf '%s\\n' \"$path\" | sed 's|^.*/||'", "c")
        self.assert_exact("line='   hi'\nprintf '%s\\n' \"$line\" | sed 's/^ *//'", "hi")
        self.assert_exact("v=vx\nprintf '%s\\n' \"$v\" | sed 's/x$/y/'", "vy")
        self.assert_exact("v=xaz\nprintf '%s\\n' \"$v\" | sed 's/[xz]/y/g'", "yay")
        self.assert_exact("v=k\nprintf '%s\\n' \"$v\" | sed 's/k/&2/'", "k2")

    def test_bre_reads_every_supported_input(self):
        self.write("p.txt", "a/b/c\n")
        for body in (
            "echo a/b/c | sed 's|^.*/||'",
            "cat p.txt | sed 's|^.*/||'",
            "sed 's|^.*/||' <<< a/b/c",
            "sed 's|^.*/||' p.txt",
        ):
            with self.subTest(body=body):
                self.assert_exact(body, "c")

    def test_anchored_kind_lands_alone_on_a_heredoc_line(self):
        got = _sets(self.script("""line=$(printf '%s\\n' '   kind: ConfigMap' | sed 's/^ *//')
kubectl apply -f - <<EOF
apiVersion: v1
$line
metadata:
  name: cm
data:
  k: v
EOF"""))
        self.assertEqual(got["kinds"], frozenset({"configmaps"}))
        self.assertEqual(got["mechanisms"], frozenset({"apply_manifest"}))
        self.assertEqual(got["paths"], frozenset({"data"}))

    def test_nested_function_local_and_heredoc(self):
        got = _sets(self.script("""inner() { printf '%s' "$1" | sed 's|^.*/||'; }
outer() { local X="$1"; Y=$(printf '  k: %s\\n' "$X" | sed 's/^ *k/  j/'); kubectl apply -f - <<EOF
apiVersion: v1
kind: ConfigMap
metadata:
  name: cm
data:
$Y
EOF
}
outer "$(inner a/b)" """))
        self.assertEqual(got["kinds"], frozenset({"configmaps"}))
        self.assertEqual(got["mechanisms"], frozenset({"apply_manifest"}))
        self.assertEqual(got["paths"], frozenset({"data"}))

    def test_unsupported_sed_is_unknown_and_does_not_blank(self):
        # Each of these would become the text X if the extension were applied.
        # The value stays unknown, so both arms run, and the sed does not blank the row.
        bodies = (
            r"printf '%s\n' aaa | sed 's/a\+/X/'",
            r"printf '%s\n' aaa | sed 's/a\?/X/'",
            r"printf '%s\n' aaa | sed 's/a\|b/X/'",
            r"printf '%s\n' a | sed -E 's/a/X/'",
            r"printf '%s\n' a | sed -r 's/a/X/'",
            r"printf '%s\n' a | sed 's/a/X/I'",
            r"printf '%s\n' a | sed 's/a/X/M'",
            r"printf '%s\n' a | sed 's/\w/X/'",
            r"printf '%s\n' ' a' | sed 's/\s/X/'",
            r"printf '%s\n' a | sed 's/\b/X/'",
            r"printf '%s\n' a | sed 's/\</X/'",
            r"printf '%s\n' a | sed 's/\>/X/'",
            r"printf '%s\n' a | sed 's/\t/X/'",
            r"printf '%s\n' aa | sed 's/\(a\)\1/X/'",
            r"printf '%s\n' a | sed 's/a/b/;s/b/X/'",
            r"printf '%s\n' a | sed '1s/a/X/'",
            r"printf '%s\n' a | sed 'y/a/X/'",
            r"printf '%s\n' a | sed 'd'",
        )
        for body in bodies:
            with self.subTest(body=body):
                got = _sets(self.script("""w=$(%s)
case "$w" in
  X) kubectl delete pod/web ;;
  *) kubectl delete svc/web ;;
esac""" % body))
                self.assertEqual(got["kinds"], frozenset({"pods", "services"}), body)
        # ``e``, ``w`` and ``W`` still blank the row, as does ``-i``.
        for body in (
            "x=$(sed 's/a/b/e')\nkubectl delete pod/web",
            "x=$(sed 's/a/b/w out')\nkubectl delete pod/web",
            "x=$(sed 's/a/b/W out')\nkubectl delete pod/web",
            "x=$(sed -i 's/a/b/' m.yaml)\nkubectl delete pod/web",
        ):
            with self.subTest(body=body.split("\n", 1)[0]):
                self.assertEqual(self.script(body), self.BLANK)

    def test_a_hole_in_the_text_or_the_script_is_unknown(self):
        bodies = (
            # hole in the input text
            r"""w=$(printf '%s\n' "a${unk}b" | sed 's/a./X/')""",
            # hole in the pattern
            r"""w=$(printf '%s\n' ab | sed "s/a${unk}/X/")""",
            # hole in a replacement that is not a literal insertion
            r"""w=$(printf '%s\n' ab | sed "s/a./X${unk}/")""",
        )
        for body in bodies:
            with self.subTest(body=body):
                got = _sets(self.script("""%s
case "$w" in
  Xb) kubectl delete pod/web ;;
  *) kubectl delete svc/web ;;
esac""" % body))
                self.assertEqual(got["kinds"], frozenset({"pods", "services"}))

    def test_bre_edges_from_posix(self):
        # ``^`` anchors only at the start of the pattern or just after ``\\(``.
        # ``$`` anchors only at the end of the pattern or just before ``\\)``.
        # Elsewhere both are literal. ``*`` is literal at the start, just after
        # an anchoring ``^``, or at the start of a group; after an atom it is
        # greedy. An empty match that starts where the previous match ended is
        # not a match: it is not replaced and it is not counted.
        edges = (
            ("s/^a/X/", "abc", "Xbc"),
            ("s/^a/X/", "bac", "bac"),
            ("s/a^/X/", "a^b", "Xb"),
            ("s/a^/X/", "ab", "ab"),
            ("s/^*/X/", "*z", "Xz"),
            ("s/^*/X/", "z", "z"),
            ("s/*/X/", "*z", "Xz"),
            ("s/a*/X/", "aaab", "Xb"),
            ("s/a*/X/", "b", "Xb"),
            ("s/a*/X/g", "b", "XbX"),
            ("s/a*/X/g", "aaa", "X"),
            ("s/a*/X/g", "ac", "XcX"),
            ("s/$/X/", "ab", "abX"),
            ("s/b$/X/", "ab", "aX"),
            ("s/b$/X/", "ba", "ba"),
            ("s/$a/X/", "$a", "X"),
            ("s/$a/X/", "a$a", "aX"),
            ("s/\\($\\)/X/", "ab", "abX"),
            ("s/\\(^a\\)/X/", "abc", "Xbc"),
            ("s/\\(^a\\)/X/", "bac", "bac"),
            ("s/x\\(^a\\)/X/", "xa", "xa"),
            ("s/\\(*\\)a/X/", "*a", "X"),
            ("s/^^/X/", "^a", "Xa"),
            ("s/**/X/", "**", "X"),
            ("s/a^*/X/", "a^^b", "Xb"),
            # A leading ``]`` is literal. A trailing ``-`` is literal. ``a-c`` is a range.
            ("s/[]a]/X/g", "]a-b", "XX-b"),
            ("s/[^]a]/X/g", "]a-b", "]aXX"),
            ("s/[a-]/X/g", "a-b", "XXb"),
            ("s/[a-c]/X/g", "abc-d", "XXX-d"),
            ("s/[[:digit:]]/X/g", "a1b", "aXb"),
            ("s/[^[:digit:]]/X/g", "a1", "X1"),
            # ``\\1`` is the text of the group, not a back-reference in the pattern.
            ("s/\\(..\\)/[\\1]/", "abcd", "[ab]cd"),
            ("s/\\(..\\)/[\\1]/g", "abcd", "[ab][cd]"),
            ("s/\\(..\\)/\\1\\1/", "ab", "abab"),
            ("s/\\(a\\)\\(b\\)/\\2\\1/", "ab", "ba"),
            ("s/\\(a\\)\\(b\\)c/\\1\\2\\1/", "abc", "aba"),
            ("s/\\(*\\)a/\\1/", "*az", "*z"),
            # Replacement escapes, numbered flags, and a line boundary.
            ("s/k/&2/", "k", "k2"),
            ("s/a./[&]/g", "axay", "[ax][ay]"),
            ("s/a/\\&/", "a", "&"),
            ("s/a/\\\\/", "za", "z\\"),
            ("s/a/b\\nc/", "a", "b\nc"),
            ("s|/|\\||", "a/b", "a|b"),
            ("s/a\\/b/X/", "a/b", "X"),
            ("s/a/X/2", "abaca", "abXca"),
            ("s/a/X/3", "aa", "aa"),
            ("s/^$/X/", "\n", "X\n"),
            ("s/^$/X/", "", ""),
            ("s/a.b/X/", "a\nb", "a\nb"),
            ("s/a/b/", "a\n", "b\n"),
        )
        for script, text, want in edges:
            with self.subTest(script=script, text=text):
                self.assertEqual(self.sed(script, text), want)

    def test_empty_match_after_the_previous_match_is_not_a_match(self):
        # An empty match that starts where the previous match ended is skipped.
        # It is not replaced and it does not count toward N.
        rows = (
            ("aaa", "s/a*/X/g", "X"),
            ("baaac", "s/a*/X/g", "XbXcX"),
            ("abc", "s/x*/-/g", "-a-b-c-"),
            ("hello", "s/l*/X/g", "XhXeXoX"),
            ("abc", "s/b*/X/2", "aXc"),
            ("baaac", "s/a*/X/2", "bXc"),
            ("baaac", "s/a*/X/3", "baaacX"),
            ("abc", "s/b*/X/3", "abcX"),
            ("xyz", "s/$/!/g", "xyz!"),
            ("xyz", "s/^/>/g", ">xyz"),
        )
        for text, script, want in rows:
            with self.subTest(script=script, text=text):
                self.assertEqual(self.sed(script, text), want)

    def test_quantified_group_is_unknown(self):
        # A group followed by * or an interval is unknown, whatever the replacement
        # uses: the whole match can differ, not only the text the group captures.
        # Any interval is unknown, on a group or on one atom.
        # A group with no quantifier, and * on one atom, still evaluate.
        cases = (
            (r"s/\(a*\)*b/<\1>/", r"printf '%s\n' aab | sed 's/\(a*\)*b/<\1>/'", "<>"),
            (r"s/\(ab\)\{1,2\}/\1/", r"printf '%s\n' abab | sed 's/\(ab\)\{1,2\}/\1/'", "ab"),
            (r"s/\(a\)*/\1/", r"printf '%s\n' aaa | sed 's/\(a\)*/\1/'", "a"),
            (r"s/\(a\)*/\1/", r"printf '%s\n' bbb | sed 's/\(a\)*/\1/'", "bbb"),
            # The replacement reads only &. The match span is still unknown.
            (r"s/\(ab\)*/[&]/g", r"printf '%s\n' abab | sed 's/\(ab\)*/[&]/g'", "[abab]"),
            (r"s/[^a]*\(ba\)*/<&>/2", r"printf '%s\n' abaaa | sed 's/[^a]*\(ba\)*/<&>/2'", "a<ba>aa"),
            (r"s/\([^a]*.a\{1,2\}\)*/<&>/2", r"printf '%s\n' aaaa | sed 's/\([^a]*.a\{1,2\}\)*/<&>/2'", "aaaa"),
            (r"s/.\{2\}\(\(a\)*\)\{0,1\}/<&>/g", r"printf '%s\n' aabbbab | sed 's/.\{2\}\(\(a\)*\)\{0,1\}/<&>/g'", "<aa>b<bba>b"),
            (r"s/[ab]\{2\}a\{0,1\}a*/<&>/", r"printf '%s\n' bababaa | sed 's/[ab]\{2\}a\{0,1\}a*/<&>/'", "b<aba>baa"),
            # An interval on one atom, or on a group whose text the replacement does not read.
            (r"s/a\{2\}/X/", r"printf '%s\n' aaa | sed 's/a\{2\}/X/'", "Xa"),
            (r"s/a\{2\}/X/g", r"printf '%s\n' aaaaa | sed 's/a\{2\}/X/g'", "XXa"),
            (r"s/a\{2,\}/X/", r"printf '%s\n' aaa | sed 's/a\{2,\}/X/'", "X"),
            (r"s/a\{2,\}/X/", r"printf '%s\n' a | sed 's/a\{2,\}/X/'", "a"),
            (r"s/a\{2,4\}/X/", r"printf '%s\n' aaaaaa | sed 's/a\{2,4\}/X/'", "Xaa"),
            (r"s/a\{1,2\}/X/g", r"printf '%s\n' aaa | sed 's/a\{1,2\}/X/g'", "XX"),
            (r"s/.\{3\}/X/", r"printf '%s\n' abcd | sed 's/.\{3\}/X/'", "Xd"),
            (r"s/\(ab\)\{2\}/X/", r"printf '%s\n' ababab | sed 's/\(ab\)\{2\}/X/'", "Xab"),
        )
        for script, body, wrong in cases:
            with self.subTest(script=script):
                self.assertEqual(g._sed_plan(["sed", script])[0], "uneval")
                got = _sets(self.script("""w=$(%s)
case "$w" in
  '%s') kubectl delete pod/web ;;
  *) kubectl delete svc/web ;;
esac""" % (body, wrong)))
                self.assertEqual(got["kinds"], frozenset({"pods", "services"}), script)

    def test_number_and_g_is_unknown(self):
        # GNU sed accepts Ng. BSD sed refuses it. The value stays unknown.
        self.assertEqual(g._sed_plan(["sed", "s/a/X/2g"])[0], "uneval")
        self.assertEqual(self.sed("s/a/X/2", "abaca"), "abXca")
        self.assertEqual(self.sed("s/a/X/g", "abaca"), "XbXcX")
        got = _sets(self.script(r"""w=$(printf '%s\n' abaca | sed 's/a/X/2g')
case "$w" in
  abXcX) kubectl delete pod/web ;;
  *) kubectl delete svc/web ;;
esac"""))
        self.assertEqual(got["kinds"], frozenset({"pods", "services"}))

    def test_conductor_checked_atom_patterns(self):
        # * on one atom, anchors, a bracket, & and an unquantified group.
        rows = (
            ("s/a*/X/g", "aaa", "X"),
            ("s/a*/X/g", "baaac", "XbXcX"),
            ("s/[^a]*/X/g", "abba", "XaXaX"),
            ("s/^[ab]*$/X/", "abba", "X"),
            ("s/.*b/<&>/", "aabab", "<aabab>"),
            ("s/\\(a\\)\\(b\\)/\\2\\1/g", "abab", "baba"),
        )
        for script, text, want in rows:
            with self.subTest(script=script, text=text):
                self.assertEqual(self.sed(script, text), want)


if __name__ == "__main__":
    unittest.main()
