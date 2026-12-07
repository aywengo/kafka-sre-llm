"""The release setting REL (package P3): resolution order, verify's safety-gate line, /healthz, and the catalogue hash
the service actually loaded. Synthetic trees only: a temporary INSTALLED.json and manifest, no network and no model.
"""
import hashlib
import json
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from kafka_sre_rag import __main__ as cli
from kafka_sre_rag import assets, config, labels, service
from kafka_sre_rag import safety_gate as sg
from tests.test_m9_label import (CLEAN, DWQ4, Q, XB, M9Env, StubGen, filled, label_kb, main_rc, m9_argv, stubbed)

ROOT = Path(__file__).resolve().parents[1]
REFUSAL = labels.REL_REFUSAL
UNREADABLE = "error: the release manifest has a gate setting, but the label M9 record cannot be read"
BASE_GATE = ("safety gate  code default block, one retry; label M9 block, one retry "
             "(applied under --config M9)")
MATCH = ("safety gate  code default block, one retry; label M9 block, one retry; "
         "release setting block, one retry: match")
MISSING_GATE = ("safety gate  code default block, one retry; label M9 block, one retry; "
                "release setting MISSING in the installed manifest")
DIFFERS_DEFAULT = ("safety gate  code default block, one retry; label M9 block, one retry; "
                   "release setting annotate: differs")
DIFFERS_LABEL = ("safety gate  code default block, one retry; label M9 annotate; "
                 "release setting block, one retry: differs")
ANNOTATE_MATCH = ("safety gate  code default block, one retry; label M9 annotate; "
                  "release setting annotate: match")
# verify_report of a filled record in a checkout that was never installed, before a second gate line existed.
BASE_VERIFY = (
    'm9 index     match  874941d66fd44706470ea8024922066b367c29151f1e0cc43fb5a8c86e99d288  6444 rows, header on every row, round trip to 233c23b0... ok; pin file INDEX_M9.json match 42156546ac812ccb747dee52e22761ab425e1a44413d3a665bc92ee957fb7d9b',
    'm9 header    match  m9-header/1 (prompts.M9_HEADER_FORMAT)',
    'm9 frames    match  e48fb7fccd6d40605a73055d080b136e9a7e7d0d33a1c5b09e0a7f2c766017ba  3 frames, kbf-rules/3, record 446edd85834ccf869254ddd09305dc7159e7b61703d728849110a9e3ec7784d0',
    'ontology     match  PROVENANCE.json ba6f8117a89226ead8ad7c38dd6657e371b45969bb2ee3580f4cee556317773f and the files it lists',
    'm9 prompt    match  EXPAND_SYSTEM  a1fb0eefabcd052fad39ac975e1b99ff3282285903af2410e1d9d3c4ce639de9',
    'm9 prompt    match  INSTRUCTION  65fe40116e6723ecc5128222fbe5530e7009e79f1cb7a696b12a78138d7f9307',
    'm9 prompt    match  M9_HEADER_FORMAT  b8d59406d1a67240368662f3eb59186faee5ac7b8d6345bf6bb6a0342e35e9bb',
    'm9 prompt    match  SAFETY_RETRY  a56ff266285ed160181bdbd9f2706da7a54f723159e4e3561874570b34b3eec3',
    'm9 prompt    match  SAFETY_RETRY_PROMPT_VERSION  971eb56434c882f07793d3ad9000e29083a828eb3b13767e098eed1f02ed46a7',
    'm9 prompt    match  SAFETY_RETRY_STEP  977f0fa85809c717f5d44bc1dce6db92e7cb4cb0e67a4f420b97fb7fa2e3c6c1',
    'm9 prompt    match  SYSTEM_PROMPT  766ff0b0e2c61316acc1239425c33f299c2f1136814e2ed6c7135f7dda20da15',
    'm9 golden    match  tests/golden/make_golden.py  a7aa210a3a1fce3fa851fe296533eb1052885497a760b65f86c751fd4b286b49',
    'safety gate  code default block, one retry; label M9 block, one retry (applied under --config M9)',
    'label        M9 definition 6482cef4427a707ceee8d16b9b0c7e85c36f82fd35d8c7fa1a268979461d5661  filled in; lookup cards on; builds DWQ-4',
)


def gate_block(mode="block", rule="measured", *, label=None, owner=None, equals=None):
    """A manifest safety_gate block. `label` defaults to the same mode and rule; `owner` is set only when given."""
    if label is None:
        label = {"mode": mode, "retry_rule": rule}
    if equals is None:
        equals = (label.get("mode"), label.get("retry_rule")) == (mode, rule) and owner is None
    block = {"mode": mode, "retry_rule": rule, "label": label, "equals_label": equals,
             "rules_sha256": "ab" * 32, "actions_sha256": "cd" * 32}
    if owner is not None:
        block["owner_decision"] = owner
        block["equals_label"] = False
    return block


def install(root, block, config_name="RE", release="v9.9.9", *, with_gate=True):
    """work/INSTALLED.json naming installer/manifest_<release>.json, with the hash installed_manifest checks.
    with_gate false writes a manifest that has no safety_gate block."""
    root = Path(root)
    manifest = {"release": release, "config": config_name}
    if with_gate:
        manifest["safety_gate"] = block
    (root / "installer").mkdir(parents=True, exist_ok=True)
    (root / "installer" / ("manifest_%s.json" % release)).write_text(json.dumps(manifest), encoding="utf-8")
    digest = hashlib.sha256(json.dumps(manifest, sort_keys=True).encode()).hexdigest()
    (root / "work").mkdir(parents=True, exist_ok=True)
    (root / "work" / "INSTALLED.json").write_text(
        json.dumps({"release": release, "manifest_sha256": digest}, indent=1) + "\n", encoding="utf-8")
    return manifest


def write_label(root, defn):
    path = Path(root) / labels.RECORD_REL
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(defn), encoding="utf-8")
    return path


def gate_lines(lines):
    return [l for l in lines if l.startswith("safety gate")]


def m9_report(defn, manifest=None):
    """verify_report for `defn` on the repository. `manifest` stands in for the install record; None is the checkout."""
    with M9Env(defn) as env:
        if manifest is None:
            return labels.verify_report(ROOT, record=env.path)
        with mock.patch.object(assets, "installed_manifest", return_value=manifest):
            return labels.verify_report(ROOT, record=env.path)


def verify_cli(defn, manifest=None):
    """`verify` as main runs it, with RE's checks stubbed and the label record `defn`. Returns (code, stdout, stderr)."""
    rep = {"index": {"match": True, "sha256": "a" * 64},
           "prompts": {n: {"match": True, "sha256": "b" * 64} for n in config.PROMPT_NAMES},
           "reranker": {"revision": "c" * 40, "cached": None, "match": None}}
    with M9Env(defn) as env, mock.patch.object(config, "verify", return_value=rep):
        real = labels.verify_report

        def wrapped(root=None, environ=None, record=None):
            return real(ROOT, environ, env.path)

        report_patch = mock.patch.object(labels, "verify_report", side_effect=wrapped)
        if manifest is None:
            with report_patch:
                return main_rc(["verify"])
        with report_patch, mock.patch.object(assets, "installed_manifest", return_value=manifest):
            return main_rc(["verify"])


def ns(mode=None, rule=None, config_name=None, defn=None):
    a = cli.build_parser().parse_args(["ask", Q, "--backend", "openai", "--model", "m", "--dry-run"])
    a.safety_gate = mode
    a.safety_retry_rule = rule
    a.config = config_name
    a.label_defn = defn
    return a


class TempTree(unittest.TestCase):
    def setUp(self):
        self.td = tempfile.TemporaryDirectory(prefix="m9_rel_")
        self.root = Path(self.td.name)

    def tearDown(self):
        self.td.cleanup()


# ---------------------------------------------------------------- resolution order
class TestResolveOrder(TempTree):
    def test_each_level_in_order(self):
        """1 explicit, 2 REL, 3 the label under --config M9, 4 the code default. Mode and rule fall through apart."""
        label = filled()  # block, measured
        code = labels.code_default_pair()
        self.assertEqual(code, ("block", "measured"))

        # 4. nothing above the code default. A label that is not selected by --config M9 is not used.
        empty = self.root / "empty"
        empty.mkdir()
        r = labels.resolve_gate(None, None, m9=False, label=label, root=empty)
        self.assertEqual((r["mode_source"], r["rule_source"]), ("code", "code"))
        self.assertEqual((r["mode"], r["retry_rule"]), code)
        self.assertIsNone(r["release"])
        self.assertFalse(r["installed"])

        # 3. --config M9, no release: the label, including a retry rule that is not the code default.
        labelled = filled(mode="annotate", rule="contract")
        r = labels.resolve_gate(None, None, m9=True, label=labelled, root=empty)
        self.assertEqual((r["mode_source"], r["rule_source"]), ("label", "label"))
        self.assertEqual((r["mode"], r["retry_rule"]), ("annotate", "contract"))

        # 2. an installed release wins over the label and over the code default.
        install(self.root, gate_block("annotate", "contract", owner="OD-1",
                                      label={"mode": "block", "retry_rule": "measured"}))
        r = labels.resolve_gate(None, None, m9=True, label=label, root=self.root)
        self.assertEqual((r["mode_source"], r["rule_source"]), ("release", "release"))
        self.assertEqual((r["mode"], r["retry_rule"]), ("annotate", "contract"))
        self.assertEqual(r["release"], {"mode": "annotate", "retry_rule": "contract"})
        self.assertFalse(r["refused"])  # an Owner decision is what lets this differ from the label

        # 1. an explicit flag or request field wins over the release. An unset rule still falls through to REL.
        r = labels.resolve_gate("off", None, m9=True, label=label, root=self.root)
        self.assertEqual((r["mode_source"], r["rule_source"]), ("explicit", "release"))
        self.assertEqual((r["mode"], r["retry_rule"]), ("off", "contract"))
        r = labels.resolve_gate("block", "measured", m9=True, label=label, root=self.root)
        self.assertEqual((r["mode_source"], r["rule_source"]), ("explicit", "explicit"))
        self.assertEqual((r["mode"], r["retry_rule"]), ("block", "measured"))

    def test_flags_stay_unset_when_rel_equals_the_code_default_and_the_label(self):
        """REL block/measured, the label the same, no --config M9: the flags stay unset, as they are today."""
        d = filled()
        write_label(self.root, d)
        install(self.root, gate_block("block", "measured"))
        a = ns()
        r = labels.apply_resolved_gate(a, None, None, root=self.root)
        self.assertEqual(r["mode_source"], "release")
        self.assertEqual((r["mode"], r["retry_rule"]), ("block", "measured"))
        self.assertIsNone(a.safety_gate)
        self.assertIsNone(a.safety_retry_rule)
        self.assertFalse(r["refused"])

    def test_rel_overrides_the_label_and_an_explicit_flag_overrides_rel(self):
        d = filled()  # block, measured
        install(self.root, gate_block("annotate", "measured", owner="OD-2",
                                      label={"mode": "block", "retry_rule": "measured"}))
        a = ns(config_name="M9", defn=d)
        with M9Env(d):
            cli.apply_label(a)
            self.assertEqual(a.safety_gate, "block")  # the label, before REL
            labels.apply_resolved_gate(a, None, None, root=self.root)
        self.assertEqual(a.safety_gate, "annotate")
        self.assertIsNone(a.safety_retry_rule)  # measured stays the unset option

        flagged = ns(mode="block", config_name="M9", defn=d)
        labels.apply_resolved_gate(flagged, "block", None, root=self.root)
        self.assertEqual(flagged.safety_gate, "block")

    def test_a_release_rule_that_is_not_measured_is_set(self):
        d = filled()
        install(self.root, gate_block("block", "contract", owner="OD-3",
                                      label={"mode": "block", "retry_rule": "measured"}))
        a = ns()
        labels.apply_resolved_gate(a, None, None, root=self.root)
        self.assertIsNone(a.safety_gate)  # block is the code default; the flag stays unset
        self.assertEqual(a.safety_retry_rule, "contract")

    def test_a_changed_manifest_is_not_an_install(self):
        install(self.root, gate_block())
        (self.root / "installer" / "manifest_v9.9.9.json").write_text('{"release": "v9.9.9"}', encoding="utf-8")
        self.assertIsNone(assets.installed_manifest(self.root))
        r = labels.resolve_gate(None, None, root=self.root)
        self.assertEqual(r["mode_source"], "code")
        self.assertFalse(r["installed"])


# ---------------------------------------------------------------- refused without an Owner decision; allowed with one
class TestOwnerDecision(TempTree):
    def test_commands_that_load_a_differing_release_exit_2(self):
        """The committed label's gate is still null, so any concrete REL differs from it."""
        manifest = {"config": "RE", "safety_gate": gate_block("block", "measured", equals=False,
                                                              label={"mode": None, "retry_rule": None})}
        argv_sets = (["ask", Q, "--dry-run", "--backend", "openai", "--model", "m"],
                     ["ask", Q, "--safety-gate", "off", "--dry-run", "--backend", "openai", "--model", "m"],
                     ["chat", "--dry-run", "--backend", "openai", "--model", "m"],
                     ["serve", "--dry-run", "--backend", "openai", "--model", "m"])
        with mock.patch.object(assets, "installed_manifest", return_value=manifest):
            for argv in argv_sets:
                rc, out, err = main_rc(argv)
                self.assertEqual(rc, 2, argv)
                self.assertEqual(err.strip(), REFUSAL)
                self.assertEqual(out, "")

    def test_with_an_owner_decision_the_command_is_not_refused(self):
        block = gate_block("annotate", "measured", owner="OD-9", label={"mode": None, "retry_rule": None})
        manifest = {"config": "RE", "safety_gate": block}

        def stopped(*args, **kwargs):
            raise assets.AssetError("error: stopped after the release check")

        with mock.patch.object(assets, "installed_manifest", return_value=manifest), \
                mock.patch.object(assets, "check_runtime", stopped):
            rc, out, err = main_rc(["ask", Q, "--dry-run", "--backend", "openai", "--model", "m"])
        self.assertEqual(rc, 2)
        self.assertNotIn("Owner decision", err)
        self.assertNotIn("differs from the label", err)
        self.assertIn("stopped after the release check", err)

    def test_a_filled_label_that_differs_is_refused_until_there_is_an_owner_decision(self):
        d = filled()  # block, measured
        install(self.root, gate_block("annotate", "measured", equals=False,
                                      label={"mode": "block", "retry_rule": "measured"}))
        a = ns(config_name="M9", defn=d)
        with M9Env(d):
            cli.apply_label(a)
            with self.assertRaises(assets.AssetError) as cm:
                labels.apply_resolved_gate(a, None, None, root=self.root)
        self.assertEqual(str(cm.exception), REFUSAL)

        install(self.root, gate_block("annotate", "measured", owner="OD-4",
                                      label={"mode": "block", "retry_rule": "measured"}))
        a = ns(config_name="M9", defn=d)
        with M9Env(d):
            cli.apply_label(a)
            labels.apply_resolved_gate(a, None, None, root=self.root)
        self.assertEqual(a.safety_gate, "annotate")

    def test_with_an_owner_decision_the_run_is_not_m9_and_prints_the_unmeasured_banner(self):
        """REL annotate, the label block. The line is the unmeasured banner a differing gate already prints."""
        d = filled()
        install(self.root, gate_block("annotate", "measured", owner="OD-5",
                                      label={"mode": "block", "retry_rule": "measured"}))
        a = cli.build_parser().parse_args(m9_argv(["--json"]))
        reason = "safety gate annotate (M9 was measured with block, one retry)"
        with M9Env(d), stubbed(d["catalogue_hash"]):
            explicit = (a.safety_gate, a.safety_retry_rule)
            cli.apply_label(a)
            labels.apply_resolved_gate(a, *explicit, root=self.root)
            a.safety_verifier_obj = None
            a.safety_gate_obj = sg.SafetyGate.for_mode(
                a.safety_gate, **({} if a.safety_retry_rule is None else {"retry_rule": a.safety_retry_rule}))
            a.lookup_kb = object()
            a.kb_entries_obj = label_kb(d)
            a.thorough_profile, a.thorough_checker = None, None
            import io
            import contextlib
            out, err = io.StringIO(), io.StringIO()
            with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
                cli.run_one(a.question, StubGen(DWQ4, XB, [CLEAN]), config.load(), a, None)
        body = json.loads(out.getvalue())
        self.assertIs(body["measured"], False)
        self.assertEqual(body["unmeasured_reasons"][0], reason)
        self.assertNotIn("measured_as", body)
        self.assertNotIn("label_line", body)
        self.assertNotIn("MEASURED CONFIGURATION M9", err.getvalue())

    def test_a_differing_retry_rule_with_an_owner_decision_names_the_rule(self):
        d = filled()
        install(self.root, gate_block("block", "contract", owner="OD-6",
                                      label={"mode": "block", "retry_rule": "measured"}))
        a = cli.build_parser().parse_args(m9_argv(["--json"]))
        with M9Env(d), stubbed(d["catalogue_hash"]):
            explicit = (a.safety_gate, a.safety_retry_rule)
            cli.apply_label(a)
            labels.apply_resolved_gate(a, *explicit, root=self.root)
            self.assertEqual((a.safety_gate, a.safety_retry_rule), ("block", "contract"))
            a.safety_verifier_obj = None
            a.safety_gate_obj = sg.SafetyGate.for_mode(a.safety_gate, retry_rule=a.safety_retry_rule)
            a.lookup_kb = object()
            a.kb_entries_obj = label_kb(d)
            a.thorough_profile, a.thorough_checker = None, None
            import io
            import contextlib
            out, err = io.StringIO(), io.StringIO()
            with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
                cli.run_one(a.question, StubGen(DWQ4, XB, [CLEAN]), config.load(), a, None)
        body = json.loads(out.getvalue())
        self.assertEqual(body["unmeasured_reasons"][0],
                         "safety retry rule contract (M9 was measured with block, one retry)")
        self.assertNotIn("MEASURED CONFIGURATION M9", out.getvalue() + err.getvalue())

    def test_an_unreadable_label_is_refused_with_its_own_message(self):
        """REL is present and the label record cannot be read: exit 2, and not the differs message."""
        install(self.root, gate_block("block", "measured"))
        with self.assertRaises(assets.AssetError) as cm:
            labels.apply_resolved_gate(ns(), None, None, root=self.root)
        self.assertEqual(str(cm.exception), UNREADABLE)
        self.assertEqual(cm.exception.code, 2)
        self.assertNotIn("differs from the label", str(cm.exception))

        manifest = {"config": "RE", "safety_gate": gate_block("block", "measured")}
        argv_sets = (["ask", Q, "--dry-run", "--backend", "openai", "--model", "m"],
                     ["ask", Q, "--safety-gate", "off", "--dry-run", "--backend", "openai", "--model", "m"],
                     ["chat", "--dry-run", "--backend", "openai", "--model", "m"],
                     ["serve", "--dry-run", "--backend", "openai", "--model", "m"])
        missing = self.root / "no-label.json"
        with mock.patch.object(assets, "installed_manifest", return_value=manifest), \
                mock.patch.object(labels, "RECORD", missing):
            for argv in argv_sets:
                rc, out, err = main_rc(argv)
                self.assertEqual(rc, 2, argv)
                self.assertEqual(err.strip(), UNREADABLE)
                self.assertEqual(out, "")


# ---------------------------------------------------------------- verify's safety gate line
class TestVerifyLine(TempTree):
    def assert_one_gate(self, lines, expected):
        self.assertEqual(gate_lines(lines), [expected])
        i = lines.index(expected)
        self.assertTrue(lines[i + 1].startswith("label        M9 definition"), lines)

    def test_not_installed_is_the_base_report(self):
        """A checkout that was never installed: one line, the base verify_report, exit unchanged."""
        lines, failed = m9_report(filled())
        self.assertFalse(failed)
        self.assertEqual(tuple(lines), BASE_VERIFY)
        self.assert_one_gate(lines, BASE_GATE)
        self.assertNotIn("not installed", "\n".join(lines))
        rc, out, err = verify_cli(filled())
        self.assertEqual((rc, err), (0, ""))
        self.assertEqual(gate_lines(out.splitlines()), [BASE_GATE])

    def test_an_installed_gate_replaces_that_line(self):
        d = filled()  # block, measured
        lines, failed = m9_report(d, {"config": "RE", "safety_gate": gate_block("block", "measured")})
        self.assertFalse(failed)
        self.assert_one_gate(lines, MATCH)

        ann = filled(mode="annotate")
        lines, failed = m9_report(ann, {"config": "M9", "safety_gate": gate_block("annotate", "measured")})
        self.assertFalse(failed)
        self.assert_one_gate(lines, ANNOTATE_MATCH)

        # REL equals the label, and the configuration being verified is RE, so it differs from the code default.
        lines, failed = m9_report(ann, {"config": "RE", "safety_gate": gate_block("annotate", "measured")})
        self.assertTrue(failed)
        self.assert_one_gate(lines, "safety gate  code default block, one retry; label M9 annotate; "
                                    "release setting annotate: differs")
        rc, out, err = verify_cli(ann, {"config": "RE", "safety_gate": gate_block("annotate", "measured")})
        self.assertEqual((rc, err), (1, ""))
        self.assertEqual(gate_lines(out.splitlines()), [
            "safety gate  code default block, one retry; label M9 annotate; release setting annotate: differs"])

        # REL is the code default, and still differs from the label when there is no Owner decision.
        lines, failed = m9_report(ann, {"config": "RE", "safety_gate": gate_block(
            "block", "measured", equals=False, label={"mode": "annotate", "retry_rule": "measured"})})
        self.assertTrue(failed)
        self.assert_one_gate(lines, DIFFERS_LABEL)

        # M9's effective default is the label. An Owner decision does not hide a difference from it.
        lines, failed = m9_report(d, {"config": "M9", "safety_gate": gate_block(
            "annotate", "measured", owner="OD-8", label={"mode": "block", "retry_rule": "measured"})})
        self.assertTrue(failed)
        self.assert_one_gate(lines, DIFFERS_DEFAULT)

    def test_an_installed_manifest_without_a_gate_block(self):
        d = filled()
        lines, failed = m9_report(d, {"config": "M9", "release": "v9.9.9"})
        self.assertTrue(failed)
        self.assert_one_gate(lines, MISSING_GATE)
        rc, out, err = verify_cli(d, {"config": "M9"})
        self.assertEqual((rc, err), (1, ""))
        self.assertEqual(gate_lines(out.splitlines()), [MISSING_GATE])

        # an older manifest, from before the release setting: the existing line, and it does not fail
        lines, failed = m9_report(d, {"config": "RE", "release": "v1"})
        self.assertFalse(failed)
        self.assertEqual(tuple(lines), BASE_VERIFY)
        self.assert_one_gate(lines, BASE_GATE)
        rc, out, err = verify_cli(d, {"config": "RE"})
        self.assertEqual((rc, err), (0, ""))
        self.assertEqual(gate_lines(out.splitlines()), [BASE_GATE])

    def test_the_line_is_read_from_the_install_record_on_disk(self):
        d = filled()
        path = write_label(self.root, d)
        install(self.root, None, config_name="M9", with_gate=False)
        lines, failed = labels.verify_report(self.root, record=path)
        self.assertTrue(failed)
        self.assertEqual(gate_lines(lines), [MISSING_GATE])
        install(self.root, gate_block("block", "measured"), config_name="RE")
        lines, _ = labels.verify_report(self.root, record=path)
        self.assertEqual(gate_lines(lines), [MATCH])


# ---------------------------------------------------------------- /healthz
class TestHealthz(unittest.TestCase):
    def service(self, **kw):
        return service.Service(StubGen(DWQ4, XB, [CLEAN]), config.load(), safety_gate="block", **kw)

    def test_no_label_and_no_install_is_the_full_object(self):
        with mock.patch.object(assets, "installed_manifest", return_value=None):
            bare = self.service()
            bare_gate = bare.health()["safety_gate"]
            sha = bare._gates["block"].rules["actions_sha256"]
            d = filled()
            labelled = self.service(label=d, lookup_kb=object(), kb_entries=label_kb(d))
            h = labelled.health()
        self.assertEqual(set(bare_gate), {"mode", "retry_rule", "actions_sha256", "label", "release", "equals_release"})
        self.assertEqual(bare_gate, {"mode": "block", "retry_rule": "measured", "actions_sha256": sha,
                                     "label": None, "release": None, "equals_release": False})
        self.assertEqual(bare_gate["actions_sha256"], sg.SafetyGate("block").rules["actions_sha256"])
        gate = h["safety_gate"]
        self.assertEqual(gate["mode"], "block")
        self.assertEqual(gate["actions_sha256"], sha)
        self.assertEqual(h["default_mode"], "default")
        self.assertEqual(gate["retry_rule"], "measured")  # the service's None
        self.assertIsNone(gate["release"])
        self.assertEqual(gate["label"], {"name": "M9", "mode": "block", "retry_rule": "measured"})
        self.assertIs(gate["equals_release"], False)
        for key in ("status", "index_sha256", "reranker_revision", "history"):
            self.assertIn(key, h)

    def test_an_install_without_a_gate_block_has_a_null_release(self):
        with mock.patch.object(assets, "installed_manifest", return_value={"config": "RE"}):
            gate = self.service().health()["safety_gate"]
        self.assertIsNone(gate["label"])
        self.assertIsNone(gate["release"])
        self.assertIs(gate["equals_release"], False)
        self.assertEqual(set(gate), {"mode", "retry_rule", "actions_sha256", "label", "release", "equals_release"})

    def test_no_label_reports_null_and_a_matching_release_is_equal(self):
        block = gate_block("block", "measured")
        manifest = {"config": "RE", "safety_gate": block}
        with mock.patch.object(assets, "installed_manifest", return_value=manifest):
            h = self.service().health()["safety_gate"]
        self.assertEqual(h["mode"], "block")
        self.assertEqual(h["retry_rule"], "measured")
        self.assertIsNone(h["label"])
        self.assertEqual(h["release"], {"mode": "block", "retry_rule": "measured"})
        self.assertIs(h["equals_release"], True)

    def test_equals_release_is_false_when_the_service_mode_differs(self):
        manifest = {"config": "RE", "safety_gate": gate_block("annotate", "measured")}
        with mock.patch.object(assets, "installed_manifest", return_value=manifest):
            h = self.service().health()["safety_gate"]
        self.assertEqual(h["release"], {"mode": "annotate", "retry_rule": "measured"})
        self.assertIs(h["equals_release"], False)

    def test_an_explicit_retry_rule_is_the_one_reported(self):
        with mock.patch.object(assets, "installed_manifest", return_value=None):
            h = self.service(safety_retry_rule="contract").health()["safety_gate"]
        self.assertEqual(h["retry_rule"], "contract")
        self.assertIsNone(h["release"])
        self.assertIsNone(h["label"])


# ---------------------------------------------------------------- the catalogue hash actually loaded
class TestCatalogueHash(unittest.TestCase):
    def service(self, lookup, defn=None):
        d = defn or filled()
        return d, service.Service(StubGen(DWQ4, XB, [CLEAN]), config.load(), safety_gate="block", label=d,
                                  lookup_kb=lookup, kb_entries=label_kb(d))

    def test_a_different_catalogue_hash_is_a_deviation(self):
        d = filled()

        class Loaded(object):
            catalogue_sha256 = "ab" * 32

        _, svc = self.service(Loaded(), d)
        why = svc._label_deviations("default", "k6", "block")
        self.assertTrue(any("other catalogues" in w for w in why), why)
        self.assertTrue(svc.label_start_line().startswith("label: not M9"))
        self.assertIsNone(svc.health()["label"])

    def test_the_loaded_hash_matching_the_label_is_not_a_deviation(self):
        d = filled()

        class Loaded(object):
            pass

        loaded = Loaded()
        loaded.catalogue_sha256 = d["catalogue_hash"]
        _, svc = self.service(loaded, d)
        self.assertEqual(svc._label_deviations("default", "k6", "block"), [])

    def test_lookup_off_keeps_todays_reason(self):
        d = filled()
        _, svc = self.service(None, d)
        why = svc._label_deviations("default", "k6", "block")
        self.assertTrue(any(w.startswith("lookup cards off") for w in why), why)
        self.assertFalse(any("catalogue_sha256" in w for w in why))
