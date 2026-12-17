"""preview.3: a shell substitution inside a credential's value is one unit and is redacted whole, with anything glued
to it (the Owner's "hide more only", item 96). Before, only the value's first word was hidden: the runtime turned
`export KAFKA_PASSWORD=$(echo X | base64 -d)` into `export KAFKA_PASSWORD=[REDACTED] X | base64 -d)`.

Offline, CPU only; every value here is made up. The comparisons with 87be8dc (the code G6 passed) load that commit's
kafka_sre_rag from git into a temporary folder under another package name; without git or the commit they skip."""
import importlib
import importlib.util
import io
import re
import subprocess
import sys
import tarfile
import tempfile
import time
import unittest
from difflib import SequenceMatcher
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from kafka_sre_rag.tools import diagnose as dg  # noqa: E402
from kafka_sre_rag.tools import k8s_server as srv  # noqa: E402

OLD_COMMIT = "87be8dc"
OLD = {}  # "srv", "dg": the 87be8dc modules, loaded in setUpModule
_TMP = []

# Values whose every character must be hidden; each is a substitution, some with a literal glued to it.
SUBST_VALUES = [
    "$(echo TWFkZVVwVmFsdWU= | base64 -d)",
    "$(echo S3cretValue-1 | base64 -d)",
    "$(echo -n S3cretValue-1 | base64 --decode)",
    "$(echo S3cretValue-1)",
    "$(cat /run/s3cret/f)S3cretValue-1",          # a literal glued after
    "S3cret$(echo Value-1)",                      # a literal glued before
    "S3cret$(echo Value-1)Tail-2",                # both
    "$(echo $(cat /run/s3cret/f) S3cretValue-1)",  # one nested level
    "$(echo $(cat /run/s3cret/f) | base64 -d)",
    "$(printf '%s' S3cretValue-1)",
    "$(echo \"S3cretValue-1\")",
    "`echo S3cretValue-1`",
    "`echo TWFkZVVwVmFsdWU= | base64 -d`",
    "`cat /run/s3cret/f`S3cretValue-1",
    "${S3CRET_VALUE_1}",
    "${VAULT_PASS:-S3cretValue-1}",
    "${VAULT_PASS:-${S3CRET_FALLBACK}}",          # one nested level
    "${VAULT_PASS:-$(echo S3cretValue-1)}",
]
ENV_KEYS = ["KAFKA_PASSWORD", "KEYSTORE_PASSWORD", "SASL_PASSWORD", "SSL_KEY_PASSPHRASE", "ADMIN_TOKEN",
            "AWS_SECRET_ACCESS_KEY"]                           # stage 1: _ENV_LINE
KV_KEYS = ["password", "Password", "ssl.keystore.password", "sasl.password", "token", "api_key", "client_secret"]  # _KV
LINES = ["{k}={v}", "export {k}={v}", "{k}=\"{v}\"", "export {k}=\"{v}\"", "{k}: {v}", "{k}: \"{v}\"",
         "+ export {k}={v} && exec /opt/kafka/run.sh", "  - name: x\n    args: [\"--x\", \"{k}={v}\", \"--y\"]"]
# The forms that were reported to leak at 87be8dc, through the whole runtime path.
PROBES = [
    ("export KAFKA_PASSWORD=$(echo TWFkZVVwVmFsdWU= | base64 -d)", "export KAFKA_PASSWORD=[REDACTED]"),
    ("ssl.keystore.password=$(echo S3cretValue-1 | base64 -d)", "ssl.keystore.password=[REDACTED]"),
    ("KEYSTORE_PASSWORD=$(echo S3cretValue-1)", "KEYSTORE_PASSWORD=[REDACTED]"),
    ("password=$(echo S3cretValue-1)", "password=[REDACTED]"),
    ("KEYSTORE_PASSWORD=$(cat /f)S3cretValue-1", "KEYSTORE_PASSWORD=[REDACTED]"),
    ("password=$(cat /f)S3cretValue-1", "password=[REDACTED]"),
    ("export SASL_PASSWORD=\"$(echo -n S3cretValue-1 | base64 --decode)\"", "export SASL_PASSWORD=\"[REDACTED]\""),
]
MARK = re.compile(r"\[REDACTED[^\]\n]*\]")


def cases():
    """(input, expected) for every key, line form and value; the value becomes one [REDACTED]."""
    out = []
    for k in ENV_KEYS + KV_KEYS:
        for line in LINES:
            for v in SUBST_VALUES:
                if "\"" in v and "\"{v}\"" in line:
                    continue  # a double quote inside a double-quoted value is not a shell form
                text = line.format(k=k, v=v)
                if srv._BLOB.search(text):  # `x.password: <16 or more characters>` is a whole blob, quotes too (as before)
                    want = srv._BLOB.sub(lambda m: m.group(1) + "[REDACTED]", text)
                else:
                    want = line.format(k=k, v="[REDACTED]")
                out.append((text, want))
    return out


class FakeRunner(srv.Runner):
    def __init__(self, text):
        super().__init__(context="ctx", kubeconfig="kc", run=lambda argv: (0, text, ""))


def runtime(text, s=srv, d=dg):
    """The runtime path of a tool's output: the tool server's output step, then diagnose's check and redaction."""
    if s is srv:
        _, out = s.call_tool(FakeRunner(text), "k8s_logs", {"namespace": "kafka", "pod": "p-0"})
    else:
        out = s.redact(text)
    return d.redact_leaks(out) if d.leak_kinds(out) else out


def hide_more_violation(old, new):
    """True when new shows text that old hides: a replaced or inserted part of new that is not marker text. Each
    marker counts as one unit, so its letters cannot align with old text."""
    if old == new:
        return False
    atom = "\ue000"
    o, n = MARK.sub(atom, old.replace(atom, "?")), MARK.sub(atom, new.replace(atom, "?"))
    for tag, _i1, _i2, j1, j2 in SequenceMatcher(None, o, n, autojunk=False).get_opcodes():
        if tag in ("replace", "insert") and n[j1:j2].strip(atom):
            return True
    return False


def _load_old():
    p = subprocess.run(["git", "-C", str(ROOT), "archive", "--format=tar", OLD_COMMIT, "kafka_sre_rag"],
                       capture_output=True, timeout=60)
    if p.returncode != 0:
        return
    tmp = tempfile.TemporaryDirectory()
    _TMP.append(tmp)
    with tarfile.open(fileobj=io.BytesIO(p.stdout)) as tf:
        tf.extractall(tmp.name, filter="data")
    pkg, alias = Path(tmp.name) / "kafka_sre_rag", "kafka_sre_rag_87be8dc"
    spec = importlib.util.spec_from_file_location(alias, pkg / "__init__.py", submodule_search_locations=[str(pkg)])
    mod = importlib.util.module_from_spec(spec)
    sys.modules[alias] = mod
    spec.loader.exec_module(mod)
    OLD["srv"] = importlib.import_module(alias + ".tools.k8s_server")
    OLD["dg"] = importlib.import_module(alias + ".tools.diagnose")


def setUpModule():
    try:
        _load_old()
    except (OSError, subprocess.SubprocessError, tarfile.TarError, ImportError):
        OLD.clear()


def tearDownModule():
    for t in _TMP:
        t.cleanup()


def need_old(test):
    if not OLD:
        test.skipTest(f"{OLD_COMMIT} is not available from git here")


class Probes(unittest.TestCase):
    def test_the_reported_probes_are_redacted_whole_through_redact_the_runtime_path_and_stage_2(self):
        for text, want in PROBES:
            with self.subTest(text=text):
                self.assertEqual(srv.redact(text), want)
                self.assertEqual(runtime(text), want)
                self.assertEqual(dg.redact_leaks(text), want)
                self.assertNotIn("S3cret", runtime(text))
                self.assertNotIn("TWFkZVVw", runtime(text))

    def test_each_probe_leaked_at_87be8dc(self):
        need_old(self)
        for text, want in PROBES:
            with self.subTest(text=text):
                self.assertNotEqual(runtime(text, OLD["srv"], OLD["dg"]), want)


class Forms(unittest.TestCase):
    def test_every_key_line_and_substitution_form_is_one_redacted_unit_in_redact(self):
        for text, want in cases():
            with self.subTest(text=text):
                self.assertEqual(srv.redact(text), want)

    def test_and_through_the_full_runtime_path(self):
        for text, want in cases():
            with self.subTest(text=text):
                self.assertEqual(runtime(text), want)

    def test_stage_2_alone_redacts_them_whole_too(self):
        for k in ENV_KEYS + KV_KEYS:
            self.assertTrue(dg._LEAK_PATTERNS[1][1].search(k + "=xyz"), k)
            for line in LINES + ["{k}='{v}'", "export {k}='{v}'"]:
                for v in SUBST_VALUES:
                    if ("\"" in v and "\"{v}\"" in line) or ("'" in v and "'{v}'" in line):
                        continue
                    text, want = line.format(k=k, v=v), line.format(k=k, v="[REDACTED]")
                    with self.subTest(text=text):
                        self.assertEqual(dg.redact_leaks(text), want)
                        self.assertIn("credential", dg.leak_kinds(text))

    def test_single_quotes_are_caught_on_the_runtime_path(self):
        for k in ("KAFKA_PASSWORD", "password"):
            text = f"export {k}='$(echo S3cretValue-1 | base64 -d)'"
            self.assertEqual(runtime(text), f"export {k}='[REDACTED]'")

    def test_values_without_a_substitution_are_redacted_as_before(self):
        for text, want in [("password=S3cretValue-1 rest", "password=[REDACTED] rest"),
                           ("KAFKA_PASSWORD=\"S3cretValue-1\"", "KAFKA_PASSWORD=\"[REDACTED]\""),
                           ("token: S3cretValue-1, next", "token: [REDACTED], next"),
                           ("password=$ x", "password=[REDACTED] x"),
                           ("password=a$b(c)d e", "password=[REDACTED] e"),
                           ("password: <set to the key 'p' in secret 's'>", "password: <set to the key 'p' in secret 's'>")]:
            with self.subTest(text=text):
                self.assertEqual(srv.redact(text), want)

    def test_stage_2_still_keeps_markers_and_placeholders(self):
        for text in ("password=[REDACTED]", "password: <set to the key 'p' in secret 's'>", "password=***", "token: null"):
            with self.subTest(text=text):
                self.assertEqual(dg.leak_kinds(text), [])

    def test_a_substitution_ends_at_the_line(self):
        text = "password=$(echo S3cretValue-1\nnext line) here"
        self.assertTrue(srv.redact(text).endswith("\nnext line) here"))


class Idempotence(unittest.TestCase):
    def test_a_second_pass_changes_nothing(self):
        texts = [t for t, _ in cases()] + [t for t, _ in PROBES] + list(UNPARSED.values())
        for text in texts:
            with self.subTest(text=text):
                once = srv.redact(text)
                self.assertEqual(srv.redact(once), once)
                r = runtime(text)
                self.assertEqual(runtime(r), r)
                s2 = dg.redact_leaks(text)
                self.assertEqual(dg.redact_leaks(s2), s2)


# Forms a one-unit regex does not parse; whether their literal is hidden whole, as measured. They are outside the
# change (no hide-to-end-of-line fallback): the Architect rules on them.
UNPARSED = {
    "a ) inside quotes": "password=$(echo \"S3cret)Value-1\" )",
    "a ) inside quotes, a space after it": "password=$(echo \"S3cret) Value-1\")",
    "two nested levels": "password=$(echo $(echo $(cat /run/s3cret/f)) S3cretValue-1)",
    "an unterminated $(": "password=$(echo S3cretValue-1 | base64 -d",
    "a $( that spans lines": "password=$(echo S3cretValue-1 |\n  base64 -d)",
}
UNPARSED_HIDDEN = {  # True: no part of the literal is visible after the runtime path
    "a ) inside quotes": True,
    "a ) inside quotes, a space after it": False,
    "two nested levels": False,
    "an unterminated $(": False,
    "a $( that spans lines": False,
}


def literal_visible(out):
    return any(w in out for w in ("S3cret", "Value-1", "base64", "/run/s3cret"))


class Unparsed(unittest.TestCase):
    def test_the_measured_status_of_each_unparsed_form(self):
        for name, text in UNPARSED.items():
            with self.subTest(form=name):
                self.assertEqual(not literal_visible(runtime(text)), UNPARSED_HIDDEN[name])

    def test_they_hide_no_less_than_87be8dc(self):
        need_old(self)
        for name, text in UNPARSED.items():
            with self.subTest(form=name):
                self.assertFalse(hide_more_violation(OLD["srv"].redact(text), srv.redact(text)))
                self.assertFalse(hide_more_violation(runtime(text, OLD["srv"], OLD["dg"]), runtime(text)))


class HideMoreOnly(unittest.TestCase):
    def test_the_checker(self):
        self.assertFalse(hide_more_violation("x=[REDACTED] a b)", "x=[REDACTED]"))
        self.assertFalse(hide_more_violation("x=a", "x=[REDACTED]"))
        self.assertTrue(hide_more_violation("x=[REDACTED] a", "x=S3cret a"))
        self.assertTrue(hide_more_violation("x=[REDACTED]", "x=[REDACTED]S"))
        self.assertTrue(hide_more_violation("x=[REDACTED] y", "x=[REDACTED]]"))
        self.assertFalse(hide_more_violation("k=$(x y)K:'$(echo L -d)'", "k=[REDACTED]'[REDACTED]'"))

    def test_no_test_input_shows_text_that_87be8dc_hides(self):
        need_old(self)
        texts = ([t for t, _ in cases()] + [t for t, _ in PROBES] + list(UNPARSED.values()) + list(STILL_VISIBLE)
                 + [line.format(k=k, v=v) for k in ENV_KEYS + KV_KEYS for line in ("{k}='{v}'",) for v in SUBST_VALUES])
        for text in texts:
            with self.subTest(text=text):
                self.assertFalse(hide_more_violation(OLD["srv"].redact(text), srv.redact(text)))
                self.assertFalse(hide_more_violation(runtime(text, OLD["srv"], OLD["dg"]), runtime(text)))
                self.assertFalse(hide_more_violation(OLD["dg"].redact_leaks(text), dg.redact_leaks(text)))


# Substitution values outside the change: visible, whole or in part, at 87be8dc and still at the new head (reported,
# not fixed; each needs its own decision).
STILL_VISIBLE = [
    "KP=$(echo S3cretValue-1)",
    "keytool -list -storepass $(echo S3cretValue-1) -keystore k.jks",
    "keytool -list -storepass \"$(echo S3cretValue-1)\" -keystore k.jks",
    "PASS=$(echo S3cretValue-1)",
    "pw=$(echo S3cretValue-1)",
    "export KEYSTORE_PASS=$(cat /run/s3cret/f)S3cretValue-1",
    "-Djavax.net.ssl.keyStorePassword=$(echo S3cretValue-1)",
    "\"KAFKA_PASSWORD=\\\"$(echo S3cretValue-1 | base64 -d)\\\"\"",
    "Authorization: Bearer $(cat /run/s3cret/token)",
    "SSL_TRUSTSTORE_SECRET='$(echo S3cretValue-1)'",
]


class StillVisible(unittest.TestCase):
    def test_they_stay_partly_visible(self):
        for text in STILL_VISIBLE:
            with self.subTest(text=text):
                self.assertTrue(literal_visible(runtime(text)))


def exact_violation(old, new):
    """The exact hide-more check (replay.py's): True unless new is old with some parts replaced by markers, i.e. new's
    pieces between its markers are found in old in order, the first at old's start and the last at its end."""
    if old == new:
        return False
    pieces = MARK.split(new)
    if len(pieces) == 1 or not old.startswith(pieces[0]):
        return True
    pos = len(pieces[0])
    for piece in pieces[1:-1]:
        i = old.find(piece, pos)
        if i < 0:
            return True
        pos = i + len(piece)
    return not (len(old) - len(pieces[-1]) >= pos and old.endswith(pieces[-1]))


# Round 3 (the Owner's decision of 17 Dec 2026, item 96): basic-auth, with _AUTHZ's four schemes, takes the unit.
AUTHZ = [
    "authorization: basic $(echo user:S3cretValue-1 | base64)",
    "authorization: basic $(echo user:S3cretValue-1 | base64 -w0)",
    "Authorization: Basic \"$(echo user:S3cretValue-1 | base64)\"",
    "authorization: basic `echo user:S3cretValue-1 | base64`",
    "Authorization: Basic ${AUTH:-$(echo user:S3cretValue-1 | base64)}",
    "{\"Authorization\": \"Basic $(echo user:S3cretValue-1 | base64)\"}",
    "curl -s -H 'Authorization: Basic $(echo user:S3cretValue-1 | base64)' https://kafka.example/api",
    "Authorization: token $(cat /run/s3cret/token-file)",
    "Authorization: Digest $(echo user:S3cretValue-1 | md5sum)",
]


class Authz(unittest.TestCase):
    def test_each_form_is_hidden_through_redact_the_runtime_path_and_stage_2(self):
        for text in AUTHZ:
            with self.subTest(text=text):
                for out in (srv.redact(text), runtime(text), dg.redact_leaks(text)):
                    self.assertFalse(literal_visible(out), out)

    def test_and_hides_no_less_than_87be8dc_by_the_exact_check(self):
        need_old(self)
        for text in AUTHZ:
            with self.subTest(text=text):
                self.assertFalse(exact_violation(OLD["srv"].redact(text), srv.redact(text)))
                self.assertFalse(exact_violation(runtime(text, OLD["srv"], OLD["dg"]), runtime(text)))
                self.assertFalse(exact_violation(OLD["dg"].redact_leaks(text), dg.redact_leaks(text)))

    def test_87be8dc_showed_part_of_each(self):
        need_old(self)
        for text in AUTHZ:
            with self.subTest(text=text):
                self.assertTrue(literal_visible(runtime(text, OLD["srv"], OLD["dg"])))

    def test_the_exact_check(self):
        self.assertTrue(exact_violation("x=[REDACTED] y", "x=[REDACTED]]"))
        self.assertFalse(exact_violation("a $(b c) $(b", "a [REDACTED] $(b"))
        self.assertTrue(exact_violation("pw=[REDACTED]", "pw=S[REDACTED]"))


# Round 1 found these: a longer unit swallowed the key of a later match whose value 87be8dc hid. Round 2 hides the
# union of 87be8dc's spans and the unit spans per stage, so they are hidden whole.
SWALLOWED = [
    "token=$(x y)password\"=S3cretValue-1",
    "X_TOKEN=$(x y)PASSWORD\"=S3cretValue-1",
    "password=$(echo authorization: basic )S3cret;Value-1",
    "password=$(echo name: X_PASS)\n  value: S3cretValue-1",
]


class Swallowed(unittest.TestCase):
    def test_a_swallowed_key_is_hidden_in_redact_the_runtime_path_and_stage_2(self):
        for text in SWALLOWED:
            with self.subTest(text=text):
                for out in (srv.redact(text), runtime(text), dg.redact_leaks(text)):
                    self.assertFalse(literal_visible(out), out)

    def test_and_hides_no_less_than_87be8dc(self):
        need_old(self)
        for text in SWALLOWED:
            with self.subTest(text=text):
                self.assertFalse(hide_more_violation(OLD["srv"].redact(text), srv.redact(text)))
                self.assertFalse(hide_more_violation(runtime(text, OLD["srv"], OLD["dg"]), runtime(text)))
                self.assertFalse(hide_more_violation(OLD["dg"].redact_leaks(text), dg.redact_leaks(text)))


def all_inputs():
    return ([t for t, _ in cases()] + [t for t, _ in PROBES] + list(UNPARSED.values()) + list(STILL_VISIBLE)
            + SWALLOWED + CUT_SAME + CUT_MORE + AUTHZ + [line.format(k=k, v=v) for k in ENV_KEYS + KV_KEYS for line in ("{k}='{v}'",)
                           for v in SUBST_VALUES]
            + ["password=S3cretValue-1 rest", "KAFKA_PASSWORD=\"S3cretValue-1\"", "token: S3cretValue-1, next",
               "Authorization: Bearer abcdefgh12345678", "  - name: X_PASSWORD\n    value: S3cretValue-1"])


def adds_a_span(text, stage):
    """Whether the unit spans hold text that 87be8dc's steps leave visible (stage 1: redact's input; 2: raw)."""
    if not srv._OPENER.search(text):
        return False
    if stage == 1:
        text = srv._PEM.sub("[REDACTED private key]", srv.drop_last_applied(text))
        _, marks, units, _ = srv._tracked(text, srv._STEPS)
        units += srv._authz_units(text)
    else:
        _, marks, units, _ = srv._tracked(text, dg._LEAK_STEPS)
        units += dg._unit_spans(text)
    old = srv._merge([(m[2], m[3]) for m in marks])
    return any(not srv._covered(a, b, old, [s for s, _ in old]) for a, b in srv._merge(old + units))


PK = "-----BEGIN RSA " "PRIVATE KEY-----\nMIIxFAKE\n-----END RSA PRIVATE KEY-----"
CUT_SAME = [  # stage 2 cuts the private_key marker; the units add nothing: 87be8dc's bytes
    "password=ab" + PK + "\n- name: X_PASSWORD\n  value: password=x$(a b)\n",
    "password=ab" + PK + "cd password=ef" + PK + " k=$(x y)",
    "x password=ab" + PK + " $(a b)",
]
CUT_MORE = [  # ... and a unit hides more
    "password=ab" + PK + "\n- name: X_PASSWORD\n  value: $(echo S3cretValue-1 | base64 -d)\n",
    "password=ab" + PK + " token=$(echo S3cretValue-1 x) tail",
    "authorization: basic ab" + PK + " password=$(echo S3cretValue-1 y) end",
]


class Cuts(unittest.TestCase):
    """A replacement that ends inside an earlier marker (stage 2: a private key glued to a value) leaves the rest of
    that marker in 87be8dc's output; the span tracking keeps that rest with the replacement."""

    def test_where_the_units_add_nothing_the_bytes_are_87be8dcs(self):
        need_old(self)
        for text in CUT_SAME:
            with self.subTest(text=text):
                self.assertTrue(srv._tracked(text, dg._LEAK_STEPS)[3])  # the case is a cut
                self.assertEqual(dg.redact_leaks(text), OLD["dg"].redact_leaks(text))

    def test_where_a_unit_hides_more_nothing_87be8dc_hid_shows(self):
        need_old(self)
        for text in CUT_MORE:
            with self.subTest(text=text):
                old, new = OLD["dg"].redact_leaks(text), dg.redact_leaks(text)
                self.assertTrue(literal_visible(old))
                self.assertFalse(literal_visible(new), new)
                self.assertFalse(hide_more_violation(old, new))
                self.assertIn("[REDACTED] private_key]", new)  # 87be8dc's rendering of the cut stays

    def test_a_replacement_inside_the_rest_of_a_cut_marker(self):
        steps = ((re.compile("SECRET"), 0, "[REDACTED a b]", None), (re.compile(r"k=(\S+)"), 1, "[REDACTED]", None),
                 (re.compile(r"b\]\S*"), 0, "[REDACTED]", None))
        text = "k=xSECRETyy more $(y z) tail"
        plain = srv._plain(text, steps)
        self.assertEqual(srv.redact_union(text, steps), plain)
        out = srv.redact_union(text, steps, extra=lambda t: [(t.index("$("), t.index(" tail"))])
        self.assertEqual(out, plain.replace("$(y z)", "[REDACTED]"))


class ByteIdentity(unittest.TestCase):
    def test_where_the_units_add_nothing_each_stage_gives_87be8dcs_bytes(self):
        need_old(self)
        same = {1: 0, 2: 0}
        for text in all_inputs():
            with self.subTest(text=text):
                if not adds_a_span(text, 1):
                    same[1] += 1
                    self.assertEqual(srv.redact(text), OLD["srv"].redact(text))
                if not adds_a_span(text, 2):
                    same[2] += 1
                    self.assertEqual(dg.redact_leaks(text), OLD["dg"].redact_leaks(text))
                    self.assertEqual(bool(dg.leak_kinds(text)), bool(OLD["dg"].leak_kinds(text)))
        self.assertGreater(same[1], 100)
        self.assertGreater(same[2], 10)

    def test_87be8dcs_patterns_are_kept_exactly(self):
        need_old(self)
        for name in ("_KV", "_ENV_LINE", "_ENV", "_ENV_JSON", "_BLOB", "_BEARER", "_AUTHZ", "_PEM"):
            self.assertEqual(getattr(srv, name).pattern, getattr(OLD["srv"], name).pattern, name)
        self.assertEqual([(k, p.pattern, g) for k, p, g in dg._LEAK_PATTERNS],
                         [(k, p.pattern, g) for k, p, g in OLD["dg"]._LEAK_PATTERNS])
        self.assertEqual([st[0] for st in srv._STEPS], [srv._ENV, srv._ENV_JSON, srv._ENV_LINE, srv._BLOB, srv._BEARER,
                                                         srv._AUTHZ, srv._KV])
        units = dict((st[0], st[3]) for st in srv._STEPS)
        self.assertIs(units[srv._AUTHZ], srv._VALUE_UNIT)  # round 3: the Owner's decision (item 96)
        self.assertIsNone(units[srv._BEARER])
        units2 = dict((kind, st[3]) for (kind, _, _), st in zip(dg._LEAK_PATTERNS, dg._LEAK_STEPS))
        self.assertIsNotNone(units2["authorization"])
        self.assertIsNone(units2["bearer"])


def _timed(fn, text, n=3):
    best = None
    for _ in range(n):
        t = time.perf_counter()
        fn(text)
        dt = time.perf_counter() - t
        best = dt if best is None else min(best, dt)
    return best


ADVERSARIAL = {
    "$( repeated": "KAFKA_PASSWORD=" + "$(" * 25000,
    "backticks": "password=" + "`" * 50000,
    "${ repeated": "password=" + "${" * 25000,
    "$(echo repeated": "password=" + "$(echo " * 7143,
    "( unbalanced": "password=$(" + "(" * 50000,
    ") unbalanced": "password=$(" + ")" * 50000,
    "$( then a long word": "KAFKA_PASSWORD=$(" + "a" * 50000,
    "$( then one paren": "password=$((" + "a" * 50000,
    "key and $( repeated": "password=$(" * 4546,
    "env key and $( repeated": "X_PASSWORD=$(x " * 3334,
    "nested, never closed": "password=" + "$(echo $(" * 5556,
    "`a repeated": "password=" + "`a" * 25000,
    "${a repeated": "password=" + "${a" * 16667,
    "raw $( without a key": "$(" * 25000,
    "raw backticks without a key": "`" * 50000,
    "authz then $( repeated": "authorization: basic " + "$(" * 25000,
    "authz header repeated": "Authorization: Basic $(x " * 2000,
    "authz quoted header repeated": "Authorization: Basic \"$(x " * 1924,
}


class Timing(unittest.TestCase):
    def test_adversarial_inputs_of_50000_characters_take_under_50_ms(self):
        for name, text in ADVERSARIAL.items():
            text = text[:50000]
            for fn in (srv.redact, dg.redact_leaks, dg.leak_kinds):
                with self.subTest(input=name, fn=fn.__name__):
                    self.assertLess(_timed(fn, text), 0.050)

    def test_a_long_env_name_is_no_slower_than_1_5_times_87be8dc(self):
        need_old(self)
        for text in ("A" * 18000 + "_PASSWORD=$(echo S3cretValue-1)",
                     "A" * 18000,
                     ("PASSWORD_" * 2000)[:18000],
                     ("PASSWORD_" * 2000)[:18000] + "=$(echo S3cretValue-1)"):
            for new, old in ((srv.redact, OLD["srv"].redact), (dg.redact_leaks, OLD["dg"].redact_leaks)):
                with self.subTest(n=len(text), fn=new.__name__):
                    t_new, t_old = _timed(new, text, 5), _timed(old, text, 5)
                    self.assertLessEqual(t_new, 1.5 * t_old)


if __name__ == "__main__":
    unittest.main()
