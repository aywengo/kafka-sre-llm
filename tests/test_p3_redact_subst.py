"""preview.3: a shell substitution inside a credential's value is one unit and is redacted whole, with anything glued
to it (the Owner's "hide more only", item 96). Before, only the value's first word was hidden: the runtime turned
`export KAFKA_PASSWORD=$(echo X | base64 -d)` into `export KAFKA_PASSWORD=[REDACTED] X | base64 -d)`.

Offline, CPU only; every value here is made up. The comparisons with 87be8dc (the code G6 passed) load that commit's
kafka_sre_rag from git into a temporary folder under another package name; without git or the commit they skip."""
import importlib
import importlib.util
import io
import random
import re
import subprocess
import sys
import tarfile
import tempfile
import time
import unittest
from difflib import SequenceMatcher
from pathlib import Path

try:
    import re._parser as sre_parse  # Python 3.11 and later
except ImportError:  # pragma: no cover
    import sre_parse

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


def _timed_pair(new, old, text, least=5, most=41, budget=0.5):
    """The best times of new and old on text, measured in turn (new, old, new, old, ...) so that a load on the machine
    falls on both: at least `least` rounds, then more while the rounds so far took under `budget` seconds, at most
    `most`. The bar a caller applies to the two minima is not changed by this."""
    t_new = t_old = None
    spent, rounds = 0.0, 0
    while rounds < least or (rounds < most and spent < budget):
        a = _timed(new, text, 1)
        b = _timed(old, text, 1)
        t_new = a if t_new is None else min(t_new, a)
        t_old = b if t_old is None else min(t_old, b)
        spent, rounds = spent + a + b, rounds + 1
    return t_new, t_old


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
                with self.subTest(n=len(text), fn=new.__name__):  # measured in turn: robust under load (round 4)
                    t_new, t_old = _timed_pair(new, old, text)
                    self.assertLessEqual(t_new, 1.5 * t_old)


# Round 4 (the Reviewer's CHANGES on 40be8aa, and QA's grid): the units are found at any distance. 40be8aa looked for
# the credential_env name only within 512 characters before the value line and for its value only after a prefix of
# at most 128, and grew a unit over glued keys only 64 characters past its end, 8 times at most.
LIT = "S3cretValue-1"
CUT_MARK = re.compile(r"\[REDACTED[^\]\n]*\]\]")
NAME_AT = re.compile(r"(?i)(?=name:)")


def rt(text, s=srv, d=dg):
    """The runtime path as redact() and then stage 2 (no tool-output cut, so long inputs stay whole)."""
    out = s.redact(text)
    return d.redact_leaks(out) if d.leak_kinds(out) else out


def stage2(text, d=dg):
    return d.redact_leaks(text) if d.leak_kinds(text) else text


def subseq_violation(old, new):
    """True when new's text without its markers is not a subsequence of old's text without its markers."""
    if old == new:
        return False
    it = iter(MARK.sub("", old))
    return not all(ch in it for ch in MARK.sub("", new))


def ref_env(text):
    """The reference for the credential_env units (for tests only, quadratic): every opener q at the end of its line's
    value-line prefix for which some start s gives env.match(text, s) with group 2 at q; the span is (q, match end).
    Only the starts where `name:` matches (env begins with it, case-insensitively) can match, so only those are tried."""
    env = dg._UNIT_PATTERNS[1][1]
    starts = [m.start() for m in NAME_AT.finditer(text)]
    out = []
    for o in srv._OPENER.finditer(text):
        q = o.start()
        ls = text.rfind("\n", 0, q) + 1
        if not dg._VALUE_LINE.fullmatch(text, ls, q):
            continue
        for s in starts:
            if s >= q:
                break
            m = env.match(text, s)
            if m and m.start(2) == q:
                out.append((q, m.end()))
                break
    return out


def new_env(text):
    return [(s, e) for kind, s, e in dg._unit_starts(text) if kind == "credential_env"]


def ref_grow(text, units, glued, value):
    """40be8aa's _grow_glued with no window and no round cap: the reference (for tests only)."""
    out = []
    for s, e in units:
        while True:
            grown = e
            for m in glued.finditer(text, s):
                if m.start() >= e:
                    break
                if m.end() >= e:
                    v = value.match(text, m.end())
                    grown = max(grown, v.end() if v else m.end())
            if grown == e:
                break
            e = grown
        out.append((s, e))
    return out


def stage1_units(text):
    text = srv._PEM.sub("[REDACTED private key]", srv.drop_last_applied(text))
    return srv._tracked(text, srv._STEPS)[2] + srv._authz_units(text)


def env_case(prefix="  value: ", gap="", name="- name: ", token="DB_PASSWORD", end="\n", value=None):
    return name + token + end + gap + prefix + (value or f"$(echo {LIT} | base64 -d)")


def outputs(text, s=srv, d=dg):
    """(stage 2's kinds, redact_leaks, the stage-2 path, redact, the runtime path), each worked out once."""
    kinds, rl, rd = d.leak_kinds(text), d.redact_leaks(text), s.redact(text)
    return kinds, rl, (rl if kinds else text), rd, (d.redact_leaks(rd) if d.leak_kinds(rd) else rd)


class _Round4(unittest.TestCase):
    def check_hidden(self, text, env_unit=None):
        """The literal is hidden by redact_leaks, on the stage-2 path and on the runtime path; credential_env is in
        leak_kinds where the reference finds the unit; each path hides no less than 87be8dc (the exact check; on the
        runtime path a violation is allowed only as round 3's runtime_exact_only_cut)."""
        ref = ref_env(text)
        self.assertEqual(new_env(text), ref)
        kinds, rl, s2, rd, rtn = outputs(text)
        if env_unit is not None:
            self.assertEqual(bool(ref), env_unit)
            self.assertEqual("credential_env" in kinds, env_unit)
        for out in (rl, s2, rtn):
            self.assertNotIn(LIT, out)
        if OLD:
            _, o_rl, o_s2, o_rd, o_rt = outputs(text, OLD["srv"], OLD["dg"])
            for old, new in ((o_rl, rl), (o_s2, s2), (o_rd, rd)):
                self.assertFalse(exact_violation(old, new))
            if exact_violation(o_rt, rtn):
                self.assertTrue(CUT_MARK.search(o_rt) and not subseq_violation(o_rt, rtn), "runtime exact check")

    def check_stage2(self, text):
        """check_hidden on the stage-2 path only (where the credential_env unit is new), for an input on which 87be8dc's
        own patterns are slow; the runtime path hides the value at both heads there (stage 1's _ENV)."""
        ref = ref_env(text)
        self.assertEqual(new_env(text), ref)
        self.assertTrue(ref)
        self.assertIn("credential_env", dg.leak_kinds(text))
        new = dg.redact_leaks(text)
        self.assertNotIn(LIT, new)
        if OLD:
            self.assertFalse(exact_violation(OLD["dg"].redact_leaks(text), new))

    def check_as_87be8dc(self, text):
        """No unit: exactly what the reference gives, and 87be8dc's output byte for byte on every path."""
        self.assertEqual(new_env(text), ref_env(text))
        self.assertEqual(new_env(text), [])
        if OLD:
            self.assertEqual(outputs(text), outputs(text, OLD["srv"], OLD["dg"]))


class EnvAtAnyDistance(_Round4):
    def test_value_line_prefixes_of_127_128_129_600_and_5000_characters(self):
        for n in (127, 128, 129, 600, 5000):
            for i, prefix in enumerate((" " * (n - 7) + "value: ", "\t" * (n - 7) + "value: ", "value:" + " " * (n - 6),
                                        (" \t" * n)[:n - 9] + "value:\t \t", "  VALUE:" + "\t" * (n - 8))):
                self.assertEqual(len(prefix), n)
                with self.subTest(n=n, prefix=i):
                    self.check_hidden(env_case(prefix=prefix), env_unit=True)

    def test_whitespace_before_the_value_line_of_511_512_513_and_5000_characters(self):
        def ws(unit, k):  # k characters of whitespace that end a line
            return (unit * k)[:k - 1] + "\n"

        for n in (511, 512, 513, 5000):
            gaps = {"blank lines": ws("\n", n - 1), "blanks on blank lines": ws("         \n", n - 1),
                    "a mix": ws("\t\n \n\n  \t\n" if n < 5000 else "\t \n   \t  \n", n - 1)}
            if n < 5000:  # the name field n characters before the value line's start (40be8aa: within 512)
                gaps["name field n characters back"] = "\n" * (n - len("name: DB_PASSWORD") - 1)
            for kind, gap in gaps.items():
                text = env_case(gap=gap)
                ls = text.index("  value:")
                with self.subTest(n=n, gap=kind):
                    if kind.startswith("name"):
                        self.assertEqual(ls - text.index("name:"), n)
                    else:
                        self.assertEqual(ls - text.index("DB_PASSWORD") - len("DB_PASSWORD"), n)
                    if n == 5000 and kind == "blank lines":
                        self.check_stage2(text)  # 87be8dc's own patterns take about 0.5 s a pass on 5,000 blank lines
                    else:
                        self.check_hidden(text, env_unit=True)

    def test_names_of_100_512_600_and_5000_characters_with_the_key_word_anywhere(self):
        for n in (100, 512, 600, 5000):
            for where, token in (("start", "PASS" + "A" * (n - 4)), ("middle", "A" * (n // 2) + "TOKEN" + "B" * (n - n // 2 - 5)),
                                 ("end", "A" * (n - 6) + "SECRET")):
                self.assertEqual(len(token), n)
                for name in ("- name: ", "name:", "  name:\t "):
                    with self.subTest(n=n, where=where, name=name):
                        self.check_hidden(env_case(name=name, token=token), env_unit=True)

    def test_name_inside_the_token_and_on_the_run_before(self):
        for name, token in (("- ", "name:FOO_PASS"), ("- ", "xname:FOO_PASS"), ("  ", "name:name:API_KEY"),
                            ("- name: ", "FOO_PASS"), ("x name:\t", "FOO_PASS"), ("- name: ", "name:FOO_PASS"),
                            ("- name:  ", "xPASS_name:FOO"), ("- ", "NAME:FOO_ACCESSKEY"), ("", "name:CREDENTIAL")):
            with self.subTest(token=name + token):
                self.check_hidden(env_case(name=name, token=token), env_unit=True)
                self.check_hidden(env_case(name=name, token=token, gap=(" " * 99 + "\n") * 6,
                                           prefix=" " * 200 + "value: "), env_unit=True)

    def test_negative_cases_give_what_the_reference_gives_and_87be8dcs_bytes(self):
        for kind, text in (("CR before the newline", env_case(end="\r\n")),
                           ("CR, far", env_case(end="\r\n", gap="\n" * 600)),
                           ("a non-blank between", env_case(token="DB_PASSWORD extra")),
                           ("a non-blank between, far", env_case(token="DB_PASSWORD x", prefix=" " * 300 + "value: ")),
                           ("no key word", env_case(token="DB_USER")),
                           ("no key word, long", env_case(token="A" * 5000)),
                           ("name: separated by a newline", env_case(name="- name:\n", token="DB_PASSWORD")),
                           ("name: and the token on different lines", env_case(name="- name: \n  ", token="DB_PASSWORD")),
                           ("a non-blank line between", env_case(gap="  x\n"))):
            with self.subTest(case=kind):
                self.check_as_87be8dc(text)
        self.assertEqual(len(ref_env(env_case(gap="\r\n" * 600))), 1)  # a CR on a blank line is only whitespace

    def test_unicode_whitespace_and_case_folding_as_the_reference_decides(self):
        for kind, text, found in (("em space on a blank line", env_case(gap="\u2003\n" + "\n" * 600), True),
                                  ("no-break space before the newline", env_case(end="\u00a0\n"), False),
                                  ("em space before value:", env_case(prefix="\u2003value: "), True),
                                  ("no-break space in the name gap", env_case(name="- name:\u00a0"), False),
                                  ("long s in PASS", env_case(token="DB_PA\u017fS" + "W" * 600), True),
                                  ("Kelvin sign in API_KEY", env_case(token="X_API_\u212aEY", gap="\n" * 600), True),
                                  ("upper-case NAME:", env_case(name="- NAME: ", prefix=" " * 300 + "Value: "), True)):
            with self.subTest(case=kind):
                self.assertEqual(bool(ref_env(text)), found)
                if found:
                    self.check_hidden(text, env_unit=True)
                else:
                    self.check_as_87be8dc(text)

    def test_the_conductors_cases(self):
        v = "ZZmadeupQQ91"
        for n in (100, 127, 128, 129, 600):
            text = "- name: DB_PASSWORD\n" + " " * (n - 7) + "value: $(echo " + v + " | base64 -d)"
            self.assertIn("credential_env", dg.leak_kinds(text))
            self.assertNotIn(v, dg.redact_leaks(text))
        for n in (500, 600):
            text = "- name: DB_PASSWORD" + "\n" * n + "  value: $(echo " + v + ")"
            self.assertIn("credential_env", dg.leak_kinds(text))
            self.assertNotIn(v, dg.redact_leaks(text))
        text = "- name: " + "A" * 600 + "_TOKEN\n  value: $(echo " + v + ")"
        self.assertIn("credential_env", dg.leak_kinds(text))
        self.assertNotIn(v, dg.redact_leaks(text))

    def test_the_credential_key_word_window_of_17_is_exact(self):
        self.assertEqual(sre_parse.parse(dg._CRED_KEY_TAIL.pattern).getwidth(), (5, 17))  # the longest key word: 17
        self.assertIn("max(ls, ke - 17)", Path(dg.__file__).read_text(encoding="utf-8"))
        for key in ("secret_access_key", "Secret-Access-Key", "SECRETACCESSKEY", "x.secret_access_key", "token"):
            for sep in ("=", "\"=", " : '", "=\t\""):
                text = f"{key}{sep}$(echo {LIT})"
                with self.subTest(text=text):
                    self.assertIn("credential", [k for k, _, _ in dg._unit_starts(text)])
                    self.check_hidden(text)


GLUED_WORDS = ("passphrase", "access_key", "access-key", "credential", "credentials", "apikey")


class GluedAtAnyDistance(_Round4):
    def test_blanks_before_after_and_around_the_separator(self):  # QA's grid
        for word in GLUED_WORDS:
            for n in (0, 62, 63, 64, 65, 300, 600):
                for where in ("before", "after", "both"):
                    pre, post = (" " * n if where != "after" else ""), (" " * n if where != "before" else "")
                    for q in ("", "'", "\""):
                        text = f"password=$(echo a b){word}{pre}={post}{q}{LIT}{q} tail"
                        with self.subTest(word=word, n=n, where=where, q=q):
                            self.check_hidden(text)

    def test_separator_blanks_of_60_64_70_and_600(self):
        for n in (60, 64, 70, 600):
            for word in ("passphrase", "credential", "apikey"):
                text = f"password=$(a b){word}=" + " " * n + LIT
                with self.subTest(n=n, word=word):
                    self.check_hidden(text)

    def test_chains_of_8_9_and_20_glued_keys(self):
        for n in (8, 9, 20):
            for gap in ("  ", "", " " * 70):
                text = "password=$(a b)" + "".join(f"credential={gap}$(c{i} d)" for i in range(n - 1)) \
                    + f"credential={gap}" + LIT
                with self.subTest(n=n, gap=len(gap)):
                    self.check_hidden(text)

    def test_the_conductors_cases(self):
        v = "ZZmadeupQQ91"
        texts = ["password=$(a b)passphrase=" + " " * n + v for n in (10, 60, 70, 200, 520, 600)]
        texts.append("password=$(a b)" + "".join(f"credential=  $(c{i} d)" for i in range(10)) + "credential=  " + v)
        for text in texts:
            with self.subTest(text=text[:40]):
                self.assertNotIn(v, rt(text))
                self.assertNotIn(v, stage2(text))

    def test_the_key_word_bound_and_the_separator_characters(self):
        tree = sre_parse.parse(srv._GLUED_KEY.pattern)
        self.assertEqual(sre_parse.SubPattern(tree.state, [tree[1]]).getwidth(), (5, srv._KEY_MAX))
        self.assertEqual(srv._KEY_MAX, 17)
        word_chars = {chr(av) for op, av in _literals(tree[1:2])}
        sep_chars = {chr(av) for op, av in _literals(tree[2:])}
        self.assertTrue(sep_chars <= srv._SEP_CHARS, sep_chars)
        for c in word_chars:  # under the pattern's flags (case folding too), no key word character is a separator one
            for sep in srv._SEP_CHARS:
                self.assertIsNone(re.match("(?i)" + re.escape(c), sep), (c, sep))


def _literals(items):
    """Every LITERAL (op, code) in parsed regex items, also inside branches, groups, repeats and sets."""
    out = []
    for op, av in items:
        name = str(op)
        if name == "LITERAL":
            out.append((op, av))
        elif name == "IN":
            out += [(o, a) for o, a in av if str(o) == "LITERAL"]
        elif name == "BRANCH":
            for alt in av[1]:
                out += _literals(alt)
        elif name in ("MAX_REPEAT", "MIN_REPEAT"):
            out += _literals(av[2])
        elif name == "SUBPATTERN":
            out += _literals(av[-1])
    return out


# Random small texts for the differential tests (fixed seeds), from the pieces above.
TOKENS = ["FOO_PASS", "A_TOKEN", "x_secret", "ACCESSKEY", "credential", "API_KEY", "PA\u017fS", "API_\u212aEY", "FOO",
          "NAME", "name:FOO_PASS", "name:FOO", "xname:A_TOKEN", "PASSname:X", "name:name:PASS", "pass", "SE\u017fRET",
          "MY_SECRET_1", "aaaaaaa_TOKEN"]
NAMES = ["- name: ", "name:", "  name:\t", "NAME: ", "xname: ", "name:  ", "- Name:", "name: name: ", "", "nam: ",
         "name:\u00a0", "name:\x0b"]
ENDS = ["\n", "\n", "\n", " \n", "\t \n", "\r\n", "\u00a0\n", " x\n", "\x0b\n", "\u2003\n"]
GAPS = ["", "", "\n", "  \n", "\t\n", "\u2003\n", "\r\n", "\x0b\n", "\n\n", " \u00a0 \n", "x\n"]
VALS = ["value: ", "  value:", "\tvalue:\t", "VALUE: ", "  value:  ", "\u2003value: ", "x value: ", "value: value: ",
        "  Value:", " \t value: \t "]
VS = ["$(echo L)", "${L}", "`echo L`", "$(a b)password=$(c d)", "S3cret", "[REDACTED]", "$(", "$(x) $(y)", "true",
      "$(echo a)\"b\"", "${A:-$(b)}", "`"]
KEYS = ["passphrase", "access_key", "access-key", "credential", "credentials", "apikey", "password", "token",
        "secret_access_key", "Secret-Access-Key", "api_key", "API\u212aEY", "pa\u017f\u017fword", "xtoken", "_token"]
PRE = ["password=$(a b)", "token=$(x y)", "KAFKA_PASSWORD=$(a b)", "$(echo a b)", "authorization: basic $(a b)",
       "password=pre$(a b)", "x=$(a b)", "password=$(a b)\"", "token: '$(a b)"]


def random_env_text(rng):
    parts = []
    for _ in range(rng.randint(1, 3)):
        if rng.random() < 0.2:
            parts.append(rng.choice(["x: $(y)\n", "password=$(a b)\n", "\n", "  - name: a\n", "value: $(z)\n"]))
        name, token = rng.choice(NAMES), rng.choice(TOKENS)
        if rng.random() < 0.1:
            token = "N" * rng.choice([100, 512, 600]) + "_PASS"
        if rng.random() < 0.1:
            name = " " * rng.choice([100, 128, 129, 600]) + name
        gap = "".join(rng.choice(GAPS) for _ in range(rng.choice([0, 0, 1, 2, 3])))
        if rng.random() < 0.08:  # across 40be8aa's 512 (mostly long blank lines: 87be8dc's patterns are slow on many)
            gap += (rng.choice(["\n", "  \n", " \t\n"]) * rng.choice([255, 256, 257, 300]) if rng.random() < 0.1
                    else (" " * rng.choice([99, 127, 128, 129]) + "\n") * rng.choice([4, 5]))
        val = rng.choice(VALS)
        if rng.random() < 0.1:
            val = rng.choice([" ", "\t"]) * rng.choice([120, 127, 128, 129]) + val
        if rng.random() < 0.05:
            val += " " * rng.choice([120, 130])
        parts.append(name + token + rng.choice(ENDS) + gap + val + rng.choice(VS)
                     + rng.choice(["", "\n", " tail\n", "\r\n"]))
    return "".join(parts)


def random_glued_text(rng):
    s = rng.choice(PRE)
    for _ in range(rng.choice([1, 1, 1, 2, 3, 8, 9])):
        before = " " * rng.choice([0, 0, 1, 3, 62, 63, 64, 65, 70]) if rng.random() < 0.5 else ""
        after = " " * rng.choice([0, 0, 1, 3, 60, 64, 65, 70]) if rng.random() < 0.5 else ""
        s += (rng.choice(KEYS) + rng.choice(["", "", "\"", "'"]) + before + rng.choice(["=", ":", "==", "=:"]) + after
              + rng.choice(["", "", "\"", "'"])
              + rng.choice(["$(c d)", "Lv", "'Lv'", "\"Lv\"", "<set to x>", "", "$(c d)Lv", "=Lv", " Lv", "Lv tail"]))
    return s + rng.choice(["", " tail", "\n", "'"])


class Differential(unittest.TestCase):
    def test_credential_env_units_equal_the_reference_on_6000_random_texts(self):
        rng, found = random.Random(20261217), 0
        for i in range(6000):
            text = random_env_text(rng)
            ref = ref_env(text)
            found += bool(ref)
            self.assertEqual(new_env(text), ref, text)
            if i % 6 == 0:  # and leak_kinds reports it (on a sixth of them: 87be8dc's patterns take most of the time)
                self.assertEqual("credential_env" in dg.leak_kinds(text),
                                 bool(ref) or bool(dg._LEAK_PATTERNS[2][1].search(text)), text)
        self.assertGreater(found, 1000)

    def test_grown_units_equal_the_reference_on_6000_random_texts(self):
        rng, grown = random.Random(4), 0
        for _ in range(6000):
            text = random_glued_text(rng)
            units = stage1_units(text)
            for _ in range(2):
                a, b = rng.randrange(len(text) + 1), rng.randrange(len(text) + 1)
                units.append((min(a, b), max(a, b)))
            new = srv._grow_glued(text, units, srv._GLUED_KEY, srv._VALUE_UNIT)
            self.assertEqual(new, ref_grow(text, units, srv._GLUED_KEY, srv._VALUE_UNIT), text)
            grown += new != units
        self.assertGreater(grown, 3000)

    def test_redact_equals_redact_with_the_reference_growth(self):
        rng, orig = random.Random(5), srv._grow_glued
        texts = [random_glued_text(rng) for _ in range(1500)]
        new = [srv.redact(t) for t in texts]
        try:
            srv._grow_glued = ref_grow
            ref = [srv.redact(t) for t in texts]
        finally:
            srv._grow_glued = orig
        self.assertEqual(new, ref)

    def test_unit_ends_equal_the_unit_patterns_on_3000_random_texts(self):  # round 4, part 2 (_tracked's walk)
        pieces = ["$(", "${", "`", ")", "}", "(", "{", "c d", "x", "password=", " ", "\t", "\"", "'", ",", ";", "]",
                  "<set to ", "\n", "$", "ab", "=$(c d)", "$(a (b) c)"]
        rng, long_runs = random.Random(7), 0
        for unit in (srv._VALUE_UNIT, dg._CRED_UNIT_VALUE):
            walk = srv._unit_walk(unit)
            self.assertIsNotNone(walk)
            for _ in range(3000):
                text = "".join(rng.choice(pieces) for _ in range(rng.randint(1, 40)))
                memo = {}
                for s in sorted({rng.randrange(len(text)) for _ in range(6)}):  # increasing, as _tracked asks
                    u = unit.match(text, s)
                    self.assertEqual(srv._unit_end(text, s, walk, memo), u.end() if u else None, (text, s))
                    long_runs += bool(u) and u.end() - s > 10
        self.assertGreater(long_runs, 1000)


def _old_timed(fn_name, text, mod):
    return _timed(getattr(OLD[mod], fn_name), text, 3) if OLD else None


# 87be8dc's own patterns are quadratic on many blank lines (stage 1's _BLOB and stage 2's secret_data try `^\s*` at
# every line start) and on a repeated `name:` (stage 2's credential_env tries each one): those two inputs are shrunk
# until 87be8dc takes well under a second (about 20 and 25 ms here; 2,000 and 1,000 take about 80 and 95 ms, 8,000 and
# 2,000 about 1.3 and 0.4 s); that cost is 87be8dc's and is not changed.
ADVERSARIAL_R4 = {
    "1,000 blank lines before a value line": "- name: DB_PASSWORD" + "\n" * 1000 + "  value: $(echo " + LIT + ")",
    "50,000 blanks on a blank line before a value line": "- name: DB_PASSWORD\n" + " " * 50000 + "\n  value: $(x)",
    "one name token of 50,000 characters": "- name: " + "A" * 50000 + "_TOKEN\n  value: $(echo " + LIT + ")",
    "one name token of 50,000 characters, no key word": "- name: " + "A" * 50000 + "\n  value: $(echo " + LIT + ")",
    "10,000 value lines, each with an opener": "  value: $(x)\n" * 10000,
    "1,724 name and value line pairs": "- name: X_PASS\n  value: $(x)\n" * 1724,
    "one line with 10,000 openers after value:": "- name: X_PASS\n  value: " + "$(" * 10000,
    "a token of 500 repeated name:": "- " + "name:" * 500 + "X_PASS\n  value: $(echo " + LIT + ")",
    "a glued chain of 2,000 keys": "password=$(a b)" + "credential=  $(c d)" * 2000 + "credential=  " + LIT,
    "a glued chain of 2,000 keys, no blanks": "password=$(a b)" + "credential=$(c d)" * 2000 + "credential=" + LIT,
    "a glued separator of 50,000 blanks": "password=$(a b)passphrase=" + " " * 50000 + LIT,
    "a glued key, then 50,000 blanks before the =": "password=$(echo a b)apikey" + " " * 50000 + "='" + LIT + "' tail",
    "a glued key, then 50,000 blanks and no =": "password=$(echo a b)apikey" + " " * 50000 + "x",
    # round 4, part 2: each key's unit runs to the end of the chain (40be8aa about 1.8 s, the first round-4 files 0.7 s)
    "a chain of 2,000 keys, each unit to its end": "password=$(c d)" * 2000 + LIT,
}


class TimingRound4(unittest.TestCase):
    def test_adversarial_inputs_take_under_50_ms_or_at_most_1_5_times_87be8dc(self):
        for name, text in ADVERSARIAL_R4.items():
            for fn, mod in ((srv.redact, "srv"), (dg.redact_leaks, "dg"), (dg.leak_kinds, "dg")):
                with self.subTest(input=name, fn=fn.__name__):
                    t_new = _timed(fn, text)
                    if t_new >= 0.050:
                        t_old = _old_timed(fn.__name__, text, mod)
                        self.assertIsNotNone(t_old, f"{t_new * 1000:.0f} ms and 87be8dc is not available")
                        self.assertLessEqual(t_new, 1.5 * t_old)


if __name__ == "__main__":
    unittest.main()
