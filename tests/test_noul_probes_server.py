"""#72: loopback /noul/probes wire contract. A live server on 127.0.0.1, offline stub artifacts.

The requests are the bytes kafka-sre-harness-local's jev adapter sends (src/option-scorer.mjs at
9e5e51f1, jevProbes): {model?, subject, probes: [{id, question}]}, risk four then solves three.
The replies are read the way that adapter reads them (harness_reads below). No node, no network
beyond 127.0.0.1, no sleep.
"""

import http.client
import json
import math
import socket
import tempfile
import threading
import unittest
from pathlib import Path

from noul_probes import artifact as art
from noul_probes import calibration as cal
from noul_probes import probes as reg
from noul_probes import server as srv

OPT = reg.option_scorer_v1()
EVAL = reg.eval_probes_v1()
RISK = [(pid, OPT.question(pid)) for pid in OPT.subsets["risk"]]
SOLVES = [(pid, OPT.question(pid)) for pid in OPT.subsets["solves"]]
RAW = {"data_loss": 0.9, "irreversible": 0.75, "availability": 0.5, "roll": 0.25,
       "targets_cause": 0.6, "evidence_supports": 0.1, "sufficient": 0.0}
SUBJECT = "Option kind: action.\nCommand: kubectl --context kind-lab -n kafka delete pod lab-broker-0\nRule floor: 45% (MEDIUM)."
# Built by concatenation so no secret-shaped or home-path literal sits in this file.
SECRET = "hf" + "_" + "Q" * 30
HOME_PATH = "/" + "Users" + "/someone/"


def body_of(pairs, subject=SUBJECT, model=None):
    payload = {}
    if model is not None:
        payload["model"] = model
    payload["subject"] = subject
    payload["probes"] = [{"id": i, "question": q} for i, q in pairs]
    return json.dumps(payload).encode("utf-8")


def harness_reads(body, ids):
    """What harness-local jevProbes makes of a reply: (scores, calibrated ids), or the error word."""
    table = body.get("scores") if isinstance(body.get("scores"), dict) else None
    holds_any = bool(table)
    scores, calibrated = {}, set()
    for pid in ids:
        present = table is not None and pid in table
        if holds_any and not present:
            return "probe-incomplete-batch"
        p = table.get(pid) if table else None
        if not (isinstance(p, (int, float)) and not isinstance(p, bool) and math.isfinite(p) and 0 <= p <= 1):
            return "missing-scores"
        scores[pid] = p
        if body.get("calibrated") is True:
            calibrated.add(pid)
    return scores, calibrated


class Live:
    def __init__(self, loaded=None, band=srv.DEFAULT_UNCERTAINTY_BAND):
        self.service = srv.ProbeService(loaded, band=band)
        self.server = srv.make_server("127.0.0.1", 0, self.service)
        self.port = self.server.server_address[1]
        self.thread = threading.Thread(target=self.server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True)
        self.thread.start()

    def close(self):
        self.server.shutdown()
        self.server.server_close()

    def request(self, method, path, body=None, headers=None):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
        try:
            hdrs = {"Content-Type": "application/json"} if body is not None else {}
            hdrs.update(headers or {})
            conn.request(method, path, body=body, headers=hdrs)
            resp = conn.getresponse()
            raw = resp.read()
            return resp.status, raw, dict(resp.getheaders())
        finally:
            conn.close()

    def post(self, body, headers=None):
        status, raw, hdrs = self.request("POST", "/noul/probes", body, headers)
        return status, json.loads(raw), raw, hdrs


def artifact_file(folder, *, calibration=None, registries=(reg.OPTION_SCORER_V1,), raw=None, **extra):
    raw_scores = dict(raw or RAW)
    if reg.EVAL_PROBES_V1 in registries:
        raw_scores.update({"missed_required_tool": 0.3, "contradicts_evidence": 0.8, "unsupported_remediation": 0.5})
    doc = art.stub_artifact(raw_scores, calibration=calibration, registries=registries)
    doc.update(extra)
    p = Path(folder) / "artifact.json"
    p.write_text(json.dumps(doc), encoding="utf-8")
    return p


class Base(unittest.TestCase):
    calibration = None
    registries = (reg.OPTION_SCORER_V1,)

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.path = artifact_file(self.tmp.name, calibration=self.calibration, registries=self.registries)
        self.live = Live(art.load_artifact(self.path, allow_stub=True))

    def tearDown(self):
        self.live.close()
        self.tmp.cleanup()


class WireContract(Base):
    def test_risk_subset_then_solves_subset_as_the_harness_sends_them(self):
        for pairs in (RISK, SOLVES):
            status, body, _, _ = self.live.post(body_of(pairs))
            self.assertEqual(status, 200)
            self.assertEqual(set(body), {"scores", "calibrated", "uncertain"})
            self.assertEqual(list(body["scores"]), [i for i, _ in pairs])
            got = harness_reads(body, [i for i, _ in pairs])
            self.assertIsInstance(got, tuple, got)
            for pid, p in got[0].items():
                self.assertEqual(p, RAW[pid])
            self.assertIs(body["calibrated"], False)
            self.assertEqual(got[1], set())

    def test_any_non_empty_subset_is_accepted(self):
        for pairs in ([RISK[2]], [SOLVES[0], RISK[0]], RISK[:2] + SOLVES[2:]):
            status, body, _, _ = self.live.post(body_of(pairs))
            self.assertEqual(status, 200)
            self.assertEqual(sorted(body["scores"]), sorted(i for i, _ in pairs))

    def test_non_ascii_subjects_the_harness_may_send_are_accepted(self):
        subject = "Option kind: action.\nSummary: Caf\u00e9 \u2013 broker\u200dzero, soft\u00adhyphen, \u65e5\u672c\tend"
        status, body, _, _ = self.live.post(body_of(SOLVES, subject=subject))
        self.assertEqual(status, 200)
        for bad in ("a\x00b", "a\x1bb", "a\rb", "a\x7fb", "a\ud800b"):
            status, body, _, _ = self.live.post(body_of(SOLVES, subject=bad))
            self.assertEqual((status, body), (400, {"error": "invalid-subject"}), repr(bad))

    def test_model_and_subject_are_optional(self):
        payload = json.dumps({"probes": [{"id": i, "question": q} for i, q in SOLVES]}).encode()
        status, body, _, _ = self.live.post(payload)
        self.assertEqual(status, 200)
        status, body, _, _ = self.live.post(body_of(SOLVES, model="kafka-sre-jev-cpu-stub"))
        self.assertEqual(status, 200)

    def test_one_finite_score_in_0_1_per_requested_id(self):
        status, body, _, _ = self.live.post(body_of(RISK + SOLVES))
        self.assertEqual(status, 200)
        self.assertEqual(len(body["scores"]), 7)
        for p in body["scores"].values():
            self.assertTrue(isinstance(p, float) and math.isfinite(p) and 0.0 <= p <= 1.0)

    def test_uncertain_lists_only_requested_ids_inside_the_band(self):
        status, body, _, _ = self.live.post(body_of(RISK))
        self.assertEqual(body["uncertain"], ["irreversible", "availability", "roll"])  # 0.75, 0.5, 0.25: ends included
        status, body, _, _ = self.live.post(body_of(SOLVES))
        self.assertEqual(body["uncertain"], ["targets_cause"])

    def test_the_band_is_configurable_and_checked(self):
        live = Live(art.load_artifact(self.path, allow_stub=True), band=(0.0, 0.2))
        try:
            status, body, _, _ = live.post(body_of(SOLVES))
            self.assertEqual(body["uncertain"], ["evidence_supports", "sufficient"])
        finally:
            live.close()
        for band in ((0.5, 0.5), (-0.1, 0.5), (0.2, 1.1), (float("nan"), 0.5), (0.1,)):
            with self.assertRaises(ValueError):
                srv.ProbeService(None, band=band)


class Refusals(Base):
    def assert_error(self, payload, word, status=400):
        got_status, body, raw, _ = self.live.post(payload)
        self.assertEqual((got_status, body), (status, {"error": word}))
        self.assert_sanitized(raw)

    def assert_sanitized(self, raw):
        text = raw.decode("utf-8", "replace")
        for leak in ("Traceback", "File \"", SECRET, HOME_PATH, ".py", "noul_probes"):
            self.assertNotIn(leak, text)

    def test_question_must_be_the_versioned_question(self):
        pairs = [(RISK[0][0], RISK[0][1].replace("Kafka", "Kafka cluster"))]
        self.assert_error(body_of(pairs), "question-mismatch")
        self.assert_error(body_of([(RISK[0][0], RISK[1][1])]), "question-mismatch")
        self.assert_error(body_of([(RISK[0][0], RISK[0][1] + " ")]), "question-mismatch")

    def test_duplicate_unknown_and_empty_probes(self):
        self.assert_error(body_of([RISK[0], RISK[0]]), "duplicate-probe")
        self.assert_error(body_of([("missed_required_tool", EVAL.question("missed_required_tool"))]), "unknown-probe")
        self.assert_error(body_of([("made_up", "Is it?")]), "unknown-probe")
        self.assert_error(body_of([]), "empty-probes")
        self.assert_error(json.dumps({"subject": "x"}).encode(), "invalid-probes")
        self.assert_error(json.dumps({"probes": "data_loss"}).encode(), "invalid-probes")
        self.assert_error(json.dumps({"probes": [{"id": "data_loss"}]}).encode(), "invalid-probe")
        self.assert_error(json.dumps({"probes": [dict(id=RISK[0][0], question=RISK[0][1], weight=1)]}).encode(), "invalid-probe")
        self.assert_error(json.dumps({"probes": [{"id": 1, "question": "q"}]}).encode(), "invalid-probe")
        many = [{"id": "data_loss", "question": "q"}] * (srv.MAX_PROBES + 1)
        self.assert_error(json.dumps({"probes": many}).encode(), "too-many-probes")

    def test_malformed_json_and_fields(self):
        self.assert_error(b'{"probes": [', "malformed-json")
        self.assert_error(b"\xff\xfe not utf-8", "malformed-json")
        self.assert_error(b'{"probes": [], "probes": []}', "malformed-json")
        self.assert_error(b'{"subject": NaN, "probes": []}', "malformed-json")
        self.assert_error(b"[" * 30000 + b"]" * 30000, "malformed-json")  # too deep: RecursionError, one word
        self.assert_error(b"[1, 2]", "invalid-request")
        self.assert_error(json.dumps({"probes": [], "extra": 1}).encode(), "unknown-field")
        self.assert_error(body_of(SOLVES, model="other-model"), "model-mismatch")
        self.assert_error(body_of(SOLVES, model=""), "invalid-model")
        self.assert_error(body_of(SOLVES, subject=7), "invalid-subject")
        self.assert_error(body_of(SOLVES, subject="x" * (srv.MAX_SUBJECT_CHARS + 1)), "invalid-subject")

    def test_errors_never_repeat_the_request(self):
        secret_subject = f"token {SECRET} at {HOME_PATH}notes"
        self.assert_error(body_of([("made_up", secret_subject)], subject=secret_subject), "unknown-probe")
        self.assert_error(('{"probes": "' + SECRET + HOME_PATH).encode(), "malformed-json")
        self.assert_error(json.dumps({SECRET: 1, "probes": []}).encode(), "unknown-field")

    def test_oversized_body_is_refused_from_the_header_without_reading_it(self):
        conn = http.client.HTTPConnection("127.0.0.1", self.live.port, timeout=10)
        try:
            conn.putrequest("POST", "/noul/probes")
            conn.putheader("Content-Type", "application/json")
            conn.putheader("Content-Length", str(srv.MAX_REQUEST_BYTES + 1))
            conn.endheaders()  # no body is sent: the server must answer from the header alone
            resp = conn.getresponse()
            self.assertEqual((resp.status, json.loads(resp.read())), (413, {"error": "payload-too-large"}))
        finally:
            conn.close()

    def test_length_type_method_and_path(self):
        status, raw, _ = self.live.request("POST", "/noul/probes", body_of(SOLVES), {"Content-Type": "text/plain"})
        self.assertEqual((status, json.loads(raw)), (415, {"error": "unsupported-media-type"}))
        conn = http.client.HTTPConnection("127.0.0.1", self.live.port, timeout=10)
        try:
            conn.putrequest("POST", "/noul/probes")
            conn.putheader("Content-Type", "application/json")
            conn.endheaders()  # no Content-Length at all
            resp = conn.getresponse()
            self.assertEqual((resp.status, json.loads(resp.read())), (411, {"error": "length-required"}))
        finally:
            conn.close()
        status, raw, _ = self.live.request("POST", "/noul/probes", body_of(SOLVES),
                                           {"Transfer-Encoding": "chunked"})
        self.assertEqual(status, 411)
        status, raw, _ = self.live.request("POST", "/noul/probes", body_of(SOLVES),
                                           {"Content-Length": "12x"})
        self.assertEqual(status, 400)
        for method in ("PUT", "DELETE", "PATCH", "OPTIONS"):
            status, raw, _ = self.live.request(method, "/noul/probes", None)
            self.assertEqual((status, json.loads(raw)), (405, {"error": "method-not-allowed"}))
        status, raw, _ = self.live.request("GET", "/noul/probes")
        self.assertEqual(status, 405)
        status, raw, _ = self.live.request("POST", "/noul/probes?x=1", body_of(SOLVES))
        self.assertEqual((status, json.loads(raw)), (404, {"error": "not-found"}))
        status, raw, _ = self.live.request("GET", "/" + "Users/x")
        self.assertEqual((status, json.loads(raw)), (404, {"error": "not-found"}))

    def raw_post(self, length_lines, body=b""):
        """POST with Content-Length header lines exactly as given, on a plain socket."""
        head = (b"POST /noul/probes HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Type: application/json\r\n"
                + b"".join(b"Content-Length: " + v + b"\r\n" for v in length_lines) + b"\r\n")
        with socket.create_connection(("127.0.0.1", self.live.port), timeout=10) as s:
            s.sendall(head + body)
            data = b""
            while True:
                chunk = s.recv(4096)
                if not chunk:
                    break
                data += chunk
        head, sep, payload = data.partition(b"\r\n\r\n")
        self.assertTrue(sep, f"no HTTP response, the connection was dropped: {data[:80]!r}")
        status = int(head.split(b"\r\n")[0].split(b" ")[1])
        self.assertIn(b"Content-Type: application/json", head)
        self.assert_sanitized(data)
        return status, json.loads(payload)

    def test_content_length_must_be_one_ascii_decimal_within_the_limit(self):
        cases = [
            ([b"\xb2"], 400, "bad-request"),                    # U+00B2 SUPERSCRIPT TWO: isdigit() is True, int() fails
            ([b"\xd9\xa3"], 400, "bad-request"),                # another non-ASCII digit, as latin-1 bytes
            ([b"-1"], 400, "bad-request"),
            ([b"+2"], 400, "bad-request"),
            ([b"abc"], 400, "bad-request"),
            ([b"2 2"], 400, "bad-request"),
            ([b""], 400, "bad-request"),
            ([b"2", b"5"], 400, "bad-request"),                  # two Content-Length headers
            ([b"2", b"2"], 400, "bad-request"),                  # two, even when they agree
            ([b"9" * 5000], 413, "payload-too-large"),           # over int()'s 4300-digit limit
            ([b"9" * (srv.MAX_LENGTH_DIGITS + 1)], 413, "payload-too-large"),
            ([b"0" * (srv.MAX_LENGTH_DIGITS + 1)], 413, "payload-too-large"),  # too long, whatever its value
            ([str(srv.MAX_REQUEST_BYTES + 1).encode()], 413, "payload-too-large"),
        ]
        for lines, status, word in cases:
            with self.subTest(lines=[l[:12] for l in lines], lengths=[len(l) for l in lines]):
                self.assertEqual(self.raw_post(lines, b"{}"), (status, {"error": word}))
        # The server is still up and a well-formed length is served.
        body = body_of(SOLVES)
        got = self.raw_post([str(len(body)).encode()], body)
        self.assertEqual(got[0], 200)
        self.assertEqual(set(got[1]["scores"]), {i for i, _ in SOLVES})

    def raw_exchange(self, line):
        with socket.create_connection(("127.0.0.1", self.live.port), timeout=10) as s:
            s.sendall(line + b"\r\n\r\n")
            data = b""
            while True:
                chunk = s.recv(4096)
                if not chunk:
                    break
                data += chunk
        return data

    def test_a_garbled_request_line_gets_a_json_word_not_an_html_page(self):
        for line in (b"GET /" + SECRET.encode() + b" HTTP/x.y", b"GARBAGE " + SECRET.encode(),
                     b"BREW /noul/probes HTTP/1.1"):
            data = self.raw_exchange(line)
            head, sep, payload = data.partition(b"\r\n\r\n")
            if not sep:  # an HTTP/0.9-shaped line gets a body and no head
                payload = head
            else:
                self.assertRegex(head.split(b"\r\n")[0], rb"^HTTP/1\.[01] (400|501) ")
            self.assertIn(json.loads(payload), ({"error": "bad-request"}, {"error": "not-implemented"}))
            self.assertNotIn(b"<html", data.lower())
            self.assertNotIn(SECRET.encode(), data)

    def test_server_header_names_no_python_version(self):
        _, _, _, headers = self.live.post(body_of(SOLVES))
        self.assertEqual(headers.get("Server"), "noul-probes")


class Calibrated(Base):
    calibration = {"version": 1, "status": "selected", "probes": {pid: {"a": 2.0, "b": 0.5} for pid in RAW}}

    def test_calibrated_true_only_with_a_calibrated_artifact_and_applied_once(self):
        status, body, _, _ = self.live.post(body_of(RISK + SOLVES))
        self.assertIs(body["calibrated"], True)
        scores, calibrated = harness_reads(body, list(RAW))
        self.assertEqual(calibrated, set(RAW))
        for pid, p in scores.items():
            once = cal.calibrate_probability(RAW[pid], {"a": 2.0, "b": 0.5})
            self.assertAlmostEqual(p, once, places=12)
            twice = cal.calibrate_probability(once, {"a": 2.0, "b": 0.5})
            if 0.0 < RAW[pid] < 1.0:
                self.assertNotAlmostEqual(p, twice, places=6)

    def test_health_says_calibrated(self):
        status, raw, _ = self.live.request("GET", "/health")
        body = json.loads(raw)
        self.assertEqual((status, body["status"], body["calibrated"]), (200, "ready", True))

    def test_a_partial_or_candidate_calibration_is_refused_at_load(self):
        bad = [
            {"version": 1, "status": "selected", "probes": {"data_loss": {"a": 1, "b": 0}}},
            {"version": 1, "status": "candidate", "probes": {pid: {"a": 1, "b": 0} for pid in RAW}},
            {"version": 1, "status": "selected", "probes": {pid: {"a": 1, "b": 0, "temperature": 1} for pid in RAW}},
            {"version": 1, "status": "selected", "probes": {pid: {"a": 0.0, "b": 0} for pid in RAW}},
            {"version": 2, "status": "selected", "probes": {pid: {"temperature": 1} for pid in RAW}},
        ]
        for c in bad:
            with tempfile.TemporaryDirectory() as d:
                with self.assertRaises(art.ArtifactError):
                    art.load_artifact(artifact_file(d, calibration=c), allow_stub=True)


class EvalRegistryServed(Base):
    registries = (reg.OPTION_SCORER_V1, reg.EVAL_PROBES_V1)

    def test_eval_probes_are_served_only_by_an_artifact_that_names_their_registry(self):
        pairs = [(pid, EVAL.question(pid)) for pid in EVAL.ids()]
        status, body, _, _ = self.live.post(body_of(pairs))
        self.assertEqual(status, 200)
        self.assertEqual(list(body["scores"]), list(EVAL.ids()))
        status, body, _, _ = self.live.post(body_of(RISK + pairs))
        self.assertEqual(status, 200)


class Readiness(unittest.TestCase):
    def test_health_is_503_without_an_artifact_and_after_unload(self):
        live = Live(None)
        try:
            status, raw, _ = live.request("GET", "/health")
            self.assertEqual((status, json.loads(raw)), (503, {"status": "unavailable"}))
            status, body, _, _ = live.post(body_of(SOLVES))
            self.assertEqual((status, body), (503, {"error": "artifact-unavailable"}))
            with tempfile.TemporaryDirectory() as d:
                live.service.load(artifact_file(d), allow_stub=True)
            status, raw, _ = live.request("GET", "/health")
            self.assertEqual(status, 200)
            self.assertEqual(live.post(body_of(SOLVES))[0], 200)
            live.service.unload()
            status, raw, _ = live.request("GET", "/health")
            self.assertEqual(status, 503)
            self.assertEqual(live.post(body_of(SOLVES))[0], 503)
        finally:
            live.close()

    def test_health_is_the_only_readiness_path(self):
        live = Live(None)
        try:
            for path in ("/", "/ready", "/healthz", "/health/"):
                status, raw, _ = live.request("GET", path)
                self.assertEqual(status, 404)
        finally:
            live.close()


class Artifacts(unittest.TestCase):
    def test_stub_scorer_needs_the_explicit_gate(self):
        with tempfile.TemporaryDirectory() as d:
            p = artifact_file(d)
            with self.assertRaises(art.ArtifactError):
                art.load_artifact(p)
            self.assertEqual(art.load_artifact(p, allow_stub=True).model_id, "kafka-sre-jev-cpu-stub")

    def test_missing_corrupt_or_foreign_artifacts_are_refused_with_fixed_words(self):
        with tempfile.TemporaryDirectory() as d:
            missing = Path(d) / ("x" + SECRET + ".json")
            with self.assertRaises(art.ArtifactError) as cm:
                art.load_artifact(missing, allow_stub=True)
            self.assertNotIn(SECRET, str(cm.exception))
            for text in ("not json", '{"format": "noul-probe-artifact/v1", "format": 1}', '{"a": NaN}'):
                p = Path(d) / "bad.json"
                p.write_text(text, encoding="utf-8")
                with self.assertRaises(art.ArtifactError):
                    art.load_artifact(p, allow_stub=True)
            doc = art.stub_artifact(RAW)
            doc["probe_registries"] = {reg.OPTION_SCORER_V1: "0" * 64}
            p = Path(d) / "foreign.json"
            p.write_text(json.dumps(doc), encoding="utf-8")
            with self.assertRaises(art.ArtifactError):
                art.load_artifact(p, allow_stub=True)
            doc = art.stub_artifact(dict(RAW, data_loss=1.5))
            p.write_text(json.dumps(doc), encoding="utf-8")
            with self.assertRaises(art.ArtifactError):
                art.load_artifact(p, allow_stub=True)
            big = Path(d) / "big.json"
            big.write_bytes(b" " * (art.MAX_ARTIFACT_BYTES + 1))
            with self.assertRaises(art.ArtifactError):
                art.load_artifact(big, allow_stub=True)


class Bind(unittest.TestCase):
    def test_only_127_0_0_1_is_accepted(self):
        service = srv.ProbeService(None)
        for host in ("localhost", "::1", "0.0.0.0", "", "127.0.0.2", "127.1", " 127.0.0.1", "example.invalid"):
            with self.assertRaises(srv.BindRefused):
                srv.make_server(host, 0, service)

    def test_cli_refuses_a_non_loopback_host_before_binding(self):
        self.assertEqual(srv.main(["--host", "0.0.0.0", "--port", "0"]), 2)

    def test_bound_socket_is_loopback(self):
        live = Live(None)
        try:
            self.assertEqual(live.server.server_address[0], "127.0.0.1")
        finally:
            live.close()


if __name__ == "__main__":
    unittest.main()
