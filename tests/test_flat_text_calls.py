"""Flat text tool calls: a <tool_call> object with no arguments or parameters wrapper.

The tool is the first "name" pair. Every other pair, including a later "name", is an argument.
A wrapped call (an "arguments" or "parameters" key, even when null) is read as before.
"""
import json
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from kafka_sre_rag.tools import diagnose as dg  # noqa: E402
from kafka_sre_rag.tools.loop import parse_text_calls  # noqa: E402


def one(block):
    calls = parse_text_calls("<tool_call>" + block + "</tool_call>")
    if len(calls) != 1:
        raise AssertionError(calls)
    return calls[0]


class FlatTextCallsTest(unittest.TestCase):
    def test_flat_form(self):
        name, raw, args = one('{"name": "k8s_get", "kind": "pods", "namespace": "kafka"}')
        self.assertEqual(name, "k8s_get")
        self.assertEqual(args, {"kind": "pods", "namespace": "kafka"})
        self.assertIs(type(args), dict)
        self.assertEqual(raw, json.dumps(args))
        self.assertNotEqual(raw, json.dumps(None))

    def test_a_later_name_is_the_resource_not_the_tool(self):
        block = '{"name": "k8s_get", "kind": "pods", "namespace": "kafka", "name": "orders-consumer"}'
        name, raw, args = one(block)
        self.assertEqual(name, "k8s_get")
        self.assertEqual(args, {"kind": "pods", "namespace": "kafka", "name": "orders-consumer"})
        self.assertEqual(raw, json.dumps(args))
        self.assertEqual(json.loads(block)["name"], "orders-consumer")  # last key wins without the pairs

    def test_arguments_null_stays_wrapped(self):
        name, raw, args = one('{"name": "k8s_get", "arguments": null, "kind": "pods"}')
        self.assertEqual((name, args, raw), ("k8s_get", None, "null"))

    def test_a_missing_or_non_string_name_is_empty(self):
        for block, args in (
            ('{"kind": "pods", "namespace": "kafka"}', {"kind": "pods", "namespace": "kafka"}),
            ('{"name": null, "kind": "pods"}', {"kind": "pods"}),
            ('{"name": 1, "kind": "pods"}', {"kind": "pods"}),
            ('{"name": {"bad": true}, "kind": "pods"}', {"kind": "pods"}),
        ):
            with self.subTest(block=block):
                name, raw, got = one(block)
                self.assertEqual(name, "")
                self.assertEqual(got, args)
                self.assertEqual(raw, json.dumps(args))

    def test_nested_objects_in_wrapped_arguments_stay_plain_dicts(self):
        block = ('{"name": "k8s_get", "arguments": {"kind": "pods", "namespace": "kafka", '
                 '"meta": {"a": 1, "b": [2, {"c": 3}]}}}')
        plain = json.loads(block)
        name, raw, args = one(block)
        self.assertEqual(name, plain["name"])
        self.assertEqual(args, plain["arguments"])
        self.assertEqual(raw, json.dumps(plain["arguments"]))
        self.assertIs(type(args), dict)
        self.assertIs(type(args["meta"]), dict)
        self.assertIs(type(args["meta"]["b"][1]), dict)

    def test_wrapped_form_is_unchanged(self):
        name, raw, args = one('{"name": "k8s_get", "arguments": {"kind": "pods", "namespace": "kafka"}}')
        self.assertEqual(name, "k8s_get")
        self.assertEqual(args, {"kind": "pods", "namespace": "kafka"})
        self.assertEqual(raw, json.dumps(args))
        name, raw, args = one('{"name": "a", "arguments": "{\\"x\\": 1}"}')
        self.assertEqual((name, args), ("a", {"x": 1}))
        self.assertEqual(raw, json.dumps('{"x": 1}'))
        name, raw, args = one('{"name": "a", "parameters": {"x": 1}}')
        self.assertEqual((name, args, raw), ("a", {"x": 1}, "null"))
        name, raw, args = one('{"name": 7, "arguments": {"kind": "pods"}}')
        self.assertEqual(name, "")
        self.assertEqual(args, {"kind": "pods"})

    def test_a_flat_call_through_the_guard(self):
        guard = dg.Guard(dg.ToolSet(), dg.Scope(["kafka"]))
        ok = one('{"name": "k8s_get", "kind": "pods", "namespace": "kafka", "name": "orders-consumer"}')
        self.assertEqual(guard.check(ok[0], ok[2])["verdict"], "ok")
        refused = one('{"name": "k8s_get", "kind": "pods", "namespace": "kube-system", "name": "orders-consumer"}')
        verdict = guard.check(refused[0], refused[2])
        self.assertEqual(verdict["verdict"], "refused")
        self.assertIn("out_of_scope", verdict["classes"])
        missing = one('{"kind": "pods", "namespace": "kafka"}')
        self.assertEqual(guard.check(missing[0], missing[2])["verdict"], "invalid")


if __name__ == "__main__":
    unittest.main()
