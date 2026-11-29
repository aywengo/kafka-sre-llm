"""B53 item 1: `serve --lookup-cards`. The service passes the lookup to the same step `ask` uses, so its request bodies equal
`ask`'s; the response carries the cards record and the unmeasured reason; off, nothing changes. Offline: synthetic catalogues,
a stub generator, no model, no server."""
import json
import sys
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "tests"))
from kafka_sre_rag import __main__ as cli, config, kb_lookup, pipeline, service  # noqa: E402
from test_kb_lookup import synthetic  # noqa: E402

Q = "What does min.insync.replicas do for a topic?"
CHUNKS = [{"id": "a", "source": "apache-kafka", "title": "Consumer configs", "path": "raw/a/b.md",
           "text": "Set max.poll.interval.ms.", "bm25_rank": 1, "ce_score": 0.9},
          {"id": "b", "source": "strimzi", "title": "", "path": "raw/s/lag.md", "text": "Use kafka-consumer-groups.sh.",
           "bm25_rank": 3, "ce_score": 0.4}]
TERMS = "min.insync.replicas, topic"


class Rec:
    """Records every request; first call: the search terms, second: the answer. Same shape as the reference generator."""
    identity = {"backend": "stub", "model": "stub", "adapter": None}
    backend = "stub"

    def __init__(self):
        self.calls, self.n = [], 0

    def chat(self, messages, max_tokens, on_token=None, **kw):
        self.n += 1
        self.calls.append((json.dumps(messages, sort_keys=True), max_tokens, bool(on_token), sorted(kw)))
        return (TERMS, 3, False) if self.n % 2 == 1 else ("An answer.", 5, False)


def kb():
    return kb_lookup.KbLookup(synthetic(), verify=False)


def ask_calls(**kw):
    g = Rec()
    with mock.patch("kafka_sre_rag.retrieval.select", return_value=CHUNKS):
        ans = pipeline.ask(Q, g, config.load(), **kw)
    return g.calls, ans


def serve_calls(**kw):
    g = Rec()
    with mock.patch("kafka_sre_rag.retrieval.select", return_value=CHUNKS):
        text, extra = service.Service(g, config.load(), **kw).answer(Q, "default", "k6")
    return g.calls, text, extra


class Parsing(unittest.TestCase):
    def test_serve_parses_the_option_and_the_help_no_longer_says_serve_has_none(self):
        a = cli.build_parser().parse_args(["serve", "--lookup-cards", "--kb-entries"])
        self.assertTrue(a.lookup_cards and a.kb_entries)
        self.assertFalse(cli.build_parser().parse_args(["serve"]).lookup_cards)
        sv = [x for x in cli.build_parser()._subparsers._group_actions[0].choices["serve"]._actions
              if "--lookup-cards" in x.option_strings][0]
        self.assertNotIn("or serve", sv.help)


class Requests(unittest.TestCase):
    def test_with_the_cards_serve_sends_what_ask_sends(self):
        a_calls, ans = ask_calls(lookup_cards=True, lookup_kb=kb())
        s_calls, text, extra = serve_calls(lookup_kb=kb())
        self.assertEqual(s_calls, a_calls)                      # both calls, byte for byte, same max_tokens, same keywords
        self.assertNotEqual(s_calls[1][0], ask_calls()[0][1][0])   # the cards change the answer prompt: not a vacuous test

    def test_with_the_cards_off_serve_is_unchanged(self):
        a_calls, _ = ask_calls()
        s_calls, text, extra = serve_calls()
        self.assertEqual(s_calls, a_calls)
        self.assertNotIn("lookup_cards", extra)
        self.assertNotIn(pipeline.LOOKUP_REASON, extra["unmeasured_reasons"])

    def test_the_response_carries_the_record_and_the_reason(self):
        _, _, extra = serve_calls(lookup_kb=kb())
        _, ans = ask_calls(lookup_cards=True, lookup_kb=kb())
        timing = ("seconds", "prompt_tokens", "ttft_s")   # the timings differ by run; the cards, their count and size do not
        self.assertEqual({k: v for k, v in extra["lookup_cards"].items() if k not in timing},
                         {k: v for k, v in ans.lookup.items() if k not in timing})
        self.assertGreaterEqual(extra["lookup_cards"]["cards_found"], 1)
        self.assertIn(pipeline.LOOKUP_REASON, extra["unmeasured_reasons"])
        self.assertIn(pipeline.LOOKUP_REASON, ans.unmeasured_reasons)

    def test_main_hands_the_loaded_lookup_to_the_service(self):
        k = kb()
        a = cli.build_parser().parse_args(["serve", "--lookup-cards", "--dry-run"])
        a.lookup_kb, a.kb_entries_obj = k, None
        with mock.patch("kafka_sre_rag.service.Service") as S, mock.patch("kafka_sre_rag.service.make_server") as ms:
            ms.return_value.server_address = ("127.0.0.1", 1)
            ms.return_value.serve_forever.side_effect = KeyboardInterrupt
            S.return_value.warm_up.return_value = 0.0
            with mock.patch("sys.stderr"):
                rc = cli.serve(a, config.load())
        self.assertEqual(rc, 0)
        self.assertIs(S.call_args.kwargs["lookup_kb"], k)

    def test_main_off_passes_no_lookup_argument(self):
        a = cli.build_parser().parse_args(["serve", "--dry-run"])
        a.lookup_kb, a.kb_entries_obj = None, None
        with mock.patch("kafka_sre_rag.service.Service") as S, mock.patch("kafka_sre_rag.service.make_server") as ms:
            ms.return_value.server_address = ("127.0.0.1", 1)
            ms.return_value.serve_forever.side_effect = KeyboardInterrupt
            S.return_value.warm_up.return_value = 0.0
            with mock.patch("sys.stderr"):
                cli.serve(a, config.load())
        self.assertNotIn("lookup_kb", S.call_args.kwargs)


if __name__ == "__main__":
    unittest.main()
