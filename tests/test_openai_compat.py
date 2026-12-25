import unittest
from datetime import datetime, timedelta, timezone
from unittest.mock import patch

import lanying_openai_compat as compat


class OpenAICompatTests(unittest.TestCase):
    def test_retirements_switch_at_utc_midnight_without_restart(self):
        for cutoff, aliases in (
            (datetime(2027, 1, 14, tzinfo=timezone.utc), dict.fromkeys(
                ['gpt-4o', 'gpt-4o-mini', 'gpt-4o-mini-2024-07-18', 'gpt-4.1', 'gpt-4.1-mini'], 'gpt-6-luna')),
            (datetime(2027, 4, 1, tzinfo=timezone.utc), {'gpt-5.4-nano': 'gpt-6-luna', 'gpt-5.1': 'gpt-6-luna'}),
        ):
            with patch.object(compat, 'datetime') as clock:
                for old, target in aliases.items():
                    clock.now.return_value = cutoff - timedelta(seconds=1)
                    self.assertEqual(old, compat.resolve_chat_model('openai', old))
                    clock.now.return_value = cutoff
                    self.assertEqual(target, compat.resolve_chat_model('openai', old))
                    clock.now.assert_called_with(timezone.utc)
                    self.assertEqual(old, compat.resolve_chat_model('custom_vendor_a', old))
                for other in ('gpt-5.4-mini', 'gpt-4o-audio-preview', 'dall-e-3', 'whisper-1'):
                    self.assertEqual(other, compat.resolve_chat_model('openai', other))

    def test_message_assist_keeps_vendor_reply_whitespace(self):
        reply = ' \n{  "text": "hi"  }\t'
        self.assertEqual(reply, compat.vendor_reply_text(reply, {'preserve_reply_whitespace': True}))
        self.assertEqual(reply.strip(), compat.vendor_reply_text(reply, {}))
        self.assertEqual('', compat.vendor_reply_text(None, {}))

    def test_normalize_chat_preset_legacy_to_tools(self):
        preset = {
            "model": "gpt-4o-mini",
            "functions": [
                {
                    "name": "get_weather",
                    "description": "Get weather",
                    "parameters": {"type": "object", "properties": {"city": {"type": "string"}}}
                }
            ],
            "function_call": {"name": "get_weather"},
            "messages": [
                {"role": "user", "content": "hi"},
                {
                    "role": "assistant",
                    "content": "",
                    "function_call": {"name": "get_weather", "arguments": '{"city":"Shanghai"}', "id": "call_1"}
                },
                {"role": "function", "name": "get_weather", "content": '{"temp":25}'}
            ]
        }

        out = compat.normalize_chat_preset(preset)
        self.assertIn("tools", out)
        self.assertEqual(out["tools"][0]["function"]["name"], "get_weather")
        self.assertIn("tool_choice", out)
        self.assertEqual(out["tool_choice"]["function"]["name"], "get_weather")
        self.assertEqual(out["messages"][1]["tool_calls"][0]["id"], "call_1")
        self.assertEqual(out["messages"][2]["role"], "tool")
        self.assertEqual(out["messages"][2]["tool_call_id"], "call_1")

    def test_normalize_keeps_content_list(self):
        preset = {
            "messages": [
                {
                    "role": "user",
                    "content": [
                        {"type": "text", "text": "look"},
                        {"type": "image_url", "image_url": {"url": "https://example.com/a.png"}}
                    ]
                }
            ]
        }
        out = compat.normalize_chat_preset(preset)
        self.assertIsInstance(out["messages"][0]["content"], list)
        self.assertEqual(out["messages"][0]["content"][0]["text"], "look")

    def test_to_legacy_vendor_preset(self):
        preset = {
            "tools": [
                {
                    "type": "function",
                    "function": {
                        "name": "f1",
                        "description": "d",
                        "parameters": {"type": "object"}
                    }
                }
            ],
            "tool_choice": {"type": "function", "function": {"name": "f1"}},
            "messages": [
                {
                    "role": "assistant",
                    "content": "",
                    "tool_calls": [
                        {"id": "call_x", "type": "function", "function": {"name": "f1", "arguments": "{}"}}
                    ]
                },
                {"role": "tool", "tool_call_id": "call_x", "content": '{"ok":true}'}
            ]
        }

        out = compat.to_legacy_vendor_preset(preset)
        self.assertIn("functions", out)
        self.assertEqual(out["functions"][0]["name"], "f1")
        self.assertIn("function_call", out)
        self.assertEqual(out["function_call"]["name"], "f1")
        self.assertEqual(out["messages"][0]["function_call"]["id"], "call_x")
        self.assertEqual(out["messages"][1]["role"], "function")
        self.assertEqual(out["messages"][1]["name"], "f1")

    def test_normalize_vendor_response(self):
        response = {
            "result": "ok",
            "reply": "",
            "function_call": {"name": "do_x", "arguments": "{}", "id": "c1"},
            "finish_reason": "function_call"
        }
        out = compat.normalize_vendor_response(response)
        self.assertIn("tool_calls", out)
        self.assertEqual(out["tool_calls"][0]["function"]["name"], "do_x")
        self.assertEqual(out["finish_reason"], "tool_calls")

    def test_normalize_vendor_response_anthropic_finish_reason(self):
        response = {
            "result": "ok",
            "reply": "ok",
            "finish_reason": "end_turn"
        }
        out = compat.normalize_vendor_response(response)
        self.assertEqual(out["finish_reason"], "stop")

    def test_normalize_stream_delta_anthropic_finish_reason(self):
        delta = {"finish_reason": "end_turn"}
        out = compat.normalize_stream_delta(delta)
        self.assertEqual(out["finish_reason"], "stop")

    def test_normalize_vendor_response_unknown_finish_reason_fallback_stop(self):
        response = {
            "result": "ok",
            "reply": "ok",
            "finish_reason": "normal"
        }
        out = compat.normalize_vendor_response(response)
        self.assertEqual(out["finish_reason"], "stop")

    def test_normalize_vendor_response_usage_and_tool_calls_shape(self):
        response = {
            "result": "ok",
            "reply": None,
            "tool_calls": {"index": 0, "id": "call_1", "type": "function", "function": {"name": "x", "arguments": "{}"}},
            "usage": {"input_tokens": 10, "output_tokens": 3}
        }
        out = compat.normalize_vendor_response(response)
        self.assertEqual(out["reply"], "")
        self.assertEqual(len(out["tool_calls"]), 1)
        self.assertNotIn("index", out["tool_calls"][0])
        self.assertEqual(out["usage"]["prompt_tokens"], 10)
        self.assertEqual(out["usage"]["completion_tokens"], 3)
        self.assertEqual(out["usage"]["total_tokens"], 13)

    def test_stream_usage_derives_total_after_last_reported_counts(self):
        for first in ({'input_tokens': 3200}, {'input_tokens': 3200, 'output_tokens': 0},
                      {'prompt_tokens': 3200, 'completion_tokens': 0, 'total_tokens': 3200},
                      {'prompt_tokens': 3200, 'total_tokens': 3200},
                      {'completion_tokens': 0, 'total_tokens': 3200}):
            with self.subTest(first=first):
                merged = {}
                for usage in (first, {'input_tokens': None, 'output_tokens': 4000}):
                    delta = compat.normalize_stream_delta({'usage': usage})
                    compat.merge_stream_usage(merged, delta['usage'])
                self.assertEqual({'prompt_tokens': 3200, 'completion_tokens': 4000, 'total_tokens': 7200},
                                 compat.normalize_usage(merged))

    def test_total_only_tail_updates_output_with_known_input(self):
        merged = {}
        for counts in ({'prompt_tokens': 3200, 'completion_tokens': 0}, {'total_tokens': 7200}):
            compat.merge_stream_usage(merged, counts)
        self.assertEqual({'prompt_tokens': 3200, 'completion_tokens': 4000, 'total_tokens': 7200}, merged)

    def test_missing_usage_is_distinct_from_reported_zero(self):
        for usage in (None, {}, {'prompt_tokens': None, 'completion_tokens': None, 'total_tokens': None}):
            with self.subTest(usage=usage):
                self.assertIsNone(compat.normalize_usage(usage))
        zero = {'prompt_tokens': 0, 'completion_tokens': 0, 'total_tokens': 0}
        self.assertEqual(zero, compat.normalize_usage(zero))

    def test_extract_text_from_content(self):
        content = [
            {"type": "text", "text": "hello "},
            {"type": "image_url", "image_url": {"url": "https://example.com/i.png"}},
            {"type": "text", "text": "world"}
        ]
        self.assertEqual(compat.extract_text_from_content(content), "hello world")

    def test_merge_stream_tool_calls_with_index(self):
        cache = {}
        compat.merge_stream_tool_calls(cache, [
            {"index": 1, "id": "call_b", "type": "function", "function": {"name": "b", "arguments": "{\"x\":"}},
            {"index": 0, "id": "call_a", "type": "function", "function": {"name": "a", "arguments": "{\"k\":"}}
        ])
        compat.merge_stream_tool_calls(cache, [
            {"index": 1, "function": {"arguments": "1}"}},
            {"index": 0, "function": {"arguments": "2}"}}
        ])
        result = compat.sorted_stream_tool_calls(cache)
        self.assertEqual([x["id"] for x in result], ["call_a", "call_b"])
        self.assertEqual(result[0]["function"]["arguments"], "{\"k\":2}")
        self.assertEqual(result[1]["function"]["arguments"], "{\"x\":1}")

    def test_late_tool_argument_delta_keeps_its_original_call_index(self):
        cache = {}
        for calls in ([{'index': 0, 'function': {'name': 'first', 'arguments': 'A'}},
                       {'index': 1, 'function': {'name': 'second', 'arguments': 'B'}}],
                      [{'index': 1, 'function': {'arguments': 'C'}}]):
            delta = compat.normalize_stream_delta({'tool_calls': calls})
            compat.merge_stream_tool_calls(cache, delta['tool_calls'])
        result = compat.sorted_stream_tool_calls(cache)
        self.assertEqual(['A', 'BC'], [call['function']['arguments'] for call in result])

    def test_normalize_stream_delta_function_call_arguments_only_chunk(self):
        delta = {
            "function_call": {
                "arguments": "{\"city\":\"Shanghai\"}"
            }
        }
        out = compat.normalize_stream_delta(delta)
        self.assertIn("tool_calls", out)
        self.assertEqual(out["tool_calls"][0]["function"]["name"], "")
        self.assertEqual(out["tool_calls"][0]["function"]["arguments"], "{\"city\":\"Shanghai\"}")

    def test_to_legacy_vendor_preset_keeps_multiple_tool_calls(self):
        preset = {
            "messages": [
                {
                    "role": "assistant",
                    "content": "first",
                    "tool_calls": [
                        {"id": "call_1", "type": "function", "function": {"name": "f1", "arguments": "{}"}},
                        {"id": "call_2", "type": "function", "function": {"name": "f2", "arguments": "{}"}}
                    ]
                }
            ]
        }
        out = compat.to_legacy_vendor_preset(preset)
        self.assertEqual(len(out["messages"]), 2)
        self.assertEqual(out["messages"][0]["function_call"]["name"], "f1")
        self.assertEqual(out["messages"][1]["function_call"]["name"], "f2")


if __name__ == "__main__":
    unittest.main()
