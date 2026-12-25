import json
import unittest
from unittest import mock

try:
    import lanying_vendor
except ModuleNotFoundError:
    lanying_vendor = None


class _LegacyModule:
    SUPPORT_NATIVE_TOOLS = False

    @staticmethod
    def prepare_chat(auth_info, preset):
        return {"seen_preset": preset}

    @staticmethod
    def chat(prepare_info, preset, model_config):
        return {
            "result": "ok",
            "reply": "",
            "function_call": {"name": "f1", "arguments": "{}", "id": "call_1"},
            "finish_reason": "function_call",
            "usage": {"completion_tokens": 1, "prompt_tokens": 1, "total_tokens": 2},
        }


class _NativeModule:
    SUPPORT_NATIVE_TOOLS = True

    @staticmethod
    def prepare_chat(auth_info, preset):
        return {"seen_preset": preset}

    @staticmethod
    def chat(prepare_info, preset, model_config):
        return {
            "result": "ok",
            "reply": "",
            "tool_calls": [
                {
                    "id": "call_2",
                    "type": "function",
                    "function": {"name": "f2", "arguments": "{}"},
                }
            ],
            "finish_reason": "tool_calls",
            "usage": {"completion_tokens": 1, "prompt_tokens": 1, "total_tokens": 2},
        }


class _ListModelsModule:
    @staticmethod
    def list_remote_models(auth_info):
        return {
            "result": "ok",
            "status_code": 200,
            "response": {
                "data": [{"id": "model-a"}, {"id": "model-b"}],
                "seen_api_key": auth_info.get("api_key", ""),
            },
        }


@unittest.skipIf(lanying_vendor is None, "optional vendor dependencies are not installed in this environment")
class VendorBridgeTests(unittest.TestCase):
    def setUp(self):
        self.old_map = dict(lanying_vendor.vendor_to_module)
        self.old_get_chat_model_config = lanying_vendor.get_chat_model_config
        self.old_get_vendor = lanying_vendor.get_vendor

    def tearDown(self):
        lanying_vendor.vendor_to_module = self.old_map
        lanying_vendor.get_chat_model_config = self.old_get_chat_model_config
        lanying_vendor.get_vendor = self.old_get_vendor

    def _mock_model_config(self, app_id, vendor, model):
        return {"model": model, "vendor": vendor}

    def test_prepare_chat_legacy_module_receives_legacy_shape(self):
        lanying_vendor.vendor_to_module["legacy_test"] = _LegacyModule
        lanying_vendor.get_chat_model_config = self._mock_model_config

        preset = {
            "model": "m1",
            "tools": [
                {
                    "type": "function",
                    "function": {"name": "foo", "parameters": {"type": "object"}},
                }
            ],
            "tool_choice": {"type": "function", "function": {"name": "foo"}},
            "messages": [
                {
                    "role": "assistant",
                    "content": "",
                    "tool_calls": [
                        {
                            "id": "call_x",
                            "type": "function",
                            "function": {"name": "foo", "arguments": "{}"},
                        }
                    ],
                },
                {"role": "tool", "tool_call_id": "call_x", "content": "ok"},
            ],
        }

        out = lanying_vendor.prepare_chat("app", "legacy_test", {"api_key": "k"}, preset)
        seen = out["seen_preset"]
        self.assertIn("functions", seen)
        self.assertEqual(seen["functions"][0]["name"], "foo")
        self.assertIn("function_call", seen)
        self.assertEqual(seen["messages"][0]["function_call"]["name"], "foo")
        self.assertEqual(seen["messages"][1]["role"], "function")

    def test_prepare_chat_native_module_receives_native_shape(self):
        lanying_vendor.vendor_to_module["native_test"] = _NativeModule
        lanying_vendor.get_chat_model_config = self._mock_model_config

        preset = {
            "model": "m1",
            "tools": [
                {
                    "type": "function",
                    "function": {"name": "foo", "parameters": {"type": "object"}},
                }
            ],
            "messages": [{"role": "user", "content": "hi"}],
        }

        out = lanying_vendor.prepare_chat("app", "native_test", {"api_key": "k"}, preset)
        seen = out["seen_preset"]
        self.assertIn("tools", seen)
        self.assertNotIn("functions", seen)

    def test_chat_normalizes_legacy_function_call_response(self):
        lanying_vendor.vendor_to_module["legacy_test"] = _LegacyModule
        lanying_vendor.get_chat_model_config = self._mock_model_config

        preset = {"model": "m1", "messages": [{"role": "user", "content": "hi"}]}
        out = lanying_vendor.chat("app", "legacy_test", {"api_key": "k"}, preset)

        self.assertEqual(out["result"], "ok")
        self.assertEqual(out["finish_reason"], "tool_calls")
        self.assertIn("tool_calls", out)
        self.assertEqual(out["tool_calls"][0]["function"]["name"], "f1")

    def test_fetch_vendor_remote_models_returns_vendor_raw_response(self):
        lanying_vendor.vendor_to_module["list_models_test"] = _ListModelsModule
        vendor_setting = lanying_vendor.VendorSetting(
            app_id="app",
            tenement_id="tenement",
            vendor_type="openai",
            name="test",
            api_key="k",
            secret_key="",
            api_group_id="",
            api_endpoint="https://api.example.com/v1",
            model_config=[],
            config_version=2,
            handler_vendor="list_models_test",
        )

        with mock.patch.object(lanying_vendor, "normalize_vendor_setting_handler_vendor", return_value=vendor_setting), \
             mock.patch.object(lanying_vendor, "is_valid_vendor_api_endpoint", return_value=True), \
             mock.patch.object(lanying_vendor, "get_vendor_handler_vendor", return_value="list_models_test"):
            out = lanying_vendor.fetch_vendor_remote_models(vendor_setting)

        self.assertEqual(out["result"], "ok")
        self.assertEqual(out["status_code"], 200)
        self.assertEqual(out["response"]["data"][0]["id"], "model-a")
        self.assertEqual(out["response"]["seen_api_key"], "k")

    def test_fetch_vendor_remote_models_returns_unsupported_when_module_has_no_method(self):
        lanying_vendor.vendor_to_module["native_test"] = _NativeModule
        vendor_setting = lanying_vendor.VendorSetting(
            app_id="app",
            tenement_id="tenement",
            vendor_type="openai",
            name="test",
            api_key="k",
            secret_key="",
            api_group_id="",
            api_endpoint="https://api.example.com/v1",
            model_config=[],
            config_version=2,
            handler_vendor="native_test",
        )

        with mock.patch.object(lanying_vendor, "normalize_vendor_setting_handler_vendor", return_value=vendor_setting), \
             mock.patch.object(lanying_vendor, "is_valid_vendor_api_endpoint", return_value=True), \
             mock.patch.object(lanying_vendor, "get_vendor_handler_vendor", return_value="native_test"):
            out = lanying_vendor.fetch_vendor_remote_models(vendor_setting)

        self.assertEqual(out["result"], "error")
        self.assertEqual(out["message"], "vendor_remote_model_list_not_supported")

    def test_get_module_uses_handler_vendor_for_v2_custom_vendor(self):
        lanying_vendor.vendor_to_module["native_test"] = _NativeModule
        lanying_vendor.get_vendor = lambda app_id, vendor_id: {
            "vendor_id": vendor_id,
            "vendor_type": "openrouter",
            "handler_vendor": "native_test",
            "config_version": 2,
            "model_config": [],
        }

        out = lanying_vendor.get_module("app", "custom_vendor_1")
        self.assertIs(out, _NativeModule)

    def test_azure_backup_carries_luna_rate_only_for_the_successful_replacement(self):
        v = lanying_vendor
        preset = {'model': 'gpt-4', 'messages': []}
        primary = v.get_chat_model_config('app', 'azure', 'gpt-4')
        prepare = {'auth_info': {'app_id': 'app', 'key_type': 'share'}}
        with (
            mock.patch.object(v, 'async_send_message_with_filter'),
            mock.patch.object(v.lanying_config, 'get_lanying_connector_share_auth_info', return_value={'api_key': 'test'}),
            mock.patch.object(v.lanying_vendor_azure, 'chat', side_effect=[
                {'result': 'error', 'status_code': 404},
                {'result': 'ok', 'reply': 'primary', '_billing_model_config': {'quota': 0}}]),
            mock.patch.object(v.lanying_vendor_openai, 'chat', return_value={'result': 'ok', 'reply': 'backup'}),
        ):
            result = v.chat('app', 'azure', prepare, preset, model_config=primary)
            self.assertEqual(v.get_chat_model_config('app', 'openai', 'gpt-4'), result['_billing_model_config'])
            self.assertEqual('gpt-6-luna', result['_billing_model_config']['model'])
            self.assertNotIn('_billing_model_config', v.chat('app', 'azure', prepare, preset, model_config=primary))
            self.assertEqual('gpt-4', primary['model'])

    def test_chat_retry_skips_slack_for_custom_vendor(self):
        notices = []
        prepare_info = {"auth_info": {"key_type": "self"}}
        preset = {"model": "m1"}
        resp = {"result": "error"}

        with mock.patch.object(lanying_vendor, "async_send_message_with_filter", side_effect=lambda text, filter_name: notices.append((text, filter_name))), \
             mock.patch.object(lanying_vendor, "do_chat_retry", return_value=resp):
            out = lanying_vendor.chat_retry("custom_vendor_openai_1", prepare_info, preset, resp)

        self.assertEqual(out, resp)
        self.assertEqual(notices, [])

    def test_chat_retry_sends_slack_for_share_vendor(self):
        notices = []
        prepare_info = {"auth_info": {"key_type": "share"}}
        preset = {"model": "m1"}
        resp = {"result": "error"}

        with mock.patch.object(lanying_vendor, "async_send_message_with_filter", side_effect=lambda text, filter_name: notices.append((text, filter_name))), \
             mock.patch.object(lanying_vendor, "do_chat_retry", return_value=resp):
            out = lanying_vendor.chat_retry("openai", prepare_info, preset, resp)

        self.assertEqual(out, resp)
        self.assertEqual(len(notices), 1)
        self.assertEqual(notices[0][1], "ai_chat_resp_failed_openai")

    def test_chatbot_logs_actual_openai_payload_and_safe_stream_error(self):
        import lanying_vendor_openai as adapter
        auth = {'api_key': 'private-api', 'auth_info': {'single_attempt': True},
                'chatbot_trace': dict(source='chatbot', message_id=42, request_id='42',
                                      requested_model='gpt-5-mini')}
        preset = {'model': 'gpt-5-mini', 'stream': True,
                  'tools': [{'type': 'function', 'function': {'name': 'search'}}],
                  'messages': [{'role': 'user', 'content': [
                      {'type': 'text', 'text': '保留正文'},
                      {'type': 'image_url', 'image_url': {'url': 'private-photo'}}]}]}
        upstream = mock.Mock(status_code=404, headers={'x-request-id': 'req_123'})
        upstream.json.return_value = {'error': {'code': 'model_not_found', 'message': 'missing private-api https://example.test/private-photo'}}
        with mock.patch.object(adapter.requests, 'request', return_value=upstream) as post, self.assertLogs('lanying.ai_io') as logs:
            result = lanying_vendor.chat('app', 'openai', auth, preset, module=adapter,
                                         model_config={'model': 'gpt-6-luna', 'is_origin_vendor': True})
        self.assertEqual(404, result['status_code'])
        sent = post.call_args.kwargs['json']
        request, error = [json.loads(r.getMessage()) for r in logs.records]
        self.assertEqual(('model_input', 'model_error'), (request['event'], error['event']))
        self.assertEqual(request['call_id'], error['call_id'])
        self.assertEqual('gpt-5-mini', request['requested_model'])
        self.assertEqual('gpt-6-luna', request['model'])
        self.assertEqual(sent['model'], request['model'])
        self.assertEqual(sent['tools'], request['tools'])
        self.assertIn('保留正文', str(request))
        self.assertNotIn('private-', str(logs.output))
        self.assertEqual('req_123', error['upstream_request_id'])
        self.assertEqual('model_not_found', error['upstream_error_code'])

    def test_chatbot_keeps_safe_sse_error_details_with_partial_reply(self):
        import lanying_vendor_openai as adapter
        prepared = {'api_key': 'private-key', 'chatbot_trace': {'source': 'chatbot', 'message_id': 42}}
        preset = {'model': 'gpt-6-luna', 'stream': True, 'messages': []}
        error = {'code': 'rate_limit', 'type': 'quota', 'extra': 'private-extra',
                 'message': 'retry later private-key https://example.test/private-file'}
        for partial in (False, True):
            frames = [{'choices': [{'delta': {'content': '已有正文'}}]}] if partial else []
            frames.append({'error': error})
            upstream = mock.Mock(status_code=200)
            upstream.iter_content.return_value = [('data: ' + json.dumps(frame) + '\n\n').encode() for frame in frames]
            with self.subTest(partial=partial), mock.patch.object(
                    adapter.requests, 'request', return_value=upstream), self.assertLogs('lanying.ai_io') as logs:
                result = lanying_vendor.chat('app', 'openai', prepared, preset, module=adapter,
                                             model_config={'model': preset['model']})
                chunks = list(lanying_vendor.lanying_openai_compat.checked_chat_chunks(result['reply_generator'], 1))
                self.assertEqual(error, chunks[-1][2])
                if partial:
                    self.assertEqual('已有正文', chunks[0][0][0][1]['content'])
                trace, _ = result['_chatbot_trace']
                self.assertEqual('rate_limit', trace['upstream_error_code'])
                self.assertEqual('quota', trace['upstream_error_type'])
                self.assertEqual('retry later [REDACTED] [REDACTED]', trace['upstream_error_message'])
                self.assertNotIn('private-', str(trace))
                self.assertEqual(['model_input'], [json.loads(r.getMessage())['event'] for r in logs.records])

    def test_chatbot_logs_real_model_sent_by_alias_adapters(self):
        for vendor in ('volcengine', 'ppinfra', 'siliconflow', 'azure'):
            adapter = getattr(lanying_vendor, 'lanying_vendor_' + vendor)
            config = {'model': 'alias', 'real_model': 'upstream-id', 'url': 'https://example.test'}
            preset = {'model': 'alias', 'messages': [], 'stream': True}
            prepared = {'api_key': 'local', 'chatbot_trace': {'source': 'chatbot', 'requested_model': 'alias'}}
            with self.subTest(vendor=vendor), mock.patch.object(
                    adapter.requests, 'request', return_value=mock.Mock(status_code=200)) as post, self.assertLogs(level='INFO') as logs:
                result = lanying_vendor._chat_attempt(adapter, vendor, prepared, preset, config)
                record, = [json.loads(r.getMessage()) for r in logs.records if r.name == 'lanying.ai_io']
                self.assertEqual('alias', record['requested_model'])
                self.assertEqual('upstream-id', post.call_args.kwargs['json']['model'])
                self.assertEqual('upstream-id', record['model'])
                self.assertEqual('upstream-id', result['_chatbot_trace'][0]['model'])
                self.assertIn('chat request | model:upstream-id', str(logs.output))

    def test_chatbot_retries_keep_message_id_and_separate_attempts(self):
        prepared = {'chatbot_trace': dict(source='chatbot', message_id=42, requested_model='m')}
        module = mock.Mock()
        module.chat.side_effect = [{'result': 'error', 'status_code': 503}, {'result': 'ok', 'reply': 'hi'}]
        rules = [{'vendor': 'legacy', 'type': 'status_code', 'status_code': '503', 'sleep_time': 0}]
        preset = {'model': 'm', 'messages': [], 'functions': [
            {'name': 'f', 'parameters': {}, 'headers': {'X-Key': 'private-header'}}]}
        with mock.patch.object(lanying_vendor, 'chat_same_model_retry_rules', return_value=rules), self.assertLogs('lanying.ai_io') as logs:
            result = lanying_vendor.chat_with_same_model_retry(module, 'legacy', prepared, preset, {})
        first, failure, second = [json.loads(r.getMessage()) for r in logs.records]
        self.assertEqual(first['call_id'], failure['call_id'])
        self.assertNotEqual(first['call_id'], second['call_id'])
        self.assertEqual(second['call_id'], result['_chatbot_trace'][0]['call_id'])
        self.assertEqual(first['message_id'], second['message_id'])
        self.assertEqual('f', first['functions'][0]['name'])
        self.assertNotIn('private-header', str(logs.output))

    def test_echoed_image_url_is_kept_out_of_chat_logs_and_retry_alert(self):
        from lanying_ai_chat_pipeline import Prompt, invoke_chat_model
        import lanying_vendor_openai as adapter

        url = 'https://storage.example.test/private-photo?custom=offline-image-secret'
        upstream = mock.Mock(status_code=503)
        upstream.json.return_value = {'error': {'message': 'Failed to download ' + url}}
        upstream.text = json.dumps(upstream.json.return_value)
        auth = {'api_key': 'offline', 'auth_info': {'key_type': 'share', 'app_id': 'app'}}
        for stream in (False, True):
            preset = {'model': 'gpt-5-mini', 'stream': stream, 'messages': [{'role': 'user', 'content': [
                {'type': 'image_url', 'image_url': {'url': url}}]}]}
            with self.subTest(stream=stream), \
                    mock.patch.object(lanying_vendor, 'get_chat_model_config', return_value={}), \
                    mock.patch.object(lanying_vendor, 'get_module', return_value=adapter), \
                    mock.patch.object(adapter.requests, 'request', return_value=upstream) as post, \
                    mock.patch.object(lanying_vendor, 'backup_rules', return_value=[]), \
                    mock.patch.object(lanying_vendor.time, 'sleep'), \
                    mock.patch.object(lanying_vendor, 'async_send_message_with_filter') as alert, \
                    self.assertLogs(level='INFO') as captured:
                result = invoke_chat_model('app', {}, 'openai', auth, {}, Prompt(preset, False, {}),
                    lambda config, app, model, p: p,
                    lambda app, cfg, vendor, prepared, p, model_config: lanying_vendor.chat(
                        app, vendor, prepared, p, model_config=model_config),
                    lanying_vendor.lanying_openai_compat.normalize_vendor_response)
            self.assertEqual(upstream.json.return_value, result.response['response'])
            self.assertGreater(post.call_count, 1)
            alert.assert_called_once()
            diagnostics = '\n'.join(captured.output) + str(alert.call_args)
            self.assertIn('503', alert.call_args.args[0])
            self.assertNotIn('private-photo', diagnostics)
            self.assertNotIn('offline-image-secret', diagnostics)

    def test_embedding_retry_skips_slack_for_custom_vendor(self):
        notices = []
        prepare_info = {"auth_info": {"key_type": "self"}, "type": "query"}
        resp = {"result": "error"}

        with mock.patch.object(lanying_vendor, "async_send_message_with_filter", side_effect=lambda text, filter_name: notices.append((text, filter_name))), \
             mock.patch.object(lanying_vendor, "do_embedding_retry", return_value=resp):
            out = lanying_vendor.embedding_retry("app", "custom_vendor_openai_1", prepare_info, "text-embedding-3-small", "hello", resp)

        self.assertEqual(out, resp)
        self.assertEqual(notices, [])

    def test_embedding_retry_sends_slack_for_share_vendor(self):
        notices = []
        prepare_info = {"auth_info": {"key_type": "share"}, "type": "query"}
        resp = {"result": "error"}

        with mock.patch.object(lanying_vendor, "async_send_message_with_filter", side_effect=lambda text, filter_name: notices.append((text, filter_name))), \
             mock.patch.object(lanying_vendor, "do_embedding_retry", return_value=resp):
            out = lanying_vendor.embedding_retry("app", "openai", prepare_info, "text-embedding-3-small", "hello", resp)

        self.assertEqual(out, resp)
        self.assertEqual(len(notices), 1)
        self.assertEqual(notices[0][1], "ai_embedding_resp_failed_openai")

    def test_v2_disabled_catalog_model_is_filtered(self):
        lanying_vendor.get_vendor = lambda app_id, vendor_id: {
            "vendor_id": vendor_id,
            "vendor_type": "openai",
            "handler_vendor": "openai",
            "name": "Test",
            "config_version": 2,
            "model_config": [
                {
                    "service": "chatgpt",
                    "model": "gpt-4o-mini",
                    "enabled": False,
                    "source": "catalog",
                    "extra_params": [],
                }
            ],
        }

        out = lanying_vendor.get_chat_model_config("app", "custom_vendor_2", "gpt-4o-mini")
        self.assertIsNone(out)

    def test_v2_custom_model_inherits_service_template(self):
        lanying_vendor.get_vendor = lambda app_id, vendor_id: {
            "vendor_id": vendor_id,
            "vendor_type": "openai",
            "handler_vendor": "openai",
            "name": "Test",
            "config_version": 2,
            "model_config": [
                {
                    "service": "chatgpt",
                    "model": "my-chatgpt-compatible-model",
                    "enabled": True,
                    "source": "custom",
                    "extra_params": [
                        {"key": "temperature", "value": "0.2"},
                        {"key": "reasoning", "value": "true"},
                        {"key": "input", "value": "[\"text\"]"},
                        {"key": "token_limit", "value": "128000"},
                        {"key": "max_output_tokens", "value": "8192"},
                    ],
                }
            ],
        }

        out = lanying_vendor.get_chat_model_config("app", "custom_vendor_3", "my-chatgpt-compatible-model")
        self.assertIsNotNone(out)
        self.assertEqual(out["model"], "my-chatgpt-compatible-model")
        self.assertEqual(out["vendor"], "custom_vendor_3")
        self.assertEqual(out["api_key_type"], "self")
        self.assertEqual(out["temperature"], "0.2")
        self.assertEqual(out["reasoning"], True)
        self.assertEqual(out["input"], ["text"])
        self.assertEqual(out["token_limit"], 128000)
        self.assertEqual(out["max_output_tokens"], 8192)

    def test_v2_custom_model_service_fallback_does_not_inherit_model_show_name(self):
        lanying_vendor.get_vendor = lambda app_id, vendor_id: {
            "vendor_id": vendor_id,
            "vendor_type": "openai",
            "handler_vendor": "openai",
            "name": "Test",
            "config_version": 2,
            "model_config": [
                {
                    "service": "deepseek",
                    "model": "deepseek-v4-pro",
                    "enabled": True,
                    "source": "custom",
                    "extra_params": [],
                }
            ],
        }

        out = lanying_vendor.get_chat_model_config("app", "custom_vendor_4", "deepseek-v4-pro")
        self.assertIsNotNone(out)
        self.assertEqual(out["model"], "deepseek-v4-pro")
        self.assertEqual(out["handler_vendor"], "openai")
        self.assertNotIn("model_show_name", out)

    def test_v2_custom_model_exact_match_keeps_model_show_name(self):
        lanying_vendor.get_vendor = lambda app_id, vendor_id: {
            "vendor_id": vendor_id,
            "vendor_type": "deepseek",
            "handler_vendor": "deepseek",
            "name": "Test",
            "config_version": 2,
            "model_config": [
                {
                    "service": "deepseek",
                    "model": "deepseek-reasoner",
                    "enabled": True,
                    "source": "custom",
                    "extra_params": [],
                }
            ],
        }

        out = lanying_vendor.get_chat_model_config("app", "custom_vendor_5", "deepseek-reasoner")
        self.assertIsNotNone(out)
        self.assertEqual(out["model_show_name"], "deepseek-reasoner (R1)")

    def test_v2_custom_model_service_fallback_does_not_inherit_real_model(self):
        lanying_vendor.get_vendor = lambda app_id, vendor_id: {
            "vendor_id": vendor_id,
            "vendor_type": "openai",
            "handler_vendor": "openai",
            "name": "Test",
            "config_version": 2,
            "model_config": [
                {
                    "service": "doubao",
                    "model": "my-doubao-compatible-model",
                    "enabled": True,
                    "source": "custom",
                    "extra_params": [],
                }
            ],
        }

        out = lanying_vendor.get_chat_model_config("app", "custom_vendor_7", "my-doubao-compatible-model")
        self.assertIsNotNone(out)
        self.assertEqual(out["model"], "my-doubao-compatible-model")
        self.assertEqual(out["handler_vendor"], "openai")
        self.assertNotIn("real_model", out)

    def test_v2_custom_model_service_fallback_does_not_inherit_is_default(self):
        lanying_vendor.get_vendor = lambda app_id, vendor_id: {
            "vendor_id": vendor_id,
            "vendor_type": "openai",
            "handler_vendor": "openai",
            "name": "Test",
            "config_version": 2,
            "model_config": [
                {
                    "service": "chatgpt",
                    "model": "my-chatgpt-compatible-model-2",
                    "enabled": True,
                    "source": "custom",
                    "extra_params": [],
                }
            ],
        }

        out = lanying_vendor.get_chat_model_config("app", "custom_vendor_10", "my-chatgpt-compatible-model-2")
        self.assertIsNotNone(out)
        self.assertEqual(out["handler_vendor"], "openai")
        self.assertNotIn("is_default", out)

    def test_v2_custom_model_exact_match_keeps_real_model(self):
        lanying_vendor.get_vendor = lambda app_id, vendor_id: {
            "vendor_id": vendor_id,
            "vendor_type": "volcengine",
            "handler_vendor": "volcengine",
            "name": "Test",
            "config_version": 2,
            "model_config": [
                {
                    "service": "doubao",
                    "model": "Doubao-1.5-pro-32k",
                    "enabled": True,
                    "source": "custom",
                    "extra_params": [],
                }
            ],
        }

        out = lanying_vendor.get_chat_model_config("app", "custom_vendor_8", "Doubao-1.5-pro-32k")
        self.assertIsNotNone(out)
        self.assertEqual(out["real_model"], "doubao-1-5-pro-32k-250115")

    def test_list_models_v2_custom_service_fallback_does_not_inherit_model_show_name(self):
        with mock.patch.object(lanying_vendor, "get_vendor_list", return_value={
            "data": {
                "list": [
                    {
                        "vendor_id": "custom_vendor_6",
                        "vendor_type": "openai",
                        "handler_vendor": "openai",
                        "name": "Test",
                        "config_version": 2,
                        "model_config": [
                            {
                                "service": "deepseek",
                                "model": "deepseek-v4-flash",
                                "enabled": True,
                                "source": "custom",
                                "extra_params": [],
                            }
                        ],
                    }
                ]
            }
        }):
            models = lanying_vendor.list_models("app")

        target = next(
            (
                item for item in models
                if item.get("vendor") == "custom_vendor_6"
                and item.get("model") == "deepseek-v4-flash"
            ),
            None,
        )
        self.assertIsNotNone(target)
        self.assertEqual(target.get("handler_vendor"), "openai")
        self.assertNotIn("model_show_name", target)

    def test_list_models_v2_custom_service_fallback_does_not_inherit_real_model(self):
        with mock.patch.object(lanying_vendor, "get_vendor_list", return_value={
            "data": {
                "list": [
                    {
                        "vendor_id": "custom_vendor_9",
                        "vendor_type": "openai",
                        "handler_vendor": "openai",
                        "name": "Test",
                        "config_version": 2,
                        "model_config": [
                            {
                                "service": "doubao",
                                "model": "my-doubao-compatible-model",
                                "enabled": True,
                                "source": "custom",
                                "extra_params": [],
                            }
                        ],
                    }
                ]
            }
        }):
            models = lanying_vendor.list_models("app")

        target = next(
            (
                item for item in models
                if item.get("vendor") == "custom_vendor_9"
                and item.get("model") == "my-doubao-compatible-model"
            ),
            None,
        )
        self.assertIsNotNone(target)
        self.assertEqual(target.get("handler_vendor"), "openai")
        self.assertNotIn("real_model", target)

    def test_list_models_v2_custom_service_fallback_does_not_inherit_is_default(self):
        with mock.patch.object(lanying_vendor, "get_vendor_list", return_value={
            "data": {
                "list": [
                    {
                        "vendor_id": "custom_vendor_11",
                        "vendor_type": "openai",
                        "handler_vendor": "openai",
                        "name": "Test",
                        "config_version": 2,
                        "model_config": [
                            {
                                "service": "chatgpt",
                                "model": "my-chatgpt-compatible-model-2",
                                "enabled": True,
                                "source": "custom",
                                "extra_params": [],
                            }
                        ],
                    }
                ]
            }
        }):
            models = lanying_vendor.list_models("app")

        target = next(
            (
                item for item in models
                if item.get("vendor") == "custom_vendor_11"
                and item.get("model") == "my-chatgpt-compatible-model-2"
            ),
            None,
        )
        self.assertIsNotNone(target)
        self.assertEqual(target.get("handler_vendor"), "openai")
        self.assertNotIn("is_default", target)

    def test_check_vendor_valid_normalizes_handler_vendor(self):
        vendor_setting = lanying_vendor.VendorSetting(
            app_id="app",
            tenement_id="tenement",
            vendor_type="openrouter",
            name="test",
            api_key="k",
            secret_key="",
            api_group_id="",
            api_endpoint="",
            model_config=[],
            config_version=2,
            handler_vendor="azure",
        )

        with mock.patch.object(lanying_vendor.lanying_utils, "is_valid_public_url", return_value=True), \
             mock.patch.object(lanying_vendor, "test_vendor_connection", return_value={"result": "ok"}):
            out = lanying_vendor.check_vendor_valid(vendor_setting)

        self.assertEqual(out["result"], "ok")
        self.assertEqual(vendor_setting.handler_vendor, "openai")

    def test_check_vendor_valid_rejects_non_public_api_endpoint(self):
        vendor_setting = lanying_vendor.VendorSetting(
            app_id="app",
            tenement_id="tenement",
            vendor_type="openai",
            name="test",
            api_key="k",
            secret_key="",
            api_group_id="",
            api_endpoint="http://127.0.0.1:5000/v1",
            model_config=[],
            config_version=2,
            handler_vendor="openai",
        )

        with mock.patch.object(lanying_vendor.lanying_utils, "is_valid_public_url", return_value=False):
            out = lanying_vendor.check_vendor_valid(vendor_setting)

        self.assertEqual(out["result"], "error")
        self.assertEqual(out["message"], "api_endpoint_not_valid")

    def test_check_vendor_valid_rejects_failed_vendor_connection(self):
        vendor_setting = lanying_vendor.VendorSetting(
            app_id="app",
            tenement_id="tenement",
            vendor_type="openai",
            name="test",
            api_key="k",
            secret_key="",
            api_group_id="",
            api_endpoint="https://api.openai.com/v1",
            model_config=[],
            config_version=2,
            handler_vendor="openai",
        )

        with mock.patch.object(lanying_vendor.lanying_utils, "is_valid_public_url", return_value=True), \
             mock.patch.object(lanying_vendor, "test_vendor_connection", return_value={"result": "error", "message": "vendor_connection_test_failed"}):
            out = lanying_vendor.check_vendor_valid(vendor_setting)

        self.assertEqual(out["result"], "error")
        self.assertEqual(out["message"], "vendor_connection_test_failed")

    def test_check_vendor_valid_accepts_successful_vendor_connection(self):
        vendor_setting = lanying_vendor.VendorSetting(
            app_id="app",
            tenement_id="tenement",
            vendor_type="openai",
            name="test",
            api_key="k",
            secret_key="",
            api_group_id="",
            api_endpoint="https://api.openai.com/v1",
            model_config=[],
            config_version=2,
            handler_vendor="openai",
        )

        with mock.patch.object(lanying_vendor.lanying_utils, "is_valid_public_url", return_value=True), \
             mock.patch.object(lanying_vendor, "test_vendor_connection", return_value={"result": "ok"}):
            out = lanying_vendor.check_vendor_valid(vendor_setting)

        self.assertEqual(out["result"], "ok")

    def test_check_vendor_valid_skips_connection_test_when_api_key_and_endpoint_unchanged(self):
        vendor_setting = lanying_vendor.VendorSetting(
            app_id="app",
            tenement_id="tenement",
            vendor_type="openai",
            name="test",
            api_key="k",
            secret_key="",
            api_group_id="",
            api_endpoint="https://api.openai.com/v1",
            model_config=[],
            config_version=2,
            handler_vendor="openai",
        )
        old_vendor_info = {
            "api_key": "k",
            "api_endpoint": "https://api.openai.com/v1",
        }

        with mock.patch.object(lanying_vendor.lanying_utils, "is_valid_public_url", return_value=True), \
             mock.patch.object(lanying_vendor, "test_vendor_connection") as mocked_test:
            out = lanying_vendor.check_vendor_valid(vendor_setting, old_vendor_info)

        self.assertEqual(out["result"], "ok")
        mocked_test.assert_not_called()

    def test_first_handler_chat_model_prefers_cheapest_model(self):
        class _CheapestModule:
            @staticmethod
            def model_configs():
                return [
                    {"model": "expensive", "type": "chat", "quota": 10, "order": 2},
                    {"model": "cheap", "type": "chat", "quota": 1, "order": 99},
                    {"model": "middle", "type": "chat", "quota": 2, "order": 1},
                ]

        old_module = lanying_vendor.vendor_to_module.get("cheapest_test")
        lanying_vendor.vendor_to_module["cheapest_test"] = _CheapestModule
        try:
            out = lanying_vendor._first_handler_chat_model("cheapest_test")
        finally:
            if old_module is None:
                del lanying_vendor.vendor_to_module["cheapest_test"]
            else:
                lanying_vendor.vendor_to_module["cheapest_test"] = old_module

        self.assertEqual(out["model"], "cheap")

    def test_chat_models_by_service_puts_default_first_then_model_desc_for_all_vendors(self):
        class _SortRuleModule:
            @staticmethod
            def model_configs():
                return [
                    {"model": "alpha-1", "type": "chat", "service": "sort-rule", "is_default": False},
                    {"model": "zeta-9", "type": "chat", "service": "sort-rule", "is_default": True},
                    {"model": "middle-5", "type": "chat", "service": "sort-rule", "is_default": False},
                ]

        old_module = lanying_vendor.vendor_to_module.get("sort_rule_test")
        lanying_vendor.vendor_to_module["sort_rule_test"] = _SortRuleModule
        try:
            grouped = lanying_vendor._chat_models_by_service()
        finally:
            if old_module is None:
                del lanying_vendor.vendor_to_module["sort_rule_test"]
            else:
                lanying_vendor.vendor_to_module["sort_rule_test"] = old_module

        models = [item["model"] for item in grouped["sort-rule"]]
        self.assertEqual(models, ["zeta-9", "middle-5", "alpha-1"])

    def test_chat_models_by_service_preserves_openai_grouped_order(self):
        class _OpenAIOrderModule:
            @staticmethod
            def model_configs():
                return [
                    {"model": "gpt-5-mini", "type": "chat", "service": "chatgpt", "is_default": True},
                    {"model": "gpt-4.1", "type": "chat", "service": "chatgpt"},
                    {"model": "gpt-4o", "type": "chat", "service": "chatgpt"},
                    {"model": "o4-mini", "type": "chat", "service": "chatgpt"},
                    {"model": "o1", "type": "chat", "service": "chatgpt"},
                ]

        class _OtherVendorModule:
            @staticmethod
            def model_configs():
                return [
                    {"model": "alpha-1", "type": "chat", "service": "other-service"},
                    {"model": "zeta-9", "type": "chat", "service": "other-service", "is_default": True},
                    {"model": "middle-5", "type": "chat", "service": "other-service"},
                ]

        old_openai = lanying_vendor.vendor_to_module.get("openai")
        old_other = lanying_vendor.vendor_to_module.get("other_vendor_test")
        lanying_vendor.vendor_to_module["openai"] = _OpenAIOrderModule
        lanying_vendor.vendor_to_module["other_vendor_test"] = _OtherVendorModule
        try:
            grouped = lanying_vendor._chat_models_by_service()
        finally:
            if old_openai is None:
                del lanying_vendor.vendor_to_module["openai"]
            else:
                lanying_vendor.vendor_to_module["openai"] = old_openai
            if old_other is None:
                del lanying_vendor.vendor_to_module["other_vendor_test"]
            else:
                lanying_vendor.vendor_to_module["other_vendor_test"] = old_other

        self.assertEqual(
            [item["model"] for item in grouped["chatgpt"][:5]],
            ["gpt-5-mini", "gpt-4.1", "gpt-4o", "o4-mini", "o1"]
        )
        self.assertEqual(
            [item["model"] for item in grouped["other-service"]],
            ["zeta-9", "middle-5", "alpha-1"]
        )

    def test_chat_models_by_service_keeps_same_model_name_for_different_handler_vendors(self):
        class _VendorOneModule:
            @staticmethod
            def model_configs():
                return [
                    {"model": "shared-model", "type": "chat", "service": "shared-service"},
                ]

        class _VendorTwoModule:
            @staticmethod
            def model_configs():
                return [
                    {"model": "shared-model", "type": "chat", "service": "shared-service"},
                ]

        old_one = lanying_vendor.vendor_to_module.get("vendor_one_test")
        old_two = lanying_vendor.vendor_to_module.get("vendor_two_test")
        lanying_vendor.vendor_to_module["vendor_one_test"] = _VendorOneModule
        lanying_vendor.vendor_to_module["vendor_two_test"] = _VendorTwoModule
        try:
            grouped = lanying_vendor._chat_models_by_service()
        finally:
            if old_one is None:
                del lanying_vendor.vendor_to_module["vendor_one_test"]
            else:
                lanying_vendor.vendor_to_module["vendor_one_test"] = old_one
            if old_two is None:
                del lanying_vendor.vendor_to_module["vendor_two_test"]
            else:
                lanying_vendor.vendor_to_module["vendor_two_test"] = old_two

        shared_models = [item for item in grouped["shared-service"] if item["model"] == "shared-model"]
        self.assertEqual(len(shared_models), 2)
        self.assertEqual(
            sorted([item.get("handler_vendor") for item in shared_models]),
            ["vendor_one_test", "vendor_two_test"]
        )

    def test_sanitize_model_config_hides_internal_pricing_fields(self):
        config = {
            "model": "gpt-test",
            "type": "chat",
            "url": "https://example.com",
            "endpoint": "https://example.com/v1",
            "input_price": 0.25,
            "output_price": 2.0,
            "currency": "USD",
        }

        out = lanying_vendor._sanitize_model_config(config)

        self.assertNotIn("url", out)
        self.assertNotIn("endpoint", out)
        self.assertNotIn("input_price", out)
        self.assertNotIn("output_price", out)
        self.assertNotIn("currency", out)

    def test_test_vendor_connection_keeps_original_endpoint_when_first_probe_succeeds(self):
        vendor_setting = lanying_vendor.VendorSetting(
            app_id="app",
            tenement_id="tenement",
            vendor_type="openai",
            name="test",
            api_key="k",
            secret_key="",
            api_group_id="",
            api_endpoint="https://api.example.com/mock/openai/v1",
            model_config=[],
            config_version=2,
            handler_vendor="openai",
        )

        with mock.patch.object(lanying_vendor, "_get_vendor_validation_chat_model_config", return_value={"model": "gpt-4o-mini"}), \
             mock.patch.object(lanying_vendor, "_test_vendor_connection_once", return_value={"result": "ok"}) as mocked_test:
            out = lanying_vendor.test_vendor_connection(vendor_setting)

        self.assertEqual(out["result"], "ok")
        self.assertEqual(vendor_setting.api_endpoint, "https://api.example.com/mock/openai/v1")
        mocked_test.assert_called_once()

    def test_test_vendor_connection_normalizes_full_chat_completions_path(self):
        vendor_setting = lanying_vendor.VendorSetting(
            app_id="app",
            tenement_id="tenement",
            vendor_type="openai",
            name="test",
            api_key="k",
            secret_key="",
            api_group_id="",
            api_endpoint="https://api.example.com/mock/openai/v1/chat/completions",
            model_config=[],
            config_version=2,
            handler_vendor="openai",
        )
        tried_endpoints = []

        def _probe(vendor_setting, handler_vendor, model_config):
            tried_endpoints.append(vendor_setting.api_endpoint)
            if vendor_setting.api_endpoint == "https://api.example.com/mock/openai/v1":
                return {"result": "ok"}
            return {"result": "error", "message": "vendor_connection_test_failed"}

        with mock.patch.object(lanying_vendor, "_get_vendor_validation_chat_model_config", return_value={"model": "gpt-4o-mini"}), \
             mock.patch.object(lanying_vendor, "_test_vendor_connection_once", side_effect=_probe):
            out = lanying_vendor.test_vendor_connection(vendor_setting)

        self.assertEqual(out["result"], "ok")
        self.assertEqual(tried_endpoints, [
            "https://api.example.com/mock/openai/v1/chat/completions",
            "https://api.example.com/mock/openai/v1",
        ])
        self.assertEqual(vendor_setting.api_endpoint, "https://api.example.com/mock/openai/v1")

    def test_test_vendor_connection_normalizes_service_prefix_by_appending_v1(self):
        vendor_setting = lanying_vendor.VendorSetting(
            app_id="app",
            tenement_id="tenement",
            vendor_type="openrouter",
            name="test",
            api_key="k",
            secret_key="",
            api_group_id="",
            api_endpoint="https://api.example.com/mock/openai",
            model_config=[],
            config_version=2,
            handler_vendor="openai",
        )
        tried_endpoints = []

        def _probe(vendor_setting, handler_vendor, model_config):
            tried_endpoints.append(vendor_setting.api_endpoint)
            if vendor_setting.api_endpoint == "https://api.example.com/mock/openai/v1":
                return {"result": "ok"}
            return {"result": "error", "message": "vendor_connection_test_failed"}

        with mock.patch.object(lanying_vendor, "_get_vendor_validation_chat_model_config", return_value={"model": "gpt-4o-mini"}), \
             mock.patch.object(lanying_vendor, "_test_vendor_connection_once", side_effect=_probe):
            out = lanying_vendor.test_vendor_connection(vendor_setting)

        self.assertEqual(out["result"], "ok")
        self.assertEqual(tried_endpoints, [
            "https://api.example.com/mock/openai",
            "https://api.example.com/mock/openai/v1",
        ])
        self.assertEqual(vendor_setting.api_endpoint, "https://api.example.com/mock/openai/v1")

    def test_test_vendor_connection_returns_error_when_all_openai_endpoint_candidates_fail(self):
        vendor_setting = lanying_vendor.VendorSetting(
            app_id="app",
            tenement_id="tenement",
            vendor_type="openai",
            name="test",
            api_key="k",
            secret_key="",
            api_group_id="",
            api_endpoint="https://api.example.com/mock/openai/v1/chat/completions",
            model_config=[],
            config_version=2,
            handler_vendor="openai",
        )
        tried_endpoints = []

        def _probe(vendor_setting, handler_vendor, model_config):
            tried_endpoints.append(vendor_setting.api_endpoint)
            return {"result": "error", "message": "vendor_connection_test_failed"}

        with mock.patch.object(lanying_vendor, "_get_vendor_validation_chat_model_config", return_value={"model": "gpt-4o-mini"}), \
             mock.patch.object(lanying_vendor, "_test_vendor_connection_once", side_effect=_probe):
            out = lanying_vendor.test_vendor_connection(vendor_setting)

        self.assertEqual(out["result"], "error")
        self.assertEqual(out["message"], "vendor_connection_test_failed")
        self.assertEqual(vendor_setting.api_endpoint, "https://api.example.com/mock/openai/v1/chat/completions")
        self.assertEqual(tried_endpoints, [
            "https://api.example.com/mock/openai/v1/chat/completions",
            "https://api.example.com/mock/openai/v1",
        ])

    def test_test_vendor_connection_does_not_normalize_non_openai_handler_vendor(self):
        vendor_setting = lanying_vendor.VendorSetting(
            app_id="app",
            tenement_id="tenement",
            vendor_type="aws",
            name="test",
            api_key="k",
            secret_key="s",
            api_group_id="",
            api_endpoint="https://api.example.com/bedrock/chat/completions",
            model_config=[],
            config_version=2,
            handler_vendor="aws",
        )
        tried_endpoints = []

        def _probe(vendor_setting, handler_vendor, model_config):
            tried_endpoints.append(vendor_setting.api_endpoint)
            return {"result": "error", "message": "vendor_connection_test_failed"}

        with mock.patch.object(lanying_vendor, "_get_vendor_validation_chat_model_config", return_value={"model": "m1"}), \
             mock.patch.object(lanying_vendor, "_test_vendor_connection_once", side_effect=_probe):
            out = lanying_vendor.test_vendor_connection(vendor_setting)

        self.assertEqual(out["result"], "error")
        self.assertEqual(tried_endpoints, ["https://api.example.com/bedrock/chat/completions"])


if __name__ == "__main__":
    unittest.main()
