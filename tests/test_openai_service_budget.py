import importlib
import json
import logging
import sys
import threading
import time
import types
import unittest
from contextlib import ExitStack
from io import BytesIO
from tempfile import TemporaryDirectory
from unittest import mock
from pathlib import Path
from flask import Flask


def _load_real_openai_compat():
    module_path = Path(__file__).resolve().parents[1] / 'lanying_openai_compat.py'
    spec = importlib.util.spec_from_file_location(
        'lanying_openai_compat_for_history_test', module_path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _install_fake_tiktoken_if_needed():
    if 'tiktoken' in sys.modules:
        return
    mod = types.ModuleType('tiktoken')

    class _Encoding:
        def encode(self, text, disallowed_special=()):
            return list(str(text).encode('utf-8'))

    def encoding_for_model(_model):
        return _Encoding()

    def get_encoding(_name):
        return _Encoding()

    mod.encoding_for_model = encoding_for_model
    mod.get_encoding = get_encoding
    sys.modules['tiktoken'] = mod


def _install_fake_requests_if_needed():
    if 'requests' in sys.modules:
        return
    try:
        import requests  # noqa: F401
        return
    except Exception:
        pass
    mod = types.ModuleType('requests')
    mod.__path__ = []

    def _not_implemented(*args, **kwargs):
        raise RuntimeError('fake requests module: please mock requests.request/post in tests')

    class Response:
        pass

    class HTTPError(Exception):
        pass

    auth_mod = types.ModuleType('requests.auth')

    class HTTPDigestAuth:
        def __init__(self, *args, **kwargs):
            self.args = args
            self.kwargs = kwargs

    class HTTPBasicAuth:
        def __init__(self, *args, **kwargs):
            self.args = args
            self.kwargs = kwargs

    mod.request = _not_implemented
    mod.post = _not_implemented
    mod.Response = Response
    mod.HTTPError = HTTPError
    auth_mod.HTTPDigestAuth = HTTPDigestAuth
    auth_mod.HTTPBasicAuth = HTTPBasicAuth
    sys.modules['requests'] = mod
    sys.modules['requests.auth'] = auth_mod


def _install_fake_openai_if_needed():
    if 'openai' in sys.modules:
        return
    mod = types.ModuleType('openai')
    sys.modules['openai'] = mod


def _install_fake_redis_if_needed():
    if 'redis' in sys.modules:
        return
    try:
        import redis  # noqa: F401
        return
    except Exception:
        pass
    mod = types.ModuleType('redis')
    mod.__path__ = []

    commands_mod = types.ModuleType('redis.commands')
    commands_mod.__path__ = []
    search_mod = types.ModuleType('redis.commands.search')
    search_mod.__path__ = []
    query_mod = types.ModuleType('redis.commands.search.query')

    class StrictRedis:
        pass

    class ConnectionPool:
        @classmethod
        def from_url(cls, _url):
            return cls()

    class Query:
        def __init__(self, *args, **kwargs):
            self.args = args
            self.kwargs = kwargs

    mod.StrictRedis = StrictRedis
    mod.ConnectionPool = ConnectionPool
    query_mod.Query = Query

    sys.modules['redis'] = mod
    sys.modules['redis.commands'] = commands_mod
    sys.modules['redis.commands.search'] = search_mod
    sys.modules['redis.commands.search.query'] = query_mod


def _install_fake_anthropic_if_needed():
    if 'anthropic' in sys.modules and 'anthropic.types' in sys.modules:
        return

    anthropic_mod = types.ModuleType('anthropic')
    types_mod = types.ModuleType('anthropic.types')

    class Stream:
        pass

    class Message:
        pass

    class TextBlock:
        pass

    class ToolUseBlock:
        pass

    class RawMessageStartEvent:
        pass

    class RawContentBlockDeltaEvent:
        pass

    class RawContentBlockStartEvent:
        pass

    class RawMessageDeltaEvent:
        pass

    class RawContentBlockStopEvent:
        pass

    class Anthropic:
        def __init__(self, *args, **kwargs):
            self.messages = types.SimpleNamespace(create=lambda **k: None)

    class AnthropicBedrock:
        def __init__(self, *args, **kwargs):
            self.messages = types.SimpleNamespace(create=lambda **k: None)

    anthropic_mod.Stream = Stream
    anthropic_mod.Anthropic = Anthropic
    anthropic_mod.AnthropicBedrock = AnthropicBedrock

    types_mod.RawMessageStartEvent = RawMessageStartEvent
    types_mod.RawContentBlockDeltaEvent = RawContentBlockDeltaEvent
    types_mod.RawContentBlockStartEvent = RawContentBlockStartEvent
    types_mod.RawMessageDeltaEvent = RawMessageDeltaEvent
    types_mod.RawContentBlockStopEvent = RawContentBlockStopEvent
    types_mod.Message = Message
    types_mod.TextBlock = TextBlock
    types_mod.ToolUseBlock = ToolUseBlock

    sys.modules['anthropic'] = anthropic_mod
    sys.modules['anthropic.types'] = types_mod

def _install_fake_dateutil_if_needed():
    if 'dateutil.relativedelta' in sys.modules:
        return
    try:
        import dateutil.relativedelta  # noqa: F401
        return
    except Exception:
        pass

    dateutil_mod = types.ModuleType('dateutil')
    relativedelta_mod = types.ModuleType('dateutil.relativedelta')

    class relativedelta:
        def __init__(self, months=0):
            self.months = months

        def __radd__(self, value):
            month = value.month + self.months
            year = value.year + (month - 1) // 12
            month = (month - 1) % 12 + 1
            return value.replace(year=year, month=month)

    relativedelta_mod.relativedelta = relativedelta
    dateutil_mod.relativedelta = relativedelta_mod
    sys.modules['dateutil'] = dateutil_mod
    sys.modules['dateutil.relativedelta'] = relativedelta_mod


def _install_fake_openai_service_local_modules_if_needed():
    module_names = [
        'lanying_connector',
        'lanying_config',
        'lanying_redis',
        'lanying_command',
        'lanying_url_loader',
        'lanying_vendor',
        'lanying_utils',
        'lanying_masked_config',
        'lanying_ai_plugin',
        'lanying_file_storage',
        'lanying_chatbot',
        'lanying_ai_capsule',
        'lanying_im_api',
        'lanying_im_sender',
        'lanying_message',
        'lanying_image',
        'lanying_message_quota_usage',
        'lanying_grow_ai',
        'lanying_slack',
        'lanying_openclaw',
        'lanying_openai_compat',
        'lanying_pgvector',
        'lanying_operational_storage',
    ]
    for name in module_names:
        # Never overwrite attributes on a real module already held by another suite.
        # Keep available helpers, but give this suite its own module namespace.
        module = types.ModuleType(name)
        if name in sys.modules:
            module.__dict__.update(vars(sys.modules[name]))
        sys.modules[name] = module

    def safe_json_loads(value, default=None):
        if value is None or value == '':
            return default
        if isinstance(value, (dict, list)):
            return value
        try:
            return json.loads(value)
        except Exception:
            return default

    sys.modules['lanying_utils'].safe_json_loads = safe_json_loads
    sys.modules['lanying_utils'].is_valid_public_url = lambda *args, **kwargs: False

    sys.modules['lanying_openai_compat'] = _load_real_openai_compat()
    sys.modules['lanying_image'].calculate_tokens = lambda *_args: 85
    sys.modules['lanying_slack'].async_send_grafana_message_with_filter = lambda *args, **kwargs: None
    sys.modules['lanying_config'].get_message_daily_quota_limit_reached = lambda _app_id: 'daily quota limit reached'
    sys.modules['lanying_config'].get_lanying_connector = lambda _app_id: None
    sys.modules['lanying_config'].get_message_assist_models = lambda _app_id, fresh=False: {}

    if 'lanying_tasks' not in sys.modules:
        tasks_mod = types.ModuleType('lanying_tasks')
        for func_name in [
            'add_embedding_file',
            'delete_doc_data',
            're_run_doc_to_embedding_by_doc_ids',
            'prepare_site',
            'continue_site_task',
        ]:
            setattr(tasks_mod, func_name, lambda *args, **kwargs: None)
        sys.modules['lanying_tasks'] = tasks_mod

    if 'lanying_embedding' not in sys.modules:
        embedding_mod = types.ModuleType('lanying_embedding')
        embedding_mod.calc_functions_tokens = lambda *args, **kwargs: 0
        sys.modules['lanying_embedding'] = embedding_mod

    if 'lanying_async' not in sys.modules:
        async_mod = types.ModuleType('lanying_async')
        async_mod.executor = None
        sys.modules['lanying_async'] = async_mod

    if 'flask' not in sys.modules:
        flask_mod = types.ModuleType('flask')

        class Blueprint:
            def __init__(self, *args, **kwargs):
                self.args = args
                self.kwargs = kwargs

            def route(self, *args, **kwargs):
                def _decorator(func):
                    return func
                return _decorator

        class Response:
            pass

        flask_mod.Blueprint = Blueprint
        flask_mod.request = object()
        flask_mod.make_response = lambda *args, **kwargs: None
        flask_mod.Response = Response
        sys.modules['flask'] = flask_mod

    if 'pydub' not in sys.modules:
        pydub_mod = types.ModuleType('pydub')

        class AudioSegment:
            pass

        pydub_mod.AudioSegment = AudioSegment
        sys.modules['pydub'] = pydub_mod


class OpenAIServiceBudgetTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        modules = mock.patch.dict(sys.modules)
        modules.start()
        cls.addClassCleanup(modules.stop)
        paths = mock.patch.object(sys, 'path', list(sys.path))
        paths.start()
        cls.addClassCleanup(paths.stop)
        # Import against this suite's dependencies, not a previous suite's service cache.
        sys.modules.pop('openai_service', None)
        _install_fake_tiktoken_if_needed()
        _install_fake_requests_if_needed()
        _install_fake_openai_if_needed()
        _install_fake_redis_if_needed()
        _install_fake_anthropic_if_needed()
        _install_fake_dateutil_if_needed()
        _install_fake_openai_service_local_modules_if_needed()
        service_dir = str(Path(__file__).resolve().parents[1] / 'services')
        if service_dir not in sys.path:
            sys.path.insert(0, service_dir)

    def card_message(self, msg_type='CHAT'):
        return {
            'msgId': 'card-1', 'appId': 'app', 'type': msg_type, 'ctype': 'TEXT',
            'from': {'uid': '100'}, 'to': {'uid': '200'},
            'content': '[无法展示的消息，请升级到最新版本]', 'attachment': '',
            'ext': json.dumps({'bmx_card_v1': [
                {'type': 'image', 'url': 'https://example.com/one.jpg'},
                {'type': 'image', 'url': 'https://example.com/two.jpg'},
                {'type': 'text', 'text': '今天下雨了'},
            ]}, ensure_ascii=False),
        }

    def card_config(self, msg_type='CHAT', vision='on'):
        return {'send_from': '100', 'send_to': '200', 'reply_msg_type': msg_type,
                'chatbot': {'image_vision': vision}}

    def test_loop_uses_verified_batch_model_before_quota_and_provider_selection(self):
        m = importlib.import_module('openai_service')
        import lanying_seenical_materials as materials
        agent = {'vendor': 'shared', 'model': 'base'}
        pinned = {'vendor': 'custom', 'model': 'writer'}
        snapshot = {'chatbot_id': 'bot', 'loop_model': pinned}
        run = {'status': 'running', 'user_id': '100', 'material_input_snapshot': json.dumps(snapshot),
               'task_id': '215', 'task_run_id': 'run'}
        grow = types.SimpleNamespace(get_task_run=mock.Mock(return_value=run))
        config = {'from_user_id': '100', 'to_user_id': '200',
                  'chatbot': {'name': 'Agent', 'user_id': '200', 'chatbot_id': 'bot', 'preset': agent}}
        msg = dict(self.card_message(), content='Write', ext={'seenical_task_run_id': 'run',
                                                              'loop_model': {'vendor': 'fake', 'model': 'fake'}})
        with ExitStack() as stack:
            stack.enter_context(mock.patch.dict(sys.modules, {'lanying_grow_ai': grow}))
            def stub(obj, name, value=None):
                return stack.enter_context(mock.patch.object(obj, name, return_value=value, create=True))
            stub(m, 'check_message_need_reply', {'result': 'ok', 'chatbot_user_id': '200'})
            for name in ('check_message_deduct_failed', 'check_product_id', 'check_message_per_month_per_user'):
                stub(m, name, {'result': 'ok'})
            stub(m, 'add_debug_message')
            stub(m.lanying_chatbot, 'is_chatbot_mode', True)
            stub(m.lanying_chatbot, 'get_chatbot_by_name')
            stub(m.lanying_redis, 'get_redis_connection')
            stub(m, 'get_preset_name')
            lookup = stub(m.lanying_vendor, 'get_chat_model_config', {'type': 'chat'})
            handle = stub(m, 'handle_chat_message_with_config', 'ok')
            for content in ('Write', 'Continue'):
                self.assertEqual('ok', m.handle_chat_message_try(config, dict(msg, content=content), 1))
                lookup.assert_called_with('app', 'custom', 'writer')
                self.assertEqual('custom', handle.call_args.args[2])
                self.assertEqual(pinned, handle.call_args.args[4])
                self.assertFalse(handle.call_args.kwargs['writing_event'])
                self.assertEqual('base', agent['model'])
                self.assertEqual(config['_background_usage']['task_id'], '215')
            with self.assertRaises(materials.MaterialError):
                m.handle_chat_message_try(config, {**msg, 'from': {'uid': 'other'}}, 1)
            node = dict(config, openclaw_node_info={'node_id': 'bound-after-creation'})
            self.assertEqual('model_not_support', m.handle_chat_message_try(node, msg, 1)['code'])
            self.assertEqual(2, handle.call_count)
            image = dict(msg, ext={'seenical_usage_run_id': 'run'})
            config.pop('_background_usage')
            self.assertEqual('ok', m.handle_chat_message_try(config, image, 1))
            lookup.assert_called_with('app', 'shared', 'base')
            self.assertEqual(config.pop('_background_usage')['run_id'], 'run')
            self.assertEqual('ok', m.handle_chat_message_try(config, {**image, 'from': {'uid': 'other'}}, 1))
            self.assertNotIn('_background_usage', config)
            run['material_input_snapshot'] = json.dumps({'chatbot_id': 'bot'})
            self.assertEqual('ok', m.handle_chat_message_try(node, msg, 1))
            for ext in (msg['ext'], {'loop_model': pinned}):
                self.assertEqual('ok', m.handle_chat_message_try(config, dict(msg, ext=ext), 1))
                lookup.assert_called_with('app', 'shared', 'base')
            run['material_input_snapshot'] = json.dumps(dict(snapshot, writing_change={'doc_id': 'new'}))
            self.assertEqual('ok', m.handle_chat_message_try(config, msg, 1))
            self.assertTrue(handle.call_args.kwargs['writing_event'])

    def test_card_normalization_keeps_original_message_and_ext(self):
        m = importlib.import_module('openai_service')
        msg = self.card_message()
        normalized = m.normalize_card_message(msg)
        self.assertEqual('[图片][image_id:card-1] [图片]\n[图片]\n今天下雨了',
                         normalized['content'])
        self.assertEqual(msg['ext'], normalized['ext'])
        self.assertIn('请升级', msg['content'])
        self.assertEqual(normalized, m.normalize_card_message(normalized))
        for raw in ({'bmx_card_v1': [{'type': 'text', 'text': '你好'}]},
                    json.dumps({'bmx_card_v1': [{'type': 'text', 'text': '你好'}]})):
            self.assertEqual('你好', m.normalize_card_message(dict(msg, ext=raw))['content'])

    def test_messages_callback_omits_card_urls_including_reply_rejection(self):
        from flask import request
        import lanying_logging
        from lanying_logging import register_http_logging
        from test_embedding_submission import load_functions

        m = importlib.import_module('openai_service')
        app = Flask(__name__)
        register_http_logging(app)
        config = mock.Mock()
        config.get_service_list.return_value = ['openai']
        config.get_service_config.return_value = {'lanying_callback_signature': 'offline'}
        worker = mock.Mock()
        worker.submit.side_effect = lambda fn, args: fn(args)

        def handle_message(args):
            cfg, _, msg = args
            result = m.handle_chat_message_try(cfg, m.normalize_card_message(msg), 1, '200')
            self.assertEqual('error', result['result'])

        ns = dict(app=app, request=request, json=json, logging=logging, lanying_config=config, lanying_logging=lanying_logging,
                  addMsgReceivedCnt=mock.Mock(), executor=worker, handle_lanying_messages=handle_message)
        load_functions('lanying_connector.py', {'messages'}, ns)
        app.add_url_rule('/messages', view_func=ns['messages'], methods=['POST'])
        for msg_type in ('CHAT', 'GROUPCHAT'):
            msg = self.card_message(msg_type)
            ext = json.loads(msg['ext'])
            ext['bmx_card_v1'][0]['url'] = 'https://storage.example.test/private.jpg?custom=offline-card-signature'
            msg['ext'] = json.dumps(ext)
            with self.subTest(msg_type=msg_type), mock.patch.object(m, 'is_chatbot_user_id', return_value=True), \
                    mock.patch.object(m, 'get_ai_message_round', return_value=3), self.assertLogs(level='INFO') as captured:
                response = app.test_client().post('/messages', headers={'signature': 'offline'}, json=msg)
            self.assertEqual(200, response.status_code)
            logs = '\n'.join(captured.output)
            self.assertIn('connector http request', logs)
            self.assertIn('round limit reached', logs)
            self.assertIn(msg['msgId'], logs)
            self.assertNotIn('private.jpg', logs)
            self.assertNotIn('offline-card-signature', logs)

    def test_card_malformed_fields_do_not_become_images(self):
        m = importlib.import_module('openai_service')
        msg = self.card_message()
        for ext in ('bad json', '[]', '{"bmx_card_v1":{}}', '{"bmx_card_v1":[]}'):
            original = dict(msg, ext=ext)
            self.assertIs(original, m.normalize_card_message(original))
        msg['ext'] = {'bmx_card_v1': [None, {'type': 'image', 'url': 'file:///tmp/a'},
                                     {'type': 'text', 'text': {}}, {'type': 'video'},
                                     {'type': 'text', 'text': '仍可读取'}]}
        normalized = m.normalize_card_message(msg)
        self.assertNotIn('image_id', normalized['content'])
        self.assertTrue(normalized['content'].endswith('仍可读取'))
        self.assertIn('不支持的卡片内容', normalized['content'])

    def test_card_ingress_normalizes_before_history_and_reply_for_chat_and_group(self):
        m = importlib.import_module('openai_service')
        for msg_type in ('CHAT', 'GROUPCHAT'):
            with self.subTest(msg_type=msg_type), ExitStack() as stack:
                for name in ('maybe_sync_to_openclaw', 'init_chatbot_config',
                             'maybe_reply_message_read_ack', 'maybe_transcription_audio_msg',
                             'emit_chat_handler_result'):
                    stack.enter_context(mock.patch.object(m, name))
                stack.enter_context(mock.patch.object(m, 'is_system_msg', return_value=False))
                stack.enter_context(mock.patch.object(m, 'route_group_openclaw_context', return_value=False))
                saved = stack.enter_context(mock.patch.object(m, 'save_im_message'))
                history = stack.enter_context(mock.patch.object(m, 'maybe_add_history'))
                reply = stack.enter_context(mock.patch.object(m, 'handle_chat_message_try', return_value='ok'))
                original = self.card_message(msg_type)
                m.handle_chat_message(self.card_config(msg_type), original, chatbot_user_id='200')
                saved.assert_called_once()
                self.assertEqual(saved.call_args.args[0], history.call_args.args[1])
                self.assertEqual(saved.call_args.args[0], reply.call_args.args[1])
                self.assertNotIn('请升级', reply.call_args.args[1]['content'])
                self.assertIn('请升级', original['content'])

    def test_disabled_card_images_keep_text_or_explain_image_only_for_chat_and_group(self):
        m = importlib.import_module('openai_service')
        for msg_type, vision, text in (
                (kind, vision, text) for kind in ('CHAT', 'GROUPCHAT')
                for vision in ('off', None) for text in ('今天下雨了', '', ' \n\t', None)):
            config = dict(self.card_config(msg_type, vision), from_user_id='100', to_user_id='200')
            config['chatbot']['preset'] = {'model': 'gpt-5-mini'}
            if vision is None:
                del config['chatbot']['image_vision']
            msg = self.card_message(msg_type)
            parts = json.loads(msg['ext'])['bmx_card_v1'][:2]
            if text is not None:
                parts.insert(1, {'type': 'text', 'text': text})
            msg = m.normalize_card_message(dict(msg, ext={'bmx_card_v1': parts}))
            original_content = msg['content']
            with self.subTest(msg_type=msg_type, vision=vision, text=text), ExitStack() as stack:
                stack.enter_context(mock.patch.object(m, 'check_message_need_reply',
                    return_value={'result': 'ok', 'chatbot_user_id': '200'}))
                for name in ('check_message_deduct_failed', 'check_product_id',
                             'check_message_per_month_per_user'):
                    stack.enter_context(mock.patch.object(m, name, return_value={'result': 'ok'}))
                stack.enter_context(mock.patch.object(m, 'add_debug_message'))
                stack.enter_context(mock.patch.object(m.lanying_chatbot, 'is_chatbot_mode',
                                                     return_value=True, create=True))
                stack.enter_context(mock.patch.object(m, 'resolve_chat_preset', return_value=types.SimpleNamespace(
                    model_config={'model': 'gpt-5-mini'}, vendor='openai', preset={},
                    lc_ext={}, preset_ext={}, preset_name='test')))
                invoke = stack.enter_context(mock.patch.object(m, 'handle_chat_message_with_config', return_value='文字回复'))
                resolve = stack.enter_context(mock.patch.object(m.lanying_im_api,
                    'get_card_image_download_url', create=True))
                probe = stack.enter_context(mock.patch.object(m.lanying_image, 'calculate_tokens'))
                result = m.handle_chat_message_try(config, msg, 3)
                if text and text.strip():
                    self.assertEqual('文字回复', result)
                    invoke.assert_called_once()
                    self.assertEqual('[图片未读取：图片识别未开启]\n今天下雨了\n[图片未读取：图片识别未开启]',
                                     invoke.call_args.args[3]['content'])
                else:
                    self.assertEqual('当前未开启图片识别，暂时无法分析图片。', result)
                    invoke.assert_not_called()
                self.assertEqual(original_content, msg['content'])
                resolve.assert_not_called()
                probe.assert_not_called()

    def test_card_vision_expands_all_parts_in_order_in_both_paths(self):
        m = importlib.import_module('openai_service')
        for msg_type in ('CHAT', 'GROUPCHAT'):
            msg = self.card_message(msg_type)
            parts = json.loads(msg['ext'])['bmx_card_v1']
            parts.insert(1, {'type': 'text', 'text': '中间的说明'})
            msg['ext'] = {'bmx_card_v1': parts}
            content = m.normalize_card_message(msg)['content']
            preset = {'messages': [{'role': 'user', 'content': content}]}
            config = self.card_config(msg_type)
            with mock.patch.object(m, 'get_im_message', return_value=msg), \
                    mock.patch.object(m.lanying_im_api, 'get_card_image_download_url',
                                      side_effect=lambda _c, _a, _u, url: url + '?resolved',
                                      create=True) as resolve:
                expected = [
                    {'type': 'image_url', 'image_url': {'url': 'https://example.com/one.jpg?resolved'}},
                    {'type': 'text', 'text': '中间的说明'},
                    {'type': 'image_url', 'image_url': {'url': 'https://example.com/two.jpg?resolved'}},
                    {'type': 'text', 'text': '今天下雨了'},
                ]
                result = m.maybe_transform_preset_to_vision_preset(config, 'app', {'support_vision': True}, preset)
                self.assertEqual(expected, result['messages'][0]['content'])
                result = m.transform_to_vision_messages(config, 'app', preset, ['card-1'])
                self.assertEqual(expected, result[0]['content'])
                self.assertEqual(4, resolve.call_count)
                self.assertEqual((config, 'app', '100', 'https://example.com/one.jpg'),
                                 resolve.call_args_list[0].args)
                self.assertEqual(content, preset['messages'][0]['content'])

    def test_supplied_two_image_card_reaches_gpt5_mini_http_request_in_order(self):
        self._assert_supplied_card_http_request('on')

    def test_supplied_card_with_vision_disabled_sends_only_text_without_image_io(self):
        self._assert_supplied_card_http_request('off')

    def test_disabled_card_with_ordinary_image_history_sends_no_images_to_gpt5_mini(self):
        self._assert_supplied_card_http_request('off', include_image_history=True)

    def test_supplied_card_missing_usage_counts_both_images_in_quota(self):
        for stream in (False, True):
            with self.subTest(stream=stream):
                self._assert_missing_usage_card_quota(stream)

    def _assert_missing_usage_card_quota(self, stream):
        result, preset = self._assert_supplied_card_http_request('on', image_tokens=1700, stream=stream)
        m = importlib.import_module('openai_service')
        usage = result.response['usage']
        self.assertGreaterEqual(usage['prompt_tokens'], 3400)
        self.assertGreater(usage['completion_tokens'], 0)
        self.assertEqual(usage['prompt_tokens'] + usage['completion_tokens'], usage['total_tokens'])
        # Accounting receives the history preset, but must use usage estimated
        # at the model boundary, where both images have already been expanded.
        with ExitStack() as stack:
            stack.enter_context(mock.patch.object(m.lanying_redis, 'get_redis_connection', return_value=mock.Mock(), create=True))
            ledger = stack.enter_context(mock.patch.object(m, '_record_quota_statistics', return_value=True))
            stack.enter_context(mock.patch.object(m, 'build_fallback_usage_for_stat',
                side_effect=AssertionError('must not estimate from image placeholders')))
            for name in ('add_quota_used_statistic', 'add_message_quota_usage_log',
                         'maybe_trace_message_quota_usage', 'maybe_statistic_ai_capsule'):
                stack.enter_context(mock.patch.object(m, name))
            m.add_message_statistic('app', {'product_id': 1}, preset, result.response,
                {'type': 'chat', 'vendor': 'openai', 'api_key_type': 'share', 'quota': 0.94})
            ledger.assert_called_once()
            self.assertEqual(1.88, ledger.call_args.args[3])
            self.assertEqual(usage['total_tokens'], ledger.call_args.args[5]['total_tokens'])

    def _assert_supplied_card_http_request(self, vision, include_image_history=False, image_tokens=85, stream=False):
        from test_card_image_security import CardImageSecurityTests, load_real_module
        from test_lanying_im_api import _load_lanying_im_api
        import socket

        m = importlib.import_module('openai_service')
        vendor = load_real_module('card_regression_openai_vendor', 'lanying_vendor_openai.py')
        api = _load_lanying_im_api()
        api.lanying_utils = load_real_module('card_regression_utils', 'lanying_utils.py')
        api.requests.RequestException = vendor.requests.RequestException
        # Decoded from the supplied Erlang message. Only file signatures are
        # replaced; appId is synthetic because the dump does not include it.
        msg = json.loads((Path(__file__).parent / 'fixtures/card_two_images_rain.json').read_text())
        app_id = msg['appId']
        config = {'send_from': msg['to']['uid'], 'send_to': msg['from']['uid'],
                  'reply_msg_type': 'CHAT', 'chatbot': {'image_vision': vision},
                  'lanying_admin_token': 'offline-admin-token'}
        model_config = next(item for item in vendor.model_configs() if item['model'] == 'gpt-5-mini')
        self.assertTrue(model_config['support_vision'])
        image_urls = ['https://storage.example.test/first.jpg?sig=offline-image-secret',
                      'https://storage.example.test/second.jpg?ceph_sign=offline-image-secret']
        fixed_api_urls = [
            'https://api.example.com/file/download/chat?file_sign=regression-image-1',
            'https://api.example.com/file/download/chat?file_sign=regression-image-2',
        ]
        destinations = dict(zip(fixed_api_urls, image_urls))

        def resolve_attachment(url, **_kwargs):
            response = mock.MagicMock(status_code=302, headers={'Location': destinations[url]})
            response.__enter__.return_value = response
            return response

        cache = {}
        redis = mock.Mock()
        redis.setex.side_effect = lambda key, _ttl, value: cache.__setitem__(key, value)
        encoding = types.SimpleNamespace(encode=lambda text, **_kwargs: list(text))
        response = mock.Mock(status_code=200, text='offline model response')
        response.json.return_value = {'choices': [{'message': {'content': '收到'}, 'finish_reason': 'stop'}]}
        response.iter_content.return_value = [
            ('data: ' + json.dumps({'choices': [{'delta': {'content': '收到'}, 'finish_reason': 'stop'}]}) + '\n\n').encode(),
            b'data: [DONE]\n\n',
        ]
        with ExitStack() as stack:
            captured_logs = stack.enter_context(self.assertLogs(level='INFO'))
            stack.enter_context(mock.patch.object(socket.socket, 'connect', side_effect=AssertionError('network forbidden')))
            stack.enter_context(mock.patch.dict(vendor.os.environ, {'LANYING_CONNECTOR_OPENAI_PROXY_API_BASE': ''}))
            stack.enter_context(mock.patch.object(m, 'lanying_im_api', api))
            for redis_module in (m.lanying_redis, api.lanying_redis):
                stack.enter_context(mock.patch.object(redis_module, 'get_redis_connection', return_value=redis, create=True))
                stack.enter_context(mock.patch.object(redis_module, 'redis_get', side_effect=lambda _r, key: cache.get(key), create=True))
            dns = stack.enter_context(mock.patch.object(api.lanying_webpage.socket, 'getaddrinfo',
                return_value=CardImageSecurityTests.dns('93.184.215.14')))
            resolve = stack.enter_context(mock.patch.object(api, 'get_card_image_download_url',
                wraps=api.get_card_image_download_url))
            legacy_resolve = stack.enter_context(mock.patch.object(api,
                'get_attachment_real_download_url_with_cache',
                side_effect=AssertionError('ordinary image resolution forbidden')))
            attachments = stack.enter_context(mock.patch.object(api.requests, 'get', side_effect=resolve_attachment))
            stack.enter_context(mock.patch.object(m.lanying_vendor, 'get_chat_model_config', return_value=model_config, create=True))
            stack.enter_context(mock.patch.object(m.lanying_vendor, 'encoding_for_model', return_value=encoding, create=True))
            probe = stack.enter_context(mock.patch.object(m.lanying_image, 'calculate_tokens', return_value=image_tokens))
            # Select the real OpenAI adapter without loading unrelated vendors.
            dispatch = stack.enter_context(mock.patch.object(m.lanying_vendor, 'chat', create=True,
                side_effect=lambda _app, _vendor, prepared, preset, model_config: vendor.chat(prepared, preset, model_config)))
            request = stack.enter_context(mock.patch.object(vendor.requests, 'request', return_value=response))
            normalized = m.normalize_card_message(msg)
            m.maybe_save_image_msg(config, normalized)
            preset = {'model': 'gpt-5-mini', 'max_tokens': 1024, 'stream': stream,
                      'messages': [{'role': 'user', 'content': normalized['content']}]}
            if include_image_history:
                old_image = dict(msg, msgId='old-image', ctype='IMAGE', ext='', content='',
                                 attachment=json.dumps({'url': 'https://example.com/old.jpg'}))
                m.save_im_message(old_image)
                history_content, _ = m.format_content_and_metadata('', m.make_metadata_from_msg(old_image))
                preset['messages'].insert(0, {'role': 'user', 'content': history_content})
            prepared = vendor.prepare_chat({'api_key': 'offline-model-key'}, preset)
            result = m.invoke_chat_model(app_id, config, 'openai', prepared, model_config,
                                        m.Prompt(preset, False, {}))
            if stream:
                chunks = list(result.response['reply_generator'])
                streamed_usage = next((chunk['usage'] for chunk in chunks if 'usage' in chunk), None)
                result.response.update(m.stream_lines_to_response(app_id, result.preset,
                    ''.join(chunk.get('content', '') for chunk in chunks), 'openai', streamed_usage,
                    estimated_prompt_tokens=result.response.get('_estimated_prompt_tokens')))

        self.assertIsNone(result.error)
        self.assertNotIn('offline-image-secret', '\n'.join(captured_logs.output))
        dispatch.assert_called_once()
        self.assertEqual((app_id, 'openai'), dispatch.call_args.args[:2])
        self.assertEqual([mock.call(url, headers={'app_id': app_id, 'access-token': 'offline-admin-token',
                                                'user_id': config['send_from']},
                                    params={'image_type': '1'}, allow_redirects=False, timeout=(3, 5))
                          for url in fixed_api_urls] if vision == 'on' else [], attachments.call_args_list)
        if vision == 'off':
            resolve.assert_not_called()
            legacy_resolve.assert_not_called()
            dns.assert_not_called()
            probe.assert_not_called()
        request.assert_called_once()
        self.assertEqual(('POST', 'https://api.openai.com/v1/chat/completions'), request.call_args.args)
        body = request.call_args.kwargs['json']
        self.assertEqual('gpt-5-mini', body['model'])
        expected_messages = [{'role': 'user', 'content': [
            {'type': 'image_url', 'image_url': {'url': image_urls[0]}},
            {'type': 'image_url', 'image_url': {'url': image_urls[1]}},
            {'type': 'text', 'text': '今天下雨了'},
        ]}] if vision == 'on' else [{'role': 'user', 'content':
            '[图片未读取：图片识别未开启]\n[图片未读取：图片识别未开启]\n今天下雨了'}]
        if include_image_history:
            expected_messages.insert(0, {'role': 'user', 'content': '[图片未读取：图片识别未开启]'})
        self.assertEqual(expected_messages, body['messages'])
        self.assertEqual(1024, body['max_completion_tokens'])
        self.assertEqual(msg['ext'], normalized['ext'])
        self.assertEqual('[无法展示的消息，请升级到最新版本]', msg['content'])
        return result, preset

    def test_card_fallback_preserves_text_without_fetching_images(self):
        m = importlib.import_module('openai_service')
        msg = self.card_message()
        preset = {'messages': [{'role': 'user', 'content': m.normalize_card_message(msg)['content']}]}
        with mock.patch.object(m, 'get_im_message', return_value=msg) as get_message, \
                mock.patch.object(m.lanying_im_api, 'get_card_image_download_url',
                                  create=True) as resolve:
            result = m.maybe_transform_preset_to_vision_preset(self.card_config(), 'app', {}, preset)
            self.assertIn('今天下雨了', result['messages'][0]['content'])
            get_message.assert_not_called()
            result = m.maybe_transform_preset_to_vision_preset(self.card_config(vision='off'), 'app',
                                                             {'support_vision': True}, preset)
            self.assertEqual('[图片未读取：图片识别未开启]\n[图片未读取：图片识别未开启]\n今天下雨了',
                             result['messages'][0]['content'])
            get_message.return_value = None
            result = m.maybe_transform_preset_to_vision_preset(self.card_config(), 'app',
                                                             {'support_vision': True}, preset)
            self.assertIn('今天下雨了', result['messages'][0]['content'])
            self.assertNotIn('image_id:', result['messages'][0]['content'])
            resolve.assert_not_called()

    def test_disabled_card_history_never_resolves_images_in_native_or_plugin_path(self):
        import socket

        m = importlib.import_module('openai_service')
        for msg_type in ('CHAT', 'GROUPCHAT'):
            with self.subTest(msg_type=msg_type), ExitStack() as stack:
                msg = self.card_message(msg_type)
                msg['ext'] = {'bmx_card_v1': [
                    {'type': 'image', 'url': 'https://example.com/public.jpg'},
                    {'type': 'text', 'text': '今天下雨了'},
                    {'type': 'image', 'url': 'http://127.0.0.1/private.jpg'},
                ]}
                config = self.card_config(msg_type, 'off')
                preset = {'messages': [{'role': 'user', 'content': m.normalize_card_message(msg)['content']}]}
                stack.enter_context(mock.patch.object(m, 'get_im_message', return_value=msg))
                resolve = stack.enter_context(mock.patch.object(m.lanying_im_api,
                    'get_card_image_download_url', create=True))
                dns = stack.enter_context(mock.patch.object(socket, 'getaddrinfo'))
                connect = stack.enter_context(mock.patch.object(socket.socket, 'connect',
                    side_effect=AssertionError('network forbidden')))
                expected = [{'role': 'user', 'content':
                    '[图片未读取：图片识别未开启]\n今天下雨了\n[图片未读取：图片识别未开启]'}]
                self.assertEqual(expected, m.maybe_transform_preset_to_vision_preset(
                    config, 'app', {'support_vision': True}, preset)['messages'])
                self.assertEqual(expected, m.transform_to_vision_messages(config, 'app', preset, ['card-1']))
                resolve.assert_not_called()
                dns.assert_not_called()
                connect.assert_not_called()

    def test_disabled_ordinary_image_history_skips_attachment_parsing_in_both_paths(self):
        m = importlib.import_module('openai_service')
        for msg_type in ('CHAT', 'GROUPCHAT'):
            for vision in ('off', None):
                with self.subTest(msg_type=msg_type, vision=vision), ExitStack() as stack:
                    msg = dict(self.card_message(msg_type), ctype='IMAGE', ext='',
                               attachment='{"url":"https://example.com/old-image.jpg"}')
                    config = self.card_config(msg_type, vision)
                    if vision is None:
                        del config['chatbot']['image_vision']
                    preset = {'messages': [{'role': 'user', 'content':
                        '之前的图片：[图片][image_id:card-1] 继续聊文字'}]}
                    stack.enter_context(mock.patch.object(m, 'get_im_message', return_value=msg))
                    parse = stack.enter_context(mock.patch.object(m.lanying_utils, 'safe_json_loads',
                        side_effect=AssertionError('attachment parsing forbidden')))
                    resolve = stack.enter_context(mock.patch.object(m.lanying_im_api,
                        'get_attachment_real_download_url_with_cache', create=True))
                    expected = [{'role': 'user', 'content':
                        '之前的图片：[图片未读取：图片识别未开启]继续聊文字'}]
                    self.assertEqual(expected, m.maybe_transform_preset_to_vision_preset(
                        config, 'app', {'support_vision': True}, preset)['messages'])
                    self.assertEqual(expected, m.transform_to_vision_messages(
                        config, 'app', preset, ['card-1']))
                    parse.assert_not_called()
                    resolve.assert_not_called()

    def test_card_vision_keeps_surrounding_text_and_multiple_cards_in_merged_history(self):
        m = importlib.import_module('openai_service')
        first = self.card_message()
        second = dict(first, msgId='card-2', ext={'bmx_card_v1': [
            {'type': 'text', 'text': '第二张卡片'},
            {'type': 'image', 'url': 'https://example.com/three.jpg'}]})
        content = '\n'.join(['之前的问题', m.normalize_card_message(first)['content'],
                             m.normalize_card_message(second)['content'], '请对比'])
        with mock.patch.object(m, 'get_im_message', side_effect={'card-1': first, 'card-2': second}.get), \
                mock.patch.object(m.lanying_im_api, 'get_card_image_download_url',
                                  side_effect=lambda _c, _a, _u, url: url, create=True):
            parts = m.transform_image_references(self.card_config(), 'app', content)
            self.assertEqual(3, sum(part['type'] == 'image_url' for part in parts))
            texts = ''.join(part['text'] for part in parts if part['type'] == 'text')
            self.assertEqual('之前的问题\n今天下雨了\n第二张卡片\n请对比', texts)
            selected = m.transform_image_references(self.card_config(), 'app', content, ['card-2'])
            self.assertEqual(1, sum(part['type'] == 'image_url' for part in selected))
            self.assertIn('今天下雨了', ''.join(part['text'] for part in selected if part['type'] == 'text'))

    def test_card_vision_rejects_other_app_or_conversation(self):
        m = importlib.import_module('openai_service')
        msg = self.card_message()
        with mock.patch.object(m.lanying_im_api, 'get_card_image_download_url',
                               create=True) as resolve:
            for other in (dict(msg, appId='other'), dict(msg, to={'uid': '300'}),
                          dict(msg, type='GROUPCHAT')):
                self.assertIsNone(m.get_im_vision_content(self.card_config(), 'app', other))
            resolve.assert_not_called()

    def test_vision_and_edit_only_accept_images_from_this_conversation(self):
        m = importlib.import_module('openai_service')
        image = dict(self.card_message(), ctype='IMAGE', ext='', attachment='{"url":"https://example.test/photo"}')
        card = dict(self.card_message(), attachment=image['attachment'])
        for chat, cached, allowed in (
                ('CHAT', dict(image, appId='other'), False),
                ('CHAT', dict(image, to={'uid': 'other'}), False),
                ('CHAT', dict(image, **{'from': {'uid': 'other'}}), False),
                ('CHAT', dict(image, type='GROUPCHAT'), False),
                ('CHAT', dict(image, **{'from': image['to'], 'to': image['from']}), True),
                ('GROUPCHAT', dict(image, type='GROUPCHAT', to={'uid': 'other'}), False),
                ('GROUPCHAT', dict(image, type='GROUPCHAT', **{'from': {'uid': 'another-member'}}), True)):
            with self.subTest(chat=chat, cached=cached), ExitStack() as stack:
                config = self.card_config(chat)
                stack.enter_context(mock.patch.object(m, 'get_im_message', return_value=cached))
                resolve = stack.enter_context(mock.patch.object(m.lanying_im_api,
                    'get_attachment_real_download_url_with_cache', return_value='https://example.test/photo', create=True))
                download = stack.enter_context(mock.patch.object(m.lanying_im_api, 'download_url',
                    return_value={'result': 'ok'}, create=True))
                stack.enter_context(mock.patch.object(m.lanying_utils, 'get_temp_filename', return_value='offline', create=True))
                stack.enter_context(mock.patch.object(m.lanying_image, 'make_png_image_and_mask',
                    return_value={'png_image': 'image', 'mask_image': 'mask'}, create=True))
                result = m.transform_image_references(config, 'app', '之前 [图片][image_id:old]')
                self.assertEqual(allowed, isinstance(result, list))
                edit = m.image_edit_check_image_and_mask(config, 'app', {'image_id': 'old'})
                self.assertEqual(allowed, edit['result'] == 'ok')
                self.assertEqual(int(allowed), resolve.call_count)
                self.assertEqual(int(allowed), download.call_count)
        with mock.patch.object(m, 'get_im_message', return_value=card), mock.patch.object(
                m.lanying_im_api, 'download_url', create=True) as download:
            edit = m.image_edit_check_image_and_mask(self.card_config(), 'app', {'image_id': 'card-1'})
            self.assertEqual('error', edit['result'])
            download.assert_not_called()

    def test_image_plugins_do_not_log_the_image_url_or_edit_a_text_card(self):
        m = importlib.import_module('openai_service')
        signed_url = 'https://storage.example.test/photo?custom=offline-plugin-secret'
        for rule in ('image_vision', 'image_edit'):
            with self.subTest(rule=rule), ExitStack() as stack:
                function = {'name': 'photo', 'function_call': {'type': 'http', 'method': 'post',
                            'url': 'https://plugin.example.test', 'response_rules': [rule]}}
                preset = {'functions': [function], 'messages': [{'role': 'user', 'content': '[图片][image_id:card-1]'}]}
                call = {'id': 'call', 'type': 'function', 'function': {'name': 'photo',
                        'arguments': json.dumps({'image_ids': ['card-1'], 'image_id': 'card-1'})}}
                stack.enter_context(mock.patch.object(m.lanying_ai_plugin, 'fill_function_info', create=True,
                                                      side_effect=lambda app, info, *_: info))
                stack.enter_context(mock.patch.object(m.lanying_utils, 'is_valid_public_url', return_value=True))
                stack.enter_context(mock.patch.object(m.lanying_utils, 'url_for_log', create=True, return_value='offline'))
                card = dict(self.card_message(), attachment=json.dumps({'url': signed_url}))
                stack.enter_context(mock.patch.object(m, 'get_im_message', return_value=card))
                stack.enter_context(mock.patch.object(m.lanying_im_api, 'get_card_image_download_url',
                                                      return_value=signed_url, create=True))
                download = stack.enter_context(mock.patch.object(m.lanying_im_api, 'download_url', create=True))
                post = stack.enter_context(mock.patch.object(m.requests, 'request', return_value=mock.Mock(
                    status_code=200, text='{"choices": []}')))
                stack.enter_context(mock.patch.object(m, 'append_message'))
                stack.enter_context(mock.patch.object(m, 'add_debug_message'))
                with self.assertLogs(level='INFO') as logs:
                    res = m.handle_function_call('app', self.card_config(), call, preset, '', {}, 'openai',
                                                 {}, [], [], {}, continue_chat=False)
                download.assert_not_called()
                if rule == 'image_edit':
                    post.assert_not_called()
                    self.assertEqual('invalid_image_reference', res['code'])
                else:
                    self.assertIn(signed_url, json.dumps(post.call_args.kwargs['json']))
                self.assertNotIn('offline-plugin-secret', '\n'.join(logs.output))

    def test_card_history_round_trip_keeps_reference_and_text(self):
        m = importlib.import_module('openai_service')
        for msg_type in ('CHAT', 'GROUPCHAT'):
            msg = m.normalize_card_message(self.card_message(msg_type))
            redis = mock.Mock()
            redis.rpush.return_value = 1
            if msg_type == 'CHAT':
                history = {'user': msg['content'], 'assistant': '收到', 'time': int(time.time())}
                m.add_user_history_metadata(history, m.make_metadata_from_msg(msg), m.make_metadata_for_text())
            else:
                history = {'content': msg['content'], 'from': '100', 'type': 'group',
                           'time': int(time.time())}
                m.add_group_history_metadata(history, m.make_metadata_from_msg(msg))
            m.addHistory(redis, 'history-key', history)
            stored = json.loads(redis.rpush.call_args.args[1])
            self.assertEqual(msg['content'], stored['user' if msg_type == 'CHAT' else 'content'])
            generator = 'reversed_history_generator' if msg_type == 'CHAT' else 'reversed_group_history_generator'
            loader = m.loadHistory if msg_type == 'CHAT' else m.loadGroupHistory
            with mock.patch.object(m, generator, return_value=iter([stored])), \
                    mock.patch.object(m, 'calcMessagesTokens', return_value=10), \
                    mock.patch.object(m, 'calcMessageTokens', return_value=10):
                result = loader(dict(self.card_config(msg_type), reply_from='200'), 'app', redis,
                                'history-key', '继续', [], int(time.time()),
                                {'model': 'model', 'max_tokens': 100}, {}, {'token_limit': 4000}, 'vendor')
                self.assertEqual(msg['content'], list(result['data'])[0]['content'])

    def test_ordinary_text_and_image_messages_keep_existing_behavior(self):
        m = importlib.import_module('openai_service')
        msg = dict(self.card_message(), ext='')
        self.assertIs(msg, m.normalize_card_message(msg))
        image_msg = dict(msg, ctype='IMAGE', attachment='{"url":"https://example.com/single.jpg"}')
        self.assertIs(image_msg, m.normalize_card_message(image_msg))
        with mock.patch.object(m.lanying_im_api, 'get_attachment_real_download_url_with_cache',
                               return_value='https://example.com/resolved.jpg', create=True):
            self.assertEqual([{'type': 'image_url', 'image_url': {'url': 'https://example.com/resolved.jpg'}}],
                             m.get_im_vision_content(self.card_config(), 'app', image_msg))

    def test_card_security_boundary_reaches_token_estimator_without_untrusted_fetches(self):
        from test_card_image_security import CardImageSecurityTests, load_real_module
        from test_lanying_im_api import _load_lanying_im_api
        import requests

        m = importlib.import_module('openai_service')
        api = _load_lanying_im_api()
        api.lanying_utils = load_real_module('pipeline_security_utils', 'lanying_utils.py')
        api.requests.RequestException = requests.RequestException
        images = load_real_module('pipeline_security_image', 'lanying_image.py')
        redis = mock.Mock()
        api.lanying_redis.get_redis_connection = lambda: redis
        response = mock.MagicMock(status_code=302, headers={'Location': 'https://storage.example.test/image'})
        response.__enter__.return_value = response
        encoding = mock.Mock()
        encoding.encode.side_effect = lambda text, **_kwargs: list(text)
        config = dict(self.card_config(), lanying_admin_token='offline-token')
        signed_url = 'https://app-s-1-3-api.maximtop.cn:443/file/download/chat?file_sign=test-sign'
        for url, expected_images in [('http://127.0.0.1/image', 0),
                                     ('http://external.example/image', 1),
                                     ('https://external.example/image', 1), (signed_url, 1)]:
            with self.subTest(url=url), ExitStack() as stack:
                msg = dict(self.card_message(), ext={'bmx_card_v1': [
                    {'type': 'image', 'url': url}, {'type': 'text', 'text': '请解释图片'}]})
                stack.enter_context(mock.patch.object(m, 'get_im_message', return_value=msg))
                stack.enter_context(mock.patch.object(m, 'lanying_im_api', api))
                stack.enter_context(mock.patch.object(m, 'lanying_image', images))
                stack.enter_context(mock.patch.object(images.lanying_redis, 'get_redis_connection',
                                                     return_value=redis, create=True))
                stack.enter_context(mock.patch.object(images.lanying_redis, 'redis_get',
                                                     return_value=None, create=True))
                stack.enter_context(mock.patch.object(m.lanying_vendor, 'encoding_for_model',
                                                     return_value=encoding, create=True))
                stack.enter_context(mock.patch.object(api.lanying_webpage.socket, 'getaddrinfo',
                    return_value=CardImageSecurityTests.dns('93.184.215.14')))
                get = stack.enter_context(mock.patch.object(api.requests, 'get', return_value=response))
                pool = mock.Mock()
                pool.urlopen.return_value.status = 302
                pool.urlopen.return_value.headers = {'Location': 'http://169.254.169.254/private'}
                connect = stack.enter_context(mock.patch.object(api.lanying_webpage, '_pool', return_value=pool))
                normalized = m.normalize_card_message(msg)
                preset = {'messages': [{'role': 'user', 'content': normalized['content']}]}
                transformed = m.maybe_transform_preset_to_vision_preset(config, 'app', {'support_vision': True}, preset)
                count = m.calcMessagesTokens('app', transformed['messages'], 'model', 'vendor')
                self.assertGreater(count, 0)
                self.assertEqual(expected_images, connect.call_count)
                self.assertEqual(int(url == signed_url), get.call_count)
                if expected_images:
                    if url == signed_url:
                        self.assertTrue(get.call_args.args[0].startswith('https://api.example.com/file/download/chat?'))
                    else:
                        self.assertEqual(url, transformed['messages'][0]['content'][0]['image_url']['url'])
                    self.assertEqual('93.184.215.14', connect.call_args.args[3])
                    self.assertFalse(pool.urlopen.call_args.kwargs['redirect'])
                    self.assertEqual({'Host', 'Accept-Encoding'}, set(pool.urlopen.call_args.kwargs['headers']))
                else:
                    self.assertEqual('[图片不可用]请解释图片', transformed['messages'][0]['content'])

    def test_webpage_endpoint_authenticates_and_only_accepts_url(self):
        m = importlib.import_module('openai_service')
        app = Flask(__name__)
        app.register_blueprint(m.bp)
        client = app.test_client()
        with mock.patch.object(m, 'check_authorization', return_value={'result': 'error'}), \
                mock.patch.object(m.lanying_webpage_limits, 'permit') as permit, \
                mock.patch.object(m.lanying_webpage, 'read_webpage') as read:
            self.assertEqual(401, client.post('/v1/webpages/read', json={'url': 'https://example.com'}).status_code)
            read.assert_not_called()
            permit.assert_not_called()
        with mock.patch.object(m, 'check_authorization', return_value={'result': 'ok', 'app_id': 'app'}), \
                mock.patch.object(m.lanying_webpage_limits, 'permit') as permit, \
                mock.patch.object(m.lanying_webpage, 'read_webpage', return_value={'result': 'ok', 'content': 'Facts'}) as read:
            for body in [None, [], {}, {'url': 'https://example.com', 'headers': {'Cookie': 'secret'}}]:
                self.assertEqual(400, client.post('/v1/webpages/read', json=body).status_code)
            read.assert_not_called()
            permit.assert_not_called()
            result = client.post('/v1/webpages/read', json={'url': 'https://example.com'}, headers={'app_id': 'spoofed'})
            self.assertEqual(200, result.status_code)
            self.assertEqual('Facts', result.get_json()['content'])
            read.assert_called_once_with('https://example.com')
            permit.assert_called_once_with('app')

    def test_webpage_admission_errors_do_not_fetch(self):
        m = importlib.import_module('openai_service')
        app = Flask(__name__)
        app.register_blueprint(m.bp)
        for status, code, retry in [(429, 'webpage_busy', 1), (429, 'webpage_rate_limited', 30),
                                    (503, 'webpage_unavailable', 5)]:
            with self.subTest(code=code), \
                    mock.patch.object(m, 'check_authorization', return_value={'result': 'ok', 'app_id': 'app'}), \
                    mock.patch.object(m.lanying_webpage_limits, 'permit', side_effect=
                                      m.lanying_webpage_limits.WebpageLimitError(status, code, 'Try later.', retry)), \
                    mock.patch.object(m.lanying_webpage, 'read_webpage') as read:
                response = app.test_client().post('/v1/webpages/read', json={'url': 'https://example.com'})
                self.assertEqual(status, response.status_code)
                self.assertEqual(code, response.get_json()['code'])
                self.assertEqual(str(retry), response.headers['Retry-After'])
                read.assert_not_called()

    def test_webpage_endpoint_releases_permit_on_reader_exception(self):
        m = importlib.import_module('openai_service')
        app = Flask(__name__)
        app.testing = True
        app.register_blueprint(m.bp)
        with mock.patch.object(m, 'check_authorization', return_value={'result': 'ok', 'app_id': 'app'}), \
                mock.patch.object(m.lanying_webpage_limits, 'permit') as permit, \
                mock.patch.object(m.lanying_webpage, 'read_webpage', side_effect=RuntimeError('reader failed')):
            permit.return_value.__exit__.return_value = False
            with self.assertRaisesRegex(RuntimeError, 'reader failed'):
                app.test_client().post('/v1/webpages/read', json={'url': 'https://example.com'})
            self.assertEqual(RuntimeError, permit.return_value.__exit__.call_args.args[0])

    def test_webpage_http_plugin_result_continues_model_reply(self):
        m = importlib.import_module('openai_service')
        plugin = json.loads((Path(__file__).resolve().parents[1] / 'configs/plugins/read-public-webpage.json').read_text())
        function = plugin['functions'][0]
        function['function_call']['url'] = plugin['endpoint'] + function['function_call']['url']
        preset = {'functions': [function], 'messages': []}
        call = {'id': 'web-call', 'type': 'function', 'function': {
            'name': 'read_public_webpage', 'arguments': json.dumps({'url': 'https://example.com'})}}
        result = {'result': 'ok', 'url': 'https://example.com/', 'content': 'Actual webpage facts'}
        tool_messages = []
        with mock.patch.object(m.lanying_ai_plugin, 'fill_function_info', create=True, side_effect=lambda app, info, *_args: info), \
                mock.patch.object(m.lanying_utils, 'is_valid_public_url', return_value=True), \
                mock.patch.object(m.lanying_utils, 'url_for_log', create=True, return_value='https://example.com'), \
                mock.patch.object(m.requests, 'request', return_value=mock.Mock(text=json.dumps(result), status_code=200)) as request, \
                mock.patch.object(m, 'add_debug_message'), \
                mock.patch.object(m, 'append_message', side_effect=lambda app, preset, model, message: preset['messages'].append(message)), \
                mock.patch.object(m, 'maybe_transform_preset_to_vision_preset', side_effect=lambda config, app, model, preset: preset), \
                mock.patch.object(m, 'chat_or_force_function_call', return_value={'result': 'ok', 'reply': 'Grounded answer'}) as complete:
            reply = m.handle_function_call('app', {}, call, preset, '', {}, 'openai', {}, tool_messages, [], {})
        self.assertEqual('Grounded answer', reply['reply'])
        self.assertEqual({'url': 'https://example.com'}, request.call_args.kwargs['json'])
        self.assertEqual(result, json.loads(complete.call_args.args[-1]['messages'][-1]['content']))
        self.assertEqual('web-call', tool_messages[-1]['tool_call_id'])

    def test_sync_messages_suppress_content_even_for_legacy_runs_without_a_run_id(self):
        from lanying_logging import RedactingFormatter
        import logging

        m = importlib.import_module('openai_service')
        formatter = RedactingFormatter('%(message)s')
        record = logging.makeLogRecord({'msg': 'private-writing-preference', 'levelname': 'INFO'})
        captured = []
        with mock.patch.object(m, 'set_sync_mode'), \
                mock.patch.object(m, 'handle_chat_message', side_effect=lambda *args: captured.append(formatter.format(record))), \
                mock.patch.object(m, 'get_sync_mode_messages', return_value=['reply']):
            self.assertEqual(['reply'], m.handle_sync_messages({}, {'ext': '{}'}))
        self.assertNotIn('private-writing-preference', captured[0])
        self.assertEqual('private-writing-preference', formatter.format(record))

    def test_ai_generate_disabled_msg_is_detected_from_ai_ext(self):
        try:
            m = importlib.import_module('openai_service')
        except ModuleNotFoundError as exc:
            raise unittest.SkipTest(f"optional dependency missing for openai_service import: {exc}")

        self.assertTrue(m.is_ai_generate_disabled_msg({
            'ext': '{"ai":{"ai_generate":false}}'
        }))
        self.assertTrue(m.is_ai_generate_disabled_msg({
            'ext': '{"lanying_connector":{"ai_generate":false}}'
        }))
        self.assertFalse(m.is_ai_generate_disabled_msg({
            'ext': '{"openclaw":{"type":"session_sync_delivery","role":"user"}}'
        }))

    def test_download_embedding_doc_reads_only_resolved_app_embedding(self):
        try:
            m = importlib.import_module('openai_service')
        except ModuleNotFoundError as exc:
            raise unittest.SkipTest(f"optional dependency missing for openai_service import: {exc}")

        with mock.patch.object(m.lanying_embedding, 'get_embedding_name_info', return_value={'embedding_uuid': 'uuid-1'}, create=True), \
                mock.patch.object(m.lanying_embedding, 'get_doc', return_value={
                    'filename': 'guide.pdf',
                    'object_name': 'embedding/app-a/uuid-1/doc-1.pdf',
                    'type': 'file'
                }, create=True), \
                mock.patch.object(m.lanying_file_storage, 'open_object', return_value={
                    'result': 'ok', 'stream': 'file-stream', 'content_length': 11
                }, create=True) as open_object:
            result = m.download_embedding_doc('app-a', 'knowledge', 'doc-1')

        self.assertEqual('guide.pdf', result['filename'])
        self.assertEqual('application/pdf', result['content_type'])
        self.assertEqual('file-stream', result['stream'])
        self.assertEqual(11, result['content_length'])
        open_object.assert_called_once_with('embedding/app-a/uuid-1/doc-1.pdf')

    def test_download_embedding_doc_does_not_read_storage_for_unknown_embedding(self):
        try:
            m = importlib.import_module('openai_service')
        except ModuleNotFoundError as exc:
            raise unittest.SkipTest(f"optional dependency missing for openai_service import: {exc}")

        with mock.patch.object(m.lanying_embedding, 'get_embedding_name_info', return_value=None, create=True), \
                mock.patch.object(m.lanying_file_storage, 'open_object', create=True) as open_object:
            result = m.download_embedding_doc('app-a', 'missing', 'doc-1')

        self.assertIsNone(result)
        open_object.assert_not_called()

    def test_download_embedding_doc_accepts_stored_web_content(self):
        try:
            m = importlib.import_module('openai_service')
        except ModuleNotFoundError as exc:
            raise unittest.SkipTest(f"optional dependency missing for openai_service import: {exc}")

        with mock.patch.object(m.lanying_embedding, 'get_embedding_name_info', return_value={'embedding_uuid': 'uuid-1'}, create=True), \
                mock.patch.object(m.lanying_embedding, 'get_doc', return_value={
                    'filename': 'https://example.com/docs',
                    'object_name': 'embedding/app-a/uuid-1/doc-2.html',
                    'type': 'url'
                }, create=True), \
                mock.patch.object(m.lanying_file_storage, 'open_object', return_value={
                    'result': 'ok', 'stream': 'web-stream', 'content_length': 13
                }, create=True) as open_object:
            result = m.download_embedding_doc('app-a', 'knowledge', 'doc-2')

        self.assertEqual('docs.html', result['filename'])
        self.assertEqual('text/html', result['content_type'])
        self.assertEqual('web-stream', result['stream'])
        open_object.assert_called_once_with('embedding/app-a/uuid-1/doc-2.html')

    def test_embedding_doc_download_metadata_sanitizes_web_urls(self):
        try:
            m = importlib.import_module('openai_service')
        except ModuleNotFoundError as exc:
            raise unittest.SkipTest(f"optional dependency missing for openai_service import: {exc}")

        root = m.embedding_doc_download_metadata({
            'filename': 'https://www.example.com/',
            'object_name': 'embedding/app-a/uuid-1/root.html',
            'type': 'site'
        }, 'root', 1)
        query = m.embedding_doc_download_metadata({
            'filename': 'https://example.com/docs?lang=zh#intro',
            'object_name': 'embedding/app-a/uuid-1/docs.html',
            'type': 'url'
        }, 'query', 1)
        existing_extension = m.embedding_doc_download_metadata({
            'filename': 'https://example.com/report.pdf?download=1',
            'object_name': 'embedding/app-a/uuid-1/report.pdf',
            'type': 'url'
        }, 'pdf', 1)
        upload = m.embedding_doc_download_metadata({
            'filename': 'report.final.pdf',
            'object_name': 'embedding/app-a/uuid-1/upload.pdf',
            'type': 'file'
        }, 'upload', 1)

        self.assertEqual('www_example_com.html', root['filename'])
        self.assertEqual('text/html', root['content_type'])
        self.assertEqual('docs.html', query['filename'])
        self.assertEqual('text/html', query['content_type'])
        self.assertEqual('report.pdf', existing_extension['filename'])
        self.assertEqual('application/pdf', existing_extension['content_type'])
        self.assertEqual('report.final.pdf', upload['filename'])

    def test_download_embedding_doc_accepts_legacy_file_without_type(self):
        try:
            m = importlib.import_module('openai_service')
        except ModuleNotFoundError as exc:
            raise unittest.SkipTest(f"optional dependency missing for openai_service import: {exc}")

        with mock.patch.object(m.lanying_embedding, 'get_embedding_name_info', return_value={'embedding_uuid': 'uuid-1'}, create=True), \
                mock.patch.object(m.lanying_embedding, 'get_doc', return_value={
                    'filename': 'legacy.csv',
                    'object_name': 'embedding/app-a/uuid-1/doc-legacy.csv'
                }, create=True), \
                mock.patch.object(m.lanying_file_storage, 'open_object', return_value={
                    'result': 'ok', 'stream': 'legacy-stream', 'content_length': 7
                }, create=True) as open_object:
            result = m.download_embedding_doc('app-a', 'knowledge', 'doc-legacy')

        self.assertEqual('legacy.csv', result['filename'])
        self.assertEqual('legacy-stream', result['stream'])
        open_object.assert_called_once_with('embedding/app-a/uuid-1/doc-legacy.csv')

    def test_embedding_doc_list_marks_downloadable_files(self):
        try:
            m = importlib.import_module('openai_service')
        except ModuleNotFoundError as exc:
            raise unittest.SkipTest(f"optional dependency missing for openai_service import: {exc}")

        docs = [
            {'doc_id': 'new', 'type': 'file', 'object_name': 'new.pdf'},
            {'doc_id': 'legacy', 'object_name': 'legacy.csv'},
            {'doc_id': 'url', 'type': 'url', 'object_name': 'cached.html'},
            {'doc_id': 'site', 'type': 'site', 'object_name': 'site.html'},
            {'doc_id': 'plugin', 'type': 'plugin', 'object_name': 'dummy'},
            {'doc_id': 'failed', 'type': 'file', 'object_name': ''}
        ]
        with mock.patch.object(m.lanying_embedding, 'get_embedding_doc_info_list',
                               return_value=(len(docs), docs), create=True):
            total, result = m.get_embedding_doc_info_list('app-a', 'knowledge', 0, 20)

        self.assertEqual(6, total)
        self.assertEqual([True, True, True, True, False, False],
                         [doc['downloadable'] for doc in result])

    def test_prepare_embedding_doc_download_validates_without_opening_file(self):
        try:
            m = importlib.import_module('openai_service')
        except ModuleNotFoundError as exc:
            raise unittest.SkipTest(f"optional dependency missing for openai_service import: {exc}")

        with mock.patch.object(m.lanying_embedding, 'get_embedding_name_info', return_value={'embedding_uuid': 'uuid-1'}, create=True), \
                mock.patch.object(m.lanying_embedding, 'get_doc', return_value={
                    'filename': 'guide.pdf',
                    'object_name': 'embedding/app-a/uuid-1/doc-1.pdf',
                    'type': 'file'
                }, create=True), \
                mock.patch.object(m.lanying_file_storage, 'stat_object', return_value={
                    'result': 'ok', 'content_length': 11
                }, create=True) as stat_object, \
                mock.patch.object(m.lanying_file_storage, 'open_object', create=True) as open_object:
            result = m.prepare_embedding_doc_download('app-a', 'knowledge', 'doc-1')

        self.assertEqual('guide.pdf', result['filename'])
        self.assertEqual(11, result['content_length'])
        stat_object.assert_called_once_with('embedding/app-a/uuid-1/doc-1.pdf')
        open_object.assert_not_called()

    def test_chat_history_keeps_one_hundred_records_for_thirty_days(self):
        try:
            m = importlib.import_module('openai_service')
        except ModuleNotFoundError as exc:
            raise unittest.SkipTest(f"optional dependency missing for openai_service import: {exc}")

        class FakeRedis:
            def __init__(self):
                self.expiry = None
                self.popped = False

            def rpush(self, key, value):
                return 101

            def expire(self, key, seconds):
                self.expiry = seconds

            def lpop(self, key):
                self.popped = True

        redis = FakeRedis()
        m.addHistory(redis, 'history-key', {'time': 1, 'user': 'hello'})

        self.assertEqual(100, m.maxUserHistoryLen)
        self.assertEqual(30 * 86400, m.expireSeconds)
        self.assertEqual(m.expireSeconds, m.imMessageExpireSeconds)
        self.assertEqual(m.expireSeconds, redis.expiry)
        self.assertTrue(redis.popped)

    def test_image_message_client_id_mapping_uses_history_retention(self):
        try:
            m = importlib.import_module('openai_service')
        except ModuleNotFoundError as exc:
            raise unittest.SkipTest(f"optional dependency missing for openai_service import: {exc}")

        redis = mock.Mock()
        with mock.patch.object(
                m.lanying_redis, 'get_redis_connection',
                return_value=redis, create=True):
            m.save_im_message_client_id('client-message', 'server-message')

        redis.setex.assert_called_once_with(
            m.im_message_client_id_key('client-message'),
            m.imMessageExpireSeconds + 300,
            'server-message')

    def test_agent_tool_resume_stops_when_message_deduction_failed(self):
        try:
            m = importlib.import_module('openai_service')
        except ModuleNotFoundError as exc:
            raise unittest.SkipTest(
                f"optional dependency missing for openai_service import: {exc}")

        request_info = {
            'request_id': 'request-1',
            'app_id': 'app-1',
            'continuation': {'config': {'reply_msg_type': 'CHAT'}},
        }
        with mock.patch.object(
                m.lanying_agent_tools, 'record_resume_status'), mock.patch.object(
                m.lanying_config, 'get_lanying_connector',
                return_value={'product_id': 7002}), mock.patch.object(
                m, 'check_message_deduct_failed',
                return_value={'result': 'error', 'msg': 'deduct failed'}) as check, mock.patch.object(
                m, 'invoke_chat_model') as invoke, mock.patch.object(
                m, 'replyMessageAsync'):
            m.resume_client_tool_request(request_info, {'result': 'ok'})

        check.assert_called_once()
        invoke.assert_not_called()

    def test_openclaw_delivery_no_reentry_msg_is_detected_from_openclaw_ext(self):
        try:
            m = importlib.import_module('openai_service')
        except ModuleNotFoundError as exc:
            raise unittest.SkipTest(f"optional dependency missing for openai_service import: {exc}")

        self.assertTrue(m.is_openclaw_delivery_no_reentry_msg({
            'ext': '{"openclaw":{"type":"session_sync_delivery","session":"agent:main"}}'
        }))
        self.assertTrue(m.is_openclaw_delivery_no_reentry_msg({
            'ext': '{"openclaw":{"type":"im_reply_delivery","source":"im_reply"}}'
        }))
        self.assertFalse(m.is_openclaw_delivery_no_reentry_msg({
            'ext': '{"openclaw":{"type":"session_message_sync","session":"agent:main"}}'
        }))
        self.assertFalse(m.is_openclaw_delivery_no_reentry_msg({
            'ext': '{"openclaw":{"type":"session_transcript_observed","session":"agent:main"}}'
        }))

    def test_openclaw_internal_control_msg_covers_sync_events(self):
        try:
            m = importlib.import_module('openai_service')
        except ModuleNotFoundError as exc:
            raise unittest.SkipTest(f"optional dependency missing for openai_service import: {exc}")

        self.assertTrue(m.is_openclaw_internal_control_msg({
            'ext': '{"openclaw":{"type":"session_sync_delivery","session":"agent:main"}}'
        }))
        self.assertTrue(m.is_openclaw_internal_control_msg({
            'ext': '{"openclaw":{"type":"session_message_sync","session":"agent:main"}}'
        }))
        self.assertTrue(m.is_openclaw_internal_control_msg({
            'ext': '{"openclaw":{"type":"session_transcript_observed","session":"agent:main"}}'
        }))

    def test_invalid_quota_rejected_before_legacy_or_durable_statistics(self):
        m = importlib.import_module('openai_service')
        for enabled in (False, True):
            for quota in (-1, -0.000001, float('nan'), float('inf'), -float('inf'), True):
                with self.subTest(enabled=enabled, quota=quota), \
                     mock.patch.object(m.lanying_gift_quota, 'enabled', return_value=enabled), \
                     mock.patch.object(m.lanying_gift_quota, 'apply_statistics') as apply, \
                     mock.patch.object(m, 'get_message_statistic_keys') as keys, \
                     mock.patch.object(m, 'notify_butler') as notify:
                    redis = mock.Mock()
                    with self.assertRaises(ValueError):
                        m._record_quota_statistics(redis, 'app', {}, quota, 'share', {'message_count': 1})
                    keys.assert_not_called()
                    apply.assert_not_called()
                    notify.assert_not_called()
                    self.assertEqual([], redis.mock_calls)

    def test_invalid_quota_cannot_trigger_admission_or_purchase(self):
        m = importlib.import_module('openai_service')
        with mock.patch.object(m.lanying_redis, 'get_redis_connection', create=True) as connection, \
             mock.patch.object(m, 'notify_butler') as notify:
            for quota in (-1, float('nan'), float('inf'), True):
                with self.assertRaises(ValueError):
                    m.check_deduct_message_quota('app', {'product_id': 7001}, quota)
            connection.assert_not_called()
            notify.assert_not_called()

    def test_zero_and_positive_statistics_keep_original_values(self):
        from test_gift_quota import FakeRedis
        m = importlib.import_module('openai_service')
        for enabled in (False, True):
            for quota in (0, 3, 0.12345):
                with self.subTest(enabled=enabled, quota=quota), \
                     mock.patch.object(m.lanying_gift_quota, 'enabled', return_value=enabled), \
                     mock.patch.object(m.lanying_gift_quota, 'purchases_enabled', return_value=False), \
                     mock.patch.object(m.lanying_gift_quota, 'billable_used', return_value=0), \
                     mock.patch.object(m.lanying_gift_quota, 'apply_statistics', return_value=True) as apply, \
                     mock.patch.object(m, 'get_message_statistic_keys', return_value=['key']):
                    redis = FakeRedis()
                    self.assertTrue(m._record_quota_statistics(redis, 'app', {}, quota, 'share', {'message_count': 1}))
                    if enabled:
                        self.assertEqual(quota, apply.call_args.args[1]['quota'])
                    else:
                        self.assertEqual(1, redis.hget('key', 'message_count'))
                        self.assertEqual(round(quota * 10000),
                                         int(redis.hget('key', 'message_count_quota') or 0) * 10000
                                         + int(redis.hget('key', 'message_count_quota_float') or 0))

    def test_quota_admission_uses_positive_balance_not_estimated_cost(self):
        m = importlib.import_module('openai_service')
        class FakeRedis:
            def hincrby(self, key, field, amount):
                return 0
        redis = FakeRedis()
        cases = [
            # used, gift, purchased, product, extra price, allowed
            (29, 0, 0, 7001, 0, True),
            (30, 0, 0, 7001, 0, False),
            (59, 0, 0, 7001, 0, False),
            (31, .5, 0, 7001, 0, True),
            (31, 0, 2, 7001, 0, True),
            (32, 0, 2, 7001, 0, False),
            (30, 0, 0, 7002, 0, False),
            (30, 0, 0, 7002, 1, True),
            (330, 0, 0, 7002, 1, False),
        ]
        for used, gift, purchased, product, payg, allowed in cases:
            with self.subTest(used=used, gift=gift, purchased=purchased, payg=payg):
                redis.hincrby = lambda key, field, amount: purchased if field == 'message_count_quota_buy' else used
                config = {'message_per_month': 30, 'product_id': product,
                          'enable_extra_price': payg, 'quota_pre_check': 30}
                with mock.patch.object(m.lanying_redis, 'get_redis_connection', return_value=redis, create=True), \
                     mock.patch.object(m, '_gift_allowance', return_value=(used, gift)), \
                     mock.patch.object(m.lanying_message_credits, 'auto_recharge', return_value=bool(payg) and product > 7001), \
                     mock.patch.object(m.lanying_gift_quota, 'purchases_enabled', return_value=False), \
                     mock.patch.object(m, 'check_daily_quota_fuse_limit', return_value={'result':'ok'}), \
                     mock.patch.object(m.lanying_config, 'get_message_quota_not_enough', return_value='no quota', create=True):
                    model_result = m.check_message_limit('app', config, {'api_key_type':'share', 'quota':30}, False)
                    search_result = m.check_deduct_message_quota('app', config, 30)
                self.assertEqual(allowed, model_result['result'] == 'ok')
                self.assertEqual(allowed, search_result['result'] == 'ok')

    def test_purchased_credit_mode_requires_successful_refill_before_new_call(self):
        m = importlib.import_module('openai_service')
        redis = mock.Mock()
        redis.hincrby.return_value = 0
        config = {'message_per_month': 30, 'product_id': 7001, '_quota_app_id': 'app'}
        with mock.patch.object(m.lanying_gift_quota, 'purchases_enabled', return_value=True), \
             mock.patch.object(m.lanying_message_credits, 'has_preference', return_value=True), \
             mock.patch.object(m.lanying_message_credits, 'auto_recharge', return_value=True), \
             mock.patch.object(m, 'notify_butler', return_value=False) as notify, \
             mock.patch.object(m.lanying_message_credits, 'remaining', return_value=1000):
            self.assertFalse(m._has_message_quota_remaining(redis, 'key', config, 30, 0))
            notify.assert_called_once()
        with mock.patch.object(m.lanying_gift_quota, 'purchases_enabled', return_value=True), \
             mock.patch.object(m.lanying_message_credits, 'has_preference', return_value=True), \
             mock.patch.object(m.lanying_message_credits, 'auto_recharge', return_value=True), \
             mock.patch.object(m, 'notify_butler', return_value=True), \
             mock.patch.object(m.lanying_message_credits, 'remaining', return_value=1000):
            self.assertTrue(m._has_message_quota_remaining(redis, 'key', config, 30, 0))
        with mock.patch.object(m.lanying_message_credits, 'auto_recharge', return_value=False), \
             mock.patch.object(m, 'notify_butler') as notify:
            self.assertFalse(m._has_message_quota_remaining(redis, 'key', config, 30, 0))
            notify.assert_not_called()

    def test_unconfigured_paid_apps_keep_the_original_buffer_with_feature_enabled(self):
        m = importlib.import_module('openai_service')
        redis=mock.Mock(); redis.hincrby.return_value=0
        config={'product_id':7002,'message_per_month':30,'_quota_app_id':'app'}
        with mock.patch.object(m.lanying_gift_quota,'purchases_enabled',return_value=True), \
             mock.patch.object(m.lanying_message_credits,'auto_recharge',return_value=True), \
             mock.patch.object(m.lanying_message_credits,'has_preference',return_value=False), \
             mock.patch.object(m,'notify_butler') as notify:
            self.assertTrue(m._has_message_quota_remaining(redis,'key',config,30,0))
            self.assertFalse(m._has_message_quota_remaining(redis,'key',config,330,0))
            notify.assert_not_called()

    def test_application_admission_checks_caller_before_automatic_purchase(self):
        m = importlib.import_module('openai_service')
        stripe = importlib.import_module('lanying_stripe_credits')
        redis = mock.Mock()
        redis.hincrby.return_value = 0
        config = {'message_per_month': 30, 'product_id': 7002}
        model = {'api_key_type': 'share', 'quota': 1}
        rejected = RuntimeError('personal quota reached')
        with mock.patch.object(m.lanying_redis, 'get_redis_connection', return_value=redis, create=True), \
             mock.patch.object(m, '_gift_allowance', return_value=(30, 0)), \
             mock.patch.object(m, 'check_daily_quota_fuse_limit', return_value={'result': 'ok'}), \
             mock.patch.object(m.lanying_gift_quota, 'purchases_enabled', return_value=True), \
             mock.patch.object(m.lanying_message_credits, 'has_preference', return_value=True), \
             mock.patch.object(m.lanying_message_credits, 'auto_recharge', return_value=True), \
             mock.patch.object(stripe, 'preference') as stripe_preference, \
             mock.patch.object(stripe, 'notify_purchase') as stripe_purchase, \
             mock.patch.object(m, 'notify_butler') as legacy_purchase:
            for preference in (None, {'auto_recharge': True}):
                stripe_preference.return_value = preference
                guard = mock.Mock(side_effect=rejected)
                with self.assertRaises(RuntimeError) as error:
                    m.check_message_limit('app', config, model, False, before_auto_recharge=guard)
                self.assertIs(rejected, error.exception)
                guard.assert_called_once_with()
            stripe_purchase.assert_not_called()
            legacy_purchase.assert_not_called()

    def test_daily_quota_fuse_defaults_to_ten_percent_with_minimum_one(self):
        try:
            m = importlib.import_module('openai_service')
        except ModuleNotFoundError as exc:
            raise unittest.SkipTest(f"optional dependency missing for openai_service import: {exc}")

        m.lanying_config.get_lanying_connector_daily_quota_fuse_percent = lambda _app_id: 10
        daily_limit, percent = m.calc_daily_quota_fuse_limit('app-daily', {'message_per_month': 30, 'product_id': 7002})

        self.assertEqual(10, percent)
        self.assertEqual(3.0, daily_limit)

    def test_daily_quota_fuse_allows_high_percent(self):
        try:
            m = importlib.import_module('openai_service')
        except ModuleNotFoundError as exc:
            raise unittest.SkipTest(f"optional dependency missing for openai_service import: {exc}")

        m.lanying_config.get_lanying_connector_daily_quota_fuse_percent = lambda _app_id: 10000
        daily_limit, percent = m.calc_daily_quota_fuse_limit('app-daily', {'message_per_month': 10000, 'product_id': 7002})

        self.assertEqual(10000, percent)
        self.assertEqual(1000000, daily_limit)

    def test_check_message_limit_rejects_when_daily_quota_fuse_is_reached(self):
        try:
            m = importlib.import_module('openai_service')
        except ModuleNotFoundError as exc:
            raise unittest.SkipTest(f"optional dependency missing for openai_service import: {exc}")

        class FakeRedis:
            def hincrby(self, key, field, amount):
                if ':everyday:' in key and field == 'message_count_quota':
                    return 30
                return 0

            def incr(self, key):
                return 1

            def expire(self, key, seconds):
                pass

        m.lanying_config.get_lanying_connector_daily_quota_fuse_percent = lambda _app_id: 1
        m.lanying_config.get_message_daily_quota_limit_reached = lambda _app_id: 'daily quota limit reached'
        res = m.check_daily_quota_fuse_limit('app-daily', {'message_per_month': 30, 'product_id': 7002}, FakeRedis(), 0)

        self.assertEqual('error', res['result'])
        self.assertEqual('daily_quota_fuse_limit_reached', res['code'])
        self.assertEqual(1, res['daily_quota_limit'])

    def test_chat_and_api_quota_checks_share_daily_quota_fuse(self):
        try:
            m = importlib.import_module('openai_service')
        except ModuleNotFoundError as exc:
            raise unittest.SkipTest(f"optional dependency missing for openai_service import: {exc}")

        class FakeRedis:
            def hincrby(self, key, field, amount):
                if ':everyday:' in key and field == 'message_count_quota':
                    return 30
                return 0

            def incr(self, key):
                return 1

            def expire(self, key, seconds):
                pass

        fake_redis = FakeRedis()
        m.lanying_config.get_lanying_connector_daily_quota_fuse_percent = lambda _app_id: 1
        m.lanying_config.get_message_daily_quota_limit_reached = lambda _app_id: 'daily quota limit reached'
        config = {'message_per_month': 30, 'product_id': 7002}
        model_config = {'api_key_type': 'share', 'quota': 1}

        with mock.patch.object(m.lanying_redis, 'get_redis_connection', return_value=fake_redis, create=True), \
                mock.patch.object(m, '_gift_allowance', return_value=(0, 0)):
            chat_res = m.check_message_limit('app-daily', config, model_config, True)
            api_res = m.check_deduct_message_quota('app-daily', config, 1)

        self.assertEqual('daily_quota_fuse_limit_reached', chat_res['code'])
        self.assertEqual('daily_quota_fuse_limit_reached', api_res['code'])

    def test_daily_quota_fuse_grafana_notice_is_silenced_for_one_hour_per_app(self):
        try:
            m = importlib.import_module('openai_service')
        except ModuleNotFoundError as exc:
            raise unittest.SkipTest(f"optional dependency missing for openai_service import: {exc}")

        class FakeRedis:
            def __init__(self):
                self.values = {}
                self.expired_keys = []

            def hincrby(self, key, field, amount):
                if ':everyday:' in key and field == 'message_count_quota':
                    return 30
                return 0

            def incr(self, key):
                self.values[key] = self.values.get(key, 0) + 1
                return self.values[key]

            def expire(self, key, seconds):
                self.expired_keys.append((key, seconds))

        fake_redis = FakeRedis()
        notices = []
        m.lanying_config.get_lanying_connector_daily_quota_fuse_percent = lambda _app_id: 1
        m.lanying_config.get_message_daily_quota_limit_reached = lambda _app_id: 'daily quota limit reached'
        m.lanying_slack.async_send_grafana_message_with_filter = lambda text, filter_name: notices.append((text, filter_name))

        first_res = m.check_daily_quota_fuse_limit('app-daily', {'message_per_month': 30, 'product_id': 7002}, fake_redis, 0)
        second_res = m.check_daily_quota_fuse_limit('app-daily', {'message_per_month': 30, 'product_id': 7002}, fake_redis, 0)

        self.assertEqual('daily_quota_fuse_limit_reached', first_res['code'])
        self.assertEqual('daily_quota_fuse_limit_reached', second_res['code'])
        self.assertEqual(1, len(notices))
        self.assertIn('app_id:app-daily', notices[0][0])
        self.assertEqual('daily_quota_fuse_limit_app-daily', notices[0][1])
        self.assertEqual(1, len(fake_redis.expired_keys))
        self.assertEqual(3600, fake_redis.expired_keys[0][1])

    def test_daily_quota_fuse_skips_free_package(self):
        try:
            m = importlib.import_module('openai_service')
        except ModuleNotFoundError as exc:
            raise unittest.SkipTest(f"optional dependency missing for openai_service import: {exc}")

        class FakeRedis:
            def hincrby(self, key, field, amount):
                return 999999

            def incr(self, key):
                raise AssertionError("free package should not notify")

            def expire(self, key, seconds):
                raise AssertionError("free package should not notify")

        m.lanying_config.get_lanying_connector_daily_quota_fuse_percent = lambda _app_id: 1
        res = m.check_daily_quota_fuse_limit('app-free', {'message_per_month': 30, 'product_id': 7001}, FakeRedis(), 1000)
        self.assertEqual('ok', res['result'])

    def test_maybe_sync_to_openclaw_skips_delivery_no_reentry_messages(self):
        try:
            m = importlib.import_module('openai_service')
        except ModuleNotFoundError as exc:
            raise unittest.SkipTest(f"optional dependency missing for openai_service import: {exc}")

        base_msg = {
            'msgId': 'mid-no-reentry',
            'appId': 1,
            'from': {'uid': 'openclaw-user'},
            'to': {'uid': 'openclaw-user'},
            'ext': '{"openclaw":{"type":"session_sync_delivery","session":"agent:main"}}',
        }
        executor = mock.Mock()
        with mock.patch.object(m, 'executor', executor):
            m.maybe_sync_to_openclaw(base_msg)
        executor.submit.assert_not_called()

        command_msg = dict(base_msg)
        command_msg['ext'] = '{"openclaw":{"type":"session_message_sync","session":"agent:main"}}'
        executor = mock.Mock()
        with (
            mock.patch.object(m, 'executor', executor),
            mock.patch.object(m.lanying_openclaw, 'handle_chat_message', create=True),
        ):
            m.maybe_sync_to_openclaw(command_msg)
        executor.submit.assert_called_once()

        transcript_msg = dict(base_msg)
        transcript_msg['ext'] = '{"openclaw":{"type":"session_transcript_observed","session":"agent:main"}}'
        executor = mock.Mock()
        with (
            mock.patch.object(m, 'executor', executor),
            mock.patch.object(m.lanying_openclaw, 'handle_chat_message', create=True),
        ):
            m.maybe_sync_to_openclaw(transcript_msg)
        executor.submit.assert_called_once()

    def test_handle_chat_message_skips_router_context_for_delivery_no_reentry_command_text(self):
        try:
            m = importlib.import_module('openai_service')
        except ModuleNotFoundError as exc:
            raise unittest.SkipTest(f"optional dependency missing for openai_service import: {exc}")

        config = {
            'openclaw_node_info': {'node_id': 'node-1'},
        }
        msg = {
            'msgId': 'mid-command-looking-delivery',
            'appId': 1,
            'type': 'GROUPCHAT',
            'content': '/subagents spawn main hi',
            'from': {'uid': 'user-1'},
            'to': {'uid': 'group-1'},
            'ext': '{"openclaw":{"type":"session_sync_delivery","session":"agent:main"},"ai":{"ai_generate":false}}',
        }
        with (
            mock.patch.object(m, 'maybe_sync_to_openclaw') as maybe_sync,
            mock.patch.object(m, 'init_chatbot_config'),
            mock.patch.object(m, 'maybe_reply_message_read_ack'),
            mock.patch.object(m, 'maybe_transcription_audio_msg'),
            mock.patch.object(m, 'maybe_save_image_msg'),
            mock.patch.object(m, 'maybe_add_history'),
            mock.patch.object(m, 'list_group_openclaw_router_context_targets') as list_targets,
            mock.patch.object(m.lanying_openclaw, 'redirect_to_openclaw', create=True) as redirect,
            mock.patch.object(m, 'handle_chat_message_try') as handle_try,
        ):
            result = m.handle_chat_message(config, msg)

        self.assertEqual(result, '')
        maybe_sync.assert_called_once_with(msg)
        list_targets.assert_not_called()
        redirect.assert_not_called()
        handle_try.assert_not_called()

    def test_handle_chat_message_skips_ai_processing_for_visible_session_message_sync(self):
        try:
            m = importlib.import_module('openai_service')
        except ModuleNotFoundError as exc:
            raise unittest.SkipTest(f"optional dependency missing for openai_service import: {exc}")

        config = {
            'openclaw_node_info': {'node_id': 'node-1'},
        }
        msg = {
            'msgId': 'mid-session-sync-visible',
            'appId': 1,
            'type': 'GROUPCHAT',
            'content': 'visible sync payload',
            'from': {'uid': 'chatbot-user'},
            'to': {'uid': 'group-1'},
            'ext': '{"openclaw":{"type":"session_message_sync","session":"agent:main:clawchat-router:group:group-1","source":"control_ui_reply","role":"assistant","message_id":"evt-1"},"ai":{"role":"ai"}}',
        }
        with (
            mock.patch.object(m, 'maybe_sync_to_openclaw') as maybe_sync,
            mock.patch.object(m, 'init_chatbot_config'),
            mock.patch.object(m, 'maybe_reply_message_read_ack'),
            mock.patch.object(m, 'maybe_transcription_audio_msg'),
            mock.patch.object(m, 'maybe_save_image_msg'),
            mock.patch.object(m, 'maybe_add_history'),
            mock.patch.object(m, 'list_group_openclaw_router_context_targets') as list_targets,
            mock.patch.object(m.lanying_openclaw, 'redirect_to_openclaw', create=True) as redirect,
            mock.patch.object(m, 'handle_chat_message_try') as handle_try,
        ):
            result = m.handle_chat_message(config, msg)

        self.assertEqual(result, '')
        maybe_sync.assert_called_once_with(msg)
        list_targets.assert_not_called()
        redirect.assert_not_called()
        handle_try.assert_not_called()

    def test_handle_chat_message_skips_ai_processing_for_visible_session_transcript_observed(self):
        try:
            m = importlib.import_module('openai_service')
        except ModuleNotFoundError as exc:
            raise unittest.SkipTest(f"optional dependency missing for openai_service import: {exc}")

        config = {
            'openclaw_node_info': {'node_id': 'node-1'},
        }
        msg = {
            'msgId': 'mid-session-transcript-visible',
            'appId': 1,
            'type': 'GROUPCHAT',
            'content': 'visible transcript payload',
            'from': {'uid': 'chatbot-user'},
            'to': {'uid': 'group-1'},
            'ext': '{"openclaw":{"type":"session_transcript_observed","session":"agent:main:subagent:test-child","source":"control_ui_reply","message_id":"evt-2","message":{"role":"assistant","content":"hello"}},"ai":{"role":"ai"}}',
        }
        with (
            mock.patch.object(m, 'maybe_sync_to_openclaw') as maybe_sync,
            mock.patch.object(m, 'init_chatbot_config'),
            mock.patch.object(m, 'maybe_reply_message_read_ack'),
            mock.patch.object(m, 'maybe_transcription_audio_msg'),
            mock.patch.object(m, 'maybe_save_image_msg'),
            mock.patch.object(m, 'maybe_add_history'),
            mock.patch.object(m, 'list_group_openclaw_router_context_targets') as list_targets,
            mock.patch.object(m.lanying_openclaw, 'redirect_to_openclaw', create=True) as redirect,
            mock.patch.object(m, 'handle_chat_message_try') as handle_try,
        ):
            result = m.handle_chat_message(config, msg)

        self.assertEqual(result, '')
        maybe_sync.assert_called_once_with(msg)
        list_targets.assert_not_called()
        redirect.assert_not_called()
        handle_try.assert_not_called()

    def test_handle_chat_message_skips_outer_debug_finish_when_openclaw_defers(self):
        try:
            m = importlib.import_module('openai_service')
        except ModuleNotFoundError as exc:
            raise unittest.SkipTest(f"optional dependency missing for openai_service import: {exc}")

        config = {
            'reply_msg_type': 'CHAT',
            'reply_from': 'chatbot-user',
            'reply_to': 'sender-user',
        }
        msg = {
            'msgId': 'mid-openclaw-defer-finish',
            'appId': 1,
            'type': 'CHAT',
            'content': 'hello',
            'from': {'uid': 'sender-user'},
            'to': {'uid': 'chatbot-user'},
            'ext': '',
        }

        def defer_to_openclaw(config_in, msg_in, retry_times):
            config_in['defer_debug_finish_to_openclaw'] = True
            return ''

        with (
            mock.patch.object(m, 'maybe_sync_to_openclaw'),
            mock.patch.object(m, 'init_chatbot_config'),
            mock.patch.object(m, 'maybe_reply_message_read_ack'),
            mock.patch.object(m, 'maybe_transcription_audio_msg'),
            mock.patch.object(m, 'maybe_save_image_msg'),
            mock.patch.object(m, 'maybe_add_history'),
            mock.patch.object(m, 'handle_chat_message_try', side_effect=defer_to_openclaw),
            mock.patch.object(m, 'add_debug_message') as mocked_debug,
            mock.patch.object(m, 'replyMessageAsync'),
        ):
            result = m.handle_chat_message(config, msg)

        self.assertIsNone(result)
        mocked_debug.assert_not_called()

    def test_add_debug_message_remembers_request_stream_with_target(self):
        try:
            m = importlib.import_module('openai_service')
        except ModuleNotFoundError as exc:
            raise unittest.SkipTest(f"optional dependency missing for openai_service import: {exc}")

        config = {
            'enable_debug_message': True,
            'status_bar': True,
            'app_id': 'app-id',
            'reply_msg_type': 'GROUPCHAT',
            'reply_from': 'openclaw-user',
            'reply_to': 'group-42',
            'request_msg_id': 'request-1',
        }

        with (
            mock.patch.object(m.lanying_im_api, 'send_message_sync', return_value=777, create=True),
            mock.patch.object(m.lanying_openclaw, 'remember_request_debug_stream_state', create=True) as remember,
        ):
            m.add_debug_message(config, "处理开始")

        remember.assert_called_once()
        self.assertEqual(remember.call_args.args[:4], ('request-1', 777, 1, '[蓝莺AI] 处理开始'))
        self.assertEqual(remember.call_args.kwargs['app_id'], 'app-id')
        self.assertEqual(remember.call_args.kwargs['target_kind'], 'group')
        self.assertEqual(remember.call_args.kwargs['target_id'], 'group-42')
        self.assertEqual(remember.call_args.kwargs['target_sender_id'], 'openclaw-user')

    def test_build_openclaw_reply_ext_contains_sync_context(self):
        try:
            m = importlib.import_module('openai_service')
        except ModuleNotFoundError as exc:
            raise unittest.SkipTest(f"optional dependency missing for openai_service import: {exc}")

        msg = {
            'msgId': 'mid-1',
            'ext': '{"openclaw":{"type":"session_message_sync","session":"agent:main:clawchat:direct:u1","source":"control_ui_user","role":"user","message_id":"evt-1"}}'
        }
        out = m.build_openclaw_reply_ext(msg)
        self.assertEqual(out['openclaw']['type'], 'session_sync_delivery')
        self.assertEqual(out['openclaw']['session'], 'agent:main:clawchat:direct:u1')
        self.assertEqual(out['openclaw']['source'], 'control_ui_reply')
        self.assertEqual(out['openclaw']['role'], 'assistant')
        self.assertEqual(out['openclaw']['request_source'], 'control_ui_user')
        self.assertEqual(out['openclaw']['request_role'], 'user')
        self.assertEqual(out['openclaw']['request_message_id'], 'evt-1')
        self.assertNotIn('trigger_msg_id', out['openclaw'])
        self.assertNotIn('request_msg_id', out['openclaw'])

    def test_build_openclaw_reply_ext_reads_nested_role_from_session_transcript_observed(self):
        try:
            m = importlib.import_module('openai_service')
        except ModuleNotFoundError as exc:
            raise unittest.SkipTest(f"optional dependency missing for openai_service import: {exc}")

        msg = {
            'msgId': 'mid-2',
            'ext': json.dumps({
                'openclaw': {
                    'type': 'session_transcript_observed',
                    'session': 'agent:main:clawchat:direct:u1',
                    'source': 'control_ui_user',
                    'message_id': 'evt-2',
                    'trigger_msg_id': 'trigger-im-2',
                    'message': {
                        'role': 'user',
                        'content': 'hello',
                    },
                }
            })
        }
        out = m.build_openclaw_reply_ext(msg)
        self.assertEqual(out['openclaw']['type'], 'session_sync_delivery')
        self.assertEqual(out['openclaw']['request_source'], 'control_ui_user')
        self.assertEqual(out['openclaw']['request_role'], 'user')
        self.assertEqual(out['openclaw']['request_message_id'], 'evt-2')
        self.assertEqual(out['openclaw']['trigger_msg_id'], 'trigger-im-2')
        self.assertEqual(out['openclaw']['request_msg_id'], 'trigger-im-2')

    def test_build_openclaw_reply_ext_does_not_treat_reply_as_request_context(self):
        try:
            m = importlib.import_module('openai_service')
        except ModuleNotFoundError as exc:
            raise unittest.SkipTest(f"optional dependency missing for openai_service import: {exc}")

        msg = {
            'msgId': 'mid-reply',
            'ext': json.dumps({
                'openclaw': {
                    'type': 'session_sync_delivery',
                    'session': 'agent:main:clawchat:direct:u1',
                    'source': 'control_ui_reply',
                    'role': 'assistant',
                    'message_id': 'router_reply_123_1',
                    'visible_delivery_owner': 'plugin',
                },
                'ai': {
                    'ai_generate': False,
                }
            })
        }
        out = m.build_openclaw_reply_ext(msg)
        self.assertEqual(out['openclaw']['source'], 'control_ui_reply')
        self.assertEqual(out['openclaw']['role'], 'assistant')
        self.assertEqual(out['openclaw']['visible_delivery_owner'], 'plugin')
        self.assertNotIn('request_source', out['openclaw'])
        self.assertNotIn('request_role', out['openclaw'])
        self.assertNotIn('request_message_id', out['openclaw'])
        self.assertNotIn('request_msg_id', out['openclaw'])
        self.assertEqual(out['ai']['ai_generate'], False)

    def test_append_message_keeps_instructions_and_drops_complete_old_turn(self):
        try:
            m = importlib.import_module('openai_service')
        except ModuleNotFoundError as exc:
            raise unittest.SkipTest(f"optional dependency missing for openai_service import: {exc}")
        preset = {
            'model': 'gpt-5-mini',
            'max_completion_tokens': 20,
            'messages': [
                {'role': 'developer', 'content': 'policy'},
                {'role': 'user', 'content': 'u1'},
                {'role': 'assistant', 'content': 'a1'},
                {'role': 'user', 'content': 'u2'},
            ]
        }
        model_config = {'model': 'gpt-5-mini', 'vendor': 'openai', 'token_limit': 170}
        message = {'role': 'tool', 'content': 'tool reply'}

        with mock.patch.object(m, 'calcMessagesTokens', side_effect=lambda _a, msgs, *_args: len(msgs) * 20 + 2), \
             mock.patch.object(m, 'calcMessageTokens', side_effect=lambda *args, **kwargs: 20), \
             mock.patch.object(m.lanying_embedding, 'calc_functions_tokens', return_value=0):
            out = m.append_message('app', preset, model_config, message)

        self.assertEqual([item['role'] for item in out['messages']],
                         ['developer', 'user', 'tool'])
        self.assertEqual(out['messages'][1]['content'], 'u2')

    def test_large_tool_result_history_uses_same_truncated_content_as_request(self):
        m = importlib.import_module('openai_service')
        model_config = {'model': 'model', 'vendor': 'openai', 'token_limit': 1000}
        preset = {'model': 'model', 'max_tokens': 100, 'messages': [
            {'role': 'system', 'content': 'policy'},
            {'role': 'user', 'content': 'query'},
        ]}
        tool_call = {'id': 'call-1', 'type': 'function',
                     'function': {'name': 'query', 'arguments': '{}'}}
        function_response = {'result': 'ok', 'data': 'x' * 10000}
        function_messages = []
        encoding = mock.Mock()
        encoding.encode.side_effect = lambda text, **_kwargs: list(text)
        with (
            mock.patch.object(m.lanying_vendor, 'encoding_for_model',
                              return_value=encoding, create=True),
            mock.patch.object(m, 'maybe_transform_preset_to_vision_preset',
                              side_effect=lambda _c, _a, _m, p: p),
            mock.patch.object(m, 'chat_or_force_function_call',
                              return_value={'result': 'ok', 'reply': 'answer'}) as chat,
        ):
            m._append_function_result_and_continue(
                'app', {}, tool_call, 'call-1', preset, model_config,
                'openai', {}, function_messages, function_response, True)
            sent = chat.call_args.args[-1]['messages'][-1]
            self.assertLess(len(sent['content']), 1000)
            self.assertIs(sent, function_messages[-1])
            self.assertEqual(sent['content'], function_messages[-1]['content'])
            # Persist/reload as JSON, just like chat history, not by shared identity.
            history = json.loads(json.dumps({
                'user': 'query', 'assistant': 'answer',
                'function_messages': function_messages,
            }))
            with mock.patch.object(m, 'reversed_history_generator',
                                   return_value=iter([history])):
                result = m.loadHistory(
                    {'history_msg_size_max': 1024}, 'app', None, 'key',
                    'follow up', [{'role': 'system', 'content': 'policy'}],
                    1, {'model': 'model', 'max_tokens': 100}, {}, model_config, 'openai')
            self.assertEqual('ok', result['result'])
            loaded = list(result['data'])
            self.assertEqual(['user', 'assistant', 'tool', 'assistant'],
                             [message['role'] for message in loaded])
            self.assertEqual(sent['content'], loaded[2]['content'])
        # Only the model/history message is shortened, not the business result.
        self.assertEqual('x' * 10000, function_response['data'])
        self.assertEqual('{}', tool_call['function']['arguments'])

    def test_batch_and_single_counters_include_tool_call_arguments(self):
        m = importlib.import_module('openai_service')
        encoding = mock.Mock()
        encoding.encode.side_effect = lambda text, **_kwargs: list(text)
        with mock.patch.object(m.lanying_vendor, 'encoding_for_model',
                               return_value=encoding, create=True):
            counts = []
            for size in (10, 10000):
                message = {'role': 'assistant', 'content': None, 'tool_calls': [
                    {'id': 'call-1', 'type': 'function',
                     'function': {'name': 'search', 'arguments': 'x' * size}}]}
                single = m.calcMessageTokens('app', message, 'model', 'vendor')
                batch = m.calcMessagesTokens('app', [message], 'model', 'vendor')
                self.assertEqual(single + 2, batch)
                counts.append(batch)
            self.assertEqual(9990, counts[1] - counts[0])

    def test_final_tools_reduce_chat_and_group_history_budget(self):
        m = importlib.import_module('openai_service')
        functions = [{'name': 'query', 'parameters': {'type': 'object'}}]
        with (
            mock.patch.object(m, 'calcMessagesTokens', return_value=20),
            mock.patch.object(m, 'calcMessageTokens', return_value=100),
            mock.patch.object(m.lanying_embedding, 'calc_functions_tokens',
                              side_effect=lambda fs, *_args: 600 if fs else 0) as counter,
            mock.patch.object(m, 'reversed_history_generator',
                              side_effect=lambda _: iter([{'user': 'old', 'assistant': 'answer'}])),
            mock.patch.object(m, 'reversed_group_history_generator',
                              side_effect=lambda _: iter([{'from': '100', 'content': 'old'}])),
        ):
            for loader in (m.loadHistory, m.loadGroupHistory):
                for fs, expected_history in (([], True), (functions, False)):
                    result = loader(
                        {'send_from': '100', 'reply_from': '101'}, 'app', None,
                        'key', 'hello', [], 1, {'model': 'model', 'max_tokens': 100,
                                              'functions': fs},
                        {}, {'token_limit': 1000}, 'vendor')
                    self.assertEqual('ok', result['result'])
                    self.assertEqual(expected_history, bool(list(result['data'])))
            self.assertEqual(counter.call_args.args, (functions, 'model', 'vendor', 'app'))

    def test_skills_are_loaded_before_retrieval_and_final_tools_before_history(self):
        m = importlib.import_module('openai_service')
        system = {'name': 'system_tool', 'priority': 1}
        skill = {'name': 'skill_tool', 'priority': 5}
        plugin = types.SimpleNamespace(
            function='{"name":"plugin_tool","parameters":{}}',
            block_id='block', doc_id='doc', owner_app_id='app', vector_score=0)
        events = []

        def load_skills(_app, _config, messages, functions):
            events.append('skills')
            messages.append({'role': 'system', 'content': 'skill instructions'})
            functions.append(skill)
            return messages, functions

        def retrieve(*args):
            events.append('retrieval')
            # Input budget minus 42 message tokens, enabled tools and 512 reserved for history.
            self.assertEqual(2899 if supports_tools else 3099, args[-1])
            return [plugin]

        def history(*args):
            events.append('history')
            self.assertEqual('question with metadata', args[4])
            self.assertIn('skill instructions', [msg['content'] for msg in args[5]])
            self.assertEqual({'system_tool', 'skill_tool', 'plugin_tool'},
                             {f['name'] for f in args[7]['functions']})
            return {'result': 'error', 'code': 'test-stop'}

        materials = types.ModuleType('lanying_seenical_materials')
        materials.retrieval_scope = lambda *_args: None
        with ExitStack() as stack:
            stack.enter_context(mock.patch.dict(sys.modules, {'lanying_seenical_materials': materials}))
            for name, replacement in {
                'check_message_limit': lambda *_args: {'result': 'ok', 'api_key_type': 'share'},
                'get_preset_auth_info': lambda *_args: {},
                'get_system_functions': lambda *_args: [system],
                'make_metadata_from_msg': lambda *_args: {},
                'format_content_and_metadata': lambda *_args: ('question with metadata', {}),
                'get_embedding_info': lambda *_args: {},
                'set_embedding_info': lambda *_args: None,
                'calc_embedding_query_text': lambda *_args: 'query',
                'multi_embedding_search': retrieve,
                'add_debug_message': lambda *_args, **_kwargs: None,
                'loadHistory': history,
                'loadGroupHistory': history,
            }.items():
                stack.enter_context(mock.patch.object(m, name, side_effect=replacement))
            for module, name, replacement in [
                (m.lanying_vendor, 'prepare_chat', lambda *_args: {}),
                (m.lanying_redis, 'get_redis_connection', lambda: mock.Mock()),
                (m.lanying_embedding, 'get_preset_embedding_infos', lambda *_args: [{'embedding_name': 'kb'}]),
                (m.lanying_embedding, 'parse_segment_id_int_value', lambda *_args: 0),
                (m.lanying_embedding, 'calc_functions_tokens', lambda fs, *_args: len(fs) * 100),
                (m.lanying_ai_plugin, 'get_preset_function_embeddings', lambda *_args: []),
                (m.lanying_ai_plugin, 'remove_function_parameters_without_function_call_reference',
                 lambda _app, function, _doc: function),
                (m.lanying_agent_tools, 'apply_active_skills', load_skills),
                (m.lanying_agent_tools, 'filter_supported_client_functions', lambda _app, _config, fs: fs),
            ]:
                stack.enter_context(mock.patch.object(module, name, side_effect=replacement, create=True))
            for msg_type, supports_tools in (('CHAT', True), ('GROUPCHAT', True),
                                             ('CHAT', False), ('GROUPCHAT', False)):
                events.clear()
                image_url = 'https://example.test/private?sig=offline-secret'
                image_message = {'role': 'user', 'content': [{'type': 'image_url', 'image_url': {'url': image_url}}]}
                encoding = mock.Mock()
                encoding.encode.return_value = [1]
                with (mock.patch.object(m, 'message_encoding', return_value=encoding) as tokenizer,
                      mock.patch.object(m.lanying_image, 'calculate_tokens', return_value=17) as image_count,
                      mock.patch.object(m.time, 'perf_counter', side_effect=[1, 1.125, 1.625, 1.875]),
                      self.assertLogs(level='INFO') as logs):
                    result = m.handle_chat_message_with_config(
                        {'from_user_id': '1', 'to_user_id': '2'},
                        {'token_limit': 4000, 'function_call': supports_tools}, 'openai',
                        {'appId': 'app', 'content': 'question', 'type': msg_type, 'msgId': 'timing-test'},
                        {'model': 'model', 'max_tokens': 100, 'messages': [image_message]}, {}, {}, 'default', {}, 0)
                tokenizer.assert_called_once_with('app', 'openai', 'model')
                image_count.assert_called_once_with(image_url, 'auto')
                self.assertEqual(7, encoding.encode.call_count)
                timing = [r.getMessage() for r in logs.records if r.getMessage().startswith('embedding_token_limit |')]
                self.assertEqual([
                    f'embedding_token_limit | model:model, embedding_token_limit:{2899 if supports_tools else 3099}, '
                    f'msg_id:timing-test, pid:{m.os.getpid()}, query_ms:125.0, tokenizer_ms:500.0, '
                    'count_ms:250.0, total_ms:875.0'], timing)
                self.assertEqual('test-stop', result['code'])
                self.assertEqual(['skills', 'retrieval', 'history'], events)

    def test_loop_facts_take_priority_over_old_knowledge_only_for_the_verified_run(self):
        m = importlib.import_module('openai_service')
        kb = {'embedding_name': 'kb', 'embedding_content': '请严格按照下面的知识回答我之后的所有问题:'}
        doc = types.SimpleNamespace(block_id='old', text='团队版月付 199 元', tags={}, vector_score=0)
        materials = types.SimpleNamespace(retrieval_scope=mock.Mock(return_value=None),
                                          message_ext=lambda msg: json.loads(msg['ext']))
        with ExitStack() as stack:
            def stub(module, name, **kwargs):
                return stack.enter_context(mock.patch.object(module, name, create=True, **kwargs))

            stack.enter_context(mock.patch.dict(sys.modules, {'lanying_seenical_materials': materials}))
            stub(m, 'check_message_limit', return_value={'result': 'ok', 'api_key_type': 'share'})
            stub(m, 'get_preset_auth_info', return_value={})
            stub(m, 'get_system_functions', return_value=[])
            stub(m.lanying_vendor, 'prepare_chat', return_value={})
            stub(m.lanying_redis, 'get_redis_connection')
            stub(m.lanying_agent_tools, 'apply_active_skills', side_effect=lambda a, c, ms, fs: (ms, fs))
            stub(m.lanying_agent_tools, 'filter_supported_client_functions', side_effect=lambda a, c, fs: fs)
            stub(m.lanying_ai_plugin, 'get_preset_function_embeddings', return_value=[])
            stub(m.lanying_embedding, 'get_preset_embedding_infos', return_value=[kb])
            stub(m.lanying_embedding, 'parse_segment_id_int_value', return_value=1)
            stub(m, 'get_embedding_info', return_value={})
            stub(m, 'set_embedding_info')
            stub(m, 'add_debug_message')
            stub(m, 'calc_embedding_query_text', return_value='团队版')
            stub(m, 'message_encoding', return_value=types.SimpleNamespace(encode=lambda s, **kw: list(s)))
            stub(m, 'multi_embedding_search', return_value=[doc])
            stub(m, 'loadHistory', return_value={'result': 'ok', 'data': []})
            build = stub(m, 'build_chat_prompt', side_effect=StopIteration)

            def messages(ext, *, writing_event=False):
                msg = {'appId': 'app', 'type': 'CHAT', 'ext': json.dumps(ext),
                       'content': '青栎盘点单 QL-7319' if writing_event else '三个工作区多少钱？站点本体 facts：团队版月付 229 元'}
                with self.assertRaises(StopIteration):
                    m.handle_chat_message_with_config(
                        {'from_user_id': '1', 'to_user_id': '2'}, {'token_limit': 10000}, 'openai', msg,
                        {'model': 'model', 'max_tokens': 100}, {}, {}, 'paige', {}, 0, writing_event=writing_event)
                return build.call_args.args[3]

            run = {'seenical_task_run_id': 'run'}
            flag = {'seenical_ontology_facts': True}
            for ext in ({}, run, flag):
                ordinary = messages(ext)
                self.assertEqual(['system', 'user'], [msg['role'] for msg in ordinary])
                self.assertIn(kb['embedding_content'], ordinary[0]['content'])
            policy, background, task = messages({**run, **flag})
            self.assertEqual('system', policy['role'])
            self.assertIn('以任务中站点本体的 facts 为准', policy['content'])
            self.assertNotIn('199', policy['content'])
            self.assertEqual('user', background['role'])
            self.assertIn('199 元', background['content'])
            self.assertNotIn(kb['embedding_content'], background['content'])
            self.assertIn('229 元', task['content'])
            self.assertIn('缺少依据', policy['content'])
            for ext in (run, {**run, **flag}):
                event, background, task = messages(ext, writing_event=True)
                self.assertEqual('system', event['role'])
                self.assertIn('由触发资料 source 确定', event['content'])
                self.assertIn('触发资料明确给出的价格', event['content'])
                self.assertIn('仅采用适用的本体 facts', event['content'])
                self.assertIn('不从检索结果补价', event['content'])
                self.assertIn('199 元', background['content'])
                self.assertNotIn('以任务中站点本体的 facts 为准', event['content'])
                self.assertEqual('user', background['role'])
                self.assertIn('仅供补充背景', background['content'])
                self.assertIn('QL-7319', task['content'])
            default = kb['embedding_content']
            for instruction in (default + ' ', '', '注明资料出处'):
                with self.subTest(instruction=instruction):
                    kb['embedding_content'] = instruction
                    _, background, _ = messages({**run, **flag})
                    self.assertEqual('user', background['role'])
                    self.assertIn('199 元', background['content'])
                    self.assertNotIn(default, background['content'])
                    if instruction == '注明资料出处':
                        self.assertIn(instruction, background['content'])
                        event_background = messages(run, writing_event=True)[1]['content']
                        self.assertIn('不与本次触发资料冲突', event_background)
                        self.assertIn(instruction, event_background)
                    legacy = messages(run)[0]
                    self.assertEqual('system', legacy['role'])
                    self.assertTrue(legacy['content'].startswith(instruction + '\n\n'))
            materials.retrieval_scope.side_effect = ValueError('invalid run')
            with self.assertRaisesRegex(ValueError, 'invalid run'):
                messages({**run, **flag})

    def test_final_guard_checks_tools_but_does_not_send_margin_to_vendor(self):
        m = importlib.import_module('openai_service')
        with (
            mock.patch.object(m.lanying_vendor, 'get_chat_model_config',
                              return_value={'token_limit': 1000}, create=True),
            mock.patch.object(m.lanying_vendor, 'chat',
                              return_value={'result': 'ok', 'reply': 'ok'}, create=True) as chat,
            mock.patch.object(m, 'calcMessagesTokens', return_value=100),
            mock.patch.object(m.lanying_embedding, 'calc_functions_tokens', return_value=800) as tools,
            mock.patch.object(m.lanying_config, 'get_message_too_long',
                              return_value='too long', create=True),
        ):
            preset = {'model': 'model', 'max_tokens': 100, 'messages': [],
                      'functions': [{'name': 'query'}]}
            result = m.chat_or_force_function_call('app', {}, 'vendor', {}, preset)
            self.assertEqual('message_too_long', result['code'])
            chat.assert_not_called()
            tools.return_value = 300
            result = m.chat_or_force_function_call('app', {}, 'vendor', {}, preset)
            self.assertEqual('ok', result['result'])
            self.assertEqual(preset, chat.call_args.args[3])

    def test_chat_and_group_return_tool_continuation_budget_error(self):
        m = importlib.import_module('openai_service')
        model_config = {'token_limit': 1000, 'vendor': 'openai'}
        initial = {'result': 'ok', 'reply': '', 'tool_calls': [{
            'id': 'call-1', 'type': 'function',
            'function': {'name': 'query', 'arguments': '{}'}}]}
        materials = types.ModuleType('lanying_seenical_materials')
        materials.retrieval_scope = lambda *_args: None

        def continue_tool(app_id, config, _call, preset, *_args, **_kwargs):
            return m.chat_or_force_function_call(app_id, config, 'openai', {}, preset)

        with ExitStack() as stack:
            stack.enter_context(mock.patch.dict(sys.modules, {'lanying_seenical_materials': materials}))
            for name, replacement in {
                'check_message_limit': lambda *_args: {'result': 'ok', 'api_key_type': 'share'},
                'get_preset_auth_info': lambda *_args: {},
                'get_system_functions': lambda *_args: [{'name': 'query'}],
                'make_metadata_from_msg': lambda *_args: {},
                'format_content_and_metadata': lambda *_args: ('question', {}),
                'calcMessagesTokens': lambda *_args: 900,
                'add_debug_message': lambda *_args, **_kwargs: None,
                'add_message_statistic': lambda *_args: None,
                'build_openclaw_reply_ext': lambda *_args: {},
                'loadHistory': lambda *_args: {'result': 'ok', 'data': []},
                'loadGroupHistory': lambda *_args: {'result': 'ok', 'data': []},
                'invoke_chat_model': lambda *args: m.ModelResponse(dict(initial), args[-1].preset, None),
                'handle_function_call': continue_tool,
            }.items():
                stack.enter_context(mock.patch.object(m, name, side_effect=replacement))
            for module, name, replacement in [
                (m.lanying_vendor, 'prepare_chat', lambda *_args: {}),
                (m.lanying_vendor, 'get_chat_model_config', lambda *_args: model_config),
                (m.lanying_config, 'get_message_too_long', lambda *_args: 'too long'),
                (m.lanying_redis, 'get_redis_connection', lambda: mock.Mock()),
                (m.lanying_embedding, 'get_preset_embedding_infos', lambda *_args: []),
                (m.lanying_embedding, 'calc_functions_tokens', lambda *_args: 10),
                (m.lanying_ai_plugin, 'get_preset_function_embeddings', lambda *_args: []),
                (m.lanying_agent_tools, 'apply_active_skills', lambda _a, _c, ms, fs: (ms, fs)),
                (m.lanying_agent_tools, 'filter_supported_client_functions', lambda _a, _c, fs: fs),
            ]:
                stack.enter_context(mock.patch.object(module, name, side_effect=replacement, create=True))
            build_reply = stack.enter_context(mock.patch.object(m, 'build_reply_result'))
            save_history = stack.enter_context(mock.patch.object(m, 'addHistory'))
            save_group = stack.enter_context(mock.patch.object(m.group_history_repository, 'save_pending_reply'))
            vendor_call = stack.enter_context(mock.patch.object(m.lanying_vendor, 'chat', create=True))
            for msg_type in ('CHAT', 'GROUPCHAT'):
                with self.subTest(msg_type=msg_type):
                    result = m.handle_chat_message_with_config(
                        {'from_user_id': '1', 'to_user_id': '2', 'send_from': '1'},
                        model_config, 'openai',
                        {'appId': 'app', 'content': 'question', 'type': msg_type},
                        {'model': 'model', 'max_tokens': 100}, {}, {}, 'default', {}, 0)
                    self.assertEqual({'result': 'error', 'code': 'message_too_long',
                                      'msg': 'too long'}, result)
            build_reply.assert_not_called()
            save_history.assert_not_called()
            save_group.assert_not_called()
            vendor_call.assert_not_called()

    def test_plan_list_then_create_preserves_conversation_and_article_languages(self):
        m = importlib.import_module('openai_service')
        tools = m.lanying_agent_tools
        client = {'client_instance_id': 'tab', 'seenical_session_id': 'primary:bot'}
        args = {'name': 'Wiki', 'prompt': '产品介绍', 'article_language': 'ja'}
        with ExitStack() as stack:
            def stub(module, name, **kwargs):
                return stack.enter_context(mock.patch.object(module, name, create=True, **kwargs))

            stub(tools, 'dynamic_tool', return_value=None)
            create = dict(tools.registry_function('seenical.plan.create'), seenical_builtin_tool=True)
            request = {
                'app_id': 'app', 'request_id': 'list', 'chatbot_id': 'bot', 'tool_id': 'seenical.plan.list',
                'workspace_context': {'content_language': 'zh-hans'},
                'tool_call': {'id': 'list-call'},
                'continuation': {'config': {'chatbot_id': 'bot', 'seenical_client_context': client},
                                 'preset': {'model': 'model', 'functions': [create]}},
            }
            next_call = {'id': 'create-call', 'type': 'function',
                         'function': {'name': create['name'], 'arguments': json.dumps(args)}}
            stub(m, 'invoke_chat_model', return_value=m.ModelResponse({'tool_calls': [next_call]}, {}, None))
            stub(m, 'check_message_deduct_failed', return_value={'result': 'ok'})
            stub(m, 'check_message_limit', return_value={'result': 'ok'})
            stub(m, 'get_preset_auth_info', return_value={})
            stub(m.lanying_vendor, 'get_chat_model_config', return_value={'token_limit': 1000})
            stub(m.lanying_vendor, 'prepare_chat', return_value={})
            stub(m.lanying_chatbot, 'get_chatbot', return_value={})
            stub(m.lanying_ai_plugin, 'fill_function_info', side_effect=lambda app, fn, *_: fn)
            stub(m, 'append_message')
            stub(m, 'add_message_statistic')
            stub(m, 'add_debug_message')
            stub(m, 'replyMessageAsync')
            stub(tools, 'record_resume_status')
            stub(tools, 'find_capability', return_value=dict(client, actor_subject_id='user'))
            stub(tools, '_active_skill_authorizations', return_value=[{'skill_id': 'seenical-api'}])
            stub(tools, '_audit')
            save = stub(tools, '_store_request')

            m.resume_client_tool_request(request, {'ok': True, 'data': {'list': []}})

            save.assert_called_once()
            card = save.call_args.args[0]
            self.assertEqual('seenical.plan.create', card['tool_id'])
            self.assertEqual('zh-hans', card['workspace_context'].get('content_language'))
            self.assertEqual('ja', card['arguments']['article_language'])

    def test_client_tool_resume_records_continuation_error_not_success(self):
        m = importlib.import_module('openai_service')
        error = {'result': 'error', 'code': 'message_too_long', 'msg': 'too long'}
        request = {
            'app_id': 'app', 'request_id': 'request-1', 'chatbot_id': 'bot',
            'tool_call': {'id': 'call-1'},
            'continuation': {
                'config': {'reply_msg_type': 'CHAT'},
                'preset': {'model': 'model', 'max_tokens': 100},
            },
        }
        with ExitStack() as stack:
            for name, value in {
                'check_message_deduct_failed': {'result': 'ok'},
                'check_message_limit': {'result': 'ok', 'api_key_type': 'share'},
                'get_preset_auth_info': {},
                'append_message': None,
                'invoke_chat_model': m.ModelResponse({'result': 'ok', 'reply': ''}, {}, None),
                'run_chat_tools': m.ToolRunResult(error, {'ai': {}}, 0, False, 0, [], []),
            }.items():
                stack.enter_context(mock.patch.object(m, name, return_value=value))
            for module, name, value in [
                (m.lanying_config, 'get_lanying_connector', {}),
                (m.lanying_chatbot, 'get_chatbot', {}),
                (m.lanying_vendor, 'get_chat_model_config', {'token_limit': 1000}),
                (m.lanying_vendor, 'prepare_chat', {}),
            ]:
                stack.enter_context(mock.patch.object(module, name, return_value=value, create=True))
            status = stack.enter_context(mock.patch.object(m.lanying_agent_tools, 'record_resume_status'))
            build_reply = stack.enter_context(mock.patch.object(m, 'build_reply_result'))
            send = stack.enter_context(mock.patch.object(m, 'replyMessageAsync'))
            save_history = stack.enter_context(mock.patch.object(m, 'addHistory'))
            m.resume_client_tool_request(request, {'result': 'ok'})
            self.assertEqual([
                mock.call('app', 'request-1', 'running'),
                mock.call('app', 'request-1', 'failed', 'too long'),
            ], status.call_args_list)
            build_reply.assert_not_called()
            save_history.assert_not_called()
            send.assert_called_once()
            self.assertEqual('error', send.call_args.args[2]['ai']['result'])
            self.assertEqual('request-1', send.call_args.args[2]['seenical_tool_request']['request_id'])

    def test_client_tool_resume_recovers_requested_model_for_formatting_and_billing(self):
        m = importlib.import_module('openai_service')
        request = {'app_id': 'app', 'request_id': 'req', 'chatbot_id': 'bot',
                   'continuation': {'vendor': 'openai', 'model': 'gpt-6-luna',
                                    'preset': {'model': 'gpt-4', 'messages': [], 'max_tokens': 128}}}
        cfg = {'model': 'gpt-6-luna', 'requested_model': 'gpt-4', 'token_limit': 10000}
        with ExitStack() as stack:
            def stub(obj, key, value=None):
                return stack.enter_context(mock.patch.object(obj, key, return_value=value, create=True))

            stub(m.lanying_config, 'get_lanying_connector', {})
            stub(m.lanying_chatbot, 'get_chatbot', {})
            stub(m.lanying_agent_tools, 'record_resume_status')
            lookup = stub(m.lanying_vendor, 'get_chat_model_config', cfg)
            stub(m.lanying_vendor, 'prepare_chat', {})
            stub(m, 'check_message_deduct_failed', {'result': 'ok'})
            stub(m, 'check_message_limit', {'result': 'ok'})
            stub(m, 'get_preset_auth_info', {})
            stub(m, 'append_message')
            dispatch = stub(m, 'invoke_chat_model', m.ModelResponse({}, {}, None))
            tools = stub(m, 'run_chat_tools', m.ToolRunResult({'deferred_client_tool': True}, {}, 0, False, 0, [], []))
            m.resume_client_tool_request(request, {'result': 'ok'})
            lookup.assert_called_once_with('app', 'openai', 'gpt-4')
            self.assertIs(cfg, dispatch.call_args.args[4])
            self.assertIs(cfg, tools.call_args.args[4])

    def test_client_tool_empty_summary_uses_outcome_to_choose_notice(self):
        m = importlib.import_module('openai_service')
        request = {'app_id': 'app', 'request_id': 'req', 'tool_name': '创建生成计划',
                   'continuation': {'config': {'reply_msg_type': 'CHAT'}, 'preset': {'model': 'model'}}}
        empty = {'result': 'ok', 'reply': ''}
        with ExitStack() as stack:
            def stub(obj, name, value=None):
                return stack.enter_context(mock.patch.object(obj, name, return_value=value, create=True))

            stub(m.lanying_config, 'get_lanying_connector', {})
            stub(m.lanying_config, 'get_message_404', '配置的异常回复')
            stub(m.lanying_vendor, 'async_send_message_with_filter')
            stub(m.lanying_vendor, 'get_chat_model_config', {'token_limit': 1000})
            stub(m.lanying_vendor, 'prepare_chat', {})
            stub(m.lanying_chatbot, 'get_chatbot', {})
            stub(m.lanying_redis, 'get_redis_connection')
            status = stub(m.lanying_agent_tools, 'record_resume_status')
            stub(m, 'check_message_deduct_failed', {'result': 'ok'})
            stub(m, 'check_message_limit', {'result': 'ok'})
            stub(m, 'get_preset_auth_info', {})
            stub(m, 'append_message')
            stub(m, 'invoke_chat_model', m.ModelResponse(empty, {}, None))
            stub(m, 'run_chat_tools', m.ToolRunResult(empty, {'ai': {}}, 0, False, 0, [], []))
            history = stub(m, 'addHistory')
            send = stub(m, 'send_final_im_reply')
            for risk, result, expected in [('write', 'ok', '创建生成计划已完成。'),
                                           ('write', 'error', '配置的异常回复'), ('read', 'ok', '配置的异常回复')]:
                with self.subTest(risk=risk, result=result):
                    m.resume_client_tool_request(dict(request, risk=risk), {'result': result})
                    send.assert_called_once()
                    self.assertEqual(expected, send.call_args.args[1])
                    self.assertEqual('', history.call_args.args[-1]['assistant'])
                    status.assert_called_with('app', 'req', 'completed')
                    send.reset_mock()

    def test_unknown_azure_deployment_bills_short_reply_using_baseline_encoding(self):
        m = importlib.import_module('openai_service')
        model = 'team-vision-deployment'
        cfg = {'model': model, 'vendor': 'azure', 'type': 'chat', 'token_limit': 40000,
               'api_key_type': 'share', 'quota': 1}
        preset = {'model': model, 'messages': [{'role': 'user', 'content': '你好'}]}
        with ExitStack() as stack:
            stack.enter_context(mock.patch.object(m.lanying_vendor, 'encoding_for_model',
                side_effect=KeyError(model), create=True))
            baseline = types.SimpleNamespace(encode=lambda text, **kw: list(text))
            fallback = stack.enter_context(mock.patch.object(m.tiktoken, 'get_encoding', return_value=baseline))
            stack.enter_context(mock.patch.object(m.lanying_vendor, 'get_chat_model_config', return_value=cfg, create=True))
            stack.enter_context(mock.patch.object(m.lanying_vendor, 'chat', create=True,
                return_value={'result': 'ok', 'reply': '收到'}))
            result = m.chat_or_force_function_call('app', {}, 'azure', {}, preset)
            self.assertEqual({'prompt_tokens': 12, 'completion_tokens': 15, 'total_tokens': 27}, result['usage'])
            fallback.assert_called_with('cl100k_base')
            stack.enter_context(mock.patch.object(m.lanying_redis, 'get_redis_connection', return_value=mock.Mock(), create=True))
            ledger = stack.enter_context(mock.patch.object(m, '_record_quota_statistics', return_value=False))
            m.add_message_statistic('app', {'product_id': 1}, preset, result, cfg)
            self.assertEqual(1, ledger.call_args.args[3])
            self.assertEqual(27, ledger.call_args.args[5]['total_tokens'])

    def test_embedding_fallback_bills_token_ids_and_text_batches(self):
        m = importlib.import_module('openai_service')
        cfg = {'type': 'embedding', 'vendor': 'openai', 'quota': 1, 'api_key_type': 'share'}
        for inputs, tokens, text_bytes in (([42] * 2048, 2048, 0), ([[1, 2], [3]], 3, 0),
                                          ('你好', 2, 6), (['今', '天下雨了'], 5, 15)):
            with self.subTest(tokens=tokens), ExitStack() as stack:
                tokenizer = stack.enter_context(mock.patch.object(m, 'message_encoding'))
                tokenizer.return_value.encode.side_effect = lambda text, **kw: list(text)
                stack.enter_context(mock.patch.object(m.lanying_redis, 'get_redis_connection', return_value=mock.Mock(), create=True))
                ledger = stack.enter_context(mock.patch.object(m, '_record_quota_statistics', return_value=False))
                m.add_message_statistic('app', {'product_id': 1}, {'model': 'embed', 'input': inputs}, {}, cfg)
                self.assertEqual(tokens, ledger.call_args.args[5]['total_tokens'])
                self.assertEqual(text_bytes, ledger.call_args.args[5]['text_size'])
                self.assertEqual(1, ledger.call_args.args[3])
                if not text_bytes:
                    tokenizer.assert_not_called()

    def test_partial_usage_only_estimates_missing_side(self):
        m = importlib.import_module('openai_service')
        cfg = {'model': 'gpt-5-mini', 'vendor': 'openai', 'type': 'chat'}
        preset = {'model': cfg['model'], 'messages': [{'role': 'user', 'content': [
            {'type': 'image_url', 'image_url': {'url': 'https://example.com/offline'}}]}]}
        for reported, expected, input_calls, output_calls in (
                ({'completion_tokens': 0}, (5000, 0, 5000), 1, 0),
                ({'output_tokens': 20}, (5000, 20, 5020), 1, 0),
                ({'input_tokens': 900}, (900, 30, 930), 0, 1),
                ({'prompt_tokens': 0}, (0, 30, 30), 0, 1),
                ({'total_tokens': 930, 'prompt_tokens': 900}, (900, 30, 930), 0, 0),
                ({'total_tokens': 930, 'completion_tokens': 30}, (900, 30, 930), 0, 0),
                ({'total_tokens': 0}, (0, 0, 0), 0, 0)):
            for stream in (False, True):
                with self.subTest(reported=reported, stream=stream), ExitStack() as stack:
                    inputs = stack.enter_context(mock.patch.object(m, 'calcMessagesTokens', return_value=5000))
                    outputs = stack.enter_context(mock.patch.object(m, 'calcMessageTokens', return_value=30))
                    if stream:
                        usage = m.stream_lines_to_response('app', preset, '收到', 'openai', reported)['usage']
                    else:
                        usage = m.build_fallback_usage_for_stat('app', preset, {'usage': reported, 'reply': '收到'}, cfg)
                    self.assertEqual(expected, (usage['prompt_tokens'], usage['completion_tokens'], usage['total_tokens']))
                    self.assertEqual((input_calls, output_calls), (inputs.call_count, outputs.call_count))

    def test_chatbot_logs_selected_reply_once_after_stream_and_on_failure(self):
        m = importlib.import_module('openai_service')
        model = {'model': 'gpt-6-luna', 'type': 'chat', 'token_limit': 40000}
        preset = {'model': 'gpt-5-mini', 'messages': []}
        prompt = m.Prompt(preset, False, {})
        usage = dict(prompt_tokens=10, completion_tokens=2, total_tokens=12)
        for mode in ('stream', 'nonstream', 'partial', 'empty'):
            with self.subTest(mode=mode), ExitStack() as stack:
                def chat(app, vendor, prepared, request, model_config):
                    trace = prepared['chatbot_trace']
                    trace.update(call_id='attempt', vendor=vendor, model=model['model'])
                    response = dict(result='ok', _chatbot_trace=(trace, time.monotonic()), reply='')
                    if mode == 'nonstream':
                        response.update(reply='你好', usage=usage, finish_reason='stop')
                    else:
                        frames = [] if mode == 'empty' else [{'content': '你'}]
                        if mode == 'stream':
                            frames.append(dict(content='好', finish_reason='stop', usage=usage))
                        else:
                            frames.append({'error': {'code': 'limit', 'type': 'quota', 'message': 'retry later private-key'}})
                        from lanying_logging import trace_chat_stream
                        response['reply_generator'] = trace_chat_stream(iter(frames), trace, 'private-key')
                    return response

                stack.enter_context(mock.patch.object(m.lanying_vendor, 'get_chat_model_config', return_value=model, create=True))
                stack.enter_context(mock.patch.object(m.lanying_vendor, 'chat', side_effect=chat, create=True))
                stack.enter_context(mock.patch.object(m, 'calcMessagesTokens', return_value=10))
                stack.enter_context(mock.patch.object(m, 'calcMessageTokens', return_value=1))
                stack.enter_context(mock.patch.object(m, 'add_message_statistic'))
                stack.enter_context(mock.patch.object(m, 'build_openclaw_reply_ext', return_value={}))
                config = {'request_msg_id': 42}
                with self.assertLogs('lanying.ai_io') as logs:
                    result = m.invoke_chat_model('app', config, 'openai', {}, model, prompt)
                    result = m.run_chat_tools('app', config, 'openai', {}, model, prompt,
                                              result, {}, {}, 'share', {}, {})
                record, = [json.loads(r.getMessage()) for r in logs.records]
                self.assertNotIn('_chatbot_trace', result.response)
                self.assertEqual(('42', 42, 'gpt-5-mini', 'gpt-6-luna'), tuple(record[k] for k in
                                 ('request_id', 'message_id', 'requested_model', 'model')))
                self.assertGreaterEqual(record['duration_ms'], 0)
                if mode in ('partial', 'empty'):
                    self.assertEqual('model_error', record['event'])
                    self.assertEqual('你' if mode == 'partial' else '', record['text'])
                    self.assertEqual('stream_error', record['error_type'])
                    self.assertEqual('limit', record['upstream_error_code'])
                    self.assertEqual('quota', record['upstream_error_type'])
                    self.assertEqual('retry later [REDACTED]', record['upstream_error_message'])
                    self.assertNotIn('private-key', str(logs.output))
                    self.assertEqual('stream_error', result.response['code'])
                else:
                    self.assertEqual('model_output', record['event'])
                    self.assertEqual('你好', record['text'])
                    self.assertEqual('stop', record['finish_reason'])
                    self.assertEqual(12, record['usage']['total_tokens'])

    def test_partial_usage_reaches_quota_from_model_response(self):
        m = importlib.import_module('openai_service')
        model = {'model': 'gpt-5-mini', 'type': 'chat', 'vendor': 'openai',
                 'api_key_type': 'share', 'quota': 1, 'token_limit': 40000}
        preset = {'model': model['model'], 'messages': [{'role': 'user', 'content': [
            {'type': 'image_url', 'image_url': {'url': 'https://example.com/offline'}}]}]}
        for stream in (False, True):
            with self.subTest(stream=stream), ExitStack() as stack:
                # The request guard already counted the image. Missing input usage
                # must reuse that estimate; a later reported input count takes precedence.
                count = stack.enter_context(mock.patch.object(m, 'calcMessagesTokens', return_value=5000))
                output = stack.enter_context(mock.patch.object(m, 'calcMessageTokens'))
                response = {'result': 'ok', 'reply': '', 'usage': {'completion_tokens': 20}}
                if stream:
                    response['reply_generator'] = iter([
                        {'usage': {'total_tokens': 3200, 'output_tokens': 0}},
                        {'content': '收到', 'finish_reason': 'stop', 'usage': {'prompt_tokens': None, 'completion_tokens': 4000}},
                    ])
                stack.enter_context(mock.patch.object(m.lanying_vendor, 'get_chat_model_config', return_value=model, create=True))
                stack.enter_context(mock.patch.object(m.lanying_vendor, 'chat', return_value=response, create=True))
                stack.enter_context(mock.patch.object(m.lanying_redis, 'get_redis_connection', return_value=mock.Mock(), create=True))
                ledger = stack.enter_context(mock.patch.object(m, '_record_quota_statistics', return_value=False))
                stack.enter_context(mock.patch.object(m, 'build_openclaw_reply_ext', return_value={}))
                prompt = m.Prompt(preset, False, {})
                result = m.invoke_chat_model('app', {}, 'openai', {}, model, prompt)
                result = m.run_chat_tools('app', {'product_id': 1}, 'openai', {}, model, prompt,
                                          result, {}, {}, 'share', {}, {})
                self.assertEqual(7200 if stream else 5020, result.response['usage']['total_tokens'])
                self.assertEqual(4 if stream else 2, ledger.call_args.args[3])
                self.assertEqual(result.response['usage']['total_tokens'], ledger.call_args.args[5]['total_tokens'])
                count.assert_called_once()
                output.assert_not_called()

    def _mock_api_chat_access(self, stack, m, vendor):
        cfg = {'vendor': vendor, 'type': 'chat', 'quota': 1, 'api_key_type': 'share'}
        stack.enter_context(mock.patch.object(m, 'check_authorization',
            return_value={'result': 'ok', 'app_id': 'app', 'config': {'product_id': 1}}))
        for name in ('check_message_rate', 'check_message_deduct_failed', 'check_message_limit'):
            stack.enter_context(mock.patch.object(m, name, return_value={'result': 'ok', 'api_key_type': 'share'}))
        stack.enter_context(mock.patch.object(m.lanying_vendor, 'get_chat_model_config', return_value=cfg, create=True))
        stack.enter_context(mock.patch.object(m, 'get_preset_auth_info', return_value={'api_key': 'offline'}))

    def _nonstream_chat_client(self, m):
        from flask import Response, request
        from werkzeug.datastructures import Headers
        from werkzeug.http import remove_hop_by_hop_headers
        from test_embedding_submission import load_functions

        app = Flask(__name__)
        ns = dict(app=app, Response=Response, request=request, Headers=Headers, json=json, logging=logging,
                  remove_hop_by_hop_headers=remove_hop_by_hop_headers, get_service_module=lambda _: m)
        load_functions('lanying_connector.py', {'rewritten_openai_headers', 'openai_request'}, ns)
        app.add_url_rule('/v1/chat/completions', view_func=ns['openai_request'], methods=['POST'])
        return app.test_client()

    def test_audio_transcription_multipart_preserves_format_and_bills_success(self):
        from flask import Response, request
        from requests import Response as UpstreamResponse
        from test_embedding_submission import load_functions

        m = importlib.import_module('openai_service')
        app = Flask(__name__)
        namespace = dict(app=app, Response=Response, request=request, logging=logging,
                         get_service_module=lambda _: m)
        load_functions('lanying_connector.py', {'openai_form_request'}, namespace)
        app.add_url_rule('/v1/audio/transcriptions', view_func=namespace['openai_form_request'], methods=['POST'])
        client = app.test_client()
        cases = (
            ('json', 200, 'application/json', b'{"text":"hello"}'),
            ('verbose_json', 200, 'application/json', b'{"text":"hello","duration":2}'),
            ('text', 200, 'text/plain; charset=utf-8', '你好\n'.encode()),
            ('srt', 200, 'application/x-subrip', b'1\r\n00:00:00,000 --> 00:00:01,000\r\nhello\r\n'),
            ('vtt', 200, 'text/vtt', b'WEBVTT\n\n00:00.000 --> 00:01.000\nhello\n'),
            ('text', 429, 'application/json', b'{"error":{"message":"Rate limited"}}'),
        )

        with TemporaryDirectory() as directory, ExitStack() as stack:
            path = Path(directory) / 'audio.mp3'
            path.write_bytes(b'audio')
            self._mock_api_chat_access(stack, m, 'openai')
            for name in ('chat', 'embedding', 'image'):
                stack.enter_context(mock.patch.object(m.lanying_vendor, f'get_{name}_model_config',
                                                      return_value=None, create=True))
            stack.enter_context(mock.patch.object(m.lanying_vendor, 'get_speech_to_text_model_config',
                return_value={'vendor': 'openai', 'type': 'speech_to_text', 'api_key_type': 'share'}, create=True))
            stack.enter_context(mock.patch.object(m, 'check_speech_to_text_quota',
                return_value={'result': 'ok', 'quota': 2.25, 'duration': 61, 'file_info': {
                    'filename': path.name, 'path': path, 'mimetype': 'audio/mpeg'}}))
            stack.enter_context(mock.patch.object(m.lanying_redis, 'get_redis_connection',
                                                  return_value=object(), create=True))
            stack.enter_context(mock.patch.object(m, 'add_quota_used_statistic'))
            stack.enter_context(mock.patch.object(m, 'maybe_trace_message_quota_usage'))

            for response_format, status_code, content_type, body in cases:
                with self.subTest(response_format=response_format, status_code=status_code), ExitStack() as call:
                    upstream = UpstreamResponse()
                    upstream.status_code = status_code
                    upstream.headers['Content-Type'] = content_type
                    upstream._content = body
                    post = call.enter_context(mock.patch.object(m.requests, 'post', return_value=upstream))
                    statistics = call.enter_context(mock.patch.object(m, '_record_quota_statistics', return_value=True))
                    usage_log = call.enter_context(mock.patch.object(m, 'add_message_quota_usage_log'))

                    response = client.post('/v1/audio/transcriptions', data={
                        'model': 'whisper-1', 'response_format': response_format, 'file': (BytesIO(b'audio'), path.name),
                    })

                    post.assert_called_once()
                    self.assertEqual(response_format, post.call_args.kwargs['data']['response_format'])
                    self.assertEqual(status_code, response.status_code)
                    self.assertEqual(content_type, response.content_type)
                    self.assertEqual(body, response.data)
                    if status_code == 200:
                        statistics.assert_called_once()
                        self.assertEqual(2.25, statistics.call_args.args[3])
                        self.assertEqual({'speech_to_text_message_count': 1}, statistics.call_args.args[5])
                        usage_log.assert_called_once()
                        self.assertEqual(2.25, usage_log.call_args.args[0]['quota'])
                        self.assertEqual(61, usage_log.call_args.args[0]['extra_metadata']['speech_to_text_duration'])
                    else:
                        statistics.assert_not_called()
                        usage_log.assert_not_called()

    def test_chatbot_uses_only_verified_voice_language_and_uploads_complete_mp3(self):
        import lanying_voice_signature as voice
        m = importlib.import_module('openai_service')
        config = {'access_token': 'offline', 'audio_to_text_model': 'whisper-1', 'product_id': 1, 'msg_id': '123'}
        with mock.patch.dict(m.os.environ, {'LANYING_AI_VOICE_SIGNING_KEY': 'a' * 32}), \
             mock.patch.object(m.lanying_config, 'get_lanying_connector_deduct_failed', return_value=False, create=True), \
             mock.patch.object(m, 'is_model_support_audio', return_value=False), \
             mock.patch.object(m, 'is_chatbot_audio_to_text_on', return_value=True), \
             mock.patch.object(m.lanying_utils, 'safe_json_loads', return_value={'url': 'https://example.org/audio.mp3'}), \
             mock.patch.object(m.lanying_utils, 'is_lanying_url', return_value=True, create=True), \
             mock.patch.object(m.lanying_im_api, 'download_url', return_value={'result': 'ok'}, create=True), \
             mock.patch.object(m.requests, 'post') as post, mock.patch.object(m, 'executor'):
            raw = b'\xff\xf3\x84\xc4' + bytes(188)
            signed = voice.sign_mp3(raw, 'app', 'zh', '使用APP', 4096)
            with mock.patch.object(m, 'open', return_value=BytesIO(signed), create=True), \
                 self.assertLogs('lanying.ai_io', level='INFO') as logs, m.omit_model_log_content():
                msg = {'appId': 'app', 'ctype': 'AUDIO', 'from': {'uid': 16}, 'to': {'uid': 17}}
                m.maybe_transcription_audio_msg(config, msg)
                self.assertEqual('使用APP', msg['content'])
                post.assert_not_called()
                m.executor.submit.assert_called_once_with(m.add_audio_msg_text, config, msg)
                msg['to']['uid'] = 18
                msg['content'] = 'forwarded body'
                published = m.executor.submit.call_args.args[2]
                self.assertEqual((17, '使用APP'), (published['to']['uid'], published['content']))
                self.assertEqual({'event': 'voice_transcript_restored', 'app_id': 'app',
                                  'message_id': '123', 'source_language': None},
                                 json.loads(logs.records[0].getMessage()))

            legacy = (b'ID3\x03\x00\x00\x00\x00\x01\x17TXXX\x00\x00\x00\x12\x00\x00\x00lanying_version\x001'
                      b'TXXX\x00\x00\x00\x14\x00\x00\x00lanying_language\x00zh'
                      b'TXXX\x00\x00\x00S\x00\x00\x00lanying_signature\x00'
                      b'978dd122b8df19bb47c582fbc222c781fd0c82ea7d8d4be235d5e905a4a082a0' + raw)
            for app, audio, language in (('app', legacy, 'zh'), ('other', signed, None),
                                         ('app', signed + b'!', None), ('app', raw, None)):
                uploaded = []
                def send(url, *, data, headers, files):
                    uploaded.append((data.get('language'), files['file'][1].read()))
                    return mock.Mock(status_code=200, json=lambda: {'text': 'ok'})

                post.side_effect = send
                with self.subTest(app=app, language=language), mock.patch.object(m, 'open', return_value=BytesIO(audio), create=True):
                    msg = {'appId': app, 'ctype': 'AUDIO', 'from': {'uid': 16}}
                    m.maybe_transcription_audio_msg(config, msg)
                    self.assertEqual([(language, audio)], uploaded)
                    self.assertEqual('ok', msg['content'])

    def test_chatbot_does_not_restore_or_publish_voice_when_service_unavailable(self):
        import lanying_voice_signature as voice
        m = importlib.import_module('openai_service')
        config = {'access_token': 'offline', 'audio_to_text_model': 'whisper-1', 'product_id': 1,
                  'chatbot': {'audio_to_text': 'on'}}
        with mock.patch.dict(m.os.environ, {'LANYING_AI_VOICE_SIGNING_KEY': 'a' * 32}), \
             mock.patch.object(m.lanying_config, 'get_lanying_connector_deduct_failed', create=True) as blocked, \
             mock.patch.object(m.lanying_config, 'get_message_deduct_failed', return_value='closed', create=True), \
             mock.patch.object(m.lanying_utils, 'is_lanying_url', return_value=False, create=True), \
             mock.patch.object(m.lanying_im_api, 'download_url', return_value={'result': 'ok'}, create=True), \
             mock.patch.object(m.requests, 'post') as post, mock.patch.object(m, 'executor'), \
             mock.patch.object(m, 'log_ai_io') as log, mock.patch.object(m.logging, 'exception') as exception:
            signed = voice.sign_mp3(b'\xff\xf3\x84\xc4' + bytes(188), 'app', 'auto', 'private text', 4096)
            for denied, overrides in [(True, {}), (False, {'product_id': 0}),
                                      (False, {'stripe_billing': {'status': 'paused'}}),
                                      (False, {'stripe_billing': {'status': 'active', 'period_end': 1}})]:
                with self.subTest(overrides=overrides), mock.patch.object(m, 'open', return_value=BytesIO(signed), create=True):
                    blocked.return_value = denied
                    msg = {'appId': 'app', 'ctype': 'AUDIO', 'from': {'uid': 16},
                           'content': '', 'attachment': '{"url":"https://example.org/audio.mp3"}'}
                    m.maybe_transcription_audio_msg(dict(config, **overrides), msg)
                    self.assertEqual('', msg['content'])
                    exception.assert_not_called()
                    m.executor.submit.assert_not_called()
                    post.assert_not_called()
                    log.assert_not_called()
            self.assertEqual(4, blocked.call_count)

    def test_voice_slash_commands_remain_conversation_content(self):
        m = importlib.import_module('openai_service')
        config = {'from_user_id': '16', 'to_user_id': '17'}
        with ExitStack() as stack:
            def stub(module, name, **kwargs):
                return stack.enter_context(mock.patch.object(module, name, create=True, **kwargs))

            stub(m, 'check_message_limit', return_value={'result': 'ok', 'api_key_type': 'share'})
            stub(m, 'get_preset_auth_info', return_value={})
            stub(m, 'get_system_functions', return_value=[])
            stub(m.lanying_vendor, 'prepare_chat', return_value={})
            redis = stub(m.lanying_redis, 'get_redis_connection').return_value
            stub(m.lanying_embedding, 'get_preset_embedding_infos', return_value=[])
            stub(m.lanying_ai_plugin, 'get_preset_function_embeddings', return_value=[])
            stub(m.lanying_agent_tools, 'apply_active_skills', side_effect=lambda a, c, ms, fs: (ms, fs))
            stub(m.lanying_agent_tools, 'filter_supported_client_functions', side_effect=lambda a, c, fs: fs)
            stack.enter_context(mock.patch.dict(sys.modules, {
                'lanying_seenical_materials': types.SimpleNamespace(retrieval_scope=lambda *_: None)}))
            history = stub(m, 'loadHistory', return_value={'result': 'error', 'code': 'stop'})
            redirect = stub(m.lanying_openclaw, 'redirect_to_openclaw', return_value='')

            def handle(msg, **options):
                return m.handle_chat_message_with_config(
                    dict(config, **options), {'token_limit': 10000}, 'openai', msg,
                    {'model': 'model', 'max_tokens': 100}, {}, {}, 'default', {}, 0)

            for command in ('/reset', '/reset_prompt'):
                audio = {'appId': 'app', 'type': 'CHAT', 'ctype': 'AUDIO', 'content': command}
                self.assertEqual('stop', handle(audio)['code'])
                self.assertEqual('[语音] ' + command, history.call_args.args[4])
                redis.delete.assert_not_called()
                self.assertEqual('prompt is reset', handle(dict(audio, ctype='TEXT')))
                self.assertEqual(3, redis.delete.call_count)
                redis.reset_mock()

            history.return_value = {'result': 'ok', 'data': []}
            stub(m, 'loadGroupHistory', return_value={'result': 'ok', 'data': []})
            stub(m, 'list_openclaw_active_group_targets', return_value=[])
            for kind in ('CHAT', 'GROUPCHAT'):
                for text in ('/reset_prompt', '使用APP', r'{"text":"\u002freset"}', '{"msg":"private","id":7}'):
                    msg = dict(audio, type=kind, content=text, msgId='voice-1')
                    with self.subTest(kind=kind, text=text), self.assertLogs(level='INFO') as logs:
                        self.assertEqual('', handle(msg, send_from='16', openclaw_node_info={'node_id': 'node'}))
                    self.assertEqual('[语音] ' + text, redirect.call_args.args[1]['content'])
                    self.assertEqual(text, msg['content'])
                    entry = next(r.getMessage() for r in logs.records if 'preprocess_openclaw_message' in r.getMessage())
                    self.assertIn('voice-1', entry)
                    self.assertIn('openclaw_direct_command:False', entry)
                    self.assertNotIn(text, entry)
            for preprocess in (m.preprocess_openclaw_direct_message, m.preprocess_openclaw_group_message):
                self.assertFalse(preprocess(audio)[1])
                self.assertTrue(preprocess(dict(audio, ctype='TEXT'))[1])
            self.assertFalse(m.preprocess_openclaw_group_message(dict(audio, content='@bot /reset'))[1])

    def test_openclaw_group_context_marks_only_voice_transcripts(self):
        m = importlib.import_module('openai_service')
        target = {'chatbot_id': 'bot', 'chatbot_user_id': '17', 'node_id': 'node', 'openclaw_node_info': {}}
        text = r'{"text":"\u002freset"}'
        audio = [{'type': 'input_audio'}]
        with mock.patch.object(m, 'list_group_openclaw_router_context_targets', return_value=[target]), \
             mock.patch.object(m.lanying_openclaw, 'redirect_to_openclaw', create=True) as redirect:
            for kind, content, expected in [('AUDIO', text, '[语音] ' + text), ('TEXT', 'hello', 'hello'),
                                            ('AUDIO', '', ''), ('AUDIO', audio, audio)]:
                msg = {'appId': 'app', 'type': 'GROUPCHAT', 'from': {'uid': 16}, 'to': {'uid': 20},
                       'ctype': kind, 'content': content}
                self.assertTrue(m.route_group_openclaw_context({}, msg, None, False))
                self.assertEqual('router_context', redirect.call_args.kwargs['router_type'])
                self.assertEqual(expected, redirect.call_args.args[1]['content'])
                self.assertEqual(content, msg['content'])

    def test_speech_to_text_checks_json_before_reporting_success(self):
        m = importlib.import_module('openai_service')
        error = {'code': 500, 'message': 'Internal Server Error', 'type': 'internal_server_error'}
        with TemporaryDirectory() as directory:
            path = Path(directory) / 'audio.mp3'
            path.write_bytes(b'audio')
            config = {'access_token': 'offline', 'audio_to_text_model': 'whisper-1'}
            for payload, expected in (
                ({'text': 'hello'}, {'result': 'ok', 'data': {'text': 'hello'}}),
                ({'error': error}, {'result': 'error', 'message': 'transcription_error', 'error': error}),
                ({}, {'result': 'error', 'message': 'invalid_transcription_response'}),
            ):
                with self.subTest(payload=payload):
                    upstream = mock.Mock(status_code=200)
                    upstream.json.return_value = payload
                    with mock.patch.object(m.requests, 'post', return_value=upstream):
                        self.assertEqual(expected, m.speech_to_text(config, path))

    def test_nonstream_returned_usage_matches_ledger_for_all_choices(self):
        from requests import Response as UpstreamResponse

        m = importlib.import_module('openai_service')
        client = self._nonstream_chat_client(m)
        choices = [{'index': i, 'message': {'role': 'assistant', 'content': content}, 'finish_reason': 'stop'}
                   for i, content in enumerate(('a', 'b' * 4000))]
        for vendor in ('azure', 'openai'):
            for reported in (None, {'prompt_tokens': 3200}, {'completion_tokens': 4001},
                             {'prompt_tokens': 3200, 'completion_tokens': 4001, 'total_tokens': 7201}):
                with self.subTest(vendor=vendor, reported=reported), ExitStack() as stack:
                    self._mock_api_chat_access(stack, m, vendor)
                    upstream = UpstreamResponse()
                    upstream.status_code = 200
                    upstream.headers.update({'X-Request-ID': 'offline', 'Content-Type': 'application/json'})
                    rewritten = vendor == 'openai' and (reported is None or len(reported) < 3)
                    if rewritten:
                        upstream.headers.update({'Content-Encoding': 'gzip', 'ETag': 'original', 'Content-Length': '1'})
                    payload = {'choices': choices}
                    if reported is not None:
                        payload['usage'] = reported
                    upstream._content = json.dumps(payload).encode()
                    if vendor == 'azure':
                        adapter = importlib.import_module('lanying_vendor_azure')
                        post = stack.enter_context(mock.patch.object(adapter.requests, 'request', return_value=upstream))
                        stack.enter_context(mock.patch.object(m.lanying_vendor, 'prepare_chat',
                            return_value={'api_key': 'offline'}, create=True))
                        stack.enter_context(mock.patch.object(m.lanying_vendor, 'chat', create=True,
                            side_effect=lambda app, vendor, prep, preset: adapter.chat(prep, preset, {'url': 'offline'})))
                    else:
                        post = stack.enter_context(mock.patch.object(m.requests, 'post', return_value=upstream))
                    inputs = stack.enter_context(mock.patch.object(m, 'calcMessagesTokens', return_value=3200))
                    outputs = stack.enter_context(mock.patch.object(m, 'calcMessageTokens',
                        side_effect=lambda app, msg, *_: len(msg['content'])))
                    stack.enter_context(mock.patch.object(m.lanying_redis, 'get_redis_connection',
                                                          return_value=mock.Mock(), create=True))
                    ledger = stack.enter_context(mock.patch.object(m, '_record_quota_statistics', return_value=False))
                    res = client.post('/v1/chat/completions', headers={'vendor': vendor},
                                                 json={'model': 'model', 'messages': [], 'n': 2})
                    self.assertEqual(200, res.status_code)
                    if vendor == 'openai':
                        self.assertEqual('offline', res.headers['X-Request-ID'])
                    if rewritten:
                        self.assertNotIn('Content-Encoding', res.headers)
                        self.assertNotIn('ETag', res.headers)
                        self.assertEqual(len(res.data), res.content_length)
                    post.assert_called_once()
                    self.assertEqual(choices, res.json['choices'])
                    self.assertEqual({'prompt_tokens': 3200, 'completion_tokens': 4001, 'total_tokens': 7201},
                                     res.json['usage'])
                    ledger.assert_called_once()
                    self.assertEqual(res.json['usage'], ledger.call_args.args[6]['usage'])
                    self.assertEqual(7201, ledger.call_args.args[5]['total_tokens'])
                    self.assertEqual(4001, ledger.call_args.args[5]['text_size'])
                    self.assertEqual(0 if reported and 'prompt_tokens' in reported else 1, inputs.call_count)
                    self.assertEqual(0 if reported and 'completion_tokens' in reported else 2, outputs.call_count)

    def test_nonstream_image_cache_timeout_keeps_reply_and_settles_once(self):
        from redis.exceptions import TimeoutError as RedisTimeoutError
        from requests import Response
        from test_card_image_security import load_real_module

        m = importlib.import_module('openai_service')
        client = self._nonstream_chat_client(m)
        image = load_real_module('image_size_timeout', 'lanying_image.py')
        url = 'https://example.test/photo?custom=offline-cache-secret'
        choices = [{'index': 0, 'message': {'role': 'assistant', 'content': '收到'}, 'finish_reason': 'stop'}]
        upstream = Response()
        upstream.status_code = 200
        upstream._content = json.dumps({'choices': choices, 'usage': {'completion_tokens': 12}}).encode()
        for operation in ('read', 'write'):
            with self.subTest(operation=operation), ExitStack() as stack:
                self._mock_api_chat_access(stack, m, 'openai')
                post = stack.enter_context(mock.patch.object(m.requests, 'post', return_value=upstream))
                stack.enter_context(mock.patch.object(m, 'lanying_image', image))
                cache = mock.Mock()
                stack.enter_context(mock.patch.object(image.lanying_redis, 'get_redis_connection',
                                                      return_value=cache, create=True))
                read = stack.enter_context(mock.patch.object(image.lanying_redis, 'redis_get',
                                                             return_value=None, create=True))
                failed = read if operation == 'read' else cache.setex
                failed.side_effect = RedisTimeoutError(url)
                probe = stack.enter_context(mock.patch.object(image, 'get_image_size', return_value=(64, 64)))
                stack.enter_context(mock.patch.object(m, 'message_encoding', return_value=mock.Mock(encode=lambda *a, **kw: [])))
                ledger = stack.enter_context(mock.patch.object(m, '_record_quota_statistics', return_value=True))
                detail = stack.enter_context(mock.patch.object(m, 'add_message_quota_usage_log'))
                for name in ('add_quota_used_statistic', 'maybe_trace_message_quota_usage', 'maybe_statistic_ai_capsule'):
                    stack.enter_context(mock.patch.object(m, name))
                with self.assertLogs(level='WARNING') as logs:
                    res = client.post('/v1/chat/completions', headers={'vendor': 'openai'}, json={'model': 'model',
                        'messages': [{'role': 'user', 'content': [{'type': 'image_url', 'image_url': {'url': url}}]}]})
                self.assertEqual(200, res.status_code)
                self.assertEqual(choices, res.json['choices'])
                self.assertEqual({'prompt_tokens': 91, 'completion_tokens': 12, 'total_tokens': 103}, res.json['usage'])
                self.assertNotIn('offline-cache-secret', '\n'.join(logs.output))
                post.assert_called_once()
                failed.assert_called_once()
                probe.assert_called_once_with(url)
                ledger.assert_called_once()
                detail.assert_called_once()
                self.assertEqual(103, ledger.call_args.args[5]['total_tokens'])
                self.assertEqual(103, detail.call_args.args[0]['total_tokens'])

    def _api_stream(self, stack, vendor, chunks, include_usage, done=True, n=1, wire_chunks=None):
        m = importlib.import_module('openai_service')
        request = mock.Mock(path='/v1/chat/completions', headers={'vendor': vendor})
        preset = {'model': 'model', 'messages': [], 'stream': True}
        if n != 1:
            preset['n'] = n
        if include_usage is not None:
            preset['stream_options'] = {'include_usage': include_usage}
        request.get_data.return_value = json.dumps(preset)
        self._mock_api_chat_access(stack, m, vendor)
        from requests import Response
        response = Response()
        response.status_code = 200
        response.raw = mock.Mock()
        if wire_chunks is None:
            wire_chunks = [('data: ' + json.dumps(chunk) + '\n\n').encode() for chunk in chunks]
            if done:
                wire_chunks.append(b'data: [DONE]\n\n')
        response.raw.stream.return_value = wire_chunks
        if vendor == 'openai':
            post = stack.enter_context(mock.patch.object(m.requests, 'post', return_value=response))
        elif vendor == 'azure':
            adapter = importlib.import_module('lanying_vendor_azure')
            post = stack.enter_context(mock.patch.object(adapter.requests, 'request', return_value=response))
            stack.enter_context(mock.patch.object(m.lanying_vendor, 'prepare_chat', return_value={'api_key': 'offline'}, create=True))
            stack.enter_context(mock.patch.object(m.lanying_vendor, 'chat', create=True,
                side_effect=lambda app, vendor, prep, preset: adapter.chat(prep, preset, {'url': 'offline'})))
        else:
            stack.enter_context(mock.patch.object(m.lanying_vendor, 'prepare_chat', return_value={}, create=True))
            deltas = m.lanying_openai_compat.iter_chat_sse_deltas(response)
            stack.enter_context(mock.patch.object(m.lanying_vendor, 'chat', create=True,
                return_value={'result': 'ok', 'reply_generator': deltas}))
        stack.enter_context(mock.patch.object(m, 'calcMessageTokens', return_value=10))
        stack.enter_context(mock.patch.object(m, 'calcMessagesTokens', return_value=1600))
        stack.enter_context(mock.patch.object(m.lanying_redis, 'get_redis_connection', return_value=mock.Mock(), create=True))
        ledger = stack.enter_context(mock.patch.object(m, '_record_quota_statistics', return_value=False))
        result = m.handle_request(request, 'json')
        if vendor == 'openai':
            self.assertTrue(json.loads(post.call_args.kwargs['data'])['stream_options']['include_usage'])
        if vendor == 'azure':
            self.assertEqual(n, post.call_args.kwargs['json'].get('n', 1))
        return result['iter'](), ledger

    def test_multiline_sse_delivers_text_and_bills_reported_usage(self):
        payload = [b'{"choices": [',
                   b'{"index": 0, "delta": {"content": "hello"}, "finish_reason": "stop"}],',
                   b'"usage": {"prompt_tokens": 3200, "completion_tokens": 4000}}']
        multiline = b'\n'.join(b'data: ' + line for line in payload) + b'\n\ndata: [DONE]\n\n'
        single_line = b'data: ' + b' '.join(payload) + b'\n\ndata: [DONE]\n\n'
        crlf = multiline.replace(b'\n', b'\r\n')
        split = crlf.index(b'\r\n') + 1
        cases = {
            'plain': [b': keepalive\n\n' + multiline],
            'cr_only': [multiline.replace(b'\n', b'\r')],
            'split_bom': [b'\xef', b'\xbb', b'\xbf' + single_line],
            'split_crlf': [crlf[:split], crlf[split:]],
        }
        for vendor in ('openai', 'azure'):
            for case, chunks in cases.items():
                with self.subTest(vendor=vendor, case=case), ExitStack() as stack:
                    stream, ledger = self._api_stream(stack, vendor, [], True, wire_chunks=chunks)
                    body = ''.join(stream)
                    events = [event[5:].strip() for event in body.strip().split('\n\n') if event.startswith('data:')]
                    self.assertEqual('[DONE]', events.pop())
                    frames = [json.loads(event) for event in events]
                    choices = [choice for frame in frames for choice in frame['choices']]
                    self.assertEqual(['hello'], [c['delta']['content'] for c in choices if c['delta'].get('content')])
                    self.assertEqual(['stop'], [c['finish_reason'] for c in choices if c.get('finish_reason')])
                    self.assertEqual(7200, frames[-1]['usage']['total_tokens'])
                    ledger.assert_called_once()
                    self.assertEqual(frames[-1]['usage'], ledger.call_args.args[6]['usage'])
                    self.assertEqual(7200, ledger.call_args.args[5]['total_tokens'])
                    self.assertEqual(4, ledger.call_args.args[3])

    def test_azure_stream_keeps_and_bills_each_choice_in_a_frame(self):
        m = importlib.import_module('openai_service')
        choices = [{'index': 1, 'delta': {'content': 'B' * 4000}},
                   {'index': 0, 'delta': {'content': 'A'}, 'finish_reason': 'length'}]
        for end in ('closed', 'complete', 'missing_second_finish'):
            with self.subTest(end=end), ExitStack() as stack:
                chunks = [{'choices': choices}]
                if end == 'complete':
                    chunks.append({'choices': [{'index': 1, 'delta': {}, 'finish_reason': 'stop'}]})
                stream, ledger = self._api_stream(stack, 'azure', chunks, True, done=False, n=2)
                stack.enter_context(mock.patch.object(m, 'calcMessageTokens',
                                                      side_effect=lambda app, msg, *_: len(msg['content'])))
                frame = json.loads(next(stream)[5:])
                self.assertEqual([(1, 'B' * 4000), (0, 'A')],
                                 [(c['index'], c['delta']['content']) for c in frame['choices']])
                self.assertEqual([(0, 'length')], [(c['index'], c['finish_reason']) for c in frame['choices']
                                                  if 'finish_reason' in c])
                if end == 'closed':
                    stream.close()
                else:
                    events = ''.join(stream).strip().split('\n\n')
                    if end == 'complete':
                        self.assertEqual('data: [DONE]', events[-1])
                        endings = json.loads(events[0][5:])['choices']
                        self.assertEqual([(1, 'stop')],
                                         [(c['index'], c['finish_reason']) for c in endings])
                        self.assertEqual(ledger.call_args.args[6]['usage'], json.loads(events[1][5:])['usage'])
                    else:
                        self.assertEqual(1, len(events))
                        self.assertEqual('stream_error', json.loads(events[0][5:])['error']['code'])
                ledger.assert_called_once()
                self.assertEqual(4001, ledger.call_args.args[6]['usage']['completion_tokens'])
                self.assertEqual(5601, ledger.call_args.args[5]['total_tokens'])

    def test_closing_at_empty_choice_finish_settles_the_completed_request(self):
        chunks = [{'choices': [{'index': 0, 'delta': {}, 'finish_reason': 'stop'}]}]
        for vendor in ('openai', 'azure'):
            with self.subTest(vendor=vendor), ExitStack() as stack:
                stream, ledger = self._api_stream(stack, vendor, chunks, False)
                self.assertEqual('stop', json.loads(next(stream)[5:])['choices'][0]['finish_reason'])
                stream.close()
                ledger.assert_called_once()
                self.assertEqual(1600, ledger.call_args.args[6]['usage']['prompt_tokens'])

    def _mock_im_model_http(self, stack):
        m = importlib.import_module('openai_service')
        adapter = importlib.import_module('lanying_vendor_openai')
        materials = types.SimpleNamespace(retrieval_scope=lambda *_: None, message_ext=lambda msg: msg['ext'])
        config = {'from_user_id': '1', 'to_user_id': '2', 'send_from': '1',
                  'reply_from': '2', 'reply_to': '1', 'request_msg_id': 'image-question'}

        def stub(obj, name, **kwargs):
            return stack.enter_context(mock.patch.object(obj, name, create=True, **kwargs))

        stack.enter_context(mock.patch.dict(sys.modules, {'lanying_seenical_materials': materials}))
        stub(m, 'check_message_limit', return_value={'result': 'ok', 'api_key_type': 'share'})
        stub(m, 'get_preset_auth_info', return_value={})
        stub(m, 'get_system_functions', return_value=[])
        stub(m, 'add_debug_message')
        stub(m, 'loadHistory', return_value={'result': 'ok', 'data': []})
        stub(m, 'loadGroupHistory', return_value={'result': 'ok', 'data': []})
        stub(m.lanying_vendor, 'prepare_chat', return_value={'api_key': 'offline'})
        stub(m.lanying_vendor, 'async_send_message_with_filter')
        stub(m.lanying_embedding, 'get_preset_embedding_infos', return_value=[])
        stub(m.lanying_ai_plugin, 'get_preset_function_embeddings', return_value=[])
        stub(m.lanying_agent_tools, 'apply_active_skills', side_effect=lambda a, c, ms, fs: (ms, fs))
        stub(m.lanying_agent_tools, 'filter_supported_client_functions', side_effect=lambda a, c, fs: fs)
        stub(m.lanying_redis, 'get_redis_connection')
        stub(m, 'chat_or_force_function_call', side_effect=lambda a, c, v, info, p, model_config: adapter.chat(info, p, {}))
        upstream = stub(adapter.requests, 'request').return_value
        return m, config, upstream, stub

    def test_only_loop_maps_definitive_provider_errors_to_model_failures(self):
        with ExitStack() as stack:
            m, config, upstream, _ = self._mock_im_model_http(stack)
            for status, body, expected in [
                    (401, {}, 'invalid_vendor_auth'),
                    (403, {'error': {'code': 'invalid_api_key'}}, 'invalid_vendor_auth'),
                    (404, {'error': {'code': 'model_not_found'}}, 'model_not_support'),
                    (404, {'error': 'unknown route'}, 'bad_status_code'),
                    (429, {'error': {'code': 'rate_limit_exceeded'}}, 'bad_status_code'),
                    (503, [], 'bad_status_code')]:
                upstream.status_code = status
                upstream.json.return_value = body
                for loop, stream in ((True, False), (True, True), (False, False), (False, True)):
                    with self.subTest(status=status, body=body, loop=loop, stream=stream):
                        result = m.handle_chat_message_with_config(
                            dict(config, reply_msg_type='CHAT'), {'vendor': 'openai', 'token_limit': 10000}, 'openai',
                            {'type': 'CHAT', 'appId': 'app', 'msgId': 'question', 'content': 'Write',
                             'ext': {'seenical_task_run_id': 'run'} if loop else {}},
                            {'model': 'gpt-5-mini', 'stream': stream}, {}, {}, 'default', {}, 0)
                        self.assertEqual(expected if loop else 'bad_status_code', result['code'])
                        self.assertNotIn('response', result)

    def test_loop_http_errors_survive_native_adapters(self):
        info = dict(api_key='offline', api_group_id='group', secret_key='offline',
                    bot_name='bot', user_name='user', loop_generation=True)
        for vendor in ('deepseek', 'azure', 'aliyun', 'volcengine', 'minimax', 'baidu', 'moonshot', 'siliconflow'):
            adapter = importlib.import_module('lanying_vendor_' + vendor)
            with ExitStack() as stack:
                http = stack.enter_context(mock.patch.object(adapter.requests, 'request'))
                if vendor == 'baidu':
                    stack.enter_context(mock.patch.object(adapter, 'get_access_token', return_value='offline'))
                for stream in (False, True):
                    for status, expected in [(401, 'invalid_vendor_auth'), (404, 'model_not_support'),
                                             (429, None), (503, None)]:
                        with self.subTest(vendor=vendor, stream=stream, status=status):
                            http.reset_mock()
                            http.return_value.status_code = status
                            http.return_value.json.return_value = {
                                'error': {'code': 'model_not_found', 'message': 'private detail'},
                                'base_resp': {'status_code': 1}, 'message': 'busy', 'code': 'busy',
                                'error_code': 1}
                            result = adapter.chat(info, {'model': 'writer', 'stream': stream, 'messages': []},
                                                  {'url': 'https://example.invalid', 'function_call': False})
                            http.assert_called_once()
                            if expected:
                                self.assertEqual(expected, result.get('code'))
                                self.assertNotIn('private detail', str(result))
                            else:
                                self.assertNotIn(result.get('code'), ('invalid_vendor_auth', 'model_not_support'))

    def test_baidu_loop_token_rejection_is_distinct_from_temporary_failure(self):
        adapter = importlib.import_module('lanying_vendor_baidu')
        info = dict(api_key='offline', secret_key='offline')
        with mock.patch.object(adapter.lanying_redis, 'get_redis_connection', create=True) as redis, \
             mock.patch.object(adapter.lanying_redis, 'redis_get', return_value=None, create=True), \
             mock.patch.object(adapter.requests, 'request') as http:
            for status, error, rejected in [(401, None, True), (400, 'invalid_client', True),
                                            (200, 'invalid_client', True), (403, 'invalid_client', True),
                                            (400, 'invalid_request', False), (429, 'busy', False),
                                            (503, 'invalid_client', False)]:
                http.return_value.status_code = status
                http.return_value.json.return_value = {'error': error, 'error_description': 'private detail'}
                for loop in (True, False):
                    with self.subTest(status=status, error=error, loop=loop):
                        result = adapter.chat(dict(info, loop_generation=loop), {'model': 'writer'},
                                              {'url': 'https://example.invalid'})
                        if loop and rejected:
                            self.assertEqual('invalid_vendor_auth', result.get('code'))
                            self.assertTrue(result.get('msg'))
                        else:
                            self.assertEqual('fail_to_get_access_token', result['reason'])
                        self.assertNotIn('private detail', str(result))
                        self.assertNotIn('loop_generation', http.call_args.kwargs)
            http.side_effect = TimeoutError('private detail')
            with self.assertLogs(level='WARNING') as logs:
                failure = adapter.chat(dict(info, loop_generation=True), {'model': 'writer'},
                                       {'url': 'https://example.invalid'})
            self.assertEqual('fail_to_get_access_token', failure['reason'])
            self.assertNotIn('private detail', str(logs.output))
            redis.return_value.setex.assert_not_called()
            http.side_effect = None
            http.return_value.status_code = 200
            http.return_value.json.return_value = {'access_token': 'ok'}
            self.assertEqual('ok', adapter.get_access_token('offline', 'offline'))
            redis.return_value.setex.assert_called_once()

    def test_loop_sdk_auth_errors_require_an_http_response(self):
        info = dict(loop_generation=True, api_key='offline', aws_access_key='offline',
                    aws_secret_key='offline', region='test')
        preset = {'model': 'writer', 'messages': [{'role': 'user', 'content': 'Write'}]}
        for vendor, target in [('aws', 'AnthropicBedrock'), ('claude', 'anthropic.Anthropic'),
                               ('zhipuai', 'ZhipuAI')]:
            adapter = importlib.import_module('lanying_vendor_' + vendor)
            with self.subTest(vendor=vendor), mock.patch('lanying_vendor_' + vendor + '.' + target) as sdk:
                client = sdk.return_value
                endpoint = client.chat.completions if vendor == 'zhipuai' else client.messages
                failure = RuntimeError('private detail')
                failure.response = mock.Mock(status_code=401)
                endpoint.create.side_effect = failure
                result = adapter.chat(info, preset, {})
                self.assertEqual('invalid_vendor_auth', result['code'])
                self.assertNotIn('private detail', str(result))
                endpoint.create.side_effect = TimeoutError()
                if vendor == 'zhipuai':
                    self.assertEqual('unknown', adapter.chat(info, preset, {})['reason'])
                else:
                    with self.assertRaises(TimeoutError):
                        adapter.chat(info, preset, {})

    def test_loop_model_error_after_tool_call_reaches_reply_sender(self):
        from lanying_ai_reply_sender import normalize_chat_handler_result
        with ExitStack() as stack:
            m, config, upstream, stub = self._mock_im_model_http(stack)
            tool = {'id': 'call-1', 'type': 'function', 'function': {'name': 'lookup', 'arguments': '{}'}}
            first = {'result': 'ok', 'reply': '', 'finish_reason': 'tool_calls', 'tool_calls': [tool]}
            stub(m, 'add_message_statistic')
            stub(m, 'append_message')
            stub(m, 'invoke_chat_model', side_effect=lambda *args: m.ModelResponse(first, args[-1].preset, None))

            def continue_tool(app, cfg, call, preset, api, model, vendor, info, messages, *args, **kwargs):
                return m._append_function_result_and_continue(
                    app, cfg, call, call['id'], preset, model, vendor, info, messages, {'result': 'ok'}, True)

            stub(m, 'handle_function_call', side_effect=continue_tool)
            for status, code, expected in [(401, 'invalid_api_key', 'invalid_vendor_auth'),
                                           (404, 'model_not_found', 'model_not_support'),
                                           (404, 'unknown_route', 'tool_model_request_failed'),
                                           (429, 'busy', 'tool_model_request_failed'),
                                           (503, 'busy', 'tool_model_request_failed')]:
                with self.subTest(status=status, code=code):
                    upstream.status_code = status
                    upstream.json.return_value = {'error': {'code': code, 'message': 'private detail'}}
                    result = m.handle_chat_message_with_config(
                        dict(config, reply_msg_type='CHAT'), {'vendor': 'openai', 'token_limit': 10000}, 'openai',
                        {'type': 'CHAT', 'appId': 'app', 'msgId': 'question', 'content': 'Write',
                         'ext': {'seenical_task_run_id': 'run'}},
                        {'model': 'gpt-5-mini', 'stream': True}, {}, {}, 'default', {}, 0)
                    reply = normalize_chat_handler_result(result)
                    self.assertEqual(expected, reply.error_code)
                    self.assertTrue(reply.replies[0])
                    if expected == 'tool_model_request_failed':
                        self.assertIn(str(status), reply.error_message)
                    self.assertNotIn('private detail', str(result))

    def test_empty_im_model_reply_sends_one_notice_without_charging_or_saving_it_as_output(self):
        usage = {'prompt_tokens': 4555, 'completion_tokens': 1024, 'total_tokens': 5579,
                 'completion_tokens_details': {'reasoning_tokens': 1024}}
        with ExitStack() as stack:
            m, config, upstream, stub = self._mock_im_model_http(stack)
            upstream.status_code = 200
            send = stub(m, 'replyMessageAsync')
            stat = stub(m, 'add_message_statistic')
            chat_history = stub(m, 'addHistory')
            group_history = stub(m.group_history_repository, 'save_pending_reply')
            warning = stub(m.logging, 'warning')
            get_notice = stub(m.lanying_config, 'get_message_404', return_value='来自当前应用的异常回复')
            for msg_type, stream, refusal, loop in [
                    ('CHAT', True, '', False), ('GROUPCHAT', False, '', False),
                    ('CHAT', True, '无法回答', False), ('CHAT', False, '无法回答', False),
                    ('CHAT', True, '', True), ('CHAT', False, '', True),
                    ('CHAT', True, '无法回答', True), ('CHAT', False, '无法回答', True)]:
                with self.subTest(msg_type=msg_type, stream=stream, refusal=refusal, loop=loop):
                    choice = {'finish_reason': 'stop' if refusal or (loop and not stream) else 'length'}
                    content = {'content': None, 'refusal': refusal}
                    upstream.json.return_value = {'choices': [dict(choice, message=content)], 'usage': usage}
                    chunks = [{'choices': [dict(choice, delta=content)]}, {'choices': [], 'usage': usage}]
                    upstream.iter_content.return_value = [
                        ('data: ' + json.dumps(chunk) + '\n\n').encode() for chunk in chunks] + [b'data: [DONE]\n\n']
                    m.handle_chat_message_with_config(
                        dict(config, reply_msg_type=msg_type), {'vendor': 'openai', 'token_limit': 10000}, 'openai',
                        {'type': msg_type, 'appId': 'app', 'msgId': 'image-question', 'content': '介绍图片内容',
                         'ext': {'seenical_task_run_id': 'run'} if loop else {}},
                        {'model': 'gpt-5-mini', 'stream': stream, 'max_tokens': 1024}, {}, {}, 'default', {}, 0)
                    send.assert_called_once()
                    self.assertEqual(refusal or '来自当前应用的异常回复', send.call_args.args[1])
                    outcome = 'content_filter' if refusal else 'empty_reply'
                    self.assertEqual(outcome if loop else choice['finish_reason'],
                                     send.call_args.args[2]['ai']['finish_reason'])
                    self.assertEqual([] if refusal else [mock.call('app')], get_notice.call_args_list)
                    get_notice.reset_mock()
                    stat.assert_called_once()
                    billed = stat.call_args.args[3]
                    self.assertEqual(5579, billed['usage']['total_tokens'])
                    self.assertEqual(refusal, billed['reply'])
                    if msg_type == 'CHAT':
                        self.assertEqual(refusal, chat_history.call_args.args[-1]['assistant'])
                    else:
                        self.assertEqual(refusal, group_history.call_args.args[-1]['content'])
                    empty_logs = [call.args[1:] for call in warning.call_args_list
                                  if str(call.args[0]).startswith('Empty IM model reply')]
                    self.assertEqual([] if refusal else [('image-question', 'openai', 'gpt-5-mini', choice['finish_reason'], 1024, 1024)],
                                     empty_logs)
                    warning.reset_mock()
                    send.reset_mock()
                    stat.reset_mock()

            # An opening line sent before a tool call is not the final answer.
            opening = '我来帮你查询一下。'
            clock = stub(m.time, 'time', return_value=1000)
            def frames():
                clock.return_value += 5
                yield {'content': opening}
                yield {'content': '请看结果。',
                       'tool_calls': [{'id': 'call-1', 'index': 0, 'function': {'name': 'lookup', 'arguments': '{}'}}],
                       'finish_reason': 'tool_calls', 'usage': usage}
            chat = stub(m, 'chat_or_force_function_call')
            dispatch = stub(m, 'handle_function_call')
            first = stub(m, 'replyMessageSync', return_value=123)
            finish = stub(m, 'finish_im_stream_message')
            for delivered in (False, True):
                with self.subTest(tool_delivered=delivered):
                    chat.return_value = {'result': 'ok', 'reply': '', 'reply_generator': frames()}
                    dispatch.return_value = {'result': 'ok', 'reply': '', '_client_reply_sent': delivered,
                                             'reply_generator': iter([{'finish_reason': 'stop', 'usage': usage}])}
                    m.handle_chat_message_with_config(
                        dict(config, reply_msg_type='CHAT'), {'vendor': 'openai', 'token_limit': 10000}, 'openai',
                        {'type': 'CHAT', 'appId': 'app', 'msgId': 'tool-question', 'content': '帮我查一下'},
                        {'model': 'gpt-5-mini', 'stream': True}, {}, {'stream_collect_count': 1}, 'default', {}, 0)
                    expected = opening + '请看结果。' if delivered else ''
                    first.assert_called_once()
                    self.assertEqual(opening, first.call_args.args[1])
                    finish.assert_called_once()
                    self.assertEqual((123, expected or '来自当前应用的异常回复'), finish.call_args.args[1:3])
                    self.assertEqual(expected, chat_history.call_args.args[-1]['assistant'])
                    send.assert_not_called()
                    first.reset_mock()
                    finish.reset_mock()

    def test_nonstream_refusal_is_visible_and_counted_for_openai_and_azure(self):
        m = importlib.import_module('openai_service')
        texts = ['无法提供这项信息。', '无法回答。']
        for vendor in ('openai', 'azure'):
            adapter = importlib.import_module('lanying_vendor_' + vendor)
            model_config = {'type': 'chat', 'vendor': vendor, 'api_type': 'openai'}
            preset = {'model': 'model', 'messages': []}
            for count in (1, 2):
                with self.subTest(vendor=vendor, count=count), ExitStack() as stack:
                    choices = [{'index': i, 'finish_reason': 'stop', 'message': {
                        'role': 'assistant', 'content': None, 'refusal': text}} for i, text in enumerate(texts[:count])]
                    upstream = stack.enter_context(mock.patch.object(adapter.requests, 'request')).return_value
                    upstream.status_code = 200
                    upstream.json.return_value = {'choices': choices, 'usage': {'prompt_tokens': 100}}
                    response = adapter.chat({'api_key': 'offline'}, dict(preset, n=count), model_config)
                    encoder = types.SimpleNamespace(encode=lambda value, **kw: list(value))
                    stack.enter_context(mock.patch.object(m, 'message_encoding', return_value=encoder))
                    expected_tokens = sum(m.calcMessageTokens('app', {'role': 'assistant', 'content': t}, 'model', vendor)
                                          for t in texts[:count])
                    self.assertTrue(m.complete_chat_usage('app', preset, response, model_config))
                    self.assertEqual({'prompt_tokens': 100, 'completion_tokens': expected_tokens,
                                      'total_tokens': 100 + expected_tokens}, response['usage'])
                    self.assertEqual(sum(len(t.encode()) for t in texts[:count]), m.calc_used_text_size(preset, response, model_config))
                    stack.enter_context(mock.patch.object(m, 'add_message_statistic'))
                    result = m.run_chat_tools('app', {}, vendor, {}, model_config, m.Prompt(preset, False, {}),
                                              m.ModelResponse(response, preset, None), {}, {}, 'share', {}, {})
                    self.assertEqual(texts[0], result.response['reply'])

    def test_audio_upload_failure_sends_transcript_or_configured_notice_once(self):
        m = importlib.import_module('openai_service')
        config = {'app_id': 'app', 'reply_msg_type': 'CHAT', 'reply_to': '1', 'reply_from': '2', 'request_msg_id': 'req'}
        with ExitStack() as stack:
            stack.enter_context(mock.patch.object(m, 'add_ai_message_cnt'))
            stack.enter_context(mock.patch.object(m.AudioSegment, 'from_file', create=True))
            stack.enter_context(mock.patch.object(m.os.path, 'getsize', return_value=12))
            upload = stack.enter_context(mock.patch.object(m.lanying_im_api, 'upload_chat_file', create=True))
            notice = stack.enter_context(mock.patch.object(m.lanying_config, 'get_message_404', return_value='配置的提示', create=True))
            send = stack.enter_context(mock.patch.object(m, 'replyMessageAsync'))
            for transcript, result in [('', {'result': 'error'}), ('  ', m.requests.exceptions.Timeout()),
                                       ('这是转写', {'result': 'error'})]:
                with self.subTest(transcript=transcript):
                    upload.side_effect = [result]
                    m.replyAudioMessageAsync(config, transcript, 'voice.mp3', {})
                    send.assert_called_once_with(config, transcript if transcript.strip() else '配置的提示', {})
                    self.assertEqual([] if transcript.strip() else [mock.call('app')], notice.call_args_list)
                    send.reset_mock()
                    notice.reset_mock()

    def test_media_tool_reply_suppresses_only_the_empty_notice(self):
        m = importlib.import_module('openai_service')
        config = {'app_id': 'app', 'reply_msg_type': 'CHAT', 'reply_to': '1', 'reply_from': '2'}
        with ExitStack() as stack:
            def stub(obj, name, **kwargs):
                return stack.enter_context(mock.patch.object(obj, name, create=True, **kwargs))

            stub(m.lanying_utils, 'is_valid_public_url', return_value=True)
            stub(m.lanying_utils, 'url_for_log', return_value='offline')
            stub(m.lanying_config, 'get_lanying_api_endpoint', return_value='https://im.example.test')
            stub(m.lanying_config, 'get_message_404', return_value='异常回复')
            stub(m.lanying_ai_plugin, 'fill_function_info', side_effect=lambda a, f, d, e: f)
            stub(m, 'append_message')
            stub(m, 'add_debug_message')
            stub(m.lanying_vendor, 'async_send_message_with_filter')
            stub(m, 'add_message_statistic')
            http = stub(m.requests, 'request').return_value
            http.request.headers = {'app_id': 'app'}
            http.ok = True
            tool = {'id': 'call', 'function': {'name': 'deliver', 'arguments': '{}'}}
            image = stub(m, 'send_image_to_client')
            audio = stub(m, 'send_audio_to_client')
            urls = {'message': 'https://im.example.test/message/send',
                    'other_host': 'https://api.maximtop.test/message/send'}
            cases = [('send_image_to_client', True, '1', 0, True), ('send_audio_to_client', True, '1', 0, True),
                     ('send_audio_to_client', False, '1', 0, False), ('message', True, '1', '0', True),
                     ('message', False, '1', 0, False), ('message', True, '3', 0, False),
                     ('other_host', True, '1', 0, False), ('message', True, '1', 1, True)]
            cases.extend(('message', True, '1', kind, False) for kind in (6, 8, 9, 10, 11, 12))
            for rule, succeeded, target, kind, delivered in cases:
                with self.subTest(rule=rule, succeeded=succeeded, target=target, kind=kind):
                    http.text = json.dumps({'code': 200 if succeeded else 400, 'data': succeeded, 'msg_ids': []})
                    image.return_value = audio.return_value = {'result': 'success' if succeeded else 'error'}
                    preset = {'model': 'model', 'functions': [{'name': 'deliver', 'function_call': {
                        'method': 'post', 'url': urls.get(rule, 'https://example.test/offline'),
                        'response_rules': [] if rule in urls else [rule], 'headers': {'app_id': 'app'},
                        'body': {'type': 1, 'from_user_id': '2', 'targets': [target, '4'],
                                 'content_type': kind, 'content': '查询结果' if str(kind) == '0' else '',
                                 'related_mid': 123}}}]}
                    initial = {'result': 'ok', 'reply': '', 'tool_calls': [tool]}
                    with mock.patch.object(m, 'chat_or_force_function_call', return_value={'result': 'ok', 'reply': ''}):
                        result = m.run_chat_tools('app', config, 'openai', {}, {}, m.Prompt(preset, False, {}),
                                                  m.ModelResponse(initial, preset, None), {}, {}, 'share', {}, {})
                    reply = m.build_reply_result(config, 'openai', 'model', result)
                    self.assertEqual(delivered, result.client_reply_sent)
                    self.assertEqual('' if delivered else '异常回复', reply.empty_notice)

            self.assertFalse(m.is_visible_im_message({'content_type': 0, 'content': '  '}))
            card = {'bmx_card_v1': [{'type': 'text', 'text': '卡片正文'}]}
            self.assertTrue(m.is_visible_im_message({'content_type': 0, 'ext': json.dumps(card)}))

    def test_im_multi_choice_stream_counts_all_text_and_sends_only_primary(self):
        m = importlib.import_module('openai_service')
        primary, other = '今天出门记得带上一把伞', 'second candidate'
        preset = {'model': 'model', 'messages': [{'role': 'user', 'content': '问'}], 'n': 2}
        with ExitStack() as stack:
            clock = stack.enter_context(mock.patch.object(m.time, 'time', return_value=1000))
            send = stack.enter_context(mock.patch.object(m, 'replyMessageSync', return_value=42))
            update = stack.enter_context(mock.patch.object(m, 'replyMessageOperAsync'))

            def chunks():
                clock.return_value += 5
                yield {'choices': [{'index': 1, 'delta': {'content': other}, 'finish_reason': 'stop'},
                                   {'index': 0, 'delta': {'content': primary}, 'finish_reason': 'stop'}],
                       'usage': {'prompt_tokens': 3200, 'completion_tokens': 4000}}

            result, ledger, dispatch = self._run_im_stream(stack, 'azure', preset,
                {'result': 'ok', 'reply': '', 'reply_generator': chunks()})
            send.assert_called_once()
            self.assertEqual(primary, send.call_args.args[1])
            update.assert_not_called()
            self.assertEqual(primary, result['reply'])
            dispatch.assert_not_called()
            ledger.assert_called_once()
            self.assertEqual({'message_count': 1, 'total_tokens': 7200,
                              'text_size': len(('问' + primary + other).encode('utf-8'))},
                             ledger.call_args.args[5])

    def test_im_multi_choice_dispatches_only_primary_tool_and_uses_frame_usage(self):
        calls = [{'id': 'c' + str(i), 'function': {'name': 'lookup', 'arguments': '{}'}} for i in range(2)]
        choices = [{'index': i, 'delta': {'tool_calls': [calls[i]]}, 'finish_reason': 'tool_calls'}
                   for i in (1, 0)]
        response = {'result': 'ok', 'reply': '', 'reply_generator': iter([
            {'choices': choices, 'usage': {'prompt_tokens': 3200, 'completion_tokens': 4000}}])}
        with ExitStack() as stack:
            _, ledger, dispatch = self._run_im_stream(stack, 'azure', {'model': 'model', 'messages': [], 'n': 2}, response)
            dispatch.assert_called_once()
            self.assertEqual('c0', dispatch.call_args.args[2]['id'])
            ledger.assert_called_once()
            self.assertEqual(7200, ledger.call_args.args[5]['total_tokens'])

    def test_api_stream_read_failure_and_unterminated_last_event(self):
        from requests.exceptions import ChunkedEncodingError
        line = b'data: {"choices":[{"index":0,"delta":{"content":"partial"}}]}'
        for vendor in ('openai', 'azure'):
            for has_text, separator, read_error in ((False, False, True), (True, True, True),
                                                    (True, False, True), (True, False, False)):
                with self.subTest(vendor=vendor, text=has_text, separator=separator, error=read_error), ExitStack() as stack:
                    def wire_chunks():
                        if has_text:
                            yield line + b'\n'
                        if separator:
                            yield b'\n'
                        if read_error:
                            raise ChunkedEncodingError('offline interruption')
                    stream, ledger = self._api_stream(stack, vendor, [], True, wire_chunks=wire_chunks())
                    body = ''.join(stream)
                    self.assertTrue(body.endswith('\n\n'))
                    events = [json.loads(event.removeprefix('data: ')) for event in body.rstrip().split('\n\n')]
                    self.assertEqual('stream_error', events[-1]['error']['code'])
                    self.assertEqual(['partial'] if has_text else [],
                                     [c['delta']['content'] for event in events[:-1] for c in event['choices']])
                    self.assertEqual(int(has_text), ledger.call_count)
                    if has_text:
                        self.assertEqual(1610, ledger.call_args.args[5]['total_tokens'])

    def test_api_stream_merges_snapshots_and_respects_usage_option(self):
        chunks = [
            {'choices': [{'delta': {'content': '收到'}}], 'usage': {'total_tokens': 3200, 'completion_tokens': 0}},
            {'choices': [{'delta': {}, 'finish_reason': 'length'}], 'usage': {'completion_tokens': 4000}},
            {'choices': [], 'usage': {'prompt_tokens': None}},
        ]
        expected = {'prompt_tokens': 3200, 'completion_tokens': 4000, 'total_tokens': 7200}
        for vendor in ('openai', 'moonshot'):
            for include in (True, False, None):
                with self.subTest(vendor=vendor, include=include), ExitStack() as stack:
                    stream, ledger = self._api_stream(stack, vendor, chunks, include)
                    events = [line.strip()[5:].strip() for line in stream if line.startswith('data:')]
                    self.assertEqual('[DONE]', events.pop())
                    frames = [json.loads(event) for event in events]
                    choices = [choice for frame in frames for choice in frame['choices']]
                    self.assertEqual('收到', ''.join(choice['delta'].get('content', '') for choice in choices))
                    self.assertEqual('length', choices[-1]['finish_reason'])
                    self.assertEqual([expected] if include else [], [f['usage'] for f in frames if 'usage' in f])
                    ledger.assert_called_once()
                    self.assertEqual(expected, ledger.call_args.args[6]['usage'])
                    self.assertEqual(7200, ledger.call_args.args[5]['total_tokens'])
                    self.assertEqual(4, ledger.call_args.args[3])

    def test_forwarded_stream_keeps_tool_calls_and_vendor_usage_details(self):
        tool = {'index': 0, 'id': 'call-1', 'type': 'function', 'function': {'name': 'lookup', 'arguments': '{}'}}
        choices = [{'index': 0, 'delta': {'tool_calls': [tool]}, 'finish_reason': 'tool_calls'}]
        details = {'cached_tokens': 1200}
        chunks = [{'id': 'stream-1', 'choices': choices, 'usage': {'input_tokens': 3200, 'output_tokens': 0}},
                  {'id': 'stream-1', 'choices': [], 'usage': {'completion_tokens': 4000, 'prompt_tokens_details': details}}]
        for include in (False, True):
            with self.subTest(include=include), ExitStack() as stack:
                stream, ledger = self._api_stream(stack, 'openai', chunks, include)
                frames = [json.loads(line[5:]) for line in stream if line.startswith('data: {')]
                self.assertEqual({'id': 'stream-1', 'choices': choices}, frames[0])
                ledger.assert_called_once()
                if include:
                    usage = dict(ledger.call_args.args[6]['usage'], prompt_tokens_details=details)
                    self.assertEqual([{'id': 'stream-1', 'choices': [], 'usage': usage}], frames[1:])
                else:
                    self.assertEqual([], frames[1:])

    def test_api_stream_settles_once_when_closed_and_returns_billed_estimate(self):
        chunks = [{'choices': [{'delta': {'content': '收到'}}], 'usage': {'prompt_tokens': 3200}}]
        expected = {'prompt_tokens': 3200, 'completion_tokens': 10, 'total_tokens': 3210}
        for vendor in ('openai', 'moonshot'):
            for close_at in ('content', 'usage', 'done', 'eof'):
                with self.subTest(vendor=vendor, close_at=close_at), ExitStack() as stack:
                    stream, ledger = self._api_stream(stack, vendor, chunks, True)
                    returned_usage = []
                    for line in stream:
                        if not line.startswith('data:'):
                            continue
                        payload = line[5:].strip()
                        if payload == '[DONE]':
                            ledger.assert_called_once()
                            if close_at == 'done':
                                break
                            continue
                        frame = json.loads(payload)
                        if 'usage' in frame:
                            returned_usage.append(frame['usage'])
                            ledger.assert_called_once()
                            if close_at == 'usage':
                                break
                        elif close_at == 'content':
                            self.assertEqual('收到', frame['choices'][0]['delta']['content'])
                            break
                    stream.close()
                    ledger.assert_called_once()
                    self.assertEqual(expected, ledger.call_args.args[6]['usage'])
                    self.assertEqual(3210, ledger.call_args.args[5]['total_tokens'])
                    self.assertEqual([] if close_at == 'content' else [expected], returned_usage)

    def test_stream_close_after_new_output_uses_received_text_or_tool_arguments(self):
        m = importlib.import_module('openai_service')
        for vendor in ('openai', 'claude'):
            for output in ({'content': 'x' * 4000},
                           {'tool_calls': [{'index': 0, 'id': 'call',
                                            'function': {'name': 'f', 'arguments': 'x' * 4000}}]}):
                with self.subTest(vendor=vendor, output=list(output)), ExitStack() as stack:
                    chunks = [
                        {'choices': [{'delta': {'role': 'assistant'}}],
                         'usage': {'prompt_tokens': 3200, 'completion_tokens': 1}},
                        {'choices': [{'delta': output}]},
                        {'choices': [], 'usage': {'total_tokens': 9999}},
                    ]
                    stream, ledger = self._api_stream(stack, vendor, chunks, True)
                    def count(app, message, model, provider):
                        return len(message['content']) + sum(
                            len(call['function']['arguments']) for call in message.get('tool_calls', []))
                    stack.enter_context(mock.patch.object(m, 'calcMessageTokens', side_effect=count))
                    for line in stream:
                        if line.startswith('data: {') and 'xxxx' in line:
                            break
                    stream.close()
                    ledger.assert_called_once()
                    self.assertEqual({'prompt_tokens': 3200, 'completion_tokens': 4000, 'total_tokens': 7200},
                                     ledger.call_args.args[6]['usage'])
                    self.assertEqual(4, ledger.call_args.args[3])

    def test_total_only_snapshot_is_a_floor_until_new_usage_arrives(self):
        chunks = [{'choices': [], 'usage': {'total_tokens': 7200}},
                  {'choices': [{'delta': {'content': 'received'}}]}]
        for tail, expected in ((None, (1600, 5600)), ({'completion_tokens': 20}, (7180, 20)),
                               ({'prompt_tokens': 1700}, (1700, 5500)),
                               ({'total_tokens': 7300, 'prompt_tokens': 1800}, (1800, 5500))):
            with self.subTest(tail=tail), ExitStack() as stack:
                frames = chunks if tail is None else chunks + [{'choices': [], 'usage': tail}]
                stream, ledger = self._api_stream(stack, 'openai', frames, True)
                if tail is None:
                    next(line for line in stream if 'received' in line)
                    stream.close()
                else:
                    returned = [json.loads(line[5:])['usage'] for line in stream if '"usage"' in line]
                ledger.assert_called_once()
                usage = {'prompt_tokens': expected[0], 'completion_tokens': expected[1],
                         'total_tokens': sum(expected)}
                self.assertEqual(usage, ledger.call_args.args[6]['usage'])
                self.assertEqual(4, ledger.call_args.args[3])
                if tail is not None:
                    self.assertEqual([usage], returned)

    def _run_im_stream(self, stack, vendor, preset, response, tool_result=None, tool_action=None):
        m = importlib.import_module('openai_service')
        model = {'type': 'chat', 'model': preset['model'], 'token_limit': 1000, 'vendor': vendor, 'quota': 1, 'api_key_type': 'share'}
        stack.enter_context(mock.patch.object(m, 'build_openclaw_reply_ext', return_value={}))
        stack.enter_context(mock.patch.object(m, 'add_debug_message'))
        stack.enter_context(mock.patch.object(m.lanying_redis, 'get_redis_connection', return_value=mock.Mock(), create=True))
        ledger = stack.enter_context(mock.patch.object(m, '_record_quota_statistics', return_value=False))
        dispatch = stack.enter_context(mock.patch.object(m, 'handle_function_call',
            side_effect=tool_action, return_value=tool_result or {'result': 'ok', 'deferred_client_tool': True}))
        result = m.run_chat_tools('app', {'product_id': 1}, vendor, {}, model, m.Prompt(preset, False, {}),
                                  m.ModelResponse(response, preset, None), {}, {}, 'share', {}, {})
        return result.response, ledger, dispatch

    def test_im_vendor_error_frame_without_work_is_free(self):
        error = {'error': {'message': 'unavailable'}}
        cases = [(vendor, 'data: ', error) for vendor in ('aliyun', 'ppinfra', 'siliconflow', 'volcengine')]
        cases += [('minimax', 'data: ', {'base_resp': {'status_code': 1008, 'status_msg': 'unavailable'}}),
                  ('baidu', '', {'error_code': 17, 'error_msg': 'unavailable'}),
                  ('baidu', 'data: ', {'error_code': 17, 'error_msg': 'unavailable'})]
        preset = {'model': 'model', 'stream': True, 'messages': []}
        for vendor, prefix, frame in cases:
            with self.subTest(vendor=vendor, prefix=prefix), ExitStack() as stack:
                adapter = importlib.import_module('lanying_vendor_' + vendor)
                upstream = mock.Mock(status_code=200)
                upstream.iter_content.return_value = [(prefix + json.dumps(frame) + '\n\n').encode(), b'data: [DONE]\n\n']
                stack.enter_context(mock.patch.object(adapter.requests, 'request', return_value=upstream))
                if vendor == 'baidu':
                    stack.enter_context(mock.patch.object(adapter, 'get_access_token', return_value='offline'))
                response = adapter.chat({'api_key': 'k', 'secret_key': 's', 'api_group_id': 'g',
                                         'bot_name': 'bot', 'user_name': 'user'}, preset, {'url': 'offline'})
                result, ledger, dispatch = self._run_im_stream(stack, vendor, preset, response)
                self.assertEqual(('error', 'stream_error'), (result['result'], result['reason']))
                ledger.assert_not_called()
                dispatch.assert_not_called()

    def test_stream_eof_without_finish_or_done_never_completes_tools(self):
        role = {'choices': [{'delta': {'role': 'assistant'}}]}
        tool = {'choices': [{'delta': {'tool_calls': [
            {'index': 0, 'id': 'c', 'function': {'name': 'lookup', 'arguments': '{}'}}]}}]}
        finish = {'choices': [{'delta': {}, 'finish_reason': 'tool_calls'}]}
        adapter = importlib.import_module('lanying_vendor_aliyun')
        m = importlib.import_module('openai_service')
        preset = {'messages': [], 'model': 'model', 'stream': True}
        for chunks, done, successful, charged in (([role], False, False, False), ([tool], False, False, True),
                                                  ([tool, finish], False, True, True), ([tool], True, True, True)):
            with self.subTest(chunks=chunks, done=done), ExitStack() as stack:
                upstream = mock.Mock(status_code=200)
                frames = [('data: ' + json.dumps(chunk) + '\n\n').encode() for chunk in chunks]
                upstream.iter_content.return_value = frames + ([b'data: [DONE]\n\n'] if done else [])
                stack.enter_context(mock.patch.object(adapter.requests, 'request', return_value=upstream))
                response = adapter.chat({'api_key': 'offline'}, preset, {})
                stack.enter_context(mock.patch.object(m, 'calcMessageTokens', return_value=10))
                stack.enter_context(mock.patch.object(m, 'calcMessagesTokens', return_value=1600))
                result, ledger, dispatch = self._run_im_stream(stack, 'aliyun', preset, response)
                self.assertEqual('ok' if successful else 'error', result['result'])
                self.assertEqual(int(successful), dispatch.call_count)
                self.assertEqual(int(charged), ledger.call_count)
            for vendor in ('aliyun', 'openai'):
                with self.subTest(vendor=vendor, chunks=chunks, done=done), ExitStack() as stack:
                    stream, ledger = self._api_stream(stack, vendor, chunks, True, done=done)
                    lines = list(stream)
                    frames = [json.loads(line[5:]) for line in lines if line.startswith('data: {')]
                    self.assertEqual(not successful, any('error' in frame for frame in frames))
                    if not successful:
                        self.assertFalse(any('[DONE]' in line for line in lines))
                        self.assertFalse(any(choice.get('finish_reason') for frame in frames
                                             for choice in frame.get('choices', [])))
                    self.assertEqual(int(charged), ledger.call_count)

    def test_later_usage_component_exceeding_old_total_estimates_only_missing_side(self):
        for vendor in ('openai', 'aliyun'):
            for counts, expected in (({'completion_tokens': 7200}, (1600, 7200)),
                                     ({'prompt_tokens': 7200}, (7200, 10))):
                with self.subTest(vendor=vendor, counts=counts), ExitStack() as stack:
                    chunks = [{'choices': [], 'usage': {'total_tokens': 3200}},
                              {'choices': [{'delta': {}, 'finish_reason': 'stop'}], 'usage': counts}]
                    stream, ledger = self._api_stream(stack, vendor, chunks, True)
                    returned = [json.loads(line[5:])['usage'] for line in stream if '"usage"' in line]
                    actual = {'prompt_tokens': expected[0], 'completion_tokens': expected[1],
                              'total_tokens': sum(expected)}
                    self.assertEqual([actual], returned)
                    ledger.assert_called_once()
                    self.assertEqual(actual, ledger.call_args.args[6]['usage'])
                    self.assertEqual(4, ledger.call_args.args[3])

    def test_im_interruption_notifies_once_and_finishes_the_visible_message(self):
        m = importlib.import_module('openai_service')
        notice = '回复生成中断，请重试。'
        for visible in (False, True):
            with self.subTest(visible=visible), ExitStack() as stack:
                stack.enter_context(mock.patch.object(m, 'calcMessageTokens', return_value=10))
                stack.enter_context(mock.patch.object(m, 'calcMessagesTokens', return_value=1600))
                clock = stack.enter_context(mock.patch.object(m.time, 'time', return_value=1000))
                stack.enter_context(mock.patch.object(m.time, 'sleep'))
                stack.enter_context(mock.patch.object(m, 'add_ai_message_cnt'))
                start = stack.enter_context(mock.patch.object(m, 'replyMessageSync', return_value=42))
                replace = stack.enter_context(mock.patch.object(m, 'replyMessageOperAsync'))
                send = stack.enter_context(mock.patch.object(m, 'replyMessageAsync'))
                def source():
                    if visible:
                        clock.return_value += 5
                        yield {'content': '这是已经发送到客户端的正文'}
                        yield {'content': '和缓冲的结尾'}
                    yield {'error': {'message': 'upstream error'}}
                response = {'result': 'ok', 'reply': '', 'reply_generator': source()}
                result, ledger, dispatch = self._run_im_stream(stack, 'aliyun', {'model': 'model', 'messages': []}, response)
                m.emit_chat_handler_result({}, {'appId': 'app', 'type': 'CHAT'}, m.normalize_chat_handler_result(result))
                dispatch.assert_not_called()
                self.assertEqual(int(visible), ledger.call_count)
                if visible:
                    start.assert_called_once()
                    replace.assert_called_once()
                    _, msg_id, operation, content, ext, _, online_only = replace.call_args.args
                    self.assertEqual((42, 12, False), (msg_id, operation, online_only))
                    self.assertEqual('这是已经发送到客户端的正文和缓冲的结尾' + '\n\n' + notice, content)
                    self.assertTrue(ext['ai']['finish'])
                    self.assertEqual('error', ext['ai']['result'])
                    send.assert_not_called()
                else:
                    start.assert_not_called()
                    replace.assert_not_called()
                    send.assert_called_once()
                    self.assertEqual(notice, send.call_args.args[1])

    def test_visible_im_message_finishes_when_tool_continuation_fails(self):
        m = importlib.import_module('openai_service')
        for raised in (False, True):
            with self.subTest(raised=raised), ExitStack() as stack:
                clock = stack.enter_context(mock.patch.object(m.time, 'time', return_value=1000))
                stack.enter_context(mock.patch.object(m.time, 'sleep'))
                stack.enter_context(mock.patch.object(m, 'add_ai_message_cnt'))
                stack.enter_context(mock.patch.object(m, 'replyMessageSync', return_value=42))
                replace = stack.enter_context(mock.patch.object(m, 'replyMessageOperAsync'))
                send = stack.enter_context(mock.patch.object(m, 'replyMessageAsync'))
                def source():
                    clock.return_value += 5
                    yield {'content': '这段文本已经发到了客户端'}
                    yield {'tool_calls': [{'id': 'c', 'function': {'name': 'lookup', 'arguments': '{}'}}],
                           'finish_reason': 'tool_calls', 'usage': {'prompt_tokens': 3200, 'completion_tokens': 40}}
                response = {'result': 'ok', 'reply': '', 'reply_generator': source()}
                failure = {'result': 'error', 'code': 'message_too_long', 'msg': '工具结果超出上下文长度。'}
                preset = {'model': 'model', 'messages': [{'role': 'user', 'content': '当前请求'}], 'max_tokens': 50}
                stack.enter_context(mock.patch.object(m.lanying_config, 'get_message_too_long',
                                                      return_value=failure['msg'], create=True))
                stack.enter_context(mock.patch.object(m, 'calcMessageTokens', return_value=90))
                stack.enter_context(mock.patch.object(m, 'calcMessagesTokens',
                    side_effect=lambda app, messages, *_: 800 + 90 * (len(messages) - 1)))
                def continue_tool(app, config, tool, preset, key_type, model, vendor, prep, messages, subs, ext, **kwargs):
                    return m._append_function_result_and_continue(app, config, tool, tool['id'], preset, model,
                                                                  vendor, prep, messages, {'result': 'ok'}, True)
                result, ledger, dispatch = self._run_im_stream(stack, 'azure', preset, response, tool_result=failure,
                                                              tool_action=continue_tool if raised else None)
                dispatch.assert_called_once()
                ledger.assert_called_once()
                replace.assert_called_once()
                _, msg_id, operation, content, ext, _, online_only = replace.call_args.args
                self.assertEqual((42, 12, False), (msg_id, operation, online_only))
                self.assertEqual('这段文本已经发到了客户端\n\n' + failure['msg'], content)
                self.assertTrue(ext['ai']['finish'])
                self.assertEqual('message_too_long', ext['ai']['error_code'])
                m.emit_chat_handler_result({}, {'appId': 'app', 'type': 'CHAT'}, m.normalize_chat_handler_result(result))
                send.assert_not_called()

    def test_failed_im_stream_bills_reported_work_without_dispatching_tools(self):
        tool = {'tool_calls': [{'index': 0, 'id': 'call', 'function': {'name': 'lookup', 'arguments': '{}'}}]}
        usage = {'prompt_tokens': 3200, 'completion_tokens': 4000}
        for prefix in ([], [tool]):
            with self.subTest(tool=bool(prefix)), ExitStack() as stack:
                response = {'result': 'ok', 'reply': '', 'reply_generator': iter([
                    *prefix, {'usage': usage}, {'error': {'message': 'unavailable'}}])}
                result, ledger, dispatch = self._run_im_stream(stack, 'openai', {'model': 'model', 'messages': []}, response)
                self.assertEqual('error', result['result'])
                self.assertNotIn('tool_calls', result)
                dispatch.assert_not_called()
                ledger.assert_called_once()
                self.assertEqual(7200, ledger.call_args.args[5]['total_tokens'])
                self.assertEqual(4, ledger.call_args.args[3])

    def test_native_anthropic_tool_stream_accounts_for_received_arguments(self):
        m = importlib.import_module('openai_service')
        events = importlib.import_module('anthropic.types')
        preset = {'model': 'model', 'stream': True, 'messages': []}
        arguments = json.dumps({'text': 'x' * 18000})
        start = mock.Mock(spec=events.RawMessageStartEvent)
        start.message = types.SimpleNamespace(usage=types.SimpleNamespace(input_tokens=3200, output_tokens=1))
        block = mock.Mock(spec=events.RawContentBlockStartEvent, index=1)
        block.content_block = types.SimpleNamespace(type='tool_use', id='c', name='lookup', input={})
        parts = [mock.Mock(spec=events.RawContentBlockDeltaEvent, index=1,
                           delta=types.SimpleNamespace(type='input_json_delta', partial_json=part))
                 for part in (arguments[:-1], arguments[-1:])]
        stop = mock.Mock(spec=events.RawMessageDeltaEvent)
        stop.usage = types.SimpleNamespace(output_tokens=4000)
        stop.delta = types.SimpleNamespace(stop_reason='tool_use')
        for vendor in ('claude', 'aws'):
            for ending in ('exception', 'eof', 'length', 'complete'):
                with self.subTest(vendor=vendor, ending=ending), ExitStack() as stack:
                    adapter = importlib.import_module('lanying_vendor_' + vendor)
                    def sdk_stream():
                        yield from (start, block, parts[0])
                        if ending == 'exception':
                            raise OSError('upstream interrupted')
                        if ending == 'length':
                            yield mock.Mock(spec=events.RawMessageDeltaEvent, usage=stop.usage,
                                            delta=types.SimpleNamespace(stop_reason='max_tokens'))
                        if ending == 'complete':
                            yield from (parts[1], stop)
                    source = sdk_stream()
                    stack.enter_context(mock.patch.object(adapter.anthropic, 'Stream', type(source)))
                    factory = (mock.patch.object(adapter.anthropic, 'Anthropic') if vendor == 'claude'
                               else mock.patch.object(adapter, 'AnthropicBedrock'))
                    stack.enter_context(factory).return_value.messages.create.return_value = source
                    estimate = stack.enter_context(mock.patch.object(m, 'calcMessageTokens', return_value=4000))
                    response = adapter.chat({'api_key': 'k', 'aws_access_key': 'k', 'aws_secret_key': 's',
                                             'region': 'us-west-2'}, preset, {})
                    result, ledger, dispatch = self._run_im_stream(stack, vendor, preset, response)
                    ledger.assert_called_once()
                    self.assertEqual(7200, ledger.call_args.args[5]['total_tokens'])
                    self.assertEqual(4, ledger.call_args.args[3])
                    if ending == 'complete':
                        estimate.assert_not_called()
                        dispatch.assert_called_once()
                        self.assertEqual(arguments, dispatch.call_args.args[2]['function']['arguments'])
                    else:
                        self.assertEqual('error', result['result'])
                        dispatch.assert_not_called()
                        if ending == 'length':
                            estimate.assert_not_called()
                        else:
                            estimate.assert_called_once()
                            self.assertEqual(arguments[:-1], estimate.call_args.args[1]['tool_calls'][0]['function']['arguments'])

    def test_stale_output_estimate_respects_provider_floor_until_final_usage(self):
        m = importlib.import_module('openai_service')
        start = {'choices': [], 'usage': {'prompt_tokens': 3200, 'completion_tokens': 200}}
        text = {'choices': [{'delta': {'content': 'next'}}]}
        final = {'choices': [], 'usage': {'completion_tokens': 201}}
        for chunks, expected in (([start, text], 200), ([start, text, final], 201)):
            with self.subTest(expected=expected), ExitStack() as stack:
                stream, ledger = self._api_stream(stack, 'openai', chunks, True)
                estimate = stack.enter_context(mock.patch.object(m, 'calcMessageTokens', return_value=10))
                list(stream)
                ledger.assert_called_once()
                self.assertEqual(expected, ledger.call_args.args[6]['usage']['completion_tokens'])
                self.assertEqual(1 if expected == 200 else 0, estimate.call_count)

    def test_im_stream_failure_before_output_is_free_and_partial_reply_is_billed(self):
        m = importlib.import_module('openai_service')
        preset = {'model': 'model', 'messages': []}
        def interrupted(deltas):
            yield from deltas
            raise RuntimeError('upstream unavailable')
        for deltas, expected_total in (([], None), ([
                {'usage': {'prompt_tokens': 3200, 'completion_tokens': 1}},
                {'content': 'received'}], 7200)):
            with self.subTest(expected_total=expected_total), ExitStack() as stack:
                stack.enter_context(mock.patch.object(m, 'build_openclaw_reply_ext', return_value={}))
                stack.enter_context(mock.patch.object(m, 'calcMessageTokens', return_value=4000))
                bill = stack.enter_context(mock.patch.object(m, 'add_message_statistic'))
                response = {'result': 'ok', 'reply': '', 'reply_generator': interrupted(deltas)}
                result = m.run_chat_tools('app', {}, 'claude', {}, {'type': 'chat'}, m.Prompt(preset, False, {}),
                                          m.ModelResponse(response, preset, None), {}, {}, 'share', {}, {})
                if expected_total is None:
                    bill.assert_not_called()
                    self.assertEqual('error', result.response['result'])
                else:
                    bill.assert_called_once()
                    self.assertEqual(expected_total, bill.call_args.args[3]['usage']['total_tokens'])

    def test_stream_error_only_skips_quota_but_partial_work_is_charged(self):
        error = {'error': {'type': 'server_error', 'message': 'unavailable'}}
        role = {'choices': [{'delta': {'role': 'assistant'}}]}
        for vendor in ('openai', 'moonshot'):
            for prefix, total in (([role], None),
                                  ([dict(role, usage={'total_tokens': 0})], None),
                                  ([dict(role, usage={'prompt_tokens': 3200})], 3200),
                                  ([{'choices': [{'delta': {'content': 'partial'}}]}], 1610)):
                with self.subTest(vendor=vendor, total=total), ExitStack() as stack:
                    stream, ledger = self._api_stream(stack, vendor, [*prefix, error], True)
                    frames = [json.loads(line[5:]) for line in stream if line.startswith('data: {')]
                    self.assertIn(error, frames)
                    self.assertFalse(any('usage' in frame for frame in frames))
                    if total is None:
                        ledger.assert_not_called()
                    else:
                        ledger.assert_called_once()
                        self.assertEqual(total, ledger.call_args.args[5]['total_tokens'])

    def test_stream_estimates_each_choice_and_keeps_tool_indices_separate(self):
        m = importlib.import_module('openai_service')
        def choice(index, text, args):
            return {'index': index, 'delta': {'content': text, 'tool_calls': [
                {'index': 0, 'function': {'arguments': args}}]}}
        chunks = [
            {'choices': [choice(0, 'A', 'ab'), choice(1, 'B' * 3998, 'cd')], 'usage': {'prompt_tokens': 3200}},
            {'choices': [choice(1, 'C', 'ef'), choice(0, '', 'gh')]},
        ]
        with ExitStack() as stack:
            stream, ledger = self._api_stream(stack, 'openai', chunks, True)
            def count(app, message, model, vendor):
                return len(message['content']) + len(message['tool_calls'][0]['function']['arguments'])
            counter = stack.enter_context(mock.patch.object(m, 'calcMessageTokens', side_effect=count))
            frames = [json.loads(line[5:]) for line in stream if line.startswith('data: {')]
            self.assertEqual([c['choices'] for c in chunks], [f['choices'] for f in frames[:-1]])
            messages = [call.args[1] for call in counter.call_args_list]
            self.assertEqual([('A', 'abgh'), ('B' * 3998 + 'C', 'cdef')],
                             [(msg['content'], msg['tool_calls'][0]['function']['arguments']) for msg in messages])
            self.assertEqual({'prompt_tokens': 3200, 'completion_tokens': 4008, 'total_tokens': 7208},
                             frames[-1]['usage'])
            ledger.assert_called_once()
            self.assertEqual(frames[-1]['usage'], ledger.call_args.args[6]['usage'])
            self.assertEqual(4, ledger.call_args.args[3])

    def test_rewritten_sse_http_headers_match_the_streamed_body(self):
        from flask import Response, request
        from requests import Response as UpstreamResponse
        from werkzeug.datastructures import Headers
        from werkzeug.http import remove_hop_by_hop_headers
        from test_embedding_submission import load_functions
        service = mock.Mock()
        app = Flask(__name__)
        ns = dict(app=app, Response=Response, request=request, Headers=Headers,
                  remove_hop_by_hop_headers=remove_hop_by_hop_headers, get_service_module=lambda _: service)
        load_functions('lanying_connector.py', {'rewritten_openai_headers', 'openai_stream_response', 'openai_request', 'openai_form_request'}, ns)
        for path, handler in (('/v1/chat/completions', 'openai_request'), ('/v1/images/edits', 'openai_form_request')):
            app.add_url_rule(path, handler, ns[handler], methods=['POST'])
        upstream = UpstreamResponse()
        upstream.status_code = 200
        upstream.headers.update({
            'Content-Length': '1', 'Content-Encoding': 'gzip', 'Transfer-Encoding': 'chunked',
            'ETag': 'old', 'Connection': 'keep-alive, X-Upstream', 'X-Upstream': 'internal',
            'X-Request-Id': 'request-id'})
        for path in ('/v1/chat/completions', '/v1/images/edits'):
            with self.subTest(path=path), ExitStack() as stack:
                chunks = [{'choices': [{'delta': {'content': 'answer'}, 'finish_reason': 'stop'}]}]
                stream, ledger = self._api_stream(stack, 'openai', chunks, True)
                service.handle_request.return_value = {'result': 'ok', 'response': upstream, 'iter': lambda: stream}
                with app.test_client().post(path, buffered=False) as response:
                    self.assertEqual(200, response.status_code)
                    self.assertEqual('text/event-stream', response.mimetype)
                    self.assertEqual('request-id', response.headers['X-Request-Id'])
                    for header in ('Content-Length', 'Content-Encoding', 'Transfer-Encoding', 'ETag', 'Connection', 'X-Upstream'):
                        self.assertNotIn(header, response.headers)
                    body = response.get_data(as_text=True)
                    self.assertIn('answer', body)
                    self.assertIn('"usage"', body)
                    self.assertTrue(body.endswith('data: [DONE]\n\n'))
                    ledger.assert_called_once()

    def test_group_history_card_reaches_text_model_with_unread_image_markers(self):
        m = importlib.import_module('openai_service')
        msg = m.normalize_card_message(self.card_message('GROUPCHAT'))
        config = dict(self.card_config('GROUPCHAT', 'off'), reply_from='200')
        cfg = {'model': 'text-only', 'support_vision': False, 'token_limit': 40000, 'type': 'chat'}
        preset = {'model': 'text-only', 'max_tokens': 100}
        history = {'content': msg['content'], 'metadata': m.make_metadata_from_msg(msg),
                   'from': '100', 'type': 'group', 'time': int(time.time())}
        for cached in (msg, None):
            with self.subTest(cached=bool(cached)), ExitStack() as stack:
                stack.enter_context(mock.patch.object(m, 'reversed_group_history_generator', return_value=iter([history])))
                stack.enter_context(mock.patch.object(m, 'get_im_message', return_value=cached))
                stack.enter_context(mock.patch.object(m, 'calcMessagesTokens', return_value=100))
                stack.enter_context(mock.patch.object(m, 'calcMessageTokens', return_value=20))
                stack.enter_context(mock.patch.object(m.lanying_vendor, 'get_chat_model_config', return_value=cfg, create=True))
                chat = stack.enter_context(mock.patch.object(m.lanying_vendor, 'chat', create=True,
                    return_value={'result': 'ok', 'reply': '收到', 'usage': {'total_tokens': 50}}))
                resolver = stack.enter_context(mock.patch.object(m.lanying_im_api, 'get_card_image_download_url', create=True))
                loaded = m.loadGroupHistory(config, 'app', None, 'group-key', '今天下雨了', [],
                                            int(time.time()), preset, {}, cfg, 'vendor')
                prompt = m.build_chat_prompt(config, 'GROUPCHAT', preset, list(loaded['data']), [], [], {})
                m.invoke_chat_model('app', config, 'vendor', {}, cfg, prompt)
                self.assertEqual('[图片未读取：图片识别未开启]\n[图片未读取：图片识别未开启]\n今天下雨了',
                                 chat.call_args.args[3]['messages'][0]['content'])
                self.assertEqual(msg['content'], history['content'])
                resolver.assert_not_called()

    def test_expired_group_card_only_replaces_image_lines_in_its_own_row(self):
        m = importlib.import_module('openai_service')
        config = self.card_config('GROUPCHAT', 'off')
        content = '[图片][image_id:card-1] 前文提到[图片]\n[图片]\n今天下雨了\n[图片]\n后文'
        with mock.patch.object(m, 'get_im_message', return_value=None) as lookup:
            self.assertEqual('前文提到[图片]\n[图片未读取：图片识别未开启]\n今天下雨了\n[图片未读取：图片识别未开启]\n后文',
                             m.group_history_card_text(config, 'app', 'card-1', content))
            self.assertEqual('[图片]', m.group_history_card_text(config, 'app', 'other', '[图片]'))
            lookup.assert_called_once_with('card-1')

    def test_fallback_usage_does_not_include_context_headroom(self):
        m = importlib.import_module('openai_service')
        with (
            mock.patch.object(m, 'calcMessagesTokens', return_value=100),
            mock.patch.object(m, 'calcMessageTokens', return_value=20),
            mock.patch.object(m.lanying_embedding, 'calc_functions_tokens', return_value=300),
            mock.patch.object(m.lanying_token_budget, 'input_budget',
                              side_effect=AssertionError('budget margin is not usage')),
        ):
            usage = m.build_fallback_usage_for_stat(
                'app', {'model': 'model', 'functions': [{'name': 'query'}]}, {'reply': 'answer'},
                {'type': 'chat', 'vendor': 'openai'})
            self.assertEqual(400, usage['prompt_tokens'])
            self.assertEqual(420, usage['total_tokens'])

    def test_missing_usage_uses_effective_tokenizer_for_stream_and_nonstream(self):
        m = importlib.import_module('openai_service')
        preset = {'model': 'gpt-4o', 'messages': []}
        cfg = {'type': 'chat', 'vendor': 'openai', 'model': 'gpt-6-luna', 'requested_model': 'gpt-4o'}
        with mock.patch.object(m, 'calcMessagesTokens', return_value=200) as inputs, \
             mock.patch.object(m, 'calcMessageTokens', return_value=3605) as outputs:
            response = {'reply': 'answer'}
            m.complete_chat_usage('app', preset, response, cfg)
            stream = m.StreamAccounting()
            stream.add_delta(0, {'content': 'answer'})
            streamed = stream.response('app', preset, 'openai', model_config=cfg)
            self.assertEqual(response['usage'], streamed['usage'])
            self.assertEqual(3805, streamed['usage']['total_tokens'])
            for counter in (inputs, outputs):
                self.assertEqual([('gpt-6-luna', 'openai')] * 2, [call.args[2:] for call in counter.call_args_list])
            self.assertEqual('gpt-4o', preset['model'])

    def test_backup_billing_does_not_change_the_next_tool_call(self):
        m = importlib.import_module('openai_service')
        primary = {'model': 'gpt-4', 'vendor': 'azure', 'quota': 39.11}
        backup = {'model': 'gpt-6-luna', 'vendor': 'openai', 'requested_model': 'gpt-4', 'quota': 0.43}
        preset = {'model': 'gpt-4', 'messages': []}
        first = {'result': 'ok', 'reply': '', '_billing_model_config': backup,
                 'tool_calls': [{'id': 'a', 'function': {'name': 'query', 'arguments': '{}'}}]}
        with (
            mock.patch.object(m, 'build_openclaw_reply_ext', return_value={}),
            mock.patch.object(m, 'add_debug_message'),
            mock.patch.object(m, 'handle_function_call', return_value={'result': 'ok', 'reply': 'next'}) as tool,
            mock.patch.object(m, 'add_message_statistic') as bill,
        ):
            m.run_chat_tools('app', {}, 'azure', {}, primary, m.Prompt(preset, False, {}),
                             m.ModelResponse(first, preset, None), {}, {}, 'share', {}, {})
            self.assertIs(primary, tool.call_args.args[5])
            self.assertEqual([backup, primary], [call.args[4] for call in bill.call_args_list])
            self.assertNotIn('_billing_model_config', first)

    def test_fallback_usage_uses_resolved_provider_tokenizer(self):
        m = importlib.import_module('openai_service')
        encoding = types.SimpleNamespace(encode=lambda text, **kwargs: list(text))
        provider = mock.Mock()
        provider.encoding_for_model.return_value = encoding
        preset = {'model': 'model', 'messages': [{'role': 'user', 'content': 'hello'}]}
        response = {'reply': 'answer'}
        model_config = {'type': 'chat', 'vendor': 'custom_vendor_1'}
        with mock.patch.object(m.lanying_vendor, 'encoding_for_model', create=True,
                               side_effect=AssertionError('provider configuration should not be read again')):
            usage = m.build_fallback_usage_for_stat('app', preset, response, model_config,
                                                     provider_module=provider)
        provider.encoding_for_model.assert_called_once_with('model')
        self.assertGreater(usage['prompt_tokens'], 0)
        self.assertGreater(usage['completion_tokens'], 0)
        self.assertEqual(usage['prompt_tokens'] + usage['completion_tokens'], usage['total_tokens'])

    def test_fallback_completion_includes_calls_but_real_usage_wins(self):
        m = importlib.import_module('openai_service')
        calls = [{'id': 'c1', 'type': 'function',
                  'function': {'name': 'query', 'arguments': '{"text":"hello"}'}}]
        with (
            mock.patch.object(m, 'calcMessagesTokens', return_value=100),
            mock.patch.object(m, 'calcMessageTokens',
                              side_effect=lambda _app, msg, *_args: 200 if msg.get('tool_calls') else 10) as count,
            mock.patch.object(m.lanying_embedding, 'calc_functions_tokens', return_value=300),
            mock.patch.object(m.lanying_vendor, 'get_chat_model_config',
                              return_value={'function_call': True}, create=True),
        ):
            preset = {'model': 'model', 'functions': [{'name': 'query'}]}
            response = {'reply': '', 'tool_calls': calls}
            usage = m.build_fallback_usage_for_stat(
                'app', preset, response, {'type': 'chat', 'vendor': 'openai'})
            self.assertEqual(600, usage['total_tokens'])
            streamed = m.stream_lines_to_response('app', preset, '', 'openai', {}, calls)
            self.assertEqual(usage, streamed['usage'])
            count.reset_mock()
            actual = {'prompt_tokens': 18, 'completion_tokens': 24, 'total_tokens': 42}
            streamed = m.stream_lines_to_response('app', preset, '', 'openai', actual, calls)
            self.assertEqual(actual, streamed['usage'])
            count.assert_not_called()

    def test_missing_stream_usage_counts_images_but_reported_usage_wins(self):
        m = importlib.import_module('openai_service')
        preset = {'model': 'gpt-5-mini', 'messages': [{'role': 'user', 'content': [
            {'type': 'image_url', 'image_url': {'url': 'https://example.com/image.jpg'}},
            {'type': 'text', 'text': '今天下雨了'}]}]}
        actual = {'prompt_tokens': 4000, 'completion_tokens': 96, 'total_tokens': 4096}
        with ExitStack() as stack:
            stack.enter_context(mock.patch.object(m.lanying_vendor, 'encoding_for_model',
                return_value=types.SimpleNamespace(encode=lambda text, **kw: list(text)), create=True))
            probe = stack.enter_context(mock.patch.object(m.lanying_image, 'calculate_tokens', return_value=1700))
            for usage in (None, {}, {'total_tokens': None}):
                with self.subTest(usage=usage):
                    result = m.stream_lines_to_response('app', preset, '收到', 'openai', usage)
                    self.assertGreater(result['usage']['prompt_tokens'], 1700)
            probe.reset_mock()
            result = m.stream_lines_to_response('app', preset, '收到', 'openai', actual)
            self.assertEqual(actual, result['usage'])
            probe.assert_not_called()

    def test_stream_tool_continuation_estimates_its_actual_request(self):
        m = importlib.import_module('openai_service')
        initial = {'model': 'gpt-5-mini', 'messages': [{'role': 'user', 'content': '旧上下文'}]}
        continuation = {'model': 'gpt-5-mini', 'stream': True, 'messages': [
            {'role': 'user', 'content': [{'type': 'image_url', 'image_url': {'url': 'https://example.com/image.jpg'}}]},
            {'role': 'tool', 'tool_call_id': 'call-1', 'content': '检索结果'}]}
        with ExitStack() as stack:
            stack.enter_context(mock.patch.object(m.lanying_vendor, 'get_chat_model_config',
                return_value={'token_limit': 400000, 'type': 'chat'}, create=True))
            count = stack.enter_context(mock.patch.object(m, 'calcMessagesTokens', return_value=5000))
            stack.enter_context(mock.patch.object(m, 'calcMessageTokens', return_value=20))
            stack.enter_context(mock.patch.object(m.lanying_vendor, 'chat',
                return_value={'result': 'ok', 'reply': '', 'reply_generator': iter([{'finish_reason': 'stop'}])}, create=True))
            response = m.chat_or_force_function_call('app', {}, 'openai', {}, continuation)
            self.assertEqual(5000, response['_estimated_prompt_tokens'])
            count.assert_called_once_with('app', continuation['messages'], 'gpt-5-mini', 'openai')
            count.reset_mock()
            stack.enter_context(mock.patch.object(m, 'add_message_statistic'))
            stack.enter_context(mock.patch.object(m, 'build_openclaw_reply_ext', return_value={}))
            result = m.run_chat_tools('app', {}, 'openai', {}, {'type': 'chat'},
                m.Prompt(initial, False, {}), m.ModelResponse(response, initial, None),
                {}, {}, 'share', {}, {})
            self.assertEqual(5020, result.response['usage']['total_tokens'])
            count.assert_not_called()

    def test_chat_usage_estimation_preserves_reported_zero_errors_and_no_cost(self):
        m = importlib.import_module('openai_service')
        zero = {'prompt_tokens': 0, 'completion_tokens': 0, 'total_tokens': 0}
        actual = {'prompt_tokens': 1800, 'completion_tokens': 200, 'total_tokens': 2000}
        for response in ({'result': 'ok', 'reply': '收到', 'usage': zero},
                         {'result': 'ok', 'reply': '收到', 'usage': actual},
                         {'result': 'ok', 'reply': '', 'no_cost': True},
                         {'result': 'error', 'reason': 'unavailable'}):
            with self.subTest(response=response), ExitStack() as stack:
                stack.enter_context(mock.patch.object(m.lanying_vendor, 'get_chat_model_config',
                    return_value={'type': 'chat', 'token_limit': 400000}, create=True))
                stack.enter_context(mock.patch.object(m, 'calcMessagesTokens', return_value=100))
                stack.enter_context(mock.patch.object(m.lanying_vendor, 'chat', return_value=response, create=True))
                fallback = stack.enter_context(mock.patch.object(m, 'build_fallback_usage_for_stat'))
                result = m.chat_or_force_function_call('app', {}, 'openai', {}, {'model': 'gpt-5-mini'})
                self.assertEqual(response.get('usage'), result.get('usage'))
                fallback.assert_not_called()

    def test_unsupported_tools_are_not_budgeted_or_estimated_as_usage(self):
        m = importlib.import_module('openai_service')
        cfg = {'token_limit': 100000, 'function_call': False,
               'model': 'claude-2.0', 'type': 'chat', 'vendor': 'claude'}
        preset = {'model': cfg['model'], 'max_tokens': 1024,
                  'functions': [{'name': 'query'}],
                  'messages': [{'role': 'user', 'content': 'current'}]}
        with (
            mock.patch.object(m.lanying_vendor, 'get_chat_model_config', return_value=cfg, create=True),
            mock.patch.object(m.lanying_vendor, 'chat',
                              return_value={'result': 'ok', 'reply': 'ok'}, create=True) as chat,
            mock.patch.object(m, 'calcMessagesTokens', return_value=88000),
            mock.patch.object(m, 'calcMessageTokens', return_value=20),
            mock.patch.object(m.lanying_embedding, 'calc_functions_tokens',
                              side_effect=AssertionError('unsupported schemas must not be counted')),
        ):
            result = m.chat_or_force_function_call('app', {}, 'claude', {}, preset)
            self.assertEqual('ok', result['result'])
            chat.assert_called_once()
            m.append_message('app', preset, cfg, {'role': 'tool', 'content': 'ok'})
            self.assertEqual([{'name': 'query'}], preset['functions'])
            usage = m.build_fallback_usage_for_stat('app', preset, {'reply': 'ok'}, cfg)
            self.assertEqual(88000, usage['prompt_tokens'])
            streamed = m.stream_lines_to_response('app', preset, 'ok', 'claude', {})
            self.assertEqual(usage, streamed['usage'])

    def test_separate_input_limit_applies_to_history_append_and_final_guard(self):
        m = importlib.import_module('openai_service')
        cfg = {'token_limit': 128000, 'input_token_limit': 96000,
               'model': 'model', 'vendor': 'vendor'}
        preset = {'model': 'model', 'max_tokens': 8192,
                  'messages': [{'role': 'user', 'content': 'current'}]}
        with (
            mock.patch.object(m, 'calcMessagesTokens', return_value=100000),
            mock.patch.object(m, 'calcMessageTokens', return_value=20),
            mock.patch.object(m.lanying_vendor, 'get_chat_model_config', return_value=cfg, create=True),
            mock.patch.object(m.lanying_vendor, 'chat', create=True) as chat,
            mock.patch.object(m.lanying_config, 'get_message_too_long',
                              return_value='too long', create=True),
        ):
            for loader in (m.loadHistory, m.loadGroupHistory):
                result = loader({'send_from': '1', 'reply_from': '2'}, 'app', None,
                                'key', 'question', [], 0, preset, {}, cfg, 'vendor')
                self.assertEqual('message_too_long', result['code'])
            result = m.chat_or_force_function_call('app', {}, 'vendor', {}, preset)
            self.assertEqual('message_too_long', result['code'])
            chat.assert_not_called()
            with self.assertRaisesRegex(ValueError, 'message_too_long'):
                m.append_message('app', preset, cfg, {'role': 'tool', 'content': 'ok'})

    def test_append_rejects_oversized_current_call_without_dropping_policy(self):
        m = importlib.import_module('openai_service')
        preset = {'model': 'model', 'max_tokens': 100, 'messages': [
            {'role': 'system', 'content': 'policy'},
            {'role': 'user', 'content': 'current'}]}
        message = {'role': 'assistant', 'content': None, 'tool_calls': [
            {'id': 'c', 'function': {'name': 'query', 'arguments': 'x' * 10000}}]}
        with (
            mock.patch.object(m, 'calcMessageTokens', return_value=10000),
            mock.patch.object(m, 'calcMessagesTokens', return_value=10100),
            mock.patch.object(m.lanying_embedding, 'calc_functions_tokens', return_value=0),
        ):
            with self.assertRaisesRegex(ValueError, 'message_too_long'):
                m.append_message('app', preset, {'model': 'model', 'vendor': 'v', 'token_limit': 1000}, message)
            self.assertEqual('policy', preset['messages'][0]['content'])
            self.assertEqual(message, preset['messages'][-1])

    def test_sol_forwarding_omits_inherited_none(self):
        m = importlib.import_module('openai_service')
        for stream in (True, False):
            request = mock.Mock(path='/v1/chat/completions')
            request.get_data.return_value = json.dumps({'model': 'openai/gpt-6.2-sol', 'messages': [],
                                                        'stream': stream, 'reasoning_effort': 'none'})
            with mock.patch.object(m.requests, 'post', create=True) as post:
                m.forward_request('app', request, {}, False, 'json', None, 'gpt-6.2-sol')
            sent = json.loads(post.call_args.kwargs['data'])
            self.assertNotIn('reasoning_effort', sent)
            self.assertEqual('gpt-6.2-sol', sent['model'])

    def test_forwarding_only_normalizes_sampling_and_budget_for_replacements(self):
        m = importlib.import_module('openai_service')
        for original in ('openai/gpt-4', 'gpt-4', 'openai/gpt-6-luna'):
            request = mock.Mock(path='/v1/chat/completions')
            request.get_data.return_value = json.dumps({'model': original, 'messages': [],
                                                        'temperature': 0.25, 'logprobs': True, 'top_logprobs': 2, 'max_tokens': 320})
            with mock.patch.object(m.requests, 'post', create=True) as post:
                m.forward_request('app', request, {}, False, 'json', None, 'gpt-6-luna')
            sent = json.loads(post.call_args.kwargs['data'])
            self.assertEqual('gpt-6-luna', sent['model'])
            if original.endswith('gpt-4'):
                self.assertNotIn('temperature', sent)
                self.assertNotIn('max_tokens', sent)
                self.assertNotIn('logprobs', sent)
                self.assertNotIn('top_logprobs', sent)
                self.assertEqual(320, sent['max_completion_tokens'])
            else:
                self.assertEqual(0.25, sent['temperature'])
                self.assertEqual(320, sent['max_tokens'])

    def test_dispatch_keeps_quota_model_when_request_crosses_cutoff(self):
        m = importlib.import_module('openai_service')
        preset = {'model': 'gpt-4o', 'messages': []}
        before = {'model': 'gpt-4o', 'token_limit': 128000, 'quota': 8}
        with mock.patch.object(m.lanying_vendor, 'get_chat_model_config', side_effect=AssertionError('reselected'), create=True), \
             mock.patch.object(m, 'calcMessagesTokens', return_value=1), \
             mock.patch.object(m.lanying_vendor, 'chat', return_value={'result': 'ok', 'reply': 'ok'}, create=True) as chat:
            m.invoke_chat_model('app', {}, 'openai', {}, before, m.Prompt(preset, False, {}))
            self.assertIs(before, chat.call_args.kwargs['model_config'])

    def test_retired_mini_forwarding_and_usage(self):
        m = importlib.import_module('openai_service')
        config = {'model': 'gpt-6-luna', 'requested_model': 'gpt-5-mini',
                  'vendor': 'openai', 'type': 'chat', 'api_key_type': 'share',
                  'quota': 0.43, 'quota_without_content_security': 0.33}
        for stream in (True, False):
            with self.subTest(stream=stream), ExitStack() as stack:
                self._mock_api_chat_access(stack, m, 'openai')
                m.lanying_vendor.get_chat_model_config.return_value = config
                post = stack.enter_context(mock.patch.object(m.requests, 'post', create=True))
                post.return_value.status_code = 429
                request = mock.Mock(path='/v1/chat/completions', headers={})
                request.get_data.return_value = json.dumps({'model': 'openai/gpt-5-mini', 'messages': [],
                                                            'stream': stream, 'reasoning_effort': 'minimal'})
                m.handle_request(request, 'json')
                sent = json.loads(post.call_args.kwargs['data'])
                self.assertEqual('gpt-6-luna', sent['model'])
                self.assertEqual('none', sent['reasoning_effort'])
                self.assertEqual(stream, sent['stream'])
        with ExitStack() as stack:
            stack.enter_context(mock.patch.object(m.lanying_redis, 'get_redis_connection', return_value=object(), create=True))
            stack.enter_context(mock.patch.object(m, '_record_quota_statistics', return_value=True))
            stack.enter_context(mock.patch.object(m, 'add_quota_used_statistic'))
            stack.enter_context(mock.patch.object(m, 'maybe_trace_message_quota_usage'))
            stack.enter_context(mock.patch.object(m, 'maybe_statistic_ai_capsule'))
            log = stack.enter_context(mock.patch.object(m, 'add_message_quota_usage_log'))
            for security, expected in [('off', 0.33), ('on', 0.43)]:
                m.add_message_statistic('app', {'product_id': 1, 'chatbot': {'content_security': security}},
                                        {'model': 'gpt-5-mini', 'messages': []},
                                        {'usage': {'prompt_tokens': 20, 'completion_tokens': 12, 'total_tokens': 32}},
                                        config, usage_metadata={'request_id': 'request-1'})
                entry = log.call_args.args[0]
                self.assertEqual(expected, entry['quota'])
                self.assertEqual('gpt-6-luna', entry['model'])
                self.assertEqual('gpt-5-mini', entry['extra_metadata']['requested_model'])
                self.assertEqual('request-1', entry['extra_metadata']['request_id'])

    def test_add_message_statistic_writes_quota_usage_to_mysql(self):
        try:
            m = importlib.import_module('openai_service')
        except ModuleNotFoundError as exc:
            raise unittest.SkipTest(f"optional dependency missing for openai_service import: {exc}")

        class FakeRedis:
            def hincrby(self, key, field, amount):
                return 0

        captured = []
        config = {'product_id': 7001}
        preset = {'model': 'gpt-4o-mini'}
        response = {'usage': {'completion_tokens': 10, 'prompt_tokens': 30, 'total_tokens': 40}}
        model_config = {'api_key_type': 'share', 'type': 'chat', 'vendor': 'openai', 'quota': 1}

        with (
            mock.patch.object(m.lanying_redis, 'get_redis_connection', return_value=FakeRedis(), create=True),
            mock.patch.object(m, 'get_message_statistic_keys', return_value=['stat-key']),
            mock.patch.object(m, '_record_quota_statistics', return_value=True),
            mock.patch.object(m, 'calc_used_text_size', return_value=12),
            mock.patch.object(m, 'calc_message_quota', return_value=1.5),
            mock.patch.object(m, 'add_quota_used_statistic'),
            mock.patch.object(m, 'maybe_trace_message_quota_usage'),
            mock.patch.object(m, 'maybe_statistic_ai_capsule'),
            mock.patch.object(m.lanying_operational_storage, 'append_message_quota_usage_log', side_effect=lambda entry: captured.append(entry) or {'result': 'ok'}, create=True),
        ):
            m.add_message_statistic('app-quota', config, preset, response, model_config)

        self.assertEqual(1, len(captured))
        self.assertEqual('app-quota', captured[0]['app_id'])
        self.assertEqual(1.5, captured[0]['quota'])
        self.assertEqual('chat', captured[0]['model_type'])
        self.assertEqual('openai', captured[0]['vendor'])

    def test_background_alerts_only_follow_settled_calls_and_preserve_amounts(self):
        m = importlib.import_module('openai_service')
        context = dict(kind='writing', task_id='215', run_id='215_20261225_1', trigger='interval')
        with ExitStack() as stack:
            stack.enter_context(mock.patch.object(m, 'executor', None))
            stack.enter_context(mock.patch.object(m.lanying_redis, 'get_redis_connection', return_value=object(), create=True))
            settle = stack.enter_context(mock.patch.object(m, '_record_quota_statistics', return_value=True))
            for name in ('add_quota_used_statistic', 'maybe_trace_message_quota_usage', 'maybe_statistic_ai_capsule'):
                stack.enter_context(mock.patch.object(m, name))
            saved = stack.enter_context(mock.patch.object(m.lanying_operational_storage,
                                         'append_message_quota_usage_log', return_value={'result': 'ok'}, create=True))
            alerts = stack.enter_context(mock.patch.object(m.monitor, 'usage'))
            def bill(config, kind='chat'):
                m.add_message_statistic('app', config, {'model': 'actual', 'messages': []},
                    {'usage': {'total_tokens': 2772, 'prompt_tokens': 2700, 'completion_tokens': 72}},
                    {'api_key_type': 'share', 'type': kind, 'vendor': 'openai', 'quota': 0.43,
                     'requested_model': 'previous', 'model': 'actual'})
            bill({'product_id': 1})
            ordinary = saved.call_args.args[0]
            self.assertNotIn('background', ordinary['extra_metadata'])
            alerts.assert_not_called()
            config = dict(product_id=1, _background_usage=context)
            bill(config)
            row = saved.call_args.args[0]
            self.assertEqual(row['quota'], 0.43)
            self.assertEqual(row['extra_metadata'].pop('background'), context)
            self.assertEqual(row, ordinary)
            alerts.assert_called_once()
            self.assertEqual(settle.call_count, 2)
            settle.return_value = False
            bill(config)
            self.assertEqual(saved.call_count, 2)
            alerts.assert_called_once()
            settle.return_value = True
            saved.side_effect = TimeoutError()
            with mock.patch.object(m.logging, 'exception'):
                bill(config, 'embedding')
            self.assertEqual(alerts.call_count, 2)
            self.assertEqual(alerts.call_args.args[0]['model_type'], 'embedding')
            self.assertEqual(settle.call_count, 4)

    def test_ai_usage_attribution_reaches_existing_mysql_log_for_each_model_type(self):
        m = importlib.import_module('openai_service')
        attribution = {'feature': 'message_assist', 'call_id': 'call-1', 'user_id': '16',
                       'source': 'app', 'request_id': 'r1', 'request_tool': 'transcribe', 'tool': 'translate'}
        for kind in ('chat', 'speech_to_text', 'text_to_speech', 'image'):
            with self.subTest(kind=kind), ExitStack() as stack:
                stack.enter_context(mock.patch.object(m, 'executor', None))
                stack.enter_context(mock.patch.object(m.lanying_redis, 'get_redis_connection', return_value=object(), create=True))
                recorded = stack.enter_context(mock.patch.object(m, '_record_quota_statistics', return_value=True))
                stack.enter_context(mock.patch.object(m, 'calc_used_text_size', return_value=12))
                stack.enter_context(mock.patch.object(m, 'calc_message_quota', return_value=1.5))
                for name in ('add_quota_used_statistic', 'maybe_trace_message_quota_usage', 'maybe_statistic_ai_capsule'):
                    stack.enter_context(mock.patch.object(m, name))
                saved = stack.enter_context(mock.patch.object(m.lanying_operational_storage, 'append_message_quota_usage_log', return_value={'result': 'ok'}, create=True))
                m.add_message_statistic('app', {'product_id': 1, 'speech_to_text_duration': 7}, {'model': 'model'},
                    {'usage': {'total_tokens': 40, 'prompt_tokens': 30, 'completion_tokens': 10}},
                    {'api_key_type': 'share', 'type': kind, 'vendor': 'openai', 'quota': 2.25}, usage_metadata=attribution)
                recorded.assert_called_once(); saved.assert_called_once()
                entry = saved.call_args.args[0]
                self.assertEqual(1.5 if kind == 'chat' else 2.25, entry['quota'])
                for key, value in attribution.items(): self.assertEqual(value, entry['extra_metadata'][key])
                if kind == 'speech_to_text': self.assertEqual(7, entry['extra_metadata']['speech_to_text_duration'])
                if kind == 'chat': self.assertEqual(40, entry['total_tokens'])
        self.assertNotIn('speech_to_text_duration', attribution)

    def test_message_assist_model_settings_read_returns_options_and_save_returns_choices(self):
        import lanying_message_assist as assist
        m = importlib.import_module('openai_service')
        app = Flask(__name__)
        app.register_blueprint(m.bp)
        client = app.test_client()
        path = '/service/ai/message/models'
        models = {'vision': {'vendor': 'openai', 'model': 'gpt-5-mini'}}
        options = {'chat': [], 'vision': [models['vision']], 'transcribe': [], 'synthesize': []}
        with (
            mock.patch.object(m, 'check_access_token_valid', return_value=True),
            mock.patch.object(m.lanying_config, 'get_message_assist_models', return_value=models) as read,
            mock.patch.object(assist, 'list_model_options', return_value=options) as catalog,
            mock.patch.object(assist, 'save_model_overrides', return_value=models) as save,
        ):
            result = client.post(path, json={'app_id': 'app'}).get_json()
            self.assertEqual({'code': 200, 'data': {'models': models, 'options': options}}, result)
            result = client.post(path, json={'app_id': 'app', 'models': models}).get_json()
            self.assertEqual({'code': 200, 'data': {'models': models}}, result)
            result = client.post(path, json={'app_id': 'app', 'models': {'changes': {'chat': None}}}).get_json()
            self.assertEqual({'code': 200, 'data': {'models': models}}, result)
        read.assert_called_once_with('app', fresh=True)
        catalog.assert_called_once_with('app')
        self.assertEqual([mock.call('app', models), mock.call('app', {'chat': None}, partial=True)], save.call_args_list)

    def test_message_assist_model_settings_distinguishes_conflicts_from_empty_patches(self):
        m = importlib.import_module('openai_service')
        app = Flask(__name__)
        app.register_blueprint(m.bp)
        client = app.test_client()
        path = '/service/ai/message/models'
        with (
            mock.patch.object(m, 'check_access_token_valid', return_value=True),
            mock.patch.object(m.lanying_config, 'update_message_assist_models', return_value=None, create=True) as update,
        ):
            empty = client.post(path, json={'app_id': 'app', 'models': {'changes': {}}}).get_json()
            conflict = client.post(path, json={'app_id': 'app', 'models': {'changes': {'vision': None}}}).get_json()
        self.assertEqual(10002, empty['code'])
        self.assertEqual(409, conflict['code'])
        update.assert_called_once_with('app', {'vision': None})

    def test_message_assist_logs_transcript_without_credentials_or_audio_and_records_usage(self):
        import io
        import logging
        import base64
        import lanying_message_assist as assist
        from lanying_logging import RedactingFormatter
        m = importlib.import_module('openai_service')
        output = io.StringIO()
        handler = logging.StreamHandler(output); handler.setFormatter(RedactingFormatter('%(message)s'))
        package = types.ModuleType('services'); package.openai_service = m
        model = {'vendor': 'openai', 'model': 'whisper-1', 'api_key_type': 'share',
                 'type': 'speech_to_text', 'quota': 2.25, 'quota_count_value': 60}
        with ExitStack() as stack:
            stack.enter_context(mock.patch.dict(sys.modules, {'services': package, 'services.openai_service': m}))
            stack.enter_context(mock.patch.object(logging.getLogger(), 'handlers', [handler]))
            stack.callback(logging.getLogger().setLevel, logging.getLogger().level)
            logging.getLogger().setLevel(logging.INFO)
            stack.enter_context(mock.patch.object(assist, 'service_config', return_value={'product_id': 1}))
            stack.enter_context(mock.patch.object(assist, 'get_model', return_value=('openai', 'whisper-1', model)))
            stack.enter_context(mock.patch.object(assist, 'authorize_model', return_value={'api_key': 'private-api-key'}))
            stack.enter_context(mock.patch.object(assist, 'audio_duration', return_value=61.2))
            stack.enter_context(mock.patch.object(assist.subprocess, 'run', side_effect=lambda args, **kwargs: Path(args[-1]).write_bytes(b'normalized')))
            stack.enter_context(mock.patch.object(assist, 'audio_request', return_value=b'{"text":"private-transcription","language":"en"}'))
            stack.enter_context(mock.patch.object(m, 'executor', None))
            stack.enter_context(mock.patch.object(m.lanying_redis, 'get_redis_connection', return_value=object(), create=True))
            recorded = stack.enter_context(mock.patch.object(m, '_record_quota_statistics', return_value=True))
            for name in ('add_quota_used_statistic', 'maybe_trace_message_quota_usage'):
                stack.enter_context(mock.patch.object(m, name))
            saved = stack.enter_context(mock.patch.object(m.lanying_operational_storage, 'append_message_quota_usage_log', return_value={'result': 'ok'}, create=True))
            result = assist.execute({'tool': 'transcribe', 'app_id': 'app', 'user_id': '16',
                                     'call_id': 'call-1', 'media_base64': base64.b64encode(b'input audio').decode()})
            self.assertEqual('private-transcription', result['text'])
            recorded.assert_called_once(); saved.assert_called_once()
            entry = saved.call_args.args[0]
            self.assertEqual(4.5, entry['quota'])
            self.assertEqual(entry['quota'], recorded.call_args.args[3])
            self.assertEqual('call-1', entry['extra_metadata']['call_id'])
            self.assertEqual(62, entry['extra_metadata']['speech_to_text_duration'])
            self.assertEqual({'unit': 'seconds', 'quantity': 62, 'unit_size': 60,
                'unit_quota': 2.25, 'rounding': 'ceil', 'minimum_units': 1, 'billed_units': 2},
                entry['extra_metadata']['billing'])
            self.assertIn('"text":"private-transcription"', output.getvalue())
            self.assertNotIn('private-api-key', output.getvalue())
            self.assertNotIn(base64.b64encode(b'input audio').decode(), output.getvalue())
            self.assertIn('model request content omitted', output.getvalue())
            logging.info('after-real-statistics')
            self.assertIn('after-real-statistics', output.getvalue())

    def test_message_assist_chat_tools_record_actual_pricing_and_rounding(self):
        import lanying_message_assist as assist
        m = importlib.import_module('openai_service')
        package = types.ModuleType('services'); package.openai_service = m
        cases = [('translate', 40, 'off', 1, 0.75), ('reply', 3072, 'on', 2, 2.25),
                 ('summarize_unread', 5120, 'off', 2, 0.75), ('analyze_image', 7168, 'on', 4, 2.25)]
        for tool, tokens, security, units, price in cases:
            with self.subTest(tool=tool), ExitStack() as stack:
                model = {'vendor': 'openai', 'model': 'model', 'api_key_type': 'share',
                         'type': 'chat', 'quota': 2.25, 'quota_without_content_security': 0.75}
                vendor = types.ModuleType('lanying_vendor')
                vendor.prepare_chat = mock.Mock(return_value={})
                vendor.chat = mock.Mock(return_value={'usage': {'prompt_tokens': tokens - 10, 'completion_tokens': 10, 'total_tokens': tokens},
                    'reply': json.dumps({'text': 'answer', 'summary': 'summary', 'key_points': [], 'todos': []})})
                stack.enter_context(mock.patch.dict(sys.modules, {'services': package, 'services.openai_service': m,
                                                                  'lanying_vendor': vendor}))
                stack.enter_context(mock.patch.object(assist, 'service_config', return_value={
                    'product_id': 1, 'chatbot': {'content_security': security}}))
                stack.enter_context(mock.patch.object(assist, 'get_model', return_value=('openai', 'model', model)))
                stack.enter_context(mock.patch.object(assist, 'authorize_model', return_value={}))
                stack.enter_context(mock.patch.object(assist, 'decode_media', return_value=(b'image', 'image/png')))
                stack.enter_context(mock.patch.object(m, 'executor', None))
                stack.enter_context(mock.patch.object(m.lanying_redis, 'get_redis_connection', return_value=object(), create=True))
                recorded = stack.enter_context(mock.patch.object(m, '_record_quota_statistics', return_value=True))
                for name in ('add_quota_used_statistic', 'maybe_trace_message_quota_usage', 'maybe_statistic_ai_capsule'):
                    stack.enter_context(mock.patch.object(m, name))
                saved = stack.enter_context(mock.patch.object(m.lanying_operational_storage,
                    'append_message_quota_usage_log', return_value={'result': 'ok'}, create=True))
                request = {'tool': tool, 'app_id': 'app', 'user_id': '16', 'call_id': 'call-1', 'target_language': 'en'}
                if tool == 'reply':
                    request['context'] = [
                        {'message_id': '99', 'sender_id': '32', 'type': 'text', 'text': 'hello'},
                    ]
                else:
                    request.update(text='hello', messages=[])
                result = assist.execute(request)
                self.assertNotIn('billing', result)
                vendor.chat.assert_called_once(); recorded.assert_called_once(); saved.assert_called_once()
                entry = saved.call_args.args[0]
                self.assertEqual(units * price, entry['quota'])
                self.assertEqual(entry['quota'], recorded.call_args.args[3])
                self.assertEqual(tool, entry['extra_metadata']['tool'])
                self.assertEqual({'unit': 'tokens', 'quantity': tokens, 'unit_size': 2048,
                    'unit_quota': price, 'rounding': 'half_even', 'minimum_units': 1, 'billed_units': units},
                    entry['extra_metadata']['billing'])
                model['quota'] = model['quota_without_content_security'] = 999
                self.assertEqual(price, entry['extra_metadata']['billing']['unit_quota'])
                json.dumps(entry['extra_metadata'])

    def test_message_assist_synthesis_records_utf8_bytes_and_original_unit_price(self):
        import lanying_message_assist as assist
        m = importlib.import_module('openai_service')
        package = types.ModuleType('services'); package.openai_service = m
        for model_name, text, spoken, size, units, selection in (
            ('tts-1', 'hi', '[pause]\nhi', 2, 1, {}),
            ('tts-1', '你好a', '[pause]\n你好a', 7, 2, {'voice': 'nova'}),
            ('tts-1-hd', '使用 API', '[pause]\n使用 API', 10, 2, {}),
            ('tts-1-hd', '你' * 30, '[pause]\n' + '你' * 30, 90, 15, {}),
            ('tts-1', '你' * 31, '你' * 31, 93, 16, {}),
            ('tts-1', '[pause]\nhi', '[pause]\nhi', 10, 2, {}),
            ('tts-1-hd', '[pause]\r\n使用 API', '[pause]\r\n使用 API', 19, 4, {}),
            ('other-tts', 'hi', 'hi', 2, 1, {}),
        ):
            with self.subTest(model=model_name, text=text), ExitStack() as stack:
                model = {'vendor': 'openai', 'model': model_name, 'api_key_type': 'share',
                         'type': 'text_to_speech', 'quota': 2.25, 'quota_count_value': 6}
                stack.enter_context(mock.patch.dict(sys.modules, {'services': package, 'services.openai_service': m}))
                stack.enter_context(mock.patch.object(assist, 'service_config', return_value={'product_id': 1}))
                stack.enter_context(mock.patch.object(assist, 'get_model', return_value=('openai', model_name, model)))
                stack.enter_context(mock.patch.object(assist, 'authorize_model', return_value={}))
                stack.enter_context(mock.patch.object(assist, 'audio_duration', return_value=7))
                called = stack.enter_context(mock.patch.object(assist, 'audio_request', return_value=b'audio'))
                stack.enter_context(mock.patch.object(m, 'executor', None))
                stack.enter_context(mock.patch.object(m.lanying_redis, 'get_redis_connection', return_value=object(), create=True))
                recorded = stack.enter_context(mock.patch.object(m, '_record_quota_statistics', return_value=True))
                for name in ('add_quota_used_statistic', 'maybe_trace_message_quota_usage'):
                    stack.enter_context(mock.patch.object(m, name))
                saved = stack.enter_context(mock.patch.object(m.lanying_operational_storage,
                    'append_message_quota_usage_log', return_value={'result': 'ok'}, create=True))
                result = assist.execute({'tool': 'synthesize', 'app_id': 'app', 'user_id': '16',
                                         'call_id': 'call-1', 'text': text, 'language': 'ja', **selection})
                self.assertEqual('ja', result['language'])
                self.assertNotIn('billing', result)
                called.assert_called_once(); recorded.assert_called_once(); saved.assert_called_once()
                self.assertEqual(spoken, called.call_args.kwargs['json']['input'])
                self.assertEqual(selection.get('voice', assist.VOICE), called.call_args.kwargs['json']['voice'])
                entry = saved.call_args.args[0]
                self.assertEqual(size, entry['text_size'])
                self.assertEqual(units * 2.25, entry['quota'])
                self.assertEqual(entry['quota'], recorded.call_args.args[3])
                self.assertEqual({'unit': 'utf8_bytes', 'quantity': size, 'unit_size': 6,
                    'unit_quota': 2.25, 'rounding': 'ceil', 'minimum_units': 1, 'billed_units': units},
                    entry['extra_metadata']['billing'])
                self.assertNotIn(text, json.dumps(entry['extra_metadata'], ensure_ascii=False))

    def test_ai_usage_mysql_failure_does_not_retry_or_raise_after_statistics(self):
        m = importlib.import_module('openai_service')
        with ExitStack() as stack:
            stack.enter_context(mock.patch.object(m, 'executor', None))
            stack.enter_context(mock.patch.object(m.lanying_redis, 'get_redis_connection', return_value=object(), create=True))
            recorded = stack.enter_context(mock.patch.object(m, '_record_quota_statistics', return_value=True))
            for name in ('add_quota_used_statistic', 'maybe_trace_message_quota_usage'):
                stack.enter_context(mock.patch.object(m, name))
            saved = stack.enter_context(mock.patch.object(m.lanying_operational_storage, 'append_message_quota_usage_log', side_effect=RuntimeError('database unavailable'), create=True))
            logged = stack.enter_context(mock.patch.object(m.logging, 'exception'))
            m.add_message_statistic('app', {'product_id': 1}, {'model': 'tts-1'}, {'result': 'ok'},
                {'api_key_type': 'share', 'type': 'text_to_speech', 'vendor': 'openai', 'quota': 2.25}, usage_metadata={'call_id': 'c1'})
            recorded.assert_called_once(); saved.assert_called_once(); logged.assert_called_once()

    def test_list_models_openai_api_returns_vendor_prefixed_ids(self):
        try:
            m = importlib.import_module('openai_service')
        except ModuleNotFoundError as exc:
            raise unittest.SkipTest(f"optional dependency missing for openai_service import: {exc}")

        fake_request = types.SimpleNamespace(headers={'Authorization': 'Bearer app-test-key'})

        with mock.patch.object(m, 'check_authorization', return_value={'result': 'ok', 'app_id': 'app', 'config': {}}), \
             mock.patch.object(m.lanying_vendor, 'list_models', create=True, return_value=[
                 {'vendor': 'openai', 'model': 'gpt-4o-mini', 'quota': 0.49, 'quota_without_content_security': 0.38, 'token_limit': 128000, 'max_output_tokens': 16384, 'reasoning': False, 'function_call': True},
                 {'vendor': 'openai', 'model': 'hidden-model', 'hidden': True},
             ]):
            out = m.list_models_openai_api(fake_request)

        self.assertEqual(out['result'], 'ok')
        self.assertEqual(out['response']['object'], 'list')
        self.assertEqual(
            [item['id'] for item in out['response']['data']],
            ['openai/gpt-4o-mini']
        )
        self.assertEqual(out['response']['data'][0]['object'], 'model')
        self.assertEqual(out['response']['data'][0]['owned_by'], 'openai')
        self.assertEqual(out['response']['data'][0]['quota'], 0.49)
        self.assertEqual(out['response']['data'][0]['quota_without_content_security'], 0.38)
        self.assertEqual(out['response']['data'][0]['token_limit'], 128000)
        self.assertEqual(out['response']['data'][0]['max_output_tokens'], 16384)
        self.assertEqual(out['response']['data'][0]['reasoning'], False)
        self.assertEqual(out['response']['data'][0]['function_call'], True)
        
    def test_list_models_openai_api_returns_auth_error(self):
        try:
            m = importlib.import_module('openai_service')
        except ModuleNotFoundError as exc:
            raise unittest.SkipTest(f"optional dependency missing for openai_service import: {exc}")

        fake_request = types.SimpleNamespace(headers={})

        with mock.patch.object(m, 'check_authorization', return_value={'result': 'error', 'msg': 'bad_authorization', 'code': 'bad_authorization'}):
            out = m.list_models_openai_api(fake_request)

        self.assertEqual(out['result'], 'error')
        self.assertEqual(out['code'], 'bad_authorization')

    def test_group_mention_returns_all_explicit_chatbots(self):
        try:
            m = importlib.import_module('openai_service')
        except ModuleNotFoundError as exc:
            raise unittest.SkipTest(f"optional dependency missing for openai_service import: {exc}")

        msg_config = {'mentionAll': False, 'mentionList': [101, '102', 101, 999]}
        with (
            mock.patch.object(m, 'is_chatbot_user_id', side_effect=lambda _app, uid, _config: uid in {'101', '102'}),
            mock.patch.object(
                m.lanying_im_api, 'filter_group_member_ids', return_value=['101', '102'], create=True) as filter_ids,
        ):
            result = m.find_chatbot_user_ids_in_group_mention({}, 'app-1', 'group-1', '100', msg_config)

        self.assertEqual(result, ['101', '102'])
        filter_ids.assert_called_once_with('app-1', 'group-1', ['101', '102'])

    def test_group_explicit_mentions_exclude_chatbots_outside_group(self):
        try:
            m = importlib.import_module('openai_service')
        except ModuleNotFoundError as exc:
            raise unittest.SkipTest(f"optional dependency missing for openai_service import: {exc}")

        with (
            mock.patch.object(m, 'is_chatbot_user_id', return_value=True),
            mock.patch.object(m.lanying_im_api, 'filter_group_member_ids', return_value=['101'], create=True),
        ):
            result = m.find_chatbot_user_ids_in_group_mention(
                {}, 'app-1', 'group-1', '100', {'mentionAll': False, 'mentionList': [101, 102]})

        self.assertEqual(result, ['101'])

    def test_group_mention_resolution_caches_empty_result_for_same_message(self):
        try:
            m = importlib.import_module('openai_service')
        except ModuleNotFoundError as exc:
            raise unittest.SkipTest(f"optional dependency missing for openai_service import: {exc}")

        config = {}
        msg = {
            'msgId': 'mid-empty-target',
            'appId': 'app-1',
            'type': 'GROUPCHAT',
            'from': {'uid': '100'},
            'to': {'uid': 'group-1'},
            'config': '{"mentionAll":false,"mentionList":[101]}',
        }
        with mock.patch.object(m, 'find_chatbot_user_ids_in_group_mention', return_value=[]) as find_targets:
            self.assertEqual(m.resolve_group_chatbot_user_ids(config, msg), [])
            self.assertEqual(m.resolve_group_chatbot_user_ids(config, msg), [])

        find_targets.assert_called_once()

    def test_group_mention_all_filters_chatbots_by_group_membership(self):
        try:
            m = importlib.import_module('openai_service')
        except ModuleNotFoundError as exc:
            raise unittest.SkipTest(f"optional dependency missing for openai_service import: {exc}")

        with (
            mock.patch.object(m.lanying_chatbot, 'is_chatbot_mode', return_value=True, create=True),
            mock.patch.object(m.lanying_chatbot, 'get_chatbot_user_ids', return_value=['101', '102', '103'], create=True),
            mock.patch.object(m.lanying_im_api, 'filter_group_member_ids', return_value=['102', '103'], create=True) as filter_ids,
        ):
            result = m.find_chatbot_user_ids_in_group_mention(
                {}, 'app-1', 'group-1', '101', {'mentionAll': True, 'mentionList': []})

        self.assertEqual(result, ['102', '103'])
        filter_ids.assert_called_once_with('app-1', 'group-1', ['102', '103'])

    def test_group_multiple_mentions_fan_out_and_share_message_side_effects(self):
        try:
            m = importlib.import_module('openai_service')
        except ModuleNotFoundError as exc:
            raise unittest.SkipTest(f"optional dependency missing for openai_service import: {exc}")

        config = {
            'from_user_id': '100',
            'to_user_id': 'group-1',
            'ext': '',
            'is_sync_mode': True,
            'sync_mode_messages': [],
        }
        msg = {
            'msgId': 'mid-multi-mention',
            'appId': 'app-1',
            'type': 'GROUPCHAT',
            'ctype': 'TEXT',
            'content': '@a @b hello',
            'from': {'uid': '100'},
            'to': {'uid': 'group-1'},
            'config': '{"mentionAll":false,"mentionList":[101,102]}',
            'ext': '',
        }
        target_barrier = threading.Barrier(2)
        reset_tracker_ids = []

        def init_target(child_config, _msg, target):
            child_config['initialized_target'] = target

        def handle_target(child_config, _msg, _retry, target):
            self.assertEqual(child_config['initialized_target'], target)
            self.assertIsInstance(child_config['_group_history_reset_tracker'], dict)
            reset_tracker_ids.append(id(child_config['_group_history_reset_tracker']))
            target_barrier.wait(timeout=1)
            if target == '101':
                time.sleep(0.1)
            m.add_group_reply_history(child_config, None, 'history-key', {'target': target})
            child_config['sync_mode_messages'].append(target)
            return ''

        with (
            mock.patch.object(m, 'maybe_sync_to_openclaw') as maybe_sync,
            mock.patch.object(m, 'find_chatbot_user_ids_in_group_mention', return_value=['101', '102']),
            mock.patch.object(m, 'init_chatbot_config', side_effect=init_target),
            mock.patch.object(m, 'maybe_reply_message_read_ack') as read_ack,
            mock.patch.object(m, 'maybe_transcription_audio_msg') as transcribe,
            mock.patch.object(m, 'maybe_save_image_msg') as save_image,
            mock.patch.object(m, 'maybe_add_history') as add_history,
            mock.patch.object(
                m,
                'handle_chat_message_try',
                side_effect=handle_target,
            ) as handle_try,
            mock.patch.object(m, 'add_debug_message'),
        ):
            result = m.handle_chat_message(config, msg)

        self.assertEqual(result, '')
        maybe_sync.assert_called_once_with(msg)
        self.assertCountEqual([call.args[3] for call in handle_try.call_args_list], ['101', '102'])
        self.assertEqual(config['sync_mode_messages'], ['102', '101'])
        self.assertEqual(len(set(reset_tracker_ids)), 1)
        read_ack.assert_called_once()
        transcribe.assert_called_once()
        save_image.assert_called_once()
        add_history.assert_called_once()

    def test_group_history_reset_keeps_current_message_and_runs_once(self):
        try:
            m = importlib.import_module('openai_service')
        except ModuleNotFoundError as exc:
            raise unittest.SkipTest(f"optional dependency missing for openai_service import: {exc}")

        config = {
            '_group_history_reset_tracker': {
                'lock': threading.Lock(),
                'done': False,
            },
        }
        msg = {
            'appId': 'app-1',
            'type': 'GROUPCHAT',
            'from': {'uid': '100'},
            'to': {'uid': 'group-1'},
            'ext': '{"ai":{"reset_prompt":true}}',
        }
        redis = mock.Mock()
        history_events = []
        with (
            mock.patch.object(
                m, 'removeAllHistory',
                side_effect=lambda *_args: history_events.append('reset')) as remove_history,
            mock.patch.object(
                m, 'maybe_add_history',
                side_effect=lambda *_args: history_events.append('add')) as add_history,
        ):
            m.reset_group_history_once(config, msg, redis, 'history-key')
            m.reset_group_history_once(config, msg, redis, 'history-key')

        remove_history.assert_called_once_with(redis, 'history-key')
        add_history.assert_called_once_with(config, msg)
        self.assertEqual(history_events, ['reset', 'add'])

    def test_small_context_model_switch_keeps_chat_and_group_history_usable(self):
        m = importlib.import_module('openai_service')
        compat = _load_real_openai_compat()
        openai_models = importlib.import_module('lanying_vendor_openai').model_configs()
        moonshot_models = importlib.import_module('lanying_vendor_moonshot').model_configs()
        for model in ('gpt-4', 'moonshot-v1-8k'):
            model_config = next(c for c in openai_models + moonshot_models
                                if c['model'] == model)
            saved = {'model': model, 'max_tokens': 8192}
            effective = compat.limit_completion_tokens(saved, model_config)
            with (
                self.subTest(model=model),
                mock.patch.object(m, 'calcMessagesTokens', return_value=20),
                mock.patch.object(m, 'calcMessageTokens', return_value=5),
                mock.patch.object(m, 'reversed_history_generator', return_value=iter([
                    {'user': 'old question', 'assistant': 'old answer'}])),
                mock.patch.object(m, 'reversed_group_history_generator', return_value=iter([
                    {'from': '100', 'content': 'old question'}])),
            ):
                chat = m.loadHistory(
                    {}, 'app', None, 'history', 'hello', [], 1,
                    effective, {}, model_config, 'openai')
                group = m.loadGroupHistory(
                    {'send_from': '100', 'reply_from': '101'},
                    'app', None, 'history', 'hello', [], 1,
                    effective, {}, model_config, 'openai')
            self.assertEqual('ok', chat['result'])
            self.assertEqual('ok', group['result'])
            self.assertTrue(list(chat['data']))
            self.assertTrue(list(group['data']))
            self.assertEqual(8192, saved['max_tokens'])

    def test_small_context_model_still_rejects_oversized_input(self):
        m = importlib.import_module('openai_service')
        config = next(c for c in importlib.import_module('lanying_vendor_openai').model_configs()
                      if c['model'] == 'gpt-4')
        preset = _load_real_openai_compat().limit_completion_tokens(
            {'model': 'gpt-4', 'max_tokens': 8192}, config)
        with (
            mock.patch.object(m, 'calcMessagesTokens', return_value=20),
            mock.patch.object(m, 'calcMessageTokens', return_value=config['token_limit']),
            mock.patch.object(m.lanying_config, 'get_message_too_long',
                              return_value='too long', create=True),
        ):
            for loader in (m.loadHistory, m.loadGroupHistory):
                result = loader(
                    {'send_from': '100', 'reply_from': '101'},
                    'app', None, 'history', 'long input', [], 1,
                    preset, {}, config, 'openai')
                self.assertEqual('message_too_long', result['code'])

    def test_chat_history_normalizes_completed_tool_trace_for_new_model(self):
        try:
            m = importlib.import_module('openai_service')
        except ModuleNotFoundError as exc:
            raise unittest.SkipTest(f"optional dependency missing for openai_service import: {exc}")

        real_compat = _load_real_openai_compat()
        old_history = {
            'user': 'old question',
            'assistant': 'old answer',
            'function_messages': [
                {
                    'role': 'assistant',
                    'content': '',
                    'function_call': {
                        'id': 'call-old',
                        'name': 'lookup',
                        'arguments': '{}',
                    },
                },
                {'role': 'function', 'name': 'lookup', 'content': '{"ok":true}'},
            ],
        }
        with (
            mock.patch.object(m, 'reversed_history_generator', return_value=iter([old_history])),
            mock.patch.object(m, 'calcMessagesTokens', return_value=0),
            mock.patch.object(m, 'calcMessageTokens', return_value=1),
            mock.patch.object(
                m.lanying_openai_compat, 'normalize_chat_message',
                side_effect=real_compat.normalize_chat_message, create=True),
        ):
            result = m.loadHistory(
                {}, 'app-1', None, 'history-key', 'current question', [], 1,
                {'model': 'new-model', 'max_tokens': 64}, {},
                {'token_limit': 4096}, 'openai')

        messages = list(result['data'])
        self.assertEqual([message['role'] for message in messages], [
            'user', 'assistant', 'tool', 'assistant'])
        self.assertEqual(messages[1]['tool_calls'][0]['id'], 'call-old')
        self.assertEqual(messages[2]['tool_call_id'], 'call-old')

        messages.append({'role': 'user', 'content': 'current question'})
        prompt = m.build_chat_prompt(
            {}, 'CHAT', {'model': 'new-model'}, messages, [], [], {})
        sent_presets = []
        with (
            mock.patch.object(
                m, 'maybe_transform_preset_to_vision_preset',
                side_effect=lambda _config, _app_id, _model_config, preset: preset),
            mock.patch.object(
                m, 'chat_or_force_function_call',
                side_effect=lambda _app_id, _config, _vendor, _prepare, preset, model_config:
                sent_presets.append(preset) or {'reply': 'ok'}),
            mock.patch.object(
                m.lanying_openai_compat, 'normalize_vendor_response',
                side_effect=lambda response: response, create=True),
        ):
            model_result = m.invoke_chat_model(
                'app-1', {}, 'new-vendor', {}, {'token_limit': 4096}, prompt)

        self.assertIsNone(model_result.error)
        self.assertEqual(len(sent_presets), 1)
        self.assertEqual(
            [message['role'] for message in sent_presets[0]['messages']],
            ['user', 'assistant', 'tool', 'assistant', 'user'])

    def test_group_history_normalizes_completed_tool_trace_for_new_model(self):
        try:
            m = importlib.import_module('openai_service')
        except ModuleNotFoundError as exc:
            raise unittest.SkipTest(f"optional dependency missing for openai_service import: {exc}")

        real_compat = _load_real_openai_compat()
        old_history = {
            'from': '101',
            'content': 'old answer',
            'function_messages_owner': '100',
            'function_messages': [
                {
                    'role': 'assistant',
                    'content': '',
                    'tool_calls': [{
                        'id': 'call-old',
                        'type': 'function',
                        'function': {'name': 'lookup', 'arguments': '{}'},
                    }],
                },
                {'role': 'tool', 'tool_call_id': 'call-old', 'content': '{"ok":true}'},
            ],
        }
        config = {'send_from': '100', 'reply_from': '101'}
        with (
            mock.patch.object(m, 'reversed_group_history_generator', return_value=iter([old_history])),
            mock.patch.object(m, 'calcMessagesTokens', return_value=0),
            mock.patch.object(m, 'calcMessageTokens', return_value=1),
            mock.patch.object(
                m.lanying_openai_compat, 'normalize_chat_message',
                side_effect=real_compat.normalize_chat_message, create=True),
        ):
            result = m.loadGroupHistory(
                config, 'app-1', None, 'history-key', 'current question', [], 1,
                {'model': 'new-model', 'max_tokens': 64}, {},
                {'token_limit': 4096}, 'openai')

        messages = list(result['data'])
        self.assertEqual([message['role'] for message in messages], [
            'assistant', 'tool', 'assistant'])
        self.assertEqual(messages[0]['tool_calls'][0]['id'], 'call-old')
        self.assertEqual(messages[1]['tool_call_id'], 'call-old')

    def test_group_history_does_not_load_other_chatbot_tool_trace(self):
        try:
            m = importlib.import_module('openai_service')
        except ModuleNotFoundError as exc:
            raise unittest.SkipTest(f"optional dependency missing for openai_service import: {exc}")

        other_chatbot_history = {
            'from': '102',
            'content': 'other chatbot answer',
            'function_messages_owner': '100',
            'function_messages': [
                {
                    'role': 'assistant',
                    'content': '',
                    'tool_calls': [{
                        'id': 'call-other',
                        'type': 'function',
                        'function': {'name': 'lookup', 'arguments': '{}'},
                    }],
                },
                {
                    'role': 'tool',
                    'tool_call_id': 'call-other',
                    'content': '{"ok":true}',
                },
            ],
            'subsequent_messages_owner': '100',
            'subsequent_messages': [
                {'role': 'assistant', 'content': 'other private follow-up'},
            ],
        }
        config = {'send_from': '100', 'reply_from': '101'}
        with (
            mock.patch.object(
                m, 'reversed_group_history_generator',
                return_value=iter([other_chatbot_history])),
            mock.patch.object(m, 'calcMessagesTokens', return_value=0),
            mock.patch.object(m, 'calcMessageTokens', return_value=1),
        ):
            result = m.loadGroupHistory(
                config, 'app-1', None, 'history-key', 'current question', [], 1,
                {'model': 'new-model', 'max_tokens': 64}, {},
                {'token_limit': 4096}, 'openai')

        self.assertEqual(list(result['data']), [{
            'role': 'user',
            'content': 'other chatbot answer',
            'name': '102',
        }])

    def test_build_chat_prompt_preserves_group_tools_and_stream_contract(self):
        try:
            m = importlib.import_module('openai_service')
        except ModuleNotFoundError as exc:
            raise unittest.SkipTest(f"optional dependency missing for openai_service import: {exc}")

        preset = {'model': 'model-a'}
        messages = [{'role': 'user', 'content': 'hello'}]
        system_functions = [{'name': 'system-tool'}]
        user_functions = [{'name': 'user-tool'}]
        with mock.patch.object(
            m.lanying_openai_compat,
            'functions_to_tools',
            return_value=['normalized-tools'],
            create=True,
        ):
            prompt = m.build_chat_prompt(
                {'send_from': '100'}, 'GROUPCHAT', preset, messages,
                system_functions, user_functions, {'force_stream': True})

        self.assertIs(prompt.preset, preset)
        self.assertEqual(prompt.preset['messages'], messages)
        self.assertEqual(prompt.preset['user'], '100')
        self.assertEqual(prompt.preset['functions'], system_functions)
        self.assertEqual(prompt.preset['tools'], ['normalized-tools'])
        self.assertTrue(prompt.preset['stream'])
        self.assertTrue(prompt.is_force_stream)
        self.assertEqual(prompt.oper_msg_config, {'force_callback': True})

        numeric_prompt = m.build_chat_prompt(
            {'send_from': '100'}, 'GROUPCHAT', {'model': 'model-a'}, [],
            [], [], {'force_stream': 1})
        self.assertTrue(numeric_prompt.is_force_stream)

    def test_invoke_chat_model_preserves_rate_limit_error_contract(self):
        try:
            m = importlib.import_module('openai_service')
        except ModuleNotFoundError as exc:
            raise unittest.SkipTest(f"optional dependency missing for openai_service import: {exc}")

        prompt = m.Prompt({'model': 'model-a'}, False, {'force_callback': True})
        with (
            mock.patch.object(
                m, 'maybe_transform_preset_to_vision_preset',
                return_value={'model': 'vision-model'}) as transform,
            mock.patch.object(m, 'chat_or_force_function_call', return_value={'raw': True}),
            mock.patch.object(
                m.lanying_openai_compat,
                'normalize_vendor_response',
                return_value={
                    'result': 'error',
                    'code': 'rate_limit_reached_error',
                    'message': 'vendor detail',
                },
                create=True,
            ),
        ):
            result = m.invoke_chat_model(
                'app-1', {}, 'openai', {}, {'token_limit': 1024}, prompt)

        transform.assert_called_once()
        self.assertEqual(result.preset, {'model': 'vision-model'})
        self.assertEqual(result.error, {
            'result': 'error',
            'code': 'rate_limit_reached_error',
            'msg': '请求过快，请稍后再试。',
        })

    def test_group_ai_callback_records_history_without_triggering_reply(self):
        try:
            m = importlib.import_module('openai_service')
        except ModuleNotFoundError as exc:
            raise unittest.SkipTest(f"optional dependency missing for openai_service import: {exc}")

        config = {'ext': '{"ai":{"role":"ai"}}'}
        msg = {
            'msgId': 'bot-reply-1',
            'appId': 'app-1',
            'type': 'GROUPCHAT',
            'ctype': 'TEXT',
            'content': 'bot reply',
            'from': {'uid': '101'},
            'to': {'uid': 'group-1'},
            'config': '{}',
            'ext': '{"ai":{"role":"ai","stream":false,"request_msg_id":"user-1"}}',
        }
        with (
            mock.patch.object(m, 'maybe_sync_to_openclaw'),
            mock.patch.object(
                m.lanying_redis, 'get_redis_connection', return_value=None, create=True),
            mock.patch.object(m.group_history_repository, 'record_received_message') as record,
            mock.patch.object(m, 'maybe_save_image_msg') as save_image,
            mock.patch.object(m, 'route_group_chatbot_message') as route,
            mock.patch.object(m, 'handle_chat_message_try') as handle_try,
        ):
            result = m.handle_chat_message(config, msg)

        self.assertEqual(result, '')
        record.assert_called_once_with(config, msg)
        save_image.assert_called_once_with(config, msg)
        route.assert_not_called()
        handle_try.assert_not_called()

    def test_group_ai_history_records_only_final_stream_message(self):
        try:
            m = importlib.import_module('openai_service')
        except ModuleNotFoundError as exc:
            raise unittest.SkipTest(f"optional dependency missing for openai_service import: {exc}")

        base_msg = {
            'appId': 'app-1',
            'type': 'GROUPCHAT',
            'content': 'reply',
            'from': {'uid': '101'},
            'to': {'uid': 'group-1'},
        }
        intermediate = dict(
            base_msg,
            ctype='TEXT',
            ext='{"ai":{"role":"ai","stream":true,"finish":false}}',
        )
        final = dict(
            base_msg,
            ctype='REPLACE',
            ext='{"ai":{"role":"ai","stream":true,"finish":true}}',
        )

        self.assertFalse(m.need_add_history({}, intermediate))
        self.assertTrue(m.need_add_history({}, final))

        image = dict(
            base_msg,
            ctype='IMAGE',
            content='',
            ext='{"ai":{"role":"ai","stream":false,"finish":true}}',
        )
        self.assertTrue(m.need_add_history({}, image))

    def test_async_group_image_uses_callback_as_only_history_source(self):
        try:
            m = importlib.import_module('openai_service')
        except ModuleNotFoundError as exc:
            raise unittest.SkipTest(f"optional dependency missing for openai_service import: {exc}")

        self.assertFalse(m.should_add_image_subsequent_message({
            'reply_msg_type': 'GROUPCHAT',
        }))
        self.assertTrue(m.should_add_image_subsequent_message({
            'reply_msg_type': 'GROUPCHAT',
            'is_sync_mode': True,
        }))
        self.assertTrue(m.should_add_image_subsequent_message({
            'reply_msg_type': 'CHAT',
        }))

    def test_group_history_pending_reply_is_saved_as_expiring_list(self):
        try:
            m = importlib.import_module('openai_service')
        except ModuleNotFoundError as exc:
            raise unittest.SkipTest(f"optional dependency missing for openai_service import: {exc}")

        redis = mock.Mock()
        pipeline = redis.pipeline.return_value
        config = {
            'app_id': 'app-1',
            'reply_to': 'group-1',
            'reply_from': '101',
            'request_msg_id': 'user-1',
        }
        history = {
            'function_messages': [{'role': 'tool', 'content': 'result'}],
            'function_messages_owner': '100',
        }
        with mock.patch.object(
            m.lanying_redis, 'get_redis_connection', return_value=redis, create=True):
            m.group_history_repository.save_pending_reply(config, history)

        key = 'lanying:connector:history:pending:group:app-1:group-1:101:user-1'
        redis.pipeline.assert_called_once_with(transaction=True)
        pipeline.delete.assert_called_once_with(key)
        pipeline.rpush.assert_called_once()
        self.assertEqual(pipeline.rpush.call_args.args[0], key)
        self.assertEqual(
            json.loads(pipeline.rpush.call_args.args[1]), history)
        pipeline.expire.assert_called_once_with(key, 3600)
        pipeline.execute.assert_called_once_with()

    def test_group_history_callback_consumes_pending_private_context_once(self):
        try:
            m = importlib.import_module('openai_service')
        except ModuleNotFoundError as exc:
            raise unittest.SkipTest(f"optional dependency missing for openai_service import: {exc}")

        redis = mock.Mock()
        redis.lpop.side_effect = [json.dumps({
            'function_messages': [{'role': 'tool', 'content': 'result'}],
            'function_messages_owner': '100',
        }).encode('utf-8'), None]
        redis.rpush.return_value = 1
        msg = {
            'msgId': 'bot-reply-1',
            'appId': 'app-1',
            'type': 'GROUPCHAT',
            'ctype': 'TEXT',
            'content': 'bot reply',
            'from': {'uid': '101'},
            'to': {'uid': 'group-1'},
            'config': '{}',
            'ext': '{"ai":{"role":"ai","request_msg_id":"user-1"}}',
        }
        with mock.patch.object(
            m.lanying_redis, 'get_redis_connection', return_value=redis, create=True):
            m.group_history_repository.record_received_message({}, msg)
            second_msg = dict(msg, msgId='bot-reply-2', content='second reply')
            m.group_history_repository.record_received_message({}, second_msg)

        first_history = json.loads(redis.rpush.call_args_list[0].args[1])
        second_history = json.loads(redis.rpush.call_args_list[1].args[1])
        self.assertEqual(first_history['content'], 'bot reply')
        self.assertEqual(
            first_history['function_messages'],
            [{'role': 'tool', 'content': 'result'}])
        self.assertEqual(first_history['function_messages_owner'], '100')
        self.assertEqual(second_history['content'], 'second reply')
        self.assertNotIn('function_messages', second_history)
        self.assertEqual(redis.lpop.call_count, 2)
        redis.lpop.assert_called_with(
            'lanying:connector:history:pending:group:app-1:group-1:101:user-1')
        redis.delete.assert_not_called()

    def test_group_history_callback_normalizes_numeric_group_id(self):
        try:
            m = importlib.import_module('openai_service')
        except ModuleNotFoundError as exc:
            raise unittest.SkipTest(f"optional dependency missing for openai_service import: {exc}")

        redis = mock.Mock()
        redis.rpush.return_value = 1
        msg = {
            'msgId': 'bot-reply-2',
            'appId': 'app-1',
            'type': 'GROUPCHAT',
            'ctype': 'TEXT',
            'content': 'bot reply',
            'from': {'uid': 101},
            'to': {'uid': 200},
            'config': '{}',
            'ext': '{"ai":{"role":"ai"}}',
        }
        with mock.patch.object(
            m.lanying_redis, 'get_redis_connection', return_value=redis, create=True):
            m.group_history_repository.record_received_message({}, msg)

        self.assertEqual(
            redis.rpush.call_args.args[0],
            'lanying:connector:history:list:group:app-1:200')

    def test_async_group_error_reply_waits_for_callback_before_shared_history(self):
        try:
            m = importlib.import_module('openai_service')
        except ModuleNotFoundError as exc:
            raise unittest.SkipTest(f"optional dependency missing for openai_service import: {exc}")

        config = {
            'reply_msg_type': 'GROUPCHAT',
            'reply_from': '101',
            'reply_to': 'group-1',
            'send_from': '100',
            'request_msg_id': 'user-1',
            'ext': '',
        }
        msg = {'appId': 'app-1', 'type': 'GROUPCHAT'}
        result = m.ChatHandlerResult(['error reply'], 'internal_error', 'error reply')
        with (
            mock.patch.object(m.group_history_repository, 'save_pending_reply') as save_pending,
            mock.patch.object(m, 'replyMessageAsync') as send_reply,
            mock.patch.object(m, 'add_group_reply_history') as add_history,
            mock.patch.object(m, 'add_debug_message'),
            mock.patch.object(m.time, 'sleep'),
        ):
            m.emit_chat_handler_result(config, msg, result)

        save_pending.assert_called_once()
        send_reply.assert_called_once()
        add_history.assert_not_called()
        self.assertEqual(config['app_id'], 'app-1')

    def test_group_mention_all_without_member_does_not_resolve_twice(self):
        try:
            m = importlib.import_module('openai_service')
        except ModuleNotFoundError as exc:
            raise unittest.SkipTest(f"optional dependency missing for openai_service import: {exc}")

        config = {'from_user_id': '100', 'to_user_id': 'group-1', 'ext': ''}
        msg = {
            'msgId': 'mid-mention-all-empty',
            'appId': 'app-1',
            'type': 'GROUPCHAT',
            'ctype': 'TEXT',
            'content': '@all hello',
            'from': {'uid': '100'},
            'to': {'uid': 'group-1'},
            'config': '{"mentionAll":true,"mentionList":[]}',
            'ext': '',
        }
        with (
            mock.patch.object(m, 'maybe_sync_to_openclaw'),
            mock.patch.object(m, 'find_chatbot_user_ids_in_group_mention', return_value=[]) as find_targets,
            mock.patch.object(m, 'init_chatbot_config'),
            mock.patch.object(m, 'maybe_reply_message_read_ack'),
            mock.patch.object(m, 'maybe_transcription_audio_msg'),
            mock.patch.object(m, 'maybe_save_image_msg'),
            mock.patch.object(m, 'maybe_add_history'),
            mock.patch.object(m, 'handle_chat_message_try', return_value='') as handle_try,
            mock.patch.object(m, 'add_debug_message'),
        ):
            result = m.handle_chat_message(config, msg)

        self.assertIsNone(result)
        find_targets.assert_called_once()
        self.assertEqual(handle_try.call_args.args[3], '')


if __name__ == '__main__':
    unittest.main()
