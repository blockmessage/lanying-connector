import hashlib
import types
import unittest
from unittest.mock import Mock, patch

from flask import Flask, request
import lanying_config as config
import lanying_message_assist as assist


class PrivateAssistTest(unittest.TestCase):
    def setUp(self):
        self.app = Flask(__name__)
        self.secret = 'a' * 43
        self.header = {'Authorization': 'Bearer ' + self.secret}
        self.data = {'tool': 'translate', 'app_id': 'app-A', 'user_id': '16',
                     'target_language': 'en', 'text': '你好'}
        self.ai = Mock()
        self.ai.check_access_token_valid.side_effect = lambda: request.headers.get('access-token') == 'cluster'
        self.ai.check_message_rate.return_value = {'result': 'ok'}
        services = types.ModuleType('services')
        services.openai_service = self.ai
        for patcher in (patch.dict('sys.modules', services=services),
                        patch.object(config, 'mode', 'etcd'), patch.object(config, 'prefix', '/apps/'),
                        patch.dict(config.configs, {'/apps/app-A.' + config.AI_ASSIST_AUTH:
                                   hashlib.sha256(self.secret.encode()).hexdigest()})):
            patcher.start()
            self.addCleanup(patcher.stop)
        self.real_execute = assist.execute
        self.execute = self.enter_patch(patch.object(assist, 'execute', return_value={'text': 'hello'}))

    def enter_patch(self, patcher):
        self.addCleanup(patcher.stop)
        return patcher.start()

    def call(self, headers, **changes):
        with self.app.test_request_context('/', method='POST', json=dict(self.data, **changes), headers=headers):
            return assist.handle(request).json['code']

    def test_synthesize_requires_supported_language(self):
        request = {'tool': 'synthesize', 'app_id': 'app', 'user_id': '16', 'text': '你好'}
        assist.validate_private_input(dict(request, language='en'))
        for invalid in (request, dict(request, language='auto')):
            with self.assertRaises(assist.AssistError) as error:
                assist.validate_private_input(invalid)
            self.assertEqual(10002, error.exception.code)

    def test_synthesize_accepts_optional_voice(self):
        request = {'tool': 'synthesize', 'app_id': 'app', 'user_id': '16', 'text': 'Hello', 'language': 'en'}
        assist.validate_private_input(request)
        assist.validate_private_input(dict(request, voice='nova'))
        for invalid in (None, '', ' ', 'v' * 65, ['alloy']):
            with self.assertRaises(assist.AssistError) as error:
                assist.validate_private_input(dict(request, voice=invalid))
            self.assertEqual(10002, error.exception.code)

    def test_tenant_authentication_precedes_rate_and_execution(self):
        for headers, changes in [({}, {}), (self.header, {'app_id': 'app-B'}),
                                 (dict(self.header, **{'access-token': 'cluster'}), {}),
                                 ({'Authorization': 'Bearer wrong'}, {})]:
            self.assertEqual(401, self.call(headers, **changes))
        self.execute.assert_not_called()
        self.ai.check_message_rate.assert_not_called()
        self.assertEqual(200, self.call(self.header))
        self.ai.check_message_rate.assert_called_once_with('app-A', 'message_assist')
        self.assertEqual('app-A', self.execute.call_args.args[0]['app_id'])
        self.assertEqual(200, self.call({'access-token': 'cluster'}, app_id='public-app'))
        self.ai.check_message_rate.return_value = {'result': 'error'}
        self.assertEqual(429, self.call(self.header))

    def test_voice_lookup_has_a_separate_private_rate_bucket(self):
        data = {'tool': 'voices', 'app_id': 'app-A', 'user_id': '16'}
        self.ai.check_message_rate.side_effect = lambda _, path: {
            'result': 'ok' if path == 'message_assist_voices' else 'error'
        }
        with self.app.test_request_context('/', method='POST', json=data, headers=self.header):
            self.assertEqual(200, assist.handle(request).json['code'])
        self.ai.check_message_rate.assert_called_once_with('app-A', 'message_assist_voices')
        self.execute.assert_called_once_with(data, None)
        self.assertEqual(429, self.call(self.header))

    def test_private_parameters_and_body_limits(self):
        for changes, code in [({'tool': 'other'}, 10002), ({'text': '😀' * 6001}, 413),
                              ({'context': [{}] * 21}, 413), ({'url': 'attachment'}, 10002),
                              ({'usage_context': {'unexpected': 'text'}}, 10002)]:
            self.assertEqual(code, self.call(self.header, **changes))
        self.execute.assert_not_called()

    def test_revocation_and_failed_etcd_write(self):
        with patch.dict(config.configs, {'/apps/app-A.' + config.AI_ASSIST_AUTH: ''}):
            self.assertEqual(401, self.call(self.header))
        with patch.object(config, 'etcd', None), self.assertRaises(RuntimeError):
            config.save_config('app-A', config.AI_ASSIST_AUTH, '""')
        with patch.object(config, 'etcd') as etcd:
            config.save_config('app-A', config.AI_ASSIST_AUTH, '""')
            etcd.put.assert_called_once_with('/apps/app-A.' + config.AI_ASSIST_AUTH, '""')
            etcd.put.side_effect = RuntimeError()
            with self.assertRaises(RuntimeError):
                config.save_config('app-A', config.AI_ASSIST_AUTH, '""')

    def test_closed_plan_blocks_assist_without_changing_quota_identity(self):
        original = {'product_id': 7001, 'tenant_id': 123}
        with patch.dict(config.configs, {'/apps/app-A.lanying_connector': original,
                                       '/apps/app-A.' + config.MESSAGE_PLAN_ENABLED: False}):
            with self.assertRaises(assist.AssistError) as failure:
                assist.service_config('app-A')
            self.assertEqual(11027, failure.exception.code)
            self.assertEqual(7001, original['product_id'])
        with patch.object(config, 'etcd', None), self.assertRaises(RuntimeError):
            config.save_config('app-A', config.MESSAGE_PLAN_ENABLED, 'false')

    def test_changed_configuration_is_rejected_before_model_execution(self):
        self.execute.side_effect = self.real_execute
        with patch.object(assist, 'service_config', return_value={'product_id': 7001}), \
             patch.object(assist, 'get_model') as model:
            self.assertEqual(10027, self.call(dict(self.header, **{'X-Lanying-AI-Config-Version': 'stale'})))
        model.assert_not_called()

    def test_delinquent_app_cannot_reuse_a_cached_result_via_check(self):
        self.ai.check_message_deduct_failed.return_value = {'result': 'error', 'code': 'deduct_failed'}
        self.data = {'tool': 'check', 'app_id': 'app-A', 'user_id': '16'}
        self.execute.side_effect = self.real_execute
        with patch.object(assist, 'service_config', return_value={'product_id': 7001}):
            self.assertEqual(10027, self.call(self.header))
            self.assertEqual(10027, self.call({'access-token': 'cluster'}))
        with patch.dict(config.configs, {'/apps/app-A.' + config.MESSAGE_PLAN_ENABLED: False}):
            self.assertEqual(11027, self.call(self.header))
            self.assertEqual(11027, self.call({'access-token': 'cluster'}))
