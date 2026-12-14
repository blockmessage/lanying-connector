import hashlib
import json
import threading
import types
import unittest
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import MagicMock, Mock, patch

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
        assist.validate_private_input(dict(request, language='auto'))
        for invalid in (request, dict(request, language='unsupported')):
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

    def test_only_authenticated_failures_record_ids_at_each_stage(self):
        ids = {'usage_context': {'request_id': 'req'}, 'call_id': 'call'}
        with self.assertNoLogs('lanying.ai_io'):
            self.assertEqual(401, self.call({'Authorization': 'Bearer invalid'}, **ids))
        with self.assertLogs('lanying.ai_io') as logs:
            self.ai.check_message_rate.return_value = {'result': 'error'}
            self.assertEqual(429, self.call(self.header, **ids))
            self.ai.check_message_rate.return_value = {'result': 'ok'}
            self.assertEqual(10002, self.call(self.header, target_language='invalid', **ids))
            self.execute.side_effect = json.JSONDecodeError('invalid JSON', '', 0)
            self.assertEqual(10002, self.call({'access-token': 'cluster'}, **ids))
        records = [json.loads(record.getMessage()) for record in logs.records]
        self.assertEqual([429, 10002, 10002], [record['code'] for record in records])
        self.assertEqual('JSONDecodeError', records[-1]['error_type'])
        for record in records:
            self.assertEqual(('assist_error', 'req', 'call'),
                             (record['event'], record['request_id'], record['call_id']))
            self.assertNotIn('text', record)

    def test_voice_lookup_has_a_separate_private_rate_bucket(self):
        data = {'tool': 'voices', 'app_id': 'app-A', 'user_id': '16'}
        self.ai.check_message_rate.side_effect = lambda _, path: {
            'result': 'ok' if path == 'message_assist_voices' else 'error'
        }
        with self.app.test_request_context('/', method='POST', json=data, headers=self.header):
            self.assertEqual(200, assist.handle(request).json['code'])
        self.ai.check_message_rate.assert_called_once_with('app-A', 'message_assist_voices')
        self.execute.assert_called_once_with(data, None, user_monthly_quota=300)
        self.assertEqual(429, self.call(self.header))

    def test_private_parameters_and_body_limits(self):
        for changes, code in [({'tool': 'other'}, 10002), ({'text': '😀' * 6001}, 413),
                              ({'context': [{}] * 21}, 413), ({'url': 'attachment'}, 10002),
                              ({'usage_context': {'unexpected': 'text'}}, 10002)]:
            self.assertEqual(code, self.call(self.header, **changes))
        self.execute.assert_not_called()

    def test_busy_quota_and_rate_limit_have_distinct_wire_reasons(self):
        self.execute.side_effect = assist.UserQuotaBusy()
        with self.app.test_request_context('/', method='POST', json=self.data, headers=self.header):
            self.assertEqual('user_quota_busy', assist.handle(request).json['reason'])
        self.ai.check_message_rate.return_value = {'result': 'error'}
        with self.app.test_request_context('/', method='POST', json=self.data, headers=self.header):
            self.assertEqual({'code': 429, 'message': '请求过于频繁'}, assist.handle(request).json)

    def test_monthly_quota_configuration_is_validated(self):
        header = 'X-Lanying-AI-User-Monthly-Quota'
        for value in ('0', '-1', 'abc', '2147483648'):
            self.assertEqual(10002, self.call(dict(self.header, **{header: value})))
        self.execute.assert_not_called()
        self.assertEqual(200, self.call(dict(self.header, **{header: '450'})))
        self.assertEqual(450, self.execute.call_args.kwargs['user_monthly_quota'])

    def test_application_quota_rejection_precedes_personal_counting(self):
        self.execute.side_effect = self.real_execute
        self.ai.check_message_deduct_failed.return_value = {'result': 'ok'}
        with patch.object(assist, 'service_config', return_value={'product_id': 7001}), \
             patch.object(assist, 'get_model', return_value=('openai', 'gpt-5-mini', {})), \
             patch.object(assist, 'check_user_monthly_quota') as quota:
            for code, reason in (('no_quota', 'application_quota'), ('daily_quota_fuse_limit_reached', 'application_daily_quota')):
                self.ai.check_message_limit.return_value = {'result': 'error', 'code': code}
                with self.app.test_request_context('/', method='POST', json=self.data, headers=self.header):
                    response = assist.handle(request).json
                self.assertEqual(10027, response['code'])
                self.assertEqual(reason, response['reason'])
            quota.assert_not_called()
            self.ai.get_preset_auth_info.assert_not_called()

    def test_personal_quota_rejection_skips_application_admission_and_auto_recharge(self):
        self.execute.side_effect = self.real_execute
        redis = MagicMock()
        redis.scard.return_value = assist.DEFAULT_USER_MONTHLY_QUOTA
        redis.exists.return_value = 0
        redis.sismember.return_value = False
        redis.get.side_effect = lambda key: redis.set.call_args.args[1]
        pipe = redis.pipeline.return_value.__enter__.return_value
        pipe.get.side_effect = redis.get.side_effect
        self.ai.check_message_deduct_failed.return_value = {'result': 'ok'}
        auto_recharge = Mock()

        def app_admission(*args, before_auto_recharge):
            before_auto_recharge()
            auto_recharge()
            return {'result': 'ok'}

        self.ai.check_message_limit.side_effect = app_admission
        with patch.object(assist, 'service_config', return_value={'product_id': 8005}), \
             patch.object(assist, 'get_model', return_value=('openai', 'gpt-5-mini', {})), \
             patch.object(assist.lanying_redis, 'get_redis_connection', return_value=redis):
            with self.app.test_request_context('/', method='POST', json=self.data, headers=self.header):
                response = assist.handle(request).json
        self.assertEqual(10027, response['code'])
        self.assertEqual('user_monthly_quota', response['reason'])
        auto_recharge.assert_not_called()
        self.ai.get_preset_auth_info.assert_not_called()
        pipe.sadd.assert_not_called()
        pipe.delete.assert_called_once()

    def test_concurrent_admission_cannot_take_last_slot_during_auto_recharge(self):
        import lanying_vendor

        self.execute.side_effect = self.real_execute
        self.ai.check_message_deduct_failed.return_value = {'result': 'ok'}
        self.ai.get_preset_auth_info.return_value = {'api_key': 'mock'}
        for application_admitted in (True, False):
            with self.subTest(application_admitted=application_admitted):
                recharging = threading.Event()
                contender_waiting = threading.Event()
                redis = MagicMock()
                leases = {}
                counts = []
                purchase = Mock()

                def acquire(key, owner, **kwargs):
                    held = leases.setdefault(key, owner)
                    if held != owner:
                        contender_waiting.set()
                        return False
                    return True

                def pipeline():
                    pipe = MagicMock()
                    pipe.__enter__.return_value = pipe
                    pipe.get.side_effect = leases.get
                    pipe.execute.side_effect = lambda: leases.pop(pipe.delete.call_args.args[0])
                    return pipe

                def app_admission(*args, before_auto_recharge):
                    if request.headers.get('X-Test-Recharge') == 'yes':
                        before_auto_recharge()
                        recharging.set()
                        self.assertTrue(contender_waiting.wait(3))
                        purchase()
                        if not application_admitted:
                            return {'result': 'error', 'code': 'no_quota'}
                    return {'result': 'ok'}

                def check_user(app, user, data, limit, *, consume=False, lease=None):
                    self.assertEqual(lease[1], leases.get(lease[0]))
                    if len(counts) >= limit:
                        raise assist.AssistError(10027, 'monthly quota reached', 'user_monthly_quota')
                    if consume:
                        counts.append(data['text'])

                redis.set.side_effect = acquire
                redis.pipeline.side_effect = pipeline
                self.ai.check_message_limit.side_effect = app_admission
                headers = dict(self.header, **{'X-Lanying-AI-User-Monthly-Quota': '1'})
                with patch.object(assist, 'service_config', return_value={'product_id': 8005}), \
                     patch.object(assist, 'get_model', return_value=('openai', 'gpt-5-mini', {'vendor': 'openai'})), \
                     patch.object(assist.lanying_redis, 'get_redis_connection', return_value=redis), \
                     patch.object(assist, 'check_user_monthly_quota', side_effect=check_user), \
                     patch.object(lanying_vendor, 'prepare_chat'), \
                     patch.object(lanying_vendor, 'chat', return_value={'result': 'ok', 'reply': '{"text":"hello"}'}) as chat, \
                     ThreadPoolExecutor(max_workers=2) as workers:
                    first = workers.submit(self.call, dict(headers, **{'X-Test-Recharge': 'yes'}), text='recharge')
                    self.assertTrue(recharging.wait(3))
                    second = workers.submit(self.call, headers, text='regular request')
                    self.assertEqual(200 if application_admitted else 10027, first.result(timeout=3))
                    self.assertEqual(10027 if application_admitted else 200, second.result(timeout=3))
                purchase.assert_called_once()
                chat.assert_called_once()
                self.assertEqual(['recharge' if application_admitted else 'regular request'], counts)
                self.assertFalse(leases)

    def test_translation_context_budget_is_checked_before_admission(self):
        import lanying_vendor
        import lanying_vendor_baidu

        self.execute.side_effect = self.real_execute
        name = 'ERNIE-3.5-4K-0205'
        model = next(model for model in lanying_vendor_baidu.model_configs() if model['model'] == name)
        data = dict(self.data, text='禰' * 4000, context=[
            {'message_id': '1', 'sender_id': '32', 'type': 'text', 'text': '禰' * 4000},
        ])
        with patch.object(assist, 'service_config', return_value={'product_id': 7001}), \
             patch.object(assist, 'get_model', return_value=('baidu', name, model)), \
             patch.object(assist.lanying_token_budget, 'loaded_encoding_for_model', return_value=None), \
             patch.object(assist, 'check_user_monthly_quota') as quota, \
             patch.object(lanying_vendor, 'chat') as chat:
            self.assertEqual(413, self.call(self.header, **data))
        quota.assert_not_called()
        self.ai.check_message_limit.assert_not_called()
        chat.assert_not_called()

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
