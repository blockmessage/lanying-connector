import copy
import json
import socket
import ssl
import sys
import time
import types
import unittest
from contextlib import nullcontext
from unittest import mock
from test_grow_ai_patch import load_grow_ai


class Redis:
    def __init__(self):
        self.hashes = {}
        self.values = {}
        self.expires = {}
        self.sorted_sets = {}
    def lock(self, *args, **kwargs):
        return nullcontext()
    def pipeline(self):
        return self
    def __enter__(self):
        return self
    def __exit__(self, *args):
        pass
    def execute(self):
        return []
    def hset(self, key, field=None, value=None, mapping=None):
        self.hashes.setdefault(key, {}).update({str(k): (v.decode() if isinstance(v, bytes) else str(v)) for k, v in (mapping or {field: value}).items()})
    def hmset(self, key, mapping):
        self.hset(key, mapping=mapping)
    def hget(self, key, field):
        value = self.hashes.get(key, {}).get(field)
        return value.encode() if value is not None else None
    def hlen(self, key):
        return len(self.hashes.get(key, {}))
    def hvals(self, key):
        return [value.encode() for value in self.hashes.get(key, {}).values()]
    def hexists(self, key, field):
        return field in self.hashes.get(key, {})
    def hdel(self, key, field):
        self.hashes.get(key, {}).pop(field, None)
    def delete(self, key):
        self.hashes.pop(key, None)
        self.values.pop(key, None)
    def set(self, key, value, nx=False, ex=None):
        if nx and self.get(key) is not None:
            return False
        self.values[key] = value
        self.expires.pop(key, None)
        if ex:
            self.expire(key, ex)
        return True
    def get(self, key):
        if key in self.expires and self.expires[key] <= time.time():
            self.delete(key)
        return self.values.get(key)
    def expire(self, key, seconds):
        self.expireat(key, int(time.time()) + seconds)
    def expireat(self, key, until):
        self.expires[key] = until
    def zadd(self, key, values):
        self.sorted_sets.setdefault(key, {}).update(values)
    def zremrangebyscore(self, key, lower, upper):
        items = self.sorted_sets.get(key, {})
        self.sorted_sets[key] = {k: v for k, v in items.items() if v > upper}
    def zrange(self, key, start, end):
        return list(self.sorted_sets.get(key, {}))
    def zcount(self, key, lower, upper):
        return sum(v > int(lower[1:]) for v in self.sorted_sets.get(key, {}).values())
    def mget(self, keys):
        return [self.get(key) for key in keys]
    def incrby(self, key, amount):
        self.values[key] = self.values.get(key, 0) + amount
        return self.values[key]


class CustomDomainsTest(unittest.TestCase):
    def setUp(self):
        self.policy = self.patch(mock.patch('lanying_seenical_region.policy', return_value={'allow_mainland': True}))
        self.g = load_grow_ai()
        self.r = Redis()
        self.billing = types.SimpleNamespace(state=lambda app: None, paused=lambda value: False)
        self.patch(mock.patch.dict(sys.modules, {'lanying_stripe_entitlements': self.billing}))
        self.g.lanying_redis.get_redis_connection = lambda: self.r
        self.g.lanying_redis.redis_hgetall = lambda redis, key: dict(redis.hashes.get(key, {}))
        self.g.get_site = lambda app, site: dict(self.r.hashes.get(self.g.get_site_key(app, site), {})) or None
        self.g.get_site_list = lambda app: {'data': {'list': [self.g.get_site(app, site) for site in ['s1', 's2'] if self.g.get_site(app, site)]}}
        self.g.lanying_cdn = types.SimpleNamespace(add_cdn=mock.Mock(return_value={'result':'ok'}), delete_cdn=mock.Mock(), update_cdn_scope=mock.Mock(return_value={'result':'ok'}), stop_cdn=mock.Mock(), start_cdn=mock.Mock())
        self.real_check = self.g.check_domain_owner
        self.g.check_domain_owner = mock.Mock(side_effect=lambda app, site, domain, tenant, scope: {
            'result': 'ok', 'data': {'success': True}, 'attempt': {
                'site_id': site, 'domain_name': domain, 'scope': scope, 'expires_at': int(time.time()) + 86400}})
        self.g.get_cdn_source_domain = lambda: 'origin.test'
        self.r.hset(self.g.get_site_key('app', 's1'), mapping={'site_id':'s1','site_name':'site1','domain_id':'','canonical_link':'https://seo.test/'})
    def patch(self, p):
        value=p.start(); self.addCleanup(p.stop); return value
    def add(self, name, limit=3, site='s1', scope='global'):
        return self.g.create_custum_domain('app',site,name,scope,'tenant','off',limit)
    def ready(self, result):
        domain=result['data']; domain_id=domain['domain_id']
        self.g.update_custom_domain_info('app',domain['site_id'],domain_id,'state','ready')
        return domain_id
    def enable_proof(self, verified=False):
        self.g.check_domain_owner = self.real_check
        self.g.lanying_cdn.describe_domain_verify_data = mock.Mock(return_value={
            'result': 'ok', 'data': {'root_domain': 'brand.test', 'verify_key': 'verification', 'verify_code': 'ali'}})
        self.g.lanying_cdn.verify_domain_owner = mock.Mock(return_value=verified)
        self.records = {}
        self.patch(mock.patch.object(self.g.domain_proof, 'txt_values', side_effect=lambda host: self.records.get(host, set())))

    def test_new_free_plan_allows_one_domain_and_keeps_paid_overrides(self):
        self.assertEqual(0, self.g.custom_domain_limit('app', 0))
        with mock.patch.object(self.g, 'get_service_status',
                               return_value={'product_id': 9852, 'status': 'normal'}):
            self.assertEqual(1, self.g.custom_domain_limit('app', 0))
            self.assertEqual('ok', self.add('first.test', 0)['result'])
            self.assertIn('domain_num_exceed', self.add('second.test', 0)['message'])
            self.g.domain_num_limit_changed('app', 3, 'tenant')
            self.assertEqual(3, self.g.custom_domain_limit('app', 0))
            self.g.domain_num_limit_changed('app', 0, 'tenant')
            self.assertEqual(1, self.g.custom_domain_limit('app', 0))

    def test_sole_request_resumes_and_acquires_one_binding(self):
        self.enable_proof()
        pending = self.add('kb.brand.test')['data']
        self.assertEqual(['aliyun'], [r['kind'] for r in pending['records']])
        self.assertEqual([], self.g.get_site_custom_domain_info_list('app', 3, 'other')['data']['pending'])
        listed = self.g.get_site_custom_domain_info_list('app', 3, 'tenant')['data']
        self.assertEqual(([pending], 0), (listed['pending'], listed['total']))
        self.g.lanying_cdn.verify_domain_owner.return_value = True
        self.records['verification.brand.test'] = None
        self.assertTrue(self.add('kb.brand.test')['data']['query_retry'])
        self.g.lanying_cdn.add_cdn.assert_not_called()
        self.records['verification.brand.test'] = {b'ali'}
        domain = self.add('KB.BRAND.TEST.')['data']
        self.assertEqual(domain, self.add('kb.brand.test')['data'])
        self.g.lanying_cdn.add_cdn.assert_called_once()
        self.assertFalse(self.g.get_site_custom_domain_info_list('app', 3, 'tenant')['data']['pending'])

    def test_initially_verified_needs_this_requests_token(self):
        self.enable_proof(True)
        data = self.add('kb.brand.test')['data']
        self.assertEqual('_seenical.kb', data['verify_key'])
        self.assertTrue(data['verify_code'].startswith('seenical_verify='))
        self.records['_seenical.kb.brand.test'] = {b'seenical_verify=wrong'}
        self.assertEqual(data, self.add('kb.brand.test')['data'])
        self.g.lanying_cdn.add_cdn.assert_not_called()
        self.records['_seenical.kb.brand.test'] = {data['verify_code'].encode()}
        self.assertEqual('wait_cname', self.add('kb.brand.test')['data']['state'])

    def test_sibling_application_invalidates_both_exemptions(self):
        self.enable_proof()
        self.add('kb.brand.test')
        self.r.hset(self.g.get_site_key('other', 's2'), mapping={'site_id':'s2','site_name':'another'})
        second = self.g.create_custum_domain('other', 's2', 'news.brand.test', 'global', 'other-tenant', 'off', 3)['data']
        self.assertEqual(['aliyun', 'seenical'], [r['kind'] for r in second['records']])
        self.g.lanying_cdn.verify_domain_owner.return_value = True
        self.records['verification.brand.test'] = {b'ali'}
        self.records['_seenical.kb.brand.test'] = {second['records'][1]['verify_code'].encode()}
        first = self.add('kb.brand.test')['data']
        self.assertEqual('_seenical.kb', first['verify_key'])
        self.assertNotEqual(first['verify_code'], second['records'][1]['verify_code'])
        self.g.lanying_cdn.add_cdn.assert_not_called()

    def test_unresolved_application_still_counts_as_competing(self):
        self.enable_proof()
        self.add('kb.brand.test')
        describe = self.g.lanying_cdn.describe_domain_verify_data
        metadata = describe.return_value
        describe.return_value = {'result': 'error'}
        self.assertTrue(self.add('shop.brand.test')['data']['query_retry'])
        describe.return_value = metadata
        self.g.lanying_cdn.verify_domain_owner.return_value = True
        self.records['verification.brand.test'] = {b'ali'}
        self.assertEqual('seenical', self.add('kb.brand.test')['data']['kind'])
        self.g.lanying_cdn.add_cdn.assert_not_called()

    def test_timeout_does_not_establish_a_negative_baseline(self):
        self.enable_proof(None)
        pending = self.add('brand.test')['data']
        self.assertTrue(pending['query_retry'])
        self.g.lanying_cdn.verify_domain_owner.return_value = True
        self.records['verification.brand.test'] = {b'ali'}
        pending = self.add('brand.test')['data']
        self.assertEqual('_seenical', pending['verify_key'])
        self.g.lanying_cdn.add_cdn.assert_not_called()

    def test_preexisting_or_changed_provider_record_cannot_grant_exemption(self):
        self.enable_proof()
        self.records['verification.brand.test'] = {b'ali'}
        self.assertEqual(2, len(self.add('brand.test')['data']['records']))
        self.g.lanying_cdn.verify_domain_owner.return_value = True
        self.assertEqual('seenical', self.add('brand.test')['data']['kind'])
        self.g.lanying_cdn.add_cdn.assert_not_called()

    def test_request_expires_at_original_deadline(self):
        self.enable_proof(True)
        with mock.patch('time.time', return_value=1000):
            first = self.add('kb.brand.test')['data']
        with mock.patch('time.time', return_value=1000 + 86399):
            self.assertEqual(first, self.add('kb.brand.test')['data'])
        with mock.patch('time.time', return_value=1000 + 86400):
            self.assertFalse(self.g.get_site_custom_domain_info_list('app', 3, 'tenant')['data']['pending'])
            self.records['_seenical.kb.brand.test'] = {first['verify_code'].encode()}
            fresh = self.add('kb.brand.test')['data']
            self.assertNotEqual(first['verify_code'], fresh['verify_code'])
            self.g.lanying_cdn.add_cdn.assert_not_called()

    def test_local_dns_propagation_preserves_sole_applicants_exemption(self):
        self.enable_proof()
        first = self.add('kb.brand.test')['data']
        self.g.lanying_cdn.verify_domain_owner.return_value = True
        waiting = self.add('kb.brand.test')['data']
        self.assertEqual('wait_dns', waiting['notice'])
        self.assertEqual(first['records'], waiting['records'])
        self.assertEqual([waiting], self.g.get_site_custom_domain_info_list('app', 3, 'tenant')['data']['pending'])
        self.g.lanying_cdn.add_cdn.assert_not_called()
        self.records['verification.brand.test'] = {b'ali'}
        self.assertEqual('wait_cname', self.add('kb.brand.test')['data']['state'])

    def test_permission_errors_preserve_challenge_and_deadline(self):
        self.enable_proof(True)
        first = self.add('kb.brand.test')['data']
        for api in (self.g.lanying_cdn.describe_domain_verify_data, self.g.lanying_cdn.verify_domain_owner):
            api.side_effect = PermissionError()
            waiting = self.add('kb.brand.test')['data']
            self.assertEqual('domain_provider_access_denied', waiting['notice'])
            self.assertEqual(first['records'], waiting['records'])
            self.assertEqual(first['expires_at'], waiting['expires_at'])
            self.assertEqual([waiting], self.g.get_site_custom_domain_info_list('app', 3, 'tenant')['data']['pending'])
            api.side_effect = None
        self.records['_seenical.kb.brand.test'] = {first['verify_code'].encode()}
        self.assertEqual('wait_cname', self.add('kb.brand.test')['data']['state'])

    def test_lost_binding_response_rechecks_only_the_original_target(self):
        self.enable_proof(True)
        first = self.add('kb.brand.test')['data']
        self.records['_seenical.kb.brand.test'] = {first['verify_code'].encode()}
        provider = self.g.lanying_cdn
        provider.add_cdn.return_value = {'result': 'error', 'message': 'domain_binding_unconfirmed'}
        outcomes = ('domain_binding_unconfirmed', 'domain_provider_access_denied',
                    'domain_binding_target_mismatch', 'matched')
        provider.check_binding_target = mock.Mock(side_effect=outcomes)
        for reason in outcomes[:-1]:
            waiting = self.add('kb.brand.test')['data']
            self.assertEqual(reason, waiting['notice'])
            listing = self.g.get_site_custom_domain_info_list('app', 3, 'tenant')['data']
            self.assertEqual(([], [waiting]), (listing['list'], listing['pending']))
        self.g.get_cdn_source_domain = lambda: 'different.test'
        done = self.add('kb.brand.test', scope='overseas')['data']
        self.assertEqual(('wait_cname', 'global'), (done['state'], done['scope']))
        self.assertEqual('origin.test', done['cdn_source_domain'])
        provider.add_cdn.assert_called_once_with('kb.brand.test', 'origin.test', 'global')
        self.assertEqual([mock.call('kb.brand.test', 'origin.test', 'global', mock.ANY)] * 4, provider.check_binding_target.call_args_list)
        self.assertEqual(done, self.add('kb.brand.test')['data'])

    def test_submission_survives_expiry_and_reserves_the_last_slot(self):
        self.enable_proof(True)
        name = 'kb.brand.test'
        provider = self.g.lanying_cdn
        provider.add_cdn.return_value = {'result': 'error', 'message': 'domain_binding_unconfirmed'}
        provider.check_binding_target = mock.Mock(side_effect=['domain_binding_unconfirmed', 'matched'])
        with mock.patch('time.time', return_value=1000):
            first = self.add(name, 1)['data']
            self.records['_seenical.' + name] = {first['verify_code'].encode()}
            waiting = self.add(name, 1)['data']
        self.assertTrue(waiting['binding_submitted'])
        self.assertNotIn('expires_at', waiting)
        self.assertEqual([], waiting['records'])
        key = self.g.domain_proof.application_key('tenant', 'app', 's1', name)
        with mock.patch('time.time', return_value=first['expires_at'] + 1):
            self.assertIsNone(self.r.get(key))
            self.assertEqual([waiting], self.g.get_site_custom_domain_info_list('app', 1, 'tenant')['data']['pending'])
            self.assertEqual([], self.g.get_site_custom_domain_info_list('app', 1, 'other')['data']['pending'])
            self.assertEqual('domain_num_exceed(2/1)', self.add('other.brand.test', 1)['message'])
            self.r.hset(self.g.get_site_key('app', 's2'), mapping={'site_id': 's2', 'site_name': 'second'})
            self.assertEqual('domain_operation_busy', self.add(name, 1, site='s2')['message'])
            self.r.set('lanying_connector:custom_domain_limit:app', 0)
            domain = self.add(name, 0)['data']
            self.assertEqual('wait_cname', domain['state'])
            self.assertEqual('offline', domain['cdn_status'])
            provider.stop_cdn.assert_called_once_with(name)
            self.assertEqual(0, self.r.hlen(self.g.domain_proof.submissions_key('app')))
            self.assertFalse(self.g.get_site_custom_domain_info_list('app', 0, 'tenant')['data']['pending'])
        provider.add_cdn.assert_called_once()
        self.assertEqual([mock.call(name, 'origin.test', 'global', 1000)] * 2, provider.check_binding_target.call_args_list)
        self.assertEqual(2, provider.verify_domain_owner.call_count)

    def test_dns_failure_before_send_releases_slot_for_retry(self):
        import lanying_cdn as cdn
        self.enable_proof(True)
        name = 'kb.brand.test'
        first = self.add(name, 1)['data']
        self.records['_seenical.' + name] = {first['verify_code'].encode()}
        provider = self.g.lanying_cdn
        provider.add_cdn.side_effect = cdn.add_cdn
        provider.check_binding_target = mock.Mock()
        credentials = {'ALIBABA_CLOUD_CDN_ACCESS_KEY_ID': 'test', 'ALIBABA_CLOUD_CDN_ACCESS_KEY_SECRET': 'test'}
        with mock.patch.dict('os.environ', credentials, clear=True), mock.patch(
                'socket.getaddrinfo', side_effect=socket.gaierror('lookup failed')) as lookup:
            self.assertEqual('fail_to_create_cdn', self.add(name, 1)['message'])
            lookup.assert_called_once()
        provider.check_binding_target.assert_not_called()
        self.assertIsNone(self.r.get(self.g.domain_binding_key(name)))
        self.assertEqual(0, self.r.hlen(self.g.domain_proof.submissions_key('app')))
        key = self.g.domain_proof.application_key('tenant', 'app', 's1', name)
        saved = json.loads(self.r.get(key))
        self.assertEqual(first['verify_code'], 'seenical_verify=' + saved['token'])
        self.assertEqual(first['expires_at'], saved['expires_at'])
        provider.add_cdn.side_effect = None
        self.assertEqual('wait_cname', self.add(name, 1)['data']['state'])

    def test_recovered_binding_retries_quota_sync_after_stop_failure(self):
        provider = self.g.lanying_cdn
        provider.add_cdn.return_value = {'result': 'error', 'message': 'domain_binding_unconfirmed'}
        provider.check_binding_target = mock.Mock(side_effect=['domain_binding_unconfirmed', 'matched'])
        self.add('first.test', 1)
        self.g.domain_num_limit_changed('app', 0, 'tenant')
        provider.stop_cdn.side_effect = RuntimeError('provider unavailable')
        task = mock.Mock()
        with mock.patch.dict(sys.modules, {'lanying_tasks': types.SimpleNamespace(grow_ai_domain_limit_sync_task=task)}):
            recovered = self.add('first.test', 0)['data']
        task.apply_async.assert_called_once_with(args=['app'], countdown=30)
        self.assertNotEqual('offline', recovered.get('cdn_status'))
        provider.stop_cdn.side_effect = None
        self.g.sync_custom_domain_limit('app')
        retry = self.add('first.test', 0)['data']
        self.assertEqual((recovered['domain_id'], 'offline'), (retry['domain_id'], retry['cdn_status']))
        provider.add_cdn.assert_called_once()

    def test_certificate_verification_failure_releases_slot_for_original_request(self):
        import lanying_cdn as cdn
        from urllib3.connection import HTTPSConnection
        from urllib3.util.ssl_match_hostname import CertificateError

        self.enable_proof(True)
        name = 'kb.brand.test'
        first = self.add(name, 1)['data']
        self.records['_seenical.' + name] = {first['verify_code'].encode()}
        provider = self.g.lanying_cdn
        provider.add_cdn.side_effect = cdn.add_cdn
        provider.check_binding_target = mock.Mock()
        credentials = {'ALIBABA_CLOUD_CDN_ACCESS_KEY_ID': 'test', 'ALIBABA_CLOUD_CDN_ACCESS_KEY_SECRET': 'test'}
        for error in (ssl.SSLCertVerificationError('certificate verify failed'), CertificateError('hostname mismatch')):
            with self.subTest(error=type(error).__name__), mock.patch.dict('os.environ', credentials, clear=True), \
                    mock.patch.object(HTTPSConnection, 'connect', side_effect=error), mock.patch.object(HTTPSConnection, 'request') as send:
                self.assertEqual('fail_to_create_cdn', self.add(name, 1)['message'])
                send.assert_not_called()
                self.assertEqual(0, self.r.hlen(self.g.domain_proof.submissions_key('app')))
                self.assertIsNone(self.r.get(self.g.domain_binding_key(name)))
        provider.check_binding_target.assert_not_called()
        provider.add_cdn.side_effect = None
        self.assertEqual('wait_cname', self.add(name, 1)['data']['state'])

    def test_uncertain_ssl_error_preserves_reservation_and_only_checks_original_target(self):
        import lanying_cdn as cdn
        from urllib3.connection import HTTPSConnection

        name = 'kb.brand.test'
        provider = self.g.lanying_cdn
        provider.add_cdn.side_effect = cdn.add_cdn
        provider.check_binding_target = mock.Mock(side_effect=['domain_binding_unconfirmed', 'matched'])
        credentials = {'ALIBABA_CLOUD_CDN_ACCESS_KEY_ID': 'test', 'ALIBABA_CLOUD_CDN_ACCESS_KEY_SECRET': 'test'}
        with mock.patch.dict('os.environ', credentials, clear=True), mock.patch.object(HTTPSConnection, 'connect'), \
                mock.patch.object(HTTPSConnection, 'request', side_effect=ssl.SSLError('TLS stream interrupted')) as send:
            self.assertTrue(self.add(name, 1)['data']['binding_submitted'])
            self.assertEqual('domain_num_exceed(2/1)', self.add('other.test', 1)['message'])
            self.assertEqual('wait_cname', self.add(name, 1)['data']['state'])
            send.assert_called_once()
        provider.add_cdn.assert_called_once()
        self.assertEqual(2, provider.check_binding_target.call_count)

    def test_original_request_reconciles_when_stop_and_queue_both_fail(self):
        name = 'first.test'
        provider = self.g.lanying_cdn
        provider.add_cdn.return_value = {'result': 'error', 'message': 'domain_binding_unconfirmed'}
        provider.check_binding_target = mock.Mock(side_effect=['domain_binding_unconfirmed', 'matched'])
        self.add(name, 1)
        self.g.domain_num_limit_changed('app', 0, 'tenant')
        provider.stop_cdn.side_effect = TimeoutError()
        task = mock.Mock()
        task.apply_async.side_effect = ConnectionError('queue unavailable')
        with mock.patch.dict(sys.modules, {'lanying_tasks': types.SimpleNamespace(grow_ai_domain_limit_sync_task=task)}):
            with self.assertRaisesRegex(ConnectionError, 'queue unavailable'):
                self.add(name, 1)
        stored = self.g.app_custom_domains('app')[0]
        provider.stop_cdn.side_effect = None
        def refreshed_row():
            return self.g.get_site_custom_domain_info_list('app', 1, 'tenant')['data']['list'][0]
        row = refreshed_row()
        self.assertTrue(row['cdn_quota_sync_needed'])
        def retry_from_list(site='s1'):
            return self.g.retry_bound_domain_quota('app', site, row['domain_id'], 1)
        self.assertEqual('domain_not_exist', retry_from_list('s2')['message'])
        # If the quota has recovered during the outage, the old stop is obsolete.
        self.r.set('lanying_connector:custom_domain_limit:app', 1)
        self.assertEqual('ok', retry_from_list()['result'])
        self.assertFalse(refreshed_row()['cdn_quota_sync_needed'])
        self.assertEqual(stored['domain_id'], self.add(name, 0)['data']['domain_id'])
        provider.stop_cdn.assert_called_once_with(name)
        # A paused subscription has zero slots; stale request parameters cannot override it.
        self.billing.state = lambda app: {'max_domain_num': 1}
        self.billing.paused = lambda config: True
        self.assertTrue(refreshed_row()['cdn_quota_sync_needed'])
        self.assertEqual('ok', retry_from_list()['result'])
        self.assertEqual('ok', retry_from_list()['result'])
        self.assertFalse(refreshed_row()['cdn_quota_sync_needed'])
        result = self.add(name, 1)['data']
        self.assertEqual((stored['domain_id'], 'offline'), (result['domain_id'], result['cdn_status']))
        self.assertEqual(result, self.add(name, 1)['data'])
        self.assertEqual(2, provider.stop_cdn.call_count)
        self.assertEqual('service_is_expired', self.add('other.test', 1)['message'])
        provider.add_cdn.assert_called_once()
        task.apply_async.assert_called_once()

    def test_account_rejection_releases_reservation_and_preserves_proof(self):
        self.enable_proof(True)
        name = 'kb.brand.test'
        first = self.add(name, 1)['data']
        self.records['_seenical.' + name] = {first['verify_code'].encode()}
        provider = self.g.lanying_cdn
        provider.add_cdn.return_value = {'result': 'error', 'message': 'domain_provider_account_exception'}
        denied = self.add(name, 1)['data']
        self.assertEqual(('domain_provider_account_exception', first['expires_at']),
                         (denied['notice'], denied['expires_at']))
        self.assertEqual(0, self.r.hlen(self.g.domain_proof.submissions_key('app')))
        self.assertIsNone(self.r.get(self.g.domain_binding_key(name)))
        for api in (provider.describe_domain_verify_data, provider.verify_domain_owner):
            api.side_effect = self.g.domain_proof.ProviderAccountError()
            self.assertEqual(denied, self.add(name, 1)['data'])
            api.side_effect = None
        provider.add_cdn.return_value = {'result': 'ok'}
        self.assertEqual('wait_cname', self.add(name, 1)['data']['state'])

    def test_cdn_configuration_uses_saved_origin_with_legacy_fallback(self):
        domain = self.add('origin-check.test')['data']
        self.g.get_cdn_source_domain = lambda: 'new-origin.test'
        cdn = self.g.lanying_cdn
        cdn.set_cdn_domain_config = mock.Mock()
        cdn.set_cdn_domain_cert = mock.Mock()
        self.g.maybe_init_analytics = mock.Mock()
        self.g.maybe_sync_to_github = mock.Mock()
        domain.update(cdn_ready='ready', http_ready='ready', cert_ready='ready', cert_pem='pem', cert_key='key')
        for origin in ('origin.test', 'new-origin.test'):
            result = self.g.do_cdn_config_task_run_internal('app', 's1', domain['domain_id'], domain, 'tenant')
            self.assertEqual('ok', result['result'])
            cdn.set_cdn_domain_config.assert_called_with('origin-check.test', origin, 'site1')
            domain.pop('cdn_source_domain', None)

    def test_add_preserves_primary_and_counts_every_domain(self):
        first=self.ready(self.add('first.test',2))
        self.assertEqual('ok', self.g.set_primary_custom_domain('app','s1',first)['result'])
        second=self.add('second.test',2,scope='overseas')
        self.assertEqual('ok',second['result'])
        self.assertEqual(first,self.g.get_site('app','s1')['domain_id'])
        self.assertEqual('domain_num_exceed(3/2)',self.add('third.test',2)['message'])
        self.g.lanying_cdn.delete_cdn.assert_not_called()
        self.assertEqual(2,len(self.g.app_custom_domains('app')))
    def test_reconfigure_same_domain_reuses_slot_and_provider_binding(self):
        first=self.add('first.test',1)
        result=self.add('FIRST.TEST',1,scope='overseas')
        self.assertEqual(first['data']['domain_id'],result['data']['domain_id'])
        self.assertEqual(1,self.g.lanying_cdn.add_cdn.call_count)
        self.g.lanying_cdn.update_cdn_scope.assert_called_once_with('first.test','overseas')
        self.g.lanying_cdn.delete_cdn.assert_not_called()
    def test_region_update_cannot_recreate_a_removed_binding(self):
        domain_id=self.add('first.test')['data']['domain_id']
        self.g.remove_custom_domain('app','s1',domain_id)
        result=self.g.create_custum_domain('app','s1','first.test','overseas','tenant','off',3,domain_id)
        self.assertEqual('domain_not_exist',result['message'])
        self.assertEqual(1,self.g.lanying_cdn.add_cdn.call_count)

    def test_primary_is_explicit_ready_and_does_not_change_seo(self):
        first=self.add('first.test'); second=self.add('second.test')
        self.assertEqual('domain_not_ready',self.g.set_primary_custom_domain('app','s1',second['data']['domain_id'])['message'])
        second_id=self.ready(second)
        self.g.set_primary_custom_domain('app','s1',second_id)
        site=self.g.get_site('app','s1')
        self.assertEqual('https://second.test/',site['custom_site_url'])
        self.assertEqual('https://seo.test/',site['canonical_link'])
    def test_primary_domain_jobs_read_current_binding_and_quota_without_whole_site_sync(self):
        g = self.g
        self.r.hset(g.get_site_key('app', 's1'), mapping={
            'app_id': 'app', 'type': 'gitbook', 'site_template': 'seenical', 'github_hosting': 'off',
            'github_url': 'https://github.com/org/docs', 'official_website_url': 'https://brand.test/',
            'site_languages_sync_status': 'queued', 'language_upgrade_url': 'pending'})
        g.executor = mock.Mock()
        g.maybe_sync_to_github = mock.Mock()
        repo = mock.Mock()
        g.managed_site_repository = mock.Mock(return_value=(repo, 'org', 'docs'))
        first = self.ready(self.add('docs.first.test', 2))
        second = self.ready(self.add('help.other.test', 2))
        for domain in (first, second):
            self.assertEqual('ok', g.set_primary_custom_domain('app', 's1', domain)['result'])
            if domain == first:
                stale = g.get_site('app', 's1')
        self.assertEqual('https://help.other.test/', g.site_with_logo_domain(stale, refresh=True)['custom_site_url'])
        self.assertEqual(2, g.executor.submit.call_count)

        def execute(job):
            fn, *args = job.args
            fn(*args)

        with mock.patch.object(g.site_languages, 'sync_logo_links') as sync:
            for job in reversed(g.executor.submit.call_args_list):
                execute(job)
                self.assertEqual('https://help.other.test/', sync.call_args.args[1]['custom_site_url'])
            for limit, url in [(1, ''), (2, 'https://help.other.test/')]:
                g.apply_custom_domain_limit('app', limit)
                execute(g.executor.submit.call_args)
                self.assertEqual(url, sync.call_args.args[1]['custom_site_url'])
                self.assertEqual(url, g.site_with_logo_domain(stale, refresh=True)['custom_site_url'])
            self.assertEqual(4, g.executor.submit.call_count)
            self.assertEqual('ok', g.remove_custom_domain('app', 's1', first)['result'])
            self.assertEqual(4, g.executor.submit.call_count)
            self.assertEqual('ok', g.remove_custom_domain('app', 's1', second)['result'])
            self.assertEqual(5, g.executor.submit.call_count)
            execute(g.executor.submit.call_args)
            self.assertEqual('', sync.call_args.args[1]['custom_site_url'])
        g.maybe_sync_to_github.assert_not_called()
        site = g.get_site('app', 's1')
        self.assertEqual('pending', site['language_upgrade_url'])
        self.assertEqual('queued', site['site_languages_sync_status'])
        self.assertEqual('https://brand.test/', site['official_website_url'])
        self.assertEqual('https://seo.test/', site['canonical_link'])

    def test_delayed_logo_job_stays_bound_to_original_repository_branch_and_directory(self):
        g = self.g
        key = g.get_site_key('app', 's1')
        self.r.hset(key, mapping={'app_id': 'app', 'type': 'gitbook', 'github_url': 'https://github.com/Org/Docs',
                                  'github_base_branch': 'release', 'github_base_dir': '/kb/'})
        g.executor = mock.Mock()
        g.managed_site_repository = mock.Mock()
        g.queue_primary_domain_logo('app', 's1')
        worker, *args = g.executor.submit.call_args.args
        for field, value in [('github_url', 'https://github.com/org/other'),
                             ('github_base_branch', 'master'), ('github_base_dir', '/other')]:
            with self.subTest(field=field), mock.patch.dict(self.r.hashes[key], {field: value}):
                worker(*args)
                g.managed_site_repository.assert_not_called()
        self.assertEqual(g.site_repository_lock_key('org/docs'), g.site_repository_lock_key('Org/Docs'))

    def test_self_managed_save_skips_stale_revision_or_changed_target_under_lock(self):
        g = self.g
        key = g.get_site_key('app', 's1')
        self.r.hset(key, mapping={'app_id': 'app', 'type': 'gitbook', 'github_hosting': 'off',
                                  'github_url': 'https://github.com/org/docs', 'agent_tools_revision': '1'})
        saved = g.get_site('app', 's1')
        g.sync_single_language_book = mock.Mock(return_value={'result': 'ok'})
        for change in ({'agent_tools_revision': '2'}, {'github_url': 'https://github.com/org/new'},
                       {'github_base_branch': 'release'}, {'github_base_dir': '/other'}, {'type': 'other'}):
            with self.subTest(change=change), mock.patch.dict(self.r.hashes[key], change):
                self.assertEqual({'result': 'ok'}, g.sync_to_github(saved, saved))
                g.sync_single_language_book.assert_not_called()
        self.r.hset(key, 'custom_site_url', '')
        g.sync_to_github(saved, saved)
        g.sync_single_language_book.assert_called_once_with(saved, g.get_site('app', 's1'))

    def test_remove_requires_primary_switch_and_releases_quota(self):
        first=self.ready(self.add('first.test',2)); second=self.ready(self.add('second.test',2))
        self.g.set_primary_custom_domain('app','s1',first)
        self.assertEqual('choose_primary_domain_first',self.g.remove_custom_domain('app','s1',first)['message'])
        self.g.set_primary_custom_domain('app','s1',second)
        self.assertEqual('ok',self.g.remove_custom_domain('app','s1',first)['result'])
        self.assertEqual('ok',self.add('third.test',2)['result'])
        self.assertEqual('domain_not_exist',self.g.get_site_custom_domain_info('app','s1',first)['message'])
        self.assertEqual('domain_not_exist',self.g.remove_custom_domain('other','s1',second)['message'])
    def test_failed_provider_removal_keeps_binding_and_quota(self):
        first=self.ready(self.add('first.test',1))
        self.g.lanying_cdn.delete_cdn.side_effect=RuntimeError('provider unavailable')
        self.assertEqual('domain_remove_failed',self.g.remove_custom_domain('app','s1',first)['message'])
        self.assertEqual([first],self.g.site_domain_ids(self.g.get_site('app','s1')))
    def test_last_primary_removal_restores_hosted_url(self):
        first=self.ready(self.add('first.test',1));self.g.set_primary_custom_domain('app','s1',first)
        self.g.remove_custom_domain('app','s1',first)
        site=self.g.get_site('app','s1')
        self.assertEqual('',site['custom_site_url']);self.assertEqual('',site['domain_id'])
        self.assertEqual([],self.g.site_domain_ids(site))
    def test_legacy_membership_and_renew_schedule_are_preserved(self):
        first=self.ready(self.add('first.test'))
        site_key=self.g.get_site_key('app','s1');self.r.hdel(site_key,'domain_ids');self.r.hset(site_key,'domain_id',first)
        self.assertEqual([first],self.g.site_domain_ids(self.g.get_site('app','s1')))
        old={'app_id':'app','site_id':'s1','domain_id':first,'domain_name':'first.test','cert_create_time':1,'tenement_id':'tenant'}
        self.r.hset(self.g.custom_domain_renew_schedule_key(),'app_s1',json.dumps(old))
        second=self.add('second.test')['data']['domain_id']
        self.g.add_custom_domain_renew_schedule('app','s1',second,'second.test',2,'tenant')
        schedules=self.r.hashes[self.g.custom_domain_renew_schedule_key()]
        self.assertEqual(2,len(schedules));self.assertEqual(first,json.loads(schedules['app_s1_'+first])['domain_id'])
        self.assertEqual([first,second],self.g.site_domain_ids(self.g.get_site('app','s1')))
    def test_multi_domain_requires_explicit_target_and_rejects_foreign_id(self):
        first=self.add('first.test')['data']['domain_id'];second=self.add('second.test')['data']['domain_id']
        for domain_id in [None,'foreign']:
            self.assertEqual('domain_not_exist',self.g.get_site_custom_domain_info('app','s1',domain_id)['message'])
        for domain_id in [first,second]:
            self.g.update_custom_domain_info('app','s1',domain_id,'cname','cname.test')
            self.assertEqual(domain_id,self.g.get_site_custom_domain_info('app','s1',domain_id)['data']['domain_id'])
    def test_downgrade_and_restore_apply_per_domain(self):
        first=self.ready(self.add('first.test'));second=self.ready(self.add('second.test'))
        self.g.domain_num_limit_changed('app',1,'tenant')
        self.g.lanying_cdn.stop_cdn.assert_called_once_with('second.test')
        self.assertEqual('domain_not_ready',self.g.set_primary_custom_domain('app','s1',second)['message'])
        listed=self.g.get_site_custom_domain_info_list('app')['data']
        self.assertEqual([False,True],[d['quota_exceeded'] for d in listed['list']])
        self.g.domain_num_limit_changed('app',2,'tenant')
        self.g.lanying_cdn.start_cdn.assert_called_once_with('second.test')
    def test_first_ready_becomes_primary_and_later_completion_preserves_it(self):
        first=self.add('first.test')['data']['domain_id'];second=self.add('second.test')['data']['domain_id']
        self.g.lanying_cdn.set_cdn_domain_cert=mock.Mock()
        self.g.maybe_init_analytics=mock.Mock(return_value=None);self.g.maybe_sync_to_github=mock.Mock()
        self.g.queue_primary_domain_logo = mock.Mock()
        self.g.lanying_slack=types.SimpleNamespace(async_send_message=mock.Mock())
        for domain_id in [second,first]:
            self.r.hset(self.g.get_custom_domain_info_key('app','s1',domain_id), mapping={
                'cdn_ready':'ready','cdn_config_ready':'ready','http_ready':'ready',
                'cert_ready':'ready','cert_pem':'test-cert','cert_key':'test-key','state':'wait_cdn_config'})
            result=self.g.do_cdn_config_task_run('app','s1',domain_id,'tenant',False,0,1)
            self.assertEqual('ok',result['result'])
            self.assertEqual(second,self.g.get_site('app','s1')['domain_id'])
        self.g.queue_primary_domain_logo.assert_called_once_with('app', 's1', site=mock.ANY, analytics_tag=None)
        self.g.maybe_sync_to_github.assert_not_called()
        self.assertEqual('https://seo.test/',self.g.get_site('app','s1')['canonical_link'])
    def test_first_binding_updates_ga4_and_logo_together_without_replaying_site_settings(self):
        g = self.g
        key = g.get_site_key('app', 's1')
        self.r.hset(key, mapping={'app_id': 'app', 'type': 'gitbook', 'github_url': 'https://github.com/org/docs',
                                  'tenement_id': 'tenant', 'google_analytics_property_name': 'property',
                                  'canonical_link': '', 'google_token': 'G-OLD', 'title': 'Unpublished',
                                  'google_analytics_streams': json.dumps({'https://host.test/': {'token': 'G-OLD'}})})
        g.lanying_utils = types.SimpleNamespace(safe_json_loads=json.loads)
        g.lanying_google_analytics = mock.Mock()
        g.lanying_google_analytics.create_stream.return_value = {
            'result': 'ok', 'data': {'name': 'stream', 'webStreamData': {'measurementId': 'G-NEW'}}}
        g.lanying_cdn.set_cdn_domain_cert = mock.Mock()
        g.lanying_slack = mock.Mock()
        g.executor = mock.Mock()
        repo = mock.Mock()
        g.managed_site_repository = mock.Mock(return_value=(repo, 'org', 'docs'))
        book = {'plugins': ['seenical', 'ga4'], 'pluginsConfig': {'ga4': {'tag': 'G-OLD'}}, 'title': 'Live'}
        repo.request.return_value = {'object': {'sha': 'head'}}
        repo.json.side_effect = lambda path, *_a, **_kw: copy.deepcopy(book) if path == 'book.json' else None
        repo.read.return_value = None
        repo.blob.side_effect = lambda data: data
        domain_id = self.add('docs.test')['data']['domain_id']
        self.r.hset(g.get_custom_domain_info_key('app', 's1', domain_id), mapping={
            'cdn_ready': 'ready', 'cdn_config_ready': 'ready', 'http_ready': 'ready',
            'cert_ready': 'ready', 'cert_pem': 'test-cert', 'cert_key': 'test-key', 'state': 'wait_cdn_config'})
        self.assertEqual('ok', g.do_cdn_config_task_run('app', 's1', domain_id, 'tenant', False, 0, 1)['result'])
        worker, *args = g.executor.submit.call_args.args
        worker(*args)
        repo.commit.assert_called_once()
        updated = json.loads(repo.commit.call_args.args[1]['book.json']['sha'])
        self.assertEqual('Live', updated['title'])
        self.assertEqual('G-NEW', updated['pluginsConfig']['ga4']['tag'])
        self.assertEqual('https://docs.test/', updated['pluginsConfig']['logo']['url'])
        self.r.hset(key, 'google_token', 'G-LATER')
        worker(*args)
        self.assertEqual('G-OLD', json.loads(repo.commit.call_args.args[1]['book.json']['sha'])['pluginsConfig']['ga4']['tag'])

    def test_legacy_pending_primary_gets_url_when_configuration_completes(self):
        domain_id = self.add('legacy.test')['data']['domain_id']
        site_key = self.g.get_site_key('app', 's1')
        self.r.hdel(site_key, 'domain_ids')
        self.r.hset(site_key, 'domain_id', domain_id)
        self.r.hset(self.g.get_custom_domain_info_key('app', 's1', domain_id), mapping={
            'cdn_ready': 'ready', 'cdn_config_ready': 'ready', 'http_ready': 'ready',
            'cert_ready': 'ready', 'cert_pem': 'test-cert', 'cert_key': 'test-key', 'state': 'wait_cdn_config'})
        self.g.lanying_cdn.set_cdn_domain_cert = mock.Mock()
        self.g.maybe_init_analytics = mock.Mock()
        self.g.maybe_sync_to_github = mock.Mock()
        self.g.lanying_slack = types.SimpleNamespace(async_send_message=mock.Mock())
        result = self.g.do_cdn_config_task_run('app', 's1', domain_id, 'tenant', False, 0, 1)
        self.assertEqual('ok', result['result'])
        site = self.g.get_site('app', 's1')
        self.assertEqual(domain_id, site['domain_id'])
        self.assertEqual('legacy.test', site['custom_site_name'])
        self.assertEqual('https://legacy.test/', site['custom_site_url'])
        self.assertEqual('https://seo.test/', site['canonical_link'])

    def test_reactivation_uses_stored_scope_for_manual_and_automatic_retry(self):
        alert = self.patch(mock.patch.object(self.g.monitor, 'region_alert'))
        mainland = self.ready(self.add('first.test', scope='global'))
        overseas = self.ready(self.add('second.test', scope='overseas'))
        self.g.domain_num_limit_changed('app', 0, 'tenant')
        self.policy.return_value = {'allow_mainland': False}
        self.g.domain_num_limit_changed('app', 2, 'tenant')
        self.g.lanying_cdn.start_cdn.assert_called_once_with('second.test')
        alert.assert_called_once_with('app', 'domain_mainland_restricted')
        self.assertEqual('offline', self.g.get_custom_domain_info('app', 's1', mainland)['cdn_status'])
        self.assertEqual('domain_mainland_restricted',
                         self.g.retry_bound_domain_quota('app', 's1', mainland, 2)['message'])
        self.policy.return_value = {}
        self.assertEqual('domain_region_unavailable',
                         self.g.retry_bound_domain_quota('app', 's1', mainland, 2)['message'])
        alert.assert_called_with('app', 'domain_region_unavailable')
        alert.reset_mock()
        self.g.update_custom_domain_info('app', 's1', overseas, 'cdn_status', 'offline')
        self.assertEqual('ok', self.g.retry_bound_domain_quota('app', 's1', overseas, 2)['result'])
        self.policy.return_value = {'allow_mainland': True}
        self.assertEqual('ok', self.g.retry_bound_domain_quota('app', 's1', mainland, 2)['result'])
        self.g.lanying_cdn.start_cdn.assert_called_with('first.test')
        alert.assert_not_called()

    def test_region_outage_retries_mainland_once_per_batch_without_blocking_overseas(self):
        self.patch(mock.patch.object(self.g.monitor, 'region_alert'))
        first = self.ready(self.add('first.test'))
        second = self.ready(self.add('second.test'))
        third = self.ready(self.add('third.test', scope='overseas'))
        self.g.domain_num_limit_changed('app', 0, 'tenant')
        self.policy.return_value = {}
        self.policy.reset_mock()
        with mock.patch.object(self.g, 'queue_domain_limit_retry') as queue:
            result = self.g.domain_num_limit_changed('app', 3, 'tenant')
            self.assertEqual('domain_region_unavailable', result['message'])
            self.policy.assert_called_once_with('app')
            self.assertEqual('online', self.g.get_custom_domain_info('app', 's1', third)['cdn_status'])
            self.assertEqual('error', self.g.sync_custom_domain_limit('app')['result'])
            queue.assert_called_once_with('app')
            self.policy.return_value = {'allow_mainland': False}
            self.assertEqual('ok', self.g.domain_num_limit_changed('app', 3, 'tenant')['result'])
            queue.assert_called_once_with('app')
            self.g.lanying_cdn.start_cdn.assert_called_once_with('third.test')
            self.policy.return_value = {'allow_mainland': True}
            self.assertEqual('ok', self.g.sync_custom_domain_limit('app')['result'])
            for domain in (first, second):
                self.assertEqual('online', self.g.get_custom_domain_info('app', 's1', domain)['cdn_status'])

    def test_direct_reconciliation_enqueues_only_one_retry_for_unavailable_region(self):
        self.ready(self.add('first.test'))
        self.g.domain_num_limit_changed('app', 0, 'tenant')
        self.policy.return_value = {}
        with mock.patch.object(self.g, 'queue_domain_limit_retry') as queue:
            self.g.apply_custom_domain_limit('app', 1)
            queue.assert_called_once_with('app')
            self.g.lanying_cdn.start_cdn.assert_not_called()

    def test_busy_quota_notification_is_saved_and_queued_task_uses_latest_limit(self):
        from redis.exceptions import LockError
        first = self.ready(self.add('first.test'))
        second = self.ready(self.add('second.test'))
        queued = mock.Mock()
        with mock.patch.dict(sys.modules, {'lanying_tasks': types.SimpleNamespace(grow_ai_domain_limit_sync_task=queued)}), \
                mock.patch.object(self.r, 'lock', side_effect=LockError('certificate worker holds lock')):
            self.assertEqual('domain_operation_busy', self.g.domain_num_limit_changed('app', 0, 'tenant')['message'])
        self.assertEqual(0, self.g.custom_domain_limit('app'))
        queued.apply_async.assert_called_once_with(args=['app'], countdown=30)
        self.g.sync_custom_domain_limit('app')
        self.assertEqual('offline', self.g.get_custom_domain_info('app', 's1', first)['cdn_status'])
        self.assertEqual('offline', self.g.get_custom_domain_info('app', 's1', second)['cdn_status'])
        # An old queued retry runs after a newer upgrade; it must not reapply zero.
        self.g.domain_num_limit_changed('app', 2, 'tenant')
        self.g.lanying_cdn.stop_cdn.reset_mock()
        self.g.sync_custom_domain_limit('app')
        self.g.lanying_cdn.stop_cdn.assert_not_called()
        self.assertEqual('online', self.g.get_custom_domain_info('app', 's1', second)['cdn_status'])

    def test_stale_list_cannot_overwrite_pending_close_notification(self):
        from redis.exceptions import LockError
        domain_id = self.ready(self.add('first.test', 1))
        queued = mock.Mock()
        def concurrent_list_during_lock_wait(*args, **kwargs):
            # Butler closes AppProduct only after the notification returns;
            # a concurrent list can therefore still supply the previous quota.
            self.assertEqual(0, self.g.custom_domain_limit('app'))
            listed = self.g.get_site_custom_domain_info_list('app', 1)['data']
            self.assertEqual(0, listed['max_domain_num'])
            self.assertTrue(listed['list'][0]['quota_exceeded'])
            raise LockError('certificate worker holds lock')
        with mock.patch.dict(sys.modules, {'lanying_tasks': types.SimpleNamespace(grow_ai_domain_limit_sync_task=queued)}), \
                mock.patch.object(self.r, 'lock', side_effect=concurrent_list_during_lock_wait):
            self.assertEqual('domain_operation_busy', self.g.domain_num_limit_changed('app', 0, 'tenant')['message'])
        queued.apply_async.assert_called_once_with(args=['app'], countdown=30)
        self.assertEqual('ok', self.g.sync_custom_domain_limit('app')['result'])
        self.g.lanying_cdn.stop_cdn.assert_called_once_with('first.test')
        self.assertEqual('offline', self.g.get_custom_domain_info('app', 's1', domain_id)['cdn_status'])
        # A stale create request must not undo the same notification either.
        self.assertEqual('domain_num_exceed(2/0)', self.add('second.test', 1)['message'])
        self.assertEqual(0, self.g.custom_domain_limit('app'))
        self.g.domain_num_limit_changed('app', 2, 'tenant')
        self.assertEqual(2, self.g.get_site_custom_domain_info_list('app', 0)['data']['max_domain_num'])
        self.assertEqual('ok', self.add('second.test', 2)['result'])

    def test_first_list_initializes_legacy_quota_without_overwriting_it(self):
        self.assertIsNone(self.g.custom_domain_limit('app'))
        self.assertEqual(2, self.g.get_site_custom_domain_info_list('app', 2)['data']['max_domain_num'])
        self.assertEqual(2, self.g.custom_domain_limit('app'))
        self.assertEqual(2, self.g.get_site_custom_domain_info_list('app', 1)['data']['max_domain_num'])

    def test_quota_task_retries_contention_then_finishes(self):
        import ast
        from pathlib import Path
        from redis.exceptions import LockError
        tree = ast.parse(Path('lanying_tasks.py').read_text())
        fn = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == 'grow_ai_domain_limit_sync_task')
        fn.decorator_list = []
        namespace = {'lanying_grow_ai': self.g}
        exec(compile(ast.Module(body=[fn], type_ignores=[]), 'quota_task', 'exec'), namespace)
        task = types.SimpleNamespace(retry=mock.Mock(return_value=RuntimeError('retry')))
        domain_id = self.ready(self.add('first.test'))
        self.r.set('lanying_connector:custom_domain_limit:app', 0)
        with mock.patch.object(self.r, 'lock', side_effect=LockError('busy')):
            with self.assertRaisesRegex(RuntimeError, 'retry'):
                namespace['grow_ai_domain_limit_sync_task'](task, 'app')
        self.assertEqual(30, task.retry.call_args.kwargs['countdown'])
        self.assertEqual('ok', namespace['grow_ai_domain_limit_sync_task'](task, 'app')['result'])
        self.assertEqual('offline', self.g.get_custom_domain_info('app', 's1', domain_id)['cdn_status'])

    def test_removed_domain_worker_cannot_reconfigure_it(self):
        domain_id=self.add('first.test')['data']['domain_id']
        self.g.remove_custom_domain('app','s1',domain_id)
        result=self.g.do_cdn_config_task_run('app','s1',domain_id,'tenant',False,0,1)
        self.assertEqual('domain_id_changed',result['message'])
    def test_quota_is_shared_by_sites_and_bound_hostname_cannot_move(self):
        self.add('first.test',2)
        self.r.hset(self.g.get_site_key('app','s2'),mapping={'site_id':'s2','site_name':'site2','domain_id':''})
        self.assertEqual('domain_name_exist',self.add('first.test',2,site='s2')['message'])
        self.assertEqual('ok',self.add('second.test',2,site='s2')['result'])
        self.assertEqual('domain_num_exceed(3/2)',self.add('third.test',2)['message'])

    def test_removal_reports_partial_failure_without_retaining_deleted_binding(self):
        first=self.ready(self.add('first.test'));second=self.ready(self.add('second.test'))
        self.g.domain_num_limit_changed('app',1,'tenant')
        self.g.lanying_cdn.start_cdn.side_effect=RuntimeError('provider unavailable')
        result=self.g.remove_custom_domain('app','s1',first)
        self.assertEqual('domain_removed_restore_failed',result['message'])
        self.assertEqual([second],self.g.site_domain_ids(self.g.get_site('app','s1')))
        self.assertEqual('offline',self.g.get_custom_domain_info('app','s1',second)['cdn_status'])
        self.g.lanying_cdn.start_cdn.side_effect=None
        self.g.domain_num_limit_changed('app',1,'tenant')
        self.assertEqual('online',self.g.get_custom_domain_info('app','s1',second)['cdn_status'])

    def test_cdn_task_retries_when_domain_operation_is_busy(self):
        import ast
        from pathlib import Path
        tree=ast.parse(Path('lanying_tasks.py').read_text())
        fn=next(n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name=='grow_ai_cdn_config_task_run')
        fn.decorator_list=[]
        busy={'result':'error','message':'domain_operation_busy','retry':True,'retry_delay_time':10}
        namespace={'lanying_grow_ai':types.SimpleNamespace(do_cdn_config_task_run=lambda *args:busy),'global_grow_ai_cdn_config_task_run_max_retries':60}
        exec(compile(ast.Module(body=[fn],type_ignores=[]),'cdn_task','exec'),namespace)
        task=types.SimpleNamespace(request=types.SimpleNamespace(retries=0),retry=mock.Mock(return_value=RuntimeError('retry')))
        with self.assertRaisesRegex(RuntimeError,'retry'):
            namespace['grow_ai_cdn_config_task_run'](task,'app','s1','d1','tenant')
        self.assertEqual(10,task.retry.call_args.kwargs['countdown'])

    def test_stripe_access_checks_non_primary_domain_in_same_site(self):
        first=self.ready(self.add('first.test'));second=self.ready(self.add('second.test'))
        # Load the actual access decision without its unrelated persistence imports.
        import ast
        from pathlib import Path
        tree=ast.parse(Path('lanying_stripe_entitlements.py').read_text())
        fn=next(n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name=='site_access')
        self.r.hset('lanying_connector:grow_ai:all_site_list','s1','app')
        namespace={'lanying_redis':self.g.lanying_redis,'state':lambda app:{'max_domain_num':1},'paused':lambda x:False}
        exec(compile(ast.Module(body=[fn],type_ignores=[]),'site_access','exec'),namespace)
        with mock.patch.dict(sys.modules,{'lanying_grow_ai':self.g}):
            self.assertTrue(namespace['site_access']('s1','first.test')['allowed'])
            self.assertFalse(namespace['site_access']('s1','second.test')['allowed'])
            self.assertTrue(namespace['site_access']('s1','hosted.test')['allowed'])

class CdnResponseTest(unittest.TestCase):
    def test_sdk_read_timeout_or_connection_reset_keeps_submission_uncertain(self):
        import lanying_cdn as cdn
        from requests import exceptions as request_errors
        from Tea.core import TeaCore
        credentials = {'ALIBABA_CLOUD_CDN_ACCESS_KEY_ID': 'test', 'ALIBABA_CLOUD_CDN_ACCESS_KEY_SECRET': 'test'}
        with mock.patch.dict('os.environ', credentials, clear=True):
            for error in (request_errors.ReadTimeout(), request_errors.ConnectionError(ConnectionResetError())):
                with self.subTest(error=type(error).__name__), mock.patch.object(
                        TeaCore.https_adapter, 'send', side_effect=error) as send:
                    self.assertEqual('domain_binding_unconfirmed', cdn.add_cdn('kb.brand.test', 'origin.test')['message'])
                    send.assert_called_once()

    def test_only_matching_recent_hosting_target_is_accepted(self):
        import lanying_cdn as cdn
        from alibabacloud_cdn20180510 import models
        target = {'DomainName': 'kb.brand.test', 'CdnType': 'web', 'Scope': 'global',
                  'GmtCreated': '2026-01-01T00:00:00Z', 'SourceModels': {'SourceModel': [
                      {'Type': 'domain', 'Content': 'origin.test', 'Port': 443}]}}
        with mock.patch.object(cdn, 'create_client') as factory:
            def check(data, submitted=1767225600):
                response = models.DescribeCdnDomainDetailResponse().from_map({'body': {'GetDomainDetailModel': data}})
                factory.return_value.describe_cdn_domain_detail_with_options.return_value = response
                return cdn.check_binding_target('kb.brand.test', 'origin.test', 'global', submitted)
            self.assertEqual('matched', check(target))
            self.assertEqual('domain_binding_target_mismatch', check(target, 1767225601))
            for field, value in [('DomainName', 'other.test'), ('Scope', 'domestic'), ('CdnType', 'download'),
                                 ('SourceModels', {'SourceModel': [{'Type': 'domain', 'Content': 'other.test', 'Port': 443}]})]:
                self.assertEqual('domain_binding_target_mismatch', check({**target, field: value}))
            self.assertEqual('domain_binding_unconfirmed', check({}))

    def test_403_uses_provider_business_code(self):
        import lanying_cdn as cdn
        from Tea.exceptions import TeaException
        with mock.patch.object(cdn, 'create_client') as factory:
            client = factory.return_value
            for code, reason, exc in [('AccountException', 'domain_provider_account_exception', cdn.ProviderAccountError),
                                      ('OperationDenied', 'domain_provider_access_denied', PermissionError)]:
                error = TeaException({'code': code, 'data': {'statusCode': 403}})
                client.add_cdn_domain_with_options.side_effect = error
                client.describe_cdn_domain_detail_with_options.side_effect = error
                client.verify_domain_owner_with_options.side_effect = error
                client.describe_domain_verify_data_with_options.side_effect = error
                self.assertEqual(reason, cdn.add_cdn('kb.brand.test', 'origin.test')['message'])
                self.assertEqual(reason, cdn.check_binding_target('kb.brand.test', 'origin.test', 'global', 1))
                for query in (cdn.verify_domain_owner, cdn.describe_domain_verify_data):
                    with self.assertRaises(exc):
                        query('kb.brand.test')
            self.assertIsNone(cdn.provider_notice(TeaException({'code': 'ServiceBusy', 'data': {'statusCode': 403}})))

    def test_provider_access_errors_are_distinct_from_transport_errors(self):
        import lanying_cdn as cdn
        from Tea.exceptions import TeaException
        with mock.patch.dict('os.environ', {'ALIBABA_CLOUD_CDN_ACCESS_KEY_ID': ''}):
            with self.assertRaises(PermissionError):
                cdn.describe_domain_verify_data('kb.brand.test')
        with mock.patch.object(cdn, 'create_client') as factory:
            client = factory.return_value
            for code in ['Forbidden.RAM', 'InvalidAccessKeyId.NotFound', 'SignatureDoesNotMatch']:
                error = TeaException({'code': code})
                client.verify_domain_owner_with_options.side_effect = error
                with self.assertRaises(PermissionError):
                    cdn.verify_domain_owner('kb.brand.test')
                client.add_cdn_domain_with_options.side_effect = error
                self.assertEqual('domain_provider_access_denied', cdn.add_cdn('kb.brand.test', 'origin.test')['message'])
            for error in (TimeoutError(), TeaException({'code': 'InternalError', 'data': {'statusCode': 503}})):
                client.add_cdn_domain_with_options.side_effect = error
                self.assertEqual('domain_binding_unconfirmed', cdn.add_cdn('kb.brand.test', 'origin.test')['message'])


if __name__ == '__main__': unittest.main()
