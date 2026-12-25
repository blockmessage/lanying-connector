import ast
import copy
import json
import sys
import time
import types
import unittest
from datetime import datetime
from pathlib import Path
from unittest import mock
from sqlalchemy import create_engine
import lanying_stripe_entitlements as stripe
import lanying_gift_quota as credits
from test_gift_quota import FakeRedis


class Cache(FakeRedis):
    def get(self, key):
        return self.values.get(key)
    def set(self, key, value, ex=None):
        if self.in_multi:
            self.commands.append(('set', (key, value, ex)))
        else:
            self.values[key] = value


def extract(name):
    tree = ast.parse(Path('services/openai_service.py').read_text())
    fn = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == name)
    scope = {'datetime': datetime}
    exec(compile(ast.Module(body=[fn], type_ignores=[]), 'openai_service.py', 'exec'), scope)
    return scope[name]


class StripeEntitlementTest(unittest.TestCase):
    def setUp(self):
        self.db = create_engine('sqlite://')
        stripe.metadata.create_all(self.db)
        self.redis = Cache()
        self.domain_sync = mock.Mock(return_value={'result': 'ok'})
        for patch in (mock.patch.dict(sys.modules, {'lanying_grow_ai': types.SimpleNamespace(sync_custom_domain_limit=self.domain_sync)}),
                      mock.patch.object(stripe.lanying_gift_quota, 'engine', return_value=self.db),
                      mock.patch.object(stripe.lanying_agent_tools_storage, 'is_enabled', return_value=True),
                      mock.patch.object(stripe.lanying_redis, 'get_redis_connection', return_value=self.redis)):
            patch.start(); self.addCleanup(patch.stop)
        self.addCleanup(self.db.dispose)
        self.value = dict(app_id='app', environment='test', revision=1, status='active', subscription_id='sub_test',
                          period_start=1793610000, period_end=1796202000, product_id=7003,
                          message_allowance=3000, storage_limit=10, hosting_product_id=9801,
                          website_storage_limit=100, website_traffic_limit=1, max_domain_num=1)

    def test_balance_uses_paid_period_and_replaces_allowance_once(self):
        doc = dict(self.value, environment='balance', subscription_id='sub_balance_app',
                   product_id=7052, hosting_product_id=9853, storage_limit=50, max_domain_num=3,
                   website_storage_limit=2000, website_traffic_limit=20,
                   base_points=800, pack_points=1000, message_allowance=1800)
        for _ in range(2):
            self.assertTrue(stripe.apply(doc)['applied'])
        config = stripe.overlay('app', {})
        self.assertEqual(1800, config['message_per_month'])
        self.assertEqual(3, config['stripe_billing']['max_domain_num'])
        with self.assertRaises(ValueError):
            stripe.apply(dict(doc, revision=2, pack_points=3000))
        self.assertEqual(1800, stripe.state('app')['message_allowance'])

    def balance_pack(self, points=1000):
        credits.metadata.create_all(self.db)
        doc = dict(self.value, environment='balance', subscription_id='sub_balance_app',
                   product_id=7052, base_points=800, pack_points=points, message_allowance=800+points)
        stripe.apply(doc)
        return dict(doc, revision=2, pack_points=3000, message_allowance=3800)

    def test_expired_pack_difference_is_permanent_and_retries_do_not_restore_spent_credits(self):
        change = self.balance_pack()
        end = change['period_end']
        self.domain_sync.side_effect = [RuntimeError('lost response'), {'result': 'ok'}]
        with mock.patch.object(stripe.time, 'time', return_value=end):
            with self.assertRaises(RuntimeError):
                stripe.apply(change)
            stripe.apply(change)
        self.domain_sync.side_effect = None
        self.assertTrue(stripe.paused(stripe.overlay('app', {}), now=end))
        self.assertEqual(2000, credits.status('app', purchased=True)['remaining'])
        self.assertEqual(0, credits.status('app')['remaining'])
        self.assertIsNone(credits.status('app', purchased=True)['expires_epoch'])
        renewal = dict(change, revision=3, period_start=end, period_end=end+2592000)
        stripe.apply(renewal)
        used = credits.settle(dict(usage_id='use', app_id='app', quota=3900, occurred_epoch=end+1,
                                   keys=['new-cycle'], package_allowance=3800), self.redis)
        self.assertEqual(100, used['purchase_used'])
        self.assertFalse(stripe.apply(change)['applied'])
        stripe.apply(renewal)
        self.assertEqual(1900, credits.status('app', now=end+400*86400, purchased=True)['remaining'])

    def test_pack_delivered_before_expiry_is_not_compensated_on_late_retry(self):
        change = self.balance_pack()
        keys = extract('get_message_statistic_keys')
        start_keys = keys(stripe.overlay('app', {}), 'app')
        self.redis.hset(start_keys[0], 'message_count_quota', 1700)
        with mock.patch.object(stripe.time, 'time', return_value=change['period_end']-1):
            stripe.apply(change)
        with mock.patch.object(stripe.time, 'time', return_value=change['period_end']+1):
            stripe.apply(change)
        current = stripe.overlay('app', {})
        self.assertEqual(start_keys, keys(current, 'app'))
        self.assertEqual(2100, current['message_per_month']-self.redis.hget(start_keys[0], 'message_count_quota'))
        self.assertEqual(0, credits.status('app', purchased=True)['remaining'])

    def test_late_first_pack_and_entitlement_roll_back_together(self):
        change = self.balance_pack(0)
        with mock.patch.object(stripe.time, 'time', return_value=change['period_end']+1):
            with mock.patch.object(stripe, 'update', side_effect=RuntimeError('write failed')):
                with self.assertRaises(RuntimeError):
                    stripe.apply(change)
            self.assertEqual(0, credits.status('app', purchased=True)['remaining'])
            stripe.apply(change)
            self.assertEqual(3000, credits.status('app', purchased=True)['remaining'])

    def test_expired_scheduled_pack_renewal_and_stripe_never_grant_purchased_credits(self):
        change = self.balance_pack()
        end = change['period_end']
        with mock.patch.object(stripe.time, 'time', return_value=end+3000000):
            stripe.apply(dict(change, period_start=end, period_end=end+2592000))
            card = dict(change, app_id='card', environment='live', subscription_id='sub_card')
            stripe.apply(card)
            stripe.apply(dict(card, revision=3, pack_points=10000, message_allowance=10800))
        for app_id in ('app', 'card'):
            self.assertEqual(0, credits.status(app_id, purchased=True)['remaining'])

    def test_repeat_and_old_projection_cannot_reset_entitlements(self):
        self.assertTrue(stripe.apply(self.value)['applied'])
        self.assertTrue(stripe.apply(self.value)['applied'])
        newer = dict(self.value, revision=2, message_allowance=4000)
        stripe.apply(newer)
        self.assertFalse(stripe.apply(self.value)['applied'])
        self.assertEqual(4000, stripe.state('app')['message_allowance'])
        self.assertEqual(4000, stripe._cache(self.redis, 'app', self.value)['message_allowance'])
        self.assertEqual(4000, stripe._cache(self.redis, 'app', None)['message_allowance'])

    def test_failed_domain_sync_is_retried_even_after_entitlement_committed(self):
        self.domain_sync.side_effect = [
            {'result': 'error', 'message': 'domain_operation_busy', 'retry': True},
            RuntimeError('CDN unavailable'), {'result': 'ok'}]
        for _ in range(2):
            with self.assertRaises(RuntimeError):
                stripe.apply(self.value)
            self.assertEqual(self.value, stripe.state('app'))
        self.assertTrue(stripe.apply(self.value)['applied'])
        self.assertEqual(3, self.domain_sync.call_count)

    def test_upgrade_restores_domains_after_downgrade_and_removal(self):
        from test_custom_domains import CustomDomainsTest
        domains = CustomDomainsTest()
        domains.setUp()
        try:
            with mock.patch.dict(sys.modules, {'lanying_stripe_entitlements': stripe, 'lanying_grow_ai': domains.g}):
                paid = dict(self.value, period_end=int(time.time()) + 86400, max_domain_num=3)
                stripe.apply(paid)
                ids = [domains.ready(domains.add(name)) for name in ('first.test', 'second.test', 'third.test')]
                lower = dict(paid, revision=2, max_domain_num=1)
                stripe.apply(lower)
                self.assertEqual('ok', domains.g.remove_custom_domain('app', 's1', ids[0])['result'])
                self.assertEqual('offline', domains.g.get_custom_domain_info('app', 's1', ids[2])['cdn_status'])
                stripe.apply(dict(paid, revision=3))
                self.assertEqual('online', domains.g.get_custom_domain_info('app', 's1', ids[2])['cdn_status'])
                self.assertEqual('ok', domains.g.set_primary_custom_domain('app', 's1', ids[2])['result'])
                domains.g.lanying_cdn.stop_cdn.reset_mock()
                self.assertFalse(stripe.apply(lower)['applied'])
                domains.g.lanying_cdn.stop_cdn.assert_not_called()
        finally:
            domains.doCleanups()

    def test_identity_and_revision_collision_are_rejected(self):
        stripe.apply(self.value)
        for change in ({'environment':'live','revision':2}, {'message_allowance':4000}):
            with self.assertRaises(ValueError): stripe.apply(dict(self.value, **change))
        self.assertEqual(self.value, stripe.state('app'))

    def test_invalid_amount_never_persists(self):
        for field, value in [('message_allowance', -1), ('website_traffic_limit', float('nan')), ('revision', True)]:
            with self.assertRaises(ValueError): stripe.apply(dict(self.value, **{field:value}))
        self.assertIsNone(stripe.state('app'))

    def test_other_apps_and_original_model_policy_are_preserved(self):
        original = {'model': 'unchanged', 'message_per_month':30, 'product_id':7001, 'enabled':True}
        stripe.apply(self.value)
        self.assertEqual(original, stripe.overlay('other', original))
        result = stripe.overlay('app', original)
        self.assertEqual('unchanged', result['model'])
        self.assertEqual(3000, result['message_per_month'])
        self.assertEqual(30, original['message_per_month'])
        self.assertEqual(0, stripe.config_limit('app','lanying_connector.storage_payg'))

    def test_subscription_period_and_keys_do_not_roll_at_calendar_month(self):
        config = {'stripe_billing':self.value}
        keys = extract('get_message_statistic_keys')(config, 'app')
        self.assertIn('sub_test', keys[0]); self.assertIn(str(self.value['period_start']), keys[0])
        period = extract('get_message_quota_period')(config)
        self.assertEqual(self.value['period_end'], period['expires_epoch'])
        other = copy.deepcopy(config); other['stripe_billing']['period_start'] += 1
        self.assertNotEqual(keys[0], extract('get_message_statistic_keys')(other, 'app')[0])

    def test_usage_returns_actual_prorated_allowance(self):
        import types
        fn=extract('get_message_limit_state')
        fn.__globals__.update(lanying_config=types.SimpleNamespace(get_lanying_connector=lambda app: {'stripe_billing':self.value,'message_per_month':6500.1234}),
            lanying_redis=types.SimpleNamespace(get_redis_connection=lambda: self.redis),
            get_message_statistic_keys=lambda *args:['usage'],get_message_quota_period=lambda config:{},
            lanying_gift_quota=types.SimpleNamespace(enabled=lambda:False))
        self.redis.hgetall=lambda key:{}
        self.assertEqual(6500.1234,fn('app')['message_count_allowance'])
        end = self.value['period_end']
        self.value['renewal_grace_until'] = end+7200
        self.redis.hgetall=lambda key:{b'message_count_quota': b'6500', b'message_count_quota_buy': b'1000'}
        with mock.patch.object(stripe.time, 'time', return_value=end+1):
            self.assertAlmostEqual(0.1234, fn('app')['message_count_available'])

    def test_suspension_hides_spendable_credits_without_losing_balances(self):
        fn = extract('get_message_limit_state')
        end = self.value['period_end']
        config = {'stripe_billing': dict(self.value), 'message_per_month': 1800}
        self.redis.hgetall = lambda key: {b'message_count_quota': b'300'}
        fn.__globals__.update(
            lanying_config=types.SimpleNamespace(get_lanying_connector=lambda app: config),
            lanying_redis=types.SimpleNamespace(get_redis_connection=lambda: self.redis),
            get_message_statistic_keys=lambda *args: ['usage'], get_message_quota_period=lambda config: {},
            _gross_quota=lambda *args: 300,
            lanying_gift_quota=types.SimpleNamespace(enabled=lambda: True, billable_used=lambda *args: 300,
                status=lambda app, purchased=False: {'remaining': 1000 if purchased else 50, 'expires_epoch': None}))
        with mock.patch.object(stripe.time, 'time', return_value=end+1):
            for environment, status in [('test', 'paused'), ('balance', 'active')]:
                config['stripe_billing'].update(environment=environment, status=status)
                usage = fn('app')
                self.assertEqual(0, usage.get('message_count_available'))
                self.assertEqual(1800, usage['message_count_allowance'])
                self.assertEqual(300, usage['message_count_quota'])
                self.assertEqual(1000, usage['purchased_credit_remaining'])
                self.assertEqual(50, usage['gift_quota_remaining'])
            config['stripe_billing'].update(period_start=end, period_end=end+2592000)
            self.assertNotIn('message_count_available', fn('app'))
            config['stripe_billing'].update(status='free', period_end=end, period_start=end-2592000)
            self.assertNotIn('message_count_available', fn('app'))

    def test_renewal_grace_preserves_usage_key_and_expires_exactly(self):
        end = self.value['period_end']
        active = dict(self.value, renewal_grace_until=end+7200)
        stripe.apply(active)
        config = stripe.overlay('app', {})
        for now, waiting, blocked in ((end-1, False, False), (end, True, False),
                                      (end+7199, True, False), (end+7200, True, True)):
            self.assertEqual(waiting, stripe.renewal_pending(config, now))
            self.assertEqual(blocked, stripe.paused(config, now))
        self.assertEqual(end, stripe.quota_period(active)['expires_epoch'])
        keys = extract('get_message_statistic_keys')
        self.assertEqual(keys(config, 'app')[0], keys({'stripe_billing': self.value}, 'app')[0])
        stripe.apply(dict(self.value, revision=2))
        self.assertTrue(stripe.paused(stripe.overlay('app', {}), end))
        self.assertFalse(stripe.apply(active)['applied'])
        for change in ({'status': 'paused'}, {'status': 'free'}, {'environment': 'balance'},
                       {'renewal_grace_until': end+7201}):
            with self.assertRaises(ValueError):
                stripe.validate(dict(active, **change))

    def test_pause_and_exact_expiry_block_ai_not_other_apps(self):
        config = {'stripe_billing':self.value}
        self.assertFalse(stripe.paused(config, self.value['period_end']-1))
        self.assertTrue(stripe.paused(config, self.value['period_end']))
        self.assertTrue(stripe.paused({'stripe_billing':dict(self.value,status='paused')},0))
        self.assertFalse(stripe.paused({}))

    def test_hosting_recovers_without_legacy_redis_and_uses_stripe_cycle(self):
        stripe.apply(self.value)
        status = stripe.hosting('app', None)
        self.assertEqual(datetime.utcfromtimestamp(self.value['period_start']).strftime('%Y-%m-%d'), status['pay_start_date'])
        tree = ast.parse(Path('lanying_grow_ai.py').read_text())
        fn = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == 'get_service_statistic_key_list')
        scope = {'datetime': datetime, 'get_service_status': lambda app: status}
        exec(compile(ast.Module(body=[fn], type_ignores=[]), 'lanying_grow_ai.py', 'exec'), scope)
        key = scope['get_service_statistic_key_list']('app','website_traffic')[0]
        self.assertIn('sub_test',key)
        self.assertTrue(key.endswith(str(self.value['period_start'])))
        self.assertEqual(4,len(scope['get_service_statistic_key_list']('app','article_count')))

    def test_site_access_stops_at_grace_deadline_even_without_another_callback(self):
        end = self.value['period_end']
        stripe.apply(dict(self.value, renewal_grace_until=end+7200))
        self.redis.hget = lambda key, site: 'app'
        grow = types.SimpleNamespace(get_site=lambda *args: {'site_id': 'site'},
            app_custom_domains=lambda app: [{'site_id': 'site', 'domain_name': 'brand.test'}])
        with mock.patch.dict(sys.modules, {'lanying_grow_ai': grow}):
            for now, allowed in ((end, True), (end+7199, True), (end+7200, False)):
                with mock.patch.object(stripe.time, 'time', return_value=now):
                    self.assertEqual(allowed, stripe.site_access('site', 'brand.test')['allowed'])
                    self.assertEqual('normal' if allowed else 'stopped', stripe.hosting('app', None)['status'])

    def test_balance_site_expiry_and_recovery_do_not_change_legacy_sites(self):
        end = self.value['period_end']
        plan = dict(self.value, environment='balance', subscription_id='sub_balance_app',
                    product_id=7052, hosting_product_id=9853, message_allowance=800)
        self.redis.hget = lambda key, site: 'legacy' if site == 'old' else 'app'
        grow = types.SimpleNamespace(get_site=lambda *args: {'site_id': 'site'},
            app_custom_domains=lambda app: [{'site_id': 'site', 'domain_name': 'brand.test'}],
            sync_custom_domain_limit=self.domain_sync)
        with mock.patch.dict(sys.modules, {'lanying_grow_ai': grow}), mock.patch.object(stripe.time, 'time') as now:
            now.return_value = end - 1
            stripe.apply(plan)
            hosts = ('example.site.chatai101.com', 'brand.test')
            for host in hosts:
                self.assertTrue(stripe.site_access('site', host)['allowed'])
            now.return_value = end
            for host in hosts:
                self.assertEqual('subscription_paused', stripe.site_access('site', host)['reason'])
                self.assertEqual('allowed', stripe.site_access('old', host)['reason'])
            stripe.apply(dict(plan, revision=2, period_start=end, period_end=end + 31 * 86400))
            for host in hosts:
                self.assertEqual('allowed', stripe.site_access('site', host)['reason'])

    def test_site_access_pause_and_infrastructure_failure_policy(self):
        stripe.apply(dict(self.value, status='paused'))
        self.redis.hget = lambda key, site: 'app'
        self.assertFalse(stripe.site_access('site', 'example.site.chatai101.com')['allowed'])
        with mock.patch.object(stripe, 'state', side_effect=RuntimeError('offline')):
            self.assertEqual('check_unavailable', stripe.site_access('site', 'example.site.chatai101.com')['reason'])
        self.redis.hget = lambda key, site: None
        self.assertFalse(stripe.site_access('missing', 'example.test')['allowed'])
        with self.assertRaises(ValueError): stripe.site_access('site', 'invalid/path')

    def test_downgrade_limits_custom_domains_without_deleting_sites(self):
        import types
        stripe.apply(self.value)
        self.redis.hget = lambda key, site: 'app'
        sites=[{'site_id':'first','domain_id':'domain1'},{'site_id':'second','domain_id':'domain2'}]
        grow=types.SimpleNamespace(get_site=lambda app, site: sites[0] if site=='first' else sites[1],
            app_custom_domains=lambda app: [{'site_id':s['site_id'], 'domain_id':s['domain_id'], 'domain_name':'custom.test'} for s in sites])
        with mock.patch.dict('sys.modules', {'lanying_grow_ai':grow}), mock.patch.object(stripe,'paused',return_value=False):
            self.assertTrue(stripe.site_access('first','custom.test')['allowed'])
            self.assertFalse(stripe.site_access('second','custom.test')['allowed'])
            self.assertTrue(stripe.site_access('second','second.site.chatai101.com')['allowed'])
        self.assertEqual(2,len(sites))

    def test_cached_failure_recovers_from_mysql_without_regrant(self):
        with mock.patch.object(stripe, '_cache', side_effect=RuntimeError('redis offline')):
            with self.assertRaises(RuntimeError): stripe.apply(self.value)
        self.assertTrue(stripe.apply(self.value)['applied'])
        self.assertEqual(self.value, stripe.state('app'))

    def test_canceled_hosting_uses_free_monthly_keys_and_preserves_storage_totals(self):
        from dateutil.relativedelta import relativedelta
        class Clock(datetime):
            instant = datetime(2026, 11, 15)
            @classmethod
            def now(cls): return cls.instant
        free = dict(self.value, status='free', hosting_product_id=9851)
        stripe.apply(free)
        status = stripe.hosting('app', None)
        tree = ast.parse(Path('lanying_grow_ai.py').read_text())
        fn = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == 'get_service_statistic_key_list')
        scope = {'datetime': Clock, 'relativedelta': relativedelta, 'get_service_status': lambda app: status}
        exec(compile(ast.Module(body=[fn], type_ignores=[]), 'lanying_grow_ai.py', 'exec'), scope)
        keys = scope['get_service_statistic_key_list']
        november = keys('app', 'website_traffic')
        stored = {field: keys('app', field)[0] for field in ('storage_size', 'website_storage')}
        # Free projection must select exactly the existing free-service statistic scheme.
        del status['stripe_billing']
        self.assertEqual(november, keys('app', 'website_traffic'))
        status['stripe_billing'] = free
        Clock.instant = datetime(2026, 12, 15)
        december = keys('app', 'website_traffic')
        self.assertNotEqual(november[0], december[0])
        self.assertEqual(november[-1], december[-1])  # Lifetime total is intentionally retained.
        for field, value in stored.items(): self.assertEqual(value, keys('app', field)[0])
        # Paid subscriptions, including paused ones, continue using the fixed subscription cycle.
        for state in ('active', 'paused'):
            status['stripe_billing'] = dict(self.value, status=state)
            Clock.instant = datetime(2026, 11, 15)
            paid = keys('app', 'website_traffic')[0]
            Clock.instant = datetime(2026, 12, 15)
            self.assertEqual(paid, keys('app', 'website_traffic')[0])
            self.assertIn(':stripe:app:sub_test:', paid)
