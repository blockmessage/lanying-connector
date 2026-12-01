import copy
import json
import sys
import types
import unittest
from contextlib import nullcontext
from unittest import mock
from test_grow_ai_patch import load_grow_ai


class Redis:
    def __init__(self):
        self.hashes = {}
        self.values = {}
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
    def hdel(self, key, field):
        self.hashes.get(key, {}).pop(field, None)
    def delete(self, key):
        self.hashes.pop(key, None)
        self.values.pop(key, None)
    def set(self, key, value, nx=False):
        if nx and key in self.values:
            return False
        self.values[key] = value
        return True
    def get(self, key):
        return self.values.get(key)
    def incrby(self, key, amount):
        self.values[key] = self.values.get(key, 0) + amount
        return self.values[key]


class CustomDomainsTest(unittest.TestCase):
    def setUp(self):
        self.g = load_grow_ai()
        self.r = Redis()
        self.billing = types.SimpleNamespace(state=lambda app: None, paused=lambda value: False)
        self.patch(mock.patch.dict(sys.modules, {'lanying_stripe_entitlements': self.billing}))
        self.g.lanying_redis.get_redis_connection = lambda: self.r
        self.g.lanying_redis.redis_hgetall = lambda redis, key: dict(redis.hashes.get(key, {}))
        self.g.get_site = lambda app, site: dict(self.r.hashes.get(self.g.get_site_key(app, site), {})) or None
        self.g.get_site_list = lambda app: {'data': {'list': [self.g.get_site(app, site) for site in ['s1', 's2'] if self.g.get_site(app, site)]}}
        self.g.lanying_cdn = types.SimpleNamespace(add_cdn=mock.Mock(return_value={'result':'ok'}), delete_cdn=mock.Mock(), update_cdn_scope=mock.Mock(return_value={'result':'ok'}), stop_cdn=mock.Mock(), start_cdn=mock.Mock())
        self.g.check_domain_owner = mock.Mock(return_value={'result':'ok', 'data':{'success':True}})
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
        self.g.maybe_init_analytics=mock.Mock();self.g.maybe_sync_to_github=mock.Mock()
        self.g.lanying_slack=types.SimpleNamespace(async_send_message=mock.Mock())
        for domain_id in [second,first]:
            self.r.hset(self.g.get_custom_domain_info_key('app','s1',domain_id), mapping={
                'cdn_ready':'ready','cdn_config_ready':'ready','http_ready':'ready',
                'cert_ready':'ready','cert_pem':'test-cert','cert_key':'test-key','state':'wait_cdn_config'})
            result=self.g.do_cdn_config_task_run('app','s1',domain_id,'tenant',False,0,1)
            self.assertEqual('ok',result['result'])
            self.assertEqual(second,self.g.get_site('app','s1')['domain_id'])
        self.assertEqual('https://seo.test/',self.g.get_site('app','s1')['canonical_link'])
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

if __name__ == '__main__': unittest.main()
