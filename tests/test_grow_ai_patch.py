import base64
import importlib.util
import json
import pathlib
import sys
import tempfile
import types
import unittest
import zipfile
from contextlib import nullcontext
from unittest import mock


class FakePipeline:
    def __init__(self, revision):
        self.revision = revision
        self.hmset_calls = []

    def watch(self, key):
        return None

    def hget(self, key, field):
        return str(self.revision).encode()

    def unwatch(self):
        return None

    def multi(self):
        return None

    def setnx(self, key, value):
        return None

    def rpush(self, key, value):
        return None

    def hmset(self, key, values):
        self.hmset_calls.append((key, dict(values)))

    def hincrby(self, key, field, amount):
        assert key == self.hmset_calls[-1][0] and field == 'revision' and amount == 1
        self.revision += amount

    def execute(self):
        return [True, self.revision]


class FakeRedis:
    def __init__(self, revision):
        self.pipeline_value = FakePipeline(revision)
        self.hmset_calls = self.pipeline_value.hmset_calls

    def pipeline(self, transaction=True):
        assert transaction
        return nullcontext(self.pipeline_value)


def load_grow_ai():
    module_name = "lanying_grow_ai_patch_test"
    sys.modules.pop(module_name, None)
    empty = types.SimpleNamespace()
    stubs = {
        # These tests isolate patching/material logic; deletion lifecycle has its own suite.
        "lanying_seenical_deletion": types.SimpleNamespace(
            operation_lock=lambda *args: nullcontext(True),
            guarded=lambda kind, **kwargs: lambda fn: fn, Cancelled=type('Cancelled', (Exception,), {}),
            check_run=lambda *args: None, deleting_task_ids=lambda app: set()),
        "lanying_redis": types.SimpleNamespace(get_redis_connection=lambda: None),
        "lanying_chatbot": empty,
        "lanying_config": empty,
        "requests": empty,
        "lanying_utils": empty,
        "lanying_file_storage": empty,
        "lanying_im_api": empty,
        "lanying_image": empty,
        "lanying_async": types.SimpleNamespace(executor=types.SimpleNamespace(submit=lambda *args, **kwargs: None)),
        "lanying_schedule": empty,
        "yaml": empty,
        "lanying_cdn": empty,
        "lanying_cert": empty,
        "lanying_slack": empty,
        "lanying_google_analytics": empty,
        "lanying_baidu": empty,
        "lanying_google": empty,
        "lanying_oss": empty,
        "lanying_agent_tools_storage": types.SimpleNamespace(
            is_enabled=lambda: True,
            get_seenical_loop_conversation_binding=lambda app, task_id: None,
            should_save_config_revision=lambda app_id, chatbot_id="": True,
            save_seenical_config_revision=lambda *args, **kwargs: {"result": "ok"},
            get_seenical_config_revision=lambda *args, **kwargs: None,
            list_seenical_config_revisions=lambda *args, **kwargs: []),
        "github": types.SimpleNamespace(Github=object),
        "dateutil": types.SimpleNamespace(),
        "dateutil.relativedelta": types.SimpleNamespace(relativedelta=object),
    }
    old_modules = {name: sys.modules.get(name) for name in stubs}
    sys.modules.update(stubs)
    try:
        path = pathlib.Path(__file__).resolve().parents[1] / "lanying_grow_ai.py"
        spec = importlib.util.spec_from_file_location(module_name, path)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        module.get_service_status = lambda app_id: None
        return module
    finally:
        for name, old_module in old_modules.items():
            if old_module is None:
                sys.modules.pop(name, None)
            else:
                sys.modules[name] = old_module


def task(revision=4, schedule="off"):
    return {
        "app_id": "app", "task_id": "task", "name": "Plan", "note": "Topic",
        "chatbot_id": "bot", "prompt": "Original", "article_prompt": "Old article prompt",
        "article_language": "zh-hans", "article_language_scoped": "on", "keywords": "docs",
        "word_count_min": 800, "word_count_max": 1200, "image_count": 0,
        "article_count": 2, "cycle_type": "cycle", "cycle_interval": 86400,
        "file_list": [], "deploy": {"type": "none"}, "title_reuse": "on",
        "site_id_list": [], "target_dir": "/articles", "commit_type": "branch",
        "target_summary_dir": "", "embedding_condition": {}, "auto_deploy": "off",
        "schedule": schedule, "status": "normal", "revision": revision,
    }


def flat_site_request(method, path, **kwargs):
    if method == 'GET' and path == 'pulls':
        return []
    if method == 'GET' and path.startswith('git/ref/heads/'):
        return {'object': {'sha': 'base'}}
    raise AssertionError(path)


def book_sync_redis(stored):
    redis = mock.MagicMock()
    redis.transaction.side_effect = lambda fn, *_a, **_kw: fn(redis)
    redis.hmget.side_effect = lambda key, *fields: [stored[f].encode() if f in stored else None for f in fields]
    return redis


class GrowAIPatchTest(unittest.TestCase):
    def test_paid_limits_and_schedules_after_downgrade(self):
        grow = load_grow_ai()
        for product, sites, loops, interval in [(9853,1,5,86400),(9854,3,20,3600),(9855,10,50,0)]:
            with mock.patch.object(grow, 'get_service_status', return_value={'product_id':product, 'status':'normal'}), \
                    mock.patch.object(grow, 'get_site_count', return_value=sites) as count, \
                    mock.patch.object(grow, 'get_task_id_list', return_value=list(range(loops+1))):
                self.assertEqual('error', grow.check_site_num_limit('app')['result'])
                count.return_value = sites-1
                self.assertEqual('ok', grow.check_site_num_limit('app')['result'])
                task = {'cycle_type':'cycle', 'cycle_interval':max(interval,60)}
                self.assertIsNone(grow.loop_violation('app',task,loops-1))
                self.assertTrue(grow.loop_violation('app',task,loops))
                if interval:
                    task['cycle_interval'] -= 1
                    self.assertTrue(grow.loop_violation('app',task,0))

    def test_new_free_plan_caps_site_and_loop_creation(self):
        grow = load_grow_ai()
        setting = types.SimpleNamespace(app_id='app', cycle_type='cycle', cycle_interval=86400)
        with mock.patch.object(grow, 'get_service_status', return_value={'product_id': 9852, 'status': 'normal'}),                 mock.patch.object(grow, 'get_site_count', return_value=1),                 mock.patch.object(grow, 'get_task_id_list', return_value=['loop']):
            self.assertEqual('error', grow.check_site_num_limit('app')['result'])
            self.assertEqual(grow.FREE_LOOP_INTERVAL, grow.create_task(setting)['message'])
            setting.cycle_interval = 7 * 86400
            self.assertEqual(grow.FREE_LOOP_LIMIT, grow.create_task(setting)['message'])
        with mock.patch.object(grow, 'get_service_status', return_value={'product_id': 9851, 'status': 'normal'}),                 mock.patch.object(grow, 'get_site_count', return_value=1):
            self.assertEqual('ok', grow.check_site_num_limit('app')['result'])

    def setUp(self):
        self.module = load_grow_ai()
        env = mock.patch.dict('os.environ', GITHUB_HOSTING_ORG='org', GITHUB_HOSTING_TOKEN='token',
                              SEENICAL_GITHUB_HOSTING_ORG='', SEENICAL_GITHUB_HOSTING_TOKEN='')
        env.start()
        self.addCleanup(env.stop)

    def test_v4_frequency_limits_keep_model_and_bound_agent_checks(self):
        grow = self.module
        current = dict(task(), schedule_template='seenical')
        with mock.patch.object(grow, 'get_task', return_value=current), mock.patch.object(grow, 'set_admin_token'), \
                mock.patch.object(grow, 'get_task_id_list', return_value=[]), \
                mock.patch.object(grow, 'valid_loop_model', return_value=False), \
                mock.patch.object(grow.lanying_agent_tools_storage, 'get_seenical_loop_conversation_binding',
                                  return_value={'chatbot_id': 'bot', 'seenical_session_id': 'session'}), \
                mock.patch.object(grow, 'get_service_status') as status:
            for product, interval, message in [(9852, 604800, grow.FREE_LOOP_INTERVAL),
                                                (9853, 86400, 'Loop frequency exceeds your plan.')]:
                status.return_value = {'product_id': product, 'status': 'normal'}
                setting = grow._task_setting_from_info('app', dict(current, chatbot_id='other',
                    cycle_type='cycle', cycle_interval=interval - 1, loop_model={'vendor': 'v', 'model': 'bad'}))
                self.assertEqual(message, grow.create_task(setting, False, adopt_seenical=True)['message'])
                self.assertEqual(message, grow.configure_task('task', setting)['message'])
                setting.cycle_interval = interval
                self.assertEqual('Invalid LOOP model', grow.create_task(setting, False, adopt_seenical=True)['message'])
                self.assertIn('linked to a conversation', grow.configure_task('task', setting)['message'])

    def test_seenical_creation_pins_the_agent_only_when_no_model_is_selected(self):
        grow = self.module
        default = dict(vendor='v', model='default')
        selected = dict(vendor='v', model='selected')
        bot = {'preset': dict(default, messages=['private'])}
        vendor = types.SimpleNamespace(list_models=lambda app: [dict(m, type='chat') for m in (default, selected)])
        current = dict(task(), cycle_type='none')
        redis = mock.Mock()
        with mock.patch.dict(sys.modules, {'lanying_vendor': vendor}), \
                mock.patch.object(grow.lanying_chatbot, 'get_chatbot', create=True, return_value=bot), \
                mock.patch.object(grow, 'set_admin_token'), mock.patch.object(grow, 'generate_task_id', return_value='t'), \
                mock.patch.object(grow, 'get_task', return_value=current), \
                mock.patch.object(grow.lanying_redis, 'get_redis_connection', return_value=redis):
            for seenical, choice, expected in [(True, None, default), (True, {}, default),
                                               (True, selected, selected), (False, None, None)]:
                setting = grow._task_setting_from_info('app', dict(current, loop_model=choice))
                result = grow.create_task(setting, run_immediately=False, adopt_seenical=seenical)
                self.assertEqual('ok', result['result'])
                fields = redis.hmset.call_args.args[1]
                self.assertEqual(expected, json.loads(fields.get('loop_model', 'null')))
            bot['preset'] = {}
            setting = grow._task_setting_from_info('app', current)
            self.assertEqual('Invalid LOOP model', grow.create_task(setting, False, adopt_seenical=True)['message'])
            self.assertEqual(4, redis.hmset.call_count)
            bot['openclaw_id'] = 'node'
            self.assertEqual('ok', grow.create_task(setting, False, adopt_seenical=True)['result'])
            self.assertNotIn('loop_model', redis.hmset.call_args.args[1])

    def test_seenical_empty_selection_pins_current_model_but_unrelated_edits_do_not(self):
        grow = self.module
        choice = dict(vendor='v', model='new')
        current = dict(task(), schedule_template='seenical', loop_model=dict(choice, model='original'))
        redis = FakeRedis(4)
        with mock.patch.object(grow.lanying_chatbot, 'get_chatbot', create=True, return_value={'preset': choice}), \
                mock.patch.object(grow, 'get_task', return_value=current), \
                mock.patch.object(grow, 'valid_loop_model', return_value=True), \
                mock.patch.object(grow.lanying_redis, 'get_redis_connection', return_value=redis):
            self.assertEqual('ok', grow.patch_task('app', 'task', {'keywords': 'Title'}, adopt_seenical=True)['result'])
            self.assertNotIn('loop_model', redis.hmset_calls[-1][1])
            self.assertEqual('ok', grow.patch_task('app', 'task', {'loop_model': {}})['result'])
            self.assertEqual(choice, json.loads(redis.hmset_calls[-1][1]['loop_model']))
            self.assertNotIn('schedule', redis.hmset_calls[-1][1])

    def test_bound_loop_rejects_agent_changes_before_partial_or_full_write(self):
        grow = self.module
        current = dict(task(), schedule_template='seenical')
        redis = FakeRedis(4)
        with mock.patch.object(grow, 'get_task', return_value=current), mock.patch.object(grow, 'set_admin_token'), \
                mock.patch.object(grow.lanying_agent_tools_storage, 'get_seenical_loop_conversation_binding',
                                  return_value={'chatbot_id': 'bot', 'seenical_session_id': 'session'}) as binding, \
                mock.patch.object(grow.lanying_chatbot, 'get_chatbot', create=True, return_value={}), \
                mock.patch.object(grow.lanying_redis, 'get_redis_connection', return_value=redis), \
                mock.patch.object(grow, 'handle_task_file_list') as files:
            for model in ({}, {'vendor': 'v', 'model': 'writer'}):
                current['loop_model'] = model
                setting = grow._task_setting_from_info('app', dict(task(), chatbot_id='other'))
                for result in (grow.patch_task('app', 'task', {'chatbot_id': 'other'}, adopt_seenical=True),
                               grow.configure_task('task', setting)):
                    self.assertEqual('error', result['result'])
                    self.assertIn('linked to a conversation', result['message'])
            self.assertEqual([mock.call('app', 'task')] * 4, binding.call_args_list)
            files.assert_not_called()
            self.assertFalse(redis.hmset_calls)
            binding.reset_mock()
            result = grow.patch_task('app', 'task', {'chatbot_id': 'bot', 'keywords': 'New title'})
            self.assertEqual('ok', result['result'])
            binding.assert_not_called()
            self.assertNotIn('loop_model', redis.hmset_calls[0][1])
            self.assertNotIn('schedule', redis.hmset_calls[0][1])

    def test_rebinding_unpinned_seenical_loop_pins_only_for_normal_agent(self):
        grow = self.module
        choice = dict(vendor='v', model='writer')
        agent = {'preset': choice}
        current = dict(task(), schedule_template='seenical')
        with mock.patch.object(grow.lanying_chatbot, 'get_chatbot', create=True, return_value=agent), \
                mock.patch.object(grow, 'get_task', return_value=current), \
                mock.patch.object(grow, 'valid_loop_model', return_value=True), \
                mock.patch.object(grow.lanying_redis, 'get_redis_connection') as connection:
            def rebind(revision=4):
                connection.return_value = FakeRedis(revision)
                return grow.patch_task('app', 'task', {'chatbot_id': 'next'})

            for saved in (None, {}, dict(choice, model='fixed')):
                if saved is not None:
                    current['loop_model'] = saved
                self.assertEqual('ok', rebind()['result'])
                fields = connection.return_value.hmset_calls[0][1]
                self.assertEqual('next', fields['chatbot_id'])
                self.assertNotIn('schedule', fields)
                if saved:
                    self.assertNotIn('loop_model', fields)
                else:
                    self.assertEqual(choice, json.loads(fields['loop_model']))
            current['loop_model'] = {}
            self.assertEqual(grow.PUBLICATION_CONFLICT, rebind(5)['message'])
            self.assertFalse(connection.return_value.hmset_calls)
            agent['openclaw_id'] = 'node'
            self.assertEqual('ok', rebind()['result'])
            self.assertNotIn('loop_model', connection.return_value.hmset_calls[0][1])
            agent.clear()
            current['schedule_template'] = 'growai'
            self.assertEqual('ok', rebind()['result'])
            self.assertNotIn('loop_model', connection.return_value.hmset_calls[0][1])

    def test_legacy_full_save_pins_only_when_changing_unpinned_loop_agent(self):
        grow = self.module
        choice = dict(vendor='v', model='writer')
        current = dict(task(), schedule_template='seenical', loop_model={})
        redis = mock.MagicMock()
        pipe = redis.pipeline.return_value
        pipe.hget.return_value = b'4'
        with mock.patch.object(grow.lanying_chatbot, 'get_chatbot', create=True, return_value={'preset': choice}), \
                mock.patch.object(grow, 'get_task', return_value=current), mock.patch.object(grow, 'set_admin_token'), \
                mock.patch.object(grow, 'valid_loop_model', return_value=True), \
                mock.patch.object(grow.lanying_redis, 'get_redis_connection', return_value=redis):
            for chatbot_id in ('bot', 'next'):
                setting = grow._task_setting_from_info('app', dict(task(), chatbot_id=chatbot_id))
                self.assertEqual('ok', grow.configure_task('task', setting)['result'])
                fields = pipe.hmset.call_args.args[1]
                self.assertEqual(choice if chatbot_id == 'next' else None, json.loads(fields.get('loop_model', 'null')))

    def test_retired_loop_choice_can_only_be_preserved_and_new_inheritance_uses_target(self):
        grow = self.module
        old = dict(vendor='openai', model='gpt-5-nano')
        target = dict(old, model='gpt-6-luna')
        catalog = [dict(old, type='chat', hidden=True, replacement_model=target['model']), dict(target, type='chat')]
        vendor = types.SimpleNamespace(list_models=mock.Mock(return_value=catalog))
        with mock.patch.dict(sys.modules, {'lanying_vendor': vendor}):
            self.assertFalse(grow.valid_loop_model('app', old))
            self.assertTrue(grow.valid_loop_model('app', old, saved=old))
            self.assertTrue(grow.valid_loop_model('app', target))
            self.assertEqual(target, grow.inherited_loop_model(old))
            custom = dict(old, vendor='custom')
            self.assertEqual(custom, grow.inherited_loop_model(custom))
            catalog[0]['disabled'] = True
            self.assertFalse(grow.valid_loop_model('app', old, saved=old))

    def test_loop_model_is_optional_and_saved_as_an_app_scoped_pair(self):
        grow = self.module
        choice = {'vendor': 'custom', 'model': 'writer'}
        catalog = [dict(choice, type='chat')]
        vendor = types.SimpleNamespace(list_models=mock.Mock(return_value=catalog))
        current = task()
        self.assertNotIn('loop_model', grow._task_setting_from_info('app', current).to_hmset_fields())
        redis = FakeRedis(4)
        with mock.patch.dict(sys.modules, {'lanying_vendor': vendor}), \
                mock.patch.object(grow, 'get_task', return_value=current), \
                mock.patch.object(grow, 'validate_task_chatbot', return_value={'result': 'ok'}), \
                mock.patch.object(grow.lanying_redis, 'get_redis_connection', return_value=redis):
            result = grow.patch_task('app', 'task', {'loop_model': choice}, expected_plan_revision=4)
            self.assertEqual('ok', result['result'])
            vendor.list_models.assert_called_once_with('app')
            self.assertEqual(choice, json.loads(redis.hmset_calls[0][1]['loop_model']))
            current.update(loop_model=choice, revision=5)
            self.assertEqual(grow.PUBLICATION_CONFLICT, grow.patch_task(
                'app', 'task', {'loop_model': {}}, expected_plan_revision=4)['message'])
            self.assertEqual('ok', grow.patch_task('app', 'task', {'loop_model': {}}, expected_plan_revision=5)['result'])
            self.assertEqual({}, json.loads(redis.hmset_calls[1][1]['loop_model']))
            self.assertNotIn('schedule', redis.hmset_calls[1][1])
            for bad in [dict(choice, api_key='unexpected'), dict(choice, vendor='other'), {'model': 'writer'}]:
                self.assertEqual('error', grow.patch_task('app', 'task', {'loop_model': bad})['result'])
            for item in [dict(choice, type='image'), dict(choice, type='chat', hidden=True)]:
                catalog[:] = [item]
                self.assertFalse(grow.valid_loop_model('app', choice))
            self.assertEqual(2, len(redis.hmset_calls))

    def test_conversation_language_is_optional_and_independent_of_batch_language(self):
        grow = self.module
        settings = task()
        self.assertNotIn('conversation_language', grow._task_setting_from_info('app', settings).to_hmset_fields())
        settings.update(conversation_language='ja', article_language='en')
        stored = grow._task_setting_from_info('app', settings).to_hmset_fields()
        self.assertEqual('ja', stored['conversation_language'])
        self.assertEqual('en', grow.resolve_article_language(settings, []))
        self.assertEqual('en', grow.resolve_article_language(dict(settings, article_language='auto'), [{'language': 'en'}]))
        self.assertEqual('error', grow._normalize_task_patch({'conversation_language': ''})['result'])

    def test_seenical_loop_language_freezes_only_on_creation_and_allows_drafts(self):
        grow = self.module
        site = {'language': 'zh-hans', 'site_languages_enabled': 'on',
                'site_languages': {'default_language': 'en', 'overrides': {'ja': {}, 'en': {}}}}
        ready = grow.ready_site_languages(site, {'zh-hans': {}, 'en': {}})
        self.assertEqual(['zh-hans', 'en'], ready)
        self.assertEqual(['zh-hans'], grow.ready_site_languages(dict(site, site_languages_enabled='off'), None))
        self.assertEqual([], grow.ready_site_languages(dict(site, template_initialization='pending'), None))
        site['site_ready_languages'] = ready
        setting = grow._task_setting_from_info('app', dict(task(), site_id_list=['1'], article_language='auto'))
        with mock.patch.object(grow, 'get_site', return_value=site) as read_site:
            self.assertIsNone(grow.prepare_seenical_loop_language(setting))
            self.assertEqual('en', setting.article_language)
            setting.article_language = 'auto'
            setting.conversation_language = 'ja'
            self.assertIsNone(grow.prepare_seenical_loop_language(setting))
            self.assertEqual('ja', setting.article_language)
            setting.auto_deploy = None
            self.assertIsNone(grow.prepare_seenical_loop_language(setting))
            self.assertEqual('off', setting.to_hmset_fields()['auto_deploy'])
            setting.auto_deploy = 'on'
            self.assertEqual('error', grow.prepare_seenical_loop_language(setting)['result'])
            setting.article_language = 'en'
            setting.auto_deploy = None
            self.assertIsNone(grow.prepare_seenical_loop_language(setting))
            self.assertEqual('on', setting.to_hmset_fields()['auto_deploy'])
            setting.article_language = 'auto'
            read_site.reset_mock()
            for previous in ({}, {'article_language': 'auto'}):
                self.assertIsNone(grow.prepare_seenical_loop_language(setting, dict(previous, auto_deploy='on', site_id_list=['1'])))
                self.assertEqual('auto', setting.article_language)
            read_site.assert_not_called()

    def test_publication_language_is_independent_of_generation_and_controls_readiness(self):
        grow = self.module
        setting = grow._task_setting_from_info('app', dict(task(), site_id_list=['1'], auto_deploy='on',
                                                           article_language='zh-hans', publish_language='ja'))
        stored = setting.to_hmset_fields()
        self.assertEqual('zh-hans', grow.resolve_article_language(stored, []))
        self.assertEqual('ja', stored['publish_language'])
        with mock.patch.object(grow, 'get_site', return_value={'language': 'en', 'site_ready_languages': ['ja']}):
            self.assertIsNone(grow.prepare_seenical_loop_language(setting))
        with mock.patch.object(grow, 'get_site', return_value={'language': 'zh-hans', 'site_ready_languages': ['zh-hans']}):
            self.assertEqual('error', grow.prepare_seenical_loop_language(setting)['result'])
        self.assertEqual('error', grow._normalize_task_patch({'publish_language': 'bad'})['result'])

    def test_self_managed_loop_auto_publish_uses_configured_site_languages(self):
        grow = self.module
        site = {'create_time': '1', 'type': 'gitbook', 'github_url': 'https://github.com/owner/docs',
                'language': 'en', 'site_languages': json.dumps({'overrides': {'zh-hant': {}}})}
        with mock.patch.object(grow.lanying_redis, 'redis_hgetall', create=True, side_effect=lambda *_: dict(site)), \
                mock.patch.object(grow, 'maybe_add_site_url'):
            for language, expected in [('en', 'on'), ('zh-hant', 'on'), ('ja', 'off')]:
                with self.subTest(language=language):
                    setting = grow._task_setting_from_info('app', dict(task(), site_id_list=['1'], article_language=language))
                    setting.auto_deploy = None
                    self.assertIsNone(grow.prepare_seenical_loop_language(setting))
                    self.assertEqual(expected, setting.auto_deploy)
            setting.auto_deploy = 'on'
            self.assertEqual('error', grow.prepare_seenical_loop_language(setting)['result'])
            setting.auto_deploy = 'off'
            self.assertIsNone(grow.prepare_seenical_loop_language(setting))

    def test_manual_publication_remains_pending_until_worker_starts(self):
        grow = self.module
        run = {'status': 'success', 'deploy_status': 'wait', 'zip_file': 'zip', 'task_id': 'loop',
               'auto_publish_site_ids': []}
        queue = mock.Mock()
        def enqueue(**kwargs):
            self.assertEqual('pending', run['deploy_status'])
        queue.apply_async.side_effect = enqueue
        with mock.patch.dict(sys.modules, lanying_tasks=types.SimpleNamespace(grow_ai_deply_task_run=queue)), \
                mock.patch.object(grow, 'get_task_run', return_value=run), \
                mock.patch.object(grow, 'get_task', return_value={'task_id': 'loop'}), \
                mock.patch.object(grow, 'get_task_site_list', return_value=[{'site_id': 'site'}]), \
                mock.patch.object(grow, 'get_site', return_value={}), \
                mock.patch.object(grow.lanying_redis, 'get_redis_connection', return_value=mock.MagicMock()), \
                mock.patch.object(grow, 'update_task_run_field', side_effect=lambda app, batch, key, value: run.update({key: value})):
            for _ in range(2):
                self.assertEqual('ok', grow.deploy_task_run('app', 'batch')['result'])
            queue.apply_async.assert_called_once_with(args=['app', 'batch'])
            self.assertEqual('pending', run['deploy_status'])
            run['deploy_status'] = 'error'
            queue.apply_async.side_effect = RuntimeError('queue unavailable')
            with self.assertRaises(RuntimeError):
                grow.deploy_task_run('app', 'batch')
            self.assertEqual('error', run['deploy_status'])
            queue.apply_async.side_effect = enqueue
            self.assertEqual('ok', grow.deploy_task_run('app', 'batch')['result'])
            self.assertEqual('pending', run['deploy_status'])

    def test_pr_owner_uses_saved_site_or_unique_historical_repository(self):
        grow = self.module
        sites = [{'site_id': 'A', 'github_url': 'git@github.com:Org/Docs.git'},
                 {'site_id': 'B', 'github_url': 'https://github.com/org/blog'}]
        url = 'https://github.com/org/docs/pull/7'
        redis = mock.Mock()
        redis.set.return_value = False
        with mock.patch.object(grow.lanying_redis, 'redis_get', create=True, return_value='open'):
            self.assertEqual(('open', 'A'), grow.publication_pr_state(redis, 'app', url, sites, None))
            sites.append({**sites[0], 'site_id': 'C'})
            self.assertEqual(('unknown', None), grow.publication_pr_state(redis, 'app', url, sites, None))
            self.assertEqual(('open', 'A'), grow.publication_pr_state(redis, 'app', url, sites, 'A'))

    def test_periodic_check_tracks_an_ordinary_pr_without_a_console_reader(self):
        grow = self.module
        redis = mock.MagicMock()
        records = {}
        url = 'https://github.com/owner/docs/pull/8'
        member = json.dumps(['app', 'site', url]).encode()
        redis.sscan_iter.return_value = [member]
        redis.get.side_effect = records.get
        redis.set.side_effect = lambda k, v, **opts: records.update({k: v}) or True
        redis.setex.side_effect = lambda k, ttl, v: records.update({k: v})
        response = mock.Mock()
        site = dict(site_id='site', github_url='https://github.com/owner/docs')
        with mock.patch.object(grow.lanying_redis, 'get_redis_connection', return_value=redis), \
                mock.patch.object(grow.lanying_redis, 'redis_get', side_effect=lambda client, k: records.get(k), create=True), \
                mock.patch.object(grow, 'get_site', return_value=site), \
                mock.patch.object(grow.requests, 'get', create=True, return_value=response), \
                mock.patch.object(grow.requests, 'RequestException', OSError, create=True), \
                mock.patch.object(grow, 'track_site_build', return_value='receipt') as track:
            response.json.return_value = {'state': 'open'}
            grow.reconcile_publication_pull_requests()
            track.assert_not_called()
            response.raise_for_status.side_effect = TimeoutError()
            grow.reconcile_publication_pull_requests()
            redis.srem.assert_not_called()
            response.raise_for_status.side_effect = None
            response.json.return_value = {'merged': True, 'merge_commit_sha': 'a' * 40}
            grow.reconcile_publication_pull_requests()
            track.assert_called_once_with('app', site, 'owner/docs', 'a' * 40)
            self.assertEqual('receipt', records[grow.pull_request_task_key('app', 'owner/docs', 8) + ':state:receipt'])
            redis.srem.assert_called_once_with(grow.PENDING_PUBLICATION_PRS, member)

    def test_failed_workflow_uses_preflight_then_verified_attempt_step(self):
        grow = self.module
        receipt_id = 'a' * 32
        key = grow.deployment_status_key(receipt_id)
        redis_data = {key: 'pending', key + ':run': '{"run_id":42}'}
        run = mock.Mock()
        run.json.return_value = {'id': 42, 'run_attempt': 3, 'status': 'completed', 'conclusion': 'failure'}
        jobs = mock.Mock()
        with mock.patch.object(grow.lanying_redis, 'redis_get', create=True, side_effect=lambda _, k: redis_data.get(k)), \
                mock.patch.object(grow, 'get_grow_ai_workflow_headers', return_value={}), \
                mock.patch.object(grow.requests, 'RequestException', OSError, create=True), \
                mock.patch.object(grow.requests, 'get', create=True) as fetch, \
                mock.patch.object(grow, 'record_deployment_result', return_value=('failed', True)) as record:
            for name in ['Upload to OSS', 'CDN Refresh']:
                jobs.json.return_value = {'jobs': [{'steps': [{'name': 'Setup', 'conclusion': 'success'},
                                                            {'name': name, 'conclusion': 'failure'}]}]}
                fetch.side_effect = [run, jobs]
                self.assertEqual('failed', grow.get_deployment_status(receipt_id))
                self.assertTrue(fetch.call_args.args[0].endswith('/runs/42/attempts/3/jobs'))
                self.assertEqual('Deployment step failed: ' + name, record.call_args.args[-1])
            fetch.side_effect = [run, TimeoutError()]
            self.assertEqual('failed', grow.get_deployment_status(receipt_id))
            self.assertEqual('Deployment workflow ended with failure.', record.call_args.args[-1])
            redis_data[key + ':check_error'] = 'website storage limit reached'
            fetch.side_effect = [run]
            self.assertEqual('failed', grow.get_deployment_status(receipt_id))
            self.assertEqual('website storage limit reached', record.call_args.args[-1])

    def test_run_language_controls_the_model_prompt_even_after_a_loop_edit(self):
        grow = self.module
        for code, label in [('zh-hant', '繁體中文'), ('ja', '日文')]:
            with self.subTest(code=code), mock.patch.object(grow, 'get_task_site_list', return_value=[]), \
                    mock.patch.object(grow, 'clean_user_message_count'), \
                    mock.patch.object(grow, 'generate_article', side_effect=StopIteration) as generate:
                self.assertEqual(code, grow.resolve_article_language({'article_language': code}, []))
                with self.assertRaises(StopIteration):
                    grow.do_run_task_article('app', {'task_run_id': 'run', 'user_id': 'user'},
                                             task(), 'article', 'bot', 'SDK guide', code)
                self.assertIn('文本一定要使用' + label, generate.call_args.args[6])

    def test_deployment_queue_and_verified_receipts(self):
        grow = self.module
        records, sites, queued, lists = {}, {}, {}, {}
        redis = mock.MagicMock()
        redis.set.side_effect = lambda key, value: records.update({key: value.encode()})
        redis.setex.side_effect = lambda key, ttl, value: redis.set(key, value)
        redis.get.side_effect = records.get
        redis.incr.side_effect = iter(range(1, 60))
        redis.hget.side_effect = lambda key, field: sites.get(key, {}).get(field)
        redis.transaction.side_effect = lambda fn, *keys, **kwargs: fn(redis)
        redis.hexists.return_value = True
        redis.hset.side_effect = lambda key, mapping: sites.setdefault(key, {}).update(mapping)
        redis.rpush.side_effect = lambda key, value: lists.setdefault(key, []).append(value)
        def list_range(key, first, last):
            return lists.get(key, [])[first:last + 1 if last != -1 else None]
        redis.lrange.side_effect = lambda key, first, last: [v.encode() for v in list_range(key, first, last)]
        redis.ltrim.side_effect = lambda key, first, last: lists.update({key: list_range(key, first, last)})
        redis.delete.side_effect = lambda key: lists.pop(key, None)
        redis.lindex.side_effect = lambda key, i: lists[key][i].encode() if i < len(lists.get(key, [])) else None
        redis.lpop.side_effect = lambda key: lists[key].pop(0)
        redis.lrem.side_effect = lambda key, count, item: lists.update({key: [v for v in lists.get(key, []) if v != item]})
        redis.mget.side_effect = lambda keys: [records.get(k) for k in keys]
        def remove_due(key, *members):
            for member in members:
                queued.pop(member.decode() if isinstance(member, bytes) else member, None)
        redis.zrem.side_effect = remove_due
        redis.zrangebyscore.side_effect = lambda key, low, high, **kw: [
            member.encode() for member, score in sorted(queued.items(), key=lambda item: item[1]) if score <= high][:1]

        def zadd(key, mapping, nx=False):
            for member, score in mapping.items():
                member = member.decode() if isinstance(member, bytes) else member
                if not nx or member not in queued:
                    queued[member] = score
        redis.zadd.side_effect = zadd
        outcomes, launched, callback_codes = {}, [], {}
        visible_runs, dispatch_refs = [], {}
        now = 1000
        with mock.patch.object(grow.lanying_redis, 'get_redis_connection', return_value=redis), \
                mock.patch.object(grow.lanying_redis, 'redis_get', create=True,
                                  side_effect=lambda client, key: client.get(key).decode() if client.get(key) else None), \
                mock.patch.object(grow, 'get_site', return_value={}), \
                mock.patch.object(grow, 'get_service_status', return_value={'product_id': 9805, 'website_storage_limit': 10}), \
                mock.patch.object(grow, 'update_site_storage'), \
                mock.patch.object(grow, 'get_github_site', side_effect=lambda owner, repo: repo), \
                mock.patch.object(grow.lanying_utils, 'get_internet_connector_server', create=True, return_value='https://example.test'), \
                mock.patch.object(grow.requests, 'RequestException', OSError, create=True), \
                mock.patch.object(grow.time, 'time', side_effect=lambda: now), \
                mock.patch.object(grow.requests, 'post', create=True) as dispatch, \
                mock.patch.object(grow.requests, 'get', create=True) as check:
            def submit(version, repo='docs', site=None, **options):
                return grow.start_deploy_github_action('app', '', site or repo, 'owner', repo, str(version),
                                                       **(options or {'return_deployment_id': True}))['data']

            def launch(url, *, headers, json, timeout):
                inputs = json['inputs']
                version = int(inputs['book_url'].split('/')[-2])
                launched.append(version)
                code = inputs['check_url'].split('code=')[1]
                callback_codes[version] = code
                dispatch_refs[version] = inputs['dispatch_ref']
                self.assertEqual('retry', grow.check_deploy(code, 10)['result'])
                # A second worker picking up the same head cannot send another POST.
                self.assertIsNone(grow.dispatch_site_queue_head(grow.get_deploy_code(code)['deployment_id']))
                if version in (991, 998):
                    raise TimeoutError('dispatch response lost')
                response = mock.Mock(status_code=422 if version == 995 else 200)
                response.json.return_value = {'workflow_run_id': version}
                return response

            def read_run(url, **kwargs):
                if url.endswith('/workflows/deploy_sub_site.yml/runs'):
                    response = mock.Mock(links={})
                    page = kwargs['params']['page']
                    if visible_runs and page == 1:
                        response.links = {'next': {}}
                    response.json.return_value = {'workflow_runs': visible_runs if page == 2 else []}
                    return response
                run_id = int(url.rsplit('/', 1)[-1])
                outcome = outcomes.get(run_id)
                if outcome == 'timeout':
                    raise TimeoutError('status unavailable')
                response = mock.Mock()
                response.json.return_value = {'id': run_id, 'status': 'completed' if outcome else 'in_progress',
                                              'conclusion': outcome}
                return response

            def tick():
                nonlocal now
                now += 31
                grow.verify_notified_deployments()

            dispatch.side_effect = launch
            check.side_effect = read_run
            first = submit(731)
            check.assert_not_called()
            tick()
            second = submit(798, return_run_details=True)
            third = submit(812)
            self.assertEqual(first, submit(731, site='second-console-record'))
            self.assertEqual(second, submit(798, return_run_details=False))
            self.assertEqual('superseded', grow.get_deployment_status(second['deployment_id']))
            self.assertEqual([731], launched)
            other = submit(950, 'other', return_run_details=True)
            self.assertEqual(950, other['workflow_run_id'])
            tick()
            self.assertEqual([731, 950], launched)
            self.assertEqual({'success': True}, grow.check_deploy(callback_codes[731], 10)['data'])
            self.assertEqual(731, submit(731, return_run_details=True)['workflow_run_id'])
            self.assertEqual('error', grow.deploy_finish(first['deployment_id'], 'ok')['result'])
            self.assertIsNone(grow.get_deployment_status(callback_codes[731]))
            # Duplicate completion notices and repeated timeouts cannot advance the FIFO or submit again.
            for _ in range(2):
                grow.deploy_finish(callback_codes[731], 'finished')
            outcomes.update({731: 'timeout', 950: 'success'})
            now += 300
            tick()
            self.assertEqual('superseded', grow.get_deployment_status(second['deployment_id']))
            self.assertEqual('succeeded', grow.get_deployment_status(other['deployment_id']))
            self.assertEqual([731, 950], launched)
            outcomes[731] = 'failure'
            tick()
            self.assertEqual([731, 950, 812], launched)
            self.assertEqual('failed', grow.get_deployment_status(first['deployment_id']))
            self.assertEqual('error', grow.check_deploy(callback_codes[731], 10)['result'])
            outcomes[812] = 'success'
            tick()
            self.assertEqual('succeeded', grow.get_deployment_status(third['deployment_id']))
            self.assertEqual({}, queued)
            self.assertEqual(first, submit(731))

            # The POST was accepted but its response was lost. An unrelated run and timeout cannot advance the FIFO.
            launched.clear()
            missing = submit(991)
            tick()
            skipped = submit(990)
            submit(992)
            self.assertEqual('superseded', grow.get_deployment_status(skipped['deployment_id']))
            visible_runs.append({'display_title': 'another release', 'id': 123})
            tick()
            now += 600
            tick()
            self.assertEqual([991], launched)
            self.assertEqual('pending', grow.get_deployment_status(missing['deployment_id']))
            self.assertEqual(missing, submit(991, site='another-site-record'))
            visible_runs.append({'display_title': dispatch_refs[991], 'id': 991})
            self.assertEqual({'success': True}, grow.check_deploy(callback_codes[991], 10)['data'])
            outcomes[991] = 'timeout'
            tick()
            self.assertEqual([991], launched)
            outcomes[991] = 'success'
            tick()
            self.assertEqual([991, 992], launched)
            self.assertEqual('succeeded', grow.get_deployment_status(missing['deployment_id']))

            # Recover even if the workflow ended before preflight/notification and the original worker stopped.
            interrupted = submit(993, 'isolated')
            with mock.patch.object(grow.requests, 'post', side_effect=SystemExit):
                with self.assertRaises(SystemExit):
                    grow.dispatch_site_queue_head(interrupted['deployment_id'])
            submit(994, 'isolated')
            now += 121
            tick()
            self.assertEqual('pending', grow.get_deployment_status(interrupted['deployment_id']))
            self.assertNotIn(994, launched)
            record = json.loads(records[grow.deployment_status_key(interrupted['deployment_id']) + ':run'])
            visible_runs.append({'display_title': record['dispatch_ref'], 'id': 993})
            outcomes[993] = 'cancelled'
            tick()
            self.assertEqual('failed', grow.get_deployment_status(interrupted['deployment_id']))
            self.assertEqual(994, launched[-1])

            rejected = submit(995, 'rejected-site')
            tick()
            submit(996, 'rejected-site')
            tick()
            self.assertEqual('failed', grow.get_deployment_status(rejected['deployment_id']))
            self.assertEqual([995, 996], launched[-2:])

            # Each head gets a full hour from dispatch, including attempts without a run ID.
            head = submit(997, 'slow')
            now += 3601
            self.assertEqual('pending', grow.get_deployment_status(head['deployment_id']))
            outcomes[997] = 'timeout'
            tick()
            next_head = submit(998, 'slow')
            now += 3599
            with self.assertRaises(TimeoutError):
                grow.get_deployment_status(head['deployment_id'])
            self.assertEqual('pending', grow.get_deployment_status(next_head['deployment_id']))
            now += 1
            grow.verify_notified_deployments()
            self.assertEqual('failed', grow.get_deployment_status(head['deployment_id']))
            self.assertEqual([997, 998], launched[-2:])
            reason = json.loads(records[grow.deployment_status_key(head['deployment_id']) + ':run'])['failure_reason']
            self.assertIn('1 hour', reason)
            tail = submit(999, 'slow')
            self.assertEqual('pending', grow.get_deployment_status(next_head['deployment_id']))
            outcomes[997] = 'success'
            grow.deploy_finish(callback_codes[997], 'finished')
            self.assertEqual('failed', grow.get_deployment_status(head['deployment_id']))
            self.assertEqual(head, submit(997, 'slow'))

            # A delayed workflow reaching the upload check can also expire its own receipt.
            now += 3600
            self.assertEqual('error', grow.check_deploy(callback_codes[998], 10)['result'])
            self.assertEqual('failed', grow.get_deployment_status(next_head['deployment_id']))
            grow.verify_notified_deployments()
            self.assertEqual([997, 998, 999], launched[-3:])
            outcomes[999] = 'success'
            self.assertEqual('succeeded', grow.get_deployment_status(tail['deployment_id']))

            # Replace even the head if the worker has not claimed it; retries keep the original receipt.
            a, b, c = [submit(n, 'fresh') for n in (1001, 1002, 1003)]
            for version, original in [(1001, a), (1002, b)]:
                self.assertEqual(original, submit(version, 'fresh', return_run_details=True))
                self.assertEqual('superseded', grow.get_deployment_status(original['deployment_id']))
                self.assertNotIn(original['deployment_id'], queued)
            tick()
            self.assertNotIn(1001, launched)
            self.assertNotIn(1002, launched)
            self.assertEqual(1003, launched[-1])

            # Admit releases by the verified branch head; a delayed old callback cannot replace it.
            source_site = {'site_id': 'src', 'github_url': 'https://github.com/owner/src'}
            sha_a, sha_b, sha_c = ('a' * 40, 'b' * 40, 'c' * 40)
            tip = sha_a
            api = mock.Mock()
            with mock.patch.object(grow, 'source_repository', return_value=api):
                def github_source(method, path, **kwargs):
                    if path.startswith('git/ref/heads/'):
                        return {'object': {'sha': tip}}
                    return {'workflow_runs': [{'head_sha': tip, 'event': 'push', 'head_branch': 'master',
                                               'id': 1, 'run_attempt': 1, 'status': 'completed', 'conclusion': 'cancelled'}]}
                api.request.side_effect = github_source
                first = grow.track_site_build('app', source_site, 'owner/src', sha_a)
                grow.get_deployment_status(first, recover_dispatch=True)
                tip = sha_b
                second = grow.track_site_build('app', source_site, 'owner/src', sha_b)
                grow.get_deployment_status(second, recover_dispatch=True)
                self.assertEqual('superseded', grow.publication_stage(redis, first))
                self.assertEqual('building', grow.publication_stage(redis, second))
                self.assertEqual(first, submit(1004, 'src', release_commit=sha_a)['deployment_id'])
                self.assertEqual(second, submit(1005, 'src', release_commit=sha_b)['deployment_id'])
                self.assertIsNone(grow.dispatch_site_queue_head(first))
                self.assertEqual(1005, grow.dispatch_site_queue_head(second))
                tip = sha_c
                third = grow.track_site_build('app', source_site, 'owner/src', sha_c)
                grow.get_deployment_status(third, recover_dispatch=True)
                grow.get_deployment_status(third, recover_dispatch=True)
                self.assertEqual('build_cancelled', grow.publication_stage(redis, third))
                self.assertEqual('site_running', grow.publication_stage(redis, second))
                retry = grow.track_site_build('app', source_site, 'owner/src', sha_c,
                                              dict(id=99, run_attempt=2))
                self.assertNotEqual(third, retry)
                self.assertEqual('build_cancelled', grow.publication_stage(redis, third))
                self.assertEqual('building', grow.publication_stage(redis, third, follow_retries=True))

                self.assertEqual([second], lists['lanying_connector:grow_ai:deploy_fifo:src'])
                outcomes[1005] = 'success'
                self.assertEqual('succeeded', grow.get_deployment_status(second))
                # A completed receipt must still prove the original directory for a partial batch.
                repo = mock.Mock()
                repo.request.return_value = {'type': 'file', 'sha': 'article-blob'}
                self.assertTrue(grow.can_extend_publication(
                    redis, repo, 'owner/src', {'publication_receipt': second}, ('articles/old.md', 'article-blob')))
                repo.request.assert_called_once_with('GET', 'contents/articles/old.md',
                                                     params={'ref': sha_b}, missing_ok=True)
                self.assertEqual('failed', sites[grow.get_site_key('app', 'src')]['deploy_result'])
                self.assertEqual('1005', sites[grow.get_site_key('app', 'src')]['published_release'])
                # A packaged release is accepted before its first branch lookup.
                with mock.patch.object(grow, 'source_is_branch_head', side_effect=TimeoutError):
                    ready = submit(1006, 'src', release_commit=sha_c)['deployment_id']
                    self.assertEqual(retry, ready)
                    tick()
                    self.assertNotIn(1006, launched)
                    self.assertEqual('1006', json.loads(records[grow.deployment_status_key(ready) + ':run'])['release'])
                tick()
                self.assertEqual(1, launched.count(1006))
                outcomes[1006] = 'success'
                tick()
                self.assertEqual('deployed', grow.publication_stage(redis, third, follow_retries=True))
                self.assertEqual('build_cancelled', grow.publication_stage(redis, third))
                self.assertEqual(ready, submit(1006, 'src', release_commit=sha_c)['deployment_id'])
                self.assertEqual(1, launched.count(1006))

            # A worker missing the second organization's token must leave the same release queued.
            url = 'https://github.com/owner/hosted'
            hosted = dict(github_url=url, github_hosting_url=url, github_hosting='on')
            pending = submit(1007, 'hosted', release_commit=sha_a)['deployment_id']
            with mock.patch.object(grow, 'get_site', return_value=hosted), \
                    mock.patch.dict('os.environ', SEENICAL_GITHUB_HOSTING_ORG='owner'), \
                    mock.patch.object(grow.site_languages.Repository, 'request', return_value={'object': {'sha': sha_a}}) as read:
                tick()
                read.assert_not_called()
                self.assertEqual('pending', grow.get_deployment_status(pending))
                self.assertIn(pending, queued)
                self.assertNotIn(1007, launched)
                with mock.patch.dict('os.environ', SEENICAL_GITHUB_HOSTING_TOKEN='restored'):
                    outcomes[1007] = 'success'
                    tick()
                self.assertEqual('succeeded', grow.get_deployment_status(pending))
                self.assertEqual(1, launched.count(1007))

    def test_notice_worker_rechecks_only_due_receipts_until_terminal_or_expired(self):
        grow = self.module
        redis = mock.MagicMock()
        due = {'id': 5}
        redis.transaction.side_effect = lambda fn, *keys, **kwargs: fn(redis)
        redis.zrangebyscore.side_effect = lambda _, minimum, now, **kwargs: [
            key.encode() for key, score in due.items() if score <= now][:1]
        redis.zadd.side_effect = lambda _, mapping: due.update({k.decode(): v for k, v in mapping.items()})
        redis.zrem.side_effect = lambda _, k: due.pop(k, None)
        with mock.patch.object(grow.lanying_redis, 'get_redis_connection', return_value=redis), \
                mock.patch.object(grow.requests, 'RequestException', OSError, create=True), \
                mock.patch.object(grow.time, 'time') as clock, \
                mock.patch.object(grow, 'get_deployment_status', side_effect=[OSError('timeout'), 'pending', 'succeeded', None]) as check, \
                mock.patch.object(grow, 'dispatch_site_queue_head'), \
                mock.patch.object(grow, 'start_deploy_github_action') as dispatch:
            for now, count in ((0, 0), (5, 1), (10, 1), (35, 2), (65, 3)):
                clock.return_value = now
                grow.verify_notified_deployments()
                self.assertEqual(count, check.call_count)
            self.assertFalse(due)
            due['expired'] = 60
            grow.verify_notified_deployments()
            self.assertFalse(due)
            self.assertEqual([mock.call('id', recover_dispatch=True)] * 3 + [mock.call('expired', recover_dispatch=True)], check.call_args_list)
            dispatch.assert_not_called()

    def test_deployment_receipt_gets_language_from_release_commit(self):
        grow = self.module
        site = {'language': 'zh-hans', 'site_languages': {'default_language': 'ja'},
                'site_languages_published_default': 'en'}
        repo = mock.Mock()
        repo.json.return_value = {'language': 'en'}
        with mock.patch.object(grow, 'get_site', return_value=site), \
                mock.patch.object(grow, 'is_standard_hosted_site', return_value=True), \
                mock.patch.object(grow, 'managed_site_repository', return_value=(repo, 'org', 'docs')), \
                mock.patch.object(grow, 'get_github_site', return_value='site'), \
                mock.patch.object(grow.lanying_utils, 'get_internet_connector_server', create=True, return_value='https://example.test'), \
                mock.patch.object(grow.requests, 'post', create=True, return_value=mock.Mock(status_code=204)), \
                mock.patch.object(grow.site_languages, 'read_site_layout') as read, \
                mock.patch.object(grow, 'reserve_site_deployment', return_value='existing') as save_code:
            for layout, expected in (({'default_language': 'zh-hant', 'legacy_root_language': 'ja'}, 'zh-hant'), (None, 'en')):
                read.return_value = (layout, 'seenical.json', None)
                grow.start_deploy_github_action('app', '', 'site', 'org', 'docs', 'tag', release_commit='release-sha',
                                                return_deployment_id=True)
                read.assert_called_with(repo, 'release-sha', site)
                if not layout:
                    repo.json.assert_called_with('book.json', 'release-sha')
                receipt = save_code.call_args.args[0]
                self.assertEqual(expected, receipt['default_language'])
                self.assertEqual('ja' if layout else None, receipt.get('mcp_root'))

    def test_in_flight_legacy_codes_sort_by_dispatch_time_before_numbered_runs(self):
        grow = self.module
        with mock.patch.object(grow.lanying_redis, 'get_redis_connection'), \
                mock.patch.object(grow.lanying_redis, 'redis_get', create=True, return_value='{"app_id":"app"}'):
            older = grow.get_deploy_code('old-1795507111000000')['dispatch_sequence']
            newer = grow.get_deploy_code('old-1795507112000000')['dispatch_sequence']
            self.assertLess(older, newer)
            self.assertLess(newer, 1)

    def test_legacy_callbacks_share_status_and_success_order_with_verified_runs(self):
        grow = self.module
        records = {'verified': b'pending'}
        site = {'create_time': 1, 'site_languages_published_default': 'zh-hans', 'latest_deploy_sequence': 3}
        redis = mock.Mock()
        redis.transaction.side_effect = lambda fn, *keys, **kwargs: fn(redis)
        redis.hget.side_effect = lambda key, field: site.get(field)
        redis.hexists.side_effect = lambda key, field: field in site
        redis.hset.side_effect = lambda key, mapping: site.update(mapping)
        redis.setex.side_effect = lambda key, ttl, value: records.update({key: value.encode()})
        base = {'app_id': 'app', 'site_id': 'site'}
        old = {**base, 'dispatch_sequence': 1, 'default_language': 'en'}
        middle = {**base, 'dispatch_sequence': 2, 'default_language': 'ja'}
        latest = {**base, 'dispatch_sequence': 3, 'default_language': 'zh-hant'}
        with mock.patch.object(grow.lanying_redis, 'get_redis_connection', return_value=redis), \
                mock.patch.object(grow.lanying_redis, 'redis_get', create=True, side_effect=lambda _, k: records[k].decode()), \
                mock.patch.object(grow, 'get_site', return_value=site), \
                mock.patch.object(grow, 'get_deploy_code', side_effect={'old': old, 'middle': middle, 'pre-rollout': base}.get):
            # Latest deployment failed, then an earlier successful publication was verified.
            grow.record_deployment_result(latest, 'failed', 'verified')
            grow.deploy_finish('middle', 'ok')
            self.assertEqual(('failed', 'ja'), (site['deploy_result'], site['site_languages_published_default']))
            grow.deploy_finish('old', 'ok')
            grow.deploy_finish('pre-rollout', 'ok')
            self.assertEqual(('failed', 'ja'), (site['deploy_result'], site['site_languages_published_default']))
            # Reverse the protocols: an old verified success may supply the language after a new legacy failure.
            site.clear()
            site.update(create_time=1, latest_deploy_sequence=2)
            records['verified'] = b'pending'
            grow.deploy_finish('middle', 'error')
            grow.record_deployment_result(old, 'succeeded', 'verified')
            self.assertEqual(('failed', 'en'), (site['deploy_result'], site['site_languages_published_default']))
            # Once a newer success exists, neither type of late callback can roll it back.
            grow.record_deployment_result(latest, 'succeeded')
            grow.deploy_finish('middle', 'error')
            grow.deploy_finish('old', 'ok')
            self.assertEqual(('success', 'zh-hant'), (site['deploy_result'], site['site_languages_published_default']))

    def test_new_binding_requires_write_and_uses_github_identity(self):
        grow = self.module
        metadata = {'id': 19, 'full_name': 'Org/Renamed', 'permissions': {'push': False}}
        response = mock.Mock(status_code=200)
        response.json.return_value = metadata
        settings = mock.Mock(app_id='app', github_hosting='off', github_token='fixture')
        settings.to_hmset_fields.return_value = {'github_url': 'https://github.com/org/old?tab=readme#docs'}
        with mock.patch.object(grow, 'requests', RequestException=OSError) as http, \
                mock.patch.object(grow, 'generate_site_id') as allocate:
            http.get.return_value = response
            self.assertIn('写权限', grow.create_site(settings)['message'])
            allocate.assert_not_called()
            self.assertEqual('https://api.github.com/repos/org/old', http.get.call_args.args[0])
            http.post.assert_not_called()
            metadata['permissions']['push'] = True
            http.post.return_value.status_code = 403
            self.assertIn('写权限', grow.create_site(settings)['message'])
            allocate.assert_not_called()
            http.post.assert_called_once_with('https://api.github.com/repos/Org/Renamed/git/blobs',
                                              headers={'Authorization': 'Bearer fixture'},
                                              json={'content': 'Repository write check', 'encoding': 'utf-8'}, timeout=10, allow_redirects=False)
            http.post.return_value.headers = {'X-RateLimit-Remaining': '0'}
            with mock.patch('lanying_background_usage.github_quota'), self.assertRaisesRegex(ValueError, '请求已达限制'):
                grow.verify_repository_token_write('Org/Renamed', 'fixture')
            http.post.return_value.headers = {}
            http.post.return_value.status_code = 201
            fields = grow.writable_repository_fields('git@github.com:Org/Old.git', 'fixture')
            self.assertEqual('19', fields['github_repository_id'])
            self.assertEqual('https://github.com/Org/Renamed', fields['github_url'])

    @mock.patch.dict('os.environ', SEENICAL_GITHUB_HOSTING_ORG='New-Org', SEENICAL_GITHUB_HOSTING_TOKEN='second')
    def test_new_seenical_site_pins_owner_and_old_pending_site_keeps_original_owner(self):
        grow = self.module
        writer = mock.Mock()
        writer.get.return_value = None
        settings = mock.Mock(app_id='app', github_hosting='on', language='en', type='gitbook')
        with mock.patch.object(grow, 'get_site_list', return_value={'data': {'list': []}}), \
                mock.patch.object(grow, 'check_site_num_limit', return_value={'result': 'ok'}), \
                mock.patch.object(grow, 'generate_site_id', return_value=7):
            grow.reserve_site(settings, dict(site_template='seenical', github_hosting='on'), writer, 'retry')
        site = writer.hmset.call_args.args[1]
        self.assertEqual('New-Org', site['github_hosting_org'])
        self.assertNotIn('second', str(site))
        legacy = dict(site)
        del legacy['github_hosting_org']
        growai = dict(site_id=8, create_time=1, site_template='growai')
        for row, org, token, prefix in [(site, 'New-Org', 'second', 'seenical-kb'),
                                        (legacy, 'org', 'token', 'seenical-gitbook'),
                                        (growai, 'New-Org', 'second', 'seenical-kb')]:
            with mock.patch.object(grow, 'Github') as client, mock.patch.object(grow, 'verify_repository_token_write'), \
                    mock.patch.object(grow, 'github_repository_info', return_value=None), \
                    mock.patch.object(grow.lanying_slack, 'async_send_grafana_message', create=True):
                github = client.return_value
                name = f"{prefix}-{row['site_id']}-{row['create_time']}"
                create = github.get_organization.return_value.create_repo_from_template
                create.return_value = mock.Mock(id=8, full_name=f'{org}/{name}')
                fields = grow.prepare_hosted_repository(row)
                client.assert_called_once_with(token)
                github.get_organization.assert_called_once_with(org)
                self.assertEqual(name, create.call_args.kwargs['name'])
                self.assertFalse(create.call_args.kwargs['private'])
                github.get_repo.assert_called_once_with('lanying-ai/seenical-gitbook')
                if row is site:
                    create.side_effect = ValueError('already exists')
                    github.get_repo.return_value = mock.Mock(id=8, full_name=f'{org}/{name}',
                        description='Created from lanying-ai/seenical-gitbook')
                    self.assertEqual(fields, grow.prepare_hosted_repository(row))
                    github.get_repo.assert_called_with(f'{org}/{name}')
                self.assertEqual(org, fields['github_hosting_org'])
                self.assertEqual('', fields['github_token'])
        with mock.patch.dict('os.environ', SEENICAL_GITHUB_HOSTING_TOKEN=''), \
                mock.patch.object(grow, 'Github') as client:
            with self.assertRaises(ValueError):
                grow.prepare_hosted_repository(site)
            client.assert_not_called()

    @mock.patch.dict('os.environ', SEENICAL_GITHUB_HOSTING_ORG='new-org', SEENICAL_GITHUB_HOSTING_TOKEN='second')
    def test_site_access_follows_bound_owner_including_reactivation_and_release(self):
        grow = self.module
        for org, token in [('org', 'token'), ('New-Org', 'second')]:
            url = 'https://github.com/' + org + '/site'
            site = dict(github_hosting='on', github_url=url, github_hosting_url=url, site_template='seenical')
            self.assertTrue(grow.is_standard_hosted_site(site))
            self.assertEqual('token ' + token, grow.managed_site_repository(site)[0].headers['Authorization'])
            with mock.patch.object(grow, 'get_site', return_value=site), \
                    mock.patch.object(grow, 'writable_repository_fields', return_value={'github_url': url}) as write:
                self.assertEqual('token ' + token, grow.get_site_github_context('app', '7')['headers']['Authorization'])
                repo = grow.source_repository(dict(app_id='app', site_id='7', github_owner=org, github_repo='site',
                                                   source_branch='master'))
                self.assertEqual('Bearer ' + token, repo.headers['Authorization'])
                grow.prepare_hosted_repository(dict(site, github_hosting='off', github_url='https://github.com/self/kb'))
                write.assert_called_once_with(url, token)
            self.assertEqual('own', grow.site_github_token(dict(site, github_hosting='off', github_token='own')))
            self.assertFalse(grow.site_github_token(dict(site, github_url=url + '-changed')))
        other = 'https://github.com/new-org-other/site'
        self.assertFalse(grow.site_github_token(dict(site, github_url=other, github_hosting_url=other)))
        with mock.patch.object(grow, 'writable_repository_fields') as write:
            with self.assertRaises(ValueError):
                grow.prepare_hosted_repository(dict(site, github_hosting_url=other))
            write.assert_not_called()

    @mock.patch.dict('os.environ', SEENICAL_GITHUB_HOSTING_ORG='new-org', SEENICAL_GITHUB_HOSTING_TOKEN='second')
    def test_release_uses_only_the_bound_credential_and_does_not_fall_back(self):
        grow = self.module
        for owner, mode, token in [('org', 'on', 'token'), ('new-org', 'on', 'second'), ('new-org', 'off', 'own')]:
            name = owner + '/kb'
            url = 'https://github.com/' + name
            site = dict(github_hosting=mode, github_url=url, github_hosting_url=url, github_token='own')
            with mock.patch.object(grow, 'publication_owner', return_value=('app', '7')), \
                    mock.patch.object(grow, 'get_site', return_value=site), \
                    mock.patch.object(grow, 'resolve_release_commit', return_value='') as lookup:
                grow.release_finish(name, 'v1')
                lookup.assert_called_once_with(name, 'v1', token)
                if owner == 'new-org' and mode == 'on':
                    lookup.reset_mock()
                    with mock.patch.dict('os.environ', SEENICAL_GITHUB_HOSTING_TOKEN=''):
                        self.assertEqual('error', grow.release_finish(name, 'v1')['result'])
                    del site['github_hosting_url']
                    self.assertEqual('error', grow.release_finish(name, 'v1')['result'])
                    lookup.assert_not_called()

    def test_seenical_initialization_uses_generated_repo_without_a_write_probe(self):
        grow = self.module
        github = mock.Mock()
        name = 'seenical-gitbook-60-1796112925'
        full_name = f'Org/{name}'
        source = 'lanying-ai/seenical-gitbook'
        template = mock.Mock()
        repo = mock.Mock(id=352, full_name=full_name, description=f'Created from {source}')
        github.get_repo.side_effect = {source: template, full_name: repo}.__getitem__
        create = github.get_organization.return_value.create_repo_from_template
        create.side_effect = [repo, ValueError('already exists')]
        site = dict(site_id='60', create_time=1796112925, site_template='seenical', github_hosting='on')
        with mock.patch.object(grow, 'Github', return_value=github), \
                mock.patch.dict('os.environ', GITHUB_HOSTING_ORG='Org'), \
                mock.patch.object(grow.lanying_slack, 'async_send_grafana_message', create=True), \
                mock.patch.object(grow, 'requests') as http:
            initial = grow.prepare_hosted_repository(site)
            retry = grow.prepare_hosted_repository(site)
            self.assertEqual(f'https://github.com/{full_name}', initial['github_hosting_url'])
            self.assertEqual('352', initial['github_repository_id'])
            self.assertEqual(initial, retry)
            self.assertEqual([mock.call(source), mock.call(source), mock.call(full_name)], github.get_repo.call_args_list)
            self.assertEqual([name, name], [call.kwargs['name'] for call in create.call_args_list])
            # A site created from the old template can still be waiting for its binding.
            create.side_effect = ValueError('already exists')
            repo.description = 'Created from maxim-top/seenical-gitbook'
            self.assertEqual(initial, grow.prepare_hosted_repository(site))
            repo.description = 'Created from another/seenical-gitbook'
            with self.assertRaisesRegex(ValueError, 'different template'):
                grow.prepare_hosted_repository(site)
            http.get.assert_not_called()
            http.post.assert_not_called()

    def test_switch_to_hosting_retries_old_seenical_template_with_write_check(self):
        grow = self.module
        site = dict(site_id='60', create_time=31, site_template='seenical', github_hosting='off')
        github = mock.Mock()
        github.get_organization.return_value.create_repo_from_template.side_effect = ValueError('already exists')
        url = 'https://github.com/Org/seenical-gitbook-60-31'
        repo = mock.Mock(html_url=url, description='Created from maxim-top/seenical-gitbook')
        github.get_repo.side_effect = {'lanying-ai/seenical-gitbook': mock.Mock(),
                                       'Org/seenical-gitbook-60-31': repo}.__getitem__
        with mock.patch.object(grow, 'Github', return_value=github), \
                mock.patch.dict('os.environ', GITHUB_HOSTING_ORG='Org'), \
                mock.patch.object(grow.lanying_slack, 'async_send_grafana_message', create=True), \
                mock.patch.object(grow, 'writable_repository_fields', return_value={'github_url': url}) as check:
            self.assertEqual(url, grow.prepare_hosted_repository(site)['github_hosting_url'])
            repo.description = 'Created from another/seenical-gitbook'
            with self.assertRaisesRegex(ValueError, 'different template'):
                grow.prepare_hosted_repository(site)
            check.assert_called_once_with(url, 'token')

    def test_create_rejects_legacy_binding_under_former_repository_name(self):
        grow = self.module
        settings = mock.Mock(app_id='new-app', github_hosting='off', github_token='fixture')
        settings.to_hmset_fields.return_value = {'github_url': 'git@github.com:ORG/Site.git'}
        info = {'id': 19, 'full_name': 'Org/Site', 'permissions': {'push': True}}
        redis, pipe = mock.MagicMock(), mock.Mock()
        redis.transaction.side_effect = lambda fn, *keys, **kwargs: fn(pipe)
        read = redis.pipeline.return_value.__enter__.return_value
        pipe.get.return_value = None
        read.execute.return_value = [(b'https://github.com/legacy/former', None, None)]
        with mock.patch.object(grow.lanying_redis, 'get_redis_connection', return_value=redis), \
                mock.patch.object(grow, 'get_all_site_list', return_value={'5': 'existing-app'}), \
                mock.patch.object(grow, 'verify_repository_token_write'), \
                mock.patch.object(grow, 'github_repository_info', return_value=info) as lookup, \
                mock.patch.object(grow, 'check_site_num_limit', return_value={'result': 'ok'}), \
                mock.patch.object(grow, 'check_site_setting', return_value={'result': 'ok'}), \
                mock.patch.object(grow, 'generate_site_id') as allocate:
            result = grow.create_site(settings)
        self.assertIn('已绑定其他正式站点', result['message'])
        self.assertEqual([mock.call('org/site', 'fixture'), mock.call('legacy/former', 'fixture')], lookup.call_args_list)
        allocate.assert_not_called()

    def test_stale_owner_rechecks_old_node_writes_even_when_the_old_id_remains(self):
        grow = self.module
        redis, writer = mock.MagicMock(), mock.Mock()
        writer.get.return_value = b'former-owner'
        writer.hmget.return_value = (b'https://github.com/org/other', b'19', b'https://github.com/org/site')
        read = redis.pipeline.return_value.__enter__.return_value
        fields = grow.repository_fields(19, 'org/site')
        with mock.patch.object(grow.lanying_redis, 'get_redis_connection', return_value=redis), \
                mock.patch.object(grow, 'get_all_site_list', return_value={'3': 'app'}):
            read.execute.return_value = [(b'git@github.com:Org/Site.git', b'22', b'https://github.com/org/previous')]
            with self.assertRaisesRegex(ValueError, '已绑定'):
                grow.check_new_site_binding(writer, fields, 'new-owner', 'test')
            read.execute.return_value = [(b'git@github.com:Org/Site.git', b'22', b'git@github.com:Org/Site.git')]
            with self.assertRaisesRegex(ValueError, '原站点更新'):
                grow.check_new_site_binding(writer, fields, 'new-owner', 'test')
            read.execute.return_value = [(b'https://github.com/private/unrelated', None, None)]
            with mock.patch.object(grow, 'github_repository_info', side_effect=ValueError('unavailable')):
                self.assertTrue(grow.check_new_site_binding(writer, fields, 'new-owner', 'test').endswith(':19'))
            read.execute.return_value = [(None, None, None)]
            key = grow.check_new_site_binding(writer, fields, 'new-owner', 'test')
            self.assertTrue(key.endswith(':19'))
            writer.watch.assert_called_with(key)

    def test_failed_hosting_switch_preserves_credentials_and_can_retry(self):
        grow = self.module
        old = dict(app_id='app', site_id='7', create_time=31, type='gitbook', language='en',
                   github_hosting='off', github_url='https://github.com/org/original',
                   github_token='fixture', github_base_branch='main')
        settings = mock.Mock(app_id='app', baidu_token='', type='gitbook', github_hosting='on')
        settings.to_hmset_fields.side_effect = lambda: dict(github_hosting='on', github_url='', github_token='',
                                                            github_base_branch='master', language='en')
        redis = mock.MagicMock()
        pipe = redis.pipeline.return_value.__enter__.return_value
        pipe.hget.return_value = b'0'
        pipe.hmset.side_effect = redis.hmset.side_effect = lambda _key, values: old.update(values)
        github = mock.Mock()
        created = mock.Mock(id=19, full_name='org/seenical-gitbook-7-31')
        create = github.get_organization.return_value.create_repo_from_template
        create.side_effect = [TimeoutError(), created]
        github.get_repo.side_effect = [mock.Mock(), OSError(), mock.Mock()]
        with mock.patch.object(grow, 'get_site', side_effect=lambda *_: dict(old)), \
                mock.patch.object(grow, 'Github', return_value=github), \
                mock.patch.object(grow, 'verify_repository_token_write'), \
                mock.patch.object(grow.lanying_slack, 'async_send_grafana_message', create=True), \
                mock.patch.object(grow.lanying_redis, 'get_redis_connection', return_value=redis), \
                mock.patch.object(grow, 'check_new_site_binding', return_value='owner'), \
                mock.patch.object(grow, 'github_repository_info', return_value=None) as lookup, \
                mock.patch.object(grow, 'maybe_register_github_site'), mock.patch.object(grow, 'executor') as executor, \
                mock.patch.object(grow, 'maybe_invite_github_member'), mock.patch.object(grow, 'maybe_init_analytics'):
            lookup.return_value = {'id': 42}
            self.assertIn('核对绑定', grow.configure_site('7', settings)['message'])
            lookup.assert_called_once_with('org/growai-gitbook-7-31', 'token')
            create.assert_not_called()
            pipe.hmset.assert_not_called()
            lookup.return_value = None
            self.assertIn('初始化失败', grow.configure_site('7', settings)['message'])
            pipe.hmset.assert_not_called()
            result = grow.configure_site('7', settings)
            self.assertTrue(result['data']['success'])
            self.assertEqual('initializing', result['data']['status'])
            saved = pipe.hmset.call_args.args[1]
            self.assertEqual(('on', '', '19', 'https://github.com/org/seenical-gitbook-7-31'),
                             (saved['github_hosting'], saved['github_token'], saved['github_repository_id'], saved['github_url']))
            self.assertEqual(create.call_args_list[0].kwargs['name'], create.call_args_list[1].kwargs['name'])
            self.assertEqual('seenical', saved['site_template'])
            self.assertEqual('on', saved['site_language_seed_pending'])
            self.assertEqual('{}', saved['book_sync_state'])
            self.assertEqual('pending', saved['template_initialization'])
            self.assertEqual(saved['update_time'] + 1200, saved['site_initialization_until'])
            self.assertEqual('initializing', grow.retry_site_initialization('app', '7')['data']['status'])
            executor.submit.assert_called_once_with(grow.initialize_seenical_site, 'app', '7')
            with mock.patch.object(grow, 'sync_to_github', side_effect=[{'result': 'error'}, {'result': 'ok'}]):
                self.assertEqual('error', grow.initialize_seenical_site('app', '7')['result'])
                self.assertEqual('failed', old['template_initialization'])
                self.assertEqual('initializing', grow.retry_site_initialization('app', '7')['data']['status'])
                self.assertEqual(2, executor.submit.call_count)
                self.assertEqual('ready', grow.initialize_seenical_site('app', '7')['data']['status'])
                self.assertEqual(2, create.call_count)

    def test_first_chinese_hosting_binding_queues_initialization_even_without_seed_replacement(self):
        grow = self.module
        settings = mock.Mock(app_id='app', baidu_token='', type='gitbook', github_hosting='on')
        settings.to_hmset_fields.side_effect = lambda: dict(github_hosting='on', github_url='', github_token='',
                                                            github_base_branch='master', language='zh-hans')
        redis = mock.MagicMock()
        pipe = redis.pipeline.return_value.__enter__.return_value
        pipe.hget.return_value = b'0'
        for hosting, url in [('on', ''), ('off', 'https://github.com/self/original')]:
            site = dict(app_id='app', site_id='42', create_time=31, type='gitbook', language='zh-hans',
                        github_hosting=hosting, github_url=url)
            with self.subTest(hosting=hosting), mock.patch.object(grow, 'get_site', return_value=site), \
                    mock.patch.object(grow, 'Github') as client, \
                    mock.patch.object(grow, 'github_repository_info', return_value=None) as lookup, \
                    mock.patch.object(grow, 'verify_repository_token_write'), \
                    mock.patch.object(grow.lanying_slack, 'async_send_grafana_message', create=True), \
                    mock.patch.object(grow.lanying_redis, 'get_redis_connection', return_value=redis), \
                    mock.patch.object(grow, 'check_new_site_binding', return_value='owner'), \
                    mock.patch.object(grow, 'executor') as executor:
                create = client.return_value.get_organization.return_value.create_repo_from_template
                create.return_value = mock.Mock(id=19, full_name='org/seenical-gitbook-42-31')
                result = grow.configure_site('42', settings)
                self.assertEqual('initializing', result['data']['status'])
                lookup.assert_called_once_with('org/growai-gitbook-42-31', 'token')
                saved = pipe.hmset.call_args.args[1]
                self.assertEqual('pending', saved['template_initialization'])
                self.assertNotIn('site_language_seed_pending', saved)
                executor.submit.assert_called_once_with(grow.initialize_seenical_site, 'app', '42')

    def test_invite_retry_only_uses_the_saved_hosted_repository(self):
        grow = self.module
        url = 'https://github.com/org/site'
        site = dict(site_id='7', github_hosting='on', collaborator='alice', github_url=url, github_hosting_url=url)
        redis, pipe, repo = mock.Mock(), mock.Mock(), mock.Mock()
        redis.transaction.side_effect = lambda fn, key: fn(pipe)
        pipe.hmget.return_value = [b'on', url.encode(), b'alice']
        repo.add_to_collaborators.side_effect = [TimeoutError(), None]
        with mock.patch.object(grow, 'Github') as github, \
                mock.patch.object(grow.lanying_redis, 'get_redis_connection', return_value=redis), \
                mock.patch.object(grow, 'get_site', return_value=site), \
                mock.patch.object(grow, 'configure_site') as save, mock.patch.object(grow, 'prepare_hosted_repository') as bind:
            github.return_value.get_repo.return_value = repo
            self.assertFalse(grow.maybe_invite_github_member('app', dict(github_hosting='off', collaborator='alice'), site))
            key = grow.get_site_key('app', '7')
            pipe.hset.assert_called_once_with(key, 'github_failed_invite', grow.invite_target(site))
            site['collaborator_invite_failed'] = True
            self.assertEqual('ok', grow.retry_collaborator_invite('app', '7')['result'])
            pipe.hdel.assert_called_once_with(key, 'github_failed_invite')
            site['collaborator_invite_failed'] = False
            self.assertEqual('ok', grow.retry_collaborator_invite('app', '7')['result'])
            self.assertEqual([mock.call('alice', permission='push')] * 2, repo.add_to_collaborators.call_args_list)
            save.assert_not_called()
            bind.assert_not_called()

    def test_saving_old_binding_is_allowed_but_switching_to_an_occupied_repo_is_not(self):
        grow = self.module
        old = dict(app_id='app', site_id='7', language='en', github_hosting='off',
                   github_url='https://github.com/org/old', github_hosting_url='https://github.com/org/taken')
        settings = mock.Mock(app_id='app', baidu_token='')
        redis = mock.MagicMock()
        pipe = redis.pipeline.return_value.__enter__.return_value
        pipe.hget.return_value = b'0'
        with mock.patch.object(grow, 'check_site_setting', return_value={'result': 'ok'}), \
                mock.patch.object(grow, 'get_site', return_value=old), \
                mock.patch.object(grow.lanying_redis, 'get_redis_connection', return_value=redis), \
                mock.patch.object(grow, 'requests', RequestException=Exception), \
                mock.patch.object(grow, 'maybe_init_github_site_repo', return_value=old), \
                mock.patch.object(grow, 'maybe_register_github_site'), mock.patch.object(grow, 'maybe_sync_to_github'), \
                mock.patch.object(grow, 'maybe_invite_github_member'), mock.patch.object(grow, 'maybe_init_analytics'), \
                mock.patch.object(grow, 'writable_repository_fields', return_value=grow.repository_fields(19, 'org/taken')), \
                mock.patch.object(grow, 'check_new_site_binding', side_effect=ValueError('taken')) as check:
            for hosting, url, expected in [('off', 'git@github.com:ORG/old.git', 'ok'),
                                           ('off', old['github_hosting_url'], 'error'), ('on', '', 'error')]:
                settings.to_hmset_fields.return_value = dict(github_url=url, github_hosting=hosting, github_token='',
                                                            github_base_branch='master', language='en')
                result = grow.configure_site('7', settings)
                self.assertEqual(expected, result['result'])
                if expected == 'ok':
                    check.assert_not_called()
                else:
                    self.assertEqual('19', check.call_args.args[1]['github_repository_id'])
            old['domain_ids'] = '["1"]'
            check.reset_mock()
            for hosting in ('off', 'on'):
                settings.to_hmset_fields.return_value = dict(github_url='https://github.com/org/taken',
                                                            github_hosting=hosting, github_token='',
                                                            github_base_branch='master', language='en')
                self.assertIn('Remove the custom domain bindings', grow.configure_site('7', settings)['message'])
            check.assert_not_called()
        pipe.hmset.assert_called_once()

    def test_rebinding_clears_removed_domain_logo_repair_only_on_target_change(self):
        grow = self.module
        old = dict(app_id='app', site_id='7', language='en', github_hosting='off', type='gitbook',
                   github_url='https://github.com/org/old', domain_id='', custom_site_url='')
        settings = mock.Mock(app_id='app', baidu_token='', github_hosting='off')
        redis = mock.MagicMock()
        pipe = redis.pipeline.return_value.__enter__.return_value
        pipe.hget.side_effect = lambda key, field: old.get(field, '').encode()
        with mock.patch.object(grow, 'check_site_setting', return_value={'result': 'ok'}), \
                mock.patch.object(grow, 'get_site', return_value=old), \
                mock.patch.object(grow.lanying_redis, 'get_redis_connection', return_value=redis), \
                mock.patch.object(grow, 'maybe_register_github_site'), mock.patch.object(grow, 'maybe_sync_to_github'), \
                mock.patch.object(grow, 'maybe_invite_github_member'), mock.patch.object(grow, 'maybe_init_analytics'), \
                mock.patch.object(grow, 'writable_repository_fields', return_value=grow.repository_fields(19, 'org/new')), \
                mock.patch.object(grow, 'check_new_site_binding', return_value='owner'):
            for url in (old['github_url'], 'https://github.com/org/new'):
                settings.to_hmset_fields.return_value = dict(github_url=url, github_hosting='off', language='en')
                self.assertEqual('ok', grow.configure_site('7', settings)['result'])
                if url == old['github_url']:
                    pipe.hdel.assert_not_called()
            pipe.hdel.assert_called_once_with(grow.get_site_key('app', '7'), 'custom_site_url')

    def test_hosted_template_selection_only_applies_to_new_repositories(self):
        grow = self.module
        github = mock.Mock()
        for brand in (None, 'growai', 'seenical'):
            with self.subTest(brand=brand):
                site = {'site_id': 7, 'github_hosting': 'on', 'create_time': 31}
                if brand:
                    site['site_template'] = brand
                with mock.patch.object(grow, 'Github', return_value=github), \
                        mock.patch.object(grow, 'github_repository_info', return_value=None) as lookup, \
                        mock.patch.object(grow, 'verify_repository_token_write'), \
                        mock.patch.object(grow.lanying_redis, 'get_redis_connection'), \
                        mock.patch.object(grow, 'get_site', return_value=site), \
                        mock.patch.object(grow.lanying_slack, 'async_send_grafana_message', create=True):
                    github.get_organization.return_value.create_repo_from_template.return_value = mock.Mock(
                        id=19, full_name='org/seenical-gitbook-7-31')
                    grow.maybe_init_github_site_repo('app', site)
                    github.get_repo.assert_called_once_with('lanying-ai/seenical-gitbook')
                    if brand == 'seenical':
                        lookup.assert_not_called()
                    else:
                        lookup.assert_called_once_with('org/growai-gitbook-7-31', 'token')
                    github.reset_mock()
                    site['github_hosting_url'] = 'https://github.com/org/existing'
                    self.assertIs(site, grow.maybe_init_github_site_repo('app', site))
                    github.get_repo.assert_not_called()

    @mock.patch.dict('os.environ', SEENICAL_GITHUB_HOSTING_ORG='new-org', SEENICAL_GITHUB_HOSTING_TOKEN='second')
    def test_reactivating_growai_hosting_keeps_original_repository_and_layout(self):
        grow = self.module
        url = 'https://github.com/org/growai-gitbook-8-31'
        site = dict(github_hosting='off', github_url='https://github.com/self/site',
                    github_hosting_url=url, site_template='growai', language='en')
        with mock.patch.object(grow, 'Github') as client, \
                mock.patch.object(grow, 'writable_repository_fields', return_value={'github_url': url}) as write:
            updates = grow.prepare_hosted_repository(site)
            write.assert_called_once_with(url, 'token')
            client.assert_not_called()
        self.assertEqual(url, updates['github_hosting_url'])
        self.assertNotIn('template_initialization', updates)
        self.assertNotIn('site_template', updates)
        self.assertNotIn('site_language_seed_pending', updates)
        self.assertNotIn('book_sync_state', updates)

    def test_legacy_hosting_does_not_replace_an_existing_or_unconfirmed_binding(self):
        grow = self.module
        site = dict(site_id='42', create_time=31, github_hosting='on')
        with mock.patch.object(grow, 'github_repository_info') as lookup, \
                mock.patch.object(grow, 'Github') as client:
            bound = dict(site, github_url='https://github.com/org/existing')
            self.assertIs(bound, grow.maybe_init_github_site_repo('app', bound))
            lookup.assert_not_called()
            lookup.return_value = {'id': 19}
            with self.assertRaisesRegex(ValueError, '核对绑定'):
                grow.maybe_init_github_site_repo('app', site)
            lookup.side_effect = ValueError('unavailable')
            with self.assertRaisesRegex(ValueError, 'unavailable'):
                grow.maybe_init_github_site_repo('app', site)
            client.assert_not_called()

    def test_failed_template_retries_the_saved_site_in_background(self):
        grow = self.module
        settings = mock.Mock(app_id='app', github_hosting='on', language='zh-hans')
        settings.name = 'Docs'
        settings.to_hmset_fields.return_value = {'name': 'Docs'}
        site = {'app_id': 'app', 'site_id': 7, 'name': 'Docs', 'github_hosting': 'on',
                'site_template': 'seenical', 'template_initialization': 'failed'}
        redis = mock.MagicMock()
        redis.get.return_value = None
        redis.transaction.side_effect = lambda reserve, *_args, **_kwargs: reserve(redis)
        pipe = redis.pipeline.return_value.__enter__.return_value
        pipe.hmset.side_effect = lambda _key, values: site.update(values)
        redis.hmset.side_effect = lambda _key, values: site.update(values)
        pending = {'result': 'ok', 'data': {'site_id': 7, 'status': 'initializing'}}
        with mock.patch.object(grow, 'get_site', return_value=site), \
                mock.patch.object(grow, 'get_site_list', return_value={'data': {'list': [site]}}), \
                mock.patch.object(grow, 'check_site_num_limit') as quota, \
                mock.patch.object(grow, 'generate_site_id') as allocate, \
                mock.patch.object(grow.lanying_redis, 'get_redis_connection', return_value=redis), \
                mock.patch.object(grow, 'initialize_new_site', side_effect=[site, {**site, 'github_hosting_url': 'url'}]) as init, \
                mock.patch.object(grow, 'sync_to_github', return_value={'result': 'ok'}), \
                mock.patch.object(grow, 'executor') as executor:
            self.assertEqual(pending, grow.create_site(settings, 'seenical'))
            self.assertEqual(pending, grow.retry_site_initialization('app', 7))
            executor.submit.assert_called_once_with(grow.initialize_seenical_site, 'app', 7)
            init.assert_not_called()

            initialize, *args = executor.submit.call_args.args
            failed = initialize(*args)
            self.assertEqual('error', failed['result'])
            self.assertIn('Site 7', failed['message'])
            self.assertEqual('failed', site['template_initialization'])

            self.assertEqual(pending, grow.retry_site_initialization('app', 7))
            self.assertEqual(2, executor.submit.call_count)
            ready = initialize(*args)
            self.assertEqual({'site_id': 7, 'status': 'ready'}, ready['data'])
            redis.hdel.assert_called_once_with(grow.get_site_key('app', 7), 'template_initialization', 'site_initialization_until')
            quota.assert_not_called()
            allocate.assert_not_called()

    def test_seenical_create_returns_before_initialization_and_reuses_site(self):
        grow = self.module
        for language in ('zh-hans', 'en', 'zh-hant', 'ja'):
            with self.subTest(language=language):
                settings = mock.Mock(app_id='app', github_hosting='on', language=language)
                settings.name = 'Docs'
                settings.to_hmset_fields.return_value = {'name': 'Docs', 'language': language}
                redis = mock.MagicMock()
                values = {}
                redis.get.side_effect = values.get
                redis.set.side_effect = lambda key, value, **_kwargs: values.update({key: value})
                redis.hexists.return_value = True
                redis.transaction.side_effect = lambda reserve, *_args, **_kwargs: reserve(redis)
                site = {
                    'site_template': 'seenical', 'github_hosting': 'on',
                    'template_initialization': 'pending',
                    'site_initialization_until': int(grow.time.time()) + 1200,
                }
                pending = {'result': 'ok', 'data': {'site_id': 7, 'status': 'initializing'}}
                ready = {'result': 'ok', 'data': {'site_id': 7, 'status': 'ready'}}
                with mock.patch.object(grow.lanying_redis, 'get_redis_connection', return_value=redis), \
                        mock.patch.object(grow, 'get_site_list', return_value={'data': {'list': []}}), \
                        mock.patch.object(grow, 'get_site', return_value=site), \
                        mock.patch.object(grow, 'check_site_setting', return_value={'result': 'ok'}), \
                        mock.patch.object(grow, 'check_site_num_limit', return_value={'result': 'ok'}), \
                        mock.patch.object(grow, 'generate_site_id', return_value=7) as allocate, \
                        mock.patch.object(grow, 'initialize_seenical_site') as initialize, \
                        mock.patch.object(grow, 'executor') as executor:
                    self.assertEqual(pending, grow.create_site(settings))
                    self.assertEqual(pending, grow.create_site(settings, 'growai'))
                    self.assertEqual(pending, grow.create_site(settings, 'seenical'))
                    record = redis.hmset.call_args.args[1]
                    self.assertEqual('seenical', record['site_template'])
                    self.assertEqual(language != 'zh-hans', record.get('site_language_seed_pending') == 'on')
                    site.pop('template_initialization')
                    site.pop('site_initialization_until')
                    site['github_hosting_url'] = 'https://example.test'
                    self.assertEqual(ready, grow.create_site(settings, 'seenical'))
                allocate.assert_called_once()
                initialize.assert_not_called()
                executor.submit.assert_called_once_with(initialize, 'app', 7)
                redis.rpush.assert_called_once_with(grow.get_site_list_key('app'), 7)

    def test_navigation_readmes_preserve_existing_files_at_the_base_commit(self):
        grow = self.module
        pages = [('docs/wiki/README.md', 'Wiki'), ('docs/wiki/latest/README.md', 'Latest'),
                 ('docs/wiki/20261127/README.md', 'Archive')]
        repo = mock.Mock()
        repo.request.side_effect = [{'type': 'file'}, None, {'type': 'file'}]
        repo.blob.return_value = 'new-page'
        entries = grow.missing_navigation_readmes(repo, 'base', pages)
        self.assertEqual([grow.site_languages.entry(pages[1][0], 'new-page')], entries)
        repo.blob.assert_called_once_with(b'# Latest')
        self.assertEqual([mock.call('GET', 'contents/' + path, params={'ref': 'base'}, missing_ok=True)
                          for path, _ in pages], repo.request.call_args_list)

    def test_navigation_readme_lookup_failure_never_creates_a_replacement(self):
        repo = mock.Mock()
        repo.request.side_effect = ValueError('HTTP 403')
        with self.assertRaisesRegex(ValueError, '403'):
            self.module.missing_navigation_readmes(repo, 'base', [('wiki/README.md', 'Wiki')])
        repo.blob.assert_not_called()

    def test_unfinished_site_blocks_manual_and_auto_publication_without_explicit_language(self):
        grow = self.module
        url = 'https://github.com/org/site'
        site = dict(site_id='7', max_latest_num=5, language='en', site_template='seenical',
                    github_hosting='on', github_url=url, github_hosting_url=url)
        plan = dict(task(), auto_deploy='on', site_id_list=['7'])
        run = dict(status='success', task_id='task', zip_file='result.zip', article_language='zh-hans',
                   auto_publication_target=grow.auto_publication_target(site, plan))
        with mock.patch.object(grow, 'get_task', return_value=plan), \
                mock.patch.object(grow, 'get_task_run', return_value=run), \
                mock.patch.object(grow, 'get_task_site_list', return_value=[site]), \
                mock.patch.object(grow, 'get_site') as latest, \
                mock.patch.object(grow.lanying_redis, 'get_redis_connection', return_value=mock.MagicMock()), \
                mock.patch.object(grow, 'requests') as github:
            for state in (dict(template_initialization='pending'), dict(template_initialization='failed'),
                          dict(site_language_seed_pending='on')):
                latest.return_value = dict(site, **state)
                for auto in (None, '7'):
                    with self.subTest(state=state, auto=auto):
                        result = grow.do_deploy_task_run_internal('app', 'run', False, auto_upgrade_site_id=auto)
                        self.assertIn('not ready for publishing', result['message'])
                        self.assertFalse(result['retry'])
            self.assertFalse(github.mock_calls)
            latest.return_value = dict(site, site_template='growai', language='zh-hans')
            self.assertEqual(latest.return_value, grow.checked_publication_site('app', site, run))

    def test_publish_rejects_reserved_language_directories_before_github_writes(self):
        grow = self.module
        base_repo = 'https://github.com/org/site'
        site = {'site_id': 57, 'language': 'zh-hans', 'max_latest_num': 5,
                'github_hosting': 'on', 'github_url': base_repo, 'github_hosting_url': base_repo}
        layout = grow.site_languages.layout_for(
            'zh-hans', {'default_language': 'en', 'overrides': {'en': {}}}, 'zh-hans')
        run = {'status': 'success', 'task_id': 'task', 'zip_file': 'result.zip',
               'article_language': 'zh-hans'}
        redis = mock.Mock()
        redis.lock.side_effect = lambda *_args, **_kwargs: nullcontext()
        repo = mock.Mock()
        repo.json.return_value = layout
        github = mock.Mock()
        github.get.return_value = mock.Mock(status_code=200)
        github.get.return_value.json.return_value = {'object': {'sha': 'base'}}

        for field, folder, preview in (
                ('target_dir', 'en', None), ('target_summary_dir', 'zh-hans', 'preview')):
            if preview:
                # Same GrowAI site after its legacy layout has been migrated.
                site['site_languages'] = {'default_language': 'en', 'overrides': {'en': {}}}
                repo.json.return_value = None
                repo.read.return_value = json.dumps({
                    **{k: v for k, v in layout.items() if k != 'version'}, 'template': 'seenical',
                    'repository_version': 1}).encode()
            with self.subTest(field=field), \
                    mock.patch.object(grow, 'get_task', return_value={**task(), field: f'/{folder}/articles'}), \
                    mock.patch.object(grow, 'get_task_run', return_value=run), \
                    mock.patch.object(grow, 'get_task_site_list', return_value=[site]), \
                    mock.patch.object(grow, 'get_site', return_value=site), \
                    mock.patch.object(grow.lanying_redis, 'get_redis_connection', return_value=redis), \
                    mock.patch.object(grow.site_languages, 'Repository', return_value=repo), \
                    mock.patch.object(grow, 'requests', github):
                result = grow.do_deploy_task_run_internal('app', 'run', False, preview)
                self.assertEqual('error', result['result'])
                self.assertFalse(result['retry'])
                self.assertIn(f'/{folder}/ is reserved', result['message'])

        github.post.assert_not_called()
        github.patch.assert_not_called()
        repo.commit.assert_not_called()

    def test_ready_preview_cannot_publish_to_a_language_pending_deletion(self):
        grow = self.module
        url = 'https://github.com/org/site'
        site = {'site_id': '58', 'language': 'en', 'legacy_article_language': 'zh-hans',
                'github_hosting': 'on', 'github_url': url, 'github_hosting_url': url}
        preview = {'status': 'ready', 'task_run_id': 'old', 'branch_name': 'preview',
                   'base_commit_sha': 'base', 'preview_commit_sha': 'head'}
        github = mock.Mock()
        redis = mock.Mock()
        redis.lock.side_effect = lambda *_args, **_kwargs: nullcontext()
        context = {'result': 'ok', 'site': site, 'repository': 'org/site', 'api_url': url, 'headers': {}}
        with mock.patch.object(grow, 'get_preview', return_value=preview), \
                mock.patch.object(grow, 'get_preview_github_context', return_value=context), \
                mock.patch.object(grow, 'get_site', return_value=dict(site, site_languages_pending_deletions=['zh-hans'])), \
                mock.patch.object(grow, 'get_task_run', return_value={'task_id': 'task'}), \
                mock.patch.object(grow.conversation_deletion, 'check_run', grow.get_task_run), \
                mock.patch.object(grow, 'get_task', return_value=task()), \
                mock.patch.object(grow, 'update_preview_field'), \
                mock.patch.object(grow.lanying_redis, 'get_redis_connection', return_value=redis), \
                mock.patch.object(grow, 'requests', github):
            for mode in ('branch', 'pull_request'):
                site['commit_type'] = mode
                github.get.side_effect = [mock.Mock(**{'json.return_value': {'object': {'sha': sha}}, 'status_code': 200})
                                          for sha in ('base', 'head')]
                result = grow.preview_publish('app', 'preview')
                self.assertIn('zh-hans is being deleted', result['message'])
                github.patch.assert_not_called()
                github.post.assert_not_called()

    def test_manual_publish_finishes_cleanup_of_an_open_preview_pr(self):
        grow = self.module
        site = {'site_id': '58', 'active_preview_id': 'p1'}
        preview = dict(preview_id='p1', site_id='58', status='pr_open', pr_number=33)
        context = dict(result='ok', api_url='https://api.github.test/repos/org/site', headers={})
        github = mock.Mock()
        github.patch.return_value.status_code = 200
        with mock.patch.object(grow, 'get_preview', return_value=preview), \
                mock.patch.object(grow, 'get_preview_github_context', return_value=context), \
                mock.patch.object(grow, 'requests', github), \
                mock.patch.object(grow.lanying_redis, 'get_redis_connection', return_value=mock.Mock()), \
                mock.patch.object(grow, 'dispatch_clear_preview', return_value={'result': 'ok'}) as clear, \
                mock.patch.object(grow, 'update_site_field') as update_site, \
                mock.patch.object(grow, 'update_preview_field') as update_preview:
            result = grow.discard_site_previews_for_direct_publish('app', site)
        self.assertEqual('ok', result['result'])
        github.patch.assert_called_once_with(context['api_url'] + '/pulls/33', headers={}, json={'state': 'closed'})
        clear.assert_called_once_with(preview)
        update_site.assert_any_call('app', '58', 'active_preview_id', '')
        update_preview.assert_called_once_with('app', 'p1', 'status', 'clearing')

    def test_failed_preview_releases_only_its_own_pending_slot(self):
        grow = self.module
        preview = dict(site_id='58', task_run_id='run', branch_name='preview-58', status='building')
        failed = dict(result='error', retry=False, message='Publication stopped.')
        for current in ('p1', 'replacement'):
            with mock.patch.object(grow, 'get_preview', return_value=preview), \
                    mock.patch.object(grow, 'get_site', return_value={'pending_preview_id': current}), \
                    mock.patch.object(grow.lanying_redis, 'get_redis_connection', return_value=mock.MagicMock()), \
                    mock.patch.object(grow, 'do_deploy_task_run_internal', return_value=failed), \
                    mock.patch.object(grow, 'update_preview_field'), \
                    mock.patch.object(grow, 'update_site_field') as update:
                self.assertEqual(failed, grow.do_preview_task('app', 'p1'))
                if current == 'p1':
                    update.assert_called_once_with('app', '58', 'pending_preview_id', '')
                else:
                    update.assert_not_called()

    def test_rate_limited_preview_releases_pending_slot(self):
        grow = self.module
        preview = dict(site_id='58', task_run_id='run', branch_name='preview-58', status='building')
        limited = grow.hosting.PublicationRateLimited('GitHub API rate limit reached. Please try again later.')
        with mock.patch.object(grow, 'get_preview', return_value=preview), \
                mock.patch.object(grow, 'get_site', return_value={'pending_preview_id': 'p1'}), \
                mock.patch.object(grow.lanying_redis, 'get_redis_connection', return_value=mock.MagicMock()), \
                mock.patch.object(grow, 'do_deploy_task_run_internal', side_effect=limited), \
                mock.patch.object(grow, 'update_preview_field') as save, \
                mock.patch.object(grow, 'update_site_field') as update:
            self.assertEqual(dict(result='error', message=str(limited)), grow.do_preview_task('app', 'p1'))
            update.assert_called_once_with('app', '58', 'pending_preview_id', '')
            save.assert_any_call('app', 'p1', 'status', 'error')

    def test_managed_navigation_respects_shortcuts_comments_and_plain_groups(self):
        shortcut = ('* [Wiki](wiki/README.md)\n  * [Latest](news/latest/README.md) <!-- stable -->\n'
                    '  * [Archive](news/20261201/README.md)\n')
        category = '* [News](news/README.md)\n  * [Latest](news/latest/README.md) <!-- stable -->\n'
        old = '    * [Old](articles/20261201-old.md)\n'
        tail = '* Other\n  * [Pinned](docs/pinned.md)\n'
        summary = self.module.GitBookSummary(shortcut + category + old + tail)
        pages = summary.publish_articles([dict(title='New', link='articles/new.md')], 'news', 'en/news', 'en', 1)
        self.assertEqual([('en/news/20261201/README.md', 'News/20261201')], pages)
        self.assertEqual(shortcut + category + '    * [New](articles/new.md)\n'
                         '  * [20261201](news/20261201/README.md)\n' + old + tail, summary.to_markdown())

    def test_archive_uses_existing_child_under_the_selected_parent(self):
        shortcuts = '* [Help](help.md)\n  * [Link](news/20261201/README.md)\n'
        news = ('* [News](news/README.md)\n  * [Latest](news/latest/README.md)\n'
                '    * [Old](articles/20261201-old.md)\n  * [Saved](news/20261201/README.md) <!-- note -->\n')
        summary = self.module.GitBookSummary(shortcuts + news)
        self.assertEqual(summary.publish_articles([dict(title='New', link='articles/new.md')],
                                                  'news', 'en/news', 'en', 1), [])
        result = summary.to_markdown()
        self.assertTrue(result.startswith(shortcuts + '* [News]'))
        self.assertTrue(result.endswith('<!-- note -->\n    * [Old](articles/20261201-old.md)\n'))

    def test_publish_after_local_section_keeps_blank_lines_headings_and_labels(self):
        title = '    * [Learn [GitBook](https://example.org)](articles/20261201-first.md)'
        tail = '\n\n## Other\n\n* [About](about.md)\n'
        source = '* [News](news/README.md)\n  * [Latest](news/latest/README.md)\n' + title + tail
        summary = self.module.GitBookSummary(source)
        self.assertEqual(source, summary.to_markdown())
        entries = [{'title': 'New [article]', 'link': 'articles/20261202-new.md'}]
        summary.publish_articles(entries, 'news', 'en/news', 'en', 1)
        result = summary.to_markdown()
        self.assertIn(r'* [New \[article\]](articles/20261202-new.md)', result)
        self.assertIn('  * [20261201](news/20261201/README.md)\n' + title, result)
        self.assertTrue(result.endswith('## Other\n\n* [About](about.md)\n'))
        self.assertEqual([], summary.publish_articles(entries, 'news', 'en/news', 'en', 1))
        self.assertEqual(result, summary.to_markdown())

    def test_local_category_indent_and_legacy_links(self):
        source = ('- [Updates](./中文 栏目/README.md)\r\n'
                  '    - [Pinned](articles/pinned.md)\r\n'
                  '<!--\r\n* [Example](articles/new.md)\r\n-->\r\n'
                  '~~~\r\n* [Example](articles/new.md)\r\n~~~\r\n')
        summary = self.module.GitBookSummary(source)
        pages = summary.publish_articles([{'title': 'New', 'link': 'articles/new.md'}],
                                         '中文 栏目', 'en/中文 栏目', 'en', 1)
        self.assertEqual([('en/中文 栏目/latest/README.md', '中文 栏目/latest')], pages)
        result = summary.to_markdown()
        self.assertIn('\r\n    * [Latest](中文 栏目/latest/README.md)', result)
        self.assertTrue(result.endswith(source[source.index('    - [Pinned]'):]))
        self.assertNotIn('[2026', result)
        self.assertNotIn('\n', result.replace('\r\n', ''))

    def test_encoded_latest_and_archive_keep_other_occurrences_and_subtrees(self):
        folder = '中文'
        encoded = self.module.quote(folder)
        item = '    - [Old](articles/20261201-first.md)\n'
        other = '* [Other](docs/README.md)\n  * [Intro](docs/intro.md)\n' + item
        branch = item + '      * [More](articles/more.md)\n'
        source = (other + f'- [News]({encoded}/README.md)\n  - [Latest]({encoded}/latest/README.md)\n'
                  + branch + f'  - [Archive]({encoded}/20261201/README.md)\n')
        summary = self.module.GitBookSummary(source)
        pages = summary.publish_articles([{'title': 'New', 'link': 'articles/new.md'}], folder, folder, 'en', 1)
        self.assertEqual(pages, [])
        result = summary.to_markdown()
        self.assertTrue(result.startswith(other))
        self.assertTrue(result.endswith(branch))
        self.assertEqual(result.count('/latest/README.md'), 1)

    def test_republish_preserves_anchored_custom_entry_in_its_original_place(self):
        source = '* [Custom](<./articles/user%20guide.md#intro>)\n'
        summary = self.module.GitBookSummary(source)
        self.assertEqual(summary.publish_articles([{'title': 'New', 'link': 'articles/user guide.md'}],
                                                  'news', 'news', 'en', 5), [])
        self.assertEqual(summary.to_markdown(), source)

    def test_editor_and_public_lookup_agree_on_gitbook_list_markers_and_titles(self):
        text = ('+ [套餐](articles/plan.md)｜[价格](other.md)\n'
                '1. [FAQ](articles/faq.md#intro)（推荐）\n'
                '* [Price](articles/price.md "What\'s new") <!-- pinned -->\n'
                "2. [About](<articles/about.md> 'Say \"Hi\"')\n"
                r'* [Intro [v2]](articles/intro.md "Say \"Hello\"")' '\n'
                r"1. [News](articles/news.md 'What\'s new') **new** [More](other.md)" '\n')
        summary = self.module.GitBookSummary(text)
        links = {'articles/' + name + '.md' for name in ('plan', 'faq', 'price', 'about', 'intro', 'news')}
        self.assertEqual(links, summary.listed_articles)
        self.assertEqual(links, self.module.GitBookSummary(text, public_only=True).listed_articles)
        self.assertEqual([], summary.publish_articles([dict(link=p) for p in links], 'news', 'news', 'en', 5))
        self.assertEqual(text, summary.to_markdown())

    def test_partial_batch_requires_the_same_article_in_the_previous_submission(self):
        grow = self.module
        redis, repo = mock.Mock(), mock.Mock()
        redis.get.return_value = json.dumps({'source_sha': 'published-commit'})
        kept = ('en/articles/old.md', 'original-blob')
        run = {'publication_receipt': 'receipt'}
        repo.request.return_value = {'type': 'file', 'sha': 'original-blob'}
        self.assertTrue(grow.can_extend_publication(redis, repo, 'org/site', run, kept))
        repo.request.assert_called_once_with('GET', 'contents/en/articles/old.md',
                                             params={'ref': 'published-commit'}, missing_ok=True)
        # An article copied to the new directory after publication is not proof.
        repo.request.return_value = None
        self.assertFalse(grow.can_extend_publication(redis, repo, 'org/site', run, ('en/wiki/old.md', 'original-blob')))
        prior_pr = {'pr_url': 'https://github.com/org/site/pull/7'}
        repo.request.side_effect = [{'merged': True, 'merge_commit_sha': 'merged-commit'},
                                    {'type': 'file', 'sha': 'original-blob'}]
        self.assertTrue(grow.can_extend_publication(redis, repo, 'org/site', prior_pr, kept))
        repo.request.assert_called_with('GET', 'contents/en/articles/old.md',
                                        params={'ref': 'merged-commit'}, missing_ok=True)
        repo.request.reset_mock()
        self.assertFalse(grow.can_extend_publication(redis, repo, 'other/site', prior_pr, kept))
        repo.request.assert_not_called()

    def test_auto_publication_without_ontology_rechecks_the_first_available_site(self):
        grow = self.module
        run = dict(task_id='task', status='success', zip_file='batch.zip', publication_site_id='58')
        site = dict(site_id='58', github_hosting='off', github_token='stub', max_latest_num=5,
                    github_url='https://github.com/org/site')
        plan = dict(task(), site_id_list=['57', 58, '59'], auto_deploy='on', target_dir='/qa')
        sites = {'58': site, '59': dict(site, site_id='59')}
        with mock.patch.object(grow, 'get_task_run', return_value=run), \
                mock.patch.object(grow, 'get_task', return_value=plan), \
                mock.patch.object(grow, 'get_site', side_effect=lambda app, sid: sites.get(str(sid))), \
                mock.patch.object(grow.lanying_redis, 'get_redis_connection', return_value=mock.MagicMock()) as db, \
                mock.patch.object(grow, 'requests') as github, mock.patch('lanying_background_usage.github_quota'):
            github.get.return_value = mock.Mock(status_code=429, headers={'Retry-After': '300'})
            with self.assertRaises(grow.hosting.PublicationRateLimited):
                grow.do_deploy_task_run_internal('app', 'run', True, auto_upgrade_site_id='58')
            # The first worker seeing a legacy queue item records the verified destination.
            key, field, value = db.return_value.hset.call_args.args
            self.assertEqual((key, field), (grow.get_task_run_key('app', 'run'), 'auto_publication_target'))
            run[field] = json.loads(value)
            self.assertEqual(run[field][-2:], ['/qa', '/qa'])
            for retry in (False, True):
                for obj, change in [(plan, dict(auto_deploy='off')), (plan, dict(site_id_list=[])),
                                    (plan, dict(site_id_list=['59', '58'])),
                                    (plan, dict(target_dir='/pricing')), (plan, dict(target_summary_dir='/wiki')),
                                    (site, dict(github_url='https://github.com/org/other')),
                                    (site, dict(github_base_branch='release')), (site, dict(github_base_dir='/kb')),
                                    (site, dict(commit_type='pull_request'))]:
                    with self.subTest(retry=retry, change=change), mock.patch.dict(obj, change):
                        result = grow.do_deploy_task_run_internal('app', 'run', True,
                                                                 auto_upgrade_site_id='58', is_retry=retry)
                        self.assertFalse(result['retry'])
                        self.assertIn('settings changed', result['message'])
            github.get.assert_called_once()
            github.post.assert_not_called()
            github.patch.assert_not_called()
            # The unavailable first binding is still skipped. Manual retries remain independent.
            with mock.patch.dict(plan, target_summary_dir='/qa'), self.assertRaises(grow.hosting.PublicationRateLimited):
                grow.do_deploy_task_run_internal('app', 'run', True, auto_upgrade_site_id='58', is_retry=True)
            with mock.patch.dict(plan, auto_deploy='off'), self.assertRaises(grow.hosting.PublicationRateLimited):
                grow.do_deploy_task_run_internal('app', 'run', True, is_retry=True)
            self.assertEqual(github.get.call_count, 3)

    def test_article_publication_keeps_template_patch_on_the_selected_branch(self):
        grow = self.module
        url = 'https://github.com/org/site'
        site = {'site_id': 58, 'language': 'zh-hans', 'max_latest_num': 5, 'site_template': 'seenical',
                'github_hosting': 'on', 'github_url': url, 'github_hosting_url': url}
        site['site_ready_languages'] = ['zh-hans', 'en']
        run = {'status': 'success', 'task_id': 'task', 'zip_file': 'result.zip',
               'article_language': 'zh-hans', 'publish_language': 'en'}
        redis = mock.MagicMock()
        redis.lock.side_effect = lambda *args, **kwargs: nullcontext()
        repo = mock.Mock()
        repo.create_commit.return_value = ('patch', 'patch-tree')
        repo.request.return_value = None  # target navigation pages do not exist yet
        layout = grow.site_languages.layout_for('zh-hans', {'default_language': 'zh-hans', 'overrides': {'en': {}}}, 'zh-hans')
        repo.json.return_value = None
        repo.read.return_value = grow.site_languages.json_bytes({
            'template': 'seenical', 'repository_version': 1, **{k: v for k, v in layout.items() if k != 'version'}})
        github = mock.Mock()
        github.RequestException = RuntimeError
        def response(code, data):
            obj = mock.Mock(status_code=code)
            obj.json.return_value = data
            return obj
        def contents(data):
            return dict(size=len(data), sha=grow.ontology.blob_sha(data), encoding='base64',
                        content=base64.b64encode(data).decode())
        summary_info = contents(b'# Summary\n* [Home](README.md)\n')
        github.get.side_effect = lambda path, **kwargs: response(200,
            summary_info if '/contents/en/SUMMARY.md' in path
            else {'sha': 'base-tree'} if '/git/trees/' in path else {'object': {'sha': 'base'}})
        github.post.return_value = response(201, {'sha': 'tip', 'number': 7, 'html_url': 'pr'})
        github.patch.return_value = response(200, {})
        with tempfile.NamedTemporaryFile(suffix='.zip') as archive, \
                mock.patch.object(grow, 'get_task', return_value=dict(task(), auto_deploy='on')) as read_task, \
                mock.patch.object(grow, 'get_task_run', return_value=run), \
                mock.patch.object(grow, 'get_task_site_list', return_value=[site]), \
                mock.patch.object(grow, 'get_site', return_value=site) as saved_site, \
                mock.patch.object(grow.lanying_redis, 'get_redis_connection', return_value=redis), \
                mock.patch.object(grow, 'track_site_build') as track_build, \
                mock.patch.object(grow.lanying_utils, 'get_temp_filename', return_value=archive.name, create=True), \
                mock.patch.object(grow.lanying_file_storage, 'download', return_value={'result': 'ok'}, create=True), \
                mock.patch.object(grow, 'update_task_run_field'), \
                mock.patch.object(grow.site_languages, 'Repository', return_value=repo), \
                mock.patch.object(grow.site_languages, 'repository_patches') as patches, \
                mock.patch.object(grow, 'requests', github):
            with zipfile.ZipFile(archive.name, 'w') as zipped:
                zipped.writestr('article.md', '# Article')
            # Large Contents responses omit the text. Never publish a replacement from an empty buffer.
            site['commit_type'] = 'branch'
            patches.return_value = {}
            limited = response(403, {})
            limited.headers = {'Retry-After': '123'}
            with mock.patch.object(github, 'get', side_effect=[response(200, {'object': {'sha': 'base'}}), limited]), \
                    mock.patch('lanying_background_usage.github_quota'), \
                    self.assertRaises(grow.hosting.PublicationRateLimited) as caught:
                grow.do_deploy_task_run_internal('app', 'run', True)
            self.assertEqual(caught.exception.retry_after, 123)
            github.post.assert_not_called()
            original_info = summary_info
            large = b'# Summary\n+ [Old](articles/old.md "Original")\n<!--' + b'x' * 1048576 + b'-->\n'
            blob = contents(large)
            summary_info = dict(blob, encoding='none', content='', size=grow.ontology.INDEX_AND_SUMMARY_LIMIT + 1)
            result = grow.do_deploy_task_run_internal('app', 'run', False)
            self.assertFalse(result['retry'])
            repo.request.assert_not_called()
            summary_info = dict(blob, encoding='none', content='')
            repo.request.return_value = contents(b'!' + large[1:])  # Right length, wrong SHA.
            result = grow.do_deploy_task_run_internal('app', 'run', False)
            self.assertEqual('error', result['result'])
            github.post.assert_not_called()
            github.patch.assert_not_called()
            blob_path = 'git/blobs/' + blob['sha']
            repo.request.side_effect = lambda method, path, **kwargs: blob if path == blob_path else None
            self.assertEqual('ok', grow.do_deploy_task_run_internal('app', 'run', False)['result'])
            repo.request.assert_any_call('GET', blob_path)
            updated = [base64.b64decode(c.kwargs['json']['content']) for c in github.post.call_args_list
                       if c.args[0].endswith('/git/blobs')][-1]
            self.assertTrue(updated.startswith(large))
            self.assertIn(b'articles/article.md', updated)
            # Include the new navigation lines when checking the UTF-8 byte limit.
            limit = grow.ontology.INDEX_AND_SUMMARY_LIMIT
            for extra in (0, 1):
                padding = b'x' * (limit - len(updated) + extra - len('旧'.encode()))
                blob = contents(large.replace(b'<!--', b'<!--' + '旧'.encode() + padding))
                summary_info = dict(blob, encoding='none', content='')
                blob_path = 'git/blobs/' + blob['sha']
                github.reset_mock()
                result = grow.do_deploy_task_run_internal('app', 'run', False)
                if extra:
                    self.assertEqual('error', result['result'])
                    self.assertFalse(result['retry'])
                    self.assertIn('4 MiB', result['message'])
                    github.patch.assert_not_called()
                    self.assertFalse(any(c.args[0].endswith('/git/commits') for c in github.post.call_args_list))
                else:
                    self.assertEqual('ok', result['result'])
                    github.patch.assert_called_once()
            summary_info = original_info
            repo.request.side_effect = None
            repo.request.return_value = None
            for mode, preview, pending in [('branch', None, True), ('pull_request', None, True),
                                           ('branch', 'preview-58', True), ('branch', None, False)]:
                site['commit_type'] = mode
                patches.return_value = {'book.json': grow.site_languages.entry('book.json', 'config')} if pending else {}
                repo.create_commit.reset_mock()
                track_build.reset_mock()
                github.reset_mock()
                result = grow.do_deploy_task_run_internal('app', 'run', False, preview)
                self.assertEqual('ok', result['result'])
                patches.assert_called_with(repo, 'base', 'master', site, layout, 'seenical.json', mock.ANY,
                                           root_tree={'sha': 'base-tree'})
                if mode == 'pull_request' and not preview:
                    pipe = redis.pipeline.return_value.__enter__.return_value
                    pipe.sadd.assert_called_once_with(grow.PENDING_PUBLICATION_PRS,
                                                      json.dumps(['app', '58', result['data']['pr_url']]))
                    pipe.execute.assert_called_once()
                self.assertEqual(bool(not preview and mode == 'branch'), track_build.called)
                self.assertEqual(int(pending), repo.create_commit.call_count)
                posted = {c.args[0].split(url.replace('github.com', 'api.github.com/repos'))[-1]: c.kwargs['json']
                          for c in github.post.call_args_list}
                self.assertEqual(['patch' if pending else 'base'], posted['/git/commits']['parents'])
                self.assertEqual('patch-tree' if pending else 'base-tree', posted['/git/trees']['base_tree'])
                self.assertIn('en/articles/article.md', [item['path'] for item in posted['/git/trees']['tree']])
                branch = result['data']['branch']
                self.assertEqual('base', result['data']['base_commit_sha'])
                self.assertTrue(github.patch.call_args.args[0].endswith('/refs/heads/' + branch))
                if preview or mode == 'pull_request':
                    self.assertNotEqual('master', branch)
                    self.assertEqual('refs/heads/' + branch, posted['/git/refs']['ref'])
                else:
                    self.assertEqual('master', branch)
                self.assertEqual(mode == 'pull_request', '/pulls' in posted)
            self.assertFalse(any(call.args[1] == 'commits' for call in repo.request.call_args_list))
            # A preview, a direct publish and a PR must all compare with the same base.
            for mode, preview in [('branch', None), ('pull_request', None), ('branch', 'preview-58')]:
                github.reset_mock()
                site['commit_type'] = mode
                repo.request.return_value = {'type': 'file', 'sha': 'edited-by-author'}
                result = grow.do_deploy_task_run_internal('app', 'run', False, preview)
                self.assertEqual('error', result['result'])
                self.assertFalse(result['retry'])
                self.assertIn('en/articles/article.md', result['message'])
                repo.request.assert_called_with('GET', 'contents/en/articles/article.md',
                                                params={'ref': 'base'}, missing_ok=True)
                self.assertTrue(all(c.args[0].endswith('/git/blobs') for c in github.post.call_args_list))
                github.patch.assert_not_called()
            with zipfile.ZipFile(archive.name, 'w') as zipped:
                zipped.writestr('first.md', '# New')
                zipped.writestr('article.md', '# Article')
            site.update(active_preview_id='other-preview')
            with mock.patch.object(grow, 'discard_site_previews_for_direct_publish',
                                   return_value={'result': 'ok'}) as discard:
                for responses, message in [
                        ([{'type': 'file', 'sha': 'edited'}], 'changed file'),
                        ([{'type': 'file', 'sha': 'tip'}], 'Restore the unlisted article'),
                        ([None, [{'sha': 'removed'}]], 'moved or deleted')]:
                    for mode, preview, prior in [('branch', None, {'deploy_success_times': '1'}),
                                                 ('branch', None, {'deploy_fail_times': '1'}),
                                                 ('pull_request', None, {'pr_url': 'https://github.com/org/site/pull/7'}),
                                                 ('branch', 'preview-58', {'publication_receipt': 'published'})]:
                        site['commit_type'] = mode
                        repo.request.side_effect = [None, [], *responses]
                        github.reset_mock()
                        with mock.patch.dict(run, prior):
                            result = grow.do_deploy_task_run_internal(
                                'app', 'run', False, preview, replace_previews=['other-preview'] if not preview else None)
                        self.assertFalse(result['retry'])
                        self.assertIn(message, result['message'])
                        self.assertIn('en/articles/article.md', result['message'])
                        self.assertTrue(all(c.args[0].endswith('/git/blobs') for c in github.post.call_args_list))
                        if message == 'moved or deleted':
                            repo.request.assert_called_with('GET', 'commits', params={
                                'sha': 'base', 'path': 'en/articles/article.md', 'per_page': 1})
                        github.patch.assert_not_called()
                        discard.assert_not_called()
                site['commit_type'] = 'branch'
                # On the last Celery retry Redis may still have neither receipt nor failure count.
                repo.request.side_effect = [None, [], None, [{'sha': 'removed'}]]
                result = grow.do_deploy_task_run('app', 'run', False, is_retry=True)
                self.assertFalse(result['retry'])
                self.assertIn('moved or deleted', result['message'])
                github.patch.assert_not_called()
                # A failed first attempt is still allowed to add genuinely new articles.
                repo.request.side_effect = lambda method, path, **kwargs: [] if path == 'commits' else None
                for prior, is_retry in [({'deploy_fail_times': '1'}, False), ({}, True)]:
                    with mock.patch.dict(run, prior):
                        result = grow.do_deploy_task_run('app', 'run', False, is_retry=is_retry)
                    self.assertEqual('ok', result['result'])
                    github.patch.assert_called_once()
                    github.reset_mock()
                run.update(pr_url='https://github.com/org/site/pull/7', deploy_success_times='1')
                repo.request.side_effect = [None, ValueError('History unavailable')]
                result = grow.do_deploy_task_run_internal('app', 'run', False, replace_previews=['other-preview'])
                self.assertEqual('error', result['result'])
                self.assertEqual('History unavailable', result['message'])
                github.patch.assert_not_called()
                discard.assert_not_called()
                # A new directory has no path history, even for articles removed from the original one.
                def changed_directory(method, path, **kwargs):
                    if path == 'commits':
                        self.assertTrue(kwargs['params']['path'].startswith('en/wiki/'))
                        return []
                    if path == 'pulls/7':
                        return {'merged': True, 'merge_commit_sha': 'merged-commit'}
                    if path == 'pulls/8':
                        return {'merged': False, 'state': 'closed', 'head': {'sha': 'second-head'}}
                    return None

                repo.request.side_effect = changed_directory
                with mock.patch.dict(read_task.return_value, target_dir='wiki'):
                    # PR 7 was merged, then PR 8 was closed. The run only keeps the last PR.
                    repeated = {'pr_url': 'https://github.com/org/site/pull/8', 'deploy_success_times': '2'}
                    for mode, preview, queued, prior in [
                            ('branch', None, None, repeated),
                            ('pull_request', None, None, repeated),
                            ('branch', 'preview-58', None, repeated),
                            ('branch', None, None, {'publication_receipt': 'receipt'}),
                            ('branch', 'preview-58', None, {'deploy_success_times': '1'}),
                            ('pull_request', None, None, {'pr_url': run['pr_url']}),
                            ('branch', None, '58', {'publication_receipt': 'receipt'})]:
                        site['commit_type'] = mode
                        github.reset_mock()
                        with mock.patch.object(grow, 'get_task_run', return_value={
                                **run, 'pr_url': '', 'deploy_success_times': '0', **prior}):
                            result = grow.do_deploy_task_run_internal(
                                'app', 'run', False, preview, auto_upgrade_site_id=queued,
                                replace_previews=['other-preview'] if not preview and not queued else None)
                        self.assertEqual('error', result['result'])
                        self.assertFalse(result['retry'])
                        self.assertIn('original article directory', result['message'])
                        self.assertTrue(all(c.args[0].endswith('/git/blobs') for c in github.post.call_args_list))
                        github.patch.assert_not_called()
                        discard.assert_not_called()
                    # Fresh LOOP batches can still use the new directory.
                    repo.request.reset_mock()
                    with mock.patch.dict(run, pr_url='', deploy_success_times='0'):
                        result = grow.do_deploy_task_run_internal('app', 'run', False, auto_upgrade_site_id='58')
                    self.assertEqual('ok', result['result'])
                    self.assertFalse(any(c.args[1] == 'commits' for c in repo.request.call_args_list))
                    self.assertTrue(any('en/wiki/first.md' == entry['path'] for c in github.post.call_args_list
                                        if c.args[0].endswith('/git/trees') for entry in c.kwargs['json']['tree']))
                # Repeated unmerged submissions can still retry the same batch in its original directory.
                def retry_in_place(method, path, **kwargs):
                    if path == 'pulls/8':
                        return {'merged': False, 'state': 'closed', 'head': {'sha': 'second-head'}}
                    if path == 'commits':
                        return []
                    if kwargs['params']['ref'] == 'second-head' and path.startswith('contents/en/articles/'):
                        return {'type': 'file', 'sha': 'tip'}
                    return None

                repo.request.side_effect = retry_in_place
                with mock.patch.dict(run, repeated):
                    result = grow.do_deploy_task_run_internal('app', 'run', False)
                    self.assertEqual('ok', result['result'])
                    repo.request.assert_any_call('GET', 'contents/en/articles/first.md',
                                                 params={'ref': 'second-head'}, missing_ok=True)
                # A successful PR submission alone does not mean its files reached the base branch.
                def unmerged(method, path, **kwargs):
                    if path == 'pulls/7':
                        return {'merged': False}
                    return [] if path == 'commits' else None
                repo.request.side_effect = unmerged
                for expected in (None, ['superseded'], ['other-preview']):
                    result = grow.do_deploy_task_run_internal('app', 'run', False, replace_previews=expected)
                    self.assertEqual('ok', result['result'])
                    self.assertEqual(expected == ['other-preview'], discard.called)
                discard.assert_called_once_with('app', site)
            del site['active_preview_id'], run['pr_url'], run['deploy_success_times']
            with zipfile.ZipFile(archive.name, 'w') as zipped:
                zipped.writestr('article.md', '# Article')
            repo.request.side_effect = None
            repo.request.return_value = {'type': 'file', 'sha': 'tip'}
            original = ('# Summary\n* [Home](README.md)\n'
                        '  1. [Custom](articles/article.md#section "Say \\"Hi\\"")：推荐｜[More](other.md)\n').encode()
            summary_info = contents(original)
            github.reset_mock()
            self.assertEqual('ok', grow.do_deploy_task_run_internal('app', 'run', False)['result'])
            blobs = [base64.b64decode(call.kwargs['json']['content']) for call in github.post.call_args_list
                     if call.args[0].endswith('/git/blobs')]
            self.assertEqual(original, blobs[-1])
            summary_info = original_info
            repo.request.return_value = None
            # Language-less batches keep their original language even after the primary changes.
            site.update(language='zh-hans', legacy_article_language='en')
            del run['article_language'], run['publish_language']
            result = grow.do_deploy_task_run_internal('app', 'run', False)
            self.assertEqual('ok', result['result'])
            entries = next(c.kwargs['json']['tree'] for c in reversed(github.post.call_args_list)
                           if c.args[0].endswith('/git/trees'))
            self.assertIn('en/articles/article.md', [item['path'] for item in entries])
            pending = dict(site, site_languages_pending_deletions=['en'])
            removed = dict(site, site_languages_enabled='on',
                           site_languages={'default_language': 'zh-hans', 'overrides': {}})
            for latest, message in [(pending, 'being deleted'), (removed, 'not enabled')]:
                saved_site.return_value = latest
                for queued in (None, '58'):
                    github.reset_mock()
                    result = grow.do_deploy_task_run_internal('app', 'run', False, auto_upgrade_site_id=queued)
                    self.assertIn(message, result['message'])
                    self.assertFalse(result['retry'])
                    github.post.assert_not_called()
                    github.patch.assert_not_called()
            # A deletion saved during article preparation must also block the branch update.
            saved_site.side_effect = [site, pending]
            result = grow.do_deploy_task_run_internal('app', 'run', False)
            self.assertIn('being deleted', result['message'])
            github.patch.assert_not_called()
            saved_site.side_effect = None
            saved_site.return_value = site
            # An automatic LOOP publish must still target the same directory at ref update.
            plan = dict(read_task.return_value, site_id_list=['58'])
            # A retry can also lose permission during preparation on a site with no ontology.
            with mock.patch.dict(site, github_hosting='off', github_token='stub'), \
                    mock.patch.dict(run, publish_language='en', publication_site_id='58'):
                run['auto_publication_target'] = grow.auto_publication_target(site, plan)
                with mock.patch.object(grow, 'get_task_site_list', side_effect=[[site], [dict(site, commit_type='pull_request')]]):
                    github.reset_mock()
                    result = grow.do_deploy_task_run_internal('app', 'run', True, auto_upgrade_site_id='58')
                    self.assertIn('settings changed', result['message'])
                    self.assertFalse(result['retry'])
                    github.patch.assert_not_called()
                for change in [dict(auto_deploy='off'), dict(target_dir='/pricing'), dict(target_summary_dir='/wiki')]:
                    read_task.side_effect = [plan, dict(plan, **change)]
                    github.reset_mock()
                    result = grow.do_deploy_task_run_internal('app', 'run', True, auto_upgrade_site_id='58', is_retry=True)
                    self.assertFalse(result['retry'])
                    self.assertIn('settings changed', result['message'])
                    github.patch.assert_not_called()
                read_task.side_effect = [plan, plan]
                result = grow.do_deploy_task_run_internal('app', 'run', True, auto_upgrade_site_id='58', is_retry=True)
                self.assertEqual('ok', result['result'])
                github.patch.assert_called_once()
                read_task.side_effect = None
            target = grow.ontology_target(site, plan)
            snapshot = json.dumps({'ontology_source': {'target': target}})
            with mock.patch.dict(site, type='gitbook'), mock.patch.dict(run, material_input_snapshot=snapshot):
                read_task.side_effect = [plan, dict(plan, target_dir='/elsewhere')]
                github.reset_mock()
                result = grow.do_deploy_task_run_internal('app', 'run', False, auto_upgrade_site_id='58')
                self.assertIn('settings changed', result['message'])
                self.assertTrue(any(c.args[0].endswith('/git/commits') for c in github.post.call_args_list))
                github.patch.assert_not_called()
                read_task.side_effect = [plan, plan]
                result = grow.do_deploy_task_run_internal('app', 'run', False, auto_upgrade_site_id='58')
                self.assertEqual('ok', result['result'])
                github.patch.assert_called_once()
                read_task.side_effect = None
            run['article_language'] = 'en'
            del site['legacy_article_language']
            site['seenical_template_requested'] = 'on'  # Obsolete site-wide flag must be ignored.
            # Publishing an adoption preview must remember the real production head for promotion.
            repo.has_open_upgrade.return_value = False
            patches.return_value = {}
            # A migration PR with a lost response has no saved URL or branch yet.
            github.reset_mock()
            run.update(auto_publish_site_ids=['58'], auto_upgrade_site_ids=['58'])
            pending_pr = dict(head=dict(ref='seenical-language-upgrade-123456abcdef', repo={'full_name': 'org/site'}))
            with mock.patch.object(grow.site_languages, 'read_site_layout', return_value=(None, '', {})), \
                    mock.patch.object(repo, 'json', return_value={'plugins': ['lanying-grow-ai']}), \
                    mock.patch.object(repo, 'request', return_value=[pending_pr]):
                for options in ({'adopt_seenical': True}, {'auto_upgrade_site_id': '58'}):
                    result = grow.do_deploy_task_run_internal('app', 'run', False, **options)
                    self.assertIn('pending language upgrade', result['message'])
                    self.assertFalse(result['retry'])
                github.post.assert_not_called()
                github.patch.assert_not_called()
            with mock.patch.object(grow.site_languages, 'needs_growai_adoption', return_value=True), \
                    mock.patch.object(grow.site_languages, 'adopt_growai_repository', return_value='adopted') as adopt:
                grow.do_deploy_task_run_internal('app', 'run', False)
                adopt.assert_not_called()
                patches.return_value = {'book.json': grow.site_languages.entry('book.json', 'updated plugin')}
                for initial, queued, source, enabled, patch_expected, adopt_expected in [
                        ('58', '58', 'seenical', 'on', True, True),
                        ('58', '58', 'legacy', 'on', True, False),
                        ('57', '58', 'seenical', 'on', False, False)]:  # site changed during generation
                    patches.reset_mock()
                    repo.create_commit.reset_mock()
                    read_task.return_value['auto_deploy'] = enabled
                    run.update(auto_publish_site_ids=[initial], auto_upgrade_site_ids=[initial] if source == 'seenical' else [])
                    result = grow.do_deploy_task_run_internal('app', 'run', False, auto_upgrade_site_id=queued)
                    self.assertEqual('ok', result['result'])
                    self.assertEqual(patch_expected, patches.called)
                    self.assertEqual(patch_expected, repo.create_commit.called)
                    self.assertEqual(adopt_expected, adopt.called)
                    adopt.reset_mock()
                for queued, enabled in [('57', 'on'), ('58', 'off')]:
                    github.reset_mock()
                    github.get.reset_mock()
                    with mock.patch.dict(read_task.return_value, auto_deploy=enabled):
                        result = grow.do_deploy_task_run_internal('app', 'run', False, auto_upgrade_site_id=queued)
                    self.assertFalse(result['retry'])
                    self.assertIn('settings changed', result['message'])
                    github.get.assert_not_called()
                    github.patch.assert_not_called()
                patches.return_value = {}
                result = grow.do_deploy_task_run_internal('app', 'run', False, 'preview-adopt', adopt_seenical=True)
                adopt.assert_called_once()
                self.assertEqual('ok', result['result'])
                self.assertEqual('base', result['data']['base_commit_sha'])
                article = next(c.kwargs['json'] for c in reversed(github.post.call_args_list)
                               if c.args[0].endswith('/git/commits'))
                self.assertEqual(['adopted'], article['parents'])
            github.reset_mock()
            patches.side_effect = ValueError('repository read failed')
            result = grow.do_deploy_task_run_internal('app', 'run', False, 'preview-58')
            self.assertEqual('error', result['result'])
            github.patch.assert_not_called()
            self.assertFalse(any(c.args[0].endswith('/git/refs') for c in github.post.call_args_list))

    def test_repository_manifest_is_checked_only_for_owned_seenical_sites(self):
        grow = self.module
        url = 'https://github.com/org/site'
        site = {'app_id': 'app', 'site_id': 7, 'language': 'zh-hans', 'site_template': 'seenical',
                'github_hosting': 'on', 'github_url': url, 'github_hosting_url': url}
        repo = mock.Mock()
        repo.request.return_value = {'object': {'sha': 'base'}}
        repo.json.return_value = grow.site_languages.layout_for('zh-hans', {'default_language': 'zh-hans', 'overrides': {}})
        repo.read.return_value = None
        redis = mock.Mock()
        redis.lock.side_effect = lambda *_args, **_kwargs: nullcontext()
        with mock.patch.object(grow.lanying_redis, 'get_redis_connection', return_value=redis), \
                mock.patch.object(grow, 'managed_site_repository', return_value=(repo, 'org', 'site')), \
                mock.patch.object(grow.site_languages, 'sync', return_value='') as sync:
            for changes, eligible in (({}, True), ({'site_template': 'growai'}, False),
                                      ({'site_template': 'growai', 'site_languages': {'overrides': {'en': {}}}}, True),
                                      ({'github_hosting': 'off'}, False), ({'github_base_dir': '/docs'}, False),
                                      ({'github_url': 'https://github.com/org/other'}, False)):
                with self.subTest(changes=changes):
                    repo.read.reset_mock()
                    grow.sync_hosted_languages({}, {**site, **changes})
                    if eligible:
                        repo.read.assert_called_once_with('seenical.json', 'base', optional=True)
                        self.assertEqual({}, sync.call_args.kwargs['manifest'])
                    else:
                        repo.read.assert_not_called()
                        self.assertIsNone(sync.call_args.kwargs['manifest'])

            sync.reset_mock()
            repo.read.return_value = b'{"template": "seenical", "repository_version": 99}'
            with self.assertRaisesRegex(ValueError, 'newer Connector'):
                grow.sync_hosted_languages({}, site)
            repo.read.return_value = b'{"template": "seenical", "repository_version": 1}'
            repo.json.return_value = None
            with self.assertRaisesRegex(grow.site_languages.SiteLayoutError, r'seenical\.json: languages'):
                grow.sync_hosted_languages({}, site, allow_upgrade=True)
            sync.assert_not_called()
            repo.blob.assert_not_called()
            repo.commit.assert_not_called()

    def test_initializing_site_waits_for_github_ref_before_syncing(self):
        grow = self.module
        languages = grow.site_languages
        site = {'app_id': 'app', 'site_id': 57, 'language': 'zh-hans', 'site_template': 'seenical',
                'template_initialization': 'pending'}
        layout = languages.layout_for('zh-hans', {'default_language': 'zh-hans', 'overrides': {}})
        repo = languages.Repository('https://api.github.test/repos/org/site', {})
        redis = mock.Mock()
        redis.lock.side_effect = lambda *_args, **_kwargs: nullcontext()
        waiting = mock.Mock(status_code=409, ok=False)
        missing = mock.Mock(status_code=404, ok=False)
        ready = mock.Mock(status_code=200, ok=True)
        ready.json.return_value = {'object': {'sha': 'base'}}

        with mock.patch.object(grow.lanying_redis, 'get_redis_connection', return_value=redis), \
                mock.patch.object(grow, 'get_site', return_value=site), \
                mock.patch.object(grow, 'managed_site_repository', return_value=(repo, 'org', 'site')), \
                mock.patch.object(languages.requests, 'request', side_effect=[waiting, missing, ready], create=True) as request, \
                mock.patch.object(languages.time, 'sleep') as sleep, \
                mock.patch.object(repo, 'json', return_value=layout), \
                mock.patch.object(languages, 'sync', return_value='') as sync:
            result = grow.sync_hosted_languages({}, site, background=True)

        ref_request = mock.call('GET', 'https://api.github.test/repos/org/site/git/ref/heads/master',
                                headers={}, timeout=25)
        self.assertEqual([ref_request] * 3, request.call_args_list)
        self.assertEqual([mock.call(1), mock.call(2)], sleep.call_args_list)
        sync.assert_called_once()
        self.assertEqual('base', sync.call_args.args[3])
        self.assertEqual({'upgrade_url': ''}, result)

    def test_branch_upgrade_commits_to_the_configured_branch(self):
        grow = self.module
        languages = grow.site_languages
        old = {'app_id': 'app', 'site_id': 55, 'language': 'zh-hans', 'github_base_branch': 'release',
               'name': 'Docs', 'commit_type': 'branch'}
        site = {**old, 'site_languages': {'default_language': 'zh-hans', 'overrides': {'en': {}}}}
        repo = mock.Mock()
        repo.request.side_effect = flat_site_request
        repo.read.return_value = None
        book = {'pluginsConfig': {'lanying-grow-ai': {}, 'edit-link': {'base': 'github'}}}
        repo.json.side_effect = lambda path, *_a, **_kw: book if path == 'book.json' else None
        repo.commit.return_value = ''
        redis = book_sync_redis(site)
        redis.lock.return_value = nullcontext()
        redis.hget.return_value = None
        persist = mock.Mock()
        with mock.patch.object(grow.lanying_redis, 'get_redis_connection', return_value=redis), \
                mock.patch.object(grow, 'managed_site_repository', return_value=(repo, 'org', 'site')), \
                mock.patch.object(languages, 'legacy_upgrade_entries', return_value={}) as prepare:
            result = grow.sync_hosted_languages(old, site, allow_upgrade=True, before_publish=persist)
        prepare.assert_called_once_with(repo, 'base', 'zh-hans', 'release')
        persist.assert_called_once_with('', languages.upgrade_digest(site))
        self.assertEqual({'upgrade_url': ''}, result)
        self.assertEqual(('release', ''), repo.commit.call_args.args[2:])
        self.assertEqual('on', redis.hmset.call_args.args[1]['site_languages_enabled'])

    def test_branch_site_reuses_its_existing_open_upgrade_without_git_writes(self):
        grow = self.module
        languages = grow.site_languages
        url = 'https://github.test/org/site/pull/1'
        site = {'app_id': 'app', 'site_id': 55, 'language': 'zh-hans', 'commit_type': 'branch',
                'site_languages': {'default_language': 'zh-hans', 'overrides': {'en': {}}},
                'language_upgrade_url': url}
        repo = mock.Mock()
        repo.request.side_effect = flat_site_request
        repo.json.return_value = None
        repo.read.return_value = None
        repo.upgrade_is_open.return_value = True
        redis = book_sync_redis(site)
        redis.lock.side_effect = lambda *_a, **_kw: nullcontext()
        redis.hget.return_value = json.dumps(languages.book_sync_state(site))
        persist = mock.Mock()
        with mock.patch.object(grow.lanying_redis, 'get_redis_connection', return_value=redis), \
                mock.patch.object(grow, 'managed_site_repository', return_value=(repo, 'org', 'site')), \
                mock.patch.object(languages, 'sync') as sync:
            for name in ('Original', 'Renamed'):
                site['name'] = name
                self.assertEqual({'upgrade_url': url}, grow.sync_hosted_languages(
                    site, site, allow_upgrade=True, before_publish=persist))
                site.update(redis.hmset.call_args.args[1])
            changed = {**site, 'site_languages': {**site['site_languages'], 'default_language': 'en'}}
            with self.assertRaisesRegex(ValueError, 'existing language upgrade'):
                grow.sync_hosted_languages(site, changed, allow_upgrade=True, before_publish=persist)
        self.assertEqual([mock.call('', languages.upgrade_digest(site))] * 2, persist.call_args_list)
        repo.upgrade_is_open.assert_called_with(url)
        sync.assert_not_called()
        repo.commit.assert_not_called()

    def test_renamed_site_reuses_legacy_upgrade_pr_and_checks_its_proposal(self):
        grow = self.module
        url = 'https://github.test/org/site/pull/7'
        site = {'app_id': 'app', 'site_id': 7, 'name': 'New name', 'commit_type': 'pull_request',
                'language': 'zh-hans', 'site_languages': {'default_language': 'en', 'overrides': {'en': {}}},
                'language_upgrade_url': url,
                # Digest from the previous Connector for this proposal under "Original name".
                'language_upgrade_digest': '9a9b82e645ecc2214e9e57d136470100332395f85c0045417d3bf2102c25559a'}
        repo = mock.Mock()
        repo.request.side_effect = flat_site_request
        repo.json.return_value = repo.read.return_value = None
        repo.upgrade_is_open.return_value = True
        redis = book_sync_redis(site)
        redis.lock.side_effect = lambda *_a, **_kw: nullcontext()
        redis.hget.return_value = json.dumps(grow.site_languages.book_sync_state(site))
        with mock.patch.object(grow.lanying_redis, 'get_redis_connection', return_value=redis), \
                mock.patch.object(grow, 'managed_site_repository', return_value=(repo, 'org', 'site')):
            self.assertEqual({'upgrade_url': url}, grow.sync_hosted_languages(site, site, allow_upgrade=True))
            self.assertEqual(grow.site_languages.upgrade_digest(site), redis.hmset.call_args.args[1]['language_upgrade_digest'])
            for field, value in [('collaborator', 'new-owner'), ('site_languages', {**site['site_languages'], 'default_language': 'zh-hans'})]:
                with self.subTest(field=field), self.assertRaisesRegex(ValueError, 'existing language upgrade'):
                    grow.sync_hosted_languages(site, {**site, field: value}, allow_upgrade=True)
            redis.hget.return_value = json.dumps(grow.site_languages.book_sync_state({**site, 'title': 'Different proposal'}))
            with self.assertRaisesRegex(ValueError, 'existing language upgrade'):
                grow.sync_hosted_languages(site, site, allow_upgrade=True)
        repo.commit.assert_not_called()

    def test_closed_upgrade_pr_does_not_mark_canonical_as_synced(self):
        grow = self.module
        languages = grow.site_languages
        old = {'app_id': 'app', 'site_id': 7, 'name': 'Docs', 'language': 'zh-hans',
               'canonical_link': 'https://old.example', 'commit_type': 'pull_request'}
        site = {**old, 'canonical_link': 'https://new.example', 'site_languages': {
            'default_language': 'zh-hans', 'overrides': {'en': {'title': 'Docs'}}}}
        old_state = json.dumps(languages.book_sync_state(old))
        state = {'book_sync_state': old_state}
        redis = book_sync_redis(site)
        redis.lock.side_effect = lambda *_args, **_kw: nullcontext()
        redis.hget.side_effect = lambda _key, field: state.get(field)
        redis.hmset.side_effect = lambda _key, values: state.update(values)
        repo = mock.Mock()
        repo.request.side_effect = flat_site_request
        repo.read.return_value = None
        book = {'pluginsConfig': {'lanying-grow-ai': {'sitemap_hostname': old['canonical_link']},
                'canonical-link': {'baseURL': old['canonical_link']}, 'edit-link': {'base': 'github'}}}
        repo.json.side_effect = lambda path, *_args, **_kw: book if path == 'book.json' else None
        repo.blob.side_effect = lambda data: data
        repo.commit.side_effect = ['https://example.invalid/pull/1', 'https://example.invalid/pull/2']
        repo.upgrade_is_open.return_value = False
        with mock.patch.object(grow.lanying_redis, 'get_redis_connection', return_value=redis), \
                mock.patch.object(grow, 'managed_site_repository', return_value=(repo, 'org', 'site')), \
                mock.patch.object(languages, 'legacy_upgrade_entries', return_value={}):
            grow.sync_hosted_languages(old, site, allow_upgrade=True, before_publish=mock.Mock())
            self.assertEqual(old_state, state['book_sync_state'])
            grow.sync_hosted_languages({**site, **state}, site, allow_upgrade=True, before_publish=mock.Mock())
        heads = [call.args[3] for call in repo.commit.call_args_list]
        self.assertEqual(2, len(set(heads)))
        self.assertTrue(all(head.startswith('seenical-language-upgrade-') for head in heads))
        entries = repo.commit.call_args.args[1]
        plugins = json.loads(entries['book.json']['sha'])['pluginsConfig']
        self.assertEqual(site['canonical_link'], plugins['canonical-link']['baseURL'])
        self.assertEqual(site['canonical_link'], plugins['lanying-grow-ai']['sitemap_hostname'])

    def test_merged_upgrade_keeps_repository_titles_on_name_only_save(self):
        grow = self.module
        languages = grow.site_languages
        old = {'app_id': 'app', 'site_id': 7, 'name': 'Docs', 'language': 'zh-hans', 'title': 'Old'}
        site = {**old, 'title': 'Published', 'site_languages': {
            'default_language': 'zh-hans', 'overrides': {'en': {'title': 'Published English'}}}}
        url = 'https://example.invalid/pull/1'
        site['language_upgrade_url'] = url
        stored = {'book_sync_state': json.dumps(languages.book_sync_state(old)),
                  'language_upgrade_sync_state': json.dumps(languages.book_sync_state(site))}
        redis = book_sync_redis(site)
        redis.lock.side_effect = lambda *_args, **_kw: nullcontext()
        redis.hget.side_effect = lambda _key, field: stored.get(field)
        redis.hmset.side_effect = lambda _key, fields: stored.update(fields)
        repo = mock.Mock()
        repo.request.return_value = {'object': {'sha': 'base'}}
        repo.read.return_value = b'# Home'
        repo.blob.side_effect = lambda data: data
        repo.commit.return_value = ''
        repo.upgrade_is_merged.return_value = True
        books = {'book.json': {'title': 'Manual root title', 'pluginsConfig': {'lanying-grow-ai': {}}},
                 'site-layout.json': languages.layout_for('zh-hans', site['site_languages'], 'zh-hans'),
                 'zh-hans/book.json': {'title': 'Manual Chinese title'},
                 'en/book.json': {'title': 'Manual English title'}}
        repo.json.side_effect = lambda file, *_a, **_kw: books.get(file)
        with mock.patch.object(grow.lanying_redis, 'get_redis_connection', return_value=redis), \
                mock.patch.object(grow, 'managed_site_repository', return_value=(repo, 'org', 'site')):
            grow.sync_hosted_languages(site, {**site, 'name': 'Renamed'})
        repo.upgrade_is_merged.assert_called_once_with(url)
        self.assertEqual({}, repo.commit.call_args.args[1])
        self.assertEqual(languages.book_sync_state(site), json.loads(stored['book_sync_state']))

    def test_late_git_response_cannot_replace_another_books_sync_state(self):
        grow = self.module
        site = dict(app_id='app', site_id='7', type='gitbook', github_url='https://github.com/org/site',
                    language='en', custom_site_url='', site_language_seed_pending='on')
        stored = dict(site)
        redis = book_sync_redis(stored)
        grow.lanying_redis.get_redis_connection = lambda: redis
        grow.get_site = lambda *_: dict(stored)
        grow.site_book_baseline = mock.Mock(return_value={})
        grow.managed_site_repository = mock.Mock(return_value=(mock.Mock(), 'org', 'site'))
        for change in ({'github_url': 'https://github.com/org/other'}, {'github_base_branch': 'next'},
                       {'github_base_dir': '/other'}):
            with self.subTest(change=change), mock.patch.dict(stored), \
                    mock.patch.object(grow.site_languages, 'sync_logo_links', side_effect=lambda *_a, **_kw: stored.update(change)):
                self.assertEqual({'result': 'ok'}, grow.sync_to_github(site, site))
                redis.hmset.assert_not_called()
                redis.hset.assert_not_called()
        with mock.patch.object(grow.site_languages, 'sync_logo_links', side_effect=lambda *_a, **_kw: stored.update(
                agent_tools_revision='2', github_url='https://github.com/Org/Site.git')):
            grow.sync_to_github(site, site)
        redis.hmset.assert_called_once_with(grow.get_site_key('app', '7'), {
            'book_sync_state': json.dumps(grow.site_languages.book_sync_state(site)), 'site_language_seed_pending': 'off'})

    def test_old_console_configures_new_gitbook_directory(self):
        grow = self.module
        old = {'app_id': 'app', 'site_id': 7, 'name': 'Docs', 'language': 'zh-hans',
               'title': 'Published title', 'canonical_link': 'https://current.example',
               'github_hosting': 'off', 'github_url': 'https://github.com/org/site',
               'github_base_dir': '/old', 'github_base_branch': 'master'}
        new = {**old, 'github_base_dir': '/new/', 'hook_sentence_image': 'https://cdn.example/banner.png'}
        previous = grow.site_languages.book_sync_state(old)
        book = {'title': 'Template title', 'pluginsConfig': {'lanying-grow-ai': {},
                'canonical-link': {'baseURL': 'https://template.example'}}}
        read = mock.Mock(status_code=200)
        read.json.return_value = {'sha': 'base', 'content': base64.b64encode(json.dumps(book).encode())}
        with mock.patch.object(grow, 'site_book_baseline', return_value=previous), \
                mock.patch.object(grow.requests, 'get', return_value=read, create=True), \
                mock.patch.object(grow.requests, 'put', return_value=mock.Mock(status_code=200), create=True) as write, \
                mock.patch.object(grow, 'upload_file_to_github', side_effect=[
                    {'result': 'error'}, {'result': 'ok'}]) as upload, \
                mock.patch.object(grow, 'save_book_sync_result') as update:
            failed = grow.sync_to_github(old, new)
            self.assertEqual('error', failed['result'])
            self.assertIn('Save again', failed['message'])
            write.assert_not_called()
            update.assert_not_called()
            # The saved Console directory is already /new; Git still has the old baseline.
            self.assertEqual({'result': 'ok'}, grow.sync_to_github(new, new))
            self.assertEqual(2, upload.call_count)
            update.assert_called_once()
        self.assertTrue(write.call_args.args[0].endswith('/contents/new/book.json'))
        updated = json.loads(base64.b64decode(write.call_args.kwargs['json']['content']))
        self.assertEqual(new['title'], updated['title'])
        self.assertEqual(new['canonical_link'], updated['pluginsConfig']['canonical-link']['baseURL'])
        self.assertEqual('assets/hook-sentence/banner.png', updated['pluginsConfig']['lanying-grow-ai']['hook_sentence_image'])

    def test_site_language_image_accepts_webp_and_preserves_image_checks(self):
        grow = self.module
        cdn = 'https://cdn.example/'
        image = mock.Mock(status_code=200, content=b'image')
        with mock.patch.object(grow.lanying_oss, 'get_cdn_url', return_value=cdn, create=True), \
                mock.patch.object(grow.requests, 'get', return_value=image, create=True) as get:
            with self.assertRaises(ValueError):
                grow.read_site_language_image('https://other.example/banner.webp')
            get.assert_not_called()
            for filename in ('banner.webp', 'banner.WEBP', 'banner.png', 'banner.jpg', 'banner.jpeg'):
                with self.subTest(filename=filename):
                    self.assertEqual((image.content, filename), grow.read_site_language_image(cdn + filename))
            with self.assertRaises(ValueError):
                grow.read_site_language_image(cdn + 'banner.webp.svg')
            image.content = b'x' * (2 * 1024 * 1024 + 1)
            with self.assertRaises(ValueError):
                grow.read_site_language_image(cdn + 'banner.webp')

    def test_hook_image_upload_creates_or_updates_the_target_file(self):
        grow = self.module
        site = {'github_url': 'https://github.com/org/site', 'github_hosting': 'off',
                'github_base_dir': '/new', 'github_base_branch': 'docs'}
        url = 'https://cdn.example/banner.png'
        for lookup_status, upload_status in [(404, 201), (200, 200)]:
            with self.subTest(lookup_status=lookup_status):
                image = mock.Mock(status_code=200, content=b'image')
                existing = mock.Mock(status_code=lookup_status)
                existing.json.return_value = {'sha': 'file-sha'}
                with mock.patch.object(grow.lanying_oss, 'get_cdn_url', return_value='https://cdn.example/', create=True), \
                        mock.patch.object(grow.requests, 'get', side_effect=[image, existing], create=True), \
                        mock.patch.object(grow.requests, 'put', return_value=mock.Mock(status_code=upload_status), create=True) as put:
                    self.assertEqual({'result': 'ok'}, grow.upload_file_to_github(site, url, 'Upload image'))
                self.assertTrue(put.call_args.args[0].endswith('/contents/new/assets/hook-sentence/banner.png'))
                payload = put.call_args.kwargs['json']
                self.assertEqual('docs', payload['branch'])
                self.assertEqual('file-sha' if lookup_status == 200 else None, payload.get('sha'))

    def test_repository_lock_releases_only_its_own_lease_without_lua(self):
        redis = mock.MagicMock()
        pipe = redis.pipeline.return_value.__enter__.return_value
        lock = self.module.SiteRepositoryLock(redis, 'repo-lock', timeout=1200)
        self.assertTrue(lock.acquire())
        pipe.get.return_value = lock.local.token
        lock.release()
        pipe.watch.assert_called_once_with('repo-lock')
        pipe.delete.assert_called_once_with('repo-lock')
        pipe.execute.assert_called_once()
        redis.register_script.return_value.assert_not_called()

        pipe.reset_mock()
        self.assertTrue(lock.acquire())
        pipe.get.return_value = b'new-owner'
        with self.assertRaises(self.module.LockNotOwnedError):
            lock.release()
        pipe.delete.assert_not_called()

    def test_established_language_save_persists_before_enqueuing(self):
        grow = self.module
        original = {'app_id': 'app', 'site_id': '7', 'language': 'zh-hans', 'agent_tools_revision': '4',
                    'github_hosting': 'on', 'github_url': 'https://github.com/org/site',
                    'github_hosting_url': 'https://github.com/org/site',
                    'site_languages_enabled': 'on',
                    'site_languages': {'default_language': 'zh-hans', 'overrides': {'en': {'title': 'English'}}}}
        site_setting = mock.Mock(app_id='app', baidu_token=None, github_hosting='on')
        site_setting.to_hmset_fields.side_effect = lambda: dict(
            github_hosting='on', github_url='', github_token='', github_base_branch='master',
            baidu_token=None, name='Edited name')
        change = {'default_language': 'en', 'overrides': original['site_languages']['overrides']}
        original['name'] = 'Renamed by another administrator'
        for language_payload, seenical in ((change, True), (None, True), (change, False), (None, False)):
            with self.subTest(language_payload=language_payload, seenical=seenical):
                redis = mock.MagicMock()
                pipe = redis.pipeline.return_value.__enter__.return_value
                pipe.hget.side_effect = lambda key, field: b'4' if field == 'agent_tools_revision' else None
                with mock.patch.object(grow, 'check_site_setting', return_value={'result': 'ok'}), \
                        mock.patch.object(grow, 'get_site', return_value=original), \
                        mock.patch.object(grow.lanying_redis, 'get_redis_connection', return_value=redis), \
                        mock.patch.object(grow, 'sync_hosted_languages') as sync, \
                        mock.patch.object(grow, 'enqueue_site_language_sync') as enqueue:
                    def verify_persisted(site):
                        self.assertEqual(5, site['agent_tools_revision'])
                        self.assertEqual(original['name'] if seenical else 'Edited name', site['name'])
                        pipe.execute.assert_called_once()
                    enqueue.side_effect = verify_persisted
                    self.assertEqual('ok', grow.configure_site('7', site_setting, language_payload, adopt_seenical=seenical)['result'])
                    sync.assert_not_called()
                    enqueue.assert_called_once()
                    fields = pipe.hmset.call_args.args[1]
                    if seenical:
                        self.assertNotIn('name', fields)
                    else:
                        self.assertEqual('Edited name', fields['name'])
                    self.assertEqual('queued', fields['site_languages_sync_status'])
                    self.assertEqual('on', fields['site_languages_sync_pending'])
                    if language_payload is None:
                        self.assertNotIn('site_languages', fields)
                    else:
                        self.assertEqual('en', json.loads(fields['site_languages'])['default_language'])

    def test_storage_preflight_authorizes_mirroring_only_for_the_bound_site(self):
        grow = self.module
        site = {'site_name': 'abcdef', 'github_hosting': 'on', 'github_url': 'https://github.com/org/docs',
                'github_hosting_url': 'https://github.com/org/docs'}
        receipt = {'app_id': 'app', 'site_id': '7', 'site_name': 'abcdef'}
        with mock.patch.object(grow, 'get_deploy_code', return_value=receipt), \
                mock.patch.object(grow, 'get_site', return_value=site), \
                mock.patch.object(grow, 'update_site_storage'), \
                mock.patch.object(grow, 'get_service_status', return_value={'product_id': 9805, 'website_storage_limit': 10}):
            platform = grow.make_site_full_url('abcdef')
            self.assertEqual({'success': True, 'cdn_urls': [platform], 'refresh_domains_after_upload': True, 'mirror_path': '/abcdef'},
                             grow.check_deploy('code', 10)['data'])
            receipt['site_name'] = 'abcdeg'
            with mock.patch.object(grow, 'record_deployment_result') as record:
                self.assertEqual('error', grow.check_deploy('code', 10)['result'])
                record.assert_called_once()
            for name, hosting in [('abcdef', 'off'), ('', 'on')]:
                with self.subTest(name=name, hosting=hosting):
                    receipt['site_name'] = name
                    site['github_hosting'] = hosting
                    expected = {'success': True}
                    if name == 'abcdef':
                        expected.update(cdn_urls=[platform], refresh_domains_after_upload=True)
                    self.assertEqual(expected, grow.check_deploy('code', 10)['data'])

    def test_storage_preflight_refreshes_current_online_domains_for_this_site(self):
        grow = self.module
        site = {'app_id': 'app', 'site_id': '7', 'site_name': 'abcdef', 'domain_id': '1',
                'domain_ids': json.dumps(['1', '2', '3', '4']), 'custom_site_url': 'https://kb.example.ai/',
                'github_url': 'https://github.com/org/site'}
        domains = {
            '1': {'state': 'ready', 'domain_name': 'kb.example.ai', 'site_name': 'abcdef'},
            '2': {'state': 'ready', 'cdn_status': 'online', 'domain_name': 'kb.example.cn', 'site_name': 'abcdef'},
            '3': {'state': 'ready', 'cdn_status': 'offline', 'domain_name': 'offline.example'},
            '4': {'state': 'wait_cname', 'domain_name': 'pending.example'},
        }
        receipt = {'app_id': 'app', 'site_id': '7', 'site_name': 'abcdef', 'cdn_url': site['custom_site_url']}
        with mock.patch.object(grow, 'get_deploy_code', return_value=receipt), \
                mock.patch.object(grow, 'get_site', return_value=site), \
                mock.patch.object(grow.lanying_redis, 'redis_hgetall', create=True, return_value=site), \
                mock.patch.object(grow.lanying_redis, 'redis_get', create=True, return_value='abcdef'), \
                mock.patch.object(grow, 'get_custom_domain_info', side_effect=lambda app, sid, did: domains[did]) as read, \
                mock.patch.object(grow, 'update_site_storage'), \
                mock.patch.object(grow, 'get_service_status', return_value={'product_id': 9805, 'website_storage_limit': 10}):
            platform = grow.make_site_full_url('abcdef')
            self.assertEqual([platform, 'https://kb.example.ai/', 'https://kb.example.cn/'],
                             grow.check_deploy('code', 10)['data']['cdn_urls'])
            self.assertEqual([mock.call('app', '7', did) for did in domains], read.call_args_list)
            site['domain_ids'] = '["2"]'
            self.assertEqual([platform, 'https://kb.example.cn/'], grow.check_deploy('code', 10)['data']['cdn_urls'])
            site['domain_ids'] = '["1", "2"]'  # The .ai domain came online during the upload.
            self.assertEqual([platform, 'https://kb.example.ai/', 'https://kb.example.cn/'],
                             grow.check_deploy_refresh_targets('code')['data']['cdn_urls'])
            site['domain_ids'] = '["2"]'
            self.assertTrue(grow.check_deploy_refresh_targets('code', 'https://kb.example.ai/')['data']['removed'])
            self.assertFalse(grow.check_deploy_refresh_targets('code', platform)['data']['removed'])
            domains['2']['cdn_status'] = 'offline'
            self.assertFalse(grow.check_deploy_refresh_targets('code', 'https://kb.example.cn/')['data']['removed'])
            receipt['site_name'] = 'changed'
            self.assertEqual('error', grow.check_deploy_refresh_targets('code', 'https://kb.example.ai/')['result'])
            receipt['site_name'] = 'abcdef'
            del site['domain_ids']  # Legacy sites store their binding in domain_id.
            self.assertEqual([platform, 'https://kb.example.ai/'], grow.check_deploy('code', 10)['data']['cdn_urls'])
            domains['1']['site_name'] = 'old123'
            with mock.patch.object(grow, 'record_deployment_result') as record:
                rejected = grow.check_deploy('code', 10)
                self.assertEqual('error', rejected['result'])
                self.assertIn('Rebind kb.example.ai', rejected['message'])
                record.assert_called_once_with(receipt, 'failed', failure_reason=rejected['message'])

    def test_confirmed_language_deletion_promotes_localized_fields_and_queues_once(self):
        grow = self.module
        old = {'app_id': 'app', 'site_id': '7', 'language': 'zh-hans', 'agent_tools_revision': '4',
               'github_hosting': 'on', 'github_url': 'https://github.com/org/site',
               'github_hosting_url': 'https://github.com/org/site', 'site_languages_enabled': 'on',
               'site_languages': {'default_language': 'en', 'overrides': {'en': {'title': 'English'}}}}
        setting = mock.Mock(app_id='app', baidu_token=None, github_hosting='on')
        setting.to_hmset_fields.side_effect = dict(old, language='en', title='English', github_token='',
                                                    github_base_branch='master', baidu_token=None).copy
        redis = mock.MagicMock()
        pipe = redis.pipeline.return_value.__enter__.return_value
        grant = dict(revision='old', languages=['zh-hans', 'en'], sections=['pricing'])
        stored = {'agent_tools_revision': b'4', 'mcp_access': json.dumps(grant).encode()}
        pipe.hget.side_effect = lambda key, field: stored.get(field)
        request = {'default_language': 'en', 'overrides': {}, 'delete_languages': ['zh-hans'], 'revision': 4}
        with mock.patch.object(grow, 'get_site', return_value=old), \
                mock.patch.object(grow, 'check_site_setting', return_value={'result': 'ok'}), \
                mock.patch.object(grow.lanying_redis, 'get_redis_connection', return_value=redis), \
                mock.patch.object(grow.requests, 'RequestException', RuntimeError, create=True), \
                mock.patch.object(grow, 'enqueue_site_language_sync') as enqueue:
            for invalid in (dict(request, revision=3), dict(request, delete_languages=['en']),
                            dict(request, default_language='zh-hans')):
                self.assertEqual('error', grow.configure_site('7', setting, invalid, adopt_seenical=True)['result'])
            enqueue.assert_not_called()
            self.assertEqual('ok', grow.configure_site('7', setting, request, adopt_seenical=True)['result'])
            fields = pipe.hmset.call_args.args[1]
            self.assertEqual(('en', 'English'), (fields['language'], fields['title']))
            narrowed = json.loads(fields['mcp_access'])
            self.assertEqual(['en'], narrowed['languages'])
            self.assertNotEqual('old', narrowed['revision'])
            self.assertEqual({'revision'}, set(json.loads(grow.trim_mcp_access(fields['mcp_access'], set(), True))))
            self.assertEqual('zh-hans', fields['legacy_article_language'])
            self.assertEqual(['zh-hans'], json.loads(fields['site_languages_pending_deletions']))
            self.assertEqual({'default_language': 'en', 'overrides': {}}, json.loads(fields['site_languages']))
            enqueue.assert_called_once()

    def test_new_language_is_saved_before_worker_checks_repository_paths(self):
        grow = self.module
        old = {'app_id': 'app', 'site_id': '7', 'language': 'zh-hans', 'agent_tools_revision': '4',
               'github_hosting': 'on', 'github_url': 'https://github.com/org/site',
               'github_hosting_url': 'https://github.com/org/site', 'commit_type': 'branch'}
        setting = mock.Mock(app_id='app', baidu_token=None, github_hosting='on')
        form = dict(old, github_token='', baidu_token=None, github_base_branch='master')
        setting.to_hmset_fields.side_effect = form.copy
        redis = mock.MagicMock()
        redis.lock.return_value = nullcontext()
        pipe = redis.pipeline.return_value.__enter__.return_value
        pipe.hget.side_effect = lambda key, field: b'4' if field == 'agent_tools_revision' else None
        repo = mock.Mock()
        repo.request.return_value = {'object': {'sha': 'base'}}
        current = grow.site_languages.layout_for('zh-hans', {'default_language': 'zh-hans', 'overrides': {}}, 'zh-hans')
        repo.read.side_effect = lambda path, *args, **kwargs: b'existing' if path == 'zh-hans/en' else None
        with mock.patch.object(grow, 'get_site', return_value=old), \
                mock.patch.object(grow, 'check_site_setting', return_value={'result': 'ok'}), \
                mock.patch.object(grow, 'managed_site_repository', return_value=(repo, 'org', 'site')), \
                mock.patch.object(grow.site_languages, 'read_site_layout', return_value=(current, 'seenical.json', {})), \
                mock.patch.object(grow.site_languages, 'needs_growai_adoption', return_value=False), \
                mock.patch.object(grow, 'site_book_baseline', return_value={}), \
                mock.patch.object(grow.lanying_redis, 'get_redis_connection', return_value=redis), \
                mock.patch.object(grow.requests, 'RequestException', RuntimeError, create=True), \
                mock.patch.object(grow, 'enqueue_site_language_sync') as enqueue:
            result = grow.configure_site('7', setting, {'default_language': 'zh-hans', 'overrides': {'en': {}}},
                                         adopt_seenical=True)
            self.assertEqual('ok', result['result'])
            enqueue.assert_called_once()
            repo.request.assert_not_called()
            saved = pipe.hmset.call_args.args[1]
            self.assertEqual('queued', saved['site_languages_sync_status'])
            old.update(saved, site_languages=json.loads(saved['site_languages']))
            with mock.patch.object(grow, 'transition_site_language_sync', return_value=True) as transition:
                grow.sync_queued_site_languages('app', '7')
                failure = transition.call_args.args[-1]
                self.assertEqual('path_conflict:zh-hans/en', failure['site_languages_sync_error'])
                self.assertEqual(['en'], json.loads(failure['site_languages_withdrawable']))
            old.update(site_languages_sync_status='failed', site_languages_withdrawable=['en'])
            pipe.hget.side_effect = lambda key, field: {
                'agent_tools_revision': b'5', 'site_languages_withdrawable': b'["en"]',
            }.get(field)
            with mock.patch.object(grow.lanying_redis, 'redis_hget', create=True, return_value='failed'):
                result = grow.configure_site('7', setting, {'default_language': 'zh-hans', 'overrides': {}},
                                             adopt_seenical=True)
                self.assertEqual('ok', result['result'])
                withdrawn = pipe.hmset.call_args.args[1]
                self.assertEqual({}, json.loads(withdrawn['site_languages'])['overrides'])
                self.assertEqual('', withdrawn['site_languages_adopt_revision'])
                old['site_languages_withdrawable'] = []
                self.assertEqual('error', grow.configure_site('7', setting, {
                    'default_language': 'zh-hans', 'overrides': {}}, adopt_seenical=True)['result'])
            repo.commit.assert_not_called()

    def test_copy_save_preserves_only_unclaimed_queued_additions(self):
        grow = self.module
        site = {'app_id': 'app', 'site_id': '7', 'language': 'zh-hans', 'agent_tools_revision': '5',
                'site_languages_sync_status': 'queued', 'site_languages_sync_pending': 'on',
                'site_languages': {'default_language': 'ja', 'overrides': {'en': {}, 'ja': {}}}}
        settings = mock.Mock(app_id='app', baidu_token=None, github_hosting='on')
        settings.to_hmset_fields.side_effect = lambda: dict(github_hosting='on', github_url='', github_token='',
                                                            github_base_branch='master', baidu_token=None)
        redis = mock.MagicMock()
        pipe = redis.pipeline.return_value.__enter__.return_value
        with mock.patch.object(grow, 'get_site', return_value=site), \
                mock.patch.object(grow, 'is_standard_hosted_site', return_value=True), \
                mock.patch.object(grow, 'check_site_setting', return_value={'result': 'ok'}), \
                mock.patch.object(grow.lanying_redis, 'get_redis_connection', return_value=redis), \
                mock.patch.object(grow, 'enqueue_site_language_sync'):
            for receipt, expected in ((b'["ja"]', ['ja']), (None, [])):
                with self.subTest(receipt=receipt):
                    pipe.hget.side_effect = lambda key, field: {'agent_tools_revision': b'5',
                        'site_languages_withdrawable': receipt}.get(field)
                    edited = {'default_language': 'ja', 'overrides': {'en': {'title': 'Edited'}, 'ja': {}}}
                    self.assertEqual('ok', grow.configure_site('7', settings, edited, adopt_seenical=True)['result'])
                    self.assertEqual(expected, json.loads(pipe.hmset.call_args.args[1]['site_languages_withdrawable']))

    def test_flat_site_withdrawal_clears_only_closed_upgrade(self):
        grow = self.module
        site = {'app_id': 'app', 'site_id': '7', 'agent_tools_revision': '6', 'language': 'en',
                'site_languages_sync_status': 'queued', 'site_languages_adopt_revision': '6', 'commit_type': 'pull_request',
                'language_upgrade_url': 'https://github.com/org/site/pull/1',
                'site_languages': {'default_language': 'en', 'overrides': {}}}
        repo = mock.Mock()
        repo.request.return_value = {'object': {'sha': 'base'}}
        redis = mock.MagicMock()
        with mock.patch.object(grow, 'managed_site_repository', return_value=(repo, 'org', 'site')), \
                mock.patch.object(grow.lanying_redis, 'get_redis_connection', return_value=redis), \
                mock.patch.object(grow, 'get_site', return_value=site), \
                mock.patch.object(grow, 'is_standard_hosted_site', return_value=True), \
                mock.patch.object(grow.site_languages, 'read_site_layout', return_value=(None, 'site-layout.json', None)), \
                mock.patch.object(grow, 'sync_single_language_book', return_value={'result': 'ok'}) as sync, \
                mock.patch.object(grow, 'transition_site_language_sync', return_value=True) as transition:
            repo.has_open_upgrade.return_value = True
            grow.sync_queued_site_languages('app', '7')
            sync.assert_not_called()
            self.assertEqual('open_pr_conflict', transition.call_args.args[-1]['site_languages_sync_error'])
            repo.has_open_upgrade.return_value = False
            grow.sync_queued_site_languages('app', '7')
            self.assertEqual('synced', transition.call_args.args[2])
            repo.create_upgrade_pr.assert_not_called()
            repo.json.assert_not_called()
            for field in ('language_upgrade_url', 'language_upgrade_head', 'language_upgrade_digest', 'language_upgrade_sync_state'):
                self.assertEqual('', transition.call_args.args[-1][field])

    def test_invalid_layout_ends_queue_even_if_withdrawal_check_fails(self):
        grow = self.module
        site = {'app_id': 'app', 'site_id': '7', 'site_languages_sync_status': 'queued',
                'site_languages': {'overrides': {'ja': {}}}}
        with mock.patch.object(grow, 'get_site', return_value=site), \
                mock.patch.object(grow, 'sync_hosted_languages', side_effect=grow.site_languages.SiteLayoutError('site-layout.json', 'languages')), \
                mock.patch.object(grow, 'failed_language_additions', side_effect=AttributeError), \
                mock.patch.object(grow, 'transition_site_language_sync') as transition:
            grow.sync_queued_site_languages('app', '7')
            transition.assert_called_once_with(site, 'queued', 'failed', {
                'site_languages_sync_error': 'invalid_layout:site-layout.json:languages', 'site_languages_withdrawable': '[]'})

    def test_failed_collaborator_save_keeps_pending_language_sync(self):
        grow = self.module
        old = {'app_id': 'app', 'site_id': '7', 'name': 'Docs', 'type': 'gitbook',
               'language': 'zh-hans', 'agent_tools_revision': '4', 'collaborator': '',
               'github_hosting': 'on', 'github_url': 'https://github.com/org/site',
               'github_hosting_url': 'https://github.com/org/site',
               'site_languages': {'default_language': 'en', 'overrides': {'en': {}}},
               'site_languages_adopt_revision': '4', 'site_languages_enabled': 'on', 'site_languages_sync_status': 'queued',
               'site_languages_sync_pending': 'on'}
        setting = mock.Mock(app_id='app', baidu_token=None, github_hosting='on')
        setting.to_hmset_fields.side_effect = lambda: {
            'github_hosting': 'on', 'github_url': '', 'github_token': '',
            'github_base_branch': 'master', 'baidu_token': None, 'collaborator': 'maintainer',
        }
        redis = mock.MagicMock()
        pipe = redis.pipeline.return_value.__enter__.return_value
        pipe.hget.return_value = b'4'
        github = mock.Mock(get_repo=mock.Mock(side_effect=TimeoutError))
        for default in ('en', 'zh-hans'):
            stored = dict(old)
            if default == 'zh-hans':
                stored.pop('site_languages_enabled')
                stored['site_languages'] = {'default_language': default, 'overrides': {}}
            pipe.hmset.side_effect = lambda _key, fields: stored.update(fields)
            with mock.patch.object(grow, 'check_site_setting', return_value={'result': 'ok'}), \
                    mock.patch.object(grow, 'get_site', side_effect=lambda *_: dict(stored)), \
                    mock.patch.object(grow.lanying_redis, 'get_redis_connection', return_value=redis), \
                    mock.patch.object(grow, 'Github', return_value=github), \
                    mock.patch.object(grow, 'maybe_register_github_site'), mock.patch.object(grow, 'maybe_init_analytics'), \
                    mock.patch.object(grow, 'maybe_sync_to_github'):
                self.assertEqual('ok', grow.configure_site('7', setting)['result'])
            self.assertNotEqual(str(stored['agent_tools_revision']), str(stored['site_languages_adopt_revision']))
            self.assertEqual('maintainer', stored['collaborator'])
            self.assertEqual('queued', stored['site_languages_sync_status'])
            self.assertEqual('on', stored['site_languages_sync_pending'])
            self.assertEqual(default, stored['site_languages']['default_language'])
            with mock.patch.object(grow, 'get_site', return_value=stored), mock.patch.object(grow, 'sync_hosted_languages') as sync:
                grow.sync_queued_site_languages('app', '7')
                sync.assert_called_once_with(stored, stored, queued=True, adopt_seenical=False)

    def test_retry_superseded_single_language_adoption_updates_only_the_legacy_book(self):
        grow = self.module
        url = 'https://github.com/org/site'
        site = {'app_id': 'app', 'site_id': '7', 'github_hosting': 'on', 'github_url': url, 'github_hosting_url': url,
                'language': 'zh-hans', 'agent_tools_revision': 5, 'site_languages_adopt_revision': '4',
                'site_languages_sync_status': 'queued', 'site_languages_sync_queued_at': 1, 'title': 'New title'}
        redis, pipe, repo = mock.MagicMock(), mock.Mock(), mock.Mock()
        redis.transaction.side_effect = lambda fn, _key, **kwargs: fn(pipe)
        pipe.hget.side_effect = lambda _key, field: site.get(field)
        pipe.hmget.side_effect = lambda _key, *fields: [site[f].encode() if f in site else None for f in fields]
        pipe.hmset.side_effect = lambda _key, fields: site.update(fields)
        pipe.hdel.side_effect = lambda _key, *fields: [site.pop(field, None) for field in fields]
        repo.request.return_value = {'object': {'sha': 'head'}}
        repo.json.return_value = repo.read.return_value = None
        book = {'title': 'Old title', 'plugins': ['lanying-grow-ai'], 'pluginsConfig': {'lanying-grow-ai': {}}}
        http = mock.Mock()
        http.get.return_value.status_code = 200
        http.get.return_value.json.return_value = {'sha': 'old', 'content': base64.b64encode(json.dumps(book).encode())}
        http.put.side_effect = [mock.Mock(status_code=503), mock.Mock(status_code=200)]
        with mock.patch.object(grow, 'get_site', side_effect=lambda *_: dict(site)), \
                mock.patch.object(grow, 'managed_site_repository', return_value=(repo, 'org', 'site')), \
                mock.patch.object(grow, 'requests', http), mock.patch.object(grow, 'update_site_field'), \
                mock.patch.object(grow, 'site_book_baseline', return_value=grow.site_languages.book_sync_state(dict(site, title='Old title'))), \
                mock.patch.object(grow.lanying_redis, 'get_redis_connection', return_value=redis), \
                mock.patch.object(grow.lanying_redis, 'redis_hget', side_effect=lambda _p, _k, field: site.get(field), create=True), \
                mock.patch.object(grow, 'enqueue_site_language_sync', side_effect=lambda _: grow.sync_queued_site_languages('app', '7')):
            for status in ('failed', 'synced'):
                grow.retry_site_language_sync('app', '7')
                self.assertEqual(status, site['site_languages_sync_status'])
        self.assertEqual('off', site['site_languages_sync_pending'])
        self.assertEqual(2, http.put.call_count)
        for call in http.put.call_args_list:
            self.assertTrue(call.args[0].endswith('/contents/book.json'))
            updated = json.loads(base64.b64decode(call.kwargs['json']['content']))
            self.assertEqual(dict(book, title='New title'), updated)
        repo.create_commit.assert_not_called()

    def test_stalled_language_sync_can_be_requeued_once_at_the_threshold(self):
        grow = self.module
        delay = grow.SITE_LANGUAGE_SYNC_REQUEUE_SECONDS
        now = 1000
        stored = {'agent_tools_revision': 4, 'site_languages_sync_status': 'queued',
                  'site_languages_sync_queued_at': now - delay + 1}
        site = {'app_id': 'app', 'site_id': '7', **stored}
        redis, pipe = mock.Mock(), mock.Mock()
        redis.transaction.side_effect = lambda fn, _key, **_kwargs: fn(pipe)
        pipe.hget.side_effect = lambda _key, field: stored.get(field)
        pipe.hmset.side_effect = lambda _key, fields: stored.update(fields)
        with mock.patch.object(grow.time, 'time', side_effect=lambda: now), \
                mock.patch.object(grow, 'is_standard_hosted_site', return_value=True), \
                mock.patch.object(grow, 'get_site', side_effect=lambda *_: {**site, **stored}), \
                mock.patch.object(grow.lanying_redis, 'get_redis_connection', return_value=redis), \
                mock.patch.object(grow.lanying_redis, 'redis_hget', create=True,
                                  side_effect=lambda _pipe, _key, field: stored.get(field)), \
                mock.patch.object(grow, 'enqueue_site_language_sync') as enqueue:
            grow.retry_site_language_sync('app', '7')
            enqueue.assert_not_called()
            now += 1
            grow.retry_site_language_sync('app', '7')
            grow.retry_site_language_sync('app', '7')
            enqueue.assert_called_once()
        self.assertEqual(now, stored['site_languages_sync_queued_at'])
        self.assertEqual(4, stored['agent_tools_revision'])

    def test_upgrade_retry_recovers_a_pr_after_its_response_is_lost(self):
        grow = self.module
        url = 'https://github.com/org/site/pull/7'
        site = {'app_id': 'app', 'site_id': '7', 'agent_tools_revision': '4', 'language': 'zh-hans',
                'commit_type': 'pull_request', 'site_languages_sync_status': 'queued',
                'site_languages_sync_pending': 'on', 'site_languages_adopt_revision': 4,
                'site_languages': {'default_language': 'en', 'overrides': {'en': {}}}}
        repo = mock.Mock()
        repo.request.side_effect = flat_site_request
        repo.open_upgrade.return_value = url
        repo.upgrade_is_open.return_value = True
        redis, pipe = mock.MagicMock(), mock.Mock()
        redis.transaction.side_effect = lambda fn, *_a, **_kw: fn(pipe)
        pipe.hget.side_effect = lambda _key, field: site.get(field)
        pipe.hmset.side_effect = lambda _key, fields: site.update(fields)
        pipe.hdel.side_effect = lambda _key, *fields: [site.pop(field, None) for field in fields]
        def lose_response(*args, before_publish, upgrade_head, **kwargs):
            before_publish()
            self.assertEqual(upgrade_head, site['language_upgrade_head'])
            raise TimeoutError()
        with mock.patch.object(grow, 'get_site', side_effect=lambda *_: dict(site)), \
                mock.patch.object(grow, 'is_standard_hosted_site', return_value=True), \
                mock.patch.object(grow, 'managed_site_repository', return_value=(repo, 'org', 'site')), \
                mock.patch.object(grow, 'site_book_baseline', return_value={}), \
                mock.patch.object(grow.lanying_redis, 'get_redis_connection', return_value=redis), \
                mock.patch.object(grow.lanying_redis, 'redis_hget', create=True, side_effect=lambda _pipe, _key, field: site.get(field)), \
                mock.patch.object(grow.requests, 'RequestException', RuntimeError, create=True), \
                mock.patch.object(grow.site_languages, 'read_site_layout', return_value=(None, '', None)), \
                mock.patch.object(grow.site_languages, 'needs_growai_adoption', return_value=False), \
                mock.patch.object(grow.site_languages, 'sync', side_effect=lose_response) as create, \
                mock.patch.object(grow, 'enqueue_site_language_sync') as enqueue:
            grow.sync_queued_site_languages('app', '7')
            head = site['language_upgrade_head']
            self.assertTrue(head)
            self.assertEqual('network', site['site_languages_sync_error'])
            for _ in range(2):
                grow.retry_site_language_sync('app', '7', adopt_seenical=True)
            enqueue.assert_called_once()
            grow.sync_queued_site_languages('app', '7')
            repo.open_upgrade.assert_called_once_with(head, 'master')
            self.assertEqual(url, site['language_upgrade_url'])
            self.assertEqual('synced', site['site_languages_sync_status'])
            # Rechecking an already open PR uses the same saved configuration.
            grow.retry_site_language_sync('app', '7', adopt_seenical=True)
            grow.sync_queued_site_languages('app', '7')
            self.assertEqual(url, site['language_upgrade_url'])
            self.assertEqual('4', site['agent_tools_revision'])
            create.assert_called_once()
            redis.hset.assert_not_called()

    def test_synchronous_upgrade_uses_rendered_domain_when_pr_response_is_lost(self):
        grow = self.module
        url = 'https://github.com/org/site'
        site = dict(app_id='app', site_id='7', language='zh-hans', github_hosting='on', github_url=url,
                    github_hosting_url=url, commit_type='pull_request', domain_id='1', custom_site_url='https://kb.test/')
        setting = mock.Mock(app_id='app', type='gitbook', baidu_token='', github_hosting='on')
        setting.to_hmset_fields.return_value = dict(github_hosting='on', github_url='', github_token='',
                                                   github_base_branch='master', language='zh-hans')
        redis = book_sync_redis(site)
        pipe = redis.pipeline.return_value.__enter__.return_value
        pipe.hget.return_value = b'0'
        repo = mock.Mock()
        repo.request.side_effect = flat_site_request
        repo.json.return_value = repo.read.return_value = None
        repo.open_upgrade.return_value = url + '/pull/7'
        grow.get_site = lambda *_: dict(site)
        grow.get_custom_domain_info = lambda *_: dict(state='ready', cdn_status='offline')
        grow.managed_site_repository = lambda *_: (repo, 'org', 'site')
        grow.lanying_redis.get_redis_connection = lambda: redis
        grow.site_book_baseline = mock.Mock(return_value={})

        def lose_response(*args, before_publish, **kwargs):
            before_publish()
            raise TimeoutError()

        with mock.patch.object(grow.requests, 'RequestException', OSError, create=True), \
                mock.patch.object(grow.site_languages, 'sync', side_effect=lose_response) as create:
            result = grow.configure_site('7', setting, {'default_language': 'en', 'overrides': {'en': {}}})
            self.assertEqual('error', result['result'])
            site.update(pipe.hmset.call_args.args[1])
            site['site_languages'] = json.loads(site['site_languages'])
            self.assertEqual('', create.call_args.args[5]['custom_site_url'])
            self.assertEqual(grow.site_languages.upgrade_digest(create.call_args.args[5]), site['language_upgrade_digest'])
            self.assertEqual({'upgrade_url': url + '/pull/7'}, grow.sync_hosted_languages(site, site, allow_upgrade=True))
            grow.get_custom_domain_info = lambda *_: dict(state='ready', cdn_status='online')
            with self.assertRaisesRegex(ValueError, 'existing language upgrade'):
                grow.sync_hosted_languages(site, site, allow_upgrade=True)
            redis.hmset.assert_called_with(grow.get_site_key('app', '7'), {'language_upgrade_url': url + '/pull/7'})
            create.assert_called_once()

    def test_first_language_upgrade_still_returns_its_pr(self):
        grow = self.module
        old = {'app_id': 'app', 'site_id': '7', 'language': 'zh-hans', 'agent_tools_revision': '4',
               'github_hosting': 'on', 'github_url': 'https://github.com/org/site',
               'github_hosting_url': 'https://github.com/org/site'}
        setting = mock.Mock(app_id='app', baidu_token=None, github_hosting='on')
        setting.to_hmset_fields.return_value = {
            'github_hosting': 'on', 'github_url': '', 'github_token': '',
            'github_base_branch': 'master', 'baidu_token': None,
        }
        redis = mock.MagicMock()
        pipe = redis.pipeline.return_value.__enter__.return_value
        pipe.hget.return_value = b'4'

        def sync(_original, _candidate, *, allow_upgrade, before_publish, adopt_seenical=False):
            self.assertTrue(allow_upgrade)
            before_publish('upgrade-branch', grow.site_languages.upgrade_digest(_candidate))
            return {'upgrade_url': 'https://github.com/org/site/pull/1'}

        with mock.patch.object(grow, 'check_site_setting', return_value={'result': 'ok'}), \
                mock.patch.object(grow, 'get_site', return_value=old), \
                mock.patch.object(grow.lanying_redis, 'get_redis_connection', return_value=redis), \
                mock.patch.object(grow, 'sync_hosted_languages', side_effect=sync), \
                mock.patch.object(grow, 'enqueue_site_language_sync') as enqueue, \
                mock.patch.object(grow, 'maybe_invite_github_member'), \
                mock.patch.object(grow, 'maybe_register_github_site'), \
                mock.patch.object(grow, 'maybe_init_analytics'):
            result = grow.configure_site('7', setting, {'default_language': 'en', 'overrides': {'en': {}}})
        self.assertEqual('https://github.com/org/site/pull/1', result['data']['language_upgrade_url'])
        enqueue.assert_not_called()

    def test_adoption_only_retries_the_same_save_revision(self):
        grow = self.module
        site = {'app_id': 'app', 'site_id': '7', 'site_languages_sync_status': 'queued',
                'site_languages_adopt_revision': 4, 'seenical_template_requested': 'on'}
        with mock.patch.object(grow, 'get_site', return_value=site), mock.patch.object(grow, 'sync_hosted_languages') as sync:
            for revision, expected in [('4', True), ('4', True), ('5', False)]:
                site['agent_tools_revision'] = revision
                grow.sync_queued_site_languages('app', '7')
                sync.assert_called_with(site, site, queued=True, adopt_seenical=expected)

    def test_scheduled_run_passes_its_source_to_automatic_publication(self):
        grow = self.module
        current = dict(task(), schedule='on')
        schedule = {'module': 'lanying_grow_ai', 'args': {'app_id': 'app', 'task_id': 'task'}}
        batch = {'task_id': 'task', 'article_count': 1, 'start_from': 1, 'article_language': 'zh-hans'}
        job = mock.Mock()
        with mock.patch.object(grow, 'get_task', return_value=current), mock.patch.object(grow, 'run_task') as start, \
                mock.patch.object(grow, 'is_deduct_failed', return_value=False), \
                mock.patch.object(grow, 'get_task_run', return_value=batch), \
                mock.patch.object(grow.lanying_chatbot, 'get_chatbot', return_value={'user_id': '9'}, create=True), \
                mock.patch.object(grow, 'parse_file_keywords', return_value=[]), mock.patch.object(grow, 'update_task_run_field'), \
                mock.patch.object(grow, 'make_task_run_result_zip_file', return_value={'result': 'ok'}), \
                mock.patch.object(grow.lanying_redis, 'get_redis_connection', return_value=mock.MagicMock()), \
                mock.patch.object(grow, 'get_auto_deploy_site_list', return_value=[{'site_id': 7}]) as targets, \
                mock.patch.dict(sys.modules, {'lanying_tasks': types.SimpleNamespace(grow_ai_deply_task_run=job)}):
            for source in (None, 'growai', 'seenical'):
                if source:
                    current['schedule_template'] = source
                    batch['auto_upgrade_site_ids'] = ['7'] if source == 'seenical' else []
                seenical = source == 'seenical'
                grow.handle_schedule(schedule)
                start.assert_called_with('app', 'task', adopt_seenical=seenical, scheduled=True)
                self.assertEqual('ok', grow.do_run_task_internal('app', 'run', False)['result'])
                job.apply_async.assert_called_with(args=['app', 'run'], kwargs={'auto_upgrade_site_id': '7'}, countdown=5)
            targets.return_value = [{'site_id': 8}]
            self.assertEqual('ok', grow.do_run_task_internal('app', 'run', False)['result'])
            job.apply_async.assert_called_with(args=['app', 'run'], kwargs={'auto_upgrade_site_id': '8'}, countdown=5)

            # Re-enabling publication or switching sites cannot authorize an in-flight batch.
            for initial, expected in [([], False), (['7'], False), (['8'], True)]:
                with self.subTest(initial=initial):
                    batch['auto_publish_site_ids'] = initial
                    job.apply_async.reset_mock()
                    self.assertEqual('ok', grow.do_run_task_internal('app', 'run', False)['result'])
                    self.assertEqual(expected, job.apply_async.called)

    def test_failed_queue_job_records_failure_for_its_revision(self):
        grow = self.module
        site = {'app_id': 'app', 'site_id': '7', 'agent_tools_revision': '4',
                'site_languages_sync_status': 'queued'}
        with mock.patch.object(grow, 'get_site', return_value=site), \
                mock.patch.object(grow, 'sync_hosted_languages', side_effect=ValueError), \
                mock.patch.object(grow, 'transition_site_language_sync', return_value=True) as transition, \
                self.assertLogs(level='WARNING'):
            grow.sync_queued_site_languages('app', '7')
        transition.assert_called_once_with(site, 'queued', 'failed', {'site_languages_sync_error': 'repository_sync'})

    def test_language_deletion_includes_suspended_bindings_without_refreshing_them(self):
        grow = self.module
        site = {'app_id': 'app', 'site_id': '7', 'language': 'en', 'domain_id': '1', 'domain_ids': '["1", "2", "3", "4"]',
                'agent_tools_revision': '4', 'site_languages_sync_status': 'queued',
                'site_languages': {'default_language': 'en', 'overrides': {}},
                'site_languages_pending_deletions': ['zh-hans']}
        domains = {'1': {'state': 'ready', 'domain_name': 'primary.test'},
                   '2': {'state': 'ready', 'domain_name': 'alias.test'},
                   '3': {'state': 'ready', 'cdn_status': 'offline', 'domain_name': 'offline.test'},
                   '4': {'state': 'pending', 'domain_name': 'pending.test'}}
        repo = mock.Mock()
        repo.request.return_value = {'object': {'sha': 'head'}}
        repo.json.return_value = grow.site_languages.layout_for('zh-hans', {'default_language': 'en', 'overrides': {'en': {}}})
        with mock.patch.object(grow, 'managed_site_repository', return_value=(repo, 'org', 'repo')), \
                mock.patch.object(grow.lanying_redis, 'get_redis_connection', return_value=mock.MagicMock()), \
                mock.patch.object(grow, 'site_book_baseline', return_value={}), \
                mock.patch.object(grow, 'get_site', return_value=site), \
                mock.patch.object(grow, 'get_custom_domain_info', side_effect=lambda app, site_id, key: domains[key]) as lookup, \
                mock.patch.object(grow.site_languages, 'sync', return_value='') as sync, \
                mock.patch.object(grow, 'transition_site_language_sync', return_value=True):
            grow.sync_hosted_languages(site, site, queued=True)
            expected = ['https://primary.test/', 'https://alias.test/', 'https://offline.test/']
            self.assertEqual(expected, sync.call_args.kwargs['bound_site_urls'])
            self.assertEqual([mock.call('app', '7', key) for key in domains], lookup.call_args_list)
            site['custom_site_url'] = 'https://primary.test/'
            domains['1']['cdn_status'] = 'offline'
            grow.sync_hosted_languages(site, site, queued=True)
            self.assertFalse(sync.call_args.args[5].get('custom_site_url'))
            self.assertEqual(expected, sync.call_args.kwargs['bound_site_urls'])
            site.update(domain_id='2', custom_site_url='https://alias.test/')
            grow.sync_hosted_languages(site, site, queued=True)
            self.assertEqual(expected, sync.call_args.kwargs['bound_site_urls'])
            self.assertEqual(['https://alias.test/'], grow.ready_custom_domain_urls(site))

    def test_queued_sync_keeps_new_revision_pending_after_github_commit(self):
        grow = self.module
        site = {'app_id': 'app', 'site_id': '7', 'language': 'zh-hans', 'agent_tools_revision': '4',
                'site_languages_sync_status': 'queued',
                'site_languages': {'default_language': 'en', 'overrides': {'en': {}}}}
        redis = book_sync_redis(site)
        repository = mock.Mock()
        repository.request.return_value = {'object': {'sha': 'head'}}
        repository.json.return_value = grow.site_languages.layout_for('zh-hans', site['site_languages'])
        key = grow.get_site_key('app', '7')
        with mock.patch.object(grow, 'managed_site_repository', return_value=(repository, 'org', 'repo')), \
                mock.patch.object(grow.lanying_redis, 'get_redis_connection', return_value=redis), \
                mock.patch.object(grow, 'site_book_baseline', return_value={}), \
                mock.patch.object(grow, 'get_site', return_value=site), \
                mock.patch.object(grow.site_languages, 'sync', return_value='') as sync, \
                mock.patch.object(grow, 'transition_site_language_sync', return_value=False) as transition:
            grow.sync_queued_site_languages('app', '7')
            sync.assert_called_once()
            redis.hmset.assert_called_once_with(key, {'book_sync_state': json.dumps(grow.site_languages.book_sync_state(site))})
            self.assertNotIn('site_languages_published_default', transition.call_args.args[-1])
            transition.assert_called_once_with(site, 'queued', 'synced', mock.ANY)
            self.assertEqual('on', transition.call_args.args[-1]['site_languages_enabled'])

    def test_superseded_sync_stops_before_git_and_redis_failures_still_retry(self):
        grow = self.module
        site = {'app_id': 'app', 'site_id': '7', 'agent_tools_revision': '4', 'site_languages_sync_status': 'queued'}
        latest = dict(site, agent_tools_revision='5')
        redis = mock.MagicMock()
        repo = mock.Mock()
        with mock.patch.object(grow, 'managed_site_repository', return_value=(repo, 'org', 'site')), \
                mock.patch.object(grow, 'get_site', side_effect=[site, latest]), \
                mock.patch.object(grow.lanying_redis, 'get_redis_connection', return_value=redis), \
                mock.patch.object(grow, 'transition_site_language_sync') as transition:
            grow.sync_queued_site_languages('app', '7')
            repo.request.assert_not_called()
            transition.assert_not_called()
        with mock.patch.object(grow, 'get_site', return_value=latest), \
                mock.patch.object(grow, 'sync_hosted_languages', side_effect=grow.RedisError):
            with self.assertRaises(grow.RedisError):
                grow.sync_queued_site_languages('app', '7')

    def test_withdrawal_protects_published_and_proposed_languages(self):
        grow = self.module
        site = {'app_id': 'app', 'site_id': '7', 'agent_tools_revision': '5', 'site_languages_sync_status': 'queued',
                'site_languages': {'overrides': {'ja': {}, 'en': {}, 'zh-hant': {}}},
                'language_upgrade_url': 'https://github.com/org/site/pull/1'}
        repo = mock.Mock()
        repo.request.return_value = {'object': {'sha': 'base'}}
        repo.has_open_upgrade.return_value = True
        redis = mock.Mock()
        redis.hget.return_value = '{"zh-hans": {}, "en": {}}'
        layout = {'version': 2, 'default_language': 'ja', 'languages': {'zh-hans': {}, 'ja': {}}}
        with mock.patch.object(grow, 'get_site', return_value=site), \
                mock.patch.object(grow, 'managed_site_repository', return_value=(repo, 'org', 'site')), \
                mock.patch.object(grow.lanying_redis, 'get_redis_connection', return_value=redis), \
                mock.patch.object(grow, 'site_book_baseline', return_value={'zh-hans': {}}), \
                mock.patch.object(grow.site_languages, 'read_site_layout', return_value=(layout, 'seenical.json', {})), \
                mock.patch.object(grow.requests, 'RequestException', RuntimeError, create=True):
            self.assertEqual(['zh-hant'], grow.failed_language_additions(site))
            repo.has_open_upgrade.return_value = False
            self.assertEqual(['en', 'zh-hant'], grow.failed_language_additions(site))
            del site['language_upgrade_url']
            repo.request.side_effect = TimeoutError()
            redis.hget.return_value = '["zh-hant"]'
            self.assertEqual(['zh-hant'], grow.failed_language_additions(site))
            redis.hget.return_value = None
            self.assertEqual([], grow.failed_language_additions(site))

    def test_language_failures_explain_manual_repairs(self):
        for sheet in ('', 'en/assets/styles/custom.css'):
            error = self.module.site_languages.LanguageAssetConflict('assets/logo.png', 'en/assets/logo.png', sheet)
            reason = self.module.site_language_sync_failure(error)
            self.assertTrue(reason.startswith('asset_conflict:'))
            self.assertEqual([error.source, error.target, sheet], json.loads(reason.partition(':')[2]))
        for message, expected in [
                ('The site needs a root README.md and SUMMARY.md before adding a language.', 'missing_root_pages'),
                ('The site is too large for an automatic language upgrade.', 'repository_too_large'),
                ('The site is too large to check its language assets.', 'repository_too_large'),
                ('The language homepage is missing: ja', 'missing_homepage:ja')]:
            self.assertEqual(expected, self.module.site_language_sync_failure(ValueError(message)))

    def test_retry_queues_only_the_already_saved_revision(self):
        grow = self.module
        site = {'app_id': 'app', 'site_id': '7', 'agent_tools_revision': '4',
                'site_languages_sync_status': 'failed'}
        queued = {**site, 'site_languages_sync_status': 'queued'}
        with mock.patch.object(grow, 'is_standard_hosted_site', return_value=True), \
                mock.patch.object(grow, 'get_site', side_effect=[site, queued]), \
                mock.patch.object(grow, 'transition_site_language_sync', return_value=True) as transition, \
                mock.patch.object(grow, 'enqueue_site_language_sync') as enqueue:
            result = grow.retry_site_language_sync('app', '7')
            self.assertEqual('queued', result['data']['site_languages_sync_status'])
            transition.assert_called_once_with(site, 'failed', 'queued')
            enqueue.assert_called_once_with(site)

    def test_legacy_hosted_request_checks_language_before_creating_repository(self):
        grow = self.module
        settings = mock.Mock(app_id='app', language='unsupported', github_hosting='on')
        settings.to_hmset_fields.return_value = {}
        with mock.patch.object(grow.lanying_redis, 'get_redis_connection') as redis, \
                mock.patch.object(grow, 'Github') as client:
            self.assertEqual('error', grow.create_site(settings)['result'])
            redis.return_value.transaction.assert_not_called()
            with self.assertRaisesRegex(ValueError, 'Unsupported site language'):
                grow.prepare_hosted_repository(dict(site_id=7, language='unsupported', github_hosting='off'))
            client.assert_not_called()

    def test_task_binding_allows_disabled_security_with_any_site_configuration(self):
        for site_ids in [[], ["default-site"], ["custom-domain-site"], ["default-site", "custom-domain-site"]]:
            with self.subTest(site_ids=site_ids), mock.patch.object(
                    self.module.lanying_chatbot, "get_chatbot", create=True,
                    return_value={"content_security": "off"}), mock.patch.object(
                    self.module, "get_site_list") as sites:
                result = self.module.validate_task_chatbot("app", types.SimpleNamespace(
                    chatbot_id="bot", site_id_list=site_ids))
                self.assertEqual(result, {"result": "ok"})
                sites.assert_not_called()

    def test_openclaw_loop_requires_following_agent(self):
        grow = self.module
        model = {'vendor': 'custom', 'model': 'writer'}
        current = dict(task(), loop_model=model)
        redis = FakeRedis(4)
        with mock.patch.object(grow.lanying_chatbot, 'get_chatbot', create=True, return_value={'openclaw_id': 'node'}), \
                mock.patch.object(grow, 'get_task', return_value=current), \
                mock.patch.object(grow, 'valid_loop_model', return_value=True), \
                mock.patch.object(grow.lanying_redis, 'get_redis_connection', return_value=redis):
            setting = grow._task_setting_from_info('app', current)
            self.assertIn('OpenClaw', grow.create_task(setting)['message'])
            self.assertIn('OpenClaw', grow.patch_task('app', 'task', {'loop_model': model})['message'])
            self.assertEqual('ok', grow.patch_task('app', 'task', {'loop_model': {}}, adopt_seenical=True)['result'])
            self.assertEqual('{}', redis.hmset_calls[0][1]['loop_model'])

    def test_task_binding_still_rejects_missing_chatbot(self):
        with mock.patch.object(self.module.lanying_chatbot, "get_chatbot", create=True, return_value=None):
            result = self.module.validate_task_chatbot("app", types.SimpleNamespace(chatbot_id="missing"))
        self.assertEqual(result, {"result": "error", "message": "chatbot id not exist"})

    def test_plan_delete_checks_preview_before_deleting_any_run(self):
        runs = [{'task_run_id': 'first', 'status': 'success'},
                {'task_run_id': 'second', 'status': 'success', 'preview_id': 'preview'}]
        with mock.patch.object(self.module, 'get_task', return_value=task()), \
                mock.patch.object(self.module, 'get_task_run_list', return_value={'data': {'list': runs}}), \
                mock.patch.object(self.module, 'get_preview', return_value={}), \
                mock.patch.object(self.module, 'delete_task_run') as delete:
            self.assertEqual(self.module.delete_task('app', 'task')['message'], 'task_run has preview')
            delete.assert_not_called()

    def test_plan_delete_stops_when_child_deletion_is_rejected(self):
        with mock.patch.object(self.module, 'get_task', return_value=task()), \
                mock.patch.object(self.module, 'get_task_run_list',
                                  return_value={'data': {'list': [{'task_run_id': 'run', 'status': 'success'}]}}), \
                mock.patch.object(self.module, 'delete_task_run',
                                  return_value={'result': 'error', 'message': 'material_run_active'}), \
                mock.patch.object(self.module.lanying_redis, 'get_redis_connection') as redis:
            self.assertEqual(self.module.delete_task('app', 'task')['result'], 'error')
            redis.assert_not_called()

    def test_queue_failure_cancels_run_releases_materials_and_fences_late_delivery(self):
        current = dict(task(), reference_document_ids=['1-1'])
        state = {}
        redis = mock.MagicMock()
        redis.hmset.side_effect = lambda k, v: state.update(v)
        pipe = mock.MagicMock()
        pipe.__enter__.return_value = pipe
        pipe.hset.side_effect = lambda k, f, v: state.update({f: v})
        redis.pipeline.return_value = pipe
        materials = types.SimpleNamespace(MaterialError=ValueError, set_references=mock.Mock(return_value=['1-1']),
                                          release_owner=mock.Mock(), enqueue=mock.Mock())
        job = types.SimpleNamespace(apply_async=mock.Mock(side_effect=RuntimeError('queue down')))
        with mock.patch.dict(sys.modules, {'lanying_seenical_materials': materials,
                                          'lanying_tasks': types.SimpleNamespace(grow_ai_run_task=job)}), \
                mock.patch.object(self.module.lanying_redis, 'get_redis_connection', return_value=redis), \
                mock.patch.object(self.module.lanying_redis, 'redis_hgetall', create=True, side_effect=lambda p, k: dict(state)), \
                mock.patch.object(self.module, 'get_task', return_value=current), \
                mock.patch.object(self.module, 'get_task_run', side_effect=lambda *a: dict(state)), \
                mock.patch.object(self.module, 'generate_task_run_id', return_value='run'), \
                mock.patch.object(self.module, 'generate_dummy_user_id', return_value='user'), \
                mock.patch.object(self.module, '_task_run_notification_route', return_value={}), \
                mock.patch.object(self.module, 'resolve_article_language', return_value='en'), \
                mock.patch.object(self.module, 'set_admin_token'), \
                mock.patch.object(self.module, 'update_task_run_field', side_effect=lambda a, r, f, v: state.update({f: v})):
            result = self.module.run_task('app', 'task')
            self.assertEqual(result['result'], 'error')
            self.assertEqual(state['status'], 'error')
            materials.release_owner.assert_called_once_with('app', 'run', 'run')
            old_dispatch = state['dispatch_id']
            self.assertFalse(self.module.transition_run_dispatch('app', 'run', old_dispatch))
            # Manual retry is possible, and another publish failure is recoverable.
            result = self.module.task_run_retry('app', 'run')
            self.assertEqual(result['result'], 'error')
            self.assertEqual(state['status'], 'error')
            self.assertEqual(materials.release_owner.call_count, 2)
            self.assertNotEqual(state['dispatch_id'], old_dispatch)
            self.assertFalse(self.module.transition_run_dispatch('app', 'run', old_dispatch))

    def test_dispatch_cannot_cancel_materials_already_claimed_by_worker(self):
        state = {'dispatch_id': 'current', 'dispatch_state': 'waiting'}
        pipe = mock.MagicMock()
        pipe.__enter__.return_value = pipe
        pipe.hset.side_effect = lambda k, f, v: state.update({f: v})
        redis = mock.Mock(pipeline=lambda: pipe)
        with mock.patch.object(self.module.lanying_redis, 'get_redis_connection', return_value=redis), \
                mock.patch.object(self.module.lanying_redis, 'redis_hgetall', create=True, side_effect=lambda p, k: dict(state)):
            self.assertFalse(self.module.transition_run_dispatch('app', 'run', 'old-delivery'))
            self.assertTrue(self.module.transition_run_dispatch('app', 'run', 'current'))
            self.assertFalse(self.module.cancel_unclaimed_run('app', 'run', 'current'))
            self.assertEqual(state['dispatch_state'], 'claimed')
            self.assertTrue(self.module.transition_run_dispatch('app', 'run', 'current'))

    def test_material_patch_uses_mysql_and_omission_preserves_references(self):
        current = task()
        materials = types.SimpleNamespace(MaterialError=ValueError, set_references=mock.Mock(
            side_effect=lambda *args, **kwargs: kwargs['persist_owner']()))
        with mock.patch.dict(sys.modules, {'lanying_seenical_materials': materials}), \
                mock.patch.object(self.module, 'get_task', return_value=current), \
                mock.patch.object(self.module, 'validate_task_chatbot', return_value={'result': 'ok'}), \
                mock.patch.object(self.module, 'update_task_field'):
            for changes in [{'name': 'Renamed'}, {'reference_document_ids': []}, {'reference_document_ids': ['1-1']}]:
                redis = FakeRedis(4)
                materials.set_references.reset_mock()
                with mock.patch.object(self.module.lanying_redis, 'get_redis_connection', return_value=redis):
                    result = self.module.patch_task('app', 'task', changes)
                self.assertEqual(result['result'], 'ok')
                self.assertNotIn('file_list', redis.hmset_calls[0][1])
                self.assertNotIn('schedule', redis.hmset_calls[0][1])
                self.assertNotIn('reference_document_ids', redis.hmset_calls[0][1])
                if 'reference_document_ids' in changes:
                    materials.set_references.assert_called_once_with('app', 'plan', 'task', changes['reference_document_ids'],
                                                                     persist_owner=mock.ANY)
                else:
                    materials.set_references.assert_not_called()

    def test_material_cleanup_error_does_not_change_terminal_generation_result(self):
        redis = mock.Mock()
        materials = types.SimpleNamespace(release_owner=mock.Mock(side_effect=RuntimeError('MySQL unavailable')), enqueue=mock.Mock())
        with mock.patch.dict(sys.modules, {'lanying_seenical_materials': materials}), \
                mock.patch.object(self.module.lanying_redis, 'get_redis_connection', return_value=redis):
            self.module.update_task_run_field('app', 'run', 'status', 'success')
        redis.hset.assert_called_once_with(self.module.get_task_run_key('app', 'run'), 'status', 'success')
        materials.enqueue.assert_called_once_with('app')

    def test_run_snapshots_input_and_acquires_materials_before_queueing(self):
        current = dict(task(), reference_document_ids=['1-1'], article_language='zh-hans', publish_language='ja')
        redis = mock.Mock()
        events = []
        def acquire(*args, **kwargs):
            events.append('acquire')
            return list(args[3])
        materials = types.SimpleNamespace(MaterialError=ValueError, set_references=mock.Mock(side_effect=acquire))
        job = types.SimpleNamespace(apply_async=mock.Mock(side_effect=lambda *a, **k: events.append('queue')))
        with mock.patch.dict(sys.modules, {'lanying_seenical_materials': materials,
                                          'lanying_tasks': types.SimpleNamespace(grow_ai_run_task=job)}), \
                mock.patch.object(self.module, 'get_task', return_value=current), \
                mock.patch.object(self.module, 'generate_task_run_id', return_value='run'), \
                mock.patch.object(self.module, 'generate_dummy_user_id', return_value='9'), \
                mock.patch.object(self.module, '_task_run_notification_route', return_value={}), \
                mock.patch.object(self.module, 'set_admin_token'), \
                mock.patch.object(self.module.lanying_redis, 'get_redis_connection', return_value=redis):
            current['site_id_list'] = [7, '8']
            for source, enabled, expected in [(True, 'on', ['7', '8']), (False, 'on', []), (True, 'off', [])]:
                redis.reset_mock()
                materials.set_references.reset_mock()
                events.clear()
                current['auto_deploy'] = enabled
                result = self.module.run_task('app', 'task', adopt_seenical=source,
                                              expected_reference_document_ids=['1-1'] if source else None)
                self.assertEqual(result['result'], 'ok')
                fields = redis.hmset.call_args_list[0].args[1]
                self.assertEqual(expected, json.loads(fields['auto_upgrade_site_ids']))
                self.assertEqual(['7', '8'] if enabled == 'on' else [], json.loads(fields['auto_publish_site_ids']))
        self.assertEqual(result['result'], 'ok')
        self.assertEqual(events, ['acquire', 'queue'])
        materials.set_references.assert_called_once_with('app', 'run', 'run', ['1-1'], ready_only=True)
        run = {'start_from': 0}
        for call in redis.hmset.call_args_list:
            run.update(call.args[1])
        self.assertEqual([], json.loads(run['auto_upgrade_site_ids']))
        snapshot = json.loads(run['material_input_snapshot'])
        current['publish_language'] = 'en'
        self.assertEqual('zh-hans', run['article_language'])
        self.assertEqual('ja', self.module.site_languages.publication_language(run, 'en'))
        current['article_prompt'] = 'Changed after enqueue'
        current['reference_document_ids'].clear()
        current['title_reuse'] = 'off'
        self.assertEqual(snapshot['article_prompt'], 'Old article prompt')
        self.assertEqual(snapshot['reference_document_ids'], ['1-1'])
        self.assertEqual(snapshot['file_list'], [])
        self.assertEqual(snapshot['title_reuse'], 'on')
        # The worker must use this run's policy, not the edited plan's policy.
        redis.hexists.return_value = False
        with mock.patch.object(self.module, 'get_task_run', return_value=run), \
                mock.patch.object(self.module, 'get_task', return_value=current), \
                mock.patch.object(self.module.lanying_chatbot, 'get_chatbot', return_value={'user_id': '9'}, create=True), \
                mock.patch.object(self.module.lanying_redis, 'get_redis_connection', return_value=redis), \
                mock.patch.object(self.module, 'parse_file_keywords', return_value=[]), \
                mock.patch.object(self.module, 'find_title', return_value={'result': 'error', 'message': 'stop'}) as find, \
                mock.patch.object(self.module, 'make_task_run_result_zip_file'):
            self.module.do_run_task_internal('app', 'run', False)
        self.assertEqual(find.call_args.args[4], 'on')

    def test_publication_edit_checks_switch_and_destination_together(self):
        module = self.module
        current = dict(task(), site_id_list=['A'], publish_language='auto')
        expected = dict(auto_deploy='off', site_id_list=['A'], target_dir='/articles', publish_language='zh-hans')
        redis = mock.MagicMock()
        pipe = redis.pipeline.return_value.__enter__.return_value
        stored = dict(current, create_time='1')
        changes = {'target_dir': '/wiki'}
        with mock.patch.object(module, 'get_task', return_value=current), \
                mock.patch.object(module.lanying_redis, 'get_redis_connection', return_value=redis), \
                mock.patch.object(module.lanying_redis, 'redis_hgetall', create=True, return_value=stored), \
                mock.patch.object(module, 'validate_task_chatbot', return_value={'result': 'ok'}):
            for key, value in [('auto_deploy', 'on'), ('site_id_list', ['B']),
                               ('target_dir', '/qa'), ('publish_language', 'en')]:
                stale = module.patch_task('app', 'task', changes, expected_publication={**expected, key: value})
                self.assertEqual(module.PUBLICATION_CONFLICT, stale['message'])
            redis.pipeline.assert_not_called()
            stored['revision'] += 1
            raced = module.patch_task('app', 'task', changes, expected_publication=expected)
            self.assertEqual(module.PUBLICATION_CONFLICT, raced['message'])
            pipe.hmset.assert_not_called()
            stored['revision'] = current['revision']
            result = module.patch_task('app', 'task', changes, expected_publication=expected)
            self.assertEqual('ok', result['result'])
            pipe.execute.assert_called_once()
            fields = pipe.hmset.call_args.args[1]
            self.assertEqual('/wiki', fields['target_dir'])
            self.assertFalse({'expected_publication', 'auto_deploy', 'site_id_list', 'keywords'} & fields.keys())

    def test_language_edit_checks_revision_even_when_effective_language_matches(self):
        current = dict(task(5), publish_language='auto')
        original = dict(auto_deploy='off', site_id_list=[], target_dir='/articles', publish_language='zh-hans')
        redis = mock.MagicMock()
        with mock.patch.object(self.module, 'get_task', return_value=current), \
                mock.patch.object(self.module, 'validate_task_chatbot', return_value={'result': 'ok'}), \
                mock.patch.object(self.module.lanying_redis, 'get_redis_connection', return_value=redis), \
                mock.patch.object(self.module.lanying_redis, 'redis_hgetall', create=True, return_value=dict(current, create_time='1')):
            for field in ('article_language', 'publish_language'):
                stale = self.module.patch_task('app', 'task', {field: 'en'}, expected_publication=dict(original, revision=4))
                self.assertEqual(self.module.PUBLICATION_CONFLICT, stale['message'])
            redis.pipeline.assert_not_called()
            for guard in (dict(original, revision=5), original):
                result = self.module.patch_task('app', 'task', {'article_language': 'en'}, expected_publication=guard)
                self.assertEqual('ok', result['result'])

    def test_approved_plan_patch_checks_both_preview_and_write_revision(self):
        current = dict(task(5), cycle_type='none', cycle_interval=3600)
        redis = FakeRedis(6)
        with mock.patch.object(self.module, "get_task", return_value=current), mock.patch.object(
                self.module, "validate_task_chatbot", return_value={"result": "ok"}), mock.patch.object(
                self.module.lanying_redis, "get_redis_connection", return_value=redis), mock.patch.object(
                self.module, "lanying_schedule") as scheduler:
            for changes in ({"cycle_type": "cycle"}, {"article_language": "en"}, {"target_dir": "/wiki"}):
                for revision in (4, 5):
                    result = self.module.patch_task("app", "task", changes, expected_plan_revision=revision)
                    self.assertEqual(self.module.PUBLICATION_CONFLICT, result["message"])
            self.assertFalse(redis.hmset_calls)
            scheduler.create_schedule.assert_not_called()
            redis.pipeline_value.revision = 5
            result = self.module.patch_task("app", "task", {"name": "New"}, expected_plan_revision=5)
            self.assertEqual("ok", result["result"])
            self.assertEqual(6, result["data"]["revision"])

    def test_cycle_start_checks_revision_before_creating_a_timer(self):
        current = dict(task(5), cycle_type='none', cycle_interval=3600, schedule='on')
        original = dict(auto_deploy='off', site_id_list=[], target_dir='/articles', publish_language='zh-hans')
        changed = dict(current, cycle_type='cycle', revision=6)
        redis = mock.MagicMock()
        pipe = redis.pipeline.return_value.__enter__.return_value
        with mock.patch.object(self.module, 'get_task', side_effect=[current, current, current, changed, changed]), \
                mock.patch.object(self.module, 'validate_task_chatbot', return_value={'result': 'ok'}), \
                mock.patch.object(self.module.lanying_redis, 'get_redis_connection', return_value=redis), \
                mock.patch.object(self.module.lanying_redis, 'redis_hgetall', create=True, return_value=dict(current, create_time='1')), \
                mock.patch.object(self.module, 'lanying_schedule') as scheduler:
            for stale in (original, dict(original, revision=4)):
                result = self.module.patch_task('app', 'task', {'cycle_type': 'cycle'}, expected_publication=stale)
                self.assertEqual(self.module.PUBLICATION_CONFLICT, result['message'])
            pipe.execute.assert_not_called()
            scheduler.create_schedule.assert_not_called()
            result = self.module.patch_task('app', 'task', {'cycle_type': 'cycle'},
                                            expected_publication=dict(original, revision=5))
            self.assertEqual('ok', result['result'])
            pipe.execute.assert_called_once()
            scheduler.create_schedule.assert_called_once_with(3600, 'lanying_grow_ai', {'app_id': 'app', 'task_id': 'task'})

    def test_pause_and_partial_edit_from_same_revision_advance_twice(self):
        current = task(revision=4, schedule='on')
        redis = FakeRedis(4)
        with mock.patch.object(self.module, 'get_task', return_value=current), \
                mock.patch.object(self.module, 'validate_task_chatbot', return_value={'result': 'ok'}), \
                mock.patch.object(self.module.lanying_redis, 'get_redis_connection', return_value=redis):
            self.module.set_task_schedule('app', 'task', 'off')
            self.assertEqual(5, redis.pipeline_value.revision)
            result = self.module.patch_task('app', 'task', {'article_count': 25})
            self.assertEqual(6, result['data']['revision'])
            self.assertEqual('off', redis.hmset_calls[0][1]['schedule'])
            self.assertEqual(25, redis.hmset_calls[1][1]['article_count'])
            for _, fields in redis.hmset_calls:
                self.assertNotIn('revision', fields)

    def test_empty_topics_block_run_but_allow_saving_draft(self):
        grow = self.module
        current = dict(task(), cycle_type='none', keywords=' \n\t')
        setting = grow._task_setting_from_info('app', current)
        with mock.patch.object(grow, 'validate_task_chatbot', return_value={'result': 'ok'}), \
                mock.patch.object(grow, 'set_admin_token'), \
                mock.patch.object(grow, 'generate_task_id', return_value='task') as create, \
                mock.patch.object(grow, 'get_task', return_value=current), \
                mock.patch.object(grow, 'generate_task_run_id') as allocate, \
                mock.patch.object(grow.lanying_redis, 'get_redis_connection', return_value=mock.Mock()):
            self.assertEqual(grow.create_task(setting)['message'], 'article title not exist')
            create.assert_not_called()
            self.assertEqual(grow.create_task(setting, run_immediately=False)['result'], 'ok')
            self.assertEqual(grow.run_task('app', 'task')['message'], 'article title not exist')
            allocate.assert_not_called()

    def test_empty_cycle_cannot_resume_until_topics_are_saved(self):
        grow = self.module
        current = dict(task(), keywords=' \n\t')
        with mock.patch.object(grow, 'get_task', return_value=current), \
                mock.patch.object(grow, '_save_task_revision') as snapshot, \
                mock.patch.object(grow.lanying_redis, 'get_redis_connection'), \
                mock.patch.object(grow, '_write_task_fields') as write:
            self.assertIn('Loop changed', grow.set_task_schedule('app', 'task', 'on', expected_revision=3)['message'])
            for revision in (None, 4):
                result = grow.set_task_schedule('app', 'task', 'on', expected_revision=revision)
                self.assertEqual({'result': 'error', 'message': 'article title not exist'}, result)
            snapshot.assert_not_called()
            write.assert_not_called()
            for topics in [dict(keywords='New'), dict(keywords='', file_list=[{'url': 'titles'}])]:
                current.update(topics)
                self.assertEqual('ok', grow.set_task_schedule('app', 'task', 'on', expected_revision=4)['result'])
            current.update(schedule='on', file_list=[])
            self.assertEqual('ok', grow.set_task_schedule('app', 'task', 'off')['result'])
            self.assertEqual(['on', 'on', 'off'], [call.args[2]['schedule'] for call in write.call_args_list])

    def test_empty_scheduled_pool_pauses_without_creating_run(self):
        grow = self.module
        current = dict(task(schedule='on'), keywords='', schedule_template='seenical')
        with mock.patch.object(grow, 'get_task', return_value=current), \
                mock.patch.object(grow, 'set_task_schedule') as pause, \
                mock.patch.object(grow, 'generate_task_run_id') as allocate:
            grow.run_task('app', 'task', expected_run_revision=3)
            pause.assert_not_called()
            grow.run_task('app', 'task', expected_run_revision=4)
            pause.assert_called_once_with('app', 'task', 'off', 'article titles are exhausted',
                                          adopt_seenical=True, expected_revision=4)
            allocate.assert_not_called()

    def test_retry_cannot_replay_empty_snapshot_after_adding_titles(self):
        grow = self.module
        run = {'status': 'error', 'material_input_snapshot': json.dumps({'keywords': '', 'file_list': []})}
        with mock.patch.dict(sys.modules, {'lanying_seenical_materials': types.SimpleNamespace(MaterialError=ValueError)}), \
                mock.patch.object(grow, 'get_task_run', return_value=run), \
                mock.patch.object(grow, 'get_task', return_value=task()), \
                mock.patch.object(grow, 'prepare_run_materials') as prepare, \
                mock.patch.object(grow.lanying_redis, 'get_redis_connection') as redis:
            result = grow.task_run_retry('app', 'run')
            self.assertEqual(result['result'], 'error')
            self.assertIn('start a new run', result['message'])
            prepare.assert_not_called()
            redis.assert_not_called()
        self.assertTrue(grow.has_title_source('', [{'url': 'titles'}]))

    def test_save_and_run_rejects_edits_after_console_refresh(self):
        with mock.patch.object(self.module, 'get_task', return_value=task(revision=5)), \
                mock.patch.object(self.module, 'generate_task_run_id') as create:
            result = self.module.run_task('app', 'task', expected_run_revision=4)
            self.assertIn('Loop changed before run', result['message'])
            create.assert_not_called()

    def test_run_rejects_changed_session_materials_before_creating_batch(self):
        with mock.patch.object(self.module, 'get_task') as read, \
                mock.patch.object(self.module, 'generate_task_run_id') as create:
            for approved, actual in [([], ['1-1']), (['1-1'], []), (['1-1'], ['1-2'])]:
                read.return_value = dict(task(revision=4), reference_document_ids=actual)
                result = self.module.run_task('app', 'task', expected_run_revision=4,
                                              expected_reference_document_ids=approved)
                self.assertIn('Loop changed before run', result['message'])
            create.assert_not_called()

    def test_title_pool_checks_original_and_watched_values_before_saving(self):
        from redis.exceptions import WatchError

        module = self.module
        original = dict(task(), keywords='A\r\nB ', file_list=[{'url': 'existing'}])
        redis = mock.MagicMock()
        pipe = redis.pipeline.return_value.__enter__.return_value
        stored = dict(original, create_time='1')
        changes = {'keywords': '', 'cycle_interval': 3600}
        with mock.patch.object(module, 'get_task', return_value=original), \
                mock.patch.object(module.lanying_redis, 'get_redis_connection', return_value=redis), \
                mock.patch.object(module.lanying_redis, 'redis_hgetall', create=True, return_value=stored), \
                mock.patch.object(module, 'validate_task_chatbot', return_value={'result': 'ok'}), \
                mock.patch.object(module, 'update_task_field') as update:
            for invalid in ({}, {'name': 'Edited'}, {'keywords': ['bad']}):
                self.assertEqual('error', module.patch_task('app', 'task', invalid, expected_keywords='')['result'])
            for previous in ('', 'A\nB ', 'A\r\nB', 'A'):
                stale = module.patch_task('app', 'task', changes, expected_keywords=previous)
                self.assertEqual(module.TITLE_POOL_CONFLICT, stale['message'])
            redis.pipeline.assert_not_called()
            stored['keywords'] = 'A\r\nB \nC'
            raced = module.patch_task('app', 'task', changes, expected_keywords=original['keywords'])
            self.assertEqual(module.TITLE_POOL_CONFLICT, raced['message'])
            pipe.hmset.assert_not_called()
            stored['keywords'] = original['keywords']
            pipe.execute.side_effect = WatchError()
            raced = module.patch_task('app', 'task', changes, expected_keywords=original['keywords'])
            self.assertEqual(module.TITLE_POOL_CONFLICT, raced['message'])
            update.assert_not_called()
            redis.hmset.assert_not_called()

    def test_guarded_title_edit_preserves_file_cursor_and_paused_schedule(self):
        module = self.module
        for before, after in (('', '新标题'), ('A\nB', ''), ('A', 'A\nB')):
            current = dict(task(), keywords=before, file_list=[{'url': 'existing'}], article_cursor=1)
            updated = dict(current, keywords=after)
            redis = mock.MagicMock()
            pipe = redis.pipeline.return_value.__enter__.return_value
            with mock.patch.object(module, 'get_task', side_effect=[current, updated, updated]), \
                    mock.patch.object(module.lanying_redis, 'get_redis_connection', return_value=redis), \
                    mock.patch.object(module.lanying_redis, 'redis_hgetall', create=True, return_value=dict(current, create_time='1')), \
                    mock.patch.object(module, 'validate_task_chatbot', return_value={'result': 'ok'}), \
                    mock.patch.object(module, 'handle_task_file_list') as files, \
                    mock.patch.object(module, 'update_task_field') as update:
                result = module.patch_task('app', 'task', {'keywords': after}, expected_keywords=before)
            self.assertEqual('ok', result['result'])
            pipe.watch.assert_called_once()
            pipe.execute.assert_called_once()
            fields = pipe.hmset.call_args.args[1]
            self.assertEqual(after, fields['keywords'])
            self.assertFalse({'file_list', 'article_cursor', 'expected_keywords', 'schedule',
                              'cycle_interval', 'auto_deploy', 'site_id_list'} & fields.keys())
            files.assert_not_called()
            update.assert_not_called()
            redis.hmset.assert_not_called()

    def test_writing_preference_patch_rejects_races_and_clears_legacy_rules(self):
        from redis.exceptions import WatchError

        module = self.module
        legacy = ('内容主题：\n产品介绍\n\n自定义提示词（兼容旧数据）：\n先写 FAQ'
                  '\n\nSeenical 会话上下文：Agent A')
        original = dict(task(), prompt=legacy, article_prompt='', article_language_scoped='off')
        updated = dict(original, prompt='产品介绍')
        self.assertEqual(('产品介绍', '先写 FAQ'), module.split_legacy_writing_prompt(legacy))
        self.assertEqual(('Unrelated prompt', None), module.split_legacy_writing_prompt('Unrelated prompt'))
        redis = mock.MagicMock()
        pipeline = redis.pipeline.return_value.__enter__.return_value
        stored = {'create_time': '1', 'revision': str(original['revision']), 'prompt': legacy}
        with mock.patch.object(module, 'get_task', return_value=original) as read_task, \
                mock.patch.object(module.lanying_redis, 'get_redis_connection', return_value=redis), \
                mock.patch.object(module.lanying_redis, 'redis_hgetall', create=True, return_value=stored), \
                mock.patch.object(module, 'validate_task_chatbot', return_value={'result': 'ok'}):
            stale = module.patch_task('app', 'task', {'article_prompt': ''}, expected_article_prompt='old draft')
            self.assertEqual(module.WRITING_PREFERENCES_CONFLICT, stale['message'])
            redis.pipeline.assert_not_called()
            pipeline.execute.side_effect = WatchError()
            raced = module.patch_task('app', 'task', {'article_prompt': ''}, expected_article_prompt='先写 FAQ')
            self.assertEqual(module.WRITING_PREFERENCES_CONFLICT, raced['message'])
            pipeline.execute.side_effect = None
            read_task.side_effect = [original, updated, updated]
            result = module.patch_task('app', 'task', {'article_prompt': ''}, expected_article_prompt='先写 FAQ')
        self.assertEqual('ok', result['result'])
        submitted = pipeline.hmset.call_args.args[1]
        self.assertEqual('', submitted['article_prompt'])
        self.assertEqual('产品介绍', submitted['prompt'])
        self.assertNotIn('schedule', submitted)
        redis.hmset.assert_not_called()

    def test_full_editor_patch_guards_both_settings_and_material_references(self):
        from redis.exceptions import WatchError

        module = self.module
        original = task()
        changes = {'prompt': 'Edited topic', 'article_prompt': 'Proposed preference', 'reference_document_ids': ['1-1']}
        redis = mock.MagicMock()
        pipeline = redis.pipeline.return_value.__enter__.return_value
        stored = dict(original, create_time='1')
        references = []

        def set_references(app_id, owner_type, owner_id, values, persist_owner):
            persist_owner()
            references[:] = values

        materials = types.SimpleNamespace(MaterialError=ValueError, set_references=mock.Mock(side_effect=set_references))
        with mock.patch.dict(sys.modules, {'lanying_seenical_materials': materials}), \
                mock.patch.object(module, 'get_task', return_value=original), \
                mock.patch.object(module.lanying_redis, 'get_redis_connection', return_value=redis), \
                mock.patch.object(module.lanying_redis, 'redis_hgetall', create=True, return_value=stored), \
                mock.patch.object(module, 'validate_task_chatbot', return_value={'result': 'ok'}):
            stale = module.patch_task('app', 'task', changes, expected_article_prompt='stale')
            self.assertEqual(module.WRITING_PREFERENCES_CONFLICT, stale['message'])
            materials.set_references.assert_not_called()
            pipeline.execute.side_effect = WatchError()
            raced = module.patch_task('app', 'task', changes, expected_article_prompt=original['article_prompt'])
            self.assertEqual(module.WRITING_PREFERENCES_CONFLICT, raced['message'])
            self.assertEqual([], references)
            pipeline.execute.side_effect = None
            result = module.patch_task('app', 'task', changes, expected_article_prompt=original['article_prompt'])
            self.assertEqual('ok', result['result'])
        submitted = pipeline.hmset.call_args.args[1]
        self.assertEqual(changes['prompt'], submitted['prompt'])
        self.assertEqual(changes['article_prompt'], submitted['article_prompt'])
        self.assertEqual(changes['reference_document_ids'], references)
        self.assertNotIn('schedule', submitted)
        redis.hmset.assert_not_called()

    def test_task_read_preserves_the_difference_between_cleared_and_unsaved_prompt(self):
        with mock.patch.object(self.module.lanying_redis, 'redis_hgetall', create=True) as read, \
                mock.patch.dict(sys.modules, {
                    'lanying_seenical_materials': types.SimpleNamespace(reference_ids=lambda *args: [])
                }):
            read.side_effect = [{'create_time': '1'}, {'create_time': '1', 'article_prompt': ''}]
            for saved in (False, True):
                result = self.module.get_task('app', 'task')
                self.assertEqual('', result['article_prompt'])
                self.assertIs(saved, result['article_prompt_saved'])
                self.assertEqual(0, result['revision'])

    def test_patch_only_writes_requested_fields_and_keeps_paused_schedule(self):
        current = task()
        updated = dict(current, article_prompt="New article prompt", revision=5)
        redis = FakeRedis(4)
        with mock.patch.object(self.module, "get_task", side_effect=[current, updated, updated]), mock.patch.object(
                self.module, "validate_task_chatbot", return_value={"result": "ok"}), mock.patch.object(
                self.module.lanying_redis, "get_redis_connection", return_value=redis), mock.patch.object(
                self.module, "update_task_field") as update_field:
            result = self.module.patch_task(
                "app", "task", {"article_prompt": "New article prompt"},
                expected_revision=4, request_id="request-1")

        self.assertEqual("ok", result["result"])
        written = redis.hmset_calls[0][1]
        self.assertEqual("New article prompt", written["article_prompt"])
        self.assertNotIn("revision", written)
        self.assertEqual(5, result["data"]["revision"])
        self.assertNotIn("schedule", written)
        self.assertEqual("off", result["data"]["task"]["schedule"])
        update_field.assert_not_called()

    def test_run_counts_matching_typed_and_file_titles_once_when_reuse_is_off(self):
        run = {'task_id': 'task', 'article_count': 1, 'cycle_type': 'none', 'start_from': 0}
        redis = mock.Mock()
        redis.hexists.return_value = False
        for reuse, expected in [('off', ['Same', 'Another']), ('on', ['Same', 'Same', 'Another'])]:
            with self.subTest(title_reuse=reuse), \
                    mock.patch.object(self.module, 'get_task_run', return_value=run), \
                    mock.patch.object(self.module, 'get_task', return_value=dict(task(), title_reuse=reuse, keywords='Same')), \
                    mock.patch.object(self.module.lanying_chatbot, 'get_chatbot', return_value={'user_id': '9'}, create=True), \
                    mock.patch.object(self.module.lanying_redis, 'get_redis_connection', return_value=redis), \
                    mock.patch.object(self.module, 'parse_file_keywords', return_value=['Same', 'Another']), \
                    mock.patch.object(self.module, 'update_task_run_field') as update, \
                    mock.patch.object(self.module, 'find_title', return_value={'result': 'error', 'message': 'stop'}) as find, \
                    mock.patch.object(self.module, 'make_task_run_result_zip_file'):
                self.module.do_run_task_internal('app', 'run', False)
            self.assertEqual(expected, find.call_args.args[3])
            update.assert_called_once_with('app', 'run', 'article_count', len(expected))

    def test_title_edit_keeps_recurring_schedule_and_its_next_run_time(self):
        current = dict(task(), cycle_type='cycle', cycle_interval=3600, schedule_id='timer', keywords='Old title')
        updated = dict(current, keywords='New title', revision=5)
        redis = FakeRedis(4)
        schedule = mock.Mock()
        with mock.patch.object(self.module, 'get_task', side_effect=[current, updated, updated]), \
                mock.patch.object(self.module, 'validate_task_chatbot', return_value={'result': 'ok'}), \
                mock.patch.object(self.module.lanying_redis, 'get_redis_connection', return_value=redis), \
                mock.patch.object(self.module, 'lanying_schedule', schedule):
            result = self.module.patch_task('app', 'task', {
                'keywords': 'New title', 'file_list': [], 'cycle_type': 'cycle', 'cycle_interval': 3600
            })

        self.assertEqual('off', result['data']['task']['schedule'])
        self.assertNotIn('schedule', redis.hmset_calls[0][1])
        self.assertEqual([], schedule.mock_calls)

    def test_legacy_title_file_history_blocks_matching_title_in_original_language(self):
        redis = mock.Mock()
        legacy_key = self.module.article_title_used_key('app', 'task')
        redis.hexists.side_effect = lambda key, title: key == legacy_key and title == 'Same\n'
        with mock.patch.object(self.module.lanying_redis, 'get_redis_connection', return_value=redis):
            self.assertTrue(self.module.is_article_title_used('app', 'task', 'Same'))
            self.assertTrue(self.module.is_article_title_used('app', 'task', 'Same', 'en', 'on', 'en'))
            self.assertFalse(self.module.is_article_title_used('app', 'task', 'Same', 'zh-hans', 'on', 'en'))

    def test_file_titles_remove_line_endings_before_counting_characters(self):
        boundary = '中' * 999
        files = [{'url': 'https://file.example.test/titles'}]
        with mock.patch.object(self.module, 'get_task_file_info', return_value={'object_name': 'titles'}), \
                mock.patch.object(self.module.lanying_utils, 'get_temp_filename', return_value='titles.txt', create=True), \
                mock.patch.object(self.module.lanying_file_storage, 'download', return_value={'result': 'ok'}, create=True), \
                mock.patch.object(self.module, 'readlines_auto', return_value=['Title\r\n', boundary + '\n', '\n']):
            self.assertEqual(['Title', boundary], self.module.parse_file_keywords('app', 'task', files))

    def test_title_file_without_utf16_bom_can_use_gb18030(self):
        with tempfile.TemporaryDirectory() as directory:
            filename = pathlib.Path(directory) / 'titles.txt'
            filename.write_bytes('文章标题\r\n'.encode('gb18030'))
            self.assertEqual([(1, '文章标题')], list(self.module.iter_file_title_lines(filename)))

    def test_empty_or_overlong_title_file_is_rejected_before_it_is_saved(self):
        files = [{'url': 'https://file.example.test/titles'}]
        with mock.patch.object(self.module, 'get_task_file_info', return_value=None), \
                mock.patch.object(self.module.lanying_utils, 'get_temp_filename', return_value='titles.txt', create=True), \
                mock.patch.object(self.module, 'get_dummy_lanying_connector', return_value={}), \
                mock.patch.object(self.module.lanying_chatbot, 'get_default_user_id', return_value='1', create=True), \
                mock.patch.object(self.module.lanying_im_api, 'download_url', return_value={'result': 'ok'}, create=True), \
                mock.patch.object(self.module, 'readlines_auto') as lines, \
                mock.patch.object(self.module, 'generate_task_file_object_name', return_value='titles.txt'), \
                mock.patch.object(self.module.lanying_file_storage, 'upload', create=True) as upload, \
                mock.patch.object(self.module, 'set_task_file_info') as save:
            for content, message in [
                    (['Valid\n', '\n', 'x' * 1000 + '\n'], 'Title file line 3 exceeds 999 characters'),
                    ([' \r\n', '\t', '\u3000'], 'Title file contains no topics'),
                    ([], 'Title file contains no topics')]:
                lines.return_value = content
                result = self.module.handle_task_file_list('app', 'task', files)
                self.assertEqual({'result': 'error', 'message': message}, result)
            upload.assert_not_called()
            save.assert_not_called()
            lines.return_value = ['  ', 'Valid\n']
            upload.return_value = {'result': 'ok'}
            self.assertEqual('ok', self.module.handle_task_file_list('app', 'task', files)['result'])
            upload.assert_called_once()
            save.assert_called_once()

    def test_stale_revision_does_not_block_last_write_wins_update(self):
        current = task(revision=7)
        updated = dict(current, article_language="en", revision=8)
        redis = FakeRedis(7)
        with mock.patch.object(self.module, "get_task", side_effect=[current, updated, updated]), mock.patch.object(
                self.module, "validate_task_chatbot", return_value={"result": "ok"}), mock.patch.object(
                self.module.lanying_redis, "get_redis_connection", return_value=redis), mock.patch.object(
                self.module, "update_task_field"):
            result = self.module.patch_task(
                "app", "task", {"article_language": "en"}, expected_revision=6)
        self.assertEqual("ok", result["result"])
        self.assertEqual("en", redis.hmset_calls[0][1]["article_language"])

    def test_patch_continues_when_revision_snapshot_cannot_be_saved(self):
        current = task()
        redis = FakeRedis(4)
        with mock.patch.object(self.module, "get_task", return_value=current), mock.patch.object(
                self.module, "validate_task_chatbot", return_value={"result": "ok"}), mock.patch.object(
                self.module.lanying_redis, "get_redis_connection", return_value=redis), mock.patch.object(
                self.module.lanying_agent_tools_storage, "save_seenical_config_revision",
                return_value={"result": "error"}):
            result = self.module.patch_task(
                "app", "task", {"article_prompt": "New article prompt"},
                expected_revision=4, request_id="request-1")

        self.assertEqual("ok", result["result"])
        self.assertEqual("New article prompt", redis.hmset_calls[0][1]["article_prompt"])

    def test_durable_revision_excludes_file_urls_and_deploy_payload(self):
        snapshot = self.module._task_revision_snapshot(task())
        self.assertNotIn("file_list", snapshot)
        self.assertNotIn("deploy", snapshot)
        self.assertEqual("Old article prompt", snapshot["article_prompt"])

    def test_task_result_list_pages_across_runs_and_adds_parent_ids(self):
        run_results = {
            "run-2": [
                {"article_id": "run-2-2", "create_time": 22, "title": "second"},
                {"article_id": "run-2-1", "create_time": 21, "title": "first"},
            ],
            "run-1": [
                {"article_id": "run-1-1", "create_time": 11, "title": "older"},
            ],
        }

        def get_results(app_id, run_id):
            return {"result": "ok", "data": {"list": run_results[run_id]}}

        with mock.patch.object(self.module, "get_task_run_id_list", return_value=["run-2", "run-1"]), mock.patch.object(
                self.module, "get_task_run_result_list", side_effect=get_results):
            first = self.module.get_task_result_list("app", "task", 2)
            second = self.module.get_task_result_list("app", "task", 2, first["data"]["next"])

        self.assertTrue(first["data"]["has_more"])
        self.assertTrue(first["data"]["next"])
        self.assertNotIn("run-2", first["data"]["next"])
        self.assertEqual(["run-2-2", "run-2-1"], [item["article_id"] for item in first["data"]["list"]])
        self.assertEqual("task", first["data"]["list"][0]["task_id"])
        self.assertEqual("run-2", first["data"]["list"][0]["task_run_id"])
        self.assertFalse(second["data"]["has_more"])
        self.assertEqual(["run-1-1"], [item["article_id"] for item in second["data"]["list"]])

    def test_task_result_cursor_remains_stable_when_new_run_is_prepended(self):
        run_results = {
            "run-3": [{"article_id": "run-3-1", "create_time": 31}],
            "run-2": [
                {"article_id": "run-2-2", "create_time": 22},
                {"article_id": "run-2-1", "create_time": 21},
            ],
            "run-1": [{"article_id": "run-1-1", "create_time": 11}],
        }

        def get_results(app_id, run_id):
            return {"result": "ok", "data": {"list": run_results[run_id]}}

        with mock.patch.object(self.module, "get_task_run_id_list", return_value=["run-2", "run-1"]), mock.patch.object(
                self.module, "get_task_run_result_list", side_effect=get_results):
            first = self.module.get_task_result_list("app", "task", 1)
        run_results["run-2"].insert(0, {"article_id": "run-2-3", "create_time": 23})
        with mock.patch.object(self.module, "get_task_run_id_list", return_value=["run-3", "run-2", "run-1"]), mock.patch.object(
                self.module, "get_task_run_result_list", side_effect=get_results):
            second = self.module.get_task_result_list("app", "task", 1, first["data"]["next"])

        self.assertEqual(["run-2-2"], [item["article_id"] for item in first["data"]["list"]])
        self.assertEqual(["run-2-1"], [item["article_id"] for item in second["data"]["list"]])

    def test_task_result_list_rejects_invalid_cursor_and_limit(self):
        self.assertEqual("error", self.module.get_task_result_list("app", "task", 0)["result"])
        self.assertEqual("error", self.module.get_task_result_list("app", "task", 50, "bad")["result"])

    def test_deployment_rollback_requires_unchanged_branch_and_rotates_versions(self):
        current = "a" * 40
        previous = "b" * 40
        site = {
            "site_id": "site-1", "github_base_branch": "main",
            "current_deploy_commit_sha": current,
            "previous_deploy_commit_sha": previous,
        }

        class Lock:
            def __enter__(inner_self):
                return inner_self

            def __exit__(inner_self, *args):
                return False

        response = types.SimpleNamespace(
            status_code=200, json=lambda: {"object": {"sha": current}})
        redis = types.SimpleNamespace(lock=lambda *args, **kwargs: Lock())
        context = {
            "result": "ok", "site": site, "repository": "owner/repo",
            "api_url": "https://api.github.test/repos/owner/repo", "headers": {},
        }
        with mock.patch.object(self.module, "track_site_build"), mock.patch.object(
                self.module, "get_site_github_context", return_value=context), mock.patch.object(
                self.module.lanying_redis, "get_redis_connection", return_value=redis), mock.patch.object(
                self.module.requests, "get", return_value=response, create=True), mock.patch.object(
                self.module.requests, "patch", return_value=response, create=True) as patch_ref, mock.patch.object(
                self.module, "update_site_field") as update_field:
            result = self.module.rollback_site_deployment("app", "site-1")

        self.assertEqual("ok", result["result"])
        self.assertEqual({"sha": previous, "force": True}, patch_ref.call_args.kwargs["json"])
        update_field.assert_any_call("app", "site-1", "current_deploy_commit_sha", previous)
        update_field.assert_any_call("app", "site-1", "previous_deploy_commit_sha", current)

    def test_deployment_rollback_recovers_publish_interrupted_after_branch_move(self):
        pending = "c" * 40
        previous = "d" * 40
        site = {
            "site_id": "site-1", "github_base_branch": "main",
            "current_deploy_commit_sha": "",
            "pending_deploy_commit_sha": pending,
            "previous_deploy_commit_sha": previous,
        }

        class Lock:
            def __enter__(inner_self):
                return inner_self

            def __exit__(inner_self, *args):
                return False

        response = types.SimpleNamespace(
            status_code=200, json=lambda: {"object": {"sha": pending}})
        redis = types.SimpleNamespace(lock=lambda *args, **kwargs: Lock())
        context = {
            "result": "ok", "site": site, "repository": "owner/repo",
            "api_url": "https://api.github.test/repos/owner/repo", "headers": {},
        }
        with mock.patch.object(self.module, "track_site_build"), mock.patch.object(
                self.module, "get_site_github_context", return_value=context), mock.patch.object(
                self.module.lanying_redis, "get_redis_connection", return_value=redis), mock.patch.object(
                self.module.requests, "get", return_value=response, create=True), mock.patch.object(
                self.module.requests, "patch", return_value=response, create=True), mock.patch.object(
                self.module, "update_site_field") as update_field:
            result = self.module.rollback_site_deployment("app", "site-1")

        self.assertEqual("ok", result["result"])
        self.assertEqual(pending, result["data"]["rolled_back_from"])
        update_field.assert_any_call("app", "site-1", "current_deploy_commit_sha", previous)
        update_field.assert_any_call("app", "site-1", "previous_deploy_commit_sha", pending)


class LoopBindingMaterialFailureTest(unittest.TestCase):
    def test_unchanged_binding_does_not_compete_with_scheduled_run(self):
        grow = load_grow_ai()
        redis = mock.Mock()
        materials = mock.Mock()
        binding = dict(chatbot_id='bot', agent_user_id='33', seenical_session_id='session',
                       conversation_type='GROUPCHAT', conversation_id='1001',
                       conversation_name='Child', bound_im_user_id='22')
        stored = dict(binding, app_id='app', task_id='plan-1', status='ACTIVE', revision=3)
        with mock.patch.object(grow.lanying_redis, 'get_redis_connection', return_value=redis), \
                mock.patch.object(grow.lanying_agent_tools_storage, 'get_seenical_loop_conversation_binding',
                                  return_value=stored), \
                mock.patch.object(grow.lanying_agent_tools_storage, 'save_seenical_conversation_binding',
                                  create=True) as save, \
                mock.patch.object(grow.conversation_deletion, 'operation_lock', return_value=nullcontext(False)) as lock, \
                mock.patch.dict(sys.modules, {'lanying_seenical_materials': materials}):
            result = grow.set_loop_conversation_binding('app', 'plan-1', dict(binding, updated_at=123))
            self.assertEqual(result['result'], 'ok')
            lock.assert_not_called()
            redis.set.assert_called_once()
            materials.reference_ids.assert_called_once_with('app', 'plan', 'plan-1')
            for field in binding:
                with self.subTest(field=field):
                    changed = dict(binding, **{field: 'changed'})
                    result = grow.set_loop_conversation_binding('app', 'plan-1', changed)
                    self.assertEqual(result['message'], grow.TASK_WRITE_BUSY)
            save.assert_not_called()
            redis.set.assert_called_once()

    def test_binding_rechecks_agent_under_task_lock_after_im_validation(self):
        grow = load_grow_ai()
        redis = mock.Mock()
        binding = {'chatbot_id': 'original', 'conversation_id': 'group'}
        with mock.patch.object(grow.lanying_redis, 'get_redis_connection', return_value=redis), \
                mock.patch.object(grow.lanying_redis, 'redis_hget', create=True, return_value='new') as read, \
                mock.patch.object(grow.conversation_deletion, 'operation_lock',
                                  side_effect=[nullcontext(False), nullcontext(True)]) as lock, \
                mock.patch.object(grow.lanying_agent_tools_storage, 'save_seenical_conversation_binding',
                                  create=True) as save:
            result = grow.set_loop_conversation_binding('app', 'plan-1', binding)
            self.assertEqual(result['message'], grow.TASK_WRITE_BUSY)
            read.assert_not_called()
            result = grow.set_loop_conversation_binding('app', 'plan-1', binding)
            self.assertEqual(result['result'], 'error')
            lock.assert_called_with('app', 'task', 'plan-1')
            read.assert_called_once_with(redis, grow.get_task_key('app', 'plan-1'), 'chatbot_id')
            save.assert_not_called()
            redis.set.assert_not_called()

    def test_material_failure_keeps_committed_binding_cache_consistent_on_retry(self):
        grow = load_grow_ai()
        old_key = grow.get_loop_conversation_binding_key('app', 'old')
        new_key = grow.get_loop_conversation_binding_key('app', 'new')
        cache = {old_key: 'old-binding'}
        redis = mock.Mock()
        binding = {'chatbot_id': 'bot', 'conversation_id': 'group'}
        redis.delete.side_effect = lambda key: cache.pop(key, None)
        redis.set.side_effect = lambda key, value: cache.__setitem__(key, value)
        materials = types.SimpleNamespace(reference_ids=mock.Mock(
            side_effect=[RuntimeError('material read failed'), []]))
        with mock.patch.object(grow.lanying_agent_tools_storage, 'save_seenical_conversation_binding',
                create=True, side_effect=[
                    {'result': 'ok', 'data': {'unbound_task_ids': ['old']}},
                    {'result': 'ok', 'data': {'unbound_task_ids': []}}]), \
                mock.patch.object(grow.lanying_redis, 'get_redis_connection', return_value=redis), \
                mock.patch.object(grow.lanying_redis, 'redis_hget', create=True, return_value='bot'), \
                mock.patch.dict(sys.modules, {'lanying_seenical_materials': materials}):
            with self.assertRaisesRegex(RuntimeError, 'material read failed'):
                grow.set_loop_conversation_binding('app', 'new', binding)
            self.assertNotIn(old_key, cache)
            self.assertEqual(json.loads(cache[new_key])['conversation_id'], 'group')
            self.assertEqual(grow.set_loop_conversation_binding('app', 'new', binding)['result'], 'ok')
            self.assertNotIn(old_key, cache)


if __name__ == "__main__":
    unittest.main()
