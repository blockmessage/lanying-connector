import json
import unittest
from unittest.mock import MagicMock, call, mock_open, patch

from flask import Flask

import lanying_grow_ai
from services import grow_ai_service


class DummyLock:
    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False


class GrowAIPreviewTest(unittest.TestCase):
    def create_grow_ai_app(self):
        app = Flask(__name__)
        app.register_blueprint(grow_ai_service.bp)
        return app

    def test_resume_checks_both_reviewed_and_watched_revisions(self):
        client = self.create_grow_ai_app().test_client()
        path = '/service/grow_ai/set_task_schedule'
        params = dict(app_id='app', task_id='task', schedule='on', site_template='seenical')
        current = dict(schedule='off', revision=0)
        redis = MagicMock()
        pipe = redis.pipeline.return_value.__enter__.return_value
        with patch.object(grow_ai_service, 'check_access_token_valid', return_value=True), \
                patch.object(lanying_grow_ai, 'get_task', return_value=current), \
                patch.object(lanying_grow_ai, '_save_task_revision'), \
                patch.object(lanying_grow_ai.lanying_redis, 'get_redis_connection', return_value=redis):
            def resume(**extra):
                return client.post(path, json={**params, **extra}).get_json()['code']

            for invalid in (None, False, -1, '0'):
                self.assertEqual(400, resume(expected_revision=invalid))
            current['revision'] = 1
            self.assertEqual(400, resume(expected_revision=0))
            redis.pipeline.assert_not_called()
            current['revision'] = 0
            pipe.hget.return_value = '1'
            self.assertEqual(400, resume(expected_revision=0))
            pipe.hmset.assert_not_called()
            pipe.hget.return_value = '0'
            self.assertEqual(200, resume(expected_revision=0))
            self.assertEqual('seenical', pipe.hmset.call_args.args[1]['schedule_template'])
            self.assertEqual(200, resume())
            current['schedule'] = 'on'
            self.assertEqual(200, resume(schedule='off'))
            self.assertEqual(3, pipe.execute.call_count)

    def test_deployment_status_is_read_only_and_uncached(self):
        client = self.create_grow_ai_app().test_client()
        path = '/grow_ai/deployment_status/' + 'a' * 32
        with patch.object(lanying_grow_ai, 'get_deployment_status', side_effect=['pending', 'succeeded', 'superseded', None]):
            for state in ('pending', 'succeeded'):
                response = client.get(path)
                self.assertEqual({'code': 200, 'data': {'status': state}}, response.get_json())
                self.assertEqual('no-store', response.headers['Cache-Control'])
            self.assertEqual({'status': 'failed', 'outcome': 'superseded', 'message': '已被更新的部署替代'},
                             client.get(path).get_json()['data'])
            self.assertEqual(404, client.get(path).status_code)
            self.assertEqual(405, client.post(path).status_code)
        with patch.object(lanying_grow_ai, 'get_deployment_status', side_effect=lanying_grow_ai.requests.Timeout):
            response = client.get(path)
            self.assertEqual(503, response.status_code)
            self.assertEqual('no-store', response.headers['Cache-Control'])

    def test_download_file_allows_configured_origin(self):
        app = self.create_grow_ai_app()
        with patch.object(lanying_grow_ai, 'get_download_file', return_value={
                'result': 'ok', 'data': {
                    'file_path': '/tmp/article.zip', 'object_name': 'article.zip'
                }
        }), patch.object(
                grow_ai_service, 'send_file',
                side_effect=lambda *args, **kwargs: app.response_class(
                    b'zip content', mimetype='application/zip'
                )):
            for origin in grow_ai_service.GROW_AI_DOWNLOAD_ALLOWED_ORIGINS:
                with self.subTest(origin=origin):
                    response = app.test_client().get(
                        '/service/grow_ai/file/download?file_sign=sign',
                        headers={'Origin': origin}
                    )

                    self.assertEqual(200, response.status_code)
                    self.assertEqual(
                        origin, response.headers['Access-Control-Allow-Origin']
                    )
                    self.assertEqual('Origin', response.headers['Vary'])
                    self.assertIn(
                        'Content-Disposition',
                        response.headers['Access-Control-Expose-Headers']
                    )
                    self.assertNotIn(
                        'Access-Control-Allow-Credentials', response.headers
                    )

    def test_download_file_preflight_does_not_load_file(self):
        app = self.create_grow_ai_app()
        with patch.object(lanying_grow_ai, 'get_download_file') as get_download_file:
            response = app.test_client().options(
                '/service/grow_ai/file/download?file_sign=sign',
                headers={
                    'Origin': 'http://localhost:1024',
                    'Access-Control-Request-Method': 'GET',
                    'Access-Control-Request-Headers': 'Range'
                }
            )

        self.assertEqual(204, response.status_code)
        self.assertEqual(
            'http://localhost:1024',
            response.headers['Access-Control-Allow-Origin']
        )
        self.assertEqual('Range', response.headers['Access-Control-Allow-Headers'])
        get_download_file.assert_not_called()

    def test_download_file_rejects_unconfigured_origin(self):
        app = self.create_grow_ai_app()
        with patch.object(lanying_grow_ai, 'get_download_file', return_value={
                'result': 'error', 'message': 'file not exist'
        }):
            response = app.test_client().get(
                '/service/grow_ai/file/download?file_sign=bad',
                headers={'Origin': 'https://example.com'}
            )

        self.assertEqual(200, response.status_code)
        self.assertNotIn('Access-Control-Allow-Origin', response.headers)
        self.assertEqual('Origin', response.headers['Vary'])

    def test_download_file_error_allows_configured_origin(self):
        app = self.create_grow_ai_app()
        with patch.object(lanying_grow_ai, 'get_download_file', return_value={
                'result': 'error', 'message': 'file not exist'
        }):
            response = app.test_client().get(
                '/service/grow_ai/file/download?file_sign=expired',
                headers={'Origin': 'https://console.seenical.ai'}
            )

        self.assertEqual(200, response.status_code)
        self.assertEqual(
            'https://console.seenical.ai',
            response.headers['Access-Control-Allow-Origin']
        )

    def test_auto_deploy_uses_latest_task_setting(self):
        with patch.object(lanying_grow_ai, 'get_task', return_value={
            'app_id': 'app', 'task_id': 'task', 'site_id_list': ['site'],
            'auto_deploy': 'off'
        }) as get_task, patch.object(lanying_grow_ai, 'get_task_site_list', return_value=[{
            'site_id': 'site'
        }]), patch.object(lanying_grow_ai, 'make_task_run_result_zip_file', return_value={'result': 'ok'}), \
                patch.object(lanying_grow_ai.conversation_deletion, 'check_run'), \
                patch.object(lanying_grow_ai, 'enqueue_task_run_publication') as enqueue:
            result = lanying_grow_ai.finish_task_run('app', 'run', {'task_id': 'task'})

        self.assertEqual({'result': 'ok'}, result)
        enqueue.assert_not_called()
        get_task.assert_called_once_with('app', 'task')

    def test_loop_notification_uses_frozen_group_route(self):
        task_run = {
            'task_run_id': '191_20260915_1', 'task_id': '191',
            'notification_attempt': 1,
            'notification_conversation_type': 'GROUPCHAT',
            'notification_conversation_id': '1001',
            'notification_seenical_session_id': 'session-a',
            'notification_from_user_id': '33',
            'article_success_count': '2'
        }
        updates = []
        with patch.object(lanying_grow_ai, 'get_task_run', return_value=task_run), \
                patch.object(lanying_grow_ai, 'get_task', return_value={
                    'task_id': '191', 'name': 'Plan'
                }), \
                patch.object(lanying_grow_ai, 'get_dummy_lanying_connector', return_value={
                    'lanying_admin_token': 'token'
                }), \
                patch.object(lanying_grow_ai.lanying_im_api, 'send_message_sync', return_value=9001) as send, \
                patch.object(lanying_grow_ai, 'update_task_run_field', side_effect=lambda *args: updates.append(args)):
            message_id = lanying_grow_ai.send_task_run_notification(
                'app', '191_20260915_1', 'success')

        self.assertEqual(9001, message_id)
        self.assertEqual(2, send.call_args.args[4])
        self.assertEqual('1001', send.call_args.args[3])
        ext = send.call_args.args[7]['ext']['seenical']
        self.assertEqual('session-a', ext['seenical_session_id'])
        self.assertEqual('loop_success', ext['loop_event']['type'])
        self.assertEqual('loop-run:191_20260915_1:1:success', ext['loop_event']['notification_id'])
        self.assertIn(('app', '191_20260915_1', 'notification_result_attempt', 1), updates)

    def test_run_task_lifecycle_only_notifies_terminal_failure(self):
        with patch.object(lanying_grow_ai, 'get_task_run', return_value={'task_id': 'task'}), \
                patch.object(lanying_grow_ai, 'update_task_run_field'), \
                patch.object(lanying_grow_ai, 'increase_task_run_field'), \
                patch.object(lanying_grow_ai, 'do_run_task_internal', return_value={
                    'result': 'error', 'message': 'article title not exist', 'retry': False
                }), \
                patch.object(lanying_grow_ai, 'send_task_run_notification') as notify:
            result = lanying_grow_ai.do_run_task('app', 'run', True)

        self.assertEqual('error', result['result'])
        self.assertEqual([
            call('app', 'run', 'started'),
            call('app', 'run', 'failed')
        ], notify.call_args_list)

    def test_seenical_rename_only_writes_name_and_preserves_sync(self):
        app = self.create_grow_ai_app()
        redis = MagicMock()
        data = {'app_id': 'app', 'site_id': '7', 'name': 'Old', 'agent_tools_revision': '4',
                'site_languages_adopt_revision': '4', 'site_languages_sync_queued_at': 123}
        key = lanying_grow_ai.get_site_key('app', '7')
        with patch.object(grow_ai_service, 'check_access_token_valid', return_value=True), \
                patch.object(lanying_grow_ai, 'get_site', return_value=data), \
                patch.object(lanying_grow_ai.lanying_redis, 'get_redis_connection', return_value=redis), \
                patch.object(lanying_grow_ai, 'maybe_sync_to_github') as submit, \
                patch.object(lanying_grow_ai, 'sync_hosted_languages', return_value={}) as sync:
            for status in ('', 'queued', 'failed'):
                with self.subTest(status=status):
                    data['site_languages_sync_status'] = status
                    redis.reset_mock()
                    response = app.test_client().post('/service/grow_ai/configure_site', json={
                        'site_template': 'seenical', 'app_id': 'app', 'site_id': '7', 'name': 'New'})
                    self.assertEqual(200, response.get_json()['code'])
                    self.assertEqual([call.hset(key, 'name', 'New')], redis.method_calls)
                    submit.assert_not_called()
                    sync.assert_not_called()
            data['site_languages_sync_status'] = 'queued'
            lanying_grow_ai.sync_queued_site_languages('app', '7')
            sync.assert_called_once_with(data, data, queued=True, adopt_seenical=True)

    def test_template_upgrade_is_separate_from_settings_and_requires_revision(self):
        client = self.create_grow_ai_app().test_client()
        path = '/service/grow_ai/configure_site'
        payload = dict(app_id='app', site_id='7', site_template='seenical', kb_template_action='check')
        with patch.object(grow_ai_service, 'check_access_token_valid', return_value=True), \
                patch.object(lanying_grow_ai, 'configure_site_template', return_value={'status': 'ready'}) as upgrade, \
                patch.object(lanying_grow_ai, 'configure_site') as save:
            self.assertEqual('ready', client.post(path, json=payload).get_json()['data']['status'])
            for change in (dict(name='new'), dict(kb_template_revision='a' * 64), dict(site_template='other'),
                           dict(kb_template_action='upgrade'), dict(kb_template_action='migrate'),
                           dict(retry_language_sync=True)):
                self.assertEqual(400, client.post(path, json={**payload, **change}).get_json()['code'])
            upgrade.assert_called_once_with('app', '7', None)
            payload.update(kb_template_action='upgrade', kb_template_revision='a' * 64)
            self.assertEqual(200, client.post(path, json=payload).get_json()['code'])
            upgrade.assert_called_with('app', '7', 'a' * 64)
            payload['kb_template_action'] = 'migrate'
            self.assertEqual(400, client.post(path, json={**payload, 'language': 'en'}).get_json()['code'])
            self.assertEqual(200, client.post(path, json=payload).get_json()['code'])
            upgrade.assert_called_with('app', '7', migration_revision='a' * 64)
            save.assert_not_called()

    def test_retry_language_upgrade_only_queues_the_saved_settings(self):
        client = self.create_grow_ai_app().test_client()
        payload = {'app_id': 'app', 'site_id': '7', 'site_template': 'seenical', 'retry_language_sync': True}
        with patch.object(grow_ai_service, 'check_access_token_valid', return_value=True), \
                patch.object(lanying_grow_ai, 'retry_site_language_sync', return_value={
                    'result': 'ok', 'data': {'site_languages_sync_status': 'queued'}}) as retry, \
                patch.object(lanying_grow_ai, 'configure_site') as save:
            result = client.post('/service/grow_ai/configure_site', json=payload).get_json()
            self.assertEqual('queued', result['data']['site_languages_sync_status'])
            invalid = client.post('/service/grow_ai/configure_site', json={**payload, 'title': 'Unsaved'}).get_json()
            self.assertEqual(400, invalid['code'])
            retry.assert_called_once_with('app', '7', adopt_seenical=True)
            save.assert_not_called()

    def test_hosted_language_save_preserves_omitted_credentials(self):
        app = self.create_grow_ai_app()
        settings = {'app_id': 'app', 'site_id': '7', 'language': 'zh-hans', 'type': 'gitbook',
                    'name': 'Site', 'github_hosting': 'on', 'github_base_dir': '/',
                    'github_base_branch': 'master', 'commit_type': 'branch', 'max_latest_num': 10,
                    'site_languages': {'default_language': 'en', 'overrides': {'en': {'title': 'English'}}}}
        for field in ('github_url', 'footer_note', 'lanying_link', 'title', 'copyright',
                      'canonical_link', 'meta_keywords', 'google_token', 'official_website_url',
                      'icp_number', 'hook_sentence_slogan', 'hook_sentence_image', 'collaborator'):
            settings[field] = ''
        old_site = dict(settings, github_token='stored-github', baidu_token='stored-baidu')
        redis = MagicMock()
        pipe = redis.pipeline.return_value.__enter__.return_value
        pipe.hget.side_effect = lambda key, field: b'0' if field == 'agent_tools_revision' else None

        def sync(old, candidate, allow_upgrade, before_publish, adopt_seenical=False):
            self.assertEqual('stored-github', candidate['github_token'])
            self.assertEqual(settings.get('baidu_token', 'stored-baidu'), candidate['baidu_token'])
            before_publish()
            return {'upgrade_url': ''}

        with patch.object(grow_ai_service, 'check_access_token_valid', return_value=True), \
                patch.object(lanying_grow_ai, 'get_site', return_value=old_site), \
                patch.object(lanying_grow_ai.lanying_redis, 'get_redis_connection', return_value=redis), \
                patch.object(lanying_grow_ai.lanying_agent_tools_storage, 'should_save_config_revision', return_value=False), \
                patch.object(lanying_grow_ai, 'is_standard_hosted_site', return_value=True), \
                patch.object(lanying_grow_ai, 'sync_hosted_languages', side_effect=sync), \
                patch.object(lanying_grow_ai, 'maybe_init_github_site_repo', return_value=old_site), \
                patch.object(lanying_grow_ai, 'maybe_invite_github_member'), \
                patch.object(lanying_grow_ai, 'maybe_register_github_site'), \
                patch.object(lanying_grow_ai, 'maybe_init_analytics'):
            for override in ({}, {'baidu_token': ''}, {'baidu_token': 'updated'}):
                with self.subTest(override=override):
                    settings.update(override)
                    response = app.test_client().post('/service/grow_ai/configure_site', json=settings)
                    self.assertEqual(200, response.get_json()['code'])
                    fields = pipe.hmset.call_args.args[1]
                    self.assertNotIn('github_token', fields)
                    if override:
                        self.assertEqual(override['baidu_token'], fields['baidu_token'])
                    else:
                        self.assertNotIn('baidu_token', fields)

    def test_failed_openclaw_lookup_blocks_only_model_sensitive_writes(self):
        grow = lanying_grow_ai
        info = dict(create_time='1', capsule_id='c', link_profile='{}', show_in_support='off',
                    preset=json.dumps({'vendor': 'v', 'model': 'writer'}))
        setting = grow._task_setting_from_info('app', {'chatbot_id': 'bot'})
        with patch.object(grow.lanying_redis, 'get_redis_connection'), \
                patch.object(grow.lanying_redis, 'redis_hgetall', return_value=info), \
                patch('lanying_openclaw.get_chatbot_node_id', side_effect=TimeoutError()), \
                patch.object(grow, 'generate_task_id') as allocate:
            self.assertEqual('', grow.lanying_chatbot.get_chatbot('app', 'bot')['openclaw_id'])
            self.assertEqual('ok', grow.validate_task_chatbot('app', setting)['result'])
            result = grow.create_task(setting, run_immediately=False, adopt_seenical=True)
            self.assertIn('Could not verify OpenClaw binding', result['message'])
            self.assertIsNone(setting.loop_model)
            allocate.assert_not_called()

    def test_create_loop_forwards_only_the_requested_model(self):
        payload = {'app_id': 'app', 'name': 'Plan', 'chatbot_id': 'bot', 'prompt': 'Test',
                   'site_template': 'seenical', 'run_immediately': False}
        for choice in (None, {'vendor': 'alpha', 'model': 'writer'}):
            if choice:
                payload['loop_model'] = choice
            with Flask(__name__).test_request_context(json=payload), patch.object(
                    grow_ai_service, 'check_access_token_valid', return_value=True), patch.object(
                    lanying_grow_ai, 'create_task', return_value={'result': 'ok', 'data': {}}) as create:
                self.assertEqual(200, grow_ai_service.create_task().get_json()['code'])
                fields = create.call_args.args[0].to_hmset_fields()
                if choice:
                    self.assertEqual(choice, json.loads(fields['loop_model']))
                else:
                    self.assertNotIn('loop_model', fields)

    @patch.object(lanying_grow_ai.lanying_redis, 'redis_hget', lambda *args: None)
    def test_immediate_run_forwards_empty_material_selection(self):
        payload = {'app_id': 'app', 'task_id': 'task', 'site_template': 'seenical',
                   'expected_run_revision': 0, 'expected_reference_document_ids': []}
        with Flask(__name__).test_request_context(json=payload), patch.object(
                grow_ai_service, 'check_access_token_valid', return_value=True), patch.object(
                lanying_grow_ai, 'run_task', return_value={'result': 'ok', 'data': {}}) as run:
            self.assertEqual(200, grow_ai_service.run_task().get_json()['code'])
            run.assert_called_once_with('app', 'task', adopt_seenical=True, expected_run_revision=0,
                                        expected_reference_document_ids=[])

    @patch.object(lanying_grow_ai.lanying_redis, 'redis_hget', lambda *args: None)
    def test_approved_card_version_is_not_a_task_setting(self):
        payload = {'app_id': 'app', 'task_id': 'task', 'site_template': 'seenical',
                   'cycle_type': 'cycle', 'expected_plan_revision': 0}
        with Flask(__name__).test_request_context(json=payload), patch.object(
                grow_ai_service, 'check_access_token_valid', return_value=True), patch.object(
                lanying_grow_ai, 'patch_task', return_value={'result': 'ok', 'data': {}}) as save:
            self.assertEqual(200, grow_ai_service.configure_task().get_json()['code'])
            save.assert_called_once_with('app', 'task', {'cycle_type': 'cycle'},
                                         adopt_seenical=True, expected_plan_revision=0)

    @patch.object(lanying_grow_ai.lanying_redis, 'redis_hget', lambda *args: None)
    def test_configure_title_guard_is_not_a_task_setting(self):
        app = Flask(__name__)
        payload = {'app_id': 'app', 'task_id': 'task', 'keywords': 'A', 'expected_keywords': '',
                   'article_prompt': 'new', 'expected_article_prompt': 'old',
                   'target_dir': '/wiki', 'expected_publication': {'auto_deploy': 'off', 'site_id_list': [],
                                                                   'target_dir': '/qa', 'publish_language': 'en'}}
        with app.test_request_context(json=payload), \
                patch.object(grow_ai_service, 'check_access_token_valid', return_value=True), \
                patch.object(lanying_grow_ai, 'patch_task', return_value={
                    'result': 'error', 'message': lanying_grow_ai.TITLE_POOL_CONFLICT
                }) as patch_task:
            response = grow_ai_service.configure_task()
        patch_task.assert_called_once_with('app', 'task', {'keywords': 'A', 'article_prompt': 'new', 'target_dir': '/wiki'},
                                           adopt_seenical=False, expected_keywords='', expected_article_prompt='old',
                                           expected_publication=payload['expected_publication'])
        self.assertEqual(400, response.get_json()['code'])
        self.assertEqual(lanying_grow_ai.TITLE_POOL_CONFLICT, response.get_json()['message'])

    @patch.object(lanying_grow_ai.lanying_redis, 'redis_hget', lambda *args: None)
    def test_partial_configure_only_forwards_present_fields(self):
        app = Flask(__name__)
        payload = {
            'app_id': 'app', 'task_id': 'task', 'name': 'name', 'note': '',
            'chatbot_id': 'chatbot', 'prompt': 'prompt', 'keywords': 'keyword',
            'word_count_min': 500, 'word_count_max': 1200, 'image_count': 0,
            'article_count': 1, 'cycle_type': 'none', 'cycle_interval': 3600,
            'file_list': [], 'site_id_list': ['site']
        }
        with app.test_request_context(json=payload), \
                patch.object(grow_ai_service, 'check_access_token_valid', return_value=True), \
                patch.object(lanying_grow_ai, 'patch_task', return_value={
                    'result': 'ok', 'data': {'success': True}
                }) as patch_task:
            response = grow_ai_service.configure_task()

        self.assertEqual(200, response.status_code)
        changes = patch_task.call_args.args[2]
        self.assertNotIn('auto_deploy', changes)
        self.assertNotIn('article_prompt', changes)
        self.assertNotIn('article_language', changes)
        self.assertEqual('prompt', changes['prompt'])

    def test_legacy_create_task_runs_immediately_when_option_is_omitted(self):
        app = Flask(__name__)
        payload = {
            'app_id': 'app', 'name': 'Plan', 'chatbot_id': 'chatbot',
            'prompt': 'Topic'
        }
        with app.test_request_context(json=payload), \
                patch.object(grow_ai_service, 'check_access_token_valid', return_value=True), \
                patch.object(lanying_grow_ai, 'create_task', return_value={
                    'result': 'ok', 'data': {'task_id': 'task'}
                }) as create_task:
            response = grow_ai_service.create_task()

        self.assertEqual(200, response.status_code)
        self.assertTrue(create_task.call_args.kwargs['run_immediately'])
        self.assertFalse(create_task.call_args.kwargs['adopt_seenical'])

    def test_create_task_respects_explicit_deferred_run(self):
        app = Flask(__name__)
        payload = {
            'app_id': 'app', 'name': 'Plan', 'chatbot_id': 'chatbot',
            'prompt': 'Topic', 'run_immediately': False, 'site_template': 'seenical'
        }
        with app.test_request_context(json=payload), \
                patch.object(grow_ai_service, 'check_access_token_valid', return_value=True), \
                patch.object(lanying_grow_ai, 'create_task', return_value={
                    'result': 'ok', 'data': {'task_id': 'task'}
                }) as create_task:
            response = grow_ai_service.create_task()

        self.assertEqual(200, response.status_code)
        self.assertFalse(create_task.call_args.kwargs['run_immediately'])
        self.assertTrue(create_task.call_args.kwargs['adopt_seenical'])

    def test_generate_article_uses_task_article_prompt(self):
        task = {
            'task_id': 'task', 'image_count': 0, 'word_count_min': 500,
            'word_count_max': 1200, 'embedding_condition': {},
            'prompt': 'product subject', 'article_prompt': 'Use a conversational tone.',
            'article_language': 'en'
        }
        task_run = {'task_run_id': 'run', 'user_id': 'user'}
        with patch.object(lanying_grow_ai, 'get_task_site_list', return_value=[]), \
                patch.object(lanying_grow_ai, 'clean_user_message_count'), \
                patch.object(lanying_grow_ai, 'generate_article', return_value={
                    'result': 'error', 'message': 'internal error'
                }) as generate_article, \
                patch.object(lanying_grow_ai, 'handle_ai_response_error', return_value={
                    'result': 'error'
                }):
            lanying_grow_ai.do_run_task_article(
                'app', task_run, task, 'article', 'chatbot', '人工智能趋势'
            )

        text_prompt = generate_article.call_args.args[6]
        self.assertIn('生成文章时还需要遵循以下要求：\nUse a conversational tone.\n', text_prompt)
        self.assertIn('原始文章标题为：人工智能趋势\n', text_prompt)
        self.assertIn('普通描述性文字应翻译为自然、准确的英文', text_prompt)
        self.assertIn('技术术语、缩写、型号、代码、官方名称', text_prompt)
        self.assertIn('不要强制翻译', text_prompt)
        self.assertIn('额外要求明确指定了标题语言或形式', text_prompt)
        self.assertIn('metadata.title 必须使用处理后的标题', text_prompt)
        self.assertIn('文本一定要使用英文', text_prompt)

    def test_chinese_article_prompt_can_keep_original_title_terms(self):
        task = {
            'task_id': 'task', 'image_count': 0, 'word_count_min': 500,
            'word_count_max': 1200, 'embedding_condition': {},
            'prompt': '', 'article_prompt': '', 'article_language': 'zh-hans'
        }
        task_run = {'task_run_id': 'run', 'user_id': 'user'}
        with patch.object(lanying_grow_ai, 'get_task_site_list', return_value=[]), \
                patch.object(lanying_grow_ai, 'clean_user_message_count'), \
                patch.object(lanying_grow_ai, 'generate_article', return_value={
                    'result': 'error', 'message': 'internal error'
                }) as generate_article, \
                patch.object(lanying_grow_ai, 'handle_ai_response_error', return_value={
                    'result': 'error'
                }):
            lanying_grow_ai.do_run_task_article(
                'app', task_run, task, 'article', 'chatbot', 'WebRTC'
            )

        text_prompt = generate_article.call_args.args[6]
        self.assertIn('原始文章标题为：WebRTC\n', text_prompt)
        self.assertIn('普通描述性文字应翻译为自然、准确的简体中文', text_prompt)
        self.assertIn('技术术语、缩写、型号、代码、官方名称', text_prompt)
        self.assertIn('不要强制翻译', text_prompt)

    def test_generate_article_records_translated_title(self):
        task = {
            'task_id': 'task', 'image_count': 0, 'word_count_min': 500,
            'word_count_max': 1200, 'embedding_condition': {},
            'prompt': 'product subject', 'article_prompt': '',
            'article_language': 'en'
        }
        task_run = {'task_id': 'task', 'task_run_id': 'run', 'user_id': 'user'}
        with patch.object(lanying_grow_ai, 'get_task_site_list', return_value=[]), \
                patch.object(lanying_grow_ai, 'clean_user_message_count'), \
                patch.object(lanying_grow_ai, 'generate_article', return_value={
                    'result': 'ok', 'article_url_prefix': 'ai-trends',
                    'article_text': '# Artificial Intelligence Trends\nArticle body',
                    'message_quota_usage': 1.0
                }), patch('builtins.open', mock_open()), \
                patch.object(lanying_grow_ai.lanying_file_storage, 'upload', return_value={
                    'result': 'ok'
                }), patch.object(lanying_grow_ai, 'incr_article_title_statistic'):
            result = lanying_grow_ai.do_run_task_article(
                'app', task_run, task, 'article', 'chatbot', '人工智能趋势'
            )

        self.assertEqual('ok', result['result'])
        self.assertEqual(
            'Artificial Intelligence Trends', result['article_info']['title']
        )

    def test_used_title_is_scoped_by_article_language(self):
        redis = MagicMock()
        chinese_key = lanying_grow_ai.article_title_used_key(
            'app', 'task', 'zh-hans'
        )
        redis.hexists.side_effect = lambda key, title: key == chinese_key

        with patch.object(
                lanying_grow_ai.lanying_redis, 'get_redis_connection',
                return_value=redis):
            chinese_used = lanying_grow_ai.is_article_title_used(
                'app', 'task', '人工智能趋势', 'zh-hans', 'on'
            )
            english_used = lanying_grow_ai.is_article_title_used(
                'app', 'task', '人工智能趋势', 'en', 'on'
            )

        self.assertTrue(chinese_used)
        self.assertFalse(english_used)
        self.assertNotEqual(
            lanying_grow_ai.article_cursor_field('zh-hans', 'on'),
            lanying_grow_ai.article_cursor_field('en', 'on')
        )

    def test_legacy_used_title_only_blocks_its_original_language(self):
        redis = MagicMock()
        legacy_key = lanying_grow_ai.article_title_used_key('app', 'task')
        redis.hexists.side_effect = lambda key, title: key == legacy_key

        with patch.object(
                lanying_grow_ai.lanying_redis, 'get_redis_connection',
                return_value=redis):
            chinese_used = lanying_grow_ai.is_article_title_used(
                'app', 'task', '人工智能趋势', 'zh-hans', 'on', 'zh-hans'
            )
            english_used = lanying_grow_ai.is_article_title_used(
                'app', 'task', '人工智能趋势', 'en', 'on', 'zh-hans'
            )

        self.assertTrue(chinese_used)
        self.assertFalse(english_used)

    def test_auto_article_language_follows_site(self):
        task = {'article_language': 'auto'}

        self.assertEqual(
            'en',
            lanying_grow_ai.resolve_article_language(
                task, [{'language': 'en'}]
            )
        )
        self.assertEqual(
            'zh-hans', lanying_grow_ai.resolve_article_language(task, [])
        )

    def test_old_task_keeps_legacy_title_usage_until_configured(self):
        redis = MagicMock()
        with patch.object(
                lanying_grow_ai.lanying_redis, 'get_redis_connection',
                return_value=redis), patch.object(
                    lanying_grow_ai.lanying_redis, 'redis_hgetall',
                    return_value={'create_time': '1'}):
            task = lanying_grow_ai.get_task('app', 'task')

        self.assertEqual('auto', task['article_language'])
        self.assertEqual('off', task['article_language_scoped'])

    def test_preview_workflow_uses_deploy_token(self):
        with patch.dict('os.environ', {
            'GITHUB_HOSTING_TOKEN': 'content-token',
            'GROW_AI_GITHUB_TOKEN': 'workflow-token'
        }):
            headers = lanying_grow_ai.get_grow_ai_workflow_headers()

        self.assertEqual('token workflow-token', headers['Authorization'])

    def test_preview_workflow_dispatch_retries_transient_failure(self):
        failed_response = MagicMock(status_code=503, text='temporarily unavailable')
        success_response = MagicMock(status_code=204, text='')
        preview = {
            'app_id': 'app', 'site_id': 'site', 'preview_id': 'p1',
            'preview_commit_sha': 'a' * 40
        }
        context = {
            'result': 'ok', 'repository': 'maxim-top/site',
            'site': {'site_name': 'example'}
        }
        with patch.object(lanying_grow_ai, 'get_preview_github_context', return_value=context), \
                patch.object(lanying_grow_ai, 'maybe_add_site_url'), \
                patch.object(lanying_grow_ai, 'set_preview_callback'), \
                patch.object(lanying_grow_ai.lanying_utils, 'get_internet_connector_server', return_value='https://connector.test'), \
                patch.object(lanying_grow_ai.requests, 'post', side_effect=[failed_response, success_response]) as post, \
                patch.object(lanying_grow_ai.time, 'sleep') as sleep:
            result = lanying_grow_ai.dispatch_preview_workflow(preview)

        self.assertEqual('ok', result['result'])
        self.assertEqual(2, post.call_count)
        sleep.assert_called_once_with(1)

    def test_preview_uses_first_site_like_direct_deploy(self):
        redis = MagicMock()
        redis.lock.return_value = DummyLock()
        preview_task = MagicMock()
        first_site = {'site_id': 'site1', 'github_hosting': 'on'}
        with patch.object(lanying_grow_ai, 'get_task_run', return_value={
            'task_id': 'task', 'zip_file': 'book.zip'
        }), patch.object(lanying_grow_ai, 'get_task', return_value={'task_id': 'task'}), \
                patch.object(lanying_grow_ai, 'get_task_site_list', return_value=[
                    first_site, {'site_id': 'site2', 'github_hosting': 'on'}
                ]), patch.object(lanying_grow_ai, 'get_site', return_value=first_site), \
                patch.object(lanying_grow_ai, 'generate_preview_id', return_value='preview1'), \
                patch.object(lanying_grow_ai.lanying_redis, 'get_redis_connection', return_value=redis), \
                patch.object(lanying_grow_ai, 'update_site_field') as update_site, \
                patch.object(lanying_grow_ai, 'update_task_run_field'), patch.dict('sys.modules', {
                    'lanying_tasks': MagicMock(grow_ai_preview_task=preview_task)
                }):
            result = lanying_grow_ai.task_run_preview('app', 'run')

        self.assertEqual('ok', result['result'])
        update_site.assert_called_with('app', 'site1', 'pending_preview_id', 'preview1')
        preview_task.apply_async.assert_called_once_with(args=['app', 'preview1'])

    def test_preview_callback_is_consumed_once(self):
        redis = MagicMock()
        redis.lock.return_value = DummyLock()
        callback = {'type': 'deploy_check', 'app_id': 'app', 'preview_id': 'p1'}
        with patch.object(lanying_grow_ai.lanying_redis, 'get_redis_connection', return_value=redis), \
                patch.object(lanying_grow_ai, 'get_preview_callback', side_effect=[callback, None]), \
                patch.object(lanying_grow_ai, 'delete_preview_callback') as delete:
            first = lanying_grow_ai.consume_preview_callback('code')
            second = lanying_grow_ai.consume_preview_callback('code')

        self.assertEqual(callback, first)
        self.assertIsNone(second)
        delete.assert_called_once_with('code')

    def test_check_preview_deploy_rejects_superseded_preview(self):
        redis = MagicMock()
        redis.lock.return_value = DummyLock()
        with patch.object(lanying_grow_ai, 'get_task_run', return_value={'task_id': 'task'}), \
                patch.object(lanying_grow_ai, 'consume_preview_callback', return_value={
            'type': 'deploy_check', 'app_id': 'app', 'preview_id': 'p1'
        }), patch.object(lanying_grow_ai, 'get_preview', return_value={
            'app_id': 'app', 'site_id': 'site', 'preview_id': 'p1', 'task_run_id': 'run'
        }), patch.object(lanying_grow_ai, 'get_site', return_value={
            'pending_preview_id': 'p2'
        }), patch.object(lanying_grow_ai.lanying_redis, 'get_redis_connection', return_value=redis), \
                patch.object(lanying_grow_ai, 'update_preview_field') as update:
            result = lanying_grow_ai.check_preview_deploy('code', 100)

        self.assertEqual('error', result['result'])
        self.assertEqual('preview superseded', result['message'])
        update.assert_not_called()

    def test_preview_deploy_finish_activates_pending_preview(self):
        redis = MagicMock()
        redis.lock.return_value = DummyLock()
        preview = {'app_id': 'app', 'site_id': 'site', 'preview_id': 'p1'}
        with patch.object(lanying_grow_ai, 'consume_preview_callback', return_value={
            'type': 'deploy_finish', 'app_id': 'app', 'preview_id': 'p1'
        }), \
                patch.object(lanying_grow_ai, 'get_preview', return_value=preview), \
                patch.object(lanying_grow_ai.lanying_redis, 'get_redis_connection', return_value=redis), \
                patch.object(lanying_grow_ai, 'get_site', return_value={
                    'pending_preview_id': 'p1', 'active_preview_id': ''
                }), patch.object(lanying_grow_ai, 'update_site_field') as update_site, \
                patch.object(lanying_grow_ai, 'update_preview_field') as update_preview:
            result = lanying_grow_ai.preview_deploy_finish('code', 'ok')

        self.assertEqual('ok', result['result'])
        update_site.assert_has_calls([
            call('app', 'site', 'active_preview_id', 'p1'),
            call('app', 'site', 'pending_preview_id', '')
        ])
        update_preview.assert_called_with('app', 'p1', 'status', 'ready')

    def test_preview_publish_rejects_changed_base_branch(self):
        redis = MagicMock()
        redis.lock.return_value = DummyLock()
        base_response = MagicMock(status_code=200)
        base_response.json.return_value = {'object': {'sha': 'new-base'}}
        branch_response = MagicMock(status_code=200)
        branch_response.json.return_value = {'object': {'sha': 'preview-sha'}}
        preview = {
            'app_id': 'app', 'site_id': 'site', 'preview_id': 'p1', 'task_run_id': 'run', 'status': 'ready',
            'branch_name': 'preview-branch', 'base_commit_sha': 'old-base',
            'preview_commit_sha': 'preview-sha'
        }
        context = {
            'result': 'ok', 'repository': 'org/repo', 'api_url': 'https://api.github.test/repos/org/repo',
            'headers': {}, 'site': {'github_base_branch': 'master', 'commit_type': 'branch'}
        }
        with patch.object(lanying_grow_ai, 'get_task_run', return_value={'task_id': 'task'}), \
                patch.object(lanying_grow_ai, 'get_preview', return_value=preview), \
                patch.object(lanying_grow_ai, 'get_preview_github_context', return_value=context), \
                patch.object(lanying_grow_ai.lanying_redis, 'get_redis_connection', return_value=redis), \
                patch.object(lanying_grow_ai.requests, 'get', side_effect=[base_response, branch_response]), \
                patch.object(lanying_grow_ai, 'update_preview_field') as update:
            result = lanying_grow_ai.preview_publish('app', 'p1')

        self.assertEqual('error', result['result'])
        self.assertEqual('base branch changed', result['message'])
        update.assert_any_call('app', 'p1', 'status', 'error')

    def test_failed_production_deploy_does_not_clear_preview(self):
        with patch.object(lanying_grow_ai, 'get_deploy_code', return_value={
            'app_id': 'app', 'site_id': 'site', 'preview_id': 'p1'
        }), patch.object(lanying_grow_ai, 'get_site', return_value={}), \
                patch.object(lanying_grow_ai, 'record_deployment_result', return_value=('failed', True)) as record, \
                patch.object(lanying_grow_ai, 'dispatch_clear_preview') as clear:
            result = lanying_grow_ai.deploy_finish('code', 'error')

        self.assertFalse(result['data']['success'])
        self.assertEqual('failed', record.call_args.args[1])
        clear.assert_not_called()

    def test_direct_deploy_defers_preview_cleanup_until_batch_validation(self):
        redis = MagicMock()
        redis.lock.return_value = DummyLock()
        deploy_task = MagicMock()
        task_run = {
            'status': 'success', 'deploy_status': 'wait', 'zip_file': 'book.zip',
            'preview_id': 'p1', 'task_id': 'task'
        }
        with patch.object(lanying_grow_ai, 'get_task_run', return_value=task_run), \
                patch.object(lanying_grow_ai, 'get_task', return_value={'task_id': 'task'}), \
                patch.object(lanying_grow_ai, 'get_task_site_list', return_value=[{'site_id': 'site'}]), \
                patch.object(lanying_grow_ai, 'get_site', return_value={
                    'site_id': 'site', 'active_preview_id': 'p1', 'pending_preview_id': ''
                }), patch.object(lanying_grow_ai.lanying_redis, 'get_redis_connection', return_value=redis), \
                patch.object(lanying_grow_ai, 'discard_site_previews_for_direct_publish', return_value={
                    'result': 'ok', 'data': {'success': True}
                }) as discard, patch.dict('sys.modules', {
                    'lanying_tasks': MagicMock(grow_ai_deply_task_run=deploy_task)
                }):
            result = lanying_grow_ai.deploy_task_run('app', 'run')

        self.assertEqual('ok', result['result'])
        discard.assert_not_called()
        deploy_task.apply_async.assert_called_once_with(args=['app', 'run'], kwargs={'replace_previews': ['p1']})

    def test_active_preview_discard_rejects_pending_preview_before_closing_pr(self):
        redis = MagicMock()
        redis.lock.return_value = DummyLock()
        preview = {
            'app_id': 'app', 'site_id': 'site', 'preview_id': 'p1',
            'status': 'pr_open', 'pr_number': 1
        }
        context = {
            'result': 'ok', 'site': {}, 'api_url': 'https://api.github.test/repos/org/repo',
            'headers': {}
        }
        with patch.object(lanying_grow_ai, 'get_preview', return_value=preview), \
                patch.object(lanying_grow_ai, 'get_preview_github_context', return_value=context), \
                patch.object(lanying_grow_ai.lanying_redis, 'get_redis_connection', return_value=redis), \
                patch.object(lanying_grow_ai, 'get_site', return_value={
                    'active_preview_id': 'p1', 'pending_preview_id': 'p2'
                }), patch.object(lanying_grow_ai.requests, 'patch') as close_pr:
            result = lanying_grow_ai.preview_discard('app', 'p1')

        self.assertEqual('error', result['result'])
        self.assertEqual('another preview is building', result['message'])
        close_pr.assert_not_called()

    def test_clear_dispatch_failure_marks_preview_error(self):
        redis = MagicMock()
        redis.lock.return_value = DummyLock()
        preview = {'app_id': 'app', 'site_id': 'site', 'preview_id': 'p1'}
        site = {'active_preview_id': 'p1', 'pending_preview_id': ''}
        with patch.object(lanying_grow_ai, 'get_deploy_code', return_value={
            'app_id': 'app', 'site_id': 'site', 'preview_id': 'p1'
        }), patch.object(lanying_grow_ai, 'get_site', return_value=site), \
                patch.object(lanying_grow_ai, 'record_deployment_result', return_value=('succeeded', True)), \
                patch.object(lanying_grow_ai, 'get_preview', return_value=preview), \
                patch.object(lanying_grow_ai.lanying_redis, 'get_redis_connection', return_value=redis), \
                patch.object(lanying_grow_ai, 'dispatch_clear_preview', return_value={
                    'result': 'error', 'message': 'preview clear workflow dispatch failed'
                }), patch.object(lanying_grow_ai, 'update_preview_field') as update:
            result = lanying_grow_ai.deploy_finish('code', 'ok')

        self.assertTrue(result['data']['success'])
        update.assert_any_call('app', 'p1', 'status', 'error')
        update.assert_any_call('app', 'p1', 'error', 'preview clear workflow dispatch failed')

    def test_merged_pr_with_changed_tree_is_not_associated(self):
        redis = MagicMock()
        redis.smembers.return_value = {'app:p1'}
        preview = {
            'app_id': 'app', 'site_id': 'site', 'preview_id': 'p1', 'task_run_id': 'run', 'pr_number': 1,
            'preview_commit_sha': 'a' * 40
        }
        context = {
            'result': 'ok', 'repository': 'org/repo',
            'api_url': 'https://api.github.test/repos/org/repo', 'headers': {}, 'site': {}
        }
        pr_response = MagicMock(status_code=200)
        pr_response.json.return_value = {'merged': True, 'merge_commit_sha': 'b' * 40}
        with patch.object(lanying_grow_ai, 'get_task_run', return_value={'task_id': 'task'}), \
                patch.object(lanying_grow_ai.lanying_redis, 'get_redis_connection', return_value=redis), \
                patch.object(lanying_grow_ai, 'get_preview', return_value=preview), \
                patch.object(lanying_grow_ai, 'get_preview_github_context', return_value=context), \
                patch.object(lanying_grow_ai.requests, 'get', return_value=pr_response), \
                patch.object(lanying_grow_ai, 'get_github_commit_tree_sha', side_effect=['merge-tree', 'preview-tree']), \
                patch.object(lanying_grow_ai, 'update_preview_field') as update:
            lanying_grow_ai.reconcile_preview_pull_requests()

        update.assert_any_call('app', 'p1', 'status', 'error')
        update.assert_any_call('app', 'p1', 'error', 'published content changed')
        # The cancellation route is retained even when the preview cannot be published.
        redis.set.assert_called_once_with(
            'lanying_connector:grow_ai:commit_task:app:' + 'b' * 40, 'task')


if __name__ == '__main__':
    unittest.main()
