import json
import types
import unittest
from pathlib import Path
from unittest import mock

from sqlalchemy import create_engine, text

import lanying_seenical_configuration as configuration


class SQLiteConnection:
    """Use SQLite for persistence tests, adapting only MySQL's upsert syntax."""
    def __init__(self, connection):
        self.connection = connection

    def __enter__(self):
        self.conn = self.connection.__enter__()
        return self

    def __exit__(self, *args):
        return self.connection.__exit__(*args)

    def execute(self, sql, params):
        statement = str(sql).replace('ON DUPLICATE KEY UPDATE configuration=VALUES(configuration)',
                                    'ON CONFLICT(app_id, seenical_session_id, bound_im_user_id) DO UPDATE SET configuration=excluded.configuration')
        statement = statement.replace('ON DUPLICATE KEY UPDATE configuration=configuration',
                                      'ON CONFLICT(app_id, seenical_session_id, bound_im_user_id) DO NOTHING')
        return self.conn.execute(text(statement.replace(' FOR UPDATE', '')), params)


class ConfigurationTest(unittest.TestCase):
    def setUp(self):
        self.engine = create_engine('sqlite://')
        with self.engine.begin() as conn:
            conn.execute(text('''CREATE TABLE seenical_conversation_configuration (
                app_id TEXT, seenical_session_id TEXT, bound_im_user_id TEXT, configuration TEXT,
                PRIMARY KEY(app_id, seenical_session_id, bound_im_user_id))'''))
        adapter = types.SimpleNamespace(begin=lambda: SQLiteConnection(self.engine.begin()), connect=lambda: SQLiteConnection(self.engine.connect()))
        self.engine_patch = mock.patch.object(configuration.storage, 'get_engine', return_value=adapter)
        self.engine_patch.start()
        self.tools = types.SimpleNamespace(
            list_seenical_conversations=mock.Mock(side_effect=lambda app, actor: {
                'result': 'ok', 'data': {'list': [{'seenical_session_id': 'primary:a'}, {'seenical_session_id': 'child'}]}
            } if app == 'app' and actor['im_user_id'] == '123' else {'result': 'error'}),
            _validate_seenical_conversation=mock.Mock(return_value={'result': 'ok'}))
        self.modules = mock.patch.dict('sys.modules', {'lanying_agent_tools': self.tools})
        self.modules.start()
        self.actor = {'im_user_id': '123'}

    def tearDown(self):
        self.modules.stop()
        self.engine_patch.stop()
        self.engine.dispose()

    def save(self, session='primary:a', value=None, app='app', actor=None):
        return configuration.handle(app, actor or self.actor, {
            'seenical_session_id': session, 'configuration': value or {'prompt': '产品介绍', 'sessionPrompt': '不编造事实'}}, True)

    def test_collection_is_opt_in_and_does_not_replace_session_settings(self):
        self.tools.list_seenical_conversations.side_effect = None
        self.tools.list_seenical_conversations.return_value = {'result':'ok','data':{'list':[
            dict(seenical_session_id='child',bound_im_user_id='123',conversation_type='GROUPCHAT',
                 conversation_id='5',agent_user_id='9')]}}
        fields = dict(collectImFileAdmin=False, collectImFileSenderIds=['10'])
        self.assertEqual('ok', self.save('child')['result'])
        self.assertEqual('error', self.save('child', fields)['result'])
        with mock.patch.dict('os.environ', SEENICAL_INTAKE_APPS='app', SEENICAL_COLLAB_TEST_APP='app'), \
                mock.patch('lanying_intake_sessions.members') as members:
            def change(value, expected):
                return configuration.handle('app',self.actor,dict(seenical_session_id='child',
                    configuration=value,expected_collection=expected),True)['result']
            self.assertEqual('error',self.save('child',fields)['result'])
            self.assertEqual('ok',change(fields,{}))
            members.assert_called_once()
            revoked = dict(fields,collectImFileSenderIds=[])
            self.assertEqual('ok',change(revoked,fields))
            self.assertEqual('error',change(dict(fields,collectImFileSenderIds=['10','11']),fields))
            self.assertEqual('ok',change(fields,revoked))
            self.assertEqual('error', self.save('child', dict(fields,collectImFiles=True))['result'])
            self.assertEqual('ok', self.save('child', {'taskPrompt':'task'})['result'])
            saved = configuration.handle('app', self.actor, {})['data']['list'][0]['configuration']
            self.assertEqual(saved, dict(fields, sessionPrompt='不编造事实', prompt='产品介绍', taskPrompt='task'))

    def test_default_action_is_a_verified_group_preference(self):
        main = dict(seenical_session_id='primary:a', chatbot_id='a', conversation_type='CHAT', bound_im_user_id='123')
        room = dict(main, seenical_session_id='child', conversation_type='GROUPCHAT', task_id='7', conversation_id='8')
        self.tools.list_seenical_conversations.side_effect = None
        self.tools.list_seenical_conversations.return_value = {'result':'ok','data':{'list':[main, room]}}
        fields = dict(defaultLoopId='7', defaultLoopRoom='child', defaultLoopKind='writing', defaultLoopGroup='8')
        plan = dict(chatbot_id='a', cycle_type='none')
        loops = types.SimpleNamespace(grow=types.SimpleNamespace(get_task=lambda app, tid: plan),
                                      bound=lambda app, task: room)
        self.assertEqual('error', self.save(value=fields)['result'])
        with mock.patch.dict('os.environ', SEENICAL_INTAKE_APPS='app', SEENICAL_COLLAB_TEST_APP='app'), \
                mock.patch.dict('sys.modules', lanying_intake_loops=loops):
            self.assertEqual('error', self.save('child', fields)['result'])
            self.assertEqual('error', self.save(value=dict(fields, defaultLoopGroup='9'))['result'])
            self.assertEqual('ok', self.save(value=fields)['result'])
            self.save(value={'prompt':'test'})
            saved = configuration.handle('app',self.actor,{})['data']['list'][0]['configuration']
            self.assertEqual(saved, dict(fields, prompt='test'))
            for kind in ('agent_task', 'writing'):
                choice = dict(fields, defaultLoopKind=kind)
                plan.update(task_kind=kind, schedule='off', task_config={'trigger': {'kind': 'event'}})
                self.assertEqual('error', self.save(value=choice)['result'])
                plan.update(schedule='on')
                self.assertEqual('ok', self.save(value=choice)['result'])
                plan.update(schedule='off', task_config={'trigger': {'kind': 'manual'}})
                self.assertEqual('ok', self.save(value=choice)['result'])
            plan.update(chatbot_id='other')
            self.assertEqual('error', self.save(value=fields)['result'])
            result = self.save(value=dict.fromkeys(fields, ''))
            self.assertEqual('', result['data']['configuration']['defaultLoopId'])

    def test_main_and_child_restore_and_replace(self):
        self.assertEqual('ok', self.save()['result'])
        self.assertEqual('ok', self.save('child')['result'])
        self.save(value={'prompt': 'new topic', 'sessionPrompt': '', 'keywords': ''})
        result = configuration.handle('app', self.actor, {})['data']['list']
        values = {item['seenical_session_id']: item['configuration'] for item in result}
        self.assertEqual('', values['primary:a']['sessionPrompt'])
        self.assertEqual('不编造事实', values['child']['sessionPrompt'])

    def test_app_user_session_and_membership_checks(self):
        self.assertEqual('error', self.save(app='other')['result'])
        self.assertEqual('error', self.save(actor={'im_user_id': '999'})['result'])
        self.assertEqual('error', self.save(session='unknown')['result'])
        self.save()
        self.tools._validate_seenical_conversation.return_value = {'result': 'error'}
        self.assertEqual('error', self.save()['result'])
        self.assertEqual([], configuration.handle('app', self.actor, {})['data']['list'])

    def test_rebinding_does_not_expose_old_settings(self):
        self.save()
        self.tools.list_seenical_conversations.side_effect = None
        self.tools.list_seenical_conversations.return_value = {'result': 'ok', 'data': {'list': [{'seenical_session_id': 'primary:a'}]}}
        self.assertEqual([], configuration.handle('app', {'im_user_id': '999'}, {})['data']['list'])

    def test_summary_updates_only_prompt_and_initializes_only_once(self):
        request = {'seenical_session_id': 'primary:a', 'configuration': {'sessionPrompt': 'summary'},
                   'initial_configuration': {'prompt': 'old topic', 'keywords': 'old title', 'contentLanguage': 'zh-hans'}}
        self.assertEqual('old topic', configuration.handle('app', self.actor, request, True)['data']['configuration']['prompt'])
        self.save(value={'prompt': 'new topic', 'keywords': 'new title', 'contentLanguage': 'en'})
        updated = configuration.handle('app', self.actor, request, True)['data']['configuration']
        self.assertEqual({'prompt': 'new topic', 'keywords': 'new title', 'contentLanguage': 'en', 'sessionPrompt': 'summary'}, updated)
        request['configuration'] = {'sessionPrompt': None}
        self.assertEqual('error', configuration.handle('app', self.actor, request, True)['result'])

    def test_legacy_migration_only_creates_missing_configuration(self):
        request = {'seenical_session_id': 'primary:a', 'create_only': True,
                   'configuration': {'prompt': 'legacy topic', 'sessionPrompt': 'legacy prompt', 'keywords': 'old title'}}
        first = configuration.handle('app', self.actor, request, True)
        self.assertEqual(request['configuration'], first['data']['configuration'])
        # Repeated migration, or another browser with a different copy, cannot overwrite it.
        request['configuration'] = {'prompt': 'another browser', 'sessionPrompt': 'stale prompt'}
        self.assertEqual(first['data'], configuration.handle('app', self.actor, request, True)['data'])
        self.save(value={'prompt': 'edited on server', 'sessionPrompt': '', 'keywords': ''})
        latest = configuration.handle('app', self.actor, request, True)['data']['configuration']
        self.assertEqual({'prompt': 'edited on server', 'sessionPrompt': '', 'keywords': ''}, latest)
        self.assertEqual(latest, configuration.handle('app', self.actor, {})['data']['list'][0]['configuration'])

    def test_confirmed_writing_preferences_check_the_saved_prompt(self):
        request = {'seenical_session_id': 'primary:a', 'configuration': {'sessionPrompt': 'new writing rule'},
                   'expected_session_prompt': '', 'initial_configuration': {'prompt': 'original topic'}}
        self.assertEqual('ok', configuration.handle('app', self.actor, request, True)['result'])
        self.save(value={'sessionPrompt': 'a newer manual rule', 'prompt': 'latest topic'})
        stale = configuration.handle('app', self.actor, request, True)
        self.assertEqual(configuration.WRITING_PREFERENCES_CONFLICT, stale['message'])
        latest = configuration.handle('app', self.actor, {})['data']['list'][0]['configuration']
        self.assertEqual('a newer manual rule', latest['sessionPrompt'])
        request['expected_session_prompt'] = latest['sessionPrompt']
        request['configuration']['sessionPrompt'] = ''
        result = configuration.handle('app', self.actor, request, True)
        self.assertEqual({'prompt': 'latest topic', 'sessionPrompt': ''}, result['data']['configuration'])

    def test_full_editor_save_checks_the_prompt_before_updating_other_fields(self):
        self.save(value={'prompt': 'latest topic', 'sessionPrompt': 'latest preference', 'keywords': 'saved title'})
        request = {'seenical_session_id': 'primary:a', 'expected_session_prompt': 'old preference',
                   'configuration': {'prompt': 'edited topic', 'sessionPrompt': 'proposed preference'}}
        stale = configuration.handle('app', self.actor, request, True)
        self.assertEqual(configuration.WRITING_PREFERENCES_CONFLICT, stale['message'])
        current = configuration.handle('app', self.actor, {})['data']['list'][0]['configuration']
        self.assertEqual({'prompt': 'latest topic', 'sessionPrompt': 'latest preference', 'keywords': 'saved title'}, current)
        request['expected_session_prompt'] = current['sessionPrompt']
        result = configuration.handle('app', self.actor, request, True)
        self.assertEqual(dict(request['configuration'], keywords='saved title'), result['data']['configuration'])

    def test_migration_rejects_invalid_flags_and_untrusted_ownership(self):
        request = {'seenical_session_id': 'primary:a', 'create_only': True, 'configuration': {'prompt': 'legacy'}}
        for app, actor, session in [('other', self.actor, 'primary:a'), ('app', {'im_user_id': '999'}, 'primary:a'),
                                    ('app', self.actor, 'unknown')]:
            self.assertEqual('error', configuration.handle(app, actor, dict(request, seenical_session_id=session), True)['result'])
        for flag in ['true', None, 1]:
            self.assertEqual('error', configuration.handle('app', self.actor, dict(request, create_only=flag), True)['result'])
        self.assertEqual('error', configuration.handle('app', self.actor, dict(request, initial_configuration={}), True)['result'])
        self.tools._validate_seenical_conversation.return_value = {'result': 'error'}
        self.assertEqual('error', configuration.handle('app', self.actor, request, True)['result'])
        self.assertEqual([], configuration.handle('app', self.actor, {})['data']['list'])

    def test_invalid_legacy_template_can_be_corrected_without_persisting_it(self):
        for value in [{'prompt': 'legacy', 'wordMin': 3000, 'wordMax': 2400},
                      {'prompt': None}, {'prompt': 'legacy', 'sessionPrompt': 'x' * 5001}]:
            request = {'seenical_session_id': 'primary:a', 'create_only': True, 'configuration': value}
            result = configuration.handle('app', self.actor, request, True)
            self.assertEqual('ok', result['result'])
            self.assertEqual('needs_correction', result['data']['migration_status'])
            self.assertNotIn('configuration', result['data'])
            self.assertEqual([], configuration.handle('app', self.actor, {})['data']['list'])
            # Regular saves still reject invalid fields, rather than claiming success.
            self.assertEqual('error', self.save(value=value)['result'])
        corrected = {'prompt': 'legacy', 'wordMin': 3000, 'wordMax': 4000}
        self.assertEqual(corrected, self.save(value=corrected)['data']['configuration'])

    def test_targeted_read_does_not_check_unrelated_group(self):
        self.save()
        self.save('child')
        def validate(app, actor, binding):
            if binding['seenical_session_id'] == 'child':
                raise TimeoutError('unavailable group')
            return {'result': 'ok'}
        self.tools._validate_seenical_conversation.reset_mock()
        self.tools._validate_seenical_conversation.side_effect = validate
        result = configuration.handle('app', self.actor, {'seenical_session_id': 'primary:a'})
        self.assertEqual(['primary:a'], [item['seenical_session_id'] for item in result['data']['list']])
        self.assertEqual(1, self.tools._validate_seenical_conversation.call_count)
        self.assertEqual('error', configuration.handle('app', self.actor, {'seenical_session_id': 'unknown'})['result'])
        # Background restoration skips a failed group without leaking its configuration.
        result = configuration.handle('app', self.actor, {})
        self.assertEqual(['primary:a'], [item['seenical_session_id'] for item in result['data']['list']])
        self.assertEqual(['child'], result['data']['unavailable_session_ids'])

    def test_validation_does_not_overwrite_saved_configuration(self):
        self.save()
        for value in [{'prompt': 'p', 'token': 'bad'}, {'prompt': 'p', 'wordMin': False},
                      {'prompt': 'p', 'sessionPrompt': None}, {'prompt': 'p', 'wordMin': 3000, 'wordMax': 1000},
                      {'prompt': 'p', 'contentLanguage': 'auto'}, {'prompt': 12}]:
            self.assertEqual('error', self.save(value=value)['result'])
        saved = configuration.handle('app', self.actor, {})['data']['list'][0]['configuration']
        self.assertEqual('产品介绍', saved['prompt'])

    def test_create_and_clear_empty_topic_without_losing_legacy_titles(self):
        first = self.save(value={'prompt': '', 'sessionPrompt': 'Writing instructions'})
        self.assertEqual('', first['data']['configuration']['prompt'])
        self.save(value={'prompt': 'Previously supplied topic', 'keywords': 'Legacy title'})
        cleared = self.save(value={'prompt': ''})['data']['configuration']
        self.assertEqual('', cleared['prompt'])
        self.assertEqual('Legacy title', cleared['keywords'])
        result = configuration.handle('app', self.actor, {})
        self.assertEqual(cleared, result['data']['list'][0]['configuration'])

    def test_upgrade_and_bootstrap_match(self):
        directory = Path(__file__).resolve().parents[1] / 'sql'
        upgrade = (directory / 'seenical_conversation_configuration.sql').read_text().split('\n', 1)[1].strip()
        self.assertIn(upgrade, (directory / 'seenical_agent_tools_mysql.sql').read_text())
        self.assertIn('ON UPDATE CURRENT_TIMESTAMP(3)', upgrade)


if __name__ == '__main__':
    unittest.main()
