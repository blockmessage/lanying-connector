"""Isolated integration checks. Test-only dependency: fakeredis==2.26.2."""
import contextlib
import hashlib
import json
import os
import sys
import tempfile
import unittest
from unittest.mock import patch, MagicMock

try:
    import fakeredis
except ImportError:
    fakeredis = None


@unittest.skipUnless(fakeredis, 'requires fakeredis')
class Flow(unittest.TestCase):
    def setUp(self):
        self.stack = contextlib.ExitStack()
        self.addCleanup(self.stack.close)
        self.stack.enter_context(patch.dict(os.environ, SEENICAL_INTAKE_APPS='app',
                                            EMBEDDING_DOWNLOAD_DIR=tempfile.gettempdir()))
        if 'lanying_url_loader_selenium' not in sys.modules:
            sys.modules['lanying_url_loader_selenium'] = MagicMock()
            self.addCleanup(sys.modules.pop, 'lanying_url_loader_selenium')
        global loops, grow, raw, wx, lib, emb
        import lanying_intake_loops as loops
        import lanying_product_raw as raw
        import lanying_intake_wechat as wx
        import lanying_tasks
        grow, lib, emb = loops.grow, loops.library, wx.emb
        self.db = fakeredis.FakeRedis()
        for kind in ('get_redis_connection', 'get_redis_stack_connection'):
            self.stub('lanying_redis.' + kind, self.db)
        self.stub('lanying_seenical_materials.reference_ids', [])
        self.stub('lanying_workspace_events.materials_changed')
        self.stub('services.wechat_service.get_or_register_user', 41)
        self.stub('lanying_config.get_lanying_connector', {'lanying_admin_token': 'stub'})
        self.im_forward = self.stub('lanying_im_api.send_intake_message', '321')
        self.stub('lanying_workspace_sync.locked').side_effect = lambda _, wait_seconds=0: contextlib.nullcontext()
        self.stub('lanying_grow_ai.plan_limits')
        self.stub('lanying_grow_ai.is_deduct_failed', False)
        self.stub('lanying_grow_ai.set_admin_token')
        self.stub('lanying_grow_ai.valid_loop_model', True)
        self.stub('lanying_grow_ai.validate_task_chatbot', {'result': 'ok'})
        self.db.hset(emb.get_embedding_name_key('app', 'kb'), mapping=dict(
            app_id='app', embedding_name='kb', type='text', embedding_uuid='11', admin_user_ids=''))
        self.db.hset(emb.get_embedding_uuid_key('11'), mapping=dict(index='11', embedding_name='kb',
            app_id='app', vendor='vendor', model='model', notification_im_user_id='22', collection_im_user_id='33'))
        self.db.rpush(emb.get_embedding_names_key('app'), 'kb')
        self.db.hset(grow.get_task_key('app', '7'), mapping=dict(task_id='7', create_time=1, revision=2,
            chatbot_id='bot', keywords='existing', schedule='off', schedule_template='seenical',
            article_language='zh-hans', cycle_type='none'))

    def stub(self, name, value=None):
        return self.stack.enter_context(patch(name, return_value=value))

    def prepare_notification(self):
        self.stub('lanying_wechat_chatbot.get_global_wid_info', dict(app_id='app', wechat_chatbot_id='3'))
        key = wx.wx.get_chatbot_key('app', '3')
        self.db.rpush(wx.wx.get_chatbot_ids_key('app'), '3')
        self.db.hset(key, mapping=dict(wx.settings('app', dict(im_user_id='33', auto_archive=False)),
            bind_type='im_user', w_id='wid', wc_id='wc', wechat_chatbot_id='3', soft_status='enabled',
            status='online', create_time=1, note='test'))
        for _ in range(2):
            self.assertTrue(wx.receive('wc', dict(wId='wid', fromUser='sender', msgId='1'),
                                       dict(content_type='TEXT', content='verified record', type='CHAT')))
        store = self.stub('lanying_file_storage.put_object', {'result': 'ok'})
        index = self.stub('lanying_tasks.process_embedding_file.delay')
        wx.flush('app')
        store.assert_not_called()
        wx.request_sync('app', '11', dict(source_id=wx.archive.source_id('app', '3'), request_id='once'))
        wx.flush('app')
        wx.flush('app')
        self.assertEqual(index.call_count, 1)
        data = store.call_args.args[1].getvalue()
        self.assertIn(b'verified record', data)
        self.assertNotIn(b'sender', data)
        req = dict(name='Review', chatbot_id='bot', task_prompt='Propose titles', task_kind='agent_task',
            cycle_type='none', task_config=dict(allowed_actions=['append_loop_titles'],
            delivery=dict(mode='notify', session_id='writer', target_task_id='7'),
            trigger=dict(kind='event', session=dict(message_rules=[dict(sources=['library:11'],
                chat_types=['group'], messages=['text', 'link', 'attachment'])]))))
        tid = str(loops.api('create', 'app', req)['task_id'])
        src = dict(app_id='app', conversation_type='GROUPCHAT', status='ACTIVE', conversation_id='88',
                   agent_user_id='66', bound_im_user_id='77', chatbot_id='bot', task_id=tid,
                   seenical_session_id='triage')
        dst = dict(src, conversation_id='89', seenical_session_id='writer', task_id='7')
        self.stub('lanying_agent_tools._validate_seenical_conversation', {'result': 'ok'})
        self.stub('lanying_agent_tools_storage.get_seenical_loop_conversation_binding').side_effect = (
            lambda app, task: {tid: src, '7': dst}[task])
        self.stub('lanying_agent_tools_storage.list_seenical_conversation_bindings', [src])
        engine = self.stub('lanying_intake_loops.storage.get_engine', MagicMock()).return_value
        engine.connect.return_value.__enter__.return_value.execute.return_value.scalar.return_value = json.dumps(
            dict(knowledgeNotifications=['11'], _grants={'11': dict(after=0, group='88', sender='22')}))
        self.members = self.stub('lanying_im_api.filter_group_member_ids', ['22'])
        send = self.stub('lanying_intake_loops.send', '123')
        queued = self.stub('lanying_tasks.seenical_agent_run.delay')
        loops.api('schedule', 'app', dict(task_id=tid, schedule='on', expected_revision=0))
        with tempfile.NamedTemporaryFile() as f:
            f.write(data)
            f.flush()
            for _ in range(2):
                lib.ready('app', '11', '11-1', 'source.md', f.name)
        self.assertEqual(self.db.hlen(lib.pending('app')), 1)
        self.stub('lanying_workspace_sync.source', {})
        self.reader = self.stub('lanying_workspace_sync.read_source', data)
        answer = json.dumps(dict(summary='Review', references=['11-1'], titles=['existing', 'new']))
        model = self.stub('lanying_grow_ai.request_to_ai', dict(result='ok',
                data=dict(message_quota_usage=0.5, messages=[dict(content=answer)])))
        return queued, send, model

    def bind_wechat(self, **options):
        self.db.hset(wx.wx.get_wid_info_ids_key(), 'wid', 'app')
        self.db.hset(wx.wx.get_wid_info_key('app', 'wid'), mapping=dict(app_id='app',
            create_time=1, wechat_chatbot_id='', result=json.dumps({'wcId': 'wc'}), status='wait'))
        result = wx.create('app', dict(w_id='wid', **options), ['chat', 'group'], 'allow', '')
        return result['data']['wechat_chatbot_id']

    def test_independent_inbox_and_duplicate_login(self):
        from services.wechat_service import check_wid
        register = self.stub('lanying_im_api.register', dict(code=200, data=dict(user_id=91)))
        bid = self.bind_wechat(ensure_user=True)
        self.assertEqual(check_wid('wid')['user_id'], '91')
        with self.assertRaisesRegex(ValueError, 'duplicate'):
            wx.create('app', dict(w_id='wid', ensure_user=True), [], 'allow', '')
        register.assert_called_once()
        row = wx.wx.get_wechat_chatbot('app', bid)
        self.assertEqual(wx.settings('app', dict(im_user_id='91'), row), dict(im_user_id='91'))
        with self.assertRaises(ValueError):
            wx.settings('app', dict(im_user_id='33'), row)
        for _ in range(2):
            wx.receive('wc', dict(wId='wid', fromUser='sender', msgId='1'),
                       dict(content_type='TEXT', content='private', type='CHAT'))
        self.im_forward.assert_called_once()
        self.assertEqual(self.im_forward.call_args.args[2:5], (41, 91, 1))
        wx.flush('app')
        self.assertFalse(self.db.hlen('seenical:inbox:' + wx.archive.source_id('app', bid)))
        self.assertFalse(self.db.hlen(lib.pending('app')))

    def test_wechat_scopes_filter_before_forward_and_count_unsupported_once(self):
        from services.wechat_service import handle_service_post_messages
        bid = self.bind_wechat(im_user_id='33')
        self.stub('lanying_im_api.create_group', dict(code=200, data=dict(group_id=99)))
        self.stub('lanying_im_api.filter_group_member_ids', ['41', '33'])
        key = wx.wx.get_chatbot_key('app', bid)
        def receive(mid, kind='80001', **data):
            handle_service_post_messages(dict(wcId='wc', messageType=kind,
                data=dict(wId='wid', fromUser='user', msgId=mid, content='sample', **data)))
        receive('1', fromGroup='a')
        self.assertEqual(self.im_forward.call_args.args[2:5], (41, 99, 2))
        row = wx.wx.list_wechat_chatbots('app', include_chats=True)[0]
        selected = list(row['available_chats'])
        self.assertEqual(len(selected), 1)
        scope = dict(archive_chats=selected, expected_archive_chats='all')
        self.db.hset(key, mapping=wx.settings('app', scope, wx.wx.get_wechat_chatbot('app', bid)))
        receive('2', fromGroup='b')
        receive('3', kind='60001')
        receive('4', fromGroup='a', self=True)
        for _ in range(2):
            receive('5', kind='80002', fromGroup='a')
            receive('6', fromGroup='a')
        self.assertEqual(self.im_forward.call_count, 2)
        row = wx.wx.list_wechat_chatbots('app', include_chats=True)[0]
        self.assertEqual(row['archive_chats'], selected)
        self.assertEqual(row['unsupported_count'], 1)
        self.assertEqual(self.db.hlen('seenical:inbox:' + row['source_id']), 2)
        current = wx.wx.get_wechat_chatbot('app', bid)
        with self.assertRaises(ValueError):
            wx.settings('app', dict(archive_chats='all', expected_archive_chats='all'), current)
        with self.assertRaises(ValueError):
            wx.settings('app', dict(archive_chats=['foreign'], expected_archive_chats=selected), current)
        self.assertNotIn('archive_chats', wx.settings('app', dict(merge_period='month'), current))

        self.db.hset(key, mapping=wx.settings('app', dict(archive_chats='all',
            expected_archive_chats=selected), current))
        receive('2', fromGroup='b')
        receive('3', kind='60001')
        self.assertEqual(self.im_forward.call_count, 2)
        receive('7', fromGroup='b')
        self.assertEqual(self.im_forward.call_count, 3)

    def test_callback_staged_before_ack_and_timeout_recovered_without_duplicate(self):
        from flask import Flask
        from services import wechat_service as service
        bid = self.bind_wechat(im_user_id='33')
        inbox = 'seenical:inbox:' + wx.archive.source_id('app', bid)
        key = wx.wx.get_chatbot_key('app', bid)
        client = Flask(__name__)
        client.register_blueprint(service.bp)
        packet = dict(wcId='wc', messageType='60001',
                      data=dict(wId='wid', fromUser='sender', msgId='once', content='sample'))
        with client.test_client() as http, patch.object(service, 'wechat_chatbot_message_token', 'test'), \
                patch.object(service.executor, 'submit') as submit:
            for _ in range(2):
                self.assertEqual(http.post('/wechat/test/messages', json=packet).status_code, 200)
            submit.assert_called_once()
            ref, = self.db.hkeys(inbox + ':sending')
            self.assertIn(b'sample', self.db.hget(inbox + ':sending', ref))
            self.im_forward.assert_not_called()
            fn, *args = submit.call_args.args
            self.im_forward.side_effect = TimeoutError
            fn(*args)
        wx.request_sync('app', '11', dict(source_id=wx.archive.source_id('app', bid), request_id='request'))
        wx.flush('app')
        self.assertEqual(self.db.hget(key, 'sync_status'), b'synced')
        self.assertTrue(self.db.hexists(key, 'inbox_issue'))
        self.assertFalse(self.db.hexists(key, 'sync_request'))
        self.assertFalse(self.db.hlen(inbox))
        for _ in range(2):
            wx.reconcile_receipt('app', bid, ref.decode(), verified_mid=123)
        self.im_forward.assert_called_once()
        self.assertEqual(json.loads(self.db.hget(inbox, ref))['im_message_id'], '123')
        self.assertFalse(self.db.hlen(inbox + ':sending'))
        self.assertFalse(self.db.hexists(key, 'inbox_issue'))
        self.stub('lanying_file_storage.put_object', {'result': 'ok'})
        submit_index = self.stub('lanying_tasks.process_embedding_file.delay')
        wx.flush('app')
        submit_index.assert_not_called()
        wx.request_sync('app', '11', dict(source_id=wx.archive.source_id('app', bid), request_id='new'))
        wx.flush('app')
        submit_index.assert_called_once()

    def test_receipt_retry_only_with_current_scope_and_confirmed_absence(self):
        bid = self.bind_wechat(im_user_id='33')
        key = wx.wx.get_chatbot_key('app', bid)
        inbox = 'seenical:inbox:' + wx.archive.source_id('app', bid)
        self.im_forward.side_effect = [loops.im.IntakeRejected(), '124']
        wx.receive('wc', dict(wId='wid', fromUser='sender', msgId='1'),
                   dict(content_type='TEXT', content='example', type='CHAT'))
        ref = self.db.hkeys(inbox + ':sending')[0].decode()
        for _ in range(2):
            wx.reconcile_receipt('app', bid, ref, verified_mid=0)
        self.assertEqual(self.im_forward.call_count, 2)
        self.assertEqual(json.loads(self.db.hget(inbox, ref))['im_message_id'], '124')

    def test_manual_resend_timeout_requires_fresh_verification(self):
        bid = self.bind_wechat(im_user_id='33')
        inbox = 'seenical:inbox:' + wx.archive.source_id('app', bid)
        self.im_forward.side_effect = [TimeoutError(), TimeoutError()]
        wx.receive('wc', dict(wId='wid', fromUser='sender', msgId='1'),
                   dict(content_type='TEXT', content='example', type='CHAT'))
        ref = self.db.hkeys(inbox + ':sending')[0].decode()
        with self.assertRaisesRegex(ValueError, 'receipt_unconfirmed'):
            wx.reconcile_receipt('app', bid, ref, verified_mid=0)
        self.assertTrue(self.db.hexists(inbox + ':sending', ref))
        wx.reconcile_receipt('app', bid, ref, verified_mid=125)
        self.assertEqual(self.im_forward.call_count, 2)
        self.assertEqual(json.loads(self.db.hget(inbox, ref))['im_message_id'], '125')

    def test_reconcile_excluded_receipts_discards_without_forwarding_or_replaying(self):
        bid = self.bind_wechat(im_user_id='33')
        key = wx.wx.get_chatbot_key('app', bid)
        inbox = 'seenical:inbox:' + wx.archive.source_id('app', bid)
        self.im_forward.side_effect = TimeoutError
        parsed = dict(content_type='TEXT', content='example', type='CHAT')
        packets = [dict(wId='wid', fromUser='sender', msgId=str(i)) for i in (1, 2)]
        for data in packets:
            wx.receive('wc', data, parsed)
        self.db.hset(key, 'archive_chats', '["another"]')
        for ref, mid in zip(self.db.hkeys(inbox + ':sending'), (0, 517)):
            wx.reconcile_receipt('app', bid, ref.decode(), verified_mid=mid)
            self.assertEqual(self.db.hget(inbox + ':done', ref), b'excluded')
        self.db.hset(key, 'archive_chats', '"all"')
        for data in packets:
            wx.receive('wc', data, parsed)
        self.assertFalse(self.db.hexists(key, 'inbox_issue'))
        self.assertFalse(self.db.hlen(inbox + ':sending'))
        self.assertFalse(self.db.hlen(inbox))
        self.assertEqual(self.im_forward.call_count, 2)

    def test_stalled_receipt_flagged_once_without_automatic_resend(self):
        bid = self.bind_wechat(im_user_id='33')
        key = wx.wx.get_chatbot_key('app', bid)
        source = wx.archive.source_id('app', bid)
        inbox = 'seenical:inbox:' + source
        data = dict(wId='wid', fromUser='sender', msgId='1')
        parsed = dict(content_type='TEXT', content='private sample', type='CHAT')
        wx.receive('wc', data, parsed, submit=MagicMock())
        wx.request_sync('app', '11', dict(source_id=source, request_id='request'))
        wx.flush('app')
        self.assertEqual(self.db.hget(key, 'sync_status'), b'synced')
        self.assertFalse(self.db.hexists(key, 'inbox_issue'))
        ref, = self.db.hkeys(inbox + ':sending')
        pending = json.loads(self.db.hget(inbox + ':sending', ref))
        pending['queued_at'] -= 301
        self.db.hset(inbox + ':sending', ref, json.dumps(pending))
        with self.assertLogs(level='WARNING') as logs:
            wx.flush('app')
            wx.flush('app')
        self.assertEqual(len(logs.output), 1)
        self.assertIn(ref.decode(), logs.output[0])
        self.assertNotIn('private sample', logs.output[0])
        self.assertTrue(self.db.hexists(key, 'inbox_issue'))
        wx.receive('wc', data, parsed)
        self.im_forward.assert_not_called()
        wx.reconcile_receipt('app', bid, ref.decode(), verified_mid=0)
        self.im_forward.assert_called_once()
        self.assertFalse(self.db.hexists(key, 'inbox_issue'))

    def test_submit_rejected_keeps_one_reconcilable_receipt(self):
        self.stub('lanying_im_api.register', dict(code=200, data=dict(user_id=91)))
        bid = self.bind_wechat(ensure_user=True)
        key = wx.wx.get_chatbot_key('app', bid)
        inbox = 'seenical:inbox:' + wx.archive.source_id('app', bid)
        submit = MagicMock(side_effect=RuntimeError)
        for _ in range(2):
            wx.receive('wc', dict(wId='wid', fromUser='sender', msgId='1'),
                       dict(type='CHAT', content_type='TEXT', content='example'), submit=submit)
        submit.assert_called_once()
        self.im_forward.assert_not_called()
        self.assertTrue(self.db.hexists(key, 'inbox_issue'))
        self.assertEqual(self.db.hlen(inbox + ':sending'), 1)

    def test_idle_scan_does_not_block_charge_rollback(self):
        bid = self.bind_wechat(im_user_id='33', auto_archive=False)
        lock = self.stub('lanying_workspace_sync.locked')
        lock.side_effect = lambda _: contextlib.nullcontext()
        self.stub('lanying_wechat_chatbot.maybe_kick_wechat_chatbot')
        wx.flush('app')
        lock.assert_not_called()
        self.assertEqual(wx.wx.delete_wechat_chatbot('app', bid)['result'], 'ok')
        self.assertFalse(wx.wx.get_wechat_chatbot('app', bid))

    def test_unbind_waits_for_archive_boundary(self):
        from lanying_workspace_sync import SyncError
        bid = self.bind_wechat(im_user_id='33')
        source = wx.archive.source_id('app', bid)
        kick = self.stub('lanying_wechat_chatbot.maybe_kick_wechat_chatbot')
        for sender in ('one', 'two'):
            wx.receive('wc', dict(wId='wid', fromUser=sender, msgId='1'),
                       dict(type='CHAT', content_type='TEXT', content='example'))
        wx.request_sync('app', '11', dict(source_id=source, request_id='once'))
        held = set()

        @contextlib.contextmanager
        def exclusive(key):
            if key in held:
                raise SyncError('workspace_busy')
            held.add(key)
            try:
                yield
            finally:
                held.remove(key)

        self.stub('lanying_workspace_sync.locked').side_effect = exclusive
        attempts = []
        def uploading(*args):
            attempts.append(wx.wx.delete_wechat_chatbot('app', bid))
            return {'result': 'ok'}
        self.stub('lanying_file_storage.put_object').side_effect = uploading
        index = self.stub('lanying_tasks.process_embedding_file.delay')
        wx.flush('app')
        self.assertEqual([r['message'] for r in attempts], ['wechat_archive_busy'] * 2)
        kick.assert_not_called()
        self.assertEqual(wx.wx.delete_wechat_chatbot('app', bid)['result'], 'ok')
        kick.assert_called_once()
        wx.flush('app')
        self.assertEqual(index.call_count, 2)
        self.assertFalse(self.db.exists(wx.wx.get_chatbot_key('app', bid)))
        self.assertFalse(self.db.keys('seenical:inbox:' + source + '*'))

    def test_unbind_during_im_config_lookup_stops_receipt(self):
        bid = self.bind_wechat(im_user_id='33')
        self.stub('lanying_wechat_chatbot.maybe_kick_wechat_chatbot')

        def unbind(app):
            self.assertEqual(wx.wx.delete_wechat_chatbot(app, bid)['result'], 'ok')
            return {'lanying_admin_token': 'stub'}

        with patch('lanying_config.get_lanying_connector', side_effect=unbind):
            wx.receive('wc', dict(wId='wid', fromUser='sender', msgId='1'),
                       dict(content_type='TEXT', content='example', type='CHAT'))
        self.im_forward.assert_not_called()
        self.assertFalse(self.db.keys('seenical:inbox:*'))

    def test_unbind_during_im_send_does_not_recreate_inbox(self):
        bid = self.bind_wechat(im_user_id='33')
        inbox = 'seenical:inbox:' + wx.archive.source_id('app', bid)
        self.stub('lanying_wechat_chatbot.maybe_kick_wechat_chatbot')
        def unlink(*args, **kwargs):
            wx.wx.delete_wechat_chatbot('app', bid)
            return '123'
        self.im_forward.side_effect = unlink
        wx.receive('wc', dict(wId='wid', fromUser='sender', msgId='1'),
                   dict(content_type='TEXT', content='example', type='CHAT'))
        self.im_forward.assert_called_once()
        self.assertFalse(self.db.keys(inbox + '*'))
        self.assertFalse(self.db.exists(wx.wx.get_chatbot_key('app', bid)))

    def test_first_group_concurrent_creation_reuses_mapping_and_checks_revocation(self):
        bid = self.bind_wechat(im_user_id='33')
        group = self.stub('lanying_im_api.create_group')
        self.stub('lanying_im_api.filter_group_member_ids', ['41', '33'])
        lock = self.stub('lanying_workspace_sync.locked')
        @contextlib.contextmanager
        def finish_creation(key, wait_seconds):
            self.assertGreater(wait_seconds, 0)
            self.db.set(key, 99)
            yield
        lock.side_effect = finish_creation
        msg = dict(wId='wid', fromUser='sender', fromGroup='g', msgId='1')
        parsed = dict(type='GROUPCHAT', content_type='TEXT', content='verified')
        wx.receive('wc', msg, parsed)
        group.assert_not_called()
        self.im_forward.assert_called_once()
        self.assertEqual(self.im_forward.call_args.args[3], 99)
        @contextlib.contextmanager
        def revoke(key, wait_seconds):
            self.db.set(key, 100)
            self.db.hset(wx.wx.get_chatbot_key('app', bid), 'soft_status', 'disabled')
            yield
        lock.side_effect = revoke
        wx.receive('wc', dict(msg, fromGroup='other', msgId='2'), parsed)
        self.im_forward.assert_called_once()

    def test_settings_conflict_with_archive_returns_binding_changed(self):
        from flask import Flask
        from services import wechat_service as service
        self.stub('services.wechat_service.check_access_token_valid', True)
        client = Flask(__name__)
        client.register_blueprint(service.bp)
        bid = self.bind_wechat(im_user_id='33')
        key = wx.wx.get_chatbot_key('app', bid)
        url = '/service/wechat/configure_wechat_chatbot'
        data = dict(app_id='app', wechat_chatbot_id=bid, bind_type='im_user', im_user_id='33', note='edited')
        pipeline = type(self.db.pipeline())
        execute = pipeline.execute

        def overlap(pipe, *args, **kwargs):
            if pipe.watching:
                self.db.hset(key, 'last_checked_at', 123)
            return execute(pipe, *args, **kwargs)

        with client.test_client() as http:
            with patch.object(pipeline, 'execute', overlap):
                result = http.post(url, json=data)
            self.assertEqual(result.get_json(), dict(code=400, message='wechat_binding_changed'))
            self.assertNotEqual(self.db.hget(key, 'note'), b'edited')
            self.assertEqual(http.post(url, json=data).get_json()['code'], 200)
            self.assertEqual(self.db.hget(key, 'last_checked_at'), b'123')

    def test_inbox_scope_and_reconnect_via_console_endpoints(self):
        from flask import Flask
        from services import wechat_service as service
        self.stub('services.wechat_service.check_access_token_valid', True)
        client = Flask(__name__)
        client.register_blueprint(service.bp)
        with client.test_client() as http:
            def post(action, **body):
                return http.post('/service/wechat/' + action, json=dict(app_id='app', **body)).get_json()
            bid = self.bind_wechat(im_user_id='33')
            wx.receive('wc', dict(wId='wid', fromUser='sender', msgId='1'),
                       dict(content_type='TEXT', content='private', type='CHAT'))
            result = post('list_wechat_chatbots')['data']
            self.assertEqual(result['capabilities']['im_collection'], 1)
            chats = list(result['list'][0]['available_chats'])
            scope = dict(wechat_chatbot_id=bid, archive_chats=chats, expected_archive_chats='all')
            self.assertEqual(post('configure_wechat_chatbot', **scope)['code'], 200)
            self.assertEqual(post('configure_wechat_chatbot', **scope)['code'], 400)
            self.assertEqual(post('configure_wechat_chatbot', wechat_chatbot_id=bid, note='new')['code'], 200)
            old = wx.wx.get_wechat_chatbot('app', bid)
            for patch_data in (dict(note='updated'), dict(w_id='again'), dict(archive_chats='all', expected_archive_chats=chats)):
                fields = wx.settings('app', patch_data, old)
                self.assertFalse({'merge_period', 'auto_archive', 'period_since'} & fields.keys())
            login = wx.wx.get_wid_info_key('app', 'again')
            self.db.hset(login, mapping=dict(create_time=1, status='wait', wechat_chatbot_id=bid,
                                              result=json.dumps({'wcId': 'foreign'})))
            reconnect = dict(wechat_chatbot_id=bid, w_id='again', bind_type='im_user', im_user_id='33')
            self.assertEqual(post('configure_wechat_chatbot', **reconnect)['code'], 400)
            self.db.hset(login, 'result', json.dumps({'wcId': 'wc'}))
            key = wx.wx.get_chatbot_key('app', bid)
            reconnect_binding = wx.wx.configure_wechat_chatbot
            def rename_then_reconnect(*args):
                self.db.hset(key, 'note', 'another window')
                return reconnect_binding(*args)
            with patch.object(wx.wx, 'configure_wechat_chatbot', side_effect=rename_then_reconnect), \
                    patch.object(self.db, 'pipeline', side_effect=AssertionError('redundant settings write')):
                self.assertEqual(post('configure_wechat_chatbot', **reconnect)['code'], 200)
            self.assertEqual(self.db.hget(key, 'note'), b'another window')
            self.assertEqual(self.db.hget(key, 'w_id'), b'again')
            self.assertEqual(post('list_wechat_chatbots')['data']['list'][0]['archive_chats'], chats)
            self.assertEqual(post('configure_wechat_chatbot', wechat_chatbot_id=bid,
                                  archive_chats='all', expected_archive_chats=chats)['code'], 200)
            self.assertEqual(post('list_wechat_chatbots')['data']['list'][0]['archive_chats'], 'all')

    def test_notifier_removed_before_read(self):
        queued, send, model = self.prepare_notification()
        loops.dispatch('app')
        self.members.return_value = []
        loops.execute(*queued.call_args.args)
        self.reader.assert_not_called()
        model.assert_not_called()
        self.assertEqual(send.call_count, 1)

    def test_notifier_removed_during_read(self):
        queued, send, model = self.prepare_notification()
        loops.dispatch('app')
        def revoke(*args):
            self.members.return_value = []
            return self.reader.return_value
        self.reader.side_effect = revoke
        loops.execute(*queued.call_args.args)
        self.reader.assert_called_once()
        model.assert_not_called()
        self.assertEqual(send.call_count, 1)
        self.assertEqual(grow.get_task_run('app', queued.call_args.args[1])['status'], 'error')

    def test_notifier_removed_after_generation(self):
        queued, send, model = self.prepare_notification()
        loops.dispatch('app')
        def revoke(*args):
            self.members.return_value = []
            return model.return_value
        model.side_effect = revoke
        loops.execute(*queued.call_args.args)
        model.assert_called_once()
        self.assertEqual(send.call_count, 1)
        self.assertEqual(grow.get_task_run('app', queued.call_args.args[1])['status'], 'error')

    def test_queue_recovery_reuses_run_after_lost_ack(self):
        queued, send, model = self.prepare_notification()
        queued.side_effect = [TimeoutError(), None]
        loops.dispatch('app')
        run_id = queued.call_args.args[1]
        self.assertEqual(grow.get_task_run('app', run_id)['error_code'], 'queue_unavailable')
        loops.reconcile_delivery('app', 1, 'triage', verified_mid=123)
        self.assertEqual(queued.call_count, 2)
        self.assertEqual(queued.call_args.args[1], run_id)
        self.assertEqual(send.call_count, 1)
        for call in queued.call_args_list:
            loops.execute(*call.args)
        model.assert_called_once()
        self.assertEqual(grow.get_task_run('app', run_id)['status'], 'finish')
        self.assertFalse(self.db.hlen(lib.pending('app') + ':failed'))

    def test_queue_timeout_after_worker_claim_cannot_overwrite_result(self):
        queued, send, model = self.prepare_notification()
        def timeout(*args):
            loops.execute(*args)
            raise TimeoutError()
        queued.side_effect = timeout
        loops.dispatch('app')
        loops.reconcile_delivery('app', 1, 'triage', verified_mid=123)
        queued.assert_called_once()
        model.assert_called_once()
        self.assertEqual(grow.get_task_run('app', queued.call_args.args[1])['status'], 'finish')

    def test_archive_trigger_delivery_and_repeated_decision(self):
        queued, send, model = self.prepare_notification()
        loops.dispatch('app')
        loops.dispatch('app')
        self.assertEqual(queued.call_count, 1)
        for _ in range(2):
            loops.execute(*queued.call_args.args)
        self.assertEqual(model.call_count, 1)
        rid = queued.call_args.args[1]
        run = grow.get_task_run('app', rid)
        self.assertEqual(run['status'], 'finish')
        self.assertEqual(run['text_message_quota_usage'], 0.5)
        self.assertEqual(grow.get_task('app', '7')['keywords'], 'existing')
        card = json.loads(run['proposal'])['seenical_action_card']
        action = dict(task_run_id=rid, action_id=card['action_id'], seenical_session_id='writer',
                      message_id='123', decision='confirm', selected_indexes=[0, 1])
        for _ in range(2):
            res = loops.api('edit', 'app', dict(task_id='7', title_action=action))
            self.assertEqual(res['added_count'], 1)
        self.assertEqual(send.call_count, 3)
        plan = grow.get_task('app', '7')
        self.assertEqual((plan['keywords'], plan['schedule'], plan['revision']), ('existing\nnew', 'off', 3))

    def test_pool(self):
        repo = MagicMock()
        plan = grow.get_task('app', '7')
        raw.reconcile_pool('app', plan, repo, 'head', {})
        changes = repo.commit.call_args.args[1]
        path = next(iter(changes))
        self.assertEqual(changes[path], b'existing\n')
        plan = grow.get_task('app', '7')
        repo.read.return_value = b'existing\ngit\n'
        tree = {path: dict(sha=raw.blob_sha(repo.read.return_value))}
        raw.reconcile_pool('app', plan, repo, 'next', tree)
        plan = grow.get_task('app', '7')
        self.assertEqual(plan['keywords'], 'existing\ngit')
        self.assertEqual(plan['schedule'], 'off')
        repo.read.return_value = b'another edit\n'
        with self.assertRaisesRegex(raw.SyncError, 'title_pool_conflict'):
            raw.reconcile_pool('app', dict(plan, keywords='console'), repo, 'latest', {path: dict(sha='new')})
        repo.commit.assert_called_once()

    def test_initial_provision_and_scope(self):
        self.stub('lanying_embedding.get_app_config_key').side_effect = lambda app: 'config:' + app
        queue = self.stub('lanying_tasks.provision_product_raw.delay')
        for app in ('other', 'app', 'app'):
            emb.save_app_config(app, 'lanying_connector.storage_limit', '1')
        queue.assert_called_once_with('app')
        with self.assertRaises(ValueError):
            lib.library('other', '11')
        with self.assertRaises(ValueError):
            wx.settings('app', dict(im_user_id='22'))
        self.assertFalse(raw.active(dict(scopes_json='[]', repository_id='1', paused=0)))
        with self.assertRaisesRegex(raw.SyncError, 'confirmation'):
            raw.activate('app', {}, {})

    def test_material_snapshot_changes_only_authorized_copies(self):
        workspace = dict(workspace_id='test')
        doc = dict(filename='facts.md', object_name='source', status='finish')
        emb.create_doc_info('app', '11', 'facts.md', 'source', '11-1', 5, '.md', 'file', '', 'vendor', {})
        self.db.rpush(emb.get_embedding_doc_list_key('11'), '11-1')
        self.db.hset(emb.get_embedding_doc_info_key('11', '11-1'), 'status', 'finish')
        row = dict(raw.sync.exports.item('knowledge_base', '11', '11-1', doc, 'kb'),
                   base_sha='', status='pending', server_sha='', source_fingerprint='')
        self.stub('lanying_workspace_sync.mapped_files', [row])
        self.stub('lanying_workspace_sync.source', dict(fingerprint='one', size=5))
        read = self.stub('lanying_workspace_sync.read_source', b'facts')
        def export(tree):
            changes = {}
            catalog = dict(knowledge_bases=[dict(embedding_uuid='11', name='kb', sources=[])])
            states, pending = raw.export('app', workspace, catalog, tree, changes)
            self.assertFalse(pending)
            return changes
        changes = export({})
        path = 'materials/knowledge-bases/11/11-1/facts.md'
        self.assertEqual(changes[path], b'facts')
        tree = {k: dict(type='blob', mode='100644', sha=raw.blob_sha(v)) for k, v in changes.items()}
        row.update(status='synced', base_sha=tree[path]['sha'], server_sha=tree[path]['sha'],
                   source_fingerprint='one')
        self.assertEqual(export(tree), {})
        read.assert_called_once()
        self.db.delete(emb.get_embedding_doc_list_key('11'))
        self.assertIsNone(export(tree)[path])
        tree[path]['sha'] = 'modified'
        with self.assertRaisesRegex(raw.SyncError, 'readonly_changed'):
            export(tree)

    def test_non_admin_path_cannot_confirm(self):
        for op in ('run', 'schedule'):
            with self.assertRaisesRegex(ValueError, 'invalid_action'):
                loops.api(op, 'app', dict(task_id='7', title_action={}))
        with self.assertRaisesRegex(ValueError, 'disabled'):
            loops.api('create', 'other', {})


    def test_subscription_floor_revoke_and_rejoin(self):
        self.stub('lanying_im_api.filter_group_member_ids', ['22'])
        kick = self.stub('lanying_im_api.admin_kick_group_member', {'code': 200})
        engine = self.stub('lanying_intake_loops.storage.get_engine', MagicMock()).return_value
        read = engine.connect.return_value.__enter__.return_value.execute.return_value.scalar
        self.db.set('seenical:ready_seq:app', 8)
        granted = lib.grants_for('app', '88', ['11'], {})
        read.return_value = json.dumps(dict(knowledgeNotifications=['11'], _grants=granted))
        change = dict(embedding_uuid='11', notification_im_user_id='22', ready_seq=8)
        self.assertFalse(loops.subscription('app', dict(conversation_id='88'), change))
        change['ready_seq'] = 9
        self.assertTrue(loops.subscription('app', dict(conversation_id='88'), change))
        self.assertFalse(loops.subscription('app', dict(conversation_id='89'), change))
        self.db.set('seenical:ready_seq:app', 9)
        self.assertEqual(lib.grants_for('app', '88', ['11'], granted), granted)
        self.assertEqual(lib.grants_for('app', '88', [], granted), {})
        kick.assert_called_once_with('app', '88', [22])
        fresh = lib.grants_for('app', '88', ['11'], {})
        self.assertEqual(fresh['11']['after'], 9)

    def test_im_timeout_preserves_recipient_without_reposting(self):
        session = dict(app_id='app', conversation_type='GROUPCHAT', status='ACTIVE', conversation_id='88',
                       bound_im_user_id='77', chatbot_id='bot', seenical_session_id='triage')
        self.stub('lanying_agent_tools_storage.list_seenical_conversation_bindings', [session])
        self.stub('lanying_intake_loops.subscription', True)
        self.stub('lanying_agent_tools._validate_seenical_conversation', {'result': 'ok'})
        self.stub('lanying_im_api.filter_group_member_ids', ['22'])
        send = self.stub('lanying_intake_loops.send')
        send.side_effect = TimeoutError
        emb.create_doc_info('app', '11', 'x.md', 'x', '11-1', 4, '.md', 'file', '', 'vendor', {})
        with tempfile.NamedTemporaryFile() as f:
            lib.ready('app', '11', '11-1', 'x.md', f.name)
        loops.dispatch('app')
        loops.dispatch('app')
        self.assertEqual(self.db.hlen(lib.pending('app') + ':failed'), 1)
        loops.reconcile_delivery('app', 1, 'triage', verified_mid=55)
        self.assertEqual(send.call_count, 1)
        self.assertFalse(self.db.hlen(lib.pending('app') + ':failed'))

    def test_archive_timeout_then_new_message_and_storage_failure(self):
        self.stub('lanying_wechat_chatbot.get_global_wid_info', dict(app_id='app', wechat_chatbot_id='3'))
        key = wx.wx.get_chatbot_key('app', '3')
        self.db.rpush(wx.wx.get_chatbot_ids_key('app'), '3')
        self.db.hset(key, mapping=dict(wx.settings('app', dict(im_user_id='33', auto_archive=False)),
            bind_type='im_user', w_id='wid', wc_id='wc', wechat_chatbot_id='3', soft_status='enabled',
            status='online', create_time=1, note='test'))
        stored = self.stub('lanying_file_storage.put_object', {'result': 'ok'})
        submit = self.stub('lanying_tasks.process_embedding_file.delay')
        submit.side_effect = [TimeoutError(), None, None, None]
        def receive(mid):
            wx.receive('wc', dict(wId='wid', fromUser='sender', msgId=mid),
                       dict(content_type='TEXT', content='message-' + mid, type='CHAT'))
        def request(value):
            wx.request_sync('app', '11', dict(source_id=wx.archive.source_id('app', '3'), request_id=value))
            wx.flush('app')
        receive('1')
        request('a')
        receive('2')
        request('b')
        self.assertEqual([c.args[5] for c in submit.call_args_list], ['11-1', '11-1'])
        self.assertEqual(stored.call_count, 1)
        self.assertEqual(self.db.hget(key, 'sync_status'), b'pending')
        self.db.hset(emb.get_embedding_doc_info_key('11', '11-1'), 'status', 'error')
        wx.flush('app')
        self.assertEqual(self.db.hget(key, 'sync_status'), b'failed')
        self.assertFalse(self.db.hexists(key, 'last_archived_at'))
        request('c')
        self.db.hset(emb.get_embedding_doc_info_key('11', '11-1'), 'file_revision', 1)
        wx.flush('app')
        wx.flush('app')
        self.assertEqual(stored.call_count, 2)
        self.assertNotIn(b'message-1', stored.call_args.args[1].getvalue())
        self.db.hset(emb.get_embedding_doc_info_key('11', '11-2'), 'file_revision', 1)
        wx.flush('app')
        self.assertEqual(self.db.hget(key, 'sync_status'), b'synced')

    def indexed_doc(self, path, tags):
        ext = os.path.splitext(path)[1]
        with open(path, 'rb') as src:
            data = src.read()
        self.db.hset(emb.get_embedding_uuid_key('11'), mapping=dict(vector_enabled=1,
            db_type='pgvector', db_table_name='blocks', tags=json.dumps([{'name': k} for k in tags])))
        emb.create_doc_info('app', '11', 'source' + ext, 'obj', '11-1', len(data), ext, 'file', '', 'vendor', dict(tags=tags))
        self.db.hset(emb.get_embedding_doc_info_key('11', '11-1'), mapping=dict(
            status='finish', file_revision=1, file_sha256=hashlib.sha256(data).hexdigest()))
        conn = MagicMock()
        self.stub('lanying_pgvector.connection', MagicMock()).return_value.__enter__.return_value = conn
        return conn, conn.cursor.return_value.__enter__.return_value.execute

    def test_legacy_tag_edit_cannot_follow_a_concurrent_replacement(self):
        self.stub('lanying_stripe_entitlements.state', {})
        self.stub('lanying_embedding.get_app_config_int', 1)
        with tempfile.NamedTemporaryFile(suffix='.md') as f:
            _, execute = self.indexed_doc(f.name, {'topic': 'old'})
            key = emb.get_embedding_doc_info_key('11', '11-1')
            read = emb.redis_hgetall
            f.write(b'new file')
            f.flush()

            def replace_after_read(pipe, name):
                doc = read(pipe, name)
                if name == key:
                    lib.ready('app', '11', '11-1', 'new.md', f.name, replacement=dict(
                        revision=1, object_name='new-object', tags={'topic': 'new'}))
                return doc

            with patch.object(emb, 'redis_hgetall', side_effect=replace_after_read):
                result = emb.set_doc_tags('app', 'kb', '11-1', {'topic': 'stale'})
            self.assertEqual(result['result'], 'error')
            self.assertEqual(emb.get_doc('11', '11-1')['file_revision'], '2')
            self.assertEqual(emb.set_doc_tags('app', 'kb', '11-1', {'topic': 'busy'})['result'], 'error')
            self.assertEqual(emb.get_doc('11', '11-1')['tags'], {'topic': 'new'})
            execute.assert_not_called()
            self.db.hset(key, 'status', 'finish')
            self.assertEqual(emb.set_doc_tags('app', 'kb', '11-1', {'topic': 'fresh'})['result'], 'ok')
            execute.assert_called_once()

    def test_legacy_tag_update_retry_alert_omits_tag_values(self):
        with tempfile.NamedTemporaryFile(suffix='.md') as f:
            _, execute = self.indexed_doc(f.name, {'topic': 'old'})
            self.db.hdel(emb.get_embedding_doc_info_key('11', '11-1'), 'file_revision')
            alert = self.stub('lanying_slack.async_send_grafana_message_with_filter')
            execute.side_effect = TimeoutError('private-value')
            with patch.object(emb.time, 'sleep'), self.assertLogs(level='WARNING') as logs:
                with self.assertRaises(TimeoutError):
                    emb.set_doc_tags('app', 'kb', '11-1', {'topic': 'private-value'})
            alert.assert_called_once()
            self.assertIn('doc_id:11-1', alert.call_args.args[0])
            self.assertNotIn('private-value', str(alert.call_args) + str(logs.output))
            execute.side_effect = None
            self.assertEqual(emb.set_doc_tags('app', 'kb', '11-1', {'topic': 'private-value'})['result'], 'ok')

    def test_tag_retry_does_not_overwrite_newer_save(self):
        with tempfile.NamedTemporaryFile(suffix='.md') as f:
            conn, execute = self.indexed_doc(f.name, {'topic': 'old'})
            def save(before, after):
                lib.ready('app', '11', '11-1', 'source.md', f.name, replacement=dict(
                    revision=1, expected_tags={'topic': before}, tags={'topic': after}))
            execute.side_effect = [TimeoutError(), None]
            with patch.object(emb.time, 'sleep', side_effect=lambda _: save('A', 'B')), patch.object(emb.logging, 'exception'):
                save('old', 'A')
            self.assertEqual([call.args[1][0].adapted['topic'] for call in execute.call_args_list], ['A', 'B'])
            self.assertEqual(emb.get_doc('11', '11-1')['tags'], {'topic': 'B'})
            conn.rollback.assert_not_called()
            # The file can also change while UPDATE waits on a row lock.
            execute.side_effect = lambda *_: emb.update_doc_field('11', '11-1', 'file_revision', '2')
            save('B', 'C')
            conn.rollback.assert_called_once()

    def test_same_spreadsheet_keeps_row_tags_and_updates_document_defaults(self):
        rows = emb.pd.DataFrame({'item': ['A', 'B'], 'custom_tag_topic': ['alpha', 'beta']})
        for ext in ('.csv', '.xlsx'):
            with self.subTest(ext=ext), tempfile.NamedTemporaryFile(suffix=ext) as f:
                if ext == '.csv':
                    rows.to_csv(f.name, index=False)
                else:
                    with emb.pd.ExcelWriter(f.name) as writer:
                        rows[['item']].to_excel(writer, sheet_name='first', index=False)
                        rows.to_excel(writer, sheet_name='second', index=False)
                tags = {'topic': '', 'region': 'old'}
                conn, execute = self.indexed_doc(f.name, tags)
                for region in ('old', 'new'):
                    lib.ready('app', '11', '11-1', 'source' + ext, f.name, replacement=dict(
                        revision=1, expected_tags=tags, tags=dict(tags, region=region)))
                    sql, params = execute.call_args.args
                    self.assertIn('||', sql)
                    self.assertEqual(params[0].adapted, {'region': region})
                conn.rollback.assert_not_called()
                self.assertEqual(emb.get_doc('11', '11-1')['file_revision'], '1')
                self.assertFalse(self.db.exists(lib.pending('app')))

    def test_replace_keeps_document_and_rejects_old_or_over_quota(self):
        import lanying_tasks as tasks
        self.stub('lanying_stripe_entitlements.state', {})
        quota = self.stub('lanying_embedding.get_app_config_int', 1)
        self.stub('lanying_file_storage.upload', {'result': 'ok'})
        self.stub('lanying_file_storage.stat_object', {'content_length': 3})
        self.stub('lanying_embedding.get_task', {'status': 'processing'})
        self.stub('lanying_embedding.get_embedding_index')
        self.stub('lanying_embedding.update_task_field')
        index = self.stub('lanying_embedding.process_embedding_file')
        self.db.hset(emb.get_embedding_uuid_key('11'), 'vector_enabled', '0')
        emb.create_doc_info('app', '11', 'old.md', 'original', '11-1', 1, '.md', 'file', '', 'vendor', {})
        self.db.rpush(emb.get_embedding_doc_list_key('11'), '11-1')
        self.db.hset(emb.get_embedding_doc_info_key('11', '11-1'), mapping={'status':'finish','file_revision':1})
        def replace(version, tags=None, expected=None):
            tasks.replace_document('t', 'app', '11', dict(doc='11-1', revision=version, tags=tags, expected_tags=expected),
                                   f.name, 'new.md', '.md', 'upload')
        with tempfile.NamedTemporaryFile() as f:
            f.write(b'new')
            f.flush()
            quota.return_value = 0
            with self.assertRaisesRegex(ValueError, 'storage_limit'):
                replace(1)
            self.assertEqual(emb.get_doc('11','11-1')['object_name'], 'original')
            quota.return_value = 1
            replace(1, {'topic': 'first'})
            replace(2)
            self.assertEqual(emb.get_doc('11', '11-1')['tags'], {'topic': 'first'})
            self.db.hset(emb.get_embedding_uuid_key('11'), mapping={'vector_enabled': 1, 'db_type': 'pgvector'})
            update = self.stub('lanying_embedding.update_doc_block_tags_internal')
            update.side_effect = [TimeoutError(), None]
            with self.assertRaises(TimeoutError):
                replace(2, {'topic': 'second'}, {'topic': 'first'})
            replace(2, {'topic': 'second'}, {'topic': 'first'})
            self.assertEqual(update.call_count, 2)
            self.assertEqual(update.call_args.args[3], {'topic': 'second'})
            self.assertFalse(lib.can_replace('app', '11', '11-1', 2, {}, {'topic': 'stale'}))
            with self.assertRaisesRegex(ValueError, 'file_changed'):
                replace(2, {'topic': 'stale'}, {'topic': 'first'})
            f.seek(0)
            f.write(b'abc')
            f.flush()
            with self.assertRaisesRegex(ValueError, 'file_changed'):
                replace(2, {'topic': 'first'}, {'topic': 'first'})
            with self.assertRaisesRegex(ValueError, 'file_changed'):
                replace(1, {'topic': 'stale'})
            self.assertEqual(emb.get_doc('11', '11-1')['tags'], {'topic': 'second'})
        self.assertEqual(emb.get_embedding_doc_id_list('11', 0, -1), ['11-1'])
        self.assertEqual(emb.get_doc('11', '11-1')['file_revision'], '2')
        self.assertEqual(self.db.hget(emb.get_app_embedding_app_info_key('app'), 'storage_file_size'), b'3')
        self.assertEqual(self.db.hlen(lib.pending('app')), 1)
        index.assert_not_called()

    def test_pause_during_title_sync_stops_scheduled_but_not_manual_run(self):
        key = grow.get_task_key('app', '7')
        self.db.hset(key, mapping=dict(schedule='on', git_pool='{}', cycle_type='cycle',
            article_count=1, auto_deploy='on', site_id_list='["64"]'))
        self.stub('lanying_grow_ai._save_task_revision')
        self.stub('lanying_grow_ai.loop_ontology_site')
        self.stub('lanying_grow_ai._task_run_notification_route', {})
        self.stub('lanying_grow_ai.prepare_run_materials')
        queue = self.stub('lanying_tasks.grow_ai_run_task.apply_async')
        def pause(*args, **kwargs):
            self.assertEqual(grow.set_task_schedule('app', '7', 'off', adopt_seenical=True)['result'], 'ok')
            return True
        sync = self.stub('lanying_product_raw.current_pool', True)
        sync.side_effect = pause
        grow.handle_schedule(dict(module='lanying_grow_ai', args=dict(app_id='app', task_id='7')), retry_revision=2)
        sync.assert_called_once()
        queue.assert_not_called()
        self.assertEqual(grow.get_task_run_id_list('app', '7'), [])
        sync.side_effect = None
        result = grow.run_task('app', '7', adopt_seenical=True)
        queue.assert_called_once()
        run = grow.get_task_run('app', result['data']['task_run_id'])
        self.assertEqual(run['auto_publish_site_ids'], ['64'])

    def test_schedule_busy_retries_once_before_pause(self):
        self.db.hset(grow.get_task_key('app', '7'), mapping={'schedule': 'on', 'git_pool': '{}'})
        schedule = dict(module='lanying_grow_ai', args=dict(app_id='app', task_id='7'))
        self.stub('lanying_product_raw.product',dict(workspace_id='w', repository_id='r', scopes_json=raw.GRANT, paused=0))
        lock = self.stub('lanying_workspace_sync.locked')
        lock.side_effect = raw.SyncError('workspace_busy')
        retry = self.stub('lanying_tasks.retry_title_schedule.apply_async')
        self.stub('lanying_grow_ai._save_task_revision')
        grow.handle_schedule(schedule)
        retry.assert_called_once()
        self.assertEqual(grow.get_task('app', '7')['schedule'], 'on')
        grow.handle_schedule(schedule, retry_revision=2)
        self.assertEqual(grow.get_task('app', '7')['schedule'], 'off')
        self.assertEqual(retry.call_count, 1)
        self.assertEqual(self.db.llen(grow.get_task_run_list_key('app', '7')), 0)


    def test_pool_dates_survive_deletion_and_cross_day_reordering(self):
        first, second = ['titles/7/2020-01-0%d.txt' % day for day in (1, 2)]
        files = {first: b'A\nD\n', second: b'B\nD\n'}
        repo = MagicMock()
        repo.read.side_effect = lambda entry: files[entry['path']]
        key = grow.get_task_key('app', '7')

        def sync():
            tree = {p: dict(path=p, sha=raw.blob_sha(data)) for p, data in files.items()}
            raw.reconcile_pool('app', grow.get_task('app', '7'), repo, 'head', tree)

        self.db.hset(key, 'keywords', 'A\nD\nB\nD')
        sync()
        self.db.hset(key, mapping={'keywords': 'B\nD\nD\nC', 'revision': 3})
        sync()
        changes = repo.commit.call_args.args[1]
        self.assertEqual(changes[first], b'D\n')
        self.assertNotIn(second, changes)
        today = next(p for p in changes if p != first)
        self.assertEqual(changes[today], b'C\n')
        files.update(changes)
        sync()
        files[today] += b'Git\n'
        sync()
        self.assertEqual(grow.get_task('app', '7')['keywords'], 'B\nD\nD\nC\nGit')
        repo.commit.assert_called_once()

    def test_file_only_search_skips_vector_request(self):
        from services import openai_service
        self.db.hset(emb.get_embedding_uuid_key('11'), 'vector_enabled', '0')
        model = self.stub('lanying_vendor.get_embedding_model_config')
        libs = [dict(embedding_name='kb', embedding_uuid='11')]
        self.assertEqual(openai_service.multi_embedding_search(
            'app', {}, 'chat', 'query', libs, '', False, 512), [])
        model.assert_not_called()

    def test_archived_document_deleted_before_next_poll(self):
        self.prepare_notification()
        self.assertTrue(emb.delete_doc_from_embedding('app', 'kb', '11-1', MagicMock()))
        wx.receive('wc', dict(wId='wid', fromUser='sender', msgId='2'),
                   dict(content_type='TEXT', content='second receipt', type='CHAT'))
        store = self.stub('lanying_file_storage.put_object', {'result': 'ok'})
        wx.request_sync('app', '11', dict(source_id=wx.archive.source_id('app', '3'), request_id='later'))
        wx.flush('app')
        wx.flush('app')
        store.assert_called_once()
        body = store.call_args.args[1].getvalue()
        self.assertIn(b'second receipt', body)
        self.assertNotIn(b'verified record', body)
        self.assertEqual(emb.get_embedding_doc_id_list('11', 0, -1), ['11-2'])
        self.db.hset(emb.get_embedding_doc_info_key('11', '11-2'), 'file_revision', 1)
        wx.flush('app')
        self.assertEqual(wx.wx.get_wechat_chatbot('app', '3')['sync_status'], 'synced')

    def test_attachment_only_plan_skips_initial_git_pool(self):
        key = grow.get_task_key('app', '7')
        self.db.hset(key, mapping={'keywords': '', 'file_list': '["existing.txt"]', 'schedule': 'on'})
        repo = MagicMock()
        raw.reconcile_pool('app', grow.get_task('app', '7'), repo, 'head', {})
        repo.commit.assert_not_called()
        plan = grow.get_task('app', '7')
        self.assertNotIn('git_pool', plan)
        self.assertTrue(raw.current_pool('app', plan, running=True))
        self.assertEqual(plan['schedule'], 'on')
        self.db.hset(key, 'keywords', 'new')
        raw.reconcile_pool('app', grow.get_task('app', '7'), repo, 'head', {})
        repo.commit.assert_called_once()

    def test_cross_day_lost_commit_ack_and_real_conflict(self):
        a, b = ['titles/7/2020-01-0%d.txt' % day for day in (1, 2)]
        files = {a: b'A\nD\n', b: b'B\n'}
        blobs = {raw.blob_sha(value): value for value in files.values()}
        key = grow.get_task_key('app', '7')
        repo = MagicMock()
        repo.read.side_effect = lambda e: blobs[e['sha']]

        def sync():
            tree = {p: dict(sha=raw.blob_sha(v)) for p, v in files.items()}
            blobs.update({raw.blob_sha(v): v for v in files.values()})
            raw.reconcile_pool('app', grow.get_task('app', '7'), repo, 'head', tree)

        def commit(head, changes):
            files.update(changes)
            raise raw.SyncError('github_unavailable')

        self.db.hset(key, 'keywords', 'A\nD\nB')
        sync()
        self.db.hset(key, mapping={'keywords': 'B\nA\nC', 'revision': 3})
        repo.commit.side_effect = commit
        with self.assertRaisesRegex(raw.SyncError, 'github_unavailable'):
            sync()
        today = max(files)
        files[b], files[today] = files[today], files[b]
        with self.assertRaisesRegex(raw.SyncError, 'title_pool_conflict'):
            sync()
        files[b], files[today] = files[today], files[b]
        sync()
        repo.commit.assert_called_once()
        plan = grow.get_task('app', '7')
        self.assertEqual(plan['keywords'], 'B\nA\nC')
        self.assertEqual(plan['revision'], 3)
        self.assertTrue(json.loads(plan['git_pool'])['custom_order'])
