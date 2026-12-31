"""Isolated integration checks. Test-only dependency: fakeredis==2.26.2."""
import contextlib
import hashlib
import json
import os
import sys
import tempfile
import time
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
        self.stack.enter_context(patch.dict(os.environ, EMBEDDING_DOWNLOAD_DIR=tempfile.gettempdir()))
        if 'lanying_url_loader_selenium' not in sys.modules:
            sys.modules['lanying_url_loader_selenium'] = MagicMock()
            self.addCleanup(sys.modules.pop, 'lanying_url_loader_selenium')
        global loops, grow, raw, wx, lib, emb
        import lanying_intake_loops as loops
        import lanying_product_raw as raw
        import lanying_intake_wechat as wx
        import lanying_tasks
        import lanying_im_api as im
        grow, lib, emb = loops.grow, loops.library, wx.emb
        self.db = fakeredis.FakeRedis()
        for kind in ('get_redis_connection', 'get_redis_stack_connection'):
            self.stub('lanying_redis.' + kind, self.db)
        self.stub('lanying_agent_tools.get_im_binding_projection', dict(status='BOUND', im_user_id='77'))
        self.stub('lanying_seenical_materials.reference_ids', [])
        self.stub('lanying_workspace_events.materials_changed')
        self.stub('services.wechat_service.get_or_register_user', 41)
        self.stub('lanying_config.get_lanying_connector', {'lanying_admin_token': 'stub'})
        self.send_intake = im.send_intake_message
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

    def queued_change(self, call):
        app, run_id = call.args
        return json.loads(grow.get_task_run(app, run_id)['agent_input'])[1]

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
        self.config = engine.connect.return_value.__enter__.return_value.execute.return_value.scalar
        self.config.return_value = json.dumps(dict(knowledgeNotifications=['11'],
            _grants={'11': dict(after=0, group='88', sender='22', joined=1234)}))
        self.stub('lanying_seenical_configuration.locked_configuration').side_effect = (
            lambda *_: dict(configuration=self.config.return_value))
        self.members = self.stub('lanying_im_api.group_member_join_time', 1234)
        self.stub('lanying_chatbot.get_chatbot', dict(name='Paige'))
        self.mounts = self.stub('lanying_config.get_service_config', dict(embeddings={'Paige': ['11']}))
        send = self.stub('lanying_intake_loops.send', '123')
        queued = self.stub('lanying_tasks.seenical_agent_run.delay')
        loops.api('schedule', 'app', dict(task_id=tid, schedule='on', expected_revision=0))
        with tempfile.NamedTemporaryFile() as f:
            f.write(data)
            f.flush()
            for _ in range(2):
                lib.ready('app', '11', '11-1', 'source.md', f.name)
        self.assertEqual(self.db.hlen(lib.pending('app')), 1)
        self.source = self.stub('lanying_workspace_sync.source', dict(object=emb.get_doc('11', '11-1')['object_name']))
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

    def test_library_creation_bounds_im_calls_and_can_finish_after_timeout(self):
        key = emb.get_embedding_uuid_key('11')
        self.db.hdel(key, 'notification_im_user_id')
        self.stub('lanying_config.get_lanying_api_endpoint', 'https://im.example.test')
        response = MagicMock()
        response.json.return_value = dict(code=200, data=dict(user_id=44))
        post = self.stub('lanying_im_api.requests.post', response)
        post.side_effect = [response, response, TimeoutError()]
        opts = {'notification_account': {'ensure_user': True}}
        with self.assertRaises(TimeoutError):
            lib.configure('app', '11', opts, creating=True)
        self.assertEqual([c.kwargs['timeout'] for c in post.call_args_list], [(1, 3)] * 3)
        self.assertFalse(self.db.hexists(key, 'notification_im_user_id'))
        self.stub('lanying_im_api.registered_user', 44)
        post.side_effect = None
        post.reset_mock()
        lib.configure('app', '11', opts)
        self.assertEqual([c.args[0].split('/')[-1] for c in post.call_args_list], ['authmode', 'stranger_chat'])
        self.assertTrue(all(c.kwargs['timeout'] is None for c in post.call_args_list))
        self.assertEqual(self.db.hget(key, 'notification_im_user_id'), b'44')

    def test_provision_notifier_recovers_lost_registration(self):
        key = emb.get_embedding_uuid_key('11')
        self.db.hdel(key, 'notification_im_user_id')
        register = self.stub('lanying_im_api.register')
        register.side_effect = TimeoutError
        lookup = self.stub('lanying_im_api.registered_user', 44)
        auth = self.stub('lanying_im_api.set_auth_mode', dict(code=200))
        stranger = self.stub('lanying_im_api.set_user_stranger_chat', dict(code=200))
        opts = {'notification_account': {'ensure_user': True}}
        with self.assertRaises(TimeoutError):
            lib.configure('app', '11', opts)
        self.assertFalse(self.db.hexists(key, 'notification_im_user_id'))
        for _ in range(2):
            lib.configure('app', '11', opts)
        register.assert_called_once()
        lookup.assert_called_once_with('app', register.call_args.args[1])
        auth.assert_called_once_with('app', 44, 3, timeout=None)
        stranger.assert_called_once_with('app', 44, 2, timeout=None)
        self.assertEqual(self.db.hget(key, 'notification_im_user_id'), b'44')
        self.assertEqual(self.db.hget(key, 'collection_im_user_id'), b'33')

    def test_agent_only_queues_ids_and_reads_saved_input(self):
        from lanying_tasks import seenical_agent_run
        queued, _, model = self.collaboration('current')
        plan = grow.get_task('app', self.tid)
        rid = loops.enqueue('app', plan, 'manual', 'one', 'private task input')['task_run_id']
        queued.assert_called_once_with('app', rid)
        seenical_agent_run.run(*queued.call_args.args)
        self.assertIn('private task input', model.call_args.args[3])

        self.assertTrue(loops.sessions.on_message(self.msg))
        self.assertEqual(self.queued_change(queued.call_args)['body'], self.msg['content'])
        seenical_agent_run.run(*queued.call_args.args, 'stale input', None)
        self.assertIn(self.msg['content'], model.call_args.args[3])
        self.assertNotIn('stale input', model.call_args.args[3])

    def test_missing_agent_input_never_starts_generation(self):
        queued, send, model = self.collaboration('current')
        self.assertTrue(loops.sessions.on_message(self.msg))
        app, rid = queued.call_args.args
        self.db.hdel(grow.get_task_run_key(app, rid), 'agent_input')
        loops.execute(app, rid)
        self.assertEqual(grow.get_task_run(app, rid)['error_code'], 'input_unavailable')
        model.assert_not_called()
        send.assert_not_called()

    def test_agent_retry_retains_result_and_never_enters_writing_queue(self):
        queued, send, model = self.prepare_notification()
        loops.dispatch('app')
        args = queued.call_args.args
        run_id = args[1]
        send.side_effect = loops.im.IntakeRejected()
        loops.execute(*args)
        run = grow.get_task_run('app', run_id)
        history = grow.get_task_run_list('app', run['task_id'])['data']['list'][0]
        self.assertTrue(history['retryable'])
        self.assertNotIn('agent_input', history)
        self.assertNotIn('proposal', history)
        self.assertEqual(grow.task_run_retry('app', run_id)['result'], 'ok')
        queued.assert_called_with('app', run_id)
        self.assertEqual(grow.task_run_retry('app', run_id)['result'], 'error')
        send.side_effect = None
        for _ in range(2):
            loops.execute(*queued.call_args.args)
        model.assert_called_once()
        self.assertEqual(send.call_count, 3)
        self.assertEqual(queued.call_count, 2)
        run = grow.get_task_run('app', run_id)
        self.assertEqual(run['delivery_status'], 'sent')
        self.assertEqual(run['text_message_quota_usage'], 0.5)
        self.assertNotIn('agent_input', run)

    def test_unknown_agent_delivery_cannot_regenerate(self):
        queued, send, model = self.prepare_notification()
        loops.dispatch('app')
        send.side_effect = TimeoutError
        loops.execute(*queued.call_args.args)
        run_id = queued.call_args.args[1]
        self.assertEqual(grow.get_task_run('app', run_id)['delivery_status'], 'unknown')
        self.assertEqual(grow.task_run_retry('app', run_id)['result'], 'error')
        model.assert_called_once()
        queued.assert_called_once()

        key = 'seenical:monitor:failed:app:LOOP:' + str(grow.get_task_run('app', run_id)['task_id'])
        self.assertEqual(self.db.get(key), b'1')
        loops.retry('app', run_id, verified_mid=321)
        self.assertFalse(self.db.exists(key))
        run = grow.get_task_run('app', run_id)
        self.assertEqual((run['status'], run['message_id']), ('finish', '321'))
        self.assertNotIn('agent_input', run)
        queued.assert_called_once()
        model.assert_called_once()

    def test_unknown_proposal_confirmed_missing_redelivers_without_rebilling(self):
        queued, send, model = self.prepare_notification()
        loops.dispatch('app')
        send.side_effect = TimeoutError
        loops.execute(*queued.call_args.args)
        rid = queued.call_args.args[1]
        self.mounts.return_value = {'embeddings': {}}
        with self.assertRaisesRegex(ValueError, 'library_access_removed'):
            loops.retry('app', rid, verified_mid=0)
        self.mounts.return_value = {'embeddings': {'Paige': ['11']}}
        loops.retry('app', rid, verified_mid=0)
        with self.assertRaises(ValueError):
            loops.retry('app', rid, verified_mid=0)
        send.side_effect = None
        loops.execute(*queued.call_args.args)
        self.assertEqual(grow.get_task_run('app', rid)['delivery_status'], 'sent')
        self.assertEqual(send.call_count, 3)
        model.assert_called_once()

    def test_notification_arriving_at_scan_is_processed_once(self):
        queued, send, _ = self.prepare_notification()
        key = lib.pending('app')
        event = self.db.hgetall(key)
        self.db.delete(key)
        scan = self.db.hscan_iter

        def arrive(name, **kwargs):
            if name == key:
                self.db.hset(key, mapping=event)
            return scan(name, **kwargs)

        with patch.object(self.db, 'hscan_iter', side_effect=arrive):
            loops.dispatch('app')
        loops.dispatch('app')
        send.assert_called_once()
        queued.assert_called_once()
        self.assertFalse(self.db.exists(key))

    def test_unmounted_library_only_notifies(self):
        queued, send, model = self.prepare_notification()
        self.mounts.return_value = {'embeddings': {'Other': ['11']}}
        loops.dispatch('app')
        send.assert_called_once()
        queued.assert_not_called()
        self.source.assert_not_called()
        model.assert_not_called()

    def test_unmount_after_enqueue_prevents_download(self):
        queued, send, model = self.prepare_notification()
        loops.dispatch('app')
        self.mounts.return_value = {'embeddings': {}}
        loops.execute(*queued.call_args.args)
        self.source.assert_not_called()
        self.reader.assert_not_called()
        model.assert_not_called()

    def test_interrupted_config_watch_cannot_grant_access_from_cached_mount(self):
        queued, send, model = self.prepare_notification()
        loops.dispatch('app')
        with patch('lanying_config._watch_lost') as watch:
            watch.is_set.return_value = True
            loops.execute(*queued.call_args.args)
        self.source.assert_not_called()
        self.reader.assert_not_called()
        model.assert_not_called()
        send.assert_called_once()

    def test_revoke_during_stat_prevents_body_read(self):
        queued, send, model = self.prepare_notification()
        loops.dispatch('app')
        def revoke(*args):
            self.config.return_value = '{}'
            return self.source.return_value
        self.source.side_effect = revoke
        loops.execute(*queued.call_args.args)
        self.source.assert_called_once()
        self.reader.assert_not_called()
        model.assert_not_called()

    def check_revoke_during_mount(self, stage):
        queued, send, model = self.prepare_notification()
        loops.dispatch('app')
        def revoke(*args):
            if {'read': self.source.called, 'generate': self.reader.called, 'deliver': model.called}[stage]:
                self.config.return_value = '{}'
            return self.mounts.return_value
        self.mounts.side_effect = revoke
        loops.execute(*queued.call_args.args)
        self.assertEqual(self.config.return_value, '{}')
        self.assertEqual(self.reader.call_count, int(stage != 'read'))
        self.assertEqual(model.call_count, int(stage == 'deliver'))
        send.assert_called_once()  # Original notification only.

    def test_revoke_during_mount_prevents_body_read(self):
        self.check_revoke_during_mount('read')

    def test_revoke_during_mount_prevents_generation(self):
        self.check_revoke_during_mount('generate')

    def test_revoke_during_mount_prevents_delivery(self):
        self.check_revoke_during_mount('deliver')

    def test_revoke_during_im_config_lookup_stops_proposal(self):
        queued, send, model = self.prepare_notification()
        loops.dispatch('app')
        def revoke(*args):
            self.config.return_value = '{}'
            return {'lanying_admin_token': 'stub'}
        with patch.object(loops.lanying_config, 'get_lanying_connector', side_effect=revoke):
            loops.execute(*queued.call_args.args)
        model.assert_called_once()
        send.assert_called_once()
        self.assertEqual(grow.get_task_run('app', queued.call_args.args[1])['status'], 'error')

    def test_proposal_and_retry_lock_source_grant_not_destination(self):
        queued, send, model = self.prepare_notification()
        loops.dispatch('app')
        args = queued.call_args.args
        send.side_effect = loops.im.IntakeRejected()
        loops.execute(*args)
        send.side_effect = None
        loops.retry('app', args[1])
        with patch('lanying_seenical_configuration.locked_configuration', return_value=None) as locked:
            loops.execute(*queued.call_args.args)
        locked.assert_called_once()
        self.assertEqual(locked.call_args.args[1]['seenical_session_id'], 'triage')
        self.assertEqual(send.call_count, 2)
        model.assert_called_once()
        self.assertEqual(grow.get_task_run('app', args[1])['status'], 'error')

    def test_pause_during_target_check_prevents_generation(self):
        queued, send, model = self.prepare_notification()
        loops.dispatch('app')
        tid = grow.get_task_run('app', queued.call_args.args[1])['task_id']
        original = loops.group
        def pause(app, binding, task=None):
            if self.reader.called and binding['conversation_id'] == '89':
                plan = grow.get_task(app, tid)
                loops.api('schedule', app, dict(task_id=tid, schedule='off', expected_revision=plan['revision']))
            return original(app, binding, task)
        with patch.object(loops, 'group', side_effect=pause):
            loops.execute(*queued.call_args.args)
        self.assertEqual(grow.get_task('app', tid)['schedule'], 'off')
        model.assert_not_called()
        send.assert_called_once()

    def test_revoke_during_target_check_prevents_generation(self):
        queued, send, model = self.prepare_notification()
        loops.dispatch('app')
        original = loops.group
        def revoke(app, binding, task=None):
            if self.reader.called and binding['conversation_id'] == '89':
                self.config.return_value = '{}'
            return original(app, binding, task)
        with patch.object(loops, 'group', side_effect=revoke):
            loops.execute(*queued.call_args.args)
        self.reader.assert_called_once()
        model.assert_not_called()
        send.assert_called_once()

    def test_revoke_during_target_check_prevents_delivery_and_retry(self):
        queued, send, model = self.prepare_notification()
        loops.dispatch('app')
        args = queued.call_args.args
        original = loops.group
        def revoke(app, binding, task=None):
            if model.called and binding['conversation_id'] == '89':
                self.config.return_value = '{}'
            return original(app, binding, task)
        with patch.object(loops, 'group', side_effect=revoke):
            loops.execute(*args)
        with self.assertRaisesRegex(ValueError, 'subscription_removed'):
            loops.retry('app', args[1])
        send.assert_called_once()
        model.assert_called_once()

    def test_unmount_during_stat_prevents_body_read(self):
        queued, send, model = self.prepare_notification()
        loops.dispatch('app')
        def unmount(*args):
            self.mounts.return_value = {'embeddings': {}}
            return self.source.return_value
        self.source.side_effect = unmount
        loops.execute(*queued.call_args.args)
        self.source.assert_called_once()
        self.reader.assert_not_called()
        model.assert_not_called()

    def test_unmount_during_read_prevents_generation(self):
        queued, send, model = self.prepare_notification()
        loops.dispatch('app')
        def unmount(*args):
            self.mounts.return_value = {'embeddings': {}}
            return self.reader.return_value
        self.reader.side_effect = unmount
        loops.execute(*queued.call_args.args)
        self.reader.assert_called_once()
        model.assert_not_called()

    def test_revoke_during_preflight_cancels_notification(self):
        queued, send, model = self.prepare_notification()
        original = loops.verify_file
        def revoke(*args):
            self.config.return_value = '{}'
            return original(*args)
        with patch.object(loops, 'verify_file', side_effect=revoke):
            loops.dispatch('app')
        send.assert_not_called()
        queued.assert_not_called()

    def test_rejoin_does_not_restore_pending_or_new_notifications(self):
        queued, send, model = self.prepare_notification()
        self.members.return_value = None
        loops.dispatch('app')
        self.members.return_value = 4321
        with self.assertRaisesRegex(ValueError, 'missing_notifier'):
            loops.reconcile_delivery('app', 1, 'triage', verified_mid=0)
        grants = json.loads(self.config.return_value)['_grants']
        with patch.object(loops.im, 'group_member_join_time', side_effect=TimeoutError):
            retained = lib.grants_for('app', '88', ['11'], {**grants, '12': dict(sender='23')})
        self.assertEqual(retained, grants)
        self.assertEqual(retained['11']['joined'], 1234)
        self.assertEqual(lib.grants_for('app', '88', ['11'], {})['11']['joined'], 4321)
        send.assert_not_called()
        queued.assert_not_called()

    def test_notifier_removed_before_read(self):
        queued, send, model = self.prepare_notification()
        loops.dispatch('app')
        self.members.return_value = None
        loops.execute(*queued.call_args.args)
        self.reader.assert_not_called()
        model.assert_not_called()
        self.assertEqual(send.call_count, 1)

    def test_notifier_removed_during_read(self):
        queued, send, model = self.prepare_notification()
        loops.dispatch('app')
        def revoke(*args):
            self.members.return_value = None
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
            self.members.return_value = None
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
        rate = loops.event_rate_key('app', grow.get_task_run('app', run_id)['task_id'])
        self.assertEqual(self.db.zcard(rate), 0)
        key = 'seenical:monitor:failed:app:notification:triage'
        self.assertEqual(self.db.get(key), b'1')
        loops.reconcile_delivery('app', 1, 'triage', verified_mid=123)
        self.assertEqual(self.db.zcard(rate), 1)
        self.assertFalse(self.db.exists(key))
        self.assertEqual(queued.call_count, 2)
        self.assertEqual(queued.call_args.args[1], run_id)
        self.assertEqual(send.call_count, 1)
        for call in queued.call_args_list:
            loops.execute(*call.args)
        model.assert_called_once()
        self.assertEqual(grow.get_task_run('app', run_id)['status'], 'finish')
        self.assertFalse(self.db.hlen(lib.pending('app') + ':failed'))

    def test_manual_queue_retry_clears_only_the_source_notification(self):
        queued, _, _ = self.prepare_notification()
        queued.side_effect = [TimeoutError(), None]
        loops.dispatch('app')
        run_id = queued.call_args.args[1]
        key = 'seenical:monitor:failed:app:notification:'
        self.assertEqual(self.db.get(key + 'triage'), b'1')
        loops.monitor.outcome('app', 'notification', 'writer', False)
        self.assertEqual(grow.task_run_retry('app', run_id)['result'], 'ok')
        self.assertFalse(self.db.exists(key + 'triage'))
        self.assertEqual(self.db.get(key + 'writer'), b'1')

    def test_queue_timeout_after_worker_claim_cannot_overwrite_result(self):
        queued, send, model = self.prepare_notification()
        def timeout(*args):
            loops.execute(*args)
            raise TimeoutError()
        queued.side_effect = timeout
        with patch.object(loops.monitor, 'triggered') as counted:
            loops.dispatch('app')
            self.assertFalse(self.db.hlen(lib.pending('app') + ':failed'))
            self.assertFalse(self.db.exists('seenical:monitor:failed:app:notification:triage'))
            loops.reconcile_delivery('app', 1, 'triage', verified_mid=123)
            counted.assert_called_once()
        queued.assert_called_once()
        model.assert_called_once()
        self.assertEqual(grow.get_task_run('app', queued.call_args.args[1])['status'], 'finish')

    def test_archive_trigger_delivery_and_repeated_decision(self):
        queued, send, model = self.prepare_notification()
        model.return_value['data']['messages'][0]['content'] = json.dumps(
            dict(summary='Review', titles=['existing', 'new']))
        with patch.object(loops.monitor, 'triggered') as triggered:
            loops.dispatch('app')
            loops.dispatch('app')
            triggered.assert_called_once()
        self.assertEqual(queued.call_count, 1)
        run = grow.get_task_run('app', queued.call_args.args[1])
        self.assertEqual(json.loads(run['material_input_snapshot'])['usage_source'], 'wechat')
        for _ in range(2):
            loops.execute(*queued.call_args.args)
        self.assertEqual(model.call_count, 1)
        prompt = model.call_args.args[3]
        self.assertNotIn('references', prompt)
        source = json.loads(prompt.rsplit('\n', 1)[-1])
        self.assertEqual(set(source), {'content'})
        self.assertIn('verified record', source['content'])
        rid = queued.call_args.args[1]
        run = grow.get_task_run('app', rid)
        self.assertEqual(json.loads(run['files'])[0]['doc_id'], '11-1')
        self.assertEqual(run['status'], 'finish')
        self.assertEqual(run['text_message_quota_usage'], 0.5)
        self.assertEqual(grow.get_task('app', '7')['keywords'], 'existing')
        card = json.loads(run['proposal'])['seenical_action_card']
        self.assertEqual(card['status'], 'pending')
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
        emb.save_app_config('ordinary', 'lanying_connector.storage_limit', '1')
        for app in ('other', 'app', 'app'):
            emb.save_app_config(app, 'lanying_connector.storage_limit', '1', provision_raw=True)
        self.assertEqual([call.args for call in queue.call_args_list], [('other',), ('app',)])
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

    def test_product_session_does_not_expand_attached_libraries(self):
        workspace = dict(app_id='app',creation_key=raw.creation_key('app'),
                         scopes_json=json.dumps([dict(seenical_session_id='s',knowledge_base_ids=[])]))
        self.stub('lanying_writing_materials.scope',('s',[],[dict(embedding_uuid='11',embedding_name='kb')]))
        self.stub('lanying_seenical_materials._engine', MagicMock())
        fetch = self.stub('lanying_embedding.get_embedding_doc_id_list',['x']*2001)
        self.assertEqual(raw.sync.collect('app',{},workspace),{})
        fetch.assert_not_called()
        workspace['creation_key']='legacy'
        with self.assertRaisesRegex(raw.sync.materials.MaterialError,'too_large'):
            raw.sync.collect('app',{},workspace)

    def test_selected_scope_does_not_expand_or_share_primary_chats(self):
        def room(sid, bot, uid, gid=None):
            return dict(seenical_session_id=sid, chatbot_id=bot, agent_user_id=uid, conversation_id=gid,
                        conversation_type='GROUPCHAT' if gid else 'CHAT', conversation_name=sid)
        rooms = [room('primary:a','a','1'), room('primary:b','b','2'), room('shared','b','2','99')]
        selection = dict(knowledge_bases=dict(mode='selected', ids=['11']), sessions=dict(mode='selected', ids=['shared']))
        self.stub('lanying_product_raw.inventory', ({'11':dict(embedding_name='one'),'12':dict(embedding_name='two')}, rooms))
        raw.validate_scope('app', {}, selection)
        with self.assertRaises(raw.SyncError):
            raw.validate_scope('app', {}, dict(selection, sessions=dict(mode='selected', ids=['other'])))
        with self.assertRaises(raw.SyncError):
            raw.validate_scope('app', {}, dict(sessions=dict(mode='all', ids=[])))
        workspace = dict(workspace_id='w', scopes_json=raw.sync._json(dict(product=True,sync_scope=selection)),
                         paused=0, repository_id='r')
        self.stub('lanying_seenical_materials._engine', MagicMock())
        rooms.append(room('stale','c','3','100'))
        def authorize(app, actor, request):
            sid = request['seenical_session_id']
            if sid == 'stale':
                raise raw.sync.materials.MaterialError('material_conversation_unavailable')
            return dict(skill_id='writing-'+sid), [dict(embedding_uuid=k) for k in ('11','12')]
        consent = self.stub('lanying_writing_materials.identity_and_knowledge')
        consent.side_effect = authorize
        member = self.stub('lanying_im_api.filter_group_member_ids', ['1'])
        catalog = raw.refresh('app',{},workspace)
        self.assertEqual([s['seenical_session_id'] for s in catalog['sessions']], ['shared'])
        self.assertEqual(consent.call_count, len(rooms))
        self.assertEqual([a['chatbot_id'] for a in catalog['agents']], ['a','b'])
        member.assert_called_once_with('app', '99', ['1'])
        agent = catalog['agents'][0]
        self.assertEqual(agent['library_only_skills'], {'writing-primary:a':'primary:a'})
        self.assertEqual(agent['accessible_session_ids'],['shared'])
        self.assertEqual(agent['knowledge_base_ids'],['11'])
        member.return_value = []
        self.assertEqual(raw.refresh('app',{},workspace)['agents'][0]['accessible_session_ids'],[])
        with self.assertRaisesRegex(raw.sync.materials.MaterialError, 'conversation_unavailable'):
            raw.refresh('app',{},dict(workspace, scopes_json=raw.GRANT))
        self.stub('lanying_product_raw.provision',workspace)
        self.stub('lanying_workspace_sync.load',workspace)
        for body in [dict(confirmed=True),dict(confirmed=True,sync_scope=selection,expected_scope_revision='old')]:
            with self.assertRaises(raw.SyncError):
                raw.activate('app',{},body)

    def test_scope_cleanup_only_removes_unedited_managed_copies(self):
        repo = MagicMock()
        workspace = dict(workspace_id='w', repository_id='r', paused=0, directory='',
            scopes_json=raw.sync._json(dict(product=True, sync_scope=dict(
            sessions=dict(mode='selected',ids=[]), knowledge_bases=dict(mode='all',ids=[])))))
        bindings = [dict(active=0,skill_id='writing-5',seenical_session_id='chat',knowledge_base_ids='[]')]
        catalog = dict(agents=[],sessions=[],knowledge_bases=[])
        path = 'materials/writing-5/'
        files = [dict(path=name,removed=0,base_sha='base') for name in ('edited','clean')]
        self.stub('lanying_workspace_sync.file_rows',files)
        discard = self.stub('lanying_workspace_candidate.discard_pending')
        saved = self.stub('lanying_workspace_sync.file_state')
        tree = {path+k:dict(mode='100644',sha=s) for k,s in [('clean','base'),('edited','new'),('other','untracked')]}
        self.assertEqual(raw.restrict_checkout('app',workspace,repo,tree,'head',bindings,catalog), (True,False))
        repo.commit.assert_called_once_with('head',{path+'clean':None})
        discard.assert_called_once()
        saved.assert_any_call('app', files[0], 'conflict', base_sha='', decision_json=None)
        self.assertEqual(saved.call_args.args[1]['path'],'clean')

    def test_product_large_snapshot_only_reads_changes_and_guards_deletion(self):
        import hashlib
        ids = ['11-' + str(i) for i in range(2100)]
        self.db.rpush(emb.get_embedding_doc_list_key('11'), *ids)
        digest = hashlib.sha256(b'facts').hexdigest()
        with self.db.pipeline() as pipe:
            for did in ids:
                pipe.hset(emb.get_embedding_doc_info_key('11', did), mapping=dict(
                    filename=did+'.md', object_name=did, file_revision=1, status='finish', file_sha256=digest))
            pipe.execute()
        rows, tree, changes = [], {}, {}
        def mapped(app, entries, workspace):
            self.assertEqual(len(entries), 2100)
            if not rows:
                for e in entries.values():
                    rows.append(dict(e, base_sha='', status='pending', server_sha='', source_fingerprint=''))
            return rows
        self.stub('lanying_workspace_sync.mapped_files').side_effect = mapped
        stat = self.stub('lanying_workspace_sync.source', dict(size=5))
        read = self.stub('lanying_workspace_sync.read_source', b'facts')
        def export():
            changes.clear()
            catalog = dict(knowledge_bases=[dict(embedding_uuid='11', name='kb', sources=[])])
            return raw.export('app', {}, catalog, tree, changes)
        states, pending = export()
        self.assertTrue(pending)
        self.assertEqual(len(states), raw.sync.MAX_CYCLE_FILES)
        self.assertNotIn('materials/catalog.json', changes)
        for row in rows[:-1]:
            sha = raw.blob_sha(b'facts')
            row.update(status='synced', base_sha=sha, server_sha=sha, source_fingerprint=digest)
            tree['materials/'+row['path']] = dict(type='blob',mode='100644',sha=sha)
        stat.reset_mock()
        read.reset_mock()
        states, pending = export()
        self.assertFalse(pending)
        self.assertEqual(len(states), 1)
        stat.assert_called_once()
        read.assert_called_once()
        self.assertIn('materials/catalog.json', changes)
        rows.append(dict(rows[0], doc_id='obsolete', path='knowledge-bases/11/obsolete/file.md'))
        with patch.object(emb, 'get_embedding_doc_id_list', side_effect=[ids, ids[:-1]]):
            with self.assertRaisesRegex(raw.SyncError, 'unavailable'):
                export()
        self.assertFalse(changes)
        self.db.delete(emb.get_embedding_doc_info_key('11', ids[2020]))
        with self.assertRaisesRegex(raw.SyncError, 'unavailable'):
            export()
        self.assertFalse(changes)

    def test_non_admin_path_cannot_confirm(self):
        for op in ('run', 'schedule'):
            with self.assertRaisesRegex(ValueError, 'invalid_action'):
                loops.api(op, 'app', dict(task_id='7', title_action={}))
        with self.assertRaisesRegex(ValueError, 'unknown_task'):
            loops.api('run', 'other', dict(task_id='7'))


    def test_membership_lookup_rejects_errors_and_requires_join_time(self):
        self.stub('lanying_config.get_lanying_api_endpoint', 'https://example.invalid')
        post = self.stub('lanying_im_api.requests.post', MagicMock(status_code=200))
        response = post.return_value
        response.json.return_value = dict(code=200, data=[dict(user_id=22, join_time=1234)])
        self.assertEqual(loops.im.group_member_join_time('app', '88', '22'), 1234)
        self.assertEqual(post.call_args.kwargs['json'], dict(group_id=88, user_list=[22]))
        self.assertEqual(post.call_args.args[0], 'https://example.invalid/group/members/info')
        for rows in ([dict(user_id=22)], [dict(user_id=23, join_time=1234)]):
            response.json.return_value = dict(code=200, data=rows)
            with self.assertRaises(ValueError):
                loops.im.group_member_join_time('app', '88', '22')
        join = self.stub('lanying_im_api.admin_join_group_direct')
        post.side_effect = TimeoutError
        with self.assertRaises(TimeoutError):
            lib.grants_for('app', '88', ['11'], {})
        join.assert_not_called()

    def test_subscription_floor_revoke_and_rejoin(self):
        self.stub('lanying_im_api.group_member_join_time', 1234)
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
        kick.assert_not_called()
        engine.begin.return_value.__enter__.return_value.execute.return_value.mappings.return_value.first.return_value = None
        lib.revoke('app', 'triage', '77', granted, {})
        kick.assert_called_once_with('app', '88', [22])
        fresh = lib.grants_for('app', '88', ['11'], {})
        self.assertEqual(fresh['11']['after'], 9)

    def test_deleting_empty_library_registers_first_cleanup_for_tick(self):
        self.stub('lanying_agent_tools_storage.list_seenical_conversation_bindings', [])
        disable = self.stub('lanying_im_api.disable_notification_user')
        for stage in ('lanying_intake_feeds.schedule', 'lanying_intake_wechat.flush',
                      'lanying_intake_loops.dispatch', 'lanying_product_raw.periodic'):
            self.stub(stage)
        self.assertFalse(self.db.smembers(lib.PRODUCTS))
        self.assertTrue(emb.delete_embedding('app', 'kb'))
        lib.tick()
        lib.tick()
        disable.assert_called_once_with('app', '22')
        self.assertFalse(self.db.scard('seenical:disable:app'))

    def test_rejoin_before_cleanup_keeps_account_and_deleted_library_disables_notifier(self):
        kick = self.stub('lanying_im_api.admin_kick_group_member', {'code': 200})
        disable = self.stub('lanying_im_api.disable_notification_user')
        self.stub('lanying_im_api.filter_group_member_ids', ['22'])
        self.stub('lanying_agent_tools_storage.list_seenical_conversation_bindings', [dict(
            app_id='app', bound_im_user_id='77', seenical_session_id='triage')])
        engine = self.stub('lanying_intake_loops.storage.get_engine', MagicMock()).return_value
        grants = {'11': dict(after=0, sender='22', group='88')}
        config = json.dumps(dict(_grants=grants))
        first = engine.begin.return_value.__enter__.return_value.execute.return_value.mappings.return_value.first
        first.side_effect = [TimeoutError(), {'configuration': config}]
        lib.revoke('app', 'triage', '77', grants, {})
        self.assertEqual(self.db.scard('seenical:leave:app'), 1)
        lib.cleanup_accounts('app')
        kick.assert_not_called()
        self.assertEqual(self.db.scard('seenical:leave:app'), 0)
        engine.connect.return_value.__enter__.return_value.execute.return_value.scalar.return_value = config
        self.assertTrue(emb.delete_embedding('app', 'kb'))
        lib.cleanup_accounts('app')
        kick.assert_called_once_with('app', '88', [22])
        disable.assert_called_once_with('app', '22')
        self.assertFalse(self.db.scard('seenical:disable:app'))

    def test_im_timeout_preserves_recipient_without_reposting(self):
        session = dict(app_id='app', conversation_type='GROUPCHAT', status='ACTIVE', conversation_id='88',
                       bound_im_user_id='77', chatbot_id='bot', seenical_session_id='triage')
        self.stub('lanying_agent_tools_storage.list_seenical_conversation_bindings', [session])
        config = dict(knowledgeNotifications=['11'], _grants={'11': dict(
            group='88', sender='22', joined=1234, after=0)})
        self.stub('lanying_im_api.group_member_join_time', 1234)
        self.stub('lanying_intake_loops.session_config', config)
        self.stub('lanying_seenical_configuration.locked_configuration', dict(configuration=json.dumps(config)))
        self.stub('lanying_agent_tools_storage.get_engine', MagicMock())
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
        key = 'seenical:monitor:failed:app:notification:triage'
        loops.notify('app', session, dict(embedding_uuid='other'))
        self.assertEqual(self.db.get(key), b'1')
        loops.reconcile_delivery('app', 1, 'triage', verified_mid=55)
        self.assertFalse(self.db.exists(key))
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

    def test_rate_limited_publication_waits_without_changing_normal_retries(self):
        from lanying_tasks import grow_ai_deply_task_run as task
        self.stub('lanying_grow_ai.get_task_run', dict(task_id='7'))
        self.stub('lanying_background_usage.github_quota')
        retry = self.stub('lanying_tasks.grow_ai_deply_task_run.retry')
        retry.side_effect = RuntimeError('queued')
        response = MagicMock(status_code=429, headers={'Retry-After': '345'})
        deploy = self.stub('lanying_grow_ai.do_deploy_task_run_internal')
        deploy.side_effect = lambda *a, **kw: grow.hosting.observe_site(response, publishing=True)
        with self.assertRaisesRegex(RuntimeError, 'queued'):
            task.run('app', 'run')
        self.assertEqual(retry.call_args.kwargs['countdown'], 345)
        key = grow.get_task_run_key('app', 'run')
        self.assertEqual(self.db.hmget(key, 'deploy_status', 'deploy_fail_times'), [b'retry', b'1'])
        self.assertIn(b'GitHub API rate limit', self.db.hget(key, 'deploy_error_message'))
        deploy.side_effect = RuntimeError('unrelated')
        with self.assertRaisesRegex(RuntimeError, 'queued'):
            task.run('app', 'run')
        self.assertEqual(retry.call_args.kwargs['countdown'], 10)
        deploy.side_effect = None
        deploy.return_value = {'result': 'ok'}
        task.run('app', 'run')
        self.assertEqual(self.db.hmget(key, 'deploy_status', 'deploy_error_message'), [b'success', b''])

    def test_rate_limited_title_schedule_delays_existing_retry_only(self):
        from lanying_workspace_github import Repository
        self.db.hset(grow.get_task_key('app', '7'), mapping={'schedule': 'on', 'git_pool': '{}'})
        schedule = dict(module='lanying_grow_ai', args=dict(app_id='app', task_id='7'))
        self.stub('lanying_product_raw.product', dict(workspace_id='w', repository_id='r', scopes_json=raw.GRANT, paused=0))
        self.stub('lanying_workspace_sync.repository', Repository('owner/repo', 'main', 'stub'))
        response = MagicMock(status_code=429, headers={'Retry-After': '321'})
        response.__enter__.return_value = response
        self.stub('lanying_workspace_github.requests.request', response)
        self.stub('lanying_background_usage.github_quota')
        retry = self.stub('lanying_tasks.retry_title_schedule.apply_async')
        grow.handle_schedule(schedule)
        retry.assert_called_once_with(args=[schedule, 2], countdown=321)
        self.assertEqual(grow.run_task('app', '7'), {'result': 'error', 'message': grow.TITLE_POOL_BUSY})
        self.assertEqual(grow.get_task('app', '7')['schedule'], 'on')
        self.assertEqual(self.db.llen(grow.get_task_run_list_key('app', '7')), 0)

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

    def test_pause_keeps_delivery_and_does_not_replay_paused_receipts(self):
        import lanying_intake_feeds as feeds
        def toggle(state):
            lib.configure('app','11',dict(im_collection=dict(enabled=state)))
        bid = self.bind_wechat(im_user_id='33', auto_archive=True)
        inbox = 'seenical:inbox:' + wx.archive.source_id('app', bid)
        def message(i, submit=None):
            wx.receive('wc',dict(wId='wid',fromUser='sender',msgId=str(i)),
                       dict(content_type='TEXT',content='msg',type='CHAT'),submit)
        message(1)
        toggle(False)
        lib.configure('app','11',dict(im_collection=dict(ensure_user=True)))
        delayed = []
        message(2,lambda *args: delayed.append(args))
        status = dict(embedding_uuid='11')
        lib.describe('app',[status])
        self.assertFalse(status['im_collection']['enabled'])
        self.assertEqual(status['collection_status']['pending_count'],1)
        self.assertTrue(status['collection_status']['last_received_at'])
        self.assertNotIn('web_login', status['im_collection'])
        self.db.hset('seenical:im-owners:app', '33', '12:collection_im_user_id')
        lib.describe('app', [status])
        self.assertNotIn('web_login', status['im_collection'])
        self.db.hset('seenical:im-owners:app', '33', '11:collection_im_user_id')
        lib.describe('app', [status])
        self.assertTrue(status['im_collection']['web_login'])
        self.stub('lanying_feed_reader.rss',[('rss',dict(ref='r',published=1,text='news'))])
        feeds.collect('app','11',dict(source_id='s',merge_period='batch',kind='rss',_since={'rss':0}),
                      self.db,'prefix',2)
        self.assertTrue(self.db.hexists('prefix:receipts','r'))
        self.assertFalse(self.db.exists('prefix:pending'))
        store = self.stub('lanying_intake_wechat.store',True)
        with patch('time.time',return_value=time.time()+172800):
            wx.flush('app')
            store.assert_not_called()
        toggle(True)
        fn,*args = delayed[0]
        fn(*args)
        message(2)
        self.assertEqual(self.db.hlen(inbox),1)
        message(3)
        self.assertEqual(self.db.hlen(inbox),2)
        self.assertEqual(self.im_forward.call_count,4)

    def test_automation_switch_rechecks_queued_feeds_and_keeps_manual_sync(self):
        import lanying_intake_feeds as feeds
        config = loops.lanying_config
        poll = self.stub('lanying_tasks.seenical_feed_check.delay')
        fetch = self.stub('lanying_feed_reader.website', [])
        name = feeds.key('app', '11')
        source = dict(kind='website', source_id='site', enabled=True, next_check_at=1, poll_minutes=60)
        self.db.hset(name, 'site', json.dumps(source))
        with patch.multiple(config, mode='etcd', prefix='/cfg/', configs={}):
            key = '/cfg/global.lanying_connector.seenical_automation_enabled'
            feeds.schedule('app')
            poll.assert_called_once_with('app', '11', 'site')
            config.configs[key] = False
            feeds.schedule('app')
            poll.assert_called_once()
            feeds.check('app', '11', 'site')
            fetch.assert_not_called()
            self.assertEqual(json.loads(self.db.hget(name, 'site')), source)
            self.assertFalse(feeds.due(dict(enabled=False, _flush_at=1), 2))
            self.db.hset(name, 'site', json.dumps(dict(source, _manual='request')))
            feeds.check('app', '11', 'site')
            fetch.assert_called_once()
            config.configs[key] = True
            self.assertTrue(feeds.due(source, 2))
            del config.configs[key]
            self.assertTrue(feeds.due(source, 2))

    def test_automation_switch_keeps_wechat_receipts_until_resume(self):
        self.bind_wechat(im_user_id='33', auto_archive=True)
        store = self.stub('lanying_intake_wechat.store', True)
        with patch.dict(os.environ, LANYING_CONNECTOR_SEENICAL_AUTOMATION_ENABLED='false'):
            wx.receive('wc', dict(wId='wid', fromUser='sender', msgId='1'),
                       dict(content_type='TEXT', content='sample', type='CHAT'))
            self.im_forward.assert_called_once()
            with patch('time.time', return_value=time.time() + 172800):
                wx.flush('app')
                store.assert_not_called()
                os.environ['LANYING_CONNECTOR_SEENICAL_AUTOMATION_ENABLED'] = 'true'
                wx.flush('app')
                store.assert_called_once()
                wx.flush('app')
                store.assert_called_once()

    def test_automation_switch_keeps_notification_and_manual_agent(self):
        queued, send, _ = self.prepare_notification()
        with patch.object(loops.lanying_config, 'seenical_automation_enabled', return_value=False):
            loops.dispatch('app')
            send.assert_called_once()
            queued.assert_not_called()
            plan = grow.get_task('app', loops.sessions.groups('app')[0]['task_id'])
            loops.enqueue('app', plan, 'manual', 'manual')
            queued.assert_called_once()
        loops.dispatch('app')
        queued.assert_called_once()

    def test_automation_switch_skips_matched_messages_without_chat_fallback(self):
        queued, _, _ = self.collaboration('current')
        with patch.object(loops.lanying_config, 'seenical_automation_enabled', return_value=False):
            self.assertTrue(loops.sessions.on_message(self.msg))
            self.assertFalse(loops.sessions.on_message(dict(self.msg, to=dict(uid=999))))
            queued.assert_not_called()
        self.assertTrue(loops.sessions.on_message(dict(self.msg, msgId=222)))
        queued.assert_called_once()

    def test_automation_switch_blocks_event_writing_only(self):
        self.prepare_writing_event('on')
        plan = grow.get_task('app', '7')
        change = json.loads(self.db.hvals(lib.pending('app'))[0])
        change.update(ready_seq=2, created_at=2100000000)
        self.db.hset(emb.get_embedding_doc_info_key('11', '11-1'), 'ready_seq', 2)
        with patch.object(grow, 'run_task') as run:
            with patch.object(loops.lanying_config, 'seenical_automation_enabled', return_value=False):
                loops.notify('app', loops.bound('app', plan), change)
                run.assert_not_called()
            run.return_value = dict(result='ok', data=dict(task_run_id='r'))
            loops.notify('app', loops.bound('app', plan), change)
            run.assert_called_once()

    def test_github_feed_limit_preserves_next_check_and_unknown_delivery(self):
        import socket
        import lanying_intake_feeds as feeds
        key = feeds.key('app', '11')
        source = dict(kind='github', source_id='sub', enabled=True, next_check_at=1, poll_minutes=30,
                      target='org/repo', events=['release'], _since={'release': 1}, merge_period='batch')
        self.stub('lanying_webpage.socket.getaddrinfo', [(socket.AF_INET, socket.SOCK_STREAM, 6, '', ('93.184.215.14', 443))])
        pool = self.stub('lanying_webpage._pool', MagicMock()).return_value
        self.stub('lanying_background_usage.github_quota')
        for status, expected in [(404, 'source_check_failed'), (429, 'github_rate_limited'), (429, 'delivery_unknown')]:
            self.db.hset(key, 'sub', json.dumps(source))
            if expected == 'delivery_unknown':
                self.db.set(key + ':sub:sending', '1')
            pool.urlopen.return_value = MagicMock(status=status, headers={})
            feeds.check('app', '11', 'sub')
            self.assertNotIn('Authorization', pool.urlopen.call_args.kwargs['headers'])
            saved = json.loads(self.db.hget(key, 'sub'))
            self.assertEqual(saved['last_error'], expected)
            self.assertGreater(saved['next_check_at'], time.time())

    def test_feed_settings_and_delivery(self):
        import lanying_intake_feeds as feeds
        self.stub('lanying_feed_reader.canonical').side_effect = lambda url: url
        data = dict(op='create', kind='rss', name='News', target='https://news.example/feed', enabled=False,
                    request_id='r1', poll_minutes=60, merge_period='batch', include_summary=False)
        def configure(**changes):
            lib.configure('app', '11', {'source_change': changes})
        configure(**data)
        configure(**data)
        self.assertEqual(self.db.smembers(lib.PRODUCTS), {b'app'})
        row = dict(embedding_uuid='11')
        lib.describe('app', [row])
        source, = row['subscriptions']
        self.assertFalse(source['enabled'])
        self.assertNotIn('_since', source)
        sid = source['source_id']
        with self.assertRaises(ValueError):
            configure(**dict(data, request_id='r2'))
        with self.assertRaises(ValueError):
            feeds.configure('other', '11', dict(op='remove', source_id=sid, expected_revision=1))
        store = self.stub('lanying_intake_wechat.store', True)
        enqueue = self.stub('lanying_tasks.seenical_feed_check.delay')
        feeds.schedule('app')
        enqueue.assert_not_called()
        feed = self.stub('lanying_feed_reader.rss', [
            ('rss', dict(published=50, ref='old', text='history')),
            ('rss', dict(published=None, ref='unknown', text='undated')),
            ('rss', dict(published=2000000001, ref='new', text='new content'))])
        for rid in ('check1', 'check1', 'check2'):
            configure(op='sync', request_id=rid, source_id=sid)
            with patch('time.time', return_value=2000000002):
                feeds.check('app', '11', sid)
        self.assertEqual(feed.call_count, 2)
        self.im_forward.assert_called_once()
        self.assertEqual(self.im_forward.call_args.args[3], 33)
        store.assert_called_once()
        self.assertEqual(store.call_args.args[3], b'new content')
        configure(op='update', expected_revision=1, source_id=sid, enabled=True, name='News',
                  poll_minutes=30, merge_period='day', include_summary=True)
        feeds.schedule('app')
        enqueue.assert_called_once_with('app', '11', sid)
        with self.assertRaises(ValueError):
            configure(op='remove', source_id=sid, expected_revision=1)
        configure(op='remove', source_id=sid, expected_revision=2)
        feeds.check('app', '11', sid)
        self.assertFalse(feeds.subscriptions('app', '11'))
        self.assertEqual(feed.call_count, 2)

    def test_feed_readers(self):
        import lanying_feed_reader as reader
        xml = b'<rss><channel><item><title>News</title><guid>1</guid><description>summary</description></item></channel></rss>'
        self.assertEqual(reader.xml_page(xml, None, 'https://example.org/', None, False)[0][0]['text'], 'News')
        xml = b'<feed xmlns="urn:atom"><entry><title>A</title><id>1</id><published>2026-12-25T11:00:00Z</published></entry></feed>'
        self.assertTrue(reader.xml_page(xml, None, 'https://example.org/', None)[0][0]['published'])
        with self.assertRaises(ValueError):
            reader.xml_page(b'<!DOCTYPE rss><rss/>', None, '', None)
        for link in ['http://127.0.0.1', 'https://user@example.org', 'http://[::1]/']:
            with self.assertRaises(ValueError):
                reader.canonical(link)
        roots = ['https://example.org/docs/']
        self.assertTrue(reader.within(roots[0] + 'item', roots))
        for link in ['https://example.org/docs-old', roots[0]+'%2e%2e/private','https://other.org/docs/']:
            self.assertFalse(reader.within(link, roots))
        item = dict(id=12, html_url=roots[0], number=2, created_at='2026-12-25T11:00:00Z')
        fetch = self.stub('lanying_feed_reader.read', [item, dict(item, id=13, pull_request={})])
        data = dict(target='org/repo', events=['issue','pull_request'], _since={'issue': 1, 'pull_request': 1})
        self.assertEqual([kind for kind, _ in reader.github(data)], ['issue', 'pull_request'])
        self.assertTrue(fetch.call_args.args[0].startswith('https://api.github.com/repos/org/repo/issues?'))

    def test_feed_website_reuses_document(self):
        import lanying_intake_feeds as feeds
        self.stub('lanying_feed_reader.canonical').side_effect = lambda url: url
        url = 'https://news.example/'
        req = dict(type='url', url=url, register_source=dict(website_scope='page', enabled=False,
                   poll_minutes=1440, request_id='site-1'))
        sid = feeds.register_site('app', '11', req)
        self.assertEqual(feeds.register_site('app', '11', req), sid)
        page = dict(url=url, title='News', content='first')
        fetch = self.stub('lanying_feed_reader.website', [page])
        put = self.stub('lanying_file_storage.put_object', {'result':'ok'})
        def ready(trace, app, uid, obj, name, doc):
            with tempfile.NamedTemporaryFile() as f:
                f.write(put.call_args.args[1].getvalue())
                f.flush()
                lib.ready(app, uid, doc, name, f.name)
        self.stub('lanying_tasks.process_embedding_file_internal').side_effect = ready
        replace = self.stub('lanying_tasks.replace_document')
        feeds.check('app', '11', sid)
        def check(rid):
            feeds.configure('app', '11', dict(op='sync', source_id=sid, request_id=rid))
            feeds.check('app', '11', sid)
        check('again')
        self.assertEqual(feeds.subscriptions('app', '11')[0]['status'], 'idle')
        replace.assert_not_called()
        page['content'] = 'second'
        check('changed')
        replace.assert_called_once()
        self.assertEqual(replace.call_args.args[3], dict(doc='11-1', revision=1, website_sync=True))
        fetch.side_effect = ValueError('offline')
        check('offline')
        self.assertEqual(feeds.subscriptions('app', '11')[0]['status'], 'failed')
        self.assertEqual(emb.get_embedding_doc_id_list('11', 0, -1), ['11-1'])
        put.assert_called_once()

    def test_feed_website_retry_uses_latest_page_and_keeps_manual_edit(self):
        import lanying_intake_feeds as feeds
        self.stub('lanying_feed_reader.canonical').side_effect = lambda url: url
        url = 'https://news.example/'
        sid = feeds.register_site('app', '11', dict(type='url', url=url, register_source=dict(
            website_scope='page', enabled=False, poll_minutes=1440, request_id='first')))
        page = dict(url=url, title='News', content='first')
        self.stub('lanying_feed_reader.website', [page])
        put = self.stub('lanying_file_storage.put_object', {'result':'ok'})
        self.stub('lanying_stripe_entitlements.state', {})
        self.stub('lanying_embedding.get_app_config_int', 1)
        self.stub('lanying_embedding.get_embedding_index')
        self.db.hset(emb.get_embedding_uuid_key('11'), 'vector_enabled', '0')
        doc = '11-1'
        def process(trace, app, uid, obj, name, doc_id):
            if put.call_count == 2:
                emb.update_doc_field(uid, doc_id, 'status', 'error')
                return
            with tempfile.NamedTemporaryFile() as f:
                f.write(put.call_args.args[1].getvalue())
                f.flush()
                lib.ready(app, uid, doc_id, name, f.name)
            emb.update_doc_field(uid, doc_id, 'status', 'finish')
        self.stub('lanying_tasks.process_embedding_file_internal').side_effect = process
        def sync(request):
            if request:
                feeds.configure('app', '11', dict(op='sync', source_id=sid, request_id=request))
            feeds.check('app', '11', sid)
            return feeds.subscriptions('app', '11')[0]['status']
        # The object and doc ID were saved, but the worker never claimed the file.
        with patch.object(emb, 'get_doc', side_effect=TimeoutError):
            self.assertEqual(sync(None), 'failed')
        self.assertEqual(emb.get_doc('11', doc)['status'], 'wait')
        page['content'] = 'second'
        self.assertEqual(sync('retry-wait'), 'failed')
        self.assertEqual(put.call_args.args[1].getvalue(), f'# News\n\nsecond\n\n{url}\n'.encode())
        self.assertEqual(emb.get_doc('11', doc)['status'], 'error')
        page['content'] = 'new'
        self.assertEqual(sync('retry'), 'idle')
        self.assertEqual(put.call_count, 3)
        self.assertEqual(put.call_args.args[1].getvalue(), f'# News\n\nnew\n\n{url}\n'.encode())
        self.assertEqual(emb.get_embedding_doc_id_list('11', 0, -1), [doc])
        self.assertEqual(self.db.hlen(lib.pending('app')), 1)
        page['content'] = 'updated'
        upload = self.stub('lanying_file_storage.upload', {'result':'ok'})
        self.stub('lanying_file_storage.stat_object', {'content_length':len(f'# News\n\nupdated\n\n{url}\n')})
        self.assertEqual(sync('update'), 'idle')
        updated = emb.get_doc('11', doc)
        self.assertEqual(updated['website_sha256'], updated['file_sha256'])
        with tempfile.NamedTemporaryFile() as f:
            f.write(b'editorial')
            f.flush()
            lib.ready('app', '11', doc, 'edited.md', f.name, replacement=dict(revision=2, object_name='edited'))
        emb.update_doc_field('11', doc, 'status', 'finish')
        self.assertEqual(sync('unchanged'), 'idle')
        page['content'] = 'changed again'
        self.assertEqual(sync('conflict'), 'failed')
        upload.assert_called_once()
        self.assertEqual(emb.get_doc('11', doc)['object_name'], 'edited')
        self.assertEqual(self.db.hlen(lib.pending('app')), 3)

    def prepare_writing_event(self, auto_deploy):
        self.prepare_notification()
        plan = grow.get_task('app', '7')
        binding = loops.bound('app', plan)
        self.config.return_value = self.config.return_value.replace('"88"', '"89"')
        rule = dict(sources=['library:11'], chat_types=['group'], messages=['attachment'])
        config = dict(trigger=dict(kind='event', session=dict(message_rules=[rule])))
        self.assertTrue(loops.writing_config_valid('app', config))
        rule['sources'].append('library:')
        self.assertFalse(loops.writing_config_valid('app', config))
        rule['sources'].pop()
        self.stub('lanying_grow_ai._save_task_revision')
        self.stub('lanying_grow_ai.loop_ontology_site')
        self.stub('lanying_grow_ai._task_run_notification_route', {})
        self.stub('lanying_seenical_materials.set_references', [])
        queue = self.stub('lanying_tasks.grow_ai_run_task.apply_async')
        sync = self.stub('lanying_product_raw.current_pool', True)
        key = grow.get_task_key('app','7')
        self.db.hset(key, mapping=dict(git_pool='{}', article_count=4, auto_deploy=auto_deploy,
                                      image_count=0, word_count_min=100, word_count_max=500, prompt='topic',
                                      site_id_list='["64"]'))
        patch_data = dict(task_config=config, cycle_type='none', schedule='off')
        self.assertEqual(grow.patch_task('app','7',patch_data,expected_plan_revision=2,adopt_seenical=True)['result'],'ok')
        self.assertEqual(grow.run_task('app','7')['result'],'error')
        self.assertEqual(grow.set_task_schedule('app','7','on',expected_revision=3,adopt_seenical=True)['result'],'ok')
        change = json.loads(self.db.hvals(lib.pending('app'))[0])
        loops.notify('app',binding,change)
        queue.assert_not_called()
        change['created_at'] = 2100000000
        for _ in range(2):
            loops.notify('app',binding,change)
        queue.assert_called_once()
        sync.assert_not_called()
        run_id = queue.call_args.kwargs['args'][1]
        run = grow.get_task_run('app',run_id)
        self.assertEqual(run['article_count'],1)
        self.assertEqual(grow.get_task('app','7')['keywords'],'existing')
        self.stub('lanying_chatbot.get_chatbot',dict(name='Paige',user_id=66))
        self.stub('lanying_grow_ai.find_title').side_effect = AssertionError
        return run_id

    def test_redirected_rss_records_final_hosts_before_auto_writing(self):
        import lanying_intake_feeds as feeds
        now = 2000000000
        source = dict(source_id='feed-a', kind='rss', target='https://old.example.com/rss.xml',
                      merge_period='day', include_summary=False, _since={'rss': now}, _baseline=True)
        prefix = feeds.key('app', '11') + ':feed-a'
        store = self.stub('lanying_intake_wechat.store')
        self.stub('lanying_webpage.socket.getaddrinfo', [(0, 0, 0, '', ('8.8.8.8', 443))])
        pool = self.stub('lanying_webpage._pool', MagicMock()).return_value
        for host in ('kb.example.com', 'other.example.com'):
            xml = f'<rss><channel><item><guid>{host}</guid><title>News</title></item></channel></rss>'
            page = MagicMock(status=200, headers={})
            page.read.side_effect = [xml.encode(), b'']
            pool.urlopen.side_effect = [
                MagicMock(status=301, headers={'Location': f'https://{host}/rss.xml?private=1'}), page]
            feeds.collect('app', '11', source, self.db, prefix, now)
        feeds.archive('app', '11', source, self.db, prefix, feeds.window(now, 'day')[1], None)
        store.assert_called_once()
        summary = store.call_args.kwargs['summary']
        self.assertEqual(summary['feed_hosts'], ['kb.example.com', 'old.example.com', 'other.example.com'])
        self.assertNotIn('private', json.dumps(summary))
        doc = dict(source_summary=json.dumps(summary))
        change = dict(embedding_uuid='11')
        site = self.stub('lanying_grow_ai.get_task_site_list', [dict(site_url='https://kb.example.com/')])
        self.assertTrue(loops.publication_source('app', dict(auto_deploy='on'), change, doc))
        site.return_value = [dict(site_url='https://old.example.com/')]
        self.assertTrue(loops.publication_source('app', dict(auto_deploy='on'), change, doc))
        self.assertFalse(loops.publication_source('app', dict(auto_deploy='off'), change, doc))
        self.db.hset(feeds.key('app', '11'), source['source_id'], json.dumps(source))
        summary['feed_hosts'].remove('old.example.com')
        doc = dict(source_summary=json.dumps(summary))
        self.assertTrue(loops.publication_source('app', dict(auto_deploy='on'), change, doc))
        site.return_value = [dict(site_url='https://unrelated.example.com/')]
        self.assertFalse(loops.publication_source('app', dict(auto_deploy='on'), change, doc))

    def test_auto_writing_skips_own_feed_and_site_before_queue(self):
        import lanying_intake_feeds as feeds
        self.prepare_writing_event('on')
        plan = dict(grow.get_task('app', '7'), app_id='app')
        session = loops.bound('app', plan)
        change = json.loads(self.db.hvals(lib.pending('app'))[0])
        doc = emb.get_embedding_doc_info_key('11', '11-1')
        site = dict(site_url='https://test.site.chatai101.com/', canonical_link='https://kb.example.com/')
        self.stub('lanying_grow_ai.get_site', site)
        self.stub('lanying_grow_ai.ready_custom_domain_urls', ['https://alias.example.com/'])
        run = self.stub('lanying_grow_ai.run_task', dict(result='ok', data=dict(task_run_id='new')))
        self.db.hset(feeds.key('app', '11'), 'feed-a', json.dumps(dict(target='https://KB.example.com/rss.xml')))

        def submit(seq, channel, url='', task=plan):
            self.db.hset(doc, mapping=dict(ready_seq=seq, source_summary=json.dumps(
                dict(channel=channel, source_id='feed-a', url=url))))
            loops.submit_writing('app', task, session['seenical_session_id'], dict(change, ready_seq=seq))

        submit(2, 'rss')
        submit(3, 'website', 'https://test.site.chatai101.com/a')
        submit(4, 'website', 'http://alias.example.com./b')
        run.assert_not_called()
        self.assertEqual(self.db.zcard('seenical:event-rate:app:7'), 1)
        submit(5, 'website', 'https://other.example.com/kb.example.com')
        submit(6, 'rss', task=dict(plan, auto_deploy='off'))
        self.assertEqual(run.call_count, 2)

    def test_writing_event_releases_only_confirmed_queue_failures(self):
        self.prepare_writing_event('on')
        plan = grow.get_task('app', '7')
        doc = emb.get_embedding_doc_info_key('11', '11-1')
        change = json.loads(self.db.hvals(lib.pending('app'))[0])
        rate = loops.event_rate_key('app', '7')
        self.stub('lanying_seenical_materials.release_owner')
        queue = self.stub('lanying_tasks.grow_ai_run_task.apply_async')
        queue.side_effect = TimeoutError()
        with self.assertLogs(level='ERROR'):
            for seq in range(2, 22):
                self.db.hset(doc, 'ready_seq', seq)
                with self.assertRaisesRegex(ValueError, 'writing_queue_failed'):
                    loops.submit_writing('app', plan, 'writer', dict(change, ready_seq=seq))
        self.assertEqual(self.db.zcard(rate), 1)  # Only the original successful event.
        self.assertEqual(grow.get_task('app', '7')['schedule'], 'on')

        def claimed(args, countdown):
            self.assertTrue(grow.transition_run_dispatch(*args))
            raise TimeoutError()

        queue.side_effect = claimed
        with self.assertLogs(level='ERROR'):
            for _ in range(2):
                loops.submit_writing('app', plan, 'writer', dict(change, ready_seq=21))
        self.assertEqual(queue.call_count, 21)
        self.assertEqual(self.db.zcard(rate), 2)

    def test_concurrent_writing_retry_keeps_one_slot_after_failed_dispatch(self):
        self.prepare_writing_event('on')
        plan = grow.get_task('app', '7')
        change = dict(json.loads(self.db.hvals(lib.pending('app'))[0]), ready_seq=2)
        self.db.hset(emb.get_embedding_doc_info_key('11', '11-1'), 'ready_seq', 2)
        self.stub('lanying_seenical_materials.release_owner')
        queue = self.stub('lanying_tasks.grow_ai_run_task.apply_async')
        queue.side_effect = [TimeoutError(), None]
        reserve = loops.reserve_event

        def compete(*args):
            accepted = reserve(*args)
            if attempt.call_count == 1:
                with self.assertRaisesRegex(ValueError, 'writing_queue_failed'):
                    loops.submit_writing('app', plan, 'writer', change)
            return accepted

        with patch.object(loops, 'reserve_event', side_effect=compete) as attempt, self.assertLogs(level='ERROR'):
            loops.submit_writing('app', plan, 'writer', change)
        loops.submit_writing('app', plan, 'writer', change)
        self.assertEqual(queue.call_count, 2)
        self.assertEqual(self.db.zcard(loops.event_rate_key('app', '7')), 2)  # Includes the initial event.
        self.assertEqual(self.db.hget(loops.writing_key('app', '7'), '2'), queue.call_args.kwargs['args'][1].encode())

    def test_writing_event_limit_and_sliding_window(self):
        self.prepare_writing_event('off')
        plan = grow.get_task('app', '7')
        run = self.stub('lanying_grow_ai.run_task', dict(result='ok', data=dict(task_run_id='r')))
        with patch.object(loops, 'verify_writing'), patch.object(loops, 'time') as clock:
            clock.time.return_value = time.time()
            for seq in range(2, 21):
                loops.submit_writing('app', plan, 'writer', dict(ready_seq=seq))
            clock.time.return_value += 599
            loops.submit_writing('app', plan, 'writer', dict(ready_seq=20))
            self.assertEqual(run.call_count, 19)
            self.assertEqual(grow.get_task('app', '7')['schedule'], 'on')
            clock.time.return_value += 1
            loops.submit_writing('app', plan, 'writer', dict(ready_seq=21))
            clock.time.return_value += 1
            for seq in range(22, 42):
                loops.submit_writing('app', plan, 'writer', dict(ready_seq=seq))
            self.assertEqual(run.call_count, 39)
            paused = grow.get_task('app', '7')
            self.assertEqual((paused['schedule'], paused['schedule_message']), ('off', 'event_rate_limit'))
            # One accepted event expires, leaving one slot regardless of the rejected event.
            clock.time.return_value += 599
            grow.set_task_schedule('app', '7', 'on', adopt_seenical=True, expected_revision=paused['revision'])
            resumed = grow.get_task('app', '7')
            self.assertEqual(resumed['schedule'], 'on')
            loops.submit_writing('app', resumed, 'writer', dict(ready_seq=42))
            self.assertEqual(run.call_count, 40)

    def test_auto_publish_pins_git_destination_when_queued(self):
        site = dict(site_id='64', github_url='https://github.com/org/site', github_token='secret',
                    github_base_branch='release', github_base_dir='/docs', commit_type='pull_request')
        self.stub('lanying_grow_ai.get_site', site)
        self.stub('lanying_grow_ai.make_task_run_result_zip_file', {'result': 'ok'})
        plan_key = grow.get_task_key('app', '7')
        self.db.hset(plan_key, mapping=dict(app_id='app', auto_deploy='on', site_id_list='["64"]',
                                            target_dir='/qa', target_summary_dir='guides'))
        key = grow.get_task_run_key('app', 'run')
        self.db.hset(key, mapping=dict(create_time=1, task_id='7', zip_file='batch.zip', status='success'))
        job = self.stub('lanying_tasks.grow_ai_deply_task_run.apply_async')
        self.assertEqual(grow.finish_task_run('app', 'run', grow.get_task_run('app', 'run'))['result'], 'ok')
        job.assert_called_once_with(args=['app', 'run'], kwargs={'auto_upgrade_site_id': '64'}, countdown=5)
        run = grow.get_task_run('app', 'run')
        self.assertEqual(run['auto_publication_target'], ['org/site', 'release', 'docs', 'pull_request', '/qa', 'guides'])
        self.assertNotIn('secret', str(self.db.hgetall(key)))
        for change in [dict(commit_type='branch'), dict(github_url='https://github.com/org/another')]:
            with patch.dict(site, change):
                result = grow.do_deploy_task_run_internal('app', 'run', True, auto_upgrade_site_id='64')
                self.assertFalse(result['retry'])
                self.assertIn('settings changed', result['message'])
        for field, original, changed in [('target_dir', '/qa', 'qa'), ('target_summary_dir', 'guides', '/guides')]:
            self.db.hset(plan_key, field, changed)
            result = grow.do_deploy_task_run_internal('app', 'run', True, auto_upgrade_site_id='64', is_retry=True)
            self.assertFalse(result['retry'])
            self.assertIn('settings changed', result['message'])
            self.db.hset(plan_key, field, original)

    def test_writing_event_auto_publish_rechecks_access(self):
        run_id = self.prepare_writing_event('on')
        article = self.stub('lanying_grow_ai.do_run_task_article', dict(result='ok', article_info={'title': 'article'}))
        self.stub('lanying_grow_ai.make_task_run_result_zip_file').side_effect = [
            dict(result='error', message='packaging failed'), dict(result='ok')]
        self.stub('lanying_grow_ai.incrby_service_usage')
        self.stub('lanying_grow_ai.get_task_site_list', [{'site_id': '64'}])
        self.stub('lanying_grow_ai.get_site', {'site_id': '64'})
        publish = self.stub('lanying_grow_ai.enqueue_task_run_publication')
        self.assertEqual(grow.do_run_task_internal('app', run_id, True)['message'], 'packaging failed')
        publish.assert_not_called()
        self.assertEqual(grow.do_run_task_internal('app', run_id, 0)['result'], 'ok')
        article.assert_called_once()
        publish.assert_called_once()
        self.assertEqual(publish.call_args.kwargs['kwargs']['auto_upgrade_site_id'], '64')
        grow.update_task_run_field('app', run_id, 'zip_file', 'batch.zip')
        self.mounts.return_value = {}
        result = grow.do_deploy_task_run_internal('app', run_id, 0, auto_upgrade_site_id='64')
        self.assertEqual(result['result'], 'error')
        self.assertIn('knowledge source', result['message'])

    def test_writing_event_uses_one_verified_file_not_titles(self):
        run_id = self.prepare_writing_event('off')
        self.assertEqual(grow.get_task_run('app', run_id)['auto_publish_site_ids'], [])
        model = self.stub('lanying_grow_ai.do_run_task_article',dict(result='error',message='test',retry=False))
        self.stub('lanying_grow_ai.make_task_run_result_zip_file',dict(result='error',message='file not exist'))
        grow.do_run_task_internal('app',run_id,0)
        model.assert_called_once()
        self.assertIn('verified record',model.call_args.args[2]['event_body'])
        self.mounts.return_value = {}
        self.assertFalse(grow.do_run_task_internal('app',run_id,0)['retry'])
        model.assert_called_once()

    def test_writing_event_upload_failure_requires_verified_manual_retry(self):
        run = self.prepare_writing_event('off')
        self.stub('lanying_grow_ai.get_task_site_list', [])
        self.stub('lanying_grow_ai.clean_user_message_count')
        self.stub('lanying_grow_ai.send_task_run_notification')
        model = self.stub('lanying_grow_ai.generate_article', dict(result='ok', article_url_prefix='',
                          article_text='# Article\nBody', message_quota_usage=1))
        upload = self.stub('lanying_file_storage.upload', dict(result='error', message='fail to upload file'))
        queue = self.stub('lanying_tasks.grow_ai_run_task.apply_async')
        with tempfile.TemporaryDirectory() as folder:
            self.stub('lanying_utils.get_temp_filename', os.path.join(folder, 'article.md'))
            result = grow.do_run_task('app', run, True)
            self.assertFalse(result['retry'])
            self.assertEqual(grow.get_task_run('app', run)['status'], 'error')
            model.assert_called_once()
            mounts = self.mounts.return_value
            self.mounts.return_value = {}
            self.assertEqual(grow.task_run_retry('app', run)['result'], 'error')
            queue.assert_not_called()
            self.mounts.return_value = mounts
            self.assertEqual(grow.task_run_retry('app', run)['result'], 'ok')
            queue.assert_called_once()
            self.assertEqual(queue.call_args.kwargs['args'][1], run)
            upload.side_effect = TimeoutError
            self.assertFalse(grow.do_run_task('app', run, True)['retry'])
            self.assertEqual(model.call_count, 2)
        self.assertEqual(grow.get_task('app','7')['keywords'], 'existing')

    def test_writing_event_timeout_after_upload_stops_queue_retry(self):
        import lanying_tasks as tasks
        from redis.exceptions import TimeoutError as RedisTimeout
        run = self.prepare_writing_event('on')
        dispatch = grow.get_task_run('app', run)['dispatch_id']
        self.stub('lanying_grow_ai.send_task_run_notification')
        publish = self.stub('lanying_grow_ai.enqueue_task_run_publication')
        article = self.stub('lanying_grow_ai.do_run_task_article', dict(result='ok', article_info={'title':'saved'}))
        read = grow.get_task_run
        def read_run(app, run_id):
            if article.called:
                raise RedisTimeout('read after upload')
            return read(app, run_id)
        with patch.object(grow, 'get_task_run', side_effect=read_run), patch.object(
                tasks.grow_ai_run_task, 'retry', side_effect=AssertionError) as retry:
            tasks.grow_ai_run_task.run('app', run, dispatch)
        retry.assert_not_called()
        publish.assert_not_called()
        article.assert_called_once()
        self.assertEqual(read('app', run)['status'], 'error')

    def test_writing_event_redis_outage_does_not_replay_paid_generation(self):
        import lanying_tasks as tasks
        from redis.exceptions import TimeoutError as RedisTimeout
        run = self.prepare_writing_event('off')
        dispatch = grow.get_task_run('app', run)['dispatch_id']
        self.stub('lanying_grow_ai.send_task_run_notification')
        self.stub('lanying_grow_ai.get_task_site_list', [])
        self.stub('lanying_grow_ai.clean_user_message_count')
        self.stub('lanying_grow_ai.make_task_run_result_zip_file', dict(result='ok'))
        self.stub('lanying_grow_ai.incrby_service_usage')
        model = self.stub('lanying_grow_ai.generate_article', dict(result='ok', article_url_prefix='',
                          article_text='# Article\nBody', message_quota_usage=1))
        upload = self.stub('lanying_file_storage.upload', dict(result='ok'))
        execute = self.db.execute_command
        def outage(*args, **kwargs):
            if upload.called:
                raise RedisTimeout('result and error status unavailable')
            return execute(*args, **kwargs)
        worker = tasks.grow_ai_run_task
        with tempfile.TemporaryDirectory() as folder:
            self.stub('lanying_utils.get_temp_filename', os.path.join(folder, 'article.md'))
            with patch.object(self.db, 'execute_command', side_effect=outage), patch.object(
                    worker, 'retry', side_effect=RuntimeError('queued again')) as retry:
                with self.assertRaisesRegex(RuntimeError, 'queued again'):
                    worker.run('app', run, dispatch)
                retry.assert_called_once()
            worker.run('app', run, dispatch)
            self.assertEqual(grow.get_task_run('app', run)['status'], 'error')
            model.assert_called_once()
            upload.assert_called_once()
            # Only a verified manual retry gives the run a new dispatch ID.
            with patch.object(worker, 'apply_async') as queue:
                self.assertEqual(grow.task_run_retry('app', run)['result'], 'ok')
                new_dispatch = queue.call_args.kwargs['args'][2]
            self.assertNotEqual(new_dispatch, dispatch)
            worker.run('app', run, dispatch)
            model.assert_called_once()
            worker.run('app', run, new_dispatch)
            self.assertEqual(grow.get_task_run('app', run)['status'], 'success')
            self.assertEqual(model.call_count, 2)

    def test_feed_batch_paces_per_app_and_retries_only_one_429(self):
        import lanying_intake_feeds as feeds
        items = [('rss', dict(text=str(i), published=100, ref=str(i))) for i in range(12)]
        self.stub('lanying_feed_reader.rss', items)
        source = dict(source_id='rss', merge_period='batch', kind='rss', _since={'rss': 0})
        self.im_forward.side_effect = self.send_intake
        post = self.stub('lanying_im_api.post_send_message')
        sent = []

        def respond(*args, **kwargs):
            sent.append((args[6], time.time()))
            if len(sent) == 11:
                return MagicMock(status_code=429, json=MagicMock(side_effect=ValueError))
            response = MagicMock(status_code=200)
            response.json.return_value = {'msg_ids': [len(sent)]}
            return response

        post.side_effect = respond
        with patch('time.time', return_value=100.) as clock, patch('time.sleep') as sleep:
            sleep.side_effect = lambda seconds: setattr(clock, 'return_value', clock.return_value + seconds)
            feeds.collect('app', '11', source, self.db, 'rss', 100)
            feeds.collect('app', '11', source, self.db, 'rss', 100)
            feeds._wait_for_im_slot(self.db, 'other')
            self.assertEqual(time.time(), sent[-1][1])
            feeds._wait_for_im_slot(self.db, 'app')
            self.assertGreaterEqual(time.time() - sent[-1][1], .125)
        self.assertEqual([s[0] for s in sent], [str(i) for i in range(11)] + ['10', '11'])
        self.assertTrue(all(b[1] - a[1] >= .125 for a, b in zip(sent, sent[1:])))
        self.assertGreaterEqual(sent[11][1] - sent[10][1], 1)
        self.assertEqual(self.db.hlen('rss:pending'), 12)
        self.assertFalse(self.db.exists('rss:sending'))

    def test_feed_repeated_429_is_retryable_but_missing_receipt_is_not(self):
        import lanying_intake_feeds as feeds
        import lanying_im_api as im
        self.stub('lanying_feed_reader.github', [('issue', dict(text='A', published=100, ref='a'))])
        source = dict(source_id='gh', merge_period='batch', kind='github', _since={'issue': 0})
        self.im_forward.side_effect = self.send_intake
        post = self.stub('lanying_im_api.post_send_message', MagicMock(status_code=429))
        self.stub('lanying_intake_feeds._wait_for_im_slot')
        with patch('time.sleep'), self.assertRaises(im.IntakeRejected):
            feeds.collect('app', '11', source, self.db, 'gh', 100)
        self.assertEqual(post.call_count, 2)
        self.assertFalse(self.db.exists('gh:sending', 'gh:receipts', 'gh:pending'))
        post.return_value = MagicMock(status_code=200)
        post.return_value.json.return_value = {'code': 200, 'msg_ids': []}
        with self.assertRaisesRegex(ValueError, 'delivery_unknown'):
            feeds.collect('app', '11', source, self.db, 'gh', 100)
        feeds.collect('app', '11', source, self.db, 'gh', 100)
        self.assertEqual(post.call_count, 3)
        self.assertTrue(self.db.hexists('gh:sending', 'a'))
        self.assertFalse(self.db.exists('gh:pending'))

    def test_feed_im_throttle_rechecks_early_then_resumes_normal_polling(self):
        import lanying_intake_feeds as feeds
        key = feeds.key('app', '11')
        source = dict(kind='rss', source_id='sub', target='https://news.example/feed', enabled=True,
                      next_check_at=100, poll_minutes=30, _since={'rss': 1}, merge_period='batch')
        self.db.hset(key, 'sub', json.dumps(source))
        self.stub('lanying_feed_reader.rss', [('rss', dict(ref=r, text=r, published=99)) for r in 'abc'])
        self.stub('lanying_intake_wechat.store', True)
        self.stub('lanying_intake_feeds._wait_for_im_slot')
        limited = feeds.im.IntakeRateLimited
        self.im_forward.side_effect = ['1', limited(), limited(), '2', '3']
        with patch.object(feeds, 'time') as clock:
            clock.time.return_value = 100
            feeds.check('app', '11', 'sub')
            failed, = feeds.subscriptions('app', '11')
            self.assertEqual(failed['next_check_at'], 160)
            self.assertFalse(feeds.due(failed, 159))
            self.assertFalse(self.db.exists(key + ':sub:sending'))
            clock.time.return_value = 160
            feeds.check('app', '11', 'sub')
        recovered, = feeds.subscriptions('app', '11')
        self.assertEqual((recovered['status'], recovered['next_check_at']), ('idle', 1960))
        self.assertEqual([c.args[6] for c in self.im_forward.call_args_list], list('abbbc'))

    def test_feed_persistent_im_throttle_only_rechecks_once_until_recovery(self):
        import lanying_intake_feeds as feeds
        key = feeds.key('app', '11')
        source = dict(kind='github', source_id='sub', enabled=True, next_check_at=100, poll_minutes=1440,
                      _since={'issue': 1}, merge_period='batch', status='idle')
        self.db.hset(key, 'sub', json.dumps(source))
        fetch = self.stub('lanying_feed_reader.github', [('issue', dict(ref='a', text='A', published=99))])
        self.stub('lanying_intake_feeds._wait_for_im_slot')
        self.stub('lanying_background_usage.outcome')
        self.im_forward.side_effect = feeds.im.IntakeRateLimited()
        with patch.object(feeds, 'time') as clock:
            def check(now):
                clock.time.return_value = now
                feeds.check('app', '11', 'sub')
                return json.loads(self.db.hget(key, 'sub'))['next_check_at']

            day = 24 * 60 * 60
            self.assertEqual(check(100), 160)
            self.assertEqual(check(160), 160 + day)
            self.assertEqual(check(220), 160 + day)
            self.assertEqual(fetch.call_count, 2)
            self.assertEqual(self.im_forward.call_count, 4)
            self.assertEqual(check(160 + day), 160 + 2 * day)
            fetch.return_value = []
            self.assertEqual(check(160 + 2 * day), 160 + 3 * day)
            now = 160 + 3 * day
            fetch.return_value = [('issue', dict(ref='b', text='B', published=now - 1))]
            self.assertEqual(check(now), now + 60)

    def test_feed_slot_timeout_rechecks_only_enabled_sources(self):
        import lanying_intake_feeds as feeds
        key = feeds.key('app', '11')
        self.stub('lanying_feed_reader.github', [('issue', dict(ref='a', text='A', published=99))])
        for enabled in (True, False):
            source = dict(kind='github', source_id='sub', enabled=enabled, poll_minutes=30,
                          next_check_at=100 if enabled else None, _since={'issue': 1}, merge_period='day')
            if not enabled:
                source['_manual'] = 'request'
            self.db.hset(key, 'sub', json.dumps(source))
            with patch.object(feeds, 'time') as clock, patch.object(self.db, 'set', return_value=False):
                clock.time.return_value = 100
                clock.monotonic.side_effect = [0, 3, 10]
                feeds.check('app', '11', 'sub')
                clock.sleep.assert_called_once()
            saved = json.loads(self.db.hget(key, 'sub'))
            self.assertEqual(saved['next_check_at'], 160 if enabled else None)
            self.assertEqual(bool(feeds.due(saved, 160)), enabled)
            self.im_forward.assert_not_called()
            self.assertFalse(self.db.exists(key + ':sub:sending'))

    def test_feed_receipt_unknown_does_not_redeliver(self):
        import lanying_intake_feeds as feeds
        data = dict(op='create', kind='github', name='Code', target='Owner/Repo', enabled=False,
                    request_id='repo', poll_minutes=30, merge_period='batch', events=['issue'])
        sid = feeds.configure('app', '11', data)
        self.assertEqual(feeds.subscriptions('app','11')[0]['target'], 'owner/repo')
        self.stub('lanying_feed_reader.github', [('issue', dict(text='one', published=2000000000, ref='ref'))])
        self.im_forward.side_effect = TimeoutError
        store = self.stub('lanying_intake_wechat.store')
        with patch('time.time', return_value=2000000002):
            for request in ['a','b']:
                feeds.configure('app','11',dict(op='sync',request_id=request,source_id=sid))
                feeds.check('app','11',sid)
                self.assertEqual(feeds.subscriptions('app','11')[0]['last_error'], 'delivery_unknown')
            store.assert_not_called()
            feeds.reconcile_receipt('app','11',sid,'ref',verified_mid=555)
            feeds.check('app','11',sid)
            store.assert_called_once()
            self.im_forward.assert_called_once()

    def test_feed_day_manual_update_combines_pending_and_new_entries(self):
        import lanying_intake_feeds as feeds
        self.stub('lanying_intake_feeds._wait_for_im_slot')
        data = dict(op='create', kind='github', name='Code', target='Owner/Repo', enabled=False,
                    request_id='repo', poll_minutes=60, merge_period='day', events=['issue'])
        sid = feeds.configure('app', '11', data)
        now = 2000000000
        items = [('issue', dict(text='A', published=now, ref='a'))]
        self.stub('lanying_feed_reader.github', items)
        store = self.stub('lanying_intake_wechat.store')
        with patch('time.time', return_value=now):
            feeds.configure('app','11',dict(op='update', source_id=sid, expected_revision=1, name='Code',
                            enabled=True, poll_minutes=60, merge_period='day', events=['issue']))
            feeds.check('app','11',sid)
            store.assert_not_called()
            items.append(('issue', dict(text='B', published=now, ref='b')))
            feeds.configure('app','11',dict(op='sync',request_id='manual',source_id=sid))
            feeds.check('app','11',sid)
            items.append(('issue', dict(text='C', published=now, ref='c')))
            feeds.configure('app','11',dict(op='sync',request_id='manual2',source_id=sid))
            feeds.check('app','11',sid)
            store.assert_not_called()
        with patch('time.time', return_value=feeds.window(now, 'day')[1]):
            feeds.check('app','11',sid)
        store.assert_called_once()
        self.assertEqual(store.call_args.args[3], b'A\n\n---\n\nB\n\n---\n\nC')

    def test_feed_day_retry_finishes_previous_window_before_new_rss_entries(self):
        import lanying_intake_feeds as feeds
        self.stub('lanying_feed_reader.canonical').side_effect = lambda url: url
        now = 2000000000
        end = feeds.window(now, 'day')[1]
        items = [('rss', dict(text='A', published=now, ref='a'))]
        self.stub('lanying_feed_reader.rss', items)
        put = self.stub('lanying_file_storage.put_object', {'result':'ok'})
        def index(trace, app, uid, obj, name, doc):
            with tempfile.NamedTemporaryFile() as f:
                f.write(put.call_args.args[1].getvalue())
                f.flush()
                lib.ready(app, uid, doc, name, f.name)
            if put.call_count == 1:
                emb.update_doc_field(uid, doc, 'status', 'error')
                raise ValueError('indexing failed after file was saved')
        self.stub('lanying_tasks.process_embedding_file_internal').side_effect = index
        with patch('time.time', return_value=now):
            sid = feeds.configure('app','11',dict(op='create',kind='rss',name='News',target='https://news.example/',
                enabled=False,request_id='rss',poll_minutes=60,merge_period='day',include_summary=False))
            feeds.configure('app','11',dict(op='sync',request_id='one',source_id=sid))
            feeds.check('app','11',sid)
            put.assert_not_called()
        with patch('time.time', return_value=end):
            feeds.check('app','11',sid)
            self.assertEqual(feeds.subscriptions('app','11')[0]['status'],'failed')
            items.append(('rss', dict(text='B', published=end, ref='b')))
            feeds.configure('app','11',dict(op='sync',request_id='two',source_id=sid))
            feeds.check('app','11',sid)
            self.assertEqual(feeds.subscriptions('app','11')[0]['status'],'idle')
            put.assert_called_once()
            self.assertEqual(self.db.hlen(lib.pending('app')), 1)
        with patch('time.time', return_value=feeds.window(end, 'day')[1]):
            feeds.check('app','11',sid)
        self.assertEqual([c.args[1].getvalue() for c in put.call_args_list], [b'A', b'B'])
        self.assertEqual(self.db.hlen(lib.pending('app')), 2)

    def test_feed_day_boundary_archives_once(self):
        import lanying_intake_feeds as feeds
        data = dict(op='create', kind='github', name='Code', target='Owner/Repo', enabled=False,
                    request_id='repo', poll_minutes=30, merge_period='day', events=['release'])
        sid = feeds.configure('app','11',data)
        now = 2000000000
        self.stub('lanying_feed_reader.github', [('release', dict(text='one', published=now, ref='ref'))])
        store = self.stub('lanying_intake_wechat.store')
        with patch('time.time', return_value=now):
            feeds.configure('app','11',dict(op='update', source_id=sid, expected_revision=1, name='Code',
                            enabled=True, poll_minutes=1440, merge_period='day', events=['release']))
            feeds.check('app','11',sid)
        self.im_forward.assert_called_once()
        store.assert_not_called()
        with patch('time.time', return_value=feeds.window(now,'day')[1]):
            feeds.check('app','11',sid)
            feeds.check('app','11',sid)
        store.assert_called_once()
        self.assertEqual(store.call_args.kwargs['summary']['merge_period'],'day')

    def test_writing_event_create_is_paused_and_scope_limited(self):
        from flask import Flask
        from services import grow_ai_service as service
        app = Flask(__name__)
        self.stub('services.grow_ai_service.check_access_token_valid', True)
        queue = self.stub('lanying_grow_ai.executor.submit')
        rule = dict(sources=['library:11'], messages=['attachment'], chat_types=['group'])
        config = dict(trigger=dict(kind='event', session=dict(message_rules=[rule])))
        data = dict(app_id='app', chatbot_id='bot', name='News', prompt='Topic', site_template='seenical',
                    schedule='off', run_immediately=False, task_config=config, cycle_type='none')
        def create(**changes):
            with app.test_request_context(json=dict(data, **changes)):
                return service.create_task().get_json()
        for changes in [dict(schedule='on'), dict(run_immediately=True), dict(keywords='topic'),
                        dict(task_config={'trigger': None})]:
            self.assertEqual(create(**changes)['code'],400)
        result = create()
        self.assertEqual(result['code'],200)
        tid = str(result['data']['task_id'])
        saved = grow.get_task('app',tid)
        self.assertEqual(saved['task_config'],config)
        self.assertEqual(saved['schedule'],'off')
        self.assertEqual(grow.run_task('app',tid)['result'],'error')
        queue.assert_not_called()
        changes = dict(schedule='off',cycle_type='none',task_config={'trigger':None})
        self.assertEqual(grow.patch_task('app',tid,changes,expected_plan_revision=1,adopt_seenical=True)['result'],'error')
        self.assertEqual(grow.patch_task('app',tid,changes,expected_plan_revision=0,adopt_seenical=True)['result'],'ok')
        self.assertFalse(grow.writing_event(grow.get_task('app',tid)))

    def test_writing_event_prompt_and_failure_leave_title_statistics_alone(self):
        self.stub('lanying_grow_ai.get_task_site_list', [])
        self.stub('lanying_grow_ai.clean_user_message_count')
        use = self.stub('lanying_grow_ai.incr_article_title_statistic')
        release = self.stub('lanying_grow_ai.del_article_title_used')
        model = self.stub('lanying_grow_ai.generate_article', dict(result='error', message='no_quota'))
        task = dict(task_id='7', article_language='en', image_count=0, word_count_min=100,
                    word_count_max=500, prompt='topic', event_body='verified article text')
        grow.do_run_task_article('app', dict(task_run_id='run',user_id='actor'), task, 'article', 'bot', 'archive.md')
        prompt = model.call_args.args[6]
        self.assertIn('verified article text',prompt)
        self.assertIn('标题和正文都必须以本次触发资料为依据', prompt)
        self.assertIn('保留关键数字、单位和适用范围', prompt)
        self.assertIn('文末标注资料标题或来源名称', prompt)
        self.assertNotIn('archive.md',prompt)
        release.assert_not_called()
        use.assert_not_called()

    def test_feed_crawl_stays_in_scope_and_continues_after_broken_page(self):
        import lanying_feed_reader as reader
        root = 'https://news.example/docs/'
        source = dict(urls=[root], filters=[root], website_scope='site', max_depth=100)
        def fetch(url, accept, parser, allowed):
            self.assertFalse(allowed('https://news.example/docs-old/'))
            self.assertTrue(allowed(url))
            if url.endswith('broken'):
                raise ValueError('not found')
            links = [root+'broken', root+'good', root+'good', 'https://other.example/'] if url == root else []
            return dict(url=url), links
        self.stub('lanying_feed_reader.read').side_effect = fetch
        pages = reader.website(source)
        self.assertEqual(next(pages)['url'], root)
        self.assertEqual(next(pages)['url'], root + 'good')
        with self.assertRaisesRegex(ValueError, 'incomplete'):
            next(pages)

    def collaboration(self, source='materials', **delivery):
        queued, send, model = self.prepare_notification()
        self.roster = self.stub('lanying_im_api.filter_group_member_ids')
        self.roster.side_effect = lambda app, gid, users: users
        self.stub('lanying_chatbot.get_user_chatbot_id')
        src = loops.sessions.groups('app')[0]
        self.src = src
        self.dst = dict(src, conversation_id='99', seenical_session_id='other', agent_user_id='44',
                        chatbot_id='other', task_id='')
        self.stub('lanying_agent_tools_storage.list_seenical_conversation_bindings', [src, self.dst])
        self.tid = src['task_id']
        key = grow.get_task_key('app', self.tid)
        rule = dict(sources=[source], chat_types=['group'], messages=['attachment', 'text', 'link'])
        config = dict(trigger=dict(kind='event', session=dict(message_rules=[rule])),
                      delivery=dict(mode='notify', session_id=delivery.pop('session_id','triage'), **delivery))
        loops.validate(config)
        self.db.hset(key,'task_config',json.dumps(config))
        model.return_value['data']['messages'][0]['content'] = json.dumps(dict(summary='Result'))
        self.msg = dict(appId='app', msgId=111, metaTimestamp=str(int(time.time()*1000)+1),
                        timestamp=str(int(time.time()*1000)+100), type='GROUPCHAT', ctype='TEXT', content='Question',
                        to=dict(uid='88'), **{'from': dict(uid='55')})
        return queued, send, model

    def checklist(self, items=None, interval=False):
        queued, send, model = self.collaboration()
        self.todo = items or [dict(kind='text', text='first'),dict(kind='text', text='second')]
        self.spec = dict(delivery=dict(mode='notify',session_id='triage'), input=dict(kind='none'),
                         trigger=dict(kind='interval' if interval else 'manual'),
                         checklist=dict(items=self.todo,batch_size=2 if interval else 1))
        plan = grow.get_task('app',self.tid)
        self.edit = dict(task_id=self.tid, task_config=self.spec, task_prompt='Review',
                         expected_revision=plan['revision'])
        self.edit['expected_revision'] = loops.api('edit','app',self.edit)['revision']
        self.go = dict(task_id=self.tid, submission_id='once', expected_run_revision=self.edit['expected_revision'],
                       checklist_run='next' if interval else 'all', expected_checklist_completed=0)
        return queued, send, model

    def test_checklist_create_read_and_reject_bad_input(self):
        config = dict(delivery=dict(mode='notify',session_id='s'), input=dict(kind='none'),
                      trigger=dict(kind='manual'),checklist=dict(items=[dict(kind='text',text='one')],batch_size=1))
        data = dict(name='review', chatbot_id='bot',task_prompt='review',task_kind='agent_task',
                    cycle_type='none',task_config=config)
        tid = str(loops.api('create','app',data)['task_id'])
        plan = grow.get_task('app',tid)
        self.assertEqual((plan['checklist_completed'],plan['schedule']),(0,'off'))
        for spec in (dict(items=[],batch_size=1),dict(config['checklist'],batch_size=True),
                     dict(items=[dict(kind='text',text='one',url='private')],batch_size=1)):
            with self.assertRaises(ValueError):
                loops.api('create','app',dict(data,task_config=dict(config,checklist=spec)))
        with self.assertRaises(ValueError):
            loops.api('create','app',dict(data,task_config=dict(config,input={'kind':'message'})))

    def test_checklist_one_claim_per_item_and_immutable_history(self):
        queued, send, model = self.checklist()
        result = loops.api('run','app',self.go)
        self.assertEqual(loops.api('run','app',self.go),result)
        for op, req in [('run',dict(self.go, submission_id='twice')),('edit',self.edit)]:
            with self.assertRaises(ValueError):
                loops.api(op,'app',req)
        first = queued.call_args.args
        loops.execute(*first)
        loops.execute(*first)
        self.assertEqual(queued.call_count,2)
        self.assertEqual(model.call_count,1)
        self.assertIn('first',model.call_args.args[3])
        loops.execute(*queued.call_args.args)
        self.assertIn('second',model.call_args.args[3])
        self.assertEqual(send.call_count,2)
        self.assertEqual(grow.get_task('app',self.tid)['checklist_completed'],2)
        rows = grow.get_task_run_list('app', self.tid)['data']['list']
        self.assertEqual([row['checklist_completed'] for row in rows],[2,1])
        self.assertEqual([row['text_message_quota_usage'] for row in rows],[0.5,0.5])
        self.assertEqual(loops.api('run','app',self.go),result)
        self.todo[0]['text']='replace'
        with self.assertRaises(ValueError):
            loops.api('edit','app',self.edit)
        self.todo[0]['text']='first'
        self.todo.append(dict(kind='text',text='third'))
        loops.api('edit','app',self.edit)
        self.assertEqual(grow.get_task('app',self.tid)['checklist_completed'],2)

    def test_failed_checklist_unlock_is_explicit_and_preserves_progress(self):
        queued, send, model = self.checklist()
        loops.api('run', 'app', self.go)
        loops.execute(*queued.call_args.args)
        args = queued.call_args.args
        rid = args[1]
        release = dict(task_id=self.tid, schedule='off', release_checklist_run_id=rid,
                       expected_revision=self.edit['expected_revision'])
        with self.assertRaises(ValueError):
            loops.api('schedule', 'app', release)
        answer = model.return_value['data']['messages'][0]
        answer['content'] = 'invalid'
        loops.execute(*args)
        run = grow.get_task_run_list('app', self.tid)['data']['list'][0]
        self.assertTrue(run['can_release_checklist'])
        self.assertFalse(run['retryable'])
        self.assertEqual(run['text_message_quota_usage'], 0.5)
        with self.assertRaises(ValueError):
            loops.retry('app', rid)
        with self.assertRaises(ValueError):
            loops.api('schedule', 'app', dict(release, release_checklist_run_id='stale'))
        revision = loops.api('schedule', 'app', release)['revision']
        self.assertNotIn('can_release_checklist', grow.get_task_run_list('app', self.tid)['data']['list'][0])
        loops.execute(*args)
        self.assertEqual((queued.call_count, model.call_count, send.call_count), (2, 2, 1))
        self.assertEqual(grow.get_task('app', self.tid)['checklist_completed'], 1)
        revision = loops.api('edit', 'app', dict(self.edit, expected_revision=revision))['revision']
        answer['content'] = '{"no_action":true}'
        loops.api('run', 'app', dict(self.go, submission_id='again', expected_run_revision=revision,
                                    expected_checklist_completed=1))
        loops.execute(*queued.call_args.args)
        self.assertIn('second', model.call_args.args[3])
        self.assertEqual(grow.get_task('app', self.tid)['checklist_completed'], 2)

    def test_unlock_unknown_generation_pauses_interval_without_resubmitting(self):
        queued, send, model = self.checklist(interval=True)
        revision = loops.api('schedule', 'app', dict(task_id=self.tid, schedule='on',
                             expected_revision=self.edit['expected_revision']))['revision']
        plan = grow.get_task('app', self.tid)
        rid = loops.enqueue('app', plan, 'interval', plan['next_at'])['task_run_id']
        model.side_effect = TimeoutError()
        loops.execute(*queued.call_args.args)
        release = dict(task_id=self.tid, schedule='off', expected_revision=revision, release_checklist_run_id=rid)
        loops.api('schedule', 'app', release)
        plan = grow.get_task('app', self.tid)
        self.assertEqual((plan['schedule'], plan['checklist_completed']), ('off', 0))
        self.assertNotIn('checklist_run_id', plan)
        self.assertEqual((queued.call_count, model.call_count), (1, 1))
        send.assert_not_called()

    def test_checklist_retry_only_resends_and_stops_at_unknown_receipt(self):
        queued, send, model = self.checklist()
        rid = loops.api('run','app',self.go)['task_run_id']
        send.side_effect=loops.im.IntakeRejected()
        loops.execute(*queued.call_args.args)
        self.assertEqual(grow.get_task('app',self.tid)['checklist_completed'],0)
        loops.retry('app',rid)
        send.side_effect=None
        loops.execute(*queued.call_args.args)
        self.assertEqual(model.call_count,1)
        send.side_effect=TimeoutError()
        args=queued.call_args.args
        loops.execute(*args)
        self.assertEqual(grow.get_task('app',self.tid)['checklist_completed'],1)
        with self.assertRaises(ValueError):
            loops.retry('app',args[1])
        with self.assertRaises(ValueError):
            loops.api('run','app',dict(self.go,submission_id='again', expected_checklist_completed=1))
        with self.assertRaises(ValueError):
            loops.api('schedule', 'app', dict(task_id=self.tid, schedule='off',
                      release_checklist_run_id=args[1], expected_revision=self.edit['expected_revision']))
        loops.retry('app',args[1],verified_mid=123)
        self.assertEqual(grow.get_task('app',self.tid)['checklist_completed'],2)
        self.assertEqual(model.call_count,2)

    def test_interval_submission_failure_is_separate_from_agent_execution(self):
        queued, _, _ = self.checklist(interval=True)
        loops.api('schedule', 'app', dict(task_id=self.tid, expected_revision=self.edit['expected_revision'],
                                          schedule='on'))
        self.db.hset(grow.get_task_key('app', self.tid), 'next_at', 1)
        key = 'seenical:monitor:failed:app:schedule:' + str(self.tid)
        loops.monitor.outcome('app', 'LOOP', self.tid, False)
        with patch.object(loops, 'enqueue', side_effect=TimeoutError), self.assertRaises(TimeoutError):
            loops.dispatch('app')
        with patch.object(loops, 'enqueue', side_effect=ValueError('checklist_busy')):
            loops.dispatch('app')
        self.assertEqual(self.db.get(key), b'1')
        with patch.object(grow, 'is_deduct_failed', return_value=True), patch.object(loops.monitor, 'notify') as alert:
            for _ in range(2):
                loops.dispatch('app')
            alert.assert_called_once()
            self.assertEqual(self.db.get(key), b'3')
        queued.assert_not_called()
        loops.dispatch('app')
        queued.assert_called_once()
        self.assertFalse(self.db.exists(key))
        self.assertEqual(self.db.get('seenical:monitor:failed:app:LOOP:' + str(self.tid)), b'1')

    def test_interval_queue_retry_clears_only_after_dispatch(self):
        queued, _, _ = self.checklist(interval=True)
        loops.api('schedule', 'app', dict(task_id=self.tid, expected_revision=self.edit['expected_revision'],
                                          schedule='on'))
        self.db.hset(grow.get_task_key('app', self.tid), 'next_at', 1)
        key = 'seenical:monitor:failed:app:schedule:' + str(self.tid)
        queued.side_effect = [TimeoutError(), TimeoutError(), None]
        with self.assertRaises(TimeoutError):
            loops.dispatch('app')
        run_id = queued.call_args.args[1]
        self.assertEqual(grow.task_run_retry('app', run_id)['result'], 'error')
        self.assertEqual(self.db.get(key), b'1')
        self.assertEqual(grow.task_run_retry('app', run_id)['result'], 'ok')
        self.assertFalse(self.db.exists(key))
        self.assertEqual(queued.call_count, 3)

    def test_scheduled_writing_queue_alert_and_retry(self):
        task = grow.get_task_key('app', '7')
        self.db.hset(task, mapping=dict(schedule='on', cycle_type='cycle', article_count=1))
        self.stub('lanying_grow_ai.loop_ontology_site')
        self.stub('lanying_grow_ai._task_run_notification_route', {})
        self.stub('lanying_seenical_materials.set_references', [])
        self.stub('lanying_seenical_materials.release_owner')
        queue = self.stub('lanying_tasks.grow_ai_run_task.apply_async')
        queue.side_effect = [TimeoutError(), TimeoutError(), TimeoutError(), None, None]
        key = 'seenical:monitor:failed:app:schedule:7'
        with patch.object(loops.monitor, 'notify') as alert:
            for _ in range(3):
                grow.handle_schedule(dict(module='lanying_grow_ai', args=dict(app_id='app', task_id='7')))
            alert.assert_called_once()
            self.assertEqual(self.db.get(key), b'3')
        run_id = queue.call_args.kwargs['args'][1]
        self.assertEqual(grow.get_task_run('app', run_id)['dispatch_state'], 'cancelled')
        self.assertEqual(grow.task_run_retry('app', run_id)['result'], 'ok')
        self.assertFalse(self.db.exists(key))
        loops.monitor.outcome('app', 'schedule', '7', False)
        grow.handle_schedule(dict(module='lanying_grow_ai', args=dict(app_id='app', task_id='7')))
        self.assertFalse(self.db.exists(key))
        self.assertEqual(queue.call_count, 5)

    def test_scheduled_writing_lost_ack_counts_confirmed_dispatch_once(self):
        self.db.hset(grow.get_task_key('app', '7'), mapping=dict(schedule='on', cycle_type='cycle', article_count=1))
        self.stub('lanying_grow_ai.loop_ontology_site')
        self.stub('lanying_grow_ai._task_run_notification_route', {})
        self.stub('lanying_seenical_materials.set_references', [])
        queue = self.stub('lanying_tasks.grow_ai_run_task.apply_async')

        def timeout(args, countdown):
            self.assertTrue(grow.transition_run_dispatch(*args))
            raise TimeoutError()

        queue.side_effect = timeout
        loops.monitor.outcome('app', 'schedule', '7', False)
        with patch.object(loops.monitor, 'triggered') as counted:
            result = grow.run_task('app', '7', scheduled=True, adopt_seenical=True)
            self.assertEqual(result['result'], 'ok')
            counted.assert_called_once_with('app', '7', result['data']['task_run_id'])
        self.assertFalse(self.db.exists('seenical:monitor:failed:app:schedule:7'))
        queue.assert_called_once()

    def test_checklist_interval_exhaustion(self):
        queued, send, model = self.checklist(interval=True)
        revision=loops.api('schedule','app',dict(task_id=self.tid,expected_revision=self.edit['expected_revision'],
                                                    schedule='on'))['revision']
        self.go['expected_run_revision']=revision
        for bad in [dict(checklist_run='all'),dict(input_text='x'),dict(expected_checklist_completed=1)]:
            with self.assertRaises(ValueError):
                loops.api('run','app',dict(self.go,**bad))
        plan=grow.get_task('app',self.tid)
        loops.enqueue('app',plan,'interval',plan['next_at'])
        with self.assertRaises(ValueError):
            loops.api('run','app',self.go)
        model.return_value['data']['messages'][0]['content']='{"no_action":true}'
        loops.execute(*queued.call_args.args)
        loops.execute(*queued.call_args.args)
        plan=grow.get_task('app',self.tid)
        self.assertEqual((plan['schedule'], plan['checklist_completed']),('off',2))
        send.assert_not_called()

    def test_checklist_pause_then_resume_preserves_paid_result(self):
        queued,send,model = self.checklist(interval=True)
        def schedule(mode):
            rev = grow.get_task('app',self.tid)['revision']
            loops.api('schedule','app',dict(task_id=self.tid,schedule=mode,expected_revision=rev))
        schedule('on')
        plan = grow.get_task('app',self.tid)
        rid = loops.enqueue('app',plan,'interval',plan['next_at'])['task_run_id']
        answer = model.return_value
        def pause(*args):
            schedule('off')
            return answer
        model.side_effect = pause
        loops.execute(*queued.call_args.args)
        send.assert_not_called()
        with self.assertRaises(ValueError):
            loops.retry('app',rid)
        schedule('on')
        model.side_effect = None
        loops.retry('app',rid)
        loops.execute(*queued.call_args.args)
        self.assertEqual(model.call_count,1)
        self.assertEqual(send.call_count,1)
        self.assertEqual(grow.get_task('app',self.tid)['checklist_completed'],1)
        loops.execute(*queued.call_args.args)
        self.assertEqual(grow.get_task('app',self.tid)['schedule'],'off')

    def test_checklist_version_and_revocation(self):
        file=dict(kind='file',file_scope='library',embedding_uuid='11',doc_id='11-1',name='test')
        queued, send, model=self.checklist([file])
        self.assertTrue(file['file_revision'])
        with self.assertRaises(ValueError):
            self.todo.append(dict(file))
            loops.api('edit','app',self.edit)
        self.todo.pop()
        rid=loops.api('run','app',self.go)['task_run_id']
        self.mounts.return_value={}
        loops.execute(*queued.call_args.args)
        model.assert_not_called()
        self.mounts.return_value=dict(embeddings={'Paige':['11']})
        loops.retry('app',rid)
        self.db.hincrby(emb.get_embedding_doc_info_key('11','11-1'),'file_revision',1)
        loops.execute(*queued.call_args.args)
        model.assert_not_called()
        self.assertEqual(grow.get_task('app',self.tid)['checklist_completed'],0)

    def test_checklist_session_version_and_scope(self):
        file=dict(kind='file',file_scope='session',seenical_session_id='triage',doc_id='d',name='file.md')
        self.stub('lanying_seenical_materials.reference_ids',['d'])
        self.stub('lanying_seenical_materials.stored_document_metadata',
                  dict(doc_id='d',index_doc_id='rev1',object_name='file'))
        queued,send,model=self.checklist([file])
        self.assertEqual(file['file_revision'],'rev1')
        with self.assertRaises(ValueError):
            loops.checklist.check_binding(grow.get_task('app',self.tid),'other')
        self.source.return_value={'object':'file'}
        self.reader.return_value=b'actual session text'
        loops.api('run','app',self.go)
        loops.execute(*queued.call_args.args)
        self.assertIn('actual session text',model.call_args.args[3])
        send.assert_called_once()

    def test_unbound_im_skips_session_lookup(self):
        self.stub('lanying_agent_tools.get_im_binding_projection', None)
        lookup = self.stub('lanying_agent_tools_storage.list_seenical_conversation_bindings')
        self.assertEqual(loops.sessions.groups('ordinary'), [])
        lookup.assert_not_called()

    def test_collaboration_collection_members_and_service_identities(self):
        self.collaboration()
        msg = dict(self.msg, ctype='FILE')
        self.assertIsNone(loops.sessions.collect_target(msg))
        msg['from']['uid'] = '77'
        self.assertIsNone(loops.sessions.collect_target(msg))
        self.config.return_value = json.dumps(dict(collectImFileAdmin=True))
        self.assertEqual(loops.sessions.collect_target(msg), self.src)
        config = dict(collectImFileAdmin=False, collectImFileSenderIds=['55'])
        loops.sessions.validate_collection('app', self.src, config)
        self.config.return_value = json.dumps(config)
        self.assertIsNone(loops.sessions.collect_target(msg))
        msg['from']['uid'] = '55'
        self.assertEqual(loops.sessions.collect_target(msg), self.src)
        self.config.return_value = json.dumps(dict(config, collectImFiles=False))
        self.assertIsNone(loops.sessions.collect_target(msg))
        self.db.hset('seenical:im-owners:app','55','service')
        for uid in ('55','66','77'):
            with self.assertRaises(ValueError):
                loops.sessions.validate_collection('app', self.src, dict(config, collectImFileSenderIds=[uid]))

    def test_collaboration_replay_mention_and_revocation(self):
        queued, send, model = self.collaboration('member:55', mention_uids=['77'])
        im = self.stub('lanying_im_api.send_intake_message', '321')
        self.assertFalse(loops.sessions.on_message(dict(self.msg, appId='other')))
        self.assertFalse(loops.sessions.on_message(dict(self.msg, ext={'ai': {'role':'ai'}})))
        for _ in range(2):
            self.assertTrue(loops.sessions.on_message(self.msg))
        queued.assert_called_once()
        for _ in range(2):
            loops.execute(*queued.call_args.args)
        model.assert_called_once()
        self.assertEqual(im.call_args.args[-1]['msg_config'], {'mentionList':[77], 'mentionAll':False})
        im.assert_called_once()
        self.assertTrue(loops.sessions.on_message(dict(self.msg, msgId=222)))
        self.roster.side_effect = lambda *args: []
        loops.execute(*queued.call_args.args)
        model.assert_called_once()

    def test_agent_event_pause_excludes_duplicates_and_manual_runs(self):
        queued, _, _ = self.collaboration('current')
        with patch.object(loops.monitor, 'event_paused') as paused:
            for mid in [111] + list(range(111, 132)):
                self.assertTrue(loops.sessions.on_message(dict(self.msg, msgId=mid)))
            paused.assert_called_once_with('app', self.tid)
        self.assertEqual(queued.call_count, 20)
        plan = grow.get_task('app', self.tid)
        self.assertEqual((plan['schedule'], plan['schedule_message']), ('off', 'event_rate_limit'))
        loops.enqueue('app', plan, 'manual', 'manual')
        self.assertEqual(queued.call_count, 21)
        loops.api('schedule', 'app', dict(task_id=self.tid, schedule='on', expected_revision=plan['revision']))
        resumed = grow.get_task('app', self.tid)
        self.assertEqual((resumed['schedule'], resumed['schedule_message']), ('on', 'manual'))
        self.assertFalse(loops.sessions.on_message(dict(self.msg, msgId=132, metaTimestamp='1000', timestamp='1000')))
        self.assertEqual(queued.call_count, 21)

    def test_concurrent_agent_events_commit_only_their_own_slots(self):
        queued, _, _ = self.collaboration('current')
        for mid in range(111, 129):
            loops.sessions.on_message(dict(self.msg, msgId=mid))
        create = loops.new_run

        def compete(*args, **kwargs):
            create(*args, **kwargs)
            if attempt.call_count == 1:
                loops.sessions.on_message(dict(self.msg, msgId=202))

        with patch.object(loops, 'new_run', side_effect=compete) as attempt:
            loops.sessions.on_message(dict(self.msg, msgId=201))
        self.assertEqual(queued.call_count, 20)
        self.assertEqual(len({call.args[1] for call in queued.call_args_list}), 20)
        self.assertEqual(self.db.zcard(loops.event_rate_key('app', self.tid)), 20)
        self.assertEqual(grow.get_task('app', self.tid)['schedule'], 'on')

    def test_cancelled_event_cannot_be_claimed_after_slot_release(self):
        queued, _, model = self.collaboration('current')
        self.assertTrue(loops.sessions.on_message(self.msg))
        app, run_id = queued.call_args.args
        rate = loops.event_rate_key(app, self.tid)
        queued.side_effect = TimeoutError()
        pipeline = type(self.db.pipeline())
        hmget = pipeline.hmget

        def cancel_before_claim(pipe, key, *fields):
            result = hmget(pipe, key, *fields)
            if fields == ('task_kind', 'status', 'claimed') and result[1] == b'wait':
                with self.assertRaises(TimeoutError):
                    loops.dispatch_run(app, run_id, event=(rate, 'message:111'))
            return result

        with patch.object(pipeline, 'hmget', cancel_before_claim):
            loops.execute(app, run_id)
        model.assert_not_called()
        self.assertEqual(self.db.zcard(rate), 0)
        run = grow.get_task_run(app, run_id)
        self.assertEqual(run['error_code'], 'queue_unavailable')
        self.assertNotIn('claimed', run)

    def test_message_queue_lost_ack_after_worker_claim_is_not_a_failure(self):
        queued, _, model = self.collaboration('current')
        key = 'seenical:monitor:failed:app:message:' + str(self.tid)

        def timeout(*args):
            loops.execute(*args)
            raise TimeoutError()

        queued.side_effect = timeout
        with patch.object(loops.monitor, 'notify') as alert, patch.object(loops.monitor, 'triggered') as counted:
            for mid in (111, 112, 113, 113):
                self.assertTrue(loops.sessions.on_message(dict(self.msg, msgId=mid)))
            self.assertFalse(self.db.exists(key))
            alert.assert_not_called()
            self.assertEqual(counted.call_count, 3)
        self.assertEqual(queued.call_count, 3)
        self.assertEqual(model.call_count, 3)
        self.assertEqual(self.db.zcard(loops.event_rate_key('app', self.tid)), 3)
        for call in queued.call_args_list:
            self.assertEqual(grow.get_task_run('app', call.args[1])['status'], 'finish')

    def test_message_queue_alert_ignores_duplicates_and_clears_on_retry(self):
        queued, _, model = self.collaboration('current')
        key = 'seenical:monitor:failed:app:message:' + str(self.tid)
        self.assertTrue(loops.sessions.on_message(self.msg))
        queued.side_effect = [TimeoutError(), TimeoutError(), TimeoutError(), None]
        with patch.object(loops.monitor, 'notify') as alert:
            for mid in (112, 113, 114):
                self.assertTrue(loops.sessions.on_message(dict(self.msg, msgId=mid)))
                self.assertTrue(loops.sessions.on_message(self.msg))
            alert.assert_called_once()
            self.assertEqual(self.db.get(key), b'3')
        run_id = queued.call_args.args[1]
        self.assertEqual(grow.task_run_retry('app', run_id)['result'], 'ok')
        self.assertFalse(self.db.exists(key))
        self.assertEqual(queued.call_count, 5)
        model.assert_not_called()

    def test_writing_message_queue_ignores_replay_and_recovers_on_new_message(self):
        self.prepare_writing_event('off')
        task = grow.get_task_key('app', '7')
        rule = dict(sources=['current'], chat_types=['group'], messages=['text'])
        trigger = dict(kind='event', session=dict(message_rules=[rule]))
        self.db.hset(task, 'task_config', json.dumps(dict(trigger=trigger)))
        session = loops.bound('app', grow.get_task('app', '7'))
        self.stub('lanying_agent_tools_storage.list_seenical_conversation_bindings', [session])
        self.stub('lanying_im_api.filter_group_member_ids', ['55'])
        self.stub('lanying_chatbot.get_user_chatbot_id')
        msg = dict(appId='app', type='GROUPCHAT', ctype='TEXT', content='Topic',
                   to=dict(uid=session['conversation_id']), metaTimestamp=str(int(time.time()*1000)+10),
                   **{'from': dict(uid='55')})
        ok = dict(result='ok', data=dict(task_run_id='r'))
        run = self.stub('lanying_grow_ai.run_task')
        run.side_effect = [ok, dict(result='error'), ok]
        key = 'seenical:monitor:failed:app:message:7'
        for mid in (101, 102, 101):
            self.assertTrue(loops.sessions.on_message(dict(msg, msgId=mid)))
        self.assertEqual(self.db.get(key), b'1')
        self.assertTrue(loops.sessions.on_message(dict(msg, msgId=103)))
        self.assertFalse(self.db.exists(key))
        self.assertEqual(run.call_count, 3)

    def test_console_message_context_and_original_time(self):
        queued, _, _ = self.collaboration('admin')
        msg = dict(self.msg, config='{"mentionList":[66]}')
        msg['from'] = dict(uid='77')
        marker = dict(schema_version=1, seenical_session_id='triage', workspace_context={},
                      client_instance_id='tab', action_cards={'schema_version':1})
        msg['ext'] = json.dumps(dict(seenical=marker))
        self.assertFalse(loops.sessions.on_message({k:v for k,v in msg.items() if k != 'metaTimestamp'}))
        for stamp in ('', '0', 'not-time', str(int(time.time()*1000)-3600000)):
            self.assertFalse(loops.sessions.on_message(dict(msg,metaTimestamp=stamp)))
        for key in ('notification', 'action_card', 'material_version', 'workflow', 'purpose'):
            self.assertFalse(loops.sessions.on_message(dict(msg,ext={'seenical':{key:1}})))
        self.assertTrue(loops.sessions.on_message(msg))
        self.assertEqual(self.queued_change(queued.call_args)['created_at'], int(msg['metaTimestamp'])/1000)
        queued.assert_called_once()
        task = grow.get_task_key('app', self.tid)
        config = json.loads(self.db.hget(task,'task_config'))
        config['trigger']['session']['message_rules'][0]['chat_types'] = ['direct']
        self.db.hset(task,'task_config',json.dumps(config))
        self.assertTrue(loops.sessions.on_message(dict(msg, type='CHAT', msgId=222, to=dict(uid='66'))))
        self.assertEqual(queued.call_count, 2)

    def test_direct_message_isolates_failed_room_without_chat_fallback(self):
        from services import openai_service
        queued, _, _ = self.collaboration('admin')
        msg = dict(self.msg, type='CHAT', to={'uid':'66'}, ext='{"seenical":{"schema_version":1}}')
        msg['from'] = {'uid':'77'}
        rooms = [dict(self.src, task_id=str(i), seenical_session_id='room'+str(i),
                      conversation_id=str(100+i)) for i in (1,2,3)]
        self.stub('lanying_agent_tools_storage.list_seenical_conversation_bindings',rooms)
        self.stub('lanying_agent_tools._validate_seenical_conversation').side_effect = (
            lambda app, actor, room, task: {'result':'error' if room == rooms[1] else 'ok'})
        plan = grow.get_task('app', self.tid)
        plan['task_config']['trigger']['session']['message_rules'][0]['chat_types'] = ['direct']
        self.stub('lanying_grow_ai.get_task').side_effect = lambda app, tid: dict(plan,task_id=tid)
        for room in rooms:
            self.db.hset(grow.get_task_key('app',room['task_id']),'revision',plan['revision'])
        chat = self.stub('services.openai_service.handle_chat_message_try', '')
        self.stub('services.openai_service.emit_chat_handler_result')
        for name in ('maybe_reply_message_read_ack','maybe_transcription_audio_msg',
                     'maybe_save_image_msg','maybe_add_history'):
            self.stub('services.openai_service.' + name)
        for _ in range(2):
            openai_service.handle_chat_message({},msg,skip_openclaw_sync=True,chatbot_config_initialized=True)
        self.assertEqual([self.queued_change(call)['session_id'] for call in queued.call_args_list],['room1','room3'])
        chat.assert_not_called()
        # Even a lost queue receipt must not start a second, ordinary response.
        queued.side_effect = TimeoutError()
        self.assertTrue(loops.sessions.on_message(dict(msg,msgId=112)))
        self.assertEqual(queued.call_count,4)
        # A non-matching private message still goes to normal chat.
        plan['task_config']['trigger']['session']['message_rules'][0]['messages'] = ['link']
        openai_service.handle_chat_message({},dict(msg,msgId=113),skip_openclaw_sync=True,
                                           chatbot_config_initialized=True)
        chat.assert_called_once()

    def test_attachment_replay_after_collection_change_has_one_model_call(self):
        queued, _, model = self.collaboration('current')
        msg = dict(self.msg, ctype='FILE', attachment={'url':'signed'})
        self.stub('lanying_seenical_materials.validate_source')
        self.stub('lanying_seenical_materials.validate_attachment_identity')
        self.assertIsNone(loops.sessions.collect_target(msg))
        self.assertTrue(loops.sessions.on_message(msg))
        loops.execute(*queued.call_args.args)
        self.config.return_value = json.dumps(dict(collectImFileSenderIds=['55']))
        self.assertEqual(loops.sessions.collect_target(msg), self.src)
        doc = dict(doc_id='d', filename='text.md', message_id='111')
        self.stub('lanying_seenical_materials.stored_document_metadata', doc)
        self.stub('lanying_seenical_materials.reference_ids', ['d'])
        loops.sessions.remember_upload('app','d','triage',msg)
        loops.sessions.material_ready('app','d','file_added')
        queued.assert_called_once()
        model.assert_called_once()
        loops.sessions.remember_upload('app','d','triage',dict(msg,msgId=222,metaTimestamp='1000000000000'))
        loops.sessions.material_ready('app','d','file_added')
        queued.assert_called_once()

    def test_session_material_failure_isolated_and_retryable(self):
        queued, _, _ = self.collaboration()
        other = dict(self.dst,task_id='other')
        self.stub('lanying_agent_tools_storage.list_seenical_conversation_bindings',[other,self.src])
        self.stub('lanying_seenical_materials.stored_document_metadata',
                  dict(doc_id='d',index_doc_id='v2',filename='news.md',message_id='111'))
        self.stub('lanying_seenical_materials.reference_ids',['d'])
        dispatch = loops.sessions.dispatch
        failed = MagicMock(side_effect=[ValueError('unavailable'), True])
        def attempt(app, session, change):
            if session == other:
                return failed()
            return dispatch(app, session, change)
        with patch.object(loops.sessions, 'dispatch', side_effect=attempt):
            loops.sessions.material_ready('app','d','file_updated')
            queued.assert_called_once()
            loops.sessions.material_ready('app','d','file_updated')
        self.assertEqual(failed.call_count, 2)
        queued.assert_called_once()
        self.assertEqual(self.queued_change(queued.call_args)['ready_seq'],'material:v2')

    def test_member_rule_brief_creation_checks_source_room(self):
        self.collaboration('member:55',format='file',session_id='other',recipient_chatbot_id='other')
        self.stub('lanying_chatbot.get_chatbot', {'user_id':'66'})
        self.stub('lanying_agent_tools_storage.list_seenical_conversation_bindings',
                  [dict(self.src, task_id=''),self.dst])
        config = grow.get_task('app',self.tid)['task_config']
        req = dict(chatbot_id='bot',source_session_id='triage',task_kind='agent_task',name='Review',
                   task_prompt='Summarize',task_config=config)
        with self.assertRaises(ValueError):
            loops.api('create','app',dict(req,source_session_id='other'))
        self.assertTrue(loops.api('create','app',req)['task_id'])
        self.roster.assert_any_call('app','88',['55'])
        self.roster.assert_any_call('app','99',['66'])

    def test_collaboration_brief_sender_and_delivery(self):
        queued, _, model = self.collaboration('current', format='file', session_id='other', recipient_chatbot_id='other')
        im = self.stub('lanying_im_api.send_intake_message', '1000')
        upload = self.stub('lanying_im_api.upload_chat_file', dict(result='ok', url='signed-file'))
        loops.sessions.on_message(self.msg)
        loops.execute(*queued.call_args.args)
        self.assertEqual(model.call_args.args[2], 66)
        self.assertEqual(upload.call_args.args[1:7], (66,'md','text/markdown',100,2,99))
        self.assertEqual(im.call_args.args[2:6], (66,99,2,4))
        self.assertEqual(im.call_args.args[-1]['attachment']['url'], 'signed-file')
        self.assertNotIn('seenical', im.call_args.args[-1]['ext'])
        self.assertEqual(grow.get_task_run('app', queued.call_args.args[1])['delivery_status'],'sent')

    def test_collaboration_material_version_and_scope(self):
        queued, _, model = self.collaboration()
        doc = dict(doc_id='d1',index_doc_id='',filename='brief.md',message_id='444',object_name='obj')
        self.stub('lanying_seenical_materials.stored_document_metadata', doc)
        refs = self.stub('lanying_seenical_materials.reference_ids', ['d1'])
        self.reader.return_value = b'brief'
        loops.sessions.remember_upload('app', 'd1', 'triage')
        for _ in range(2):
            loops.sessions.material_ready('app','d1','file_added')
        queued.assert_called_once()
        loops.execute(*queued.call_args.args)
        model.assert_called_once()
        self.assertIn('brief', model.call_args.args[3])
        doc['index_doc_id'] = 'v2'
        loops.sessions.material_ready('app','d1','file_updated')
        self.assertEqual(queued.call_count, 2)
        refs.return_value = []
        loops.execute(*queued.call_args.args)
        model.assert_called_once()

    def test_collaboration_writing_event_routes_to_one_group_without_titles(self):
        self.prepare_writing_event('off')
        key = grow.get_task_key('app','7')
        trigger = dict(kind='event',session=dict(files=['file_added'],start='from_now',
            message_rules=[dict(sources=['materials'],chat_types=['group'],messages=['attachment'])]))
        self.db.hset(key,'task_config',json.dumps(dict(trigger=trigger)))
        session = loops.bound('app',grow.get_task('app','7'))
        self.stub('lanying_agent_tools_storage.list_seenical_conversation_bindings',[session])
        self.stub('lanying_seenical_materials.stored_document_metadata',
                  dict(doc_id='d',filename='input.md',message_id='888'))
        self.stub('lanying_seenical_materials.reference_ids',['d'])
        run = self.stub('lanying_grow_ai.run_task',dict(result='ok',data=dict(task_run_id='r')))
        loops.sessions.remember_upload('app', 'd', 'writer')
        loops.sessions.material_ready('app','d','file_added')
        loops.sessions.material_ready('app','d','file_added')
        run.assert_called_once()
        self.assertEqual(run.call_args.kwargs['writing_change']['session_id'],'writer')
        self.assertEqual(self.db.hget(key,'keywords'),b'existing')

    def test_collaboration_brief_cannot_start_another_brief(self):
        queued, _, _ = self.collaboration('materials', format='file', session_id='other', recipient_chatbot_id='other')
        self.stub('lanying_seenical_materials.reference_ids', ['d'])
        self.stub('lanying_seenical_materials.stored_document_metadata',
                  dict(doc_id='d',filename='brief.md',message_id='100'))
        loops.sessions.remember_upload('app','d','triage',dict(self.msg,ext={'ai':{'role':'ai'}}))
        loops.sessions.material_ready('app','d','file_added')
        queued.assert_not_called()

    def test_collaboration_old_files_and_other_rooms_are_not_triggers(self):
        queued, _, _ = self.collaboration()
        self.stub('lanying_seenical_materials.stored_document_metadata',
                  dict(doc_id='d',filename='input.md',message_id='111'))
        self.stub('lanying_seenical_materials.reference_ids', ['d'])
        loops.sessions.material_ready('app','d','file_added')
        loops.sessions.remember_upload('app','d','other')
        loops.sessions.material_ready('app','d','file_added')
        queued.assert_not_called()

    def test_collaboration_revoked_before_brief_send(self):
        queued, _, model = self.collaboration('current', format='file', session_id='other', recipient_chatbot_id='other')
        send = self.stub('lanying_im_api.send_intake_message')
        def upload(*args):
            self.roster.side_effect = lambda *args: []
            return {'result':'ok','url':'signed-file'}
        self.stub('lanying_im_api.upload_chat_file').side_effect = upload
        loops.sessions.on_message(self.msg)
        loops.execute(*queued.call_args.args)
        model.assert_called_once()
        send.assert_not_called()
        run = grow.get_task_run('app', queued.call_args.args[1])
        self.assertEqual(run['status'],'error')
        self.assertTrue(run['proposal'])

    def test_capabilities_for_all_products(self):
        from flask import Flask
        from services import grow_ai_service as service
        server = Flask(__name__)
        self.stub('services.grow_ai_service.check_access_token_valid', True)
        self.stub('lanying_grow_ai.get_task_list').side_effect = lambda app: dict(result='ok', data={"list": []})
        def features(app):
            with server.test_request_context(json=dict(app_id=app)):
                return service.get_task_list().get_json()['data'].get('capabilities', {})
        for app in ('app', 'other'):
            caps = features(app)
            self.assertEqual(caps['session_collection'], 1)
            self.assertEqual(caps['task_delivery_mentions'], 1)
            self.assertEqual(caps['writing_library_only'], 0)

    def test_intake_probe_is_independent_of_beat_and_only_records_completed_ticks(self):
        import lanying_tasks as tasks
        from celery.worker.heartbeat import Heart
        sender = Heart(MagicMock(), MagicMock())
        self.assertIsNot(tasks.monitor.heartbeat_pool, grow.executor)
        with patch.object(tasks.monitor.heartbeat_pool, 'submit') as submit:
            sender.start()
            sender.start()
            submit.assert_called_once_with(tasks.monitor.check_heartbeat)
        with patch.object(lib, 'tick', side_effect=TimeoutError), self.assertRaises(TimeoutError):
            tasks.seenical_intake_tick()
        self.assertFalse(self.db.exists(tasks.monitor.HEARTBEAT))
        tasks.seenical_intake_tick()
        self.assertTrue(self.db.exists(tasks.monitor.HEARTBEAT))

    def test_tick_discovers_products_once_and_continues_after_errors(self):
        self.prepare_notification()
        lib.track('other')
        self.stub('lanying_product_raw.periodic')
        self.stub('lanying_intake_loops.dispatch')
        def flush(app):
            raise TimeoutError
        self.stack.enter_context(patch('lanying_intake_wechat.flush', flush))
        feeds = self.stub('lanying_intake_feeds.schedule')
        lib.tick()
        self.assertCountEqual([call.args for call in feeds.call_args_list], [('app',), ('other',)])

    def test_collaboration_group_mention_link_and_pause(self):
        queued, _, _ = self.collaboration('member:55')
        key = grow.get_task_key('app', self.tid)
        config = grow.get_task('app',self.tid)['task_config']
        rule = config['trigger']['session']['message_rules'][0]
        rule.update(chat_types=['group_mention'],messages=['link'])
        self.db.hset(key,'task_config',json.dumps(config))
        msg = dict(self.msg,content='@66 https://example.com')
        self.assertFalse(loops.sessions.on_message(msg))
        self.assertFalse(loops.sessions.on_message(dict(msg,config='{"mentionList":[77]}')))
        self.assertTrue(loops.sessions.on_message(dict(msg,config='{"mentionList":[66]}')))
        self.db.hset(key,'schedule','off')
        self.assertFalse(loops.sessions.on_message(dict(msg,msgId=123,config='{"mentionList":[66]}')))
        queued.assert_called_once()

    def switch_fixture(self):
        self.stub('lanying_seenical_deletion.operation_lock').side_effect = lambda *a: contextlib.nullcontext(True)
        self.stub('lanying_seenical_deletion.deleting_task_ids', set())
        self.stub('lanying_intake_loops.bound', dict(seenical_session_id='room', conversation_id='88'))
        self.stub('lanying_intake_sessions.check_members')
        key = grow.get_task_key('app', '7')
        self.db.hset(key, mapping=dict(name='Original', prompt='Write', cycle_interval=86400,
                                      article_cursor=5, auto_deploy='off'))
        self.db.rpush(grow.get_task_list_key('app'), '7')
        return key, dict(task_id='7', site_template='seenical', expected_revision=2, switch_kind='agent_task',
                         seenical_session_id='room', group_id='88', prompt='Summarize')

    def test_switch_restores_both_modes_and_preserves_history(self):
        key, data = self.switch_fixture()
        self.db.rpush(grow.get_task_run_list_key('app', '7'), 'old')
        self.db.hset(grow.get_task_run_key('app', 'old'), 'status', 'success')
        self.assertEqual(loops.api('edit','app',data)['revision'], 3)
        plan = grow.get_task_list('app')['data']['list'][0]
        self.assertNotIn('inactive_config', plan)
        self.assertEqual((plan['task_kind'],plan['task_prompt'],plan['schedule']), ('agent_task','Summarize','off'))
        with self.assertRaises(ValueError):
            loops.api('edit','app',data)
        self.db.hset(key, mapping=dict(prompt='Updated', task_prompt='Updated'))
        loops.api('edit','app',dict(data, switch_kind='writing',expected_revision=3))
        plan = grow.get_task('app','7')
        self.assertEqual((plan['prompt'],plan['keywords'],plan['article_cursor'],plan['schedule']),
                         ('Write','existing',5,'off'))
        loops.api('edit','app',dict(data, expected_revision=4))
        self.assertEqual(grow.get_task('app','7')['task_prompt'],'Updated')
        self.assertEqual(grow.get_task_run_id_list('app','7'),['old'])

    def test_restore_empty_writing_topic(self):
        key, switch = self.switch_fixture()
        self.db.hset(key, 'prompt', '')
        with self.assertRaisesRegex(ValueError, 'invalid_prompt'):
            loops.api('edit', 'app', dict(switch, prompt=' '))
        loops.api('edit', 'app', switch)
        restore = dict(switch, switch_kind='writing', expected_revision=3)
        restore.pop('prompt')
        loops.api('edit', 'app', restore)
        plan = grow.get_task('app', '7')
        self.assertEqual((plan['prompt'], plan['keywords'], plan['schedule']), ('', 'existing', 'off'))

    def test_publication_excludes_kind_switch(self):
        _, switch = self.switch_fixture()
        held = set()

        @contextlib.contextmanager
        def lock(*identity):
            if identity in held:
                yield False
                return
            held.add(identity)
            try:
                yield True
            finally:
                held.remove(identity)

        grow.conversation_deletion.operation_lock.side_effect = lock
        self.db.rpush(grow.get_task_run_list_key('app', '7'), 'old')
        self.db.hset(grow.get_task_run_key('app', 'old'), mapping=dict(
            task_id='7', task_run_id='old', create_time=1, status='success', preview_id='draft'))
        self.stub('lanying_grow_ai.get_preview', dict(status='ready', task_run_id='old', site_id='site',
                  base_commit_sha='base', preview_commit_sha='head', branch_name='draft'))
        site = {}
        self.stub('lanying_grow_ai.get_preview_github_context',
                  dict(result='ok', site=site, repository='org/site', headers={}, api_url='https://test.invalid'))
        self.stub('lanying_grow_ai.update_preview_field')
        self.stub('lanying_grow_ai.update_site_field')
        self.stub('lanying_grow_ai.track_preview_publication')

        def attempt_switch(*args, **kwargs):
            with self.assertRaisesRegex(ValueError, 'task_busy'):
                loops.api('edit', 'app', switch)
            return MagicMock(status_code=201 if site.get('commit_type') == 'pull_request' else 200,
                             **{'json.return_value': {'number': 5}})

        with patch.object(self.db, 'lock', side_effect=lambda *a, **kw: contextlib.nullcontext()), \
                patch.object(grow, 'requests') as github:
            github.patch.side_effect = github.post.side_effect = attempt_switch
            github.get.side_effect = [MagicMock(status_code=200, **{'json.return_value': {'object': {'sha': sha}}})
                                      for sha in ('base', 'head') * 3]
            with lock('app', 'task', '7'):
                self.assertEqual(grow.preview_publish('app', 'draft')['message'], grow.TASK_WRITE_BUSY)
                github.patch.assert_not_called()
                github.post.assert_not_called()
            for mode in ('branch', 'pull_request'):
                site['commit_type'] = mode
                self.assertEqual(grow.preview_publish('app', 'draft')['result'], 'ok')
            github.patch.assert_called_once()
            github.post.assert_called_once()
        self.assertEqual(loops.api('edit', 'app', switch)['revision'], 3)

    def test_switch_blocks_old_preview_and_retry_even_after_switch_back(self):
        key, switch = self.switch_fixture()
        self.stub('lanying_grow_ai._task_run_notification_route', {})
        self.stub('lanying_seenical_materials.set_references', [])
        queue = self.stub('lanying_tasks.grow_ai_run_task.apply_async')
        self.db.hset(key, mapping=dict(article_count=1, image_count=0, word_count_min=100, word_count_max=500))
        self.assertEqual(grow.run_task('app', '7')['result'], 'ok')
        rid = queue.call_args.kwargs['args'][1]
        run = grow.get_task_run('app', rid)
        self.assertEqual((run['task_kind'], run['task_revision']), ('writing', '2'))
        run_key = grow.get_task_run_key('app', rid)
        self.db.hset(run_key, mapping=dict(status='error', zip_file='batch.zip'))
        queue.reset_mock()
        loops.api('edit', 'app', switch)
        self.stub('lanying_grow_ai.get_preview', dict(status='ready', task_run_id=rid,
                  base_commit_sha='base', preview_commit_sha='head', branch_name='draft'))
        self.stub('lanying_grow_ai.get_preview_github_context',
                  dict(result='ok', site={}, repository='org/site', headers={}, api_url='https://test.invalid'))
        self.stub('lanying_grow_ai.update_preview_field')
        self.assertEqual(grow.task_run_preview('app', rid)['result'], 'error')
        replies = [MagicMock(status_code=200) for _ in range(2)]
        for resp, sha in zip(replies, ('base', 'head')):
            resp.json.return_value = {'object': {'sha': sha}}
        with patch.object(self.db, 'lock', return_value=contextlib.nullcontext()), patch.object(grow, 'requests') as github:
            github.get.side_effect = replies
            self.assertEqual(grow.preview_publish('app', 'draft')['message'], 'Writing LOOP unavailable.')
            github.patch.assert_not_called()
            github.post.assert_not_called()
        loops.api('edit', 'app', dict(switch, switch_kind='writing', expected_revision=3))
        self.assertIn('type changed', grow.task_run_retry('app', rid)['message'])
        queue.assert_not_called()
        # A run from the current writing period can retry after ordinary edits.
        self.db.hset(run_key, 'task_revision', 4)
        self.db.hincrby(key, 'revision', 1)
        self.assertEqual(grow.task_run_retry('app', rid)['result'], 'ok')
        queue.assert_called_once()
        queue.reset_mock()
        self.db.hset(run_key, 'status', 'error')
        # Runs from before the feature do not have a recorded revision.
        self.db.hdel(run_key, 'task_revision', 'task_kind')
        self.assertEqual(grow.task_run_retry('app', rid)['result'], 'ok')
        queue.assert_called_once()

    def test_old_writing_timer_does_not_start_agent_task(self):
        key, data = self.switch_fixture()
        loops.api('edit', 'app', data)
        self.db.hset(key, 'schedule', 'on')
        with patch.object(grow, 'is_deduct_failed', return_value=False), patch.object(grow, 'run_task') as run:
            grow.handle_schedule(dict(module='lanying_grow_ai', args=dict(app_id='app', task_id='7')))
            run.assert_not_called()

    def test_switch_requires_paused_idle_matching_group_and_product(self):
        key, data = self.switch_fixture()
        for bad in [dict(group_id='other'), dict(title_action={}), dict(expected_revision=1)]:
            with self.assertRaises(ValueError):
                loops.api('edit','app',dict(data,**bad))
        with self.assertRaises(ValueError):
            loops.api('edit','other',data)
        self.db.hset(key,mapping=dict(cycle_type='cycle',schedule='on'))
        with self.assertRaises(ValueError):
            loops.api('edit','app',data)
        self.db.hset(key,'schedule','off')
        self.db.rpush(grow.get_task_run_list_key('app','7'),'active')
        for status, deploy in [('running','wait'), ('success','pending')]:
            self.db.hset(grow.get_task_run_key('app','active'),mapping=dict(status=status,deploy_status=deploy))
            with self.assertRaises(ValueError):
                loops.api('edit','app',data)
        self.assertEqual(grow.get_task('app','7')['revision'],2)

    def test_explicit_legacy_migration_or_read_only(self):
        key, data = self.switch_fixture()
        config = dict(input=dict(kind='knowledge_delta'),trigger=dict(kind='manual'),
                      delivery=dict(mode='notify',session_id='room'))
        marker = dict(version=1, seenical_session_id='room',task_config=config)
        self.db.hset(key, mapping=dict(keywords='',schedule_template='growai',
            deploy=json.dumps(dict(type='none',seenical_task=marker))))
        with self.assertRaises(ValueError):
            loops.api('edit','app',dict(data,migrate_legacy=True))
        self.assertIn('seenical_task',grow.get_task('app','7')['deploy'])
        config['input']['kind']='message'
        self.db.hset(key,'deploy',json.dumps(dict(type='none',seenical_task=marker)))
        loops.api('edit','app',dict(data,migrate_legacy=True))
        plan = grow.get_task('app','7')
        self.assertEqual(plan['task_config'],config)
        self.assertEqual((plan['schedule'],plan['task_prompt'],plan['deploy']),('off','Write',dict(type='none')))
