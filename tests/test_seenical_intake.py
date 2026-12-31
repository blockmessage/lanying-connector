import unittest

from lanying_seenical_intake import library_event, library_notification, review_titles, suggestion


class NotificationTest(unittest.TestCase):
    def setUp(self):
        self.session = dict(app_id='test_app', chatbot_id='paige', seenical_session_id='triage',
                            conversation_type='GROUPCHAT', conversation_id='880', status='ACTIVE',
                            configuration={'knowledgeNotifications': ['kb17']})
        self.change = dict(app_id='test_app', embedding_uuid='kb17', doc_id='doc17',
                           filename='行业动态.md', file_revision=1, change_type='file_added',
                           notification_im_user_id='556', download_url='secret')
        self.delivery = dict(app_id='test_app', message_id='m-notify-17',
                             notification=library_notification('triage', self.change))
        self.message = {'from': '556', 'gid': '880', 'id': 'm-notify-17'}

    def test_notify_only_verified_file(self):
        event = library_event(self.session, self.change, self.delivery, self.message)
        self.assertEqual(event, dict(kind='notification', app_id='test_app', chatbot_id='paige',
                                     session_id='triage', message_id='m-notify-17',
                                     source='library:kb17', doc_id='doc17', version=1,
                                     change='file_added', name='行业动态.md'))
        self.assertNotIn('secret', str(self.delivery))

    def test_replay_or_subscription_change(self):
        for override in [{'id': 'copy'}, {'from': '555'}, {'gid': '881'}]:
            msg = dict(self.message, **override, ext={'seenical': self.delivery})
            self.assertIsNone(library_event(self.session, self.change, self.delivery, msg))
        for override in [{'configuration': {}}, {'status': 'DELETED'}, {'app_id': 'other'}]:
            self.assertIsNone(library_event(dict(self.session, **override), self.change,
                                            self.delivery, self.message))
        self.assertIsNone(library_event(self.session, dict(self.change, file_revision=2),
                                        self.delivery, self.message))


class TitleSelectionTest(unittest.TestCase):
    def setUp(self):
        identity = dict(action_id='act_editor_01', task_run_id='runE1', seenical_session_id='blog')
        self.card = dict(identity, action='append_loop_titles', status='pending',
                         payload=dict(loop_id='write17', titles=['消息重试', '多端同步', '离线消息恢复']))
        self.action = dict(identity, message_id='901', decision='confirm', selected_indexes=[0, 1])

    def select(self, **changes):
        request = dict(task_id='write17', title_action=dict(self.action, **changes))
        return review_titles(self.card, '901', request, ['消息重试', 'Git 教程'],
                             lambda s: s == '离线消息恢复')

    def test_suggestion_uses_verified_input_even_without_model_references(self):
        for fields in ({}, {'references': []}, {'references': ['654-1']}):
            result = suggestion(dict(summary='还剩 19 箱', titles=['还剩几箱？'], **fields),
                                ['654-1'], session_id='blog', loop_id='218', revision=8,
                                run_id='runE1', action_id='act_editor_01')
            self.assertEqual(result['references'], ['654-1'])
            self.assertEqual(result['seenical_action_card']['status'], 'pending')

    def test_model_cannot_select_target_or_invent_references(self):
        def propose(result):
            return suggestion(result, {'doc17'}, session_id='blog', loop_id='write17',
                              revision=8, run_id='runE1', action_id='act_editor_01')

        self.assertIsNone(propose({'no_action': True}))
        self.assertNotIn('seenical_action_card', propose({'summary': '无新选题'}))
        for bad in [{'loop_id': 'other'}, {'references': ['other']}, {'titles': ['A\nB']},
                    {'publish': True}, {'no_action': True}]:
            with self.assertRaises(ValueError):
                propose(dict(summary='摘要', **bad))
        self.card = propose(dict(summary='建议追加', references=['doc17'],
                                 titles=['消息重试', '多端同步']))['seenical_action_card']
        self.assertEqual(self.select(), ['多端同步'])

    def test_deduplicate_against_current_pool_and_history(self):
        self.assertEqual(self.select(), ['多端同步'])
        self.card['payload']['titles'].extend([' 多端同步 ', 'ＧＩＴ  教程'])
        self.assertEqual(self.select(selected_indexes=list(range(5))), ['多端同步'])
        self.assertEqual(self.select(selected_indexes=[0, 2]), [])

    def test_invalid_or_replayed_decisions(self):
        for indexes in [[], [1, 0], [1, 1], [-1], [3], [False]]:
            with self.assertRaises(ValueError):
                self.select(selected_indexes=indexes)
        for key in ('action_id', 'task_run_id', 'message_id', 'seenical_session_id', 'titles'):
            with self.assertRaises(ValueError):
                self.select(**{key: 'fake'})
        self.card['payload']['titles'][1] = '标题\n插入第二题'
        with self.assertRaises(ValueError):
            self.select()
        del self.action['selected_indexes']
        self.assertEqual(self.select(decision='cancel'), [])
        self.card['status'] = 'confirmed'
        with self.assertRaises(ValueError):
            self.select(decision='cancel')
