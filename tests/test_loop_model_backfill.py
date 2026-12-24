import importlib
import json
import sys
import unittest
from unittest.mock import MagicMock, Mock, call, patch

from redis.exceptions import WatchError
from test_grow_ai_patch import load_grow_ai


class LoopModelBackfillTest(unittest.TestCase):
    def setUp(self):
        grow = load_grow_ai()
        modules = patch.dict(sys.modules, {
            'lanying_grow_ai': grow, 'lanying_redis': MagicMock(), 'lanying_chatbot': Mock(),
            'lanying_ai_capsule': Mock(), 'lanying_openclaw': Mock(), 'lanying_vendor': Mock(),
        })
        modules.start()
        self.addCleanup(modules.stop)
        sys.modules.pop('lanying_migration', None)
        migration = importlib.import_module('lanying_migration')
        migration.info = Mock()
        self.log = migration.info
        self.backfill = migration.backfill_loop_models
        self.choice = {'vendor': 'vendor', 'model': 'writer'}
        sys.modules['lanying_vendor'].list_models.return_value = [dict(self.choice, type='chat')]
        sys.modules['lanying_openclaw'].get_chatbot_node_bind_key.return_value = 'bindings'
        migration.lanying_chatbot.get_chatbot_key.return_value = 'agent'
        self.pipe = migration.lanying_redis.get_redis_connection().pipeline.return_value.__enter__.return_value
        self.pipe.hget.side_effect = lambda key, field: (
            json.dumps(dict(self.choice, messages=['private'])).encode() if key == 'agent' else None)
        self.rows = {'old': dict(create_time=b'10', status=b'normal', schedule_template=b'seenical',
                                 chatbot_id=b'bot', revision=b'4')}
        grow.get_task_id_list = lambda app: list(self.rows)
        grow.lanying_agent_tools_storage.get_seenical_loop_conversation_binding = (
            lambda app, task_id: task_id == 'bound')
        self.pipe.hmget.side_effect = lambda key, fields: [
            self.rows[key.split(':')[-1]].get(field) for field in fields]

    def test_requires_explicit_cutoff_and_write_mode(self):
        for cutoff, dry_run in [(0, False), (10**12, False), (20, None), (20, 'false')]:
            with self.assertRaises(ValueError):
                self.backfill('app', cutoff, dry_run=dry_run)
        self.pipe.watch.assert_not_called()

    def test_scope_and_read_only_preview(self):
        old = self.rows['old']
        self.rows.update(follow=dict(old, loop_model=b'{}'), pinned=dict(old, loop_model=b'{"model":"a"}'),
                         new=dict(old, create_time=b'20'), archived=dict(old, status=b'archived'),
                         other=dict(old, schedule_template=b'growai'), bound=dict(old, schedule_template=None))
        result = self.backfill('app', 20)
        self.assertEqual({'old', 'bound', 'follow'}, set(result['eligible']))
        self.assertEqual({}, result['eligible']['follow']['previous_loop_model'])
        self.assertNotIn('previous_loop_model', result['eligible']['old'])
        self.assertEqual({'pinned', 'new', 'archived', 'other'}, set(result['skipped']))
        self.assertNotIn('private', str(result))
        self.pipe.hmset.assert_not_called()
        self.pipe.execute.assert_not_called()

    def test_explicit_follow_is_pinned_only_after_a_matching_preview(self):
        old_preview = self.backfill('app', 20)
        self.rows['old']['loop_model'] = b'{}'
        self.assertEqual('changed_since_preview', self.backfill(
            'app', 20, dry_run=False, preview=old_preview)['skipped']['old'])
        self.pipe.hmset.assert_not_called()
        preview = self.backfill('app', 20)
        result = self.backfill('app', 20, dry_run=False, preview=preview)
        self.assertEqual(5, result['updated']['old']['revision'])
        fields = self.pipe.hmset.call_args.args[1]
        self.assertEqual(self.choice, json.loads(fields['loop_model']))
        self.assertEqual({'loop_model', 'revision', 'update_time'}, set(fields))

    def test_only_pin_model_and_skip_second_pass(self):
        preview = json.loads(json.dumps(self.backfill('app', 20)))
        self.pipe.watch.reset_mock()
        result = self.backfill('app', 20, dry_run=False, preview=preview)
        self.assertEqual(dict(self.choice, chatbot_id='bot', revision=5), result['updated']['old'])
        self.assertIn('task_id:old result:updated', self.log.call_args_list[-2].args[0])
        key, fields = self.pipe.hmset.call_args.args
        self.assertEqual('lanying_connector:grow_ai:task:app:old', key)
        self.assertEqual([call(key), call('agent', 'bindings')], self.pipe.watch.call_args_list)
        self.assertEqual({'loop_model', 'revision', 'update_time'}, set(fields))
        self.assertEqual(self.choice, json.loads(fields['loop_model']))
        self.assertEqual(5, fields['revision'])
        self.rows['old'].update(loop_model=fields['loop_model'].encode(), revision=b'5')
        self.assertFalse(self.backfill('app', 20, dry_run=False, preview=preview)['updated'])
        self.pipe.execute.assert_called_once()

    def test_apply_only_reviewed_scope_and_unchanged_entries(self):
        preview = self.backfill('app', 20)
        for app, cutoff, plan in [('app', 20, None), ('other', 20, preview), ('app', 21, preview)]:
            with self.assertRaises(ValueError):
                self.backfill(app, cutoff, dry_run=False, preview=plan)
        self.rows['new_candidate'] = dict(self.rows['old'])
        self.rows['old']['revision'] = b'5'
        result = self.backfill('app', 20, dry_run=False, preview=preview)
        self.assertEqual({'old': 'changed_since_preview'}, result['skipped'])
        self.rows['old']['revision'] = b'4'
        self.choice['model'] = 'different'
        sys.modules['lanying_vendor'].list_models.return_value = [dict(self.choice, type='chat')]
        result = self.backfill('app', 20, dry_run=False, preview=preview)
        self.assertEqual({'old': 'changed_since_preview'}, result['skipped'])
        self.pipe.hmset.assert_not_called()

    def test_resume_with_original_preview_after_lost_reply(self):
        self.rows['next'] = dict(self.rows['old'])
        preview = self.backfill('app', 20)
        self.pipe.execute.side_effect = [WatchError('lost reply'), KeyboardInterrupt]
        with self.assertRaises(KeyboardInterrupt):
            self.backfill('app', 20, dry_run=False, preview=preview)
        self.assertIn('task_id:old result:WatchError', self.log.call_args_list[-2].args[0])
        self.assertIn('task_id:next result:interrupted', self.log.call_args_list[-1].args[0])
        # Redis committed the first task before the connection was lost.
        self.rows['old'].update(loop_model=json.dumps(self.choice).encode(), revision=b'5')
        self.pipe.execute.reset_mock()
        self.pipe.execute.side_effect = None
        result = self.backfill('app', 20, dry_run=False, preview=preview)
        self.assertEqual({'old': 'already_matches'}, result['check_result'])
        self.assertEqual({'next'}, set(result['updated']))
        self.pipe.execute.assert_called_once()

    def test_openclaw_invalid_model_and_conflicts(self):
        preview = self.backfill('app', 20)
        self.pipe.hget.side_effect = [b'node', None, None, None, json.dumps(self.choice)]
        self.assertEqual('openclaw', self.backfill('app', 20, dry_run=False, preview=preview)['skipped']['old'])
        self.assertIn('old', self.backfill('app', 20, dry_run=False, preview=preview)['failed'])
        self.pipe.execute.assert_not_called()
        self.pipe.execute.side_effect = WatchError()
        result = self.backfill('app', 20, dry_run=False, preview=preview)
        self.assertEqual({'old': 'WatchError'}, result['check_result'])
        self.assertFalse(result['updated'])
        self.pipe.execute.assert_called_once()
