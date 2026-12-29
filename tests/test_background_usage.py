"""Use in-memory Redis."""
import json
import unittest
from contextlib import ExitStack
from unittest.mock import patch

import lanying_background_usage as monitor

try:
    import fakeredis
except ImportError:
    fakeredis = None


@unittest.skipUnless(fakeredis, 'requires fakeredis')
class BackgroundUsage(unittest.TestCase):
    def setUp(self):
        stack = ExitStack()
        self.addCleanup(stack.close)
        self.db = fakeredis.FakeRedis()
        self.redis = stack.enter_context(patch.object(monitor.lanying_redis, 'get_redis_connection',
                                                      return_value=self.db))

    def test_only_known_source_and_task_fields_cross_nodes(self):
        config = {}
        change = dict(usage_source='rss', filename='private', body='secret')
        monitor.attach_run(config, dict(task_id='8', task_run_id='r'), dict(writing_change=change))
        trace = 'a'*36 + '-123456'
        monitor.trace(config, 'app', trace, save=True)
        other = {}
        monitor.trace(other, 'other', trace)
        self.assertEqual(other, {})
        monitor.trace(other, 'app', trace)
        self.assertEqual(other['_background_usage'], dict(kind='writing', task_id='8', run_id='r',
                                                         trigger='notification', source='rss'))
        self.assertEqual(monitor.channel(dict(source_summary=json.dumps({'channel': 'github'}))), 'github')
        self.assertEqual(monitor.channel(dict(source_summary='secret')), 'library')
        monitor.attach_run(config, dict(task_id='9', task_run_id='r2', task_kind='agent_task',
                                        trigger_kind='interval', checklist_end=3), {})
        self.assertEqual(config['_background_usage']['kind'], 'checklist')
