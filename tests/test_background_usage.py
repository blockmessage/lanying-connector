"""Use in-memory Redis and mock both Slack routes, including the failure paths."""
import json
import os
import unittest
from contextlib import ExitStack
from unittest.mock import Mock, patch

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
        self.submit_alert = monitor.lanying_slack.submit_alert
        self.slack = stack.enter_context(patch.object(monitor.lanying_slack, 'submit_alert'))
        self.slack.side_effect = lambda text, channel, delivered, pool: delivered()
        stack.enter_context(patch.dict(os.environ, LANYING_CONNECTOR_SLACK_GRAFANA_NOTIFY_URL='mock',
                                      LANYING_CONNECTOR_SLACK_NOTIFY_URL='fallback'))
        self.clock = stack.enter_context(patch.object(monitor, 'time'))
        self.clock.time.return_value = 1199
        self.entry = dict(app_id='app', model='test', api_key_type='share', model_type='chat',
                          quota=10, total_tokens=3200,
                          extra_metadata={'background': {'kind': 'writing', 'task_id': '7', 'run_id': 'r'}})

    def test_region_redis_runs_only_in_worker_and_submission_failure_is_isolated(self):
        with patch.object(monitor.executor, 'submit') as submit:
            monitor.region_alert('app', 'domain_region_unavailable')
            self.redis.assert_not_called()
            worker, *args = submit.call_args.args
            worker(*args)
            self.slack.assert_called_once()
            submit.side_effect = RuntimeError('private')
            with self.assertLogs(level='WARNING') as logs:
                monitor.region_alert('app', 'workspace_region_unavailable')
            self.assertNotIn('private', str(logs.output))

    @patch.object(monitor.executor, 'submit', new=lambda fn, *args: fn(*args))
    def test_region_alerts_group_by_app_and_reason_without_leaking_input(self):
        for _ in range(2):
            monitor.region_alert('app', 'domain_mainland_restricted')
        monitor.region_alert('app', 'domain_region_unavailable')
        monitor.region_alert('app', 'workspace_region_unavailable')
        monitor.region_alert('two', 'workspace_region_unavailable')
        monitor.region_alert('<private>', 'domain_mainland_restricted')
        self.assertEqual(5, self.slack.call_count)
        self.assertNotIn('private', str(self.slack.call_args_list))
        self.assertGreater(self.db.ttl(monitor.PREFIX + 'sent:region:domain_mainland_restricted:app:0'), 590)
        self.redis.side_effect = RuntimeError('private')
        with self.assertLogs(level='WARNING') as logs:
            monitor.region_alert('app', 'domain_region_unavailable')
        self.assertNotIn('private', str(logs.output))

    def test_github_quota_threshold_deduplication_and_redaction(self):
        import lanying_github_hosting as github
        headers = {'X-RateLimit-Remaining': '501', 'X-RateLimit-Limit': '5000',
                   'X-RateLimit-Reset': '12345', 'Authorization': 'secret'}
        reply = Mock(status_code=200, headers=headers)
        github.observe_site(reply)
        self.redis.assert_not_called()
        for remaining in ('500', '499', '0'):
            headers['X-RateLimit-Remaining'] = remaining
            github.observe_site(reply)
        self.assertEqual(self.slack.call_count, 2)
        self.assertIn('500/5000', self.slack.call_args_list[0].args[0])
        self.assertIn('额度已耗尽', self.slack.call_args.args[0])
        self.assertTrue(github.rate_limited('raw', 429, {'Retry-After': 'secret'}, None))
        self.assertEqual(self.slack.call_count, 3)
        self.assertNotIn('secret', str(self.slack.call_args_list))
        self.redis.side_effect = RuntimeError('offline')
        self.assertTrue(github.rate_limited('raw', 429, {}, None))
        self.assertFalse(github.rate_limited('raw', 200, headers, None))

    def test_github_alerts_do_not_suppress_other_credentials(self):
        import lanying_github_hosting as github
        reply = Mock(status_code=403, headers={'X-RateLimit-Remaining': '0'})
        with patch.dict(os.environ, GITHUB_HOSTING_TOKEN='first-secret', SEENICAL_GITHUB_HOSTING_TOKEN='second-secret'):
            for token in ('first-secret', 'second-secret', 'third-secret', 'fourth-secret'):
                for scheme in ('token', 'Bearer'):
                    reply.request.headers = {'Authorization': scheme + ' ' + token}
                    self.assertTrue(github.observe_site(reply))
        self.assertEqual(self.slack.call_count, 4)
        messages = [call.args[0] for call in self.slack.call_args_list]
        self.assertIn('credential=legacy', messages[0])
        self.assertIn('credential=seenical', messages[1])
        self.assertEqual(messages[2], messages[3])
        self.assertNotIn('secret', str(messages) + str(self.db.keys()))

    def test_window_covers_clock_boundary_and_escalates_only_on_doubling(self):
        monitor.usage(self.entry)
        self.clock.time.return_value += 2
        monitor.usage(self.entry)
        self.slack.assert_not_called()
        monitor.usage(self.entry)
        self.assertIn('LOOP 7 用量', self.slack.call_args.args[0])
        self.assertIn('30.0000 点，9600 Token', self.slack.call_args.args[0])
        monitor.usage(dict(self.entry, quota=1))
        self.slack.assert_called_once()
        monitor.usage(self.entry)
        self.assertEqual(self.slack.call_count, 2)
        self.clock.time.return_value += 600
        monitor.usage(dict(self.entry, quota=20))
        self.assertEqual(self.slack.call_count, 2)
        self.assertTrue(all(self.db.ttl(k) > 0 for k in self.db.keys()))

    def test_app_loop_embedding_and_platform_scopes(self):
        monitor.usage(dict(self.entry, quota=20))
        monitor.usage(dict(self.entry, app_id='two', quota=20))
        self.slack.assert_not_called()
        monitor.usage(dict(self.entry, quota=31, model_type='embedding',
                           extra_metadata={'background': {'kind': 'index', 'source': 'wechat'}}))
        self.assertEqual(self.slack.call_count, 2)
        self.assertIn('后台向量用量', str(self.slack.call_args_list))
        self.assertIn('APP app 后台用量', str(self.slack.call_args_list))
        monitor.usage(dict(self.entry, quota=131, app_id='three', api_key_type='self', model='secret-name'))
        self.assertIn('全平台后台用量', str(self.slack.call_args_list))
        self.assertNotIn('secret-name', str(self.slack.call_args_list))

    def test_daily_usage_per_app_resets_at_beijing_midnight(self):
        # Separate short windows. UTC 16:00 starts the next Beijing day.
        self.clock.time.return_value = 57600 - 12 * 601
        for _ in range(10):
            monitor.usage(dict(self.entry, quota=20))
            self.clock.time.return_value += 601
        monitor.usage(dict(self.entry, app_id='other'))
        self.slack.assert_not_called()
        monitor.usage(dict(self.entry, quota=0.0005, model_type='embedding'))
        self.assertIn('后台累计 200.0005 点', self.slack.call_args.args[0])
        self.assertGreater(self.db.ttl(monitor.PREFIX + 'sent:daily:app:1970-01-01:0'), 86400)
        self.clock.time.return_value += 601
        monitor.usage(self.entry)
        self.clock.time.return_value = 57600
        monitor.usage(self.entry)
        self.slack.assert_called_once()
        self.assertEqual(float(self.db.get(monitor.PREFIX + 'daily:app:1970-01-02')), 10)

    def test_triggers_and_streaks_are_independent(self):
        for i in range(50):
            monitor.triggered('app', i, str(i))
        self.slack.assert_not_called()
        monitor.triggered('app', '7', 'r')
        self.assertIn('51 次', self.slack.call_args.args[0])
        for success in (False, False, True, False, False):
            monitor.outcome('app', 'LOOP', '7', success)
        monitor.outcome('other', 'LOOP', '7', False)
        self.slack.assert_called_once()
        for _ in range(2):
            monitor.outcome('app', 'LOOP', '7', False)
        self.assertEqual(self.slack.call_count, 2)
        self.assertIn('连续失败 3 次', self.slack.call_args.args[0])

    def test_stopped_beat_and_recovery_with_multiple_workers(self):
        os.environ['LANYING_CONNECTOR_SLACK_GRAFANA_NOTIFY_URL'] = ''
        monitor.check_heartbeat()
        self.clock.time.return_value += 300
        monitor.check_heartbeat()
        self.slack.assert_not_called()
        self.clock.time.return_value += 1
        monitor.check_heartbeat()
        monitor.check_heartbeat()
        self.slack.assert_called_once()
        self.assertEqual(self.slack.call_args.args[1], 'LANYING_CONNECTOR_SLACK_NOTIFY_URL')
        self.assertIs(self.slack.call_args.args[3], monitor.heartbeat_pool)
        monitor.heartbeat()
        self.db.delete(monitor.PREFIX + 'sent:intake:0')
        monitor.check_heartbeat()
        self.slack.assert_called_once()

    def test_only_confirmed_alerts_suppress_other_workers_for_ten_minutes(self):
        key = monitor.PREFIX + 'sent:intake:0'
        self.db.set(monitor.HEARTBEAT, 1)
        with patch.dict(os.environ, LANYING_CONNECTOR_SLACK_GRAFANA_NOTIFY_URL='',
                        LANYING_CONNECTOR_SLACK_NOTIFY_URL=''):
            monitor.check_heartbeat()
        self.assertFalse(self.db.exists(key))
        self.slack.side_effect = self.submit_alert
        with patch.object(monitor.lanying_slack.requests, 'post') as post, \
                patch.object(monitor.lanying_slack.executor, 'submit') as shared, \
                patch.object(monitor.heartbeat_pool, 'submit', side_effect=lambda fn, *args: fn(*args)):
            post.side_effect = [Mock(status_code=s) for s in (429, 503, 200)]
            with self.assertLogs(level='WARNING'):
                monitor.check_heartbeat()
            monitor.check_heartbeat()
            post.assert_called_once()
            self.assertIn(self.db.ttl(key), (59, 60))
            self.db.delete(key)  # Expire the short in-flight reservation.
            monitor.check_heartbeat()
            monitor.check_heartbeat()
            self.assertEqual(post.call_count, 3)
            self.assertIn(self.db.ttl(key), (599, 600))
            shared.assert_not_called()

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

    def test_monitor_failure_does_not_escape_or_log_payload(self):
        self.slack.side_effect = RuntimeError('secret')
        with self.assertLogs(level='WARNING') as logs:
            monitor.usage(dict(self.entry, quota=30))
            self.redis.side_effect = TimeoutError('secret')
            monitor.usage(self.entry)
            monitor.outcome('app', 'LOOP', 1, False)
            monitor.triggered('app', 1, 'r')
            monitor.heartbeat()
            monitor.check_heartbeat()
        self.assertEqual(len(logs.output), 6)
        self.assertNotIn('secret', str(logs.output))
