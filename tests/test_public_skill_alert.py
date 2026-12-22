import ast
import logging
import unittest
from functools import partial
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

from celery import Celery


class PublicSkillAlertTest(unittest.TestCase):
    def setUp(self):
        # Run the actual Celery callbacks without starting the service or connecting to Redis.
        app = Celery('skill_alert', broker='memory://', backend='cache+memory://', set_as_current=False)
        self.addCleanup(app.close)
        self.tools = mock.Mock()
        self.slack = mock.Mock()
        ns = dict(__name__=__name__, logging=logging, lanying_agent_tools=self.tools,
                  normal_queue=SimpleNamespace(task=partial(app.task, shared=False)),
                  lanying_slack=self.slack, lanying_redis=mock.Mock())
        path = Path(__file__).resolve().parents[1] / 'lanying_tasks.py'
        tree = ast.parse(path.read_text())
        tree.body = [node for node in tree.body if isinstance(node, ast.FunctionDef) and node.name in {
            '_notify_public_skill_sync_failure', 'public_skill_catalog_sync_task', 'public_skill_catalog_recovery_task'}]
        exec(compile(tree, str(path), 'exec'), ns)
        self.task = ns['public_skill_catalog_sync_task']
        self.recovery = ns['public_skill_catalog_recovery_task']
        self.redis = ns['lanying_redis']

    def test_success_on_last_retry_is_silent(self):
        self.tools.run_public_catalog_sync.side_effect = [{'result': 'error'}] * 3 + [{'result': 'ok'}]
        result = self.task.apply(args=['lock'], throw=False)
        self.assertTrue(result.successful())
        self.slack.async_send_grafana_message.assert_not_called()

    def test_failed_after_retries_alerts_once_without_error_details(self):
        self.tools.run_public_catalog_sync.return_value = {'result': 'error', 'message': 'sensitive-detail'}
        result = self.task.apply(args=['private-lock'], throw=False)
        self.assertTrue(result.failed())
        self.assertEqual(4, self.tools.run_public_catalog_sync.call_count)
        self.tools._release_catalog_lock.assert_called_once_with('private-lock')
        self.slack.async_send_grafana_message.assert_called_once()
        message = self.slack.async_send_grafana_message.call_args.args[0]
        self.assertIn(result.id, message)
        self.assertIn('已重试 3 次', message)
        self.assertIn('查看 Worker 日志', message)
        self.assertNotIn('sensitive-detail', message)
        self.assertNotIn('private-lock', message)

    def test_known_errors_use_fixed_categories_without_raw_details(self):
        for error, category in (
                ('failed to load active public Skill catalog', 'MySQL'),
                ('failed to save public Skill catalog', 'MySQL'),
                ('public Skill repository is not configured', '未配置'),
                ('repository revision is unavailable', 'GitHub 仓库读取失败'),
                ('repository file unavailable: private/path', 'GitHub 仓库读取失败'),
                ('writing template missing from repository', '写作模板'),
                ('invalid writing template link in private/path', '写作模板')):
            with self.subTest(error=error):
                self.slack.reset_mock()
                self.task.on_failure(RuntimeError(error), 'task-id', (), {}, None)
                self.slack.async_send_grafana_message.assert_called_once()
                message = self.slack.async_send_grafana_message.call_args.args[0]
                self.assertIn(category, message)
                self.assertNotIn(error, message)
                self.assertNotIn('private/path', message)

    def test_alert_failure_preserves_recovery_error(self):
        self.redis.get_redis_connection.side_effect = TimeoutError('redis unavailable')
        self.slack.async_send_grafana_message.side_effect = RuntimeError('executor unavailable')
        result = self.recovery.apply(throw=False)
        self.assertIsInstance(result.result, TimeoutError)
        self.slack.async_send_grafana_message.assert_called_once()
