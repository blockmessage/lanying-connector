import os
import unittest
from unittest import mock

import lanying_slack as slack


@mock.patch.dict(os.environ, LANYING_CONNECTOR_SLACK_NOTIFY_URL='https://regular.invalid',
                 LANYING_CONNECTOR_SLACK_GRAFANA_NOTIFY_URL='https://grafana.invalid')
class SlackRetryTest(unittest.TestCase):
    def setUp(self):
        # Execute queued calls inline and intercept HTTP on both channels.
        executor = mock.patch.object(slack, 'executor')
        executor.start().submit.side_effect = lambda fn, *args: fn(*args)
        self.addCleanup(executor.stop)
        post = mock.patch.object(slack.requests, 'post')
        self.post = post.start()
        self.addCleanup(post.stop)

    def test_retry_preserves_channel_message_and_timeout_and_stops_on_success(self):
        for send, url in ((slack.async_send_message, 'https://regular.invalid'),
                          (slack.async_send_grafana_message, 'https://grafana.invalid')):
            with self.subTest(url=url):
                self.post.reset_mock()
                self.post.side_effect = [mock.Mock(status_code=503), slack.requests.Timeout(),
                                         mock.Mock(status_code=200)]
                send('alert')
                expected = mock.call(url, headers={'Content-Type': 'application/json'},
                                     json={'text': 'alert'}, timeout=10)
                self.assertEqual([expected] * 3, self.post.call_args_list)

    def test_client_errors_stop_immediately_without_logging_payload_or_response(self):
        for send in (slack.async_send_message, slack.async_send_grafana_message):
            for status in (400, 403, 429):
                with self.subTest(channel=send.__name__, status=status):
                    self.post.reset_mock()
                    self.post.return_value = mock.Mock(status_code=status, headers={'Retry-After': '30'},
                                                       text='private-response')
                    with self.assertLogs(level='INFO') as logs:
                        send('private-message')
                    self.post.assert_called_once()
                    self.assertEqual(['WARNING'], [r.levelname for r in logs.records])
                    self.assertIn(str(status), logs.output[0])
                    self.assertNotIn('private-', logs.output[0])
                    self.assertNotIn('https://', logs.output[0])

    def test_retry_limit_and_sanitized_failure(self):
        for failure, reason in ((slack.requests.Timeout('https://grafana.invalid/secret'), 'Timeout'),
                                (mock.Mock(status_code=503, text='secret'), '503')):
            with self.subTest(reason=reason):
                self.post.reset_mock()
                self.post.side_effect = [failure] * 4
                with self.assertLogs(level='INFO') as logs:
                    slack.async_send_grafana_message('secret')
                self.assertEqual(4, self.post.call_count)
                self.assertEqual(['INFO'] * 3 + ['WARNING'], [r.levelname for r in logs.records])
                self.assertIn(reason, logs.output[-1])
                self.assertNotIn('secret', str(logs.output))
                self.assertNotIn('https://', str(logs.output))
