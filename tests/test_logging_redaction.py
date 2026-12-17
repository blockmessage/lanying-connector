import gzip
import io
import json
import os
from pathlib import Path
import stat
import tempfile
import logging
import unittest
from unittest import mock

from flask import Flask

import lanying_logging
import lanying_utils


class LoggingRedactionTests(unittest.TestCase):
    def test_message_assist_http_bodies_and_query_are_omitted_even_on_rejection(self):
        app = Flask(__name__)
        lanying_logging.register_http_logging(app)

        @app.post('/service/ai/message/assist')
        def api():
            from flask import request
            return {'code': 401 if request.args.get('reject') else 200,
                    'data': {'text': 'private-response', 'audio_base64': 'private-generated-audio'}}

        payload = {'text': 'private-message', 'context': [{'text': 'private-context'}],
                   'media_base64': 'private-input-media', 'url': 'https://example.com/private-file'}
        for reject in ('', '1'):
            with self.subTest(reject=reject), self.assertLogs(level='INFO') as captured:
                response = app.test_client().post(
                    '/service/ai/message/assist?reject=' + reject + '&extra=private-query', json=payload,
                    headers={'access-token': 'private-token'})
            self.assertEqual(401 if reject else 200, response.get_json()['code'])
            logs = '\n'.join(captured.output)
            self.assertNotIn('private-', logs)
            self.assertIn('conversation content', logs)
            self.assertIn('connector http request', logs)
            self.assertIn('connector http response', logs)
            self.assertIn('request_id:', logs)
        with self.assertLogs(level='INFO') as captured:
            app.test_client().post('/service/ai/message/assist', data='{"text":"private-malformed', content_type='application/json')
        self.assertNotIn('private-malformed', '\n'.join(captured.output))


    def test_im_diagnostic_contains_text_but_omits_attachments_and_credentials(self):
        with self.assertLogs('lanying.ai_io', level='INFO') as captured:
            lanying_logging.log_im_text('im_input', 'app', {
                'msgId': '42', 'ctype': 'TEXT', 'content': 'hello, yourbservices',
                'ext': {'api_key': 'secret'}, 'attachment': 'private-file'})
            lanying_logging.log_im_text('im_input', 'app', {'ctype': 'IMAGE', 'content': 'private-file'})
        self.assertEqual([{'event': 'im_input', 'app_id': 'app', 'message_id': '42',
                           'text': 'hello, yourbservices'}], [json.loads(r.getMessage()) for r in captured.records])

    def test_diagnostic_redacts_embedded_media_and_credentials_without_reformatting(self):
        ordinary = ' \n{ "body": "Basic English", "text": "Bearer of good news" }  '
        mixed = ' { "text": "Basic English", "api_key" : "fake-secret" } '
        content = 'access-token: fake-token\n![pic](data:image/png;base64,VEVTVA==) end'
        prompt = json.dumps({'text': content}, ensure_ascii=False)
        with self.assertLogs('lanying.ai_io') as logs:
            lanying_logging.log_ai_io('model_output', text=ordinary)
            lanying_logging.log_ai_io('model_output', text=mixed)
            lanying_logging.log_ai_io('model_input', messages=[{'content': prompt}])
            lanying_logging.log_im_text('im_input', 'app', {'ctype': 'TEXT', 'content': content})
        records = [json.loads(r.getMessage()) for r in logs.records]
        self.assertEqual(ordinary, records[0]['text'])
        self.assertEqual(mixed.replace('fake-secret', '[REDACTED]'), records[1]['text'])
        expected = 'access-token: [REDACTED]\n![pic]([REDACTED]) end'
        self.assertEqual(expected, json.loads(records[2]['messages'][0]['content'])['text'])
        self.assertEqual(expected, records[3]['text'])

    def test_ai_records_reach_info_and_console_once_under_model_log_filter(self):
        root = logging.getLogger()
        console = io.StringIO()
        with tempfile.TemporaryDirectory() as folder, mock.patch.object(root, 'handlers', []), \
                mock.patch.object(lanying_logging.socket, 'gethostname', return_value='test'), \
                mock.patch.object(lanying_logging.os, 'getcwd', return_value=folder), \
                mock.patch.object(lanying_logging.os, 'makedirs'), mock.patch('sys.stderr', console):
            directory = Path(folder, 'log', 'test')
            directory.mkdir(parents=True)
            levels = {logger: logger.level for logger in (root, lanying_logging._ai_io,
                      logging.getLogger('urllib3.connectionpool'), logging.getLogger('anthropic'), logging.getLogger('openai'))}
            try:
                lanying_logging.init_logging()
                with lanying_logging.omit_model_log_content():
                    logging.info('private-sdk-trace')
                    lanying_logging.log_ai_io('model_output', text='Basic English: 你好', api_key='private-key')
            finally:
                for handler in root.handlers:
                    handler.close()
                for logger, level in levels.items():
                    logger.setLevel(level)
            self.assertEqual(['info.log'], [f.name for f in directory.glob('*.log')])
            for output in (console.getvalue(), (directory / 'info.log').read_text()):
                self.assertNotIn('private-', output)
                line, = [line for line in output.splitlines() if 'model_output' in line]
                self.assertEqual('Basic English: 你好', json.loads(line[line.index('{'):])['text'])

    def test_diagnostic_rollover_creates_private_readable_archive(self):
        with tempfile.TemporaryDirectory() as folder:
            handler = lanying_logging._info_handler(folder)
            handler.setFormatter(lanying_logging.RedactingFormatter('%(message)s'))
            source = Path(handler.baseFilename)
            try:
                body = ('正文\nCookie: session="cookie-secret"; other=value\r\n'
                        "Set-Cookie: id='set-cookie-secret'; Path=/\n"
                        '示例：`Cookie: session="inline-cookie-secret"` 后面的普通正文\n'
                        '又如 ``Set-Cookie: foo="quoted`value"`` 保留此处\n'
                        "示例 `curl -H 'Cookie: sid=private' https://example.test` 后续说明\n"
                        "命令 `curl --cookie 'sid=secret-long; mode=test' https://example.test` 完成后继续\n"
                        "也可以 `curl -b sid=secret-short https://example.test` 后面的文字\n"
                        "或用 `curl -b'sid=secret-attached' https://example.test` 后面的文字\n"
                        "或用 `curl --cookie=\"sid=secret-equals\" https://example.test` 后面的文字\n"
                        "```sh\ncurl --cookie \\\n  \"sid=secret-continuation\" --cookie-jar cookies.txt https://example.test\n```\n"
                        '示例：`curl -u alice:demo --user "alice:demo" https://example.test` 保留正文\n'
                        "示例：`curl -u'alice:demo' --user=alice:demo` 保留正文\n"
                        '示例：`curl -U alice:demo --proxy-user=alice:demo` 保留正文\n'
                        '示例：`curl --user-agent agent --data "普通正文 -u 示例"` 保留正文\n'
                        '`curl --cookie cookies.txt https://example.test` 保留文件名\n'
                        '`curl --data "文档里写着 --cookie name=value" https://example.test` 保留正文\n'
                        '```json\n{ "headers" : {"Cookie":"sid=secret-fenced"}, "note":"原样保留" }\n````\n'
                        '~~~JSON\r\n{"headers":{"Set-Cookie":"sid=secret-tilde"}}\r\n~~~\r\n继续说明\n'
                        '下载 https://example.test/file/download/chat?file_sign=one&sdk_sign=two&name=photo\n'
                        '-----BEGIN RSA PRIVATE KEY-----\nsynthetic-key\n-----END RSA PRIVATE KEY-----\n'
                        '-----BEGIN CERTIFICATE-----\npublic-certificate\n-----END CERTIFICATE-----\n'
                        '<img src="\n  data:image/png;base64,QUJD\r\nREVG\nR0hJ" alt="图片"> 尾文')
                expected = ('正文\nCookie: [REDACTED]\r\nSet-Cookie: [REDACTED]\n'
                            '示例：`Cookie: [REDACTED]` 后面的普通正文\n'
                            '又如 ``Set-Cookie: [REDACTED]`` 保留此处\n'
                            "示例 `curl -H 'Cookie: [REDACTED]' https://example.test` 后续说明\n"
                            "命令 `curl --cookie '[REDACTED]' https://example.test` 完成后继续\n"
                            "也可以 `curl -b [REDACTED] https://example.test` 后面的文字\n"
                            "或用 `curl -b'[REDACTED]' https://example.test` 后面的文字\n"
                            "或用 `curl --cookie=\"[REDACTED]\" https://example.test` 后面的文字\n"
                            "```sh\ncurl --cookie \\\n  \"[REDACTED]\" --cookie-jar cookies.txt https://example.test\n```\n"
                            '示例：`curl -u [REDACTED] --user "[REDACTED]" https://example.test` 保留正文\n'
                            "示例：`curl -u'[REDACTED]' --user=[REDACTED]` 保留正文\n"
                            '示例：`curl -U [REDACTED] --proxy-user=[REDACTED]` 保留正文\n'
                            '示例：`curl --user-agent agent --data "普通正文 -u 示例"` 保留正文\n'
                            '`curl --cookie cookies.txt https://example.test` 保留文件名\n'
                            '`curl --data "文档里写着 --cookie name=value" https://example.test` 保留正文\n'
                            '```json\n{ "headers" : {"Cookie":"[REDACTED]"}, "note":"原样保留" }\n````\n'
                            '~~~JSON\r\n{"headers":{"Set-Cookie":"[REDACTED]"}}\r\n~~~\r\n继续说明\n'
                            '下载 https://example.test/file/download/chat?file_sign=[REDACTED]&sdk_sign=[REDACTED]&name=photo\n'
                            '[REDACTED]\n'
                            '-----BEGIN CERTIFICATE-----\npublic-certificate\n-----END CERTIFICATE-----\n'
                            '<img src="\n  [REDACTED]" alt="图片"> 尾文')
                with mock.patch.object(lanying_logging._ai_io, 'handlers', [handler]), \
                     mock.patch.object(lanying_logging._ai_io, 'level', logging.INFO):
                    lanying_logging.log_im_text('im_input', 'app', {'ctype': 'TEXT', 'content': body})
                    lanying_logging.log_ai_io('model_output', request_id='example-request-id',
                                              text=json.dumps({'text': body, 'ceph_sign': 'secret-ceph', 'sig': 'secret-sig'}),
                                              result={'sdk_sign': 'secret-sdk', 'name': 'photo'})
                self.assertEqual(0o600, stat.S_IMODE(source.stat().st_mode))
                real_open = gzip.open
                def check_mode(path, mode):
                    self.assertEqual(0o600, stat.S_IMODE(os.stat(path).st_mode))
                    return real_open(path, mode)
                with mock.patch.object(gzip, 'open', side_effect=check_mode) as opener:
                    handler.doRollover()
                opener.assert_called_once()
                archive, = Path(folder).glob('*.gz')
                self.assertEqual(0o600, stat.S_IMODE(archive.stat().st_mode))
                with gzip.open(archive, 'rt') as f:
                    im, output = [json.loads(line[line.index('{'):]) for line in f]
                self.assertEqual(expected, im['text'])
                self.assertEqual('example-request-id', output['request_id'])
                self.assertEqual({'text': expected, 'ceph_sign': '[REDACTED]', 'sig': '[REDACTED]'},
                                 json.loads(output['text']))
                self.assertEqual({'sdk_sign': '[REDACTED]', 'name': 'photo'}, output['result'])
            finally:
                handler.close()

    def test_webpage_request_and_response_content_are_not_logged(self):
        app = Flask(__name__)
        lanying_logging.register_http_logging(app)

        @app.post('/v1/webpages/read')
        def read():
            return {'content': 'private-page-text'}

        with self.assertLogs(level='INFO') as captured:
            app.test_client().post('/v1/webpages/read', json={'url': 'https://example.com/private-path'})
        logs = '\n'.join(captured.output)
        self.assertNotIn('private-path', logs)
        self.assertNotIn('private-page-text', logs)
        self.assertIn('webpage URL and content', logs)

    def test_chat_request_omits_signed_image_urls(self):
        app = Flask(__name__)
        lanying_logging.register_http_logging(app)

        @app.post('/v1/chat/completions')
        def chat():
            return {'choices': []}

        with self.assertLogs(level='INFO') as captured:
            app.test_client().post('/v1/chat/completions', json={'messages': [{'role': 'user', 'content': [
                {'type': 'image_url', 'image_url': {'url': 'https://example.test/img?custom=private-image'}}]}]})
        self.assertNotIn('private-image', '\n'.join(captured.output))
        for key in ('sig', 'ceph_sign'):
            self.assertNotIn('private-image', lanying_logging.format_log_value(
                {'url': 'https://example.test/img?' + key + '=private-image'}))

    def test_skipped_wechat_cards_do_not_log_ext(self):
        from test_embedding_submission import load_functions

        chatbot = mock.Mock()
        chatbot.get_chatbot.return_value = {'user_id': 101, 'wechat_chatbot_id': 'bound'}
        wechat = mock.Mock()
        wechat.get_wechat_chatbot.return_value = {'deduct_failed': 'no', 'soft_status': 'enabled', 'status': 'online'}
        for service in ('wechat', 'wechat_official_account'):
            ns = dict(json=json, logging=logging, lanying_chatbot=chatbot, lanying_wechat_chatbot=wechat)
            load_functions('services/' + service + '_service.py', {'check_message_need_send'}, ns)
            for kind, stream in (('CHAT', True), ('REPLACE', False), ('APPEND', False)):
                ext = {'bmx_card_v1': [{'type': 'image', 'url': 'https://example.test/img?custom=offline-secret'}],
                       'ai': {'stream': stream, 'finish': False}}
                msg = {'appId': 'app', 'from': {'uid': '101'}, 'to': {'uid': '102'}, 'type': kind,
                       'ctype': 'TEXT', 'msgId': 'test-card', 'ext': json.dumps(ext)}
                with self.subTest(service=service, kind=kind), self.assertLogs(level='INFO') as logs:
                    result = ns['check_message_need_send']({'lanying_user_id': 101}, msg)
                self.assertEqual('error', result['result'])
                output = '\n'.join(logs.output)
                self.assertIn('test-card', output)
                self.assertNotIn('bmx_card_v1', output)
                self.assertNotIn('offline-secret', output)

    def test_inherited_history_bodies_are_not_logged(self):
        app = Flask(__name__)
        lanying_logging.register_http_logging(app)

        @app.post('/service/agent_tools/seenical/conversations/history/inherit')
        @app.post('/service/agent_tools/seenical/conversations/configuration')
        @app.post('/service/agent_tools/seenical/conversations/configurations')
        @app.post('/service/agent_tools/seenical/conversations/writing_preferences')
        def api():
            from flask import jsonify, request
            return jsonify({'code': 200, 'data': request.get_json()})

        for path in ['history/inherit', 'configuration', 'configurations', 'writing_preferences']:
            with self.assertLogs(level='INFO') as captured:
                response = app.test_client().post(
                    '/service/agent_tools/seenical/conversations/' + path,
                    json={'messages': [{'text': 'private-history-text'}]})
            self.assertEqual(200, response.status_code)
            self.assertNotIn('private-history-text', '\n'.join(captured.output))
            self.assertIn('conversation content', '\n'.join(captured.output))

    def test_model_log_redaction_is_scoped(self):
        formatter = lanying_logging.RedactingFormatter('%(message)s')
        record = logging.makeLogRecord({'msg': 'private-chat-message', 'levelname': 'INFO'})
        with lanying_logging.omit_model_log_content():
            self.assertNotIn('private-chat-message', formatter.format(record))
        self.assertEqual('private-chat-message', formatter.format(record))

    def test_url_for_log_drops_query_and_fragment(self):
        sanitized = lanying_utils.url_for_log(
            'https://user:password@example.com/callback'
            '?custom_secret=value#fragment')

        self.assertEqual(sanitized, 'https://example.com/callback')

    def test_invalid_url_for_log_does_not_raise(self):
        self.assertEqual(
            lanying_utils.url_for_log('https://[broken'),
            '[invalid url]')
        self.assertFalse(
            lanying_utils.is_valid_public_url('https://[broken'))

    def test_public_url_rejects_mixed_public_and_private_dns_results(self):
        with mock.patch.object(lanying_utils, 'get_ip_addresses', return_value=[
                '8.8.8.8', '127.0.0.1']):
            self.assertFalse(lanying_utils.is_valid_public_url(
                'https://callback.example.com/path'))

    def test_public_url_accepts_explicit_port_when_all_addresses_are_public(self):
        with mock.patch.object(lanying_utils, 'get_ip_addresses', return_value=[
                '8.8.8.8', '1.1.1.1']) as resolver:
            self.assertTrue(lanying_utils.is_valid_public_url(
                'https://callback.example.com:8443/path'))
        resolver.assert_called_once_with('callback.example.com')

    def test_redacts_nested_credentials_and_url_query(self):
        value = {
            'headers': {
                'Authorization': 'Bearer bearer-value',
                'Cookie': 'session-value',
                'X-API-Key': 'custom-secret',
            },
            'url': (
                'https://example.com/token?client_secret=secret-value'
                '&access_token=access-value&safe=value'),
            'body': {'password': 'password-value', 'prompt': 'hello'},
        }

        redacted = lanying_logging.redact_sensitive_log_value(value)

        self.assertEqual(redacted['headers']['Authorization'], '[REDACTED]')
        self.assertEqual(redacted['headers']['Cookie'], '[REDACTED]')
        self.assertEqual(redacted['headers']['X-API-Key'], '[REDACTED]')
        self.assertNotIn('secret-value', redacted['url'])
        self.assertNotIn('access-value', redacted['url'])
        self.assertIn('safe=value', redacted['url'])
        self.assertEqual(redacted['body']['password'], '[REDACTED]')
        self.assertEqual(redacted['body']['prompt'], '[REDACTED]')

    def test_format_log_value_redacts_common_api_credentials(self):
        value = {
            'app_id': 'app-1',
            'prompt': 'write an article',
            'github_token': 'github-value',
            'temporary_password': 'password-value',
            'file_sign': 'download-value',
            'max_tokens': 1024,
        }

        formatted = lanying_logging.format_log_value(value)

        self.assertIn('write an article', formatted)
        self.assertIn('"max_tokens":1024', formatted)
        self.assertNotIn('github-value', formatted)
        self.assertNotIn('password-value', formatted)
        self.assertNotIn('download-value', formatted)

    def test_format_log_value_truncates_large_values(self):
        formatted = lanying_logging.format_log_value(
            {'content': 'x' * 1000}, max_chars=300)

        self.assertLess(len(formatted), 360)
        self.assertIn('[truncated', formatted)

    def test_format_log_value_redacts_credentials_in_serialized_json(self):
        formatted = lanying_logging.format_log_value({
            'key': 'lanying_connector',
            'value': '{"access_token":"access-value",'
                     '"lanying_admin_token":"admin-value",'
                     '"name":"example"}',
        })

        self.assertNotIn('access-value', formatted)
        self.assertNotIn('admin-value', formatted)
        self.assertIn('example', formatted)

    def test_http_logging_records_json_request_and_response(self):
        app = Flask(__name__)
        lanying_logging.register_http_logging(app)

        @app.post('/service/test')
        def api():
            from flask import jsonify, request
            return jsonify({'code': 200, 'data': request.get_json()})

        with self.assertLogs(level='INFO') as captured:
            response = app.test_client().post('/service/test', json={
                'app_id': 'app-1',
                'name': 'example',
                'access_token': 'secret-value',
            })

        logs = '\n'.join(captured.output)
        self.assertEqual(200, response.status_code)
        self.assertIn('connector http request', logs)
        self.assertIn('connector http response', logs)
        self.assertIn('"name":"example"', logs)
        self.assertNotIn('secret-value', logs)

    def test_grow_ai_management_logs_omit_legacy_and_current_writing_preferences(self):
        app = Flask(__name__)
        lanying_logging.register_http_logging(app)

        @app.post('/service/grow_ai/<operation>')
        @app.post('/service/openai/sync_messages')
        def echo(operation=None):
            from flask import jsonify, request
            legacy = 'Topic\n\n自定义提示词（兼容旧数据）：\nlegacy-preference'
            return jsonify({'data': {'list': [{
                **request.get_json(), 'prompt': legacy,
                'material_input_snapshot': json.dumps({'prompt': legacy}),
            }]}})

        paths = ['/service/grow_ai/' + operation for operation in (
            'create_task', 'configure_task', 'get_task_list', 'get_task_run_list')]
        paths.append('/service/openai/sync_messages')
        for path in paths:
            with self.subTest(path=path):
                with self.assertLogs(level='INFO') as captured:
                    response = app.test_client().post(path, query_string={'prompt': 'query-preference'}, json={
                        'article_prompt': 'proposed-preference',
                        'expected_article_prompt': 'previous-preference',
                        'expected_keywords': 'original-title',
                        'keywords': 'new-title',
                    })
                self.assertEqual(200, response.status_code)
                self.assertIn('legacy-preference', response.json['data']['list'][0]['prompt'])
                logs = '\n'.join(captured.output)
                self.assertIn(path, logs)
                self.assertIn('status:200', logs)
                for value in ('legacy-preference', 'proposed-preference', 'previous-preference', 'query-preference',
                              'original-title', 'new-title'):
                    self.assertNotIn(value, logs)

    def test_http_logging_ignores_successful_root_health_checks(self):
        app = Flask(__name__)
        lanying_logging.register_http_logging(app)

        @app.route('/', methods=['GET', 'HEAD'])
        def health():
            return ''

        with mock.patch.object(lanying_logging.logging, 'info') as info, mock.patch.object(
                lanying_logging.logging, 'warning') as warning:
            head_response = app.test_client().head('/')
            get_response = app.test_client().get('/')

        self.assertEqual(200, head_response.status_code)
        self.assertEqual(200, get_response.status_code)
        info.assert_not_called()
        warning.assert_not_called()

    def test_http_logging_keeps_failed_root_head_health_check(self):
        app = Flask(__name__)
        lanying_logging.register_http_logging(app)

        @app.route('/', methods=['HEAD'])
        def health():
            return '', 503

        with self.assertLogs(level='INFO') as captured:
            response = app.test_client().head('/')

        logs = '\n'.join(captured.output)
        self.assertEqual(503, response.status_code)
        self.assertIn('connector http request', logs)
        self.assertIn('connector http response', logs)
        self.assertIn('status:503', logs)

    def test_http_logging_does_not_consume_streaming_response(self):
        app = Flask(__name__)
        lanying_logging.register_http_logging(app)

        @app.get('/service/stream')
        def stream():
            from flask import Response
            return Response(iter(['first', 'second']), mimetype='text/plain')

        with self.assertLogs(level='INFO') as captured:
            response = app.test_client().get('/service/stream')

        self.assertEqual('firstsecond', response.get_data(as_text=True))
        self.assertIn('streaming response', '\n'.join(captured.output))

    def test_http_logging_uses_route_template_for_sensitive_path_parameter(self):
        app = Flask(__name__)
        lanying_logging.register_http_logging(app)

        @app.post('/wechat/<string:token>/messages')
        def callback(token):
            return {'ok': bool(token)}

        with self.assertLogs(level='INFO') as captured:
            response = app.test_client().post('/wechat/path-secret/messages')

        logs = '\n'.join(captured.output)
        self.assertEqual(200, response.status_code)
        self.assertIn('/wechat/<string:token>/messages', logs)
        self.assertNotIn('path-secret', logs)

    def test_http_logging_keeps_non_sensitive_path_parameter(self):
        app = Flask(__name__)
        lanying_logging.register_http_logging(app)

        @app.get('/service/<string:service>/status')
        def status(service):
            return {'service': service}

        with self.assertLogs(level='INFO') as captured:
            response = app.test_client().get('/service/openai/status')

        self.assertEqual(200, response.status_code)
        self.assertIn('/service/openai/status', '\n'.join(captured.output))

    def test_http_logging_does_not_parse_multipart_for_logging(self):
        app = Flask(__name__)
        lanying_logging.register_http_logging(app)

        @app.post('/upload')
        def upload():
            from flask import request
            return {'name': request.form['name']}

        with self.assertLogs(level='INFO') as captured:
            response = app.test_client().post(
                '/upload', data={'name': 'example'},
                content_type='multipart/form-data')

        self.assertEqual({'name': 'example'}, response.get_json())
        self.assertIn('multipart request body', '\n'.join(captured.output))

    def test_init_logging_disables_http_and_model_sdk_debug_payloads(self):
        root_logger = logging.getLogger()
        client_loggers = [logging.getLogger(name) for name in ('urllib3.connectionpool', 'anthropic', 'openai')]
        root_level = root_logger.level
        self.addCleanup(root_logger.setLevel, root_level)
        for logger in client_loggers:
            self.addCleanup(logger.setLevel, logger.level)
            logger.setLevel(logging.DEBUG)
        with (
            mock.patch.object(lanying_logging.os, 'makedirs'),
            mock.patch.object(
                lanying_logging, 'ConcurrentTimedRotatingFileHandler')
                as file_handler_class,
            mock.patch.object(lanying_logging.logging, 'StreamHandler')
                as stream_handler_class,
            mock.patch.object(root_logger, 'addHandler'),
        ):
            lanying_logging.init_logging()

        file_handler_class.assert_called_once_with(
            filename=mock.ANY, when='midnight', interval=1, backupCount=365,
            use_gzip=True, encoding='utf-8', chmod=0o600)
        self.assertTrue(file_handler_class.call_args.kwargs['filename'].endswith('/info.log'))
        file_handler_class.return_value.setLevel.assert_called_once_with(logging.DEBUG)
        self.assertTrue(lanying_logging._ai_io.propagate)
        stream_handler_class.return_value.setLevel.assert_called_once_with(
            logging.DEBUG)
        for logger in client_loggers:
            self.assertFalse(logger.isEnabledFor(logging.DEBUG))

    def test_formatter_redacts_third_party_log_messages(self):
        formatter = lanying_logging.RedactingFormatter('%(message)s')
        record = logging.LogRecord(
            'urllib3.connectionpool', logging.DEBUG, __file__, 1,
            'POST https://example.com?client_secret=%s Authorization: Bearer token',
            ('secret-value',), None)

        formatted = formatter.format(record)

        self.assertNotIn('secret-value', formatted)
        self.assertNotIn('token', formatted)
        self.assertIn('client_secret=[REDACTED]', formatted)
        self.assertIn('Bearer [REDACTED]', formatted)


if __name__ == '__main__':
    unittest.main()
