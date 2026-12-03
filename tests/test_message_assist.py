import base64
import io
import json
import logging
import sys
import types
import unittest
from unittest.mock import patch, MagicMock

import lanying_message_assist as assist


class MessageAssistTest(unittest.TestCase):
    def test_language_configuration_is_available_without_active_product_or_model(self):
        with patch.object(assist, 'service_config', side_effect=AssertionError('must not check product')), \
             patch.object(assist, 'get_model', side_effect=AssertionError('must not invoke model')):
            result = assist.execute({'scene': 'languages', 'app_id': 'app', 'user_id': '16'})
        self.assertEqual(assist.LANGUAGES, result['languages'])


    def test_no_prompt_identity_in_shared_translation_but_reply_has_user(self):
        data = {'scene': 'translate', 'text': 'hi', 'target_language': 'en'}
        self.assertEqual(assist.prompt(data, '16'), assist.prompt(data, '32'))
        data['scene'] = 'reply'
        self.assertNotEqual(assist.prompt(data, '16'), assist.prompt(data, '32'))

    def test_summary_rejects_fabricated_message_references(self):
        data = {'scene': 'summarize_unread', 'messages': [{'message_id': '1'}]}
        response = {'reply': json.dumps({'summary': 's', 'key_points': [], 'todos': [{'text': 't', 'message_ids': ['2']}]})}
        with self.assertRaises(assist.AssistError) as e:
            assist.parse_result(response, data)
        self.assertEqual(10027, e.exception.code)

    def test_existing_vendor_reply_shape_and_unknown_source_language(self):
        result = assist.parse_result({'reply': '{"text":"hello","source_language":null}'},
                                     {'scene': 'translate', 'target_language': 'en'})
        self.assertEqual('hello', result['text'])
        self.assertIsNone(result['source_language'])

    def test_quota_errors_are_not_authentication_errors(self):
        for reason, expected in [('no_quota', 10027), ('quota_not_enough', 10027), ('service_is_expired', 11027)]:
            with self.assertRaises(assist.AssistError) as e:
                assist.check_result({'result': 'error', 'code': reason})
            self.assertEqual(expected, e.exception.code)

    def test_image_verified_and_svg_rejected(self):
        from PIL import Image
        out = io.BytesIO(); Image.new('RGB', (4, 4)).save(out, format='PNG')
        raw, mime = assist.decode_media({'media_base64': base64.b64encode(out.getvalue()).decode()}, 'image')
        self.assertEqual('image/png', mime)
        with self.assertRaises(assist.AssistError) as e:
            assist.decode_media({'media_base64': base64.b64encode(b'<svg></svg>').decode()}, 'image')
        self.assertEqual(10026, e.exception.code)

    def test_audio_parser_cannot_open_external_protocols(self):
        with patch.object(assist.subprocess, 'run') as run:
            run.return_value.stdout = b'{"format":{"duration":"5"},"streams":[{"codec_type":"audio"}]}'
            self.assertEqual(5, assist.audio_duration('/tmp/input.audio'))
            args = run.call_args[0][0]
            self.assertEqual('file,pipe', args[args.index('-protocol_whitelist') + 1])
            self.assertNotIn('hls', args[args.index('-format_whitelist') + 1])
            self.assertEqual(10, run.call_args[1]['timeout'])

    def test_model_success_statistics_called_once_and_no_tools_enabled(self):
        ai = types.ModuleType('services.openai_service')
        ai.check_message_deduct_failed = lambda *a: {'result': 'ok'}
        ai.check_message_limit = lambda *a: {'result': 'ok'}
        ai.get_preset_auth_info = lambda *a: {'api_key': 'test'}
        ai.add_message_statistic = MagicMock()
        vendor = types.ModuleType('lanying_vendor')
        vendor.get_chat_model_config = lambda *a: {'vendor': 'test', 'type': 'chat', 'quota': 1, 'api_key_type': 'self'}
        vendor.get_speech_to_text_model_config = vendor.get_text_to_speech_model_config = vendor.get_chat_model_config
        vendor.prepare_chat = MagicMock(side_effect=lambda app, v, auth, preset: {'auth_info': auth})
        vendor.chat = MagicMock(return_value={'result': 'ok', 'reply': '{"text":"hello","source_language":null}', 'usage': {'total_tokens': 4}})
        package = types.ModuleType('services'); package.openai_service = ai
        with patch.dict(sys.modules, {'services': package, 'services.openai_service': ai, 'lanying_vendor': vendor}), \
             patch.object(assist, 'service_config', return_value={'app_id': 'app', 'product_id': 1}):
            result = assist.execute({'app_id': 'app', 'user_id': '16', 'scene': 'translate', 'text': '你好', 'target_language': 'en',
                                     'call_id': 'call-1', 'usage_context': {'source': 'app', 'request_id': 'request-1', 'request_scene': 'transcribe', 'convid': '32', 'message_id': '99'}})
        self.assertEqual('hello', result['text'])
        ai.add_message_statistic.assert_called_once()
        self.assertEqual({'feature': 'message_assist', 'scene': 'translate', 'user_id': '16',
                          'call_id': 'call-1', 'source': 'app', 'request_id': 'request-1',
                          'request_scene': 'transcribe', 'convid': '32', 'message_id': '99'},
                         ai.add_message_statistic.call_args.kwargs['usage_metadata'])
        self.assertNotIn('call-1', json.dumps(vendor.chat.call_args[0][3]))
        auth = vendor.prepare_chat.call_args[0][2]
        self.assertTrue(auth['single_attempt'])
        self.assertGreater(auth['request_timeout_seconds'], 59)
        self.assertLessEqual(auth['request_timeout_seconds'], 60)
        preset = vendor.chat.call_args[0][3]
        self.assertNotIn('tools', preset)
        self.assertFalse(preset['stream'])

    def test_usage_metadata_does_not_copy_content_or_credentials(self):
        metadata = assist.usage_metadata({'user_id': '16', 'scene': 'translate', 'text': 'private',
            'usage_context': {'source': 'push', 'request_id': 'r', 'text': 'private', 'url': 'signed-url', 'access_token': 'secret'}})
        self.assertEqual({'feature', 'scene', 'user_id', 'call_id', 'source', 'request_id'}, set(metadata))
        self.assertEqual('push', metadata['source'])
        self.assertTrue(metadata['call_id'])

class MessageAssistLoggingTest(unittest.TestCase):
    def setUp(self):
        from lanying_logging import RedactingFormatter
        self.output = io.StringIO()
        handler = logging.StreamHandler(self.output)
        handler.setFormatter(RedactingFormatter('%(message)s'))
        root = logging.getLogger()
        self.addCleanup(root.setLevel, root.level)
        root.setLevel(logging.INFO)
        for name, value in [('handlers', [handler])]:
            setting = patch.object(root, name, value)
            setting.start(); self.addCleanup(setting.stop)

    def test_actual_openai_adapter_does_not_log_image_prompt_or_result(self):
        from PIL import Image
        import lanying_vendor_openai as openai
        image = io.BytesIO(); Image.new('RGB', (4, 4)).save(image, format='PNG')
        media = base64.b64encode(image.getvalue()).decode()
        ai = types.ModuleType('services.openai_service'); ai.add_message_statistic = MagicMock()
        package = types.ModuleType('services'); package.openai_service = ai
        vendor = types.ModuleType('lanying_vendor')
        model = {'vendor': 'openai', 'model': 'gpt-4o-mini', 'type': 'chat', 'max_output_tokens': 4096}
        def prepare(app, v, auth, preset):
            result = openai.prepare_chat(auth, preset); result['auth_info'] = auth; return result
        vendor.prepare_chat = prepare
        vendor.chat = lambda app, v, prepared, preset: openai.chat(prepared, preset, model)
        result = {'choices': [{'message': {'content': '{"text":"private-model-result"}'}}], 'usage': {'total_tokens': 4}}
        response = MagicMock(status_code=200, text=json.dumps(result)); response.json.return_value = result
        with patch.dict(sys.modules, {'services': package, 'services.openai_service': ai, 'lanying_vendor': vendor}), \
             patch.object(assist, 'service_config', return_value={'product_id': 1}), \
             patch.object(assist, 'get_model', return_value=('openai', 'gpt-4o-mini', model)), \
             patch.object(assist, 'authorize_model', return_value={'api_key': 'private-key', 'single_attempt': True}), \
             patch.object(openai, 'get_api_base_and_headers', return_value=('https://unused.example/v1', {})), \
             patch.object(openai.requests, 'request', return_value=response) as sent:
            value = assist.execute({'app_id': 'app', 'user_id': '16', 'scene': 'analyze_image',
                                    'target_language': 'en', 'media_base64': media, 'instruction': 'private-instruction'})
        self.assertEqual('private-model-result', value['text'])
        sent.assert_called_once(); ai.add_message_statistic.assert_called_once()
        # The model still receives the full image; only logs omit it.
        self.assertIn(media, json.dumps(sent.call_args.kwargs['json']))
        logs = self.output.getvalue()
        self.assertNotIn(media, logs); self.assertNotIn('private-', logs)
        self.assertIn('model request content omitted', logs)
        logging.info('outside-message-assist')
        self.assertIn('outside-message-assist', self.output.getvalue())

    def test_error_trace_is_omitted_and_context_restored(self):
        package = types.ModuleType('services'); package.openai_service = types.ModuleType('services.openai_service')
        def failure(app):
            try:
                raise RuntimeError('private-upstream-error')
            except RuntimeError:
                logging.exception('private-error-body')
                raise
        with patch.dict(sys.modules, {'services': package, 'services.openai_service': package.openai_service,
                                     'lanying_vendor': types.ModuleType('lanying_vendor')}), \
             patch.object(assist, 'service_config', side_effect=failure):
            with self.assertRaises(RuntimeError):
                assist.execute({'scene': 'translate', 'app_id': 'app', 'user_id': '16'})
        self.assertNotIn('private-', self.output.getvalue())
        self.assertIn('model request content omitted', self.output.getvalue())
        logging.info('after-failed-assist')
        self.assertIn('after-failed-assist', self.output.getvalue())


class RealAudioDecodeTest(unittest.TestCase):
    def test_generated_wav_is_read_without_network(self):
        import os
        import shutil
        import tempfile
        import wave
        if not shutil.which('ffprobe'):
            self.skipTest('ffprobe not installed')
        with tempfile.TemporaryDirectory() as folder:
            path = os.path.join(folder, 'audio.wav')
            with wave.open(path, 'wb') as wav:
                wav.setnchannels(1); wav.setsampwidth(2); wav.setframerate(16000)
                wav.writeframes(b'\0\0' * 16000)
            self.assertAlmostEqual(1.0, assist.audio_duration(path), places=2)

    def test_playlist_cannot_trigger_remote_fetch(self):
        import os
        import shutil
        import tempfile
        if not shutil.which('ffprobe'):
            self.skipTest('ffprobe not installed')
        with tempfile.TemporaryDirectory() as folder:
            path = os.path.join(folder, 'audio.m3u8')
            with open(path, 'w') as f:
                f.write('#EXTM3U\n#EXT-X-VERSION:3\n#EXTINF:3,\nhttp://127.0.0.1:1/should-not-open.ts\n')
            with self.assertRaises(assist.AssistError) as error:
                assist.audio_duration(path)
            self.assertEqual(10026, error.exception.code)


if __name__ == '__main__':
    unittest.main()
