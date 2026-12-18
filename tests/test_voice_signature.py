import base64
import io
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory
import types
import unittest
from unittest.mock import MagicMock, patch

import lanying_message_assist as assist
import lanying_voice_signature as voice


KEY = 'LANYING_AI_VOICE_SIGNING_KEY'
MP3 = b'\xff\xf3\x84\xc4' + bytes(188)


@patch.dict(os.environ, {KEY: 'a' * 32})
class VoiceSignatureTest(unittest.TestCase):
    def test_synthesis_language(self):
        self.assertEqual('en', voice.synthesis_language('en', '使用APP'))
        self.assertEqual('zh', voice.synthesis_language('zh-TW', 'APP'))
        for text, expected in [('使用APP', 'zh'), ('使用 API。', 'zh'), ('使用SDK', 'zh'),
                               ('请打开 APP', 'zh'), ('調用API', 'zh'), ('接入SDK', 'zh'),
                               ('検索API', None), ('決済API', None), ('日本語API', None),
                               ('申請用URL', None), ('翻訳API', None), ('使用者ID', None),
                               ('こんにちは', 'ja'), ('안녕하세요', 'ko'), ('Hello', None),
                               ('See you on the app', None), ('東京', None), ('APP', None),
                               ('中文 English', None), ('日本語のAPI', None)]:
            with self.subTest(text=text):
                self.assertEqual(expected, voice.synthesis_language('auto', text))

    def test_inference_ignores_one_leading_pause_line(self):
        for prefix in ('[pause]\n', '[pause]\r\n'):
            with self.subTest(prefix=prefix):
                self.assertEqual('zh', voice.synthesis_language('auto', prefix + '使用APP'))
                self.assertEqual('ja', voice.synthesis_language('auto', prefix + 'こんにちは'))
                self.assertEqual('ko', voice.synthesis_language('auto', prefix + '안녕하세요'))
                self.assertEqual('en', voice.synthesis_language('en', prefix + '使用APP'))
                self.assertIsNone(voice.synthesis_language('auto', prefix + '検索API'))
                self.assertIsNone(voice.synthesis_language('auto', prefix * 2 + '使用APP'))
                self.assertEqual('zh', voice.synthesis_language('auto', prefix + '使用' + ' ' * 25 + 'App'))
                self.assertIsNone(voice.synthesis_language('auto', prefix + '使用' + ' ' * 26 + 'App'))
        for text in ('[pause]使用APP', '使用[pause]\nAPP', '[pause]\n'):
            self.assertIsNone(voice.synthesis_language('auto', text))

    def test_acronym_case_and_width_only_in_short_chinese_requests(self):
        for text in ('使用App', '使用app', '使用ＡＰＰ', '使用 Ａｐｐ。', '使用ａｐｐ',
                     '调用 api', '接入ＳｄＫ', '请打开 Url', '使用ＸＹＺ'):
            with self.subTest(text=text):
                self.assertEqual('zh', voice.synthesis_language('auto', text))
        for text in ('検索ＡＰＩ', '決済api', '使用Hello', '使用App Store', 'ａｐｐ', '使用' + ' ' * 26 + 'App'):
            with self.subTest(text=text):
                self.assertIsNone(voice.synthesis_language('auto', text))
        self.assertEqual('ja', voice.synthesis_language('ja', '使用Ａｐｐ'))

    def test_only_authentic_same_app_language_is_used(self):
        def verify(data, app='a', allowed=('zh-CN', 'en')):
            file = io.BytesIO(data)
            result = voice.verified_language(file, app, allowed)
            self.assertEqual(0, file.tell())
            return result

        signed = voice.sign_mp3(MP3, 'a', 'zh', 4096)
        self.assertEqual('zh', verify(signed))
        self.assertIsNone(verify(signed, 'b'))
        self.assertIsNone(verify(signed, allowed=['en']))
        for data in (MP3, signed[:45], signed[:-1], signed + b'!',
                     signed.replace(b'\x00zh', b'\x00en'),
                     signed.replace(b'lanying_version\x001', b'lanying_version\x002'),
                     signed[:-len(MP3)] + b'\xff\xf3\x84\xc4other'):
            self.assertIsNone(verify(data))
        for key in ('', 'short', 'b' * 32):
            with patch.dict(os.environ, {KEY: key}):
                self.assertIsNone(verify(signed))
                if len(key) < 32:
                    self.assertEqual(MP3, voice.sign_mp3(MP3, 'a', 'zh', 4096))
        self.assertEqual(MP3, voice.sign_mp3(MP3, 'a', 'zh', len(MP3)))

    def test_id3_preserves_frames_and_authenticates_size_and_metadata(self):
        for version in (3, 4):
            with self.subTest(version=version):
                # Original frame followed by enough padding to cross a read boundary.
                frame = b'TIT2\x00\x00\x00\x06\x00\x00\x00title'
                body = frame + bytes(65536 - len(frame))
                raw = b'ID3' + bytes([version, 0, 0, 0, 4, 0, 0]) + body + MP3
                signed = voice.sign_mp3(raw, 'a', 'zh', 100000)
                self.assertEqual(raw[:6], signed[:6])
                self.assertTrue(signed.endswith(body + MP3))
                self.assertEqual('zh', voice.verified_language(io.BytesIO(signed), 'a', ['zh-CN']))
                self.assertEqual(signed, voice.sign_mp3(signed, 'a', 'zh', 100000))
                for altered in (signed.replace(b'title', b'other'),
                                signed[:6] + b'\x7f\x7f\x7f\x7f' + signed[10:],
                                signed[:6] + b'\x80\x00\x00\x00' + signed[10:],
                                signed[:6] + b'\x00\x00\x01\x17' + signed[10:]):
                    self.assertIsNone(voice.verified_language(io.BytesIO(altered), 'a', ['zh-CN']))
                self.assertEqual(raw, voice.sign_mp3(raw, 'a', 'zh', len(raw)))
                flagged = raw[:5] + b'\x40' + raw[6:]
                self.assertEqual(flagged, voice.sign_mp3(flagged, 'a', 'zh', 100000))

    @unittest.skipUnless(shutil.which('ffmpeg') and shutil.which('ffprobe'), 'requires FFmpeg')
    def test_real_mp3_round_trip_with_auto_and_explicit_language(self):
        import lanying_config

        with TemporaryDirectory() as folder:
            path = Path(folder) / 'test.mp3'
            subprocess.run(['ffmpeg', '-v', 'error', '-f', 'lavfi', '-i', 'sine=duration=1',
                            '-metadata', 'title=original', '-metadata', 'copyright=sample',
                            '-ar', '24000', '-b:a', '128k', str(path)], check=True)
            mp3 = path.read_bytes()
            decode = ['ffmpeg', '-v', 'error', '-i', str(path), '-f', 's16le', '-']
            pcm = subprocess.check_output(decode)
            ai = MagicMock()
            ai.check_text_to_speech_quota.return_value = {'quota': 1}
            model = {'quota': 1, 'quota_count_value': 30}
            account = {'app_id': 'a', 'user_id': '16'}
            with patch.dict(sys.modules, {'services': types.SimpleNamespace(openai_service=ai)}), \
                 patch.object(lanying_config, 'get_message_assist_models', return_value={}), \
                 patch.object(assist, 'service_config', return_value={}), \
                 patch.object(assist, 'get_model', return_value=('openai', 'tts-1', model)) as get_model, \
                 patch.object(assist, 'authorize_model', return_value={}), \
                 patch.object(assist, 'audio_request', return_value=mp3) as request:
                for prefix in ('', '[pause]\n', '[pause]\r\n'):
                    text = prefix + '使用 Ａｐｐ。'
                    result = assist.execute(dict(account, tool='synthesize', text=text, language='auto'))
                    self.assertEqual(text if prefix else '[pause]\n' + text, request.call_args.kwargs['json']['input'])
                    self.assertEqual(text, ai.check_text_to_speech_quota.call_args.args[1]['input'])
                    signed = base64.b64decode(result['audio_base64'])
                    self.assertEqual('zh', voice.verified_language(io.BytesIO(signed), 'a', ['zh-CN']))
                self.assertEqual(len(signed), result['size_bytes'])
                self.assertEqual('auto', result['language'])
                path.write_bytes(signed)
                self.assertEqual(pcm, subprocess.check_output(decode))
                tags = json.loads(subprocess.check_output([
                    'ffprobe', '-v', 'error', '-show_entries', 'format_tags', '-of', 'json', str(path)
                ]))['format']['tags']
                self.assertEqual('zh', tags['lanying_language'])
                self.assertEqual('1', tags['lanying_version'])
                self.assertEqual(64, len(tags['lanying_signature']))
                self.assertEqual('original', tags['title'])
                self.assertEqual('sample', tags['copyright'])

                get_model.return_value = ('openai', 'whisper-1', model)
                request.return_value = b'{"text":"ok"}'
                for source, app, expected in [('auto', 'a', 'zh'), ('en', 'a', 'en'), ('auto', 'b', None)]:
                    assist.execute(dict(tool='transcribe', app_id=app, user_id='32',
                                        media_base64=result['audio_base64'], source_language=source))
                    self.assertEqual(expected, request.call_args.kwargs['data'].get('language'))
