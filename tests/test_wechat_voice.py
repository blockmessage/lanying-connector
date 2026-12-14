import importlib.util
import json
import pathlib
import sys
import unittest
from unittest import mock


class WechatVoiceTests(unittest.TestCase):
    def setUp(self):
        dependencies = {name: mock.Mock() for name in (
            'requests', 'lanying_wechat_chatbot', 'lanying_chatbot', 'lanying_redis',
            'lanying_config', 'lanying_message', 'lanying_im_api', 'lanying_file_storage',
            'lanying_async', 'lanying_utils', 'lanying_user_router', 'lanying_audio',
            'lanying_openclaw')}
        path = pathlib.Path(__file__).resolve().parents[1] / 'services' / 'wechat_service.py'
        spec = importlib.util.spec_from_file_location('wechat_voice_test', path)
        self.service = importlib.util.module_from_spec(spec)
        with mock.patch.dict(sys.modules, dependencies):
            spec.loader.exec_module(self.service)

        self.service.lanying_wechat_chatbot.get_api_server.return_value = 'https://wechat.invalid'
        self.service.requests.post.return_value.json.return_value = {
            'code': '1000', 'data': {'url': 'https://wechat.invalid/voice.silk'}}
        self.data = {
            'wId': 'instance', 'msgId': 171698219, 'newMsgId': 7924283184089607043,
            'fromUser': 'sender', 'length': 1853, 'bufId': 'callback-buffer',
            'content': '<msg><voicemsg length="2982" bufid="xml-buffer"/></msg>',
        }

    def test_download_uses_server_id_and_voice_xml_fields(self):
        self.service.download_wechat_audio({}, 'app', self.data)

        request = self.service.requests.post.call_args
        self.assertEqual(request.args, ('https://wechat.invalid/getMsgVoice',))
        self.assertEqual(json.loads(request.kwargs['data']), {
            'wId': 'instance', 'msgId': 7924283184089607043, 'fromUser': 'sender',
            'length': 2982, 'bufId': 'xml-buffer',
        })

    def test_missing_xml_fields_use_callback_fields(self):
        for content in ('', '<msg><voicemsg length="invalid"/></msg>', '<msg>'):
            with self.subTest(content=content):
                self.service.download_wechat_audio({}, 'app', dict(self.data, content=content))

                request = json.loads(self.service.requests.post.call_args.kwargs['data'])
                self.assertEqual(request['length'], 1853)
                self.assertEqual(request['bufId'], 'callback-buffer')

    def test_send_private_and_group_voice_only_with_uploaded_url(self):
        im = self.service.lanying_im_api
        cases = (
            ('60004', self.service.transform_wechat_msg_to_im_chat_msg, (), 1),
            ('80004', self.service.transform_wechat_msg_to_im_groupchat_msg, ({},), 2),
        )
        uploads = (
            {'result': 'error', 'message': 'fail to upload'},
            {'result': 'ok', 'url': ''},
            {'result': 'ok', 'url': 'https://im.invalid/voice.mp3'},
        )
        for event_type, transform, extra_args, target_type in cases:
            for upload in uploads:
                with self.subTest(event_type=event_type, upload=upload):
                    im.reset_mock()
                    im.upload_chat_file.return_value = upload
                    parsed = self.service.parse_wechat_message(event_type, self.data)
                    with mock.patch.object(self.service.os.path, 'getsize', return_value=64):
                        transform({}, 'app', self.data, {'from': 1, 'to': 2}, parsed, {}, *extra_args)

                    im.upload_chat_file.assert_called_once()
                    if upload.get('url'):
                        im.send_message_async.assert_called_once()
                        args = im.send_message_async.call_args.args
                        self.assertEqual(args[4:6], (target_type, 2))
                        self.assertEqual(args[-1]['attachment']['url'], upload['url'])
                    else:
                        im.send_message_async.assert_not_called()
