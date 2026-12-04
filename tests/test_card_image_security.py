import importlib.util
from pathlib import Path
import socket
import unittest
from unittest import mock

import requests

from test_lanying_im_api import _load_lanying_im_api


def load_real_module(name, filename):
    spec = importlib.util.spec_from_file_location(name, Path(__file__).resolve().parents[1] / filename)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class CardImageSecurityTests(unittest.TestCase):
    def setUp(self):
        self.api = _load_lanying_im_api()
        self.api.lanying_utils = load_real_module('card_security_utils', 'lanying_utils.py')
        self.api.requests.RequestException = requests.RequestException
        self.config = {'lanying_admin_token': 'secret-admin-token'}
        self.source = 'https://app-s-1-3-api.maximtop.cn:443/file/download/chat?file_sign=test%2Bsign'
        self.download = 'https://storage.example.test/image?signature=secret-signature'
        self.redis = mock.Mock()
        self.api.lanying_redis.get_redis_connection = lambda: self.redis
        self.response = mock.MagicMock(status_code=302, headers={'Location': self.download})
        self.response.__enter__.return_value = self.response
        get_patch = mock.patch.object(self.api.requests, 'get', return_value=self.response)
        self.get = get_patch.start()
        self.addCleanup(get_patch.stop)
        dns_patch = mock.patch.object(self.api.lanying_webpage.socket, 'getaddrinfo',
                                     return_value=self.dns('93.184.215.14'))
        self.resolve = dns_patch.start()
        self.addCleanup(dns_patch.stop)

    @staticmethod
    def dns(*addresses):
        return [(socket.AF_INET6 if ':' in address else socket.AF_INET,
                 socket.SOCK_STREAM, 6, '', (address, 443)) for address in addresses]

    def resolve_image(self, url=None):
        return self.api.get_card_image_download_url(self.config, 'app', '100', url or self.source)

    def test_signed_attachment_uses_fixed_api_and_does_not_forward_input_parameters(self):
        result = self.resolve_image(self.source + '&source=untrusted&format=evil&image_type=2')
        self.assertEqual(self.download, result)
        self.get.assert_called_once_with(
            'https://api.example.com/file/download/chat?file_sign=test%2Bsign',
            headers={'app_id': 'app', 'access-token': 'secret-admin-token', 'user_id': '100'},
            params={'image_type': '1'}, allow_redirects=False, timeout=(3, 5))
        self.response.__exit__.assert_called_once()
        self.redis.setex.assert_called_once()
        # Neither the message-supplied host nor the returned URL is fetched here.
        self.assertNotIn('app-s-1-3-api', self.get.call_args.args[0])
        self.assertEqual('storage.example.test', self.resolve.call_args.args[0])

    def test_public_images_and_lookalike_hosts_do_not_use_im_credentials_or_cache(self):
        for url in (
                'http://cdn.example.test/image.png',
                'https://storage.example.test/image?signature=keep%2Bthis',
                'https://app-s-1-3-api.maximtop.cn.evil.test/file/download/chat?file_sign=x',
                'https://api.example.com.evil.test/file/download/chat?file_sign=x',
                'https://api.example.com/file/download/avatar?file_sign=x',
                'https://api.example.com/file/download/chat/../../user/profile?file_sign=x'):
            with self.subTest(url=url):
                self.assertEqual(url, self.resolve_image(url))
        self.get.assert_not_called()
        self.assertEqual(6, self.resolve.call_count)
        self.assertEqual([], self.redis.mock_calls)

    def test_invalid_urls_and_malformed_im_attachments_are_rejected(self):
        for url in (
                'http://127.0.0.1/image', 'http://169.254.169.254/image',
                'http://[::1]/image', 'http://2130706433/image', 'file:///etc/passwd',
                'http://10.0.0.1/image', 'http://192.168.0.1/image', 'http://100.100.100.200/image',
                'http://[fc00::1]/image', 'http://[::ffff:127.0.0.1]/image',
                'https://api.example.com@127.0.0.1/file/download/chat?file_sign=x',
                'https://user:pass@api.example.com/file/download/chat?file_sign=x',
                'https://api.example.com:8443/file/download/chat?file_sign=x',
                'https://api.example.com\\@127.0.0.1/file/download/chat?file_sign=x',
                'https://api.example.com/\r\nfile/download/chat?file_sign=x',
                'https://api.example.com/file/download/chat#file_sign=x',
                'https://api.example.com/file/download/chat?file_sign=x&file_sign=y',
                'https://api.example.com/file/download/chat?file_sign='):
            with self.subTest(url=url):
                self.assertIsNone(self.resolve_image(url))
        self.get.assert_not_called()
        self.resolve.assert_not_called()
        self.redis.setex.assert_not_called()

    def test_public_image_private_or_mixed_dns_is_rejected(self):
        for answers in [('127.0.0.1',), ('169.254.169.254',),
                        ('93.184.215.14', '10.0.0.1'), ('93.184.215.14', '::1')]:
            with self.subTest(answers=answers):
                self.resolve.return_value = self.dns(*answers)
                self.assertIsNone(self.resolve_image('https://cdn.example.test/image'))
        self.get.assert_not_called()
        self.redis.setex.assert_not_called()

    def test_public_image_dns_failure_preserves_failure_contract(self):
        self.resolve.side_effect = socket.gaierror('offline DNS failure')
        self.assertIsNone(self.resolve_image('https://cdn.example.test/image'))
        self.get.assert_not_called()

    def test_public_image_dns_change_before_probe_never_connects_to_private_ip(self):
        images = load_real_module('public_card_security_image', 'lanying_image.py')
        url = 'https://cdn.example.test/image'
        self.assertEqual(url, self.resolve_image(url))
        self.resolve.return_value = self.dns('127.0.0.1')
        with mock.patch.object(images.lanying_webpage, '_pool') as connect:
            self.assertEqual((768, 2048), images.get_image_size(url))
        connect.assert_not_called()
        self.get.assert_not_called()

    def test_configured_private_api_remains_a_trusted_fixed_destination(self):
        self.api.lanying_config.get_lanying_api_endpoint = lambda _app: 'http://im-api.internal:8080'
        self.assertEqual(self.download, self.resolve_image())
        self.assertEqual('http://im-api.internal:8080/file/download/chat?file_sign=test%2Bsign',
                         self.get.call_args.args[0])

    def test_failed_resolution_never_returns_raw_url_or_follows_redirect(self):
        for status in (200, 301, 307, 400, 403, 500):
            with self.subTest(status=status):
                self.response.status_code = status
                self.assertIsNone(self.resolve_image())
        self.resolve.assert_not_called()
        self.redis.setex.assert_not_called()
        self.assertTrue(all(call.kwargs['allow_redirects'] is False for call in self.get.call_args_list))

    def test_private_or_malformed_redirect_is_not_exposed_to_model_or_cache(self):
        for location in (None, '', '/relative', 'file:///etc/passwd',
                         'http://127.0.0.1/image', 'http://169.254.169.254/image',
                         'http://[::1]/image', 'http://[::ffff:127.0.0.1]/image',
                         'https://storage.example.test@127.0.0.1/image'):
            with self.subTest(location=location):
                self.response.headers = {'Location': location}
                self.assertIsNone(self.resolve_image())
        self.redis.setex.assert_not_called()
        self.resolve.assert_not_called()

    def test_private_dns_and_mixed_dns_redirect_is_rejected(self):
        for answers in [('10.0.0.1',), ('93.184.215.14', '192.168.0.1'),
                        ('93.184.215.14', '::1')]:
            with self.subTest(answers=answers):
                self.resolve.return_value = self.dns(*answers)
                self.assertIsNone(self.resolve_image())
        self.redis.setex.assert_not_called()

    def test_cache_hits_are_revalidated_including_dns_changes(self):
        for cached in ('http://127.0.0.1/image', self.download):
            with self.subTest(cached=cached):
                self.api.lanying_redis.redis_get = lambda *_args: cached
                self.resolve.return_value = self.dns('10.0.0.1')
                self.assertIsNone(self.resolve_image())
        self.resolve.return_value = self.dns('93.184.215.14')
        self.assertEqual(self.download, self.resolve_image())
        self.get.assert_not_called()
        self.redis.setex.assert_not_called()

    def test_legacy_raw_url_cache_entry_is_resolved_again(self):
        self.api.lanying_redis.redis_get = lambda *_args: (
            'https://api.example.com/file/download/chat?file_sign=test%2Bsign')
        self.assertEqual(self.download, self.resolve_image())
        self.get.assert_called_once()
        self.redis.setex.assert_called_once()

    def test_transport_error_does_not_leak_signed_url_or_token(self):
        self.get.side_effect = requests.Timeout(self.source + ' secret-admin-token')
        with self.assertLogs(level='WARNING') as logs:
            self.assertIsNone(self.resolve_image())
        self.assertNotIn('file_sign', ' '.join(logs.output))
        self.assertNotIn('secret-admin-token', ' '.join(logs.output))
        self.redis.setex.assert_not_called()


if __name__ == '__main__':
    unittest.main()
