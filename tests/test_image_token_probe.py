import base64
from io import BytesIO
import socket
import unittest
from unittest import mock

from PIL import Image
import lanying_image as image


class ImageTokenProbeTests(unittest.TestCase):
    def setUp(self):
        buffer = BytesIO()
        with Image.new('RGB', (320, 240)) as picture:
            picture.save(buffer, format='PNG')
        self.png = buffer.getvalue()
        self.pool = mock.Mock()
        self.response = mock.Mock(status=200, headers={})
        self.response.stream.return_value = iter([self.png])
        self.pool.urlopen.return_value = self.response
        pool_patch = mock.patch.object(image.lanying_webpage, '_pool', return_value=self.pool)
        self.factory = pool_patch.start()
        self.addCleanup(pool_patch.stop)
        dns_patch = mock.patch.object(image.lanying_webpage.socket, 'getaddrinfo',
                                     return_value=self.dns('93.184.215.14'))
        self.resolve = dns_patch.start()
        self.addCleanup(dns_patch.stop)

    @staticmethod
    def dns(*addresses):
        return [(socket.AF_INET6 if ':' in address else socket.AF_INET,
                 socket.SOCK_STREAM, 6, '', (address, 443)) for address in addresses]

    def test_remote_probe_stops_as_soon_as_dimensions_are_available(self):
        def chunks():
            yield self.png
            raise AssertionError('should not read the rest of the image')
        self.response.stream.return_value = chunks()
        self.assertEqual((320, 240), image.get_image_size('https://example.test/image'))
        self.response.stream.assert_called_once_with(8192, decode_content=False)
        self.response.close.assert_called_once()
        self.pool.close.assert_called_once()
        self.assertEqual(('https', 'example.test', 443, '93.184.215.14'), self.factory.call_args.args[:4])
        args, kwargs = self.pool.urlopen.call_args
        self.assertEqual(('GET', '/image'), args)
        self.assertEqual({'Host': 'example.test', 'Accept-Encoding': 'identity'}, kwargs['headers'])
        for key in ('redirect', 'retries', 'preload_content', 'decode_content'):
            self.assertFalse(kwargs[key])
        self.assertEqual(3, kwargs['timeout'].connect_timeout)
        self.assertEqual(5, kwargs['timeout'].read_timeout)

    def test_http_error_closes_response_and_keeps_existing_estimate(self):
        self.response.status = 403
        with self.assertLogs(level='WARNING') as logs:
            self.assertEqual((768, 2048), image.get_image_size('https://example.test/private-signature'))
        self.response.stream.assert_not_called()
        self.response.close.assert_called_once()
        self.pool.close.assert_called_once()
        self.assertNotIn('private-signature', ' '.join(logs.output))

    def test_connection_and_body_timeouts_are_recoverable(self):
        self.pool.urlopen.side_effect = socket.timeout
        self.assertEqual((768, 2048), image.get_image_size('https://example.test/image'))
        self.pool.close.assert_called_once()
        self.pool.urlopen.side_effect = None
        self.response.stream.side_effect = socket.timeout
        self.assertEqual((768, 2048), image.get_image_size('https://example.test/image'))
        self.response.close.assert_called_once()

    def test_probe_bounds_bytes_without_trusting_content_length(self):
        self.response.stream.return_value = iter([b'x' * 8, b'y' * 8, b'z' * 8])
        with mock.patch.object(image, 'IMAGE_PROBE_MAX_BYTES', 16):
            self.assertEqual((768, 2048), image.get_image_size('https://example.test/image'))
        self.response.close.assert_called_once()

    def test_probe_checks_elapsed_time_while_reading(self):
        with mock.patch.object(image.time, 'monotonic', side_effect=[0, 11]):
            self.assertEqual((768, 2048), image.get_image_size('https://example.test/image'))
        self.response.close.assert_called_once()

    def test_base64_probe_and_invalid_image(self):
        url = 'data:image/png;base64,' + base64.b64encode(self.png).decode('ascii')
        self.assertEqual((320, 240), image.get_image_size(url))
        self.assertEqual((768, 2048), image.get_image_size('data:image/png;base64,bm90YW5pbWFnZQ=='))
        self.factory.assert_not_called()
        self.resolve.assert_not_called()

    def test_low_detail_does_not_fetch_image(self):
        with mock.patch.object(image, 'get_image_size_with_cache') as probe:
            self.assertEqual(85, image.calculate_tokens('https://example.test/image', 'low'))
        probe.assert_not_called()

    def test_cached_dimensions_do_not_download_again(self):
        redis = mock.Mock()
        with mock.patch.object(image.lanying_redis, 'get_redis_connection', return_value=redis), \
             mock.patch.object(image.lanying_redis, 'redis_get', return_value='320,240'):
            self.assertEqual((320, 240), image.get_image_size_with_cache('https://example.test/image'))
        self.factory.assert_not_called()

    def test_internal_literal_and_invalid_targets_never_connect(self):
        urls = ['http://127.0.0.1', 'http://10.0.0.1', 'http://172.16.0.1',
                'http://192.168.0.1', 'http://169.254.169.254', 'http://100.100.100.200',
                'http://[::1]', 'http://[fc00::1]', 'http://[::ffff:127.0.0.1]',
                'http://localhost', 'http://2130706433', 'file:///etc/passwd',
                'https://example.test@127.0.0.1/image', 'https://example.test\\@127.0.0.1',
                'https://example.test:8443/image', 'https://example.test/\r\nHost:localhost']
        for url in urls:
            with self.subTest(url=url):
                self.assertEqual((768, 2048), image.get_image_size(url))
        self.factory.assert_not_called()
        self.resolve.assert_not_called()

    def test_private_and_mixed_dns_answers_never_connect(self):
        for answers in [('127.0.0.1',), ('93.184.215.14', '10.0.0.1'), ('93.184.215.14', '::1')]:
            with self.subTest(answers=answers):
                self.resolve.return_value = self.dns(*answers)
                self.assertEqual((768, 2048), image.get_image_size('https://example.test/image'))
        self.factory.assert_not_called()

    def test_checked_address_is_pinned_without_second_dns_lookup(self):
        self.resolve.side_effect = [self.dns('93.184.215.14'), self.dns('127.0.0.1')]
        self.assertEqual((320, 240), image.get_image_size('https://example.test/image'))
        self.resolve.assert_called_once()
        self.assertEqual('93.184.215.14', self.factory.call_args.args[3])
        # A later request revalidates DNS and cannot reconnect to the new private address.
        self.assertEqual((768, 2048), image.get_image_size('https://example.test/image'))
        self.factory.assert_called_once()

    def test_redirects_are_never_followed_even_to_public_hosts(self):
        for status in (301, 302, 303, 307, 308):
            for location in ('http://127.0.0.1/private', 'https://cdn.example.test/image', '/next'):
                with self.subTest(status=status, location=location):
                    self.response.status = status
                    self.response.headers = {'Location': location}
                    self.factory.reset_mock()
                    self.assertEqual((768, 2048), image.get_image_size('https://example.test/image'))
                    self.factory.assert_called_once()
                    self.assertFalse(self.pool.urlopen.call_args.kwargs['redirect'])
        self.response.stream.assert_not_called()

    def test_compressed_response_is_not_decoded(self):
        self.response.headers = {'Content-Encoding': 'gzip'}
        self.assertEqual((768, 2048), image.get_image_size('https://example.test/image'))
        self.response.stream.assert_not_called()
        self.response.close.assert_called_once()


if __name__ == '__main__':
    unittest.main()
