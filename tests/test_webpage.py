import copy
import importlib.util
import io
import json
import os
import re
from pathlib import Path
import socket
import ssl
import sys
import tempfile
import types
import threading
import time
import unittest
from unittest import mock
from datetime import datetime, timedelta, timezone

import urllib3
import lanying_webpage as webpage


def dns(*addresses):
    return [(socket.AF_INET6 if ':' in address else socket.AF_INET,
             socket.SOCK_STREAM, 6, '', (address, 443)) for address in addresses]


def response(body=b'<html><title>Example</title><main>Hello world</main></html>',
             status=200, headers=None):
    return urllib3.response.HTTPResponse(
        body=io.BytesIO(body), status=status,
        headers=headers or {'Content-Type': 'text/html; charset=utf-8'},
        preload_content=False)


class WebpageTests(unittest.TestCase):
    def setUp(self):
        resolver = mock.patch.object(webpage.socket, 'getaddrinfo', return_value=dns('93.184.215.14'))
        self.resolve = resolver.start()
        self.addCleanup(resolver.stop)

    def read(self, replies, url='https://example.com/'):
        pools = [mock.Mock() for _ in replies]
        for pool, reply in zip(pools, replies):
            pool.urlopen.return_value = reply
        with mock.patch.object(webpage, '_pool', side_effect=pools) as factory:
            result = webpage.read_webpage(url)
        for pool in pools[:factory.call_count]:
            pool.close.assert_called_once()
        return result, factory, pools

    def test_blocks_non_public_literals_without_connecting(self):
        blocked = ['127.0.0.1', '0.0.0.0', '10.1.2.3', '172.16.0.1', '192.168.0.1',
                   '169.254.169.254', '100.100.100.200', '168.63.129.16', '192.0.0.192',
                   '192.88.99.1', '198.18.0.1', '224.0.0.1', '255.255.255.255',
                   '[::]', '[::1]', '[fc00::1]', '[fe80::1]', '[ff02::1]',
                   '[::ffff:127.0.0.1]', '[::ffff:8.8.8.8]', '[64:ff9b::7f00:1]',
                   '[64:ff9b:1::1]', '[2002:7f00:1::]', '[2001::1]', '[2001:db8::1]', '[3fff::1]']
        with mock.patch.object(webpage, '_pool') as pool:
            for host in blocked:
                with self.subTest(host=host):
                    self.assertEqual('blocked_address', webpage.read_webpage('http://' + host)['code'])
            pool.assert_not_called()
        self.resolve.assert_not_called()

    def test_invalid_urls_never_resolve_or_connect(self):
        urls = [None, 1, {}, '', 'file:///etc/passwd', 'gopher://example.com',
                'ftp://example.com', 'http://user:pass@example.com', 'http://@example.com',
                'https://example.com:80', 'http://example.com:8080', 'http://localhost',
                'http://[fe80::1%25eth0]', 'http://%31%32%37.0.0.1', 'https://[broken',
                'https://example.com\\@127.0.0.1', ' https://example.com',
                'http://example.com/\r\nHost: localhost', 'https://example.com/' + 'x' * 4096]
        with mock.patch.object(webpage, '_pool') as pool:
            for url in urls:
                with self.subTest(url=url):
                    self.assertEqual('invalid_url', webpage.read_webpage(url)['code'])
            pool.assert_not_called()
        self.resolve.assert_not_called()

    def test_dns_aliases_mixed_answers_and_obscure_ip_notations_are_blocked(self):
        for host in ['2130706433', '127.1', '0177.0.0.1', '0x7f000001', 'internal.example.com']:
            self.resolve.return_value = dns('127.0.0.1')
            with mock.patch.object(webpage, '_pool') as pool:
                self.assertEqual('error', webpage.read_webpage('https://' + host)['result'])
                pool.assert_not_called()
        for answers in [[], dns('93.184.215.14', '10.0.0.1'), dns('93.184.215.14', '::1')]:
            self.resolve.return_value = answers
            with mock.patch.object(webpage, '_pool') as pool:
                self.assertEqual('blocked_address', webpage.read_webpage('https://example.com')['code'])
                pool.assert_not_called()

    def test_every_redirect_is_validated_before_connection(self):
        for location in ['http://127.0.0.1', '//169.254.169.254/latest/meta-data',
                         'https://[::1]', 'file:///etc/passwd', 'https://example.com:8443',
                         'http://user:password@example.com', 'http://10.0.0.1',
                         'http://[broken', '\nhttp://127.0.0.1', 'http://example.com\\@127.0.0.1']:
            with self.subTest(location=location):
                result, factory, _ = self.read([response(status=302, headers={'Location': location})])
                self.assertEqual('error', result['result'])
                self.assertEqual(1, factory.call_count)

    def test_redirect_hostname_with_private_dns_is_blocked(self):
        self.resolve.side_effect = [dns('93.184.215.14'), dns('10.0.0.1')]
        result, factory, _ = self.read([response(status=307, headers={'Location': 'https://other.example.com/'})])
        self.assertEqual('blocked_address', result['code'])
        self.assertEqual(1, factory.call_count)

    def test_same_hostname_redirect_rebinding_is_blocked(self):
        self.resolve.side_effect = [dns('93.184.215.14'), dns('127.0.0.1')]
        result, factory, _ = self.read([response(status=302, headers={'Location': '/next'})])
        self.assertEqual('blocked_address', result['code'])
        self.assertEqual(1, factory.call_count)

    def test_public_redirect_returns_final_source_and_does_not_forward_cookies(self):
        result, factory, pools = self.read([
            response(status=301, headers={'Location': '/next', 'Set-Cookie': 'secret=value'}), response()])
        self.assertEqual('https://example.com/next', result['url'])
        self.assertEqual('Hello world', result['content'])
        self.assertEqual(2, factory.call_count)
        for pool in pools:
            kwargs = pool.urlopen.call_args.kwargs
            self.assertFalse(kwargs['redirect'])
            self.assertFalse(kwargs['retries'])
            self.assertNotIn('Cookie', kwargs['headers'])
            self.assertNotIn('Authorization', kwargs['headers'])

    def test_redirect_loop_is_bounded(self):
        result, factory, _ = self.read([
            response(status=302, headers={'Location': '/'}) for _ in range(webpage.MAX_REDIRECTS + 1)])
        self.assertEqual('redirect_limit', result['code'])
        self.assertEqual(4, factory.call_count)

    def test_redirects_share_the_original_deadline(self):
        with mock.patch.object(webpage.time, 'monotonic', side_effect=[100, 101, 110, 111, 112] + [113] * 20):
            result, factory, _ = self.read([
                response(status=302, headers={'Location': '/next'}), response()])
        self.assertEqual('ok', result['result'])
        self.assertEqual([125, 125], [call.args[-1] for call in factory.call_args_list])

    def test_extracts_text_without_scripts_subresources_or_meta_redirects(self):
        html = b'''<html><title>Title</title><meta http-equiv="refresh" content="0;url=http://127.0.0.1">
          <body><nav>Menu</nav><main><h1>Heading</h1><p>Facts &amp; details</p>
          <script>secret_script()</script><style>.secret{}</style>
          <iframe src="http://169.254.169.254">secret iframe</iframe>
          <img src="http://10.0.0.1"><a href="http://127.0.0.1">Link text</a></main></body></html>'''
        result, factory, _ = self.read([response(html)])
        self.assertEqual('Title', result['title'])
        self.assertEqual('# Heading\n\nFacts & details\n\n[Link text](http://127.0.0.1)',
                         re.sub(r'\n{3,}', '\n\n', result['content']))
        self.assertTrue(result['content_is_untrusted'])
        self.assertFalse(result['truncated'])
        self.assertEqual(1, factory.call_count)

    def test_markdown_preserves_structure_and_json_contract(self):
        html = b'''<main><h1>Heading</h1><h2>Details</h2><ul><li>First<ul><li>Nested</li></ul></li>
        <li>Second</li></ul><ol start="3"><li>Third</li><li>Fourth</li></ol>
        <table><caption>Comparison</caption><thead><tr><th>Name</th><th>Value</th></tr></thead><tbody>
        <tr><td>A | B</td><td><a href="/docs">Docs</a><br>More</td></tr></tbody></table></main>'''
        result, _, _ = self.read([response(html)])
        self.assertEqual({'result', 'url', 'title', 'content', 'truncated', 'content_is_untrusted'}, set(result))
        text = result['content']
        for expected in ('# Heading', '## Details', '- First\n  - Nested', '- Second',
                         '3. Third', '4. Fourth', 'Comparison\n\n| Name | Value |', '| --- | --- |',
                         r'| A \| B | [Docs](https://example.com/docs) More |'):
            self.assertIn(expected, text)
        self.assertTrue(result['content_is_untrusted'])

    def test_external_tag_names_cannot_dispatch_converter_helpers_or_large_headings(self):
        original = webpage.MarkdownConverter.convert_hn

        def bounded_heading(converter, level, *args):
            # Fail safely if dispatch regresses, before allocating a huge heading.
            self.assertIn(level, range(1, 7))
            return original(converter, level, *args)

        tags = ('h0', 'h7', 'h1000000000', 'h99999999999999999999',
                'h1suffix', 'hn', 'soup', 'list', 'custom-element')
        with mock.patch.object(webpage.MarkdownConverter, 'convert_hn', bounded_heading):
            for tag in tags:
                with self.subTest(tag=tag):
                    reply = response(f'<main><{tag}>Text<strong> remains</strong></{tag}></main>'.encode())
                    result, factory, _ = self.read([reply])
                    self.assertEqual('Text **remains**', result['content'])
                    self.assertFalse(result['truncated'])
                    self.assertTrue(result['content_is_untrusted'])
                    self.assertTrue(reply.closed)
                    self.assertEqual(1, factory.call_count)
            for level in range(1, 7):
                with self.subTest(level=level):
                    result, _, _ = self.read([response(f'<h{level}>Title</h{level}>'.encode())])
                    self.assertEqual('#' * level + ' Title', result['content'])

    def test_punctuation_cannot_turn_links_into_markdown_images(self):
        cases = (
            ('!<a href="/image">Logo</a>', r'\![Logo](https://example.com/image)'),
            ('<span>!</span><a href="/image">Logo</a>', r'\![Logo](https://example.com/image)'),
            ('<img alt="!"><a href="/image">Logo</a>', r'\![Logo](https://example.com/image)'),
            ('&#33;<a href="http://127.0.0.1/image">Logo</a>', r'\![Logo](http://127.0.0.1/image)'),
            ('\\!<a href="/image">Logo</a>', r'\\\![Logo](https://example.com/image)'),
        )
        for html, expected in cases:
            with self.subTest(html=html):
                result, factory, _ = self.read([response(('<main>' + html + '</main>').encode())])
                self.assertEqual(expected, result['content'])
                self.assertEqual(1, factory.call_count)

    def test_block_containers_keep_text_boundaries_and_inline_text(self):
        for tag in ('div', 'section', 'article', 'aside', 'address', 'figure', 'figcaption', 'details', 'summary'):
            with self.subTest(tag=tag):
                html = f'<main><{tag}>Price: <span>10</span></{tag}><{tag}>Stock: 20</{tag}></main>'
                result, _, _ = self.read([response(html.encode())])
                self.assertEqual(['Price: 10', 'Stock: 20'],
                                 [line for line in result['content'].splitlines() if line.strip()])
        result, _, _ = self.read([response(b'<main><dl><dt>Price</dt><dd>10</dd><dt>Stock</dt><dd>20</dd></dl></main>')])
        self.assertEqual(['Price', '10', 'Stock', '20'],
                         [line for line in result['content'].splitlines() if line.strip()])
        result, _, _ = self.read([response(b'<main><table><tr><td><div>First</div><div>Second</div></td></tr></table></main>')])
        self.assertIn('| First Second |', result['content'])

    def test_card_links_keep_inline_labels_and_surrounding_block_boundaries(self):
        cases = (
            ('<div>Docs</div><div>Read more</div>', 'Docs Read more'),
            ('<section><p>Docs</p><p>Read more</p></section>', 'Docs Read more'),
            ('Docs<br>Read more', 'Docs Read more'),
            ('<div><strong>Docs</strong></div><div><em>Read more</em></div>', '**Docs** *Read more*'),
            ('<div>Docs [guide]!</div><div>Read more</div>', r'Docs \[guide\]\! Read more'),
        )
        for contents, label in cases:
            with self.subTest(contents=contents):
                html = ('<main><div>Before</div><a href="/docs">' + contents
                        + '</a><div>After</div></main>')
                result, factory, _ = self.read([response(html.encode())])
                self.assertEqual('Before\n\n[' + label + '](https://example.com/docs)\n\nAfter',
                                 result['content'])
                self.assertTrue(result['content_is_untrusted'])
                self.assertFalse(result['truncated'])
                self.assertEqual(1, factory.call_count)

    def test_link_code_preserves_whitespace_inside_inline_spans(self):
        cases = (
            ('print("a  b")', '` print("a  b") `'),
            ('a\t\tb', '` a\t\tb `'),
            ('  a  b  ', '`   a  b   `'),
            ('a`  b', '`` a`  b ``'),
        )
        for code, markdown in cases:
            for card in (False, True):
                with self.subTest(code=code, card=card):
                    contents = '<code>' + code + '</code>'
                    label = markdown
                    if card:
                        contents = '<div>' + contents + '</div><p>Read more</p>'
                        label += ' Read more'
                    html = '<main><a href="/docs">' + contents + '</a></main>'
                    result, factory, _ = self.read([response(html.encode())])
                    self.assertEqual('[' + label + '](https://example.com/docs)', result['content'])
                    self.assertTrue(result['content_is_untrusted'])
                    self.assertEqual(1, factory.call_count)

    def test_unsafe_card_links_keep_text_without_creating_links(self):
        for href in ('javascript:void(0)', 'data:text/html,content', 'file:///etc/passwd'):
            with self.subTest(href=href):
                html = f'<main><a href="{href}"><div>Docs</div><div>Read more</div></a></main>'
                result, factory, _ = self.read([response(html.encode())])
                self.assertEqual(['Docs', 'Read more'],
                                 [line for line in result['content'].splitlines() if line.strip()])
                self.assertNotIn(href, result['content'])
                self.assertEqual(1, factory.call_count)

    def test_list_paragraphs_and_nested_lists_remain_in_their_items(self):
        html = b'<main><ul><li><p>First</p><p>More</p><ul><li>Nested</li></ul><p>After</p></li><li>Second</li></ul></main>'
        result, _, _ = self.read([response(html)])
        self.assertEqual('- First\n\n  More\n\n\n  - Nested\n\n  After\n- Second', result['content'])

    def test_ordered_list_continuations_follow_marker_width(self):
        html = b'<main><ol start="9"><li><p>Nine</p><p>More nine</p></li><li><p>Ten</p><p>More ten</p><ul><li>Nested</li></ul></li></ol></main>'
        result, _, _ = self.read([response(html)])
        self.assertEqual('9. Nine\n\n   More nine\n10. Ten\n\n    More ten\n\n\n    - Nested', result['content'])

    def test_list_code_and_blockquotes_keep_continuation_indentation(self):
        html = b'<main><ul><li>First<pre><code>if x:\n    work()</code></pre><blockquote><p>Quote</p></blockquote></li><li>Second</li></ul></main>'
        result, _, _ = self.read([response(html)])
        self.assertIn('  ```\n  if x:\n      work()\n  ```', result['content'])
        self.assertIn('  > Quote', result['content'])
        self.assertTrue(result['content'].endswith('\n- Second'))

    def test_links_use_final_url_without_fetching_assets_or_link_targets(self):
        html = b'''<head><base href="http://127.0.0.1/"></head><main>
        <p><a href="../guide?q=(a)#part">Guide</a> <a href="//other.example/a">Other</a></p>
        <a href="javascript:alert(1)">JS</a><a href="data:text/html,bad">Data</a>
        <a href="file:///etc/passwd">File</a><a href="https://user:pass@example.com">Credentials</a>
        <a href="https://[broken">Malformed</a><img src="http://10.0.0.1" alt="Picture">
        <p>&lt;img src=x onerror=alert(1)&gt;</p></main>'''
        result, factory, _ = self.read([
            response(status=302, headers={'Location': '/section/page'}), response(html)])
        text = result['content']
        self.assertIn('[Guide](https://example.com/guide?q=%28a%29#part)', text)
        self.assertIn('[Other](https://other.example/a)', text)
        for label in ('JS', 'Data', 'File', 'Credentials', 'Malformed', 'Picture'):
            self.assertIn(label, text)
        self.assertIn('&lt;img src=x onerror=alert(1)&gt;', text)
        for forbidden in ('javascript:', 'data:', 'file:', 'user:pass', '![', '<img', '10.0.0.1'):
            self.assertNotIn(forbidden, text)
        self.assertEqual(2, factory.call_count)
        self.assertEqual(2, self.resolve.call_count)

    def test_code_whitespace_and_invalid_list_start(self):
        html = b'<main><pre><code>if x:\n    print("``` &lt;tag&gt;")\n</code></pre><p><code>a`b</code></p><ol start="invalid"><li>Item</li></ol></main>'
        result, _, _ = self.read([response(html)])
        self.assertIn('````\nif x:\n    print("``` <tag>")\n````', result['content'])
        self.assertIn('`` a`b ``', result['content'])
        self.assertIn('1. Item', result['content'])
        result, _, _ = self.read([response(b'line\n\n    indented', headers={'Content-Type': 'text/plain'})])
        self.assertEqual('line\n\n    indented', result['content'])

    def test_conversion_limits_close_response_and_pool(self):
        reply = response(b'<div>' * 100 + b'text' + b'</div>' * 100)
        with mock.patch.object(reply, 'close', wraps=reply.close) as close:
            result, _, _ = self.read([reply])
            self.assertEqual('page_too_complex', result['code'])
            close.assert_called()
        reply = response(b'<main><p>Text</p></main>')
        with mock.patch.object(reply, 'close', wraps=reply.close) as close:
            # Download finishes inside the budget; conversion reaches the deadline.
            with mock.patch.object(webpage.time, 'monotonic', side_effect=[0, 1, 2, 3, 25]):
                result, _, _ = self.read([reply])
            self.assertEqual('timeout', result['code'])
            close.assert_called()

    def test_html_markdown_output_is_bounded(self):
        result, _, _ = self.read([response(b'<main><h1>Title</h1><p>' + b'x' * 25000 + b'</p></main>')])
        self.assertEqual(webpage.MAX_TEXT_CHARS, len(result['content']))
        self.assertTrue(result['truncated'])
        self.assertTrue(result['content'].startswith('# Title\n\n'))

    def test_truncation_encoding_and_empty_pages(self):
        result, _, _ = self.read([response(('中文' * 15000).encode(), headers={'Content-Type': 'text/plain; charset=utf-8'})])
        self.assertEqual(webpage.MAX_TEXT_CHARS, len(result['content']))
        self.assertTrue(result['truncated'])
        result, _, _ = self.read([response('<p>中文内容</p>'.encode('gb18030'), headers={'Content-Type': 'text/html; charset=gb18030'})])
        self.assertEqual('中文内容', result['content'])
        result, _, _ = self.read([response(b'<script>load_page()</script>')])
        self.assertEqual('empty_page', result['code'])

    def test_download_limits_and_content_types(self):
        cases = [
            (response(b'x' * (webpage.MAX_RESPONSE_BYTES + 1)), 'page_too_large'),
            (response(headers={'Content-Type': 'text/html', 'Content-Length': '999999999'}), 'page_too_large'),
            (response(headers={'Content-Type': 'text/html', 'Content-Encoding': 'gzip'}), 'unsupported_encoding'),
            (response(headers={'Content-Type': 'application/pdf'}), 'unsupported_content'),
            (response(status=401), 'http_error'), (response(status=500), 'http_error')]
        for reply, expected in cases:
            with self.subTest(expected=expected):
                result, _, _ = self.read([reply])
                self.assertEqual(expected, result['code'])

    def test_transport_errors_are_sanitized_and_closed(self):
        for error in [socket.timeout('private error'), urllib3.exceptions.SSLError('private certificate')]:
            pool = mock.Mock()
            pool.urlopen.side_effect = error
            with mock.patch.object(webpage, '_pool', return_value=pool):
                result = webpage.read_webpage('https://example.com')
            self.assertEqual('timeout' if isinstance(error, socket.timeout) else 'fetch_failed', result['code'])
            self.assertNotIn('private', str(result))
            pool.close.assert_called_once()

    def test_dns_failure_and_time_budget_do_not_start_connection(self):
        with mock.patch.object(webpage, '_pool') as pool:
            self.resolve.side_effect = socket.gaierror('internal resolver details')
            self.assertEqual('fetch_failed', webpage.read_webpage('https://example.com')['code'])
            self.resolve.side_effect = None
            with mock.patch.object(webpage.time, 'monotonic', side_effect=[0, 26]):
                self.assertEqual('timeout', webpage.read_webpage('https://example.com')['code'])
            pool.assert_not_called()

    def test_https_pool_pins_ip_but_verifies_original_hostname(self):
        with mock.patch.object(webpage.urllib3, 'HTTPSConnectionPool') as pool:
            webpage._pool('https', 'example.com', 443, '93.184.215.14', time.monotonic() + 25)
        options = pool.call_args.kwargs
        self.assertEqual('93.184.215.14', options['host'])
        self.assertEqual('example.com', options['server_hostname'])
        self.assertEqual('example.com', options['assert_hostname'])
        self.assertEqual('CERT_REQUIRED', options['cert_reqs'])

    def test_real_http_transport_connects_to_pinned_ip_and_ignores_proxy_env(self):
        class Socket:
            def __init__(self):
                self.sent = b''
            def settimeout(self, timeout):
                pass
            def sendall(self, data):
                self.sent += data
            def makefile(self, *args, **kwargs):
                return io.BytesIO(b'HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: 5\r\n\r\nHello')
            def close(self):
                pass
        sock = Socket()
        with mock.patch.dict(os.environ, {'HTTP_PROXY': 'http://127.0.0.1:9999', 'ALL_PROXY': 'http://127.0.0.1:9999'}), \
                mock.patch('urllib3.util.connection.create_connection', return_value=sock) as connect:
            result = webpage.read_webpage('http://example.com/path?q=hello#fragment')
        self.assertEqual('Hello', result['content'])
        self.assertEqual(('93.184.215.14', 80), connect.call_args.args[0])
        self.resolve.assert_called_once()
        self.assertIn(b'GET /path?q=hello HTTP/1.1', sock.sent)
        self.assertIn(b'Host: example.com', sock.sent)
        self.assertNotIn(b'Authorization:', sock.sent)


class SlowResponseTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        # Real TLS over socketpair, with a test-only CA; no network or disabled
        # certificate verification. cryptography is an existing dependency.
        from cryptography import x509
        from cryptography.hazmat.primitives import hashes, serialization
        from cryptography.hazmat.primitives.asymmetric import rsa
        from cryptography.x509.oid import NameOID
        directory = tempfile.TemporaryDirectory()
        cls.addClassCleanup(directory.cleanup)
        key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
        subject = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, 'example.com')])
        now = datetime.now(timezone.utc)
        cert = (x509.CertificateBuilder().subject_name(subject).issuer_name(subject)
                .public_key(key.public_key()).serial_number(x509.random_serial_number())
                .not_valid_before(now - timedelta(days=1)).not_valid_after(now + timedelta(days=1))
                .add_extension(x509.SubjectAlternativeName([x509.DNSName('example.com')]), critical=False)
                .sign(key, hashes.SHA256()))
        cls.cert_path = Path(directory.name) / 'cert.pem'
        cls.key_path = Path(directory.name) / 'key.pem'
        cls.cert_path.write_bytes(cert.public_bytes(serialization.Encoding.PEM))
        cls.key_path.write_bytes(key.private_bytes(serialization.Encoding.PEM,
                                                  serialization.PrivateFormat.PKCS8,
                                                  serialization.NoEncryption()))

    def slow_read(self, prefix, chunk=b'x', url='http://example.com/', trusted=True):
        client, server = socket.socketpair()
        stop = threading.Event()
        peer_closed = threading.Event()
        sent = []
        server_errors = []
        secure = url.startswith('https:')

        def serve():
            conn = server
            try:
                conn.settimeout(2)
                if secure:
                    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
                    context.load_cert_chain(self.cert_path, self.key_path)
                    conn = context.wrap_socket(conn, server_side=True)
                request = b''
                while b'\r\n\r\n' not in request:
                    data = conn.recv(4096)
                    if not data:
                        return
                    request += data
                conn.sendall(prefix)
                # A finite sender makes a broken deadline fail, not hang CI.
                end = time.monotonic() + 1.5
                while time.monotonic() < end and not stop.wait(0.02):
                    conn.sendall(chunk)
                    sent.append(1)
            except (BrokenPipeError, ConnectionResetError, ssl.SSLError):
                peer_closed.set()
            except Exception as error:
                server_errors.append(error)
            finally:
                conn.close()

        thread = threading.Thread(target=serve)
        thread.start()
        make_pool = webpage._pool

        def pool(*args):
            instance = make_pool(*args)
            if secure and trusted:
                instance.conn_kw['ssl_context'] = ssl.create_default_context(cafile=str(self.cert_path))
            return instance

        try:
            with mock.patch.object(webpage.socket, 'getaddrinfo', return_value=dns('93.184.215.14')), \
                    mock.patch('urllib3.util.connection.create_connection', return_value=client) as connect, \
                    mock.patch.object(webpage, '_pool', side_effect=pool), \
                    mock.patch.object(webpage, 'READ_BUDGET_SECONDS', 0.3), \
                    mock.patch.object(webpage, 'READ_TIMEOUT', 0.15):
                start = time.monotonic()
                result = webpage.read_webpage(url)
                elapsed = time.monotonic() - start
            connect.assert_called_once()
            self.assertEqual(('93.184.215.14', 443 if secure else 80), connect.call_args.args[0])
            self.assertFalse(server_errors, server_errors)
            self.assertTrue(peer_closed.wait(0.2), 'Client did not close the timed-out connection')
            return result, elapsed, len(sent)
        finally:
            stop.set()
            client.close()
            thread.join(2)
            self.assertFalse(thread.is_alive(), 'Test server did not exit')

    def assert_deadline(self, *args, **kwargs):
        result, elapsed, sent = self.slow_read(*args, **kwargs)
        self.assertEqual('timeout', result.get('code'), result)
        self.assertGreaterEqual(sent, 3, 'Must exercise continuous arrivals, not an idle timeout')
        self.assertGreaterEqual(elapsed, 0.25)
        self.assertLess(elapsed, 0.9, 'Blocked beyond the shared deadline')

    def test_slow_response_headers_hit_deadline(self):
        self.assert_deadline(b'HTTP/1.1 200 OK\r\nX-Slow: ')

    def test_slow_response_status_line_hits_deadline(self):
        self.assert_deadline(b'HTTP/1.1 200 ')

    def test_slow_response_body_hits_deadline(self):
        self.assert_deadline(b'HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: 10000\r\n\r\n')

    def test_slow_connection_close_body_hits_deadline(self):
        self.assert_deadline(b'HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nConnection: close\r\n\r\n')

    def test_slow_chunked_body_hits_deadline(self):
        self.assert_deadline(b'HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nTransfer-Encoding: chunked\r\n\r\n', b'1\r\nx\r\n')

    def test_https_slow_headers_hit_deadline(self):
        self.assert_deadline(b'HTTP/1.1 200 OK\r\nX-Slow: ', url='https://example.com/')

    def test_https_slow_body_hits_deadline(self):
        self.assert_deadline(b'HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: 10000\r\n\r\n',
                             url='https://example.com/')

    def test_https_complete_page_still_succeeds(self):
        result, elapsed, _ = self.slow_read(
            b'HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: 5\r\n\r\nHello',
            url='https://example.com/')
        self.assertEqual('ok', result['result'])
        self.assertEqual('Hello', result['content'])
        self.assertLess(elapsed, 0.9)

    def test_https_still_rejects_wrong_hostname(self):
        result, _, sent = self.slow_read(b'', url='https://other.example.com/')
        self.assertEqual('fetch_failed', result['code'])
        self.assertEqual(0, sent)

    def test_https_still_rejects_untrusted_certificate(self):
        result, _, sent = self.slow_read(b'', url='https://example.com/', trusted=False)
        self.assertEqual('fetch_failed', result['code'])
        self.assertEqual(0, sent)


class PluginTests(unittest.TestCase):
    def test_import_and_callback_use_standard_plugin_contract(self):
        # Keep database/crawler initialization outside this plugin-contract test.
        stubs = {name: types.ModuleType(name) for name in (
            'lanying_embedding', 'lanying_vendor', 'lanying_redis',
            'lanying_agent_tools_storage')}
        stubs['lanying_config'] = types.SimpleNamespace(get_lanying_connector_function_num_limit=lambda app: 100)
        stubs['lanying_chatbot'] = types.SimpleNamespace(
            get_chatbot=lambda *args: None, get_chatbot_key=lambda *args: '', get_name_chatbot_id=lambda *args: '')
        path = Path(__file__).resolve().parents[1] / 'lanying_ai_plugin.py'
        spec = importlib.util.spec_from_file_location('webpage_plugin_contract', path)
        plugins = importlib.util.module_from_spec(spec)
        with mock.patch.dict(sys.modules, stubs):
            spec.loader.exec_module(plugins)
        config = json.loads((Path(__file__).resolve().parents[1] / 'configs/plugins/read-public-webpage.json').read_text())
        with mock.patch.object(plugins.lanying_config, 'get_lanying_connector_function_num_limit', return_value=100), \
                mock.patch.object(plugins, 'get_ai_function_count', return_value=0), \
                mock.patch.object(plugins, 'create_ai_plugin', return_value={'result': 'ok', 'data': {'id': 'plugin'}}), \
                mock.patch.object(plugins, 'configure_ai_plugin'), \
                mock.patch.object(plugins, 'update_ai_plugin_field'), \
                mock.patch.object(plugins, 'add_ai_function_to_ai_plugin') as add:
            result = plugins.plugin_import('file', 'app', config, 'file', '')
        self.assertEqual('ok', result['result'])
        self.assertEqual('read_public_webpage', add.call_args.args[2])
        function = copy.deepcopy(config['functions'][0])
        stored = {key: json.dumps(config[key]) for key in ['headers', 'params', 'envs', 'auth']}
        stored['endpoint'] = config['endpoint']
        with mock.patch.object(plugins, 'get_plugin_id_by_doc_id', return_value='plugin'), \
                mock.patch.object(plugins, 'get_ai_plugin', return_value=stored):
            function = plugins.remove_function_parameters_without_function_call_reference('app', function, 'doc')
            self.assertEqual(['url'], function['parameters']['required'])
            function = plugins.fill_function_info('app', function, 'doc', {'ai_api_key': {'value': 'Bearer test-key'}})
        callback = function['function_call']
        self.assertEqual('http', callback['type'])
        self.assertEqual('https://lanying-connector.lanyingim.com/v1/webpages/read', callback['url'])
        self.assertEqual('Bearer test-key', callback['headers']['Authorization'])
        self.assertEqual({'url': {'type': 'variable', 'value': 'url'}}, callback['body'])


if __name__ == '__main__':
    unittest.main()
