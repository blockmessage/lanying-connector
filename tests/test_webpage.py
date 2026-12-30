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

    def test_public_github_subscription_reports_rate_limit_without_credentials(self):
        pool = mock.Mock()
        pool.urlopen.return_value = response(status=403, headers={'X-RateLimit-Remaining': '0'})
        with mock.patch.object(webpage, '_pool', return_value=pool), \
                mock.patch('lanying_background_usage.github_quota') as alert:
            result = webpage.read_public('https://api.github.com/repos/org/name/releases',
                                         'application/vnd.github+json', mock.Mock())
        self.assertEqual(result['code'], 'github_rate_limited')
        self.assertNotIn('Authorization', pool.urlopen.call_args.kwargs['headers'])
        alert.assert_called_once_with('feed', mock.ANY, True, 'anonymous')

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
        self.assertEqual('Menu\n\n# Heading\n\nFacts & details\n\n![](http://10.0.0.1)[Link text](http://127.0.0.1)',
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

    def test_preserves_page_and_article_metadata_and_all_content_regions(self):
        html = b'''<html><head><title>Site title</title></head><body>
        <header><h1>Page title</h1></header><nav><a href="#second">Contents</a></nav>
        <article><header><h2>First article</h2><p>Author: Alice</p></header><p>First body</p>
        <footer><a href="/references">References</a></footer></article>
        <article id="second"><h2>Second article</h2><p>Second body</p></article>
        <main><p>Another region</p></main><footer>Contact: Bob</footer></body></html>'''
        result, _, _ = self.read([response(html)])
        self.assertEqual('Site title', result['title'])
        text = result['content']
        for value in ('# Page title', '[Contents](https://example.com/#second)', '## First article',
                      'Author: Alice', 'First body', '[References](https://example.com/references)',
                      '## Second article', 'Second body', 'Another region', 'Contact: Bob'):
            self.assertIn(value, text)
        self.assertNotIn('Site title', text)

    def test_multiple_articles_without_main_are_all_preserved(self):
        result, _, _ = self.read([response(
            b'<body><h1>News</h1><article>First</article><article>Second</article></body>')])
        self.assertEqual(['# News', 'First', 'Second'],
                         [line for line in result['content'].splitlines() if line.strip()])

    def test_long_global_navigation_cannot_displace_main_or_multiple_articles(self):
        navigation = '<nav>' + ''.join(f'<a href="/category/{i}">Category {i}</a>'
                                      for i in range(650)) + '</nav>'
        for content in ('<main><h1>Title</h1><p>Actual body</p></main>',
                        '<article>First body</article><article>Second body</article>'):
            with self.subTest(content=content):
                result, factory, _ = self.read([response(('<body>' + navigation + content + '</body>').encode())])
                text = result['content']
                self.assertTrue(text.startswith('# Title') or text.startswith('First body'))
                for body in ('Actual body',) if '<main>' in content else ('First body', 'Second body'):
                    self.assertIn(body, text)
                self.assertIn('[Category 0](https://example.com/category/0)', text)
                self.assertTrue(result['truncated'])
                self.assertEqual(webpage.MAX_TEXT_CHARS, len(text))
                self.assertTrue(result['content_is_untrusted'])
                self.assertEqual(1, factory.call_count)

    def test_long_page_defers_global_chrome_without_duplicating_nested_blocks(self):
        html = ('<body><header>Site header<nav>Site nav</nav></header>'
                '<aside>' + 'x' * 25000 + '</aside>'
                '<main><article><header>Article heading</header>Body'
                '<footer>References</footer></article></main><footer>Site footer</footer></body>')
        result, _, _ = self.read([response(html.encode())])
        text = result['content']
        self.assertTrue(text.startswith('Article heading'))
        self.assertLess(text.index('References'), text.index('Site header'))
        self.assertEqual(1, text.count('Site header'))
        self.assertEqual(1, text.count('Site nav'))

    def test_short_page_keeps_document_order_and_linked_article_context(self):
        html = b'<body><nav>Menu</nav><a href="/story"><article>Story</article></a><footer>Contact</footer></body>'
        result, _, _ = self.read([response(html)])
        text = result['content']
        self.assertLess(text.index('Menu'), text.index('[Story](https://example.com/story)'))
        self.assertLess(text.index('[Story]'), text.index('Contact'))
        self.assertFalse(result['truncated'])
        # The long-page path must retain the enclosing anchor too.
        html = html.replace(b'Menu', b'x' * 25000)
        result, _, _ = self.read([response(html)])
        self.assertTrue(result['content'].startswith('[Story](https://example.com/story)'))
        # A linked sidebar/card must not lose its enclosing destination either.
        html = html.replace(b'<article>Story</article>', b'<aside>Story</aside>')
        result, _, _ = self.read([response(html)])
        self.assertTrue(result['content'].startswith('[Story](https://example.com/story)'))

    def test_priority_conversion_keeps_deadline_and_closes_resources(self):
        reply = response(b'<body><nav>' + b'x' * 25000 + b'</nav><main>Body</main></body>')
        original = webpage._PageMarkdown.process_tag
        roots = []

        def expire(converter, node, convert_as_inline, children_only=False):
            if node.name == 'body' and children_only:
                roots.append(node)
                if len(roots) == 2:
                    converter.deadline = 0
            return original(converter, node, convert_as_inline, children_only)

        with mock.patch.object(webpage._PageMarkdown, 'process_tag', expire):
            result, _, _ = self.read([reply])
        self.assertEqual('timeout', result['code'])
        self.assertTrue(reply.closed)

    def test_long_page_keeps_section_heading_and_references_in_place(self):
        html = ('<body><section><header><h1>Section title</h1></header><p>Section body</p>'
                '<footer>Section references</footer></section><p>' + 'x' * 25000 + '</p></body>')
        result, _, _ = self.read([response(html.encode())])
        text = result['content']
        self.assertTrue(text.startswith('# Section title'))
        self.assertLess(text.index('Section title'), text.index('Section body'))
        self.assertLess(text.index('Section body'), text.index('Section references'))
        self.assertLess(text.index('Section references'), text.index('xxxxx'))
        self.assertTrue(result['truncated'])

    def test_long_page_keeps_list_headings_with_their_prices(self):
        html = ('<body><ul><li><header>Plan A</header>100 per month</li>'
                '<li><header>Plan B</header>200 per month</li></ul><p>' + 'x' * 25000 + '</p></body>')
        result, _, _ = self.read([response(html.encode())])
        self.assertTrue(result['content'].startswith(
            '- Plan A\n\n  100 per month\n- Plan B\n\n  200 per month'))
        self.assertTrue(result['truncated'])

    def test_long_page_keeps_quote_attribution_inside_quote(self):
        html = ('<body><blockquote><header>Author: Alice</header><p>Quoted statement</p>'
                '<footer>Quote source</footer></blockquote><p>' + 'x' * 25000 + '</p></body>')
        result, _, _ = self.read([response(html.encode())])
        for expected in ('> Author: Alice', '> Quoted statement', '> Quote source'):
            self.assertIn(expected, result['content'])
        self.assertTrue(result['truncated'])

    def test_long_page_preserves_auxiliary_blocks_inside_content_containers(self):
        for opening, closing in (('<figure>', '</figure>'), ('<details>', '</details>'),
                                 ('<form>', '</form>'), ('<table><tr><td>', '</td></tr></table>'),
                                 ('<div role="article">', '</div>'), ('<story-card>', '</story-card>')):
            for tag in ('header', 'footer', 'nav', 'aside'):
                with self.subTest(container=opening, tag=tag):
                    local = opening + '<div><' + tag + '>Local label</' + tag + '>Local body</div>' + closing
                    short, _, _ = self.read([response(('<body>' + local + '</body>').encode())])
                    long, _, _ = self.read([response(
                        ('<body>' + local + '<p>' + 'x' * 25000 + '</p></body>').encode())])
                    self.assertIn('Local label', short['content'])
                    self.assertTrue(long['content'].startswith(short['content']))
                    self.assertTrue(long['truncated'])

    def test_wrapped_global_navigation_still_yields_budget_to_body(self):
        html = ('<body><div id="layout"><div class="shell"><header>Global header'
                '<nav>' + 'x' * 25000 + '</nav></header></div>'
                '<section><header>Local heading</header>Local body</section></div></body>')
        result, factory, _ = self.read([response(html.encode())])
        text = result['content']
        self.assertTrue(text.startswith('Local heading'))
        self.assertLess(text.index('Local body'), text.index('Global header'))
        self.assertEqual(1, text.count('Global header'))
        self.assertTrue(result['truncated'])
        self.assertTrue(result['content_is_untrusted'])
        self.assertEqual(1, factory.call_count)

    def test_global_wrapper_containing_section_is_not_detached(self):
        html = ('<body><header><section><h1>Section title</h1><p>Actual body</p></section></header>'
                '<p>' + 'x' * 25000 + '</p></body>')
        result, _, _ = self.read([response(html.encode())])
        self.assertTrue(result['content'].startswith('# Section title'))
        self.assertIn('Actual body', result['content'])

    def test_forms_preserve_instructions_and_selection_without_controls_or_values(self):
        html = b'''<form action="http://127.0.0.1" onsubmit="bad()"><fieldset><legend>Registration</legend>
        <p>Deadline: December 10</p><label><input type="checkbox" checked>Agreed</label>
        <label><input type="checkbox">Subscribe</label><label><input type="radio" checked="false">A</label>
        <label><input type="radio">B</label><label>Name<input value="private default"></label>
        <input type="hidden" value="secret token"><input type="password" value="secret password">
        <select><option>Basic</option><option>Premium</option></select></fieldset></form>'''
        result, factory, _ = self.read([response(html)])
        for text in ('Registration', 'Deadline: December 10', '☑ Agreed', '☐ Subscribe', '☑ A', '☐ B',
                     'Name', 'Basic', 'Premium'):
            self.assertIn(text, result['content'])
        for forbidden in ('<form', '<input', 'onsubmit', '127.0.0.1', 'private default', 'secret'):
            self.assertNotIn(forbidden, result['content'])
        self.assertEqual(1, factory.call_count)

    def test_srcset_does_not_treat_data_url_payload_as_another_candidate(self):
        html = b'<p>Visible</p><img srcset="data:image/svg+xml,PHN2Zz4= 1x" alt="Diagram">'
        result, _, _ = self.read([response(html)])
        self.assertIn('Diagram', result['content'])
        self.assertNotIn('![', result['content'])
        self.assertNotIn('PHN2Zz4', result['content'])

    def test_noscript_content_keeps_structure_but_still_filters_active_content(self):
        html = b'''<main><noscript><h2>Static article</h2><p>Readable without scripts</p>
        <img src="/static.jpg" alt="Product"><a href="/details">Details</a>
        <script>bad_script()</script><style>bad_style</style><iframe src="/frame">bad_frame</iframe>
        <a href="javascript:void(0)" onclick="bad()">Safe label</a></noscript></main>'''
        result, factory, _ = self.read([response(html)])
        for text in ('## Static article', 'Readable without scripts', '![Product](https://example.com/static.jpg)',
                     '[Details](https://example.com/details)', 'Safe label'):
            self.assertIn(text, result['content'])
        for forbidden in ('bad_', 'javascript:', 'onclick', '<script', '<iframe'):
            self.assertNotIn(forbidden, result['content'])
        self.assertEqual(1, factory.call_count)

    def test_lazy_and_responsive_images_keep_a_usable_reference(self):
        cases = (
            ('<img src="/placeholder.gif" data-src="../real.jpg">', '/real.jpg'),
            ('<img data-original="//cdn.example.com/original.jpg">', '//cdn.example.com/original.jpg'),
            ('<img src="data:image/gif;base64,AAAA" data-srcset="/lazy.jpg 1x, /large.jpg 2x">', '/lazy.jpg'),
            ('<img srcset="/small.jpg 400w, /large.jpg 800w">', '/small.jpg'),
            ('<picture><source srcset="/wide.jpg 2x"><img alt="Picture"></picture>', '/wide.jpg'),
            ('<img srcset="data:image/png;base64,AAAA 1x, /valid.jpg 2x">', '/valid.jpg'),
            ('<img srcset="javascript:void(0), /valid.jpg 2x">', '/valid.jpg'),
        )
        for html, path in cases:
            with self.subTest(html=html):
                result, factory, _ = self.read([response(html.encode())], url='https://example.com/section/page')
                url = 'https:' + path if path.startswith('//') else 'https://example.com' + path
                self.assertIn('](' + url + ')', result['content'])
                self.assertNotIn('data:', result['content'])
                self.assertNotIn('javascript:', result['content'])
                self.assertEqual(1, factory.call_count)

    def test_media_references_remain_links_and_never_fetch_assets(self):
        html = b'''<video src="../movie.mp4" poster="/poster.jpg" autoplay onerror="bad()">
        <source src="http://169.254.169.254/movie.webm"><track src="/captions.vtt" label="English">
        Watch the demo</video><audio><source src="//cdn.example.com/audio.mp3">Listen</audio>'''
        result, factory, _ = self.read([response(html)], url='https://example.com/section/page')
        for link in ('[Media](https://example.com/movie.mp4)', '[Poster](https://example.com/poster.jpg)',
                     '[Media](http://169.254.169.254/movie.webm)', '[English](https://example.com/captions.vtt)',
                     '[Media](https://cdn.example.com/audio.mp3)', 'Watch the demo', 'Listen'):
            self.assertIn(link, result['content'])
        for forbidden in ('![', '<video', '<audio', 'autoplay', 'onerror'):
            self.assertNotIn(forbidden, result['content'])
        self.assertEqual(1, factory.call_count)
        self.resolve.assert_called_once()

    def test_linked_media_cards_keep_destinations_as_separate_links(self):
        for media in ('video', 'audio'):
            for container in ('div', 'h2', 'td'):
                with self.subTest(media=media, container=container):
                    html = (f'<{container}><a href="/product"><{media} src="/demo.mp4" poster="/poster.jpg">'
                            '<source src="/alternate.webm"><track src="/subtitles.vtt">'
                            f'Product demo</{media}></a></{container}>')
                    result, factory, _ = self.read([response(html.encode())])
                    text = result['content']
                    for link in ('[Link](https://example.com/product)', '[Media](https://example.com/demo.mp4)',
                                 '[Poster](https://example.com/poster.jpg)', '[Media](https://example.com/alternate.webm)',
                                 '[Subtitles](https://example.com/subtitles.vtt)', 'Product demo'):
                        self.assertIn(link, text)
                    self.assertNotIn('[[', text)
                    self.assertEqual(1, factory.call_count)

    def test_media_card_labels_are_escaped_and_unsafe_outer_urls_stay_inert(self):
        html = '<a href="/product" aria-label="Product [1] &lt;tag&gt;!"><video src="/demo.mp4"></video></a>'
        result, _, _ = self.read([response(html.encode())])
        self.assertIn(r'[Product \[1\] &lt;tag&gt;\!](https://example.com/product)', result['content'])
        html = html.replace('/product', 'javascript:void(0)')
        result, _, _ = self.read([response(html.encode())])
        self.assertNotIn('javascript:', result['content'])
        self.assertIn('[Media](https://example.com/demo.mp4)', result['content'])

    def test_checkable_inputs_keep_escaped_accessible_names(self):
        for kind, checked, expected in (('checkbox', 'checked', '☑'), ('radio', '', '☐')):
            with self.subTest(kind=kind):
                html = f'<form><input type="{kind}" {checked} aria-label="Accept [terms] &lt;tag&gt;!&#10;Now"></form>'
                result, factory, _ = self.read([response(html.encode())])
                self.assertEqual(expected + r' Accept \[terms\] &lt;tag&gt;\! Now', result['content'])
                self.assertEqual(1, factory.call_count)
        result, _, _ = self.read([response(
            b'<p>Public</p><input type="hidden" aria-label="Hidden name" value="secret">'
            b'<input type="password" aria-label="Password name" value="secret">')])
        self.assertEqual('Public', result['content'])

    def test_resource_fallbacks_do_not_bypass_url_filter(self):
        for url in ('javascript:void(0)', 'data:text/html,bad', 'file:///secret',
                    'https://user:pass@example.com/a', 'https://[broken', '/bad\\path', '/bad&#10;path'):
            with self.subTest(url=url):
                html = f'''<p>Visible</p><img data-src="{url}"><img srcset="{url} 1x">
                <video src="{url}" poster="{url}"><source src="{url}"><track src="{url}"></video>'''
                result, factory, _ = self.read([response(html.encode())])
                self.assertEqual('Visible', result['content'])
                self.assertEqual(1, factory.call_count)

    def test_contact_addresses_are_preserved_as_text(self):
        html = b'<p><a href="mailto:help@example.com">Support</a> <a href="tel:+123456">Call</a></p>'
        result, factory, _ = self.read([response(html)])
        self.assertEqual('Support (mailto:help@example.com) Call (tel:+123456)', result['content'])
        self.assertEqual(1, factory.call_count)

    def test_superscripts_subscripts_and_math_keep_meaning(self):
        html = b'''<p>10<sup>2</sup>; H<sub>2</sub>O; x<sup>n+1</sup></p>
        <math alttext="x squared + 1"><msup><mi>x</mi><mn>2</mn></msup></math>
        <math><mfrac><mn>1</mn><mi>x</mi></mfrac></math>'''
        result, _, _ = self.read([response(html)])
        self.assertIn(r'10^(2); H\_(2)O; x^(n+1)', result['content'])
        self.assertIn('x squared + 1', result['content'])
        self.assertIn('&lt;math&gt;&lt;mfrac&gt;&lt;mn&gt;1&lt;/mn&gt;&lt;mi&gt;x&lt;/mi&gt;'
                      '&lt;/mfrac&gt;&lt;/math&gt;', result['content'])

    def test_math_markup_remains_escaped_even_when_truncated(self):
        html = b'<p>' + b'x' * 23950 + b'</p><math onload="void(0)"><mtext>' + b'y' * 100 + b'</mtext></math>'
        result, _, _ = self.read([response(html)])
        self.assertTrue(result['truncated'])
        self.assertIn('&lt;math', result['content'])
        self.assertNotIn('<math', result['content'])
        self.assertNotIn('<mtext', result['content'])

    def test_svg_keeps_descriptions_without_executable_markup(self):
        html = b'''<svg aria-label="Sales chart"><title>Quarterly totals</title><desc>Up 20%</desc>
        <text>Q1</text><path d="M0 0" onload="bad()"></path><script>bad_script()</script>
        <foreignObject><a href="javascript:void(0)">hidden foreign text</a></foreignObject></svg>'''
        result, _, _ = self.read([response(html)])
        self.assertEqual('Sales chart Quarterly totals Up 20% Q1', result['content'])

    def test_srcset_conversion_keeps_deadline_and_resource_cleanup(self):
        reply = response(b'<img srcset="/first.jpg 1x, /second.jpg 2x">')
        original = webpage._PageMarkdown._srcset_urls

        def expire(converter, value):
            converter.deadline = 0
            return original(converter, value)

        with mock.patch.object(webpage._PageMarkdown, '_srcset_urls', expire):
            result, _, _ = self.read([reply])
        self.assertEqual('timeout', result['code'])
        self.assertTrue(reply.closed)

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
        self.assertIn('![Picture](http://10.0.0.1)', text)
        for forbidden in ('javascript:', 'data:', 'file:', 'user:pass', '<img'):
            self.assertNotIn(forbidden, text)
        self.assertEqual(2, factory.call_count)
        self.assertEqual(2, self.resolve.call_count)

    def test_images_preserve_sources_relative_to_final_url_without_fetching_them(self):
        html = b'''<head><base href="http://127.0.0.1/"></head><main>
        <p><img src="../images/chart(1).png" alt="Chart [1]!"></p>
        <p><img src="//cdn.example.com/logo.png"></p>
        <p><img src="http://169.254.169.254/image" alt="Reference only"></p></main>'''
        result, factory, _ = self.read([
            response(status=302, headers={'Location': '/section/page'}), response(html)])
        self.assertIn(r'![Chart \[1\]\!](https://example.com/images/chart%281%29.png)', result['content'])
        self.assertIn('![](https://cdn.example.com/logo.png)', result['content'])
        self.assertIn('![Reference only](http://169.254.169.254/image)', result['content'])
        # Only the page and its redirect are fetched/resolved, never any image.
        self.assertEqual(2, factory.call_count)
        self.assertEqual(2, self.resolve.call_count)
        self.assertTrue(result['content_is_untrusted'])
        self.assertEqual({'result', 'url', 'title', 'content', 'truncated', 'content_is_untrusted'}, set(result))

    def test_unsupported_image_sources_preserve_only_alternative_text(self):
        sources = ('', 'javascript:void(0)', 'data:image/png;base64,AAAA',
                   'file:///etc/passwd', 'https://user:pass@example.com/image',
                   'https://[broken', '/bad\\image', '/bad&#10;image', 'x' * 4097)
        for src in sources:
            with self.subTest(src=src[:60]):
                result, factory, _ = self.read([response(
                    f'<main><img src="{src}" alt="Picture [1]!"></main>'.encode())])
                self.assertEqual(r'Picture \[1\]\!', result['content'])
                self.assertEqual(1, factory.call_count)
        result, _, _ = self.read([response(b'<main><img alt="No source"><img></main>')])
        self.assertEqual('No source', result['content'])

    def test_linked_images_keep_image_and_link_destinations(self):
        html = b'<main><a href="/product"><img src="/thumbnail.png" alt="Product"></a></main>'
        result, _, _ = self.read([response(html)])
        self.assertEqual('[![Product](https://example.com/thumbnail.png)](https://example.com/product)',
                         result['content'])

    def test_images_keep_safe_labels_in_headings_and_tables(self):
        html = b'''<main><h2><img src="/icon.png" alt="Icon"></h2>
        <table><tr><td><img src="/chart.png" alt="A | B"></td></tr></table>
        <p><img src="/quote%22.png" alt="Line 1&#10;Line 2 &lt;tag&gt;"></p></main>'''
        result, _, _ = self.read([response(html)])
        self.assertIn('## ![Icon](https://example.com/icon.png)', result['content'])
        self.assertIn(r'| ![A \| B](https://example.com/chart.png) |', result['content'])
        self.assertIn('![Line 1 Line 2 &lt;tag&gt;](https://example.com/quote%22.png)', result['content'])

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
