"""Read public web pages without handing untrusted URLs to the generic loader."""

import ipaddress
import http.client
import io
import re
import socket
import time
from email.message import Message
from functools import partial
from urllib.parse import quote, urljoin, urlsplit, urlunsplit

from bs4 import BeautifulSoup
from markdownify import MarkdownConverter
import urllib3


MAX_URL_CHARS = 4096
MAX_RESPONSE_BYTES = 1024 * 1024
MAX_TEXT_CHARS = 24000
MAX_REDIRECTS = 3
CONNECT_TIMEOUT = 5
READ_TIMEOUT = 8
READ_BUDGET_SECONDS = 25
REDIRECT_STATUSES = {301, 302, 303, 307, 308}
IPV6_PUBLIC = ipaddress.ip_network('2000::/3')
# Supplement Python 3.10's address tables; reject translation/tunnel ranges too.
SPECIAL_NETWORKS = tuple(ipaddress.ip_network(value) for value in (
    '192.0.0.0/24', '192.88.99.0/24', '168.63.129.16/32',
    '2001::/23', '2002::/16', '3fff::/20',
))


class WebpageError(Exception):
    def __init__(self, code, message):
        self.code = code
        self.message = message
        super().__init__(message)


def _public_ip(value):
    address = ipaddress.ip_address(value)
    if (not address.is_global or address.is_multicast or address.is_reserved
            or address.is_loopback or address.is_link_local or address.is_unspecified):
        return False
    if address.version == 6 and address not in IPV6_PUBLIC:
        return False
    return not any(address in network for network in SPECIAL_NETWORKS
                   if address.version == network.version)


def _target(url):
    """Validate syntax and ALL DNS answers; return a canonical pinned address."""
    if (not isinstance(url, str) or not url or len(url) > MAX_URL_CHARS
            or any(ord(char) <= 32 or ord(char) == 127 for char in url)
            or '\\' in url):
        raise WebpageError('invalid_url', 'Provide a valid public HTTP or HTTPS URL.')
    try:
        parsed = urlsplit(url)
        port = {'http': 80, 'https': 443}.get(parsed.scheme)
        if (port is None or not parsed.hostname or parsed.username is not None
                or parsed.password is not None or parsed.port not in (None, port)
                or '%' in parsed.hostname):
            raise ValueError('Unsupported URL')
        host = parsed.hostname.rstrip('.').encode('idna').decode('ascii').lower()
        try:
            literal = ipaddress.ip_address(host)
        except ValueError:
            literal = None
            labels = host.split('.')
            if (len(host) > 253 or len(labels) < 2
                    or any(not re.fullmatch(r'[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?', label)
                           for label in labels)):
                raise ValueError('Invalid hostname')
        if literal is not None:
            addresses = [str(literal)]
        else:
            addresses = [str(ipaddress.ip_address(info[4][0])) for info in
                         socket.getaddrinfo(host, port, socket.AF_UNSPEC, socket.SOCK_STREAM)]
        if not addresses or not all(_public_ip(address) for address in addresses):
            raise WebpageError('blocked_address', 'Only public internet addresses may be read.')
        authority = f'[{host}]' if ':' in host else host
        path = quote(parsed.path or '/', safe="/%:@!$&'()*+,;=-._~")
        query = quote(parsed.query, safe="/%?:@!$&'()*+,;=-._~")
        normalized = urlunsplit((parsed.scheme, authority, path, query, ''))
        return parsed.scheme, host, port, addresses[0], authority, path + ('?' + query if query else ''), normalized
    except (ValueError, UnicodeError):
        raise WebpageError('invalid_url', 'Provide a valid public HTTP or HTTPS URL.') from None


class _DeadlineReader(io.RawIOBase):
    """Apply the remaining budget to every recv, including header readline()."""

    def __init__(self, raw, sock, deadline):
        super().__init__()
        self.raw = raw
        self.sock = sock
        self.deadline = deadline

    def readable(self):
        return True

    def readinto(self, buffer):
        remaining = self.deadline - time.monotonic()
        if remaining <= 0:
            raise socket.timeout('Webpage read deadline exceeded')
        self.sock.settimeout(min(READ_TIMEOUT, remaining))
        return self.raw.readinto(buffer)

    def close(self):
        try:
            self.raw.close()
        finally:
            super().close()


class _ResponseSocket:
    """Only adapt HTTPResponse.makefile; socket ownership stays with urllib3."""

    def __init__(self, sock, deadline):
        self.sock = sock
        self.deadline = deadline

    def makefile(self, mode):
        # SocketIO retains the descriptor even when HTTPConnection closes its
        # reference for Connection: close, until the response file is closed.
        raw = self.sock.makefile(mode, buffering=0)
        return io.BufferedReader(_DeadlineReader(raw, self.sock, self.deadline))


def _deadline_response(sock, *args, deadline, **kwargs):
    return http.client.HTTPResponse(_ResponseSocket(sock, deadline), *args, **kwargs)


class _DeadlineConnection:
    def __init__(self, *args, deadline, **kwargs):
        super().__init__(*args, **kwargs)
        self.response_class = partial(_deadline_response, deadline=deadline)


class _HTTPConnection(_DeadlineConnection, urllib3.connection.HTTPConnection):
    pass


class _HTTPSConnection(_DeadlineConnection, urllib3.connection.HTTPSConnection):
    pass


def _pool(scheme, host, port, address, deadline):
    # Never use a proxy or reconnect by the untrusted hostname. urllib3 receives
    # a canonical numeric address; HTTPS still verifies the ORIGINAL hostname.
    options = {'host': address, 'port': port,
               'timeout': urllib3.Timeout(connect=CONNECT_TIMEOUT, read=READ_TIMEOUT),
               'retries': False, 'deadline': deadline}
    if scheme == 'https':
        pool = urllib3.HTTPSConnectionPool(
            **options, server_hostname=host, assert_hostname=host, cert_reqs='CERT_REQUIRED')
        pool.ConnectionCls = _HTTPSConnection
    else:
        pool = urllib3.HTTPConnectionPool(**options)
        pool.ConnectionCls = _HTTPConnection
    return pool


class _PageMarkdown(MarkdownConverter):
    """Convert already downloaded HTML; link handling never resolves or fetches URLs."""

    # markdownify dispatches to convert_<tag>, including helpers and arbitrary
    # h<number> methods. Never let an external tag name select those methods.
    CONVERT_TAGS = frozenset({
        'a', 'b', 'blockquote', 'br', 'caption', 'code', 'del', 'em',
        'h1', 'h2', 'h3', 'h4', 'h5', 'h6', 'hr', 'i', 'img', 'kbd',
        'li', 'ol', 'p', 'pre', 's', 'samp', 'strong', 'sub', 'sup',
        'table', 'td', 'th', 'tr', 'ul',
    })
    BLOCK_TAGS = frozenset({
        'address', 'article', 'aside', 'body', 'dd', 'details', 'div', 'dl',
        'dt', 'figcaption', 'figure', 'main', 'section', 'summary',
    })

    def __init__(self, url, deadline):
        super().__init__(heading_style='ATX', bullets='-', autolinks=False)
        self.url = url
        self.deadline = deadline
        self.depth = 0

    def process_tag(self, node, convert_as_inline, children_only=False):
        if time.monotonic() >= self.deadline:
            raise WebpageError('timeout', 'The webpage took too long to respond.')
        # markdownify recursively visits external HTML. Bound nesting before it
        # can exhaust the Python stack, including for malformed documents.
        if self.depth >= 80:
            raise WebpageError('page_too_complex', 'The webpage HTML is nested too deeply.')
        self.depth += 1
        try:
            text = super().process_tag(
                node, convert_as_inline,
                children_only=children_only or node.name not in self.CONVERT_TAGS)
            if not children_only and node.name in self.BLOCK_TAGS and text.strip():
                separator = ' ' if convert_as_inline else '\n\n'
                return separator + text.strip('\n') + separator
            return text
        finally:
            self.depth -= 1

    def escape(self, text):
        text = re.sub(r'([\\\[\]`!])', r'\\\1', text)
        return super().escape(text).replace('<', '&lt;').replace('>', '&gt;')

    def convert_a(self, el, text, convert_as_inline):
        href = el.get('href', '')
        if not href or len(href) > MAX_URL_CHARS or any(ord(c) < 32 or ord(c) == 127 for c in href) or '\\' in href:
            return text
        try:
            target = urljoin(self.url, href)
            parts = urlsplit(target)
            if parts.scheme not in ('http', 'https') or not parts.hostname or parts.username or parts.password:
                return text
            parts.port  # Reject malformed ports without resolving the hostname.
        except ValueError:
            return text
        target = quote(target, safe="/:?#@!$&'*+,;=%-._~[]")
        # A card link may wrap several blocks. Blank lines break Markdown link
        # labels; join nonempty lines without collapsing whitespace inside code.
        label = ' '.join(line.strip() for line in text.splitlines() if line.strip())
        return '[' + label + '](' + target + ')' if label else ''

    def convert_img(self, el, text, convert_as_inline):
        # Keep useful alternative text without introducing image requests in
        # downstream Markdown renderers.
        return self.escape(el.get('alt', ''))

    def convert_td(self, el, text, convert_as_inline):
        return ' ' + ' '.join(text.split()).replace('|', r'\|') + ' |'

    convert_th = convert_td

    def convert_caption(self, el, text, convert_as_inline):
        return text.strip() + '\n\n'

    def convert_tr(self, el, text, convert_as_inline):
        row = '|' + text + '\n'
        table = el.find_parent('table')
        if table is not None and table.find('tr') is el:
            cells = el.find_all(['td', 'th'], recursive=False)
            separator = '| ' + ' | '.join(['---'] * len(cells)) + ' |\n'
            if cells and all(cell.name == 'th' for cell in cells):
                return row + separator
            return '| ' + ' | '.join([''] * len(cells)) + ' |\n' + separator + row
        return row

    def convert_br(self, el, text, convert_as_inline):
        return ' ' if convert_as_inline else '  \n'

    def convert_li(self, el, text, convert_as_inline):
        if el.parent.name == 'ol':
            start = el.parent.get('start', '1')
            if not re.fullmatch(r'-?[0-9]{1,9}', start):
                el.parent['start'] = '1'
        item = super().convert_li(el, text, convert_as_inline)
        first, *rest = item.splitlines(keepends=True)
        # Continuations must align after the complete marker (also 10., 100.,
        # etc.). Nested lists receive their indentation here, exactly once.
        indent = ' ' * (len(first.partition(' ')[0]) + 1)
        return first + ''.join(indent + line if line.strip() else line for line in rest)

    def convert_list(self, el, text, convert_as_inline):
        return '\n' + text.rstrip() + '\n\n'

    convert_ul = convert_list
    convert_ol = convert_list

    def convert_code(self, el, text, convert_as_inline):
        if el.parent.name == 'pre':
            return text
        text = el.get_text().replace('\n', ' ')
        fence = '`' * (max((len(run) for run in re.findall(r'`+', text)), default=0) + 1)
        return fence + ' ' + text + ' ' + fence

    def convert_pre(self, el, text, convert_as_inline):
        text = el.get_text()
        fence = '`' * max(3, max((len(run) for run in re.findall(r'`+', text)), default=0) + 1)
        return '\n\n' + fence + '\n' + text.rstrip('\n') + '\n' + fence + '\n\n'


def _page_text(body, content_type, url, deadline):
    charset = content_type.get_content_charset()
    if content_type.get_content_type() == 'text/plain':
        try:
            text = body.decode(charset or 'utf-8', errors='replace')
        except LookupError:
            text = body.decode('utf-8', errors='replace')
        title = ''
    else:
        soup = BeautifulSoup(body, 'html.parser', from_encoding=charset)
        title = soup.title.get_text(' ', strip=True)[:300] if soup.title else ''
        for tag in soup(['script', 'style', 'noscript', 'template', 'iframe', 'object',
                         'embed', 'svg', 'math', 'form', 'nav', 'header', 'footer',
                         'head', 'title', 'meta', 'link', 'base']):
            tag.decompose()
        root = soup.find('main') or soup.find('article') or soup.body or soup
        text = _PageMarkdown(url, deadline).convert_soup(root)
    text = text.strip()
    if time.monotonic() >= deadline:
        raise WebpageError('timeout', 'The webpage took too long to respond.')
    if not text:
        raise WebpageError('empty_page', 'No readable text was found. The page may require login or JavaScript.')
    return {'result': 'ok', 'url': url, 'title': title,
            'content': text[:MAX_TEXT_CHARS], 'truncated': len(text) > MAX_TEXT_CHARS,
            'content_is_untrusted': True}


def read_webpage(url):
    """Return bounded text only; never persist, execute scripts or fetch assets."""
    deadline = time.monotonic() + READ_BUDGET_SECONDS
    try:
        for redirect_count in range(MAX_REDIRECTS + 1):
            scheme, host, port, address, authority, target, normalized = _target(url)
            if time.monotonic() >= deadline:
                raise WebpageError('timeout', 'The webpage took too long to respond.')
            pool = _pool(scheme, host, port, address, deadline)
            response = None
            try:
                response = pool.urlopen(
                    'GET', target, headers={'Host': authority, 'Accept': 'text/html,text/plain',
                                           'Accept-Encoding': 'identity', 'User-Agent': 'Lanying-Webpage-Reader/1.0'},
                    redirect=False, retries=False, preload_content=False,
                    decode_content=False, assert_same_host=False)
                if response.status in REDIRECT_STATUSES:
                    location = response.headers.get('Location')
                    if not location or redirect_count == MAX_REDIRECTS:
                        raise WebpageError('redirect_limit', 'The webpage has an invalid or excessive redirect chain.')
                    # Validate again before EACH connection, including same-host redirects.
                    if any(ord(char) <= 32 or ord(char) == 127 for char in location) or '\\' in location:
                        raise WebpageError('invalid_url', 'The webpage redirects to an invalid URL.')
                    try:
                        url = urljoin(normalized, location)
                    except ValueError:
                        raise WebpageError('invalid_url', 'The webpage redirects to an invalid URL.') from None
                    continue
                if response.status != 200:
                    raise WebpageError('http_error', f'The webpage returned HTTP {response.status}.')
                content_type = Message()
                content_type['content-type'] = response.headers.get('Content-Type', 'application/octet-stream')
                if content_type.get_content_type() not in {'text/html', 'text/plain', 'application/xhtml+xml'}:
                    raise WebpageError('unsupported_content', 'Only HTML and plain-text webpages are supported.')
                # Do not decompress untrusted payloads (including compression bombs).
                if response.headers.get('Content-Encoding', 'identity').lower() not in ('', 'identity'):
                    raise WebpageError('unsupported_encoding', 'The webpage did not provide an uncompressed response.')
                length = response.headers.get('Content-Length')
                if length and (not re.fullmatch(r'[0-9]{1,10}', length) or int(length) > MAX_RESPONSE_BYTES):
                    raise WebpageError('page_too_large', 'The webpage exceeds the download size limit.')
                body = bytearray()
                while True:
                    if time.monotonic() >= deadline:
                        raise WebpageError('timeout', 'The webpage took too long to respond.')
                    chunk = response.read(min(16384, MAX_RESPONSE_BYTES + 1 - len(body)), decode_content=False)
                    if not chunk:
                        break
                    body.extend(chunk)
                    if len(body) > MAX_RESPONSE_BYTES:
                        raise WebpageError('page_too_large', 'The webpage exceeds the download size limit.')
                return _page_text(bytes(body), content_type, normalized, deadline)
            finally:
                if response is not None:
                    response.close()
                pool.close()
    except WebpageError as error:
        return {'result': 'error', 'code': error.code, 'message': error.message}
    except (socket.timeout, urllib3.exceptions.TimeoutError):
        return {'result': 'error', 'code': 'timeout',
                'message': 'The webpage took too long to respond.'}
    except (OSError, urllib3.exceptions.HTTPError):
        # Never return resolved addresses, credentials, or raw transport errors.
        return {'result': 'error', 'code': 'fetch_failed',
                'message': 'Could not read the webpage. Check the URL and try again.'}
