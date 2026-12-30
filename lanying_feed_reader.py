"""Read public feeds and static pages using the same pinned connections as the webpage tool."""
import hashlib
import json
import posixpath
import re
from collections import deque
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from urllib.parse import unquote, urljoin, urlsplit

from bs4 import BeautifulSoup
from lxml import etree

import lanying_webpage as web


def digest(value):
    return hashlib.sha256(value.encode()).hexdigest()


def canonical(url):
    try:
        return web._target(url)[-1]
    except (web.WebpageError, OSError):
        raise ValueError('invalid_public_url') from None


def read(url, accept, parser, allowed=None):
    result = web.read_public(url, accept, parser, allowed)
    if isinstance(result, dict) and result.get('result') == 'error':
        raise ValueError(result['code'])
    return result


def stamp(value):
    if not value:
        return None
    try:
        dt = datetime.fromisoformat(value.replace('Z', '+00:00'))
    except ValueError:
        try:
            dt = parsedate_to_datetime(value)
        except (TypeError, ValueError, OverflowError):
            return None
    return (dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)).timestamp()


def entry(ref, title, link, summary, published):
    url = urlsplit(link)
    if url.scheme not in ('http', 'https') or not url.hostname or url.username is not None:
        link = ''
    if not ref and not link:
        raise ValueError('missing_entry_id')
    parts = [str(title or '')[:300], str(link)[:1000], str(summary or '')[:1200]]
    return dict(ref=digest(ref or link), text='\n'.join(filter(None, parts)), published=stamp(published))


def xml_page(body, mime, url, deadline, include_summary=True):
    parser = etree.XMLParser(resolve_entities=False, no_network=True, load_dtd=False)
    root = etree.fromstring(body, parser)
    if root.getroottree().docinfo.doctype or etree.QName(root).localname not in ('rss', 'feed', 'RDF'):
        raise ValueError('invalid_feed')
    channel = root.find('{*}channel')
    parent = channel if channel is not None else root
    more = next((urljoin(url, n.get('href')) for n in parent.findall('{*}link')
                 if n.get('rel') == 'next' and n.get('href')), None)
    rows = root.findall('.//{*}item') + root.findall('{*}entry')
    if len(rows) > 500:
        raise ValueError('feed_too_large')
    # read_public passes the final URL of each page, including redirects.
    feed_host = urlsplit(url).hostname
    items = []
    for row in rows:
        def field(name):
            return (row.findtext('{*}' + name) or '').strip()
        link = next((n.get('href') or n.text for n in row.findall('{*}link')
                     if n.get('rel', 'alternate') == 'alternate'), '')
        link = urljoin(url, link).split('#')[0] if link else ''
        summary = (field('summary') or field('description')) if include_summary else ''
        item = entry(field('id') or field('guid'), field('title'), link,
                     BeautifulSoup(summary, 'html.parser').get_text(' ', strip=True),
                     field('published') or field('pubDate') or field('date') or field('updated'))
        item['feed_host'] = feed_host
        items.append(item)
    return items, more


def rss(source):
    url = source['target']
    for _ in range(20):
        items, url = read(url, 'application/rss+xml,application/atom+xml,application/xml,text/xml',
                          lambda *args: xml_page(*args, include_summary=source['include_summary']))
        for item in items:
            yield 'rss', item
        if not url or (items and all(i['published'] and i['published'] < source['_since']['rss'] for i in items)):
            return
    raise ValueError('feed_page_limit')


def github(source):
    repo = source['target']
    for endpoint, kinds in [('releases', {'release'}), ('issues', {'issue', 'pull_request'})]:
        wanted = kinds.intersection(source['events'])
        if not wanted:
            continue
        floor = min(source['_since'][kind] for kind in wanted)
        for page in range(1, 21):
            url = f'https://api.github.com/repos/{repo}/{endpoint}?per_page=30&page={page}'
            if endpoint == 'issues':
                url += '&state=all&sort=created&direction=desc'
            rows = read(url, 'application/vnd.github+json', lambda body, *_: json.loads(body),
                        lambda target: target == url)
            if not isinstance(rows, list):
                raise ValueError('invalid_github_page')
            for row in rows:
                if endpoint == 'releases':
                    kind, label, date = 'release', row['tag_name'], row['published_at']
                else:
                    kind = 'pull_request' if 'pull_request' in row else 'issue'
                    label, date = '#' + str(row['number']), row['created_at']
                if kind in wanted and date:
                    yield kind, entry(f"{kind}:{row['id']}", f"{repo} {label} {row.get('title') or row.get('name') or ''}",
                                      row['html_url'], row.get('body'), date)
            dates = [stamp(row.get('published_at' if endpoint == 'releases' else 'created_at')) for row in rows]
            if len(rows) < 30 or all(date and date < floor for date in dates):
                break
        else:
            raise ValueError('github_page_limit')


def within(url, prefixes):
    target = urlsplit(url)
    path = posixpath.normpath(unquote(target.path).replace('\\', '/'))
    for prefix in prefixes:
        root = urlsplit(prefix)
        if target.netloc != root.netloc or (root.scheme == 'https' and target.scheme != 'https'):
            continue
        base = posixpath.normpath(unquote(root.path)).rstrip('/')
        if path == base or path.startswith(base + '/'):
            return True
    return False


def page_content(body, mime, url, deadline):
    if mime.get_content_type() not in ('text/html', 'application/xhtml+xml', 'text/plain'):
        return None
    result = web._page_text(body, mime, url, deadline, limit=web.MAX_RESPONSE_BYTES)
    if result['truncated']:
        raise ValueError('page_too_large')
    links = []
    if mime.get_content_type() != 'text/plain':
        for tag in BeautifulSoup(body, 'html.parser').find_all('a', href=True):
            href = tag['href'].strip()
            if not href or href.startswith('#'):
                continue
            try:
                link = urljoin(url, href).split('#')[0]
                if not re.search(r'\.(?:zip|pdf|mp[34]|jpg|png|gif|svg|webp)$', urlsplit(link).path, re.I):
                    links.append(link)
            except ValueError:
                continue
    return result, links


def website(source):
    roots = source['urls']
    scope = source['website_scope']
    prefixes = roots if scope == 'site' else source['filters'] or [
        urljoin(root, '/') for root in roots]
    pending = deque((root, 0) for root in roots)
    visited = set()
    failed = False
    while pending:
        url, depth = pending.popleft()
        if url in visited:
            continue
        if len(visited) >= 500:
            raise ValueError('website_page_limit')
        visited.add(url)
        def allowed(target):
            return target in roots or (scope != 'page' and within(target, prefixes))
        try:
            page = read(url, 'text/html,text/plain', page_content, allowed)
        except ValueError:
            # One stale link must not hide later updates or remove any existing page.
            failed = True
            continue
        if not page:
            failed |= depth == 0
            continue
        result, links = page
        if scope != 'custom' or within(result['url'], prefixes):
            yield result
        if depth < source['max_depth']:
            for link in links:
                if link not in visited and within(link, prefixes):
                    pending.append((link, depth + 1))
    if failed:
        raise ValueError('website_incomplete')
