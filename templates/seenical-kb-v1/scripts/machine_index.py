"""Publish the crawler index and machine files alongside the rendered GitBook."""
from datetime import datetime, timezone
from email.utils import format_datetime
import hashlib
import html
import json
from pathlib import Path
import posixpath
import shutil
import subprocess
from urllib.parse import quote, unquote, urlsplit
import xml.etree.ElementTree as ET

from catalog import is_directory_index

MACHINE_FILES = (
    Path('llms.txt'),
    Path('.well-known/mcp.json'),
    Path('_ontology/schema.yaml'),
    Path('_ontology/index.json'),
    Path('_ontology/graph.jsonld'),
)


def publication_urls(book):
    plugins = book.get('pluginsConfig', {})
    active = {name.split('@', 1)[0] for name in book['plugins']} if 'plugins' in book else plugins
    key = next((name for name in ('seenical', 'lanying-grow-ai') if name in active), None)
    return plugins.get('canonical-link', {}).get('baseURL', ''), plugins.get(key, {}).get('sitemap_hostname')


def site_base(url, site, path):
    """Return the deployment prefix for an absolute site link, or None outside it."""
    if url.netloc:
        default = {'http': 80, 'https': 443}.get(site.scheme)
        if ((url.scheme and url.scheme != site.scheme) or url.hostname != site.hostname
                or (url.port or default) != (site.port or default)):
            return None
    base = unquote(site.path).rstrip('/')
    return base if path == base or path.startswith(base + '/') else None


def read_ontology_json(source, path):
    # The archive contains the original bytes, so never discard a duplicate key.
    def unique_object(pairs):
        result = dict(pairs)
        if len(result) != len(pairs):
            raise ValueError(f'Invalid JSON in {path}: duplicate object key')
        return result

    def reject_constant(token):
        raise ValueError(f'Invalid JSON in {path}: {token} is not a JSON number')

    try:
        return json.loads(source.read_text(encoding='utf-8'), object_pairs_hook=unique_object,
                          parse_constant=reject_constant)
    except json.JSONDecodeError as error:
        raise ValueError(f'Invalid JSON in {path} at line {error.lineno}') from error


def check_public_ontology(project, excluded, excluded_urls=(), site_url=''):
    """Ontology files are public inputs. Check explicit exclusions, never infer them from IDs."""
    site = urlsplit(site_url)

    def excluded_link(value):
        url = urlsplit(value)
        if url.scheme not in ('', 'http', 'https'):
            return False
        path = unquote(url.path)
        local = posixpath.normpath('/' + path.lstrip('/'))
        if url.netloc or path.startswith('/'):
            base = site_base(url, site, local)
            if base is None:
                return False
            local = local[len(base):]
        return local in excluded_urls

    def check(value, field=None):
        if isinstance(value, list):
            for child in value:
                check(child, field)
        elif isinstance(value, dict):
            for key, child in value.items():
                if key != '@context':
                    check(child, key)
        elif field in ('visibility', 'status', 'draft'):
            flag = str(value).strip().lower()
            if ((field == 'visibility' and flag != 'public')
                    or (field == 'status' and flag in ('draft', 'private'))
                    or (field == 'draft' and flag not in ('false', 'no', '0'))):
                raise ValueError(f'Non-public entry in {path}. Rebuild the public ontology.')
        elif isinstance(value, str):
            if ((field == 'source' and posixpath.normpath(value) in excluded)
                    or (field == 'url' and excluded_link(value))):
                raise ValueError(f'Non-public page referenced in {path}. Rebuild the public ontology.')

    for path in (Path('_ontology/index.json'), Path('_ontology/graph.jsonld')):
        source = project / path
        if source.resolve() != source:
            raise ValueError('Symlink in machine file path: ' + path.as_posix())
        if source.is_file():
            check(read_ontology_json(source, path))


def add_article_jsonld(page, source, language, canonical, fields):
    """Describe authored articles only, with the final public URL after language mapping."""
    if not fields.get('title') or is_directory_index(source) or '</head>' not in page:
        return page
    title, excerpt = fields['title'], fields.get('description')
    data = {'@context': 'https://schema.org', '@type': 'Article', 'headline': title, 'inLanguage': language}
    # Match the exact Markdown blob recorded by the authoring Skill, including front matter.
    raw = source.read_bytes()
    data['version'] = 'git-blob:' + hashlib.sha1(b'blob %d\0' % len(raw) + raw).hexdigest()
    if canonical:
        data['url'] = canonical
    if excerpt:
        data['description'] = excerpt
    for key, prop in [('entity_id', 'identifier'), ('subject', 'about'), ('updated_at', 'dateModified')]:
        if fields.get(key):
            data[prop] = fields[key]
    # Script raw text must not contain a literal closing tag, even inside a quoted JSON value.
    payload = json.dumps(data, ensure_ascii=False).replace('<', r'\u003c')
    return page.replace('</head>', f'<script type="application/ld+json">{payload}</script>\n</head>', 1)


def updated_at(project, paths):
    result = subprocess.run(
        ['git', '--literal-pathspecs', 'log', '-1', '--format=%cI', '--', *paths],
        cwd=project, capture_output=True, text=True,
    )
    if result.returncode == 0 and result.stdout.strip():
        return result.stdout.strip()
    modified = max((project / path).stat().st_mtime for path in paths)
    return datetime.fromtimestamp(modified, timezone.utc).isoformat(timespec='seconds')


def write_feed(destination, base, language, path, items):
    feed = ET.Element('rss', version='2.0')
    channel = ET.SubElement(feed, 'channel')
    home = base + '/' + path[:-len('rss.xml')]
    ET.SubElement(channel, 'title').text = f'{urlsplit(base).hostname} ({language})'
    ET.SubElement(channel, 'link').text = home
    ET.SubElement(channel, 'language').text = language
    ET.SubElement(channel, 'description').text = home
    for date, url, fields in sorted(items, key=lambda item: item[:2], reverse=True)[:100]:
        item = ET.SubElement(channel, 'item')
        ET.SubElement(item, 'title').text = fields['title']
        ET.SubElement(item, 'link').text = url
        ET.SubElement(item, 'guid', isPermaLink='true').text = url
        ET.SubElement(item, 'pubDate').text = format_datetime(date.astimezone(timezone.utc), usegmt=True)
        # Readers may render description as HTML even though the summary is plain text.
        if fields.get('description'):
            ET.SubElement(item, 'description').text = html.escape(fields['description'])
    target = destination / path
    target.parent.mkdir(parents=True, exist_ok=True)
    ET.ElementTree(feed).write(target, encoding='utf-8', xml_declaration=True)


def publish_machine_files(project, destination, site_url, pages, articles=None, navigation=(), feeds=None):
    articles = articles or {}
    for path in MACHINE_FILES:
        source = project / path
        if source.resolve() != source:
            raise ValueError('Symlink in machine file path: ' + path.as_posix())
        if source.is_file():
            target = destination / path
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(source, target)

    if not pages:
        return
    base = site_url.rstrip('/')
    sitemap = ET.Element('urlset', xmlns='http://www.sitemaps.org/schemas/sitemap/0.9')
    llms = destination / 'llms.txt'
    generate_llms = not llms.exists()
    urls = {}
    entries = {lang: [] for lang in feeds or {}}
    for canonical, source in sorted(pages.items()):
        url = base + '/' + quote(canonical)
        if base:
            entry = ET.SubElement(sitemap, 'url')
            ET.SubElement(entry, 'loc').text = url
            fields = articles.get(source.as_posix(), {})
            modified = updated_at(project, fields.get('inputs', [source]))
            ET.SubElement(entry, 'lastmod').text = modified
            lang = source.parts[0]
            if (lang in entries and fields.get('title') and 'inputs' not in fields
                    and not is_directory_index(source)):
                entries[lang].append((datetime.fromisoformat(modified), url, fields))
        urls[source.as_posix()] = url

    if base:
        ET.ElementTree(sitemap).write(destination / 'sitemap.xml', encoding='utf-8', xml_declaration=True)
        for language, items in entries.items():
            write_feed(destination, base, language, feeds[language], items)
    if generate_llms:
        lines = ['# Knowledge base', '', '## Documentation', '']
        for source, title, anchor in navigation:
            if source not in urls:
                continue
            title = title.replace('[', r'\[').replace(']', r'\]')
            summary = articles[source].get('description')
            lines.append(f'- [{title}]({urls[source]}{anchor})' + (f': {summary}' if summary else ''))
        if (destination / '.well-known/mcp.json').is_file():
            lines.extend(['', '## MCP', '', f'- [MCP discovery]({base}/.well-known/mcp.json)'])
        llms.write_text('\n'.join(lines) + '\n', encoding='utf-8')
