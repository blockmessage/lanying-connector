"""Turn native GitBook language directories into the site's public layout."""
import argparse
import html
import json
import os
import posixpath
import re
import shutil
import tarfile
import tempfile
import xml.etree.ElementTree as ET
from html.parser import HTMLParser
from pathlib import Path
from urllib.parse import urlsplit, urlunsplit, unquote, quote

from catalog import PAGE_ROUTES_FILE, STATIC_PAGES, filesystem_collisions, page_path, route_key
from machine_index import MACHINE_FILES, add_article_jsonld, publication_urls, publish_machine_files, site_base

ATTR = re.compile(r'''(?P<space>\s+)(?P<key>[^\s=/>]+)\s*=\s*(?:"(?P<double>[^"]*)"|'(?P<single>[^']*)'|(?P<bare>[^\s>]+))''')
URL_ATTRIBUTES = ('href', 'src', 'poster', 'data-basepath')
CSS_URL = re.compile(r'''url\(\s*(?P<q>["']?)(?P<url>[^)'"\s]+)(?P=q)\s*\)''', re.I)
LOC = re.compile(r'(<loc>)(.*?)(</loc>)')


def mapped(path, default):
    if path == default:
        return ''
    if path.startswith(default + '/'):
        return path[len(default) + 1:]
    return path


def rewrite_url(url, old_file, new_file, default, site_url, *, preview=False,
                keep_language_home=False, home_at_root='', known_paths=(), published_paths=()):
    parsed = urlsplit(url)
    if parsed.scheme not in ('', 'http', 'https') or (not parsed.path and not (preview and parsed.netloc)):
        return url
    path = unquote(parsed.path or '/')
    absolute = path.startswith('/') or bool(parsed.netloc)
    if absolute:
        base = site_base(parsed, urlsplit(site_url), path)
        if base is None:
            return url
        old_target = path[len(base):].lstrip('/')
    else:
        old_target = posixpath.normpath(posixpath.join(posixpath.dirname(old_file), path))
    if parsed.path and parsed.path != path and old_target not in known_paths:
        # GitBook can put a filename containing a literal % in href without escaping it.
        literal = (parsed.path[len(base):].lstrip('/') if absolute else
                   posixpath.normpath(posixpath.join(posixpath.dirname(old_file), parsed.path)))
        if literal in known_paths:
            old_target = literal
    home_target = old_target.rstrip('/')
    if home_at_root and home_target in (home_at_root, f'{home_at_root}/index.html'):
        target = ''
    elif keep_language_home and home_target in (default, f'{default}/index.html'):
        target = old_target
    else:
        target = mapped(old_target, default)
    if absolute:
        new_path = base + '/' + target
    else:
        new_path = posixpath.relpath(target or '.', posixpath.dirname(new_file) or '.')
        # Only a published index confirms a directory after language paths are remapped.
        if (not path.endswith('/') and posixpath.basename(new_path) not in ('.', '..')
                and f'{target}/index.html' in published_paths):
            encoded = parsed.path if new_path == path else quote(new_path)
            return parsed._replace(path=encoded + '/').geturl()
    if path.endswith('/') and not new_path.endswith('/'):
        new_path += '/'
    if preview and parsed.netloc:
        return urlunsplit(('', '', quote(new_path, safe='/@:+~!$&()*;,=-._'), parsed.query, parsed.fragment))
    if new_path == path:
        return url
    return urlunsplit((parsed.scheme, parsed.netloc, quote(new_path, safe='/@:+~!$&()*;,=-._'), parsed.query, parsed.fragment))


def rewrite_css(text, rewrite):
    return CSS_URL.sub(lambda m: 'url(' + m['q'] + rewrite(m['url']) + m['q'] + ')', text)


class HtmlLinks(HTMLParser):
    """Rewrite actual tag attributes while preserving script and HTML source text."""

    def __init__(self, text, rewrite, page_path=None, *, logo=None):
        super().__init__(convert_charrefs=False)
        self.text = text
        self.rewrite = rewrite
        self.page_path = page_path
        self.logo = logo
        self.in_book_logo = False
        self.kb_source = None
        self.line_offsets = [0] + [match.end() for match in re.finditer('\n', text)]
        self.edits = []

    def handle_starttag(self, tag, attrs):
        original = self.get_starttag_text()
        attributes = dict(attrs)
        if self.kb_source is None and tag == 'header' and attributes.get('class') == 'kb-header':
            self.kb_source = attributes.get('data-kb-source', '')
        if tag == 'a':
            self.in_book_logo = 'book-logo-root' in (attributes.get('class') or '').split()
        canonical = tag == 'link' and attributes.get('rel') == 'canonical'
        site_path = attributes.get('data-seenical-site-path')
        site_href = None
        if self.page_path and tag == 'a' and site_path in ('/', '/sitemap.xml'):
            # GitBook has already resolved these footer links against the language directory.
            site_href = posixpath.relpath(site_path.lstrip('/') or '.', posixpath.dirname(self.page_path) or '.')
            if site_path == '/':
                site_href += '/'

        def replace(match):
            key = match['key'].lower()
            group = match.lastgroup
            url = match[group]
            if key == 'href' and site_href is not None:
                new_value = site_href
            elif key == 'src' and tag == 'img' and self.in_book_logo and self.logo and url == '/assets/logo.png':
                new_value = self.rewrite(self.logo)
            elif key == 'style':
                new_value = rewrite_css(url, self.rewrite)
            elif key in URL_ATTRIBUTES and not (canonical and key == 'href'):
                new_value = self.rewrite(url)
            else:
                return match[0]
            first, last = match.span(group)
            return match[0][:first - match.start()] + new_value + match[0][last - match.start():]

        updated = ATTR.sub(replace, original)
        if updated != original:
            line, column = self.getpos()
            start = self.line_offsets[line - 1] + column
            self.edits.append((start, start + len(original), updated))

    def handle_endtag(self, tag):
        if tag == 'a':
            self.in_book_logo = False

    def render(self):
        self.feed(self.text)
        self.close()
        parts, previous = [], 0
        for start, end, updated in self.edits:
            parts.extend((self.text[previous:start], updated))
            previous = end
        parts.append(self.text[previous:])
        return ''.join(parts)


def sitemap_locations(path):
    return {element.text for element in ET.parse(path).iter()
            if element.tag.split('}')[-1] == 'loc'}


def published_path_collision(directory, routes):
    paths = set()
    for name in routes:
        path = Path(name)
        paths.update((path, *path.parents))
    conflicts = filesystem_collisions(directory, sorted(paths))
    return conflicts[0] if conflicts else None


def write_archive(path, destination, outputs):
    with tarfile.open(path, 'w:gz') as archive:
        if destination.is_dir():
            archive.add(destination, arcname='_book')
            return
        directories = {Path('_book') / parent for name in outputs for parent in Path(name).parents}
        for directory in sorted(directories):
            member = tarfile.TarInfo(directory.as_posix())
            member.type = tarfile.DIRTYPE
            member.mode = 0o755
            archive.addfile(member)
        for name, file in sorted(outputs.items()):
            archive.add(file, arcname=f'_book/{name}')


def finalize(source, destination, default, site_url, sitemap_url=None, layout=None, *,
             preview=False, project=None, archive=None):
    source, destination = Path(source), Path(destination)
    if not re.fullmatch(r'[a-zA-Z][a-zA-Z0-9-]*', default):
        raise ValueError('invalid default language directory')
    if source.resolve() in destination.resolve().parents or destination.resolve() in source.resolve().parents:
        raise ValueError('native and published directories must not contain each other')
    if destination.exists():
        raise ValueError('output must be a new directory; do not overwrite existing artifacts')
    root_language = layout.get('legacy_root_language', '') if layout else default
    keep_language_home = bool(layout and root_language and default != root_language)
    # A language namespace cannot absorb existing default-language content.
    root_entries = {entry.name for entry in (source / root_language).glob('*')} if root_language else set()
    for sibling in source.iterdir():
        if layout and 'languages' in layout and sibling.name not in layout['languages']:
            continue
        if root_language and sibling.is_dir() and sibling.name != root_language and (sibling / 'index.html').is_file():
            if sibling.name in root_entries:
                raise ValueError('language path already occupied: ' + sibling.name)
    # Plan every destination before copying anything. Only GitBook's chooser is replaced.
    metadata = source / PAGE_ROUTES_FILE
    if metadata.is_symlink():
        raise ValueError('symlink in native output: ' + str(metadata))
    routes = json.loads(metadata.read_text()) if metadata.is_file() else {}
    page_aliases = routes.get('aliases', {})
    articles = routes.get('articles', {})
    files = {}
    native_files = {}
    for item in sorted(source.rglob('*')):
        if item.is_symlink():
            raise ValueError('symlink in native output: ' + str(item))
        if not item.is_file():
            continue
        old = item.relative_to(source).as_posix().removeprefix(STATIC_PAGES + '/')
        if old == 'search_index.json' and (source / root_language / 'search_index.json').is_file() and bool(root_language):
            # Root chooser index is not a language index. Publish the default's index.
            continue
        if old in ('index.html', PAGE_ROUTES_FILE):
            continue
        if old == root_language + '/sitemap.xml' and (source / 'sitemap.xml').is_file():
            # The real template plugin writes an aggregate root sitemap and a
            # language-local copy. Keep the aggregate only after proving coverage.
            if not sitemap_locations(item).issubset(sitemap_locations(source / 'sitemap.xml')):
                raise ValueError('root sitemap does not cover default-language sitemap')
            continue
        new = mapped(old, root_language)
        if new in files:
            if item.suffix.lower() in ('.html', '.htm', '.xhtml', '.md', '.markdown', '.adoc', '.asciidoc'):
                raise ValueError('page collision: ' + files[new] + ' and ' + old)
            # The language-local file wins even if the shared file is visited last.
            if old == new:
                continue
        files[new] = old
        native_files[old] = item
    # Keep the emitted path and the spelling GitBook used in SUMMARY links.
    rendered_paths = set(files.values())
    for alias, old in page_aliases.items():
        if (old not in rendered_paths or not old.endswith('.html') or Path(alias).as_posix() != alias
                or route_key(Path(alias)) != route_key(Path(old))):
            raise ValueError('invalid native page alias: ' + alias)
        new = mapped(alias, root_language)
        if new in files and files[new] != old:
            raise ValueError('page collision: ' + files[new] + ' and ' + alias)
        files[new] = old
    home = default + '/index.html'
    default_home = page_aliases.get(home, home)
    if default_home not in native_files:
        raise ValueError('native default-language homepage missing')
    if layout:
        files['index.html'] = default_home
        if root_language:
            alias = root_language + '/index.html'
            if alias in files:
                raise ValueError('language homepage path already occupied: ' + alias)
            files[alias] = page_aliases.get(alias, alias)
    for new in files:
        for parent in Path(new).parents:
            if parent.as_posix() in files:
                raise ValueError('file/directory collision: ' + new)
    machine_paths = [path.as_posix() for path in MACHINE_FILES if project is not None and (project / path).is_file()]
    collision = published_path_collision(destination.parent, (*files, *machine_paths))
    split_output = collision is not None
    if split_output and archive is None:
        raise ValueError(f'Cannot publish both {collision[0]} and {collision[1]} on this filesystem. '
                         'Use make package to preserve both paths in the archive.')
    # Only a filesystem that aliases the paths needs separately staged files.
    rendered = destination.parent / 'archive-files' if split_output else destination
    rendered.mkdir(parents=True)
    logos = {code: f'{code}/assets/logo.png' for code in (layout or {}).get('languages', {})
             if (source / code / 'assets/logo.png').is_file()}
    known_paths = set(files) | rendered_paths | page_aliases.keys()
    pages = {}
    feeds = {}
    base = (site_url or sitemap_url or '').rstrip('/')
    if project is not None and layout and base and urlsplit(base).scheme in ('https', 'http') and urlsplit(base).hostname:
        occupied = {name.casefold() for name in files}
        for lang in layout.get('languages', {}):
            path = mapped(lang + '/rss.xml', root_language)
            if (re.fullmatch(r'[a-zA-Z][a-zA-Z0-9-]*', lang) and path.casefold() not in occupied
                    and not any(name.startswith(path.casefold() + '/') for name in occupied)):
                feeds[lang] = path
    outputs = {}
    for number, (new, old) in enumerate(files.items()):
        src = native_files[old]
        dst = rendered / (str(number) if split_output else new)
        outputs[new] = dst
        dst.parent.mkdir(parents=True, exist_ok=True)
        alias_home = bool(root_language and new == f'{root_language}/index.html')
        logo_path = logos.get(old.split('/', 1)[0])
        logo = posixpath.relpath(logo_path, posixpath.dirname(old) or '.') if logo_path else None

        def rewrite(url):
            return rewrite_url(url, old, new, root_language, site_url, preview=preview,
                               keep_language_home=keep_language_home or alias_home,
                               home_at_root=default if root_language and new == 'index.html' else '',
                               known_paths=known_paths, published_paths=files)

        if src.suffix == '.html':
            links = HtmlLinks(src.read_text(), rewrite, new if layout else None, logo=logo)
            page = links.render()
            if layout:
                canonical_path = default + '/' if new == 'index.html' else new
                if root_language == default and new in ('index.html', f'{root_language}/index.html'):
                    canonical_path = ''
                origin = None
                if links.kb_source:
                    relative = Path(links.kb_source)
                    native = Path(old)
                    if not relative.is_absolute() and '..' not in relative.parts:
                        route = (Path(native.parts[0]) / page_path(relative)).as_posix()
                        if page_aliases.get(route, route) == old:
                            origin = Path(native.parts[0]) / relative
                            if new != 'index.html' and not alias_home and (route != old or new != mapped(old, root_language)):
                                canonical_path = mapped(route, root_language)
                if canonical_path.endswith('/index.html'):
                    canonical_path = canonical_path[:-len('index.html')]
                page = set_canonical_url(page, canonical_path, site_url)
                language = old.split('/', 1)[0]
                if language in feeds and '</head>' in page:
                    href = html.escape(base + '/' + feeds[language], quote=True)
                    page = page.replace('</head>', f'<link rel="alternate" type="application/rss+xml" href="{href}">\n</head>', 1)
                if origin:
                    pages[canonical_path] = origin
                    if project is not None:
                        fields = articles.get(origin.as_posix(), {})
                        page = add_article_jsonld(page, project / origin, origin.parts[0],
                                                  base + '/' + quote(canonical_path) if base else '', fields)
            dst.write_text(page)
        elif src.suffix == '.css':
            dst.write_text(rewrite_css(src.read_text(), rewrite))
        elif src.name == 'sitemap.xml':
            def rewrite_location(match):
                url = match[2]
                rewritten = rewrite_url(url, old, new, root_language, sitemap_url or site_url,
                                        keep_language_home=keep_language_home, known_paths=known_paths,
                                        published_paths=files)
                return match[1] + rewritten + match[3]

            dst.write_text(LOC.sub(rewrite_location, src.read_text()))
        else:
            shutil.copy2(src, dst)
    favicon = outputs.get('assets/favicon.ico')
    theme_favicon = outputs.get('gitbook/images/favicon.ico')
    if favicon and theme_favicon:
        shutil.copy2(favicon, theme_favicon)
    if project is not None:
        machine_output = rendered / 'generated' if split_output else rendered
        machine_output.mkdir(exist_ok=True)
        if split_output and 'llms.txt' in outputs:
            shutil.copyfile(outputs['llms.txt'], machine_output / 'llms.txt')
        publish_machine_files(project.resolve(), machine_output, site_url or sitemap_url or '', pages, articles,
                              routes.get('navigation', ()), feeds=feeds)
        if split_output:
            outputs.update((file.relative_to(machine_output).as_posix(), file)
                           for file in machine_output.rglob('*') if file.is_file())
    if archive is not None:
        write_archive(archive, destination, outputs)
    return files


def set_canonical_url(page, canonical_path, site_url):
    canonical = html.escape(site_url.rstrip('/') + '/' + quote(canonical_path), quote=True)
    page = re.sub(r'<link\b(?=[^>]*\brel=["\']canonical["\'])[^>]*>', '', page, flags=re.I)
    if site_url:
        page = page.replace('</head>', f'<link rel="canonical" href="{canonical}">\n</head>', 1)
    return page


def publish_build(source, destination, default, site_url, sitemap_url, layout=None, *,
                  preview=False, project=None, archive=None):
    """Replace only the managed local output, after a complete build."""

    if destination.parent.is_symlink() or destination.is_symlink():
        raise ValueError('managed build paths must not be symlinks')
    destination.parent.mkdir(exist_ok=True)
    marker = destination.parent / '.language-build'
    if destination.exists() and (not destination.is_dir() or not marker.is_file()):
        raise ValueError('refusing to replace an unmanaged build directory: ' + str(destination))
    with tempfile.TemporaryDirectory(dir=destination.parent) as directory:
        staged, previous = Path(directory) / 'output', Path(directory) / 'previous'
        staged_archive = Path(directory) / 'book.tar.gz' if archive is not None else None
        files = finalize(source, staged, default, site_url, sitemap_url, layout,
                         preview=preview, project=project, archive=staged_archive)
        if staged.is_dir():
            if destination.exists():
                destination.rename(previous)
            try:
                staged.rename(destination)
            except OSError:
                if previous.exists():
                    previous.rename(destination)
                raise
            marker.touch()
        else:
            print('The archive preserves both URL spellings. Local preview requires a filesystem that keeps them distinct.')
        if staged_archive is not None:
            staged_archive.replace(archive)
    return files


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('native_output', type=Path, nargs='?', default=Path('_book'))
    parser.add_argument('published_output', type=Path, nargs='?')
    parser.add_argument('--config', type=Path)
    parser.add_argument('--site-url')
    parser.add_argument('--archive', type=Path)
    args = parser.parse_args()
    config_path = args.config or Path('site-layout.json')
    if args.config is None and not config_path.exists():
        config_path = Path('seenical.json')
    config = json.loads(config_path.read_text())
    if config_path.name == 'seenical.json':
        if config.get('template') != 'seenical' or config.get('repository_version') != 1:
            raise ValueError('unsupported Seenical site configuration')
        # The combined manifest uses the same public path rules as layout version 2.
        config['version'] = 2
    default = config['default_language']
    if default not in config['languages']:
        raise ValueError('default language is missing')
    for code, language in config['languages'].items():
        expected = '/' if code == config.get('legacy_root_language') else '/' + code + '/'
        if config.get('version') != 2:
            expected = '/' if code == default else '/' + code + '/'
        if not re.fullmatch(r'[a-zA-Z][a-zA-Z0-9-]*', code):
            raise ValueError('invalid language directory: ' + code)
        if language != {'source_dir': code, 'public_path': expected}:
            raise ValueError('expected a language directory and public path ' + expected)
        if not (args.native_output / code / 'index.html').is_file():
            raise ValueError('language homepage missing: ' + code)
    root_language = config.get('legacy_root_language')
    if root_language and root_language not in config['languages']:
        raise ValueError('legacy root language is missing')
    book = json.loads((config_path.parent / 'book.json').read_text())
    canonical_url, sitemap_url = publication_urls(book)
    site_url = args.site_url or canonical_url
    destination = args.published_output or Path('.build/_book')
    publish = finalize if args.published_output else publish_build
    layout = config if config.get('version') == 2 else None
    files = publish(args.native_output, destination, default, site_url, sitemap_url, layout,
                    preview=bool(layout) and os.environ.get('SEENICAL_PREVIEW_BUILD') == '1',
                    project=config_path.parent, archive=args.archive)
    if args.archive:
        print('Packaged the published site to {}'.format(args.archive))
    else:
        print('Published {} files to {}'.format(len(files), destination))


if __name__ == '__main__':
    main()
