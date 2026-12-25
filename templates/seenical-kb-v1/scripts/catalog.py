"""Build directory indexes in GitBook's disposable source tree, then decorate its HTML."""
from collections import defaultdict
from dataclasses import dataclass, field
from html import escape
import json
import os
from pathlib import Path
import posixpath
import re
import tempfile
from typing import NamedTuple, Optional
from unicodedata import normalize
from urllib.parse import quote, unquote, urlsplit

PAGE_SIZE = 6
MARKDOWN_EXTENSIONS = ('.md', '.markdown', '.mdown')
ARTICLE_EXTENSIONS = (*MARKDOWN_EXTENSIONS, '.adoc', '.asciidoc')
PAGE_ROUTES_FILE = '.kb-page-routes.json'
STATIC_PAGES = '.kb-static-pages'


class Labels(NamedTuple):
    explore: str
    articles: str
    previous: str
    next: str
    language: str
    share: str
    copied: str
    copy_link: str
    home: str


# UI copy only. Section names and article text always come from the current book.
LABELS = {
    'zh-hans': Labels('浏览知识库', '本栏目文章', '上一页', '下一页', '语言', '分享', '链接已复制', '复制页面链接', '首页'),
    'zh-hant': Labels('瀏覽知識庫', '本欄目文章', '上一頁', '下一頁', '語言', '分享', '已複製連結', '複製頁面連結', '首頁'),
    'en': Labels('Explore the knowledge base', 'In this section', 'Previous', 'Next', 'Language', 'Share', 'Link copied', 'Copy page link', 'Home'),
    'ja': Labels('ナレッジベースを探す', 'このセクションの記事', '前へ', '次へ', '言語', '共有', 'リンクをコピーしました', 'ページのリンクをコピー', 'ホーム'),
}
class AppearanceLabels(NamedTuple):
    appearance: str
    system: str
    light: str
    dark: str


APPEARANCE = {
    'zh-hans': AppearanceLabels('外观', '跟随系统', '明亮', '黑暗'),
    'zh-hant': AppearanceLabels('外觀', '跟隨系統', '明亮', '深色'),
    'en': AppearanceLabels('Appearance', 'System', 'Light', 'Dark'),
    'ja': AppearanceLabels('外観', 'システム設定', 'ライト', 'ダーク'),
}


def read_book_config(folder):
    path = folder / 'book.json'
    return json.loads(path.read_text(encoding='utf-8')) if path.is_file() else {}


def localized_labels(code, defaults, edition):
    overrides = {}
    for config in (defaults, edition):
        overrides.update(config.get('pluginsConfig', {}).get('kb', {}).get('labels', {}))
    return tuple(
        type(labels)(*(escape(overrides.get(key, value)) for key, value in labels._asdict().items()))
        for labels in (LABELS.get(code, LABELS['en']), APPEARANCE.get(code, APPEARANCE['en']))
    )


LANGUAGE_SELECT_SCRIPT = re.compile(
    r'<script src="(?:/|(?:\.{1,2}/)*)gitbook/gitbook-plugin-versions-select/plugin\.js"></script>'
)
SIDEBAR_CREDIT = re.compile(r'<a\b[^>]*\bclass="gitbook-link"[^>]*>[^<]*</a>')


class Link(NamedTuple):
    path: Path
    title: str
    anchor: str = ''


@dataclass
class Page:
    actual: Optional[Path]
    fields: dict = field(default_factory=dict)
    trail: tuple = ()
    children: list = field(default_factory=list)
    title: str = ''


def is_directory_index(path):
    return path.stem in ('README', 'index')


def page_path(path):
    return path.with_name('index.html') if is_directory_index(path) else path.with_suffix('.html')


def route_key(path):
    # Compare canonical spellings without changing the published paths.
    return normalize('NFC', normalize('NFC', path.as_posix()).casefold())


def filesystem_collisions(directory, paths):
    """Use directory stand-ins to test whether the filesystem merges the given paths."""
    paths = tuple(dict.fromkeys(paths))
    if len(paths) < 2:
        return []
    directory.mkdir(parents=True, exist_ok=True)
    groups = defaultdict(list)
    with tempfile.TemporaryDirectory(dir=directory) as temporary:
        for path in paths:
            if path.is_absolute() or '..' in path.parts:
                raise ValueError('invalid path for filesystem probe: ' + str(path))
            entry = Path(temporary) / path
            entry.mkdir(parents=True, exist_ok=True)
            info = entry.stat()
            groups[(info.st_dev, info.st_ino)].append(path)
    return [group for group in groups.values() if len(group) > 1]


def href(current, target):
    relative = posixpath.relpath(target, current.parent)
    if target.name == 'index.html':
        relative = relative[:-len('index.html')] or './'
    return quote(relative, safe='/.')


def article_info(path, description=''):
    # YAML values come from GitBook's parser. Only use Markdown for the title and fallback.
    text = path.read_text(encoding='utf-8-sig').strip()
    text = re.sub(r'\A(?:---|= yaml =)[ \t]*\n.*?^(?:---|= yaml =|\.\.\.)[ \t]*(?:\n|$)', '',
                  text, count=1, flags=re.S | re.M)
    description = ' '.join(line.strip() for line in description.splitlines() if line.strip())
    heading = re.search(r'^#\s+(.+)', text, re.M)
    title = heading[1].strip() if heading else path.stem
    if not description:
        for para in re.split(r'\n\s*\n', re.sub(r'```.*?```|<!--.*?-->', '', text, flags=re.S)):
            lines = [s.strip() for s in para.splitlines() if s.strip() and not s.startswith(('#', '<', '![', '|'))]
            if lines:
                description = ' '.join(lines)
                break
    plain = re.sub(r'!?\[([^\]]*)\]\([^)]*\)', r'\1', description)
    plain = re.sub(r'<[^>]+>|[`*_]', '', plain).strip(' >')
    return title, plain[:217].rstrip() + '…' if len(plain) > 220 else plain


def index_cards(current, entries, catalog, pages, number, labels, at_home):
    def public_href(target):
        return href(page_path(current), page_path(target))

    cards = []
    for article in entries:
        kind = ' kb-directory' if is_directory_index(article.path) else ''
        description = catalog[article.path].fields.get('description')
        excerpt = f'<span>{escape(description)}</span>' if description else ''
        link = public_href(article.path) + escape(article.anchor)
        cards.append(f'<a class="kb-card{kind}" target="_self" href="{link}">'
                     f'<strong>{escape(article.title)}</strong>{excerpt}</a>')
    pager = ''
    if len(pages) > 1:
        prev = f'<a target="_self" rel="prev" href="{public_href(pages[number-1])}">← {labels.previous}</a>' if number else ''
        nxt = f'<a target="_self" rel="next" href="{public_href(pages[number+1])}">{labels.next} →</a>' if number + 1 < len(pages) else ''
        pager = f'<nav class="kb-pager">{prev}<span>{number+1} / {len(pages)}</span>{nxt}</nav>'
    return (f'<div class="kb-list"><h2>{labels.explore if at_home else labels.articles}</h2>'
            f'<div class="kb-grid">{"".join(cards)}</div>{pager}</div>')


def match_file_paths(folder, files, requested):
    spellings = defaultdict(list)
    for path in files:
        spellings[route_key(path)].append(path)

    matches = {}
    for path in requested:
        if path in files:
            matches[path] = path
            continue
        alternatives = spellings.get(route_key(path), ())
        if alternatives and (folder / path).is_file():
            for actual in alternatives:
                if (folder / path).samefile(folder / actual):
                    matches[path] = actual
                    break
    return matches


def check_article_routes(source, declared):
    seen = {}
    for path, actual in declared.items():
        route = page_path(path)
        first = seen.setdefault(route_key(route), path)
        first_source = declared[first]
        if first != path and not (source / first_source).samefile(source / actual):
            raise ValueError(f'Conflicting article output paths for {source.name}/{first} ({page_path(first)}) '
                             f'and {source.name}/{path} ({route})')


def pagination_paths(folder, count):
    for offset in range(PAGE_SIZE, count, PAGE_SIZE):
        yield folder / f'page-{offset // PAGE_SIZE + 1}.md'


def prepare_catalog(folder, files, labels, catalog, *, source=None, summary_path='SUMMARY.md',
                    shared_routes=(), home=Path('README.md'), ignored=()):
    summary = folder / summary_path
    if summary.resolve() != summary or folder.resolve() != folder:
        raise ValueError(f'Symlink in language source: {folder}')
    check_article_routes(source or folder, {path: page.actual for path, page in catalog.items()})
    static_routes = {path for path in files if path.suffix.lower() == '.html'} | set(shared_routes)
    owners = {route: route for route in static_routes}
    owners.update((page_path(path), path) for path in catalog)
    occupied = {route_key(route) for route in owners}
    occupied.update(route_key(page_path(p)) for p in files if p.suffix.lower() in ARTICLE_EXTENSIONS)
    reserved = {route_key(path) for path in ignored}
    for path, page in catalog.items():
        if path.suffix.lower() in MARKDOWN_EXTENSIONS:
            title, excerpt = article_info(folder / page.actual, page.fields.get('description', ''))
            page.fields.update(title=title, description=excerpt)
            page.title = page.title or title

    sections = [link for link in catalog[home].children
                if link.path != home and (is_directory_index(link.path) or catalog[link.path].children)]
    extra = []
    for parent, landing in list(catalog.items()):
        if not landing.children:
            if parent == home or is_directory_index(parent):
                landing.fields['inputs'] = [str(Path(folder.name) / item) for item in (summary_path, landing.actual)]
            continue
        pages = [parent]
        for candidate in pagination_paths(parent.parent, len(landing.children)):
            while (route_key(candidate) in reserved or route_key(page_path(candidate)) in occupied
                   or (folder / candidate).exists() or (folder / candidate).is_symlink()):
                candidate = candidate.with_name('index-' + candidate.name)
            pages.append(candidate)
            catalog[candidate] = Page(None, trail=landing.trail)
            occupied.add(route_key(page_path(candidate)))
            owners[page_path(candidate)] = candidate
        for number, current in enumerate(pages):
            entries = landing.children[number*PAGE_SIZE:(number+1)*PAGE_SIZE]
            fragment = index_cards(current, entries, catalog, pages, number, labels, parent == home)
            # A listing depends on its ordered links and the actual articles supplying its cards.
            inputs = [summary_path, landing.actual, *(catalog[link.path].actual for link in entries)]
            catalog[current].fields['inputs'] = [str(Path(folder.name) / path) for path in inputs]
            if number:
                title = f'{landing.title} · {number+1}'
                (folder / current).write_text(f'# {title}\n\n{fragment}\n')
                extra.append((current, title))
            else:
                with (folder / parent).open('a') as output:
                    output.write('\n\n' + fragment + '\n')
    if extra:
        with summary.open('a') as output:
            for path, title in extra:
                title = title.replace('[', r'\[').replace(']', r'\]')
                output.write(f'\n* [{title}](<{path.as_posix()}>)\n')
    return sections, owners


def translated_page(language, trail, documents):
    # Generated pages inherit their parent trail. A page number has no translation.
    for link in reversed(trail):
        route = page_path(link.path)
        if route in documents:
            return Path(language) / route
    return Path(language, 'index.html')


def icon(name, extra=''):
    return f'<i class="fa fa-{name}{extra}" aria-hidden="true"></i>'


def language_control(current, code, names, labels, translations, trail):
    if len(translations) == 1:
        return ''
    links = []
    for other, documents in translations.items():
        active = ' aria-current="true"' if code == other else ''
        target = current if code == other else translated_page(other, trail, documents)
        link = href(current, target)
        links.append(f'<a class="kb-trigger" lang="{other}" hreflang="{other}" href="{link}"{active}>'
                     f'{escape(names[other])}</a>')
    return f'<nav class="kb-langs" aria-label="{labels.language}">{"".join(links)}</nav>'


def appearance_control(labels):
    options = []
    for mode, symbol in (('system', 'desktop'), ('light', 'sun-o'), ('dark', 'moon-o')):
        selected = 'true' if mode == 'system' else 'false'
        options.append(f'<button type="button" class="kb-option" data-kb-mode="{mode}" aria-pressed="{selected}">'
                       f'{icon(symbol)}<span>{getattr(labels, mode)}</span></button>')
    return (f'<details class="kb-theme"><summary class="kb-trigger" data-label="{labels.appearance}" '
            f'aria-label="{labels.appearance}" title="{labels.appearance}">{icon("desktop", " kb-theme-icon")}</summary>'
            f'<div class="kb-menu" role="group" aria-label="{labels.appearance}">{"".join(options)}</div></details>')


def repository_control(configured_link):
    configured_link = configured_link or os.environ.get('KB_GITHUB_URL', '')
    if not configured_link and os.environ.get('GITHUB_REPOSITORY'):
        configured_link = 'https://github.com/' + os.environ['GITHUB_REPOSITORY']
    match = re.match(r'https://github\.com/[\w.-]+/[\w.-]+(?=/|$)', configured_link)
    if not match:
        return ''
    return (f'<a class="kb-trigger kb-github" href="{escape(match[0])}" aria-label="GitHub" title="GitHub" '
            f'target="_blank" rel="noopener noreferrer">{icon("github")}'
            '<span class="kb-trigger-text">GitHub</span></a>')


def brand_markup(native, code, path, config, logo, home):
    alt = escape(config['title'])
    brand_link = escape(logo.get('url') or home)
    image = logo.get('logo')
    if not image:
        return f'<a class="kb-brand" href="{brand_link}">{alt}</a>'
    uri = urlsplit(image)
    variant = None
    if not uri.netloc and not uri.scheme:
        local = Path(unquote(uri.path.lstrip('/')))
        if not (native / code / local).is_file():
            return f'<a class="kb-brand" href="{brand_link}">{alt}</a>'
        dark = local.with_name(local.stem + '-dark' + local.suffix)
        if (native / code / dark).is_file():
            variant = href(path, dark)
        image = href(path, local)
    classes = 'kb-brand'
    style = f' style="{escape(logo["logoStyle"])}"' if logo.get('logoStyle') else ''
    images = f'<img class="kb-logo-light" src="{escape(image)}" alt="{alt}"{style}>'
    if variant:
        classes += ' kb-has-dark'
        images += f'<img class="kb-logo-dark" src="{variant}" alt="{alt}"{style}>'
    return f'<a class="{classes}" href="{brand_link}">{images}</a>'


def add_headers(native, defaults, catalogs, names, *, navigation):
    aliases, articles = {}, {}
    native_documents = {
        code: {doc.relative_to(native) for doc in (native / code).rglob('*.html')}
        for code in catalogs
    }
    translations = {
        code: {page_path(path) for path, page in catalog.items()
               if page.actual is not None and Path(code) / page_path(path) in native_documents[code]}
        for code, (*_, catalog) in catalogs.items()
    }
    for code, (config, labels, appearance, sections, catalog) in catalogs.items():
        for path, entry in catalog.items():
            articles[(Path(code) / path).as_posix()] = entry.fields
        plugins = config.get('pluginsConfig', {})
        base_plugins = defaults.get('pluginsConfig', {})
        logo = {**base_plugins.get('logo', {}), **plugins.get('logo', {})}
        styles = {**defaults.get('styles', {}), **config.get('styles', {})}
        repo = plugins.get('edit-link', {}).get('base') or base_plugins.get('edit-link', {}).get('base', '')
        github = repository_control(repo)
        folder = native / code
        documents = {document.relative_to(code): native / document for document in native_documents[code]}
        article_routes = {page_path(source): source for source in catalog}
        source_by_document = {route: article_routes[route] for route in documents.keys() & article_routes.keys()}
        # GitBook addresses each page by its authored path, even when the
        # output filesystem stores it under a differently spelled parent.
        rendered_routes = match_file_paths(folder, documents, article_routes)
        # A wildcard may also hide the alternate pagination filename.
        for route in article_routes.keys() - rendered_routes.keys():
            path = article_routes[route]
            if catalog[path].actual is None:
                raise ValueError(f'GitBook did not render generated list {code}/{path}. Check ignore rules.')
        for route, actual in rendered_routes.items():
            if route != actual:
                aliases[(Path(code) / route).as_posix()] = (Path(code) / actual).as_posix()
                source_by_document.setdefault(actual, article_routes[route])
        for path, document in sorted(documents.items()):
            page = document.read_text()
            anchor = '<div class="body-inner">'
            if anchor not in page:
                continue
            current = Path(code) / path
            home = href(current, Path(code, 'index.html'))
            is_home = path == Path('index.html')
            source = source_by_document.get(path)
            entry = catalog.get(source)
            page_type = 'listing' if entry and (entry.children or entry.actual is None) else 'article'
            if is_home:
                page_type = 'home'
            home_active = ' aria-current="page"' if is_home else ''
            ancestry = [f'<a href="{home}" target="_self">{labels.home}</a>']
            nav = [f'<a href="{home}"{home_active}>{labels.home}</a>']
            trail = entry.trail if entry else ()
            current_section = next((item for item in sections if trail and item == trail[0]), None)
            for section in sections:
                active = ' aria-current="location"' if section is current_section else ''
                link = href(path, page_path(section.path)) + escape(section.anchor)
                nav.append(f'<a href="{link}"{active}>{escape(section.title)}</a>')
                if active:
                    ancestry.append(f'<a href="{link}" target="_self">{escape(section.title)}</a>')
            if page_type == 'article':
                section_tag = '<section class="normal markdown-section">'
                breadcrumb = f'<nav class="kb-breadcrumb" aria-label="{labels.explore}">{"".join(ancestry)}</nav>'
                page = page.replace(section_tag, section_tag + breadcrumb, 1)
            brand = brand_markup(native, code, path, {**defaults, **config}, logo, home)
            languages = language_control(current, code, names, labels, translations, trail)
            native_header, _, article = page.partition(anchor)
            page = SIDEBAR_CREDIT.sub('', native_header, count=1) + anchor + article
            page = LANGUAGE_SELECT_SCRIPT.sub('', page, count=1)
            domain, label = ('seenical.cn', '知可 Seenical') if code == 'zh-hans' else ('seenical.ai', 'Seenical.ai')
            footer = '<footer class="page-footer">'
            credit = f'<a href="https://{domain}" target="_blank" rel="nofollow noopener">{label}</a>'
            page = page.replace(footer, footer + credit, 1)
            share = (f'<button type="button" class="kb-share kb-trigger" aria-label="{labels.share}" '
                     f'title="{labels.share}" data-copied="{labels.copied}" data-copy="{labels.copy_link}">'
                     f'{icon("share-alt")}<span class="kb-trigger-text" aria-live="polite">{labels.share}</span></button>')
            origin = f' data-kb-source="{escape(source.as_posix())}"' if source else ''
            header = (f'<header class="kb-header" data-kb-page="{page_type}"{origin}><div class="kb-mast">{brand}'
                      f'{languages}<div class="kb-tools">{appearance_control(appearance)}{share}{github}</div></div>'
                      f'<nav class="kb-nav" aria-label="{labels.explore}">{"".join(nav)}</nav></header>')
            script = href(path, Path('assets/kb-controls.js'))
            # Run before stylesheets so a returning reader gets the saved colors on first paint.
            bootstrap = f'<script src="{script}"></script>'
            charset = '<meta charset="UTF-8">'
            if charset in page:
                page = page.replace(charset, charset + bootstrap, 1)
            else:
                page = page.replace('<head>', '<head>' + bootstrap, 1)
            style = href(path, Path('assets/kb.css'))
            site_style = href(path, Path(styles.get('website', 'styles/website.css')))
            stylesheet = f'<link rel="stylesheet" href="{site_style}">'
            insert_before = stylesheet if stylesheet in page else '</head>'
            page = page.replace(insert_before, f'<link rel="stylesheet" href="{style}">' + insert_before, 1)
            document.write_text(page.replace(anchor, header + anchor, 1), encoding='utf-8')
    if aliases or articles:
        with (native / PAGE_ROUTES_FILE).open('x', encoding='utf-8') as metadata:
            json.dump({'aliases': aliases, 'articles': articles, 'navigation': navigation}, metadata)
