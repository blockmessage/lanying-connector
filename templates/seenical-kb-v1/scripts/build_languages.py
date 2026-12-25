"""Build GitBook from a disposable source tree with language-local assets."""
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile

from catalog import (ARTICLE_EXTENSIONS, MARKDOWN_EXTENSIONS, PAGE_SIZE, STATIC_PAGES, Link, Page, add_headers,
                     filesystem_collisions, localized_labels, match_file_paths,
                     page_path, prepare_catalog, read_book_config)
from machine_index import check_public_ontology, publication_urls


def prepare_sources(source, book):
    source, book = source.resolve(), book.resolve()
    manifest = source / 'site-layout.json'
    if not manifest.exists():
        manifest = source / 'seenical.json'
    languages = json.loads(manifest.read_text())['languages']
    for code, settings in languages.items():
        if not re.fullmatch(r'[a-zA-Z][a-zA-Z0-9-]*', code) or settings['source_dir'] != code:
            raise ValueError(f'Invalid language source directory: {code}')

    skip = {'.git', '.build', '.gitbook-cli', '_book', 'node_modules', 'book.tar.gz'}
    shutil.copytree(source, book, symlinks=True, ignore=lambda folder, names: skip.intersection(names) if Path(folder) == source else ())
    # Keep the installed plugins available without copying them into every build.
    if (source / 'node_modules').is_dir():
        (book / 'node_modules').symlink_to((source / 'node_modules').resolve(), target_is_directory=True)

    # GitBook uses gitignore patterns in this order. An empty index also checks
    # tracked files against the rules before they can be inherited by a language.
    git_dir = book.parent / 'listing.git'
    subprocess.run(['git', 'init', '--bare', '--quiet', str(git_dir)], check=True)
    rules = ['--exclude-from=' + name for name in ('.ignore', '.gitignore', '.bookignore') if (book / name).is_file()]
    listing = subprocess.check_output(['git', '--git-dir', str(git_dir), '--work-tree', str(book),
                                       'ls-files', '--others', '-z', '--exclude=node_modules',
                                       '--exclude=_layouts', *rules], cwd=book)
    tooling = {'Makefile', 'book.json', 'book.js', 'seenical.json', 'site-layout.json', 'scripts', 'tests',
               'robots.txt', 'sitemap.xml', 'llms.txt', '_ontology', 'search_index.json', 'gitbook'}
    pages = {*ARTICLE_EXTENSIONS, '.html', '.htm', '.xhtml'}
    listed = [Path(name) for name in os.fsdecode(listing).split('\0') if name]
    for path in listed:
        top = path.parts[0]
        if top in languages or top in tooling or top.startswith('.') or path.suffix.lower() in pages:
            continue
        shared = book / path
        if shared.is_symlink() or not shared.is_file():
            continue
        for code in languages:
            target = book / code / path
            if target.resolve() != target:
                raise ValueError(f'Symlink in language asset path: {code}/{path}')
            if target.is_file():
                # Expand the old template's import before moving a language to /.
                # Only a publishable shared stylesheet can supply its contents.
                if path.as_posix() == 'assets/styles/website.css':
                    relative = os.path.relpath(shared, target.parent)
                    first, _, custom = target.read_bytes().partition(b'\n')
                    if first.rstrip(b'\r') == f'@import url("{relative}");'.encode():
                        target.write_bytes(shared.read_bytes() + (b'\n' + custom if custom else b''))
                continue
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(shared, target)

    # Root HTML and the language published at "/" use the same URL namespace.
    shared_html = {path for path in listed if path.parts[0] not in languages and path.suffix.lower() == '.html'}
    return {
        code: ([path.relative_to(code) for path in listed if path.parts[0] == code],
               shared_html if settings.get('public_path') == '/' else (), settings.get('public_path'))
        for code, settings in languages.items()
    }


def stage_static_pages(folder, staging, files, owners):
    """Keep local static HTML that GitBook would overwrite while rendering an article."""
    articles = {route for route, article in owners.items() if article.suffix.lower() in ARTICLE_EXTENSIONS}
    listed = {path for path in files if path.suffix.lower() == '.html'}
    if not listed or not articles:
        return []
    # Git can precompose names on macOS. GitBook copies using the on-disk spelling.
    available = {path.relative_to(folder) for path in folder.rglob('*')
                 if path.suffix.lower() == '.html' and (path.is_file() or path.is_symlink())}
    static = set(match_file_paths(folder, available, listed).values()) - articles
    collisions = filesystem_collisions(folder, sorted(articles | static))
    # GitBook's ignore matcher ignores case, even on a case-sensitive volume.
    excluded = {route.as_posix().casefold() for group in collisions if articles.intersection(group)
                for route in static.intersection(group)}
    staged = []
    for route in sorted(static):
        if route.as_posix().casefold() not in excluded:
            continue
        original = folder / route
        if original.is_symlink():
            raise ValueError('symlink in static page path: ' + str(route))
        target = staging / route
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(original, target)
        staged.append(route)
    return staged


def exclude_static_copies(book, paths):
    if not paths:
        return
    rules = ['/.bookignore']
    for path in sorted(paths):
        name = path.as_posix()
        if '\n' in name or '\r' in name:
            raise ValueError(f'static page path cannot be written to .bookignore: {name!r}')
        # GitBook 3.2.3 uses wildcards for *, but treats ? and brackets literally.
        rules.append('/' + name.replace('*', r'\*'))
    ignore = book / '.bookignore'
    previous = ignore.read_bytes() if ignore.is_file() else b''
    replacement = book.parent / 'bookignore'
    replacement.write_bytes(previous + ('\n' + '\n'.join(rules) + '\n').encode('utf-8'))
    replacement.replace(ignore)


def read_public_sources(book, language_files, reader):
    """Remove hidden documents from the disposable build tree before GitBook copies assets."""
    inputs = {}
    ignored = {}
    for code, (paths, _, _) in language_files.items():
        folder = book / code
        if folder.resolve() != folder:
            raise ValueError(f'Symlink in language source: {code}')
        # Git and GitBook interpret ignore globs differently. Remove ignored articles
        # from the staging tree by filename before GitBook can copy them as assets.
        listed = {p for p in paths if p.suffix.lower() in ARTICLE_EXTENSIONS}
        local = {p.relative_to(folder) for p in folder.rglob('*')
                 if p.suffix.lower() in ARTICLE_EXTENSIONS and (p.is_file() or p.is_symlink())}
        ignored[code] = local - set(match_file_paths(folder, local, listed).values())
        for path in ignored[code]:
            (folder / path).unlink()
        for path in listed:
            document = folder / path
            if document.resolve() != document:
                raise ValueError(f'Symlink in Markdown source: {code}/{path}')
        inputs[code] = {'articles': sorted(map(str, listed)), 'ignored': sorted(map(str, ignored[code])),
                        'extensions': ARTICLE_EXTENSIONS, 'pageSize': PAGE_SIZE}
    summaries = book.parent / 'summaries.json'
    subprocess.run(['node', str(reader), str(book), str(summaries)], input=json.dumps(inputs),
                   text=True, check=True)
    editions = json.loads(summaries.read_text(encoding='utf-8'))
    for code in language_files:
        edition = editions[code]
        folder = book / code
        summary = folder / edition['summary']
        if edition['rewrite'] is not None:
            if summary.resolve() != summary or summary.suffix.lower() not in MARKDOWN_EXTENSIONS:
                raise ValueError(f'Cannot safely filter {code}/{edition["summary"]}')
            summary.write_text(edition['rewrite'], encoding='utf-8')
        if edition['removed']:
            print(f'Filtered {edition["removed"]} non-public or missing entries from {code}/{edition["summary"]}')
        def link(item):
            return Link(Path(item['path']), item['title'], item['anchor'])

        pages = {}
        for path, item in edition.pop('sources').items():
            pages[Path(path)] = Page(Path(path), item['fields'], tuple(map(link, item['trail'])),
                                     list(map(link, item['children'])), item.get('title', ''))
        edition['pages'] = pages
        # GitBook also copies unlisted Markdown as static assets.
        keep = set(pages) | {Path(edition['summary'])}
        unlisted = set(map(Path, inputs[code]['articles'])) - keep
        for path in unlisted:
            (folder / path).unlink()
        edition['excluded'] = ignored[code] | unlisted
        edition['reserved'] = edition['excluded'] | set(map(Path, edition['ignoredListings']))
    return editions


def main(command):
    source = Path.cwd()
    work = source / '.build'
    if work.is_symlink():
        raise ValueError('The build directory must not be a symlink')
    work.mkdir(exist_ok=True)
    if '/' in command[0]:
        command = [str(Path(command[0]).resolve()), *command[1:]]
    with tempfile.TemporaryDirectory(dir=work) as directory:
        book = Path(directory) / 'source'
        language_files = prepare_sources(source, book)
        editions = read_public_sources(book, language_files, source / 'scripts/read_summary.js')
        excluded, excluded_urls = set(), set()
        navigation = []
        defaults = read_book_config(book)
        catalogs = {}
        static_copies = []
        static_pages = Path(directory) / STATIC_PAGES
        if (book / STATIC_PAGES).exists() or (book / STATIC_PAGES).is_symlink():
            raise ValueError(f'{STATIC_PAGES} is reserved for intermediate static output')
        for code, (paths, shared_routes, public_path) in language_files.items():
            folder = book / code
            config = read_book_config(folder)
            labels, appearance = localized_labels(code, defaults, config)
            edition = editions[code]
            pages = edition['pages']
            home = Path(edition['readme'])
            sections, owners = prepare_catalog(folder, paths, labels, pages, source=source / code,
                                               summary_path=edition['summary'], shared_routes=shared_routes,
                                               home=home, ignored=edition['reserved'])
            homepage = Link(home, pages[home].title)
            for link in [homepage, *pages[home].children]:
                navigation.append(((Path(code) / link.path).as_posix(), link.title, link.anchor))
            for path in edition['excluded']:
                excluded.add((Path(code) / path).as_posix())
                route = page_path(path)
                # A generated landing page or another public file may own the same URL.
                if route not in owners:
                    url = public_path + route.as_posix()
                    excluded_urls.update((url, url.removesuffix('/index.html')))
            catalogs[code] = (config, labels, appearance, sections, pages)
            static_copies.extend(Path(code) / route for route in
                                 stage_static_pages(folder, static_pages / code, paths, owners))
        site_url, sitemap_url = publication_urls(defaults)
        check_public_ontology(source, excluded, excluded_urls, site_url or sitemap_url or '')
        exclude_static_copies(book, static_copies)
        subprocess.run([*command, 'build'], cwd=book, check=True)
        native = book / '_book'
        # Shared root files and Markdown in asset directories can also be copied by GitBook.
        for item in native.rglob('*'):
            if item.suffix.lower() in ARTICLE_EXTENSIONS and item.is_file():
                item.unlink()
        add_headers(native, defaults, catalogs, {code: edition['name'] for code, edition in editions.items()},
                    navigation=navigation)
        if static_pages.exists():
            static_pages.rename(native / STATIC_PAGES)
        output = source / '_book'
        previous = Path(directory) / 'previous'
        if output.is_symlink() or (output.exists() and not output.is_dir()):
            raise ValueError('Invalid native output directory')
        if output.exists():
            output.rename(previous)
        try:
            native.rename(output)
        except OSError:
            if previous.exists():
                previous.rename(output)
            raise


if __name__ == '__main__':
    main(sys.argv[1:] or ['gitbook'])
