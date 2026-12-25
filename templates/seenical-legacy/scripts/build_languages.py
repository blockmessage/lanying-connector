"""Build GitBook from a disposable source tree with language-local assets."""
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile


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
               'robots.txt', 'sitemap.xml', 'search_index.json', 'gitbook'}
    pages = {'.md', '.markdown', '.adoc', '.asciidoc', '.html', '.htm', '.xhtml'}
    for name in os.fsdecode(listing).split('\0'):
        if not name:
            continue
        path = Path(name)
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
                if name == 'assets/styles/website.css':
                    relative = os.path.relpath(shared, target.parent)
                    first, _, custom = target.read_bytes().partition(b'\n')
                    if first.rstrip(b'\r') == f'@import url("{relative}");'.encode():
                        target.write_bytes(shared.read_bytes() + (b'\n' + custom if custom else b''))
                continue
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(shared, target)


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
        prepare_sources(source, book)
        subprocess.run([*command, 'build'], cwd=book, check=True)
        output = source / '_book'
        previous = Path(directory) / 'previous'
        if output.is_symlink() or (output.exists() and not output.is_dir()):
            raise ValueError('Invalid native output directory')
        if output.exists():
            output.rename(previous)
        try:
            (book / '_book').rename(output)
        except OSError:
            if previous.exists():
                previous.rename(output)
            raise


if __name__ == '__main__':
    main(sys.argv[1:] or ['gitbook'])
