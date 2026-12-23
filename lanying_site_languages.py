"""Site language configuration and GitBook repository updates."""
import base64
import copy
import hashlib
import json
import logging
import posixpath
import re
import subprocess
import tempfile
import time
from pathlib import Path, PurePosixPath
from urllib.parse import quote, unquote, urlsplit

import requests

LEGACY_SUMMARY_FORMATTER = 'ae98b52eabcc62fd53b98d47285fdd648479148d43b54d3788a00e7d242f424a'
REPOSITORY_VERSION = 1
PATCH_LEVEL = 2
# Official workflows shipped by the flat GrowAI template, including releases before the footer plugin.
FLAT_WORKFLOWS = {
    '6c6191359d1167861fd2ef75c0a3992ecc53c6d6ee8e3f123daca5bec7082cad',
    '750d818ea7cb0056c67674c4be67e6928aab9fa935535f6e73085b232555fe52',
    'a4be0f29aaa1a4eac27f7a8c623ed282f69ec16e52086d7c1658a4b3afeb2433',
    'b5ce5a73d237d1f460b977a98db59b109ff2b267069add454fc83f5577b468dd',
    'c290c8a913dc22a9504eefee1882663057ea15d68895fbd0e40a46ecdb9aae65',
    'd28c649e7b475f456466d09a48ee70f39748d1a15fb93a9e4e769c9ef2512393',
}
OFFICIAL_GITIGNORE = {'c9935936fb112b4df21854f265e3edd51ced99e3', '6349fc6ab52f9fdc80033203cb67630e33130a07'}
# The KB Makefile bypasses these files even though they remain in the repository.
LEGACY_SUMMARY = {
    'scripts/subdirectory_summary.py': {'73c1bc6dff5661be5c1325de733ef3deea3f6a65',
                                        '1f6bd24de9bb22264f7edfa9a8b0cb5955a7e2bd'},
    'scripts/subdirectory_summary.html': {'f724d8d08faa6348effccc0a0035e016555ccbe4'},
    'scripts/subdirectory_summary_link.html': {'3daae3b16681e40ee886538bab3eac5bd73dd3ce'},
}
# The language builder excludes scripts/ and tests/. Only skip known GrowAI tooling.
FLAT_TOOLS = {
    **LEGACY_SUMMARY,
    'scripts/subdirectory_summary.escript': {
        '3be9b203bd6a9924871a20c59d9125f0688cd675', '89aef3460e1cb5a7a4dd2e9f6ec8bc6172fa614d',
        'a4c5f4bfe0f25d65b33208bd2fbfb9d380aa441c', 'b80767fe0aedf12699692bf1814adfda3aea1371',
        'd7b81d467b615ded72b2cb7bfb1515e7c01e2461', 'e8e7cdbb974fb7ee056810175885d3ce890dec3a'},
    'scripts/gitbook_text_replace.escript': {
        'c0ad0e9c939ef2d1d40487dc2475af487b31ad74', '82f3c2cbd18c5b8a4f806ad62ac7928e14cce508'},
    'tests/test_subdirectory_summary.py': {'83a598ae28837a1ac63f3ce43362e4ed910dda87'},
}
# Existing flat build files that may be replaced by their multilingual equivalents.
FLAT_BUILD_FILES = {
    '8d720d16e834eb2530544769170ca42ac37bb622bf04c43bd9ef3626df47551c',
    'a3421d40c33df420937aa7707d8b72f77d3a5804f13894ac3ef3a8665b0b3c2c',
    'ae98b52eabcc62fd53b98d47285fdd648479148d43b54d3788a00e7d242f424a',
    'd1f913c3b5e5d389d368d60228c47eb096fb7e993fa1dcee4302221870a00e39',
    'd787a325e42693e6f89e328dd1a57ec0c08a0f8d55c6aec2b880771950d0ccc2',
    'db6eebc0a04b33351a639e4c28ee63e903ab1ab5b80860f0484008fe23560597',
}
TEMPLATE_PATCH_MESSAGE = 'Update Seenical site template'
SEENICAL_PLUGIN = 'seenical@^1.0.2'
LANGUAGES = {'zh-hans': '简体中文', 'zh-hant': '繁體中文', 'en': 'English', 'ja': '日本語'}
SEENICAL_HOME_LABELS = {'zh-hans': '首页', 'zh-hant': '首頁', 'en': 'Home', 'ja': 'ホーム'}
KB_SECTIONS = {
    'wiki': {'zh-hans': '产品百科', 'zh-hant': '產品百科', 'en': 'Wiki', 'ja': '製品情報'},
    'compare': {'zh-hans': '方案比较', 'zh-hant': '方案比較', 'en': 'Compare', 'ja': '比較'},
    'pricing': {'zh-hans': '定价与配额', 'zh-hant': '定價與配額', 'en': 'Pricing', 'ja': '料金'},
    'qa': {'zh-hans': '选型问答', 'zh-hant': '選型問答', 'en': 'Q&A', 'ja': 'よくある質問'},
    'integrations': {'zh-hans': '生态集成', 'zh-hant': '生態整合', 'en': 'Integrations', 'ja': '連携'},
    'solutions': {'zh-hans': '解决方案', 'zh-hant': '解決方案', 'en': 'Solutions', 'ja': 'ソリューション'},
    'glossary': {'zh-hans': '术语表', 'zh-hant': '術語表', 'en': 'Glossary', 'ja': '用語集'},
    'news': {'zh-hans': '产品动态', 'zh-hant': '產品動態', 'en': 'News', 'ja': 'お知らせ'},
}
COPY_FIELDS = ('title', 'meta_keywords', 'copyright', 'footer_note', 'hook_sentence_slogan',
               'hook_sentence_image', 'official_website_url', 'lanying_link')
URL_FIELDS = {'hook_sentence_image', 'official_website_url', 'lanying_link'}
# Only build tooling is copied when the administrator explicitly adds a language.
TEMPLATE_REPOSITORY = 'lanying-ai/seenical-gitbook'
TEMPLATE_API = f'https://api.github.com/repos/{TEMPLATE_REPOSITORY}'
# Flat-site upgrades copy a fixed file list. Keep that builder and its workflow
# together at the last compatible revision before the eight-section template.
LEGACY_TEMPLATE_REF = 'd75451318b6f59abd44a62fda0d10d4d7fcc2489'
# Official zh-hans subtree IDs, not commit IDs. A retry can cross a template
# release, but must never remove a directory containing a customer's edits.
KNOWN_CHINESE_SEEDS = {
    '5b62660d932483bc3669ab33bf47d00645563d93',  # 502dcee
    'fc0831633f71b065734f8e77fe7d52cfe616d6f2',  # 0205398
    '834dc729533ed0bc4893b91676859e01ec24750c',  # d754513
    'f5f5f7a8226df51883562b63d290193db43f0e39',  # KB template v1
}
# Official build.yml before and after the deployment-wait change.
LEGACY_WORKFLOW_SHA256 = '64e2d51eb76f81357df9cd3d8a812cce493a0c849187d93eb30c4928cca2cc3b'
GITHUB_WAIT_WORKFLOW_SHA256 = '77b689a22915a53587eb1d50b42c6689d9defd4bb31d5ab395b62915080a2548'
# Immutable file object from seenical-gitbook, independent of the template branch tip.
CONNECTOR_WAIT_WORKFLOW_SHA256 = '6aebd29f63297cb83d24259c4f763bd7daeb3fc64006a754728786d2e2b37ab4'
QUEUED_WAIT_WORKFLOW_SHA256 = '89b580d066372ffdd11dd742243dc9a58cbc295e990733f25ecacfc27a9529f9'
LONG_WAIT_WORKFLOW_SHA256 = 'f59e594889807f1d41e50ca1ae704bbd4af70c3d1360045e0ab7935eeca3525a'
SUBMIT_ONLY_WORKFLOW_SHA256 = '910fb9c040671e341d87f18e06558745b711f39e445dff83d43d999985744aca'
SUBMIT_WORKFLOW_BLOB = 'a30e95a81b642ad6c9f698e0004c3767df4ebecd'
COMBINED_LAYOUT_REF = '6b9463cc777603edf4577b4406d2d594f81fb307'
# The three official pre-manifest builders share main(), but render different public URLs.
LEGACY_LAYOUT_BUILDERS = {
    'ff642382573b7e7715b39ed3adc5b4a0248bd882763f23f044867cfdda57b762',
    '7d89d35eba756ff29e7ae8b263fcd91f9844adf1fe45c6b1f6df55b7ca636119',
    'ecfc1e6dc62f2ad6f54ec7fe2f4ea21ca6edd8ba8d347a9cd8aeb02487e3ffac',
}
COMBINED_LAYOUT_BUILDER = '496b254c1f6296760bde64ac56d8c61cc7b19be975d634ac27f614ca80c46760'
# Official pre-manifest renderers can also have the newer manifest-reading main().
MIGRATED_LAYOUT_BUILDERS = {
    '976667d714b3b31d38ed5bb42b83d7d571b06c5e6571fdffadc166bf8f0e0ef4',
    'a6495dbae3e62b65f7237eae1e180b31e43fe4024353b98e21d31ece3d623b7a',
}
LEGACY_ASSET_COLLISION = b"""        if new in files:
            raise ValueError('output collision: ' + new)
"""
LOCAL_ASSET_PRECEDENCE = b"""        if new in files:
            if item.suffix.lower() in ('.html', '.htm', '.xhtml', '.md', '.markdown', '.adoc', '.asciidoc'):
                raise ValueError('page collision: ' + files[new] + ' and ' + old)
            # The language-local file wins even if the shared file is visited last.
            if old == new:
                continue
"""
LEGACY_NAMESPACE_SCAN = b'    for sibling in source.iterdir():\n'
LANGUAGE_NAMESPACE_SCAN = LEGACY_NAMESPACE_SCAN + b"""        if layout and 'languages' in layout and sibling.name not in layout['languages']:
            continue
"""
TEMPLATE_MAKEFILE_SHA256 = '9c29425a7cea3dfe52ffc1791748d8f20e94976ced0a92c7713c82bb41d97a4a'
STAGED_MAKEFILE_SHA256 = '7fd28d48b47c55ff44f80b0e9d1fd0cd1bfb2e4a4eaf39b12c21bfc7041524d2'
NATIVE_BUILD_SCRIPT = 'scripts/build_languages.py'
NATIVE_BUILD_BLOB = 'a370634b3376d9bafd3a8f25a11abd5f32fd843f'
SELECTOR_RENDERER = '38fd0851464ce992813e8bf1fcd5b1bb6706b78f61974c168c18c26ba82e4ae0'
SELECTOR_PLUGIN = 'versions-select@^0.1.1'
FLOATING_CALL = b'page = add_language_navigation(page, new, canonical_path, languages, site_url)'
SELECTOR_CALL = FLOATING_CALL.replace(b'canonical_path, languages,', b'canonical_path, {},')
COPY_CALL = b'shutil.copy2(src, dst)'
SELECTOR_COPY = b'copy_language_selector_asset(src, dst)'
# Keep versions-select's own choice of destination, including its includeFilepath option.
SELECTOR_ASSET_HELPER = b'''

def copy_language_selector_asset(src, dst):
    shutil.copy2(src, dst)
    if src.parts[-3:] != ('gitbook', 'gitbook-plugin-versions-select', 'plugin.js'):
        return
    script = dst.read_text()
    assignment = 'window.location.href = version.includeFilepath ? (version.value + filePath) : version.value;'
    if script.count(assignment) != 1:
        return
    redirect = assignment.replace('window.location.href =', 'var target =', 1) + """
      var token = new URLSearchParams(window.location.search).get('cdn_token');
      if (token) {
        var url = new URL(target, window.location.href);
        if (url.origin === window.location.origin) {
          if (url.searchParams.get('cdn_token') !== token) {
            url.searchParams.set('cdn_token', token);
            target = url.href;
          }
        } else if (version.includeFilepath && url.searchParams.get('cdn_token') === token) {
          url.searchParams.delete('cdn_token');
          target = url.href;
        }
      }
      window.location.href = target;"""
    dst.write_text(script.replace(assignment, redirect))
'''
TOOLING = {'.github', '.gitignore', '.bookignore', 'AGENTS.md', 'Makefile', 'book.json', 'scripts', 'tests', 'README-GrowAI.md'}
CSS_RELATIVE_MEDIA = re.compile(
    r'''/\*.*?\*/|url\(\s*(['"]?)(\.\./\.\./[^'")]+?)\1\s*\)''', re.IGNORECASE | re.DOTALL)
CSS_MEDIA_SUFFIXES = {'.svg', '.png', '.jpg', '.jpeg', '.gif', '.webp', '.ico', '.avif', '.bmp',
                      '.woff', '.woff2', '.ttf', '.otf', '.eot'}


class SiteLayoutError(ValueError):
    def __init__(self, filename, reason):
        self.filename = filename
        self.reason = reason
        super().__init__(f'{filename}: {reason}')


def validate_language_layout(layout, filename):
    languages = layout.get('languages')
    if not isinstance(languages, dict) or not languages:
        raise SiteLayoutError(filename, 'languages')
    default = layout.get('default_language')
    if not isinstance(default, str) or default not in languages:
        raise SiteLayoutError(filename, 'default_language')
    root = layout.get('legacy_root_language', '')
    if not isinstance(root, str) or (root and root not in languages):
        raise SiteLayoutError(filename, 'legacy_root_language')
    for code, entry in languages.items():
        if not re.fullmatch(r'[a-zA-Z][a-zA-Z0-9-]*', code) or not isinstance(entry, dict) or entry.get('source_dir') != code:
            raise SiteLayoutError(filename, 'source_dir')
        if entry.get('public_path') != ('/' if code == root else f'/{code}/'):
            raise SiteLayoutError(filename, 'public_path')
        if entry.keys() - {'source_dir', 'public_path'}:
            raise SiteLayoutError(filename, 'language_fields')


def read_repository_manifest(repository, parent, *, optional_identity=False, base_dir=''):
    raw = repository.read(posixpath.join(base_dir, 'seenical.json'), parent, optional=True)
    if raw is None:
        return {}
    try:
        manifest = json.loads(raw)
    except (ValueError, UnicodeDecodeError):
        if optional_identity:
            return {}
        raise SiteLayoutError('seenical.json', 'json') from None
    if optional_identity and (not isinstance(manifest, dict) or manifest.get('template') != 'seenical'):
        return {}
    if not isinstance(manifest, dict):
        raise SiteLayoutError('seenical.json', 'object')
    version = manifest.get('repository_version')
    if type(version) is not int or version < 0:
        raise SiteLayoutError('seenical.json', 'repository_version')
    level = manifest.get('patch_level', 0)
    if type(level) is not int or level < 0:
        raise SiteLayoutError('seenical.json', 'patch_level')
    if manifest.get('template') != 'seenical':
        raise SiteLayoutError('seenical.json', 'template')
    if version > REPOSITORY_VERSION:
        raise ValueError(f'This site needs a newer Connector (repository version {version}).')
    return manifest


def read_site_layout(repository, parent, site, *, base_dir=''):
    # The template builder also reads site-layout.json first when both files exist.
    try:
        legacy = repository.json(posixpath.join(base_dir, 'site-layout.json'), parent, optional=True)
    except (json.JSONDecodeError, UnicodeDecodeError):
        raise SiteLayoutError('site-layout.json', 'json') from None
    if legacy is not None and not isinstance(legacy, dict):
        raise SiteLayoutError('site-layout.json', 'object')
    manifest = None
    if site.get('site_template') == 'seenical':
        manifest = read_repository_manifest(repository, parent, base_dir=base_dir)
    elif legacy is None:
        # An adopted branch can be published before its site settings are saved.
        if (site.get('site_languages') or {}).get('overrides'):
            manifest = read_repository_manifest(repository, parent, base_dir=base_dir)
        else:
            manifest = read_repository_manifest(repository, parent, optional_identity=True, base_dir=base_dir) or None
    elif (site.get('site_languages') or {}).get('overrides') and repository.read(posixpath.join(base_dir, 'seenical.json'), parent, optional=True) is None:
        manifest = {}
    if legacy is not None:
        if type(legacy.get('version')) is not int or (manifest and legacy['version'] != 2):
            raise SiteLayoutError('site-layout.json', 'version')
        if legacy['version'] == 2:
            validate_language_layout(legacy, 'site-layout.json')
        return legacy, 'site-layout.json', manifest
    if not manifest:
        return None, 'site-layout.json', manifest
    if manifest['repository_version'] != 1:
        raise SiteLayoutError('seenical.json', 'repository_version')
    validate_language_layout(manifest, 'seenical.json')
    layout = {'version': 2, 'languages': manifest['languages'], 'default_language': manifest['default_language'],
              'legacy_root_language': manifest.get('legacy_root_language', '')}
    return layout, 'seenical.json', manifest


def updated_deployment_workflow(repository, workflow, branch):
    if not workflow:
        return
    master_trigger = b'      - master\n'
    site_trigger = f'      - {branch}\n'.encode()
    normalized = workflow.replace(site_trigger, master_trigger, 2)
    if normalized != workflow and normalized.replace(master_trigger, site_trigger, 2) != workflow:
        return
    if hashlib.sha256(normalized).hexdigest() not in (LEGACY_WORKFLOW_SHA256, GITHUB_WAIT_WORKFLOW_SHA256,
                                                       CONNECTOR_WAIT_WORKFLOW_SHA256, QUEUED_WAIT_WORKFLOW_SHA256,
                                                       LONG_WAIT_WORKFLOW_SHA256, SUBMIT_ONLY_WORKFLOW_SHA256):
        return
    blob = Repository(TEMPLATE_API, repository.headers).request(
        'GET', f'git/blobs/{SUBMIT_WORKFLOW_BLOB}', missing_ok=True)
    if blob is None:
        # Connector can be deployed before the new template. Recheck on the next sync.
        return
    updated = base64.b64decode(blob['content'])
    if normalized != workflow:
        updated = updated.replace(master_trigger, site_trigger, 2)
    return updated


def json_bytes(value):
    return (json.dumps(value, indent=4, ensure_ascii=False) + '\n').encode()


def layout_patch_v1(repository, parent, manifest, layout, workflow, script, *, upgrade_builder=False):
    ignore = repository.read('.bookignore', parent, optional=True)
    if ignore is None:
        # Creating a new ignore file could change the build rules of a customized repository.
        logging.info('Skipping repository patch 1: the template .bookignore is missing.')
        return {}
    script_path = 'scripts/language_layout.py'
    original = original_asset_policy(original_selector_renderer(script))
    digest = hashlib.sha256(original).hexdigest()
    makefile = repository.read('Makefile', parent, optional=True) or b''
    if ((digest != COMBINED_LAYOUT_BUILDER and not (upgrade_builder and digest in LEGACY_LAYOUT_BUILDERS))
            or hashlib.sha256(makefile).hexdigest() not in (TEMPLATE_MAKEFILE_SHA256, STAGED_MAKEFILE_SHA256)
            or b'site-layout.json' in workflow):
        logging.info('Skipping repository patch 1: nonstandard layout build.')
        return {}
    fields = {key: value for key, value in layout.items() if key != 'version'}
    if {'template', 'repository_version', 'patch_level', 'language_selector_signature'} & fields.keys() or any(
            fields[key] != manifest[key] for key in fields.keys() & manifest.keys()):
        logging.info('Skipping repository patch 1: conflicting layout and manifest fields.')
        return {}
    entries = {}

    def put(path, content):
        entries[path] = content

    if digest in LEGACY_LAYOUT_BUILDERS:
        official = Repository(TEMPLATE_API, repository.headers).read(script_path, COMBINED_LAYOUT_REF)
        main = b'\ndef main():\n'
        # Keep the site's renderer; replace just its configuration-reading entry point.
        put(script_path, script[:script.index(main)] + official[official.index(main):])
    if b'/seenical.json' not in ignore.splitlines():
        separator = b'\n' if ignore and not ignore.endswith(b'\n') else b''
        put('.bookignore', ignore + separator + b'/seenical.json\n')
    put('seenical.json', json_bytes({**manifest, 'template': 'seenical', 'repository_version': 1, **fields}))
    entries['site-layout.json'] = None
    return entries


def managed_versions(book):
    versions = book.get('pluginsConfig', {}).get('versions', {})
    if not isinstance(versions, dict) or versions.keys() - {'type', 'options'} or versions.get('type', 'languages') != 'languages':
        return False
    options = versions.get('options', [])
    if not isinstance(options, list):
        return False
    paths = {label: ('/', f'/{code}/') for code, label in LANGUAGES.items()}
    for option in options:
        if not isinstance(option, dict) or option.keys() != {'text', 'value'}:
            return False
        if not isinstance(option['text'], str) or option['value'] not in paths.get(option['text'], ()):
            return False
    return True


def with_language_selector(script):
    return script.replace(FLOATING_CALL, SELECTOR_CALL, 1).replace(COPY_CALL, SELECTOR_COPY, 1).replace(
        b'\ndef add_language_navigation(', SELECTOR_ASSET_HELPER + b'\ndef add_language_navigation(', 1)


def original_selector_renderer(script):
    if SELECTOR_ASSET_HELPER not in script:
        return script
    original = script.replace(SELECTOR_ASSET_HELPER, b'', 1).replace(SELECTOR_COPY, COPY_CALL, 1).replace(SELECTOR_CALL, FLOATING_CALL, 1)
    return original if with_language_selector(original) == script else script


def with_asset_precedence(script):
    return script.replace(LEGACY_ASSET_COLLISION, LOCAL_ASSET_PRECEDENCE, 1).replace(
        LEGACY_NAMESPACE_SCAN, LANGUAGE_NAMESPACE_SCAN, 1)


def original_asset_policy(script):
    if LOCAL_ASSET_PRECEDENCE not in script:
        return script
    original = script.replace(LOCAL_ASSET_PRECEDENCE, LEGACY_ASSET_COLLISION, 1).replace(
        LANGUAGE_NAMESPACE_SCAN, LEGACY_NAMESPACE_SCAN, 1)
    return original if with_asset_precedence(original) == script else script


def known_layout_builder(script):
    original = original_asset_policy(original_selector_renderer(script))
    digest = hashlib.sha256(original).hexdigest()
    return digest in LEGACY_LAYOUT_BUILDERS or digest in MIGRATED_LAYOUT_BUILDERS or digest == COMBINED_LAYOUT_BUILDER


def patch_asset_precedence(script):
    if LEGACY_ASSET_COLLISION in script and known_layout_builder(script):
        return with_asset_precedence(script)
    return script


def patch_native_build(repository, parent, changes):
    makefile = repository.read('Makefile', parent, optional=True) or b''
    if hashlib.sha256(makefile).hexdigest() != TEMPLATE_MAKEFILE_SHA256:
        return
    if repository.read(NATIVE_BUILD_SCRIPT, parent, optional=True) is not None:
        return
    template = Repository(TEMPLATE_API, repository.headers)
    blob = template.request('GET', f'git/blobs/{NATIVE_BUILD_BLOB}', missing_ok=True)
    if blob is None:
        return
    changes[NATIVE_BUILD_SCRIPT] = base64.b64decode(blob['content'])
    changes['Makefile'] = makefile.replace(
        b'build:\n\t$(GITBOOK) build\n\t$(MAKE) refine',
        b'build: build-native\n\t$(MAKE) refine\n\n.PHONY: build-native\nbuild-native:\n\tpython3 scripts/build_languages.py $(GITBOOK)')


def upgraded_selector_renderer(script):
    if not known_layout_builder(script):
        return None
    if SELECTOR_ASSET_HELPER in script:
        return script
    if FLOATING_CALL in script:
        return with_language_selector(script)
    renderer = script.partition(b'\ndef main():')[0]
    if hashlib.sha256(original_asset_policy(renderer)).hexdigest() == SELECTOR_RENDERER:
        return script
    return None


def patch_language_selector(book, local_books, layout, primary, script, changes):
    """Update the official selector and retire the old floating UI as one patch."""
    if len(layout['languages']) < 2 or not layout['languages'].keys() <= LANGUAGES.keys():
        return
    plugins = book.get('plugins')
    if not isinstance(plugins, list):
        return
    selectors = [p for p in plugins if p.split('@', 1)[0].lstrip('-') == 'versions-select']
    if selectors not in ([], [SELECTOR_PLUGIN]) or not all(managed_versions(b) for b in [book, *local_books.values()]):
        logging.info('Preserving custom site language selector.')
        return
    updated_script = upgraded_selector_renderer(script)
    if updated_script is None:
        logging.info('Preserving language navigation in a custom site renderer.')
        return
    if updated_script != script:
        changes['scripts/language_layout.py'] = updated_script
    if not selectors:
        plugins.append(SELECTOR_PLUGIN)
    book.setdefault('pluginsConfig', {})['versions'] = {'type': 'languages', 'options': language_options(layout, primary)}
    for code, local in local_books.items():
        config = local.get('pluginsConfig', {})
        versions = config.get('versions', {})
        options = language_options(layout, code)
        if versions.get('options') != options:
            updated_config = {**config, 'versions': {**versions, 'options': options}}
            changes[f'{code}/book.json'] = json_bytes({**local, 'pluginsConfig': updated_config})


def selector_signature(scripts_tree, layout, primary, book, local_books):
    # Article files, localized titles and other copy do not affect the language selector.
    def config(book):
        return [book.get('plugins'), book.get('pluginsConfig', {}).get('versions')]
    inputs = [scripts_tree, primary, layout['default_language'], layout.get('legacy_root_language'),
              config(book), [(code, config(local_books[code])) for code in layout['languages']]]
    return hashlib.sha256(json.dumps(inputs, sort_keys=True, ensure_ascii=False).encode()).hexdigest()


def repository_patches(repository, parent, branch, site, layout, layout_path, manifest, *,
                       book=None, local_books=None, root_tree=None):
    """Inspect the effective repository files for this save or publication, without moving any ref."""
    if manifest is None or not layout or layout.get('version') != 2:
        return {}
    level = manifest.get('patch_level', 0)
    multilingual = len(layout['languages']) > 1
    if level > PATCH_LEVEL:
        return {}
    if book is None:
        book = repository.json('book.json', parent)
    if book.get('root', '.') != '.' or book.get('structure', {}).get('readme', 'README.md') != 'README.md':
        return {}
    seenical = (site.get('site_template') == 'seenical' or manifest.get('template') == 'seenical') and site_plugin_key(book) != 'lanying-grow-ai'
    legacy = layout_path == 'site-layout.json'
    if not seenical and not (legacy and multilingual and site_plugin_key(book) == 'lanying-grow-ai'):
        return {}

    footer = [p for p in book.get('plugins', []) if p.split('@', 1)[0].lstrip('-') in ('seenical', 'lanying-grow-ai')]
    upgrade_footer = seenical and footer in (['seenical@1.0.0'], ['seenical@1.0.1'])
    workflow_path = '.github/workflows/build.yml'
    workflow = repository.read(workflow_path, parent, optional=True) if seenical or level < 1 else None
    replacement = updated_deployment_workflow(repository, workflow, branch) if seenical else None
    entries = {}
    if replacement is not None:
        entries[workflow_path] = entry(workflow_path, repository.blob(replacement))
    script_path = 'scripts/language_layout.py'
    script = None
    changes = {}
    updated_manifest = manifest.copy()
    updated = copy.deepcopy(book)
    check_plugins = seenical and (multilingual or upgrade_footer)
    if check_plugins and local_books is None:
        local_books = {code: repository.json(f'{code}/book.json', parent, optional=True) or {}
                       for code in layout['languages']}
    managed_plugins = check_plugins and not any('plugins' in local for local in local_books.values())

    if level < 1:
        workflow = workflow or b''
        if legacy and (seenical or workflow):
            script = repository.read(script_path, parent, optional=True) or b''
            changes = layout_patch_v1(repository, parent, manifest, layout, workflow, script, upgrade_builder=seenical)
            if 'seenical.json' in changes:
                updated_manifest = json.loads(changes['seenical.json'])
        if seenical:
            # A custom/unmigrated legacy layout stays eligible on the next save.
            if not legacy or 'seenical.json' in changes:
                updated_manifest['patch_level'] = 1

    if seenical:
        if script is None:
            script = repository.read(script_path, parent, optional=True) or b''
        effective = changes.get(script_path, script)
        if known_layout_builder(effective):
            patch_native_build(repository, parent, changes)
        patched = patch_asset_precedence(effective)
        if patched != effective:
            changes[script_path] = patched

    # Removing a language override can reactivate an old root plugin at any patch level we support.
    if managed_plugins and upgrade_footer:
        plugins = updated['plugins']
        plugins[plugins.index(footer[0])] = SEENICAL_PLUGIN

    if managed_plugins and multilingual:
        if root_tree is None:
            root_tree = repository.request('GET', f'git/trees/{parent}')
        scripts_tree = next((item['sha'] for item in root_tree['tree']
                             if item['path'] == 'scripts' and item['type'] == 'tree'), None)
        signature = selector_signature(scripts_tree, layout, site['language'], updated, local_books)
        if (not scripts_tree or script_path in changes or NATIVE_BUILD_SCRIPT in changes or
                signature != manifest.get('language_selector_signature')):
            patch_language_selector(updated, local_books, layout, site['language'], changes.get(script_path, script), changes)
            if scripts_tree and updated_manifest.get('patch_level', 0) >= 1:
                script_entries = []
                for path in (script_path, NATIVE_BUILD_SCRIPT):
                    if path in changes:
                        sha = repository.blob(changes.pop(path))
                        entries[path] = entry(path, sha)
                        script_entries.append(entry(posixpath.basename(path), sha))
                if script_entries:
                    scripts_tree = repository.request('POST', 'git/trees', json={
                        'base_tree': scripts_tree, 'tree': script_entries})['sha']
                final_books = dict(local_books)
                for code in final_books:
                    if f'{code}/book.json' in changes:
                        final_books[code] = json.loads(changes[f'{code}/book.json'])
                updated_manifest['language_selector_signature'] = selector_signature(
                    scripts_tree, layout, site['language'], updated, final_books)
    if updated != book:
        changes['book.json'] = json_bytes(updated)
    if updated_manifest != manifest:
        changes['seenical.json'] = json_bytes(updated_manifest)
    for path, content in changes.items():
        entries[path] = entry(path, repository.blob(content) if content is not None else None)
    return entries


def needs_growai_adoption(book, manifest):
    if site_plugin_key(book) == 'seenical':
        return False
    return not (manifest and manifest.get('patch_level') == PATCH_LEVEL
                and '-seenical' in book.get('plugins', []))


def adopt_growai_repository(repository, parent, branch, site, layout, layout_path, manifest, *, book=None):
    """Prepare an unreferenced template commit. The caller publishes it with the save or article."""
    book = book if book is not None else repository.json('book.json', parent)
    active = site_plugin_key(book)
    if not needs_growai_adoption(book, manifest):
        return parent
    if active is None and layout is not None:
        raise ValueError('Cannot identify the site plugin in book.json.')
    if manifest and manifest.get('patch_level', 0) > PATCH_LEVEL:
        raise ValueError('This site needs a newer Connector.')
    if book.get('root', '.') != '.' or book.get('structure', {}).get('readme', 'README.md') != 'README.md':
        raise ValueError('Cannot upgrade this custom GitBook layout without changing its URLs.')
    primary = site['language']
    changes = {}
    if layout is None:
        entries = legacy_upgrade_entries(repository, parent, primary, branch, adopt=True)
        layout = layout_for(primary, {'default_language': primary, 'overrides': {}}, primary)
        changes['LANGS.md'] = f'* [{LANGUAGES[primary]}]({primary}/)\n'.encode()
        changes[f'{primary}/book.json'] = json_bytes({'language': primary})
        manifest = {'template': 'seenical', 'repository_version': 1,
                    **{k: v for k, v in layout.items() if k != 'version'}}
    else:
        entries = {}
        if layout.get('version') != 2:
            raise ValueError('Cannot upgrade an unrecognized site layout without changing its URLs.')
        if layout_path == 'site-layout.json':
            workflow = repository.read('.github/workflows/build.yml', parent, optional=True) or b''
            script = repository.read('scripts/language_layout.py', parent, optional=True) or b''
            changes.update(layout_patch_v1(repository, parent, manifest or {}, layout, workflow, script, upgrade_builder=True))
            if 'seenical.json' not in changes:
                raise ValueError('The site has custom build files. Cannot safely replace site-layout.json.')
            manifest = json.loads(changes['seenical.json'])
        workflow = repository.read('.github/workflows/build.yml', parent, optional=True)
        updated_workflow = updated_deployment_workflow(repository, workflow, branch)
        if updated_workflow:
            changes['.github/workflows/build.yml'] = updated_workflow
        path = 'scripts/subdirectory_summary.py'
        formatter = repository.read(path, parent, optional=True)
        if formatter and hashlib.sha256(formatter).hexdigest() == LEGACY_SUMMARY_FORMATTER:
            changes[path] = Repository(TEMPLATE_API, repository.headers).read(path, 'master')
    for path in ['book.json', *(f'{code}/book.json' for code in layout['languages'])]:
        local = book if path == 'book.json' else repository.json(path, parent, optional=True)
        if not local:
            continue
        updated = copy.deepcopy(local)
        plugins = updated.get('plugins', [])
        if path == 'book.json' and active == 'lanying-grow-ai' and 'plugins' not in updated:
            updated['plugins'] = [SEENICAL_PLUGIN]
        if path == 'book.json' and active is None and not any(
                name.split('@', 1)[0].lstrip('-') == 'lanying-grow-ai' for name in plugins):
            updated.setdefault('plugins', []).append(SEENICAL_PLUGIN)
        for i, plugin in enumerate(plugins):
            name = plugin.split('@', 1)[0]
            if name.lstrip('-') == 'lanying-grow-ai':
                plugins[i] = '-seenical' if name.startswith('-') else SEENICAL_PLUGIN
        config = updated.get('pluginsConfig', {})
        if 'lanying-grow-ai' in config:
            old = config.pop('lanying-grow-ai')
            existing = config.get('seenical', {})
            if any(k in existing and existing[k] != v for k, v in old.items()):
                raise ValueError(f'Conflicting GrowAI and Seenical plugin settings in {path}.')
            config['seenical'] = {**old, **existing}
        if active == 'lanying-grow-ai' and site.get('custom_site_url'):
            updated.setdefault('pluginsConfig', {}).setdefault('logo', {})['url'] = site['custom_site_url']
        if updated != local:
            changes[path] = json_bytes(updated)
    changes['seenical.json'] = json_bytes({**manifest, 'patch_level': PATCH_LEVEL})
    for path, data in changes.items():
        entries[path] = entry(path, repository.blob(data) if data is not None else None)
    base = repository.request('GET', f'git/commits/{parent}')['tree']['sha']
    return repository.create_commit(parent, base, entries, TEMPLATE_PATCH_MESSAGE)[0]


def site_plugin_key(book):
    """Use the repository's active plugin, including legacy config-only books."""
    names = {name.split('@', 1)[0] for name in book.get('plugins', [])}
    if 'plugins' not in book:
        names = book.get('pluginsConfig', {})
    for name in ('seenical', 'lanying-grow-ai'):
        if name in names:
            return name
    return None


def localized_settings(site, code):
    fields = dict(site, language=code)
    if code != site.get('language'):
        fields.update(dict.fromkeys(COPY_FIELDS, ''))
        fields.update(site.get('site_languages', {}).get('overrides', {}).get(code, {}))
    return fields


def logo_url(site, plugin_key):
    if plugin_key == 'seenical' and site.get('custom_site_url'):
        return site['custom_site_url']
    return site.get('official_website_url') or '/'


def sync_logo_links(repository, site, *, published=None, analytics_tag=None, transform_root=None):
    """Use one revision for existing books. Only an ordinary settings save can transform the root."""
    branch = site.get('github_base_branch') or 'master'
    base = site.get('github_base_dir', '/').strip('/')
    parent = repository.request('GET', 'git/ref/heads/' + quote(branch, safe='/'))['object']['sha']
    root = posixpath.join(base, 'book.json')
    original = repository.json(root, parent)
    book = transform_root(original) if transform_root else copy.deepcopy(original)
    analytics = book.get('pluginsConfig', {}).get('ga4')
    if analytics_tag and isinstance(analytics, dict):
        analytics['tag'] = analytics_tag
    entries = {}

    if site_plugin_key(book) == 'seenical':
        layout, _, _ = read_site_layout(repository, parent, site, base_dir=base)
        pending = (site.get('site_languages_sync_pending') == 'on'
                   or site.get('site_languages_sync_status') in ('queued', 'failed')
                   or site.get('language_upgrade_url') or site.get('language_upgrade_head'))
        state = book_sync_state(site) if published is not None else {}

        def target(code):
            if site.get('custom_site_url'):
                return site['custom_site_url']
            # Never publish an unconfirmed website URL as a side effect of a domain event.
            if published is not None:
                if code not in state or 'official_website_url' in changed_fields(state, published, code):
                    return '/'
            elif not transform_root and pending:
                return '/'
            return logo_url(localized_settings(site, code), 'seenical')

        if not layout or layout['version'] == 2:
            book.setdefault('pluginsConfig', {}).setdefault('logo', {})['url'] = target(site.get('language', 'zh-hans'))
            # Self-managed GitBooks may have language overrides without a Seenical manifest.
            for code in layout['languages'] if layout else LANGUAGES:
                path = posixpath.join(base, code, 'book.json')
                local = repository.json(path, parent, optional=True)
                if local is not None:
                    logo = local.setdefault('pluginsConfig', {}).setdefault('logo', {})
                    url = target(code)
                    if logo.get('url') != url:
                        logo['url'] = url
                        entries[path] = entry(path, repository.blob(json_bytes(local)))
    if book != original:
        entries[root] = entry(root, repository.blob(json_bytes(book)))
    if entries:
        repository.commit(parent, entries, branch, '')


def book_sync_state(site):
    """Remember which Console inputs reached Git, without storing tokens or copy."""
    if not site:
        return {}
    primary = site.get('language', 'zh-hans')
    keys = (*COPY_FIELDS, 'language', 'canonical_link', 'icp_number',
            'baidu_token', 'google_token', 'github_url', 'github_base_branch', 'github_base_dir')
    state = {}
    for code in [primary, *site.get('site_languages', {}).get('overrides', {})]:
        fields = localized_settings(site, code)
        fields['github_base_dir'] = (site.get('github_base_dir') or '').strip('/')
        state[code] = {k: hashlib.sha256(str(fields.get(k) or '').encode()).hexdigest() for k in keys}
    return state


def changed_fields(state, previous, code):
    before = previous.get(code, {})
    return {k for k, digest in state[code].items() if digest != before.get(k)}


def update_keywords(plugins, value, inherited=()):
    data = plugins.setdefault('meta', {}).setdefault('data', copy.deepcopy(list(inherited)))
    for item in data:
        if str(item.get('name', '')).lower() == 'keywords':
            item['content'] = value
            return
    if value:
        data.append({'name': 'keywords', 'content': value})


def normalize(value, primary):
    if not isinstance(value, dict) or set(value) != {'default_language', 'overrides'}:
        raise ValueError('Invalid site language settings.')
    overrides = value['overrides']
    if not isinstance(overrides, dict) or set(overrides) - (LANGUAGES.keys() - {primary}):
        raise ValueError('Invalid additional site language.')
    if value['default_language'] not in [primary, *overrides]:
        raise ValueError('Choose an enabled default language.')
    clean = {}
    for code, fields in overrides.items():
        if not isinstance(fields, dict) or set(fields) - set(COPY_FIELDS):
            raise ValueError('Invalid localized site fields.')
        clean[code] = {}
        for field in COPY_FIELDS:
            text = fields.get(field, '')
            if not isinstance(text, str) or len(text) > 20000:
                raise ValueError('Invalid localized site text.')
            if field in URL_FIELDS and text:
                url = urlsplit(text)
                if url.scheme not in ('http', 'https') or not url.hostname or url.username or url.password:
                    raise ValueError('Enter a valid website or image URL.')
            clean[code][field] = text
    return {'default_language': value['default_language'], 'overrides': clean}


def upgrade_digest(site):
    # Identify the proposed configuration even if an ordinary settings save intervenes.
    fields = (*COPY_FIELDS, 'language', 'site_languages', 'canonical_link', 'icp_number',
              'google_token', 'baidu_token', 'github_base_dir', 'github_base_branch',
              'max_latest_num', 'commit_type', 'collaborator')
    # Preserve existing digests for sites without a primary domain.
    if site.get('custom_site_url'):
        fields += ('custom_site_url',)
    payload = json.dumps({key: site.get(key, '') for key in fields}, sort_keys=True)
    return 'v2:' + hashlib.sha256(payload.encode()).hexdigest()


def layout_for(primary, settings, legacy_root=''):
    return {
        'version': 2,
        'default_language': settings['default_language'],
        'legacy_root_language': legacy_root,
        'languages': {code: {'source_dir': code, 'public_path': '/' if code == legacy_root else f'/{code}/'}
                      for code in [primary, *settings['overrides']]}
    }


def language_options(layout, language):
    if len(layout['languages']) < 2:
        return []
    root = layout.get('legacy_root_language')
    # The old selector matches the URL. Keep its root option first so a
    # more specific language directory wins. On a mirrored homepage it
    # falls back to the first option for that language.
    root = root if root == layout['default_language'] else ''
    first = root or language
    order = [first, *(code for code in layout['languages'] if code != first)]
    return [{'value': '/' if code == root else f'/{code}/', 'text': LANGUAGES[code]} for code in order]


def publication_language(record, fallback):
    language = record.get('publish_language')
    if language and language != 'auto':
        return language
    return record.get('article_language') or fallback


def release_language(layout, run, primary):
    if not layout or layout.get('version') != 2:
        return ''
    code = publication_language(run, primary)
    if code not in LANGUAGES or code not in layout['languages']:
        raise ValueError(f'The article language {code} is not enabled on the site. Add it in site settings.')
    return code


def scoped_directory(base, directory, *, reserved=()):
    parts = PurePosixPath(directory.lstrip('/')).parts
    if '..' in parts or '\\' in directory:
        raise ValueError('The publication folder must be inside its language directory.')
    if parts and parts[0] in reserved:
        raise ValueError(f'The publication folder /{parts[0]}/ is reserved for a site language. Choose a different folder.')
    return posixpath.join(base, *parts).rstrip('/') or '/'


class Repository:
    def __init__(self, api, headers):
        self.api = api
        self.headers = headers

    def request(self, method, path, *, missing_ok=False, wait_for_ref=False, **kwargs):
        attempts = 4 if wait_for_ref and method == 'GET' and path.startswith('git/ref/heads/') else 1
        for attempt in range(attempts):
            response = requests.request(method, f'{self.api}/{path}', headers=self.headers, timeout=25, **kwargs)
            if response.status_code not in (404, 409) or attempt + 1 == attempts:
                break
            time.sleep(attempt + 1)
        if missing_ok and response.status_code == 404:
            return None
        if not response.ok:
            raise ValueError(f'Could not update the site repository (HTTP {response.status_code}).')
        return response.json()

    def read(self, path, commit, optional=False):
        obj = self.request('GET', 'contents/' + quote(path, safe='/'),
                           params={'ref': commit}, missing_ok=optional)
        if isinstance(obj, list):
            raise ValueError(f'The directory already exists: {path}')
        return base64.b64decode(obj['content']) if obj is not None else None

    def json(self, path, commit, optional=False):
        data = self.read(path, commit, optional)
        if data is None:
            return None
        parsed = json.loads(data)
        if path == 'site-layout.json' and parsed is None:
            raise SiteLayoutError(path, 'object')
        return parsed

    def upgrade_is_open(self, url):
        if not url:
            return False
        number = url.rsplit('/', 1)[-1]
        pull = self.request('GET', f'pulls/{number}', missing_ok=True)
        return bool(pull and pull['state'] == 'open')

    def upgrade_is_merged(self, url):
        if not url:
            return False
        number = url.rsplit('/', 1)[-1]
        pull = self.request('GET', f'pulls/{number}', missing_ok=True)
        return bool(pull and pull.get('merged'))

    def open_upgrade(self, head, base):
        owner = self.api.rsplit('/', 2)[-2]
        pulls = self.request('GET', 'pulls', params={'state': 'open', 'head': f'{owner}:{head}', 'base': base})
        return pulls[0]['html_url'] if pulls else ''

    def has_open_upgrade(self, site, base):
        head = site.get('language_upgrade_head')
        if head and self.open_upgrade(head, base):
            return True
        return self.upgrade_is_open(site.get('language_upgrade_url'))

    def create_commit(self, parent, base_tree, entries, message):
        tree = self.request('POST', 'git/trees', json={'base_tree': base_tree, 'tree': list(entries.values())})['sha']
        commit = self.request('POST', 'git/commits', json={'message': message, 'parents': [parent], 'tree': tree})['sha']
        return commit, tree

    def commit(self, parent, entries, branch, upgrade_head, patch_entries=None, *, publish_parent=False):
        if upgrade_head and self.request('GET', f'git/ref/heads/{upgrade_head}', missing_ok=True):
            # GitHub accepted this branch on a previous attempt, but the PR may not exist yet.
            return self.open_upgrade(upgrade_head, branch) or self.create_upgrade_pr(upgrade_head, branch)
        if not entries and not patch_entries and not publish_parent:
            return ''
        base = self.request('GET', f'git/commits/{parent}')['tree']['sha']
        # Publish only the tip, even when settings and a reversible template patch both changed.
        for changes, message in ((entries, 'Configure Seenical site languages'),
                                 (patch_entries, TEMPLATE_PATCH_MESSAGE)):
            if changes:
                parent, base = self.create_commit(parent, base, changes, message)
        if upgrade_head:
            self.request('POST', 'git/refs', json={'ref': f'refs/heads/{upgrade_head}', 'sha': parent})
            return self.create_upgrade_pr(upgrade_head, branch)
        self.request('PATCH', f'git/refs/heads/{branch}', json={'sha': parent, 'force': False})
        return ''

    def create_upgrade_pr(self, head, base):
        return self.request('POST', 'pulls', json={
            'head': head, 'base': base, 'title': 'Enable Seenical site languages',
            'body': 'Check the GitBook language preview from the build before merging. '
                    'The published site updates after the production build succeeds.',
        })['html_url']

    def blob(self, data):
        return self.request('POST', 'git/blobs', json={
            'content': base64.b64encode(data).decode('ascii'), 'encoding': 'base64',
        })['sha']


def entry(path, sha, mode='100644'):
    return {'path': path, 'mode': mode, 'type': 'blob', 'sha': sha}


def flat_migration_conflicts(files):
    # Prefixing content can invalidate root exclusions. The language builder
    # also drops scripts/ and tests/ from the published site.
    blocked = []
    for item in files:
        path = item['path']
        if path in ('.ignore', '.bookignore'):
            blocked.append(path)
        elif path == '.gitignore' or (path.split('/', 1)[0] in ('scripts', 'tests') and item['type'] != 'tree'):
            official = OFFICIAL_GITIGNORE if path == '.gitignore' else FLAT_TOOLS.get(path, ())
            if item['mode'] != '100644' or item['sha'] not in official:
                blocked.append(path)
    return sorted(blocked)


def legacy_upgrade_entries(repository, parent, primary, branch, *, adopt=False):
    template = Repository(TEMPLATE_API, repository.headers)
    if repository.read('LANGS.md', parent, optional=True) is not None:
        raise ValueError('This repository already uses a custom language layout.')
    book = repository.json('book.json', parent)
    if (book.get('root', '.') != '.' or book.get('structure', {}).get('readme', 'README.md') != 'README.md'
            or (not adopt and book.get('language', primary) != primary)):
        raise ValueError('This repository uses a custom GitBook layout.')
    workflow = repository.read('.github/workflows/build.yml', parent, optional=True)
    if adopt:
        normalized = (workflow or b'').replace(f'      - {branch}\n'.encode(), b'      - master\n', 2)
        if hashlib.sha256(normalized).hexdigest() not in FLAT_WORKFLOWS:
            raise ValueError('The hosted site has a custom build workflow. Review it before upgrading.')
    elif workflow is None or b'make refine' not in workflow or b'release_finish' not in workflow:
        raise ValueError('This site is not using the standard build workflow.')
    tree = repository.request('GET', f'git/trees/{parent}', params={'recursive': '1'})
    if tree.get('truncated'):
        raise ValueError('The site is too large for an automatic language upgrade.')
    files = tree['tree']
    conflicts = flat_migration_conflicts(files)
    if conflicts:
        raise ValueError(f'The site uses a custom file that cannot be migrated safely: {conflicts[0]}')
    # Flat adoption enables only the primary language. Other folder names are still article paths.
    reserved = ({primary} if adopt else set(LANGUAGES)) | {'site-layout.json', '.gitbook', '.gitbook.yaml'}
    for item in files:
        folder = item['path'].split('/')[0]
        if folder in reserved:
            raise ValueError(f'The language path already exists: {folder}')
    paths = {item['path'] for item in files if item['type'] == 'blob'}
    if not {'README.md', 'SUMMARY.md'}.issubset(paths):
        raise ValueError('The site needs a root README.md and SUMMARY.md before adding a language.')
    entries = {}
    for item in files:
        path = item['path']
        if path.split('/')[0] in TOOLING or item['type'] == 'tree':
            continue
        if item['type'] != 'blob' or item['mode'] not in ('100644', '100755'):
            raise ValueError(f'Unsupported site path: {path}')
        dest = f'{primary}/{path}'
        entries[dest] = entry(dest, item['sha'], item['mode'])
        entries[path] = entry(path, None, item['mode'])
    for path in ('.bookignore', 'Makefile', 'scripts/language_layout.py',
                 'scripts/subdirectory_summary.py', 'scripts/subdirectory_summary.html',
                 'scripts/subdirectory_summary_link.html', '.github/workflows/build.yml'):
        data = template.read(path, LEGACY_TEMPLATE_REF)
        if path == 'Makefile' and b'python3 scripts/build_languages.py' in data:
            helper = template.read(NATIVE_BUILD_SCRIPT, LEGACY_TEMPLATE_REF)
            if NATIVE_BUILD_SCRIPT in paths and repository.read(NATIVE_BUILD_SCRIPT, parent) != helper:
                raise ValueError(f'The site uses a customized {NATIVE_BUILD_SCRIPT}. Review it before upgrading.')
            entries[NATIVE_BUILD_SCRIPT] = entry(NATIVE_BUILD_SCRIPT, repository.blob(helper))
        if path == '.github/workflows/build.yml':
            data = data.replace(b'- master\n', f'- {branch}\n'.encode(), 2)
        if adopt and path in paths and path != '.github/workflows/build.yml':
            original = repository.read(path, parent)
            if original != data and hashlib.sha256(original).hexdigest() not in FLAT_BUILD_FILES:
                raise ValueError(f'The site uses a customized {path}. Review it before upgrading.')
        entries[path] = entry(path, repository.blob(data))
    return entries


def replace_chinese_seed(repository, parent, primary, *, seenical_ref=None):
    """Keep the template assets when a new site starts in another language."""
    tree = repository.request('GET', f'git/trees/{parent}', params={'recursive': '1'})
    if tree.get('truncated'):
        raise ValueError('Could not check the initial site template.')
    if seenical_ref:
        # Only an unchanged official seed can be removed. A tree SHA covers all
        # paths, file modes and contents, including edits to README or assets.
        def chinese_tree(data):
            return next((item['sha'] for item in data['tree']
                         if item['path'] == 'zh-hans' and item['type'] == 'tree'), None)

        actual = chinese_tree(tree)
        if actual not in KNOWN_CHINESE_SEEDS:
            template = Repository(TEMPLATE_API, repository.headers)
            original = template.request('GET', f'git/trees/{seenical_ref}')
            if not actual or original.get('truncated') or actual != chinese_tree(original):
                raise ValueError('The Chinese language directory differs from the official site template.')
    entries = {}
    for item in tree['tree']:
        path = item['path']
        if item['type'] == 'tree' or not path.startswith('zh-hans/'):
            continue
        relative = path.removeprefix('zh-hans/')
        if item['type'] != 'blob' or item['mode'] != '100644' or (
                not seenical_ref and relative not in ('README.md', 'SUMMARY.md', 'book.json')
                and not relative.startswith('assets/')):
            raise ValueError('The Chinese language directory already has published content.')
        entries[path] = entry(path, None)
        if relative.startswith('assets/'):
            target = f'{primary}/{relative}'
            entries[target] = entry(target, item['sha'])
    return entries


# Match ordinary CSS links while leaving comments and unrelated string literals untouched.
CSS_LINK = re.compile(r""" /\* .*? \*/ |
    (?: \burl\(\s* | @import(?:\s|/\*.*?\*/)*(?=["']) )
    (?:"(?P<double>[^"]*)"|'(?P<single>[^']*)'|(?P<bare>[^)'"]+))
    | "(?:\\.|[^"\\])*" | '(?:\\.|[^'\\])*'
""", re.I | re.S | re.X)


class LanguageStylesheetError(ValueError):
    def __init__(self, path):
        self.path = path
        super().__init__(f'Check stylesheet dependencies in {path} before deleting the language.')


class LanguageAssetConflict(ValueError):
    def __init__(self, source, target, sheet=''):
        self.source, self.target, self.sheet = source, target, sheet
        super().__init__(f'The {"stylesheet" if sheet else "root"} asset {source} conflicts with {target}.')


def public_asset_source(url, prefix, files, languages, site_urls):
    """Resolve an absolute CSS reference against the layout visitors saw before deletion."""
    if url.scheme not in ('', 'http', 'https'):
        return None
    path = posixpath.normpath('/' + unquote(url.path).lstrip('/'))
    # For naked paths the browser supplies the origin. Match a configured mount first.
    bases = [base.path.rstrip('/') for base in site_urls
             if not url.netloc or base.netloc.lower() == url.netloc.lower()]
    if not url.netloc and not bases:
        bases = ['']
    mount = next((base for base in sorted(bases, key=len, reverse=True)
                  if path == base or path.startswith(base + '/')), None)
    if mount is None:
        return None
    public = path[len(mount):].lstrip('/')
    for language in languages.values():
        directory = language['public_path'].strip('/')
        if directory and public.startswith(directory + '/'):
            return prefix + language['source_dir'] + '/' + public[len(directory) + 1:]
    for language in languages.values():
        if language['public_path'] == '/':
            source = prefix + language['source_dir'] + '/' + public
            if source in files:
                return source
    return prefix + public


def preserve_language_styles(repository, parent, prefix, files, locales, removed, fallback, old_languages, site_urls, root_language):
    """Move dependencies out of deleted locales, keeping each surviving sheet's own rules."""
    changes = {}
    origins = {}
    pending = [(path, path) for path, item in files.items() if path.startswith(prefix)
               and item['type'] == 'blob' and path.lower().endswith('.css')
               and path[len(prefix):].partition('/')[0] not in removed]
    root_removed = any(old_languages[code]['public_path'] == '/' for code in removed)
    stylesheet = 'assets/styles/website.css'
    for code in locales:
        target = f'{prefix}{code}/{stylesheet}'
        source = f'{prefix}{fallback}/{stylesheet}'
        if target not in files and prefix + stylesheet not in files and fallback in removed and source in files:
            pending.append((source, target))

    def local_copy(source, target, sheet):
        item = files.get(source, {})
        if item.get('mode') not in ('100644', '100755') or item.get('type') != 'blob':
            raise LanguageStylesheetError(sheet)
        if target in origins:
            previous = origins[target]
            if previous != source and (files[previous]['sha'] != item['sha'] or source.lower().endswith('.css')):
                raise LanguageAssetConflict(previous, source, sheet)
            return
        for directory in PurePosixPath(target).parents:
            if files.get(str(directory), {}).get('type', 'tree') != 'tree':
                raise LanguageAssetConflict(source, str(directory), sheet)
        css = source.lower().endswith('.css')
        existing = files.get(target)
        root_prefix = f'{prefix}{root_language}/'
        if existing is None and root_language and target.startswith(root_prefix):
            existing = files.get(prefix + target[len(root_prefix):])
        if existing:
            if existing.get('mode') not in ('100644', '100755'):
                raise LanguageAssetConflict(source, existing['path'], sheet)
            # Keep the surviving language's file and point its stylesheet at it.
            return
        origins[target] = source
        if css:
            pending.append((source, target))
        else:
            changes[target] = entry(target, item['sha'], item['mode'])

    while pending:
        src, dst = pending.pop()
        locale = dst[len(prefix):].split('/', 1)[0]
        try:
            data = repository.read(src, parent)
            if files[src]['mode'] not in ('100644', '100755') or len(data) != files[src].get('size', len(data)):
                raise LanguageStylesheetError(src)
            css = data.decode('utf-8')
        except UnicodeDecodeError:
            raise LanguageStylesheetError(src) from None
        # Only inspect sheets which move or could refer to a deleted locale.
        if src == dst and not (root_removed and '/' in unquote(css)) and not any(code + '/' in unquote(css) for code in removed) and '\\' not in css:
            continue
        if re.search(r'(?:url\(|@import\s+)[^;)\n]*\\|(?:-webkit-)?image-set\s*\(', css, re.I):
            raise LanguageStylesheetError(src)

        def rewrite(match):
            group = match.lastgroup
            url = match[group] if group else None
            if not url:
                # A path in an unfamiliar CSS function cannot be safely relocated.
                literal = match[0]
                if literal.startswith(('"', "'")):
                    path = unquote(literal[1:-1]).split('?', 1)[0].split('#', 1)[0]
                    if (any(code + '/' in path for code in removed)
                            or src != dst and PurePosixPath(path).suffix.lower() in CSS_MEDIA_SUFFIXES | {'.css'}):
                        raise LanguageStylesheetError(src)
                return literal
            try:
                parsed = urlsplit(url.strip())
            except ValueError:
                raise LanguageStylesheetError(src) from None
            if not parsed.path:
                return match[0]
            path = unquote(parsed.path)
            absolute = path.startswith('/') or parsed.scheme or parsed.netloc
            if absolute:
                source = public_asset_source(parsed, prefix, files, old_languages, site_urls)
                if source is None:
                    return match[0]
            else:
                source = posixpath.normpath(posixpath.join(posixpath.dirname(src), path))
            owner, _, relative = source.removeprefix(prefix).partition('/')
            if owner not in removed:
                return match[0]
            if locale not in locales:
                raise LanguageStylesheetError(src)
            suffix = PurePosixPath(relative).suffix.lower()
            if suffix == '.css':
                # A separate stylesheet preserves @import order, media conditions and custom rules.
                relative = str(PurePosixPath(relative).with_suffix(f'.{owner}.css'))
            elif suffix not in CSS_MEDIA_SUFFIXES:
                raise LanguageStylesheetError(src)
            target = f'{prefix}{locale}/{relative}'
            local_copy(source, target, src)
            if not absolute and posixpath.normpath(posixpath.join(posixpath.dirname(dst), path)) == target:
                return match[0]
            new_path = posixpath.relpath(target, posixpath.dirname(dst))
            start = match.start(group) - match.start()
            link = parsed._replace(scheme='', netloc='', path=quote(new_path, safe='/.-_')).geturl()
            return match[0][:start] + link + match[0][start + len(url):]

        updated = CSS_LINK.sub(rewrite, css)
        if updated != css or src != dst:
            sha = repository.blob(updated.encode()) if updated != css else files[src]['sha']
            changes[dst] = entry(dst, sha, files[src]['mode'])
    return changes


def publishable_seed_assets(repository, parent, prefix, source_dir, assets):
    if not assets:
        return {}
    # GitBook applies these site-root rules in order, including negated patterns.
    rules = [b'.git/\n.DS_Store\nnode_modules\n_book\n_layouts']
    for filename in ('.ignore', '.gitignore', '.bookignore'):
        content = repository.read(prefix + filename, parent, optional=True)
        if content:
            # GitBook 3 treats [ and ? literally. Escape them for Git while
            # leaving existing escape pairs and wildcard/negation rules intact.
            content = re.sub(rb'\\.|[\[?]', lambda m: b'\\' + m[0] if len(m[0]) == 1 else m[0], content)
            rules.append(content)
    paths = {name: (source_dir + name).encode('utf-8') for name in assets}
    # Match all original paths in one call. No source files need to be downloaded.
    with tempfile.TemporaryDirectory() as directory:
        subprocess.run(['git', 'init', '--quiet', '--template=', directory], check=True)
        (Path(directory) / '.gitignore').write_bytes(b'\n'.join(rules) + b'\n')
        result = subprocess.run(
            ['git', '-c', 'core.ignoreCase=true', '-c', 'core.excludesFile=/dev/null',
             'check-ignore', '--no-index', '--stdin', '-z'],
            cwd=directory, input=b'\0'.join(paths.values()) + b'\0', stdout=subprocess.PIPE)
        if result.returncode != 1:  # 1 means no paths matched.
            result.check_returncode()
    excluded = set(result.stdout.split(b'\0'))
    return {name: asset for name, asset in assets.items() if paths[name] not in excluded}


def localize_assets(repository, parent, base_dir, entries, locales, existing, primary, root_language, *, upgrade, removed=(), site_urls=()):
    """Seed newly added locales and preserve dependencies when a locale is removed."""
    scopes = {code: {} for code in ('', primary, *locales, *removed)}
    files = {}
    prefix = base_dir.rstrip('/') + '/' if base_dir else ''

    def add_asset(item):
        if not item['path'].startswith(prefix):
            return
        name = item['path'].removeprefix(prefix)
        if item['sha'] is None:
            files.pop(item['path'], None)
        else:
            files[item['path']] = item
        code, _, relative = name.partition('/')
        if code == 'assets':
            code, relative = '', name
        if code in scopes and relative.startswith('assets/'):
            if item['sha'] is None:
                scopes[code].pop(relative, None)
            elif item['type'] == 'blob' and item['mode'] in ('100644', '100755'):
                scopes[code][relative] = item
            elif item['type'] != 'tree':
                raise ValueError(f'Unsupported site asset: {name}')

    if not upgrade:
        tree = repository.request('GET', f'git/trees/{parent}', params={'recursive': '1'})
        if tree.get('truncated'):
            raise ValueError('The site is too large to check its language assets.')
        for item in tree['tree']:
            add_asset(item)
    for item in entries.values():
        add_asset(item)

    if removed:
        preserved = preserve_language_styles(repository, parent, prefix, files, locales, removed, primary, existing, site_urls, root_language)
        entries.update(preserved)
        for item in preserved.values():
            add_asset(item)

    shared = scopes['']
    stylesheet = 'assets/styles/website.css'
    new_locales = [code for code in locales if code not in existing]
    if not new_locales:
        return
    media_sources = {'', primary}
    for source in media_sources:
        source_dir = prefix + (source + '/' if source else '')
        css = repository.read(prefix + stylesheet if upgrade else source_dir + stylesheet, parent, optional=True) or b''
        for _, url in CSS_RELATIVE_MEDIA.findall(css.decode('utf-8-sig')):
            if not url:
                continue
            name = posixpath.normpath(posixpath.join(posixpath.dirname(stylesheet), unquote(urlsplit(url).path)))
            parts = PurePosixPath(name).parts
            if (not parts or parts[0] in ('assets', *LANGUAGES) or any(part.startswith('.') for part in parts)
                    or PurePosixPath(name).suffix.lower() not in CSS_MEDIA_SUFFIXES):
                continue
            if files.get(source_dir + name, {}).get('type') != 'blob':
                continue
            for code, assets in scopes.items():
                directory = prefix + (code + '/' if code else '')
                asset = files.get(directory + name)
                if asset and asset['type'] == 'blob' and asset['mode'] in ('100644', '100755'):
                    assets[name] = asset

    inherited = publishable_seed_assets(repository, parent, prefix, '' if upgrade else primary + '/',
                                       scopes[primary] if primary not in removed else {})
    for code in new_locales:
        assets = scopes[code]
        # Shared files inherit their original publish exclusions at build time.
        kept = {**inherited, **assets}

        for name, asset in kept.items():
            for directory in PurePosixPath(name).parents:
                if directory.as_posix() in kept:
                    raise LanguageAssetConflict(asset['path'], kept[directory.as_posix()]['path'])
            if name in shared and name not in assets and code == root_language:
                # The build already supplies this shared asset.
                continue
            if assets.get(name) != asset:
                target = f'{prefix}{code}/{name}'
                if target in files and name not in assets:
                    raise LanguageAssetConflict(asset['path'], target)
                for directory in PurePosixPath(target).parents:
                    existing_item = files.get(directory.as_posix())
                    if existing_item and existing_item['type'] != 'tree':
                        raise LanguageAssetConflict(asset['path'], str(directory))
                entries[target] = entry(target, asset['sha'], asset['mode'])
        scopes[code] = kept


def sync(repository, branch, base_dir, parent, current, site, transform, image_bytes,
         template_ref='master', before_publish=None, upgrade_head='', previous=None, manifest=None,
         layout_path='site-layout.json', publish_parent=False, delete_languages=(), bound_site_urls=()):
    def path(relative):
        return posixpath.join(base_dir, relative)

    if current and current.get('version') != 2:
        raise ValueError('This repository uses a custom language layout.')
    primary = site['language']
    initial_seed = (site.get('site_language_seed_pending') == 'on' and primary != 'zh-hans'
                    and current and current['languages'].keys() == {'zh-hans'})
    if current and layout_path == 'seenical.json' and not site.get('site_languages') and not initial_seed:
        # A legacy repository may be bilingual before the Console has saved any language settings.
        site = {**site, 'site_languages': {'default_language': current['default_language'],
                                          'overrides': {code: {} for code in current['languages'] if code != primary}}}
    settings = site.get('site_languages') or {'default_language': primary, 'overrides': {}}
    upgrade = current is None
    if upgrade and (not settings['overrides'] or base_dir
                    or (site.get('commit_type') == 'pull_request' and not upgrade_head)):
        raise ValueError('Only standard hosted sites can add languages.')
    current_root = (current or {}).get('legacy_root_language', '')
    current_languages = (current or {}).get('languages', {})
    enabled_languages = {primary, *settings['overrides']}
    root_language = current_root
    entries = legacy_upgrade_entries(repository, parent, primary, branch) if upgrade else {}
    removed = current_languages.keys() - enabled_languages
    if removed and removed.issubset(delete_languages):
        for code in removed:
            # Validated layouts give each locale exactly one top-level source directory.
            name = path(code)
            entries[name] = {'path': name, 'mode': '040000', 'type': 'tree', 'sha': None}
        if current_root in removed or current['default_language'] != settings['default_language']:
            root_language = settings['default_language']
    elif removed:
        if not initial_seed or primary not in LANGUAGES or current_root not in ('', 'zh-hans'):
            raise ValueError('Existing site languages cannot be removed.')
        seenical = site.get('site_template') == 'seenical' or (manifest or {}).get('template') == 'seenical'
        entries = replace_chinese_seed(repository, parent, primary, seenical_ref=template_ref if seenical else None)
        if current_root:
            root_language = primary
    elif upgrade or current['default_language'] != settings['default_language']:
        # A settings save that leaves the default alone preserves old public paths.
        root_language = settings['default_language']

    if current and root_language:
        added = enabled_languages - current_languages.keys()
        conflicts = {f'{current_root}/{code}' for code in added} if current_root else set()
        if root_language != current_root:
            conflicts.update(f'{root_language}/{code}' for code in enabled_languages)
        for conflict in sorted(conflicts):
            if repository.read(path(conflict), parent, optional=True) is not None:
                raise ValueError(f'The language path already exists: {conflict}')
    layout = layout_for(primary, settings, root_language)
    if (current and current_root == root_language and current_languages.keys() == layout['languages'].keys()
            and current['default_language'] == settings['default_language']):
        layout = current

    original = repository.json(path('book.json'), parent)
    if upgrade or current_languages.keys() != layout['languages'].keys():
        deleted = removed.intersection(delete_languages)
        asset_source = primary
        if deleted:
            if original.get('language') in deleted:
                asset_source = original['language']
            elif primary not in current_languages:
                asset_source = current['default_language']
        site_urls = []
        if deleted:
            canonical = original.get('pluginsConfig', {}).get('canonical-link', {}).get('baseURL')
            for value in (site.get('site_url'), site.get('custom_site_url'), canonical or site.get('canonical_link'), *bound_site_urls):
                if value:
                    base = urlsplit(value)
                    if base.scheme in ('http', 'https') and base.netloc:
                        site_urls.append(base)
        localize_assets(repository, parent, base_dir, entries, layout['languages'],
                        current_languages, asset_source, root_language, upgrade=upgrade, removed=deleted, site_urls=site_urls)

    def put(relative, content):
        name = path(relative)
        if repository.read(name, parent, optional=True) != content:
            entries[name] = entry(name, repository.blob(content))

    def put_json(relative, value):
        put(relative, json_bytes(value))

    state = book_sync_state(site)
    previous = previous or {}
    if current and manifest and manifest.get('patch_level') == PATCH_LEVEL:
        existing = {code: {} for code in current_languages if code != primary and code not in previous}
        if existing:
            baseline = book_sync_state({**site, 'site_languages': {'overrides': existing}})
            previous = {**{code: baseline[code] for code in existing}, **previous}
    primary_changes = changed_fields(state, previous, primary)
    if removed and removed.issubset(delete_languages) and original.get('language') != primary:
        primary_changes.update((*COPY_FIELDS, 'language'))
    common = transform(dict(site), original, primary_changes)
    plugin_key = site_plugin_key(original)
    if not plugin_key and (manifest is None or site.get('site_template') != 'seenical' or upgrade):
        raise ValueError('This repository does not declare a supported site plugin.')
    if plugin_key and (not previous or upgrade):
        common['pluginsConfig'][plugin_key]['sitemap_default_language'] = ''
    selectors = [p for p in common.get('plugins', []) if p.split('@', 1)[0].lstrip('-') == 'versions-select']
    local_books = {code: repository.json(path(f'{code}/book.json'), parent, optional=True) or {}
                   for code in layout['languages']}
    manage_selector = managed_versions(common) and all(
        'plugins' not in local and managed_versions(local) for local in local_books.values())
    has_selector = selectors == [SELECTOR_PLUGIN]
    if upgrade and 'plugins' in common and not selectors and manage_selector:
        common['plugins'].append(SELECTOR_PLUGIN)
        has_selector = True
    versions = common.get('pluginsConfig', {}).get('versions', {})
    language_selector = has_selector and manage_selector and (upgrade or versions.get('type') == 'languages')
    if language_selector:
        common.setdefault('pluginsConfig', {})['versions'] = {**versions, 'type': 'languages', 'options': language_options(layout, primary)}
    edit_link_base = common.get('pluginsConfig', {}).get('edit-link', {}).get('base', '')
    effective_layout = {**(current or {}), **layout}
    if current != effective_layout:
        if layout_path == 'seenical.json':
            manifest = {**manifest, **{key: value for key, value in layout.items() if key != 'version'}}
            put_json(layout_path, manifest)
        else:
            put_json(layout_path, effective_layout)
    if not current or current_languages.keys() != layout['languages'].keys():
        put('LANGS.md', ''.join(f'* [{LANGUAGES[code]}]({code}/)\n' for code in layout['languages']).encode())
    for code in layout['languages']:
        home = f'{code}/README.md'
        summary = f'{code}/SUMMARY.md'
        if code not in (current or {}).get('languages', {}) and not (upgrade and code == primary):
            if repository.read(path(code), parent, optional=True) is not None:
                raise ValueError(f'The language directory already exists: {code}')
            label = LANGUAGES[code]
            if plugin_key == 'seenical':
                label = SEENICAL_HOME_LABELS[code]
                seed = 'zh-hans/README.md' if code == 'zh-hans' else f'scripts/home/{code}.md'
                homepage = Repository(TEMPLATE_API, repository.headers).read(seed, template_ref)
            else:
                homepage = f'# {label}\n'.encode()
            navigation = f'# Summary\n\n* [{label}](README.md)\n'
            if plugin_key == 'seenical' and (manifest or {}).get('kb_template_version') == 1:
                # The target language directory was checked absent above.
                for section, titles in KB_SECTIONS.items():
                    title = titles[code]
                    name = path(f'{code}/{section}/README.md')
                    entries[name] = entry(name, repository.blob(f'# {title}\n'.encode()))
                    navigation += f'* [{title}]({section}/README.md)\n'
            for filename, content in ((home, homepage), (summary, navigation.encode())):
                if repository.read(path(filename), parent, optional=True) is not None:
                    raise ValueError(f'The language directory already exists: {code}')
                put(filename, content)
        elif not upgrade and repository.read(path(home), parent, optional=True) is None:
            raise ValueError(f'The language homepage is missing: {code}')
        elif not upgrade and plugin_key == 'seenical':
            # Correct only the homepage entry in a Connector-generated summary.
            content = repository.read(path(summary), parent, optional=True) or b''
            old_label = 'Documentation' if code == 'en' else '产品文档'
            old_link = f'* [{old_label}](README.md)'.encode()
            if content.splitlines()[:3] == [b'# Summary', b'', old_link]:
                new_link = f'* [{SEENICAL_HOME_LABELS[code]}](README.md)'.encode()
                name = path(summary)
                entries[name] = entry(name, repository.blob(content.replace(old_link, new_link, 1)))
        localized = localized_settings(site, code)
        new_language = code not in previous or not current or code not in current['languages']
        changed = changed_fields(state, {} if new_language else previous, code)
        overrides = local_books[code]
        update_logo = 'official_website_url' in changed or (
            plugin_key == 'seenical' and 'custom_site_url' in site
            and overrides.get('pluginsConfig', {}).get('logo', {}).get('url') != logo_url(localized, plugin_key))
        local_edit = overrides.get('pluginsConfig', {}).get('edit-link', {})
        localize_edit_label = (plugin_key == 'seenical' and code != 'zh-hans' and 'label' not in local_edit
                               and common['pluginsConfig'].get('edit-link', {}).get('label') == '在GitHub上编辑')
        current_edit_link = local_edit.get('base')
        repair_edit_link = bool(edit_link_base and current_edit_link == f'{edit_link_base}/{code}')
        selector_options = language_options(layout, code) if language_selector else None
        selector_changed = (language_selector and
                            overrides.get('pluginsConfig', {}).get('versions', {}).get('options') != selector_options)
        if not changed and not update_logo and not repair_edit_link and not localize_edit_label and not selector_changed:
            continue
        language_book = transform({**localized, 'copyright': localized.get('copyright') or ' '}, common, changed)
        original_overrides = overrides
        overrides = copy.deepcopy(original_overrides)
        if new_language:
            overrides['language'] = code
        if 'title' in changed:
            overrides['title'] = localized.get('title') or site['name']
        plugins = overrides.setdefault('pluginsConfig', {})
        rendered = language_book.get('pluginsConfig', {})
        if selector_changed:
            plugins.setdefault('versions', {})['options'] = selector_options
        if localize_edit_label:
            plugins.setdefault('edit-link', {})['label'] = {'en': 'Edit on GitHub', 'ja': 'GitHub で編集', 'zh-hant': '在 GitHub 上編輯'}[code]
        # The GitBook edit-link plugin appends the source language and filename.
        if edit_link_base and (repair_edit_link or new_language or changed & {'github_url', 'github_base_branch'}):
            plugins.setdefault('edit-link', {})['base'] = edit_link_base
        if new_language:
            plugins.setdefault('tbfed-pagefooter', {})['modify_label'] = {'en': 'Updated: ', 'ja': '更新日：', 'zh-hant': '更新時間：'}.get(code, '该文件修订时间：')
            plugins.setdefault('intopic-toc', {})['label'] = {'en': 'Contents', 'ja': '目次', 'zh-hant': '目錄'}.get(code, '内容')
        if changed & {'copyright', 'official_website_url', 'icp_number'}:
            plugins.setdefault('tbfed-pagefooter', {})['copyright'] = rendered.get('tbfed-pagefooter', {}).get('copyright', '')
        if update_logo:
            plugins.setdefault('logo', {})['url'] = logo_url(localized, plugin_key)
        if 'meta_keywords' in changed:
            update_keywords(plugins, localized.get('meta_keywords', ''), common['pluginsConfig'].get('meta', {}).get('data', []))
        if plugin_key:
            grow = plugins.get(plugin_key, {}).copy()
            for field in ('footer_note', 'lanying_link', 'hook_sentence_slogan'):
                if field in changed:
                    grow[field] = localized.get(field, '')
            if 'canonical_link' in changed and 'sitemap_hostname' in rendered[plugin_key]:
                grow['sitemap_hostname'] = rendered[plugin_key]['sitemap_hostname']
            if 'hook_sentence_image' in changed:
                image = localized.get('hook_sentence_image', '')
                if image:
                    data, filename = image_bytes(image)
                    relative = f'assets/hook-sentence/{filename}'
                    put(f'{code}/{relative}', data)
                    grow['hook_sentence_image'] = relative
                else:
                    grow['hook_sentence_image'] = ''
            if grow:
                plugins[plugin_key] = grow
        if not plugins and 'pluginsConfig' not in original_overrides:
            overrides.pop('pluginsConfig')
        if overrides != original_overrides:
            put_json(f'{code}/book.json', overrides)
            local_books[code] = overrides
    if common != original:
        put_json('book.json', common)
    patch_entries = {}
    if not upgrade:
        patch_entries = repository_patches(repository, parent, branch, site, effective_layout, layout_path, manifest,
                                           book=common, local_books=local_books)
        if (enabled_languages - current_languages.keys()) & {'zh-hant', 'ja'}:
            script_path = path('scripts/subdirectory_summary.py')
            script = repository.read(script_path, parent, optional=True)
            if script and hashlib.sha256(script).hexdigest() == LEGACY_SUMMARY_FORMATTER:
                updated = Repository(TEMPLATE_API, repository.headers).read('scripts/subdirectory_summary.py', template_ref)
                patch_entries[script_path] = entry(script_path, repository.blob(updated))
    if before_publish:
        before_publish()
    return repository.commit(parent, entries, branch, upgrade_head, patch_entries=patch_entries, publish_parent=publish_parent)
