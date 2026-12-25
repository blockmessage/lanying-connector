"""Explicit, in-place upgrade of a hosted Seenical language tree."""
import hashlib
import io
import json
import zipfile
from urllib.parse import quote

import requests

import lanying_site_languages as languages


# Release the template before enabling this upgrade. Never fetch a moving branch.
KB_REF = '74d1c3cfac4ad35c015c94deb0624006ce89f610'
UPGRADE_MESSAGE = 'Upgrade Seenical knowledge base template to v1'
WORKFLOW = '.github/workflows/build.yml'
LEGACY_WORKFLOW_DIGEST = '0470785c506ff4f81af69a1fae222daabfa8b3c992498e3b408a68466b5ac36a'
LAYOUT = 'scripts/language_layout.py'
# Blob IDs from the official pre-KB templates. Missing new files are added,
# never replace arbitrary customer files that happen to use the same name.
OLD_BLOBS = {
    '.bookignore': {'ad4f42084d175bc3d5d9b8a7a73c97165359cb92', '2063667632598524cc6dc79e4e9e9837cf0454e1',
                    '55f90d219bcff8f1fc5e29f3fdaa1a7916502232'},  # layout_patch_v1 appends /seenical.json
    '.gitignore': languages.OFFICIAL_GITIGNORE,
    'Makefile': {'49df0888cb3f34077b33a68c10b84109938d4c30', 'dcfa4fed0924c158104270d1bafc0ba56c671dd5'},
    'scripts/build_languages.py': {languages.NATIVE_BUILD_BLOB},
    LAYOUT: {'02f5b9f1ad77d81aefd1bfbae2054e20ecc48f59', '04631a00f85796a0be1a3f18b96f568499e8bce0'},
    WORKFLOW: {'6880f18959d664495d73c97e1bc528f31181156b', languages.SUBMIT_WORKFLOW_BLOB},
}
NEW_FILES = ('assets/kb.css', 'assets/kb-controls.js', 'scripts/catalog.py',
             'scripts/read_summary.js', 'scripts/machine_index.py')
PR_PREFIX = 'seenical-kb-v1-'
LANGUAGE_PR_PREFIX = 'seenical-language-upgrade-'


def template_files(headers):
    # Read the pinned archive once. Only send the build files as UTF-8 Git tree
    # entries. Do not copy template articles, customer settings or sample assets.
    response = requests.get(f'{languages.TEMPLATE_API}/zipball/{KB_REF}', headers=headers, timeout=25)
    response.raise_for_status()
    with zipfile.ZipFile(io.BytesIO(response.content)) as archive:
        root = archive.namelist()[0].split('/')[0]
        return {path: archive.read(f'{root}/{path}').decode('utf-8')
                for path in (*OLD_BLOBS, *NEW_FILES)}


def standard_file(repo, parent, branch, path, item):
    if item['mode'] != '100644':
        return False
    if item['sha'] in OLD_BLOBS[path]:
        return True
    if path == LAYOUT:
        return languages.known_layout_builder(repo.read(path, parent))
    if path == WORKFLOW:
        workflow = repo.read(path, parent).replace(f'      - {branch}\n'.encode(), b'      - master\n', 2)
        return hashlib.sha256(workflow).hexdigest() in {
            languages.LEGACY_WORKFLOW_SHA256, languages.GITHUB_WAIT_WORKFLOW_SHA256,
            languages.CONNECTOR_WAIT_WORKFLOW_SHA256, languages.QUEUED_WAIT_WORKFLOW_SHA256,
            languages.LONG_WAIT_WORKFLOW_SHA256, languages.SUBMIT_ONLY_WORKFLOW_SHA256,
            LEGACY_WORKFLOW_DIGEST}
    return False


def preflight(repo, parent, branch, layout, tree):
    if tree.get('truncated'):
        return {'status': 'unsupported'}
    if layout is None:
        blocked = languages.flat_migration_conflicts(tree['tree'])
        return {'status': 'conflict', 'conflicts': blocked} if blocked else {}
    paths = {item['path']: item for item in tree['tree']}
    required = ['LANGS.md', 'book.json', *(f'{code}/{file}' for code in layout['languages']
                                          for file in ('README.md', 'SUMMARY.md'))]
    blocked = {path for path in required if paths.get(path, {}).get('mode') != '100644'}
    for path in ('seenical.json', 'site-layout.json'):
        if path in paths and paths[path]['mode'] != '100644':
            blocked.add(path)
    if 'book.json' not in blocked:
        try:
            book = repo.json('book.json', parent)
        except (json.JSONDecodeError, UnicodeDecodeError):
            book = None
        structure = book.get('structure', {}) if isinstance(book, dict) else None
        if (not isinstance(structure, dict) or languages.site_plugin_key(book) != 'seenical'
                or book.get('root', '.') != '.'
                or structure.get('readme', 'README.md') != 'README.md'
                or structure.get('summary', 'SUMMARY.md') != 'SUMMARY.md'):
            blocked.add('book.json')
    for path in OLD_BLOBS:
        if path not in paths:
            if path not in ('.gitignore', 'scripts/build_languages.py'):
                blocked.add(path)
        elif not standard_file(repo, parent, branch, path, paths[path]):
            blocked.add(path)
    blocked.update(path for path in NEW_FILES if path in paths)
    for path, official in languages.LEGACY_SUMMARY.items():
        if path in paths and (paths[path]['mode'] != '100644' or paths[path]['sha'] not in official):
            blocked.add(path)
    blocked.update(f'{code}/{path}' for code in layout['languages'] for path in NEW_FILES
                   if path.startswith('assets/') and f'{code}/{path}' in paths)
    for directory in ('scripts', 'assets', '.github', '.github/workflows'):
        if directory in paths and paths[directory]['type'] != 'tree':
            blocked.add(directory)
    if blocked:
        return {'status': 'conflict', 'conflicts': sorted(blocked)}
    return {}


def upgrade_layout(repo, parent, site):
    try:
        return languages.read_site_layout(repo, parent, {**site, 'site_template': 'seenical'})
    except languages.SiteLayoutError as error:
        # Official 5cc20d9 predates the template field. Only accept its exact
        # manifest alongside a separately validated legacy language layout.
        if (error.filename != 'seenical.json' or error.reason != 'template'
                or repo.read('seenical.json', parent) != languages.json_bytes({'repository_version': 1})):
            raise
        layout, path, _ = languages.read_site_layout(repo, parent, {})
        if not layout or path != 'site-layout.json':
            raise
        return layout, path, {}


def pending_upgrade(repo, name, branch, *, flat=False):
    prefixes = (PR_PREFIX, LANGUAGE_PR_PREFIX) if flat else (PR_PREFIX,)
    page = 1
    while True:
        pulls = repo.request('GET', 'pulls', params={'state': 'open', 'base': branch, 'per_page': 100, 'page': page})
        for pull in pulls:
            head = pull['head']
            if head['ref'].startswith(prefixes) and (head.get('repo') or {}).get('full_name') == name:
                return pull
        if len(pulls) < 100:
            return None
        page += 1


def stale_upgrade(repo, pull, parent):
    head = pull['head']
    if head['ref'].startswith(PR_PREFIX):
        return head['ref'] != PR_PREFIX + parent
    return stale_language_upgrade(repo, parent, head['sha'])


def stale_language_upgrade(repo, parent, sha):
    # Language branch names use a random suffix. Check the actual commit ancestry.
    comparison = repo.request('GET', f'compare/{parent}...{sha}', params={'per_page': 1})
    return comparison['status'] != 'ahead'


def upgrade(repo, site, info, revision, current_site, deployment, *, has_preview):
    name = info['full_name']
    branch = site.get('github_base_branch') or 'master'
    if branch != info['default_branch'] or site.get('commit_type') not in ('branch', 'commit', 'pull_request'):
        return {'status': 'unsupported'}

    def tip():
        return repo.request('GET', 'git/ref/heads/' + quote(branch, safe='/'))['object']['sha']

    parent = tip()
    layout, path, manifest = upgrade_layout(repo, parent, site)
    flat = layout is None
    if not flat and layout.get('version') != 2:
        return {'status': 'migration'}
    manifest = manifest or {}
    version = manifest.get('kb_template_version', 0)
    if type(version) is not int or version not in (0, 1) or manifest.get('patch_level', 0) > languages.PATCH_LEVEL:
        return {'status': 'unsupported'}
    if version == 1:
        return {'status': deployment(name, branch, parent) or 'submitted', 'version': 1, 'sha': parent}
    if not flat and site.get('language') not in layout['languages']:
        return {'status': 'conflict', 'conflicts': [path]}
    pull = pending_upgrade(repo, name, branch, flat=flat)
    if pull:
        stale = stale_upgrade(repo, pull, tip())
        return {'status': 'stale_pr' if stale else 'review', 'version': 0, 'pr_url': pull['html_url'],
                'has_preview': has_preview()}
    if has_preview():
        return {'status': 'preview', 'version': 0}
    if not (info.get('permissions') or {}).get('push') or info.get('archived') or info.get('disabled'):
        return {'status': 'permission'}
    use_pr = site['commit_type'] == 'pull_request'
    snapshot = [info['id'], name, branch, parent, use_pr, KB_REF]
    if flat:
        if revision is not None:
            return {'status': 'changed'}
        if site.get('language_upgrade_url') and repo.upgrade_is_open(site['language_upgrade_url']):
            # An open PR outside the current base/branch selection is not safe to recommend.
            return {'status': 'stale_pr', 'pr_url': site['language_upgrade_url']}
        if (site.get('language') not in languages.LANGUAGES or site.get('language_upgrade_head')
                or (site.get('site_languages') or {}).get('overrides')
                or languages.site_plugin_key(repo.json('book.json', parent)) != 'lanying-grow-ai'):
            return {'status': 'migration'}
        snapshot.extend(['migrate', site['language'], site.get('agent_tools_revision')])
    elif layout.get('legacy_root_language'):
        stage = deployment(name, branch, parent)
        if stage and stage != 'deployed':
            return {'status': stage, 'version': 0, 'sha': parent}
    expected = hashlib.sha256(json.dumps(snapshot).encode()).hexdigest()
    if revision is not None and revision != expected:
        return {'status': 'changed'}
    tree = repo.request('GET', f'git/trees/{parent}', params={'recursive': '1'})
    issue = preflight(repo, parent, branch, layout, tree)
    if issue:
        return {'version': 0, **issue}
    if flat:
        return {'status': 'migration', 'via_pr': use_pr, 'sha': parent, 'revision': expected}
    if revision is None:
        return {'status': 'ready', 'version': 0, 'via_pr': use_pr, 'revision': expected}
    # Legacy sites retain their authoritative site-layout.json.
    manifest = {'template': 'seenical', 'repository_version': 1, **manifest}
    return publish(repo, branch, parent, tree['sha'], manifest, use_pr,
                   lambda: current_site() and tip() == parent)


def publish(repo, branch, parent, tree_sha, manifest, use_pr, check_current):
    files = template_files(repo.headers)
    # Leave the end of the file untouched for normal Connector patch_level updates.
    manifest.pop('kb_template_version', None)
    files['seenical.json'] = languages.json_bytes({'kb_template_version': 1, **manifest}).decode()
    entries = {path: {'path': path, 'mode': '100644', 'type': 'blob', 'content': text}
               for path, text in files.items()}
    head = PR_PREFIX + parent
    existing = use_pr and repo.request('GET', f'git/ref/heads/{head}', missing_ok=True)
    if existing:
        # A previous request may have created the branch but lost the PR response.
        commit = repo.request('GET', 'git/commits/' + existing['object']['sha'])
        expected = repo.request('POST', 'git/trees', json={'base_tree': tree_sha, 'tree': list(entries.values())})
        if [p['sha'] for p in commit['parents']] != [parent] or commit['tree']['sha'] != expected['sha']:
            return {'status': 'conflict', 'conflicts': [head]}
        sha = existing['object']['sha']
    else:
        sha, _ = repo.create_commit(parent, tree_sha, entries, UPGRADE_MESSAGE)
    if not check_current():
        return {'status': 'changed'}
    if not use_pr:
        repo.request('PATCH', 'git/refs/heads/' + quote(branch, safe='/'), json={'sha': sha, 'force': False})
        return {'status': 'submitted', 'version': 1, 'sha': sha}
    if not existing:
        repo.request('POST', 'git/refs', json={'ref': f'refs/heads/{head}', 'sha': sha})
    pr = repo.request('POST', 'pulls', json={'head': head, 'base': branch,
                      'title': UPGRADE_MESSAGE,
                      'body': 'Verify the PR build and published page comparison before merging. Refresh the '
                              'upgrade status in Console. If the base changed, close this PR and restart.'})
    return {'status': 'review', 'version': 0, 'pr_url': pr['html_url']}
