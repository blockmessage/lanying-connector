import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path
import subprocess
import sys
import tempfile
import xml.etree.ElementTree as ET
import unittest
from unittest.mock import MagicMock, patch

import lanying_site_template as kb
from test_grow_ai_patch import load_grow_ai


class TemplateBundleTest(unittest.TestCase):
    def test_large_upgraded_feed_is_readable_by_the_subscription_reader(self):
        from lanying_feed_reader import xml_page
        with patch.object(sys, 'path', [str(kb.KB_TEMPLATE / 'scripts'), *sys.path]):
            from machine_index import write_feed
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            base = 'https://kb.example.org'
            items = [(datetime.fromtimestamp(i, timezone.utc), f'{base}/{i}.html', {'title': str(i)})
                     for i in range(501)]
            write_feed(root, base, 'en', 'rss.xml', items)
            rows, _ = xml_page((root / 'rss.xml').read_bytes(), 'application/rss+xml', base + '/rss.xml', None)
            self.assertEqual([row['published'] for row in rows], list(range(500, 400, -1)))

    def test_upgrade_only_uses_the_reviewed_local_build_files(self):
        with patch('requests.sessions.Session.request', side_effect=AssertionError('unexpected network request')):
            files = kb.template_files()
        self.assertEqual(set(files), set(kb.OLD_BLOBS) | set(kb.NEW_FILES))
        # Preserve the exact files used by pending upgrades and PR retries.
        digest = hashlib.sha256()
        for path, content in sorted(files.items()):
            digest.update(path.encode() + b'\0' + content.encode() + b'\0')
        self.assertEqual(kb.KB_REVISION, digest.hexdigest())

    def test_upgrade_publishes_only_rendered_articles_in_the_legacy_root_feed(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / 'book.json').write_text('{}')
            (root / 'site-layout.json').write_text(json.dumps(dict(
                version=2, default_language='en', legacy_root_language='en',
                languages={'en': dict(source_dir='en', public_path='/')})))
            (root / 'en').mkdir()
            (root / 'en/post.md').write_text('Post')
            native = root / '_book'
            (native / 'en').mkdir(parents=True)
            (native / 'en/index.html').write_text('<head></head>')
            (native / 'en/post.html').write_text('<head></head><header class="kb-header" data-kb-source="post.md"></header>')
            (native / '.kb-page-routes.json').write_text(json.dumps({
                'articles': {'en/post.md': {'title': 'A & B'}, 'en/draft.md': {'title': 'Draft'}}}))
            base = 'https://kb.example.org/docs/'
            subprocess.run([sys.executable, '-B', str(kb.KB_TEMPLATE / kb.LAYOUT), '--site-url', base],
                           cwd=root, check=True, stdout=subprocess.PIPE)
            out = root / '.build/_book'
            feed = ET.parse(out / 'rss.xml')
            self.assertEqual([item.text for item in feed.findall('channel/item/title')], ['A & B'])
            self.assertEqual(feed.findtext('channel/item/link'), base + 'post.html')
            self.assertIn(base + 'rss.xml', (out / 'post.html').read_text())

    def test_migrated_site_can_upgrade_on_either_default_branch(self):
        repo = MagicMock()
        repo.json.return_value = {'language': 'en', 'plugins': ['seenical']}
        repo.request.return_value = {'tree': [kb.languages.entry(p, 'old') for p in ('README.md', 'SUMMARY.md')]}
        repo.blob.side_effect = kb.blob_sha
        for branch in ('master', 'main'):
            with self.subTest(branch=branch):
                repo.read.side_effect = [None, b'make refine release_finish']
                entries = kb.languages.legacy_upgrade_entries(repo, 'base', 'en', branch)
                workflow = (kb.languages.LEGACY_TEMPLATE / kb.WORKFLOW).read_bytes()
                workflow = workflow.replace(b'- master\n', f'- {branch}\n'.encode(), 2)
                self.assertEqual(kb.blob_sha(workflow), entries[kb.WORKFLOW]['sha'])
                repo.read.side_effect = None
                repo.read.return_value = workflow
                tree = [item for item in entries.values() if item['sha']]
                tree.extend(kb.languages.entry(p, 'old') for p in ('LANGS.md', 'book.json'))
                self.assertEqual({}, kb.preflight(repo, 'head', branch, {'languages': ['en']}, {'tree': tree}))


class TemplateUpgradeTest(unittest.TestCase):
    def setUp(self):
        self.app = load_grow_ai()
        url = 'https://github.com/team/docs'
        self.site = dict(type='gitbook', github_hosting='on', github_url=url, github_hosting_url=url,
                         github_base_branch='main', language='en', commit_type='branch')
        self.info = dict(id=17, full_name='team/docs', default_branch='main', permissions={'push': True})
        self.manifest = dict(template='seenical', repository_version=1, patch_level=2, custom='keep',
                             default_language='en', languages={'en': dict(source_dir='en', public_path='/en/')})
        self.repo = kb.languages.Repository('not-used', {})
        self.repo.read = self.read
        self.repo.request = MagicMock(side_effect=self.request)
        self.tree = {p: next(iter(ids)) for p, ids in kb.OLD_BLOBS.items()}
        self.tree.update(dict.fromkeys(['LANGS.md', 'seenical.json', 'book.json', 'en/README.md', 'en/SUMMARY.md'], 'old'))
        self.parent = 'v0'
        self.pulls = []
        self.writes = []
        self.redis = MagicMock()
        env = patch.dict('os.environ', GITHUB_HOSTING_ORG='team', GITHUB_HOSTING_TOKEN='mock')
        env.start()
        self.addCleanup(env.stop)
        self.app.get_site = lambda *args: self.site.copy()
        self.app.github_repository_info = lambda *args: self.info
        self.app.managed_site_repository = lambda site: (self.repo, 'team', 'docs')
        self.app.lanying_redis.get_redis_connection = lambda: self.redis
        self.app.lanying_redis.redis_hget = lambda *args: None
        self.app.lanying_redis.redis_get = lambda *args: 'receipt'
        self.app.publication_stage = MagicMock(return_value='building')
        self.extra_files = {}
        files = patch.object(kb, 'template_files', return_value={'Makefile': 'v1'})
        self.load_files = files.start()
        self.addCleanup(files.stop)

    def read(self, path, ref, optional=False):
        if path in self.extra_files:
            return self.extra_files[path]
        if path == 'seenical.json' and self.manifest:
            return json.dumps(self.manifest).encode()
        if path == 'book.json':
            return b'{"plugins":["seenical"]}'
        if not optional:
            return b'custom'

    def request(self, method, path, **opts):
        if method == 'GET':
            if path == 'git/ref/heads/main':
                return {'object': {'sha': self.parent}}
            if path == 'pulls':
                return self.pulls
            if path == 'git/trees/' + self.parent:
                return {'sha': 'base', 'tree': [kb.languages.entry(p, v) for p, v in self.tree.items()]}
            if path in ('compare/v0...migration', 'compare/new...migration'):
                return {'status': 'ahead' if path == 'compare/v0...migration' else 'diverged'}
            if path.startswith('git/ref/heads/' + kb.PR_PREFIX):
                return None
            self.fail(path)
        data = opts['json']
        self.writes.append((method, path, data))
        if path == 'git/trees':
            self.assertEqual('base', data['base_tree'])
            self.entries = {item['path']: item['content'] for item in data['tree']}
            return {'sha': 'tree'}
        if path == 'git/commits':
            self.assertEqual([self.parent], data['parents'])
            self.assertEqual('Upgrade Seenical knowledge base template to v1', data['message'])
            return {'sha': 'v1'}
        if path == 'git/refs/heads/main':
            self.assertEqual({'sha': 'v1', 'force': False}, data)
            self.parent = 'v1'
            self.manifest = json.loads(self.entries['seenical.json'])
        elif path == 'pulls':
            self.pulls.append({'html_url': 'https://github.com/team/docs/pull/1',
                               'number': 1, 'state': 'open', 'draft': False,
                               'base': {'repo': self.info, 'sha': self.parent, 'ref': data['base']},
                               'head': {'repo': self.info, 'sha': 'v1', 'ref': data['head']}})
            return self.pulls[0]
        elif path != 'git/refs':
            self.fail(path)

    def run_action(self, revision=None):
        return self.app.configure_site_template('app', 'site', revision)

    def flat_growai(self):
        self.manifest = None
        self.tree = {'README.md': 'home', 'SUMMARY.md': 'contents', 'book.json': 'book',
                     '.gitignore': '6349fc6ab52f9fdc80033203cb67630e33130a07',
                     'scripts/subdirectory_summary.escript': 'e8e7cdbb974fb7ee056810175885d3ce890dec3a',
                     'tests/test_subdirectory_summary.py': '83a598ae28837a1ac63f3ce43362e4ed910dda87'}
        self.site.update(app_id='app', site_id='site', agent_tools_revision=4)
        self.extra_files['book.json'] = b'{"plugins":["lanying-grow-ai@^1.0.13"]}'

    def migrate(self, revision):
        return self.app.configure_site_template('app', 'site', migration_revision=revision)

    def test_only_official_flat_gitignore_is_recognized(self):
        self.tree['.gitignore'] = '6349fc6ab52f9fdc80033203cb67630e33130a07'
        self.assertEqual('ready', self.run_action()['status'])
        self.tree['.gitignore'] = 'custom'
        self.assertEqual(['.gitignore'], self.run_action()['conflicts'])
        self.assertFalse(self.writes)

    def test_flat_migration_preserves_exclusions_and_custom_downloads(self):
        self.flat_growai()
        self.app.sync_hosted_languages = MagicMock()
        revision = self.run_action()['revision']
        for path in ('.ignore', '.bookignore', '.gitignore', 'scripts/docs/download.txt',
                     'tests/example-data.json', 'tests/test_subdirectory_summary.py'):
            with self.subTest(path=path), patch.dict(self.tree, {path: 'custom'}):
                check = self.run_action()
                self.assertEqual('conflict', check['status'])
                self.assertEqual([path], check['conflicts'])
                self.assertNotIn('revision', check)
                self.assertEqual('changed', self.migrate(revision)['status'])
        self.app.sync_hosted_languages.assert_not_called()
        self.assertFalse(self.writes)

    def test_flat_migration_finds_pr_after_lost_response(self):
        self.flat_growai()
        self.site['commit_type'] = 'pull_request'
        url = 'https://github.com/team/docs/pull/9'
        head = dict(ref='seenical-language-upgrade-123456abcdef', repo=self.info, sha='migration')
        self.pulls.append(dict(head=dict(head, repo={'full_name': 'other/docs'}), html_url='fork'))
        revision = self.run_action()['revision']

        def lost_response(*args, **kwargs):
            kwargs['before_publish'](head['ref'], 'digest')
            self.pulls.append(dict(head=head, html_url=url))
            raise TimeoutError()

        self.app.sync_hosted_languages = MagicMock(side_effect=lost_response)
        with self.assertRaises(TimeoutError):
            self.migrate(revision)
        for result in (self.run_action(), self.migrate(revision)):
            self.assertEqual('review', result['status'])
            self.assertEqual(url, result['pr_url'])
        self.parent = 'new'
        for result in (self.run_action(), self.migrate(revision)):
            self.assertEqual('stale_pr', result['status'])
            self.assertEqual(url, result['pr_url'])
        self.app.sync_hosted_languages.assert_called_once()

    def test_flat_migration_rechecks_pr_before_publishing_under_lock(self):
        self.flat_growai()
        self.site['commit_type'] = 'pull_request'

        def retry(site, **kwargs):
            self.pulls.append(dict(head=dict(ref='seenical-language-upgrade-123456abcdef', repo=self.info,
                                             sha='migration'), html_url='https://github.com/team/docs/pull/9'))
            return site

        with patch.object(self.app, 'site_with_logo_domain', side_effect=retry):
            self.assertEqual('changed', self.migrate(self.run_action()['revision'])['status'])
        with patch.object(self.app, 'site_with_logo_domain', return_value=self.site):
            with self.assertRaisesRegex(ValueError, 'existing language upgrade'):
                self.app.sync_hosted_languages(self.site, self.site, adopt_seenical=True)
            self.site['language_upgrade_url'] = self.pulls[0]['html_url']
            self.site['language_upgrade_digest'] = kb.languages.upgrade_digest(self.site)
            self.parent = 'new'
            with patch.object(self.repo, 'upgrade_is_open', return_value=True), self.assertRaisesRegex(
                    ValueError, 'existing language upgrade'):
                self.app.sync_hosted_languages(self.site, self.site, adopt_seenical=True)
        self.assertFalse(self.writes)

    def test_retry_checks_saved_branch_against_base_before_adoption(self):
        manifest = self.manifest
        self.flat_growai()
        self.repo.api = 'https://api.github.test/repos/team/docs'
        head = kb.LANGUAGE_PR_PREFIX + '123456abcdef'
        self.site.update(commit_type='pull_request', site_languages_sync_pending='on', language_upgrade_head=head)
        self.site['language_upgrade_digest'] = kb.languages.upgrade_digest(self.site)
        self.app.site_with_logo_domain = lambda site, **kwargs: site
        self.app.save_book_sync_result = MagicMock()
        self.app.site_book_baseline = MagicMock(return_value={})

        def request(method, path, **kwargs):
            if path == 'git/ref/heads/' + head:
                return {'object': {'sha': 'migration'}}
            return self.request(method, path, **kwargs)

        self.repo.request.side_effect = request
        with patch.object(kb.languages, 'adopt_growai_repository', return_value='prepared'), \
                patch.object(kb.languages, 'sync', return_value='url') as sync:
            for flat in (True, False):
                self.manifest = None if flat else manifest
                for parent in ('v0', 'new'):
                    with self.subTest(flat=flat, parent=parent):
                        self.parent = parent
                        self.repo.request.reset_mock()
                        self.app.sync_hosted_languages(self.site, self.site, adopt_seenical=True)
                        chosen = sync.call_args.kwargs['upgrade_head']
                        self.assertTrue(chosen.startswith(kb.LANGUAGE_PR_PREFIX))
                        self.assertEqual(parent == 'v0', chosen == head)
                        self.repo.request.assert_any_call('GET', f'compare/{parent}...migration', params={'per_page': 1})

    def test_growai_language_layout_rechecks_open_upgrade_pr(self):
        self.extra_files['book.json'] = b'{"plugins":["lanying-grow-ai"]}'
        url = 'https://github.com/team/docs/pull/9'
        self.site.update(app_id='app', site_id='site', commit_type='pull_request', language_upgrade_url=url)
        self.site['language_upgrade_digest'] = kb.languages.upgrade_digest(self.site)
        self.pulls.append(dict(head=dict(ref=kb.LANGUAGE_PR_PREFIX + '123456abcdef', repo=self.info,
                                         sha='migration'), html_url=url))
        self.app.site_with_logo_domain = lambda site, **kwargs: site
        self.app.save_book_sync_result = MagicMock()
        with patch.object(self.repo, 'upgrade_is_open', return_value=True):
            result = self.app.sync_hosted_languages(self.site, self.site, adopt_seenical=True)
            self.assertEqual({'upgrade_url': url}, result)
            self.parent = 'new'
            with self.assertRaisesRegex(ValueError, 'existing language upgrade'):
                self.app.sync_hosted_languages(self.site, self.site, adopt_seenical=True)
        self.app.save_book_sync_result.assert_called_once()
        self.assertFalse(self.writes)

    def test_failed_settings_conflict_only_allows_finding_the_pr(self):
        self.flat_growai()
        revision = self.run_action()['revision']
        self.site.update(site_languages_sync_status='failed', site_languages_sync_pending='on',
                         site_languages_sync_error='open_pr_conflict')
        self.app.sync_hosted_languages = MagicMock()
        self.assertEqual({'status': 'busy'}, self.run_action())
        url = 'https://github.com/team/docs/pull/9'
        self.pulls.append(dict(head=dict(ref=kb.LANGUAGE_PR_PREFIX + '123456abcdef', repo=self.info,
                                         sha='migration'), html_url=url))
        self.assertEqual({'status': 'stale_pr', 'pr_url': url}, self.run_action())
        self.assertEqual({'status': 'busy'}, self.migrate(revision))
        self.assertEqual({'status': 'busy'}, self.run_action(revision))
        self.site['site_languages_sync_error'] = 'network'
        self.assertEqual({'status': 'busy'}, self.run_action())
        self.app.sync_hosted_languages.assert_not_called()
        self.assertFalse(self.writes)

    def test_migrated_root_waits_for_known_deployment_before_upgrade(self):
        self.manifest['legacy_root_language'] = 'en'
        self.manifest['languages']['en']['public_path'] = '/'
        for stage in ('', 'deployed'):
            self.app.publication_stage.return_value = stage
            check = self.run_action()
            self.assertEqual('ready', check['status'])
        for stage in ('building', 'site_queued', 'site_running', 'site_failed', 'build_failed', 'build_cancelled'):
            self.app.publication_stage.return_value = stage
            for result in (self.run_action(), self.run_action(check['revision'])):
                self.assertEqual(stage, result['status'])
                self.assertNotIn('revision', result)
        self.app.publication_stage.assert_called_with(self.redis, 'receipt', follow_retries=True)
        self.assertFalse(self.writes)

    def test_migration_needs_its_own_confirmation_and_unchanged_site(self):
        self.flat_growai()
        self.app.sync_hosted_languages = MagicMock()
        check = self.run_action()
        self.assertEqual('migration', check['status'])
        rev = check['revision']
        self.assertEqual('changed', self.run_action(rev)['status'])
        for field, value in [('active_preview_id', 'p'), ('language', 'ja'),
                             ('agent_tools_revision', 5), ('commit_type', 'pull_request')]:
            with patch.dict(self.site, {field: value}):
                self.assertEqual('changed', self.migrate(rev)['status'])
        self.parent = 'moved'
        self.assertEqual('changed', self.migrate(rev)['status'])
        self.app.sync_hosted_languages.assert_not_called()
        self.assertFalse(self.writes)

    def test_migration_rechecks_head_under_language_sync_lock(self):
        self.flat_growai()
        check = self.run_action()
        with patch.object(self.app, 'site_with_logo_domain', side_effect=self.move_head):
            self.assertEqual('changed', self.migrate(check['revision'])['status'])
        self.assertFalse(self.writes)

    def move_head(self, site, **kwargs):
        self.parent = 'moved'
        return site

    def test_migration_reuses_language_sync_and_rechecks_previews(self):
        self.flat_growai()
        url = 'https://github.com/team/docs/pull/2'

        def sync(old, site, *, adopt_seenical, migration_parent, before_publish):
            self.assertEqual(self.site, site)
            self.assertEqual(old, site)
            self.assertNotIn('site_languages', site)
            self.assertTrue(adopt_seenical)
            self.assertEqual(self.parent, migration_parent)
            before_publish('', '')
            return {'upgrade_url': url if site['commit_type'] == 'pull_request' else ''}

        self.app.sync_hosted_languages = sync
        self.assertEqual('migrated', self.migrate(self.run_action()['revision'])['status'])
        self.site['commit_type'] = 'pull_request'
        check = self.run_action()
        self.assertTrue(check['via_pr'])
        self.assertEqual({'status': 'review', 'pr_url': url}, self.migrate(check['revision']))
        self.site['language_upgrade_url'] = url
        with patch.object(self.repo, 'upgrade_is_open', return_value=True):
            self.assertEqual({'status': 'stale_pr', 'pr_url': url}, self.run_action())
        with patch.object(self.repo, 'upgrade_is_open', return_value=False):
            self.assertEqual('migration', self.run_action()['status'])
        del self.site['language_upgrade_url']

        def start_preview(*args, **kwargs):
            self.site['pending_preview_id'] = 'preview'
            kwargs['before_publish']('', '')
        self.app.sync_hosted_languages = start_preview
        self.assertEqual('changed', self.migrate(check['revision'])['status'])
        self.assertFalse(self.writes)

    def test_direct_publishes_one_commit_without_a_pr(self):
        check = self.run_action()
        self.assertFalse(check['via_pr'])
        self.assertFalse(self.writes)
        self.load_files.assert_not_called()
        result = self.run_action(check['revision'])
        self.assertEqual({'status': 'submitted', 'version': 1, 'sha': 'v1'}, result)
        self.assertFalse(self.pulls)
        self.assertEqual(['git/trees', 'git/commits', 'git/refs/heads/main'], [p for _, p, _ in self.writes])
        self.assertEqual({'Makefile', 'seenical.json'}, set(self.entries))
        self.assertEqual('keep', self.manifest['custom'])
        self.site['active_preview_id'] = 'after'
        for stage in ('building', 'deployed', 'site_failed', 'build_failed', ''):
            self.app.publication_stage.return_value = stage
            self.assertEqual(stage or 'submitted', self.run_action()['status'])

    def test_manual_site_keeps_review_and_marks_pr_stale_when_base_advances(self):
        self.site['commit_type'] = 'pull_request'
        check = self.run_action()
        self.assertTrue(check['via_pr'])
        result = self.run_action(check['revision'])
        self.assertEqual('review', result['status'])
        def publish_while_checking(method, path, **opts):
            if path == 'pulls':
                self.site['active_preview_id'] = 'later'
                self.parent = 'new'
            return self.request(method, path, **opts)

        self.repo.request.side_effect = publish_while_checking
        stale = self.run_action(check['revision'])
        self.assertEqual('stale_pr', stale['status'])
        self.assertEqual(result['pr_url'], stale['pr_url'])
        self.assertTrue(stale['has_preview'])
        self.assertEqual(4, len(self.writes))

    def test_requires_fresh_confirmation(self):
        rev = self.run_action()['revision']
        with patch.object(kb, 'KB_REVISION', 'different-bundle'):
            self.assertEqual('changed', self.run_action(rev)['status'])
        self.site['commit_type'] = 'pull_request'
        self.assertEqual('changed', self.run_action(rev)['status'])
        self.site['commit_type'] = 'branch'
        self.parent = 'newer'
        self.assertEqual('changed', self.run_action(rev)['status'])
        self.assertFalse(self.writes)

    def test_policy_changes_during_upload_do_not_advance_branch(self):
        rev = self.run_action()['revision']
        def load_files():
            self.site['commit_type'] = 'pull_request'
            return {'Makefile': 'v1'}

        self.load_files.side_effect = load_files
        self.assertEqual('changed', self.run_action(rev)['status'])
        self.assertEqual(['git/trees', 'git/commits'], [p for _, p, _ in self.writes])
        self.assertEqual('v0', self.parent)

    def test_loop_publishing_during_upgrade_prevents_default_branch_write(self):
        rev = self.run_action()['revision']
        def concurrent_publish(method, path, **opts):
            response = self.request(method, path, **opts)
            if path == 'git/commits':
                self.parent = 'loop'
            return response

        self.repo.request.side_effect = concurrent_publish
        self.assertEqual('changed', self.run_action(rev)['status'])
        self.assertEqual('loop', self.parent)
        self.assertFalse(self.pulls)
        self.assertEqual(['git/trees', 'git/commits'], [p for _, p, _ in self.writes])

    def test_reuse_only_an_exact_previously_created_pr_branch(self):
        self.site['commit_type'] = 'pull_request'
        rev = self.run_action()['revision']
        commit = {'tree': {'sha': 'custom'}, 'parents': [{'sha': 'v0'}]}

        def interrupted_request(method, path, **opts):
            if path.startswith('git/ref/heads/' + kb.PR_PREFIX):
                return {'object': {'sha': 'prior'}}
            if path == 'git/commits/prior':
                return commit
            return self.request(method, path, **opts)

        self.repo.request.side_effect = interrupted_request
        self.assertEqual('conflict', self.run_action(rev)['status'])
        commit['tree']['sha'] = 'tree'
        self.assertEqual('review', self.run_action(rev)['status'])
        self.assertEqual(['git/trees', 'git/trees', 'pulls'], [p for _, p, _ in self.writes])

    def test_mixed_push_and_pr_branches_block_upgrade_before_writes(self):
        official = (kb.languages.LEGACY_TEMPLATE / kb.WORKFLOW).read_bytes()
        for trigger in (b'push', b'pull_request'):
            with self.subTest(trigger=trigger):
                section = trigger + b':\n    branches:\n      - '
                mixed = official.replace(section + b'master\n', section + b'main\n')
                self.tree[kb.WORKFLOW] = kb.blob_sha(mixed)
                self.extra_files[kb.WORKFLOW] = mixed
                self.assertEqual([kb.WORKFLOW], self.run_action().get('conflicts'))
                self.load_files.assert_not_called()
                self.assertFalse(self.writes)

    def test_flat_site_custom_files_and_unsupported_version_never_written(self):
        self.tree.update({'Makefile': 'custom', 'assets/kb.css': 'custom', kb.WORKFLOW: 'custom'})
        self.assertEqual(sorted(['Makefile', 'assets/kb.css', kb.WORKFLOW]), self.run_action()['conflicts'])
        self.manifest['kb_template_version'] = 2
        self.assertEqual('unsupported', self.run_action()['status'])
        self.manifest = None
        self.assertEqual('migration', self.run_action()['status'])
        self.assertFalse(self.writes)

    def test_only_standard_writable_managed_repositories(self):
        self.info['permissions']['push'] = False
        self.assertEqual('permission', self.run_action()['status'])
        self.site['github_base_branch'] = 'dev'
        self.assertEqual('unsupported', self.run_action()['status'])
        self.site['site_languages_sync_pending'] = 'on'
        self.assertEqual('busy', self.run_action()['status'])
        self.site['github_hosting'] = 'off'
        self.assertEqual('unsupported', self.run_action()['status'])
        self.assertFalse(self.writes)

    def test_previews_block_upgrade_even_when_created_after_confirmation(self):
        revision = self.run_action()['revision']
        for field in ('active_preview_id', 'pending_preview_id'):
            self.site[field] = 'preview-id'
            self.assertEqual('preview', self.run_action(revision)['status'])
            del self.site[field]
        self.assertFalse(self.writes)

        def start_preview():
            self.site['active_preview_id'] = 'later'
            return {}

        self.load_files.side_effect = start_preview
        self.assertEqual('changed', self.run_action(revision)['status'])
        self.assertEqual('v0', self.parent)

    def test_old_custom_summary_is_not_silently_disabled(self):
        self.tree.update(dict.fromkeys(kb.languages.LEGACY_SUMMARY, 'custom'))
        self.assertEqual(sorted(kb.languages.LEGACY_SUMMARY), self.run_action()['conflicts'])
        self.tree.update({p: next(iter(ids)) for p, ids in kb.languages.LEGACY_SUMMARY.items()})
        self.assertEqual('ready', self.run_action()['status'])

    def test_first_official_manifest_requires_legacy_language_layout(self):
        self.extra_files['seenical.json'] = b'{\n    "repository_version": 1\n}\n'
        self.assertEqual('conflict', self.run_action()['status'])
        self.extra_files['site-layout.json'] = kb.languages.json_bytes(
            dict(version=2, languages=self.manifest['languages'], default_language='en'))
        self.tree['site-layout.json'] = 'old'
        check = self.run_action()
        self.assertEqual('ready', check['status'])
        self.extra_files['seenical.json'] = b'{"repository_version":1,"template":"custom"}'
        self.assertEqual('conflict', self.run_action(check['revision'])['status'])
        self.assertFalse(self.writes)
