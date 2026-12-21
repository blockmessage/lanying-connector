import io
import json
import unittest
import zipfile
from unittest.mock import MagicMock, patch

import lanying_site_template as kb
from test_grow_ai_patch import load_grow_ai


class TemplateArchiveTest(unittest.TestCase):
    def test_build_files_and_workflow_come_from_one_pinned_archive(self):
        archive = io.BytesIO()
        with zipfile.ZipFile(archive, 'w') as bundle:
            for path in (*kb.OLD_BLOBS, *kb.NEW_FILES, 'book.json', 'zh-hans/README.md'):
                bundle.writestr('template/' + path, 'from archive: ' + path)
        with patch.object(kb.requests, 'get') as download, patch.object(kb.requests, 'request') as api:
            download.return_value.content = archive.getvalue()
            files = kb.template_files({})
            download.assert_called_once_with(f'https://api.github.com/repos/lanying-ai/seenical-gitbook/zipball/{kb.KB_REF}',
                                             headers={}, timeout=25)
            api.assert_not_called()
        self.assertEqual(set(files), set(kb.OLD_BLOBS) | set(kb.NEW_FILES))
        self.assertEqual(files[kb.WORKFLOW], 'from archive: ' + kb.WORKFLOW)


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
        files = patch.object(kb, 'template_files', side_effect=lambda headers: {'Makefile': 'v1'})
        self.download = files.start()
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
                return {'sha': 'base', 'tree': [dict(path=p, mode='100644', sha=v) for p, v in self.tree.items()]}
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

    def test_direct_publishes_one_commit_without_a_pr(self):
        check = self.run_action()
        self.assertFalse(check['via_pr'])
        self.assertFalse(self.writes)
        self.download.assert_not_called()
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
        self.site['commit_type'] = 'pull_request'
        self.assertEqual('changed', self.run_action(rev)['status'])
        self.site['commit_type'] = 'branch'
        self.parent = 'newer'
        self.assertEqual('changed', self.run_action(rev)['status'])
        self.assertFalse(self.writes)

    def test_policy_changes_during_upload_do_not_advance_branch(self):
        rev = self.run_action()['revision']
        def download(headers):
            self.site['commit_type'] = 'pull_request'
            return {'Makefile': 'v1'}

        self.download.side_effect = download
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

        def start_preview(headers):
            self.site['active_preview_id'] = 'later'
            return {}

        self.download.side_effect = start_preview
        self.assertEqual('changed', self.run_action(revision)['status'])
        self.assertEqual('v0', self.parent)

    def test_old_custom_summary_is_not_silently_disabled(self):
        self.tree.update(dict.fromkeys(kb.LEGACY_SUMMARY, 'custom'))
        self.assertEqual(sorted(kb.LEGACY_SUMMARY), self.run_action()['conflicts'])
        self.tree.update({p: next(iter(ids)) for p, ids in kb.LEGACY_SUMMARY.items()})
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
