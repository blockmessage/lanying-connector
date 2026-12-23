import base64
import io
import json
import os
import sys
import unittest
from contextlib import redirect_stdout, redirect_stderr
from unittest.mock import MagicMock, patch

import backfill_kb_agents as job
from test_grow_ai_patch import load_grow_ai


class BackfillTest(unittest.TestCase):
    def setUp(self):
        self.grow = load_grow_ai()
        self.redis = MagicMock()
        self.grow.lanying_redis.get_redis_connection = lambda: self.redis
        self.grow.lanying_redis.redis_hgetall = lambda redis, key: self.site.copy()
        self.grow.get_all_site_list = lambda: {'65': 'app'}
        self.name = 'old/seenical-gitbook-65-1'
        url = 'https://github.com/' + self.name
        self.site = dict(type='gitbook', status='normal', create_time='1', github_hosting='on',
                         github_hosting_url=url, github_base_branch='main', commit_type='branch',
                         **self.grow.repository_fields(17, self.name))
        self.info = dict(id=17, full_name=self.name, default_branch='main', permissions={'push': True})
        self.grow.github_repository_info = MagicMock(return_value=self.info)
        self.parent = 'before'
        self.files = {}
        self.manifest = dict(template='seenical', repository_version=1, kb_template_version=1,
                             default_language='en', languages={'en': dict(source_dir='en', public_path='/en/')})
        self.writes = []
        self.pr = ''
        self.branch = None
        self.api = []
        env = patch.dict(os.environ, GITHUB_HOSTING_ORG='old', GITHUB_HOSTING_TOKEN='old-secret',
                         SEENICAL_GITHUB_HOSTING_ORG='new', SEENICAL_GITHUB_HOSTING_TOKEN='new-secret')
        transport = patch.object(job.languages.Repository, 'request', autospec=True, side_effect=self.request)
        for mock in (env, transport):
            mock.start()
            self.addCleanup(mock.stop)

    def request(self, repo, method, path, **opts):
        self.api.append((method, path))
        if method == 'GET':
            if path == 'git/ref/heads/main':
                return {'object': {'sha': self.parent}}
            if path == 'git/trees/' + self.parent:
                return {'sha': 'tree', 'tree': list(self.files.values())}
            if path == 'contents/site-layout.json':
                return None
            if path == 'contents/seenical.json':
                if self.manifest is None:
                    return None
                return {'content': base64.b64encode(json.dumps(self.manifest).encode())}
            if path == 'git/ref/heads/' + job.HEAD:
                return self.branch
            if path == 'pulls':
                return [{'html_url': self.pr}] if self.pr else []
            if path.startswith('git/blobs/'):
                return dict(encoding='base64', content=base64.b64encode(self.ignore).decode())
            self.fail(path)
        data = opts['json']
        self.writes.append((method, path, data))
        if path == 'git/trees':
            self.assertEqual('tree', data['base_tree'])
            self.entries = {e['path']: e['content'] for e in data['tree']}
            return {'sha': 'updated-tree'}
        if path == 'git/commits':
            self.assertEqual(['before'], data['parents'])
            return {'sha': 'updated'}
        if path == 'git/refs/heads/main':
            self.assertEqual({'sha': 'updated', 'force': False}, data)
            self.parent = 'updated'
            self.files['AGENTS.md'] = {'path': 'AGENTS.md'}
        elif path == 'git/refs':
            self.branch = data
        elif path == 'pulls':
            self.pr = 'https://github.com/old/example/pull/1'
            return {'html_url': self.pr}
        else:
            self.fail(path)

    def process(self, apply=True):
        self.report = {}
        return job.backfill_site(self.grow, 'app', '65', 'guide', apply, self.report)

    def set_ignore(self, data):
        self.ignore = data
        self.files['.bookignore'] = dict(path='.bookignore', mode='100644', size=len(data), sha=job.blob_sha(data))

    def test_update_previous_requires_explicit_sites_and_only_replaces_the_guide(self):
        for args in ([], ['--all', '--apply']):
            with redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
                job.main(['--update-previous', *args])
        self.set_ignore(b'/AGENTS.md\n/custom\n')
        self.files['AGENTS.md'] = dict(path='AGENTS.md', type='blob', mode='100644', sha=job.PREVIOUS_GUIDE_SHA)
        self.assertEqual('already_present', self.process())
        args = ['--update-previous', '--site-id', '65']
        with patch.dict(sys.modules, lanying_grow_ai=self.grow), patch.object(job, 'published_guide', return_value='new'):
            with redirect_stdout(io.StringIO()) as out:
                self.assertEqual(0, job.main(args))
            self.assertEqual('ready', json.loads(out.getvalue().splitlines()[0])['status'])
            self.assertEqual([], self.writes)
            with redirect_stdout(io.StringIO()) as out:
                self.assertEqual(0, job.main([*args, '--apply']))
            self.assertEqual('submitted', json.loads(out.getvalue().splitlines()[0])['status'])
        self.assertEqual({'AGENTS.md': 'new'}, self.entries)
        self.assertEqual('updated', self.parent)

    def test_update_previous_preserves_local_changes_and_respects_review(self):
        def update():
            return job.backfill_site(self.grow, 'app', '65', 'new', True, {}, update_previous=True)

        self.assertEqual('guide_missing', update())
        guide = self.files['AGENTS.md'] = dict(path='AGENTS.md', type='blob', mode='100644', sha='custom')
        self.assertEqual('guide_modified', update())
        guide['sha'] = job.GUIDE_SHA
        self.assertEqual('already_current', update())
        guide['sha'] = job.PREVIOUS_GUIDE_SHA
        with patch.dict(guide, mode='120000'):
            self.assertEqual('path_conflict', update())
        with patch.dict(self.files, {'agents.md': dict(path='agents.md')}):
            self.assertEqual('path_conflict', update())
        self.assertEqual('ignore_missing', update())
        self.assertEqual([], self.writes)
        self.site['commit_type'] = 'pull_request'
        self.set_ignore(b'/AGENTS.md\n')
        self.assertEqual('pr_created', update())
        self.assertEqual({'AGENTS.md': 'new'}, self.entries)
        self.assertEqual('branch_exists', update())
        self.assertEqual('before', self.parent)

    def test_preview_and_direct_commit_preserve_rules_and_are_idempotent(self):
        self.set_ignore(b'/README.md\r\n/custom')
        self.assertEqual('ready', self.process(False))
        self.assertEqual([], self.writes)
        self.redis.lock.assert_not_called()
        self.assertEqual('submitted', self.process())
        self.assertEqual({'AGENTS.md': 'guide', '.bookignore': '/README.md\r\n/custom\r\n/AGENTS.md\r\n'},
                         self.entries)
        self.assertEqual('already_present', self.process())
        self.assertEqual(3, len(self.writes))
        self.grow.github_repository_info.assert_called_with(self.name, 'old-secret')

    def test_new_org_pr_no_duplicate_no_default_branch_write(self):
        self.site['commit_type'] = 'pull_request'
        self.info['full_name'] = 'new/seenical-kb-65-1'
        self.site.update(self.grow.repository_fields(17, self.info['full_name']))
        self.site['github_hosting_url'] = self.site['github_url']
        self.set_ignore(b'/AGENTS.md\n/keep\n')
        self.assertEqual('pr_created', self.process())
        self.grow.github_repository_info.assert_called_with(self.info['full_name'], 'new-secret')
        self.assertEqual({'AGENTS.md': 'guide'}, self.entries)
        self.assertEqual('branch_exists', self.process())
        self.assertEqual(self.pr, self.report['pr'])
        self.assertEqual(['git/trees', 'git/commits', 'git/refs', 'pulls'], [p for _, p, _ in self.writes])
        self.assertEqual('main', self.writes[-1][2]['base'])
        self.assertEqual('before', self.parent)

    def test_skip_existing_nonstandard_and_conflicting_files(self):
        self.files['AGENTS.md'] = dict(path='AGENTS.md')
        self.assertEqual('already_present', self.process())
        self.files = {'agents.md': dict(path='agents.md')}
        self.assertEqual('path_conflict', self.process())
        self.files = {'.bookignore': dict(path='.bookignore', mode='120000')}
        self.assertEqual('path_conflict', self.process())
        self.files.clear()
        self.manifest.pop('kb_template_version')
        self.assertEqual('nonstandard_template', self.process())
        self.manifest = None
        self.assertEqual('nonstandard_template', self.process())
        self.assertEqual([], self.writes)

    def test_unknown_binding_policy_or_active_preview_never_writes(self):
        for field, value, status in [('github_hosting', 'off', 'not_hosted_kb'),
                                     ('status', 'disabled', 'inactive'),
                                     ('github_hosting_url', 'other', 'nonstandard_binding'),
                                     ('github_repository_id', '33', 'unverified_repository'),
                                     ('commit_type', 'unknown', 'unknown_policy'),
                                     ('pending_preview_id', '123', 'busy')]:
            with self.subTest(field=field), patch.dict(self.site, {field: value}):
                self.assertEqual(status, self.process())
        self.assertEqual([], self.writes)

    def test_changed_policy_before_ref_update(self):
        self.grow.lanying_redis.redis_hgetall = MagicMock(side_effect=[
            self.site, self.site, dict(self.site, commit_type='pull_request')])
        self.assertEqual('changed', self.process())
        self.assertEqual(['git/trees', 'git/commits'], [p for _, p, _ in self.writes])

    def test_pause_if_another_writer_advanced_the_branch(self):
        def concurrent_commit(*args, **kwargs):
            self.parent = 'another-commit'
            return 'candidate', 'candidate-tree'

        with patch.object(job.languages.Repository, 'create_commit', side_effect=concurrent_commit):
            self.assertEqual('changed', self.process())
        self.assertEqual([], self.writes)

    def test_existing_branch_without_pr_needs_manual_review(self):
        self.branch = {'object': {'sha': 'unverified'}}
        self.assertEqual('branch_exists', self.process())
        self.assertEqual([], self.writes)

    def test_missing_or_stale_identity_never_uses_current_name_as_proof(self):
        for field in ('github_repository_id', 'github_repository_id_url'):
            with self.subTest(field=field), patch.dict(self.site):
                del self.site[field]
                self.assertEqual('unverified_repository', self.process())
        self.site['github_repository_id_url'] = 'https://github.com/old/previous'
        self.assertEqual('unverified_repository', self.process(False))
        self.grow.github_repository_info.assert_not_called()
        self.assertEqual([], self.api)

    def test_missing_org_and_existing_pr_require_attention_in_cli(self):
        with patch.dict(sys.modules, lanying_grow_ai=self.grow), patch.object(job, 'published_guide', return_value='guide'):
            with patch.dict(os.environ, GITHUB_HOSTING_ORG=''), redirect_stdout(io.StringIO()) as out:
                self.assertEqual(1, job.main([]))
            row = json.loads(out.getvalue().splitlines()[0])
            self.assertEqual('org_not_configured', row['status'])
            self.assertEqual(self.name, row['repository'])
            self.grow.github_repository_info.assert_not_called()
            self.site['commit_type'] = 'pull_request'
            self.branch = {'object': {'sha': 'unrelated'}}
            self.pr = 'https://github.com/old/seenical-gitbook-65-1/pull/42'
            with redirect_stdout(io.StringIO()) as out:
                self.assertEqual(1, job.main(['--apply', '--all']))
            row = json.loads(out.getvalue().splitlines()[0])
            self.assertEqual('branch_exists', row['status'])
            self.assertEqual(self.pr, row['pr'])
            self.assertEqual([], self.writes)

    def test_cli_is_read_only_by_default_and_requires_explicit_scope(self):
        with patch.dict(sys.modules, lanying_grow_ai=self.grow), patch.object(job, 'published_guide', return_value='guide'):
            with redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
                job.main(['--apply'])
            with redirect_stdout(io.StringIO()) as out:
                self.assertEqual(0, job.main([]))
            self.assertEqual({'apply': False, 'counts': {'ready': 1}}, json.loads(out.getvalue().splitlines()[-1]))
            self.assertEqual([], self.writes)
            with redirect_stdout(io.StringIO()) as out:
                self.assertEqual(0, job.main(['--apply', '--site-id', '65', '--site-id', '65']))
            self.assertEqual({'submitted': 1}, json.loads(out.getvalue().splitlines()[-1])['counts'])
            self.assertEqual('AGENTS.md', self.entries['.bookignore'].strip('/\n'))

    def test_mismatched_template_and_failures_do_not_leak_credentials(self):
        with patch.object(job.languages.Repository, 'read', return_value=b'other'), self.assertRaises(ValueError):
            job.published_guide()
        self.grow.github_repository_info.side_effect = ValueError('old-secret')
        with patch.dict(sys.modules, lanying_grow_ai=self.grow), patch.object(job, 'published_guide', return_value='guide'), \
                redirect_stdout(io.StringIO()) as out:
            self.assertEqual(1, job.main(['--all', '--apply']))
        self.assertNotIn('old-secret', out.getvalue())
        self.assertIn('"failed": 1', out.getvalue())
        self.assertEqual([], self.writes)
