import os
import unittest
from unittest import mock

import yaml

from lanying_workspace_github import Repository, SyncError, blob_sha
from lanying_workspace_workflow import workflow, ensure_workflow


class WorkflowTest(unittest.TestCase):
    def setUp(self):
        self.workspace = dict(workspace_id='0123456789abcdef0123456789abcdef',
                              repository_id='1', branch='feature/docs', directory='my docs')

    def test_notification_only_yaml_and_escaped_filters(self):
        path, content = workflow(self.workspace, 'GLOBAL')
        data = yaml.load(content, Loader=yaml.BaseLoader)
        self.assertEqual(data['on']['push']['branches'], ['feature/docs'])
        self.assertEqual(data['on']['push']['paths'],
                         ['my docs/materials/**', 'my docs/seenical-workspace.json', path])
        self.assertEqual(data['permissions'], {})
        step = data['jobs']['notify']['steps'][0]
        self.assertEqual(step['env']['NOTIFY_URL'], 'https://butler.seenical.ai/seenical/workspaces/'
                         + self.workspace['workspace_id'] + '/notify')
        self.assertIn('--retry 3', step['run'])
        self.assertIn('test "$status" = \'202\'', step['run'])
        self.assertNotIn('--location', step['run'])
        self.assertNotIn('secrets.', content.decode())
        with mock.patch.dict(os.environ, SEENICAL_WORKSPACE_NOTIFY_BASE_URL='https://preview.example/api/'):
            _, content = workflow(dict(self.workspace, branch='a+b', directory='a[1]'), 'GLOBAL')
        data = yaml.load(content, Loader=yaml.BaseLoader)
        self.assertEqual(data['on']['push']['branches'], ['a\\+b'])
        self.assertEqual(data['on']['push']['paths'][0], 'a\\[1\\]/materials/**')
        self.assertTrue(data['jobs']['notify']['steps'][0]['env']['NOTIFY_URL'].startswith('https://preview.example/api/'))

    def test_reject_invalid_urls_and_expression_interpolation(self):
        for url in ['http://host', 'https://user:password@host', 'https://host?token=x', 'https://host/#x', 'https://']:
            with mock.patch.dict(os.environ, SEENICAL_WORKSPACE_NOTIFY_BASE_URL=url), self.assertRaises(SyncError):
                workflow(self.workspace, 'GLOBAL')
        for field in ('branch', 'directory'):
            with self.assertRaisesRegex(SyncError, 'expression_invalid'):
                workflow(dict(self.workspace, **{field: '${{secrets.TOKEN}}'}), 'GLOBAL')

    def test_existing_workflow_is_preserved_and_missing_one_is_created(self):
        path, content = workflow(self.workspace, 'GLOBAL')
        repo = mock.Mock()
        tree = {path: dict(type='blob', mode='100644', sha='user-edited')}
        self.assertEqual(ensure_workflow(repo, self.workspace, 'head', tree, 'GLOBAL', []), ('head', tree))
        repo.commit.assert_not_called()
        repo.snapshot.return_value = ('new-head', tree)
        self.assertEqual(ensure_workflow(repo, self.workspace, 'head', {}, 'GLOBAL', []), ('new-head', tree))
        repo.commit.assert_called_once_with('head', {path: content})

    def test_managed_sync_skips_own_notifications_but_preserves_custom_actions(self):
        workspace = dict(self.workspace, repository_type='managed', branch='main', directory='')
        path, content = workflow(workspace, 'GLOBAL')
        original = dict(type='blob', mode='100644', sha=blob_sha(content))
        for case, owner, files, skip in (
            ('install', 'managed', {}, True),
            ('sync', 'managed', {path: original}, True),
            ('custom', 'managed', {path: dict(original, sha=blob_sha(b'edited'))}, False),
            ('additional', 'managed', {path: original, '.github/workflows/build.yaml': {}}, False),
            ('install alongside CI', 'managed', {'.github/workflows/build.yml': {}}, False),
            ('external', 'external', {path: original}, False),
        ):
            with self.subTest(case=case):
                repo = Repository('owner/repo', 'main', 'secret')
                repo.reuse_snapshot = True
                responses = [
                    {'object': {'sha': 'head'}}, {'tree': {'sha': 'base'}},
                    {'tree': [dict(entry, path=p) for p, entry in files.items()]},
                    {'sha': 'blob'}, {'tree': {'sha': 'base'}}, {'sha': 'tree'},
                    {'sha': 'commit'}, {}, {'object': {'sha': 'commit'}},
                    {'tree': {'sha': 'tree'}}, {'tree': [dict(original, path=path)]},
                ]
                with mock.patch.object(repo, 'verify_private'), \
                        mock.patch.object(repo, 'call', side_effect=responses) as call:
                    ensure_workflow(repo, dict(workspace, repository_type=owner), *repo.snapshot(), 'GLOBAL', [])
                    if path in files:
                        repo.commit('head', {'materials/catalog.json': b'{}'})
                commits = [args[2] for args, _ in call.call_args_list if args[1] == '/git/commits']
                self.assertEqual(len(commits), 1)
                self.assertEqual('[skip actions]' in commits[0]['message'], skip)

    def test_region_switch_only_replaces_original_managed_workflow(self):
        workspace = dict(self.workspace, repository_type='managed')
        for previous, current in [('GLOBAL', 'CN'), ('CN', 'GLOBAL')]:
            repo = mock.Mock()
            repo.snapshot.return_value = ('new', {})
            path, original = workflow(workspace, previous)
            _, replacement = workflow(workspace, current)
            self.assertIn(b'butler.seenical.cn' if current == 'CN' else b'butler.seenical.ai', replacement)
            tree = {path: dict(type='blob', mode='100644', sha=blob_sha(original))}
            ensure_workflow(repo, workspace, 'head', tree, current, [])
            repo.commit.assert_called_once_with('head', {path: replacement})
            repo.reset_mock()
            warnings = []
            ensure_workflow(repo, workspace, 'head', tree, None, warnings)
            tree[path]['sha'] = blob_sha(original + b'# edited')
            ensure_workflow(repo, workspace, 'head', tree, current, warnings)
            self.assertEqual(warnings, ['workspace_region_required', 'workspace_workflow_custom'])
            repo.commit.assert_not_called()

    def test_no_guess_for_unknown_or_conflicting_region(self):
        repo, warnings = mock.Mock(), []
        self.assertEqual(ensure_workflow(repo, self.workspace, 'head', {}, None, warnings), ('head', {}))
        self.assertEqual(warnings, ['workspace_region_required'])
        repo.commit.assert_not_called()

    def test_fixed_official_url_does_not_pin_region(self):
        for domain in ('ai', 'cn'):
            with mock.patch.dict(os.environ, SEENICAL_WORKSPACE_NOTIFY_BASE_URL='https://butler.seenical.' + domain):
                self.test_region_switch_only_replaces_original_managed_workflow()

    def test_missing_permission_is_actionable_and_symlink_is_not_replaced(self):
        repo = mock.Mock()
        repo.commit.side_effect = SyncError('github_access_denied')
        with self.assertRaisesRegex(SyncError, 'github_workflow_write_required'):
            ensure_workflow(repo, self.workspace, 'head', {}, 'GLOBAL', [])
        path, _ = workflow(self.workspace, 'GLOBAL')
        with self.assertRaisesRegex(SyncError, 'github_regular_file_required'):
            ensure_workflow(repo, self.workspace, 'head', {path: dict(type='blob', mode='120000')}, 'GLOBAL', [])
